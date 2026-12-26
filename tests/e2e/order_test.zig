//! A read a client pipelines behind its own write sees that write, whichever
//! shard owns the key; and under sync durability every write answered ok has
//! been handed to the system, though many share a flush, so a killed server
//! still has it. Whether it was synced too, a kill can't show: the system
//! keeps what it was handed. Nor do the writes of a shard's own clients keep
//! another shard's requests waiting.

const std = @import("std");
const testing = std.testing;
const stdx = @import("stdx");
const keyed = @import("helpers/keyed.zig");
const proto = @import("src").protocol.proto;
const kv_ops = @import("src").protocol.kv_ops;
const node = @import("src").node;

const CLIENTS = 4;
/// Write and read pairs sent together: more keys than shards, so each shard
/// gets several, and both the client's own and the others.
const PAIRS = 32;
const PATIENCE_MS = 60_000;

const Wire = struct {
    fd: std.posix.fd_t,
    in: [32 * 1024]u8 = undefined,
    off: usize = 0,
    got: usize = 0,

    fn open(port: u16) !Wire {
        return .{ .fd = try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, port, 5000) };
    }

    fn close(w: *Wire) void {
        _ = std.c.close(w.fd);
    }

    fn send(w: *Wire, bytes: []const u8) !void {
        const since = stdx.time.monotonicMs();
        var sent: usize = 0;
        while (sent < bytes.len) {
            const rc = std.c.write(w.fd, bytes[sent..].ptr, bytes.len - sent);
            if (rc > 0) {
                sent += @intCast(rc);
                continue;
            }
            if (std.c._errno().* != @backingInt(std.c.E.AGAIN)) return error.Closed;
            if (stdx.time.monotonicMs() - since > PATIENCE_MS) return error.NoAnswer;
            stdx.time.sleep(std.time.ns_per_ms / 4);
        }
    }

    /// The next answer that is there, good until the next call.
    fn poll(w: *Wire) !?proto.Response {
        while (true) {
            if (proto.Response.parse(w.in[w.off..w.got])) |r| {
                w.off += @sizeOf(proto.ResponseHeader) + r.data.len;
                return r;
            } else |_| {}
            std.mem.copyForwards(u8, w.in[0 .. w.got - w.off], w.in[w.off..w.got]);
            w.got -= w.off;
            w.off = 0;
            const rc = std.c.read(w.fd, w.in[w.got..].ptr, w.in.len - w.got);
            if (rc > 0) {
                w.got += @intCast(rc);
                continue;
            }
            if (rc == 0 or std.c._errno().* != @backingInt(std.c.E.AGAIN)) return error.Closed;
            return null;
        }
    }

    /// The next answer, good until the next call.
    fn next(w: *Wire) !proto.Response {
        const since = stdx.time.monotonicMs();
        while (true) {
            if (try w.poll()) |r| return r;
            if (stdx.time.monotonicMs() - since > PATIENCE_MS) return error.NoAnswer;
            stdx.time.sleep(std.time.ns_per_ms / 4);
        }
    }
};

/// A key, which is also its value.
fn keyOf(buf: []u8, client: usize, n: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "order-{d}-{d}.", .{ client, n });
}

/// Append one kv.set or kv.get of `key` to `out`.
fn add(out: []u8, op: proto.OpCode, id: u64, key: []const u8) !usize {
    var body: [96]u8 = undefined;
    const value = if (op == .kv_put) try kv_ops.plainSetBody(&body, key) else try kv_ops.plainGetBody(&body);
    const req: proto.Request = .{ .header = proto.RequestHeader.init(op, id), .namespace = proto.DEFAULT_NAMESPACE, .key = key, .value = value, .options = "" };
    return (try keyed.frame(req, out)).len;
}

const Client = struct {
    id: usize,
    port: u16,
    stop: *std.atomic.Value(bool),
    /// The writes answered ok, by number: read once the thread has ended.
    acked: std.ArrayList(u64) = .empty,
    acks: std.atomic.Value(u64) = .init(0),
    /// Reads refused as the write before them hadn't applied yet.
    behind: u64 = 0,
    /// Reads that saw the write before them.
    saw: u64 = 0,
    /// The first answer no order allows, and how the loop ended.
    wrong: [200]u8 = undefined,
    wrong_len: usize = 0,
    end: []const u8 = "running",

    /// Send each batch as write, read, write, read, each pair on a key of
    /// its own, until told to stop or the server is gone.
    fn run(c: *Client) void {
        c.end = if (c.loop()) "stopped" else |e| @errorName(e);
    }

    fn loop(c: *Client) !void {
        var w = try Wire.open(c.port);
        defer w.close();
        var out: [PAIRS * 2 * 256]u8 = undefined;
        var first: u64 = 0;
        while (!c.stop.load(.acquire)) : (first += PAIRS) {
            var used: usize = 0;
            for (0..PAIRS) |i| {
                var kbuf: [48]u8 = undefined;
                const key = try keyOf(&kbuf, c.id, first + i);
                used += try add(out[used..], .kv_put, 2 * i + 1, key);
                used += try add(out[used..], .kv_get, 2 * i + 2, key);
            }
            try w.send(out[0..used]);
            const Read = enum { unanswered, own, behind, wrong };
            var wrote: [PAIRS]bool = @splat(false);
            var read: [PAIRS]Read = @splat(.unanswered);
            var said: [PAIRS]proto.StatusCode = @splat(.ok);
            // Shards answer when they do, so only an id says what is answered.
            for (0..2 * PAIRS) |_| {
                const r = try w.next();
                const id = r.header.request_id -% 1;
                if (id >= 2 * PAIRS) return error.UnknownRequest;
                const i: usize = @intCast(id / 2);
                if (id % 2 == 0) {
                    if (r.getStatus() != .ok) continue;
                    wrote[i] = true;
                    try c.acked.append(std.heap.page_allocator, first + i);
                    _ = c.acks.fetchAdd(1, .release);
                    continue;
                }
                var kbuf: [48]u8 = undefined;
                said[i] = r.getStatus();
                read[i] = if (r.getStatus() == .ok and std.mem.indexOf(u8, r.data, try keyOf(&kbuf, c.id, first + i)) != null)
                    .own
                else if (r.getStatus() == .overloaded and (try r.refused()).reason == .earlier_write)
                    .behind
                else
                    .wrong;
            }
            for (wrote, read, said, 0..) |ok, got, status, i| {
                // A write that was refused leaves its read nothing to find.
                if (!ok) continue;
                if (got == .behind) c.behind += 1;
                if (got == .own) c.saw += 1;
                if (got == .wrong and c.wrong_len == 0) c.wrong_len = (try std.fmt.bufPrint(&c.wrong, "write {d} was answered ok, the read sent behind it {t}", .{ first + i, status })).len;
            }
        }
    }
};

const Clients = struct {
    stop: std.atomic.Value(bool) = .init(false),
    list: [CLIENTS]Client = undefined,
    threads: [CLIENTS]std.Thread = undefined,

    fn start(cs: *Clients, port: u16) !void {
        for (&cs.list, 0..) |*c, i| c.* = .{ .id = i, .port = port, .stop = &cs.stop };
        for (&cs.threads, &cs.list, 0..) |*t, *c, i| t.* = std.Thread.spawn(.{}, Client.run, .{c}) catch |e| {
            cs.stop.store(true, .release);
            for (cs.threads[0..i]) |started| started.join();
            return e;
        };
    }

    /// Wait until each client has had `n` writes answered ok. False when one
    /// didn't in time.
    fn await(cs: *Clients, n: u64) bool {
        const since = stdx.time.monotonicMs();
        for (&cs.list) |*c| while (c.acks.load(.acquire) < n) {
            if (stdx.time.monotonicMs() - since > PATIENCE_MS) return false;
            stdx.time.sleep(std.time.ns_per_ms);
        };
        return true;
    }

    fn join(cs: *Clients) void {
        cs.stop.store(true, .release);
        for (cs.threads) |t| t.join();
    }

    fn deinit(cs: *Clients) void {
        for (&cs.list) |*c| c.acked.deinit(std.heap.page_allocator);
    }

    fn expectOrder(cs: *Clients) !void {
        var bad = false;
        for (&cs.list) |*c| if (c.wrong_len > 0) {
            std.debug.print("client {d}: {s}\n", .{ c.id, c.wrong[0..c.wrong_len] });
            bad = true;
        };
        if (bad) return error.TestUnexpectedResult;
    }

    fn describe(cs: *Clients) void {
        for (&cs.list) |*c| std.debug.print("client {d}: {d} writes answered ok, {d} reads saw theirs, {d} refused behind theirs, ended '{s}'\n", .{ c.id, c.acked.items.len, c.saw, c.behind, c.end });
    }
};

test "e2e/order: on four shards, a read pipelined behind a write to its key sees that write, with either durability" {
    const durabilities = .{ .sync, .async_flush };
    inline for (durabilities) |durability| {
        var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4, .durability = durability } });
        defer ctx.deinit();
        var cs: Clients = .{};
        defer cs.deinit();
        try cs.start(ctx.getPort());
        const enough = cs.await(4 * PAIRS);
        cs.join();
        errdefer {
            cs.describe();
            ctx.dumpServerLogs();
        }
        try testing.expect(enough);
        try cs.expectOrder();
        for (&cs.list) |*c| {
            try testing.expectEqualStrings("stopped", c.end);
            // Refusing is allowed, but not as the rule.
            try testing.expect(c.saw > c.behind);
        }
    }
}

test "e2e/order: with sync durability on four shards, every write answered ok is there after the server is killed under load" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4, .durability = .sync } });
    defer ctx.deinit();
    var cs: Clients = .{};
    defer cs.deinit();
    try cs.start(ctx.getPort());
    const enough = cs.await(2 * PAIRS);
    // Requests are in flight on every connection.
    ctx.server.kill();
    cs.join();
    errdefer {
        cs.describe();
        ctx.dumpServerLogs();
    }
    try testing.expect(enough);
    try cs.expectOrder();

    try ctx.restartServer();
    var w = try Wire.open(ctx.getPort());
    defer w.close();
    var lost: usize = 0;
    for (&cs.list) |*c| {
        // The last are what a flush that hadn't finished would lose.
        const last = c.acked.items[c.acked.items.len -| 1000..];
        var at: usize = 0;
        while (at < last.len) : (at += PAIRS) {
            const some = last[at..@min(at + PAIRS, last.len)];
            var out: [PAIRS * 256]u8 = undefined;
            var used: usize = 0;
            for (some) |n| {
                var kbuf: [48]u8 = undefined;
                used += try add(out[used..], .kv_get, n + 1, try keyOf(&kbuf, c.id, n));
            }
            try w.send(out[0..used]);
            for (some) |_| {
                const r = try w.next();
                var kbuf: [48]u8 = undefined;
                const key = try keyOf(&kbuf, c.id, r.header.request_id - 1);
                if (r.getStatus() == .ok and std.mem.indexOf(u8, r.data, key) != null) continue;
                if (lost == 0) std.debug.print("{s} was answered ok before the kill; after the restart it reads {t}\n", .{ key, r.getStatus() });
                lost += 1;
            }
        }
    }
    try testing.expectEqual(@as(usize, 0), lost);
}

test "e2e/order: on a slow disk, however much a shard's own clients write at once, a request from another shard is answered in time, and none of theirs is refused" {
    const SHARDS = 4;
    const FLOODS = 48;
    const WRITES = 768;
    const env: []const [2][]const u8 = &.{.{ node.test_faults.FLUSH_ENV, "100" }};
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .shards = SHARDS, .durability = .sync, .faults = true },
        .env = env,
    });
    defer ctx.deinit();
    errdefer ctx.dumpServerLogs();

    // A connection goes to the shard its first request's key alone hashes
    // to; the request goes to the one its namespace and key do.
    const router = node.layout.Layout.forTest(SHARDS).router(0);
    var bufs: [3][32]u8 = undefined;
    const key = for (0..1000) |i| {
        const k = try std.fmt.bufPrint(&bufs[0], "flood-{d}", .{i});
        if (router.hashToShard(node.router.hashKey(k)) == 0 and router.hashToShard(node.router.routeNsKey(.default, k)) == 0) break k;
    } else return error.TestNoKey;
    const elsewhere = for (0..1000) |i| {
        const k = try std.fmt.bufPrint(&bufs[1], "first-{d}", .{i});
        if (router.hashToShard(node.router.hashKey(k)) == 1) break k;
    } else return error.TestNoKey;
    const asked = for (0..1000) |i| {
        const k = try std.fmt.bufPrint(&bufs[2], "asked-{d}", .{i});
        if (router.hashToShard(node.router.routeNsKey(.default, k)) == 0) break k;
    } else return error.TestNoKey;

    const floods = try testing.allocator.alloc(Wire, FLOODS);
    defer testing.allocator.free(floods);
    var opened: usize = 0;
    defer for (floods[0..opened]) |*w| w.close();
    const out = try testing.allocator.alloc(u8, WRITES * 256);
    defer testing.allocator.free(out);
    for (floods) |*w| {
        w.* = try Wire.open(ctx.getPort());
        opened += 1;
        try w.send(out[0..try add(out, .kv_put, 1, key)]);
    }
    for (floods) |*w| try testing.expectEqual(proto.StatusCode.ok, (try w.next()).getStatus());
    var asker = try Wire.open(ctx.getPort());
    defer asker.close();
    try asker.send(out[0..try add(out, .kv_put, 1, elsewhere)]);
    try testing.expectEqual(proto.StatusCode.ok, (try asker.next()).getStatus());

    var used: usize = 0;
    for (0..WRITES) |i| used += try add(out[used..], .kv_put, 2 + i, key);
    const began = stdx.time.monotonicMs();
    for (floods) |*w| try w.send(out[0..used]);
    var left: usize = FLOODS * WRITES;
    var id: u64 = 2;
    var longest: u64 = 0;
    while (left > 0) : (id += 1) {
        var one: [256]u8 = undefined;
        const at = stdx.time.monotonicMs();
        try asker.send(one[0..try add(&one, .kv_put, id, asked)]);
        const r = try asker.next();
        longest = @max(longest, stdx.time.monotonicMs() - at);
        if (r.getStatus() != .ok) std.debug.print("a write from another shard was answered {t} after {d} ms: {s}\n", .{ r.getStatus(), stdx.time.monotonicMs() - at, r.data });
        try testing.expectEqual(proto.StatusCode.ok, r.getStatus());
        for (floods) |*w| while (try w.poll()) |theirs| {
            try testing.expectEqual(proto.StatusCode.ok, theirs.getStatus());
            left -= 1;
        };
        if (stdx.time.monotonicMs() - began > PATIENCE_MS) return error.NoAnswer;
    }
    // Well past the 3 s a forwarded request gets: run in one tick, those
    // writes would have cost it its answer.
    const took = stdx.time.monotonicMs() - began;
    // Also when it passes: both depend on the machine.
    std.debug.print("the writes took {d} ms, the longest answer {d} ms\n", .{ took, longest });
    try testing.expect(took > 4500);
}
