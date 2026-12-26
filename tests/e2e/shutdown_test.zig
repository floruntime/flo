//! A server told to stop under load stops promptly, and every write it
//! acknowledged is there when it starts again.

const std = @import("std");
const testing = std.testing;
const stdx = @import("stdx");
const keyed = @import("helpers/keyed.zig");
const proto = @import("src").protocol.proto;
const kv_ops = @import("src").protocol.kv_ops;

const CLIENTS = 4;
/// Per client: ms to connect, ms to the first ok answer (or -1), the first
/// non-ok answer's status and text, and how its loop ended.
const Trace = struct { connect_ms: i64 = -1, first_ack_ms: i64 = -1, answered: u64 = 0, bad: u64 = 0, first_bad: [160]u8 = @splat(0), first_bad_len: usize = 0, end: []const u8 = "?", end_ms: i64 = -1 };
var traces: [CLIENTS]Trace = @splat(.{});

/// Put keys `c<client>-<i>` as request id i + 1 over one connection, `batch`
/// in flight, until the server stops answering; each id answered ok goes in
/// `acked`. The key's shard may not be this connection's, so answers come
/// back in any order: only an id says which write was acknowledged.
fn putUntilClosed(port: u16, client: usize, acked: *std.ArrayList(u64)) void {
    const tr = &traces[client];
    const t0 = stdx.time.monotonicMs();
    defer tr.end_ms = @intCast(stdx.time.monotonicMs() - t0);
    const batch = 256;
    const fd = stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, port, 1000) catch |e| {
        tr.end = @errorName(e);
        return;
    };
    tr.connect_ms = @intCast(stdx.time.monotonicMs() - t0);
    defer _ = std.c.close(fd);
    var out: [batch * (128 + keyed.LEN)]u8 = undefined;
    var in: [batch * 64 + 4096]u8 = undefined;
    var body_buf: [16]u8 = undefined;
    const body = kv_ops.plainSetBody(&body_buf, "v") catch return;
    var next: usize = 0;
    while (true) {
        var used: usize = 0;
        for (0..batch) |i| {
            var key_buf: [32]u8 = undefined;
            const key = std.fmt.bufPrint(&key_buf, "c{d}-{d}", .{ client, next + i }) catch return;
            const req: proto.Request = .{ .header = proto.RequestHeader.init(.kv_put, next + i + 1), .namespace = proto.DEFAULT_NAMESPACE, .key = key, .value = body, .options = "" };
            used += (keyed.frame(req, out[used..]) catch return).len;
        }
        var sent: usize = 0;
        while (sent < used) {
            const rc = std.c.write(fd, out[sent..].ptr, used - sent);
            if (rc <= 0) {
                tr.end = "write failed";
                return;
            }
            sent += @intCast(rc);
        }
        var got: usize = 0;
        var off: usize = 0;
        var answered: usize = 0;
        while (answered < batch) {
            if (proto.Response.parse(in[off..got])) |r| {
                tr.answered += 1;
                if (r.header.status == @backingInt(proto.StatusCode.ok)) {
                    // The test waits for it from another thread.
                    if (tr.first_ack_ms < 0) @atomicStore(i64, &tr.first_ack_ms, @intCast(stdx.time.monotonicMs() - t0), .release);
                    acked.append(std.heap.page_allocator, r.header.request_id) catch return;
                } else {
                    if (tr.bad == 0) {
                        const msg = std.fmt.bufPrint(&tr.first_bad, "status {d}: {s}", .{ r.header.status, r.data[0..@min(r.data.len, 120)] }) catch "";
                        tr.first_bad_len = msg.len;
                    }
                    tr.bad += 1;
                }
                off += @sizeOf(proto.ResponseHeader) + r.header.data_len;
                answered += 1;
                continue;
            } else |_| {}
            if (off > 0) {
                std.mem.copyForwards(u8, in[0 .. got - off], in[off..got]);
                got -= off;
                off = 0;
            }
            const rc = std.c.read(fd, in[got..].ptr, in.len - got);
            if (rc == 0) {
                tr.end = "closed";
                return;
            }
            if (rc < 0) {
                if (std.c._errno().* != @backingInt(std.c.E.AGAIN)) {
                    tr.end = "read failed";
                    return;
                }
                stdx.time.sleep(std.time.ns_per_ms / 4);
                continue;
            }
            got += @intCast(rc);
        }
        next += batch;
    }
}

/// The longest any client waited for its first ok answer, once each has had
/// one; null if one still has none after `limit_ms`.
fn longestFirstAck(limit_ms: i64) ?i64 {
    const t0 = stdx.time.monotonicMs();
    while (true) : (stdx.time.sleep(10 * std.time.ns_per_ms)) {
        var longest: i64 = 0;
        for (&traces) |*t| {
            const ms = @atomicLoad(i64, &t.first_ack_ms, .acquire);
            if (ms < 0) break;
            longest = @max(longest, ms);
        } else return longest;
        if (stdx.time.monotonicMs() - t0 >= limit_ms) return null;
    }
}

fn printTraces(acked: *const [CLIENTS]std.ArrayList(u64)) void {
    for (traces, acked, 0..) |t, a, i| std.debug.print("TRACE client {d}: connect {d} ms, first ack {d} ms, answered {d}, not ok {d} ({s}), ended '{s}' at {d} ms, acked {d}\n", .{ i, t.connect_ms, t.first_ack_ms, t.answered, t.bad, t.first_bad[0..t.first_bad_len], t.end, t.end_ms, a.items.len });
}

test "e2e/shutdown: SIGTERM under load stops the server promptly, and every acknowledged write survives it" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .shards = 4, .durability = .sync },
    });
    defer ctx.deinit();

    var acked: [CLIENTS]std.ArrayList(u64) = @splat(.empty);
    defer for (&acked) |*a| a.deinit(std.heap.page_allocator);
    var threads: [CLIENTS]std.Thread = undefined;
    for (&threads, 0..) |*t, c| t.* = try std.Thread.spawn(.{}, putUntilClosed, .{ ctx.getPort(), c, &acked[c] });
    const pid = ctx.server.process.?.id;
    // Load is every client being answered. The clients start together and
    // each write waits for its sync, so a first answer can take a while; a
    // client still waiting for one has nothing acknowledged to read back.
    const first = longestFirstAck(30_000) orelse {
        // The log as the server stands, then what each client saw.
        ctx.dumpServerLogs();
        _ = std.c.kill(pid, .KILL);
        for (threads) |t| t.join();
        printTraces(&acked);
        std.debug.print("a client had no write acknowledged 30 s after it started\n", .{});
        return error.TestUnexpectedResult;
    };
    // Said when the test passes too: a server that stalled still did.
    if (first > 1_000) std.debug.print("a client waited {d} ms for its first acknowledged write\n", .{first});
    stdx.time.sleep(2 * std.time.ns_per_s);

    ctx.server.sent_term = true;
    _ = std.c.kill(pid, .TERM);
    const t0 = stdx.time.monotonicMs();
    var exited = false;
    while (stdx.time.monotonicMs() - t0 < 10_000) {
        var status: c_int = 0;
        if (std.c.waitpid(pid, &status, std.c.W.NOHANG) == pid) {
            exited = true;
            ctx.server.reaped = true;
            ctx.server.exit_status = status;
            break;
        }
        stdx.time.sleep(20 * std.time.ns_per_ms);
    }
    for (threads) |t| t.join();
    if (!exited) {
        _ = std.c.kill(pid, .KILL);
        std.debug.print("server still running 10 s after SIGTERM\n", .{});
        return error.TestUnexpectedResult;
    }

    try ctx.restartServer();
    // Each client's last acknowledged keys, the ones a lost flush would
    // take first, read back.
    for (&acked, 0..) |*a, c| {
        // Every client was answered before the signal.
        try testing.expect(a.items.len > 0);
        std.mem.sort(u64, a.items, {}, std.sort.asc(u64));
        for (a.items[a.items.len -| 20..]) |id| {
            var key_buf: [32]u8 = undefined;
            const key = try std.fmt.bufPrint(&key_buf, "c{d}-{d}", .{ c, id - 1 });
            var r = try ctx.cli.run(&.{ "kv", "get", key });
            defer r.deinit();
            // kv get prints the value alone, and exits 1 for a missing key.
            if (r.exit_code != 0 or !std.mem.eql(u8, r.stdout, "v\n")) {
                std.debug.print("acknowledged {s} ({d} acked) is missing after the restart: stdout '{s}' stderr '{s}'\n", .{ key, a.items.len, r.stdout, r.stderr });
                return error.TestUnexpectedResult;
            }
        }
    }
}
