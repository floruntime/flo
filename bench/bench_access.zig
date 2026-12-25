//! Benchmark: the access copy at the cap (4096 principals with 64 grants
//! each, 4096 keys), shared by 12 shards.
//!
//! - bytes: the copy's keys, principals and grants;
//! - build: one build, and the most it allocated beyond what was live;
//! - fence: from a revoke's apply to the last of the 12 shards installing
//!   the build that carries it, the time tenants on a lagging shard are
//!   answered `fenced`. Each shard looks for a new copy every 100 µs, as
//!   a loop between requests would; a real one is woken by its mailbox;
//! - 64 revokes in a row, each built;
//! - what a sweep of a full waiter pool costs: to judge, then with every
//!   waiter refused and answered on its client's socket.

const std = @import("std");
const src = @import("src");
const stdx = @import("stdx");
const mode = @import("mode.zig");

const machine = src.access.machine;
const table = src.access.table;
const hub_mod = src.access.hub;
const ae = src.protocol.access_entries;
const entry_mod = src.storage.ual.entry;
const Shard = src.node.shard.Shard;
const proto = src.protocol.proto;

const SHARDS = 12;
const ROUNDS = 8;
const IN_A_ROW = 64;

/// Counts what's live and the most that ever was, so a build's peak is
/// read off it.
const Counting = struct {
    child: std.mem.Allocator,
    live: std.atomic.Value(usize) = .init(0),
    peak: std.atomic.Value(usize) = .init(0),

    fn allocator(self: *Counting) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }
    fn up(self: *Counting, n: usize) void {
        const now = self.live.fetchAdd(n, .monotonic) + n;
        _ = self.peak.fetchMax(now, .monotonic);
    }
    fn alloc(ctx: *anyopaque, len: usize, a: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *Counting = @ptrCast(@alignCast(ctx));
        const p = self.child.rawAlloc(len, a, ra) orelse return null;
        self.up(len);
        return p;
    }
    fn resize(ctx: *anyopaque, m: []u8, a: std.mem.Alignment, new: usize, ra: usize) bool {
        const self: *Counting = @ptrCast(@alignCast(ctx));
        if (!self.child.rawResize(m, a, new, ra)) return false;
        if (new > m.len) self.up(new - m.len) else _ = self.live.fetchSub(m.len - new, .monotonic);
        return true;
    }
    fn remap(ctx: *anyopaque, m: []u8, a: std.mem.Alignment, new: usize, ra: usize) ?[*]u8 {
        const self: *Counting = @ptrCast(@alignCast(ctx));
        const p = self.child.rawRemap(m, a, new, ra) orelse return null;
        if (new > m.len) self.up(new - m.len) else _ = self.live.fetchSub(m.len - new, .monotonic);
        return p;
    }
    fn free(ctx: *anyopaque, m: []u8, a: std.mem.Alignment, ra: usize) void {
        const self: *Counting = @ptrCast(@alignCast(ctx));
        self.child.rawFree(m, a, ra);
        _ = self.live.fetchSub(m.len, .monotonic);
    }
};

fn reader(h: *hub_mod.Hub, l: *hub_mod.Local, id: usize, stop: *std.atomic.Value(bool)) void {
    while (!stop.load(.acquire)) {
        if (h.take(id)) |c| l.install(h, id, c);
        stdx.time.sleep(100 * std.time.ns_per_us);
    }
    if (h.take(id)) |c| l.install(h, id, c);
}

pub fn main() !void {
    mode.print();
    const gpa = std.heap.c_allocator;
    var counting: Counting = .{ .child = gpa };
    const ca = counting.allocator();

    var f = machine.Fixture.initWith(gpa, 0);
    defer f.deinit();
    var index: u64 = 1;
    var gl: [machine.MAX_GRANTS]ae.Grant.Value = undefined;
    var names: [machine.MAX_GRANTS][24]u8 = undefined;
    for (&gl, 0..) |*g, i| g.* = .{ .role = .writer, .pattern = std.fmt.bufPrint(&names[i], "tenant-namespace-{d:0>4}-*", .{i}) catch unreachable };
    var nb: [32]u8 = undefined;
    for (0..machine.MAX_PRINCIPALS) |p| {
        _ = try f.principalCreate(index, p + 1, try std.fmt.bufPrint(&nb, "principal-{d}", .{p}), &gl);
        index += 1;
        _ = try f.keyCreate(index, p + 1, p + 1);
        index += 1;
    }

    const hub = try hub_mod.Hub.create(ca, SHARDS, .count);
    var locals: [SHARDS]hub_mod.Local = @splat(.{});
    var b: hub_mod.Builder = .{ .dirty = true };
    try b.buildAll(hub, &locals[0], f.read(), index, index, 0);
    const c0 = locals[0].copy.?;
    const bytes = c0.keys.len * @sizeOf(table.Key) + c0.principals.len * @sizeOf(table.Principal) + c0.grants.len * @sizeOf(table.Grant);
    std.debug.print("copy at the cap: {d} keys, {d} principals, {d} grants, {d} bytes ({d:.1} MB); shards {d}\n", .{ c0.keys.len, c0.principals.len, c0.grants.len, bytes, @as(f64, @floatFromInt(bytes)) / 1e6, SHARDS });

    var stop: std.atomic.Value(bool) = .init(false);
    var threads: [SHARDS - 1]std.Thread = undefined;
    for (&threads, 1..) |*t, i| t.* = try std.Thread.spawn(.{}, reader, .{ hub, &locals[i], i, &stop });

    var build_ns: [ROUNDS]u64 = undefined;
    var fence_ns: [ROUNDS]u64 = undefined;
    var peak_extra: usize = 0;
    var buf: [64]u8 = undefined;
    for (0..ROUNDS) |r| {
        while (!hub.allInstalled(b.seq)) stdx.time.sleep(100 * std.time.ns_per_us);
        const k: u64 = r + 1;
        const rv: ae.KeyRevoke.Value = .{ .key_id = k, .principal_id = k };
        _ = try f.run(ae.KeyRevoke, .access_key_revoke, index, rv);
        const e = entry_mod.buildEntry(.access_key_revoke, 0, 1, index, index, try ae.KeyRevoke.encodeInto(&buf, rv));
        const t0 = stdx.time.monotonicNs();
        _ = b.applied(hub, locals[0].copy, &e, false);
        const before = counting.live.load(.monotonic);
        counting.peak.store(before, .monotonic);
        try b.buildAll(hub, &locals[0], f.read(), index, index, @intCast(r * 1000 + 1000));
        const t1 = stdx.time.monotonicNs();
        peak_extra = @max(peak_extra, counting.peak.load(.monotonic) - before);
        while (!hub.allInstalled(b.seq)) std.atomic.spinLoopHint();
        const t2 = stdx.time.monotonicNs();
        build_ns[r] = t1 - t0;
        fence_ns[r] = t2 - t0;
        index += 1;
    }
    stop.store(true, .release);
    for (threads) |t| t.join();

    std.mem.sort(u64, &build_ns, {}, std.sort.asc(u64));
    std.mem.sort(u64, &fence_ns, {}, std.sort.asc(u64));
    std.debug.print("build: median {d:.1} ms, max {d:.1} ms; peak allocated beyond live {d:.1} MB ({d} rounds)\n", .{ ms(build_ns[ROUNDS / 2]), ms(build_ns[ROUNDS - 1]), @as(f64, @floatFromInt(peak_extra)) / 1e6, ROUNDS });
    std.debug.print("fence (revoke applied to all {d} shards installed): median {d:.1} ms, max {d:.1} ms\n", .{ SHARDS, ms(fence_ns[ROUNDS / 2]), ms(fence_ns[ROUNDS - 1]) });

    // Revokes one after another, each built: no key is accepted meanwhile.
    const row0 = stdx.time.monotonicNs();
    for (0..IN_A_ROW) |r| {
        const k: u64 = ROUNDS + r + 1;
        const rv: ae.KeyRevoke.Value = .{ .key_id = k, .principal_id = k };
        _ = try f.run(ae.KeyRevoke, .access_key_revoke, index, rv);
        const e = entry_mod.buildEntry(.access_key_revoke, 0, 1, index, index, try ae.KeyRevoke.encodeInto(&buf, rv));
        _ = b.applied(hub, locals[0].copy, &e, false);
        try b.buildAll(hub, &locals[0], f.read(), index, index, @intCast((ROUNDS + r) * 1000 + 1000));
        index += 1;
    }
    std.debug.print("{d} revokes in a row, each built: {d:.1} ms\n", .{ IN_A_ROW, ms(stdx.time.monotonicNs() - row0) });

    // A sweep of a full pool: every waiter another key's, the deny list full.
    for (0..hub.denied.slots.len) |i| _ = try hub.denied.deny(.{ .id = 1_000_000 + i, .sha256 = @splat(@truncate(i)) });
    var nos: usize = 0;
    const sweep0 = stdx.time.monotonicNs();
    for (0..machine.MAX_PRINCIPALS) |i| {
        const id: u64 = i + 1;
        if (locals[0].checkHeld(hub, .{ .principal = id, .key = id }, 1, "tenant-namespace-0063-x", .reader) != .ok) nos += 1;
    }
    std.debug.print("a sweep's judging of {d} waiters of as many keys: {d:.2} ms ({d} refused; their answers aren't timed)\n", .{ machine.MAX_PRINCIPALS, ms(stdx.time.monotonicNs() - sweep0), nos });

    try fullSweep(hub, &locals[0]);

    for (&locals) |*l| l.deinit(hub);
    hub.destroy();
}

/// One shard's sweep of a full pool, each waiter another key's and none of
/// them let into the namespace any more: its loop runs nothing else meanwhile.
fn fullSweep(hub: *hub_mod.Hub, local: *hub_mod.Local) !void {
    const pipe_fds = try stdx.io.pipe();
    defer for (pipe_fds) |fd| {
        _ = std.c.close(fd);
    };
    var shard = try Shard.init(std.heap.c_allocator, 0, 1, pipe_fds[0], null, src.storage.partition.Partition.DEFAULT_UAL_CAPACITY, 0, 0, .async_flush, 1, .single, .{}, .{});
    defer shard.deinit();
    shard.wireHandlerShardPtrs();
    _ = shard.applyCommitted();
    hub.client_keys = .require;
    shard.access_hub = hub;
    shard.access_local = local.*;
    defer {
        shard.access_hub = null;
        shard.access_local = .{};
    }
    const waiters = shard.waiter_pool.waiters.len;
    var clients: [64][2]std.posix.fd_t = undefined;
    for (&clients, 0..) |*pair, n| {
        if (std.c.socketpair(std.c.AF.UNIX, std.c.SOCK.STREAM, 0, pair) != 0) return error.NoSocket;
        const flags = std.c.fcntl(pair[0], std.c.F.GETFL, @as(c_int, 0));
        _ = std.c.fcntl(pair[0], std.c.F.SETFL, flags | @as(c_int, @bitCast(std.c.O{ .NONBLOCK = true })));
        const conn = try shard.addConnection(pair[0]);
        for (0..waiters / clients.len) |i| {
            const id: u64 = n * (waiters / clients.len) + i + 1;
            conn.asking = .{ .is = .{ .known = .{ .principal = id, .key = id } }, .seen = local.copy.?.stamp.build_seq, .home = .yes };
            if (!shard.waiter_pool.register(.{ .kind = .kv_get, .reply_to = conn.replyTo(), .request_id = id, .op = @backingInt(proto.OpCode.kv_get), .ns = .default, .key = "waited-for", .timeout_ms = 60_000 })) return error.PoolFull;
        }
        conn.asking = .nobody;
    }
    defer for (clients) |pair| {
        _ = std.c.close(pair[1]);
    };
    if (shard.waiter_pool.count != waiters) return error.PoolNotFull;
    const t0 = stdx.time.monotonicNs();
    shard.sweepWaiters();
    const took = stdx.time.monotonicNs() - t0;
    if (shard.waiter_pool.count != 0) return error.NotAllRefused;
    std.debug.print("a sweep that refuses {d} waiters of as many keys, answers sent: {d:.2} ms\n", .{ waiters, ms(took) });
}

fn ms(ns: u64) f64 {
    return @as(f64, @floatFromInt(ns)) / 1e6;
}
