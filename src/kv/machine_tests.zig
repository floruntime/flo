//! KV's apply and reads on the contract: answers, versions and history,
//! TTLs by the entry's stamp, transactions applied whole or not at all,
//! and per-namespace counts kept by the same entries.

const std = @import("std");
const testing = std.testing;
const entry_mod = @import("../storage/ual/entry.zig");
const kv_entries = @import("../protocol/kv_entries.zig");
const kv_ops = @import("../protocol/kv_ops.zig");
const schema = @import("../protocol/schema.zig");
const proto = @import("../protocol/proto.zig");
const txn = @import("txn.zig");
const machine = @import("machine.zig");
const state_mod = @import("state.zig");

const TestKv = machine.TestKv;
const NamespaceId = machine.NamespaceId;

/// `raw` in namespace `ns`, as state and single-key entries keep it.
fn at(comptime ns: NamespaceId, comptime raw: []const u8) *const [4 + raw.len]u8 {
    return comptime &(ns.bytes() ++ raw[0..raw.len].*);
}

/// `raw` in "default", as state and single-key entries keep it.
fn dk(comptime raw: []const u8) *const [4 + raw.len]u8 {
    return at(.default, raw);
}

/// Namespaces other than "default"; the KV machine needs no create for one.
const ORDERS: NamespaceId = .of(16);
const NS: NamespaceId = .of(17);
const A: NamespaceId = .of(18);
const AB: NamespaceId = .of(19);

/// `raw` in "default", as a read names it.
fn readKey(comptime raw: []const u8) machine.Key {
    return machine.Key.ofStored(dk(raw)).?;
}

/// `raw` in namespace `ns`, as state keeps it, written to `buf`.
fn in(buf: *[@import("../protocol/limits.zig").MAX_KV_KEY]u8, ns: NamespaceId, raw: []const u8) []const u8 {
    return machine.Key.init(buf, ns, raw).stored;
}
const Entry = entry_mod.Entry;
const Version = machine.Version;

/// KV entry `entry_type` carrying `payload`, at `index`, stamped `stamp`.
fn testEntry(buf: []u8, comptime entry_type: entry_mod.EntryType, payload: kv_entries.Payload(@backingInt(entry_type)).Value, index: u64, stamp: u64) Entry {
    const bytes = kv_entries.Payload(@backingInt(entry_type)).encodeInto(buf, payload) catch unreachable;
    return entry_mod.buildEntry(entry_type, 0, 1, index, stamp, bytes);
}

/// A put of `value` at `key`, with a TTL unless it is 0.
fn putEntry(buf: []u8, key: []const u8, value: []const u8, index: u64, stamp: u64, ttl_ms: u64) Entry {
    return testEntry(buf, .kv_put, .{ .key = key, .value = value, .ttl_ms = if (ttl_ms == 0) null else ttl_ms, .condition = .always, .cas_version = null }, index, stamp);
}

const TestReadClock = struct {
    ns: u64,

    fn read(ctx: ?*const anyopaque) u64 {
        const self: *const TestReadClock = @ptrCast(@alignCast(ctx.?));
        return self.ns;
    }
};

fn historyOf(kv: *TestKv, stored: []const u8, before: ?u64, out: []Version) usize {
    var it = kv.state().history(machine.Key.ofStored(stored).?, before);
    var n: usize = 0;
    while (it.next()) |v| : (n += 1) {
        if (n == out.len) break;
        out[n] = v;
    }
    return n;
}

const STAMP: u64 = 1_000 * std.time.ns_per_s;

test "kv machine: an apply answers from what it did: the version set, whether a delete found the key, a refused incr" {
    var kv = TestKv.init(testing.allocator);
    defer kv.deinit();
    var buf: [256]u8 = undefined;

    var r = try kv.apply(&putEntry(&buf, dk("k"), "v", 1, STAMP, 0));
    var rd = r.reader();
    try testing.expectEqual(@as(?u64, 1), rd.int(u64));
    r = try kv.apply(&putEntry(&buf, dk("k"), "w", 2, STAMP, 0));
    rd = r.reader();
    try testing.expectEqual(@as(?u64, 2), rd.int(u64));

    // A delete says whether the key was there when it applied.
    r = try kv.apply(&testEntry(&buf, .kv_delete, .{ .key = dk("k"), .cas_version = null }, 3, STAMP));
    rd = r.reader();
    try testing.expectEqual(@as(?u8, 1), rd.int(u8));
    r = try kv.apply(&testEntry(&buf, .kv_delete, .{ .key = dk("k"), .cas_version = null }, 4, STAMP));
    rd = r.reader();
    try testing.expectEqual(@as(?u8, 0), rd.int(u8));
    // One whose TTL ran out by the delete's stamp wasn't there either.
    _ = try kv.apply(&putEntry(&buf, dk("t"), "v", 5, STAMP, 1_000));
    r = try kv.apply(&testEntry(&buf, .kv_delete, .{ .key = dk("t"), .cas_version = null }, 6, STAMP + 2 * std.time.ns_per_s));
    rd = r.reader();
    try testing.expectEqual(@as(?u8, 0), rd.int(u8));

    // An incr that would overflow changes nothing and is refused.
    var max: [8]u8 = undefined;
    std.mem.writeInt(i64, &max, std.math.maxInt(i64), .little);
    _ = try kv.apply(&putEntry(&buf, dk("c"), &max, 7, STAMP, 0));
    r = try kv.apply(&testEntry(&buf, .kv_incr, .{ .key = dk("c"), .delta = 1 }, 8, STAMP));
    try testing.expectEqual(proto.StatusCode.bad_request, r.refused().?.status);
    try testing.expectEqualStrings(machine.INCR_OVERFLOW, r.refused().?.refusal.message);
    try testing.expectEqual(std.math.maxInt(i64), std.mem.readInt(i64, kv.state().get(dk("c")).?.value[0..8], .little));
    try testing.expectEqual(@as(u64, 1), kv.state().get(dk("c")).?.version);
    // One on a value that isn't a counter is refused too.
    _ = try kv.apply(&putEntry(&buf, dk("s"), "text", 9, STAMP, 0));
    r = try kv.apply(&testEntry(&buf, .kv_incr, .{ .key = dk("s"), .delta = 1 }, 10, STAMP));
    try testing.expectEqualStrings(machine.NOT_A_COUNTER, r.refused().?.refusal.message);
    // One that applies answers the key's version and value.
    r = try kv.apply(&testEntry(&buf, .kv_incr, .{ .key = dk("n"), .delta = 5 }, 11, STAMP));
    rd = r.reader();
    try testing.expectEqual(@as(?u64, 1), rd.int(u64));
    try testing.expectEqual(@as(?i64, 5), rd.int(i64));
    // An expire of a key that's gone is refused as not found.
    r = try kv.apply(&testEntry(&buf, .kv_expire, .{ .key = dk("gone"), .ttl_ms = 10, .cas_version = null }, 12, STAMP));
    try testing.expectEqual(proto.StatusCode.not_found, r.refused().?.status);
}

test "kv machine: history is the current version, then the older ones newest first, from below a version when given" {
    var kv = TestKv.init(testing.allocator);
    defer kv.deinit();
    try kv.put(dk("k"), "v1", 100);
    try kv.put(dk("k"), "v2", 200);
    try kv.put(dk("k"), "v3", 300);

    var hist: [10]Version = undefined;
    try testing.expectEqual(@as(usize, 3), historyOf(&kv, dk("k"), null, &hist));
    for (hist[0..3], [_][]const u8{ "v3", "v2", "v1" }, [_]u64{ 3, 2, 1 }) |v, value, version| {
        try testing.expectEqualStrings(value, v.value);
        try testing.expectEqual(version, v.version);
    }
    try testing.expectEqual(@as(usize, 2), historyOf(&kv, dk("k"), 3, &hist));
    try testing.expectEqual(@as(u64, 2), hist[0].version);
    try testing.expectEqual(@as(usize, 0), historyOf(&kv, dk("k"), 1, &hist));
    try testing.expect(kv.state().history(readKey("k"), 1).exists());
    try testing.expect(!kv.state().history(readKey("missing"), null).exists());
    // Another key that starts with this one keeps its own history.
    try kv.put(dk("kk"), "x", 400);
    try testing.expectEqual(@as(usize, 3), historyOf(&kv, dk("k"), null, &hist));
}

test "kv machine: a delete drops the history: its tombstone is all the key keeps" {
    var kv = TestKv.init(testing.allocator);
    defer kv.deinit();
    var buf: [64]u8 = undefined;
    try kv.put(dk("k"), "v1", 100);
    try kv.put(dk("k"), "v2", 100);
    _ = try kv.apply(&testEntry(&buf, .kv_delete, .{ .key = dk("k"), .cas_version = null }, 3, 200));

    var hist: [10]Version = undefined;
    try testing.expectEqual(@as(usize, 1), historyOf(&kv, dk("k"), null, &hist));
    try testing.expect(hist[0].tombstone);
    try testing.expectEqual(@as(u64, 3), hist[0].version);
    try testing.expectEqual(@as(usize, 0), kv.store.family(machine.History.ID).count);
    try testing.expectEqual(machine.Counts{ .live = 0, .bytes = 1 }, kv.state().countsOf(.default));
}

test "kv machine: history keeps at most HISTORY_MAX_VERSIONS older versions, oldest evicted first" {
    var kv = TestKv.init(testing.allocator);
    defer kv.deinit();
    const total = kv_ops.HISTORY_MAX_VERSIONS + 3;
    for (0..total) |i| {
        var buf: [8]u8 = undefined;
        try kv.put(dk("k"), std.fmt.bufPrint(&buf, "v{d}", .{i}) catch unreachable, @intCast((i + 1) * 100));
    }
    var hist: [kv_ops.MAX_HISTORY + 1]Version = undefined;
    try testing.expectEqual(@as(usize, kv_ops.MAX_HISTORY), historyOf(&kv, dk("k"), null, &hist));
    try testing.expectEqual(@as(u64, total), hist[0].version);
    // The oldest kept: versions 1 and 2 are gone.
    try testing.expectEqual(@as(u64, total - kv_ops.HISTORY_MAX_VERSIONS), hist[kv_ops.MAX_HISTORY - 1].version);
    const counts = kv.state().countsOf(.default);
    try testing.expectEqual(@as(u64, 2), counts.history_evicted);
    var charged: u64 = 0;
    for (hist[1..kv_ops.MAX_HISTORY]) |v| charged += v.value.len + kv_ops.HISTORY_ENTRY_COST;
    try testing.expectEqual(charged, counts.history_bytes);
    try testing.expectEqual(@as(u64, kv_ops.HISTORY_MAX_VERSIONS), kv.store.family(machine.History.ID).count);
}

test "kv machine: history keeps at most HISTORY_MAX_BYTES, but always the newest older version" {
    var kv = TestKv.init(testing.allocator);
    defer kv.deinit();
    // 4 KiB values: 15 fit under 64 KiB with their 64-byte charges.
    const value: [4096]u8 = @splat('s');
    for (0..20) |_| try kv.put(dk("k"), &value, 0);
    var hist: [kv_ops.MAX_HISTORY]Version = undefined;
    const per = value.len + kv_ops.HISTORY_ENTRY_COST;
    const kept = kv_ops.HISTORY_MAX_BYTES / per;
    try testing.expectEqual(1 + kept, historyOf(&kv, dk("k"), null, &hist));
    try testing.expectEqual(@as(u64, kept * per), kv.state().countsOf(.default).history_bytes);
    try testing.expectEqual(@as(u64, 19 - kept), kv.state().countsOf(.default).history_evicted);

    // One value larger than the whole budget evicts everything older, and
    // is itself kept once something overwrites it.
    const big = try testing.allocator.alloc(u8, kv_ops.HISTORY_MAX_BYTES + 1);
    defer testing.allocator.free(big);
    @memset(big, 'b');
    var buf: [kv_ops.HISTORY_MAX_BYTES + 64]u8 = undefined;
    _ = try kv.apply(&putEntry(&buf, dk("k"), big, kv.index + 1, 0, 0));
    try testing.expectEqual(@as(u64, 20 - kept), kv.state().countsOf(.default).history_evicted);
    const bigger = try testing.allocator.alloc(u8, big.len + 1);
    defer testing.allocator.free(bigger);
    @memset(bigger, 'a');
    _ = try kv.apply(&putEntry(&buf, dk("k"), bigger, kv.index + 1, 0, 0));
    try testing.expectEqual(@as(u64, 20), kv.state().countsOf(.default).history_evicted);
    try testing.expectEqual(@as(usize, 2), historyOf(&kv, dk("k"), null, &hist));
    try testing.expectEqual(big.len, hist[1].value.len);
    try testing.expectEqual(@as(u64, big.len + kv_ops.HISTORY_ENTRY_COST), kv.state().countsOf(.default).history_bytes);

    // A smaller value drops the history, evicting nothing by the bounds.
    try kv.put(dk("k"), "after", 0);
    try testing.expectEqual(@as(usize, 1), historyOf(&kv, dk("k"), null, &hist));
    try testing.expectEqual(@as(u64, 0), kv.state().countsOf(.default).history_bytes);
    try testing.expectEqual(@as(u64, 20), kv.state().countsOf(.default).history_evicted);
}

test "kv machine: a namespace's counts follow its keys: live keys, bytes and history" {
    var kv = TestKv.init(testing.allocator);
    defer kv.deinit();
    var buf: [64]u8 = undefined;
    // A key counts its bytes as the client named it, not its namespace's id.
    try kv.put(at(NS, "a"), "123456", 0);
    try testing.expectEqual(machine.Counts{ .live = 1, .bytes = 7 }, kv.state().countsOf(NS));
    try kv.put(at(NS, "a"), "1234567", 0);
    try testing.expectEqual(machine.Counts{ .live = 1, .bytes = 8, .history_bytes = 6 + kv_ops.HISTORY_ENTRY_COST }, kv.state().countsOf(NS));
    // A smaller value keeps no history.
    try kv.put(at(NS, "a"), "x", 0);
    try testing.expectEqual(machine.Counts{ .live = 1, .bytes = 2 }, kv.state().countsOf(NS));
    _ = try kv.apply(&testEntry(&buf, .kv_delete, .{ .key = at(NS, "a"), .cas_version = null }, 4, 0));
    try testing.expectEqual(machine.Counts{ .live = 0, .bytes = 1 }, kv.state().countsOf(NS));
    try testing.expectEqual(machine.Counts{}, kv.state().countsOf(.default));
}

test "kv machine: a TTL runs out a TTL after the stamp of the entry that set it, on every replica alike, and reads judge it by the read clock" {
    var kv = TestKv.init(testing.allocator);
    defer kv.deinit();
    var clock: TestReadClock = .{ .ns = 0 };
    var st = kv.state();
    st.read_clock = .{ .ctx = &clock, .now_ns = TestReadClock.read };
    var buf: [128]u8 = undefined;
    _ = try kv.apply(&putEntry(&buf, dk("k"), "v", 1, STAMP, 5_000));
    try testing.expectEqual(STAMP + 5 * std.time.ns_per_s, st.getRaw(dk("k")).?.expiry_ns);

    var names: [4][]const u8 = undefined;
    clock.ns = STAMP + 5 * std.time.ns_per_s - 1;
    try testing.expect(st.get(dk("k")) != null);
    try testing.expectEqual(@as(usize, 1), st.scanKeyNames(.default, "", null, &names));
    clock.ns += 1;
    try testing.expect(st.get(dk("k")) == null);
    try testing.expectEqual(@as(usize, 0), st.scanKeyNames(.default, "", null, &names));

    // An expire counts from its own entry's stamp; a TTL of 0 clears it.
    _ = try kv.apply(&putEntry(&buf, dk("t"), "v", 2, STAMP, 1_000));
    _ = try kv.apply(&testEntry(&buf, .kv_expire, .{ .key = dk("t"), .ttl_ms = 60_000, .cas_version = null }, 3, STAMP + 500 * std.time.ns_per_ms));
    try testing.expectEqual(STAMP + 60_500 * std.time.ns_per_ms, st.getRaw(dk("t")).?.expiry_ns);
    // An expire is no new version.
    try testing.expectEqual(@as(u64, 1), st.getRaw(dk("t")).?.version);
    _ = try kv.apply(&testEntry(&buf, .kv_expire, .{ .key = dk("t"), .ttl_ms = 0, .cas_version = null }, 4, STAMP + std.time.ns_per_s));
    try testing.expectEqual(@as(u64, 0), st.getRaw(dk("t")).?.expiry_ns);
}

test "kv machine: a key whose TTL ran out by an entry's stamp is gone to that entry: incr starts again from zero and expire finds nothing" {
    var kv = TestKv.init(testing.allocator);
    defer kv.deinit();
    const st = kv.state();
    var buf: [128]u8 = undefined;
    var counter: [8]u8 = undefined;
    std.mem.writeInt(i64, &counter, 7, .little);
    _ = try kv.apply(&putEntry(&buf, dk("c"), &counter, 1, STAMP, 1_000));
    _ = try kv.apply(&testEntry(&buf, .kv_incr, .{ .key = dk("c"), .delta = 1 }, 2, STAMP + 999 * std.time.ns_per_ms));
    try testing.expectEqual(@as(i64, 8), std.mem.readInt(i64, st.getRaw(dk("c")).?.value[0..8], .little));
    _ = try kv.apply(&putEntry(&buf, dk("c"), &counter, 3, STAMP + 2 * std.time.ns_per_s, 1_000));
    _ = try kv.apply(&testEntry(&buf, .kv_incr, .{ .key = dk("c"), .delta = 1 }, 4, STAMP + 3 * std.time.ns_per_s));
    try testing.expectEqual(@as(i64, 1), std.mem.readInt(i64, st.getRaw(dk("c")).?.value[0..8], .little));
    try testing.expectEqual(@as(u64, 0), st.getRaw(dk("c")).?.expiry_ns);

    _ = try kv.apply(&putEntry(&buf, dk("t"), "v", 5, STAMP, 1_000));
    const r = try kv.apply(&testEntry(&buf, .kv_expire, .{ .key = dk("t"), .ttl_ms = 60_000, .cas_version = null }, 6, STAMP + std.time.ns_per_s));
    try testing.expect(r.refused() != null);
    try testing.expectEqual(STAMP + std.time.ns_per_s, st.getRaw(dk("t")).?.expiry_ns);
}

const Batch = struct { payload: []u8, entry: Entry };

fn batchEntry(ops: []const txn.TxnOp, index: u64, stamp: u64) !Batch {
    return batchEntryIn(.default, ops, index, stamp);
}

/// A transaction's batch of `ops` in namespace `ns`.
fn batchEntryIn(ns: NamespaceId, ops: []const txn.TxnOp, index: u64, stamp: u64) !Batch {
    const payload = try txn.encodeBatch(testing.allocator, ns, ops);
    return .{ .payload = payload, .entry = entry_mod.buildEntry(.kv_batch, 0, 1, index, stamp, payload) };
}

test "kv machine: a transaction's TTLs count from its batch's stamp" {
    var kv = TestKv.init(testing.allocator);
    defer kv.deinit();
    var eb: [64]u8 = undefined;
    _ = try kv.apply(&putEntry(&eb, dk("t"), "v", 1, STAMP, 0));
    const later = STAMP + 10 * std.time.ns_per_s;
    const b = try batchEntry(&.{
        .{ .kind = .put, .key = @constCast("p"), .value = @constCast("v"), .ttl_ms = 2_000 },
        .{ .kind = .expire, .key = @constCast("t"), .value = @constCast(""), .ttl_ms = 30_000 },
    }, 2, later);
    defer testing.allocator.free(b.payload);
    _ = try kv.apply(&b.entry);
    try testing.expectEqual(later + 2 * std.time.ns_per_s, kv.state().getRaw(dk("p")).?.expiry_ns);
    try testing.expectEqual(later + 30 * std.time.ns_per_s, kv.state().getRaw(dk("t")).?.expiry_ns);
}

test "kv machine: a transaction whose incr or expire fails applies none of its writes and says which op" {
    var kv = TestKv.init(testing.allocator);
    defer kv.deinit();
    var eb: [64]u8 = undefined;
    _ = try kv.apply(&putEntry(&eb, dk("text"), "not a counter", 1, STAMP, 0));
    const before = kv.store.family(machine.Values.ID).count;
    var delta: [8]u8 = undefined;
    std.mem.writeInt(i64, &delta, 1, .little);
    for ([_]txn.TxnOp{
        .{ .kind = .incr, .key = @constCast("text"), .value = &delta, .ttl_ms = 0 },
        .{ .kind = .expire, .key = @constCast("missing"), .value = @constCast(""), .ttl_ms = 1_000 },
    }) |failing| {
        const b = try batchEntry(&.{
            .{ .kind = .put, .key = @constCast("a"), .value = @constCast("1"), .ttl_ms = 0 },
            .{ .kind = .delete, .key = @constCast("other"), .value = @constCast(""), .ttl_ms = 0 },
            failing,
        }, kv.index + 1, STAMP);
        defer testing.allocator.free(b.payload);
        const r = try kv.apply(&b.entry);
        const refusal = r.refused().?.refusal;
        try testing.expect(std.mem.indexOf(u8, refusal.message, "op 3:") != null);
        try testing.expect(std.mem.indexOf(u8, refusal.message, "nothing in the transaction applied") != null);
        try testing.expect(kv.state().get(dk("a")) == null);
        try testing.expectEqualStrings("not a counter", kv.state().get(dk("text")).?.value);
        try testing.expectEqual(before, kv.store.family(machine.Values.ID).count);
    }
}

test "kv machine: a batch that doesn't decode whole, or breaks a kind's rule, applies nothing" {
    var kv = TestKv.init(testing.allocator);
    defer kv.deinit();
    const b = try batchEntry(&.{
        .{ .kind = .put, .key = @constCast("a"), .value = @constCast("1"), .ttl_ms = 0 },
        .{ .kind = .put, .key = @constCast("b"), .value = @constCast("2"), .ttl_ms = 0 },
    }, 1, 0);
    defer testing.allocator.free(b.payload);
    // Cut inside the second op: the first must not apply on its own.
    for (1..b.payload.len) |n| {
        try testing.expectError(error.Halt, kv.apply(&entry_mod.buildEntry(.kv_batch, 0, 1, 1, 0, b.payload[0..n])));
        try testing.expect(kv.state().get(dk("a")) == null);
    }
    // A delete carrying a value decodes, but breaks its kind's rule.
    var buf: [64]u8 = undefined;
    var w: schema.Writer = .{ .buf = &buf };
    try kv_entries.encodeBatch(&w, NamespaceId.default.int(), &.{
        .{ .kind = .put, .key = "a", .value = "1", .ttl_ms = null, .delta = null, .condition = .always, .cas_version = null },
        .{ .kind = .delete, .key = "b", .value = "x", .ttl_ms = null, .delta = null, .condition = .always, .cas_version = null },
    });
    try testing.expectError(error.Halt, kv.apply(&entry_mod.buildEntry(.kv_batch, 0, 1, 1, 0, w.written())));
    try testing.expect(kv.state().get(dk("a")) == null);
}

/// Live keys counted from the values family, per namespace.
fn recountLive(kv: *TestKv, ns: NamespaceId) u64 {
    var pb: [machine.MAX_KEY]u8 = undefined;
    var r = (@import("../contract/view.zig").ReadView{ .store = &kv.store }).range(machine.Values, @import("../contract/view.zig").idKey(&pb, ns, "") catch unreachable);
    var n: u64 = 0;
    while (r.next() catch unreachable) |item| n += @intFromBool(!item.value.tombstone);
    return n;
}

test "kv machine: live keys are counted per namespace as apply makes and removes them, and a replay counts the same" {
    var kv = TestKv.init(testing.allocator);
    defer kv.deinit();
    var bufs: [12][96]u8 = undefined;
    const b = try batchEntryIn(ORDERS, &.{
        .{ .kind = .put, .key = @constCast("b1"), .value = @constCast("v"), .ttl_ms = 0 },
        .{ .kind = .put, .key = @constCast("b2"), .value = @constCast("v"), .ttl_ms = 0 },
        .{ .kind = .delete, .key = @constCast("b1"), .value = @constCast(""), .ttl_ms = 0 },
    }, 10, STAMP);
    defer testing.allocator.free(b.payload);
    const Step = struct { entry: Entry, orders: u64, default: u64 };
    const steps = [_]Step{
        .{ .entry = putEntry(&bufs[0], at(ORDERS, "a"), "1", 1, STAMP, 0), .orders = 1, .default = 0 },
        .{ .entry = putEntry(&bufs[1], at(ORDERS, "a"), "2", 2, STAMP, 0), .orders = 1, .default = 0 }, // overwrite
        .{ .entry = putEntry(&bufs[2], dk("plain"), "1", 3, STAMP, 0), .orders = 1, .default = 1 },
        .{ .entry = testEntry(&bufs[3], .kv_delete, .{ .key = at(ORDERS, "missing"), .cas_version = null }, 4, STAMP), .orders = 1, .default = 1 },
        .{ .entry = testEntry(&bufs[4], .kv_delete, .{ .key = at(ORDERS, "a"), .cas_version = null }, 5, STAMP), .orders = 0, .default = 1 },
        .{ .entry = testEntry(&bufs[5], .kv_delete, .{ .key = at(ORDERS, "a"), .cas_version = null }, 6, STAMP), .orders = 0, .default = 1 }, // again
        .{ .entry = putEntry(&bufs[6], at(ORDERS, "a"), "3", 7, STAMP, 0), .orders = 1, .default = 1 }, // back from a tombstone
        .{ .entry = testEntry(&bufs[7], .kv_incr, .{ .key = at(ORDERS, "n"), .delta = 1 }, 8, STAMP), .orders = 2, .default = 1 },
        .{ .entry = testEntry(&bufs[8], .kv_incr, .{ .key = at(ORDERS, "n"), .delta = 1 }, 9, STAMP), .orders = 2, .default = 1 },
        .{ .entry = b.entry, .orders = 3, .default = 1 },
        // A TTL that runs out removes nothing: the key counts until overwritten.
        .{ .entry = putEntry(&bufs[9], dk("plain"), "t", 11, STAMP, 1), .orders = 3, .default = 1 },
        .{ .entry = testEntry(&bufs[10], .kv_expire, .{ .key = at(ORDERS, "a"), .ttl_ms = 1, .cas_version = null }, 12, STAMP + std.time.ns_per_s), .orders = 3, .default = 1 },
    };
    for (steps) |step| {
        _ = try kv.apply(&step.entry);
        try testing.expectEqual(step.orders, kv.state().liveKeys(ORDERS));
        try testing.expectEqual(step.default, kv.state().liveKeys(.default));
        try testing.expectEqual(recountLive(&kv, ORDERS), kv.state().liveKeys(ORDERS));
        try testing.expectEqual(recountLive(&kv, .default), kv.state().liveKeys(.default));
    }

    // The same log applied again, as at boot or on a follower, holds the
    // same bytes in every family.
    var replay = TestKv.init(testing.allocator);
    defer replay.deinit();
    for (steps) |step| _ = try replay.apply(&step.entry);
    const store_mod = @import("../contract/store.zig");
    for ([_]u16{ machine.Values.ID, machine.History.ID, machine.NsCounts.ID }) |fam| {
        try testing.expectEqual(store_mod.checksum(&kv.store, fam), store_mod.checksum(&replay.store, fam));
    }
}

test "kv machine: out of memory at any allocation leaves every family as it was" {
    const run = struct {
        fn f(allocator: std.mem.Allocator) !void {
            var kv = TestKv.init(allocator);
            defer kv.deinit();
            var buf: [96]u8 = undefined;
            try kv.put(at(NS, "a"), "1", STAMP);
            _ = try kv.apply(&testEntry(&buf, .kv_delete, .{ .key = at(NS, "a"), .cas_version = null }, kv.index + 1, STAMP));
            try kv.put(at(NS, "a"), "2", STAMP);
            try kv.put(at(NS, "b"), "1", STAMP);
            std.testing.expectEqual(recountLive(&kv, NS), kv.state().liveKeys(NS)) catch @panic("count disagrees with the keys");
        }
    }.f;
    try std.testing.checkAllAllocationFailures(testing.allocator, run, .{});
}

test "kv machine: keys of one namespace never reach another's, the default namespace's included" {
    var kv = TestKv.init(testing.allocator);
    defer kv.deinit();
    var buf: [64]u8 = undefined;
    try kv.put(at(A, "k"), "a-value", 0);
    try kv.put(dk("k"), "default-value", 0);
    try kv.put(at(AB, "k"), "ab-value", 0);
    try kv.put(at(AB, "k2"), "ab-value", 0);
    _ = try kv.apply(&putEntry(&buf, dk("k"), "default-again", kv.index + 1, 0, 0));
    const st = kv.state();
    try testing.expectEqualStrings("a-value", st.get(at(A, "k")).?.value);
    try testing.expectEqualStrings("default-again", st.get(dk("k")).?.value);
    try testing.expectEqualStrings("ab-value", st.getIn(AB, "k").?.value);
    // Each key keeps its own history: two versions here, one in A.
    var hist: [4]Version = undefined;
    try testing.expectEqual(@as(usize, 2), historyOf(&kv, dk("k"), null, &hist));
    try testing.expectEqual(@as(usize, 1), historyOf(&kv, at(A, "k"), null, &hist));
    var names: [4][]const u8 = undefined;
    try testing.expectEqual(@as(usize, 1), st.scanKeyNames(A, "", null, &names));
    try testing.expectEqualStrings("k", names[0]);
    try testing.expectEqual(@as(usize, 1), st.scanKeyNames(.default, "", null, &names));
    try testing.expectEqual(@as(usize, 2), st.scanKeyNames(AB, "k", null, &names));
    // A namespace no key is in, and the id that names none, hold nothing.
    try testing.expectEqual(@as(usize, 0), st.scanKeyNames(.of(99), "", null, &names));
    try testing.expectEqual(@as(usize, 0), st.scanKeyNames(.invalid, "", null, &names));
    try testing.expectEqual(@as(u64, 1), st.liveKeys(A));
    try testing.expectEqual(@as(u64, 2), st.liveKeys(AB));
}

test "kv machine: a key with no namespace halts its entry, a put's, a patch's or a transaction's, before anything changes" {
    var kv = TestKv.init(testing.allocator);
    defer kv.deinit();
    try kv.put(dk("k"), "v", 0);
    const store_mod = @import("../contract/store.zig");
    const before = store_mod.checksum(&kv.store, machine.Values.ID);
    var buf: [64]u8 = undefined;
    // Id 0 names no namespace, and a key too short for an id has none.
    try testing.expectError(error.Halt, kv.apply(&putEntry(&buf, at(.invalid, "k"), "v", 2, 0, 0)));
    try testing.expectError(error.Halt, kv.apply(&putEntry(&buf, "k", "v", 2, 0, 0)));
    const b = try batchEntryIn(.invalid, &.{
        .{ .kind = .put, .key = @constCast("a"), .value = @constCast("1"), .ttl_ms = 0 },
        .{ .kind = .delete, .key = @constCast("k"), .value = @constCast(""), .ttl_ms = 0 },
    }, 3, 0);
    defer testing.allocator.free(b.payload);
    try testing.expectError(error.Halt, kv.apply(&b.entry));
    try testing.expectError(error.Halt, patch(&kv, at(.invalid, "k"), "$", "{}"));
    try testing.expectEqual(before, store_mod.checksum(&kv.store, machine.Values.ID));
    try testing.expectEqual(@as(u64, 0), kv.store.undeclared_keys);
}

/// A namespace's live keys, stored bytes and history charge, counted from
/// the families themselves.
fn recount(kv: *TestKv, ns: NamespaceId) machine.Counts {
    const view_mod = @import("../contract/view.zig");
    const read: view_mod.ReadView = .{ .store = &kv.store };
    var pb: [machine.MAX_KEY]u8 = undefined;
    const prefix = view_mod.idKey(&pb, ns, "") catch unreachable;
    var c: machine.Counts = .{};
    var values = read.range(machine.Values, prefix);
    while (values.next() catch unreachable) |item| {
        // The key as the client named it, after the namespace's id.
        const raw = item.key[prefix.len..];
        c.live += @intFromBool(!item.value.tombstone);
        c.bytes += raw.len + item.value.value.len;
    }
    var history = read.range(machine.History, prefix);
    while (history.next() catch unreachable) |item| c.history_bytes += item.value.charge();
    return c;
}

test "kv machine: random entries keep every namespace's counts equal to a recount of its keys" {
    var prng = std.Random.DefaultPrng.init(0xC0_47);
    const rand = prng.random();
    const namespaces = [_]NamespaceId{ .default, A, AB };
    for (0..8) |_| {
        var kv = TestKv.init(testing.allocator);
        defer kv.deinit();
        var big: [20_000]u8 = undefined;
        @memset(&big, 'v');
        for (0..300) |_| {
            var nb: [16]u8 = undefined;
            var kb: [@import("../protocol/limits.zig").MAX_KV_KEY]u8 = undefined;
            const ns = namespaces[rand.uintLessThan(usize, namespaces.len)];
            const name = std.fmt.bufPrint(&nb, "k{d}", .{rand.uintLessThan(u8, 6)}) catch unreachable;
            const qkey = in(&kb, ns, name);
            const stamp = STAMP + @as(u64, rand.uintLessThan(u32, 4)) * std.time.ns_per_s;
            const buf = try testing.allocator.alloc(u8, 24_000);
            defer testing.allocator.free(buf);
            var delta: [8]u8 = undefined;
            std.mem.writeInt(i64, &delta, rand.intRangeAtMost(i64, -3, 3), .little);
            switch (rand.uintLessThan(u8, 6)) {
                0, 1 => _ = try kv.apply(&putEntry(buf, qkey, big[0..rand.uintLessThan(usize, big.len)], kv.index + 1, stamp, if (rand.boolean()) 0 else 1_500)),
                2 => _ = try kv.apply(&testEntry(buf, .kv_delete, .{ .key = qkey, .cas_version = null }, kv.index + 1, stamp)),
                3 => _ = try kv.apply(&testEntry(buf, .kv_incr, .{ .key = qkey, .delta = std.mem.readInt(i64, &delta, .little) }, kv.index + 1, stamp)),
                4 => _ = try kv.apply(&testEntry(buf, .kv_expire, .{ .key = qkey, .ttl_ms = rand.uintLessThan(u32, 3_000), .cas_version = null }, kv.index + 1, stamp)),
                else => {
                    const b = try batchEntryIn(ns, &.{
                        .{ .kind = .put, .key = @constCast(name), .value = big[0..rand.uintLessThan(usize, 4_000)], .ttl_ms = 0 },
                        .{ .kind = .incr, .key = @constCast(name), .value = &delta, .ttl_ms = 0 },
                    }, kv.index + 1, stamp);
                    defer testing.allocator.free(b.payload);
                    _ = try kv.apply(&b.entry);
                },
            }
            for (namespaces) |n| {
                const kept = kv.state().countsOf(n);
                const counted = recount(&kv, n);
                try testing.expectEqual(counted.live, kept.live);
                try testing.expectEqual(counted.bytes, kept.bytes);
                try testing.expectEqual(counted.history_bytes, kept.history_bytes);
            }
        }
    }
}

fn patch(kv: *TestKv, key: []const u8, path: []const u8, document: ?[]const u8) !@import("../storage/persistence.zig").Result {
    var buf: [512]u8 = undefined;
    return kv.apply(&testEntry(&buf, .kv_json_patch, .{ .key = key, .path = path, .document = document }, kv.index + 1, STAMP));
}

test "kv machine: JSON patches merge at apply, so two built from the same document both land" {
    var kv = TestKv.init(testing.allocator);
    defer kv.deinit();
    _ = try patch(&kv, dk("doc"), "$", "{\"a\":0,\"b\":0}");
    // Both clients read version 1 and proposed: each change merges with
    // what the entry before it left.
    _ = try patch(&kv, dk("doc"), "$.a", "1");
    var r = try patch(&kv, dk("doc"), "$.b", "2");
    var rd = r.reader();
    try testing.expectEqual(@as(?u64, 3), rd.int(u64));
    const json_path = @import("../util/json_path.zig");
    for ([_][2][]const u8{ .{ "$.a", "1" }, .{ "$.b", "2" } }) |want| {
        const got = try json_path.jsonPathGet(testing.allocator, kv.state().get(dk("doc")).?.value, want[0]);
        defer testing.allocator.free(got);
        try testing.expectEqualStrings(want[1], got);
    }
    try testing.expectEqual(machine.ValueType.json, kv.state().get(dk("doc")).?.value_type);
}

test "kv machine: a JSON patch sets $ on a missing key, deletes the key at $, and refuses what the merge can't take" {
    var kv = TestKv.init(testing.allocator);
    defer kv.deinit();
    // Not there: only the whole document can be set.
    try testing.expectEqual(proto.Reason.not_found, (try patch(&kv, dk("doc"), "$.a", "1")).refused().?.refusal.reason);
    try testing.expectEqual(proto.Reason.not_found, (try patch(&kv, dk("doc"), "$", null)).refused().?.refusal.reason);
    try testing.expect(kv.state().getRaw(dk("doc")) == null);
    _ = try patch(&kv, dk("doc"), "$", "{\"a\":{\"x\":1}}");
    // A path with nothing at it, or a value that isn't JSON: refused, unchanged.
    try testing.expectEqual(proto.Reason.not_found, (try patch(&kv, dk("doc"), "$.nope.deeper", "1")).refused().?.refusal.reason);
    try kv.put(dk("text"), "not json", STAMP);
    try testing.expectEqual(proto.Reason.wrong_type, (try patch(&kv, dk("text"), "$.a", "1")).refused().?.refusal.reason);
    try testing.expectEqual(@as(u64, 1), kv.state().get(dk("doc")).?.version);
    // A path deleted leaves the rest; $ deleted takes the key, answering 0.
    var r = try patch(&kv, dk("doc"), "$.a.x", null);
    var rd = r.reader();
    try testing.expectEqual(@as(?u64, 2), rd.int(u64));
    try testing.expectEqualStrings("{\"a\":{}}", kv.state().get(dk("doc")).?.value);
    r = try patch(&kv, dk("doc"), "$", null);
    rd = r.reader();
    try testing.expectEqual(@as(?u64, 0), rd.int(u64));
    try testing.expect(kv.state().get(dk("doc")) == null);
    // "text" is the one live key left.
    try testing.expectEqual(@as(u64, 1), kv.state().liveKeys(.default));
}

test "kv machine: a JSON patch whose merge outgrows a value is refused and changes nothing" {
    var kv = TestKv.init(testing.allocator);
    defer kv.deinit();
    const gpa = testing.allocator;
    const buf = try gpa.alloc(u8, kv_ops.MAX_DOCUMENT + kv_ops.MAX_PATH + 256);
    defer gpa.free(buf);
    // A document as large as a patch may carry, then a field that grows it past a value.
    const doc = try gpa.alloc(u8, kv_ops.MAX_DOCUMENT);
    defer gpa.free(doc);
    @memset(doc, 'x');
    @memcpy(doc[0..6], "{\"a\":\"");
    @memcpy(doc[doc.len - 2 ..], "\"}");
    _ = try kv.apply(&testEntry(buf, .kv_json_patch, .{ .key = dk("doc"), .path = "$", .document = doc }, kv.index + 1, STAMP));
    const field = doc[5 .. doc.len - 1];
    const r = try kv.apply(&testEntry(buf, .kv_json_patch, .{ .key = dk("doc"), .path = "$.b", .document = field }, kv.index + 1, STAMP));
    try testing.expectEqual(proto.Reason.field_too_long, (r.refused() orelse return error.TestExpectedRefusal).refusal.reason);
    try testing.expectEqual(@as(u64, 1), kv.state().get(dk("doc")).?.version);
    try testing.expectEqual(doc.len, kv.state().get(dk("doc")).?.value.len);
}

test "kv machine: a patch or delete at one path leaves a full document of short, large numbers no longer than it was" {
    var kv = TestKv.init(testing.allocator);
    defer kv.deinit();
    const gpa = testing.allocator;
    const buf = try gpa.alloc(u8, kv_ops.MAX_DOCUMENT + kv_ops.MAX_PATH + 256);
    defer gpa.free(buf);
    // As floats, each would be written back as 309 digits.
    var doc: std.ArrayList(u8) = .empty;
    defer doc.deinit(gpa);
    try doc.appendSlice(gpa, "{\"a\":1,\"b\":2,\"n\":[1e308");
    while (doc.items.len + ",1e308]}".len <= kv_ops.MAX_DOCUMENT) try doc.appendSlice(gpa, ",1e308");
    try doc.appendSlice(gpa, "]}");
    _ = try kv.apply(&testEntry(buf, .kv_json_patch, .{ .key = dk("doc"), .path = "$", .document = doc.items }, kv.index + 1, STAMP));
    try testing.expect((try patch(&kv, dk("doc"), "$.a", null)).refused() == null);
    try testing.expectEqualStrings("{\"b\":2,\"n\":[1e308", kv.state().get(dk("doc")).?.value[0..17]);
    try testing.expectEqual(doc.items.len - "\"a\":1,".len, kv.state().get(dk("doc")).?.value.len);
    try testing.expect((try patch(&kv, dk("doc"), "$.b", "3")).refused() == null);
    try testing.expectEqual(doc.items.len - "\"a\":1,".len, kv.state().get(dk("doc")).?.value.len);
}

test "kv machine: a JSON patch short of memory at any point fails the entry, never refuses it, and applies whole once there is memory" {
    const gpa = testing.allocator;
    // Large enough that the merge asks the entry's scratch for memory many times.
    var doc: std.ArrayList(u8) = .empty;
    defer doc.deinit(gpa);
    try doc.appendSlice(gpa, "{\"a\":1,\"n\":[0");
    for (0..4000) |i| try doc.print(gpa, ",{d}", .{i});
    try doc.appendSlice(gpa, "]}");
    for ([_]?[]const u8{ "2", null }) |change| {
        var kv = TestKv.init(gpa);
        defer kv.deinit();
        try kv.put(dk("doc"), doc.items, STAMP);
        const own = kv.scratch;
        defer kv.scratch = own;
        var failed: usize = 0;
        while (true) : (failed += 1) {
            var failing = std.testing.FailingAllocator.init(gpa, .{ .fail_index = failed });
            kv.scratch = std.heap.ArenaAllocator.init(failing.allocator());
            defer kv.scratch.deinit();
            const index = kv.index;
            const r = patch(&kv, dk("doc"), "$.a", change) catch |err| {
                try testing.expectEqual(error.OutOfMemory, err);
                try testing.expectEqualStrings(doc.items, kv.state().get(dk("doc")).?.value);
                kv.index = index;
                continue;
            };
            try testing.expect(r.refused() == null);
            break;
        }
        // The parse and the write each came up short at least once.
        try testing.expect(failed > 3);
        const want = if (change == null) "{\"n\":[0,0,1," else "{\"a\":2,\"n\":[0,0,1,";
        try testing.expectEqualStrings(want, kv.state().get(dk("doc")).?.value[0..want.len]);
    }
}

/// A patch stamped `stamp`.
fn patchAt(kv: *TestKv, key: []const u8, path: []const u8, document: ?[]const u8, stamp: u64) !@import("../storage/persistence.zig").Result {
    var buf: [4096]u8 = undefined;
    return kv.apply(&testEntry(&buf, .kv_json_patch, .{ .key = key, .path = path, .document = document }, kv.index + 1, stamp));
}

const mixed_doc = "{ \"z\" : 1, \"a\": [1, 2.5, -0, -0.0, 1e3, 0.1, 12345678901234567890123, 1e400, 9007199254740993],\n \"s\": \"tab\\t quote\\\" uni\\u00e9 \\u2028 slash\\/ ctrl\\u0001 emoji\\ud83d\\ude00\", \"m\": {\"y\": null, \"x\": true, \"w\": false} }";
const mixed_ops = [_]struct { path: []const u8, doc: ?[]const u8 }{
    .{ .path = "$.m.v", .doc = "{\"q\": 1.5e-7, \"p\": [ ]}" },
    .{ .path = "$.z", .doc = null }, // the other keys keep their order
    .{ .path = "$.a[2]", .doc = "-1.0E+2" },
    .{ .path = "$.a[0]", .doc = null },
    .{ .path = "$.n", .doc = "\"\\u0000\\b\\f\"" },
    .{ .path = "$.m.x", .doc = null },
    .{ .path = "$.a[99]", .doc = "1" }, // out of range: refused
    .{ .path = "$.nope.deep", .doc = "1" }, // refused
    .{ .path = "$.nope", .doc = null }, // refused
};

fn patchMixed(gpa: std.mem.Allocator, out: *std.ArrayList(u8), sums: *[3]u64) !void {
    var kv = TestKv.init(gpa);
    defer kv.deinit();
    _ = try patchAt(&kv, dk("doc"), "$", mixed_doc, STAMP);
    _ = try patchAt(&kv, dk("doc"), "$", mixed_doc, STAMP); // $ over a live key: normalised
    for (mixed_ops) |op| _ = try patchAt(&kv, dk("doc"), op.path, op.doc, STAMP);
    try out.appendSlice(testing.allocator, kv.state().get(dk("doc")).?.value);
    const store_mod = @import("../contract/store.zig");
    sums.* = .{ store_mod.checksum(&kv.store, machine.Values.ID), store_mod.checksum(&kv.store, machine.History.ID), store_mod.checksum(&kv.store, machine.NsCounts.ID) };
}

test "kv machine: JSON patches give the same bytes under any allocator, the bytes json_path's own merge gives" {
    var a: std.ArrayList(u8) = .empty;
    defer a.deinit(testing.allocator);
    var b: std.ArrayList(u8) = .empty;
    defer b.deinit(testing.allocator);
    var sa: [3]u64 = undefined;
    var sb: [3]u64 = undefined;
    try patchMixed(testing.allocator, &a, &sa);
    // A different allocator: page-backed arena, with a different growth pattern.
    var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena.deinit();
    try patchMixed(arena.allocator(), &b, &sb);
    try testing.expectEqualStrings(a.items, b.items);
    try testing.expectEqual(sa, sb);

    // json_path alone, the same functions in the same order: what a
    // proposer merging before the log would have stored.
    const json_path = @import("../util/json_path.zig");
    const gpa = testing.allocator;
    var cur = try json_path.jsonPathSet(gpa, mixed_doc, "$", mixed_doc);
    for (mixed_ops) |op| {
        const next = (if (op.doc) |d| json_path.jsonPathSet(gpa, cur, op.path, d) else json_path.jsonPathDel(gpa, cur, op.path)) catch continue;
        gpa.free(cur);
        cur = next;
    }
    defer gpa.free(cur);
    try testing.expectEqualStrings(cur, a.items);
}

test "kv machine: a JSON patch finds an expired or deleted key missing, clears a TTL, and refuses a path it can't follow" {
    var kv = TestKv.init(testing.allocator);
    defer kv.deinit();
    var buf: [512]u8 = undefined;
    _ = try kv.apply(&putEntry(&buf, dk("doc"), "{\"a\":1}", kv.index + 1, STAMP, 1_000));
    const later = STAMP + 2 * std.time.ns_per_s;
    // Expired by the entry's stamp: a path set is not found, $ del is not found.
    try testing.expectEqual(proto.Reason.not_found, (try patchAt(&kv, dk("doc"), "$.b", "2", later)).refused().?.refusal.reason);
    try testing.expectEqual(proto.Reason.not_found, (try patchAt(&kv, dk("doc"), "$", null, later)).refused().?.refusal.reason);
    try testing.expectEqual(proto.Reason.not_found, (try patchAt(&kv, dk("doc"), "$.a", null, later)).refused().?.refusal.reason);
    // $ set writes the whole document with no TTL.
    _ = try patchAt(&kv, dk("doc"), "$", "{\"c\":3}", later);
    try testing.expectEqual(@as(u64, 0), kv.state().getRaw(dk("doc")).?.expiry_ns);
    try testing.expectEqualStrings("{\"c\":3}", kv.state().getRaw(dk("doc")).?.value);
    // A live key with a TTL: a path set clears it.
    _ = try kv.apply(&putEntry(&buf, dk("t"), "{\"a\":1}", kv.index + 1, later, 60_000));
    try testing.expect(kv.state().getRaw(dk("t")).?.expiry_ns != 0);
    _ = try patchAt(&kv, dk("t"), "$.b", "2", later);
    try testing.expectEqual(@as(u64, 0), kv.state().getRaw(dk("t")).?.expiry_ns);
    // Tombstone.
    _ = try patchAt(&kv, dk("t"), "$", null, later);
    try testing.expectEqual(proto.Reason.not_found, (try patchAt(&kv, dk("t"), "$.b", "2", later)).refused().?.refusal.reason);
    try testing.expectEqual(proto.Reason.not_found, (try patchAt(&kv, dk("t"), "$", null, later)).refused().?.refusal.reason);
    // Array index out of range, bad path, non-object: refused, unchanged.
    _ = try patchAt(&kv, dk("arr"), "$", "{\"l\":[1,2]}", later);
    const v = kv.state().get(dk("arr")).?.version;
    try testing.expectEqual(proto.Reason.not_found, (try patchAt(&kv, dk("arr"), "$.l[5]", "1", later)).refused().?.refusal.reason);
    try testing.expectEqual(proto.Reason.not_found, (try patchAt(&kv, dk("arr"), "$.l[5]", null, later)).refused().?.refusal.reason);
    try testing.expectEqual(proto.Reason.malformed, (try patchAt(&kv, dk("arr"), "l..x", "1", later)).refused().?.refusal.reason);
    try testing.expectEqual(proto.Reason.not_found, (try patchAt(&kv, dk("arr"), "$.l.x", "1", later)).refused().?.refusal.reason);
    try testing.expectEqual(v, kv.state().get(dk("arr")).?.version);
    // A path's missing parents aren't created.
    try testing.expectEqual(proto.Reason.not_found, (try patchAt(&kv, dk("arr"), "$.new.x", "1", later)).refused().?.refusal.reason);
}

/// `r` was refused as conflict/`reason`, having run nothing.
fn expectConflict(r: *const @import("../storage/persistence.zig").Result, reason: proto.Reason) !void {
    const refusal = r.refused() orelse return error.TestExpectedRefusal;
    try testing.expectEqual(proto.StatusCode.conflict, refusal.status);
    try testing.expectEqual(reason, refusal.refusal.reason);
    try testing.expectEqual(proto.Ran.no, refusal.refusal.ran);
}

fn condPut(buf: []u8, key: []const u8, value: []const u8, condition: kv_ops.Condition, cas_version: ?u64, index: u64, stamp: u64) Entry {
    return testEntry(buf, .kv_put, .{ .key = key, .value = value, .ttl_ms = null, .condition = condition, .cas_version = cas_version }, index, stamp);
}

test "kv machine: a put's condition and cas_version are decided as it applies, and a refusal changes nothing" {
    var kv = TestKv.init(testing.allocator);
    defer kv.deinit();
    var buf: [128]u8 = undefined;

    var r = try kv.apply(&condPut(&buf, dk("k"), "v", .if_present, null, 1, STAMP));
    try expectConflict(&r, .condition_failed);
    try testing.expect(kv.state().get(dk("k")) == null);
    try testing.expectEqual(@as(u64, 0), kv.state().liveKeys(.default));

    r = try kv.apply(&condPut(&buf, dk("k"), "v1", .if_absent, null, 2, STAMP));
    try testing.expect(r.refused() == null);
    r = try kv.apply(&condPut(&buf, dk("k"), "no", .if_absent, null, 3, STAMP));
    try expectConflict(&r, .condition_failed);
    r = try kv.apply(&condPut(&buf, dk("k"), "no", .always, 9, 4, STAMP));
    try expectConflict(&r, .cas_mismatch);
    r = try kv.apply(&condPut(&buf, dk("k"), "no", .always, 0, 5, STAMP));
    try expectConflict(&r, .cas_mismatch);

    // None of those wrote: same version, itself the only one, one key.
    const held = kv.state().get(dk("k")).?;
    try testing.expectEqualStrings("v1", held.value);
    try testing.expectEqual(@as(u64, 1), held.version);
    var versions: [4]Version = undefined;
    try testing.expectEqual(@as(usize, 1), historyOf(&kv, dk("k"), null, &versions));
    try testing.expectEqual(@as(u64, 1), kv.state().liveKeys(.default));

    r = try kv.apply(&condPut(&buf, dk("k"), "v2", .if_present, 1, 6, STAMP));
    try testing.expect(r.refused() == null);
    try testing.expectEqual(@as(u64, 2), kv.state().get(dk("k")).?.version);
    // Both asked: the cas_version is weighed first.
    r = try kv.apply(&condPut(&buf, dk("k"), "no", .if_absent, 9, 7, STAMP));
    try expectConflict(&r, .cas_mismatch);
    // cas_version 0 asks that the key not be there.
    r = try kv.apply(&condPut(&buf, dk("fresh"), "v", .always, 0, 8, STAMP));
    try testing.expect(r.refused() == null);
}

test "kv machine: a key whose TTL ran out by the entry's stamp, or deleted, is absent to a condition" {
    var kv = TestKv.init(testing.allocator);
    defer kv.deinit();
    var buf: [128]u8 = undefined;
    _ = try kv.apply(&putEntry(&buf, dk("t"), "v", 1, STAMP, 1_000));

    // Live by the stamp, whatever the replica's clock says.
    const before = STAMP + 999 * std.time.ns_per_ms;
    var r = try kv.apply(&condPut(&buf, dk("t"), "no", .if_absent, null, 2, before));
    try expectConflict(&r, .condition_failed);
    r = try kv.apply(&condPut(&buf, dk("t"), "no", .always, 0, 3, before));
    try expectConflict(&r, .cas_mismatch);

    const after = STAMP + 2 * std.time.ns_per_s;
    r = try kv.apply(&condPut(&buf, dk("t"), "no", .if_present, null, 4, after));
    try expectConflict(&r, .condition_failed);
    r = try kv.apply(&condPut(&buf, dk("t"), "no", .always, 1, 5, after));
    try expectConflict(&r, .cas_mismatch);
    r = try kv.apply(&condPut(&buf, dk("t"), "back", .if_absent, null, 6, after));
    try testing.expect(r.refused() == null);
    try testing.expectEqualStrings("back", kv.state().get(dk("t")).?.value);

    _ = try kv.apply(&testEntry(&buf, .kv_delete, .{ .key = dk("t"), .cas_version = null }, 7, after));
    r = try kv.apply(&condPut(&buf, dk("t"), "no", .if_present, null, 8, after));
    try expectConflict(&r, .condition_failed);
    r = try kv.apply(&condPut(&buf, dk("t"), "again", .if_absent, 0, 9, after));
    try testing.expect(r.refused() == null);
}

test "kv machine: a delete's cas_version is decided as it applies, and deleting nothing writes nothing" {
    var kv = TestKv.init(testing.allocator);
    defer kv.deinit();
    var buf: [128]u8 = undefined;

    // A key never seen: no tombstone, no history, no bytes.
    var r = try kv.apply(&testEntry(&buf, .kv_delete, .{ .key = dk("gone"), .cas_version = null }, 1, STAMP));
    var rd = r.reader();
    try testing.expectEqual(@as(?u8, 0), rd.int(u8));
    try testing.expect(kv.state().getRaw(dk("gone")) == null);
    r = try kv.apply(&testEntry(&buf, .kv_delete, .{ .key = dk("gone"), .cas_version = 3 }, 2, STAMP));
    try expectConflict(&r, .cas_mismatch);
    r = try kv.apply(&testEntry(&buf, .kv_delete, .{ .key = dk("gone"), .cas_version = 0 }, 3, STAMP));
    try testing.expect(r.refused() == null);

    _ = try kv.apply(&putEntry(&buf, dk("k"), "v", 4, STAMP, 0));
    r = try kv.apply(&testEntry(&buf, .kv_delete, .{ .key = dk("k"), .cas_version = 9 }, 5, STAMP));
    try expectConflict(&r, .cas_mismatch);
    try testing.expectEqualStrings("v", kv.state().get(dk("k")).?.value);
    r = try kv.apply(&testEntry(&buf, .kv_delete, .{ .key = dk("k"), .cas_version = 1 }, 6, STAMP));
    rd = r.reader();
    try testing.expectEqual(@as(?u8, 1), rd.int(u8));
    try testing.expect(kv.state().get(dk("k")) == null);
    try testing.expectEqual(@as(u64, 0), kv.state().liveKeys(.default));

    // Deleted already: the tombstone and its version stay where they are.
    var versions: [4]Version = undefined;
    const kept = historyOf(&kv, dk("k"), null, &versions);
    r = try kv.apply(&testEntry(&buf, .kv_delete, .{ .key = dk("k"), .cas_version = null }, 7, STAMP));
    rd = r.reader();
    try testing.expectEqual(@as(?u8, 0), rd.int(u8));
    try testing.expectEqual(kept, historyOf(&kv, dk("k"), null, &versions));
    r = try kv.apply(&putEntry(&buf, dk("k"), "w", 8, STAMP, 0));
    rd = r.reader();
    try testing.expectEqual(@as(?u64, 3), rd.int(u64));
}

test "kv machine: an expire's cas_version is decided as it applies, and a missing key is not found first" {
    var kv = TestKv.init(testing.allocator);
    defer kv.deinit();
    var buf: [128]u8 = undefined;

    var r = try kv.apply(&testEntry(&buf, .kv_expire, .{ .key = dk("none"), .ttl_ms = 1_000, .cas_version = 9 }, 1, STAMP));
    try testing.expectEqual(proto.Reason.not_found, r.refused().?.refusal.reason);

    _ = try kv.apply(&putEntry(&buf, dk("k"), "v", 2, STAMP, 0));
    r = try kv.apply(&testEntry(&buf, .kv_expire, .{ .key = dk("k"), .ttl_ms = 1_000, .cas_version = 9 }, 3, STAMP));
    try expectConflict(&r, .cas_mismatch);
    try testing.expectEqual(@as(u64, 0), kv.state().get(dk("k")).?.expiry_ns);
    r = try kv.apply(&testEntry(&buf, .kv_expire, .{ .key = dk("k"), .ttl_ms = 1_000, .cas_version = 1 }, 4, STAMP));
    try testing.expect(r.refused() == null);
    try testing.expect(kv.state().getRaw(dk("k")).?.expiry_ns != 0);
}

test "kv machine: a condition in a transaction sees the ops before it, and one that fails applies none of the batch" {
    var kv = TestKv.init(testing.allocator);
    defer kv.deinit();
    var buf: [128]u8 = undefined;
    _ = try kv.apply(&putEntry(&buf, dk("held"), "v", 1, STAMP, 0));
    const put = struct {
        fn op(key: []const u8, condition: kv_ops.Condition, cas_version: ?u64) txn.TxnOp {
            return .{ .kind = .put, .key = @constCast(key), .value = @constCast("x"), .ttl_ms = 0, .condition = condition, .cas_version = cas_version };
        }
    }.op;

    // Each passes only because of the op before it.
    var b = try batchEntry(&.{
        put("a", .always, null),
        put("a", .if_present, 1),
        .{ .kind = .delete, .key = @constCast("held"), .value = @constCast(""), .ttl_ms = 0, .cas_version = 1 },
        put("held", .if_absent, null),
    }, 2, STAMP);
    var r = try kv.apply(&b.entry);
    testing.allocator.free(b.payload);
    try testing.expect(r.refused() == null);
    try testing.expectEqual(@as(u64, 2), kv.state().get(dk("a")).?.version);
    try testing.expectEqual(@as(u64, 3), kv.state().get(dk("held")).?.version);

    // Fails only because of the op before it, and takes that op with it.
    const live = kv.state().liveKeys(.default);
    b = try batchEntry(&.{ put("c", .always, null), put("c", .if_absent, null) }, 3, STAMP);
    r = try kv.apply(&b.entry);
    testing.allocator.free(b.payload);
    try expectConflict(&r, .condition_failed);
    try testing.expectEqualStrings("the transaction's op 2: conflict: the condition didn't hold; nothing in the transaction applied", r.refused().?.refusal.message);
    try testing.expect(kv.state().get(dk("c")) == null);
    try testing.expectEqual(live, kv.state().liveKeys(.default));

    b = try batchEntry(&.{
        put("c", .always, null),
        .{ .kind = .expire, .key = @constCast("held"), .value = @constCast(""), .ttl_ms = 10, .cas_version = 9 },
    }, 4, STAMP);
    r = try kv.apply(&b.entry);
    testing.allocator.free(b.payload);
    try expectConflict(&r, .cas_mismatch);
    try testing.expect(kv.state().get(dk("c")) == null);
    try testing.expectEqual(@as(u64, 0), kv.state().get(dk("held")).?.expiry_ns);

    b = try batchEntry(&.{.{ .kind = .delete, .key = @constCast("held"), .value = @constCast(""), .ttl_ms = 0, .cas_version = 9 }}, 5, STAMP);
    r = try kv.apply(&b.entry);
    testing.allocator.free(b.payload);
    try expectConflict(&r, .cas_mismatch);
    try testing.expectEqualStrings("x", kv.state().get(dk("held")).?.value);
}

test "kv machine: replaying conditional entries refuses the same ones and holds the same state" {
    var a = TestKv.init(testing.allocator);
    defer a.deinit();
    var b = TestKv.init(testing.allocator);
    defer b.deinit();
    var buf: [128]u8 = undefined;
    const steps = [_]struct { key: []const u8, condition: kv_ops.Condition, cas: ?u64, stamp: u64, refused: bool }{
        .{ .key = dk("k"), .condition = .if_present, .cas = null, .stamp = STAMP, .refused = true },
        .{ .key = dk("k"), .condition = .if_absent, .cas = null, .stamp = STAMP, .refused = false },
        .{ .key = dk("k"), .condition = .if_absent, .cas = null, .stamp = STAMP, .refused = true },
        .{ .key = dk("k"), .condition = .always, .cas = 1, .stamp = STAMP, .refused = false },
        .{ .key = dk("k"), .condition = .always, .cas = 1, .stamp = STAMP, .refused = true },
    };
    for ([_]*TestKv{ &a, &b }) |kv| {
        for (steps, 1..) |s, i| {
            const r = try kv.apply(&condPut(&buf, s.key, "v", s.condition, s.cas, i, s.stamp));
            try testing.expectEqual(s.refused, r.refused() != null);
        }
    }
    try testing.expectEqual(a.state().get(dk("k")).?.version, b.state().get(dk("k")).?.version);
    try testing.expectEqual(a.state().get(dk("k")).?.lsn, b.state().get(dk("k")).?.lsn);
    try testing.expectEqual(a.state().liveKeys(.default), b.state().liveKeys(.default));
    var ha: [4]Version = undefined;
    var hb: [4]Version = undefined;
    const n = historyOf(&a, dk("k"), null, &ha);
    try testing.expectEqual(n, historyOf(&b, dk("k"), null, &hb));
    // Only the two writes that passed left a version.
    try testing.expectEqual(@as(usize, 2), n);
}

fn reapEntry(buf: []u8, keys: []const []const u8, index: u64, stamp: u64) Entry {
    var named: [kv_entries.MAX_REAP_KEYS]kv_entries.ReapKey.Value = undefined;
    for (keys, 0..) |k, i| named[i] = .{ .key = k };
    var w: schema.Writer = .{ .buf = buf };
    kv_entries.encodeReap(&w, named[0..keys.len]) catch unreachable;
    return entry_mod.buildEntry(.kv_reap, entry_mod.Flags.NONE, 1, index, stamp, w.written());
}

fn reaped(r: @import("../storage/persistence.zig").Result) u16 {
    var rd = r.reader();
    return rd.int(u16).?;
}

const HOUR_NS = kv_ops.TOMBSTONE_KEEP_MS * std.time.ns_per_ms;

test "kv machine: a reap drops a key whose TTL ran out, with its history, and leaves one live or written again since" {
    var kv = TestKv.init(testing.allocator);
    defer kv.deinit();
    var buf: [1024]u8 = undefined;
    _ = try kv.apply(&putEntry(&buf, dk("old"), "v1", 1, STAMP, 0));
    _ = try kv.apply(&putEntry(&buf, dk("old"), "v22", 2, STAMP, 1_000));
    _ = try kv.apply(&putEntry(&buf, dk("live"), "v", 3, STAMP, 60_000));
    _ = try kv.apply(&putEntry(&buf, dk("again"), "v", 4, STAMP, 1_000));
    // Written again without a TTL before the reap applies.
    _ = try kv.apply(&putEntry(&buf, dk("again"), "w", 5, STAMP + 1, 0));
    const r = try kv.apply(&reapEntry(&buf, &.{ dk("old"), dk("live"), dk("again"), dk("never") }, 6, STAMP + 2 * std.time.ns_per_s));
    try testing.expectEqual(@as(u16, 1), reaped(r));
    try testing.expect(kv.state().getRaw(dk("old")) == null);
    try testing.expect(kv.state().getRaw(dk("live")) != null);
    try testing.expect(kv.state().getRaw(dk("again")) != null);
    var hist: [4]Version = undefined;
    try testing.expectEqual(@as(usize, 0), historyOf(&kv, dk("old"), null, &hist));
    // Only "again"'s older version stays in history.
    try testing.expectEqual(@as(usize, 1), kv.store.family(machine.History.ID).count);
    try testing.expectEqual(machine.Counts{
        .live = 2,
        .bytes = "live".len + 1 + "again".len + 1,
        .history_bytes = 1 + kv_ops.HISTORY_ENTRY_COST,
        .version_floor = 2,
    }, kv.state().countsOf(.default));
}

test "kv machine: a reap drops a tombstone once it is TOMBSTONE_KEEP_MS old by the reap's stamp, not before" {
    var kv = TestKv.init(testing.allocator);
    defer kv.deinit();
    var buf: [256]u8 = undefined;
    _ = try kv.apply(&putEntry(&buf, dk("k"), "v", 1, STAMP, 0));
    _ = try kv.apply(&testEntry(&buf, .kv_delete, .{ .key = dk("k"), .cas_version = null }, 2, STAMP));
    try testing.expectEqual(@as(u16, 0), reaped(try kv.apply(&reapEntry(&buf, &.{dk("k")}, 3, STAMP + HOUR_NS - 1))));
    try testing.expect(kv.state().getRaw(dk("k")) != null);
    try testing.expectEqual(@as(u16, 1), reaped(try kv.apply(&reapEntry(&buf, &.{dk("k")}, 4, STAMP + HOUR_NS))));
    try testing.expect(kv.state().getRaw(dk("k")) == null);
    try testing.expectEqual(machine.Counts{ .version_floor = 2 }, kv.state().countsOf(.default));
}

test "kv machine: a key's versions never repeat across a reap: a CAS read before it went is refused after it is written again" {
    var kv = TestKv.init(testing.allocator);
    defer kv.deinit();
    var buf: [256]u8 = undefined;
    // A tombstone's key and an expired key, each at version 3 when it went.
    for ([_][]const u8{ dk("t"), dk("e") }, 0..) |k, i| {
        const base: u64 = @as(u64, i) * 10;
        _ = try kv.apply(&putEntry(&buf, k, "v1", base + 1, STAMP, 0));
        _ = try kv.apply(&putEntry(&buf, k, "v2", base + 2, STAMP, 0));
        if (i == 0) {
            _ = try kv.apply(&testEntry(&buf, .kv_delete, .{ .key = k, .cas_version = null }, base + 3, STAMP));
        } else {
            _ = try kv.apply(&putEntry(&buf, k, "v3", base + 3, STAMP, 1_000));
        }
        try testing.expectEqual(@as(u64, 3), kv.state().getRaw(k).?.version);
    }
    _ = try kv.apply(&reapEntry(&buf, &.{ dk("t"), dk("e") }, 30, STAMP + HOUR_NS));
    try testing.expectEqual(@as(u64, 3), kv.state().countsOf(.default).version_floor);
    for ([_][]const u8{ dk("t"), dk("e") }, 0..) |k, i| {
        const base: u64 = 40 + @as(u64, i) * 10;
        // Written again: past the floor, and on past the version it went at.
        _ = try kv.apply(&putEntry(&buf, k, "n1", base, STAMP + HOUR_NS, 0));
        try testing.expectEqual(@as(u64, 4), kv.state().getRaw(k).?.version);
        _ = try kv.apply(&putEntry(&buf, k, "n2", base + 1, STAMP + HOUR_NS, 0));
        // A CAS at 3, read before the key went, can't match its new life.
        const stale = try kv.apply(&testEntry(&buf, .kv_put, .{ .key = k, .value = "late", .ttl_ms = null, .condition = .always, .cas_version = 3 }, base + 2, STAMP + HOUR_NS));
        try testing.expectEqualStrings(machine.CAS_MISMATCH, stale.refused().?.refusal.message);
    }
    // Any other key in the namespace starts past the floor too.
    _ = try kv.apply(&putEntry(&buf, dk("fresh"), "v", 70, STAMP + HOUR_NS, 0));
    try testing.expectEqual(@as(u64, 4), kv.state().getRaw(dk("fresh")).?.version);
    // Another namespace's floor is its own.
    _ = try kv.apply(&putEntry(&buf, at(NS, "fresh"), "v", 71, STAMP + HOUR_NS, 0));
    try testing.expectEqual(@as(u64, 1), kv.state().getRaw(at(NS, "fresh")).?.version);
}

test "kv machine: put and delete churn of unique keys over more than an hour, reaped as it goes, stays bounded" {
    var kv = TestKv.init(testing.allocator);
    defer kv.deinit();
    var buf: [1024]u8 = undefined;
    var index: u64 = 0;
    var peak: u64 = 0;
    // A thousand keys a minute for two hours: each put, then deleted.
    for (0..120) |minute| {
        const now = STAMP + @as(u64, minute) * 60 * std.time.ns_per_s;
        for (0..1000) |i| {
            var kb: [32]u8 = undefined;
            const k = std.fmt.bufPrint(&kb, "\x00\x00\x00\x01k{d}-{d}", .{ minute, i }) catch unreachable;
            index += 1;
            _ = try kv.apply(&putEntry(&buf, k, "a value of some length", index, now, 0));
            index += 1;
            _ = try kv.apply(&testEntry(&buf, .kv_delete, .{ .key = k, .cas_version = null }, index, now));
        }
        // The reap duty's pass: every tombstone an hour old.
        var it = (@import("../contract/view.zig").ReadView{ .store = &kv.store }).range(machine.Values, "");
        var batch: [kv_entries.MAX_REAP_KEYS][]const u8 = undefined;
        var n: usize = 0;
        var gone: std.ArrayList([]u8) = .empty;
        defer {
            for (gone.items) |g| testing.allocator.free(g);
            gone.deinit(testing.allocator);
        }
        while (it.next() catch null) |item| if (item.value.reapableAt(now)) try gone.append(testing.allocator, try testing.allocator.dupe(u8, item.key));
        for (gone.items) |g| {
            batch[n] = g;
            n += 1;
            if (n == batch.len) {
                index += 1;
                _ = try kv.apply(&reapEntry(&buf, batch[0..n], index, now));
                n = 0;
            }
        }
        if (n > 0) {
            index += 1;
            _ = try kv.apply(&reapEntry(&buf, batch[0..n], index, now));
        }
        peak = @max(peak, kv.store.family(machine.Values.ID).count);
    }
    // At most the last hour's tombstones (and the minute's), never the two
    // hours' worth.
    try testing.expect(peak <= 61 * 1000);
    try testing.expect(kv.store.family(machine.Values.ID).count <= 61 * 1000);
    try testing.expectEqual(@as(u64, 0), kv.state().countsOf(.default).history_bytes);
}

test "kv machine: past its shard's share a write is refused and changes nothing; one that frees or shrinks is taken" {
    const settings = @import("../settings/machine.zig");
    const pool = @import("../budget/pool.zig");
    const store_mod = @import("../contract/store.zig");
    var kv = TestKv.init(testing.allocator);
    defer kv.deinit();
    var buf: [1024]u8 = undefined;
    const big: [200]u8 = @splat('x');
    var r = try kv.apply(&putEntry(&buf, dk("a"), &big, 1, STAMP, 0));
    try testing.expect(r.refused() == null);
    // A share the next put of that size can't fit in.
    const use = pool.useOf(&kv.store);
    try settings.bindForTest(&kv.store, use + 100);
    var before: std.Io.Writer.Allocating = .init(testing.allocator);
    defer before.deinit();
    try store_mod.encode(&kv.store, 10, &before.writer);
    r = try kv.apply(&putEntry(&buf, dk("b"), &big, 2, STAMP, 0));
    const refused = r.refused().?;
    try testing.expectEqual(proto.StatusCode.limit, refused.status);
    try testing.expectEqual(proto.Reason.memory_budget, refused.refusal.reason);
    try testing.expectEqual(@as(u16, 0), r.len);
    try testing.expectEqual(use, pool.useOf(&kv.store));
    try testing.expectEqual(@as(u64, 1), kv.store.memory_refusals);
    var after: std.Io.Writer.Allocating = .init(testing.allocator);
    defer after.deinit();
    try store_mod.encode(&kv.store, 10, &after.writer);
    try testing.expectEqualStrings(before.written(), after.written());
    // A smaller value for the key it holds frees bytes: taken, over share or not.
    try settings.bindForTest(&kv.store, 1);
    r = try kv.apply(&putEntry(&buf, dk("a"), "z", 3, STAMP, 0));
    try testing.expect(r.refused() == null);
    try testing.expect(pool.useOf(&kv.store) < use);
    // An expire sets the TTL in place, keeping no version: it adds nothing.
    const at_expire = pool.useOf(&kv.store);
    r = try kv.apply(&testEntry(&buf, .kv_expire, .{ .key = dk("a"), .ttl_ms = 60_000, .cas_version = null }, 4, STAMP));
    try testing.expect(r.refused() == null);
    try testing.expectEqual(at_expire, pool.useOf(&kv.store));
    // So is a delete.
    r = try kv.apply(&testEntry(&buf, .kv_delete, .{ .key = dk("a"), .cas_version = null }, 5, STAMP));
    try testing.expect(r.refused() == null);
    // And with no share bound, nothing is refused.
    var free = TestKv.init(testing.allocator);
    defer free.deinit();
    r = try free.apply(&putEntry(&buf, dk("c"), &big, 1, STAMP, 0));
    try testing.expect(r.refused() == null);
}
