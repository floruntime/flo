//! How far this shard's log could be reclaimed, for operators: nothing is
//! reclaimed yet, and nothing here is stored. Each replica works it out
//! from its own state.
//!
//! `through` is the least of the terms below: entries at or below it are
//! held by none of them.
//! - `snapshot`: the newest snapshot boot could start from. None is written
//!   yet, so it is 0, and it binds.
//! - `applied`: what this replica has applied.
//! - `peers`: on a leader, the least of its peers' matched indexes; a
//!   follower feeds no one, so it has none, and says it's a follower's view.
//! - `streams`: just under the least log index a live stream record points
//!   into, found by a pass over the streams (`Scan`). Run history is left
//!   out: a folded history row hides the older entries it still reads, so
//!   its rows don't bound what it pins.
//!
//! No other family points into the log: KV values and history, queue,
//! channel and time-series rows hold their bytes in the store (a point's
//! log index is only its order), and a processing job's cursor names
//! stream records. Boot reads the log itself, for the newest Raft config
//! and for repair skips: the snapshot term holds those until a snapshot
//! carries them.

const std = @import("std");
const store_mod = @import("../contract/store.zig");
const stream_machine = @import("../stream/machine.zig");

pub const Term = enum(u8) { snapshot, applied, peers, streams };
pub const Role = enum(u8) { leader, follower };

/// The least time from one finished pass to the next.
pub const REST_MS: u64 = 30_000;
/// The most streams one run of the pass visits.
pub const VISITS: usize = 256;
/// The longest key the cursor holds: no request's key is longer.
pub const MAX_KEY = @import("../protocol/limits.zig").MAX_QUALIFIED_KEY;

pub const Floor = struct { through: u64, binding: Term };

/// The least of the terms present, and the first in `Term`'s order that
/// gives it.
pub fn floor(snapshot: u64, applied: u64, peers: ?u64, stream_pin: ?u64) Floor {
    var f: Floor = .{ .through = snapshot, .binding = .snapshot };
    if (applied < f.through) f = .{ .through = applied, .binding = .applied };
    if (peers) |p| if (p < f.through) {
        f = .{ .through = p, .binding = .peers };
    };
    // A record at `pin` holds its entry: reclaim stops just under it.
    if (stream_pin) |pin| if (pin -| 1 < f.through) {
        f = .{ .through = pin -| 1, .binding = .streams };
    };
    return f;
}

/// The least matched index over the voters among `peers`, null with none:
/// below it, some voter still needs the leader's entries.
pub fn leastVoterMatch(peers: anytype) ?u64 {
    var least: ?u64 = null;
    for (peers) |p| if (p.voter) {
        least = @min(least orelse p.match_index, p.match_index);
    };
    return least;
}

/// A pass over every stream's first live record, a run at a time. Streams
/// are visited in key order from a cursor, so a run sees the store as it
/// is then: a stream trimmed or deleted under the pass may leave the pin
/// lower than the store now holds (stale, never too high), and one made
/// during the pass holds only entries newer than the pass's start. So a
/// finished pass's pin is at most the least index any record that was live
/// for the whole pass points into.
pub const Scan = struct {
    /// The last meta key a run visited, whatever its length.
    after: [MAX_KEY]u8 = undefined,
    after_len: ?usize = null,
    in_pass: bool = false,
    pass_min: ?u64 = null,
    /// When the last pass finished (monotonic ms); null before the first.
    finished_ms: ?u64 = null,
    /// When a pass last went over every stream (monotonic ms); one
    /// abandoned short of the end leaves it, so it shows how stale the pin
    /// really is.
    full_ms: ?u64 = null,
    /// The last finished pass's pin: null when no stream held a record.
    pin: ?u64 = null,
    /// Records that didn't decode, passed over and counted.
    skipped: u64 = 0,

    /// Whether a run should go on with a pass or start one.
    pub fn due(self: *const Scan, now_ms: u64) bool {
        if (self.in_pass) return true;
        const last = self.finished_ms orelse return true;
        return now_ms -| last >= REST_MS;
    }

    /// One run: at most `visits` streams. True when it finished the pass.
    pub fn step(self: *Scan, store: *store_mod.Store, now_ms: u64, visits: usize) bool {
        if (!self.in_pass) {
            self.in_pass = true;
            self.pass_min = null;
            self.after_len = null;
        }
        var metas = if (self.after_len) |len| store.rangeAfter(stream_machine.Metas.ID, "", self.after[0..len]) else store.range(stream_machine.Metas.ID, "");
        var n: usize = 0;
        while (n < visits) : (n += 1) {
            const meta = metas.next() orelse {
                self.in_pass = false;
                self.after_len = null;
                self.pin = self.pass_min;
                self.finished_ms = now_ms;
                self.full_ms = now_ms;
                return true;
            };
            const key = meta.key();
            if (key.len > MAX_KEY) {
                // The cursor can't hold it, so the pass can't go past it:
                // drop the pass, and keep the last one's pin.
                self.skipped += 1;
                self.in_pass = false;
                self.after_len = null;
                self.finished_ms = now_ms;
                return true;
            }
            @memcpy(self.after[0..key.len], key);
            self.after_len = key.len;
            if (key.len != @sizeOf(stream_machine.StreamKey)) {
                self.skipped += 1;
                continue;
            }
            var recs = store.range(stream_machine.Records.ID, key);
            const first = recs.next() orelse continue;
            const rec = stream_machine.Records.Value.decode(first.value) catch {
                self.skipped += 1;
                continue;
            };
            const at = rec.v.ual_index;
            self.pass_min = if (self.pass_min) |m| @min(m, at) else at;
        }
        return false;
    }
};

const testing = std.testing;
const view_mod = @import("../contract/view.zig");

fn putRecord(store: *store_mod.Store, a: std.mem.Allocator, sk: stream_machine.StreamKey, seq: u64, ual_index: u64) !void {
    var kb: [stream_machine.RECORD_KEY_LEN]u8 = undefined;
    const k = try a.dupe(u8, stream_machine.recordKey(&kb, sk, .{ .timestamp_ms = 1, .sequence = seq }));
    var ks = view_mod.KeySet.init(a);
    try ks.add(stream_machine.Records.ID, "", k);
    try ks.add(stream_machine.Metas.ID, "", &sk);
    var view = view_mod.View.init(store, a, &ks);
    view.strict = false;
    try view.put(stream_machine.Records, k, .{ .v = .{ .ual_index = ual_index, .part = 0, .partition = 0, .record_count = 1, .byte_len = 1, .records_before = 0, .bytes_before = 0 } });
    if ((try view.get(stream_machine.Metas, &sk)) == null) try view.put(stream_machine.Metas, &sk, .{ .v = std.mem.zeroes(stream_machine.Meta.Value) });
    try view.commit();
}

fn streamKey(n: u8) stream_machine.StreamKey {
    var k: stream_machine.StreamKey = @splat(0);
    k[3] = 1;
    k[11] = n;
    return k;
}

test "reclaim view: the peers term is the least voter's match, a non-voter's left out" {
    const P = struct { voter: bool, match_index: u64 };
    try testing.expectEqual(@as(?u64, 30), leastVoterMatch(&[_]P{ .{ .voter = true, .match_index = 80 }, .{ .voter = true, .match_index = 30 }, .{ .voter = false, .match_index = 5 } }));
    try testing.expectEqual(@as(?u64, null), leastVoterMatch(&[_]P{.{ .voter = false, .match_index = 5 }}));
    try testing.expectEqual(@as(?u64, null), leastVoterMatch(&[_]P{}));
}

test "reclaim view: the floor is the least term present, the first in order on a tie; a stream pin holds its own entry" {
    // Every term at 50: the first, snapshot, binds.
    try testing.expectEqual(Floor{ .through = 50, .binding = .snapshot }, floor(50, 50, 50, 51));
    try testing.expectEqual(Floor{ .through = 40, .binding = .applied }, floor(100, 40, 40, 41));
    try testing.expectEqual(Floor{ .through = 0, .binding = .snapshot }, floor(0, 50, 40, 10));
    try testing.expectEqual(Floor{ .through = 40, .binding = .peers }, floor(100, 50, 40, null));
    try testing.expectEqual(Floor{ .through = 9, .binding = .streams }, floor(100, 50, 40, 10));
    try testing.expectEqual(Floor{ .through = 50, .binding = .applied }, floor(100, 50, null, null));
}

test "reclaim view: a pass takes each stream's first record, a run at a time, and rests before the next" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var store = store_mod.Store.init(testing.allocator);
    defer store.deinit();
    try putRecord(&store, a, streamKey(1), 1, 70);
    try putRecord(&store, a, streamKey(1), 2, 90);
    try putRecord(&store, a, streamKey(2), 1, 40);
    try putRecord(&store, a, streamKey(3), 1, 55);
    var scan: Scan = .{};
    try testing.expect(scan.due(0));
    // Two streams a run: the pass ends on the second run.
    try testing.expect(!scan.step(&store, 0, 2));
    try testing.expect(scan.due(1));
    try testing.expect(scan.step(&store, 1, 2));
    try testing.expectEqual(@as(?u64, 40), scan.pin);
    try testing.expect(!scan.due(1 + REST_MS - 1));
    try testing.expect(scan.due(1 + REST_MS));
}

test "reclaim view: a record that doesn't decode is counted and passed over" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var store = store_mod.Store.init(testing.allocator);
    defer store.deinit();
    try putRecord(&store, a, streamKey(1), 1, 70);
    try putRecord(&store, a, streamKey(2), 1, 30);
    {
        // Stream 2's record, overwritten with bytes no record decodes from.
        var kb: [stream_machine.RECORD_KEY_LEN]u8 = undefined;
        const node = store.find(stream_machine.Records.ID, stream_machine.recordKey(&kb, streamKey(2), .{ .timestamp_ms = 1, .sequence = 1 })).?;
        store.replace(stream_machine.Records.ID, node, try testing.allocator.dupe(u8, "x"));
    }
    var scan: Scan = .{};
    try testing.expect(scan.step(&store, 0, VISITS));
    try testing.expectEqual(@as(u64, 1), scan.skipped);
    try testing.expectEqual(@as(?u64, 70), scan.pin);
}

test "reclaim view: meta keys of the wrong length, more than a run's worth, are counted and passed, and the pass ends" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var store = store_mod.Store.init(testing.allocator);
    defer store.deinit();
    try putRecord(&store, a, streamKey(9), 1, 70);
    {
        var ks = view_mod.KeySet.init(a);
        var keys: [VISITS + 10][]const u8 = undefined;
        for (&keys, 0..) |*k, i| {
            k.* = try std.fmt.allocPrint(a, "\x00\x00\x00\x01bad{d:0>6}", .{i});
            try ks.add(stream_machine.Metas.ID, "", k.*);
        }
        var view = view_mod.View.init(&store, a, &ks);
        view.strict = false;
        for (keys) |k| try view.put(stream_machine.Metas, k, .{ .v = std.mem.zeroes(stream_machine.Meta.Value) });
        try view.commit();
    }
    var scan: Scan = .{};
    var runs: usize = 0;
    while (!scan.step(&store, 0, VISITS)) : (runs += 1) try testing.expect(runs < 4);
    try testing.expectEqual(@as(u64, VISITS + 10), scan.skipped);
    try testing.expectEqual(@as(?u64, 70), scan.pin);
}

test "reclaim view: a stream trimmed under the pass leaves the pin lower than the store, never higher" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var store = store_mod.Store.init(testing.allocator);
    defer store.deinit();
    try putRecord(&store, a, streamKey(1), 1, 10);
    try putRecord(&store, a, streamKey(1), 2, 80);
    try putRecord(&store, a, streamKey(2), 1, 60);
    var scan: Scan = .{};
    try testing.expect(!scan.step(&store, 0, 1));
    // Stream 1's first record goes after the pass took it.
    {
        var kb: [stream_machine.RECORD_KEY_LEN]u8 = undefined;
        const k = try a.dupe(u8, stream_machine.recordKey(&kb, streamKey(1), .{ .timestamp_ms = 1, .sequence = 1 }));
        var ks = view_mod.KeySet.init(a);
        try ks.add(stream_machine.Records.ID, "", k);
        var view = view_mod.View.init(&store, a, &ks);
        view.strict = false;
        try view.delete(stream_machine.Records, k);
        try view.commit();
    }
    while (!scan.step(&store, 1, 1)) {}
    try testing.expectEqual(@as(?u64, 10), scan.pin);
}

test "reclaim view: a pass abandoned short of the end leaves the last full pass's time" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var store = store_mod.Store.init(testing.allocator);
    defer store.deinit();
    try putRecord(&store, a, streamKey(1), 1, 70);
    var scan: Scan = .{};
    try testing.expect(scan.step(&store, 5, VISITS));
    try testing.expectEqual(@as(?u64, 5), scan.full_ms);
    // A meta key the cursor can't hold: the next pass is abandoned there.
    {
        const k = try a.alloc(u8, MAX_KEY + 1);
        @memset(k, 0xff);
        var ks = view_mod.KeySet.init(a);
        try ks.add(stream_machine.Metas.ID, "", k);
        var view = view_mod.View.init(&store, a, &ks);
        view.strict = false;
        try view.put(stream_machine.Metas, k, .{ .v = std.mem.zeroes(stream_machine.Meta.Value) });
        try view.commit();
    }
    try testing.expect(scan.step(&store, 100_000, VISITS));
    try testing.expectEqual(@as(?u64, 100_000), scan.finished_ms);
    try testing.expectEqual(@as(?u64, 5), scan.full_ms);
    try testing.expectEqual(@as(u64, 1), scan.skipped);
}
