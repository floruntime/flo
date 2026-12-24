//! Loading a snapshot: whether a root and its pieces can stand for the log
//! through their index, then the state and the log's place taken from them.
//! What follows is the replay every boot runs, from the entry after.
//!
//! Everything that can be refused is refused by `check`, before anything is
//! changed: a store and a log can't be put back, so a caller that has called
//! `fill` has no other snapshot or full replay to fall back to.
//!
//! LEAF MODULE, shared with src/vopr/simulator.zig as `replay.zig` is, under
//! the same rule: never import shard.zig or the server stack.

const std = @import("std");
const snapshot = @import("../storage/snapshot.zig");
const store_mod = @import("../contract/store.zig");
const log_bytes = @import("../storage/log_bytes.zig");
const membership = @import("../raft/membership.zig");
const replay = @import("replay.zig");
const repair = @import("repair.zig");
const plant = @import("../plant.zig");
const raft_node = @import("../raft/node.zig");
const Allocator = std.mem.Allocator;
const Root = snapshot.Root;

/// Why a snapshot can't be used. Each leaves the one before it, or the
/// whole log, to boot from.
pub const Refusal = enum {
    /// The root's own bytes don't hold: cut short, altered, or lists that
    /// aren't what a writer makes.
    root_corrupt,
    /// A whole root, laid out by an older or newer build.
    other_version,
    /// Its records are in another data directory format.
    other_format,
    /// Its root names another index than the place it was found.
    wrong_place,
    piece_missing,
    /// The disk wouldn't give its directory or its root.
    unreadable,
    /// The log's entry at its index can't be read, so there is nothing to
    /// hold the root against.
    log_unreadable,
    /// A piece isn't the one the root names, or the pieces aren't together
    /// the state it sums.
    piece_corrupt,
    /// It ends above this log: the log lost entries it had, or is another.
    above_log,
    /// The log's entry at its index is another one: cut and grown back.
    other_log,
    /// A repair above its index skips an entry at or below it, which the
    /// state may hold the effect of: a build that didn't halt at the entry
    /// applied it. A shard that did halt there and went past it may have
    /// written a right one, which is refused too: a root can't tell them
    /// apart, and refusing costs a longer replay where taking a wrong one
    /// costs the repair.
    repaired_since,

    pub fn text(self: Refusal) []const u8 {
        return switch (self) {
            .root_corrupt => "its root is damaged",
            .other_version => "its root was written by another version",
            .other_format => "its records are in another data format",
            .wrong_place => "its root names another index than its directory",
            .piece_missing => "a piece of it is missing or can't be read",
            .unreadable => "the disk can't read it",
            .log_unreadable => "the log can't be read at its index",
            .piece_corrupt => "a piece of it is damaged",
            .above_log => "it reaches past the end of the log",
            .other_log => "the log holds another entry at its index",
            .repaired_since => "a repair after it skips an entry it may have applied",
        };
    }
};

/// What the durable log says where a snapshot ends.
pub const LogAt = struct {
    /// The log's last durable index.
    last: u64,
    /// The entry at the snapshot's index, when the log holds one.
    entry: ?struct { term: u64, crc: u32 },
};

/// Where a snapshot's piece files are read from.
pub const Source = struct {
    ctx: *anyopaque,
    /// Fills `out` from the start of piece `number`'s file, and says how
    /// long the file is: another length is another piece, which the caller
    /// refuses without reading the rest. A file shorter than `out` fills
    /// what it can, and an empty `out` asks for the length alone.
    read: *const fn (ctx: *anyopaque, number: u32, out: []u8) ReadError!u64,

    pub const ReadError = error{
        /// Not there, or the disk won't give it.
        Unreadable,
        /// No descriptors or memory left: a later start may read it, so it
        /// says nothing about the snapshot.
        Blocked,
        /// The file isn't one this node made.
        NotOurs,
        /// The node is stopping.
        Cancelled,
    };
};

/// Whose snapshot a root is.
pub const Owner = struct { shard_id: u16, node_id: u32 };

pub const RootResult = union(enum) {
    root: Root,
    refused: Refusal,
    /// A whole root of another shard or node. Nothing Flo does puts one
    /// here, so the rest of the directory may be another's too: the caller
    /// refuses to start, it doesn't try an older one.
    not_ours: Owner,
};

/// The root in `bytes`, found where `owner`'s snapshot at `s` goes, if it
/// is one this build can read there. Its lists live in `arena`, and its membership
/// points into `bytes`.
pub fn readRoot(arena: Allocator, bytes: []const u8, s: u64, format: u32, owner: Owner) Allocator.Error!RootResult {
    const root = snapshot.decodeRoot(arena, bytes) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        error.Corrupt => {
            const v = snapshot.rootVersion(bytes) orelse return .{ .refused = .root_corrupt };
            return .{ .refused = if (v == snapshot.VERSION) .root_corrupt else .other_version };
        },
    };
    if (root.shard_id != owner.shard_id or root.node_id != owner.node_id) return .{ .not_ours = .{ .shard_id = root.shard_id, .node_id = root.node_id } };
    if (root.format != format) return .{ .refused = .other_format };
    if (root.s != s or s == 0) return .{ .refused = .wrong_place };
    if (!seedable(&root)) return .{ .refused = .root_corrupt };
    return .{ .root = root };
}

/// Whether what the log and the counters take from a root will go in. The
/// checksum says a writer made it; this says nothing after `fill` can fail
/// on it.
fn seedable(root: *const Root) bool {
    var kept = root.term_runs.len;
    while (kept > 0 and root.term_runs[kept - 1].first_index > root.s) kept -= 1;
    if (kept == 0 or root.term_runs[kept - 1].term != root.term) return false;
    if (root.config_index > root.s) return false;
    if ((root.config_index == 0) != (root.config.len == 0)) return false;
    if (root.config.len > 0 and membership.decode(root.config) == null) return false;
    for (root.log_bytes) |n| if (n.ns >= log_bytes.SLOTS) return false;
    return true;
}

/// Whether the snapshot can stand for the log through its index: the log
/// reaches it with the same entry there, no repair since skips what it may
/// have applied, and every piece is there and whole. `skips` are the log's
/// committed ones, all of them. Reads every piece, one at a time. Null when
/// it can. Changes nothing. An error is none of the snapshot's: no older one
/// would do better, so the caller stops.
pub fn check(a: Allocator, root: *const Root, log: LogAt, skips: *const repair.Skips, source: Source) CheckError!?Refusal {
    if (root.s > log.last) return .above_log;
    const at = log.entry orelse return .other_log;
    if (at.term != root.term or at.crc != root.entry_crc) return .other_log;
    if (skips.changesBelow(root.s)) return .repaired_since;

    var v: snapshot.Verifier = .{ .root = root };
    defer v.deinit(a);
    var file: std.ArrayListUnmanaged(u8) = .empty;
    defer file.deinit(a);
    for (0..root.pieces.len) |i| {
        const body = readPiece(a, root, source, @intCast(i), &file) catch |err| switch (err) {
            error.OutOfMemory, error.Blocked, error.NotOurs, error.Cancelled => |e| return e,
            error.Unreadable => return .piece_missing,
            error.Corrupt => return .piece_corrupt,
        };
        v.feed(a, body) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            error.Corrupt => return .piece_corrupt,
        };
    }
    v.finish() catch return .piece_corrupt;
    return null;
}

pub const CheckError = error{ OutOfMemory, Blocked, NotOurs, Cancelled };

fn readPiece(a: Allocator, root: *const Root, source: Source, number: u32, file: *std.ArrayListUnmanaged(u8)) (Source.ReadError || error{ Corrupt, OutOfMemory })![]const u8 {
    const body = root.pieces[number].len;
    if (body > std.math.maxInt(usize) - snapshot.PIECE_HEADER) return error.Corrupt;
    const len = snapshot.PIECE_HEADER + @as(usize, @intCast(body));
    // Before it is allocated: a root that names more than the file holds is
    // wrong, not this node short of memory.
    if (try source.read(source.ctx, number, &.{}) != len) return error.Corrupt;
    try file.resize(a, len);
    if (try source.read(source.ctx, number, file.items) != len) return error.Corrupt;
    return snapshot.pieceBody(root, number, file.items);
}

/// Fails a fill once its first piece is in.
pub threadlocal var test_fill_fails: bool = false;

/// Fills `store`, which holds nothing, from pieces `check` passed. Each is
/// read again, and against its checksum again. After an error the store
/// holds part of a state: the caller stops, it doesn't fall back.
pub fn fill(store: *store_mod.Store, root: *const Root, source: Source) (Source.ReadError || error{ Corrupt, OutOfMemory })!void {
    std.debug.assert(store.encodedBytes() == 0);
    const a = store.allocator;
    var file: std.ArrayListUnmanaged(u8) = .empty;
    defer file.deinit(a);
    for (0..root.pieces.len) |i| {
        try snapshot.fill(store, try readPiece(a, root, source, @intCast(i), &file));
        if (@import("builtin").is_test and test_fill_fails) return error.OutOfMemory;
    }
}

/// What a boot goes on from that the Raft node doesn't keep.
pub const Seed = struct {
    /// The replay of the tail goes on into this one, so a tail with
    /// nothing below the watermark still leaves what the snapshot applied.
    outcome: replay.ReplayOutcome,
    /// The newest membership at or below the snapshot, null for none. The
    /// log holds no entry for it: a tail with none of its own comes up on
    /// this one.
    config: ?raft_node.ConfigRecord,
};

/// Continues `raft`, whose log holds nothing, from the snapshot, before any
/// of the tail replays: a config recorded after a newer one is dropped, and
/// a tail's that is then cut would leave no membership to fall back to.
/// Everything the snapshot covers was applied, so it was committed: the
/// segments' own watermark is usually below it.
pub fn seed(raft: *raft_node.RaftNode, root: *const Root) Allocator.Error!Seed {
    const stamp = if (plant.is(.snapshot_stamp_unrestored)) 0 else root.applied_stamp;
    raft.log.resetToSnapshot(root.s, root.term, stamp, root.term_runs) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        error.TermMismatch => unreachable, // `readRoot` refused it
    };
    raft.commit_index = root.s;
    raft.last_applied = root.s;
    raft.noteApplied(stamp);
    const config: ?raft_node.ConfigRecord = if (root.config_index == 0) null else .{
        .index = root.config_index,
        .term = root.config_term,
        .config = membership.decode(root.config).?,
    };
    if (config) |*c| raft.configApplied(c.index, c.term, &c.config);
    return .{ .outcome = .{ .applied_through = root.s, .last_stamp = stamp }, .config = config };
}

// ═══════════════════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════════════════

const testing = std.testing;
const entry_mod = @import("../storage/ual/entry.zig");
const checksum_mod = @import("../util/checksum.zig");
const silent_loss = @import("silent_loss.zig");

const FORMAT = 88;
const NO_SKIPS: repair.Skips = .{};
const FAM: u16 = 4;

/// A log of `LEN` entries, each writing its index under one of five keys,
/// and the snapshot of the state at any of them.
const T = struct {
    const LEN = 12;

    arena: std.heap.ArenaAllocator,
    files: std.ArrayListUnmanaged(std.ArrayListUnmanaged(u8)) = .empty,
    root_bytes: []u8 = undefined,
    root: Root = undefined,
    missing: ?u32 = null,

    /// Two terms, the second from entry 7.
    fn entry(i: u64) entry_mod.Entry {
        var e = entry_mod.buildEntry(.kv_put, entry_mod.Flags.NONE, if (i < 7) 1 else 3, i, 100 * i, "");
        e.header.crc32c = e.computeCrc();
        return e;
    }

    fn applyTo(store: *store_mod.Store, i: u64) !void {
        var kb: [8]u8 = undefined;
        const key = try std.fmt.bufPrint(&kb, "k{d}", .{i % 5});
        if (store.find(FAM, key)) |node| store.unlink(FAM, node);
        const rec = try store.allocRecord(key);
        errdefer store.freeRecord(rec);
        store.link(FAM, rec, try std.fmt.allocPrint(store.allocator, "value of {d}", .{i}));
    }

    fn init(t: *T, s: u64) !void {
        t.* = .{ .arena = std.heap.ArenaAllocator.init(testing.allocator) };
        errdefer t.arena.deinit();
        const a = t.arena.allocator();
        var store = store_mod.Store.init(testing.allocator);
        defer store.deinit();
        for (1..s + 1) |i| try applyTo(&store, i);
        var enc = snapshot.Encoder.init(a, &store);
        var pieces: std.ArrayListUnmanaged(snapshot.PieceRef) = .empty;
        var step: snapshot.Encoder.Step = .more;
        while (step != .done) {
            var body: std.ArrayListUnmanaged(u8) = .empty;
            step = .more;
            while (step == .more) step = try enc.next(&body, 40, 40);
            if (body.items.len == 0) break;
            var file: std.ArrayListUnmanaged(u8) = .empty;
            try file.appendSlice(a, &snapshot.pieceHeader(0, s, @intCast(pieces.items.len), body.items));
            try file.appendSlice(a, body.items);
            try t.files.append(a, file);
            try pieces.append(a, .{ .len = body.items.len, .crc = checksum_mod.checksum(body.items) });
        }
        var cfg: membership.Config = .{ .next_id = 2, .member_count = 1 };
        cfg.members[0] = .{ .id = 1, .voter = true };
        const buf = try a.create([membership.MAX_SIZE]u8);
        const e = entry(s);
        // Runs past the snapshot too, as the source log has them.
        t.root = .{
            .format = FORMAT,
            .shard_id = 0,
            .node_id = 1,
            .s = s,
            .term = e.header.term,
            .entry_crc = e.header.crc32c,
            .applied_stamp = e.header.timestamp_ns,
            .last_bar = 0,
            .bar_bytes = 0,
            .bar_counted_through = s,
            .bar_state_bytes = 0,
            .config_index = 1,
            .config_term = 1,
            .config = membership.encode(&cfg, buf),
            .term_runs = try a.dupe(snapshot.TermRun, &.{ .{ .first_index = 1, .term = 1 }, .{ .first_index = 7, .term = 3 } }),
            .log_total = 0,
            .log_bytes = &.{},
            .families = enc.sums.items,
            .pieces = pieces.items,
        };
        t.root_bytes = try snapshot.encodeRoot(a, &t.root);
    }

    fn deinit(t: *T) void {
        t.arena.deinit();
    }

    fn source(t: *T) Source {
        return .{ .ctx = t, .read = read };
    }

    fn read(ctx: *anyopaque, number: u32, out: []u8) Source.ReadError!u64 {
        const t: *T = @ptrCast(@alignCast(ctx));
        if (t.missing == number) return error.Unreadable;
        const file = t.files.items[number].items;
        const n = @min(file.len, out.len);
        @memcpy(out[0..n], file[0..n]);
        return file.len;
    }

    fn logAt(s: u64) LogAt {
        const e = entry(s);
        return .{ .last = LEN, .entry = .{ .term = e.header.term, .crc = e.header.crc32c } };
    }

    fn readBack(t: *T, bytes: []const u8) !RootResult {
        return readRoot(t.arena.allocator(), bytes, t.root.s, FORMAT, .{ .shard_id = 0, .node_id = 1 });
    }
};

test "snapshot load: a snapshot at any index and the replay of the tail leave the state, the log's terms and the stamp the whole log does" {
    const Model = struct {
        store: store_mod.Store,
        fn apply(ctx: *anyopaque, e: *const entry_mod.Entry) replay.Verdict {
            const m: *@This() = @ptrCast(@alignCast(ctx));
            T.applyTo(&m.store, e.header.index) catch @panic("out of memory");
            return .applied;
        }
        fn passOver(_: *anyopaque, _: *const entry_mod.Entry) ?silent_loss.Damage {
            return null;
        }
    };
    // The segments' watermark is often below the snapshot: what is above it
    // waits for live apply, which goes on from `applied_through`.
    for (1..T.LEN + 1) |s| for ([_]u64{ 0, s -| 1, s, T.LEN }) |watermark| {
        var t: T = undefined;
        try t.init(s);
        defer t.deinit();
        var m: Model = .{ .store = store_mod.Store.init(testing.allocator) };
        defer m.store.deinit();
        var raft = try raft_node.RaftNode.init(testing.allocator, 1, 0, 4096, .{});
        defer raft.deinit();
        const log = &raft.log;

        const got = try t.readBack(t.root_bytes);
        const root = &got.root;
        try testing.expectEqual(@as(?Refusal, null), try check(testing.allocator, root, T.logAt(s), &NO_SKIPS, t.source()));
        try fill(&m.store, root, t.source());
        const from = try seed(&raft, root);
        try testing.expectEqual(@as(u64, s), raft.commit_index);
        try testing.expectEqual(@as(u64, s), raft.last_applied);
        try testing.expectEqual(100 * @as(u64, s), raft.applied_stamp);
        try testing.expectEqual(@as(u64, 1), raft.committed_config_index);
        try testing.expectEqual(@as(u64, 1), raft.applied_config_index);
        try testing.expectEqual(@as(u8, 1), raft.applied_config.member_count);
        try testing.expectEqual(@as(u8, 1), raft.config_record_count);
        try testing.expectEqual(@as(u64, 1), from.config.?.index);
        // The log's own configs are above it, and there are none.
        try testing.expectEqual(@as(u64, 0), log.last_config_index);
        try testing.expectEqual(@as(u8, 1), from.config.?.config.member_count);

        var out = from.outcome;
        const ctx: replay.ReplayCtx = .{ .raft_log = log, .snapshot_at = s, .watermark = watermark, .skips = &NO_SKIPS, .shard_id = 0, .apply = .{ .ctx = &m, .apply = Model.apply, .pass_over = Model.passOver } };
        // The whole log, as the segments hold it: what the snapshot covers
        // is passed over.
        for (1..T.LEN + 1) |i| {
            var e = T.entry(i);
            replay.replayOneEntry(ctx, &e, &out);
            try testing.expect(out.damage == null and out.halt == null);
        }
        const applied = @max(s, watermark);
        try testing.expectEqual(applied, out.applied_through);
        try testing.expectEqual(100 * applied, out.last_stamp);
        try testing.expectEqual(@as(u64, T.LEN), log.lastIndex());
        for (1..T.LEN + 1) |i| try testing.expectEqual(@as(?u64, T.entry(i).header.term), log.entryTerm(i));
        try testing.expectEqual(@as(usize, 2), log.term_runs.items.len);

        for (applied + 1..T.LEN + 1) |i| try T.applyTo(&m.store, i);
        var twin = store_mod.Store.init(testing.allocator);
        defer twin.deinit();
        for (1..T.LEN + 1) |i| try T.applyTo(&twin, i);
        try testing.expectEqual(store_mod.checksum(&twin, FAM), store_mod.checksum(&m.store, FAM));
    };
}

test "snapshot load: a root that isn't this build's, this place's or whole is refused, and says which" {
    var t: T = undefined;
    try t.init(9);
    defer t.deinit();
    const a = t.arena.allocator();
    const refusedRoot = struct {
        fn f(tt: *T, r: Root) !Refusal {
            return (try tt.readBack(try snapshot.encodeRoot(tt.arena.allocator(), &r))).refused;
        }
    }.f;

    const flipped = try a.dupe(u8, t.root_bytes);
    flipped[40] ^= 1;
    try testing.expectEqual(Refusal.root_corrupt, (try t.readBack(flipped)).refused);
    try testing.expectEqual(Refusal.root_corrupt, (try t.readBack(t.root_bytes[0 .. t.root_bytes.len - 1])).refused);
    try testing.expectEqual(Refusal.root_corrupt, (try t.readBack("")).refused);

    // Whole, by its checksum, and laid out before the state's size was kept.
    const older = try a.dupe(u8, t.root_bytes);
    std.mem.writeInt(u16, older[8..10], 1, .little);
    std.mem.writeInt(u32, older[older.len - 4 ..][0..4], checksum_mod.checksum(older[0 .. older.len - 4]), .little);
    try testing.expectEqual(Refusal.other_version, (try t.readBack(older)).refused);

    var r = t.root;
    r.format = FORMAT - 1;
    try testing.expectEqual(Refusal.other_format, try refusedRoot(&t, r));
    r = t.root;
    r.s = 8;
    try testing.expectEqual(Refusal.wrong_place, try refusedRoot(&t, r));
    // Whole, and not what a log, a membership or the counters can take.
    r = t.root;
    r.term = 2;
    try testing.expectEqual(Refusal.root_corrupt, try refusedRoot(&t, r));
    r = t.root;
    r.term_runs = &.{};
    try testing.expectEqual(Refusal.root_corrupt, try refusedRoot(&t, r));
    r = t.root;
    r.config = "x";
    try testing.expectEqual(Refusal.root_corrupt, try refusedRoot(&t, r));
    r = t.root;
    r.config_index = 0;
    try testing.expectEqual(Refusal.root_corrupt, try refusedRoot(&t, r));
    r = t.root;
    r.log_bytes = &.{.{ .ns = log_bytes.SLOTS, .bytes = 1 }};
    try testing.expectEqual(Refusal.root_corrupt, try refusedRoot(&t, r));
}

test "snapshot load: a snapshot the log doesn't reach, or reaches with another entry, is refused: the log was cut, and cut and grown back" {
    var t: T = undefined;
    try t.init(9);
    defer t.deinit();
    const a = testing.allocator;
    const held = T.logAt(9).entry.?;
    try testing.expectEqual(@as(?Refusal, .above_log), try check(a, &t.root, .{ .last = 8, .entry = null }, &NO_SKIPS, t.source()));
    try testing.expectEqual(@as(?Refusal, .other_log), try check(a, &t.root, .{ .last = 12, .entry = null }, &NO_SKIPS, t.source()));
    try testing.expectEqual(@as(?Refusal, .other_log), try check(a, &t.root, .{ .last = 12, .entry = .{ .term = held.term + 1, .crc = held.crc } }, &NO_SKIPS, t.source()));
    try testing.expectEqual(@as(?Refusal, .other_log), try check(a, &t.root, .{ .last = 12, .entry = .{ .term = held.term, .crc = held.crc ^ 1 } }, &NO_SKIPS, t.source()));
    // At the log's very end.
    try testing.expectEqual(@as(?Refusal, null), try check(a, &t.root, .{ .last = 9, .entry = held }, &NO_SKIPS, t.source()));
}

test "snapshot load: a root of another shard or node is neither used nor passed over: it says whose it is" {
    var t: T = undefined;
    try t.init(9);
    defer t.deinit();
    var r = t.root;
    r.shard_id = 3;
    const shard = (try t.readBack(try snapshot.encodeRoot(t.arena.allocator(), &r))).not_ours;
    try testing.expectEqual(Owner{ .shard_id = 3, .node_id = 1 }, shard);
    r = t.root;
    r.node_id = 2;
    // Whatever else is wrong with it.
    r.format = FORMAT - 1;
    const node = (try t.readBack(try snapshot.encodeRoot(t.arena.allocator(), &r))).not_ours;
    try testing.expectEqual(Owner{ .shard_id = 0, .node_id = 2 }, node);
}

test "snapshot load: one taken between an entry and the repair that skips it is refused; one before the entry or past the repair isn't" {
    const a = testing.allocator;
    var skips: repair.Skips = .{};
    defer skips.deinit(a);
    const halted = T.entry(5);
    try skips.add(a, &repair.Skip.of(&halted, "bad build"), 8);
    for (1..T.LEN + 1) |s| {
        var t: T = undefined;
        try t.init(s);
        defer t.deinit();
        const want: ?Refusal = if (s >= 5 and s < 8) .repaired_since else null;
        try testing.expectEqual(want, try check(a, &t.root, T.logAt(s), &skips, t.source()));
    }
}

test "snapshot load: a piece that is missing, short, altered or another's is refused, whichever piece it is" {
    var t: T = undefined;
    try t.init(9);
    defer t.deinit();
    const a = testing.allocator;
    const n = t.files.items.len;
    try testing.expect(n >= 3);
    for (0..n) |i| {
        t.missing = @intCast(i);
        try testing.expectEqual(@as(?Refusal, .piece_missing), try check(a, &t.root, T.logAt(9), &NO_SKIPS, t.source()));
        t.missing = null;
        const f = &t.files.items[i];
        f.items.len -= 1;
        try testing.expectEqual(@as(?Refusal, .piece_corrupt), try check(a, &t.root, T.logAt(9), &NO_SKIPS, t.source()));
        f.items.len += 1;
        f.items[f.items.len - 1] ^= 1;
        try testing.expectEqual(@as(?Refusal, .piece_corrupt), try check(a, &t.root, T.logAt(9), &NO_SKIPS, t.source()));
        f.items[f.items.len - 1] ^= 1;
        std.mem.swap(std.ArrayListUnmanaged(u8), f, &t.files.items[(i + 1) % n]);
        try testing.expectEqual(@as(?Refusal, .piece_corrupt), try check(a, &t.root, T.logAt(9), &NO_SKIPS, t.source()));
        std.mem.swap(std.ArrayListUnmanaged(u8), f, &t.files.items[(i + 1) % n]);
        // Longer than the root says, and the same as far as it says.
        try f.append(t.arena.allocator(), 0);
        try testing.expectEqual(@as(?Refusal, .piece_corrupt), try check(a, &t.root, T.logAt(9), &NO_SKIPS, t.source()));
        f.items.len -= 1;
    }
    // A length no file has: past what can be added to or allocated.
    for ([_]u64{ std.math.maxInt(u64), std.math.maxInt(u64) - snapshot.PIECE_HEADER, 1 << 62 }) |len| {
        const pieces = try t.arena.allocator().dupe(snapshot.PieceRef, t.root.pieces);
        pieces[1].len = len;
        var long = t.root;
        long.pieces = pieces;
        try testing.expectEqual(@as(?Refusal, .piece_corrupt), try check(a, &long, T.logAt(9), &NO_SKIPS, t.source()));
    }
    // Each piece as the root names it, and not together the state it sums.
    var r = t.root;
    r.pieces = t.root.pieces[0 .. n - 1];
    try testing.expectEqual(@as(?Refusal, .piece_corrupt), try check(a, &r, T.logAt(9), &NO_SKIPS, t.source()));
    try testing.expectEqual(@as(?Refusal, null), try check(a, &t.root, T.logAt(9), &NO_SKIPS, t.source()));
}
