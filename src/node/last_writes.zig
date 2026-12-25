//! The last write each client made to each thing on this shard, by its log
//! index, so a request can tell whether one its own connection sent earlier
//! has still to apply. Entries are found by hash and never lowered or
//! removed: an index that has applied holds nothing back, so nothing is left
//! to clean up, whatever became of the write. Two names on one entry cost a
//! wait, never an answer from before the write.

const std = @import("std");
const NamespaceId = @import("router.zig").NamespaceId;
const ReplyTo = @import("reply_to.zig").ReplyTo;
const op_order = @import("../protocol/op_order.zig");

/// A client connection of this node.
pub const Who = enum(u64) {
    nobody = 0,
    /// More than one connection's writes have still to apply, and only the
    /// last index is kept: each waits for it, or for its own last write to
    /// anything, whichever is lower.
    several = std.math.maxInt(u64),
    _,

    /// Null for a request from another node, whose client isn't known here.
    pub fn of(reply_to: ReplyTo) ?Who {
        return switch (reply_to) {
            // One past the shard's number, so none is `nobody`.
            .socket => |s| @fromBackingInt(@as(u64, s.shard) + 1 << 32 | s.conn_id),
            .remote => null,
        };
    }

    fn slot(who: Who) usize {
        return @intCast(std.hash.Wyhash.hash(0, std.mem.asBytes(&who)) % SLOTS);
    }
};

pub const Name = struct {
    ns: NamespaceId,
    on: op_order.Thing,
    bytes: []const u8,

    fn slot(n: Name, adds: bool) usize {
        const seed = @as(u64, n.ns.int()) << 9 | @as(u64, @backingInt(n.on)) << 1 | @intFromBool(adds);
        return @intCast(std.hash.Wyhash.hash(seed, n.bytes) % SLOTS);
    }
};

/// Entries of each of the two tables per shard, of 16 bytes.
pub const SLOTS = 4096;

const Entry = extern struct {
    index: u64 = 0,
    who: Who = .nobody,

    fn note(e: *Entry, who: Who, index: u64, applied: u64) void {
        e.who = if (e.index > applied and e.who != who) .several else who;
        e.index = index;
    }

    /// The index `who` waits for here, or 0.
    fn wait(e: Entry, who: Who, applied: u64) u64 {
        return if (e.index > applied and (e.who == who or e.who == .several)) e.index else 0;
    }
};

pub const LastWrites = struct {
    tables: *Tables,
    /// The last write with no single name, which every request that waits
    /// at all looks at.
    unnamed: Entry = .{},

    const Tables = struct {
        names: [SLOTS]Entry = @splat(.{}),
        /// Each connection's last write, whatever it wrote. Where two find
        /// one entry with writes still to apply, it holds the later and
        /// both wait for it: at or above each one's own.
        own: [SLOTS]Entry = @splat(.{}),
    };

    pub fn init(allocator: std.mem.Allocator) !LastWrites {
        const tables = try allocator.create(Tables);
        tables.* = .{};
        return .{ .tables = tables };
    }

    pub fn deinit(self: *LastWrites, allocator: std.mem.Allocator) void {
        allocator.destroy(self.tables);
    }

    /// `who` wrote `name` (or no single one), and the write is at `index`.
    pub fn note(self: *LastWrites, name: ?Name, marks: op_order.Marks, who: Who, index: u64, applied: u64) void {
        if (marks == .nothing) return;
        self.tables.own[who.slot()].note(who, index, applied);
        // Apart, so an add doesn't hide a change before it.
        if (name) |n| self.tables.names[n.slot(marks == .adds)].note(who, index, applied) else self.unnamed.note(who, index, applied);
    }

    /// The index that must apply before `who`'s request for `name` runs, or
    /// null when it may run now.
    pub fn wait(self: *const LastWrites, name: ?Name, waits: op_order.Waits, who: Who, applied: u64) ?u64 {
        if (waits == .nothing) return null;
        // Its own writes are all at or below this. An entry several share
        // holds the last of theirs, which may be none of its own.
        const own = self.tables.own[who.slot()].wait(who, applied);
        if (own == 0) return null;
        const n = name orelse return own;
        var at = @max(self.unnamed.wait(who, applied), self.tables.names[n.slot(false)].wait(who, applied));
        if (waits == .all) at = @max(at, self.tables.names[n.slot(true)].wait(who, applied));
        return if (at == 0) null else @min(at, own);
    }
};

const testing = std.testing;

fn socket(shard: u16, conn_id: u32) Who {
    return Who.of(ReplyTo.socketOf(shard, 5, conn_id, .nobody)).?;
}

test "last writes: a connection's writes are its own whatever key it sent, before or after" {
    const known: @import("../access/asker.zig").Asker = .{ .is = .{ .known = .{ .principal = 3, .key = 7 } }, .seen = 5, .home = .yes };
    try testing.expectEqual(Who.of(ReplyTo.socketOf(2, 5, 9, .nobody)).?, Who.of(ReplyTo.socketOf(2, 5, 9, known)).?);
}

fn named(on: op_order.Thing, bytes: []const u8) Name {
    return .{ .ns = .default, .on = on, .bytes = bytes };
}

test "last writes: a request waits for its own connection's unapplied write to the same name, and for no other" {
    var w = try LastWrites.init(testing.allocator);
    defer w.deinit(testing.allocator);
    const me = socket(0, 1);
    w.note(named(.kv, "a"), .changes, me, 10, 9);
    try testing.expectEqual(@as(?u64, 10), w.wait(named(.kv, "a"), .all, me, 9));
    // Applied: nothing to wait for, with nothing cleaned up.
    try testing.expectEqual(@as(?u64, null), w.wait(named(.kv, "a"), .all, me, 10));
    try testing.expectEqual(@as(?u64, null), w.wait(named(.kv, "b"), .all, me, 9));
    try testing.expectEqual(@as(?u64, null), w.wait(named(.queue, "a"), .all, me, 9));
    try testing.expectEqual(@as(?u64, null), w.wait(named(.kv, "a"), .nothing, me, 9));
    // Another connection, on this shard and with the same id on another.
    try testing.expectEqual(@as(?u64, null), w.wait(named(.kv, "a"), .all, socket(0, 2), 9));
    try testing.expectEqual(@as(?u64, null), w.wait(named(.kv, "a"), .all, socket(1, 1), 9));
    // One that names nothing reads every name.
    try testing.expectEqual(@as(?u64, 10), w.wait(null, .all, me, 9));
}

test "last writes: with two connections' writes to one name unapplied, both wait; once they apply, a new write is one connection's again" {
    var w = try LastWrites.init(testing.allocator);
    defer w.deinit(testing.allocator);
    const a = socket(0, 1);
    const b = socket(3, 7);
    w.note(named(.kv, "k"), .changes, a, 10, 9);
    w.note(named(.kv, "k"), .changes, b, 11, 9);
    // The entry has only 11 left, but a wrote nothing past 10.
    try testing.expectEqual(@as(?u64, 10), w.wait(named(.kv, "k"), .all, a, 9));
    try testing.expectEqual(@as(?u64, 11), w.wait(named(.kv, "k"), .all, b, 9));
    w.note(named(.kv, "k"), .changes, b, 12, 11);
    try testing.expectEqual(@as(?u64, null), w.wait(named(.kv, "k"), .all, a, 11));
    try testing.expectEqual(@as(?u64, 12), w.wait(named(.kv, "k"), .all, b, 11));
}

test "last writes: a request that waits for changes passes what only adds, and an add doesn't hide the change before it" {
    var w = try LastWrites.init(testing.allocator);
    defer w.deinit(testing.allocator);
    const me = socket(0, 1);
    const act = named(.action, "send");
    w.note(act, .adds, me, 10, 9);
    try testing.expectEqual(@as(?u64, null), w.wait(act, .changes, me, 9));
    try testing.expectEqual(@as(?u64, 10), w.wait(act, .all, me, 9));
    w.note(act, .changes, me, 11, 9);
    w.note(act, .adds, me, 12, 9);
    try testing.expectEqual(@as(?u64, 11), w.wait(act, .changes, me, 9));
    try testing.expectEqual(@as(?u64, 12), w.wait(act, .all, me, 9));
}

test "last writes: every request that waits at all waits for a write with no single name; a take is not remembered" {
    var w = try LastWrites.init(testing.allocator);
    defer w.deinit(testing.allocator);
    const me = socket(0, 1);
    w.note(null, .changes, me, 10, 9);
    try testing.expectEqual(@as(?u64, 10), w.wait(named(.kv, "k"), .all, me, 9));
    try testing.expectEqual(@as(?u64, 10), w.wait(named(.action, "k"), .changes, me, 9));
    try testing.expectEqual(@as(?u64, 10), w.wait(null, .all, me, 9));
    w.note(named(.queue, "q"), .nothing, me, 11, 10);
    try testing.expectEqual(@as(?u64, null), w.wait(null, .all, me, 10));
}

test "last writes: a connection with nothing unapplied waits for nobody's writes, however many others share an entry" {
    var w = try LastWrites.init(testing.allocator);
    defer w.deinit(testing.allocator);
    const a = socket(0, 1);
    const b = socket(1, 2);
    const reader = socket(2, 3);
    try testing.expect(a.slot() != reader.slot() and b.slot() != reader.slot());
    // Two commits, and two writes to one name.
    w.note(null, .changes, a, 10, 9);
    w.note(null, .changes, b, 11, 9);
    w.note(named(.kv, "k"), .changes, a, 12, 9);
    w.note(named(.kv, "k"), .changes, b, 13, 9);
    for ([_]?Name{ named(.kv, "k"), named(.kv, "other"), null }) |name|
        try testing.expectEqual(@as(?u64, null), w.wait(name, .all, reader, 9));
    // Once it has written, only as far as its own.
    w.note(named(.kv, "mine"), .changes, reader, 14, 9);
    w.note(named(.kv, "k"), .changes, a, 15, 9);
    try testing.expectEqual(@as(?u64, 14), w.wait(named(.kv, "k"), .all, reader, 9));
    try testing.expectEqual(@as(?u64, 14), w.wait(null, .all, reader, 9));
    try testing.expectEqual(@as(?u64, null), w.wait(named(.kv, "k"), .all, reader, 14));
}

test "last writes: a connection whose place in the table another took still waits for its own write, named or not" {
    var w = try LastWrites.init(testing.allocator);
    defer w.deinit(testing.allocator);
    const a = socket(0, 1);
    var id: u32 = 2;
    while (socket(0, id).slot() != a.slot()) id += 1;
    const b = socket(0, id);
    w.note(named(.kv, "k"), .changes, a, 10, 9);
    w.note(named(.kv, "z"), .changes, b, 11, 9);
    // What a wrote last is no longer known, only that it isn't past 11.
    try testing.expectEqual(@as(?u64, 10), w.wait(named(.kv, "k"), .all, a, 9));
    try testing.expectEqual(@as(?u64, 11), w.wait(null, .all, a, 9));
    try testing.expect(w.wait(null, .all, a, 10) != null);
    // The same with an entry they share too.
    w.note(named(.kv, "k"), .changes, b, 12, 9);
    try testing.expect(w.wait(named(.kv, "k"), .all, a, 9).? >= 10);
    try testing.expectEqual(@as(?u64, null), w.wait(named(.kv, "k"), .all, a, 12));
    try testing.expectEqual(@as(?u64, null), w.wait(null, .all, a, 12));
}

test "last writes: a connection that wrote nothing waits for no write of one whose place in the table it shares" {
    var w = try LastWrites.init(testing.allocator);
    defer w.deinit(testing.allocator);
    const writer = socket(0, 1);
    var id: u32 = 2;
    while (socket(0, id).slot() != writer.slot()) id += 1;
    const reader = socket(0, id);
    w.note(null, .changes, writer, 10, 9);
    try testing.expectEqual(@as(?u64, null), w.wait(null, .all, reader, 9));
    try testing.expectEqual(@as(?u64, null), w.wait(named(.kv, "k"), .all, reader, 9));
    try testing.expectEqual(@as(?u64, 10), w.wait(null, .all, writer, 9));
    // Nor where several wrote with no single name, so whose it was is lost.
    const other = socket(1, 2);
    try testing.expect(other.slot() != reader.slot());
    w.note(null, .changes, other, 11, 9);
    try testing.expectEqual(@as(?u64, null), w.wait(null, .all, reader, 9));
    try testing.expectEqual(@as(?u64, null), w.wait(named(.kv, "k"), .all, reader, 9));
}
