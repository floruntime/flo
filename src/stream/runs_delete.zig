//! What the two bulk deletes of ended runs share, a workflow's and an
//! action's (`workflow_runs_delete`, `action_runs_delete`): reading their
//! ended indexes; which orphans an answer counts and which a leader leaves
//! out; the cursor a caller carries through its walk over an owner's
//! orphans (`Cursor`, `passAfter`); and a leader's one batch in flight per
//! owner (`InFlight`).

const std = @import("std");
const ae = @import("../protocol/action_entries.zig");
const he = @import("../protocol/history_entries.zig");
const hm = @import("history_machine.zig");
const NamespaceId = @import("../namespace/table.zig").Id;

/// The time an ended-index key under `prefix_len` bytes says its run ended.
pub fn endedMsOf(key: []const u8, prefix_len: usize) i64 {
    if (key.len < prefix_len + 8) return std.math.maxInt(i64);
    return @intCast(@min(std.mem.readInt(u64, key[prefix_len..][0..8], .big), std.math.maxInt(i64)));
}

/// The orphans a bulk delete's answer leaves out of its count: those that
/// ended at or after its bound, and those it drops itself.
pub const Skip = struct {
    before_ms: i64,
    taken: @FieldType(ae.RunsDelete.Value, "orphans") = .{ .bytes = "", .count = 0 },

    pub fn has(self: Skip, o: hm.Orphan) bool {
        if (@as(i64, @intCast(@min(o.completed_ms, std.math.maxInt(i64)))) >= self.before_ms) return true;
        var it = self.taken.iterator();
        while (it.next() catch return false) |t| {
            if (t.created_ns == o.created_ns and std.mem.eql(u8, t.run, o.run)) return true;
        }
        return false;
    }
};

/// The orphans a bulk delete's leader leaves out: those that ended at or
/// after its bound, and those whose drop it sent this term, which it
/// counts as held: left, their drop on its way.
pub const LeaderSkip = struct {
    before_ms: i64,
    sent: *const hm.OrphansSent,
    ns: NamespaceId,
    owner: []const u8,

    pub fn has(self: LeaderSkip, o: hm.Orphan) bool {
        if (o.completed_ms >= @as(u64, @intCast(@max(self.before_ms, 0)))) return true;
        return self.sent.has(self.ns, self.owner, o);
    }

    pub fn held(self: LeaderSkip, o: hm.Orphan) bool {
        if (o.completed_ms >= @as(u64, @intCast(@max(self.before_ms, 0)))) return false;
        return self.sent.has(self.ns, self.owner, o);
    }
};

/// Where a caller's walk over an owner's orphans goes on from, carried by
/// the caller from one call to the next: `version ‖ clean ‖ before_ms ‖
/// suffix`, the suffix being a key within the owner's orphan prefix
/// (`len ‖ run ‖ created_ns`). Only ever a position within the prefix the
/// server builds from the request's own namespace and owner.
pub const Cursor = struct {
    /// No orphan this pass could take was seen yet.
    clean: bool,
    before_ms: i64,
    suffix: []const u8,

    pub const VERSION: u8 = 1;
    pub const SUFFIX_MAX = 2 + he.MAX_RUN + 8;
    pub const MAX = 1 + 1 + 8 + SUFFIX_MAX;

    comptime {
        std.debug.assert(MAX == @import("../protocol/action_ops.zig").MAX_ORPHANS_CURSOR);
    }

    /// The cursor `bytes` holds, null for none (start a pass from the front);
    /// one that isn't one this server writes is malformed.
    pub fn decode(bytes: []const u8) error{Malformed}!?Cursor {
        if (bytes.len == 0) return null;
        if (bytes.len > MAX or bytes.len < 1 + 1 + 8 + 2 + 8) return error.Malformed;
        if (bytes[0] != VERSION or bytes[1] > 1) return error.Malformed;
        const suffix = bytes[10..];
        const len = std.mem.readInt(u16, suffix[0..2], .big);
        if (len > he.MAX_RUN or suffix.len != 2 + @as(usize, len) + 8) return error.Malformed;
        return .{ .clean = bytes[1] == 1, .before_ms = std.mem.readInt(i64, bytes[2..10], .big), .suffix = suffix };
    }

    pub fn encode(self: Cursor, a: std.mem.Allocator) error{OutOfMemory}![]u8 {
        const out = try a.alloc(u8, 10 + self.suffix.len);
        out[0] = VERSION;
        out[1] = @intFromBool(self.clean);
        std.mem.writeInt(i64, out[2..10], self.before_ms, .big);
        @memcpy(out[10..], self.suffix);
        return out;
    }
};

/// One collecting walk's outcome for its answer: whether the caller's pass
/// is done (a whole pass under one bound saw nothing it could take), the
/// orphans it left, and the cursor the caller sends next (empty: start a
/// new pass from the front).
pub const Pass = struct { done: bool, left: u32, cursor: []const u8 };

/// The pass after walk `w` from `from` (the caller's cursor, null for the
/// front): not clean once it saw an orphan it could take, taken or not.
pub fn passAfter(a: std.mem.Allocator, from: ?Cursor, before_ms: i64, w: hm.OrphanWalk) error{OutOfMemory}!Pass {
    const clean = (if (from) |c| c.clean else true) and w.n == 0 and w.left == 0;
    const left = w.left +| w.held;
    if (!w.capped) return .{ .done = clean, .left = left, .cursor = "" };
    return .{ .done = false, .left = left, .cursor = try (Cursor{ .clean = clean, .before_ms = before_ms, .suffix = w.last }).encode(a) };
}

/// The caller's cursor, if it is for this bound: one from another bound
/// is ignored, and its pass starts again.
pub fn cursorFor(c: ?Cursor, before_ms: i64) ?Cursor {
    const got = c orelse return null;
    return if (got.before_ms == before_ms) got else null;
}

/// A leader's bulk deletes in flight: one per owner, keyed by `ns ‖ owner`,
/// until its entry's wait ends. Leader memory only; the map owns its keys
/// and cursors, and nothing else points into it.
pub const InFlight = struct {
    marks: std.StringHashMapUnmanaged(Mark) = .empty,

    pub const Mark = struct {
        index: u64,
        term: u64,
        /// The proposing call's pass, for the answer after its entry applies.
        done: bool,
        left: u32,
        /// Orphans its batch takes.
        taken: u32,
        cursor: []u8,
    };

    /// What `reserve` set aside, so nothing after a propose can fail.
    pub const Reserved = struct { key: []u8, cursor: []u8 };

    pub fn deinit(self: *InFlight, a: std.mem.Allocator) void {
        self.clear(a);
        self.marks.deinit(a);
    }

    /// Every mark gone: the node stopped leading.
    pub fn clear(self: *InFlight, a: std.mem.Allocator) void {
        var it = self.marks.iterator();
        while (it.next()) |e| {
            a.free(e.key_ptr.*);
            a.free(e.value_ptr.cursor);
        }
        self.marks.clearRetainingCapacity();
    }

    /// The live mark for `key`: one from another term, or whose entry has
    /// applied, is dropped and none is returned.
    pub fn live(self: *InFlight, a: std.mem.Allocator, key: []const u8, term: u64, last_applied: u64) ?Mark {
        const e = self.marks.getEntry(key) orelse return null;
        const m = e.value_ptr.*;
        if (m.term == term and m.index > last_applied) return m;
        const k = e.key_ptr.*;
        self.marks.removeByPtr(e.key_ptr);
        a.free(k);
        a.free(m.cursor);
        return null;
    }

    /// Tests: the next `reserve` fails as if out of memory.
    pub var fail_reserve_for_tests: bool = false;

    /// Room for one mark more, and its key and cursor: before the propose.
    pub fn reserve(self: *InFlight, a: std.mem.Allocator, key: []const u8, cursor: []const u8) error{OutOfMemory}!Reserved {
        if (@import("builtin").is_test and fail_reserve_for_tests) {
            fail_reserve_for_tests = false;
            return error.OutOfMemory;
        }
        try self.marks.ensureUnusedCapacity(a, 1);
        const k = try a.dupe(u8, key);
        errdefer a.free(k);
        return .{ .key = k, .cursor = try a.dupe(u8, cursor) };
    }

    pub fn unreserve(_: *InFlight, a: std.mem.Allocator, r: Reserved) void {
        a.free(r.key);
        a.free(r.cursor);
    }

    /// The mark, set from what `reserve` set aside: it can't fail. A mark
    /// for the key already there is a stale one `live` would drop.
    pub fn put(self: *InFlight, a: std.mem.Allocator, r: Reserved, index: u64, term: u64, done: bool, left: u32, taken: u32) void {
        if (self.marks.fetchRemove(r.key)) |old| {
            a.free(old.key);
            a.free(old.value.cursor);
        }
        self.marks.putAssumeCapacityNoClobber(r.key, .{ .index = index, .term = term, .done = done, .left = left, .taken = taken, .cursor = r.cursor });
    }

    /// The mark whose entry is at `index`, if any.
    pub fn byIndex(self: *const InFlight, index: u64) ?Mark {
        var it = self.marks.valueIterator();
        while (it.next()) |m| if (m.index == index) return m.*;
        return null;
    }

    /// The entry at `index`'s wait ended: its mark goes. None at that index
    /// (dropped already) is nothing to do.
    pub fn release(self: *InFlight, a: std.mem.Allocator, index: u64) void {
        var it = self.marks.iterator();
        while (it.next()) |e| if (e.value_ptr.index == index) {
            const k = e.key_ptr.*;
            const c = e.value_ptr.cursor;
            self.marks.removeByPtr(e.key_ptr);
            a.free(k);
            a.free(c);
            return;
        };
    }
};

/// A mark's key: `ns ‖ owner`.
pub fn markKey(a: std.mem.Allocator, ns: NamespaceId, owner: []const u8) error{OutOfMemory}![]u8 {
    const k = try a.alloc(u8, 4 + owner.len);
    k[0..4].* = ns.bytes();
    @memcpy(k[4..], owner);
    return k;
}

test "runs delete: the answer after a batch applies says more while its pass is incomplete, and says more when it finds no mark" {
    const a = std.testing.allocator;
    var f: InFlight = .{};
    defer f.deinit(a);
    const r = try f.reserve(a, "\x00\x00\x00\x01act", "cur");
    f.put(a, r, 9, 1, false, 4, 0);
    const m = f.byIndex(9).?;
    try std.testing.expect(!m.done);
    try std.testing.expectEqual(@as(u32, 4), m.left);
    try std.testing.expectEqualStrings("cur", m.cursor);
    try std.testing.expect(f.byIndex(8) == null);
    // A release by another index leaves it; its own takes it.
    f.release(a, 8);
    try std.testing.expect(f.byIndex(9) != null);
    f.release(a, 9);
    try std.testing.expect(f.byIndex(9) == null);
}

test "runs delete: a live mark is one of this term whose entry hasn't applied; any other is dropped" {
    const a = std.testing.allocator;
    var f: InFlight = .{};
    defer f.deinit(a);
    const key = "\x00\x00\x00\x01act";
    f.put(a, try f.reserve(a, key, ""), 9, 2, true, 0, 0);
    try std.testing.expect(f.live(a, key, 2, 8) != null);
    try std.testing.expect(f.live(a, key, 3, 8) == null);
    try std.testing.expectEqual(@as(usize, 0), f.marks.count());
    f.put(a, try f.reserve(a, key, ""), 9, 2, true, 0, 0);
    try std.testing.expect(f.live(a, key, 2, 9) == null);
    try std.testing.expectEqual(@as(usize, 0), f.marks.count());
}

test "runs delete: a pass is done only when it reached the end with nothing it could take seen, under the bound its cursor carries" {
    const a = std.testing.allocator;
    const end: hm.OrphanWalk = .{ .n = 0, .left = 0, .capped = false };
    try std.testing.expect((try passAfter(a, null, 5, end)).done);
    try std.testing.expect(!(try passAfter(a, .{ .clean = false, .before_ms = 5, .suffix = "" }, 5, end)).done);
    // Seen and not taken, for lack of room: not clean.
    try std.testing.expect(!(try passAfter(a, null, 5, .{ .n = 0, .left = 1, .capped = false })).done);
    const capped = try passAfter(a, null, 5, .{ .n = 0, .left = 0, .capped = true, .last = "\x00\x01x\x00\x00\x00\x00\x00\x00\x00\x07" });
    defer a.free(capped.cursor);
    try std.testing.expect(!capped.done);
    const c = (try Cursor.decode(capped.cursor)).?;
    try std.testing.expect(c.clean);
    try std.testing.expectEqual(@as(i64, 5), c.before_ms);
    try std.testing.expect(cursorFor(c, 6) == null);
    try std.testing.expect(cursorFor(c, 5) != null);
}
