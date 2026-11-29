//! The log bytes each namespace has had applied on a shard: every entry
//! the shard takes, applied or refused or passed over, counts its whole
//! size (`Entry.totalSize()`), since it occupies the log either way. The
//! same on every replica, and rebuilt at boot by the replay that applies
//! the log, so nothing of it is stored. An entry not yet applied (the
//! uncommitted tail) isn't counted. These are bytes appended, not live
//! data: nothing is reclaimed yet, so a delete adds bytes and frees none.
//! An entry naming several namespaces (a leader's batch, as an action
//! expire's items) counts whole under the highest id it names, as
//! `entryNamespaceId` reads it; a channel inbound is split by message.

const std = @import("std");
const entry_mod = @import("ual/entry.zig");
const ns_table = @import("../namespace/table.zig");
const ce = @import("../protocol/channel_entries.zig");
const schema = @import("../protocol/schema.zig");

const Entry = entry_mod.Entry;

/// One counter per id the namespace table can hold: ids are never reused,
/// so this bounds every namespace a shard can have seen, gone ones too.
pub const SLOTS = ns_table.CAPACITY;

pub const LogBytes = struct {
    /// By namespace id. An entry naming none (Raft, settings, bars, repair
    /// skips), and an inbound's own framing, count under `system`.
    by_ns: [SLOTS]u64 = @splat(0),
    total: u64 = 0,

    /// Counts `e`, taken at `ns_of`'s namespace for it: an inbound by each
    /// message's namespace, the rest under `system`.
    pub fn count(self: *LogBytes, e: *const Entry, ns_of: *const fn (*const Entry) ?u32) void {
        const size: u64 = e.totalSize();
        self.total +%= size;
        if (e.header.entry_type != @backingInt(entry_mod.EntryType.channel_inbound)) {
            self.add(ns_of(e), size);
            return;
        }
        var diag: schema.Diagnostic = .{};
        const p = ce.Inbound.decodeAll(e.payload, &diag) catch return self.add(null, size);
        var rest = size;
        var it = p.messages.iterator();
        while (it.next() catch null) |m| {
            const part: u64 = @min(m.payload.len, rest);
            rest -= part;
            self.add(m.origin_ns, part);
        }
        self.add(null, rest);
    }

    fn add(self: *LogBytes, ns: ?u32, n: u64) void {
        const id = ns orelse ns_table.SYSTEM.int();
        const at = if (id == ns_table.INVALID.int() or id >= SLOTS) ns_table.SYSTEM.int() else id;
        self.by_ns[at] +%= n;
    }

    pub fn of(self: *const LogBytes, ns: ns_table.Id) u64 {
        const id = ns.int();
        return if (id < SLOTS) self.by_ns[id] else 0;
    }

    /// The `k` namespaces with the most bytes, most first, and the sum of
    /// the rest. One pass over the slots with a `k`-slot min-heap: no sort.
    pub fn top(self: *const LogBytes, comptime k: usize, out: *Top(k)) void {
        out.* = .{};
        for (self.by_ns, 0..) |n, id| {
            if (n == 0) continue;
            const row: Top(k).Row = .{ .ns = @intCast(id), .bytes = n };
            if (out.len < k) {
                out.rows[out.len] = row;
                out.len += 1;
                siftUp(k, out, out.len - 1);
            } else if (n > out.rows[0].bytes) {
                out.other +%= out.rows[0].bytes;
                out.rows[0] = row;
                siftDown(k, out, 0);
            } else out.other +%= n;
        }
        std.mem.sort(Top(k).Row, out.rows[0..out.len], {}, Top(k).Row.more);
    }
};

pub fn Top(comptime k: usize) type {
    return struct {
        pub const Row = struct {
            ns: u32,
            bytes: u64,
            fn more(_: void, a: Row, b: Row) bool {
                return a.bytes > b.bytes or (a.bytes == b.bytes and a.ns < b.ns);
            }
        };
        rows: [k]Row = undefined,
        len: usize = 0,
        other: u64 = 0,
    };
}

fn less(comptime k: usize, t: *const Top(k), a: usize, b: usize) bool {
    return t.rows[a].bytes < t.rows[b].bytes;
}

fn siftUp(comptime k: usize, t: *Top(k), at: usize) void {
    var i = at;
    while (i > 0) {
        const p = (i - 1) / 2;
        if (!less(k, t, i, p)) return;
        std.mem.swap(Top(k).Row, &t.rows[i], &t.rows[p]);
        i = p;
    }
}

fn siftDown(comptime k: usize, t: *Top(k), at: usize) void {
    var i = at;
    while (true) {
        const l = 2 * i + 1;
        if (l >= t.len) return;
        const r = l + 1;
        const c = if (r < t.len and less(k, t, r, l)) r else l;
        if (!less(k, t, c, i)) return;
        std.mem.swap(Top(k).Row, &t.rows[i], &t.rows[c]);
        i = c;
    }
}

const testing = std.testing;

fn nsFirst(e: *const Entry) ?u32 {
    if (e.payload.len < 4) return null;
    return std.mem.readInt(u32, e.payload[0..4], .little);
}

test "log bytes: an entry counts its whole size at its namespace, one naming none under system" {
    var lb: LogBytes = .{};
    var p: [8]u8 = .{ 20, 0, 0, 0, 'a', 'b', 'c', 'd' };
    const e = entry_mod.buildEntry(.kv_put, entry_mod.Flags.NONE, 1, 1, 1, &p);
    lb.count(&e, nsFirst);
    const none = entry_mod.buildEntry(.raft_noop, entry_mod.Flags.NONE, 1, 2, 2, "");
    lb.count(&none, nsFirst);
    try testing.expectEqual(@as(u64, e.totalSize()), lb.of(.of(20)));
    try testing.expectEqual(@as(u64, none.totalSize()), lb.of(ns_table.SYSTEM));
    try testing.expectEqual(@as(u64, e.totalSize() + none.totalSize()), lb.total);
}

test "log bytes: an inbound counts each message at its namespace and its framing under system, summing to its size" {
    var lb: LogBytes = .{};
    var mb: [2 * 64]u8 = undefined;
    var n: usize = 0;
    for ([_]struct { ns: u32, payload: []const u8 }{ .{ .ns = 30, .payload = "twelve bytes" }, .{ .ns = 31, .payload = "six b!" } }) |m|
        n += (try ce.Message.encodeInto(mb[n..], .{ .slot = 0, .entry_type = 0, .layout_epoch = 0, .flags = 0, .origin_kind = 0, .origin_ns = m.ns, .payload = m.payload })).len;
    var pb: [256]u8 = undefined;
    const payload = try ce.Inbound.encodeInto(&pb, .{ .from = 0, .lane = 0, .first_seq = 1, .messages = .{ .bytes = mb[0..n], .count = 2 } });
    const e = entry_mod.buildEntry(.channel_inbound, entry_mod.Flags.NONE, 1, 1, 1, payload);
    lb.count(&e, nsFirst);
    try testing.expectEqual(@as(u64, 12), lb.of(.of(30)));
    try testing.expectEqual(@as(u64, 6), lb.of(.of(31)));
    try testing.expectEqual(@as(u64, e.totalSize() - 18), lb.of(ns_table.SYSTEM));
    try testing.expectEqual(@as(u64, e.totalSize()), lb.total);
}

test "log bytes: an id no namespace can have, or one past every slot, counts under system" {
    var lb: LogBytes = .{};
    var p: [8]u8 = undefined;
    for ([_]u32{ ns_table.INVALID.int(), SLOTS, std.math.maxInt(u32) }, 1..) |id, i| {
        std.mem.writeInt(u32, p[0..4], id, .little);
        const e = entry_mod.buildEntry(.kv_put, entry_mod.Flags.NONE, 1, i, i, &p);
        lb.count(&e, nsFirst);
    }
    try testing.expectEqual(lb.total, lb.of(ns_table.SYSTEM));
    try testing.expectEqual(@as(u64, 0), lb.of(ns_table.INVALID));
}

test "log bytes: the top k by bytes, most first, the rest summed as other" {
    var lb: LogBytes = .{};
    for (16..40) |id| lb.by_ns[id] = (id - 15) * 10;
    var t: Top(4) = undefined;
    lb.top(4, &t);
    try testing.expectEqual(@as(usize, 4), t.len);
    try testing.expectEqual(@as(u32, 39), t.rows[0].ns);
    try testing.expectEqual(@as(u32, 36), t.rows[3].ns);
    var rest: u64 = 0;
    for (16..36) |id| rest += (id - 15) * 10;
    try testing.expectEqual(rest, t.other);
}
