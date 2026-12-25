//! Requests a node that asks for keys would refuse, counted by who sent
//! them, so an operator can find the clients still to be given one. One
//! table a shard, whose lock only that shard takes but while the tables are
//! merged for a list; it holds no secret, writes nothing to the log or the
//! disk, and a restart empties it.

const std = @import("std");
const stdx = @import("stdx");
const limits = @import("../protocol/limits.zig");
const access_ops = @import("../protocol/access_ops.zig");

pub const Why = access_ops.WouldDeny;

pub const ROWS = 64;

pub const Row = struct {
    /// The client's IPv4 address, network order; 0 when it isn't known.
    address: u32,
    why: Why,
    /// The key's id as the client gave it; 0 for none, which no key has.
    key_id: u64,
    count: u64,
    last_ms: u64,
    /// Of the last such request.
    op: u16,
    ns_len: u8,
    ns: [limits.MAX_NAMESPACE_NAME]u8,

    /// The client's bytes: escape them to print them.
    pub fn namespace(r: *const Row) []const u8 {
        return r.ns[0..r.ns_len];
    }

    /// Whether its reason vouches for `key_id`: no key was sent, or the
    /// key's secret was proven. The others are given for an id anyone can
    /// make up, some before the key is even looked for.
    fn vouched(r: *const Row) bool {
        return vouches(r.why);
    }

    fn is(r: *const Row, address: u32, why: Why, key_id: u64) bool {
        return r.address == address and r.why == why and r.key_id == key_id;
    }
};

fn vouches(why: Why) bool {
    return switch (why) {
        .no_key, .revoked, .disabled, .no_namespace, .forbidden, .denied => true,
        .unknown_key, .not_visible, .not_ready, .fenced => false,
    };
}

comptime {
    std.debug.assert(limits.MAX_NAMESPACE_NAME <= std.math.maxInt(u8));
}

pub const Table = struct {
    rows: [ROWS]Row = undefined,
    len: usize = 0,
    /// The row last counted in: a client's requests come together.
    last: usize = 0,
    /// Counted with no row of their own, or whose row made way.
    other: u64 = 0,
    total: u64 = 0,

    pub fn note(t: *Table, address: u32, why: Why, key_id: u64, op: u16, ns: []const u8, now_ms: u64) void {
        t.total += 1;
        const i = t.find(address, why, key_id) orelse t.make(address, why, key_id) orelse {
            t.other += 1;
            return;
        };
        t.last = i;
        const r = &t.rows[i];
        r.count += 1;
        r.last_ms = now_ms;
        r.op = op;
        r.ns_len = @intCast(@min(ns.len, r.ns.len));
        @memcpy(r.ns[0..r.ns_len], ns[0..r.ns_len]);
    }

    fn find(t: *const Table, address: u32, why: Why, key_id: u64) ?usize {
        if (t.last < t.len and t.rows[t.last].is(address, why, key_id)) return t.last;
        for (t.rows[0..t.len], 0..) |*r, i| if (r.is(address, why, key_id)) return i;
        return null;
    }

    /// A row for a client not in the table. In a full one the oldest row
    /// whose key id may be made up makes way first. Such a row takes no
    /// other's place: a client making up ids would push out the rows an
    /// operator needs.
    fn make(t: *Table, address: u32, why: Why, key_id: u64) ?usize {
        const i = if (t.len < ROWS) blk: {
            t.len += 1;
            break :blk t.len - 1;
        } else blk: {
            const gone = t.oldest(false) orelse (if (!vouches(why)) return null else t.oldest(true).?);
            t.other += t.rows[gone].count;
            break :blk gone;
        };
        t.rows[i] = .{ .address = address, .why = why, .key_id = key_id, .count = 0, .last_ms = 0, .op = 0, .ns_len = 0, .ns = undefined };
        return i;
    }

    fn oldest(t: *const Table, vouched: bool) ?usize {
        var best: ?usize = null;
        for (t.rows[0..t.len], 0..) |*r, i| {
            if (r.vouched() != vouched) continue;
            if (best == null or r.last_ms < t.rows[best.?].last_ms) best = i;
        }
        return best;
    }
};

/// A shard's table, which another thread may read.
pub const Shared = struct {
    mutex: stdx.Mutex = .{},
    table: Table = .{},

    pub fn note(s: *Shared, address: u32, why: Why, key_id: u64, op: u16, ns: []const u8, now_ms: u64) void {
        s.mutex.lock();
        defer s.mutex.unlock();
        s.table.note(address, why, key_id, op, ns, now_ms);
    }
};

/// Every shard's rows as one list: a client whose requests went to several
/// shards has one row.
pub const Merged = struct {
    all: []Row,
    /// Those whose key id may be made up last, then by how many.
    rows: []Row,
    other: u64,

    pub fn of(gpa: std.mem.Allocator, shards: []Shared) error{OutOfMemory}!Merged {
        const all = try gpa.alloc(Row, shards.len * ROWS);
        var n: usize = 0;
        var other: u64 = 0;
        for (shards) |*s| {
            s.mutex.lock();
            defer s.mutex.unlock();
            const t = &s.table;
            @memcpy(all[n..][0..t.len], t.rows[0..t.len]);
            n += t.len;
            other += t.other;
        }
        std.mem.sortUnstable(Row, all[0..n], {}, sameTogether);
        var out: usize = 0;
        for (0..n) |i| {
            const r = all[i];
            if (out > 0 and all[out - 1].is(r.address, r.why, r.key_id)) {
                const into = &all[out - 1];
                const count = into.count + r.count;
                if (r.last_ms > into.last_ms) into.* = r;
                into.count = count;
                continue;
            }
            all[out] = r;
            out += 1;
        }
        std.mem.sortUnstable(Row, all[0..out], {}, first);
        return .{ .all = all, .rows = all[0..out], .other = other };
    }

    pub fn deinit(m: *const Merged, gpa: std.mem.Allocator) void {
        gpa.free(m.all);
    }

    fn sameTogether(_: void, a: Row, b: Row) bool {
        if (a.address != b.address) return a.address < b.address;
        if (a.why != b.why) return @backingInt(a.why) < @backingInt(b.why);
        return a.key_id < b.key_id;
    }

    fn first(_: void, a: Row, b: Row) bool {
        if (a.vouched() != b.vouched()) return a.vouched();
        if (a.count != b.count) return a.count > b.count;
        return sameTogether({}, a, b);
    }
};

/// An IPv4 address held in network order, as text; "unknown" for 0.
pub const Address = struct {
    address: u32,

    pub fn format(a: Address, w: *std.Io.Writer) std.Io.Writer.Error!void {
        if (a.address == 0) return w.writeAll("unknown");
        const b: [4]u8 = @bitCast(a.address);
        try w.print("{d}.{d}.{d}.{d}", .{ b[0], b[1], b[2], b[3] });
    }
};

/// When the node last logged that it counts such requests, over its shards.
pub const Line = struct {
    /// Monotonic ms, plus one; 0 for never.
    last: std.atomic.Value(u64) = .init(0),

    pub const EVERY_MS: u64 = 30_000;

    /// Whether the caller is the one to log, at `now_ms`. Asked only as a
    /// request is counted, so no shard wakes for it.
    pub fn due(l: *Line, now_ms: u64) bool {
        const last = l.last.load(.monotonic);
        if (last != 0 and now_ms + 1 -| last < EVERY_MS) return false;
        return l.last.cmpxchgStrong(last, now_ms + 1, .monotonic, .monotonic) == null;
    }
};

const testing = std.testing;

test "would deny: the shards' tables merge into one row a client, reason and key, with the latest request, made-up keys last" {
    var shards: [3]Shared = @splat(.{});
    shards[0].note(1, .no_key, 0, 0x100, "early", 10);
    shards[2].note(1, .no_key, 0, 0x101, "late", 20);
    shards[1].note(1, .no_key, 0, 0x102, "middle", 15);
    for (0..5) |_| shards[1].note(2, .revoked, 7, 0x100, "a", 5);
    for (0..9) |_| shards[0].note(3, .unknown_key, 99, 0x100, "a", 5);
    shards[1].table.other = 4;
    shards[2].table.other = 1;
    const m = try Merged.of(testing.allocator, &shards);
    defer m.deinit(testing.allocator);
    try testing.expectEqual(@as(usize, 3), m.rows.len);
    try testing.expectEqual(@as(u64, 5), m.other);
    try testing.expectEqual(Why.revoked, m.rows[0].why);
    try testing.expectEqual(@as(u64, 3), m.rows[1].count);
    try testing.expectEqualStrings("late", m.rows[1].namespace());
    try testing.expectEqual(@as(u16, 0x101), m.rows[1].op);
    try testing.expectEqual(Why.unknown_key, m.rows[2].why);
}

test "would deny: every shard's full table merges whole" {
    var shards: [2]Shared = @splat(.{});
    for (&shards, 0..) |*s, k| for (0..ROWS) |i| s.note(@intCast(1 + k * ROWS + i), .no_key, 0, 0x100, "a", i);
    const m = try Merged.of(testing.allocator, &shards);
    defer m.deinit(testing.allocator);
    try testing.expectEqual(@as(usize, 2 * ROWS), m.rows.len);
}

test "would deny: one line in 30 s for the node, the first at once" {
    var l: Line = .{};
    try testing.expect(l.due(0));
    try testing.expect(!l.due(0) and !l.due(Line.EVERY_MS - 1));
    try testing.expect(l.due(Line.EVERY_MS));
    try testing.expect(!l.due(Line.EVERY_MS + 1));
}

test "would deny: an address prints as it is written, and one not known as that" {
    var buf: [32]u8 = undefined;
    try testing.expectEqualStrings("10.1.2.3", try std.fmt.bufPrint(&buf, "{f}", .{Address{ .address = @bitCast([4]u8{ 10, 1, 2, 3 }) }}));
    try testing.expectEqualStrings("unknown", try std.fmt.bufPrint(&buf, "{f}", .{Address{ .address = 0 }}));
}

fn sum(t: *const Table) u64 {
    var n = t.other;
    for (t.rows[0..t.len]) |*r| n += r.count;
    return n;
}

test "would deny: a client's requests share a row that shows the last one, and each reason and key has its own" {
    var t: Table = .{};
    t.note(1, .no_key, 0, 0x100, "a", 10);
    t.note(1, .no_key, 0, 0x101, "longer", 20);
    t.note(1, .no_key, 0, 0x102, "b", 30);
    try testing.expectEqual(@as(usize, 1), t.len);
    try testing.expectEqual(@as(u64, 3), t.rows[0].count);
    try testing.expectEqual(@as(u16, 0x102), t.rows[0].op);
    try testing.expectEqualStrings("b", t.rows[0].namespace());
    t.note(2, .no_key, 0, 0x102, "b", 30);
    t.note(1, .revoked, 7, 0x102, "b", 30);
    t.note(1, .revoked, 8, 0x102, "b", 30);
    t.note(1, .no_key, 0, 0x102, "b", 40);
    try testing.expectEqual(@as(usize, 4), t.len);
    try testing.expectEqual(@as(u64, 4), t.rows[0].count);
    try testing.expectEqual(t.total, sum(&t));
}

test "would deny: made-up key ids push out only each other, whatever they are judged as, and nothing goes uncounted" {
    for ([_]Why{ .unknown_key, .not_visible, .not_ready, .fenced }) |made_up| {
        errdefer std.debug.print("{s}\n", .{@tagName(made_up)});
        var shards: [1]Shared = @splat(.{});
        const t = &shards[0].table;
        for (0..ROWS - 1) |i| t.note(@intCast(i + 1), .no_key, 0, 0x100, "a", i);
        for (0..1000) |i| t.note(9, made_up, i + 1, 0x100, "a", 1000 + i);
        for (0..50) |_| t.note(9, made_up, 1000, 0x100, "a", 2000);
        var known: usize = 0;
        for (t.rows[0..t.len]) |*r| known += @intFromBool(r.why == .no_key);
        try testing.expectEqual(@as(usize, ROWS - 1), known);
        // Listed last, however many its requests.
        const m = try Merged.of(testing.allocator, &shards);
        defer m.deinit(testing.allocator);
        try testing.expectEqual(made_up, m.rows[m.rows.len - 1].why);
        // A client to be fixed takes the made-up one's row, then the oldest.
        t.note(500, .revoked, 3, 0x100, "a", 1);
        t.note(501, .revoked, 3, 0x100, "a", 5000);
        for (t.rows[0..t.len]) |*r| try testing.expect(r.why != made_up and r.address != 1);
        // With no such row left, another made-up id gets none.
        t.note(9, made_up, 5000, 0x100, "a", 6000);
        for (t.rows[0..t.len]) |*r| try testing.expect(r.why != made_up);
        try testing.expectEqual(t.total, sum(t));
    }
}

test "would deny: a name longer than a namespace's is cut to fit" {
    var t: Table = .{};
    const long: [limits.MAX_NAMESPACE_NAME + 40]u8 = @splat('x');
    t.note(1, .no_key, 0, 0x100, &long, 1);
    try testing.expectEqual(limits.MAX_NAMESPACE_NAME, t.rows[0].namespace().len);
}
