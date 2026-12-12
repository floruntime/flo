//! The node's namespace table: every namespace's name and dense id, as
//! shard 0 published them. Every shard thread reads it; only shard 0's
//! thread writes it, and only once a create is on disk.
//!
//! Shared across shard threads, an exception to a shard's state being its
//! own thread's. It is safe because the table only grows: an entry, once
//! published, never changes or goes. A publish writes the name, then
//! release-stores its length, then release-stores the id into its index
//! slot, then release-stores `published_index`. A reader that
//! acquire-loads an index slot or an id's length sees the whole name
//! behind it, and one that reads `published_index` sees every entry
//! published at or below it. Readers take no lock and never wait.

const std = @import("std");
const Allocator = std.mem.Allocator;
const Atomic = std.atomic.Value;

/// A namespace, below the edge: the edge resolves a request's name to its
/// id once, and what runs past it names the namespace by id. A distinct
/// type, so a hash or a count can't be passed for one.
pub const Id = enum(u32) {
    /// Never a namespace's: an entry that carries 0 names none.
    invalid = 0,
    default = 1,
    system = 2,
    _,

    pub fn of(n: u32) Id {
        return @fromBackingInt(@intCast(n));
    }

    pub fn int(id: Id) u32 {
        return @backingInt(id);
    }

    /// The id as it leads a key: fixed width, big-endian, so one
    /// namespace's keys sort together.
    pub fn bytes(id: Id) [4]u8 {
        var b: [4]u8 = undefined;
        std.mem.writeInt(u32, &b, @backingInt(id), .big);
        return b;
    }
};

pub const INVALID: Id = .invalid;
pub const DEFAULT: Id = .default;
pub const SYSTEM: Id = .system;
/// Ids below this are compile-time constants, never allocated.
pub const FIRST_ALLOCATED: Id = .of(16);

/// The most live namespaces: tenants and admins alike, until principals
/// split the count.
pub const MAX_LIVE: u32 = 4096;

/// Every id the table can hold: the reserved ones, then one per live
/// namespace. Ids are never reused, and nothing is deleted yet, so this
/// bounds the ids too.
pub const CAPACITY: u32 = FIRST_ALLOCATED.int() + MAX_LIVE;

/// Open-addressed name → id slots, at most half full.
const INDEX_SLOTS: u32 = 2 * std.math.ceilPowerOfTwoAssert(u32, CAPACITY);

/// The table's names and nothing else of it, for a reader that may learn
/// which namespaces exist and no more: no quota, no usage. The console
/// reads it in process, since it authenticates no one and so may not ask
/// the client port for the catalog; once the console signs its users in,
/// it asks over `authorize` like any operator and this goes.
pub const Names = struct {
    published_table: *const Table,

    pub fn of(t: *const Table) Names {
        return .{ .published_table = t };
    }

    /// The name published as `id`, or null: never the system namespace's.
    pub fn nameOf(self: Names, id: Id) ?[]const u8 {
        if (id == SYSTEM) return null;
        return self.published_table.nameOf(id);
    }

    /// Every published name a client may use, by id: not the system
    /// namespace's, which no client may name.
    pub fn iterator(self: Names) Iterator {
        return .{ .names = self };
    }

    pub const Iterator = struct {
        names: Names,
        next_id: u32 = 0,

        pub fn next(it: *Iterator) ?[]const u8 {
            while (it.next_id < CAPACITY) {
                const id = Id.of(it.next_id);
                it.next_id += 1;
                if (id == SYSTEM) continue;
                if (it.names.nameOf(id)) |n| return n;
            }
            return null;
        }
    };
};

pub const Table = struct {
    allocator: Allocator,
    /// Each id's name, owned. Written once, before its length.
    names: [CAPACITY][*]const u8 = undefined,
    /// Each id's name length; 0 until the id is published.
    lens: [CAPACITY]Atomic(u32) = @splat(.init(0)),
    /// Name hash → id; 0 is an empty slot.
    index: [INDEX_SLOTS]Atomic(Id) = @splat(.init(INVALID)),
    /// Shard 0's log index of the last change the table holds. Every entry
    /// at or below it is published.
    published_index: Atomic(u64) = .init(0),
    /// Each id's run-history quota over every shard (none is
    /// `maxInt(u64)`), and shard 0's log index that set it. An index of 0
    /// is none published yet: shard 0 publishes a namespace's quota before
    /// its name, and every name's at boot. The quota is stored before its
    /// index, and a reader loads the index first.
    quotas: [CAPACITY]Atomic(u64) = @splat(.init(0)),
    quota_indexes: [CAPACITY]Atomic(u64) = @splat(.init(0)),
    /// Moves on every quota published: a shard that found nothing to bind
    /// over a whole walk of the table at one epoch has nothing to bind
    /// until it moves.
    quota_epoch: Atomic(u64) = .init(0),

    /// A table holding the reserved names, published before any entry.
    pub fn create(allocator: Allocator) !*Table {
        const t = try allocator.create(Table);
        errdefer allocator.destroy(t);
        t.* = .{ .allocator = allocator };
        errdefer t.freeNames();
        try t.publish(DEFAULT, "default", 0);
        try t.publish(SYSTEM, "_flo", 0);
        return t;
    }

    pub fn destroy(self: *Table) void {
        self.freeNames();
        self.allocator.destroy(self);
    }

    fn freeNames(self: *Table) void {
        for (&self.lens, 0..) |*len, id| {
            const n = len.load(.monotonic);
            if (n > 0) self.allocator.free(self.names[id][0..n]);
        }
    }

    /// Publish `name` as `id`, known at shard 0's log index `index`. Shard
    /// 0's thread only; the id is new and the name not yet published.
    pub fn publish(self: *Table, id: Id, name: []const u8, index: u64) !void {
        std.debug.assert(id != INVALID and id.int() < CAPACITY and name.len > 0);
        std.debug.assert(self.lens[id.int()].load(.monotonic) == 0);
        const owned = try self.allocator.dupe(u8, name);
        self.names[id.int()] = owned.ptr;
        self.lens[id.int()].store(@intCast(owned.len), .release);
        var slot = slotOf(name);
        while (true) : (slot = (slot + 1) & (INDEX_SLOTS - 1)) {
            // One writer: an empty slot stays empty until it writes it.
            if (self.index[slot].load(.monotonic) == INVALID) {
                self.index[slot].store(id, .release);
                break;
            }
        }
        if (index > self.published_index.load(.monotonic)) self.published_index.store(index, .release);
    }

    /// Publish `id`'s quota `quota`, set at shard 0's log index `index`.
    /// Shard 0's thread only; an index at or below the one published
    /// changes nothing.
    pub fn publishQuota(self: *Table, id: Id, quota: u64, index: u64) void {
        std.debug.assert(id != INVALID and id.int() < CAPACITY and index > 0);
        if (index <= self.quota_indexes[id.int()].load(.monotonic)) return;
        self.quotas[id.int()].store(quota, .release);
        self.quota_indexes[id.int()].store(index, .release);
        _ = self.quota_epoch.fetchAdd(1, .release);
    }

    pub fn quotaEpoch(self: *const Table) u64 {
        return self.quota_epoch.load(.acquire);
    }

    /// `id`'s quota as published, and the index that set it; null for none
    /// published yet.
    pub fn quotaOf(self: *const Table, id: Id) ?struct { quota: u64, index: u64 } {
        if (id == INVALID or id.int() >= CAPACITY) return null;
        const index = self.quota_indexes[id.int()].load(.acquire);
        if (index == 0) return null;
        return .{ .quota = self.quotas[id.int()].load(.acquire), .index = index };
    }

    /// The id published for `name`, or null.
    pub fn lookup(self: *const Table, name: []const u8) ?Id {
        if (name.len == 0) return null;
        var slot = slotOf(name);
        while (true) : (slot = (slot + 1) & (INDEX_SLOTS - 1)) {
            const id = self.index[slot].load(.acquire);
            if (id == INVALID) return null;
            if (std.mem.eql(u8, self.nameOf(id).?, name)) return id;
        }
    }

    /// The name published as `id`, or null.
    pub fn nameOf(self: *const Table, id: Id) ?[]const u8 {
        if (id == INVALID or id.int() >= CAPACITY) return null;
        const n = self.lens[id.int()].load(.acquire);
        if (n == 0) return null;
        return self.names[id.int()][0..n];
    }

    /// Every entry at or below `index` is published. Shard 0's thread only.
    pub fn notePublished(self: *Table, index: u64) void {
        if (index > self.published_index.load(.monotonic)) self.published_index.store(index, .release);
    }

    pub fn publishedIndex(self: *const Table) u64 {
        return self.published_index.load(.acquire);
    }

    fn slotOf(name: []const u8) u32 {
        return @truncate(std.hash.Wyhash.hash(0x6e732d74626c, name) & (INDEX_SLOTS - 1));
    }
};

const testing = std.testing;

test "namespace table: default and _flo are published from the start, and nothing else" {
    const t = try Table.create(testing.allocator);
    defer t.destroy();
    try testing.expectEqual(@as(?Id, DEFAULT), t.lookup("default"));
    try testing.expectEqual(@as(?Id, SYSTEM), t.lookup("_flo"));
    try testing.expectEqualStrings("default", t.nameOf(DEFAULT).?);
    try testing.expect(t.lookup("orders") == null);
    try testing.expect(t.nameOf(INVALID) == null);
    try testing.expect(t.nameOf(FIRST_ALLOCATED) == null);
    try testing.expectEqual(@as(u64, 0), t.publishedIndex());
}

test "namespace table: a published name is found by name and by id, and the index moves forward only" {
    const t = try Table.create(testing.allocator);
    defer t.destroy();
    try t.publish(FIRST_ALLOCATED, "orders", 9);
    try testing.expectEqual(@as(?Id, FIRST_ALLOCATED), t.lookup("orders"));
    try testing.expectEqualStrings("orders", t.nameOf(FIRST_ALLOCATED).?);
    try testing.expectEqual(@as(u64, 9), t.publishedIndex());
    // A publish at a lower index leaves it where it was.
    try t.publish(.of(FIRST_ALLOCATED.int() + 1), "ledger", 7);
    try testing.expectEqual(@as(u64, 9), t.publishedIndex());
}

test "namespace table: it holds every id it can, and every name is found" {
    const t = try Table.create(testing.allocator);
    defer t.destroy();
    var buf: [16]u8 = undefined;
    var n: u32 = FIRST_ALLOCATED.int();
    while (n < CAPACITY) : (n += 1) try t.publish(.of(n), try std.fmt.bufPrint(&buf, "ns{d}", .{n}), n);
    n = FIRST_ALLOCATED.int();
    while (n < CAPACITY) : (n += 1) try testing.expectEqual(@as(?Id, .of(n)), t.lookup(try std.fmt.bufPrint(&buf, "ns{d}", .{n})));
    try testing.expect(t.lookup("ns1") == null);
}

test "namespace table: readers racing the publisher see whole names, and everything up to the published index" {
    const Shared = struct {
        t: *Table,
        done: Atomic(bool) = .init(false),
        bad: Atomic(u32) = .init(0),
        checks: Atomic(u64) = .init(0),

        fn name(buf: []u8, n: u32) []const u8 {
            return std.fmt.bufPrint(buf, "name-{d}-{d}", .{ n, n *% 2654435761 }) catch unreachable;
        }

        fn read(s: *@This()) void {
            var buf: [48]u8 = undefined;
            while (!s.done.load(.acquire)) {
                // Past the published index, an id being published right
                // now: its length or its index slot, once seen, must
                // bring the whole name with it.
                const frontier = s.t.publishedIndex() + 1;
                var probe: u32 = @intCast(@max(frontier, FIRST_ALLOCATED.int()));
                while (probe < @min(frontier + 4, CAPACITY)) : (probe += 1) {
                    const want = name(&buf, probe);
                    if (s.t.nameOf(.of(probe))) |got| {
                        if (!std.mem.eql(u8, got, want)) _ = s.bad.fetchAdd(1, .monotonic);
                    }
                    if (s.t.lookup(want)) |found| {
                        if (found != Id.of(probe)) _ = s.bad.fetchAdd(1, .monotonic);
                    }
                }
                // Everything at or below the published index is there, whole.
                const upto = s.t.publishedIndex();
                var n: u32 = FIRST_ALLOCATED.int();
                while (n <= upto) : (n += 1) {
                    const want = name(&buf, n);
                    if (s.t.lookup(want) != Id.of(n)) _ = s.bad.fetchAdd(1, .monotonic);
                    const got = s.t.nameOf(.of(n)) orelse {
                        _ = s.bad.fetchAdd(1, .monotonic);
                        continue;
                    };
                    if (!std.mem.eql(u8, got, want)) _ = s.bad.fetchAdd(1, .monotonic);
                }
                _ = s.checks.fetchAdd(1, .monotonic);
            }
        }
    };
    // Several fresh tables, each filled while readers race it, so a
    // reordered store has many chances to be seen.
    for (0..16) |_| {
        const t = try Table.create(testing.allocator);
        defer t.destroy();
        var shared: Shared = .{ .t = t };
        var readers: [4]std.Thread = undefined;
        for (&readers) |*r| r.* = try std.Thread.spawn(.{}, Shared.read, .{&shared});
        var buf: [48]u8 = undefined;
        var n: u32 = FIRST_ALLOCATED.int();
        // The id doubles as the index it was published at.
        while (n < CAPACITY) : (n += 1) try t.publish(.of(n), Shared.name(&buf, n), n);
        shared.done.store(true, .release);
        for (readers) |r| r.join();
        try testing.expectEqual(@as(u32, 0), shared.bad.load(.monotonic));
        try testing.expect(shared.checks.load(.monotonic) > 0);
    }
}

test "namespace table: the names view lists every published name but the system's, and offers nothing but names" {
    const t = try Table.create(std.testing.allocator);
    defer t.destroy();
    try t.publish(FIRST_ALLOCATED, "orders", 1);
    try t.publish(Id.of(FIRST_ALLOCATED.int() + 1), "billing", 2);
    var got: [3][]const u8 = undefined;
    var n: usize = 0;
    var it = Names.of(t).iterator();
    while (it.next()) |name| : (n += 1) got[n] = name;
    try std.testing.expectEqual(@as(usize, 3), n);
    for ([_][]const u8{ "default", "orders", "billing" }) |want| {
        var seen = false;
        for (got[0..n]) |g| seen = seen or std.mem.eql(u8, g, want);
        try std.testing.expect(seen);
    }
    // Asked for the system namespace's name outright: none.
    try std.testing.expect(t.nameOf(SYSTEM) != null);
    try std.testing.expect(Names.of(t).nameOf(SYSTEM) == null);
    // A reader holding the view reaches the table only through names:
    // none of the table's other calls is on it.
    inline for (.{ "quotaOf", "quotaEpoch", "publishQuota", "lookup", "publish", "notePublished", "publishedIndex", "destroy" }) |other| {
        comptime std.debug.assert(@hasDecl(Table, other));
        try std.testing.expect(!@hasDecl(Names, other));
    }
}
