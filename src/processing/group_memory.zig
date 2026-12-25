//! What a shard's aggregates may keep in memory: their groups, one for each
//! key they have met. Records name the keys, so without a limit one job
//! could take all of the node's memory. The whole limit is held in the node's
//! reserve (`memory_budget.reserve`), and one namespace may use half of it,
//! so no one namespace's jobs can shut the others' out; two at their half
//! can.
//!
//! What is allocated is counted: the keys, and each table at its full size.
//! A table that grows holds its old and its new self until it has moved, and
//! both count.

const std = @import("std");
const Allocator = std.mem.Allocator;
const Alignment = std.mem.Alignment;
const NamespaceId = @import("../namespace/table.zig").Id;

/// The least and the most a shard keeps for them unless told otherwise.
pub const MIN_BYTES: u64 = 8 << 20;
pub const MAX_BYTES: u64 = 64 << 20;

pub const GroupMemory = struct {
    /// For all of the shard's jobs together; one namespace's may use half.
    /// Wired by the shard, by the node's memory.
    limit: u64 = MIN_BYTES,
    held: u64 = 0,
    shares: std.AutoHashMapUnmanaged(NamespaceId, *Share) = .empty,

    /// The share of `ns`, for one more aggregate of its jobs: `leave` it
    /// once that has freed its groups.
    pub fn join(self: *GroupMemory, gpa: Allocator, ns: NamespaceId) error{OutOfMemory}!*Share {
        const e = try self.shares.getOrPut(gpa, ns);
        if (!e.found_existing) {
            errdefer self.shares.removeByPtr(e.key_ptr);
            const s = try gpa.create(Share);
            s.* = .{ .of = self, .ns = ns };
            e.value_ptr.* = s;
        }
        e.value_ptr.*.users += 1;
        return e.value_ptr.*;
    }

    pub fn leave(self: *GroupMemory, gpa: Allocator, share: *Share) void {
        share.users -= 1;
        if (share.users > 0) return;
        std.debug.assert(share.held == 0);
        _ = self.shares.remove(share.ns);
        gpa.destroy(share);
    }

    /// Every aggregate has left.
    pub fn deinit(self: *GroupMemory, gpa: Allocator) void {
        std.debug.assert(self.held == 0 and self.shares.count() == 0);
        self.shares.deinit(gpa);
    }
};

/// What one namespace's aggregates on the shard hold.
pub const Share = struct {
    of: *GroupMemory,
    ns: NamespaceId,
    held: u64 = 0,
    users: u32 = 0,

    /// What it may still take: of its own half, and of the whole.
    pub fn room(s: *const Share) u64 {
        return @min(s.of.limit / 2 -| s.held, s.of.limit -| s.of.held);
    }
};

/// One aggregate's groups: counts what they take over `backing`, and refuses
/// what would pass a limit before it is allocated.
pub const Groups = struct {
    backing: Allocator,
    /// Null in an operator's own tests: no limit.
    share: ?*Share = null,
    held: u64 = 0,
    /// The limit that refused the last allocation asked for: null when it
    /// was made, or when the node itself was short of memory.
    past: ?Past = null,
    /// What the last allocation a limit refused would have taken.
    refused: u64 = 0,

    pub const Past = enum { namespace, shard };

    pub fn allocator(self: *Groups) Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }

    /// What `len` bytes are counted as: small ones by about the size class
    /// the heap rounds them up to, as a key is often a few bytes; large ones
    /// as they are, though the heap rounds those up to whole pages.
    pub fn cost(len: usize) u64 {
        return if (len >= 64 << 10) len else std.math.ceilPowerOfTwoAssert(u64, @max(len, 32));
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: Alignment, ret_addr: usize) ?[*]u8 {
        const self: *Groups = @ptrCast(@alignCast(ctx));
        const n = cost(len);
        self.past = null;
        if (self.share) |s| {
            if (s.held + n > s.of.limit / 2) self.past = .namespace else if (s.of.held + n > s.of.limit) self.past = .shard;
            if (self.past != null) {
                self.refused = n;
                return null;
            }
        }
        const p = self.backing.rawAlloc(len, alignment, ret_addr) orelse return null;
        self.held += n;
        if (self.share) |s| {
            s.held += n;
            s.of.held += n;
        }
        return p;
    }

    // Never in place, so what is counted doesn't turn on the heap.
    fn resize(_: *anyopaque, _: []u8, _: Alignment, _: usize, _: usize) bool {
        return false;
    }

    fn remap(_: *anyopaque, _: []u8, _: Alignment, _: usize, _: usize) ?[*]u8 {
        return null;
    }

    fn free(ctx: *anyopaque, memory: []u8, alignment: Alignment, ret_addr: usize) void {
        const self: *Groups = @ptrCast(@alignCast(ctx));
        self.backing.rawFree(memory, alignment, ret_addr);
        const n = cost(memory.len);
        self.held -= n;
        if (self.share) |s| {
            s.held -= n;
            s.of.held -= n;
        }
    }
};

const testing = std.testing;

test "group memory: a namespace may take half to the byte, the shard the whole, and what is freed is given back" {
    const gpa = testing.allocator;
    var m: GroupMemory = .{ .limit = 1024 };
    defer m.deinit(gpa);
    const one = try m.join(gpa, .of(1));
    // A second job of the same namespace has the same share.
    try testing.expectEqual(one, try m.join(gpa, .of(1)));
    const two = try m.join(gpa, .of(2));
    const three = try m.join(gpa, .of(3));
    var a: Groups = .{ .backing = gpa, .share = one };
    var b: Groups = .{ .backing = gpa, .share = one };
    var c: Groups = .{ .backing = gpa, .share = two };
    var d: Groups = .{ .backing = gpa, .share = three };

    const a1 = try a.allocator().alloc(u8, 256);
    const b1 = try b.allocator().alloc(u8, 256);
    try testing.expectError(error.OutOfMemory, a.allocator().alloc(u8, 1));
    try testing.expectEqual(Groups.Past.namespace, a.past.?);
    try testing.expectEqual(@as(u64, 0), one.room());
    try testing.expectEqual(@as(u64, 512), three.room());
    // Another namespace's isn't touched by it, until the shard is full.
    const c1 = try c.allocator().alloc(u8, 480);
    try testing.expectEqual(@as(u64, 1024), m.held);
    try testing.expectError(error.OutOfMemory, d.allocator().alloc(u8, 1));
    try testing.expectEqual(Groups.Past.shard, d.past.?);
    try testing.expectEqual(@as(u64, 0), three.room());

    b.allocator().free(b1);
    const d1 = try d.allocator().alloc(u8, 256);
    try testing.expectEqual(@as(?Groups.Past, null), d.past);
    a.allocator().free(a1);
    c.allocator().free(c1);
    d.allocator().free(d1);
    for ([_]*Share{ one, one, two, three }) |s| m.leave(gpa, s);
    try testing.expectEqual(@as(u64, 0), m.held);
}

test "group memory: a node short of memory is no limit passed, and nothing is counted" {
    var failing = testing.FailingAllocator.init(testing.allocator, .{ .fail_index = 0 });
    var m: GroupMemory = .{};
    defer m.deinit(testing.allocator);
    const s = try m.join(testing.allocator, .default);
    defer m.leave(testing.allocator, s);
    var g: Groups = .{ .backing = failing.allocator(), .share = s };
    try testing.expectError(error.OutOfMemory, g.allocator().alloc(u8, 10));
    try testing.expectEqual(@as(?Groups.Past, null), g.past);
    try testing.expectEqual(@as(u64, 0), m.held);
}
