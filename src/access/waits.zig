//! Answers to key and grant changes that applied, held until every shard
//! of this node judges requests by the change. An entry applying is not
//! enough: shards authorize against a copy, and one that hasn't installed a
//! copy with the change would refuse the key just handed out.
//!
//! Until its entry applies, a change waits as any write does (`Shard.park`),
//! which also answers one that was cut from the log, refused, or left when
//! the node stopped leading. Then, on shard 0:
//! - until a build shows the entry. A removal shows once a build is stamped
//!   with its fence, whether or not it is on disk: it takes effect at once.
//!   A copy leaves out anything else that isn't flushed.
//! - until every shard installed that build or a later one.
//! - until the entry is on this node's disk. Without this a crash could
//!   bring back a key whose revoke was answered.
//!
//! A refusal that rests on what applied ("no such key") waits for the disk
//! alone: read as "it is gone", it must not come back either.

const std = @import("std");
const hub_mod = @import("hub.zig");
const Hub = hub_mod.Hub;
const Builder = hub_mod.Builder;

/// How long an applied change may take to reach every shard before its
/// answer says what it is waiting on instead. From the apply, so a slow
/// commit doesn't spend it.
pub const WAIT_MS: i64 = 1_000;

pub const Outcome = union(enum) {
    /// Every shard judges by the change.
    usable,
    /// A build shows it, but this shard hasn't installed one in time.
    lagging: usize,
    /// It is on disk, and no build shows it in time.
    not_built,
    /// Every shard judges by it, and it isn't on disk in time: a crash now
    /// undoes it. Only a removal, as nothing else shows before its flush.
    in_force_unsaved,
    /// Not known to be on disk, nor that every shard judges by it.
    unsaved,
};

pub const Kind = enum {
    /// Shows in a build once it is flushed.
    addition,
    /// Moved the fence, as `Builder.applied` answered: what the apply did,
    /// not what the op was called.
    removal,
    /// A refusal, resting on what applied through its index.
    refusal,
};

pub fn Waits(comptime T: type) type {
    return struct {
        const Self = @This();

        /// `seq` is the build that shows the entry, 0 until one does.
        pub const Wait = struct { index: u64, kind: Kind, deadline_ms: i64, seq: u64 = 0, what: T };

        items: std.ArrayListUnmanaged(Wait) = .empty,

        /// Every wait must have been taken back first: each is a client
        /// owed an answer.
        pub fn deinit(self: *Self, gpa: std.mem.Allocator) void {
            std.debug.assert(self.items.items.len == 0);
            self.items.deinit(gpa);
        }

        /// The entry at `index` applied. For a change, `.addition` is always
        /// safe, only slower.
        pub fn add(self: *Self, gpa: std.mem.Allocator, hub: *Hub, index: u64, kind: Kind, now_ms: i64, what: T) error{OutOfMemory}!void {
            try self.items.append(gpa, .{ .index = index, .kind = kind, .deadline_ms = now_ms + WAIT_MS, .what = what });
            // Before any look at what is installed: a shard installs, then
            // reads this, so one of the two sees the other.
            _ = hub.install_waiters.fetchAdd(1, .seq_cst);
        }

        /// The lowest index some wait needs a build to reach the disk for,
        /// or 0. The builder tracks only the additions its rows hold, so a
        /// revoke of a key no copy ever showed leaves nothing there to ask
        /// for another build. The rest are `unsaved`'s: they need the flush
        /// and no build after it.
        pub fn needsFlush(self: *const Self, b: *const Builder) u64 {
            var low: u64 = 0;
            for (self.items.items) |w| {
                if (w.kind != .addition or w.seq != 0 or shows(b, w.index, false)) continue;
                if (low == 0 or w.index < low) low = w.index;
            }
            return low;
        }

        /// Whether a removal or a refusal waits for the disk, with the log
        /// flushed through `on_disk`.
        pub fn unsaved(self: *const Self, on_disk: u64) bool {
            for (self.items.items) |w| if (w.kind != .addition and w.index > on_disk) return true;
            return false;
        }

        /// Takes out every wait that is over, in the order they came, each
        /// handed to `to.waitOver(what, outcome)` once it is off the count.
        /// The log is flushed through `on_disk`.
        pub fn finish(self: *Self, hub: *Hub, b: *const Builder, on_disk: u64, now_ms: i64, to: anytype) void {
            // One pass, moving the rest down: a client can have many here.
            var kept: usize = 0;
            var i: usize = 0;
            while (i < self.items.items.len) : (i += 1) {
                const w = &self.items.items[i];
                if (w.kind != .refusal and w.seq == 0 and shows(b, w.index, w.kind == .removal)) w.seq = b.seq;
                const saved = w.index <= on_disk;
                const lagging: ?usize = if (w.seq == 0) null else hub.lagging(w.seq);
                const in_force = w.kind == .refusal or (w.seq != 0 and lagging == null);
                const outcome: ?Outcome = if (in_force and saved)
                    .usable
                else if (now_ms < w.deadline_ms)
                    null
                else if (!saved)
                    (if (in_force and w.kind != .refusal) .in_force_unsaved else .unsaved)
                else if (lagging) |shard|
                    .{ .lagging = shard }
                else
                    .not_built;
                const done = w.*;
                if (outcome) |o| {
                    _ = hub.install_waiters.fetchSub(1, .seq_cst);
                    to.waitOver(done.what, o);
                } else {
                    self.items.items[kept] = done;
                    kept += 1;
                }
            }
            self.items.shrinkRetainingCapacity(kept);
        }

        /// Takes out every wait, over or not, each handed to
        /// `to.waitStopped(what, saved)`: the node is stopping, its log
        /// flushed through `on_disk`.
        pub fn takeAll(self: *Self, hub: *Hub, on_disk: u64, to: anytype) void {
            for (self.items.items) |w| {
                _ = hub.install_waiters.fetchSub(1, .seq_cst);
                to.waitStopped(w.what, w.index <= on_disk);
            }
            self.items.clearRetainingCapacity();
        }

        /// How long shard 0 may sleep with these waits, or null for as long
        /// as it likes. Builds and installs wake it by themselves.
        pub fn timeoutMs(self: *const Self, now_ms: i64) ?u32 {
            var at: ?i64 = null;
            for (self.items.items) |w| at = @min(at orelse w.deadline_ms, w.deadline_ms);
            const t = at orelse return null;
            return if (t <= now_ms) 0 else @intCast(t - now_ms);
        }

        /// Whether the last build holds the entry at `index`. What it had
        /// applied is asked of both: the disk can be ahead of the apply, so
        /// a build's watermark may pass an entry its rows lack.
        fn shows(b: *const Builder, index: u64, removal: bool) bool {
            if (b.built_applied < index) return false;
            return if (removal) b.built_removed_through >= index else b.built_watermark >= index;
        }
    };
}

// ─── Tests ───────────────────────────────────────────────────────────────────

const testing = std.testing;
const TestWaits = Waits(u32);

/// A hub of two shards, shard 0's build state set by hand.
const Rig = struct {
    hub: *Hub,
    b: Builder = .{},
    w: TestWaits = .{},
    /// What the log is flushed through.
    disk: u64 = 0,

    fn init() !Rig {
        return .{ .hub = try Hub.create(testing.allocator, 2, .count) };
    }

    fn deinit(t: *Rig) void {
        t.w.takeAll(t.hub, t.disk, Drop{});
        t.w.deinit(testing.allocator);
        t.hub.destroy();
    }

    fn applied(t: *Rig, index: u64, removal: bool, now: i64, what: u32) !void {
        try t.w.add(testing.allocator, t.hub, index, if (removal) .removal else .addition, now, what);
    }

    /// A build from rows that had applied `at`, with `disk` flushed and the
    /// fence at `fence`; installed on shard 0 as `buildAll` does.
    fn build(t: *Rig, at: u64, disk: u64, fence: u64) void {
        t.b.seq += 1;
        t.b.built_applied = at;
        t.b.built_watermark = disk;
        t.disk = disk;
        t.b.built_removed_through = fence;
        t.install(0);
    }

    fn install(t: *Rig, shard: usize) void {
        t.hub.installed_seq[shard].store(t.b.seq, .seq_cst);
    }

    /// The one wait that is over at `now`, or null; more than one fails.
    fn next(t: *Rig, now: i64) ?Done {
        var got: Over = .{};
        t.w.finish(t.hub, &t.b, t.disk, now, &got);
        std.debug.assert(got.n <= 1);
        return if (got.n == 1) got.last else null;
    }
};

const Done = struct { what: u32, outcome: Outcome };

/// Counts the waits that end, and checks they come in order.
const Over = struct {
    n: usize = 0,
    last: Done = undefined,

    pub fn waitOver(o: *Over, what: u32, outcome: Outcome) void {
        std.debug.assert(o.n == 0 or o.last.what < what);
        o.n += 1;
        o.last = .{ .what = what, .outcome = outcome };
    }
};

const Drop = struct {
    pub fn waitStopped(_: Drop, _: u32, _: bool) void {}
};

test "access waits: an addition answers once a build holds it from disk and every shard installed that build" {
    var t = try Rig.init();
    defer t.deinit();
    t.build(4, 9, 0);
    t.install(1);
    try testing.expectEqual(@as(?u32, null), t.w.timeoutMs(0));
    try t.applied(5, false, 100, 50);
    try testing.expectEqual(@as(u32, 1), t.hub.install_waiters.load(.seq_cst));
    // The disk passed it, but that build's rows lacked it.
    try testing.expect(t.next(101) == null);
    // Its rows hold it, but the copy left it out: not on disk.
    t.build(5, 4, 0);
    t.install(1);
    try testing.expect(t.next(102) == null);
    t.build(5, 5, 0);
    try testing.expect(t.next(103) == null);
    t.install(1);
    try testing.expectEqual(Done{ .what = 50, .outcome = .usable }, t.next(104).?);
    try testing.expectEqual(@as(u32, 0), t.hub.install_waiters.load(.seq_cst));
}

test "access waits: a build that holds one create doesn't answer a later one" {
    var t = try Rig.init();
    defer t.deinit();
    try t.applied(5, false, 0, 50);
    try t.applied(6, false, 0, 60);
    t.build(6, 5, 0);
    t.install(1);
    try testing.expectEqual(@as(u32, 50), t.next(1).?.what);
    try testing.expect(t.next(1) == null);
    t.build(6, 6, 0);
    t.install(1);
    try testing.expectEqual(@as(u32, 60), t.next(2).?.what);
}

test "access waits: a removal every shard judges by is answered once it is on disk, and asks for the flush but no build" {
    var t = try Rig.init();
    defer t.deinit();
    try t.applied(5, true, 0, 50);
    t.build(5, 4, 5);
    t.install(1);
    try testing.expect(t.hub.allInstalled(t.b.seq));
    try testing.expect(t.next(1) == null);
    try testing.expectEqual(@as(u64, 0), t.w.needsFlush(&t.b));
    try testing.expect(t.w.unsaved(t.disk));
    t.disk = 5;
    try testing.expect(!t.w.unsaved(t.disk));
    try testing.expectEqual(Outcome.usable, t.next(2).?.outcome);
    // On disk first: still not before every shard judges by it.
    t.disk = 6;
    try t.applied(6, true, 0, 60);
    try testing.expect(t.next(3) == null);
    t.build(6, 6, 6);
    try testing.expect(t.next(3) == null);
    t.install(1);
    try testing.expectEqual(Outcome.usable, t.next(4).?.outcome);
    // On disk and out of time with a shard behind: that shard is named.
    t.disk = 7;
    try t.applied(7, true, 0, 70);
    t.build(7, 7, 7);
    try testing.expectEqual(Outcome{ .lagging = 1 }, t.next(WAIT_MS).?.outcome);
}

test "access waits: a refusal waits for the disk alone, asks for the flush but no build, and out of time isn't said to be in force" {
    var t = try Rig.init();
    defer t.deinit();
    t.disk = 4;
    try t.w.add(testing.allocator, t.hub, 5, .refusal, 0, 50);
    try testing.expect(t.next(1) == null);
    try testing.expectEqual(@as(u64, 0), t.w.needsFlush(&t.b));
    try testing.expect(t.w.unsaved(t.disk));
    try testing.expectEqual(Outcome.unsaved, t.next(WAIT_MS).?.outcome);
    try t.w.add(testing.allocator, t.hub, 5, .refusal, 0, 51);
    t.disk = 5;
    // Nothing was built, and nothing need be.
    try testing.expectEqual(Outcome.usable, t.next(1).?.outcome);
}

test "access waits: out of time and not on disk, a change is never answered as done, and one in force is told apart" {
    var t = try Rig.init();
    defer t.deinit();
    try t.applied(5, true, 0, 50);
    t.build(5, 4, 5);
    // Not on disk outweighs the shard behind.
    try testing.expect(t.next(WAIT_MS - 1) == null);
    try testing.expectEqual(Outcome.unsaved, t.next(WAIT_MS).?.outcome);
    try t.applied(5, true, 0, 51);
    t.install(1);
    try testing.expect(t.next(WAIT_MS - 1) == null);
    try testing.expectEqual(Outcome.in_force_unsaved, t.next(WAIT_MS).?.outcome);
    try t.applied(6, false, 0, 60);
    try testing.expectEqual(Outcome.unsaved, t.next(WAIT_MS).?.outcome);
}

test "access waits: a revoke of a key no copy showed asks for the flush and build nothing else would" {
    var t = try Rig.init();
    defer t.deinit();
    // A create at 4, flushed; its revoke at 5 moved no fence. The build is
    // stamped 4, and its rows hold no addition left to flush.
    try t.applied(5, false, 0, 50);
    t.build(5, 4, 0);
    t.install(1);
    try testing.expect(t.next(1) == null);
    const need = t.w.needsFlush(&t.b);
    try testing.expectEqual(@as(u64, 5), need);
    t.b.holdFor(need);
    try testing.expectEqual(@as(u64, 5), t.b.oldest_unflushed);
    t.b.flushed(5);
    try testing.expect(t.b.dirty);
    t.build(5, 5, 0);
    t.install(1);
    try testing.expectEqual(Outcome.usable, t.next(2).?.outcome);
    // An addition the builder already waits for keeps the lower index.
    t.b.oldest_unflushed = 3;
    t.b.holdFor(7);
    try testing.expectEqual(@as(u64, 3), t.b.oldest_unflushed);
    t.b.holdFor(0);
    try testing.expectEqual(@as(u64, 3), t.b.oldest_unflushed);
}

test "access waits: the deadline runs from the apply and names the shard behind, or no build" {
    var t = try Rig.init();
    defer t.deinit();
    try t.applied(5, false, 500, 50);
    try testing.expectEqual(@as(?u32, WAIT_MS), t.w.timeoutMs(500));
    try testing.expect(t.next(500 + WAIT_MS - 1) == null);
    t.disk = 5;
    try testing.expectEqual(Outcome.not_built, t.next(500 + WAIT_MS).?.outcome);
    try t.applied(5, false, 2_000, 51);
    t.build(5, 5, 0);
    try testing.expect(t.next(2_001) == null);
    // The second phase keeps the first's deadline.
    try testing.expectEqual(Outcome{ .lagging = 1 }, t.next(2_000 + WAIT_MS).?.outcome);
}

test "access waits: many changes no build shows ask for one flush and one build between them" {
    var t = try Rig.init();
    defer t.deinit();
    t.build(4, 4, 0);
    t.install(1);
    for (5..105) |i| try t.applied(i, false, 0, @intCast(i));
    // The lowest index alone is asked for; a flush takes the log to its
    // end, so one covers them all, and the build after it waits out the
    // window every addition shares.
    t.b.last_build_ms = 0;
    t.b.holdFor(t.w.needsFlush(&t.b));
    try testing.expectEqual(@as(u64, 5), t.b.oldest_unflushed);
    t.b.flushed(104);
    try testing.expect(!t.b.shouldBuild(t.hub, hub_mod.ADDITION_BUILD_MS - 1));
    try testing.expect(t.b.shouldBuild(t.hub, hub_mod.ADDITION_BUILD_MS));
    t.build(104, 104, 0);
    t.install(1);
    try testing.expectEqual(@as(u64, 0), t.w.needsFlush(&t.b));
    var all: Over = .{};
    t.w.finish(t.hub, &t.b, t.disk, 1, &all);
    try testing.expectEqual(@as(usize, 100), all.n);
    try testing.expectEqual(Outcome.usable, all.last.outcome);
    try testing.expectEqual(@as(u32, 0), t.hub.install_waiters.load(.seq_cst));
}
