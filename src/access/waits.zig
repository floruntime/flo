//! Answers to key and grant changes, held until every shard of this node
//! judges requests by the change. An entry applying is not enough: shards
//! authorize against a copy, and one that hasn't installed a copy with the
//! change would refuse the key just handed out, or still hold an old role.
//!
//! A wait goes through three states, all on shard 0:
//! - `proposed`: its entry hasn't applied here. Matched by index and term:
//!   another term's entry at the same index means this one was cut from the
//!   log and never ran.
//! - `applied`: until a build shows the entry. A removal shows once a build
//!   is stamped with its fence. Anything else also waits for the disk: a
//!   copy leaves out what isn't flushed.
//! - `built`: until every shard installed that build or a later one.
//!
//! The deadline runs from the apply, so a slow commit doesn't spend it.

const std = @import("std");
const hub_mod = @import("hub.zig");
const Hub = hub_mod.Hub;
const Builder = hub_mod.Builder;

/// How long an applied change may take to reach every shard before its
/// answer says what it is waiting on instead.
pub const WAIT_MS: i64 = 1_000;

pub const Outcome = union(enum) {
    /// Every shard judges by the change.
    usable,
    /// Another term's entry holds its index: it never ran.
    lost,
    /// Its apply refused it: nothing changed.
    refused,
    /// Applied, but this shard hasn't installed it in time.
    lagging: usize,
    /// Applied, but no build shows it in time.
    not_built,
};

pub fn Waits(comptime T: type) type {
    return struct {
        const Self = @This();

        const State = union(enum) {
            proposed,
            applied: struct { removal: bool, deadline_ms: i64 },
            built: struct { seq: u64, deadline_ms: i64 },
            done: Outcome,
        };

        pub const Wait = struct { index: u64, term: u64, what: T, state: State };
        pub const Done = struct { what: T, outcome: Outcome };

        items: std.ArrayListUnmanaged(Wait) = .empty,

        /// Every wait must have been taken back first: each is a client
        /// owed an answer.
        pub fn deinit(self: *Self, gpa: std.mem.Allocator) void {
            std.debug.assert(self.items.items.len == 0);
            self.items.deinit(gpa);
        }

        /// Room for one more, before its entry is proposed: an entry in the
        /// log can't be taken back for want of memory to answer it.
        pub fn reserve(self: *Self, gpa: std.mem.Allocator) error{OutOfMemory}!void {
            try self.items.ensureUnusedCapacity(gpa, 1);
        }

        /// The entry proposed at (`index`, `term`); needs `reserve`.
        pub fn addProposed(self: *Self, hub: *Hub, index: u64, term: u64, what: T) void {
            self.add(hub, .{ .index = index, .term = term, .what = what, .state = .proposed });
        }

        /// An entry that already applied, by its index: a create sent again
        /// answers with the key it made, which may not be usable yet. Waits
        /// as an addition, which is never early. Needs `reserve`.
        pub fn addApplied(self: *Self, hub: *Hub, index: u64, now_ms: i64, what: T) void {
            self.add(hub, .{ .index = index, .term = 0, .what = what, .state = .{ .applied = .{ .removal = false, .deadline_ms = now_ms + WAIT_MS } } });
        }

        fn add(self: *Self, hub: *Hub, w: Wait) void {
            self.items.appendAssumeCapacity(w);
            // Before any look at what is installed: a shard installs, then
            // reads this, so one of the two sees the other.
            _ = hub.install_waiters.fetchAdd(1, .seq_cst);
        }

        /// The entry at (`index`, `term`) applied here. `removal` is whether
        /// it moved the fence, as `Builder.applied` answered: what the apply
        /// did, not what the op was called.
        pub fn applied(self: *Self, index: u64, term: u64, removal: bool, refused: bool, now_ms: i64) void {
            for (self.items.items) |*w| {
                if (w.state != .proposed or w.index != index) continue;
                w.state = if (w.term != term)
                    .{ .done = .lost }
                else if (refused)
                    .{ .done = .refused }
                else
                    .{ .applied = .{ .removal = removal, .deadline_ms = now_ms + WAIT_MS } };
            }
        }

        /// The lowest index some wait needs a build to reach the disk for,
        /// or 0. The builder tracks only the additions its rows hold, so a
        /// revoke of a key no copy ever showed leaves nothing there to ask
        /// for another build.
        pub fn needsFlush(self: *const Self, b: *const Builder) u64 {
            var low: u64 = 0;
            for (self.items.items) |w| switch (w.state) {
                .applied => |a| if (!a.removal and !shows(b, w.index, false) and (low == 0 or w.index < low)) {
                    low = w.index;
                },
                else => {},
            };
            return low;
        }

        /// The next wait that is over, taken out; call until null.
        pub fn next(self: *Self, hub: *Hub, b: *const Builder, now_ms: i64) ?Done {
            for (self.items.items, 0..) |*w, i| {
                if (w.state == .applied) {
                    const a = w.state.applied;
                    if (shows(b, w.index, a.removal))
                        w.state = .{ .built = .{ .seq = b.seq, .deadline_ms = a.deadline_ms } }
                    else if (now_ms >= a.deadline_ms)
                        w.state = .{ .done = .not_built };
                }
                if (w.state == .built) {
                    const s = w.state.built;
                    if (hub.lagging(s.seq)) |shard| {
                        if (now_ms >= s.deadline_ms) w.state = .{ .done = .{ .lagging = shard } };
                    } else w.state = .{ .done = .usable };
                }
                if (w.state == .done) {
                    const d: Done = .{ .what = w.what, .outcome = w.state.done };
                    self.remove(hub, i);
                    return d;
                }
            }
            return null;
        }

        /// The next wait whose entry hasn't applied, taken out: this node
        /// stopped leading, so it can't say whether the entry will commit.
        pub fn takeProposed(self: *Self, hub: *Hub) ?T {
            for (self.items.items, 0..) |w, i| if (w.state == .proposed) {
                self.remove(hub, i);
                return w.what;
            };
            return null;
        }

        /// Any wait, taken out: the node is stopping.
        pub fn takeAny(self: *Self, hub: *Hub) ?T {
            if (self.items.items.len == 0) return null;
            const what = self.items.items[0].what;
            self.remove(hub, 0);
            return what;
        }

        fn remove(self: *Self, hub: *Hub, i: usize) void {
            _ = self.items.orderedRemove(i);
            _ = hub.install_waiters.fetchSub(1, .seq_cst);
        }

        /// How long shard 0 may sleep with these waits, or null for as long
        /// as it likes. Builds and installs wake it by themselves.
        pub fn timeoutMs(self: *const Self, now_ms: i64) ?u32 {
            var at: ?i64 = null;
            for (self.items.items) |w| {
                const t = switch (w.state) {
                    .proposed => continue,
                    .applied => |a| a.deadline_ms,
                    .built => |s| s.deadline_ms,
                    .done => return 0,
                };
                if (at == null or t < at.?) at = t;
            }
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

    fn init() !Rig {
        return .{ .hub = try Hub.create(testing.allocator, 2) };
    }

    fn deinit(t: *Rig) void {
        while (t.w.takeAny(t.hub)) |_| {}
        t.w.deinit(testing.allocator);
        t.hub.destroy();
    }

    fn propose(t: *Rig, index: u64, term: u64, what: u32) !void {
        try t.w.reserve(testing.allocator);
        t.w.addProposed(t.hub, index, term, what);
    }

    /// A build from rows that had applied `at`, with `disk` flushed and the
    /// fence at `fence`; installed on shard 0 as `buildAll` does.
    fn build(t: *Rig, at: u64, disk: u64, fence: u64) void {
        t.b.seq += 1;
        t.b.built_applied = at;
        t.b.built_watermark = disk;
        t.b.built_removed_through = fence;
        t.install(0);
    }

    fn install(t: *Rig, shard: usize) void {
        t.hub.installed_seq[shard].store(t.b.seq, .seq_cst);
    }

    fn next(t: *Rig, now: i64) ?TestWaits.Done {
        return t.w.next(t.hub, &t.b, now);
    }
};

test "access waits: an addition answers once a build holds it from disk and every shard installed that build" {
    var t = try Rig.init();
    defer t.deinit();
    try t.propose(5, 1, 50);
    try testing.expectEqual(@as(u32, 1), t.hub.install_waiters.load(.seq_cst));
    t.build(4, 9, 0);
    t.install(1);
    // Not applied: no build or deadline answers it.
    try testing.expect(t.next(1_000_000) == null);
    try testing.expectEqual(@as(?u32, null), t.w.timeoutMs(0));
    t.w.applied(5, 1, false, false, 100);
    // The disk passed it, but that build's rows lacked it.
    try testing.expect(t.next(101) == null);
    // Its rows hold it, but the copy left it out: not on disk.
    t.build(5, 4, 0);
    t.install(1);
    try testing.expect(t.next(102) == null);
    t.build(5, 5, 0);
    try testing.expect(t.next(103) == null);
    t.install(1);
    try testing.expectEqual(TestWaits.Done{ .what = 50, .outcome = .usable }, t.next(104).?);
    try testing.expectEqual(@as(u32, 0), t.hub.install_waiters.load(.seq_cst));
}

test "access waits: a build that holds one create doesn't answer a later one" {
    var t = try Rig.init();
    defer t.deinit();
    try t.propose(5, 1, 50);
    try t.propose(6, 1, 60);
    t.w.applied(5, 1, false, false, 0);
    t.w.applied(6, 1, false, false, 0);
    t.build(6, 5, 0);
    t.install(1);
    try testing.expectEqual(@as(u32, 50), t.next(1).?.what);
    try testing.expect(t.next(1) == null);
    t.build(6, 6, 0);
    t.install(1);
    try testing.expectEqual(@as(u32, 60), t.next(2).?.what);
}

test "access waits: a removal waits for its fence, not the disk" {
    var t = try Rig.init();
    defer t.deinit();
    try t.propose(5, 1, 50);
    t.w.applied(5, 1, true, false, 0);
    try testing.expectEqual(@as(u64, 0), t.w.needsFlush(&t.b));
    t.build(5, 0, 5);
    t.install(1);
    try testing.expectEqual(Outcome.usable, t.next(1).?.outcome);
}

test "access waits: a revoke of a key no copy showed asks for the flush and build nothing else would" {
    var t = try Rig.init();
    defer t.deinit();
    // A create at 4, flushed; its revoke at 5 moved no fence. The build is
    // stamped 4, and its rows hold no addition left to flush.
    try t.propose(5, 1, 50);
    t.w.applied(5, 1, false, false, 0);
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

test "access waits: another term's entry at the index is a change that never ran; a refused one answers at once" {
    var t = try Rig.init();
    defer t.deinit();
    try t.propose(5, 1, 50);
    try t.propose(6, 2, 60);
    t.w.applied(5, 2, false, false, 0);
    t.w.applied(6, 2, false, true, 0);
    try testing.expectEqual(@as(?u32, 0), t.w.timeoutMs(0));
    try testing.expectEqual(TestWaits.Done{ .what = 50, .outcome = .lost }, t.next(0).?);
    try testing.expectEqual(TestWaits.Done{ .what = 60, .outcome = .refused }, t.next(0).?);
}

test "access waits: the deadline runs from the apply and names the shard behind, or no build" {
    var t = try Rig.init();
    defer t.deinit();
    try t.propose(5, 1, 50);
    t.w.applied(5, 1, false, false, 500);
    try testing.expectEqual(@as(?u32, WAIT_MS), t.w.timeoutMs(500));
    try testing.expect(t.next(500 + WAIT_MS - 1) == null);
    try testing.expectEqual(Outcome.not_built, t.next(500 + WAIT_MS).?.outcome);
    try t.w.reserve(testing.allocator);
    t.w.addApplied(t.hub, 5, 2_000, 51);
    t.build(5, 5, 0);
    try testing.expect(t.next(2_001) == null);
    // The second phase keeps the first's deadline.
    try testing.expectEqual(Outcome{ .lagging = 1 }, t.next(2_000 + WAIT_MS).?.outcome);
}

test "access waits: losing the lead takes back only what hasn't applied" {
    var t = try Rig.init();
    defer t.deinit();
    try t.propose(5, 1, 50);
    try t.propose(6, 1, 60);
    t.w.applied(5, 1, false, false, 0);
    try testing.expectEqual(@as(?u32, 60), t.w.takeProposed(t.hub));
    try testing.expectEqual(@as(?u32, null), t.w.takeProposed(t.hub));
    try testing.expectEqual(@as(u32, 1), t.hub.install_waiters.load(.seq_cst));
}
