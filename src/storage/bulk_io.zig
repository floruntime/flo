//! The node's bulk I/O thread: reads of sealed log segments that would
//! otherwise stall a shard's thread, such as a leader replicating to a peer
//! that has fallen below its ring. A shard hands it a read it has resolved to
//! one sealed segment, and is woken when the result is in.
//!
//! The thread never touches a shard's durable log: it opens the segment file
//! itself, for that read alone. A truncation may rewrite or delete the file
//! during the read; the rename leaves the open file reading the old contents,
//! and the shard drops a result whose truncation generation has moved, so a
//! read is never torn, only stale.
//!
//! Two lanes: catch-up (a leader's reads for its peers) and stream (payloads
//! a stream reader waits on). With both waiting they take turns, so neither
//! is starved, and a burst of stream reads never holds a peer's catch-up
//! behind it.
//!
//! Work nobody waits on, such as a snapshot's writes, has a thread of its
//! own (`BulkTasks`): a read someone waits on is never behind a write and
//! its fsync.

const std = @import("std");
const stdx = @import("stdx");
const entry_mod = @import("ual/entry.zig");
const PositionedSegment = @import("ual/reader.zig").PositionedSegment;
const durable_log = @import("durable_log.zig");
const CatchUpResult = @import("../raft/log.zig").CatchUpResult;

const log = std.log.scoped(.bulk_io);

pub const MAX_PATH = 512;

pub const Lane = enum { foreground, stream };

/// Tells the asker its read is done. Called on the bulk thread.
pub const Notify = struct {
    ctx: *anyopaque,
    done: *const fn (ctx: *anyopaque) void,
};

/// One read of a sealed segment, owned by the shard that asks. While it is
/// `queued` the bulk thread owns its result fields and nothing else touches
/// them; `done` hands them back.
pub const SealedRead = struct {
    state: std.atomic.Value(State) = .init(.idle),
    path: [MAX_PATH]u8 = undefined,
    path_len: usize = 0,
    start: u64 = 0,
    /// The durable log's truncation count when the read was asked for.
    generation: u64 = 0,
    entries: []entry_mod.Entry = &.{},
    arena: []u8 = &.{},
    result: CatchUpResult = .{},
    notify: ?Notify = null,

    pub const State = enum(u8) { idle, queued, done };

    pub fn pathSlice(self: *const SealedRead) []const u8 {
        return self.path[0..self.path_len];
    }
};

/// Work for the task thread: `run` is called there, and the thread owns the
/// task while it is `queued`. Its owner embeds it in what `run` works on.
pub const Task = struct {
    state: std.atomic.Value(SealedRead.State) = .init(.idle),
    run: *const fn (*Task) void,
    notify: ?Notify = null,
};

/// The most items waiting in one lane, or for the task thread, across the
/// node's shards. Past it a shard reads in place, or keeps its task and
/// offers it again.
pub const QUEUE_CAPACITY = 256;

fn Queue(comptime Item: type) type {
    return struct {
        items: [QUEUE_CAPACITY]Item = undefined,
        head: usize = 0,
        len: usize = 0,

        fn push(self: *@This(), r: Item) bool {
            if (self.len == QUEUE_CAPACITY) return false;
            self.items[(self.head + self.len) % QUEUE_CAPACITY] = r;
            self.len += 1;
            return true;
        }

        fn pop(self: *@This()) ?Item {
            if (self.len == 0) return null;
            const r = self.items[self.head];
            self.head = (self.head + 1) % QUEUE_CAPACITY;
            self.len -= 1;
            return r;
        }
    };
}

/// The node's task thread: one task at a time, in the order queued. A task
/// may write and fsync for seconds on a slow disk; nothing waits on one.
pub const BulkTasks = struct {
    mutex: stdx.Mutex = .{},
    queue: Queue(*Task) = .{},
    running: std.atomic.Value(bool) = .init(false),
    thread: ?std.Thread = null,
    wake_rd: std.posix.fd_t = -1,
    wake_wr: std.posix.fd_t = -1,

    pub fn init() !BulkTasks {
        const fds = try stdx.io.pipe();
        return .{ .wake_rd = fds[0], .wake_wr = fds[1] };
    }

    pub fn start(self: *BulkTasks) !void {
        self.running.store(true, .release);
        self.thread = try std.Thread.spawn(.{}, loop, .{self});
    }

    /// Finish the task in hand and stop. Those still queued are given back
    /// idle, not run: their owners have stopped. The task in hand may be a
    /// write and its fsync, so on a slow disk a shutdown waits that long.
    pub fn stop(self: *BulkTasks) void {
        if (self.running.swap(false, .acq_rel)) {
            self.wake();
            if (self.thread) |t| t.join();
            self.thread = null;
        }
        self.mutex.lock();
        defer self.mutex.unlock();
        while (self.queue.pop()) |t| t.state.store(.idle, .release);
    }

    pub fn deinit(self: *BulkTasks) void {
        self.stop();
        if (self.wake_rd >= 0) _ = std.c.close(self.wake_rd);
        if (self.wake_wr >= 0) _ = std.c.close(self.wake_wr);
    }

    /// Queue `t`, already `queued`. False when the queue is full.
    pub fn submit(self: *BulkTasks, t: *Task) bool {
        {
            self.mutex.lock();
            defer self.mutex.unlock();
            if (!self.queue.push(t)) return false;
        }
        self.wake();
        return true;
    }

    fn wake(self: *BulkTasks) void {
        const b = [1]u8{1};
        _ = std.c.write(self.wake_wr, &b, 1);
    }

    fn next(self: *BulkTasks) ?*Task {
        self.mutex.lock();
        defer self.mutex.unlock();
        return self.queue.pop();
    }

    /// Runs the next queued task on the caller's thread: false when there
    /// is none. The thread's own step, and a test's with no thread started.
    pub fn runOne(self: *BulkTasks) bool {
        const t = self.next() orelse return false;
        t.run(t);
        // Once `done`, its owner may free it.
        const notify = t.notify;
        t.state.store(.done, .release);
        if (notify) |n| n.done(n.ctx);
        return true;
    }

    fn loop(self: *BulkTasks) void {
        while (self.running.load(.acquire)) {
            if (self.runOne()) continue;
            var fds = [1]std.posix.pollfd{.{ .fd = self.wake_rd, .events = std.posix.POLL.IN, .revents = 0 }};
            _ = std.posix.poll(&fds, -1) catch {};
            var drain: [64]u8 = undefined;
            _ = std.c.read(self.wake_rd, &drain, drain.len);
        }
    }
};

pub const BulkIo = struct {
    allocator: std.mem.Allocator,
    mutex: stdx.Mutex = .{},
    lanes: [2]Queue(*SealedRead) = .{ .{}, .{} },
    /// The lane that goes first when both have work; flips after each read.
    turn: Lane = .foreground,
    running: std.atomic.Value(bool) = .init(false),
    thread: ?std.Thread = null,
    wake_rd: std.posix.fd_t = -1,
    wake_wr: std.posix.fd_t = -1,
    /// Where the thread's reads land before their entries are copied out;
    /// allocated on its first read.
    scratch: []u8 = &.{},

    const SCRATCH_SIZE = 64 * 1024;

    pub fn init(allocator: std.mem.Allocator) !BulkIo {
        const fds = try stdx.io.pipe();
        return .{ .allocator = allocator, .wake_rd = fds[0], .wake_wr = fds[1] };
    }

    pub fn start(self: *BulkIo) !void {
        self.running.store(true, .release);
        self.thread = try std.Thread.spawn(.{}, loop, .{self});
    }

    /// Finish the item in hand and stop. Those still queued are given back
    /// idle, not run: their askers have stopped.
    pub fn stop(self: *BulkIo) void {
        if (self.running.swap(false, .acq_rel)) {
            self.wake();
            if (self.thread) |t| t.join();
            self.thread = null;
        }
        self.mutex.lock();
        defer self.mutex.unlock();
        for (&self.lanes) |*q| while (q.pop()) |r| r.state.store(.idle, .release);
    }

    pub fn deinit(self: *BulkIo) void {
        self.stop();
        self.allocator.free(self.scratch);
        if (self.wake_rd >= 0) _ = std.c.close(self.wake_rd);
        if (self.wake_wr >= 0) _ = std.c.close(self.wake_wr);
    }

    /// Queue `r`, already filled in and `queued`. False when the lane is
    /// full; the caller then reads in place.
    pub fn submit(self: *BulkIo, r: *SealedRead, lane: Lane) bool {
        {
            self.mutex.lock();
            defer self.mutex.unlock();
            if (!self.lanes[@backingInt(lane)].push(r)) return false;
        }
        self.wake();
        return true;
    }

    fn wake(self: *BulkIo) void {
        const b = [1]u8{1};
        _ = std.c.write(self.wake_wr, &b, 1);
    }

    /// The next item: the turn's lane first, then the others in order.
    fn next(self: *BulkIo) ?*SealedRead {
        self.mutex.lock();
        defer self.mutex.unlock();
        const lanes = self.lanes.len;
        const first: usize = @backingInt(self.turn);
        for (0..lanes) |k| {
            const at = (first + k) % lanes;
            const r = self.lanes[at].pop() orelse continue;
            self.turn = @fromBackingInt(@as(u1, @intCast((at + 1) % lanes)));
            return r;
        }
        return null;
    }

    fn loop(self: *BulkIo) void {
        while (self.running.load(.acquire)) {
            if (self.next()) |r| {
                self.perform(r);
                continue;
            }
            var fds = [1]std.posix.pollfd{.{ .fd = self.wake_rd, .events = std.posix.POLL.IN, .revents = 0 }};
            _ = std.posix.poll(&fds, -1) catch {};
            var drain: [64]u8 = undefined;
            _ = std.c.read(self.wake_rd, &drain, drain.len);
        }
    }

    fn perform(self: *BulkIo, r: *SealedRead) void {
        r.result = self.read(r);
        // Once `done`, the shard may reuse the read: nothing of it is read
        // after the store.
        const notify = r.notify;
        r.state.store(.done, .release);
        if (notify) |n| n.done(n.ctx);
    }

    /// The read itself: contiguous entries from `r.start` within its one
    /// segment. A failure to open or read it is classified as the shard's own
    /// read would classify it.
    fn read(self: *BulkIo, r: *SealedRead) CatchUpResult {
        const got = self.readSealed(r) catch |err| {
            return switch (durable_log.DurableLog.readBlockClass(err)) {
                .resource => .{ .blocked = true },
                .disk => .{ .blocked = true, .disk_failing = true, .permission = durable_log.DurableLog.isPermission(err) },
                // Gone, as a truncation deletes a file wholly above its cut:
                // the shard's generation check drops it before reading this.
                .fault => .{},
            };
        };
        return .{ .count = got.count };
    }

    /// Opens the segment for this read alone and closes it after: a file
    /// kept open past the read would hold a segment's disk space after
    /// compaction deletes it. An open reads only the header, footer and
    /// sparse index (or a small file whole), so it's cheap to repeat.
    fn readSealed(self: *BulkIo, r: *SealedRead) !PositionedSegment.Read {
        var opened = try PositionedSegment.open(self.allocator, r.pathSlice());
        defer opened.close(self.allocator);
        if (self.scratch.len == 0) self.scratch = try self.allocator.alloc(u8, SCRATCH_SIZE);
        return opened.read(r.start, r.entries, r.arena, self.scratch);
    }
};

// ═══════════════════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════════════════

const testing = std.testing;

test "bulk io: with both lanes waiting they take turns, and either runs alone" {
    var b = try BulkIo.init(testing.allocator);
    defer b.deinit();
    var reads: [4]SealedRead = .{ .{}, .{}, .{}, .{} };
    // Not started: nothing is taken but by `next`.
    try testing.expect(b.submit(&reads[0], .foreground));
    try testing.expect(b.submit(&reads[1], .foreground));
    try testing.expect(b.submit(&reads[2], .stream));
    try testing.expect(b.submit(&reads[3], .stream));
    try testing.expectEqual(&reads[0], b.next().?);
    try testing.expectEqual(&reads[2], b.next().?);
    try testing.expectEqual(&reads[1], b.next().?);
    try testing.expectEqual(&reads[3], b.next().?);
    try testing.expect(b.next() == null);
    try testing.expect(b.submit(&reads[0], .stream));
    try testing.expectEqual(&reads[0], b.next().?);
}

test "bulk io: tasks run on their own thread in the order queued, each owner told once its task is done; one still queued at a stop is handed back idle, not run" {
    const Job = struct {
        task: Task = .{ .run = run },
        order: *std.atomic.Value(u32),
        ran_at: u32 = 0,
        told: std.atomic.Value(bool) = .init(false),

        fn run(t: *Task) void {
            const self: *@This() = @fieldParentPtr("task", t);
            self.ran_at = self.order.fetchAdd(1, .monotonic) + 1;
        }
        fn done(ctx: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            // The state is already `done` when the owner hears.
            self.told.store(self.task.state.load(.acquire) == .done, .release);
        }
    };
    var b = try BulkTasks.init();
    defer b.deinit();
    var order: std.atomic.Value(u32) = .init(0);
    var jobs: [3]Job = .{ .{ .order = &order }, .{ .order = &order }, .{ .order = &order } };
    for (&jobs) |*j| {
        j.task.notify = .{ .ctx = j, .done = Job.done };
        j.task.state.store(.queued, .release);
        try testing.expect(b.submit(&j.task));
    }
    try b.start();
    var spins: u32 = 0;
    while (!jobs[2].told.load(.acquire) and spins < 5000) : (spins += 1) stdx.time.sleep(std.time.ns_per_ms);
    for (&jobs, 1..) |*j, n| {
        try testing.expect(j.told.load(.acquire));
        try testing.expectEqual(@as(u32, @intCast(n)), j.ran_at);
    }

    // Stopped with one queued: handed back idle, not run.
    b.stop();
    var late: Job = .{ .order = &order };
    late.task.state.store(.queued, .release);
    try testing.expect(b.submit(&late.task));
    b.stop();
    try testing.expectEqual(SealedRead.State.idle, late.task.state.load(.acquire));
    try testing.expectEqual(@as(u32, 0), late.ran_at);
}
