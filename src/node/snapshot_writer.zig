//! One shard's snapshot writer: from a bar the shard stopped applying at,
//! to a root on disk that names the state there.
//!
//! The shard holds apply while the store is encoded, a few milliseconds a
//! tick, into pieces the bulk I/O thread writes. The window has a deadline:
//! past it the snapshot is abandoned and apply goes on, so a slow disk
//! costs a snapshot, never more than the window. A store too large to make
//! the deadline, or too large for the node's memory, isn't started.
//!
//! Once every piece is on disk and the shard's own log is durable through
//! the bar, the root is written. Nothing waits on that: apply resumed when
//! the encode ended.
//!
//! Everything here runs on the shard's thread but a job's `run`, which the
//! bulk thread calls and which touches only its own job.

const std = @import("std");
const stdx = @import("stdx");
const snapshot = @import("../storage/snapshot.zig");
const files = @import("../storage/snapshot_files.zig");
const bulk_io = @import("../storage/bulk_io.zig");
const checksum_mod = @import("../util/checksum.zig");
const store_mod = @import("../contract/store.zig");
const LogBytes = @import("../storage/log_bytes.zig").LogBytes;
const Allocator = std.mem.Allocator;
const Store = store_mod.Store;

const log = stdx.log;

/// The most a tick's encode appends between looks at the clock.
pub const SLICE_BYTES: usize = 256 << 10;
/// A piece's size: one file, one write and fsync.
pub const PIECE_BYTES: usize = 8 << 20;
/// Pieces encoded and not yet on disk, the one being filled included. At
/// it the encode waits for the disk. A writer fills `MAX_IN_FLIGHT /
/// PIECE_BYTES` buffers that it allocates once a snapshot and uses again
/// for each piece, so a snapshot holds this much beyond the store,
/// whatever the store's size, and frees it when its last write is back.
pub const MAX_IN_FLIGHT: u64 = 64 << 20;
/// How long a tick encodes for.
pub const ENCODE_NS: u64 = 5 * std.time.ns_per_ms;
/// How long a lone node may hold apply for a snapshot: writes wait this
/// long at most, and a store that can't be written in it is passed over.
pub const LONE_NODE_WINDOW_MS: u64 = 2_500;
/// Bytes a second a window is taken to manage before this node has run
/// one: the low end of what a cloud volume gave.
pub const FLOOR_RATE: u64 = 256 << 20;
/// After this many bars passed over in a row, the next is tried whatever
/// the estimate says: an estimate that is too low corrects itself.
pub const REPROBE_BARS: u32 = 8;
/// Each snapshot abandoned for time doubles the bars passed over before
/// the next try, up to this many: a try that fails holds writes for the
/// whole window, so a store that stays too large is tried less and less.
pub const REPROBE_BARS_MOST: u32 = 64;
/// Kept free on top of the stores and the pieces' page cache: the piece
/// buffers, the one piece read back for its check, and some over.
pub const MEMORY_MARGIN: u64 = MAX_IN_FLIGHT + PIECE_BYTES + (8 << 20);

/// Why a bar was passed with no snapshot started.
pub const Skip = enum {
    /// The last snapshot's files are still being written.
    busy,
    /// The store can't be written inside the window at this node's rate.
    too_large,
    /// The stores and the pieces' page cache wouldn't fit in memory.
    memory,
    /// The last try was abandoned for time: only every `reprobe_bars`th
    /// bar is tried until a snapshot completes, whatever the estimate says.
    backing_off,
    out_of_memory,
};

/// Why a snapshot that was started has no root.
pub const End = enum {
    /// Its window reached the deadline.
    too_slow,
    /// A write failed.
    failed,
    /// The shard stopped applying, or was elected, while it was open.
    dropped,
    /// The log was cut below it.
    cut,
    /// The next bar came while it waited for its log to be durable.
    superseded,
};

/// What the root records beside the store, read by the shard at the bar.
/// The writer copies what it keeps.
pub const Capture = struct {
    s: u64,
    term: u64,
    entry_crc: u32,
    applied_stamp: u64,
    last_bar: u64,
    bar_bytes: u64,
    bar_counted_through: u64,
    bar_state_bytes: u64,
    config_index: u64 = 0,
    config_term: u64 = 0,
    config: []const u8 = "",
    term_runs: []const snapshot.TermRun,
    log_bytes: *const LogBytes,
    /// Successful flushes of the shard's log so far, when durability comes
    /// from them; null when every commit is already on disk.
    flushes: ?u64,
};

/// The node's memory, for the up-front check.
pub const Limits = struct {
    /// What the node may use: its RAM, or its cgroup's limit.
    memory: u64,
    /// The encoded bytes of every shard's store on the node.
    stores: u64,
};

/// How durable the shard's own log is.
pub const Durable = struct {
    index: u64,
    flushes: ?u64,
};

pub const Stats = struct {
    written: u64 = 0,
    abandoned: u64 = 0,
    failed: u64 = 0,
    dropped: u64 = 0,
    superseded: u64 = 0,
    skipped_busy: u64 = 0,
    skipped_too_large: u64 = 0,
    skipped_memory: u64 = 0,
    skipped_backing_off: u64 = 0,
    /// Bars among the entries logged while the last snapshot held apply.
    skipped_backlog: u64 = 0,
    /// Bars sooner after the last snapshot's hold than that hold was long.
    skipped_cooling: u64 = 0,
    /// Bars that already had a snapshot with a root: after a restart, the
    /// bars the log's tail reaches again.
    already_written: u64 = 0,
    /// Snapshots with a root above the last one written here, as that
    /// write found them: left as they are.
    above: u64 = 0,
};

/// The last bar passed for size: what an operator needs to act on it.
/// Numbers only; the namespace is its id.
pub const LastSkip = struct {
    bar: u64 = 0,
    reason: Skip = .busy,
    store_bytes: u64 = 0,
    /// The largest store a window here is taken to manage.
    ceiling_bytes: u64 = 0,
    /// The namespace with the most log bytes on the shard.
    top_ns: u32 = 0,
    top_ns_bytes: u64 = 0,
};

const Job = struct {
    task: bulk_io.Task = .{ .run = run },
    allocator: Allocator,
    dir: []const u8,
    shard_id: u16,
    /// The snapshot it belongs to, by the writer's count; 0 for none.
    snap: u64,
    kind: Kind,
    sent: bool = false,
    /// Set by the shard when its snapshot ended: not yet started, it does
    /// nothing.
    cancel: std.atomic.Value(bool) = .init(false),
    err: ?files.Error = null,
    crc: u32 = 0,
    /// A root's: the snapshots it found above its own.
    above: u32 = 0,

    const Kind = union(enum) {
        begin: u64,
        /// `buf` is one of the writer's buffers; the piece is its first
        /// `len` bytes.
        piece: struct { s: u64, number: u32, buf: []u8, len: usize },
        /// A piece read back before the root; `check` is the root job's.
        check: struct { check: *files.Check, number: u32 },
        /// Queued after its pieces' checks; frees `check`.
        root: struct { bytes: []u8, check: *files.Check },
        drop: struct { from: u64, through: u64 },
        /// The directory of a snapshot that got no root, if it has none.
        drop_own: u64,
        /// Deletes what a killed snapshot left, when no snapshot begins.
        sweep,
    };

    fn run(t: *bulk_io.Task) void {
        const job: *Job = @fieldParentPtr("task", t);
        if (job.cancel.load(.acquire)) return;
        const done: files.Error!void = switch (job.kind) {
            .begin => |s| files.begin(job.allocator, job.dir, s),
            .piece => |p| write: {
                job.crc = checksum_mod.checksum(p.buf[0..p.len]);
                break :write files.writePiece(job.dir, job.shard_id, p.s, p.number, p.buf[0..p.len]);
            },
            .check => |k| files.checkPiece(job.allocator, job.dir, k.check, k.number),
            .root => |r| put: {
                const put = files.putRoot(job.allocator, job.dir, r.check, r.bytes, .never);
                job.above = r.check.above;
                break :put put;
            },
            .drop => |d| files.drop(job.allocator, job.dir, d.from, d.through),
            .drop_own => |s| files.dropUnrooted(job.dir, s),
            .sweep => files.sweep(job.allocator, job.dir),
        };
        done catch |err| {
            job.err = err;
        };
    }

    /// A piece's buffer is the writer's: it takes it back first.
    fn free(job: *Job) void {
        switch (job.kind) {
            .piece => {},
            .root => |r| {
                r.check.destroy(job.allocator);
                job.allocator.free(r.bytes);
            },
            .begin, .check, .drop, .drop_own, .sweep => {},
        }
        job.allocator.destroy(job);
    }
};

const Snap = struct {
    id: u64,
    s: u64,
    term: u64,
    entry_crc: u32,
    applied_stamp: u64,
    last_bar: u64,
    bar_bytes: u64,
    bar_counted_through: u64,
    bar_state_bytes: u64,
    config_index: u64,
    config_term: u64,
    config: []u8,
    term_runs: []snapshot.TermRun,
    log_total: u64,
    log_bytes: []snapshot.NsBytes,
    flushes_at_open: ?u64,
    enc: snapshot.Encoder,
    /// The piece being filled.
    piece: std.ArrayListUnmanaged(u8) = .empty,
    pieces: std.ArrayListUnmanaged(snapshot.PieceRef) = .empty,
    /// Bytes of pieces queued and not yet on disk.
    in_flight: u64 = 0,
    /// Jobs queued and not yet back, its begin included.
    outstanding: u32 = 0,
    /// The store is through and the window closed.
    encoded: bool = false,
    opened_ms: u64,
    deadline_ms: u64,
    failed: ?files.Error = null,
    flush_asked: bool = false,
    root_queued: bool = false,

    /// Its piece's buffer has gone back to the writer.
    fn deinit(self: *Snap, a: Allocator) void {
        std.debug.assert(self.piece.capacity == 0);
        self.enc.deinit();
        self.pieces.deinit(a);
        a.free(self.config);
        a.free(self.term_runs);
        a.free(self.log_bytes);
        a.destroy(self);
    }
};

pub const Writer = struct {
    allocator: Allocator,
    shard_id: u16,
    node_id: u32,
    /// The data directory format the store's records are written under.
    format: u32,
    /// The shard's directory.
    dir: []u8,
    /// Where jobs run; without one, in place as they are queued.
    bulk: ?*bulk_io.BulkTasks = null,
    notify: ?bulk_io.Notify = null,

    window_ms: u64 = LONE_NODE_WINDOW_MS,
    encode_ns: u64 = ENCODE_NS,
    piece_bytes: usize = PIECE_BYTES,
    max_in_flight: u64 = MAX_IN_FLIGHT,
    clock_ns: *const fn () u64 = stdx.time.monotonicNs,

    cur: ?*Snap = null,
    jobs: std.ArrayListUnmanaged(*Job) = .empty,
    next_id: u64 = 1,

    /// Bytes a second the last window managed, abandoned ones too; 0
    /// before the first.
    rate: u64 = 0,
    skipped_in_a_row: u32 = 0,
    /// Bars passed over before one is tried anyway.
    reprobe_bars: u32 = REPROBE_BARS,
    /// The last try was abandoned for time and none has completed since.
    /// The rate it measured usually keeps the store over the ceiling, but
    /// a window that encoded next to nothing measures none, and a store
    /// can shrink: without this either is tried again at the very next
    /// bar, the whole window of held writes each time.
    after_abandon: bool = false,
    /// What a killed snapshot left has been deleted, or a snapshot's begin
    /// has done it.
    swept: bool = false,
    /// Piece buffers not in use, and how many are: being filled or in a
    /// write. Together never more than `buffers()`.
    pool: std.ArrayListUnmanaged([]u8) = .empty,
    pool_out: u32 = 0,
    stats: Stats = .{},
    last_skip: LastSkip = .{},
    last_root: u64 = 0,
    last_root_ms: u64 = 0,
    bars_since_root: u64 = 0,
    /// The highest bar this process started a snapshot at: a cut below it
    /// has snapshots to delete.
    high: u64 = 0,
    /// Deletions that could not be queued: every snapshot from this index
    /// up, and one snapshot by its bar.
    owed_cut: ?u64 = null,
    owed_one: ?u64 = null,
    /// Tries at an owed deletion that found no memory. The first is logged,
    /// and the count when one goes through: a try is made every tick.
    owed_misses: u32 = 0,

    pub fn init(allocator: Allocator, shard_id: u16, node_id: u32, format: u32, shard_dir: []const u8) Allocator.Error!Writer {
        return .{ .allocator = allocator, .shard_id = shard_id, .node_id = node_id, .format = format, .dir = try allocator.dupe(u8, shard_dir) };
    }

    /// The bulk thread has stopped: nothing else touches a job.
    pub fn deinit(self: *Writer) void {
        if (self.cur) |snap| self.close(snap);
        for (self.jobs.items) |job| {
            if (job.kind == .piece) self.giveBuffer(job.kind.piece.buf);
            job.free();
        }
        self.jobs.deinit(self.allocator);
        std.debug.assert(self.pool_out == 0);
        self.freePool();
        self.pool.deinit(self.allocator);
        self.allocator.free(self.dir);
    }

    /// The largest store a window is taken to manage at this node's rate.
    pub fn ceilingBytes(self: *const Writer) u64 {
        const rate = if (self.rate == 0) FLOOR_RATE else self.rate;
        return rate / 1000 *| self.window_ms;
    }

    /// At a bar the shard just applied: start its snapshot, or say why
    /// not. Null means apply is to hold.
    pub fn begin(self: *Writer, now_ms: u64, store: *Store, cap: Capture, limits: Limits) ?Skip {
        self.bars_since_root += 1;
        if (self.cur) |snap| {
            // One only waiting for its log is replaced by this newer one.
            if (!(snap.encoded and snap.outstanding == 0 and !snap.root_queued)) return self.skipped(.busy, cap.s, 0, cap.log_bytes);
            self.end(.superseded, now_ms);
        }
        for (self.jobs.items) |job| switch (job.kind) {
            .piece, .check, .root => return self.skipped(.busy, cap.s, 0, cap.log_bytes),
            .begin, .drop, .drop_own, .sweep => {},
        };
        // A deletion still owed would run after this snapshot's begin, and
        // take its directory with it.
        if (self.owed_cut != null or self.owed_one != null) return self.skipped(.busy, cap.s, 0, cap.log_bytes);

        const size = store.encodedBytes();
        // Every `reprobe_bars`th skipped bar tries a store past the
        // ceiling anyway: the rate behind the ceiling may be stale. So
        // does any bar before this process has measured a rate: the
        // floor is a guess, and a store over it would wait seven bars for
        // a first try it may well manage. Never one memory can't hold:
        // trying that costs the node, not a window.
        const due = self.skipped_in_a_row + 1 >= self.reprobe_bars;
        const probe = due or (self.rate == 0 and !self.after_abandon);
        if (!probe) {
            if (self.after_abandon) return self.skipped(.backing_off, cap.s, size, cap.log_bytes);
            if (size > self.ceilingBytes()) return self.skipped(.too_large, cap.s, size, cap.log_bytes);
        }
        if (limits.stores +| size +| MEMORY_MARGIN > limits.memory / 10 * 8) {
            if (due) self.skipped_in_a_row = 0;
            return self.skipped(.memory, cap.s, size, cap.log_bytes);
        }
        self.skipped_in_a_row = 0;

        const snap = self.open(now_ms, store, cap) catch return .out_of_memory;
        self.queue(snap.id, .{ .begin = cap.s }) catch {
            self.close(snap);
            return .out_of_memory;
        };
        snap.outstanding += 1;
        self.cur = snap;
        self.high = @max(self.high, cap.s);
        // Its begin deletes every directory left without a root.
        self.swept = true;
        self.pump();
        return null;
    }

    /// A bar among the entries logged while the last snapshot held apply:
    /// the shard passes it without asking for a snapshot.
    pub fn passBacklog(self: *Writer) void {
        self.bars_since_root += 1;
        self.stats.skipped_backlog += 1;
    }

    /// A bar sooner after the last snapshot stopped holding apply than it
    /// held it for: the shard passes it without asking for a snapshot.
    pub fn passCooling(self: *Writer) void {
        self.bars_since_root += 1;
        self.stats.skipped_cooling += 1;
    }

    fn skipped(self: *Writer, why: Skip, bar: u64, size: u64, log_bytes: *const LogBytes) Skip {
        switch (why) {
            .busy => self.stats.skipped_busy += 1,
            .too_large => self.stats.skipped_too_large += 1,
            .memory => self.stats.skipped_memory += 1,
            .backing_off => self.stats.skipped_backing_off += 1,
            .out_of_memory => {},
        }
        if (why == .busy) return why;
        self.skipped_in_a_row += 1;
        // No snapshot begins here to delete what a killed one left, and
        // none may for many bars: once, for this process.
        if (!self.swept) {
            if (self.queue(0, .sweep)) |_| {
                self.swept = true;
                self.pump();
            } else |_| {}
        }
        // `last_skip` is the last bar passed for the store's size.
        if (why != .too_large and why != .memory) return why;
        var top: @import("../storage/log_bytes.zig").Top(1) = undefined;
        log_bytes.top(1, &top);
        self.last_skip = .{
            .bar = bar,
            .reason = why,
            .store_bytes = size,
            .ceiling_bytes = self.ceilingBytes(),
            .top_ns = if (top.len > 0) top.rows[0].ns else 0,
            .top_ns_bytes = if (top.len > 0) top.rows[0].bytes else 0,
        };
        return why;
    }

    fn open(self: *Writer, now_ms: u64, store: *Store, cap: Capture) Allocator.Error!*Snap {
        const a = self.allocator;
        const config = try a.dupe(u8, cap.config);
        errdefer a.free(config);
        const runs = try a.dupe(snapshot.TermRun, cap.term_runs);
        errdefer a.free(runs);
        var named: usize = 0;
        for (cap.log_bytes.by_ns) |n| named += @intFromBool(n != 0);
        const by_ns = try a.alloc(snapshot.NsBytes, named);
        errdefer a.free(by_ns);
        var at: usize = 0;
        for (cap.log_bytes.by_ns, 0..) |n, ns| {
            if (n == 0) continue;
            by_ns[at] = .{ .ns = @intCast(ns), .bytes = n };
            at += 1;
        }
        const snap = try a.create(Snap);
        snap.* = .{
            .id = self.next_id,
            .s = cap.s,
            .term = cap.term,
            .entry_crc = cap.entry_crc,
            .applied_stamp = cap.applied_stamp,
            .last_bar = cap.last_bar,
            .bar_bytes = cap.bar_bytes,
            .bar_counted_through = cap.bar_counted_through,
            .bar_state_bytes = cap.bar_state_bytes,
            .config_index = cap.config_index,
            .config_term = cap.config_term,
            .config = config,
            .term_runs = runs,
            .log_total = cap.log_bytes.total,
            .log_bytes = by_ns,
            .flushes_at_open = cap.flushes,
            .enc = snapshot.Encoder.init(a, store),
            .opened_ms = now_ms,
            .deadline_ms = now_ms + self.window_ms,
        };
        self.next_id += 1;
        return snap;
    }

    pub const Step = enum {
        /// More to encode: step again without sleeping.
        working,
        /// At the in-flight cap, or behind a write: step again when a job
        /// is back, or at the deadline.
        waiting,
        /// The store is through: apply resumes. The root follows.
        closed,
        /// No snapshot: apply resumes.
        ended,
    };

    /// One tick of an open window.
    pub fn step(self: *Writer, now_ms: u64) Step {
        const snap = self.cur orelse return .ended;
        std.debug.assert(!snap.encoded);
        if (snap.failed != null) {
            self.end(.failed, now_ms);
            return .ended;
        }
        // On the shard's thread, never behind the bulk thread: a write
        // stuck in the disk's queue ends the window on time.
        if (now_ms >= snap.deadline_ms) {
            self.end(.too_slow, now_ms);
            return .ended;
        }
        const t0 = self.clock_ns();
        while (true) {
            if (!self.roomToEncode(snap)) return .waiting;
            if (snap.piece.capacity == 0) {
                const buf = self.takeBuffer() catch {
                    snap.failed = error.OutOfMemory;
                    self.end(.failed, now_ms);
                    return .ended;
                };
                snap.piece = .initBuffer(buf);
            }
            const got = snap.enc.next(&snap.piece, self.piece_bytes, SLICE_BYTES) catch {
                snap.failed = error.OutOfMemory;
                self.end(.failed, now_ms);
                return .ended;
            };
            if (got != .more and snap.piece.items.len > 0) self.queuePiece(snap) catch {
                snap.failed = error.OutOfMemory;
                self.end(.failed, now_ms);
                return .ended;
            };
            if (got == .done) {
                snap.encoded = true;
                self.measure(snap, now_ms);
                self.pump();
                return .closed;
            }
            if (self.clock_ns() -| t0 >= self.encode_ns) break;
        }
        self.pump();
        return .working;
    }

    fn roomToEncode(self: *const Writer, snap: *const Snap) bool {
        if (snap.in_flight + snap.piece.items.len >= self.max_in_flight) return false;
        return snap.piece.capacity > 0 or self.pool.items.len > 0 or self.pool_out < self.buffers();
    }

    /// How many piece buffers a snapshot may hold at once.
    fn buffers(self: *const Writer) u32 {
        return @intCast(@max(1, self.max_in_flight / self.piece_bytes));
    }

    /// A buffer for the next piece; the caller checked there is one.
    fn takeBuffer(self: *Writer) Allocator.Error![]u8 {
        try self.pool.ensureTotalCapacity(self.allocator, self.buffers());
        const buf = self.pool.pop() orelse try self.allocator.alloc(u8, self.piece_bytes);
        self.pool_out += 1;
        return buf;
    }

    /// A buffer whose piece is on disk, or never will be. Kept for the
    /// snapshot's next piece; with no snapshot in hand it is freed.
    fn giveBuffer(self: *Writer, buf: []u8) void {
        self.pool_out -= 1;
        if (self.cur == null or self.pool.items.len == self.pool.capacity) return self.allocator.free(buf);
        self.pool.appendAssumeCapacity(buf);
    }

    fn freePool(self: *Writer) void {
        for (self.pool.items) |buf| self.allocator.free(buf);
        self.pool.clearRetainingCapacity();
    }

    /// The snapshot in hand is over: its buffer goes back, and it is freed.
    fn close(self: *Writer, snap: *Snap) void {
        if (snap.piece.capacity > 0) {
            const buf = snap.piece.allocatedSlice();
            snap.piece = .empty;
            self.cur = null;
            self.giveBuffer(buf);
        }
        self.cur = null;
        self.freePool();
        snap.deinit(self.allocator);
    }

    /// Whether the open window's next step has something to encode now.
    pub fn encoding(self: *const Writer) bool {
        const snap = self.cur orelse return false;
        return !snap.encoded and snap.failed == null and self.roomToEncode(snap);
    }

    /// When the open window ends whatever happens; null with none open.
    pub fn deadlineMs(self: *const Writer) ?u64 {
        const snap = self.cur orelse return null;
        return if (snap.encoded) null else snap.deadline_ms;
    }

    /// This window's rate, for the next bar's estimate.
    fn measure(self: *Writer, snap: *const Snap, now_ms: u64) void {
        const ms = @max(now_ms -| snap.opened_ms, 1);
        // Too little to say anything of the rate: an empty store's window
        // must not teach the node it is slow.
        if (snap.enc.bytes < SLICE_BYTES) return;
        self.rate = @max(snap.enc.bytes *| 1000 / ms, 1);
    }

    fn queuePiece(self: *Writer, snap: *Snap) Allocator.Error!void {
        try snap.pieces.ensureUnusedCapacity(self.allocator, 1);
        try self.jobs.ensureUnusedCapacity(self.allocator, 1);
        const number: u32 = @intCast(snap.pieces.items.len);
        const len = snap.piece.items.len;
        try self.queue(snap.id, .{ .piece = .{ .s = snap.s, .number = number, .buf = snap.piece.allocatedSlice(), .len = len } });
        // The job has the buffer now.
        snap.piece = .empty;
        // Its checksum comes back with the job.
        snap.pieces.appendAssumeCapacity(.{ .len = len, .crc = 0 });
        snap.in_flight += len;
        snap.outstanding += 1;
    }

    fn queue(self: *Writer, snap: u64, kind: Job.Kind) Allocator.Error!void {
        try self.jobs.ensureUnusedCapacity(self.allocator, 1);
        const job = try self.allocator.create(Job);
        job.* = .{ .allocator = self.allocator, .dir = self.dir, .shard_id = self.shard_id, .snap = snap, .kind = kind };
        job.task.notify = self.notify;
        self.jobs.appendAssumeCapacity(job);
    }

    /// Hands queued jobs to the bulk thread, in order; a full lane keeps
    /// the rest for the next call.
    fn pump(self: *Writer) void {
        for (self.jobs.items) |job| {
            if (job.sent) continue;
            const bulk = self.bulk orelse {
                job.sent = true;
                Job.run(&job.task);
                job.task.state.store(.done, .release);
                continue;
            };
            job.task.state.store(.queued, .release);
            if (!bulk.submit(&job.task)) {
                job.task.state.store(.idle, .release);
                return;
            }
            job.sent = true;
        }
    }

    /// Whether any job is out or waiting to go: the shard takes them back
    /// each tick while so.
    pub fn busy(self: *const Writer) bool {
        return self.jobs.items.len > 0 or self.owed_cut != null or self.owed_one != null;
    }

    /// Takes back the jobs that are done.
    pub fn reap(self: *Writer, now_ms: u64) void {
        var kept: usize = 0;
        for (self.jobs.items) |job| {
            if (!job.sent or job.task.state.load(.acquire) != .done) {
                self.jobs.items[kept] = job;
                kept += 1;
                continue;
            }
            self.back(job, now_ms);
            if (job.kind == .piece) self.giveBuffer(job.kind.piece.buf);
            job.free();
        }
        self.jobs.items.len = kept;
        self.retryOwed();
        self.pump();
    }

    fn back(self: *Writer, job: *Job, now_ms: u64) void {
        const snap = self.cur orelse return self.stray(job);
        if (job.snap != snap.id) return self.stray(job);
        snap.outstanding -= 1;
        if (job.err) |err| {
            if (snap.failed == null) {
                snap.failed = err;
                if (err == error.AlreadyRooted) {
                    // After a restart the log's tail reaches the bars it
                    // reached before: the usual case, and nothing wrong.
                    log.info("shard {d}: no snapshot is taken at bar {d}: one with a root is already there, written before this start; it is kept as it is", .{ self.shard_id, snap.s });
                } else {
                    log.err("shard {d}: the snapshot at bar {d} could not be written ({s}): {s}; it is dropped, and the next bar tries again", .{ self.shard_id, snap.s, @tagName(job.kind), @errorName(err) });
                }
            }
            // Its begin didn't delete what a killed snapshot left.
            if (job.kind == .begin and err != error.NotOurs) self.swept = false;
        }
        switch (job.kind) {
            .begin, .check, .drop, .drop_own, .sweep => {},
            .piece => |p| {
                snap.in_flight -= p.len;
                snap.pieces.items[p.number].crc = job.crc;
            },
            .root => {
                if (snap.failed != null) return;
                self.stats.written += 1;
                self.last_root = snap.s;
                self.last_root_ms = now_ms;
                self.bars_since_root = 0;
                log.info("shard {d}: snapshot at bar {d} written: {d} bytes in {d} piece(s)", .{ self.shard_id, snap.s, snap.enc.bytes, snap.pieces.items.len });
                self.reprobe_bars = REPROBE_BARS;
                self.after_abandon = false;
                self.stats.above = job.above;
                self.close(snap);
            },
        }
    }

    /// A job of a snapshot that has ended, or of none.
    fn stray(self: *Writer, job: *Job) void {
        const err = job.err orelse return;
        if (job.kind == .sweep) {
            log.warn("shard {d}: could not delete what a snapshot that never finished left: {s}", .{ self.shard_id, @errorName(err) });
            // What isn't a snapshot's stays until someone removes it: `clear`
            // said so. Anything else, the next bar passed over tries again.
            if (err != error.NotOurs) self.swept = false;
        }
        if (job.kind == .drop) log.warn("shard {d}: could not delete snapshots {d}..{d}: {s}; the next snapshot deletes what is left", .{ self.shard_id, job.kind.drop.from, job.kind.drop.through, @errorName(err) });
        if (job.kind == .drop_own) log.warn("shard {d}: could not delete what the snapshot at {d} left: {s}; the next snapshot deletes it", .{ self.shard_id, job.kind.drop_own, @errorName(err) });
    }

    pub const Want = enum { nothing, flush };

    /// After jobs came back or the log's durability moved: writes the root
    /// when its pieces are on disk and the shard's log is durable through
    /// the bar. `.flush` asks the shard to flush its log now, once, when
    /// the pieces are down first; the periodic flush would do, a second
    /// later.
    pub fn advance(self: *Writer, now_ms: u64, durable: Durable) Want {
        const snap = self.cur orelse return .nothing;
        if (!snap.encoded) return .nothing;
        if (snap.failed != null) {
            self.end(.failed, now_ms);
            return .nothing;
        }
        if (snap.outstanding > 0 or snap.root_queued) return .nothing;
        // A flush since the window opened, not only an index: at boot the
        // flushed index is taken from the log, written or not.
        const flushed = if (snap.flushes_at_open) |at| (durable.flushes orelse at) > at else true;
        if (durable.index < snap.s or !flushed) {
            if (snap.flush_asked) return .nothing;
            snap.flush_asked = true;
            return .flush;
        }
        const bytes = self.rootBytes(snap) catch {
            snap.failed = error.OutOfMemory;
            self.end(.failed, now_ms);
            return .nothing;
        };
        self.queueRoot(snap, bytes) catch {
            snap.failed = error.OutOfMemory;
            self.end(.failed, now_ms);
            return .nothing;
        };
        self.pump();
        return .nothing;
    }

    /// The root's jobs, all or none: each piece read back as a job of its
    /// own, so a stop waits for one piece's read at most, then the root.
    /// Takes `bytes`.
    fn queueRoot(self: *Writer, snap: *Snap, bytes: []u8) Allocator.Error!void {
        const pieces = snap.pieces.items.len;
        const check = files.Check.create(self.allocator, bytes) catch |err| {
            self.allocator.free(bytes);
            // The bytes were encoded here a moment ago: only memory fails.
            return if (err == error.OutOfMemory) error.OutOfMemory else unreachable;
        };
        const first = self.jobs.items.len;
        errdefer {
            for (self.jobs.items[first..]) |job| job.free();
            self.jobs.items.len = first;
        }
        self.jobs.ensureUnusedCapacity(self.allocator, pieces + 1) catch |err| {
            check.destroy(self.allocator);
            self.allocator.free(bytes);
            return err;
        };
        // First, so it holds `check` and `bytes` from here; moved last below.
        self.queue(snap.id, .{ .root = .{ .bytes = bytes, .check = check } }) catch |err| {
            check.destroy(self.allocator);
            self.allocator.free(bytes);
            return err;
        };
        for (0..pieces) |n| try self.queue(snap.id, .{ .check = .{ .check = check, .number = @intCast(n) } });
        const items = self.jobs.items[first..];
        const root = items[0];
        std.mem.copyForwards(*Job, items[0 .. items.len - 1], items[1..]);
        items[items.len - 1] = root;
        snap.root_queued = true;
        snap.outstanding += @intCast(pieces + 1);
    }

    fn rootBytes(self: *Writer, snap: *const Snap) Allocator.Error![]u8 {
        const root: snapshot.Root = .{
            .format = self.format,
            .shard_id = self.shard_id,
            .node_id = self.node_id,
            .s = snap.s,
            .term = snap.term,
            .entry_crc = snap.entry_crc,
            .applied_stamp = snap.applied_stamp,
            .last_bar = snap.last_bar,
            .bar_bytes = snap.bar_bytes,
            .bar_counted_through = snap.bar_counted_through,
            .bar_state_bytes = snap.bar_state_bytes,
            .config_index = snap.config_index,
            .config_term = snap.config_term,
            .config = snap.config,
            .term_runs = snap.term_runs,
            .log_total = snap.log_total,
            .log_bytes = snap.log_bytes,
            .families = snap.enc.sums.items,
            .pieces = snap.pieces.items,
        };
        return snapshot.encodeRoot(self.allocator, &root);
    }

    /// The snapshot in hand gets no root: its jobs not yet started do
    /// nothing, and its directory is deleted behind them. Returns at once;
    /// the bulk thread catches up on its own.
    pub fn end(self: *Writer, why: End, now_ms: u64) void {
        const snap = self.cur orelse return;
        switch (why) {
            .too_slow => {
                self.stats.abandoned += 1;
                self.measure(snap, now_ms);
                self.reprobe_bars = @min(self.reprobe_bars *| 2, REPROBE_BARS_MOST);
                self.after_abandon = true;
                log.warn("shard {d}: abandoned the snapshot at bar {d}: {d} of {d} bytes encoded in the {d} ms a snapshot may hold writes; nothing is reclaimed until one completes", .{ self.shard_id, snap.s, snap.enc.bytes, snap.enc.store.encodedBytes(), self.window_ms });
            },
            .failed => if (snap.failed != null and snap.failed.? == error.AlreadyRooted) {
                self.stats.already_written += 1;
            } else {
                self.stats.failed += 1;
            },
            .dropped, .cut => self.stats.dropped += 1,
            .superseded => self.stats.superseded += 1,
        }
        for (self.jobs.items) |job| {
            if (job.snap == snap.id) job.cancel.store(true, .release);
        }
        const s = snap.s;
        self.close(snap);
        self.dropOwn(s);
        self.pump();
    }

    /// Queues the deletion of the snapshots in `from..=through`. Out of
    /// memory, it is owed and `reap` tries again: a root above a cut must
    /// not stay because one allocation failed.
    fn drop(self: *Writer, from: u64, through: u64) void {
        self.queue(0, .{ .drop = .{ .from = from, .through = through } }) catch {
            if (through == std.math.maxInt(u64)) {
                // Cuts only ever go lower: the lowest covers the rest.
                self.owed_cut = @min(self.owed_cut orelse from, from);
            } else {
                // One snapshot that got no root. A second owed before the
                // first is retried is left to the next snapshot's begin,
                // which deletes every directory without a root.
                self.owed_one = from;
            }
            if (self.owed_misses == 0) log.warn("shard {d}: out of memory deleting snapshots {d}..{d}; it is tried again each tick", .{ self.shard_id, from, through });
            self.owed_misses +|= 1;
        };
    }

    /// Queues the deletion of what the snapshot at `s`, which got no root,
    /// left. Never a directory with a root: this snapshot's begin may not
    /// have run, and the root there is then one written before; or its
    /// own root is on disk though the write reported a failure after it.
    fn dropOwn(self: *Writer, s: u64) void {
        self.queue(0, .{ .drop_own = s }) catch {
            // A second owed before the first is retried is left to the
            // next snapshot's begin, which deletes every directory
            // without a root.
            self.owed_one = s;
            if (self.owed_misses == 0) log.warn("shard {d}: out of memory deleting what the snapshot at {d} left; it is tried again each tick", .{ self.shard_id, s });
            self.owed_misses +|= 1;
        };
    }

    fn retryOwed(self: *Writer) void {
        if (self.owed_cut) |from| {
            self.owed_cut = null;
            self.drop(from, std.math.maxInt(u64));
        }
        if (self.owed_one) |s| {
            self.owed_one = null;
            self.dropOwn(s);
        }
        if (self.owed_misses > 0 and self.owed_cut == null and self.owed_one == null) {
            log.info("shard {d}: the snapshot deletion owed is queued, after {d} tries without memory", .{ self.shard_id, self.owed_misses });
            self.owed_misses = 0;
        }
    }

    /// The shard's applied index fell to `applied`: the log was cut there.
    /// A snapshot above it is of entries the log no longer holds.
    pub fn cut(self: *Writer, applied: u64, now_ms: u64) void {
        if (self.high <= applied) return;
        if (self.cur) |snap| {
            if (snap.s > applied) self.end(.cut, now_ms);
        }
        if (self.last_root > applied) self.last_root = 0;
        self.high = applied;
        self.drop(applied + 1, std.math.maxInt(u64));
        self.pump();
    }
};

// ═══════════════════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════════════════

const testing = std.testing;

const T = struct {
    tmp: testing.TmpDir,
    path: []const u8,
    store: Store,
    log_bytes: LogBytes = .{},
    w: Writer,
    now: u64 = 1000,

    const RUNS = [_]snapshot.TermRun{ .{ .first_index = 1, .term = 1 }, .{ .first_index = 7, .term = 3 } };

    /// A writer over a store of `records` records of `value` bytes, in
    /// three families.
    fn init(t: *T, records: u32, value: usize) !void {
        t.tmp = testing.tmpDir(.{});
        errdefer t.tmp.cleanup();
        t.path = try stdx.fs.dirRealpathAlloc(t.tmp.dir, testing.allocator, ".");
        errdefer testing.allocator.free(t.path);
        t.store = Store.init(testing.allocator);
        errdefer t.store.deinit();
        t.log_bytes = .{};
        t.log_bytes.by_ns[1] = 10;
        t.log_bytes.by_ns[5] = 900;
        t.log_bytes.total = 910;
        t.now = 1000;
        var kb: [16]u8 = undefined;
        var i: u32 = 0;
        while (i < records) : (i += 1) {
            const rec = try t.store.allocRecord(try std.fmt.bufPrint(&kb, "k{d:0>6}", .{i}));
            const v = try testing.allocator.alloc(u8, value);
            @memset(v, @truncate(i));
            t.store.link(@intCast(4 + i % 3), rec, v);
        }
        t.w = try Writer.init(testing.allocator, 3, 7, 87, t.path);
    }

    fn deinit(t: *T) void {
        t.w.deinit();
        t.store.deinit();
        testing.allocator.free(t.path);
        t.tmp.cleanup();
    }

    fn cap(t: *T, s: u64, flushes: ?u64) Capture {
        return .{ .s = s, .term = 3, .entry_crc = 0xfeed, .applied_stamp = 555, .last_bar = s, .bar_bytes = 0, .bar_counted_through = s, .bar_state_bytes = 4096, .config_index = 2, .config_term = 1, .config = "members", .term_runs = &RUNS, .log_bytes = &t.log_bytes, .flushes = flushes };
    }

    const ROOMY: Limits = .{ .memory = 64 << 30, .stores = 0 };

    /// Steps the open window to its end.
    fn encode(t: *T) Writer.Step {
        while (true) {
            t.w.reap(t.now);
            const got = t.w.step(t.now);
            if (got == .closed or got == .ended) return got;
        }
    }

    fn exists(t: *T, comptime fmt: []const u8, args: anytype) !bool {
        var buf: [std.fs.max_path_bytes:0]u8 = undefined;
        const z = try std.fmt.bufPrintSentinel(&buf, "{s}/snapshots/" ++ fmt, .{t.path} ++ args, 0);
        return (try stdx.fs.lstatMeta(z)) != null;
    }

    fn root(t: *T, arena: Allocator, s: u64) !snapshot.Root {
        var buf: [std.fs.max_path_bytes]u8 = undefined;
        const p = try std.fmt.bufPrint(&buf, "{s}/snapshots/{d:0>20}/root", .{ t.path, s });
        return snapshot.decodeRoot(arena, try stdx.fs.readFileAlloc(arena, p, 1 << 20));
    }
};

test "snapshot writer: a bar's snapshot ends as a root naming the store's families, the bar's fields, and this shard and node" {
    var t: T = undefined;
    try t.init(300, 200);
    defer t.deinit();
    t.w.piece_bytes = 16 << 10;

    try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(40, null), T.ROOMY));
    try testing.expectEqual(Writer.Step.closed, t.encode());
    t.w.reap(t.now);
    try testing.expectEqual(Writer.Want.nothing, t.w.advance(t.now, .{ .index = 40, .flushes = null }));
    t.w.reap(t.now);
    try testing.expect(t.w.cur == null);
    try testing.expect(!t.w.busy());
    try testing.expectEqual(@as(u64, 1), t.w.stats.written);
    try testing.expectEqual(@as(u64, 40), t.w.last_root);
    try testing.expectEqual(@as(u64, 0), t.w.bars_since_root);

    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const r = try t.root(arena.allocator(), 40);
    try testing.expectEqual(@as(u32, 87), r.format);
    try testing.expectEqual(@as(u16, 3), r.shard_id);
    try testing.expectEqual(@as(u32, 7), r.node_id);
    try testing.expectEqual(@as(u64, 40), r.s);
    try testing.expectEqual(@as(u64, 3), r.term);
    try testing.expectEqual(@as(u32, 0xfeed), r.entry_crc);
    try testing.expectEqual(@as(u64, 555), r.applied_stamp);
    try testing.expectEqual(@as(u64, 40), r.last_bar);
    try testing.expectEqual(@as(u64, 40), r.bar_counted_through);
    try testing.expectEqual(@as(u64, 4096), r.bar_state_bytes);
    try testing.expectEqual(@as(u64, 2), r.config_index);
    try testing.expectEqualStrings("members", r.config);
    try testing.expectEqualSlices(snapshot.TermRun, &T.RUNS, r.term_runs);
    try testing.expectEqual(@as(u64, 910), r.log_total);
    try testing.expectEqualSlices(snapshot.NsBytes, &.{ .{ .ns = 1, .bytes = 10 }, .{ .ns = 5, .bytes = 900 } }, r.log_bytes);
    try testing.expectEqual(@as(usize, 3), r.families.len);
    for (r.families) |f| try testing.expectEqual(store_mod.checksum(&t.store, f.id), f.sum);
    try testing.expect(r.pieces.len > 3);
    for (r.pieces) |p| try testing.expect(p.crc != 0);
}

test "snapshot writer: an empty store's snapshot is a root with no pieces" {
    var t: T = undefined;
    try t.init(0, 0);
    defer t.deinit();
    try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(9, null), T.ROOMY));
    try testing.expectEqual(Writer.Step.closed, t.encode());
    t.w.reap(t.now);
    _ = t.w.advance(t.now, .{ .index = 9, .flushes = null });
    t.w.reap(t.now);
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const r = try t.root(arena.allocator(), 9);
    try testing.expectEqual(@as(usize, 0), r.pieces.len);
    try testing.expectEqual(@as(usize, 0), r.families.len);
    // Nothing learned of the rate from it.
    try testing.expectEqual(@as(u64, 0), t.w.rate);
}

test "snapshot writer: a record larger than a piece is a piece of its own" {
    var t: T = undefined;
    try t.init(5, 100);
    defer t.deinit();
    t.w.piece_bytes = 4096;
    const big = try testing.allocator.alloc(u8, 50_000);
    @memset(big, 7);
    t.store.link(5, try t.store.allocRecord("big"), big);

    try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(9, null), T.ROOMY));
    try testing.expectEqual(Writer.Step.closed, t.encode());
    t.w.reap(t.now);
    _ = t.w.advance(t.now, .{ .index = 9, .flushes = null });
    t.w.reap(t.now);
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const r = try t.root(arena.allocator(), 9);
    var whole = false;
    for (r.pieces) |p| whole = whole or p.len == snapshot.PIECE_RECORD_OVERHEAD + 3 + 50_000;
    try testing.expect(whole);
}

test "snapshot writer: a window at its deadline is abandoned without waiting for the bulk thread, its files are deleted, and the rate it managed is kept" {
    var t: T = undefined;
    try t.init(4000, 1000);
    defer t.deinit();
    // A bulk thread that hasn't started: every write is stuck.
    var bulk = try bulk_io.BulkTasks.init();
    defer bulk.deinit();
    t.w.bulk = &bulk;
    t.w.piece_bytes = 256 << 10;
    t.w.max_in_flight = 1 << 20;

    try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(40, null), T.ROOMY));
    // Encodes up to the cap, then waits on the disk.
    while (t.w.step(t.now) == .working) {}
    try testing.expectEqual(Writer.Step.waiting, t.w.step(t.now));
    try testing.expect(!t.w.encoding());
    try testing.expectEqual(@as(?u64, 1000 + LONE_NODE_WINDOW_MS), t.w.deadlineMs());
    const queued = t.w.jobs.items.len;
    try testing.expect(queued >= 4);

    // One ms short of the deadline it still waits; at it, the window ends.
    t.now += LONE_NODE_WINDOW_MS - 1;
    try testing.expectEqual(Writer.Step.waiting, t.w.step(t.now));
    t.now += 1;
    try testing.expectEqual(Writer.Step.ended, t.w.step(t.now));
    try testing.expect(t.w.cur == null);
    try testing.expectEqual(@as(u64, 1), t.w.stats.abandoned);
    // About 1 MiB in 2.5 s.
    try testing.expect(t.w.rate > 300_000 and t.w.rate < 600_000);
    // Its jobs are still out, and the next bar is passed while they are.
    try testing.expectEqual(queued + 1, t.w.jobs.items.len);
    try testing.expectEqual(@as(?Skip, .busy), t.w.begin(t.now, &t.store, t.cap(50, null), T.ROOMY));
    try testing.expectEqual(@as(u64, 1), t.w.stats.skipped_busy);

    // The disk comes back: nothing of the snapshot is left.
    try bulk.start();
    var spins: u32 = 0;
    while (t.w.busy() and spins < 5000) : (spins += 1) {
        stdx.time.sleep(std.time.ns_per_ms);
        t.w.reap(t.now);
    }
    try testing.expect(!t.w.busy());
    try testing.expect(!try t.exists("{d:0>20}", .{@as(u64, 40)}));
}

test "snapshot writer: at the in-flight cap the encode stops, a job's completion tells the shard, and the encode goes on" {
    const Told = struct {
        var count: std.atomic.Value(u32) = .init(0);
        fn done(_: *anyopaque) void {
            _ = count.fetchAdd(1, .monotonic);
        }
    };
    var t: T = undefined;
    try t.init(3000, 1000);
    defer t.deinit();
    var bulk = try bulk_io.BulkTasks.init();
    defer bulk.deinit();
    t.w.bulk = &bulk;
    t.w.notify = .{ .ctx = &t, .done = Told.done };
    t.w.piece_bytes = 256 << 10;
    t.w.max_in_flight = 1 << 20;
    Told.count.store(0, .monotonic);

    try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(40, null), T.ROOMY));
    while (t.w.step(t.now) == .working) {}
    try testing.expectEqual(Writer.Step.waiting, t.w.step(t.now));
    const snap = t.w.cur.?;
    // Every buffer is in a write; nothing is held past them.
    try testing.expectEqual(t.w.buffers(), t.w.pool_out);
    try testing.expectEqual(@as(usize, 0), t.w.pool.items.len);
    try testing.expectEqual(@as(usize, 0), snap.piece.capacity);
    try testing.expect(snap.in_flight <= t.w.max_in_flight);
    const encoded = snap.enc.bytes;

    try bulk.start();
    var spins: u32 = 0;
    while (Told.count.load(.monotonic) == 0 and spins < 5000) : (spins += 1) stdx.time.sleep(std.time.ns_per_ms);
    try testing.expect(Told.count.load(.monotonic) > 0);
    // Told before the shard looked: the job is back when it does.
    t.w.reap(t.now);
    spins = 0;
    while (!t.w.encoding() and spins < 5000) : (spins += 1) {
        stdx.time.sleep(std.time.ns_per_ms);
        t.w.reap(t.now);
    }
    try testing.expect(t.w.encoding());
    _ = t.w.step(t.now);
    try testing.expect(t.w.cur.?.enc.bytes > encoded);
    spins = 0;
    var got = t.w.step(t.now);
    while (got != .closed and spins < 20_000) : (spins += 1) {
        if (got == .waiting) stdx.time.sleep(std.time.ns_per_ms);
        t.w.reap(t.now);
        got = t.w.step(t.now);
    }
    try testing.expectEqual(Writer.Step.closed, got);
    bulk.stop();
}

test "snapshot writer: no root before the log is durable through the bar and flushed since the window opened, whichever of pieces and flush comes first" {
    var t: T = undefined;
    try t.init(100, 100);
    defer t.deinit();

    // Pieces first: the writer asks for one flush, then waits.
    try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(40, 6), T.ROOMY));
    try testing.expectEqual(Writer.Step.closed, t.encode());
    t.w.reap(t.now);
    try testing.expectEqual(Writer.Want.flush, t.w.advance(t.now, .{ .index = 39, .flushes = 6 }));
    try testing.expectEqual(Writer.Want.nothing, t.w.advance(t.now, .{ .index = 39, .flushes = 6 }));
    // The index alone, as boot leaves it, is not a flush.
    try testing.expectEqual(Writer.Want.nothing, t.w.advance(t.now, .{ .index = 40, .flushes = 6 }));
    // A flush that didn't reach the bar.
    try testing.expectEqual(Writer.Want.nothing, t.w.advance(t.now, .{ .index = 39, .flushes = 7 }));
    try testing.expect(!try t.exists("{d:0>20}/root", .{@as(u64, 40)}));
    try testing.expect(!t.w.busy());
    // The flush that crosses it.
    try testing.expectEqual(Writer.Want.nothing, t.w.advance(t.now, .{ .index = 40, .flushes = 8 }));
    t.w.reap(t.now);
    try testing.expect(try t.exists("{d:0>20}/root", .{@as(u64, 40)}));

    // Flush first: the root goes at the last piece, with no flush asked.
    var bulk = try bulk_io.BulkTasks.init();
    defer bulk.deinit();
    t.w.bulk = &bulk;
    try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(80, 8), T.ROOMY));
    while (t.w.step(t.now) != .closed) {}
    try testing.expectEqual(Writer.Want.nothing, t.w.advance(t.now, .{ .index = 80, .flushes = 9 }));
    try testing.expect(t.w.cur.?.outstanding > 0);
    try bulk.start();
    var spins: u32 = 0;
    while (t.w.cur != null and spins < 5000) : (spins += 1) {
        stdx.time.sleep(std.time.ns_per_ms);
        t.w.reap(t.now);
        try testing.expectEqual(Writer.Want.nothing, t.w.advance(t.now, .{ .index = 80, .flushes = 9 }));
    }
    bulk.stop();
    try testing.expect(try t.exists("{d:0>20}/root", .{@as(u64, 80)}));
    try testing.expectEqual(@as(u64, 2), t.w.stats.written);
}

test "snapshot writer: a store past what the window manages, or past the node's memory, is passed over; the eighth bar in a row is tried anyway" {
    var t: T = undefined;
    try t.init(2000, 1000);
    defer t.deinit();
    const size = t.store.encodedBytes();

    // Too large at this node's rate: 100 KiB/s for 2.5 s.
    t.w.rate = 100 << 10;
    try testing.expect(size > t.w.ceilingBytes());
    try testing.expectEqual(@as(?Skip, .too_large), t.w.begin(t.now, &t.store, t.cap(10, null), T.ROOMY));
    try testing.expectEqual(@as(u64, 1), t.w.stats.skipped_too_large);
    try testing.expectEqual(@as(u64, 10), t.w.last_skip.bar);
    try testing.expectEqual(size, t.w.last_skip.store_bytes);
    try testing.expectEqual(t.w.ceilingBytes(), t.w.last_skip.ceiling_bytes);
    try testing.expectEqual(@as(u32, 5), t.w.last_skip.top_ns);
    try testing.expectEqual(@as(u64, 900), t.w.last_skip.top_ns_bytes);
    // Nothing but the once-a-process delete of what a killed one left.
    t.w.reap(t.now);
    try testing.expect(t.w.cur == null and !t.w.busy());
    // At the rate that just fits, it opens.
    t.w.rate = size * 1000 / LONE_NODE_WINDOW_MS + 1000;
    try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(11, null), T.ROOMY));
    t.w.end(.dropped, t.now);
    t.w.reap(t.now);

    // Memory: the stores, this one again as page cache, and the margin
    // against eight tenths of the limit.
    t.w.rate = 0;
    const need = (3 * size + size + MEMORY_MARGIN) / 8 * 10;
    try testing.expectEqual(@as(?Skip, .memory), t.w.begin(t.now, &t.store, t.cap(12, null), .{ .memory = need - (1 << 20), .stores = 3 * size }));
    try testing.expectEqual(@as(u64, 1), t.w.stats.skipped_memory);
    try testing.expectEqual(Skip.memory, t.w.last_skip.reason);
    try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(13, null), .{ .memory = need + (1 << 20), .stores = 3 * size }));
    t.w.end(.dropped, t.now);
    t.w.reap(t.now);

    // Seven bars passed in a row, for either reason; the eighth is tried,
    // and what it measures replaces the estimate.
    t.w.rate = 100 << 10;
    t.w.skipped_in_a_row = 0;
    var bar: u64 = 20;
    while (bar < 27) : (bar += 1) try testing.expect(t.w.begin(t.now, &t.store, t.cap(bar, null), T.ROOMY) != null);
    try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(27, null), T.ROOMY));
    t.now += 10;
    try testing.expectEqual(Writer.Step.closed, t.encode());
    try testing.expect(t.w.rate > 100 << 10);
    try testing.expectEqual(@as(u32, 0), t.w.skipped_in_a_row);
}

test "snapshot writer: a bar while the last snapshot waits only for its log replaces it; one while its pieces or root are out is passed" {
    var t: T = undefined;
    try t.init(100, 100);
    defer t.deinit();
    try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(40, 1), T.ROOMY));
    // Still encoding: passed.
    try testing.expectEqual(@as(?Skip, .busy), t.w.begin(t.now, &t.store, t.cap(45, 1), T.ROOMY));
    try testing.expectEqual(Writer.Step.closed, t.encode());
    t.w.reap(t.now);
    try testing.expectEqual(Writer.Want.flush, t.w.advance(t.now, .{ .index = 30, .flushes = 1 }));
    try testing.expect(try t.exists("{d:0>20}", .{@as(u64, 40)}));

    try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(50, 1), T.ROOMY));
    try testing.expectEqual(@as(u64, 1), t.w.stats.superseded);
    try testing.expectEqual(@as(u64, 50), t.w.cur.?.s);
    try testing.expectEqual(Writer.Step.closed, t.encode());
    t.w.reap(t.now);
    try testing.expect(!try t.exists("{d:0>20}", .{@as(u64, 40)}));
    _ = t.w.advance(t.now, .{ .index = 50, .flushes = 2 });
    t.w.reap(t.now);
    try testing.expect(try t.exists("{d:0>20}/root", .{@as(u64, 50)}));
    try testing.expectEqual(@as(u64, 0), t.w.bars_since_root);
}

test "snapshot writer: a cut below a snapshot deletes it, waiting for its log or already written, and leaves those below the cut" {
    var t: T = undefined;
    try t.init(100, 100);
    defer t.deinit();
    for ([_]u64{ 40, 80 }) |s| {
        try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(s, null), T.ROOMY));
        try testing.expectEqual(Writer.Step.closed, t.encode());
        t.w.reap(t.now);
        _ = t.w.advance(t.now, .{ .index = s, .flushes = null });
        t.w.reap(t.now);
    }
    // A third, its pieces down, waiting for its log.
    try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(120, 4), T.ROOMY));
    try testing.expectEqual(Writer.Step.closed, t.encode());
    t.w.reap(t.now);
    try testing.expectEqual(Writer.Want.flush, t.w.advance(t.now, .{ .index = 100, .flushes = 4 }));

    // A cut that leaves all three alone.
    t.w.cut(120, t.now);
    try testing.expect(!t.w.busy());
    // Cut to 60: the pending one and the root at 80 go; 40 stays.
    t.w.cut(60, t.now);
    t.w.reap(t.now);
    try testing.expect(t.w.cur == null);
    try testing.expectEqual(@as(u64, 1), t.w.stats.dropped);
    try testing.expectEqual(@as(u64, 0), t.w.last_root);
    try testing.expect(!try t.exists("{d:0>20}", .{@as(u64, 120)}));
    try testing.expect(!try t.exists("{d:0>20}", .{@as(u64, 80)}));
    try testing.expect(try t.exists("{d:0>20}/root", .{@as(u64, 40)}));
    // The flush that would have crossed the bar writes nothing now.
    try testing.expectEqual(Writer.Want.nothing, t.w.advance(t.now, .{ .index = 120, .flushes = 5 }));
    try testing.expect(!t.w.busy());
}

test "snapshot writer: a window dropped mid-encode leaves no directory, and an abandon racing its last piece leaves no root" {
    var t: T = undefined;
    try t.init(2000, 1000);
    defer t.deinit();
    t.w.piece_bytes = 64 << 10;
    t.w.encode_ns = 0;
    try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(40, null), T.ROOMY));
    try testing.expectEqual(Writer.Step.working, t.w.step(t.now));
    t.w.reap(t.now);
    try testing.expect(try t.exists("{d:0>20}", .{@as(u64, 40)}));
    t.w.end(.dropped, t.now);
    t.w.reap(t.now);
    try testing.expect(!try t.exists("{d:0>20}", .{@as(u64, 40)}));
    try testing.expectEqual(@as(u64, 1), t.w.stats.dropped);

    // The last piece is out on a stuck disk when the deadline comes: the
    // snapshot ends, and the piece landing later brings no root.
    var bulk = try bulk_io.BulkTasks.init();
    defer bulk.deinit();
    t.w.bulk = &bulk;
    t.w.encode_ns = ENCODE_NS;
    t.w.piece_bytes = 8 << 20;
    try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(50, null), T.ROOMY));
    while (true) {
        const got = t.w.step(t.now);
        if (got == .closed) break;
        try testing.expectEqual(Writer.Step.working, got);
    }
    // Closed with its piece still out; the cut (as an abandon after the
    // window would be) ends it.
    t.w.cut(45, t.now);
    try bulk.start();
    var spins: u32 = 0;
    while (t.w.busy() and spins < 5000) : (spins += 1) {
        stdx.time.sleep(std.time.ns_per_ms);
        t.w.reap(t.now);
        try testing.expectEqual(Writer.Want.nothing, t.w.advance(t.now, .{ .index = 50, .flushes = null }));
    }
    bulk.stop();
    try testing.expect(!t.w.busy());
    try testing.expect(!try t.exists("{d:0>20}", .{@as(u64, 50)}));
    try testing.expectEqual(@as(u64, 0), t.w.stats.written);
}

test "snapshot writer: a write that fails ends the snapshot, counted, with its directory deleted, and the next bar starts clean" {
    var t: T = undefined;
    try t.init(100, 100);
    defer t.deinit();
    // The snapshots directory is a link to somewhere else: every write
    // under it is refused.
    var b1: [std.fs.max_path_bytes:0]u8 = undefined;
    var b2: [std.fs.max_path_bytes:0]u8 = undefined;
    const elsewhere = try std.fmt.bufPrintSentinel(&b1, "{s}/elsewhere", .{t.path}, 0);
    const snaps = try std.fmt.bufPrintSentinel(&b2, "{s}/snapshots", .{t.path}, 0);
    try testing.expectEqual(@as(c_int, 0), std.c.mkdir(elsewhere, 0o700));
    try testing.expectEqual(@as(c_int, 0), std.c.symlink(elsewhere, snaps));

    try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(40, null), T.ROOMY));
    try testing.expectEqual(Writer.Step.ended, t.encode());
    try testing.expectEqual(@as(u64, 1), t.w.stats.failed);
    t.w.reap(t.now);
    try testing.expect(!t.w.busy());
    var b3: [std.fs.max_path_bytes:0]u8 = undefined;
    try testing.expect((try stdx.fs.lstatMeta(try std.fmt.bufPrintSentinel(&b3, "{s}/elsewhere/{d:0>20}", .{ t.path, @as(u64, 40) }, 0))) == null);

    // A failure after the window closed is found when the jobs come back.
    try testing.expectEqual(@as(c_int, 0), std.c.unlink(snaps));
    var bulk = try bulk_io.BulkTasks.init();
    defer bulk.deinit();
    t.w.bulk = &bulk;
    try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(50, null), T.ROOMY));
    while (t.w.step(t.now) != .closed) {}
    try testing.expectEqual(@as(c_int, 0), std.c.symlink(elsewhere, snaps));
    try bulk.start();
    var spins: u32 = 0;
    while (t.w.busy() and spins < 5000) : (spins += 1) {
        stdx.time.sleep(std.time.ns_per_ms);
        t.w.reap(t.now);
        _ = t.w.advance(t.now, .{ .index = 50, .flushes = null });
    }
    bulk.stop();
    try testing.expectEqual(@as(u64, 2), t.w.stats.failed);
    try testing.expectEqual(@as(u64, 0), t.w.stats.written);
    try testing.expect(t.w.cur == null);
}

test "snapshot writer: a root's pieces are read back as jobs of their own ahead of the root's, and a snapshot ended between them writes no root" {
    var t: T = undefined;
    try t.init(40, 300);
    defer t.deinit();
    t.w.piece_bytes = 2048;
    var bulk = try bulk_io.BulkTasks.init();
    defer bulk.deinit();
    // Not started: jobs stay queued until run here, as the thread would.
    t.w.bulk = &bulk;
    const runAll = struct {
        fn f(w: *Writer, b: *bulk_io.BulkTasks) void {
            while (b.runOne()) {}
            w.reap(1000);
        }
    }.f;
    try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(100, null), T.ROOMY));
    while (t.w.step(t.now) != .closed) runAll(&t.w, &bulk);
    runAll(&t.w, &bulk);
    try testing.expectEqual(Writer.Want.nothing, t.w.advance(t.now, .{ .index = 100, .flushes = null }));
    const pieces = t.w.cur.?.pieces.items.len;
    try testing.expect(pieces >= 3);
    try testing.expectEqual(pieces + 1, t.w.jobs.items.len);
    for (t.w.jobs.items[0..pieces], 0..) |job, n| try testing.expectEqual(@as(u32, @intCast(n)), job.kind.check.number);
    try testing.expect(t.w.jobs.items[pieces].kind == .root);

    // One piece checked, then the snapshot ends: the rest do nothing.
    try testing.expect(bulk.runOne());
    t.w.reap(t.now);
    t.w.end(.dropped, t.now);
    runAll(&t.w, &bulk);
    try testing.expectEqual(@as(u64, 0), t.w.last_root);
    try testing.expectEqual(@as(u64, 0), t.w.stats.written);
    try testing.expect(!t.w.busy());
    try testing.expect(!try t.exists("{d:0>20}", .{@as(u64, 100)}));
}

test "snapshot writer: the bar that tries a store past the ceiling still passes one memory can't hold, and counts on from it" {
    var t: T = undefined;
    try t.init(40, 300);
    defer t.deinit();
    const size = t.store.encodedBytes();
    // Room for the stores already held and the margin, not for this one.
    const tight: Limits = .{ .memory = (MEMORY_MARGIN + size) / 8 * 10, .stores = size };
    var bar: u64 = 10;
    for (0..REPROBE_BARS) |_| {
        try testing.expectEqual(@as(?Skip, .memory), t.w.begin(t.now, &t.store, t.cap(bar, null), tight));
        bar += 10;
    }
    try testing.expectEqual(@as(u64, REPROBE_BARS), t.w.stats.skipped_memory);
    try testing.expect(t.w.cur == null);
    t.w.reap(t.now);
    try testing.expect(!t.w.busy());
    // The count started again at the bar that tried: the next try is a
    // full round away, not the very next bar.
    try testing.expectEqual(@as(u32, 1), t.w.skipped_in_a_row);
    // With room, the same store is taken.
    try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(bar, null), T.ROOMY));
}

test "snapshot writer: a deletion that could not be queued for want of memory is owed, and made the next time jobs are taken back" {
    var t: T = undefined;
    try t.init(40, 300);
    defer t.deinit();
    try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(100, null), T.ROOMY));
    try testing.expectEqual(Writer.Step.closed, t.encode());
    t.w.reap(t.now);
    _ = t.w.advance(t.now, .{ .index = 100, .flushes = null });
    t.w.reap(t.now);
    try testing.expectEqual(@as(u64, 100), t.w.last_root);
    try testing.expect(try t.exists("{d:0>20}/root", .{@as(u64, 100)}));

    // The log is cut below the root with no memory to say so.
    var failing = std.testing.FailingAllocator.init(testing.allocator, .{ .fail_index = 0 });
    const real = t.w.allocator;
    t.w.allocator = failing.allocator();
    t.w.cut(50, t.now);
    try testing.expectEqual(@as(u32, 1), t.w.owed_misses);
    // Still none: each tick tries, and only counts.
    for (0..20) |_| {
        failing.fail_index = failing.alloc_index;
        t.w.reap(t.now);
    }
    try testing.expectEqual(@as(u32, 21), t.w.owed_misses);
    t.w.allocator = real;
    try testing.expectEqual(@as(?u64, 51), t.w.owed_cut);
    try testing.expectEqual(@as(u64, 0), t.w.last_root);
    try testing.expect(t.w.busy());
    try testing.expect(try t.exists("{d:0>20}/root", .{@as(u64, 100)}));

    t.w.reap(t.now);
    t.w.reap(t.now);
    try testing.expectEqual(@as(?u64, null), t.w.owed_cut);
    try testing.expectEqual(@as(u32, 0), t.w.owed_misses);
    try testing.expect(!t.w.busy());
    try testing.expect(!try t.exists("{d:0>20}", .{@as(u64, 100)}));
}

/// An allocator that passes through and keeps the most bytes it had out.
const Peak = struct {
    backing: Allocator,
    live: usize = 0,
    most: usize = 0,

    fn allocator(self: *Peak) Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }

    fn grew(self: *Peak, by: usize) void {
        self.live += by;
        self.most = @max(self.most, self.live);
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *Peak = @ptrCast(@alignCast(ctx));
        const got = self.backing.rawAlloc(len, alignment, ra) orelse return null;
        self.grew(len);
        return got;
    }

    fn resize(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ra: usize) bool {
        const self: *Peak = @ptrCast(@alignCast(ctx));
        if (!self.backing.rawResize(memory, alignment, new_len, ra)) return false;
        self.live -= memory.len;
        self.grew(new_len);
        return true;
    }

    fn remap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ra: usize) ?[*]u8 {
        const self: *Peak = @ptrCast(@alignCast(ctx));
        const got = self.backing.rawRemap(memory, alignment, new_len, ra) orelse return null;
        self.live -= memory.len;
        self.grew(new_len);
        return got;
    }

    fn free(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ra: usize) void {
        const self: *Peak = @ptrCast(@alignCast(ctx));
        self.backing.rawFree(memory, alignment, ra);
        self.live -= memory.len;
    }
};

test "snapshot writer: a snapshot of a store many times the in-flight cap allocates the cap in piece buffers and little else, and gives it all back when its root is written" {
    var t: T = undefined;
    try t.init(4000, 1000);
    defer t.deinit();
    var peak: Peak = .{ .backing = testing.allocator };
    t.w.deinit();
    t.w = try Writer.init(peak.allocator(), 3, 7, 87, t.path);
    t.w.piece_bytes = 64 << 10;
    t.w.max_in_flight = 256 << 10;
    var bulk = try bulk_io.BulkTasks.init();
    defer bulk.deinit();
    t.w.bulk = &bulk;
    const idle = peak.live;
    peak.most = idle;

    try testing.expect(t.store.encodedBytes() > 12 * t.w.max_in_flight);
    try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(100, null), T.ROOMY));
    var waits: u32 = 0;
    while (true) {
        const got = t.w.step(t.now);
        try testing.expect(t.w.pool_out + t.w.pool.items.len <= t.w.buffers());
        if (got == .closed) break;
        try testing.expect(got != .ended);
        if (got == .waiting) {
            // One write comes back, as the thread would bring it.
            waits += 1;
            try testing.expect(bulk.runOne());
            t.w.reap(t.now);
        }
    }
    try testing.expect(waits > 12);
    while (bulk.runOne()) {}
    t.w.reap(t.now);
    try testing.expectEqual(Writer.Want.nothing, t.w.advance(t.now, .{ .index = 100, .flushes = null }));
    while (bulk.runOne()) {}
    t.w.reap(t.now);
    try testing.expectEqual(@as(u64, 100), t.w.last_root);

    // The cap, and beside it the jobs, the piece list, the root being
    // checked and one piece read back: nothing that grows with the store.
    const most = peak.most - idle;
    try testing.expect(most >= t.w.max_in_flight);
    try testing.expect(most <= t.w.max_in_flight + 2 * t.w.piece_bytes + (64 << 10));
    // The buffers went back when the root did.
    try testing.expectEqual(@as(u32, 0), t.w.pool_out);
    try testing.expectEqual(@as(usize, 0), t.w.pool.items.len);
    try testing.expect(peak.live <= idle + (4 << 10));
}

test "snapshot writer: each snapshot abandoned for time doubles the bars before the next try, up to the most, and one that completes starts the count again" {
    var t: T = undefined;
    try t.init(4000, 1000);
    defer t.deinit();
    t.w.piece_bytes = 64 << 10;
    t.w.max_in_flight = 512 << 10;
    // Writes that never come back: each try encodes to the cap and times out.
    var bulk = try bulk_io.BulkTasks.init();
    defer bulk.deinit();
    t.w.bulk = &bulk;

    var tried: [5]u32 = undefined;
    var tries: usize = 0;
    var bar: u32 = 0;
    while (tries < tried.len) {
        bar += 1;
        try testing.expect(bar < 400);
        t.now += 10_000;
        while (bulk.runOne()) {}
        t.w.reap(t.now);
        const skip = t.w.begin(t.now, &t.store, t.cap(bar, null), T.ROOMY);
        if (skip) |why| {
            try testing.expectEqual(Skip.backing_off, why);
            continue;
        }
        tried[tries] = bar;
        tries += 1;
        while (t.w.step(t.now) == .working) {}
        try testing.expectEqual(Writer.Step.ended, t.w.step(t.now + t.w.window_ms));
    }
    try testing.expectEqual(@as(u64, tried.len), t.w.stats.abandoned);
    // 16, 32, 64 bars apart, then 64 again.
    try testing.expectEqual(@as(u32, 2 * REPROBE_BARS), tried[1] - tried[0]);
    try testing.expectEqual(@as(u32, 4 * REPROBE_BARS), tried[2] - tried[1]);
    try testing.expectEqual(REPROBE_BARS_MOST, tried[3] - tried[2]);
    try testing.expectEqual(REPROBE_BARS_MOST, tried[4] - tried[3]);

    // A snapshot that completes: the next store too large is tried after
    // the usual count.
    while (bulk.runOne()) {}
    t.w.reap(t.now);
    t.w.skipped_in_a_row = t.w.reprobe_bars - 1;
    t.w.bulk = null;
    try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(bar + 1, null), T.ROOMY));
    try testing.expectEqual(Writer.Step.closed, t.encode());
    t.w.reap(t.now);
    _ = t.w.advance(t.now, .{ .index = bar + 1, .flushes = null });
    t.w.reap(t.now);
    try testing.expectEqual(@as(u64, bar + 1), t.w.last_root);
    try testing.expectEqual(REPROBE_BARS, t.w.reprobe_bars);
}

test "snapshot writer: before this process has measured a rate a bar is tried whatever the ceiling says; abandoned having measured none, only every sixteenth is" {
    var t: T = undefined;
    try t.init(400, 1000);
    defer t.deinit();
    // No window at all: nothing fits under the ceiling.
    t.w.window_ms = 0;
    try testing.expectEqual(@as(u64, 0), t.w.ceilingBytes());
    try testing.expectEqual(@as(u64, 0), t.w.rate);
    try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(1, null), T.ROOMY));
    // Abandoned before a slice was encoded: no rate comes of it.
    t.w.end(.too_slow, t.now);
    t.w.reap(t.now);
    try testing.expectEqual(@as(u64, 0), t.w.rate);
    try testing.expectEqual(2 * REPROBE_BARS, t.w.reprobe_bars);

    // With room for it now, and still no rate: not tried at the next bar.
    t.w.window_ms = LONE_NODE_WINDOW_MS;
    try testing.expect(t.store.encodedBytes() < t.w.ceilingBytes());
    var bar: u64 = 2;
    while (bar < 1 + 2 * REPROBE_BARS) : (bar += 1) {
        try testing.expectEqual(@as(?Skip, .backing_off), t.w.begin(t.now, &t.store, t.cap(bar, null), T.ROOMY));
        t.w.reap(t.now);
    }
    try testing.expectEqual(@as(u64, 2 * REPROBE_BARS - 1), t.w.stats.skipped_backing_off);
    // Not the last bar passed for size: that is none.
    try testing.expectEqual(@as(u64, 0), t.w.last_skip.bar);
    // The sixteenth is tried, and its root ends the back-off.
    try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(bar, null), T.ROOMY));
    t.now += 10;
    try testing.expectEqual(Writer.Step.closed, t.encode());
    t.w.reap(t.now);
    _ = t.w.advance(t.now, .{ .index = bar, .flushes = null });
    t.w.reap(t.now);
    try testing.expectEqual(bar, t.w.last_root);
    try testing.expect(!t.w.after_abandon);
    try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(bar + 1, null), T.ROOMY));
}

test "snapshot writer: a bar is passed as busy while a deletion is owed, and taken once it is queued" {
    var t: T = undefined;
    try t.init(40, 300);
    defer t.deinit();
    t.w.owed_one = 7;
    try testing.expectEqual(@as(?Skip, .busy), t.w.begin(t.now, &t.store, t.cap(10, null), T.ROOMY));
    t.w.owed_one = null;
    t.w.owed_cut = 5;
    try testing.expectEqual(@as(?Skip, .busy), t.w.begin(t.now, &t.store, t.cap(10, null), T.ROOMY));
    try testing.expectEqual(@as(u64, 2), t.w.stats.skipped_busy);
    // The retry queues it; its job runs ahead of the next snapshot's.
    t.w.reap(t.now);
    t.w.reap(t.now);
    try testing.expect(t.w.owed_cut == null and !t.w.busy());
    try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(10, null), T.ROOMY));
    try testing.expect(try t.exists("{d:0>20}", .{@as(u64, 10)}));
}

test "snapshot writer: the first bar passed over deletes what a killed snapshot left, once, and a root above the one written is counted and left" {
    var t: T = undefined;
    try t.init(40, 300);
    defer t.deinit();
    // A killed snapshot's directory: pieces, no root.
    try files.begin(testing.allocator, t.path, 5);
    try files.writePiece(t.path, 2, 5, 0, "left behind");
    try testing.expect(try t.exists("{d:0>20}", .{@as(u64, 5)}));
    const size = t.store.encodedBytes();
    const tight: Limits = .{ .memory = (MEMORY_MARGIN + size) / 8 * 10, .stores = size };
    try testing.expectEqual(@as(?Skip, .memory), t.w.begin(t.now, &t.store, t.cap(900, null), tight));
    t.w.reap(t.now);
    try testing.expect(!try t.exists("{d:0>20}", .{@as(u64, 5)}));
    // Once: a second bar passed queues nothing.
    try testing.expectEqual(@as(?Skip, .memory), t.w.begin(t.now, &t.store, t.cap(901, null), tight));
    try testing.expect(!t.w.busy());

    // A root at 900, then one at 40: the one above stays and is counted.
    for ([_]u64{ 900, 40 }) |s| {
        try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(s, null), T.ROOMY));
        try testing.expectEqual(Writer.Step.closed, t.encode());
        t.w.reap(t.now);
        _ = t.w.advance(t.now, .{ .index = s, .flushes = null });
        t.w.reap(t.now);
        try testing.expectEqual(s, t.w.last_root);
    }
    try testing.expectEqual(@as(u64, 1), t.w.stats.above);
    try testing.expect(try t.exists("{d:0>20}/root", .{@as(u64, 900)}));
    try testing.expect(try t.exists("{d:0>20}/root", .{@as(u64, 40)}));
}

test "snapshot writer: a delete of what a killed snapshot left that fails is tried again at the next bar passed over" {
    var t: T = undefined;
    try t.init(40, 300);
    defer t.deinit();
    try files.begin(testing.allocator, t.path, 5);
    try files.writePiece(t.path, 2, 5, 0, "left behind");
    const size = t.store.encodedBytes();
    const tight: Limits = .{ .memory = (MEMORY_MARGIN + size) / 8 * 10, .stores = size };

    // No descriptors left when it lists the snapshots.
    files.test_root_open = .MFILE;
    defer files.test_root_open = null;
    try testing.expectEqual(@as(?Skip, .memory), t.w.begin(t.now, &t.store, t.cap(900, null), tight));
    t.w.reap(t.now);
    try testing.expect(!t.w.busy());
    try testing.expect(try t.exists("{d:0>20}", .{@as(u64, 5)}));
    try testing.expect(!t.w.swept);

    files.test_root_open = null;
    try testing.expectEqual(@as(?Skip, .memory), t.w.begin(t.now, &t.store, t.cap(901, null), tight));
    t.w.reap(t.now);
    try testing.expect(!try t.exists("{d:0>20}", .{@as(u64, 5)}));
    try testing.expect(t.w.swept);
}

test "snapshot writer: a bar that already has a snapshot with a root takes none, and leaves that one whole" {
    var t: T = undefined;
    try t.init(40, 300);
    defer t.deinit();
    // One this writer wrote; then, as after a restart, a writer that didn't.
    try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(40, null), T.ROOMY));
    try testing.expectEqual(Writer.Step.closed, t.encode());
    t.w.reap(t.now);
    _ = t.w.advance(t.now, .{ .index = 40, .flushes = null });
    t.w.reap(t.now);
    try testing.expectEqual(@as(u64, 40), t.w.last_root);
    t.w.last_root = 0;
    t.w.high = 0;

    try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(40, null), T.ROOMY));
    try testing.expectEqual(Writer.Step.ended, t.encode());
    t.w.reap(t.now);
    t.w.reap(t.now);
    try testing.expect(t.w.cur == null and !t.w.busy());
    try testing.expectEqual(@as(u64, 0), t.w.stats.failed);
    try testing.expectEqual(@as(u64, 1), t.w.stats.already_written);
    try testing.expectEqual(@as(u64, 1), t.w.stats.written);
    try testing.expect(try t.exists("{d:0>20}/root", .{@as(u64, 40)}));
    try testing.expect(try t.exists("{d:0>20}/0000000000.piece", .{@as(u64, 40)}));
    // The next bar is taken as any other.
    try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(50, null), T.ROOMY));
}

test "snapshot writer: a snapshot whose begin never ran deletes no root at its index when it ends" {
    var t: T = undefined;
    try t.init(40, 300);
    defer t.deinit();
    // One written before this start.
    try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(40, null), T.ROOMY));
    try testing.expectEqual(Writer.Step.closed, t.encode());
    t.w.reap(t.now);
    _ = t.w.advance(t.now, .{ .index = 40, .flushes = null });
    t.w.reap(t.now);
    try testing.expectEqual(@as(u64, 40), t.w.last_root);
    t.w.last_root = 0;
    t.w.high = 0;

    // The same bar again, behind a task thread that hasn't started: the
    // window is dropped before the begin runs, and its delete runs after.
    {
        var bulk = try bulk_io.BulkTasks.init();
        defer bulk.deinit();
        t.w.bulk = &bulk;
        defer t.w.bulk = null;
        try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(40, null), T.ROOMY));
        t.w.end(.dropped, t.now);
        while (t.w.busy()) {
            while (bulk.runOne()) {}
            t.w.reap(t.now);
        }
    }
    try testing.expect(try t.exists("{d:0>20}/root", .{@as(u64, 40)}));
    try testing.expect(try t.exists("{d:0>20}/0000000000.piece", .{@as(u64, 40)}));
}

test "snapshot writer: a root on disk whose write then reported a failure is not deleted; a snapshot that got none still is" {
    var t: T = undefined;
    try t.init(40, 300);
    defer t.deinit();
    // The root is written, then the listing after it fails.
    try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(50, null), T.ROOMY));
    try testing.expectEqual(Writer.Step.closed, t.encode());
    t.w.reap(t.now);
    files.test_root_open = .MFILE;
    defer files.test_root_open = null;
    _ = t.w.advance(t.now, .{ .index = 50, .flushes = null });
    t.w.reap(t.now);
    files.test_root_open = null;
    _ = t.w.advance(t.now, .{ .index = 50, .flushes = null });
    while (t.w.busy()) t.w.reap(t.now);
    try testing.expectEqual(@as(u64, 1), t.w.stats.failed);
    try testing.expect(t.w.cur == null);
    try testing.expect(try t.exists("{d:0>20}/root", .{@as(u64, 50)}));
    try testing.expect(try t.exists("{d:0>20}/0000000000.piece", .{@as(u64, 50)}));

    // One that got no root is still deleted.
    try testing.expectEqual(@as(?Skip, null), t.w.begin(t.now, &t.store, t.cap(60, null), T.ROOMY));
    t.w.reap(t.now);
    try testing.expect(try t.exists("{d:0>20}", .{@as(u64, 60)}));
    t.w.end(.dropped, t.now);
    while (t.w.busy()) t.w.reap(t.now);
    try testing.expect(!try t.exists("{d:0>20}", .{@as(u64, 60)}));
}
