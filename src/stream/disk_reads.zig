//! Stream payloads read back from the shard's durable log: a record whose
//! append has left the hot ring (the warm store only covers an entry that
//! wraps the ring's end, or history on a ring under its budget) is read from
//! its sealed segment, or from the segment writer's buffer when a burst has
//! outrun the flush.
//!
//! A reader asks with its stream and window (`want`), and is answered
//! `pending`. The segment is read on the node's bulk I/O thread, never on the
//! shard's own; one still in the writer's buffer is read in place, with no
//! I/O. Either way the result lands in `drain`, in the shard's tick between
//! requests, so nothing is added to or evicted from the cache while a
//! request holds a payload from it. A landing caches every entry of the
//! asking streams within their windows, and nothing else, so one read serves
//! a whole window and other streams' entries don't flood the cache.
//!
//! A run's history asks for one message of one entry (`wantMessage`): its
//! read brings back that entry alone, and lands only the messages asked of
//! it, in a cache of their own. A read of a long history holds as many as
//! its indexes are deep, so it needs room for those, not for the entries
//! around them, and a stream's cold read doesn't evict them.
//!
//! An entry landed for a reader is pinned until it has been served or
//! `PIN_MS` passes, so later landings don't evict it before the reader that
//! asked is made again. Each is checked against the log's terms first.
//!
//! Only the owning shard's thread uses it: asks, lands, evicts and reads.
//! Another shard's work that needs a stream's records asks that shard,
//! which reads them here on its own thread.

const std = @import("std");
const stdx = @import("stdx");
const entry_mod = @import("../storage/ual/entry.zig");
const DurableLog = @import("../storage/durable_log.zig").DurableLog;
const bulk_io = @import("../storage/bulk_io.zig");
const RaftLog = @import("../raft/log.zig").RaftLog;
const router = @import("../node/router.zig");
const ce = @import("../protocol/channel_entries.zig");
const schema = @import("../protocol/schema.zig");

const Entry = entry_mod.Entry;
const log = std.log.scoped(.stream_disk);

/// Reads in flight at once per shard.
pub const SLOTS = 8;
/// Entries and payload bytes one read brings back: a run of the segment
/// from the index asked for.
pub const READ_ENTRIES = 256;
/// At least the largest entry the log holds, or one could never land.
pub const READ_BYTES = @max(1024 * 1024, @import("../protocol/limits.zig").MAX_LOG_ENTRY_PAYLOAD);
/// Indices kept as not readable (absent from the durable log, or damaged).
pub const MAX_GONE = 4096;
pub const DEFAULT_CACHE_BYTES = 8 * 1024 * 1024;
/// The same for messages asked for one by one: a history's chunks, and the
/// first `SHORT_INDEXES` indexes a walk of it meets.
pub const MESSAGE_CACHE_BYTES = 1536 * 1024;
/// The indexes past those. Room of their own, so one long history, read
/// however often, takes none a short one needs.
pub const DEEP_CACHE_BYTES = 512 * 1024;
/// Some 960 chunks, about 4 MiB of history.
pub const SHORT_INDEXES = 64;
/// Slots each kind of read, a stream's and a history's, leaves the other.
pub const SLOTS_LEFT = 2;
/// Pinned entries may take the cache past its budget up to this many times
/// it. Past that a landing caches no more, and reads that need what it
/// dropped are refused retryable for `BACKOFF_MS` rather than read again.
pub const PINNED_BUDGET_TIMES = 4;
/// Indexes at this many times their cache's budget, only the reader whose
/// turn it is may have more read. The rest of `PINNED_BUDGET_TIMES` is its,
/// and the chunks', or readers with every index they need would find no room
/// for a chunk.
pub const INDEX_BUDGET_TIMES = PINNED_BUDGET_TIMES - 1;
/// How long a turn lasts, from when it is given: enough to read the indexes
/// of the longest history that fits.
pub const TURN_MS: u64 = 15_000;
/// How long a landed entry is kept for the reader that asked, if unserved.
pub const PIN_MS: u64 = 5_000;
/// After a blocked read or a term mismatch, how long reads are answered
/// blocked at once rather than read again.
pub const BACKOFF_MS: u64 = 250;
/// Windows one read lands for, and entries one drain reads in place for
/// their messages.
pub const MAX_WANTS = 16;

pub const Want = enum {
    /// Being read: hold the read, and make it again once woken.
    pending,
    /// Not in the durable log (below its first segment): the reader skips it.
    absent,
    /// Can't be read right now: the read is answered retryable at once,
    /// saying why (`DiskReads.want_block`).
    blocked,
};

const no_commit_limit: u64 = std.math.maxInt(u64);

pub const Damage = struct {
    ctx: *anyopaque,
    report: *const fn (ctx: *anyopaque, index: u64, cause: Cause) void,

    pub const Cause = enum {
        /// The segment is corrupt or doesn't hold the entry.
        corrupt,
        /// The disk failed past its grace.
        disk_failing,
        /// A permission denied past the disk's grace.
        permission,
    };
};

/// A disk-class failure with no other for this long since is a new one: its
/// grace starts again, as apply's does once a read gets through.
pub const DISK_QUIET_MS: u64 = 30_000;

/// Why a want was answered blocked.
pub const BlockReason = enum {
    /// A resource or IO failure reading the durable log.
    io,
    /// The cache is full of entries pinned for readers not yet served.
    full,
    /// What was read doesn't match the log's terms.
    mismatch,
    /// A committed entry neither a sealed segment nor the writer holds yet.
    unwritten,
};

/// What a reader wants landed: its stream (`router.nsNameKey` of its
/// namespace id and name), from an index, at most `limit` of that stream's
/// appends.
pub const Window = struct {
    stream: [12]u8,
    from: u64,
    limit: u32,
};

/// One message of a channel inbound: its place in it, plus one.
const MessageAt = struct { index: u64, part: u8 };

/// The messages readers ask of one entry: room for every place there is,
/// so none is dropped.
const Asked = struct {
    index: u64,
    parts: std.StaticBitSet(256) = .empty,
    /// Those that land in the deep cache.
    deep: std.StaticBitSet(256) = .empty,

    fn add(self: *Asked, p: Part) void {
        self.parts.set(p.part);
        if (p.deep) self.deep.set(p.part);
    }
};

const Part = struct { part: u8, deep: bool };

const Ask = union(enum) { window: Window, part: Part };

/// Of a run's history: an index of its chunks, or a chunk.
pub const MessageKind = enum { index, chunk };

const Cached = struct {
    payload: []u8,
    /// Zero once served, or never pinned.
    pinned_until_ms: u64,
    /// Its place in `Cache.order`.
    nth: u64,
};

/// Payloads read back, by `Key`, within a budget.
fn Cache(comptime Key: type) type {
    return struct {
        const Self = @This();

        map: std.AutoHashMapUnmanaged(Key, Cached) = .empty,
        /// In the order they were cached, oldest first, for eviction. One
        /// evicted and cached again has two places, only the last its own.
        order: std.ArrayListUnmanaged(Place) = .empty,
        order_head: usize = 0,
        placed: u64 = 0,
        bytes: usize = 0,
        budget: usize,
        /// Couldn't take an entry: reads needing this cache are answered
        /// blocked until then.
        full_until_ms: u64 = 0,
        turn: Turn = .{},

        const Place = struct { key: Key, nth: u64 };

        fn deinit(self: *Self, a: std.mem.Allocator) void {
            var it = self.map.valueIterator();
            while (it.next()) |v| a.free(v.payload);
            self.map.deinit(a);
            self.order.deinit(a);
        }

        /// Served: pinned until `pinned_until_ms` now, 0 for no longer.
        fn get(self: *Self, key: Key, pinned_until_ms: u64) ?[]const u8 {
            const c = self.map.getPtr(key) orelse return null;
            c.pinned_until_ms = pinned_until_ms;
            return c.payload;
        }

        /// `payload` copied in, pinned for its reader. False if pinned ones
        /// leave it no room.
        fn put(self: *Self, a: std.mem.Allocator, key: Key, payload: []const u8, now: u64) bool {
            if (self.map.getPtr(key)) |c| {
                c.pinned_until_ms = now + PIN_MS;
                return true;
            }
            if (self.bytes + payload.len > self.budget * PINNED_BUDGET_TIMES) {
                self.full_until_ms = now + BACKOFF_MS;
                return false;
            }
            const copy = a.dupe(u8, payload) catch return true;
            self.placed += 1;
            self.map.put(a, key, .{ .payload = copy, .pinned_until_ms = now + PIN_MS, .nth = self.placed }) catch {
                a.free(copy);
                return true;
            };
            self.order.append(a, .{ .key = key, .nth = self.placed }) catch {};
            self.bytes += copy.len;
            return true;
        }

        /// Back within the budget, oldest unpinned first.
        fn evict(self: *Self, a: std.mem.Allocator, now: u64) void {
            var i = self.order_head;
            while (self.bytes > self.budget and i < self.order.items.len) : (i += 1) {
                const c = self.at(self.order.items[i]) orelse continue;
                if (c.pinned_until_ms > now) continue;
                self.remove(a, self.order.items[i].key);
            }
            // The gone ones off the front of the order list.
            while (self.order_head < self.order.items.len and self.at(self.order.items[self.order_head]) == null) self.order_head += 1;
            // And the rest, once most are gone: one pinned at the front
            // would keep them all.
            if (self.order.items.len > 2 * @as(usize, self.map.count()) + 4096) {
                var kept: usize = 0;
                for (self.order.items[self.order_head..]) |place| if (self.at(place) != null) {
                    self.order.items[kept] = place;
                    kept += 1;
                };
                self.order.shrinkRetainingCapacity(kept);
                self.order_head = 0;
            }
        }

        /// Whether `reader` may have one more index read: at their bound,
        /// only in its turn, which it takes if no one has it.
        fn mayIndex(self: *Self, reader: u64, now: u64) bool {
            if (self.bytes < self.budget * INDEX_BUDGET_TIMES) return true;
            const t = &self.turn;
            if (now < t.until_ms) return t.reader == reader;
            // Not twice running, or one that asks often would always have it.
            if (t.reader == reader and now < t.until_ms + PIN_MS) return false;
            t.* = .{ .reader = reader, .until_ms = now + TURN_MS };
            return true;
        }

        /// Whether `reader`'s indexes stay pinned as it walks them: not at
        /// their bound in another's turn, which needs their room.
        fn keeps(self: *const Self, reader: u64, now: u64) bool {
            return self.bytes < self.budget * INDEX_BUDGET_TIMES or now >= self.turn.until_ms or self.turn.reader == reader;
        }

        fn bytesOf(self: *const Self, keys: []const Key) usize {
            var n: usize = 0;
            for (keys) |key| if (self.map.get(key)) |c| {
                n += c.payload.len;
            };
            return n;
        }

        /// What is cached at `place`, if that is still its own.
        fn at(self: *const Self, place: Place) ?Cached {
            const c = self.map.get(place.key) orelse return null;
            return if (c.nth == place.nth) c else null;
        }

        fn remove(self: *Self, a: std.mem.Allocator, key: Key) void {
            const kv = self.map.fetchRemove(key) orelse return;
            self.bytes -= kv.value.payload.len;
            a.free(kv.value.payload);
        }
    };
}

/// One walk of a run's history, from its newest index, for its `reader`.
const Walk = struct {
    reader: u64 = 0,
    at_ms: u64 = 0,
    /// The indexes it was served.
    indexes: std.ArrayListUnmanaged(MessageAt) = .empty,
};

/// The one reader that may have more indexes read while they are at their
/// bound. With none, readers that each hold a part of their indexes could
/// keep each other from the rest.
const Turn = struct { reader: u64 = 0, until_ms: u64 = 0 };

fn indexOf(key: anytype) u64 {
    return if (@TypeOf(key) == MessageAt) key.index else key;
}

const Slot = struct {
    read: bulk_io.SealedRead = .{},
    wants: [MAX_WANTS]Window = undefined,
    n_wants: usize = 0,
    /// Set on a read made for one entry's messages, which no window joins.
    asked: ?Asked = null,

    fn add(self: *Slot, w: Window) void {
        for (self.wants[0..self.n_wants]) |*have| {
            if (std.mem.eql(u8, &have.stream, &w.stream) and have.from <= w.from) {
                // Its appends past `have.from`, through the end of `w`,
                // counted as one per index between them. A channel inbound
                // holds up to 64 of a stream's appends at one index, so this
                // can fall short; the cost is an extra read for the rest,
                // never a record missed.
                const reach = w.from - have.from + w.limit;
                have.limit = @intCast(@min(@max(@as(u64, have.limit), reach), std.math.maxInt(u32)));
                return;
            }
        }
        if (self.n_wants == MAX_WANTS) return;
        self.wants[self.n_wants] = w;
        self.n_wants += 1;
    }
};

pub const DiskReads = struct {
    allocator: std.mem.Allocator,
    dl: *DurableLog,
    raft_log: *const RaftLog,
    bulk: ?*bulk_io.BulkIo = null,
    notify: ?bulk_io.Notify = null,
    slots: [SLOTS]Slot = @splat(.{}),
    entry_bufs: [SLOTS][]Entry = @splat(&.{}),
    arenas: [SLOTS][]u8 = @splat(&.{}),
    /// Windows to read in place at the next drain: entries still in the
    /// segment writer's buffer, or every read when there is no bulk thread.
    local: Slot = .{},
    /// Entries to read in place for their messages, as `local`'s windows
    /// are. One past `MAX_WANTS` isn't kept: every held read is made again
    /// after a drain.
    local_asked: [MAX_WANTS]Asked = undefined,
    n_local_asked: usize = 0,

    cache: Cache(u64) = .{ .budget = DEFAULT_CACHE_BYTES },
    messages: Cache(MessageAt) = .{ .budget = MESSAGE_CACHE_BYTES },
    deep: Cache(MessageAt) = .{ .budget = DEEP_CACHE_BYTES },
    short_indexes: usize = SHORT_INDEXES,
    walk: Walk = .{},

    /// The owning shard's thread, set as it starts (`setOwner`), and
    /// asserted by its reads and drains. Unset with a bulk thread attached,
    /// no thread is the owner yet; unset with none (unit tests), every
    /// caller is.
    owner: std.atomic.Value(u64) = .init(0),
    /// Indices that won't be read: not in the durable log, or damaged.
    /// Readers skip and count them, as before reads went to disk.
    gone: std.AutoHashMapUnmanaged(u64, void) = .empty,
    /// Messages an entry that reads back doesn't hold.
    gone_messages: std.AutoHashMapUnmanaged(MessageAt, void) = .empty,
    /// The in-place read's buffers, made once.
    local_entries: []Entry = &.{},
    /// The cut count when the in-place wants were queued.
    local_generation: u64 = 0,
    local_arena: []u8 = &.{},

    blocked_until_ms: u64 = 0,
    /// Why the shard-wide back-off was set.
    backoff_reason: BlockReason = .io,
    /// Why the last want answered blocked: read by the request that asked,
    /// before another want can change it.
    want_block: BlockReason = .io,
    /// When a disk-class block began, while it lasts. Past `disk_failing_ms`
    /// it is damage, as apply's is.
    disk_failing_since_ms: ?u64 = null,
    disk_failing_last_ms: u64 = 0,
    disk_failing_ms: u64 = 5 * 60 * 1000,
    /// The shard's commit index: nothing above it is cached, since a cut may
    /// still replace it.
    commit: *const u64 = &no_commit_limit,
    /// The shard found its data damaged: nothing more is read.
    stopped: bool = false,
    /// The shard's damage report, called on the owner's thread when its
    /// durable log can't give a committed entry back: corrupt or missing,
    /// or a disk failing past its grace.
    on_damage: ?Damage = null,
    /// Reads that came back blocked, results dropped for not matching the
    /// log, entries a full cache couldn't take, and indices found damaged.
    blocked_reads: u64 = 0,
    mismatches: u64 = 0,
    over_budget: u64 = 0,
    damaged: u64 = 0,
    /// Bulk reads made, for the reads-per-record figure.
    reads_made: u64 = 0,
    warned_ms: u64 = 0,
    /// Test seam: the clock.
    now_fn: *const fn () u64 = stdx.time.monotonicMs,

    pub fn init(allocator: std.mem.Allocator, dl: *DurableLog, raft_log: *const RaftLog) DiskReads {
        return .{ .allocator = allocator, .dl = dl, .raft_log = raft_log };
    }

    /// After the bulk thread has stopped: it may write into a queued read's
    /// buffers until then.
    pub fn deinit(self: *DiskReads) void {
        for (self.entry_bufs, self.arenas) |e, a| {
            if (e.len > 0) self.allocator.free(e);
            if (a.len > 0) self.allocator.free(a);
        }
        if (self.local_entries.len > 0) self.allocator.free(self.local_entries);
        if (self.local_arena.len > 0) self.allocator.free(self.local_arena);
        self.cache.deinit(self.allocator);
        self.messages.deinit(self.allocator);
        self.deep.deinit(self.allocator);
        self.walk.indexes.deinit(self.allocator);
        self.gone_messages.deinit(self.allocator);
        self.gone.deinit(self.allocator);
    }

    /// The calling thread owns this cache from now on.
    pub fn setOwner(self: *DiskReads) void {
        self.owner.store(threadId(), .release);
    }

    fn threadId() u64 {
        return @intCast(std.Thread.getCurrentId());
    }

    /// Whether the calling thread is the owning shard's.
    pub fn isOwner(self: *const DiskReads) bool {
        const o = self.owner.load(.acquire);
        if (o == 0) return self.bulk == null;
        return o == threadId();
    }

    /// The raw entry payload at `index`, as the warm store keeps it, and
    /// served: no longer pinned. Valid until the next `drain`. The owner's
    /// thread only.
    pub fn get(self: *DiskReads, index: u64) ?[]const u8 {
        std.debug.assert(self.isOwner());
        return self.cache.get(index, 0);
    }

    /// `reader` (a run) walks its history from its newest index: what it
    /// asks for until the next walk is its. Nothing the last one was served
    /// is in use: it may evict.
    pub fn beginWalk(self: *DiskReads, reader: u64) void {
        self.walk.reader = reader;
        self.walk.at_ms = self.now_fn();
        self.walk.indexes.clearRetainingCapacity();
        // A drain evicts too, but none comes while nothing is read: a reader
        // gone with the indexes at their bound would keep the rest out.
        for ([_]*Cache(MessageAt){ &self.messages, &self.deep }) |cache| {
            if (cache.bytes >= cache.budget * INDEX_BUDGET_TIMES) cache.evict(self.allocator, self.walk.at_ms);
        }
    }

    /// The walk is refused for room in `cache`: what it holds there is let
    /// go, and its turn there. In its turn it keeps both, the others then
    /// making room, unless its own indexes are what fill the cache: they
    /// would never fit.
    fn refuseFull(self: *DiskReads, cache: *Cache(MessageAt)) Want {
        const w = &self.walk;
        const in_turn = cache.turn.reader == w.reader and w.at_ms < cache.turn.until_ms;
        if (!in_turn or cache.bytesOf(w.indexes.items) >= cache.budget * PINNED_BUDGET_TIMES * 7 / 8) {
            for (w.indexes.items) |key| _ = cache.get(key, 0);
            if (in_turn) cache.turn.until_ms = w.at_ms;
        }
        self.want_block = .full;
        return .blocked;
    }

    /// Whether the walk's next index is past the first `short_indexes`.
    fn isDeep(self: *const DiskReads, kind: MessageKind) bool {
        return kind == .index and self.walk.indexes.items.len >= self.short_indexes;
    }

    /// The payload of message `part` (its place, plus one) of the channel
    /// inbound at `index`. Valid until the next `beginWalk` or `drain`. The
    /// owner's thread only. An `.index` stays
    /// pinned: every walk starts at the newest one, so its reader needs it
    /// again for each page and each wait.
    pub fn getMessage(self: *DiskReads, index: u64, part: u8, kind: MessageKind) ?[]const u8 {
        std.debug.assert(self.isOwner());
        const key: MessageAt = .{ .index = index, .part = part };
        if (kind == .chunk) return self.messages.get(key, 0);
        const w = &self.walk;
        // In either: an index goes deeper as its run grows.
        const payload = for ([_]*Cache(MessageAt){ &self.messages, &self.deep }) |cache| {
            if (cache.get(key, if (cache.keeps(w.reader, w.at_ms)) w.at_ms + PIN_MS else 0)) |p| break p;
        } else return null;
        w.indexes.append(self.allocator, key) catch {};
        return payload;
    }

    fn markGone(self: *DiskReads, index: u64) void {
        if (self.gone.count() >= MAX_GONE) self.gone.clearRetainingCapacity();
        self.gone.put(self.allocator, index, {}) catch {};
    }

    /// Ask for the entry at `index`, for a reader of window `w`. Never lands
    /// or evicts anything: a payload `get` returned stays valid.
    pub fn want(self: *DiskReads, index: u64, w: Window) Want {
        return self.ask(index, .{ .window = w });
    }

    /// Ask for message `part` of the entry at `index`, as `want` does.
    /// `absent` too when the entry holds no such message.
    pub fn wantMessage(self: *DiskReads, index: u64, part: u8, kind: MessageKind) Want {
        if (self.gone_messages.contains(.{ .index = index, .part = part })) return .absent;
        const deep = self.isDeep(kind);
        const cache = if (deep) &self.deep else &self.messages;
        if (kind == .index and !cache.mayIndex(self.walk.reader, self.walk.at_ms)) return self.refuseFull(cache);
        return self.ask(index, .{ .part = .{ .part = part, .deep = deep } });
    }

    fn ask(self: *DiskReads, index: u64, what: Ask) Want {
        std.debug.assert(self.isOwner());
        if (self.stopped) {
            self.want_block = .io;
            return .blocked;
        }
        if (self.gone.contains(index)) return .absent;
        const now = self.now_fn();
        if (now < self.blocked_until_ms) {
            self.want_block = self.backoff_reason;
            return .blocked;
        }
        // Only the reads a full cache would hold: the other's go on.
        switch (what) {
            .window => if (now < self.cache.full_until_ms) {
                self.want_block = .full;
                return .blocked;
            },
            .part => |p| {
                const cache = if (p.deep) &self.deep else &self.messages;
                if (now < cache.full_until_ms) return self.refuseFull(cache);
            },
        }
        for (&self.slots) |*s| {
            if (s.read.state.load(.acquire) == .idle) continue;
            switch (what) {
                .window => |w| if (s.asked == null and index >= s.read.start and index < s.read.start + s.read.entries.len) {
                    s.add(w);
                    return .pending;
                },
                .part => |part| if (s.asked) |*asked| if (asked.index == index) {
                    asked.add(part);
                    return .pending;
                },
            }
        }
        var path_buf: [bulk_io.MAX_PATH]u8 = undefined;
        const found = self.dl.sealedSource(index, &path_buf) catch return self.blocked(now, .io);
        const src = found orelse {
            // Not sealed: in the writer's buffer, read in place at the next
            // drain, or not in the durable log at all.
            const wr = self.dl.writer;
            const last = if (wr.entry_count > 0) wr.last_index else (self.dl.lastSealedIndex() catch return self.blocked(now, .io));
            if (index > last) {
                // A committed entry the writer didn't buffer (the shard has
                // stopped taking writes and said so): retryable, not skipped,
                // and only this read is refused.
                self.warn(now, "a stream entry at index {d} is in neither a sealed segment nor the segment writer's buffer; holding reads of it", .{index});
                self.want_block = .unwritten;
                return .blocked;
            }
            // The active segment is read here, as the buffer is.
            if (self.dl.activeHolds(index) catch return self.blocked(now, .io)) return self.inPlace(index, what);
            if (wr.entry_count == 0 or index < wr.first_index) return .absent;
            return self.inPlace(index, what);
        };
        const bulk = self.bulk orelse return self.inPlace(index, what);
        const i = self.freeSlot(what) orelse return .pending;
        if (!self.ensureBuffers(i)) return self.blocked(now, .io);
        const slot = &self.slots[i];
        slot.n_wants = 0;
        slot.asked = null;
        const n: usize = switch (what) {
            .window => |w| blk: {
                slot.add(.{ .stream = w.stream, .from = index, .limit = w.limit });
                break :blk @intCast(@min(src.limit, READ_ENTRIES));
            },
            .part => |part| blk: {
                slot.asked = .{ .index = index };
                slot.asked.?.add(part);
                break :blk 1;
            },
        };
        slot.read = .{
            .path_len = src.path.len,
            .start = index,
            // Keys the bulk thread's file cache: a cut rewrites a file under
            // its own name. Only committed entries are asked for, which no
            // cut reaches; the term check below covers the rest.
            .generation = self.dl.truncations,
            .entries = self.entry_bufs[i][0..n],
            .arena = self.arenas[i],
            .notify = self.notify,
        };
        @memcpy(slot.read.path[0..src.path.len], src.path);
        slot.read.state.store(.queued, .release);
        if (!bulk.submit(&slot.read, .stream)) {
            slot.read.state.store(.idle, .release);
            return self.blocked(now, .io);
        }
        self.reads_made += 1;
        return .pending;
    }

    fn inPlace(self: *DiskReads, index: u64, what: Ask) Want {
        if (self.local.n_wants == 0 and self.n_local_asked == 0) self.local_generation = self.dl.truncations;
        switch (what) {
            .window => |w| self.local.add(.{ .stream = w.stream, .from = index, .limit = w.limit }),
            .part => |part| {
                const have = self.local_asked[0..self.n_local_asked];
                const one = for (have) |*one| {
                    if (one.index == index) break one;
                } else if (have.len < MAX_WANTS) blk: {
                    self.n_local_asked += 1;
                    self.local_asked[have.len] = .{ .index = index };
                    break :blk &self.local_asked[have.len];
                } else null;
                if (one) |o| o.add(part);
            },
        }
        if (self.notify) |n| n.done(n.ctx);
        return .pending;
    }

    /// A blocked answer for the whole shard's cold reads, for `BACKOFF_MS`.
    fn blocked(self: *DiskReads, now: u64, why: BlockReason) Want {
        self.blocked_until_ms = now + BACKOFF_MS;
        self.backoff_reason = why;
        self.want_block = why;
        return .blocked;
    }

    /// The log was cut after `after_index`: what was cached or found gone
    /// above it may be replaced, so it goes. A read made before the cut is
    /// dropped when it lands (`drain`).
    pub fn cutHook(ctx: *anyopaque, after_index: u64) void {
        const self: *DiskReads = @ptrCast(@alignCast(ctx));
        self.onTruncate(after_index);
    }

    /// On the thread that cuts the log: the owner's, or boot's before it
    /// starts.
    pub fn onTruncate(self: *DiskReads, after_index: u64) void {
        // In-place reads queued above the cut would read nothing there, and
        // nothing is no damage: the readers ask again.
        var kept: usize = 0;
        for (self.local.wants[0..self.local.n_wants]) |w| if (w.from <= after_index) {
            self.local.wants[kept] = w;
            kept += 1;
        };
        self.local.n_wants = kept;
        kept = 0;
        for (self.local_asked[0..self.n_local_asked]) |one| if (one.index <= after_index) {
            self.local_asked[kept] = one;
            kept += 1;
        };
        self.n_local_asked = kept;
        self.forget(u64, &self.cache, &self.gone, after_index);
        self.forget(MessageAt, &self.messages, &self.gone_messages, after_index);
        self.forget(MessageAt, &self.deep, &self.gone_messages, after_index);
    }

    /// What `cache` and `gone` hold above `after_index`, dropped.
    fn forget(self: *DiskReads, comptime Key: type, cache: *Cache(Key), gone: *std.AutoHashMapUnmanaged(Key, void), after_index: u64) void {
        var drop: std.ArrayListUnmanaged(Key) = .empty;
        defer drop.deinit(self.allocator);
        var it = cache.map.keyIterator();
        while (it.next()) |k| if (indexOf(k.*) > after_index) drop.append(self.allocator, k.*) catch {};
        for (drop.items) |k| cache.remove(self.allocator, k);
        drop.clearRetainingCapacity();
        var g = gone.keyIterator();
        while (g.next()) |k| if (indexOf(k.*) > after_index) drop.append(self.allocator, k.*) catch {};
        for (drop.items) |k| _ = gone.remove(k);
    }

    fn damage(self: *DiskReads, index: u64, cause: Damage.Cause) void {
        self.markGone(index);
        if (self.on_damage) |d| d.report(d.ctx, index, cause);
    }

    /// Land every finished read, and make the in-place ones. True when any
    /// landed or came back, so held reads are made again. Called between
    /// requests: it may evict.
    pub fn drain(self: *DiskReads) bool {
        std.debug.assert(self.isOwner());
        var any = false;
        // Room first, then once more after: never a walk per message.
        self.evictMessages();
        defer self.evictMessages();
        for (&self.slots) |*s| {
            if (s.read.state.load(.acquire) != .done) continue;
            if (s.read.generation != self.dl.truncations) {
                // Made before a cut: nothing in it is trusted.
                s.n_wants = 0;
                s.read.state.store(.idle, .release);
                any = true;
                continue;
            }
            const r = s.read.result;
            if (self.readBack(s.read.start, r.count, r.blocked, r.disk_failing, r.permission)) {
                if (s.asked) |asked| self.landMessages(&s.read.entries[0], asked) else self.land(s.read.entries[0..r.count], s.wants[0..s.n_wants]);
            }
            s.n_wants = 0;
            s.read.state.store(.idle, .release);
            any = true;
        }
        if (self.local.n_wants > 0 or self.n_local_asked > 0) {
            const wants = self.local.wants;
            const n = self.local.n_wants;
            self.local.n_wants = 0;
            const asked = self.local_asked;
            const n_asked = self.n_local_asked;
            self.n_local_asked = 0;
            // Queued before a cut: asked again rather than read, so a read
            // that finds nothing is only ever damage under the log it asked.
            if (self.local_generation == self.dl.truncations) {
                for (wants[0..n]) |w| if (self.readInPlace(w.from, READ_ENTRIES)) |got| self.land(got, &.{w});
                for (asked[0..n_asked]) |one| if (self.readInPlace(one.index, 1)) |got| self.landMessages(&got[0], one);
            }
            any = true;
        }
        return any;
    }

    fn evictMessages(self: *DiskReads) void {
        const now = self.now_fn();
        self.messages.evict(self.allocator, now);
        self.deep.evict(self.allocator, now);
    }

    /// Read in place, outside the lock: it may open a file, and other
    /// shards' jobs copy under it.
    fn readInPlace(self: *DiskReads, index: u64, most: usize) ?[]const Entry {
        if (self.local_entries.len == 0) self.local_entries = self.allocator.alloc(Entry, READ_ENTRIES) catch &.{};
        if (self.local_arena.len == 0) self.local_arena = self.allocator.alloc(u8, READ_BYTES) catch &.{};
        if (self.local_entries.len == 0 or self.local_arena.len == 0) {
            _ = self.blocked(self.now_fn(), .io);
            return null;
        }
        const r = self.dl.readRange(index, self.local_entries[0..most], self.local_arena);
        return if (self.readBack(index, r.count, r.blocked, r.disk_failing, r.permission)) self.local_entries[0..r.count] else null;
    }

    /// Whether a read from `start` brought its first entry back. One that
    /// couldn't be made backs the reads off; one that found nothing there,
    /// or a disk failing past its grace, is damage.
    fn readBack(self: *DiskReads, start: u64, count: usize, blocked_read: bool, disk_failing: bool, permission: bool) bool {
        const now = self.now_fn();
        if (blocked_read) {
            self.blocked_reads += 1;
            _ = self.blocked(now, .io);
            if (!disk_failing) {
                self.disk_failing_since_ms = null;
                return false;
            }
            // A failing disk: retried, but past its grace it is damage, as
            // a committed entry apply can't read is. One with none other for
            // a while is a new failure, whose grace starts now.
            if (now -| self.disk_failing_last_ms >= DISK_QUIET_MS) self.disk_failing_since_ms = null;
            self.disk_failing_last_ms = now;
            const since = self.disk_failing_since_ms orelse now;
            self.disk_failing_since_ms = since;
            if (now -| since >= self.disk_failing_ms) {
                self.damaged += 1;
                self.damage(start, if (permission) .permission else .disk_failing);
            } else if (permission) {
                self.warn(now, "a stream read from the durable log was refused: permission denied on a segment; fix the file's permissions", .{});
            } else self.warn(now, "a stream read from the durable log failed; the disk may be failing", .{});
            return false;
        }
        self.disk_failing_since_ms = null;
        if (count == 0) {
            // Not blocked, and not even its first entry: the segment holding
            // a committed entry is corrupt or missing it. Damage to the log,
            // reported as boot and apply report it; never read again.
            self.damaged += 1;
            self.damage(start, .corrupt);
            return false;
        }
        return true;
    }

    /// Whether an entry read back may be served: committed, and the log's
    /// own. One `damaged` besides is damage to what the log holds, reported
    /// as boot and apply report it, and never read again.
    fn trusted(self: *DiskReads, e: *const Entry, damaged: bool, now: u64) bool {
        // Above commit a cut may still replace it.
        if (e.header.index > self.commit.*) return false;
        if (self.raft_log.entryTerm(e.header.index) != e.header.term) {
            self.mismatches += 1;
            _ = self.blocked(now, .mismatch);
            self.warn(now, "a stream entry read from the durable log at index {d} doesn't match the log's term; holding and reading it again", .{e.header.index});
            return false;
        }
        if (damaged) {
            self.damaged += 1;
            self.damage(e.header.index, .corrupt);
            return false;
        }
        return true;
    }

    /// The messages `asked` of `e`, and no others, into their cache. One it
    /// doesn't hold is never asked for again.
    fn landMessages(self: *DiskReads, e: *const Entry, asked: Asked) void {
        const now = self.now_fn();
        var diag: schema.Diagnostic = .{};
        const is_inbound = e.header.entry_type == @backingInt(entry_mod.EntryType.channel_inbound);
        const inbound: ?ce.Inbound.Value = if (is_inbound) ce.Inbound.decodeAll(e.payload, &diag) catch null else null;
        if (!self.trusted(e, is_inbound and inbound == null, now)) return;
        var left = asked.parts;
        if (inbound) |in| {
            var it = in.messages.iterator();
            var part: usize = 1;
            while (it.next() catch null) |m| : (part += 1) {
                if (part >= left.capacity()) break;
                if (!left.isSet(part)) continue;
                left.unset(part);
                const into = if (asked.deep.isSet(part)) &self.deep else &self.messages;
                if (!into.put(self.allocator, .{ .index = e.header.index, .part = @intCast(part) }, m.payload, now)) self.over_budget += 1;
            }
        }
        var missing = left.iterator(.{});
        while (missing.next()) |part| {
            if (self.gone_messages.count() >= MAX_GONE) self.gone_messages.clearRetainingCapacity();
            self.gone_messages.put(self.allocator, .{ .index = e.header.index, .part = @intCast(part) }, {}) catch {};
        }
    }

    fn land(self: *DiskReads, entries: []const Entry, wants: []const Window) void {
        const now = self.now_fn();
        // Room first, then once more after: never a walk per entry.
        self.cache.evict(self.allocator, now);
        var taken: [MAX_WANTS]u32 = @splat(0);
        for (entries) |*e| {
            // A stream's appends: its own entries, and the messages a
            // channel inbound carries to it, each counted as one. One of
            // those two kinds that doesn't decode is checked as a wanted
            // one is, and then is damage.
            const of = Appends.of(e);
            const damaged = if (of) |_| false else |_| true;
            var wanted = damaged;
            if (of catch null) |found| {
                var appends = found;
                while (appends.next()) |stream| {
                    for (wants, 0..) |w, k| {
                        if (!std.mem.eql(u8, &w.stream, &stream) or e.header.index < w.from or taken[k] >= w.limit) continue;
                        taken[k] += 1;
                        wanted = true;
                    }
                }
            }
            if (!wanted) continue;
            if (!self.trusted(e, damaged, now)) continue;
            if (!self.cache.put(self.allocator, e.header.index, e.payload, now)) self.over_budget += 1;
        }
        self.cache.evict(self.allocator, now);
    }

    fn warn(self: *DiskReads, now: u64, comptime fmt: []const u8, args: anytype) void {
        if (self.warned_ms != 0 and now -| self.warned_ms < 10_000) return;
        self.warned_ms = now;
        log.warn(fmt, args);
    }

    /// None while `what`'s kind has all but the other's `SLOTS_LEFT`.
    fn freeSlot(self: *DiskReads, what: Ask) ?usize {
        var free: ?usize = null;
        var same: usize = 0;
        for (&self.slots, 0..) |*s, i| {
            if (s.read.state.load(.acquire) == .idle) {
                if (free == null) free = i;
            } else if ((s.asked != null) == (what == .part)) same += 1;
        }
        return if (same < SLOTS - SLOTS_LEFT) free else null;
    }

    fn ensureBuffers(self: *DiskReads, i: usize) bool {
        if (self.entry_bufs[i].len == 0) {
            self.entry_bufs[i] = self.allocator.alloc(Entry, READ_ENTRIES) catch return false;
        }
        if (self.arenas[i].len == 0) {
            self.arenas[i] = self.allocator.alloc(u8, READ_BYTES) catch return false;
        }
        return true;
    }
};

/// The streams an entry appends to, one per append it holds: a
/// `stream_append` holds one, a `channel_inbound` one per `stream_append`
/// message it carries.
const Appends = struct {
    single: ?[12]u8,
    messages: ?MessageIterator,

    const MessageIterator = @TypeOf(@as(ce.Messages.Value, undefined).iterator());

    /// Null for an entry that holds no appends; `Damaged` for one of the two
    /// kinds that do whose payload doesn't decode.
    fn of(e: *const Entry) error{Damaged}!?Appends {
        if (e.header.entry_type == @backingInt(entry_mod.EntryType.stream_append)) {
            const cmd = entry_mod.CommandPayload.deserialize(e.payload) orelse return error.Damaged;
            return .{ .single = router.nsNameKey(cmd.namespace_id, cmd.key), .messages = null };
        }
        if (e.header.entry_type != @backingInt(entry_mod.EntryType.channel_inbound)) return null;
        var diag: schema.Diagnostic = .{};
        const inbound = ce.Inbound.decodeAll(e.payload, &diag) catch return error.Damaged;
        return .{ .single = null, .messages = inbound.messages.iterator() };
    }

    fn next(self: *Appends) ?[12]u8 {
        if (self.single) |s| {
            self.single = null;
            return s;
        }
        // Every stream append a message carries counts toward a want's
        // limit, even one its receiver refused, which no record locates:
        // at worst a read lands a little short and reads again.
        const it = &(self.messages orelse return null);
        while (it.next() catch return null) |m| {
            if (m.entry_type != @backingInt(entry_mod.EntryType.stream_append)) continue;
            const cmd = entry_mod.CommandPayload.deserialize(m.payload) orelse continue;
            return router.nsNameKey(cmd.namespace_id, cmd.key);
        }
        return null;
    }
};

// ═══════════════════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════════════════

const testing = std.testing;
const SegmentWriter = @import("../storage/ual/writer.zig").SegmentWriter;

/// A stream append to `stream` in the default namespace.
fn appendEntry(buf: []u8, index: u64, term: u64, stream: []const u8, value: []const u8) Entry {
    const cmd: entry_mod.CommandPayload = .{ .namespace_id = .default, .key_length = @intCast(stream.len), .value_length = @intCast(value.len), .key = stream, .value = value };
    const n = cmd.serialize(buf).?;
    var e = entry_mod.buildEntry(.stream_append, 0, term, index, index * 1000, buf[0..n]);
    e.header.crc32c = e.computeCrc();
    return e;
}

fn keyOf(stream: []const u8) [12]u8 {
    return router.nsNameKey(.default, stream);
}

/// Entries 1-6, alternating streams "a" and "b" (a at odd indices), sealed
/// in one segment, or left in the writer's buffer; and a Raft log holding
/// them, at `term_of_3` for index 3.
const Fixture = struct {
    tmp: testing.TmpDir,
    path: []const u8,
    writer: SegmentWriter,
    dl: DurableLog,
    raft_log: RaftLog,

    fn init(self: *Fixture, term_of_3: u64, sealed: bool) !void {
        self.tmp = testing.tmpDir(.{});
        const real = try stdx.fs.dirRealpathAlloc(self.tmp.dir, testing.allocator, ".");
        defer testing.allocator.free(real);
        self.path = try std.fmt.allocPrint(testing.allocator, "{s}/segs", .{real});
        try stdx.fs.makePath(self.path);
        self.writer = SegmentWriter.init(testing.allocator, 0);
        self.dl = try DurableLog.init(testing.allocator, &self.writer, self.path);
        // Sealed segments, one per flush, as the bulk thread reads them.
        self.dl.max_segment_bytes = 1;
        self.raft_log = try RaftLog.init(testing.allocator, 4096);
        for (1..7) |i| {
            var buf: [64]u8 = undefined;
            const stream: []const u8 = if (i % 2 == 1) "a" else "b";
            const e = appendEntry(&buf, i, 1, stream, "value");
            try self.writer.addEntry(&e);
            var mine_buf: [64]u8 = undefined;
            var mine = appendEntry(&mine_buf, i, if (i == 3) term_of_3 else 1, stream, "value");
            _ = try self.raft_log.append(&mine);
        }
        if (sealed) try self.dl.flush(6);
    }

    fn deinit(self: *Fixture) void {
        self.raft_log.deinit();
        self.dl.deinit();
        self.writer.deinit();
        testing.allocator.free(self.path);
        self.tmp.cleanup();
    }
};

const Done = struct {
    count: std.atomic.Value(u32) = .init(0),
    fn done(ctx: *anyopaque) void {
        const self: *Done = @ptrCast(@alignCast(ctx));
        _ = self.count.fetchAdd(1, .release);
    }
    fn waitFor(self: *Done, n: u32) !void {
        var tries: usize = 0;
        while (self.count.load(.acquire) < n) : (tries += 1) {
            if (tries == 2000) return error.NeverDone;
            stdx.time.sleep(std.time.ns_per_ms);
        }
    }
};

const Clock = struct {
    var now: u64 = 1_000;
    fn get() u64 {
        return now;
    }
};

test "stream disk reads: one read lands a reader's whole window, its stream's entries only, and only at drain" {
    var f: Fixture = undefined;
    try f.init(1, true);
    defer f.deinit();
    var d = DiskReads.init(testing.allocator, &f.dl, &f.raft_log);
    defer d.deinit();
    var bulk = try bulk_io.BulkIo.init(testing.allocator);
    defer bulk.deinit();
    try bulk.start();
    var done: Done = .{};
    d.bulk = &bulk;
    d.notify = .{ .ctx = &done, .done = Done.done };
    d.setOwner();

    const a: Window = .{ .stream = keyOf("a"), .from = 1, .limit = 10 };
    try testing.expectEqual(Want.pending, d.want(1, a));
    // Asked again inside the read in flight: no second read.
    try testing.expectEqual(Want.pending, d.want(3, a));
    try done.waitFor(1);
    // Back, but not landed until drain, whatever is asked meanwhile: a
    // request's payloads are never evicted under it.
    try testing.expectEqual(Want.pending, d.want(5, a));
    try testing.expectEqual(@as(u32, 0), d.cache.map.count());
    try testing.expect(d.get(1) == null);
    try testing.expect(d.drain());
    try testing.expect(d.get(1) != null and d.get(3) != null and d.get(5) != null);
    // The other stream's entries were in the run, and weren't cached.
    try testing.expect(d.get(2) == null and d.get(4) == null);
    try testing.expectEqual(@as(u64, 1), d.reads_made);
}

test "stream disk reads: entries still in the writer's buffer are read in place at drain" {
    var f: Fixture = undefined;
    try f.init(1, false);
    defer f.deinit();
    var d = DiskReads.init(testing.allocator, &f.dl, &f.raft_log);
    defer d.deinit();
    const a: Window = .{ .stream = keyOf("a"), .from = 1, .limit = 10 };
    try testing.expectEqual(Want.pending, d.want(1, a));
    try testing.expect(d.get(1) == null);
    try testing.expect(d.drain());
    try testing.expect(d.get(1) != null and d.get(5) != null);
    try testing.expectEqual(@as(u64, 0), d.reads_made);
    // Past the writer and every segment: a committed entry neither holds,
    // held and retried, never skipped as absent.
    try testing.expectEqual(Want.blocked, d.want(9, a));
}

test "stream disk reads: an entry whose term isn't the log's is not cached, and reads back off" {
    Clock.now = 1_000;
    var f: Fixture = undefined;
    try f.init(4, true);
    defer f.deinit();
    var d = DiskReads.init(testing.allocator, &f.dl, &f.raft_log);
    defer d.deinit();
    d.now_fn = Clock.get;
    const a: Window = .{ .stream = keyOf("a"), .from = 1, .limit = 10 };
    try testing.expectEqual(Want.pending, d.want(1, a));
    _ = d.drain();
    try testing.expect(d.get(3) == null);
    try testing.expectEqual(@as(u64, 1), d.mismatches);
    // Answered blocked at once while backing off, not read again.
    try testing.expectEqual(Want.blocked, d.want(3, a));
    Clock.now += BACKOFF_MS;
    try testing.expectEqual(Want.pending, d.want(3, a));
}

test "stream disk reads: a landed entry stays pinned for its reader until served, then may be evicted" {
    Clock.now = 1_000;
    var f: Fixture = undefined;
    try f.init(1, true);
    defer f.deinit();
    var d = DiskReads.init(testing.allocator, &f.dl, &f.raft_log);
    defer d.deinit();
    d.now_fn = Clock.get;
    // Each entry is 16 bytes: a's three are past the budget, under its cap.
    d.cache.budget = 40;
    try testing.expectEqual(Want.pending, d.want(1, .{ .stream = keyOf("a"), .from = 1, .limit = 10 }));
    _ = d.drain();
    // Over its budget, but pinned: all three of a's kept.
    try testing.expect(d.cache.map.contains(1) and d.cache.map.contains(3) and d.cache.map.contains(5));
    // b's landing can't evict them while pinned.
    try testing.expectEqual(Want.pending, d.want(2, .{ .stream = keyOf("b"), .from = 2, .limit = 10 }));
    _ = d.drain();
    try testing.expect(d.cache.map.contains(1) and d.cache.map.contains(3));
    // Served, 1 is no longer pinned, and the next landing may evict it.
    _ = d.get(1);
    Clock.now += 1;
    try testing.expectEqual(Want.pending, d.want(4, .{ .stream = keyOf("b"), .from = 4, .limit = 1 }));
    _ = d.drain();
    try testing.expect(!d.cache.map.contains(1));
    // Unserved ones are released after PIN_MS.
    Clock.now += PIN_MS;
    try testing.expectEqual(Want.pending, d.want(6, .{ .stream = keyOf("b"), .from = 6, .limit = 1 }));
    _ = d.drain();
    try testing.expect(!d.cache.map.contains(3));
}

/// Records the damage a test's reads report.
const Reported = struct {
    index: ?u64 = null,
    disk_failing: bool = false,
    fn hook(self: *Reported) Damage {
        return .{ .ctx = self, .report = report };
    }
    fn report(ctx: *anyopaque, index: u64, cause: Damage.Cause) void {
        const self: *Reported = @ptrCast(@alignCast(ctx));
        self.index = index;
        self.disk_failing = cause != .corrupt;
    }
};

test "stream disk reads: a corrupt segment is damage, reported once, never read again" {
    var f: Fixture = undefined;
    try f.init(1, true);
    defer f.deinit();
    // One byte flipped in the sealed segment's data.
    const seg = (try f.dl.segments())[0].path;
    const bytes = try stdx.fs.readFileAlloc(testing.allocator, seg, 1 << 20);
    defer testing.allocator.free(bytes);
    bytes[bytes.len - 8] ^= 0xff;
    {
        const file = try stdx.fs.createFile(seg, .{});
        defer stdx.fs.closeFile(file);
        try stdx.fs.writeAll(file, bytes);
    }
    var d = DiskReads.init(testing.allocator, &f.dl, &f.raft_log);
    defer d.deinit();
    var reported: Reported = .{};
    d.on_damage = reported.hook();
    const a: Window = .{ .stream = keyOf("a"), .from = 1, .limit = 10 };
    try testing.expectEqual(Want.pending, d.want(1, a));
    _ = d.drain();
    // Damage to the log, reported to the shard, as boot and apply report it.
    try testing.expectEqual(@as(?u64, 1), reported.index);
    try testing.expect(!reported.disk_failing);
    // Never read again, nor held.
    try testing.expectEqual(Want.absent, d.want(1, a));
    try testing.expect(!d.drain());
    try testing.expect(d.gone.contains(1));
}

test "stream disk reads: an entry as large as the log takes lands, not taken as damaged" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const real = try stdx.fs.dirRealpathAlloc(tmp.dir, testing.allocator, ".");
    defer testing.allocator.free(real);
    const path = try std.fmt.allocPrint(testing.allocator, "{s}/segs", .{real});
    defer testing.allocator.free(path);
    try stdx.fs.makePath(path);
    var writer = SegmentWriter.init(testing.allocator, 0);
    defer writer.deinit();
    var dl = try DurableLog.init(testing.allocator, &writer, path);
    defer dl.deinit();
    dl.max_segment_bytes = 1;
    var raft_log = try RaftLog.init(testing.allocator, 4 << 20);
    defer raft_log.deinit();

    const limits = @import("../protocol/limits.zig");
    const value = try testing.allocator.alloc(u8, limits.MAX_LOG_ENTRY_PAYLOAD - entry_mod.COMMAND_PREFIX_SIZE - 1);
    defer testing.allocator.free(value);
    @memset(value, 'v');
    const buf = try testing.allocator.alloc(u8, limits.MAX_LOG_ENTRY_PAYLOAD);
    defer testing.allocator.free(buf);
    const e = appendEntry(buf, 1, 1, "a", value);
    try testing.expect(e.payload.len > 1024 * 1024);
    try writer.addEntry(&e);
    var mine = e;
    _ = try raft_log.append(&mine);
    try dl.flush(1);

    var d = DiskReads.init(testing.allocator, &dl, &raft_log);
    defer d.deinit();
    try testing.expectEqual(Want.pending, d.want(1, .{ .stream = keyOf("a"), .from = 1, .limit = 1 }));
    _ = d.drain();
    try testing.expectEqual(@as(u64, 0), d.damaged);
    try testing.expectEqual(e.payload.len, d.get(1).?.len);
}

test "stream disk reads: a disk failing past its grace is damage; before it, reads are retried" {
    Clock.now = 1_000;
    var f: Fixture = undefined;
    try f.init(1, true);
    defer f.deinit();
    var d = DiskReads.init(testing.allocator, &f.dl, &f.raft_log);
    defer d.deinit();
    d.now_fn = Clock.get;
    d.disk_failing_ms = 10_000;
    var reported: Reported = .{};
    d.on_damage = reported.hook();
    f.dl.test_open_error = error.InputOutput;
    const a: Window = .{ .stream = keyOf("a"), .from = 1, .limit = 10 };
    try testing.expectEqual(Want.pending, d.want(1, a));
    _ = d.drain();
    try testing.expect(reported.index == null);
    try testing.expectEqual(Want.blocked, d.want(1, a));
    try testing.expectEqual(BlockReason.io, d.want_block);
    // Still failing past the grace: damage.
    Clock.now += 10_000;
    try testing.expectEqual(Want.pending, d.want(1, a));
    _ = d.drain();
    try testing.expectEqual(@as(?u64, 1), reported.index);
    try testing.expect(reported.disk_failing);
}

test "stream disk reads: nothing above the commit index is cached, and a cut drops what was above it" {
    var f: Fixture = undefined;
    try f.init(1, true);
    defer f.deinit();
    var d = DiskReads.init(testing.allocator, &f.dl, &f.raft_log);
    defer d.deinit();
    var commit: u64 = 3;
    d.commit = &commit;
    const a: Window = .{ .stream = keyOf("a"), .from = 1, .limit = 10 };
    try testing.expectEqual(Want.pending, d.want(1, a));
    _ = d.drain();
    try testing.expect(d.get(1) != null and d.get(3) != null);
    // 5 isn't committed: a cut may still replace it.
    try testing.expect(d.get(5) == null);
    // Committed, then cut after 2 (as a deposed node's log is): what was
    // cached above it goes, so its replacement is never served stale.
    commit = 6;
    try testing.expectEqual(Want.pending, d.want(5, a));
    _ = d.drain();
    try testing.expect(d.get(5) != null);
    f.dl.on_cut = .{ .ctx = &d, .after = DiskReads.cutHook };
    try f.dl.truncateAfter(2);
    try testing.expect(d.get(1) != null);
    try testing.expect(d.get(3) == null and d.get(5) == null);
}

test "stream disk reads: with a bulk thread and no owner set, no thread owns it; without one, every caller does" {
    var f: Fixture = undefined;
    try f.init(1, true);
    defer f.deinit();
    var d = DiskReads.init(testing.allocator, &f.dl, &f.raft_log);
    defer d.deinit();
    try testing.expect(d.isOwner());
    var bulk = try bulk_io.BulkIo.init(testing.allocator);
    defer bulk.deinit();
    d.bulk = &bulk;
    // A shard that hasn't started: another shard's job must take the copy path.
    try testing.expect(!d.isOwner());
    d.setOwner();
    try testing.expect(d.isOwner());
}

test "stream disk reads: a window asked inside a read in flight widens it to reach that window's end" {
    var f: Fixture = undefined;
    try f.init(1, true);
    defer f.deinit();
    var d = DiskReads.init(testing.allocator, &f.dl, &f.raft_log);
    defer d.deinit();
    var bulk = try bulk_io.BulkIo.init(testing.allocator);
    defer bulk.deinit();
    var done: Done = .{};
    d.bulk = &bulk;
    d.notify = .{ .ctx = &done, .done = Done.done };
    d.setOwner();
    // Queued, not read yet: the thread isn't running.
    try testing.expectEqual(Want.pending, d.want(1, .{ .stream = keyOf("a"), .from = 1, .limit = 1 }));
    // A reader of a's next append asks inside it: the read lands both.
    try testing.expectEqual(Want.pending, d.want(3, .{ .stream = keyOf("a"), .from = 3, .limit = 1 }));
    try bulk.start();
    try done.waitFor(1);
    _ = d.drain();
    try testing.expect(d.get(1) != null);
    try testing.expect(d.get(3) != null);
}

test "stream disk reads: a bulk read made before a cut is dropped when it lands, never taken as damage" {
    var f: Fixture = undefined;
    try f.init(1, true);
    defer f.deinit();
    var d = DiskReads.init(testing.allocator, &f.dl, &f.raft_log);
    defer d.deinit();
    f.dl.on_cut = .{ .ctx = &d, .after = DiskReads.cutHook };
    var bulk = try bulk_io.BulkIo.init(testing.allocator);
    defer bulk.deinit();
    var done: Done = .{};
    d.bulk = &bulk;
    d.notify = .{ .ctx = &done, .done = Done.done };
    d.setOwner();
    var reported: Reported = .{};
    d.on_damage = reported.hook();
    // Queued for 5, then the log is cut after 2: the segment is rewritten
    // without it, so the read finds nothing there.
    try testing.expectEqual(Want.pending, d.want(5, .{ .stream = keyOf("a"), .from = 5, .limit = 1 }));
    try f.dl.truncateAfter(2);
    try bulk.start();
    try done.waitFor(1);
    _ = d.drain();
    try testing.expect(reported.index == null);
    try testing.expectEqual(@as(u64, 0), d.damaged);
}

test "stream disk reads: an in-place read queued before a cut below it is dropped, never taken as damage" {
    var f: Fixture = undefined;
    try f.init(1, false);
    defer f.deinit();
    var d = DiskReads.init(testing.allocator, &f.dl, &f.raft_log);
    defer d.deinit();
    f.dl.on_cut = .{ .ctx = &d, .after = DiskReads.cutHook };
    var reported: Reported = .{};
    d.on_damage = reported.hook();
    // Queued for 5 in the writer's buffer, then the log is cut after 2.
    try testing.expectEqual(Want.pending, d.want(5, .{ .stream = keyOf("a"), .from = 5, .limit = 1 }));
    try f.dl.truncateAfter(2);
    _ = d.drain();
    try testing.expect(reported.index == null);
    try testing.expectEqual(@as(u64, 0), d.damaged);
}

test "stream disk reads: a disk failure after a quiet spell starts its grace again" {
    Clock.now = 1_000;
    var f: Fixture = undefined;
    try f.init(1, true);
    defer f.deinit();
    var d = DiskReads.init(testing.allocator, &f.dl, &f.raft_log);
    defer d.deinit();
    d.now_fn = Clock.get;
    d.disk_failing_ms = 10_000;
    var reported: Reported = .{};
    d.on_damage = reported.hook();
    f.dl.test_open_error = error.InputOutput;
    const a: Window = .{ .stream = keyOf("a"), .from = 1, .limit = 10 };
    try testing.expectEqual(Want.pending, d.want(1, a));
    _ = d.drain();
    // An hour of nothing, then one more: a new failure, not one an hour long.
    Clock.now += 60 * 60 * 1000;
    try testing.expectEqual(Want.pending, d.want(1, a));
    _ = d.drain();
    try testing.expect(reported.index == null);
}

test "stream disk reads: a window across a sealed segment and the active one reads the sealed part on the bulk thread, the active part in place" {
    var f: Fixture = undefined;
    try f.init(1, false);
    defer f.deinit();
    // 1-3 sealed, 4-6 in the active segment.
    f.writer.truncateAfter(3);
    try f.dl.flush(3);
    f.dl.max_segment_bytes = 1 << 20;
    for (4..7) |i| {
        var buf: [64]u8 = undefined;
        const e = appendEntry(&buf, i, 1, if (i % 2 == 1) "a" else "b", "value");
        try f.writer.addEntry(&e);
    }
    try f.dl.flush(6);
    try testing.expect(try f.dl.activeHolds(5));
    var d = DiskReads.init(testing.allocator, &f.dl, &f.raft_log);
    defer d.deinit();
    var bulk = try bulk_io.BulkIo.init(testing.allocator);
    defer bulk.deinit();
    try bulk.start();
    var done: Done = .{};
    d.bulk = &bulk;
    d.notify = .{ .ctx = &done, .done = Done.done };
    d.setOwner();

    const a: Window = .{ .stream = keyOf("a"), .from = 1, .limit = 10 };
    try testing.expectEqual(Want.pending, d.want(1, a));
    try done.waitFor(1);
    try testing.expect(d.drain());
    try testing.expect(d.get(1) != null and d.get(3) != null);
    try testing.expectEqual(@as(u64, 1), d.reads_made);
    // Past the sealed segment: the active one, read here at drain, not
    // taken for absent and not handed to the bulk thread.
    try testing.expectEqual(Want.pending, d.want(5, a));
    try testing.expect(d.drain());
    try testing.expect(d.get(5) != null);
    try testing.expectEqual(@as(u64, 1), d.reads_made);
}

/// An inbound at `index` carrying a stream append to each of `streams`, and
/// one message that isn't an append.
fn inboundEntry(buf: []u8, index: u64, streams: []const []const u8) !Entry {
    var mb: [2048]u8 = undefined;
    var w: schema.Writer = .{ .buf = &mb };
    for (streams) |name| {
        var cb: [128]u8 = undefined;
        const cmd = entry_mod.buildCommandEntry(.stream_append, 0, 1, 1, 0, .default, name, "value", &cb).?;
        try ce.Message.encode(&w, .{ .slot = 0, .entry_type = @backingInt(entry_mod.EntryType.stream_append), .layout_epoch = 0, .flags = 0, .origin_kind = TEST_USER, .origin_ns = TEST_DEFAULT_NS, .payload = cmd.payload });
    }
    try ce.Message.encode(&w, .{ .slot = 0, .entry_type = @backingInt(entry_mod.EntryType.kv_put), .layout_epoch = 0, .flags = 0, .origin_kind = TEST_USER, .origin_ns = TEST_DEFAULT_NS, .payload = "not an append" });
    const payload = try ce.Inbound.encodeInto(buf[512..], .{ .from = 0, .lane = 0, .first_seq = 1, .messages = .{ .bytes = w.written(), .count = @intCast(streams.len + 1) } });
    var e = entry_mod.buildEntry(.channel_inbound, 0, 1, index, index * 1000, payload);
    e.header.crc32c = e.computeCrc();
    return e;
}

test "stream disk reads: an inbound names each stream it appends to, one per append; one that doesn't decode is damaged" {
    var buf: [4096]u8 = undefined;
    const e = try inboundEntry(&buf, 1, &.{ "a", "b", "a" });
    var appends = (try Appends.of(&e)).?;
    try testing.expectEqualSlices(u8, &keyOf("a"), &appends.next().?);
    try testing.expectEqualSlices(u8, &keyOf("b"), &appends.next().?);
    try testing.expectEqualSlices(u8, &keyOf("a"), &appends.next().?);
    try testing.expect(appends.next() == null);
    // Not an append or an inbound: nothing to read.
    var kb: [64]u8 = undefined;
    const kv = entry_mod.buildEntry(.kv_put, 0, 1, 2, 0, kb[0..4]);
    try testing.expect((try Appends.of(&kv)) == null);
    // An inbound cut short.
    var cut = e;
    cut.payload = e.payload[0 .. e.payload.len - 3];
    try testing.expectError(error.Damaged, Appends.of(&cut));
}

test "stream disk reads: a landing counts each append in an inbound toward a want, and reports one that doesn't decode as damage" {
    var f: Fixture = undefined;
    try f.init(1, true);
    defer f.deinit();
    var d = DiskReads.init(testing.allocator, &f.dl, &f.raft_log);
    defer d.deinit();
    d.setOwner();
    var b1: [4096]u8 = undefined;
    var b2: [4096]u8 = undefined;
    var b3: [4096]u8 = undefined;
    var entries = [_]Entry{
        try inboundEntry(&b1, 1, &.{ "a", "b", "a" }),
        try inboundEntry(&b2, 2, &.{"a"}),
        try inboundEntry(&b3, 3, &.{"a"}),
    };
    // Index 3 cut short: damaged.
    entries[2].payload = entries[2].payload[0 .. entries[2].payload.len - 3];
    // Two of "a"'s appends: both in the first inbound, so the second isn't taken.
    const a: Window = .{ .stream = keyOf("a"), .from = 1, .limit = 2 };
    d.land(&entries, &.{a});
    try testing.expect(d.get(1) != null);
    try testing.expect(d.get(2) == null);
    try testing.expect(d.get(3) == null);
    try testing.expectEqual(Want.absent, d.want(3, a));
    try testing.expectEqual(@as(u64, 1), d.damaged);
}

/// A test message's origin: the default namespace's user.
const TEST_USER: u8 = @backingInt(@import("../contract/view.zig").Origin.Kind.user);
const TEST_DEFAULT_NS: u32 = @import("../namespace/table.zig").DEFAULT.int();

/// Entries 1 to `n`, each an inbound carrying `"<index>-<part>"` as its
/// messages 1 and 2, sealed in one segment or left in the writer's buffer.
const Inbounds = struct {
    f: Fixture,

    fn init(self: *Inbounds, n: u64, sealed: bool) !void {
        self.f.tmp = testing.tmpDir(.{});
        const real = try stdx.fs.dirRealpathAlloc(self.f.tmp.dir, testing.allocator, ".");
        defer testing.allocator.free(real);
        self.f.path = try std.fmt.allocPrint(testing.allocator, "{s}/segs", .{real});
        try stdx.fs.makePath(self.f.path);
        self.f.writer = SegmentWriter.init(testing.allocator, 0);
        self.f.dl = try DurableLog.init(testing.allocator, &self.f.writer, self.f.path);
        self.f.dl.max_segment_bytes = 1;
        self.f.raft_log = try RaftLog.init(testing.allocator, 64 * 1024);
        for (1..n + 1) |i| {
            var mb: [256]u8 = undefined;
            var w: schema.Writer = .{ .buf = &mb };
            for (1..3) |part| {
                var tb: [16]u8 = undefined;
                try ce.Message.encode(&w, .{ .slot = 0, .entry_type = 0, .layout_epoch = 0, .flags = 0, .origin_kind = TEST_USER, .origin_ns = TEST_DEFAULT_NS, .payload = try std.fmt.bufPrint(&tb, "{d}-{d}", .{ i, part }) });
            }
            var buf: [512]u8 = undefined;
            const payload = try ce.Inbound.encodeInto(&buf, .{ .from = 0, .lane = 2, .first_seq = 1, .messages = .{ .bytes = w.written(), .count = 2 } });
            var e = entry_mod.buildEntry(.channel_inbound, 0, 1, i, i * 1000, payload);
            e.header.crc32c = e.computeCrc();
            try self.f.writer.addEntry(&e);
            _ = try self.f.raft_log.append(&e);
        }
        if (sealed) try self.f.dl.flush(n);
    }
};

test "stream disk reads: two messages of one entry asked for at once land from one read, and nothing else of it" {
    var in: Inbounds = undefined;
    try in.init(3, true);
    defer in.f.deinit();
    var d = DiskReads.init(testing.allocator, &in.f.dl, &in.f.raft_log);
    defer d.deinit();
    var bulk = try bulk_io.BulkIo.init(testing.allocator);
    defer bulk.deinit();
    var done: Done = .{};
    d.bulk = &bulk;
    d.notify = .{ .ctx = &done, .done = Done.done };
    d.setOwner();
    // Queued, the thread not running. A stream's window over the entry is
    // a read of its own, and neither takes the other's place.
    try testing.expectEqual(Want.pending, d.want(1, .{ .stream = keyOf("a"), .from = 1, .limit = 1 }));
    try testing.expectEqual(Want.pending, d.wantMessage(2, 2, .chunk));
    try testing.expectEqual(Want.pending, d.wantMessage(2, 1, .chunk));
    try testing.expectEqual(Want.pending, d.want(2, .{ .stream = keyOf("a"), .from = 2, .limit = 1 }));
    // A place the entry has no message at, and one no message can be at.
    try testing.expectEqual(Want.pending, d.wantMessage(2, 3, .chunk));
    try testing.expectEqual(Want.pending, d.wantMessage(2, 0, .chunk));
    try testing.expectEqual(@as(u64, 2), d.reads_made);
    try bulk.start();
    defer bulk.stop();
    try done.waitFor(2);
    _ = d.drain();
    try testing.expectEqualStrings("2-1", d.getMessage(2, 1, .chunk).?);
    try testing.expectEqualStrings("2-2", d.getMessage(2, 2, .chunk).?);
    try testing.expectEqual(@as(usize, 6), d.messages.bytes);
    try testing.expectEqual(@as(u32, 0), d.cache.map.count());
    // Not there, said once and for all, never read again.
    try testing.expectEqual(Want.absent, d.wantMessage(2, 3, .chunk));
    try testing.expectEqual(Want.absent, d.wantMessage(2, 0, .chunk));
    // The slot's next read has none of the last one's.
    try testing.expectEqual(Want.pending, d.wantMessage(3, 2, .chunk));
    try done.waitFor(3);
    _ = d.drain();
    try testing.expectEqualStrings("3-2", d.getMessage(3, 2, .chunk).?);
    try testing.expect(d.getMessage(3, 1, .chunk) == null);
}

test "stream disk reads: messages asked for in the writer's buffer land from sixteen entries a drain, the rest asked again" {
    var in: Inbounds = undefined;
    try in.init(30, false);
    defer in.f.deinit();
    var d = DiskReads.init(testing.allocator, &in.f.dl, &in.f.raft_log);
    defer d.deinit();
    for (1..31) |i| for (1..3) |part| try testing.expectEqual(Want.pending, d.wantMessage(i, @intCast(part), .chunk));
    try testing.expect(d.drain());
    try testing.expectEqual(@as(u32, 2 * MAX_WANTS), d.messages.map.count());
    for (1..31) |i| for (1..3) |part| if (d.getMessage(i, @intCast(part), .chunk) == null) try testing.expectEqual(Want.pending, d.wantMessage(i, @intCast(part), .chunk));
    try testing.expect(d.drain());
    try testing.expectEqual(@as(u32, 60), d.messages.map.count());
}

test "stream disk reads: a stream's reads filling their cache neither evict nor hold back messages" {
    Clock.now = 1_000;
    var f: Fixture = undefined;
    try f.init(1, true);
    defer f.deinit();
    var d = DiskReads.init(testing.allocator, &f.dl, &f.raft_log);
    defer d.deinit();
    d.now_fn = Clock.get;
    try testing.expect(d.messages.put(testing.allocator, .{ .index = 9, .part = 1 }, "held", Clock.now));
    _ = d.getMessage(9, 1, .chunk);
    // No room for any entry: the stream's reads are held back.
    d.cache.budget = 1;
    const a: Window = .{ .stream = keyOf("a"), .from = 1, .limit = 10 };
    try testing.expectEqual(Want.pending, d.want(1, a));
    _ = d.drain();
    try testing.expectEqual(Want.blocked, d.want(1, a));
    try testing.expectEqual(BlockReason.full, d.want_block);
    try testing.expect(d.getMessage(9, 1, .chunk) != null);
    try testing.expectEqual(Want.pending, d.wantMessage(1, 1, .chunk));
    // As for how long any held-back read is.
    Clock.now += BACKOFF_MS;
    try testing.expectEqual(Want.pending, d.want(1, a));
}

test "stream disk reads: a stream's read after a message's, in the same slot, lands its records" {
    var f: Fixture = undefined;
    try f.init(1, true);
    defer f.deinit();
    var d = DiskReads.init(testing.allocator, &f.dl, &f.raft_log);
    defer d.deinit();
    var bulk = try bulk_io.BulkIo.init(testing.allocator);
    defer bulk.deinit();
    var done: Done = .{};
    d.bulk = &bulk;
    d.notify = .{ .ctx = &done, .done = Done.done };
    d.setOwner();
    try bulk.start();
    defer bulk.stop();
    try testing.expectEqual(Want.pending, d.wantMessage(1, 1, .chunk));
    try done.waitFor(1);
    _ = d.drain();
    try testing.expectEqual(Want.absent, d.wantMessage(1, 1, .chunk));
    const a: Window = .{ .stream = keyOf("a"), .from = 1, .limit = 10 };
    try testing.expectEqual(Want.pending, d.want(1, a));
    try done.waitFor(2);
    _ = d.drain();
    try testing.expect(d.cache.map.count() > 0);
}

test "stream disk reads: messages and windows each leave the other two slots" {
    for ([_]bool{ true, false }) |messages_first| {
        var in: Inbounds = undefined;
        try in.init(20, true);
        defer in.f.deinit();
        var d = DiskReads.init(testing.allocator, &in.f.dl, &in.f.raft_log);
        defer d.deinit();
        var bulk = try bulk_io.BulkIo.init(testing.allocator);
        defer bulk.deinit();
        var done: Done = .{};
        d.bulk = &bulk;
        d.notify = .{ .ctx = &done, .done = Done.done };
        d.setOwner();
        // Queued, the thread not running: none finishes. The highest first:
        // a window's read runs on from its entry, and would hold the rest.
        for ([_]bool{ messages_first, !messages_first }) |messages| for (0..10) |i| {
            const index: u64 = if (messages) i + 1 else 20 - i;
            try testing.expectEqual(Want.pending, if (messages) d.wantMessage(index, 1, .chunk) else d.want(index, .{ .stream = keyOf("a"), .from = index, .limit = 1 }));
        };
        var of_messages: usize = 0;
        var of_windows: usize = 0;
        for (&d.slots) |*slot| {
            if (slot.read.state.load(.acquire) == .idle) continue;
            if (slot.asked != null) of_messages += 1 else of_windows += 1;
        }
        try testing.expectEqual(@as(usize, if (messages_first) SLOTS - SLOTS_LEFT else SLOTS_LEFT), of_messages);
        try testing.expectEqual(@as(usize, if (messages_first) SLOTS_LEFT else SLOTS - SLOTS_LEFT), of_windows);
        try bulk.start();
        defer bulk.stop();
        try done.waitFor(SLOTS);
        _ = d.drain();
    }
}

test "stream disk reads: an entry evicted and cached again goes after those cached before it came back" {
    var c: Cache(u64) = .{ .budget = 3 };
    defer c.deinit(testing.allocator);
    // The first stays pinned, so the next one's old place stays too.
    try testing.expect(c.put(testing.allocator, 0, "x", PIN_MS));
    for ([_]u64{ 1, 2, 3 }) |i| try testing.expect(c.put(testing.allocator, i, "x", 0));
    c.evict(testing.allocator, PIN_MS);
    try testing.expect(!c.map.contains(1));
    try testing.expect(c.put(testing.allocator, 1, "x", 0));
    c.evict(testing.allocator, PIN_MS);
    try testing.expect(c.map.contains(0) and c.map.contains(1) and c.map.contains(3) and !c.map.contains(2));
}

test "stream disk reads: with the indexes at their bound, one reader has the turn for its length, however it asks, then another" {
    Clock.now = 1_000;
    var f: Fixture = undefined;
    try f.init(1, true);
    defer f.deinit();
    var d = DiskReads.init(testing.allocator, &f.dl, &f.raft_log);
    defer d.deinit();
    d.now_fn = Clock.get;
    d.messages.budget = 1;
    try testing.expect(d.messages.put(testing.allocator, .{ .index = 9, .part = 1 }, "ful", Clock.now + 10 * TURN_MS));
    const asks = struct {
        fn ask(dr: *DiskReads, reader: u64) Want {
            dr.beginWalk(reader);
            return dr.wantMessage(1, 1, .index);
        }
    }.ask;
    for (0..3) |_| {
        Clock.now += 1;
        try testing.expectEqual(Want.pending, asks(&d, 1));
        Clock.now += TURN_MS / 4;
        try testing.expectEqual(Want.blocked, asks(&d, 2));
        try testing.expectEqual(BlockReason.full, d.want_block);
    }
    // Not the same one again at once, even with no other asking.
    Clock.now += TURN_MS / 4;
    try testing.expectEqual(Want.blocked, asks(&d, 1));
    try testing.expectEqual(Want.pending, asks(&d, 2));
    try testing.expectEqual(Want.blocked, asks(&d, 1));
    // Refused for room others hold, it keeps its turn.
    d.messages.full_until_ms = Clock.now + 1;
    try testing.expectEqual(Want.blocked, asks(&d, 2));
    Clock.now += 1;
    try testing.expectEqual(Want.pending, asks(&d, 2));
    // For room its own indexes take, it has had it.
    d.messages.full_until_ms = Clock.now + 1;
    d.beginWalk(2);
    _ = d.getMessage(9, 1, .index);
    try testing.expect(d.messages.put(testing.allocator, .{ .index = 8, .part = 1 }, "l", Clock.now));
    _ = d.getMessage(8, 1, .index);
    try testing.expectEqual(Want.blocked, d.wantMessage(1, 1, .index));
    // And lets them go.
    for ([_]u64{ 8, 9 }) |i| try testing.expectEqual(@as(u64, 0), d.messages.map.get(.{ .index = i, .part = 1 }).?.pinned_until_ms);
    try testing.expect(d.messages.turn.until_ms <= Clock.now);
}

test "stream disk reads: a reader refused for a chunk's room keeps its turn, and its indexes, in the deep cache" {
    Clock.now = 1_000;
    var f: Fixture = undefined;
    try f.init(1, true);
    defer f.deinit();
    var d = DiskReads.init(testing.allocator, &f.dl, &f.raft_log);
    defer d.deinit();
    d.now_fn = Clock.get;
    d.short_indexes = 0;
    d.deep.budget = 1;
    try testing.expect(d.deep.put(testing.allocator, .{ .index = 9, .part = 1 }, "full", Clock.now));
    d.beginWalk(1);
    _ = d.getMessage(9, 1, .index);
    try testing.expectEqual(Want.pending, d.wantMessage(1, 1, .index));
    d.messages.full_until_ms = Clock.now + 1;
    d.beginWalk(1);
    _ = d.getMessage(9, 1, .index);
    try testing.expectEqual(Want.blocked, d.wantMessage(1, 2, .chunk));
    try testing.expect(d.deep.map.get(.{ .index = 9, .part = 1 }).?.pinned_until_ms > Clock.now);
    try testing.expectEqual(Want.pending, d.wantMessage(1, 1, .index));
}

test "stream disk reads: the room of a reader that is gone, its turn not over, is free once its pins are, with no read landing" {
    Clock.now = 1_000;
    var f: Fixture = undefined;
    try f.init(1, true);
    defer f.deinit();
    var d = DiskReads.init(testing.allocator, &f.dl, &f.raft_log);
    defer d.deinit();
    d.now_fn = Clock.get;
    d.messages.budget = 1;
    try testing.expect(d.messages.put(testing.allocator, .{ .index = 9, .part = 1 }, "ful", Clock.now));
    d.beginWalk(1);
    try testing.expectEqual(Want.pending, d.wantMessage(1, 1, .index));
    Clock.now += PIN_MS - 1;
    d.beginWalk(2);
    try testing.expectEqual(Want.blocked, d.wantMessage(1, 1, .index));
    Clock.now += 1;
    try testing.expect(Clock.now < d.messages.turn.until_ms);
    d.beginWalk(2);
    try testing.expectEqual(Want.pending, d.wantMessage(1, 1, .index));
}

test "stream disk reads: the order list stays in step with the cache while its oldest stays pinned" {
    var c: Cache(u64) = .{ .budget = 4 };
    defer c.deinit(testing.allocator);
    for (0..20_000) |i| {
        try testing.expect(c.put(testing.allocator, i, "x", 0));
        _ = c.get(0, PIN_MS * 2);
        c.evict(testing.allocator, PIN_MS);
        try testing.expect(c.order.items.len <= 2 * @as(usize, c.map.count()) + 4096);
    }
    try testing.expect(c.map.contains(0) and c.map.contains(19_999));
}

test "stream disk reads: a message asked for, then cut from the log, is dropped, never taken as damage" {
    for ([_]bool{ true, false }) |sealed| {
        var in: Inbounds = undefined;
        try in.init(6, sealed);
        defer in.f.deinit();
        var d = DiskReads.init(testing.allocator, &in.f.dl, &in.f.raft_log);
        defer d.deinit();
        in.f.dl.on_cut = .{ .ctx = &d, .after = DiskReads.cutHook };
        var bulk = try bulk_io.BulkIo.init(testing.allocator);
        defer bulk.deinit();
        var done: Done = .{};
        d.bulk = &bulk;
        d.notify = .{ .ctx = &done, .done = Done.done };
        d.setOwner();
        var reported: Reported = .{};
        d.on_damage = reported.hook();
        // Landed before the cut, above and below it.
        try testing.expect(d.messages.put(testing.allocator, .{ .index = 2, .part = 2 }, "2-2", 0));
        try testing.expect(d.messages.put(testing.allocator, .{ .index = 4, .part = 1 }, "4-1", 0));
        try testing.expect(d.deep.put(testing.allocator, .{ .index = 2, .part = 1 }, "2-1", 0));
        try testing.expect(d.deep.put(testing.allocator, .{ .index = 4, .part = 2 }, "4-2", 0));
        try testing.expectEqual(Want.pending, d.wantMessage(5, 1, .chunk));
        try testing.expectEqual(Want.pending, d.wantMessage(2, 1, .chunk));
        try in.f.dl.truncateAfter(2);
        try testing.expect(d.deep.map.count() == 1 and d.deep.map.contains(.{ .index = 2, .part = 1 }));
        try bulk.start();
        defer bulk.stop();
        try done.waitFor(2);
        _ = d.drain();
        try testing.expect(d.getMessage(5, 1, .chunk) == null and d.getMessage(4, 1, .chunk) == null);
        try testing.expect(d.getMessage(2, 2, .chunk) != null);
        try testing.expect(reported.index == null);
        try testing.expectEqual(@as(u64, 0), d.damaged);
        // What the cut left is read when asked again.
        if (d.getMessage(2, 1, .chunk) == null) {
            try testing.expectEqual(Want.pending, d.wantMessage(2, 1, .chunk));
            try done.waitFor(3);
            _ = d.drain();
        }
        try testing.expectEqualStrings("2-1", d.getMessage(2, 1, .chunk).?);
    }
}
