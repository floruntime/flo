//! Raft Log — backed by the Unified Append Log (UAL)
//!
//! Wraps the UAL to provide Raft-specific semantics:
//! - Monotonic index/term tracking
//! - `truncateAfter()` for log conflict resolution
//! - A run-length term index for log-matching even after ring eviction
//! - `lastIndex()` / `lastTerm()` for election and replication
//!
//! The UAL is the Raft log — there is no separate WAL. Entries carry
//! term and index in their headers. The Raft log layer adds truncation,
//! term lookup, and index management on top.

const std = @import("std");
const stdx = @import("stdx");
const Allocator = std.mem.Allocator;
const entry_mod = @import("../storage/ual/entry.zig");
const ual_mod = @import("../storage/ual/ual.zig");

const Entry = entry_mod.Entry;
const EntryType = entry_mod.EntryType;
const UAL = ual_mod.UAL;

// ═══════════════════════════════════════════════════════════════════════════════
// RaftLog
// ═══════════════════════════════════════════════════════════════════════════════

/// One run of consecutive indices sharing a term: `[first_index, next.first_index)`.
pub const TermRun = struct {
    first_index: u64,
    term: u64,
};

/// What a read below the ring came to: how many entries were copied, and
/// whether the source was blocked — it could not be read now — rather than
/// out of entries. A blocked read is retried; it is never a hole.
/// `disk_failing` marks a block whose cause may be the disk, so a caller that
/// has waited long enough can give up and damage rather than wait forever.
/// `pending` says the read was started elsewhere and the caller should ask
/// again once woken; it is never a hole either.
pub const CatchUpResult = struct { count: usize = 0, blocked: bool = false, disk_failing: bool = false, permission: bool = false, pending: bool = false };

/// Where an entry the ring no longer holds can still be read from: the
/// durable log in production, the simulated disk under VOPR. Reads are
/// contiguous from `start`, payloads packed into `arena`; the count may be
/// short of `buf.len` when the source's run ends, never with a gap.
pub const CatchUpSource = struct {
    ctx: *anyopaque,
    read_range: *const fn (ctx: *anyopaque, start: u64, buf: []Entry, arena: []u8) CatchUpResult,
    /// The same read for a leader replicating to a peer, which may answer
    /// `pending` rather than wait on the disk. Null reads in place.
    read_range_async: ?*const fn (ctx: *anyopaque, start: u64, buf: []Entry, arena: []u8) CatchUpResult = null,
};

/// One entry read for the apply loop: found, genuinely not there (a hole,
/// which is damage), or blocked (read it again later). A blocked read reports
/// whether the disk may be failing, which bounds how long the caller waits.
pub const ApplyRead = union(enum) { found: Entry, absent, blocked: struct { disk_failing: bool, permission: bool = false } };

pub const RaftLog = struct {
    ual: UAL,
    allocator: Allocator,

    /// Answers reads below the ring. Null means the ring is all there is,
    /// which is only true in unit tests.
    catch_up: ?CatchUpSource,

    /// Fired after a truncation so the durable log drops the same suffix.
    on_truncate_ctx: ?*anyopaque,
    on_truncate: ?*const fn (ctx: *anyopaque, after_index: u64) void,

    /// Logical bounds — may differ from UAL physical bounds after truncation.
    last_idx: u64,
    first_idx: u64,
    /// Index of the latest `raft_config` entry in the log, 0 when none is
    /// (or the latest was truncated away, when the owner falls back to the
    /// committed membership it remembers).
    last_config_index: u64 = 0,
    /// The stamp of the last entry: what the next leader-side stamp must
    /// exceed. After a truncation it is read back from the new last entry;
    /// if that has left the ring it stays where it was, higher, which keeps
    /// stamps rising.
    last_stamp: u64 = 0,

    /// Term index, run-length encoded and ascending by `first_index`. Terms
    /// change per election, not per entry, so this stays a few dozen runs for
    /// a log of any length. Survives ring eviction so log-matching works for
    /// entries only a segment still holds.
    term_runs: std.ArrayListUnmanaged(TermRun),

    /// The snapshot this log continues from, 0 for none: entries at or below
    /// it are not in the ring and never will be. The durable log may still
    /// hold them, and reads of them go there.
    snapshot_index: u64,
    snapshot_term: u64,

    // ── Construction ────────────────────────────────────────────────────

    pub fn init(allocator: Allocator, capacity: usize) !RaftLog {
        var ual = try UAL.init(allocator, capacity, 0);
        errdefer ual.deinit();

        return .{
            .ual = ual,
            .allocator = allocator,
            .catch_up = null,
            .on_truncate_ctx = null,
            .on_truncate = null,
            .last_idx = 0,
            .first_idx = 0,
            .term_runs = .empty,
            .snapshot_index = 0,
            .snapshot_term = 0,
        };
    }

    pub fn deinit(self: *RaftLog) void {
        self.term_runs.deinit(self.allocator);
        self.ual.deinit();
    }

    // ── Append ──────────────────────────────────────────────────────────

    /// Append an entry to the log. The entry's index must equal
    /// `lastIndex() + 1`. Returns the assigned index.
    pub fn append(self: *RaftLog, e: *const Entry) !u64 {
        if (e.header.index != self.lastIndex() + 1) return error.IndexGap;

        // Extend the term index first: a failed run allocation must not leave
        // an entry in the ring that `entryTerm` cannot answer for.
        const runs = self.term_runs.items;
        if (runs.len == 0 or runs[runs.len - 1].term != e.header.term) {
            try self.term_runs.append(self.allocator, .{ .first_index = e.header.index, .term = e.header.term });
        }
        errdefer self.trimRunsAbove(e.header.index - 1);

        const idx = try self.ual.append(e);

        if (self.first_idx == 0) {
            self.first_idx = idx;
        }
        self.last_idx = idx;
        if (e.header.entry_type == @backingInt(EntryType.raft_config)) self.last_config_index = idx;
        self.last_stamp = e.header.timestamp_ns;

        return idx;
    }

    // ── Read ────────────────────────────────────────────────────────────

    /// Get an entry by index. Returns null if not in the hot ring.
    pub fn getEntry(self: *const RaftLog, index: u64) ?Entry {
        if (index > self.last_idx or index < self.first_idx) return null;
        return self.ual.read(index);
    }

    /// Get an entry with copy (handles wrap-around in ring buffer), falling
    /// back to the catch-up source when the ring has evicted it, or never
    /// held it: an index a snapshot covers.
    pub fn getEntryCopy(self: *const RaftLog, index: u64, payload_buf: []u8) ?Entry {
        const covered = self.belowSnapshot(index);
        if (!covered) {
            if (index > self.last_idx or index < self.first_idx) return null;
            if (self.ual.readCopy(index, payload_buf)) |e| return e;
        }
        const src = self.catch_up orelse return null;
        var one: [1]Entry = undefined;
        if (src.read_range(src.ctx, index, &one, payload_buf).count != 1) return null;
        if (covered and (one[0].header.index != index or self.entryTerm(index) != one[0].header.term)) return null;
        return one[0];
    }

    /// Whether a snapshot covers `index`, so only the durable log can hold
    /// its entry.
    fn belowSnapshot(self: *const RaftLog, index: u64) bool {
        return index > 0 and index <= self.snapshot_index;
    }

    /// Read one entry for the apply loop, telling a hole from a blocked read.
    /// `getEntryCopy` folds both into null; the apply loop must not, because a
    /// hole is damage and a blocked read is retried.
    pub fn readForApply(self: *RaftLog, index: u64, payload_buf: []u8) ApplyRead {
        if (index > self.last_idx or index < self.first_idx) return .absent;
        if (self.ual.readCopy(index, payload_buf)) |e| return .{ .found = e };
        const src = self.catch_up orelse return .absent;
        var one: [1]Entry = undefined;
        const r = src.read_range(src.ctx, index, &one, payload_buf);
        if (r.blocked) return .{ .blocked = .{ .disk_failing = r.disk_failing, .permission = r.permission } };
        if (r.count != 1) return .absent;
        return .{ .found = one[0] };
    }

    /// `readForApply` for an index a snapshot covers, which the ring never
    /// held. `.found` only when the durable log's entry there is this log's,
    /// index and term; `.absent` otherwise, which a caller may take for
    /// damage: `payload_buf` must hold the largest entry, or one that doesn't
    /// fit reads as absent too.
    pub fn readCovered(self: *RaftLog, index: u64, payload_buf: []u8) ApplyRead {
        std.debug.assert(self.belowSnapshot(index));
        const src = self.catch_up orelse return .absent;
        var one: [1]Entry = undefined;
        const r = src.read_range(src.ctx, index, &one, payload_buf);
        if (r.blocked) return .{ .blocked = .{ .disk_failing = r.disk_failing, .permission = r.permission } };
        if (r.count != 1 or one[0].header.index != index or self.entryTerm(index) != one[0].header.term) return .absent;
        return .{ .found = one[0] };
    }

    /// Get the term for a given index. Answered from the term index (survives
    /// eviction), or the snapshot term at the snapshot index.
    pub fn entryTerm(self: *const RaftLog, index: u64) ?u64 {
        if (index == 0) return @as(u64, 0);
        if (index == self.snapshot_index) return self.snapshot_term;
        if (index > self.lastIndex()) return null;
        return self.runTerm(index);
    }

    /// Read a range of entries starting from `start_index`.
    /// Returns the number of entries written to `buf`. Payloads are copied into
    /// `payload_arena` (wrap-safe), so the returned entries outlive ring writes
    /// and no boundary-wrapping entry is silently skipped — a gap in a
    /// replication batch would diverge followers.
    ///
    /// What a range read came to: how many entries, and whether a below-ring
    /// read was blocked (so the replication path can back off rather than
    /// re-read every tick) rather than folding the block into a zero count.
    pub const RangeRead = struct {
        count: usize,
        blocked: bool = false,
        pending: bool = false,
        /// Blocked because what was read doesn't match this log's terms.
        stale: bool = false,
    };

    /// Below the ring the catch-up source answers, bounded to this log's
    /// tip so a stale durable tail can never be handed out as live entries.
    pub fn getRange(self: *const RaftLog, start_index: u64, buf: []Entry, payload_arena: []u8) usize {
        return self.getRangeBlocking(start_index, buf, payload_arena).count;
    }

    /// `getRange`, keeping the blocked signal: the leader's catch-up read of a
    /// peer's entries can fail for "not now" (a resource or IO failure reading
    /// below the ring), and the caller backs off instead of spinning.
    pub fn getRangeBlocking(self: *const RaftLog, start_index: u64, buf: []Entry, payload_arena: []u8) RangeRead {
        if (start_index > self.lastIndex()) return .{ .count = 0 };
        // readRangeCopy uses an exclusive upper bound, so add 1
        const end_exclusive = @min(start_index + buf.len, self.lastIndex() + 1);
        const covered = self.belowSnapshot(start_index);
        if (!covered) {
            if (start_index < self.first_idx) return .{ .count = 0 };
            const from_ring = self.ual.readRangeCopy(start_index, end_exclusive, buf, payload_arena);
            if (from_ring > 0) return .{ .count = from_ring };
        }
        // Nothing drops the durable log below a snapshot, so a follower
        // behind one is fed from disk. With no durable log to read there is
        // none to send, as below the start of any log: never an assert, the
        // index can be a peer's.
        const src = self.catch_up orelse return .{ .count = 0 };
        // A blocked source returns no entries, as a partial read does; the
        // leader sends what it has and the catch-up resumes after a back-off.
        const read = src.read_range_async orelse src.read_range;
        const r = read(src.ctx, start_index, buf[0..@intCast(end_exclusive - start_index)], payload_arena);
        if (r.pending) return .{ .count = 0, .pending = true };
        // Read elsewhere, it may predate a truncation: only entries this log
        // still holds, term for term, are sent. A first entry that doesn't
        // match is blocked, so the caller backs off and reads it again: if
        // disk and the term index disagree for good, that is said, not spun.
        var n: usize = 0;
        while (n < r.count) : (n += 1) {
            const e = buf[n];
            if (e.header.index != start_index + n or self.entryTerm(e.header.index) != e.header.term) break;
        }
        if (n == 0 and r.count > 0) return .{ .count = 0, .blocked = true, .stale = true };
        // The durable log should hold it and doesn't: a fact about this
        // disk, so the caller backs off and says so, and does not stop.
        if (n == 0 and covered) return .{ .count = 0, .blocked = true };
        return .{ .count = n, .blocked = r.blocked };
    }

    // ── Truncation ──────────────────────────────────────────────────────

    /// Truncate all entries after `after_index`. Used for log conflict resolution
    /// when a follower receives entries that conflict with its log.
    ///
    /// After truncation, `lastIndex() == after_index`. What a snapshot
    /// covers is committed and applied: a cut into it is corruption, not
    /// divergence, and going on would leave state no log accounts for.
    pub fn truncateAfter(self: *RaftLog, after_index: u64) void {
        if (after_index < self.snapshot_index) std.debug.panic("raft log: a cut after index {d} reaches below the snapshot at {d} this log continues from", .{ after_index, self.snapshot_index });
        if (after_index >= self.last_idx) return;

        self.ual.truncateAfter(after_index);
        self.trimRunsAbove(after_index);
        self.last_idx = after_index;
        // Back to the snapshot alone, as the reset left it.
        if (after_index > 0 and after_index == self.snapshot_index) {
            self.last_idx = 0;
            self.first_idx = 0;
        }
        if (self.last_config_index > after_index) self.last_config_index = 0;
        if (self.ual.readHeader(after_index)) |h| self.last_stamp = h.timestamp_ns;
        if (self.on_truncate) |cb| cb(self.on_truncate_ctx.?, after_index);
    }

    /// Drop term runs that start above `index`.
    fn trimRunsAbove(self: *RaftLog, index: u64) void {
        while (self.term_runs.items.len > 0) {
            const last = self.term_runs.items[self.term_runs.items.len - 1];
            if (last.first_index <= index) break;
            _ = self.term_runs.pop();
        }
    }

    /// First index of the term run covering `index`, or null if none does.
    pub fn runStart(self: *const RaftLog, index: u64) ?u64 {
        const runs = self.term_runs.items;
        if (runs.len == 0 or index < runs[0].first_index or index > self.lastIndex()) return null;
        var lo: usize = 0;
        var hi: usize = runs.len;
        while (hi - lo > 1) {
            const mid = lo + (hi - lo) / 2;
            if (runs[mid].first_index <= index) lo = mid else hi = mid;
        }
        return runs[lo].first_index;
    }

    /// Term of the run covering `index`, or null if no run does.
    fn runTerm(self: *const RaftLog, index: u64) ?u64 {
        const runs = self.term_runs.items;
        if (runs.len == 0 or index < runs[0].first_index) return null;
        // Binary search for the last run with first_index <= index.
        var lo: usize = 0;
        var hi: usize = runs.len;
        while (hi - lo > 1) {
            const mid = lo + (hi - lo) / 2;
            if (runs[mid].first_index <= index) lo = mid else hi = mid;
        }
        return runs[lo].term;
    }

    // ── Queries ─────────────────────────────────────────────────────────

    /// The log's end: its last entry, or the snapshot it continues from
    /// while it holds none above it. 0 for a log of neither. What a vote, a
    /// next index or a commit compares against.
    pub fn lastIndex(self: *const RaftLog) u64 {
        return @max(self.last_idx, self.snapshot_index);
    }

    /// The first index this log can send: its oldest entry, or the one
    /// after its snapshot while it holds none.
    pub fn start(self: *const RaftLog) u64 {
        return if (self.first_idx == 0) self.snapshot_index + 1 else self.first_idx;
    }

    /// The term of the last log entry (0 if empty).
    pub fn lastTerm(self: *const RaftLog) u64 {
        if (self.last_idx == 0) return self.snapshot_term;
        return self.runTerm(self.last_idx) orelse self.snapshot_term;
    }

    /// Number of entries in the log (logical count, not UAL physical count).
    pub fn len(self: *const RaftLog) u64 {
        if (self.last_idx == 0) return 0;
        return self.last_idx - self.first_idx + 1;
    }

    /// Whether the log holds no entry. One that continues from a snapshot
    /// with nothing above it holds none, though its `lastIndex` isn't 0.
    pub fn isEmpty(self: *const RaftLog) bool {
        return self.last_idx == 0;
    }

    /// Whether the log contains an entry at the given index.
    pub fn contains(self: *const RaftLog, index: u64) bool {
        return index >= self.first_idx and index <= self.last_idx and self.ual.contains(index);
    }

    pub fn termRunCount(self: *const RaftLog) usize {
        return self.term_runs.items.len;
    }

    // ── Snapshot Support ────────────────────────────────────────────────

    /// Record that a snapshot was taken at the given index and term.
    /// Entries at or before the snapshot index may be safely compacted.
    pub fn recordSnapshot(self: *RaftLog, index: u64, term: u64) void {
        self.snapshot_index = index;
        self.snapshot_term = term;
    }

    /// Forget every entry and continue from `index` as if a snapshot covered
    /// it: the next append must be `index + 1`, and `entryTerm(index)` is
    /// `term`. `stamp` is the stamp of the entry at `index`: the next one
    /// made here must exceed it, whatever the clock says.
    ///
    /// `runs` are the terms of the log the snapshot was taken from, so an
    /// index below it still has its term; runs past `index` are left out.
    /// They go where `append` extends them: a term spanning the snapshot
    /// stays one run, as in a log that never had one. Empty when they
    /// aren't known, and an index below then has no term. Nothing changes
    /// on an error.
    pub fn resetToSnapshot(self: *RaftLog, index: u64, term: u64, stamp: u64, runs: []const TermRun) error{ OutOfMemory, TermMismatch }!void {
        var kept: usize = runs.len;
        while (kept > 0 and runs[kept - 1].first_index > index) kept -= 1;
        if (runs.len > 0 and (kept == 0 or runs[kept - 1].term != term)) return error.TermMismatch;
        try self.term_runs.ensureTotalCapacity(self.allocator, kept);

        self.ual.truncateAfter(0);
        self.term_runs.clearRetainingCapacity();
        self.term_runs.appendSliceAssumeCapacity(runs[0..kept]);
        self.last_idx = 0;
        self.first_idx = 0;
        self.last_config_index = 0;
        self.last_stamp = @max(self.last_stamp, stamp);
        self.recordSnapshot(index, term);
    }

    /// Check if log-matching is possible for a given (index, term) pair.
    /// Returns true if we can verify the term at that index (either from
    /// the term index, the snapshot, or index 0).
    pub fn matchesTerm(self: *const RaftLog, index: u64, term: u64) bool {
        if (index == 0 and term == 0) return true;
        const actual_term = self.entryTerm(index) orelse return false;
        return actual_term == term;
    }
};

// ═══════════════════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════════════════

const testing = std.testing;

fn makeEntry(entry_type: EntryType, index: u64, term: u64, payload: []const u8) Entry {
    var e = entry_mod.buildEntry(entry_type, entry_mod.Flags.NONE, term, index, 0, payload);
    e.header.crc32c = e.computeCrc();
    return e;
}

test "raft log: init empty" {
    const allocator = testing.allocator;

    var log = try RaftLog.init(allocator, 4096);
    defer log.deinit();

    try testing.expectEqual(@as(u64, 0), log.lastIndex());
    try testing.expectEqual(@as(u64, 0), log.lastTerm());
    try testing.expect(log.isEmpty());
    try testing.expectEqual(@as(u64, 0), log.len());
}

test "raft log: append and read" {
    const allocator = testing.allocator;

    var log = try RaftLog.init(allocator, 8192);
    defer log.deinit();

    var e1 = makeEntry(.kv_put, 1, 1, "key1val1");
    const idx1 = try log.append(&e1);
    try testing.expectEqual(@as(u64, 1), idx1);

    var e2 = makeEntry(.kv_put, 2, 1, "key2val2");
    const idx2 = try log.append(&e2);
    try testing.expectEqual(@as(u64, 2), idx2);

    try testing.expectEqual(@as(u64, 2), log.lastIndex());
    try testing.expectEqual(@as(u64, 1), log.lastTerm());
    try testing.expectEqual(@as(u64, 2), log.len());
    try testing.expect(!log.isEmpty());

    // Read back
    const read1 = log.getEntry(1).?;
    try testing.expectEqual(@as(u64, 1), read1.header.index);
    try testing.expectEqual(@as(u64, 1), read1.header.term);
}

test "raft log: term tracking across entries" {
    const allocator = testing.allocator;

    var log = try RaftLog.init(allocator, 8192);
    defer log.deinit();

    var e1 = makeEntry(.kv_put, 1, 1, "data");
    _ = try log.append(&e1);

    var e2 = makeEntry(.kv_put, 2, 1, "data");
    _ = try log.append(&e2);

    var e3 = makeEntry(.kv_put, 3, 2, "data"); // new term
    _ = try log.append(&e3);

    try testing.expectEqual(@as(u64, 2), log.lastTerm());

    // Term lookup
    try testing.expectEqual(@as(u64, 1), log.entryTerm(1).?);
    try testing.expectEqual(@as(u64, 1), log.entryTerm(2).?);
    try testing.expectEqual(@as(u64, 2), log.entryTerm(3).?);
    try testing.expect(log.entryTerm(4) == null); // doesn't exist
    try testing.expectEqual(@as(usize, 2), log.termRunCount());
}

test "raft log: term index is run-length, not per entry" {
    const allocator = testing.allocator;

    var log = try RaftLog.init(allocator, 1 << 16);
    defer log.deinit();

    // 300 entries over terms 1,1,3,7 → 3 runs (a repeated term opens no new
    // run), and every index still answers.
    var idx: u64 = 1;
    const terms = [_]u64{ 1, 1, 3, 7 };
    for (terms) |t| {
        for (0..75) |_| {
            var e = makeEntry(.kv_put, idx, t, "x");
            _ = try log.append(&e);
            idx += 1;
        }
    }
    try testing.expectEqual(@as(usize, 3), log.termRunCount());
    try testing.expectEqual(@as(u64, 1), log.entryTerm(1).?);
    try testing.expectEqual(@as(u64, 1), log.entryTerm(150).?);
    try testing.expectEqual(@as(u64, 3), log.entryTerm(151).?);
    try testing.expectEqual(@as(u64, 3), log.entryTerm(225).?);
    try testing.expectEqual(@as(u64, 7), log.entryTerm(226).?);
    try testing.expectEqual(@as(u64, 7), log.entryTerm(300).?);
    try testing.expect(log.entryTerm(301) == null);
    try testing.expectEqual(@as(u64, 7), log.lastTerm());
}

test "raft log: term lookup survives ring eviction" {
    const allocator = testing.allocator;

    // A ring that holds only a few entries; the term index must still answer
    // for everything ever appended.
    var log = try RaftLog.init(allocator, 512);
    defer log.deinit();

    for (1..41) |i| {
        var e = makeEntry(.kv_put, @intCast(i), if (i < 20) 1 else 2, stdx.repeat("0123456789", 4));
        _ = try log.append(&e);
    }
    try testing.expect(log.getEntry(1) == null); // evicted
    try testing.expectEqual(@as(u64, 1), log.entryTerm(1).?);
    try testing.expectEqual(@as(u64, 1), log.entryTerm(19).?);
    try testing.expectEqual(@as(u64, 2), log.entryTerm(20).?);
    try testing.expect(log.matchesTerm(5, 1));
    try testing.expect(!log.matchesTerm(5, 2));
}

test "raft log: truncateAfter" {
    const allocator = testing.allocator;

    var log = try RaftLog.init(allocator, 8192);
    defer log.deinit();

    // Append 5 entries in term 1
    for (1..6) |i| {
        var e = makeEntry(.kv_put, @intCast(i), 1, "data");
        _ = try log.append(&e);
    }
    try testing.expectEqual(@as(u64, 5), log.lastIndex());

    // Truncate after index 3
    log.truncateAfter(3);
    try testing.expectEqual(@as(u64, 3), log.lastIndex());
    try testing.expectEqual(@as(u64, 1), log.lastTerm());

    // Entries 4 and 5 are gone
    try testing.expect(log.getEntry(4) == null);
    try testing.expect(log.getEntry(5) == null);
    try testing.expect(log.entryTerm(4) == null);
    try testing.expect(log.entryTerm(5) == null);

    // Entries 1-3 still accessible
    try testing.expect(log.getEntry(3) != null);
    try testing.expectEqual(@as(u64, 1), log.entryTerm(3).?);
}

test "raft log: truncate then append" {
    const allocator = testing.allocator;

    var log = try RaftLog.init(allocator, 8192);
    defer log.deinit();

    for (1..4) |i| {
        var e = makeEntry(.kv_put, @intCast(i), 1, "old");
        _ = try log.append(&e);
    }

    // Truncate after 1, then append new entries in term 2
    log.truncateAfter(1);
    try testing.expectEqual(@as(u64, 1), log.lastIndex());

    var e2 = makeEntry(.kv_put, 2, 2, "new-term2");
    _ = try log.append(&e2);

    var e3 = makeEntry(.stream_append, 3, 2, "new-stream");
    _ = try log.append(&e3);

    try testing.expectEqual(@as(u64, 3), log.lastIndex());
    try testing.expectEqual(@as(u64, 2), log.lastTerm());
    try testing.expectEqual(@as(u64, 2), log.entryTerm(2).?);
    try testing.expectEqualStrings("new-term2", log.getEntry(2).?.payload);
}

test "raft log: truncation inside a term run keeps the run's earlier indices" {
    const allocator = testing.allocator;

    var log = try RaftLog.init(allocator, 8192);
    defer log.deinit();

    for (1..3) |i| {
        var e = makeEntry(.kv_put, @intCast(i), 1, "a");
        _ = try log.append(&e);
    }
    for (3..8) |i| {
        var e = makeEntry(.kv_put, @intCast(i), 2, "b");
        _ = try log.append(&e);
    }
    // Cut in the middle of the term-2 run: 3-4 stay term 2, 5-7 vanish.
    log.truncateAfter(4);
    try testing.expectEqual(@as(u64, 2), log.entryTerm(4).?);
    try testing.expectEqual(@as(u64, 2), log.entryTerm(3).?);
    try testing.expect(log.entryTerm(5) == null);
    try testing.expectEqual(@as(usize, 2), log.termRunCount());

    // Re-appending in the same term does not open a new run; a new term does.
    var e5 = makeEntry(.kv_put, 5, 2, "c");
    _ = try log.append(&e5);
    try testing.expectEqual(@as(usize, 2), log.termRunCount());
    var e6 = makeEntry(.kv_put, 6, 3, "d");
    _ = try log.append(&e6);
    try testing.expectEqual(@as(usize, 3), log.termRunCount());
    try testing.expectEqual(@as(u64, 3), log.lastTerm());

    // Cutting a whole run away restores the previous run as the tip.
    log.truncateAfter(5);
    try testing.expectEqual(@as(u64, 2), log.lastTerm());
    try testing.expectEqual(@as(usize, 2), log.termRunCount());
}

test "raft log: truncate then refill then evict does not wedge the ring" {
    const allocator = testing.allocator;

    // Small ring, ~40-byte payloads: the ring holds about six entries.
    var log = try RaftLog.init(allocator, 512);
    defer log.deinit();

    for (1..6) |i| {
        var e = makeEntry(.kv_put, @intCast(i), 1, stdx.repeat("0123456789", 4));
        _ = try log.append(&e);
    }
    log.truncateAfter(2);
    // Conflict resolution then re-fills 3.. in a new term and keeps going
    // past the ring's capacity, which forces eviction through the region
    // the truncation reclaimed.
    for (3..40) |i| {
        var e = makeEntry(.kv_put, @intCast(i), 2, stdx.repeat("abcdefghij", 4));
        _ = try log.append(&e);
    }
    try testing.expectEqual(@as(u64, 39), log.lastIndex());
    try testing.expectEqual(@as(u64, 2), log.lastTerm());
    var buf: [128]u8 = undefined;
    const tip = log.getEntryCopy(39, &buf) orelse return error.TipUnreadable;
    try testing.expectEqualStrings(stdx.repeat("abcdefghij", 4), tip.payload);
    try testing.expectEqual(@as(u64, 1), log.entryTerm(2).?);
    try testing.expectEqual(@as(u64, 2), log.entryTerm(3).?);
    try testing.expectEqual(log.ual.entry_count * (entry_mod.HEADER_SIZE + 40), log.ual.used());
}

test "raft log: append rejects index gap" {
    const allocator = testing.allocator;

    var log = try RaftLog.init(allocator, 4096);
    defer log.deinit();

    var e1 = makeEntry(.kv_put, 1, 1, "data");
    _ = try log.append(&e1);

    // Try to append index 3 (skipping 2) — should fail
    var e3 = makeEntry(.kv_put, 3, 1, "data");
    const result = log.append(&e3);
    try testing.expectError(error.IndexGap, result);
}

test "raft log: an empty log after a snapshot continues from the snapshot index" {
    const allocator = testing.allocator;

    var log = try RaftLog.init(allocator, 4096);
    defer log.deinit();

    log.recordSnapshot(10, 4);
    var e1 = makeEntry(.kv_put, 1, 5, "data");
    try testing.expectError(error.IndexGap, log.append(&e1));

    var e11 = makeEntry(.kv_put, 11, 5, "data");
    _ = try log.append(&e11);
    try testing.expectEqual(@as(u64, 11), log.lastIndex());
    try testing.expectEqual(@as(u64, 5), log.lastTerm());
    try testing.expect(log.matchesTerm(10, 4));
    try testing.expect(log.matchesTerm(11, 5));
    try testing.expect(log.entryTerm(9) == null);
}

test "raft log: matchesTerm" {
    const allocator = testing.allocator;

    var log = try RaftLog.init(allocator, 8192);
    defer log.deinit();

    var e1 = makeEntry(.kv_put, 1, 1, "data");
    _ = try log.append(&e1);

    var e2 = makeEntry(.kv_put, 2, 2, "data");
    _ = try log.append(&e2);

    // Index 0, term 0 always matches (empty log base case)
    try testing.expect(log.matchesTerm(0, 0));

    // Correct matches
    try testing.expect(log.matchesTerm(1, 1));
    try testing.expect(log.matchesTerm(2, 2));

    // Wrong term
    try testing.expect(!log.matchesTerm(1, 2));
    try testing.expect(!log.matchesTerm(2, 1));

    // Unknown index
    try testing.expect(!log.matchesTerm(3, 1));
}

test "raft log: snapshot recording" {
    const allocator = testing.allocator;

    var log = try RaftLog.init(allocator, 8192);
    defer log.deinit();

    for (1..6) |i| {
        var e = makeEntry(.kv_put, @intCast(i), 1, "data");
        _ = try log.append(&e);
    }

    log.recordSnapshot(3, 1);
    try testing.expectEqual(@as(u64, 3), log.snapshot_index);
    try testing.expectEqual(@as(u64, 1), log.snapshot_term);

    // entryTerm still works for snapshot index via the term index
    try testing.expectEqual(@as(u64, 1), log.entryTerm(3).?);
}

test "raft log: contains" {
    const allocator = testing.allocator;

    var log = try RaftLog.init(allocator, 4096);
    defer log.deinit();

    try testing.expect(!log.contains(1));

    var e1 = makeEntry(.kv_put, 1, 1, "data");
    _ = try log.append(&e1);

    try testing.expect(log.contains(1));
    try testing.expect(!log.contains(2));
}

test "raft log: raft_noop entry type" {
    const allocator = testing.allocator;

    var log = try RaftLog.init(allocator, 4096);
    defer log.deinit();

    // Leader election noop
    var noop = makeEntry(.raft_noop, 1, 3, "");
    _ = try log.append(&noop);

    try testing.expectEqual(@as(u64, 1), log.lastIndex());
    try testing.expectEqual(@as(u64, 3), log.lastTerm());

    const read = log.getEntry(1).?;
    try testing.expectEqual(@as(u8, @backingInt(EntryType.raft_noop)), read.header.entry_type);
}

test "raft log: getRange" {
    const allocator = testing.allocator;

    var log = try RaftLog.init(allocator, 16384);
    defer log.deinit();

    for (1..6) |i| {
        var e = makeEntry(.kv_put, @intCast(i), 1, "data");
        _ = try log.append(&e);
    }

    var buf: [10]Entry = undefined;
    var arena: [4096]u8 = undefined;
    const count = log.getRange(2, buf[0..3], &arena);
    try testing.expect(count >= 2); // at least entries 2 and 3
}

test "raft log: truncate noop when after >= lastIndex" {
    const allocator = testing.allocator;

    var log = try RaftLog.init(allocator, 4096);
    defer log.deinit();

    var e1 = makeEntry(.kv_put, 1, 1, "data");
    _ = try log.append(&e1);

    // Truncate after 5 — noop since lastIndex is 1
    log.truncateAfter(5);
    try testing.expectEqual(@as(u64, 1), log.lastIndex());

    // Truncate after 1 — noop since lastIndex is 1
    log.truncateAfter(1);
    try testing.expectEqual(@as(u64, 1), log.lastIndex());
}

test "raft log: resetToSnapshot forgets the log and continues past the hole" {
    const allocator = testing.allocator;

    var log = try RaftLog.init(allocator, 8192);
    defer log.deinit();
    for (1..4) |i| {
        var e = makeEntry(.kv_put, @intCast(i), 1, "a");
        _ = try log.append(&e);
    }
    var e7 = makeEntry(.kv_put, 7, 2, "b");
    try testing.expectError(error.IndexGap, log.append(&e7));

    try log.resetToSnapshot(6, log.lastTerm(), 0, &.{});
    try testing.expectEqual(@as(u64, 6), log.lastIndex());
    try testing.expect(log.isEmpty());
    try testing.expect(log.getEntry(2) == null);
    try testing.expectEqual(@as(u64, 0), log.ual.used());
    _ = try log.append(&e7);
    try testing.expectEqual(@as(u64, 7), log.lastIndex());
    try testing.expectEqual(@as(u64, 2), log.lastTerm());
    try testing.expect(log.matchesTerm(6, 1));
    try testing.expect(log.entryTerm(3) == null);
    try testing.expectEqual(@as(usize, 1), log.termRunCount());
}

/// A stand-in durable log: every entry ever appended, in order.
const TestSource = struct {
    blocked: bool = false,
    disk_failing: bool = false,
    entries: std.ArrayListUnmanaged(Entry) = .empty,
    payloads: std.ArrayListUnmanaged([]u8) = .empty,
    truncated_after: ?u64 = null,

    fn record(self: *TestSource, allocator: Allocator, e: *const Entry) !void {
        const p = try allocator.dupe(u8, e.payload);
        try self.payloads.append(allocator, p);
        try self.entries.append(allocator, .{ .header = e.header, .payload = p });
    }

    fn deinit(self: *TestSource, allocator: Allocator) void {
        for (self.payloads.items) |p| allocator.free(p);
        self.payloads.deinit(allocator);
        self.entries.deinit(allocator);
    }

    fn readRange(ctx: *anyopaque, start: u64, buf: []Entry, arena: []u8) CatchUpResult {
        const self: *TestSource = @ptrCast(@alignCast(ctx));
        if (self.blocked) return .{ .blocked = true, .disk_failing = self.disk_failing };
        var n: usize = 0;
        var used: usize = 0;
        while (n < buf.len and start - 1 + n < self.entries.items.len) : (n += 1) {
            const e = self.entries.items[start - 1 + n];
            if (used + e.payload.len > arena.len) break;
            @memcpy(arena[used..][0..e.payload.len], e.payload);
            buf[n] = .{ .header = e.header, .payload = arena[used..][0..e.payload.len] };
            used += e.payload.len;
        }
        return .{ .count = n };
    }

    fn onTruncate(ctx: *anyopaque, after: u64) void {
        const self: *TestSource = @ptrCast(@alignCast(ctx));
        self.truncated_after = after;
        self.entries.shrinkRetainingCapacity(@intCast(after));
    }
};

test "raft log: reads below the ring come from the catch-up source, bounded by the log tip" {
    const allocator = testing.allocator;
    var source = TestSource{};
    defer source.deinit(allocator);
    var log = try RaftLog.init(allocator, 512);
    defer log.deinit();
    log.catch_up = .{ .ctx = @ptrCast(&source), .read_range = TestSource.readRange };

    for (1..41) |i| {
        var e = makeEntry(.kv_put, @intCast(i), 1, stdx.repeat("0123456789", 4));
        try source.record(allocator, &e);
        _ = try log.append(&e);
    }
    try testing.expect(log.getEntry(1) == null); // evicted from the ring

    var buf: [8]Entry = undefined;
    var arena: [1024]u8 = undefined;
    // Evicted range: served below the ring, contiguous from the start index.
    try testing.expectEqual(@as(usize, 8), log.getRange(1, &buf, &arena));
    try testing.expectEqual(@as(u64, 1), buf[0].header.index);
    try testing.expectEqual(@as(u64, 8), buf[7].header.index);
    // Live range: the ring answers.
    const live = log.getRange(38, &buf, &arena);
    try testing.expectEqual(@as(usize, 3), live);
    try testing.expectEqual(@as(u64, 40), buf[2].header.index);
    // A single evicted entry.
    var payload_buf: [64]u8 = undefined;
    try testing.expectEqual(@as(u64, 3), log.getEntryCopy(3, &payload_buf).?.header.index);
    // Nothing above the tip, even though a source could be asked.
    try testing.expectEqual(@as(usize, 0), log.getRange(41, &buf, &arena));

    // After a truncation the source is told, and the tip bounds what the
    // source may hand back.
    log.on_truncate_ctx = @ptrCast(&source);
    log.on_truncate = TestSource.onTruncate;
    log.truncateAfter(5);
    try testing.expectEqual(@as(u64, 5), source.truncated_after.?);
    try testing.expectEqual(@as(usize, 5), log.getRange(1, &buf, &arena));
    try testing.expectEqual(@as(usize, 0), log.getRange(6, &buf, &arena));
}

test "raft log: readForApply tells a blocked read from a hole, and getEntryCopy folds both to null" {
    const allocator = testing.allocator;
    var source = TestSource{};
    defer source.deinit(allocator);
    var log = try RaftLog.init(allocator, 512);
    defer log.deinit();
    log.catch_up = .{ .ctx = @ptrCast(&source), .read_range = TestSource.readRange };

    for (1..41) |i| {
        var e = makeEntry(.kv_put, @intCast(i), 1, stdx.repeat("0123456789", 4));
        try source.record(allocator, &e);
        _ = try log.append(&e);
    }
    try testing.expect(log.getEntry(1) == null); // evicted from the ring

    var buf: [256]u8 = undefined;
    // The source can serve it: found.
    try testing.expect(log.readForApply(1, &buf) == .found);

    // The source is blocked: not a hole, so not .absent, and getEntryCopy
    // (which can't tell them apart) returns null.
    source.blocked = true;
    try testing.expect(log.readForApply(1, &buf) == .blocked);
    try testing.expect(!log.readForApply(1, &buf).blocked.disk_failing);
    try testing.expect(log.getEntryCopy(1, &buf) == null);
    source.disk_failing = true;
    try testing.expect(log.readForApply(1, &buf).blocked.disk_failing);
    source.disk_failing = false;

    // Recovered: found again.
    source.blocked = false;
    try testing.expect(log.readForApply(1, &buf) == .found);

    // Past the tip is a genuine hole whether or not the source is blocked.
    source.blocked = true;
    try testing.expect(log.readForApply(99, &buf) == .absent);
}

/// A source read elsewhere that hands back what it read some time ago: its
/// first entry with `first_term`, the rest with `term`.
const StaleSource = struct {
    var first_term: u64 = 0;
    var term: u64 = 0;
    var count: usize = 0;
    fn readNow(_: *anyopaque, _: u64, _: []Entry, _: []u8) CatchUpResult {
        unreachable;
    }
    fn read(_: *anyopaque, start: u64, buf: []Entry, arena: []u8) CatchUpResult {
        const n = @min(count, buf.len);
        for (buf[0..n], 0..) |*e, i| {
            arena[i] = 'x';
            e.* = makeEntry(.kv_put, start + i, if (i == 0) first_term else term, arena[i..][0..1]);
        }
        return .{ .count = n };
    }
};

test "raft log: a read made elsewhere is sent only as far as this log still holds it, term for term" {
    var log = try RaftLog.init(testing.allocator, 512);
    defer log.deinit();
    log.catch_up = .{ .ctx = @ptrFromInt(@alignOf(usize)), .read_range = StaleSource.readNow, .read_range_async = StaleSource.read };
    for (1..41) |i| {
        var e = makeEntry(.kv_put, @intCast(i), 1, stdx.repeat("0123456789", 4));
        _ = try log.append(&e);
    }
    var buf: [8]Entry = undefined;
    var arena: [64]u8 = undefined;
    // All of term 1, as the log holds them: all sent.
    StaleSource.first_term = 1;
    StaleSource.term = 1;
    StaleSource.count = 3;
    try testing.expectEqual(@as(usize, 3), log.getRangeBlocking(1, &buf, &arena).count);
    // Past the first, a term the log doesn't have there: only the first.
    StaleSource.term = 7;
    try testing.expectEqual(@as(usize, 1), log.getRangeBlocking(1, &buf, &arena).count);
    // Stale from its first entry: nothing sent, and blocked, so the caller
    // backs off and says why rather than asking again at once.
    StaleSource.first_term = 7;
    const none = log.getRangeBlocking(2, &buf, &arena);
    try testing.expectEqual(@as(usize, 0), none.count);
    try testing.expect(none.blocked and none.stale and !none.pending);
}

test "raft log: continued from a snapshot, every index below it keeps its term and a term across it stays one run" {
    const allocator = testing.allocator;
    // Terms 1, 1, 3, 3, 3, 4, 4, 4.
    const terms = [_]u64{ 1, 1, 3, 3, 3, 4, 4, 4 };
    var whole = try RaftLog.init(allocator, 4096);
    defer whole.deinit();
    for (terms, 1..) |t, i| {
        var e = makeEntry(.kv_put, i, t, "x");
        _ = try whole.append(&e);
    }
    for (1..terms.len + 1) |s| {
        var log = try RaftLog.init(allocator, 4096);
        defer log.deinit();
        try log.resetToSnapshot(s, terms[s - 1], 0, whole.term_runs.items);
        try testing.expectEqual(@as(u64, s), log.lastIndex());
        try testing.expectEqual(terms[s - 1], log.lastTerm());
        try testing.expect(log.entryTerm(s + 1) == null);
        for (1..s + 1) |i| {
            try testing.expectEqual(whole.entryTerm(i), log.entryTerm(i));
            try testing.expectEqual(whole.runStart(i), log.runStart(i));
        }
        for (s + 1..terms.len + 1) |i| {
            var e = makeEntry(.kv_put, i, terms[i - 1], "x");
            _ = try log.append(&e);
        }
        try testing.expectEqualSlices(TermRun, whole.term_runs.items, log.term_runs.items);
    }
}

test "raft log: a snapshot whose term isn't its log's changes nothing" {
    const allocator = testing.allocator;
    var log = try RaftLog.init(allocator, 4096);
    defer log.deinit();
    var e = makeEntry(.kv_put, 1, 1, "x");
    _ = try log.append(&e);
    const runs = [_]TermRun{ .{ .first_index = 1, .term = 1 }, .{ .first_index = 6, .term = 2 } };
    try testing.expectError(error.TermMismatch, log.resetToSnapshot(5, 2, 9, &runs));
    // None of the runs reaches it.
    try testing.expectError(error.TermMismatch, log.resetToSnapshot(5, 2, 9, runs[1..]));
    try testing.expectEqual(@as(u64, 1), log.lastIndex());
    try testing.expect(log.getEntry(1) != null);
    try testing.expectEqual(@as(u64, 0), log.last_stamp);
}

test "raft log: what a snapshot covers is read from the durable log, term for term; one it doesn't hold is blocked, not skipped" {
    const allocator = testing.allocator;
    var source = TestSource{};
    defer source.deinit(allocator);
    for (1..7) |i| {
        var e = makeEntry(.kv_put, i, 1, "payload");
        try source.record(allocator, &e);
    }
    var log = try RaftLog.init(allocator, 4096);
    defer log.deinit();
    log.catch_up = .{ .ctx = @ptrCast(&source), .read_range = TestSource.readRange };
    const runs = [_]TermRun{.{ .first_index = 1, .term = 1 }};
    try log.resetToSnapshot(5, 1, 0, &runs);

    var buf: [8]Entry = undefined;
    var arena: [256]u8 = undefined;
    // Through the snapshot and no further: the durable log's 6 isn't this
    // log's yet.
    try testing.expectEqual(@as(usize, 4), log.getRange(2, &buf, &arena));
    try testing.expectEqual(@as(u64, 2), buf[0].header.index);
    try testing.expectEqual(@as(u64, 5), buf[3].header.index);
    try testing.expectEqual(@as(u64, 5), log.getEntryCopy(5, &arena).?.header.index);
    var six = makeEntry(.kv_put, 6, 1, "payload");
    _ = try log.append(&six);
    try testing.expectEqual(@as(usize, 5), log.getRange(2, &buf, &arena));
    try testing.expectEqual(@as(usize, 1), log.getRange(6, &buf, &arena));

    // The apply loop's read of one is a different call: a scan through the
    // applied entries relies on this one finding none of them.
    try testing.expectEqual(@as(u64, 3), log.readCovered(3, &arena).found.header.index);
    try testing.expectEqual(ApplyRead.absent, log.readForApply(3, &arena));

    // An entry of another term there is not this log's.
    source.entries.items[2].header.term = 7;
    try testing.expectEqual(ApplyRead.absent, log.readCovered(3, &arena));
    try testing.expect(log.getRangeBlocking(3, &buf, &arena).stale);
    try testing.expect(log.getEntryCopy(3, &arena) == null);
    // Gone from disk: blocked, for the caller to back off.
    source.entries.shrinkRetainingCapacity(1);
    const gone = log.getRangeBlocking(3, &buf, &arena);
    try testing.expect(gone.blocked and !gone.stale and gone.count == 0);
}

test "raft log: reset to a snapshot, a log with no durable log behind it reads nothing the snapshot covers and knows of no config entry" {
    const allocator = testing.allocator;
    var log = try RaftLog.init(allocator, 4096);
    defer log.deinit();
    var config = makeEntry(.raft_config, 1, 1, "x");
    _ = try log.append(&config);
    try testing.expectEqual(@as(u64, 1), log.last_config_index);
    try log.resetToSnapshot(5, 2, 0, &.{.{ .first_index = 1, .term = 2 }});
    try testing.expectEqual(@as(u64, 0), log.last_config_index);
    var buf: [4]Entry = undefined;
    var arena: [256]u8 = undefined;
    const r = log.getRangeBlocking(3, &buf, &arena);
    try testing.expectEqual(@as(usize, 0), r.count);
    try testing.expect(!r.blocked and !r.pending);
}

test "raft log: cut back to its snapshot, a log is as the snapshot left it" {
    const allocator = testing.allocator;
    var log = try RaftLog.init(allocator, 4096);
    defer log.deinit();
    const runs = [_]TermRun{.{ .first_index = 1, .term = 2 }};
    try log.resetToSnapshot(5, 2, 0, &runs);
    for (6..9) |i| {
        var e = makeEntry(.kv_put, i, 3, "x");
        _ = try log.append(&e);
    }
    log.truncateAfter(5);
    try testing.expectEqual(@as(u64, 5), log.lastIndex());
    try testing.expectEqual(@as(u64, 2), log.lastTerm());
    try testing.expectEqual(@as(u64, 0), log.len());
    try testing.expect(log.isEmpty());
    try testing.expectEqual(@as(u64, 6), log.start());
    try testing.expectEqualSlices(TermRun, &runs, log.term_runs.items);
    var e = makeEntry(.kv_put, 6, 4, "y");
    _ = try log.append(&e);
    try testing.expectEqual(@as(u64, 4), log.entryTerm(6).?);
}
