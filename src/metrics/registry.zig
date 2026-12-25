const std = @import("std");
const silent_loss = @import("../node/silent_loss.zig");
const SnapshotRefusal = @import("../node/snapshot_load.zig").Refusal;
const SNAPSHOT_REFUSALS = std.enums.values(SnapshotRefusal);
const Allocator = std.mem.Allocator;
const Atomic = std.atomic.Value;
const Reason = @import("../protocol/reason.zig").Reason;
const StreamMetrics = @import("../stream/metrics.zig").Metrics;
const StartHeldBy = @import("../workflow/start_rate.zig").By;
/// Why a trigger waits to read its events again.
pub const TriggerHeldBy = enum { memory, other };
const MAX_SHARDS = @import("../config/server.zig").MAX_SHARDS;
const WouldDeny = @import("../access/would_deny.zig").Why;
/// The lateness edges `flo_ts_late_points_total` labels, fixed: a shard's
/// late points are summed over its fields, never one series per field.
const TS_LATE_EDGES = @import("../ts/machine.zig").LATE_EDGE_NAMES;
const SenderBug = @import("../contract/store.zig").SenderBug;
const SENDER_BUGS = @import("../contract/store.zig").SENDER_BUGS;

/// `bytes` as a label's value between its quotes, escaped as Prometheus's
/// text format asks. Print it with `{f}`. Every name goes through it, also one
/// whose own rules leave nothing to escape.
pub fn labelValue(bytes: []const u8) LabelValue {
    return .{ .bytes = bytes };
}

pub const LabelValue = struct {
    bytes: []const u8,

    /// A label's value is UTF-8: a byte that isn't reads as `\xNN`, as it does
    /// in the log, so that names differing in such bytes stay two series.
    pub fn format(self: LabelValue, w: *std.Io.Writer) std.Io.Writer.Error!void {
        var i: usize = 0;
        while (i < self.bytes.len) {
            const c = self.bytes[i];
            const n = std.unicode.utf8ByteSequenceLength(c) catch 0;
            if (n == 0 or i + n > self.bytes.len or !std.unicode.utf8ValidateSlice(self.bytes[i..][0..n])) {
                try w.print("\\\\x{x:0>2}", .{c});
                i += 1;
                continue;
            }
            switch (c) {
                '\\' => try w.writeAll("\\\\"),
                '"' => try w.writeAll("\\\""),
                '\n' => try w.writeAll("\\n"),
                else => try w.writeAll(self.bytes[i..][0..n]),
            }
            i += n;
        }
    }
};

// =============================================================================
// Queue Metrics — imported from src/queue/metrics.zig
// =============================================================================
pub const QueueMetrics = @import("../queue/metrics.zig").Metrics;

// =============================================================================
// KV Metrics
// =============================================================================

/// KV namespace-level metrics for observability
pub const KVMetrics = struct {
    /// This namespace's counts as each shard last published them from its
    /// projection, indexed by shard id; each gauge is their sum.
    live_keys: [MAX_SHARDS]Atomic(u64) = @splat(Atomic(u64).init(0)),
    bytes_stored: [MAX_SHARDS]Atomic(u64) = @splat(Atomic(u64).init(0)),
    history_bytes: [MAX_SHARDS]Atomic(u64) = @splat(Atomic(u64).init(0)),
    history_evicted: [MAX_SHARDS]Atomic(u64) = @splat(Atomic(u64).init(0)),
    /// Total GET operations
    get_ops_total: Atomic(u64) = Atomic(u64).init(0),
    /// Total SET operations
    set_ops_total: Atomic(u64) = Atomic(u64).init(0),
    /// Total DELETE operations
    delete_ops_total: Atomic(u64) = Atomic(u64).init(0),

    pub fn init() KVMetrics {
        return .{};
    }

    pub fn recordGet(self: *KVMetrics) void {
        _ = self.get_ops_total.fetchAdd(1, .monotonic);
    }

    pub fn recordSet(self: *KVMetrics) void {
        _ = self.set_ops_total.fetchAdd(1, .monotonic);
    }

    pub fn recordDelete(self: *KVMetrics) void {
        _ = self.delete_ops_total.fetchAdd(1, .monotonic);
    }

    /// Shard `shard_id`'s counts for this namespace.
    pub fn publishCounts(self: *KVMetrics, shard_id: u16, live: u64, bytes: u64, history_bytes: u64, history_evicted: u64) void {
        self.live_keys[shard_id].store(live, .monotonic);
        self.bytes_stored[shard_id].store(bytes, .monotonic);
        self.history_bytes[shard_id].store(history_bytes, .monotonic);
        self.history_evicted[shard_id].store(history_evicted, .monotonic);
    }

    fn sum(slots: *const [MAX_SHARDS]Atomic(u64)) u64 {
        var total: u64 = 0;
        for (slots) |*n| total += n.load(.monotonic);
        return total;
    }

    pub const Snapshot = struct {
        key_count: u64,
        get_ops_total: u64,
        set_ops_total: u64,
        delete_ops_total: u64,
        bytes_stored: u64,
        history_bytes: u64,
        history_evicted_total: u64,
    };

    pub fn snapshot(self: *const KVMetrics) Snapshot {
        return .{
            .key_count = sum(&self.live_keys),
            .get_ops_total = self.get_ops_total.load(.monotonic),
            .set_ops_total = self.set_ops_total.load(.monotonic),
            .delete_ops_total = self.delete_ops_total.load(.monotonic),
            .bytes_stored = sum(&self.bytes_stored),
            .history_bytes = sum(&self.history_bytes),
            .history_evicted_total = sum(&self.history_evicted),
        };
    }
};

/// Tiered log metrics for observability
/// Tracks read hit/miss statistics per storage tier (hot/warm)
/// Thread-safe: Uses atomic operations for all counters
pub const TieredLogMetrics = struct {
    /// Reads served from hot tier (RAM)
    hot_hits: Atomic(u64) = Atomic(u64).init(0),
    /// Reads served from warm tier (local disk)
    warm_hits: Atomic(u64) = Atomic(u64).init(0),
    /// Reads that found no entry
    misses: Atomic(u64) = Atomic(u64).init(0),
    /// Total read operations
    total_reads: Atomic(u64) = Atomic(u64).init(0),

    pub fn init() TieredLogMetrics {
        return .{};
    }

    pub fn recordHotHit(self: *TieredLogMetrics) void {
        _ = self.hot_hits.fetchAdd(1, .monotonic);
        _ = self.total_reads.fetchAdd(1, .monotonic);
    }

    pub fn recordWarmHit(self: *TieredLogMetrics) void {
        _ = self.warm_hits.fetchAdd(1, .monotonic);
        _ = self.total_reads.fetchAdd(1, .monotonic);
    }

    pub fn recordMiss(self: *TieredLogMetrics) void {
        _ = self.misses.fetchAdd(1, .monotonic);
        _ = self.total_reads.fetchAdd(1, .monotonic);
    }

    pub const Snapshot = struct {
        hot_hits: u64,
        warm_hits: u64,
        misses: u64,
        total_reads: u64,

        /// Calculate hot tier hit rate (0.0 - 1.0)
        pub fn hotHitRate(self: Snapshot) f64 {
            if (self.total_reads == 0) return 0.0;
            return @as(f64, @floatFromInt(self.hot_hits)) / @as(f64, @floatFromInt(self.total_reads));
        }

        /// Calculate warm tier hit rate (0.0 - 1.0)
        pub fn warmHitRate(self: Snapshot) f64 {
            if (self.total_reads == 0) return 0.0;
            return @as(f64, @floatFromInt(self.warm_hits)) / @as(f64, @floatFromInt(self.total_reads));
        }

        /// Calculate miss rate (0.0 - 1.0)
        pub fn missRate(self: Snapshot) f64 {
            if (self.total_reads == 0) return 0.0;
            return @as(f64, @floatFromInt(self.misses)) / @as(f64, @floatFromInt(self.total_reads));
        }
    };

    pub fn snapshot(self: *const TieredLogMetrics) Snapshot {
        return .{
            .hot_hits = self.hot_hits.load(.monotonic),
            .warm_hits = self.warm_hits.load(.monotonic),
            .misses = self.misses.load(.monotonic),
            .total_reads = self.total_reads.load(.monotonic),
        };
    }

    /// Reset all counters (useful for benchmarking windows)
    pub fn reset(self: *TieredLogMetrics) void {
        self.hot_hits.store(0, .monotonic);
        self.warm_hits.store(0, .monotonic);
        self.misses.store(0, .monotonic);
        self.total_reads.store(0, .monotonic);
    }
};

// =============================================================================
// Workflow Metrics
// =============================================================================

/// Workflow engine metrics for observability
pub const WorkflowMetrics = struct {
    /// Current active workflow runs
    active_runs: Atomic(u64) = Atomic(u64).init(0),
    /// Total workflows started
    started_total: Atomic(u64) = Atomic(u64).init(0),
    /// Total workflows completed successfully
    completed_total: Atomic(u64) = Atomic(u64).init(0),
    /// Total workflows failed
    failed_total: Atomic(u64) = Atomic(u64).init(0),
    /// Total workflows cancelled
    cancelled_total: Atomic(u64) = Atomic(u64).init(0),
    /// Total workflows timed out
    timed_out_total: Atomic(u64) = Atomic(u64).init(0),
    /// Total signals delivered
    signals_delivered_total: Atomic(u64) = Atomic(u64).init(0),
    /// Total timers fired
    timers_fired_total: Atomic(u64) = Atomic(u64).init(0),
    /// Loop turns whose sleep a run's timer or paced lap cut short of
    /// the idle wait: a shard waking often for its runs shows here.
    step_deadline_wakes_total: Atomic(u64) = Atomic(u64).init(0),
    /// Total steps executed
    steps_executed_total: Atomic(u64) = Atomic(u64).init(0),
    /// A step's call of an action not registered yet, asked for again.
    action_call_retries_total: Atomic(u64) = Atomic(u64).init(0),
    /// Workflow steps' calls given up after waiting for room: by runs, at the
    /// namespace's run limit, its run-history quota or the shard's run
    /// budget; by memory, at the shard's memory share.
    calls_gave_up_runs_total: Atomic(u64) = Atomic(u64).init(0),
    calls_gave_up_memory_total: Atomic(u64) = Atomic(u64).init(0),
    /// An action's answer or end for a call already gone: its workflow
    /// cancelled or ended, or its step resolved.
    action_answers_without_call_total: Atomic(u64) = Atomic(u64).init(0),
    /// Active scheduled workflows (cron/interval)
    active_schedules: Atomic(u64) = Atomic(u64).init(0),
    /// Leases past due a leader leaves running, since ending them would
    /// send a called run's end where there's no room: as of its last pass.
    action_expires_held: Atomic(u64) = Atomic(u64).init(0),
    /// Schedules and triggers holding their starts, at their last attempt:
    /// their shard at its memory share, or waiting after a start refused
    /// there. As of the leader's last pass.
    duties_memory_held: Atomic(u64) = Atomic(u64).init(0),
    /// Schedules and triggers holding their starts at their namespace's
    /// run-history quota, or waiting after a start refused there.
    duties_quota_held: Atomic(u64) = Atomic(u64).init(0),
    /// The same at their namespace's run limit or the shard's run budget.
    duties_share_held: Atomic(u64) = Atomic(u64).init(0),
    /// Schedules, triggers, and namespaces' child starts, the start rate
    /// holds until their buckets refill. As of the leader's last pass.
    starts_rate_held: Atomic(u64) = Atomic(u64).init(0),
    /// A schedule's slots that came due while an earlier one waited to
    /// start: the schedule fires once, for the latest.
    schedule_slots_lost_total: Atomic(u64) = Atomic(u64).init(0),
    /// Times a trigger held its reads after a start that failed, by cause
    /// only: every namespace's metrics are read together.
    trigger_reads_held: [std.enums.values(TriggerHeldBy).len]Atomic(u64) = @splat(.init(0)),
    /// Client starts the start rate refused, by what held each.
    starts_rate_refused: [std.enums.values(StartHeldBy).len]Atomic(u64) = @splat(.init(0)),

    pub fn init() WorkflowMetrics {
        return .{};
    }

    pub fn recordSlotsLost(self: *WorkflowMetrics, n: u64) void {
        _ = self.schedule_slots_lost_total.fetchAdd(n, .monotonic);
    }

    pub fn recordTriggerHeld(self: *WorkflowMetrics, by: TriggerHeldBy) void {
        _ = self.trigger_reads_held[@backingInt(by)].fetchAdd(1, .monotonic);
    }

    pub fn recordRateRefused(self: *WorkflowMetrics, by: StartHeldBy) void {
        _ = self.starts_rate_refused[@backingInt(by)].fetchAdd(1, .monotonic);
    }

    pub fn recordStarted(self: *WorkflowMetrics) void {
        _ = self.started_total.fetchAdd(1, .monotonic);
        _ = self.active_runs.fetchAdd(1, .monotonic);
    }

    pub fn recordCompleted(self: *WorkflowMetrics) void {
        _ = self.completed_total.fetchAdd(1, .monotonic);
        const active = self.active_runs.load(.monotonic);
        if (active > 0) _ = self.active_runs.fetchSub(1, .monotonic);
    }

    pub fn recordFailed(self: *WorkflowMetrics) void {
        _ = self.failed_total.fetchAdd(1, .monotonic);
        const active = self.active_runs.load(.monotonic);
        if (active > 0) _ = self.active_runs.fetchSub(1, .monotonic);
    }

    pub fn recordCancelled(self: *WorkflowMetrics) void {
        _ = self.cancelled_total.fetchAdd(1, .monotonic);
        const active = self.active_runs.load(.monotonic);
        if (active > 0) _ = self.active_runs.fetchSub(1, .monotonic);
    }

    pub fn recordTimedOut(self: *WorkflowMetrics) void {
        _ = self.timed_out_total.fetchAdd(1, .monotonic);
        const active = self.active_runs.load(.monotonic);
        if (active > 0) _ = self.active_runs.fetchSub(1, .monotonic);
    }

    pub fn recordSignalDelivered(self: *WorkflowMetrics) void {
        _ = self.signals_delivered_total.fetchAdd(1, .monotonic);
    }

    pub fn recordTimerFired(self: *WorkflowMetrics) void {
        _ = self.timers_fired_total.fetchAdd(1, .monotonic);
    }

    pub fn recordStepExecuted(self: *WorkflowMetrics) void {
        _ = self.steps_executed_total.fetchAdd(1, .monotonic);
    }

    pub const GaveUp = enum { runs, memory };

    pub fn recordCallGaveUp(self: *WorkflowMetrics, by: GaveUp) void {
        _ = switch (by) {
            .runs => &self.calls_gave_up_runs_total,
            .memory => &self.calls_gave_up_memory_total,
        }.fetchAdd(1, .monotonic);
    }

    pub fn recordActionCallRetry(self: *WorkflowMetrics) void {
        _ = self.action_call_retries_total.fetchAdd(1, .monotonic);
    }

    pub fn recordAnswerWithoutCall(self: *WorkflowMetrics) void {
        _ = self.action_answers_without_call_total.fetchAdd(1, .monotonic);
    }

    pub fn scheduleAdded(self: *WorkflowMetrics) void {
        _ = self.active_schedules.fetchAdd(1, .monotonic);
    }

    pub fn scheduleRemoved(self: *WorkflowMetrics) void {
        const active = self.active_schedules.load(.monotonic);
        if (active > 0) _ = self.active_schedules.fetchSub(1, .monotonic);
    }

    pub const Snapshot = struct {
        active_runs: u64,
        started_total: u64,
        completed_total: u64,
        failed_total: u64,
        cancelled_total: u64,
        timed_out_total: u64,
        signals_delivered_total: u64,
        timers_fired_total: u64,
        step_deadline_wakes_total: u64,
        steps_executed_total: u64,
        action_call_retries_total: u64,
        calls_gave_up_runs_total: u64,
        calls_gave_up_memory_total: u64,
        action_answers_without_call_total: u64,
        active_schedules: u64,
        action_expires_held: u64,
        duties_memory_held: u64,
        duties_quota_held: u64,
        duties_share_held: u64,
        starts_rate_held: u64,
        schedule_slots_lost_total: u64,
        trigger_reads_held: [std.enums.values(TriggerHeldBy).len]u64,
        starts_rate_refused: [std.enums.values(StartHeldBy).len]u64,
    };

    pub fn snapshot(self: *const WorkflowMetrics) Snapshot {
        return .{
            .active_runs = self.active_runs.load(.monotonic),
            .started_total = self.started_total.load(.monotonic),
            .completed_total = self.completed_total.load(.monotonic),
            .failed_total = self.failed_total.load(.monotonic),
            .cancelled_total = self.cancelled_total.load(.monotonic),
            .timed_out_total = self.timed_out_total.load(.monotonic),
            .signals_delivered_total = self.signals_delivered_total.load(.monotonic),
            .timers_fired_total = self.timers_fired_total.load(.monotonic),
            .step_deadline_wakes_total = self.step_deadline_wakes_total.load(.monotonic),
            .steps_executed_total = self.steps_executed_total.load(.monotonic),
            .action_call_retries_total = self.action_call_retries_total.load(.monotonic),
            .calls_gave_up_runs_total = self.calls_gave_up_runs_total.load(.monotonic),
            .calls_gave_up_memory_total = self.calls_gave_up_memory_total.load(.monotonic),
            .action_answers_without_call_total = self.action_answers_without_call_total.load(.monotonic),
            .active_schedules = self.active_schedules.load(.monotonic),
            .action_expires_held = self.action_expires_held.load(.monotonic),
            .duties_memory_held = self.duties_memory_held.load(.monotonic),
            .duties_quota_held = self.duties_quota_held.load(.monotonic),
            .duties_share_held = self.duties_share_held.load(.monotonic),
            .starts_rate_held = self.starts_rate_held.load(.monotonic),
            .schedule_slots_lost_total = self.schedule_slots_lost_total.load(.monotonic),
            .trigger_reads_held = held: {
                var n: [std.enums.values(TriggerHeldBy).len]u64 = undefined;
                for (&n, &self.trigger_reads_held) |*to, *from| to.* = from.load(.monotonic);
                break :held n;
            },
            .starts_rate_refused = refused: {
                var n: [std.enums.values(StartHeldBy).len]u64 = undefined;
                for (&n, &self.starts_rate_refused) |*to, *from| to.* = from.load(.monotonic);
                break :refused n;
            },
        };
    }
};

// =============================================================================
// Processing Metrics
// =============================================================================

/// Processing engine metrics for observability (singleton — one per node)
/// Follows the same pattern as WorkflowMetrics: aggregate counters for all jobs.
pub const ProcessingMetrics = struct {
    /// Current active (running) jobs
    active_jobs: Atomic(u64) = Atomic(u64).init(0),
    /// Total jobs submitted
    jobs_submitted_total: Atomic(u64) = Atomic(u64).init(0),
    /// Total jobs completed (graceful stop)
    jobs_completed_total: Atomic(u64) = Atomic(u64).init(0),
    /// Total jobs failed
    jobs_failed_total: Atomic(u64) = Atomic(u64).init(0),
    /// Total jobs cancelled
    jobs_cancelled_total: Atomic(u64) = Atomic(u64).init(0),
    /// Total records processed across all jobs
    records_processed_total: Atomic(u64) = Atomic(u64).init(0),
    /// Total records dropped (late data, rejected)
    records_dropped_total: Atomic(u64) = Atomic(u64).init(0),
    /// Loop turns a shard took without sleeping only because a pipeline
    /// was due to read.
    unslept_ticks_total: Atomic(u64) = Atomic(u64).init(0),
    /// Sink batches proposed: a pipeline's writes with the cursor they move it to.
    sink_batches_total: Atomic(u64) = Atomic(u64).init(0),
    /// Records skipped because their writes don't fit one entry.
    records_too_large_total: Atomic(u64) = Atomic(u64).init(0),
    /// Total processing errors
    errors_total: Atomic(u64) = Atomic(u64).init(0),
    /// Pipeline polls that couldn't read: a sink's namespace missing, its
    /// shard halted or busy, a window of its writes unacked, a full log.
    ticks_held_total: Atomic(u64) = Atomic(u64).init(0),
    /// Pipelines waiting for a sink's namespace to be created, on every shard.
    pipelines_waiting_namespace: Atomic(u64) = Atomic(u64).init(0),

    pub fn init() ProcessingMetrics {
        return .{};
    }

    pub fn recordSubmitted(self: *ProcessingMetrics) void {
        _ = self.jobs_submitted_total.fetchAdd(1, .monotonic);
        _ = self.active_jobs.fetchAdd(1, .monotonic);
    }

    pub fn recordCompleted(self: *ProcessingMetrics) void {
        _ = self.jobs_completed_total.fetchAdd(1, .monotonic);
        const active = self.active_jobs.load(.monotonic);
        if (active > 0) _ = self.active_jobs.fetchSub(1, .monotonic);
    }

    pub fn recordFailed(self: *ProcessingMetrics) void {
        _ = self.jobs_failed_total.fetchAdd(1, .monotonic);
        const active = self.active_jobs.load(.monotonic);
        if (active > 0) _ = self.active_jobs.fetchSub(1, .monotonic);
    }

    pub fn recordCancelled(self: *ProcessingMetrics) void {
        _ = self.jobs_cancelled_total.fetchAdd(1, .monotonic);
        const active = self.active_jobs.load(.monotonic);
        if (active > 0) _ = self.active_jobs.fetchSub(1, .monotonic);
    }

    pub fn recordProcessed(self: *ProcessingMetrics, count: u64) void {
        _ = self.records_processed_total.fetchAdd(count, .monotonic);
    }

    pub fn recordDropped(self: *ProcessingMetrics) void {
        _ = self.records_dropped_total.fetchAdd(1, .monotonic);
    }

    pub fn recordDroppedN(self: *ProcessingMetrics, n: u64) void {
        _ = self.records_dropped_total.fetchAdd(n, .monotonic);
    }

    pub fn recordSinkBatch(self: *ProcessingMetrics) void {
        _ = self.sink_batches_total.fetchAdd(1, .monotonic);
    }

    /// Counted dropped too, by the caller.
    pub fn recordTooLarge(self: *ProcessingMetrics) void {
        _ = self.records_too_large_total.fetchAdd(1, .monotonic);
    }

    pub fn recordError(self: *ProcessingMetrics) void {
        _ = self.errors_total.fetchAdd(1, .monotonic);
    }

    pub fn recordHeldTick(self: *ProcessingMetrics) void {
        _ = self.ticks_held_total.fetchAdd(1, .monotonic);
    }

    /// A shard's pipelines waiting for a namespace moved from `was` to `now`.
    pub fn moveWaitingNamespace(self: *ProcessingMetrics, was: usize, now: usize) void {
        if (now > was) _ = self.pipelines_waiting_namespace.fetchAdd(now - was, .monotonic) else _ = self.pipelines_waiting_namespace.fetchSub(was - now, .monotonic);
    }

    pub const Snapshot = struct {
        active_jobs: u64,
        jobs_submitted_total: u64,
        jobs_completed_total: u64,
        jobs_failed_total: u64,
        jobs_cancelled_total: u64,
        records_processed_total: u64,
        records_dropped_total: u64,
        unslept_ticks_total: u64,
        sink_batches_total: u64,
        records_too_large_total: u64,
        errors_total: u64,
        ticks_held_total: u64,
        pipelines_waiting_namespace: u64,
    };

    pub fn snapshot(self: *const ProcessingMetrics) Snapshot {
        return .{
            .active_jobs = self.active_jobs.load(.monotonic),
            .jobs_submitted_total = self.jobs_submitted_total.load(.monotonic),
            .jobs_completed_total = self.jobs_completed_total.load(.monotonic),
            .jobs_failed_total = self.jobs_failed_total.load(.monotonic),
            .jobs_cancelled_total = self.jobs_cancelled_total.load(.monotonic),
            .records_processed_total = self.records_processed_total.load(.monotonic),
            .records_dropped_total = self.records_dropped_total.load(.monotonic),
            .unslept_ticks_total = self.unslept_ticks_total.load(.monotonic),
            .sink_batches_total = self.sink_batches_total.load(.monotonic),
            .records_too_large_total = self.records_too_large_total.load(.monotonic),
            .errors_total = self.errors_total.load(.monotonic),
            .ticks_held_total = self.ticks_held_total.load(.monotonic),
            .pipelines_waiting_namespace = self.pipelines_waiting_namespace.load(.monotonic),
        };
    }
};

// =============================================================================
// Replication Metrics
// =============================================================================

/// Peer link metrics (singleton — one per node): what the peer network
/// refused, dropped or lost. The matching log lines live at the call sites.
pub const ReplicationMetrics = struct {
    /// Connections that failed the peer handshake: strangers, a wrong
    /// secret, a broken client.
    handshake_failures_total: Atomic(u64) = Atomic(u64).init(0),
    /// Frames from an authenticated peer that failed validation; each one
    /// dropped the link.
    frames_rejected_total: Atomic(u64) = Atomic(u64).init(0),
    /// Frames the shard's queue had no room for.
    frames_dropped_total: Atomic(u64) = Atomic(u64).init(0),
    /// Peer links that went down, for any reason.
    peer_disconnects_total: Atomic(u64) = Atomic(u64).init(0),
    /// Peers dropped for not reading what was queued for them.
    slow_peer_drops_total: Atomic(u64) = Atomic(u64).init(0),
    /// Peer links up right now.
    peers_linked: Atomic(u64) = Atomic(u64).init(0),

    pub fn setPeersLinked(self: *ReplicationMetrics, n: u64) void {
        self.peers_linked.store(n, .monotonic);
    }

    pub fn recordHandshakeFailure(self: *ReplicationMetrics) void {
        _ = self.handshake_failures_total.fetchAdd(1, .monotonic);
    }
    pub fn recordFrameRejected(self: *ReplicationMetrics) void {
        _ = self.frames_rejected_total.fetchAdd(1, .monotonic);
    }
    pub fn recordFrameDropped(self: *ReplicationMetrics) void {
        _ = self.frames_dropped_total.fetchAdd(1, .monotonic);
    }
    pub fn recordPeerDisconnect(self: *ReplicationMetrics) void {
        _ = self.peer_disconnects_total.fetchAdd(1, .monotonic);
    }
    pub fn recordSlowPeerDrop(self: *ReplicationMetrics) void {
        _ = self.slow_peer_drops_total.fetchAdd(1, .monotonic);
    }

    pub fn init() ReplicationMetrics {
        return .{};
    }

    pub const Snapshot = struct {
        handshake_failures_total: u64,
        frames_rejected_total: u64,
        frames_dropped_total: u64,
        peer_disconnects_total: u64,
        slow_peer_drops_total: u64,
        peers_linked: u64,
    };

    pub fn snapshot(self: *const ReplicationMetrics) Snapshot {
        return .{
            .handshake_failures_total = self.handshake_failures_total.load(.monotonic),
            .frames_rejected_total = self.frames_rejected_total.load(.monotonic),
            .frames_dropped_total = self.frames_dropped_total.load(.monotonic),
            .peer_disconnects_total = self.peer_disconnects_total.load(.monotonic),
            .slow_peer_drops_total = self.slow_peer_drops_total.load(.monotonic),
            .peers_linked = self.peers_linked.load(.monotonic),
        };
    }
};

/// The node's memory budget, derived on shard 0 and shown as gauges, beside
/// the pool's use summed over the shards (`MetricsRegistry.poolUseBytes`).
/// Nothing is enforced against it yet. A non-zero `provisional_since_ms` means a data-holder hasn't
/// reported its memory, so the budget is frozen until it does or is removed;
/// the exposed `provisional_ms` grows with wall time until then.
pub const MemoryBudgetMetrics = struct {
    /// The budget shown now: the last committed record while provisional.
    budget_bytes: Atomic(u64) = Atomic(u64).init(0),
    /// The smallest data-holder, which sets the budget; 0 before any derive.
    governing_node: Atomic(u64) = Atomic(u64).init(0),
    /// The monotonic-ms stamp the current freeze began at, or 0 when not
    /// provisional. The duration is computed at scrape, so it grows between
    /// applies instead of standing still until the next one.
    provisional_since_ms: Atomic(u64) = Atomic(u64).init(0),
    /// The unreported data-holder freezing the budget; 0 when none.
    provisional_node: Atomic(u64) = Atomic(u64).init(0),

    pub fn set(self: *MemoryBudgetMetrics, budget_bytes: u64, governing_node: u32, provisional_since_ms: u64, provisional_node: u32) void {
        self.budget_bytes.store(budget_bytes, .monotonic);
        self.governing_node.store(governing_node, .monotonic);
        self.provisional_since_ms.store(provisional_since_ms, .monotonic);
        self.provisional_node.store(provisional_node, .monotonic);
    }

    pub fn init() MemoryBudgetMetrics {
        return .{};
    }

    pub const Snapshot = struct {
        budget_bytes: u64,
        governing_node: u64,
        provisional_since_ms: u64,
        provisional_node: u64,

        /// Milliseconds the budget has been provisional as of `now_ms`
        /// (monotonic); 0 when not provisional.
        pub fn provisionalMs(self: Snapshot, now_ms: u64) u64 {
            if (self.provisional_since_ms == 0) return 0;
            return if (now_ms > self.provisional_since_ms) now_ms - self.provisional_since_ms else 0;
        }
    };

    pub fn snapshot(self: *const MemoryBudgetMetrics) Snapshot {
        return .{
            .budget_bytes = self.budget_bytes.load(.monotonic),
            .governing_node = self.governing_node.load(.monotonic),
            .provisional_since_ms = self.provisional_since_ms.load(.monotonic),
            .provisional_node = self.provisional_node.load(.monotonic),
        };
    }
};

/// Server-level metrics (connections, subscriptions, commands, etc.)
pub const ServerMetrics = struct {
    /// Current active connections
    connections: Atomic(u64) = Atomic(u64).init(0),
    /// Current active subscriptions
    subscriptions: Atomic(u64) = Atomic(u64).init(0),
    /// Total commands processed
    commands_total: Atomic(u64) = Atomic(u64).init(0),
    /// Total bytes received
    bytes_received: Atomic(u64) = Atomic(u64).init(0),
    /// Total bytes sent
    bytes_sent: Atomic(u64) = Atomic(u64).init(0),
    /// Clients refused for being built from another protocol version or table
    client_version_refused: Atomic(u64) = Atomic(u64).init(0),
    /// Connections accepted and closed at once because the node was at its
    /// connection cap. A rising count means clients are being turned away;
    /// raise `max_connections`, or what set it (the start log says: the
    /// open-file limit, or memory), or look at which clients have connections
    /// open.
    connections_rejected_total: Atomic(u64) = Atomic(u64).init(0),
    /// Connections closed because a request they began wasn't sent in full
    /// within `request_receive_timeout_ms`.
    receive_timeouts_total: Atomic(u64) = Atomic(u64).init(0),
    /// Connections closed because their client took none of its answers for
    /// 30 s.
    write_stalls_total: Atomic(u64) = Atomic(u64).init(0),
    /// Connections accepted and closed at once because their address already
    /// held `max_connections_per_address`. Rising means one source (or a
    /// proxy in front of many) opens more connections than the cap.
    connections_rejected_per_address_total: Atomic(u64) = Atomic(u64).init(0),
    /// Enqueues this node applied under caps other than its own `[queues]`
    /// settings: the leader that proposed them has different ones, and
    /// governs. Nonzero means the nodes' settings differ.
    queue_cap_mismatch_total: Atomic(u64) = Atomic(u64).init(0),
    /// Namespace ids other shards hold data under that shard 0's log has no
    /// create for (a lost log tail): that data is out of reach. /status
    /// lists them.
    namespace_ids_unknown: Atomic(u64) = Atomic(u64).init(0),
    /// Directories this start found open to other users (the data
    /// directory's root and its shards') and made owner-only.
    data_dir_tightened: Atomic(u64) = Atomic(u64).init(0),
    /// Directories this start found open to other users and could not make
    /// owner-only.
    data_dir_left_open: Atomic(u64) = Atomic(u64).init(0),
    /// Server start timestamp (ms)
    start_time_ms: i64,

    pub fn init() ServerMetrics {
        return .{
            .start_time_ms = @import("stdx").time.milliTimestamp(),
        };
    }

    pub fn connectionOpened(self: *ServerMetrics) void {
        _ = self.connections.fetchAdd(1, .monotonic);
    }

    pub fn connectionClosed(self: *ServerMetrics) void {
        _ = self.connections.fetchSub(1, .monotonic);
    }

    pub fn subscriptionAdded(self: *ServerMetrics) void {
        _ = self.subscriptions.fetchAdd(1, .monotonic);
    }

    pub fn subscriptionRemoved(self: *ServerMetrics) void {
        _ = self.subscriptions.fetchSub(1, .monotonic);
    }

    pub fn recordCommand(self: *ServerMetrics) void {
        _ = self.commands_total.fetchAdd(1, .monotonic);
    }

    pub fn recordClientVersionRefused(self: *ServerMetrics) void {
        _ = self.client_version_refused.fetchAdd(1, .monotonic);
    }

    pub fn recordReceiveTimeout(self: *ServerMetrics) void {
        _ = self.receive_timeouts_total.fetchAdd(1, .monotonic);
    }

    pub fn recordWriteStall(self: *ServerMetrics) void {
        _ = self.write_stalls_total.fetchAdd(1, .monotonic);
    }

    pub fn recordConnectionRejected(self: *ServerMetrics) void {
        _ = self.connections_rejected_total.fetchAdd(1, .monotonic);
    }

    pub fn recordConnectionRejectedForAddress(self: *ServerMetrics) void {
        _ = self.connections_rejected_per_address_total.fetchAdd(1, .monotonic);
    }

    pub fn recordQueueCapMismatch(self: *ServerMetrics) void {
        _ = self.queue_cap_mismatch_total.fetchAdd(1, .monotonic);
    }

    pub fn recordBytesReceived(self: *ServerMetrics, bytes: u64) void {
        _ = self.bytes_received.fetchAdd(bytes, .monotonic);
    }

    pub fn recordBytesSent(self: *ServerMetrics, bytes: u64) void {
        _ = self.bytes_sent.fetchAdd(bytes, .monotonic);
    }

    pub fn uptimeSeconds(self: *const ServerMetrics) u64 {
        const now = @import("stdx").time.milliTimestamp();
        return @intCast(@divFloor(now - self.start_time_ms, 1000));
    }

    pub const Snapshot = struct {
        connections: u64,
        subscriptions: u64,
        commands_total: u64,
        bytes_received: u64,
        bytes_sent: u64,
        client_version_refused: u64,
        connections_rejected_total: u64,
        receive_timeouts_total: u64,
        write_stalls_total: u64,
        connections_rejected_per_address_total: u64,
        queue_cap_mismatch_total: u64,
        namespace_ids_unknown: u64,
        data_dir_tightened: u64,
        data_dir_left_open: u64,
        uptime_seconds: u64,
    };

    pub fn snapshot(self: *const ServerMetrics) Snapshot {
        return .{
            .connections = self.connections.load(.monotonic),
            .subscriptions = self.subscriptions.load(.monotonic),
            .commands_total = self.commands_total.load(.monotonic),
            .bytes_received = self.bytes_received.load(.monotonic),
            .bytes_sent = self.bytes_sent.load(.monotonic),
            .client_version_refused = self.client_version_refused.load(.monotonic),
            .connections_rejected_total = self.connections_rejected_total.load(.monotonic),
            .receive_timeouts_total = self.receive_timeouts_total.load(.monotonic),
            .write_stalls_total = self.write_stalls_total.load(.monotonic),
            .connections_rejected_per_address_total = self.connections_rejected_per_address_total.load(.monotonic),
            .queue_cap_mismatch_total = self.queue_cap_mismatch_total.load(.monotonic),
            .namespace_ids_unknown = self.namespace_ids_unknown.load(.monotonic),
            .data_dir_tightened = self.data_dir_tightened.load(.monotonic),
            .data_dir_left_open = self.data_dir_left_open.load(.monotonic),
            .uptime_seconds = self.uptimeSeconds(),
        };
    }
};

// =============================================================================
// Per-Shard Metrics
// =============================================================================

/// The most namespaces a shard's log-bytes series names; the rest sum under
/// `LogTop.REST`, so the series stay bounded however many namespaces write.
pub const LOG_TOP = 64;

/// A shard's log bytes by namespace, as its last reclaim pass published
/// them: the top `LOG_TOP` and the rest. The shard picks them off its hot
/// path; a scrape only copies them out.
pub const LogTop = struct {
    pub const NAME_MAX = @import("../protocol/limits.zig").MAX_NAMESPACE_NAME;
    /// The remainder's label: a leading '_' is refused in a name, so no
    /// namespace has it.
    pub const REST = "_other";
    pub const Row = struct { name: [NAME_MAX]u8 = undefined, name_len: u8 = 0, bytes: u64 = 0 };

    mutex: @import("stdx").Mutex = .{},
    rows: [LOG_TOP]Row = @splat(.{}),
    len: usize = 0,
    other: u64 = 0,
    published: bool = false,

    /// Replaces what's shown with `rows` (most first) and `other`.
    pub fn publish(self: *LogTop, rows: []const Row, other: u64) void {
        self.mutex.lock();
        defer self.mutex.unlock();
        const n = @min(rows.len, LOG_TOP);
        @memcpy(self.rows[0..n], rows[0..n]);
        self.len = n;
        self.other = other;
        self.published = true;
    }

    fn write(self: *LogTop, writer: anytype, shard_id: u16) !void {
        self.mutex.lock();
        defer self.mutex.unlock();
        if (!self.published) return;
        for (self.rows[0..self.len]) |r| try writer.print("flo_namespace_log_bytes{{shard_id=\"{d}\",namespace=\"{f}\"}} {d}\n", .{ shard_id, labelValue(r.name[0..r.name_len]), r.bytes });
        try writer.print("flo_namespace_log_bytes{{shard_id=\"{d}\",namespace=\"" ++ REST ++ "\"}} {d}\n", .{ shard_id, self.other });
    }
};

/// How far a shard's log could be reclaimed, as its last reclaim pass
/// worked it out: shared by its metrics and /status. Nothing is shown
/// before the first pass.
pub const Reclaim = struct {
    pub const TERMS = [_][]const u8{ "snapshot", "applied", "peers", "streams" };
    pub const ROLES = [_][]const u8{ "leader", "follower" };

    /// Odd while a pass's values are being written: a reader that saw it
    /// odd, or saw it move, reads again, so it never mixes two passes.
    seq: Atomic(u64) = .init(0),
    /// When the pass finished, monotonic ms; 0 before the first.
    finished_ms: Atomic(u64) = .init(0),
    /// When a pass last went over every stream, monotonic ms; 0 before.
    full_ms: Atomic(u64) = .init(0),
    through: Atomic(u64) = .init(0),
    binding: Atomic(u8) = .init(0),
    role: Atomic(u8) = .init(0),
    /// The least log index a live stream record points into; 0 for none.
    stream_pin: Atomic(u64) = .init(0),
    pinned_bytes: Atomic(u64) = .init(0),
    skipped: Atomic(u64) = .init(0),

    pub const Value = struct { finished_ms: u64, full_ms: u64 = 0, through: u64, binding: u8, role: u8, stream_pin: u64, pinned_bytes: u64, skipped: u64 };

    /// One writer: the shard's own thread.
    pub fn set(self: *Reclaim, v: Value) void {
        // Each field's store releases, so a reader that sees a field's new
        // value also sees the odd seq before it, and retries: a scrape
        // never mixes two passes, on any CPU.
        _ = self.seq.fetchAdd(1, .acq_rel);
        defer _ = self.seq.fetchAdd(1, .release);
        self.through.store(v.through, .release);
        self.binding.store(v.binding, .release);
        self.role.store(v.role, .release);
        self.stream_pin.store(v.stream_pin, .release);
        self.pinned_bytes.store(v.pinned_bytes, .release);
        self.skipped.store(v.skipped, .release);
        self.full_ms.store(v.full_ms, .release);
        self.finished_ms.store(v.finished_ms, .release);
    }

    pub fn get(self: *const Reclaim) Value {
        while (true) {
            const before = self.seq.load(.acquire);
            const v = self.read();
            if (before & 1 == 0 and self.seq.load(.acquire) == before) return v;
            std.atomic.spinLoopHint();
        }
    }

    fn read(self: *const Reclaim) Value {
        return .{ .finished_ms = self.finished_ms.load(.acquire), .full_ms = self.full_ms.load(.acquire), .through = self.through.load(.acquire), .binding = self.binding.load(.acquire), .role = self.role.load(.acquire), .stream_pin = self.stream_pin.load(.acquire), .pinned_bytes = self.pinned_bytes.load(.acquire), .skipped = self.skipped.load(.acquire) };
    }

    pub fn termName(v: Value) []const u8 {
        return if (v.binding < TERMS.len) TERMS[v.binding] else "unknown";
    }

    pub fn roleName(v: Value) []const u8 {
        return if (v.role < ROLES.len) ROLES[v.role] else "unknown";
    }
};

/// Why a bar was passed with no snapshot started, as its metric labels it.
pub const SNAPSHOT_SKIPS = [_][]const u8{ "busy", "too_large", "memory", "backing_off", "backlog", "cooling" };
/// How a snapshot that was started ended.
pub const SNAPSHOT_ENDS = [_][]const u8{ "written", "abandoned", "failed", "dropped", "superseded", "already_written" };

/// Per-shard metrics for the thread-per-shard architecture.
///
/// Each CPU-pinned shard thread updates its own ShardMetrics instance via
/// lock-free atomics. The dedicated metrics HTTP thread reads all shard
/// instances during Prometheus export — no mutex contention on the hot path.
///
/// Usage:
/// ```zig
/// // During node startup (once)
/// try registry.initShards(num_cpus);
///
/// // In each shard thread
/// const my_metrics = registry.shardMetrics(shard_id).?;
/// my_metrics.recordCommand();
/// my_metrics.recordBytesReceived(1024);
/// ```
pub const ShardMetrics = struct {
    shard_id: u16,
    /// Log bytes by namespace (`LogTop`).
    log_top: LogTop = .{},
    reclaim: Reclaim = .{},

    /// Current active connections owned by this shard
    connections: Atomic(u64) = Atomic(u64).init(0),
    /// Total commands processed on this shard
    commands_total: Atomic(u64) = Atomic(u64).init(0),
    /// Total bytes received on this shard
    bytes_received: Atomic(u64) = Atomic(u64).init(0),
    /// Total bytes sent from this shard
    bytes_sent: Atomic(u64) = Atomic(u64).init(0),
    /// Current subscriptions on this shard
    subscriptions: Atomic(u64) = Atomic(u64).init(0),
    /// Reactor event loop iterations (measures utilization)
    reactor_loops: Atomic(u64) = Atomic(u64).init(0),
    /// Total inbox messages processed
    inbox_processed: Atomic(u64) = Atomic(u64).init(0),
    /// Current inbox messages pending (snapshot gauge), as the shard last
    /// saw after a drain; `live_pending` is read instead when set.
    inbox_pending: Atomic(u64) = Atomic(u64).init(0),
    /// Reads the shard's inbox depth at scrape time, from any thread, so a
    /// shard that has stopped draining still shows what waits for it.
    live_pending: ?LivePending = null,
    /// Client requests this shard has sent to other shards and not yet had
    /// answered.
    cross_shard_in_flight: Atomic(u64) = Atomic(u64).init(0),
    /// Requests to another shard refused at once, before they ran, for want
    /// of a reply slot or of room in its inbox, by class (`CrossShardClass`).
    cross_shard_overloaded: [3]Atomic(u64) = @splat(Atomic(u64).init(0)),
    /// Client requests refused before they were sent to another shard, by
    /// which bound stopped them (`ForwardRefused`).
    forward_refused: [4]Atomic(u64) = @splat(Atomic(u64).init(0)),
    /// Reads a follower found no stream or series for, by op and by how
    /// they were answered (`ReadMiss`).
    read_misses: [2][2]Atomic(u64) = @splat(@splat(Atomic(u64).init(0))),
    /// Hand-backs no client waits on, refused at propose, by kind and by
    /// what became of them (`HandBackOutcome`).
    handbacks: [2][2]Atomic(u64) = @splat(@splat(Atomic(u64).init(0))),
    /// Answers dropped for want of a reply slot or of room on the asker's
    /// reply ring. Both are reserved before every request, so a count means
    /// an answer came twice or long after its slot expired.
    replies_dropped: Atomic(u64) = Atomic(u64).init(0),
    /// Removal notices received, by what became of each (`RemovalOutcome`).
    removal_notices: [4]Atomic(u64) = @splat(Atomic(u64).init(0)),
    /// Requests whose handler neither answered nor parked them; each was
    /// answered internal_error. A count is a handler bug.
    handler_no_answer: Atomic(u64) = Atomic(u64).init(0),
    /// Stream appends a read had to skip: in neither hot nor warm storage,
    /// or not a well-formed batch.
    stream_skipped_appends: Atomic(u64) = Atomic(u64).init(0),
    /// KV transactions dropped for going unused too long: a client began
    /// one and neither committed nor rolled it back.
    kv_txns_reaped: Atomic(u64) = Atomic(u64).init(0),
    /// Client requests another shard did not answer by their deadline;
    /// clients still connected were told.
    cross_shard_timeouts: Atomic(u64) = Atomic(u64).init(0),
    /// Gathers ended because a part went unanswered past its deadline.
    gather_timeouts: Atomic(u64) = Atomic(u64).init(0),
    /// Raft frames dropped as from a node no config names; rounds asking
    /// members for their committed config; vouches taken; and the index of
    /// the vouched config while it holds (0 for none).
    stranger_frames_dropped: Atomic(u64) = Atomic(u64).init(0),
    vouch_asks: Atomic(u64) = Atomic(u64).init(0),
    vouches_taken: Atomic(u64) = Atomic(u64).init(0),
    vouched_config_index: Atomic(u64) = Atomic(u64).init(0),
    /// How long the oldest unanswered request to another shard has waited,
    /// in seconds, blocking reads aside, as of the last sweep.
    oldest_cross_shard_wait_s: Atomic(u64) = Atomic(u64).init(0),
    /// Connections not being read, by why (`PAUSE_REASONS`): their next
    /// request waits for room to go to another shard, their answers are
    /// unsent, they were refused too often, or the shard is short of room.
    connections_paused: [PAUSE_REASONS.len]Atomic(u64) = @splat(Atomic(u64).init(0)),
    /// On a leader, how far its clock was from the last stamp it gave, in
    /// ms: positive when the voters' clock held the stamp back, negative
    /// when its own clock was behind the log's time.
    stamp_skew_ms: Atomic(i64) = Atomic(i64).init(0),
    /// Entries and segments lost without anyone being told, by path
    /// (`silent_loss.Path`), as the shard last published them.
    silent_loss: [silent_loss.PATH_COUNT]Atomic(u64) = @splat(Atomic(u64).init(0)),
    /// Entries refused for repeating an index the partition holds: no loss,
    /// but a writer bug.
    duplicate_index: Atomic(u64) = Atomic(u64).init(0),
    /// Processing jobs held as failed: stored jobs that couldn't be rebuilt.
    processing_failed_jobs: Atomic(u64) = Atomic(u64).init(0),
    /// Running processing jobs this node holds without pipelines.
    processing_held_jobs: Atomic(u64) = Atomic(u64).init(0),
    /// Leader duties held back, and how long the oldest has been.
    duties_held: Atomic(u64) = Atomic(u64).init(0),
    duty_oldest_held_ms: Atomic(u64) = Atomic(u64).init(0),
    /// Flush-to-disk failures: the cumulative count of failed attempts (in sync
    /// mode one per request while a disk is down, so it tracks traffic, not
    /// distinct incidents), and how long the current run of failures has lasted
    /// in ms (0 while flushes succeed), computed at publish so a reader and
    /// Prometheus see a plain duration, not a raw clock reading.
    persist_failures: Atomic(u64) = Atomic(u64).init(0),
    flushes_failing_for_ms: Atomic(u64) = Atomic(u64).init(0),
    /// Poll arms that could not be placed even after the reactor's retries (a
    /// dropped multishot re-arm, a writable arm, or an interest change; the kind
    /// is in the log). A re-arm is deferred to the next tick and a stuck client
    /// fd is then closed; a fresh registration is closed. Sums the shard's own
    /// arm failures and the reactor's deferred re-arms. Watch it for reactor
    /// back-pressure under load.
    arm_failures: Atomic(u64) = Atomic(u64).init(0),
    /// Times a client's connection stopped being read for the refusals it
    /// had been answered (`Shard.throttleIfSpent`).
    connection_throttles: Atomic(u64) = Atomic(u64).init(0),
    /// Reactor completions dropped because their generation no longer matched the
    /// live source — a poll event for an fd that was closed and reused since. A
    /// nonzero value means fd-reuse races are happening and being caught before
    /// they misroute to the wrong connection.
    stale_events_dropped: Atomic(u64) = Atomic(u64).init(0),
    /// Reactor poll cancels rejected for an unexpected reason. Their CQEs are
    /// otherwise skipped, so this is the only sign. -ENOENT (a poll the kernel
    /// already ended) is expected and not counted, so a nonzero value is a real
    /// rejection, e.g. a kernel ABI or SQE encoding mismatch.
    reactor_internal_op_failures: Atomic(u64) = Atomic(u64).init(0),
    /// After the reactor's last flush: fds whose poll arm the ring refused,
    /// waiting for the next poll, and removed fds whose poll cancel could not
    /// be submitted. Both 0 in a healthy run.
    reactor_poll_changes_pending: Atomic(u64) = Atomic(u64).init(0),
    reactor_orphans_pending: Atomic(u64) = Atomic(u64).init(0),
    /// Snapshot bars passed without a snapshot by a leader still applying
    /// earlier terms (cumulative).
    snapshot_skipped_leader_not_ready: Atomic(u64) = Atomic(u64).init(0),
    /// Bars passed with no snapshot started, by `SNAPSHOT_SKIPS`' reason,
    /// and snapshots started, by how they ended (`SNAPSHOT_ENDS`); all zero
    /// on a shard that writes none.
    snapshot_skipped: [SNAPSHOT_SKIPS.len]Atomic(u64) = @splat(Atomic(u64).init(0)),
    snapshot_ended: [SNAPSHOT_ENDS.len]Atomic(u64) = @splat(Atomic(u64).init(0)),
    /// Bars seen since the last root was written, and that root's age.
    snapshot_bars_since_root: Atomic(u64) = Atomic(u64).init(0),
    snapshot_root_age_ms: Atomic(u64) = Atomic(u64).init(0),
    /// Snapshots on disk above the last one written, as that write found them.
    snapshots_above_log: Atomic(u64) = Atomic(u64).init(0),
    /// The snapshot the shard started from, 0 for none, and the newer ones
    /// it passed over as no good, by reason. Set at boot.
    snapshot_start_index: Atomic(u64) = Atomic(u64).init(0),
    snapshot_start_no_good: [SNAPSHOT_REFUSALS.len]Atomic(u64) = @splat(Atomic(u64).init(0)),
    /// Time-series points the shard holds, and the store bytes they take.
    ts_points: Atomic(u64) = Atomic(u64).init(0),
    ts_point_bytes: Atomic(u64) = Atomic(u64).init(0),
    /// The shard's memory-pool use: the resident bytes of the families the
    /// pool is charged for (`budget/pool.zig`).
    pool_use_bytes: Atomic(u64) = Atomic(u64).init(0),
    /// The share of the budget this shard is bound to, or 0 while none is
    /// bound (nothing is enforced then).
    pool_share_bytes: Atomic(u64) = Atomic(u64).init(0),
    /// Client writes refused here as past the shard's share, since start.
    memory_refusals: Atomic(u64) = Atomic(u64).init(0),
    /// History usage subtracts past zero (a Flo bug), since start.
    history_usage_drift: Atomic(u64) = Atomic(u64).init(0),
    /// Run-history reserve lowers past zero (a Flo bug), since start.
    quota_reserve_drift: Atomic(u64) = Atomic(u64).init(0),
    /// Starts, invokes and signals refused here at a namespace's run-history
    /// quota, since start.
    quota_refusals: Atomic(u64) = Atomic(u64).init(0),
    /// Starts and invokes refused, and calls answered, at a namespace's run
    /// limit and at the shard's full run budget, and runs-held moves past
    /// zero or a reserve (a Flo bug), since start.
    share_refusals_own: Atomic(u64) = Atomic(u64).init(0),
    share_refusals_full: Atomic(u64) = Atomic(u64).init(0),
    share_drift: Atomic(u64) = Atomic(u64).init(0),
    /// The shard's run budget and a namespace's limit (0 while no share is
    /// bound), the bytes its namespaces' runs hold, and how many hold any.
    run_budget_bytes: Atomic(u64) = Atomic(u64).init(0),
    run_limit_bytes: Atomic(u64) = Atomic(u64).init(0),
    run_bytes: Atomic(u64) = Atomic(u64).init(0),
    run_namespaces: Atomic(u64) = Atomic(u64).init(0),
    /// Workflow runs whose steps this shard's leader holds at their
    /// namespace's run-history quota, as of its last pass; 0 off a leader.
    quota_held_runs: Atomic(u64) = Atomic(u64).init(0),
    /// Runs a run list passed over, its index row there but the run gone
    /// or its entry unlistable (a Flo bug): workflow runs, action runs.
    runs_unlisted: [2]Atomic(u64) = @splat(Atomic(u64).init(0)),
    /// Time-series points this node applied behind their field's newest
    /// time, past each lateness edge, since it started.
    ts_late: [TS_LATE_EDGES.len]Atomic(u64) = @splat(Atomic(u64).init(0)),
    /// Channel messages refused here as their sender's bug, by reason
    /// (`contract.store.SenderBug`): moved, bad payload, wrong origin.
    channel_sender_bugs: [SENDER_BUGS]Atomic(u64) = @splat(Atomic(u64).init(0)),
    /// A sink's channel messages refused here for good by their target,
    /// by reason, summed over the shards that sent them.
    channel_sink_refusals: std.EnumArray(Reason, Atomic(u64)) = .initFill(Atomic(u64).init(0)),
    /// Sink writes a repair skipped, and their bytes.
    channel_sink_skipped_writes: Atomic(u64) = .init(0),
    channel_sink_skipped_bytes: Atomic(u64) = .init(0),
    /// Payload bytes of the channel messages this shard sent and hasn't
    /// trimmed yet, over every channel (gauge).
    channel_outbox_bytes: Atomic(u64) = Atomic(u64).init(0),
    /// Channel messages parked here for a full target (gauges), the targets
    /// they wait on, and how long the longest-waiting target has waited.
    channel_parked_messages: Atomic(u64) = Atomic(u64).init(0),
    channel_parked_bytes: Atomic(u64) = Atomic(u64).init(0),
    channel_parked_targets: Atomic(u64) = Atomic(u64).init(0),
    channel_parked_oldest_ms: Atomic(u64) = Atomic(u64).init(0),
    /// The last snapshot bar's index, and the logical bytes applied since.
    bar_last: Atomic(u64) = Atomic(u64).init(0),
    bar_bytes: Atomic(u64) = Atomic(u64).init(0),
    /// Orphans a bulk delete sent but couldn't note as sent, out of memory:
    /// each may be sent again once, which takes nothing more.
    bulk_orphan_note_failures: Atomic(u64) = Atomic(u64).init(0),
    /// HARDSTATE writes (term + vote) that could not be persisted (cumulative),
    /// and how long the current run of failures has lasted in ms (0 while they
    /// persist), computed at publish. While a run holds, each unpersisted vote
    /// or term change is refused; the next good persist ends the run.
    hardstate_failures: Atomic(u64) = Atomic(u64).init(0),
    hardstate_failing_for_ms: Atomic(u64) = Atomic(u64).init(0),
    /// Times the in-memory segment buffer could not grow (out of memory) on a
    /// Raft append — committed or not — cumulative, and how long the current run
    /// has lasted in ms (0 while buffering succeeds), computed at publish. The
    /// entry is not buffered for the next flush; free memory, then restart or
    /// resync.
    buffer_failures: Atomic(u64) = Atomic(u64).init(0),
    buffer_failing_for_ms: Atomic(u64) = Atomic(u64).init(0),
    /// How long a disk-staging gap has been open under async_flush (0 when
    /// none): writes at or past it are held, not acked, until it fills. A
    /// duration, computed at publish, like `flushes_failing_for_ms`.
    gap_open_for_ms: Atomic(u64) = Atomic(u64).init(0),
    /// 1 while the shard is offline on this node.
    offline: Atomic(u8) = Atomic(u8).init(0),
    /// 1 while a committed entry cannot be read to apply it. Alert on this:
    /// the shard serves nothing fresh until it clears.
    read_blocked: Atomic(u8) = Atomic(u8).init(0),
    /// How many times a committed read began blocking, and how long the shard
    /// has spent blocked in total (counted when a block clears or turns to
    /// damage). An in-progress block's elapsed time is in `/status`.
    read_blocks_total: Atomic(u64) = Atomic(u64).init(0),
    /// Accumulated in milliseconds so a sub-second block is not lost; exposed
    /// as float seconds.
    read_blocked_ms_total: Atomic(u64) = Atomic(u64).init(0),

    /// Requests a node asking for keys would refuse, by why.
    would_deny: [WOULD_DENY.len]Atomic(u64) = @splat(Atomic(u64).init(0)),
    /// Requests another shard sent here that this one judges differently,
    /// each a bug but the last.
    judged_apart: [JUDGED_APART.len]Atomic(u64) = @splat(Atomic(u64).init(0)),
    /// Requests in a KV transaction from another client than began it, or
    /// begun by the same connection before it sent its key.
    kv_txn_other_client: Atomic(u64) = Atomic(u64).init(0),
    const WOULD_DENY = @typeInfo(WouldDeny).@"enum".field_names;
    const JUDGED_APART = @typeInfo(JudgedApart).@"enum".field_names;
    pub const JudgedApart = enum {
        /// It was let in there and would be refused here.
        refused_here,
        allowed_here,
        /// Either, by a newer copy of the key table.
        newer_table,
        /// Refused here as denied on this node: before a shard sees a denial
        /// it lets a request or two through, and one that never does shows as
        /// a count that keeps growing.
        denied,
    };

    /// Labels for `connections_paused`: the shard's wait reasons, in order,
    /// then paused for unsent answers, throttled for their refusals, and
    /// resting after one for want of room.
    pub const PAUSE_REASONS = [_][]const u8{ "in_flight", "blocking_reads", "reply_capacity", "inbox", "namespace_ask", "earlier_write", "unsent_answers", "refusals", "shortage" };

    pub const CrossShardClass = enum(u2) { client_forward, engine, gather };
    pub const ReadMissOp = enum(u1) { stream_read, ts_read };
    /// Sent to the leader, or answered here, stale, past the forwards a
    /// follower may hold.
    pub const ReadMiss = enum(u1) { leader, stale };

    pub fn recordReadMiss(self: *ShardMetrics, op: ReadMissOp, how: ReadMiss) void {
        _ = self.read_misses[@backingInt(op)][@backingInt(how)].fetchAdd(1, .monotonic);
    }

    /// A consumer group's records, or an action's run.
    pub const HandBackKind = enum(u1) { group, action };
    /// Proposed on a later try, or given up (its lease's expiry returns it).
    pub const HandBackOutcome = enum(u1) { retried, dropped };

    pub fn recordHandBack(self: *ShardMetrics, kind: HandBackKind, outcome: HandBackOutcome) void {
        _ = self.handbacks[@backingInt(kind)][@backingInt(outcome)].fetchAdd(1, .monotonic);
    }

    pub const LivePending = struct {
        ctx: *const anyopaque,
        read: *const fn (ctx: *const anyopaque) u64,
    };

    pub fn init(id: u16) ShardMetrics {
        return .{ .shard_id = id };
    }

    // --- Convenience update methods (called by shard threads) ---

    pub fn connectionThrottled(self: *ShardMetrics) void {
        _ = self.connection_throttles.fetchAdd(1, .monotonic);
    }

    pub fn connectionOpened(self: *ShardMetrics) void {
        _ = self.connections.fetchAdd(1, .monotonic);
    }

    pub fn connectionClosed(self: *ShardMetrics) void {
        _ = self.connections.fetchSub(1, .monotonic);
    }

    pub fn recordCommand(self: *ShardMetrics) void {
        _ = self.commands_total.fetchAdd(1, .monotonic);
    }

    pub fn recordBytesReceived(self: *ShardMetrics, bytes: u64) void {
        _ = self.bytes_received.fetchAdd(bytes, .monotonic);
    }

    pub fn recordBytesSent(self: *ShardMetrics, bytes: u64) void {
        _ = self.bytes_sent.fetchAdd(bytes, .monotonic);
    }

    pub fn subscriptionAdded(self: *ShardMetrics) void {
        _ = self.subscriptions.fetchAdd(1, .monotonic);
    }

    pub fn subscriptionRemoved(self: *ShardMetrics) void {
        _ = self.subscriptions.fetchSub(1, .monotonic);
    }

    pub fn recordReactorLoop(self: *ShardMetrics) void {
        _ = self.reactor_loops.fetchAdd(1, .monotonic);
    }

    pub fn recordInboxProcessed(self: *ShardMetrics, count: u64) void {
        _ = self.inbox_processed.fetchAdd(count, .monotonic);
    }

    pub fn setInboxPending(self: *ShardMetrics, count: u64) void {
        self.inbox_pending.store(count, .monotonic);
    }

    pub fn setCrossShardInFlight(self: *ShardMetrics, count: u64) void {
        self.cross_shard_in_flight.store(count, .monotonic);
    }

    /// Why a client request wasn't sent to another shard: its reply slots
    /// there were taken, this shard's share of that shard's inbox was
    /// unread, that inbox's ring was full, or its connection's blocking
    /// reads were at their cap.
    pub const ForwardRefused = enum(u2) { target_busy, share_spent, ring_full, blocking_reads };

    pub fn recordForwardRefused(self: *ShardMetrics, why: ForwardRefused) void {
        _ = self.forward_refused[@backingInt(why)].fetchAdd(1, .monotonic);
    }

    pub fn recordCrossShardOverloaded(self: *ShardMetrics, class: CrossShardClass) void {
        _ = self.cross_shard_overloaded[@backingInt(class)].fetchAdd(1, .monotonic);
    }

    pub fn setOldestCrossShardWait(self: *ShardMetrics, seconds: u64) void {
        self.oldest_cross_shard_wait_s.store(seconds, .monotonic);
    }

    pub fn recordCrossShardTimeout(self: *ShardMetrics) void {
        _ = self.cross_shard_timeouts.fetchAdd(1, .monotonic);
    }

    pub fn recordGatherTimeout(self: *ShardMetrics) void {
        _ = self.gather_timeouts.fetchAdd(1, .monotonic);
    }

    pub fn setVouch(self: *ShardMetrics, strangers: u64, asks: u64, taken: u64, vouched_index: u64) void {
        self.stranger_frames_dropped.store(strangers, .monotonic);
        self.vouch_asks.store(asks, .monotonic);
        self.vouches_taken.store(taken, .monotonic);
        self.vouched_config_index.store(vouched_index, .monotonic);
    }

    pub fn setConnectionsPaused(self: *ShardMetrics, counts: [PAUSE_REASONS.len]u64) void {
        for (counts, &self.connections_paused) |n, *g| g.store(n, .monotonic);
    }

    pub fn recordWouldDeny(self: *ShardMetrics, why: WouldDeny) void {
        _ = self.would_deny[@backingInt(why) - 1].fetchAdd(1, .monotonic);
    }

    pub fn recordJudgedApart(self: *ShardMetrics, how: JudgedApart) void {
        _ = self.judged_apart[@backingInt(how)].fetchAdd(1, .monotonic);
    }

    pub fn recordKvTxnOtherClient(self: *ShardMetrics) void {
        _ = self.kv_txn_other_client.fetchAdd(1, .monotonic);
    }

    pub const RemovalOutcome = enum(u2) { counted, duplicate, ignored, conflict };

    pub fn recordRemovalNotice(self: *ShardMetrics, outcome: RemovalOutcome) void {
        _ = self.removal_notices[@backingInt(outcome)].fetchAdd(1, .monotonic);
    }

    pub fn recordReplyDropped(self: *ShardMetrics) void {
        _ = self.replies_dropped.fetchAdd(1, .monotonic);
    }

    pub fn recordHandlerNoAnswer(self: *ShardMetrics) void {
        _ = self.handler_no_answer.fetchAdd(1, .monotonic);
    }

    pub fn setSilentLoss(self: *ShardMetrics, counts: [silent_loss.PATH_COUNT]u64, duplicate_index: u64, offline: bool) void {
        for (counts, &self.silent_loss) |n, *c| c.store(n, .monotonic);
        self.duplicate_index.store(duplicate_index, .monotonic);
        self.offline.store(@intFromBool(offline), .monotonic);
    }

    pub fn setStampSkew(self: *ShardMetrics, ms: i64) void {
        self.stamp_skew_ms.store(ms, .monotonic);
    }

    /// A committed read just began blocking.
    pub fn recordReadBlockStart(self: *ShardMetrics) void {
        _ = self.read_blocks_total.fetchAdd(1, .monotonic);
    }

    /// A block ended (cleared or turned to damage) after `ms` blocked.
    pub fn recordReadBlockEnd(self: *ShardMetrics, ms: u64) void {
        _ = self.read_blocked_ms_total.fetchAdd(ms, .monotonic);
    }

    /// 1 while a committed read is blocked, 0 otherwise.
    pub fn setReadBlocked(self: *ShardMetrics, blocked: bool) void {
        self.read_blocked.store(@intFromBool(blocked), .monotonic);
    }

    pub fn recordStreamSkippedAppend(self: *ShardMetrics) void {
        _ = self.stream_skipped_appends.fetchAdd(1, .monotonic);
    }

    pub fn recordKvTxnsReaped(self: *ShardMetrics, n: u64) void {
        _ = self.kv_txns_reaped.fetchAdd(n, .monotonic);
    }

    pub const Snapshot = struct {
        shard_id: u16,
        connections: u64,
        commands_total: u64,
        bytes_received: u64,
        bytes_sent: u64,
        subscriptions: u64,
        reactor_loops: u64,
        inbox_processed: u64,
        inbox_pending: u64,
        cross_shard_in_flight: u64,
        cross_shard_overloaded: [3]u64,
        forward_refused: [4]u64,
        read_misses: [2][2]u64,
        handbacks: [2][2]u64,
        replies_dropped: u64,
        removal_notices: [4]u64,
        handler_no_answer: u64,
        stream_skipped_appends: u64,
        kv_txns_reaped: u64,
        cross_shard_timeouts: u64,
        gather_timeouts: u64,
        stranger_frames_dropped: u64,
        vouch_asks: u64,
        vouches_taken: u64,
        vouched_config_index: u64,
        oldest_cross_shard_wait_s: u64,
        connections_paused: [PAUSE_REASONS.len]u64,
        would_deny: [WOULD_DENY.len]u64,
        judged_apart: [JUDGED_APART.len]u64,
        kv_txn_other_client: u64,
        stamp_skew_ms: i64,
        silent_loss: [silent_loss.PATH_COUNT]u64,
        duplicate_index: u64,
        processing_failed_jobs: u64,
        processing_held_jobs: u64,
        duties_held: u64,
        duty_oldest_held_ms: u64,
        persist_failures: u64,
        arm_failures: u64,
        connection_throttles: u64,
        stale_events_dropped: u64,
        reactor_internal_op_failures: u64,
        reactor_poll_changes_pending: u64,
        reactor_orphans_pending: u64,
        flushes_failing_for_ms: u64,
        snapshot_skipped_leader_not_ready: u64,
        snapshot_skipped: [SNAPSHOT_SKIPS.len]u64,
        snapshot_ended: [SNAPSHOT_ENDS.len]u64,
        snapshot_bars_since_root: u64,
        snapshot_root_age_ms: u64,
        snapshots_above_log: u64,
        snapshot_start_index: u64,
        snapshot_start_no_good: [SNAPSHOT_REFUSALS.len]u64,
        ts_points: u64,
        ts_point_bytes: u64,
        pool_use_bytes: u64,
        pool_share_bytes: u64,
        memory_refusals: u64,
        history_usage_drift: u64,
        quota_reserve_drift: u64,
        quota_refusals: u64,
        share_refusals_own: u64,
        share_refusals_full: u64,
        share_drift: u64,
        run_budget_bytes: u64,
        run_limit_bytes: u64,
        run_bytes: u64,
        run_namespaces: u64,
        quota_held_runs: u64,
        runs_unlisted: [2]u64,
        ts_late: [TS_LATE_EDGES.len]u64,
        channel_sender_bugs: [SENDER_BUGS]u64,
        channel_sink_refusals: std.EnumArray(Reason, u64),
        channel_sink_skipped_writes: u64,
        channel_sink_skipped_bytes: u64,
        channel_outbox_bytes: u64,
        channel_parked_messages: u64,
        channel_parked_bytes: u64,
        channel_parked_targets: u64,
        channel_parked_oldest_ms: u64,
        bar_last: u64,
        bar_bytes: u64,
        bulk_orphan_note_failures: u64,
        reclaim: Reclaim.Value,
        hardstate_failures: u64,
        hardstate_failing_for_ms: u64,
        buffer_failures: u64,
        buffer_failing_for_ms: u64,
        gap_open_for_ms: u64,
        offline: u8,
        read_blocked: u8,
        read_blocks_total: u64,
        read_blocked_ms_total: u64,
    };

    pub fn snapshot(self: *const ShardMetrics) Snapshot {
        return .{
            .shard_id = self.shard_id,
            .connections = self.connections.load(.monotonic),
            .commands_total = self.commands_total.load(.monotonic),
            .bytes_received = self.bytes_received.load(.monotonic),
            .bytes_sent = self.bytes_sent.load(.monotonic),
            .subscriptions = self.subscriptions.load(.monotonic),
            .reactor_loops = self.reactor_loops.load(.monotonic),
            .inbox_processed = self.inbox_processed.load(.monotonic),
            .inbox_pending = if (self.live_pending) |lp| lp.read(lp.ctx) else self.inbox_pending.load(.monotonic),
            .cross_shard_in_flight = self.cross_shard_in_flight.load(.monotonic),
            .cross_shard_overloaded = .{ self.cross_shard_overloaded[0].load(.monotonic), self.cross_shard_overloaded[1].load(.monotonic), self.cross_shard_overloaded[2].load(.monotonic) },
            .forward_refused = .{ self.forward_refused[0].load(.monotonic), self.forward_refused[1].load(.monotonic), self.forward_refused[2].load(.monotonic), self.forward_refused[3].load(.monotonic) },
            .read_misses = .{ .{ self.read_misses[0][0].load(.monotonic), self.read_misses[0][1].load(.monotonic) }, .{ self.read_misses[1][0].load(.monotonic), self.read_misses[1][1].load(.monotonic) } },
            .handbacks = .{ .{ self.handbacks[0][0].load(.monotonic), self.handbacks[0][1].load(.monotonic) }, .{ self.handbacks[1][0].load(.monotonic), self.handbacks[1][1].load(.monotonic) } },
            .replies_dropped = self.replies_dropped.load(.monotonic),
            .removal_notices = .{ self.removal_notices[0].load(.monotonic), self.removal_notices[1].load(.monotonic), self.removal_notices[2].load(.monotonic), self.removal_notices[3].load(.monotonic) },
            .handler_no_answer = self.handler_no_answer.load(.monotonic),
            .stream_skipped_appends = self.stream_skipped_appends.load(.monotonic),
            .kv_txns_reaped = self.kv_txns_reaped.load(.monotonic),
            .cross_shard_timeouts = self.cross_shard_timeouts.load(.monotonic),
            .gather_timeouts = self.gather_timeouts.load(.monotonic),
            .stranger_frames_dropped = self.stranger_frames_dropped.load(.monotonic),
            .vouch_asks = self.vouch_asks.load(.monotonic),
            .vouches_taken = self.vouches_taken.load(.monotonic),
            .vouched_config_index = self.vouched_config_index.load(.monotonic),
            .oldest_cross_shard_wait_s = self.oldest_cross_shard_wait_s.load(.monotonic),
            .stamp_skew_ms = self.stamp_skew_ms.load(.monotonic),
            .silent_loss = blk: {
                var out: [silent_loss.PATH_COUNT]u64 = undefined;
                for (&out, &self.silent_loss) |*o, *c| o.* = c.load(.monotonic);
                break :blk out;
            },
            .duplicate_index = self.duplicate_index.load(.monotonic),
            .processing_failed_jobs = self.processing_failed_jobs.load(.monotonic),
            .processing_held_jobs = self.processing_held_jobs.load(.monotonic),
            .duties_held = self.duties_held.load(.monotonic),
            .duty_oldest_held_ms = self.duty_oldest_held_ms.load(.monotonic),
            .persist_failures = self.persist_failures.load(.monotonic),
            .arm_failures = self.arm_failures.load(.monotonic),
            .connection_throttles = self.connection_throttles.load(.monotonic),
            .stale_events_dropped = self.stale_events_dropped.load(.monotonic),
            .reactor_internal_op_failures = self.reactor_internal_op_failures.load(.monotonic),
            .reactor_poll_changes_pending = self.reactor_poll_changes_pending.load(.monotonic),
            .reactor_orphans_pending = self.reactor_orphans_pending.load(.monotonic),
            .flushes_failing_for_ms = self.flushes_failing_for_ms.load(.monotonic),
            .snapshot_skipped_leader_not_ready = self.snapshot_skipped_leader_not_ready.load(.monotonic),
            .snapshot_skipped = loads: {
                var out: [SNAPSHOT_SKIPS.len]u64 = undefined;
                for (&out, &self.snapshot_skipped) |*o, *m| o.* = m.load(.monotonic);
                break :loads out;
            },
            .snapshot_ended = loads: {
                var out: [SNAPSHOT_ENDS.len]u64 = undefined;
                for (&out, &self.snapshot_ended) |*o, *m| o.* = m.load(.monotonic);
                break :loads out;
            },
            .snapshot_bars_since_root = self.snapshot_bars_since_root.load(.monotonic),
            .snapshot_root_age_ms = self.snapshot_root_age_ms.load(.monotonic),
            .snapshots_above_log = self.snapshots_above_log.load(.monotonic),
            .snapshot_start_index = self.snapshot_start_index.load(.monotonic),
            .snapshot_start_no_good = loads: {
                var out: [SNAPSHOT_REFUSALS.len]u64 = undefined;
                for (&out, &self.snapshot_start_no_good) |*o, *m| o.* = m.load(.monotonic);
                break :loads out;
            },
            .ts_points = self.ts_points.load(.monotonic),
            .ts_point_bytes = self.ts_point_bytes.load(.monotonic),
            .pool_use_bytes = self.pool_use_bytes.load(.monotonic),
            .pool_share_bytes = self.pool_share_bytes.load(.monotonic),
            .memory_refusals = self.memory_refusals.load(.monotonic),
            .history_usage_drift = self.history_usage_drift.load(.monotonic),
            .quota_reserve_drift = self.quota_reserve_drift.load(.monotonic),
            .quota_refusals = self.quota_refusals.load(.monotonic),
            .share_refusals_own = self.share_refusals_own.load(.monotonic),
            .share_refusals_full = self.share_refusals_full.load(.monotonic),
            .share_drift = self.share_drift.load(.monotonic),
            .run_budget_bytes = self.run_budget_bytes.load(.monotonic),
            .run_limit_bytes = self.run_limit_bytes.load(.monotonic),
            .run_bytes = self.run_bytes.load(.monotonic),
            .run_namespaces = self.run_namespaces.load(.monotonic),
            .quota_held_runs = self.quota_held_runs.load(.monotonic),
            .runs_unlisted = .{ self.runs_unlisted[0].load(.monotonic), self.runs_unlisted[1].load(.monotonic) },
            .ts_late = blk: {
                var v: [TS_LATE_EDGES.len]u64 = undefined;
                for (&v, &self.ts_late) |*o, *a| o.* = a.load(.monotonic);
                break :blk v;
            },
            .channel_sender_bugs = blk: {
                var v: [SENDER_BUGS]u64 = undefined;
                for (&v, &self.channel_sender_bugs) |*o, *a| o.* = a.load(.monotonic);
                break :blk v;
            },
            .channel_outbox_bytes = self.channel_outbox_bytes.load(.monotonic),
            .channel_sink_skipped_writes = self.channel_sink_skipped_writes.load(.monotonic),
            .channel_sink_skipped_bytes = self.channel_sink_skipped_bytes.load(.monotonic),
            .channel_sink_refusals = blk: {
                var r: std.EnumArray(Reason, u64) = .initFill(0);
                for (std.enums.values(Reason)) |k| r.set(k, self.channel_sink_refusals.getPtrConst(k).load(.monotonic));
                break :blk r;
            },
            .channel_parked_messages = self.channel_parked_messages.load(.monotonic),
            .channel_parked_bytes = self.channel_parked_bytes.load(.monotonic),
            .channel_parked_targets = self.channel_parked_targets.load(.monotonic),
            .channel_parked_oldest_ms = self.channel_parked_oldest_ms.load(.monotonic),
            .bar_last = self.bar_last.load(.monotonic),
            .bar_bytes = self.bar_bytes.load(.monotonic),
            .bulk_orphan_note_failures = self.bulk_orphan_note_failures.load(.monotonic),
            .reclaim = self.reclaim.get(),
            .hardstate_failures = self.hardstate_failures.load(.monotonic),
            .hardstate_failing_for_ms = self.hardstate_failing_for_ms.load(.monotonic),
            .buffer_failures = self.buffer_failures.load(.monotonic),
            .buffer_failing_for_ms = self.buffer_failing_for_ms.load(.monotonic),
            .gap_open_for_ms = self.gap_open_for_ms.load(.monotonic),
            .offline = self.offline.load(.monotonic),
            .read_blocked = self.read_blocked.load(.monotonic),
            .read_blocks_total = self.read_blocks_total.load(.monotonic),
            .read_blocked_ms_total = self.read_blocked_ms_total.load(.monotonic),
            .connections_paused = blk: {
                var out: [PAUSE_REASONS.len]u64 = undefined;
                for (&out, &self.connections_paused) |*o, *g| o.* = g.load(.monotonic);
                break :blk out;
            },
            .kv_txn_other_client = self.kv_txn_other_client.load(.monotonic),
            .judged_apart = blk: {
                var out: [JUDGED_APART.len]u64 = undefined;
                for (&out, &self.judged_apart) |*o, *c| o.* = c.load(.monotonic);
                break :blk out;
            },
            .would_deny = blk: {
                var out: [WOULD_DENY.len]u64 = undefined;
                for (&out, &self.would_deny) |*o, *c| o.* = c.load(.monotonic);
                break :blk out;
            },
        };
    }
};

/// MetricsRegistry is the global metrics aggregator for all Flo primitives
///
/// Design:
/// - Node layer creates ONE registry
/// - Registry owns all metrics instances
/// - Primitives (streams, queues, KV) register and get metrics pointers
/// - /metrics endpoint calls registry.exportPrometheus()
///
/// Usage:
/// ```zig
/// // Node initialization
/// var registry = MetricsRegistry.init(allocator);
/// defer registry.deinit();
///
/// // Register stream
/// const stream_metrics = try registry.registerStream("prod", "orders", 0);
///
/// // Open stream with metrics
/// var log = try Log.open(allocator, engine, .{
///     .namespace = "prod",
///     .topic = "orders",
///     .partition = 0,
///     .metrics = stream_metrics,
/// });
///
/// // Export all metrics (for Prometheus scraping)
/// const prometheus_text = try registry.exportPrometheus(allocator);
/// defer allocator.free(prometheus_text);
/// ```
pub const MetricsRegistry = struct {
    allocator: Allocator,

    /// Server-level metrics (connections, commands, etc.)
    server: ServerMetrics,

    /// Registered stream metrics
    /// Key format: "{namespace}:{topic}:{partition}"
    // Entries live on the heap: a register returns its metrics' address,
    // which a shard keeps or uses while another thread's register grows
    // the map, and a map's own slots move when it grows.
    streams: std.StringHashMap(*StreamEntry),

    /// Registered queue metrics
    /// Key format: "{namespace}:{queue}"
    queues: std.StringHashMap(*QueueEntry),

    /// Registered KV namespace metrics
    /// Key format: "{namespace}"
    /// Entries on the heap: shards hold their metrics' address while
    /// another shard's registration grows the map.
    kv_namespaces: std.StringHashMap(*KVEntry),

    /// Registered tiered log metrics
    /// Key: group_id (Raft group)
    tiered_logs: std.AutoHashMap(u32, *TieredLogEntry),

    /// Workflow engine metrics (singleton - one per node)
    workflow: WorkflowMetrics,

    /// Processing engine metrics (singleton - one per node)
    processing: ProcessingMetrics,

    /// Replication metrics (singleton - one per node)
    replication: ReplicationMetrics,

    /// Memory-budget metrics (singleton - one per node), derived on shard 0.
    memory_budget: MemoryBudgetMetrics,

    /// Per-shard metrics for the thread-per-shard architecture.
    /// Indexed by shard_id. Null until initShards() is called.
    shard_counters: ?[]ShardMetrics,

    /// Number of configured shards (0 until initShards() is called)
    num_shards: u32,

    mutex: @import("stdx").Mutex,

    pub const StreamEntry = struct {
        namespace: []const u8,
        topic: []const u8,
        partition: u32,
        metrics: StreamMetrics,
    };

    pub const QueueEntry = struct {
        namespace: []const u8,
        queue: []const u8,
        metrics: QueueMetrics,
    };

    pub const KVEntry = struct {
        namespace: []const u8,
        metrics: KVMetrics,
    };

    pub const TieredLogEntry = struct {
        group_id: u32,
        metrics: TieredLogMetrics,
    };

    pub fn init(allocator: Allocator) MetricsRegistry {
        return MetricsRegistry{
            .allocator = allocator,
            .server = ServerMetrics.init(),
            .streams = std.StringHashMap(*StreamEntry).init(allocator),
            .queues = std.StringHashMap(*QueueEntry).init(allocator),
            .kv_namespaces = std.StringHashMap(*KVEntry).init(allocator),
            .tiered_logs = std.AutoHashMap(u32, *TieredLogEntry).init(allocator),
            .workflow = WorkflowMetrics.init(),
            .processing = ProcessingMetrics.init(),
            .replication = ReplicationMetrics.init(),
            .memory_budget = MemoryBudgetMetrics.init(),
            .shard_counters = null,
            .num_shards = 0,
            .mutex = @import("stdx").Mutex{},
        };
    }

    pub fn deinit(self: *MetricsRegistry) void {
        self.mutex.lock();
        defer self.mutex.unlock();

        // Free shard counters
        if (self.shard_counters) |counters| {
            self.allocator.free(counters);
            self.shard_counters = null;
        }

        // Free stream keys and entries
        var stream_key_iter = self.streams.keyIterator();
        while (stream_key_iter.next()) |key| {
            self.allocator.free(key.*);
        }
        var stream_value_iter = self.streams.valueIterator();
        while (stream_value_iter.next()) |entry| {
            self.allocator.free(entry.*.namespace);
            self.allocator.free(entry.*.topic);
            self.allocator.destroy(entry.*);
        }
        self.streams.deinit();

        // Free queue keys and entries
        var queue_key_iter = self.queues.keyIterator();
        while (queue_key_iter.next()) |key| {
            self.allocator.free(key.*);
        }
        var queue_value_iter = self.queues.valueIterator();
        while (queue_value_iter.next()) |entry| {
            self.allocator.free(entry.*.namespace);
            self.allocator.free(entry.*.queue);
            self.allocator.destroy(entry.*);
        }
        self.queues.deinit();

        // Free KV namespace keys and entries
        var kv_key_iter = self.kv_namespaces.keyIterator();
        while (kv_key_iter.next()) |key| {
            self.allocator.free(key.*);
        }
        var kv_value_iter = self.kv_namespaces.valueIterator();
        while (kv_value_iter.next()) |entry| {
            self.allocator.free(entry.*.namespace);
            self.allocator.destroy(entry.*);
        }
        self.kv_namespaces.deinit();

        // Free tiered log entries (no string keys)
        var tiered_value_iter = self.tiered_logs.valueIterator();
        while (tiered_value_iter.next()) |entry| self.allocator.destroy(entry.*);
        self.tiered_logs.deinit();
    }

    /// Register a stream and return a pointer to its metrics
    ///
    /// Returns: Pointer to StreamMetrics (owned by registry, valid until
    /// unregisterStream)
    ///
    /// Thread-safe: Multiple threads can register different streams concurrently
    pub fn registerStream(
        self: *MetricsRegistry,
        namespace: []const u8,
        topic: []const u8,
        partition: u32,
    ) !*StreamMetrics {
        self.mutex.lock();
        defer self.mutex.unlock();

        // Create unique key
        const key = try std.fmt.allocPrint(
            self.allocator,
            "{s}:{s}:{d}",
            .{ namespace, topic, partition },
        );
        errdefer self.allocator.free(key);

        // Check if already registered
        if (self.streams.get(key)) |existing| {
            // Already exists - free key and return existing metrics
            self.allocator.free(key);
            return &existing.metrics;
        }

        const entry = try self.allocator.create(StreamEntry);
        errdefer self.allocator.destroy(entry);
        const owned_namespace = try self.allocator.dupe(u8, namespace);
        errdefer self.allocator.free(owned_namespace);
        const owned_topic = try self.allocator.dupe(u8, topic);
        errdefer self.allocator.free(owned_topic);
        entry.* = .{ .namespace = owned_namespace, .topic = owned_topic, .partition = partition, .metrics = StreamMetrics.init() };
        try self.streams.put(key, entry);
        return &entry.metrics;
    }

    /// Remove a stream's metrics entry (mirror of `registerStream`). No-op if
    /// the stream was never registered. Frees the owned key, namespace, topic.
    pub fn unregisterStream(
        self: *MetricsRegistry,
        namespace: []const u8,
        topic: []const u8,
        partition: u32,
    ) void {
        self.mutex.lock();
        defer self.mutex.unlock();

        const key = std.fmt.allocPrint(
            self.allocator,
            "{s}:{s}:{d}",
            .{ namespace, topic, partition },
        ) catch return;
        defer self.allocator.free(key);

        if (self.streams.fetchRemove(key)) |kv| {
            self.allocator.free(@constCast(kv.key));
            self.allocator.free(kv.value.namespace);
            self.allocator.free(kv.value.topic);
            self.allocator.destroy(kv.value);
        }
    }

    /// Register a queue and return a pointer to its metrics
    ///
    /// Returns: Pointer to QueueMetrics (owned by registry, valid until deinit)
    ///
    /// Thread-safe: Multiple threads can register different queues concurrently
    pub fn registerQueue(
        self: *MetricsRegistry,
        namespace: []const u8,
        queue: []const u8,
    ) !*QueueMetrics {
        self.mutex.lock();
        defer self.mutex.unlock();

        // Create unique key
        const key = try std.fmt.allocPrint(
            self.allocator,
            "{s}:{s}",
            .{ namespace, queue },
        );
        errdefer self.allocator.free(key);

        // Check if already registered
        if (self.queues.get(key)) |existing| {
            self.allocator.free(key);
            return &existing.metrics;
        }

        const entry = try self.allocator.create(QueueEntry);
        errdefer self.allocator.destroy(entry);
        const owned_namespace = try self.allocator.dupe(u8, namespace);
        errdefer self.allocator.free(owned_namespace);
        const owned_queue = try self.allocator.dupe(u8, queue);
        errdefer self.allocator.free(owned_queue);
        entry.* = .{ .namespace = owned_namespace, .queue = owned_queue, .metrics = QueueMetrics.init() };
        try self.queues.put(key, entry);
        return &entry.metrics;
    }

    /// Register a KV namespace and return a pointer to its metrics
    ///
    /// Returns: Pointer to KVMetrics (owned by registry, valid until deinit)
    ///
    /// Thread-safe: Multiple threads can register different namespaces concurrently
    pub fn registerKVNamespace(
        self: *MetricsRegistry,
        namespace: []const u8,
    ) !*KVMetrics {
        self.mutex.lock();
        defer self.mutex.unlock();

        // Key is just the namespace name
        const key = try self.allocator.dupe(u8, namespace);
        errdefer self.allocator.free(key);

        // Check if already registered
        if (self.kv_namespaces.get(key)) |existing| {
            self.allocator.free(key);
            return &existing.metrics;
        }

        const entry = try self.allocator.create(KVEntry);
        errdefer self.allocator.destroy(entry);
        entry.* = .{ .namespace = try self.allocator.dupe(u8, namespace), .metrics = KVMetrics.init() };
        errdefer self.allocator.free(entry.namespace);
        try self.kv_namespaces.put(key, entry);
        return &entry.metrics;
    }

    /// Live keys in `namespace`, summed across the shards that published.
    pub fn kvLiveKeys(self: *MetricsRegistry, namespace: []const u8) u64 {
        self.mutex.lock();
        defer self.mutex.unlock();
        const entry = self.kv_namespaces.get(namespace) orelse return 0;
        return entry.metrics.snapshot().key_count;
    }

    /// Register a tiered log (Raft group) and return a pointer to its metrics
    ///
    /// Returns: Pointer to TieredLogMetrics (owned by registry, valid until deinit)
    ///
    /// Thread-safe: Multiple threads can register different logs concurrently
    pub fn registerTieredLog(self: *MetricsRegistry, group_id: u32) !*TieredLogMetrics {
        self.mutex.lock();
        defer self.mutex.unlock();

        // Check if already registered
        if (self.tiered_logs.get(group_id)) |existing| {
            return &existing.metrics;
        }

        const entry = try self.allocator.create(TieredLogEntry);
        errdefer self.allocator.destroy(entry);
        entry.* = .{ .group_id = group_id, .metrics = TieredLogMetrics.init() };
        try self.tiered_logs.put(group_id, entry);
        return &entry.metrics;
    }

    /// Initialize per-shard metrics counters.
    /// Must be called once during node startup with the number of shards.
    /// Each shard thread then obtains its ShardMetrics via shardMetrics(shard_id).
    pub fn initShards(self: *MetricsRegistry, num_shards_arg: u32) !void {
        self.mutex.lock();
        defer self.mutex.unlock();

        if (self.shard_counters != null) return error.AlreadyInitialized;
        if (num_shards_arg == 0) return error.InvalidShardCount;

        const counters = try self.allocator.alloc(ShardMetrics, num_shards_arg);
        for (counters, 0..) |*c, i| {
            c.* = ShardMetrics.init(@intCast(i));
        }
        self.shard_counters = counters;
        self.num_shards = num_shards_arg;
    }

    /// Get per-shard metrics for a specific shard.
    /// Returns null if initShards() has not been called or shard_id is out of range.
    pub fn shardMetrics(self: *MetricsRegistry, shard_id: u16) ?*ShardMetrics {
        const counters = self.shard_counters orelse return null;
        if (shard_id >= counters.len) return null;
        return &counters[shard_id];
    }

    /// The node's memory-pool use: every shard's, summed.
    pub fn poolUseBytes(self: *const MetricsRegistry) u64 {
        const counters = self.shard_counters orelse return 0;
        var total: u64 = 0;
        for (counters) |*c| total += c.pool_use_bytes.load(.monotonic);
        return total;
    }

    /// Get number of configured shards.
    pub fn shardCount(self: *MetricsRegistry) u32 {
        return self.num_shards;
    }

    /// Export all metrics in Prometheus text format
    ///
    /// Returns: Allocated string (caller must free)
    ///
    /// Thread-safe: Reads metrics atomically
    pub fn exportPrometheus(self: *MetricsRegistry, allocator: Allocator) ![]u8 {
        self.mutex.lock();
        defer self.mutex.unlock();

        var aw: std.Io.Writer.Allocating = .init(allocator);
        errdefer aw.deinit();
        const writer = &aw.writer;

        // Export server metrics first
        try writeServerMetrics(writer, self.server.snapshot());

        // Export per-shard metrics
        if (self.shard_counters) |counters| {
            try writer.print("\n# HELP flo_shards_total Total number of shards\n", .{});
            try writer.print("# TYPE flo_shards_total gauge\n", .{});
            try writer.print("flo_shards_total {d}\n", .{counters.len});

            try writer.writeAll(
                \\# HELP flo_shard_reclaim_through The index a shard's log could be reclaimed through, by its last reclaim pass: none is reclaimed yet
                \\# HELP flo_shard_reclaim_binding The term that holds the reclaim point, and whose view it is: a follower's isn't the group's
                \\# HELP flo_shard_reclaim_pinned_bytes The applied log bytes at or above the reclaim point
                \\# HELP flo_shard_reclaim_stream_pin The least log index a live stream record points into
                \\# HELP flo_shard_reclaim_pass_age_seconds Seconds since the last reclaim pass finished
                \\# HELP flo_shard_reclaim_scan_skipped_total Skips over every reclaim pass: a stream key or first record a pass couldn't read, counted once per pass that met it, not distinct records
                \\# HELP flo_shard_reclaim_full_pass_age_seconds Seconds since a reclaim pass last went over every stream; one abandoned short of the end doesn't count
                \\# HELP flo_shard_quota_refusals_total Starts, invokes and signals refused at a namespace's run-history quota, since this node started; a child start the leader answered for a run limit counts here too, as its answer is the quota's
                \\# HELP flo_shard_share_refusals_total Starts and invokes refused, and calls answered, at a namespace's run limit (bound="limit") or the shard's full run budget (bound="full"), since this node started; a client's start the leader refused before proposing counts on that leader only, and a child start the leader answered counts under the quota's
                \\# HELP flo_shard_bulk_orphan_note_failures_total Orphans a bulk delete sent for drop but couldn't note as sent (out of memory): each may be sent again once, which takes nothing more
                \\# TYPE flo_shard_reclaim_through gauge
                \\# TYPE flo_shard_reclaim_binding gauge
                \\# TYPE flo_shard_reclaim_pinned_bytes gauge
                \\# TYPE flo_shard_reclaim_stream_pin gauge
                \\# TYPE flo_shard_reclaim_pass_age_seconds gauge
                \\# TYPE flo_shard_reclaim_full_pass_age_seconds gauge
                \\# TYPE flo_shard_reclaim_scan_skipped_total counter
                \\# TYPE flo_shard_bulk_orphan_note_failures_total counter
                \\
            );
            for (counters) |*shard| {
                try writeShardMetrics(writer, shard.snapshot());
            }
            try writer.print("\n# HELP flo_namespace_log_bytes Log bytes each namespace's entries took on a shard, refused ones too, as its last reclaim pass counted them; an entry naming several namespaces counts whole under the highest id it names: appended, not reclaimed; not disk usage of live data. The top 64 by bytes, the rest as _other\n", .{});
            try writer.print("# TYPE flo_namespace_log_bytes gauge\n", .{});
            for (counters) |*shard| try shard.log_top.write(writer, shard.shard_id);
        }

        // Export stream metrics
        var iter = self.streams.valueIterator();
        while (iter.next()) |entry_ptr| {
            const entry = entry_ptr.*;
            const snapshot = entry.metrics.snapshot();

            // Format labels
            const labels = try std.fmt.allocPrint(
                allocator,
                "namespace=\"{f}\",topic=\"{f}\",partition=\"{d}\"",
                .{ labelValue(entry.namespace), labelValue(entry.topic), entry.partition },
            );
            defer allocator.free(labels);

            // Write metrics
            try writeStreamMetrics(writer, snapshot, labels);
        }

        // Export KV metrics, one series set per namespace.
        var kv_iter = self.kv_namespaces.valueIterator();
        while (kv_iter.next()) |entry| {
            const kv_snapshot = entry.*.metrics.snapshot();
            const kv_labels = try std.fmt.allocPrint(
                allocator,
                "namespace=\"{f}\"",
                .{labelValue(entry.*.namespace)},
            );
            defer allocator.free(kv_labels);
            try writeKVMetrics(writer, kv_snapshot, kv_labels);
        }

        // Export tiered log metrics
        var tiered_iter = self.tiered_logs.valueIterator();
        while (tiered_iter.next()) |entry_ptr| {
            const entry = entry_ptr.*;
            const snapshot = entry.metrics.snapshot();
            try writeTieredLogMetrics(writer, snapshot, entry.group_id);
        }

        // Export queue metrics
        var queue_iter = self.queues.valueIterator();
        while (queue_iter.next()) |entry_ptr| {
            const entry = entry_ptr.*;
            const q_snapshot = entry.metrics.snapshot();

            const q_labels = try std.fmt.allocPrint(
                allocator,
                "namespace=\"{f}\",queue=\"{f}\"",
                .{ labelValue(entry.namespace), labelValue(entry.queue) },
            );
            defer allocator.free(q_labels);

            try writeQueueMetrics(writer, q_snapshot, q_labels);
        }

        // Export workflow metrics
        try writeWorkflowMetrics(writer, self.workflow.snapshot());

        // Export processing metrics
        try writeProcessingMetrics(writer, self.processing.snapshot());

        // Export replication metrics
        try writeReplicationMetrics(writer, self.replication.snapshot());

        // Export memory-budget metrics. The provisional duration is computed
        // here, at scrape, so it grows with time rather than standing still
        // between budget re-derivations.
        try writeMemoryBudgetMetrics(writer, self.memory_budget.snapshot(), self.poolUseBytes(), @import("stdx").time.monotonicMs());

        return aw.toOwnedSlice();
    }

    /// Get stream count (for monitoring/debugging)
    pub fn streamCount(self: *MetricsRegistry) usize {
        self.mutex.lock();
        defer self.mutex.unlock();
        return self.streams.count();
    }

    /// Get queue count (for monitoring/debugging)
    pub fn queueCount(self: *MetricsRegistry) usize {
        self.mutex.lock();
        defer self.mutex.unlock();
        return self.queues.count();
    }

    /// Get KV namespace count (for monitoring/debugging)
    pub fn kvNamespaceCount(self: *MetricsRegistry) usize {
        self.mutex.lock();
        defer self.mutex.unlock();
        return self.kv_namespaces.count();
    }
};

/// Write server metrics in Prometheus format
fn writeServerMetrics(writer: anytype, snapshot: ServerMetrics.Snapshot) !void {
    // Connection metrics
    try writer.print("# HELP flo_connections_current Current number of active connections\n", .{});
    try writer.print("# TYPE flo_connections_current gauge\n", .{});
    try writer.print("flo_connections_current {d}\n", .{snapshot.connections});

    try writer.print("# HELP flo_subscriptions_current Current number of active stream subscriptions\n", .{});
    try writer.print("# TYPE flo_subscriptions_current gauge\n", .{});
    try writer.print("flo_subscriptions_current {d}\n", .{snapshot.subscriptions});

    // Command metrics
    try writer.print("# HELP flo_commands_total Total number of commands processed\n", .{});
    try writer.print("# TYPE flo_commands_total counter\n", .{});
    try writer.print("flo_commands_total {d}\n", .{snapshot.commands_total});

    // Network metrics
    try writer.print("# HELP flo_bytes_received_total Total bytes received from clients\n", .{});
    try writer.print("# TYPE flo_bytes_received_total counter\n", .{});
    try writer.print("flo_bytes_received_total {d}\n", .{snapshot.bytes_received});

    try writer.print("# HELP flo_bytes_sent_total Total bytes sent to clients\n", .{});
    try writer.print("# TYPE flo_bytes_sent_total counter\n", .{});
    try writer.print("flo_bytes_sent_total {d}\n", .{snapshot.bytes_sent});

    try writer.print("# HELP flo_client_version_refused_total Clients refused for being built from another protocol version or op table\n", .{});
    try writer.print("# TYPE flo_client_version_refused_total counter\n", .{});
    try writer.print("flo_client_version_refused_total {d}\n", .{snapshot.client_version_refused});

    try writer.print("# HELP flo_connections_rejected_total Connections accepted and closed at once because the node was at its connection cap\n", .{});
    try writer.print("# TYPE flo_connections_rejected_total counter\n", .{});
    try writer.print("flo_connections_rejected_total {d}\n", .{snapshot.connections_rejected_total});

    try writer.print("# HELP flo_receive_timeouts_total Connections closed because a request they began was not sent in full in time\n", .{});
    try writer.print("# TYPE flo_receive_timeouts_total counter\n", .{});
    try writer.print("flo_receive_timeouts_total {d}\n", .{snapshot.receive_timeouts_total});

    try writer.print("# HELP flo_write_stalls_total Connections closed because their client took none of its answers for 30 s\n", .{});
    try writer.print("# TYPE flo_write_stalls_total counter\n", .{});
    try writer.print("flo_write_stalls_total {d}\n", .{snapshot.write_stalls_total});

    try writer.print("# HELP flo_connections_rejected_per_address_total Connections accepted and closed at once because their address held the most one address may\n", .{});
    try writer.print("# TYPE flo_connections_rejected_per_address_total counter\n", .{});
    try writer.print("flo_connections_rejected_per_address_total {d}\n", .{snapshot.connections_rejected_per_address_total});

    try writer.print("# HELP flo_queue_cap_mismatch_total Enqueues applied under a leader's queue caps that differ from this node's own\n", .{});
    try writer.print("# TYPE flo_queue_cap_mismatch_total counter\n", .{});
    try writer.print("flo_queue_cap_mismatch_total {d}\n", .{snapshot.queue_cap_mismatch_total});

    try writer.print("# HELP flo_namespace_ids_unknown Namespace ids other shards hold data under that shard 0's log has no create for; /status lists them\n", .{});
    try writer.print("# TYPE flo_namespace_ids_unknown gauge\n", .{});
    try writer.print("flo_namespace_ids_unknown {d}\n", .{snapshot.namespace_ids_unknown});

    try writer.print("# HELP flo_data_dir_tightened Directories of the data directory (its root and its shards') this start found open to other users and made owner-only\n", .{});
    try writer.print("# TYPE flo_data_dir_tightened gauge\n", .{});
    try writer.print("flo_data_dir_tightened {d}\n", .{snapshot.data_dir_tightened});

    try writer.print("# HELP flo_data_dir_left_open Directories of the data directory this start found open to other users and could not make owner-only\n", .{});
    try writer.print("# TYPE flo_data_dir_left_open gauge\n", .{});
    try writer.print("flo_data_dir_left_open {d}\n", .{snapshot.data_dir_left_open});

    // Uptime
    try writer.print("# HELP flo_uptime_seconds Server uptime in seconds\n", .{});
    try writer.print("# TYPE flo_uptime_seconds gauge\n", .{});
    try writer.print("flo_uptime_seconds {d}\n", .{snapshot.uptime_seconds});

    try writer.print("\n", .{}); // Separator before stream metrics
}

/// Write stream metrics in Prometheus format
fn writeStreamMetrics(
    writer: anytype,
    snapshot: StreamMetrics.Snapshot,
    labels: []const u8,
) !void {
    // Append metrics
    try writer.print("flo_stream_append_ops_total{{{s}}} {d}\n", .{ labels, snapshot.append_ops_total });
    try writer.print("flo_stream_append_records_total{{{s}}} {d}\n", .{ labels, snapshot.append_records_total });
    try writer.print("flo_stream_append_bytes_total{{{s}}} {d}\n", .{ labels, snapshot.append_bytes_total });

    // Read metrics
    try writer.print("flo_stream_read_ops_total{{{s}}} {d}\n", .{ labels, snapshot.read_ops_total });
    try writer.print("flo_stream_read_records_total{{{s}}} {d}\n", .{ labels, snapshot.read_records_total });
    try writer.print("flo_stream_read_bytes_total{{{s}}} {d}\n", .{ labels, snapshot.read_bytes_total });
    try writer.print("flo_stream_read_empty_total{{{s}}} {d}\n", .{ labels, snapshot.read_empty_total });
}

/// Write queue metrics in Prometheus format
fn writeQueueMetrics(
    writer: anytype,
    snapshot: QueueMetrics.Snapshot,
    labels: []const u8,
) !void {
    // Enqueue metrics
    try writer.print("flo_queue_enqueue_ops_total{{{s}}} {d}\n", .{ labels, snapshot.enqueue_ops_total });
    try writer.print("flo_queue_enqueue_messages_total{{{s}}} {d}\n", .{ labels, snapshot.enqueue_messages_total });
    try writer.print("flo_queue_enqueue_bytes_total{{{s}}} {d}\n", .{ labels, snapshot.enqueue_bytes_total });

    // Dequeue metrics
    try writer.print("flo_queue_dequeue_ops_total{{{s}}} {d}\n", .{ labels, snapshot.dequeue_ops_total });
    try writer.print("flo_queue_dequeue_messages_total{{{s}}} {d}\n", .{ labels, snapshot.dequeue_messages_total });
    try writer.print("flo_queue_dequeue_bytes_total{{{s}}} {d}\n", .{ labels, snapshot.dequeue_bytes_total });
    try writer.print("flo_queue_dequeue_empty_total{{{s}}} {d}\n", .{ labels, snapshot.dequeue_empty_total });
}

/// Write tiered log metrics in Prometheus format
fn writeKVMetrics(
    writer: anytype,
    snapshot: KVMetrics.Snapshot,
    labels: []const u8,
) !void {
    try writer.print("# HELP flo_kv_keys Keys stored in this namespace: those written and not deleted, a key past its TTL included until it is overwritten\n", .{});
    try writer.print("# TYPE flo_kv_keys gauge\n", .{});
    try writer.print("flo_kv_keys{{{s}}} {d}\n", .{ labels, snapshot.key_count });

    try writer.print("# HELP flo_kv_get_ops_total Total KV get operations\n", .{});
    try writer.print("# TYPE flo_kv_get_ops_total counter\n", .{});
    try writer.print("flo_kv_get_ops_total{{{s}}} {d}\n", .{ labels, snapshot.get_ops_total });

    try writer.print("# HELP flo_kv_set_ops_total Total KV set operations\n", .{});
    try writer.print("# TYPE flo_kv_set_ops_total counter\n", .{});
    try writer.print("flo_kv_set_ops_total{{{s}}} {d}\n", .{ labels, snapshot.set_ops_total });

    try writer.print("# HELP flo_kv_delete_ops_total Total KV delete operations\n", .{});
    try writer.print("# TYPE flo_kv_delete_ops_total counter\n", .{});
    try writer.print("flo_kv_delete_ops_total{{{s}}} {d}\n", .{ labels, snapshot.delete_ops_total });

    // Each node reports its own full copy: across a cluster, take the max
    // of these, not the sum.
    try writer.print("# HELP flo_kv_bytes_stored Key and current value bytes in this namespace on this node, tombstones and expired values included, history excluded; a lower bound on memory. Across nodes, take the max\n", .{});
    try writer.print("# TYPE flo_kv_bytes_stored gauge\n", .{});
    try writer.print("flo_kv_bytes_stored{{{s}}} {d}\n", .{ labels, snapshot.bytes_stored });

    try writer.print("# HELP flo_kv_history_bytes Older versions kept in this namespace on this node, charged value bytes + 64 per version; a lower bound on the memory history uses. Across nodes, take the max\n", .{});
    try writer.print("# TYPE flo_kv_history_bytes gauge\n", .{});
    try writer.print("flo_kv_history_bytes{{{s}}} {d}\n", .{ labels, snapshot.history_bytes });

    try writer.print("# HELP flo_kv_history_evicted_total Older versions evicted from this namespace's history, ever: replicated state, the same on every replica and across restarts\n", .{});
    try writer.print("# TYPE flo_kv_history_evicted_total counter\n", .{});
    try writer.print("flo_kv_history_evicted_total{{{s}}} {d}\n", .{ labels, snapshot.history_evicted_total });
}

fn writeTieredLogMetrics(
    writer: anytype,
    snapshot: TieredLogMetrics.Snapshot,
    group_id: u32,
) !void {
    // Tier hit metrics
    try writer.print("# HELP flo_tiered_log_hot_hits_total Reads served from hot tier (RAM)\n", .{});
    try writer.print("# TYPE flo_tiered_log_hot_hits_total counter\n", .{});
    try writer.print("flo_tiered_log_hot_hits_total{{group_id=\"{d}\"}} {d}\n", .{ group_id, snapshot.hot_hits });

    try writer.print("# HELP flo_tiered_log_warm_hits_total Reads served from warm tier (local disk)\n", .{});
    try writer.print("# TYPE flo_tiered_log_warm_hits_total counter\n", .{});
    try writer.print("flo_tiered_log_warm_hits_total{{group_id=\"{d}\"}} {d}\n", .{ group_id, snapshot.warm_hits });

    try writer.print("# HELP flo_tiered_log_misses_total Reads that found no entry\n", .{});
    try writer.print("# TYPE flo_tiered_log_misses_total counter\n", .{});
    try writer.print("flo_tiered_log_misses_total{{group_id=\"{d}\"}} {d}\n", .{ group_id, snapshot.misses });

    try writer.print("# HELP flo_tiered_log_reads_total Total read operations\n", .{});
    try writer.print("# TYPE flo_tiered_log_reads_total counter\n", .{});
    try writer.print("flo_tiered_log_reads_total{{group_id=\"{d}\"}} {d}\n", .{ group_id, snapshot.total_reads });

    // Hit rate gauges (computed from counters)
    try writer.print("# HELP flo_tiered_log_hot_hit_rate Hot tier hit rate (0.0-1.0)\n", .{});
    try writer.print("# TYPE flo_tiered_log_hot_hit_rate gauge\n", .{});
    try writer.print("flo_tiered_log_hot_hit_rate{{group_id=\"{d}\"}} {d:.4}\n", .{ group_id, snapshot.hotHitRate() });
}

/// Write workflow metrics in Prometheus format
fn writeWorkflowMetrics(writer: anytype, snapshot: WorkflowMetrics.Snapshot) !void {
    try writer.print("\n# HELP flo_workflow_active_runs Current active workflow runs\n", .{});
    try writer.print("# TYPE flo_workflow_active_runs gauge\n", .{});
    try writer.print("flo_workflow_active_runs {d}\n", .{snapshot.active_runs});

    try writer.print("# HELP flo_workflow_started_total Total workflows started\n", .{});
    try writer.print("# TYPE flo_workflow_started_total counter\n", .{});
    try writer.print("flo_workflow_started_total {d}\n", .{snapshot.started_total});

    try writer.print("# HELP flo_workflow_completed_total Total workflows completed successfully\n", .{});
    try writer.print("# TYPE flo_workflow_completed_total counter\n", .{});
    try writer.print("flo_workflow_completed_total {d}\n", .{snapshot.completed_total});

    try writer.print("# HELP flo_workflow_failed_total Total workflows failed\n", .{});
    try writer.print("# TYPE flo_workflow_failed_total counter\n", .{});
    try writer.print("flo_workflow_failed_total {d}\n", .{snapshot.failed_total});

    try writer.print("# HELP flo_workflow_cancelled_total Total workflows cancelled\n", .{});
    try writer.print("# TYPE flo_workflow_cancelled_total counter\n", .{});
    try writer.print("flo_workflow_cancelled_total {d}\n", .{snapshot.cancelled_total});

    try writer.print("# HELP flo_workflow_timed_out_total Total workflows timed out\n", .{});
    try writer.print("# TYPE flo_workflow_timed_out_total counter\n", .{});
    try writer.print("flo_workflow_timed_out_total {d}\n", .{snapshot.timed_out_total});

    try writer.print("# HELP flo_workflow_signals_delivered_total Total signals delivered\n", .{});
    try writer.print("# TYPE flo_workflow_signals_delivered_total counter\n", .{});
    try writer.print("flo_workflow_signals_delivered_total {d}\n", .{snapshot.signals_delivered_total});

    try writer.print("# HELP flo_workflow_timers_fired_total Total timers fired\n", .{});
    try writer.print("# TYPE flo_workflow_timers_fired_total counter\n", .{});
    try writer.print("flo_workflow_timers_fired_total {d}\n", .{snapshot.timers_fired_total});
    try writer.print("# HELP flo_workflow_step_deadline_wakes_total Loop turns whose sleep a run's timer or paced lap cut short of the idle wait\n", .{});
    try writer.print("# TYPE flo_workflow_step_deadline_wakes_total counter\n", .{});
    try writer.print("flo_workflow_step_deadline_wakes_total {d}\n", .{snapshot.step_deadline_wakes_total});

    try writer.print("# HELP flo_workflow_steps_executed_total Total workflow steps executed\n", .{});
    try writer.print("# TYPE flo_workflow_steps_executed_total counter\n", .{});
    try writer.print("flo_workflow_steps_executed_total {d}\n", .{snapshot.steps_executed_total});
    try writer.print("# HELP flo_workflow_action_call_retries_total Calls of an action not registered yet, asked for again\n", .{});
    try writer.print("# TYPE flo_workflow_action_call_retries_total counter\n", .{});
    try writer.print("flo_workflow_action_call_retries_total {d}\n", .{snapshot.action_call_retries_total});
    try writer.print("# HELP flo_workflow_calls_gave_up_total Workflow steps' calls given up after waiting for room: by runs, at the namespace's run limit or run-history quota or the shard's run budget; by memory, at the shard's memory share\n", .{});
    try writer.print("# TYPE flo_workflow_calls_gave_up_total counter\n", .{});
    try writer.print("flo_workflow_calls_gave_up_total{{by=\"runs\"}} {d}\n", .{snapshot.calls_gave_up_runs_total});
    try writer.print("flo_workflow_calls_gave_up_total{{by=\"memory\"}} {d}\n", .{snapshot.calls_gave_up_memory_total});
    try writer.print("# HELP flo_workflow_action_answers_without_call_total A call's answers or ends (an action run's or a child workflow's) for a call already gone\n", .{});
    try writer.print("# TYPE flo_workflow_action_answers_without_call_total counter\n", .{});
    try writer.print("flo_workflow_action_answers_without_call_total {d}\n", .{snapshot.action_answers_without_call_total});

    try writer.print("# HELP flo_workflow_active_schedules Current active scheduled workflows\n", .{});
    try writer.print("# TYPE flo_workflow_active_schedules gauge\n", .{});
    try writer.print("flo_workflow_active_schedules {d}\n", .{snapshot.active_schedules});
    try writer.print("# HELP flo_action_expires_held Past-due leases of called runs left running while their end has no room to be sent\n", .{});
    try writer.print("# TYPE flo_action_expires_held gauge\n", .{});
    try writer.print("flo_action_expires_held {d}\n", .{snapshot.action_expires_held});
    try writer.print("# HELP flo_workflow_duties_memory_held Schedules and triggers holding their starts at their last attempt: their shard at its memory share, or waiting after a start refused there\n", .{});
    try writer.print("# TYPE flo_workflow_duties_memory_held gauge\n", .{});
    try writer.print("flo_workflow_duties_memory_held {d}\n", .{snapshot.duties_memory_held});
    try writer.print("# HELP flo_workflow_duties_quota_held Schedules and triggers holding their starts at their last attempt: their namespace at its run-history quota on the shard, or waiting after a start refused there\n", .{});
    try writer.print("# TYPE flo_workflow_duties_quota_held gauge\n", .{});
    try writer.print("flo_workflow_duties_quota_held {d}\n", .{snapshot.duties_quota_held});
    try writer.print("# HELP flo_workflow_duties_share_held Schedules and triggers holding their starts at their last attempt: their namespace's completed runs at their share of the shard's memory, or waiting after a start refused there\n", .{});
    try writer.print("# TYPE flo_workflow_duties_share_held gauge\n", .{});
    try writer.print("flo_workflow_duties_share_held {d}\n", .{snapshot.duties_share_held});
    try writer.print("# HELP flo_workflow_starts_rate_held Schedules, triggers, and namespaces' child starts the start rate holds until their buckets refill\n", .{});
    try writer.print("# TYPE flo_workflow_starts_rate_held gauge\n", .{});
    try writer.print("flo_workflow_starts_rate_held {d}\n", .{snapshot.starts_rate_held});
    try writer.print("# HELP flo_workflow_schedule_slots_lost_total Schedule slots that came due while an earlier one waited to start: the schedule fires once, for the latest\n", .{});
    try writer.print("# TYPE flo_workflow_schedule_slots_lost_total counter\n", .{});
    try writer.print("flo_workflow_schedule_slots_lost_total {d}\n", .{snapshot.schedule_slots_lost_total});
    try writer.print("# HELP flo_workflow_trigger_reads_held_total Times a trigger waited to read its events again after a start that failed: no memory, or a fault of the server's\n", .{});
    try writer.print("# TYPE flo_workflow_trigger_reads_held_total counter\n", .{});
    for (std.enums.values(TriggerHeldBy), snapshot.trigger_reads_held) |by, n| try writer.print("flo_workflow_trigger_reads_held_total{{cause=\"{t}\"}} {d}\n", .{ by, n });
    try writer.print("# HELP flo_workflow_starts_rate_refused_total Client starts the start rate refused, by what held each: its namespace's rate, the shard's, or the namespace's share of the shard's\n", .{});
    try writer.print("# TYPE flo_workflow_starts_rate_refused_total counter\n", .{});
    for (std.enums.values(StartHeldBy), snapshot.starts_rate_refused) |by, n| try writer.print("flo_workflow_starts_rate_refused_total{{by=\"{t}\"}} {d}\n", .{ by, n });
}

/// Write processing metrics in Prometheus format
fn writeProcessingMetrics(writer: anytype, snapshot: ProcessingMetrics.Snapshot) !void {
    try writer.print("\n# HELP flo_processing_active_jobs Current active processing jobs\n", .{});
    try writer.print("# TYPE flo_processing_active_jobs gauge\n", .{});
    try writer.print("flo_processing_active_jobs {d}\n", .{snapshot.active_jobs});

    try writer.print("# HELP flo_processing_jobs_submitted_total Total processing jobs submitted\n", .{});
    try writer.print("# TYPE flo_processing_jobs_submitted_total counter\n", .{});
    try writer.print("flo_processing_jobs_submitted_total {d}\n", .{snapshot.jobs_submitted_total});

    try writer.print("# HELP flo_processing_jobs_completed_total Total processing jobs completed\n", .{});
    try writer.print("# TYPE flo_processing_jobs_completed_total counter\n", .{});
    try writer.print("flo_processing_jobs_completed_total {d}\n", .{snapshot.jobs_completed_total});

    try writer.print("# HELP flo_processing_jobs_failed_total Total processing jobs failed\n", .{});
    try writer.print("# TYPE flo_processing_jobs_failed_total counter\n", .{});
    try writer.print("flo_processing_jobs_failed_total {d}\n", .{snapshot.jobs_failed_total});

    try writer.print("# HELP flo_processing_jobs_cancelled_total Total processing jobs cancelled\n", .{});
    try writer.print("# TYPE flo_processing_jobs_cancelled_total counter\n", .{});
    try writer.print("flo_processing_jobs_cancelled_total {d}\n", .{snapshot.jobs_cancelled_total});

    try writer.print("# HELP flo_processing_records_processed_total Total records processed\n", .{});
    try writer.print("# TYPE flo_processing_records_processed_total counter\n", .{});
    try writer.print("flo_processing_records_processed_total {d}\n", .{snapshot.records_processed_total});

    try writer.print("# HELP flo_processing_records_dropped_total Total records dropped\n", .{});
    try writer.print("# TYPE flo_processing_records_dropped_total counter\n", .{});
    try writer.print("flo_processing_records_dropped_total {d}\n", .{snapshot.records_dropped_total});
    try writer.print("# HELP flo_processing_unslept_ticks_total Loop turns a shard took without sleeping only because a pipeline was due\n", .{});
    try writer.print("# TYPE flo_processing_unslept_ticks_total counter\n", .{});
    try writer.print("flo_processing_unslept_ticks_total {d}\n", .{snapshot.unslept_ticks_total});

    try writer.print("# HELP flo_processing_sink_batches_total Sink batches proposed: a pipeline's writes with the cursor they move it to\n", .{});
    try writer.print("# TYPE flo_processing_sink_batches_total counter\n", .{});
    try writer.print("flo_processing_sink_batches_total {d}\n", .{snapshot.sink_batches_total});
    try writer.print("# HELP flo_processing_records_too_large_total Records skipped because their sink writes don't fit one entry, or their operators needed more than one record may use\n", .{});
    try writer.print("# TYPE flo_processing_records_too_large_total counter\n", .{});
    try writer.print("flo_processing_records_too_large_total {d}\n", .{snapshot.records_too_large_total});

    try writer.print("# HELP flo_processing_errors_total Total processing errors\n", .{});
    try writer.print("# TYPE flo_processing_errors_total counter\n", .{});
    try writer.print("flo_processing_errors_total {d}\n", .{snapshot.errors_total});

    try writer.print("# HELP flo_processing_ticks_held_total Pipeline ticks that waited: for a namespace, a halted sink shard, a full outbox, writes queued behind a shard that is halted, can't flush or has a full target, room in the log, or a source stream's shard still holding a copy older than the stream read\n", .{});
    try writer.print("# TYPE flo_processing_ticks_held_total counter\n", .{});
    try writer.print("flo_processing_ticks_held_total {d}\n", .{snapshot.ticks_held_total});
    try writer.print("# HELP flo_processing_pipelines_waiting_namespace Pipelines waiting for a sink's namespace to be created\n", .{});
    try writer.print("# TYPE flo_processing_pipelines_waiting_namespace gauge\n", .{});
    try writer.print("flo_processing_pipelines_waiting_namespace {d}\n", .{snapshot.pipelines_waiting_namespace});
}

/// Write replication metrics in Prometheus format
fn writeReplicationMetrics(writer: anytype, snapshot: ReplicationMetrics.Snapshot) !void {
    try writer.print("\n# HELP flo_replication_handshake_failures_total Peer connections that failed the handshake (stranger, wrong secret, broken client)\n", .{});
    try writer.print("# TYPE flo_replication_handshake_failures_total counter\n", .{});
    try writer.print("flo_replication_handshake_failures_total {d}\n", .{snapshot.handshake_failures_total});

    try writer.print("\n# HELP flo_replication_frames_rejected_total Frames from a peer that failed validation; each dropped the link\n", .{});
    try writer.print("# TYPE flo_replication_frames_rejected_total counter\n", .{});
    try writer.print("flo_replication_frames_rejected_total {d}\n", .{snapshot.frames_rejected_total});

    try writer.print("\n# HELP flo_replication_frames_dropped_total Peer frames the shard queue had no room for\n", .{});
    try writer.print("# TYPE flo_replication_frames_dropped_total counter\n", .{});
    try writer.print("flo_replication_frames_dropped_total {d}\n", .{snapshot.frames_dropped_total});

    try writer.print("\n# HELP flo_replication_peer_disconnects_total Peer links that went down\n", .{});
    try writer.print("# TYPE flo_replication_peer_disconnects_total counter\n", .{});
    try writer.print("flo_replication_peer_disconnects_total {d}\n", .{snapshot.peer_disconnects_total});

    try writer.print("\n# HELP flo_replication_slow_peer_drops_total Peers dropped for not reading what was queued for them\n", .{});
    try writer.print("# TYPE flo_replication_slow_peer_drops_total counter\n", .{});
    try writer.print("flo_replication_slow_peer_drops_total {d}\n", .{snapshot.slow_peer_drops_total});

    try writer.print("\n# HELP flo_replication_peers_linked Peer links up right now\n", .{});
    try writer.print("# TYPE flo_replication_peers_linked gauge\n", .{});
    try writer.print("flo_replication_peers_linked {d}\n", .{snapshot.peers_linked});
}

fn writeMemoryBudgetMetrics(writer: anytype, snapshot: MemoryBudgetMetrics.Snapshot, pool_use_bytes: u64, now_ms: u64) !void {
    try writer.print("\n# HELP flo_memory_budget_bytes The node's per-node memory budget, the last committed record while provisional\n", .{});
    try writer.print("# TYPE flo_memory_budget_bytes gauge\n", .{});
    try writer.print("flo_memory_budget_bytes {d}\n", .{snapshot.budget_bytes});

    try writer.print("\n# HELP flo_memory_budget_pool_use_bytes The pool's use against the budget, summed over the shards\n", .{});
    try writer.print("# TYPE flo_memory_budget_pool_use_bytes gauge\n", .{});
    try writer.print("flo_memory_budget_pool_use_bytes {d}\n", .{pool_use_bytes});

    try writer.print("\n# HELP flo_memory_budget_governing_node The smallest data-holder, which sets the budget (0 before any derive)\n", .{});
    try writer.print("# TYPE flo_memory_budget_governing_node gauge\n", .{});
    try writer.print("flo_memory_budget_governing_node {d}\n", .{snapshot.governing_node});

    try writer.print("\n# HELP flo_memory_budget_provisional_ms How long the budget has been frozen for an unreported data-holder\n", .{});
    try writer.print("# TYPE flo_memory_budget_provisional_ms gauge\n", .{});
    try writer.print("flo_memory_budget_provisional_ms {d}\n", .{snapshot.provisionalMs(now_ms)});

    try writer.print("\n# HELP flo_memory_budget_provisional_node The unreported data-holder freezing the budget (0 when none)\n", .{});
    try writer.print("# TYPE flo_memory_budget_provisional_node gauge\n", .{});
    try writer.print("flo_memory_budget_provisional_node {d}\n", .{snapshot.provisional_node});
}

/// A shard's reclaim view: how far its log could go, which term holds it
/// and whose view it is (a follower's isn't the group's), what it keeps,
/// and how old the pass is.
fn writeReclaim(writer: anytype, shard_id: u16, r: Reclaim.Value) !void {
    if (r.finished_ms == 0) return;
    try writer.print("flo_shard_reclaim_through{{shard_id=\"{d}\"}} {d}\n", .{ shard_id, r.through });
    try writer.print("flo_shard_reclaim_binding{{shard_id=\"{d}\",term=\"{s}\",view=\"{s}\"}} 1\n", .{ shard_id, Reclaim.termName(r), Reclaim.roleName(r) });
    try writer.print("flo_shard_reclaim_pinned_bytes{{shard_id=\"{d}\"}} {d}\n", .{ shard_id, r.pinned_bytes });
    if (r.stream_pin > 0) try writer.print("flo_shard_reclaim_stream_pin{{shard_id=\"{d}\"}} {d}\n", .{ shard_id, r.stream_pin });
    const age = @import("stdx").time.monotonicMs() -| r.finished_ms;
    try writer.print("flo_shard_reclaim_pass_age_seconds{{shard_id=\"{d}\"}} {d}.{d:0>3}\n", .{ shard_id, age / 1000, age % 1000 });
    try writer.print("flo_shard_reclaim_scan_skipped_total{{shard_id=\"{d}\"}} {d}\n", .{ shard_id, r.skipped });
    if (r.full_ms > 0) {
        const full_age = @import("stdx").time.monotonicMs() -| r.full_ms;
        try writer.print("flo_shard_reclaim_full_pass_age_seconds{{shard_id=\"{d}\"}} {d}.{d:0>3}\n", .{ shard_id, full_age / 1000, full_age % 1000 });
    }
}

/// Write per-shard metrics in Prometheus format
fn writeShardMetrics(writer: anytype, snap: ShardMetrics.Snapshot) !void {
    try writer.print("flo_shard_connections{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.connections });
    try writer.print("flo_shard_commands_total{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.commands_total });
    try writer.print("flo_shard_bytes_received_total{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.bytes_received });
    try writer.print("flo_shard_bytes_sent_total{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.bytes_sent });
    try writer.print("flo_shard_subscriptions{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.subscriptions });
    try writer.print("flo_shard_reactor_loops_total{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.reactor_loops });
    try writer.print("flo_shard_inbox_processed_total{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.inbox_processed });
    try writer.print("flo_shard_inbox_pending{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.inbox_pending });
    try writer.print("flo_shard_cross_shard_requests_in_flight{{shard_id=\"{d}\",class=\"client_forward\"}} {d}\n", .{ snap.shard_id, snap.cross_shard_in_flight });
    const cinfo = @typeInfo(ShardMetrics.CrossShardClass).@"enum";
    inline for (cinfo.field_names, cinfo.field_values) |cname, cvalue| {
        try writer.print("flo_shard_cross_shard_overloaded_total{{shard_id=\"{d}\",class=\"" ++ cname ++ "\"}} {d}\n", .{ snap.shard_id, snap.cross_shard_overloaded[cvalue] });
    }
    const finfo = @typeInfo(ShardMetrics.ForwardRefused).@"enum";
    inline for (finfo.field_names, finfo.field_values) |fname, fvalue| {
        try writer.print("flo_shard_forward_refused_total{{shard_id=\"{d}\",reason=\"" ++ fname ++ "\"}} {d}\n", .{ snap.shard_id, snap.forward_refused[fvalue] });
    }
    const minfo = @typeInfo(ShardMetrics.ReadMissOp).@"enum";
    const hinfo = @typeInfo(ShardMetrics.ReadMiss).@"enum";
    inline for (minfo.field_names, minfo.field_values) |mname, mvalue| inline for (hinfo.field_names, hinfo.field_values) |hname, hvalue| {
        try writer.print("flo_shard_read_misses_total{{shard_id=\"{d}\",op=\"" ++ mname ++ "\",answer=\"" ++ hname ++ "\"}} {d}\n", .{ snap.shard_id, snap.read_misses[mvalue][hvalue] });
    };
    const kinfo = @typeInfo(ShardMetrics.HandBackKind).@"enum";
    const oinfo = @typeInfo(ShardMetrics.HandBackOutcome).@"enum";
    inline for (kinfo.field_names, kinfo.field_values) |kname, kvalue| inline for (oinfo.field_names, oinfo.field_values) |oname, ovalue| {
        try writer.print("flo_shard_handbacks_total{{shard_id=\"{d}\",kind=\"" ++ kname ++ "\",outcome=\"" ++ oname ++ "\"}} {d}\n", .{ snap.shard_id, snap.handbacks[kvalue][ovalue] });
    };
    try writer.print("flo_shard_cross_shard_timeouts_total{{shard_id=\"{d}\",class=\"client_forward\"}} {d}\n", .{ snap.shard_id, snap.cross_shard_timeouts });
    try writer.print("flo_shard_cross_shard_timeouts_total{{shard_id=\"{d}\",class=\"gather\"}} {d}\n", .{ snap.shard_id, snap.gather_timeouts });
    try writer.print("flo_shard_raft_stranger_frames_dropped_total{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.stranger_frames_dropped });
    try writer.print("flo_shard_raft_vouch_asks_total{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.vouch_asks });
    try writer.print("flo_shard_raft_vouches_taken_total{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.vouches_taken });
    try writer.print("flo_shard_raft_vouched_config_index{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.vouched_config_index });
    try writer.print("flo_shard_oldest_cross_shard_wait_seconds{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.oldest_cross_shard_wait_s });
    try writer.print("flo_shard_replies_dropped_total{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.replies_dropped });
    const rinfo = @typeInfo(ShardMetrics.RemovalOutcome).@"enum";
    inline for (rinfo.field_names, rinfo.field_values) |rname, rvalue| {
        try writer.print("flo_shard_removal_notices_total{{shard_id=\"{d}\",outcome=\"" ++ rname ++ "\"}} {d}\n", .{ snap.shard_id, snap.removal_notices[rvalue] });
    }
    try writer.print("flo_shard_handler_no_answer_total{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.handler_no_answer });
    inline for (@typeInfo(silent_loss.Path).@"enum".field_names, 0..) |name, i| {
        try writer.print("flo_shard_silent_loss_total{{shard_id=\"{d}\",path=\"" ++ name ++ "\"}} {d}\n", .{ snap.shard_id, snap.silent_loss[i] });
    }
    try writer.print("flo_shard_duplicate_index_total{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.duplicate_index });
    try writer.print("flo_shard_persist_failures_total{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.persist_failures });
    try writer.print("flo_shard_arm_failures_total{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.arm_failures });
    try writer.print("flo_shard_connection_throttles_total{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.connection_throttles });
    try writer.print("flo_shard_stale_events_dropped_total{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.stale_events_dropped });
    try writer.print("flo_shard_reactor_internal_op_failures_total{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.reactor_internal_op_failures });
    try writer.print("flo_shard_reactor_poll_changes_pending{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.reactor_poll_changes_pending });
    try writer.print("flo_shard_reactor_orphans_pending{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.reactor_orphans_pending });
    try writer.print("flo_shard_flushes_failing_for_seconds{{shard_id=\"{d}\"}} {d}.{d:0>3}\n", .{ snap.shard_id, snap.flushes_failing_for_ms / 1000, snap.flushes_failing_for_ms % 1000 });
    try writer.print("flo_shard_snapshot_skipped_total{{shard_id=\"{d}\",reason=\"leader_not_ready\"}} {d}\n", .{ snap.shard_id, snap.snapshot_skipped_leader_not_ready });
    for (SNAPSHOT_SKIPS, snap.snapshot_skipped) |reason, n| try writer.print("flo_shard_snapshot_skipped_total{{shard_id=\"{d}\",reason=\"{s}\"}} {d}\n", .{ snap.shard_id, reason, n });
    for (SNAPSHOT_ENDS, snap.snapshot_ended) |result, n| try writer.print("flo_shard_snapshots_total{{shard_id=\"{d}\",result=\"{s}\"}} {d}\n", .{ snap.shard_id, result, n });
    try writer.print("flo_shard_snapshot_bars_since_root{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.snapshot_bars_since_root });
    try writer.print("flo_shard_snapshot_root_age_seconds{{shard_id=\"{d}\"}} {d}.{d:0>3}\n", .{ snap.shard_id, snap.snapshot_root_age_ms / 1000, snap.snapshot_root_age_ms % 1000 });
    try writer.print("flo_shard_snapshots_above_log{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.snapshots_above_log });
    try writer.print("flo_shard_snapshot_start_index{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.snapshot_start_index });
    for (SNAPSHOT_REFUSALS, snap.snapshot_start_no_good) |reason, n| try writer.print("flo_shard_snapshot_start_no_good{{shard_id=\"{d}\",reason=\"{t}\"}} {d}\n", .{ snap.shard_id, reason, n });
    try writer.print("flo_shard_ts_points{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.ts_points });
    try writer.print("flo_shard_ts_point_bytes{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.ts_point_bytes });
    try writer.print("flo_shard_pool_use_bytes{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.pool_use_bytes });
    // No line while unbound: 0 would read as a share every write is over.
    if (snap.pool_share_bytes > 0) try writer.print("flo_shard_pool_share_bytes{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.pool_share_bytes });
    try writer.print("flo_shard_memory_refusals_total{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.memory_refusals });
    try writer.print("flo_shard_history_usage_drift_total{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.history_usage_drift });
    try writer.print("flo_shard_quota_reserve_drift_total{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.quota_reserve_drift });
    try writer.print("flo_shard_quota_refusals_total{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.quota_refusals });
    try writer.print("flo_shard_share_refusals_total{{shard_id=\"{d}\",bound=\"limit\"}} {d}\n", .{ snap.shard_id, snap.share_refusals_own });
    try writer.print("flo_shard_share_refusals_total{{shard_id=\"{d}\",bound=\"full\"}} {d}\n", .{ snap.shard_id, snap.share_refusals_full });
    try writer.print("flo_shard_share_drift_total{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.share_drift });
    try writer.print("flo_shard_run_bytes{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.run_bytes });
    try writer.print("flo_shard_run_namespaces{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.run_namespaces });
    // No lines while unbound, as the share's own.
    if (snap.run_budget_bytes > 0) {
        try writer.print("flo_shard_run_budget_bytes{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.run_budget_bytes });
        try writer.print("flo_shard_run_limit_bytes{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.run_limit_bytes });
    }
    try writer.print("flo_shard_workflow_quota_held_runs{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.quota_held_runs });
    for ([_][]const u8{ "workflow", "action" }, snap.runs_unlisted) |family, n| try writer.print("flo_shard_runs_unlisted_total{{shard_id=\"{d}\",family=\"{s}\"}} {d}\n", .{ snap.shard_id, family, n });
    for (TS_LATE_EDGES, snap.ts_late) |edge, n| try writer.print("flo_ts_late_points_total{{shard_id=\"{d}\",behind=\"{s}\"}} {d}\n", .{ snap.shard_id, edge, n });
    for (std.enums.values(SenderBug), snap.channel_sender_bugs) |bug, n| try writer.print("flo_shard_channel_sender_bugs_total{{shard_id=\"{d}\",reason=\"{s}\"}} {d}\n", .{ snap.shard_id, @tagName(bug), n });
    try writer.print("flo_shard_channel_outbox_bytes{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.channel_outbox_bytes });
    // Only reasons seen: most targets refuse a sink's write for few
    // reasons.
    for (std.enums.values(Reason)) |k| {
        const n = snap.channel_sink_refusals.get(k);
        if (n > 0) try writer.print("flo_shard_channel_sink_refusals_total{{shard_id=\"{d}\",reason=\"{s}\"}} {d}\n", .{ snap.shard_id, @tagName(k), n });
    }
    if (snap.channel_sink_skipped_writes > 0) try writer.print("flo_shard_channel_sink_skipped_writes_total{{shard_id=\"{d}\"}} {d}\nflo_shard_channel_sink_skipped_bytes_total{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.channel_sink_skipped_writes, snap.shard_id, snap.channel_sink_skipped_bytes });

    try writer.print("flo_shard_channel_parked_messages{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.channel_parked_messages });
    try writer.print("flo_shard_channel_parked_bytes{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.channel_parked_bytes });
    try writer.print("flo_shard_channel_parked_targets{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.channel_parked_targets });
    try writer.print("flo_shard_channel_parked_oldest_seconds{{shard_id=\"{d}\"}} {d}.{d:0>3}\n", .{ snap.shard_id, snap.channel_parked_oldest_ms / 1000, snap.channel_parked_oldest_ms % 1000 });
    try writer.print("flo_shard_snapshot_bar_last{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.bar_last });
    try writer.print("flo_shard_snapshot_bar_bytes{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.bar_bytes });
    try writeReclaim(writer, snap.shard_id, snap.reclaim);
    try writer.print("flo_shard_bulk_orphan_note_failures_total{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.bulk_orphan_note_failures });
    try writer.print("flo_shard_hardstate_failures_total{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.hardstate_failures });
    try writer.print("flo_shard_hardstate_failing_for_seconds{{shard_id=\"{d}\"}} {d}.{d:0>3}\n", .{ snap.shard_id, snap.hardstate_failing_for_ms / 1000, snap.hardstate_failing_for_ms % 1000 });
    try writer.print("flo_shard_buffer_failures_total{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.buffer_failures });
    try writer.print("flo_shard_buffer_failing_for_seconds{{shard_id=\"{d}\"}} {d}.{d:0>3}\n", .{ snap.shard_id, snap.buffer_failing_for_ms / 1000, snap.buffer_failing_for_ms % 1000 });
    try writer.print("flo_shard_gap_open_for_seconds{{shard_id=\"{d}\"}} {d}.{d:0>3}\n", .{ snap.shard_id, snap.gap_open_for_ms / 1000, snap.gap_open_for_ms % 1000 });
    try writer.print("flo_shard_offline{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.offline });
    try writer.print("flo_shard_read_blocked{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.read_blocked });
    try writer.print("flo_shard_read_blocks_total{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.read_blocks_total });
    try writer.print("flo_shard_read_blocked_seconds_total{{shard_id=\"{d}\"}} {d:.3}\n", .{ snap.shard_id, @as(f64, @floatFromInt(snap.read_blocked_ms_total)) / 1000.0 });
    try writer.print("flo_processing_failed_jobs{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.processing_failed_jobs });
    try writer.print("flo_processing_held_jobs{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.processing_held_jobs });
    try writer.print("flo_shard_duties_held{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.duties_held });
    try writer.print("flo_shard_duty_oldest_held_seconds{{shard_id=\"{d}\"}} {d}.{d:0>3}\n", .{ snap.shard_id, snap.duty_oldest_held_ms / 1000, snap.duty_oldest_held_ms % 1000 });
    const skew = @abs(snap.stamp_skew_ms);
    try writer.print("flo_shard_stamp_skew_seconds{{shard_id=\"{d}\"}} {s}{d}.{d:0>3}\n", .{ snap.shard_id, if (snap.stamp_skew_ms < 0) "-" else "", skew / 1000, skew % 1000 });
    try writer.print("flo_stream_skipped_appends_total{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.stream_skipped_appends });
    try writer.print("flo_kv_txns_reaped_total{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.kv_txns_reaped });
    inline for (ShardMetrics.PAUSE_REASONS, 0..) |reason, i| {
        try writer.print("flo_shard_connections_paused{{shard_id=\"{d}\",reason=\"" ++ reason ++ "\"}} {d}\n", .{ snap.shard_id, snap.connections_paused[i] });
    }
    try writer.print("flo_kv_txn_other_client_total{{shard_id=\"{d}\"}} {d}\n", .{ snap.shard_id, snap.kv_txn_other_client });
    inline for (ShardMetrics.JUDGED_APART, 0..) |how, i| {
        try writer.print("flo_auth_shards_disagree_total{{shard_id=\"{d}\",how=\"" ++ how ++ "\"}} {d}\n", .{ snap.shard_id, snap.judged_apart[i] });
    }
    inline for (ShardMetrics.WOULD_DENY, 0..) |why, i| {
        try writer.print("flo_auth_would_deny_total{{shard_id=\"{d}\",reason=\"" ++ why ++ "\"}} {d}\n", .{ snap.shard_id, snap.would_deny[i] });
    }
}

// ============================================================================
// Tests
// ============================================================================

const testing = std.testing;

test "registry: register and export stream metrics" {
    const allocator = testing.allocator;

    var registry = MetricsRegistry.init(allocator);
    defer registry.deinit();

    // Register stream
    const metrics1 = try registry.registerStream("prod", "orders", 0);
    const metrics2 = try registry.registerStream("prod", "orders", 1);
    const metrics3 = try registry.registerStream("test", "events", 0);

    // Simulate some operations
    metrics1.recordAppend(10, 1024);
    metrics2.recordAppend(5, 512);
    metrics3.recordRead(3, 256);

    // Export
    const prometheus_text = try registry.exportPrometheus(allocator);
    defer allocator.free(prometheus_text);

    // Verify output contains all streams
    try testing.expect(std.mem.indexOf(u8, prometheus_text, "namespace=\"prod\",topic=\"orders\",partition=\"0\"") != null);
    try testing.expect(std.mem.indexOf(u8, prometheus_text, "namespace=\"prod\",topic=\"orders\",partition=\"1\"") != null);
    try testing.expect(std.mem.indexOf(u8, prometheus_text, "namespace=\"test\",topic=\"events\",partition=\"0\"") != null);

    // Verify metrics values
    try testing.expect(std.mem.indexOf(u8, prometheus_text, "flo_stream_append_records_total") != null);
    try testing.expect(std.mem.indexOf(u8, prometheus_text, "flo_stream_read_records_total") != null);
}

test "registry: paused connections are exported by what they wait for" {
    var sm = ShardMetrics.init(3);
    sm.setConnectionsPaused(.{ 1, 2, 3, 4, 5, 6, 7, 8, 9 });
    // Every shard metric, with room for more.
    var buf: [16384]u8 = undefined;
    var w = std.Io.Writer.fixed(&buf);
    try writeShardMetrics(&w, sm.snapshot());
    const text = w.buffered();
    inline for (ShardMetrics.PAUSE_REASONS, 1..) |reason, n| {
        const line = std.fmt.comptimePrint("flo_shard_connections_paused{{shard_id=\"3\",reason=\"{s}\"}} {d}\n", .{ reason, n });
        try testing.expect(std.mem.indexOf(u8, text, line) != null);
    }
}

test "registry: duplicate registration returns same metrics" {
    const allocator = testing.allocator;

    var registry = MetricsRegistry.init(allocator);
    defer registry.deinit();

    const metrics1 = try registry.registerStream("prod", "orders", 0);
    const metrics2 = try registry.registerStream("prod", "orders", 0);

    // Should be the same pointer
    try testing.expectEqual(metrics1, metrics2);

    // Updating one should update the other
    metrics1.recordAppend(10, 1024);
    const snap = metrics2.snapshot();
    try testing.expectEqual(@as(u64, 10), snap.append_records_total);
}

test "registry: stream count" {
    const allocator = testing.allocator;

    var registry = MetricsRegistry.init(allocator);
    defer registry.deinit();

    try testing.expectEqual(@as(usize, 0), registry.streamCount());

    _ = try registry.registerStream("prod", "orders", 0);
    try testing.expectEqual(@as(usize, 1), registry.streamCount());

    _ = try registry.registerStream("prod", "orders", 1);
    try testing.expectEqual(@as(usize, 2), registry.streamCount());

    // Duplicate registration doesn't increase count
    _ = try registry.registerStream("prod", "orders", 0);
    try testing.expectEqual(@as(usize, 2), registry.streamCount());
}

test "registry: per-shard metrics" {
    const allocator = testing.allocator;

    var registry = MetricsRegistry.init(allocator);
    defer registry.deinit();

    // Before initShards, shardMetrics returns null
    try testing.expect(registry.shardMetrics(0) == null);
    try testing.expectEqual(@as(u32, 0), registry.shardCount());

    // Initialize 4 shards
    try registry.initShards(4);
    try testing.expectEqual(@as(u32, 4), registry.shardCount());

    // Access shard metrics
    const shard0 = registry.shardMetrics(0).?;
    const shard1 = registry.shardMetrics(1).?;

    // Out of range returns null
    try testing.expect(registry.shardMetrics(4) == null);
    try testing.expect(registry.shardMetrics(100) == null);

    // Update shard counters
    shard0.connectionOpened();
    shard0.connectionOpened();
    shard0.recordCommand();
    shard0.recordBytesReceived(1024);
    shard1.connectionOpened();
    shard1.recordCommand();
    shard1.recordCommand();
    shard1.recordBytesSent(2048);

    // Verify snapshots
    const snap0 = shard0.snapshot();
    try testing.expectEqual(@as(u64, 2), snap0.connections);
    try testing.expectEqual(@as(u64, 1), snap0.commands_total);
    try testing.expectEqual(@as(u64, 1024), snap0.bytes_received);
    try testing.expectEqual(@as(u16, 0), snap0.shard_id);

    const snap1 = shard1.snapshot();
    try testing.expectEqual(@as(u64, 1), snap1.connections);
    try testing.expectEqual(@as(u64, 2), snap1.commands_total);
    try testing.expectEqual(@as(u64, 2048), snap1.bytes_sent);
    try testing.expectEqual(@as(u16, 1), snap1.shard_id);
}

test "registry: per-shard prometheus export" {
    const allocator = testing.allocator;

    var registry = MetricsRegistry.init(allocator);
    defer registry.deinit();

    try registry.initShards(2);

    // Add some shard activity
    const shard0 = registry.shardMetrics(0).?;
    shard0.connectionOpened();
    shard0.recordCommand();

    const shard1 = registry.shardMetrics(1).?;
    shard1.recordBytesReceived(512);

    const text = try registry.exportPrometheus(allocator);
    defer allocator.free(text);

    // Verify per-shard metrics appear
    try testing.expect(std.mem.indexOf(u8, text, "flo_shards_total 2") != null);
    try testing.expect(std.mem.indexOf(u8, text, "flo_shard_connections{shard_id=\"0\"} 1") != null);
    try testing.expect(std.mem.indexOf(u8, text, "flo_shard_commands_total{shard_id=\"0\"} 1") != null);
    try testing.expect(std.mem.indexOf(u8, text, "flo_shard_bytes_received_total{shard_id=\"1\"} 512") != null);
}

test "registry: a shard's pool share has no line until one is bound" {
    const allocator = testing.allocator;
    var registry = MetricsRegistry.init(allocator);
    defer registry.deinit();
    try registry.initShards(2);
    {
        const text = try registry.exportPrometheus(allocator);
        defer allocator.free(text);
        try testing.expect(std.mem.indexOf(u8, text, "flo_shard_pool_share_bytes") == null);
    }
    registry.shardMetrics(1).?.pool_share_bytes.store(4096, .monotonic);
    const text = try registry.exportPrometheus(allocator);
    defer allocator.free(text);
    try testing.expect(std.mem.indexOf(u8, text, "flo_shard_pool_share_bytes{shard_id=\"1\"} 4096\n") != null);
    try testing.expect(std.mem.indexOf(u8, text, "flo_shard_pool_share_bytes{shard_id=\"0\"}") == null);
    try testing.expect(std.mem.indexOf(u8, text, "flo_shard_memory_refusals_total{shard_id=\"1\"} 0\n") != null);
    try testing.expect(std.mem.indexOf(u8, text, "flo_shard_history_usage_drift_total{shard_id=\"1\"} 0\n") != null);
    try testing.expect(std.mem.indexOf(u8, text, "flo_shard_workflow_quota_held_runs{shard_id=\"1\"} 0\n") != null);
    try testing.expect(std.mem.indexOf(u8, text, "flo_shard_runs_unlisted_total{shard_id=\"1\",family=\"action\"} 0\n") != null);
}

test "registry: a follower's read misses are counted by op and by how they were answered" {
    const allocator = testing.allocator;
    var registry = MetricsRegistry.init(allocator);
    defer registry.deinit();
    try registry.initShards(1);
    const shard0 = registry.shardMetrics(0).?;
    shard0.recordReadMiss(.stream_read, .leader);
    shard0.recordReadMiss(.stream_read, .leader);
    shard0.recordReadMiss(.ts_read, .stale);
    const text = try registry.exportPrometheus(allocator);
    defer allocator.free(text);
    try testing.expect(std.mem.indexOf(u8, text, "flo_shard_read_misses_total{shard_id=\"0\",op=\"stream_read\",answer=\"leader\"} 2") != null);
    try testing.expect(std.mem.indexOf(u8, text, "flo_shard_read_misses_total{shard_id=\"0\",op=\"stream_read\",answer=\"stale\"} 0") != null);
    try testing.expect(std.mem.indexOf(u8, text, "flo_shard_read_misses_total{shard_id=\"0\",op=\"ts_read\",answer=\"stale\"} 1") != null);
}

test "registry: hand-backs refused at propose are counted by kind and by what became of them" {
    const allocator = testing.allocator;
    var registry = MetricsRegistry.init(allocator);
    defer registry.deinit();
    try registry.initShards(1);
    const shard0 = registry.shardMetrics(0).?;
    shard0.recordHandBack(.group, .retried);
    shard0.recordHandBack(.action, .dropped);
    shard0.recordHandBack(.action, .dropped);
    const text = try registry.exportPrometheus(allocator);
    defer allocator.free(text);
    try testing.expect(std.mem.indexOf(u8, text, "flo_shard_handbacks_total{shard_id=\"0\",kind=\"group\",outcome=\"retried\"} 1") != null);
    try testing.expect(std.mem.indexOf(u8, text, "flo_shard_handbacks_total{shard_id=\"0\",kind=\"group\",outcome=\"dropped\"} 0") != null);
    try testing.expect(std.mem.indexOf(u8, text, "flo_shard_handbacks_total{shard_id=\"0\",kind=\"action\",outcome=\"dropped\"} 2") != null);
}

test "registry: client starts the start rate refused are counted by what held them" {
    const allocator = testing.allocator;
    var registry = MetricsRegistry.init(allocator);
    defer registry.deinit();
    registry.workflow.recordRateRefused(.namespace);
    registry.workflow.recordRateRefused(.share);
    registry.workflow.recordRateRefused(.share);
    const text = try registry.exportPrometheus(allocator);
    defer allocator.free(text);
    for ([_][]const u8{ "{by=\"namespace\"} 1\n", "{by=\"shard\"} 0\n", "{by=\"share\"} 2\n" }) |line| {
        var buf: [96]u8 = undefined;
        try testing.expect(std.mem.indexOf(u8, text, try std.fmt.bufPrint(&buf, "flo_workflow_starts_rate_refused_total{s}", .{line})) != null);
    }
}

test "registry: double initShards fails" {
    const allocator = testing.allocator;

    var registry = MetricsRegistry.init(allocator);
    defer registry.deinit();

    try registry.initShards(4);
    try testing.expectError(error.AlreadyInitialized, registry.initShards(2));
}

test "registry: shard metrics connection open/close" {
    const allocator = testing.allocator;

    var registry = MetricsRegistry.init(allocator);
    defer registry.deinit();

    try registry.initShards(1);
    const shard = registry.shardMetrics(0).?;

    shard.connectionOpened();
    shard.connectionOpened();
    shard.connectionOpened();
    try testing.expectEqual(@as(u64, 3), shard.snapshot().connections);

    shard.connectionClosed();
    try testing.expectEqual(@as(u64, 2), shard.snapshot().connections);
}

test "registry: shard metrics reactor and inbox" {
    const allocator = testing.allocator;

    var registry = MetricsRegistry.init(allocator);
    defer registry.deinit();

    try registry.initShards(2);
    const shard = registry.shardMetrics(0).?;

    shard.recordReactorLoop();
    shard.recordReactorLoop();
    shard.recordInboxProcessed(10);
    shard.setInboxPending(5);

    const snap = shard.snapshot();
    try testing.expectEqual(@as(u64, 2), snap.reactor_loops);
    try testing.expectEqual(@as(u64, 10), snap.inbox_processed);
    try testing.expectEqual(@as(u64, 5), snap.inbox_pending);
}

test "registry: queue and stream series are exactly the ones something records" {
    var registry = MetricsRegistry.init(testing.allocator);
    defer registry.deinit();
    _ = try registry.registerQueue("prod", "jobs");
    _ = try registry.registerStream("prod", "orders", 0);

    const text = try registry.exportPrometheus(testing.allocator);
    defer testing.allocator.free(text);

    const want = [_][]const u8{
        "flo_queue_enqueue_ops_total",   "flo_queue_enqueue_messages_total", "flo_queue_enqueue_bytes_total",
        "flo_queue_dequeue_ops_total",   "flo_queue_dequeue_messages_total", "flo_queue_dequeue_bytes_total",
        "flo_queue_dequeue_empty_total", "flo_stream_append_ops_total",      "flo_stream_append_records_total",
        "flo_stream_append_bytes_total", "flo_stream_read_ops_total",        "flo_stream_read_records_total",
        "flo_stream_read_bytes_total",   "flo_stream_read_empty_total",      "flo_queue_cap_mismatch_total",
    };
    var seen: [want.len]bool = @splat(false);
    var lines = std.mem.tokenizeScalar(u8, text, '\n');
    while (lines.next()) |line| {
        if (!std.mem.startsWith(u8, line, "flo_queue_") and !std.mem.startsWith(u8, line, "flo_stream_")) continue;
        const name = line[0 .. std.mem.indexOfAny(u8, line, "{ ") orelse line.len];
        for (want, 0..) |w, i| {
            if (!std.mem.eql(u8, w, name)) continue;
            try testing.expect(!seen[i]);
            seen[i] = true;
            break;
        } else {
            std.debug.print("unexpected series {s}\n", .{name});
            return error.TestUnexpectedResult;
        }
    }
    for (seen, want) |s, w| {
        if (!s) std.debug.print("missing series {s}\n", .{w});
        try testing.expect(s);
    }
}

test "MetricsRegistry: a registered entry stays where it is while later registrations grow the maps" {
    var registry = MetricsRegistry.init(std.testing.allocator);
    defer registry.deinit();
    const stream = try registry.registerStream("ns", "first", 0);
    const queue = try registry.registerQueue("ns", "first");
    const log = try registry.registerTieredLog(0);
    var name: [32]u8 = undefined;
    for (1..200) |i| {
        const n = try std.fmt.bufPrint(&name, "s{d}", .{i});
        _ = try registry.registerStream("ns", n, 0);
        _ = try registry.registerQueue("ns", n);
        _ = try registry.registerTieredLog(@intCast(i));
    }
    // What a shard kept is still the registry's entry.
    try std.testing.expectEqual(stream, try registry.registerStream("ns", "first", 0));
    try std.testing.expectEqual(queue, try registry.registerQueue("ns", "first"));
    try std.testing.expectEqual(log, try registry.registerTieredLog(0));
    // And an unregistered stream's entry goes with it.
    registry.unregisterStream("ns", "s1", 0);
    try std.testing.expectEqual(@as(usize, 199), registry.streams.count());
}

test "MetricsRegistry: a shard writing through its metrics while another thread registers loses nothing" {
    var registry = MetricsRegistry.init(std.testing.allocator);
    defer registry.deinit();
    const queue = try registry.registerQueue("ns", "held");
    const Registrar = struct {
        fn run(r: *MetricsRegistry) void {
            var name: [32]u8 = undefined;
            for (0..2000) |i| {
                const n = std.fmt.bufPrint(&name, "q{d}", .{i}) catch unreachable;
                _ = r.registerQueue("ns", n) catch unreachable;
                _ = r.registerTieredLog(@intCast(i)) catch unreachable;
            }
        }
    };
    const thread = try std.Thread.spawn(.{}, Registrar.run, .{&registry});
    const writes = 200_000;
    for (0..writes) |_| queue.recordEnqueue(1, 1);
    thread.join();
    try std.testing.expectEqual(@as(u64, writes), (try registry.registerQueue("ns", "held")).snapshot().enqueue_ops_total);
}

test "MemoryBudgetMetrics: provisional_ms is computed at scrape, so it grows with time" {
    var m = MemoryBudgetMetrics.init();
    // Not provisional: 0 whatever the clock reads.
    m.set(100, 7, 0, 0);
    try std.testing.expectEqual(@as(u64, 0), m.snapshot().provisionalMs(5000));
    // Provisional since t=1000, node 9: the duration grows between applies.
    m.set(100, 7, 1000, 9);
    try std.testing.expectEqual(@as(u64, 0), m.snapshot().provisionalMs(1000));
    try std.testing.expectEqual(@as(u64, 4000), m.snapshot().provisionalMs(5000));
    // A clock reading before the stamp (skew) never goes negative.
    try std.testing.expectEqual(@as(u64, 0), m.snapshot().provisionalMs(500));
    try std.testing.expectEqual(@as(u64, 9), m.snapshot().provisional_node);
}

test "metrics: a shard's reclaim view and its log bytes by namespace show once a pass published them" {
    const allocator = testing.allocator;
    var registry = MetricsRegistry.init(allocator);
    defer registry.deinit();
    try registry.initShards(1);
    const s = registry.shardMetrics(0).?;
    const none = try registry.exportPrometheus(allocator);
    defer allocator.free(none);
    try testing.expect(std.mem.indexOf(u8, none, "flo_shard_reclaim_through{") == null);
    try testing.expect(std.mem.indexOf(u8, none, "flo_namespace_log_bytes{") == null);
    s.reclaim.set(.{ .finished_ms = 1, .full_ms = 1, .through = 0, .binding = 0, .role = 1, .stream_pin = 7, .pinned_bytes = 900, .skipped = 0 });
    var row: LogTop.Row = .{ .bytes = 600 };
    @memcpy(row.name[0..4], "orgs");
    row.name_len = 4;
    s.log_top.publish(&.{row}, 300);
    const text = try registry.exportPrometheus(allocator);
    defer allocator.free(text);
    try testing.expect(std.mem.indexOf(u8, text, "flo_shard_reclaim_through{shard_id=\"0\"} 0") != null);
    try testing.expect(std.mem.indexOf(u8, text, "flo_shard_reclaim_binding{shard_id=\"0\",term=\"snapshot\",view=\"follower\"} 1") != null);
    try testing.expect(std.mem.indexOf(u8, text, "flo_shard_reclaim_pinned_bytes{shard_id=\"0\"} 900") != null);
    try testing.expect(std.mem.indexOf(u8, text, "flo_shard_reclaim_stream_pin{shard_id=\"0\"} 7") != null);
    try testing.expect(std.mem.indexOf(u8, text, "flo_shard_reclaim_full_pass_age_seconds{shard_id=\"0\"}") != null);
    try testing.expect(std.mem.indexOf(u8, text, "# TYPE flo_shard_bulk_orphan_note_failures_total counter") != null);
    try testing.expect(std.mem.indexOf(u8, text, "flo_namespace_log_bytes{shard_id=\"0\",namespace=\"orgs\"} 600") != null);
    try testing.expect(std.mem.indexOf(u8, text, "flo_namespace_log_bytes{shard_id=\"0\",namespace=\"_other\"} 300") != null);
}

test "metrics: a namespace named other and the remainder are two series, never one label set twice" {
    const allocator = testing.allocator;
    var registry = MetricsRegistry.init(allocator);
    defer registry.deinit();
    try registry.initShards(1);
    const s = registry.shardMetrics(0).?;
    var row: LogTop.Row = .{ .bytes = 600 };
    @memcpy(row.name[0..5], "other");
    row.name_len = 5;
    s.log_top.publish(&.{row}, 300);
    const text = try registry.exportPrometheus(allocator);
    defer allocator.free(text);
    try testing.expect(std.mem.indexOf(u8, text, "flo_namespace_log_bytes{shard_id=\"0\",namespace=\"other\"} 600") != null);
    try testing.expect(std.mem.indexOf(u8, text, "flo_namespace_log_bytes{shard_id=\"0\",namespace=\"_other\"} 300") != null);
    // Each label set once.
    var it = std.mem.splitScalar(u8, text, '\n');
    var seen: usize = 0;
    while (it.next()) |line| {
        if (std.mem.startsWith(u8, line, "flo_namespace_log_bytes{shard_id=\"0\",namespace=\"other\"}")) seen += 1;
    }
    try testing.expectEqual(@as(usize, 1), seen);
}

/// The value of label `name` in a series `line`, its escapes undone, as a
/// Prometheus parser reads it.
fn labelForTest(buf: []u8, line: []const u8, comptime name: []const u8) ![]const u8 {
    var i = (std.mem.indexOf(u8, line, name ++ "=\"") orelse return error.NoLabel) + name.len + 2;
    var n: usize = 0;
    while (i < line.len) : (i += 1) {
        var c = line[i];
        if (c == '"') {
            if (i + 1 >= line.len or (line[i + 1] != ',' and line[i + 1] != '}')) return error.EndsEarly;
            return if (std.unicode.utf8ValidateSlice(buf[0..n])) buf[0..n] else error.NotUtf8;
        }
        if (c == '\\') {
            i += 1;
            c = switch (if (i < line.len) line[i] else 0) {
                '\\' => '\\',
                '"' => '"',
                'n' => '\n',
                else => return error.UnknownEscape,
            };
        }
        buf[n] = c;
        n += 1;
    }
    return error.Unclosed;
}

test "metrics: a name reads back as it was given from every series it labels" {
    const allocator = testing.allocator;
    for ([_][2][]const u8{
        .{ "a\"b", "a\"b" },
        .{ "a\\", "a\\" },
        .{ "a\\\"} 1", "a\\\"} 1" },
        .{ "a\nb", "a\nb" },
        .{ "a\\nb", "a\\nb" },
        .{ "caf\u{e9} \u{1f600}", "caf\u{e9} \u{1f600}" },
        // Not UTF-8, in the middle and cut short at the end.
        .{ "a\xffb\xc3", "a\\xffb\\xc3" },
    }) |c| {
        const given, const read = c;
        var registry = MetricsRegistry.init(allocator);
        defer registry.deinit();
        try registry.initShards(1);
        (try registry.registerStream(given, given, 7)).recordAppend(1, 2);
        _ = try registry.registerQueue(given, given);
        _ = try registry.registerKVNamespace(given);
        var row: LogTop.Row = .{ .bytes = 600, .name_len = @intCast(given.len) };
        @memcpy(row.name[0..given.len], given);
        registry.shardMetrics(0).?.log_top.publish(&.{row}, 300);
        const text = try registry.exportPrometheus(allocator);
        defer allocator.free(text);

        var seen: [4]usize = @splat(0);
        var lines = std.mem.splitScalar(u8, text, '\n');
        while (lines.next()) |line| {
            var buf: [64]u8 = undefined;
            const family: usize = for ([_][]const u8{ "flo_stream_append_ops_total{", "flo_queue_enqueue_ops_total{", "flo_kv_keys{", "flo_namespace_log_bytes{" }, 0..) |f, i| {
                if (std.mem.startsWith(u8, line, f)) break i;
            } else continue;
            const ns = try labelForTest(&buf, line, "namespace");
            if (family == 3 and std.mem.eql(u8, ns, LogTop.REST)) continue;
            try testing.expectEqualStrings(read, ns);
            if (family == 0) try testing.expectEqualStrings(read, try labelForTest(&buf, line, "topic"));
            if (family == 0) try testing.expectEqualStrings("7", try labelForTest(&buf, line, "partition"));
            if (family == 1) try testing.expectEqualStrings(read, try labelForTest(&buf, line, "queue"));
            seen[family] += 1;
        }
        // Each on one line of its own, whatever it holds.
        try testing.expectEqual([4]usize{ 1, 1, 1, 1 }, seen);
    }
}
