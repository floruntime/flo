//! Processing Handler — registers stream processing opcodes with Dispatcher.
//!
//! Stream processing is a Layer 2 "Intelligent Layer" that composes Layer 1
//! primitives for continuous data pipelines. The handler
//! manages job lifecycle: submit, stop, cancel, status and list.
//!
//! ## Opcode Range
//!
//!   Commands:   0xC0–0xC8
//!   Responses:  0xC9–0xD1
//!
//! ## Wire Format
//!
//! Each command uses the standard Request format (namespace, key, value):
//!
//! | Command              | key        | value                          |
//! |----------------------|------------|--------------------------------|
//! | processing_submit    | (unused)   | YAML job definition            |
//! | processing_stop      | job_id     | (empty)                        |
//! | processing_cancel    | job_id     | (empty)                        |
//! | processing_status    | job_id     | (empty)                        |
//! | processing_list      | (unused)   | [limit:u32][cursor...]?        |

const std = @import("std");
const client_names = @import("../protocol/names.zig");
const NamespaceId = @import("../namespace/table.zig").Id;
const Allocator = std.mem.Allocator;
const log = @import("stdx").log;
const proto = @import("../protocol/proto.zig");
const dispatcher_mod = @import("../node/dispatcher.zig");
const parser = @import("parser.zig");
const record_fields = @import("record_fields.zig");
const json_out = @import("operators/json_out.zig");
const definition = @import("definition.zig");
const SourceKind = definition.SourceKind;
const SinkKind = definition.SinkKind;
const ts_mod = @import("../projection/ts.zig");
const StoredPoint = ts_mod.StoredPoint;

const shard_mod = @import("../node/shard.zig");
const MetricsRegistry = @import("../metrics/registry.zig").MetricsRegistry;
const connection_mod = @import("../node/connection.zig");
const router = @import("../node/router.zig");
const run_id_mod = @import("../node/run_id.zig");
const table_run = @import("../node/table_run.zig");
const stream_handler_mod = @import("../stream/handler.zig");
const kv_handler_mod = @import("../kv/handler.zig");
const ns_keys = @import("../namespace/handler.zig");
const ts_handler_mod = @import("../ts/handler.zig");
const ts_machine = @import("../ts/machine.zig");
const queue_handler_mod = @import("../queue/handler.zig");
const StreamID = @import("../projection/stream.zig").StreamID;
const Shard = shard_mod.Shard;
const raft_node_mod = @import("../raft/node.zig");
const Connection = connection_mod.Connection;

const entry_mod = @import("../storage/ual/entry.zig");
const persistence_mod = @import("../storage/persistence.zig");
const queue_machine = @import("../queue/machine.zig");
const Result = persistence_mod.Result;
const EntryType = entry_mod.EntryType;
const Flags = entry_mod.Flags;

const native_registry = @import("operators/native_registry.zig");
const kv_lookup_mod = @import("operators/kv_lookup.zig");
const sink_payload = @import("sink_payload.zig");
const sinks_machine = @import("sinks_machine.zig");
const pe = @import("../protocol/processing_entries.zig");
const ce = @import("../protocol/channel_entries.zig");
const schema = @import("../protocol/schema.zig");
const limits = @import("../protocol/limits.zig");
const view_mod = @import("../contract/view.zig");
const channels_mod = @import("../contract/channels.zig");
const channel_driver = @import("../contract/channel_driver.zig");
const source_page = @import("source_page.zig");
const TsPoint = source_page.TsPoint;
const ReadAt = ts_mod.TSProjection.ReadAt;
const operator_mod = @import("operator.zig");
const Operator = operator_mod.Operator;
const record_memory = @import("record_memory.zig");
const group_memory = @import("group_memory.zig");
const JsonAggregateOperator = @import("operators/json_aggregate.zig").JsonAggregateOperator;
const RecordMemory = record_memory.RecordMemory;
const turns_mod = @import("../budget/turns.zig");
const collector_mod = @import("collector.zig");
const OutputCollector = collector_mod.OutputCollector;
const context_mod = @import("context.zig");
const OperatorContext = context_mod.OperatorContext;
const OperatorMetrics = context_mod.OperatorMetrics;
const record_mod = @import("record.zig");
const ProcessingRecord = record_mod.ProcessingRecord;

const Dispatcher = dispatcher_mod.Dispatcher;
const Request = proto.Request;
const OpCode = proto.OpCode;

// ═══════════════════════════════════════════════════════════════════════════════
// ProcessingHandler
// ═══════════════════════════════════════════════════════════════════════════════

const contract_store = @import("../contract/store.zig");

pub const ProcessingHandler = struct {
    /// Long before any `nowMs`: a poll or warning that never happened is due.
    /// A monotonic clock starts near 0, so 0 would be "just now" at boot.
    pub const NEVER_MS: i64 = std.math.minInt(i64) / 2;

    pub fn nowMs(self: *const ProcessingHandler) i64 {
        return @intCast(self.mono_ms());
    }

    allocator: Allocator,
    /// The clock a TS source's idle window, a pipeline's polls, waits and
    /// reads, and the warning intervals run on: monotonic, so a wall-clock
    /// step can't stop a pipeline polling. A test seam.
    mono_ms: *const fn () u64 = @import("stdx").time.monotonicMs,

    /// What this node keeps of each job it runs, beside its record in
    /// `processing.job`: only while it leads, rebuilt from the family when
    /// the family changes (`reconcileAt`), and dropped at `stopLeading`.
    runs: std.StringHashMap(JobRun),
    /// This shard's store, wired by the shard: the jobs and cursors it reads.
    store: ?*contract_store.Store = null,
    /// `processing.job`'s commit count and the term when `runs` last matched
    /// it; maxInt for never.
    runs_commits: u64 = std.math.maxInt(u64),
    runs_term: u64 = 0,
    /// Whether a job here runs, as of `processing.job`'s commit count
    /// `running_commits` (`hasRunningJob`).
    running: bool = false,
    running_commits: u64 = std.math.maxInt(u64),
    /// A run is held for want of memory, as of `short_at_ms`: looked at
    /// again `SHORT_RETRY_MS` after.
    short_runs: bool = false,
    short_at_ms: u64 = 0,
    sink_drops: u64 = 0,
    /// See `sinkRead`.
    sink_read: ?*SinkRead = null,
    /// Batches stopped short of memory, across jobs.
    memory_stalls: u64 = 0,
    /// What a record's memory comes from, when set. For tests only, which
    /// give it an allocator that fails; null, the shard's, in every server.
    chain_backing: ?Allocator = null,
    /// What this shard's aggregates may keep, and do.
    groups: group_memory.GroupMemory = .{},
    /// The leader term `forgetGroups` last ran in.
    groups_term: u64 = 0,
    /// What one source record may use. A field so a test can lower it.
    record_limits: record_memory.Limits = .{},
    /// The work one tick's pipelines may do together before the rest wait for
    /// the next, in the bytes a record's work is counted in. A field so a
    /// test can lower it.
    tick_limit: u64 = TICK_WORK,
    tick_work: u64 = 0,
    /// Whose turn is next among the pipelines here.
    turns: Turns = .{},
    /// The namespaces whose last turn to run went to a page kept (`runLine`).
    ran_kept: std.AutoHashMapUnmanaged(NamespaceId, void) = .empty,
    /// The pipelines that could use a turn this tick, and the buffer they
    /// are put in order in: kept, so a tick allocates nothing.
    due: std.ArrayListUnmanaged(Due) = .empty,
    order: std.ArrayListUnmanaged(turns_mod.Item) = .empty,
    /// Pages of other shards' sources asked for or kept at once, by the
    /// node's memory (`memory_budget.pagePlaces`). Wired by the shard.
    page_places: u8 = 2,
    /// Shards that let a read time out, and haven't answered one in time
    /// since.
    late_shards: std.StaticBitSet(@import("../config/server.zig").MAX_SHARDS) = .empty,
    chain_errors: u64 = 0,
    chain_warn_ms: i64 = NEVER_MS,
    /// The job whose pipeline is ticking, so a drop or chain error names it.
    ticking_job: []const u8 = "",

    /// Each running job's pipelines on this leader: under its job's id for
    /// its first source, `id\0n` for each other.
    pipelines: std.StringHashMap(PipelineState),

    peer_shard_count: u16 = 1,
    /// The shard's layout, which sinks route by. Set with the shard; a
    /// handler that routes to a peer has one.
    layout: ?*const @import("../node/layout.zig").Layout = null,
    /// The node's namespace table, wired by the shard: a sink routes by its
    /// namespace's id, as the dispatcher does.
    ns_table: ?*const @import("../namespace/table.zig").Table = null,

    /// This shard's KV, wired by the shard: all a kv_lookup reads.
    local_kv: ?*kv_handler_mod.KVHandler = null,
    /// The shard this handler runs on.
    own_shard: u16 = 0,

    /// The sink batch a page is building, and the buffers it and its
    /// entry are built in, allocated at the first batch.
    batch: Batch = .{ .w = .{ .buf = &.{} }, .r = .{ .buf = &.{} } },
    batch_buf: []u8 = &.{},
    rec_buf: []u8 = &.{},
    entry_buf: []u8 = &.{},
    msg_buf: []u8 = &.{},
    /// A stream write's stored form, which `msg_buf`'s entry is built from.
    stored_buf: []u8 = &.{},
    /// Records skipped whole: their writes don't fit one entry, or their
    /// operators needed more than one record may use.
    too_large: u64 = 0,
    /// Pipelines here waiting for a sink's namespace, as last counted.
    waiting_ns: usize = 0,
    /// A wait or a skipped record has been reported since this node last
    /// stopped leading: `stopLeading` has something to forget.
    reported: bool = false,

    /// Jobs this node, leading, holds as failed, for /status, as of its last
    /// `reconcileAt`: those stored as failed, and running ones whose
    /// definition doesn't build here. 0 on a node that doesn't lead.
    failed_jobs: u64 = 0,
    /// Running jobs this leader holds without pipelines, for /status.
    held_jobs: u64 = 0,

    /// Sink configuration for a single sink in the pipeline.
    pub const SinkConfig = struct {
        kind: SinkKind,
        // Owned when not empty; freed by `freePipelineState`.
        target: []const u8 = "", // stream/queue sink: target name
        namespace: []const u8 = "", // sink namespace
        measurement: []const u8 = "", // TS sink: measurement name
        value_field: []const u8 = "", // TS sink: value field name
        ts_tag_keys: []const u8 = "", // serialized flat pairs: tag_key\0json_key\0…
        ts_field_keys: []const u8 = "", // serialized flat pairs: field_name\0json_key\0…
        required_tags: u32 = 0, // tag bitmask — 0 = firehose (receives all records)

        // KV sink options
        kv_key_prefix: []const u8 = "", // prepended to record key
        kv_separator: []const u8 = "", // between prefix and key
        kv_ttl_ms: ?u64 = null, // optional TTL in ms

        // Queue sink options
        queue_priority: u8 = 0, // message priority
    };

    /// Per-job pipeline state: source/sink config + read cursor + operator chain.
    pub const PipelineState = struct {
        // Source configuration
        source_kind: SourceKind,
        src_measurement: []const u8, // owned (TS source: measurement name)
        src_field: []const u8, // owned (TS source: field name, default "value")
        src_tag_hash: u64, // TS source: tag hash for filtering (0 = no filter)
        src_stream: []const u8, // owned (stream source: stream name)
        src_namespace: []const u8, // owned (source namespace, default "default")
        src_poll_ms: u32, // poll interval in milliseconds
        batch_size: u32 = 100, // max records read from the source per tick

        // Multi-sink configuration (tag-based routing)
        sinks: []SinkConfig = &.{},

        // Read cursors — track what's been processed
        /// TS source: the last point read, by (time, position).
        ts_cursor: ReadAt,
        /// TS source: how far behind its field's newest point it reads
        /// (`holdBackNs`), and the field's write count as it last saw it
        /// (null: the field has no series), and when, by this leader's
        /// monotonic clock. Seen again after a restart or a leader change,
        /// so the window starts over and nothing is skipped.
        lateness_ms: u32 = 0,
        seen_writes: ?u64 = null,
        seen_known: bool = false,
        seen_at_ms: u64 = 0,
        /// TS source: its field's late points past the edge its window
        /// reports against (`lateEdge`), as last read.
        late_points: u64 = 0,
        stream_cursor_ts: u64, // Stream source: last StreamID timestamp_ms read
        /// Stream source: the creation stamp of the stream its read cursor
        /// is in (`sinks_machine.At.made`).
        stream_made: u64 = 0,
        stream_cursor_seq: u64, // Stream source: last StreamID sequence read
        last_poll_ms: i64, // last time this pipeline was ticked

        // Operator chain — instantiated from job definition
        operators: []Operator = &.{},
        operator_backings: []native_registry.CreateResult = &.{},

        // ── Live runtime metrics (ephemeral; reset on submit/restart) ──
        // Surfaced per-job on the dashboard Metrics tab (issue #27). All cheap
        // counters updated on the hot tick path; no persistence.
        /// Records read from the source since this pipeline started here.
        records_in: u64 = 0,
        /// Records emitted from the operator chain into the sink stage.
        records_out: u64 = 0,
        /// When this node started the pipeline, in Unix milliseconds.
        started_ms: i64 = 0,
        /// Records read on the last productive tick (vs batch_size → saturation).
        last_read_count: u32 = 0,
        /// Highest event-time watermark observed (0 = none / processing-time source).
        watermark_ms: i64 = 0,
        /// When it began waiting; NEVER_MS while it reads.
        held_since_ms: i64 = NEVER_MS,
        /// When its wait was last logged (`noteWait`): each pipeline's own,
        /// so one job's warnings never crowd out another's.
        held_warn_ms: i64 = NEVER_MS,
        /// When it first found its source stream older than the one it
        /// read; NEVER_MS once a poll finds it otherwise. Each poll asks
        /// the stream again, and its wait is cleared in between, so the
        /// hold's start is kept here.
        older_since_ms: i64 = NEVER_MS,
        /// Why it last couldn't read (`waitOf`).
        wait: Wait = .none,
        /// Its cursor as its last applied batch left it: the `from` of its
        /// next batch.
        from: sinks_machine.At = .{},
        /// Its read cursor is past `from` in term `ahead_term`, for records
        /// its operators have run on that no batch has logged yet: an idle
        /// page, or a record cut from a full batch, whose writes wait in
        /// `carry` for the next. A new term reads them again, its operators
        /// built anew (`ops_term`).
        ahead: bool = false,
        ahead_term: u64 = 0,
        /// The records read past `from` in batches not logged (a batch with
        /// no writes waits up to `IDLE_BATCH_MS`): the next logged batch
        /// covers them, and counts them.
        unlogged_records: u32 = 0,
        carry: std.ArrayListUnmanaged(u8) = .empty,
        carry_n: u32 = 0,
        carry_bytes: usize = 0,
        /// The batch it proposed and hasn't seen apply, by index and term
        /// (index 0: none), and when it last proposed one.
        batch_index: u64 = 0,
        batch_term: u64 = 0,
        last_batch_ms: u64 = 0,
        /// Records this poll may still read, and whether the last page
        /// filled its batch with more to read: then the next page is read
        /// once that batch applies. `page_limit` is the last page's size.
        poll_left: u32 = 0,
        more: bool = false,
        page_limit: usize = 0,
        /// When a poll last found it waiting, and counted it.
        wait_counted_ms: i64 = NEVER_MS,
        /// The leader term its operators' state is from (0: none yet).
        ops_term: u64 = 0,
        /// A read of a source another shard owns, in flight: its number
        /// (0 for none), the term it was asked in, and when (before the
        /// first, when the pipeline was made).
        read_seq: u64 = 0,
        read_term: u64 = 0,
        read_sent_ms: i64 = 0,
        /// That read, or the page it brought, is a probe of a late shard.
        read_probe: bool = false,
        /// The page that read brought, until the pipeline's turn. Owned.
        kept: []u8 = &.{},
        /// When its source's shard first let a read time out; NEVER_MS once
        /// it answers one.
        silent_since_ms: i64 = NEVER_MS,
        /// Its job's namespace, which its turns are its share of, and its
        /// numbers in line (`turns`): to run, and to ask for a page.
        ns: NamespaceId = .invalid,
        run_num: u64 = 0,
        page_num: u64 = 0,
        /// When a batch last stopped short of memory (`nowMs`). For
        /// `stall_wait_ms` after, the pipeline waits: its retry is the shard's
        /// own wake, not its poll interval's.
        stalled_ms: i64 = NEVER_MS,
        /// How long it waits: longer each time the same record stops it, 0
        /// once a record passes.
        stall_wait_ms: i64 = 0,
        /// When the record it is stopped at first stopped it; NEVER_MS while
        /// none does. Apart from `wait`, which each tick writes over.
        stall_since_ms: i64 = NEVER_MS,
        next_read_seq: u64 = 0,
        /// Per-tick processing time (ns) over productive ticks: last/max/sum/count.
        tick_ns_last: u64 = 0,
        tick_ns_max: u64 = 0,
        tick_ns_sum: u64 = 0,
        tick_count: u64 = 0,

        /// Whether it has one of the shard's places for pages.
        pub fn hasPlace(self: *const PipelineState) bool {
            return self.read_seq != 0 or self.kept.len > 0;
        }

        fn readExpired(self: *const PipelineState, now_ms: i64) bool {
            return self.read_seq != 0 and now_ms - self.read_sent_ms >= if (self.read_probe) PROBE_DEADLINE_MS else READ_DEADLINE_MS;
        }

        /// The record that stopped it, if one did, stops it no more.
        fn passStall(self: *PipelineState) void {
            self.stall_wait_ms = 0;
            self.stall_since_ms = NEVER_MS;
        }

        /// The field's write count as read now (null: it has no series).
        /// Any write, late or not, restarts the idle clock.
        pub fn noteWrites(self: *PipelineState, writes: ?u64, now_ms: u64) void {
            if (self.seen_known and std.meta.eql(self.seen_writes, writes)) return;
            self.seen_writes = writes;
            self.seen_known = true;
            self.seen_at_ms = now_ms;
        }

        /// Whether any of its sinks writes time series.
        pub fn hasTsSink(self: *const PipelineState) bool {
            for (self.sinks) |snk| if (snk.kind == .ts) return true;
            return false;
        }

        /// How far behind its field's newest point the next read stops:
        /// `lateness_ms`, so a point that arrives up to that late is still
        /// ahead of the cursor; 0 once the field has had no write for that
        /// long, or has no series. The shard holding the field applies it
        /// to the newest time it holds (`throughFor`).
        /// The field's write count once it has had no write for the
        /// window, 0 while it hasn't: a read of another shard's field sends
        /// it, and that shard releases the window only if its own count is
        /// still the same.
        pub fn idleAt(self: *const PipelineState, now_ms: u64) u64 {
            if (self.lateness_ms == 0 or !self.seen_known) return 0;
            const writes = self.seen_writes orelse return 0;
            return if (now_ms -| self.seen_at_ms >= self.lateness_ms) writes else 0;
        }

        /// The index of the late-point edge a TS source reports against:
        /// the smallest at or above its window. None for a stream source, or
        /// a window past every edge.
        pub fn lateEdge(self: *const PipelineState) ?usize {
            if (self.source_kind != .ts) return null;
            return ts_machine.lateEdgeFor(@as(u64, self.lateness_ms) * std.time.ns_per_ms);
        }

        pub fn holdBackNs(self: *const PipelineState, now_ms: u64) u64 {
            const w: u64 = @as(u64, self.lateness_ms) * std.time.ns_per_ms;
            if (w == 0 or !self.seen_known) return w;
            if (self.seen_writes == null) return 0;
            if (now_ms -| self.seen_at_ms >= self.lateness_ms) return 0;
            return w;
        }
    };

    pub const JobStatus = sinks_machine.JobStatus;

    /// A job as a request sees it: its record in `processing.job`, borrowed
    /// from the store until the next commit, with what this node keeps of
    /// it while it leads (`JobRun`).
    pub const JobRecord = struct {
        job_id_owned: []const u8,
        name_owned: []const u8,
        /// The namespace its submit was stamped with: the one every request
        /// about the job must name.
        ns_id: NamespaceId,
        status: JobStatus,
        batch_size: u32,
        yaml_owned: []const u8,
        /// The namespace its submit was parsed in, as the entry stores it:
        /// what its definition is parsed in again.
        home_owned: []const u8,
        created_at_ms: i64,
        /// The records its pipelines' batches covered (`processing.cursor`).
        records_processed: u64,
        /// Why it failed: at its submit, or, while this node leads, why its
        /// definition won't build here. Empty unless it failed.
        failure_owned: []const u8 = "",
        /// This node, leading, runs no pipelines for this running job, for
        /// a cause of its own (its shard count, or memory), and why.
        held: bool = false,
        held_owned: []const u8 = "",
        /// Records this leader skipped for good, and the last one's place
        /// and reason, for its status (`JobRun`).
        drops: u64 = 0,
        last_drop: []const u8 = "",
        /// Single sink writes dropped, and the last one's sink and reason.
        write_drops: u64 = 0,
        last_write_drop: []const u8 = "",
        /// Batches this leader stopped short of memory before a record.
        memory_stalls: u64 = 0,
    };

    /// How long a run held for want of memory waits to be built again.
    const SHORT_RETRY_MS: u64 = 1_000;

    /// What this node keeps of a job while it leads: never replicated, and
    /// forgotten when it stops leading, so its next leader starts them again.
    pub const JobRun = struct {
        ns_id: NamespaceId,
        /// Its definition doesn't build here, and why: the job reads as
        /// failed while this node leads. Owned, or "".
        failure_owned: []const u8 = "",
        /// See `JobRecord.held`. Owned, or "".
        held: bool = false,
        held_owned: []const u8 = "",
        drops: u64 = 0,
        last_drop: [160]u8 = undefined,
        last_drop_len: usize = 0,
        /// Single sink writes this leader dropped, the last one's sink and
        /// reason, and when one was last logged.
        write_drops: u64 = 0,
        last_write_drop: [160]u8 = undefined,
        last_write_drop_len: usize = 0,
        drop_warn_ms: i64 = NEVER_MS,
        /// Batches stopped short of memory before a record, retried at the
        /// next tick, and when one was last logged.
        memory_stalls: u64 = 0,
        memory_warn_ms: i64 = NEVER_MS,
        /// Held for want of memory: built again at a later look
        /// (`reconcileAt`), not only when the jobs change.
        short: bool = false,
    };

    /// The most of a failure reason a job keeps.
    pub const MAX_FAILURE_REASON = sinks_machine.MAX_FAILURE_REASON;

    pub fn init(allocator: Allocator) ProcessingHandler {
        return .{
            .allocator = allocator,
            .runs = std.StringHashMap(JobRun).init(allocator),
            .pipelines = std.StringHashMap(PipelineState).init(allocator),
        };
    }

    pub fn deinit(self: *ProcessingHandler) void {
        if (self.sink_read) |r| self.allocator.destroy(r);
        self.dropRuns();
        self.runs.deinit();
        self.pipelines.deinit();
        self.groups.deinit(self.allocator);
        self.turns.deinit(self.allocator);
        self.ran_kept.deinit(self.allocator);
        self.due.deinit(self.allocator);
        self.order.deinit(self.allocator);
        for ([_][]u8{ self.batch_buf, self.rec_buf, self.entry_buf, self.msg_buf, self.stored_buf }) |b| if (b.len > 0) self.allocator.free(b);
    }

    /// Shard that owns `key` in `namespace`, by the router the dispatchers use
    /// for stream/kv/queue/ts commands. Sinks resolve through this so a write
    /// lands on the shard a subsequent read will query.
    fn peerShardId(self: *const ProcessingHandler, namespace: []const u8, key: []const u8) u16 {
        return self.layout.?.groupOfSlot(router.slot(router.routeNsKey(self.namespaceIdOf(namespace), key)));
    }

    /// The id of namespace `namespace` (empty is "default") as the node's
    /// table has it; `.invalid` for one it doesn't.
    fn namespaceIdOf(self: *const ProcessingHandler, namespace: []const u8) router.NamespaceId {
        const name = if (namespace.len == 0) "default" else namespace;
        if (std.mem.eql(u8, name, "default")) return .default;
        const t = self.ns_table orelse return .invalid;
        return t.lookup(name) orelse .invalid;
    }

    fn freeRun(self: *ProcessingHandler, key: []const u8, run: *JobRun) void {
        if (run.failure_owned.len > 0) self.allocator.free(run.failure_owned);
        self.freeHeldReason(run);
        self.allocator.free(key);
    }

    fn dropRuns(self: *ProcessingHandler) void {
        var it = self.runs.iterator();
        while (it.next()) |e| self.freeRun(e.key_ptr.*, e.value_ptr);
        self.runs.clearRetainingCapacity();
        var pit = self.pipelines.iterator();
        while (pit.next()) |e| {
            self.freePipelineState(e.value_ptr);
            self.allocator.free(e.key_ptr.*);
        }
        self.pipelines.clearRetainingCapacity();
        self.turns.clear();
        self.ran_kept.clearRetainingCapacity();
        self.late_shards = .empty;
        self.failed_jobs = 0;
        self.held_jobs = 0;
        self.runs_commits = std.math.maxInt(u64);
        // A snapshot's load clears the store, its commit counts with it: a
        // count remembered from before could match one after.
        self.running_commits = std.math.maxInt(u64);
    }

    /// Note that this node holds running job `id` without pipelines, for
    /// `reason`; said once, when the hold starts. A leader change runs it on
    /// a node that can.
    fn holdJob(self: *ProcessingHandler, id: []const u8, run: *JobRun, reason: []const u8) void {
        if (!run.held) {
            run.held = true;
            log.warn("processing job {s} held on this node: {f}", .{ id, client_names.escaped(reason) });
        }
        self.freeHeldReason(run);
        run.held_owned = self.allocator.dupe(u8, reason[0..@min(reason.len, MAX_FAILURE_REASON)]) catch HELD_NO_MEMORY;
    }

    /// Why a job is held when copying its reason ran out of memory.
    const HELD_NO_MEMORY = "out of memory";

    fn freeHeldReason(self: *ProcessingHandler, run: *JobRun) void {
        if (run.held_owned.len > 0 and run.held_owned.ptr != HELD_NO_MEMORY.ptr) self.allocator.free(run.held_owned);
        run.held_owned = "";
    }

    /// Job `id`'s definition doesn't build on this node, for `reason`.
    fn failRun(self: *ProcessingHandler, id: []const u8, run: *JobRun, reason: []const u8) void {
        log.err("processing job {s} not started: {f}", .{ id, client_names.escaped(reason) });
        if (run.failure_owned.len > 0) self.allocator.free(run.failure_owned);
        run.failure_owned = self.allocator.dupe(u8, reason[0..@min(reason.len, MAX_FAILURE_REASON)]) catch "";
    }

    fn readView(self: *const ProcessingHandler) ?view_mod.ReadView {
        return .{ .store = self.store orelse return null };
    }

    /// Job `job_id` in namespace `ns`, if this shard holds it: its record,
    /// with what this node keeps of it while it leads. A job is seen,
    /// stopped and changed only from its own namespace, so from any other it
    /// is not found.
    pub fn viewOf(self: *const ProcessingHandler, ns: NamespaceId, job_id: []const u8) ?JobRecord {
        const read = self.readView() orelse return null;
        const j = sinks_machine.jobOf(read, ns, job_id) orelse return null;
        var v: JobRecord = .{
            .job_id_owned = job_id,
            .name_owned = j.name,
            .ns_id = ns,
            .status = sinks_machine.statusOf(j),
            .batch_size = j.batch_size,
            .yaml_owned = j.yaml,
            .home_owned = j.home,
            .created_at_ms = @intCast(@min(j.created_at_ms, std.math.maxInt(i64))),
            .records_processed = jobRecords(read, ns, job_id),
            .failure_owned = j.failure,
        };
        if (self.runs.getPtr(job_id)) |run| if (run.ns_id == ns) {
            if (v.status == .running and run.failure_owned.len > 0) {
                v.status = .failed;
                v.failure_owned = run.failure_owned;
            }
            v.held = run.held;
            v.held_owned = run.held_owned;
            v.drops = run.drops;
            v.last_drop = run.last_drop[0..run.last_drop_len];
            v.write_drops = run.write_drops;
            v.last_write_drop = run.last_write_drop[0..run.last_write_drop_len];
            v.memory_stalls = run.memory_stalls;
        };
        return v;
    }

    /// The job of this node's first run, for tests that run one.
    pub fn firstJob(self: *const ProcessingHandler) ?JobRecord {
        var it = self.runs.iterator();
        const e = it.next() orelse return null;
        return self.viewOf(e.value_ptr.ns_id, e.key_ptr.*);
    }

    /// The records job `job_id`'s pipelines' batches covered: its first
    /// source's cursor and each other source's (`id\0n`).
    fn jobRecords(read: view_mod.ReadView, ns: NamespaceId, job_id: []const u8) u64 {
        var total = sinks_machine.recordsOf(read, ns, job_id);
        var pb: [4 + pe.MAX_PIPELINE_KEY + 1]u8 = undefined;
        const k = view_mod.idKey(&pb, ns, job_id) catch return total;
        if (k.len + 1 > pb.len) return total;
        pb[k.len] = 0;
        var it = read.range(sinks_machine.CursorFam, pb[0 .. k.len + 1]);
        while (it.next() catch null) |c| total +|= c.value.v.records;
        return total;
    }

    fn freePipelineState(self: *ProcessingHandler, pipe: *PipelineState) void {
        pipe.carry.deinit(self.allocator);
        if (pipe.kept.len > 0) self.allocator.free(pipe.kept);
        // Free operator chain
        for (pipe.operator_backings) |*backing| {
            backing.deinit(self.allocator);
        }
        if (pipe.operator_backings.len > 0) self.allocator.free(pipe.operator_backings);
        if (pipe.operators.len > 0) self.allocator.free(pipe.operators);
        freePipeStateFields(self.allocator, pipe);
    }

    /// The source and sink strings `makePipeState` copies.
    fn freePipeStateFields(allocator: Allocator, pipe: *const PipelineState) void {
        if (pipe.src_measurement.len > 0) allocator.free(pipe.src_measurement);
        if (pipe.src_field.len > 0) allocator.free(pipe.src_field);
        if (pipe.src_stream.len > 0) allocator.free(pipe.src_stream);
        if (pipe.src_namespace.len > 0) allocator.free(pipe.src_namespace);
        for (pipe.sinks) |snk| {
            if (snk.target.len > 0) allocator.free(snk.target);
            if (snk.namespace.len > 0) allocator.free(snk.namespace);
            if (snk.measurement.len > 0) allocator.free(snk.measurement);
            if (snk.value_field.len > 0) allocator.free(snk.value_field);
            if (snk.ts_tag_keys.len > 0) allocator.free(snk.ts_tag_keys);
            if (snk.ts_field_keys.len > 0) allocator.free(snk.ts_field_keys);
            if (snk.kv_key_prefix.len > 0) allocator.free(snk.kv_key_prefix);
            if (snk.kv_separator.len > 0) allocator.free(snk.kv_separator);
        }
        if (pipe.sinks.len > 0) allocator.free(pipe.sinks);
    }

    // ── Dispatcher Registration ─────────────────────────────────────────

    pub fn register(dispatcher: *Dispatcher) void {
        // A job lives on its home, its first source's shard, and its id
        // carries that shard's slot: every op naming a job routes by the id.
        // A submit is routed by the shard itself, which parses its
        // definition (`Shard.route`, `homeHash`).
        dispatcher.register(.processing_submit, dispatchProcessing);
        inline for (.{ .processing_stop, .processing_cancel, .processing_status }) |op|
            dispatcher.registerWithRoute(op, dispatchProcessing, run_id_mod.preRouteByRunId);
        dispatcher.registerWithRoute(.processing_remove, table_run.handler("processing.remove", ProcessingHandler, runRemove), run_id_mod.preRouteByRunId);
        dispatcher.registerWalk(.processing_list, dispatchProcessing, localScanJobs);
    }

    /// The hash job `def` routes by, submitted in namespace `job_ns`: its
    /// first source's, from the very route function a stream or TS op on
    /// that source routes by, so the job's home is the shard owning that
    /// source by construction. Null with no source, or while the first
    /// source's namespace has no id here.
    pub fn homeHash(self: *const ProcessingHandler, def: *const definition.JobDefinition, job_ns: NamespaceId) ?u64 {
        if (def.sources.items.len == 0) return null;
        const src = def.sources.items[0];
        const ns = if (src.namespace.len == 0 or std.mem.eql(u8, src.namespace, def.namespace)) job_ns else self.namespaceIdOf(src.namespace);
        if (ns == .invalid) return null;
        var req: Request = .{ .header = undefined, .namespace = src.namespace, .key = "", .value = "", .ns_id = ns };
        return switch (src.kind) {
            .stream => blk: {
                req.key = src.stream;
                break :blk stream_handler_mod.StreamHandler.preRouteByStream(req);
            },
            .ts => blk: {
                req.key = src.ts_measurement;
                break :blk ts_handler_mod.TSHandler.preRouteByMeasurement(req);
            },
        };
    }

    /// A submit's home hash, from its definition: null if it doesn't parse
    /// (it is refused where it lands) or names no home yet. A first source in
    /// a namespace that the client's key may not read counts as none, asked
    /// before the name is looked up: a submit sent on would tell that the
    /// namespace exists. The submit is then refused where it is.
    pub fn submitHash(self: *const ProcessingHandler, shard: *Shard, conn: *const Connection, req: Request) ?u64 {
        if (req.ns_id == .invalid or req.value.len == 0) return null;
        var arena = std.heap.ArenaAllocator.init(self.allocator);
        defer arena.deinit();
        const req_ns: ?[]const u8 = if (req.namespace.len > 0) req.namespace else null;
        const def = parser.parseJobDefinitionWithNamespace(arena.allocator(), req.value, req_ns, null) catch return null;
        if (def.sources.items.len > 0) {
            const ns = def.sources.items[0].namespace;
            if (ns.len > 0 and !std.mem.eql(u8, ns, def.namespace) and shard.readSays(conn, ns) != .yes) return null;
        }
        return self.homeHash(&def, req.ns_id);
    }

    /// ShardWalker LocalScanFn for processing_list: one shard's job ids.
    /// Ids, not names: jobs may share a name, and each is its own row.
    /// The list takes no filter: no client sends a key with it. It returns
    /// no cursor either, so the walker pages it by offset.
    fn localScanJobs(
        ctx: *anyopaque,
        ns: dispatcher_mod.WalkNamespace,
        _: []const u8,
        _: ?[]const u8,
        _: u32,
    ) dispatcher_mod.NameWalker.ScanResult {
        const handler: *ProcessingHandler = @ptrCast(@alignCast(ctx));
        const read = handler.readView() orelse return .{ .items = &.{}, .next_cursor = null };
        const prefix = ns.id.bytes();
        var n: usize = 0;
        var counting = read.range(sinks_machine.JobFam, &prefix);
        while (counting.next() catch null) |_| n += 1;
        const name_buf = dispatcher_mod.scanScratch(n);
        var count: usize = 0;
        var it = read.range(sinks_machine.JobFam, &prefix);
        while (it.next() catch null) |item| {
            if (count >= name_buf.len) break;
            name_buf[count] = item.key[prefix.len..];
            count += 1;
        }
        return .{ .items = name_buf[0..count], .next_cursor = null };
    }

    fn dispatchProcessing(shard_ptr: *anyopaque, conn_ptr: *anyopaque, req: Request) void {
        const shard: *Shard = @ptrCast(@alignCast(shard_ptr));
        const conn: *Connection = @ptrCast(@alignCast(conn_ptr));
        shard.processing_handler.handleCommand(shard, conn, req);
    }

    /// The submit applied: answered with its job's id. Counted where the
    /// client is answered.
    fn answerSubmit(shard: *Shard, conn: *Connection, request_id: u64, result: *const Result) void {
        if (shard.metrics_registry) |m| m.processing.recordSubmitted();
        var r = result.reader();
        const job_id = r.slice() orelse "";
        // Stored as failed: refused, but it ran, and holds its slot.
        if (sinks_machine.submitFailure(result)) |why| {
            var buf: [persistence_mod.Result.MESSAGE_MAX]u8 = undefined;
            const message = std.fmt.bufPrint(&buf, "processing job {s} failed: {s}; free its slot with `flo processing remove {s}`", .{ job_id, why, job_id }) catch buf[0..];
            return shard.sendRefusal(conn, request_id, .bad_request, .{ .reason = .unclassified, .ran = .yes, .message = message });
        }
        shard.sendOkResponse(conn, request_id, job_id);
    }

    fn answerStop(shard: *Shard, conn: *Connection, request_id: u64, _: *const Result) void {
        if (shard.metrics_registry) |m| m.processing.recordCompleted();
        shard.sendOkResponse(conn, request_id, "");
    }

    fn answerCancel(shard: *Shard, conn: *Connection, request_id: u64, _: *const Result) void {
        if (shard.metrics_registry) |m| m.processing.recordCancelled();
        shard.sendOkResponse(conn, request_id, "");
    }

    // ── Remove ───────────────────────────────────────────────────────────

    pub const Error = error{ NotFound, Running };

    pub fn refusal(err: Error) table_run.Refused {
        return switch (err) {
            error.NotFound => .{ .status = .not_found, .refusal = .{ .reason = .not_found, .ran = .no, .message = "not found: no such processing job" } },
            error.Running => .{ .status = .conflict, .refusal = .{ .reason = .job_running, .ran = .no, .message = "job is running: stop or cancel it, then remove it" } },
        };
    }

    const RemoveResponse = table_run.op("processing.remove").response;

    /// Remove a job that no longer runs: every replica drops it, its slot
    /// and its memory, when the entry applies.
    fn runRemove(shard: *Shard, _: *Connection, req: Request) Error!table_run.Outcome(RemoveResponse) {
        const self = shard.processing_handler;
        const job = self.ownedJob(req.key, req.ns_id) orelse return error.NotFound;
        if (job.status == .running) return error.Running;
        const proposed = persistence_mod.proposeEntryIn(shard, .processing_remove, Flags.NONE, job.ns_id, req.key, "") catch |err|
            return .{ .refused = .{ .status = persistence_mod.failureStatus(err), .refusal = persistence_mod.failureRefusal(err, "remove not persisted") } };
        return .{ .park = .{ .proposed = proposed, .answer = answerRemove } };
    }

    fn answerRemove(shard: *Shard, conn: *Connection, request_id: u64, _: *const Result) void {
        table_run.answer(RemoveResponse, shard, conn, request_id, .{});
    }

    // ── Command Routing ─────────────────────────────────────────────────

    fn handleCommand(self: *ProcessingHandler, shard: *Shard, conn: *Connection, req: Request) void {
        const op: OpCode = @fromBackingInt(@intCast(req.header.op_code));
        switch (op) {
            .processing_submit => self.handleSubmit(shard, conn, req),
            .processing_stop => self.handleStop(shard, conn, req),
            .processing_cancel => self.handleCancel(shard, conn, req),
            .processing_status => self.handleStatus(shard, conn, req),
            .processing_list => self.handleList(shard, conn, req),
            else => {
                shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "unknown processing opcode");
            },
        }
    }

    // ── Submit ───────────────────────────────────────────────────────────

    fn handleSubmit(self: *ProcessingHandler, shard: *Shard, conn: *Connection, req: Request) void {
        const yaml = req.value;
        if (yaml.len == 0) {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "job definition is required");
            return;
        }
        // The applier refuses too, so submits in flight together can't
        // pass the limit; this spares the log an entry that changes nothing.
        if (self.jobCount() >= sinks_machine.max_jobs) return self.refuseAtJobLimit(shard, conn, req.header.request_id);

        // Parse the YAML/JSON definition, using the request namespace as fallback
        const req_ns: ?[]const u8 = if (req.namespace.len > 0) req.namespace else null;
        var diag: parser.Diagnostic = .{};
        var def = parser.parseJobDefinitionWithNamespace(self.allocator, yaml, req_ns, &diag) catch |err| {
            if (err == error.OutOfMemory) {
                shard.sendErrorResponse(conn, req.header.request_id, .internal_error, "out of memory");
            } else {
                shard.sendErrorResponse(conn, req.header.request_id, .bad_request, diag.message());
            }
            return;
        };
        defer def.deinit(self.allocator);
        if (def.namesReservedStream()) {
            shard.sendRefusal(conn, req.header.request_id, .unauthorized, .{ .reason = .reserved_key, .ran = .no, .message = @import("../stream/names.zig").RESERVED });
            return;
        }
        if (def.namespaceRefusal()) |why| {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, why);
            return;
        }
        if (@import("../protocol/names.zig").hasControl(def.name)) {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, comptime @import("../protocol/names.zig").controlRefusal("a job name"));
            return;
        }
        const home = if (req.namespace.len > 0) req.namespace else "default";
        var why_buf: [256]u8 = undefined;
        if (def.homeRefusal(home, &why_buf)) |why| {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, why);
            return;
        }
        if (def.shardRefusal(self.peer_shard_count)) |why| {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, why);
            return;
        }
        if (def.sinkWritesRefusal(&why_buf)) |why| {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, why);
            return;
        }
        if (def.limitsRefusal(&why_buf)) |why| {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, why);
            return;
        }
        if (self.operatorRefusal(&def)) |refused| switch (refused) {
            .invalid => |name| {
                var buf: [192]u8 = undefined;
                const msg = std.fmt.bufPrint(&buf, "operator '{s}' has a missing or invalid setting", .{name}) catch "an operator has a missing or invalid setting";
                shard.sendErrorResponse(conn, req.header.request_id, .bad_request, msg);
                return;
            },
            .out_of_memory => {
                shard.sendErrorResponse(conn, req.header.request_id, .internal_error, "out of memory");
                return;
            },
        };

        // Before anything that depends on whether a namespace exists.
        var reads = def.namespaces();
        while (reads.next()) |ns| if (shard.refusedReading(conn, req.header.request_id, ns)) return;

        // The definition has passed: propose the create of the job's own
        // namespace where this shard makes it (a lone shard's; shard 0 knows
        // the id it just proposed before its table does), so the submit has
        // its namespace's id. A node of several shards waited for it at the
        // edge.
        switch (shard.namespace_handler.prepareWrite(shard, req.namespace, conn.askedBy())) {
            .go => {},
            .refused => |r| return shard.sendRefusal(conn, req.header.request_id, r.status, r.notRun()),
            // The shard asked shard 0 for it before it ran the submit.
            .ensure => return shard.sendRefusal(conn, req.header.request_id, .unavailable, proto.notRun("job not submitted: this node doesn't show its namespace yet; try again")),
        }
        const ns_for_home = if (req.ns_id != .invalid) req.ns_id else shard.namespaceId(req.namespace);
        // The job's id carries its home's slot, so every later op on it
        // routes there, and the term, so no leader repeats another's. The
        // home is fixed at submit: a source stream's slot is a function of
        // its namespace's id and its name, so a stream made again under that
        // name in the same namespace is on the same shard. A first source in
        // another namespace that doesn't exist yet has no home: that
        // namespace isn't the job's to create.
        const home_hash = self.homeHash(&def, ns_for_home) orelse {
            const src_ns = if (def.sources.items.len > 0) def.sources.items[0].namespace else "";
            const own = src_ns.len == 0 or std.mem.eql(u8, src_ns, def.namespace);
            var mb: [256]u8 = undefined;
            const msg = if (own) "job not submitted: its first source names no stream or measurement" else std.fmt.bufPrint(&mb, "job not submitted: its first source's namespace '{s}' doesn't exist; create namespace {s} first, then submit", .{ src_ns, src_ns }) catch "job not submitted: its first source's namespace doesn't exist; create it first, then submit";
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, msg);
            return;
        };
        if (shard.shardCount() > 1 and shard.router.hashToShard(home_hash) != shard.id) {
            // Routed here without its home (`Shard.route` sends a submit to
            // its home): refused, never run on the wrong shard.
            shard.sendErrorResponse(conn, req.header.request_id, .unavailable, "job not submitted: it reached a shard other than its source's; try again");
            return;
        }
        var id_buf: [run_id_mod.MAX_ID_LEN]u8 = undefined;
        const job_id = shard.run_id_gen.next(.job, router.slot(home_hash), shard.raft_node.current_term, &id_buf);

        // Persist through Raft: the applier stores the job, and its
        // leader builds its pipelines from what it stored.
        const ns_id = ns_for_home;
        const proposed = self.proposeSubmit(shard, ns_id, job_id, .running, def.batch_size, home, yaml) catch |err| {
            shard.sendRefusal(conn, req.header.request_id, persistence_mod.failureStatus(err), persistence_mod.failureRefusal(err, "job not persisted"));
            return;
        };
        shard.park(conn, req, proposed, answerSubmit);
    }

    fn refuseAtJobLimit(_: *const ProcessingHandler, shard: *Shard, conn: *Connection, request_id: u64) void {
        var buf: [192]u8 = undefined;
        const msg = std.fmt.bufPrint(&buf, "job not submitted: this shard holds at most {d} processing jobs; remove a stopped, cancelled or failed one with `flo processing remove <job_id>`", .{sinks_machine.max_jobs}) catch "job not submitted: this shard holds as many processing jobs as it may";
        shard.sendRefusal(conn, request_id, .overloaded, .{ .reason = .unclassified, .ran = .no, .message = msg });
    }

    // ── Stop ─────────────────────────────────────────────────────────────

    /// Whether this shard holds a running job: applied state, so a leader
    /// that can't run pipelines (its shard halted) still knows its duty has
    /// work it holds back. Looked at again only when the family changed.
    pub fn hasRunningJob(self: *ProcessingHandler) bool {
        const st = self.store orelse return false;
        const commits = st.family(sinks_machine.JobFam.ID).commits;
        if (commits == self.running_commits) return self.running;
        self.running_commits = commits;
        self.running = false;
        var it = (view_mod.ReadView{ .store = st }).range(sinks_machine.JobFam, "");
        while (it.next() catch null) |item| if (sinks_machine.statusOf(item.value.v) == .running) {
            self.running = true;
            break;
        };
        return self.running;
    }

    /// The jobs this shard holds, in every namespace.
    pub fn jobCount(self: *const ProcessingHandler) usize {
        const st = self.store orelse return 0;
        return st.family(sinks_machine.JobFam.ID).count;
    }

    /// The job `job_id`, if it lives in namespace `ns`: a job is seen,
    /// stopped and changed only from its own namespace, so from any other it
    /// is not found.
    fn ownedJob(self: *ProcessingHandler, job_id: []const u8, ns: NamespaceId) ?JobRecord {
        return self.viewOf(ns, job_id);
    }

    fn handleStop(self: *ProcessingHandler, shard: *Shard, conn: *Connection, req: Request) void {
        const job_id = req.key;
        if (job_id.len == 0) {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "job_id is required");
            return;
        }

        if (self.ownedJob(job_id, req.ns_id)) |job| {
            const proposed = self.proposeStatusChange(shard, job.ns_id, job_id, .stopped) catch |err| {
                shard.sendRefusal(conn, req.header.request_id, persistence_mod.failureStatus(err), persistence_mod.failureRefusal(err, "stop not persisted"));
                return;
            };
            shard.park(conn, req, proposed, answerStop);
        } else {
            shard.sendErrorResponse(conn, req.header.request_id, .not_found, "");
        }
    }

    // ── Cancel ───────────────────────────────────────────────────────────

    fn handleCancel(self: *ProcessingHandler, shard: *Shard, conn: *Connection, req: Request) void {
        const job_id = req.key;
        if (job_id.len == 0) {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "job_id is required");
            return;
        }

        if (self.ownedJob(job_id, req.ns_id)) |job| {
            const proposed = self.proposeStatusChange(shard, job.ns_id, job_id, .cancelled) catch |err| {
                shard.sendRefusal(conn, req.header.request_id, persistence_mod.failureStatus(err), persistence_mod.failureRefusal(err, "cancel not persisted"));
                return;
            };
            shard.park(conn, req, proposed, answerCancel);
        } else {
            shard.sendErrorResponse(conn, req.header.request_id, .not_found, "");
        }
    }

    // ── Status ───────────────────────────────────────────────────────────

    fn handleStatus(self: *ProcessingHandler, shard: *Shard, conn: *Connection, req: Request) void {
        const job_id = req.key;
        if (job_id.len == 0) {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "job_id is required");
            return;
        }

        if (self.ownedJob(job_id, req.ns_id)) |job| {
            // Binary wire format:
            // [job_id_len:u16][job_id][name_len:u16][name][status:u8]
            // [batch_size:u32][records_processed:u64][created_at:i64]
            // [reason_len:u16][reason] — a failed job's reason, "held here:
            // <why>" for a running one this node holds, what a running
            // one's pipelines wait for and skipped (`liveNote`), or empty —
            // then this node's runtime of the job, `Runtime`, and
            // [yaml_len:u32][yaml], the submitted definition.
            // Sized to the job. The id is 32 bytes and the name came from a
            // submit entry under 64 KiB, so both lengths fit u16.
            var live_buf: [LIVE_NOTE_MAX]u8 = undefined;
            const note = noteOf(&job);
            const live: []const u8 = if (note == .none) self.liveNote(&job, &live_buf) orelse "" else "";
            const runtime = self.runtimeOf(job.job_id_owned, @import("stdx").time.milliTimestamp());
            const size = 2 + job.job_id_owned.len + 2 + job.name_owned.len + 1 + 4 + 8 + 8 + 2 + note.reasonLen() + live.len + Runtime.SIZE + 4 + job.yaml_owned.len;
            const buf = self.allocator.alloc(u8, size) catch {
                shard.sendErrorResponse(conn, req.header.request_id, .internal_error, "out of memory");
                return;
            };
            defer self.allocator.free(buf);
            var fbs: std.Io.Writer = .fixed(buf);
            const w = &fbs;
            w.writeInt(u16, @intCast(job.job_id_owned.len), .little) catch unreachable;
            w.writeAll(job.job_id_owned) catch unreachable;
            w.writeInt(u16, @intCast(job.name_owned.len), .little) catch unreachable;
            w.writeAll(job.name_owned) catch unreachable;
            w.writeByte(@backingInt(job.status)) catch unreachable;
            w.writeInt(u32, job.batch_size, .little) catch unreachable;
            w.writeInt(u64, job.records_processed, .little) catch unreachable;
            w.writeInt(i64, job.created_at_ms, .little) catch unreachable;
            w.writeInt(u16, @intCast(note.reasonLen() + live.len), .little) catch unreachable;
            note.writeReason(w);
            w.writeAll(live) catch unreachable;
            runtime.write(w) catch unreachable;
            w.writeInt(u32, @intCast(job.yaml_owned.len), .little) catch unreachable;
            w.writeAll(job.yaml_owned) catch unreachable;
            shard.sendOkResponse(conn, req.header.request_id, fbs.buffered());
        } else {
            shard.sendErrorResponse(conn, req.header.request_id, .not_found, "");
        }
    }

    /// A job's pipelines on this node, summed: what they read and wrote
    /// since this node started them, and how long their ticks took. None
    /// of it is replicated, so it starts again with the node or a new
    /// leader.
    pub const Runtime = struct {
        running: bool = false,
        records_in: u64 = 0,
        records_out: u64 = 0,
        watermark_ms: i64 = 0,
        tick_avg_us: u64 = 0,
        tick_max_us: u64 = 0,
        /// Since the earliest of them started.
        uptime_ms: u64 = 0,
        /// At least `late_points` of the source fields' points came more
        /// than `late_edge_ms` behind their field's newest: the largest edge
        /// the job's TS sources report against. `NO_LATE_EDGE` for none.
        late_edge_ms: u64 = NO_LATE_EDGE,
        late_points: u64 = 0,

        pub const NO_LATE_EDGE = std.math.maxInt(u64);

        /// `[running:u8][records_in:u64][records_out:u64][watermark_ms:i64]`
        /// `[tick_avg_us:u64][tick_max_us:u64][uptime_ms:u64]`
        /// `[late_edge_ms:u64][late_points:u64]`
        pub const SIZE = 1 + 8 * 8;

        fn write(self: Runtime, w: *std.Io.Writer) std.Io.Writer.Error!void {
            try w.writeByte(@intFromBool(self.running));
            try w.writeInt(u64, self.records_in, .little);
            try w.writeInt(u64, self.records_out, .little);
            try w.writeInt(i64, self.watermark_ms, .little);
            try w.writeInt(u64, self.tick_avg_us, .little);
            try w.writeInt(u64, self.tick_max_us, .little);
            try w.writeInt(u64, self.uptime_ms, .little);
            try w.writeInt(u64, self.late_edge_ms, .little);
            try w.writeInt(u64, self.late_points, .little);
        }
    };

    /// Job `job_id`'s pipelines on this node: the job's id, or `id\0n`
    /// for each of a multi-source job's sources.
    fn runtimeOf(self: *const ProcessingHandler, job_id: []const u8, now_ms: i64) Runtime {
        var r: Runtime = .{};
        var started: i64 = std.math.maxInt(i64);
        var tick_sum: u64 = 0;
        var ticks: u64 = 0;
        var late_edge: ?usize = null;
        var it = self.pipelines.iterator();
        while (it.next()) |e| {
            const key = e.key_ptr.*;
            const base = if (std.mem.indexOfScalar(u8, key, 0)) |nul| key[0..nul] else key;
            if (!std.mem.eql(u8, base, job_id)) continue;
            const p = e.value_ptr;
            r.running = true;
            r.records_in += p.records_in;
            r.records_out += p.records_out;
            r.watermark_ms = @max(r.watermark_ms, p.watermark_ms);
            r.tick_max_us = @max(r.tick_max_us, p.tick_ns_max / std.time.ns_per_us);
            tick_sum += p.tick_ns_sum;
            ticks += p.tick_count;
            started = @min(started, p.started_ms);
            if (p.lateEdge()) |edge| late_edge = @max(late_edge orelse edge, edge);
        }
        // Each field once: its count is the whole field's, however many of
        // the job's sources read it. A source on a smaller edge isn't
        // counted, as its count past the larger one isn't carried for it.
        if (late_edge) |edge| {
            r.late_edge_ms = ts_machine.LATE_EDGES_NS[edge] / std.time.ns_per_ms;
            var outer = self.pipelines.iterator();
            var at: usize = 0;
            while (outer.next()) |e| : (at += 1) {
                const p = e.value_ptr;
                if (!self.lateCounts(e.key_ptr.*, p, job_id, edge)) continue;
                var inner = self.pipelines.iterator();
                var seen = false;
                var i: usize = 0;
                while (inner.next()) |q| : (i += 1) {
                    if (i == at) break;
                    if (self.lateCounts(q.key_ptr.*, q.value_ptr, job_id, edge) and sameField(p, q.value_ptr)) {
                        seen = true;
                        break;
                    }
                }
                if (!seen) r.late_points += p.late_points;
            }
        }
        if (ticks > 0) r.tick_avg_us = tick_sum / ticks / std.time.ns_per_us;
        if (r.running) r.uptime_ms = @intCast(@max(0, now_ms - started));
        return r;
    }

    /// Whether pipeline `key` is one of job `job_id`'s, reporting late
    /// points against `edge`.
    fn lateCounts(_: *const ProcessingHandler, key: []const u8, p: *const PipelineState, job_id: []const u8, edge: usize) bool {
        const base = if (std.mem.indexOfScalar(u8, key, 0)) |nul| key[0..nul] else key;
        return std.mem.eql(u8, base, job_id) and p.lateEdge() == edge;
    }

    fn sameField(a: *const PipelineState, b: *const PipelineState) bool {
        return std.mem.eql(u8, a.src_namespace, b.src_namespace) and std.mem.eql(u8, a.src_measurement, b.src_measurement) and std.mem.eql(u8, a.src_field, b.src_field);
    }

    // ── List ─────────────────────────────────────────────────────────────

    fn handleList(self: *ProcessingHandler, shard: *Shard, conn: *Connection, req: Request) void {
        // [limit:u32][cursor...]?
        var limit: u32 = 100;
        if (req.value.len >= 4) limit = std.mem.readInt(u32, req.value[0..4], .little);
        if (limit == 0) limit = 100;

        var jobs: std.ArrayListUnmanaged(JobRecord) = .empty;
        defer jobs.deinit(self.allocator);
        if (self.readView()) |read| {
            const prefix = req.ns_id.bytes();
            var jit = read.range(sinks_machine.JobFam, &prefix);
            while (jit.next() catch null) |item| {
                if (jobs.items.len >= limit) break;
                const v = self.viewOf(req.ns_id, item.key[prefix.len..]) orelse continue;
                jobs.append(self.allocator, v) catch {
                    shard.sendErrorResponse(conn, req.header.request_id, .internal_error, "allocation failed");
                    return;
                };
            }
        }
        const buf = encodeJobList(self.allocator, jobs.items, null) catch {
            shard.sendErrorResponse(conn, req.header.request_id, .internal_error, "allocation failed");
            return;
        };
        defer self.allocator.free(buf);
        shard.sendOkResponse(conn, req.header.request_id, buf);
    }

    /// The list answer, for a single shard and a walk alike:
    /// [count:u32]([name_len:u16][name][job_id_len:u16][job_id]
    ///  [status_len:u16][status][created_at:i64])*[has_more:u8][cursor_len:u16][cursor]
    /// A failed job's status reads `FAILED: <reason>`. Ids are 32 bytes,
    /// names came from a submit entry under 64 KiB and reasons are bounded,
    /// so every length fits u16.
    fn encodeJobList(allocator: Allocator, jobs: []const JobRecord, next_cursor: ?[]const u8) ![]u8 {
        const cursor = next_cursor orelse "";
        var total: usize = 4 + 1 + 2 + cursor.len;
        for (jobs) |*j| total += entrySize(j);
        const buf = try allocator.alloc(u8, total);
        var w: std.Io.Writer = .fixed(buf);
        w.writeInt(u32, @intCast(jobs.len), .little) catch unreachable;
        for (jobs) |*j| writeEntry(j, &w) catch unreachable;
        w.writeByte(@intFromBool(next_cursor != null)) catch unreachable;
        w.writeInt(u16, @intCast(cursor.len), .little) catch unreachable;
        w.writeAll(cursor) catch unreachable;
        return buf;
    }

    pub fn entrySize(j: *const JobRecord) usize {
        return 2 + j.name_owned.len + 2 + j.job_id_owned.len + 2 + statusLen(j) + 8 + 4 + 8;
    }

    /// One job as the list answer lists it: `[name_len:u16][name][job_id_len:u16][job_id]`
    /// `[status_len:u16][status][created_at_ms:i64][batch_size:u32][records_processed:u64]`.
    pub fn writeEntry(j: *const JobRecord, w: *std.Io.Writer) std.Io.Writer.Error!void {
        try w.writeInt(u16, @intCast(j.name_owned.len), .little);
        try w.writeAll(j.name_owned);
        try w.writeInt(u16, @intCast(j.job_id_owned.len), .little);
        try w.writeAll(j.job_id_owned);
        try w.writeInt(u16, @intCast(statusLen(j)), .little);
        writeStatus(j, w);
        try w.writeInt(i64, j.created_at_ms, .little);
        try w.writeInt(u32, j.batch_size, .little);
        try w.writeInt(u64, j.records_processed, .little);
    }

    /// The job `job_id` in namespace `ns`, if this shard holds it.
    pub fn listedJob(self: *const ProcessingHandler, ns: NamespaceId, job_id: []const u8) ?JobRecord {
        return self.viewOf(ns, job_id);
    }

    /// What status and list say beside a job's status: a failed job's
    /// reason, or why this node holds a running one.
    fn noteOf(job: *const JobRecord) Note {
        if (job.status == .failed) return .{ .failed = job.failure_owned };
        if (job.status == .running and job.held) return .{ .held = job.held_owned };
        return .none;
    }

    const LIVE_NOTE_MAX = 768;

    /// What a running job's pipelines here are waiting for, and the last
    /// record skipped for good, if any: "waiting for namespace X",
    /// "waiting for room on shard N (target)"; "N records skipped, the
    /// last <where>: <why>". And what its aggregates keep in memory.
    pub fn liveNote(self: *const ProcessingHandler, job: *const JobRecord, buf: []u8) ?[]const u8 {
        if (job.status != .running) return null;
        var w: std.Io.Writer = .fixed(buf);
        var it = self.pipelines.iterator();
        while (it.next()) |e| {
            const key = e.key_ptr.*;
            const base = if (std.mem.indexOfScalar(u8, key, 0)) |nul| key[0..nul] else key;
            const pipe = e.value_ptr;
            if (!std.mem.eql(u8, base, job.job_id_owned)) continue;
            if (pipe.stall_since_ms != NEVER_MS) {
                w.print("waiting for memory, for {d} s", .{@divTrunc(self.nowMs() - pipe.stall_since_ms, 1000)}) catch {};
                break;
            }
            if (pipe.wait == .none and pipe.silent_since_ms != NEVER_MS) {
                w.print("no answer from the shard that holds its source, for {d} s", .{@divTrunc(self.nowMs() - pipe.silent_since_ms, 1000)}) catch {};
                break;
            }
            if (pipe.wait == .none) continue;
            var wb: [160]u8 = undefined;
            w.writeAll(waitText(pipe.wait, &wb)) catch {};
            break;
        }
        if (job.drops > 0) {
            if (w.end > 0) w.writeAll("; ") catch {};
            w.print("{d} record{s} skipped, the last {s}", .{ job.drops, if (job.drops == 1) "" else "s", job.last_drop }) catch {};
        }
        if (job.write_drops > 0) {
            if (w.end > 0) w.writeAll("; ") catch {};
            w.print("{d} record{s} dropped by a sink, the last by {s}", .{ job.write_drops, if (job.write_drops == 1) "" else "s", job.last_write_drop }) catch {};
        }
        if (job.memory_stalls > 0) {
            if (w.end > 0) w.writeAll("; ") catch {};
            w.print("{d} batch{s} stopped short of memory, each record tried again", .{ job.memory_stalls, if (job.memory_stalls == 1) "" else "es" }) catch {};
        }
        self.noteGroups(job, &w) catch {};
        return if (w.end == 0) null else w.buffered();
    }

    fn noteGroups(self: *const ProcessingHandler, job: *const JobRecord, w: *std.Io.Writer) std.Io.Writer.Error!void {
        var keys: usize = 0;
        var held: u64 = 0;
        var room: JsonAggregateOperator.Room = .plenty;
        var it = self.pipelines.iterator();
        while (it.next()) |e| {
            if (pipelineSource(e.key_ptr.*, job.job_id_owned) == null) continue;
            for (e.value_ptr.operator_backings) |b| if (b.backing == .json_aggregate) {
                const op = b.backing.json_aggregate;
                keys += op.groupCount();
                held += op.memory.held;
                room = @fromBackingInt(@max(@backingInt(room), @backingInt(op.roomLeft())));
            };
        }
        if (held == 0 and room == .plenty) return;
        if (w.end > 0) try w.writeAll("; ");
        var bb: [16]u8 = undefined;
        try w.print("its aggregates keep {d} key{s} in {s}{s}", .{ keys, if (keys == 1) "" else "s", channel_driver.bytesText(&bb, held), switch (room) {
            .plenty => "",
            .little => ", with little room left for more: a record with a new key will be skipped",
            .none => ", with no room for more: a record with a new key is skipped",
        } });
    }

    const Note = union(enum) {
        none,
        failed: []const u8,
        held: []const u8,

        /// The status answer's reason: as it is, or "held here: <why>".
        fn reasonLen(n: Note) usize {
            return switch (n) {
                .none => 0,
                .failed => |r| r.len,
                .held => |r| HELD.len + r.len,
            };
        }
        fn writeReason(n: Note, w: *std.Io.Writer) void {
            switch (n) {
                .none => {},
                .failed => |r| w.writeAll(r) catch unreachable,
                .held => |r| {
                    w.writeAll(HELD) catch unreachable;
                    w.writeAll(r) catch unreachable;
                },
            }
        }
        const HELD = "held here: ";
    };

    /// The list's status text: "FAILED: <why>", "RUNNING (held here: <why>)",
    /// or the status alone.
    fn statusLen(job: *const JobRecord) usize {
        const note = noteOf(job);
        return job.status.toString().len + switch (note) {
            .none => 0,
            .failed => |r| 2 + r.len,
            .held => 2 + note.reasonLen() + 1,
        };
    }

    fn writeStatus(job: *const JobRecord, w: *std.Io.Writer) void {
        w.writeAll(job.status.toString()) catch unreachable;
        const note = noteOf(job);
        switch (note) {
            .none => {},
            .failed => |r| {
                w.writeAll(": ") catch unreachable;
                w.writeAll(r) catch unreachable;
            },
            .held => {
                w.writeAll(" (") catch unreachable;
                note.writeReason(w);
                w.writeAll(")") catch unreachable;
            },
        }
    }

    // ── UAL Persistence ─────────────────────────────────────────────────

    /// A processing_submit entry. Key = job_id. The job is created at the
    /// entry's stamp; its value is `sinks_machine.encodeSubmit`'s.
    fn proposeSubmit(self: *ProcessingHandler, shard: *Shard, ns_id: NamespaceId, job_id: []const u8, status: JobStatus, batch_size: u32, job_namespace: []const u8, yaml: []const u8) !persistence_mod.ProposeResult {
        _ = self;
        var value_buf: [persistence_mod.MAX_PERSIST_PAYLOAD]u8 = undefined;
        const value = sinks_machine.encodeSubmit(&value_buf, status, batch_size, job_namespace, yaml) orelse return error.PayloadTooLarge;
        return persistence_mod.proposeEntryIn(shard, .processing_submit, Flags.NONE, ns_id, job_id, value);
    }

    /// A processing_stop or processing_cancel entry. Key = job_id, value = [new_status:u8].
    fn proposeStatusChange(self: *ProcessingHandler, shard: *Shard, ns_id: NamespaceId, job_id: []const u8, status: JobStatus) !persistence_mod.ProposeResult {
        _ = self;
        const entry_type: EntryType = switch (status) {
            .stopped => .processing_stop,
            .cancelled => .processing_cancel,
            else => return error.NotATerminalStatus,
        };
        const value = &[_]u8{@backingInt(status)};
        return persistence_mod.proposeEntryIn(shard, entry_type, Flags.NONE, ns_id, job_id, value);
    }

    // ── Pipeline Execution ──────────────────────────────────────────────

    /// Build the tag registry + execution pipelines for a parsed job definition
    /// and register them under `job_id`: what a leader runs for each running
    /// job (`startRun`). Does not take ownership of `def` — createPipeline
    /// deep-copies everything it retains, so the caller may free `def` after.
    /// Returns why the job can't run, written into `why_buf` if need be:
    /// `failed` when its definition can't run on any node of this build,
    /// `held` when the cause is this node's own.
    fn startPipelines(self: *ProcessingHandler, job_id: []const u8, def: *definition.JobDefinition, why_buf: []u8) ?StartRefusal {
        if (def.sinks.items.len == 0) return null;
        // The shard count is this node's: another replica may run it.
        if (def.shardRefusal(self.peer_shard_count)) |why| return .{ .held = why };

        // The job's tags, from its sinks and classify operators: read while
        // operators are built (classify keeps only tag bits), so no pipeline
        // keeps it.
        if (def.tagsRefusal(why_buf)) |why| return .{ .failed = why };
        var tags = definition.TagRegistry{};
        const tag_registry = &tags;
        _ = def.fillTags(tag_registry);

        // Resolve required_tags bitmask for each sink.
        for (def.sinks.items) |*snk| {
            if (snk.match) |tag_list| {
                snk.required_tags = tag_registry.buildMask(tag_list) orelse return .{ .failed = "a sink matches on a tag the job doesn't have" };
            }
        }

        // A pipeline without one of its operators would run a different job
        // (a dropped filter passes everything), so a job any of whose
        // operators can't be built doesn't start at all.
        if (self.operatorRefusal(def)) |refused| return switch (refused) {
            .invalid => |name| .{ .failed = std.fmt.bufPrint(why_buf, "operator '{s}' can't be built", .{name}) catch "an operator can't be built" },
            .out_of_memory => .{ .short = "an operator couldn't be built: out of memory" },
        };

        // Create pipeline execution state. For multi-source jobs, one pipeline
        // per source (all sinks per pipeline).
        // Each pipeline owns its key: the job's id for the first source, a
        // suffixed one for each more. Not the job record's slice, which a
        // repeated submit replaces.
        // A source whose pipeline already runs (a submit applied again
        // after part of it started) keeps it.
        // A job runs whole or not at all here: one source's pipeline that
        // can't be built takes the rest down with it.
        for (def.sources.items, 0..) |*src, idx| {
            const owned_key = (if (idx == 0) self.allocator.dupe(u8, job_id) else std.fmt.allocPrint(self.allocator, "{s}\x00{d}", .{ job_id, idx })) catch {
                self.dropPipelines(job_id);
                return .{ .short = "a pipeline couldn't be built: out of memory" };
            };
            if (self.pipelines.contains(owned_key)) {
                self.allocator.free(owned_key);
                continue;
            }
            if (!self.createPipeline(owned_key, src, def.sinks.items, def, tag_registry)) {
                self.dropPipelines(job_id);
                return .{ .short = "a pipeline couldn't be built: out of memory" };
            }
        }

        return null;
    }

    /// `short`: held, out of memory, and tried again later (`reconcileAt`).
    const StartRefusal = union(enum) { failed: []const u8, held: []const u8, short: []const u8 };

    /// Remove whatever pipelines job `job_id`'s `sources` have here.
    fn dropPipelines(self: *ProcessingHandler, job_id: []const u8) void {
        // Removing invalidates the iterator: look again after each one.
        outer: while (true) {
            var it = self.pipelines.iterator();
            while (it.next()) |e| {
                if (pipelineSource(e.key_ptr.*, job_id) == null) continue;
                const key = e.key_ptr.*;
                self.turns.left(e.value_ptr.ns);
                if (!self.turns.records.contains(e.value_ptr.ns)) _ = self.ran_kept.remove(e.value_ptr.ns);
                self.freePipelineState(e.value_ptr);
                self.pipelines.removeByPtr(e.key_ptr);
                self.allocator.free(key);
                continue :outer;
            }
            return;
        }
    }

    /// The source a pipeline key names, if the key is one of `job_id`'s:
    /// the job id for source 0, else the id, a NUL and the source's index.
    fn pipelineSource(key: []const u8, job_id: []const u8) ?u32 {
        if (!std.mem.startsWith(u8, key, job_id)) return null;
        if (key.len == job_id.len) return 0;
        if (key[job_id.len] != 0) return null;
        return std.fmt.parseInt(u32, key[job_id.len + 1 ..], 10) catch null;
    }

    /// The first operator that can't be built, by name: checked at submit,
    /// and again before a job's pipelines start, so a job never runs with an
    /// operator missing.
    fn operatorRefusal(self: *ProcessingHandler, def: *const definition.JobDefinition) ?OperatorRefusal {
        var tags = definition.TagRegistry{};
        _ = def.fillTags(&tags);
        for (def.operators.items) |*spec| {
            if (!native_registry.isNativeType(spec.type_name)) return .{ .invalid = spec.name };
            const built = native_registry.create(self.allocator, spec, &tags) catch |err| return if (err == error.OutOfMemory) .out_of_memory else .{ .invalid = spec.name };
            built.deinit(self.allocator);
        }
        return null;
    }

    /// Why an operator wasn't built: its setting, by operator name, or memory.
    const OperatorRefusal = union(enum) { invalid: []const u8, out_of_memory };

    /// False when it couldn't be built; its key is freed either way it fails.
    fn createPipeline(self: *ProcessingHandler, job_id: []const u8, src: *const definition.SourceSpec, sinks: []const definition.SinkSpec, def: *const definition.JobDefinition, tags: *const definition.TagRegistry) bool {
        // A pipeline not built leaves its key, which it owns
        // (`startPipelines`), behind for no one: freed.
        var built = false;
        defer if (!built) self.allocator.free(job_id);

        // Canonical tag hash for TS source selection — must match the write
        // path exactly (ts_mod.canonicalTagHash), or the series won't be found.
        const tag_hash: u64 = if (src.ts_tags.len >= 2) blk: {
            var pairs_buf: [ts_mod.MAX_TAGS]ts_mod.TagPair = undefined;
            var n: usize = 0;
            var i: usize = 0;
            while (i + 1 < src.ts_tags.len and n < pairs_buf.len) : (i += 2) {
                pairs_buf[n] = .{ .key = src.ts_tags[i], .value = src.ts_tags[i + 1] };
                n += 1;
            }
            var tag_buf: [ts_mod.MAX_TAG_STRING]u8 = undefined;
            break :blk if (n > 0) ts_mod.canonicalTagHashPairs(pairs_buf[0..n], &tag_buf) else 0;
        } else 0;

        // Instantiate operator chain from definition
        const op_specs = def.operators.items;
        // Never fall back to a pipeline without its operators: that runs a
        // different job.
        var ops = self.allocator.alloc(Operator, op_specs.len) catch {
            log.err("processing job {s}: pipeline not started (out of memory)", .{job_id});
            return false;
        };
        var backings = self.allocator.alloc(native_registry.CreateResult, op_specs.len) catch {
            self.allocator.free(ops);
            log.err("processing job {s}: pipeline not started (out of memory)", .{job_id});
            return false;
        };

        // The run is made before its pipelines.
        const ns: NamespaceId = if (self.runs.getPtr(jobOfKey(job_id))) |run| run.ns_id else .default;
        const count = self.fillOperators(ns, job_id, op_specs, tags, ops, backings, true) orelse {
            self.allocator.free(backings);
            self.allocator.free(ops);
            return false;
        };

        var pipe_state = makePipeState(self.allocator, src, sinks, tag_hash) catch {
            for (backings[0..count]) |*b| b.deinit(self.allocator);
            self.allocator.free(backings);
            self.allocator.free(ops);
            log.err("processing job {s}: pipeline not started (out of memory)", .{job_id});
            return false;
        };
        built = true;
        log.debug("createPipeline: {d} operators loaded (out of {d} specs)", .{ count, op_specs.len });
        if (count > 0) {
            pipe_state.operators = ops[0..count];
            pipe_state.operator_backings = backings[0..count];
        } else {
            self.allocator.free(ops);
            self.allocator.free(backings);
        }
        pipe_state.ns = ns;
        pipe_state.run_num = self.turns.joined(self.allocator, pipe_state.ns) catch {
            self.freePipelineState(&pipe_state);
            self.allocator.free(job_id);
            return false;
        };
        pipe_state.page_num = pipe_state.run_num;
        // Behind those already waiting to probe a late shard.
        pipe_state.read_sent_ms = self.nowMs();
        self.pipelines.put(job_id, pipe_state) catch {
            self.turns.left(pipe_state.ns);
            self.freePipelineState(&pipe_state);
            self.allocator.free(job_id);
            return false;
        };
        return true;
    }

    /// Builds `specs` into `ops` and `backings`, each as long; how many, or
    /// null with none left built when one can't be.
    fn fillOperators(self: *ProcessingHandler, ns: NamespaceId, job_id: []const u8, specs: []const definition.OperatorSpec, tags: *const definition.TagRegistry, ops: []Operator, backings: []native_registry.CreateResult, loud: bool) ?usize {
        var count: usize = 0;
        for (specs) |*spec| {
            const result = self.createOperator(ns, spec, tags) catch |err| {
                if (loud) log.err("processing job {s}: pipeline not started: operator '{f}' (type {f}) can't be built: {}", .{ job_id, client_names.escaped(spec.name), client_names.escaped(spec.type_name), err });
                for (backings[0..count]) |*b| b.deinit(self.allocator);
                return null;
            };
            backings[count] = result;
            ops[count] = result.op;
            count += 1;
        }
        return count;
    }

    /// One operator, given what it uses of the shard's: a lookup its KV, an
    /// aggregate its namespace's share of the memory for groups.
    fn createOperator(self: *ProcessingHandler, ns: NamespaceId, spec: *const definition.OperatorSpec, tags: *const definition.TagRegistry) native_registry.CreateError!native_registry.CreateResult {
        const result = try native_registry.create(self.allocator, spec, tags);
        errdefer result.deinit(self.allocator);
        switch (result.backing) {
            .kv_lookup => |op| op.setLookupFn(shardKvLookup, @ptrCast(self)),
            .json_aggregate => |op| op.memory.share = try self.groups.join(self.allocator, ns),
            else => {},
        }
        return result;
    }

    /// The pipeline's operators built again from its job's definition,
    /// their state empty: what a new leader term starts from, as it reads
    /// again from the logged cursor. Why not, the old ones kept, if they
    /// can't be; the caller waits a poll and tries again.
    fn resetOperators(self: *ProcessingHandler, ns: NamespaceId, job_id: []const u8, pipe: *PipelineState) ?[]const u8 {
        const read = self.readView() orelse return "its job isn't here";
        const job = sinks_machine.jobOf(read, ns, job_id) orelse return "its job isn't here";
        var diag: parser.Diagnostic = .{};
        var def = parser.parseJobDefinitionWithNamespace(self.allocator, job.yaml, job.home, &diag) catch |err|
            return if (err == error.OutOfMemory) "out of memory" else "its definition no longer parses";
        defer def.deinit(self.allocator);
        if (def.operators.items.len != pipe.operators.len) return "its definition no longer has the operators it ran";
        var tags = definition.TagRegistry{};
        // They fit: it ran.
        _ = def.fillTags(&tags);
        const ops = self.allocator.alloc(Operator, pipe.operators.len) catch return "out of memory";
        const backings = self.allocator.alloc(native_registry.CreateResult, pipe.operators.len) catch {
            self.allocator.free(ops);
            return "out of memory";
        };
        _ = self.fillOperators(ns, job_id, def.operators.items, &tags, ops, backings, false) orelse {
            self.allocator.free(ops);
            self.allocator.free(backings);
            return "an operator can't be built";
        };
        for (pipe.operator_backings) |*b| b.deinit(self.allocator);
        self.allocator.free(pipe.operator_backings);
        self.allocator.free(pipe.operators);
        pipe.operators = ops;
        pipe.operator_backings = backings;
        return null;
    }

    /// KV lookup callback passed to KvLookupOperator. It reads this shard's
    /// KV on this shard's thread. A job with a lookup is refused on a server
    /// of more than one shard, so this KV is all there is.
    fn shardKvLookup(ctx: *anyopaque, namespace: []const u8, key: []const u8, meter: ?*record_memory.Meter) error{OutOfMemory}!?[]const u8 {
        const self: *ProcessingHandler = @ptrCast(@alignCast(ctx));
        const kv = self.local_kv orelse return null;
        if (meter) |m| try m.step(kv.kv.searchBytes(key.len));
        const entry = kv.kv.getIn(self.namespaceIdOf(namespace), key) orelse return null;
        return entry.value;
    }

    /// `{"measurement":<name>,"field":<name>,"value":<v>,"timestamp_ms":<ms>,
    /// "tags":{<key>:<value>,...}}`: a point as its operators and its
    /// stream and queue sinks see it, always JSON the operators read.
    /// `tags` is the point's canonical tag string, each pair split at its
    /// first `=` (a pair without one is a key whose value is empty). A key
    /// given twice keeps its first pair in that sorted string, and a key
    /// that isn't UTF-8 is left out: neither has a place in a JSON object.
    /// The point keeps all its tags, which a TS sink writes. Names and tag
    /// values are JSON strings a sink's field read gives back exactly; one
    /// that isn't UTF-8 is written as an array of its byte values. A
    /// non-finite value is null.
    fn tsPointJson(allocator: Allocator, measurement: []const u8, field: []const u8, value: f64, ts_ms: i64, tags: []const u8) ![]u8 {
        var out: std.Io.Writer.Allocating = .init(allocator);
        errdefer out.deinit();
        var jw: std.json.Stringify = .{ .writer = &out.writer };
        writeTsPoint(&jw, measurement, field, value, ts_ms, tags) catch return error.OutOfMemory;
        return out.toOwnedSlice();
    }

    fn writeTsPoint(jw: *std.json.Stringify, measurement: []const u8, field: []const u8, value: f64, ts_ms: i64, tags: []const u8) std.json.Stringify.Error!void {
        try jw.beginObject();
        try jw.objectField("measurement");
        try jw.write(measurement);
        try jw.objectField("field");
        try jw.write(field);
        try jw.objectField("value");
        try json_out.writeNumber(jw, value);
        try jw.objectField("timestamp_ms");
        try jw.write(ts_ms);
        try jw.objectField("tags");
        try jw.beginObject();
        var keys: [ts_mod.MAX_TAGS][]const u8 = undefined;
        var n: usize = 0;
        var it = std.mem.splitScalar(u8, tags, ',');
        pairs: while (it.next()) |pair| {
            if (pair.len == 0) continue;
            const eq = std.mem.indexOfScalar(u8, pair, '=') orelse pair.len;
            const key = pair[0..eq];
            if (!std.unicode.utf8ValidateSlice(key)) continue;
            for (keys[0..n]) |k| if (std.mem.eql(u8, k, key)) continue :pairs;
            // A canonical tag string holds at most MAX_TAGS pairs.
            if (n == keys.len) break;
            keys[n] = key;
            n += 1;
            try jw.objectField(key);
            try jw.write(if (eq < pair.len) pair[eq + 1 ..] else "");
        }
        try jw.endObject();
        try jw.endObject();
    }

    /// The longest record `tsPointJson` makes. A stored point's field and
    /// tags together fit the TS write's value buffer (less its 20-byte
    /// header); every byte of them and of the measurement escapes to at most
    /// six, which also covers a tag's `=` and `,` turning into quotes and
    /// separators. The rest is the keys, the value (at most ~24 bytes, as
    /// json_out.writeNumber prints it) and the timestamp.
    pub const MAX_TS_POINT_JSON: usize = 6 * (persistence_mod.MAX_ENTRY_KEY + ts_mod.MAX_TAG_STRING + 512) + 256;
    comptime {
        // A point's record always fits a queue message and a stream sink's
        // payload, so a sink never refuses one for its size.
        std.debug.assert(MAX_TS_POINT_JSON <= @import("../protocol/queue_entries.zig").MAX_MESSAGE);
        std.debug.assert(MAX_TS_POINT_JSON <= sink_payload.MAX_PAYLOAD);
    }

    /// A PipelineState with source/sink config (no operators). Out of
    /// memory fails the build rather than leave a field empty: a sink with
    /// an empty target or separator is a different job.
    fn makePipeState(allocator: Allocator, src: *const definition.SourceSpec, sinks: []const definition.SinkSpec, tag_hash: u64) !PipelineState {
        var pipe: PipelineState = .{
            .started_ms = @import("stdx").time.milliTimestamp(),
            .source_kind = src.kind,
            .src_measurement = "",
            .src_field = "",
            .src_tag_hash = tag_hash,
            .src_stream = "",
            .src_namespace = "",
            .src_poll_ms = if (src.ts_poll_interval_ms > 0) src.ts_poll_interval_ms else 1000,
            .lateness_ms = src.ts_lateness_ms,
            .batch_size = if (src.batch_size > 0) src.batch_size else 100,
            .sinks = &.{},
            .ts_cursor = .{ .ns = 0, .ual = 0 },
            .stream_cursor_ts = 0,
            .stream_cursor_seq = 0,
            .last_poll_ms = NEVER_MS,
        };
        errdefer freePipeStateFields(allocator, &pipe);

        if (sinks.len > 0) {
            const sink_configs = try allocator.alloc(SinkConfig, sinks.len);
            for (sink_configs, sinks) |*sc, snk| sc.* = .{ .kind = snk.kind, .required_tags = snk.required_tags, .kv_ttl_ms = snk.ttl_ms, .queue_priority = snk.priority };
            pipe.sinks = sink_configs;
            for (sink_configs, sinks) |*sc, snk| {
                sc.target = try allocator.dupe(u8, snk.target);
                sc.namespace = try allocator.dupe(u8, if (snk.namespace.len > 0) snk.namespace else "default");
                sc.measurement = try allocator.dupe(u8, snk.ts_measurement);
                sc.value_field = try allocator.dupe(u8, if (snk.ts_value_field.len > 0) snk.ts_value_field else "value");
                sc.ts_tag_keys = try serializeFlatPairs(allocator, snk.ts_tag_keys);
                sc.ts_field_keys = try serializeFlatPairs(allocator, snk.ts_field_keys);
                sc.kv_key_prefix = try allocator.dupe(u8, snk.key_prefix);
                sc.kv_separator = try allocator.dupe(u8, snk.separator);
            }
        }
        pipe.src_measurement = try allocator.dupe(u8, src.ts_measurement);
        pipe.src_field = try allocator.dupe(u8, if (src.ts_field.len > 0) src.ts_field else "value");
        pipe.src_stream = try allocator.dupe(u8, src.stream);
        pipe.src_namespace = try allocator.dupe(u8, if (src.namespace.len > 0) src.namespace else "default");
        return pipe;
    }

    /// The shard a sink writes to, or null when it can be any: a KV sink's
    /// keys spread across shards.
    fn sinkShard(self: *const ProcessingHandler, snk: SinkConfig) ?u16 {
        return switch (snk.kind) {
            .kv => if (self.peer_shard_count <= 1) self.own_shard else null,
            .stream, .queue => if (self.peer_shard_count <= 1) self.own_shard else self.peerShardId(snk.namespace, snk.target),
            // TS sinks write the owner's measurement, as stream sinks do.
            .ts => if (self.peer_shard_count <= 1) self.own_shard else self.peerShardId(snk.namespace, snk.measurement),
        };
    }

    /// Whether one of `pipe`'s sinks writes to a halted shard. Then the
    /// pipeline reads nothing, so its cursor stays at the first record
    /// not written. Writes already sent wait in its outbox until the
    /// halted shard is repaired.
    fn haltedSinkShard(self: *const ProcessingHandler, shard: *const Shard, pipe: *const PipelineState) ?u16 {
        var to: u16 = 0;
        while (to < @max(self.peer_shard_count, 1)) : (to += 1) {
            if (to != shard.id and self.sendsTo(pipe, to) and shard.shardHalted(to)) return to;
        }
        return null;
    }

    /// Why a pipeline reads nothing now, as its job's status says it.
    pub const Wait = union(enum) {
        none,
        /// A sink's namespace isn't in the node's table: no shard can tell
        /// where its targets are. Sinks don't create namespaces.
        namespace: []const u8,
        /// This sink shard is halted.
        halted: u16,
        /// Writes to a sink's shard are queued behind `stall`, as its
        /// answers say: a target there over its parked cap, a halted shard
        /// beyond it. `target` is the sink whose write waits, when the
        /// first unacked message is one of this pipeline's; "" otherwise.
        pressure: struct { shard: u16, stall: channel_driver.Stall.Value, target: []const u8 },
        /// This shard's outbox to a sink's shard (`to`), or all its
        /// outboxes together (`to` null), hold their cap: what it sent
        /// isn't taken as fast as it is made.
        outbox: struct { to: ?u16, bytes: u64, cap: u64, cause: ?channel_driver.Cause = null },
        /// A sink's namespace holds its share of this shard's outbox to
        /// `to`, or of all its outboxes together (`to` null)
        /// (`raft_node_mod.shareHeld`): others may still send there.
        share: struct { to: ?u16, namespace: []const u8, bytes: u64, cap: u64 },
        /// This shard's log has no room for another entry now.
        log,
        /// Its operators couldn't be built anew for this leader term, and
        /// why: tried again each poll.
        operators: []const u8,
        /// The source stream's shard answered with a stream made before
        /// the one this pipeline read: that copy hasn't applied the
        /// stream's delete and remake. Asked again each poll.
        older: struct { stream: []const u8, shard: u16 },
    };

    /// Why `pipe` can't read now, or `.none`. A sink batch commits all its
    /// writes or none, so a pipeline waits whole: one full target delays
    /// every sink of the job, and every job sending to that shard, until it
    /// has room. Below its parked cap a full target parks what it can't
    /// take, so this waits only past it.
    fn waitOf(self: *const ProcessingHandler, shard: *Shard, ns: NamespaceId, pipe: *const PipelineState) Wait {
        for (pipe.sinks) |snk| if (self.namespaceIdOf(snk.namespace) == .invalid) return .{ .namespace = snk.namespace };
        if (self.haltedSinkShard(shard, pipe)) |to| return .{ .halted = to };
        const read: view_mod.ReadView = .{ .store = &shard.defaultPartition().store };
        // Writes are never refused at apply for an outbox's sake: the edge
        // stops adding to one at its cap, and each pipeline's batch passes
        // it by at most its own size. It goes on below the cap: no
        // hysteresis, since one batch is the most it overshoots by.
        const caps = shard.outbox_caps.sink;
        // The driver's clock moves only while it ticks; pressure is read
        // against the time now, so it expires though nothing is sent.
        const now_ms = self.mono_ms();
        const total = shard.outboxBytes(.sink);
        if (total >= caps.shard) return .{ .outbox = .{ .to = null, .bytes = total, .cap = caps.shard } };
        // One namespace's sinks may send to every shard, so its share of
        // the shard's cap is over all its outboxes together.
        for (pipe.sinks) |snk| {
            const held = shard.nsOutboxBytes(.sink, self.namespaceIdOf(snk.namespace));
            if (raft_node_mod.shareHeld(held, total, caps.shard)) return .{ .share = .{ .to = null, .namespace = snk.namespace, .bytes = held, .cap = caps.shard } };
        }
        var to: u16 = 0;
        const shards: u16 = @max(self.peer_shard_count, 1);
        while (to < shards) : (to += 1) {
            if (!self.sendsTo(pipe, to)) continue;
            const meta = channels_mod.metaOf(read, to, .sink);
            if (shard.channel.pressureOf(to, .sink, now_ms)) |stall|
                return .{ .pressure = .{ .shard = to, .stall = stall, .target = self.waitingSink(read, pipe, to, meta.acked + 1) } };
            const bytes = channels_mod.bytesTo(read, to, .sink);
            if (bytes >= caps.channel) return .{ .outbox = .{ .to = to, .bytes = bytes, .cap = caps.channel, .cause = shard.channel.causeOf(to, .sink, now_ms) } };
            for (pipe.sinks) |snk| {
                if (self.sinkShard(snk)) |s_to| if (s_to != to) continue;
                const held = channels_mod.nsBytesTo(read, to, .sink, self.namespaceIdOf(snk.namespace));
                if (raft_node_mod.shareHeld(held, bytes, caps.channel)) return .{ .share = .{ .to = to, .namespace = snk.namespace, .bytes = held, .cap = caps.channel } };
            }
        }
        const raft = shard.raft_node;
        if (raft.log.lastIndex() -| raft.last_applied >= raft_node_mod.MAX_OUTSTANDING) return .log;
        // Room for a whole batch within what the log takes of this shard's
        // own writes, so one isn't built only to be refused.
        const room = raft_node_mod.PROPOSAL_BYTES - raft_node_mod.PROPOSAL_RESERVE;
        if (raft.pendingBytes() + limits.MAX_LOG_ENTRY_PAYLOAD > room) return .log;
        // And within its namespace's share of that room, which its batches
        // are charged to as its clients' writes are.
        const in_ns = raft.pendingBytesIn(ns.int());
        if (in_ns > 0 and raft_node_mod.shareHeld(in_ns + limits.MAX_LOG_ENTRY_PAYLOAD, raft.pendingBytes() + limits.MAX_LOG_ENTRY_PAYLOAD, room)) return .log;
        return .none;
    }

    /// Whether one of `pipe`'s sinks may write to shard `to`.
    fn sendsTo(self: *const ProcessingHandler, pipe: *const PipelineState, to: u16) bool {
        for (pipe.sinks) |snk| {
            const s = self.sinkShard(snk) orelse return true;
            if (s == to) return true;
        }
        return false;
    }

    /// The sink of `pipe` the message at `seq` to `to` is for, by its
    /// slot, or "": a KV sink's keys are many, and the message may be
    /// another job's, whose full target this one can't name.
    fn waitingSink(self: *const ProcessingHandler, read: view_mod.ReadView, pipe: *const PipelineState, to: u16, seq: u64) []const u8 {
        var kb: [channels_mod.OUT_KEY]u8 = undefined;
        const out = (read.get(channels_mod.OutFam, channels_mod.outKey(&kb, to, .sink, seq)) catch null) orelse return "";
        for (pipe.sinks) |snk| {
            const name = if (snk.kind == .ts) snk.measurement else snk.target;
            if (snk.kind == .kv) continue;
            const slot = router.slot(router.routeNsKey(self.namespaceIdOf(snk.namespace), name));
            if (slot == out.v.slot) return name;
        }
        return "";
    }

    /// Drive all running pipelines this node leads: each reads a page from
    /// its source's cursor, runs it through its operators, and proposes the
    /// records' sink writes with the cursor they move it to, one batch at a
    /// time. Returns whether one was held for a halted sink shard.
    /// Called from Shard.tick() on each reactor iteration.
    /// Whether a leader's pipeline is looked at this tick: `.ready` reads,
    /// or looks again at its wait; `.not_due` waits for its next poll; a
    /// held job, or a batch of this term not yet applied, is `.skip`.
    /// tickPipelines and nextWork both decide by it, so the loop's wake
    /// can't drift from what a tick does.
    pub const Gate = enum { skip, not_due, ready };

    /// How long a pipeline waits after a batch stopped short of memory: the
    /// first time, and at most, doubling while the same record stops it.
    const MEMORY_STALL_MS: i64 = 100;
    const MEMORY_STALL_MAX_MS: i64 = 5_000;

    /// Pages a pipeline reads in one tick. A poll of `batch_size` records
    /// is spread over ticks, a page each, so one job's poll takes the
    /// shard's thread for a page's chain at a time and every other request
    /// and job on the shard runs between: the next page waits for this
    /// one's batch to apply (`gateOf`), which is the next tick at soonest.
    pub const PAGES_PER_TICK: usize = 1;

    fn gateOf(run: *const JobRun, pipe: *const PipelineState, raft: *const raft_node_mod.RaftNode, now_ms: i64) Gate {
        if (run.held or run.failure_owned.len > 0) return .skip;
        // Short of memory a moment ago: a wait, retried on the shard's own
        // wake, so a short poll interval doesn't retry it every ms.
        if (now_ms - pipe.stalled_ms < pipe.stall_wait_ms) return .skip;
        // A poll reads up to `batch_size` records, a page at a time:
        // while a page fills its batch, the next is read as soon as
        // that batch applies, not at the next poll.
        const due = pipe.kept.len > 0 or now_ms - pipe.last_poll_ms >= @as(i64, @intCast(pipe.src_poll_ms));
        // A waiting one looks again each tick, so its wait ends as soon
        // as it can.
        // Operators not rebuilt, and a source stream found older than the
        // one read, are tried again at the next poll, records waiting or
        // not: never every tick. Only that shard applying the remake ends
        // the second, and nothing here would see it sooner.
        if (!due and (pipe.wait == .operators or pipe.wait == .older or (!pipe.more and pipe.wait == .none))) return .not_due;
        // Its batch in the log: nothing more until it applies.
        if (pipe.batch_term == raft.current_term and pipe.batch_index > raft.last_applied) return .skip;
        // A page asked of the shard owning its source: nothing until it
        // comes, and its coming wakes the shard. One lost is given up once
        // its deadline passes, at the shard's next own wake: with
        // the deadline at 5 s, at most 100 ms late, so it adds no deadline.
        if (pipe.read_seq != 0 and !pipe.readExpired(now_ms)) return .skip;
        return .ready;
    }

    /// What this leader's pipelines will do: `due`, one reads at the next
    /// tick, so the loop must not sleep first; else `deadline_ms`, when the
    /// earliest one not yet due becomes due (`nowMs`, as `last_poll_ms`).
    /// A pipeline that would only find its wait again (outbox, share,
    /// pressure, log, a halted sink shard, an unknown namespace, operators
    /// not rebuilt) counts in neither: the loop's own idle wake looks again,
    /// as before, so a wait at a short poll interval can't wake it each ms.
    pub const Next = struct { due: bool = false, deadline_ms: ?i64 = null };

    /// It walks every pipeline, asking the waiting checks of each ready or
    /// not-due one, on every tick of a leading shard: O(pipelines) a tick,
    /// fine at today's job counts; many jobs would want it cached.
    pub fn nextWork(self: *ProcessingHandler, shard: *Shard, now_ms: i64) Next {
        var next: Next = .{};
        const raft = shard.raft_node;
        self.clearDue() catch return next;
        var it = self.pipelines.iterator();
        while (it.next()) |entry| {
            const key = entry.key_ptr.*;
            const pipe = entry.value_ptr;
            const run = self.runs.getPtr(jobOfKey(key)) orelse continue;
            switch (gateOf(run, pipe, raft, now_ms)) {
                .skip => {},
                .not_due => {
                    if (pipe.wait != .none) continue;
                    if (self.waitOf(shard, run.ns_id, pipe) != .none) continue;
                    const at = pipe.last_poll_ms + @as(i64, @intCast(pipe.src_poll_ms));
                    next.deadline_ms = if (next.deadline_ms) |d| @min(d, at) else at;
                },
                .ready => if (self.waitOf(shard, run.ns_id, pipe) == .none) {
                    const d: Due = .{ .key = key, .pipe = pipe, .owner = self.sourceOwner(shard, pipe) };
                    // One that needs a page has work only if it can have a
                    // place: due without one, it would keep the loop awake
                    // until a place comes free.
                    if (pipe.read_seq != 0 or !d.asks(shard.id)) next.due = true else self.due.appendAssumeCapacity(d);
                },
            }
        }
        if (!next.due and self.nextAsk() != null) next.due = true;
        return next;
    }

    /// A kind of turn. Two, as a namespace whose pipelines here are always
    /// busy would otherwise look just served whenever a place comes free.
    const TurnKind = enum { run, page };
    const Turns = turns_mod.Turns(TurnKind);

    /// How much one tick's pipelines do together: about a tenth of what one
    /// record may, so a tick is that record at most and a little more.
    const TICK_WORK: u64 = record_memory.MAX_WORK / 10;

    /// A pipeline that could use a turn. Good for the tick that found it:
    /// it points at the pipeline, and one comes or goes in `reconcileAt`,
    /// which a job's entry calls as it applies. So nothing may apply inside
    /// a turn; a turn only proposes.
    const Due = struct {
        key: []const u8,
        pipe: *PipelineState,
        /// The shard that holds its source.
        owner: u16,
        /// It is done with places this tick: it had its try at one, or its
        /// turn is to run.
        asked: bool = false,

        /// Whether its turn is to ask another shard for a page, not to run.
        fn asks(d: *const Due, here: u16) bool {
            return d.owner != here and d.pipe.kept.len == 0;
        }
    };

    fn clearDue(self: *ProcessingHandler) Allocator.Error!void {
        self.due.clearRetainingCapacity();
        try self.due.ensureTotalCapacity(self.allocator, self.pipelines.count());
        try self.order.ensureTotalCapacity(self.allocator, self.pipelines.count());
        // One for each namespace here, at most (`ranTurn`).
        try self.ran_kept.ensureTotalCapacity(self.allocator, @intCast(self.pipelines.count()));
    }

    /// The job a pipeline's key names (`pipelineSource`).
    fn jobOfKey(key: []const u8) []const u8 {
        return if (std.mem.indexOfScalar(u8, key, 0)) |nul| key[0..nul] else key;
    }

    fn sourceOwner(self: *const ProcessingHandler, shard: *const Shard, pipe: *const PipelineState) u16 {
        return self.sinkOwner(shard, pipe.src_namespace, switch (pipe.source_kind) {
            .stream => pipe.src_stream,
            .ts => pipe.src_measurement,
        });
    }

    /// What pipelines of an earlier term keep in their aggregates, given
    /// back at the first tick of `term`. Each builds its operators anew only
    /// when it is next due, and until then its old keys would take the room
    /// of a job that reads again before it.
    fn forgetGroups(self: *ProcessingHandler, term: u64) void {
        if (self.groups_term == term) return;
        self.groups_term = term;
        var it = self.pipelines.valueIterator();
        while (it.next()) |pipe| if (pipe.ops_term != term) for (pipe.operator_backings) |b| {
            if (b.backing == .json_aggregate) b.backing.json_aggregate.forget();
        };
    }

    /// One tick: every pipeline looked at, then the turns, the namespace that
    /// has waited longest first (`turns`), until the tick's work is done; the
    /// rest keep their places in line. Pages are asked for last, once those
    /// kept have run and given their places back.
    pub fn tickPipelines(self: *ProcessingHandler, shard: *Shard) bool {
        var held = false;
        const now_ms = self.nowMs();
        const raft = shard.raft_node;
        const leads = raft.role == .leader and raft.leaderReady();
        var waiting_ns: usize = 0;
        defer self.noteWaitingNamespace(shard, waiting_ns);
        if (leads) {
            self.reconcileAt(raft.current_term);
            self.forgetGroups(raft.current_term);
        }
        self.tick_work = 0;
        // Short of memory for a few dozen bytes a pipeline: the next tick.
        self.clearDue() catch return false;

        var it = self.pipelines.iterator();
        while (it.next()) |entry| {
            const pipeline_key = entry.key_ptr.*;
            const pipe = entry.value_ptr;
            const base_job_id = jobOfKey(pipeline_key);

            // Only a running job's: a run exists only for one (`reconcileAt`).
            const run = self.runs.getPtr(base_job_id) orelse continue;
            if (run.held or run.failure_owned.len > 0) continue;
            // What a pipeline waits for is its leader's to say: a node
            // that doesn't lead says nothing, and one led again starts over.
            if (!leads) {
                pipe.wait = .none;
                pipe.held_since_ms = NEVER_MS;
                pipe.older_since_ms = NEVER_MS;
                pipe.more = false;
                self.endRead(pipe);
                continue;
            }
            defer switch (pipe.wait) {
                .namespace => waiting_ns += 1,
                .halted => held = true,
                else => {},
            };
            // Asked in another term: its cursor may not be this one's.
            if (pipe.hasPlace() and pipe.read_term != raft.current_term) self.dropRead(pipe);
            if (pipe.readExpired(now_ms)) self.readTimedOut(pipe, self.sourceOwner(shard, pipe), now_ms);

            const poll_ms: i64 = @intCast(pipe.src_poll_ms);
            switch (gateOf(run, pipe, raft, now_ms)) {
                .skip, .not_due => continue,
                .ready => {},
            }
            // Operator state is a leader term's: a new term reads again
            // from the logged cursor, so its operators start empty.
            if (pipe.ops_term != raft.current_term) {
                if (pipe.ops_term != 0 and pipe.operators.len > 0) if (self.resetOperators(run.ns_id, base_job_id, pipe)) |why| {
                    // Tried again at the next poll, not every tick.
                    pipe.wait = .{ .operators = why };
                    pipe.last_poll_ms = now_ms;
                    self.reported = true;
                    self.noteWait(shard.metrics_registry, pipe, true);
                    self.endRead(pipe);
                    continue;
                };
                pipe.ops_term = raft.current_term;
            }
            self.loadCursor(shard, run.ns_id, pipeline_key, pipe);
            if (!self.mayWrite(shard, run.ns_id, pipe, now_ms - pipe.wait_counted_ms >= poll_ms)) continue;
            self.due.appendAssumeCapacity(.{ .key = pipeline_key, .pipe = pipe, .owner = self.sourceOwner(shard, pipe) });
        }

        var line = self.runLine(shard.id);
        const logged = raft.log.lastIndex();
        // Looked at before each, so a pipeline kept out is as it was: its
        // poll's clock and count untouched.
        while (self.tick_work < self.tick_limit) {
            const d = &self.due.items[line.next() orelse break];
            // The batches of those before it may have filled what it needs;
            // while there are none, it is as it was found above.
            if (raft.log.lastIndex() != logged and !self.mayWrite(shard, d.pipe.ns, d.pipe, false)) continue;
            const kept = d.pipe.kept.len > 0;
            self.runTurn(shard, d, now_ms);
            // Had, whatever it found: one with an empty source goes to the
            // back too.
            self.ranTurn(d.pipe, kept);
            line.took();
        }

        while (self.nextAsk()) |d| {
            d.asked = true;
            self.askTurn(shard, d, now_ms);
        }
        return held;
    }

    /// The turns to run, of those in `due`. A namespace's own go in turn to
    /// its pages kept and to its other pipelines, each oldest first. In one
    /// line, a page would hold its place until every busy pipeline of its
    /// namespace had run, and with it another namespace's page; with pages
    /// always first, those pipelines might never run.
    fn runLine(self: *ProcessingHandler, here: u16) turns_mod.Rounds {
        const due = self.due.items;
        const all = self.order.allocatedSlice();
        var n: usize = 0;
        for (due, 0..) |*d, i| if (!d.asks(here)) {
            // One whose page runs now isn't in line for the next as well.
            d.asked = true;
            all[n] = .{ .ns = d.pipe.ns, .num = d.pipe.run_num, .at = @intCast(i) };
            n += 1;
        };
        const items = all[0..n];
        std.mem.sortUnstable(turns_mod.Item, items, due, struct {
            fn lessThan(in: []const Due, a: turns_mod.Item, b: turns_mod.Item) bool {
                if (a.ns != b.ns) return a.ns.int() < b.ns.int();
                const a_kept = in[a.at].pipe.kept.len > 0;
                if (a_kept != (in[b.at].pipe.kept.len > 0)) return a_kept;
                return a.num < b.num;
            }
        }.lessThan);
        // Numbered for this tick by the place each has in its namespace's
        // line: pages at the even ones and the rest at the odd, or the other
        // way about if a page had the last turn.
        var kept: u64 = 0;
        var rest: u64 = 0;
        for (items, 0..) |*item, i| {
            if (i == 0 or item.ns != items[i - 1].ns) {
                kept = 0;
                rest = 0;
            }
            const after_page = self.ran_kept.contains(item.ns);
            if (due[item.at].pipe.kept.len > 0) {
                item.num = 2 * kept + @intFromBool(after_page);
                kept += 1;
            } else {
                item.num = 2 * rest + @intFromBool(!after_page);
                rest += 1;
            }
        }
        return self.turns.rounds(.run, items);
    }

    /// `pipe` had its turn to run: `kept`, on the page it kept.
    fn ranTurn(self: *ProcessingHandler, pipe: *PipelineState, kept: bool) void {
        pipe.run_num = self.turns.turnTook(pipe.ns, .run);
        if (kept) self.ran_kept.putAssumeCapacity(pipe.ns, {}) else _ = self.ran_kept.remove(pipe.ns);
    }

    /// Whether `pipe` can write now, what it waits for noted if not. The page
    /// kept for one that waits goes, so its place isn't held by a pipeline
    /// that can't use it: two full sinks could otherwise hold every place.
    /// Asked for again, from the same cursor, once the wait ends.
    fn mayWrite(self: *ProcessingHandler, shard: *Shard, ns: NamespaceId, pipe: *PipelineState, count: bool) bool {
        pipe.wait = self.waitOf(shard, ns, pipe);
        if (pipe.wait == .none) {
            pipe.held_since_ms = NEVER_MS;
            return true;
        }
        self.reported = true;
        // Counted once a poll; a poll it was partway through goes
        // on once the wait ends.
        self.noteWait(shard.metrics_registry, pipe, count);
        if (pipe.kept.len > 0) self.dropRead(pipe);
        return false;
    }

    /// The next of `due` to have a place for a page, or null: none is free,
    /// or none that waits may have one.
    ///
    /// Late shards are probed one read at a time for them all: with one each,
    /// two that never answer would hold a small node's two places for good.
    /// The probe is its shard's, not its namespace's, whose other pipelines
    /// have done nothing to lose a place by it.
    fn nextAsk(self: *ProcessingHandler) ?*Due {
        const line = self.due.items;
        // Before the walk below: where every source is read here, as with
        // one shard, none ever asks, and it would be made each tick.
        for (line) |*d| {
            if (!d.asked and !d.pipe.hasPlace()) break;
        } else return null;
        const places = self.page_places;
        var used: usize = 0;
        var probing = false;
        var holders: [HOLDERS]NamespaceId = undefined;
        var n_holders: usize = 0;
        var it = self.pipelines.valueIterator();
        // Counted, not kept: a pipeline can end in many ways, and none can
        // forget to give its place back.
        while (it.next()) |p| if (p.hasPlace()) {
            used += 1;
            if (p.read_probe) {
                probing = true;
            } else if (n_holders < holders.len) {
                holders[n_holders] = p.ns;
                n_holders += 1;
            }
        };
        if (used >= places) return null;

        var probe: ?*Due = null;
        var first: ?NamespaceId = null;
        var several = false;
        for (line) |*d| {
            if (d.asked or d.pipe.hasPlace()) continue;
            if (self.late_shards.isSet(d.owner)) {
                if (probe == null or d.pipe.read_sent_ms < probe.?.pipe.read_sent_ms) probe = d;
            } else if (first == null) {
                first = d.pipe.ns;
            } else if (first.? != d.pipe.ns) several = true;
        }
        if (!probing) if (probe) |d| return d;

        const items = self.order.allocatedSlice();
        // While another namespace waits, one has half of them at most; but
        // where all that wait have half, the odd place is no use empty.
        for ([_]usize{ if (several) @max(places / 2, 1) else places, places }) |most| {
            var n: usize = 0;
            for (line, 0..) |*d, i| {
                if (d.asked or d.pipe.hasPlace() or self.late_shards.isSet(d.owner)) continue;
                if (std.mem.countScalar(NamespaceId, holders[0..n_holders], d.pipe.ns) >= most) continue;
                items[n] = .{ .ns = d.pipe.ns, .num = d.pipe.page_num, .at = @intCast(i) };
                n += 1;
            }
            if (self.turns.lowest(.page, items[0..n])) |i| return &line[i];
        }
        return null;
    }

    /// More than the places any node has.
    const HOLDERS = 16;

    /// `d`'s turn at the shard's thread: the page kept for it, or one read
    /// here.
    fn runTurn(self: *ProcessingHandler, shard: *Shard, d: *const Due, now_ms: i64) void {
        const pipe = d.pipe;
        // Time the turn, but only record latency/throughput for *productive*
        // ones (those that actually read records) so idle polls don't skew
        // the averages toward zero.
        const before = pipe.records_in;
        const t0 = @import("stdx").time.nanoTimestamp();
        self.ticking_job = jobOfKey(d.key);
        defer self.ticking_job = "";
        // An empty read is a step too.
        self.tick_work +|= record_memory.STEP;
        // The one page of `PAGES_PER_TICK`: its batch, once proposed,
        // gates the next until it applies. This assert is only a
        // tripwire for whoever changes the constant; the behaviour is
        // checked by the Shard test "two jobs reading long sources on
        // one shard each read a page every tick".
        comptime std.debug.assert(PAGES_PER_TICK == 1);
        if (pipe.kept.len > 0) self.runKeptPage(shard, d) else {
            startPoll(pipe, now_ms);
            switch (pipe.source_kind) {
                .ts => self.tickTsSource(d.key, pipe, shard, pipe.ns),
                .stream => self.tickStreamSource(d.key, pipe, shard, pipe.ns),
            }
        }
        const processed = pipe.records_in - before;
        if (processed > 0) {
            if (shard.metrics_registry) |m| m.processing.recordProcessed(processed);
            const dur: u64 = @intCast(@max(@as(i128, 0), @import("stdx").time.nanoTimestamp() - t0));
            pipe.last_read_count = @intCast(@min(processed, std.math.maxInt(u32)));
            pipe.tick_ns_last = dur;
            pipe.tick_ns_max = @max(pipe.tick_ns_max, dur);
            pipe.tick_ns_sum += dur;
            pipe.tick_count += 1;
        }
    }

    /// A page is about to be read: the next of its poll, or a new poll's
    /// first.
    fn startPoll(pipe: *PipelineState, now_ms: i64) void {
        if (!pipe.more) {
            pipe.last_poll_ms = now_ms;
            pipe.poll_left = pipe.batch_size;
        }
        pipe.more = false;
        pipe.page_limit = @min(pipe.poll_left, switch (pipe.source_kind) {
            .ts => source_page.TS_PAGE_POINTS,
            .stream => channels_mod.MAX_SENDS,
        });
    }

    /// `d` has a place: its page asked for.
    fn askTurn(self: *ProcessingHandler, shard: *Shard, d: *const Due, now_ms: i64) void {
        const pipe = d.pipe;
        startPoll(pipe, now_ms);
        if (!self.askSource(d.key, pipe, shard, d.owner, pipe.page_limit)) {
            // That shard's inbox is full, or no memory: soon again, whatever
            // the poll interval, but not every tick. So for all that would
            // ask it, or a thousand would each try and look through them all.
            pipe.more = true;
            for (self.due.items) |*o| if (o.owner == d.owner and o.asks(shard.id) and !o.pipe.hasPlace()) {
                o.asked = true;
                o.pipe.stalled_ms = now_ms;
                o.pipe.stall_wait_ms = @max(o.pipe.stall_wait_ms, MEMORY_STALL_MS);
            };
            return;
        }
        self.tookPlace(pipe, d.owner);
    }

    fn tookPlace(self: *ProcessingHandler, pipe: *PipelineState, owner: u16) void {
        pipe.read_probe = self.late_shards.isSet(owner);
        if (!pipe.read_probe) pipe.page_num = self.turns.turnTook(pipe.ns, .page);
    }

    /// The pipeline's read, or the page it brought, is over: its place is
    /// free, and a page still to come finds no read to answer.
    fn endRead(self: *ProcessingHandler, pipe: *PipelineState) void {
        if (pipe.kept.len > 0) self.allocator.free(pipe.kept);
        pipe.kept = &.{};
        pipe.read_seq = 0;
        pipe.read_probe = false;
    }

    /// The read given up before its page was run: asked for again as soon as
    /// the pipeline may, from the same cursor, not at its next poll.
    fn dropRead(self: *ProcessingHandler, pipe: *PipelineState) void {
        self.endRead(pipe);
        pipe.more = true;
    }

    /// No page by its deadline: the shard is late, and the poll goes on with
    /// its next read.
    fn readTimedOut(self: *ProcessingHandler, pipe: *PipelineState, owner: u16, now_ms: i64) void {
        self.late_shards.set(owner);
        self.dropRead(pipe);
        if (pipe.silent_since_ms == NEVER_MS) pipe.silent_since_ms = now_ms;
    }

    /// The pipeline's read is answered. Any answer says the shard isn't
    /// silent; only one in time says it isn't late, or one that always takes
    /// a little too long would slow everybody again.
    fn answered(self: *ProcessingHandler, pipe: *PipelineState, owner: u16, now_ms: i64) void {
        pipe.silent_since_ms = NEVER_MS;
        if (now_ms - pipe.read_sent_ms < READ_DEADLINE_MS) self.late_shards.unset(owner);
        pipe.read_seq = 0;
    }

    /// This node no longer runs its pipelines (it stopped leading, or its
    /// shard halted): what it reported of them, their waits and the
    /// records it skipped, is its next leader's to say. Forgotten, and out
    /// of the node's gauges.
    pub fn stopLeading(self: *ProcessingHandler, shard: *Shard) void {
        self.noteWaitingNamespace(shard, 0);
        self.reported = false;
        // A follower runs no pipelines and keeps no runs: what it would
        // need, it rebuilds from the jobs family if it leads again.
        if (self.runs.count() == 0 and self.pipelines.count() == 0) return;
        self.dropRuns();
    }

    /// While this node leads, its runs and pipelines match `processing.job`:
    /// a running job gets a run, its pipelines built from its definition;
    /// one stopped, cancelled or removed loses them. Looked at again only
    /// when the family changed or the term did.
    pub fn reconcileAt(self: *ProcessingHandler, term: u64) void {
        const st = self.store orelse return;
        const fam = st.family(sinks_machine.JobFam.ID);
        // A run held for want of memory is built again, a second after.
        const now = self.mono_ms();
        const retry = self.short_runs and now -| self.short_at_ms >= SHORT_RETRY_MS;
        if (fam.commits == self.runs_commits and term == self.runs_term and !retry) return;
        self.runs_commits = fam.commits;
        self.runs_term = term;
        // Timed from when a run first went short, or was last tried: jobs
        // changing more often than the wait don't put the retry off.
        const was_short = self.short_runs;
        self.short_runs = false;
        if (retry) self.short_at_ms = now;
        const read: view_mod.ReadView = .{ .store = st };
        // Removing invalidates the iterator: look again after each one.
        outer: while (true) {
            var it = self.runs.iterator();
            while (it.next()) |e| {
                const j = sinks_machine.jobOf(read, e.value_ptr.ns_id, e.key_ptr.*);
                if (j != null and sinks_machine.statusOf(j.?) == .running and !(retry and e.value_ptr.short)) continue;
                const key = e.key_ptr.*;
                var run = e.value_ptr.*;
                self.dropPipelines(key);
                _ = self.runs.remove(key);
                self.freeRun(key, &run);
                continue :outer;
            }
            break;
        }
        var failed: u64 = 0;
        var held: u64 = 0;
        var it = read.range(sinks_machine.JobFam, "");
        while (it.next() catch null) |item| {
            if (item.key.len <= 4) continue;
            const j = item.value.v;
            const status = sinks_machine.statusOf(j);
            if (status == .failed) failed += 1;
            if (status != .running) continue;
            const ns: NamespaceId = .of(std.mem.readInt(u32, item.key[0..4], .big));
            const id = item.key[4..];
            const run = self.runs.getPtr(id) orelse self.startRun(ns, id, j) orelse {
                self.short_runs = true;
                continue;
            };
            if (run.short) self.short_runs = true;
            if (run.held) held += 1;
            if (run.failure_owned.len > 0) failed += 1;
        }
        self.failed_jobs = failed;
        self.held_jobs = held;
        if (self.short_runs and !was_short) self.short_at_ms = now;
    }

    /// A run for running job `id`, its pipelines built from its definition
    /// here; one that won't build is held or failed, on this node only.
    /// Null only out of memory for the run itself: tried again at the next
    /// change.
    fn startRun(self: *ProcessingHandler, ns: NamespaceId, id: []const u8, j: sinks_machine.Job.Value) ?*JobRun {
        const key = self.allocator.dupe(u8, id) catch return null;
        self.runs.put(key, .{ .ns_id = ns }) catch {
            self.allocator.free(key);
            return null;
        };
        const run = self.runs.getPtr(key).?;
        var diag: parser.Diagnostic = .{};
        var def = parser.parseJobDefinitionWithNamespace(self.allocator, j.yaml, j.home, &diag) catch |err| {
            if (err == error.OutOfMemory) {
                self.holdJob(key, run, "its definition couldn't be parsed: out of memory");
                run.short = true;
            } else self.failRun(key, run, diag.message());
            return run;
        };
        defer def.deinit(self.allocator);
        var why_buf: [256]u8 = undefined;
        if (self.startPipelines(key, &def, &why_buf)) |refused| switch (refused) {
            .failed => |why| self.failRun(key, run, why),
            .held => |why| self.holdJob(key, run, why),
            .short => |why| {
                self.holdJob(key, run, why);
                run.short = true;
            },
        };
        return run;
    }

    /// Pipelines here waiting for a sink's namespace, into the node's gauge.
    fn noteWaitingNamespace(self: *ProcessingHandler, shard: *Shard, now: usize) void {
        if (now == self.waiting_ns) return;
        if (shard.metrics_registry) |m| m.processing.moveWaitingNamespace(self.waiting_ns, now);
        self.waiting_ns = now;
    }

    /// Its logged cursor, as its last applied batch left it: the `from` its
    /// next batch names, and where it reads from unless it read past it
    /// in this term. Forgets the batch in flight: a lost one never applies,
    /// and an applied one is already in the cursor.
    fn loadCursor(self: *ProcessingHandler, shard: *Shard, ns: NamespaceId, pipeline_key: []const u8, pipe: *PipelineState) void {
        const at = sinks_machine.cursorOf(.{ .store = &shard.defaultPartition().store }, ns, pipeline_key);
        pipe.from = at;
        pipe.batch_index = 0;
        // Read ahead in this term: it reads on from there, and its next
        // batch covers what it read.
        if (pipe.ahead and pipe.ahead_term == shard.raft_node.current_term) return;
        self.rewindTo(pipe, at);
    }

    /// Where it reads next.
    fn readAt(pipe: *const PipelineState) sinks_machine.At {
        return switch (pipe.source_kind) {
            .stream => .{ .made = pipe.stream_made, .a = pipe.stream_cursor_ts, .b = pipe.stream_cursor_seq },
            .ts => .{ .a = pipe.ts_cursor.ns, .b = pipe.ts_cursor.ual },
        };
    }

    /// A stream source's stream as it is now, made at `made`. One made
    /// since its cursor was read (deleted and made again) is read from its
    /// start: its records can number below the old cursor. The read is
    /// then ahead of the logged cursor, which its next batch moves into
    /// the new stream. True if it moved the read. A read still at the
    /// start has nothing to undo, so it only takes the stream's `made`:
    /// a new pipeline's cursor names no stream yet. A stream made before
    /// the one read is a copy that hasn't applied the remake (stamps only
    /// rise): neither taken nor rewound to, and nothing in it is read.
    fn meetStream(self: *ProcessingHandler, shard: *Shard, pipe: *PipelineState, made: u64) Meet {
        if (pipe.source_kind == .stream and made < pipe.stream_made) return .older;
        pipe.older_since_ms = NEVER_MS;
        if (pipe.source_kind != .stream or made == pipe.stream_made) return .same;
        if (pipe.stream_cursor_ts == 0 and pipe.stream_cursor_seq == 0) {
            pipe.stream_made = made;
            return .same;
        }
        self.rewindTo(pipe, .{ .made = made });
        pipe.ahead = true;
        pipe.ahead_term = shard.raft_node.current_term;
        return .rewound;
    }

    const Meet = enum { same, rewound, older };

    /// A source stream found older than the one read, on shard `owner`:
    /// said in the job's status, counted as a held tick and logged.
    fn olderStream(self: *ProcessingHandler, shard: *Shard, pipe: *PipelineState, owner: u16) void {
        pipe.wait = .{ .older = .{ .stream = pipe.src_stream, .shard = owner } };
        if (pipe.older_since_ms == NEVER_MS) pipe.older_since_ms = self.nowMs();
        pipe.held_since_ms = pipe.older_since_ms;
        self.reported = true;
        self.noteWait(shard.metrics_registry, pipe, true);
    }

    /// The latest time a TS source's read reaches, on the shard holding
    /// its field: `behind` short of the field's newest point, or every
    /// point when `behind` is 0 or the field has no series.
    pub fn throughFor(f: ?ts_machine.FieldValue, behind: u64) u64 {
        if (behind == 0) return std.math.maxInt(u64);
        const v = f orelse return std.math.maxInt(u64);
        return v.newest_ns -| behind;
    }

    /// Tick a TS source pipeline: read points, apply operators, write to sinks.
    /// It reads in time order, so a point written with a time behind its
    /// cursor (late, or from a writer whose clock lags) is never read.
    fn tickTsSource(self: *ProcessingHandler, pipeline_key: []const u8, pipe: *PipelineState, shard: *Shard, job_ns: NamespaceId) void {
        var points: [source_page.TS_PAGE_POINTS]TsPoint = undefined;
        const ns = shard.namespaceId(pipe.src_namespace);
        const now = self.mono_ms();
        const f = shard.ts_handler.ts.fieldRecord(ns, pipe.src_measurement, pipe.src_field);
        pipe.noteWrites(if (f) |v| v.writes else null, now);
        if (pipe.lateEdge()) |e| pipe.late_points = if (f) |v| v.late[e] else 0;
        const n = source_page.readTsPage(shard.ts_handler.ts, ns, pipe.src_measurement, pipe.src_field, pipe.src_tag_hash, pipe.ts_cursor, throughFor(f, pipe.holdBackNs(now)), pipe.page_limit, &points) catch return self.noteMemoryStall(pipe, "its next points");
        self.processTsPage(pipeline_key, pipe, shard, job_ns, points[0..n]);
    }

    /// A page of a TS source, read here or sent by the shard that owns it,
    /// in (time, position) order after the cursor. Its points' writes go in
    /// one batch, as many whole points as fit.
    fn processTsPage(self: *ProcessingHandler, pipeline_key: []const u8, pipe: *PipelineState, shard: *Shard, job_ns: NamespaceId, points: []const TsPoint) void {
        const batch = self.beginBatch(pipe) orelse return self.noteMemoryStall(pipe, "its next batch");
        // Where the batch moves the cursor, when it ends before a record
        // its operators ran on; else where the read reached.
        var to: ?sinks_machine.At = null;
        var taken: u32 = 0;
        // One point at a time: its JSON and what its chain allocates are
        // freed once its outputs are written.
        var mem: RecordMemory = undefined;
        mem.init(self.chain_backing orelse shard.allocator, self.record_limits);
        defer mem.deinit();
        if (points.len == 0) pipe.passStall();
        self.tick_work +|= record_memory.STEP * points.len;
        var stopped = false;
        for (points, 0..) |pt, i| {
            // The tick's work is done: the rest is read again next tick.
            if (i > 0 and self.tick_work >= self.tick_limit) {
                stopped = true;
                break;
            }
            mem.begin();
            // Format TS point as JSON record. Short of memory, the batch
            // stops here, the point still ahead of the cursor.
            const ts_ms: i64 = @intCast(pt.timestamp_ns / 1_000_000);
            var ab: [48]u8 = undefined;
            const at = std.fmt.bufPrint(&ab, "point {d}/{d}", .{ pt.timestamp_ns, pt.ual }) catch "a point";
            const json = tsPointJson(mem.outputs.allocator(), pipe.src_measurement, pipe.src_field, pt.value, ts_ms, pt.tags) catch {
                // Its first allocation, a few KB: only the node is short, or
                // the point would be read again for ever.
                std.debug.assert(mem.meter.past == null);
                batch.full = true;
                self.noteMemoryStall(pipe, at);
                break;
            };
            const before = readAt(pipe);
            const ended = self.runRecord(batch, pipe, shard, &mem, at, .{ .value = json, .time_ms = ts_ms, .point = pt });
            if (ended == .cut) break;
            if (ended == .carried) to = before;
            pipe.ts_cursor = .{ .ns = pt.timestamp_ns, .ual = pt.ual };
            // Event-time watermark = highest source point timestamp seen.
            if (ts_ms > pipe.watermark_ms) pipe.watermark_ms = ts_ms;
            // The batch covers it unless it waits to lead the next.
            if (ended != .carried) batch.records += 1;
            pipe.records_in += 1;
            taken += 1;
            if (ended == .carried) break;
        }
        self.notePage(pipe, batch, taken, stopped or (points.len > 0 and points.len >= pipe.page_limit));
        self.proposeBatch(shard, job_ns, pipeline_key, pipe, batch, to orelse readAt(pipe));
    }

    /// Tick a stream source pipeline: read payloads from stream, apply operators, write to sink.
    fn tickStreamSource(self: *ProcessingHandler, pipeline_key: []const u8, pipe: *PipelineState, shard: *Shard, job_ns: NamespaceId) void {
        if (shard.stream_handler.madeAt(shard.namespaceId(pipe.src_namespace), pipe.src_stream)) |made|
            if (self.meetStream(shard, pipe, made) == .older) return self.olderStream(shard, pipe, shard.id);
        const cursor = StreamID{ .timestamp_ms = pipe.stream_cursor_ts, .sequence = pipe.stream_cursor_seq };
        const result = shard.stream_handler.readPayloadsForStream(pipe.src_stream, pipe.src_namespace, cursor, pipe.page_limit);
        defer result.deinit(shard.stream_handler.allocator);
        if (result.short == .memory) return self.noteMemoryStall(pipe, "its next records");
        self.processStreamPage(pipeline_key, pipe, shard, job_ns, result.payloads, result.ids, result.last_id, result.more, result.short == .disk);
    }

    /// A page of a stream source read from the pipeline's cursor, here or
    /// sent by the shard that owns it: `last_id` is where the read reached.
    /// Its records' writes go in one batch, as many whole records as fit.
    /// `on_disk`: it stopped at an append still being read back.
    fn processStreamPage(self: *ProcessingHandler, pipeline_key: []const u8, pipe: *PipelineState, shard: *Shard, job_ns: NamespaceId, payloads: []const []const u8, ids: []const StreamID, last_id: StreamID, source_more: bool, on_disk: bool) void {
        const batch = self.beginBatch(pipe) orelse return self.noteMemoryStall(pipe, "its next batch");
        var to: ?sinks_machine.At = null;
        var taken: u32 = 0;
        // One payload's chain at a time: what it allocates is freed once its
        // outputs are written.
        var mem: RecordMemory = undefined;
        mem.init(self.chain_backing orelse shard.allocator, self.record_limits);
        defer mem.deinit();
        var all = true;
        // Nothing left to be short of memory for.
        if (payloads.len == 0 and !on_disk) pipe.passStall();
        for (payloads) |p| self.tick_work +|= record_memory.STEP + p.len;
        var stopped = false;
        for (payloads, ids, 0..) |payload, id, i| {
            // The tick's work is done: the rest is read again next tick, so
            // the cursor stays at the last record taken.
            if (i > 0 and self.tick_work >= self.tick_limit) {
                all = false;
                stopped = true;
                break;
            }
            mem.begin();
            var ab: [48]u8 = undefined;
            const at = std.fmt.bufPrint(&ab, "record {d}-{d}", .{ id.timestamp_ms, id.sequence }) catch "a record";
            const before = readAt(pipe);
            const ended = self.runRecord(batch, pipe, shard, &mem, at, .{ .value = payload, .time_ms = @import("stdx").time.milliTimestamp() });
            if (ended == .cut) {
                all = false;
                break;
            }
            if (ended == .carried) to = before;
            pipe.stream_cursor_ts = id.timestamp_ms;
            pipe.stream_cursor_seq = id.sequence;
            // The batch covers it unless it waits to lead the next.
            if (ended != .carried) batch.records += 1;
            pipe.records_in += 1;
            taken += 1;
            if (ended == .carried) {
                all = false;
                break;
            }
        }
        // Every record taken: the cursor goes where the read reached, past
        // appends that couldn't be read (the stream handler logged them),
        // so the source doesn't stall on them.
        if (all) {
            pipe.stream_cursor_ts = last_id.timestamp_ms;
            pipe.stream_cursor_seq = last_id.sequence;
        }
        self.notePage(pipe, batch, taken, stopped or source_more);
        self.proposeBatch(shard, job_ns, pipeline_key, pipe, batch, to orelse readAt(pipe));
    }

    /// A page taken: its `taken` records count against the poll's
    /// `batch_size`. While the page filled its batch, or the source holds
    /// more past it, and the poll has records left, the next page is read
    /// once this batch applies: one page a tick (`PAGES_PER_TICK`). A
    /// stream page is whole appends, so its length says nothing of the
    /// stream's end; the read says (`source_more`).
    ///
    /// A poll that spends its whole `batch_size` with the source holding
    /// more waits the poll interval from this, its last page: a poll that
    /// outlasts the interval would otherwise be due at once, and a backlog
    /// would drain with no wait between polls. A poll that reaches the
    /// source's end is due an interval from its start, as before.
    fn notePage(self: *ProcessingHandler, pipe: *PipelineState, batch: *const Batch, taken: u32, source_more: bool) void {
        pipe.poll_left -|= taken;
        // More waits only after a page that took something: one cut before
        // its first record (short of memory) tries again at the next poll.
        // So does a page of appends none of which could be read (taken 0,
        // the cursor past them): the safe direction, a poll's wait.
        const left = batch.full or source_more;
        pipe.more = taken > 0 and pipe.poll_left > 0 and left;
        if (taken > 0 and pipe.poll_left == 0 and left) pipe.last_poll_ms = self.nowMs();
    }

    /// Most a read of another shard's source waits for its page before it
    /// is asked again: the answer may have found an inbox full. A probe of a
    /// shard that is late waits longer: one that always takes a little over
    /// the deadline would otherwise never give its pipelines a page.
    const READ_DEADLINE_MS: i64 = 5_000;
    const PROBE_DEADLINE_MS: i64 = 10_000;

    /// A source another shard owns: ask that shard for a page from the
    /// cursor, at most one at a time. The page is kept when it comes
    /// (`takeSourcePage`) and run at the pipeline's turn; until then it reads
    /// nothing more. False when it couldn't be asked.
    fn askSource(self: *ProcessingHandler, pipeline_key: []const u8, pipe: *PipelineState, shard: *Shard, owner: u16, limit: usize) bool {
        const raft = shard.raft_node;
        std.debug.assert(!pipe.hasPlace());
        const kind: source_page.Kind = switch (pipe.source_kind) {
            .stream => .stream,
            .ts => .ts,
        };
        const from_a: u64, const from_b: u64 = switch (pipe.source_kind) {
            .stream => .{ pipe.stream_cursor_ts, pipe.stream_cursor_seq },
            .ts => .{ pipe.ts_cursor.ns, pipe.ts_cursor.ual },
        };
        const seq = pipe.next_read_seq + 1;
        const bytes = (source_page.Read{
            .term = raft.current_term,
            .seq = seq,
            .kind = kind,
            .asker = .pipeline,
            .key = pipeline_key,
            .namespace = pipe.src_namespace,
            .source = if (kind == .stream) pipe.src_stream else pipe.src_measurement,
            .field = pipe.src_field,
            .tag_hash = pipe.src_tag_hash,
            .from_a = from_a,
            .from_b = from_b,
            .limit = @intCast(limit),
            .behind_ns = if (kind == .ts) @as(u64, pipe.lateness_ms) * std.time.ns_per_ms else 0,
            .idle_at = if (kind == .ts) pipe.idleAt(self.mono_ms()) else 0,
        }).encode(shard.allocator) orelse return false;
        if (!shard.peer_mailboxes.?[owner].inbox.send(.{ .tag = .source_read, .src_shard = @intCast(shard.id), .payload_len = @intCast(bytes.len), .payload_ptr = bytes.ptr })) {
            shard.allocator.free(bytes);
            return false;
        }
        pipe.next_read_seq = seq;
        pipe.read_seq = seq;
        pipe.read_term = raft.current_term;
        pipe.read_sent_ms = self.nowMs();
        return true;
    }

    /// Another shard's pipeline or stream trigger asks for a page of a
    /// source this shard owns: read here, on this shard's thread, as a
    /// client's read is (applied data only, nothing logged), and sent back.
    /// A shard that doesn't serve its clients' reads now answers so, and
    /// reads nothing. An answer that finds the asker's inbox full is
    /// dropped; the asker asks again.
    pub fn answerSourceRead(shard: *Shard, to: u16, bytes: []const u8) void {
        const r = source_page.Read.decode(bytes) orelse return;
        const mailboxes = shard.peer_mailboxes orelse return;
        if (to >= mailboxes.len) return;
        var b: source_page.Page.Builder = .{};
        defer b.deinit(shard.allocator);
        const page = (if (shard.servesAsks()) buildSourcePage(shard, r, &b) else refusedPage(shard, r, &b, .not_ready)) catch blk: {
            // Without the page there may be memory to say so.
            b.deinit(shard.allocator);
            b = .{};
            break :blk refusedPage(shard, r, &b, .no_memory) catch return;
        };
        if (!mailboxes[to].inbox.send(.{ .tag = .source_page, .src_shard = @intCast(shard.id), .payload_len = @intCast(page.len), .payload_ptr = page.ptr }))
            shard.allocator.free(page);
    }

    /// A page that reads nothing: `status` says why, and the asker's
    /// cursor stays where it asked from.
    fn refusedPage(shard: *Shard, r: source_page.Read, b: *source_page.Page.Builder, status: source_page.Status) ![]u8 {
        b.status = status;
        try b.begin(shard.allocator, r);
        return b.finish(shard.allocator, r.from_a, r.from_b, 0);
    }

    fn buildSourcePage(shard: *Shard, r: source_page.Read, b: *source_page.Page.Builder) ![]u8 {
        switch (r.kind) {
            .stream => {
                const sh = shard.stream_handler;
                const ns = shard.namespaceId(r.namespace);
                b.made_ns = sh.madeAt(ns, r.source) orelse return refusedPage(shard, r, b, .no_stream);
                b.ns = ns.int();
                try b.begin(shard.allocator, r);
                const from: StreamID = .{ .timestamp_ms = r.from_a, .sequence = r.from_b };
                // A read that stops before an append being read back from
                // disk reaches only past what it read or couldn't: asked
                // again, the append is there.
                const result = sh.readPayloadsForStream(r.source, r.namespace, from, r.limit);
                defer result.deinit(sh.allocator);
                if (result.short == .memory) return error.OutOfMemory;
                b.more = result.more;
                b.on_disk = result.short == .disk;
                var last = result.last_id;
                for (result.payloads, result.ids, 0..) |whole, id, i| {
                    const p = if (r.asker == .trigger) whole[0..@min(whole.len, source_page.TRIGGER_EVENT_MAX)] else whole;
                    if (r.asker == .trigger and i > 0 and b.bytes() + source_page.RECORD_HEAD + p.len > source_page.TRIGGER_PAGE_BYTES) {
                        last = result.ids[i - 1];
                        b.more = true;
                        break;
                    }
                    try b.record(shard.allocator, id.timestamp_ms, id.sequence, p);
                }
                return b.finish(shard.allocator, last.timestamp_ms, last.sequence, 0);
            },
            .ts => {
                try b.begin(shard.allocator, r);
                var points: [source_page.TS_PAGE_POINTS]TsPoint = undefined;
                const ns = shard.namespaceId(r.namespace);
                const f = shard.ts_handler.ts.fieldRecord(ns, r.source, r.field);
                // The asker judged the field idle at a write count; a write
                // since, which it hasn't seen, holds the window again.
                const idle = r.idle_at != 0 and f != null and f.?.writes == r.idle_at;
                const n = try source_page.readTsPage(shard.ts_handler.ts, ns, r.source, r.field, r.tag_hash, .{ .ns = r.from_a, .ual = r.from_b }, throughFor(f, if (idle) 0 else r.behind_ns), r.limit, &points);
                for (points[0..n]) |p| try b.point(shard.allocator, p);
                const late = if (f) |v| if (ts_machine.lateEdgeFor(r.behind_ns)) |e| v.late[e] else 0 else 0;
                return b.finish(shard.allocator, if (f) |v| v.newest_ns else 0, if (f) |v| v.writes else 0, late);
            },
        }
    }

    /// A page another shard sent for a pipeline here: kept for that
    /// pipeline's turn if it answers its read in flight, dropped otherwise.
    /// Run as it came, pages would take the thread ahead of every pipeline
    /// that reads here. The caller frees the bytes.
    pub fn takeSourcePage(self: *ProcessingHandler, shard: *Shard, bytes: []const u8) void {
        const page = source_page.Page.decode(bytes) orelse return;
        const entry = self.pipelines.getEntry(page.key) orelse return;
        const pipe = entry.value_ptr;
        if (pipe.read_seq != page.seq or pipe.read_term != page.term) return;
        const now = self.nowMs();
        const owner = self.sourceOwner(shard, pipe);
        // Too late, though no tick has said so yet.
        if (pipe.readExpired(now)) return self.readTimedOut(pipe, owner, now);
        self.answered(pipe, owner, now);
        // The owner read nothing: the cursor stays, and the next poll asks
        // again from it.
        if (page.status != .ok and page.status != .no_memory) return self.endRead(pipe);
        if (page.status == .ok) {
            pipe.kept = self.allocator.dupe(u8, bytes) catch &.{};
            if (pipe.kept.len > 0) return;
        }
        // No memory for it, there or here.
        self.endRead(pipe);
        self.ticking_job = jobOfKey(entry.key_ptr.*);
        defer self.ticking_job = "";
        self.shortForPage(pipe);
    }

    /// The page kept for `d`, at its turn, and its place free after, whatever
    /// became of it. This node leads in the term it was asked in and the
    /// pipeline may write, as the tick found; the page is dropped if the
    /// cursor isn't where its read began any more.
    fn runKeptPage(self: *ProcessingHandler, shard: *Shard, d: *const Due) void {
        const pipeline_key = d.key;
        const pipe = d.pipe;
        const ns = pipe.ns;
        defer self.endRead(pipe);
        const page = source_page.Page.decode(pipe.kept) orelse return;
        // A batch applied since the read was asked moved the cursor: read
        // again from there.
        const read = readAt(pipe);
        if (read.a != page.from_a or read.b != page.from_b) {
            pipe.more = true;
            return;
        }
        switch (pipe.source_kind) {
            .stream => {
                if (page.kind != .stream) return;
                switch (self.meetStream(shard, pipe, page.made_ns)) {
                    .same => {},
                    // Read in a stream made since: asked again, from its start.
                    .rewound => {
                        pipe.more = true;
                        return;
                    },
                    // From a copy that hasn't applied the remake: asked again.
                    .older => return self.olderStream(shard, pipe, d.owner),
                }
                const recs = shard.allocator.alloc(source_page.Page.Record, page.count) catch return self.shortForPage(pipe);
                defer shard.allocator.free(recs);
                const got = page.records(recs) orelse return;
                const payloads = shard.allocator.alloc([]const u8, got.len) catch return self.shortForPage(pipe);
                defer shard.allocator.free(payloads);
                const ids = shard.allocator.alloc(StreamID, got.len) catch return self.shortForPage(pipe);
                defer shard.allocator.free(ids);
                for (got, payloads, ids) |rec, *p, *id| {
                    p.* = rec.payload;
                    id.* = .{ .timestamp_ms = rec.ms, .sequence = rec.seq };
                }
                self.processStreamPage(pipeline_key, pipe, shard, ns, payloads, ids, .{ .timestamp_ms = page.last_a, .sequence = page.last_b }, page.more, page.on_disk);
            },
            .ts => {
                if (page.kind != .ts) return;
                var points: [source_page.TS_PAGE_POINTS]TsPoint = undefined;
                const got = page.points(&points) orelse return;
                pipe.noteWrites(if (page.last_b != 0) page.last_b else null, self.mono_ms());
                pipe.late_points = page.late;
                self.processTsPage(pipeline_key, pipe, shard, ns, got);
            },
        }
    }

    /// No memory to read the page kept: asked for again after a wait.
    fn shortForPage(self: *ProcessingHandler, pipe: *PipelineState) void {
        pipe.more = true;
        self.noteMemoryStall(pipe, "its next page");
    }

    /// At most this often a pipeline logs a cursor move with no writes: records
    /// its operators emitted nothing for, or appends that couldn't be
    /// read. Until then it reads on, ahead of its logged cursor.
    const IDLE_BATCH_MS: u64 = 1000;

    /// The sink batch a page builds: its writes as channel messages. Each
    /// record's writes are built apart first (`r`), then go in whole, wait
    /// for the next batch, or are skipped whole. Its buffers are the
    /// handler's, allocated once.
    const Batch = struct {
        w: schema.Writer,
        /// The record being added: its writes, how many, and their bytes;
        /// `over` once they pass what one entry carries.
        r: schema.Writer,
        n: u32 = 0,
        bytes: usize = 0,
        rec_n: u32 = 0,
        rec_bytes: usize = 0,
        /// The source records the batch covers.
        records: u32 = 0,
        over: bool = false,
        /// What the record's sinks made of it, noted once it is known what
        /// becomes of it: a record short of memory runs again, and would be
        /// counted again. How many of the operators' outputs reached the
        /// sinks, how many sink writes were dropped, and the last one's sink
        /// and reason.
        rec_outputs: u32 = 0,
        rec_drops: u32 = 0,
        last_drop: [160]u8 = undefined,
        last_drop_len: usize = 0,
        /// The batch took no more records: the next one is the next batch's.
        full: bool = false,

        fn beginRecord(b: *Batch) void {
            b.r.pos = 0;
            b.rec_n = 0;
            b.rec_bytes = 0;
            b.rec_outputs = 0;
            b.rec_drops = 0;
            b.over = false;
        }

        /// A write of the record's a sink refuses: the record is lost to it.
        fn drop(b: *Batch, kind: []const u8, target: []const u8, why: []const u8) void {
            b.rec_drops += 1;
            const text = std.fmt.bufPrint(&b.last_drop, "{s} sink '{s}': {s}", .{ kind, target, why }) catch null;
            b.last_drop_len = if (text) |t| t.len else b.last_drop.len;
        }

        fn lastDrop(b: *const Batch) []const u8 {
            return b.last_drop[0..b.last_drop_len];
        }

        /// Adds one of the record's writes.
        fn add(b: *Batch, built: sink_payload.Built) void {
            if (b.over) return;
            if (b.rec_n + 1 > channels_mod.MAX_SENDS or b.rec_bytes + built.payload.len > channels_mod.MAX_SEND_BYTES) {
                b.over = true;
                return;
            }
            pe.SinkMessage.encode(&b.r, .{ .slot = built.slot, .entry_type = @backingInt(built.entry_type), .flags = Flags.SINK, .ns = built.ns.int(), .payload = built.payload }) catch {
                b.over = true;
                return;
            };
            b.rec_n += 1;
            b.rec_bytes += built.payload.len;
        }

        /// Whether the record's writes fit beside those in the batch.
        fn fits(b: *const Batch) bool {
            return b.n + b.rec_n <= channels_mod.MAX_SENDS and b.bytes + b.rec_bytes <= channels_mod.MAX_SEND_BYTES and b.r.pos <= b.w.buf.len - b.w.pos;
        }

        fn take(b: *Batch) void {
            @memcpy(b.w.buf[b.w.pos..][0..b.r.pos], b.r.buf[0..b.r.pos]);
            b.w.pos += b.r.pos;
            b.n += b.rec_n;
            b.bytes += b.rec_bytes;
        }
    };

    /// Room in a batch's message list beside its other fields.
    const BATCH_MESSAGES_MAX = pe.Messages.byte_bound.?;

    /// A new batch over the handler's buffers, or null out of memory:
    /// the tick reads nothing, its cursor where it was.
    fn beginBatch(self: *ProcessingHandler, pipe: *PipelineState) ?*Batch {
        if (self.rec_buf.len == 0) self.rec_buf = self.allocator.alloc(u8, BATCH_MESSAGES_MAX) catch return null;
        if (self.stored_buf.len == 0) self.stored_buf = self.allocator.alloc(u8, sink_payload.MAX_PAYLOAD) catch return null;
        if (self.batch_buf.len == 0) {
            self.batch_buf = self.allocator.alloc(u8, BATCH_MESSAGES_MAX) catch return null;
            self.entry_buf = self.allocator.alloc(u8, limits.MAX_LOG_ENTRY_PAYLOAD) catch {
                self.allocator.free(self.batch_buf);
                self.batch_buf = &.{};
                return null;
            };
            self.msg_buf = self.allocator.alloc(u8, sink_payload.MAX_PAYLOAD) catch {
                self.allocator.free(self.batch_buf);
                self.allocator.free(self.entry_buf);
                self.batch_buf = &.{};
                self.entry_buf = &.{};
                return null;
            };
        }
        self.batch = .{ .w = .{ .buf = self.batch_buf }, .r = .{ .buf = self.rec_buf } };
        // A record cut from the last batch, its operators run: its writes
        // lead this one. They fit alone.
        if (pipe.carry_n > 0) {
            const c = pipe.carry.items;
            @memcpy(self.batch_buf[0..c.len], c);
            self.batch.w.pos = c.len;
            self.batch.n = pipe.carry_n;
            self.batch.bytes = pipe.carry_bytes;
            // The record they are for: this batch's cursor passes it.
            self.batch.records = 1;
            // Freed, not kept: up to an entry's worth for each pipeline.
            pipe.carry.clearAndFree(self.allocator);
            pipe.carry_n = 0;
            pipe.carry_bytes = 0;
        }
        return &self.batch;
    }

    /// What became of the record just added.
    const Ended = enum {
        /// In the batch.
        kept,
        /// Its writes go in the next batch: this one ends before it.
        carried,
        /// Out of memory for it: the batch ends before it, and it is read
        /// again.
        cut,
        /// Skipped whole, counted, and the cursor goes past it.
        skipped,
    };

    /// A source record as its chain takes it. `point` is the point it was
    /// made of, for a TS source.
    const Input = struct { value: []const u8, time_ms: i64, point: ?TsPoint = null };

    /// One source record: through the operators, into its sinks' writes, and
    /// into the batch. `at` names it. What it makes of itself is counted once
    /// it is kept or skipped, not each time it is tried.
    fn runRecord(self: *ProcessingHandler, batch: *Batch, pipe: *PipelineState, shard: *Shard, mem: *RecordMemory, at: []const u8, in: Input) Ended {
        const metrics = shard.metrics_registry;
        // Whatever becomes of it.
        defer self.tick_work +|= mem.meter.work;
        batch.beginRecord();
        var skips: Skips = .{};
        const ended: Ended = self.takeRecord(batch, pipe, shard, mem, in, &skips) catch |err| switch (err) {
            error.OutOfMemory => blk: {
                // Short of memory the batch stops here, the record still
                // ahead of the cursor: not a record to skip.
                if (!mem.changed_state) {
                    batch.full = true;
                    self.noteMemoryStall(pipe, at);
                    return .cut;
                }
                // An aggregate had counted it: run again it would count twice.
                self.noteSkips(metrics, at, OOM_AFTER_STATE, 1);
                break :blk .skipped;
            },
            error.RecordTooLarge => blk: {
                var rb: [128]u8 = undefined;
                self.skipTooLarge(metrics, at, pastLimit(&rb, mem));
                break :blk .skipped;
            },
            error.WritesTooLarge => blk: {
                self.skipTooLarge(metrics, at, WRITES_TOO_LARGE);
                break :blk .skipped;
            },
            // A record the chain failed on is counted and skipped: passing it
            // through raw would write what the operators were there to
            // change.
            else => blk: {
                self.noteChainError(metrics, err);
                break :blk .skipped;
            },
        };
        pipe.passStall();
        if (ended != .skipped) {
            pipe.records_out += batch.rec_outputs;
            if (skips.n > 0) self.noteSkips(metrics, at, skips.why, skips.n);
            if (batch.rec_drops > 0) self.noteSinkDrops(metrics, batch.rec_drops, batch.lastDrop());
        }
        return ended;
    }

    fn takeRecord(self: *ProcessingHandler, batch: *Batch, pipe: *PipelineState, shard: *Shard, mem: *RecordMemory, in: Input, skips: *Skips) !Ended {
        if (try applyOperatorChain(pipe.operators, in.value, in.time_ms, mem, skips)) |records| {
            // A TS sink writes what the operators made of a point: its
            // record's `value`. Tags and time stay the point's, whatever the
            // record says.
            const reads_value = in.point != null and pipe.hasTsSink();
            for (records) |rec| {
                // Read here, and by no sink when its tags match none.
                mem.meter.step(rec.value.len) catch return error.RecordTooLarge;
                try self.writeOutput(batch, pipe, shard, &mem.meter, rec.key, rec.value, rec.tags, in.point, if (reads_value) outputValue(rec.value) else null);
                // Too large whatever the rest are: no more are built.
                if (batch.over) break;
            }
        } else try self.writeOutput(batch, pipe, shard, &mem.meter, "", in.value, 0, in.point, if (in.point) |p| p.value else null);
        return self.endRecord(batch, pipe);
    }

    /// The record just added: in the batch if its writes fit beside the
    /// rest. If they don't, the batch ends before it, and its writes, built
    /// already, wait in `pipe.carry` to lead the next, so its operators
    /// don't run on it twice. If they don't fit an entry even alone, it is
    /// refused.
    fn endRecord(self: *ProcessingHandler, batch: *Batch, pipe: *PipelineState) error{ OutOfMemory, WritesTooLarge }!Ended {
        if (batch.over) return error.WritesTooLarge;
        if (batch.fits()) {
            batch.take();
            return .kept;
        }
        try pipe.carry.ensureTotalCapacityPrecise(self.allocator, batch.r.pos);
        pipe.carry.appendSliceAssumeCapacity(batch.r.written());
        pipe.carry_n = batch.rec_n;
        pipe.carry_bytes = batch.rec_bytes;
        batch.full = true;
        return .carried;
    }

    const WRITES_TOO_LARGE = std.fmt.comptimePrint("its writes don't fit one entry (at most {d} writes and {d} bytes a record)", .{ channels_mod.MAX_SENDS, channels_mod.MAX_SEND_BYTES });

    /// Why a record passed what one may use.
    fn pastLimit(buf: []u8, mem: *const RecordMemory) []const u8 {
        var bb: [16]u8 = undefined;
        const counted = if (mem.changed_state) "; an aggregate had counted some of it" else "";
        return switch (mem.meter.past orelse .memory) {
            .memory => std.fmt.bufPrint(buf, "its operators needed more than {s} for this one record{s}", .{ channel_driver.bytesText(&bb, mem.meter.limits.bytes), counted }) catch "its operators needed more memory than one record may use",
            .work => std.fmt.bufPrint(buf, "its operators and sinks read more than {s} for this one record{s}", .{ channel_driver.bytesText(&bb, mem.meter.limits.work), counted }) catch "its operators and sinks read more than one record may cause",
        };
    }

    /// A record skipped whole for its size: counted, loudly, and the cursor
    /// moves past it.
    fn skipTooLarge(self: *ProcessingHandler, metrics: ?*MetricsRegistry, at: []const u8, why: []const u8) void {
        self.too_large += 1;
        if (metrics) |m| m.processing.recordTooLarge();
        self.noteDrop(metrics, at, why);
    }

    /// Proposes `batch` with the cursor it moves the pipeline to: its
    /// writes and its cursor apply together, once. One with no writes and
    /// the cursor where it was is nothing to log; one with no writes that
    /// moves it is logged at most once a second, and until then the
    /// pipeline reads on from where it is, ahead of its logged cursor, so
    /// its operators never run on a record twice in a term. A batch not
    /// logged (rare: it didn't encode, or the log refused it) is read
    /// again, its operators run on it again.
    fn proposeBatch(self: *ProcessingHandler, shard: *Shard, ns: NamespaceId, pipeline_key: []const u8, pipe: *PipelineState, batch: *Batch, to: sinks_machine.At) void {
        const term = shard.raft_node.current_term;
        const read = readAt(pipe);
        const moved = to.made != pipe.from.made or to.a != pipe.from.a or to.b != pipe.from.b;
        if (batch.n == 0 and !moved) return;
        const now = self.mono_ms();
        const records = pipe.unlogged_records +| batch.records;
        if (batch.n == 0 and now -| pipe.last_batch_ms < IDLE_BATCH_MS) {
            pipe.ahead = true;
            pipe.ahead_term = term;
            pipe.unlogged_records = records;
            return;
        }
        const entry = pe.SinkBatch.encodeInto(self.entry_buf, .{
            .ns = ns.int(),
            .pipeline = pipeline_key,
            .from_made = pipe.from.made,
            .from_a = pipe.from.a,
            .from_b = pipe.from.b,
            .to_made = to.made,
            .to_a = to.a,
            .to_b = to.b,
            .records = records,
            .messages = .{ .bytes = batch.w.written(), .count = batch.n },
        }) catch {
            log.err("job '{s}': a sink batch didn't encode; read again", .{self.ticking_job});
            pipe.more = false;
            return self.rewindTo(pipe, pipe.from);
        };
        // A job's batches take its namespace's share of the log's room, so
        // one job can't take every namespace's clients' room.
        shard.raft_node.charge_ns = ns.int();
        defer shard.raft_node.charge_ns = 0;
        const r = shard.raft_node.propose(.processing_sink_batch, Flags.NONE, entry) catch |err| {
            if (!shard.quietHalted(err)) log.warn("job '{s}': sink batch not proposed: {s}; read again", .{ self.ticking_job, @errorName(err) });
            // Read again at the next poll, not every tick while the log
            // refuses it (a halted shard's does for good).
            pipe.more = false;
            return self.rewindTo(pipe, pipe.from);
        };
        pipe.batch_index = r.index;
        pipe.batch_term = r.term;
        pipe.last_batch_ms = now;
        pipe.unlogged_records = 0;
        // Read past it: the record whose writes wait in `carry`.
        pipe.ahead = read.a != to.a or read.b != to.b;
        pipe.ahead_term = r.term;
        if (shard.metrics_registry) |m| m.processing.recordSinkBatch();
    }

    /// Back to where the pipeline's last applied batch left it: what it
    /// read since is read again, and its operators run on it again.
    fn rewindTo(self: *ProcessingHandler, pipe: *PipelineState, at: sinks_machine.At) void {
        pipe.ahead = false;
        // Read again from the logged cursor: counted again as they are.
        pipe.unlogged_records = 0;
        pipe.carry.clearAndFree(self.allocator);
        pipe.carry_n = 0;
        pipe.carry_bytes = 0;
        switch (pipe.source_kind) {
            .stream => {
                pipe.stream_made = at.made;
                pipe.stream_cursor_ts = at.a;
                pipe.stream_cursor_seq = at.b;
            },
            .ts => pipe.ts_cursor = .{ .ns = at.a, .ual = at.b },
        }
    }

    const OOM_AFTER_STATE = "short of memory after an aggregate had counted it: not run again, so it isn't counted twice";

    /// The records an operator skipped because it couldn't read them: how
    /// many, and the last one's reason.
    pub const Skips = struct {
        n: u32 = 0,
        why: []const u8 = "",
    };

    /// The operator chain over one input value: its output records, or
    /// null with no operators. Everything the chain allocates, the records
    /// and what they point at, is in `mem`, whose next `begin` frees it; a
    /// record may also point into `value`, which must live as long. A record
    /// an operator skips is counted in `skips`. One that needs more than
    /// `mem` gives a record is `RecordTooLarge`; `OutOfMemory` is the node's
    /// own shortage.
    pub fn applyOperatorChain(operators: []Operator, value: []const u8, event_time_ms: i64, mem: *RecordMemory, skips: *Skips) !?[]const ProcessingRecord {
        if (operators.len == 0) return null;
        var metrics = OperatorMetrics{};
        var ctx = OperatorContext{
            .collector = &mem.collector,
            .metrics = &metrics,
            .allocator = mem.outputs.allocator(),
            .working = mem.working.allocator(),
            .meter = &mem.meter,
            .current_processing_time_ms = @import("stdx").time.milliTimestamp(),
            .operator_name = "",
        };
        defer mem.changed_state = ctx.changed_state;
        try runOperator(operators[0], ProcessingRecord.fromValue(value, event_time_ms), mem, &ctx, skips);
        // Each operator takes the one before's output; what a staged record
        // points at stays, so one passed through, still pointing at it, stays
        // good. The list itself is freed: a chain of filters would otherwise
        // hold one for each.
        for (operators[1..]) |op| {
            var staged = mem.collector.records;
            mem.collector.records = .empty;
            defer staged.deinit(mem.collector.allocator);
            // Most operators pass on as many as they are given.
            mem.collector.expect(staged.items.len) catch |err| return if (mem.meter.past != null) error.RecordTooLarge else err;
            for (staged.items) |rec| try runOperator(op, rec, mem, &ctx, skips);
        }
        return mem.collector.records.items;
    }

    /// One record through one operator: one it skips is counted in `skips`
    /// and the chain goes on with the others.
    fn runOperator(op: Operator, rec: ProcessingRecord, mem: *RecordMemory, ctx: *OperatorContext, skips: *Skips) !void {
        defer mem.endCall();
        // The key too: one long key can be shared by thousands of records.
        const ran: anyerror!void = if (mem.meter.step(rec.value.len + rec.key.len)) |_| op.processElement(rec, ctx) else |err| err;
        // Asked whatever the operator made of it: an allocation refused must
        // not pass as a record it couldn't read.
        if (mem.meter.past != null) return error.RecordTooLarge;
        ran catch |err| switch (err) {
            error.RecordSkipped => {
                skips.n += 1;
                skips.why = ctx.skipped orelse "an operator skipped it";
                ctx.skipped = null;
            },
            else => return err,
        };
    }

    /// A pipeline that can't read, at a poll: counted, and logged once a
    /// pipeline has waited 30 s, at most every 30 s. One waiting for a
    /// namespace, or for its operators to be rebuilt, is logged when the
    /// wait begins.
    fn noteWait(self: *ProcessingHandler, metrics: ?*MetricsRegistry, pipe: *PipelineState, count: bool) void {
        const now = self.nowMs();
        if (count) {
            pipe.wait_counted_ms = now;
            if (metrics) |m| m.processing.recordHeldTick();
        }
        if (pipe.held_since_ms == NEVER_MS) pipe.held_since_ms = now;
        const held_for = now - pipe.held_since_ms;
        // Only an operator, or memory, ends these: said at once.
        const prompt = (pipe.wait == .namespace or pipe.wait == .operators or pipe.wait == .older) and held_for == 0;
        if (!prompt and held_for < HELD_WARN_MS) return;
        if (now - pipe.held_warn_ms < 30_000) return;
        pipe.held_warn_ms = now;
        var wb: [160]u8 = undefined;
        const what = waitText(pipe.wait, &wb);
        switch (pipe.wait) {
            .namespace => |ns| log.warn("job '{s}': {s}: sinks don't create namespaces; create it (flo namespace create {s})", .{ self.ticking_job, what, ns }),
            // Logged every 30 s while it holds: it reads nothing until
            // that shard applies the remake.
            .older => log.warn("job '{s}': {s}; it hasn't applied the stream's delete and remake. If it never does (an async_flush crash there lost them), the job reads nothing more: cancel it and submit it again", .{ self.ticking_job, what }),
            else => log.warn("job '{s}': a pipeline has waited {d} s: {s}", .{ self.ticking_job, @divTrunc(held_for, 1000), what }),
        }
    }

    const HELD_WARN_MS: i64 = 30_000;

    /// What a pipeline waits for, in words.
    fn waitText(w: Wait, buf: []u8) []const u8 {
        return switch (w) {
            .none => "",
            .older => |o| std.fmt.bufPrint(buf, "reading nothing: stream {s} on shard {d} is older than the one this job read", .{ o.stream, o.shard }) catch "reading nothing: its stream's shard has an older copy of it",
            .namespace => |ns| std.fmt.bufPrint(buf, "waiting for namespace {s}", .{ns}) catch "waiting for a namespace",
            .halted => |to| std.fmt.bufPrint(buf, "waiting: sink shard {d} is halted", .{to}) catch "waiting: a sink's shard is halted",
            .pressure => |r| blk: {
                // A full target on the shard it writes to: say which sink.
                if (r.stall.shard == r.shard and r.stall.cause == @backingInt(channel_driver.Cause.target_full)) break :blk (if (r.target.len > 0)
                    std.fmt.bufPrint(buf, "waiting for room on shard {d} ({s})", .{ r.shard, r.target })
                else
                    std.fmt.bufPrint(buf, "waiting for room on shard {d}", .{r.shard})) catch "waiting for room on a sink's shard";
                const cause = std.enums.fromInt(channel_driver.Cause, r.stall.cause) orelse break :blk "waiting: writes to a sink's shard are queued";
                break :blk std.fmt.bufPrint(buf, "waiting: writes to shard {d} are queued: it {s}", .{ r.shard, channel_driver.causeWords(cause) }) catch "waiting: writes to a sink's shard are queued";
            },
            .outbox => |o| blk: {
                var hb: [16]u8 = undefined;
                var cb: [16]u8 = undefined;
                const held = channel_driver.bytesText(&hb, o.bytes);
                const cap = channel_driver.bytesText(&cb, o.cap);
                const to = o.to orelse break :blk std.fmt.bufPrint(buf, "waiting: this shard's outboxes are full ({s} of {s})", .{ held, cap }) catch "waiting: an outbox is full";
                // Why it is full, as this leader sees the shard it goes to.
                if (o.cause) |c| break :blk std.fmt.bufPrint(buf, "waiting: the outbox to shard {d} is full ({s} of {s}): it {s}", .{ to, held, cap, channel_driver.causeWords(c) }) catch "waiting: an outbox is full";
                break :blk std.fmt.bufPrint(buf, "waiting: the outbox to shard {d} is full ({s} of {s})", .{ to, held, cap }) catch "waiting: an outbox is full";
            },
            .share => |r| blk: {
                var hb: [16]u8 = undefined;
                var cb: [16]u8 = undefined;
                const ns = if (r.namespace.len == 0) "default" else r.namespace;
                const held = channel_driver.bytesText(&hb, r.bytes);
                const cap = channel_driver.bytesText(&cb, r.cap);
                const to = r.to orelse break :blk std.fmt.bufPrint(buf, "waiting: namespace {s} holds its share of this shard's outboxes ({s} of {s})", .{ ns, held, cap }) catch "waiting: a namespace holds its share of the outboxes";
                break :blk std.fmt.bufPrint(buf, "waiting: namespace {s} holds its share of the outbox to shard {d} ({s} of {s})", .{ ns, to, held, cap }) catch "waiting: a namespace holds its share of an outbox";
            },
            .log => "waiting for room in this shard's log",
            .operators => |why| std.fmt.bufPrint(buf, "waiting: its operators couldn't be rebuilt: {s}", .{why}) catch "waiting: its operators couldn't be rebuilt",
        };
    }

    /// `n` of a record's sink writes refused at the pipeline's shard, before
    /// they were sent: the record is lost to those sinks. Counted, and said
    /// once per interval with the count. `last` is the last one's sink and
    /// reason.
    fn noteSinkDrops(self: *ProcessingHandler, metrics: ?*MetricsRegistry, n: u32, last: []const u8) void {
        self.sink_drops += n;
        if (metrics) |m| m.processing.recordDroppedN(n);
        const job = self.runs.getPtr(self.ticking_job) orelse return;
        self.reported = true;
        job.write_drops += n;
        job.last_write_drop_len = @min(last.len, job.last_write_drop.len);
        @memcpy(job.last_write_drop[0..job.last_write_drop_len], last[0..job.last_write_drop_len]);
        const now = self.nowMs();
        if (now - job.drop_warn_ms < 30_000) return;
        job.drop_warn_ms = now;
        // Its records' doing, not the server's.
        log.warn("job '{s}': record dropped by {f} ({d} dropped by this job so far)", .{ self.ticking_job, client_names.escaped(last), job.write_drops });
    }

    /// A whole record skipped by every sink: counted as dropped, said in
    /// the job's status with where and why, and logged at most once every
    /// 30 s per job.
    fn noteDrop(self: *ProcessingHandler, metrics: ?*MetricsRegistry, at: []const u8, why: []const u8) void {
        self.sink_drops += 1;
        if (metrics) |m| m.processing.recordDropped();
        const job = self.runs.getPtr(self.ticking_job) orelse return;
        self.reported = true;
        job.drops += 1;
        const text = std.fmt.bufPrint(&job.last_drop, "{s}: {s}", .{ at, why }) catch null;
        job.last_drop_len = if (text) |t| t.len else job.last_drop.len;
        const now = self.nowMs();
        if (now - job.drop_warn_ms < 30_000) return;
        job.drop_warn_ms = now;
        log.err("job '{s}': {f} skipped: {f} ({d} skipped by this job so far)", .{ self.ticking_job, client_names.escaped(at), client_names.escaped(why), job.drops });
    }

    /// A batch stopped short of memory before the record at `at`: that
    /// record and the rest are read again after a wait. Counted on the job,
    /// shown in its status, and logged at most once every 30 s.
    fn noteMemoryStall(self: *ProcessingHandler, pipe: *PipelineState, at: []const u8) void {
        self.memory_stalls += 1;
        const now = self.nowMs();
        pipe.stalled_ms = now;
        if (pipe.stall_since_ms == NEVER_MS) pipe.stall_since_ms = now;
        pipe.stall_wait_ms = std.math.clamp(pipe.stall_wait_ms * 2, MEMORY_STALL_MS, MEMORY_STALL_MAX_MS);
        const job = self.runs.getPtr(self.ticking_job) orelse return;
        self.reported = true;
        job.memory_stalls += 1;
        if (now - job.memory_warn_ms < 30_000) return;
        job.memory_warn_ms = now;
        log.warn("job '{s}': short of memory at {f}: the batch stops before it, and it is read again in {d} ms or more ({d} so far)", .{ self.ticking_job, client_names.escaped(at), pipe.stall_wait_ms, job.memory_stalls });
    }

    /// `n` records an operator couldn't read, skipped: counted as dropped,
    /// the last named in the job's status, and logged at most once every
    /// 30 s per job, as a warning: their doing, not the server's.
    fn noteSkips(self: *ProcessingHandler, metrics: ?*MetricsRegistry, at: []const u8, why: []const u8, n: u32) void {
        self.sink_drops += n;
        if (metrics) |m| m.processing.recordDroppedN(n);
        const job = self.runs.getPtr(self.ticking_job) orelse return;
        self.reported = true;
        job.drops += n;
        const text = std.fmt.bufPrint(&job.last_drop, "{s}: {s}", .{ at, why }) catch null;
        job.last_drop_len = if (text) |t| t.len else job.last_drop.len;
        const now = self.nowMs();
        if (now - job.drop_warn_ms < 30_000) return;
        job.drop_warn_ms = now;
        log.warn("job '{s}': {f} skipped: {f} ({d} skipped by this job so far)", .{ self.ticking_job, client_names.escaped(at), client_names.escaped(why), job.drops });
    }

    /// A record the operator chain failed on is skipped; said once per
    /// interval with the count.
    fn noteChainError(self: *ProcessingHandler, metrics: ?*MetricsRegistry, err: anyerror) void {
        self.chain_errors += 1;
        if (metrics) |m| m.processing.recordError();
        const now = self.nowMs();
        if (now - self.chain_warn_ms < 30_000) return;
        self.chain_warn_ms = now;
        log.err("job '{s}': operator chain failed on a record ({s}); record skipped ({d} so far)", .{ self.ticking_job, @errorName(err), self.chain_errors });
    }

    /// One output record to every sink that takes it: sinks with
    /// required_tags=0 (firehose) get all records; sinks with required_tags
    /// set only get records where `record_tags` matches. `record_key` is the
    /// record's partitioning key (set by `keyby`, empty otherwise), for the
    /// KV sink's key. From a TS source, a TS sink writes `point_value` at the
    /// point's time and tags, and a KV sink's key has no record key; a null
    /// value drops the record for TS sinks, counted, while the others still
    /// take it.
    fn writeOutput(self: *ProcessingHandler, batch: *Batch, pipe: *PipelineState, shard: *Shard, meter: *record_memory.Meter, record_key: []const u8, payload: []const u8, record_tags: u32, point: ?TsPoint, point_value: ?f64) error{ OutOfMemory, RecordTooLarge }!void {
        batch.rec_outputs += 1;
        for (pipe.sinks) |snk| {
            if (snk.required_tags != 0 and (record_tags & snk.required_tags) != snk.required_tags) continue;
            // Every kind, whether or not its write is kept: each reads or
            // copies the record, into buffers no allocation counts.
            // A KV sink reads the key too, which thousands of outputs can share.
            meter.step(payload.len + if (snk.kind == .kv) record_key.len else 0) catch return error.RecordTooLarge;
            const ns = self.namespaceIdOf(snk.namespace);
            switch (snk.kind) {
                .stream => addWrite(batch, snk, sink_payload.stream(self.msg_buf, self.stored_buf, ns, snk.target, payload)),
                .ts => if (point) |p| {
                    if (point_value) |v|
                        self.sendTsPoint(batch, snk, snk.value_field, v, p.timestamp_ns, p.tags)
                    else
                        batch.drop("ts", snk.measurement, "the operators' record has no finite number `value`");
                } else try self.writeTsSinkFromJson(batch, snk, meter, payload),
                .kv => self.writeKvSink(batch, snk, if (point == null) record_key else "", payload),
                .queue => addWrite(batch, snk, sink_payload.queue(self.msg_buf, shard.queue_handler.caps, ns, snk.target, snk.queue_priority, payload)),
            }
            if (batch.over) return;
        }
    }

    /// The top-level `value` of an operator's output record, when it is a
    /// finite number; null otherwise. A number is never escaped, so the
    /// reader needs room only for its own state.
    fn outputValue(record: []const u8) ?f64 {
        var buf: [record_fields.STATE + 64]u8 = undefined;
        var out: [1]?record_fields.Field = .{null};
        record_fields.read(record, &.{"value"}, &out, &buf) catch return null;
        const v = (out[0] orelse return null).float() orelse return null;
        return if (std.math.isFinite(v)) v else null;
    }

    /// One sink write into the batch; one its client path would refuse is
    /// counted dropped instead.
    fn addWrite(batch: *Batch, snk: SinkConfig, r: sink_payload.Result) void {
        switch (r) {
            .built => |b| batch.add(b),
            .refused => |why| batch.drop(@tagName(snk.kind), if (snk.kind == .ts) snk.measurement else snk.target, why.why),
        }
    }

    /// TS sink (JSON source variant): honors the `fields:` map (one point per
    /// `field_name ← json_key` pair) and the `tags:` map (real tag hash). Falls back
    /// to the `value_field` shorthand (single "value" field) when no fields map is set.
    /// Each point takes the stamp of the entry its target applies.
    fn writeTsSinkFromJson(self: *ProcessingHandler, batch: *Batch, snk: SinkConfig, meter: *record_memory.Meter, payload: []const u8) error{ OutOfMemory, RecordTooLarge }!void {
        // Every field the sink reads, in one pass over the record: the tags'
        // first, then the fields' or the value's. Its buffer is the
        // handler's, kept between records, not on the stack.
        const fr = self.sinkRead() orelse return error.OutOfMemory;
        const n_tags = flatPairCount(snk.ts_tag_keys);
        // Each is looked for, and one that isn't there is a drop with its
        // reason: nothing but this counts them.
        meter.step(record_memory.STEP * (n_tags + flatPairCount(snk.ts_field_keys))) catch return error.RecordTooLarge;
        // A record that is a JSON number alone is its value, for a sink with
        // no tags or fields to read from it.
        if (snk.ts_tag_keys.len == 0 and snk.ts_field_keys.len == 0) if (record_fields.bareNumber(payload, fr.buf[0..SinkRead.STATE])) |v| {
            if (!std.math.isFinite(v)) return batch.drop("ts", snk.measurement, "the value is not a finite number");
            return self.sendTsPoint(batch, snk, "value", v, 0, "");
        };
        const got = fr.read(payload, snk.ts_tag_keys, snk.ts_field_keys, snk.value_field);
        meter.step(fr.looked) catch return error.RecordTooLarge;
        const read = got catch |err| return batch.drop("ts", snk.measurement, switch (err) {
            error.NotObject => "the record is not a JSON object",
            error.TooLong => std.fmt.comptimePrint("an escaped field it reads decodes past {d} bytes", .{SinkRead.BUF - SinkRead.STATE}),
            error.TooDeep => std.fmt.comptimePrint("the record nests past {d} levels", .{record_fields.MAX_DEPTH}),
        });
        var sink_tag_buf: [ts_mod.MAX_TAG_STRING]u8 = undefined;
        var missing: []const u8 = "";
        // Its tags name its series: a point without all of them would land
        // in another, which no read of these tags finds.
        const sink_tags = computeTsSinkTags(snk.ts_tag_keys, read[0..n_tags], &sink_tag_buf, &missing) catch |err| {
            var wb: [parser.MAX_SINK_FIELD_NAME + 64]u8 = undefined;
            return batch.drop("ts", snk.measurement, switch (err) {
                error.TagsTooLong => std.fmt.comptimePrint("its tags pass {d} bytes", .{ts_mod.MAX_TAG_STRING}),
                error.NoTagField => std.fmt.bufPrint(&wb, "the record has no string field \"{s}\" for a tag", .{missing}) catch "the record has no field for a tag",
                error.TagValueEmpty => std.fmt.bufPrint(&wb, "the record's field \"{s}\" for a tag is empty: a tag needs a value", .{missing}) catch "a tag's value is empty",
                error.TagValueComma => std.fmt.bufPrint(&wb, "the record's field \"{s}\" holds ',', which would split its tag", .{missing}) catch "a tag's value holds ','",
                error.TagValueControl => std.fmt.bufPrint(&wb, "the record's field \"{s}\" holds a control character, which no read of a tag can name", .{missing}) catch "a tag's value holds a control character",
            });
        };

        if (snk.ts_field_keys.len > 0) {
            var it = FlatPairIterator.init(snk.ts_field_keys);
            var i: usize = n_tags;
            while (it.next()) |pair| : (i += 1) {
                // Too large whatever the rest are.
                if (batch.over) return;
                // pair.key = TS field name, pair.value = JSON field to extract from.
                const value = (if (read[i]) |f| f.float() else null) orelse {
                    batch.drop("ts", snk.measurement, "the record has no numeric field for it");
                    continue;
                };
                if (!std.math.isFinite(value)) {
                    batch.drop("ts", snk.measurement, "the value is not a finite number");
                    continue;
                }
                self.sendTsPoint(batch, snk, pair.key, value, 0, sink_tags);
            }
            return;
        }

        // value_field shorthand: the named field, stored as "value".
        const value = (if (read[n_tags]) |f| f.float() else null) orelse
            return batch.drop("ts", snk.measurement, "the record has no numeric field for it");
        if (!std.math.isFinite(value)) return batch.drop("ts", snk.measurement, "the value is not a finite number");
        self.sendTsPoint(batch, snk, "value", value, 0, sink_tags);
    }

    /// One TS point, at `timestamp_ns` (0: its entry's stamp).
    fn sendTsPoint(self: *ProcessingHandler, batch: *Batch, snk: SinkConfig, field: []const u8, value: f64, timestamp_ns: u64, tags: []const u8) void {
        addWrite(batch, snk, sink_payload.ts(self.msg_buf, self.namespaceIdOf(snk.namespace), snk.measurement, field, value, timestamp_ns, tags));
    }

    const MAX_SINK_KEY = @import("../protocol/limits.zig").MAX_QUALIFIED_KEY;

    /// A KV sink's key for a record: `prefix + separator + record_key` (a
    /// record with no key writes `prefix + separator`), or the record's key
    /// alone with no prefix, when it has one.
    fn kvSinkKey(buf: *[MAX_SINK_KEY]u8, prefix: []const u8, separator: []const u8, record_key: []const u8) error{ NoKey, KeyTooLong }![]const u8 {
        if (prefix.len == 0) {
            if (record_key.len == 0) return error.NoKey;
            return if (record_key.len > MAX_SINK_KEY) error.KeyTooLong else record_key;
        }
        return std.fmt.bufPrint(buf, "{s}{s}{s}", .{ prefix, separator, record_key }) catch error.KeyTooLong;
    }

    /// The sink's key for a record, or null with the record counted as dropped.
    fn kvSinkKeyOrDrop(batch: *Batch, buf: *[MAX_SINK_KEY]u8, snk: SinkConfig, record_key: []const u8) ?[]const u8 {
        return kvSinkKey(buf, snk.kv_key_prefix, snk.kv_separator, record_key) catch |err| {
            batch.drop("kv", if (snk.kv_key_prefix.len > 0) snk.kv_key_prefix else "(no prefix)", switch (err) {
                error.NoKey => "the record has no key",
                error.KeyTooLong => std.fmt.comptimePrint("the key is longer than {d} bytes", .{MAX_SINK_KEY}),
            });
            return null;
        };
    }

    /// KV sink: write the record under `key_prefix + separator + record_key`,
    /// on the shard that owns that key, so a later `kv get` finds it.
    fn writeKvSink(self: *ProcessingHandler, batch: *Batch, snk: SinkConfig, record_key: []const u8, payload: []const u8) void {
        var key_buf: [MAX_SINK_KEY]u8 = undefined;
        const full_key = kvSinkKeyOrDrop(batch, &key_buf, snk, record_key) orelse return;
        addWrite(batch, snk, sink_payload.kv(self.msg_buf, self.namespaceIdOf(snk.namespace), full_key, payload, snk.kv_ttl_ms));
    }

    /// The shard that owns `target` in `namespace`: this one when there are
    /// no others to send to.
    pub fn sinkOwner(self: *const ProcessingHandler, shard: *const Shard, namespace: []const u8, target: []const u8) u16 {
        const mailboxes = shard.peer_mailboxes orelse return @intCast(shard.id);
        if (mailboxes.len <= 1 or self.peer_shard_count == 0) return @intCast(shard.id);
        const owner = self.peerShardId(namespace, target);
        return if (owner < mailboxes.len) owner else @intCast(shard.id);
    }
    /// Iterates serialized flat pairs (`a\0b\0c\0d\0`) as (key, value) tuples.
    const FlatPair = struct { key: []const u8, value: []const u8 };
    const FlatPairIterator = struct {
        data: []const u8,
        pos: usize = 0,

        fn init(data: []const u8) FlatPairIterator {
            return .{ .data = data };
        }

        fn nextToken(self: *FlatPairIterator) ?[]const u8 {
            if (self.pos >= self.data.len) return null;
            const start = self.pos;
            while (self.pos < self.data.len and self.data[self.pos] != 0) self.pos += 1;
            const tok = self.data[start..self.pos];
            if (self.pos < self.data.len) self.pos += 1; // skip the NUL separator
            return tok;
        }

        fn next(self: *FlatPairIterator) ?FlatPair {
            const k = self.nextToken() orelse return null;
            const v = self.nextToken() orelse return null;
            return .{ .key = k, .value = v };
        }
    };

    /// A point's tags, as a TS write takes them: `name=value` pairs joined by
    /// commas, from the record's fields that `tag_keys` names (flat pairs,
    /// tag name then field), for the projection to canonicalise. Every tag is
    /// the record's or none is: a field it lacks names `missing`. A value's
    /// trailing space is trimmed there, as for any TS write, so "a" and "a "
    /// are one series; a value holding a tab or any control character is
    /// dropped here.
    fn computeTsSinkTags(tag_keys: []const u8, values: []const ?record_fields.Field, buf: []u8, missing: *[]const u8) error{ TagsTooLong, NoTagField, TagValueEmpty, TagValueComma, TagValueControl }![]const u8 {
        if (tag_keys.len == 0) return "";
        var pos: usize = 0;
        var it = FlatPairIterator.init(tag_keys);
        var i: usize = 0;
        while (it.next()) |pair| : (i += 1) {
            // pair.key = TS tag name, pair.value = the record field it reads.
            const tag_val = if (values[i]) |f| switch (f) {
                .string => |s| s,
                else => null,
            } else null;
            const v = tag_val orelse {
                missing.* = pair.value;
                return error.NoTagField;
            };
            // Empty, or only spaces the stored form trims away: no tag a
            // filter can name.
            if (std.mem.trim(u8, v, " \t").len == 0) {
                missing.* = pair.value;
                return error.TagValueEmpty;
            }
            // Tags are split again on `,`: one in a value would make two.
            if (std.mem.indexOfScalar(u8, v, ',') != null) {
                missing.* = pair.value;
                return error.TagValueComma;
            }
            // A decoded value can hold any character; a TS write keeps one
            // with a control character, but no read can name its series.
            for (v) |c| if (c < 0x20 or c == 0x7f) {
                missing.* = pair.value;
                return error.TagValueControl;
            };
            const kv = std.fmt.bufPrint(buf[pos..], "{s}{s}={s}", .{ if (pos > 0) "," else "", pair.key, v }) catch return error.TagsTooLong;
            pos += kv.len;
        }
        return buf[0..pos];
    }

    /// The pairs in a flat-pair string.
    fn flatPairCount(pairs: []const u8) usize {
        var n: usize = 0;
        var it = FlatPairIterator.init(pairs);
        while (it.next()) |_| n += 1;
        return n;
    }

    /// A TS sink's read of one record: each field it names, the tags'
    /// first, then its fields' (or its value's), all in one pass
    /// (`record_fields.readCounting`).
    const SinkRead = struct {
        /// The most a job may name in one sink (`parser`).
        const NAMES = ts_mod.MAX_TAGS + channels_mod.MAX_SENDS;
        /// Room for the reader's own state and for decoding escaped values
        /// (an unescaped one is read in place): a tag past `MAX_TAG_STRING`
        /// is refused after anyway.
        const BUF = 8 * 1024;
        const STATE = record_fields.STATE;
        names: [NAMES][]const u8 = undefined,
        out: [NAMES]?record_fields.Field = undefined,
        /// How many names the last read held the record's keys against.
        looked: u64 = 0,
        buf: [BUF]u8 = undefined,

        fn read(r: *SinkRead, payload: []const u8, tag_keys: []const u8, field_keys: []const u8, value_field: []const u8) record_fields.Error![]const ?record_fields.Field {
            const n = flatPairCount(tag_keys) + if (field_keys.len > 0) flatPairCount(field_keys) else 1;
            const names = r.names[0..n];
            const out = r.out[0..n];
            var i: usize = 0;
            var tags = FlatPairIterator.init(tag_keys);
            while (tags.next()) |p| : (i += 1) names[i] = p.value;
            if (field_keys.len > 0) {
                var fields = FlatPairIterator.init(field_keys);
                while (fields.next()) |p| : (i += 1) names[i] = p.value;
            } else names[i] = value_field;
            r.looked = 0;
            try record_fields.readCounting(payload, names, out, &r.buf, &r.looked);
            return out;
        }
    };
    /// The handler's one sink read, made on first use and kept: a record at
    /// a time, as pipelines tick on one thread.
    fn sinkRead(self: *ProcessingHandler) ?*SinkRead {
        if (self.sink_read) |r| return r;
        const r = self.allocator.create(SinkRead) catch return null;
        r.* = .{};
        self.sink_read = r;
        return r;
    }

    /// Serialize flat pairs ([]const []const u8) to a single owned string.
    /// Pairs are NUL-separated: "key1\0val1\0key2\0val2\0"
    fn serializeFlatPairs(allocator: Allocator, pairs: []const []const u8) ![]const u8 {
        if (pairs.len == 0) return "";
        var total: usize = 0;
        for (pairs) |s| total += s.len + 1;
        const buf = try allocator.alloc(u8, total);
        var pos: usize = 0;
        for (pairs) |s| {
            @memcpy(buf[pos .. pos + s.len], s);
            pos += s.len;
            buf[pos] = 0;
            pos += 1;
        }
        return buf;
    }
};

// ═══════════════════════════════════════════════════════════════════════════════
// Unit Tests
// ═══════════════════════════════════════════════════════════════════════════════

/// A handler over a store of its own, its job entries applied through the
/// processing machine as a shard applies them; `reconcile` (`reconcileAt`) stands in for
/// its leader's tick.
const JobsTest = struct {
    h: ProcessingHandler,
    store: contract_store.Store,
    scratch: std.heap.ArenaAllocator,
    index: u64 = 0,

    fn init(t: *JobsTest, allocator: Allocator) void {
        t.* = .{ .h = ProcessingHandler.init(allocator), .store = contract_store.Store.init(std.testing.allocator), .scratch = std.heap.ArenaAllocator.init(std.testing.allocator) };
        t.store.strict_keys = true;
        t.h.store = &t.store;
    }

    fn deinit(t: *JobsTest) void {
        t.h.deinit();
        t.store.deinit();
        t.scratch.deinit();
    }

    fn applyIn(t: *JobsTest, etype: EntryType, ns: NamespaceId, key: []const u8, value: []const u8, stamp_ms: u64) persistence_mod.ApplyError!Result {
        t.index += 1;
        var pbuf: [2048]u8 = undefined;
        const e = entry_mod.buildCommandEntry(etype, 0, 1, t.index, stamp_ms * std.time.ns_per_ms, ns, key, value, &pbuf).?;
        var out = Result.start(&e);
        try @import("../contract/machine.zig").applyEntry(&sinks_machine.machine, &t.store, &t.scratch, &e, &out);
        return out;
    }

    fn apply(t: *JobsTest, etype: EntryType, key: []const u8, value: []const u8) persistence_mod.ApplyError!Result {
        return t.applyIn(etype, .default, key, value, 0);
    }

    fn submit(t: *JobsTest, key: []const u8, status: ProcessingHandler.JobStatus, yaml: []const u8, stamp_ms: u64) persistence_mod.ApplyError!Result {
        var buf: [2048]u8 = undefined;
        return t.applyIn(.processing_submit, .default, key, testSubmitValue(&buf, status, yaml), stamp_ms);
    }

    fn job(t: *JobsTest, key: []const u8) ?ProcessingHandler.JobRecord {
        return t.h.viewOf(.default, key);
    }

    fn jobs(t: *JobsTest) usize {
        return t.store.family(sinks_machine.JobFam.ID).count;
    }

    fn reconcile(t: *JobsTest) void {
        t.h.reconcileAt(1);
    }
};

test "processing: a sink's shard is its target's, any for a KV sink, and its own on one shard" {
    var h = ProcessingHandler.init(std.testing.allocator);
    defer h.deinit();
    h.own_shard = 1;
    try std.testing.expectEqual(@as(?u16, 1), h.sinkShard(.{ .kind = .kv }));
    h.peer_shard_count = 4;
    const four = @import("../node/layout.zig").Layout.forTest(4);
    h.layout = &four;
    try std.testing.expectEqual(@as(?u16, null), h.sinkShard(.{ .kind = .kv }));
    try std.testing.expectEqual(@as(?u16, h.peerShardId("default", "cpu")), h.sinkShard(.{ .kind = .ts, .namespace = "default", .measurement = "cpu" }));
    const snk: ProcessingHandler.SinkConfig = .{ .kind = .stream, .target = "out", .namespace = "default" };
    try std.testing.expectEqual(@as(?u16, h.peerShardId("default", "out")), h.sinkShard(snk));
}

test "ProcessingHandler: all opcodes are registered" {
    const Dispatch = @import("../node/dispatcher.zig").Dispatcher;
    var d = Dispatch.init();
    ProcessingHandler.register(&d);

    try std.testing.expect(d.hasHandler(proto.OpCode.processing_submit));
    try std.testing.expect(d.hasHandler(proto.OpCode.processing_stop));
    try std.testing.expect(d.hasHandler(proto.OpCode.processing_cancel));
    try std.testing.expect(d.hasHandler(proto.OpCode.processing_status));
    try std.testing.expect(d.hasHandler(proto.OpCode.processing_list));
    try std.testing.expect(d.hasHandler(proto.OpCode.processing_remove));
}

test "ProcessingHandler: init and deinit" {
    const handler = ProcessingHandler.init(std.testing.allocator);
    var h = handler;
    h.deinit();
}

test "ProcessingHandler: applyOperatorChain with no operators returns null" {
    var mem: RecordMemory = undefined;
    mem.init(std.testing.allocator, .{});
    defer mem.deinit();
    var skips: ProcessingHandler.Skips = .{};
    const result = try ProcessingHandler.applyOperatorChain(&.{}, "hello", 100, &mem, &skips);
    try std.testing.expect(result == null);
}

test "ProcessingHandler: applyOperatorChain with passthrough operator" {
    const allocator = std.testing.allocator;

    // Create a passthrough operator via native_registry
    var spec = definition.OperatorSpec{
        .type_name = "passthrough",
        .name = "test-pass",
        .config = null,
    };
    var create_result = try native_registry.create(allocator, &spec, null);
    defer create_result.deinit(allocator);

    var ops = [_]Operator{create_result.op};
    var mem: RecordMemory = undefined;
    mem.init(std.testing.allocator, .{});
    defer mem.deinit();
    var skips: ProcessingHandler.Skips = .{};
    const result = try ProcessingHandler.applyOperatorChain(&ops, "test-value", 42, &mem, &skips);
    try std.testing.expect(result != null);
    const records = result.?;

    try std.testing.expectEqual(@as(usize, 1), records.len);
    try std.testing.expectEqualStrings("test-value", records[0].value);
    try std.testing.expectEqual(@as(i64, 42), records[0].event_time_ms);
}

test "ProcessingHandler: applyOperatorChain with filter operator rejects" {
    const allocator = std.testing.allocator;

    // Create a filter operator with "key_not_empty" condition — since our records
    // have an empty key (fromValue), the filter should reject them.
    const config_entries = [_]definition.OperatorSpec.ConfigEntry{
        .{ .key = "condition", .value = "key_not_empty" },
    };
    var spec = definition.OperatorSpec{
        .type_name = "filter",
        .name = "test-filter",
        .config = &config_entries,
    };
    var create_result = try native_registry.create(allocator, &spec, null);
    defer create_result.deinit(allocator);

    // Feed a record with no key — filter should reject it
    var ops = [_]Operator{create_result.op};
    var mem: RecordMemory = undefined;
    mem.init(std.testing.allocator, .{});
    defer mem.deinit();
    var skips: ProcessingHandler.Skips = .{};
    const result = try ProcessingHandler.applyOperatorChain(&ops, "some-data", 0, &mem, &skips);
    try std.testing.expect(result != null);
    const records = result.?;
    // key_not_empty filter rejects records with empty key
    try std.testing.expectEqual(@as(usize, 0), records.len);
}

test "ProcessingHandler: a flatmap, map, pass-through and aggregate chain frees all it allocates, over many inputs" {
    // Operators and the chain's arena on the leak-checking allocator: an
    // output left on an operator's own allocator leaks, and one freed twice
    // is caught.
    const allocator = std.testing.allocator;
    const Entry = definition.OperatorSpec.ConfigEntry;
    const flatmap_cfg = [_]Entry{ .{ .key = "array_field", .value = "$.items" }, .{ .key = "element_key", .value = "$.k" } };
    const map_cfg = [_]Entry{.{ .key = "v", .value = "$.v" }};
    const aggregate_cfg = [_]Entry{.{ .key = "function", .value = "count" }};
    var specs = [_]definition.OperatorSpec{
        .{ .type_name = "flatmap", .name = "fm", .config = &flatmap_cfg },
        .{ .type_name = "map", .name = "m", .config = &map_cfg },
        .{ .type_name = "passthrough", .name = "p", .config = null },
        .{ .type_name = "aggregate", .name = "a", .config = &aggregate_cfg },
    };
    var made: [specs.len]native_registry.CreateResult = undefined;
    var ops: [specs.len]Operator = undefined;
    var n: usize = 0;
    defer for (made[0..n]) |*m| m.deinit(allocator);
    for (&specs, &made, &ops) |*spec, *m, *op| {
        m.* = try native_registry.create(allocator, spec, null);
        n += 1;
        op.* = m.op;
    }

    var mem: RecordMemory = undefined;
    mem.init(std.testing.allocator, .{});
    defer mem.deinit();
    const input = "{\"items\":[{\"k\":\"a\",\"v\":1},{\"k\":\"b\",\"v\":2},{\"k\":\"a\",\"v\":3}]}";
    for (0..1000) |i| {
        mem.begin();
        var skips: ProcessingHandler.Skips = .{};
        const records = (try ProcessingHandler.applyOperatorChain(&ops, input, @intCast(i), &mem, &skips)).?;
        // One aggregate result per element, keyed by its element's key.
        try std.testing.expectEqual(@as(usize, 3), records.len);
        try std.testing.expectEqualStrings("a", records[2].key);
        if (i == 999) try std.testing.expect(std.mem.indexOf(u8, records[2].value, "\"count\":2000") != null);
    }
}

test "ProcessingHandler: a job is created at its submit entry's stamp, not the host's clock" {
    const yaml =
        \\kind: Processing
        \\name: stamped
        \\sources:
        \\  - name: src
        \\    stream:
        \\      name: in
        \\sinks:
        \\  - name: out
        \\    stream:
        \\      name: out
    ;
    const host_ms: u64 = @intCast(@import("stdx").time.milliTimestamp());
    // One stamp far behind the host's clock and one a day ahead.
    for ([_]u64{ 1_000, host_ms + std.time.ms_per_day }) |stamp_ms| {
        var t: JobsTest = undefined;
        t.init(std.testing.allocator);
        defer t.deinit();
        _ = try t.submit("job-1", .stopped, yaml, stamp_ms);
        try std.testing.expectEqual(@as(i64, @intCast(stamp_ms)), (t.job("job-1") orelse return error.JobNotCreated).created_at_ms);
    }
}

test "ProcessingHandler: a submit with an unknown status halts, storing nothing" {
    var t: JobsTest = undefined;
    t.init(std.testing.allocator);
    defer t.deinit();
    // [status=0xee][batch_size][ns_len=0]
    var val = @as([7]u8, @splat(0));
    val[0] = 0xee;
    try std.testing.expectError(error.Halt, t.apply(.processing_submit, "job-bad", &val));
    try std.testing.expectEqual(@as(usize, 0), t.jobs());
}

test "ProcessingHandler: a TS source record is JSON for any measurement name" {
    const json = try ProcessingHandler.tsPointJson(std.testing.allocator, "cp\"u\\", "value", 1.5, 7, "");
    defer std.testing.allocator.free(json);
    const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, json, .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings("cp\"u\\", parsed.value.object.get("measurement").?.string);
    try std.testing.expectEqual(@as(f64, 1.5), parsed.value.object.get("value").?.float);
    try std.testing.expectEqual(@as(i64, 7), parsed.value.object.get("timestamp_ms").?.integer);
}

test "ProcessingHandler: a TS source record carries the point's field and tags, each read back exact" {
    const tags = "a=x\"y,b=p\\q,c=\x01z\x7f,d,e=k=v,f=caf\xc3\xa9";
    const json = try ProcessingHandler.tsPointJson(std.testing.allocator, "m\"\\\n", "f\\\"", 2.5, 9, tags);
    defer std.testing.allocator.free(json);
    // The record's own reader, as a sink reads a field.
    var buf: [record_fields.STATE + 256]u8 = undefined;
    var out: [5]?record_fields.Field = undefined;
    try record_fields.read(json, &.{ "measurement", "field", "value", "timestamp_ms", "tags" }, &out, &buf);
    try std.testing.expectEqualStrings("m\"\\\n", out[0].?.string);
    try std.testing.expectEqualStrings("f\\\"", out[1].?.string);
    try std.testing.expectEqual(@as(?f64, 2.5), out[2].?.float());
    try std.testing.expectEqual(@as(?f64, 9), out[3].?.float());
    try std.testing.expect(out[4].? == .other);
    // The tags object, read the same way.
    const start = std.mem.indexOf(u8, json, "\"tags\":").? + "\"tags\":".len;
    const obj = json[start .. json.len - 1];
    var tout: [6]?record_fields.Field = undefined;
    try record_fields.read(obj, &.{ "a", "b", "c", "d", "e", "f" }, &tout, &buf);
    try std.testing.expectEqualStrings("x\"y", tout[0].?.string);
    try std.testing.expectEqualStrings("p\\q", tout[1].?.string);
    try std.testing.expectEqualStrings("\x01z\x7f", tout[2].?.string);
    try std.testing.expectEqualStrings("", tout[3].?.string);
    try std.testing.expectEqualStrings("k=v", tout[4].?.string);
    try std.testing.expectEqualStrings("caf\xc3\xa9", tout[5].?.string);
}

test "ProcessingHandler: a TS source record at its longest stays within MAX_TS_POINT_JSON" {
    // Every byte a control character, escaped six bytes wide, with the
    // field and tags filling the TS write's buffer, and the value's longest
    // and shortest-form texts.
    const stdx_ = @import("stdx");
    const measurement = comptime stdx_.repeat("\x01", persistence_mod.MAX_ENTRY_KEY);
    const room = ts_mod.MAX_TAG_STRING + 512 - 20;
    // 32 distinct keys, each pair `\x01<k>=\x01...`, joined by `,`.
    var tags_buf: [room]u8 = undefined;
    var t: usize = 0;
    for (0..ts_mod.MAX_TAGS) |k| {
        if (k > 0) {
            tags_buf[t] = ',';
            t += 1;
        }
        const per = (room - 4 - (ts_mod.MAX_TAGS - 1)) / ts_mod.MAX_TAGS;
        tags_buf[t] = 0x01;
        tags_buf[t + 1] = @intCast('A' + k);
        tags_buf[t + 2] = '=';
        @memset(tags_buf[t + 3 .. t + per], 0x01);
        t += per;
    }
    const field_only = comptime stdx_.repeat("\x01", room);
    const Case = struct { field: []const u8, tags: []const u8 };
    for ([_]Case{ .{ .field = field_only, .tags = "" }, .{ .field = "\x01\x01\x01\x01", .tags = tags_buf[0..t] } }) |c| {
        for ([_]f64{ -1.2345678901234567e-308, -std.math.floatMax(f64), -std.math.floatMin(f64) / 3, -9007199254740991.123 }) |v| {
            const json = try ProcessingHandler.tsPointJson(std.testing.allocator, measurement, c.field, v, std.math.minInt(i64), c.tags);
            defer std.testing.allocator.free(json);
            try std.testing.expect(json.len <= ProcessingHandler.MAX_TS_POINT_JSON);
        }
    }
}

test "ProcessingHandler: a TS source record writes its value in a form every operator reads as a number" {
    for ([_]struct { v: f64, text: []const u8 }{
        .{ .v = 2, .text = "\"value\":2," },
        .{ .v = 2.5, .text = "\"value\":2.5," },
        .{ .v = 0, .text = "\"value\":0," },
        .{ .v = 1e19, .text = "\"value\":1e19," },
        .{ .v = -1.5e-7, .text = "\"value\":-1.5e-7," },
    }) |c| {
        const json = try ProcessingHandler.tsPointJson(std.testing.allocator, "m", "value", c.v, 7, "");
        defer std.testing.allocator.free(json);
        if (std.mem.indexOf(u8, json, c.text) == null) {
            std.debug.print("\n{d}: {s}\n", .{ c.v, json });
            return error.TestUnexpectedResult;
        }
        const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, json, .{});
        defer parsed.deinit();
        const got = parsed.value.object.get("value").?;
        try std.testing.expect(got == .integer or got == .float);
    }
}

test "ProcessingHandler: a TS source record keeps a repeated tag key's first pair and leaves out a key that isn't UTF-8" {
    const json = try ProcessingHandler.tsPointJson(std.testing.allocator, "m", "value", 7, 9, "a=1,a=2,b=\xff,\xfe=x");
    defer std.testing.allocator.free(json);
    // JSON every operator parses: no key twice, no byte that isn't UTF-8.
    const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, json, .{});
    parsed.deinit();
    try std.testing.expect(std.mem.indexOf(u8, json, "\"tags\":{\"a\":\"1\",\"b\":[255]}") != null);
}

/// Operators made from `specs` on the testing allocator, freed by `deinit`.
const TestChain = struct {
    made: [24]native_registry.CreateResult = undefined,
    ops: [24]Operator = undefined,
    n: usize = 0,

    fn init(specs: []const definition.OperatorSpec) !TestChain {
        var c: TestChain = .{};
        errdefer c.deinit();
        for (specs) |*spec| {
            c.made[c.n] = try native_registry.create(std.testing.allocator, spec, null);
            c.ops[c.n] = c.made[c.n].op;
            c.n += 1;
        }
        return c;
    }

    fn deinit(c: *TestChain) void {
        for (c.made[0..c.n]) |*m| m.deinit(std.testing.allocator);
    }
};

test "ProcessingHandler: a point whose tags repeat a key or aren't UTF-8 goes through map, filter and aggregate" {
    const Entry = definition.OperatorSpec.ConfigEntry;
    const map_cfg = [_]Entry{.{ .key = "value", .value = "$.value" }};
    const filter_cfg = [_]Entry{.{ .key = "condition", .value = "json:value>1" }};
    const agg_cfg = [_]Entry{ .{ .key = "function", .value = "sum" }, .{ .key = "field", .value = "$.value" } };
    const chains = [_][]const definition.OperatorSpec{
        &.{.{ .type_name = "map", .name = "m", .config = &map_cfg }},
        &.{.{ .type_name = "filter", .name = "f", .config = &filter_cfg }},
        &.{.{ .type_name = "aggregate", .name = "a", .config = &agg_cfg }},
    };
    for ([_][]const u8{ "a=1,a=2", "b=\xff", "\xfe=x,c=3" }) |tags| {
        const json = try ProcessingHandler.tsPointJson(std.testing.allocator, "m", "value", 7, 9, tags);
        defer std.testing.allocator.free(json);
        for (chains) |specs| {
            var chain = try TestChain.init(specs);
            defer chain.deinit();
            var mem: RecordMemory = undefined;
            mem.init(std.testing.allocator, .{});
            defer mem.deinit();
            var skips: ProcessingHandler.Skips = .{};
            const records = (try ProcessingHandler.applyOperatorChain(chain.ops[0..chain.n], json, 9, &mem, &skips)).?;
            try std.testing.expectEqual(@as(u32, 0), skips.n);
            try std.testing.expectEqual(@as(usize, 1), records.len);
            try std.testing.expectEqual(@as(?f64, 7), ProcessingHandler.outputValue(records[0].value));
        }
    }
}

test "ProcessingHandler: a record an aggregate skips leaves its totals as they were, running and in a count window" {
    const Entry = definition.OperatorSpec.ConfigEntry;
    const run_cfg = [_]Entry{ .{ .key = "function", .value = "sum" }, .{ .key = "field", .value = "$.value" } };
    const win_cfg = [_]Entry{ .{ .key = "function", .value = "sum" }, .{ .key = "field", .value = "$.value" }, .{ .key = "window", .value = "count" }, .{ .key = "window_size", .value = "2" } };
    const kv_enrich = [_]Entry{ .{ .key = "lookup_key", .value = "acct:${$.id}" }, .{ .key = "mode", .value = "enrich" } };
    const Case = struct { cfg: []const Entry, want: []const ?f64 };
    for ([_]Case{
        // 2, skip, skip, 3: the running total goes 2 then 5.
        .{ .cfg = &run_cfg, .want = &.{ 2, null, null, 5 } },
        // A window of 2 closes on the second good record, at 5.
        .{ .cfg = &win_cfg, .want = &.{ null, null, null, 5 } },
    }) |c| {
        var chain = try TestChain.init(&.{.{ .type_name = "aggregate", .name = "a", .config = c.cfg }});
        defer chain.deinit();
        var mem: RecordMemory = undefined;
        mem.init(std.testing.allocator, .{});
        defer mem.deinit();
        for ([_][]const u8{ "{\"value\":2}", "not json", "{\"value\":\"x\"}", "{\"value\":3}" }, c.want) |input, want| {
            mem.begin();
            var skips: ProcessingHandler.Skips = .{};
            const records = (try ProcessingHandler.applyOperatorChain(chain.ops[0..chain.n], input, 0, &mem, &skips)).?;
            if (want) |w| {
                try std.testing.expectEqual(@as(usize, 1), records.len);
                try std.testing.expectEqual(@as(?f64, w), ProcessingHandler.outputValue(records[0].value));
            } else try std.testing.expectEqual(@as(usize, 0), records.len);
        }
    }
    // An enriching kv_lookup passes an unreadable record on as it is.
    var chain = try TestChain.init(&.{.{ .type_name = "kv_lookup", .name = "kv", .config = &kv_enrich }});
    defer chain.deinit();
    var mem: RecordMemory = undefined;
    mem.init(std.testing.allocator, .{});
    defer mem.deinit();
    var skips: ProcessingHandler.Skips = .{};
    const passed = (try ProcessingHandler.applyOperatorChain(chain.ops[0..chain.n], "not json", 0, &mem, &skips)).?;
    try std.testing.expectEqual(@as(u32, 0), skips.n);
    try std.testing.expectEqualStrings("not json", passed[0].value);
}

/// A KV value of `len` bytes for every key, for a lookup in a test chain.
fn TestLookup(comptime len: usize) type {
    return struct {
        const value: [len]u8 = @splat('v');
        fn get(_: *anyopaque, _: []const u8, _: []const u8, _: ?*record_memory.Meter) error{OutOfMemory}!?[]const u8 {
            return &value;
        }
        fn wire(c: *TestChain) void {
            for (c.made[0..c.n]) |*m| if (m.backing == .kv_lookup) wireOne(m.backing.kv_lookup);
        }
        /// `get` reads no context, but the operator refuses to run without one.
        fn wireOne(op: anytype) void {
            op.setLookupFn(get, @ptrCast(@constCast(&value)));
        }
    };
}

/// `{"items":[<item>,<item>,...]}`, `n` of them, on the testing allocator.
fn testItems(n: usize, item: []const u8) ![]u8 {
    var out: std.Io.Writer.Allocating = .init(std.testing.allocator);
    errdefer out.deinit();
    try out.writer.writeAll("{\"items\":[");
    for (0..n) |i| try out.writer.print("{s}{s}", .{ if (i == 0) "" else ",", item });
    try out.writer.writeAll("]}");
    return out.toOwnedSlice();
}

const test_flatmap = definition.OperatorSpec{ .type_name = "flatmap", .name = "fm", .config = &.{.{ .key = "array_field", .value = "$.items" }} };
const test_enrich = definition.OperatorSpec{ .type_name = "kv_lookup", .name = "kv", .config = &.{ .{ .key = "lookup_key", .value = "acct:${$.id}" }, .{ .key = "mode", .value = "enrich" } } };
const test_pass = definition.OperatorSpec{ .type_name = "passthrough", .name = "p", .config = null };

test "ProcessingHandler: a small record whose operators need more than the limit is too large, and no more than the limit was held" {
    const LIMIT = 1 << 20;
    const enriched = try testItems(100, "{\"id\":\"a\"}");
    defer std.testing.allocator.free(enriched);
    const wide = "{\"v\":\"" ++ comptime @import("stdx").repeat("x", 40_000) ++ "\"}";
    const names = comptime blk: {
        @setEvalBranchQuota(100_000);
        var cfg: [40]definition.OperatorSpec.ConfigEntry = undefined;
        for (&cfg, 0..) |*e, i| e.* = .{ .key = std.fmt.comptimePrint("f{d}", .{i}), .value = "$.v" };
        break :blk cfg;
    };
    const Case = struct { input: []const u8, specs: []const definition.OperatorSpec };
    for ([_]Case{
        // Each of 100 small objects given its own copy of a 40 KB value.
        .{ .input = enriched, .specs = &.{ test_flatmap, test_enrich } },
        // One large field copied into 40.
        .{ .input = wide, .specs = &.{.{ .type_name = "map", .name = "m", .config = &names }} },
    }) |c| {
        var chain = try TestChain.init(c.specs);
        defer chain.deinit();
        TestLookup(40_000).wire(&chain);
        var mem: RecordMemory = undefined;
        mem.init(std.testing.allocator, .{ .bytes = LIMIT });
        defer mem.deinit();
        var skips: ProcessingHandler.Skips = .{};
        try std.testing.expectError(error.RecordTooLarge, ProcessingHandler.applyOperatorChain(chain.ops[0..chain.n], c.input, 0, &mem, &skips));
        try std.testing.expect(mem.meter.peak <= LIMIT);
        try std.testing.expect(!mem.changed_state);
        var rb: [128]u8 = undefined;
        try std.testing.expectEqualStrings("its operators needed more than 1 MiB for this one record", ProcessingHandler.pastLimit(&rb, &mem));
        // The next record starts from nothing.
        mem.begin();
        const next = (try ProcessingHandler.applyOperatorChain(chain.ops[0..chain.n], "{\"items\":[{\"id\":\"a\"}],\"v\":1}", 0, &mem, &skips)).?;
        try std.testing.expectEqual(@as(usize, 1), next.len);
    }
}

test "ProcessingHandler: a record split in thousands and passed along by many operators fits, its lists and parsed trees freed as it goes" {
    const input = try testItems(5_000, "{\"id\":\"a\",\"v\":1}");
    defer std.testing.allocator.free(input);
    // Twenty operators that each parse every element or only pass it on.
    const rule = [_]definition.OperatorSpec.ConfigEntry{.{ .key = "condition", .value = "json:v=1" }};
    var specs: [21]definition.OperatorSpec = @splat(test_pass);
    specs[0] = test_flatmap;
    specs[1] = .{ .type_name = "filter", .name = "f", .config = &rule };
    var chain = try TestChain.init(&specs);
    defer chain.deinit();
    var mem: RecordMemory = undefined;
    mem.init(std.testing.allocator, .{ .bytes = 10 << 20, .work = 1 << 30 });
    defer mem.deinit();
    var skips: ProcessingHandler.Skips = .{};
    const records = (try ProcessingHandler.applyOperatorChain(chain.ops[0..chain.n], input, 0, &mem, &skips)).?;
    try std.testing.expectEqual(@as(usize, 5_000), records.len);
}

test "ProcessingHandler: a classify parses its record once, whatever its rules" {
    const wide = try testItems(2_000, "1");
    defer std.testing.allocator.free(wide);
    const cfg = comptime blk: {
        @setEvalBranchQuota(100_000);
        var c: [60]definition.OperatorSpec.ConfigEntry = undefined;
        for (0..30) |i| {
            c[2 * i] = .{ .key = std.fmt.comptimePrint("condition_{d}", .{i}), .value = "json:absent=1" };
            c[2 * i + 1] = .{ .key = std.fmt.comptimePrint("tag_{d}", .{i}), .value = std.fmt.comptimePrint("t{d}", .{i}) };
        }
        break :blk c;
    };
    const one = definition.OperatorSpec{ .type_name = "classify", .name = "c", .config = cfg[0..2] };
    const many = definition.OperatorSpec{ .type_name = "classify", .name = "c", .config = &cfg };
    var peaks: [2]usize = undefined;
    for ([_]definition.OperatorSpec{ one, many }, &peaks) |spec, *peak| {
        var def_tags = definition.TagRegistry{};
        for (0..30) |i| _ = def_tags.getOrCreate(cfg[2 * i + 1].value);
        const made = try native_registry.create(std.testing.allocator, &spec, &def_tags);
        defer made.deinit(std.testing.allocator);
        var ops = [_]Operator{made.op};
        var mem: RecordMemory = undefined;
        mem.init(std.testing.allocator, .{});
        defer mem.deinit();
        var skips: ProcessingHandler.Skips = .{};
        _ = try ProcessingHandler.applyOperatorChain(&ops, wide, 0, &mem, &skips);
        peak.* = mem.meter.peak;
    }
    try std.testing.expectEqual(peaks[0], peaks[1]);
}

test "ProcessingHandler: an operator short of memory says so at every allocation, and never passes its record on changed or as it was" {
    const Entry = definition.OperatorSpec.ConfigEntry;
    const input = "{\"items\":[{\"k\":1e300,\"id\":\"a\"},{\"k\":\"b\",\"id\":\"c\"}],\"id\":\"a\",\"k\":\"a key long enough to be copied\",\"v\":2}";
    const cases = [_]definition.OperatorSpec{
        test_enrich,
        .{ .type_name = "kv_lookup", .name = "kv", .config = &[_]Entry{.{ .key = "lookup_key", .value = "acct:${$.id}" }} },
        .{ .type_name = "keyby", .name = "k", .config = &[_]Entry{.{ .key = "key_expression", .value = "$.k" }} },
        .{ .type_name = "map", .name = "m", .config = &[_]Entry{ .{ .key = "a", .value = "$.v" }, .{ .key = "b", .value = "const" } } },
        .{ .type_name = "flatmap", .name = "fm", .config = &[_]Entry{ .{ .key = "array_field", .value = "$.items" }, .{ .key = "element_key", .value = "$.k" } } },
        .{ .type_name = "filter", .name = "f", .config = &[_]Entry{.{ .key = "condition", .value = "json:v=2" }} },
        .{ .type_name = "aggregate", .name = "a", .config = &[_]Entry{ .{ .key = "function", .value = "sum" }, .{ .key = "field", .value = "$.v" } } },
    };
    for (cases) |spec| {
        // What it makes of the record with memory to spare.
        var want: std.ArrayList(u8) = .empty;
        defer want.deinit(std.testing.allocator);
        var fail_at: usize = std.math.maxInt(usize);
        while (true) {
            var chain = try TestChain.init(&.{spec});
            defer chain.deinit();
            TestLookup(200).wire(&chain);
            var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = fail_at });
            var mem: RecordMemory = undefined;
            mem.init(failing.allocator(), .{});
            defer mem.deinit();
            var skips: ProcessingHandler.Skips = .{};
            const got = ProcessingHandler.applyOperatorChain(chain.ops[0..chain.n], input, 0, &mem, &skips);
            if (failing.has_induced_failure) {
                try std.testing.expectError(error.OutOfMemory, got);
                try std.testing.expect(!mem.changed_state);
                fail_at += 1;
                continue;
            }
            var text: std.ArrayList(u8) = .empty;
            defer text.deinit(std.testing.allocator);
            for ((try got).?) |r| try text.print(std.testing.allocator, "{s}={s};", .{ r.key, r.value });
            if (fail_at == std.math.maxInt(usize)) {
                try std.testing.expect(text.items.len > 0);
                try want.appendSlice(std.testing.allocator, text.items);
                fail_at = 0;
                continue;
            }
            // Past its last allocation: as with memory to spare.
            try std.testing.expect(fail_at > 0);
            try std.testing.expectEqualStrings(want.items, text.items);
            break;
        }
    }
}

test "ProcessingHandler: an allocation refused inside an operator that then skips its record is too large, not a skip" {
    const Greedy = struct {
        fn process(_: *anyopaque, _: ProcessingRecord, ctx: *OperatorContext) anyerror!void {
            _ = ctx.allocator.alloc(u8, 1 << 20) catch {};
            return ctx.skip("couldn't read it");
        }
        fn name(_: *anyopaque) []const u8 {
            return "greedy";
        }
        fn close(_: *anyopaque) void {}
        const vtable: Operator.VTable = .{ .processElement = process, .getName = name, .close = close };
    };
    var none: u8 = 0;
    var ops = [_]Operator{.{ .ptr = &none, .vtable = &Greedy.vtable }};
    var skips: ProcessingHandler.Skips = .{};
    var mem: RecordMemory = undefined;
    mem.init(std.testing.allocator, .{ .bytes = 1 << 20 });
    defer mem.deinit();
    try std.testing.expectError(error.RecordTooLarge, ProcessingHandler.applyOperatorChain(&ops, "x", 0, &mem, &skips));
    try std.testing.expectEqual(@as(u32, 0), skips.n);
}

test "ProcessingHandler: an aggregate's new groups count toward their record, its table's growth doesn't, and a number key is short" {
    const Entry = definition.OperatorSpec.ConfigEntry;
    const by_k = definition.OperatorSpec{ .type_name = "keyby", .name = "k", .config = &[_]Entry{.{ .key = "key_expression", .value = "$.k" }} };
    const count = definition.OperatorSpec{ .type_name = "aggregate", .name = "a", .config = &[_]Entry{.{ .key = "function", .value = "count" }} };
    // Far more groups than the limit has room for, one a record: every small
    // record passes, the one that makes the table grow too.
    {
        var chain = try TestChain.init(&.{ by_k, count });
        defer chain.deinit();
        var mem: RecordMemory = undefined;
        mem.init(std.testing.allocator, .{ .bytes = 16 * 1024 });
        defer mem.deinit();
        for (0..2_000) |i| {
            mem.begin();
            var ib: [64]u8 = undefined;
            const input = try std.fmt.bufPrint(&ib, "{{\"k\":\"user-{d}\"}}", .{i});
            var skips: ProcessingHandler.Skips = .{};
            _ = try ProcessingHandler.applyOperatorChain(chain.ops[0..chain.n], input, 0, &mem, &skips);
        }
    }
    // One record that makes many groups pays for each.
    {
        const by_item = definition.OperatorSpec{ .type_name = "flatmap", .name = "fm", .config = &[_]Entry{ .{ .key = "array_field", .value = "$.items" }, .{ .key = "element_key", .value = "$.k" } } };
        var chain = try TestChain.init(&.{ by_item, count });
        defer chain.deinit();
        var mem: RecordMemory = undefined;
        mem.init(std.testing.allocator, .{});
        defer mem.deinit();
        var skips: ProcessingHandler.Skips = .{};
        const records = (try ProcessingHandler.applyOperatorChain(chain.ops[0..chain.n], "{\"items\":[{\"k\":1e300},{\"k\":2.5},{\"k\":7}]}", 0, &mem, &skips)).?;
        const held = mem.meter.held;
        try std.testing.expectEqualStrings("1e300", records[0].key);
        try std.testing.expectEqualStrings("2.5", records[1].key);
        try std.testing.expectEqualStrings("7", records[2].key);
        // The same record again makes no group, and holds less by three.
        mem.begin();
        _ = try ProcessingHandler.applyOperatorChain(chain.ops[0..chain.n], "{\"items\":[{\"k\":1e300},{\"k\":2.5},{\"k\":7}]}", 0, &mem, &skips);
        try std.testing.expect(mem.meter.held < held);
    }
}

test "ProcessingHandler: many small records that each cost little are too much for one record, whatever causes them" {
    const Entry = definition.OperatorSpec.ConfigEntry;
    const LIMIT = 1 << 20;
    const tiny = try testItems(2_000, "{\"id\":\"a\"}");
    defer std.testing.allocator.free(tiny);
    const rules = comptime blk: {
        @setEvalBranchQuota(100_000);
        var c: [200]Entry = undefined;
        for (0..100) |i| {
            c[2 * i] = .{ .key = std.fmt.comptimePrint("condition_{d}", .{i}), .value = "json:a=1" };
            c[2 * i + 1] = .{ .key = std.fmt.comptimePrint("tag_{d}", .{i}), .value = "t" };
        }
        break :blk c;
    };
    const holes = comptime @import("stdx").repeat("${$.id}", 100);
    const Case = struct { spec: definition.OperatorSpec, value: bool = false };
    for ([_]Case{
        .{ .spec = .{ .type_name = "classify", .name = "c", .config = &rules } },
        .{ .spec = .{ .type_name = "kv_lookup", .name = "kv", .config = &[_]Entry{.{ .key = "lookup_key", .value = holes }} } },
        // Its value is only read, never copied: a filter's.
        .{ .spec = .{ .type_name = "kv_lookup", .name = "kv", .config = &[_]Entry{.{ .key = "lookup_key", .value = "a" }} }, .value = true },
    }) |c| {
        var tags = definition.TagRegistry{};
        _ = tags.getOrCreate("t");
        const flat = try native_registry.create(std.testing.allocator, &test_flatmap, null);
        defer flat.deinit(std.testing.allocator);
        const made = try native_registry.create(std.testing.allocator, &c.spec, &tags);
        defer made.deinit(std.testing.allocator);
        if (made.backing == .kv_lookup) {
            if (c.value) TestLookup(8_000).wireOne(made.backing.kv_lookup) else TestLookup(1).wireOne(made.backing.kv_lookup);
        }
        var ops = [_]Operator{ flat.op, made.op };
        var mem: RecordMemory = undefined;
        // Room for the split alone, several times over.
        mem.init(std.testing.allocator, .{ .work = 8 * LIMIT });
        defer mem.deinit();
        var skips: ProcessingHandler.Skips = .{};
        _ = try ProcessingHandler.applyOperatorChain(ops[0..1], tiny, 0, &mem, &skips);
        mem.begin();
        try std.testing.expectError(error.RecordTooLarge, ProcessingHandler.applyOperatorChain(&ops, tiny, 0, &mem, &skips));
        try std.testing.expectEqual(record_memory.Meter.Past.work, mem.meter.past.?);
        var rb: [128]u8 = undefined;
        try std.testing.expectEqualStrings("its operators and sinks read more than 8 MiB for this one record", ProcessingHandler.pastLimit(&rb, &mem));
    }
}

test "ProcessingHandler: a long key shared by thousands of records counts for each" {
    const Entry = definition.OperatorSpec.ConfigEntry;
    const by_k = definition.OperatorSpec{ .type_name = "keyby", .name = "k", .config = &[_]Entry{.{ .key = "key_expression", .value = "$.k" }} };
    const count = definition.OperatorSpec{ .type_name = "aggregate", .name = "a", .config = &[_]Entry{ .{ .key = "function", .value = "count" }, .{ .key = "window", .value = "count" }, .{ .key = "window_size", .value = "1000000" } } };
    var chain = try TestChain.init(&.{ by_k, test_flatmap, count });
    defer chain.deinit();
    var input: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer input.deinit();
    try input.writer.writeAll("{\"k\":\"" ++ comptime @import("stdx").repeat("k", 50_000) ++ "\",\"items\":[1");
    for (0..2_000) |_| try input.writer.writeAll(",1");
    try input.writer.writeAll("]}");
    var mem: RecordMemory = undefined;
    mem.init(std.testing.allocator, .{});
    defer mem.deinit();
    var skips: ProcessingHandler.Skips = .{};
    try std.testing.expectError(error.RecordTooLarge, ProcessingHandler.applyOperatorChain(chain.ops[0..chain.n], input.written(), 0, &mem, &skips));
    try std.testing.expectEqual(record_memory.Meter.Past.work, mem.meter.past.?);
}

test "ProcessingHandler: every operator counts at least what it is given and what it makes" {
    const Entry = definition.OperatorSpec.ConfigEntry;
    const input = "{\"id\":\"a\",\"n\":1,\"items\":[\"" ++ comptime @import("stdx").repeat("x", 50_000) ++ "\"]}";
    // One of each kind the registry makes: a kind added there and not here
    // fails the count below.
    const specs = [_]definition.OperatorSpec{
        test_flatmap,
        test_enrich,
        test_pass,
        .{ .type_name = "map", .name = "m", .config = &[_]Entry{.{ .key = "a", .value = "$.items" }} },
        .{ .type_name = "keyby", .name = "k", .config = &[_]Entry{.{ .key = "key_expression", .value = "$.id" }} },
        .{ .type_name = "filter", .name = "f", .config = &[_]Entry{.{ .key = "condition", .value = "not_empty" }} },
        .{ .type_name = "aggregate", .name = "a", .config = &[_]Entry{ .{ .key = "function", .value = "sum" }, .{ .key = "field", .value = "$.n" } } },
        .{ .type_name = "classify", .name = "c", .config = &[_]Entry{ .{ .key = "condition_0", .value = "not_empty" }, .{ .key = "tag_0", .value = "t" } } },
    };
    try std.testing.expectEqual(@typeInfo(native_registry.CreateResult.Backing).@"union".field_names.len, specs.len);
    var tags = definition.TagRegistry{};
    _ = tags.getOrCreate("t");
    for (specs) |spec| {
        const made = try native_registry.create(std.testing.allocator, &spec, &tags);
        defer made.deinit(std.testing.allocator);
        if (made.backing == .kv_lookup) TestLookup(1_000).wireOne(made.backing.kv_lookup);
        var ops = [_]Operator{made.op};
        var mem: RecordMemory = undefined;
        mem.init(std.testing.allocator, .{});
        defer mem.deinit();
        var skips: ProcessingHandler.Skips = .{};
        const records = (try ProcessingHandler.applyOperatorChain(&ops, input, 0, &mem, &skips)).?;
        // What it only passes on, it doesn't make.
        var least: usize = input.len;
        for (records) |r| {
            if (r.value.ptr != input.ptr) least += r.value.len;
        }
        try std.testing.expect(records.len > 0);
        try std.testing.expect(mem.meter.work >= least);
    }
}

test "ProcessingHandler: a record past the limit once an aggregate counted some of it says so, and the group keeps what it counted" {
    const Entry = definition.OperatorSpec.ConfigEntry;
    const flat = definition.OperatorSpec{ .type_name = "flatmap", .name = "fm", .config = &[_]Entry{ .{ .key = "array_field", .value = "$.items" }, .{ .key = "element_key", .value = "$.k" } } };
    const count = definition.OperatorSpec{ .type_name = "aggregate", .name = "a", .config = &[_]Entry{.{ .key = "function", .value = "count" }} };
    const enrich = definition.OperatorSpec{ .type_name = "kv_lookup", .name = "kv", .config = &[_]Entry{ .{ .key = "lookup_key", .value = "acct:${$.key}" }, .{ .key = "mode", .value = "enrich" } } };
    var chain = try TestChain.init(&.{ flat, count, enrich });
    defer chain.deinit();
    TestLookup(40_000).wire(&chain);
    const input = try testItems(100, "{\"k\":\"a\"}");
    defer std.testing.allocator.free(input);
    var mem: RecordMemory = undefined;
    mem.init(std.testing.allocator, .{ .bytes = 1 << 20 });
    defer mem.deinit();
    var skips: ProcessingHandler.Skips = .{};
    try std.testing.expectError(error.RecordTooLarge, ProcessingHandler.applyOperatorChain(chain.ops[0..chain.n], input, 0, &mem, &skips));
    try std.testing.expect(mem.changed_state);
    var rb: [128]u8 = undefined;
    try std.testing.expectEqualStrings("its operators needed more than 1 MiB for this one record; an aggregate had counted some of it", ProcessingHandler.pastLimit(&rb, &mem));
    try std.testing.expectEqual(@as(u64, 100), chain.made[1].backing.json_aggregate.getGroup("a").?.count);
    // A window of one record keeps nothing from it.
    const each = definition.OperatorSpec{ .type_name = "aggregate", .name = "a", .config = &[_]Entry{ .{ .key = "function", .value = "count" }, .{ .key = "window", .value = "count" }, .{ .key = "window_size", .value = "1" } } };
    var one = try TestChain.init(&.{each});
    defer one.deinit();
    mem.begin();
    const out = (try ProcessingHandler.applyOperatorChain(one.ops[0..one.n], "{\"k\":\"a\"}", 0, &mem, &skips)).?;
    try std.testing.expectEqual(@as(usize, 1), out.len);
    try std.testing.expect(!mem.changed_state);
}

test "ProcessingHandler: an operator's output numbers print in a form operators read as numbers" {
    const Entry = definition.OperatorSpec.ConfigEntry;
    const map_cfg = [_]Entry{.{ .key = "value", .value = "$.value" }};
    const agg_cfg = [_]Entry{ .{ .key = "function", .value = "sum" }, .{ .key = "field", .value = "$.value" } };
    for ([_][]const Entry{ &map_cfg, &agg_cfg }, [_][]const u8{ "map", "aggregate" }) |cfg, kind| {
        var chain = try TestChain.init(&.{.{ .type_name = kind, .name = "o", .config = cfg }});
        defer chain.deinit();
        var mem: RecordMemory = undefined;
        mem.init(std.testing.allocator, .{});
        defer mem.deinit();
        var skips: ProcessingHandler.Skips = .{};
        const out = (try ProcessingHandler.applyOperatorChain(chain.ops[0..chain.n], "{\"value\":1e300}", 0, &mem, &skips)).?;
        try std.testing.expect(std.mem.indexOf(u8, out[0].value, "\"value\":1e300") != null);
        try std.testing.expect(out[0].value.len < 64);
    }
}

test "ProcessingHandler: an operator that can't read its record skips it with a reason, counted, and the chain goes on" {
    const Entry = definition.OperatorSpec.ConfigEntry;
    const map_cfg = [_]Entry{.{ .key = "value", .value = "$.value" }};
    const filter_cfg = [_]Entry{.{ .key = "condition", .value = "json:value>1" }};
    const agg_cfg = [_]Entry{ .{ .key = "function", .value = "sum" }, .{ .key = "field", .value = "$.value" } };
    const flat_cfg = [_]Entry{.{ .key = "array_field", .value = "$.items" }};
    const kv_cfg = [_]Entry{.{ .key = "lookup_key", .value = "acct:${$.id}" }};
    const Case = struct { spec: definition.OperatorSpec, why: []const u8 };
    for ([_]Case{
        .{ .spec = .{ .type_name = "map", .name = "m", .config = &map_cfg }, .why = "map: the record isn't JSON it can read" },
        .{ .spec = .{ .type_name = "filter", .name = "f", .config = &filter_cfg }, .why = "filter: the record isn't JSON its json: condition can read" },
        .{ .spec = .{ .type_name = "aggregate", .name = "a", .config = &agg_cfg }, .why = "aggregate: the record isn't JSON it can read" },
        .{ .spec = .{ .type_name = "flatmap", .name = "fm", .config = &flat_cfg }, .why = "flatmap: the record isn't JSON it can read" },
        .{ .spec = .{ .type_name = "kv_lookup", .name = "kv", .config = &kv_cfg }, .why = "kv_lookup: the record isn't JSON its key template can read" },
    }) |c| {
        for ([_][]const u8{ "{\"value\":2,\"value\":3}", "not json", "{\"value\":\xff}" }) |input| {
            var chain = try TestChain.init(&.{c.spec});
            defer chain.deinit();
            var mem: RecordMemory = undefined;
            mem.init(std.testing.allocator, .{});
            defer mem.deinit();
            var skips: ProcessingHandler.Skips = .{};
            const records = (try ProcessingHandler.applyOperatorChain(chain.ops[0..chain.n], input, 0, &mem, &skips)).?;
            try std.testing.expectEqual(@as(usize, 0), records.len);
            try std.testing.expectEqual(@as(u32, 1), skips.n);
            try std.testing.expectEqualStrings(c.why, skips.why);
        }
    }
    // A key template's field the record lacks, or that isn't a string.
    for ([_][]const u8{ "{\"other\":\"a\"}", "{\"id\":7}" }) |input| {
        var kv_chain = try TestChain.init(&.{.{ .type_name = "kv_lookup", .name = "kv", .config = &kv_cfg }});
        defer kv_chain.deinit();
        var kv_mem: RecordMemory = undefined;
        kv_mem.init(std.testing.allocator, .{});
        defer kv_mem.deinit();
        var kv_skips: ProcessingHandler.Skips = .{};
        const records = (try ProcessingHandler.applyOperatorChain(kv_chain.ops[0..kv_chain.n], input, 0, &kv_mem, &kv_skips)).?;
        try std.testing.expectEqual(@as(usize, 0), records.len);
        try std.testing.expectEqual(@as(u32, 1), kv_skips.n);
        try std.testing.expectEqualStrings("kv_lookup: the record has no string field its key template names", kv_skips.why);
    }
    // An aggregate's field that isn't a number is a skip too; a whole number
    // past an i64 is read as the number it is.
    var chain = try TestChain.init(&.{.{ .type_name = "aggregate", .name = "a", .config = &agg_cfg }});
    defer chain.deinit();
    var mem: RecordMemory = undefined;
    mem.init(std.testing.allocator, .{});
    defer mem.deinit();
    var skips: ProcessingHandler.Skips = .{};
    _ = try ProcessingHandler.applyOperatorChain(chain.ops[0..chain.n], "{\"value\":\"high\"}", 0, &mem, &skips);
    try std.testing.expectEqualStrings("aggregate: the record's field isn't a number", skips.why);
    skips = .{};
    mem.begin();
    const big = (try ProcessingHandler.applyOperatorChain(chain.ops[0..chain.n], "{\"value\":10000000000000000000}", 0, &mem, &skips)).?;
    try std.testing.expectEqual(@as(u32, 0), skips.n);
    try std.testing.expectEqual(@as(?f64, 1e19), ProcessingHandler.outputValue(big[0].value));
}

test "ProcessingHandler: an operator's record gives a TS sink its value only as a finite top-level number" {
    try std.testing.expectEqual(@as(?f64, 2.5), ProcessingHandler.outputValue("{\"value\":2.5}"));
    try std.testing.expectEqual(@as(?f64, -3), ProcessingHandler.outputValue("{\"count\":1,\"value\":-3}"));
    for ([_][]const u8{ "{\"value\":\"2.5\"}", "{}", "{\"value\":null}", "{\"value\":1e400}", "{\"v\":{\"value\":1}}", "[1]", "2.5", "{\"value\":" }) |rec|
        try std.testing.expectEqual(@as(?f64, null), ProcessingHandler.outputValue(rec));
}

test "ProcessingHandler: a TS source record holds a measurement name of any length" {
    // Past the 512-byte buffer a point was built in, whose points were skipped.
    const name = comptime @import("stdx").repeat("\"", 600);
    const json = try ProcessingHandler.tsPointJson(std.testing.allocator, name, "value", 1.5, 7, "");
    defer std.testing.allocator.free(json);
    const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, json, .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings(name, parsed.value.object.get("measurement").?.string);
}

test "ProcessingHandler: a KV sink key is refused when there is none at all or it's too long, not dropped unseen" {
    var buf: [ProcessingHandler.MAX_SINK_KEY]u8 = undefined;
    try std.testing.expectEqualStrings("user:42", try ProcessingHandler.kvSinkKey(&buf, "user", ":", "42"));
    try std.testing.expectEqualStrings("42", try ProcessingHandler.kvSinkKey(&buf, "", ":", "42"));
    try std.testing.expectEqualStrings("user:", try ProcessingHandler.kvSinkKey(&buf, "user", ":", ""));
    try std.testing.expectError(error.NoKey, ProcessingHandler.kvSinkKey(&buf, "", ":", ""));
    // Past the old 1024-byte buffer, and still within a key.
    const long = comptime @import("stdx").repeat("k", 2000);
    try std.testing.expectEqual(@as(usize, 2005), (try ProcessingHandler.kvSinkKey(&buf, "user", ":", long)).len);
    const too_long = comptime @import("stdx").repeat("k", ProcessingHandler.MAX_SINK_KEY);
    try std.testing.expectError(error.KeyTooLong, ProcessingHandler.kvSinkKey(&buf, "user", ":", too_long));
    try std.testing.expectError(error.KeyTooLong, ProcessingHandler.kvSinkKey(&buf, "", ":", too_long ++ "k"));
}

test "ProcessingHandler: a KV sink record with no key, or one too long, is counted as dropped" {
    var batch: ProcessingHandler.Batch = .{ .w = .{ .buf = &.{} }, .r = .{ .buf = &.{} } };
    var buf: [ProcessingHandler.MAX_SINK_KEY]u8 = undefined;
    const bare: ProcessingHandler.SinkConfig = .{ .kind = .kv, .kv_separator = ":" };
    const prefixed: ProcessingHandler.SinkConfig = .{ .kind = .kv, .kv_key_prefix = "user", .kv_separator = ":" };
    try std.testing.expectEqualStrings("42", ProcessingHandler.kvSinkKeyOrDrop(&batch, &buf, bare, "42").?);
    try std.testing.expectEqual(@as(u32, 0), batch.rec_drops);
    try std.testing.expect(ProcessingHandler.kvSinkKeyOrDrop(&batch, &buf, bare, "") == null);
    try std.testing.expectEqual(@as(u32, 1), batch.rec_drops);
    const too_long = comptime @import("stdx").repeat("k", ProcessingHandler.MAX_SINK_KEY);
    try std.testing.expect(ProcessingHandler.kvSinkKeyOrDrop(&batch, &buf, prefixed, too_long) == null);
    try std.testing.expectEqual(@as(u32, 2), batch.rec_drops);
}

test "ProcessingHandler: a TS source record writes a non-finite value as null" {
    for ([_]f64{ std.math.inf(f64), -std.math.inf(f64), std.math.nan(f64) }) |v| {
        const json = try ProcessingHandler.tsPointJson(std.testing.allocator, "m", "value", v, 7, "");
        defer std.testing.allocator.free(json);
        try std.testing.expectEqualStrings("{\"measurement\":\"m\",\"field\":\"value\",\"value\":null,\"timestamp_ms\":7,\"tags\":{}}", json);
    }
}

test "processing: what a pipeline waits for, in words" {
    var buf: [160]u8 = undefined;
    const W = ProcessingHandler.Wait;
    const cases = [_]struct { w: W, says: []const u8 }{
        .{ .w = .{ .namespace = "orders" }, .says = "waiting for namespace orders" },
        .{ .w = .{ .halted = 2 }, .says = "waiting: sink shard 2 is halted" },
        .{ .w = .{ .older = .{ .stream = "events", .shard = 1 } }, .says = "reading nothing: stream events on shard 1 is older than the one this job read" },
        .{ .w = .{ .pressure = .{ .shard = 3, .stall = .{ .shard = 3, .cause = 4 }, .target = "jobs" } }, .says = "waiting for room on shard 3 (jobs)" },
        .{ .w = .{ .pressure = .{ .shard = 3, .stall = .{ .shard = 3, .cause = 4 }, .target = "" } }, .says = "waiting for room on shard 3" },
        .{ .w = .{ .pressure = .{ .shard = 3, .stall = .{ .shard = 3, .cause = 1 }, .target = "jobs" } }, .says = "waiting: writes to shard 3 are queued: it is halted" },
        .{ .w = .{ .pressure = .{ .shard = 3, .stall = .{ .shard = 3, .cause = 3 }, .target = "" } }, .says = "waiting: writes to shard 3 are queued: it cannot flush to disk" },
        .{ .w = .{ .outbox = .{ .to = 1, .bytes = 130 << 20, .cap = 128 << 20 } }, .says = "waiting: the outbox to shard 1 is full (130 MiB of 128 MiB)" },
        .{ .w = .{ .outbox = .{ .to = 1, .bytes = 70 << 10, .cap = 64 << 10, .cause = .no_leader } }, .says = "waiting: the outbox to shard 1 is full (70 KiB of 64 KiB): it hasn't answered for 10 s" },
        .{ .w = .{ .outbox = .{ .to = 2, .bytes = 9 << 20, .cap = 8 << 20, .cause = .target_full } }, .says = "waiting: the outbox to shard 2 is full (9 MiB of 8 MiB): it has a full target" },
        .{ .w = .{ .outbox = .{ .to = null, .bytes = 1 << 30, .cap = 1 << 30 } }, .says = "waiting: this shard's outboxes are full (1024 MiB of 1024 MiB)" },
        .{ .w = .{ .share = .{ .to = 3, .namespace = "orders", .bytes = 48 << 20, .cap = 64 << 20 } }, .says = "waiting: namespace orders holds its share of the outbox to shard 3 (48 MiB of 64 MiB)" },
        .{ .w = .{ .share = .{ .to = null, .namespace = "orders", .bytes = 192 << 20, .cap = 256 << 20 } }, .says = "waiting: namespace orders holds its share of this shard's outboxes (192 MiB of 256 MiB)" },
        .{ .w = .log, .says = "waiting for room in this shard's log" },
        .{ .w = .{ .operators = "out of memory" }, .says = "waiting: its operators couldn't be rebuilt: out of memory" },
    };
    for (cases) |c| try std.testing.expectEqualStrings(c.says, ProcessingHandler.waitText(c.w, &buf));
}

var test_why_buf: [256]u8 = undefined;

/// A processing_submit value for a job in "default", batch size 0.
fn testSubmitValue(buf: []u8, status: ProcessingHandler.JobStatus, yaml: []const u8) []const u8 {
    return sinks_machine.encodeSubmit(buf, status, 0, "default", yaml).?;
}

test "ProcessingHandler: a stored definition that no longer parses is kept as failed, with its definition and reason" {
    const yaml =
        \\kind: Processing
        \\name: ranged
        \\sources:
        \\  - name: src
        \\    stream:
        \\      name: in
        \\      partitions: "0-4294967295"
        \\sinks:
        \\  - name: out
        \\    stream:
        \\      name: out
    ;
    var t: JobsTest = undefined;
    t.init(std.testing.allocator);
    defer t.deinit();
    _ = try t.submit("job-r", .running, yaml, 1);
    t.reconcile();
    const job = t.job("job-r").?;
    try std.testing.expectEqual(ProcessingHandler.JobStatus.failed, job.status);
    try std.testing.expect(std.mem.indexOf(u8, job.failure_owned, "partitions") != null);
    try std.testing.expectEqualStrings(yaml, job.yaml_owned);
    try std.testing.expectEqual(@as(usize, 0), t.h.pipelines.count());
    try std.testing.expectEqual(@as(u64, 1), t.h.failed_jobs);

    // The same submit again is still one failed job.
    _ = try t.submit("job-r", .running, yaml, 1);
    t.reconcile();
    try std.testing.expectEqual(@as(u64, 1), t.h.failed_jobs);
    // Cancelling it is refused: it stays failed, and counted.
    const out = try t.apply(.processing_cancel, "job-r", &.{@backingInt(ProcessingHandler.JobStatus.cancelled)});
    try std.testing.expectEqualStrings("job isn't running (it is failed)", out.refused().?.refusal.message);
    t.reconcile();
    try std.testing.expectEqual(ProcessingHandler.JobStatus.failed, t.job("job-r").?.status);
    try std.testing.expectEqual(@as(u64, 1), t.h.failed_jobs);
}

test "ProcessingHandler: stopping a stopped job succeeds and changes nothing; cancelling it is refused" {
    var t: JobsTest = undefined;
    t.init(std.testing.allocator);
    defer t.deinit();
    _ = try t.submit("job-s", .running, "kind: Processing\nname: s\nsources: [{stream: {name: in}}]\nsinks: [{stream: {name: out}}]\n", 1);
    const stop = &[_]u8{@backingInt(ProcessingHandler.JobStatus.stopped)};
    try std.testing.expect((try t.apply(.processing_stop, "job-s", stop)).refused() == null);
    // A second stop, raced with the first, is a no-op.
    try std.testing.expect((try t.apply(.processing_stop, "job-s", stop)).refused() == null);
    try std.testing.expectEqual(ProcessingHandler.JobStatus.stopped, t.job("job-s").?.status);

    const out = try t.apply(.processing_cancel, "job-s", &.{@backingInt(ProcessingHandler.JobStatus.cancelled)});
    const refused = out.refused().?;
    try std.testing.expect(refused.status == .conflict);
    try std.testing.expectEqualStrings("job isn't running (it is stopped)", refused.refusal.message);
    try std.testing.expectEqual(ProcessingHandler.JobStatus.stopped, t.job("job-s").?.status);
}

test "ProcessingHandler: a failure reason is kept up to 1 KiB, cut on a character and marked" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    try std.testing.expectEqualStrings("bad key", try sinks_machine.boundedReason(arena.allocator(), "bad key"));

    // A 2-byte character straddles the cut.
    var long: [2000]u8 = @splat('x');
    const cut_at = ProcessingHandler.MAX_FAILURE_REASON - "... (cut)".len;
    long[cut_at - 1] = 0xC3;
    long[cut_at] = 0xA9;
    const cut = try sinks_machine.boundedReason(arena.allocator(), &long);
    try std.testing.expect(cut.len <= ProcessingHandler.MAX_FAILURE_REASON);
    try std.testing.expect(std.unicode.utf8ValidateSlice(cut));
    try std.testing.expect(std.mem.endsWith(u8, cut, "x... (cut)"));
}

test "ProcessingHandler: a submit past the shard's job limit is refused in log order" {
    const yaml =
        \\kind: Processing
        \\name: one
        \\sources:
        \\  - name: src
        \\    stream:
        \\      name: in
        \\sinks:
        \\  - name: out
        \\    stream:
        \\      name: out
    ;
    var t: JobsTest = undefined;
    t.init(std.testing.allocator);
    defer t.deinit();
    sinks_machine.max_jobs = 1;
    defer sinks_machine.max_jobs = 10_000;
    for ([_]struct { []const u8, bool }{ .{ "job-1", false }, .{ "job-2", true }, .{ "job-1", false } }) |c| {
        const out = try t.submit(c[0], .stopped, yaml, 0);
        try std.testing.expectEqual(c[1], out.refused() != null);
        try std.testing.expectEqual(@as(usize, 1), t.jobs());
    }
    try std.testing.expect(t.job("job-2") == null);
}

test "ProcessingHandler: a remove is refused while its job runs, and frees the slot once it doesn't" {
    var t: JobsTest = undefined;
    t.init(std.testing.allocator);
    defer t.deinit();
    sinks_machine.max_jobs = 1;
    defer sinks_machine.max_jobs = 10_000;
    _ = try t.submit("job-1", .running, lookup_yaml, 1);
    t.reconcile();
    try std.testing.expect(t.h.pipelines.contains("job-1"));

    // Running: refused in log order, and nothing changes.
    const running = (try t.apply(.processing_remove, "job-1", "")).refused().?;
    try std.testing.expectEqual(proto.StatusCode.conflict, running.status);
    try std.testing.expectEqual(proto.Reason.job_running, running.refusal.reason);
    try std.testing.expect(t.job("job-1") != null);

    // At the limit, a cancelled job still holds its slot.
    try std.testing.expect((try t.apply(.processing_cancel, "job-1", &.{@backingInt(ProcessingHandler.JobStatus.cancelled)})).refused() == null);
    try std.testing.expect((try t.submit("job-2", .stopped, lookup_yaml, 2)).refused() != null);
    // Its pipeline goes once the leader sees it cancelled.
    t.reconcile();
    try std.testing.expectEqual(@as(usize, 0), t.h.pipelines.count());

    // Another namespace's remove finds no such job, on every replica.
    const elsewhere = (try t.applyIn(.processing_remove, .of(16), "job-1", "", 0)).refused().?;
    try std.testing.expectEqual(proto.StatusCode.not_found, elsewhere.status);
    try std.testing.expect(t.job("job-1") != null);

    // Removed: the job and its slot are gone.
    try std.testing.expect((try t.apply(.processing_remove, "job-1", "")).refused() == null);
    try std.testing.expectEqual(@as(usize, 0), t.jobs());
    try std.testing.expect((try t.submit("job-2", .stopped, lookup_yaml, 3)).refused() == null);
    try std.testing.expect(t.job("job-2") != null);

    // A second remove, or a stop or cancel taken before the remove applied,
    // finds no job: refused as not found, never a halt.
    for ([_]EntryType{ .processing_remove, .processing_stop, .processing_cancel }) |etype| {
        const gone = (try t.apply(etype, "job-1", &.{@backingInt(ProcessingHandler.JobStatus.stopped)})).refused().?;
        try std.testing.expectEqual(proto.StatusCode.not_found, gone.status);
    }
}

test "ProcessingHandler: removing a failed job un-counts it" {
    const yaml =
        \\kind: Processing
        \\name: ranged
        \\sources:
        \\  - name: src
        \\    stream:
        \\      name: in
        \\      partitions: "0-4294967295"
        \\sinks:
        \\  - name: out
        \\    stream:
        \\      name: out
    ;
    var t: JobsTest = undefined;
    t.init(std.testing.allocator);
    defer t.deinit();
    _ = try t.submit("job-f", .running, yaml, 1);
    t.reconcile();
    try std.testing.expectEqual(ProcessingHandler.JobStatus.failed, t.job("job-f").?.status);
    try std.testing.expectEqual(@as(u64, 1), t.h.failed_jobs);
    try std.testing.expect((try t.apply(.processing_remove, "job-f", "")).refused() == null);
    t.reconcile();
    try std.testing.expectEqual(@as(u64, 0), t.h.failed_jobs);
    try std.testing.expect(t.job("job-f") == null);
}

test "ProcessingHandler: every op naming a job routes by its id's slot; a submit is routed by the shard, from its definition" {
    const Dispatch = @import("../node/dispatcher.zig").Dispatcher;
    var d = Dispatch.init();
    ProcessingHandler.register(&d);
    for ([_]proto.OpCode{ .processing_stop, .processing_cancel, .processing_status, .processing_remove }) |op| {
        try std.testing.expect(d.pre_route[@backingInt(op)].? == run_id_mod.preRouteByRunId);
        try std.testing.expect(d.shard_route[@backingInt(op)] == null);
    }
    try std.testing.expect(d.pre_route[@backingInt(proto.OpCode.processing_submit)] == null);
    try std.testing.expect(d.shard_route[@backingInt(proto.OpCode.processing_submit)] == null);
}

test "ProcessingHandler: a job's home is its first source's shard, hashed as a stream or TS op on it routes" {
    var h = ProcessingHandler.init(std.testing.allocator);
    defer h.deinit();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const stream_def = try parser.parseJobDefinitionWithNamespace(a, "kind: Processing\nsources: [{stream: {name: orders}}, {stream: {name: refunds}}]\nsinks: [{stream: {name: out}}]\n", "app", null);
    try std.testing.expectEqual(router.routeNsKey(.of(7), "orders"), h.homeHash(&stream_def, .of(7)).?);
    const ts_def = try parser.parseJobDefinitionWithNamespace(a, "kind: Processing\nsources: [{ts: {measurement: cpu}}]\nsinks: [{stream: {name: out}}]\n", "app", null);
    try std.testing.expectEqual(router.routeNsKey(.of(7), "cpu"), h.homeHash(&ts_def, .of(7)).?);
    // No id for the job's namespace yet, or for another namespace its first
    // source reads that this node doesn't have: no home yet.
    try std.testing.expect(h.homeHash(&stream_def, .invalid) == null);
    const other = try parser.parseJobDefinitionWithNamespace(a, "kind: Processing\nsources: [{stream: {name: orders, namespace: billing}}]\nsinks: [{stream: {name: out}}]\n", "app", null);
    try std.testing.expect(h.homeHash(&other, .of(7)) == null);
}

test "ProcessingHandler: kv_lookup reads its own shard's KV, whatever the key hashes to" {
    const allocator = std.testing.allocator;
    const TestKv = @import("../kv/machine.zig").TestKv;
    var t0 = TestKv.init(allocator);
    defer t0.deinit();
    var t1 = TestKv.init(allocator);
    defer t1.deinit();
    var kv0 = t0.state();
    var kv1 = t1.state();
    var h0 = kv_handler_mod.KVHandler.init(allocator, &kv0);
    _ = &kv1;

    var handler = ProcessingHandler.init(allocator);
    defer handler.deinit();
    handler.peer_shard_count = 2;
    const two_groups = @import("../node/layout.zig").Layout.forTest(2);
    handler.layout = &two_groups;
    handler.local_kv = &h0;

    // A key whose hash names shard 1, written here.
    var elsewhere: []const u8 = "";
    for ([_][]const u8{ "a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l" }) |c| {
        if (handler.peerShardId("default", c) == 1) elsewhere = c;
    }
    try std.testing.expect(elsewhere.len > 0);
    const Key = @import("../kv/state.zig").Key;
    var kbuf: [@import("../protocol/limits.zig").MAX_KV_KEY]u8 = undefined;
    try t0.put(Key.init(&kbuf, .default, elsewhere).stored, "here", 0);
    try t1.put(Key.init(&kbuf, .default, "only-there").stored, "there", 0);

    try std.testing.expectEqualStrings("here", (try ProcessingHandler.shardKvLookup(&handler, "default", elsewhere, null)).?);
    try std.testing.expect(try ProcessingHandler.shardKvLookup(&handler, "default", "only-there", null) == null);

    // The longest key a KV holds is looked up; a byte more is no key, and
    // never reaches the KV: whether the template or the record makes it.
    const longest = comptime @import("stdx").repeat("k", @import("../protocol/limits.zig").MAX_QUALIFIED_KEY);
    try t0.put(Key.init(&kbuf, .default, longest).stored, "here", 0);
    const Entry = definition.OperatorSpec.ConfigEntry;
    const too_long = "kv_lookup: the record's lookup key is longer than 4096 bytes";
    for ([_]struct { []const u8, []const u8, ?[]const u8 }{
        .{ longest, "{}", null },
        .{ longest ++ "k", "{}", too_long },
        .{ "${$.id}", "{\"id\":\"" ++ longest ++ "\"}", null },
        .{ "${$.id}", "{\"id\":\"" ++ longest ++ "k\"}", too_long },
        .{ "k${$.id}", "{\"id\":\"" ++ longest ++ "\"}", too_long },
        .{ "${$.id}", "{\"id\":\"\"}", "kv_lookup: the record's lookup key is empty" },
    }) |c| {
        const cfg = [_]Entry{.{ .key = "lookup_key", .value = c[0] }};
        var chain = try TestChain.init(&.{.{ .type_name = "kv_lookup", .name = "kv", .config = &cfg }});
        defer chain.deinit();
        chain.made[0].backing.kv_lookup.setLookupFn(ProcessingHandler.shardKvLookup, @ptrCast(&handler));
        var mem: RecordMemory = undefined;
        mem.init(std.testing.allocator, .{});
        defer mem.deinit();
        var skips: ProcessingHandler.Skips = .{};
        const records = (try ProcessingHandler.applyOperatorChain(chain.ops[0..chain.n], c[1], 0, &mem, &skips)).?;
        try std.testing.expectEqual(@as(usize, @intFromBool(c[2] == null)), records.len);
        try std.testing.expectEqual(@as(u32, @intFromBool(c[2] != null)), skips.n);
        if (c[2]) |why| try std.testing.expectEqualStrings(why, skips.why);
    }
}

test "ProcessingHandler: a lookup's search is counted by its key and how many keys there are, so many long keys that aren't there reach the work limit" {
    const allocator = std.testing.allocator;
    const Key = @import("../kv/state.zig").Key;
    var t = @import("../kv/machine.zig").TestKv.init(allocator);
    defer t.deinit();
    var kbuf: [@import("../protocol/limits.zig").MAX_KV_KEY]u8 = undefined;
    var name: [8]u8 = undefined;
    for (0..255) |i| try t.put(Key.init(&kbuf, .default, try std.fmt.bufPrint(&name, "n{d}", .{i})).stored, "v", 0);
    var kv = t.state();
    var h = kv_handler_mod.KVHandler.init(allocator, &kv);
    var handler = ProcessingHandler.init(allocator);
    defer handler.deinit();
    handler.local_kv = &h;

    const input = try testItems(2_000, "1");
    defer allocator.free(input);
    const longest = comptime @import("stdx").repeat("k", @import("../protocol/limits.zig").MAX_QUALIFIED_KEY);
    for ([_]struct { key: []const u8, fits: bool }{ .{ .key = "k", .fits = true }, .{ .key = longest, .fits = false } }) |c| {
        const cfg = [_]definition.OperatorSpec.ConfigEntry{.{ .key = "lookup_key", .value = c.key }};
        var chain = try TestChain.init(&.{ test_flatmap, .{ .type_name = "kv_lookup", .name = "kv", .config = &cfg } });
        defer chain.deinit();
        chain.made[1].backing.kv_lookup.setLookupFn(ProcessingHandler.shardKvLookup, @ptrCast(&handler));
        var mem: RecordMemory = undefined;
        mem.init(allocator, .{});
        defer mem.deinit();
        var skips: ProcessingHandler.Skips = .{};
        const ran = ProcessingHandler.applyOperatorChain(chain.ops[0..chain.n], input, 0, &mem, &skips);
        if (c.fits) {
            try std.testing.expectEqual(@as(usize, 0), (try ran).?.len);
        } else {
            try std.testing.expectError(error.RecordTooLarge, ran);
            try std.testing.expectEqual(record_memory.Meter.Past.work, mem.meter.past.?);
        }
    }
}

test "ProcessingHandler: a stored job naming more tags than a record carries starts no pipeline, and says why" {
    var yaml_buf: [4096]u8 = undefined;
    var t: JobsTest = undefined;
    t.init(std.testing.allocator);
    defer t.deinit();
    for ([_]usize{ 32, 33 }, [_][]const u8{ "job-fits", "job-past" }) |n, id| {
        var w: std.Io.Writer = .fixed(&yaml_buf);
        try w.writeAll("kind: Processing\nname: tagged\nsources: [{stream: {name: in}}]\nsinks: [");
        for (0..n) |i| try w.print("{{match: t{d}, stream: {{name: o{d}}}}}, ", .{ i, i });
        try w.writeAll("]\n");
        _ = try t.submit(id, .running, w.buffered(), 1);
    }
    t.reconcile();
    try std.testing.expectEqual(ProcessingHandler.JobStatus.running, t.job("job-fits").?.status);
    try std.testing.expectEqual(ProcessingHandler.JobStatus.failed, t.job("job-past").?.status);
    try std.testing.expect(std.mem.indexOf(u8, t.job("job-past").?.failure_owned, "\"t32\" is one too many") != null);
    try std.testing.expect(t.h.pipelines.contains("job-fits"));
    try std.testing.expect(!t.h.pipelines.contains("job-past"));
    // Each sink of the one that runs asks for a tag: none takes every record.
    for (t.h.pipelines.getPtr("job-fits").?.sinks) |snk| try std.testing.expect(snk.required_tags != 0);
}

const lookup_yaml =
    \\kind: Processing
    \\name: lookup
    \\sources:
    \\  - name: src
    \\    stream:
    \\      name: in
    \\operators:
    \\  - type: kv_lookup
    \\    name: l
    \\    lookup_key: k
    \\sinks:
    \\  - name: out
    \\    stream:
    \\      name: out
;

test "ProcessingHandler: replicas of different shard counts store the same status; only a leader that can't run it holds it" {
    var one: JobsTest = undefined;
    one.init(std.testing.allocator);
    defer one.deinit();
    var two: JobsTest = undefined;
    two.init(std.testing.allocator);
    defer two.deinit();
    two.h.peer_shard_count = 2;
    const two_groups = @import("../node/layout.zig").Layout.forTest(2);
    two.h.layout = &two_groups;
    for ([_]*JobsTest{ &one, &two }) |t| {
        const out = try t.submit("job-1", .running, lookup_yaml, 1);
        // Stored and running on both: the entry is all either read.
        try std.testing.expect(out.refused() == null);
        t.reconcile();
        try std.testing.expectEqual(ProcessingHandler.JobStatus.running, t.job("job-1").?.status);
        try std.testing.expectEqual(@as(u64, 0), t.h.failed_jobs);
    }
    try std.testing.expect(one.h.pipelines.contains("job-1"));
    try std.testing.expect(!one.job("job-1").?.held);
    try std.testing.expectEqual(@as(u64, 0), one.h.held_jobs);

    try std.testing.expect(!two.h.pipelines.contains("job-1"));
    const held = two.job("job-1").?;
    try std.testing.expect(held.held);
    try std.testing.expectEqualStrings("kv_lookup needs a one-shard server (--shards 1) until lookups can read other shards", held.held_owned);
    try std.testing.expectEqual(@as(u64, 1), two.h.held_jobs);

    // Applied again, it is still one held job.
    _ = try two.submit("job-1", .running, lookup_yaml, 2);
    two.reconcile();
    try std.testing.expect(two.job("job-1").?.held);
    try std.testing.expectEqual(@as(u64, 1), two.h.held_jobs);

    // The list says so, beside the status.
    var entry_buf: [1024]u8 = undefined;
    var w: std.Io.Writer = .fixed(&entry_buf);
    const listed = two.h.listedJob(.default, "job-1").?;
    try ProcessingHandler.writeEntry(&listed, &w);
    var r = @import("../util/wire.zig").WireReader.init(w.buffered());
    _ = r.readLengthPrefixed(u16).?;
    _ = r.readLengthPrefixed(u16).?;
    try std.testing.expectEqualStrings("RUNNING (held here: kv_lookup needs a one-shard server (--shards 1) until lookups can read other shards)", r.readLengthPrefixed(u16).?);

    // Stopped, it is no longer held.
    _ = try two.apply(.processing_stop, "job-1", &.{@backingInt(ProcessingHandler.JobStatus.stopped)});
    two.reconcile();
    try std.testing.expect(!two.job("job-1").?.held);
    try std.testing.expectEqual(@as(u64, 0), two.h.held_jobs);
}

test "ProcessingHandler: a submit stored as failed commits, and its answer says why" {
    var t: JobsTest = undefined;
    t.init(std.testing.allocator);
    defer t.deinit();
    const out = try t.submit("job-f", .running, "kind: Processing\nname: bad\nsources: [{stream: {name: in, partitions: \"0-1\"}}]\nsinks: [{stream: {name: out}}]\n", 1);
    // Stored, so it ran: its edge refuses it as failed (`answerSubmit`).
    try std.testing.expect(out.refused() == null);
    try std.testing.expect(std.mem.indexOf(u8, sinks_machine.submitFailure(&out).?, "partitions") != null);
    try std.testing.expectEqual(ProcessingHandler.JobStatus.failed, t.job("job-f").?.status);
    // A good one says nothing.
    const good = try t.submit("job-g", .running, "kind: Processing\nname: good\nsources: [{stream: {name: in}}]\nsinks: [{stream: {name: out}}]\n", 1);
    try std.testing.expect(sinks_machine.submitFailure(&good) == null);
}

test "ProcessingHandler: memory running out while a leader builds a job's pipelines never fails the job" {
    // One job per operator type, each reading two streams under an id long
    // enough that its pipeline keys outgrow a small buffer.
    const operators = [_][]const u8{
        "{type: kv_lookup, name: o, lookup_key: k}",
        "{type: keyby, name: o, key_expression: \"$.user.id\"}",
        "{type: aggregate, name: o, function: sum, field: \"$.amount\"}",
        "{type: map, name: o, user: \"$.user.name\", source: signup}",
        "{type: flatmap, name: o, array_field: \"$.order.items\", element_key: \"$.sku\"}",
    };
    const job_id = comptime @import("stdx").repeat("j", 300);
    for (operators) |op| {
        var t: JobsTest = undefined;
        t.init(std.testing.allocator);
        defer t.deinit();
        var yaml_buf: [512]u8 = undefined;
        const yaml = try std.fmt.bufPrint(&yaml_buf, "kind: Processing\nname: oom\nsources: [{{stream: {{name: a}}}}, {{stream: {{name: b}}}}]\noperators: [{s}]\nsinks: [{{stream: {{name: out}}}}]\n", .{op});
        try std.testing.expect((try t.submit(job_id, .running, yaml, 1)).refused() == null);
        // Each of the leader's allocations in turn fails; past the last, it
        // builds clean.
        var fail_index: usize = 0;
        while (true) : (fail_index += 1) {
            var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = fail_index });
            var h = ProcessingHandler.init(failing.allocator());
            defer h.deinit();
            h.store = &t.store;
            h.reconcileAt(1);
            // Running, held here or not, never failed; held with no
            // pipeline left, or running both. Or no run at all, for now.
            if (h.viewOf(.default, job_id)) |job| {
                try std.testing.expectEqual(ProcessingHandler.JobStatus.running, job.status);
                try std.testing.expectEqual(@as(u64, 0), h.failed_jobs);
                if (h.runs.contains(job_id)) try std.testing.expectEqual(@as(u32, if (job.held) 0 else 2), h.pipelines.count());
            }
            if (!failing.has_induced_failure) break;
        }
        try std.testing.expect(fail_index > 3);
    }
}

test "ProcessingHandler: a pipeline's copied config is freed once, and a build out of memory frees what it copied" {
    const src = definition.SourceSpec{ .name = "s", .stream = "raw", .namespace = "app", .batch_size = 0, .ts_measurement = "cpu", .ts_field = "v" };
    const sinks = [_]definition.SinkSpec{
        .{ .name = "k", .kind = .kv, .target = "", .namespace = "app", .key_prefix = "user", .separator = "-", .ttl_ms = null, .priority = 0 },
        .{ .name = "t", .kind = .ts, .target = "", .namespace = "", .key_prefix = "", .separator = "", .ttl_ms = null, .priority = 0, .ts_measurement = "m", .ts_tag_keys = &.{ "host", "h" }, .ts_field_keys = &.{ "load", "l" } },
    };
    const Build = struct {
        fn run(allocator: Allocator, s: *const definition.SourceSpec, k: []const definition.SinkSpec) !void {
            var pipe = try ProcessingHandler.makePipeState(allocator, s, k, 0);
            defer ProcessingHandler.freePipeStateFields(allocator, &pipe);
            try std.testing.expectEqualStrings("user", pipe.sinks[0].kv_key_prefix);
            try std.testing.expectEqualStrings("-", pipe.sinks[0].kv_separator);
            try std.testing.expectEqualStrings("", pipe.sinks[1].kv_separator);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Build.run, .{ &src, &sinks });
}

test "ProcessingHandler: a job reading two streams frees its tag registry once" {
    const allocator = std.testing.allocator;
    var handler = ProcessingHandler.init(allocator);
    defer handler.deinit();

    var def = try parser.parseJobDefinition(allocator,
        \\kind: Processing
        \\name: two-sources
        \\sources:
        \\  - name: a
        \\    stream: { name: in-a }
        \\  - name: b
        \\    stream: { name: in-b }
        \\sinks:
        \\  - name: out
        \\    stream: { name: out }
    , null);
    defer def.deinit(allocator);

    _ = handler.startPipelines("job-two", &def, &test_why_buf);
    try std.testing.expectEqual(@as(u32, 2), handler.pipelines.count());
}

test "ProcessingHandler: every namespace a running job reads or writes is on its definition's list" {
    const allocator = std.testing.allocator;
    var lookups: usize = 0;
    for (parser.NAMING_JOBS) |j| {
        var handler = ProcessingHandler.init(allocator);
        defer handler.deinit();
        var def = try parser.parseJobDefinitionWithNamespace(allocator, j[1], "acme", null);
        defer def.deinit(allocator);
        try std.testing.expect(handler.startPipelines("job", &def, &test_why_buf) == null);
        try std.testing.expectEqual(def.sources.items.len, handler.pipelines.count());
        const expectListed = struct {
            fn f(d: *const definition.JobDefinition, ns: []const u8) !void {
                var it = d.namespaces();
                while (it.next()) |n| if (std.mem.eql(u8, n, ns)) return;
                std.debug.print("{s} isn't on the list\n", .{ns});
                return error.TestUnexpectedResult;
            }
        }.f;
        var it = handler.pipelines.valueIterator();
        while (it.next()) |pipe| {
            try expectListed(&def, pipe.src_namespace);
            for (pipe.sinks) |snk| try expectListed(&def, snk.namespace);
            for (pipe.operator_backings) |b| switch (b.backing) {
                .kv_lookup => |op| {
                    lookups += 1;
                    try expectListed(&def, op.namespace);
                },
                // An operator that comes to read or write a namespace goes
                // above, and in `JobDefinition.namespaces`.
                .expr_filter, .passthrough, .json_keyby, .json_aggregate, .json_map, .json_flatmap, .classify => {},
            };
        }
    }
    try std.testing.expect(lookups > 0);
}

test "ProcessingHandler: a two-source job short of memory at any point leaves nothing behind" {
    var def = try parser.parseJobDefinition(std.testing.allocator,
        \\kind: Processing
        \\name: two-sources
        \\sources:
        \\  - name: a
        \\    stream: { name: in-a }
        \\  - name: b
        \\    stream: { name: in-b }
        \\sinks:
        \\  - name: out
        \\    stream: { name: out }
    , null);
    defer def.deinit(std.testing.allocator);

    var fail_index: usize = 0;
    while (true) : (fail_index += 1) {
        var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = fail_index });
        var handler = ProcessingHandler.init(failing.allocator());
        _ = handler.startPipelines("job-two", &def, &test_why_buf);
        const built = handler.pipelines.count();
        handler.deinit();
        if (!failing.has_induced_failure) {
            try std.testing.expectEqual(@as(u32, 2), built);
            break;
        }
    }
}

test "ProcessingHandler: waits, stalls and warnings are timed on the pipelines' clock, from just after boot" {
    var t: JobsTest = undefined;
    t.init(std.testing.allocator);
    defer t.deinit();
    // Under one poll interval and one warning interval: a monotonic clock
    // just after boot. A time from the wall clock would be decades past it.
    const Clock = struct {
        var ms: u64 = 500;
        fn now() u64 {
            return ms;
        }
    };
    t.h.mono_ms = Clock.now;
    _ = try t.submit("job-w", .running, "kind: Processing\nname: w\nsources: [{stream: {name: in}}]\nsinks: [{stream: {name: out}}]\n", 1);
    t.reconcile();
    const pipe = t.h.pipelines.getPtr("job-w").?;
    const run = t.h.runs.getPtr("job-w").?;
    t.h.ticking_job = "job-w";
    // Never counted, stalled or warned: each is due, though the clock is
    // under its interval.
    try std.testing.expect(500 - pipe.wait_counted_ms >= pipe.src_poll_ms);
    // A stall holds a pipeline 100 ms: at 50 ms of uptime, none holds it.
    try std.testing.expect(50 - pipe.stalled_ms >= 100);
    // A wait: counted, begun and said now.
    pipe.wait = .{ .namespace = "absent" };
    t.h.noteWait(null, pipe, true);
    try std.testing.expectEqual(@as(i64, 500), pipe.wait_counted_ms);
    try std.testing.expectEqual(@as(i64, 500), pipe.held_since_ms);
    try std.testing.expectEqual(@as(i64, 500), pipe.held_warn_ms);
    // Each warning says itself now.
    t.h.noteMemoryStall(pipe, "r0");
    try std.testing.expectEqual(@as(i64, 500), pipe.stalled_ms);
    try std.testing.expectEqual(@as(i64, 500), run.memory_warn_ms);
    // The same record stopping it again waits twice as long, up to 5 s, and
    // the status says since when; a record that passes ends it.
    Clock.ms = 12_500;
    for ([_]i64{ 200, 400, 800, 1_600, 3_200, 5_000, 5_000 }) |want| {
        t.h.noteMemoryStall(pipe, "r0");
        try std.testing.expectEqual(want, pipe.stall_wait_ms);
    }
    {
        pipe.wait = .none;
        const job = t.job("job-w").?;
        var nb: [512]u8 = undefined;
        try std.testing.expect(std.mem.startsWith(u8, t.h.liveNote(&job, &nb).?, "waiting for memory, for 12 s"));
    }
    pipe.passStall();
    t.h.noteMemoryStall(pipe, "r1");
    try std.testing.expectEqual(@as(i64, 100), pipe.stall_wait_ms);
    try std.testing.expectEqual(@as(i64, 12_500), pipe.stall_since_ms);
    Clock.ms = 500;
    t.h.noteChainError(null, error.TestFailure);
    try std.testing.expectEqual(@as(i64, 500), t.h.chain_warn_ms);
    t.h.noteDrop(null, "r0", "dropped");
    try std.testing.expectEqual(@as(i64, 500), run.drop_warn_ms);
    run.drop_warn_ms = ProcessingHandler.NEVER_MS;
    t.h.noteSkips(null, "r0", "skipped", 1);
    try std.testing.expectEqual(@as(i64, 500), run.drop_warn_ms);
    run.drop_warn_ms = ProcessingHandler.NEVER_MS;
    t.h.noteSinkDrops(null, 1, "stream sink 'out': refused");
    try std.testing.expectEqual(@as(i64, 500), run.drop_warn_ms);
}

/// Pipelines that all read from other shards and always want another page,
/// and those shards' answers, on a clock of the test's.
const PageLine = struct {
    h: ProcessingHandler,
    at: std.ArrayListUnmanaged(One) = .empty,
    now: i64 = 1_000,

    const One = struct {
        pipe: *ProcessingHandler.PipelineState,
        owner: u16,
        /// How long its shard takes to answer; null: never.
        takes_ms: ?i64,
        pages: u32 = 0,
        last_ms: i64 = 1_000,
        longest_ms: i64 = 0,
        /// Its last batch is in the log, not applied: it wants no turn.
        logged: bool = false,
    };

    fn init(places: u8) !PageLine {
        var l: PageLine = .{ .h = ProcessingHandler.init(std.testing.allocator) };
        l.h.page_places = places;
        // Pointers into it are kept: it must not grow.
        try l.h.pipelines.ensureTotalCapacity(1_100);
        return l;
    }

    fn deinit(l: *PageLine) void {
        l.at.deinit(std.testing.allocator);
        l.h.deinit();
    }

    fn add(l: *PageLine, ns: u32, owner: u16, takes_ms: ?i64) !usize {
        const gpa = std.testing.allocator;
        const src = definition.SourceSpec{ .name = "src", .stream = "in", .namespace = "default", .batch_size = 100 };
        var pipe = try ProcessingHandler.makePipeState(gpa, &src, &.{}, 0);
        pipe.ns = .of(ns);
        pipe.page_num = try l.h.turns.joined(gpa, pipe.ns);
        pipe.run_num = pipe.page_num;
        const key = try std.fmt.allocPrint(gpa, "p{d}", .{l.at.items.len});
        l.h.pipelines.putAssumeCapacity(key, pipe);
        try l.at.append(gpa, .{ .pipe = l.h.pipelines.getPtr(key).?, .owner = owner, .takes_ms = takes_ms });
        return l.at.items.len - 1;
    }

    /// 100 ms: what came is run at once, what timed out is given up, and the
    /// free places are given out.
    fn step(l: *PageLine) !void {
        const h = &l.h;
        l.now += 100;
        try h.clearDue();
        for (l.at.items) |*o| {
            if (o.pipe.read_seq != 0) {
                if (o.takes_ms != null and l.now - o.pipe.read_sent_ms >= o.takes_ms.? and !o.pipe.readExpired(l.now)) {
                    h.answered(o.pipe, o.owner, l.now);
                    h.endRead(o.pipe);
                    o.pages += 1;
                    o.longest_ms = @max(o.longest_ms, l.now - o.last_ms);
                    o.last_ms = l.now;
                } else if (o.pipe.readExpired(l.now)) h.readTimedOut(o.pipe, o.owner, l.now);
            }
            if (o.pipe.read_seq == 0) h.due.appendAssumeCapacity(.{ .key = "", .pipe = o.pipe, .owner = o.owner });
        }
        while (h.nextAsk()) |d| {
            d.asked = true;
            d.pipe.read_seq = 1;
            d.pipe.read_sent_ms = l.now;
            h.tookPlace(d.pipe, d.owner);
        }
        try l.placesHold();
    }

    /// 10 ms, in which one pipeline runs: a page kept waits for its turn, and
    /// a pipeline that ran sits the next tick out. One owned by shard 0 reads
    /// here.
    fn turn(l: *PageLine) !void {
        const h = &l.h;
        l.now += 10;
        try h.clearDue();
        for (l.at.items) |*o| {
            if (o.pipe.read_seq != 0 and l.now - o.pipe.read_sent_ms >= o.takes_ms.?) {
                h.answered(o.pipe, o.owner, l.now);
                o.pipe.kept = try h.allocator.dupe(u8, "page");
            }
            const logged = o.logged;
            o.logged = false;
            if (o.pipe.read_seq == 0 and !logged) h.due.appendAssumeCapacity(.{ .key = "", .pipe = o.pipe, .owner = o.owner });
        }
        var line = h.runLine(0);
        if (line.next()) |i| {
            const pipe = h.due.items[i].pipe;
            for (l.at.items) |*o| if (o.pipe == pipe) {
                h.ranTurn(pipe, pipe.kept.len > 0);
                h.endRead(pipe);
                o.logged = true;
                o.pages += 1;
                o.longest_ms = @max(o.longest_ms, l.now - o.last_ms);
                o.last_ms = l.now;
            };
        }
        while (h.nextAsk()) |d| {
            d.asked = true;
            d.pipe.read_seq = 1;
            d.pipe.read_sent_ms = l.now;
            h.tookPlace(d.pipe, d.owner);
        }
        try l.placesHold();
    }

    fn placesHold(l: *PageLine) !void {
        const h = &l.h;
        var used: usize = 0;
        for (l.at.items) |o| used += @intFromBool(o.pipe.hasPlace());
        try std.testing.expect(used <= h.page_places);
    }
};

test "ProcessingHandler: a shard that never answers and one that is always late hold up neither each other nor their namespace's other pipelines" {
    var l = try PageLine.init(2);
    defer l.deinit();
    for (0..3) |_| _ = try l.add(1, 1, null);
    const slow = try l.add(1, 2, 6_000);
    const well = try l.add(1, 3, 100);
    for (0..6_000) |_| try l.step();
    // One probe at a time: ten seconds for each silent pipeline, six for the
    // slow one, so a page for it every 36 s.
    try std.testing.expect(l.at.items[slow].pages >= 14);
    try std.testing.expect(l.h.late_shards.isSet(2));
    // The first reads take both places until they time out; after that one
    // place is never a probe's.
    try std.testing.expect(l.at.items[well].longest_ms <= 16_000);
    try std.testing.expect(l.at.items[well].pages > 2_000);
    // Answering in time ends it.
    l.at.items[slow].takes_ms = 100;
    for (0..500) |_| try l.step();
    try std.testing.expect(!l.h.late_shards.isSet(2));
}

test "ProcessingHandler: how many pipelines a namespace has doesn't lengthen another's wait for a page, and alone it may have every place" {
    var l = try PageLine.init(4);
    defer l.deinit();
    for (0..1_000) |_| _ = try l.add(1, 1, 200);
    for (0..10) |_| try l.step();
    var used: usize = 0;
    for (l.at.items) |o| used += @intFromBool(o.pipe.hasPlace());
    try std.testing.expectEqual(@as(usize, 4), used);
    // Its first read waits for one of the four to come free, no more.
    const other = try l.add(2, 1, 200);
    l.at.items[other].last_ms = l.now;
    for (0..600) |_| try l.step();
    try std.testing.expect(l.at.items[other].longest_ms <= 500);
    // And the thousand have had theirs in order: none two before another's one.
    var least: u32 = std.math.maxInt(u32);
    var most: u32 = 0;
    for (l.at.items[0..other]) |o| {
        least = @min(least, o.pages);
        most = @max(most, o.pages);
    }
    try std.testing.expect(most > 0 and most - least <= 1);
}

test "ProcessingHandler: a namespace's busy local pipelines don't lengthen another's wait for a page, nor do its own pages starve them" {
    var l = try PageLine.init(2);
    defer l.deinit();
    for (0..100) |_| _ = try l.add(1, 0, null);
    for (0..4) |_| _ = try l.add(1, 1, 10);
    const other = try l.add(2, 1, 10);
    for (0..2_000) |_| try l.turn();
    // A tick or two for each step of its read, not one for each of the hundred.
    try std.testing.expect(l.at.items[other].longest_ms <= 60);
    // A third of the turns each, at the least: theirs come round in 300.
    for (l.at.items[0..100]) |o| try std.testing.expect(o.pages > 0 and o.longest_ms <= 3_200);
}

test "ProcessingHandler: an odd place for a page isn't left empty when every namespace that waits has half" {
    var l = try PageLine.init(3);
    defer l.deinit();
    for (0..3) |_| for ([_]u32{ 1, 2 }) |ns| {
        _ = try l.add(ns, 1, 200);
    };
    try l.step();
    var used: usize = 0;
    for (l.at.items) |o| used += @intFromBool(o.pipe.hasPlace());
    try std.testing.expectEqual(@as(usize, 3), used);
}

test "ProcessingHandler: a run held for want of memory is built again a second later, though no job changed" {
    var t: JobsTest = undefined;
    t.init(std.testing.allocator);
    defer t.deinit();
    const Clock = struct {
        var ms: u64 = 10_000;
        fn now() u64 {
            return ms;
        }
    };
    t.h.mono_ms = Clock.now;
    _ = try t.submit("job-m", .running, "kind: Processing\nname: m\nsources: [{stream: {name: in}}]\nsinks: [{stream: {name: out}}]\n", 1);
    t.reconcile();
    // As if its build had run out of memory: held, its pipelines gone.
    t.h.dropPipelines("job-m");
    const run = t.h.runs.getPtr("job-m").?;
    t.h.holdJob("job-m", run, "a pipeline couldn't be built: out of memory");
    run.short = true;
    t.h.short_runs = true;
    t.h.short_at_ms = Clock.ms;
    // Within the second, though the jobs change: left as it is.
    _ = try t.submit("job-other", .stopped, "kind: Processing\nname: o\nsources: [{stream: {name: in}}]\nsinks: [{stream: {name: out}}]\n", 1);
    Clock.ms += ProcessingHandler.SHORT_RETRY_MS / 2;
    t.reconcile();
    try std.testing.expect(t.job("job-m").?.held);
    // A second after it went short: built again.
    Clock.ms += ProcessingHandler.SHORT_RETRY_MS / 2;
    t.reconcile();
    try std.testing.expect(!t.job("job-m").?.held);
    try std.testing.expect(t.h.pipelines.contains("job-m"));
    try std.testing.expect(!t.h.short_runs);
}

test "ProcessingHandler: a submit applied twice keeps one pipeline, under a key it owns" {
    const yaml =
        \\kind: Processing
        \\sources:
        \\  - name: src
        \\    stream:
        \\      name: in
        \\sinks:
        \\  - name: out
        \\    stream:
        \\      name: out
    ;
    var t: JobsTest = undefined;
    t.init(std.testing.allocator);
    defer t.deinit();
    for (0..2) |_| {
        _ = try t.submit("job-twice", .running, yaml, 1);
        t.reconcile();
    }
    try std.testing.expectEqual(@as(usize, 1), t.h.pipelines.count());
    try std.testing.expect(t.h.pipelines.contains("job-twice"));
}

test "ProcessingHandler: starting a part-started job again keeps the pipelines it has, and a long job id starts every source" {
    const allocator = std.testing.allocator;
    var handler = ProcessingHandler.init(allocator);
    defer handler.deinit();
    var def = try parser.parseJobDefinition(allocator,
        \\kind: Processing
        \\sources:
        \\  - name: a
        \\    stream: { name: in-a }
        \\  - name: b
        \\    stream: { name: in-b }
        \\sinks:
        \\  - name: out
        \\    stream: { name: out }
    , null);
    defer def.deinit(allocator);

    // Source 0's pipeline is missing, as if it failed to start.
    _ = handler.startPipelines("job-part", &def, &test_why_buf);
    const first = handler.pipelines.fetchRemove("job-part").?;
    var first_state = first.value;
    handler.freePipelineState(&first_state);
    allocator.free(first.key);
    const kept = handler.pipelines.getPtr("job-part\x001").?;

    _ = handler.startPipelines("job-part", &def, &test_why_buf);
    try std.testing.expectEqual(@as(u32, 2), handler.pipelines.count());
    try std.testing.expectEqual(kept, handler.pipelines.getPtr("job-part\x001").?);

    const long_id = comptime @import("stdx").repeat("j", 300);
    _ = handler.startPipelines(long_id, &def, &test_why_buf);
    try std.testing.expect(handler.pipelines.contains(long_id ++ "\x001"));
}

test "ProcessingHandler: list shows a failed job's reason, through the walk every server answers list with" {
    const yaml =
        \\kind: Processing
        \\name: ranged
        \\sources:
        \\  - name: src
        \\    stream:
        \\      name: in
        \\      partitions: "0-1"
        \\sinks:
        \\  - name: out
        \\    stream:
        \\      name: out
    ;
    var t: JobsTest = undefined;
    t.init(std.testing.allocator);
    defer t.deinit();
    _ = try t.submit("job-r", .running, yaml, 1);
    const reason = t.job("job-r").?.failure_owned;
    try std.testing.expect(reason.len > 0);

    // A definition that doesn't parse has no name of its own: the job's id stands in.
    var entry_buf: [1024]u8 = undefined;
    var w: std.Io.Writer = .fixed(&entry_buf);
    const listed = t.h.listedJob(.default, "job-r").?;
    try ProcessingHandler.writeEntry(&listed, &w);
    var r = @import("../util/wire.zig").WireReader.init(w.buffered());
    try std.testing.expectEqualStrings("job-r", r.readLengthPrefixed(u16).?);
    try std.testing.expectEqualStrings("job-r", r.readLengthPrefixed(u16).?);
    const status = r.readLengthPrefixed(u16).?;
    try std.testing.expect(std.mem.startsWith(u8, status, "FAILED: "));
    try std.testing.expectEqualStrings(reason, status["FAILED: ".len..]);
    try std.testing.expectEqual(@as(i64, 1), r.readI64().?);
}

test "ProcessingHandler: jobs that share a name are each listed" {
    var t: JobsTest = undefined;
    t.init(std.testing.allocator);
    defer t.deinit();
    const ids = [_][]const u8{ "job-a", "job-b", "job-c" };
    for (ids, 1..) |id, i| _ = try t.submit(id, .stopped, lookup_yaml, i);

    const page = ProcessingHandler.localScanJobs(@ptrCast(&t.h), .{ .name = "", .id = .default }, "", null, 0);
    try std.testing.expectEqual(ids.len, page.items.len);
    var seen: [ids.len]bool = @splat(false);
    for (page.items) |item| {
        const job = t.h.listedJob(.default, item).?;
        try std.testing.expectEqualStrings("lookup", job.name_owned);
        for (ids, 0..) |id, i| if (std.mem.eql(u8, id, job.job_id_owned)) {
            seen[i] = true;
        };
    }
    for (seen) |b| try std.testing.expect(b);
    try std.testing.expect(t.h.listedJob(.of(16), "job-a") == null);
}

test "processing: a job's status counts its TS sources' late points at the largest edge they report against, each field once" {
    const allocator = std.testing.allocator;
    var handler = ProcessingHandler.init(allocator);
    defer handler.deinit();
    const Src = struct {
        fn ts(measurement: []const u8, lateness_ms: u32) definition.SourceSpec {
            return .{ .kind = .ts, .name = "t", .stream = "", .namespace = "default", .batch_size = 0, .ts_measurement = measurement, .ts_field = "value", .ts_lateness_ms = lateness_ms };
        }
    };
    // Windows of 30 s and 20 s both report against the 30 s edge; the
    // 3 s one reports against 5 s, and its count past 30 s isn't carried
    // for it, so it isn't counted. Two sources reading cpu.value (say,
    // one host each) count its late points once: the count is the field's.
    const sources = [_]struct { key: []const u8, measurement: []const u8, lateness_ms: u32, late: u64 }{
        .{ .key = "job-a\x000", .measurement = "cpu", .lateness_ms = 30_000, .late = 5 },
        .{ .key = "job-a\x001", .measurement = "cpu", .lateness_ms = 3_000, .late = 9 },
        .{ .key = "job-a\x002", .measurement = "mem", .lateness_ms = 20_000, .late = 2 },
        .{ .key = "job-a\x003", .measurement = "cpu", .lateness_ms = 30_000, .late = 5 },
        .{ .key = "job-h", .measurement = "cpu", .lateness_ms = 2 * 3_600_000, .late = 4 },
    };
    for (sources) |s| {
        const src = Src.ts(s.measurement, s.lateness_ms);
        var pipe = try ProcessingHandler.makePipeState(allocator, &src, &.{}, 0);
        pipe.late_points = s.late;
        try handler.pipelines.put(try allocator.dupe(u8, s.key), pipe);
    }
    const stream_src = definition.SourceSpec{ .kind = .stream, .name = "s", .stream = "in", .namespace = "default", .batch_size = 0 };
    try handler.pipelines.put(try allocator.dupe(u8, "job-s"), try ProcessingHandler.makePipeState(allocator, &stream_src, &.{}, 0));

    const a = handler.runtimeOf("job-a", 0);
    try std.testing.expectEqual(@as(u64, 30_000), a.late_edge_ms);
    try std.testing.expectEqual(@as(u64, 7), a.late_points);
    // A window past every edge, or no TS source: no count.
    for ([_][]const u8{ "job-h", "job-s" }) |id| {
        const r = handler.runtimeOf(id, 0);
        try std.testing.expect(r.running);
        try std.testing.expectEqual(ProcessingHandler.Runtime.NO_LATE_EDGE, r.late_edge_ms);
        try std.testing.expectEqual(@as(u64, 0), r.late_points);
    }
}

test "processing: a TS source holds back its lateness window until its field has had no write, late or not, for that long" {
    var pipe: ProcessingHandler.PipelineState = undefined;
    pipe.lateness_ms = 3000;
    pipe.seen_writes = null;
    pipe.seen_known = false;
    pipe.seen_at_ms = 0;
    const w = 3 * std.time.ns_per_s;
    // Before the field is seen: held back, and the shard holding it says
    // from what (the first ask reads up to its newest less the window).
    try std.testing.expectEqual(w, pipe.holdBackNs(1000));
    // A field with no series has nothing to hold back.
    pipe.noteWrites(null, 1000);
    try std.testing.expectEqual(@as(u64, 0), pipe.holdBackNs(1000));
    pipe.noteWrites(1, 1000);
    try std.testing.expectEqual(w, pipe.holdBackNs(3999));
    try std.testing.expectEqual(@as(u64, 0), pipe.holdBackNs(4000));
    // Host a wrote t=100 s and stopped; host b uploads t=71..99 s, each one
    // late: every write restarts the clock, so the window holds and b's
    // points stay ahead of the cursor.
    for (0..29) |i| {
        const now: u64 = 5000 + 2000 * i;
        pipe.noteWrites(2 + i, now);
        try std.testing.expectEqual(w, pipe.holdBackNs(now + 2999));
    }
    // The same count again isn't a write.
    pipe.noteWrites(30, 70_000);
    try std.testing.expectEqual(@as(u64, 0), pipe.holdBackNs(61_000 + 3000));
    // A window of 0 never holds back.
    pipe.lateness_ms = 0;
    pipe.seen_known = false;
    try std.testing.expectEqual(@as(u64, 0), pipe.holdBackNs(0));

    const F = ts_machine.FieldValue;
    const max = std.math.maxInt(u64);
    try std.testing.expectEqual(max, ProcessingHandler.throughFor(null, w));
    try std.testing.expectEqual(max, ProcessingHandler.throughFor(F{ .newest_ns = 100 * std.time.ns_per_s }, 0));
    try std.testing.expectEqual(@as(u64, 97 * std.time.ns_per_s), ProcessingHandler.throughFor(F{ .newest_ns = 100 * std.time.ns_per_s }, w));
    // Under the window: from time 0, not wrapped.
    try std.testing.expectEqual(@as(u64, 0), ProcessingHandler.throughFor(F{ .newest_ns = std.time.ns_per_s }, w));
}

test "processing: a namespace may hold three quarters of an outbox, and past a quarter waits once the outbox is three quarters full" {
    const cap: u64 = 64 << 20;
    // Alone: up to three quarters.
    try std.testing.expect(!raft_node_mod.shareHeld(40 << 20, 40 << 20, cap));
    try std.testing.expect(raft_node_mod.shareHeld(48 << 20, 48 << 20, cap));
    // Two at 30 MiB and 20 MiB, past three quarters together: the heavier,
    // past its quarter, waits; the lighter, at its quarter, goes on.
    try std.testing.expect(raft_node_mod.shareHeld(30 << 20, 50 << 20, cap));
    try std.testing.expect(!raft_node_mod.shareHeld(16 << 20, 50 << 20, cap));
    // Below three quarters together, both go on.
    try std.testing.expect(!raft_node_mod.shareHeld(30 << 20, 40 << 20, cap));
    // Holding nothing never waits, however small the cap or full the outbox.
    try std.testing.expect(!raft_node_mod.shareHeld(0, 0, 1));
    try std.testing.expect(!raft_node_mod.shareHeld(0, 1 << 20, 1));
    try std.testing.expect(raft_node_mod.shareHeld(1, 1, 1));
}

/// A TS sink's tags for `record`, its fields read as the sink reads them.
fn sinkTagsOf(keys: []const u8, record: []const u8, buf: []u8, missing: *[]const u8) ![]const u8 {
    var r: ProcessingHandler.SinkRead = .{};
    const read = try r.read(record, keys, "", "value");
    return ProcessingHandler.computeTsSinkTags(keys, read[0 .. read.len - 1], buf, missing);
}

test "processing: a TS sink's tags are the record's, every one or none, and never cut short" {
    var buf: [ts_mod.MAX_TAG_STRING]u8 = undefined;
    var missing: []const u8 = "";
    const keys = "host\x00h\x00region\x00r";
    try std.testing.expectEqualStrings("host=a,region=eu", try sinkTagsOf(keys, "{\"h\":\"a\",\"r\":\"eu\"}", &buf, &missing));
    // A record without one of them: no point, naming the field it lacks.
    try std.testing.expectError(error.NoTagField, sinkTagsOf(keys, "{\"h\":\"a\"}", &buf, &missing));
    try std.testing.expectEqualStrings("r", missing);
    // A tag's field that isn't a string is none.
    try std.testing.expectError(error.NoTagField, sinkTagsOf(keys, "{\"h\":\"a\",\"r\":7}", &buf, &missing));
    // Tags up to what a read can name: `host=` and 1019 bytes is 1024, kept;
    // one more is dropped, rather than written under fewer.
    var long: [ts_mod.MAX_TAG_STRING + 16]u8 = undefined;
    const at_limit = try std.fmt.bufPrint(&long, "{{\"h\":\"{s}\"}}", .{@as([ts_mod.MAX_TAG_STRING - 5]u8, @splat('a'))});
    try std.testing.expectEqual(ts_mod.MAX_TAG_STRING, (try sinkTagsOf("host\x00h", at_limit, &buf, &missing)).len);
    const past = try std.fmt.bufPrint(&long, "{{\"h\":\"{s}\"}}", .{@as([ts_mod.MAX_TAG_STRING - 4]u8, @splat('a'))});
    try std.testing.expectError(error.TagsTooLong, sinkTagsOf("host\x00h", past, &buf, &missing));
    // A comma in a value would read as another tag.
    try std.testing.expectError(error.TagValueComma, sinkTagsOf(keys, "{\"h\":\"a,zz=q\",\"r\":\"eu\"}", &buf, &missing));
    try std.testing.expectEqualStrings("h", missing);
    // An `=` in a value is the value's.
    try std.testing.expectEqualStrings("host=a=b,region=eu", try sinkTagsOf(keys, "{\"h\":\"a=b\",\"r\":\"eu\"}", &buf, &missing));
    // Escapes decoded, nesting passed over: two values that differ by an
    // escaped quote stay two, and a nested `h` isn't the record's.
    try std.testing.expectEqualStrings("host=web\"1", try sinkTagsOf("host\x00h", "{\"h\":\"web\\\"1\"}", &buf, &missing));
    try std.testing.expectEqualStrings("host=y", try sinkTagsOf("host\x00h", "{\"meta\":{\"h\":\"x\"},\"h\":\"y\"}", &buf, &missing)); // A decoded control character: no read of a tag can name it.
    try std.testing.expectError(error.TagValueControl, sinkTagsOf("host\x00h", "{\"h\":\"a\\u0000b\"}", &buf, &missing));
    try std.testing.expectError(error.TagValueControl, sinkTagsOf("host\x00h", "{\"h\":\"a\\nb\"}", &buf, &missing));
    // Two tags reading one field each get it.
    try std.testing.expectEqualStrings("a=x,b=x", try sinkTagsOf("a\x00h\x00b\x00h", "{\"h\":\"x\"}", &buf, &missing));
}
