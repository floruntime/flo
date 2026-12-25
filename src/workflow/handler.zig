//! Workflow Handler — registers workflow opcodes with Dispatcher.
//!
//! Workflows are a Layer 2 "Intelligent Layer" that compose Layer 1 primitives
//! for durable, multi-step orchestration. The handler manages workflow
//! definition CRUD, run lifecycle, signals, and disable/enable.
//!
//! ## Opcode Range
//!
//!   Commands:   0x80–0x87, 0x8E–0x8F, 0x92
//!   Responses:  0x88–0x8D, 0x90–0x91, 0x93
//!
//! ## Wire Format
//!
//! Each command uses the standard Request format (namespace, key, value):
//!
//! | Command             | key               | value                               |
//! |---------------------|-------------------|-------------------------------------|
//! | workflow_create      | (unused)          | YAML definition                     |
//! | workflow_start       | workflow_name     | [ver_len:u16][ver][idem?][rid?][in]  |
//! | workflow_signal      | run_id            | [sig_len:u16][sig_type][payload...]  |
//! | workflow_cancel      | run_id            | reason (optional)                   |
//! | workflow_status      | run_id            | (empty)                             |
//! | workflow_history     | run_id            | on the op table (`workflow.history`) |
//! | workflow_list_runs   | workflow_name     | [limit:u32][status_len:u16][status][cursor_len:u16][cursor][search_len:u16][search] |
//! | workflow_get_def     | workflow_name     | version (optional)                  |
//! | workflow_disable     | workflow_name     | version (optional)                  |
//! | workflow_enable      | workflow_name     | version (optional)                  |
//! | workflow_list_defs   | (unused)          | (empty)                             |

const std = @import("std");
const client_names = @import("../protocol/names.zig");
const Allocator = std.mem.Allocator;
const log = @import("stdx").log;
const gate = @import("../budget/gate.zig");
const hq = @import("../budget/history_quota.zig");
const run_share = @import("../budget/run_share.zig");
const raft_node_mod = @import("../raft/node.zig");
const proto = @import("../protocol/proto.zig");
const dispatcher_mod = @import("../node/dispatcher.zig");
const system_ops = @import("../protocol/system_ops.zig");
const list_runs = @import("list_runs.zig");
const parser = @import("parser.zig");
const stream_names = @import("../stream/names.zig");

const definition = @import("definition.zig");
const cron_mod = @import("cron.zig");
const plan_types = @import("plan_types.zig");
const validator = @import("validator.zig");
const jsonpath = @import("jsonpath.zig");
const json_depth = @import("../util/json_depth.zig");
const event_batch = @import("event_batch.zig");
const wf_types = @import("types.zig");
const StepOutputMap = wf_types.StepOutputMap;

const shard_mod = @import("../node/shard.zig");
const connection_mod = @import("../node/connection.zig");
const StreamID = @import("../projection/stream.zig").StreamID;
const source_page = @import("../processing/source_page.zig");
const entry_mod = @import("../storage/ual/entry.zig");
const persistence_mod = @import("../storage/persistence.zig");
const Result = persistence_mod.Result;
const Partition = @import("../storage/partition.zig").Partition;
const Shard = shard_mod.Shard;
const Connection = connection_mod.Connection;
const ActionsHandler = @import("../actions/handler.zig").ActionsHandler;
const router = @import("../node/router.zig");
const ae = @import("../protocol/action_entries.zig");
const limits = @import("../protocol/limits.zig");
const he = @import("../protocol/history_entries.zig");
const calls_mod = @import("../actions/calls_machine.zig");
const wire_schema = @import("../protocol/schema.zig");
const StreamHandler = @import("../stream/handler.zig").StreamHandler;
const history_read = @import("../stream/history_read.zig");
const history_ops = @import("../node/history_ops.zig");
const table_run = @import("../node/table_run.zig");
const ops = @import("../protocol/ops.zig");
const history_machine = @import("../stream/history_machine.zig");
const bulk = @import("../stream/runs_delete.zig");
const waiter_pool_mod = @import("../node/waiter_pool.zig");
const runs_machine = @import("runs_machine.zig");
const progress_mod = @import("progress.zig");
const metrics_registry = @import("../metrics/registry.zig");
const GaveUp = metrics_registry.WorkflowMetrics.GaveUp;
const pacing = @import("pacing.zig");
const start_rate = @import("start_rate.zig");
const start_line = @import("start_line.zig");
const children_mod = runs_machine;
const contract_view = @import("../contract/view.zig");
const run_id_mod = @import("../node/run_id.zig");
const NamespaceId = @import("../namespace/table.zig").Id;
const NamespaceHandler = @import("../namespace/handler.zig").NamespaceHandler;
const defs_machine = @import("defs_machine.zig");
const contract_machine = @import("../contract/machine.zig");
const Store = @import("../contract/store.zig").Store;

const Dispatcher = dispatcher_mod.Dispatcher;
const Request = proto.Request;
const OpCode = proto.OpCode;

/// Cluster-local count of registered stream triggers across all shards on this
/// node. Lets the (cross-shard) stream-append path skip the trigger push-wake
/// broadcast entirely when no workflow watches any stream — zero overhead for
/// deployments that don't use stream triggers.
var global_stream_trigger_count: std.atomic.Value(u32) = std.atomic.Value(u32).init(0);

/// A workflow's key, in the handler's maps and its log entries alike: its
/// namespace's id, fixed width, then a workflow's name or a run's id. No
/// name can make one namespace's key another's.
pub const KEY_PREFIX: usize = 4;

/// `id ‖ name` into `buf`, which holds at least `KEY_PREFIX + name.len`.
pub fn writeKey(buf: []u8, id: NamespaceId, name: []const u8) []u8 {
    buf[0..KEY_PREFIX].* = id.bytes();
    @memcpy(buf[KEY_PREFIX..][0..name.len], name);
    return buf[0 .. KEY_PREFIX + name.len];
}

/// The namespace a key names. Every key leads with one (`writeKey`).
pub fn keyNamespace(key: []const u8) NamespaceId {
    return .of(std.mem.readInt(u32, key[0..KEY_PREFIX], .big));
}

/// The workflow name or run id a key holds after its namespace.
pub fn keyName(key: []const u8) []const u8 {
    return key[KEY_PREFIX..];
}

/// A key as a log line shows it: its name, then its namespace's id.
const ShownKey = struct {
    key: []const u8,

    pub fn format(self: ShownKey, w: *std.Io.Writer) std.Io.Writer.Error!void {
        if (self.key.len < KEY_PREFIX) return w.writeAll("(no key)");
        // Escaped: a run id may be the client's own choice.
        try w.print("{f} (namespace {d})", .{ client_names.escaped(keyName(self.key)), keyNamespace(self.key).int() });
    }
};

fn shown(key: []const u8) ShownKey {
    return .{ .key = key };
}

// ═══════════════════════════════════════════════════════════════════════════════
// WorkflowHandler
// ═══════════════════════════════════════════════════════════════════════════════

pub const WorkflowHandler = struct {
    /// A run waiting for its first step: its key in `runs` and the log
    /// index of its start.
    allocator: Allocator,
    /// The clock a stream trigger's poll and its read of another shard's
    /// stream run on: monotonic, so a wall-clock step can't stop a trigger
    /// polling. A test seam.
    mono_ms: *const fn () u64 = @import("stdx").time.monotonicMs,
    /// The clock a schedule's or trigger's start holds are timed on, from
    /// a start refused at apply (`startDecided`) to the polls that wait it
    /// out. A test seam.
    wall_clock_ms: *const fn () i64 = @import("stdx").time.milliTimestamp,

    /// Runs not ended that wait on nothing (`workflow.run`'s wait), by key,
    /// owned: a leader's index of applied state (`leadCaches`), kept as
    /// each run entry applies on it (`entryApplied`). They go in this map's
    /// order, not their starts'.
    to_step: std.StringHashMapUnmanaged(void) = .empty,
    /// Where the last pass over `to_step` stopped, so a burst of starts is
    /// walked once rather than from the top each pass.
    to_step_cursor: u32 = 0,
    /// The rev each run's step this leader logged in `stepping_term` was
    /// taken at, by key, owned: not decided again until it applies. Leader
    /// memory: a new term starts it empty.
    stepping: std.StringHashMapUnmanaged(u64) = .empty,
    stepping_term: u64 = 0,
    /// The index of the call retry this leader logged for each run, by key,
    /// owned, until it applies. The run's copy carries it too, but a copy
    /// whose step isn't logged is dropped, and a retry forgotten with it
    /// would be logged again each pass. Leader memory, kept with `stepping`.
    call_retrying: std.StringHashMapUnmanaged(u64) = .empty,
    /// Runs not ended that wait on a call, by key, owned: indexed like
    /// `to_step`, so the duty's cost follows the work in flight.
    parked: std.StringHashMapUnmanaged(void) = .empty,
    /// Parked runs whose call may need a step: one whose call record just
    /// changed, whose retry is due, or whose action was registered. Only
    /// these are looked at, so runs whose calls can't move cost nothing
    /// per tick. Keys owned.
    call_dirty: std.StringHashMapUnmanaged(void) = .empty,
    /// Where the last pass over `call_dirty` stopped.
    call_dirty_cursor: u32 = 0,
    /// The earliest timer armed for each parked run's call, by key, owned:
    /// a run looked at again arms none it already has.
    call_timer: std.StringHashMapUnmanaged(i64) = .empty,
    /// Allocations that failed through `passAllocator`, ever: a run's copy
    /// keeps the count it was taken at (`ranOut`).
    pass_failures: u64 = 0,
    /// When the log last said that memory ran out for a run (`sayNoMemory`),
    /// and for a definition's trigger or schedule.
    no_memory_said_ms: ?i64 = null,
    defs_no_memory_said_ms: ?i64 = null,
    /// Decisions taken (`takeRun`), each a copy built from what applied:
    /// what an idle pass must not grow.
    taken: u64 = 0,
    /// The most laps a second a definition may give its runs, on this node
    /// when it leads (`[workflows] max_lap_rate`): checked where a
    /// definition is taken, and held to when a run's pace is decided.
    max_lap_rate: u32 = pacing.DEFAULT_MAX_RATE,
    /// Runs whose next lap their pace put off (`pacing.zig`), due earliest
    /// first, keys owned; and each run's entry, keys owned. A heap entry
    /// another deferral replaced is stale and dropped when it pops. A
    /// leader's cache: nothing of it is logged, and a new leader decides
    /// again from each run's logged bucket.
    paced: std.PriorityQueue(Timer, void, timerCompare) = .empty,
    paced_runs: std.StringHashMapUnmanaged(PaceEntry) = .empty,
    /// How fast namespaces may start runs here when this node leads
    /// (`[workflows] start_rate` and the rest): read only by `takeStart`.
    start_limits: start_rate.Limits = .{},
    /// Tests that aren't about the start rate start runs as soon as a leader
    /// is ready, which an empty shard bucket would refuse; they turn it off.
    /// Never off outside tests.
    test_start_rate_off: bool = @import("builtin").is_test,
    /// The start buckets this leader decides from (`takeStart`): the
    /// shard's, and each namespace's by id, since `rate_ready_ms` in
    /// `rate_term`. Leader memory: each term seeds them again, a
    /// namespace's from its logged row.
    rate_term: u64 = 0,
    rate_ready_ms: i64 = 0,
    rate_shard: start_rate.Shard = start_rate.Shard.init(0),
    rate_ns: std.AutoHashMapUnmanaged(u32, start_rate.Ns) = .empty,
    /// Who starts next in each namespace with more to start than may start
    /// now, by id (`start_line.zig`); and the number the last source to join
    /// one took. Leader memory, begun again with the rate's (`rateBegin`).
    lines: std.AutoHashMapUnmanaged(u32, start_line.Line) = .empty,
    line_ids: u64 = 0,
    /// The pass over the lines (`serveStarts`), and the namespaces it goes
    /// round, by id.
    line_pass: u64 = 0,
    /// The namespace the next pass begins at, or the first past it.
    line_from: ?u32 = null,
    /// The shard's bucket, or a share of it, held a start since the pass
    /// began.
    line_shard_held: bool = false,
    /// The bytes of events the triggers may still parse this tick
    /// (`PARSE_BYTES`).
    parse_left: usize = PARSE_BYTES,
    /// The first namespace this pass with a trigger that waits for the next
    /// tick's.
    line_unparsed: ?u32 = null,
    /// A trigger's turn went on parsing alone.
    line_spent: bool = false,
    /// What the lines proposed and hasn't applied, in entries (`passRoom`).
    /// When a start stopped for that, for a full log or for a bound they will
    /// fill, `lines_stopped` is where the log was applied through: the next
    /// pass goes on once more has.
    lines_flying: u64 = 0,
    lines_stopped: ?u64 = null,
    line_order: std.ArrayListUnmanaged(u32) = .empty,
    /// The last namespace found with parent records: the next look goes on
    /// past it.
    line_scan: ?u32 = null,
    /// The namespace the next pass's looks at parent records begin at, or the
    /// first past it.
    looks_from: u32 = 0,
    /// The namespace that is first to ask for a page, or the first past it.
    page_from: u32 = 0,
    /// The pass that last gave up the asks past their deadline (`pageRoom`).
    asks_freed: ?u64 = null,
    /// What the pages the triggers' lines keep, and those asked for, may
    /// take of memory, over all of them (`PAGES_MAX`).
    page_bytes: usize = 0,
    /// The wait of the last start the rate held, for its caller to keep.
    rate_wait_ms: ?i64 = null,
    /// What held the start `rate_wait_ms` was last set for.
    rate_wait_by: start_rate.By = .namespace,
    /// The earliest a source the rate holds may start again: the loop
    /// sleeps no later (`nextStepDueInMs`). On `triggerNowMs`.
    rate_wake_ms: ?i64 = null,
    /// A step pass used up a page with more behind it: only a tick's pass
    /// asks for the next, so the loop wakes for one.
    page_wanted: bool = false,
    /// Looks over every namespace for a page to spare (`firstPage`).
    spare_looks: u64 = 0,
    /// The clock a test sets; the wall clock otherwise.
    test_now_ms: ?i64 = null,
    /// When a run's timer or signal deadline is due, earliest first, keys
    /// owned. An entry is checked against the run's wait as applied when it
    /// comes due, so one the run moved past is dropped then.
    timers: std.PriorityQueue(Timer, void, timerCompare) = .empty,
    /// Runs whose timer came due while their step was held, each with its
    /// hold, keys owned; and how many runs each hold holds. Each tick asks
    /// every hold once, not every run, and a hold that clears puts its runs
    /// back on `timers`, due then: so many runs held in one namespace take
    /// no other run's turn at the 64 due timers a pass handles. A run
    /// leaves when any entry of its own applies (its wait as applied arms
    /// what it needs) or the hold clears, so only live runs are held, once
    /// each. Leader memory (`clearCaches`).
    held: std.StringHashMapUnmanaged(Held) = .empty,
    /// Each hold's runs, keys borrowed from `held`: a hold that clears walks
    /// its own list alone, so no pass scans the whole held set, and one
    /// namespace's flapping hold costs another's nothing.
    held_by: std.AutoHashMapUnmanaged(Hold, std.ArrayListUnmanaged([]const u8)) = .empty,
    /// The namespaces whose quota may have eased since the last release
    /// pass (`Store.Eased`): only their quota holds are asked, so a pass
    /// with nothing eased asks none, and ordinary history traffic, which
    /// eases nothing, wakes no hold. Leader memory (`clearHeld`).
    quota_eased: @import("../contract/store.zig").Eased = .{},
    /// Runs held at their namespace's quota here, for the shard's gauge.
    quota_held_runs: u64 = 0,
    /// Each namespace's stretch at its quota here, as the log tells it
    /// (`noteQuotaEpisodes`). Leader memory (`clearHeld`).
    quota_episodes: std.AutoHashMapUnmanaged(u32, QuotaEpisode) = .empty,
    /// The lines `noteQuotaEpisodes` has logged, both kinds.
    quota_lines: u64 = 0,
    /// How many times in a row each run's timer step was refused at apply,
    /// keys owned: its recheck backs off, so a step refused the same way
    /// every time costs a log entry a minute, not a second. Cleared when an
    /// entry of the run's own applies. Leader memory (`clearCaches`).
    refusals: std.StringHashMapUnmanaged(u8) = .empty,
    /// Orphaned histories this leader's bulk deletes sent a drop for, this
    /// term: none is proposed again while its drop may be on the lane.
    orphans_sent: history_machine.OrphansSent = .{},
    /// Bulk deletes in flight, one per owner (`runsDeleteCall`).
    bulk_inflight: bulk.InFlight = .{},
    /// Orphans a bulk delete sent but couldn't note as sent (no memory).
    orphan_note_failures: u64 = 0,
    /// The cursor an answer at once gives back, held past the call's arena.
    bulk_cursor_out: [bulk.Cursor.MAX]u8 = undefined,
    /// An index couldn't keep an entry: the runs are walked again
    /// (`leadCaches`).
    rewatch: bool = false,
    /// Index rows a run list passed over (a Flo bug): its run gone, or its
    /// entry unlistable. Each kind is logged once, not every page.
    missing_runs: u64 = 0,
    missing_runs_logged: u32 = 0,
    unlistable_said: bool = false,
    /// The cancel this leader proposed last for a run, by key, owned: its
    /// end is counted when that entry applies. Leader memory.
    ending: std.StringHashMapUnmanaged(Ending) = .empty,
    /// Logs a cancel's completion. A seam so a test can make the log refuse.
    propose: *const fn (shard: *Shard, run_ns_key: []const u8, value: []const u8) anyerror!persistence_mod.ProposeResult = proposeCompletion,
    /// When this leader next looks for calls whose workflow run has ended,
    /// and the last call key it looked at.
    calls_sweep_at_ms: i64 = 0,
    calls_sweep_after: std.ArrayListUnmanaged(u8) = .empty,
    /// Children this leader has proposed a start or a refusal for in
    /// `child_starting_term`, by their parent record's key, at that entry's
    /// index: not proposed again while it may yet apply. Leader memory; a
    /// new term starts it empty.
    child_starting: std.StringHashMapUnmanaged(u64) = .empty,
    child_starting_term: u64 = 0,
    /// The schedules and triggers this shard last counted held.
    memory_held: u64 = 0,
    /// The same for the namespace's run-history quota.
    quota_held: u64 = 0,
    /// The same for the namespace's run limit and the shard's run budget.
    share_held: u64 = 0,
    /// Namespaces whose completed runs applied entries lowered since the
    /// schedule pass, and the trigger pass, last looked: each pass lets its
    /// share-held sources in them ask at once, then clears its own.
    share_eased_schedules: @import("../contract/store.zig").Eased = .{},
    share_eased_triggers: @import("../contract/store.zig").Eased = .{},
    /// Holds said in the log, one per episode.
    holds_said: u64 = 0,
    /// The schedules, triggers and namespaces' children the start rate
    /// held at the last count, and when the log last said so.
    rate_held: u64 = 0,
    rate_said_ms: ?i64 = null,
    /// Lines the log said for them.
    rate_said: u64 = 0,

    /// The shard's contract state, where the definitions machine keeps each
    /// workflow (`defs_machine.zig`), keyed `writeKey`: namespace id ‖ name.
    store: ?*Store = null,
    /// The shard's stream handler, which reads a run's history from the
    /// rows the stream machine keeps and the log they point into.
    history: ?*StreamHandler = null,
    /// A store of its own, for a handler built without a shard (tests).
    own_store: Store,
    /// What a definition applied here directly (`replayEntry`) stages in.
    def_scratch: std.heap.ArenaAllocator,
    /// The create index each definition's schedule and trigger were last
    /// built from (`syncProducers`), by definition key. A leader's cache.
    producers_built: std.StringHashMapUnmanaged(u64) = .empty,
    /// The term this node built its leader caches in (`leadCaches`); 0
    /// while it holds none.
    caches_term: u64 = 0,
    /// The store walk that builds the caches, a chunk a tick
    /// (`stepWalk`): the definitions, then the runs.
    walk: Walk = .idle,
    /// The key the walk goes on after; empty for the first chunk. Not
    /// allocated: a walk that lost its place would start over, and never end.
    walk_after_buf: [MAX_START_KEY]u8 = undefined,
    walk_after_len: usize = 0,
    /// When the definitions, and the runs, may next be walked again in this
    /// term (`stepWalk`), on `triggerNowMs`; and how many walks of the runs
    /// in a row ended with one lost.
    defs_walk_at_ms: i64 = std.math.minInt(i64),
    runs_walk_at_ms: i64 = std.math.minInt(i64),
    runs_walks_failed: u8 = 0,
    /// Above every page number a trigger dropped here has asked with: one
    /// built again takes no page its earlier self asked for.
    trigger_read_floor: u64 = 0,
    /// Whether the runs are walked after the definitions: not when only
    /// the definitions are read again (`producers_lost`).
    walk_runs_next: bool = false,
    /// The term's first walk finished. Until then the leader steps no run
    /// and fires no trigger or schedule: what it hasn't read yet it would
    /// pass over, or fire again.
    caches_built: bool = false,
    /// A definition's trigger or schedule couldn't be built (out of
    /// memory): the definitions are walked again.
    producers_lost: bool = false,

    /// The runs this node has stepped while leading, by key (namespace id ‖
    /// run id): a working copy built from `workflow.run` when it takes one
    /// (`liveRun`), with the step it is at and what it waits for. Node
    /// memory, kept past a step-down: the run itself is the runs machine's.
    runs: std.StringHashMap(RunRecord),
    /// For tests: the copies `inspect` built, each owning its key.
    inspected: std.ArrayListUnmanaged(*RunRecord) = .empty,

    /// Active stream triggers, by their definitions' keys.
    /// Registered when a workflow with a `trigger:` block is created.
    stream_triggers: std.StringHashMap(StreamTriggerState),

    /// Set when a stream this shard watches was just appended to (via a
    /// peer's `stream_appended` wake flag or a local append). The next
    /// `tickStreamTriggers` force-polls all triggers, bypassing their poll
    /// timer — turning a polled (≤ batch_timeout_ms) latency into ~one tick.
    /// Single-threaded per shard (set/read only on the shard's reactor thread).
    triggers_dirty: bool = false,
    /// The index the next definition applied here directly takes (tests).
    direct_index: u64 = 0,
    /// This shard's namespace handler, whose table an applier reads a
    /// namespace's name from.
    namespaces: ?*const NamespaceHandler = null,

    /// Active interval/cron schedules, by their definitions' keys.
    /// Registered when a workflow with a `schedule:` block is created.
    schedules: std.StringHashMap(ScheduleState),

    /// Plan executor health, by (namespace id, workflow, plan, executor)
    /// (`healthKey`): health-weighted selection orders by it, and each
    /// executor's breaker is kept in it. Changed only by a step that logs
    /// (`applyPlanEffects`).
    plan_health: std.StringHashMap(plan_types.ExecutorHealth),
    /// Each plan's passes this leader has started (`healthKey` with no
    /// executor): where round-robin starts the next, and what random's
    /// shuffle is drawn from.
    plan_cursors: std.StringHashMap(u32),
    /// The term `plan_health` and `plan_cursors` were kept in: both are
    /// this leader's memory, and a new term starts without them, so a node
    /// leading again doesn't act on what it saw before (`planMemory`).
    selection_term: u64 = 0,

    /// The longest workflow name: its runs' history names it as its owner.
    pub const MAX_WORKFLOW_NAME_LEN: usize = 256;
    comptime {
        std.debug.assert(MAX_WORKFLOW_NAME_LEN == @import("../protocol/history_entries.zig").MAX_OWNER);
    }
    /// The longest key a create or start entry carries.
    pub const MAX_START_KEY: usize = 600;
    /// The longest run id a start may choose: its key is the namespace's id
    /// and the run id.
    pub const MAX_RUN_ID: usize = MAX_START_KEY - KEY_PREFIX;
    comptime {
        std.debug.assert(MAX_RUN_ID == runs_machine.MAX_RUN_ID);
    }

    pub const RunStatus = runs_machine.RunStatus;

    /// A definition as the store holds it: its slices point into the
    /// store, so they hold until the next apply.
    pub const DefinitionRecord = struct {
        name: []const u8,
        version: []const u8,
        yaml: []const u8,
        created_at_ms: i64,
        created_index: u64,
        idempotency: definition.IdempotencyMode,
        own_namespace: bool,
        enabled: bool,
        anchor_ms: i64,
    };

    pub const RunRecord = struct {
        run_id_owned: []const u8,
        workflow_name_owned: []const u8,
        workflow_version_owned: []const u8,
        status: RunStatus,
        input_owned: []const u8,
        created_at_ms: i64,
        /// Its incarnation, as applied: a step names it, so one decided for
        /// a run since deleted, its id started again, applies to nothing.
        created_ns: u64,
        started_at_ms: ?i64,
        completed_at_ms: ?i64,
        idempotency_key_owned: ?[]const u8,

        /// Current step name in the workflow graph (null = at start step).
        current_step_name_owned: ?[]const u8 = null,

        /// Signal type the run is waiting for (non-null when status == .waiting).
        wait_signal_type_owned: ?[]const u8 = null,

        /// Signals received by this run.
        signals: std.ArrayList(Signal),

        /// History events for this run.
        history: std.ArrayList(HistoryEvent),

        /// Final workflow output (resolved from `output` mapping when completed, null if not declared).
        output_owned: ?[]const u8 = null,

        /// Per-step outputs for JSONPath resolution ($.steps.*).
        step_outputs: ?StepOutputMap = null,

        /// The callee's run id while the step waits on its call.
        pending_action_run_id_owned: ?[]const u8 = null,

        /// Step name that triggered the pending action.
        pending_step_name_owned: ?[]const u8 = null,

        /// The pending action's slot (its name's), resolved to a shard
        /// through the router at each use, so it follows a moved slot.
        pending_action_slot: ?u32 = null,
        /// What the pending call is of: an action's run or a child's.
        pending_call_kind: ae.CallKind = .action,

        /// Number of poll attempts taken for the current step (a `poll:` step that
        /// keeps returning `pending`). Reset on step transition.
        poll_attempt: u32 = 0,

        /// Absolute time the next poll re-invocation is due (ms; 0 = not polling).
        poll_next_at_ms: i64 = 0,

        /// The current step's start was refused for room and is retried on
        /// the poll timer; the retries add nothing more to history.
        waiting_for_room: bool = false,
        /// Its step's call found its action not registered: said once in
        /// its history. Leader memory, like the rest of a step's wait.
        call_unregistered_noted: bool = false,
        /// Its step's call is held by its action's shard's memory share:
        /// said once in its history, however long the hold.
        call_over_budget_noted: bool = false,
        call_over_quota_noted: bool = false,
        /// How long the step's calls have waited for room in all
        /// (`ROOM_WAIT_MS`).
        room_waited_ms: u32 = 0,
        /// The step being decided gives up a call that waited for room:
        /// counted once the step is logged.
        call_gave_up: ?GaveUp = null,
        /// When this leader may next ask again for that call, and the index
        /// of the last time it did: until that applies, the step waits on
        /// it, so it can't give up as the start goes out again.
        call_retry_at_ms: i64 = 0,
        call_retry_index: u64 = 0,
        /// The run's pace, as its step counters log it, and whether this
        /// copy's bucket came from its parent's call (its first lap).
        pace: pacing.Bucket = .{},
        pace_seeded: bool = false,
        /// This copy's pass was put off until then, for its pace: nothing
        /// of it is logged (`commitRun`).
        paced_until: ?i64 = null,
        /// This copy's lap was decided: a pass resumed within it isn't
        /// another lap.
        lap_decided: bool = false,
        /// `pass_failures` as this copy was taken (`ranOut`).
        failures_at_take: u64 = 0,
        /// Steps this decision finished and whether a timer began it:
        /// counted once it is logged.
        steps_executed: u32 = 0,
        timer_fired: bool = false,
        /// Steps the run took over its life, against `max_steps`.
        steps_taken: u64 = 0,
        /// Steps taken since it last waited or took a signal, against
        /// `MAX_ADVANCE_STEPS`.
        steps_unwaited: u16 = 0,
        /// The last step logged stopped inside this step's plan, its record
        /// full (`passFull`): the step has started, and is counted.
        mid_plan: bool = false,
        /// The pace the child run this decision resumes from ended with, and
        /// that child's id: for this lap's pace, not logged.
        child_report: ?pacing.Report = null,
        child_report_from_owned: ?[]u8 = null,

        /// Retry attempt counter for the current step (reset on step transition).
        retry_count: u32 = 0,

        /// Index of the current executor within a plan (reset on step transition).
        plan_executor_idx: u8 = 0,

        /// Natural index into plan.executors[] for the active executor:
        /// plan_executor_idx is its position in the pass's `plan_order`.
        plan_executor_natural_idx: u8 = 0,

        /// Retry counter for the current plan executor (reset on executor advance).
        plan_executor_retry_count: u32 = 0,

        /// The order this pass through the plan tries its executors in,
        /// fixed when the pass starts (0 = not started). Health-weighted
        /// order is a sort by health, and a failure changes health: sorting
        /// again mid-pass would put a different executor under
        /// `plan_executor_idx`, so a retry or the next attempt could start
        /// one that already ran out while another is never tried.
        plan_order: [plan_types.MAX_PLAN_EXECUTORS]u8 = undefined,
        plan_order_len: u8 = 0,

        /// Absolute deadline for wait_for_signal timeout (ms since epoch, 0 = none).
        wait_timeout_at_ms: i64 = 0,

        /// The entry of a completion or cancel this leader proposed and that
        /// hasn't applied, and its term: nothing else moves the run
        /// meanwhile (`endingInFlight`). The run changes only when the
        /// entry applies, so no node shows an ending the log may drop.
        ending_index: u64 = 0,
        ending_term: u64 = 0,
        /// Whether that entry is a client's cancel: another cancel may
        /// follow it, and the last one proposed is the one answered.
        ending_cancel: bool = false,

        /// This run's key in `runs`, which owns it.
        ns_key: []const u8 = "",

        /// The run's `rev` when this copy was taken: the step it decides is
        /// logged at it (`commitRun`).
        rev: u64 = 0,
        /// How many history events came from the log: the rest this
        /// decision added.
        hist_logged: usize = 0,
        /// The callee the run waited on when taken, if it waited on a call,
        /// and whether this decision took that call's end.
        took_call: ?[]const u8 = null,
        took_call_end: bool = false,
        /// The step whose output is that call's result: its logged step names
        /// the result, and doesn't carry it.
        result_step_owned: ?[]const u8 = null,
        /// The signal types this decision's waits took, in order, owned:
        /// each the oldest of its type the run holds.
        takes: std.ArrayListUnmanaged([]u8) = .empty,
        /// The call this decision makes (an encoded `ae.Call`), logged with
        /// the step that waits on it.
        call_payload: ?[]const u8 = null,
        /// What this decision does to the leader's plan memory: kept until
        /// its step logs (`commitRun`), since one not logged is decided
        /// again and would count the same result, or start the same pass,
        /// twice.
        plan_effects: std.ArrayListUnmanaged(PlanEffect) = .empty,
        /// The run's end this decision reached, and what its last event says.
        ending: ?RunStatus = null,
        ending_detail_owned: ?[]const u8 = null,

        /// Transition target to follow when wait times out.
        wait_timeout_target_owned: ?[]const u8 = null,

        /// Pre-computed search attribute JSON (e.g. {"customer_id":"C-789"}).
        /// Built at run start from $.input.* paths, updated at completion for
        /// $.steps.* and $.flo.* paths. Enables fast substring search without
        /// re-parsing definition YAML on every list request.
        search_tags_owned: ?[]const u8 = null,
    };

    pub const Signal = struct {
        signal_type_owned: []const u8,
        payload_owned: ?[]const u8,
        received_at_ms: i64,
    };

    pub const HistoryEvent = struct {
        event_type_owned: []const u8,
        detail_owned: []const u8,
        timestamp_ms: i64,
    };

    /// Per-trigger polling state for stream-triggered workflows.
    pub const StreamTriggerState = struct {
        workflow_name_owned: []const u8,
        /// The namespace the workflow is defined in.
        ns: NamespaceId,
        stream_name_owned: []const u8,
        /// The namespace the trigger's definition names for its stream,
        /// looked up as it polls; null reads the workflow's own.
        stream_namespace_owned: ?[]const u8,
        batch_size: u32,
        poll_interval_ms: u32,
        /// How far this leader has read in `proposed_term`, past starts it
        /// proposed that may not apply: a step-down can drop them from the
        /// log, so another term reads from the applied cursor again, and
        /// the starts made twice are one run each by their idempotency keys.
        /// `chain` is the event of the last start proposed, which the next
        /// start must find logged (`runs_machine.TriggerAt`): `at` can pass
        /// events no start was made for. Leader memory.
        proposed: ?struct { at: StreamID, term: u64, chain: StreamID } = null,
        /// A refused start of this leader's re-reads from the place logged:
        /// the log's last index then. The starts of the chain it broke are
        /// all at or below it, and their refusals change nothing more.
        resync_index: u64 = 0,
        /// Kept with `proposed` and `resync_index`, as one.
        hold: MemoryHold = .{},
        quota_hold: QuotaHold = .{},
        share_hold: ShareHold = .{},
        read_hold: ReadHold = .{},
        /// On `triggerNowMs`; NEVER_MS until it first polls, or to poll at
        /// once.
        last_poll_ms: i64,
        /// A read of a stream another shard owns, in flight (0 for none):
        /// its number and the term it was asked in. At most one at a time.
        read_seq: u64 = 0,
        read_term: u64 = 0,
        read_sent_ms: i64 = 0,
        next_read_seq: u64 = 0,
        /// The namespace the read in flight was asked in.
        read_ns: NamespaceId = .invalid,
        /// Which stream the cursor is in (the stamp that made it), once a
        /// read or the logged place has said; a read of one made since
        /// starts the cursor over.
        stream_made_ns: ?u64 = null,
        /// Its place in its namespace's line, 0 for none.
        line_id: u64 = 0,
        /// Where its last read stopped inside an append of its stream here.
        read_at: ?@import("../stream/handler.zig").StreamHandler.InAppend = null,
        /// The page read for it and not all started from yet; and what of
        /// `page_bytes` that, or the one asked for, holds.
        page: ?KeptPage = null,
        page_charge: usize = 0,
        /// Its last page didn't stand: tried again once, then at its poll
        /// interval, so one that never does can't spin.
        dropped: bool = false,
        /// An append's wake came while its page was asked for or kept: the
        /// page may not hold it, so the stream is read again after it.
        look_again: bool = false,
        /// Held at a bound when last judged (`triggerHeld`): its page may go
        /// to a trigger that can start.
        at_bound: bool = false,
    };

    /// A page the owner of a trigger's stream sent, spent over its turns.
    const KeptPage = struct {
        /// Its records, owned, and how far they are spent: `left` from `at`.
        items: []u8,
        at: usize = 0,
        left: u32,
        /// Where the trigger's cursor is while this page goes on from it.
        mark: StreamID,
        /// Where the whole page reaches, and whether the stream holds more.
        last: StreamID,
        more: bool,
        ns: NamespaceId,
        made: u64,
    };

    /// The stream a trigger's read read: its namespace, its made stamp and
    /// its name. A start from it carries it (`runs_machine.TriggerAt`).
    const ReadStream = struct { ns: NamespaceId, made: u64, name: []const u8 };

    /// Where the logged place (`workflow.per_def`) has a trigger in the
    /// stream named `name` in `ns`, made at `made`: (0, 0) when it is in
    /// another stream or none.
    fn appliedCursor(self: *const WorkflowHandler, def_key: []const u8, ns: NamespaceId, name: []const u8, made: ?u64) StreamID {
        const zero: StreamID = .{ .timestamp_ms = 0, .sequence = 0 };
        const per = runs_machine.perDefOf(self.defsRead(), def_key) orelse return zero;
        if (per.trig_ns != ns.int() or !std.mem.eql(u8, per.trig_stream, name) or made == null or per.trig_made != made.?) return zero;
        return .{ .timestamp_ms = per.trig_ts, .sequence = per.trig_seq };
    }

    /// Where a trigger reads from in `term`, in the stream in `ns`: past
    /// what this leader proposed in that term, else from the logged place.
    fn readFrom(self: *const WorkflowHandler, def_key: []const u8, trigger: *const StreamTriggerState, ns: NamespaceId, term: u64) StreamID {
        const applied = self.appliedCursor(def_key, ns, trigger.stream_name_owned, trigger.stream_made_ns);
        const p = trigger.proposed orelse return applied;
        if (p.term != term or applied.greaterThan(p.at)) return applied;
        return p.at;
    }

    /// The place the next start of a read `readFrom` began must find
    /// logged: the last start proposed in that read's run of them, else
    /// where the read began.
    fn chainFrom(self: *const WorkflowHandler, def_key: []const u8, trigger: *const StreamTriggerState, ns: NamespaceId, made: u64, term: u64) StreamID {
        const applied = self.appliedCursor(def_key, ns, trigger.stream_name_owned, made);
        const p = trigger.proposed orelse return applied;
        if (p.term != term or applied.greaterThan(p.at)) return applied;
        return p.chain;
    }

    /// The trigger's cursor in its stream in `ns`, as the logged place has
    /// it: what a read goes on from. For tests.
    pub fn triggerCursor(self: *WorkflowHandler, def_key: []const u8, ns: NamespaceId) StreamID {
        const t = self.stream_triggers.getPtr(def_key) orelse return .{ .timestamp_ms = 0, .sequence = 0 };
        self.seedMade(def_key, t, ns);
        return self.appliedCursor(def_key, ns, t.stream_name_owned, t.stream_made_ns);
    }

    /// What holds a schedule's or trigger's starts: its shard's memory
    /// share, its namespace's run-history quota on the shard, or its
    /// namespace's share of the shard's memory for completed runs.
    pub const Bound = enum { memory, quota, share };

    /// A schedule's or trigger's starts held to one bound. At it, it
    /// proposes none. After a start refused there it waits before the next,
    /// each wait twice the last (`callRetryMs` for memory, `quotaRetryMs`
    /// for the quota): the bound is only checked before proposing, and a
    /// start just under it is still refused at apply. A start of it
    /// admitted, or a new term, begins again. Leader memory.
    pub fn StartHold(comptime bound: Bound) type {
        return struct {
            const Self = @This();
            term: u64 = 0,
            refusals: u32 = 0,
            until_ms: i64 = std.math.minInt(i64),
            /// The figure it is held at (the share, or the namespace's
            /// part), at it or waiting after a refusal there; null while it
            /// isn't held.
            share: ?u64 = null,
            /// Said in the log until then: at most once a minute, however
            /// often a shard hovering at the bound holds it, and across a
            /// new term.
            said_until_ms: i64 = std.math.minInt(i64),
            /// The quota's hold lasts until an operator acts: said once an
            /// episode, from its first hold until it clears or a run starts.
            said: bool = false,

            const SAY_EVERY_MS: i64 = 60_000;

            /// Begun again, in `term`: what was said stands.
            fn reset(h: *Self, term: u64) void {
                h.* = .{ .term = term, .said_until_ms = h.said_until_ms };
            }

            /// Whether it waits out a refusal now, in `term`.
            fn waiting(h: *Self, term: u64, now_ms: i64) bool {
                if (h.term != term) h.reset(term);
                return now_ms < h.until_ms;
            }

            /// Held at `share`; true when it is to be said.
            fn held(h: *Self, share: u64, now_ms: i64) bool {
                h.share = share;
                if (bound != .memory) {
                    if (h.said) return false;
                    h.said = true;
                    return true;
                }
                if (now_ms < h.said_until_ms) return false;
                h.said_until_ms = now_ms +| SAY_EVERY_MS;
                return true;
            }

            /// A start of it refused at the bound in `term`: it waits.
            fn refused(h: *Self, term: u64, now_ms: i64, share: u64) bool {
                if (h.term != term) h.reset(term);
                const first = h.held(share, now_ms);
                h.refusals +|= 1;
                const wait = switch (bound) {
                    .memory => callRetryMs(h.refusals),
                    .quota, .share => quotaRetryMs(h.refusals),
                };
                h.until_ms = now_ms +| @as(i64, @intCast(wait));
                return first;
            }

            /// Not at the bound now; a wait still stands until a run starts.
            fn clear(h: *Self) void {
                h.share = null;
                h.said = false;
            }
        };
    }

    /// A trigger's wait after a start that failed for what may pass, or for
    /// a fault here: 1 s, each twice the last up to 30 s, until one is
    /// proposed. On `triggerNowMs`. Leader memory.
    pub const ReadHold = struct {
        term: u64 = 0,
        fails: u32 = 0,
        until_ms: i64 = std.math.minInt(i64),
        /// Said in the log at most once a minute.
        said_until_ms: i64 = std.math.minInt(i64),

        const LONGEST_MS: i64 = 30_000;

        fn reset(h: *ReadHold, term: u64) void {
            h.* = .{ .term = term, .said_until_ms = h.said_until_ms };
        }

        fn waiting(h: *ReadHold, term: u64, now_ms: i64) bool {
            if (h.term != term) h.reset(term);
            return now_ms < h.until_ms;
        }

        /// One failed in `term`: true when it is to be said.
        fn failed(h: *ReadHold, term: u64, now_ms: i64) bool {
            if (h.term != term) h.reset(term);
            h.until_ms = now_ms +| @min(@as(i64, 1_000) << @min(h.fails, 5), LONGEST_MS);
            h.fails +|= 1;
            if (now_ms < h.said_until_ms) return false;
            h.said_until_ms = now_ms +| 60_000;
            return true;
        }
    };

    pub const MemoryHold = StartHold(.memory);
    pub const QuotaHold = StartHold(.quota);
    pub const ShareHold = StartHold(.share);

    pub const ScheduleState = struct {
        workflow_name_owned: []const u8,
        ns: NamespaceId,
        /// Slots every `interval_ms` from the anchor, or at `cron`'s fire
        /// times (UTC) from the anchor on.
        interval_ms: i64,
        cron: ?cron_mod.Cron = null,
        max_concurrent: u32,
        input_owned: ?[]const u8,
        /// A cron's latest fire time changes on the minute: the last one
        /// found, until `cron_until_ms`.
        cron_latest_ms: ?i64 = null,
        cron_until_ms: i64 = std.math.minInt(i64),
        /// Slots count from here: the stamp of the entry that created or
        /// last enabled the workflow, the same on every replica.
        anchor_ms: i64,
        /// The latest slot a run started for, set as that start applies
        /// on every replica, so a new leader fires only later slots.
        fired_ms: i64 = std.math.minInt(i64),
        /// The slot this leader proposed a start for, in `proposed_term`;
        /// not proposed again while that term lasts.
        proposed_ms: i64 = std.math.minInt(i64),
        proposed_term: u64 = 0,
        hold: MemoryHold = .{},
        quota_hold: QuotaHold = .{},
        share_hold: ShareHold = .{},
        /// Its place in its namespace's line, 0 for none, and the slot it
        /// waits there to fire: one that comes due meanwhile takes its
        /// place, and fires once, late.
        line_id: u64 = 0,
        waiting_ms: i64 = 0,
    };

    const Timer = struct { at_ms: i64, ns_key: []const u8 };
    /// What holds a run's step: its namespace's share of this shard's
    /// history lane (`lane`), its parent's outbox (`parent`, at
    /// `parent_shard`), or its namespace's run-history quota (`quota`).
    pub const Hold = struct {
        ns: NamespaceId,
        kind: enum { lane, parent, quota } = .lane,
        parent_shard: ?u16 = null,
    };
    /// A held run's hold, and where its key is in that hold's list.
    const Held = struct { hold: Hold, at: u32 };
    /// `open`: a pass saw the namespace's steps held, and none since found
    /// it under its quota. `said_at_ms`: when its last "held" line was
    /// logged; `said`: whether this stretch's was.
    const QuotaEpisode = struct { open: bool, said: bool, said_at_ms: i64 };
    const Ending = struct { index: u64, term: u64 };

    /// A run put off, and when it is due; `queued` until its heap entry
    /// pops. Kept until its next step is logged.
    const PaceEntry = struct {
        /// When this leader first put it off for its pace: a lap taken while
        /// this stands was the pace's. A wait for memory clears it, being no
        /// part of the pace: two minutes of them would end a healthy run.
        first_seen_ms: ?i64 = null,
        due_ms: i64 = 0,
        queued: bool = false,
        /// Put off for memory last, and how many times since a step of its
        /// was logged.
        for_memory: bool = false,
        memory_waits: u8 = 0,
    };

    fn timerCompare(_: void, a: Timer, b: Timer) std.math.Order {
        return std.math.order(a.at_ms, b.at_ms);
    }

    /// What a decision allocates through: `allocator`, counting what fails.
    /// A decision that went on past a failure may be wrong in ways its code
    /// doesn't say, so none is logged (`ranOut`), whichever call failed and
    /// whatever its caller made of it. An arena a decision uses sits on this,
    /// never under it, or its failures would go uncounted: the step's
    /// (`proposeStep`), the copy's scratch (`copyRunInto`), and the JSON
    /// parser's own.
    fn passAllocator(self: *WorkflowHandler) Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = passAlloc, .resize = passResize, .remap = passRemap, .free = passFree } };
    }

    fn passAlloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *WorkflowHandler = @ptrCast(@alignCast(ctx));
        return self.allocator.rawAlloc(len, alignment, ra) orelse {
            self.pass_failures += 1;
            return null;
        };
    }

    // Refusing either is no failure, and usual: the caller allocates anew.
    fn passResize(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ra: usize) bool {
        const self: *WorkflowHandler = @ptrCast(@alignCast(ctx));
        return self.allocator.rawResize(memory, alignment, new_len, ra);
    }

    fn passRemap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ra: usize) ?[*]u8 {
        const self: *WorkflowHandler = @ptrCast(@alignCast(ctx));
        return self.allocator.rawRemap(memory, alignment, new_len, ra);
    }

    fn passFree(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ra: usize) void {
        const self: *WorkflowHandler = @ptrCast(@alignCast(ctx));
        self.allocator.rawFree(memory, alignment, ra);
    }

    /// Whether an allocation failed since `run`'s copy was taken: what it
    /// decided isn't logged, and it waits (`waitForMemory`).
    fn ranOut(self: *const WorkflowHandler, run: *const RunRecord) bool {
        return self.pass_failures != run.failures_at_take;
    }

    pub fn init(allocator: Allocator) WorkflowHandler {
        var own = Store.init(allocator);
        // Built without a shard, it is a group of one: a run's history goes
        // to its own outbox.
        own.place = .{ .group = 0, .count = 1 };
        return .{
            .allocator = allocator,
            .own_store = own,
            .def_scratch = .init(allocator),
            .runs = std.StringHashMap(RunRecord).init(allocator),
            .stream_triggers = std.StringHashMap(StreamTriggerState).init(allocator),
            .schedules = std.StringHashMap(ScheduleState).init(allocator),
            .plan_health = std.StringHashMap(plan_types.ExecutorHealth).init(allocator),
            .plan_cursors = std.StringHashMap(u32).init(allocator),
        };
    }

    pub fn deinit(self: *WorkflowHandler) void {
        self.orphans_sent.deinit(self.allocator);
        self.bulk_inflight.deinit(self.allocator);
        self.calls_sweep_after.deinit(self.allocator);
        self.freeChildStarting();
        self.child_starting.deinit(self.allocator);
        self.own_store.deinit();
        self.def_scratch.deinit();
        var pk = self.producers_built.keyIterator();
        while (pk.next()) |k| self.allocator.free(k.*);
        self.producers_built.deinit(self.allocator);

        // Free all run records (ns-qualified key + record fields)
        var rit = self.runs.iterator();
        while (rit.next()) |entry| {
            self.allocator.free(entry.key_ptr.*); // ns-qualified key
            self.freeRunRecord(entry.value_ptr);
        }
        self.runs.deinit();
        for (self.inspected.items) |copy| {
            self.allocator.free(copy.ns_key);
            self.freeRunRecord(copy);
            self.allocator.destroy(copy);
        }
        self.inspected.deinit(self.allocator);
        inline for (.{ &self.parked, &self.call_dirty, &self.call_timer, &self.to_step, &self.ending }) |map| {
            var k = map.keyIterator();
            while (k.next()) |key| self.allocator.free(key.*);
            map.deinit(self.allocator);
        }
        self.clearStepping();
        self.stepping.deinit(self.allocator);
        self.call_retrying.deinit(self.allocator);
        while (self.timers.pop()) |t| self.allocator.free(t.ns_key);
        self.timers.deinit(self.allocator);
        self.clearPaced();
        self.paced.deinit(self.allocator);
        self.paced_runs.deinit(self.allocator);
        self.rate_ns.deinit(self.allocator);
        self.clearLines();
        self.lines.deinit(self.allocator);
        self.line_order.deinit(self.allocator);
        self.clearHeld();
        self.held.deinit(self.allocator);
        self.held_by.deinit(self.allocator);
        self.quota_episodes.deinit(self.allocator);
        self.refusals.deinit(self.allocator);

        // Free stream trigger state
        var tit = self.stream_triggers.iterator();
        while (tit.next()) |entry| {
            self.allocator.free(entry.key_ptr.*);
            self.freeTriggerState(entry.value_ptr);
            _ = global_stream_trigger_count.fetchSub(1, .monotonic);
        }
        self.stream_triggers.deinit();

        // Free schedule state
        var sit = self.schedules.iterator();
        while (sit.next()) |entry| {
            self.allocator.free(entry.key_ptr.*);
            self.freeScheduleState(entry.value_ptr);
        }
        self.schedules.deinit();

        self.forgetPlans(null);
        self.plan_health.deinit();
        self.plan_cursors.deinit();
    }

    /// The leader's plan memory for workflow `of` (namespace id and name),
    /// or for every workflow, gone.
    fn forgetPlans(self: *WorkflowHandler, of: ?struct { ns: NamespaceId, workflow: []const u8 }) void {
        var buf: [16 + 24 + MAX_WORKFLOW_NAME_LEN]u8 = undefined;
        // `healthKey` up to the plan's name: no other workflow's keys start so.
        const prefix: []const u8 = if (of) |w|
            std.fmt.bufPrint(&buf, "{s}{d}:{s}", .{ &w.ns.bytes(), w.workflow.len, w.workflow }) catch return
        else
            "";
        if (of == null) {
            var hit = self.plan_health.iterator();
            while (hit.next()) |entry| {
                self.allocator.free(entry.key_ptr.*);
                entry.value_ptr.deinit(self.allocator);
            }
            self.plan_health.clearRetainingCapacity();
            var cit = self.plan_cursors.keyIterator();
            while (cit.next()) |k| self.allocator.free(k.*);
            self.plan_cursors.clearRetainingCapacity();
            return;
        }
        // One workflow's: a removal moves no other entry (`removeByPtr`
        // leaves a tombstone), so one walk finds them all.
        var hit = self.plan_health.iterator();
        while (hit.next()) |entry| {
            if (!std.mem.startsWith(u8, entry.key_ptr.*, prefix)) continue;
            const key = entry.key_ptr.*;
            entry.value_ptr.deinit(self.allocator);
            self.plan_health.removeByPtr(entry.key_ptr);
            self.allocator.free(key);
        }
        var cit = self.plan_cursors.keyIterator();
        while (cit.next()) |k| {
            if (!std.mem.startsWith(u8, k.*, prefix)) continue;
            const key = k.*;
            self.plan_cursors.removeByPtr(k);
            self.allocator.free(key);
        }
    }

    /// Starts this term's plan memory afresh if it was kept in another.
    fn planMemory(self: *WorkflowHandler, shard: *const Shard) void {
        const term = shard.raft_node.current_term;
        if (self.selection_term == term) return;
        self.forgetPlans(null);
        self.selection_term = term;
    }

    /// A change a decision makes to the leader's plan memory, under its
    /// key (`healthKey`; a pass's has no executor), owned.
    pub const PlanEffect = struct {
        key: []u8,
        what: union(enum) {
            /// An executor's call ended, succeeding or not.
            result: struct { success: bool, breaker: ?plan_types.CircuitBreakerConfig },
            /// A call was made as its half-open breaker's probe.
            probe,
            /// A pass started: the plan's next starts one further along.
            pass,
        },
        /// On `breakerNowMs`'s clock.
        at_ms: i64,
    };

    /// The clock a breaker's cooldown runs on: monotonic, so a wall-clock
    /// step neither holds a breaker open nor ends its cooldown early. Its
    /// times never leave this leader: plan memory starts afresh each term
    /// (`planMemory`), and nothing shows them.
    fn breakerNowMs() i64 {
        return @intCast(@import("stdx").time.monotonicMs());
    }

    /// `what` kept on `run`'s copy, for when its step logs. Short of memory
    /// it is not kept: a result counted once less, a pass's start not
    /// moved on.
    fn stagePlanEffect(self: *WorkflowHandler, run: *RunRecord, ns: NamespaceId, plan_name: []const u8, executor_name: []const u8, what: @FieldType(PlanEffect, "what")) void {
        const key = healthKey(self.passAllocator(), ns, run.workflow_name_owned, plan_name, executor_name) catch return;
        run.plan_effects.append(self.passAllocator(), .{ .key = key, .what = what, .at_ms = breakerNowMs() }) catch self.allocator.free(key);
    }

    /// The plan memory `run`'s logged step changes.
    fn applyPlanEffects(self: *WorkflowHandler, shard: *const Shard, run: *RunRecord) void {
        self.planMemory(shard);
        for (run.plan_effects.items) |e| switch (e.what) {
            .pass => {
                const got = self.plan_cursors.getOrPut(e.key) catch continue;
                if (got.found_existing) got.value_ptr.* +%= 1 else {
                    got.key_ptr.* = self.allocator.dupe(u8, e.key) catch {
                        self.plan_cursors.removeByPtr(got.key_ptr);
                        continue;
                    };
                    got.value_ptr.* = 1;
                }
            },
            .result, .probe => applyEffect(self.healthAt(e.key) orelse continue, e),
        };
    }

    fn applyEffect(health: *plan_types.ExecutorHealth, e: PlanEffect) void {
        switch (e.what) {
            .result => |r| {
                health.recordApiAttempt(r.success, 0, e.at_ms);
                if (r.breaker) |cfg| health.updateBreakerState(cfg, r.success, e.at_ms);
            },
            .probe => health.markProbe(e.at_ms),
            .pass => {},
        }
    }

    /// A fresh pass's executor order, by the plan's selection: definition
    /// order; health-weighted, healthiest first; round-robin, starting one
    /// further along each pass this leader logs; random, shuffled from the
    /// shard, term and pass. The order is logged with the run's progress,
    /// so a new leader resumes the pass as it was; only the next pass's
    /// start is this leader's.
    fn orderPass(self: *WorkflowHandler, shard: *const Shard, run: *RunRecord, plan: definition.InlinePlan, ns: NamespaceId, order: []u8) void {
        for (order, 0..) |*slot, i| slot.* = @intCast(i);
        switch (plan.selection) {
            .static_order => {},
            .health_weighted => self.sortExecutorsByHealth(order, plan, ns, run.workflow_name_owned),
            .round_robin, .random => {
                const key = healthKey(self.passAllocator(), ns, run.workflow_name_owned, plan.name, "") catch return;
                defer self.allocator.free(key);
                const pass = self.plan_cursors.get(key) orelse 0;
                self.stagePlanEffect(run, ns, plan.name, "", .pass);
                if (plan.selection == .round_robin) return std.mem.rotate(u8, order, pass % order.len);
                var h = std.hash.Wyhash.init(0);
                var head: [14]u8 = undefined;
                std.mem.writeInt(u64, head[0..8], shard.raft_node.current_term, .little);
                std.mem.writeInt(u16, head[8..10], shard.id, .little);
                std.mem.writeInt(u32, head[10..14], pass, .little);
                h.update(&head);
                h.update(key);
                var prng = std.Random.DefaultPrng.init(h.final());
                prng.random().shuffle(u8, order);
            },
        }
    }

    fn freeRunRecord(self: *WorkflowHandler, run: *RunRecord) void {
        self.allocator.free(run.run_id_owned);
        self.allocator.free(run.workflow_name_owned);
        self.allocator.free(run.workflow_version_owned);
        self.allocator.free(run.input_owned);
        if (run.idempotency_key_owned) |k| self.allocator.free(k);
        if (run.current_step_name_owned) |s| self.allocator.free(s);
        if (run.wait_signal_type_owned) |s| self.allocator.free(s);
        if (run.pending_action_run_id_owned) |a| self.allocator.free(a);
        if (run.pending_step_name_owned) |s| self.allocator.free(s);
        if (run.child_report_from_owned) |c| self.allocator.free(c);
        if (run.wait_timeout_target_owned) |t| self.allocator.free(t);
        if (run.output_owned) |o| self.allocator.free(o);
        if (run.search_tags_owned) |t| self.allocator.free(t);
        if (run.took_call) |c| self.allocator.free(c);
        if (run.result_step_owned) |r| self.allocator.free(r);
        for (run.takes.items) |t| self.allocator.free(t);
        run.takes.deinit(self.allocator);
        for (run.plan_effects.items) |e| self.allocator.free(e.key);
        run.plan_effects.deinit(self.allocator);
        if (run.call_payload) |c| self.allocator.free(c);
        if (run.ending_detail_owned) |d| self.allocator.free(d);
        if (run.step_outputs) |*so| {
            var mutable = so.*;
            mutable.deinit(self.allocator);
        }

        // Free signals
        for (run.signals.items) |sig| {
            self.allocator.free(sig.signal_type_owned);
            if (sig.payload_owned) |p| self.allocator.free(p);
        }
        run.signals.deinit(self.allocator);

        // Free history events
        for (run.history.items) |evt| {
            self.allocator.free(evt.event_type_owned);
            self.allocator.free(evt.detail_owned);
        }
        run.history.deinit(self.allocator);
    }

    fn freeTriggerState(self: *WorkflowHandler, state: *StreamTriggerState) void {
        self.allocator.free(state.workflow_name_owned);
        self.allocator.free(state.stream_name_owned);
        if (state.stream_namespace_owned) |n| self.allocator.free(n);
        self.leaveLine(state);
        self.releasePage(state);
    }

    fn freeScheduleState(self: *WorkflowHandler, state: *ScheduleState) void {
        self.leaveLine(state);
        self.allocator.free(state.workflow_name_owned);
        if (state.input_owned) |inp| self.allocator.free(inp);
    }

    // ── Dispatcher Registration ─────────────────────────────────────────

    pub fn register(dispatcher: *Dispatcher) void {
        // Name-based ops: pre-routed by hash(namespace, workflow_name) so that
        // definitions and runs land on the same deterministic shard.
        dispatcher.registerWithRoute(.workflow_create, dispatchWorkflow, preRouteByWorkflow);
        dispatcher.registerWithRoute(.workflow_start, dispatchWorkflow, preRouteByWorkflow);
        dispatcher.registerWithRoute(.workflow_list_runs, dispatchWorkflow, preRouteByWorkflow);
        dispatcher.registerWithRoute(.workflow_get_definition, dispatchWorkflow, preRouteByWorkflow);
        dispatcher.registerWithRoute(.workflow_disable, dispatchWorkflow, preRouteByWorkflow);
        dispatcher.registerWithRoute(.workflow_enable, dispatchWorkflow, preRouteByWorkflow);
        // Run-based ops: key is run_id with embedded partition bits.
        // Pre-routed by extracting partition from the run ID.
        dispatcher.registerWithRoute(.workflow_status, dispatchWorkflow, run_id_mod.preRouteByRunId);
        dispatcher.registerWithRoute(.workflow_signal, dispatchWorkflow, run_id_mod.preRouteByRunId);
        dispatcher.registerWithRoute(.workflow_cancel, dispatchWorkflow, run_id_mod.preRouteByRunId);
        dispatcher.registerWithRoute(.workflow_history, table_run.handler("workflow.history", history_ops.Ops, history_ops.Ops.workflowHistory), run_id_mod.preRouteByRunId);
        dispatcher.registerWithRoute(.workflow_run_delete, table_run.handler("workflow.run_delete", RunDelete, RunDelete.run), run_id_mod.preRouteByRunId);
        dispatcher.registerWithRoute(.workflow_runs_delete, table_run.handler("workflow.runs_delete", RunsDelete, RunsDelete.run), preRouteByWorkflow);
        dispatcher.registerWalk(.workflow_list_definitions, dispatchWorkflow, localScanWorkflowDefs);
    }

    /// Route workflow requests by hash(namespace, workflow_name) so that all
    /// operations for a given workflow land on the same shard.
    fn preRouteByWorkflow(req: proto.Request) ?u64 {
        if (req.key.len == 0) return null;
        return router.routeNsKey(req.ns_id, req.key);
    }

    /// ShardWalker LocalScanFn for workflow_list_definitions — returns
    /// workflow definition names from one shard's WorkflowHandler registry.
    fn localScanWorkflowDefs(
        ctx: *anyopaque,
        ns: dispatcher_mod.WalkNamespace,
        _: []const u8, // filter
        _: ?[]const u8, // cursor
        _: u32, // limit
    ) dispatcher_mod.NameWalker.ScanResult {
        const handler: *WorkflowHandler = @ptrCast(@alignCast(ctx));
        const id = ns.id.bytes();
        var n: usize = 0;
        var counter = handler.defsRead().range(defs_machine.DefFam, &id);
        while (counter.next() catch unreachable) |_| n += 1; // written by the machine alone
        const name_buf = dispatcher_mod.scanScratch(n);

        var count: usize = 0;
        var it = handler.defsRead().range(defs_machine.DefFam, &id);
        while (it.next() catch unreachable) |rec| {
            if (count >= name_buf.len) break;
            name_buf[count] = rec.value.v.name;
            count += 1;
        }

        return .{ .items = name_buf[0..count], .next_cursor = null };
    }

    fn dispatchWorkflow(shard_ptr: *anyopaque, conn_ptr: *anyopaque, req: Request) void {
        const shard: *Shard = @ptrCast(@alignCast(shard_ptr));
        const conn: *Connection = @ptrCast(@alignCast(conn_ptr));
        const proposed = shard.workflow_handler.handleCommand(shard, conn, req) orelse return;
        shard.namespace_handler.markNamespaceHasData(req.namespace, shard);
        const op: OpCode = @fromBackingInt(@intCast(req.header.op_code));
        shard.park(conn, req, proposed, switch (op) {
            .workflow_create => answerCreate,
            .workflow_start => answerStart,
            else => answerOk,
        });
    }

    fn answerOk(shard: *Shard, conn: *Connection, request_id: u64, _: *const Result) void {
        shard.sendOkResponse(conn, request_id, "");
    }

    /// The create applied: answered with the definition's name.
    fn answerCreate(shard: *Shard, conn: *Connection, request_id: u64, result: *const Result) void {
        var r = result.reader();
        shard.sendOkResponse(conn, request_id, r.slice() orelse "");
    }

    /// The start applied: answered with its run's id, the one it created or
    /// the earlier run its idempotency key names. The first step is the
    /// tick's (`startApplied`).
    fn answerStart(shard: *Shard, conn: *Connection, request_id: u64, result: *const Result) void {
        var r = result.reader();
        _ = r.int(u8);
        shard.sendOkResponse(conn, request_id, r.slice() orelse "");
    }

    /// After a run's entry applies on the leader that proposed it: counted.
    /// Never on a follower.
    pub fn startApplied(self: *WorkflowHandler, shard: *Shard, entry: *const entry_mod.Entry, result: *const Result) void {
        const etype = std.enums.fromInt(entry_mod.EntryType, entry.header.entry_type) orelse return;
        if (etype != .workflow_start and etype != .workflow_step and etype != .workflow_signal and etype != .workflow_complete) return;
        if (shard.raft_node.role != .leader) return;
        // A cancel is counted against the one this leader recorded, of any
        // term it led (it may be elected again with it in its log); the
        // rest only in the term that proposed them.
        if (etype != .workflow_complete and entry.header.term != shard.raft_node.current_term) return;
        const cmd = entry_mod.CommandPayload.deserialize(entry.payload) orelse return;
        switch (etype) {
            .workflow_signal => {
                if (result.refused() == null) if (shard.metrics_registry) |m| m.workflow.recordSignalDelivered();
                return;
            },
            .workflow_start => {
                if (result.refused() != null) return;
                var r = result.reader();
                if ((r.int(u8) orelse 0) == 1) if (shard.metrics_registry) |m| m.workflow.recordStarted();
                return;
            },
            .workflow_complete => {
                // Counted once, for the cancel this leader proposed last.
                const e = self.ending.get(cmd.key) orelse return;
                if (e.index != entry.header.index or e.term != entry.header.term) return;
                const kv = self.ending.fetchRemove(cmd.key).?;
                self.allocator.free(kv.key);
            },
            else => {
                // Its step applied, or was refused: the run is decided again
                // from what applied.
                if (self.stepping.fetchRemove(cmd.key)) |kv| {
                    self.allocator.free(kv.key);
                    // Refused, nothing of the run's applied: a timer that
                    // took this step was popped, and is armed again.
                    if (result.refused() != null) self.recheckRefused(cmd.key);
                }
                if (result.refused() != null) return;
                if (shard.metrics_registry) |m| m.workflow.recordStepExecuted();
            },
        }
        if (result.refused() != null) return;
        const run = self.appliedRun(cmd.key) orelse return;
        if (shard.metrics_registry) |m| switch (appliedStatus(run)) {
            .completed => m.workflow.recordCompleted(),
            .failed => m.workflow.recordFailed(),
            .cancelled => m.workflow.recordCancelled(),
            .timed_out => m.workflow.recordTimedOut(),
            else => {},
        };
    }

    // ── Core Command Logic ──────────────────────────────────────────────

    /// Answers the client, or returns the write the client is parked on.
    fn handleCommand(self: *WorkflowHandler, shard: *Shard, conn: *Connection, req: Request) ?persistence_mod.ProposeResult {
        const op: OpCode = @fromBackingInt(@intCast(req.header.op_code));
        switch (op) {
            .workflow_create => return self.handleCreate(shard, conn, req),
            .workflow_start => return self.handleStart(shard, conn, req),
            .workflow_signal => return self.handleSignal(shard, conn, req),
            .workflow_cancel => return self.handleCancel(shard, conn, req),
            .workflow_status => self.handleStatus(shard, conn, req),
            .workflow_list_runs => self.handleListRuns(shard, conn, req),
            .workflow_get_definition => self.handleGetDefinition(shard, conn, req),
            .workflow_disable => return self.handleSetEnabled(shard, conn, req, false),
            .workflow_enable => return self.handleSetEnabled(shard, conn, req, true),
            .workflow_list_definitions => self.handleListDefinitions(shard, conn, req),
            else => {
                shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "unknown workflow opcode");
            },
        }
        return null;
    }

    /// A stored definition parsed again. One that no longer parses (the
    /// parser's rules changed under it) is logged by name, never dropped in
    /// silence: its runs stop advancing.
    fn parseStored(self: *WorkflowHandler, yaml: []const u8, def_key: []const u8) parser.ParseError!parser.WorkflowDefinition {
        var diag: parser.Diagnostic = .{};
        return parser.parseWorkflow(self.passAllocator(), yaml, &diag) catch |err| {
            // Out of memory, the caller says what it was for.
            if (err != error.OutOfMemory) log.err("workflow {f} not loaded: {f}", .{ shown(def_key), client_names.escaped(diag.message()) });
            return err;
        };
    }

    // ── CREATE ──────────────────────────────────────────────────────────

    fn handleCreate(self: *WorkflowHandler, shard: *Shard, conn: *Connection, req: Request) ?persistence_mod.ProposeResult {
        const yaml = req.value;

        if (yaml.len == 0) {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "workflow definition is required");
            return null;
        }

        // Parse the YAML/JSON definition
        var diag: parser.Diagnostic = .{};
        var def = parser.parseWorkflow(self.allocator, yaml, &diag) catch |err| {
            if (err == error.OutOfMemory) {
                shard.sendErrorResponse(conn, req.header.request_id, .internal_error, "out of memory");
            } else {
                shard.sendErrorResponse(conn, req.header.request_id, .bad_request, diag.message());
            }
            return null;
        };
        defer def.deinit(self.allocator);

        if (@import("../protocol/names.zig").hasControl(def.name)) {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, comptime @import("../protocol/names.zig").controlRefusal("a workflow name"));
            return null;
        }
        // Its version is listed beside its name, one row each.
        if (@import("../protocol/names.zig").hasControl(def.version)) {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, comptime @import("../protocol/names.zig").controlRefusal("a workflow version"));
            return null;
        }
        // Its rate within this server's ceiling. Checked here, not by the
        // parser, which runs at apply too: a node's own config never decides
        // what a replica stores.
        if (def.lap_rate) |r| if (r > self.max_lap_rate) {
            var mb: [96]u8 = undefined;
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, std.fmt.bufPrint(&mb, "lap_rate {d} is above this server's max_lap_rate {d}", .{ r, self.max_lap_rate }) catch "lap_rate is above this server's max_lap_rate");
            return null;
        };
        // The names it waits on and reads from are names, as a request's are.
        if (def.trigger) |t| if (@import("../protocol/names.zig").hasControl(t.stream)) {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, comptime @import("../protocol/names.zig").controlRefusal("a stream name"));
            return null;
        };
        const waitsOnControl = struct {
            fn of(step: definition.Step) bool {
                return switch (step) {
                    .wait_for_signal => |w| @import("../protocol/names.zig").hasControl(w.signal_type),
                    else => false,
                };
            }
        }.of;
        var control_signal = waitsOnControl(def.start);
        for (def.steps) |s| control_signal = control_signal or waitsOnControl(s.step);
        if (control_signal) {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, comptime @import("../protocol/names.zig").controlRefusal("a signal type"));
            return null;
        }
        // Its runs' history names it: no longer than that may.
        if (def.name.len > MAX_WORKFLOW_NAME_LEN) {
            var mb: [96]u8 = undefined;
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, std.fmt.bufPrint(&mb, "a workflow name is at most {d} bytes, not {d}", .{ MAX_WORKFLOW_NAME_LEN, def.name.len }) catch "workflow name too long");
            return null;
        }

        // A trigger reads from its stream without passing a client's
        // request check, so the namespace it names is checked here.
        if (def.trigger) |t| if (t.namespace) |ns| if (ns.len > 0) if (@import("../namespace/handler.zig").nameRefusal(ns)) |why| {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, why);
            return null;
        };
        // And so is its stream's name. Here, not in the parser: a create
        // is parsed again where it applies, and halts there if it doesn't.
        if (def.trigger) |t| if (stream_names.reservedStreamName(t.stream)) {
            shard.sendRefusal(conn, req.header.request_id, .unauthorized, .{ .reason = .reserved_key, .ran = .no, .message = stream_names.RESERVED });
            return null;
        };

        // Validate the definition
        var validation = validator.validateWorkflow(self.allocator, &def) catch {
            shard.sendErrorResponse(conn, req.header.request_id, .internal_error, "validation failed");
            return null;
        };
        defer validation.deinit();

        if (validation.hasErrors()) {
            // Build error message from first error
            if (validation.items().len > 0) {
                shard.sendErrorResponse(conn, req.header.request_id, .bad_request, validation.items()[0].message);
            } else {
                shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "workflow validation failed");
            }
            return null;
        }

        // The name is the request's key (the CLI takes it from the
        // definition), and the definition is stored under it: the two must
        // be the same name, or the definition would be kept under one name
        // while its text says another.
        if (req.key.len == 0) {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "workflow name is required as key");
            return null;
        }
        if (!std.mem.eql(u8, req.key, def.name)) {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "bad request: the request's workflow name and its definition's name differ");
            return null;
        }
        const name = req.key;

        // The applier stores the definition and (re)registers its trigger
        // and schedule from the entry; the same applier runs at boot, so a
        // restart keeps them too.
        // Whether the trigger names the workflow's own namespace is decided
        // here, where the name is the request's, and logged with the entry:
        // a replica applying it may not have the name in its table yet (a
        // replay at boot, before shard 0 publishes), and must read the same
        // stream as the leader.
        const own_ns = if (def.trigger) |t| if (t.namespace) |n| std.mem.eql(u8, n, if (req.namespace.len == 0) "default" else req.namespace) else false else false;
        const proposed = self.proposeCreate(shard, req.ns_id, name, yaml, if (own_ns) entry_mod.Flags.OWN_NAMESPACE else entry_mod.Flags.NONE) catch |err| {
            shard.sendRefusal(conn, req.header.request_id, persistence_mod.failureStatus(err), persistence_mod.failureRefusal(err, "workflow not persisted"));
            return null;
        };
        return proposed;
    }

    // ── START ───────────────────────────────────────────────────────────

    fn handleStart(self: *WorkflowHandler, shard: *Shard, conn: *Connection, req: Request) ?persistence_mod.ProposeResult {
        const workflow_name = req.key;

        if (workflow_name.len == 0) {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "workflow name is required");
            return null;
        }
        if (workflow_name.len > MAX_WORKFLOW_NAME_LEN) {
            var mb: [96]u8 = undefined;
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, std.fmt.bufPrint(&mb, "a workflow name is at most {d} bytes, not {d}", .{ MAX_WORKFLOW_NAME_LEN, workflow_name.len }) catch "workflow name too long");
            return null;
        }

        // Build namespace-qualified key for definition/disabled lookups
        const def_ns_key = self.nsKey(req.ns_id, workflow_name) orelse {
            shard.sendErrorResponse(conn, req.header.request_id, .internal_error, "allocation failed");
            return null;
        };
        defer self.allocator.free(def_ns_key);

        // Check workflow exists
        const def_now = self.defOf(def_ns_key) orelse {
            shard.sendErrorResponse(conn, req.header.request_id, .not_found, "workflow not found");
            return null;
        };

        // Check workflow is not disabled
        if (!def_now.enabled) {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "workflow is disabled");
            return null;
        }

        // Parse the value: [ver_len:u16][ver][has_idem:u8][key_len:u16]?[key]?[has_rid:u8][rid_len:u16]?[rid]?[input...]
        var version: []const u8 = "latest";
        var idempotency_key: ?[]const u8 = null;
        var explicit_run_id: ?[]const u8 = null;
        var input: []const u8 = "{}";

        if (req.value.len >= 2) {
            var offset: usize = 0;
            const value = req.value;

            // Read version
            if (offset + 2 > value.len) {
                shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "malformed start request");
                return null;
            }
            const ver_len = std.mem.readInt(u16, value[offset..][0..2], .little);
            offset += 2;
            if (offset + ver_len > value.len) {
                shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "malformed start request");
                return null;
            }
            if (ver_len > 0) {
                version = value[offset .. offset + ver_len];
            }
            offset += ver_len;

            // Read optional idempotency key
            if (offset < value.len) {
                const has_idem = value[offset];
                offset += 1;
                if (has_idem == 1) {
                    if (offset + 2 > value.len) {
                        shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "malformed start request");
                        return null;
                    }
                    const key_len = std.mem.readInt(u16, value[offset..][0..2], .little);
                    offset += 2;
                    if (offset + key_len > value.len) {
                        shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "malformed start request");
                        return null;
                    }
                    idempotency_key = value[offset .. offset + key_len];
                    offset += key_len;
                }
            }

            // Read optional run_id
            if (offset < value.len) {
                const has_rid = value[offset];
                offset += 1;
                if (has_rid == 1) {
                    if (offset + 2 > value.len) {
                        shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "malformed start request");
                        return null;
                    }
                    const rid_len = std.mem.readInt(u16, value[offset..][0..2], .little);
                    offset += 2;
                    if (offset + rid_len > value.len) {
                        shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "malformed start request");
                        return null;
                    }
                    explicit_run_id = value[offset .. offset + rid_len];
                    offset += rid_len;
                    if (run_id_mod.looksGenerated(.workflow, explicit_run_id.?)) {
                        shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "bad request: run ids of the form wfr-<hex>-<hex>-<hex> are the server's; choose another");
                        return null;
                    }
                    if (explicit_run_id.?.len > MAX_RUN_ID) {
                        shard.sendErrorResponse(conn, req.header.request_id, .bad_request, std.fmt.comptimePrint("bad request: a run id is at most {d} bytes", .{MAX_RUN_ID}));
                        return null;
                    }
                }
            }

            // Remaining bytes are input
            if (offset < value.len) {
                input = value[offset..];
            }
        }

        if (!json_depth.within(input)) {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "input: " ++ json_depth.TOO_DEEP_MESSAGE);
            return null;
        }

        // Enforce idempotency mode: `required` rejects starts with no key.
        if (idempotency_key == null) {
            if (self.defOf(def_ns_key)) |def_rec| {
                if (def_rec.idempotency == .required) {
                    shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "idempotency key is required for this workflow");
                    return null;
                }
            }
        }

        // A leading '_' is the server's (a schedule's or a trigger's start);
        // the applier refuses one on a client's start too.
        if (idempotency_key) |idem_key| if (runs_machine.serverKey(idem_key)) {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, runs_machine.SERVER_KEY_REFUSED);
            return null;
        };

        // A key that already started a run answers with it. A start that
        // passes this while another with its key is uncommitted is decided
        // by the applier.
        if (idempotency_key) |idem_key| {
            if (self.runForIdempotencyKey(req.ns_id, workflow_name, idem_key)) |existing| {
                shard.sendOkResponse(conn, req.header.request_id, existing);
                return null;
            }
        }

        // Generate or use explicit run ID.
        // Server-generated IDs have embedded partition bits
        // for O(1) cross-shard routing on status/signal/cancel/history.
        var run_id_buf: [run_id_mod.MAX_ID_LEN]u8 = undefined;
        const run_id_str = if (explicit_run_id) |rid|
            rid
        else blk: {
            const slot = router.nsKeySlot(req.ns_id, workflow_name);
            break :blk shard.run_id_gen.next(.workflow, slot, shard.raft_node.current_term, &run_id_buf);
        };

        // Build namespace-qualified key for the runs map
        const run_ns_key = self.nsKey(req.ns_id, run_id_str) orelse {
            shard.sendErrorResponse(conn, req.header.request_id, .internal_error, "allocation failed");
            return null;
        };

        // Guard against ID collision (e.g. replayed entry with same key)
        if (self.appliedRun(run_ns_key) != null) {
            self.allocator.free(run_ns_key);
            shard.sendErrorResponse(conn, req.header.request_id, .conflict, "conflict: a run with this id already exists");
            return null;
        }
        self.allocator.free(run_ns_key);

        // The applier creates the run from the entry. It makes history at
        // once: refused while this shard's history lane has no room for it.
        if (shard.historyWait(req.ns_id)) |w| {
            var wb: [256]u8 = undefined;
            shard.sendRefusal(conn, req.header.request_id, .overloaded, .{ .reason = .unclassified, .ran = .no, .message = Shard.sendWaitText(w, &wb) });
            return null;
        }
        // Its namespace's runs here at their limit, or the shard's run
        // budget full: refused now, as apply would, so it spends no start
        // token and logs nothing.
        if (run_share.preCheck(self.defsRead(), req.ns_id, runs_machine.startReserve(req.ns_id, run_id_str, workflow_name, version, idempotency_key orelse ""), .start)) |o| {
            // Counted with the refusals at apply, on this leader only.
            run_share.count(&shard.defaultPartition().store, o);
            var mb: [persistence_mod.Result.MESSAGE_MAX]u8 = undefined;
            shard.sendRefusal(conn, req.header.request_id, .limit, .{ .reason = .memory_share, .ran = .no, .message = run_share.why(&mb, shard.id, o) });
            return null;
        }
        const proposed = self.proposeStart(shard, req.ns_id, run_id_str, workflow_name, version, input, idempotency_key, "workflow_started", null) catch |err| {
            if (err == error.StartRate) {
                _ = self.takeRateWait();
                if (shard.metrics_registry) |m| m.workflow.recordRateRefused(self.rate_wait_by);
                var mb: [160]u8 = undefined;
                const msg = rateRefusal(&mb, self.rate_wait_by, req.ns_id, shard.id, self.start_limits.nsRate());
                shard.sendRefusal(conn, req.header.request_id, .limit, .{ .reason = rateReason(self.rate_wait_by), .ran = .no, .message = msg });
                return null;
            }
            shard.sendRefusal(conn, req.header.request_id, persistence_mod.failureStatus(err), persistence_mod.failureRefusal(err, "run not persisted"));
            return null;
        };
        return proposed;
    }

    /// What a client refused by the start rate is told: its namespace's own
    /// rate, or a busy shard. Held by its share reads as the shard busy: a
    /// share's size would tell one namespace how many others are asking.
    /// The operator's metric says which.
    fn rateRefusal(buf: []u8, by: start_rate.By, ns: NamespaceId, shard_id: u16, ns_rate: u32) []const u8 {
        return switch (by) {
            .namespace => std.fmt.bufPrint(buf, "limit: ns {d} starts on shard {d} at its rate of {d} a second", .{ ns.int(), shard_id, ns_rate }) catch "limit: the namespace's start rate on this shard",
            .shard, .share => std.fmt.bufPrint(buf, "limit: shard {d} is busy starting runs: ns {d} may start again shortly", .{ shard_id, ns.int() }) catch "limit: the shard is busy starting runs",
        };
    }

    /// Told apart for the connection too: its own rate is the client's doing
    /// and counts toward pacing it, a busy shard isn't (`noteAnswer`).
    fn rateReason(by: start_rate.By) proto.Reason {
        return switch (by) {
            .namespace => .start_rate,
            .shard, .share => .starts_busy,
        };
    }

    pub fn hasDutyWork(self: *const WorkflowHandler) bool {
        return self.to_step.count() > 0 or self.parked.count() > 0 or self.timers.count() > 0 or self.paced.count() > 0 or self.held.count() > 0 or self.rewatch or self.walk != .idle;
    }

    /// Run `run_key`'s pass put off until `at_ms` for its pace: out of
    /// `to_step` and `call_dirty`, on `paced` until then. A run put off again
    /// keeps when this leader first did, so what re-indexes it early (a
    /// signal, its call) doesn't start its wait over. One that can't be put
    /// off for want of memory stays in `to_step` if it was there; after a
    /// timer or an ended call it is in no index already, and the walk of the
    /// runs finds it. Never a lap.
    fn notePaced(self: *WorkflowHandler, run_key: []const u8, at_ms: i64) void {
        const e = self.putOff(run_key, at_ms) catch return self.lostIndex(run_key);
        // Empty after a wait for memory too: a child on its parent's bucket
        // refills only from here.
        if (e.first_seen_ms == null) e.first_seen_ms = self.nowMs();
        e.for_memory = false;
        self.unindexToStep(run_key);
        unindexKey(self, &self.call_dirty, run_key);
    }

    /// The first wait of a run whose decision ran out of memory; each after
    /// it is twice the last, up to `MEMORY_WAIT_MAX_MS`.
    const MEMORY_WAIT_MS: i64 = 1_000;
    const MEMORY_WAIT_MAX_MS: i64 = 30_000;

    fn memoryWaitMs(waits: u8) i64 {
        return @min(MEMORY_WAIT_MS << @intCast(@min(waits, 5)), MEMORY_WAIT_MAX_MS);
    }

    /// Run `run_key`'s decision ran out of memory, or its copy did: nothing
    /// is logged, and it is decided again after a wait of its own, whatever
    /// wakes it before (`waitsForMemory`). Until when. A wait that can't be
    /// kept takes the run out of its index all the same, or it would be
    /// decided every tick: the next walk of the runs finds it.
    fn waitForMemory(self: *WorkflowHandler, run_key: []const u8) i64 {
        defer self.sayNoMemory(run_key);
        self.unindexToStep(run_key);
        unindexKey(self, &self.call_dirty, run_key);
        const at = self.nowMs() +| memoryWaitMs(if (self.paced_runs.get(run_key)) |e| e.memory_waits else 0);
        const e = self.putOff(run_key, at) catch {
            self.lostIndex(run_key);
            return at;
        };
        e.first_seen_ms = null;
        e.for_memory = true;
        e.memory_waits +|= 1;
        return at;
    }

    /// Whether run `run_key` still waits for memory. If so it is out of its
    /// index: its place in the queue brings it back.
    fn waitsForMemory(self: *WorkflowHandler, run_key: []const u8) bool {
        const e = self.paced_runs.get(run_key) orelse return false;
        if (!e.for_memory or !e.queued or e.due_ms <= self.nowMs()) return false;
        self.unindexToStep(run_key);
        unindexKey(self, &self.call_dirty, run_key);
        return true;
    }

    /// Run `run_key` on `paced` until `at_ms`, and its entry, for the caller
    /// to say why. Out of memory, nothing changed.
    fn putOff(self: *WorkflowHandler, run_key: []const u8, at_ms: i64) error{OutOfMemory}!*PaceEntry {
        const heap_key = try self.allocator.dupe(u8, run_key);
        errdefer self.allocator.free(heap_key);
        try self.paced.ensureUnusedCapacity(self.allocator, 1);
        if (!self.paced_runs.contains(run_key)) {
            const owned = try self.allocator.dupe(u8, run_key);
            errdefer self.allocator.free(owned);
            try self.paced_runs.put(self.allocator, owned, .{});
        }
        self.paced.push(self.allocator, .{ .at_ms = at_ms, .ns_key = heap_key }) catch unreachable; // room kept above
        const e = self.paced_runs.getPtr(run_key).?;
        e.due_ms = at_ms;
        e.queued = true;
        return e;
    }

    const NO_MEMORY_SAID_MS: i64 = 60_000;

    /// Whether what `last` times may be said again, and if so that it was.
    fn oncePerMinute(self: *const WorkflowHandler, last: *?i64) bool {
        const now = self.triggerNowMs();
        if (last.*) |at| if (now -| at < NO_MEMORY_SAID_MS) return false;
        last.* = now;
        return true;
    }

    /// Memory ran out for run `run_key`'s step, or an index of it: said once
    /// a minute, as it can fail for every run at once, naming this one so an
    /// operator has one to look at.
    fn sayNoMemory(self: *WorkflowHandler, run_key: []const u8) void {
        if (!self.oncePerMinute(&self.no_memory_said_ms)) return;
        log.err("workflow run {f}: not stepped (out of memory), and tried again within 30 s; {d} runs on this shard wait for memory", .{ shown(run_key), self.memoryWaiting() });
    }

    /// How many runs wait for memory. Walks every run put off.
    fn memoryWaiting(self: *const WorkflowHandler) usize {
        var n: usize = 0;
        var it = self.paced_runs.valueIterator();
        while (it.next()) |e| n += @intFromBool(e.for_memory and e.queued);
        return n;
    }

    /// Most paced runs one stepping pass takes back.
    const PACED_PER_PASS: usize = 64;

    /// Runs whose pace is due, indexed again from their wait as applied,
    /// earliest first, before this pass steps anything: the first comes
    /// back in this pass. A run gone or ended since is dropped. Leader only.
    /// How many it took back.
    pub fn popPaced(self: *WorkflowHandler, shard: *Shard) usize {
        if (shard.raft_node.role != .leader) return 0;
        const now = self.nowMs();
        var n: usize = 0;
        while (n < PACED_PER_PASS) {
            const top = self.paced.peek() orelse break;
            if (top.at_ms > now) break;
            const t = self.paced.popIndex(0);
            defer self.allocator.free(t.ns_key);
            const e = self.paced_runs.getEntry(t.ns_key) orelse continue;
            // Replaced by a later deferral, or already back.
            if (!e.value_ptr.queued or e.value_ptr.due_ms != t.at_ms) continue;
            n += 1;
            const live = if (self.appliedRun(t.ns_key)) |r| !appliedStatus(r).isTerminal() else false;
            if (!live) {
                const k = e.key_ptr.*;
                self.paced_runs.removeByPtr(e.key_ptr);
                self.allocator.free(k);
                continue;
            }
            e.value_ptr.queued = false;
            self.reindexReleased(t.ns_key);
        }
        return n;
    }

    /// How long until the stepping duty has a timer or a paced run to take,
    /// as a span on this handler's clock, the one both heaps' times are
    /// on; at or below 0 when one is due. Null when the duty wouldn't take
    /// it: only a ready leader's built caches are popped, and a halted
    /// shard holds the duty (`leaderReady` is already false when halted;
    /// the check says so outright). The earliest entry may be stale, a
    /// deferral replaced or a wait the run moved past: it wakes the loop
    /// once and is dropped when it pops.
    pub fn nextStepDueInMs(self: *const WorkflowHandler, shard: *const Shard) ?i64 {
        if (!shard.raft_node.leaderReady() or shard.offline != null or shard.halted != null) return null;
        if (!self.caches_built) return null;
        var at: ?i64 = null;
        if (self.timers.peek()) |t| at = t.at_ms;
        if (self.paced.peek()) |p| at = if (at) |a| @min(a, p.at_ms) else p.at_ms;
        // Saturating: a timer's time is a logged value, and arithmetic on one
        // must never trap.
        const in: ?i64 = if (at) |a| a -| self.nowMs() else null;
        // Lines stopped for what isn't applied yet go on once more has.
        if (self.lines_stopped) |applied| if (shard.raft_node.last_applied > applied) return 0;
        // A source the start rate holds wakes when its bucket refills: a
        // time on the monotonic clock, so its span is taken on that clock.
        const rate_in: ?i64 = if (self.rate_wake_ms) |w| w -| self.triggerNowMs() else null;
        if (in) |a| return if (rate_in) |r| @min(a, r) else a;
        return rate_in;
    }

    fn clearPaced(self: *WorkflowHandler) void {
        while (self.paced.pop()) |t| self.allocator.free(t.ns_key);
        var it = self.paced_runs.keyIterator();
        while (it.next()) |k| self.allocator.free(k.*);
        self.paced_runs.clearRetainingCapacity();
    }

    /// Most step_started entries one pass proposes, and most runs it looks
    /// at doing so.
    const STEPS_PER_PASS: usize = 64;
    const VISITS_PER_PASS: usize = 4 * STEPS_PER_PASS;

    /// Steps each run that waits on nothing, up to `STEPS_PER_PASS`,
    /// picking up where the last pass stopped. Leader only: a step
    /// proposes.
    pub fn advanceStartedRuns(self: *WorkflowHandler, shard: *Shard) void {
        if (shard.raft_node.role != .leader) return;
        if (self.to_step.count() == 0) return;
        var keys: [STEPS_PER_PASS][]const u8 = undefined;
        var n: usize = 0;
        var visited: usize = 0;
        var it = self.to_step.iterator();
        // A cursor past the end (the map grew or shrank) starts over.
        const start: u32 = if (self.to_step_cursor <= self.to_step.capacity()) self.to_step_cursor else 0;
        it.index = start;
        var wrapped = start == 0;
        defer self.to_step_cursor = it.index;
        while (n < STEPS_PER_PASS and visited < VISITS_PER_PASS) {
            if (wrapped and start != 0 and it.index >= start) break;
            const entry = it.next() orelse {
                // At the end: once more from the top, up to where it began.
                if (wrapped) break;
                wrapped = true;
                it = self.to_step.iterator();
                continue;
            };
            visited += 1;
            if (self.steppingAt(shard, entry.key_ptr.*) != null) continue;
            if (self.endingInFlight(shard, entry.key_ptr.*)) continue;
            keys[n] = self.allocator.dupe(u8, entry.key_ptr.*) catch break;
            n += 1;
        }
        // Stepping one changes the index: keys are taken first.
        for (keys[0..n]) |k| {
            defer self.allocator.free(k);
            self.advanceWorkflow(shard, k);
        }
    }

    /// This node stopped leading: what it proposed and is yet to apply is
    /// decided again by whichever node leads, from what applied, and its
    /// caches go (`clearCaches`): it builds them again when it next leads.
    pub fn dropStartedRuns(self: *WorkflowHandler, shard: *Shard) void {
        _ = shard;
        self.clearStepping();
        var it = self.ending.keyIterator();
        while (it.next()) |k| self.allocator.free(k.*);
        self.ending.clearRetainingCapacity();
        self.clearCaches();
    }

    /// A leader's caches of applied state: the runs it steps (`to_step`,
    /// `parked`, `call_dirty`, `call_timer`, `timers`) and the definitions'
    /// schedules and stream triggers. Built from the store once this node
    /// leads in `term`, and kept from then on by `entryApplied` as each
    /// entry applies on it. A follower keeps none, and nothing a leader
    /// held outlives its term: every term starts from the store. Called
    /// every tick the node leads: the store is walked a chunk a tick
    /// (`stepWalk`), so a large one doesn't hold up the Raft tick and the
    /// leader's heartbeats with it. An entry that applies mid-walk is seen
    /// by `entryApplied` against the store as it then is; the walk reaching
    /// its key later reads the same, so either order builds the same.
    pub fn leadCaches(self: *WorkflowHandler, term: u64) void {
        if (self.caches_term != term) {
            self.clearCaches();
            self.caches_term = term;
            self.rateBegin(term);
            self.startWalk(.defs, true);
        }
        if (self.walk == .idle) {
            // Something was lost: read again, but not straight after the
            // last time. Memory may still be short, and each walk of the
            // runs wakes every one. Both when both are due, or definitions
            // that keep failing would hold up the lost runs for good.
            const now = self.triggerNowMs();
            const runs = self.rewatch and now >= self.runs_walk_at_ms;
            if (self.producers_lost and now >= self.defs_walk_at_ms) self.startWalk(.defs, runs) else if (runs) self.startWalk(.runs, false);
        }
        self.stepWalk();
    }

    const Walk = enum { idle, defs, runs };
    /// The least time between the end of a walk and the next of its kind.
    const WALK_REST_MS: i64 = 1_000;

    /// Whether a walk is under way: the loop doesn't sleep, as a run whose
    /// timer it hasn't armed yet would fire late.
    pub fn walking(self: *const WorkflowHandler) bool {
        return self.walk != .idle;
    }

    /// Most definitions a tick's walk reads: each is parsed.
    const DEFS_PER_TICK: usize = 64;
    /// Most runs a tick's walk reads.
    const RUNS_PER_TICK: usize = 1024;

    fn startWalk(self: *WorkflowHandler, w: Walk, runs_next: bool) void {
        self.walk = w;
        self.walk_runs_next = runs_next;
        self.walk_after_len = 0;
        switch (w) {
            .idle => {},
            .defs => self.producers_lost = false,
            .runs => {
                self.rewatch = false;
                // A call's timer that couldn't be armed may be one of these.
                var ct = self.call_timer.keyIterator();
                while (ct.next()) |k| self.allocator.free(k.*);
                self.call_timer.clearRetainingCapacity();
                // The walk arms every run's timer: those armed already would
                // pile up, one more each per walk.
                while (self.timers.pop()) |t| self.allocator.free(t.ns_key);
            },
        }
    }

    fn stepWalk(self: *WorkflowHandler) void {
        switch (self.walk) {
            .idle => {},
            .defs => if (self.walkChunk(defs_machine.DefFam, DEFS_PER_TICK)) {
                // Flat: a schedule loses the slots that pass meanwhile, and
                // only what isn't built yet is parsed.
                self.defs_walk_at_ms = self.triggerNowMs() +| WALK_REST_MS;
                if (!self.walk_runs_next) return self.endWalk();
                // The runs' first chunk in the same tick: a small store is
                // built in one.
                self.startWalk(.runs, false);
                self.stepWalk();
            },
            .runs => if (self.walkChunk(runs_machine.RunFam, RUNS_PER_TICK)) {
                const rest = if (self.rewatch) memoryWaitMs(self.runs_walks_failed) else WALK_REST_MS;
                self.runs_walks_failed = if (self.rewatch) self.runs_walks_failed +| 1 else 0;
                self.runs_walk_at_ms = self.triggerNowMs() +| rest;
                self.endWalk();
            },
        }
    }

    fn endWalk(self: *WorkflowHandler) void {
        self.walk = .idle;
        self.walk_after_len = 0;
        self.caches_built = true;
    }

    /// Up to `max` more of family `F`'s keys into the caches; whether the
    /// walk reached the end. One that can't be read is logged and passed
    /// over, so the rest are still built.
    fn walkChunk(self: *WorkflowHandler, comptime F: type, max: usize) bool {
        const read = self.defsRead();
        var it = if (self.walk_after_len == 0) read.range(F, "") else read.rangeAfter(F, "", self.walk_after_buf[0..self.walk_after_len]);
        var n: usize = 0;
        while (true) {
            const item = (it.next() catch {
                log.err("a stored workflow {s} could not be read; this leader goes on without it", .{if (F == defs_machine.DefFam) "definition" else "run"});
                continue;
            }) orelse return true;
            if (F == defs_machine.DefFam) self.syncProducers(item.key) else self.runApplied(.workflow_step, item.key);
            n += 1;
            // No create or start makes a longer key than the place holds; if
            // one were there, the chunk would end at the next.
            if (n < max or item.key.len > self.walk_after_buf.len) continue;
            @memcpy(self.walk_after_buf[0..item.key.len], item.key);
            self.walk_after_len = item.key.len;
            return false;
        }
    }

    /// Every leader cache gone (`leadCaches`).
    fn clearCaches(self: *WorkflowHandler) void {
        self.caches_term = 0;
        self.walk = .idle;
        self.walk_after_len = 0;
        self.defs_walk_at_ms = std.math.minInt(i64);
        self.runs_walk_at_ms = std.math.minInt(i64);
        self.runs_walks_failed = 0;
        self.caches_built = false;
        self.producers_lost = false;
        inline for (.{ &self.parked, &self.call_dirty, &self.call_timer, &self.to_step }) |map| {
            var k = map.keyIterator();
            while (k.next()) |key| self.allocator.free(key.*);
            map.clearRetainingCapacity();
        }
        self.to_step_cursor = 0;
        self.call_dirty_cursor = 0;
        while (self.timers.pop()) |t| self.allocator.free(t.ns_key);
        self.clearPaced();
        self.rateBegin(0);
        self.clearHeld();
        self.rewatch = false;
        var tit = self.stream_triggers.iterator();
        while (tit.next()) |entry| {
            self.allocator.free(entry.key_ptr.*);
            self.freeTriggerState(entry.value_ptr);
            _ = global_stream_trigger_count.fetchSub(1, .monotonic);
        }
        self.stream_triggers.clearRetainingCapacity();
        var sit = self.schedules.iterator();
        while (sit.next()) |entry| {
            self.allocator.free(entry.key_ptr.*);
            self.freeScheduleState(entry.value_ptr);
        }
        self.schedules.clearRetainingCapacity();
        var pk = self.producers_built.keyIterator();
        while (pk.next()) |k| self.allocator.free(k.*);
        self.producers_built.clearRetainingCapacity();
    }

    fn clearStepping(self: *WorkflowHandler) void {
        var it = self.stepping.keyIterator();
        while (it.next()) |k| self.allocator.free(k.*);
        self.stepping.clearRetainingCapacity();
        var rit = self.call_retrying.keyIterator();
        while (rit.next()) |k| self.allocator.free(k.*);
        self.call_retrying.clearRetainingCapacity();
    }

    /// What this leader logged and is yet to apply belongs to its term: a
    /// new one starts from what applied.
    fn syncLeaderTerm(self: *WorkflowHandler, shard: *const Shard) void {
        if (self.stepping_term != shard.raft_node.current_term) {
            self.clearStepping();
            self.stepping_term = shard.raft_node.current_term;
        }
    }

    /// Whether run `run_key` has a call retry this leader logged and is yet
    /// to apply. One that applied is forgotten here.
    fn callRetrying(self: *WorkflowHandler, shard: *const Shard, run_key: []const u8) bool {
        self.syncLeaderTerm(shard);
        const index = self.call_retrying.get(run_key) orelse return false;
        if (index > shard.raft_node.last_applied) return true;
        self.forgetCallRetry(run_key);
        return false;
    }

    fn forgetCallRetry(self: *WorkflowHandler, run_key: []const u8) void {
        if (self.call_retrying.fetchRemove(run_key)) |kv| self.allocator.free(kv.key);
    }

    /// Out of memory, it goes unrecorded: the step that logged the retry
    /// still carries it, and only a refused step forgets it.
    fn noteCallRetry(self: *WorkflowHandler, shard: *const Shard, run_key: []const u8, index: u64) void {
        self.syncLeaderTerm(shard);
        const gop = self.call_retrying.getOrPut(self.allocator, run_key) catch return;
        if (!gop.found_existing) {
            gop.key_ptr.* = self.allocator.dupe(u8, run_key) catch {
                self.call_retrying.removeByPtr(gop.key_ptr);
                return;
            };
        }
        gop.value_ptr.* = index;
    }

    // ── SIGNAL ──────────────────────────────────────────────────────────

    /// A client's signal, logged (`workflow_signal`): the client is
    /// answered once it applies, and a run waiting on its type wakes there.
    fn handleSignal(self: *WorkflowHandler, shard: *Shard, conn: *Connection, req: Request) ?persistence_mod.ProposeResult {
        const run_id = req.key;
        if (run_id.len == 0) {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "run_id is required");
            return null;
        }
        // A signal is said in its run's history.
        if (shard.historyWait(req.ns_id)) |w| {
            var wb: [256]u8 = undefined;
            shard.sendRefusal(conn, req.header.request_id, .overloaded, .{ .reason = .unclassified, .ran = .no, .message = Shard.sendWaitText(w, &wb) });
            return null;
        }
        const run_ns_key = self.nsKey(req.ns_id, run_id) orelse {
            shard.sendErrorResponse(conn, req.header.request_id, .internal_error, "allocation failed");
            return null;
        };
        defer self.allocator.free(run_ns_key);
        // What apply refuses, answered at once where this node can tell.
        const applied = self.appliedRun(run_ns_key) orelse {
            shard.sendRefusal(conn, req.header.request_id, .not_found, NO_SUCH_RUN);
            return null;
        };
        if (appliedStatus(applied).isTerminal()) {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "run already finished");
            return null;
        }

        // [signal_len:u16][signal_type][payload...]
        if (req.value.len < 2) {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "signal type is required");
            return null;
        }
        const sig_len: usize = std.mem.readInt(u16, req.value[0..2], .little);
        if (req.value.len - 2 < sig_len) {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "malformed signal");
            return null;
        }
        const signal_type = req.value[2 .. 2 + sig_len];
        if (@import("../protocol/names.zig").hasControl(signal_type)) {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, comptime @import("../protocol/names.zig").controlRefusal("a signal type"));
            return null;
        }
        // No wait can name a longer one.
        if (signal_type.len > parser.MAX_SIGNAL_TYPE) {
            var mb: [96]u8 = undefined;
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, std.fmt.bufPrint(&mb, "a signal type is at most {d} bytes, not {d}", .{ parser.MAX_SIGNAL_TYPE, signal_type.len }) catch unreachable);
            return null;
        }
        // A leading '_' is reserved for types the server makes.
        if (signal_type.len > 0 and signal_type[0] == '_') {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "reserved signal type: a leading '_' is the system's");
            return null;
        }
        const payload = req.value[2 + sig_len ..];
        const buf = self.allocator.alloc(u8, runs_machine.Signal.max_size) catch {
            shard.sendErrorResponse(conn, req.header.request_id, .internal_error, "allocation failed");
            return null;
        };
        defer self.allocator.free(buf);
        const value = runs_machine.Signal.encodeInto(buf, .{ .type = signal_type, .payload = payload }) catch {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "signal too large");
            return null;
        };
        const proposed = persistence_mod.proposeEntryIn(shard, .workflow_signal, entry_mod.Flags.NONE, req.ns_id, run_ns_key, value) catch |err| {
            shard.sendRefusal(conn, req.header.request_id, persistence_mod.failureStatus(err), persistence_mod.failureRefusal(err, "signal not persisted"));
            return null;
        };
        return proposed;
    }

    // ── CANCEL ──────────────────────────────────────────────────────────

    /// A cancelled run's pace as last logged, for its caller: read here by
    /// its leader, from its applied counters. Parked on its own call, its
    /// bucket is down the tree with the run it called, so it hands up none:
    /// one tree holds one bucket. None for counters that won't decode, which
    /// its next step would end it for.
    fn endPaceOf(progress: []const u8, parked_on_call: bool) runs_machine.Back {
        const last = progress_mod.Progress.decode(progress) catch return .{};
        return .{ .paced_ms = last.paced_ms, .unpaced_ms = last.unpaced_ms, .in_stretch = last.in_stretch, .tokens_milli = if (parked_on_call) 0 else last.lap_tokens_milli };
    }

    fn handleCancel(self: *WorkflowHandler, shard: *Shard, conn: *Connection, req: Request) ?persistence_mod.ProposeResult {
        const run_id = req.key;

        if (run_id.len == 0) {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "run_id is required");
            return null;
        }

        const run_ns_key = self.nsKey(req.ns_id, run_id) orelse {
            shard.sendErrorResponse(conn, req.header.request_id, .internal_error, "allocation failed");
            return null;
        };
        defer self.allocator.free(run_ns_key);

        const run = self.appliedRun(run_ns_key) orelse {
            shard.sendRefusal(conn, req.header.request_id, .not_found, NO_SUCH_RUN);
            return null;
        };
        if (appliedStatus(run).isTerminal()) {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "run already finished");
            return null;
        }
        if (req.value.len > MAX_CANCEL_REASON) {
            var msg: [96]u8 = undefined;
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, std.fmt.bufPrint(&msg, "a cancel reason is at most {d} bytes, not {d}", .{ MAX_CANCEL_REASON, req.value.len }) catch "cancel reason too long");
            return null;
        }
        const reason = if (req.value.len > 0) req.value else "cancelled by user";
        const c: runs_machine.Complete = .{ .status = .cancelled, .output = null, .event = terminalEventType(.cancelled), .detail = reason, .workflow = run.workflow, .created_ns = run.created_ns, .end = endPaceOf(run.progress, run.wait == .call) };
        var vbuf: [MAX_CANCEL_REASON + MAX_WORKFLOW_NAME_LEN + 72]u8 = undefined;
        const value = c.encode(&vbuf) orelse {
            shard.sendRefusal(conn, req.header.request_id, .internal_error, proto.notRun("internal error: a cancel that doesn't encode"));
            return null;
        };
        const proposed = self.propose(shard, run_ns_key, value) catch |err| {
            shard.sendRefusal(conn, req.header.request_id, persistence_mod.failureCode(err).toStatus(), proto.notRun(persistence_mod.failureMessage(err, "the cancel was not persisted")));
            return null;
        };
        // The run ends when the entry applies, and the client is answered
        // then. If it never does, the client is told the leader changed, and
        // the run carries on.
        self.noteEnding(run_ns_key, proposed);
        // Its step's call goes, so the run's end, if it comes, finds none.
        if (run.wait == .call) {
            const ns = keyNamespace(run_ns_key);
            proposeClear(shard, ns, calls_mod.callerSlot(ns, run.workflow), run.wait_on) catch {};
        }
        return proposed;
    }

    /// `workflow.run_delete`: an ended run deleted, its history with it.
    /// Refused here for a live one, and at apply for one that isn't there
    /// by then or is another incarnation than the one read here.
    /// What every op by a run's id answers for a run no shard holds:
    /// status, history, signal, cancel and delete alike.
    pub const NO_SUCH_RUN: proto.Refusal = .{ .reason = .not_found, .ran = .no, .message = "not found: no such run" };

    const RunDelete = struct {
        pub const Error = error{ NotFound, NotLeading, OutOfMemory };

        pub fn refusal(err: Error) table_run.Refused {
            return switch (err) {
                error.NotFound => .{ .status = .not_found, .refusal = NO_SUCH_RUN },
                error.NotLeading => .{ .status = .unavailable, .refusal = .{ .reason = .leader_unknown, .ran = .no, .message = "unavailable: this node's leadership isn't settled yet — retry" } },
                error.OutOfMemory => .{ .status = .internal_error, .refusal = .{ .reason = .internal, .ran = .no, .message = "internal error: out of memory" } },
            };
        }

        const Response = table_run.op("workflow.run_delete").response;

        fn run(shard: *Shard, _: *Connection, req: Request) Error!table_run.Outcome(Response) {
            const self = shard.workflow_handler;
            if (!shard.raft_node.leaderReady()) return error.NotLeading;
            if (req.key.len == 0) return error.NotFound;
            const run_key = self.nsKey(req.ns_id, req.key) orelse return error.OutOfMemory;
            defer self.allocator.free(run_key);
            const rec = self.appliedRun(run_key) orelse return error.NotFound;
            if (!appliedStatus(rec).isTerminal()) return .{ .refused = .{ .status = .bad_request, .refusal = .{ .reason = .run_live, .ran = .no, .message = runs_machine.RUN_LIVE } } };
            const d: runs_machine.Delete = .{ .workflow = rec.workflow, .idem = rec.idempotency_key, .created_ns = rec.created_ns };
            const vbuf = try self.allocator.alloc(u8, d.size());
            defer self.allocator.free(vbuf);
            const value = d.encode(vbuf).?;
            const proposed = persistence_mod.proposeEntryIn(shard, .workflow_run_delete, entry_mod.Flags.NONE, req.ns_id, run_key, value) catch |err|
                return .{ .refused = .{ .status = persistence_mod.failureStatus(err), .refusal = persistence_mod.failureRefusal(err, "delete not persisted") } };
            return .{ .park = .{ .proposed = proposed, .answer = answerEmpty } };
        }

        fn answerEmpty(shard: *Shard, conn: *Connection, request_id: u64, _: *const persistence_mod.Result) void {
            table_run.answer(Response, shard, conn, request_id, .{});
        }
    };

    /// `workflow.runs_delete`: a workflow's runs that ended before a time,
    /// oldest first, up to `limit`, read from its ended index; and, with
    /// what room is left, the orphaned histories under it that ended before
    /// then, unless this term already sent their drop. Each is checked
    /// again at apply. Nothing to delete answers at once.
    const RunsDelete = struct {
        pub const Error = RunDelete.Error;
        pub const refusal = RunDelete.refusal;
        const Response = table_run.op("workflow.runs_delete").response;

        fn run(shard: *Shard, _: *Connection, req: Request, before_ms: i64, limit: u32, cursor: []const u8) Error!table_run.Outcome(Response) {
            if (!shard.raft_node.leaderReady()) return error.NotLeading;
            if (req.key.len == 0) return error.NotFound;
            const names = @import("../protocol/names.zig");
            if (names.hasControl(req.key)) return .{ .refused = .{ .status = .bad_request, .refusal = proto.notRun(comptime names.controlRefusal("a workflow name")) } };
            // No workflow has a name that long, so none has runs: as for
            // any other with none.
            // A malformed cursor is refused, whatever the owner.
            _ = bulk.Cursor.decode(cursor) catch return .{ .refused = .{ .status = .bad_request, .refusal = WorkflowHandler.BAD_CURSOR } };
            if (req.key.len > he.MAX_OWNER) return .{ .answer = noneLeft("") };
            return runsDeleteCall(Side, shard, req, before_ms, limit, cursor);
        }

        /// What the shared bulk delete needs of a workflow's.
        const Side = struct {
            pub const family: he.Family = .workflow;

            pub fn handler(shard: *Shard) *WorkflowHandler {
                return shard.workflow_handler;
            }

            pub fn read(shard: *Shard) contract_view.ReadView {
                return shard.workflow_handler.defsRead();
            }

            /// Up to `limit` of the workflow's runs that ended before the
            /// bound, oldest first, onto `runs`; and whether one is left.
            pub fn runsBefore(shard: *Shard, a: Allocator, ns: NamespaceId, owner: []const u8, before_ms: i64, limit: u32, runs: *std.ArrayListUnmanaged(u8)) !struct { n: u32, more: bool } {
                const rd = read(shard);
                var n: u32 = 0;
                const under = try runs_machine.underWorkflow(a, ns, owner);
                var it = rd.range(runs_machine.EndedAtFam, under);
                while (true) {
                    const item = (it.next() catch null) orelse return .{ .n = n, .more = false };
                    const ended_ms = bulk.endedMsOf(item.key, under.len);
                    if (ended_ms >= before_ms) return .{ .n = n, .more = false };
                    if (n == limit) return .{ .n = n, .more = true };
                    const id = item.key[under.len + 8 ..];
                    const rk = try runs_machine.idKeyOf(a, ns, id);
                    const rec = runs_machine.runOf(rd, rk) orelse continue;
                    try appendItem(a, runs, .{ .run = id, .created_ns = rec.created_ns, .completed_ms = ended_ms });
                    n += 1;
                }
            }

            pub fn propose(shard: *Shard, ns: NamespaceId, body: ae.RunsDelete.Value) !persistence_mod.ProposeResult {
                var arena_state = std.heap.ArenaAllocator.init(shard.workflow_handler.allocator);
                defer arena_state.deinit();
                const a = arena_state.allocator();
                const buf = try a.alloc(u8, ae.RunsDelete.encodedSize(body) catch return error.OutOfMemory);
                const bytes = ae.RunsDelete.encodeInto(buf, body) catch return error.OutOfMemory;
                return proposeIn(shard, ns, .workflow_runs_delete, bytes);
            }

            pub fn answer(shard: *Shard, conn: *Connection, request_id: u64, result: *const persistence_mod.Result) void {
                table_run.answer(Response, shard, conn, request_id, answerAfterApply(&shard.workflow_handler.bulk_inflight, result));
            }

            pub fn release(shard: *Shard, ctx: u64) void {
                const h = shard.workflow_handler;
                h.bulk_inflight.release(h.allocator, ctx);
            }
        };

        /// An entry naming no namespace halts every replica that applies
        /// it, so it is refused here, as the action side's is.
        fn proposeIn(shard: *Shard, ns: NamespaceId, comptime etype: entry_mod.EntryType, bytes: []const u8) !persistence_mod.ProposeResult {
            if (ns == .invalid) return error.NamespaceUnknown;
            return shard.raft_node.propose(etype, entry_mod.Flags.NONE, bytes);
        }
    };

    const RunsDeleteValue = table_run.op("workflow.runs_delete").response.Value;

    /// A bulk delete's cursor that doesn't parse as one.
    pub const BAD_CURSOR = proto.notRun("bad request: orphans_cursor is malformed; send back the last answer's, or none");

    /// The answer for an owner none of whose runs can be left: nothing
    /// deleted, nothing more, the caller's cursor as it was.
    pub fn noneLeft(cursor: []const u8) RunsDeleteValue {
        return .{ .deleted = 0, .more = false, .orphans_left = 0, .orphans_taken = 0, .in_progress = false, .orphans_cursor = cursor };
    }

    /// A bulk delete, a workflow's or an action's (`S`, the side): at most
    /// one batch per owner in flight on this leader. A call finding one
    /// proposes nothing and answers in progress. Otherwise it reads up to
    /// `limit` runs that ended before the bound and, with the room left,
    /// walks the owner's orphans from the caller's cursor, at most
    /// `MAX_ORPHANS_VISITED` rows a call. Nothing to delete answers at
    /// once. Nothing after the propose can fail: the mark is set aside
    /// before it, so a proposed entry is never answered as not run.
    pub fn runsDeleteCall(comptime S: type, shard: *Shard, req: Request, before_ms: i64, limit: u32, cursor_bytes: []const u8) error{ NotFound, NotLeading, OutOfMemory }!table_run.Outcome(table_run.op("workflow.runs_delete").response) {
        const h = S.handler(shard);
        const gpa = h.allocator;
        var arena_state = std.heap.ArenaAllocator.init(gpa);
        defer arena_state.deinit();
        const a = arena_state.allocator();
        const ns = req.ns_id;
        const raft = shard.raft_node;
        const read = S.read(shard);
        const decoded = bulk.Cursor.decode(cursor_bytes) catch
            return .{ .refused = .{ .status = .bad_request, .refusal = BAD_CURSOR } };
        const from = bulk.cursorFor(decoded, before_ms);
        const suffix = if (from) |c| c.suffix else "";
        // First, before any read: a batch of this owner's in flight.
        const key = try bulk.markKey(a, ns, req.key);
        if (h.bulk_inflight.live(gpa, key, raft.current_term, raft.last_applied) != null) {
            var none: std.ArrayListUnmanaged(u8) = .empty;
            const runs = try S.runsBefore(shard, a, ns, req.key, before_ms, 0, &none);
            const window = try history_machine.orphansOf(read, a, S.family, ns, req.key, suffix, &.{}, bulk.Skip{ .before_ms = before_ms });
            const more = runs.more or from != null or window.capped or window.left > 0;
            return .{ .answer = .{ .deleted = 0, .more = more, .orphans_left = window.left, .orphans_taken = 0, .in_progress = true, .orphans_cursor = cursor_bytes } };
        }
        var runs: std.ArrayListUnmanaged(u8) = .empty;
        const got_runs = try S.runsBefore(shard, a, ns, req.key, before_ms, limit, &runs);
        const n = got_runs.n;
        h.orphans_sent.at(gpa, raft.current_term);
        try h.orphans_sent.prune(gpa, read, S.family);
        var found: [ae.MAX_RUNS_DELETE]history_machine.Orphan = undefined;
        const room = if (h.orphans_sent.full()) 0 else ae.MAX_RUNS_DELETE - n;
        const walk = try history_machine.orphansOf(read, a, S.family, ns, req.key, suffix, found[0..room], bulk.LeaderSkip{ .before_ms = before_ms, .sent = &h.orphans_sent, .ns = ns, .owner = req.key });
        const pass = try bulk.passAfter(a, from, before_ms, walk);
        if (n == 0 and walk.n == 0) {
            // Answered after this returns, past the arena: from the side's
            // own buffer, which nothing else uses before the answer is sent.
            const out = h.bulk_cursor_out[0..pass.cursor.len];
            @memcpy(out, pass.cursor);
            return .{ .answer = .{ .deleted = 0, .more = !pass.done, .orphans_left = pass.left, .orphans_taken = 0, .in_progress = false, .orphans_cursor = out } };
        }
        var orphans: std.ArrayListUnmanaged(u8) = .empty;
        for (found[0..walk.n]) |o| try appendItem(a, &orphans, .{ .run = o.run, .created_ns = o.created_ns, .completed_ms = @intCast(@min(o.completed_ms, std.math.maxInt(i64))) });
        // Set aside before the propose: nothing after it may fail.
        const reserved = try h.bulk_inflight.reserve(gpa, key, pass.cursor);
        const proposed = S.propose(shard, ns, .{ .ns = ns.int(), .owner = req.key, .before_ms = before_ms, .runs = .{ .bytes = runs.items, .count = n }, .orphans = .{ .bytes = orphans.items, .count = @intCast(walk.n) } }) catch |err| {
            h.bulk_inflight.unreserve(gpa, reserved);
            return .{ .refused = .{ .status = persistence_mod.failureStatus(err), .refusal = persistence_mod.failureRefusal(err, "delete not persisted") } };
        };
        // A hint against resending a drop on its way: one not noted costs
        // at most a second drop of the same rows, which takes nothing.
        for (found[0..walk.n]) |o| h.orphans_sent.note(gpa, ns, req.key, o) catch {
            h.orphan_note_failures +|= 1;
        };
        h.bulk_inflight.put(gpa, reserved, proposed.index, proposed.term, pass.done, pass.left, @intCast(walk.n));
        return .{ .park = .{ .proposed = proposed, .answer = S.answer, .release = S.release, .ctx = proposed.index } };
    }

    /// The answer once a bulk delete's entry applied: apply's, with what
    /// the proposing call's walk found, from its mark (still there: the
    /// release comes after the answer). No mark found answers more, so
    /// the caller asks again rather than stopping early.
    pub fn answerAfterApply(inflight: *const bulk.InFlight, result: *const persistence_mod.Result) RunsDeleteValue {
        const applied = answerOf(result);
        const mark = inflight.byIndex(result.index) orelse return .{ .deleted = applied.deleted, .more = true, .orphans_left = applied.orphans_left, .orphans_taken = 0, .in_progress = false, .orphans_cursor = "" };
        return .{ .deleted = applied.deleted, .more = applied.more or !mark.done, .orphans_left = @max(applied.orphans_left, mark.left), .orphans_taken = mark.taken, .in_progress = false, .orphans_cursor = mark.cursor };
    }

    /// One run a bulk delete takes, onto its encoded list.
    pub fn appendItem(a: Allocator, list: *std.ArrayListUnmanaged(u8), v: ae.DeletedRun.Value) error{OutOfMemory}!void {
        var b: [ae.DeletedRun.max_size]u8 = undefined;
        try list.appendSlice(a, ae.DeletedRun.encodeInto(&b, v) catch return error.OutOfMemory);
    }

    /// A bulk delete's answer, from what its apply said: how many it
    /// deleted, whether more ended before the bound, and the orphans left.
    pub fn answerOf(result: *const persistence_mod.Result) table_run.op("workflow.runs_delete").response.Value {
        var r = result.reader();
        const deleted = r.int(u32) orelse 0;
        const more = (r.int(u8) orelse 0) != 0;
        const left = r.int(u32) orelse 0;
        return .{ .deleted = deleted, .more = more, .orphans_left = left, .orphans_taken = 0, .in_progress = false, .orphans_cursor = "" };
    }

    fn noteEnding(self: *WorkflowHandler, run_key: []const u8, proposed: persistence_mod.ProposeResult) void {
        const gop = self.ending.getOrPut(self.allocator, run_key) catch return;
        if (!gop.found_existing) gop.key_ptr.* = self.allocator.dupe(u8, run_key) catch {
            self.ending.removeByPtr(gop.key_ptr);
            return;
        };
        gop.value_ptr.* = .{ .index = proposed.index, .term = proposed.term };
    }

    /// Whether a cancel this leader proposed for `run_key` may yet apply:
    /// nothing else moves the run meanwhile.
    pub fn endingInFlight(self: *const WorkflowHandler, shard: *const Shard, run_key: []const u8) bool {
        const e = self.ending.get(run_key) orelse return false;
        const raft = shard.raft_node;
        if (raft.role != .leader or raft.last_applied >= e.index) return false;
        return (raft.log.entryTerm(e.index) orelse return false) == e.term;
    }

    // ── STATUS ──────────────────────────────────────────────────────────

    fn handleStatus(self: *WorkflowHandler, shard: *Shard, conn: *Connection, req: Request) void {
        const run_id = req.key;

        if (run_id.len == 0) {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "run_id is required");
            return;
        }

        const run_ns_key = self.nsKey(req.ns_id, run_id) orelse {
            shard.sendErrorResponse(conn, req.header.request_id, .internal_error, "allocation failed");
            return;
        };
        defer self.allocator.free(run_ns_key);

        const run = self.shownRun(run_ns_key, keyName(run_ns_key)) orelse {
            shard.sendRefusal(conn, req.header.request_id, .not_found, NO_SUCH_RUN);
            return;
        };

        // Binary wire format:
        // [run_id_len:u16][run_id][workflow_len:u16][workflow][version_len:u16][version]
        // [status:u8][current_step_len:u16][current_step][input_len:u32][input]
        // [created_at:i64][has_started:u8][started_at?:i64][has_completed:u8][completed_at?:i64]
        // [has_wait_signal:u8][wait_signal_len:u16][wait_signal]?
        // [has_output:u8]([output_len:u32][output][output_truncated:u8])?
        // An ended run's input is empty, and its output its first
        // `OUTPUT_PREVIEW` bytes: its history holds both whole.
        const current_step = run.current_step_name_owned orelse "start";
        // Sized to the run. Each field is bounded where the run was made: the
        // start entry (key < 600 bytes, value <= 65000) and the completion
        // record (under 64 KiB) hold every one, so each length fits its field.
        const size = 2 + run.run_id_owned.len + 2 + run.workflow_name_owned.len + 2 + run.workflow_version_owned.len +
            1 + 2 + current_step.len + 4 + run.input_owned.len + 8 +
            1 + (if (run.started_at_ms != null) @as(usize, 8) else 0) + 1 + (if (run.completed_at_ms != null) @as(usize, 8) else 0) +
            1 + (if (run.wait_signal_type_owned) |sig| 2 + sig.len else 0) +
            1 + (if (run.output_owned) |o| 4 + o.len + 1 else 0);
        const wire_buf = self.allocator.alloc(u8, size) catch {
            shard.sendErrorResponse(conn, req.header.request_id, .internal_error, "out of memory");
            return;
        };
        defer self.allocator.free(wire_buf);
        var fbs: std.Io.Writer = .fixed(wire_buf);
        const w = &fbs;
        w.writeInt(u16, @intCast(run.run_id_owned.len), .little) catch unreachable;
        w.writeAll(run.run_id_owned) catch unreachable;
        w.writeInt(u16, @intCast(run.workflow_name_owned.len), .little) catch unreachable;
        w.writeAll(run.workflow_name_owned) catch unreachable;
        w.writeInt(u16, @intCast(run.workflow_version_owned.len), .little) catch unreachable;
        w.writeAll(run.workflow_version_owned) catch unreachable;
        w.writeByte(@backingInt(run.status)) catch unreachable;
        w.writeInt(u16, @intCast(current_step.len), .little) catch unreachable;
        w.writeAll(current_step) catch unreachable;
        w.writeInt(u32, @intCast(run.input_owned.len), .little) catch unreachable;
        w.writeAll(run.input_owned) catch unreachable;
        w.writeInt(i64, run.created_at_ms, .little) catch unreachable;
        for ([_]?i64{ run.started_at_ms, run.completed_at_ms }) |at| {
            w.writeByte(@intFromBool(at != null)) catch unreachable;
            if (at) |v| w.writeInt(i64, v, .little) catch unreachable;
        }
        if (run.wait_signal_type_owned) |sig| {
            w.writeByte(1) catch unreachable;
            w.writeInt(u16, @intCast(sig.len), .little) catch unreachable;
            w.writeAll(sig) catch unreachable;
        } else {
            w.writeByte(0) catch unreachable;
        }
        // Optional: output (composed from definition's output mapping)
        if (run.output_owned) |output| {
            w.writeByte(1) catch unreachable;
            w.writeInt(u32, @intCast(output.len), .little) catch unreachable;
            w.writeAll(output) catch unreachable;
            w.writeByte(@intFromBool(run.output_truncated)) catch unreachable;
        } else {
            w.writeByte(0) catch unreachable;
        }
        std.debug.assert(fbs.end == size);

        shard.sendOkResponse(conn, req.header.request_id, fbs.buffered());
    }

    /// A run as a read shows it: as applied, so every node answers alike.
    const ShownRun = struct {
        run_id_owned: []const u8,
        workflow_name_owned: []const u8,
        workflow_version_owned: []const u8,
        status: RunStatus,
        current_step_name_owned: ?[]const u8,
        input_owned: []const u8,
        created_at_ms: i64,
        started_at_ms: ?i64,
        completed_at_ms: ?i64,
        wait_signal_type_owned: ?[]const u8,
        output_owned: ?[]const u8,
        /// An ended run's output is its first `OUTPUT_PREVIEW` bytes: more
        /// were cut, and its history holds the whole.
        output_truncated: bool = false,
        search_tags_owned: ?[]const u8,
    };

    fn shownRun(self: *WorkflowHandler, run_key: []const u8, run_id: []const u8) ?ShownRun {
        const rec = self.appliedRun(run_key) orelse return null;
        const status = appliedStatus(rec);
        return .{
            .run_id_owned = run_id,
            .workflow_name_owned = rec.workflow,
            .workflow_version_owned = rec.version,
            .status = status,
            .current_step_name_owned = if (rec.step.len > 0) rec.step else null,
            .input_owned = rec.input,
            .created_at_ms = rec.created_at_ms,
            .started_at_ms = rec.created_at_ms,
            .completed_at_ms = if (rec.completed_at_ms != 0) rec.completed_at_ms else null,
            .wait_signal_type_owned = if (!status.isTerminal() and rec.wait == .signal) rec.wait_on else null,
            .output_owned = if (rec.has_output != 0) rec.output else null,
            .output_truncated = rec.output_truncated,
            .search_tags_owned = if (rec.search_tags.len > 0) rec.search_tags else null,
        };
    }

    pub const SeqEvent = history_read.SeqEvent;
    pub const HistoryPage = history_read.Page;
    pub const HistoryAnswer = history_read.Answer;
    pub const MAX_HISTORY_PAGE = history_read.MAX_PAGE;
    pub const HISTORY_LOST = history_read.LOST;
    pub const HISTORY_MISSING = history_read.MISSING;
    pub const HistoryRequest = history_read.Query;

    /// Run `run_key`'s history as applied, `rec` its run, as
    /// `history_read.read` answers it. Points into `a`.
    pub fn readRunHistory(self: *WorkflowHandler, a: Allocator, run_key: []const u8, rec: runs_machine.Run.Value, window: StreamHandler.HistoryWindow, asked: u32, final: bool) error{OutOfMemory}!HistoryAnswer {
        const stream = self.history orelse return .{ .page = .{ .events = &.{}, .more = null } };
        const ended: ?u64 = if (appliedStatus(rec).isTerminal()) @intCast(@max(rec.completed_at_ms, 0)) else null;
        return history_read.read(a, stream, self.defsRead(), .{
            .family = .workflow,
            .ns = keyNamespace(run_key),
            .owner = rec.workflow,
            .run = keyName(run_key),
            .created_ns = rec.created_ns,
            .ended_ms = ended,
            .flushed = rec.hist_flushed,
            .pending = rec.hist_pending,
        }, window, asked, final);
    }

    // ── LIST RUNS ───────────────────────────────────────────────────────

    pub const RunInfo = struct {
        run_id: []const u8,
        workflow: []const u8,
        status: []const u8,
        created_at: i64,
    };

    /// Run `run_key` (id `run_id`) as a list shows it, if it matches the
    /// status and the lowercased search; null for one that doesn't, or that
    /// isn't there. The search reads at most `SEARCH_SPAN` bytes of each
    /// field, so a page's cost is bounded whatever a run holds.
    pub fn listedRun(self: *WorkflowHandler, run_key: []const u8, run_id: []const u8, status_filter: []const u8, search_lower: []const u8) Listed {
        const run = self.shownRun(run_key, run_id) orelse return .missing;
        if (status_filter.len > 0 and !std.mem.eql(u8, run.status.toString(), status_filter)) return .filtered;
        if (search_lower.len > 0) {
            const matched = containsLower(span(run.run_id_owned), search_lower) or
                containsLower(span(run.workflow_name_owned), search_lower) or
                (if (run.current_step_name_owned) |step| containsLower(span(step), search_lower) else false) or
                containsLower(span(run.input_owned), search_lower) or
                (if (run.search_tags_owned) |tags| containsLower(span(tags), search_lower) else false);
            if (!matched) return .filtered;
        }
        return .{ .shown = .{
            .run_id = run.run_id_owned,
            .workflow = run.workflow_name_owned,
            .status = run.status.toString(),
            .created_at = run.started_at_ms orelse run.created_at_ms,
        } };
    }

    /// A list's verdict on one indexed run: shown, filtered out, or not there.
    pub const Listed = union(enum) { shown: RunInfo, filtered, missing };

    /// The most of one field a list's search reads.
    pub const SEARCH_SPAN: usize = 4096;
    // All of a run's search attributes, so a search misses none it kept.
    comptime {
        std.debug.assert(runs_machine.MAX_ATTRIBUTES <= SEARCH_SPAN);
    }

    fn span(field: []const u8) []const u8 {
        return field[0..@min(field.len, SEARCH_SPAN)];
    }

    const ListRunsQuery = struct {
        limit: u32,
        status: ?[]const u8,
        cursor: ?[]const u8,
        search: ?[]const u8,
    };

    /// Value: [limit:u32]([len:u16][bytes]) for status, cursor and search; an
    /// empty field is no filter. Null when any field runs past the value.
    fn parseListRunsQuery(value: []const u8) ?ListRunsQuery {
        if (value.len < 4) return null;
        var offset: usize = 4;
        var fields: [3]?[]const u8 = undefined;
        for (&fields) |*field| {
            if (value.len - offset < 2) return null;
            const len = std.mem.readInt(u16, value[offset..][0..2], .little);
            offset += 2;
            if (value.len - offset < len) return null;
            field.* = if (len > 0) value[offset .. offset + len] else null;
            offset += len;
        }
        return .{
            .limit = std.mem.readInt(u32, value[0..4], .little),
            .status = fields[0],
            .cursor = fields[1],
            .search = fields[2],
        };
    }

    /// A workflow's runs, or every workflow's when the request names none,
    /// newest first, a page at a time (`list_runs`).
    fn handleListRuns(_: *WorkflowHandler, shard: *Shard, conn: *Connection, req: Request) void {
        const query = parseListRunsQuery(req.value) orelse {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "invalid list-runs request");
            return;
        };
        const status = query.status orelse "";
        const search = query.search orelse "";
        if (status.len > system_ops.MAX_RUN_STATUS) return shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "bad request: no run has a status that long");
        if (search.len > system_ops.MAX_RUN_SEARCH) return shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "bad request: a run search is at most 4096 bytes");
        const after: ?list_runs.RunAt.Value = if (query.cursor) |c|
            list_runs.decodeCursor(c) orelse return shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "bad request: a malformed cursor")
        else
            null;
        // Lowercased once for case-insensitive matching: all of it, so a
        // long query matches no more than it says.
        var search_buf: [system_ops.MAX_RUN_SEARCH]u8 = undefined;
        const q: list_runs.Query = .{
            .limit = if (query.limit == 0) list_runs.DEFAULT_LIMIT else @min(query.limit, list_runs.MAX_LIMIT),
            .status = status,
            .search = std.ascii.lowerString(search_buf[0..search.len], search),
            .after = after,
        };
        // One workflow's runs are on the shard that took the request.
        if (req.key.len > 0 or shard.shardCount() == 1) return list_runs.answerOwn(shard, conn, req, q);
        switch (list_runs.start(shard, conn, req, q)) {
            .asked => conn.response_deferred = true,
            .refused => |r| shard.sendRefusal(conn, req.header.request_id, r.status, r.refusal),
        }
    }

    // ── GET DEFINITION ──────────────────────────────────────────────────

    fn handleGetDefinition(self: *WorkflowHandler, shard: *Shard, conn: *Connection, req: Request) void {
        const name = req.key;

        if (name.len == 0) {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "workflow name is required");
            return;
        }

        const ns_key = self.nsKey(req.ns_id, name) orelse {
            shard.sendErrorResponse(conn, req.header.request_id, .internal_error, "allocation failed");
            return;
        };
        defer self.allocator.free(ns_key);

        const def = self.defOf(ns_key) orelse {
            shard.sendErrorResponse(conn, req.header.request_id, .not_found, "");
            return;
        };

        // If a specific version is requested, check it matches
        if (req.value.len > 0) {
            if (!std.mem.eql(u8, def.version, req.value)) {
                shard.sendErrorResponse(conn, req.header.request_id, .not_found, "");
                return;
            }
        }

        shard.sendOkResponse(conn, req.header.request_id, def.yaml);
    }

    // ── DISABLE / ENABLE ────────────────────────────────────────────────

    /// Logged, so every replica holds it and a restart or a new leader
    /// keeps it; answered when it applies.
    fn handleSetEnabled(self: *WorkflowHandler, shard: *Shard, conn: *Connection, req: Request, enabled: bool) ?persistence_mod.ProposeResult {
        if (req.key.len == 0) {
            shard.sendErrorResponse(conn, req.header.request_id, .bad_request, "workflow name is required");
            return null;
        }
        const ns_key = self.nsKey(req.ns_id, req.key) orelse {
            shard.sendErrorResponse(conn, req.header.request_id, .internal_error, "allocation failed");
            return null;
        };
        defer self.allocator.free(ns_key);
        if (self.defOf(ns_key) == null) {
            shard.sendErrorResponse(conn, req.header.request_id, .not_found, "workflow not found");
            return null;
        }
        return persistence_mod.proposeEntryIn(shard, .workflow_enabled, entry_mod.Flags.NONE, req.ns_id, ns_key, &.{@intFromBool(enabled)}) catch |err| {
            shard.sendRefusal(conn, req.header.request_id, persistence_mod.failureCode(err).toStatus(), proto.notRun(persistence_mod.failureMessage(err, "not persisted")));
            return null;
        };
    }

    // ── LIST DEFINITIONS ────────────────────────────────────────────────

    fn handleListDefinitions(self: *WorkflowHandler, shard: *Shard, conn: *Connection, req: Request) void {
        const DefInfo = struct { name: []const u8, version: []const u8, created_at: i64, enabled: bool };
        var defs: std.ArrayListUnmanaged(DefInfo) = .empty;
        defer defs.deinit(self.allocator);

        const id = req.ns_id.bytes();
        var dit = self.defsRead().range(defs_machine.DefFam, &id);
        while (dit.next() catch unreachable) |rec| { // written by the machine alone
            const def = rec.value.v;
            defs.append(self.allocator, .{
                .name = def.name,
                .version = def.version,
                .created_at = def.created_at_ms,
                .enabled = def.enabled != 0,
            }) catch {
                shard.sendErrorResponse(conn, req.header.request_id, .internal_error, "allocation failed");
                return;
            };
        }

        // The walk's answer, for a shard with no walk context (`walk.zig`):
        // [count:u32]([name_len:u16][name][version_len:u16][version][created_at:i64][enabled:u8])*
        // [has_more:u8][cursor_len:u16]
        var total: usize = 4; // count
        for (defs.items) |d| {
            total += 2 + d.name.len + 2 + d.version.len + 8 + 1;
        }
        total += 1 + 2; // trailer

        const buf = self.allocator.alloc(u8, total) catch {
            shard.sendErrorResponse(conn, req.header.request_id, .internal_error, "allocation failed");
            return;
        };
        defer self.allocator.free(buf);

        // Fewer definitions than a hash map counts (u32); each name and
        // version came from a create entry under 64 KiB.
        std.mem.writeInt(u32, buf[0..4], @intCast(defs.items.len), .little);
        var pos: usize = 4;
        for (defs.items) |d| {
            std.mem.writeInt(u16, buf[pos..][0..2], @intCast(d.name.len), .little);
            pos += 2;
            @memcpy(buf[pos..][0..d.name.len], d.name);
            pos += d.name.len;
            std.mem.writeInt(u16, buf[pos..][0..2], @intCast(d.version.len), .little);
            pos += 2;
            @memcpy(buf[pos..][0..d.version.len], d.version);
            pos += d.version.len;
            std.mem.writeInt(i64, buf[pos..][0..8], d.created_at, .little);
            pos += 8;
            buf[pos] = @intFromBool(d.enabled);
            pos += 1;
        }
        buf[pos] = 0; // has_more
        pos += 1;
        std.mem.writeInt(u16, buf[pos..][0..2], 0, .little); // cursor_len

        shard.sendOkResponse(conn, req.header.request_id, buf);
    }

    // ── Step Executor ───────────────────────────────────────────────────

    /// Most steps a run may take without waiting or taking a signal: a
    /// safety net against definitions that loop for good. Counted in its
    /// logged progress, as such a loop is logged in several passes.
    const MAX_ADVANCE_STEPS: u16 = 256;

    /// What a step that makes a call may need beside the call and what its
    /// pass held before: its step's name, a failed call's output row, the two
    /// calls' ids, its counters, its workflow, its fixed fields and lengths,
    /// and a plan executor's start and the wait it ends with.
    const CALL_STEP_REST: usize = runs_machine.MAX_NAME +
        (runs_machine.MAX_NAME + ae.MAX_OUTCOME + OUTPUT_FIXED) +
        2 * ae.MAX_RUN_ID + progress_mod.Progress.max_size + MAX_WORKFLOW_NAME_LEN + STEP_FIXED +
        (2 * runs_machine.MAX_NAME + 2 * EVENT_REST);
    const STEP_FIXED: usize = 256;
    const OUTPUT_FIXED: usize = 16;
    /// An event's type and lengths, at most, beside its detail.
    const EVENT_REST: usize = 64;
    /// The most a step's value may take, whatever its run's key.
    const STEP_LIMIT: usize = persistence_mod.MAX_PERSIST_PAYLOAD - entry_mod.COMMAND_PREFIX_SIZE - MAX_START_KEY;
    /// What a step that makes no call and builds no output may need beside
    /// what its pass held before: its fixed fields, its counters, its
    /// workflow, the call it settles, its step's name and its wait's two, a
    /// failed call's output row, a signal it takes, and three events: its
    /// wait, its end and the run's.
    const STEP_REST: usize = runs_machine.Step.min_size + progress_mod.Progress.max_size + MAX_WORKFLOW_NAME_LEN + ae.MAX_RUN_ID +
        2 * runs_machine.MAX_NAME + runs_machine.MAX_WAIT_ON +
        (runs_machine.StepOutput.min_size + runs_machine.MAX_NAME + ae.MAX_OUTCOME + "{}".len) +
        (runs_machine.Take.min_size + runs_machine.MAX_SIGNAL_TYPE) +
        3 * runs_machine.Event.min_size +
        ("waiting_for_signal".len + runs_machine.MAX_SIGNAL_TYPE) +
        ("step_completed".len + runs_machine.MAX_NAME) +
        ("workflow_timed_out".len + runs_machine.MAX_NAME);
    /// The most a pass's events and takes may come to before it takes another
    /// step: past it, it is logged as it stands and the run goes on in its
    /// next pass. Less before a step that may make a call (`callRoom`).
    const STEP_ROOM: usize = STEP_LIMIT - STEP_REST;
    /// The same before the largest call, so it fits beside what is held.
    const PASS_ROOM: usize = CALL_REST - CALL_STEP_REST;
    /// And the most events: one step, or one plan executor, adds at most 8,
    /// and the log keeps `MAX_STEP_EVENTS`, its marker and a run's end
    /// among them.
    const MAX_PASS_EVENTS: usize = runs_machine.MAX_STEP_EVENTS - 2 - 8;
    comptime {
        // What a new pass holds before its first step (that it is paced)
        // never stops it.
        std.debug.assert(PASS_ROOM > 512 and PASS_ROOM < STEP_ROOM);
        // A failed call's output is "{}".
        std.debug.assert(runs_machine.Step.min_size <= STEP_FIXED);
        std.debug.assert(runs_machine.StepOutput.min_size + "{}".len <= OUTPUT_FIXED);
        std.debug.assert(runs_machine.Event.min_size + "plan_executor_exhausted".len <= EVENT_REST);
        // A plan's last executor that fails and ends its run logs four
        // events, after an earlier one's output row: they fit `STEP_REST`
        // too, as a terminal's name is shorter than a step's.
        const plan_end = runs_machine.Step.min_size + progress_mod.Progress.max_size + MAX_WORKFLOW_NAME_LEN + ae.MAX_RUN_ID +
            runs_machine.MAX_NAME +
            (runs_machine.StepOutput.min_size + runs_machine.MAX_NAME + ae.MAX_OUTCOME + "{}".len) +
            4 * runs_machine.Event.min_size +
            ("plan_executor_start".len + "plan_executor_exhausted".len + "step_completed".len + 3 * runs_machine.MAX_NAME) +
            ("workflow_timed_out".len + parser.MAX_TERMINAL_NAME);
        std.debug.assert(plan_end <= STEP_REST);
    }

    /// The most `run`'s pass may hold before step `step`, its input `input`
    /// bytes; null when it may hold no step before it. A completed run's
    /// output, when its definition builds one, goes in the entry that ends
    /// it and may be nearly as long, so a wait that completes its run starts
    /// a pass. A run step that does so by failing at once is left what the
    /// largest call would be.
    fn stepRoom(run: *const RunRecord, def: *const definition.WorkflowDefinition, step: ?definition.Step, input: usize) ?usize {
        switch (step orelse return STEP_ROOM) {
            .wait_for_signal => |w| return if (completesWithOutput(def, w.getTransition(definition.StepOutcome.success))) null else STEP_ROOM,
            .run => |s| {
                // The outcomes a step has without a call's end.
                for ([_][]const u8{ definition.StepOutcome.failure, definition.StepOutcome.execution_failure }) |outcome| {
                    if (completesWithOutput(def, s.resolveTransition(outcome))) return PASS_ROOM;
                }
                return callRoom(run, input);
            },
        }
    }

    /// Whether `transition` completes its run, which then has an output.
    fn completesWithOutput(def: *const definition.WorkflowDefinition, transition: ?definition.Transition) bool {
        const t = transition orelse return false;
        return def.output != null and resolveTerminalStatus(t.target, def.terminals) == .completed;
    }

    /// The most `run`'s pass may hold before its step calls something with
    /// `input` bytes: what an entry has left beside the call, its target and
    /// version taken at their longest. One too large to log fails its step.
    fn callRoom(run: *const RunRecord, input: usize) usize {
        const step = run.current_step_name_owned orelse "start";
        const call = ae.Call.min_size + run.run_id_owned.len + run.workflow_name_owned.len + step.len +
            ae.MAX_ACTION_NAME + ae.MAX_VERSION + ae.MAX_RUN_ID + input;
        return @min(STEP_ROOM, STEP_LIMIT - CALL_STEP_REST - @min(call, MAX_LOGGED_CALL));
    }

    /// Whether `run`'s pass holds too much, past `room` bytes, to take
    /// another step in.
    fn passFull(run: *const RunRecord, room: usize) bool {
        const events = run.history.items[@min(run.hist_logged, run.history.items.len)..];
        if (events.len > MAX_PASS_EVENTS) return true;
        var held: usize = 0;
        for (events) |e| held += runs_machine.Event.min_size + e.event_type_owned.len + e.detail_owned.len;
        for (run.takes.items) |t| held += runs_machine.Take.min_size + t.len;
        return held > room;
    }

    /// Why a run its pace held for two minutes of paced time ended, and what
    /// to change. Wall time is up to about twice that until the loop wakes
    /// for the pace queue.
    const SPUN_DETAIL = "the run stepped at its pace ({d} laps a second) for 2 minutes of paced time; set lap_rate above the loop's rate, or max_steps to bound it";
    /// Why a run whose loop through a child was held at its pace ended.
    const SPUN_CHILD_DETAIL = "a run it called ({f}) stepped at its pace for 2 minutes of paced time; set lap_rate on the workflows in the tree above the loop's rate, or max_steps to bound it";

    /// This leader's clock, or a test's.
    fn nowMs(self: *const WorkflowHandler) i64 {
        if (@import("builtin").is_test) if (self.test_now_ms) |t| return t;
        return @import("stdx").time.milliTimestamp();
    }

    /// Drive a run through the workflow step graph.
    ///
    /// Starting from the run's current position (start step if null),
    /// execute `.run` steps by invoking actions via the ActionsHandler,
    /// resolve input mappings via JSONPath, and follow transitions.
    /// When a `.wait_for_signal` step is reached the run enters `.waiting`
    /// and this method returns. Async (user-hosted) actions also park the
    /// run in `.waiting` until the action completes. When a terminal
    /// transition is reached the run is completed/failed accordingly.
    ///
    /// `shard` provides access to the ActionsHandler for action invocation.
    /// `run_ns_key` must be a key that is valid in `self.runs`.
    /// Takes run `run_ns_key`'s next steps, until it waits or ends, and
    /// logs them as one step. Within a decision already taken (a call's
    /// end resumes it, say), they join that decision.
    fn advanceWorkflow(self: *WorkflowHandler, shard: *Shard, run_ns_key: []const u8) void {
        if (self.runs.getPtr(run_ns_key)) |run| return self.advanceCopy(shard, run_ns_key, run);
        if (self.waitsForMemory(run_ns_key)) return;
        // At its namespace's quota: held without a copy, and out of
        // `to_step` until its hold clears, so no pass looks at it again.
        if (stepsHeld(shard, keyNamespace(run_ns_key))) return self.holdQuota(run_ns_key);
        const run = (self.tryTakeRun(shard, run_ns_key) catch {
            _ = self.waitForMemory(run_ns_key);
            return;
        }) orelse return;
        if (run.ending == null and !self.endingInFlight(shard, run_ns_key)) self.advanceCopy(shard, run_ns_key, run);
        switch (self.commitRun(shard, run_ns_key)) {
            .held => |h| if (h.kind == .quota) self.holdQuota(run_ns_key),
            else => {},
        }
    }

    /// Whether `ns`'s runs' steps are held at its quota, as committed.
    fn stepsHeld(shard: *Shard, ns: NamespaceId) bool {
        return hq.atUsage(.{ .store = &shard.defaultPartition().store }, ns);
    }

    /// Run `run_key` held at its namespace's quota: out of `to_step` and
    /// `call_dirty`, kept on its hold's list. Its release indexes it again
    /// from its wait as applied (`reindexReleased`).
    fn holdQuota(self: *WorkflowHandler, run_key: []const u8) void {
        self.unindexToStep(run_key);
        unindexKey(self, &self.call_dirty, run_key);
        self.holdTimer(.{ .ns = keyNamespace(run_key), .kind = .quota }, run_key);
    }

    fn advanceCopy(self: *WorkflowHandler, shard: *Shard, run_ns_key: []const u8, run: *RunRecord) void {
        if (run.ending != null) return;
        const ns = keyNamespace(run_ns_key);

        // Look up the definition
        const def_ns_key = self.nsKey(ns, run.workflow_name_owned) orelse return;
        defer self.allocator.free(def_ns_key);

        // A run with no definition to step by ends, saying so, rather than
        // waiting at its step for good.
        const def_record = self.defOf(def_ns_key) orelse
            return self.completeRun(shard, run_ns_key, run, .failed, "workflow definition not found", 0);

        // Parse the definition to access the step graph
        var def = self.parseStored(def_record.yaml, def_ns_key) catch
            return self.completeRun(shard, run_ns_key, run, .failed, "workflow definition doesn't parse", 0);
        defer def.deinit(self.allocator);

        const now_ms: i64 = self.nowMs();

        // Whether this pass holds a step already: a call's end or a wait's
        // timeout it goes on from, or one taken below.
        var holds_step = run.hist_logged < run.history.items.len;

        switch (self.takeLap(shard, run_ns_key, run, def.lap_rate, now_ms)) {
            .go => {},
            .put_off, .ended => return,
        }

        // Initialize step_outputs if needed
        if (run.step_outputs == null) {
            run.step_outputs = StepOutputMap.init();
        }

        while (run.mid_plan or run.steps_unwaited < MAX_ADVANCE_STEPS) {
            // The step, and its input as it would call with it: they say how
            // much the pass may hold before it.
            const next: ?definition.Step = if (run.current_step_name_owned) |step_name| def.getStep(step_name) else def.start;
            var resolved_input: ?[]u8 = null;
            defer if (resolved_input) |ri| self.allocator.free(ri);
            var input_too_deep = false;
            if (next) |s| if (s == .run) if (s.run.input_mapping) |mapping| {
                resolved_input = jsonpath.resolveInput(
                    self.passAllocator(),
                    mapping,
                    run.input_owned,
                    if (run.step_outputs) |*so| so else null,
                    run.run_id_owned,
                    now_ms,
                ) catch |err| failed: {
                    input_too_deep = err == error.JsonTooDeep;
                    break :failed null;
                };
            };
            // This step's name, or its input, may be the one that was lost.
            if (self.ranOut(run)) return;
            const step_input: []const u8 = resolved_input orelse run.input_owned;

            // Logged as it stands: the run, waiting for nothing, goes on in
            // its next pass, this step not counted.
            const room = stepRoom(run, &def, next, step_input.len) orelse if (holds_step) return else STEP_ROOM;
            if (passFull(run, room)) return;
            holds_step = true;
            const mid_plan = run.mid_plan;
            run.mid_plan = false;
            if (!mid_plan) {
                run.steps_unwaited += 1;
                if (def.max_steps) |most| if (run.steps_taken >= most) {
                    var db: [MAX_CANCEL_REASON]u8 = undefined;
                    return self.completeRun(shard, run_ns_key, run, .failed, std.fmt.bufPrint(&db, "the run took its definition's max_steps ({d})", .{most}) catch "the run took its definition's max_steps", now_ms);
                };
                run.steps_taken +|= 1;
            }

            const step = next orelse
                return self.completeRun(shard, run_ns_key, run, .failed, "step not found in definition", now_ms);

            switch (step) {
                .run => |run_step| {
                    // Record step start
                    const step_label = run.current_step_name_owned orelse "start";
                    if (!mid_plan) self.addHistoryEvent(run, "step_started", step_label, now_ms);

                    if (input_too_deep)
                        return self.completeRun(shard, run_ns_key, run, .failed, "step input: " ++ json_depth.TOO_DEEP_MESSAGE, now_ms);

                    // Execute the step and determine outcome
                    const outcome_or_park = self.executeRunStep(shard, run, &def, run_step, step_input, room, step_label, ns, now_ms);

                    // null outcome means run is parked (async action), or its
                    // pass is full inside a plan
                    const raw_outcome = outcome_or_park orelse return;

                    // Polling: a `pending` outcome on a `poll:` step parks for a
                    // backoff re-invocation instead of transitioning. On exhaustion
                    // the effective outcome becomes `timeout`.
                    const outcome = switch (self.applyPollPolicy(run, run_step, raw_outcome, step_label, now_ms)) {
                        .parked => return,
                        .proceed => |o| o,
                    };

                    // Check retry on failure. A plan's executors retry by
                    // their own policies (the parser refuses a plan step's).
                    if (!run_step.isPlan() and
                        (std.mem.eql(u8, outcome, definition.StepOutcome.failure) or
                            std.mem.eql(u8, outcome, definition.StepOutcome.execution_failure)))
                    {
                        if (run_step.retry) |retry| {
                            if (run.retry_count < retry.max_attempts) {
                                run.retry_count += 1;
                                self.addHistoryEvent(run, "step_retry", step_label, now_ms);
                                continue; // retry same step immediately
                            }
                        }
                    }

                    self.addHistoryEvent(run, "step_completed", step_label, now_ms);
                    run.steps_executed += 1;

                    // Follow transition
                    const transition = run_step.resolveTransition(outcome) orelse {
                        // No matching transition — fail
                        self.completeRun(shard, run_ns_key, run, .failed, "no transition for outcome", now_ms);
                        return;
                    };

                    // Check if target is a terminal (builtin or custom)
                    if (resolveTerminalStatus(transition.target, def.terminals)) |status| {
                        self.completeRun(shard, run_ns_key, run, status, transition.target, now_ms);
                        return;
                    }

                    // Transition to next step
                    self.setCurrentStep(run, transition.target);
                },

                .wait_for_signal => |wait_step| {
                    const step_label = run.current_step_name_owned orelse "start";
                    // Whether a signal of its type applied already. Out of
                    // memory: the run stops at this step, taken again later.
                    const held = runs_machine.signalsHeld(self.passAllocator(), self.defsRead(), run_ns_key, wait_step.signal_type) catch |err| switch (err) {
                        error.OutOfMemory => return,
                        error.Malformed => {
                            self.completeRun(shard, run_ns_key, run, .failed, "the run's signals won't decode", now_ms);
                            return;
                        },
                    };
                    // Less those this decision's waits took already.
                    var took: u64 = 0;
                    for (run.takes.items) |t| took += @intFromBool(std.mem.eql(u8, t, wait_step.signal_type));
                    const signal_found = held > took;
                    self.addHistoryEvent(run, "waiting_for_signal", wait_step.signal_type, now_ms);

                    // A signal's match brings the run back here, so this is
                    // how any wait ends too.
                    self.clearWaitTimeout(run);
                    if (signal_found) {
                        // It takes the signal: the step that logs this
                        // removes it, so another wait of its type needs
                        // another.
                        const owned_take = self.passAllocator().dupe(u8, wait_step.signal_type) catch return;
                        run.takes.append(self.passAllocator(), owned_take) catch {
                            self.allocator.free(owned_take);
                            return;
                        };
                        run.steps_unwaited = 0;
                        self.addHistoryEvent(run, "step_completed", step_label, now_ms);
                        run.steps_executed += 1;
                        const transition = wait_step.getTransition(definition.StepOutcome.success) orelse {
                            self.completeRun(shard, run_ns_key, run, .failed, "no success transition for wait step", now_ms);
                            return;
                        };

                        if (resolveTerminalStatus(transition.target, def.terminals)) |status| {
                            self.completeRun(shard, run_ns_key, run, status, transition.target, now_ms);
                            return;
                        }
                        self.setCurrentStep(run, transition.target);
                        continue; // advance to next step
                    }

                    // No signal yet — park the run in waiting state
                    run.status = .waiting;
                    const owned_sig = self.passAllocator().dupe(u8, wait_step.signal_type) catch return;
                    if (run.wait_signal_type_owned) |old| self.allocator.free(old);
                    run.wait_signal_type_owned = owned_sig;

                    // Record timeout deadline if configured
                    if (wait_step.timeout_ms) |timeout_ms| {
                        // Saturating: a timeout past the clock never fires.
                        run.wait_timeout_at_ms = now_ms +| timeout_ms;
                        if (wait_step.on_timeout) |target| {
                            if (run.wait_timeout_target_owned) |old| self.allocator.free(old);
                            run.wait_timeout_target_owned = self.passAllocator().dupe(u8, target) catch null;
                        }
                    }
                    return; // will resume when signal arrives or timeout fires
                },
            }
        }

        // Safety: too many steps — possible infinite loop in definition
        self.completeRun(shard, run_ns_key, run, .failed, "max step limit reached", now_ms);
    }

    /// Its pace decides this pass, before it logs anything: a pass is a lap,
    /// and one past its bucket waits for its token, logging nothing. A step
    /// pass decides it as it starts (`advanceCopy`); every other pass is
    /// decided where its step is logged (`commitRun`), an end on a resume
    /// included, so a caller's end carries the bucket it took over from its
    /// child, never its own from before its call. Decided once a copy: a
    /// pass resumed within it is the same lap.
    const Lap = enum { go, put_off, ended };

    /// Run `run`'s definition's `lap_rate`, for a lap decided where it isn't
    /// parsed already; the default's when it can't be read.
    fn lapRateOf(self: *WorkflowHandler, run_ns_key: []const u8, run: *const RunRecord) ?u32 {
        const def_ns_key = self.nsKey(keyNamespace(run_ns_key), run.workflow_name_owned) orelse return null;
        defer self.allocator.free(def_ns_key);
        const rec = self.defOf(def_ns_key) orelse return null;
        var def = self.parseStored(rec.yaml, def_ns_key) catch return null;
        defer def.deinit(self.allocator);
        return def.lap_rate;
    }

    fn takeLap(self: *WorkflowHandler, shard: *Shard, run_ns_key: []const u8, run: *RunRecord, lap_rate: ?u32, now_ms: i64) Lap {
        if (run.lap_decided) return .go;
        run.lap_decided = true;
        const rate = pacing.rateOf(lap_rate, self.max_lap_rate);
        const entry = self.paced_runs.get(run_ns_key);
        switch (pacing.decide(.{
            .bucket = run.pace,
            .first_from_seed = run.pace_seeded,
            .first_seen_ms = if (entry) |e| e.first_seen_ms else null,
            .now_ms = now_ms,
            .rate = rate,
            .child = run.child_report,
        })) {
            .defer_until => |at| {
                run.paced_until = at;
                return .put_off;
            },
            .take => |t| {
                run.pace = t.bucket;
                run.pace_seeded = false;
                if (t.stretch_began) {
                    var rb: [32]u8 = undefined;
                    self.addHistoryEvent(run, "steps_paced", std.fmt.bufPrint(&rb, "{d} laps a second", .{rate}) catch "", now_ms);
                }
                if (t.spun) {
                    var db: [MAX_CANCEL_REASON]u8 = undefined;
                    const why = if (t.adopted)
                        std.fmt.bufPrint(&db, SPUN_CHILD_DETAIL, .{client_names.escaped(run.child_report_from_owned orelse "")}) catch "a run it called stepped at its pace for 2 minutes of paced time"
                    else
                        std.fmt.bufPrint(&db, SPUN_DETAIL, .{rate}) catch "the run stepped at its pace for 2 minutes of paced time";
                    self.completeRun(shard, run_ns_key, run, .failed, why, now_ms);
                    return .ended;
                }
                return .go;
            },
        }
    }

    /// Execute a single run step. Returns the step outcome string, or null
    /// if the run was parked waiting for an async action.
    fn executeRunStep(
        self: *WorkflowHandler,
        shard: *Shard,
        run: *RunRecord,
        def: *const definition.WorkflowDefinition,
        run_step: definition.RunStep,
        step_input: []const u8,
        room: usize,
        step_label: []const u8,
        ns: NamespaceId,
        now_ms: i64,
    ) ?[]const u8 {
        if (run_step.isAction()) {
            return self.invokeAction(shard, run, run_step.targetName(), step_input, step_label, ns, true, now_ms);
        } else if (run_step.isPlan()) {
            return self.executePlan(shard, run, def, run_step.targetName(), step_input, room, step_label, ns, now_ms);
        } else if (run_step.isChildWorkflow()) {
            return self.executeChildWorkflow(shard, run, run_step, step_input, step_label, ns, now_ms);
        }
        return definition.StepOutcome.execution_failure;
    }

    /// Invoke a child workflow (`run: "@workflow/<name>[:version]"`).
    /// Creates a child run on the shard that owns the child workflow, parks the
    /// parent, and returns null. The parent resumes via checkPendingActions when
    /// the child reaches a terminal state (completed → success, otherwise failure).
    fn executeChildWorkflow(
        self: *WorkflowHandler,
        shard: *Shard,
        run: *RunRecord,
        run_step: definition.RunStep,
        step_input: []const u8,
        step_label: []const u8,
        ns: NamespaceId,
        now_ms: i64,
    ) ?[]const u8 {
        // `@workflow/<name>` or `@workflow/<name>:<version>`: a pinned version
        // starts only if it is the one the child's shard holds.
        const raw = run_step.targetName();
        const version = definition.childVersion(run_step.target);
        const child_name = if (version) |v| raw[0 .. raw.len - v.len - 1] else raw;
        return self.callStep(shard, run, .workflow, child_name, version orelse "", step_input, step_label, ns, false, now_ms);
    }

    /// How long a step whose start the log was too full to take waits
    /// before it's tried again.
    pub const STEP_ROOM_RETRY_MS: i64 = 100;

    /// A step's start the log was too full to take: the run waits on its
    /// poll timer and runs the step again, rather than failing it. Its
    /// history says so once per wait.
    fn holdStepForRoom(self: *WorkflowHandler, run: *RunRecord, step_label: []const u8, now_ms: i64) ?[]const u8 {
        if (!run.waiting_for_room) self.addHistoryEvent(run, "step_waiting_for_room", step_label, now_ms);
        run.waiting_for_room = true;
        run.status = .waiting;
        run.poll_next_at_ms = now_ms + STEP_ROOM_RETRY_MS;
        return null;
    }

    /// The shard a pending action or child run is on, from its slot; null
    /// when nothing is pending.
    fn slotShard(shard: *const Shard, slot: ?u32) ?u16 {
        return shard.router.slotToShard(slot orelse return null);
    }

    /// Execute a plan step: try its executors in the pass's order (`orderPass`),
    /// each one's circuit breaker consulted before it is attempted, whatever
    /// the selection.
    /// Returns the outcome string, or null if parked waiting for an async action.
    fn executePlan(
        self: *WorkflowHandler,
        shard: *Shard,
        run: *RunRecord,
        def: *const definition.WorkflowDefinition,
        plan_name: []const u8,
        step_input: []const u8,
        room: usize,
        step_label: []const u8,
        ns: NamespaceId,
        now_ms: i64,
    ) ?[]const u8 {
        const plan = def.getPlan(plan_name) orelse {
            self.addHistoryEvent(run, "plan_not_found", plan_name, now_ms);
            return definition.StepOutcome.execution_failure;
        };

        // The pass's executor order, by the plan's selection.
        // The parser refuses a longer list.
        std.debug.assert(plan.executors.len <= plan_types.MAX_PLAN_EXECUTORS);
        const exec_count: u8 = @intCast(plan.executors.len);
        self.planMemory(shard);
        if (run.plan_order_len != exec_count) {
            self.orderPass(shard, run, plan, ns, run.plan_order[0..exec_count]);
            run.plan_order_len = exec_count;
        }
        const exec_order = run.plan_order[0..exec_count];

        while (run.plan_executor_idx < exec_count) {
            // As `advanceCopy` does before a step: one pass may skip or fail
            // many executors, and the plan's place is logged with it.
            if (passFull(run, room)) {
                run.mid_plan = true;
                return null;
            }
            const natural_idx = exec_order[run.plan_executor_idx];
            const executor = plan.executors[natural_idx];

            // Its breaker, under any selection, before attempting it, as
            // this decision's own results so far leave it: a retry isn't
            // made past the breaker its last failure opened. Half-open lets
            // one call through, the probe, until its result.
            const admit: plan_types.ExecutorHealth.Admit = if (executor.breaker) |breaker_cfg|
                self.admitsNow(run, ns, plan_name, executor.name, breaker_cfg)
            else
                .yes;
            if (admit == .no) {
                self.addHistoryEvent(run, "plan_breaker_skip", executor.name, now_ms);
                run.plan_executor_idx += 1;
                run.plan_executor_retry_count = 0;
                continue;
            }

            // Track natural index for async resume health recording
            run.plan_executor_natural_idx = natural_idx;

            // A retry for room is the same start, already recorded.
            if (!run.waiting_for_room) self.addHistoryEvent(run, "plan_executor_start", executor.name, now_ms);

            // Plan executor action_name stores the raw YAML "run" value
            // (e.g. "@actions/process-payment").  Strip the prefix so the
            // actions handler can look it up by its registered name.
            const resolved_action = if (std.mem.startsWith(u8, executor.action_name, "@actions/"))
                executor.action_name["@actions/".len..]
            else
                executor.action_name;

            // With another executor to try, a missing action doesn't hold the
            // step up; the last that can run waits, as a step with no plan does.
            const can_wait = !self.anotherExecutorCanRun(run, plan, exec_order[run.plan_executor_idx + 1 ..], ns, plan_name);
            const outcome = self.invokeAction(shard, run, resolved_action, step_input, step_label, ns, can_wait, now_ms);

            // The probe is the call made: one held for room is no call.
            if (admit == .probe and !(outcome == null and run.waiting_for_room))
                self.stagePlanEffect(run, ns, plan_name, executor.name, .probe);

            // Parked for async action — will resume via resumeFromAction
            if (outcome == null) return null;

            const success = std.mem.eql(u8, outcome.?, definition.StepOutcome.success);

            // Health for synchronous completions: health-weighted orders by
            // it, and every breaker counts its failures.
            self.stageResult(run, ns, plan_name, executor, success);

            // Success — reset plan state and return
            if (success) {
                self.addHistoryEvent(run, "plan_executor_success", executor.name, now_ms);
                resetPlanPass(run);
                return outcome;
            }

            // Failure — check per-executor retry
            if (executor.retry) |retry| {
                if (run.plan_executor_retry_count < retry.max_attempts) {
                    run.plan_executor_retry_count += 1;
                    self.addHistoryEvent(run, "plan_executor_retry", executor.name, now_ms);
                    continue;
                }
            }

            // Executor exhausted — advance to next
            self.addHistoryEvent(run, "plan_executor_exhausted", executor.name, now_ms);
            run.plan_executor_idx += 1;
            run.plan_executor_retry_count = 0;
        }

        // All executors exhausted
        resetPlanPass(run);
        return definition.StepOutcome.failure;
    }

    /// Whether one of `order`'s executors could run: its breaker, if it has
    /// one, isn't holding it back.
    fn anotherExecutorCanRun(self: *WorkflowHandler, run: *const RunRecord, plan: definition.InlinePlan, order: []const u8, ns: NamespaceId, plan_name: []const u8) bool {
        for (order) |i| {
            const executor = plan.executors[i];
            const cfg = executor.breaker orelse return true;
            if (self.admitsNow(run, ns, plan_name, executor.name, cfg) != .no) return true;
        }
        return false;
    }

    /// Invoke an action by name via the ActionsHandler.
    /// Returns the step outcome, or null if parked for async completion.
    fn invokeAction(
        self: *WorkflowHandler,
        shard: *Shard,
        run: *RunRecord,
        action_name: []const u8,
        input: []const u8,
        step_label: []const u8,
        ns: NamespaceId,
        can_wait: bool,
        now_ms: i64,
    ) ?[]const u8 {
        return self.callStep(shard, run, .action, action_name, "", input, step_label, ns, can_wait, now_ms);
    }

    /// A step's call of an action's run or a child workflow's run: logged
    /// here, with the callee's start sent to its slot from that entry. The
    /// callee's shard answers it, and tells this one when the callee ends.
    /// Its run id is chosen here, from this shard's own generator, in the
    /// callee's slot: the generator's ids carry the shard that drew them, so
    /// no other shard's draw names the same run. Asking again names it too.
    fn callStep(self: *WorkflowHandler, shard: *Shard, run: *RunRecord, kind: ae.CallKind, target: []const u8, version: []const u8, input: []const u8, step_label: []const u8, ns: NamespaceId, can_wait: bool, now_ms: i64) ?[]const u8 {
        const slot = router.nsKeySlot(ns, target);
        if (input.len > ae.MAX_INPUT) {
            self.addHistoryEvent(run, "step_call_too_large", "input too large to log", now_ms);
            return definition.StepOutcome.execution_failure;
        }
        // A child's runs' history names its workflow: one named longer is
        // none that could exist. An action's name is bounded too.
        if (kind == .workflow and target.len > MAX_WORKFLOW_NAME_LEN) {
            self.addHistoryEvent(run, "step_call_too_large", "a workflow name is longer than a run's history may name", now_ms);
            return definition.StepOutcome.execution_failure;
        }
        if (kind == .action and target.len > ae.MAX_ACTION_NAME) {
            self.addHistoryEvent(run, "step_call_too_large", "an action name is longer than an action may have", now_ms);
            return definition.StepOutcome.execution_failure;
        }
        // Its start goes to the callee's shard: held, as for a full log,
        // while that outbox, this shard's, or the namespace's share of
        // either has no room, so one tenant's calls can't fill them.
        if (shard.sendWait(shard.router.slotToShard(slot), .main, ns) != null) return self.holdStepForRoom(run, step_label, now_ms);
        var run_id_buf: [run_id_mod.MAX_ID_LEN]u8 = undefined;
        const run_id = shard.run_id_gen.next(if (kind == .action) .action else .workflow, slot, shard.raft_node.current_term, &run_id_buf);
        const buf = self.passAllocator().alloc(u8, ae.Call.max_size) catch return null; // not logged (`ranOut`)
        const payload = ae.Call.encodeInto(buf, .{
            .ns = ns.int(),
            .kind = kind,
            .caller_run = run.run_id_owned,
            .caller_workflow = run.workflow_name_owned,
            .step = step_label,
            .target = target,
            .version = version,
            .run = run_id,
            .input = input,
            .can_wait = can_wait,
            // A child starts from this run's bucket after this lap.
            .pace_tokens = run.pace.tokens_milli,
            .pace_paced_ms = run.pace.paced_ms,
            .pace_unpaced_ms = run.pace.unpaced_ms,
            .pace_in_stretch = run.pace.in_stretch,
        }) catch {
            // Its names and its version are within bounds by now: a
            // definition past them is refused.
            self.allocator.free(buf);
            self.addHistoryEvent(run, "step_call_too_large", "a name or version is longer than a call may carry", now_ms);
            return definition.StepOutcome.execution_failure;
        };
        run.waiting_for_room = false;
        // The call goes in the step that waits on it, with that step's
        // other fields: one that can't fit an entry fails the step.
        if (payload.len > MAX_LOGGED_CALL) {
            self.allocator.free(buf);
            self.addHistoryEvent(run, "step_call_too_large", "input too large to log", now_ms);
            return definition.StepOutcome.execution_failure;
        }
        if (run.call_payload) |old| self.allocator.free(old);
        // What a failed shrink leaves is freed whole; its length isn't.
        run.call_payload = null;
        run.call_payload = self.passAllocator().realloc(buf, payload.len) catch {
            self.allocator.free(buf);
            return null; // not logged (`ranOut`)
        };
        self.parkForCall(run, kind, run_id, step_label, target, slot, now_ms);
        return null;
    }

    /// The most a step's call may take: an entry, less room for the rest of
    /// the step that makes it (its key, its fields, a few events).
    pub const MAX_LOGGED_CALL: usize = STEP_LIMIT - CALL_REST;
    const CALL_REST: usize = 8 * 1024;

    /// Proposes a step's call entry, charged to its namespace's share of
    /// the log's room as a client's write is.
    fn proposeCharged(shard: *Shard, ns: NamespaceId, etype: entry_mod.EntryType, payload: []const u8) !@import("../raft/node.zig").ProposeResult {
        shard.raft_node.charge_ns = ns.int();
        defer shard.raft_node.charge_ns = 0;
        return shard.raft_node.propose(etype, entry_mod.Flags.NONE, payload);
    }

    /// Compute the shard ID that owns the given action.
    fn resolveActionShardId(self: *WorkflowHandler, shard: *Shard, ns: NamespaceId, action_name: []const u8) u16 {
        _ = self;
        const hash = router.routeNsKey(ns, action_name);
        const target = shard.router.route(hash);
        return switch (target) {
            .local => shard.id,
            .shard => |t| t.shard_id,
        };
    }

    /// Why a call was refused: what its answer said (a repair's skip), or
    /// the one other refusal, a run id another caller holds.
    fn refusedWhy(call: ?calls_mod.Call.Value) []const u8 {
        if (call) |c| if (c.outcome.len > 0) return c.outcome;
        return "its run id names another caller's run";
    }

    /// A step's call as this shard has applied it.
    fn callOf(shard: *Shard, run: *const RunRecord, action_rid: []const u8) ?calls_mod.Call.Value {
        const ns = keyNamespace(run.ns_key);
        const read: contract_view.ReadView = .{ .store = &shard.defaultPartition().store };
        return calls_mod.callOf(read, ns, calls_mod.callerSlot(ns, run.workflow_name_owned), action_rid);
    }

    /// The first wait before asking again for a call whose action isn't
    /// registered, and the longest: each is twice the last.
    pub const CALL_RETRY_FIRST_MS: u64 = 5_000;
    pub const CALL_RETRY_MAX_MS: u64 = 60_000;

    /// The wait after a call's `attempts`th start before the next.
    pub fn callRetryMs(attempts: u32) u64 {
        const doublings: u6 = @intCast(@min(@max(attempts, 1) - 1, 16));
        return @min(CALL_RETRY_FIRST_MS << doublings, CALL_RETRY_MAX_MS);
    }

    /// Whether a step's call is settled, so the step resumes: its run
    /// ended; its action wasn't registered and the step can't wait, or has
    /// waited `missing_action_wait_ms`; it was refused for room and its step
    /// has waited all it may (`ROOM_WAIT_MS`); or its entry applied without making
    /// a call. Meanwhile one whose action isn't registered is asked for
    /// again, waiting longer each time.
    fn callSettled(self: *WorkflowHandler, shard: *Shard, run: *RunRecord, action_rid: []const u8, now_ms: i64) bool {
        // Recorded with the step that waits on it: none is a call cleared
        // already, which the step takes as lost.
        const c = callOf(shard, run, action_rid) orelse return true;
        switch (c.state) {
            .sent, .started => return false,
            .done, .refused => return true,
            .no_action => {
                // With no wait set it fails at once, saying nothing of a wait.
                if (!c.can_wait or shard.actions_handler.missing_action_wait_ms == 0) return true;
                if (!run.call_unregistered_noted) {
                    run.call_unregistered_noted = true;
                    self.addHistoryEvent(run, "action_not_registered", c.target, now_ms);
                }
                if (run.call_retry_index > shard.raft_node.last_applied or self.callRetrying(shard, run.ns_key)) return false;
                const now_ns: u64 = @intCast(@max(now_ms, 0) *| std.time.ns_per_ms);
                if (now_ns >= waitedOutNs(c, shard.actions_handler.missing_action_wait_ms)) return true;
                const wait_ms = heldRetryMs(c.state, c.attempts);
                if (now_ns < c.last_ns +| wait_ms * std.time.ns_per_ms or now_ms < run.call_retry_at_ms) return false;
                _ = self.retryCall(shard, run, action_rid, c, now_ms);
                return false;
            },
            .over_budget => {
                // A step that can't wait fails at once, saying why. A child's
                // step never waits for its workflow to be created, but does
                // wait for memory to free on the child's shard.
                if (!c.can_wait and c.kind == .action) return true;
                const wait = roomWait(c, run.room_waited_ms, run.call_retry_at_ms, keyName(run.ns_key));
                if (wait.spent) return now_ms >= wait.due_ms;
                // Said once, however long the hold: memory frees when it
                // frees, and each ask again adds nothing to history.
                if (!run.call_over_budget_noted) {
                    run.call_over_budget_noted = true;
                    self.addHistoryEvent(run, "call_held_over_budget", c.outcome, now_ms);
                }
                if (run.call_retry_index > shard.raft_node.last_applied or self.callRetrying(shard, run.ns_key)) return false;
                if (now_ms < wait.due_ms) return false;
                // Only a wait that was asked out counts: not one for the
                // start rate, a busy log or a node that was down.
                if (self.retryCall(shard, run, action_rid, c, now_ms)) run.room_waited_ms +|= wait.planned_ms;
                return false;
            },
            .over_quota => {
                // A step that can't wait does too: room comes as runs end
                // and are deleted or the quota is raised. Said once,
                // however long the hold.
                const wait = roomWait(c, run.room_waited_ms, run.call_retry_at_ms, keyName(run.ns_key));
                if (wait.spent) return now_ms >= wait.due_ms;
                if (!run.call_over_quota_noted) {
                    run.call_over_quota_noted = true;
                    self.addHistoryEvent(run, "call_held_over_quota", c.outcome, now_ms);
                }
                if (run.call_retry_index > shard.raft_node.last_applied or self.callRetrying(shard, run.ns_key)) return false;
                if (now_ms < wait.due_ms) return false;
                // Only a wait that was asked out counts: not one for the
                // start rate, a busy log or a node that was down.
                if (self.retryCall(shard, run, action_rid, c, now_ms)) run.room_waited_ms +|= wait.planned_ms;
                return false;
            },
        }
    }

    /// How long a call held at its callee's quota waits before asking again,
    /// after `attempts`: 5 s, doubling, at most 10 minutes. Room comes only
    /// as runs are deleted or the quota raised, so it asks less often than a
    /// memory hold does.
    pub fn quotaRetryMs(attempts: u32) u64 {
        const doublings: u6 = @intCast(@min(@max(attempts, 1) - 1, 16));
        return @min(CALL_RETRY_FIRST_MS << doublings, QUOTA_RETRY_MAX_MS);
    }

    pub const QUOTA_RETRY_MAX_MS: u64 = 600_000;

    /// How long a call in `state` waits before asking again: a quota hold
    /// on its own backoff, a missing action or a memory hold on the call's.
    /// Both sites that wait on a held call read it here.
    pub fn heldRetryMs(state: calls_mod.State, attempts: u32) u64 {
        return if (state == .over_quota) quotaRetryMs(attempts) else callRetryMs(attempts);
    }

    /// How long a step's calls wait for room in all before it gives up,
    /// plus up to `ROOM_SPREAD_MS` by its run's id: an early failure frees
    /// room, which later ones find on their last ask. Without an end, live
    /// parents can fill a limit while each waits for a child with no room
    /// to start, and none of them ever ends.
    ///
    /// Room goes to whoever asks next, and a new call asks at once: under
    /// steady calls an old one, minutes from its next ask, may give up while
    /// newer ones pass. Asking more often would narrow that, but a shard may
    /// hold tens of thousands waiting, and each ask is logged.
    pub const ROOM_WAIT_MS: u32 = 15 * 60_000;
    pub const ROOM_SPREAD_MS: u32 = 60_000;
    /// With that spent, how long after a refusal the step takes it: its
    /// tries then come slower than any pace counts as spinning.
    pub const ROOM_SPENT_MS: u64 = 100;

    pub fn roomDeadlineMs(run_id: []const u8) u32 {
        return ROOM_WAIT_MS + @as(u32, @intCast(std.hash.Wyhash.hash(0, run_id) % ROOM_SPREAD_MS));
    }

    const RoomWait = struct {
        /// The step has waited all it may: it gives up at `due_ms`.
        /// Otherwise it asks again then, having waited `planned_ms` more.
        spent: bool,
        due_ms: i64,
        planned_ms: u32,
    };

    /// What a call refused for room waits for next, its step having waited
    /// `waited_ms` so far. Both sites that wait on a held call read it here.
    fn roomWait(c: calls_mod.Call.Value, waited_ms: u32, retry_at_ms: i64, run_id: []const u8) RoomWait {
        const left = roomDeadlineMs(run_id) -| waited_ms;
        if (left == 0) return .{ .spent = true, .due_ms = ceilMs(c.last_ns +| ROOM_SPENT_MS * std.time.ns_per_ms), .planned_ms = 0 };
        const planned: u32 = @intCast(@min(heldRetryMs(c.state, c.attempts), left));
        return .{ .spent = false, .due_ms = @max(ceilMs(c.last_ns +| @as(u64, planned) * std.time.ns_per_ms), retry_at_ms), .planned_ms = planned };
    }

    /// Whether a settled call was refused for room: no fault of its target.
    fn refusedForRoom(call: ?calls_mod.Call.Value) bool {
        const c = call orelse return false;
        return c.state == .over_budget or c.state == .over_quota;
    }

    /// Asks again for a call whose action wasn't registered, or that was
    /// refused for room: whether it was proposed. Not proposed (a busy log,
    /// a step-down): asked again a second later. Its index goes in the step
    /// this pass logs, so a refused step or a dropped one forgets it: only
    /// `call_retrying` then keeps a second from being logged before the
    /// first applies. A pass that ran out of memory already asks nothing.
    fn retryCall(self: *WorkflowHandler, shard: *Shard, run: *RunRecord, action_rid: []const u8, c: calls_mod.Call.Value, now_ms: i64) bool {
        if (self.ranOut(run)) return false;
        run.call_retry_at_ms = now_ms +| 1_000;
        const ns = keyNamespace(run.ns_key);
        // Its start is sent again: not while its outbox has no room.
        if (shard.sendWait(shard.router.slotToShard(router.nsKeySlot(ns, c.target)), .main, ns) != null) return false;
        var buf: [ae.CallRetry.max_size]u8 = undefined;
        const payload = ae.CallRetry.encodeInto(&buf, .{ .ns = ns.int(), .slot = calls_mod.callerSlot(ns, run.workflow_name_owned), .run = action_rid }) catch return false;
        run.call_retry_index = (proposeCharged(shard, ns, .step_call_retry, payload) catch return false).index;
        self.noteCallRetry(shard, run.ns_key, run.call_retry_index);
        if (shard.metrics_registry) |m| m.workflow.recordActionCallRetry();
        // A hold over memory or the quota was said once, when it started.
        if (c.state == .over_budget or c.state == .over_quota) return true;
        var nb: [ae.MAX_ACTION_NAME + 96]u8 = undefined;
        const next_s = callRetryMs(c.attempts +| 1) / 1000;
        self.addHistoryEvent(run, "action_call_retry", std.fmt.bufPrint(&nb, "waiting for action {s} to be registered, retry in {d} s", .{ c.target, next_s }) catch c.target, now_ms);
        return true;
    }

    fn proposeClear(shard: *Shard, ns: NamespaceId, slot: u16, action_rid: []const u8) !void {
        var buf: [ae.CallClear.max_size]u8 = undefined;
        const payload = try ae.CallClear.encodeInto(&buf, .{ .ns = ns.int(), .slot = slot, .run = action_rid });
        _ = try proposeCharged(shard, ns, .step_call_clear, payload);
    }

    /// Whether run `run_id`, a child, must wait to end: its parent's outbox
    /// has no room for its end.
    fn parentWait(shard: *Shard, ns: NamespaceId, run_id: []const u8) bool {
        const read: contract_view.ReadView = .{ .store = &shard.defaultPartition().store };
        const p = children_mod.parentOf(read, ns, run_id) orelse return false;
        return shard.sendWait(shard.router.slotToShard(p.parent_slot), .main, ns) != null;
    }

    /// Parent records one pass looks at, at most.
    pub const CHILD_SCAN_MAX: usize = 256;

    fn freeChildStarting(self: *WorkflowHandler) void {
        var kit = self.child_starting.keyIterator();
        while (kit.next()) |k| self.allocator.free(k.*);
        self.child_starting.clearRetainingCapacity();
    }

    /// The namespaces with parent records get a line, if they have none:
    /// looked for past the last one found, over each one's records in one
    /// step. Returns how many records it looked at.
    fn findChildren(self: *WorkflowHandler, store: *Store) usize {
        var hops: usize = 0;
        var past: [KEY_PREFIX + ae.MAX_RUN_ID + 1]u8 = @splat(0xff);
        while (hops < CHILD_SCAN_MAX / 2) {
            if (self.line_scan) |ns| past[0..KEY_PREFIX].* = NamespaceId.of(ns).bytes();
            var it = if (self.line_scan == null) store.range(children_mod.Parents.ID, "") else store.rangeAfter(children_mod.Parents.ID, "", &past);
            const rec = it.next() orelse {
                self.line_scan = null;
                break;
            };
            hops += 1;
            if (rec.key().len <= KEY_PREFIX) break;
            const ns = keyNamespace(rec.key()).int();
            self.line_scan = ns;
            const gop = self.lines.getOrPut(self.allocator, ns) catch break;
            if (!gop.found_existing) gop.value_ptr.* = .{};
            gop.value_ptr.children = true;
        }
        return hops;
    }

    /// Whether a child of `ns` waits for its start, found within what this
    /// pass may look at: its key is kept (`Line.child_at`) until it starts,
    /// so a namespace the rate holds reads no more of its records. One
    /// started or refused isn't again while that may yet apply.
    fn childReady(self: *WorkflowHandler, shard: *Shard, ns: NamespaceId, l: *start_line.Line) bool {
        if (l.child_ready) return true;
        const store = &shard.defaultPartition().store;
        const prefix = ns.bytes();
        const from_start = l.child_at.items.len == 0;
        var it = if (from_start) store.range(children_mod.Parents.ID, &prefix) else store.rangeAfter(children_mod.Parents.ID, &prefix, l.child_at.items);
        var any = false;
        while (l.looks > 0) {
            const rec = it.next() orelse {
                // All looked at: from the first again next pass.
                if (from_start and !any) l.children = false;
                l.child_at.clearRetainingCapacity();
                l.looks = 0;
                return false;
            };
            any = true;
            l.looks -= 1;
            const k = rec.key();
            l.child_at.clearRetainingCapacity();
            l.child_at.appendSlice(self.allocator, k) catch {
                l.looks = 0;
                return false;
            };
            const p = (children_mod.Parents.Value.decode(rec.value) catch continue).v;
            if (p.state != .pending) {
                if (self.child_starting.fetchRemove(k)) |kv| self.allocator.free(kv.key);
                continue;
            }
            if (self.child_starting.get(k)) |index| if (shard.raft_node.last_applied < index) continue;
            if (k.len <= KEY_PREFIX) continue;
            l.child_ready = true;
            return true;
        }
        return false;
    }

    /// This shard's leader starts the child a parent asked it for
    /// (`workflow.parents`, pending) from its own thread, with the run id
    /// and version the parent's call chose; one with no such workflow or
    /// version, or no room, is refused and its parent told, never passed
    /// over: a parent not told would wait for good.
    fn startNextChild(self: *WorkflowHandler, shard: *Shard, ns: NamespaceId, l: *start_line.Line) enum { started, passed, rate, full } {
        const k = l.child_at.items;
        const asked = (self.defsRead().get(children_mod.Parents, k) catch null) orelse {
            l.child_ready = false;
            return .passed;
        };
        const p = asked.v;
        if (p.state != .pending) {
            l.child_ready = false;
            return .passed;
        }
        const got = self.startChild(shard, ns, k[KEY_PREFIX..], p) catch |err| switch (err) {
            // Its record stays pending, and it stays next.
            error.StartRate => {
                l.wait_ms = self.takeRateWait();
                return .rate;
            },
            error.NotLeader, error.WritesStopped, error.Halted => return .full,
            else => {
                if (logRoom(shard) == 0) return .full;
                // Its parent's outbox is full, say: the others go on.
                l.child_ready = false;
                return .passed;
            },
        };
        l.child_ready = false;
        if (!got.started) self.noteFlying(shard, l, 1, 0, 0) else self.noteFlying(shard, l, 1, runs_machine.startReserve(ns, k[KEY_PREFIX..], p.workflow, p.version, ""), historyReserve(p.workflow.len));
        const gop = self.child_starting.getOrPut(self.allocator, k) catch return if (got.started) .started else .passed;
        if (!gop.found_existing) gop.key_ptr.* = self.allocator.dupe(u8, k) catch {
            self.child_starting.removeByPtr(gop.key_ptr);
            return if (got.started) .started else .passed;
        };
        gop.value_ptr.* = got.index;
        return if (got.started) .started else .passed;
    }

    /// A child's start, as its parent asked: the workflow and version this
    /// shard holds; or a refusal when it holds no such workflow, or not that
    /// version, or a run already holds the child's id, or the shard is at
    /// its memory share.
    /// With whether it was started, not refused.
    fn startChild(self: *WorkflowHandler, shard: *Shard, ns: NamespaceId, run_id: []const u8, p: children_mod.Parent.Value) !struct { index: u64, started: bool } {
        const def_key = self.nsKey(ns, p.workflow) orelse return error.OutOfMemory;
        defer self.allocator.free(def_key);
        const def = self.defOf(def_key);
        const held = if (def) |d| p.version.len == 0 or std.mem.eql(u8, d.version, p.version) else false;
        // A run already holding its id is another's: a start of ours, once
        // applied, would have marked the record started. Proposing it would
        // be refused, unobserved, for ever; the parent is told instead.
        const run_key = self.nsKey(ns, run_id) orelse return error.OutOfMemory;
        defer self.allocator.free(run_key);
        const taken = self.appliedRun(run_key) != null;
        // At its shard's memory share, or its namespace's quota here, the
        // start would be refused at apply: the parent is told now, and asks
        // again. The quota first, as at apply.
        const quota = if (taken or !held) null else hq.preCheck(self.defsRead(), ns, runs_machine.reserveOf(p.workflow, run_id));
        // Then the namespace's run limit and the shard's run budget, as at
        // apply.
        const share = if (taken or !held or quota != null) null else run_share.preCheck(self.defsRead(), ns, runs_machine.startReserve(ns, run_id, p.workflow, p.version, ""), .call);
        const answer: ?ae.Answer = if (taken) .conflict else if (!held) .no_action else if (quota != null or share != null) .over_quota else if (gate.atShare(&shard.defaultPartition().store) != null) .over_budget else null;
        if (answer) |a| {
            // A refusal is told to the parent: not past its outbox's room.
            if (shard.sendWait(shard.router.slotToShard(p.parent_slot), .main, ns) != null) return error.Overloaded;
            // The quota's figures, as an apply's refusal gives them.
            var wb: [160]u8 = undefined;
            const why: ?[]const u8 = if (quota) |o| hq.why(&wb, ns, shard.id, o) else if (share) |o| run_share.why(&wb, shard.id, o) else null;
            var buf: [ae.ChildRefuse.max_size]u8 = undefined;
            const payload = try ae.ChildRefuse.encodeInto(&buf, .{ .ns = ns.int(), .run = run_id, .answer = a, .why = why });
            return .{ .index = (try shard.raft_node.propose(.child_refuse, entry_mod.Flags.NONE, payload)).index, .started = false };
        }
        return .{ .index = (try self.proposeStart(shard, ns, run_id, p.workflow, if (p.version.len > 0) p.version else "latest", p.input, null, "child_started", null)).index, .started = true };
    }

    /// How often a leader looks for calls whose workflow run has ended, and
    /// how many it looks at a pass.
    pub const CALLS_SWEEP_EVERY_MS: i64 = 60_000;
    pub const CALLS_SWEEP_MAX: usize = 256;

    /// Drops the calls whose workflow run has ended or is gone: a clear the
    /// log didn't take, at a cancel or a resolve. A pass looks at
    /// `CALLS_SWEEP_MAX` calls past where the last stopped.
    fn sweepCalls(self: *WorkflowHandler, shard: *Shard, now_ms: i64) void {
        if (!shard.raft_node.leaderReady() or now_ms < self.calls_sweep_at_ms) return;
        self.calls_sweep_at_ms = now_ms +| CALLS_SWEEP_EVERY_MS;
        const store = &shard.defaultPartition().store;
        var it = if (self.calls_sweep_after.items.len > 0) store.rangeAfter(calls_mod.Calls.ID, "", self.calls_sweep_after.items) else store.range(calls_mod.Calls.ID, "");
        var looked: usize = 0;
        var at_end = true;
        while (it.next()) |rec| {
            if (looked == CALLS_SWEEP_MAX) {
                at_end = false;
                break;
            }
            looked += 1;
            const k = rec.key();
            self.calls_sweep_after.clearRetainingCapacity();
            self.calls_sweep_after.appendSlice(self.allocator, k) catch {};
            // (ns, slot, run): `calls_mod.callKey`.
            if (k.len < 6) continue;
            const ns: NamespaceId = .of(std.mem.readInt(u32, k[0..4], .big));
            const slot = std.mem.readInt(u16, k[4..6], .big);
            const call = (calls_mod.Calls.Value.decode(rec.value) catch continue).v;
            const run_key = self.nsKey(ns, call.caller_run) orelse continue;
            defer self.allocator.free(run_key);
            const ended = if (self.appliedRun(run_key)) |r| appliedStatus(r).isTerminal() else true;
            if (ended) proposeClear(shard, ns, slot, k[6..]) catch {};
        }
        if (at_end) self.calls_sweep_after.clearRetainingCapacity();
    }

    /// Park a workflow run waiting for a step's call: an action's run or a
    /// child's.
    fn parkForCall(self: *WorkflowHandler, run: *RunRecord, kind: ae.CallKind, action_run_id: []const u8, step_label: []const u8, action_name: []const u8, slot: u32, now_ms: i64) void {
        run.pending_call_kind = kind;
        run.status = .waiting;

        // Store tracking info for checkPendingActions
        if (run.pending_action_run_id_owned) |old| self.allocator.free(old);
        run.pending_action_run_id_owned = self.passAllocator().dupe(u8, action_run_id) catch null;

        if (run.pending_step_name_owned) |old| self.allocator.free(old);
        run.pending_step_name_owned = self.passAllocator().dupe(u8, step_label) catch null;

        // Store which slot the action run lives on
        run.pending_action_slot = slot;

        // A call settles only from its record in `step.calls`.
        if (run.wait_signal_type_owned) |old| self.allocator.free(old);
        run.wait_signal_type_owned = null;

        self.addHistoryEvent(run, if (kind == .action) "awaiting_action" else "awaiting_child", action_name, now_ms);
    }

    /// Decision returned by applyPollPolicy for a step outcome.
    const PollDecision = union(enum) {
        /// A poll was armed; the run is parked. Caller should return immediately.
        parked,
        /// Caller should follow the transition for this (effective) outcome.
        proceed: []const u8,
    };

    /// Apply `poll:` semantics to a step outcome. When an action returns the
    /// `pending` business outcome and the step has a `poll:` block, the run is
    /// parked for a backoff delay and re-invoked later (up to `max_attempts`).
    /// On exhaustion the effective outcome becomes `timeout` so the caller follows
    /// the documented `timeout:` transition. Non-pending outcomes pass through.
    fn applyPollPolicy(self: *WorkflowHandler, run: *RunRecord, run_step: definition.RunStep, outcome: []const u8, step_label: []const u8, now_ms: i64) PollDecision {
        if (!std.mem.eql(u8, outcome, definition.StepOutcome.pending)) return .{ .proceed = outcome };
        const poll_cfg = run_step.poll orelse return .{ .proceed = outcome };

        if (run.poll_attempt < poll_cfg.max_attempts) {
            const delay: i64 = if (run.poll_attempt == 0)
                poll_cfg.initial_delay_ms
            else
                @intCast(poll_cfg.calculateDelay(run.poll_attempt - 1));
            run.poll_attempt += 1;
            run.poll_next_at_ms = now_ms +| delay;
            run.status = .waiting;
            self.addHistoryEvent(run, "poll_scheduled", step_label, now_ms);
            return .parked;
        }

        // Max attempts exceeded — fall through to the `timeout` transition.
        run.poll_attempt = 0;
        run.poll_next_at_ms = 0;
        self.addHistoryEvent(run, "poll_exhausted", step_label, now_ms);
        return .{ .proceed = definition.StepOutcome.timeout };
    }

    /// Runs whose call settled or whose timer is due, each decided and its
    /// step logged. Called periodically by the shard's task scheduler;
    /// leader only.
    pub fn checkPendingActions(self: *WorkflowHandler, shard: *Shard) void {
        self.checkPendingActionsAt(shard, self.nowMs());
    }

    /// `checkPendingActions` at `now_ms`: a seam so tests needn't sleep.
    fn checkPendingActionsAt(self: *WorkflowHandler, shard: *Shard, now_ms: i64) void {
        self.sweepCalls(shard, now_ms);
        // Between ticks' producers too, so a child started in one step pass
        // takes its first step in the next.
        self.serveStarts(shard, false);
        if (shard.raft_node.role != .leader) return;
        self.releaseHeld(shard, now_ms);

        // What's due and can't be taken this pass stays for the next.
        var due_keys: [64][]const u8 = undefined;
        var due_count: usize = 0;
        while (self.timers.peek()) |top| {
            if (top.at_ms > now_ms or due_count == due_keys.len) break;
            const t = self.timers.popIndex(0);
            due_keys[due_count] = t.ns_key;
            due_count += 1;
        }
        defer for (due_keys[0..due_count]) |k| self.allocator.free(k);

        // Parked runs whose call may need a step, decided from what applied
        // alone: a run is taken only when its step logs something. One not
        // due yet gets a timer; one that can't move leaves the set until
        // its call changes.
        var look_keys: [STEPS_PER_PASS][]const u8 = undefined;
        const look_count = self.dirtyToLook(shard, &look_keys);
        defer for (look_keys[0..look_count]) |k| self.allocator.free(k);
        for (look_keys[0..look_count]) |ns_key| {
            unindexKey(self, &self.call_dirty, ns_key);
            switch (self.callWork(shard, ns_key, now_ms)) {
                .none => {},
                .later => |at| self.armCallTimer(ns_key, at),
                .step => {
                    if (self.waitsForMemory(ns_key)) continue;
                    if (stepsHeld(shard, keyNamespace(ns_key))) {
                        self.holdQuota(ns_key);
                        continue;
                    }
                    // Its step would be refused for its history share: held
                    // until that eases, logging nothing meanwhile.
                    if (shard.historyWait(keyNamespace(ns_key)) != null) {
                        self.holdTimer(.{ .ns = keyNamespace(ns_key) }, ns_key);
                        continue;
                    }
                    const run = (self.tryTakeRun(shard, ns_key) catch {
                        _ = self.waitForMemory(ns_key);
                        continue;
                    }) orelse continue;
                    const rid = run.pending_action_run_id_owned orelse {
                        self.dropRun(ns_key);
                        continue;
                    };
                    // Out of memory, `commitRun` logs nothing of it.
                    if (self.callSettled(shard, run, rid, now_ms)) self.resumeFromAction(shard, ns_key, now_ms) catch {};
                    switch (self.commitRun(shard, ns_key)) {
                        .held => |h| if (h.kind == .quota) {
                            self.holdQuota(ns_key);
                            continue;
                        },
                        // Out of `call_dirty` until it is due.
                        .paced => continue,
                        else => {},
                    }
                    // Not logged (the log was full): looked at again.
                    if (self.steppingAt(shard, ns_key) == null) self.indexKey(&self.call_dirty, ns_key);
                },
            }
        }

        // A run can have two entries due at once, and what ran before this
        // may have moved it on: each is asked again as it fires.
        for (due_keys[0..due_count]) |ns_key| {
            const rec = self.appliedRun(ns_key) orelse continue;
            // A call's retry or its wait running out comes due.
            if (rec.wait == .call) {
                if (self.call_timer.get(ns_key)) |at| if (at <= now_ms) self.dropCallTimer(ns_key);
                if (self.parked.contains(ns_key)) self.indexKey(&self.call_dirty, ns_key);
                continue;
            }
            if (rec.wait_due_ms == 0 or rec.wait_due_ms > now_ms) continue;
            if (rec.wait != .timer and rec.wait != .signal) continue;
            if (self.steppingAt(shard, ns_key) != null) continue;
            if (self.endingInFlight(shard, ns_key)) {
                // Its timer stands if the cancel doesn't.
                self.armTimer(ns_key, now_ms +| ENDING_RECHECK_MS);
                continue;
            }
            // Its place in the queue arms its timer again.
            if (self.waitsForMemory(ns_key)) continue;
            // Held at its namespace's quota, or by its history share: kept
            // without a copy. A child's end held for its parent is known
            // only once decided.
            if (stepsHeld(shard, keyNamespace(ns_key))) {
                self.holdQuota(ns_key);
                continue;
            }
            if (shard.historyWait(keyNamespace(ns_key)) != null) {
                self.holdTimer(.{ .ns = keyNamespace(ns_key) }, ns_key);
                continue;
            }
            const r = (self.tryTakeRun(shard, ns_key) catch {
                _ = self.waitForMemory(ns_key);
                continue;
            }) orelse continue;
            const due = timerDue(r, now_ms);
            r.timer_fired = due != .none;
            switch (due) {
                .none => {},
                // Re-invoke the current step's action.
                .poll => {
                    r.poll_next_at_ms = 0;
                    r.status = .running;
                    if (r.wait_signal_type_owned) |sig| self.allocator.free(sig);
                    r.wait_signal_type_owned = null;
                    self.advanceWorkflow(shard, ns_key);
                },
                .wait => self.handleWaitTimeout(shard, ns_key, now_ms),
            }
            // A step held or not logged is decided again from its applied
            // wait: its timer was popped, and nothing else would wake it.
            // The popped entry is replaced, so a run keeps one.
            switch (self.commitRun(shard, ns_key)) {
                .held => |hold| self.holdTimer(hold, ns_key),
                .retry => self.armTimer(ns_key, now_ms +| UNLOGGED_RECHECK_MS),
                .logged, .unchanged, .failed, .paced => {},
            }
        }
    }

    /// Up to `out.len` dirty runs that may be looked at now (none with a
    /// step or cancel in flight), owned, picking up where the last pass
    /// stopped: runs held there (a step in flight, a full log) can't keep
    /// the rest waiting.
    fn dirtyToLook(self: *WorkflowHandler, shard: *Shard, out: [][]const u8) usize {
        var n: usize = 0;
        var visited: usize = 0;
        var it = self.call_dirty.iterator();
        // A cursor past the end (the map grew or shrank) starts over.
        const start: u32 = if (self.call_dirty_cursor <= self.call_dirty.capacity()) self.call_dirty_cursor else 0;
        it.index = start;
        var wrapped = start == 0;
        defer self.call_dirty_cursor = it.index;
        while (n < out.len and visited < VISITS_PER_PASS) {
            if (wrapped and start != 0 and it.index >= start) break;
            const entry = it.next() orelse {
                // At the end: once more from the top, up to where it began.
                if (wrapped) break;
                wrapped = true;
                it = self.call_dirty.iterator();
                continue;
            };
            visited += 1;
            const k = entry.key_ptr.*;
            if (self.steppingAt(shard, k) != null or self.endingInFlight(shard, k)) continue;
            out[n] = self.allocator.dupe(u8, k) catch break;
            n += 1;
        }
        return n;
    }

    const CallWork = union(enum) {
        /// Nothing to do until its call's record changes.
        none,
        /// Nothing to do before this stamp (ms): a retry, or its wait over.
        later: i64,
        /// A step to log: the call settled, or a note or a retry is due.
        step,
    };

    /// What parked run `run_key`'s call needs, read from what applied and
    /// its logged counters, with nothing allocated: what `callSettled`
    /// would do with a copy, without taking one.
    fn callWork(self: *WorkflowHandler, shard: *Shard, run_key: []const u8, now_ms: i64) CallWork {
        const rec = self.appliedRun(run_key) orelse return .none;
        if (rec.wait != .call or appliedStatus(rec).isTerminal()) return .none;
        // Asked before any arm, so a retry that applied is forgotten however
        // its call has moved since.
        const retrying = self.callRetrying(shard, run_key);
        const ns = keyNamespace(run_key);
        // Gone: the step takes it as lost.
        const c = calls_mod.callOf(self.defsRead(), ns, calls_mod.callerSlot(ns, rec.workflow), rec.wait_on) orelse return .step;
        switch (c.state) {
            .sent, .started => return .none,
            .done, .refused => return .step,
            .no_action => {
                const wait_ms = shard.actions_handler.missing_action_wait_ms;
                if (!c.can_wait or wait_ms == 0) return .step;
                // A retry logged and not applied: its apply moves the call.
                if (retrying) return .none;
                // Counters that won't decode end the run when taken.
                const p = progress_mod.Progress.decode(rec.progress) catch return .step;
                if (!p.call_unregistered_noted) return .step;
                // A retry asked for and not applied yet: its apply moves the call.
                if (p.call_retry_index > shard.raft_node.last_applied) return .none;
                const now_ns: u64 = @intCast(@max(now_ms, 0) *| std.time.ns_per_ms);
                const waited_out_ns = waitedOutNs(c, wait_ms);
                if (now_ns >= waited_out_ns) return .step;
                const next_ns = c.last_ns +| heldRetryMs(c.state, c.attempts) * std.time.ns_per_ms;
                if (now_ns >= next_ns and now_ms >= p.call_retry_at_ms) return .step;
                const due_ms = @max(ceilMs(next_ns), p.call_retry_at_ms);
                return .{ .later = @min(due_ms, ceilMs(waited_out_ns)) };
            },
            .over_budget => {
                if (!c.can_wait and c.kind == .action) return .step;
                if (retrying) return .none;
                const p = progress_mod.Progress.decode(rec.progress) catch return .step;
                const wait = roomWait(c, p.room_waited_ms, p.call_retry_at_ms, keyName(run_key));
                if (!wait.spent and !p.call_over_budget_noted) return .step;
                if (p.call_retry_index > shard.raft_node.last_applied) return .none;
                return if (now_ms >= wait.due_ms) .step else .{ .later = wait.due_ms };
            },
            .over_quota => {
                // Waits, `can_wait` or not (`callSettled`).
                if (retrying) return .none;
                const p = progress_mod.Progress.decode(rec.progress) catch return .step;
                const wait = roomWait(c, p.room_waited_ms, p.call_retry_at_ms, keyName(run_key));
                if (!wait.spent and !p.call_over_quota_noted) return .step;
                if (p.call_retry_index > shard.raft_node.last_applied) return .none;
                return if (now_ms >= wait.due_ms) .step else .{ .later = wait.due_ms };
            },
        }
    }

    /// When a call whose action isn't registered has waited `wait_ms` for
    /// one, its run failing then.
    fn waitedOutNs(c: calls_mod.Call.Value, wait_ms: u64) u64 {
        return c.first_ns +| wait_ms *| std.time.ns_per_ms;
    }

    /// The first whole ms at or after `ns`.
    fn ceilMs(ns: u64) i64 {
        return @intCast(std.math.divCeil(u64, ns, std.time.ns_per_ms) catch unreachable);
    }

    /// Drops a decision's copy without logging anything: nothing changed.
    fn dropRun(self: *WorkflowHandler, run_key: []const u8) void {
        var kv = self.runs.fetchRemove(run_key) orelse return;
        self.freeRunRecord(&kv.value);
        self.allocator.free(kv.key);
    }

    const ENDING_RECHECK_MS: i64 = 100;
    /// How soon a timer's step the log didn't take for now (full, or this
    /// node not leading or halted) is tried again: those last longer than
    /// a hold, and a retry each tick would only fail again.
    const UNLOGGED_RECHECK_MS: i64 = 1_000;

    /// Which of a run's timers has come due, if any.
    fn timerDue(run: *const RunRecord, now_ms: i64) enum { none, poll, wait } {
        if (run.status != .waiting) return .none;
        if (run.poll_next_at_ms > 0 and now_ms >= run.poll_next_at_ms) return .poll;
        if (run.wait_timeout_at_ms > 0 and now_ms >= run.wait_timeout_at_ms and run.pending_action_run_id_owned == null) return .wait;
        return .none;
    }

    /// A wait is over: its deadline and target aren't the next wait's.
    fn clearWaitTimeout(self: *WorkflowHandler, run: *RunRecord) void {
        run.wait_timeout_at_ms = 0;
        if (run.wait_timeout_target_owned) |t| self.allocator.free(t);
        run.wait_timeout_target_owned = null;
    }

    /// What a settled call reports to its caller's next lap: only a child
    /// workflow's end that its leader marked as reporting. Either check alone
    /// holds today; both stay, so a new call kind or a new way to settle one
    /// never infers a report from the values.
    fn reportOf(kind: ae.CallKind, c: calls_mod.Call.Value) ?pacing.Report {
        if (kind != .workflow or c.state != .done or !c.back_reported) return null;
        return .{ .tokens_milli = c.back_tokens_milli, .paced_ms = c.back_paced_ms, .unpaced_ms = c.back_unpaced_ms, .in_stretch = c.back_in_stretch };
    }

    /// Resume a workflow run once its step's call has settled. Out of memory, the
    /// decision is half made: `commitRun` drops it, and it is decided again.
    fn resumeFromAction(self: *WorkflowHandler, shard: *Shard, run_ns_key: []const u8, now_ms: i64) error{OutOfMemory}!void {
        const run = self.runs.getPtr(run_ns_key) orelse return;
        const action_rid = run.pending_action_run_id_owned orelse return;
        const step_label = run.pending_step_name_owned orelse "unknown";

        // Its call, as applied, recorded with the step that waits on it:
        // none is one cleared already, and the step fails. The outcome may
        // point into the call's record, a copy of applied state this shard
        // keeps until the clear below applies.
        const call = callOf(shard, run, action_rid);
        if (call == null) log.warn("workflow run {f}: the call of action run {f} its step waits for is gone; the step fails", .{ shown(run_ns_key), client_names.escaped(action_rid) });
        const Settled = enum { completed, failed, timed_out, no_action, refused, lost };
        const settled: Settled = if (call) |c| switch (c.state) {
            .done => switch (std.enums.fromInt(ae.DoneStatus, c.status) orelse .failed) {
                .completed => .completed,
                .failed => .failed,
                .timed_out => .timed_out,
                .cancelled => .failed,
            },
            .no_action => .no_action,
            // For room, settled once its step can't wait or has waited all
            // it may: refused, saying why.
            .refused, .over_budget, .over_quota => .refused,
            // Not settled: `callSettled` resumes only a settled one.
            .sent, .started => return,
        } else .lost;

        // A child that failed, was cancelled or timed out takes the step's
        // failure transition, as a failed action does; an action whose lease
        // ran out is an execution failure. Only a completed run has an output
        // (its definition's mapping is for completion), so a failed one
        // gives "{}".
        const child = run.pending_call_kind == .workflow;
        // A child run's end tells this run's next lap how its pace ended.
        if (call) |c| {
            if (reportOf(run.pending_call_kind, c)) |r| {
                run.child_report = r;
                if (run.child_report_from_owned) |old| self.allocator.free(old);
                run.child_report_from_owned = self.passAllocator().dupe(u8, action_rid) catch null;
            }
        }
        const outcome: []const u8 = switch (settled) {
            .completed => blk: {
                // The outcome the worker named, "success" when it named none.
                const c = call.?;
                const action_outcome = if (c.outcome.len == 0) definition.StepOutcome.success else c.outcome;
                const kept = calls_mod.outputOf(c);
                if (run.step_outputs) |*so| try so.put(self.passAllocator(), step_label, kept.output, kept.outcome);
                // Its step names the result: apply copies it from the record.
                run.result_step_owned = try self.passAllocator().dupe(u8, step_label);
                break :blk action_outcome;
            },
            .failed => blk: {
                if (run.step_outputs) |*so| try so.put(self.passAllocator(), step_label, "{}", definition.StepOutcome.failure);
                break :blk definition.StepOutcome.failure;
            },
            .timed_out => if (child) blk: {
                if (run.step_outputs) |*so| try so.put(self.passAllocator(), step_label, "{}", definition.StepOutcome.failure);
                break :blk definition.StepOutcome.failure;
            } else definition.StepOutcome.execution_failure,
            .no_action => definition.StepOutcome.target_not_found,
            .refused, .lost => definition.StepOutcome.execution_failure,
        };

        // Why it was refused, and how long the step waited for room if so.
        var rb: [ae.MAX_OUTCOME + 64]u8 = undefined;
        const for_room = refusedForRoom(call);
        const refused_why = if (for_room and run.room_waited_ms > 0)
            std.fmt.bufPrint(&rb, "{s}; waited {d} s for room", .{ refusedWhy(call), run.room_waited_ms / 1000 }) catch refusedWhy(call)
        else
            refusedWhy(call);
        // One that may not wait for memory (`callSettled`) gave up nothing.
        if (for_room) run.call_gave_up = if (call.?.state == .over_quota) .runs else if (call.?.can_wait or child) .memory else null;
        // Its run started: the next call's wait for room is its own.
        if (call) |c| if (c.state == .done) {
            run.room_waited_ms = 0;
        };

        // Record completion before clearing state (step_label points into pending_step_name_owned)
        run.status = .running;
        if (child) switch (settled) {
            .no_action => {
                const c = call.?;
                var nb: [ae.TargetName.max_size + ae.MAX_VERSION + 2]u8 = undefined;
                const named = if (c.version.len > 0) std.fmt.bufPrint(&nb, "{s}:{s}", .{ c.target, c.version }) catch c.target else c.target;
                self.addHistoryEvent(run, "child_not_found", named, now_ms);
            },
            .lost => self.addHistoryEvent(run, "child_lost", outcome, now_ms),
            .refused => self.addHistoryEvent(run, "child_refused", refused_why, now_ms),
            else => self.addHistoryEvent(run, "child_completed", outcome, now_ms),
        } else switch (settled) {
            .no_action => {
                // Said as the action's shard would: which namespace, and how
                // long it waited, when it did.
                const c = call.?;
                const ns = keyNamespace(run_ns_key);
                const nh = shard.namespace_handler;
                const name = nh.table.nameOf(ns) orelse nh.createdName(ns) orelse "";
                const waited = c.can_wait and shard.actions_handler.missing_action_wait_ms > 0;
                var db: [ae.MAX_ACTION_NAME + 192]u8 = undefined;
                var wb: [48]u8 = undefined;
                const why = if (waited) std.fmt.bufPrint(&wb, "; waited {d} ms", .{shard.actions_handler.missing_action_wait_ms}) catch "" else "";
                const detail = std.fmt.bufPrint(&db, "action {s} is not registered in namespace {s}{s}", .{ c.target, name, why }) catch c.target;
                self.addHistoryEvent(run, "action_not_found", detail, now_ms);
            },
            .lost => self.addHistoryEvent(run, "action_lost", outcome, now_ms),
            .refused => self.addHistoryEvent(run, "action_refused", refused_why, now_ms),
            else => self.addHistoryEvent(run, "action_completed", outcome, now_ms),
        }
        self.addHistoryEvent(run, "step_completed", step_label, now_ms);
        run.steps_executed += 1;
        // The call's record goes with the step that takes its end.
        run.took_call_end = true;
        run.call_unregistered_noted = false;
        run.call_over_budget_noted = false;
        run.call_over_quota_noted = false;
        run.call_retry_at_ms = 0;
        run.call_retry_index = 0;

        // Clear pending action state
        if (run.pending_action_run_id_owned) |a| self.allocator.free(a);
        run.pending_action_run_id_owned = null;
        if (run.pending_step_name_owned) |s| self.allocator.free(s);
        run.pending_step_name_owned = null;
        run.pending_action_slot = null;
        if (run.wait_signal_type_owned) |s| self.allocator.free(s);
        run.wait_signal_type_owned = null;

        // Look up definition and resolve transition for the completed step
        const ns = keyNamespace(run_ns_key);
        const def_ns_key = self.nsKey(ns, run.workflow_name_owned) orelse return error.OutOfMemory;
        defer self.allocator.free(def_ns_key);
        const def_record = self.defOf(def_ns_key) orelse return;

        var def = self.parseStored(def_record.yaml, def_ns_key) catch |err| return if (err == error.OutOfMemory) error.OutOfMemory else {};
        defer def.deinit(self.allocator);

        const step: definition.Step = if (run.current_step_name_owned) |sn|
            def.getStep(sn) orelse return
        else
            def.start;

        switch (step) {
            .run => |run_step| {
                // Polling: a `pending` async outcome on a `poll:` step re-arms a
                // backoff poll instead of transitioning. On exhaustion → `timeout`.
                const poll_label = run.current_step_name_owned orelse "start";
                const eff_outcome = switch (self.applyPollPolicy(run, run_step, outcome, poll_label, now_ms)) {
                    .parked => return,
                    .proceed => |o| o,
                };

                // Health for a plan executor's async completion, under any
                // selection, as for a synchronous one. One refused for room
                // says nothing of its executor.
                if (run_step.isPlan() and !for_room) {
                    if (def.getPlan(run_step.targetName())) |plan| {
                        if (run.plan_executor_natural_idx < plan.executors.len) {
                            const attempted_executor = plan.executors[run.plan_executor_natural_idx];
                            const is_success = std.mem.eql(u8, outcome, definition.StepOutcome.success);
                            self.stageResult(run, ns, run_step.targetName(), attempted_executor, is_success);
                        }
                    }
                }

                // Per-step retry for non-plan steps (mirrors advanceWorkflow sync retry logic).
                // Re-invokes the same step by calling advanceWorkflow, which sees the unchanged
                // current_step_name_owned and invokes the action again.
                if (!run_step.isPlan() and
                    (std.mem.eql(u8, outcome, definition.StepOutcome.failure) or
                        std.mem.eql(u8, outcome, definition.StepOutcome.execution_failure)))
                {
                    if (run_step.retry) |retry_cfg| {
                        if (run.retry_count < retry_cfg.max_attempts) {
                            run.retry_count += 1;
                            const retry_label = run.current_step_name_owned orelse "start";
                            self.addHistoryEvent(run, "step_retry", retry_label, now_ms);
                            const key_copy = try self.passAllocator().dupe(u8, run_ns_key);
                            defer self.allocator.free(key_copy);
                            self.advanceWorkflow(shard, key_copy);
                            return;
                        }
                    }
                }

                // Plan executor fallback: if an async action failed and this is a plan step,
                // try the next executor before following the failure transition.
                if (run_step.isPlan() and (std.mem.eql(u8, outcome, definition.StepOutcome.failure) or
                    std.mem.eql(u8, outcome, definition.StepOutcome.execution_failure) or
                    std.mem.eql(u8, outcome, definition.StepOutcome.target_not_found)))
                {
                    if (def.getPlan(run_step.targetName())) |plan| {
                        // Use natural index: plan_executor_idx is the position in the
                        // pass's order, not the index into plan.executors[].
                        std.debug.assert(plan.executors.len <= plan_types.MAX_PLAN_EXECUTORS);
                        const exec_count: u8 = @intCast(plan.executors.len);

                        // Check per-executor retry first
                        if (run.plan_executor_idx < exec_count and
                            run.plan_executor_natural_idx < plan.executors.len)
                        {
                            const executor = plan.executors[run.plan_executor_natural_idx];
                            // Retrying can't help an action that isn't registered.
                            const missing = std.mem.eql(u8, outcome, definition.StepOutcome.target_not_found);
                            if (if (missing) null else executor.retry) |retry| {
                                if (run.plan_executor_retry_count < retry.max_attempts) {
                                    run.plan_executor_retry_count += 1;
                                    self.addHistoryEvent(run, "plan_executor_retry", executor.name, now_ms);
                                    const key_copy = try self.passAllocator().dupe(u8, run_ns_key);
                                    defer self.allocator.free(key_copy);
                                    self.advanceWorkflow(shard, key_copy);
                                    return;
                                }
                            }

                            // Executor exhausted — advance to next
                            self.addHistoryEvent(run, "plan_executor_exhausted", executor.name, now_ms);
                            run.plan_executor_idx += 1;
                            run.plan_executor_retry_count = 0;

                            if (run.plan_executor_idx < exec_count) {
                                // More executors available — re-enter advance loop
                                const key_copy = try self.passAllocator().dupe(u8, run_ns_key);
                                defer self.allocator.free(key_copy);
                                self.advanceWorkflow(shard, key_copy);
                                return;
                            }
                        }
                        // All executors exhausted — reset and fall through to failure transition
                        resetPlanPass(run);
                    }
                }

                // Ending here is a lap too, paced where it is logged
                // (`commitRun`).
                const transition = run_step.resolveTransition(eff_outcome) orelse {
                    self.completeRun(shard, run_ns_key, run, .failed, "no transition for outcome", now_ms);
                    return;
                };
                if (resolveTerminalStatus(transition.target, def.terminals)) |status| {
                    self.completeRun(shard, run_ns_key, run, status, transition.target, now_ms);
                    return;
                }
                self.setCurrentStep(run, transition.target);
                // Continue advancing — pass a durable copy of ns_key
                const key_copy = try self.passAllocator().dupe(u8, run_ns_key);
                defer self.allocator.free(key_copy);
                self.advanceWorkflow(shard, key_copy);
            },
            else => {},
        }
    }

    /// Handle a wait_for_signal timeout — follow the timeout transition.
    fn handleWaitTimeout(self: *WorkflowHandler, shard: *Shard, run_ns_key: []const u8, now_ms: i64) void {
        const run = self.runs.getPtr(run_ns_key) orelse return;

        if (run.wait_timeout_target_owned) |target| {
            // Clear wait state
            if (run.wait_signal_type_owned) |s| self.allocator.free(s);
            run.wait_signal_type_owned = null;
            run.wait_timeout_at_ms = 0;

            self.addHistoryEvent(run, "signal_timeout", target, now_ms);

            // Parse definition to resolve custom terminals
            const def_ns_key = self.nsKey(keyNamespace(run_ns_key), run.workflow_name_owned) orelse return;
            defer self.allocator.free(def_ns_key);
            const def_record = self.defOf(def_ns_key) orelse return;

            var def = self.parseStored(def_record.yaml, def_ns_key) catch return;
            defer def.deinit(self.allocator);

            // Check if timeout target is a terminal (builtin or custom)
            if (resolveTerminalStatus(target, def.terminals)) |status| {
                // Free before completing since completeRun doesn't touch these fields
                run.status = .running; // transition to running briefly
                self.allocator.free(target);
                run.wait_timeout_target_owned = null;
                self.completeRun(shard, run_ns_key, run, status, "signal timeout", now_ms);
                return;
            }

            // Transition to the timeout target step
            run.status = .running;
            self.setCurrentStep(run, target);
            self.allocator.free(target);
            run.wait_timeout_target_owned = null;

            // Continue advancing
            const key_copy = self.passAllocator().dupe(u8, run_ns_key) catch return;
            defer self.allocator.free(key_copy);
            self.advanceWorkflow(shard, key_copy);
        } else {
            // No timeout target configured — just time out the run
            if (run.wait_signal_type_owned) |s| self.allocator.free(s);
            run.wait_signal_type_owned = null;
            run.wait_timeout_at_ms = 0;
            self.completeRun(shard, run_ns_key, run, .timed_out, "signal timeout", now_ms);
        }
    }

    /// Map a terminal name (builtin or custom) to handler RunStatus.
    /// Checks builtin terminals first, then custom terminals from the definition.
    fn resolveTerminalStatus(name: []const u8, custom_terminals: []const definition.Terminal) ?RunStatus {
        // Check builtins first
        if (definition.BuiltinTerminal.statusFor(name)) |status| {
            return switch (status) {
                .completed => .completed,
                .failed => .failed,
                .cancelled => .cancelled,
                .timed_out => .timed_out,
                else => null,
            };
        }
        // Check custom terminals
        for (custom_terminals) |t| {
            if (std.mem.eql(u8, t.name, name)) {
                return switch (t.status) {
                    .completed => .completed,
                    .failed => .failed,
                    .cancelled => .cancelled,
                    .timed_out => .timed_out,
                    else => .failed,
                };
            }
        }
        return null;
    }

    /// The decision on `run`'s copy ends the run `status`, its last event
    /// saying `detail`: logged with its step (`commitRun`), so the run ends
    /// when that applies, on every replica alike.
    pub fn completeRun(self: *WorkflowHandler, shard: *Shard, run_ns_key: []const u8, run: *RunRecord, status: RunStatus, detail: []const u8, now_ms: i64) void {
        _ = shard;
        _ = run_ns_key;
        _ = now_ms;
        if (run.ending != null) return;
        run.ending = status;
        run.ending_detail_owned = self.passAllocator().dupe(u8, detail[0..@min(detail.len, MAX_CANCEL_REASON)]) catch null;
    }

    /// Takes run `run_key` for one decision: a copy built from what is
    /// applied, in `runs` until `commitRun` logs what it decided and drops
    /// it. Null for a run that isn't there or has ended, or one whose step
    /// this leader logged and is yet to apply.
    fn takeRun(self: *WorkflowHandler, shard: *Shard, run_key: []const u8) ?*RunRecord {
        return self.tryTakeRun(shard, run_key) catch null;
    }

    /// `takeRun`, saying when the copy ran out of memory, for a caller
    /// whose wake is gone once it fails: a popped timer, a call's look.
    /// Other callers' runs stay indexed and are taken again.
    fn tryTakeRun(self: *WorkflowHandler, shard: *Shard, run_key: []const u8) error{OutOfMemory}!?*RunRecord {
        std.debug.assert(!self.runs.contains(run_key));
        const rec = runs_machine.runOf(self.defsRead(), run_key) orelse return null;
        if (appliedStatus(rec).isTerminal()) return null;
        if (self.steppingAt(shard, run_key)) |rev| if (rev == rec.rev) return null;
        self.taken += 1;
        self.copyRun(run_key, rec) catch return error.OutOfMemory;
        return self.runs.getPtr(run_key);
    }

    /// The rev this leader logged a step of `run_key` at, in this term.
    pub fn steppingAt(self: *WorkflowHandler, shard: *const Shard, run_key: []const u8) ?u64 {
        self.syncLeaderTerm(shard);
        return self.stepping.get(run_key);
    }

    /// Logs the step the decision on `run_key`'s copy took, at the rev it
    /// was taken at, and drops the copy. A step the log can't take now is
    /// decided again on a later tick: nothing changed.
    /// What came of a run's step: logged; unchanged (nothing to log); held
    /// (its history lane, its parent's outbox); not logged for now
    /// (`retry`); or not logged, and won't be (`failed`, said once).
    /// `paced`: put off for its pace or for memory, nothing logged, and
    /// indexed nowhere until then (`notePaced`, `waitForMemory`).
    pub const Committed = union(enum) { logged, unchanged, held: Hold, retry, failed, paced: i64 };

    fn commitRun(self: *WorkflowHandler, shard: *Shard, run_key: []const u8) Committed {
        var kv = self.runs.fetchRemove(run_key) orelse return .unchanged;
        defer {
            self.freeRunRecord(&kv.value);
            self.allocator.free(kv.key);
        }
        const run = &kv.value;
        // The one place a workflow step is logged (`proposeStep` has no other
        // caller): a lap not yet decided is decided here, so no step, an end
        // on a resume or a call's note included, carries a bucket its pace
        // didn't decide. One it puts off logs nothing.
        // A decision that ran out of memory is dropped whole, before it
        // spends a lap, and asked after too: the lap may read the definition.
        if (!run.lap_decided and !self.ranOut(run)) _ = self.takeLap(shard, run_key, run, self.lapRateOf(run_key, run), self.nowMs());
        if (self.ranOut(run)) return .{ .paced = self.waitForMemory(run_key) };
        if (run.paced_until) |at| {
            self.notePaced(run_key, at);
            return .{ .paced = at };
        }
        const index = self.proposeStep(shard, run) catch |err| {
            // An error that can pass belongs in `.retry`: one left to the
            // last arm is said once and its timer's run waits until the
            // next term. Classify each new error `proposeStep` can return.
            switch (err) {
                error.OutOfMemory => return .{ .paced = self.waitForMemory(run_key) },
                error.Unchanged => return .unchanged,
                error.HeldForHistory => return .{ .held = .{ .ns = keyNamespace(run_key) } },
                error.HeldForQuota => return .{ .held = .{ .ns = keyNamespace(run_key), .kind = .quota } },
                error.HeldForParent => {
                    const ns = keyNamespace(run_key);
                    const read: contract_view.ReadView = .{ .store = &shard.defaultPartition().store };
                    const p = children_mod.parentOf(read, ns, run.run_id_owned) orelse return .{ .held = .{ .ns = ns } };
                    return .{ .held = .{ .ns = ns, .kind = .parent, .parent_shard = shard.router.slotToShard(p.parent_slot) } };
                },
                // For now: tried again, quietly, as each try would say it.
                error.Overloaded, error.NotLeader, error.WritesStopped, error.Halted => {
                    // Counted on the halted shard's line of refused writes.
                    _ = shard.quietHalted(err);
                    return .retry;
                },
                else => {
                    log.warn("shard {d}: workflow run {f}: step not logged: {s}", .{ shard.id, shown(run_key), @errorName(err) });
                    return .failed;
                },
            }
        };
        _ = index;
        if (shard.metrics_registry) |m| {
            for (0..run.steps_executed) |_| m.workflow.recordStepExecuted();
            if (run.timer_fired) m.workflow.recordTimerFired();
        }
        // Its lap is logged: the next is the pace's only if put off again.
        if (self.paced_runs.fetchRemove(run_key)) |e| self.allocator.free(e.key);
        self.applyPlanEffects(shard, run);
        if (run.call_gave_up) |by| if (shard.metrics_registry) |m| m.workflow.recordCallGaveUp(by);
        const owned = self.allocator.dupe(u8, run_key) catch return .logged;
        const gop = self.stepping.getOrPut(self.allocator, owned) catch {
            self.allocator.free(owned);
            return .logged;
        };
        if (gop.found_existing) self.allocator.free(owned);
        gop.value_ptr.* = run.rev;
        return .logged;
    }

    /// The `workflow_step` value for `run`'s copy, proposed.
    fn proposeStep(self: *WorkflowHandler, shard: *Shard, run: *RunRecord) !u64 {
        const ns = keyNamespace(run.ns_key);
        // A child's end goes to its parent's slot: held, and decided again,
        // while that outbox has no room. Each child is held for its own
        // parent, so one full parent holds no other run's end.
        if (run.ending != null and parentWait(shard, ns, run.run_id_owned)) return error.HeldForParent;
        // At its namespace's run-history quota: held, ending or not; only a
        // cancel, which is no step, goes past it. Its run's reserve counts
        // the one step a race lets through.
        if (stepsHeld(shard, ns)) return error.HeldForQuota;
        // Its events go on this shard's history lane: held, and decided
        // again, while that is past its cap and the namespace its share.
        if (shard.historyWait(ns) != null) return error.HeldForHistory;
        var arena = std.heap.ArenaAllocator.init(self.passAllocator());
        defer arena.deinit();
        const a = arena.allocator();
        const now_ms: i64 = @import("stdx").time.milliTimestamp();
        const limit = completionLimit(run.ns_key);
        const Step = runs_machine.Step;

        var events: wire_schema.Writer = .{ .buf = try a.alloc(u8, limit) };
        var event_count: u32 = 0;
        const new_events = run.history.items[@min(run.hist_logged, run.history.items.len)..];
        const final: ?runs_machine.Event.Value = if (run.ending) |status| .{ .event = terminalEventType(status), .detail = run.ending_detail_owned orelse "", .at_ms = now_ms } else null;
        // The newest that fit: a step that adds more than one entry holds
        // keeps its last ones, and says how many it left out.
        const room = runs_machine.MAX_STEP_EVENTS - 1 - @intFromBool(final != null);
        const skip = new_events.len -| room;
        if (skip > 0) {
            const detail = try std.fmt.allocPrint(a, "{d} events left out of the log", .{skip});
            runs_machine.Event.encode(&events, .{ .event = MARKER_EVENT, .detail = detail, .at_ms = now_ms }) catch |err| return self.tooLargeOr(err, shard, run, a, limit, now_ms);
            event_count += 1;
        }
        for (new_events[skip..]) |e| {
            runs_machine.Event.encode(&events, .{ .event = e.event_type_owned, .detail = e.detail_owned, .at_ms = e.timestamp_ms }) catch |err| return self.tooLargeOr(err, shard, run, a, limit, now_ms);
            event_count += 1;
        }
        if (final) |f| {
            runs_machine.Event.encode(&events, f) catch |err| return self.tooLargeOr(err, shard, run, a, limit, now_ms);
            event_count += 1;
        }

        var outputs: wire_schema.Writer = .{ .buf = try a.alloc(u8, limit) };
        var output_count: u32 = 0;
        if (run.step_outputs) |so| {
            const prefix = try runs_machine.runRange(a, ns, keyName(run.ns_key));
            for (so.entries) |e| {
                // Named, not carried (`takes_result`).
                if (run.result_step_owned) |r| if (std.mem.eql(u8, r, e.step_name)) continue;
                const k = try std.mem.concat(a, u8, &.{ prefix, e.step_name });
                if (self.defsRead().get(runs_machine.OutFam, k) catch null) |logged| {
                    if (std.mem.eql(u8, logged.v.outcome, e.outcome) and std.mem.eql(u8, logged.v.output, e.output)) continue;
                }
                if (output_count == runs_machine.MAX_STEP_OUTPUTS) break;
                runs_machine.StepOutput.encode(&outputs, .{ .step = e.step_name, .outcome = e.outcome, .output = e.output }) catch |err| return self.tooLargeOr(err, shard, run, a, limit, now_ms);
                output_count += 1;
            }
        }

        var takes: wire_schema.Writer = .{ .buf = try a.alloc(u8, limit) };
        for (run.takes.items) |t| runs_machine.Take.encode(&takes, .{ .type = t }) catch |err| return self.tooLargeOr(err, shard, run, a, limit, now_ms);

        var wait: runs_machine.Wait = .none;
        var wait_on: []const u8 = "";
        var wait_due: i64 = 0;
        var timeout_to: []const u8 = "";
        if (run.ending == null) {
            if (run.pending_action_run_id_owned) |callee| {
                wait = .call;
                wait_on = callee;
            } else if (run.wait_signal_type_owned) |sig| {
                wait = .signal;
                wait_on = sig;
                wait_due = run.wait_timeout_at_ms;
                timeout_to = run.wait_timeout_target_owned orelse "";
            } else if (run.poll_next_at_ms > 0) {
                wait = .timer;
                wait_due = run.poll_next_at_ms;
            }
        }
        // The call whose end it took.
        const settles: []const u8 = if (run.took_call_end) run.took_call orelse "" else "";

        var pbuf: [progress_mod.Progress.max_size]u8 = undefined;
        var prog = progressOf(run);
        if (wait != .none) prog.steps_unwaited = 0;
        // A decision that changed nothing logs nothing.
        if (run.ending == null and event_count == 0 and output_count == 0 and run.call_payload == null and settles.len == 0 and run.takes.items.len == 0) {
            const rec = self.appliedRun(run.ns_key) orelse return error.Unchanged;
            var lb: [progress_mod.Progress.max_size]u8 = undefined;
            const now_progress = prog.encode(&lb);
            if (std.mem.eql(u8, rec.step, run.current_step_name_owned orelse "") and rec.wait == wait and
                std.mem.eql(u8, rec.wait_on, wait_on) and rec.wait_due_ms == wait_due and
                std.mem.eql(u8, rec.wait_timeout_to, timeout_to) and
                (std.mem.eql(u8, rec.progress, now_progress) or (rec.progress.len == 0 and std.mem.eql(u8, now_progress, (progress_mod.Progress{}).encode(&pbuf)))))
                return error.Unchanged;
        }
        const output: RunOutput = if (run.ending == .completed) try self.workflowOutput(a, run, ns, now_ms) else .none;

        const value: Step.Value = .{
            .created_ns = run.created_ns,
            .rev = run.rev,
            .step = run.current_step_name_owned orelse "",
            .events = .{ .bytes = events.written(), .count = event_count },
            .outputs = .{ .bytes = outputs.written(), .count = output_count },
            .wait = wait,
            .wait_kind = if (wait == .call) run.pending_call_kind else .action,
            .wait_slot = if (wait == .call) @intCast(run.pending_action_slot orelse 0) else 0,
            .wait_on = wait_on,
            .wait_due_ms = wait_due,
            .wait_timeout_to = timeout_to,
            .progress = if (run.ending == null) prog.encode(&pbuf) else "",
            .settles = settles,
            .caller_slot = calls_mod.callerSlot(ns, run.workflow_name_owned),
            .workflow = run.workflow_name_owned,
            .ends = if (run.ending) |status| @backingInt(status) else 0,
            .takes_result = run.result_step_owned != null,
            .output_of = output,
            .output = switch (output) {
                .value, .step => |o| o,
                .none, .input => "",
            },
            .call = if (wait == .call) run.call_payload orelse "" else "",
            .takes = .{ .bytes = takes.written(), .count = @intCast(run.takes.items.len) },
            // Its pace as it ends, for its caller: its progress isn't logged
            // with its end, so this is all that carries it.
            .end_paced_ms = if (run.ending != null) run.pace.paced_ms else 0,
            .end_unpaced_ms = if (run.ending != null) run.pace.unpaced_ms else 0,
            .end_in_stretch = run.ending != null and run.pace.in_stretch,
            .end_tokens_milli = if (run.ending != null) run.pace.tokens_milli else 0,
        };
        const buf = try a.alloc(u8, limit);
        const bytes = Step.encodeInto(buf, value) catch |err| switch (err) {
            error.NoSpaceLeft, error.TooLong => {
                // Its output alone is too much: say by how much.
                if (output == .value) {
                    var bare = value;
                    bare.output = "";
                    if (Step.encodeInto(buf, bare)) |rest| {
                        const why = try std.fmt.allocPrint(a, "the run's output is {d} bytes; this step has room for {d}", .{ output.value.len, limit - rest.len });
                        return self.proposeTooLarge(shard, run, a, limit, now_ms, why);
                    } else |_| {}
                }
                return self.proposeTooLarge(shard, run, a, limit, now_ms, STEP_TOO_LARGE);
            },
            else => return err,
        };
        // Asked last: nothing above that made do without memory is logged.
        if (self.ranOut(run)) return error.OutOfMemory;
        return (try persistence_mod.proposeEntryIn(shard, .workflow_step, entry_mod.Flags.NONE, ns, run.ns_key, bytes)).index;
    }

    /// A part of a step past its buffer (events' details and outputs are
    /// unbounded) makes the step too large to log.
    fn tooLargeOr(self: *WorkflowHandler, err: anyerror, shard: *Shard, run: *RunRecord, a: Allocator, limit: usize, now_ms: i64) !u64 {
        return switch (err) {
            error.NoSpaceLeft, error.TooLong => self.proposeTooLarge(shard, run, a, limit, now_ms, STEP_TOO_LARGE),
            else => err,
        };
    }

    const STEP_TOO_LARGE = "step record too large to log";

    /// A step too large to log ends its run failed, saying `why`: that always
    /// fits.
    fn proposeTooLarge(self: *WorkflowHandler, shard: *Shard, run: *RunRecord, a: Allocator, limit: usize, now_ms: i64, why: []const u8) !u64 {
        const ns = keyNamespace(run.ns_key);
        var events: wire_schema.Writer = .{ .buf = try a.alloc(u8, 512) };
        try runs_machine.Event.encode(&events, .{ .event = terminalEventType(.failed), .detail = why, .at_ms = now_ms });
        const value: runs_machine.Step.Value = .{
            .created_ns = run.created_ns,
            .rev = run.rev,
            .step = run.current_step_name_owned orelse "",
            .events = .{ .bytes = events.written(), .count = 1 },
            .outputs = .{ .bytes = "", .count = 0 },
            .wait = .none,
            .wait_kind = .action,
            .wait_slot = 0,
            .wait_on = "",
            .wait_due_ms = 0,
            .wait_timeout_to = "",
            .progress = "",
            .settles = "",
            .takes = .{ .bytes = "", .count = 0 },
            .caller_slot = calls_mod.callerSlot(ns, run.workflow_name_owned),
            .workflow = run.workflow_name_owned,
            .ends = @backingInt(RunStatus.failed),
            .takes_result = false,
            .output_of = .none,
            .output = "",
            .call = "",
            // Ended too large, its pace still goes to its caller.
            .end_paced_ms = run.pace.paced_ms,
            .end_unpaced_ms = run.pace.unpaced_ms,
            .end_in_stretch = run.pace.in_stretch,
            .end_tokens_milli = run.pace.tokens_milli,
        };
        const bytes = try runs_machine.Step.encodeInto(try a.alloc(u8, limit), value);
        if (self.ranOut(run)) return error.OutOfMemory;
        return (try persistence_mod.proposeEntryIn(shard, .workflow_step, entry_mod.Flags.NONE, ns, run.ns_key, bytes)).index;
    }

    fn proposeCompletion(shard: *Shard, run_ns_key: []const u8, value: []const u8) anyerror!persistence_mod.ProposeResult {
        return persistence_mod.proposeEntryIn(shard, .workflow_complete, entry_mod.Flags.NONE, keyNamespace(run_ns_key), run_ns_key, value);
    }

    /// A completion the log was too busy to take, retried from the run's
    /// state once `due_ms` passes.
    const PendingCompletion = struct {
        run_ns_key: []const u8,
        status: RunStatus,
        detail: []const u8,
        attempt: u32,
        due_ms: i64,
    };

    fn terminalEventType(status: RunStatus) []const u8 {
        return switch (status) {
            .completed => "workflow_completed",
            .failed => "workflow_failed",
            .cancelled => "workflow_cancelled",
            .timed_out => "workflow_timed_out",
            else => "workflow_ended",
        };
    }

    /// A completed run's output, as its step logs it (`runs_machine.OutputOf`).
    const RunOutput = union(runs_machine.OutputOf) { none, value: []const u8, input, step: []const u8 };

    /// Resolve the workflow's `output` mapping (same format as a step's input_mapping).
    /// Looks up the definition, parses the YAML, and if `output:` is declared,
    /// resolves the JSON mapping via PathResolver and stores it on the run.
    ///
    /// Two modes:
    ///  1. `output: "$.steps.ship.output"` → direct path passthrough (raw bytes).
    ///  2. `output: '{"key": "$.path"}'` → JSON mapping with interpolation.
    /// If `output` is not declared, the run has none.
    /// A completed run's output, for the step its leader logs: the whole input
    /// or a step's whole output is named, and any other is built here, in `a`
    /// (`$.flo.timestamp` reads the leader's `now_ms`, logged with it).
    fn workflowOutput(self: *WorkflowHandler, a: Allocator, run: *RunRecord, ns: NamespaceId, now_ms: i64) error{OutOfMemory}!RunOutput {
        // Look up the workflow definition
        const def_ns_key = self.nsKey(ns, run.workflow_name_owned) orelse return error.OutOfMemory;
        defer self.allocator.free(def_ns_key);
        const def_record = self.defOf(def_ns_key) orelse return .none;

        // Parse definition to access the output mapping
        var def = self.parseStored(def_record.yaml, def_ns_key) catch |err| return if (err == error.OutOfMemory) error.OutOfMemory else .none;
        defer def.deinit(self.allocator);

        const output_expr = def.output orelse return .none;

        const trimmed = std.mem.trim(u8, output_expr, " \t");
        if (trimmed.len < 2) return .none;

        // Mode 1: Direct path passthrough ("$.steps.ship.output" or "$.input")
        if (trimmed[0] == '$' and trimmed[1] == '.') {
            if (std.mem.eql(u8, trimmed, "$.input")) return .input;
            const STEPS = "$.steps.";
            if (std.mem.startsWith(u8, trimmed, STEPS)) {
                // Its name ends at the first dot, as the resolver reads it.
                const name, const what = std.mem.cutScalar(u8, trimmed[STEPS.len..], '.') orelse .{ "", "" };
                if (std.mem.eql(u8, what, "output")) {
                    const so = run.step_outputs orelse return .none;
                    return if (so.get(name) != null) .{ .step = try a.dupe(u8, name) } else .none;
                }
            }
            var resolver = jsonpath.PathResolver.init(
                a,
                run.input_owned,
                if (run.step_outputs) |*so| so else null,
                run.run_id_owned,
                now_ms,
            );
            const got = resolver.resolve(trimmed) catch |err| {
                if (err == error.OutOfMemory) return error.OutOfMemory;
                log.warn("Workflow output path resolution failed for '{f}': {}", .{ client_names.escaped(trimmed), err });
                return .none;
            };
            return if (got) |o| .{ .value = o } else .none;
        }

        // Mode 2: JSON mapping — resolve all $.path references within the object
        const got = jsonpath.resolveInput(
            a,
            output_expr,
            run.input_owned,
            if (run.step_outputs) |*so| so else null,
            run.run_id_owned,
            now_ms,
        ) catch |err| {
            if (err == error.OutOfMemory) return error.OutOfMemory;
            log.warn("Workflow output mapping resolution failed: {}", .{err});
            return .none;
        };
        return .{ .value = got };
    }

    /// Start the next pass through a plan from its first executor.
    fn resetPlanPass(run: *RunRecord) void {
        run.plan_executor_idx = 0;
        run.plan_executor_natural_idx = 0;
        run.plan_executor_retry_count = 0;
        run.plan_order_len = 0;
    }

    /// Update the run's current step pointer.
    fn setCurrentStep(self: *WorkflowHandler, run: *RunRecord, step_name: []const u8) void {
        if (run.current_step_name_owned) |old| self.allocator.free(old);
        run.current_step_name_owned = self.passAllocator().dupe(u8, step_name) catch null;
        // Reset plan state on step transition
        resetPlanPass(run);
        // A new step starts its own retries and poll budget, and so does one
        // that transitions to itself.
        run.retry_count = 0;
        run.poll_attempt = 0;
        run.poll_next_at_ms = 0;
        // And its own wait for room.
        run.room_waited_ms = 0;
    }

    // ── Stream Trigger Polling ─────────────────────────────────────────

    /// True if any stream trigger is registered on this node (across all shards).
    /// Read by the stream-append path to decide whether to push-wake pollers, so
    /// streams that nobody watches incur zero cross-shard notification overhead.
    pub fn anyStreamTriggers() bool {
        return global_stream_trigger_count.load(.monotonic) > 0;
    }

    /// How many stream triggers the node's leaders hold. For tests.
    pub fn streamTriggerCount() u32 {
        return global_stream_trigger_count.load(.monotonic);
    }

    /// Register a stream trigger for a workflow definition.
    /// Called from handleCreate when the parsed definition has a `trigger:` block.
    fn registerStreamTrigger(
        self: *WorkflowHandler,
        ns: NamespaceId,
        workflow_name: []const u8,
        trigger: definition.StreamTriggerDef,
    ) error{OutOfMemory}!void {
        const trigger_key = self.nsKey(ns, workflow_name) orelse return error.OutOfMemory;

        // The place in the stream is logged (`workflow.per_def`), so a
        // re-created definition keeps it, and one moved to another stream
        // reads that stream from its start. What this leader read ahead
        // stays only in the same stream. Read numbers go on across it: a
        // page asked before carries an older one, and isn't taken.
        var proposed: @FieldType(StreamTriggerState, "proposed") = null;
        var resync_index: u64 = 0;
        var hold: MemoryHold = .{};
        var next_read_seq: u64 = self.trigger_read_floor;
        var made: ?u64 = null;
        const stream_ns = self.otherStreamNamespace(ns, trigger.namespace);
        if (self.stream_triggers.fetchRemove(trigger_key)) |old| {
            self.allocator.free(old.key);
            var state = old.value;
            next_read_seq = @max(next_read_seq, state.next_read_seq);
            // Kept if what follows runs out of memory, and it is lost.
            self.trigger_read_floor = next_read_seq;
            const same_ns = if (state.stream_namespace_owned) |a| (if (stream_ns) |b| std.mem.eql(u8, a, b) else false) else stream_ns == null;
            if (std.mem.eql(u8, state.stream_name_owned, trigger.stream) and same_ns) {
                proposed = state.proposed;
                resync_index = state.resync_index;
                hold = state.hold;
                made = state.stream_made_ns;
            }
            self.freeTriggerState(&state);
            _ = global_stream_trigger_count.fetchSub(1, .monotonic);
        }

        const owned_wf = self.allocator.dupe(u8, workflow_name) catch {
            self.allocator.free(trigger_key);
            return error.OutOfMemory;
        };
        const owned_stream = self.allocator.dupe(u8, trigger.stream) catch {
            self.allocator.free(trigger_key);
            self.allocator.free(owned_wf);
            return error.OutOfMemory;
        };
        const owned_stream_ns: ?[]const u8 = if (stream_ns) |n| self.allocator.dupe(u8, n) catch {
            self.allocator.free(trigger_key);
            self.allocator.free(owned_wf);
            self.allocator.free(owned_stream);
            return error.OutOfMemory;
        } else null;

        self.stream_triggers.put(trigger_key, .{
            .workflow_name_owned = owned_wf,
            .ns = ns,
            .stream_name_owned = owned_stream,
            .stream_namespace_owned = owned_stream_ns,
            .batch_size = trigger.batch_size,
            .poll_interval_ms = trigger.batch_timeout_ms,
            .proposed = proposed,
            .resync_index = resync_index,
            .hold = hold,
            .next_read_seq = next_read_seq,
            .stream_made_ns = made,
            .last_poll_ms = NEVER_MS,
        }) catch {
            self.allocator.free(trigger_key);
            self.allocator.free(owned_wf);
            self.allocator.free(owned_stream);
            if (owned_stream_ns) |n| self.allocator.free(n);
            return error.OutOfMemory;
        };
        _ = global_stream_trigger_count.fetchAdd(1, .monotonic);
    }

    /// The namespace a trigger names for its stream, or null when that is
    /// the workflow's own: named, empty or left out, all three read the same
    /// stream, so a redefinition moving between them keeps its cursor. The
    /// own name is read from the node's table by id; a create entry whose
    /// leader found its trigger naming its own namespace says so itself
    /// (`Flags.OWN_NAMESPACE`), so a replica whose table lacks the name
    /// yet resolves it alike.
    fn otherStreamNamespace(self: *const WorkflowHandler, ns: NamespaceId, named: ?[]const u8) ?[]const u8 {
        const name = named orelse return null;
        if (name.len == 0) return null;
        const own = if (self.namespaces) |h| h.table.nameOf(ns) else null;
        if (own) |o| if (std.mem.eql(u8, o, name)) return null;
        return name;
    }

    /// `def_key`'s stream trigger, gone. Allocates nothing.
    fn dropTrigger(self: *WorkflowHandler, def_key: []const u8) void {
        const old = self.stream_triggers.fetchRemove(def_key) orelse return;
        self.allocator.free(old.key);
        var state = old.value;
        self.trigger_read_floor = @max(self.trigger_read_floor, state.next_read_seq);
        self.freeTriggerState(&state);
        _ = global_stream_trigger_count.fetchSub(1, .monotonic);
    }

    // ── Schedule Registration ───────────────────────────────────────────

    fn registerSchedule(
        self: *WorkflowHandler,
        ns: NamespaceId,
        workflow_name: []const u8,
        schedule: definition.ScheduleDef,
        anchor_ms: i64,
    ) error{OutOfMemory}!void {
        const sched_key = self.nsKey(ns, workflow_name) orelse return error.OutOfMemory;
        // The validator lets through exactly one of a valid cron or an
        // interval; a stored definition holds the same.
        const parsed: ?cron_mod.Cron = if (schedule.cron_expr) |expr| cron_mod.Cron.parse(expr) else null;
        const interval_ms: i64 = if (schedule.cron_expr == null) schedule.interval_ms orelse 0 else 0;
        // One that fires nothing still stops the one it replaces.
        if (schedule.paused or (parsed == null and interval_ms <= 0)) {
            defer self.allocator.free(sched_key);
            return self.dropSchedule(sched_key);
        }

        // A redefinition replaces the schedule; the slots it fired stay
        // fired.
        var fired_ms: i64 = std.math.minInt(i64);
        var hold: MemoryHold = .{};
        if (self.schedules.fetchRemove(sched_key)) |old| {
            self.allocator.free(old.key);
            var state = old.value;
            fired_ms = state.fired_ms;
            hold = state.hold;
            self.freeScheduleState(&state);
        }

        const owned_wf = self.allocator.dupe(u8, workflow_name) catch {
            self.allocator.free(sched_key);
            return error.OutOfMemory;
        };
        const owned_input: ?[]const u8 = if (schedule.input) |inp| self.allocator.dupe(u8, inp) catch {
            self.allocator.free(sched_key);
            self.allocator.free(owned_wf);
            return error.OutOfMemory;
        } else null;

        self.schedules.put(sched_key, .{
            .workflow_name_owned = owned_wf,
            .ns = ns,
            .interval_ms = interval_ms,
            .cron = parsed,
            .max_concurrent = schedule.max_concurrent,
            .input_owned = owned_input,
            .anchor_ms = anchor_ms,
            .fired_ms = fired_ms,
            .hold = hold,
        }) catch {
            self.allocator.free(sched_key);
            self.allocator.free(owned_wf);
            if (owned_input) |inp| self.allocator.free(inp);
            return error.OutOfMemory;
        };
    }

    /// `def_key`'s schedule, gone. Allocates nothing.
    fn dropSchedule(self: *WorkflowHandler, def_key: []const u8) void {
        const old = self.schedules.fetchRemove(def_key) orelse return;
        self.allocator.free(old.key);
        var state = old.value;
        self.freeScheduleState(&state);
    }

    /// The latest slot due at `now_ms`, or null before the first. Slot k
    /// is at anchor + k·interval; slot 0 is the anchor itself. A cron's
    /// slots are its fire times at or after the anchor.
    fn dueSlot(schedule: *ScheduleState, now_ms: i64) ?i64 {
        if (now_ms < schedule.anchor_ms) return null;
        if (schedule.cron) |c| {
            if (now_ms >= schedule.cron_until_ms) {
                schedule.cron_latest_ms = c.latest(now_ms);
                schedule.cron_until_ms = now_ms - @mod(now_ms, 60_000) + 60_000;
            }
            const latest = schedule.cron_latest_ms orelse return null;
            return if (latest >= schedule.anchor_ms) latest else null;
        }
        const k = @divFloor(now_ms - schedule.anchor_ms, schedule.interval_ms);
        return schedule.anchor_ms + k * schedule.interval_ms;
    }

    /// A trigger or schedule joins the back of its namespace's line, unless
    /// it is in it. Out of memory, it joins on a later tick.
    fn joinLine(self: *WorkflowHandler, kind: start_line.Kind, state: anytype, key: []const u8) void {
        if (state.line_id != 0) return;
        const gop = self.lines.getOrPut(self.allocator, state.ns.int()) catch return;
        if (!gop.found_existing) gop.value_ptr.* = .{};
        gop.value_ptr.join(self.allocator, kind, self.line_ids + 1, key) catch return;
        self.line_ids += 1;
        state.line_id = self.line_ids;
    }

    /// A trigger or schedule about to go leaves its line.
    fn leaveLine(self: *WorkflowHandler, state: anytype) void {
        defer state.line_id = 0;
        if (state.line_id == 0) return;
        const l = self.lines.getPtr(state.ns.int()) orelse return;
        if (l.find(state.line_id)) |s| l.leave(self.allocator, s);
    }

    /// Every line gone, with the pages kept for them.
    fn clearLines(self: *WorkflowHandler) void {
        var tit = self.stream_triggers.valueIterator();
        while (tit.next()) |t| {
            t.line_id = 0;
            t.read_seq = 0;
            t.dropped = false;
            t.look_again = false;
            self.releasePage(t);
        }
        var sit = self.schedules.valueIterator();
        while (sit.next()) |s| s.line_id = 0;
        var lit = self.lines.valueIterator();
        while (lit.next()) |l| l.deinit(self.allocator);
        self.lines.clearRetainingCapacity();
        self.line_scan = null;
        self.looks_from = 0;
        self.asks_freed = null;
        self.page_from = 0;
        self.line_from = null;
        self.lines_flying = 0;
        self.lines_stopped = null;
        self.rate_wake_ms = null;
        self.page_wanted = false;
    }

    /// The latest slot of `schedule` due at `now_ms` with no start yet, as
    /// applied and as this leader proposed in `term`.
    fn slotToFire(schedule: *ScheduleState, term: u64, now_ms: i64) ?i64 {
        const slot = dueSlot(schedule, now_ms) orelse return null;
        if (slot <= schedule.fired_ms) return null;
        if (schedule.proposed_term == term and slot <= schedule.proposed_ms) return null;
        return slot;
    }

    /// Each schedule whose latest slot hasn't fired joins its namespace's
    /// line. Slots missed while no leader was ready fire once, as the latest
    /// one: a failover or restart neither bursts nor skips. So do those that
    /// come due while it waits its turn, each counted. A leader whose clock
    /// runs ahead fires early by as much.
    fn queueSchedules(self: *WorkflowHandler, shard: *Shard) void {
        if (!self.lineTerm(shard)) return;
        const now_ms: i64 = @import("stdx").time.milliTimestamp();
        const term = shard.raft_node.current_term;
        const eased_share = self.share_eased_schedules;
        self.share_eased_schedules = .{};
        var it = self.schedules.iterator();
        while (it.next()) |entry| {
            const schedule = entry.value_ptr;
            // Its namespace's deletes cut its run-limit wait short, before
            // anything else this pass passes it over: the cut stays.
            if (eased_share.has(schedule.ns.int())) schedule.share_hold.until_ms = std.math.minInt(i64);
            const slot = slotToFire(schedule, term, now_ms) orelse continue;
            if (schedule.line_id != 0) {
                if (slot == schedule.waiting_ms) continue;
                const lost: u64 = if (schedule.cron != null) 1 else @intCast(@max(@divTrunc(slot - schedule.waiting_ms, schedule.interval_ms), 0));
                schedule.waiting_ms = slot;
                if (shard.metrics_registry) |m| m.workflow.recordSlotsLost(lost);
                continue;
            }
            if (self.isDisabled(entry.key_ptr.*)) {
                clearHolds(schedule);
                continue;
            }
            if (self.atMostRuns(schedule, entry.key_ptr.*)) continue;
            schedule.waiting_ms = slot;
            self.joinLine(.schedule, schedule, entry.key_ptr.*);
        }
    }

    /// Whether a schedule has as many runs not ended as its definition lets
    /// it have.
    fn atMostRuns(self: *const WorkflowHandler, schedule: *const ScheduleState, key: []const u8) bool {
        if (schedule.max_concurrent == 0) return false;
        const active = if (runs_machine.perDefOf(self.defsRead(), key)) |per| per.active else 0;
        return active >= schedule.max_concurrent;
    }

    fn clearHolds(state: anytype) void {
        state.hold.clear();
        state.quota_hold.clear();
        state.share_hold.clear();
    }

    fn noteStartsHeld(self: *WorkflowHandler, what: []const u8, bound: Bound, ns: NamespaceId, workflow: []const u8, shard_id: u16, at: u64) void {
        self.holds_said += 1;
        switch (bound) {
            .memory => log.warn("workflow {s} (namespace {d}): its {s} holds its starts while shard {d} is at its memory share ({d} bytes); they go on once memory frees", .{ workflow, ns.int(), what, shard_id, at }),
            .quota => log.warn("workflow {s} (namespace {d}): its {s} holds its starts while the namespace is at its run-history quota on shard {d} (a part of {d} bytes); they go on once runs are deleted or the quota is raised", .{ workflow, ns.int(), what, shard_id, at }),
            .share => log.warn("workflow {s} (namespace {d}): its {s} holds its starts while the namespace's runs on shard {d} are at their limit or its run budget is full ({d} bytes, the bound it reached); they go on once runs are deleted", .{ workflow, ns.int(), what, shard_id, at }),
        }
    }

    /// Whether starts that would send `own` bytes of history would pass the
    /// namespace's quota here: its part when they would, null when they fit.
    fn quotaHeld(read: @import("../contract/view.zig").ReadView, ns: NamespaceId, own: u64) ?u64 {
        return if (hq.preCheck(read, ns, own)) |o| o.part else null;
    }

    /// What one start of a workflow with a name of `name_len` bytes may send
    /// of history. The run's id isn't made yet, so the longest a server makes
    /// is counted: at most a few hundred bytes of the part above its own.
    fn historyReserve(name_len: usize) u64 {
        return @import("../budget/history_reserve.zig").workflow(name_len, run_id_mod.MAX_ID_LEN);
    }

    /// This node no longer runs the duties (it stepped down, or its shard
    /// halted): none is held at the share here, and the gauge drops this
    /// shard's count. The next term that leads begins its holds again.
    pub fn dropHolds(self: *WorkflowHandler, shard: *Shard) void {
        var sit = self.schedules.valueIterator();
        while (sit.next()) |s| {
            s.hold.reset(0);
            s.quota_hold.reset(0);
            s.share_hold.reset(0);
        }
        var tit = self.stream_triggers.valueIterator();
        while (tit.next()) |t| {
            t.hold.reset(0);
            t.quota_hold.reset(0);
            t.share_hold.reset(0);
            t.read_hold.reset(0);
        }
        self.share_eased_schedules = .{};
        self.share_eased_triggers = .{};
        // Not leading, nothing waits its turn: a new term's begin again.
        self.clearLines();
        self.countDutiesHeld(shard);
    }

    /// Whether any gauge counts a hold of this shard's: what `dropHolds`
    /// takes back when it stops leading.
    pub fn anyHeld(self: *const WorkflowHandler) bool {
        return self.memory_held > 0 or self.quota_held > 0 or self.rate_held > 0 or self.lines.count() > 0;
    }

    /// The schedules and triggers held at the share, and the sources the
    /// start rate holds, into the gauges: each shard adds what moved since
    /// it last counted.
    const RATE_SAY_MS: i64 = 30_000;

    fn countDutiesHeld(self: *WorkflowHandler, shard: *Shard) void {
        var n: u64 = 0;
        var q: u64 = 0;
        var c: u64 = 0;
        var sit = self.schedules.valueIterator();
        while (sit.next()) |s| {
            n += @intFromBool(s.hold.share != null);
            q += @intFromBool(s.quota_hold.share != null);
            c += @intFromBool(s.share_hold.share != null);
        }
        var tit = self.stream_triggers.valueIterator();
        while (tit.next()) |t| {
            n += @intFromBool(t.hold.share != null);
            q += @intFromBool(t.quota_hold.share != null);
            c += @intFromBool(t.share_hold.share != null);
        }
        // Held by the rate: waiting in a line whose wait is still ahead.
        const now = self.triggerNowMs();
        var rs: u64 = 0;
        var rt: u64 = 0;
        var rc: u64 = 0;
        var lit = self.lines.valueIterator();
        while (lit.next()) |l| {
            if (l.wait_ms == null or l.wait_ms.? <= now) continue;
            rc += @intFromBool(l.child_ready);
            var src = l.first();
            while (src) |v| : (src = v.after()) switch (v.kind) {
                .schedule => rs += 1,
                .trigger => rt += 1,
            };
        }
        const r = rs + rt + rc;
        // A rate hold is routine: at most one line in 30 s, however many
        // holds come and go in them.
        if (r > 0 and (self.rate_said_ms == null or now - self.rate_said_ms.? >= RATE_SAY_MS)) {
            self.rate_said_ms = now;
            self.rate_said += 1;
            log.info("shard {d}: the start rate holds the starts of {d} schedules, {d} triggers and the children in {d} namespaces until their buckets refill", .{ shard.id, rs, rt, rc });
        }
        defer self.memory_held = n;
        defer self.quota_held = q;
        defer self.share_held = c;
        defer self.rate_held = r;
        const m = shard.metrics_registry orelse return;
        if (r > self.rate_held) _ = m.workflow.starts_rate_held.fetchAdd(r - self.rate_held, .monotonic) else _ = m.workflow.starts_rate_held.fetchSub(self.rate_held - r, .monotonic);
        if (n > self.memory_held) _ = m.workflow.duties_memory_held.fetchAdd(n - self.memory_held, .monotonic) else _ = m.workflow.duties_memory_held.fetchSub(self.memory_held - n, .monotonic);
        if (q > self.quota_held) _ = m.workflow.duties_quota_held.fetchAdd(q - self.quota_held, .monotonic) else _ = m.workflow.duties_quota_held.fetchSub(self.quota_held - q, .monotonic);
        if (c > self.share_held) _ = m.workflow.duties_share_held.fetchAdd(c - self.share_held, .monotonic) else _ = m.workflow.duties_share_held.fetchSub(self.share_held - c, .monotonic);
    }

    /// Start a workflow run for a schedule's slot. Its idempotency key
    /// names the schedule and the slot's time, so a slot starts one run
    /// however many leaders propose it. The time alone names the slot: a
    /// re-anchor moves later slots off the old ones' times, and `fired_ms`
    /// outlives it.
    fn startRunFromSchedule(
        self: *WorkflowHandler,
        shard: *Shard,
        schedule: *const ScheduleState,
        slot_ms: i64,
    ) !void {
        const input = schedule.input_owned orelse "{}";

        var key_buf: [512]u8 = undefined;
        const idem = std.fmt.bufPrint(&key_buf, "_schedule:{d}:{s}:{d}", .{ schedule.ns.int(), schedule.workflow_name_owned, slot_ms }) catch return error.KeyTooLarge;

        // Generate run ID with the definition's slot in its bits
        var run_id_buf: [run_id_mod.MAX_ID_LEN]u8 = undefined;
        const slot = router.nsKeySlot(schedule.ns, schedule.workflow_name_owned);
        const run_id_str = shard.run_id_gen.next(.workflow, slot, shard.raft_node.current_term, &run_id_buf);

        _ = try self.proposeStart(shard, schedule.ns, run_id_str, schedule.workflow_name_owned, "latest", input, idem, "schedule_started", null);
    }

    /// The triggers and schedules with work join their namespaces' lines, and
    /// each line's turns are taken: a leader's, every tick.
    pub fn tickStarts(self: *WorkflowHandler, shard: *Shard) void {
        self.queueTriggers(shard);
        self.queueSchedules(shard);
        self.serveStarts(shard, true);
    }

    /// `tickStarts` for the triggers, or the schedules, alone: for tests.
    pub fn tickStreamTriggers(self: *WorkflowHandler, shard: *Shard) void {
        self.queueTriggers(shard);
        self.serveStarts(shard, true);
    }

    pub fn tickSchedules(self: *WorkflowHandler, shard: *Shard) void {
        self.queueSchedules(shard);
        self.serveStarts(shard, true);
    }

    /// Whether this node's lines are its own term's to fill: begun again for
    /// a term they weren't kept in.
    fn lineTerm(self: *WorkflowHandler, shard: *Shard) bool {
        const raft = shard.raft_node;
        if (!raft.leaderReady() or shard.halted != null) return false;
        if (self.rate_term != raft.current_term) self.rateBegin(raft.current_term);
        return true;
    }

    /// Each stream trigger due to look at its stream joins its namespace's
    /// line: at its poll interval, or at once when an append says so (a
    /// `stream_appended` wake flag). The interval remains for events that
    /// arrive without one (appended before the trigger registered).
    pub fn queueTriggers(self: *WorkflowHandler, shard: *Shard) void {
        if (!self.lineTerm(shard)) return;
        const now_ms = self.triggerNowMs();
        const forced = self.triggers_dirty;
        self.triggers_dirty = false;
        const eased_share = self.share_eased_triggers;
        self.share_eased_triggers = .{};
        var it = self.stream_triggers.iterator();
        while (it.next()) |entry| {
            const trigger = entry.value_ptr;
            // As a schedule's.
            if (eased_share.has(trigger.ns.int())) trigger.share_hold.until_ms = std.math.minInt(i64);
            if (trigger.line_id != 0) {
                if (forced and (trigger.read_seq != 0 or trigger.page != null)) trigger.look_again = true;
                continue;
            }
            if (!forced and now_ms - trigger.last_poll_ms < trigger.poll_interval_ms) continue;
            if (self.isDisabled(entry.key_ptr.*)) {
                clearHolds(trigger);
                continue;
            }
            self.joinLine(.trigger, trigger, entry.key_ptr.*);
        }
    }

    /// How many entries this shard's log has room to propose now.
    fn logRoom(shard: *const Shard) usize {
        const raft = shard.raft_node;
        return @intCast(raft_node_mod.MAX_OUTSTANDING -| (raft.log.lastIndex() -| raft.last_applied));
    }

    /// The most entries the lines have in the log unapplied, however many
    /// passes proposed them: the rest of its room stays clients' writes'.
    pub const LINES_FLYING_MAX: u64 = 256;

    /// How many more starts may be proposed now.
    fn passRoom(self: *const WorkflowHandler, shard: *const Shard) usize {
        return @min(logRoom(shard), @as(usize, @intCast(LINES_FLYING_MAX -| self.lines_flying)));
    }

    /// The bytes of events the triggers' batches parse in one tick, over all
    /// of them; the event that passes it is parsed whole. An event is counted
    /// before it is parsed, and again each time it is.
    pub const PARSE_BYTES: usize = 256 << 10;

    /// Whether the log takes a trigger's start now, however large: asked
    /// before its events are parsed, or they are parsed again each time it is
    /// refused.
    fn startFits(shard: *const Shard) bool {
        const raft = shard.raft_node;
        if (raft.writes_stopped) return false;
        const pending = raft.pendingBytes();
        const most = entry_mod.COMMAND_PREFIX_SIZE + MAX_START_KEY + runs_machine.MAX_TRIGGER_START;
        return pending == 0 or pending + most <= raft_node_mod.PROPOSAL_BYTES - raft_node_mod.PROPOSAL_RESERVE;
    }

    /// Entries proposed for `l`'s namespace, the last of them the log's last.
    fn noteFlying(self: *WorkflowHandler, shard: *const Shard, l: *start_line.Line, entries: u64, runs: u64, history: u64) void {
        self.lines_flying += entries;
        l.flew(.{ .index = shard.raft_node.log.lastIndex(), .entries = entries, .runs = runs, .history = history });
    }

    /// Each namespace with starts waiting takes a turn, then round again,
    /// until none may start more: what its rate admits goes round its line
    /// (`start_line.zig`). One pass for triggers, schedules and children
    /// alike, so none of them goes first for being looked at first. `tick`
    /// for the pass of the tick's producers, which also asks ahead for the
    /// pages of streams other shards own; a step pass takes turns alone.
    pub fn serveStarts(self: *WorkflowHandler, shard: *Shard, tick: bool) void {
        if (tick) self.parse_left = PARSE_BYTES;
        if (!self.lineTerm(shard)) return;
        const raft = shard.raft_node;
        if (self.child_starting_term != raft.current_term) {
            self.freeChildStarting();
            self.child_starting_term = raft.current_term;
        }
        defer if (tick) self.countDutiesHeld(shard);
        const looked = self.findChildren(&shard.defaultPartition().store);
        self.line_order.clearRetainingCapacity();
        var with_children: usize = 0;
        var kit = self.lines.iterator();
        while (kit.next()) |e| {
            self.line_order.append(self.allocator, e.key_ptr.*) catch return;
            with_children += @intFromBool(e.value_ptr.children);
        }
        const all = self.line_order.items;
        self.lines_flying = 0;
        self.lines_stopped = null;
        if (all.len == 0) {
            self.rate_wake_ms = null;
            return;
        }
        self.line_pass += 1;
        std.mem.sortUnstable(u32, all, {}, std.sort.asc(u32));
        self.shareLooks(all, CHILD_SCAN_MAX - looked, with_children);
        const from = self.line_from orelse 0;
        std.mem.rotate(u32, all, for (all, 0..) |ns, i| {
            if (ns >= from) break i;
        } else 0);
        self.line_shard_held = false;
        self.line_unparsed = null;
        for (all) |ns| {
            const l = self.lines.getPtr(ns).?;
            l.begin(raft.last_applied);
            self.lines_flying += l.inFlight().entries;
            self.sizeLine(.of(ns), l);
            // Looked before the round, not at its turn: a pass the log's room
            // ends early would leave looks unused, the same ones each time.
            if (l.looks > 0) _ = self.childReady(shard, .of(ns), l);
        }

        var live = all.len;
        var started: ?usize = null;
        self.line_from = rounds: while (live > 0) {
            for (all, 0..) |ns, i| {
                const l = self.lines.getPtr(ns).?;
                if (l.done) continue;
                if (self.passRoom(shard) == 0) {
                    self.lines_stopped = raft.last_applied;
                    break :rounds ns;
                }
                const runs = l.flying[1].runs;
                self.line_spent = false;
                const more = self.giveTurn(shard, .of(ns), l, live == 1);
                if (l.flying[1].runs != runs or self.line_spent) started = i;
                if (more) continue;
                l.done = true;
                live -= 1;
            }
        } else if (started) |i|
            all[(i + 1) % all.len]
        else if (self.line_shard_held)
            // The shard had no start to give: this pass was no one's turn.
            // Moved on for it, the round would begin at the same one each
            // time there is one, and the others would get none.
            all[0]
        else
            all[1 % all.len];
        // It is next: every namespace before it had a turn.
        if (self.line_unparsed) |ns| self.line_from = ns;

        if (tick) {
            self.askPages(shard, all);
            self.page_wanted = false;
        }
        const now = self.triggerNowMs();
        // These go on at the next tick, though nothing may apply until then.
        self.rate_wake_ms = if (self.line_unparsed != null or self.page_wanted) now + 1 else null;
        for (all) |ns| {
            const l = self.lines.getPtr(ns).?;
            if (l.wait_ms) |w| {
                // One that ended as this pass ran is due at once.
                const at = @max(w, now + 1);
                self.rate_wake_ms = if (self.rate_wake_ms) |r| @min(r, at) else at;
            }
            if (!l.idle(raft.last_applied)) continue;
            l.deinit(self.allocator);
            _ = self.lines.remove(ns);
        }
    }

    /// The least of a pass's look over parent records a namespace gets: with
    /// many, some wait for a later pass.
    const CHILD_LOOKS_LEAST: usize = 16;

    /// Each namespace's part of what one pass looks at, while it lasts; the
    /// next pass goes on past the last that got one. A round of its own: the
    /// starts' begins where the last start was, so one that starts steadily
    /// would give the looks to the same namespaces each time. `all` by id.
    fn shareLooks(self: *WorkflowHandler, all: []const u32, looks: usize, with_children: usize) void {
        const each = @max(looks / @max(with_children, 1), CHILD_LOOKS_LEAST);
        const first = for (all, 0..) |ns, i| {
            if (ns >= self.looks_from) break i;
        } else 0;
        var left = looks;
        for (0..all.len) |i| {
            const ns = all[(first + i) % all.len];
            const l = self.lines.getPtr(ns).?;
            l.looks = if (l.children) @min(each, left) else 0;
            left -= l.looks;
            if (l.looks > 0) self.looks_from = ns +| 1;
        }
    }

    /// One turn for `ns`: one start while other namespaces are in the round,
    /// or whoever comes first as the shard's bucket fills would take what the
    /// others wait for. `alone`, it would have every turn left, so it takes
    /// them at once. False when nothing more of it starts this pass: nothing
    /// waits, none that waits can go, or a bound holds them all.
    fn giveTurn(self: *WorkflowHandler, shard: *Shard, ns: NamespaceId, l: *start_line.Line, alone: bool) bool {
        // Its history's lane is full: that holds a child's start too.
        if (shard.historyWait(ns) != null) {
            l.lane_full = true;
            return false;
        }
        const child = self.childReady(shard, ns, l);
        const waiting = l.len + @intFromBool(child);
        if (waiting == 0) return false;
        const most = if (alone) self.passRoom(shard) else @min(self.passRoom(shard), 1);
        if (most == 0) return false;
        const room = switch (self.rateRoom(shard, ns, most)) {
            .starts => |n| @min(n, most),
            .wait_until => |u| {
                l.wait_ms = u;
                return false;
            },
        };
        const part = start_line.Line.turn(room, waiting);
        if (!child) return self.sourceTurn(shard, l, part, null) == .took;
        // Owed still, when none could take it: theirs as soon as one can.
        // The trigger first: a schedule's comes round again sooner.
        for ([_]start_line.Kind{ .trigger, .schedule }) |kind| if (l.owed(kind)) switch (self.sourceTurn(shard, l, 1, kind)) {
            .took => return true,
            .stop => return false,
            .none => {},
        };
        var left = @min(part, l.untilOwed());
        // A refusal is an entry too, so the log's room is asked each time.
        while (left > 0 and self.passRoom(shard) > 0 and self.childReady(shard, ns, l)) switch (self.startNextChild(shard, ns, l)) {
            .started => {
                left -= 1;
                l.started(null);
            },
            .passed => {},
            .rate, .full => return false,
        };
        return true;
    }

    /// What became of a source's turn.
    const Turn = enum {
        /// It started something, and has more, or has no more.
        more,
        last,
        /// It can't start now: its place is kept.
        kept,
        /// Tried again next pass, from the back.
        back,
        /// Nothing to start, or never will: it joins again when next due.
        left,
        /// The start rate held it, its place kept; or the log took no more.
        rate,
        full,
        /// It parsed events and started nothing, or started some and then
        /// met a full log: that was its turn, and its namespace's.
        spent,
    };

    /// The first trigger or schedule in line that can start, or the first of
    /// kind `only`, takes a turn of up to `most` starts.
    fn sourceTurn(self: *WorkflowHandler, shard: *Shard, l: *start_line.Line, most: usize, only: ?start_line.Kind) enum { took, none, stop } {
        while (l.peek(self.line_pass, only)) |s| {
            const kind = s.kind;
            const parse_left = self.parse_left;
            var turn = switch (s.kind) {
                .trigger => self.triggerTurn(shard, l, s, most),
                .schedule => self.scheduleTurn(shard, l, s),
            };
            if (self.parse_left != parse_left and turn != .more and turn != .last) turn = .spent;
            self.settleTurn(l, s, turn);
            switch (turn) {
                .more, .last => {
                    l.started(kind);
                    return .took;
                },
                .spent => {
                    l.started(kind);
                    self.line_spent = true;
                    return .took;
                },
                .rate, .full => return .stop,
                .kept, .back, .left => {},
            }
        }
        return .none;
    }

    fn settleTurn(self: *WorkflowHandler, l: *start_line.Line, s: *start_line.Source, turn: Turn) void {
        switch (turn) {
            .more => l.toBack(s),
            .kept => s.passed = self.line_pass,
            .rate => {},
            .back, .full, .spent => {
                s.passed = self.line_pass;
                l.toBack(s);
            },
            .last, .left => {
                switch (s.kind) {
                    .trigger => if (self.triggerAt(s)) |t| {
                        t.line_id = 0;
                        t.read_seq = 0;
                        t.look_again = false;
                        self.releasePage(t);
                        clearHolds(t);
                    },
                    .schedule => if (self.scheduleAt(s)) |c| {
                        c.line_id = 0;
                        clearHolds(c);
                    },
                }
                l.leave(self.allocator, s);
            },
        }
    }

    /// The trigger a place in line is for, unless it was removed or defined
    /// again since.
    fn triggerAt(self: *WorkflowHandler, s: *const start_line.Source) ?*StreamTriggerState {
        const t = self.stream_triggers.getPtr(s.key) orelse return null;
        return if (s.kind == .trigger and t.line_id == s.id) t else null;
    }

    fn scheduleAt(self: *WorkflowHandler, s: *const start_line.Source) ?*ScheduleState {
        const c = self.schedules.getPtr(s.key) orelse return null;
        return if (s.kind == .schedule and c.line_id == s.id) c else null;
    }

    /// The most a start in `l` needs of `ns`'s bounds, of those they would
    /// admit with nothing else held: its names set that before it is made.
    fn sizeLine(self: *WorkflowHandler, ns: NamespaceId, l: *start_line.Line) void {
        const read = self.defsRead();
        l.longest = 0;
        l.largest = 0;
        var src = l.first();
        while (src) |s| : (src = s.after()) {
            const len = keyName(s.key).len;
            const runs = if (self.triggerAt(s)) |t| sourceReserve(t) else if (self.scheduleAt(s)) |c| sourceReserve(c) else continue;
            if (len <= l.longest and runs <= l.largest) continue;
            if (run_share.limits(read)) |lim| if (runs > run_share.startBound(lim, .own)) continue;
            if (@import("../settings/machine.zig").heldPart(read, ns)) |part| if (historyReserve(len) > part) continue;
            l.longest = @max(l.longest, len);
            l.largest = @max(l.largest, runs);
        }
    }

    const AtBound = enum { no, bound, flying };

    /// Whether a trigger's or schedule's starts are held: at its shard's
    /// memory share, its namespace's history quota, or its run limit or the
    /// shard's run budget. Each until runs end or are deleted, or the bound
    /// is raised. Judged for the largest start in line (`sizeLine`). Only
    /// `flying`, by starts not applied yet, when they will have filled one.
    fn boundHeld(self: *WorkflowHandler, shard: *Shard, l: *const start_line.Line, what: []const u8, state: anytype, now_ms: i64) AtBound {
        const term = shard.raft_node.current_term;
        const ns = state.ns;
        const workflow = state.workflow_name_owned;
        const len = @max(l.longest, workflow.len);
        // A start refused there at apply waits longer each time, whatever
        // the bound says now: this check errs to admitting.
        if (state.hold.waiting(term, now_ms)) return .bound;
        if (gate.atShare(&shard.defaultPartition().store)) |o| {
            if (state.hold.held(o.share, now_ms)) self.noteStartsHeld(what, .memory, ns, workflow, shard.id, o.share);
            return .bound;
        }
        state.hold.clear();
        if (state.quota_hold.waiting(term, now_ms)) return .bound;
        const history = historyReserve(len);
        if (quotaHeld(self.defsRead(), ns, history)) |part| {
            if (state.quota_hold.held(part, now_ms)) self.noteStartsHeld(what, .quota, ns, workflow, shard.id, part);
            return .bound;
        }
        state.quota_hold.clear();
        // Full once its starts in flight apply: looked at again then.
        const flying = l.inFlight();
        if (flying.history > 0 and quotaHeld(self.defsRead(), ns, history +| flying.history) != null) return .flying;
        // Only its own namespace's deletes cut this wait short
        // (`queueSchedules`, `queueTriggers`); another's, or a share bound
        // larger, leaves it to its backoff.
        if (state.share_hold.waiting(term, now_ms)) return .bound;
        const runs = @max(l.largest, sourceReserve(state));
        if (run_share.preCheck(self.defsRead(), ns, runs, .start)) |o| {
            const at = self.shareBound(o);
            if (state.share_hold.held(at, now_ms)) self.noteStartsHeld(what, .share, ns, workflow, shard.id, at);
            return .bound;
        }
        state.share_hold.clear();
        if (flying.runs > 0 and run_share.preCheck(self.defsRead(), ns, runs +| flying.runs, .start) != null) return .flying;
        return .no;
    }

    /// `boundHeld` for a trigger, remembered for `pageRoom`.
    fn triggerHeld(self: *WorkflowHandler, shard: *Shard, l: *const start_line.Line, trigger: *StreamTriggerState) AtBound {
        const waits = trigger.read_hold.waiting(shard.raft_node.current_term, self.triggerNowMs());
        const held: AtBound = if (waits) .bound else self.boundHeld(shard, l, "trigger", trigger, self.wall_clock_ms());
        trigger.at_bound = held == .bound;
        return held;
    }

    /// Its place kept, and looked at again once more has applied.
    fn waitForFlying(self: *WorkflowHandler, shard: *const Shard) Turn {
        self.lines_stopped = shard.raft_node.last_applied;
        return .kept;
    }

    /// A schedule fires its latest slot: it has no more until the next.
    fn scheduleTurn(self: *WorkflowHandler, shard: *Shard, l: *start_line.Line, s: *start_line.Source) Turn {
        const schedule = self.scheduleAt(s) orelse return .left;
        if (self.isDisabled(s.key)) return .left;
        const now_ms: i64 = @import("stdx").time.milliTimestamp();
        const term = shard.raft_node.current_term;
        const slot = slotToFire(schedule, term, now_ms) orelse return .left;
        switch (self.boundHeld(shard, l, "schedule", schedule, now_ms)) {
            .no => {},
            .flying => return self.waitForFlying(shard),
            .bound => return .kept,
        }
        if (self.atMostRuns(schedule, s.key)) return .left;
        self.startRunFromSchedule(shard, schedule, slot) catch |err| switch (err) {
            error.StartRate => {
                l.wait_ms = self.takeRateWait();
                return .rate;
            },
            error.Overloaded => return .full,
            error.NotLeader, error.WritesStopped, error.Halted => {
                if (!shard.quietHalted(err)) log.err("workflow {s}: its schedule's run not started: {s}", .{ schedule.workflow_name_owned, @errorName(err) });
                return .full;
            },
            else => {
                log.err("workflow {s}: its schedule's run not started: {s}", .{ schedule.workflow_name_owned, @errorName(err) });
                return .left;
            },
        };
        schedule.proposed_ms = slot;
        schedule.proposed_term = term;
        self.noteFlying(shard, l, 1, sourceReserve(schedule), historyReserve(schedule.workflow_name_owned.len));
        return .last;
    }

    /// A trigger starts up to `most` runs, a batch of events each, from its
    /// stream here or from the page the shard that owns it sent.
    fn triggerTurn(self: *WorkflowHandler, shard: *Shard, l: *start_line.Line, s: *start_line.Source, most: usize) Turn {
        const trigger = self.triggerAt(s) orelse return .left;
        if (self.isDisabled(s.key)) return .left;
        switch (self.triggerHeld(shard, l, trigger)) {
            .no => {},
            .flying => return self.waitForFlying(shard),
            // Its page is kept too: asked for again each time room came, it
            // would arrive after a trigger with its stream here took it.
            .bound => return .kept,
        }
        // No more starts than its namespace's runs and their history have
        // room for: the rest would be refused at apply, each an entry.
        const flying = l.inFlight();
        const reserve = sourceReserve(trigger);
        const history = historyReserve(trigger.workflow_name_owned.len);
        const runs_room = roomLeft(run_share.roomFor(self.defsRead(), trigger.ns, reserve, .start), flying.runs, reserve);
        const history_room = roomLeft(hq.roomFor(self.defsRead(), trigger.ns, history), flying.history, history);
        // Nor than it reads at a time: its turn comes round again.
        const starts = @max(@min(most, runs_room, history_room, READ_STARTS), 1);
        const limit = starts *| @max(@as(usize, trigger.batch_size), 1);
        // A namespace the trigger names that isn't known here yet reads as
        // empty.
        const stream_ns = if (trigger.stream_namespace_owned) |n| shard.namespaceId(n) else trigger.ns;
        const owner = streamOwner(shard, stream_ns, trigger.stream_name_owned);
        if (owner != shard.id) {
            if (trigger.page == null) {
                // Asked for with the others' once the pass is over
                // (`askPages`), though another took the room by then.
                s.pageless = self.line_pass;
                return .kept;
            }
            if (self.unread(shard, trigger)) |turn| return turn;
            return self.spendPage(shard, l, s.key, trigger, limit, starts);
        }
        if (self.unread(shard, trigger)) |turn| return turn;
        trigger.last_poll_ms = self.triggerNowMs();
        const sh = shard.stream_handler;
        const made = sh.madeAt(stream_ns, trigger.stream_name_owned) orelse return .left;
        if (!self.sameStream(s.key, trigger, stream_ns, made)) return self.droppedTurn(trigger);
        const cursor = self.readFrom(s.key, trigger, stream_ns, shard.raft_node.current_term);
        // One append may hold more than the turn: the next goes on inside it.
        const result = sh.readSomeIn(trigger.stream_name_owned, stream_ns, cursor, limit, .{
            .at = &trigger.read_at,
            // Whatever this turn takes: a trigger that waits for the disk
            // leaves its line until its next poll.
            .ahead = READ_STARTS *| @max(trigger.batch_size, 1),
        });
        defer result.deinit(sh.allocator);
        const took = self.takeRecords(shard, s.key, trigger, .{ .ns = stream_ns, .made = made, .name = trigger.stream_name_owned }, result.payloads, result.ids, result.last_id, starts);
        return self.turnOf(shard, l, trigger, took, result.more);
    }

    /// Why a trigger that could start reads nothing now, its place kept: the
    /// log might not take its batch, or this tick's parsing is done. Single
    /// events aren't parsed, so theirs go on.
    fn unread(self: *WorkflowHandler, shard: *const Shard, trigger: *const StreamTriggerState) ?Turn {
        if (trigger.batch_size <= 1) return null;
        if (!startFits(shard)) return self.waitForFlying(shard);
        if (self.parse_left > 0) return null;
        if (self.line_unparsed == null) self.line_unparsed = trigger.ns.int();
        return .kept;
    }

    /// Of `room` starts of `each` bytes, those left once `flying` bytes of
    /// starts in flight apply. No limit when `room` is null.
    fn roomLeft(room: ?u64, flying: u64, each: u64) usize {
        const n = room orelse return std.math.maxInt(usize);
        return @intCast(n -| (std.math.divCeil(u64, flying, @max(each, 1)) catch unreachable));
    }

    fn turnOf(self: *WorkflowHandler, shard: *Shard, l: *start_line.Line, trigger: *StreamTriggerState, took: Took, more: bool) Turn {
        trigger.dropped = false;
        if (took.starts > 0) self.noteFlying(shard, l, took.starts, took.starts *| sourceReserve(trigger), took.starts *| historyReserve(trigger.workflow_name_owned.len));
        return switch (took.stop) {
            .rate => {
                l.wait_ms = self.takeRateWait();
                return .rate;
            },
            .full => .full,
            .held => .kept,
            .most => .more,
            // Past events it couldn't read, with more behind: next pass.
            .none => if (more) (if (took.starts > 0) .more else .back) else (if (took.starts > 0) .last else .left),
        };
    }

    /// What it read doesn't go on from its cursor: read again next pass,
    /// once, then at its interval.
    fn droppedTurn(self: *WorkflowHandler, trigger: *StreamTriggerState) Turn {
        if (!trigger.dropped) {
            trigger.dropped = true;
            return .back;
        }
        trigger.dropped = false;
        trigger.last_poll_ms = self.triggerNowMs();
        return .left;
    }

    /// The shard that owns stream `name` in `ns`, as the dispatcher routes
    /// its appends.
    fn streamOwner(shard: *Shard, ns: NamespaceId, name: []const u8) u16 {
        return switch (shard.router.route(router.routeNsKey(ns, name))) {
            .local => shard.id,
            .shard => |t| t.shard_id,
        };
    }

    /// Whether a read of the stream made at `made` goes on from the
    /// trigger's cursor. The first read says which stream the cursor is in.
    /// A read of a stream made later (deleted and made again, which today
    /// numbers its appends afresh) starts the cursor over, and reads again
    /// from there. Stamps only rise, so a read of one made earlier comes
    /// from a replica that hasn't applied the remake yet: it is dropped,
    /// and the cursor stays.
    fn sameStream(self: *const WorkflowHandler, def_key: []const u8, trigger: *StreamTriggerState, ns: NamespaceId, made: u64) bool {
        self.seedMade(def_key, trigger, ns);
        const was = trigger.stream_made_ns orelse {
            trigger.stream_made_ns = made;
            return true;
        };
        if (made == was) return true;
        if (made < was) return false;
        trigger.stream_made_ns = made;
        trigger.proposed = null;
        trigger.last_poll_ms = NEVER_MS;
        return false;
    }

    /// The stream the logged place is in, when it is this trigger's stream
    /// in `ns`: its made stamp is the one reads are checked against, unless
    /// this node has seen it made since. After a restart, a stream made
    /// again while the node was down is then read from its start.
    fn seedMade(self: *const WorkflowHandler, def_key: []const u8, trigger: *StreamTriggerState, ns: NamespaceId) void {
        const per = runs_machine.perDefOf(self.defsRead(), def_key) orelse return;
        if (per.trig_ns != ns.int() or !std.mem.eql(u8, per.trig_stream, trigger.stream_name_owned)) return;
        if (trigger.stream_made_ns == null or trigger.stream_made_ns.? < per.trig_made) trigger.stream_made_ns = per.trig_made;
    }

    /// Long before any `triggerNowMs`: a trigger that never polled is due.
    /// A monotonic clock starts near 0, so 0 would be "just now" at boot.
    pub const NEVER_MS: i64 = std.math.minInt(i64) / 2;

    pub fn triggerNowMs(self: *const WorkflowHandler) i64 {
        return @intCast(self.mono_ms());
    }

    /// Most a trigger's read of another shard's stream waits for its page
    /// before it is asked again: the answer may have found an inbox full.
    pub const TRIGGER_READ_DEADLINE_MS: i64 = 5_000;

    /// The most starts' worth of events one read of a trigger's takes.
    const READ_STARTS: u32 = 10;

    /// What a page asked for counts for until it comes: no page is larger
    /// (`source_page.TRIGGER_PAGE_BYTES`), so the most below is never passed.
    pub const PAGE_BYTES: usize = source_page.TRIGGER_PAGE_BYTES;
    /// The most the shard's triggers keep in pages, those asked for too:
    /// none is asked for that there's no room to keep.
    pub const PAGES_MAX: usize = 4 << 20;

    /// A trigger's kept page, or what it asked for one, given back.
    fn releasePage(self: *WorkflowHandler, trigger: *StreamTriggerState) void {
        if (trigger.page) |p| self.allocator.free(p.items);
        trigger.page = null;
        self.page_bytes -= trigger.page_charge;
        trigger.page_charge = 0;
    }

    /// Room for one more page. At the most, it is taken from asks past their
    /// deadline, all of them once a pass, so a shard that stopped answering
    /// doesn't keep it from the others. Then one that can start now takes it
    /// from the pages of namespaces that can't and of triggers held at a
    /// bound: theirs are asked for again in time. Refused, it left none of
    /// those, nor does a pass of asks make one.
    fn pageRoom(self: *WorkflowHandler, can_start: bool, look: *PageLook) bool {
        if (self.page_bytes + PAGE_BYTES <= PAGES_MAX) return true;
        if (look.no_held) return false;
        if (self.asks_freed != self.line_pass) {
            self.asks_freed = self.line_pass;
            const now_ms = self.triggerNowMs();
            var tit = self.stream_triggers.valueIterator();
            while (tit.next()) |t| {
                if (t.read_seq == 0 or now_ms - t.read_sent_ms < TRIGGER_READ_DEADLINE_MS) continue;
                // Its page is no longer taken, should it come.
                t.read_seq = 0;
                self.releasePage(t);
            }
            if (self.page_bytes + PAGE_BYTES <= PAGES_MAX) return true;
        }
        if (!can_start) return false;
        var lit = self.lines.valueIterator();
        while (lit.next()) |l| {
            var src = l.first();
            while (src) |s| : (src = s.after()) {
                const t = self.triggerAt(s) orelse continue;
                if (t.page == null or !(l.cantStart() or t.at_bound)) continue;
                self.releasePage(t);
                if (self.page_bytes + PAGE_BYTES <= PAGES_MAX) return true;
            }
        }
        look.no_held = true;
        return false;
    }

    /// What one pass of asks found no more of, so it looks once for each.
    const PageLook = struct {
        /// Pages of triggers that can't start.
        no_held: bool = false,
        /// Namespaces with a page to spare (`firstPage`).
        no_spare: bool = false,
        /// Each goes over every namespace: small pages can take many for the
        /// room of one ask, so no more than there is room for asks.
        spare_looks: usize = 0,
    };

    /// Pages for the triggers in line whose streams other shards own, asked
    /// for while they wait, so a turn isn't spent on the round trip. One for
    /// each namespace, then round again: the room a page gives back goes to
    /// the namespace that waited longest for one, however many triggers the
    /// others have.
    fn askPages(self: *WorkflowHandler, shard: *Shard, all: []const u32) void {
        // `all` is by id, but begins anywhere.
        var first: usize = 0;
        for (all, 0..) |ns, i| if (ns -% self.page_from < all[first] -% self.page_from) {
            first = i;
        };
        for (all) |ns| {
            const l = self.lines.getPtr(ns).?;
            l.ask_next = if (shard.historyWait(.of(ns)) == null) l.first() else null;
            l.pages = null;
        }
        var refused: ?u32 = null;
        var look: PageLook = .{};
        var asked = true;
        while (asked) {
            asked = false;
            for (0..all.len) |k| {
                const ns = all[(first + k) % all.len];
                const l = self.lines.getPtr(ns).?;
                switch (self.askNext(shard, all, l, &look)) {
                    .none => {},
                    .asked => {
                        asked = true;
                        if (refused == null) self.page_from = ns +| 1;
                    },
                    .no_room => if (refused == null) {
                        refused = ns;
                    },
                }
            }
        }
        if (refused) |ns| self.page_from = ns;
    }

    /// Asks for the page of the next trigger in `l` that wants one, or says
    /// there's no room for it.
    fn askNext(self: *WorkflowHandler, shard: *Shard, all: []const u32, l: *start_line.Line, look: *PageLook) enum { none, asked, no_room } {
        while (l.ask_next) |s| {
            l.ask_next = s.after();
            const t = self.triggerAt(s) orelse continue;
            const now_ms = self.triggerNowMs();
            if (t.page != null or (t.read_seq != 0 and now_ms - t.read_sent_ms < TRIGGER_READ_DEADLINE_MS)) continue;
            const stream_ns = if (t.stream_namespace_owned) |n| shard.namespaceId(n) else t.ns;
            const owner = streamOwner(shard, stream_ns, t.stream_name_owned);
            if (owner == shard.id or self.isDisabled(s.key)) continue;
            const had_turn = s.pageless == self.line_pass;
            if (!had_turn and self.triggerHeld(shard, l, t) != .no) continue;
            if (l.askOf(owner, now_ms, TRIGGER_READ_DEADLINE_MS) != null) continue;
            // One of its own the deadline passed, whose page never came.
            t.read_seq = 0;
            self.releasePage(t);
            const can_start = had_turn or l.wait_ms == null;
            if (!self.pageRoom(can_start, look) and !(can_start and self.firstPage(all, l, now_ms, look))) {
                l.ask_next = null;
                return .no_room;
            }
            switch (self.askTrigger(shard, l, s, t, stream_ns, owner)) {
                .kept => {
                    if (l.pages) |*n| n.* += 1;
                    return .asked;
                },
                .left => self.settleTurn(l, s, .left),
                else => {},
            }
        }
        return .none;
    }

    /// Room for `l`'s one page, with none kept or asked for: from the
    /// namespace that keeps the most, if it keeps another. One asked for
    /// isn't that other: it may be long in coming, and taken each time, its
    /// only page would never be spent. Of those that keep as many, not the
    /// one served next. The page it loses is of the last in its line.
    fn firstPage(self: *WorkflowHandler, all: []const u32, l: *start_line.Line, now_ms: i64, look: *PageLook) bool {
        if (look.no_spare or self.pagesOf(l) > 0) return false;
        for (l.asks.items) |q| if (now_ms - q.sent_ms < TRIGGER_READ_DEADLINE_MS) return false;
        while (true) {
            var from: ?u32 = null;
            var most: usize = 0;
            if (look.spare_looks == PAGES_MAX / PAGE_BYTES) return false;
            look.spare_looks += 1;
            self.spare_looks += 1;
            for (all) |ns| {
                const o = self.lines.getPtr(ns).?;
                _ = self.pagesOf(o);
                if (o.kept < 2) continue;
                if (from) |f| if (o.kept < most or (o.kept == most and f != self.line_from)) continue;
                most = o.kept;
                from = ns;
            }
            const o = self.lines.getPtr(from orelse {
                look.no_spare = true;
                return false;
            }).?;
            var last: ?*StreamTriggerState = null;
            var src = o.first();
            while (src) |s| : (src = s.after()) if (self.triggerAt(s)) |t| {
                if (t.page != null) last = t;
            };
            self.releasePage(last.?);
            o.kept -= 1;
            o.pages.? -= 1;
            if (self.page_bytes + PAGE_BYTES <= PAGES_MAX) return true;
        }
    }

    /// The pages `l`'s triggers keep or have asked for, counted once a pass.
    fn pagesOf(self: *WorkflowHandler, l: *start_line.Line) usize {
        if (l.pages) |n| return n;
        var n: usize = 0;
        l.kept = 0;
        var src = l.first();
        while (src) |s| : (src = s.after()) if (self.triggerAt(s)) |t| {
            n += @intFromBool(t.page_charge > 0);
            l.kept += @intFromBool(t.page != null);
        };
        l.pages = n;
        return n;
    }

    /// A stream another shard owns: ask that shard for a page from the
    /// trigger's cursor (`READ_STARTS`), one at a time from each owner.
    /// It is kept when it comes (`takeTriggerPage`) and spent a turn at a
    /// time. `.kept` when it was asked, with room for the page seen to.
    fn askTrigger(self: *WorkflowHandler, shard: *Shard, l: *start_line.Line, s: *const start_line.Source, trigger: *StreamTriggerState, ns: NamespaceId, owner: u16) Turn {
        const raft = shard.raft_node;
        const now_ms = self.triggerNowMs();
        const mailboxes = shard.peer_mailboxes orelse return .left;
        const ns_name = trigger.stream_namespace_owned orelse shard.namespace_handler.table.nameOf(ns);
        if (owner >= mailboxes.len or ns_name == null) {
            trigger.last_poll_ms = now_ms;
            return .left;
        }
        l.asks.ensureUnusedCapacity(self.allocator, 1) catch return .back;
        const seq = trigger.next_read_seq + 1;
        // From the same made stamp the page is taken against.
        self.seedMade(s.key, trigger, ns);
        const from = self.readFrom(s.key, trigger, ns, raft.current_term);
        const bytes = (source_page.Read{
            .term = raft.current_term,
            .seq = seq,
            .kind = .stream,
            .asker = .trigger,
            .key = s.key,
            .namespace = ns_name.?,
            .source = trigger.stream_name_owned,
            .from_a = from.timestamp_ms,
            .from_b = from.sequence,
            .limit = @max(trigger.batch_size, 1) *| READ_STARTS,
        }).encode(shard.allocator) orelse return .back;
        if (!mailboxes[owner].inbox.send(.{ .tag = .source_read, .src_shard = @intCast(shard.id), .payload_len = @intCast(bytes.len), .payload_ptr = bytes.ptr })) {
            // A full inbox.
            shard.allocator.free(bytes);
            return .back;
        }
        l.asks.appendAssumeCapacity(.{ .owner = owner, .id = s.id, .sent_ms = now_ms });
        trigger.page_charge = PAGE_BYTES;
        self.page_bytes += PAGE_BYTES;
        trigger.last_poll_ms = now_ms;
        trigger.next_read_seq = seq;
        trigger.read_seq = seq;
        trigger.look_again = false;
        trigger.read_term = raft.current_term;
        trigger.read_ns = ns;
        trigger.read_sent_ms = now_ms;
        return .kept;
    }

    /// A page the owner of a trigger's stream sent, kept for its turns. Only
    /// if it answers that trigger's read in flight and the owner read the
    /// stream; one that couldn't says so, and the trigger looks again at its
    /// interval. Whether it goes on from the cursor is asked as it is spent.
    pub fn takeTriggerPage(self: *WorkflowHandler, shard: *Shard, page: source_page.Page) void {
        const trigger = self.stream_triggers.getPtr(page.key) orelse return;
        if (trigger.read_seq == 0 or trigger.read_seq != page.seq or trigger.read_term != page.term) return;
        trigger.read_seq = 0;
        self.releasePage(trigger);
        const l = self.lines.getPtr(trigger.ns.int()) orelse return;
        const s = l.find(trigger.line_id) orelse return;
        l.forgetAsk(s.id);
        const raft = shard.raft_node;
        if (raft.role != .leader or raft.current_term != page.term) return;
        if (page.kind != .stream or page.status != .ok) return self.settleTurn(l, s, .left);
        // The stream it read is the one the trigger reads now.
        if (page.ns != trigger.read_ns.int() or !std.mem.eql(u8, page.source, trigger.stream_name_owned)) return self.settleTurn(l, s, self.droppedTurn(trigger));
        // Out of memory: asked again.
        std.debug.assert(page.items.len <= PAGE_BYTES);
        const items = self.allocator.dupe(u8, page.items) catch return;
        trigger.page = .{
            .items = items,
            .left = page.count,
            .mark = .{ .timestamp_ms = page.from_a, .sequence = page.from_b },
            .last = .{ .timestamp_ms = page.last_a, .sequence = page.last_b },
            .more = page.more,
            .ns = trigger.read_ns,
            .made = page.made_ns,
        };
        trigger.page_charge = items.len;
        self.page_bytes += items.len;
    }

    /// Up to `limit` more events of the trigger's kept page. It goes on only
    /// from the trigger's cursor, in the stream as it was made: a start
    /// refused at apply moves the one, a stream made again the other, and
    /// the page is then dropped. A stream deleted since still starts what is
    /// left of the page: its owner is asked only for the next.
    fn spendPage(self: *WorkflowHandler, shard: *Shard, l: *start_line.Line, def_key: []const u8, trigger: *StreamTriggerState, limit: usize, starts: usize) Turn {
        const p = &trigger.page.?;
        const from = self.readFrom(def_key, trigger, p.ns, shard.raft_node.current_term);
        if (!from.eql(p.mark) or !self.sameStream(def_key, trigger, p.ns, p.made)) {
            self.releasePage(trigger);
            return self.droppedTurn(trigger);
        }
        const n: usize = @min(limit, p.left);
        const payloads = self.allocator.alloc([]const u8, n) catch return .back;
        defer self.allocator.free(payloads);
        const ids = self.allocator.alloc(StreamID, n) catch return .back;
        defer self.allocator.free(ids);
        const ends = self.allocator.alloc(usize, n) catch return .back;
        defer self.allocator.free(ends);
        var records: source_page.Records = .{ .buf = p.items, .at = p.at };
        for (payloads, ids, ends) |*payload, *id, *end| {
            const r = records.next() orelse {
                self.releasePage(trigger);
                return self.droppedTurn(trigger);
            };
            payload.* = r.payload;
            id.* = .{ .timestamp_ms = r.ms, .sequence = r.seq };
            end.* = records.at;
        }
        const whole = n == p.left;
        const took = self.takeRecords(shard, def_key, trigger, .{ .ns = p.ns, .made = p.made, .name = trigger.stream_name_owned }, payloads, ids, if (whole) p.last else ids[n - 1], starts);
        if (whole and took.stop == .none) {
            const more = p.more or trigger.look_again;
            self.releasePage(trigger);
            if (more) self.page_wanted = true;
            return self.turnOf(shard, l, trigger, took, more);
        }
        if (took.events > 0) {
            p.left -= @intCast(took.events);
            p.at = ends[took.events - 1];
            p.mark = ids[took.events - 1];
        }
        return self.turnOf(shard, l, trigger, took, true);
    }

    const TriggerStart = enum {
        started,
        /// Its entry can't hold these events, now or later.
        unfit,
        rate,
        full,
        /// Its trigger waits before the next (`holdReads`).
        held,
    };

    /// What a read of a trigger's events came to: the runs started, how many
    /// events its cursor is past, and what stopped it.
    const Took = struct { starts: usize = 0, events: usize = 0, stop: enum { none, most, rate, full, held } = .none };

    /// The longest input a trigger's event may make: the longest a page from
    /// another shard carries whole.
    pub const EVENT_LIMIT: usize = source_page.TRIGGER_EVENT_MAX - 1;

    /// Where a trigger's batch of several events ends: its run can still
    /// pass its whole input to a step (`callStep`), whatever the names.
    pub const BATCH_BYTES: usize = MAX_LOGGED_CALL - (ae.Call.min_size + 2 * ae.MAX_RUN_ID + MAX_WORKFLOW_NAME_LEN +
        parser.MAX_NAME + @max(ae.MAX_ACTION_NAME, MAX_WORKFLOW_NAME_LEN) + parser.MAX_VERSION);

    comptime {
        // Any one event a stream takes starts a run by itself, or as an array
        // of one if it is JSON: an append is an entry with its own fields, a
        // name, its partition and a batch's. As a string in an array it may
        // take up to six times its bytes, and then be too large.
        const most = limits.MAX_PERSIST_PAYLOAD - limits.COMMAND_PREFIX_SIZE - 1 - 4 - 4 - 4 - 2;
        std.debug.assert(most + "[]".len <= EVENT_LIMIT and EVENT_LIMIT <= ae.MAX_INPUT);
    }

    /// Events in a row whose start can't hold them.
    const Unfit = struct {
        first: StreamID,
        last: StreamID,
        events: usize = 0,
        /// The most bytes one takes as an input.
        largest: usize = 0,

        fn add(u: *Unfit, id: StreamID, bytes: usize) void {
            if (u.events == 0) u.first = id;
            u.last = id;
            u.events += 1;
            u.largest = @max(u.largest, bytes);
        }
    };

    /// Starts the runs for events read from the trigger's cursor through
    /// `last`, `most` at most, and moves this leader's read position there
    /// (`proposed`). A read that found no events but reached past appends it
    /// couldn't read moves the cursor past them, so the trigger doesn't
    /// stall. Stopped partway it reads on from the last start proposed:
    /// those before it aren't proposed again, each spending a token.
    ///
    /// One run an event, or one a batch of them as a JSON array: up to
    /// `batch_size`, ended sooner by its bytes or by an event no start can
    /// hold. A stretch of those is one failed run, which says so. Once the
    /// tick's parsing is done (`parse_left`) what it has so far goes, whether
    /// a batch or a stretch, so none of it is parsed again.
    fn takeRecords(self: *WorkflowHandler, shard: *Shard, def_key: []const u8, trigger: *StreamTriggerState, read: ReadStream, payloads: []const []const u8, ids: []const StreamID, last: StreamID, most: usize) Took {
        const term = shard.raft_node.current_term;
        var chain = self.chainFrom(def_key, trigger, read.ns, read.made, term);
        var took: Took = .{};
        const batch: usize = @max(@as(usize, trigger.batch_size), 1);
        var array: event_batch.Batch = .{};
        defer array.deinit(self.allocator);
        // The one looked at last, when it isn't in a run yet: looked at once.
        var next: ?event_batch.Element = null;
        var i: usize = 0;
        events: while (i < payloads.len) {
            if (took.starts == most or (batch > 1 and next == null and self.parse_left == 0)) {
                took.stop = .most;
                break;
            }
            var end = i;
            var unfit: Unfit = .{ .first = ids[i], .last = ids[i] };
            array.clear();
            while (end < payloads.len) : (end += 1) {
                if (batch == 1) {
                    if (payloads[end].len <= EVENT_LIMIT) break;
                    unfit.add(ids[end], payloads[end].len);
                    continue;
                }
                if (array.events == batch) break;
                const e = next orelse blk: {
                    if (end > i and self.parse_left == 0) break;
                    // No element is shorter than its event: one that can't go
                    // in isn't parsed for that.
                    if (array.events > 0 and array.text().len + 1 + payloads[end].len > BATCH_BYTES) break;
                    self.parse_left -|= @max(payloads[end].len, 1);
                    break :blk event_batch.Element.of(self.allocator, payloads[end]) catch |err| {
                        // Nothing is known of the event: it is read again.
                        self.holdReads(shard, trigger, err);
                        took.stop = .held;
                        break :events;
                    };
                };
                next = e;
                if (e.alone() > EVENT_LIMIT) {
                    if (array.events > 0) break;
                    unfit.add(ids[end], e.alone());
                } else {
                    if (unfit.events > 0) break;
                    if (array.events > 0 and array.with(e) > BATCH_BYTES) break;
                    array.add(self.allocator, e) catch |err| {
                        self.holdReads(shard, trigger, err);
                        took.stop = .held;
                        break :events;
                    };
                }
                next = null;
            }
            var what: Starts = if (unfit.events > 0)
                .{ .unfit = unfit }
            else if (batch == 1) blk: {
                end = i + 1;
                break :blk .{ .input = payloads[i] };
            } else .{ .input = array.text() };
            var got = self.startRunFromTrigger(shard, trigger, read, what, ids[end - 1], &chain);
            // Its entry can't hold them after all: that is said too.
            if (got == .unfit and what == .input) {
                what = .{ .unfit = .{ .first = ids[i], .last = ids[end - 1], .events = end - i, .largest = what.input.len } };
                got = self.startRunFromTrigger(shard, trigger, read, what, ids[end - 1], &chain);
            }
            switch (got) {
                .started => {
                    took.starts += 1;
                    took.events = end;
                    trigger.read_hold.reset(term);
                },
                .rate => took.stop = .rate,
                .full => took.stop = .full,
                .held => took.stop = .held,
                .unfit => {
                    self.holdReads(shard, trigger, error.PayloadTooLarge);
                    took.stop = .held;
                },
            }
            if (took.stop != .none) break;
            i = end;
        }
        if (took.stop == .none) {
            took.events = payloads.len;
            trigger.proposed = .{ .at = last, .term = term, .chain = chain };
        } else if (took.starts > 0) trigger.proposed = .{ .at = chain, .term = term, .chain = chain };
        return took;
    }

    /// A start failed for no fault of its events': the trigger waits, and
    /// reads them again.
    fn holdReads(self: *WorkflowHandler, shard: *Shard, trigger: *StreamTriggerState, err: anyerror) void {
        if (shard.metrics_registry) |m| m.workflow.recordTriggerHeld(if (err == error.OutOfMemory) .memory else .other);
        if (trigger.read_hold.failed(shard.raft_node.current_term, self.triggerNowMs()))
            log.err("workflow {s} (namespace {d}): its trigger's run not started: {s}; its events wait and are read again", .{ trigger.workflow_name_owned, trigger.ns.int(), @errorName(err) });
    }

    /// What a trigger's start is made from: its run's input, or the events
    /// that can't be one.
    const Starts = union(enum) { input: []const u8, unfit: Unfit };

    /// Why a failed run's events didn't start one. It names no byte of them.
    fn unfitReason(buf: *[runs_machine.MAX_START_REASON]u8, trigger: *const StreamTriggerState, u: Unfit) []const u8 {
        var w: std.Io.Writer = .fixed(buf);
        w.print("events too large for a run's input: {d} from {d}-{d} to {d}-{d} of stream \"{s}\"", .{ u.events, u.first.timestamp_ms, u.first.sequence, u.last.timestamp_ms, u.last.sequence, trigger.stream_name_owned }) catch unreachable;
        if (trigger.stream_namespace_owned) |n| w.print(" in namespace \"{s}\"", .{n}) catch unreachable;
        w.print(", the largest {d} bytes, at most {d} fit", .{ u.largest, EVENT_LIMIT }) catch unreachable;
        return w.buffered();
    }

    /// Start a workflow run programmatically from a stream trigger event.
    /// A trigger-started run says the stream it read and the event it came
    /// from (a batch's last): its apply moves the trigger's logged place
    /// there, so a restart or a new leader neither re-runs consumed events
    /// nor skips unconsumed ones. Its idempotency key
    /// ("_trigger:<ns>:<made>:<stream>@<ts>:<seq>") makes the same event,
    /// read again, the same run.
    fn startRunFromTrigger(
        self: *WorkflowHandler,
        shard: *Shard,
        trigger: *StreamTriggerState,
        read: ReadStream,
        what: Starts,
        event_id: StreamID,
        chain: *StreamID,
    ) TriggerStart {
        // Generate run ID with the definition's slot in its bits
        var run_id_buf: [run_id_mod.MAX_ID_LEN]u8 = undefined;
        const slot = router.nsKeySlot(trigger.ns, trigger.workflow_name_owned);
        const run_id_str = shard.run_id_gen.next(.workflow, slot, shard.raft_node.current_term, &run_id_buf);

        var idem_buf: [runs_machine.MAX_TRIGGER_KEY]u8 = undefined;
        // A stream's name is bounded where the trigger is defined.
        const idem = std.fmt.bufPrint(&idem_buf, "_trigger:{d}:{d}:{s}@{d}:{d}", .{ read.ns.int(), read.made, read.name, event_id.timestamp_ms, event_id.sequence }) catch return .unfit;
        var start: runs_machine.Start = .{
            .workflow = trigger.workflow_name_owned,
            .version = "latest",
            .status = .running,
            .event = "trigger_started",
            .idem = idem,
            .trigger = .{ .ns = read.ns.int(), .made = read.made, .stream = read.name, .ts = event_id.timestamp_ms, .seq = event_id.sequence, .after_ts = chain.timestamp_ms, .after_seq = chain.sequence },
            .input = "{}",
        };
        var reason_buf: [runs_machine.MAX_START_REASON]u8 = undefined;
        switch (what) {
            .input => |input| start.input = input,
            .unfit => |u| {
                start.status = .failed;
                start.reason = unfitReason(&reason_buf, trigger, u);
            },
        }

        _ = self.proposeRun(shard, trigger.ns, run_id_str, start) catch |err| {
            switch (err) {
                error.StartRate => return .rate,
                // The log full for now, this node not leading or not
                // writing: read again as soon as that ends.
                error.Overloaded, error.NotLeader, error.WritesStopped, error.Halted => {
                    if (!shard.quietHalted(err)) log.err("workflow {s}: run {s} not started: {s}", .{ trigger.workflow_name_owned, run_id_str, @errorName(err) });
                    return .full;
                },
                // Only what fails for these events every time.
                error.PayloadTooLarge, error.KeyTooLarge => return .unfit,
                // Anything else can pass, or is a fault here: no event is
                // skipped for it.
                else => {
                    self.holdReads(shard, trigger, err);
                    return .held;
                },
            }
        };
        chain.* = event_id;
        return .started;
    }

    // ── Plan Health Helpers ─────────────────────────────────────────────

    /// The health record kept under `key` (`healthKey`), made if there is
    /// none; null when out of memory.
    fn healthAt(self: *WorkflowHandler, key: []const u8) ?*plan_types.ExecutorHealth {
        const got = self.plan_health.getOrPut(key) catch return null;
        if (got.found_existing) return got.value_ptr;
        const owned = self.allocator.dupe(u8, key) catch {
            self.plan_health.removeByPtr(got.key_ptr);
            return null;
        };
        got.key_ptr.* = owned;
        got.value_ptr.* = plan_types.ExecutorHealth.initWithName(&.{});
        return got.value_ptr;
    }

    /// A plan executor's health record, if a logged step made one: none is
    /// a closed breaker and full health.
    fn healthOf(self: *WorkflowHandler, ns: NamespaceId, workflow: []const u8, plan_name: []const u8, executor_name: []const u8) ?*const plan_types.ExecutorHealth {
        const key = healthKey(self.allocator, ns, workflow, plan_name, executor_name) catch return null;
        defer self.allocator.free(key);
        return self.plan_health.getPtr(key);
    }

    /// What an executor's breaker admits now: its logged health, with what
    /// `run`'s decision has staged for it so far. Out of memory it admits:
    /// the breaker spares a failing executor calls, and a call it lets
    /// through only fails.
    fn admitsNow(self: *WorkflowHandler, run: *const RunRecord, ns: NamespaceId, plan_name: []const u8, executor_name: []const u8, cfg: plan_types.CircuitBreakerConfig) plan_types.ExecutorHealth.Admit {
        const key = healthKey(self.passAllocator(), ns, run.workflow_name_owned, plan_name, executor_name) catch return .yes;
        defer self.allocator.free(key);
        var health: plan_types.ExecutorHealth = if (self.plan_health.get(key)) |h| h else .initWithName(&.{});
        for (run.plan_effects.items) |e| if (std.mem.eql(u8, e.key, key)) applyEffect(&health, e);
        return health.admits(cfg, breakerNowMs());
    }

    /// An executor's call ended: counted, and its breaker moved, once the
    /// step that takes the result logs.
    fn stageResult(self: *WorkflowHandler, run: *RunRecord, ns: NamespaceId, plan_name: []const u8, executor: definition.ExecutorConfig, success: bool) void {
        self.stagePlanEffect(run, ns, plan_name, executor.name, .{ .result = .{ .success = success, .breaker = executor.breaker } });
    }

    /// Sort executor indices by health score (descending). Used by health-weighted
    /// selection to try the healthiest executor first.
    fn sortExecutorsByHealth(
        self: *WorkflowHandler,
        order: []u8,
        plan: definition.InlinePlan,
        ns: NamespaceId,
        workflow: []const u8,
    ) void {
        // Insertion sort — max 32 executors, O(n²) is fine
        var i: usize = 1;
        while (i < order.len) : (i += 1) {
            var j = i;
            while (j > 0) {
                const a_score = self.getExecutorHealthScore(ns, workflow, plan.name, plan.executors[order[j]].name);
                const b_score = self.getExecutorHealthScore(ns, workflow, plan.name, plan.executors[order[j - 1]].name);
                if (a_score > b_score) {
                    const tmp = order[j];
                    order[j] = order[j - 1];
                    order[j - 1] = tmp;
                    j -= 1;
                } else break;
            }
        }
    }

    /// Return the health score for a plan executor (0.0–1.0).
    /// Returns 1.0 if no health data exists (assume healthy).
    fn getExecutorHealthScore(
        self: *WorkflowHandler,
        ns: NamespaceId,
        workflow: []const u8,
        plan_name: []const u8,
        executor_name: []const u8,
    ) f64 {
        const key = healthKey(self.passAllocator(), ns, workflow, plan_name, executor_name) catch return 1.0;
        defer self.allocator.free(key);
        if (self.plan_health.get(key)) |health| {
            return health.healthScore();
        }
        return 1.0;
    }

    // ── Helpers ─────────────────────────────────────────────────────────

    /// The run id a start's value chooses, if it chooses one and reads that
    /// far: `[ver_len:u16][ver][has_idem:u8][key_len:u16]?[key]?[has_rid:u8][rid_len:u16]?[rid]?`.
    /// `handleStart` reads the whole value and refuses a malformed one.
    pub fn startChosenRunId(value: []const u8) ?[]const u8 {
        var off: usize = 0;
        if (value.len < 2) return null;
        off += 2 + std.mem.readInt(u16, value[0..2], .little);
        if (off >= value.len) return null;
        const has_idem = value[off];
        off += 1;
        if (has_idem == 1) {
            if (off + 2 > value.len) return null;
            off += 2 + std.mem.readInt(u16, value[off..][0..2], .little);
        }
        if (off >= value.len or value[off] != 1) return null;
        off += 1;
        if (off + 2 > value.len) return null;
        const len = std.mem.readInt(u16, value[off..][0..2], .little);
        off += 2;
        if (off + len > value.len or len == 0) return null;
        return value[off .. off + len];
    }

    /// Whether this shard holds run `run_id` in namespace `ns`.
    pub fn holdsRun(self: *const WorkflowHandler, ns: NamespaceId, run_id: []const u8) bool {
        // A run's start entry holds a key of at most `MAX_START_KEY` bytes,
        // so a longer id is no run's.
        var buf: [MAX_START_KEY]u8 = undefined;
        if (KEY_PREFIX + run_id.len > buf.len) return false;
        return self.appliedRun(writeKey(&buf, ns, run_id)) != null;
    }

    /// A key for the maps (`writeKey`), allocated; null when out of memory.
    pub fn nsKey(self: *WorkflowHandler, ns: NamespaceId, name: []const u8) ?[]const u8 {
        const buf = self.passAllocator().alloc(u8, KEY_PREFIX + name.len) catch return null;
        return writeKey(buf, ns, name);
    }

    /// The key a plan executor's health is kept under: each name
    /// length-prefixed, so no byte in one can make two executors' keys meet.
    fn healthKey(allocator: Allocator, ns: NamespaceId, workflow: []const u8, plan_name: []const u8, executor_name: []const u8) ![]u8 {
        return std.fmt.allocPrint(allocator, "{s}{d}:{s}{d}:{s}{s}", .{ &ns.bytes(), workflow.len, workflow, plan_name.len, plan_name, executor_name });
    }

    fn addHistoryEvent(self: *WorkflowHandler, run: *RunRecord, event_type: []const u8, detail: []const u8, timestamp_ms: i64) void {
        const owned_type = self.passAllocator().dupe(u8, event_type) catch return;
        const owned_detail = self.passAllocator().dupe(u8, detail) catch {
            self.allocator.free(owned_type);
            return;
        };
        run.history.append(self.passAllocator(), .{
            .event_type_owned = owned_type,
            .detail_owned = owned_detail,
            .timestamp_ms = timestamp_ms,
        }) catch {
            self.allocator.free(owned_type);
            self.allocator.free(owned_detail);
        };
    }

    // ── UAL Persistence ────────────────────────────────────────────────

    /// Persist a workflow_create entry to the UAL so the definition survives
    /// restart, keyed as the definitions map keys it.
    fn proposeCreate(self: *WorkflowHandler, shard: *Shard, ns: NamespaceId, name: []const u8, yaml: []const u8, flags: u16) !persistence_mod.ProposeResult {
        _ = self;
        var key_buf: [MAX_START_KEY]u8 = undefined;
        if (KEY_PREFIX + name.len > key_buf.len) return error.KeyTooLarge;
        return persistence_mod.proposeEntryIn(shard, .workflow_create, flags, ns, writeKey(&key_buf, ns, name), yaml);
    }

    comptime {
        // A schedule's start fits with the longest input it may give: beside
        // the names, the version and the event `startRunFromSchedule` gives
        // it, and its key (a namespace, the name and a time).
        const rest = 2 + MAX_WORKFLOW_NAME_LEN + 2 + "latest".len + 1 + 2 + "schedule_started".len + 2 + MAX_SCHEDULE_KEY + 1 + 1 + start_rate.ENCODED_LEN + 2;
        std.debug.assert(rest + parser.MAX_SCHEDULE_INPUT <= runs_machine.MAX_START_VALUE);
    }

    /// Start a run for a producer (a schedule, a trigger, a parent run):
    /// the start is proposed and the tick takes its first step once it
    /// applies, as for a client's. Returns the start's log index.
    ///
    /// Start entry, keyed as the runs map keys the run.
    /// Value: [wf_name_len:u16][wf_name][ver_len:u16][ver][status:u8][created_at_ms:i64]
    ///   [event_len:u16][event_type][idem_len:u16][idempotency_key][input...]
    /// The event type is the run's first history event (manual, schedule,
    /// trigger or child start); search tags are derived by the applier.
    fn proposeStart(
        self: *WorkflowHandler,
        shard: *Shard,
        ns: NamespaceId,
        run_id: []const u8,
        wf_name: []const u8,
        version: []const u8,
        input: []const u8,
        idempotency_key: ?[]const u8,
        event_type: []const u8,
        trigger: ?runs_machine.TriggerAt,
    ) !persistence_mod.ProposeResult {
        return self.proposeRun(shard, ns, run_id, .{ .workflow = wf_name, .version = version, .status = .running, .event = event_type, .idem = idempotency_key, .trigger = trigger, .input = input });
    }

    /// `proposeStart` for a start as given, but for its rate. A trigger's may
    /// hold any one event of its stream, so more than others'.
    fn proposeRun(self: *WorkflowHandler, shard: *Shard, ns: NamespaceId, run_id: []const u8, given: runs_machine.Start) !persistence_mod.ProposeResult {
        // Every replica halts on a trigger's place in another's start.
        if ((given.trigger != null) != std.mem.eql(u8, given.event, "trigger_started")) return error.NotATriggersStart;
        // A run makes history from its start: held while this shard's
        // history lane is past its cap, and the namespace past its share.
        if (shard.historyWait(ns) != null) return error.Overloaded;
        var ns_key_buf: [MAX_START_KEY]u8 = undefined;
        if (KEY_PREFIX + run_id.len > ns_key_buf.len) return error.KeyTooLarge;
        const ns_key = writeKey(&ns_key_buf, ns, run_id);
        // The rate last, so a start held for anything else spends nothing.
        // A start that isn't logged gives its tokens back.
        var rate_buf: [start_rate.ENCODED_LEN]u8 = undefined;
        const rate = try self.takeStart(shard, ns, &rate_buf);
        errdefer self.untakeStart(ns);
        // The run is created at the entry's stamp, by the applier.
        var start = given;
        start.rate = rate;
        // A safe build fills a buffer as it is made, so one for the largest
        // start is made only for a start that needs it.
        var small: [1024]u8 = undefined;
        if (start.encode(&small)) |value| return persistence_mod.proposeEntryIn(shard, .workflow_start, entry_mod.Flags.NONE, ns, ns_key, value);
        if (start.trigger != null) {
            const size = start.size();
            if (size > runs_machine.MAX_TRIGGER_START or start.input.len > ae.MAX_INPUT) return error.PayloadTooLarge;
            const buf = try self.allocator.alloc(u8, size);
            defer self.allocator.free(buf);
            return persistence_mod.proposeLargeIn(shard, .workflow_start, entry_mod.Flags.NONE, ns, ns_key, start.encode(buf).?);
        }
        var large: [runs_machine.MAX_START_VALUE]u8 = undefined;
        const value = start.encode(&large) orelse return error.PayloadTooLarge;
        return persistence_mod.proposeEntryIn(shard, .workflow_start, entry_mod.Flags.NONE, ns, ns_key, value);
    }

    /// The rate's state for `term`: the shard's bucket empty from now, and
    /// every namespace's seeded again on its first start. 0 clears it.
    /// Once a term: a second call would empty a bucket its starts already
    /// took from.
    pub fn rateBegin(self: *WorkflowHandler, term: u64) void {
        self.rate_term = term;
        self.rate_ready_ms = self.triggerNowMs();
        self.rate_shard = start_rate.Shard.init(self.rate_ready_ms);
        self.rate_ns.clearRetainingCapacity();
        self.clearLines();
        self.rate_wait_ms = null;
        self.rate_wake_ms = null;
    }

    /// One start for `ns` on this shard, by its namespace's and the shard's
    /// start rate: the namespace's bucket as the start leaves it, for its
    /// entry to carry; or `error.StartRate`, its wait in `rate_wait_ms`.
    fn takeStart(self: *WorkflowHandler, shard: *Shard, ns: NamespaceId, buf: *[start_rate.ENCODED_LEN]u8) error{ StartRate, NotLeader, OutOfMemory }![]const u8 {
        if (!shard.raft_node.leaderReady()) return error.NotLeader;
        if (@import("builtin").is_test and self.test_start_rate_off) return start_rate.encode(0, buf);
        // A term this leader's caches haven't begun yet: it is ready now.
        if (self.rate_term != shard.raft_node.current_term) self.rateBegin(shard.raft_node.current_term);
        const now = self.triggerNowMs();
        const got = try self.rate_ns.getOrPut(self.allocator, ns.int());
        if (!got.found_existing) got.value_ptr.* = .{ .bucket = self.seedBucket(ns, now) };
        switch (start_rate.decide(&self.rate_shard, got.value_ptr, now, self.start_limits)) {
            .take => |tokens| return start_rate.encode(tokens, buf),
            .wait => |w| {
                self.rate_wait_ms = w.at;
                self.rate_wait_by = w.by;
                if (w.by != .namespace) self.line_shard_held = true;
                return error.StartRate;
            },
        }
    }

    /// A start `takeStart` admitted that wasn't logged.
    fn untakeStart(self: *WorkflowHandler, ns: NamespaceId) void {
        const b = self.rate_ns.getPtr(ns.int()) orelse return;
        start_rate.undo(&self.rate_shard, b, self.start_limits);
    }

    /// `ns`'s bucket as this leader first decides from it. Its logged row
    /// refills from when this leader became ready, not from now: at least
    /// that long has passed since its last start was decided. With no row,
    /// a namespace's first starts on this shard, it holds its burst: a burst
    /// of them still passes the shard's bucket, so many new namespaces at
    /// once take no more than the shard allows. A row this version can't
    /// read holds none.
    fn seedBucket(self: *WorkflowHandler, ns: NamespaceId, now: i64) start_rate.Bucket {
        const row = runs_machine.startRateOf(self.defsRead(), ns) orelse return .{ .tokens_milli = self.start_limits.burst *| start_rate.START, .since_ms = now };
        const tokens = start_rate.decode(row) orelse {
            log.warn("namespace {d}: its start bucket on this shard can't be read; it starts empty", .{ns.int()});
            return .{ .tokens_milli = 0, .since_ms = now };
        };
        return .{ .tokens_milli = tokens, .since_ms = self.rate_ready_ms };
    }

    /// The wait `takeStart` last held a start for, taken.
    fn takeRateWait(self: *WorkflowHandler) ?i64 {
        defer self.rate_wait_ms = null;
        return self.rate_wait_ms;
    }

    const RateRoom = union(enum) { starts: usize, wait_until: i64 };

    /// Starts `ns` may make here now, one after another, from 1 to `most`
    /// (the starts the caller has room for); or, when its next start wouldn't
    /// pass, when to ask again. Decided on copies, so asking takes nothing,
    /// and each pass sees contention that has since lifted.
    fn rateRoom(self: *WorkflowHandler, shard: *Shard, ns: NamespaceId, most: usize) RateRoom {
        if (@import("builtin").is_test and self.test_start_rate_off) return .{ .starts = std.math.maxInt(usize) };
        // A term not begun yet: its first start begins it.
        if (self.rate_term != shard.raft_node.current_term) return .{ .starts = 1 };
        const l = self.start_limits;
        const now = self.triggerNowMs();
        var sh = self.rate_shard;
        const known = self.rate_ns.get(ns.int());
        var nb: start_rate.Ns = known orelse .{ .bucket = self.seedBucket(ns, now) };
        switch (start_rate.decide(&sh, &nb, now, l)) {
            .take => {},
            // A namespace with no bucket yet is seeded again on each ask, so
            // one seeded empty would never pass here: its start, held, sets
            // the wait.
            .wait => |w| {
                if (known == null) return .{ .starts = 1 };
                // Held by the shard, it may go sooner than the wait says:
                // once the window turns, its first start needs one token. By
                // its own bucket it can't, and would wake for nothing.
                if (w.by == .namespace) return .{ .wait_until = w.at };
                self.line_shard_held = true;
                const rate = @max(l.shard_rate, 1);
                const token = start_rate.Bucket.dueAt(sh.bucket.at(now, rate, l.shard_burst), start_rate.START, now, rate);
                return .{ .wait_until = @min(w.at, @max(token, sh.window_ms + start_rate.WINDOW_MS)) };
            },
        }
        var n: usize = 1;
        while (n < most and start_rate.decide(&sh, &nb, now, l) == .take) n += 1;
        return .{ .starts = n };
    }

    const MARKER_EVENT = "history_trimmed";

    /// A cancel reason goes into the run's history and its completion record.
    const MAX_CANCEL_REASON: usize = runs_machine.MAX_COMPLETE_DETAIL;

    /// The most a workflow_complete value for `run_ns_key` may hold: a log
    /// entry less its command header and key.
    fn completionLimit(run_ns_key: []const u8) usize {
        return persistence_mod.MAX_PERSIST_PAYLOAD - entry_mod.COMMAND_PREFIX_SIZE - run_ns_key.len;
    }

    /// A workflow entry applied on this handler's store, through the
    /// machine that owns it, then what follows it, as a shard's applier
    /// runs them: for tests, and a handler built without a shard. A create
    /// is answered with the definition's name; a start with whether it
    /// created its run (u8) and the run's id.
    pub fn replayEntry(self: *WorkflowHandler, entry: *const entry_mod.Entry, out: *Result) persistence_mod.ApplyError!void {
        const etype = std.enums.fromInt(entry_mod.EntryType, entry.header.entry_type) orelse return error.Halt;
        const m: *const contract_machine.Machine = switch (etype) {
            .workflow_create, .workflow_enabled => &defs_machine.machine,
            .workflow_start, .workflow_step, .workflow_signal, .workflow_complete, .workflow_run_delete, .workflow_runs_delete, .child_start, .child_refuse, .step_call_retry, .step_call_clear, .call_reply, .call_done => &runs_machine.machine,
            else => return error.Halt,
        };
        try contract_machine.applyEntry(m, self.defsRead().store, &self.def_scratch, entry, out);
        self.entryApplied(entry, out, null);
    }

    // ── Definitions ─────────────────────────────────────────────────────

    pub fn defsRead(self: *const WorkflowHandler) contract_view.ReadView {
        return .{ .store = self.store orelse @constCast(&self.own_store) };
    }

    /// The definition `def_key` names, as the store holds it, or null.
    pub fn defOf(self: *const WorkflowHandler, def_key: []const u8) ?DefinitionRecord {
        const d = defs_machine.get(self.defsRead(), def_key) orelse return null;
        return .{
            .name = d.name,
            .version = d.version,
            .yaml = d.yaml,
            .created_at_ms = d.created_at_ms,
            .created_index = d.created_index,
            .idempotency = std.enums.fromInt(definition.IdempotencyMode, d.idempotency) orelse .none,
            .own_namespace = d.own_namespace != 0,
            .enabled = d.enabled != 0,
            .anchor_ms = d.anchor_ms,
        };
    }

    pub fn isDisabled(self: *const WorkflowHandler, def_key: []const u8) bool {
        const d = self.defOf(def_key) orelse return false;
        return !d.enabled;
    }

    /// For tests: a committed create of `ns_key`'s workflow, stamped
    /// `created_at_ms`, applied as a shard applies one.
    pub fn replayCreate(self: *WorkflowHandler, ns_key: []const u8, yaml: []const u8, created_at_ms: i64, flags: u16, out: *Result) persistence_mod.ApplyError!void {
        return self.applyDirect(.workflow_create, flags, ns_key, yaml, created_at_ms, out);
    }

    /// For tests: a committed enable (1) or disable (0), as `replayCreate`.
    pub fn replayEnabled(self: *WorkflowHandler, ns_key: []const u8, value: []const u8, stamp_ms: i64, out: *Result) persistence_mod.ApplyError!void {
        return self.applyDirect(.workflow_enabled, 0, ns_key, value, stamp_ms, out);
    }

    fn applyDirect(self: *WorkflowHandler, t: entry_mod.EntryType, flags: u16, ns_key: []const u8, value: []const u8, stamp_ms: i64, out: *Result) persistence_mod.ApplyError!void {
        if (ns_key.len < KEY_PREFIX) return error.Halt;
        const cmd: entry_mod.CommandPayload = .{ .namespace_id = keyNamespace(ns_key), .key_length = @intCast(ns_key.len), .value_length = @intCast(value.len), .key = ns_key, .value = value };
        const buf = try self.allocator.alloc(u8, cmd.serializedSize());
        defer self.allocator.free(buf);
        _ = cmd.serialize(buf).?;
        self.direct_index += 1;
        const e = entry_mod.buildEntry(t, flags, 1, self.direct_index, @as(u64, @intCast(stamp_ms)) * std.time.ns_per_ms, buf);
        out.reset(&e);
        return self.replayEntry(&e, out);
    }

    /// For tests: a committed start of run `ns_key`, as `replayCreate`.
    pub fn replayStart(self: *WorkflowHandler, ns_key: []const u8, value: []const u8, stamp_ms: i64, out: *Result) persistence_mod.ApplyError!void {
        return self.applyDirect(.workflow_start, 0, ns_key, value, stamp_ms, out);
    }

    /// For tests: a committed completion of run `ns_key`.
    pub fn replayComplete(self: *WorkflowHandler, ns_key: []const u8, value: []const u8, stamp_ms: i64, out: *Result) persistence_mod.ApplyError!void {
        return self.applyDirect(.workflow_complete, 0, ns_key, value, stamp_ms, out);
    }

    /// After a workflow entry applied on the leader (`Shard.afterApply`),
    /// its caches (`leadCaches`) follow it: a definition's schedule and
    /// trigger follow its record, and a run's entry keeps `to_step`, the
    /// parked index and the timers, and the schedule's fired slot, as
    /// `workflow.run` now says. A follower keeps none of them.
    /// The leader an entry applied on: its term, and its log's last index.
    pub const Lead = struct { term: u64, last_index: u64 };

    pub fn entryApplied(self: *WorkflowHandler, e: *const entry_mod.Entry, out: *const Result, lead: ?Lead) void {
        const t = std.enums.fromInt(entry_mod.EntryType, e.header.entry_type) orelse return;
        if (t == .workflow_start) if (lead) |l| self.startDecided(e, out, l);
        // A call's message a repair skipped is refused, and its call settled
        // refused as it is: its run is looked at all the same.
        switch (t) {
            .call_reply, .call_done, .step_call_retry => return self.callChanged(t, e),
            else => {},
        }
        if (out.refused() != null) return;
        if (t == .workflow_runs_delete) return self.runsDeleted(e);
        switch (t) {
            .workflow_create, .workflow_enabled, .workflow_start, .workflow_step, .workflow_signal, .workflow_complete, .workflow_run_delete => {},
            // A run waiting on an action not registered may now go on.
            .action_register => {
                var it = self.parked.keyIterator();
                while (it.next()) |k| self.indexKey(&self.call_dirty, k.*);
                return;
            },
            else => return,
        }
        const cmd = entry_mod.CommandPayload.deserialize(e.payload) orelse return;
        switch (t) {
            .workflow_create, .workflow_enabled => self.syncProducers(cmd.key),
            else => self.runApplied(t, cmd.key),
        }
    }

    /// A bulk delete applied: each run it named is looked at again, so one
    /// it deleted keeps nothing indexed, as a single delete does.
    fn runsDeleted(self: *WorkflowHandler, e: *const entry_mod.Entry) void {
        var diag: wire_schema.Diagnostic = .{};
        const p = ae.RunsDelete.decodeAll(e.payload, &diag) catch return;
        var it = p.runs.iterator();
        while (it.next() catch return) |item| {
            const key = self.nsKey(.of(p.ns), item.run) orelse return;
            defer self.allocator.free(key);
            self.runApplied(.workflow_runs_delete, key);
        }
    }

    /// A schedule's or trigger's start of this leader's term applied, or
    /// was refused.
    fn startDecided(self: *WorkflowHandler, e: *const entry_mod.Entry, out: *const Result, lead: Lead) void {
        if (e.header.term != lead.term) return;
        const cmd = entry_mod.CommandPayload.deserialize(e.payload) orelse return;
        const s = runs_machine.Start.parse(cmd.value) orelse return;
        // A client's or a child's start: its leader keeps nothing of it.
        if (s.trigger == null and !std.mem.eql(u8, s.event, "schedule_started")) return;
        if (cmd.key.len < KEY_PREFIX) return;
        const key = self.nsKey(keyNamespace(cmd.key), s.workflow) orelse return;
        defer self.allocator.free(key);
        const memory = if (out.refused()) |r| r.refusal.reason == .memory_budget else false;
        const quota = if (out.refused()) |r| r.refusal.reason == .history_quota else false;
        const share = if (out.refused()) |r| r.refusal.reason == .memory_share else false;
        // A run made, not an answer from an earlier one.
        var r = out.reader();
        const made = out.refused() == null and (r.int(u8) orelse 0) == 1;
        const now_ms = self.wall_clock_ms();
        if (s.trigger != null) {
            const trigger = self.stream_triggers.getPtr(key) orelse return;
            if (out.refused() != null) return self.triggerRefused(trigger, e, lead, memory, quota, share, now_ms);
            if (made and e.header.index > trigger.resync_index) {
                trigger.hold.reset(lead.term);
                trigger.quota_hold.reset(lead.term);
                trigger.share_hold.reset(lead.term);
            }
        } else if (std.mem.eql(u8, s.event, "schedule_started")) {
            const schedule = self.schedules.getPtr(key) orelse return;
            if (made) {
                schedule.hold.reset(lead.term);
                schedule.quota_hold.reset(lead.term);
                schedule.share_hold.reset(lead.term);
            }
            if (!memory and !quota and !share) return;
            // Its slot may be proposed again, once its wait is out.
            const idem = s.idem orelse return;
            const colon = std.mem.lastIndexOfScalar(u8, idem, ':') orelse return;
            const slot = std.fmt.parseInt(i64, idem[colon + 1 ..], 10) catch return;
            if (schedule.proposed_term != lead.term or schedule.proposed_ms != slot) return;
            schedule.proposed_ms = std.math.minInt(i64);
            if (memory) {
                if (schedule.hold.refused(lead.term, now_ms, self.boundShare())) self.noteStartsHeld("schedule", .memory, schedule.ns, schedule.workflow_name_owned, self.shardOf(), self.boundShare());
            } else if (share) {
                const at = self.shareHeldAt(schedule);
                if (schedule.share_hold.refused(lead.term, now_ms, at)) self.noteStartsHeld("schedule", .share, schedule.ns, schedule.workflow_name_owned, self.shardOf(), at);
            } else {
                const part = self.boundPart(schedule.ns);
                if (schedule.quota_hold.refused(lead.term, now_ms, part)) self.noteStartsHeld("schedule", .quota, schedule.ns, schedule.workflow_name_owned, self.shardOf(), part);
            }
        }
    }

    /// A trigger's start this leader proposed was refused: the starts it
    /// proposed after it are refused too, so its next read begins at the
    /// place logged, a new chain. Refusals of the chain it broke, at or
    /// below the log's last index now, are passed over: one refusal is one
    /// re-read, and, for memory, one wait before it.
    fn triggerRefused(self: *WorkflowHandler, trigger: *StreamTriggerState, e: *const entry_mod.Entry, lead: Lead, memory: bool, quota: bool, share: bool, now_ms: i64) void {
        if (e.header.index <= trigger.resync_index) return;
        trigger.proposed = null;
        trigger.resync_index = lead.last_index;
        if (memory) if (trigger.hold.refused(lead.term, now_ms, self.boundShare())) self.noteStartsHeld("trigger", .memory, trigger.ns, trigger.workflow_name_owned, self.shardOf(), self.boundShare());
        if (quota) {
            const part = self.boundPart(trigger.ns);
            if (trigger.quota_hold.refused(lead.term, now_ms, part)) self.noteStartsHeld("trigger", .quota, trigger.ns, trigger.workflow_name_owned, self.shardOf(), part);
        }
        if (share) {
            const at = self.shareHeldAt(trigger);
            if (trigger.share_hold.refused(lead.term, now_ms, at)) self.noteStartsHeld("trigger", .share, trigger.ns, trigger.workflow_name_owned, self.shardOf(), at);
        }
    }

    /// The bound a source's start was held at, as committed: what starts may
    /// fill of the namespace's limit, or of the shard's run budget when that
    /// is full; 0 when there is no bound.
    fn shareBound(self: *const WorkflowHandler, o: run_share.Over) u64 {
        return run_share.startBound(run_share.limits(self.defsRead()) orelse return 0, o.kind);
    }

    /// The bound an applied refusal of a source's start was at: judged
    /// again on what is committed now, its limit if it has eased since.
    fn shareHeldAt(self: *const WorkflowHandler, state: anytype) u64 {
        const o = run_share.preCheck(self.defsRead(), state.ns, sourceReserve(state), .start) orelse run_share.Over{ .kind = .own, .own = 0 };
        return self.shareBound(o);
    }

    /// A schedule's or trigger's start's reserve, before its run id and
    /// idempotency key are made: at the longest of either it makes, so the
    /// check before proposing errs to holding. A source may so hold with
    /// room left for one more real run; the next delete wakes it.
    pub fn sourceReserve(state: anytype) u64 {
        const any = struct {
            const key: [runs_machine.MAX_TRIGGER_KEY]u8 = @splat(0);
        };
        // The longest of its keys, the numbers in them at their widest.
        const key = switch (@TypeOf(state.*)) {
            ScheduleState => MAX_SCHEDULE_KEY - MAX_WORKFLOW_NAME_LEN + state.workflow_name_owned.len,
            StreamTriggerState => runs_machine.MAX_TRIGGER_KEY - parser.MAX_TRIGGER_STREAM + state.stream_name_owned.len,
            else => comptime unreachable,
        };
        return runs_machine.startReserve(state.ns, any.key[0..64], state.workflow_name_owned, "", any.key[0..key]);
    }

    /// The longest key a schedule's start has: `_schedule:<ns>:<name>:<slot>`.
    const MAX_SCHEDULE_KEY: usize = "_schedule:::".len + 10 + MAX_WORKFLOW_NAME_LEN + 20;

    /// The namespaces whose completed runs the entry just applied lowered:
    /// their share-held schedules and triggers go again on the next tick,
    /// rather than at the end of their wait.
    /// Kept for the next passes, not walked here: an apply of a bulk
    /// delete pays no walk of the shard's sources per entry.
    pub fn noteShareEased(self: *WorkflowHandler, eased: @import("../contract/store.zig").Eased) void {
        self.share_eased_schedules.merge(eased);
        self.share_eased_triggers.merge(eased);
    }

    /// The part namespace `ns` is held to on this shard, the unbound part
    /// before its first bind; 0 for a quota of none, which is never held.
    fn boundPart(self: *const WorkflowHandler, ns: NamespaceId) u64 {
        return @import("../settings/machine.zig").heldPart(self.defsRead(), ns) orelse 0;
    }

    fn shardOf(self: *const WorkflowHandler) u16 {
        return if (self.defsRead().store.place) |pl| pl.group else 0;
    }

    /// The share bound on this shard, 0 for none.
    fn boundShare(self: *const WorkflowHandler) u64 {
        return if (@import("../settings/machine.zig").boundShare(self.defsRead())) |b| b.share_bytes else 0;
    }

    /// A call's record changed (answered, ended, asked again): the run
    /// that made it is looked at.
    fn callChanged(self: *WorkflowHandler, t: entry_mod.EntryType, e: *const entry_mod.Entry) void {
        var diag: wire_schema.Diagnostic = .{};
        const ns: NamespaceId, const slot: u16, const callee: []const u8 = switch (t) {
            .call_reply => blk: {
                const p = ae.Reply.decodeAll(e.payload, &diag) catch return;
                break :blk .{ .of(p.ns), p.slot, p.run };
            },
            .call_done => blk: {
                const p = ae.Done.decodeAll(e.payload, &diag) catch return;
                break :blk .{ .of(p.ns), p.slot, p.run };
            },
            else => blk: {
                const p = ae.CallRetry.decodeAll(e.payload, &diag) catch return;
                break :blk .{ .of(p.ns), p.slot, p.run };
            },
        };
        const c = calls_mod.callOf(self.defsRead(), ns, slot, callee) orelse return;
        var kb: [KEY_PREFIX + @import("../protocol/limits.zig").MAX_QUALIFIED_KEY]u8 = undefined;
        const key = writeKey(&kb, ns, c.caller_run);
        if (self.parked.contains(key)) self.indexKey(&self.call_dirty, key);
    }

    /// A run its quota hold released, indexed again from its wait as
    /// applied, as an entry of its own would: no wait to `to_step`, a call
    /// to `call_dirty`, a timer or a due signal to `timers`. Gone or ended,
    /// nothing.
    fn reindexReleased(self: *WorkflowHandler, run_key: []const u8) void {
        const run = runs_machine.runOf(self.defsRead(), run_key) orelse return;
        if (appliedStatus(run).isTerminal()) return;
        switch (run.wait) {
            .none => self.indexToStep(run_key),
            .call => self.indexKey(&self.call_dirty, run_key),
            .timer => self.armTimer(run_key, run.wait_due_ms),
            .signal => if (run.wait_due_ms > 0) self.armTimer(run_key, run.wait_due_ms),
        }
    }

    fn runApplied(self: *WorkflowHandler, t: entry_mod.EntryType, run_key: []const u8) void {
        self.unhold(run_key);
        if (self.refusals.fetchRemove(run_key)) |kv| self.allocator.free(kv.key);
        // Gone (deleted): nothing of it stays indexed.
        const run = runs_machine.runOf(self.defsRead(), run_key) orelse {
            self.unindexToStep(run_key);
            unindexKey(self, &self.parked, run_key);
            unindexKey(self, &self.call_dirty, run_key);
            self.dropCallTimer(run_key);
            self.forgetCallRetry(run_key);
            return;
        };
        const live = !appliedStatus(run).isTerminal();
        if (live and run.wait == .none) self.indexToStep(run_key) else self.unindexToStep(run_key);
        if (live and run.wait == .call) {
            self.indexKey(&self.parked, run_key);
            self.indexKey(&self.call_dirty, run_key);
        } else {
            unindexKey(self, &self.parked, run_key);
            unindexKey(self, &self.call_dirty, run_key);
            self.dropCallTimer(run_key);
            self.forgetCallRetry(run_key);
        }
        if (live and (run.wait == .timer or (run.wait == .signal and run.wait_due_ms > 0))) self.armTimer(run_key, run.wait_due_ms);
        if (t == .workflow_start) {
            self.followFired(keyNamespace(run_key), run.workflow);
        }
    }

    fn indexKey(self: *WorkflowHandler, map: *std.StringHashMapUnmanaged(void), run_key: []const u8) void {
        if (map.contains(run_key)) return;
        const owned = self.allocator.dupe(u8, run_key) catch return self.lostIndex(run_key);
        map.put(self.allocator, owned, {}) catch {
            self.allocator.free(owned);
            self.lostIndex(run_key);
        };
    }

    fn unindexKey(self: *WorkflowHandler, map: *std.StringHashMapUnmanaged(void), run_key: []const u8) void {
        if (map.fetchRemove(run_key)) |kv| self.allocator.free(kv.key);
    }

    fn lostIndex(self: *WorkflowHandler, run_key: []const u8) void {
        self.sayNoMemory(run_key);
        self.rewatch = true;
    }

    /// A timer for run `run_key` at `at_ms`: when it comes due, the run's
    /// wait as applied says whether it still stands.
    fn armTimer(self: *WorkflowHandler, run_key: []const u8, at_ms: i64) void {
        const owned = self.allocator.dupe(u8, run_key) catch return self.lostIndex(run_key);
        self.timers.push(self.allocator, .{ .at_ms = at_ms, .ns_key = owned }) catch {
            self.allocator.free(owned);
            self.lostIndex(run_key);
        };
    }

    /// Run `run_key`, taken from its timer or its call's pass while `hold`
    /// held its step, kept until the hold clears (`releaseHeld`).
    fn holdTimer(self: *WorkflowHandler, hold: Hold, run_key: []const u8) void {
        var key: []const u8 = undefined;
        if (self.held.getEntry(run_key)) |was| {
            if (std.meta.eql(was.value_ptr.hold, hold)) return;
            key = was.key_ptr.*;
            self.unlist(was.value_ptr.*);
        } else {
            key = self.allocator.dupe(u8, run_key) catch return self.lostIndex(run_key);
            self.held.put(self.allocator, key, undefined) catch {
                self.allocator.free(key);
                return self.lostIndex(run_key);
            };
        }
        const gop = self.held_by.getOrPut(self.allocator, hold) catch {
            // Listed nowhere, it would never be asked: walked again instead.
            return self.dropHeld(run_key);
        };
        if (!gop.found_existing) gop.value_ptr.* = .empty;
        gop.value_ptr.append(self.allocator, key) catch {
            if (gop.value_ptr.items.len == 0) _ = self.held_by.remove(hold);
            return self.dropHeld(run_key);
        };
        self.held.getPtr(run_key).?.* = .{ .hold = hold, .at = @intCast(gop.value_ptr.items.len - 1) };
        if (hold.kind == .quota) self.quota_held_runs += 1;
    }

    fn shardId(self: *const WorkflowHandler) u16 {
        return if (self.store) |st| (if (st.place) |pl| pl.group else 0) else 0;
    }

    /// A held run off its hold's list; the hold goes with its last run.
    fn unlist(self: *WorkflowHandler, h: Held) void {
        const list = self.held_by.getPtr(h.hold) orelse return;
        _ = list.swapRemove(h.at);
        if (h.at < list.items.len) self.held.getPtr(list.items[h.at]).?.at = h.at;
        if (h.hold.kind == .quota) self.quota_held_runs -|= 1;
        if (list.items.len == 0) {
            list.deinit(self.allocator);
            _ = self.held_by.remove(h.hold);
        }
    }

    /// A run in `held` that couldn't be listed: out, and its index lost.
    fn dropHeld(self: *WorkflowHandler, run_key: []const u8) void {
        const kv = self.held.fetchRemove(run_key) orelse return;
        self.lostIndex(run_key);
        self.allocator.free(kv.key);
    }

    /// How many runs `hold` holds.
    pub fn holdCount(self: *const WorkflowHandler, hold: Hold) usize {
        return if (self.held_by.get(hold)) |l| l.items.len else 0;
    }

    /// Run `run_key` out of the held set, if it's there.
    fn unhold(self: *WorkflowHandler, run_key: []const u8) void {
        const h = (self.held.get(run_key)) orelse return;
        self.unlist(h);
        const kv = self.held.fetchRemove(run_key).?;
        self.allocator.free(kv.key);
    }

    fn clearHeld(self: *WorkflowHandler) void {
        var it = self.held.keyIterator();
        while (it.next()) |k| self.allocator.free(k.*);
        self.held.clearRetainingCapacity();
        var lit = self.held_by.valueIterator();
        while (lit.next()) |l| l.deinit(self.allocator);
        self.held_by.clearRetainingCapacity();
        self.quota_held_runs = 0;
        self.quota_eased = .{};
        self.quota_episodes.clearRetainingCapacity();
        var rit = self.refusals.keyIterator();
        while (rit.next()) |k| self.allocator.free(k.*);
        self.refusals.clearRetainingCapacity();
    }

    fn holds(shard: *Shard, hold: Hold) bool {
        return switch (hold.kind) {
            .parent => shard.sendWait(hold.parent_shard.?, .main, hold.ns) != null,
            .lane => shard.historyWait(hold.ns) != null,
            .quota => hq.atUsage(.{ .store = &shard.defaultPartition().store }, hold.ns),
        };
    }

    /// What the entry just applied eased, for the next release pass.
    pub fn noteEased(self: *WorkflowHandler, eased: @import("../contract/store.zig").Eased) void {
        self.quota_eased.merge(eased);
    }

    /// Held timers whose hold has cleared, put back on `timers`, due at
    /// `now_ms`: each is asked again against its run's wait as applied, as
    /// any timer is. Every hold is asked once; the runs are walked only
    /// when one clears, and at most `RELEASE_PER_PASS` go back a pass, so
    /// thousands released at once don't take every other run's turn at the
    /// due timers a pass handles. The rest wait for their hold to be asked
    /// again.
    fn releaseHeld(self: *WorkflowHandler, shard: *Shard, now_ms: i64) void {
        var cleared: [32]Hold = undefined;
        var n: usize = 0;
        var eased = self.quota_eased;
        self.quota_eased = .{};
        self.noteQuotaEpisodes(shard, &eased, now_ms);
        var hit = self.held_by.keyIterator();
        while (hit.next()) |h| {
            // A quota hold is asked only once its namespace eased: nothing
            // else lowers what holds it.
            if (h.kind == .quota and !eased.has(h.ns.int())) continue;
            if (holds(shard, h.*)) continue;
            if (n == cleared.len) {
                // Asked next pass: kept eased until it is.
                if (h.kind == .quota) self.quota_eased.add(h.ns.int());
                continue;
            }
            cleared[n] = h.*;
            n += 1;
        }
        var m: usize = 0;
        for (cleared[0..n]) |c| {
            while (m < RELEASE_PER_PASS) : (m += 1) {
                const list = self.held_by.getPtr(c) orelse break;
                const k = list.items[list.items.len - 1];
                self.unlist(self.held.get(k).?);
                const kv = self.held.fetchRemove(k).?;
                // A quota hold took runs from every path: each goes back to
                // what its wait as applied needs. A lane's took timers and
                // calls: each gets a timer due now, whose pass decides it
                // from its wait as applied.
                if (c.kind == .quota) {
                    self.reindexReleased(kv.key);
                    self.allocator.free(kv.key);
                    continue;
                }
                // Its key's ownership moves from the set to the heap.
                self.timers.push(self.allocator, .{ .at_ms = now_ms, .ns_key = kv.key }) catch {
                    self.lostIndex(kv.key);
                    self.allocator.free(kv.key);
                };
            }
            // A cleared quota hold with runs left past this pass's room is
            // asked again next pass.
            if (c.kind == .quota and self.held_by.contains(c)) self.quota_eased.add(c.ns.int());
        }
    }

    /// Opens a stretch for each namespace with runs held at its quota, and
    /// ends each one an eased namespace's quota no longer holds, its runs
    /// released or gone (a run cancelled while the namespace is at its
    /// quota leaves it there). Each says so at most once per stretch, and
    /// a namespace says "held" at most once per `QUOTA_LOG_MIN_MS`, so
    /// how often a tenant fills and drains its quota doesn't set how much
    /// the server logs.
    fn noteQuotaEpisodes(self: *WorkflowHandler, shard: *Shard, eased: *const @import("../contract/store.zig").Eased, now_ms: i64) void {
        var hit = self.held_by.keyIterator();
        while (hit.next()) |h| {
            if (h.kind != .quota) continue;
            if (self.quota_episodes.get(h.ns.int())) |e| if (e.open) continue;
            // A list still draining after its quota let go opens nothing.
            if (!holds(shard, h.*)) continue;
            const gop = self.quota_episodes.getOrPut(self.allocator, h.ns.int()) catch continue;
            const said = !gop.found_existing or now_ms -| gop.value_ptr.said_at_ms >= QUOTA_LOG_MIN_MS;
            gop.value_ptr.* = .{ .open = true, .said = said, .said_at_ms = if (said) now_ms else gop.value_ptr.said_at_ms };
            if (said) {
                self.quota_lines += 1;
                log.info("namespace {d}: its workflow runs' steps are held at its run-history quota on shard {d}; they go on once runs are deleted or the quota is raised", .{ h.ns.int(), self.shardId() });
            }
        }
        var eit = self.quota_episodes.iterator();
        while (eit.next()) |e| {
            const ns_int = e.key_ptr.*;
            if (!e.value_ptr.open) {
                // Kept only while its "held" line still holds the next back.
                if (now_ms -| e.value_ptr.said_at_ms >= QUOTA_LOG_MIN_MS) self.quota_episodes.removeByPtr(e.key_ptr);
                continue;
            }
            if (!eased.has(ns_int)) continue;
            if (holds(shard, .{ .ns = .of(ns_int), .kind = .quota })) continue;
            e.value_ptr.open = false;
            if (e.value_ptr.said) {
                self.quota_lines += 1;
                log.info("namespace {d}: its workflow runs' steps are no longer held at its run-history quota on shard {d}", .{ ns_int, self.shardId() });
            }
        }
    }

    /// The least time between a namespace's "held" lines on a shard.
    const QUOTA_LOG_MIN_MS: i64 = 60_000;

    /// Held runs put back on `timers` a pass, at most: half the due timers
    /// a pass handles, so other runs' timers keep the rest. A tick runs up
    /// to four passes, so up to 128 a tick; the ratio is what holds.
    const RELEASE_PER_PASS: usize = 32;

    /// Run `run_key`'s step, which a timer may have taken, was refused at
    /// apply. Its timer is armed again against its wait as applied: a
    /// second out, doubling with each refusal in a row up to
    /// `REFUSED_RECHECK_MAX_MS`, with a warning once it gets there.
    /// One that settles its run's call left `call_dirty` to be decided, and
    /// nothing more may change that call: looked at again too, as applied.
    fn recheckRefused(self: *WorkflowHandler, run_key: []const u8) void {
        const rec = self.appliedRun(run_key) orelse return;
        if (appliedStatus(rec).isTerminal()) return;
        const now = @import("stdx").time.milliTimestamp();
        if (rec.wait == .call) return self.armCallTimer(run_key, now +| self.refusedDelay(run_key));
        if (rec.wait_due_ms == 0) return;
        if (rec.wait != .timer and rec.wait != .signal) return;
        self.armTimer(run_key, now +| self.refusedDelay(run_key));
    }

    /// The wait before run `run_key`'s next recheck, counting this refusal.
    /// Not counted (out of memory): the longest, the safe side.
    fn refusedDelay(self: *WorkflowHandler, run_key: []const u8) i64 {
        const n: u8 = blk: {
            if (self.refusals.getPtr(run_key)) |c| {
                c.* +|= 1;
                break :blk c.*;
            }
            const owned = self.allocator.dupe(u8, run_key) catch return REFUSED_RECHECK_MAX_MS;
            self.refusals.put(self.allocator, owned, 1) catch {
                self.allocator.free(owned);
                return REFUSED_RECHECK_MAX_MS;
            };
            break :blk 1;
        };
        const shift: u6 = @intCast(@min(n - 1, 16));
        const delay = @min(UNLOGGED_RECHECK_MS << shift, REFUSED_RECHECK_MAX_MS);
        if (n == REFUSED_WARN_AT)
            log.warn("workflow run {f}: its timer's step was refused {d} times in a row; looked at again every {d} s", .{ shown(run_key), n, @divTrunc(REFUSED_RECHECK_MAX_MS, 1000) });
        return delay;
    }

    const REFUSED_RECHECK_MAX_MS: i64 = 60_000;
    /// The refusal in a row whose recheck first waits the longest: warned
    /// at once, then not again for that run (the count saturates).
    const REFUSED_WARN_AT: u8 = blk: {
        var n: u8 = 1;
        while ((UNLOGGED_RECHECK_MS << (n - 1)) < REFUSED_RECHECK_MAX_MS) n += 1;
        break :blk n;
    };

    /// `armTimer` for a parked run's call, unless one at or before `at_ms`
    /// is armed already.
    fn armCallTimer(self: *WorkflowHandler, run_key: []const u8, at_ms: i64) void {
        if (self.call_timer.get(run_key)) |armed| if (armed <= at_ms) return;
        self.armTimer(run_key, at_ms);
        if (self.call_timer.getPtr(run_key)) |armed| {
            armed.* = at_ms;
            return;
        }
        const owned = self.allocator.dupe(u8, run_key) catch return;
        self.call_timer.put(self.allocator, owned, at_ms) catch self.allocator.free(owned);
    }

    fn dropCallTimer(self: *WorkflowHandler, run_key: []const u8) void {
        if (self.call_timer.fetchRemove(run_key)) |kv| self.allocator.free(kv.key);
    }

    fn indexToStep(self: *WorkflowHandler, run_key: []const u8) void {
        if (self.to_step.contains(run_key)) return;
        const owned = self.allocator.dupe(u8, run_key) catch return self.lostIndex(run_key);
        self.to_step.put(self.allocator, owned, {}) catch {
            self.allocator.free(owned);
            self.lostIndex(run_key);
        };
    }

    fn unindexToStep(self: *WorkflowHandler, run_key: []const u8) void {
        if (self.to_step.fetchRemove(run_key)) |kv| self.allocator.free(kv.key);
    }

    /// A schedule's slots fired, as the starts applied so far moved them
    /// (`workflow.per_def`), so a new leader fires only later slots.
    fn followFired(self: *WorkflowHandler, ns: NamespaceId, wf_name: []const u8) void {
        const def_key = self.nsKey(ns, wf_name) orelse return;
        defer self.allocator.free(def_key);
        const per = runs_machine.perDefOf(self.defsRead(), def_key) orelse return;
        if (self.schedules.getPtr(def_key)) |schedule| {
            if (per.fired_ms != 0) schedule.fired_ms = @max(schedule.fired_ms, per.fired_ms);
        }
    }

    fn appliedStatus(r: runs_machine.Run.Value) RunStatus {
        return std.enums.fromInt(RunStatus, r.status) orelse .failed;
    }

    /// Run `run_key` as `workflow.run` holds it, or null.
    pub fn appliedRun(self: *const WorkflowHandler, run_key: []const u8) ?runs_machine.Run.Value {
        return runs_machine.runOf(self.defsRead(), run_key);
    }

    /// The id of the run an idempotency key started for this workflow in
    /// this namespace, if one has applied (`workflow.idem`).
    fn runForIdempotencyKey(self: *const WorkflowHandler, ns: NamespaceId, wf_name: []const u8, key: []const u8) ?[]const u8 {
        const k = runs_machine.idemKey(self.allocator, ns, wf_name, key) catch return null;
        defer self.allocator.free(k);
        const got = (self.defsRead().get(runs_machine.IdemFam, k) catch return null) orelse return null;
        return got.v.run;
    }

    fn freeHistory(a: Allocator, history: *std.ArrayList(HistoryEvent)) void {
        for (history.items) |evt| {
            a.free(evt.event_type_owned);
            a.free(evt.detail_owned);
        }
        history.deinit(a);
    }

    fn copyRun(self: *WorkflowHandler, run_key: []const u8, rec: runs_machine.Run.Value) !void {
        return self.copyRunInto(&self.runs, run_key, rec);
    }

    /// For tests: run `run_key` ended `status` by a step this leader logs.
    pub fn endRunForTests(self: *WorkflowHandler, shard: *Shard, run_key: []const u8, status: RunStatus, detail: []const u8) void {
        const run = self.takeRun(shard, run_key) orelse return;
        // An end forced from outside, not a lap: its pace isn't decided.
        run.lap_decided = true;
        self.completeRun(shard, run_key, run, status, detail, 0);
        _ = self.commitRun(shard, run_key);
    }

    /// For tests: `run`'s history, all of it, as a read with no deadline
    /// left answers it, onto its copy, counted as logged.
    fn loadHistory(self: *WorkflowHandler, run: *RunRecord, run_key: []const u8, rec: runs_machine.Run.Value) !void {
        var arena = std.heap.ArenaAllocator.init(self.allocator);
        defer arena.deinit();
        var cursor: ?u64 = null;
        while (true) {
            const q: HistoryRequest = .{ .limit = MAX_HISTORY_PAGE, .cursor = cursor };
            const got = try self.readRunHistory(arena.allocator(), run_key, rec, q.window(), q.limit, true);
            const page = switch (got) {
                .page => |p| p,
                else => return error.Unavailable,
            };
            for (page.events) |e| {
                const event_type = try self.allocator.dupe(u8, e.event_type);
                errdefer self.allocator.free(event_type);
                const detail = try self.allocator.dupe(u8, e.detail);
                errdefer self.allocator.free(detail);
                try run.history.append(self.allocator, .{ .event_type_owned = event_type, .detail_owned = detail, .timestamp_ms = e.timestamp_ms });
            }
            cursor = page.more orelse break;
        }
        run.hist_logged = run.history.items.len;
    }

    /// For tests: run `run_key` as a decision would take it, built from
    /// what is applied, with its history. Read only; good until the
    /// handler's deinit.
    pub fn inspect(self: *WorkflowHandler, run_key: []const u8) ?*const RunRecord {
        const rec = runs_machine.runOf(self.defsRead(), run_key) orelse return null;
        var one = std.StringHashMap(RunRecord).init(self.allocator);
        defer one.deinit();
        self.copyRunInto(&one, run_key, rec) catch return null;
        var it = one.iterator();
        const kv = it.next().?;
        // Its history as a read answers it, what landed and what is pending.
        self.loadHistory(kv.value_ptr, run_key, rec) catch {
            self.allocator.free(kv.key_ptr.*);
            self.freeRunRecord(kv.value_ptr);
            return null;
        };
        const copy = self.allocator.create(RunRecord) catch {
            self.allocator.free(kv.key_ptr.*);
            self.freeRunRecord(kv.value_ptr);
            return null;
        };
        copy.* = kv.value_ptr.*;
        self.inspected.append(self.allocator, copy) catch {
            self.allocator.free(kv.key_ptr.*);
            self.freeRunRecord(copy);
            self.allocator.destroy(copy);
            return null;
        };
        return copy;
    }

    fn copyRunInto(self: *WorkflowHandler, into: *std.StringHashMap(RunRecord), run_key: []const u8, rec: runs_machine.Run.Value) !void {
        const a = self.passAllocator();
        var run = RunRecord{
            .run_id_owned = "",
            .workflow_name_owned = "",
            .workflow_version_owned = "",
            .status = appliedStatus(rec),
            .input_owned = "",
            .created_at_ms = rec.created_at_ms,
            .created_ns = rec.created_ns,
            .started_at_ms = rec.created_at_ms,
            .completed_at_ms = if (rec.completed_at_ms != 0) rec.completed_at_ms else null,
            .idempotency_key_owned = null,
            .signals = .empty,
            .history = .empty,
            .failures_at_take = self.pass_failures,
        };
        errdefer self.freeRunRecord(&run);
        run.run_id_owned = try a.dupe(u8, keyName(run_key));
        run.workflow_name_owned = try a.dupe(u8, rec.workflow);
        run.workflow_version_owned = try a.dupe(u8, rec.version);
        run.input_owned = try a.dupe(u8, rec.input);
        if (rec.idempotency_key.len > 0) run.idempotency_key_owned = try a.dupe(u8, rec.idempotency_key);
        if (rec.has_output != 0) run.output_owned = try a.dupe(u8, rec.output);
        if (rec.search_tags.len > 0) run.search_tags_owned = try a.dupe(u8, rec.search_tags);

        var scratch = std.heap.ArenaAllocator.init(a);
        defer scratch.deinit();
        const read = self.defsRead();
        const prefix = try runs_machine.runRange(scratch.allocator(), keyNamespace(run_key), keyName(run_key));
        // Its history isn't copied: no decision reads a past event, and a
        // step logs only the events its decision added (`hist_logged` on).
        var oit = read.range(runs_machine.OutFam, prefix);
        while (try oit.next()) |item| {
            if (run.step_outputs == null) run.step_outputs = StepOutputMap.init();
            try run.step_outputs.?.put(a, item.key[prefix.len..], item.value.v.output, item.value.v.outcome);
        }

        run.hist_logged = run.history.items.len;
        run.rev = rec.rev;
        if (run.step_outputs == null) run.step_outputs = StepOutputMap.init();
        if (rec.step.len > 0) run.current_step_name_owned = try a.dupe(u8, rec.step);
        switch (rec.wait) {
            .none => {},
            .call => {
                run.pending_action_run_id_owned = try a.dupe(u8, rec.wait_on);
                run.took_call = try a.dupe(u8, rec.wait_on);
                run.pending_step_name_owned = try a.dupe(u8, if (rec.step.len > 0) rec.step else "start");
                run.pending_call_kind = rec.wait_kind;
                run.pending_action_slot = rec.wait_slot;
            },
            .signal => {
                run.wait_signal_type_owned = try a.dupe(u8, rec.wait_on);
                run.wait_timeout_at_ms = rec.wait_due_ms;
                if (rec.wait_timeout_to.len > 0) run.wait_timeout_target_owned = try a.dupe(u8, rec.wait_timeout_to);
            },
            .timer => run.poll_next_at_ms = rec.wait_due_ms,
        }
        const p = progress_mod.Progress.decode(rec.progress) catch |err| {
            // Ended at once by its leader, saying why: never read.
            run.ending = .failed;
            run.ending_detail_owned = try a.dupe(u8, progress_mod.Progress.why(err));
            return keepCopy(self, into, run_key, &run);
        };
        run.retry_count = p.retry_count;
        run.poll_attempt = p.poll_attempt;
        run.waiting_for_room = p.waiting_for_room;
        run.call_unregistered_noted = p.call_unregistered_noted;
        run.call_over_budget_noted = p.call_over_budget_noted;
        run.call_over_quota_noted = p.call_over_quota_noted;
        run.room_waited_ms = p.room_waited_ms;
        run.call_retry_at_ms = p.call_retry_at_ms;
        run.call_retry_index = p.call_retry_index;
        run.plan_executor_idx = p.plan_executor_idx;
        run.plan_executor_natural_idx = p.plan_executor_natural_idx;
        run.plan_executor_retry_count = p.plan_executor_retry_count;
        run.plan_order = p.plan_order;
        run.plan_order_len = p.plan_order_len;
        run.pace = .{
            .tokens_milli = p.lap_tokens_milli,
            .at_ms = p.lap_at_ms,
            .paced_ms = p.paced_ms,
            .unpaced_ms = p.unpaced_ms,
            .in_stretch = p.in_stretch,
        };
        run.steps_taken = p.steps_taken;
        run.steps_unwaited = p.steps_unwaited;
        run.mid_plan = p.mid_plan;
        // A child's first lap starts from its parent's bucket, as the call
        // carried it: no stamp, so this leader reads no other node's clock.
        if (rec.progress.len == 0) if (runs_machine.parentOf(self.defsRead(), keyNamespace(run_key), keyName(run_key))) |par| {
            run.pace = .{
                .tokens_milli = par.pace_tokens,
                .paced_ms = par.pace_paced_ms,
                .unpaced_ms = par.pace_unpaced_ms,
                .in_stretch = par.pace_in_stretch,
            };
            run.pace_seeded = true;
        };
        return keepCopy(self, into, run_key, &run);
    }

    fn keepCopy(self: *WorkflowHandler, into: *std.StringHashMap(RunRecord), run_key: []const u8, run: *RunRecord) !void {
        const owned_key = try self.passAllocator().dupe(u8, run_key);
        errdefer self.allocator.free(owned_key);
        run.ns_key = owned_key;
        try into.put(owned_key, run.*);
    }

    /// The step counters `run` holds, as a step logs them.
    fn progressOf(run: *const RunRecord) progress_mod.Progress {
        return .{
            .retry_count = run.retry_count,
            .poll_attempt = run.poll_attempt,
            .waiting_for_room = run.waiting_for_room,
            .call_unregistered_noted = run.call_unregistered_noted,
            .call_over_budget_noted = run.call_over_budget_noted,
            .call_over_quota_noted = run.call_over_quota_noted,
            .room_waited_ms = run.room_waited_ms,
            .call_retry_at_ms = run.call_retry_at_ms,
            .call_retry_index = run.call_retry_index,
            .plan_executor_idx = run.plan_executor_idx,
            .plan_executor_natural_idx = run.plan_executor_natural_idx,
            .plan_executor_retry_count = run.plan_executor_retry_count,
            .plan_order = run.plan_order,
            .plan_order_len = run.plan_order_len,
            .lap_tokens_milli = run.pace.tokens_milli,
            .lap_at_ms = run.pace.at_ms,
            .paced_ms = run.pace.paced_ms,
            .unpaced_ms = run.pace.unpaced_ms,
            .in_stretch = run.pace.in_stretch,
            .steps_taken = run.steps_taken,
            .steps_unwaited = run.steps_unwaited,
            .mid_plan = run.mid_plan,
        };
    }

    /// `def_key`'s schedule and stream trigger as its record says: built,
    /// rebuilt after a redefinition (keeping the slots fired and the
    /// cursor, `registerSchedule`/`registerStreamTrigger`), or dropped
    /// when the definition has none. A leader's cache (`leadCaches`); only
    /// a ready leader fires them (`Shard.tick` runs producers only when it
    /// `leads`).
    fn syncProducers(self: *WorkflowHandler, def_key: []const u8) void {
        const d = self.defOf(def_key) orelse return;
        const ns = keyNamespace(def_key);
        const name = keyName(def_key);
        const built = self.producers_built.get(def_key);
        if (built == null or built.? != d.created_index) {
            // Redefined: its plans may not be the ones kept.
            if (built != null) self.forgetPlans(.{ .ns = ns, .workflow = name });
            self.buildProducers(def_key, d) catch |err| {
                // The definition they are of is gone: nothing starts runs of
                // it while the new one can't be built.
                self.dropTrigger(def_key);
                self.dropSchedule(def_key);
                // Not noted as built: the definitions are walked again.
                if (err == error.OutOfMemory) {
                    self.producers_lost = true;
                    if (self.oncePerMinute(&self.defs_no_memory_said_ms))
                        log.err("workflow {f}: its trigger and schedule are stopped (out of memory), until they can be built", .{shown(def_key)});
                }
                return;
            };
            self.noteBuilt(def_key, d.created_index);
        }
        // An enable after a disable moves the anchor without a create.
        if (self.schedules.getPtr(def_key)) |schedule| schedule.anchor_ms = d.anchor_ms;
        // The slots the starts applied so far fired.
        self.followFired(ns, name);
    }

    fn buildProducers(self: *WorkflowHandler, def_key: []const u8, d: DefinitionRecord) parser.ParseError!void {
        const ns = keyNamespace(def_key);
        const name = keyName(def_key);
        var def = try self.parseStored(d.yaml, def_key);
        defer def.deinit(self.allocator);
        if (def.trigger) |named| {
            var trigger = named;
            if (d.own_namespace) trigger.namespace = null;
            try self.registerStreamTrigger(ns, name, trigger);
        } else self.dropTrigger(def_key);
        if (def.schedule) |schedule| try self.registerSchedule(ns, name, schedule, d.anchor_ms) else self.dropSchedule(def_key);
    }

    fn noteBuilt(self: *WorkflowHandler, def_key: []const u8, index: u64) void {
        if (self.producers_built.getPtr(def_key)) |v| {
            v.* = index;
            return;
        }
        const owned = self.allocator.dupe(u8, def_key) catch return;
        self.producers_built.put(self.allocator, owned, index) catch self.allocator.free(owned);
    }

    pub fn definitionCount(self: *const WorkflowHandler) usize {
        return self.defsRead().store.families[defs_machine.DefFam.ID].count;
    }

    pub fn runCount(self: *const WorkflowHandler) usize {
        return self.defsRead().store.families[runs_machine.RunFam.ID].count;
    }
};

/// Reads a value front to back; every read is null rather than past the end.
const Cursor = struct {
    bytes: []const u8,
    off: usize = 0,

    fn take(self: *Cursor, n: usize) ?[]const u8 {
        if (self.bytes.len - self.off < n) return null;
        defer self.off += n;
        return self.bytes[self.off..][0..n];
    }

    fn int(self: *Cursor, comptime T: type) ?T {
        const b = self.take(@sizeOf(T)) orelse return null;
        return std.mem.readInt(T, b[0..@sizeOf(T)], .little);
    }
};

/// Write a string with JSON escaping (escapes ", \, and control chars).
/// Caller writes surrounding quotes.
fn writeJsonEscaped(writer: anytype, s: []const u8) !void {
    for (s) |c| {
        switch (c) {
            '"' => try writer.writeAll("\\\""),
            '\\' => try writer.writeAll("\\\\"),
            '\n' => try writer.writeAll("\\n"),
            '\r' => try writer.writeAll("\\r"),
            '\t' => try writer.writeAll("\\t"),
            else => if (c < 0x20) {
                try writer.print("\\u{x:0>4}", .{c});
            } else {
                try writer.writeByte(c);
            },
        }
    }
}

/// Case-insensitive substring search. needle_lower must already be lowercase.
fn containsLower(haystack: []const u8, needle_lower: []const u8) bool {
    if (needle_lower.len == 0) return true;
    if (haystack.len < needle_lower.len) return false;
    const end = haystack.len - needle_lower.len + 1;
    outer: for (0..end) |i| {
        for (0..needle_lower.len) |j| {
            if (std.ascii.toLower(haystack[i + j]) != needle_lower[j]) continue :outer;
        }
        return true;
    }
    return false;
}

// ═══════════════════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════════════════

const testing = std.testing;
/// A result for the tests that apply a completion directly and don't read it.
var replay_out_for_tests: Result = .{};

/// Namespaces the tests apply entries in, as ids the table would allocate.
const TEST_NS_A: NamespaceId = .of(16);
const TEST_NS_B: NamespaceId = .of(17);
const TEST_NS: NamespaceId = .of(18);

/// `name`'s key in namespace `ns`, built as the handler builds one.
pub fn testKey(comptime ns: NamespaceId, comptime name: []const u8) []const u8 {
    return comptime blk: {
        var buf: [KEY_PREFIX + name.len]u8 = undefined;
        _ = writeKey(&buf, ns, name);
        const out = buf;
        break :blk &out;
    };
}

fn makeRequest(op: OpCode, key: []const u8, value: []const u8) Request {
    return .{
        .header = proto.RequestHeader.init(op, 1),
        .namespace = "default",
        .ns_id = .default,
        .key = key,
        .value = value,
        .options = "",
    };
}

test "workflow handler: a bulk delete's leader leaves out an orphan that ended at or after its bound, or whose drop it sent this term" {
    var sent: history_machine.OrphansSent = .{};
    defer sent.deinit(testing.allocator);
    sent.at(testing.allocator, 1);
    const skip: bulk.LeaderSkip = .{ .before_ms = 100, .sent = &sent, .ns = .default, .owner = "wf" };
    const early: history_machine.Orphan = .{ .run = "a", .created_ns = 1, .completed_ms = 99 };
    try testing.expect(!skip.has(early));
    try testing.expect(skip.has(.{ .run = "b", .created_ns = 1, .completed_ms = 100 }));
    try sent.note(testing.allocator, .default, "wf", early);
    try testing.expect(skip.has(early));
}

test "workflow handler: dispatcher registration" {
    var dispatcher = Dispatcher.init();
    WorkflowHandler.register(&dispatcher);

    try testing.expect(dispatcher.hasHandler(OpCode.workflow_create));
    try testing.expect(dispatcher.hasHandler(OpCode.workflow_start));
    try testing.expect(dispatcher.hasHandler(OpCode.workflow_signal));
    try testing.expect(dispatcher.hasHandler(OpCode.workflow_cancel));
    try testing.expect(dispatcher.hasHandler(OpCode.workflow_status));
    try testing.expect(dispatcher.hasHandler(OpCode.workflow_history));
    try testing.expect(dispatcher.hasHandler(OpCode.workflow_list_runs));
    try testing.expect(dispatcher.hasHandler(OpCode.workflow_get_definition));
    try testing.expect(dispatcher.hasHandler(OpCode.workflow_disable));
    try testing.expect(dispatcher.hasHandler(OpCode.workflow_enable));
    try testing.expect(dispatcher.hasHandler(OpCode.workflow_list_definitions));
    try testing.expect(dispatcher.hasHandler(OpCode.workflow_run_delete));
    try testing.expect(dispatcher.hasHandler(OpCode.workflow_runs_delete));

    try testing.expectEqual(@as(u16, 13), dispatcher.handler_count);
}

test "workflow handler: init and deinit" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();

    try testing.expectEqual(@as(usize, 0), handler.definitionCount());
    try testing.expectEqual(@as(usize, 0), handler.runCount());
}

test "workflow handler: a re-created trigger keeps the stream it read on the same stream only, and its read numbers always" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();

    try handler.registerStreamTrigger(TEST_NS, "wf", .{ .stream = "events" });
    const key = try allocator.dupe(u8, testKey(TEST_NS, "wf"));
    defer allocator.free(key);
    handler.stream_triggers.getPtr(key).?.stream_made_ns = 1700;
    handler.stream_triggers.getPtr(key).?.next_read_seq = 3;

    try handler.registerStreamTrigger(TEST_NS, "wf", .{ .stream = "events", .batch_size = 2 });
    const same = handler.stream_triggers.getPtr(key).?;
    try testing.expectEqual(@as(?u64, 1700), same.stream_made_ns);
    try testing.expectEqual(@as(u64, 3), same.next_read_seq);
    try testing.expectEqual(@as(u32, 2), same.batch_size);

    // Another stream: its own made stamp, from its first read. A page
    // asked for the old one carries a read number this one never asks with.
    try handler.registerStreamTrigger(TEST_NS, "wf", .{ .stream = "other" });
    const moved = handler.stream_triggers.getPtr(key).?;
    try testing.expectEqual(@as(?u64, null), moved.stream_made_ns);
    try testing.expectEqual(@as(u64, 3), moved.next_read_seq);
}

test "workflow handler: a re-created trigger naming its own namespace, or none, keeps the stream it read; another namespace drops it" {
    const allocator = testing.allocator;
    var namespaces = try NamespaceHandler.init(allocator);
    defer namespaces.deinit();
    try testing.expectEqual(.created, namespaces.applyCreate("team-a"));
    try testing.expectEqual(.created, namespaces.applyCreate("team-b"));
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    handler.namespaces = &namespaces;
    const ns = namespaces.idOf("team-a").?;

    try handler.registerStreamTrigger(ns, "wf", .{ .stream = "events", .batch_size = 4 });
    const key = handler.nsKey(ns, "wf").?;
    defer allocator.free(key);
    for ([_]?[]const u8{ "team-a", null, "", "team-a" }) |named| {
        handler.stream_triggers.getPtr(key).?.stream_made_ns = 1700;
        try handler.registerStreamTrigger(ns, "wf", .{ .stream = "events", .namespace = named, .batch_size = 4 });
        try testing.expectEqual(@as(?u64, 1700), handler.stream_triggers.getPtr(key).?.stream_made_ns);
    }

    try handler.registerStreamTrigger(ns, "wf", .{ .stream = "events", .namespace = "team-b", .batch_size = 4 });
    try testing.expectEqual(@as(?u64, null), handler.stream_triggers.getPtr(key).?.stream_made_ns);
    try testing.expectEqualStrings("team-b", handler.stream_triggers.getPtr(key).?.stream_namespace_owned.?);
}

test "workflow handler: a create entry saying its trigger names its own namespace reads the own stream where the table lacks the name" {
    const allocator = testing.allocator;
    // Another shard's handler, before shard 0 publishes anything: as at
    // replay during boot.
    var namespaces = try NamespaceHandler.initFor(allocator, 1, null, null);
    defer namespaces.deinit();
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    handler.namespaces = &namespaces;
    const head = "{\"kind\":\"Workflow\",\"name\":\"wf\",\"version\":\"1\",\"trigger\":{\"stream\":\"events\",\"batch_size\":4";
    const tail = "},\"start\":{\"run\":\"@actions/a\",\"transitions\":{\"success\":\"flo.Completed\",\"failure\":\"flo.Failed\"}}}";
    var out: Result = .{};
    const key = handler.nsKey(TEST_NS_A, "wf").?;
    defer allocator.free(key);

    try handler.replayCreate(testKey(TEST_NS_A, "wf"), head ++ tail, 1, 0, &out);
    handler.stream_triggers.getPtr(key).?.stream_made_ns = 1700;
    // Named, as the workflow's own: the entry says so, and the stream stays.
    try handler.replayCreate(testKey(TEST_NS_A, "wf"), head ++ ",\"namespace\":\"team-a\"" ++ tail, 2, entry_mod.Flags.OWN_NAMESPACE, &out);
    try testing.expect(handler.stream_triggers.getPtr(key).?.stream_namespace_owned == null);
    try testing.expectEqual(@as(?u64, 1700), handler.stream_triggers.getPtr(key).?.stream_made_ns);
    // Named, and not its own: another stream, read from its start.
    try handler.replayCreate(testKey(TEST_NS_A, "wf"), head ++ ",\"namespace\":\"team-b\"" ++ tail, 3, 0, &out);
    try testing.expectEqualStrings("team-b", handler.stream_triggers.getPtr(key).?.stream_namespace_owned.?);
    try testing.expectEqual(@as(?u64, null), handler.stream_triggers.getPtr(key).?.stream_made_ns);
}

// ── Step Executor Tests ─────────────────────────────────────────────────

/// Minimal 2-step workflow: start → step_b → flo.Completed
const test_workflow_json =
    \\{"kind":"Workflow","name":"test-wf","version":"1.0.0",
    \\"start":{"run":"@actions/step-a","transitions":{"success":"step_b"}},
    \\"steps":{"step_b":{"run":"@actions/step-b","transitions":{"success":"flo.Completed","failure":"flo.Failed"}}}}
;

/// Two waits: the first's timeout goes to the second, which has none.
const test_two_waits_json =
    \\{"kind":"Workflow","name":"two-waits","version":"1.0.0",
    \\"start":{"wait_for_signal":{"type":"first","timeout_ms":3600000,"on_timeout":"second"},"transitions":{"success":"second"}},
    \\"steps":{"second":{"wait_for_signal":{"type":"second"},"transitions":{"success":"flo.Completed"}}}}
;

/// Two waits on one type, one after the other.
const test_two_approvals_json =
    \\{"kind":"Workflow","name":"two-approvals","version":"1.0.0",
    \\"start":{"wait_for_signal":{"type":"approve"},"transitions":{"success":"again"}},
    \\"steps":{"again":{"wait_for_signal":{"type":"approve"},"transitions":{"success":"flo.Completed"}}}}
;

/// Workflow with a wait_for_signal step
const test_wait_workflow_json =
    \\{"kind":"Workflow","name":"wait-wf","version":"1.0.0",
    \\"start":{"run":"@actions/init","transitions":{"success":"wait_approval"}},
    \\"steps":{"wait_approval":{"wait_for_signal":{"type":"approval"},"transitions":{"success":"flo.Completed"}}}}
;

/// Workflow with input mapping
const test_input_mapping_json =
    \\{"kind":"Workflow","name":"map-wf","version":"1.0.0",
    \\"start":{"run":"@actions/step-a","input_mapping":"{\"user\":\"$.input.name\"}","transitions":{"success":"flo.Completed","failure":"flo.Failed"}}}
;

/// Workflow with retry policy
const test_retry_workflow_json =
    \\{"kind":"Workflow","name":"retry-wf","version":"1.0.0",
    \\"start":{"run":"@actions/flaky","retry":{"max_attempts":3},"transitions":{"success":"flo.Completed","failure":"flo.Failed"}}}
;

// Poll workflow: action returns `pending`; the engine should re-arm a backoff
// poll (at once, then after base_delay_ms) and follow `timeout` after
// max_attempts=2.
const test_poll_workflow_json =
    \\{"kind":"Workflow","name":"poll-wf","version":"1.0.0",
    \\"start":{"run":"@actions/poller",
    \\"poll":{"max_attempts":2,"initial_delay_ms":0,"base_delay_ms":10,"max_delay_ms":10,"backoff":"constant"},
    \\"transitions":{"success":"flo.Completed","failure":"flo.Failed","timeout":"flo.TimedOut"}}}
;

const test_action_entries = @import("../protocol/action_entries.zig");
const test_action_machine = @import("../actions/machine.zig");
var test_action_index: u64 = 1_000_000;

/// An action entry applied to the test shard's store, as its log would.
fn applyTestActionEntry(shard: *Shard, comptime etype: @import("../storage/ual/entry.zig").EntryType, body: anytype, stamp_ns: u64) void {
    var buf: [128 * 1024]u8 = undefined;
    test_action_index += 1;
    const e = ActionsHandler.for_tests.entry(etype, body, 1, test_action_index, stamp_ns, &buf) catch unreachable;
    var out = persistence_mod.Result.start(&e);
    const part = shard.defaultPartition();
    @import("../contract/machine.zig").applyEntry(&test_action_machine.machine, &part.store, &part.apply_scratch, &e, &out) catch unreachable;
}

/// Applies what's committed, then takes in this shard's messages to
/// itself, as its self-channel does, until none are left: a step's call,
/// its run's start, the start's answer and the run's end.
fn settleTest(shard: *Shard) void {
    while (true) {
        _ = shard.applyCommitted();
        const history = deliverHistoryToSelf(shard);
        if (!deliverToSelf(shard) and !history) return;
    }
}

/// The history lane's messages to this shard itself, proposed as one
/// inbound, as its driver would: logged, so a history row's locator finds
/// it. True when there were any.
fn deliverHistoryToSelf(shard: *Shard) bool {
    const channels = @import("../contract/channels.zig");
    const ce = @import("../protocol/channel_entries.zig");
    const read: contract_view.ReadView = .{ .store = &shard.defaultPartition().store };
    const next = channels.metaOf(read, 0, .history).next_seq;
    const first = (if (channels.inOf(read, 0, .history)) |i| i.applied else 0) + 1;
    if (first >= next) return false;
    var mb: [256 * 1024]u8 = undefined;
    var w: wire_schema.Writer = .{ .buf = &mb };
    var seq = first;
    // A few at a time, and a big one alone: this harness's log ring holds
    // 256 KiB.
    while (seq < next and seq < first + 8 and (seq == first or w.written().len < 64 * 1024)) : (seq += 1) {
        var kb: [channels.OUT_KEY]u8 = undefined;
        const o = (read.get(channels.OutFam, channels.outKey(&kb, 0, .history, seq)) catch unreachable).?.v;
        ce.Message.encode(&w, .{ .slot = o.slot, .entry_type = o.entry_type, .layout_epoch = 0, .flags = o.flags, .origin_kind = o.origin_kind, .origin_ns = o.origin_ns, .payload = o.payload }) catch break;
    }
    if (seq == first) unreachable;
    const ib = std.testing.allocator.alloc(u8, w.written().len + 64) catch unreachable;
    defer std.testing.allocator.free(ib);
    const inbound = ce.Inbound.encodeInto(ib, .{ .from = 0, .lane = @backingInt(channels.Lane.history), .first_seq = first, .messages = .{ .bytes = w.written(), .count = @intCast(seq - first) } }) catch unreachable;
    _ = shard.raft_node.propose(.channel_inbound, @import("../storage/ual/entry.zig").Flags.NONE, inbound) catch unreachable;
    _ = shard.applyCommitted();
    // Delivered: trimmed from the outbox, as the driver's ack trims it.
    var tb: [ce.Trim.max_size]u8 = undefined;
    const trim = ce.Trim.encodeInto(&tb, .{ .to = 0, .lane = @backingInt(channels.Lane.history), .first = first, .through = seq - 1 }) catch unreachable;
    _ = shard.raft_node.propose(.channel_trim, @import("../storage/ual/entry.zig").Flags.NONE, trim) catch unreachable;
    _ = shard.applyCommitted();
    return true;
}

var test_inbound_index: u64 = 1 << 40;

fn deliverToSelf(shard: *Shard) bool {
    const channels = @import("../contract/channels.zig");
    const ce = @import("../protocol/channel_entries.zig");
    const part = shard.defaultPartition();
    const read: contract_view.ReadView = .{ .store = &part.store };
    const next = channels.metaOf(read, 0, .main).next_seq;
    const first = (if (channels.inOf(read, 0, .main)) |i| i.applied else 0) + 1;
    if (first >= next) return false;
    var mb: [128 * 1024]u8 = undefined;
    var w: wire_schema.Writer = .{ .buf = &mb };
    var seq = first;
    while (seq < next) : (seq += 1) {
        var kb: [channels.OUT_KEY]u8 = undefined;
        const o = (read.get(channels.OutFam, channels.outKey(&kb, 0, .main, seq)) catch unreachable).?.v;
        ce.Message.encode(&w, .{ .slot = o.slot, .entry_type = o.entry_type, .layout_epoch = 0, .flags = o.flags, .origin_kind = o.origin_kind, .origin_ns = o.origin_ns, .payload = o.payload }) catch unreachable;
    }
    var ib: [130 * 1024]u8 = undefined;
    const inbound = ce.Inbound.encodeInto(&ib, .{ .from = 0, .lane = 0, .first_seq = first, .messages = .{ .bytes = w.written(), .count = @intCast(next - first) } }) catch unreachable;
    test_inbound_index += 1;
    var h = std.mem.zeroes(@import("../storage/ual/entry.zig").Header);
    h.entry_type = @backingInt(@import("../storage/ual/entry.zig").EntryType.channel_inbound);
    h.index = test_inbound_index;
    const clock = shard.raft_node.wall_clock;
    h.timestamp_ns = clock.now_ns(clock.ctx);
    h.payload_len = @intCast(inbound.len);
    const e: @import("../storage/ual/entry.zig").Entry = .{ .header = h, .payload = inbound };
    var out = persistence_mod.Result.start(&e);
    @import("../contract/machine.zig").applyEntry(&@import("../contract/machines.zig").Channels.machine, &part.store, &part.apply_scratch, &e, &out) catch unreachable;
    // Each message is then an entry applied to the workflows, as the
    // shard's applier has it: a reply wakes its parked caller.
    for (part.store.messages.items) |*m| shard.workflow_handler.entryApplied(&m.entry, &m.result, null);
    return true;
}

/// Register a test action, with one attempt: a run whose lease runs out
/// times out.
fn registerTestAction(shard: *Shard, name: []const u8) void {
    applyTestActionEntry(shard, .action_register, test_action_entries.Register.Value{ .ns = NamespaceId.default.int(), .name = name, .owner = "", .lease_ms = 300_000, .max_attempts = 1 }, 1);
}

/// A run a worker took: its deliver applied.
fn deliverTestAction(shard: *Shard, run_id: []const u8) ?test_action_machine.Run.Value {
    const run = ActionsHandler.for_tests.run(shard, .default, run_id) orelse return null;
    applyTestActionEntry(shard, .action_deliver, test_action_entries.Deliver.Value{ .ns = NamespaceId.default.int(), .action = run.action, .run = run_id, .due_ns = run.due_ns, .holder = "w", .request_key = null, .lease_ms = 300_000 }, run.due_ns);
    return ActionsHandler.for_tests.run(shard, .default, run_id);
}

/// Complete a test action run with outcome "success".
/// Call this after advanceWorkflow parks, then call checkPendingActions to resume.
fn completeTestAction(shard: *Shard, run_id: []const u8) void {
    completeTestActionWith(shard, run_id, "success");
}

/// Complete a test action run with a specific outcome: taken by a worker,
/// then settled by it.
fn completeTestActionWith(shard: *Shard, run_id: []const u8, outcome: []const u8) void {
    completeTestActionReturning(shard, run_id, outcome, "");
}

/// `completeTestActionWith`, its run returning `result`.
fn completeTestActionReturning(shard: *Shard, run_id: []const u8, outcome: []const u8, result: []const u8) void {
    const run = deliverTestAction(shard, run_id) orelse return;
    applyTestActionEntry(shard, .action_settle, test_action_entries.Settle.Value{ .ns = NamespaceId.default.int(), .action = run.action, .run = run_id, .holder = "w", .request_key = null, .deliveries = run.deliveries, .token = run.token, .expiry_ns = run.expiry_ns, .outcome = outcome, .result = result }, run.delivered_ns + 1);
    settleTest(shard);
}

/// A test action run whose only attempt's lease ran out.
fn timeOutTestAction(shard: *Shard, run_id: []const u8) void {
    const run = deliverTestAction(shard, run_id) orelse return;
    var ib: [test_action_entries.ExpireItem.max_size]u8 = undefined;
    const item = test_action_entries.ExpireItem.encodeInto(&ib, .{ .ns = NamespaceId.default.int(), .action = run.action, .run = run_id, .expiry_ns = run.expiry_ns, .holder = "w", .request_key = null }) catch unreachable;
    applyTestActionEntry(shard, .action_expire, test_action_entries.Expire.Value{ .items = .{ .bytes = item, .count = 1 } }, run.expiry_ns);
    settleTest(shard);
}

/// For a handler built without a shard: run `run_key`'s history, the chunks
/// its own outbox holds for it then its pending events, oldest first. The
/// events point into the store and `events`' allocator's arena-less copies
/// are not made: good until the next apply.
fn appliedHistoryForTest(handler: *WorkflowHandler, run_key: []const u8, events: *std.ArrayListUnmanaged(WorkflowHandler.HistoryEvent)) !void {
    const channels = @import("../contract/channels.zig");
    const a = handler.def_scratch.allocator();
    const read = handler.defsRead();
    var pb: [channels.CHAN_KEY]u8 = undefined;
    var got: std.ArrayListUnmanaged(WorkflowHandler.SeqEvent) = .empty;
    var it = read.range(channels.OutFam, channels.outPrefix(&pb, 0, .history));
    while (try it.next()) |item| {
        var diag: wire_schema.Diagnostic = .{};
        const c = try @import("../protocol/history_entries.zig").Chunk.decodeAll(try a.dupe(u8, item.value.v.payload), &diag);
        if (!std.mem.eql(u8, c.run, keyName(run_key))) continue;
        try history_read.decodeRecords(a, c.records, .{}, &got);
    }
    const rec = runs_machine.runOf(read, run_key).?;
    try history_read.decodeRecords(a, rec.hist_pending, .{}, &got);
    for (got.items) |e| try events.append(testing.allocator, .{ .event_type_owned = e.event_type, .detail_owned = e.detail, .timestamp_ms = e.timestamp_ms });
}

/// Create a minimal test shard with an actions handler for unit tests.
/// Only `actions_handler` is usable — all other fields are undefined.
const test_shard_layout = @import("../node/layout.zig").Layout.forTest(1);

fn createTestShard(actions: *ActionsHandler) !Shard {
    const RaftNode = @import("../raft/node.zig").RaftNode;
    var shard: Shard = undefined;
    shard.id = 0;
    shard.allocator = std.testing.allocator;
    shard.actions_handler = actions;
    shard.peer_shards = null;
    shard.peer_mailboxes = null;
    // `Shard = undefined` means field defaults do not apply — anything the code
    // under test reads must be assigned here or it holds garbage.
    shard.metrics_registry = null;
    shard.shard_metrics = null;
    shard.offline = null;
    shard.halted = null;
    shard.duties = .{};
    shard.node_health = &.{};
    shard.marker = .{};
    shard.skips = .{};
    shard.skip_scan_from = 0;
    shard.diverged_damage = null;
    shard.offline_published = .init(false);
    shard.snapshot_window = null;
    shard.snapshot_writer = null;
    shard.snapshot_flushes = 0;
    shard.snapshot_memory = 0;
    shard.hold_sync_flush = false;
    shard.test_bar = 0;
    shard.snapshot_skips_leader_not_ready = 0;
    shard.snapshot_backlog_through = 0;
    shard.snapshot_cooling_until_ms = 0;
    shard.replica.diverged = false;
    shard.losses = .{};
    const raft_node = try std.testing.allocator.create(RaftNode);
    // Room for an entry at the payload limit, which a 64 KiB ring can't hold.
    raft_node.* = try RaftNode.init(std.testing.allocator, 1, 0, 256 * 1024, .{});
    try raft_node.bootstrap();
    shard.raft_node = raft_node;
    shard.raft_network = null;
    shard.layout = &test_shard_layout;
    shard.router = test_shard_layout.router(0);
    shard.run_id_gen = .{};
    shard.waiter_pool = try waiter_pool_mod.WaiterPool.init(std.testing.allocator);
    // The one applier needs a partition to append to (whose store holds
    // the actions), and the copy buffer it reads committed entries through.
    const partition = try std.testing.allocator.create(Partition);
    partition.* = try Partition.init(std.testing.allocator, 0, 256 * 1024, 0);
    const partitions = try std.testing.allocator.alloc(*Partition, 1);
    partitions[0] = partition;
    shard.partitions = partitions;
    shard.apply_buf = try std.testing.allocator.alloc(u8, @import("../protocol/limits.zig").MAX_LOG_ENTRY_PAYLOAD);
    shard.entry_buf = try std.testing.allocator.alloc(u8, persistence_mod.MAX_PERSIST_PAYLOAD);
    shard.scratch = try @import("../node/scratch.zig").Scratch.init(std.testing.allocator, shard_mod.SCRATCH_SIZE);
    shard.durability = .async_flush;
    // No disk in this harness: the apply loop's async-flush gap check reads
    // durable_log, so it must be null, not the `undefined` garbage above.
    shard.durable_log = null;
    shard.pending = try std.testing.allocator.alloc(shard_mod.Pending, shard_mod.PENDING_SLOTS);
    @memset(shard.pending, .{});
    shard.pending_count = 0;
    shard.applying = false;
    shard.last_entry_applied = true;
    shard.wake_workers = false;
    shard.replies_held = 0;
    shard.forward_count = 0;
    // A write's entry carries its namespace's id, from the node's table.
    const namespaces = try std.testing.allocator.create(NamespaceHandler);
    namespaces.* = try NamespaceHandler.init(std.testing.allocator);
    shard.namespace_handler = namespaces;
    // Its sink bookkeeping sees every KV and stream entry that applies.
    const processing = try std.testing.allocator.create(@import("../processing/handler.zig").ProcessingHandler);
    processing.* = @import("../processing/handler.zig").ProcessingHandler.init(std.testing.allocator);
    shard.processing_handler = processing;
    // One group of one: a step's call sends to this shard itself, held to
    // its outbox caps like any send.
    partition.store.place = .{ .group = 0, .count = 1 };
    // A run's history is read through its stream handler.
    const streams = try std.testing.allocator.create(StreamHandler);
    streams.* = StreamHandler.init(std.testing.allocator, partition);
    shard.stream_handler = streams;
    shard.channel = try @import("../contract/channel_driver.zig").Driver.init(std.testing.allocator, 0, 1);
    shard.outbox_caps = .{};
    return shard;
}

fn destroyTestShard(shard: *Shard) void {
    shard.stream_handler.deinit();
    std.testing.allocator.destroy(shard.stream_handler);
    shard.channel.deinit();
    shard.waiter_pool.deinit(std.testing.allocator);
    shard.raft_node.deinit();
    std.testing.allocator.destroy(shard.raft_node);
    shard.partitions[0].deinit();
    std.testing.allocator.destroy(shard.partitions[0]);
    std.testing.allocator.free(shard.partitions);
    std.testing.allocator.free(shard.apply_buf);
    std.testing.allocator.free(shard.entry_buf);
    shard.scratch.deinit(std.testing.allocator);
    std.testing.allocator.free(shard.pending);
    shard.namespace_handler.deinit();
    std.testing.allocator.destroy(shard.namespace_handler);
    shard.processing_handler.deinit();
    std.testing.allocator.destroy(shard.processing_handler);
}

fn createTestRun(handler: *WorkflowHandler, ns_key: []const u8, run_id: []const u8, wf_name: []const u8) void {
    createTestRunWithInput(handler, ns_key, run_id, wf_name, "{}");
}

/// A running run of `wf_name`, at its start: applied as a shard applies
/// its start.
fn createTestRunWithInput(handler: *WorkflowHandler, ns_key: []const u8, run_id: []const u8, wf_name: []const u8, input: []const u8) void {
    _ = run_id; // the key's
    const buf = handler.allocator.alloc(u8, 64 + wf_name.len + input.len) catch @panic("out of memory");
    defer handler.allocator.free(buf);
    // No event, no idempotency key.
    const value = (runs_machine.Start{ .workflow = wf_name, .version = "1.0.0", .status = .running, .event = "", .idem = null, .input = input }).encode(buf).?;
    var out: Result = .{};
    handler.replayStart(ns_key, value, 0, &out) catch |err| std.debug.panic("test run not started: {s}", .{@errorName(err)});
    _ = handler.inspect(ns_key) orelse std.debug.panic("test run not started", .{});
}

fn createTestDef(handler: *WorkflowHandler, ns_key: []const u8, name: []const u8, yaml: []const u8) void {
    _ = name; // the key's
    var out: Result = .{};
    handler.replayCreate(ns_key, yaml, 0, 0, &out) catch |err| std.debug.panic("test definition not created: {s}", .{@errorName(err)});
}

test "a producer's start leaves its run to step; its first step is logged, and the run waits on its call once that applies" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    registerTestAction(&shard, "step-a");
    registerTestAction(&shard, "step-b");
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);

    // Proposed, not yet applied: there is no run to step.
    _ = try handler.proposeStart(&shard, .default, "run-p", "test-wf", "latest", "{}", null, "schedule_started", null);
    handler.advanceStartedRuns(&shard);
    try testing.expect(!handler.to_step.contains(testKey(.default, "run-p")));
    try testing.expectEqual(@as(u32, 0), handler.runs.count());

    // Applied: the run it created is one to step.
    settleTest(&shard);
    try testing.expect(handler.to_step.contains(testKey(.default, "run-p")));
    // Its step logged: not taken again while that may apply.
    handler.advanceStartedRuns(&shard);
    try testing.expectEqual(@as(?u64, 0), handler.stepping.get(testKey(.default, "run-p")));
    try testing.expectEqual(@as(u32, 0), handler.runs.count());
    // Applied: it waits on its call, on every replica alike.
    settleTest(&shard);
    try testing.expect(!handler.to_step.contains(testKey(.default, "run-p")));
    try testing.expect(handler.parked.contains(testKey(.default, "run-p")));
    const run = handler.inspect(testKey(.default, "run-p")).?;
    try testing.expectEqual(WorkflowHandler.RunStatus.waiting, run.status);
    try testing.expectEqual(@as(u64, 1), run.rev);
    try testing.expect(run.pending_action_run_id_owned != null);
}

const test_parent_json =
    \\{"kind":"Workflow","name":"par-wf","version":"1.0.0",
    \\"start":{"run":"@workflow/kid-wf","transitions":{"success":"flo.Completed","failure":"flo.Failed"}}}
;

const test_kid_json =
    \\{"kind":"Workflow","name":"kid-wf","version":"1.0.0",
    \\"start":{"run":"@actions/step-a","transitions":{"success":"flo.Completed","failure":"flo.Failed"}}}
;

/// Takes every pending child's start: the duty proposes it, and its call
/// hears.
fn startTestChildren(handler: *WorkflowHandler, shard: *Shard) void {
    for (0..3) |_| {
        handler.checkPendingActions(shard);
        settleTest(shard);
    }
}

test "a child pinned to a version starts that version, and one pinned to a version its shard doesn't hold is refused, as not found" {
    const allocator = testing.allocator;
    // The child definition is at 1.0.0.
    for ([_][]const u8{ "1.0.0", "9.9.9" }) |pin| {
        var handler = WorkflowHandler.init(allocator);
        defer handler.deinit();
        var actions = ActionsHandler.init(allocator);
        defer actions.deinit();
        var shard = try createTestShard(&actions);
        defer destroyTestShard(&shard);
        handler.store = &shard.defaultPartition().store;
        handler.history = shard.stream_handler;
        shard.workflow_handler = &handler;
        registerTestAction(&shard, "step-a");
        var jb: [512]u8 = undefined;
        const parent_json = try std.fmt.bufPrint(&jb,
            \\{{"kind":"Workflow","name":"par-wf","version":"1.0.0",
            \\"start":{{"run":"@workflow/kid-wf:{s}","transitions":{{"success":"flo.Completed","failure":"flo.Failed","target_not_found":"flo.Failed"}}}}}}
        , .{pin});
        createTestDef(&handler, testKey(.default, "par-wf"), "par-wf", parent_json);
        createTestDef(&handler, testKey(.default, "kid-wf"), "kid-wf", test_kid_json);
        createTestRun(&handler, testKey(.default, "par"), "par", "par-wf");
        handler.advanceWorkflow(&shard, testKey(.default, "par"));
        settleTest(&shard);
        startTestChildren(&handler, &shard);
        const parent = handler.inspect(testKey(.default, "par")).?.*;
        if (std.mem.eql(u8, pin, "1.0.0")) {
            // The child runs, at its pinned version.
            try testing.expectEqual(WorkflowHandler.RunStatus.waiting, parent.status);
            const kid_key = handler.nsKey(.default, parent.pending_action_run_id_owned.?).?;
            defer allocator.free(kid_key);
            try testing.expectEqualStrings("1.0.0", handler.inspect(kid_key).?.*.workflow_version_owned);
        } else {
            // No run, and the parent's step says which.
            try testing.expectEqual(@as(usize, 1), handler.runCount());
            var said = false;
            for (parent.history.items) |evt| {
                if (std.mem.eql(u8, evt.event_type_owned, "child_not_found") and std.mem.eql(u8, evt.detail_owned, "kid-wf:9.9.9")) said = true;
            }
            try testing.expect(said);
        }
    }
}

/// An allocator that has no room for `most` bytes or more at once.
const NoLarge = struct {
    child: std.mem.Allocator,
    most: usize,

    fn allocator(self: *NoLarge) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }

    fn alloc(ptr: *anyopaque, len: usize, al: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *NoLarge = @ptrCast(@alignCast(ptr));
        return if (len >= self.most) null else self.child.rawAlloc(len, al, ra);
    }
    fn resize(ptr: *anyopaque, m: []u8, al: std.mem.Alignment, n: usize, ra: usize) bool {
        const self: *NoLarge = @ptrCast(@alignCast(ptr));
        return self.child.rawResize(m, al, n, ra);
    }
    fn remap(ptr: *anyopaque, m: []u8, al: std.mem.Alignment, n: usize, ra: usize) ?[*]u8 {
        const self: *NoLarge = @ptrCast(@alignCast(ptr));
        return self.child.rawRemap(m, al, n, ra);
    }
    fn free(ptr: *anyopaque, m: []u8, al: std.mem.Alignment, ra: usize) void {
        const self: *NoLarge = @ptrCast(@alignCast(ptr));
        self.child.rawFree(m, al, ra);
    }
};

test "a step whose call can't be made fails with its reason in the run's history; one whose call has no memory isn't decided" {
    const allocator = testing.allocator;
    const Case = struct { input: usize = 2, version: usize = 0, short: bool = false, event: ?[]const u8, why: []const u8 };
    for ([_]Case{
        .{ .input = ae.MAX_INPUT + 1, .event = "step_call_too_large", .why = "input too large to log" },
        .{ .version = ae.MAX_VERSION + 1, .event = "step_call_too_large", .why = "a name or version is longer than a call may carry" },
        .{ .short = true, .event = null, .why = "no memory" },
    }) |c| {
        errdefer std.debug.print("case: {s}\n", .{c.why});
        var handler = WorkflowHandler.init(allocator);
        defer handler.deinit();
        var actions = ActionsHandler.init(allocator);
        defer actions.deinit();
        var shard = try createTestShard(&actions);
        defer destroyTestShard(&shard);
        handler.store = &shard.defaultPartition().store;
        handler.history = shard.stream_handler;
        shard.workflow_handler = &handler;
        createTestDef(&handler, testKey(.default, "par-wf"), "par-wf", test_parent_json);
        createTestRun(&handler, testKey(.default, "par"), "par", "par-wf");
        const run: *WorkflowHandler.RunRecord = @constCast(handler.inspect(testKey(.default, "par")).?);
        const text = try allocator.alloc(u8, c.input + c.version);
        defer allocator.free(text);
        @memset(text, '1');

        const before = run.history.items.len;
        var none: NoLarge = .{ .child = allocator, .most = ae.Call.max_size };
        if (c.short) handler.allocator = none.allocator();
        const outcome = handler.callStep(&shard, run, .workflow, "kid-wf", text[c.input..], text[0..c.input], "start", .default, false, 0);
        handler.allocator = allocator;
        // What ran out isn't logged, and its run waits.
        try testing.expectEqual(c.event == null, handler.ranOut(run));
        const event = c.event orelse {
            try testing.expectEqual(@as(?[]const u8, null), outcome);
            try testing.expectEqual(before, run.history.items.len);
            continue;
        };
        try testing.expectEqualStrings(definition.StepOutcome.execution_failure, outcome.?);
        try testing.expectEqual(before + 1, run.history.items.len);
        try testing.expectEqualStrings(event, run.history.items[before].event_type_owned);
        try testing.expectEqualStrings(c.why, run.history.items[before].detail_owned);
    }
}

test "a schedule starts runs with the longest input and name it may have" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    const input: [parser.MAX_SCHEDULE_INPUT]u8 = @splat('1');
    const name: [WorkflowHandler.MAX_WORKFLOW_NAME_LEN]u8 = @splat('w');
    try handler.registerSchedule(.default, &name, .{ .interval_ms = 3_600_000, .max_concurrent = 0, .input = &input }, @import("stdx").time.milliTimestamp() - 1000);
    const before = shard.raft_node.log.lastIndex();
    handler.tickSchedules(&shard);
    try testing.expectEqual(before + 1, shard.raft_node.log.lastIndex());
}

test "a child whose run id another run already holds is refused, not proposed for ever, and its parent fails" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    registerTestAction(&shard, "step-a");
    createTestDef(&handler, testKey(.default, "par-wf"), "par-wf", test_parent_json);
    createTestDef(&handler, testKey(.default, "kid-wf"), "kid-wf", test_kid_json);
    createTestRun(&handler, testKey(.default, "par"), "par", "par-wf");
    handler.advanceWorkflow(&shard, testKey(.default, "par"));
    settleTest(&shard);
    // Before its start, a run already holds the child's id.
    const kid_id = try allocator.dupe(u8, handler.inspect(testKey(.default, "par")).?.*.pending_action_run_id_owned.?);
    defer allocator.free(kid_id);
    const kid_key = handler.nsKey(.default, kid_id).?;
    defer allocator.free(kid_key);
    createTestRun(&handler, kid_key, kid_id, "kid-wf");
    const raft = shard.raft_node;
    const before = raft.log.lastIndex();
    startTestChildren(&handler, &shard);
    var i = before + 1;
    while (i <= raft.log.lastIndex()) : (i += 1) try testing.expect(raft.log.getEntry(i).?.header.entry_type != @backingInt(entry_mod.EntryType.workflow_start));
    try testing.expect(children_mod.parentOf(.{ .store = &shard.defaultPartition().store }, .default, kid_id) == null);
    const parent = handler.inspect(testKey(.default, "par")).?.*;
    try testing.expectEqual(WorkflowHandler.RunStatus.failed, parent.status);
    var refused = false;
    for (parent.history.items) |evt| {
        if (std.mem.eql(u8, evt.event_type_owned, "child_refused")) refused = true;
    }
    try testing.expect(refused);
}

test "a pending child's start is proposed once while it may apply, and a second start of its run applies nothing" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    registerTestAction(&shard, "step-a");
    createTestDef(&handler, testKey(.default, "par-wf"), "par-wf", test_parent_json);
    createTestDef(&handler, testKey(.default, "kid-wf"), "kid-wf", test_kid_json);
    createTestRun(&handler, testKey(.default, "par"), "par", "par-wf");
    handler.advanceWorkflow(&shard, testKey(.default, "par"));
    settleTest(&shard);
    // The child's start is pending; two passes propose it once.
    const raft = shard.raft_node;
    const before = raft.log.lastIndex();
    handler.checkPendingActions(&shard);
    handler.checkPendingActions(&shard);
    var starts: usize = 0;
    var i = before + 1;
    while (i <= raft.log.lastIndex()) : (i += 1) {
        if (raft.log.getEntry(i).?.header.entry_type == @backingInt(entry_mod.EntryType.workflow_start)) starts += 1;
    }
    try testing.expectEqual(@as(usize, 1), starts);
    // A new term's leader proposes it again before the first applied: the
    // second start of the same run applies nothing.
    handler.child_starting_term = 0;
    handler.checkPendingActions(&shard);
    settleTest(&shard);
    try testing.expectEqual(@as(usize, 2), handler.runCount());
    const parent = handler.inspect(testKey(.default, "par")).?.*;
    try testing.expectEqual(calls_mod.State.started, WorkflowHandler.callOf(&shard, &parent, parent.pending_action_run_id_owned.?).?.state);
}

test "a parent's child is called, started by the child's shard, and its end told back: the parent resumes once the end commits, not when it is proposed" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    registerTestAction(&shard, "step-a");
    createTestDef(&handler, testKey(.default, "par-wf"), "par-wf", test_parent_json);
    createTestDef(&handler, testKey(.default, "kid-wf"), "kid-wf", test_kid_json);
    createTestRun(&handler, testKey(.default, "par"), "par", "par-wf");
    handler.advanceWorkflow(&shard, testKey(.default, "par"));
    settleTest(&shard);
    startTestChildren(&handler, &shard);
    const parent = handler.inspect(testKey(.default, "par")).?.*;
    try testing.expectEqual(WorkflowHandler.RunStatus.waiting, parent.status);
    try testing.expectEqual(ae.CallKind.workflow, parent.pending_call_kind);
    const kid_id = parent.pending_action_run_id_owned.?;
    try testing.expectEqual(calls_mod.State.started, WorkflowHandler.callOf(&shard, &parent, kid_id).?.state);
    // The child ran its step; its end is proposed, not applied.
    const kid_key = handler.nsKey(.default, kid_id).?;
    defer allocator.free(kid_key);
    testEndProposed(&handler, &shard, kid_key, .completed, "flo.Completed");
    handler.checkPendingActions(&shard);
    try testing.expectEqual(WorkflowHandler.RunStatus.waiting, handler.inspect(testKey(.default, "par")).?.*.status);
    // Applied: its end reaches the call, and the parent resumes and ends.
    settleTest(&shard);
    handler.checkPendingActions(&shard);
    settleTest(&shard);
    const resumed = handler.inspect(testKey(.default, "par")).?.*;
    try testing.expectEqual(WorkflowHandler.RunStatus.completed, resumed.status);
    var completed = false;
    for (resumed.history.items) |evt| {
        if (std.mem.eql(u8, evt.event_type_owned, "child_completed")) completed = true;
    }
    try testing.expect(completed);
    // Its parent record is gone.
    try testing.expect(children_mod.parentOf(.{ .store = &shard.defaultPartition().store }, .default, kid_id) == null);
}

// The step executor tests step runs directly: after each step they apply
// what it proposed, as the shard's tick does.
test "step executor: linear workflow completes via action invocation" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();

    // Set up actions handler with test WASM actions
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    registerTestAction(&shard, "step-a");
    registerTestAction(&shard, "step-b");

    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    createTestRun(&handler, testKey(.default, "run-1"), "run-1", "test-wf");

    try testing.expectEqual(@as(usize, 1), handler.runCount());

    // Phase 1: advance invokes step-a asynchronously, workflow parks
    handler.advanceWorkflow(&shard, testKey(.default, "run-1"));
    settleTest(&shard);
    {
        const run = handler.inspect(testKey(.default, "run-1")).?;
        try testing.expectEqual(WorkflowHandler.RunStatus.waiting, run.status);
        // Complete step-a with "success"
        completeTestAction(&shard, run.pending_action_run_id_owned.?);
    }

    // Phase 2: checkPendingActions resumes step-a, advances to step-b (parks again)
    handler.checkPendingActions(&shard);
    settleTest(&shard);
    {
        const run = handler.inspect(testKey(.default, "run-1")).?;
        try testing.expectEqual(WorkflowHandler.RunStatus.waiting, run.status);
        // Complete step-b with "success"
        completeTestAction(&shard, run.pending_action_run_id_owned.?);
    }

    // Phase 3: checkPendingActions resumes step-b, workflow completes
    handler.checkPendingActions(&shard);
    settleTest(&shard);

    const run = handler.inspect(testKey(.default, "run-1")).?.*;
    try testing.expectEqual(WorkflowHandler.RunStatus.completed, run.status);
    try testing.expect(run.completed_at_ms != null);
    // History should have: step_started(start), action_completed, step_completed(start),
    // step_started(step_b), action_completed, step_completed(step_b), workflow_completed
    try testing.expect(run.history.items.len >= 5);
    // Step outputs should be tracked
    try testing.expect(run.step_outputs != null);
}

test "step executor: wait_for_signal parks run" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();

    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    registerTestAction(&shard, "init");

    createTestDef(&handler, testKey(.default, "wait-wf"), "wait-wf", test_wait_workflow_json);
    createTestRun(&handler, testKey(.default, "run-2"), "run-2", "wait-wf");

    // Phase 1: advance invokes init action, parks
    handler.advanceWorkflow(&shard, testKey(.default, "run-2"));
    settleTest(&shard);
    {
        const run = handler.inspect(testKey(.default, "run-2")).?;
        try testing.expectEqual(WorkflowHandler.RunStatus.waiting, run.status);
        // Complete init with success so workflow transitions to wait_approval
        completeTestAction(&shard, run.pending_action_run_id_owned.?);
    }

    // Phase 2: checkPendingActions resumes init, workflow transitions to wait_approval (parks for signal)
    handler.checkPendingActions(&shard);
    settleTest(&shard);

    const run = handler.inspect(testKey(.default, "run-2")).?.*;
    // Should be waiting for approval signal after init → wait_approval
    try testing.expectEqual(WorkflowHandler.RunStatus.waiting, run.status);
    try testing.expect(run.wait_signal_type_owned != null);
    try testing.expectEqualStrings("approval", run.wait_signal_type_owned.?);
}

test "step executor: signal resumes waiting workflow" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();

    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    registerTestAction(&shard, "init");

    createTestDef(&handler, testKey(.default, "wait-wf"), "wait-wf", test_wait_workflow_json);
    createTestRun(&handler, testKey(.default, "run-3"), "run-3", "wait-wf");

    // Advance until init parks, then complete it
    handler.advanceWorkflow(&shard, testKey(.default, "run-3"));
    settleTest(&shard);
    {
        const run = handler.inspect(testKey(.default, "run-3")).?;
        completeTestAction(&shard, run.pending_action_run_id_owned.?);
    }
    // Resume init → transitions to wait_approval → parks for signal
    handler.checkPendingActions(&shard);
    settleTest(&shard);
    {
        const run = handler.inspect(testKey(.default, "run-3")).?.*;
        try testing.expectEqual(WorkflowHandler.RunStatus.waiting, run.status);
    }

    // A client's signal of the type it waits for: logged with the step it
    // resumes, following the success transition to flo.Completed.
    var conn = try Connection.init(allocator, -1, 0, 0);
    defer conn.deinit();
    const value = [_]u8{ 8, 0 } ++ "approval".*;
    // Logged: the run wakes when it applies, and takes its next step.
    try testing.expect(handler.handleSignal(&shard, &conn, makeRequest(.workflow_signal, "run-3", &value)) != null);
    settleTest(&shard);
    handler.advanceStartedRuns(&shard);
    settleTest(&shard);

    const run = handler.inspect(testKey(.default, "run-3")).?.*;
    try testing.expectEqual(WorkflowHandler.RunStatus.completed, run.status);
}

test "step executor: missing definition does not crash" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();

    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;

    // No definition registered
    createTestRun(&handler, testKey(.default, "run-4"), "run-4", "nonexistent-wf");

    // No definition to step by: it fails, saying so, rather than waiting
    // for good.
    handler.advanceWorkflow(&shard, testKey(.default, "run-4"));
    settleTest(&shard);

    const run = handler.inspect(testKey(.default, "run-4")).?;
    try testing.expectEqual(WorkflowHandler.RunStatus.failed, run.status);
    try testing.expectEqualStrings("workflow definition not found", run.history.items[run.history.items.len - 1].detail_owned);
}

test "a call whose action isn't registered is asked for again after 5 s, doubling to a minute" {
    try testing.expectEqual(@as(u64, 5_000), WorkflowHandler.callRetryMs(1));
    try testing.expectEqual(@as(u64, 10_000), WorkflowHandler.callRetryMs(2));
    try testing.expectEqual(@as(u64, 40_000), WorkflowHandler.callRetryMs(4));
    try testing.expectEqual(@as(u64, 60_000), WorkflowHandler.callRetryMs(5));
    try testing.expectEqual(@as(u64, 60_000), WorkflowHandler.callRetryMs(400));
}

test "a leader drops the calls whose workflow run has ended, and keeps a waiting run's" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    actions.missing_action_wait_ms = 3_600_000;
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    // Two runs waiting on calls of an action not registered; one then ends,
    // its call left behind.
    var callees: [2][]const u8 = undefined;
    for ([_][]const u8{ "run-live", "run-ended" }, &callees) |id, *callee| {
        var kb: [32]u8 = undefined;
        const key = writeKey(&kb, .default, id);
        createTestRun(&handler, key, id, "test-wf");
        handler.advanceWorkflow(&shard, key);
        settleTest(&shard);
        callee.* = try allocator.dupe(u8, handler.inspect(key).?.pending_action_run_id_owned.?);
    }
    defer for (callees) |c| allocator.free(c);
    testEnd(&handler, &shard, testKey(.default, "run-ended"), .cancelled, "stop");
    const read: contract_view.ReadView = .{ .store = &shard.defaultPartition().store };
    const slot = calls_mod.callerSlot(.default, "test-wf");
    try testing.expect(calls_mod.callOf(read, .default, slot, callees[1]) != null);

    handler.checkPendingActions(&shard);
    settleTest(&shard);
    try testing.expect(calls_mod.callOf(read, .default, slot, callees[0]) != null);
    try testing.expect(calls_mod.callOf(read, .default, slot, callees[1]) == null);
}

test "step executor: a step whose action's outbox is at its cap waits for room, and calls once there is" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    registerTestAction(&shard, "step-a");
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    createTestRun(&handler, testKey(.default, "run-1"), "run-1", "test-wf");
    createTestRun(&handler, testKey(.default, "run-2"), "run-2", "test-wf");
    // The first run's call leaves its start in the outbox, untrimmed.
    handler.advanceWorkflow(&shard, testKey(.default, "run-1"));
    settleTest(&shard);
    try testing.expect(handler.inspect(testKey(.default, "run-1")).?.pending_action_run_id_owned != null);
    // One byte a channel: the second's step waits on its timer, its step
    // logged with no call.
    shard.outbox_caps = .{ .other = .{ .shard = 1 << 30, .channel = 1 } };
    const before = shard.raft_node.log.lastIndex();
    handler.advanceWorkflow(&shard, testKey(.default, "run-2"));
    try testing.expectEqual(before + 1, shard.raft_node.log.lastIndex());
    settleTest(&shard);
    const held = handler.inspect(testKey(.default, "run-2")).?;
    try testing.expect(held.waiting_for_room);
    try testing.expect(held.pending_action_run_id_owned == null);
    try testing.expect(held.poll_next_at_ms > 0);
    // Room again: its next try calls.
    shard.outbox_caps = .{};
    handler.advanceWorkflow(&shard, testKey(.default, "run-2"));
    settleTest(&shard);
    try testing.expect(handler.inspect(testKey(.default, "run-2")).?.pending_action_run_id_owned != null);
}

test "step executor: a full sink target on its action's shard holds no step; the step's own lane's pressure does" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    registerTestAction(&shard, "step-a");
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    createTestRun(&handler, testKey(.default, "run-1"), "run-1", "test-wf");
    createTestRun(&handler, testKey(.default, "run-2"), "run-2", "test-wf");
    const now = @import("stdx").time.monotonicMs();
    const Lane = @import("../contract/channels.zig").Lane;
    // The action's shard (this one) has a sink target full, as its answers
    // on the sink lane say: a step's call starts on the main lane, so it
    // calls.
    const sink = &shard.channel.peers[0].lanes[@backingInt(Lane.sink)];
    sink.pressure[0] = .{ .shard = 0, .cause = @backingInt(@import("../contract/channel_driver.zig").Cause.target_full) };
    sink.pressure_len = 1;
    sink.pressure_ms = now;
    handler.advanceWorkflow(&shard, testKey(.default, "run-1"));
    settleTest(&shard);
    try testing.expect(handler.inspect(testKey(.default, "run-1")).?.pending_action_run_id_owned != null);
    // The same said on the main lane holds the next step.
    const main = &shard.channel.peers[0].lanes[@backingInt(Lane.main)];
    main.pressure = sink.pressure;
    main.pressure_len = 1;
    main.pressure_ms = now;
    handler.advanceWorkflow(&shard, testKey(.default, "run-2"));
    settleTest(&shard);
    const held = handler.inspect(testKey(.default, "run-2")).?;
    try testing.expect(held.waiting_for_room);
    try testing.expect(held.pending_action_run_id_owned == null);
}

test "step executor: a step whose action isn't registered doesn't give up while it asks again" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    createTestRun(&handler, testKey(.default, "run-r"), "run-r", "test-wf");
    // A wait already over the moment it's answered.
    actions.missing_action_wait_ms = 1;
    handler.advanceWorkflow(&shard, testKey(.default, "run-r"));
    settleTest(&shard);
    @import("stdx").time.sleep(2 * std.time.ns_per_ms);
    // It asks again, and the retry isn't applied yet: the start may still
    // go out, so the step waits for it rather than give up under it.
    const run = handler.takeRun(&shard, testKey(.default, "run-r")).?;
    const rid = run.pending_action_run_id_owned.?;
    _ = handler.retryCall(&shard, run, rid, WorkflowHandler.callOf(&shard, run, rid).?, @import("stdx").time.milliTimestamp());
    try testing.expect(run.call_retry_index > shard.raft_node.last_applied);
    // Logged with the decision's step, as the duty would.
    _ = handler.commitRun(&shard, testKey(.default, "run-r"));
    handler.checkPendingActions(&shard);
    try testing.expectEqual(WorkflowHandler.RunStatus.waiting, handler.inspect(testKey(.default, "run-r")).?.status);
    // Applied, and answered again (no action): now it gives up.
    settleTest(&shard);
    handler.checkPendingActions(&shard);
    settleTest(&shard);
    try testing.expectEqual(WorkflowHandler.RunStatus.failed, handler.inspect(testKey(.default, "run-r")).?.status);
}

test "step executor: a call asked for again waits while its action's outbox has no room" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    createTestRun(&handler, testKey(.default, "run-q"), "run-q", "test-wf");
    handler.advanceWorkflow(&shard, testKey(.default, "run-q"));
    settleTest(&shard);
    const run = handler.takeRun(&shard, testKey(.default, "run-q")).?;
    defer handler.dropRun(testKey(.default, "run-q"));
    const rid = run.pending_action_run_id_owned.?;
    try testing.expectEqual(calls_mod.State.no_action, WorkflowHandler.callOf(&shard, run, rid).?.state);
    // No room: nothing is proposed.
    shard.outbox_caps = .{ .other = .{ .shard = 0, .channel = 1 << 30 } };
    const before = shard.raft_node.log.lastIndex();
    _ = handler.retryCall(&shard, run, rid, WorkflowHandler.callOf(&shard, run, rid).?, @import("stdx").time.milliTimestamp());
    try testing.expectEqual(before, shard.raft_node.log.lastIndex());
    try testing.expectEqual(@as(u64, 0), run.call_retry_index);
    // Room: it is.
    shard.outbox_caps = .{};
    _ = handler.retryCall(&shard, run, rid, WorkflowHandler.callOf(&shard, run, rid).?, @import("stdx").time.milliTimestamp());
    try testing.expectEqual(before + 1, shard.raft_node.log.lastIndex());
}

/// Run `key` waiting on a call whose action isn't registered, applied, with
/// a wait long enough that only its retries are due.
fn retryDueRun(handler: *WorkflowHandler, shard: *Shard, actions: *ActionsHandler, key: []const u8, run_id: []const u8) void {
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = handler;
    actions.missing_action_wait_ms = 600_000;
    createTestDef(handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    createTestRun(handler, key, run_id, "test-wf");
    handler.advanceWorkflow(shard, key);
    settleTest(shard);
}

/// How many call retries are logged after `from`.
fn retriesSince(shard: *Shard, from: u64) usize {
    var n: usize = 0;
    var i = from + 1;
    while (i <= shard.raft_node.log.lastIndex()) : (i += 1) {
        const e = shard.raft_node.log.getEntry(i) orelse continue;
        if (e.header.entry_type == @backingInt(entry_mod.EntryType.step_call_retry)) n += 1;
    }
    return n;
}

/// One look at `key` as the call pass takes it, its step refused: the copy
/// goes, logging nothing. True when it stepped.
fn refusedCallPass(handler: *WorkflowHandler, shard: *Shard, key: []const u8, now_ms: i64) !bool {
    switch (handler.callWork(shard, key, now_ms)) {
        .step => {
            const run = handler.takeRun(shard, key).?;
            try testing.expect(!handler.callSettled(shard, run, run.pending_action_run_id_owned.?, now_ms));
            handler.dropRun(key);
            return true;
        },
        else => return false,
    }
}

test "step executor: a call's retry is logged once while its step is refused, until it applies" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    const key = testKey(.default, "run-r");
    retryDueRun(&handler, &shard, &actions, key, "run-r");
    var registry = std.meta.Child(std.meta.Child(@TypeOf(shard.metrics_registry))).init(allocator);
    defer registry.deinit();
    shard.metrics_registry = &registry;
    defer shard.metrics_registry = null;
    const due = @import("stdx").time.milliTimestamp() + 60_000;
    const before = shard.raft_node.log.lastIndex();
    // Nothing applies meanwhile: one pass steps and retries, the rest wait.
    var stepped: usize = 0;
    for (0..50) |_| {
        if (try refusedCallPass(&handler, &shard, key, due)) stepped += 1;
    }
    try testing.expectEqual(@as(usize, 1), stepped);
    try testing.expectEqual(@as(usize, 1), retriesSince(&shard, before));
    try testing.expectEqual(@as(u64, 1), registry.workflow.action_call_retries_total.load(.monotonic));
    // The pass that next looks at it leaves it out of every set: nothing
    // to wake for until the retry applies.
    handler.checkPendingActionsAt(&shard, due);
    try testing.expect(!handler.call_dirty.contains(key));
    try testing.expect(handler.call_timer.get(key) == null);
    try testing.expectEqual(@as(usize, 0), handler.timers.count());
    try testing.expectEqual(@as(usize, 1), retriesSince(&shard, before));
    // Asked directly, the step waits for it and proposes nothing.
    const run = handler.takeRun(&shard, key).?;
    const logged = shard.raft_node.log.lastIndex();
    try testing.expect(!handler.callSettled(&shard, run, run.pending_action_run_id_owned.?, due));
    try testing.expectEqual(logged, shard.raft_node.log.lastIndex());
    handler.dropRun(key);
    // Applied: forgotten. Its note is still to log, and the next retry
    // waits for its backoff.
    settleTest(&shard);
    const applied = shard.raft_node.log.lastIndex();
    for (0..10) |_| _ = try refusedCallPass(&handler, &shard, key, @import("stdx").time.milliTimestamp());
    try testing.expectEqual(@as(usize, 0), retriesSince(&shard, applied));
    try testing.expectEqual(@as(usize, 0), handler.call_retrying.count());
}

test "step executor: a call's retry is logged once while apply lags behind the pass" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    const key = testKey(.default, "run-l");
    retryDueRun(&handler, &shard, &actions, key, "run-l");
    const due = @import("stdx").time.milliTimestamp() + 60_000;
    const before = shard.raft_node.log.lastIndex();
    for (0..50) |_| handler.checkPendingActionsAt(&shard, due);
    try testing.expectEqual(@as(usize, 1), retriesSince(&shard, before));
}

test "step executor: a new term asks again for a retry not applied, once; one applied, not at all" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    const key = testKey(.default, "run-t");
    retryDueRun(&handler, &shard, &actions, key, "run-t");
    const due = @import("stdx").time.milliTimestamp() + 60_000;
    var before = shard.raft_node.log.lastIndex();
    try testing.expect(try refusedCallPass(&handler, &shard, key, due));
    // A later term starts from what applied: the retry is asked for once more.
    shard.raft_node.current_term += 1;
    for (0..10) |_| _ = try refusedCallPass(&handler, &shard, key, due);
    try testing.expectEqual(@as(usize, 2), retriesSince(&shard, before));
    // Both applied, then a later term again: nothing more is due yet.
    settleTest(&shard);
    shard.raft_node.current_term += 1;
    before = shard.raft_node.log.lastIndex();
    for (0..10) |_| _ = try refusedCallPass(&handler, &shard, key, @import("stdx").time.milliTimestamp());
    try testing.expectEqual(@as(usize, 0), retriesSince(&shard, before));
}

test "step executor: a run's retry record goes when the run ends, and an applied one doesn't hold its next call" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    const key = testKey(.default, "run-e");
    retryDueRun(&handler, &shard, &actions, key, "run-e");
    const due = @import("stdx").time.milliTimestamp() + 60_000;
    try testing.expect(try refusedCallPass(&handler, &shard, key, due));
    try testing.expectEqual(@as(usize, 1), handler.call_retrying.count());
    // It ends with the retry in flight: both apply, and nothing is kept.
    const run = handler.takeRun(&shard, key).?;
    handler.completeRun(&shard, key, run, .failed, "ended under test", due);
    _ = handler.commitRun(&shard, key);
    settleTest(&shard);
    try testing.expectEqual(@as(usize, 0), handler.call_retrying.count());
    // A record of a retry already applied, as a reused key could find: it
    // holds nothing back, and goes when asked.
    handler.noteCallRetry(&shard, key, shard.raft_node.last_applied);
    try testing.expect(!handler.callRetrying(&shard, key));
    try testing.expectEqual(@as(usize, 0), handler.call_retrying.count());
}

test "step executor: a retry asked for at the start of a new term is kept for that term" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    const key = testKey(.default, "run-n");
    retryDueRun(&handler, &shard, &actions, key, "run-n");
    const due = @import("stdx").time.milliTimestamp() + 60_000;
    // Taken, then the term moves under it: the retry is the first thing
    // the new term records.
    const run = handler.takeRun(&shard, key).?;
    const rid = run.pending_action_run_id_owned.?;
    shard.raft_node.current_term += 1;
    const before = shard.raft_node.log.lastIndex();
    _ = handler.retryCall(&shard, run, rid, WorkflowHandler.callOf(&shard, run, rid).?, due);
    handler.dropRun(key);
    for (0..10) |_| _ = try refusedCallPass(&handler, &shard, key, due);
    try testing.expectEqual(@as(usize, 1), retriesSince(&shard, before));
}

test "step executor: a retry whose propose fails leaves no record and is asked for again" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    const key = testKey(.default, "run-f");
    retryDueRun(&handler, &shard, &actions, key, "run-f");
    const due = @import("stdx").time.milliTimestamp() + 60_000;
    const before = shard.raft_node.log.lastIndex();
    // Not leading for the moment: the propose fails.
    const role = shard.raft_node.role;
    shard.raft_node.role = .follower;
    try testing.expect(try refusedCallPass(&handler, &shard, key, due));
    shard.raft_node.role = role;
    try testing.expectEqual(@as(usize, 0), retriesSince(&shard, before));
    try testing.expectEqual(@as(usize, 0), handler.call_retrying.count());
    // Leading again: asked for, once.
    for (0..10) |_| _ = try refusedCallPass(&handler, &shard, key, due);
    try testing.expectEqual(@as(usize, 1), retriesSince(&shard, before));
}

test "step executor: a call answered with its retry in flight resumes the run, and its next call retries once" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    const key = testKey(.default, "run-d");
    retryDueRun(&handler, &shard, &actions, key, "run-d");
    const due = @import("stdx").time.milliTimestamp() + 60_000;
    try testing.expect(try refusedCallPass(&handler, &shard, key, due));
    try testing.expectEqual(@as(usize, 1), handler.call_retrying.count());
    // Its action registers; the retry applies, the call starts, and its
    // worker answers.
    registerTestAction(&shard, "step-a");
    settleTest(&shard);
    const rid = handler.appliedRun(key).?.wait_on;
    completeTestAction(&shard, rid);
    handler.checkPendingActions(&shard);
    settleTest(&shard);
    // On to step-b's call, whose action isn't registered: nothing kept of
    // the first call's retry.
    try testing.expectEqual(@as(usize, 0), handler.call_retrying.count());
    try testing.expect(!std.mem.eql(u8, rid, handler.appliedRun(key).?.wait_on));
    const before = shard.raft_node.log.lastIndex();
    for (0..10) |_| _ = try refusedCallPass(&handler, &shard, key, due);
    try testing.expectEqual(@as(usize, 1), retriesSince(&shard, before));
}

test "step executor: a deleted run's retry record goes with it" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    const key = testKey(.default, "run-x");
    retryDueRun(&handler, &shard, &actions, key, "run-x");
    const run = handler.takeRun(&shard, key).?;
    handler.completeRun(&shard, key, run, .failed, "ended under test", 0);
    _ = handler.commitRun(&shard, key);
    settleTest(&shard);
    // A record left for it, as a retry in flight would leave one.
    handler.noteCallRetry(&shard, key, shard.raft_node.last_applied + 100);
    try deleteTestRun(&handler, key);
    try testing.expect(handler.appliedRun(key) == null);
    try testing.expectEqual(@as(usize, 0), handler.call_retrying.count());
}

fn deleteTestRun(handler: *WorkflowHandler, key: []const u8) !void {
    const r = handler.appliedRun(key).?;
    const d: runs_machine.Delete = .{ .workflow = r.workflow, .idem = r.idempotency_key, .created_ns = r.created_ns };
    var buf: [128]u8 = undefined;
    var out: Result = .{};
    try handler.applyDirect(.workflow_run_delete, 0, key, d.encode(&buf).?, 8, &out);
    try testing.expect(out.refused() == null);
}

test "step executor: a call due while its namespace's history share is held waits on that hold, logging nothing" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    const key = testKey(.default, "run-h");
    retryDueRun(&handler, &shard, &actions, key, "run-h");
    // Another run's signals fill the history lane past its cap.
    shard.outbox_caps.other.channel = 64;
    const other = testKey(.default, "run-o");
    createTestRun(&handler, other, "run-o", "test-wf");
    signalTestRun(&handler, other, SIGNALS_PAST_CHUNK, runs_machine.MAX_SIGNAL_TYPE);
    try testing.expect(shard.historyWait(.default) != null);
    const due = @import("stdx").time.milliTimestamp() + 60_000;
    const before = shard.raft_node.log.lastIndex();
    for (0..20) |_| handler.checkPendingActionsAt(&shard, due);
    try testing.expectEqual(before, shard.raft_node.log.lastIndex());
    try testing.expectEqual(@as(usize, 1), handler.holdCount(.{ .ns = .default }));
    try testing.expect(!handler.call_dirty.contains(key));
    // Drained, and the outbox given room: released, and asked for once.
    settleTest(&shard);
    shard.outbox_caps = .{};
    try testing.expect(shard.historyWait(.default) == null);
    const drained = shard.raft_node.log.lastIndex();
    for (0..20) |_| handler.checkPendingActionsAt(&shard, due);
    try testing.expectEqual(@as(usize, 1), retriesSince(&shard, drained));
}

test "step executor: missing action yields target_not_found" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();

    // Actions handler with NO actions registered
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;

    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    createTestRun(&handler, testKey(.default, "run-5"), "run-5", "test-wf");

    // With no wait set, the step fails at once.
    actions.missing_action_wait_ms = 0;
    handler.advanceWorkflow(&shard, testKey(.default, "run-5"));
    // Its call applies, and is answered: no such action.
    settleTest(&shard);
    handler.checkPendingActions(&shard);
    settleTest(&shard);

    const run = handler.inspect(testKey(.default, "run-5")).?.*;
    // Should fail because action "step-a" is not registered
    try testing.expectEqual(WorkflowHandler.RunStatus.failed, run.status);
}

/// The leader's health record for an executor of a plan in the default
/// namespace, made in the shard's current term.
fn testHealth(handler: *WorkflowHandler, shard: *const Shard, workflow: []const u8, plan_name: []const u8, executor: []const u8) *plan_types.ExecutorHealth {
    handler.planMemory(shard);
    const key = WorkflowHandler.healthKey(testing.allocator, .default, workflow, plan_name, executor) catch unreachable;
    defer testing.allocator.free(key);
    return handler.healthAt(key).?;
}

test "step executor: a plan's executor waits when the only other's breaker is open, and not when it could run" {
    const allocator = testing.allocator;
    for ([_][]const u8{ "health-weighted", "static-order" }) |selection| for ([_]bool{ true, false }) |open| {
        var jb: [test_plan_exhaust_workflow_json.len]u8 = undefined;
        _ = std.mem.replace(u8, test_plan_exhaust_workflow_json, "health-weighted", selection, &jb);
        const json = jb[0..std.mem.replacementSize(u8, test_plan_exhaust_workflow_json, "health-weighted", selection)];
        var handler = WorkflowHandler.init(allocator);
        defer handler.deinit();
        var actions = ActionsHandler.init(allocator);
        defer actions.deinit();
        var shard = try createTestShard(&actions);
        defer destroyTestShard(&shard);
        handler.store = &shard.defaultPartition().store;
        handler.history = shard.stream_handler;
        shard.workflow_handler = &handler;

        createTestDef(&handler, testKey(.default, "plan-wf"), "plan-wf", json);
        createTestRun(&handler, testKey(.default, "run-b"), "run-b", "plan-wf");
        const paypal = testHealth(&handler, &shard, "plan-wf", "charge", "paypal");
        if (open) {
            paypal.breaker_state = .open;
            paypal.breaker_opened_at_ms = @as(i64, @intCast(@import("stdx").time.monotonicMs()));
        }
        // stripe is tried first either way: as listed first, and as the
        // healthier when paypal's breaker is open. Under any selection.
        handler.advanceWorkflow(&shard, testKey(.default, "run-b"));
        // Its call waits for an action not registered only when the other
        // executor can't run.
        const raft = shard.raft_node;
        // The call rides the step that makes it.
        const e = raft.log.getEntry(raft.log.lastIndex()).?;
        try testing.expectEqual(@backingInt(entry_mod.EntryType.workflow_step), e.header.entry_type);
        var diag: wire_schema.Diagnostic = .{};
        const step = try runs_machine.Step.decodeAll(entry_mod.CommandPayload.deserialize(e.payload).?.value, &diag);
        try testing.expectEqual(open, (try ae.Call.decodeAll(step.call, &diag)).can_wait);
    };
}

test "workflow duty: looks only at runs parked on an action or a child" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    registerTestAction(&shard, "step-a");
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);

    // A run that hasn't parked, and one parked and then done with: neither
    // is walked.
    createTestRun(&handler, testKey(.default, "idle"), "idle", "test-wf");
    try testing.expectEqual(@as(u32, 0), handler.parked.count());
    createTestRun(&handler, testKey(.default, "p"), "p", "test-wf");
    handler.advanceWorkflow(&shard, testKey(.default, "p"));
    settleTest(&shard);
    try testing.expectEqual(@as(u32, 1), handler.parked.count());
    testEnd(&handler, &shard, testKey(.default, "p"), .cancelled, "stop");
    try testing.expectEqual(@as(u32, 0), handler.parked.count());
}

test "workflow duty: a timer fires when due, and one the run moved past is dropped" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);

    createTestRun(&handler, testKey(.default, "due"), "due", "test-wf");
    createTestRun(&handler, testKey(.default, "moved"), "moved", "test-wf");
    createTestRun(&handler, testKey(.default, "later"), "later", "test-wf");
    const now = @import("stdx").time.milliTimestamp();
    for ([_][]const u8{ testKey(.default, "due"), testKey(.default, "moved"), testKey(.default, "later") }, [_]i64{ now - 1, now - 1, now + 3_600_000 }) |key, at| {
        testSetWait(&handler, &shard, key, .{ .signal = "go", .due = at });
    }
    // Moved on before its timer fired: the timer finds nothing to do.
    testSetWait(&handler, &shard, testKey(.default, "moved"), .{});
    handler.checkPendingActions(&shard);
    settleTest(&shard);

    try testing.expectEqual(WorkflowHandler.RunStatus.timed_out, handler.inspect(testKey(.default, "due")).?.status);
    try testing.expectEqual(WorkflowHandler.RunStatus.running, handler.inspect(testKey(.default, "moved")).?.status);
    try testing.expectEqual(WorkflowHandler.RunStatus.waiting, handler.inspect(testKey(.default, "later")).?.status);
    // The later one's timer is still held.
    try testing.expectEqual(@as(usize, 1), handler.timers.count());
}

test "workflow duty: a timer due while the history lane holds steps fires once the lane drains" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    createTestRun(&handler, testKey(.default, "due"), "due", "test-wf");
    createTestRun(&handler, testKey(.default, "noisy"), "noisy", "test-wf");
    const now = @import("stdx").time.milliTimestamp();
    testSetWait(&handler, &shard, testKey(.default, "due"), .{ .signal = "go", .due = now - 1 });
    // Another run's chunks on the lane, past its cap: steps wait.
    shard.outbox_caps.other.channel = 64;
    signalTestRun(&handler, testKey(.default, "noisy"), SIGNALS_PAST_CHUNK, runs_machine.MAX_SIGNAL_TYPE);
    try testing.expect(shard.historyWait(.default) != null);
    // Its timer comes due while steps wait: kept for when the hold clears,
    // not lost, and not copied to find out.
    const taken = handler.taken;
    handler.checkPendingActions(&shard);
    try testing.expectEqual(WorkflowHandler.RunStatus.waiting, handler.inspect(testKey(.default, "due")).?.status);
    try testing.expectEqual(@as(usize, 0), handler.timers.count());
    try testing.expect(handler.held.contains(testKey(.default, "due")));
    try testing.expectEqual(@as(usize, 1), handler.holdCount(.{ .ns = .default }));
    try testing.expect(handler.hasDutyWork());
    for (0..3) |_| handler.checkPendingActions(&shard);
    try testing.expectEqual(taken, handler.taken);
    // A new term starts its caches from the store: the set goes, and the
    // walk arms the run's timer again.
    handler.dropStartedRuns(&shard);
    try testing.expectEqual(@as(usize, 0), handler.held.count());
    try testing.expectEqual(@as(usize, 0), handler.held_by.count());
    handler.leadCaches(shard.raft_node.current_term);
    while (handler.walk != .idle) handler.leadCaches(shard.raft_node.current_term);
    try testing.expect(handler.timers.count() >= 1);
    handler.checkPendingActions(&shard);
    try testing.expect(handler.held.contains(testKey(.default, "due")));
    // Drained: the wait it timed out of ends it.
    settleTest(&shard);
    try testing.expect(shard.historyWait(.default) == null);
    for (0..3) |_| {
        handler.checkPendingActions(&shard);
        settleTest(&shard);
    }
    try testing.expectEqual(WorkflowHandler.RunStatus.timed_out, handler.inspect(testKey(.default, "due")).?.status);
}

test "workflow duty: runs held by one namespace's history share don't delay another namespace's timer" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    createTestDef(&handler, testKey(TEST_NS_A, "test-wf"), "test-wf", test_workflow_json);
    createTestRun(&handler, testKey(.default, "noisy"), "noisy", "test-wf");
    createTestRun(&handler, testKey(TEST_NS_A, "quiet"), "quiet", "test-wf");
    // More runs due in the noisy namespace than a pass takes, and the
    // quiet run's timer due well after them.
    const N = 100;
    const now = @import("stdx").time.milliTimestamp() + 60_000;
    var kb: [N][KEY_PREFIX + 8]u8 = undefined;
    for (0..N) |i| {
        var nb: [8]u8 = undefined;
        const k = writeKey(&kb[i], .default, std.fmt.bufPrint(&nb, "r{d}", .{i}) catch unreachable);
        createTestRun(&handler, k, "", "test-wf");
        testSetWait(&handler, &shard, k, .{ .signal = "go", .due = now });
    }
    testSetWait(&handler, &shard, testKey(TEST_NS_A, "quiet"), .{ .signal = "go", .due = now + 5_000 });
    // The noisy namespace's chunks on the lane past its share: its steps
    // wait, the quiet namespace's don't.
    shard.outbox_caps.other.channel = 64;
    signalTestRun(&handler, testKey(.default, "noisy"), SIGNALS_PAST_CHUNK, runs_machine.MAX_SIGNAL_TYPE);
    try testing.expect(shard.historyWait(.default) != null);
    try testing.expect(shard.historyWait(TEST_NS_A) == null);
    // Held as they come due, none copied to find out.
    const taken0 = handler.taken;
    handler.checkPendingActionsAt(&shard, now + 1);
    handler.checkPendingActionsAt(&shard, now + 2);
    try testing.expectEqual(taken0, handler.taken);
    try testing.expectEqual(@as(usize, N), handler.held.count());
    try testing.expectEqual(@as(usize, N), handler.holdCount(.{ .ns = .default }));
    // Once the quiet run's timer is due, one pass fires it: the held runs
    // are neither ahead of it nor copied again.
    const taken = handler.taken;
    handler.checkPendingActionsAt(&shard, now + 5_001);
    try testing.expectEqual(taken + 1, handler.taken);
    try testing.expectEqual(@as(usize, N), handler.held.count());
    // The lane drains: the hold clears, and every held run's timer fires.
    settleTest(&shard);
    try testing.expectEqual(WorkflowHandler.RunStatus.timed_out, handler.inspect(testKey(TEST_NS_A, "quiet")).?.status);
    try testing.expect(shard.historyWait(.default) == null);
    // Back in batches: a pass puts back `RELEASE_PER_PASS`, not all.
    handler.checkPendingActionsAt(&shard, now + 5_002);
    try testing.expectEqual(N - WorkflowHandler.RELEASE_PER_PASS, handler.held.count());
    settleTest(&shard);
    for (0..8) |i| {
        handler.checkPendingActionsAt(&shard, now + 5_003 + @as(i64, @intCast(i)));
        settleTest(&shard);
    }
    try testing.expectEqual(@as(usize, 0), handler.held.count());
    try testing.expectEqual(@as(usize, 0), handler.held_by.count());
    for (kb[0..N], 0..) |*k, i| {
        var nb: [8]u8 = undefined;
        const name = std.fmt.bufPrint(&nb, "r{d}", .{i}) catch unreachable;
        try testing.expectEqual(WorkflowHandler.RunStatus.timed_out, handler.inspect(k[0 .. KEY_PREFIX + name.len]).?.status);
    }
}

test "workflow duty: a held run leaves the held set when an entry of its own applies" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    createTestRun(&handler, testKey(.default, "due"), "due", "test-wf");
    createTestRun(&handler, testKey(.default, "noisy"), "noisy", "test-wf");
    const now = @import("stdx").time.milliTimestamp();
    testSetWait(&handler, &shard, testKey(.default, "due"), .{ .signal = "go", .due = now + 10 });
    shard.outbox_caps.other.channel = 64;
    signalTestRun(&handler, testKey(.default, "noisy"), SIGNALS_PAST_CHUNK, runs_machine.MAX_SIGNAL_TYPE);
    handler.checkPendingActionsAt(&shard, now + 20);
    try testing.expect(handler.held.contains(testKey(.default, "due")));
    // The signal it waits on applies: it leaves, and its hold's count goes.
    try testSignal(&handler, testKey(.default, "due"), "go");
    try testing.expect(!handler.held.contains(testKey(.default, "due")));
    try testing.expectEqual(@as(usize, 0), handler.held_by.count());
}

test "workflow duty: a timer's step refused at apply is armed again" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    createTestRun(&handler, testKey(.default, "due"), "due", "test-wf");
    const now = @import("stdx").time.milliTimestamp();
    testSetWait(&handler, &shard, testKey(.default, "due"), .{ .signal = "go", .due = now - 1 });
    // Its timer pops and its step is logged, not yet applied.
    handler.checkPendingActionsAt(&shard, now);
    try testing.expectEqual(@as(usize, 0), handler.timers.count());
    try testing.expect(handler.stepping.contains(testKey(.default, "due")));
    // That step refused at apply: nothing of the run applied.
    const key = testKey(.default, "due");
    const cmd: entry_mod.CommandPayload = .{ .namespace_id = .default, .key_length = @intCast(key.len), .value_length = 0, .key = key, .value = "" };
    var pb: [128]u8 = undefined;
    const len = cmd.serialize(&pb).?;
    const entry: entry_mod.Entry = .{ .header = .{ .magic = 0, .version = 0, .entry_type = @backingInt(entry_mod.EntryType.workflow_step), .flags = 0, .term = shard.raft_node.current_term, .index = shard.raft_node.log.lastIndex(), .timestamp_ns = 0, .payload_len = @intCast(len), .crc32c = 0 }, .payload = pb[0..len] };
    var out: Result = .{};
    out.refuse(.bad_request, .unclassified, "a step's counters are past their bound");
    handler.startApplied(&shard, &entry, &out);
    try testing.expectEqual(@as(usize, 1), handler.timers.count());
    try testing.expect(handler.timers.peek().?.at_ms >= now + WorkflowHandler.UNLOGGED_RECHECK_MS);
}

/// Run `key`'s step, logged and not applied, refused at apply.
fn testRefuseStep(handler: *WorkflowHandler, shard: *Shard, key: []const u8) void {
    const cmd: entry_mod.CommandPayload = .{ .namespace_id = .default, .key_length = @intCast(key.len), .value_length = 0, .key = key, .value = "" };
    var pb: [128]u8 = undefined;
    const len = cmd.serialize(&pb).?;
    const entry: entry_mod.Entry = .{ .header = .{ .magic = 0, .version = 0, .entry_type = @backingInt(entry_mod.EntryType.workflow_step), .flags = 0, .term = shard.raft_node.current_term, .index = shard.raft_node.log.lastIndex(), .timestamp_ns = 0, .payload_len = @intCast(len), .crc32c = 0 }, .payload = pb[0..len] };
    var out: Result = .{};
    out.refuse(.bad_request, .unclassified, "a step's counters are past their bound");
    handler.startApplied(shard, &entry, &out);
}

test "workflow duty: a timer's step refused every time backs off to a minute, and starts over once the run moves" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    const key = testKey(.default, "due");
    createTestRun(&handler, key, "due", "test-wf");
    testSetWait(&handler, &shard, key, .{ .signal = "go", .due = @import("stdx").time.milliTimestamp() - 1 });
    // Each refusal in a row doubles the wait, up to the cap.
    const want = [_]i64{ 1_000, 2_000, 4_000, 8_000, 16_000, 32_000, 60_000, 60_000 };
    var at: i64 = @import("stdx").time.milliTimestamp();
    for (want) |delay| {
        handler.checkPendingActionsAt(&shard, at);
        try testing.expect(handler.stepping.contains(key));
        const before = @import("stdx").time.milliTimestamp();
        testRefuseStep(&handler, &shard, key);
        try testing.expectEqual(@as(usize, 1), handler.timers.count());
        at = handler.timers.peek().?.at_ms;
        try testing.expect(at >= before + delay);
        try testing.expect(at < before + delay + 1_000);
    }
    try testing.expectEqual(@as(?u8, want.len), handler.refusals.get(key));
    // An entry of its own applies: the count goes.
    try testSignal(&handler, key, "go");
    try testing.expect(handler.refusals.get(key) == null);
}

/// Fails the allocations it is told to: the next one once `skip` more have
/// gone through, any over `fail_over` bytes, or all.
const FailOnce = struct {
    inner: Allocator,
    fail_next: bool = false,
    skip: usize = 0,
    fail_over: usize = std.math.maxInt(usize),
    all: bool = false,
    /// Refuses every resize and remap, as an allocator may.
    in_place: bool = true,
    /// The most bytes asked for at once, one that grows in place included.
    largest: usize = 0,
    failed: bool = false,
    fn allocator(self: *FailOnce) Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }
    fn alloc(ctx: *anyopaque, len: usize, a: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *FailOnce = @ptrCast(@alignCast(ctx));
        self.largest = @max(self.largest, len);
        if (self.all or len > self.fail_over) {
            self.failed = true;
            return null;
        }
        if (self.fail_next) {
            if (self.skip == 0) {
                self.fail_next = false;
                self.failed = true;
                return null;
            }
            self.skip -= 1;
        }
        return self.inner.rawAlloc(len, a, ra);
    }
    fn resize(ctx: *anyopaque, m: []u8, a: std.mem.Alignment, n: usize, ra: usize) bool {
        const self: *FailOnce = @ptrCast(@alignCast(ctx));
        self.largest = @max(self.largest, n);
        return self.in_place and self.inner.rawResize(m, a, n, ra);
    }
    fn remap(ctx: *anyopaque, m: []u8, a: std.mem.Alignment, n: usize, ra: usize) ?[*]u8 {
        const self: *FailOnce = @ptrCast(@alignCast(ctx));
        self.largest = @max(self.largest, n);
        return if (self.in_place) self.inner.rawRemap(m, a, n, ra) else null;
    }
    fn free(ctx: *anyopaque, m: []u8, a: std.mem.Alignment, ra: usize) void {
        const self: *FailOnce = @ptrCast(@alignCast(ctx));
        self.inner.rawFree(m, a, ra);
    }
};

test "workflow duty: a timer's run not copied (out of memory) waits, and then fires, without walking the runs" {
    var fail: FailOnce = .{ .inner = testing.allocator };
    var handler = WorkflowHandler.init(fail.allocator());
    defer handler.deinit();
    var actions = ActionsHandler.init(testing.allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    const key = testKey(.default, "due");
    createTestRun(&handler, key, "due", "test-wf");
    const now = @import("stdx").time.milliTimestamp();
    handler.test_now_ms = now;
    testSetWait(&handler, &shard, key, .{ .signal = "go", .due = now - 1 });
    // The pass's first allocation is the run's copy.
    const taken = handler.taken;
    fail.fail_next = true;
    handler.checkPendingActionsAt(&shard, now);
    try testing.expect(fail.failed);
    try testing.expectEqual(taken + 1, handler.taken);
    try testing.expect(!handler.stepping.contains(key));
    try testing.expect(!handler.rewatch);
    try testing.expectEqual(@as(usize, 0), handler.timers.count());
    try testing.expectEqual(now + 1_000, handler.paced.peek().?.at_ms);
    // Then it fires.
    handler.test_now_ms = now + 1_000;
    try testing.expectEqual(@as(usize, 1), handler.popPaced(&shard));
    handler.checkPendingActions(&shard);
    try testing.expect(handler.stepping.contains(key));
}

test "workflow duty: a hold that clears puts back only its own runs" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    createTestRun(&handler, testKey(.default, "noisy"), "noisy", "test-wf");
    shard.outbox_caps.other.channel = 64;
    signalTestRun(&handler, testKey(.default, "noisy"), SIGNALS_PAST_CHUNK, runs_machine.MAX_SIGNAL_TYPE);
    try testing.expect(shard.historyWait(.default) != null);
    try testing.expect(shard.historyWait(TEST_NS_A) == null);
    // Two runs under a hold that holds, two under one that doesn't.
    handler.holdTimer(.{ .ns = .default }, testKey(.default, "a"));
    handler.holdTimer(.{ .ns = .default }, testKey(.default, "b"));
    handler.holdTimer(.{ .ns = TEST_NS_A }, testKey(TEST_NS_A, "c"));
    handler.holdTimer(.{ .ns = TEST_NS_A }, testKey(TEST_NS_A, "d"));
    // Held again under the same hold: still once.
    handler.holdTimer(.{ .ns = TEST_NS_A }, testKey(TEST_NS_A, "d"));
    try testing.expectEqual(@as(usize, 2), handler.holdCount(.{ .ns = TEST_NS_A }));
    const now = @import("stdx").time.milliTimestamp();
    handler.releaseHeld(&shard, now);
    try testing.expectEqual(@as(usize, 2), handler.held.count());
    try testing.expect(handler.held.contains(testKey(.default, "a")));
    try testing.expect(handler.held.contains(testKey(.default, "b")));
    try testing.expectEqual(@as(usize, 2), handler.holdCount(.{ .ns = .default }));
    try testing.expect(handler.holdCount(.{ .ns = TEST_NS_A }) == 0);
    try testing.expectEqual(@as(usize, 2), handler.timers.count());
    try testing.expectEqual(now, handler.timers.peek().?.at_ms);
}

test "workflow duty: a step whose events are past its buffer ends its run too large to log" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    createTestRun(&handler, testKey(.default, "big"), "big", "test-wf");
    const run = handler.takeRun(&shard, testKey(.default, "big")).?;
    // 40 events of 2 KiB: past the 64 KiB events buffer, under 64 events.
    const detail: [2048]u8 = @splat('d');
    for (0..40) |_| handler.addHistoryEvent(run, "noise", &detail, 1);
    try testing.expectEqual(WorkflowHandler.Committed.logged, handler.commitRun(&shard, testKey(.default, "big")));
    settleTest(&shard);
    try testing.expectEqual(WorkflowHandler.RunStatus.failed, handler.inspect(testKey(.default, "big")).?.status);
}

test "workflow duty: a child's end its timer decided, held for its parent's outbox, is logged once there is room" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    registerTestAction(&shard, "step-a");
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    createTestRun(&handler, testKey(.default, "kid"), "kid", "test-wf");
    createTestRun(&handler, testKey(.default, "caller"), "caller", "test-wf");
    // A parent waits on "kid": its end goes to the parent's slot. It seeds
    // the kid a full bucket, so the kid's laps aren't paced.
    {
        var arena = std.heap.ArenaAllocator.init(allocator);
        defer arena.deinit();
        var ks = contract_view.KeySet.init(arena.allocator());
        var view = contract_view.View.init(&shard.defaultPartition().store, arena.allocator(), &ks);
        view.strict = false;
        var kb: [64]u8 = undefined;
        const k = try contract_view.idKey(&kb, .default, "kid");
        try view.put(children_mod.Parents, k, .{ .v = .{ .parent_slot = 0, .parent_run = "par", .parent_workflow = "par-wf", .workflow = "test-wf", .version = "", .input = "", .state = .started, .pace_tokens = pacing.CAP, .pace_paced_ms = 0, .pace_unpaced_ms = 0, .pace_in_stretch = false } });
        try view.commit();
    }
    // Its wait times out to its end.
    const now = @import("stdx").time.milliTimestamp();
    testSetWait(&handler, &shard, testKey(.default, "kid"), .{ .signal = "go", .due = now - 1, .to = "flo.Completed" });
    // The parent's outbox at its cap: one call's start left in it.
    handler.advanceWorkflow(&shard, testKey(.default, "caller"));
    settleTest(&shard);
    shard.outbox_caps = .{ .other = .{ .shard = 1 << 30, .channel = 1 } };
    try testing.expect(shard.sendWait(0, .main, .default) != null);
    // Due while held: its end isn't logged, and its timer is kept for its
    // parent's outbox.
    const before = shard.raft_node.log.lastIndex();
    handler.checkPendingActions(&shard);
    try testing.expectEqual(before, shard.raft_node.log.lastIndex());
    try testing.expectEqual(WorkflowHandler.Hold{ .ns = .default, .kind = .parent, .parent_shard = 0 }, handler.held.get(testKey(.default, "kid")).?.hold);
    // Room: its end is logged.
    shard.outbox_caps = .{};
    handler.checkPendingActions(&shard);
    handler.checkPendingActions(&shard);
    settleTest(&shard);
    try testing.expectEqual(WorkflowHandler.RunStatus.completed, handler.inspect(testKey(.default, "kid")).?.status);
}

test "workflow duty: a timer's step the log doesn't take is tried again, once a second, not lost" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    createTestRun(&handler, testKey(.default, "due"), "due", "test-wf");
    const now = @import("stdx").time.milliTimestamp();
    testSetWait(&handler, &shard, testKey(.default, "due"), .{ .signal = "go", .due = now - 1 });
    shard.raft_node.writes_stopped = true;
    const before = shard.raft_node.log.lastIndex();
    handler.checkPendingActionsAt(&shard, now);
    // Not taken, and armed again, one entry, a second out.
    try testing.expectEqual(before, shard.raft_node.log.lastIndex());
    try testing.expectEqual(@as(usize, 1), handler.timers.count());
    try testing.expect(handler.timers.peek().?.at_ms >= now + WorkflowHandler.UNLOGGED_RECHECK_MS);
    // Passes before it is due do nothing and add no entry.
    for (0..5) |_| handler.checkPendingActionsAt(&shard, now);
    try testing.expectEqual(@as(usize, 1), handler.timers.count());
    // Halted: the same, and counted on the halted shard's line.
    shard.raft_node.writes_stopped = false;
    shard.raft_node.halt_at = .{ .index = 1, .term = 1, .crc = 0 };
    const refusals = shard.halted_refusals;
    handler.checkPendingActionsAt(&shard, now + WorkflowHandler.UNLOGGED_RECHECK_MS);
    try testing.expectEqual(before, shard.raft_node.log.lastIndex());
    try testing.expectEqual(refusals + 1, shard.halted_refusals);
    try testing.expectEqual(@as(usize, 1), handler.timers.count());
    shard.raft_node.halt_at = null;
    handler.checkPendingActionsAt(&shard, now + 2 * WorkflowHandler.UNLOGGED_RECHECK_MS);
    settleTest(&shard);
    try testing.expectEqual(WorkflowHandler.RunStatus.timed_out, handler.inspect(testKey(.default, "due")).?.status);
}

test "workflow duty: a run with two timers due fires once" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "two-waits"), "two-waits", test_two_waits_json);
    createTestRun(&handler, testKey(.default, "r"), "r", "two-waits");
    handler.advanceWorkflow(&shard, testKey(.default, "r"));
    settleTest(&shard);

    // Parked on its first wait, whose timeout goes to a second with none.
    // Two entries come due at once, as when an earlier wait's stays behind.
    try testing.expectEqual(WorkflowHandler.RunStatus.waiting, handler.inspect(testKey(.default, "r")).?.status);
    testSetWait(&handler, &shard, testKey(.default, "r"), .{ .signal = "first", .due = 1, .to = "second" });
    handler.armTimer(testKey(.default, "r"), 1);
    handler.checkPendingActions(&shard);
    settleTest(&shard);

    const after = handler.inspect(testKey(.default, "r")).?;
    try testing.expectEqual(WorkflowHandler.RunStatus.waiting, after.status);
    try testing.expectEqualStrings("second", after.current_step_name_owned.?);
    try testing.expectEqual(@as(i64, 0), after.wait_timeout_at_ms);
}

test "workflow duty: a wait with a timeout arms its timer, which holds until due" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "two-waits"), "two-waits", test_two_waits_json);
    createTestRun(&handler, testKey(.default, "r"), "r", "two-waits");
    handler.advanceWorkflow(&shard, testKey(.default, "r"));
    settleTest(&shard);
    try testing.expectEqual(@as(usize, 1), handler.timers.count());

    // Not due: it stays.
    handler.checkPendingActions(&shard);
    const run = handler.inspect(testKey(.default, "r")).?;
    try testing.expectEqual(WorkflowHandler.RunStatus.waiting, run.status);
    try testing.expect(run.current_step_name_owned == null);
}

test "workflow duty: an entry from before doesn't fire a run's later timer" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    const later = @import("stdx").time.milliTimestamp() + 3_600_000;
    createTestRun(&handler, testKey(.default, "w"), "w", "test-wf");
    createTestRun(&handler, testKey(.default, "p"), "p", "test-wf");
    testSetWait(&handler, &shard, testKey(.default, "w"), .{ .signal = "go", .due = later });
    testSetWait(&handler, &shard, testKey(.default, "p"), .{ .poll = later });
    // Entries left from earlier waits, due now.
    handler.armTimer(testKey(.default, "w"), 1);
    handler.armTimer(testKey(.default, "p"), 1);

    handler.checkPendingActions(&shard);
    settleTest(&shard);
    try testing.expectEqual(WorkflowHandler.RunStatus.waiting, handler.inspect(testKey(.default, "w")).?.status);
    try testing.expectEqual(later, handler.inspect(testKey(.default, "p")).?.poll_next_at_ms);
    // Only the two the runs' waits armed are held.
    try testing.expectEqual(@as(usize, 2), handler.timers.count());
}

test "workflow duty: a signal already there ends a wait, and leaves no deadline or target for the next" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "two-waits"), "two-waits", test_two_waits_json);
    createTestRun(&handler, testKey(.default, "r"), "r", "two-waits");
    // The signal the first wait wants, sent before it waits; then what an
    // earlier wait left.
    try testSignal(&handler, testKey(.default, "r"), "first");
    testSetWait(&handler, &shard, testKey(.default, "r"), .{ .signal = "other", .due = 1, .to = "elsewhere" });

    handler.advanceWorkflow(&shard, testKey(.default, "r"));
    settleTest(&shard);
    const run = handler.inspect(testKey(.default, "r")).?;
    try testing.expectEqualStrings("second", run.current_step_name_owned.?);
    try testing.expectEqual(@as(i64, 0), run.wait_timeout_at_ms);
    try testing.expect(run.wait_timeout_target_owned == null);
}

test "workflow schedule: max_concurrent follows runs starting and finishing, each counted once, per namespace" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;

    var out: Result = .{};
    var value: [64]u8 = undefined;
    var off: usize = 0;
    for ([_][]const u8{ "wf", "1" }) |p| {
        std.mem.writeInt(u16, value[off..][0..2], @intCast(p.len), .little);
        @memcpy(value[off + 2 ..][0..p.len], p);
        off += 2 + p.len;
    }
    value[off] = @backingInt(WorkflowHandler.RunStatus.running);
    off += 1;
    @memset(value[off..][0..8], 0); // no event type, no idempotency key, no trigger, no rate, no reason
    off += 8;
    try handler.replayStart(testKey(TEST_NS_A, "r1"), value[0..off], 1, &out);
    try handler.replayStart(testKey(TEST_NS_A, "r2"), value[0..off], 1, &out);
    try handler.replayStart(testKey(TEST_NS_B, "r1"), value[0..off], 1, &out);
    try testing.expectEqual(@as(?u32, 2), activeOf(&handler, testKey(TEST_NS_A, "wf")));
    try testing.expectEqual(@as(?u32, 1), activeOf(&handler, testKey(TEST_NS_B, "wf")));
    // A start applied again creates nothing.
    try handler.replayStart(testKey(TEST_NS_A, "r1"), value[0..off], 1, &out);
    try testing.expectEqual(@as(?u32, 2), activeOf(&handler, testKey(TEST_NS_A, "wf")));

    // A start's entry carries its namespace's id: "a" is created first.
    try testing.expectEqual(.created, shard.namespace_handler.applyCreate("a"));
    try handler.registerSchedule(TEST_NS_A, "wf", .{ .interval_ms = 1, .max_concurrent = 2 }, 0);
    const runsOf = struct {
        fn count(h: *WorkflowHandler, shard_: *Shard) usize {
            const sched = h.schedules.getPtr(testKey(TEST_NS_A, "wf")).?;
            sched.fired_ms = std.math.minInt(i64);
            sched.proposed_ms = std.math.minInt(i64);
            const before = shard_.raft_node.log.lastIndex();
            h.tickSchedules(shard_);
            return shard_.raft_node.log.lastIndex() - before;
        }
    }.count;
    // Two unfinished here: it holds, though another namespace's run makes three.
    try testing.expectEqual(@as(usize, 0), runsOf(&handler, &shard));

    const c: runs_machine.Complete = .{ .status = .cancelled, .output = null, .event = "workflow_cancelled", .detail = "stop", .workflow = "wf", .created_ns = handler.appliedRun(testKey(TEST_NS_A, "r1")).?.created_ns };
    var record_buf: [128]u8 = undefined;
    const record = c.encode(&record_buf).?;
    // Applied twice (a second cancel): one run finished.
    try handler.replayComplete(testKey(TEST_NS_A, "r1"), record, 7, &out);
    try handler.replayComplete(testKey(TEST_NS_A, "r1"), record, 7, &out);
    try testing.expectEqual(@as(?u32, 1), activeOf(&handler, testKey(TEST_NS_A, "wf")));
    // Room now: it fires once.
    try testing.expectEqual(@as(usize, 1), runsOf(&handler, &shard));
    // The ended run deleted through the same seam: gone.
    const r1 = handler.appliedRun(testKey(TEST_NS_A, "r1")).?;
    const d: runs_machine.Delete = .{ .workflow = r1.workflow, .idem = r1.idempotency_key, .created_ns = r1.created_ns };
    var del_buf: [128]u8 = undefined;
    try handler.applyDirect(.workflow_run_delete, 0, testKey(TEST_NS_A, "r1"), d.encode(&del_buf).?, 8, &out);
    try testing.expect(out.refused() == null);
    try testing.expect(handler.appliedRun(testKey(TEST_NS_A, "r1")) == null);
}

/// The runs of workflow `def_key` not ended, as applied; null before any started.
fn activeOf(handler: *WorkflowHandler, def_key: []const u8) ?u32 {
    const per = runs_machine.perDefOf(handler.defsRead(), def_key) orelse return null;
    return per.active;
}

/// A workflow_start's value, as `proposeStart` encodes it.
/// A trigger's start of run `wf` from event (`ts`, `seq`) of stream
/// `stream` in `ns`, made at `made`, with its key.
fn triggerStartValue(buf: []u8, key_buf: []u8, wf: []const u8, ns: NamespaceId, made: u64, stream: []const u8, ts: u64, seq: u64, after: [2]u64) []const u8 {
    const idem = std.fmt.bufPrint(key_buf, "_trigger:{d}:{d}:{s}@{d}:{d}", .{ ns.int(), made, stream, ts, seq }) catch unreachable;
    return (runs_machine.Start{ .workflow = wf, .version = "1", .status = .running, .event = "trigger_started", .idem = idem, .trigger = .{ .ns = ns.int(), .made = made, .stream = stream, .ts = ts, .seq = seq, .after_ts = after[0], .after_seq = after[1] }, .input = "" }).encode(buf).?;
}

fn startValue(buf: []u8, wf: []const u8, event_type: []const u8, idem: []const u8) []const u8 {
    // A trigger's start says where it read.
    const at: ?runs_machine.TriggerAt = if (std.mem.eql(u8, event_type, "trigger_started")) .{ .ns = NamespaceId.default.int(), .made = 1, .stream = "ev", .ts = 1, .seq = 0, .after_ts = 0, .after_seq = 0 } else null;
    return (runs_machine.Start{ .workflow = wf, .version = "1", .status = .running, .event = event_type, .idem = if (idem.len > 0) idem else null, .trigger = at, .input = "" }).encode(buf).?;
}

test "workflow first steps: a burst bigger than a pass is logged across passes, each run once" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;

    // An entry carries its namespace's id: "a" is created first.
    try testing.expectEqual(.created, shard.namespace_handler.applyCreate("a"));
    const a = shard.namespace_handler.idOf("a").?;
    var def_kb: [16]u8 = undefined;
    createTestDef(&handler, writeKey(&def_kb, a, "wf"), "wf", test_wait_workflow_json);
    var keys: [200][16]u8 = undefined;
    for (&keys, 0..) |*k, i| {
        var id_buf: [8]u8 = undefined;
        const key = writeKey(k, a, try std.fmt.bufPrint(&id_buf, "r{d:0>5}", .{i}));
        var vb: [64]u8 = undefined;
        var out: Result = .{};
        try handler.replayStart(key, startValue(&vb, "wf", "", ""), 1, &out);
    }
    var counts: [5]u64 = undefined;
    for (&counts) |*c| {
        const before = shard.raft_node.log.lastIndex();
        handler.advanceStartedRuns(&shard);
        c.* = shard.raft_node.log.lastIndex() - before;
    }
    try testing.expectEqualSlices(u64, &.{ 64, 64, 64, 8, 0 }, &counts);
    try testing.expectEqual(@as(u32, 200), handler.stepping.count());
}

test "workflow schedule: slots count from the anchor, and the latest one due is the one that fires" {
    var s: WorkflowHandler.ScheduleState = .{ .workflow_name_owned = "", .ns = .default, .interval_ms = 1000, .max_concurrent = 1, .input_owned = null, .anchor_ms = 10_500 };
    try testing.expectEqual(@as(?i64, null), WorkflowHandler.dueSlot(&s, 10_499));
    try testing.expectEqual(@as(?i64, 10_500), WorkflowHandler.dueSlot(&s, 10_500));
    try testing.expectEqual(@as(?i64, 10_500), WorkflowHandler.dueSlot(&s, 11_499));
    try testing.expectEqual(@as(?i64, 11_500), WorkflowHandler.dueSlot(&s, 11_500));
    // Hours missed: the latest slot, not each of them.
    try testing.expectEqual(@as(?i64, 10_500 + 3600 * 1000), WorkflowHandler.dueSlot(&s, 10_500 + 3600 * 1000 + 999));
    s.anchor_ms = 0;
    try testing.expectEqual(@as(?i64, 7000), WorkflowHandler.dueSlot(&s, 7999));
}

test "workflow schedule: a cron's slots are its fire times from the anchor on" {
    const minute = cron_mod.calendarToEpochMs(2024, 1, 15, 10, 0);
    var s: WorkflowHandler.ScheduleState = .{ .workflow_name_owned = "", .ns = .default, .interval_ms = 0, .cron = cron_mod.Cron.parse("*/5 * * * *").?, .max_concurrent = 1, .input_owned = null, .anchor_ms = minute + 30_000 };
    // Created after 10:00 struck: nothing until 10:05.
    try testing.expectEqual(@as(?i64, null), WorkflowHandler.dueSlot(&s, minute + 50_000));
    try testing.expectEqual(@as(?i64, null), WorkflowHandler.dueSlot(&s, minute + 4 * 60_000 + 59_999));
    try testing.expectEqual(@as(?i64, minute + 5 * 60_000), WorkflowHandler.dueSlot(&s, minute + 5 * 60_000));
    // A day missed: the latest fire, once.
    try testing.expectEqual(@as(?i64, minute + 86_400_000), WorkflowHandler.dueSlot(&s, minute + 86_400_000 + 4 * 60_000));
}

test "workflow schedule: enabled again, slots count from the enable, and those missed while disabled don't fire" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var out: Result = .{};
    try handler.replayCreate(testKey(TEST_NS_A, "wf"),
        \\kind: Workflow
        \\name: wf
        \\version: 1.0.0
        \\schedule:
        \\  interval: 1000
        \\start:
        \\  wait_for_signal:
        \\    type: never
        \\  transitions:
        \\    success: flo.Completed
    , 1000, 0, &out);
    const s = handler.schedules.getPtr(testKey(TEST_NS_A, "wf")).?;
    try testing.expectEqual(@as(?i64, 4000), WorkflowHandler.dueSlot(s, 4999));

    try handler.replayEnabled(testKey(TEST_NS_A, "wf"), &.{0}, 5000, &out);
    try handler.replayEnabled(testKey(TEST_NS_A, "wf"), &.{1}, 9500, &out);
    // Not 9000, the old anchor's slot: the enable is slot 0.
    try testing.expectEqual(@as(?i64, 9500), WorkflowHandler.dueSlot(s, 9600));
    try testing.expectEqual(@as(?i64, 10_500), WorkflowHandler.dueSlot(s, 10_600));
    // An enable of an enabled workflow moves nothing.
    try handler.replayEnabled(testKey(TEST_NS_A, "wf"), &.{1}, 12_250, &out);
    try testing.expectEqual(@as(?i64, 12_500), WorkflowHandler.dueSlot(s, 12_600));
}

test "workflow start: a disable committed ahead refuses a client or schedule start at apply, leaving the slot unfired; trigger and child starts still run" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var out: Result = .{};
    try handler.replayCreate(testKey(TEST_NS_A, "wf"),
        \\kind: Workflow
        \\name: wf
        \\version: 1.0.0
        \\schedule:
        \\  interval: 1000
        \\start:
        \\  wait_for_signal:
        \\    type: never
        \\  transitions:
        \\    success: flo.Completed
    , 1000, 0, &out);
    const sched = handler.schedules.getPtr(testKey(TEST_NS_A, "wf")).?;
    const fired_before = sched.fired_ms;

    // The leader proposed slot 4000's start; a disable commits first.
    try handler.replayEnabled(testKey(TEST_NS_A, "wf"), &.{0}, 4500, &out);
    var buf: [256]u8 = undefined;
    out = .{};
    try handler.replayStart(testKey(TEST_NS_A, "r-sched"), startValue(&buf, "wf", "schedule_started", "_schedule:16:wf:4000"), 4600, &out);
    try testing.expectEqualStrings("workflow is disabled", out.refused().?.refusal.message);
    try testing.expect(!(handler.appliedRun(testKey(TEST_NS_A, "r-sched")) != null));
    try testing.expectEqual(fired_before, sched.fired_ms);
    try testing.expectEqual(@as(?u32, null), activeOf(&handler, testKey(TEST_NS_A, "wf")));

    out = .{};
    try handler.replayStart(testKey(TEST_NS_A, "r-client"), startValue(&buf, "wf", "workflow_started", ""), 4600, &out);
    try testing.expectEqualStrings("workflow is disabled", out.refused().?.refusal.message);
    try testing.expect(!(handler.appliedRun(testKey(TEST_NS_A, "r-client")) != null));

    // A trigger's start is not held to it: its leader moved the cursor.
    out = .{};
    try handler.replayStart(testKey(TEST_NS_A, "r-trig"), startValue(&buf, "wf", "trigger_started", ""), 4600, &out);
    try testing.expect(out.refused() == null);
    try testing.expect((handler.appliedRun(testKey(TEST_NS_A, "r-trig")) != null));
    out = .{};
    try handler.replayStart(testKey(TEST_NS_A, "r-child"), startValue(&buf, "wf", "child_started", ""), 4600, &out);
    try testing.expect(out.refused() == null);

    // Enabled again, the refused slot doesn't fire: slots count from the enable.
    try handler.replayEnabled(testKey(TEST_NS_A, "wf"), &.{1}, 7250, &out);
    try testing.expectEqual(@as(?i64, 7250), WorkflowHandler.dueSlot(sched, 7300));
}

test "workflow start: a redefinition that requires a key, committed ahead, refuses a client start without one at apply" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var out: Result = .{};
    try handler.replayCreate(testKey(TEST_NS_A, "wf"),
        \\kind: Workflow
        \\name: wf
        \\version: 1.0.0
        \\idempotency: required
        \\start:
        \\  wait_for_signal:
        \\    type: never
        \\  transitions:
        \\    success: flo.Completed
    , 1000, 0, &out);
    var buf: [256]u8 = undefined;
    out = .{};
    try handler.replayStart(testKey(TEST_NS_A, "r1"), startValue(&buf, "wf", "workflow_started", ""), 2000, &out);
    try testing.expectEqualStrings("idempotency key is required for this workflow", out.refused().?.refusal.message);
    try testing.expect(!(handler.appliedRun(testKey(TEST_NS_A, "r1")) != null));
    out = .{};
    try handler.replayStart(testKey(TEST_NS_A, "r2"), startValue(&buf, "wf", "workflow_started", "k1"), 2000, &out);
    try testing.expect(out.refused() == null);
    // A child's start carries no key and was never held to one.
    out = .{};
    try handler.replayStart(testKey(TEST_NS_A, "r3"), startValue(&buf, "wf", "child_started", ""), 2000, &out);
    try testing.expect(out.refused() == null);
}

test "workflow schedule: a slot starts one run however many leaders propose it, and a missed one fires once" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;

    // Created ten intervals ago; slot 0 fired then, nothing since.
    const interval: i64 = 3_600_000;
    const now = @import("stdx").time.milliTimestamp();
    const anchor = now - 10 * interval;
    try testing.expectEqual(.created, shard.namespace_handler.applyCreate("a"));
    try handler.registerSchedule(TEST_NS_A, "wf", .{ .interval_ms = interval, .max_concurrent = 0 }, anchor);
    var buf: [256]u8 = undefined;
    var key_buf: [128]u8 = undefined;
    var out: Result = .{};
    const slot0 = try std.fmt.bufPrint(&key_buf, "_schedule:16:wf:{d}", .{anchor});
    try handler.replayStart(testKey(TEST_NS_A, "r0"), startValue(&buf, "wf", "schedule_started", slot0), 1, &out);
    const sched = handler.schedules.getPtr(testKey(TEST_NS_A, "wf")).?;
    try testing.expectEqual(anchor, sched.fired_ms);

    // The nine missed slots and the current one fire as one run.
    var before = shard.raft_node.log.lastIndex();
    handler.tickSchedules(&shard);
    try testing.expectEqual(before + 1, shard.raft_node.log.lastIndex());
    const latest = anchor + 10 * interval;
    try testing.expectEqual(latest, sched.proposed_ms);
    // Proposed: this term doesn't propose it again.
    before = shard.raft_node.log.lastIndex();
    handler.tickSchedules(&shard);
    try testing.expectEqual(before, shard.raft_node.log.lastIndex());
    // The next leader, its start unapplied, proposes the same slot.
    shard.raft_node.current_term += 1;
    handler.tickSchedules(&shard);
    try testing.expectEqual(before + 1, shard.raft_node.log.lastIndex());

    // Both commit: the second creates nothing, and the slot has fired.
    const key = try std.fmt.bufPrint(&key_buf, "_schedule:16:wf:{d}", .{latest});
    try handler.replayStart(testKey(TEST_NS_A, "r1"), startValue(&buf, "wf", "schedule_started", key), 2, &out);
    try handler.replayStart(testKey(TEST_NS_A, "r2"), startValue(&buf, "wf", "schedule_started", key), 3, &out);
    try testing.expect((handler.appliedRun(testKey(TEST_NS_A, "r1")) != null));
    try testing.expect(!(handler.appliedRun(testKey(TEST_NS_A, "r2")) != null));
    try testing.expectEqual(latest, sched.fired_ms);
    // A later leader proposes nothing until the next slot.
    shard.raft_node.current_term += 1;
    before = shard.raft_node.log.lastIndex();
    handler.tickSchedules(&shard);
    try testing.expectEqual(before, shard.raft_node.log.lastIndex());
}

/// An entry proposed and not yet applied, as a cancel's is: its index and term.
fn unappliedEntry(shard: *Shard) !persistence_mod.ProposeResult {
    return shard.raft_node.propose(.raft_noop, entry_mod.Flags.NONE, "");
}

test "workflow cancel: while one is in flight nothing moves the run, and once it can't apply the run carries on" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "two-waits"), "two-waits", test_two_waits_json);
    createTestRun(&handler, testKey(.default, "r"), "r", "two-waits");
    const key = testKey(.default, "r");
    handler.advanceWorkflow(&shard, key);
    settleTest(&shard);
    testSetWait(&handler, &shard, key, .{ .signal = "first", .due = 1, .to = "second" });

    const raft = shard.raft_node;
    const cancel = try unappliedEntry(&shard);
    handler.noteEnding(key, cancel);
    try testing.expect(handler.endingInFlight(&shard, key));
    // A timer due while it's in flight neither fires nor is lost.
    handler.checkPendingActions(&shard);
    try testing.expect(handler.inspect(key).?.current_step_name_owned == null);
    // The wait's first, far-off timer, and the due one again, a little later.
    try testing.expectEqual(@as(usize, 2), handler.timers.count());

    // Elected again, its entry still in the log: it may yet apply.
    raft.current_term += 1;
    try testing.expect(handler.endingInFlight(&shard, key));
    raft.current_term -= 1;
    // Its entry cut and replaced by another term's.
    var replaced = cancel;
    replaced.term += 1;
    handler.noteEnding(key, replaced);
    try testing.expect(!handler.endingInFlight(&shard, key));
    handler.noteEnding(key, cancel);
    // No longer leading.
    raft.role = .follower;
    try testing.expect(!handler.endingInFlight(&shard, key));
    raft.role = .leader;
    // Its index applied without ending the run.
    settleTest(&shard);
    try testing.expect(!handler.endingInFlight(&shard, key));

    // The timer it kept fires now.
    @import("stdx").time.sleep(@as(u64, WorkflowHandler.ENDING_RECHECK_MS + 20) * std.time.ns_per_ms);
    handler.checkPendingActions(&shard);
    settleTest(&shard);
    try testing.expectEqualStrings("second", handler.inspect(key).?.current_step_name_owned.?);
}

test "workflow cancel: in flight, a finished action and a first step both wait for it" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    registerTestAction(&shard, "step-a");
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);

    createTestRun(&handler, testKey(.default, "parked"), "parked", "test-wf");
    handler.advanceWorkflow(&shard, testKey(.default, "parked"));
    settleTest(&shard);
    const action_run = handler.inspect(testKey(.default, "parked")).?.pending_action_run_id_owned.?;
    completeTestAction(&shard, action_run);
    createTestRun(&handler, testKey(.default, "started"), "started", "test-wf");

    const cancel = try unappliedEntry(&shard);
    for ([_][]const u8{ testKey(.default, "parked"), testKey(.default, "started") }) |key| handler.noteEnding(key, cancel);
    handler.advanceStartedRuns(&shard);
    handler.checkPendingActions(&shard);
    // Not resumed: still at its first step, on the same action run.
    const parked = handler.inspect(testKey(.default, "parked")).?;
    try testing.expectEqual(WorkflowHandler.RunStatus.waiting, parked.status);
    try testing.expect(parked.current_step_name_owned == null);
    try testing.expectEqualStrings(action_run, parked.pending_action_run_id_owned.?);
    // Not stepped: at its start.
    try testing.expectEqual(@as(u64, 0), handler.inspect(testKey(.default, "started")).?.rev);
    try testing.expectEqual(@as(u32, 0), handler.stepping.count());
}

test "workflow cancel: in flight, a held call due isn't asked again, though its clear wasn't logged, nor once the cancel applies" {
    const allocator = testing.allocator;
    for ([_]bool{ false, true }) |cancelled| {
        var handler = WorkflowHandler.init(allocator);
        defer handler.deinit();
        var actions = ActionsHandler.init(allocator);
        defer actions.deinit();
        var shard = try createTestShard(&actions);
        defer destroyTestShard(&shard);
        const key = testKey(.default, "run-c");
        retryDueRun(&handler, &shard, &actions, key, "run-c");
        const due = @import("stdx").time.milliTimestamp() + 60_000;
        const before = shard.raft_node.log.lastIndex();
        if (cancelled) {
            const rec = handler.appliedRun(key).?;
            var vb: [256]u8 = undefined;
            const value = (runs_machine.Complete{ .status = .cancelled, .output = null, .event = WorkflowHandler.terminalEventType(.cancelled), .detail = "", .workflow = rec.workflow, .created_ns = rec.created_ns, .end = .{} }).encode(&vb).?;
            handler.noteEnding(key, try handler.propose(&shard, key, value));
        }
        for (0..3) |_| handler.checkPendingActionsAt(&shard, due);
        try testing.expectEqual(@as(usize, @intFromBool(!cancelled)), retriesSince(&shard, before));
        if (!cancelled) continue;
        settleTest(&shard);
        try testing.expectEqual(WorkflowHandler.RunStatus.cancelled, handler.inspect(key).?.status);
        for (0..3) |_| handler.checkPendingActionsAt(&shard, due + 60_000);
        try testing.expectEqual(@as(usize, 0), retriesSince(&shard, before));
    }
}

test "workflow_enabled entries disable and enable a workflow on every replica, and refuse one gone" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    var index: u64 = 0;
    const apply = struct {
        fn one(h: *WorkflowHandler, i: *u64, key: []const u8, enabled: bool) !Result {
            var pbuf: [128]u8 = undefined;
            i.* += 1;
            const e = entry_mod.buildCommandEntry(.workflow_enabled, entry_mod.Flags.NONE, 1, i.*, 0, .default, key, &.{@intFromBool(enabled)}, &pbuf).?;
            var out = Result.start(&e);
            try h.replayEntry(&e, &out);
            return out;
        }
    }.one;
    _ = try apply(&handler, &index, testKey(.default, "test-wf"), false);
    try testing.expect(handler.isDisabled(testKey(.default, "test-wf")));
    _ = try apply(&handler, &index, testKey(.default, "test-wf"), false);
    try testing.expect(handler.isDisabled(testKey(.default, "test-wf")));
    _ = try apply(&handler, &index, testKey(.default, "test-wf"), true);
    try testing.expect(!handler.isDisabled(testKey(.default, "test-wf")));
    const gone = try apply(&handler, &index, testKey(.default, "no-such"), false);
    try testing.expectEqual(proto.StatusCode.not_found, gone.refused().?.status);
    try testing.expect(handler.defOf(testKey(.default, "no-such")) == null);
}

test "step executor: failing action follows failure transition" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();

    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    registerTestAction(&shard, "step-a");
    registerTestAction(&shard, "step-b"); // step-b will fail

    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    createTestRun(&handler, testKey(.default, "run-6"), "run-6", "test-wf");

    // Phase 1: advance invokes step-a, parks
    handler.advanceWorkflow(&shard, testKey(.default, "run-6"));
    settleTest(&shard);
    {
        const run = handler.inspect(testKey(.default, "run-6")).?;
        completeTestAction(&shard, run.pending_action_run_id_owned.?);
    }
    // Phase 2: step-a completes (success) → transitions to step_b → step-b parks
    handler.checkPendingActions(&shard);
    settleTest(&shard);
    {
        const run = handler.inspect(testKey(.default, "run-6")).?;
        try testing.expectEqual(WorkflowHandler.RunStatus.waiting, run.status);
        // Complete step-b with "failure"
        completeTestActionWith(&shard, run.pending_action_run_id_owned.?, "failure");
    }
    // Phase 3: step-b fails → follows "failure" transition → flo.Failed
    handler.checkPendingActions(&shard);
    settleTest(&shard);

    const run = handler.inspect(testKey(.default, "run-6")).?.*;
    // step-a succeeds → step_b → step-b fails → "failure" → flo.Failed
    try testing.expectEqual(WorkflowHandler.RunStatus.failed, run.status);
}

test "step executor: an action completed naming no outcome takes the success transition" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();

    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    registerTestAction(&shard, "step-a");
    registerTestAction(&shard, "step-b");

    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    createTestRun(&handler, testKey(.default, "run-e"), "run-e", "test-wf");
    handler.advanceWorkflow(&shard, testKey(.default, "run-e"));
    settleTest(&shard);
    // Both steps' workers complete with an empty outcome, as a plain
    // complete sends.
    for (0..2) |_| {
        const run = handler.inspect(testKey(.default, "run-e")).?;
        try testing.expectEqual(WorkflowHandler.RunStatus.waiting, run.status);
        completeTestActionWith(&shard, run.pending_action_run_id_owned.?, "");
        handler.checkPendingActions(&shard);
        settleTest(&shard);
    }
    try testing.expectEqual(WorkflowHandler.RunStatus.completed, handler.inspect(testKey(.default, "run-e")).?.*.status);
}

/// A run whose step's parts may pass one log entry together.
const BigStepTest = struct {
    handler: WorkflowHandler = undefined,
    actions: ActionsHandler = undefined,
    shard: Shard = undefined,

    const KEY = testKey(.default, "run-big");

    fn init(t: *BigStepTest, def: []const u8, input: []const u8) !void {
        t.handler = WorkflowHandler.init(testing.allocator);
        t.actions = ActionsHandler.init(testing.allocator);
        t.shard = try createTestShard(&t.actions);
        t.handler.store = &t.shard.defaultPartition().store;
        t.handler.history = t.shard.stream_handler;
        t.shard.workflow_handler = &t.handler;
        t.handler.test_now_ms = @import("stdx").time.milliTimestamp();
        registerTestAction(&t.shard, "step-a");
        registerTestAction(&t.shard, "step-b");
        createTestDef(&t.handler, testKey(.default, "big-wf"), "big-wf", def);
        createTestRunWithInput(&t.handler, KEY, "run-big", "big-wf", input);
    }

    fn deinit(t: *BigStepTest) void {
        destroyTestShard(&t.shard);
        t.actions.deinit();
        t.handler.deinit();
    }

    /// Passes as the shard makes them, `apart_ms` apart, each logged and
    /// applied.
    fn passes(t: *BigStepTest, n: usize, apart_ms: i64) void {
        for (0..n) |_| {
            t.handler.test_now_ms.? += apart_ms;
            _ = t.handler.popPaced(&t.shard);
            t.handler.checkPendingActions(&t.shard);
            settleTest(&t.shard);
            if (t.handler.appliedRun(KEY)) |rec| if (WorkflowHandler.appliedStatus(rec) == .running) t.handler.advanceWorkflow(&t.shard, KEY);
            settleTest(&t.shard);
        }
    }

    fn pass(t: *BigStepTest) void {
        t.passes(8, 20);
    }

    /// One pass, the clock standing still.
    fn lap(t: *BigStepTest) !void {
        const rev = t.handler.appliedRun(KEY).?.rev;
        t.handler.advanceWorkflow(&t.shard, KEY);
        settleTest(&t.shard);
        try testing.expectEqual(rev + 1, t.handler.appliedRun(KEY).?.rev);
    }

    /// A run of `n` waits, one after another, on signals of type `name`,
    /// then of step `last`; `top` is what else its definition says, `pad`
    /// what each step's name ends in.
    fn initWaits(t: *BigStepTest, top: []const u8, name: []const u8, pad: []const u8, n: usize, last: []const u8, input: []const u8) !void {
        var def: std.Io.Writer.Allocating = .init(testing.allocator);
        defer def.deinit();
        const w = &def.writer;
        try w.print("{{\"kind\":\"Workflow\",\"name\":\"big-wf\",\"version\":\"1.0.0\",{s}\"start\":", .{top});
        for (1..n + 1) |i| {
            if (i == 2) try w.writeAll("\"steps\":{");
            if (i > 1) try w.print("\"w{d}{s}\":", .{ i, pad });
            try w.print("{{\"wait_for_signal\":{{\"type\":\"{s}\"}},\"transitions\":{{\"success\":\"", .{name});
            if (i < n) try w.print("w{d}{s}", .{ i + 1, pad }) else try w.writeAll("last");
            try w.writeAll("\"}},");
        }
        if (n == 1) try w.writeAll("\"steps\":{");
        try w.print("\"last\":{s}}}}}", .{last});
        try t.init(def.written(), input);
    }

    /// How many of the run's events are `event`s, of `detail` if given.
    fn count(t: *BigStepTest, event: []const u8, detail: ?[]const u8) usize {
        var n: usize = 0;
        for (t.handler.inspect(KEY).?.history.items) |e| n += @intFromBool(std.mem.eql(u8, e.event_type_owned, event) and (detail == null or std.mem.eql(u8, e.detail_owned, detail.?)));
        return n;
    }

    /// The run's whole output: its record's, or its history's when longer.
    fn expectOutput(t: *BigStepTest, want: []const u8) !void {
        const run = t.handler.inspect(KEY).?;
        for (run.history.items) |e| if (std.mem.eql(u8, e.event_type_owned, runs_machine.OUTPUT_EVENT)) return testing.expectEqualStrings(want, e.detail_owned);
        try testing.expectEqualStrings(want, run.output_owned orelse return error.NoOutput);
    }

    fn signals(t: *BigStepTest, name: []const u8, n: usize) !void {
        var buf: [2048]u8 = undefined;
        const sig = try runs_machine.Signal.encodeInto(&buf, .{ .type = name, .payload = "" });
        for (0..n) |_| {
            var out: Result = .{};
            try t.handler.applyDirect(.workflow_signal, 0, KEY, sig, 1, &out);
            try testing.expect(out.refused() == null);
        }
    }

    /// The action the run waits on, completed with `result`.
    fn complete(t: *BigStepTest, result: []const u8) !void {
        const id = t.handler.inspect(KEY).?.pending_action_run_id_owned orelse return error.NoCall;
        completeTestActionReturning(&t.shard, id, "success", result);
        t.pass();
    }

    /// The action the run waits on, ended failed.
    fn failCall(t: *BigStepTest) !void {
        const id = t.handler.inspect(KEY).?.pending_action_run_id_owned orelse return error.NoCall;
        var buf: [ae.Done.max_size]u8 = undefined;
        _ = try t.shard.raft_node.propose(.call_done, entry_mod.Flags.NONE, try ae.Done.encodeInto(&buf, .{ .ns = NamespaceId.default.int(), .slot = calls_mod.callerSlot(.default, "big-wf"), .run = id, .status = .failed, .outcome = "", .result = "", .back_paced_ms = 0, .back_unpaced_ms = 0, .back_in_stretch = false, .back_tokens_milli = 0, .back_reported = false }));
        settleTest(&t.shard);
        t.pass();
    }

    /// The run's status, its failure's reason printed when it isn't `want`.
    fn expectStatus(t: *BigStepTest, want: WorkflowHandler.RunStatus) !void {
        const run = t.handler.inspect(KEY).?;
        if (run.status != want) for (run.history.items) |evt| std.debug.print("{s}: {s}\n", .{ evt.event_type_owned, evt.detail_owned[0..@min(evt.detail_owned.len, 80)] });
        try testing.expectEqual(want, run.status);
    }

    fn json(comptime n: usize) []const u8 {
        return "\"" ++ comptime @import("stdx").repeat("x", n) ++ "\"";
    }
};

test "step too large: a result and the next call's input, together past an entry, both go through" {
    var t: BigStepTest = .{};
    try t.init("{\"kind\":\"Workflow\",\"name\":\"big-wf\",\"version\":\"1.0.0\",\"start\":{\"run\":\"@actions/step-a\",\"transitions\":{\"success\":\"b\"}}," ++
        "\"steps\":{\"b\":{\"run\":\"@actions/step-b\",\"transitions\":{\"success\":\"flo.Completed\",\"failure\":\"flo.Failed\"}}}}", BigStepTest.json(40_000));
    defer t.deinit();
    t.pass();
    completeTestActionReturning(&t.shard, t.handler.inspect(BigStepTest.KEY).?.pending_action_run_id_owned.?, "success", BigStepTest.json(30_000));
    // Another leader takes the result, from the call's record alone.
    t.shard.raft_node.current_term += 1;
    t.pass();
    try t.expectStatus(.waiting);
    try testing.expectEqualStrings("b", t.handler.appliedRun(BigStepTest.KEY).?.step);
    try t.complete("{}");
    try t.expectStatus(.completed);
}

test "step too large: a run's output that is its last step's large result is kept, and the run completes" {
    var t: BigStepTest = .{};
    try t.init("{\"kind\":\"Workflow\",\"name\":\"big-wf\",\"version\":\"1.0.0\",\"output\":\"$.steps.start.output\"," ++
        "\"start\":{\"run\":\"@actions/step-a\",\"transitions\":{\"success\":\"flo.Completed\"}}}", "{}");
    defer t.deinit();
    t.pass();
    try t.complete(BigStepTest.json(40_000));
    try t.expectStatus(.completed);
}

test "step too large: every signal a run accepted is taken, whatever their names' length" {
    const name = comptime @import("stdx").repeat("s", runs_machine.MAX_SIGNAL_TYPE);
    // Long too, so a pass takes only some.
    const again = comptime @import("stdx").repeat("a", runs_machine.MAX_NAME);
    var t: BigStepTest = .{};
    try t.init("{\"kind\":\"Workflow\",\"name\":\"big-wf\",\"version\":\"1.0.0\",\"start\":{\"wait_for_signal\":{\"type\":\"" ++ name ++ "\"},\"transitions\":{\"success\":\"" ++ again ++ "\"}}," ++
        "\"steps\":{\"" ++ again ++ "\":{\"wait_for_signal\":{\"type\":\"" ++ name ++ "\"},\"transitions\":{\"success\":\"" ++ again ++ "\"}}}}", "{}");
    defer t.deinit();
    try t.signals(name, 59);
    t.passes(1, 20);
    // Stopped part-way: another leader takes the rest, each once.
    const held = t.handler.appliedRun(BigStepTest.KEY).?.sig_held;
    try testing.expect(held > 0 and held < 59);
    t.shard.raft_node.current_term += 1;
    t.passes(64, 20);
    try t.expectStatus(.waiting);
    try testing.expectEqual(@as(u64, 0), t.handler.appliedRun(BigStepTest.KEY).?.sig_held);
    try testing.expectEqual(@as(usize, 59), t.count("step_completed", null));
    try testing.expectEqual(@as(usize, 0), t.count(WorkflowHandler.MARKER_EVENT, null));
}

test "step too large: a wait that times out, then more signals than a pass takes, are each taken once" {
    const name = comptime @import("stdx").repeat("s", runs_machine.MAX_SIGNAL_TYPE);
    // Long too, so a pass takes only some.
    const again = comptime @import("stdx").repeat("a", runs_machine.MAX_NAME);
    var t: BigStepTest = .{};
    try t.init("{\"kind\":\"Workflow\",\"name\":\"big-wf\",\"version\":\"1.0.0\",\"start\":{\"wait_for_signal\":{\"type\":\"never\",\"timeout_ms\":500,\"on_timeout\":\"" ++ again ++ "\"},\"transitions\":{\"success\":\"flo.Completed\"}}," ++
        "\"steps\":{\"" ++ again ++ "\":{\"wait_for_signal\":{\"type\":\"" ++ name ++ "\"},\"transitions\":{\"success\":\"" ++ again ++ "\"}}}}", "{}");
    defer t.deinit();
    t.passes(1, 20);
    try t.expectStatus(.waiting);
    try t.signals(name, 59);
    try testing.expectEqual(@as(u64, 59), t.handler.appliedRun(BigStepTest.KEY).?.sig_held);
    // The timeout's own pass takes some, not all.
    t.handler.test_now_ms.? += 1_000;
    t.handler.checkPendingActions(&t.shard);
    settleTest(&t.shard);
    const held = t.handler.appliedRun(BigStepTest.KEY).?.sig_held;
    try testing.expect(held > 0 and held < 59);
    t.passes(64, 1_000);
    try t.expectStatus(.waiting);
    try testing.expectEqual(@as(u64, 0), t.handler.appliedRun(BigStepTest.KEY).?.sig_held);
    try testing.expectEqual(@as(usize, 1), t.count("signal_timeout", null));
    try testing.expectEqual(@as(usize, 59), t.count("signal_received", null));
}

test "step too large: on either side of where a pass counts as full, the largest call goes out" {
    const pad = comptime @import("stdx").repeat("n", runs_machine.MAX_NAME - 1);
    const S = struct {
        /// Three steps that fail at once, the last of a name of `len` (logged
        /// twice), then the largest call; whether one pass made it.
        fn inOne(len: usize) !bool {
            const a = testing.allocator;
            const name = try a.alloc(u8, len);
            defer a.free(name);
            @memset(name, 'x');
            const def = try std.fmt.allocPrint(a, "{{\"kind\":\"Workflow\",\"name\":\"big-wf\",\"version\":\"1.0.0\",\"start\":{{\"run\":\"{s}\",\"transitions\":{{\"failure\":\"a{s}\"}}}}," ++
                "\"steps\":{{\"a{s}\":{{\"run\":\"{s}\",\"transitions\":{{\"failure\":\"{s}\"}}}},\"{s}\":{{\"run\":\"{s}\",\"transitions\":{{\"failure\":\"z\"}}}},\"z\":{{\"run\":\"@actions/step-b\",\"transitions\":{{\"success\":\"flo.Completed\"}}}}}}}}", .{ no_such_child, pad, pad, no_such_child, name, name, no_such_child });
            defer a.free(def);
            const input = try a.alloc(u8, WorkflowHandler.MAX_LOGGED_CALL - (ae.Call.min_size + "run-big".len + "big-wf".len + "z".len + "step-b".len + ae.MAX_RUN_ID));
            defer a.free(input);
            @memset(input, '1');
            var t: BigStepTest = .{};
            try t.init(def, input);
            defer t.deinit();
            t.handler.advanceWorkflow(&t.shard, BigStepTest.KEY);
            settleTest(&t.shard);
            const one = WorkflowHandler.appliedStatus(t.handler.appliedRun(BigStepTest.KEY).?) == .waiting;
            t.pass();
            try t.expectStatus(.waiting);
            try testing.expectEqual(@as(usize, 1), t.count("awaiting_action", "step-b"));
            return one;
        }
    };
    var under: usize = 1;
    var full: usize = runs_machine.MAX_NAME;
    try testing.expect(try S.inOne(under));
    try testing.expect(!try S.inOne(full));
    while (full - under > 1) {
        const mid = (under + full) / 2;
        if (try S.inOne(mid)) under = mid else full = mid;
    }
}

test "workflow signal: a type as long as a wait may name is kept; one byte longer is refused, and takes no place" {
    var t: BigStepTest = .{};
    try t.init("{\"kind\":\"Workflow\",\"name\":\"big-wf\",\"version\":\"1.0.0\",\"start\":{\"run\":\"@actions/step-a\",\"transitions\":{\"success\":\"flo.Completed\"}}}", "{}");
    defer t.deinit();
    t.pass();
    for ([_]usize{ parser.MAX_SIGNAL_TYPE, parser.MAX_SIGNAL_TYPE + 1 }) |len| {
        const ok = len == parser.MAX_SIGNAL_TYPE;
        var value: [2 + parser.MAX_SIGNAL_TYPE + 1]u8 = @splat('s');
        std.mem.writeInt(u16, value[0..2], @intCast(len), .little);
        var conn = try Connection.init(testing.allocator, -1, 0, 0);
        defer conn.deinit();
        try testing.expectEqual(ok, t.handler.handleSignal(&t.shard, &conn, makeRequest(.workflow_signal, "run-big", value[0 .. 2 + len])) != null);
        if (!ok) {
            const answer = try queuedAnswer(&conn);
            try testing.expectEqual(@backingInt(proto.StatusCode.bad_request), answer.header.status);
            try testing.expectEqualStrings("a signal type is at most 256 bytes, not 257", (try answer.refused()).message);
        }
        settleTest(&t.shard);
        // The first's place, and no other.
        try testing.expectEqual(@as(u64, 1), t.handler.appliedRun(BigStepTest.KEY).?.sig_held);
    }
}

test "step too large: the largest result is a run's whole output, from its last step or an earlier one" {
    const most = comptime BigStepTest.json(@import("../protocol/action_ops.zig").MAX_OUTPUT - 2);
    const A = "{\"kind\":\"Workflow\",\"name\":\"big-wf\",\"version\":\"1.0.0\",\"output\":\" $.steps.start.output\\t\",";
    for ([_]struct { def: []const u8, then: usize }{
        .{ .def = A ++ "\"start\":{\"run\":\"@actions/step-a\",\"transitions\":{\"success\":\"flo.Completed\"}}}", .then = 0 },
        .{ .def = A ++ "\"start\":{\"run\":\"@actions/step-a\",\"transitions\":{\"success\":\"b\"}},\"steps\":{\"b\":{\"run\":\"@actions/step-b\",\"transitions\":{\"success\":\"flo.Completed\"}}}}", .then = 1 },
    }) |c| {
        var t: BigStepTest = .{};
        try t.init(c.def, "{}");
        defer t.deinit();
        t.pass();
        try t.complete(most);
        for (0..c.then) |_| try t.complete("{}");
        try t.expectStatus(.completed);
        try t.expectOutput(most);
    }
}

test "step too large: a run's whole input is its output, an empty one too" {
    for ([_][]const u8{ comptime BigStepTest.json(60_000), "" }) |input| {
        var t: BigStepTest = .{};
        try t.init("{\"kind\":\"Workflow\",\"name\":\"big-wf\",\"version\":\"1.0.0\",\"output\":\"$.input\"," ++
            "\"start\":{\"run\":\"@actions/step-a\",\"input_mapping\":\"{}\",\"transitions\":{\"success\":\"flo.Completed\"}}}", input);
        defer t.deinit();
        t.pass();
        try t.complete("{}");
        try t.expectStatus(.completed);
        // A start with no input is of "{}".
        try t.expectOutput(if (input.len == 0) "{}" else input);
    }
}

test "step too large: a built output that fits is kept; one that doesn't fails the run, with both sizes" {
    for ([_]struct { len: usize, fits: bool }{ .{ .len = 40_000, .fits = true }, .{ .len = 65_400, .fits = false } }) |c| {
        var t: BigStepTest = .{};
        try t.init("{\"kind\":\"Workflow\",\"name\":\"big-wf\",\"version\":\"1.0.0\",\"output\":\"{\\\"r\\\":\\\"$.steps.start.output\\\"}\"," ++
            "\"start\":{\"run\":\"@actions/step-a\",\"transitions\":{\"success\":\"flo.Completed\"}}}", "{}");
        defer t.deinit();
        t.pass();
        const result = (comptime BigStepTest.json(65_400))[0..];
        const buf = try testing.allocator.dupe(u8, result[0..c.len]);
        defer testing.allocator.free(buf);
        buf[c.len - 1] = '"';
        try t.complete(buf);
        try t.expectStatus(if (c.fits) .completed else .failed);
        if (c.fits) continue;
        const items = t.handler.inspect(BigStepTest.KEY).?.history.items;
        const why = items[items.len - 1].detail_owned;
        errdefer std.debug.print("said: {s}\n", .{why});
        var wb: [64]u8 = undefined;
        try testing.expect(std.mem.startsWith(u8, why, try std.fmt.bufPrint(&wb, "the run's output is {d} bytes; this step has room for ", .{c.len + "{\"r\":}".len})));
    }
}

test "step too large: the output of a step that just failed is empty, not an earlier success's" {
    for ([_]bool{ false, true }) |earlier| {
        var t: BigStepTest = .{};
        try t.init("{\"kind\":\"Workflow\",\"name\":\"big-wf\",\"version\":\"1.0.0\",\"output\":\"$.steps.x.output\"," ++
            "\"start\":{\"run\":\"@actions/step-a\",\"transitions\":{\"success\":\"x\"}}," ++
            "\"steps\":{\"x\":{\"run\":\"@actions/step-b\",\"transitions\":{\"success\":\"x\",\"failure\":\"flo.Completed\"}}}}", "{}");
        defer t.deinit();
        t.pass();
        try t.complete("\"a\"");
        if (earlier) try t.complete("\"old\"");
        try t.failCall();
        try t.expectStatus(.completed);
        try t.expectOutput("{}");
    }
}

test "step too large: a step whose call's record is gone is refused once, and the run goes on as for a lost call" {
    var t: BigStepTest = .{};
    try t.init("{\"kind\":\"Workflow\",\"name\":\"big-wf\",\"version\":\"1.0.0\",\"start\":{\"run\":\"@actions/step-a\",\"transitions\":{\"success\":\"flo.Completed\",\"failure\":\"b\"}}," ++
        "\"steps\":{\"b\":{\"run\":\"@actions/step-b\",\"transitions\":{\"success\":\"flo.Completed\"}}}}", "{}");
    defer t.deinit();
    t.pass();
    const id = t.handler.inspect(BigStepTest.KEY).?.pending_action_run_id_owned.?;
    completeTestActionReturning(&t.shard, id, "success", "{}");
    // Cleared in the log before the step that takes it, which is decided
    // with the record still there.
    try WorkflowHandler.proposeClear(&t.shard, .default, calls_mod.callerSlot(.default, "big-wf"), id);
    t.handler.checkPendingActions(&t.shard);
    settleTest(&t.shard);
    try t.expectStatus(.waiting);
    try testing.expectEqual(@as(u32, 1), t.handler.refusals.count());
    // Nothing else wakes it: its own timer does.
    t.passes(2, 2_000);
    try testing.expectEqual(@as(usize, 1), t.count("action_lost", null));
    try testing.expectEqualStrings("b", t.handler.appliedRun(BigStepTest.KEY).?.step);
    try t.complete("{}");
    try t.expectStatus(.completed);
}

/// No workflow's name is this long: a step that calls it fails at once.
const no_such_child = "@workflow/" ++ @as([WorkflowHandler.MAX_WORKFLOW_NAME_LEN + 1]u8, @splat('x'));

test "step too large: a loop that never waits ends at its bound, however slow its laps, passes and leaders" {
    var t: BigStepTest = .{};
    try t.init("{\"kind\":\"Workflow\",\"name\":\"big-wf\",\"version\":\"1.0.0\",\"start\":{\"run\":\"" ++ no_such_child ++ "\",\"transitions\":{\"failure\":\"again\"}}," ++
        "\"steps\":{\"again\":{\"run\":\"" ++ no_such_child ++ "\",\"transitions\":{\"failure\":\"again\"}}}}", "{}");
    defer t.deinit();
    var n: usize = 0;
    while (!t.handler.inspect(BigStepTest.KEY).?.status.isTerminal() and n < 64) : (n += 1) {
        t.passes(1, 1_000);
        if (n == 3) t.shard.raft_node.current_term += 1;
    }
    try t.expectStatus(.failed);
    try testing.expect(n > 4);
    try testing.expectEqual(@as(usize, 1), t.count("workflow_failed", "max step limit reached"));
    try testing.expectEqual(@as(usize, WorkflowHandler.MAX_ADVANCE_STEPS), t.count("step_started", null));
}

test "step too large: a fast run's short events are all logged, past what one step may carry" {
    var t: BigStepTest = .{};
    try t.init("{\"kind\":\"Workflow\",\"name\":\"big-wf\",\"version\":\"1.0.0\",\"lap_rate\":65535,\"max_steps\":60,\"start\":{\"run\":\"" ++ no_such_child ++ "\",\"transitions\":{\"failure\":\"s\"}}," ++
        "\"steps\":{\"s\":{\"run\":\"" ++ no_such_child ++ "\",\"transitions\":{\"failure\":\"s\"}}}}", "{}");
    defer t.deinit();
    t.passes(16, 20);
    try t.expectStatus(.failed);
    try testing.expectEqual(@as(usize, 60), t.count("step_started", null));
    try testing.expectEqual(@as(usize, 60), t.count("step_completed", null));
    try testing.expectEqual(@as(usize, 0), t.count(WorkflowHandler.MARKER_EVENT, null));
}

test "step too large: a run fed more signals than that bound goes on" {
    const name = comptime @import("stdx").repeat("s", runs_machine.MAX_SIGNAL_TYPE);
    // Long too, so a pass takes only some.
    const again = comptime @import("stdx").repeat("a", runs_machine.MAX_NAME);
    var t: BigStepTest = .{};
    try t.init("{\"kind\":\"Workflow\",\"name\":\"big-wf\",\"version\":\"1.0.0\",\"start\":{\"wait_for_signal\":{\"type\":\"" ++ name ++ "\"},\"transitions\":{\"success\":\"" ++ again ++ "\"}}," ++
        "\"steps\":{\"" ++ again ++ "\":{\"wait_for_signal\":{\"type\":\"" ++ name ++ "\"},\"transitions\":{\"success\":\"" ++ again ++ "\"}}}}", "{}");
    defer t.deinit();
    // Never drained, so it never logs a wait: some are held as each pass ends.
    for (0..40) |_| {
        const held = t.handler.appliedRun(BigStepTest.KEY).?.sig_held;
        try t.signals(name, @intCast(runs_machine.MAX_SIGNALS - held));
        t.passes(1, 20);
        try testing.expect(t.handler.appliedRun(BigStepTest.KEY).?.sig_held > 0);
    }
    try testing.expect(t.count("signal_received", null) > WorkflowHandler.MAX_ADVANCE_STEPS + 64);
    t.passes(8, 20);
    try t.expectStatus(.waiting);
}

test "step too large: the largest call still goes out after a pass as full as one may be" {
    // Steps that fail at once, with the longest names, then the call.
    const pad = comptime @import("stdx").repeat("n", runs_machine.MAX_NAME - 1);
    inline for (.{ 1, 2, 3, 4 }) |before| {
        comptime var steps: []const u8 = "";
        inline for (0..before) |i| steps = steps ++ std.fmt.comptimePrint("\"{d}", .{i}) ++ pad ++ "\":{\"run\":\"" ++ no_such_child ++ "\",\"transitions\":{\"failure\":\"" ++
            (if (i + 1 < before) std.fmt.comptimePrint("{d}", .{i + 1}) ++ pad else "z" ++ pad) ++ "\"}},";
        const def = "{\"kind\":\"Workflow\",\"name\":\"big-wf\",\"version\":\"1.0.0\",\"start\":{\"run\":\"" ++ no_such_child ++ "\",\"transitions\":{\"failure\":\"0" ++ pad ++ "\"}}," ++
            "\"steps\":{" ++ steps ++ "\"z" ++ pad ++ "\":{\"run\":\"@actions/step-b\",\"transitions\":{\"success\":\"flo.Completed\"}}}}";
        // Its other fields' room in the call: ids are at most MAX_RUN_ID.
        const rest = ae.Call.min_size + "run-big".len + "big-wf".len + runs_machine.MAX_NAME + "step-b".len + ae.MAX_RUN_ID;
        const input = try testing.allocator.alloc(u8, WorkflowHandler.MAX_LOGGED_CALL - rest);
        defer testing.allocator.free(input);
        @memset(input, '1');
        var t: BigStepTest = .{};
        try t.init(def, input);
        defer t.deinit();
        t.passes(16, 20);
        try t.expectStatus(.waiting);
        try testing.expectEqual(@as(usize, 1), t.count("awaiting_action", "step-b"));
        try t.complete("{}");
        try t.expectStatus(.completed);
    }
}

test "step too large: the largest call goes out in the step that takes a failed call of the longest name and is nearly full" {
    const long = comptime @import("stdx").repeat("n", runs_machine.MAX_NAME - 1);
    // Fails at once between the two calls: its name, logged twice, nearly
    // fills the pass.
    const mid = comptime @import("stdx").repeat("m", 850);
    const input = try testing.allocator.alloc(u8, WorkflowHandler.MAX_LOGGED_CALL - (ae.Call.min_size + "run-big".len + "big-wf".len + runs_machine.MAX_NAME + "step-b".len + ae.MAX_RUN_ID));
    defer testing.allocator.free(input);
    @memset(input, '1');
    var t: BigStepTest = .{};
    try t.init("{\"kind\":\"Workflow\",\"name\":\"big-wf\",\"version\":\"1.0.0\",\"start\":{\"run\":\"" ++ no_such_child ++ "\",\"transitions\":{\"failure\":\"a" ++ long ++ "\"}}," ++
        "\"steps\":{\"a" ++ long ++ "\":{\"run\":\"@actions/step-a\",\"input_mapping\":\"{}\",\"transitions\":{\"failure\":\"" ++ mid ++ "\"}}," ++
        "\"" ++ mid ++ "\":{\"run\":\"" ++ no_such_child ++ "\",\"transitions\":{\"failure\":\"b" ++ long ++ "\"}}," ++
        "\"b" ++ long ++ "\":{\"run\":\"@actions/step-b\",\"transitions\":{\"success\":\"flo.Completed\"}}}}", input);
    defer t.deinit();
    t.pass();
    try testing.expectEqual(@as(usize, 1), t.count("awaiting_action", "step-a"));
    const rev = t.handler.appliedRun(BigStepTest.KEY).?.rev;
    try t.failCall();
    try t.expectStatus(.waiting);
    try testing.expectEqual(@as(usize, 1), t.count("awaiting_action", "step-b"));
    // In one step: a pass that stopped first would take two.
    try testing.expectEqual(rev + 1, t.handler.appliedRun(BigStepTest.KEY).?.rev);
    try t.complete("{}");
    try t.expectStatus(.completed);
}

test "step too large: a step logged between a plan's executors, but not inside its plan, starts and is counted again" {
    // The same place in the plan, logged by a full record and by a step that
    // took a failed executor's call: only the first is the same start. The
    // second is put here by hand: no resume's events fill a record today.
    for ([_]bool{ true, false }) |inside| {
        var t: BigStepTest = .{};
        try t.init("{\"kind\":\"Workflow\",\"name\":\"big-wf\",\"version\":\"1.0.0\",\"plans\":{\"p\":{\"executors\":[{\"name\":\"a\",\"run\":\"@actions/step-a\"},{\"name\":\"b\",\"run\":\"@actions/step-b\"}]}}," ++
            "\"start\":{\"run\":\"@plan/p\",\"transitions\":{\"success\":\"flo.Completed\"}}}", "{}");
        defer t.deinit();
        const rec = t.handler.appliedRun(BigStepTest.KEY).?;
        var p: progress_mod.Progress = .{ .steps_taken = 1, .steps_unwaited = 1, .mid_plan = inside, .plan_executor_idx = 1, .plan_order_len = 2 };
        p.plan_order[1] = 1;
        var pb: [progress_mod.Progress.max_size]u8 = undefined;
        var sb: [512]u8 = undefined;
        const step = try runs_machine.Step.encodeInto(&sb, .{
            .created_ns = rec.created_ns,
            .rev = rec.rev,
            .step = rec.step,
            .events = .{ .bytes = "", .count = 0 },
            .outputs = .{ .bytes = "", .count = 0 },
            .wait = .none,
            .wait_kind = .action,
            .wait_slot = 0,
            .wait_on = "",
            .wait_due_ms = 0,
            .wait_timeout_to = "",
            .progress = p.encode(&pb),
            .settles = "",
            .takes = .{ .bytes = "", .count = 0 },
            .caller_slot = 0,
            .workflow = "big-wf",
            .ends = 0,
            .takes_result = false,
            .output_of = .none,
            .output = "",
            .call = "",
            .end_paced_ms = 0,
            .end_unpaced_ms = 0,
            .end_in_stretch = false,
            .end_tokens_milli = 0,
        });
        var out: Result = .{};
        try t.handler.applyDirect(.workflow_step, 0, BigStepTest.KEY, step, 1, &out);
        try testing.expect(out.refused() == null);
        t.pass();
        try t.expectStatus(.waiting);
        try testing.expectEqual(@as(usize, 1), t.count("plan_executor_start", "b"));
        try testing.expectEqual(@as(usize, if (inside) 0 else 1), t.count("step_started", null));
        try testing.expectEqual(@as(u64, if (inside) 1 else 2), t.handler.inspect(BigStepTest.KEY).?.steps_taken);
    }
}

test "step too large: how many signals one pass takes, and it logs every event" {
    const repeat = @import("stdx").repeat;
    // The clock stands still, so a second lap would show in what is held.
    for ([_]struct { type: []const u8, step: []const u8 = "again", takes: u64 }{
        .{ .type = "go", .takes = 64 },
        .{ .type = comptime repeat("s", 203), .takes = 64 },
        .{ .type = comptime repeat("s", runs_machine.MAX_SIGNAL_TYPE), .takes = 64 },
        .{ .type = comptime repeat("s", runs_machine.MAX_SIGNAL_TYPE), .step = comptime repeat("n", runs_machine.MAX_NAME), .takes = 38 },
    }) |c| {
        const def = try std.fmt.allocPrint(testing.allocator, "{{\"kind\":\"Workflow\",\"name\":\"big-wf\",\"version\":\"1.0.0\",\"start\":{{\"wait_for_signal\":{{\"type\":\"{s}\"}},\"transitions\":{{\"success\":\"{s}\"}}}}," ++
            "\"steps\":{{\"{s}\":{{\"wait_for_signal\":{{\"type\":\"{s}\"}},\"transitions\":{{\"success\":\"{s}\"}}}}}}}}", .{ c.type, c.step, c.step, c.type, c.step });
        defer testing.allocator.free(def);
        var t: BigStepTest = .{};
        try t.init(def, "{}");
        defer t.deinit();
        try t.signals(c.type, runs_machine.MAX_SIGNALS);
        try t.lap();
        try testing.expectEqual(runs_machine.MAX_SIGNALS - c.takes, t.handler.appliedRun(BigStepTest.KEY).?.sig_held);
        try testing.expectEqual(c.takes, t.count("step_completed", null));
        t.passes(16, 20);
        try t.expectStatus(.waiting);
        try testing.expectEqual(@as(u64, 0), t.handler.appliedRun(BigStepTest.KEY).?.sig_held);
        try testing.expectEqual(@as(usize, runs_machine.MAX_SIGNALS), t.count("step_completed", null));
        try testing.expectEqual(@as(usize, 0), t.count(WorkflowHandler.MARKER_EVENT, null));
    }
}

test "step too large: a step with every field at its longest fits beside the most its pass may hold" {
    const a = testing.allocator;
    const name = comptime @import("stdx").repeat("n", runs_machine.MAX_NAME);
    const held = try a.alloc(u8, WorkflowHandler.STEP_ROOM - runs_machine.Event.min_size);
    defer a.free(held);
    @memset(held, 'h');
    const eb = try a.alloc(u8, persistence_mod.MAX_PERSIST_PAYLOAD);
    defer a.free(eb);
    var events: wire_schema.Writer = .{ .buf = eb };
    for ([_][2][]const u8{ .{ "", held }, .{ "waiting_for_signal", name[0..runs_machine.MAX_SIGNAL_TYPE] }, .{ "step_completed", name }, .{ "workflow_timed_out", name } }) |e|
        try runs_machine.Event.encode(&events, .{ .event = e[0], .detail = e[1], .at_ms = 0 });
    var ob: [2 * runs_machine.MAX_NAME]u8 = undefined;
    var outputs: wire_schema.Writer = .{ .buf = &ob };
    try runs_machine.StepOutput.encode(&outputs, .{ .step = name, .outcome = name[0..ae.MAX_OUTCOME], .output = "{}" });
    var tb: [2 * runs_machine.MAX_NAME]u8 = undefined;
    var takes: wire_schema.Writer = .{ .buf = &tb };
    try runs_machine.Take.encode(&takes, .{ .type = name[0..runs_machine.MAX_SIGNAL_TYPE] });
    const buf = try a.alloc(u8, persistence_mod.MAX_PERSIST_PAYLOAD);
    defer a.free(buf);
    const step = try runs_machine.Step.encodeInto(buf, .{
        .created_ns = 0,
        .rev = 0,
        .step = name,
        .events = .{ .bytes = events.written(), .count = 4 },
        .outputs = .{ .bytes = outputs.written(), .count = 1 },
        .wait = .signal,
        .wait_kind = .action,
        .wait_slot = 0,
        .wait_on = name[0..runs_machine.MAX_WAIT_ON],
        .wait_due_ms = 0,
        .wait_timeout_to = name,
        .progress = name[0..progress_mod.Progress.max_size],
        .settles = name[0..ae.MAX_RUN_ID],
        .takes = .{ .bytes = takes.written(), .count = 1 },
        .caller_slot = 0,
        .workflow = name[0..WorkflowHandler.MAX_WORKFLOW_NAME_LEN],
        .ends = 0,
        .takes_result = false,
        .output_of = .none,
        .output = "",
        .call = "",
        .end_paced_ms = 0,
        .end_unpaced_ms = 0,
        .end_in_stretch = false,
        .end_tokens_milli = 0,
    });
    try testing.expectEqual(WorkflowHandler.STEP_LIMIT, step.len);
}

test "step too large: a run's built output fits, however many signals were waiting before the step that completes it" {
    const type_name = comptime @import("stdx").repeat("s", runs_machine.MAX_SIGNAL_TYPE);
    // Resolved twice in the output, which fits an entry with its own step,
    // and not with one signal's before it.
    const input = "{\"b\":" ++ comptime BigStepTest.json(32_450) ++ "}";
    const End = struct { step: []const u8, laps: usize };
    for ([_]End{
        .{ .step = "{\"wait_for_signal\":{\"type\":\"go\"},\"transitions\":{\"success\":\"flo.Completed\"}}", .laps = 2 },
        .{ .step = "{\"wait_for_signal\":{\"type\":\"go\"},\"transitions\":{\"success\":\"shipped\"}}", .laps = 2 },
        // Fails the run, with no output: as any other wait.
        .{ .step = "{\"wait_for_signal\":{\"type\":\"go\"},\"transitions\":{\"success\":\"dropped\"}}", .laps = 1 },
    }) |end| for ([_]usize{ 1, 20 }) |before| {
        var t: BigStepTest = .{};
        try t.initWaits("\"output\":\"{\\\"x\\\":\\\"$.input.b\\\",\\\"y\\\":\\\"$.input.b\\\"}\",\"terminals\":{\"shipped\":{\"status\":\"completed\"},\"dropped\":{\"status\":\"failed\"}},", type_name, "", before, end.step, input);
        defer t.deinit();
        try t.signals(type_name, before);
        try t.signals("go", 1);
        for (0..end.laps) |_| {
            try t.expectStatus(.running);
            try t.lap();
        }
        try t.expectStatus(if (end.laps == 2) .completed else .failed);
        if (end.laps == 2) {
            const run = t.handler.inspect(BigStepTest.KEY).?;
            const long = for (run.history.items) |e| {
                if (std.mem.eql(u8, e.event_type_owned, runs_machine.OUTPUT_EVENT)) break e.detail_owned;
            } else return error.NoOutput;
            try testing.expect(long.len > 64_900);
        } else try testing.expectEqual(@as(usize, 1), t.count("workflow_failed", "dropped"));
    };
}

test "step too large: a run step that completes its run by failing at once has the room the largest call would" {
    const type_name = comptime @import("stdx").repeat("s", runs_machine.MAX_SIGNAL_TYPE);
    const input = "{\"b\":" ++ comptime BigStepTest.json(30_000) ++ "}";
    var t: BigStepTest = .{};
    try t.initWaits("\"output\":\"{\\\"x\\\":\\\"$.input.b\\\",\\\"y\\\":\\\"$.input.b\\\"}\",", type_name, "", 20, "{\"run\":\"" ++ no_such_child ++ "\",\"input_mapping\":\"{}\",\"transitions\":{\"failure\":\"flo.Completed\"}}", input);
    defer t.deinit();
    try t.signals(type_name, 20);
    t.passes(4, 20);
    try t.expectStatus(.completed);
}

test "step too large: a pass's most events are logged, whatever took them" {
    const a = testing.allocator;
    var def: std.Io.Writer.Allocating = .init(a);
    defer def.deinit();
    // 18 steps that fail at once, three events each, then a loop of waits.
    try def.writer.writeAll("{\"kind\":\"Workflow\",\"name\":\"big-wf\",\"version\":\"1.0.0\",\"start\":{\"run\":\"" ++ no_such_child ++ "\",\"transitions\":{\"failure\":\"f1\"}},\"steps\":{");
    for (1..18) |i| try def.writer.print("\"f{d}\":{{\"run\":\"" ++ no_such_child ++ "\",\"transitions\":{{\"failure\":\"f{d}\"}}}},", .{ i, i + 1 });
    try def.writer.writeAll("\"f18\":{\"wait_for_signal\":{\"type\":\"go\"},\"transitions\":{\"success\":\"f18\"}}}}");
    var t: BigStepTest = .{};
    try t.init(def.written(), "{}");
    defer t.deinit();
    try t.signals("go", runs_machine.MAX_SIGNALS);
    try t.lap();
    const held = t.handler.appliedRun(BigStepTest.KEY).?.sig_held;
    try testing.expect(held > 0 and held < runs_machine.MAX_SIGNALS);
    t.passes(8, 20);
    try t.expectStatus(.waiting);
    try testing.expectEqual(@as(usize, 18 + runs_machine.MAX_SIGNALS), t.count("step_completed", null));
    try testing.expectEqual(@as(usize, 0), t.count(WorkflowHandler.MARKER_EVENT, null));
}

test "step too large: how many laps signals and then a call take, and the largest call still goes out" {
    const a = testing.allocator;
    const type_name = comptime @import("stdx").repeat("s", runs_machine.MAX_SIGNAL_TYPE);
    // What the largest call leaves its input, its other fields as here.
    const rest = ae.Call.min_size + "run-big".len + "big-wf".len + "last".len + "step-b".len + ae.MAX_RUN_ID;
    const largest = try a.alloc(u8, WorkflowHandler.MAX_LOGGED_CALL - rest);
    defer a.free(largest);
    @memset(largest, '1');
    const step = "{\"run\":\"@actions/step-b\",\"transitions\":{\"success\":\"flo.Completed\"}}";
    const plan = "{\"run\":\"@plan/p\",\"transitions\":{\"success\":\"flo.Completed\"}}";
    const plans = "\"plans\":{\"p\":{\"executors\":[{\"name\":\"a\",\"run\":\"@actions/step-b\"}]}},";
    // Beside this one the signals fit; not beside half as much again.
    const middling = largest[0..20_000];
    // The signals alone fill a pass, their definition nearly an entry.
    const pad = comptime @import("stdx").repeat("n", 346);
    for ([_]struct { input: []const u8, pad: []const u8 = "", laps: usize }{
        .{ .input = "{}", .laps = 1 },
        .{ .input = middling, .laps = 1 },
        .{ .input = largest[0..30_000], .laps = 2 },
        .{ .input = largest, .laps = 2 },
        .{ .input = "{}", .pad = pad, .laps = 2 },
    }) |c| for ([_][2][]const u8{ .{ "", step }, .{ plans, plan } }) |last| {
        var t: BigStepTest = .{};
        try t.initWaits(last[0], type_name, c.pad, runs_machine.MAX_SIGNALS, last[1], c.input);
        defer t.deinit();
        try t.signals(type_name, runs_machine.MAX_SIGNALS);
        for (0..c.laps) |_| {
            try testing.expectEqual(@as(usize, 0), t.count("awaiting_action", null));
            try t.lap();
        }
        try testing.expectEqual(@as(usize, 1), t.count("awaiting_action", "step-b"));
        try testing.expectEqual(@as(u64, 0), t.handler.appliedRun(BigStepTest.KEY).?.sig_held);
        try testing.expectEqual(@as(u64, runs_machine.MAX_SIGNALS + 1), t.handler.inspect(BigStepTest.KEY).?.steps_taken);
        try t.complete("{}");
        try t.expectStatus(.completed);
    };
}

test "step too large: a plan whose pass fills goes on at its next executor, each tried once, its step started once" {
    const a = testing.allocator;
    var def: std.Io.Writer.Allocating = .init(a);
    defer def.deinit();
    try def.writer.writeAll("{\"kind\":\"Workflow\",\"name\":\"big-wf\",\"version\":\"1.0.0\",\"max_steps\":1,\"plans\":{\"p\":{\"executors\":[");
    // No action's name is so long: each fails at once, but the last.
    const long: [ae.MAX_ACTION_NAME + 1]u8 = @splat('x');
    for (0..plan_types.MAX_PLAN_EXECUTORS - 1) |i| try def.writer.print("{{\"name\":\"e{d}\",\"run\":\"@actions/{s}\"}},", .{ i, &long });
    try def.writer.writeAll("{\"name\":\"last\",\"run\":\"@actions/step-a\"}]}},\"start\":{\"run\":\"@plan/p\",\"transitions\":{\"success\":\"flo.Completed\"}}}");
    // The largest call, so little may be held before it.
    const input = try a.alloc(u8, WorkflowHandler.MAX_LOGGED_CALL - (ae.Call.min_size + "run-big".len + "big-wf".len + "start".len + "step-a".len + ae.MAX_RUN_ID));
    defer a.free(input);
    @memset(input, '1');
    var t: BigStepTest = .{};
    try t.init(def.written(), input);
    defer t.deinit();
    t.passes(1, 20);
    // Stopped part-way, waiting for nothing: another leader goes on.
    try t.expectStatus(.running);
    t.shard.raft_node.current_term += 1;
    t.pass();
    try t.expectStatus(.waiting);
    try testing.expectEqual(@as(usize, 1), t.count("step_started", null));
    try testing.expectEqual(@as(u64, 1), t.handler.inspect(BigStepTest.KEY).?.steps_taken);
    for (0..plan_types.MAX_PLAN_EXECUTORS - 1) |i| {
        var nb: [8]u8 = undefined;
        try testing.expectEqual(@as(usize, 1), t.count("plan_executor_start", try std.fmt.bufPrint(&nb, "e{d}", .{i})));
    }
    try testing.expectEqual(@as(usize, 1), t.count("plan_executor_start", "last"));
    try t.complete("{}");
    try t.expectStatus(.completed);
}

test "step executor: a step starts with all its retries, however the run reached it" {
    const allocator = testing.allocator;
    const B =
        \\"b":{"run":"@actions/b","retry":{"max_attempts":2},"transitions":{"success":"b","failure":"flo.Failed"}}}}
    ;
    const A =
        \\{"kind":"Workflow","name":"rc-wf","version":"1.0.0","start":{"run":"@actions/a","retry":{"max_attempts":2},
    ;
    const Via = enum { action, signal, timeout, no_wait };
    const defs = std.EnumArray(Via, []const u8).init(.{
        .action = A ++
            \\"transitions":{"success":"b"}},"steps":{
        ++ B,
        .signal = A ++
            \\"transitions":{"success":"w"}},"steps":{"w":{"wait_for_signal":{"type":"a"},"transitions":{"success":"b"}},
        ++ B,
        .timeout = A ++
            \\"transitions":{"success":"w"}},"steps":{"w":{"wait_for_signal":{"type":"go","timeout_ms":1000,"on_timeout":"b"},"transitions":{"success":"b"}},
        ++ B,
        // No workflow's name is this long: it fails before any call is made.
        .no_wait = "{\"kind\":\"Workflow\",\"name\":\"rc-wf\",\"version\":\"1.0.0\",\"start\":{\"run\":\"@workflow/" ++ @as([WorkflowHandler.MAX_WORKFLOW_NAME_LEN + 1]u8, @splat('x')) ++
            \\","retry":{"max_attempts":2},"transitions":{"success":"b","failure":"b"}},"steps":{
        ++ B,
    });
    // `a` uses both its retries and succeeds, or fails in one pass with no call. `b` does too, and goes back to
    // itself; then it fails until the run ends.
    const outcomes = [_][]const u8{ "failure", "failure", "success", "failure", "failure", "success", "failure", "failure", "failure" };
    for (std.enums.values(Via)) |via| {
        errdefer std.debug.print("b reached by: {s}\n", .{@tagName(via)});
        var handler = WorkflowHandler.init(allocator);
        defer handler.deinit();
        var actions = ActionsHandler.init(allocator);
        defer actions.deinit();
        var shard = try createTestShard(&actions);
        defer destroyTestShard(&shard);
        handler.store = &shard.defaultPartition().store;
        handler.history = shard.stream_handler;
        shard.workflow_handler = &handler;
        registerTestAction(&shard, "a");
        registerTestAction(&shard, "b");
        const key = testKey(.default, "run-rc");
        createTestDef(&handler, testKey(.default, "rc-wf"), "rc-wf", defs.get(via));
        createTestRun(&handler, key, "run-rc", "rc-wf");
        handler.advanceWorkflow(&shard, key);
        settleTest(&shard);
        for (outcomes, 0..) |outcome, i| {
            if (via == .no_wait and i < 3) continue;
            if (i == 3 and (via == .signal or via == .timeout)) {
                try testing.expectEqual(WorkflowHandler.RunStatus.waiting, handler.inspect(key).?.status);
                if (via == .signal) {
                    signalTestRun(&handler, key, 1, 1); // type "a"
                    handler.advanceWorkflow(&shard, key);
                } else handler.checkPendingActionsAt(&shard, handler.nowMs() + 2_000);
                settleTest(&shard);
            }
            const r = handler.inspect(key).?;
            // Every retry still allowed: the run hasn't ended early.
            try testing.expect(!r.status.isTerminal());
            completeTestActionWith(&shard, r.pending_action_run_id_owned.?, outcome);
            handler.checkPendingActions(&shard);
            settleTest(&shard);
        }
        // And none past them.
        try testing.expectEqual(WorkflowHandler.RunStatus.failed, handler.inspect(key).?.status);
    }
}

test "step executor: retry on failure" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();

    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    registerTestAction(&shard, "flaky"); // always fails

    createTestDef(&handler, testKey(.default, "retry-wf"), "retry-wf", test_retry_workflow_json);
    createTestRun(&handler, testKey(.default, "run-7"), "run-7", "retry-wf");

    // Initial attempt: flaky action parks
    handler.advanceWorkflow(&shard, testKey(.default, "run-7"));
    settleTest(&shard);

    // Drive attempts: 1 original + 3 retries (max_attempts=3) = 4 total
    // Each iteration: complete current action with "failure", checkPendingActions
    // (which either retries→re-parks, or exhausts retries→flo.Failed)
    var attempt: u32 = 0;
    while (attempt < 5) : (attempt += 1) {
        const run_ptr = handler.inspect(testKey(.default, "run-7")).?;
        if (run_ptr.status.isTerminal()) break;
        const rid = run_ptr.pending_action_run_id_owned orelse break;
        completeTestActionWith(&shard, rid, "failure");
        handler.checkPendingActions(&shard);
        settleTest(&shard);
    }

    const run = handler.inspect(testKey(.default, "run-7")).?.*;
    // Should fail after retries exhausted (max_attempts=3 means up to 3 retries)
    try testing.expectEqual(WorkflowHandler.RunStatus.failed, run.status);
    // History should include retry events
    var retry_count: u32 = 0;
    for (run.history.items) |evt| {
        if (std.mem.eql(u8, evt.event_type_owned, "step_retry")) {
            retry_count += 1;
        }
    }
    try testing.expect(retry_count >= 2); // at least 2 retries before final failure
}

// Two executors that always fail, each with one retry, under
// health-weighted selection: a failure lowers the failing executor's health,
// which used to sort it under the pass's next position, so one executor ran
// past its retries and the other was never tried.
const test_plan_exhaust_workflow_json =
    \\{"kind":"Workflow","name":"plan-wf","version":"1.0.0",
    \\"plans":{"charge":{"selection":"health-weighted","executors":[
    \\{"name":"stripe","run":"@actions/stripe","retry":{"max_attempts":1},"breaker":{"failure_threshold":50}},
    \\{"name":"paypal","run":"@actions/paypal","retry":{"max_attempts":1},"breaker":{"failure_threshold":50}}]}},
    \\"start":{"run":"@plan/charge","transitions":{"success":"flo.Completed","failure":"flo.Failed"}}}
;

test "step executor: a plan whose executors all fail fails the step after one pass" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();

    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    registerTestAction(&shard, "stripe");
    registerTestAction(&shard, "paypal");

    createTestDef(&handler, testKey(.default, "plan-wf"), "plan-wf", test_plan_exhaust_workflow_json);
    createTestRun(&handler, testKey(.default, "run-plan"), "run-plan", "plan-wf");

    handler.advanceWorkflow(&shard, testKey(.default, "run-plan"));
    settleTest(&shard);

    // Each executor runs once and retries once: four tasks in all.
    var tasks: u32 = 0;
    while (tasks < 40) : (tasks += 1) {
        const run_ptr = handler.inspect(testKey(.default, "run-plan")).?;
        if (run_ptr.status.isTerminal()) break;
        const rid = run_ptr.pending_action_run_id_owned orelse break;
        completeTestActionWith(&shard, rid, "failure");
        handler.checkPendingActions(&shard);
        settleTest(&shard);
    }

    const run = handler.inspect(testKey(.default, "run-plan")).?.*;
    try testing.expectEqual(WorkflowHandler.RunStatus.failed, run.status);
    try testing.expectEqual(@as(u32, 4), tasks);
    var exhausted: [2]u32 = .{ 0, 0 };
    for (run.history.items) |evt| {
        if (!std.mem.eql(u8, evt.event_type_owned, "plan_executor_exhausted")) continue;
        const i: usize = if (std.mem.eql(u8, evt.detail_owned, "stripe")) 0 else 1;
        exhausted[i] += 1;
    }
    try testing.expectEqual([2]u32{ 1, 1 }, exhausted);
}

const SelectionOpts = struct {
    /// How many executors, from the first, have a breaker.
    breakers: usize = 1,
    /// Their failures to open, and then open for an hour.
    threshold: u32 = 1,
    /// The step's input is the run's `s` twice.
    doubled_input: bool = false,
};

/// A plan of `executors` executors e0, e1, ..., by `selection`, each tried
/// once a pass; the first `opts.breakers` with a breaker.
fn selectionWorkflowJson(buf: []u8, selection: []const u8, executors: usize, opts: SelectionOpts) []const u8 {
    var w: std.Io.Writer = .fixed(buf);
    w.print("{{\"kind\":\"Workflow\",\"name\":\"sel-wf\",\"version\":\"1.0.0\",\"plans\":{{\"p\":{{\"selection\":\"{s}\",\"executors\":[", .{selection}) catch unreachable;
    for (0..executors) |i| {
        if (i > 0) w.writeAll(",") catch unreachable;
        w.print("{{\"name\":\"e{d}\",\"run\":\"@actions/e{d}\",\"retry\":{{\"max_attempts\":1}}", .{ i, i }) catch unreachable;
        if (i < opts.breakers) w.print(",\"breaker\":{{\"failure_threshold\":{d},\"cooldown_ms\":3600000}}", .{opts.threshold}) catch unreachable;
        w.writeAll("}") catch unreachable;
    }
    w.writeAll("]}},\"start\":{\"run\":\"@plan/p\",") catch unreachable;
    if (opts.doubled_input) w.writeAll("\"input_mapping\":\"{\\\"a\\\":\\\"$.input.s\\\",\\\"b\\\":\\\"$.input.s\\\"}\",") catch unreachable;
    w.writeAll("\"transitions\":{\"success\":\"flo.Completed\",\"failure\":\"flo.Failed\"}}}") catch unreachable;
    return w.buffered();
}

/// Runs one pass of a fresh run named `name`, completing each task with
/// `outcome`: the executors it started, in order, as "e0e2..." into `buf`.
fn runSelectionPass(handler: *WorkflowHandler, shard: *Shard, name: []const u8, outcome: []const u8, buf: []u8) []const u8 {
    var kb: [KEY_PREFIX + 32]u8 = undefined;
    const key = writeKey(&kb, .default, name);
    createTestRun(handler, key, name, "sel-wf");
    handler.advanceWorkflow(shard, key);
    settleTest(shard);
    var n: usize = 0;
    while (n < 16) : (n += 1) {
        const run = handler.inspect(key).?;
        if (run.status.isTerminal()) break;
        const rid = run.pending_action_run_id_owned orelse break;
        completeTestActionWith(shard, rid, outcome);
        handler.checkPendingActions(shard);
        settleTest(shard);
    }
    // One entry per executor: a retry starts the same one again.
    var pos: usize = 0;
    var last: []const u8 = "";
    for (handler.inspect(key).?.history.items) |evt| {
        if (!std.mem.eql(u8, evt.event_type_owned, "plan_executor_start")) continue;
        if (std.mem.eql(u8, evt.detail_owned, last)) continue;
        last = evt.detail_owned;
        @memcpy(buf[pos..][0..evt.detail_owned.len], evt.detail_owned);
        pos += evt.detail_owned.len;
    }
    return buf[0..pos];
}

const SelectionFixture = struct {
    handler: WorkflowHandler,
    actions: ActionsHandler,
    shard: Shard,

    fn init(self: *SelectionFixture, selection: []const u8, executors: usize, opts: SelectionOpts) !void {
        self.handler = WorkflowHandler.init(testing.allocator);
        self.actions = ActionsHandler.init(testing.allocator);
        self.shard = try createTestShard(&self.actions);
        self.handler.store = &self.shard.defaultPartition().store;
        self.handler.history = self.shard.stream_handler;
        self.shard.workflow_handler = &self.handler;
        var nb: [8]u8 = undefined;
        for (0..executors) |i| registerTestAction(&self.shard, std.fmt.bufPrint(&nb, "e{d}", .{i}) catch unreachable);
        var jb: [2048]u8 = undefined;
        createTestDef(&self.handler, testKey(.default, "sel-wf"), "sel-wf", selectionWorkflowJson(&jb, selection, executors, opts));
    }

    /// e`i`'s health record, if a logged step made one.
    fn health(self: *SelectionFixture, i: usize) ?*const plan_types.ExecutorHealth {
        var nb: [8]u8 = undefined;
        return self.handler.healthOf(.default, "sel-wf", "p", std.fmt.bufPrint(&nb, "e{d}", .{i}) catch unreachable);
    }

    fn deinit(self: *SelectionFixture) void {
        destroyTestShard(&self.shard);
        self.actions.deinit();
        self.handler.deinit();
    }
};

test "plan selection: round-robin starts one executor further along each pass, and again at the first in a new term" {
    var f: SelectionFixture = undefined;
    try f.init("round-robin", 3, .{ .threshold = 100 });
    defer f.deinit();
    var buf: [64]u8 = undefined;
    var nb: [8]u8 = undefined;
    // Every executor fails: each pass's whole order shows.
    for ([_][]const u8{ "e0e1e2", "e1e2e0", "e2e0e1", "e0e1e2" }, 0..) |want, i|
        try testing.expectEqualStrings(want, runSelectionPass(&f.handler, &f.shard, std.fmt.bufPrint(&nb, "rr{d}", .{i}) catch unreachable, "failure", &buf));
    // A new term's leader starts its count at 0.
    f.shard.raft_node.current_term += 1;
    try testing.expectEqualStrings("e0e1e2", runSelectionPass(&f.handler, &f.shard, "rr-term", "failure", &buf));
}

test "plan selection: a pass resumed by a new leader goes on in its logged order; the next starts at the first" {
    var f: SelectionFixture = undefined;
    try f.init("round-robin", 3, .{ .threshold = 100 });
    defer f.deinit();
    var buf: [64]u8 = undefined;
    _ = runSelectionPass(&f.handler, &f.shard, "first", "success", &buf);
    // The second pass starts at e1; its first call fails.
    var kb: [KEY_PREFIX + 32]u8 = undefined;
    const key = writeKey(&kb, .default, "mid");
    createTestRun(&f.handler, key, "mid", "sel-wf");
    f.handler.advanceWorkflow(&f.shard, key);
    settleTest(&f.shard);
    completeTestActionWith(&f.shard, f.handler.inspect(key).?.pending_action_run_id_owned.?, "failure");
    f.handler.checkPendingActions(&f.shard);
    settleTest(&f.shard);
    // A new leader: the pass goes on with e2, then e0, as logged.
    f.shard.raft_node.current_term += 1;
    for (0..4) |_| {
        const run = f.handler.inspect(key).?;
        if (run.status.isTerminal()) break;
        completeTestActionWith(&f.shard, run.pending_action_run_id_owned.?, "failure");
        f.handler.checkPendingActions(&f.shard);
        settleTest(&f.shard);
    }
    var pos: usize = 0;
    var last: []const u8 = "";
    for (f.handler.inspect(key).?.history.items) |evt| {
        if (!std.mem.eql(u8, evt.event_type_owned, "plan_executor_start") or std.mem.eql(u8, evt.detail_owned, last)) continue;
        last = evt.detail_owned;
        @memcpy(buf[pos..][0..evt.detail_owned.len], evt.detail_owned);
        pos += evt.detail_owned.len;
    }
    try testing.expectEqualStrings("e1e2e0", buf[0..pos]);
    try testing.expectEqualStrings("e0e1e2", runSelectionPass(&f.handler, &f.shard, "next", "failure", &buf));
}

test "plan selection: a pass not logged doesn't move round-robin's start on" {
    var f: SelectionFixture = undefined;
    try f.init("round-robin", 3, .{ .threshold = 100 });
    defer f.deinit();
    var kb: [KEY_PREFIX + 32]u8 = undefined;
    const key = writeKey(&kb, .default, "held");
    createTestRun(&f.handler, key, "held", "sel-wf");
    f.shard.raft_node.writes_stopped = true;
    const before = f.shard.raft_node.log.lastIndex();
    for (0..2) |_| f.handler.advanceWorkflow(&f.shard, key);
    try testing.expectEqual(before, f.shard.raft_node.log.lastIndex());
    f.shard.raft_node.writes_stopped = false;
    f.handler.advanceWorkflow(&f.shard, key);
    settleTest(&f.shard);
    // The logged pass started at e0, and the next at e1.
    const items = f.handler.inspect(key).?.history.items;
    try testing.expectEqualStrings("e0", items[items.len - 1].detail_owned);
    var buf: [64]u8 = undefined;
    try testing.expectEqualStrings("e1e2e0", runSelectionPass(&f.handler, &f.shard, "after", "failure", &buf));
}

test "plan selection: random tries every executor once a pass, shuffled, the same way for the same shard and term" {
    var orders: [2][8][4]u8 = undefined;
    for (&orders) |*run_set| {
        var f: SelectionFixture = undefined;
        try f.init("random", 4, .{ .threshold = 100 });
        defer f.deinit();
        var buf: [64]u8 = undefined;
        var nb: [8]u8 = undefined;
        for (run_set, 0..) |*o, i| {
            // Every executor fails: the whole order shows.
            const got = runSelectionPass(&f.handler, &f.shard, std.fmt.bufPrint(&nb, "rn{d}", .{i}) catch unreachable, "failure", &buf);
            try testing.expectEqual(@as(usize, 8), got.len);
            for (o, 0..) |*c, k| c.* = got[2 * k + 1];
            // A permutation: each once.
            var sorted = o.*;
            std.mem.sort(u8, &sorted, {}, std.sort.asc(u8));
            try testing.expectEqualStrings("0123", &sorted);
        }
    }
    // Replayed for the same shard and term: the same orders.
    try testing.expectEqualDeep(orders[0], orders[1]);
    // And not all one order.
    var differs = false;
    for (orders[0][1..]) |o| if (!std.mem.eql(u8, &o, &orders[0][0])) {
        differs = true;
    };
    try testing.expect(differs);
}

test "plan selection: under every strategy an executor whose breaker opened is skipped, and never chosen while it's open" {
    for ([_][]const u8{ "static-order", "round-robin", "random", "health-weighted" }) |selection| {
        var f: SelectionFixture = undefined;
        try f.init(selection, 3, .{});
        defer f.deinit();
        var buf: [64]u8 = undefined;
        var nb: [16]u8 = undefined;
        // Fail every executor once: e0's breaker opens.
        _ = runSelectionPass(&f.handler, &f.shard, "open", "failure", &buf);
        var skips: usize = 0;
        for (0..6) |i| {
            const name = std.fmt.bufPrint(&nb, "after{d}", .{i}) catch unreachable;
            const got = runSelectionPass(&f.handler, &f.shard, name, "success", &buf);
            // Never started while its breaker is open.
            try testing.expect(std.mem.indexOf(u8, got, "e0") == null);
            var kb: [KEY_PREFIX + 32]u8 = undefined;
            for (f.handler.inspect(writeKey(&kb, .default, name)).?.history.items) |evt| {
                if (std.mem.eql(u8, evt.event_type_owned, "plan_breaker_skip") and std.mem.eql(u8, evt.detail_owned, "e0")) skips += 1;
            }
        }
        // Where its place came first, it was skipped by its breaker, not
        // left untried: every pass in definition order, some in the others.
        if (std.mem.eql(u8, selection, "static-order")) try testing.expectEqual(@as(usize, 6), skips);
        if (std.mem.eql(u8, selection, "round-robin")) try testing.expect(skips > 0);
    }
}

test "plan selection: a result is counted once, by the step that logs it, however often it is decided first" {
    var f: SelectionFixture = undefined;
    try f.init("static-order", 2, .{ .threshold = 3 });
    defer f.deinit();
    var kb: [KEY_PREFIX + 32]u8 = undefined;
    const key = writeKey(&kb, .default, "once");
    createTestRun(&f.handler, key, "once", "sel-wf");
    f.handler.advanceWorkflow(&f.shard, key);
    settleTest(&f.shard);
    completeTestActionWith(&f.shard, f.handler.inspect(key).?.pending_action_run_id_owned.?, "failure");
    // Its step decided, and not logged, a few times: nothing counted.
    f.shard.raft_node.writes_stopped = true;
    for (0..4) |_| f.handler.checkPendingActions(&f.shard);
    try testing.expect(f.health(0) == null);
    f.shard.raft_node.writes_stopped = false;
    f.handler.checkPendingActions(&f.shard);
    settleTest(&f.shard);
    try testing.expectEqual(@as(i64, 1), f.health(0).?.api_failures);
    try testing.expectEqual(plan_types.CircuitBreakerState.closed, f.health(0).?.breaker_state);
}

test "plan selection: a synchronous failure counts on its executor's breaker under any selection" {
    var f: SelectionFixture = undefined;
    try f.init("static-order", 2, .{ .doubled_input = true });
    defer f.deinit();
    // A step input no call may carry fails each executor without a call.
    const big = try testing.allocator.alloc(u8, ae.MAX_INPUT / 2 + 16);
    defer testing.allocator.free(big);
    @memset(big, 'x');
    @memcpy(big[0..6], "{\"s\":\"");
    @memcpy(big[big.len - 2 ..], "\"}");
    var kb: [KEY_PREFIX + 32]u8 = undefined;
    const key = writeKey(&kb, .default, "big");
    createTestRunWithInput(&f.handler, key, "big", "sel-wf", big);
    f.handler.advanceWorkflow(&f.shard, key);
    settleTest(&f.shard);
    try testing.expectEqual(WorkflowHandler.RunStatus.failed, f.handler.inspect(key).?.status);
    try testing.expectEqual(plan_types.CircuitBreakerState.open, f.health(0).?.breaker_state);
    var buf: [64]u8 = undefined;
    try testing.expectEqualStrings("e1", runSelectionPass(&f.handler, &f.shard, "next", "success", &buf));
}

test "plan selection: with every breaker open the step fails once, each skipped" {
    var f: SelectionFixture = undefined;
    try f.init("round-robin", 3, .{ .breakers = 3 });
    defer f.deinit();
    const now = @as(i64, @intCast(@import("stdx").time.monotonicMs()));
    for ([_][]const u8{ "e0", "e1", "e2" }) |e| {
        const h = testHealth(&f.handler, &f.shard, "sel-wf", "p", e);
        h.breaker_state = .open;
        h.breaker_opened_at_ms = now;
    }
    var kb: [KEY_PREFIX + 32]u8 = undefined;
    const key = writeKey(&kb, .default, "shut");
    createTestRun(&f.handler, key, "shut", "sel-wf");
    f.handler.advanceWorkflow(&f.shard, key);
    settleTest(&f.shard);
    const run = f.handler.inspect(key).?;
    try testing.expectEqual(WorkflowHandler.RunStatus.failed, run.status);
    var skips: usize = 0;
    for (run.history.items) |evt| {
        if (std.mem.eql(u8, evt.event_type_owned, "plan_breaker_skip")) skips += 1;
        try testing.expect(!std.mem.eql(u8, evt.event_type_owned, "plan_executor_start"));
    }
    try testing.expectEqual(@as(usize, 3), skips);
}

test "plan selection: half-open lets one probe through; the others skip it until its result" {
    var f: SelectionFixture = undefined;
    try f.init("static-order", 2, .{});
    defer f.deinit();
    const h = testHealth(&f.handler, &f.shard, "sel-wf", "p", "e0");
    h.breaker_state = .open;
    h.breaker_opened_at_ms = @as(i64, @intCast(@import("stdx").time.monotonicMs())) - 3_600_001;
    var keys: [3][KEY_PREFIX + 8]u8 = undefined;
    var nb: [8]u8 = undefined;
    var started: [3][]const u8 = undefined;
    for (&keys, 0..) |*kb, i| {
        const key = writeKey(kb, .default, std.fmt.bufPrint(&nb, "h{d}", .{i}) catch unreachable);
        createTestRun(&f.handler, key, "", "sel-wf");
        f.handler.advanceWorkflow(&f.shard, key);
        settleTest(&f.shard);
        const items = f.handler.inspect(key).?.history.items;
        started[i] = items[items.len - 1].detail_owned;
    }
    // The first is the probe; the rest go to e1.
    try testing.expectEqualStrings("e0", started[0]);
    try testing.expectEqualStrings("e1", started[1]);
    try testing.expectEqualStrings("e1", started[2]);
    // The probe succeeds: the breaker closes, and e0 is tried again.
    const probe = writeKey(&keys[0], .default, "h0");
    completeTestActionWith(&f.shard, f.handler.inspect(probe).?.pending_action_run_id_owned.?, "success");
    f.handler.checkPendingActions(&f.shard);
    settleTest(&f.shard);
    try testing.expectEqual(plan_types.CircuitBreakerState.closed, f.health(0).?.breaker_state);
    var buf: [64]u8 = undefined;
    try testing.expectEqualStrings("e0", runSelectionPass(&f.handler, &f.shard, "closed", "success", &buf));
}

test "plan selection: a probe held for room is no probe: the breaker stays open until a call goes out" {
    var f: SelectionFixture = undefined;
    try f.init("static-order", 2, .{});
    defer f.deinit();
    // A call left in the outbox, before e0's breaker opens.
    var fb: [KEY_PREFIX + 8]u8 = undefined;
    const fill = writeKey(&fb, .default, "fill");
    createTestRun(&f.handler, fill, "fill", "sel-wf");
    f.handler.advanceWorkflow(&f.shard, fill);
    settleTest(&f.shard);
    try testing.expect(f.handler.inspect(fill).?.pending_action_run_id_owned != null);
    const h = testHealth(&f.handler, &f.shard, "sel-wf", "p", "e0");
    h.breaker_state = .open;
    h.breaker_opened_at_ms = @as(i64, @intCast(@import("stdx").time.monotonicMs())) - 3_600_001;
    // e0's turn to probe, and no room: the step waits, and e0 is not marked.
    f.shard.outbox_caps = .{ .other = .{ .shard = 1 << 30, .channel = 1 } };
    var kb: [KEY_PREFIX + 8]u8 = undefined;
    const key = writeKey(&kb, .default, "held");
    createTestRun(&f.handler, key, "held", "sel-wf");
    f.handler.advanceWorkflow(&f.shard, key);
    settleTest(&f.shard);
    try testing.expect(f.handler.inspect(key).?.waiting_for_room);
    try testing.expectEqual(plan_types.CircuitBreakerState.open, f.health(0).?.breaker_state);
    // Room again: its next try is the probe.
    f.shard.outbox_caps = .{};
    f.handler.advanceWorkflow(&f.shard, key);
    settleTest(&f.shard);
    const run = f.handler.inspect(key).?;
    try testing.expect(run.pending_action_run_id_owned != null);
    try testing.expectEqualStrings("e0", run.history.items[run.history.items.len - 1].detail_owned);
    try testing.expectEqual(plan_types.CircuitBreakerState.half_open, f.health(0).?.breaker_state);
}

test "plan selection: a retry isn't made past the breaker its own failure opened" {
    var f: SelectionFixture = undefined;
    try f.init("static-order", 2, .{});
    defer f.deinit();
    var buf: [64]u8 = undefined;
    _ = runSelectionPass(&f.handler, &f.shard, "r", "failure", &buf);
    var starts: usize = 0;
    var skips: usize = 0;
    for (f.handler.inspect(testKey(.default, "r")).?.history.items) |evt| {
        if (!std.mem.eql(u8, evt.detail_owned, "e0")) continue;
        if (std.mem.eql(u8, evt.event_type_owned, "plan_executor_start")) starts += 1;
        if (std.mem.eql(u8, evt.event_type_owned, "plan_breaker_skip")) skips += 1;
    }
    // e0 has one retry, but its first failure opened its breaker.
    try testing.expectEqual(@as(usize, 1), starts);
    try testing.expectEqual(@as(usize, 1), skips);
}

test "plan selection: random's shuffle is the plan's own: two plans at the same pass don't share it" {
    var f: SelectionFixture = undefined;
    try f.init("random", 2, .{});
    defer f.deinit();
    var execs: [8]definition.ExecutorConfig = undefined;
    for (&execs) |*e| e.* = .{ .name = "x", .action_name = "@actions/x", .retry = null, .breaker = null };
    var orders: [2][8]u8 = undefined;
    for ([_][]const u8{ "p", "q" }, &orders) |name, *order| {
        var run: WorkflowHandler.RunRecord = undefined;
        run.workflow_name_owned = "sel-wf";
        run.plan_effects = .empty;
        defer {
            for (run.plan_effects.items) |e| testing.allocator.free(e.key);
            run.plan_effects.deinit(testing.allocator);
        }
        f.handler.orderPass(&f.shard, &run, .{ .name = name, .selection = .random, .executors = &execs }, .default, order);
    }
    try testing.expect(!std.mem.eql(u8, &orders[0], &orders[1]));
}

test "plan selection: a redefinition and a new term forget the leader's plan memory" {
    var f: SelectionFixture = undefined;
    try f.init("round-robin", 3, .{});
    defer f.deinit();
    f.handler.syncProducers(testKey(.default, "sel-wf"));
    var buf: [64]u8 = undefined;
    _ = runSelectionPass(&f.handler, &f.shard, "a", "failure", &buf);
    try testing.expect(f.handler.plan_health.count() > 0);
    try testing.expect(f.handler.plan_cursors.count() > 0);
    // Another workflow's memory stays when this one is redefined.
    f.handler.forgetPlans(.{ .ns = .default, .workflow = "other-wf" });
    try testing.expect(f.handler.plan_health.count() > 0);
    var jb: [2048]u8 = undefined;
    createTestDef(&f.handler, testKey(.default, "sel-wf"), "sel-wf", selectionWorkflowJson(&jb, "round-robin", 2, .{}));
    f.handler.syncProducers(testKey(.default, "sel-wf"));
    try testing.expectEqual(@as(u32, 0), f.handler.plan_health.count());
    try testing.expectEqual(@as(u32, 0), f.handler.plan_cursors.count());
    // e0's breaker opens again; a new term starts without it.
    _ = runSelectionPass(&f.handler, &f.shard, "b", "failure", &buf);
    try testing.expectEqual(plan_types.CircuitBreakerState.open, f.health(0).?.breaker_state);
    f.shard.raft_node.current_term += 1;
    try testing.expectEqualStrings("e0", runSelectionPass(&f.handler, &f.shard, "c", "success", &buf));
}

test "step executor: an action run that timed out takes the step's failure transition" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();

    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    registerTestAction(&shard, "flaky");

    createTestDef(&handler, testKey(.default, "retry-wf"), "retry-wf", test_retry_workflow_json);
    createTestRun(&handler, testKey(.default, "run-to"), "run-to", "retry-wf");
    handler.advanceWorkflow(&shard, testKey(.default, "run-to"));
    settleTest(&shard);

    // Each attempt's action run times out; the step's retries then fail it.
    var attempts: u32 = 0;
    while (attempts < 6) : (attempts += 1) {
        const run = handler.inspect(testKey(.default, "run-to")).?;
        if (run.status.isTerminal()) break;
        const rid = run.pending_action_run_id_owned orelse break;
        timeOutTestAction(&shard, rid);
        handler.checkPendingActions(&shard);
        settleTest(&shard);
    }
    try testing.expectEqual(WorkflowHandler.RunStatus.failed, handler.inspect(testKey(.default, "run-to")).?.*.status);
}

// An action that returns the `pending` business outcome on a `poll:` step must
// re-arm a backoff poll (not fail with "no transition"), and after max_attempts
// is exceeded must follow the `timeout` transition. Driven at the handler layer
// because the worker CLI cannot emit a `pending` outcome.
test "step executor: poll re-arms on pending and times out after max_attempts" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();

    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    registerTestAction(&shard, "poller");

    createTestDef(&handler, testKey(.default, "poll-wf"), "poll-wf", test_poll_workflow_json);
    createTestRun(&handler, testKey(.default, "run-poll"), "run-poll", "poll-wf");

    const key = testKey(.default, "run-poll");
    // The test's clock, stepped by hand: polls come due only when it passes them.
    const t0 = @import("stdx").time.milliTimestamp() + 1_000_000;

    // The first invocation, parked for its completion.
    handler.advanceWorkflow(&shard, key);
    settleTest(&shard);
    var invocations: u32 = 1;

    // `pending` arms the first poll, with no delay (initial_delay_ms 0):
    // at once it re-invokes.
    completeTestActionWith(&shard, handler.inspect(key).?.pending_action_run_id_owned.?, "pending");
    handler.checkPendingActionsAt(&shard, t0);
    settleTest(&shard);
    try testing.expectEqual(WorkflowHandler.RunStatus.waiting, handler.inspect(key).?.status);
    try testing.expectEqual(@as(u32, 1), handler.inspect(key).?.poll_attempt);
    handler.checkPendingActionsAt(&shard, t0);
    settleTest(&shard);
    try testing.expect(handler.inspect(key).?.pending_action_run_id_owned != null);
    invocations += 1;

    // The second `pending` arms a poll 10 ms (base_delay_ms) out: not due
    // at 9 ms, due at 10.
    const t1 = t0 + 100;
    completeTestActionWith(&shard, handler.inspect(key).?.pending_action_run_id_owned.?, "pending");
    handler.checkPendingActionsAt(&shard, t1);
    settleTest(&shard);
    try testing.expectEqual(@as(u32, 2), handler.inspect(key).?.poll_attempt);
    handler.checkPendingActionsAt(&shard, t1 + 9);
    settleTest(&shard);
    try testing.expect(handler.inspect(key).?.pending_action_run_id_owned == null);
    handler.checkPendingActionsAt(&shard, t1 + 10);
    settleTest(&shard);
    try testing.expect(handler.inspect(key).?.pending_action_run_id_owned != null);
    invocations += 1;

    // Two polls spent (max_attempts 2): the third `pending` follows `timeout`.
    completeTestActionWith(&shard, handler.inspect(key).?.pending_action_run_id_owned.?, "pending");
    handler.checkPendingActionsAt(&shard, t1 + 200);
    settleTest(&shard);
    const run = handler.inspect(key).?.*;
    try testing.expectEqual(WorkflowHandler.RunStatus.timed_out, run.status);
    try testing.expectEqual(@as(u32, 3), invocations);

    var polls: u32 = 0;
    var exhausted: u32 = 0;
    for (run.history.items) |evt| {
        if (std.mem.eql(u8, evt.event_type_owned, "poll_scheduled")) polls += 1;
        if (std.mem.eql(u8, evt.event_type_owned, "poll_exhausted")) exhausted += 1;
    }
    try testing.expectEqual(@as(u32, 2), polls);
    try testing.expectEqual(@as(u32, 1), exhausted);
}

test "step executor: checkPendingActions handles completed async action" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();

    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;

    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);

    // A run parked on its first step's action, whose run then completes.
    registerTestAction(&shard, "step-a");
    registerTestAction(&shard, "step-b");
    createTestRun(&handler, testKey(.default, "run-8"), "run-8", "test-wf");
    handler.advanceWorkflow(&shard, testKey(.default, "run-8"));
    settleTest(&shard);
    completeTestAction(&shard, handler.inspect(testKey(.default, "run-8")).?.pending_action_run_id_owned.?);

    // checkPendingActions should detect the completed action and resume step-a
    handler.checkPendingActions(&shard);
    settleTest(&shard);

    // After step-a resumes, workflow advances to step_b (async) — parks again
    {
        const run = handler.inspect(testKey(.default, "run-8")).?;
        try testing.expectEqual(WorkflowHandler.RunStatus.waiting, run.status);
        // Complete step-b so the workflow can finish
        completeTestAction(&shard, run.pending_action_run_id_owned.?);
    }

    // Second checkPendingActions: step-b done → flo.Completed
    handler.checkPendingActions(&shard);
    settleTest(&shard);

    const run = handler.inspect(testKey(.default, "run-8")).?.*;
    // After resuming start → step_b (success) → flo.Completed
    try testing.expectEqual(WorkflowHandler.RunStatus.completed, run.status);
}

test "list-runs query: every truncation of a valid value is refused, not read past" {
    const valid = [_]u8{ 7, 0, 0, 0, 7, 0 } ++ "running".* ++ [_]u8{ 2, 0 } ++ "c1".* ++ [_]u8{ 3, 0 } ++ "abc".*;
    for (0..valid.len) |n| {
        try testing.expect(WorkflowHandler.parseListRunsQuery(valid[0..n]) == null);
    }
    const q = WorkflowHandler.parseListRunsQuery(&valid).?;
    try testing.expectEqual(@as(u32, 7), q.limit);
    try testing.expectEqualStrings("running", q.status.?);
    try testing.expectEqualStrings("c1", q.cursor.?);
    try testing.expectEqualStrings("abc", q.search.?);

    const empty = [_]u8{ 1, 0, 0, 0, 0, 0, 0, 0, 0, 0 };
    const e = WorkflowHandler.parseListRunsQuery(&empty).?;
    try testing.expect(e.status == null and e.cursor == null and e.search == null);
}

test "list-runs query: a length that overruns the value is refused" {
    // Each value's last length prefix, or the bytes it claims, runs past the end.
    try testing.expect(WorkflowHandler.parseListRunsQuery(&[_]u8{ 0, 0, 0, 0, 1, 0, 'x', 0, 0, 0 }) == null);
    try testing.expect(WorkflowHandler.parseListRunsQuery(&[_]u8{ 0, 0, 0, 0, 0xff, 0xff, 0, 0, 0, 0 }) == null);
    try testing.expect(WorkflowHandler.parseListRunsQuery(&[_]u8{ 0, 0, 0, 0, 0, 0, 0, 0, 5, 0, 'a', 'b' }) == null);
}

test "workflow replay: a start that runs out of memory fails and creates nothing, and one that applies keeps its idempotency key" {
    // [wf_len][wf][ver_len][ver][status][evt_len][idem_len][idem][no trigger][no rate][no reason]
    const start = [_]u8{ 2, 0, 'w', 'f', 1, 0, '1', 1, 0, 0, 3, 0, 'k', 'e', 'y', 0, 0, 0, 0 };
    var fail_at: usize = 0;
    while (true) : (fail_at += 1) {
        var fa = std.testing.FailingAllocator.init(testing.allocator, .{});
        var handler = WorkflowHandler.init(fa.allocator());
        defer handler.deinit();
        fa.fail_index = fa.alloc_index + fail_at;
        var out: Result = .{};
        handler.replayStart(testKey(.default, "r1"), &start, 1, &out) catch {
            try testing.expect(fa.has_induced_failure);
            try testing.expectEqual(@as(usize, 0), handler.runCount());
            continue;
        };
        const run = handler.appliedRun(testKey(.default, "r1")) orelse return error.RunMissing;
        try testing.expectEqualStrings("key", run.idempotency_key);
        if (!fa.has_induced_failure) break;
    }
}

/// A completion's incarnation, last in its value: a start at `ms`.
/// A completion's end pace, none: paced_ms u32, unpaced_ms u16, in_stretch,
/// tokens_milli u32.
const NO_END_PACE: [11]u8 = @splat(0);

fn incarnationAt(comptime ms: u64) [8]u8 {
    var b: [8]u8 = undefined;
    std.mem.writeInt(u64, &b, ms * std.time.ns_per_ms, .little);
    return b;
}

test "workflow replay: a start answers with its run id whole, at the longest a run may have; a longer one is refused" {
    var handler = WorkflowHandler.init(testing.allocator);
    defer handler.deinit();
    const start = [_]u8{ 2, 0, 'w', 'f', 1, 0, '1', 1 } ++ [_]u8{ 0, 0, 0, 0, 0, 0, 0, 0 };
    var long: [persistence_mod.MAX_ENTRY_KEY]u8 = undefined;
    _ = writeKey(&long, .default, &@as([long.len - KEY_PREFIX]u8, @splat('l')));
    var refused: Result = .{};
    try handler.replayStart(&long, &start, 1, &refused);
    try testing.expectEqualStrings(runs_machine.RUN_ID_TOO_LONG, refused.refused().?.refusal.message);
    var key: [KEY_PREFIX + runs_machine.MAX_RUN_ID]u8 = undefined;
    _ = writeKey(&key, .default, &@as([key.len - KEY_PREFIX]u8, @splat('r')));
    var out: Result = .{};
    try handler.replayStart(&key, &start, 1, &out);
    try testing.expect(!out.overflowed);
    var r = out.reader();
    try testing.expectEqual(@as(?u8, 1), r.int(u8));
    try testing.expectEqualSlices(u8, keyName(&key), r.slice().?);
}

test "workflow replay: an unknown status, or a complete entry without its output flag, halts and changes nothing" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();

    // [wf_len][wf][ver_len][ver][status][evt_len][idem_len]
    const start = [_]u8{ 2, 0, 'w', 'f', 1, 0, '1', 1 } ++ [_]u8{ 0, 0, 0, 0, 0, 0, 0, 0 };
    var bad_status = start;
    bad_status[7] = 0xee;
    var out: Result = .{};
    try testing.expectError(error.Halt, handler.replayStart(testKey(.default, "r0"), &bad_status, 1, &out));
    try testing.expectEqual(@as(usize, 0), handler.runCount());

    try handler.replayStart(testKey(.default, "r1"), &start, 1, &out);
    try testing.expectEqual(@as(usize, 1), handler.runCount());

    // Missing has_output byte; then an unknown status. Neither may change the run.
    try testing.expectError(error.Halt, handler.replayComplete(testKey(.default, "r1"), &[_]u8{3}, 2, &replay_out_for_tests));
    try testing.expectError(error.Halt, handler.replayComplete(testKey(.default, "r1"), &[_]u8{ 0xee, 0 }, 2, &replay_out_for_tests));
    try testing.expectEqual(WorkflowHandler.RunStatus.running, shownOf(&handler, testKey(.default, "r1")).?.status);
}

test "workflow replay: a redefinition that won't parse halts and keeps the definition it would replace" {
    var handler = WorkflowHandler.init(testing.allocator);
    defer handler.deinit();
    const yaml =
        \\kind: Workflow
        \\name: wf
        \\version: "1"
        \\
        \\start:
        \\  run: "@actions/a"
        \\  transitions:
        \\    success: flo.Completed
        \\    failure: flo.Failed
    ;
    var out: Result = .{};
    try handler.replayCreate(testKey(.default, "wf"), yaml, 1, 0, &out);
    try testing.expectError(error.Halt, handler.replayCreate(testKey(.default, "wf"), "kind: [", 2, 0, &out));
    const def = handler.defOf(testKey(.default, "wf")) orelse return error.DefinitionDropped;
    try testing.expectEqualStrings("1", def.version);
    try testing.expectEqual(@as(usize, 1), handler.definitionCount());
}

test "workflow replay: a run starts and completes at its entries' stamps, not the host's clock" {
    const host_ms = @import("stdx").time.milliTimestamp();
    // One stamp far behind the host's clock and one a day ahead: an applier
    // reading the clock misses one or the other.
    for ([_]i64{ 1_000, host_ms + std.time.ms_per_day }) |stamp_ms| {
        var handler = WorkflowHandler.init(testing.allocator);
        defer handler.deinit();
        const start = [_]u8{ 2, 0, 'w', 'f', 1, 0, '1', 1 } ++ [_]u8{ 0, 0, 0, 0, 0, 0, 0, 0 };
        const stamp_ns: u64 = @as(u64, @intCast(stamp_ms)) * std.time.ns_per_ms;
        var pbuf: [128]u8 = undefined;
        // Through `replayEntry`, as the log applies them.
        var out: Result = .{};
        try handler.replayEntry(&entry_mod.buildCommandEntry(.workflow_start, 0, 1, 1, stamp_ns, .default, testKey(.default, "r1"), &start, &pbuf).?, &out);
        try testing.expectEqual(stamp_ms, shownOf(&handler, testKey(.default, "r1")).?.created_at_ms);
        // completed, no output, no event, workflow "wf"
        // Its incarnation, the start's stamp, then its end pace (none).
        var complete = [_]u8{ 3, 0, 0, 0, 0, 0, 2, 0, 'w', 'f' } ++ @as([8]u8, @splat(0)) ++ NO_END_PACE;
        std.mem.writeInt(u64, complete[10..18], stamp_ns, .little);
        try handler.replayEntry(&entry_mod.buildCommandEntry(.workflow_complete, 0, 1, 2, stamp_ns + 9 * std.time.ns_per_ms, .default, testKey(.default, "r1"), &complete, &pbuf).?, &out);
        const run = shownOf(&handler, testKey(.default, "r1")).?;
        try testing.expectEqual(WorkflowHandler.RunStatus.completed, run.status);
        try testing.expectEqual(@as(?i64, stamp_ms + 9), run.completed_at_ms);
    }
}

test "workflow replay: a complete entry cut short leaves the run as it was, and a whole one ends it" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();

    // Its start records one event.
    const start = [_]u8{ 2, 0, 'w', 'f', 1, 0, '1', 1 } ++ [_]u8{ 7, 0, 's', 't', 'a', 'r', 't', 'e', 'd', 0, 0, 0, 0, 0, 0 };
    var start_out: Result = .{};
    try handler.replayStart(testKey(.default, "r1"), &start, 1, &start_out);

    // completed, output "ok", last event "e"/"d", workflow "wf"
    // Its incarnation last: the start's stamp, 1 ms.
    const whole = [_]u8{3} ++ [_]u8{ 1, 2, 0, 0, 0, 'o', 'k' } ++ [_]u8{ 1, 0, 'e', 1, 0, 'd' } ++ [_]u8{ 2, 0, 'w', 'f' } ++ incarnationAt(1) ++ NO_END_PACE;

    var events: std.ArrayListUnmanaged(WorkflowHandler.HistoryEvent) = .empty;
    defer events.deinit(allocator);
    try appliedHistoryForTest(&handler, testKey(.default, "r1"), &events);
    try testing.expectEqual(@as(usize, 1), events.items.len);
    // Every cut is skipped whole.
    for (1..whole.len) |n| {
        try testing.expectError(error.Halt, handler.replayComplete(testKey(.default, "r1"), whole[0..n], 2, &replay_out_for_tests));
        const run = shownOf(&handler, testKey(.default, "r1")).?;
        try testing.expectEqual(WorkflowHandler.RunStatus.running, run.status);
        try testing.expect(run.output_owned == null);
        events.clearRetainingCapacity();
        try appliedHistoryForTest(&handler, testKey(.default, "r1"), &events);
        try testing.expectEqualStrings("started", events.items[0].event_type_owned);
    }

    try handler.replayComplete(testKey(.default, "r1"), &whole, 2, &replay_out_for_tests);
    const run = shownOf(&handler, testKey(.default, "r1")).?;
    try testing.expectEqual(WorkflowHandler.RunStatus.completed, run.status);
    try testing.expectEqualStrings("ok", run.output_owned.?);
    // An ended run keeps no search tags: a search covers live runs.
    try testing.expect(run.search_tags_owned == null);
    // Its last event follows the history it had.
    events.clearRetainingCapacity();
    try appliedHistoryForTest(&handler, testKey(.default, "r1"), &events);
    try testing.expectEqual(@as(usize, 2), events.items.len);
    try testing.expectEqualStrings("e", events.items[1].event_type_owned);
}

test "workflow replay: a cancel logged after a completion is refused and changes nothing, on every replica; a second cancel after a cancel succeeds" {
    // A completion a deposed leader logged commits ahead of a cancel the
    // next leader took while that completion hadn't applied there.
    const start = [_]u8{ 2, 0, 'w', 'f', 1, 0, '1', 1 } ++ [_]u8{ 0, 0, 0, 0, 0, 0, 0, 0 };
    const wf = [_]u8{ 2, 0, 'w', 'f' };
    const completed = [_]u8{3} ++ [_]u8{ 1, 2, 0, 0, 0, 'o', 'k' } ++ [_]u8{ 0, 0 } ++ [_]u8{ 0, 0 } ++ wf ++ incarnationAt(1) ++ NO_END_PACE;
    const cancelled = [_]u8{5} ++ [_]u8{0} ++ [_]u8{ 0, 0 } ++ [_]u8{ 0, 0 } ++ wf ++ incarnationAt(1) ++ NO_END_PACE;

    // Two replicas apply the same log.
    for (0..2) |_| {
        var handler = WorkflowHandler.init(testing.allocator);
        defer handler.deinit();
        var out: Result = .{};
        try handler.replayStart(testKey(.default, "r1"), &start, 1, &out);
        out = .{};
        try handler.replayComplete(testKey(.default, "r1"), &completed, 2, &out);
        try testing.expect(out.refused() == null);
        out = .{};
        try handler.replayComplete(testKey(.default, "r1"), &cancelled, 3, &out);
        const refused = out.refused().?;
        try testing.expectEqualStrings("run already finished", refused.refusal.message);
        try testing.expectEqual(proto.Ran.no, refused.refusal.ran);
        const run = shownOf(&handler, testKey(.default, "r1")).?;
        try testing.expectEqual(WorkflowHandler.RunStatus.completed, run.status);
        try testing.expectEqualStrings("ok", run.output_owned.?);
        try testing.expectEqual(@as(?i64, 2), run.completed_at_ms);
    }

    // Two cancels: the first ends the run, the second is told it did.
    var handler = WorkflowHandler.init(testing.allocator);
    defer handler.deinit();
    var out: Result = .{};
    try handler.replayStart(testKey(.default, "r1"), &start, 1, &out);
    try handler.replayComplete(testKey(.default, "r1"), &cancelled, 2, &out);
    out = .{};
    try handler.replayComplete(testKey(.default, "r1"), &cancelled, 3, &out);
    try testing.expect(out.refused() == null);
    try testing.expectEqual(@as(?i64, 2), shownOf(&handler, testKey(.default, "r1")).?.completed_at_ms);
}

/// The answer a handler queued on `conn`.
fn queuedAnswer(conn: *Connection) !proto.Response {
    return proto.Response.parse(conn.write_buf.peek());
}

var fake_propose_refusals: u32 = 0;
fn refuseThenPropose(shard: *Shard, run_ns_key: []const u8, value: []const u8) anyerror!persistence_mod.ProposeResult {
    if (fake_propose_refusals > 0) {
        fake_propose_refusals -= 1;
        return error.Overloaded;
    }
    return WorkflowHandler.proposeCompletion(shard, run_ns_key, value);
}
fn notLeading(_: *Shard, _: []const u8, _: []const u8) anyerror!persistence_mod.ProposeResult {
    return error.NotLeader;
}

test "cancelling a run that already finished is refused and keeps its result" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    var conn = try Connection.init(allocator, -1, 0, 0);
    defer conn.deinit();
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    createTestRun(&handler, testKey(.default, "r"), "r", "test-wf");
    testEnd(&handler, &shard, testKey(.default, "r"), .completed, "flo.Completed");
    try testing.expectEqual(WorkflowHandler.RunStatus.completed, handler.inspect(testKey(.default, "r")).?.status);
    const events = handler.inspect(testKey(.default, "r")).?.history.items.len;

    try testing.expect(handler.handleCancel(&shard, &conn, makeRequest(.workflow_cancel, "r", "")) == null);
    const answer = try queuedAnswer(&conn);
    try testing.expectEqual(@backingInt(proto.StatusCode.bad_request), answer.header.status);
    try testing.expectEqualStrings("run already finished", (try answer.refused()).message);
    const run = handler.inspect(testKey(.default, "r")).?;
    try testing.expectEqual(WorkflowHandler.RunStatus.completed, run.status);
    try testing.expectEqual(events, run.history.items.len);
}

test "an engine-reached end with a detail past the cancel-reason cap is trimmed, not a crash" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    createTestRun(&handler, testKey(.default, "big"), "big", "test-wf");

    const detail = @as([2000]u8, @splat('t'));
    testEnd(&handler, &shard, testKey(.default, "big"), .cancelled, &detail);
    const run = handler.inspect(testKey(.default, "big")).?;
    try testing.expectEqual(WorkflowHandler.RunStatus.cancelled, run.status);
    const last = run.history.items[run.history.items.len - 1].detail_owned;
    try testing.expectEqualStrings(detail[0..WorkflowHandler.MAX_CANCEL_REASON], last);
}

test "a wait that times out with no target ends the run through the log, and only a leader logs it" {
    const allocator = testing.allocator;
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);

    for ([_]bool{ false, true }, [_][]const u8{ testKey(.default, "w0"), testKey(.default, "w1") }) |leading, key| {
        createTestRun(&handler, key, keyName(key), "test-wf");
        testSetWait(&handler, &shard, key, .{ .signal = "go", .due = 1 });
        if (!leading) shard.raft_node.role = .follower;
        handler.checkPendingActions(&shard);
        shard.raft_node.role = .leader;
        settleTest(&shard);
        const status = handler.inspect(key).?.status;
        if (leading) {
            try testing.expectEqual(WorkflowHandler.RunStatus.timed_out, status);
        } else {
            // Not logged, so not applied.
            try testing.expect(!status.isTerminal());
        }
    }
}

test "a client signal with a reserved type is refused and doesn't move a run parked on its call; another is taken" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    registerTestAction(&shard, "init");
    createTestDef(&handler, testKey(.default, "wait-wf"), "wait-wf", test_wait_workflow_json);
    createTestRun(&handler, testKey(.default, "r"), "r", "wait-wf");
    handler.advanceWorkflow(&shard, testKey(.default, "r"));
    settleTest(&shard);
    const run = handler.inspect(testKey(.default, "r")).?;
    try testing.expectEqual(WorkflowHandler.RunStatus.waiting, run.status);
    const callee = run.pending_action_run_id_owned.?;
    const events = run.history.items.len;

    var sig_buf: [128]u8 = undefined;
    const forged = try std.fmt.bufPrint(&sig_buf, "_action_done:{s}", .{callee});
    for ([_][]const u8{ forged, "_x" }) |sig| {
        var conn = try Connection.init(allocator, -1, 0, 0);
        defer conn.deinit();
        var value: [130]u8 = undefined;
        std.mem.writeInt(u16, value[0..2], @intCast(sig.len), .little);
        @memcpy(value[2..][0..sig.len], sig);
        try testing.expect(handler.handleSignal(&shard, &conn, makeRequest(.workflow_signal, "r", value[0 .. 2 + sig.len])) == null);
        const answer = try queuedAnswer(&conn);
        try testing.expectEqual(@backingInt(proto.StatusCode.bad_request), answer.header.status);
        try testing.expectEqualStrings("reserved signal type: a leading '_' is the system's", (try answer.refused()).message);
    }
    handler.checkPendingActions(&shard);
    settleTest(&shard);
    const after = handler.inspect(testKey(.default, "r")).?;
    try testing.expectEqual(WorkflowHandler.RunStatus.waiting, after.status);
    try testing.expectEqualStrings(callee, after.pending_action_run_id_owned.?);
    try testing.expect(!try runs_machine.hasSignal(testing.allocator, handler.defsRead(), testKey(.default, "r"), forged));
    try testing.expectEqual(events, after.history.items.len);

    var conn = try Connection.init(allocator, -1, 0, 0);
    defer conn.deinit();
    const value = [_]u8{ 8, 0 } ++ "approval".*;
    try testing.expect(handler.handleSignal(&shard, &conn, makeRequest(.workflow_signal, "r", &value)) != null);
    settleTest(&shard);
    try testing.expect(try runs_machine.hasSignal(testing.allocator, handler.defsRead(), testKey(.default, "r"), "approval"));
    // A signal to a run waiting on a call wakes nothing: it waits on its call.
    try testing.expectEqualStrings(callee, handler.inspect(testKey(.default, "r")).?.pending_action_run_id_owned.?);
}

test "a step's call at the most an entry holds is logged with it, and one a byte over fails the step, saying so" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    registerTestAction(&shard, "step-a");
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);

    // What a call takes besides its input, from a small one.
    const small = "{}";
    createTestRunWithInput(&handler, testKey(.default, "r0"), "r0", "test-wf", small);
    handler.advanceWorkflow(&shard, testKey(.default, "r0"));
    const e = shard.raft_node.log.getEntry(shard.raft_node.log.lastIndex()).?;
    var diag: wire_schema.Diagnostic = .{};
    const step = try runs_machine.Step.decodeAll(entry_mod.CommandPayload.deserialize(e.payload).?.value, &diag);
    const overhead = step.call.len - small.len;
    settleTest(&shard);

    const input = try allocator.alloc(u8, WorkflowHandler.MAX_LOGGED_CALL - overhead + 1);
    defer allocator.free(input);
    @memset(input, 'x');
    // At the bound: logged, and the run waits on its call.
    createTestRunWithInput(&handler, testKey(.default, "r1"), "r1", "test-wf", input[0 .. input.len - 1]);
    handler.advanceWorkflow(&shard, testKey(.default, "r1"));
    settleTest(&shard);
    try testing.expect(handler.inspect(testKey(.default, "r1")).?.pending_action_run_id_owned != null);
    // A byte over: the step fails as an execution failure, saying why.
    createTestRunWithInput(&handler, testKey(.default, "r2"), "r2", "test-wf", input);
    handler.advanceWorkflow(&shard, testKey(.default, "r2"));
    settleTest(&shard);
    const over = handler.inspect(testKey(.default, "r2")).?;
    try testing.expect(over.pending_action_run_id_owned == null);
    var said = false;
    for (over.history.items) |evt| {
        if (std.mem.eql(u8, evt.event_type_owned, "step_call_too_large") and std.mem.eql(u8, evt.detail_owned, "input too large to log")) said = true;
    }
    try testing.expect(said);
}

test "a step's logged counters that won't decode end the run failed, saying why, once" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    createTestRun(&handler, testKey(.default, "r"), "r", "test-wf");
    // A step whose counters are of a version this build doesn't read.
    const step: runs_machine.Step.Value = .{
        .created_ns = handler.appliedRun(testKey(.default, "r")).?.created_ns,
        .rev = 0,
        .step = "",
        .events = .{ .bytes = "", .count = 0 },
        .outputs = .{ .bytes = "", .count = 0 },
        .wait = .none,
        .wait_kind = .action,
        .wait_slot = 0,
        .wait_on = "",
        .wait_due_ms = 0,
        .wait_timeout_to = "",
        .progress = &.{ progress_mod.VERSION + 1, 0 },
        .settles = "",
        .takes = .{ .bytes = "", .count = 0 },
        .caller_slot = calls_mod.callerSlot(.default, "test-wf"),
        .workflow = "test-wf",
        .ends = 0,
        .takes_result = false,
        .output_of = .none,
        .output = "",
        .call = "",
        .end_paced_ms = 0,
        .end_unpaced_ms = 0,
        .end_in_stretch = false,
        .end_tokens_milli = 0,
    };
    var sb: [512]u8 = undefined;
    var out: Result = .{};
    try handler.applyDirect(.workflow_step, 0, testKey(.default, "r"), try runs_machine.Step.encodeInto(&sb, step), 1, &out);

    handler.advanceStartedRuns(&shard);
    settleTest(&shard);
    const run = handler.inspect(testKey(.default, "r")).?;
    try testing.expectEqual(WorkflowHandler.RunStatus.failed, run.status);
    try testing.expectEqualStrings(progress_mod.Progress.why(error.WrongVersion), run.history.items[run.history.items.len - 1].detail_owned);
    // Ended: nothing more is taken.
    const last = shard.raft_node.log.lastIndex();
    handler.advanceStartedRuns(&shard);
    try testing.expectEqual(last, shard.raft_node.log.lastIndex());
}

test "a signal that wakes a run is the log's: a leader with none of the old one's memory takes the run on" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "two-waits"), "two-waits", test_two_waits_json);
    createTestRun(&handler, testKey(.default, "r"), "r", "two-waits");
    handler.advanceWorkflow(&shard, testKey(.default, "r"));
    settleTest(&shard);
    try testing.expectEqualStrings("first", handler.inspect(testKey(.default, "r")).?.wait_signal_type_owned.?);
    try testSignal(&handler, testKey(.default, "r"), "first");

    var fresh = WorkflowHandler.init(allocator);
    defer fresh.deinit();
    fresh.store = handler.store;
    shard.workflow_handler = &fresh;
    defer shard.workflow_handler = &handler;
    // What it steps it reads from the store, as it does when it leads.
    fresh.leadCaches(shard.raft_node.current_term + 1);
    try testing.expect(fresh.caches_built);
    fresh.advanceStartedRuns(&shard);
    settleTest(&shard);
    const run = fresh.inspect(testKey(.default, "r")).?;
    try testing.expectEqualStrings("second", run.current_step_name_owned.?);
    try testing.expectEqualStrings("second", run.wait_signal_type_owned.?);
}

test "a signal that commits between a wait's decision and its step is taken: the step is refused and the run decided again" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    var conn = try Connection.init(allocator, -1, 0, 0);
    defer conn.deinit();
    createTestDef(&handler, testKey(.default, "two-waits"), "two-waits", test_two_waits_json);
    createTestRun(&handler, testKey(.default, "r"), "r", "two-waits");
    // The signal is logged first; the wait is decided before it applies.
    const value = [_]u8{ 5, 0 } ++ "first".*;
    try testing.expect(handler.handleSignal(&shard, &conn, makeRequest(.workflow_signal, "r", &value)) != null);
    handler.advanceWorkflow(&shard, testKey(.default, "r"));
    settleTest(&shard);
    try testing.expect(try runs_machine.hasSignal(testing.allocator, handler.defsRead(), testKey(.default, "r"), "first"));
    handler.advanceStartedRuns(&shard);
    settleTest(&shard);
    const run = handler.inspect(testKey(.default, "r")).?;
    try testing.expectEqualStrings("second", run.current_step_name_owned.?);
    try testing.expectEqualStrings("second", run.wait_signal_type_owned.?);
}

test "a signal sent before its wait is taken by that wait alone: a second wait of its type needs a second signal" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    const key = testKey(.default, "r");
    createTestDef(&handler, testKey(.default, "two-approvals"), "two-approvals", test_two_approvals_json);
    createTestRun(&handler, key, "r", "two-approvals");
    try testSignal(&handler, key, "approve");
    handler.advanceWorkflow(&shard, key);
    settleTest(&shard);
    // The first wait took it; the second waits.
    var run = handler.inspect(key).?;
    try testing.expectEqualStrings("again", run.current_step_name_owned.?);
    try testing.expectEqual(WorkflowHandler.RunStatus.waiting, run.status);
    try testing.expect(!try runs_machine.hasSignal(testing.allocator, handler.defsRead(), key, "approve"));
    handler.advanceStartedRuns(&shard);
    settleTest(&shard);
    try testing.expectEqual(WorkflowHandler.RunStatus.waiting, handler.inspect(key).?.status);
    // A second signal ends the second wait.
    try testSignal(&handler, key, "approve");
    handler.advanceStartedRuns(&shard);
    settleTest(&shard);
    run = handler.inspect(key).?;
    try testing.expectEqual(WorkflowHandler.RunStatus.completed, run.status);
    try testing.expectEqual(@as(u64, 0), runs_machine.runOf(handler.defsRead(), key).?.sig_held);
}

test "runs parked on actions never registered cost no step per tick, and don't hold up a run whose call settled" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    // Its clock stands still: no retry comes due however slow the machine.
    handler.test_now_ms = @import("stdx").time.milliTimestamp();
    // They wait an hour for their action to be registered.
    actions.missing_action_wait_ms = 3_600_000;
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    // More than one pass looks at, each parked on an action not registered.
    var kbs: [80][16]u8 = undefined;
    for (&kbs, 0..) |*kb, i| {
        var id_buf: [8]u8 = undefined;
        const key = writeKey(kb, .default, try std.fmt.bufPrint(&id_buf, "s{d:0>3}", .{i}));
        createTestRun(&handler, key, keyName(key), "test-wf");
        handler.advanceWorkflow(&shard, key);
        settleTest(&shard);
    }
    // Each says once that its action isn't registered.
    for (0..4) |_| {
        handler.checkPendingActions(&shard);
        settleTest(&shard);
    }
    try testing.expectEqual(@as(u32, 0), handler.call_dirty.count());

    // Then nothing: no step logged, no run taken, nothing left to look at.
    const logged = shard.raft_node.log.lastIndex();
    const taken = handler.taken;
    for (0..20) |_| handler.checkPendingActions(&shard);
    try testing.expectEqual(logged, shard.raft_node.log.lastIndex());
    try testing.expectEqual(taken, handler.taken);
    try testing.expectEqual(@as(u32, 0), handler.call_dirty.count());
    try testing.expectEqual(@as(u32, 0), handler.runs.count());

    // A run whose call settles, behind them all: it resumes.
    registerTestAction(&shard, "step-a");
    createTestRun(&handler, testKey(.default, "late"), "late", "test-wf");
    handler.advanceWorkflow(&shard, testKey(.default, "late"));
    settleTest(&shard);
    completeTestAction(&shard, handler.inspect(testKey(.default, "late")).?.pending_action_run_id_owned.?);
    // The registration has every parked run looked at again: more than one
    // pass holds them, and each pass starts where the last stopped.
    for (0..2) |_| {
        handler.checkPendingActions(&shard);
        settleTest(&shard);
    }
    try testing.expectEqualStrings("step_b", handler.inspect(testKey(.default, "late")).?.current_step_name_owned.?);
}

test "a run whose call a repair settled refused, while parked, is looked at and goes on" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    registerTestAction(&shard, "step-a");
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    createTestRun(&handler, testKey(.default, "r"), "r", "test-wf");
    handler.advanceWorkflow(&shard, testKey(.default, "r"));
    _ = shard.applyCommitted();
    // Its call starts, and the run, looked at, has nothing to do yet.
    try testing.expect(deliverToSelf(&shard));
    _ = shard.applyCommitted();
    handler.checkPendingActions(&shard);
    try testing.expectEqual(@as(u32, 0), handler.call_dirty.count());
    // The call's answer is skipped by a repair: the call settles refused.
    const part = shard.defaultPartition();
    part.store.inbound_skip = .all(77);
    try testing.expect(deliverToSelf(&shard));
    part.store.inbound_skip = null;
    settleTest(&shard);
    const rid = handler.inspect(testKey(.default, "r")).?.pending_action_run_id_owned.?;
    try testing.expectEqual(calls_mod.State.refused, calls_mod.callOf(handler.defsRead(), .default, calls_mod.callerSlot(.default, "test-wf"), rid).?.state);
    handler.checkPendingActions(&shard);
    settleTest(&shard);
    const run = handler.inspect(testKey(.default, "r")).?;
    try testing.expect(run.pending_action_run_id_owned == null);
    try testing.expect(run.status.isTerminal());
}

test "parked runs held by a step in flight don't keep one whose call settled from being looked at" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    noQuotaForTest(&shard.defaultPartition().store);
    actions.missing_action_wait_ms = 3_600_000;
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    // More than a pass visits, each parked and each with a step in flight
    // that never applies.
    var kbs: [300][16]u8 = undefined;
    handler.stepping_term = shard.raft_node.current_term;
    for (&kbs, 0..) |*kb, i| {
        var id_buf: [8]u8 = undefined;
        const key = writeKey(kb, .default, try std.fmt.bufPrint(&id_buf, "h{d:0>3}", .{i}));
        createTestRun(&handler, key, keyName(key), "test-wf");
        handler.advanceWorkflow(&shard, key);
        settleTest(&shard);
        try handler.stepping.put(allocator, try allocator.dupe(u8, key), handler.appliedRun(key).?.rev);
    }
    try testing.expectEqual(@as(u32, 300), handler.call_dirty.count());
    registerTestAction(&shard, "step-a");
    createTestRun(&handler, testKey(.default, "late"), "late", "test-wf");
    handler.advanceWorkflow(&shard, testKey(.default, "late"));
    settleTest(&shard);
    completeTestAction(&shard, handler.inspect(testKey(.default, "late")).?.pending_action_run_id_owned.?);
    for (0..2) |_| {
        handler.checkPendingActions(&shard);
        settleTest(&shard);
    }
    try testing.expectEqualStrings("step_b", handler.inspect(testKey(.default, "late")).?.current_step_name_owned.?);
}

test "a signal to a finished run is refused and leaves its history alone" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    var conn = try Connection.init(allocator, -1, 0, 0);
    defer conn.deinit();
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    createTestRun(&handler, testKey(.default, "r"), "r", "test-wf");
    testEnd(&handler, &shard, testKey(.default, "r"), .completed, "flo.Completed");
    const events = handler.inspect(testKey(.default, "r")).?.history.items.len;

    const value = [_]u8{ 2, 0 } ++ "go".*;
    try testing.expect(handler.handleSignal(&shard, &conn, makeRequest(.workflow_signal, "r", &value)) == null);
    const answer = try queuedAnswer(&conn);
    try testing.expectEqual(@backingInt(proto.StatusCode.bad_request), answer.header.status);
    try testing.expectEqualStrings("run already finished", (try answer.refused()).message);
    try testing.expectEqual(events, handler.inspect(testKey(.default, "r")).?.history.items.len);
    try testing.expect(!try runs_machine.hasSignal(testing.allocator, handler.defsRead(), testKey(.default, "r"), "go"));
}

test "workflow handler: a trigger cursor restored inside an append resumes with its next record" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    try handler.registerStreamTrigger(TEST_NS, "wf", .{ .stream = "events" });

    var partition = try Partition.init(allocator, 0, 1 << 20, 0);
    defer partition.deinit();
    partition.wireProjections();
    var streams = StreamHandler.init(allocator, &partition);
    defer streams.deinit();

    // One append of five records: [count:u32]([len:u32][payload][hdr:u16])*
    var blob: [4 + 5 * 7]u8 = undefined;
    std.mem.writeInt(u32, blob[0..4], 5, .little);
    for (0..5) |i| {
        std.mem.writeInt(u32, blob[4 + i * 7 ..][0..4], 1, .little);
        blob[4 + i * 7 + 4] = @intCast('a' + i);
        std.mem.writeInt(u16, blob[4 + i * 7 + 5 ..][0..2], 0, .little);
    }
    _ = streams.appendForTest("default", "events", &blob);

    const all = streams.readPayloadsForStream("events", "default", StreamID.MIN, 100);
    defer allocator.free(all.payloads);
    defer allocator.free(all.ids);
    try testing.expectEqual(@as(usize, 5), all.payloads.len);

    // Replay restored the run record "b" started: its id is the cursor.
    var idem_buf: [128]u8 = undefined;
    var start_buf: [256]u8 = undefined;
    var out: Result = .{};
    try handler.replayStart(testKey(TEST_NS, "b"), triggerStartValue(&start_buf, &idem_buf, "wf", TEST_NS, 1, "events", all.ids[1].timestamp_ms, all.ids[1].sequence, .{ 0, 0 }), 1, &out);
    const cursor = handler.triggerCursor(testKey(TEST_NS, "wf"), TEST_NS);
    try testing.expect(cursor.eql(all.ids[1]));

    // The next poll reads c, d, e: the rest of that append, nothing skipped.
    const rest = streams.readPayloadsForStream("events", "default", cursor, 100);
    defer allocator.free(rest.payloads);
    defer allocator.free(rest.ids);
    try testing.expectEqual(@as(usize, 3), rest.payloads.len);
    for (rest.payloads, "cde") |p, want| try testing.expectEqual(want, p[0]);
}

test "workflow handler: a client's start with a key with a leading '_' is refused, and nothing is proposed" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    var conn = try Connection.init(allocator, -1, 0, 0);
    defer conn.deinit();
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    const before = shard.raft_node.log.lastIndex();
    for ([_][]const u8{ "_trigger:16:1:ev@9:0", "_schedule:16:test-wf:4000", "_x" }) |key| {
        var vb: [96]u8 = undefined;
        // [ver_len:u16 = 0][has_idem:u8 = 1][key_len:u16][key]
        vb[0] = 0;
        vb[1] = 0;
        vb[2] = 1;
        std.mem.writeInt(u16, vb[3..5], @intCast(key.len), .little);
        @memcpy(vb[5..][0..key.len], key);
        try testing.expect(handler.handleStart(&shard, &conn, makeRequest(.workflow_start, "test-wf", vb[0 .. 5 + key.len])) == null);
        const answer = try queuedAnswer(&conn);
        try testing.expectEqual(@backingInt(proto.StatusCode.bad_request), answer.header.status);
        try testing.expectEqualStrings(runs_machine.SERVER_KEY_REFUSED, (try answer.refused()).message);
    }
    try testing.expectEqual(before, shard.raft_node.log.lastIndex());
}

test "workflow handler: a trigger's place is read from what applied, so a handler built from the store alone, as from a snapshot, goes on from it" {
    const allocator = testing.allocator;
    var first = WorkflowHandler.init(allocator);
    defer first.deinit();
    var partition = try Partition.init(allocator, 0, 1 << 20, 0);
    defer partition.deinit();
    partition.wireProjections();
    first.store = &partition.store;
    var out: Result = .{};
    try first.replayCreate(testKey(TEST_NS, "wf"), "{\"kind\":\"Workflow\",\"name\":\"wf\",\"version\":\"1\",\"trigger\":{\"stream\":\"events\"},\"start\":{\"run\":\"@actions/a\",\"transitions\":{\"success\":\"flo.Completed\",\"failure\":\"flo.Failed\"}}}", 1, 0, &out);
    var kb: [128]u8 = undefined;
    var sb: [256]u8 = undefined;
    try first.replayStart(testKey(TEST_NS, "r1"), triggerStartValue(&sb, &kb, "wf", TEST_NS, 4, "events", 1700, 3, .{ 0, 0 }), 2, &out);

    // None of the starts replayed into this one: only the store.
    var fresh = WorkflowHandler.init(allocator);
    defer fresh.deinit();
    fresh.store = &partition.store;
    try fresh.registerStreamTrigger(TEST_NS, "wf", .{ .stream = "events" });
    const at = fresh.triggerCursor(testKey(TEST_NS, "wf"), TEST_NS);
    try testing.expectEqual(@as(u64, 1700), at.timestamp_ms);
    try testing.expectEqual(@as(u64, 3), at.sequence);
    // The stream it read is its made stamp's: a read of an older making
    // is stale, and one made since starts it over.
    const t = fresh.stream_triggers.getPtr(testKey(TEST_NS, "wf")).?;
    try testing.expect(!fresh.sameStream(testKey(TEST_NS, "wf"), t, TEST_NS, 3));
    try testing.expectEqual(@as(?u64, 4), t.stream_made_ns);
    try testing.expect(fresh.sameStream(testKey(TEST_NS, "wf"), t, TEST_NS, 4));
    try testing.expect(!fresh.sameStream(testKey(TEST_NS, "wf"), t, TEST_NS, 9));
    try testing.expectEqual(@as(u64, 0), fresh.triggerCursor(testKey(TEST_NS, "wf"), TEST_NS).timestamp_ms);
    // In another namespace, the same name is another stream.
    try testing.expectEqual(@as(u64, 0), first.triggerCursor(testKey(TEST_NS, "wf"), TEST_NS_A).timestamp_ms);
}

test "workflow handler: a trigger's start of this leader's term refused reads again from the place logged, once for the chain it broke" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "wf"), "wf", "{\"kind\":\"Workflow\",\"name\":\"wf\",\"version\":\"1\",\"trigger\":{\"stream\":\"events\"},\"start\":{\"wait_for_signal\":{\"type\":\"never\"},\"transitions\":{\"success\":\"flo.Completed\"}}}");
    const t = handler.stream_triggers.getPtr(testKey(.default, "wf")).?;
    const read_to: StreamID = .{ .timestamp_ms = 1800, .sequence = 0 };
    var buf: [256]u8 = undefined;
    var kb: [128]u8 = undefined;
    const value = triggerStartValue(&buf, &kb, "wf", .default, 1, "events", 1700, 0, .{ 0, 0 });
    var eb: [512]u8 = undefined;
    const refused = struct {
        fn at(b: []u8, v: []const u8, term: u64, index: u64) entry_mod.Entry {
            return entry_mod.buildCommandEntry(.workflow_start, entry_mod.Flags.NONE, term, index, 0, .default, testKey(.default, "r1"), v, b).?;
        }
    };
    const lead: WorkflowHandler.Lead = .{ .term = 3, .last_index = 40 };
    // An earlier leader's start: its chain isn't this one's.
    t.proposed = .{ .at = read_to, .term = 3, .chain = read_to };
    var e = refused.at(&eb, value, 2, 30);
    var out = Result.start(&e);
    out.refuse(.conflict, .unclassified, runs_machine.TRIGGER_OUT_OF_ORDER);
    handler.entryApplied(&e, &out, lead);
    try testing.expect(t.proposed != null);
    // This term's: read again from the place logged.
    e = refused.at(&eb, value, 3, 31);
    out = Result.start(&e);
    out.refuse(.conflict, .unclassified, runs_machine.TRIGGER_OUT_OF_ORDER);
    handler.entryApplied(&e, &out, lead);
    try testing.expect(t.proposed == null);
    try testing.expectEqual(@as(u64, 40), t.resync_index);
    // The chain it broke, refused after it: nothing more.
    t.proposed = .{ .at = read_to, .term = 3, .chain = read_to };
    e = refused.at(&eb, value, 3, 40);
    out = Result.start(&e);
    out.refuse(.conflict, .unclassified, runs_machine.TRIGGER_OUT_OF_ORDER);
    handler.entryApplied(&e, &out, .{ .term = 3, .last_index = 55 });
    try testing.expect(t.proposed != null);
    try testing.expectEqual(@as(u64, 40), t.resync_index);
    // A chain begun after it: read again.
    e = refused.at(&eb, value, 3, 41);
    out = Result.start(&e);
    out.refuse(.conflict, .unclassified, runs_machine.TRIGGER_OUT_OF_ORDER);
    handler.entryApplied(&e, &out, .{ .term = 3, .last_index = 55 });
    try testing.expect(t.proposed == null);
    try testing.expectEqual(@as(u64, 55), t.resync_index);
}

test "workflow handler: a trigger's start of an event in a stream made again, or of its name in another namespace, is another run than the old stream's" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "wf"), "wf", "{\"kind\":\"Workflow\",\"name\":\"wf\",\"version\":\"1\",\"trigger\":{\"stream\":\"events\"},\"start\":{\"wait_for_signal\":{\"type\":\"never\"},\"transitions\":{\"success\":\"flo.Completed\"}}}");
    const t = handler.stream_triggers.getPtr(testKey(.default, "wf")).?;
    const event: StreamID = .{ .timestamp_ms = 1700, .sequence = 0 };
    for ([_]WorkflowHandler.ReadStream{
        .{ .ns = .default, .made = 1, .name = "events" },
        .{ .ns = .default, .made = 1, .name = "events" },
        .{ .ns = .default, .made = 2, .name = "events" },
        .{ .ns = TEST_NS_A, .made = 1, .name = "events" },
    }) |read| {
        // Each the first of its stream's chain.
        var chain: StreamID = .{ .timestamp_ms = 0, .sequence = 0 };
        try testing.expectEqual(WorkflowHandler.TriggerStart.started, handler.startRunFromTrigger(&shard, t, read, .{ .input = "{}" }, event, &chain));
    }
    settleTest(&shard);
    // The same event of the same stream once; the others are their own.
    try testing.expectEqual(@as(usize, 3), handler.runCount());
}

test "a step whose mapped input would nest past 128 levels fails its run" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    registerTestAction(&shard, "step-a");
    // Its completions apply through the log, as on a shard.
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "map-wf"), "map-wf",
        \\{"kind":"Workflow","name":"map-wf","version":"1.0.0",
        \\"start":{"run":"@actions/step-a","input_mapping":"\"$.input\"","transitions":{"success":"flo.Completed","failure":"flo.Failed"}}}
    );

    for ([_]usize{ 128, 129, 300 }) |n| {
        const input = try json_depth.nestedArrays(allocator, n);
        defer allocator.free(input);
        var id_buf: [16]u8 = undefined;
        var key_buf: [32]u8 = undefined;
        const run_id = try std.fmt.bufPrint(&id_buf, "run-{d}", .{n});
        const ns_key = writeKey(&key_buf, .default, run_id);
        createTestRunWithInput(&handler, ns_key, run_id, "map-wf", input);

        handler.advanceWorkflow(&shard, ns_key);
        settleTest(&shard);
        const want: WorkflowHandler.RunStatus = if (n <= json_depth.MAX_DEPTH) .waiting else .failed;
        try testing.expectEqual(want, handler.inspect(ns_key).?.*.status);
    }
}

test "workflow replay: a start whose input nests past 128 levels applies; a search attribute read from it is null" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    createTestDef(&handler, testKey(.default, "wf"), "wf",
        \\{"kind":"Workflow","name":"wf","version":"1.0.0","search_attributes":[{"name":"a","from":"$.input.a"}],
        \\"start":{"run":"@actions/step-a","transitions":{"success":"flo.Completed","failure":"flo.Failed"}}}
    );

    for ([_]usize{ 128, 129, 300 }) |n| {
        // {"a": <n-1 arrays>} nests n levels.
        const arrays = try json_depth.nestedArrays(allocator, n - 1);
        defer allocator.free(arrays);
        // [wf_len][wf][ver_len][ver][status][evt_len][idem_len][no trigger][no rate][no reason][input]
        const value = try std.fmt.allocPrint(allocator, "\x02\x00wf\x01\x001\x01\x00\x00\x00\x00\x00\x00\x00\x00{{\"a\":{s}}}", .{arrays});
        defer allocator.free(value);
        var id_buf: [16]u8 = undefined;
        var key_buf: [32]u8 = undefined;
        const ns_key = writeKey(&key_buf, .default, try std.fmt.bufPrint(&id_buf, "r{d}", .{n}));

        var out: Result = .{};
        try handler.replayStart(ns_key, value, 1, &out);
        const tags = shownOf(&handler, ns_key).?.search_tags_owned.?;
        if (n <= json_depth.MAX_DEPTH) {
            try testing.expect(std.mem.indexOf(u8, tags, arrays) != null);
        } else {
            try testing.expectEqualStrings("{\"a\":null}", tags);
        }
    }
}

test "workflow replay: a search attribute read from $.flo.timestamp stores the start's stamp, the same on every replica and at every replay" {
    const allocator = testing.allocator;
    // Two replicas, and a replay long after: each applies the same start at
    // the same stamp, whatever its own clock says.
    var replicas: [2]WorkflowHandler = .{ WorkflowHandler.init(allocator), WorkflowHandler.init(allocator) };
    defer for (&replicas) |*r| r.deinit();
    const stamp_ms: i64 = 1_234_567_890_123;
    var seen: [2][]const u8 = undefined;
    for (&replicas, 0..) |*h, i| {
        createTestDef(h, testKey(.default, "wf"), "wf",
            \\{"kind":"Workflow","name":"wf","version":"1.0.0","search_attributes":[{"name":"at","from":"$.flo.timestamp"}],
            \\"start":{"run":"@actions/step-a","transitions":{"success":"flo.Completed","failure":"flo.Failed"}}}
        );
        var value: [128]u8 = undefined;
        var key_buf: [32]u8 = undefined;
        const ns_key = writeKey(&key_buf, .default, "r1");
        var out: Result = .{};
        try h.replayStart(ns_key, startValue(&value, "wf", "", ""), stamp_ms, &out);
        seen[i] = shownOf(h, ns_key).?.search_tags_owned.?;
    }
    try testing.expectEqualStrings("{\"at\":1234567890123}", seen[0]);
    try testing.expectEqualStrings(seen[0], seen[1]);
}

fn createTestRunAt(handler: *WorkflowHandler, run_id: []const u8, wf_name: []const u8, started_at: i64, status: WorkflowHandler.RunStatus) !void {
    var key_buf: [64]u8 = undefined;
    const ns_key = writeKey(&key_buf, .default, run_id);
    var value: [128]u8 = undefined;
    var out: Result = .{};
    try handler.replayStart(ns_key, startValue(&value, wf_name, "", ""), started_at, &out);
    // Refused, at its namespace's quota for one, which a few hundred live
    // runs reach unless it is lifted (`noQuotaForTest`).
    if (handler.appliedRun(ns_key) == null) return error.TestRunRefused;
    switch (status) {
        .running, .pending => {},
        // A step that waits on a signal.
        .waiting => {
            const step: runs_machine.Step.Value = .{
                .created_ns = handler.appliedRun(ns_key).?.created_ns,
                .rev = 0,
                .step = "",
                .events = .{ .bytes = "", .count = 0 },
                .outputs = .{ .bytes = "", .count = 0 },
                .wait = .signal,
                .wait_kind = .action,
                .wait_slot = 0,
                .wait_on = "go",
                .wait_due_ms = 0,
                .wait_timeout_to = "",
                .progress = "",
                .settles = "",
                .takes = .{ .bytes = "", .count = 0 },
                .caller_slot = calls_mod.callerSlot(.default, wf_name),
                .workflow = wf_name,
                .ends = 0,
                .takes_result = false,
                .output_of = .none,
                .output = "",
                .call = "",
                .end_paced_ms = 0,
                .end_unpaced_ms = 0,
                .end_in_stretch = false,
                .end_tokens_milli = 0,
            };
            var sb: [512]u8 = undefined;
            try handler.applyDirect(.workflow_step, 0, ns_key, try runs_machine.Step.encodeInto(&sb, step), started_at, &out);
        },
        else => {
            const c: runs_machine.Complete = .{ .status = status, .output = null, .event = "ended", .detail = "", .workflow = wf_name, .created_ns = handler.appliedRun(ns_key).?.created_ns };
            var cb: [256]u8 = undefined;
            try handler.replayComplete(ns_key, c.encode(&cb).?, started_at, &out);
        },
    }
}

const TestWait = struct {
    signal: ?[]const u8 = null,
    due: i64 = 0,
    to: ?[]const u8 = null,
    poll: i64 = 0,
};

/// Run `key` made to wait as `w` says (nothing, for none), by a step its
/// leader logs, applied.
fn testSetWait(handler: *WorkflowHandler, shard: *Shard, key: []const u8, w: TestWait) void {
    const a = handler.allocator;
    const run = handler.takeRun(shard, key).?;
    if (run.wait_signal_type_owned) |old| a.free(old);
    run.wait_signal_type_owned = if (w.signal) |sig| a.dupe(u8, sig) catch unreachable else null;
    if (run.wait_timeout_target_owned) |old| a.free(old);
    run.wait_timeout_target_owned = if (w.to) |t| a.dupe(u8, t) catch unreachable else null;
    run.wait_timeout_at_ms = w.due;
    run.poll_next_at_ms = w.poll;
    _ = handler.commitRun(shard, key);
    settleTest(shard);
}

/// A client's signal of `signal_type` to run `key`, applied.
fn testSignal(handler: *WorkflowHandler, key: []const u8, signal_type: []const u8) !void {
    var buf: [256]u8 = undefined;
    var out: Result = .{};
    try handler.applyDirect(.workflow_signal, 0, key, try runs_machine.Signal.encodeInto(&buf, .{ .type = signal_type, .payload = "" }), 1, &out);
    try testing.expect(out.refused() == null);
}

/// Run `key` ended `status` by a step its leader logs, applied.
fn testEnd(handler: *WorkflowHandler, shard: *Shard, key: []const u8, status: WorkflowHandler.RunStatus, detail: []const u8) void {
    testEndProposed(handler, shard, key, status, detail);
    settleTest(shard);
}

/// `testEnd`'s step, logged and not yet applied.
fn testEndProposed(handler: *WorkflowHandler, shard: *Shard, key: []const u8, status: WorkflowHandler.RunStatus, detail: []const u8) void {
    const run = handler.takeRun(shard, key) orelse return;
    handler.completeRun(shard, key, run, status, detail, 0);
    _ = handler.commitRun(shard, key);
}

/// Run `key` as a read shows it.
fn shownOf(handler: *WorkflowHandler, key: []const u8) ?WorkflowHandler.ShownRun {
    return handler.shownRun(key, keyName(key));
}

/// The run ids of a shard's page of runs, in order.
fn pageRunIds(page: list_runs.PageResponse.Value, out: [][]const u8) ![]const []const u8 {
    var it = page.runs.iterator();
    var n: usize = 0;
    while (try it.next()) |run| : (n += 1) out[n] = run.at.run_id;
    return out[0..n];
}

fn expectRunIds(want: []const []const u8, got: []const []const u8) !void {
    try testing.expectEqual(want.len, got.len);
    for (want, got) |w, g| try testing.expectEqualStrings(w, g);
}

/// Every run `ownPage` lists of `workflow` ("" for all) matching `search`,
/// a page at a time at `limit` and `room`, each page after the last's
/// stop, into `out` as owned ids (`ids_buf`): the list's whole walk.
fn walkAll(handler: *WorkflowHandler, workflow: []const u8, search: []const u8, limit: u32, room: u32, ids_buf: [][16]u8, out: [][]const u8) !struct { ids: []const []const u8, pages: usize, empty_pages: usize } {
    const buf = try testing.allocator.alloc(u8, system_ops.Runs.max_size);
    defer testing.allocator.free(buf);
    var n: usize = 0;
    var pages: usize = 0;
    var empty: usize = 0;
    var after_buf: [16]u8 = undefined;
    var after: ?list_runs.RunAt.Value = null;
    while (pages < 100_000) : (pages += 1) {
        const page = try list_runs.ownPage(handler, .default, workflow, .{ .limit = limit, .status = "", .search = search, .after = after }, room, buf);
        var it = page.runs.iterator();
        var got: usize = 0;
        while (try it.next()) |run| : (got += 1) {
            @memcpy(ids_buf[n][0..run.at.run_id.len], run.at.run_id);
            out[n] = ids_buf[n][0..run.at.run_id.len];
            n += 1;
        }
        if (got == 0) empty += 1;
        if (!page.more) return .{ .ids = out[0..n], .pages = pages + 1, .empty_pages = empty };
        const stop = page.stop.?;
        @memcpy(after_buf[0..stop.run_id.len], stop.run_id);
        after = .{ .created_at = stop.created_at, .run_id = after_buf[0..stop.run_id.len] };
    }
    return error.TestUnexpectedResult;
}

test "list runs: a search matching one run past the walk bound answers a page of none with more, and the next page finds it" {
    var handler = WorkflowHandler.init(testing.allocator);
    defer handler.deinit();
    noQuotaForTest(&handler.own_store);
    // The one that matches is the oldest, behind more than a page reads.
    try createTestRunAt(&handler, "needle", "wf", 1, .running);
    var id: [16]u8 = undefined;
    for (0..list_runs.WALK_MAX + 4) |i| try createTestRunAt(&handler, try std.fmt.bufPrint(&id, "w-{d}", .{i}), "wf", @intCast(i + 2), .running);
    var ids_buf: [4][16]u8 = undefined;
    var out: [4][]const u8 = undefined;
    const got = try walkAll(&handler, "", "needle", 10, 1 << 20, &ids_buf, &out);
    try expectRunIds(&.{"needle"}, got.ids);
    try testing.expectEqual(@as(usize, 2), got.pages);
    try testing.expectEqual(@as(usize, 1), got.empty_pages);
}

test "list runs: a named workflow's list holds its own runs, each once in the list's order, at every limit and room, not another's sharing its prefix" {
    var handler = WorkflowHandler.init(testing.allocator);
    defer handler.deinit();
    // Started together, ids of other lengths; and "wfx", whose key's name
    // part starts as "wf"'s does.
    for ([_][]const u8{ "b", "ab", "zzz", "c" }) |r| try createTestRunAt(&handler, r, "wf", 7, .running);
    try createTestRunAt(&handler, "q", "wf", 8, .running);
    for ([_][]const u8{ "a", "bb" }) |r| try createTestRunAt(&handler, r, "wfx", 7, .running);
    const want = [_][]const u8{ "q", "ab", "b", "c", "zzz" };
    // One entry: [len]id[len]"wf"[len]"running"[i64].
    for ([_]u32{ 1, 2, 3, 10 }) |limit| for ([_]u32{ 2 + 3 + 2 + 2 + 2 + 7 + 8, 1 << 20 }) |room| {
        var ids_buf: [8][16]u8 = undefined;
        var out: [8][]const u8 = undefined;
        const got = try walkAll(&handler, "wf", "", limit, room, &ids_buf, &out);
        try expectRunIds(&want, got.ids);
    };
}

test "list runs: an index row whose run is gone is skipped, said once" {
    var handler = WorkflowHandler.init(testing.allocator);
    defer handler.deinit();
    for ([_][]const u8{ "r1", "r2", "r3" }) |r| try createTestRunAt(&handler, r, "wf", 5, .running);
    // r2's run row gone, its index rows left: a Flo bug a list survives.
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var ks = contract_view.KeySet.init(arena.allocator());
    try ks.addIn(runs_machine.RunFam.ID, .default, "r2");
    var view = contract_view.View.init(&handler.own_store, arena.allocator(), &ks);
    var kb: [64]u8 = undefined;
    try view.delete(runs_machine.RunFam, writeKey(&kb, .default, "r2"));
    try view.commit();
    var ids_buf: [4][16]u8 = undefined;
    var out: [4][]const u8 = undefined;
    const got = try walkAll(&handler, "", "", 10, 1 << 20, &ids_buf, &out);
    try expectRunIds(&.{ "r1", "r3" }, got.ids);
    // Each list meets it again; only the first logs it.
    const again = try walkAll(&handler, "", "", 10, 1 << 20, &ids_buf, &out);
    try expectRunIds(&.{ "r1", "r3" }, again.ids);
    try testing.expectEqual(@as(u64, 2), handler.missing_runs);
    try testing.expectEqual(@as(u32, 1), handler.missing_runs_logged);
}

test "list runs: runs started in one ms with ids of other lengths on two shards, walked through their index keys and merged, are each listed once in order" {
    var one = WorkflowHandler.init(testing.allocator);
    defer one.deinit();
    var two = WorkflowHandler.init(testing.allocator);
    defer two.deinit();
    for ([_][]const u8{ "b", "ab" }) |r| try createTestRunAt(&one, r, "wf", 7, .running);
    for ([_][]const u8{ "c", "zz" }) |r| try createTestRunAt(&two, r, "wg", 7, .running);
    const bufs = [_][]u8{ try testing.allocator.alloc(u8, system_ops.Runs.max_size), try testing.allocator.alloc(u8, system_ops.Runs.max_size) };
    defer for (bufs) |b| testing.allocator.free(b);
    var seen: std.ArrayListUnmanaged([]const u8) = .empty;
    defer {
        for (seen.items) |x| testing.allocator.free(x);
        seen.deinit(testing.allocator);
    }
    var after_buf: [16]u8 = undefined;
    var after: ?list_runs.RunAt.Value = null;
    var rounds: usize = 0;
    while (rounds < 10) : (rounds += 1) {
        const q: list_runs.Query = .{ .limit = 2, .status = "", .search = "", .after = after };
        const pages = [_]list_runs.PageResponse.Value{
            try list_runs.ownPage(&one, .default, "", q, 1 << 20, bufs[0]),
            try list_runs.ownPage(&two, .default, "", q, 1 << 20, bufs[1]),
        };
        var entries: [4][]const u8 = undefined;
        const m = try list_runs.mergeRuns(&pages, 2, 1 << 20, &entries);
        // Each entry leads with its id: [len:u16][id].
        for (entries[0..m.taken]) |e| try seen.append(testing.allocator, try testing.allocator.dupe(u8, e[2..][0..std.mem.readInt(u16, e[0..2], .little)]));
        const c = m.cursor orelse break;
        @memcpy(after_buf[0..c.run_id.len], c.run_id);
        after = .{ .created_at = c.created_at, .run_id = after_buf[0..c.run_id.len] };
    }
    try expectRunIds(&.{ "ab", "b", "c", "zz" }, seen.items);
}

test "list runs: a shard's page is newest first, by id among runs started together, and resumes after the run given" {
    var handler = WorkflowHandler.init(testing.allocator);
    defer handler.deinit();
    try createTestRunAt(&handler, "r-old", "wf", 10, .running);
    try createTestRunAt(&handler, "r-b", "wf", 20, .running);
    try createTestRunAt(&handler, "r-a", "wf", 20, .running);
    try createTestRunAt(&handler, "r-new", "wf", 30, .running);
    const buf = try testing.allocator.alloc(u8, system_ops.Runs.max_size);
    defer testing.allocator.free(buf);
    var ids: [8][]const u8 = undefined;

    const first = try list_runs.ownPage(&handler, .default, "", .{ .limit = 2, .status = "", .search = "", .after = null }, 1 << 20, buf);
    try expectRunIds(&.{ "r-new", "r-a" }, try pageRunIds(first, &ids));
    try testing.expect(first.more);

    const rest = try list_runs.ownPage(&handler, .default, "", .{ .limit = 10, .status = "", .search = "", .after = .{ .created_at = 20, .run_id = "r-a" } }, 1 << 20, buf);
    try expectRunIds(&.{ "r-b", "r-old" }, try pageRunIds(rest, &ids));
    try testing.expect(!rest.more);
}

test "list runs: a shard's page holds only runs with the status asked" {
    var handler = WorkflowHandler.init(testing.allocator);
    defer handler.deinit();
    try createTestRunAt(&handler, "r-1", "wf", 10, .running);
    try createTestRunAt(&handler, "r-2", "wf", 20, .completed);
    try createTestRunAt(&handler, "r-3", "wf", 30, .running);
    const buf = try testing.allocator.alloc(u8, system_ops.Runs.max_size);
    defer testing.allocator.free(buf);
    var ids: [8][]const u8 = undefined;
    const page = try list_runs.ownPage(&handler, .default, "", .{ .limit = 10, .status = WorkflowHandler.RunStatus.completed.toString(), .search = "", .after = null }, 1 << 20, buf);
    try expectRunIds(&.{"r-2"}, try pageRunIds(page, &ids));
}

test "list runs: a shard's page holds only runs the search matches" {
    var handler = WorkflowHandler.init(testing.allocator);
    defer handler.deinit();
    try createTestRunAt(&handler, "r-1", "orders", 10, .running);
    try createTestRunAt(&handler, "r-2", "billing", 20, .running);
    const buf = try testing.allocator.alloc(u8, system_ops.Runs.max_size);
    defer testing.allocator.free(buf);
    var ids: [8][]const u8 = undefined;
    const page = try list_runs.ownPage(&handler, .default, "", .{ .limit = 10, .status = "", .search = "bill", .after = null }, 1 << 20, buf);
    try expectRunIds(&.{"r-2"}, try pageRunIds(page, &ids));
}

test "list runs: a shard's page stops before its entries pass the room it was given" {
    var handler = WorkflowHandler.init(testing.allocator);
    defer handler.deinit();
    try createTestRunAt(&handler, "r-1", "wf", 10, .running);
    try createTestRunAt(&handler, "r-2", "wf", 20, .running);
    const buf = try testing.allocator.alloc(u8, system_ops.Runs.max_size);
    defer testing.allocator.free(buf);
    var ids: [8][]const u8 = undefined;
    // One entry: [3]["r-2"][2]["wf"][7]["running"][i64] = 2+3+2+2+2+7+8 bytes.
    const one: u32 = 26;
    const page = try list_runs.ownPage(&handler, .default, "", .{ .limit = 10, .status = "", .search = "", .after = null }, one + 1, buf);
    try expectRunIds(&.{"r-2"}, try pageRunIds(page, &ids));
    try testing.expect(page.more);
    // Where it stopped, read after the page is built: the run it showed.
    try testing.expectEqualStrings("r-2", page.stop.?.run_id);
    try testing.expectEqual(@as(i64, 20), page.stop.?.created_at);
}

test "workflow keys: two namespaces keep their own workflows and runs, whatever their names hold" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    // Each namespace holds a workflow and a run of the same name, and one
    // pair whose name and key once ran together: "a" + ":bx" and "a:b" + "x"
    // were both "a:b:x".
    const Case = struct { ns: NamespaceId, name: []const u8 };
    const cases = [_]Case{
        .{ .ns = TEST_NS_A, .name = "wf" },
        .{ .ns = TEST_NS_B, .name = "wf" },
        .{ .ns = TEST_NS_A, .name = ":bx" },
        .{ .ns = TEST_NS_B, .name = "x" },
    };
    var index: u64 = 1;
    for (cases) |c| {
        var kbuf: [16]u8 = undefined;
        var pbuf: [2048]u8 = undefined;
        var vbuf: [64]u8 = undefined;
        var out: Result = .{};
        const create = entry_mod.buildCommandEntry(.workflow_create, 0, 1, index, 0, c.ns, writeKey(&kbuf, c.ns, c.name), test_workflow_json, &pbuf).?;
        try handler.replayEntry(&create, &out);
        index += 1;
        out = .{};
        const start = entry_mod.buildCommandEntry(.workflow_start, 0, 1, index, 0, c.ns, writeKey(&kbuf, c.ns, c.name), startValue(&vbuf, c.name, "workflow_started", "k"), &pbuf).?;
        try handler.replayEntry(&start, &out);
        index += 1;
        var r = out.reader();
        try testing.expectEqual(@as(?u8, 1), r.int(u8));
    }
    try testing.expectEqual(@as(usize, 4), handler.definitionCount());
    try testing.expectEqual(@as(usize, 4), handler.runCount());

    for ([_]NamespaceId{ TEST_NS_A, TEST_NS_B }) |ns| {
        const pbuf2 = try allocator.alloc(u8, system_ops.Runs.max_size);
        defer allocator.free(pbuf2);
        const page = try list_runs.ownPage(&handler, ns, "", .{ .limit = 10, .status = "", .search = "", .after = null }, 1 << 20, pbuf2);
        var ids: [8][]const u8 = undefined;
        const listed_ids = try pageRunIds(page, &ids);
        try testing.expectEqual(@as(usize, 2), listed_ids.len);
        // Each run listed is one this namespace started.
        for (listed_ids) |listed| {
            var own = false;
            for (cases) |c| own = own or (c.ns == ns and std.mem.eql(u8, c.name, listed));
            try testing.expect(own);
        }
        // And each lists only its own definitions.
        const defs = WorkflowHandler.localScanWorkflowDefs(@ptrCast(&handler), .{ .name = "", .id = ns }, "", null, 0);
        try testing.expectEqual(@as(usize, 2), defs.items.len);
        // One idempotency key, used in both, names each namespace's own run.
        var kb: [64]u8 = undefined;
        const run_id = handler.runForIdempotencyKey(ns, "wf", "k").?;
        try testing.expect(handler.appliedRun(writeKey(&kb, ns, run_id)) != null);
    }
    // A key reads back as the namespace and name it was built from.
    var kbuf: [16]u8 = undefined;
    const k = writeKey(&kbuf, TEST_NS_A, ":bx");
    try testing.expectEqual(TEST_NS_A, keyNamespace(k));
    try testing.expectEqualStrings(":bx", keyName(k));
    try testing.expect(!handler.holdsRun(TEST_NS_B, ":bx"));
    try testing.expect(!handler.holdsRun(TEST_NS_A, "x"));

    // An entry whose key names another namespace than its stamp halts.
    var pbuf: [2048]u8 = undefined;
    var out: Result = .{};
    const crossed = entry_mod.buildCommandEntry(.workflow_create, 0, 1, index, 0, TEST_NS_A, writeKey(&kbuf, TEST_NS_B, "wf2"), test_workflow_json, &pbuf).?;
    try testing.expectError(error.Halt, handler.replayEntry(&crossed, &out));
    try testing.expectEqual(@as(usize, 4), handler.definitionCount());
}

test "workflow handler: a shard's thread never takes another shard's workflow handler" {
    // Split so this test's own text doesn't match.
    const src = @embedFile("handler.zig");
    try testing.expect(std.mem.indexOf(u8, src, "]." ++ "workflow_handler") == null);
    try testing.expect(std.mem.indexOf(u8, src, "target_" ++ "handler") == null);
    try testing.expect(std.mem.indexOf(u8, src, "peer_shards) |peers| {\n                    return peers[t.shard_id]." ++ "workflow") == null);
}

test "workflow producers: a redefinition keeps a schedule's fired slot and a trigger's cursor that starts restored" {
    const allocator = testing.allocator;
    const sched_v1 = "kind: Workflow\nname: sched\nversion: 1.0.0\nschedule:\n  interval: 1000\nstart:\n  wait_for_signal:\n    type: never\n  transitions:\n    success: flo.Completed\n";
    const sched_v2 = "kind: Workflow\nname: sched\nversion: 2.0.0\nschedule:\n  interval: 1000\nstart:\n  wait_for_signal:\n    type: never\n  transitions:\n    success: flo.Completed\n";
    const trig_v1 = "{\"kind\":\"Workflow\",\"name\":\"trig\",\"version\":\"1.0.0\",\"trigger\":{\"stream\":\"events\"},\"start\":{\"run\":\"@actions/a\",\"transitions\":{\"success\":\"flo.Completed\",\"failure\":\"flo.Failed\"}}}";
    const trig_v2 = "{\"kind\":\"Workflow\",\"name\":\"trig\",\"version\":\"2.0.0\",\"trigger\":{\"stream\":\"events\"},\"start\":{\"run\":\"@actions/a\",\"transitions\":{\"success\":\"flo.Completed\",\"failure\":\"flo.Failed\"}}}";
    const Step = union(enum) { def: struct { name: []const u8, yaml: []const u8, at: i64 }, start: struct { run: []const u8, wf: []const u8, event: []const u8, idem: []const u8 = "", at: ?[2]u64 = null, after: [2]u64 = .{ 0, 0 } } };
    const steps = [_]Step{
        .{ .def = .{ .name = "sched", .yaml = sched_v1, .at = 1000 } },
        .{ .def = .{ .name = "trig", .yaml = trig_v1, .at = 1000 } },
        .{ .start = .{ .run = "s1", .wf = "sched", .event = "schedule_started", .idem = "_schedule:16:sched:3000" } },
        .{ .start = .{ .run = "t1", .wf = "trig", .event = "trigger_started", .at = .{ 1700, 0 } } },
        .{ .def = .{ .name = "sched", .yaml = sched_v2, .at = 5000 } },
        .{ .def = .{ .name = "trig", .yaml = trig_v2, .at = 5000 } },
        .{ .start = .{ .run = "s2", .wf = "sched", .event = "schedule_started", .idem = "_schedule:16:sched:6000" } },
        .{ .start = .{ .run = "t2", .wf = "trig", .event = "trigger_started", .at = .{ 1800, 2 }, .after = .{ 1700, 0 } } },
    };
    {
        var handler = WorkflowHandler.init(allocator);
        defer handler.deinit();
        var buf: [256]u8 = undefined;
        var kb: [128]u8 = undefined;
        inline for (steps) |step| switch (step) {
            .def => |d| {
                var out: Result = .{};
                try handler.replayCreate(testKey(TEST_NS_A, d.name), d.yaml, d.at, 0, &out);
            },
            .start => |st| {
                var out: Result = .{};
                const value = if (st.at) |at| triggerStartValue(&buf, &kb, st.wf, TEST_NS_A, 1, "events", at[0], at[1], st.after) else startValue(&buf, st.wf, st.event, st.idem);
                try handler.replayStart(testKey(TEST_NS_A, st.run), value, 7000, &out);
                try testing.expect(out.refused() == null);
            },
        };
        const sched = handler.schedules.getPtr(testKey(TEST_NS_A, "sched")).?;
        try testing.expectEqual(@as(i64, 6000), sched.fired_ms);
        try testing.expectEqual(@as(i64, 5000), sched.anchor_ms);
        const cursor = handler.triggerCursor(testKey(TEST_NS_A, "trig"), TEST_NS_A);
        try testing.expectEqual(@as(u64, 1800), cursor.timestamp_ms);
        try testing.expectEqual(@as(u64, 2), cursor.sequence);
    }
}

test "a shard with no walk context lists definitions in the walk's entry form, whether each is enabled included" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    shard.workflow_handler = &handler;
    var conn = try Connection.init(allocator, -1, 0, 0);
    defer conn.deinit();
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    var out: Result = .{};
    try handler.replayEnabled(testKey(.default, "test-wf"), &.{0}, 2, &out);

    handler.handleListDefinitions(&shard, &conn, makeRequest(.workflow_list_definitions, "", ""));
    const answer = try queuedAnswer(&conn);
    const body = answer.data;
    try testing.expectEqual(@as(u32, 1), std.mem.readInt(u32, body[0..4], .little));
    var pos: usize = 4;
    const name_len = std.mem.readInt(u16, body[pos..][0..2], .little);
    try testing.expectEqualStrings("test-wf", body[pos + 2 ..][0..name_len]);
    pos += 2 + name_len;
    pos += 2 + std.mem.readInt(u16, body[pos..][0..2], .little) + 8;
    // Disabled, then the trailer: no more, no cursor.
    try testing.expectEqual(@as(u8, 0), body[pos]);
    try testing.expectEqualSlices(u8, &.{ 0, 0, 0 }, body[pos + 1 ..]);
}

fn createTestScheduled(handler: *WorkflowHandler, name: []const u8) !void {
    var key_buf: [64]u8 = undefined;
    var yaml_buf: [256]u8 = undefined;
    const yaml = try std.fmt.bufPrint(&yaml_buf,
        \\kind: Workflow
        \\name: {s}
        \\version: 1.0.0
        \\schedule:
        \\  interval: 1000
        \\start:
        \\  wait_for_signal:
        \\    type: never
        \\  transitions:
        \\    success: flo.Completed
    , .{name});
    var out: Result = .{};
    try handler.replayCreate(writeKey(&key_buf, .default, name), yaml, 1000, 0, &out);
}

test "workflow leader caches: a large store is built over several ticks, and the leader steps nothing until it is all read" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    const defs = WorkflowHandler.DEFS_PER_TICK + 1;
    const runs = WorkflowHandler.RUNS_PER_TICK + 1;
    noQuotaForTest(&handler.own_store);
    var name_buf: [32]u8 = undefined;
    for (0..defs) |i| try createTestScheduled(&handler, try std.fmt.bufPrint(&name_buf, "wf-{d}", .{i}));
    for (0..runs) |i| try createTestRunAt(&handler, try std.fmt.bufPrint(&name_buf, "r-{d}", .{i}), "wf-0", 0, .running);

    // A chunk of the definitions, then the rest of them and a chunk of the
    // runs, then the last run.
    handler.leadCaches(3);
    try testing.expect(!handler.caches_built);
    try testing.expectEqual(WorkflowHandler.DEFS_PER_TICK, handler.schedules.count());
    try testing.expectEqual(@as(usize, 0), handler.to_step.count());
    handler.leadCaches(3);
    try testing.expect(!handler.caches_built);
    try testing.expectEqual(defs, handler.schedules.count());
    try testing.expectEqual(WorkflowHandler.RUNS_PER_TICK, handler.to_step.count());
    handler.leadCaches(3);
    try testing.expect(handler.caches_built);
    try testing.expectEqual(runs, handler.to_step.count());
    // Built: the same term reads nothing again.
    handler.leadCaches(3);
    try testing.expect(handler.caches_built);

    // A new term starts from the store again.
    handler.leadCaches(4);
    try testing.expect(!handler.caches_built);
    try testing.expectEqual(WorkflowHandler.DEFS_PER_TICK, handler.schedules.count());
}

test "workflow leader caches: a run the store can't decode is passed over, and those after it are still built" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    try createTestScheduled(&handler, "wf");
    for ([_][]const u8{ "a", "b", "c" }) |id| try createTestRunAt(&handler, id, "wf", 0, .running);
    var key_buf: [64]u8 = undefined;
    const store = handler.defsRead().store;
    const node = store.find(runs_machine.RunFam.ID, writeKey(&key_buf, .default, "b")).?;
    store.replace(runs_machine.RunFam.ID, node, try allocator.dupe(u8, &.{0xff}));

    handler.leadCaches(1);
    try testing.expect(handler.caches_built);
    try testing.expect(handler.to_step.contains(writeKey(&key_buf, .default, "a")));
    try testing.expect(!handler.to_step.contains(writeKey(&key_buf, .default, "b")));
    try testing.expect(handler.to_step.contains(writeKey(&key_buf, .default, "c")));
}

test "workflow leader caches: a schedule that couldn't be built for want of memory is built on a later tick, wherever the allocation failed" {
    var fail_at: usize = 0;
    while (true) : (fail_at += 1) {
        var handler = WorkflowHandler.init(testing.allocator);
        defer handler.deinit();
        try createTestScheduled(&handler, "wf");
        var failing = std.testing.FailingAllocator.init(testing.allocator, .{ .fail_index = fail_at });
        handler.mono_ms = WalkClock.now;
        handler.allocator = failing.allocator();
        handler.leadCaches(1);
        handler.allocator = testing.allocator;
        // A few seconds more of the same term: whatever was lost is read again.
        for (0..3) |_| {
            WalkClock.ms += 1_000;
            handler.leadCaches(1);
        }
        var key_buf: [64]u8 = undefined;
        try testing.expect(handler.schedules.contains(writeKey(&key_buf, .default, "wf")));
        if (!failing.has_induced_failure) break;
    }
}

/// The clock the walks are spaced on, a test's to move.
const WalkClock = struct {
    var ms: u64 = 1_000_000;
    fn now() u64 {
        return ms;
    }
};

/// A leader over one definition whose allocations a test can fail.
const MemoryFixture = struct {
    f: PacingFixture,
    fail: FailOnce,
    registry: metrics_registry.MetricsRegistry,

    /// A mapped call, a wait for a signal that times out, a call, and an
    /// output built from its result.
    const DEF =
        \\{"kind":"Workflow","name":"m","version":"1.0.0","output":"{\"r\": \"$.steps.last.output\"}",
        \\"start":{"run":"@actions/a","input_mapping":"{\"i\": \"$.input\"}","transitions":{"success":"hold"}},
        \\"steps":{"hold":{"wait_for_signal":{"type":"go","timeout_ms":5000,"on_timeout":"last"},"transitions":{"success":"last"}},
        \\"last":{"run":"@actions/a","transitions":{"success":"flo.Completed","failure":"flo.Failed"}}}}
    ;
    const KEY = testKey(.default, "r");

    fn init(self: *MemoryFixture, def: []const u8) !void {
        try self.f.init(def, "m");
        self.registry = metrics_registry.MetricsRegistry.init(testing.allocator);
        self.f.shard.metrics_registry = &self.registry;
        self.fail = .{ .inner = testing.allocator };
        self.f.handler.allocator = self.fail.allocator();
        self.f.handler.mono_ms = WalkClock.now;
        self.lead();
        createTestRunWithInput(&self.f.handler, KEY, "r", "m", "{\"pad\":\"" ++ @as([4096]u8, @splat('x')) ++ "\"}");
    }

    fn deinit(self: *MemoryFixture) void {
        self.f.shard.metrics_registry = null;
        self.f.deinit();
        self.registry.deinit();
    }

    fn lead(self: *MemoryFixture) void {
        self.f.handler.leadCaches(self.f.shard.raft_node.current_term);
    }

    /// What the shard's tick does for its runs.
    fn tick(self: *MemoryFixture) void {
        self.lead();
        _ = self.f.handler.popPaced(&self.f.shard);
        self.f.handler.advanceStartedRuns(&self.f.shard);
        settleTest(&self.f.shard);
        self.f.handler.checkPendingActions(&self.f.shard);
        settleTest(&self.f.shard);
    }

    fn pass(self: *MemoryFixture, ms: i64) void {
        self.f.handler.test_now_ms.? += ms;
        WalkClock.ms += @intCast(ms);
    }

    /// Up to where the run's next decision is its `phase`th, not yet taken.
    fn upTo(self: *MemoryFixture, phase: usize) void {
        for (0..phase + 1) |i| {
            // Past the signal's wait, and a full bucket of laps.
            self.pass(31_000);
            if (i == 1 or i == 3) completeTestActionReturning(&self.f.shard, self.f.pending(KEY).?, "success", "{\"n\":1}");
            if (i < phase) self.tick();
        }
    }

    /// A plan's action, a child, and an action.
    const CALLS =
        \\{"kind":"Workflow","name":"m","version":"1.0.0",
        \\"plans":{"p":{"selection":"health-weighted","executors":[{"name":"x","run":"@actions/a"},{"name":"y","run":"@actions/a"}]}},
        \\"start":{"run":"@plan/p","transitions":{"success":"kid"}},
        \\"steps":{"kid":{"run":"@workflow/kid-wf","transitions":{"success":"last"}},
        \\"last":{"run":"@actions/a","transitions":{"success":"flo.Completed","failure":"dropped"}}},
        \\"terminals":{"dropped":{"status":"failed"}}}
    ;

    /// `upTo`, for `CALLS`: its plan's call, its child, then its child's end.
    fn upToCall(self: *MemoryFixture, phase: usize) !void {
        registerTestAction(&self.f.shard, "step-a");
        createTestDef(&self.f.handler, testKey(.default, "kid-wf"), "kid-wf", test_kid_json);
        self.pass(31_000);
        if (phase == 0) return;
        self.tick();
        self.pass(31_000);
        completeTestActionReturning(&self.f.shard, self.f.pending(KEY).?, "success", "{\"n\":1}");
        if (phase == 1) return;
        self.tick();
        var kb: [KEY_PREFIX + 64]u8 = undefined;
        const kid = writeKey(&kb, .default, self.f.pending(KEY).?);
        for (0..6) |_| {
            if (self.f.pending(kid) != null) break;
            self.pass(1_000);
            self.tick();
        }
        self.pass(31_000);
        completeTestAction(&self.f.shard, self.f.pending(kid) orelse return error.TestUnexpectedResult);
        // Its end reaches the parent after the tick's look at ended calls.
        self.tick();
        const c = calls_mod.callOf(self.f.handler.defsRead(), .default, calls_mod.callerSlot(.default, "m"), kid[KEY_PREFIX..]).?;
        try testing.expectEqual(calls_mod.State.done, c.state);
        try testing.expectEqualStrings(kid[KEY_PREFIX..], self.f.pending(KEY).?);
    }

    /// Ticks enough for the wait, or the walk that finds a lost index and
    /// then the run, and for a child to start.
    fn settle(self: *MemoryFixture) void {
        for (0..6) |_| {
            self.pass(1_000);
            self.tick();
        }
    }

    /// The run as applied, but for its times and its calls' ids, and what
    /// its steps counted.
    fn state(self: *MemoryFixture, buf: []u8) ![]const u8 {
        const run = self.f.handler.inspect(KEY).?;
        const rec = self.f.handler.appliedRun(KEY).?;
        var w: std.Io.Writer = .fixed(buf);
        try w.print("{t} at {s}, waits {t}, laps {d}, steps {d}, target {s}, output {s}:", .{ run.status, run.current_step_name_owned orelse "start", rec.wait, run.pace.tokens_milli, run.steps_taken, rec.wait_timeout_to, rec.output });
        for (run.history.items) |e| try w.print(" {s}({s})", .{ e.event_type_owned, e.detail_owned });
        const counts = &self.registry.workflow;
        try w.print("; counted {d} steps, {d} timers", .{ counts.steps_executed_total.load(.monotonic), counts.timers_fired_total.load(.monotonic) });
        return w.buffered();
    }
};

/// Fails each allocation of `def`'s decision `phase` in turn. `in_place`
/// false: one whose list or buffer changes size allocates anew.
fn sweepMemory(def: []const u8, phase: usize, in_place: bool) !void {
    const start = struct {
        fn start(m: *MemoryFixture, d: []const u8, ph: usize, grows: bool) !void {
            try m.init(d);
            errdefer m.deinit();
            m.fail.in_place = grows;
            if (std.mem.eql(u8, d, MemoryFixture.CALLS)) try m.upToCall(ph) else m.upTo(ph);
        }
    }.start;
    var at_once_buf: [4096]u8 = undefined;
    var want_buf: [4096]u8 = undefined;
    var at_once: []const u8 = undefined;
    var want: []const u8 = undefined;
    {
        var m: MemoryFixture = undefined;
        try start(&m, def, phase, in_place);
        defer m.deinit();
        m.tick();
        at_once = try m.state(&at_once_buf);
        m.settle();
        want = try m.state(&want_buf);
    }
    var dropped: usize = 0;
    var nth: usize = 0;
    while (true) : (nth += 1) {
        var m: MemoryFixture = undefined;
        try start(&m, def, phase, in_place);
        defer m.deinit();
        const before = m.f.shard.raft_node.log.lastIndex();
        m.fail.skip = nth;
        m.fail.fail_next = true;
        m.tick();
        m.fail.fail_next = false;
        var buf: [4096]u8 = undefined;
        // Logged whole, or not at all.
        if (m.f.shard.raft_node.log.lastIndex() == before) {
            dropped += 1;
        } else try testing.expectEqualStrings(at_once, try m.state(&buf));
        m.settle();
        try testing.expectEqualStrings(want, try m.state(&buf));
        if (!m.fail.failed) break;
    }
    // The copy, the definition and the step's own: not a sweep of one or two.
    try testing.expect(dropped > 20);
}

test "workflow memory: whichever allocation of a decision fails, nothing wrong is logged and the next try logs what memory would have" {
    for ([_]bool{ true, false }) |in_place| {
        for (0..4) |phase| try sweepMemory(MemoryFixture.DEF, phase, in_place);
    }
}

test "workflow memory: whichever allocation fails as a plan, a child or a child's end is decided, the next try logs what memory would have" {
    for ([_]bool{ true, false }) |in_place| {
        for (0..3) |phase| try sweepMemory(MemoryFixture.CALLS, phase, in_place);
    }
}

test "workflow memory: whichever allocation fails as a missing action is asked for again, it is asked once" {
    const def =
        \\{"kind":"Workflow","name":"m","version":"1.0.0","start":{"run":"@actions/gone","transitions":{"success":"flo.Completed"}}}
    ;
    var forgot: usize = 0;
    for ([_]bool{ true, false }) |in_place| {
        var nth: usize = 0;
        while (true) : (nth += 1) {
            var m: MemoryFixture = undefined;
            try m.init(def);
            defer m.deinit();
            m.fail.in_place = in_place;
            m.f.actions.missing_action_wait_ms = 3_600_000;
            // A call's record is stamped by the wall clock: its first retry
            // is due 5 s on, and the next not for 10 s after that.
            m.f.handler.test_now_ms = @import("stdx").time.milliTimestamp();
            m.tick();
            m.pass(6_500);
            const before = m.f.shard.raft_node.log.lastIndex();
            m.fail.skip = nth;
            m.fail.fail_next = true;
            m.tick();
            m.fail.fail_next = false;
            // The retry logged, and the step that would say so dropped.
            var said = false;
            for (m.f.handler.inspect(MemoryFixture.KEY).?.history.items) |e| said = said or std.mem.eql(u8, e.event_type_owned, "action_call_retry");
            if (retriesSince(&m.f.shard, before) == 1 and !said) forgot += 1;
            for (0..3) |_| {
                m.pass(1_000);
                m.tick();
            }
            try testing.expectEqual(@as(usize, 1), retriesSince(&m.f.shard, before));
            const run = m.f.handler.inspect(MemoryFixture.KEY).?;
            try testing.expectEqual(WorkflowHandler.RunStatus.waiting, run.status);
            var noted: usize = 0;
            for (run.history.items) |e| noted += @intFromBool(std.mem.eql(u8, e.event_type_owned, "action_not_registered"));
            try testing.expectEqual(@as(usize, 1), noted);
            if (!m.fail.failed) break;
        }
    }
    try testing.expect(forgot > 0);
}

test "workflow memory: an allocator that never grows or shrinks in place drops no decision" {
    var want_buf: [4096]u8 = undefined;
    var want: []const u8 = "";
    for ([_]bool{ true, false }) |in_place| {
        var m: MemoryFixture = undefined;
        try m.init(MemoryFixture.DEF);
        defer m.deinit();
        m.fail.in_place = in_place;
        m.upTo(3);
        m.tick();
        try testing.expectEqual(@as(u64, 0), m.f.handler.pass_failures);
        var buf: [4096]u8 = undefined;
        if (in_place) want = try m.state(&want_buf) else try testing.expectEqualStrings(want, try m.state(&buf));
    }
    try testing.expect(std.mem.startsWith(u8, want, "completed"));
}

test "workflow memory: no one allocation of these decisions is over 16 MiB, whatever the shape of their input, so one that fails is memory running short" {
    // What takes the most memory for its text once parsed: the most values,
    // and the most small lists and objects, each with a buffer of its own.
    // At the longest a run may have, the call is more than an entry holds:
    // that step fails, but only after its input was read.
    const Case = struct { open: []const u8 = "", close: u8 = ' ', deep: usize = 0, size: usize = ae.MAX_INPUT, called: bool = false };
    // The mapping's object and the list around each element nest them too.
    const deepest = @import("../util/json_depth.zig").MAX_DEPTH - 2;
    var text: std.ArrayListUnmanaged(u8) = .empty;
    defer text.deinit(testing.allocator);
    for ([_]Case{
        .{ .size = 56_003, .called = true },
        .{},
        .{ .open = "[", .close = ']', .deep = 1 },
        .{ .open = "{\"\":", .close = '}', .deep = 1 },
        .{ .open = "[", .close = ']', .deep = deepest },
        .{ .open = "{\"\":", .close = '}', .deep = deepest },
    }) |c| {
        text.clearRetainingCapacity();
        try text.append(testing.allocator, '[');
        const each = c.deep * (c.open.len + 1) + 1;
        while (text.items.len + each + 2 <= c.size) {
            if (text.items.len > 1) try text.append(testing.allocator, ',');
            for (0..c.deep) |_| try text.appendSlice(testing.allocator, c.open);
            try text.append(testing.allocator, '1');
            try text.appendNTimes(testing.allocator, c.close, c.deep);
        }
        try text.append(testing.allocator, ']');

        var m: MemoryFixture = undefined;
        try m.init(MemoryFixture.DEF);
        defer m.deinit();
        const key = testKey(.default, "big");
        createTestRunWithInput(&m.f.handler, key, "big", "m", text.items);
        m.fail.largest = 0;
        m.tick();
        errdefer std.debug.print("\"{s}\" {d} deep, {d} bytes: {d}\n", .{ c.open, c.deep, text.items.len, m.fail.largest });
        try testing.expectEqual(@as(u64, 0), m.f.handler.pass_failures);
        try testing.expectEqual(c.called, m.f.pending(key) != null);
        try testing.expect(m.fail.largest > text.items.len);
        try testing.expect(m.fail.largest <= 16 * 1024 * 1024);
        if (!c.called) try testing.expectEqual(WorkflowHandler.RunStatus.failed, m.f.handler.inspect(key).?.status);
    }
}

test "workflow memory: 130 waits neither end a run nor count as its pace, and cost one try each" {
    var m: MemoryFixture = undefined;
    try m.init(MemoryFixture.DEF);
    defer m.deinit();
    const h = &m.f.handler;
    // Its pace had put it off first.
    h.notePaced(MemoryFixture.KEY, h.nowMs() + 10);
    try testing.expect(h.paced_runs.get(MemoryFixture.KEY).?.first_seen_ms != null);
    m.pass(10);
    // Its copy, with its input, is all that fails.
    m.fail.fail_over = 4096;
    const before = m.f.shard.raft_node.log.lastIndex();
    const taken = h.taken;
    var waited: i64 = 0;
    for (0..130) |i| {
        m.tick();
        // Again at once: it isn't tried before its time.
        m.tick();
        const e = h.paced_runs.get(MemoryFixture.KEY).?;
        try testing.expectEqual(@as(?i64, null), e.first_seen_ms);
        const wait = e.due_ms - h.nowMs();
        try testing.expectEqual(@min(@as(i64, 1_000) << @intCast(@min(i, 5)), 30_000), wait);
        waited += wait;
        m.pass(wait);
    }
    try testing.expect(waited > 2 * pacing.SPIN_MS);
    try testing.expectEqual(taken + 130, h.taken);
    try testing.expectEqual(before, m.f.shard.raft_node.log.lastIndex());
    m.fail.fail_over = std.math.maxInt(usize);
    m.tick();
    const run = h.inspect(MemoryFixture.KEY).?;
    try testing.expect(m.f.pending(MemoryFixture.KEY) != null);
    try testing.expectEqual(@as(u64, 1), run.steps_taken);
    for (run.history.items) |e| try testing.expect(!std.mem.eql(u8, e.event_type_owned, "steps_paced"));
    // Its step logged, the next lack of memory starts at 1 s.
    try testing.expectEqual(@as(usize, 0), h.paced_runs.count());
}

test "workflow memory: a run woken while it waits isn't copied or queued again, and its pace counts from after the wait" {
    var m: MemoryFixture = undefined;
    try m.init(MemoryFixture.DEF);
    defer m.deinit();
    const h = &m.f.handler;
    const key = MemoryFixture.KEY;
    const due = h.waitForMemory(key);
    try testing.expectEqual(@as(usize, 1), h.memoryWaiting());
    const taken = h.taken;
    // As a signal's apply does, then as a walk does.
    h.indexToStep(key);
    m.tick();
    h.rewatch = true;
    m.pass(999);
    WalkClock.ms += 1;
    m.tick();
    try testing.expect(!h.rewatch);
    try testing.expectEqual(taken, h.taken);
    try testing.expect(!h.to_step.contains(key));
    try testing.expectEqual(@as(usize, 1), h.paced.count());
    try testing.expectEqual(due, h.paced_runs.get(key).?.due_ms);
    // Put off for its pace next: from now, or a child on its parent's empty
    // bucket would refill from nothing and never run.
    h.notePaced(key, h.nowMs() + 63);
    try testing.expectEqual(@as(?i64, h.nowMs()), h.paced_runs.get(key).?.first_seen_ms);
}

test "workflow memory: a wait that can't be kept takes the run out of its index, and the walk brings it back" {
    for (0..5) |nth| {
        var m: MemoryFixture = undefined;
        try m.init(MemoryFixture.DEF);
        defer m.deinit();
        const h = &m.f.handler;
        m.fail.skip = nth;
        m.fail.fail_next = true;
        _ = h.waitForMemory(MemoryFixture.KEY);
        m.fail.fail_next = false;
        try testing.expect(!h.to_step.contains(MemoryFixture.KEY));
        try testing.expectEqual(m.fail.failed, h.rewatch);
        try testing.expectEqual(!m.fail.failed, h.paced_runs.get(MemoryFixture.KEY) != null);
        m.pass(1_000);
        m.tick();
        try testing.expect(m.f.pending(MemoryFixture.KEY) != null);
        if (!m.fail.failed) return;
    }
    return error.TestUnexpectedResult;
}

test "workflow memory: a run whose wait is over is stepped, whichever allocation of taking it back fails" {
    for ([_]bool{ false, true }) |on_timer| {
        for (0..5) |nth| {
            var m: MemoryFixture = undefined;
            try m.init(MemoryFixture.DEF);
            defer m.deinit();
            const h = &m.f.handler;
            if (on_timer) {
                m.upTo(1);
                m.tick();
                m.pass(5_000);
                h.clearPaced();
                while (h.timers.pop()) |t| h.allocator.free(t.ns_key);
            }
            const before = m.f.shard.raft_node.log.lastIndex();
            _ = h.waitForMemory(MemoryFixture.KEY);
            m.pass(1_000);
            m.fail.skip = nth;
            m.fail.fail_next = true;
            try testing.expectEqual(@as(usize, 1), h.popPaced(&m.f.shard));
            m.fail.fail_next = false;
            try testing.expectEqual(m.fail.failed, h.rewatch);
            m.pass(1_000);
            m.tick();
            try testing.expect(m.f.shard.raft_node.log.lastIndex() > before);
            try testing.expect(m.f.pending(MemoryFixture.KEY) != null);
            if (!m.fail.failed) break;
        } else return error.TestUnexpectedResult;
    }
}

test "workflow memory: a child on its parent's empty bucket runs after a wait for memory" {
    var f: PacingFixture = undefined;
    try f.init(test_parent_json, "par-wf");
    defer f.deinit();
    registerTestAction(&f.shard, "step-a");
    createTestDef(&f.handler, testKey(.default, "kid-wf"), "kid-wf", test_kid_json);
    const key = testKey(.default, "par");
    createTestRun(&f.handler, key, "par", "par-wf");
    // The parent's last lap: its child starts with none.
    const run = f.handler.takeRun(&f.shard, key).?;
    run.pace = .{ .tokens_milli = pacing.LAP, .at_ms = f.handler.nowMs() };
    f.handler.advanceWorkflow(&f.shard, key);
    try testing.expectEqual(WorkflowHandler.Committed.logged, f.handler.commitRun(&f.shard, key));
    settleTest(&f.shard);
    f.handler.checkPendingActions(&f.shard);
    settleTest(&f.shard);
    var kb: [KEY_PREFIX + 64]u8 = undefined;
    const kid = writeKey(&kb, .default, f.pending(key).?);
    _ = f.handler.waitForMemory(kid);
    f.handler.test_now_ms.? += 1_000;
    _ = f.handler.popPaced(&f.shard);
    f.handler.advanceStartedRuns(&f.shard);
    settleTest(&f.shard);
    // Its pace puts it off, once: that starts its refill.
    try testing.expect(f.pending(kid) == null);
    const due = f.handler.paced_runs.get(kid).?.due_ms;
    try testing.expect(due > f.handler.nowMs());
    f.handler.test_now_ms = due;
    _ = f.handler.popPaced(&f.shard);
    f.handler.advanceStartedRuns(&f.shard);
    settleTest(&f.shard);
    try testing.expect(f.pending(kid) != null);
}

test "workflow leader caches: walks for what was lost rest 1 s, those of the runs longer while they fail, and a new term's doesn't" {
    var m: MemoryFixture = undefined;
    try m.init(MemoryFixture.DEF);
    defer m.deinit();
    const h = &m.f.handler;
    const key = MemoryFixture.KEY;
    // Clean ones, each followed by a loss: 1 s apart all the same.
    for (0..3) |_| {
        h.rewatch = true;
        WalkClock.ms += 999;
        m.lead();
        try testing.expect(h.rewatch);
        WalkClock.ms += 1;
        m.lead();
        try testing.expect(!h.rewatch);
    }
    // Ones that lose the run again.
    h.unindexToStep(key);
    h.rewatch = true;
    m.fail.all = true;
    WalkClock.ms += 1_000;
    for ([_]i64{ 1_000, 2_000, 4_000, 8_000, 16_000, 30_000, 30_000 }) |rest| {
        m.lead();
        try testing.expect(h.rewatch);
        try testing.expectEqual(rest, h.runs_walk_at_ms - h.triggerNowMs());
        WalkClock.ms += @intCast(rest - 1);
        const at = h.runs_walk_at_ms;
        m.lead();
        try testing.expectEqual(at, h.runs_walk_at_ms);
        WalkClock.ms += 1;
    }
    m.lead();
    m.fail.all = false;
    h.leadCaches(m.f.shard.raft_node.current_term + 1);
    try testing.expect(h.to_step.contains(key));
    try testing.expect(!h.rewatch);
}

test "workflow leader caches: definitions that keep failing don't hold up lost runs, and what they replaced starts nothing" {
    // Its input is what can't be kept.
    const def = "{\"kind\":\"Workflow\",\"name\":\"m\",\"version\":\"1.0.0\",\"trigger\":{\"stream\":\"events\"},\"start\":{\"wait_for_signal\":{\"type\":\"never\"},\"transitions\":{\"success\":\"flo.Completed\"}},\"output\":\"" ++ @as([512]u8, @splat('o')) ++ "\"}";
    var m: MemoryFixture = undefined;
    try m.init(def);
    defer m.deinit();
    const h = &m.f.handler;
    const def_key = testKey(.default, "m");
    // As if built from an earlier create, with a page asked for.
    h.producers_built.getPtr(def_key).?.* +%= 1;
    h.stream_triggers.getPtr(def_key).?.next_read_seq = 7;
    h.producers_lost = true;
    m.fail.fail_over = 500;
    for (0..3) |_| {
        h.unindexToStep(MemoryFixture.KEY);
        h.rewatch = true;
        WalkClock.ms += 1_000;
        m.lead();
        try testing.expect(m.fail.failed);
        try testing.expect(h.producers_lost);
        try testing.expect(h.to_step.contains(MemoryFixture.KEY));
        try testing.expect(!h.stream_triggers.contains(def_key));
    }
    m.fail.fail_over = std.math.maxInt(usize);
    WalkClock.ms += 1_000;
    m.lead();
    try testing.expect(!h.producers_lost);
    // Built again, it takes no page its earlier self asked for.
    try testing.expectEqual(@as(u64, 7), h.stream_triggers.getPtr(def_key).?.next_read_seq);
}

test "workflow leader caches: a redefinition that pauses its schedule stops the old one" {
    var handler = WorkflowHandler.init(testing.allocator);
    defer handler.deinit();
    try createTestScheduled(&handler, "wf");
    const key = testKey(.default, "wf");
    handler.syncProducers(key);
    try testing.expect(handler.schedules.contains(key));
    try handler.registerSchedule(.default, "wf", .{ .interval_ms = 1000, .paused = true }, 0);
    try testing.expect(!handler.schedules.contains(key));
    // Nor may one the validator should have refused leave it firing.
    for ([_]definition.ScheduleDef{ .{ .cron_expr = "not a cron" }, .{ .interval_ms = 0 }, .{} }) |bad| {
        try handler.registerSchedule(.default, "wf", .{ .interval_ms = 1000 }, 0);
        try testing.expect(handler.schedules.contains(key));
        try handler.registerSchedule(.default, "wf", bad, 0);
        try testing.expect(!handler.schedules.contains(key));
    }
}

test "workflow leader caches: a timer that comes due while the runs are walked fires once, before the walk is over" {
    var m: MemoryFixture = undefined;
    try m.init(MemoryFixture.DEF);
    defer m.deinit();
    const h = &m.f.handler;
    const key = MemoryFixture.KEY;
    noQuotaForTest(&m.f.shard.defaultPartition().store);
    testSetWait(h, &m.f.shard, key, .{ .signal = "go", .to = "last", .due = h.nowMs() + 1_500 });
    // Its key is in the walk's second chunk of three.
    var nb: [16]u8 = undefined;
    for (0..1_500) |i| {
        try createTestRunAt(h, try std.fmt.bufPrint(&nb, "a{d}", .{i}), "m", 0, .running);
        try createTestRunAt(h, try std.fmt.bufPrint(&nb, "s{d}", .{i}), "m", 0, .running);
    }
    m.pass(1_000);
    h.rewatch = true;
    m.lead();
    try testing.expect(h.walking());
    try testing.expectEqual(@as(usize, 0), h.timers.count());
    // Due now, and not armed yet.
    m.pass(500);
    var walks_over: usize = 0;
    for (0..3) |i| {
        h.checkPendingActions(&m.f.shard);
        settleTest(&m.f.shard);
        try testing.expectEqual(i > 0, m.f.pending(key) != null);
        m.lead();
        walks_over += @intFromBool(!h.walking());
    }
    try testing.expect(walks_over > 0);
    h.checkPendingActions(&m.f.shard);
    settleTest(&m.f.shard);
    try testing.expectEqual(@as(usize, 0), h.timers.count());
    var fired: usize = 0;
    for (h.inspect(key).?.history.items) |e| fired += @intFromBool(std.mem.eql(u8, e.event_type_owned, "signal_timeout"));
    try testing.expectEqual(@as(usize, 1), fired);
}

test "workflow leader caches: a walk ends with no memory at all, and many walks leave one timer a run" {
    var m: MemoryFixture = undefined;
    try m.init(MemoryFixture.DEF);
    defer m.deinit();
    const h = &m.f.handler;
    noQuotaForTest(&m.f.shard.defaultPartition().store);
    var nb: [16]u8 = undefined;
    for (0..2 * WorkflowHandler.RUNS_PER_TICK) |i| try createTestRunAt(h, try std.fmt.bufPrint(&nb, "x{d}", .{i}), "m", 0, .running);
    h.rewatch = true;
    m.fail.all = true;
    WalkClock.ms += 1_000;
    for (0..3) |_| {
        m.lead();
        if (!h.walking()) break;
    } else return error.TestUnexpectedResult;
    m.fail.all = false;

    testSetWait(h, &m.f.shard, MemoryFixture.KEY, .{ .signal = "go", .due = h.nowMs() + 3_600_000 });
    for (0..10) |_| {
        h.rewatch = true;
        WalkClock.ms += 30_000;
        for (0..3) |_| m.lead();
        try testing.expect(!h.walking());
        try testing.expectEqual(@as(usize, 1), h.timers.count());
    }
}

test "step executor: a call its action's shard holds over its memory share waits, says so once, and starts once memory frees" {
    const settings = @import("../settings/machine.zig");
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    registerTestAction(&shard, "step-a");
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    createTestRun(&handler, testKey(.default, "run-m"), "run-m", "test-wf");
    // The shard has no room for a run.
    try settings.bindForTest(&shard.defaultPartition().store, 1);
    handler.advanceWorkflow(&shard, testKey(.default, "run-m"));
    settleTest(&shard);
    handler.checkPendingActions(&shard);
    settleTest(&shard);
    const run = handler.takeRun(&shard, testKey(.default, "run-m")).?;
    const rid = run.pending_action_run_id_owned.?;
    const c = WorkflowHandler.callOf(&shard, run, rid).?;
    try testing.expectEqual(calls_mod.State.over_budget, c.state);
    try testing.expect(std.mem.indexOf(u8, c.outcome, "would pass its share") != null);
    // Held, not failed, and not taken for a missing action.
    try testing.expectEqual(WorkflowHandler.RunStatus.waiting, run.status);
    var held: usize = 0;
    for (handler.inspect(testKey(.default, "run-m")).?.history.items) |evt| {
        try testing.expect(!std.mem.eql(u8, evt.event_type_owned, "action_not_registered"));
        if (std.mem.eql(u8, evt.event_type_owned, "call_held_over_budget")) held += 1;
    }
    try testing.expectEqual(@as(usize, 1), held);
    // Memory frees: asked again, it starts.
    try settings.bindForTest(&shard.defaultPartition().store, 1 << 40);
    _ = handler.retryCall(&shard, run, rid, c, @import("stdx").time.milliTimestamp());
    _ = handler.commitRun(&shard, testKey(.default, "run-m"));
    settleTest(&shard);
    const again = handler.takeRun(&shard, testKey(.default, "run-m")).?;
    try testing.expectEqual(calls_mod.State.started, WorkflowHandler.callOf(&shard, again, again.pending_action_run_id_owned.?).?.state);
    // The ask again added nothing to history.
    held = 0;
    _ = handler.commitRun(&shard, testKey(.default, "run-m"));
    settleTest(&shard);
    for (handler.inspect(testKey(.default, "run-m")).?.history.items) |evt| {
        try testing.expect(!std.mem.eql(u8, evt.event_type_owned, "action_call_retry"));
        if (std.mem.eql(u8, evt.event_type_owned, "call_held_over_budget")) held += 1;
    }
    try testing.expectEqual(@as(usize, 1), held);
}

test "a child its shard holds over its memory share is waited for, though its step can't wait, and starts once memory frees" {
    const settings = @import("../settings/machine.zig");
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    registerTestAction(&shard, "step-a");
    createTestDef(&handler, testKey(.default, "par-wf"), "par-wf", test_parent_json);
    createTestDef(&handler, testKey(.default, "kid-wf"), "kid-wf", test_kid_json);
    createTestRun(&handler, testKey(.default, "par"), "par", "par-wf");
    try settings.bindForTest(&shard.defaultPartition().store, 1);
    handler.advanceWorkflow(&shard, testKey(.default, "par"));
    settleTest(&shard);
    startTestChildren(&handler, &shard);
    const run = handler.takeRun(&shard, testKey(.default, "par")).?;
    var kb: [ae.MAX_RUN_ID]u8 = undefined;
    const kid_id = kb[0..run.pending_action_run_id_owned.?.len];
    @memcpy(kid_id, run.pending_action_run_id_owned.?);
    const c = WorkflowHandler.callOf(&shard, run, kid_id).?;
    try testing.expectEqual(ae.CallKind.workflow, c.kind);
    try testing.expect(!c.can_wait);
    try testing.expectEqual(calls_mod.State.over_budget, c.state);
    try testing.expectEqual(WorkflowHandler.RunStatus.waiting, run.status);
    try testing.expect(children_mod.parentOf(.{ .store = &shard.defaultPartition().store }, .default, kid_id) == null);
    var held: usize = 0;
    for (handler.inspect(testKey(.default, "par")).?.history.items) |evt| {
        if (std.mem.eql(u8, evt.event_type_owned, "call_held_over_budget")) held += 1;
    }
    try testing.expectEqual(@as(usize, 1), held);
    // Memory frees: asked again, the child starts.
    try settings.bindForTest(&shard.defaultPartition().store, 1 << 40);
    _ = handler.retryCall(&shard, run, kid_id, c, @import("stdx").time.milliTimestamp());
    try testing.expectEqual(WorkflowHandler.Committed.logged, handler.commitRun(&shard, testKey(.default, "par")));
    settleTest(&shard);
    startTestChildren(&handler, &shard);
    const again = handler.inspect(testKey(.default, "par")).?.*;
    try testing.expectEqual(WorkflowHandler.RunStatus.waiting, again.status);
    try testing.expectEqual(calls_mod.State.started, WorkflowHandler.callOf(&shard, &again, kid_id).?.state);
}

test "step executor: a call that can't wait, held over its action's shard's memory share, fails at once saying why" {
    const settings = @import("../settings/machine.zig");
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    registerTestAction(&shard, "stripe");
    registerTestAction(&shard, "paypal");
    // Each executor's call can't wait: the other could run.
    createTestDef(&handler, testKey(.default, "plan-wf"), "plan-wf", test_plan_exhaust_workflow_json);
    createTestRun(&handler, testKey(.default, "run-c"), "run-c", "plan-wf");
    try settings.bindForTest(&shard.defaultPartition().store, 1);
    handler.advanceWorkflow(&shard, testKey(.default, "run-c"));
    settleTest(&shard);
    handler.checkPendingActions(&shard);
    settleTest(&shard);
    const run = handler.inspect(testKey(.default, "run-c")).?;
    var refused = false;
    for (run.history.items) |evt| {
        try testing.expect(!std.mem.eql(u8, evt.event_type_owned, "action_not_found"));
        try testing.expect(!std.mem.eql(u8, evt.event_type_owned, "call_held_over_budget"));
        if (std.mem.eql(u8, evt.event_type_owned, "action_refused") and std.mem.indexOf(u8, evt.detail_owned, "would pass its share") != null) refused = true;
    }
    try testing.expect(refused);
}

test "step executor: a call that can't wait, held at its callee's namespace's quota, waits anyway, says so once, and starts once there is room" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    registerTestAction(&shard, "stripe");
    registerTestAction(&shard, "paypal");
    // Each executor's call can't wait: held for memory it would fail.
    createTestDef(&handler, testKey(.default, "plan-wf"), "plan-wf", test_plan_exhaust_workflow_json);
    createTestRun(&handler, testKey(.default, "run-q"), "run-q", "plan-wf");
    // The namespace's usage is a byte under its part: its own steps go on,
    // but no call's reserve fits.
    try hq.setForTest(&shard.defaultPartition().store, .default, 1 << 30, (1 << 30) - 1);
    handler.advanceWorkflow(&shard, testKey(.default, "run-q"));
    settleTest(&shard);
    handler.checkPendingActions(&shard);
    settleTest(&shard);
    const run = handler.takeRun(&shard, testKey(.default, "run-q")).?;
    const rid = run.pending_action_run_id_owned.?;
    const c = WorkflowHandler.callOf(&shard, run, rid).?;
    try testing.expectEqual(calls_mod.State.over_quota, c.state);
    try testing.expect(std.mem.startsWith(u8, c.outcome, "limit: ns 1 history "));
    try testing.expectEqual(WorkflowHandler.RunStatus.waiting, run.status);
    var held: usize = 0;
    for (handler.inspect(testKey(.default, "run-q")).?.history.items) |evt| {
        try testing.expect(!std.mem.eql(u8, evt.event_type_owned, "action_refused"));
        if (std.mem.eql(u8, evt.event_type_owned, "call_held_over_quota")) held += 1;
    }
    try testing.expectEqual(@as(usize, 1), held);
    // Asked again and refused, past where memory's backoff stops at a
    // minute: both sites that wait on it wait the quota's, longer.
    var cur = run;
    var at = c;
    var tries: usize = 0;
    while (at.attempts < 6) : (tries += 1) {
        try testing.expect(tries < 16);
        _ = handler.retryCall(&shard, cur, cur.pending_action_run_id_owned.?, at, @import("stdx").time.milliTimestamp());
        _ = handler.commitRun(&shard, testKey(.default, "run-q"));
        settleTest(&shard);
        cur = handler.takeRun(&shard, testKey(.default, "run-q")).?;
        at = WorkflowHandler.callOf(&shard, cur, cur.pending_action_run_id_owned.?).?;
        try testing.expectEqual(calls_mod.State.over_quota, at.state);
    }
    const wait_ms = WorkflowHandler.heldRetryMs(at.state, at.attempts);
    try testing.expect(wait_ms > WorkflowHandler.CALL_RETRY_MAX_MS);
    const last_ms: i64 = @intCast(at.last_ns / std.time.ns_per_ms);
    // Past memory's longest wait and short of the quota's: neither site asks.
    const between = last_ms + @as(i64, @intCast(WorkflowHandler.CALL_RETRY_MAX_MS)) + 1_000;
    cur.call_retry_at_ms = 0;
    const before_log = shard.raft_node.log.lastIndex();
    try testing.expect(!handler.callSettled(&shard, cur, cur.pending_action_run_id_owned.?, between));
    try testing.expectEqual(before_log, shard.raft_node.log.lastIndex());
    _ = handler.commitRun(&shard, testKey(.default, "run-q"));
    switch (handler.callWork(&shard, testKey(.default, "run-q"), between)) {
        .later => |due| try testing.expect(due >= last_ms + @as(i64, @intCast(wait_ms)) - 1),
        else => return error.TestUnexpectedResult,
    }
    settleTest(&shard);
    const run2 = handler.takeRun(&shard, testKey(.default, "run-q")).?;
    // Room again: asked again, it starts.
    try hq.setForTest(&shard.defaultPartition().store, .default, 1 << 30, 0);
    const rid2 = run2.pending_action_run_id_owned.?;
    _ = handler.retryCall(&shard, run2, rid2, WorkflowHandler.callOf(&shard, run2, rid2).?, @import("stdx").time.milliTimestamp());
    _ = handler.commitRun(&shard, testKey(.default, "run-q"));
    settleTest(&shard);
    const again = handler.takeRun(&shard, testKey(.default, "run-q")).?;
    try testing.expectEqual(calls_mod.State.started, WorkflowHandler.callOf(&shard, again, again.pending_action_run_id_owned.?).?.state);
    _ = handler.commitRun(&shard, testKey(.default, "run-q"));
}

/// One shard with a workflow whose call is refused for room until a test
/// makes some, and a clock the test moves to whatever the run waits for.
const RoomTest = struct {
    handler: WorkflowHandler = undefined,
    actions: ActionsHandler = undefined,
    shard: Shard = undefined,
    registry: metrics_registry.MetricsRegistry = undefined,
    now: i64 = 0,
    idle: usize = 0,
    passes: usize = 0,

    const KEY = testKey(.default, "run-r");

    fn init(t: *RoomTest, def: []const u8) !void {
        t.handler = WorkflowHandler.init(testing.allocator);
        t.actions = ActionsHandler.init(testing.allocator);
        t.shard = try createTestShard(&t.actions);
        t.registry = .init(testing.allocator);
        t.shard.metrics_registry = &t.registry;
        t.handler.store = &t.shard.defaultPartition().store;
        t.handler.history = t.shard.stream_handler;
        t.shard.workflow_handler = &t.handler;
        t.now = @import("stdx").time.milliTimestamp();
        // Entries are stamped by the test's clock too.
        t.shard.raft_node.wall_clock = .{ .ctx = t, .now_ns = stampNs };
        for ([_][]const u8{ "step-a", "step-b" }) |a| registerTestAction(&t.shard, a);
        createTestDef(&t.handler, testKey(.default, "kid-wf"), "kid-wf", test_kid_json);
        createTestDef(&t.handler, testKey(.default, "room-wf"), "room-wf", def);
        createTestRun(&t.handler, KEY, "run-r", "room-wf");
        try @import("../settings/machine.zig").bindForTest(&t.shard.defaultPartition().store, 1 << 30);
        try t.full(true);
    }

    fn stampNs(ctx: ?*anyopaque) u64 {
        const t: *RoomTest = @ptrCast(@alignCast(ctx.?));
        return @as(u64, @intCast(t.now)) * std.time.ns_per_ms;
    }

    fn deinit(t: *RoomTest) void {
        destroyTestShard(&t.shard);
        t.actions.deinit();
        t.handler.deinit();
        t.registry.deinit();
    }

    /// The namespace's runs at their limit, or holding nothing else.
    fn full(t: *RoomTest, on: bool) !void {
        const store = &t.shard.defaultPartition().store;
        try run_share.setForTest(store, .default, if (on) run_share.limits(.{ .store = store }).?.limit else 0);
    }

    fn begin(t: *RoomTest) void {
        t.handler.advanceWorkflow(&t.shard, KEY);
        t.answer();
    }

    /// What was asked is answered: a child's start by its leader, too.
    fn answer(t: *RoomTest) void {
        t.handler.test_now_ms = t.now;
        settleTest(&t.shard);
        for (0..2) |_| {
            _ = t.handler.popPaced(&t.shard);
            t.handler.checkPendingActionsAt(&t.shard, t.now);
            settleTest(&t.shard);
        }
    }

    /// The clock at what the run's call waits for next, and a pass then.
    fn next(t: *RoomTest) !void {
        t.passes += 1;
        if (t.passes > 400) return error.WaitsForEver;
        // A lap its pace puts off waits for that first.
        if (t.handler.paced.peek()) |p| t.now = @max(t.now, p.at_ms);
        switch (t.handler.callWork(&t.shard, KEY, t.now)) {
            .later => |due| {
                try testing.expect(due > t.now);
                // A ms early, nothing is logged.
                const last = t.shard.raft_node.log.lastIndex();
                t.handler.checkPendingActionsAt(&t.shard, due - 1);
                try testing.expectEqual(last, t.shard.raft_node.log.lastIndex());
                t.now = due;
            },
            .step => {},
            // Its start's answer is on its way, a pass or two off: never
            // for good.
            .none => {
                t.idle += 1;
                if (t.idle > 8) return error.WaitsOnNothing;
                return t.answer();
            },
        }
        t.idle = 0;
        t.answer();
    }

    /// Passes until the run ends, at most `most`: how many it took.
    fn toEnd(t: *RoomTest, most: usize) !usize {
        for (0..most) |i| {
            if (t.status().isTerminal()) return i;
            try t.next();
        }
        return error.NeverEnded;
    }

    fn status(t: *RoomTest) WorkflowHandler.RunStatus {
        // Its record alone: `inspect` reads the whole history.
        return WorkflowHandler.appliedStatus(t.handler.appliedRun(KEY).?);
    }

    fn call(t: *RoomTest) ?calls_mod.Call.Value {
        const rec = t.handler.appliedRun(KEY).?;
        return calls_mod.callOf(t.handler.defsRead(), .default, calls_mod.callerSlot(.default, rec.workflow), rec.wait_on);
    }

    fn waited(t: *RoomTest) !u32 {
        return (try progress_mod.Progress.decode(t.handler.appliedRun(KEY).?.progress)).room_waited_ms;
    }

    /// How many events named `event`, whose detail has `part`.
    fn events(t: *RoomTest, event: []const u8, part: []const u8) usize {
        var n: usize = 0;
        for (t.handler.inspect(KEY).?.history.items) |evt| {
            if (std.mem.eql(u8, evt.event_type_owned, event) and std.mem.indexOf(u8, evt.detail_owned, part) != null) n += 1;
        }
        return n;
    }
};

/// A room test's workflow: `start`'s run target and retries.
fn roomDef(comptime run: []const u8, comptime retries: []const u8) []const u8 {
    return "{\"kind\":\"Workflow\",\"name\":\"room-wf\",\"version\":\"1.0.0\",\"start\":{\"run\":\"" ++ run ++ "\",\"retry\":{\"max_attempts\":" ++ retries ++
        "},\"transitions\":{\"success\":\"flo.Completed\",\"failure\":\"flo.Failed\"}}}";
}

test "a step's wait for room: its call refused until its time is spent, a child's or an action's, the step fails saying so, having asked all along and once at the end" {
    inline for (.{ .{ "@workflow/kid-wf", "child_refused" }, .{ "@actions/step-a", "action_refused" } }) |c| {
        var t: RoomTest = .{};
        try t.init(roomDef(c[0], "0"));
        defer t.deinit();
        const began = t.now;
        t.begin();
        try testing.expectEqual(calls_mod.State.over_quota, t.call().?.state);
        const deadline = WorkflowHandler.roomDeadlineMs("run-r");
        try testing.expect(deadline >= WorkflowHandler.ROOM_WAIT_MS and deadline < WorkflowHandler.ROOM_WAIT_MS + WorkflowHandler.ROOM_SPREAD_MS);
        var last: u32 = 0;
        while (try t.waited() < deadline) {
            try testing.expectEqual(WorkflowHandler.RunStatus.waiting, t.status());
            try t.next();
            if (t.status().isTerminal()) break;
            try testing.expect(try t.waited() >= last);
            last = try t.waited();
        }
        _ = try t.toEnd(3);
        try testing.expectEqual(WorkflowHandler.RunStatus.failed, t.status());
        // 5, 10, 20 .. 320 s, then what was left of it: eight asks.
        try testing.expect(t.now - began >= 320_000);
        var wb: [64]u8 = undefined;
        try testing.expectEqual(@as(usize, 1), t.events(c[1], try std.fmt.bufPrint(&wb, "; waited {d} s for room", .{deadline / 1000})));
        try testing.expectEqual(@as(usize, 1), t.events(c[1], "bytes of runs"));
        try testing.expectEqual(@as(usize, 1), t.events("call_held_over_quota", ""));
    }
}

test "a step's wait for room: room made just before the end is found by the last ask" {
    inline for (.{ "@workflow/kid-wf", "@actions/step-a" }) |run| {
        var t: RoomTest = .{};
        try t.init(roomDef(run, "0"));
        defer t.deinit();
        t.begin();
        const deadline = WorkflowHandler.roomDeadlineMs("run-r");
        while (deadline - try t.waited() > WorkflowHandler.quotaRetryMs(t.call().?.attempts)) try t.next();
        try t.full(false);
        try t.next();
        try testing.expectEqual(calls_mod.State.started, t.call().?.state);
        try testing.expectEqual(WorkflowHandler.RunStatus.waiting, t.status());
    }
}

test "a step's wait for room: its retries share one clock, each asking once when it is spent, no sooner than 100 ms after the refusal" {
    var t: RoomTest = .{};
    try t.init(roomDef("@workflow/kid-wf", "3"));
    defer t.deinit();
    t.begin();
    const deadline = WorkflowHandler.roomDeadlineMs("run-r");
    while (try t.waited() < deadline) try t.next();
    // The three retries left: each call is asked once, then given up.
    for (0..20) |_| {
        if (t.status().isTerminal()) break;
        try testing.expectEqual(deadline, try t.waited());
        const c = t.call().?;
        const refused_ms = WorkflowHandler.ceilMs(c.last_ns);
        if (t.events("step_retry", "") > 0) try testing.expectEqual(@as(u32, 1), c.attempts);
        const wait = WorkflowHandler.roomWait(c, deadline, 0, "run-r");
        try testing.expect(wait.spent and wait.due_ms >= refused_ms + 99);
        try t.next();
    }
    try testing.expectEqual(WorkflowHandler.RunStatus.failed, t.status());
    try testing.expectEqual(@as(usize, 3), t.events("step_retry", ""));
    try testing.expectEqual(@as(usize, 4), t.events("child_refused", "for room"));
}

test "a step's wait for room: the most tries one step may make past its time, at the lowest pace, are none of them put off or counted as spinning" {
    const tries = plan_types.MAX_PLAN_EXECUTORS * (plan_types.MAX_RETRIES + 1);
    var now: i64 = 1_000_000;
    // Dry as its time runs out: what its earlier laps left at worst.
    var b: pacing.Bucket = .{ .tokens_milli = 0, .at_ms = now };
    for (0..tries) |_| {
        now += WorkflowHandler.ROOM_SPENT_MS;
        const out = pacing.decide(.{ .bucket = b, .first_from_seed = false, .first_seen_ms = null, .now_ms = now, .rate = pacing.MIN_RATE, .child = null });
        try testing.expect(out == .take and !out.take.spun and !out.take.stretch_began);
        b = out.take.bucket;
    }
}

test "a step's wait for room: the step its failure goes to waits its own time, not what is left of the last one's" {
    var t: RoomTest = .{};
    try t.init("{\"kind\":\"Workflow\",\"name\":\"room-wf\",\"version\":\"1.0.0\",\"start\":{\"run\":\"@workflow/kid-wf\",\"transitions\":{\"success\":\"flo.Completed\",\"failure\":\"again\"}}," ++
        "\"steps\":{\"again\":{\"run\":\"@workflow/kid-wf\",\"transitions\":{\"success\":\"flo.Completed\",\"failure\":\"flo.Failed\"}}}}");
    defer t.deinit();
    t.begin();
    while (t.events("child_refused", "for room") == 0) try t.next();
    const second = t.now;
    try testing.expect(!t.status().isTerminal());
    try testing.expect(try t.waited() <= 5_000);
    _ = try t.toEnd(80);
    try testing.expectEqual(WorkflowHandler.RunStatus.failed, t.status());
    try testing.expectEqual(@as(usize, 2), t.events("child_refused", "for room"));
    try testing.expect(t.now - second >= WorkflowHandler.ROOM_WAIT_MS - 5_000);
}

test "a step's wait for room: runs held at once give up spread over a minute, each always at the same time" {
    var least: u32 = std.math.maxInt(u32);
    var most: u32 = 0;
    for (0..200) |i| {
        var b: [16]u8 = undefined;
        const id = try std.fmt.bufPrint(&b, "wfrun-{d}", .{i});
        const at = WorkflowHandler.roomDeadlineMs(id);
        try testing.expectEqual(at, WorkflowHandler.roomDeadlineMs(id));
        try testing.expect(at >= WorkflowHandler.ROOM_WAIT_MS and at < WorkflowHandler.ROOM_WAIT_MS + WorkflowHandler.ROOM_SPREAD_MS);
        least = @min(least, at);
        most = @max(most, at);
    }
    try testing.expect(most - least > WorkflowHandler.ROOM_SPREAD_MS / 2);
}

test "a step's wait for room: with its time spent neither site settles a refusal before 100 ms, nor notes it held" {
    var t: RoomTest = .{};
    try t.init(roomDef("@workflow/kid-wf", "0"));
    defer t.deinit();
    t.begin();
    while (try t.waited() < WorkflowHandler.roomDeadlineMs("run-r")) try t.next();
    // The last ask refused, with no pass over the parent since.
    t.handler.serveStarts(&t.shard, false);
    settleTest(&t.shard);
    try testing.expectEqual(calls_mod.State.over_quota, t.call().?.state);
    const due = WorkflowHandler.ceilMs(t.call().?.last_ns + WorkflowHandler.ROOM_SPENT_MS * std.time.ns_per_ms);
    try testing.expectEqual(WorkflowHandler.CallWork{ .later = due }, t.handler.callWork(&t.shard, RoomTest.KEY, due - 1));
    try testing.expectEqual(WorkflowHandler.CallWork.step, t.handler.callWork(&t.shard, RoomTest.KEY, due));
    const run = t.handler.takeRun(&t.shard, RoomTest.KEY).?;
    const rid = run.pending_action_run_id_owned.?;
    run.call_over_quota_noted = false;
    const before = run.history.items.len;
    try testing.expect(!t.handler.callSettled(&t.shard, run, rid, due - 1));
    try testing.expect(t.handler.callSettled(&t.shard, run, rid, due));
    try testing.expectEqual(before, run.history.items.len);
    t.handler.dropRun(RoomTest.KEY);
}

test "a step's wait for room: a plan's executors share its clock, and their health is as it was" {
    var t: RoomTest = .{};
    try t.init("{\"kind\":\"Workflow\",\"name\":\"room-wf\",\"version\":\"1.0.0\",\"plans\":{\"p\":{\"selection\":\"health-weighted\",\"executors\":[" ++
        "{\"name\":\"a\",\"run\":\"@actions/step-a\",\"breaker\":{\"failure_threshold\":50}},{\"name\":\"b\",\"run\":\"@actions/step-b\",\"breaker\":{\"failure_threshold\":50}}]}}," ++
        "\"start\":{\"run\":\"@plan/p\",\"transitions\":{\"success\":\"flo.Completed\",\"failure\":\"flo.Failed\"}}}");
    defer t.deinit();
    const began = t.now;
    t.begin();
    _ = try t.toEnd(40);
    try testing.expectEqual(WorkflowHandler.RunStatus.failed, t.status());
    try testing.expectEqual(@as(usize, 2), t.events("action_refused", "for room"));
    // One clock's worth of waiting, not two.
    try testing.expect(t.now - began < 2 * @as(i64, WorkflowHandler.ROOM_WAIT_MS));
    for ([_][]const u8{ "a", "b" }) |e| if (t.handler.healthOf(.default, "room-wf", "p", e)) |h| {
        try testing.expectEqual(@as(i64, 0), h.api_total_attempts + h.business_total_attempts);
    };
}

test "a step's wait for room: kept over a restart, and by a missing action; cleared by a call that started" {
    var t: RoomTest = .{};
    try t.init(roomDef("@actions/step-a", "5"));
    defer t.deinit();
    t.begin();
    while (try t.waited() < 15_000) try t.next();
    const so_far = try t.waited();
    // Another handler over the same applied state, as after a restart.
    t.handler.deinit();
    t.handler = WorkflowHandler.init(testing.allocator);
    t.handler.store = &t.shard.defaultPartition().store;
    t.handler.history = t.shard.stream_handler;
    t.handler.rewatch = true;
    for (0..4) |_| t.handler.leadCaches(t.shard.raft_node.current_term);
    try testing.expectEqual(so_far, try t.waited());
    // Its next passes find the run again, and the wait goes on from there.
    for (0..8) |_| {
        if (try t.waited() > so_far) break;
        try t.next();
    }
    try testing.expect(try t.waited() > so_far);
    // Room, but no action: its wait for one starts now, and the clock stays.
    const kept = try t.waited();
    applyTestActionEntry(&t.shard, .action_delete, test_action_entries.Delete.Value{ .ns = NamespaceId.default.int(), .name = "step-a" }, 1);
    try t.full(false);
    for (0..4) |_| {
        if (t.call().?.state == .no_action) break;
        try t.next();
    }
    try testing.expectEqual(calls_mod.State.no_action, t.call().?.state);
    try testing.expect(try t.waited() >= kept);
    // Registered: it starts, fails, and its retry's wait for room is new.
    registerTestAction(&t.shard, "step-a");
    for (0..4) |_| {
        if (t.call().?.state == .started) break;
        try t.next();
    }
    try testing.expectEqual(calls_mod.State.started, t.call().?.state);
    try testing.expect(try t.waited() >= kept);
    try t.full(true);
    const rid = try testing.allocator.dupe(u8, t.handler.appliedRun(RoomTest.KEY).?.wait_on);
    defer testing.allocator.free(rid);
    timeOutTestAction(&t.shard, rid);
    t.answer();
    try testing.expectEqual(calls_mod.State.over_quota, t.call().?.state);
    // The test's clock is ahead, so its first ask, 5 s on, may be in already.
    try testing.expect(try t.waited() <= 5_000);
}

test "a step's wait for room: an ask that isn't proposed adds nothing to its clock" {
    var t: RoomTest = .{};
    try t.init(roomDef("@actions/step-a", "0"));
    defer t.deinit();
    t.begin();
    try testing.expectEqual(@as(u32, 0), try t.waited());
    const run = t.handler.takeRun(&t.shard, RoomTest.KEY).?;
    const rid = run.pending_action_run_id_owned.?;
    const due = t.now + 60_000;
    const role = t.shard.raft_node.role;
    t.shard.raft_node.role = .follower;
    try testing.expect(!t.handler.callSettled(&t.shard, run, rid, due));
    t.shard.raft_node.role = role;
    try testing.expectEqual(@as(u32, 0), run.room_waited_ms);
    // Proposed: what was planned, however late it is asked.
    try testing.expect(!t.handler.callSettled(&t.shard, run, rid, due + 2_000));
    try testing.expectEqual(@as(u32, 5_000), run.room_waited_ms);
    t.handler.dropRun(RoomTest.KEY);
}

test "a step's wait for room: a child refused for its shard's memory, then at its namespace's limit, waits on one clock and fails" {
    const settings = @import("../settings/machine.zig");
    var t: RoomTest = .{};
    try t.init(roomDef("@workflow/kid-wf", "0"));
    defer t.deinit();
    const store = &t.shard.defaultPartition().store;
    // No run budget to judge by, the memory share past.
    try settings.bindForTest(store, 1);
    t.begin();
    try testing.expectEqual(calls_mod.State.over_budget, t.call().?.state);
    while (try t.waited() < 100_000) try t.next();
    const memory = try t.waited();
    try settings.bindForTest(store, 1 << 30);
    try t.full(true);
    while (t.call().?.state != .over_quota) try t.next();
    try testing.expect(try t.waited() >= memory);
    // Back to memory, where it gives up.
    try settings.bindForTest(store, 1);
    _ = try t.toEnd(80);
    try testing.expectEqual(WorkflowHandler.RunStatus.failed, t.status());
    try testing.expectEqual(@as(usize, 1), t.events("child_refused", "for room"));
}

test "a step's wait for room: a call given up is counted once, when the step that gives it up is logged; one that could never wait isn't" {
    var t: RoomTest = .{};
    try t.init(roomDef("@workflow/kid-wf", "0"));
    defer t.deinit();
    const m = &t.registry.workflow;
    t.begin();
    const deadline = WorkflowHandler.roomDeadlineMs("run-r");
    while (try t.waited() < deadline or t.call().?.state != .over_quota) try t.next();
    t.now += 1_000;
    // Its step isn't logged: a full log, pass after pass.
    _ = t.handler.takeRun(&t.shard, RoomTest.KEY).?;
    const role = t.shard.raft_node.role;
    t.shard.raft_node.role = .follower;
    try t.handler.resumeFromAction(&t.shard, RoomTest.KEY, t.now);
    _ = t.handler.commitRun(&t.shard, RoomTest.KEY);
    t.shard.raft_node.role = role;
    try testing.expectEqual(WorkflowHandler.RunStatus.waiting, t.status());
    try testing.expectEqual(@as(u64, 0), m.calls_gave_up_runs_total.load(.monotonic));
    _ = try t.toEnd(8);
    try testing.expectEqual(WorkflowHandler.RunStatus.failed, t.status());
    try testing.expectEqual(@as(u64, 1), m.calls_gave_up_runs_total.load(.monotonic));
    try testing.expectEqual(@as(u64, 0), m.calls_gave_up_memory_total.load(.monotonic));

    // Its failure runs another step at once, whose own steps count nothing.
    var f: RoomTest = .{};
    try f.init("{\"kind\":\"Workflow\",\"name\":\"room-wf\",\"version\":\"1.0.0\"," ++
        "\"start\":{\"run\":\"@workflow/kid-wf\",\"transitions\":{\"success\":\"flo.Completed\",\"failure\":\"after\"}}," ++
        "\"steps\":{\"after\":{\"run\":\"@actions/step-b\",\"transitions\":{\"success\":\"flo.Completed\",\"failure\":\"flo.Failed\"}}}}");
    defer f.deinit();
    f.begin();
    while (!std.mem.eql(u8, f.call().?.target, "step-b")) try f.next();
    try testing.expectEqual(@as(usize, 1), f.events("child_refused", "for room"));
    const rev = f.handler.appliedRun(RoomTest.KEY).?.rev;
    for (0..4) |_| try f.next();
    try testing.expect(f.handler.appliedRun(RoomTest.KEY).?.rev > rev);
    try testing.expectEqual(WorkflowHandler.RunStatus.waiting, f.status());
    try testing.expectEqual(@as(u64, 1), f.registry.workflow.calls_gave_up_runs_total.load(.monotonic));

    // A plan's first of two executors doesn't wait for memory; its last does.
    var p: RoomTest = .{};
    try p.init("{\"kind\":\"Workflow\",\"name\":\"room-wf\",\"version\":\"1.0.0\",\"plans\":{\"p\":{\"executors\":[" ++
        "{\"name\":\"a\",\"run\":\"@actions/step-a\"},{\"name\":\"b\",\"run\":\"@actions/step-b\"}]}}," ++
        "\"start\":{\"run\":\"@plan/p\",\"transitions\":{\"success\":\"flo.Completed\",\"failure\":\"flo.Failed\"}}}");
    defer p.deinit();
    try p.full(false);
    try @import("../settings/machine.zig").bindForTest(&p.shard.defaultPartition().store, 1);
    p.begin();
    _ = try p.toEnd(80);
    try testing.expectEqual(WorkflowHandler.RunStatus.failed, p.status());
    try testing.expectEqual(@as(usize, 2), p.events("action_refused", ""));
    try testing.expectEqual(@as(u64, 1), p.registry.workflow.calls_gave_up_memory_total.load(.monotonic));
}

test "a step's wait for room: where the bound is too small to keep any for calls, a parent that fills it fails when its wait is spent, and its room comes back" {
    const settings = @import("../settings/machine.zig");
    var t: RoomTest = .{};
    try t.init(roomDef("@workflow/kid-wf", "0"));
    defer t.deinit();
    const store = &t.shard.defaultPartition().store;
    const read: contract_view.ReadView = .{ .store = store };
    const r = runs_machine.startReserve(.default, "run-r", "room-wf", "1.0.0", "");
    // A budget of this one run and a little over: nothing else fits.
    try settings.bindForTest(store, (r + r / 2) * 1000 / run_share.RUN_SHARE_PERMILLE);
    try run_share.setForTest(store, .default, r);
    const l = run_share.limits(read).?;
    try testing.expectEqual(l.limit, run_share.startBound(l, .own));
    try testing.expect(run_share.preCheck(read, .default, r, .start) != null);
    t.begin();
    try testing.expectEqual(calls_mod.State.over_quota, t.call().?.state);
    _ = try t.toEnd(80);
    try testing.expectEqual(WorkflowHandler.RunStatus.failed, t.status());
    try testing.expectEqual(@as(usize, 1), t.events("child_refused", "for room"));
    // Ended, it holds less than it reserved; deleted, nothing, and the next
    // start fits.
    try testing.expect(run_share.heldBy(read, .default) < r);
    try deleteTestRun(&t.handler, RoomTest.KEY);
    try testing.expect(run_share.preCheck(read, .default, r, .start) == null);
}

test "a held call waits on its own hold's backoff: the quota's up to 10 minutes, memory's and a missing action's up to one" {
    try testing.expectEqual(@as(u64, 600_000), WorkflowHandler.heldRetryMs(.over_quota, 8));
    try testing.expectEqual(WorkflowHandler.CALL_RETRY_MAX_MS, WorkflowHandler.heldRetryMs(.over_budget, 8));
    try testing.expectEqual(WorkflowHandler.CALL_RETRY_MAX_MS, WorkflowHandler.heldRetryMs(.no_action, 8));
}

test "a call held at its callee's quota asks again at 5 s, doubling, at most 10 minutes" {
    try testing.expectEqual(@as(u64, 5_000), WorkflowHandler.quotaRetryMs(0));
    try testing.expectEqual(@as(u64, 5_000), WorkflowHandler.quotaRetryMs(1));
    try testing.expectEqual(@as(u64, 10_000), WorkflowHandler.quotaRetryMs(2));
    try testing.expectEqual(@as(u64, 600_000), WorkflowHandler.quotaRetryMs(8));
    try testing.expectEqual(@as(u64, 600_000), WorkflowHandler.quotaRetryMs(std.math.maxInt(u32)));
}

test "step executor: a call first unregistered, then over its action's shard's share, then unregistered again, says each hold once" {
    const settings = @import("../settings/machine.zig");
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    createTestRun(&handler, testKey(.default, "run-u"), "run-u", "test-wf");
    const key = testKey(.default, "run-u");
    const S = struct {
        /// Each hold's note in `run`'s history, how many times.
        fn notes(run: *const WorkflowHandler.RunRecord) [2]usize {
            var n: [2]usize = .{ 0, 0 };
            for (run.history.items) |evt| {
                if (std.mem.eql(u8, evt.event_type_owned, "action_not_registered")) n[0] += 1;
                if (std.mem.eql(u8, evt.event_type_owned, "call_held_over_budget")) n[1] += 1;
            }
            return n;
        }
        /// Asked again, as the duty would, and answered.
        fn again(h: *WorkflowHandler, sh: *Shard, k: []const u8) void {
            const run = h.takeRun(sh, k).?;
            const rid = run.pending_action_run_id_owned.?;
            _ = h.retryCall(sh, run, rid, WorkflowHandler.callOf(sh, run, rid).?, @import("stdx").time.milliTimestamp());
            _ = h.commitRun(sh, k);
            settleTest(sh);
            h.checkPendingActions(sh);
            settleTest(sh);
        }
    };
    // Not registered: said once.
    handler.advanceWorkflow(&shard, key);
    settleTest(&shard);
    handler.checkPendingActions(&shard);
    settleTest(&shard);
    try testing.expectEqual([2]usize{ 1, 0 }, S.notes(handler.inspect(key).?));
    // Registered, but its shard has no room: that hold said once too.
    registerTestAction(&shard, "step-a");
    try settings.bindForTest(&shard.defaultPartition().store, 1);
    S.again(&handler, &shard, key);
    S.again(&handler, &shard, key);
    try testing.expectEqual(calls_mod.State.over_budget, WorkflowHandler.callOf(&shard, handler.inspect(key).?, handler.inspect(key).?.pending_action_run_id_owned.?).?.state);
    try testing.expectEqual([2]usize{ 1, 1 }, S.notes(handler.inspect(key).?));
    try testing.expectEqual(WorkflowHandler.RunStatus.waiting, handler.inspect(key).?.status);
    // Then room, but the action gone: unregistered again, and neither hold
    // said twice for the one call.
    applyTestActionEntry(&shard, .action_delete, test_action_entries.Delete.Value{ .ns = NamespaceId.default.int(), .name = "step-a" }, 1);
    try settings.bindForTest(&shard.defaultPartition().store, 1 << 40);
    S.again(&handler, &shard, key);
    try testing.expectEqual(calls_mod.State.no_action, WorkflowHandler.callOf(&shard, handler.inspect(key).?, handler.inspect(key).?.pending_action_run_id_owned.?).?.state);
    try testing.expectEqual([2]usize{ 1, 1 }, S.notes(handler.inspect(key).?));
}

/// Signals of the longest type whose events send one chunk, more pending.
const SIGNALS_PAST_CHUNK = 20;

/// `n` signals to run `key`, each with a type `size` bytes long, applied as
/// a shard applies them.
fn signalTestRun(handler: *WorkflowHandler, key: []const u8, n: usize, size: usize) void {
    var tb: [runs_machine.MAX_SIGNAL_TYPE]u8 = undefined;
    var vb: [runs_machine.MAX_SIGNAL_TYPE + 64]u8 = undefined;
    var pb: [runs_machine.MAX_SIGNAL_TYPE + 256]u8 = undefined;
    for (0..n) |i| {
        @memset(tb[0..size], 'a' + @as(u8, @intCast(i % 26)));
        const value = runs_machine.Signal.encodeInto(&vb, .{ .type = tb[0..size], .payload = "" }) catch unreachable;
        var out: Result = .{};
        handler.replayEntry(&entry_mod.buildCommandEntry(.workflow_signal, 0, 1, 100 + i, (1 + i) * std.time.ns_per_ms, .default, key, value, &pb).?, &out) catch unreachable;
    }
}

/// Every seq a history read gives run `key`, page by page of `limit`.
fn pagedSeqs(handler: *WorkflowHandler, key: []const u8, limit: u32, newest_first: bool, out: []u64) ![]u64 {
    var n: usize = 0;
    var cursor: ?u64 = null;
    var pages: usize = 0;
    while (true) : (pages += 1) {
        try testing.expect(pages < 1000);
        var arena = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena.deinit();
        const q: WorkflowHandler.HistoryRequest = .{ .limit = limit, .cursor = cursor, .newest_first = newest_first };
        const rec = runs_machine.runOf(handler.defsRead(), key).?;
        const page = (try handler.readRunHistory(arena.allocator(), key, rec, q.window(), limit, false)).page;
        try testing.expect(page.events.len <= limit);
        for (page.events) |e| {
            out[n] = e.seq;
            n += 1;
        }
        cursor = page.more orelse return out[0..n];
    }
}

test "workflow history: a run's events read back whole and in order, past its chunks' folds, paged by cursor either way" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    // Braces in its workflow's name route nothing: its slot is its own.
    const key = testKey(.default, "run-h");
    createTestRun(&handler, key, "run-h", "x{y}z");
    // About three events a chunk: past 16 chunks, so its rows fold.
    const detail: [1000]u8 = @splat('d');
    for (0..60) |i| stepTestRun(&handler, key, "x{y}z", i, &detail);
    settleTest(&shard);
    const rec = runs_machine.runOf(handler.defsRead(), key).?;
    try testing.expectEqual(@as(u64, 60), rec.hist_next);
    try testing.expect(rec.hist_flushed >= 48);

    var seqs: [80]u64 = undefined;
    const all = try pagedSeqs(&handler, key, 1000, false, &seqs);
    try testing.expectEqual(@as(usize, 60), all.len);
    for (all, 0..) |s, i| try testing.expectEqual(@as(u64, i), s);
    // Paged, each once, oldest first or newest first.
    for ([_]u32{ 1, 7, 59, 60 }) |limit| {
        const up = try pagedSeqs(&handler, key, limit, false, &seqs);
        try testing.expectEqual(@as(usize, 60), up.len);
        for (up, 0..) |s, i| try testing.expectEqual(@as(u64, i), s);
        const down = try pagedSeqs(&handler, key, limit, true, &seqs);
        try testing.expectEqual(@as(usize, 60), down.len);
        for (down, 0..) |s, i| try testing.expectEqual(@as(u64, 59 - i), s);
    }
    // Each event as its step applied it.
    const run = handler.inspect(key).?;
    try testing.expectEqual(@as(usize, 60), run.history.items.len);
    try testing.expectEqualStrings("big", run.history.items[59].event_type_owned);
    try testing.expectEqualStrings(&detail, run.history.items[59].detail_owned);
}

test "workflow history: a read whose chunks haven't landed waits, and at its deadline says which are missing" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    const key = testKey(.default, "run-w");
    createTestRun(&handler, key, "run-w", "test-wf");
    // Sent, not delivered: its chunks are on the lane.
    signalTestRun(&handler, key, 30, runs_machine.MAX_SIGNAL_TYPE);
    const rec = runs_machine.runOf(handler.defsRead(), key).?;
    try testing.expect(rec.hist_flushed > 0);
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const a = arena.allocator();
    try testing.expect(try handler.readRunHistory(a, key, rec, .{}, 100, false) == .wait);
    // A page wholly past the gap, the newest pending event, isn't held.
    try testing.expect(rec.hist_next > rec.hist_flushed);
    const newest = (try handler.readRunHistory(a, key, rec, .{ .newest_first = true }, 1, false)).page;
    try testing.expectEqual(rec.hist_next - 1, newest.events[0].seq);
    // At its deadline: what landed (none), the rest said missing, then
    // what is pending.
    const late = (try handler.readRunHistory(a, key, rec, .{}, 100, true)).page;
    try testing.expectEqualStrings(WorkflowHandler.HISTORY_MISSING, late.events[0].event_type);
    try testing.expectEqual(rec.hist_next - rec.hist_flushed + 1, late.events.len);
    try testing.expectEqual(rec.hist_flushed, late.events[1].seq);
    // Paged at its deadline one at a time, the gap is one page, and the
    // next starts past it.
    var cursor: ?u64 = null;
    var pages: usize = 0;
    while (true) : (pages += 1) {
        try testing.expect(pages <= late.events.len);
        const q: WorkflowHandler.HistoryRequest = .{ .limit = 1, .cursor = cursor };
        const p = (try handler.readRunHistory(a, key, rec, q.window(), 1, true)).page;
        if (pages == 0) try testing.expectEqualStrings(WorkflowHandler.HISTORY_MISSING, p.events[0].event_type);
        cursor = p.more orelse break;
    }
    try testing.expectEqual(late.events.len - 1, pages);
    // Landed: whole, with no wait.
    settleTest(&shard);
    const landed = (try handler.readRunHistory(a, key, rec, .{}, 100, false)).page;
    try testing.expectEqual(@as(usize, 30), landed.events.len);
    for (landed.events, 0..) |e, i| try testing.expectEqual(@as(u64, i), e.seq);
}

test "workflow history: a request is a limit, then a cursor and an order, as its schema has them" {
    const R = history_read.Request;
    var buf: [R.max_size]u8 = undefined;
    var diag: wire_schema.Diagnostic = .{};
    const full = try R.decodeAll(try R.encodeInto(&buf, .{ .limit = 5, .cursor = 9, .newest_first = true }), &diag);
    try testing.expectEqual(@as(u32, 5), full.limit);
    try testing.expectEqual(@as(?u64, 9), full.cursor);
    try testing.expect(full.newest_first);
    const plain = try R.decodeAll(try R.encodeInto(&buf, .{ .limit = 100, .cursor = null, .newest_first = false }), &diag);
    try testing.expect(plain.cursor == null and !plain.newest_first);
    // A presence byte that is neither absent nor present is refused.
    try testing.expectError(error.Refused, R.decodeAll(&.{ 2, 0, 0, 0, 0 }, &diag));
}

test "workflow history: past its history lane's cap, a shard holds new runs and steps until the lane drains" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    registerTestAction(&shard, "step-a");
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    shard.outbox_caps.other.channel = 64;
    const key = testKey(.default, "run-q");
    createTestRun(&handler, key, "run-q", "test-wf");
    // Its chunks on the lane, past its cap: a start, and a step, wait.
    signalTestRun(&handler, key, SIGNALS_PAST_CHUNK, runs_machine.MAX_SIGNAL_TYPE);
    try testing.expect(shard.historyWait(.default) != null);
    try testing.expectError(error.Overloaded, handler.proposeStart(&shard, .default, "run-r", "test-wf", "latest", "{}", null, "workflow_started", null));
    const run = handler.takeRun(&shard, key).?;
    try testing.expectError(error.HeldForHistory, handler.proposeStep(&shard, run));
    _ = handler.commitRun(&shard, key);
    try testing.expect(handler.steppingAt(&shard, key) == null);
    // Drained: both go.
    settleTest(&shard);
    try testing.expect(shard.historyWait(.default) == null);
    _ = try handler.proposeStart(&shard, .default, "run-r", "test-wf", "latest", "{}", null, "schedule_started", null);
}

/// A step of run `key` (of `wf`) at `rev`, one event with `detail`, applied
/// as a shard applies it.
fn stepTestRun(handler: *WorkflowHandler, key: []const u8, wf: []const u8, rev: u64, detail: []const u8) void {
    const Step = runs_machine.Step;
    const eb = testing.allocator.alloc(u8, detail.len + 64) catch unreachable;
    defer testing.allocator.free(eb);
    var ew: wire_schema.Writer = .{ .buf = eb };
    runs_machine.Event.encode(&ew, .{ .event = "big", .detail = detail, .at_ms = 0 }) catch unreachable;
    const value: Step.Value = .{
        .created_ns = handler.appliedRun(key).?.created_ns,
        .rev = rev,
        .step = "s",
        .events = .{ .bytes = ew.written(), .count = 1 },
        .outputs = .{ .bytes = "", .count = 0 },
        .wait = .none,
        .wait_kind = .action,
        .wait_slot = 0,
        .wait_on = "",
        .wait_due_ms = 0,
        .wait_timeout_to = "",
        .progress = "",
        .settles = "",
        .caller_slot = calls_mod.callerSlot(.default, wf),
        .workflow = wf,
        .ends = 0,
        .takes_result = false,
        .output_of = .none,
        .output = "",
        .call = "",
        .takes = .{ .bytes = "", .count = 0 },
        .end_paced_ms = 0,
        .end_unpaced_ms = 0,
        .end_in_stretch = false,
        .end_tokens_milli = 0,
    };
    const vb = testing.allocator.alloc(u8, detail.len + 1024) catch unreachable;
    defer testing.allocator.free(vb);
    const pb = testing.allocator.alloc(u8, persistence_mod.MAX_PERSIST_PAYLOAD) catch unreachable;
    defer testing.allocator.free(pb);
    var out: Result = .{};
    handler.replayEntry(&entry_mod.buildCommandEntry(.workflow_step, 0, 1, 500 + rev, (1 + rev) * std.time.ns_per_ms, .default, key, Step.encodeInto(vb, value) catch unreachable, pb).?, &out) catch unreachable;
}

test "workflow history: a page holds at most its event bound and its byte bound, and paging reads past both" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    const key = testKey(.default, "run-b");
    createTestRun(&handler, key, "run-b", "test-wf");
    // Five events of 60 KiB: more than one answer's bytes.
    const detail = try allocator.alloc(u8, 60 * 1024);
    defer allocator.free(detail);
    @memset(detail, 'd');
    for (0..5) |i| stepTestRun(&handler, key, "test-wf", i, detail);
    settleTest(&shard);
    const rec = runs_machine.runOf(handler.defsRead(), key).?;
    try testing.expectEqual(@as(u64, 5), rec.hist_next);
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // However many asked for, a page's bytes fit its answer.
    const first = (try handler.readRunHistory(a, key, rec, .{}, std.math.maxInt(u32), false)).page;
    try testing.expect(first.events.len < 5 and first.events.len > 0);
    try testing.expect(first.more != null);
    const v = try history_read.response(a, first);
    try testing.expect(try history_read.Response.encodedSize(v) <= ops.MAX_RESPONSE_BODY);
    // Paged, every event once.
    var seqs: [16]u64 = undefined;
    const all = try pagedSeqs(&handler, key, std.math.maxInt(u32), false, &seqs);
    try testing.expectEqual(@as(usize, 5), all.len);
    // A limit of none still reads one.
    try testing.expectEqual(@as(usize, 1), (try handler.readRunHistory(a, key, rec, .{}, 0, false)).page.events.len);
}

test "a step calling a child workflow named longer than a run's history may name fails, saying so, and starts nothing" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    var name: [WorkflowHandler.MAX_WORKFLOW_NAME_LEN + 1]u8 = undefined;
    @memset(&name, 'k');
    var db: [1024]u8 = undefined;
    const def = try std.fmt.bufPrint(&db, "{{\"kind\":\"Workflow\",\"name\":\"par\",\"version\":\"1.0.0\",\"start\":{{\"run\":\"@workflow/{s}\",\"transitions\":{{\"success\":\"flo.Completed\",\"failure\":\"flo.Failed\"}}}}}}", .{&name});
    createTestDef(&handler, testKey(.default, "par"), "par", def);
    createTestRun(&handler, testKey(.default, "p1"), "p1", "par");
    handler.advanceWorkflow(&shard, testKey(.default, "p1"));
    settleTest(&shard);
    const run = handler.inspect(testKey(.default, "p1")).?;
    try testing.expect(run.pending_action_run_id_owned == null);
    var said = false;
    for (run.history.items) |evt| {
        if (std.mem.eql(u8, evt.event_type_owned, "step_call_too_large") and std.mem.eql(u8, evt.detail_owned, "a workflow name is longer than a run's history may name")) said = true;
    }
    try testing.expect(said);
}

test "a step calling an action named longer than an action may be fails, saying so, and one at the bound makes its call" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    var name: [ae.MAX_ACTION_NAME + 1]u8 = undefined;
    @memset(&name, 'a');
    var db: [1024]u8 = undefined;
    inline for (.{ "at", "over" }, 0..) |wf, i| {
        const target: []const u8 = if (i == 0) name[0..ae.MAX_ACTION_NAME] else &name;
        const def = try std.fmt.bufPrint(&db, "{{\"kind\":\"Workflow\",\"name\":\"{s}\",\"version\":\"1.0.0\",\"start\":{{\"run\":\"@actions/{s}\",\"transitions\":{{\"success\":\"flo.Completed\",\"failure\":\"flo.Failed\"}}}}}}", .{ wf, target });
        createTestDef(&handler, testKey(.default, wf), wf, def);
        const key = testKey(.default, wf);
        createTestRun(&handler, key, wf, wf);
        handler.advanceWorkflow(&shard, key);
        settleTest(&shard);
        const run = handler.inspect(key).?;
        var said = false;
        for (run.history.items) |evt| {
            if (std.mem.eql(u8, evt.event_type_owned, "step_call_too_large") and std.mem.eql(u8, evt.detail_owned, "an action name is longer than an action may have")) said = true;
        }
        if (target.len <= ae.MAX_ACTION_NAME) {
            try testing.expect(!said);
            try testing.expect(run.pending_action_run_id_owned != null);
        } else {
            try testing.expect(said);
            try testing.expect(run.pending_action_run_id_owned == null);
        }
    }
}

/// A start of `run` as this leader's entry `index` in `term`, applied: refused
/// for memory, or admitted, `made` saying whether it created its run.
fn decidedStart(handler: *WorkflowHandler, eb: []u8, comptime ns: NamespaceId, comptime run: []const u8, value: []const u8, term: u64, index: u64, verdict: enum { memory, quota, made, idem }) void {
    const e = entry_mod.buildCommandEntry(.workflow_start, entry_mod.Flags.NONE, term, index, 0, ns, testKey(ns, run), value, eb).?;
    var out = Result.start(&e);
    switch (verdict) {
        .memory => out.refuse(.limit, .memory_budget, "shard 0 memory: past its share"),
        .quota => out.refuse(.limit, .history_quota, "limit: ns 16 history 1+1 of 1 on shard 0"),
        .made => out.putInt(u8, 1),
        .idem => out.putInt(u8, 0),
    }
    handler.entryApplied(&e, &out, .{ .term = term, .last_index = index + 9 });
}

test "workflow schedule: at its namespace's quota a slot isn't proposed; refused for the quota it waits its own, longer, backoff, then fires once, late" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    const store = &shard.defaultPartition().store;

    const interval: i64 = 3_600_000;
    const now = @import("stdx").time.milliTimestamp();
    const anchor = now - 10 * interval;
    try testing.expectEqual(.created, shard.namespace_handler.applyCreate("a"));
    try handler.registerSchedule(TEST_NS_A, "wf", .{ .interval_ms = interval, .max_concurrent = 0 }, anchor);
    const sched = handler.schedules.getPtr(testKey(TEST_NS_A, "wf")).?;
    const latest = anchor + 10 * interval;
    const term = shard.raft_node.current_term;

    // At the quota: nothing proposed, counted held at the quota alone.
    try hq.setForTest(store, TEST_NS_A, 1 << 30, 1 << 30);
    var before = shard.raft_node.log.lastIndex();
    handler.tickSchedules(&shard);
    try testing.expectEqual(before, shard.raft_node.log.lastIndex());
    try testing.expectEqual(@as(?u64, 1 << 30), sched.quota_hold.share);
    try testing.expectEqual(@as(u64, 1), handler.quota_held);
    try testing.expectEqual(@as(u64, 0), handler.memory_held);
    // Said once for the episode, however long it lasts.
    const said = handler.holds_said;
    sched.quota_hold.said_until_ms = 0;
    handler.tickSchedules(&shard);
    handler.tickSchedules(&shard);
    try testing.expectEqual(said, handler.holds_said);
    // Another namespace's usage holds nothing of this one.
    try hq.setForTest(store, TEST_NS_A, 1 << 30, 0);
    try hq.setForTest(store, .default, 1 << 30, 1 << 30);
    handler.tickSchedules(&shard);
    try testing.expectEqual(before + 1, shard.raft_node.log.lastIndex());
    try testing.expectEqual(latest, sched.proposed_ms);
    try testing.expectEqual(@as(u64, 0), handler.quota_held);

    // Refused at apply for the quota: the slot is free again, after the
    // quota's wait, which is its own and longer than memory's past a minute.
    var buf: [256]u8 = undefined;
    var key_buf: [128]u8 = undefined;
    var eb: [512]u8 = undefined;
    const key = try std.fmt.bufPrint(&key_buf, "_schedule:16:wf:{d}", .{latest});
    const value = startValue(&buf, "wf", "schedule_started", key);
    decidedStart(&handler, &eb, TEST_NS_A, "r1", value, term, 50, .quota);
    try testing.expectEqual(std.math.minInt(i64), sched.proposed_ms);
    try testing.expectEqual(@as(u32, 1), sched.quota_hold.refusals);
    try testing.expectEqual(@as(u32, 0), sched.hold.refusals);
    before = shard.raft_node.log.lastIndex();
    handler.tickSchedules(&shard);
    try testing.expectEqual(before, shard.raft_node.log.lastIndex());
    sched.quota_hold.until_ms = 0;
    handler.tickSchedules(&shard);
    try testing.expectEqual(before + 1, shard.raft_node.log.lastIndex());
    // Refused again, it waits twice as long; past a minute the quota's
    // wait outgrows memory's, up to 10 minutes.
    decidedStart(&handler, &eb, TEST_NS_A, "r2", value, term, 60, .quota);
    try testing.expectEqual(@as(u32, 2), sched.quota_hold.refusals);
    try testing.expect(sched.quota_hold.until_ms >= now + @as(i64, @intCast(WorkflowHandler.quotaRetryMs(2))));
    try testing.expect(WorkflowHandler.quotaRetryMs(8) > WorkflowHandler.callRetryMs(8));
    // A run it started ends the wait.
    decidedStart(&handler, &eb, TEST_NS_A, "r3", value, term, 70, .made);
    try testing.expectEqual(@as(u32, 0), sched.quota_hold.refusals);
}

test "workflow schedule: at its shard's memory share a slot isn't proposed; refused for memory it waits, then fires once, late" {
    const settings = @import("../settings/machine.zig");
    const pool = @import("../budget/pool.zig");
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    const store = &shard.defaultPartition().store;

    const interval: i64 = 3_600_000;
    const now = @import("stdx").time.milliTimestamp();
    const anchor = now - 10 * interval;
    try testing.expectEqual(.created, shard.namespace_handler.applyCreate("a"));
    try handler.registerSchedule(TEST_NS_A, "wf", .{ .interval_ms = interval, .max_concurrent = 0 }, anchor);
    const sched = handler.schedules.getPtr(testKey(TEST_NS_A, "wf")).?;
    const latest = anchor + 10 * interval;
    const term = shard.raft_node.current_term;

    // At the share: nothing proposed, and the schedule counted held.
    try settings.bindForTest(store, pool.useOf(store));
    var before = shard.raft_node.log.lastIndex();
    handler.tickSchedules(&shard);
    try testing.expectEqual(before, shard.raft_node.log.lastIndex());
    try testing.expect(sched.hold.share != null);
    try testing.expectEqual(@as(u64, 1), handler.memory_held);

    // Memory frees: the latest slot is proposed.
    try settings.bindForTest(store, std.math.maxInt(u64));
    handler.tickSchedules(&shard);
    try testing.expectEqual(before + 1, shard.raft_node.log.lastIndex());
    try testing.expectEqual(latest, sched.proposed_ms);
    try testing.expectEqual(@as(u64, 0), handler.memory_held);

    // Refused at apply for memory: the slot is free to propose again, after
    // a wait. Another term's refusal, or another slot's, changes nothing.
    var buf: [256]u8 = undefined;
    var key_buf: [128]u8 = undefined;
    var eb: [512]u8 = undefined;
    const key = try std.fmt.bufPrint(&key_buf, "_schedule:16:wf:{d}", .{latest});
    const value = startValue(&buf, "wf", "schedule_started", key);
    decidedStart(&handler, &eb, TEST_NS_A, "r1", value, term + 1, 50, .memory);
    try testing.expectEqual(latest, sched.proposed_ms);
    var other: [256]u8 = undefined;
    decidedStart(&handler, &eb, TEST_NS_A, "r1", startValue(&other, "wf", "schedule_started", "_schedule:16:wf:5"), term, 50, .memory);
    try testing.expectEqual(latest, sched.proposed_ms);
    decidedStart(&handler, &eb, TEST_NS_A, "r1", value, term, 50, .memory);
    try testing.expectEqual(std.math.minInt(i64), sched.proposed_ms);
    try testing.expectEqual(@as(u32, 1), sched.hold.refusals);
    before = shard.raft_node.log.lastIndex();
    handler.tickSchedules(&shard);
    try testing.expectEqual(before, shard.raft_node.log.lastIndex());
    // Its wait out: the same slot, once.
    sched.hold.until_ms = 0;
    handler.tickSchedules(&shard);
    try testing.expectEqual(before + 1, shard.raft_node.log.lastIndex());
    try testing.expectEqual(latest, sched.proposed_ms);
    // Refused again, it waits twice as long.
    decidedStart(&handler, &eb, TEST_NS_A, "r2", value, term, 60, .memory);
    try testing.expectEqual(@as(u32, 2), sched.hold.refusals);
    try testing.expect(sched.hold.until_ms >= now + @as(i64, @intCast(WorkflowHandler.callRetryMs(2))));
    // A run it started ends the wait.
    decidedStart(&handler, &eb, TEST_NS_A, "r3", value, term, 70, .made);
    try testing.expectEqual(@as(u32, 0), sched.hold.refusals);
}

test "workflow handler: a trigger's start refused for memory waits before reading again, once for the chain it broke; a run it starts ends the wait" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "wf"), "wf", "{\"kind\":\"Workflow\",\"name\":\"wf\",\"version\":\"1\",\"trigger\":{\"stream\":\"events\"},\"start\":{\"wait_for_signal\":{\"type\":\"never\"},\"transitions\":{\"success\":\"flo.Completed\"}}}");
    const t = handler.stream_triggers.getPtr(testKey(.default, "wf")).?;
    const at: StreamID = .{ .timestamp_ms = 1800, .sequence = 0 };
    var buf: [256]u8 = undefined;
    var kb: [128]u8 = undefined;
    var eb: [512]u8 = undefined;
    const value = triggerStartValue(&buf, &kb, "wf", .default, 1, "events", 1700, 0, .{ 0, 0 });
    t.proposed = .{ .at = at, .term = 3, .chain = at };
    decidedStart(&handler, &eb, .default, "r1", value, 3, 31, .memory);
    try testing.expect(t.proposed == null);
    try testing.expectEqual(@as(u32, 1), t.hold.refusals);
    try testing.expect(t.hold.share != null);
    // The rest of its chain, refused: no more waiting.
    decidedStart(&handler, &eb, .default, "r2", value, 3, 35, .memory);
    try testing.expectEqual(@as(u32, 1), t.hold.refusals);
    // A chain begun after it, refused: waits longer.
    decidedStart(&handler, &eb, .default, "r3", value, 3, 41, .memory);
    try testing.expectEqual(@as(u32, 2), t.hold.refusals);
    // A start read again whose run was made already doesn't end it, nor
    // one of the broken chain; a run made above it does.
    decidedStart(&handler, &eb, .default, "r4", value, 3, 51, .idem);
    try testing.expectEqual(@as(u32, 2), t.hold.refusals);
    decidedStart(&handler, &eb, .default, "r5", value, 3, 49, .made);
    try testing.expectEqual(@as(u32, 2), t.hold.refusals);
    decidedStart(&handler, &eb, .default, "r6", value, 3, 51, .made);
    try testing.expectEqual(@as(u32, 0), t.hold.refusals);
    // Another term's start doesn't touch this one's.
    t.proposed = .{ .at = at, .term = 3, .chain = at };
    const e = entry_mod.buildCommandEntry(.workflow_start, entry_mod.Flags.NONE, 2, 60, 0, .default, testKey(.default, "r7"), value, &eb).?;
    var out = Result.start(&e);
    out.refuse(.limit, .memory_budget, "past its share");
    handler.entryApplied(&e, &out, .{ .term = 3, .last_index = 70 });
    try testing.expect(t.proposed != null);
    try testing.expectEqual(@as(u32, 0), t.hold.refusals);
}

test "workflow handler: a trigger at its namespace's quota reads nothing; its start refused for the quota waits once for the chain it broke, on the quota's hold alone" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "wf"), "wf", "{\"kind\":\"Workflow\",\"name\":\"wf\",\"version\":\"1\",\"trigger\":{\"stream\":\"events\"},\"start\":{\"wait_for_signal\":{\"type\":\"never\"},\"transitions\":{\"success\":\"flo.Completed\"}}}");
    const t = handler.stream_triggers.getPtr(testKey(.default, "wf")).?;
    // At the quota: its poll reads nothing, and it is counted held.
    try hq.setForTest(&shard.defaultPartition().store, .default, 1 << 30, 1 << 30);
    handler.triggers_dirty = true;
    handler.tickStreamTriggers(&shard);
    try testing.expectEqual(@as(?u64, 1 << 30), t.quota_hold.share);
    try testing.expect(t.proposed == null);
    // A refusal at apply breaks its chain and waits, on the quota's hold.
    const at: StreamID = .{ .timestamp_ms = 1800, .sequence = 0 };
    var buf: [256]u8 = undefined;
    var kb: [128]u8 = undefined;
    var eb: [512]u8 = undefined;
    const value = triggerStartValue(&buf, &kb, "wf", .default, 1, "events", 1700, 0, .{ 0, 0 });
    t.proposed = .{ .at = at, .term = 3, .chain = at };
    decidedStart(&handler, &eb, .default, "r1", value, 3, 31, .quota);
    try testing.expect(t.proposed == null);
    try testing.expectEqual(@as(u32, 1), t.quota_hold.refusals);
    try testing.expectEqual(@as(u32, 0), t.hold.refusals);
    // The rest of its chain, refused: no more waiting.
    decidedStart(&handler, &eb, .default, "r2", value, 3, 35, .quota);
    try testing.expectEqual(@as(u32, 1), t.quota_hold.refusals);
    // A run made above it ends the wait.
    decidedStart(&handler, &eb, .default, "r3", value, 3, 51, .made);
    try testing.expectEqual(@as(u32, 0), t.quota_hold.refusals);
}

test "workflow handler: a trigger re-created on its stream keeps what its leader read, its resync and its wait; moved to another stream it begins again" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    const json = "{\"kind\":\"Workflow\",\"name\":\"wf\",\"version\":\"1\",\"trigger\":{\"stream\":\"events\"},\"start\":{\"wait_for_signal\":{\"type\":\"never\"},\"transitions\":{\"success\":\"flo.Completed\"}}}";
    createTestDef(&handler, testKey(.default, "wf"), "wf", json);
    var t = handler.stream_triggers.getPtr(testKey(.default, "wf")).?;
    const at: StreamID = .{ .timestamp_ms = 1800, .sequence = 0 };
    const chain: StreamID = .{ .timestamp_ms = 1700, .sequence = 4 };
    t.proposed = .{ .at = at, .term = 3, .chain = chain };
    t.resync_index = 40;
    t.hold = .{ .term = 3, .refusals = 2, .until_ms = 99, .share = 7 };
    createTestDef(&handler, testKey(.default, "wf"), "wf", json);
    t = handler.stream_triggers.getPtr(testKey(.default, "wf")).?;
    try testing.expectEqual(chain, t.proposed.?.chain);
    try testing.expectEqual(at, t.proposed.?.at);
    try testing.expectEqual(@as(u64, 40), t.resync_index);
    try testing.expectEqual(@as(u32, 2), t.hold.refusals);
    createTestDef(&handler, testKey(.default, "wf"), "wf", "{\"kind\":\"Workflow\",\"name\":\"wf\",\"version\":\"1\",\"trigger\":{\"stream\":\"other\"},\"start\":{\"wait_for_signal\":{\"type\":\"never\"},\"transitions\":{\"success\":\"flo.Completed\"}}}");
    t = handler.stream_triggers.getPtr(testKey(.default, "wf")).?;
    try testing.expect(t.proposed == null);
    try testing.expectEqual(@as(u64, 0), t.resync_index);
    try testing.expectEqual(@as(u32, 0), t.hold.refusals);
}

test "workflow handler: a trigger's start refused for memory or the quota waits on the wall clock, its polls on the monotonic" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    // Far apart: a wait stamped on one and read on the other would last
    // decades, or not at all.
    const Clocks = struct {
        var wall: i64 = 1_000_000_000_000;
        fn wallNow() i64 {
            return wall;
        }
        fn mono() u64 {
            return 500;
        }
    };
    handler.wall_clock_ms = Clocks.wallNow;
    handler.mono_ms = Clocks.mono;
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    shard.raft_node.current_term = 3;
    createTestDef(&handler, testKey(.default, "wf"), "wf", "{\"kind\":\"Workflow\",\"name\":\"wf\",\"version\":\"1\",\"trigger\":{\"stream\":\"events\"},\"start\":{\"wait_for_signal\":{\"type\":\"never\"},\"transitions\":{\"success\":\"flo.Completed\"}}}");
    const t = handler.stream_triggers.getPtr(testKey(.default, "wf")).?;
    const at: StreamID = .{ .timestamp_ms = 1800, .sequence = 0 };
    var buf: [256]u8 = undefined;
    var kb: [128]u8 = undefined;
    var eb: [512]u8 = undefined;
    const value = triggerStartValue(&buf, &kb, "wf", .default, 1, "events", 1700, 0, .{ 0, 0 });
    for ([_]bool{ true, false }, 0..) |memory, k| {
        t.proposed = .{ .at = at, .term = 3, .chain = at };
        const index: u64 = 31 + 100 * @as(u64, k);
        if (memory)
            decidedStart(&handler, &eb, .default, "r1", value, 3, index, .memory)
        else
            decidedStart(&handler, &eb, .default, "r2", value, 3, index, .quota);
        const until = if (memory) t.hold.until_ms else t.quota_hold.until_ms;
        try testing.expect(until > Clocks.wall);
        // Waiting: even a forced poll reads nothing.
        t.last_poll_ms = WorkflowHandler.NEVER_MS;
        Clocks.wall = until - 1;
        handler.triggers_dirty = true;
        handler.tickStreamTriggers(&shard);
        try testing.expectEqual(WorkflowHandler.NEVER_MS, t.last_poll_ms);
        // Its wait out, by the wall clock: it polls, stamped by its own.
        Clocks.wall = until;
        handler.triggers_dirty = true;
        handler.tickStreamTriggers(&shard);
        try testing.expectEqual(@as(i64, 500), t.last_poll_ms);
    }
}

test "workflow handler: a trigger polls on the monotonic clock, at once when new, then at its interval" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    // Under one poll interval, as a monotonic clock is just after boot;
    // a wall-clock time would be decades past it.
    const Clock = struct {
        var ms: u64 = 500;
        fn now() u64 {
            return ms;
        }
    };
    handler.mono_ms = Clock.now;
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "wf"), "wf", "{\"kind\":\"Workflow\",\"name\":\"wf\",\"version\":\"1\",\"trigger\":{\"stream\":\"events\",\"batch_timeout_ms\":1000},\"start\":{\"wait_for_signal\":{\"type\":\"never\"},\"transitions\":{\"success\":\"flo.Completed\"}}}");
    const t = handler.stream_triggers.getPtr(testKey(.default, "wf")).?;
    try testing.expectEqual(WorkflowHandler.NEVER_MS, t.last_poll_ms);
    handler.tickStreamTriggers(&shard);
    try testing.expectEqual(@as(i64, 500), t.last_poll_ms);
    Clock.ms = 1_499;
    handler.tickStreamTriggers(&shard);
    try testing.expectEqual(@as(i64, 500), t.last_poll_ms);
    Clock.ms = 1_500;
    handler.tickStreamTriggers(&shard);
    try testing.expectEqual(@as(i64, 1_500), t.last_poll_ms);
    // Its stream made again: read again at once, as a trigger never polled.
    t.stream_made_ns = 5;
    try testing.expect(!handler.sameStream(testKey(.default, "wf"), t, .default, 6));
    try testing.expectEqual(WorkflowHandler.NEVER_MS, t.last_poll_ms);
    Clock.ms = 1_600;
    handler.tickStreamTriggers(&shard);
    try testing.expectEqual(@as(i64, 1_600), t.last_poll_ms);
}

test "workflow handler: a trigger and a schedule held at their namespace's run limit have their waits cut by its deletes on a pass that doesn't reach them" {
    const settings = @import("../settings/machine.zig");
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    const Clocks = struct {
        var wall: i64 = 1_000_000_000_000;
        fn wallNow() i64 {
            return wall;
        }
        fn mono() u64 {
            return 500;
        }
    };
    handler.wall_clock_ms = Clocks.wallNow;
    handler.mono_ms = Clocks.mono;
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "wf"), "wf", "{\"kind\":\"Workflow\",\"name\":\"wf\",\"version\":\"1\",\"trigger\":{\"stream\":\"events\"},\"start\":{\"wait_for_signal\":{\"type\":\"never\"},\"transitions\":{\"success\":\"flo.Completed\"}}}");
    const t = handler.stream_triggers.getPtr(testKey(.default, "wf")).?;
    const store = &shard.defaultPartition().store;
    try settings.bindForTest(store, 64 << 20);
    const l = run_share.limits(.{ .store = store }).?;
    const term = shard.raft_node.current_term;
    // A start of it refused at its limit: it waits out the backoff.
    _ = t.share_hold.refused(term, Clocks.wall, l.limit);
    try testing.expect(t.share_hold.waiting(term, Clocks.wall));
    // Its namespace's runs deleted, then a pass before its poll is due:
    // the cut stays for the pass that reaches it.
    var eased: @import("../contract/store.zig").Eased = .{};
    eased.add(NamespaceId.default.int());
    handler.noteShareEased(eased);
    t.last_poll_ms = 500;
    t.poll_interval_ms = 60_000;
    handler.tickStreamTriggers(&shard);
    try testing.expect(!t.share_hold.waiting(term, Clocks.wall));
    // A schedule's the same, on a pass its slot isn't due.
    const interval: i64 = 3_600_000;
    const now = @import("stdx").time.milliTimestamp();
    try handler.registerSchedule(.default, "wf", .{ .interval_ms = interval, .max_concurrent = 0 }, now - 10 * interval);
    const sched = handler.schedules.getPtr(testKey(.default, "wf")).?;
    _ = sched.share_hold.refused(term, now, l.limit);
    try testing.expect(sched.share_hold.waiting(term, now));
    sched.fired_ms = std.math.maxInt(i64);
    handler.noteShareEased(eased);
    handler.tickSchedules(&shard);
    try testing.expect(!sched.share_hold.waiting(term, @import("stdx").time.milliTimestamp()));
}

test "workflow handler: a trigger and a schedule are held once starts may fill no more of their namespace's limit, with its last quarter free" {
    const settings = @import("../settings/machine.zig");
    var handler = WorkflowHandler.init(testing.allocator);
    defer handler.deinit();
    handler.test_start_rate_off = false;
    var actions = ActionsHandler.init(testing.allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "wf"), "wf", "{\"kind\":\"Workflow\",\"name\":\"wf\",\"version\":\"1\",\"trigger\":{\"stream\":\"events\"},\"start\":{\"wait_for_signal\":{\"type\":\"never\"},\"transitions\":{\"success\":\"flo.Completed\"}}}");
    const store = &shard.defaultPartition().store;
    try settings.bindForTest(store, 64 << 20);
    const l = run_share.limits(.{ .store = store }).?;
    try run_share.setForTest(store, .default, run_share.startBound(l, .own));
    const trigger = handler.stream_triggers.getPtr(testKey(.default, "wf")).?;
    handler.triggers_dirty = true;
    handler.tickStreamTriggers(&shard);
    try testing.expectEqual(@as(?u64, run_share.startBound(l, .own)), trigger.share_hold.share);
    const now = @import("stdx").time.milliTimestamp();
    try handler.registerSchedule(.default, "wf", .{ .interval_ms = 60_000, .max_concurrent = 0 }, now - 600_000);
    const before = shard.raft_node.log.lastIndex();
    handler.tickSchedules(&shard);
    try testing.expectEqual(@as(?u64, run_share.startBound(l, .own)), handler.schedules.getPtr(testKey(.default, "wf")).?.share_hold.share);
    try testing.expectEqual(before, shard.raft_node.log.lastIndex());
    // Held for room, neither asked its start rate for anything.
    try testing.expectEqual(@as(usize, 0), handler.rate_ns.count());
}

test "workflow handler: at its shard's memory share a trigger reads nothing, its place where it is, and is counted held" {
    const settings = @import("../settings/machine.zig");
    const pool = @import("../budget/pool.zig");
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    // Its holds on the wall clock, its polls on another: a hold timed on
    // the poll clock would never say itself again.
    const Clocks = struct {
        var wall: i64 = 1_000_000_000_000;
        fn wallNow() i64 {
            return wall;
        }
        fn mono() u64 {
            return 500;
        }
    };
    handler.wall_clock_ms = Clocks.wallNow;
    handler.mono_ms = Clocks.mono;
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "wf"), "wf", "{\"kind\":\"Workflow\",\"name\":\"wf\",\"version\":\"1\",\"trigger\":{\"stream\":\"events\"},\"start\":{\"wait_for_signal\":{\"type\":\"never\"},\"transitions\":{\"success\":\"flo.Completed\"}}}");
    const t = handler.stream_triggers.getPtr(testKey(.default, "wf")).?;
    const store = &shard.defaultPartition().store;
    try settings.bindForTest(store, pool.useOf(store));
    for (0..5) |_| {
        handler.triggers_dirty = true;
        handler.tickStreamTriggers(&shard);
    }
    try testing.expectEqual(WorkflowHandler.NEVER_MS, t.last_poll_ms);
    try testing.expect(t.hold.share != null);
    handler.tickSchedules(&shard);
    try testing.expectEqual(@as(u64, 1), handler.memory_held);
    // Held five ticks: said once.
    try testing.expectEqual(@as(u64, 1), handler.holds_said);
    try settings.bindForTest(store, std.math.maxInt(u64));
    handler.triggers_dirty = true;
    handler.tickStreamTriggers(&shard);
    try testing.expectEqual(@as(?u64, null), t.hold.share);
    handler.tickSchedules(&shard);
    try testing.expectEqual(@as(u64, 0), handler.memory_held);
    // At the share again before a run of it started: the same episode.
    try settings.bindForTest(store, pool.useOf(store));
    handler.triggers_dirty = true;
    handler.tickStreamTriggers(&shard);
    try testing.expectEqual(@as(u64, 1), handler.holds_said);
    // A new term within the minute: not said again.
    shard.raft_node.current_term += 1;
    handler.triggers_dirty = true;
    handler.tickStreamTriggers(&shard);
    try testing.expectEqual(@as(u64, 1), handler.holds_said);
    // Past it: said again.
    Clocks.wall += 60_001;
    handler.triggers_dirty = true;
    handler.tickStreamTriggers(&shard);
    try testing.expectEqual(@as(u64, 2), handler.holds_said);
    // The node steps down: nothing of it is held here, the gauge drops.
    handler.tickSchedules(&shard);
    try testing.expectEqual(@as(u64, 1), handler.memory_held);
    handler.dropHolds(&shard);
    try testing.expectEqual(@as(u64, 0), handler.memory_held);
    try testing.expectEqual(@as(?u64, null), t.hold.share);
}

test "workflow schedule: re-created, a schedule keeps its hold, as a trigger does" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    try handler.registerSchedule(TEST_NS_A, "wf", .{ .interval_ms = 60_000, .max_concurrent = 0 }, 0);
    handler.schedules.getPtr(testKey(TEST_NS_A, "wf")).?.hold = .{ .term = 3, .refusals = 2, .until_ms = 99, .share = 7, .said_until_ms = 5 };
    try handler.registerSchedule(TEST_NS_A, "wf", .{ .interval_ms = 30_000, .max_concurrent = 0 }, 10);
    const h = handler.schedules.getPtr(testKey(TEST_NS_A, "wf")).?.hold;
    try testing.expectEqual(@as(u32, 2), h.refusals);
    try testing.expectEqual(@as(i64, 5), h.said_until_ms);
}

test "a child at its namespace's quota is answered over_quota by its leader, not started, and its parent waits" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    registerTestAction(&shard, "step-a");
    createTestDef(&handler, testKey(.default, "par-wf"), "par-wf", test_parent_json);
    createTestDef(&handler, testKey(.default, "kid-wf"), "kid-wf", test_kid_json);
    createTestRun(&handler, testKey(.default, "par"), "par", "par-wf");
    handler.advanceWorkflow(&shard, testKey(.default, "par"));
    settleTest(&shard);
    const run = handler.inspect(testKey(.default, "par")).?;
    var kb: [ae.MAX_RUN_ID]u8 = undefined;
    const kid_id = kb[0..run.pending_action_run_id_owned.?.len];
    @memcpy(kid_id, run.pending_action_run_id_owned.?);
    const store = &shard.defaultPartition().store;
    try testing.expect(children_mod.parentOf(.{ .store = store }, .default, kid_id) != null);
    // The child's reserve won't fit, nor is there memory: the leader
    // answers the call itself, for the quota, with its figures.
    try hq.setForTest(store, .default, runs_machine.reserveOf("kid-wf", kid_id) - 1, 0);
    try @import("../settings/machine.zig").bindForTest(store, 1);
    const refusals = store.quota_refusals;
    startTestChildren(&handler, &shard);
    try testing.expectEqual(refusals + 1, store.quota_refusals);
    try testing.expect(children_mod.parentOf(.{ .store = store }, .default, kid_id) == null);
    var rk: [KEY_PREFIX + ae.MAX_RUN_ID]u8 = undefined;
    try testing.expect(handler.appliedRun(writeKey(&rk, .default, kid_id)) == null);
    const c = WorkflowHandler.callOf(&shard, handler.inspect(testKey(.default, "par")).?, kid_id).?;
    try testing.expectEqual(calls_mod.State.over_quota, c.state);
    try testing.expect(std.mem.startsWith(u8, c.outcome, "limit: ns 1 run reserve "));
    try testing.expectEqual(WorkflowHandler.RunStatus.waiting, handler.inspect(testKey(.default, "par")).?.status);
}

test "a child its shard is at its memory share for is answered over_budget by its leader, not started, and its parent waits" {
    const settings = @import("../settings/machine.zig");
    const pool = @import("../budget/pool.zig");
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    registerTestAction(&shard, "step-a");
    createTestDef(&handler, testKey(.default, "par-wf"), "par-wf", test_parent_json);
    createTestDef(&handler, testKey(.default, "kid-wf"), "kid-wf", test_kid_json);
    createTestRun(&handler, testKey(.default, "par"), "par", "par-wf");
    handler.advanceWorkflow(&shard, testKey(.default, "par"));
    settleTest(&shard);
    const run = handler.inspect(testKey(.default, "par")).?;
    var kb: [ae.MAX_RUN_ID]u8 = undefined;
    const kid_id = kb[0..run.pending_action_run_id_owned.?.len];
    @memcpy(kid_id, run.pending_action_run_id_owned.?);
    const store = &shard.defaultPartition().store;
    try testing.expect(children_mod.parentOf(.{ .store = store }, .default, kid_id) != null);
    // Data fills most of the share, so the runs' budget, a third of it,
    // has room: memory is what holds the child, not its namespace's limit.
    const filler: [64 * 1024]u8 = @splat('d');
    store.link(@import("../kv/machine.zig").Values.ID, try store.allocRecord("\x00\x00\x00\x01filler"), try store.allocator.dupe(u8, &filler));
    // At the share: the leader answers the call itself.
    try settings.bindForTest(store, pool.useOf(store));
    startTestChildren(&handler, &shard);
    try testing.expect(children_mod.parentOf(.{ .store = store }, .default, kid_id) == null);
    var rk: [KEY_PREFIX + ae.MAX_RUN_ID]u8 = undefined;
    try testing.expect(handler.appliedRun(writeKey(&rk, .default, kid_id)) == null);
    const c = WorkflowHandler.callOf(&shard, handler.inspect(testKey(.default, "par")).?, kid_id).?;
    try testing.expectEqual(calls_mod.State.over_budget, c.state);
    try testing.expectEqual(WorkflowHandler.RunStatus.waiting, handler.inspect(testKey(.default, "par")).?.status);
}

test "workflow quota: a step at its namespace's quota is held without a copy, asked again only once the namespace eases, and indexed again from its wait" {
    const Eased = @import("../contract/store.zig").Eased;
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    const store = &shard.defaultPartition().store;
    const key = testKey(.default, "run-h");
    const quota: WorkflowHandler.Hold = .{ .ns = .default, .kind = .quota };
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    createTestRun(&handler, key, "run-h", "test-wf");

    // At its part: no step proposed, no copy taken, out of `to_step`.
    try hq.setForTest(store, .default, 1 << 30, 1 << 30);
    const before = shard.raft_node.log.lastIndex();
    handler.advanceWorkflow(&shard, key);
    try testing.expectEqual(before, shard.raft_node.log.lastIndex());
    try testing.expectEqual(@as(usize, 1), handler.holdCount(quota));
    try testing.expect(!handler.to_step.contains(key));
    try testing.expect(handler.runs.get(key) == null);
    // Passes ask nothing of it: still held, nothing proposed.
    handler.checkPendingActions(&shard);
    handler.advanceStartedRuns(&shard);
    try testing.expectEqual(@as(usize, 1), handler.holdCount(quota));
    try testing.expectEqual(before, shard.raft_node.log.lastIndex());

    // Under the part, but nothing eased it: no poll finds it.
    try hq.setForTest(store, .default, 1 << 30, 0);
    handler.checkPendingActions(&shard);
    try testing.expectEqual(@as(usize, 1), handler.holdCount(quota));
    // Another namespace eased: this one's hold isn't asked.
    var other: Eased = .{};
    other.add(TEST_NS_A.int());
    handler.noteEased(other);
    handler.checkPendingActions(&shard);
    try testing.expectEqual(@as(usize, 1), handler.holdCount(quota));
    // Its own eased: released, back in `to_step` (it waits on nothing).
    var own: Eased = .{};
    own.add(NamespaceId.default.int());
    handler.noteEased(own);
    handler.checkPendingActions(&shard);
    try testing.expectEqual(@as(usize, 0), handler.holdCount(quota));
    try testing.expect(handler.to_step.contains(key));
    try testing.expect(!handler.quota_eased.any());

    // Eased while still at the part: one ask, and it stays held.
    try hq.setForTest(store, .default, 1 << 30, 1 << 30);
    handler.advanceWorkflow(&shard, key);
    try testing.expectEqual(@as(usize, 1), handler.holdCount(quota));
    handler.noteEased(own);
    handler.checkPendingActions(&shard);
    try testing.expectEqual(@as(usize, 1), handler.holdCount(quota));
    try testing.expect(!handler.quota_eased.any());
    // A new term drops the held set and the eased marks: the next leader
    // rebuilds from the store, so nothing stays held on a stale verdict.
    handler.noteEased(own);
    try testing.expectEqual(@as(u64, 1), handler.quota_held_runs);
    handler.clearCaches();
    try testing.expectEqual(@as(usize, 0), handler.holdCount(quota));
    try testing.expectEqual(@as(u64, 0), handler.quota_held_runs);
    try testing.expect(!handler.quota_eased.any());
}

/// The default namespace's quota bound to none, for a test that holds more
/// run history than a namespace with no part bound yet may.
fn noQuotaForTest(store: *Store) void {
    hq.setForTest(store, .default, @import("../settings/machine.zig").NO_QUOTA, 0) catch unreachable;
}

fn quotaTestHandler(handler: *WorkflowHandler, shard: *Shard) void {
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = handler;
}

test "workflow quota: a hold releases past a pass's room over passes, and past the holds a pass clears, each asked next pass, without easing again" {
    const Eased = @import("../contract/store.zig").Eased;
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    quotaTestHandler(&handler, &shard);
    const store = &shard.defaultPartition().store;
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    // More runs under one hold than a pass releases, started under the
    // part and held at it.
    const N = 100;
    var kb: [N][KEY_PREFIX + 8]u8 = undefined;
    for (0..N) |i| {
        var nb: [8]u8 = undefined;
        const k = writeKey(&kb[i], .default, std.fmt.bufPrint(&nb, "q{d}", .{i}) catch unreachable);
        createTestRun(&handler, k, "", "test-wf");
    }
    try hq.setForTest(store, .default, 1 << 30, 1 << 30);
    for (&kb, 0..) |*k, i| {
        var nb: [8]u8 = undefined;
        handler.advanceWorkflow(&shard, k[0 .. KEY_PREFIX + (std.fmt.bufPrint(&nb, "q{d}", .{i}) catch unreachable).len]);
    }
    const quota: WorkflowHandler.Hold = .{ .ns = .default, .kind = .quota };
    try testing.expectEqual(@as(usize, N), handler.holdCount(quota));
    // The shard's gauge counts them.
    try testing.expectEqual(@as(u64, N), handler.quota_held_runs);
    try hq.setForTest(store, .default, 1 << 30, 0);
    var own: Eased = .{};
    own.add(NamespaceId.default.int());
    handler.noteEased(own);
    handler.checkPendingActions(&shard);
    try testing.expectEqual(@as(usize, N - WorkflowHandler.RELEASE_PER_PASS), handler.holdCount(quota));
    try testing.expectEqual(@as(u64, N - WorkflowHandler.RELEASE_PER_PASS), handler.quota_held_runs);
    // Asked again next pass with nothing easing it again, until none is left.
    for (0..4) |_| {
        settleTest(&shard);
        handler.checkPendingActions(&shard);
    }
    try testing.expectEqual(@as(usize, 0), handler.holdCount(quota));
    try testing.expectEqual(@as(usize, 0), handler.held.count());
    try testing.expectEqual(@as(u64, 0), handler.quota_held_runs);

    // More holds clear at once than a pass lists: one run in each of 40
    // namespaces, all eased.
    const M = 40;
    var mk: [M][KEY_PREFIX + 8]u8 = undefined;
    for (0..M) |i| {
        const ns: NamespaceId = .of(@intCast(200 + i));
        var db: [KEY_PREFIX + 7]u8 = undefined;
        createTestDef(&handler, writeKey(&db, ns, "test-wf"), "test-wf", test_workflow_json);
        const k = writeKey(&mk[i], ns, "m");
        createTestRun(&handler, k, "m", "test-wf");
        try hq.setForTest(store, ns, 1 << 30, 1 << 30);
        handler.advanceWorkflow(&shard, k);
    }
    try testing.expectEqual(@as(usize, M), handler.held.count());
    for (0..M) |i| try hq.setForTest(store, .of(@intCast(200 + i)), 1 << 30, 0);
    var all: Eased = .{};
    all.all = true;
    handler.noteEased(all);
    handler.checkPendingActions(&shard);
    try testing.expect(handler.held.count() > 0);
    try testing.expect(handler.held.count() < M);
    settleTest(&shard);
    handler.checkPendingActions(&shard);
    try testing.expectEqual(@as(usize, 0), handler.held.count());
    try testing.expectEqual(@as(u32, 0), handler.held_by.count());
}

/// Run `name` of `test-wf` in the default namespace, created under its
/// quota and then stepped: held, if the namespace is at its quota.
fn quotaTestRun(handler: *WorkflowHandler, shard: *Shard, buf: *[KEY_PREFIX + 8]u8, name: []const u8) []const u8 {
    const k = writeKey(buf, .default, name);
    handler.advanceWorkflow(shard, k);
    return k;
}

/// Run `key` cancelled, as its entry's apply and `afterApply` leave it.
fn quotaTestCancel(handler: *WorkflowHandler, key: []const u8) !void {
    const c: runs_machine.Complete = .{ .status = .cancelled, .output = null, .event = "workflow_cancelled", .detail = "stop", .workflow = "test-wf", .created_ns = handler.appliedRun(key).?.created_ns };
    var buf: [128]u8 = undefined;
    var out: Result = .{};
    try handler.replayComplete(key, c.encode(&buf).?, 7, &out);
    try testing.expect(out.refused() == null);
    handler.runApplied(.workflow_complete, key);
}

test "workflow quota: a namespace's stretch at its quota logs held once and no longer held once, however its runs come and go, and held at most once a QUOTA_LOG_MIN_MS" {
    const Eased = @import("../contract/store.zig").Eased;
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    quotaTestHandler(&handler, &shard);
    const store = &shard.defaultPartition().store;
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    var kb: [6][KEY_PREFIX + 8]u8 = undefined;
    const names = [_][]const u8{ "e0", "e1", "e2", "e3", "e4", "e5" };
    for (names, 0..) |n, i| createTestRun(&handler, writeKey(&kb[i], .default, n), "", "test-wf");
    const quota: WorkflowHandler.Hold = .{ .ns = .default, .kind = .quota };
    var own: Eased = .{};
    own.add(NamespaceId.default.int());
    const t0: i64 = 1_000_000;

    // At the quota: one run held, then another, each pass after: one line.
    try hq.setForTest(store, .default, 1 << 30, 1 << 30);
    _ = quotaTestRun(&handler, &shard, &kb[0], names[0]);
    try testing.expectEqual(@as(usize, 1), handler.holdCount(quota));
    handler.checkPendingActionsAt(&shard, t0);
    try testing.expectEqual(@as(u64, 1), handler.quota_lines);
    _ = quotaTestRun(&handler, &shard, &kb[1], names[1]);
    handler.checkPendingActionsAt(&shard, t0 + 1);
    // Eased but still at it: no line, and its runs stay held.
    handler.noteEased(own);
    handler.checkPendingActionsAt(&shard, t0 + 2);
    try testing.expectEqual(@as(u64, 1), handler.quota_lines);
    try testing.expectEqual(@as(usize, 2), handler.holdCount(quota));

    // Under it and eased: released, and one line saying so.
    try hq.setForTest(store, .default, 1 << 30, 0);
    handler.noteEased(own);
    handler.checkPendingActionsAt(&shard, t0 + 3);
    settleTest(&shard);
    try testing.expectEqual(@as(usize, 0), handler.holdCount(quota));
    try testing.expectEqual(@as(u64, 2), handler.quota_lines);
    // Nothing more while it stays under.
    handler.noteEased(own);
    handler.checkPendingActionsAt(&shard, t0 + 4);
    try testing.expectEqual(@as(u64, 2), handler.quota_lines);

    // At it again inside the interval: held, and nothing logged, either way.
    try hq.setForTest(store, .default, 1 << 30, 1 << 30);
    _ = quotaTestRun(&handler, &shard, &kb[2], names[2]);
    try testing.expectEqual(@as(usize, 1), handler.holdCount(quota));
    handler.checkPendingActionsAt(&shard, t0 + 5);
    try hq.setForTest(store, .default, 1 << 30, 0);
    handler.noteEased(own);
    handler.checkPendingActionsAt(&shard, t0 + 6);
    settleTest(&shard);
    try testing.expectEqual(@as(usize, 0), handler.holdCount(quota));
    try testing.expectEqual(@as(u64, 2), handler.quota_lines);

    // Past the interval since the last "held": said again.
    try hq.setForTest(store, .default, 1 << 30, 1 << 30);
    _ = quotaTestRun(&handler, &shard, &kb[3], names[3]);
    handler.checkPendingActionsAt(&shard, t0 + WorkflowHandler.QUOTA_LOG_MIN_MS);
    try testing.expectEqual(@as(u64, 3), handler.quota_lines);
    // A leader's step-down forgets every stretch.
    handler.clearHeld();
    try testing.expectEqual(@as(u32, 0), handler.quota_episodes.count());
}

test "workflow quota: a stretch whose release takes more than a pass ends once, and its draining list opens no other" {
    const Eased = @import("../contract/store.zig").Eased;
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    quotaTestHandler(&handler, &shard);
    const store = &shard.defaultPartition().store;
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    const N = 100;
    var kb: [N][KEY_PREFIX + 8]u8 = undefined;
    var keys: [N][]const u8 = undefined;
    for (0..N) |i| {
        var nb: [8]u8 = undefined;
        keys[i] = writeKey(&kb[i], .default, std.fmt.bufPrint(&nb, "d{d}", .{i}) catch unreachable);
        createTestRun(&handler, keys[i], "", "test-wf");
    }
    try hq.setForTest(store, .default, 1 << 30, 1 << 30);
    for (keys) |k| handler.advanceWorkflow(&shard, k);
    const quota: WorkflowHandler.Hold = .{ .ns = .default, .kind = .quota };
    try testing.expectEqual(@as(usize, N), handler.holdCount(quota));
    const t0: i64 = 1_000_000;
    handler.checkPendingActionsAt(&shard, t0);
    try testing.expectEqual(@as(u64, 1), handler.quota_lines);

    // Let go past the interval: the first pass ends the stretch, and the
    // passes that drain the rest say nothing more.
    try hq.setForTest(store, .default, 1 << 30, 0);
    var own: Eased = .{};
    own.add(NamespaceId.default.int());
    handler.noteEased(own);
    var now = t0 + 2 * WorkflowHandler.QUOTA_LOG_MIN_MS;
    handler.checkPendingActionsAt(&shard, now);
    try testing.expectEqual(@as(u64, 2), handler.quota_lines);
    try testing.expect(handler.holdCount(quota) > 0);
    while (handler.holdCount(quota) > 0) {
        settleTest(&shard);
        now += 1;
        handler.checkPendingActionsAt(&shard, now);
        try testing.expectEqual(@as(u64, 2), handler.quota_lines);
    }
}

test "workflow quota: a held run cancelled while its namespace is at its quota leaves the stretch open; it ends only once the quota no longer holds" {
    const Eased = @import("../contract/store.zig").Eased;
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    quotaTestHandler(&handler, &shard);
    const store = &shard.defaultPartition().store;
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    var kb: [2][KEY_PREFIX + 8]u8 = undefined;
    const names = [_][]const u8{ "c0", "c1" };
    for (names, 0..) |n, i| createTestRun(&handler, writeKey(&kb[i], .default, n), "", "test-wf");
    const quota: WorkflowHandler.Hold = .{ .ns = .default, .kind = .quota };
    var own: Eased = .{};
    own.add(NamespaceId.default.int());
    const t0: i64 = 1_000_000;

    try hq.setForTest(store, .default, 1 << 30, 1 << 30);
    const k0 = quotaTestRun(&handler, &shard, &kb[0], names[0]);
    handler.checkPendingActionsAt(&shard, t0);
    try testing.expectEqual(@as(u64, 1), handler.quota_lines);
    // Its only held run ends, the namespace still at its quota: the hold
    // goes, the stretch and its silence stay, eased or not.
    try quotaTestCancel(&handler, k0);
    try testing.expectEqual(@as(usize, 0), handler.holdCount(quota));
    try testing.expectEqual(@as(u64, 0), handler.quota_held_runs);
    handler.noteEased(own);
    handler.checkPendingActionsAt(&shard, t0 + 1);
    try testing.expectEqual(@as(u64, 1), handler.quota_lines);
    // Another held in the same stretch: nothing new to say.
    _ = quotaTestRun(&handler, &shard, &kb[1], names[1]);
    try testing.expectEqual(@as(usize, 1), handler.holdCount(quota));
    handler.checkPendingActionsAt(&shard, t0 + 2);
    try testing.expectEqual(@as(u64, 1), handler.quota_lines);
    // That one ends too; then the quota lets go, with no run held: the
    // stretch ends, and says so once.
    try quotaTestCancel(&handler, writeKey(&kb[1], .default, names[1]));
    try testing.expectEqual(@as(usize, 0), handler.holdCount(quota));
    try hq.setForTest(store, .default, 1 << 30, 0);
    handler.checkPendingActionsAt(&shard, t0 + 3);
    // Not eased: not asked.
    try testing.expectEqual(@as(u64, 1), handler.quota_lines);
    handler.noteEased(own);
    handler.checkPendingActionsAt(&shard, t0 + 4);
    try testing.expectEqual(@as(u64, 2), handler.quota_lines);
    handler.noteEased(own);
    handler.checkPendingActionsAt(&shard, t0 + 5);
    try testing.expectEqual(@as(u64, 2), handler.quota_lines);
    // Closed and past the interval: forgotten.
    handler.checkPendingActionsAt(&shard, t0 + WorkflowHandler.QUOTA_LOG_MIN_MS);
    try testing.expectEqual(@as(u32, 0), handler.quota_episodes.count());
}

test "workflow handler: a key in a log line shows its name escaped, so a client's run id can't break the line" {
    var kb: [KEY_PREFIX + 16]u8 = undefined;
    var out: [64]u8 = undefined;
    const line = try std.fmt.bufPrint(&out, "{f}", .{shown(writeKey(&kb, .default, "r\n1\x1b"))});
    try testing.expectEqualStrings("r\\x0a1\\x1b (namespace 1)", line);
}

test "workflow quota: a due timer or signal timeout is held without a copy, and its release arms it again from its wait" {
    const Eased = @import("../contract/store.zig").Eased;
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    quotaTestHandler(&handler, &shard);
    const store = &shard.defaultPartition().store;
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    const timer = testKey(.default, "run-t");
    const signal = testKey(.default, "run-s");
    createTestRun(&handler, timer, "run-t", "test-wf");
    createTestRun(&handler, signal, "run-s", "test-wf");
    const now = @import("stdx").time.milliTimestamp() + 60_000;
    testSetWait(&handler, &shard, timer, .{ .poll = now });
    testSetWait(&handler, &shard, signal, .{ .signal = "go", .due = now });
    try testing.expectEqual(runs_machine.Wait.timer, handler.appliedRun(timer).?.wait);
    try testing.expectEqual(runs_machine.Wait.signal, handler.appliedRun(signal).?.wait);
    try hq.setForTest(store, .default, 1 << 30, 1 << 30);
    const taken = handler.taken;
    const before = shard.raft_node.log.lastIndex();
    handler.checkPendingActionsAt(&shard, now + 1);
    const quota: WorkflowHandler.Hold = .{ .ns = .default, .kind = .quota };
    try testing.expectEqual(@as(usize, 2), handler.holdCount(quota));
    try testing.expectEqual(taken, handler.taken);
    try testing.expectEqual(before, shard.raft_node.log.lastIndex());
    try testing.expect(handler.timers.peek() == null);
    // Released: each timer armed again at its wait's due time, and taken
    // as it fires; nothing else would wake them this term.
    try hq.setForTest(store, .default, 1 << 30, 0);
    var own: Eased = .{};
    own.add(NamespaceId.default.int());
    handler.noteEased(own);
    handler.checkPendingActionsAt(&shard, now + 2);
    try testing.expectEqual(@as(usize, 0), handler.holdCount(quota));
    // Due already, each fires as its armed timer comes up.
    handler.checkPendingActionsAt(&shard, now + 3);
    try testing.expectEqual(taken + 2, handler.taken);
}

test "workflow quota: a run whose call settled is held without a copy at its namespace's quota, and its release looks at its call again" {
    const Eased = @import("../contract/store.zig").Eased;
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    quotaTestHandler(&handler, &shard);
    const store = &shard.defaultPartition().store;
    registerTestAction(&shard, "step-a");
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    const key = testKey(.default, "run-c");
    createTestRun(&handler, key, "run-c", "test-wf");
    handler.advanceWorkflow(&shard, key);
    settleTest(&shard);
    try testing.expectEqual(runs_machine.Wait.call, handler.appliedRun(key).?.wait);
    completeTestAction(&shard, handler.inspect(key).?.pending_action_run_id_owned.?);
    try hq.setForTest(store, .default, 1 << 30, 1 << 30);
    const taken = handler.taken;
    const before = shard.raft_node.log.lastIndex();
    handler.checkPendingActions(&shard);
    const quota: WorkflowHandler.Hold = .{ .ns = .default, .kind = .quota };
    try testing.expectEqual(@as(usize, 1), handler.holdCount(quota));
    try testing.expectEqual(taken, handler.taken);
    try testing.expectEqual(before, shard.raft_node.log.lastIndex());
    try testing.expect(!handler.call_dirty.contains(key));
    handler.checkPendingActions(&shard);
    try testing.expectEqual(taken, handler.taken);
    // Released: back in `call_dirty`, and the call's end moves it on.
    try hq.setForTest(store, .default, 1 << 30, 0);
    var own: Eased = .{};
    own.add(NamespaceId.default.int());
    handler.noteEased(own);
    for (0..2) |_| {
        handler.checkPendingActions(&shard);
        settleTest(&shard);
    }
    try testing.expectEqual(@as(usize, 0), handler.holdCount(quota));
    try testing.expectEqualStrings("step_b", handler.inspect(key).?.current_step_name_owned.?);
}

test "workflow schedule: held at its namespace's quota, a disable clears the hold and its count, and a cleared hold says the next episode again" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    const store = &shard.defaultPartition().store;
    try testing.expectEqual(.created, shard.namespace_handler.applyCreate("a"));
    var out: Result = .{};
    const now = @import("stdx").time.milliTimestamp();
    try handler.replayCreate(testKey(TEST_NS_A, "wf"),
        \\kind: Workflow
        \\name: wf
        \\version: 1.0.0
        \\schedule:
        \\  interval: 1000
        \\start:
        \\  wait_for_signal:
        \\    type: never
        \\  transitions:
        \\    success: flo.Completed
    , now - 10_000, 0, &out);
    const sched = handler.schedules.getPtr(testKey(TEST_NS_A, "wf")).?;
    try hq.setForTest(store, TEST_NS_A, 1 << 30, 1 << 30);
    handler.tickSchedules(&shard);
    try testing.expectEqual(@as(?u64, 1 << 30), sched.quota_hold.share);
    try testing.expect(sched.quota_hold.said);
    try testing.expectEqual(@as(u64, 1), handler.quota_held);
    // Disabled: nothing of the hold is left, counted or said.
    try handler.replayEnabled(testKey(TEST_NS_A, "wf"), &.{0}, now, &out);
    handler.tickSchedules(&shard);
    try testing.expectEqual(@as(?u64, null), sched.quota_hold.share);
    try testing.expect(!sched.quota_hold.said);
    try testing.expectEqual(@as(u64, 0), handler.quota_held);
    // Enabled again, still at the quota: a new episode, said again.
    const said = handler.holds_said;
    try handler.replayEnabled(testKey(TEST_NS_A, "wf"), &.{1}, now - 5_000, &out);
    handler.tickSchedules(&shard);
    try testing.expectEqual(@as(?u64, 1 << 30), sched.quota_hold.share);
    try testing.expectEqual(said + 1, handler.holds_said);
}

test "workflow handler: a bulk delete's answer after apply says more while its pass is incomplete, takes the larger floor, and says more when it finds no mark" {
    const a = testing.allocator;
    var f: bulk.InFlight = .{};
    defer f.deinit(a);
    var res = persistence_mod.Result{ .index = 9 };
    res.putInt(u32, 5);
    res.putInt(u8, 0);
    res.putInt(u32, 1);
    // No mark: apply's answer, but more, so the caller asks again.
    const none = WorkflowHandler.answerAfterApply(&f, &res);
    try testing.expect(none.more);
    try testing.expectEqual(@as(u32, 5), none.deleted);
    try testing.expectEqual(@as(usize, 0), none.orphans_cursor.len);
    // Its mark: a pass not done says more; the larger floor; its cursor.
    f.put(a, try f.reserve(a, "\x00\x00\x00\x01wf", "cur"), 9, 1, false, 7, 3);
    const mid = WorkflowHandler.answerAfterApply(&f, &res);
    try testing.expect(mid.more);
    try testing.expectEqual(@as(u32, 7), mid.orphans_left);
    try testing.expectEqualStrings("cur", mid.orphans_cursor);
    try testing.expectEqual(@as(u32, 3), mid.orphans_taken);
    // Done: apply's more stands.
    f.clear(a);
    f.put(a, try f.reserve(a, "\x00\x00\x00\x01wf", ""), 9, 1, true, 0, 0);
    try testing.expect(!WorkflowHandler.answerAfterApply(&f, &res).more);
}

/// A step that calls itself on success: a lap per call.
const test_loop_json =
    \\{"kind":"Workflow","name":"loop","version":"1.0.0",
    \\"start":{"run":"@actions/a","transitions":{"success":"again"}},
    \\"steps":{"again":{"run":"@actions/a","transitions":{"success":"again","failure":"flo.Failed"}}}}
;

const PacingFixture = struct {
    handler: WorkflowHandler,
    actions: ActionsHandler,
    shard: Shard,

    fn init(self: *PacingFixture, def_json: []const u8, comptime name: []const u8) !void {
        self.handler = WorkflowHandler.init(testing.allocator);
        self.actions = ActionsHandler.init(testing.allocator);
        self.shard = try createTestShard(&self.actions);
        self.handler.store = &self.shard.defaultPartition().store;
        self.handler.history = self.shard.stream_handler;
        self.shard.workflow_handler = &self.handler;
        self.handler.test_now_ms = 1_000_000;
        registerTestAction(&self.shard, "a");
        createTestDef(&self.handler, testKey(.default, name), name, def_json);
    }

    fn deinit(self: *PacingFixture) void {
        destroyTestShard(&self.shard);
        self.actions.deinit();
        self.handler.deinit();
    }

    /// The action run `key`'s step waits on, if any, as applied.
    fn pending(self: *PacingFixture, key: []const u8) ?[]const u8 {
        const rec = runs_machine.runOf(self.handler.defsRead(), key) orelse return null;
        return if (rec.wait == .call) rec.wait_on else null;
    }

    /// Ends the action `key` waits on and lets the handler take its next
    /// lap. Whether a new call went out.
    fn lap(self: *PacingFixture, key: []const u8) bool {
        var was: [64]u8 = undefined;
        const p = self.pending(key) orelse return false;
        @memcpy(was[0..p.len], p);
        completeTestAction(&self.shard, was[0..p.len]);
        self.handler.checkPendingActions(&self.shard);
        settleTest(&self.shard);
        const now = self.pending(key) orelse return false;
        return !std.mem.eql(u8, now, was[0..p.len]);
    }
};

test "workflow pacing: a run's 17th lap inside a second waits for its token, through apply, and nothing is logged while it waits" {
    var f: PacingFixture = undefined;
    try f.init(test_loop_json, "loop");
    defer f.deinit();
    const key = testKey(.default, "r");
    createTestRun(&f.handler, key, "r", "loop");
    f.handler.advanceWorkflow(&f.shard, key);
    settleTest(&f.shard);
    // The first lap called; 15 more are in the bucket, each read back from
    // the step it applied.
    for (0..15) |_| try testing.expect(f.lap(key));
    try testing.expect(!f.lap(key));
    // Put off, and indexed nowhere a pass looks: nothing taken or logged
    // until it is due.
    try testing.expectEqual(@as(usize, 1), f.handler.paced.count());
    try testing.expect(!f.handler.to_step.contains(key));
    try testing.expect(!f.handler.call_dirty.contains(key));
    const taken = f.handler.taken;
    const applied = f.shard.raft_node.last_applied;
    f.handler.checkPendingActions(&f.shard);
    f.handler.advanceStartedRuns(&f.shard);
    try testing.expectEqual(taken, f.handler.taken);
    try testing.expectEqual(applied, f.shard.raft_node.last_applied);
    // A token later it comes back in the same pass as its pop, and its call
    // ends once: one new call, the old one's end settled.
    f.handler.test_now_ms.? += 63;
    try testing.expectEqual(@as(usize, 1), f.handler.popPaced(&f.shard));
    const before = f.pending(key).?;
    var was: [64]u8 = undefined;
    @memcpy(was[0..before.len], before);
    f.handler.checkPendingActions(&f.shard);
    settleTest(&f.shard);
    try testing.expect(!std.mem.eql(u8, f.pending(key).?, was[0..before.len]));
    try testing.expectEqual(@as(usize, 0), f.handler.paced_runs.count());
    // Its stretch opened, said once.
    const run = f.handler.inspect(key).?;
    try testing.expect(run.pace.in_stretch);
    var paced: usize = 0;
    for (run.history.items) |e| paced += @intFromBool(std.mem.eql(u8, e.event_type_owned, "steps_paced"));
    try testing.expectEqual(@as(usize, 1), paced);
}

test "workflow pacing: a definition's lap_rate refills within the deciding leader's max_lap_rate" {
    for ([_]struct { ceiling: u32, back: bool }{ .{ .ceiling = 1000, .back = true }, .{ .ceiling = 16, .back = false } }) |c| {
        var f: PacingFixture = undefined;
        try f.init(
            \\{"kind":"Workflow","name":"loop","version":"1.0.0","lap_rate":1000,
            \\"start":{"run":"@actions/a","transitions":{"success":"again"}},
            \\"steps":{"again":{"run":"@actions/a","transitions":{"success":"again","failure":"flo.Failed"}}}}
        , "loop");
        defer f.deinit();
        f.handler.max_lap_rate = c.ceiling;
        const key = testKey(.default, "r");
        createTestRun(&f.handler, key, "r", "loop");
        f.handler.advanceWorkflow(&f.shard, key);
        settleTest(&f.shard);
        for (0..15) |_| try testing.expect(f.lap(key));
        try testing.expect(!f.lap(key));
        // 2 ms is two laps at 1000/s, none at 16/s.
        f.handler.test_now_ms.? += 2;
        f.handler.clearPaced();
        f.handler.indexKey(&f.handler.call_dirty, key);
        f.handler.checkPendingActions(&f.shard);
        settleTest(&f.shard);
        try testing.expectEqual(c.back, f.handler.paced.count() == 0);
    }
}

test "workflow pacing: a run past its definition's max_steps fails at its next step, saying so" {
    var f: PacingFixture = undefined;
    try f.init(
        \\{"kind":"Workflow","name":"loop","version":"1.0.0","max_steps":3,
        \\"start":{"run":"@actions/a","transitions":{"success":"again"}},
        \\"steps":{"again":{"run":"@actions/a","transitions":{"success":"again","failure":"flo.Failed"}}}}
    , "loop");
    defer f.deinit();
    const key = testKey(.default, "r");
    createTestRun(&f.handler, key, "r", "loop");
    f.handler.advanceWorkflow(&f.shard, key);
    settleTest(&f.shard);
    try testing.expect(f.lap(key));
    try testing.expect(f.lap(key));
    try testing.expect(!f.lap(key));
    const run = f.handler.inspect(key).?;
    // An ended run logs no counters: its status and history say it.
    try testing.expectEqual(WorkflowHandler.RunStatus.failed, run.status);
    const last = run.history.items[run.history.items.len - 1];
    try testing.expectEqualStrings("the run took its definition's max_steps (3)", last.detail_owned);
}

test "workflow pacing: a step-down drops the pace queue; the next decision defers again from the logged bucket, with no burst" {
    var f: PacingFixture = undefined;
    try f.init(test_loop_json, "loop");
    defer f.deinit();
    const key = testKey(.default, "r");
    createTestRun(&f.handler, key, "r", "loop");
    f.handler.advanceWorkflow(&f.shard, key);
    settleTest(&f.shard);
    for (0..15) |_| try testing.expect(f.lap(key));
    try testing.expect(!f.lap(key));
    f.handler.clearCaches();
    try testing.expectEqual(@as(usize, 0), f.handler.paced.count());
    try testing.expectEqual(@as(usize, 0), f.handler.paced_runs.count());
    // As a new leader's walk finds it: its call settled, its bucket dry.
    f.handler.caches_built = true;
    f.handler.indexKey(&f.handler.call_dirty, key);
    f.handler.checkPendingActions(&f.shard);
    settleTest(&f.shard);
    try testing.expectEqual(@as(usize, 1), f.handler.paced.count());
}

test "workflow pacing: a run that ends while put off is dropped when its pace comes due, nothing taken" {
    var f: PacingFixture = undefined;
    try f.init(test_loop_json, "loop");
    defer f.deinit();
    const key = testKey(.default, "r");
    createTestRun(&f.handler, key, "r", "loop");
    f.handler.advanceWorkflow(&f.shard, key);
    settleTest(&f.shard);
    for (0..15) |_| try testing.expect(f.lap(key));
    try testing.expect(!f.lap(key));
    f.handler.endRunForTests(&f.shard, key, .cancelled, "cancelled");
    settleTest(&f.shard);
    const taken = f.handler.taken;
    // Its end was a step logged, so its entry went; the heap's goes at its
    // due, taking nothing back.
    try testing.expectEqual(@as(usize, 0), f.handler.paced_runs.count());
    f.handler.test_now_ms.? += 1_000;
    try testing.expectEqual(@as(usize, 0), f.handler.popPaced(&f.shard));
    try testing.expectEqual(@as(usize, 0), f.handler.paced.count());
    f.handler.checkPendingActions(&f.shard);
    f.handler.advanceStartedRuns(&f.shard);
    try testing.expectEqual(taken, f.handler.taken);
}

test "workflow pacing: 65 runs due are taken back 64 then 1, earliest first" {
    var f: PacingFixture = undefined;
    try f.init(test_loop_json, "loop");
    defer f.deinit();
    var keys: [65][KEY_PREFIX + 8]u8 = undefined;
    var nb: [8]u8 = undefined;
    for (0..65) |i| {
        const name = try std.fmt.bufPrint(&nb, "r{d:0>7}", .{i});
        const k = writeKey(&keys[i], .default, name);
        createTestRun(&f.handler, k, name, "loop");
        f.handler.unindexToStep(k);
        // The first due last.
        f.handler.notePaced(k, 1_000_000 - 100 + @as(i64, @intCast(64 - i)));
    }
    try testing.expectEqual(@as(usize, 64), f.handler.popPaced(&f.shard));
    // The one left is the latest due: run 0.
    try testing.expect(f.handler.paced_runs.get(&keys[0]).?.queued);
    try testing.expect(!f.handler.paced_runs.get(&keys[64]).?.queued);
    try testing.expect(f.handler.to_step.contains(&keys[64]));
    try testing.expectEqual(@as(usize, 1), f.handler.popPaced(&f.shard));
}

test "workflow pacing: a run put off again keeps when this leader first put it off" {
    var f: PacingFixture = undefined;
    try f.init(test_loop_json, "loop");
    defer f.deinit();
    const key = testKey(.default, "r");
    createTestRun(&f.handler, key, "r", "loop");
    f.handler.notePaced(key, 1_000_050);
    f.handler.test_now_ms.? += 30;
    f.handler.notePaced(key, 1_000_090);
    const e = f.handler.paced_runs.get(key).?;
    try testing.expectEqual(@as(?i64, 1_000_000), e.first_seen_ms);
    try testing.expectEqual(@as(i64, 1_000_090), e.due_ms);
}

test "workflow pacing: a run that can't be put off for its pace stays in its index, and the runs are walked" {
    var f: PacingFixture = undefined;
    try f.init(test_loop_json, "loop");
    defer f.deinit();
    const key = testKey(.default, "r");
    createTestRun(&f.handler, key, "r", "loop");
    var failing = std.testing.FailingAllocator.init(testing.allocator, .{ .fail_index = 0 });
    const kept = f.handler.allocator;
    f.handler.allocator = failing.allocator();
    f.handler.notePaced(key, 1_000_050);
    f.handler.allocator = kept;
    try testing.expectEqual(@as(usize, 0), f.handler.paced.count());
    try testing.expect(f.handler.rewatch);
    try testing.expect(f.handler.to_step.contains(key));
}

test "workflow pacing: a halted shard with only paced runs has duty work" {
    var f: PacingFixture = undefined;
    try f.init(test_loop_json, "loop");
    defer f.deinit();
    const key = testKey(.default, "r");
    createTestRun(&f.handler, key, "r", "loop");
    f.handler.unindexToStep(key);
    try testing.expect(!f.handler.hasDutyWork());
    f.handler.notePaced(key, 1_000_050);
    try testing.expect(f.handler.hasDutyWork());
}

test "workflow pacing: a child starts from its parent's bucket, carried by the call, its stored call and its start" {
    var f: PacingFixture = undefined;
    try f.init(test_parent_json, "par-wf");
    defer f.deinit();
    registerTestAction(&f.shard, "step-a");
    createTestDef(&f.handler, testKey(.default, "kid-wf"), "kid-wf", test_kid_json);
    const key = testKey(.default, "par");
    createTestRun(&f.handler, key, "par", "par-wf");
    f.handler.advanceWorkflow(&f.shard, key);
    settleTest(&f.shard);
    f.handler.checkPendingActions(&f.shard);
    settleTest(&f.shard);
    const parent = f.handler.inspect(key).?.*;
    const kid = parent.pending_action_run_id_owned.?;
    // The parent's bucket after its lap: 15 laps.
    try testing.expectEqual(@as(u32, 15_000), parent.pace.tokens_milli);
    const call = WorkflowHandler.callOf(&f.shard, &parent, kid).?;
    try testing.expectEqual(@as(u32, 15_000), call.pace_tokens);
    const rec = runs_machine.parentOf(f.handler.defsRead(), .default, kid).?;
    try testing.expectEqual(@as(u32, 15_000), rec.pace_tokens);
    // Its first lap spends from that, not a full bucket; later passes read
    // their own logged bucket.
    var kb: [KEY_PREFIX + 64]u8 = undefined;
    const kid_key = writeKey(&kb, .default, kid);
    f.handler.advanceStartedRuns(&f.shard);
    settleTest(&f.shard);
    const child = f.handler.inspect(kid_key).?;
    try testing.expectEqual(@as(u32, 14_000), child.pace.tokens_milli);
    try testing.expect(!child.pace_seeded);
}

/// A parent that calls its child again when the child fails.
const test_loop_parent_json =
    \\{"kind":"Workflow","name":"par-wf","version":"1.0.0",
    \\"start":{"run":"@workflow/kid-wf","transitions":{"success":"flo.Completed","failure":"again"}},
    \\"steps":{"again":{"run":"@workflow/kid-wf","transitions":{"success":"flo.Completed","failure":"again"}}}}
;

test "workflow pacing: a child's end carries its pace back to its parent's call, and the parent's lap reads it" {
    var f: PacingFixture = undefined;
    try f.init(test_loop_parent_json, "par-wf");
    defer f.deinit();
    registerTestAction(&f.shard, "step-a");
    createTestDef(&f.handler, testKey(.default, "kid-wf"), "kid-wf", test_kid_json);
    const key = testKey(.default, "par");
    createTestRun(&f.handler, key, "par", "par-wf");
    f.handler.advanceWorkflow(&f.shard, key);
    settleTest(&f.shard);
    f.handler.checkPendingActions(&f.shard);
    settleTest(&f.shard);
    const parent = f.handler.inspect(key).?.*;
    const kid = parent.pending_action_run_id_owned.?;
    var kb: [KEY_PREFIX + 64]u8 = undefined;
    const kid_key = writeKey(&kb, .default, kid);
    // The kid in a paced stretch when it ends.
    f.handler.advanceStartedRuns(&f.shard);
    settleTest(&f.shard);
    {
        const r = f.handler.takeRun(&f.shard, kid_key).?;
        r.pace.paced_ms = 5_000;
        r.pace.unpaced_ms = 7;
        r.pace.in_stretch = true;
        f.handler.completeRun(&f.shard, kid_key, r, .failed, "gone", 0);
        _ = f.handler.commitRun(&f.shard, kid_key);
    }
    settleTest(&f.shard);
    const after = f.handler.inspect(key).?.*;
    const call = WorkflowHandler.callOf(&f.shard, &after, kid).?;
    try testing.expectEqual(@as(u32, 5_000), call.back_paced_ms);
    try testing.expectEqual(@as(u16, 7), call.back_unpaced_ms);
    try testing.expect(call.back_in_stretch);
    // A workflow run's end reports, its bucket with it.
    try testing.expect(call.back_reported);
    // The parent's resume within a second adopts it whole.
    f.handler.checkPendingActions(&f.shard);
    settleTest(&f.shard);
    const par = f.handler.inspect(key).?;
    try testing.expectEqual(@as(u32, 5_000), par.pace.paced_ms);
    try testing.expect(par.pace.in_stretch);
}

test "workflow pacing: an action's end carries no pace" {
    var f: PacingFixture = undefined;
    try f.init(test_loop_json, "loop");
    defer f.deinit();
    const key = testKey(.default, "r");
    createTestRun(&f.handler, key, "r", "loop");
    f.handler.advanceWorkflow(&f.shard, key);
    settleTest(&f.shard);
    const rid = f.pending(key).?;
    var was: [64]u8 = undefined;
    @memcpy(was[0..rid.len], rid);
    completeTestAction(&f.shard, was[0..rid.len]);
    const run = f.handler.inspect(key).?.*;
    const call = WorkflowHandler.callOf(&f.shard, &run, was[0..rid.len]).?;
    try testing.expectEqual(@as(u32, 0), call.back_paced_ms);
    try testing.expectEqual(@as(u16, 0), call.back_unpaced_ms);
    try testing.expect(!call.back_in_stretch);
    // Not reported at all: its caller refills its own bucket, never takes
    // a zero count for one.
    try testing.expect(!call.back_reported);
    try testing.expectEqual(@as(u32, 0), call.back_tokens_milli);
}

test "workflow pacing: a caller resuming from an action keeps its own bucket, not a zero count" {
    var f: PacingFixture = undefined;
    try f.init(test_loop_json, "loop");
    defer f.deinit();
    const key = testKey(.default, "r");
    createTestRun(&f.handler, key, "r", "loop");
    f.handler.advanceWorkflow(&f.shard, key);
    settleTest(&f.shard);
    const rid = f.pending(key).?;
    var was: [64]u8 = undefined;
    @memcpy(was[0..rid.len], rid);
    completeTestAction(&f.shard, was[0..rid.len]);
    f.handler.checkPendingActions(&f.shard);
    settleTest(&f.shard);
    // An action reports nothing: read as a report of 0, the resume would
    // leave its caller dry.
    const run = f.handler.inspect(key).?;
    try testing.expect(run.pace.tokens_milli >= pacing.CAP - 3 * pacing.LAP);
}

test "workflow pacing: only a child workflow's done that its leader marked reporting reports, each check alone" {
    const reported: calls_mod.Call.Value = .{ .kind = .workflow, .caller_run = "p", .caller_workflow = "wf", .step = "s", .target = "kid", .version = "", .input = "{}", .can_wait = true, .state = .done, .attempts = 1, .first_ns = 0, .last_ns = 0, .status = 0, .outcome = "", .result = "", .pace_tokens = 0, .pace_paced_ms = 0, .pace_unpaced_ms = 0, .pace_in_stretch = false, .back_paced_ms = 5_000, .back_unpaced_ms = 0, .back_in_stretch = false, .back_tokens_milli = 2_000, .back_reported = true };
    try testing.expectEqual(pacing.Report{ .tokens_milli = 2_000, .paced_ms = 5_000 }, WorkflowHandler.reportOf(.workflow, reported).?);
    // A child's done not marked: the caller keeps its own bucket, whatever
    // the values say.
    var unmarked = reported;
    unmarked.back_reported = false;
    try testing.expect(WorkflowHandler.reportOf(.workflow, unmarked) == null);
    // Marked, but an action's call: no leader builds one (an action's end
    // is never marked), and the kind alone still refuses it.
    try testing.expect(WorkflowHandler.reportOf(.action, reported) == null);
    // Not a done.
    var refused = reported;
    refused.state = .refused;
    try testing.expect(WorkflowHandler.reportOf(.workflow, refused) == null);
}

test "workflow pacing: a cancel's logged end carries the run's applied bucket" {
    var f: PacingFixture = undefined;
    try f.init(test_loop_json, "loop");
    defer f.deinit();
    const key = testKey(.default, "r");
    createTestRun(&f.handler, key, "r", "loop");
    {
        const r = f.handler.takeRun(&f.shard, key).?;
        f.handler.advanceCopy(&f.shard, key, r);
        r.pace.paced_ms = 7_000;
        r.pace.in_stretch = true;
        _ = f.handler.commitRun(&f.shard, key);
    }
    settleTest(&f.shard);
    var conn = try Connection.init(testing.allocator, -1, 0, 0);
    defer conn.deinit();
    try testing.expect(f.handler.handleCancel(&f.shard, &conn, makeRequest(.workflow_cancel, "r", "")) != null);
    // Its call's clear follows it in the log.
    var i = f.shard.raft_node.log.lastIndex();
    const c = while (i > 0) : (i -= 1) {
        const e = f.shard.raft_node.log.getEntry(i) orelse continue;
        if (e.header.entry_type == @backingInt(entry_mod.EntryType.workflow_complete)) break runs_machine.Complete.parse(e.commandPayload().?.value).?;
    } else return error.NoCancel;
    try testing.expectEqual(@as(u32, 7_000), c.end.paced_ms);
    try testing.expect(c.end.in_stretch);
}

test "workflow pacing: a cancelled run reports its last applied bucket" {
    const p: progress_mod.Progress = .{ .paced_ms = 5_000, .unpaced_ms = 9, .in_stretch = true };
    var buf: [progress_mod.Progress.max_size]u8 = undefined;
    const got = WorkflowHandler.endPaceOf(p.encode(&buf), false);
    try testing.expectEqual(runs_machine.Back{ .paced_ms = 5_000, .unpaced_ms = 9, .in_stretch = true, .tokens_milli = p.lap_tokens_milli }, got);
    // Parked on its own call: its bucket is its callee's, so none comes up.
    try testing.expectEqual(@as(u32, 0), WorkflowHandler.endPaceOf(p.encode(&buf), true).tokens_milli);
    try testing.expectEqual(runs_machine.Back{}, WorkflowHandler.endPaceOf("\x01", false));
}

test "workflow pacing: a run that ends by a step too large to log still reports its pace" {
    var f: PacingFixture = undefined;
    try f.init(test_loop_json, "loop");
    defer f.deinit();
    const key = testKey(.default, "r");
    createTestRun(&f.handler, key, "r", "loop");
    const run = f.handler.takeRun(&f.shard, key).?;
    run.pace.paced_ms = 7_000;
    run.pace.unpaced_ms = 3;
    run.pace.in_stretch = true;
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    _ = try f.handler.proposeTooLarge(&f.shard, run, arena.allocator(), 64 * 1024, 0, WorkflowHandler.STEP_TOO_LARGE);
    f.handler.dropRun(key);
    const e = f.shard.raft_node.log.getEntry(f.shard.raft_node.log.lastIndex()).?;
    const cmd = e.commandPayload().?;
    var diag: wire_schema.Diagnostic = .{};
    const st = try runs_machine.Step.decodeAll(cmd.value, &diag);
    try testing.expectEqual(@as(u8, @backingInt(WorkflowHandler.RunStatus.failed)), st.ends);
    try testing.expectEqual(@as(u32, 7_000), st.end_paced_ms);
    try testing.expectEqual(@as(u16, 3), st.end_unpaced_ms);
    try testing.expect(st.end_in_stretch);
}

test "workflow pacing: a refused or missing child adopts nothing: its call settles with no pace" {
    var f: PacingFixture = undefined;
    try f.init(
        \\{"kind":"Workflow","name":"loop","version":"1.0.0",
        \\"start":{"run":"@workflow/no-such","transitions":{"success":"flo.Completed","failure":"again","target_not_found":"again"}},
        \\"steps":{"again":{"run":"@workflow/no-such","transitions":{"success":"flo.Completed","failure":"again","target_not_found":"again"}}}}
    , "loop");
    defer f.deinit();
    const key = testKey(.default, "r");
    createTestRun(&f.handler, key, "r", "loop");
    f.handler.advanceWorkflow(&f.shard, key);
    settleTest(&f.shard);
    const before = f.handler.inspect(key).?.*;
    const kid = before.pending_action_run_id_owned.?;
    f.handler.checkPendingActions(&f.shard);
    settleTest(&f.shard);
    const settled = f.handler.inspect(key).?.*;
    if (WorkflowHandler.callOf(&f.shard, &settled, kid)) |c| {
        try testing.expectEqual(@as(u32, 0), c.back_paced_ms);
        try testing.expect(!c.back_in_stretch);
    }
    // Its next lap read no report: its own bucket only.
    f.handler.checkPendingActions(&f.shard);
    settleTest(&f.shard);
    const after = f.handler.inspect(key).?;
    try testing.expectEqual(@as(u32, 0), after.pace.paced_ms);
    try testing.expect(!after.pace.in_stretch);
}

test "workflow pacing: a run cancelled while put off, its end not logged by this leader, leaves no pace entry once its pace is due" {
    var f: PacingFixture = undefined;
    try f.init(test_loop_json, "loop");
    defer f.deinit();
    const key = testKey(.default, "r");
    createTestRun(&f.handler, key, "r", "loop");
    f.handler.advanceWorkflow(&f.shard, key);
    settleTest(&f.shard);
    for (0..15) |_| try testing.expect(f.lap(key));
    try testing.expect(!f.lap(key));
    try testing.expectEqual(@as(usize, 1), f.handler.paced_runs.count());
    // A cancel applied as any replica applies one: no step of this leader's.
    const c: runs_machine.Complete = .{ .status = .cancelled, .output = null, .event = "workflow_cancelled", .detail = "stop", .workflow = "loop", .created_ns = f.handler.appliedRun(key).?.created_ns };
    var cb: [256]u8 = undefined;
    var out: Result = .{};
    try f.handler.replayComplete(key, c.encode(&cb).?, 7, &out);
    f.handler.test_now_ms.? += 1_000;
    try testing.expectEqual(@as(usize, 1), f.handler.popPaced(&f.shard));
    try testing.expectEqual(@as(usize, 0), f.handler.paced_runs.count());
    try testing.expect(!f.handler.to_step.contains(key));
}

test "workflow pacing: a caller whose resume from its child ends it carries the child's bucket in its end, not its own from before the call" {
    var f: PacingFixture = undefined;
    try f.init(test_parent_json, "par-wf");
    defer f.deinit();
    registerTestAction(&f.shard, "step-a");
    createTestDef(&f.handler, testKey(.default, "kid-wf"), "kid-wf", test_kid_json);
    const key = testKey(.default, "par");
    createTestRun(&f.handler, key, "par", "par-wf");
    f.handler.advanceWorkflow(&f.shard, key);
    settleTest(&f.shard);
    f.handler.checkPendingActions(&f.shard);
    settleTest(&f.shard);
    const kid = (f.handler.inspect(key).?.*).pending_action_run_id_owned.?;
    var kb: [KEY_PREFIX + 64]u8 = undefined;
    const kid_key = writeKey(&kb, .default, kid);
    f.handler.advanceStartedRuns(&f.shard);
    settleTest(&f.shard);
    {
        // The kid ends failed, its bucket nearly dry and its stretch open.
        const r = f.handler.takeRun(&f.shard, kid_key).?;
        r.pace.tokens_milli = 3_000;
        r.pace.paced_ms = 5_000;
        r.pace.in_stretch = true;
        f.handler.completeRun(&f.shard, kid_key, r, .failed, "gone", 0);
        _ = f.handler.commitRun(&f.shard, kid_key);
    }
    settleTest(&f.shard);
    // The parent's failure transition ends it on this resume.
    f.handler.checkPendingActions(&f.shard);
    settleTest(&f.shard);
    try testing.expectEqual(WorkflowHandler.RunStatus.failed, f.handler.inspect(key).?.status);
    // Its ending step: the kid's bucket after the kid's own ending lap (3
    // laps less one) and its paced time, the parent's 15 laps from before
    // its call gone.
    const raft = f.shard.raft_node;
    var i = raft.log.lastIndex();
    const st = while (i > 0) : (i -= 1) {
        const e = raft.log.getEntry(i) orelse continue;
        if (e.header.entry_type != @backingInt(entry_mod.EntryType.workflow_step)) continue;
        const cmd = e.commandPayload() orelse continue;
        if (!std.mem.eql(u8, cmd.key, key)) continue;
        var diag: wire_schema.Diagnostic = .{};
        break try runs_machine.Step.decodeAll(cmd.value, &diag);
    } else return error.NoEndingStep;
    try testing.expect(st.ends != 0);
    try testing.expectEqual(@as(u32, 2_000), st.end_tokens_milli);
    try testing.expectEqual(@as(u32, 5_000), st.end_paced_ms);
    try testing.expect(st.end_in_stretch);
}

test "workflow pacing: a caller ending on its resume that crosses the window on the adopt ends as its transition says, carrying the adopted bucket" {
    var f: PacingFixture = undefined;
    try f.init(test_parent_json, "par-wf");
    defer f.deinit();
    registerTestAction(&f.shard, "step-a");
    createTestDef(&f.handler, testKey(.default, "kid-wf"), "kid-wf", test_kid_json);
    const key = testKey(.default, "par");
    createTestRun(&f.handler, key, "par", "par-wf");
    // The parent already at the cap: its next catch takes the child's whole.
    {
        const r = f.handler.takeRun(&f.shard, key).?;
        f.handler.advanceCopy(&f.shard, key, r);
        // After its lap, which would reset a pace planted before it.
        r.pace.paced_ms = pacing.ADOPT_CAP_MS;
        r.pace.in_stretch = true;
        _ = f.handler.commitRun(&f.shard, key);
    }
    settleTest(&f.shard);
    f.handler.checkPendingActions(&f.shard);
    settleTest(&f.shard);
    const kid = (f.handler.inspect(key).?.*).pending_action_run_id_owned.?;
    var kb: [KEY_PREFIX + 64]u8 = undefined;
    const kid_key = writeKey(&kb, .default, kid);
    f.handler.advanceStartedRuns(&f.shard);
    settleTest(&f.shard);
    {
        // The kid ends failed at its window, its bucket dry.
        const r = f.handler.takeRun(&f.shard, kid_key).?;
        r.pace.tokens_milli = 0;
        r.pace.paced_ms = pacing.SPIN_MS + 50;
        r.pace.in_stretch = true;
        r.lap_decided = true;
        f.handler.completeRun(&f.shard, kid_key, r, .failed, "spun", 0);
        _ = f.handler.commitRun(&f.shard, kid_key);
    }
    settleTest(&f.shard);
    // The parent's failure transition ends it on this resume, and the adopt
    // crosses its window: it ends as its transition says, and its end
    // carries the bucket it took over, not its own from before its call.
    f.handler.checkPendingActions(&f.shard);
    settleTest(&f.shard);
    const run = f.handler.inspect(key).?;
    try testing.expectEqual(WorkflowHandler.RunStatus.failed, run.status);
    const raft = f.shard.raft_node;
    var i = raft.log.lastIndex();
    const st = while (i > 0) : (i -= 1) {
        const e = raft.log.getEntry(i) orelse continue;
        if (e.header.entry_type != @backingInt(entry_mod.EntryType.workflow_step)) continue;
        const cmd = e.commandPayload() orelse continue;
        if (!std.mem.eql(u8, cmd.key, key)) continue;
        var diag: wire_schema.Diagnostic = .{};
        break try runs_machine.Step.decodeAll(cmd.value, &diag);
    } else return error.NoEndingStep;
    try testing.expect(st.ends != 0);
    try testing.expectEqual(@as(u32, 0), st.end_tokens_milli);
    try testing.expect(st.end_paced_ms >= pacing.SPIN_MS);
    try testing.expect(st.end_in_stretch);
}

const RateClock = struct {
    var ms: u64 = 1_000;
    fn now() u64 {
        return ms;
    }
};

fn rateTestShard(handler: *WorkflowHandler, actions: *ActionsHandler) !Shard {
    var shard = try createTestShard(actions);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    RateClock.ms = 1_000;
    handler.mono_ms = RateClock.now;
    handler.test_start_rate_off = false;
    return shard;
}

test "workflow start rate: a new namespace starts with its burst, and every start passes the shard's bucket" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try rateTestShard(&handler, &actions);
    defer destroyTestShard(&shard);
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    handler.start_limits = .{ .rate = 100, .burst = 5, .shard_rate = 10, .shard_burst = 2 };
    handler.leadCaches(shard.raft_node.current_term);

    // The shard's bucket is empty at ready: the namespace's burst doesn't
    // pass it, and the wait is the shard's, 1000 / 10 ms on.
    try testing.expectError(error.StartRate, handler.proposeStart(&shard, .default, "r1", "test-wf", "latest", "{}", null, "workflow_started", null));
    try testing.expectEqual(@as(?i64, 1_100), handler.takeRateWait());
    RateClock.ms = 1_100;
    _ = try handler.proposeStart(&shard, .default, "r1", "test-wf", "latest", "{}", null, "workflow_started", null);
    // The shard's one token spent: the wait is the shard's refill.
    try testing.expectError(error.StartRate, handler.proposeStart(&shard, .default, "r2", "test-wf", "latest", "{}", null, "workflow_started", null));
    try testing.expectEqual(@as(?i64, 1_200), handler.takeRateWait());
    RateClock.ms = 1_200;
    _ = try handler.proposeStart(&shard, .default, "r2", "test-wf", "latest", "{}", null, "workflow_started", null);
    _ = shard.applyCommitted();
    // Logged: the bucket each start left, which a new leader seeds from:
    // its burst of 5, less two, refilled one in the 100 ms between at the
    // shard's 10 a second, to which the namespace's rate is clamped.
    try testing.expectEqual(@as(?u32, 4 * start_rate.START), start_rate.decode(runs_machine.startRateOf(handler.defsRead(), .default).?));

    // A new term, ready at 5_000: the logged bucket refills from then, not
    // from a new namespace's burst, and the shard's starts empty again.
    RateClock.ms = 5_000;
    handler.rateBegin(shard.raft_node.current_term);
    RateClock.ms = 5_050;
    try testing.expectError(error.StartRate, handler.proposeStart(&shard, .default, "r3", "test-wf", "latest", "{}", null, "workflow_started", null));
    try testing.expectEqual(@as(?i64, 5_100), handler.takeRateWait());
    RateClock.ms = 5_100;
    _ = try handler.proposeStart(&shard, .default, "r3", "test-wf", "latest", "{}", null, "workflow_started", null);
}

test "workflow start rate: a start the log refuses gives both its tokens back" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try rateTestShard(&handler, &actions);
    defer destroyTestShard(&shard);
    shard.workflow_handler = &handler;
    handler.start_limits = .{ .rate = 1000, .burst = 1, .shard_rate = 1000, .shard_burst = 1 };
    handler.leadCaches(shard.raft_node.current_term);
    RateClock.ms = 2_000;
    // An input past the entry's room: refused after the rate took its
    // tokens.
    const big: [70_000]u8 = @splat('x');
    try testing.expectError(error.PayloadTooLarge, handler.proposeStart(&shard, .default, "r1", "test-wf", "latest", &big, null, "workflow_started", null));
    // Both still hold their one token.
    _ = try handler.proposeStart(&shard, .default, "r1", "test-wf", "latest", "{}", null, "workflow_started", null);
}

test "workflow start rate: a trigger held partway reads on from its last start, and passes no record over" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try rateTestShard(&handler, &actions);
    defer destroyTestShard(&shard);
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "wf"), "wf", "{\"kind\":\"Workflow\",\"name\":\"wf\",\"version\":\"1\",\"trigger\":{\"stream\":\"events\",\"batch_timeout_ms\":1000},\"start\":{\"wait_for_signal\":{\"type\":\"never\"},\"transitions\":{\"success\":\"flo.Completed\"}}}");
    const t = handler.stream_triggers.getPtr(testKey(.default, "wf")).?;
    handler.start_limits = .{ .rate = 1000, .burst = 2, .shard_rate = 1000, .shard_burst = 1000 };
    handler.rateBegin(shard.raft_node.current_term);
    handler.rate_shard.bucket.tokens_milli = 1000 * start_rate.START;
    try handler.rate_ns.put(allocator, NamespaceId.default.int(), .{ .bucket = .{ .tokens_milli = 2 * start_rate.START, .since_ms = 1_000 } });

    const ids = [_]StreamID{ .{ .timestamp_ms = 10, .sequence = 0 }, .{ .timestamp_ms = 11, .sequence = 0 }, .{ .timestamp_ms = 12, .sequence = 0 }, .{ .timestamp_ms = 13, .sequence = 0 }, .{ .timestamp_ms = 14, .sequence = 0 } };
    const payloads = [_][]const u8{ "{}", "{}", "{}", "{}", "{}" };
    const read: WorkflowHandler.ReadStream = .{ .ns = .default, .made = 1, .name = "events" };
    const before = shard.raft_node.log.lastIndex();
    const took = handler.takeRecords(&shard, testKey(.default, "wf"), t, read, &payloads, &ids, ids[4], 10);
    // Two started; the third held, not passed over: the read goes on from
    // the second, so neither is proposed again.
    try testing.expectEqual(WorkflowHandler.Took{ .starts = 2, .events = 2, .stop = .rate }, took);
    try testing.expectEqual(before + 2, shard.raft_node.log.lastIndex());
    try testing.expect(t.proposed.?.at.eql(ids[1]));
    try testing.expect(t.proposed.?.chain.eql(ids[1]));
    try testing.expectEqual(@as(?i64, 1_001), handler.takeRateWait());
}

/// A trigger with events to read, and the starts it proposes read back from
/// the log: nothing applies.
const TriggerRig = struct {
    handler: WorkflowHandler,
    actions: ActionsHandler,
    shard: Shard,
    key: []const u8,
    before: u64,

    const READ: WorkflowHandler.ReadStream = .{ .ns = .default, .made = 1, .name = "events" };

    fn init(rig: *TriggerRig, comptime batch: []const u8) !void {
        const allocator = testing.allocator;
        rig.handler = WorkflowHandler.init(allocator);
        rig.actions = ActionsHandler.init(allocator);
        rig.shard = try rateTestShard(&rig.handler, &rig.actions);
        rig.handler.test_start_rate_off = true;
        rig.shard.workflow_handler = &rig.handler;
        rig.key = testKey(.default, "wf");
        createTestDef(&rig.handler, rig.key, "wf", "{\"kind\":\"Workflow\",\"name\":\"wf\",\"version\":\"1\",\"trigger\":{\"stream\":\"events\",\"batch_size\":" ++ batch ++ "},\"start\":{\"wait_for_signal\":{\"type\":\"never\"},\"transitions\":{\"success\":\"flo.Completed\"}}}");
        rig.before = rig.shard.raft_node.log.lastIndex();
    }

    fn deinit(rig: *TriggerRig) void {
        destroyTestShard(&rig.shard);
        rig.actions.deinit();
        rig.handler.deinit();
    }

    fn trigger(rig: *TriggerRig) *WorkflowHandler.StreamTriggerState {
        return rig.handler.stream_triggers.getPtr(rig.key).?;
    }

    /// One read of `payloads`, event `i` at `idOf(i)`, from `from` on.
    fn take(rig: *TriggerRig, payloads: []const []const u8, from: usize, most: usize) !WorkflowHandler.Took {
        const ids = try testing.allocator.alloc(StreamID, payloads.len);
        defer testing.allocator.free(ids);
        for (ids, 0..) |*id, i| id.* = idOf(i);
        return rig.handler.takeRecords(&rig.shard, rig.key, rig.trigger(), READ, payloads[from..], ids[from..], ids[ids.len - 1], most);
    }

    fn idOf(i: usize) StreamID {
        return .{ .timestamp_ms = 10 + i, .sequence = 0 };
    }

    fn proposed(rig: *TriggerRig) usize {
        return @intCast(rig.shard.raft_node.log.lastIndex() - rig.before);
    }

    /// The `n`th start proposed, copied into `buf`.
    fn startAt(rig: *TriggerRig, n: usize, buf: []u8) runs_machine.Start {
        const e = rig.shard.raft_node.log.getEntryCopy(rig.before + 1 + n, buf).?;
        return runs_machine.Start.parse(entry_mod.CommandPayload.deserialize(e.payload).?.value).?;
    }
};

test "workflow trigger: a batch ends by its bytes too: every event in one run, in order, and its run can pass its whole input to a step" {
    var rig: TriggerRig = undefined;
    try rig.init("100");
    defer rig.deinit();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var payloads: [100][]const u8 = undefined;
    for (&payloads, 0..) |*p, i| p.* = try std.fmt.allocPrint(arena.allocator(), "{{\"i\":{d},\"x\":\"{s}\"}}", .{ i, @as([685]u8, @splat('x')) });
    try testing.expectEqual(WorkflowHandler.Took{ .starts = 2, .events = 100 }, try rig.take(&payloads, 0, 10));
    try testing.expectEqual(@as(usize, 2), rig.proposed());
    const buf = try arena.allocator().alloc(u8, limits.MAX_LOG_ENTRY_PAYLOAD);
    var i: usize = 0;
    var after: StreamID = .{ .timestamp_ms = 0, .sequence = 0 };
    for (0..2) |n| {
        const start = rig.startAt(n, buf);
        try testing.expect(start.input.len <= WorkflowHandler.BATCH_BYTES);
        const read = try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), start.input, .{});
        for (read.array.items) |event| {
            try testing.expectEqual(@as(i64, @intCast(i)), event.object.get("i").?.integer);
            i += 1;
        }
        // Each goes on from the one before.
        const at = start.trigger.?;
        try testing.expect(after.eql(.{ .timestamp_ms = at.after_ts, .sequence = at.after_seq }));
        after = .{ .timestamp_ms = at.ts, .sequence = at.seq };
        try testing.expect(after.eql(TriggerRig.idOf(i - 1)));
    }
    try testing.expectEqual(payloads.len, i);
}

test "workflow trigger: a batch of exactly the most is one run, and a byte more is two" {
    for ([_]usize{ 0, 1 }) |over| {
        var rig: TriggerRig = undefined;
        try rig.init("10");
        defer rig.deinit();
        // `["a…","b…"]`
        var a: [30_000]u8 = @splat('a');
        var b: [WorkflowHandler.BATCH_BYTES]u8 = @splat('b');
        const rest = WorkflowHandler.BATCH_BYTES - a.len - "[\"\",\"\"]".len + over;
        const took = try rig.take(&.{ &a, b[0..rest] }, 0, 10);
        try testing.expectEqual(WorkflowHandler.Took{ .starts = 1 + over, .events = 2 }, took);
        var buf: [80_000]u8 = undefined;
        if (over == 0) try testing.expectEqual(WorkflowHandler.BATCH_BYTES, rig.startAt(0, &buf).input.len);
        // The same as JSON, whose size is known unparsed.
        var json: TriggerRig = undefined;
        try json.init("10");
        defer json.deinit();
        a[0] = '"';
        a[a.len - 1] = '"';
        const n = rest + 4;
        b[0] = '"';
        b[n - 1] = '"';
        const same = try json.take(&.{ &a, b[0..n] }, 0, 10);
        try testing.expectEqual(WorkflowHandler.Took{ .starts = 1 + over, .events = 2 }, same);
    }
}

test "workflow trigger: a batch of the most fits the call of a step, whatever the names" {
    const long: [1024]u8 = @splat('n');
    const input: [WorkflowHandler.BATCH_BYTES]u8 = @splat('x');
    var call: ae.Call.Value = .{
        .ns = std.math.maxInt(u32),
        .kind = .action,
        .caller_run = long[0..ae.MAX_RUN_ID],
        .caller_workflow = long[0..WorkflowHandler.MAX_WORKFLOW_NAME_LEN],
        .step = long[0..parser.MAX_NAME],
        .target = long[0..ae.MAX_ACTION_NAME],
        .version = long[0..parser.MAX_VERSION],
        .run = long[0..ae.MAX_RUN_ID],
        .input = &input,
        .can_wait = true,
        .pace_tokens = 0,
        .pace_paced_ms = 0,
        .pace_unpaced_ms = 0,
        .pace_in_stretch = false,
    };
    try testing.expectEqual(WorkflowHandler.MAX_LOGGED_CALL, try ae.Call.encodedSize(call));
    call.kind = .workflow;
    try testing.expectEqual(WorkflowHandler.MAX_LOGGED_CALL, try ae.Call.encodedSize(call));
}

test "workflow trigger: the longest event starts a run with its input whole, alone or in a batch" {
    inline for (.{ "1", "5" }) |batch| {
        var rig: TriggerRig = undefined;
        try rig.init(batch);
        defer rig.deinit();
        const alone = batch[0] == '1';
        // JSON, so a batch takes it as it is.
        var event: [WorkflowHandler.EVENT_LIMIT]u8 = @splat('x');
        const len = if (alone) event.len else event.len - 2;
        event[0] = '"';
        event[len - 1] = '"';
        try testing.expectEqual(WorkflowHandler.Took{ .starts = 1, .events = 1 }, try rig.take(&.{event[0..len]}, 0, 10));
        var buf: [80_000]u8 = undefined;
        const start = rig.startAt(0, &buf);
        try testing.expectEqual(runs_machine.RunStatus.running, start.status);
        try testing.expectEqualStrings(event[0..len], if (alone) start.input else start.input[1 .. start.input.len - 1]);
    }
}

test "workflow trigger: events too large for a run make one failed run that says which, and the ones beside them start theirs, in order" {
    var rig: TriggerRig = undefined;
    try rig.init("10");
    defer rig.deinit();
    // Each byte of these takes six in a JSON string.
    const small_bad: [11_000]u8 = @splat(1);
    const bad: [12_000]u8 = @splat(1);
    const events = [_][]const u8{ "{\"a\":1}", "2", &small_bad, &bad, &small_bad, "{\"a\":3}" };
    try testing.expectEqual(WorkflowHandler.Took{ .starts = 3, .events = 6 }, try rig.take(&events, 0, 10));
    var buf: [80_000]u8 = undefined;
    const first = rig.startAt(0, &buf);
    try testing.expectEqualStrings("[{\"a\":1},\"2\"]", first.input);
    try testing.expectEqual(@as(u64, 11), first.trigger.?.ts);
    const failed = rig.startAt(1, &buf);
    try testing.expectEqual(runs_machine.RunStatus.failed, failed.status);
    try testing.expectEqualStrings("{}", failed.input);
    try testing.expectEqualStrings("trigger_started", failed.event);
    try testing.expectEqualStrings("events too large for a run's input: 3 from 12-0 to 14-0 of stream \"events\", the largest 72004 bytes, at most 65515 fit", failed.reason);
    try testing.expectEqual(@as(u64, 14), failed.trigger.?.ts);
    try testing.expectEqual(@as(u64, 11), failed.trigger.?.after_ts);
    const last = rig.startAt(2, &buf);
    try testing.expectEqualStrings("[{\"a\":3}]", last.input);
    try testing.expectEqual(@as(u64, 14), last.trigger.?.after_ts);
}

test "workflow trigger: a read that ends in events too large says so in that read, and its place is at their last" {
    var rig: TriggerRig = undefined;
    try rig.init("10");
    defer rig.deinit();
    const bad: [12_000]u8 = @splat(1);
    try testing.expectEqual(WorkflowHandler.Took{ .starts = 2, .events = 3 }, try rig.take(&.{ "1", &bad, &bad }, 0, 10));
    try testing.expect(rig.trigger().proposed.?.chain.eql(TriggerRig.idOf(2)));
}

test "workflow trigger: an event full of control bytes starts its run alone, and in a batch is a failed run while its neighbours start" {
    const bad: [12_000]u8 = @splat(1);
    var buf: [80_000]u8 = undefined;
    {
        var rig: TriggerRig = undefined;
        try rig.init("1");
        defer rig.deinit();
        try testing.expectEqual(WorkflowHandler.Took{ .starts = 1, .events = 1 }, try rig.take(&.{&bad}, 0, 10));
        const start = rig.startAt(0, &buf);
        try testing.expectEqual(runs_machine.RunStatus.running, start.status);
        try testing.expectEqualStrings(&bad, start.input);
    }
    var rig: TriggerRig = undefined;
    try rig.init("2");
    defer rig.deinit();
    try testing.expectEqual(WorkflowHandler.Took{ .starts = 3, .events = 3 }, try rig.take(&.{ "{}", &bad, "[]" }, 0, 10));
    for ([_][]const u8{ "[{}]", "{}", "[[]]" }, 0..) |input, n| {
        const start = rig.startAt(n, &buf);
        try testing.expectEqualStrings(input, start.input);
        try testing.expectEqual(if (n == 1) runs_machine.RunStatus.failed else .running, start.status);
    }
}

test "workflow trigger: once a tick's parsing is done, what a read has so far goes, a batch or a failed run, and none of it is parsed again" {
    const good: [8_000]u8 = @splat('"');
    var json = good;
    @memset(json[1 .. json.len - 1], 'x');
    const bad: [6_000]u8 = @splat(1);
    // As a string the bad ones take 36,002 bytes, so two don't share a run;
    // a longer one can't be in any.
    const worse: [12_000]u8 = @splat(1);
    for ([_][]const u8{ &json, &worse }, [_]usize{ 4, 3 }, [_]usize{ 30_000, 30_000 }) |event, fits, budget| {
        var rig: TriggerRig = undefined;
        try rig.init("10");
        defer rig.deinit();
        rig.handler.parse_left = budget;
        const events: [6][]const u8 = @splat(event);
        try testing.expectEqual(WorkflowHandler.Took{ .starts = 1, .events = fits, .stop = .most }, try rig.take(&events, 0, 10));
        try testing.expectEqual(@as(usize, 0), rig.handler.parse_left);
        try testing.expect(rig.trigger().proposed.?.at.eql(TriggerRig.idOf(fits - 1)));
        // The next tick's goes on after them.
        rig.handler.parse_left = WorkflowHandler.PARSE_BYTES;
        try testing.expectEqual(WorkflowHandler.Took{ .starts = 1, .events = 6 - fits }, try rig.take(&events, fits, 10));
        try testing.expectEqual(WorkflowHandler.PARSE_BYTES - (6 - fits) * event.len, rig.handler.parse_left);
    }
    // One parsed that has no room in the batch before it starts the next.
    var rig: TriggerRig = undefined;
    try rig.init("10");
    defer rig.deinit();
    rig.handler.parse_left = 12_000;
    try testing.expectEqual(WorkflowHandler.Took{ .starts = 2, .events = 2, .stop = .most }, try rig.take(&.{ &bad, &bad, &bad }, 0, 10));
}

test "workflow trigger: an event that can't go in a batch for its bytes, or for the batch's number, isn't parsed for it" {
    const event = "\"" ++ @as([40_000]u8, @splat('x')) ++ "\"";
    var rig: TriggerRig = undefined;
    try rig.init("2");
    defer rig.deinit();
    try testing.expectEqual(WorkflowHandler.Took{ .starts = 1, .events = 1, .stop = .most }, try rig.take(&.{ event, event }, 0, 1));
    try testing.expectEqual(WorkflowHandler.PARSE_BYTES - event.len, rig.handler.parse_left);
    rig.handler.parse_left = 1_000;
    try testing.expectEqual(WorkflowHandler.Took{ .starts = 1, .events = 2, .stop = .most }, try rig.take(&.{ "1", "2", "3" }, 0, 1));
    try testing.expectEqual(@as(usize, 998), rig.handler.parse_left);
}

test "workflow trigger: the failed run held by the start rate leaves its events to be read again" {
    var rig: TriggerRig = undefined;
    try rig.init("10");
    defer rig.deinit();
    rig.handler.test_start_rate_off = false;
    rig.handler.start_limits = .{ .rate = 1000, .burst = 1, .shard_rate = 1000, .shard_burst = 1 };
    rig.handler.rateBegin(rig.shard.raft_node.current_term);
    const bad: [12_000]u8 = @splat(1);
    try testing.expectEqual(WorkflowHandler.Took{ .stop = .rate }, try rig.take(&.{&bad}, 0, 10));
    _ = rig.handler.takeRateWait();
    try testing.expectEqual(@as(usize, 0), rig.proposed());
    try testing.expect(rig.trigger().proposed == null);
    RateClock.ms = 2_000;
    try testing.expectEqual(WorkflowHandler.Took{ .starts = 1, .events = 1 }, try rig.take(&.{&bad}, 0, 10));
}

test "workflow trigger: a read starts no more runs than there is room for, and goes on after the last" {
    var rig: TriggerRig = undefined;
    try rig.init("10");
    defer rig.deinit();
    const big: [30_000]u8 = @splat('x');
    const events = [_][]const u8{ &big, &big, &big };
    try testing.expectEqual(WorkflowHandler.Took{ .starts = 2, .events = 2, .stop = .most }, try rig.take(&events, 0, 2));
    try testing.expect(rig.trigger().proposed.?.at.eql(TriggerRig.idOf(1)));
    try testing.expectEqual(WorkflowHandler.Took{ .starts = 1, .events = 1 }, try rig.take(&events, 2, 2));
    try testing.expectEqual(@as(usize, 3), rig.proposed());
}

test "workflow trigger: with no memory its events wait, longer each time, and are then read again: none is skipped" {
    inline for (.{ "1", "10" }) |batch| {
        var rig: TriggerRig = undefined;
        try rig.init(batch);
        defer rig.deinit();
        var registry = metrics_registry.MetricsRegistry.init(testing.allocator);
        defer registry.deinit();
        rig.shard.metrics_registry = &registry;
        // Long enough that its entry is made in a buffer of its own.
        const event = "{\"a\":\"" ++ @as([2_000]u8, @splat('x')) ++ "\"}";
        const t = rig.trigger();
        const term = rig.shard.raft_node.current_term;
        for ([_]i64{ 1_000, 2_000, 4_000, 8_000, 16_000, 30_000, 30_000 }, 1..) |wait, n| {
            var none = testing.FailingAllocator.init(testing.allocator, .{ .fail_index = 0 });
            rig.handler.allocator = none.allocator();
            const took = try rig.take(&.{event}, 0, 10);
            rig.handler.allocator = testing.allocator;
            try testing.expectEqual(WorkflowHandler.Took{ .stop = .held }, took);
            try testing.expect(t.proposed == null);
            try testing.expectEqual(@as(u64, n), registry.workflow.snapshot().trigger_reads_held[@backingInt(metrics_registry.TriggerHeldBy.memory)]);
            const now = rig.handler.triggerNowMs();
            try testing.expect(t.read_hold.waiting(term, now + wait - 1));
            try testing.expect(!t.read_hold.waiting(term, now + wait));
        }
        try testing.expectEqual(@as(usize, 0), rig.proposed());
        try testing.expectEqual(WorkflowHandler.Took{ .starts = 1, .events = 1 }, try rig.take(&.{event}, 0, 10));
        try testing.expect(!t.read_hold.waiting(term, rig.handler.triggerNowMs()));
    }
}

test "workflow trigger: one that waits after a failed start isn't read for again until then, and is said once a minute" {
    var hold: WorkflowHandler.ReadHold = .{};
    try testing.expect(hold.failed(1, 1_000));
    try testing.expect(!hold.failed(1, 60_999));
    try testing.expect(hold.failed(1, 61_000));
    // A new term begins its waits again; what was said stands.
    try testing.expect(!hold.waiting(2, 61_001));
    try testing.expect(!hold.failed(2, 61_002));

    var rig: TriggerRig = undefined;
    try rig.init("1");
    defer rig.deinit();
    var line: start_line.Line = .{};
    const t = rig.trigger();
    try testing.expectEqual(.no, rig.handler.triggerHeld(&rig.shard, &line, t));
    rig.handler.holdReads(&rig.shard, t, error.OutOfMemory);
    try testing.expectEqual(.bound, rig.handler.triggerHeld(&rig.shard, &line, t));
    RateClock.ms += 1_000;
    try testing.expectEqual(.no, rig.handler.triggerHeld(&rig.shard, &line, t));
}

test "workflow trigger: a start that gives a trigger's place with another event, or its event with none, is refused before it is logged" {
    var rig: TriggerRig = undefined;
    try rig.init("1");
    defer rig.deinit();
    const at: runs_machine.TriggerAt = .{ .ns = 1, .made = 1, .stream = "events", .ts = 1, .seq = 0, .after_ts = 0, .after_seq = 0 };
    try testing.expectError(error.NotATriggersStart, rig.handler.proposeStart(&rig.shard, .default, "r", "wf", "latest", "{}", null, "workflow_started", at));
    try testing.expectError(error.NotATriggersStart, rig.handler.proposeStart(&rig.shard, .default, "r", "wf", "latest", "{}", null, "trigger_started", null));
    try testing.expectEqual(@as(usize, 0), rig.proposed());
}

test "workflow trigger: the reserve a trigger's or schedule's start is held for covers its longest key" {
    var rig: TriggerRig = undefined;
    try rig.init("1");
    defer rig.deinit();
    const stream: [parser.MAX_TRIGGER_STREAM]u8 = @splat('s');
    var kb: [runs_machine.MAX_TRIGGER_KEY]u8 = undefined;
    const most = std.math.maxInt(u64);
    var t = rig.trigger().*;
    t.stream_name_owned = &stream;
    const key = try std.fmt.bufPrint(&kb, "_trigger:{d}:{d}:{s}@{d}:{d}", .{ @as(u32, std.math.maxInt(u32)), most, &stream, most, most });
    try testing.expectEqual(kb.len, key.len);
    const id: [run_id_mod.MAX_ID_LEN]u8 = @splat('r');
    try testing.expect(WorkflowHandler.sourceReserve(&t) >= runs_machine.startReserve(.default, &id, "wf", "", key));

    const wf: [WorkflowHandler.MAX_WORKFLOW_NAME_LEN]u8 = @splat('w');
    try dueSchedule(&rig.handler, .default, "wf1");
    var c = rig.handler.schedules.getPtr(testKey(.default, "wf1")).?.*;
    c.workflow_name_owned = &wf;
    const slot = try std.fmt.bufPrint(&kb, "_schedule:{d}:{s}:{d}", .{ @as(u32, std.math.maxInt(u32)), &wf, @as(i64, std.math.minInt(i64)) });
    try testing.expect(WorkflowHandler.sourceReserve(&c) >= runs_machine.startReserve(.default, &id, &wf, "", slot));
}

test "workflow start rate: a trigger's start held by the rate is read again, never passed over" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try rateTestShard(&handler, &actions);
    defer destroyTestShard(&shard);
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "wf"), "wf", "{\"kind\":\"Workflow\",\"name\":\"wf\",\"version\":\"1\",\"trigger\":{\"stream\":\"events\"},\"start\":{\"wait_for_signal\":{\"type\":\"never\"},\"transitions\":{\"success\":\"flo.Completed\"}}}");
    const t = handler.stream_triggers.getPtr(testKey(.default, "wf")).?;
    handler.start_limits = .{ .rate = 1000, .burst = 1, .shard_rate = 1000, .shard_burst = 1 };
    // The shard's bucket empty at ready: the first start is held.
    handler.rateBegin(shard.raft_node.current_term);
    var chain: StreamID = .{ .timestamp_ms = 0, .sequence = 0 };
    const read: WorkflowHandler.ReadStream = .{ .ns = .default, .made = 1, .name = "events" };
    try testing.expectEqual(.rate, handler.startRunFromTrigger(&shard, t, read, .{ .input = "{}" }, .{ .timestamp_ms = 10, .sequence = 0 }, &chain));
    try testing.expectEqual(@as(u64, 0), chain.timestamp_ms);
    _ = handler.takeRateWait();
}

/// Starts `takeStart` admits for the default namespace at `at_ms`, on a
/// leader ready at 1_000 whose namespace bucket held `ns_tokens` then.
fn rateAdmits(handler: *WorkflowHandler, shard: *Shard, l: start_rate.Limits, ns_tokens: u32, at_ms: u64) !usize {
    handler.start_limits = l;
    RateClock.ms = 1_000;
    handler.rateBegin(shard.raft_node.current_term);
    try handler.rate_ns.put(handler.allocator, NamespaceId.default.int(), .{ .bucket = .{ .tokens_milli = ns_tokens * start_rate.START, .since_ms = 1_000 } });
    RateClock.ms = at_ms;
    var n: usize = 0;
    var buf: [start_rate.ENCODED_LEN]u8 = undefined;
    while (n < 100) : (n += 1) _ = handler.takeStart(shard, .default, &buf) catch |err| switch (err) {
        error.StartRate => break,
        else => return err,
    };
    _ = handler.takeRateWait();
    return n;
}

test "workflow start rate: each of the four settings changes what a leader admits" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try rateTestShard(&handler, &actions);
    defer destroyTestShard(&shard);
    shard.workflow_handler = &handler;

    // start_rate: 10 ms of refill is one start at 100 a second, none at 50.
    try testing.expectEqual(@as(usize, 1), try rateAdmits(&handler, &shard, .{ .rate = 100, .burst = 10, .shard_rate = 1000, .shard_burst = 10 }, 0, 1_010));
    try testing.expectEqual(@as(usize, 0), try rateAdmits(&handler, &shard, .{ .rate = 50, .burst = 10, .shard_rate = 1000, .shard_burst = 10 }, 0, 1_010));
    // start_burst: a namespace idle long enough holds its burst and no more.
    try testing.expectEqual(@as(usize, 2), try rateAdmits(&handler, &shard, .{ .rate = 1000, .burst = 2, .shard_rate = 1000, .shard_burst = 100 }, 0, 100_000));
    try testing.expectEqual(@as(usize, 3), try rateAdmits(&handler, &shard, .{ .rate = 1000, .burst = 3, .shard_rate = 1000, .shard_burst = 100 }, 0, 100_000));
    // shard_start_rate: 1 ms after ready the shard's empty bucket holds one
    // start at 1000 a second, two at 2000.
    try testing.expectEqual(@as(usize, 1), try rateAdmits(&handler, &shard, .{ .rate = 2000, .burst = 10, .shard_rate = 1000, .shard_burst = 10 }, 10, 1_001));
    try testing.expectEqual(@as(usize, 2), try rateAdmits(&handler, &shard, .{ .rate = 2000, .burst = 10, .shard_rate = 2000, .shard_burst = 3 }, 10, 1_001));
    // shard_start_burst: an idle shard holds its burst and no more.
    try testing.expectEqual(@as(usize, 2), try rateAdmits(&handler, &shard, .{ .rate = 1000, .burst = 10, .shard_rate = 1000, .shard_burst = 2 }, 10, 100_000));
    try testing.expectEqual(@as(usize, 3), try rateAdmits(&handler, &shard, .{ .rate = 1000, .burst = 10, .shard_rate = 1000, .shard_burst = 3 }, 10, 100_000));
}

test "workflow start rate: a trigger reads ahead for exactly the starts that then pass, and never more than it has room for" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try rateTestShard(&handler, &actions);
    defer destroyTestShard(&shard);
    shard.workflow_handler = &handler;
    const ns = NamespaceId.default;
    const max = start_rate.MAX_SETTING;
    const Case = struct { l: start_rate.Limits, ns_has: u32, shard_has: u32, taken: u32, stale: bool = false, most: usize, starts: usize };
    for ([_]Case{
        // 99 in the shard's bucket: the steps stop it at three.
        .{ .l = .{}, .ns_has = 256, .shard_has = 99, .taken = 0, .most = 10, .starts = 3 },
        // Past the eighth, only what is over the slice.
        .{ .l = .{}, .ns_has = 256, .shard_has = 260, .taken = 9, .most = 10, .starts = 4 },
        // The same count from a window gone by is no count.
        .{ .l = .{}, .ns_has = 256, .shard_has = 99, .taken = 9, .stale = true, .most = 10, .starts = 3 },
        .{ .l = .{}, .ns_has = 2, .shard_has = 1280, .taken = 0, .most = 10, .starts = 2 },
        // The largest settings: it stops at its room, not at a million.
        .{ .l = .{ .rate = max, .burst = max, .shard_rate = max, .shard_burst = max }, .ns_has = max, .shard_has = max, .taken = 0, .most = 10, .starts = 10 },
    }) |c| {
        handler.start_limits = c.l;
        RateClock.ms = 1_000;
        handler.rateBegin(shard.raft_node.current_term);
        handler.rate_shard.asked_before = 1;
        handler.rate_shard.bucket.tokens_milli = c.shard_has * start_rate.START;
        try handler.rate_ns.put(allocator, ns.int(), .{ .bucket = .{ .tokens_milli = c.ns_has * start_rate.START, .since_ms = 1_000 }, .window_ms = if (c.stale) 0 else 1_000, .taken = c.taken });
        const kept = handler.rate_shard;
        try testing.expectEqual(WorkflowHandler.RateRoom{ .starts = c.starts }, handler.rateRoom(&shard, ns, c.most));
        // Asking took nothing, and the starts themselves agree.
        try testing.expectEqual(kept, handler.rate_shard);
        var buf: [start_rate.ENCODED_LEN]u8 = undefined;
        for (0..c.starts) |_| _ = try handler.takeStart(&shard, ns, &buf);
        if (c.starts < c.most) try testing.expectError(error.StartRate, handler.takeStart(&shard, ns, &buf));
        _ = handler.takeRateWait();
    }

    // No bucket here for it yet, and none logged: read for one start,
    // whose hold sets the wait.
    handler.start_limits = .{};
    handler.rateBegin(shard.raft_node.current_term);
    handler.rate_shard.bucket.tokens_milli = 0;
    try testing.expectEqual(WorkflowHandler.RateRoom{ .starts = 1 }, handler.rateRoom(&shard, ns, 10));
}

test "workflow start rate: a client is told its own rate or a busy shard, never a share" {
    var buf: [160]u8 = undefined;
    const own = WorkflowHandler.rateRefusal(&buf, .namespace, NamespaceId.of(7), 3, 256);
    try testing.expectEqualStrings("limit: ns 7 starts on shard 3 at its rate of 256 a second", own);
    var other: [160]u8 = undefined;
    const busy = WorkflowHandler.rateRefusal(&buf, .shard, NamespaceId.of(7), 3, 256);
    try testing.expectEqualStrings("limit: shard 3 is busy starting runs: ns 7 may start again shortly", busy);
    try testing.expectEqualStrings(busy, WorkflowHandler.rateRefusal(&other, .share, NamespaceId.of(7), 3, 256));
}

test "workflow start rate: a namespace over its own rate on a busy shard is told its rate; one within it, that the shard is busy" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try rateTestShard(&handler, &actions);
    defer destroyTestShard(&shard);
    shard.workflow_handler = &handler;
    // The shard's bucket is empty as its leader begins, whatever the
    // namespace holds.
    const l: start_rate.Limits = .{ .rate = 10, .burst = 10, .shard_rate = 10, .shard_burst = 10 };
    for ([_]u32{ 0, 10 }, [_]proto.Reason{ .start_rate, .starts_busy }) |tokens, why| {
        try testing.expectEqual(@as(usize, 0), try rateAdmits(&handler, &shard, l, tokens, 1_000));
        try testing.expectEqual(why, WorkflowHandler.rateReason(handler.rate_wait_by));
    }
    try testing.expectEqual(proto.Reason.starts_busy, WorkflowHandler.rateReason(.share));
}

test "workflow start rate: sources past their share ask again no more than each ten milliseconds, and each still starts" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try rateTestShard(&handler, &actions);
    defer destroyTestShard(&shard);
    shard.workflow_handler = &handler;
    handler.start_limits = .{ .rate = 1000, .burst = 1000, .shard_rate = 1000, .shard_burst = 1250 };
    handler.rateBegin(shard.raft_node.current_term);
    const HELD = 20;
    const SPAN = 3_000;
    var asks: [HELD]u32 = @splat(0);
    var until: [HELD]i64 = @splat(0);
    var started: [HELD]u32 = @splat(0);
    var buf: [start_rate.ENCODED_LEN]u8 = undefined;
    for (0..SPAN) |_| {
        const now: i64 = @intCast(RateClock.ms);
        // Another namespace, its own share not spent, takes all down to the
        // slice, each millisecond.
        handler.rate_shard.asked_before = 1;
        while (handler.takeStart(&shard, .default, &buf)) |_| {} else |_| {}
        // As if a thousand asked: a share of one.
        handler.rate_shard.asked_before = 1000;
        for (&asks, &until, &started, 0..) |*a, *u, *s, i| {
            if (now < u.*) continue;
            a.* += 1;
            const ns: NamespaceId = .of(@intCast(100 + i));
            if (handler.takeStart(&shard, ns, &buf)) |_| s.* += 1 else |_| u.* = handler.takeRateWait().?;
        }
        RateClock.ms += 1;
    }
    _ = handler.takeRateWait();
    for (asks, started) |a, s| {
        // Each of three windows admits its first start.
        try testing.expect(s >= 3);
        // Past those, an ask each ten milliseconds; a few more where the
        // bucket, not the share, held it.
        try testing.expect(a <= SPAN / start_rate.SLICE_WAIT_MS + 2 * s + 10);
    }
}

test "workflow start rate: a start held past its share says so to the operator's count" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try rateTestShard(&handler, &actions);
    defer destroyTestShard(&shard);
    shard.workflow_handler = &handler;
    handler.start_limits = .{};
    handler.rateBegin(shard.raft_node.current_term);
    handler.rate_shard.asked_before = 1024; // a share of one
    handler.rate_shard.bucket.tokens_milli = 300 * start_rate.START;
    try handler.rate_ns.put(allocator, NamespaceId.default.int(), .{ .bucket = .{ .tokens_milli = 100 * start_rate.START, .since_ms = 1_000 }, .window_ms = 1_000, .taken = start_rate.LIGHT });
    var buf: [start_rate.ENCODED_LEN]u8 = undefined;
    try testing.expectError(error.StartRate, handler.takeStart(&shard, .default, &buf));
    try testing.expectEqual(start_rate.By.share, handler.rate_wait_by);
    try testing.expectEqual(@as(?i64, 2_000), handler.takeRateWait());
    // The shard's bucket empty, it is the shard's.
    handler.rate_shard.bucket.tokens_milli = 0;
    try testing.expectError(error.StartRate, handler.takeStart(&shard, .of(101), &buf));
    try testing.expectEqual(start_rate.By.shard, handler.rate_wait_by);
    _ = handler.takeRateWait();
}

test "workflow start rate: a logged bucket that can't be read holds none, and its trigger reads for the one start that sets the wait" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try rateTestShard(&handler, &actions);
    defer destroyTestShard(&shard);
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    handler.start_limits = .{};
    handler.leadCaches(shard.raft_node.current_term);
    const start: runs_machine.Start = .{ .workflow = "test-wf", .version = "latest", .status = .running, .event = "workflow_started", .idem = null, .trigger = null, .rate = &.{ start_rate.VERSION + 1, 0, 0, 0, 0 }, .input = "{}" };
    var vb: [512]u8 = undefined;
    _ = try persistence_mod.proposeEntryIn(&shard, .workflow_start, entry_mod.Flags.NONE, .default, testKey(.default, "r1"), start.encode(&vb).?);
    _ = shard.applyCommitted();
    try testing.expect(start_rate.decode(runs_machine.startRateOf(handler.defsRead(), .default).?) == null);
    handler.rateBegin(shard.raft_node.current_term);
    handler.rate_shard.bucket.tokens_milli = 1280 * start_rate.START;
    try testing.expectEqual(WorkflowHandler.RateRoom{ .starts = 1 }, handler.rateRoom(&shard, .default, 10));
    var buf: [start_rate.ENCODED_LEN]u8 = undefined;
    try testing.expectError(error.StartRate, handler.takeStart(&shard, .default, &buf));
    try testing.expectEqual(start_rate.By.namespace, handler.rate_wait_by);
    _ = handler.takeRateWait();
}

test "workflow start rate: a trigger whose next start the rate would hold doesn't read, and waits as the start would" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try rateTestShard(&handler, &actions);
    defer destroyTestShard(&shard);
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "wf"), "wf", "{\"kind\":\"Workflow\",\"name\":\"wf\",\"version\":\"1\",\"trigger\":{\"stream\":\"events\"},\"start\":{\"wait_for_signal\":{\"type\":\"never\"},\"transitions\":{\"success\":\"flo.Completed\"}}}");
    const t = handler.stream_triggers.getPtr(testKey(.default, "wf")).?;
    handler.start_limits = .{ .rate = 10, .burst = 1, .shard_rate = 1000, .shard_burst = 1000 };
    handler.rateBegin(shard.raft_node.current_term);
    handler.rate_shard.bucket.tokens_milli = 1000 * start_rate.START;
    try handler.rate_ns.put(allocator, NamespaceId.default.int(), .{ .bucket = .{ .tokens_milli = 0, .since_ms = 1_000 } });
    const shard_before = handler.rate_shard;
    const ns_before = handler.rate_ns.get(NamespaceId.default.int()).?;

    handler.triggers_dirty = true;
    const polled = t.last_poll_ms;
    handler.tickStreamTriggers(&shard);
    // Not read, and asking took nothing.
    try testing.expectEqual(polled, t.last_poll_ms);
    try testing.expectEqual(shard_before, handler.rate_shard);
    try testing.expectEqual(ns_before, handler.rate_ns.get(NamespaceId.default.int()).?);
    // The wait is the one the start itself would have been held for.
    var buf: [start_rate.ENCODED_LEN]u8 = undefined;
    try testing.expectError(error.StartRate, handler.takeStart(&shard, .default, &buf));
    const would = handler.takeRateWait().?;
    try testing.expectEqual(@as(?i64, would), handler.lines.getPtr(NamespaceId.default.int()).?.wait_ms);
    try testing.expectEqual(@as(?i64, would), handler.rate_wake_ms);
    try testing.expectEqual(@as(i64, 1_100), would);
}

test "workflow start rate: a schedule the rate holds keeps its place and its wake, counts the slots it loses, and fires once" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try rateTestShard(&handler, &actions);
    defer destroyTestShard(&shard);
    shard.workflow_handler = &handler;
    var reg = @import("../metrics/registry.zig").MetricsRegistry.init(allocator);
    defer reg.deinit();
    shard.metrics_registry = &reg;
    const interval: i64 = 3_600_000;
    try testing.expectEqual(.created, shard.namespace_handler.applyCreate("a"));
    try handler.registerSchedule(TEST_NS_A, "wf", .{ .interval_ms = interval, .max_concurrent = 0 }, @import("stdx").time.milliTimestamp() - 2 * interval);
    const sched = handler.schedules.getPtr(testKey(TEST_NS_A, "wf")).?;
    handler.start_limits = .{ .rate = 1000, .burst = 1, .shard_rate = 1000, .shard_burst = 1 };
    // The shard's bucket empty at ready: held for its first token.
    handler.rateBegin(shard.raft_node.current_term);
    const before = shard.raft_node.log.lastIndex();
    handler.tickSchedules(&shard);
    try testing.expectEqual(before, shard.raft_node.log.lastIndex());
    try testing.expectEqual(@as(?i64, 1_001), handler.rate_wake_ms);
    try testing.expectEqual(@as(u64, 1), handler.rate_held);
    const place = sched.line_id;
    try testing.expect(place != 0);
    handler.caches_built = true;
    try testing.expectEqual(@as(?i64, 1), handler.nextStepDueInMs(&shard));
    // Three slots on, still waiting: the same place, for the latest.
    sched.anchor_ms -= 3 * interval;
    sched.waiting_ms -= 3 * interval;
    handler.tickSchedules(&shard);
    try testing.expectEqual(place, sched.line_id);
    try testing.expectEqual(@as(u64, 3), reg.workflow.schedule_slots_lost_total.load(.monotonic));
    RateClock.ms = 1_001;
    handler.tickSchedules(&shard);
    try testing.expectEqual(before + 1, shard.raft_node.log.lastIndex());
    try testing.expectEqual(@as(u64, 0), sched.line_id);
    try testing.expect(handler.rate_wake_ms == null);
    // Its line counts the start until it applies, then goes.
    try testing.expectEqual(@as(usize, 1), handler.lines.count());
    _ = shard.applyCommitted();
    handler.tickSchedules(&shard);
    try testing.expectEqual(@as(usize, 0), handler.lines.count());
}

test "workflow start rate: new namespaces' first starts go at once, together no more than the shard's bucket" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try rateTestShard(&handler, &actions);
    defer destroyTestShard(&shard);
    shard.workflow_handler = &handler;
    handler.start_limits = .{ .rate = 1000, .burst = 10, .shard_rate = 1000, .shard_burst = 4 };
    handler.rateBegin(shard.raft_node.current_term);
    RateClock.ms = 100_000; // the shard's bucket full
    var buf: [start_rate.ENCODED_LEN]u8 = undefined;
    var took: usize = 0;
    for (100..110) |i| {
        if (handler.takeStart(&shard, .of(@intCast(i)), &buf)) |_| took += 1 else |err| {
            try testing.expectEqual(error.StartRate, err);
            _ = handler.takeRateWait();
        }
    }
    try testing.expectEqual(@as(usize, 4), took);
}

test "workflow start rate: while one namespace holds the shard short, a bystander still starts" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try rateTestShard(&handler, &actions);
    defer destroyTestShard(&shard);
    shard.workflow_handler = &handler;
    handler.start_limits = .{ .rate = 1000, .burst = 1000, .shard_rate = 100, .shard_burst = 100 };
    handler.rateBegin(shard.raft_node.current_term);
    handler.rate_shard.bucket.tokens_milli = 40 * start_rate.START; // under half its burst
    handler.rate_shard.asked_before = 4;
    const a: NamespaceId = .of(100);
    try handler.rate_ns.put(allocator, a.int(), .{ .bucket = .{ .tokens_milli = 1000 * start_rate.START, .since_ms = 1_000 } });
    var buf: [start_rate.ENCODED_LEN]u8 = undefined;
    var took: usize = 0;
    while (handler.takeStart(&shard, a, &buf)) |_| took += 1 else |_| {}
    _ = handler.takeRateWait();
    // It stops with the slice, a quarter of the burst, left.
    try testing.expectEqual(@as(usize, 15), took);
    for (0..4) |_| _ = try handler.takeStart(&shard, .of(101), &buf);
}

test "workflow start rate: a child the rate holds waits for its namespace's refill, its record pending, and starts then" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try rateTestShard(&handler, &actions);
    defer destroyTestShard(&shard);
    shard.workflow_handler = &handler;
    registerTestAction(&shard, "step-a");
    createTestDef(&handler, testKey(.default, "par-wf"), "par-wf", test_parent_json);
    createTestDef(&handler, testKey(.default, "kid-wf"), "kid-wf", test_kid_json);
    createTestRun(&handler, testKey(.default, "par"), "par", "par-wf");
    handler.advanceWorkflow(&shard, testKey(.default, "par"));
    settleTest(&shard);
    handler.start_limits = .{ .rate = 1000, .burst = 1, .shard_rate = 1000, .shard_burst = 1 };
    // The shard's bucket empty at ready: the child's start is held.
    handler.rateBegin(shard.raft_node.current_term);
    const raft = shard.raft_node;
    const before = raft.log.lastIndex();
    handler.serveStarts(&shard, false);
    try testing.expectEqual(before, raft.log.lastIndex());
    try testing.expectEqual(@as(?i64, 1_001), handler.lines.getPtr(NamespaceId.default.int()).?.wait_ms);
    handler.caches_built = true;
    try testing.expectEqual(@as(?i64, 1), handler.nextStepDueInMs(&shard));
    // Before the refill a pass leaves it be.
    handler.serveStarts(&shard, false);
    try testing.expectEqual(before, raft.log.lastIndex());
    // Refilled, the pass starts it.
    RateClock.ms = 1_001;
    handler.serveStarts(&shard, false);
    try testing.expectEqual(before + 1, raft.log.lastIndex());
    try testing.expectEqual(@backingInt(entry_mod.EntryType.workflow_start), raft.log.getEntry(before + 1).?.header.entry_type);
    try testing.expect(handler.rate_wake_ms == null);
}

test "workflow start rate: holds that come and go say one line in 30 s, count only a wait still ahead, and a leader that steps down holds none" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try rateTestShard(&handler, &actions);
    defer destroyTestShard(&shard);
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "wf"), "wf", "{\"kind\":\"Workflow\",\"name\":\"wf\",\"version\":\"1\",\"trigger\":{\"stream\":\"events\"},\"start\":{\"wait_for_signal\":{\"type\":\"never\"},\"transitions\":{\"success\":\"flo.Completed\"}}}");
    const t = handler.stream_triggers.getPtr(testKey(.default, "wf")).?;

    handler.joinLine(.trigger, t, testKey(.default, "wf"));
    const l = handler.lines.getPtr(NamespaceId.default.int()).?;

    // A wait that is over is no hold.
    l.wait_ms = @intCast(RateClock.now());
    handler.countDutiesHeld(&shard);
    try testing.expectEqual(@as(u64, 0), handler.rate_held);
    try testing.expectEqual(@as(u64, 0), handler.rate_said);
    // Forty holds over 20 s, none between: one line.
    for (0..40) |_| {
        l.wait_ms = @intCast(RateClock.ms + 10);
        handler.countDutiesHeld(&shard);
        try testing.expectEqual(@as(u64, 1), handler.rate_held);
        l.wait_ms = null;
        handler.countDutiesHeld(&shard);
        RateClock.ms += 500;
    }
    try testing.expectEqual(@as(u64, 1), handler.rate_said);
    RateClock.ms += 10_000;
    l.wait_ms = @intCast(RateClock.ms + 10);
    handler.countDutiesHeld(&shard);
    try testing.expectEqual(@as(u64, 2), handler.rate_said);
    // Stepped down, nothing stays held for the gauge.
    l.child_ready = true;
    handler.countDutiesHeld(&shard);
    try testing.expectEqual(@as(u64, 2), handler.rate_held);
    try testing.expect(handler.anyHeld());
    handler.dropHolds(&shard);
    try testing.expectEqual(@as(u64, 0), handler.rate_held);
    try testing.expectEqual(@as(u64, 0), t.line_id);
    try testing.expectEqual(@as(usize, 0), handler.lines.count());
}

test "workflow start rate: a namespace new to a shard starts back to back up to its burst, then at its rate" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try rateTestShard(&handler, &actions);
    defer destroyTestShard(&shard);
    shard.workflow_handler = &handler;
    handler.start_limits = .{ .rate = 4, .burst = 32, .shard_rate = 1024, .shard_burst = 128 };
    handler.rateBegin(shard.raft_node.current_term);
    RateClock.ms = 100_000; // the shard's bucket full
    var buf: [start_rate.ENCODED_LEN]u8 = undefined;
    for (0..32) |_| _ = try handler.takeStart(&shard, .of(100), &buf);
    try testing.expectError(error.StartRate, handler.takeStart(&shard, .of(100), &buf));
    try testing.expectEqual(@as(?i64, 100_250), handler.takeRateWait());
}

test "workflow start rate: a wait for the shard ends with the window if it holds a start by then; one for its own bucket isn't cut" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try rateTestShard(&handler, &actions);
    defer destroyTestShard(&shard);
    shard.workflow_handler = &handler;
    const ns = NamespaceId.default;
    handler.start_limits = .{};
    handler.rateBegin(shard.raft_node.current_term);
    handler.rate_shard.bucket.tokens_milli = 0;
    // Past its eighth, late in the window, the shard's bucket empty: the
    // slice fills after the window turns, but its first start then needs one.
    RateClock.ms = 1_900;
    handler.rate_shard.bucket.since_ms = 1_900;
    try handler.rate_ns.put(allocator, ns.int(), .{ .bucket = .{ .tokens_milli = 100 * start_rate.START, .since_ms = 1_900 }, .window_ms = 1_000, .taken = start_rate.LIGHT });
    try testing.expectEqual(WorkflowHandler.RateRoom{ .wait_until = 2_000 }, handler.rateRoom(&shard, ns, 10));
    // Out of its own, it waits for its own.
    handler.start_limits = .{ .rate = 1, .burst = 1, .shard_rate = 1000, .shard_burst = 1000 };
    handler.rate_shard.bucket.tokens_milli = 1000 * start_rate.START;
    handler.rate_ns.getPtr(ns.int()).?.bucket.tokens_milli = 0;
    try testing.expectEqual(WorkflowHandler.RateRoom{ .wait_until = 2_900 }, handler.rateRoom(&shard, ns, 10));
}

test "workflow start line: a source removed or defined again leaves its place and its page, and a new one joins behind" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    const def = "{\"kind\":\"Workflow\",\"name\":\"wf\",\"version\":\"1\",\"trigger\":{\"stream\":\"events\"},\"start\":{\"wait_for_signal\":{\"type\":\"never\"},\"transitions\":{\"success\":\"flo.Completed\"}}}";
    const key = testKey(.default, "wf");
    createTestDef(&handler, key, "wf", def);
    const t = handler.stream_triggers.getPtr(key).?;
    handler.joinLine(.trigger, t, key);
    const l = handler.lines.getPtr(NamespaceId.default.int()).?;
    const id = t.line_id;
    try testing.expectEqual(@as(usize, 1), l.len);
    // Joined already: one place.
    handler.joinLine(.trigger, t, key);
    try testing.expectEqual(@as(usize, 1), l.len);
    t.page = .{ .items = try allocator.dupe(u8, "page"), .left = 0, .mark = .{ .timestamp_ms = 0, .sequence = 0 }, .last = .{ .timestamp_ms = 0, .sequence = 0 }, .more = false, .ns = .default, .made = 0 };
    t.page_charge = 4;
    handler.page_bytes = 4;
    // A place met with another number is nobody's.
    t.line_id += 1;
    try testing.expect(handler.triggerAt(l.first().?) == null);
    t.line_id = id;
    const old = handler.stream_triggers.fetchRemove(key).?;
    allocator.free(old.key);
    var gone = old.value;
    handler.freeTriggerState(&gone);
    _ = global_stream_trigger_count.fetchSub(1, .monotonic);
    try testing.expectEqual(@as(usize, 0), l.len);
    try testing.expectEqual(@as(usize, 0), handler.page_bytes);
}

test "workflow start line: at the most its pages may take, a namespace that can start takes one from a namespace that can't" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    const key = testKey(.default, "wf");
    createTestDef(&handler, key, "wf", "{\"kind\":\"Workflow\",\"name\":\"wf\",\"version\":\"1\",\"trigger\":{\"stream\":\"events\"},\"start\":{\"wait_for_signal\":{\"type\":\"never\"},\"transitions\":{\"success\":\"flo.Completed\"}}}");
    const t = handler.stream_triggers.getPtr(key).?;
    handler.joinLine(.trigger, t, key);
    const l = handler.lines.getPtr(NamespaceId.default.int()).?;
    // Held by the rate, or its history waiting for its lane.
    for ([_]bool{ true, false }) |by_rate| {
        t.page = .{ .items = try allocator.dupe(u8, "page"), .left = 0, .mark = .{ .timestamp_ms = 0, .sequence = 0 }, .last = .{ .timestamp_ms = 0, .sequence = 0 }, .more = false, .ns = .default, .made = 0 };
        t.page_charge = WorkflowHandler.PAGE_BYTES;
        // The rest is other triggers'.
        const others = WorkflowHandler.PAGES_MAX - WorkflowHandler.PAGE_BYTES;
        handler.page_bytes = WorkflowHandler.PAGES_MAX;
        // Its own can start too: its page stays.
        var look: WorkflowHandler.PageLook = .{};
        try testing.expect(!handler.pageRoom(true, &look));
        if (by_rate) l.wait_ms = 2_000 else l.lane_full = true;
        // Nothing to take, once found, isn't looked for again in that pass.
        try testing.expect(!handler.pageRoom(true, &look));
        look = .{};
        // One that can't start takes nothing.
        try testing.expect(!handler.pageRoom(false, &look));
        try testing.expect(t.page != null);
        try testing.expect(handler.pageRoom(true, &look));
        try testing.expect(t.page == null);
        try testing.expectEqual(others, handler.page_bytes);
        // Its place is kept.
        try testing.expect(t.line_id != 0);
        handler.page_bytes = 0;
        l.begin(0);
    }
}

/// A schedule due now, in `ns`, started at once when its turn comes.
fn dueSchedule(handler: *WorkflowHandler, ns: NamespaceId, name: []const u8) !void {
    const hour: i64 = 3_600_000;
    try handler.registerSchedule(ns, name, .{ .interval_ms = hour, .max_concurrent = 0 }, @import("stdx").time.milliTimestamp() - 2 * hour);
}

test "workflow start line: children's refusals count toward the most a pass may have unapplied" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    const STARTS = 200;
    for (0..STARTS) |i| try dueSchedule(&handler, .of(@intCast(100 + i)), "wf");
    const before = shard.raft_node.log.lastIndex();
    handler.tickSchedules(&shard);
    try testing.expectEqual(before + STARTS, shard.raft_node.log.lastIndex());
    // Children of a workflow this shard doesn't hold: each is refused.
    for (0..WorkflowHandler.CHILD_SCAN_MAX) |i| {
        var arena = std.heap.ArenaAllocator.init(allocator);
        defer arena.deinit();
        var ks = contract_view.KeySet.init(arena.allocator());
        var view = contract_view.View.init(&shard.defaultPartition().store, arena.allocator(), &ks);
        view.strict = false;
        var nb: [16]u8 = undefined;
        var kb: [64]u8 = undefined;
        const k = try contract_view.idKey(&kb, .default, try std.fmt.bufPrint(&nb, "r{d:0>6}", .{i}));
        try view.put(children_mod.Parents, k, .{ .v = .{ .parent_slot = 0, .parent_run = "par", .parent_workflow = "par-wf", .workflow = "none", .version = "", .input = "", .state = .pending, .pace_tokens = pacing.CAP, .pace_paced_ms = 0, .pace_unpaced_ms = 0, .pace_in_stretch = false } });
        try view.commit();
    }
    for (0..3) |_| handler.serveStarts(&shard, false);
    try testing.expectEqual(before + WorkflowHandler.LINES_FLYING_MAX, shard.raft_node.log.lastIndex());
}

test "workflow start line: a pending child behind 5,000 running ones is found in later passes, and the others start meanwhile" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    const RUNNING = 5_000;
    for (0..RUNNING + 1) |i| {
        var arena = std.heap.ArenaAllocator.init(allocator);
        defer arena.deinit();
        var ks = contract_view.KeySet.init(arena.allocator());
        var view = contract_view.View.init(&shard.defaultPartition().store, arena.allocator(), &ks);
        view.strict = false;
        var nb: [16]u8 = undefined;
        var kb: [64]u8 = undefined;
        const k = try contract_view.idKey(&kb, .default, try std.fmt.bufPrint(&nb, "r{d:0>6}", .{i}));
        try view.put(children_mod.Parents, k, .{ .v = .{ .parent_slot = 0, .parent_run = "par", .parent_workflow = "par-wf", .workflow = "test-wf", .version = "", .input = "", .state = if (i == RUNNING) .pending else .started, .pace_tokens = pacing.CAP, .pace_paced_ms = 0, .pace_unpaced_ms = 0, .pace_in_stretch = false } });
        try view.commit();
    }
    try dueSchedule(&handler, .default, "wf");
    const before = shard.raft_node.log.lastIndex();
    handler.tickSchedules(&shard);
    // The first pass looked at a few of them, and started the schedule's.
    try testing.expectEqual(before + 1, shard.raft_node.log.lastIndex());
    var passes: usize = 1;
    while (shard.raft_node.log.lastIndex() == before + 1 and passes < 100) : (passes += 1) handler.serveStarts(&shard, false);
    try testing.expectEqual(before + 2, shard.raft_node.log.lastIndex());
    try testing.expect(passes > 10 and passes <= RUNNING / 200);
}

test "workflow start line: with one namespace starting each pass, the looks at children still reach every namespace" {
    const allocator = testing.allocator;
    const FIRST = 100;
    const SPACES = 30;
    for ([_]u32{ 1, 15, 22, SPACES - 1 }) |far| {
        var handler = WorkflowHandler.init(allocator);
        defer handler.deinit();
        var actions = ActionsHandler.init(allocator);
        defer actions.deinit();
        var shard = try createTestShard(&actions);
        defer destroyTestShard(&shard);
        handler.store = &shard.defaultPartition().store;
        handler.history = shard.stream_handler;
        shard.workflow_handler = &handler;
        var db: [64]u8 = undefined;
        createTestDef(&handler, try contract_view.idKey(&db, .of(FIRST + far), "test-wf"), "test-wf", test_workflow_json);
        for (0..SPACES) |i| {
            var arena = std.heap.ArenaAllocator.init(allocator);
            defer arena.deinit();
            var ks = contract_view.KeySet.init(arena.allocator());
            var view = contract_view.View.init(&shard.defaultPartition().store, arena.allocator(), &ks);
            view.strict = false;
            var kb: [64]u8 = undefined;
            const k = try contract_view.idKey(&kb, .of(@intCast(FIRST + i)), "r");
            try view.put(children_mod.Parents, k, .{ .v = .{ .parent_slot = 0, .parent_run = "par", .parent_workflow = "par-wf", .workflow = "test-wf", .version = "", .input = "", .state = if (i == far) .pending else .started, .pace_tokens = pacing.CAP, .pace_paced_ms = 0, .pace_unpaced_ms = 0, .pace_in_stretch = false } });
            try view.commit();
        }
        const before = shard.raft_node.log.lastIndex();
        // The lowest one starts one in each pass; a pass's looks reach about
        // half of the namespaces.
        const PASSES = 3;
        for (0..PASSES) |i| {
            var nb: [8]u8 = undefined;
            try dueSchedule(&handler, .of(FIRST), try std.fmt.bufPrint(&nb, "wf{d}", .{i}));
            handler.tickSchedules(&shard);
        }
        try testing.expectEqual(before + PASSES + 1, shard.raft_node.log.lastIndex());
    }
}

test "workflow start line: with room in the log for one start each pass, the looks at children still reach every namespace" {
    const allocator = testing.allocator;
    const FIRST = 100;
    const SPACES = 100;
    const STARTERS = 5;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    const raft = shard.raft_node;
    while (raft.log.lastIndex() < raft_node_mod.MAX_OUTSTANDING) {
        _ = try raft.propose(.raft_noop, entry_mod.Flags.NONE, "");
        raft.last_applied = raft.log.lastIndex();
    }
    handler.child_starting_term = raft.current_term;
    for (0..SPACES) |i| {
        var arena = std.heap.ArenaAllocator.init(allocator);
        defer arena.deinit();
        var ks = contract_view.KeySet.init(arena.allocator());
        var view = contract_view.View.init(&shard.defaultPartition().store, arena.allocator(), &ks);
        view.strict = false;
        var kb: [64]u8 = undefined;
        const k = try contract_view.idKey(&kb, .of(@intCast(FIRST + i)), "r");
        try view.put(children_mod.Parents, k, .{ .v = .{ .parent_slot = 0, .parent_run = "par", .parent_workflow = "par-wf", .workflow = "test-wf", .version = "", .input = "", .state = .started, .pace_tokens = pacing.CAP, .pace_paced_ms = 0, .pace_unpaced_ms = 0, .pace_in_stretch = false } });
        try view.commit();
        // A look that finds the child started forgets this.
        try handler.child_starting.put(allocator, try allocator.dupe(u8, k), 1);
    }
    const PASSES = 20;
    for (0..STARTERS) |i| for (0..PASSES) |j| {
        var nb: [8]u8 = undefined;
        try dueSchedule(&handler, .of(@intCast(FIRST + i * (SPACES / STARTERS))), try std.fmt.bufPrint(&nb, "wf{d}", .{j}));
    };
    for (0..PASSES) |_| {
        const before = raft.log.lastIndex();
        raft.last_applied = before - (raft_node_mod.MAX_OUTSTANDING - 1);
        handler.tickSchedules(&shard);
        try testing.expectEqual(before + 1, raft.log.lastIndex());
    }
    try testing.expectEqual(@as(usize, 0), handler.child_starting.count());
}

test "workflow start line: a namespace whose history waits for its lane keeps its places, and starts once it drains" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    registerTestAction(&shard, "step-a");
    createTestDef(&handler, testKey(.default, "test-wf"), "test-wf", test_workflow_json);
    shard.outbox_caps.other.channel = 64;
    createTestRun(&handler, testKey(.default, "run-q"), "run-q", "test-wf");
    signalTestRun(&handler, testKey(.default, "run-q"), SIGNALS_PAST_CHUNK, runs_machine.MAX_SIGNAL_TYPE);
    try testing.expect(shard.historyWait(.default) != null);
    try dueSchedule(&handler, .default, "wf");
    const sched = handler.schedules.getPtr(testKey(.default, "wf")).?;
    const before = shard.raft_node.log.lastIndex();
    handler.tickSchedules(&shard);
    const place = sched.line_id;
    try testing.expect(place != 0);
    // Its triggers' pages may go to a namespace that can start.
    try testing.expect(handler.lines.getPtr(NamespaceId.default.int()).?.lane_full);
    handler.tickSchedules(&shard);
    try testing.expectEqual(place, sched.line_id);
    try testing.expectEqual(before, shard.raft_node.log.lastIndex());
    settleTest(&shard);
    try testing.expect(shard.historyWait(.default) == null);
    const drained = shard.raft_node.log.lastIndex();
    handler.tickSchedules(&shard);
    try testing.expectEqual(drained + 1, shard.raft_node.log.lastIndex());
    try testing.expectEqual(@as(u64, 0), sched.line_id);
}

test "workflow start rate: two namespaces held to different times each start at their own, the wake the sooner" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try rateTestShard(&handler, &actions);
    defer destroyTestShard(&shard);
    shard.workflow_handler = &handler;
    try testing.expectEqual(.created, shard.namespace_handler.applyCreate("a"));
    try testing.expectEqual(.created, shard.namespace_handler.applyCreate("b"));
    try dueSchedule(&handler, TEST_NS_A, "wf");
    try dueSchedule(&handler, TEST_NS_B, "wf");
    handler.start_limits = .{ .rate = 10, .burst = 1, .shard_rate = 1000, .shard_burst = 1000 };
    handler.rateBegin(shard.raft_node.current_term);
    handler.rate_shard.bucket.tokens_milli = 1000 * start_rate.START;
    try handler.rate_ns.put(allocator, TEST_NS_A.int(), .{ .bucket = .{ .tokens_milli = 0, .since_ms = 1_000 } });
    try handler.rate_ns.put(allocator, TEST_NS_B.int(), .{ .bucket = .{ .tokens_milli = start_rate.START / 2, .since_ms = 1_000 } });
    const before = shard.raft_node.log.lastIndex();
    handler.tickSchedules(&shard);
    try testing.expectEqual(before, shard.raft_node.log.lastIndex());
    try testing.expectEqual(@as(?i64, 1_050), handler.rate_wake_ms);
    RateClock.ms = 1_050;
    handler.tickSchedules(&shard);
    try testing.expectEqual(before + 1, shard.raft_node.log.lastIndex());
    try testing.expectEqual(@as(u64, 0), handler.schedules.getPtr(testKey(TEST_NS_B, "wf")).?.line_id);
    try testing.expectEqual(@as(?i64, 1_100), handler.rate_wake_ms);
    RateClock.ms = 1_100;
    handler.tickSchedules(&shard);
    try testing.expectEqual(before + 2, shard.raft_node.log.lastIndex());
    try testing.expect(handler.rate_wake_ms == null);
}

test "workflow start line: with no room for pages, one is taken only from a namespace that keeps two, the one served next last of all" {
    const allocator = testing.allocator;
    const Case = struct {
        /// Each namespace's pages that came, and those asked for.
        kept: [3]usize,
        asked: [3]usize = @splat(0),
        /// Which is served next, and which loses one.
        next: usize = 0,
        from: ?usize,
    };
    for ([_]Case{
        .{ .kept = .{ 1, 1, 0 }, .asked = .{ 1, 3, 4 }, .from = null },
        .{ .kept = .{ 1, 2, 1 }, .asked = .{ 5, 0, 1 }, .from = 1 },
        .{ .kept = .{ 2, 2, 2 }, .next = 0, .from = 1 },
        .{ .kept = .{ 2, 2, 2 }, .next = 1, .from = 0 },
        .{ .kept = .{ 2, 1, 1 }, .next = 0, .from = 0 },
        .{ .kept = .{ 3, 2, 2 }, .next = 0, .from = 0 },
        .{ .kept = .{ 2, 2, 3 }, .next = 2, .from = 2 },
    }) |case| {
        errdefer std.debug.print("{any}\n", .{case});
        var handler = WorkflowHandler.init(allocator);
        defer handler.deinit();
        const all = [_]u32{ 101, 102, 103, 104 };
        for (all, 0..) |ns, i| for (0..if (i < 3) case.kept[i] + case.asked[i] else 1) |n| {
            var nb: [8]u8 = undefined;
            var kb: [64]u8 = undefined;
            const name = try std.fmt.bufPrint(&nb, "wf{d}", .{n});
            const key = contract_view.idKey(&kb, .of(ns), name) catch unreachable;
            var yb: [256]u8 = undefined;
            createTestDef(&handler, key, name, try std.fmt.bufPrint(&yb, "{{\"kind\":\"Workflow\",\"name\":\"{s}\",\"version\":\"1\",\"trigger\":{{\"stream\":\"events\"}},\"start\":{{\"wait_for_signal\":{{\"type\":\"never\"}},\"transitions\":{{\"success\":\"flo.Completed\"}}}}}}", .{name}));
            const t = handler.stream_triggers.getPtr(key).?;
            handler.joinLine(.trigger, t, key);
            if (i == 3) continue;
            t.page_charge = WorkflowHandler.PAGE_BYTES;
            if (n < case.kept[i]) t.page = .{ .items = try allocator.dupe(u8, "page"), .left = 0, .mark = .{ .timestamp_ms = 0, .sequence = 0 }, .last = .{ .timestamp_ms = 0, .sequence = 0 }, .more = false, .ns = .default, .made = 0 };
        };
        handler.page_bytes = WorkflowHandler.PAGES_MAX;
        defer handler.page_bytes = 0;
        // Freed with their triggers.
        defer {
            var it = handler.stream_triggers.valueIterator();
            while (it.next()) |t| t.page_charge = 0;
        }
        handler.line_from = all[case.next];
        var look: WorkflowHandler.PageLook = .{};
        const l = handler.lines.getPtr(104).?;
        try testing.expectEqual(case.from != null, handler.firstPage(&all, l, 0, &look));
        for (all[0..3], 0..) |ns, i| try testing.expectEqual(case.kept[i] - @intFromBool(case.from == i), handler.lines.getPtr(ns).?.kept);
        // Refused once, the others of that pass of asks aren't looked for.
        try testing.expectEqual(case.from == null, look.no_spare);
        if (case.from != null) continue;
        try testing.expect(!handler.firstPage(&all, l, 0, &look));
        try testing.expectEqual(@as(usize, 1), look.spare_looks);
    }
}

test "workflow start line: small pages are taken for the room of an ask until a pass has looked as often as there is room for asks" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    const MOST = WorkflowHandler.PAGES_MAX / WorkflowHandler.PAGE_BYTES;
    const def = "{\"kind\":\"Workflow\",\"name\":\"wf\",\"version\":\"1\",\"trigger\":{\"stream\":\"events\"},\"start\":{\"wait_for_signal\":{\"type\":\"never\"},\"transitions\":{\"success\":\"flo.Completed\"}}}";
    for (0..MOST + 11) |n| {
        var nb: [8]u8 = undefined;
        var kb: [64]u8 = undefined;
        const key = contract_view.idKey(&kb, .of(if (n < MOST + 10) 101 else 102), try std.fmt.bufPrint(&nb, "wf{d}", .{n})) catch unreachable;
        createTestDef(&handler, key, "wf", def);
        const t = handler.stream_triggers.getPtr(key).?;
        handler.joinLine(.trigger, t, key);
        if (n == MOST + 10) continue;
        t.page = .{ .items = try allocator.dupe(u8, "page"), .left = 0, .mark = .{ .timestamp_ms = 0, .sequence = 0 }, .last = .{ .timestamp_ms = 0, .sequence = 0 }, .more = false, .ns = .default, .made = 0 };
        t.page_charge = 4;
    }
    handler.page_bytes = WorkflowHandler.PAGES_MAX;
    var look: WorkflowHandler.PageLook = .{};
    const l = handler.lines.getPtr(102).?;
    try testing.expect(!handler.firstPage(&.{ 101, 102 }, l, 0, &look));
    try testing.expectEqual(@as(usize, 10), handler.lines.getPtr(101).?.kept);
    // Room for one, and so many small ones less.
    handler.page_bytes = WorkflowHandler.PAGES_MAX - WorkflowHandler.PAGE_BYTES + 6;
    look = .{};
    try testing.expect(handler.firstPage(&.{ 101, 102 }, l, 0, &look));
    try testing.expectEqual(@as(usize, 8), handler.lines.getPtr(101).?.kept);
}

test "workflow start line: at the most its pages may take, an ask past its deadline gives its room up, and its page isn't taken" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    RateClock.ms = 10_000;
    handler.mono_ms = RateClock.now;
    const key = testKey(.default, "wf");
    createTestDef(&handler, key, "wf", "{\"kind\":\"Workflow\",\"name\":\"wf\",\"version\":\"1\",\"trigger\":{\"stream\":\"events\"},\"start\":{\"wait_for_signal\":{\"type\":\"never\"},\"transitions\":{\"success\":\"flo.Completed\"}}}");
    const t = handler.stream_triggers.getPtr(key).?;
    handler.joinLine(.trigger, t, key);
    t.read_seq = 7;
    t.read_sent_ms = 10_000;
    t.page_charge = WorkflowHandler.PAGE_BYTES;
    handler.page_bytes = WorkflowHandler.PAGES_MAX;
    RateClock.ms = 10_000 + WorkflowHandler.TRIGGER_READ_DEADLINE_MS - 1;
    var look: WorkflowHandler.PageLook = .{};
    try testing.expect(!handler.pageRoom(true, &look));
    RateClock.ms += 1;
    // All were looked at once this pass.
    look = .{};
    try testing.expect(!handler.pageRoom(true, &look));
    handler.line_pass += 1;
    look = .{};
    // For one that can't start either: nobody uses it.
    try testing.expect(handler.pageRoom(false, &look));
    try testing.expectEqual(@as(u64, 0), t.read_seq);
    try testing.expectEqual(WorkflowHandler.PAGES_MAX - WorkflowHandler.PAGE_BYTES, handler.page_bytes);
    // Its place is kept.
    try testing.expect(t.line_id != 0);
    handler.page_bytes = 0;
}

test "workflow start rate: a wait that ends while the pass runs still wakes the loop, at once" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try rateTestShard(&handler, &actions);
    defer destroyTestShard(&shard);
    shard.workflow_handler = &handler;
    try dueSchedule(&handler, .default, "wf");
    // Each look at the clock finds it past the wait of the look before.
    const Slow = struct {
        var ms: u64 = 1_000;
        fn now() u64 {
            ms += 200;
            return ms;
        }
    };
    handler.start_limits = .{ .rate = 10, .burst = 1, .shard_rate = 1000, .shard_burst = 1000 };
    handler.rateBegin(shard.raft_node.current_term);
    handler.rate_shard.bucket.tokens_milli = 1000 * start_rate.START;
    try handler.rate_ns.put(allocator, NamespaceId.default.int(), .{ .bucket = .{ .tokens_milli = 0, .since_ms = 1_000_000 } });
    handler.mono_ms = Slow.now;
    handler.tickSchedules(&shard);
    try testing.expect(handler.schedules.getPtr(testKey(.default, "wf")).?.line_id != 0);
    try testing.expect(handler.rate_wake_ms.? <= Slow.ms + 1);
}

test "workflow start line: with applying held, a schedule's start still counts in the next pass, so the next schedule's isn't started past the limit" {
    const settings = @import("../settings/machine.zig");
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    const store = &shard.defaultPartition().store;
    try settings.bindForTest(store, 64 << 20);
    try dueSchedule(&handler, .default, "wf1");
    // Room for one start and a half.
    const one = WorkflowHandler.sourceReserve(handler.schedules.getPtr(testKey(.default, "wf1")).?);
    const top = run_share.startBound(run_share.limits(.{ .store = store }).?, .own);
    try run_share.setForTest(store, .default, top - one - one / 2);
    const before = shard.raft_node.log.lastIndex();
    handler.tickSchedules(&shard);
    try testing.expectEqual(before + 1, shard.raft_node.log.lastIndex());
    // Nobody waits now, and nothing applied: the next one due waits for it.
    try dueSchedule(&handler, .default, "wf2");
    for (0..3) |_| handler.tickSchedules(&shard);
    try testing.expectEqual(before + 1, shard.raft_node.log.lastIndex());
    const second = handler.schedules.getPtr(testKey(.default, "wf2")).?;
    try testing.expect(second.line_id != 0);
    // It isn't held at the bound yet, nor said to be.
    try testing.expectEqual(@as(?u64, null), second.share_hold.share);
    try testing.expect(handler.lines_stopped != null);
}

test "workflow start line: a pass stopped at the most it may have unapplied begins the next at the namespace it stopped at" {
    const allocator = testing.allocator;
    var handler = WorkflowHandler.init(allocator);
    defer handler.deinit();
    var actions = ActionsHandler.init(allocator);
    defer actions.deinit();
    var shard = try createTestShard(&actions);
    defer destroyTestShard(&shard);
    handler.store = &shard.defaultPartition().store;
    handler.history = shard.stream_handler;
    shard.workflow_handler = &handler;
    const MOST = 300;
    for (0..MOST) |i| try dueSchedule(&handler, .of(@intCast(100 + i)), "wf");
    const before = shard.raft_node.log.lastIndex();
    handler.tickSchedules(&shard);
    try testing.expectEqual(before + WorkflowHandler.LINES_FLYING_MAX, shard.raft_node.log.lastIndex());
    const next = handler.line_from.?;
    try testing.expectEqual(@as(usize, 1), handler.lines.getPtr(next).?.len);
    // More passes propose no more until some apply.
    for (0..3) |_| handler.serveStarts(&shard, false);
    try testing.expectEqual(before + WorkflowHandler.LINES_FLYING_MAX, shard.raft_node.log.lastIndex());
    handler.caches_built = true;
    try testing.expect(handler.nextStepDueInMs(&shard) != @as(?i64, 0));
    _ = shard.applyCommitted();
    try testing.expectEqual(@as(?i64, 0), handler.nextStepDueInMs(&shard));
    handler.serveStarts(&shard, false);
    try testing.expectEqual(before + MOST, shard.raft_node.log.lastIndex());
}
