//! The action family's log entries. Every change to an action or a run is
//! one of these, so every replica, a restarted node and a new leader hold
//! the same runs: who holds each, at which delivery, until when.
//!
//! A delivery is fenced by its token, the (term, index) of the deliver
//! entry that made it, which no other delivery can share: a report or a
//! touch naming another token applies nothing. Times are the entry's
//! stamp plus a duration, so every replica computes the same deadline.
//! The namespace is its id, leading each entry (or each expire item), so
//! the same action or run id in two namespaces is two keys.

const std = @import("std");
const schema = @import("schema.zig");
const entries = @import("entries.zig");
const limits = @import("limits.zig");
const action_ops = @import("action_ops.zig");
const kv_entries = @import("kv_entries.zig");

const Int = schema.Int;
const Bytes = schema.Bytes;
const Optional = schema.Optional;
const Record = schema.Record;
const BoundedList = schema.BoundedList;

/// A namespace's id (`namespace/table.zig`); 0 names none.
pub const NamespaceId = kv_entries.NamespaceId;
pub const MAX_ACTION_NAME: u32 = 256;
pub const ActionName = Bytes(MAX_ACTION_NAME);
/// Run ids are made by the server: at most `run_id.MAX_ID_LEN` bytes.
pub const MAX_RUN_ID: u32 = 42;
pub const RunId = Bytes(MAX_RUN_ID);
pub const Holder = Bytes(action_ops.MAX_WORKER_ID);
pub const MAX_INPUT: u32 = 64 * 1024;
pub const MAX_LABELS: u32 = 4096;
pub const MAX_OWNER: u32 = action_ops.MAX_OWNER;
/// A lease's floor, above three election timeouts, so a new leader's
/// grace never outlasts it; and its ceiling, which also bounds how long
/// one delivery may be held, however often it's touched.
pub const MIN_LEASE_MS: u64 = 5 * 1000;
pub const MAX_LEASE_MS: u64 = 12 * 60 * 60 * 1000;
pub const MAX_HOLD_MS: u64 = MAX_LEASE_MS;
/// The longest a release may hold a run back before it is ready again.
pub const MAX_DELAY_MS: u64 = 24 * 60 * 60 * 1000;
/// The most leases one expire entry ends: at about 2.4 µs a lease, 24
/// apply in under a quarter of a single-node commit, and a backlog drains
/// as one expire after another.
pub const MAX_EXPIRE_ITEMS: u32 = 24;
/// A retried await's key, so it gets the delivery the first one made.
pub const MAX_REQUEST_KEY: u32 = 64;

pub const LeaseMs = schema.Range(u64, MIN_LEASE_MS, MAX_LEASE_MS);
/// A named outcome a workflow step follows ("success" when none is named).
pub const MAX_OUTCOME: u32 = 256;
pub const Outcome = Bytes(MAX_OUTCOME);

/// Where a run came from.
pub const Source = enum(u8) { direct = 0, workflow = 1, trigger = 2 };

/// The delivery a report or touch names: the deliver entry's (term, index).
pub const Token = Record(&.{
    .{ .name = "term", .T = Int(u64) },
    .{ .name = "index", .T = Int(u64) },
});

/// Attempts an action's runs get, the first counted.
pub const MAX_ATTEMPTS: u32 = 1000;

pub const Register = Record(&.{
    .{ .name = "ns", .T = NamespaceId },
    .{ .name = "name", .T = ActionName },
    .{ .name = "owner", .T = Bytes(MAX_OWNER) },
    .{ .name = "lease_ms", .T = LeaseMs },
    .{ .name = "max_attempts", .T = schema.Range(u32, 1, MAX_ATTEMPTS) },
});

pub const Delete = Record(&.{
    .{ .name = "ns", .T = NamespaceId },
    .{ .name = "name", .T = ActionName },
});

/// An ended run deleted, its history with it: the incarnation its leader
/// read, so only that one goes.
pub const RunDelete = Record(&.{
    .{ .name = "ns", .T = NamespaceId },
    .{ .name = "action", .T = ActionName },
    .{ .name = "run", .T = RunId },
    .{ .name = "created_ns", .T = Int(u64) },
});

/// The most runs and orphaned histories one bulk delete takes, together:
/// each sends one `history_drop`, one short of what an entry may send.
pub const MAX_RUNS_DELETE: u32 = 63;
/// A workflow run id's longest, which an action's is under.
pub const MAX_ANY_RUN_ID: u32 = 596;

/// One ended run a bulk delete takes, as its leader read it: its
/// incarnation, and when it ended, which keys its place in the ended index.
pub const DeletedRun = Record(&.{
    .{ .name = "run", .T = Bytes(MAX_ANY_RUN_ID) },
    .{ .name = "created_ns", .T = Int(u64) },
    .{ .name = "completed_ms", .T = Int(i64) },
});

const deleted_bytes = MAX_RUNS_DELETE * DeletedRun.max_size + @sizeOf(u32);

/// A workflow's or an action's ended runs deleted, those that ended
/// before `before_ms`, with their histories; and the histories its leader
/// found orphaned under that owner. Each is checked again at apply.
pub const RunsDelete = Record(&.{
    .{ .name = "ns", .T = NamespaceId },
    .{ .name = "owner", .T = Bytes(MAX_OWNER) },
    .{ .name = "before_ms", .T = Int(i64) },
    .{ .name = "runs", .T = BoundedList(DeletedRun, MAX_RUNS_DELETE, deleted_bytes) },
    .{ .name = "orphans", .T = BoundedList(DeletedRun, MAX_RUNS_DELETE, deleted_bytes) },
});

pub const Invoke = Record(&.{
    .{ .name = "ns", .T = NamespaceId },
    .{ .name = "action", .T = ActionName },
    .{ .name = "run", .T = RunId },
    .{ .name = "input", .T = Bytes(MAX_INPUT) },
    .{ .name = "labels", .T = Optional(Bytes(MAX_LABELS)) },
    .{ .name = "source", .T = schema.Enum(Source) },
    .{ .name = "caller_run", .T = Optional(Bytes(limits.MAX_QUALIFIED_KEY)) },
    // The calling workflow's name. Its runs are placed by that name, a run
    // id the client chose included, so the name, not the run id, says
    // which group the run's end is told on.
    .{ .name = "caller_workflow", .T = Optional(Bytes(limits.MAX_QUALIFIED_KEY)) },
});

/// A worker given a ready run. `due` is the ready key the leader chose it
/// by, so the entry names that key; a run that has moved since isn't
/// delivered.
pub const Deliver = Record(&.{
    .{ .name = "ns", .T = NamespaceId },
    .{ .name = "action", .T = ActionName },
    .{ .name = "run", .T = RunId },
    .{ .name = "due_ns", .T = Int(u64) },
    .{ .name = "holder", .T = Holder },
    .{ .name = "request_key", .T = Optional(Bytes(MAX_REQUEST_KEY)) },
    // The leader fills in the action's lease when the await names none,
    // so the deadline follows from the entry alone.
    .{ .name = "lease_ms", .T = LeaseMs },
});

/// A delivery completed by its holder. `expiry_ns` is the run's expiry as
/// the leader saw it: its deadline key goes with the lease when it is
/// still the run's.
pub const RequestKey = Optional(Bytes(MAX_REQUEST_KEY));

pub const Settle = Record(&.{
    .{ .name = "ns", .T = NamespaceId },
    .{ .name = "action", .T = ActionName },
    .{ .name = "run", .T = RunId },
    .{ .name = "holder", .T = Holder },
    // The delivery's request key, if it had one: its record goes too.
    .{ .name = "request_key", .T = RequestKey },
    .{ .name = "deliveries", .T = Int(u32) },
    .{ .name = "token", .T = Token },
    .{ .name = "expiry_ns", .T = Int(u64) },
    .{ .name = "outcome", .T = Outcome },
    .{ .name = "result", .T = Bytes(action_ops.MAX_OUTPUT) },
});

/// A delivery handed back: failed (retried unless `retry` is false or its
/// attempts are spent), or abandoned, which counts the delivery but not a
/// failure.
pub const Release = Record(&.{
    .{ .name = "ns", .T = NamespaceId },
    .{ .name = "action", .T = ActionName },
    .{ .name = "run", .T = RunId },
    .{ .name = "holder", .T = Holder },
    .{ .name = "request_key", .T = RequestKey },
    .{ .name = "deliveries", .T = Int(u32) },
    .{ .name = "token", .T = Token },
    .{ .name = "expiry_ns", .T = Int(u64) },
    .{ .name = "abandoned", .T = schema.Bool },
    .{ .name = "retry", .T = schema.Bool },
    .{ .name = "delay_ms", .T = schema.DurationMs(MAX_DELAY_MS) },
    .{ .name = "error", .T = Bytes(action_ops.MAX_ERROR) },
});

/// A delivery's lease moved out. It names the delivery (holder, count and
/// token, as a settle does), its own lease, when it began (`held_since_ns`,
/// so the hold ceiling follows from the entry) and the expiry the leader
/// saw, whose key it replaces.
pub const Extend = Record(&.{
    .{ .name = "ns", .T = NamespaceId },
    .{ .name = "action", .T = ActionName },
    .{ .name = "run", .T = RunId },
    .{ .name = "holder", .T = Holder },
    .{ .name = "deliveries", .T = Int(u32) },
    .{ .name = "token", .T = Token },
    .{ .name = "expiry_ns", .T = Int(u64) },
    .{ .name = "held_since_ns", .T = Int(u64) },
    .{ .name = "lease_ms", .T = LeaseMs },
});

/// A deadline key the expire duty found past due: (`expiry_ns`, run). The
/// key is the lease's identity: if the run is leased until exactly then,
/// that lease has expired, whichever delivery or extend set it; otherwise
/// the lease moved on and only the key goes.
pub const ExpireItem = Record(&.{
    .{ .name = "ns", .T = NamespaceId },
    .{ .name = "action", .T = ActionName },
    .{ .name = "run", .T = RunId },
    .{ .name = "expiry_ns", .T = Int(u64) },
    // The live delivery's holder and request key, as the duty read them:
    // its request record goes with the lease.
    .{ .name = "holder", .T = Holder },
    .{ .name = "request_key", .T = RequestKey },
});

/// The most bytes one expire's items take: a holder can be long, so the
/// duty stops adding items short of it.
pub const MAX_EXPIRE_BYTES: u32 = 512 * 1024;

pub const Expire = Record(&.{
    .{ .name = "items", .T = BoundedList(ExpireItem, MAX_EXPIRE_ITEMS, MAX_EXPIRE_BYTES) },
});

// ─── Hand-backs: a task its await couldn't give, back to the run's shard ──

/// A delivery its worker never got (its await went away), handed back to
/// the run's shard: logged where the await was, and sent from there. The
/// run's shard ends the lease from its own record of it, as a worker's
/// abandon would.
pub const Abandon = Record(&.{
    .{ .name = "ns", .T = NamespaceId },
    .{ .name = "action", .T = ActionName },
    .{ .name = "run", .T = RunId },
    // Whom the task was for, when the await's shard knew; else the run says.
    .{ .name = "holder", .T = Holder },
    .{ .name = "deliveries", .T = Int(u32) },
    .{ .name = "token", .T = Token },
});

// ─── Calls: a workflow step's action run, asked for over a channel ───────

/// The calling workflow's name: its runs are placed by it, so it names the
/// slot a call's answers go back to.
pub const CallerWorkflow = Bytes(limits.MAX_QUALIFIED_KEY);
pub const StepName = Bytes(limits.MAX_QUALIFIED_KEY);

/// What a step calls: an action's run, or a child workflow's.
pub const CallKind = enum(u8) { action = 1, workflow = 2 };

/// The action's or the child workflow's name.
pub const TargetName = Bytes(limits.MAX_QUALIFIED_KEY);
/// A child workflow's pinned version; "" for its latest, and for actions.
pub const MAX_VERSION: u32 = 128;
pub const Version = Bytes(MAX_VERSION);

/// A step asking for a run of an action or a child workflow, logged on the
/// workflow's shard: its call is recorded there and the run's start sent to
/// the callee's slot. `run` is chosen here, so asking again names the same
/// run.
pub const Call = Record(&.{
    .{ .name = "ns", .T = NamespaceId },
    .{ .name = "kind", .T = schema.Enum(CallKind) },
    .{ .name = "caller_run", .T = Bytes(limits.MAX_QUALIFIED_KEY) },
    .{ .name = "caller_workflow", .T = CallerWorkflow },
    .{ .name = "step", .T = StepName },
    .{ .name = "target", .T = TargetName },
    .{ .name = "version", .T = Version },
    .{ .name = "run", .T = RunId },
    .{ .name = "input", .T = Bytes(MAX_INPUT) },
    // Whether the step waits for an action not registered yet.
    .{ .name = "can_wait", .T = schema.Bool },
    // The calling run's pace after the lap that called (`workflow/pacing.zig`
    // Seed): a child starts from it. For an action, unread.
    .{ .name = "pace_tokens", .T = Int(u32) },
    .{ .name = "pace_paced_ms", .T = Int(u32) },
    .{ .name = "pace_unpaced_ms", .T = Int(u16) },
    .{ .name = "pace_in_stretch", .T = schema.Bool },
});

/// A call whose action wasn't registered, asked for again: its start is
/// sent again from the recorded call.
pub const CallRetry = Record(&.{
    .{ .name = "ns", .T = NamespaceId },
    .{ .name = "slot", .T = Int(u16) },
    .{ .name = "run", .T = RunId },
});

/// A call its step is done with: resolved, given up on, or its workflow
/// cancelled. Its record goes.
pub const CallClear = Record(&.{
    .{ .name = "ns", .T = NamespaceId },
    .{ .name = "slot", .T = Int(u16) },
    .{ .name = "run", .T = RunId },
});

/// How the callee's shard took a call's start.
pub const Answer = enum(u8) {
    /// The run exists: it was created, or was already.
    started = 1,
    /// No such action is registered.
    no_action = 2,
    /// Reserved: the action's slot moved to another shard, to be asked
    /// there. Nothing answers it until slots move.
    moved = 3,
    /// Its run id names another caller's run (a clock stepped back): this
    /// call has no run, and won't.
    conflict = 4,
    /// A repair skipped the start, the channel message that carried it: it
    /// never runs. The reply's `why` names the repair.
    skipped = 5,
    /// The start was refused: the child's workflow was disabled when it
    /// applied. This call has no run. The reply's `why` says so.
    refused = 6,
    /// The action's shard is at its memory share: no run was started, and
    /// the call may ask again once memory frees. The reply's `why` says so.
    over_budget = 7,
    /// The callee's namespace is at its run-history quota on its shard: no
    /// run was started, and the call asks again later, however long that
    /// takes. The reply's `why` gives the figures.
    over_quota = 8,
};

/// The action's shard's answer to a call's start, sent back to the
/// caller's slot from the entry that applied the start.
pub const Reply = Record(&.{
    .{ .name = "ns", .T = NamespaceId },
    .{ .name = "slot", .T = Int(u16) },
    .{ .name = "run", .T = RunId },
    .{ .name = "answer", .T = schema.Enum(Answer) },
    // Why, when it's `skipped` or `refused`.
    .{ .name = "why", .T = Optional(Bytes(MAX_SKIP_WHY)) },
});

/// Most a skip's `why` says.
pub const MAX_SKIP_WHY = 128;

/// How a called run ended.
pub const DoneStatus = enum(u8) { completed = 1, failed = 2, timed_out = 3, cancelled = 4 };

/// A child workflow's start, sent by its parent's call to the child
/// workflow's slot: the child's shard keeps it as the child's parent until
/// the child ends, and starts it.
pub const ChildStart = Record(&.{
    .{ .name = "ns", .T = NamespaceId },
    .{ .name = "parent_slot", .T = Int(u16) },
    .{ .name = "parent_run", .T = Bytes(limits.MAX_QUALIFIED_KEY) },
    .{ .name = "parent_workflow", .T = CallerWorkflow },
    .{ .name = "workflow", .T = TargetName },
    .{ .name = "version", .T = Version },
    .{ .name = "run", .T = RunId },
    .{ .name = "input", .T = Bytes(MAX_INPUT) },
    // The calling run's pace after the lap that called (`workflow/pacing.zig`
    // Seed): a child starts from it.
    .{ .name = "pace_tokens", .T = Int(u32) },
    .{ .name = "pace_paced_ms", .T = Int(u32) },
    .{ .name = "pace_unpaced_ms", .T = Int(u16) },
    .{ .name = "pace_in_stretch", .T = schema.Bool },
});

/// A child the child's shard couldn't start, and the answer its parent
/// gets: `no_action` for no such workflow or version, `conflict` for a run
/// id another run already holds. Its record goes.
pub const ChildRefuse = Record(&.{
    .{ .name = "ns", .T = NamespaceId },
    .{ .name = "run", .T = RunId },
    .{ .name = "answer", .T = schema.Enum(Answer) },
    // Why, for its parent's call: the quota's figures when `over_quota`.
    .{ .name = "why", .T = Optional(Bytes(MAX_SKIP_WHY)) },
});

/// A called run ended: sent to the caller's slot from the entry that
/// ended it, with what it returned.
pub const Done = Record(&.{
    .{ .name = "ns", .T = NamespaceId },
    .{ .name = "slot", .T = Int(u16) },
    .{ .name = "run", .T = RunId },
    .{ .name = "status", .T = schema.Enum(DoneStatus) },
    .{ .name = "outcome", .T = Outcome },
    .{ .name = "result", .T = Bytes(action_ops.MAX_OUTPUT) },
    // A child workflow run's pace as it ended (`workflow/pacing.zig`):
    // durations from the entry that ended it. Zero for an action's run.
    .{ .name = "back_paced_ms", .T = Int(u32) },
    .{ .name = "back_unpaced_ms", .T = Int(u16) },
    .{ .name = "back_in_stretch", .T = schema.Bool },
    // Its bucket as it ended, and whether this end reports a pace at all:
    // a workflow run's does, an action's never. Zero tokens with the flag is
    // a child that ended dry.
    .{ .name = "back_tokens_milli", .T = Int(u32) },
    .{ .name = "back_reported", .T = schema.Bool },
});

pub const table = [_]entries.Entry{
    .{ .name = "action.register", .type_code = 0x70, .payload = Register, .max_payload = Register.max_size, .doc = "An action registered, or its definition replaced." },
    .{ .name = "action.delete", .type_code = 0x71, .payload = Delete, .max_payload = Delete.max_size, .doc = "An action deleted." },
    .{ .name = "action.invoke", .type_code = 0x72, .payload = Invoke, .max_payload = Invoke.max_size, .doc = "A run created, ready at once." },
    .{ .name = "action.deliver", .type_code = 0x74, .payload = Deliver, .max_payload = Deliver.max_size, .doc = "A ready run given to a worker under a new token." },
    .{ .name = "action.settle", .type_code = 0x75, .payload = Settle, .max_payload = Settle.max_size, .doc = "A delivery completed by its holder." },
    .{ .name = "action.release", .type_code = 0x76, .payload = Release, .max_payload = Release.max_size, .doc = "A delivery failed or abandoned by its holder." },
    .{ .name = "action.extend", .type_code = 0x77, .payload = Extend, .max_payload = Extend.max_size, .doc = "A delivery's lease moved out by its holder." },
    .{ .name = "action.expire", .type_code = 0x78, .payload = Expire, .max_payload = Expire.max_size, .doc = "Leases past their deadline ended, as failures." },
    .{ .name = "action.run_delete", .type_code = 0x79, .payload = RunDelete, .max_payload = RunDelete.max_size, .doc = "An ended run deleted, its history with it." },
    .{ .name = "step.call_retry", .type_code = 0x7A, .payload = CallRetry, .max_payload = CallRetry.max_size, .doc = "A call whose action wasn't registered, its start sent again." },
    .{ .name = "step.call_clear", .type_code = 0x7B, .payload = CallClear, .max_payload = CallClear.max_size, .doc = "A call its step is done with, its record dropped." },
    .{ .name = "call.reply", .type_code = 0x7C, .payload = Reply, .max_payload = Reply.max_size, .doc = "A message: the callee's shard's answer to a call's start." },
    .{ .name = "call.done", .type_code = 0x7D, .payload = Done, .max_payload = Done.max_size, .doc = "A message: a called run ended, and what it returned." },
    .{ .name = "workflow.child_start", .type_code = 0x55, .payload = ChildStart, .max_payload = ChildStart.max_size, .doc = "A message: a child workflow's start, kept as its parent until it ends." },
    // The action range (0x70-0x7F) is full: both bulk deletes sit after
    // the workflow entries.
    .{ .name = "workflow.runs_delete", .type_code = 0x59, .payload = RunsDelete, .max_payload = RunsDelete.max_size, .doc = "A workflow's ended runs deleted, oldest first, with their histories." },
    .{ .name = "action.runs_delete", .type_code = 0x5A, .payload = RunsDelete, .max_payload = RunsDelete.max_size, .doc = "An action's ended runs deleted, oldest first, with their histories." },
    .{ .name = "workflow.child_refuse", .type_code = 0x56, .payload = ChildRefuse, .max_payload = ChildRefuse.max_size, .doc = "A child its shard couldn't start: its parent told why." },
    .{ .name = "action.abandon_send", .type_code = 0x7E, .payload = Abandon, .max_payload = Abandon.max_size, .doc = "A task its await couldn't give, sent back to its run's shard." },
    .{ .name = "action.abandon", .type_code = 0x7F, .payload = Abandon, .max_payload = Abandon.max_size, .doc = "A message, after its commit: a task handed back, whose lease the run's leader ends." },
};

/// The payload schema of entry type `code`.
pub fn Payload(comptime code: u8) type {
    for (table) |e| if (e.type_code == code) return e.payload;
    @compileError(std.fmt.comptimePrint("no action entry with type 0x{x}", .{code}));
}

comptime {
    entries.check(&table);
    for (table) |e| std.debug.assert(e.max_payload <= limits.MAX_LOG_ENTRY_PAYLOAD);
}
