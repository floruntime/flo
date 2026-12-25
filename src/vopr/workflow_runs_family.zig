//! Workflow runs as the server keeps them: the runs machine
//! (`workflow/runs_machine.zig`) on the definitions' store (a start reads
//! whether its workflow is enabled), the checker comparing its families'
//! checksums, and each entry checked against a ledger of the runs the
//! entries made, kept apart from the machine:
//!
//! - a start creates its run, its first history event, its idempotency key
//!   and its workflow's count; one whose key started a run already creates
//!   nothing, one whose run exists is refused, a client or schedule start
//!   of a disabled workflow is refused, and a disabled child creates no run
//!   and is refused to its parent without the entry being refused;
//! - a schedule start fires its slot, which never moves back; no other
//!   start moves it, whatever its key;
//! - a step applies only at its run's rev, and never after the run ends;
//!   it sets what the run waits for, and may end it;
//! - a step leaves its run's call only by taking its end (once the call
//!   has ended or is gone, its record going with it) or by ending the run;
//!   a step's call is recorded, and its start sent, once per (workflow's
//!   slot, callee);
//! - a call settles once: a reply answers only a sent call; its run's end
//!   moves it to done only from sent or started, never over a refusal or
//!   no action; a retry asks again only for one no action took, sending
//!   its start again; a clear drops it;
//! - a completion ends its run once, with its history (the last 256) and
//!   step outputs; another with the same status changes nothing, one with
//!   another status is refused;
//! - a child's parent hears its start (only a child start's), its refusal,
//!   a disabled workflow, and its end, each once; a child's start that
//!   would take its shard past its share is answered over_budget,
//!   recording nothing;
//! - a signal is held by its run, refused when the run is gone, has ended
//!   or holds 64 no wait took; one of the type the run waits on wakes it,
//!   moving its rev, and is still held. A step names the types its waits
//!   took, each the earliest held of its type not already named; a step
//!   naming one the run doesn't hold, or waiting on a type the run still
//!   holds after its takes, is refused, and only a step that applies takes
//!   anything. A run's end drops every signal it holds;
//! - a delete takes only an ended run, of the incarnation it names: its
//!   record, its idempotency key and, once its drop lands, every history
//!   row; a drop lost past its retries leaves the rows, marked orphaned.
//!   One for a run not there, a resend included, changes nothing. Its id
//!   and key may start a new run, and no apply sends history for a run
//!   ended before it or not there;
//! - the store holds what the ledger holds, and on its own: each workflow's
//!   count is its runs not ended, each run's history is its last seqs, each
//!   idempotency key names a run of that workflow with that key, a run
//!   waits exactly when its status says so, and each recorded call's caller
//!   has ended or waits on it.

const std = @import("std");
const entry_mod = @import("../storage/ual/entry.zig");
const persistence = @import("../storage/persistence.zig");
const store_mod = @import("../contract/store.zig");
const machine_mod = @import("../contract/machine.zig");
const view_mod = @import("../contract/view.zig");
const channels = @import("../contract/channels.zig");
const schema = @import("../protocol/schema.zig");
const ae = @import("../protocol/action_entries.zig");
const router = @import("../node/router.zig");
const rm = @import("../workflow/runs_machine.zig");
const hq = @import("../budget/history_quota.zig");
const calls_mod = @import("../actions/calls_machine.zig");
const hm = @import("../stream/history_machine.zig");
const he = @import("../protocol/history_entries.zig");
const history_lane = @import("history_lane.zig");
const limits = @import("../protocol/limits.zig");
const ce = @import("../protocol/channel_entries.zig");
const defs_family = @import("workflow_defs_family.zig");
const pool = @import("../budget/pool.zig");
const gate = @import("../budget/gate.zig");
const memory_gate = @import("memory_gate.zig");
const start_verdict = @import("../budget/start_verdict.zig");
const settings = @import("../settings/machine.zig");

const Allocator = std.mem.Allocator;
const EntryType = entry_mod.EntryType;
const RunStatus = rm.RunStatus;
const NS: @import("../namespace/table.zig").Id = .default;
const NAMES = defs_family.NAMES;

/// Room for each run to start; a delete frees its id for another.
const RUNS = blk: {
    @setEvalBranchQuota(100_000);
    var out: [128][]const u8 = undefined;
    for (&out, 0..) |*x, i| x.* = std.fmt.comptimePrint("r{d}", .{i});
    break :blk out;
};
/// Client keys, and a schedule's (its slot last): slots out of order, so a
/// later start can carry an earlier slot.
const IDEMS = [_][]const u8{ "k0", "k1", "_schedule:16:w:3000", "_schedule:16:w:1000", "_schedule:16:w:2000", "_trigger:16:1:ev@1:0", "_trigger:16:2:ev@3:1" };
const SLOT_OF = [_]?i64{ null, null, 3000, 1000, 2000, null, null };
/// Where a trigger's start says it read: a few namespaces, makings and
/// streams, so its place moves on, is replaced, and holds against a start
/// read from an older making.
const T_NS = [_]u32{ 16, 17 };
const T_MADE = [_]u64{ 1, 2 };
const T_STREAMS = [_][]const u8{ "ev", "other" };
const EVENTS = [_][]const u8{ "workflow_started", "schedule_started", "trigger_started", "child_started" };
const SCHEDULE = 1;
const TRIGGER = 2;
const CHILD = 3;
const STEPS = [_][]const u8{ "a", "b", "c" };
const OUTCOMES = [_][]const u8{ "done", "failed" };
const OUTPUTS = [_][]const u8{ "o0", "o1" };
const PARENT_RUNS = [_][]const u8{ "p0", "p1" };
const PARENT_SLOTS = [_]u16{ 3, 700 };
const ENDS = [_]RunStatus{ .completed, .failed, .cancelled, .timed_out };
const INPUT = "{}";
/// What a run is started with: nothing much, more than a run's search
/// attributes have room for, or no JSON at all. Under half a chunk, so a
/// start's event waits with the next.
const LONG_FIELD = "\"" ++ @as([1400]u8, @splat('x')) ++ "\"";
/// The last is a trigger's alone, its event the longest a stream takes: its
/// start is longer than any other's may be.
const INPUTS = [_][]const u8{ INPUT, "{\"k\":" ++ LONG_FIELD ++ "}", "[1", &LARGE_INPUT };
const LARGE = 3;
const LARGE_INPUT = blk: {
    var out: [limits.MAX_PERSIST_PAYLOAD - 40]u8 = @splat('x');
    out[0] = '"';
    out[out.len - 1] = '"';
    break :blk out;
};
/// The largest entry `make` makes, with room for a start's own fields.
pub const LARGE_ENTRY: usize = LARGE_INPUT.len + 1024;
/// What a failed run says of the events that couldn't start it.
const REASON = "events too large for a run's input: 2 from 1-0 to 1-1 of stream \"ev\", the largest 70000 bytes, at most 65515 fit";
/// What a run of the version with search attributes keeps of each input,
/// past its start's time, and what its history says was left out.
const KEPT_OF = [_][]const u8{
    "\"k\":null,\"whole\":{},\"again\":{}",
    "\"k\":" ++ LONG_FIELD ++ ",\"whole\":{\"k\":" ++ LONG_FIELD ++ "},\"again\":null",
    "\"k\":null,\"whole\":null,\"again\":null",
    "\"k\":null,\"whole\":null,\"again\":null",
};
const LEFT_OUT_OF = [_]?[]const u8{ null, "no room in 4096 bytes for: again", "the input isn't JSON, so nothing was read for: k, whole, again", "no room in 4096 bytes for: whole, again" };
/// The input run `r` is started with: by its index, not a draw, which would
/// move every recorded seed.
fn inputOf(r: usize) usize {
    return switch (r % 8) {
        3 => 1,
        6 => 2,
        else => 0,
    };
}
/// The whole store is checked at every index this divides, as the
/// checksums are sampled; the run an entry names, at every one.
const SWEEP_EVERY = 16;
const DISABLED_WHY = "workflow is disabled";

/// A step's callees: few, so two runs of a workflow (or of two workflows
/// on one slot) call one now and then, and share its record.
const CALLEES = [_][]const u8{ "c0", "c1", "c2", "c3", "c4", "c5" };
const ACTION_TARGET = "act";
const CHILD_TARGET = "cw";
const SIGNAL = "sig";
/// Signal types: a run waits on one of these, and is sent them.
const SIG_TYPES = [_][]const u8{ SIGNAL, "go", "stop" };
const SIG_PAYLOADS = [_][]const u8{ "", "p1" };
/// A run holds at most this many signals no wait took.
const SIGNAL_BOUND = 64;
comptime {
    if (rm.MAX_SIGNALS != SIGNAL_BOUND) @compileError("the runs machine's signal bound is not the specification's 64");
}
const WAIT_ONS = CALLEES ++ SIG_TYPES;
const PROGRESS = [_][]const u8{ "", "{\"n\":1}" };
/// Past what a step's counters may hold: refused.
const OVERSIZED: [rm.MAX_PROGRESS + 1]u8 = @splat('x');
const WHYS = [_][]const u8{"lost"};
const DONE_OUTCOMES = [_][]const u8{ "", "ok" };
const RESULTS = [_][]const u8{ "", "r0" };

/// A run's history past its start's event: a step's events are "e" at 0
/// ms, a cancel's is "c" at its entry's stamp. Not named by seq: a step
/// made at a rev ahead of the leader's may apply after another step.
const STEP_EVENT = "e";
const CANCEL_EVENT = "c";

/// The one of `list` equal to `s`, so the ledger holds no entry's bytes.
fn static(comptime list: []const []const u8, s: []const u8) ?[]const u8 {
    for (list) |x| if (std.mem.eql(u8, x, s)) return x;
    return null;
}

fn targetOf(kind: ae.CallKind) []const u8 {
    return switch (kind) {
        .action => ACTION_TARGET,
        .workflow => CHILD_TARGET,
    };
}

/// A name's slot: a call's target's, and a workflow's, which its runs'
/// calls are keyed under and answered on.
fn slotOf(name: []const u8) u16 {
    return @intCast(router.nsKeySlot(NS, name));
}

/// The first workflow whose runs share `w`'s slot, which its calls are
/// keyed under.
fn slotOwner(w: usize) usize {
    return slotOwnerOf(slotOf(NAMES[w])).?;
}

fn slotOwnerOf(slot: u16) ?usize {
    for (NAMES, 0..) |name, i| if (slotOf(name) == slot) return i;
    return null;
}

pub const WorkflowRuns = struct {
    scratch: std.heap.ArenaAllocator,
    /// What landed of each run's history.
    landed: history_lane.Landed = .{},
    ledger: Ledger = .{},
    /// Since its namespace's in-flight history reached its part: what it
    /// may grow to, its in-flight history then and every live run's
    /// reserve then. The leader holds steps there, as a shard's does, so a
    /// run's history may grow only by what its reserve counts. Null under
    /// the part.
    quota_cap: ?u64 = null,
    /// The runs that took their one step in flight past the part.
    held_stepped: [RUNS.len]bool = @splat(false),
    /// How many times its runs reached the part.
    quota_crossings: u64 = 0,
    /// The share of entries made bulk deletes: 0 but in the bulk-deletes
    /// slice, which draws for it.
    bulk_percent: u8 = 0,

    /// What a run waits for, as its last step set it.
    const WaitL = struct {
        wait: rm.Wait = .none,
        kind: ae.CallKind = .action,
        slot: u16 = 0,
        on: []const u8 = "",
        due_ms: i64 = 0,
        timeout_to: []const u8 = "",
    };

    const RunL = struct {
        wf: usize,
        status: RunStatus,
        stepped: bool,
        idem: ?usize,
        created_ms: i64,
        /// The stamp its start applied at: its incarnation.
        created_ns: u64,
        completed_ms: i64 = 0,
        output: ?[]const u8 = null,
        hist_next: u64,
        /// The start's event, at seq 0.
        started: usize,
        /// Which of `INPUTS` it started with, and whether its definition
        /// gave it search attributes.
        input: usize,
        attributes: bool,
        /// Its steps taken: a step applies only at this.
        rev: u64 = 0,
        /// The seq of a cancel's event, at `completed_ms`.
        ended_at: ?u64 = null,
        outs: [STEPS.len]?OutL = @splat(null),
        step: ?usize = null,
        wait: WaitL = .{},
        progress: []const u8 = "",
        /// Signals it holds that no wait took, earliest first, and the
        /// seq the next one is given.
        held: [SIGNAL_BOUND]SigL = undefined,
        held_n: usize = 0,
        sig_next: u64 = 0,
        /// Its rev after a signal woke it, while no step has moved it since.
        woken_rev: ?u64 = null,
        /// What each of its last `HIST_RING` events is, by seq: a step's,
        /// or a signal's. More than a run's pending chunk ever holds.
        hist: [HIST_RING]HistL = undefined,
    };
    const OutL = struct { outcome: []const u8, output: []const u8 };
    const SigL = struct { type: usize, payload: usize, seq: u64, at_ms: i64 };
    const HIST_RING = 256;
    comptime {
        // The smallest event a run's pending chunk holds is a step's.
        std.debug.assert(rm.HIST_CHUNK / (8 + 4 + STEP_EVENT.len + 4 + 8) < HIST_RING);
    }
    const HistL = struct { kind: enum(u8) { step, received, matched, left_out }, type: u8 = 0, at_ms: i64 = 0 };

    /// What happened, by class: each is reached by some seed of a swarm,
    /// or the swarm fails.
    pub const Class = enum {
        /// A step decided before a signal woke its run, refused for the rev.
        wake_moved_rev,
        /// A step taking a signal its run doesn't hold.
        takes_missing,
        /// A step waiting on a signal its run holds.
        stale_wait,
        /// A signal to a run holding as many as it may.
        signal_full,
        signal_to_ended,
        signal_to_unknown,
        /// A run ending while it holds signals.
        ended_holding,
        /// A step taking two of one type, applied.
        takes_repeat,
        /// A call's start answered over its action's shard's memory share.
        call_held,
        /// A held call asked for again.
        held_call_retried,
        /// A trigger's start refused for not following the place logged.
        trigger_out_of_order,
        /// A child's start its shard answered over its memory share
        /// (reached only under one).
        child_held,
        /// A client's, schedule's or trigger's start refused past its
        /// shard's memory share (reached only under one).
        start_held,
        /// A child's run start held there: its parent answered over_budget.
        child_start_held,
        /// A child's start with no pending parent record, creating nothing.
        child_unasked,
        /// A definition's create refused past the share (the definitions
        /// model's verdict, counted here so a swarm reports it).
        create_held,
        /// A delete of a run not there: never one, or deleted already.
        delete_missing,
        /// A delete naming another incarnation than the run's.
        delete_other_incarnation,
        /// A delete of a run not ended.
        delete_live,
        /// A delete whose drop is lost past its retries.
        delete_orphaned,
        /// A start of a deleted run's id.
        deleted_id_reused,
        /// A run a bulk delete took.
        bulk_deleted,
        /// A signal refused past the share.
        signal_held,
        /// A signal that wakes its run, taken past the share within the slack.
        wake_in_slack,
        /// A step or cancel naming an earlier incarnation's workflow.
        workflow_mismatch,
        /// A step or cancel for an earlier incarnation of its workflow.
        stale_incarnation,
        /// A step keeping its run's call's result as its step's output.
        result_kept,
        /// One taking the result of a call gone, or that didn't complete.
        result_refused,
        /// An admitted start's rate bucket, stored as given.
        rate_stored,
        /// A start whose search attributes were left out for want of room.
        attributes_no_room,
        /// The same, for an input that isn't JSON.
        attributes_unread,
        /// A trigger's start of a failed run, saying why.
        started_failed,
        /// A trigger's start longer than any other's may be, on a
        /// ring with room for it.
        large_start,
    };

    /// Classes reached only in the bulk-deletes slice.
    pub fn bulkOnly(c: Class) bool {
        return c == .bulk_deleted;
    }

    /// Classes reached only under a memory share.
    pub fn underShareOnly(c: Class) bool {
        return c == .child_held or c == .start_held or c == .child_start_held or c == .create_held or c == .signal_held or c == .wake_in_slack;
    }

    /// Reached only without a share, which the plain swarm requires: held
    /// at one, most signals are refused, so a run seldom holds as many as
    /// it may; and most starts are, large ones first, so a deleted run's id
    /// seldom starts again, and a step for its earlier incarnation seldom meets one.
    /// With few runs started, few make a call, and one held is seldom asked
    /// for again.
    pub fn withoutShareOnly(c: Class) bool {
        return c == .held_call_retried or c == .large_start or c == .signal_full or c == .deleted_id_reused or c == .workflow_mismatch or c == .stale_incarnation;
    }
    const PerDefL = struct { active: u32, fired_ms: i64, place: ?PlaceL = null };
    /// A trigger's place: the stream (namespace, making, name) and how far in.
    const PlaceL = struct { ns: u32, made: u64, stream: usize, ts: u64, seq: u64 };

    /// Where a trigger's start read moves its workflow's place. Another
    /// stream, or a later making of this one, is a new place; an earlier
    /// making is a stale read and changes nothing; in this making the place
    /// only goes forward.
    /// Where `place` is in the stream `at` read, as a trigger's start
    /// checks it: (0, 0) in another stream or making, or none.
    fn placeIn(place: ?PlaceL, at: PlaceL) struct { u64, u64 } {
        const p = place orelse return .{ 0, 0 };
        if (p.ns != at.ns or p.stream != at.stream or p.made != at.made) return .{ 0, 0 };
        return .{ p.ts, p.seq };
    }

    fn placeAfter(was: ?PlaceL, at: PlaceL) PlaceL {
        const p = was orelse return at;
        if (p.ns != at.ns or p.stream != at.stream) return at;
        if (at.made > p.made) return at;
        if (at.made < p.made) return p;
        if (at.ts < p.ts or (at.ts == p.ts and at.seq <= p.seq)) return p;
        return at;
    }
    /// A run's pace as a record carries it (`workflow/pacing.zig`): the seed
    /// a call sends its child, or the pace a child's end tells its caller.
    /// Apply copies it and never reads it.
    const PaceL = struct { tokens: u32 = 0, paced_ms: u32 = 0, unpaced_ms: u16 = 0, in_stretch: bool = false, reported: bool = false };
    const ParentL = struct { slot: usize, parent_run: usize, started: bool, pace: PaceL = .{} };
    /// A step's call, under its workflow's slot and its callee.
    const CallL = struct {
        kind: ae.CallKind,
        caller: usize,
        /// The caller's incarnation when its step made the call.
        caller_created_ns: u64,
        wf: usize,
        step: usize,
        can_wait: bool,
        state: calls_mod.State,
        attempts: u32,
        first_ns: u64,
        last_ns: u64,
        status: u8 = 0,
        outcome: []const u8 = "",
        result: []const u8 = "",
        /// The caller's pace its call sends the child, and the child's pace
        /// its done tells back.
        seed: PaceL = .{},
        back: PaceL = .{},
    };

    const Ledger = struct {
        /// The start bucket the last admitted start carried: what the
        /// namespace's row must hold, byte for byte.
        rate: ?RateL = null,
        runs: [RUNS.len]?RunL = @splat(null),
        per_def: [NAMES.len]?PerDefL = @splat(null),
        idem: [NAMES.len][IDEMS.len]?usize = @splat(@splat(null)),
        parents: [RUNS.len]?ParentL = @splat(null),
        /// By `slotOwner` of the caller's workflow, then callee.
        calls: [NAMES.len][CALLEES.len]?CallL = @splat(@splat(null)),
        /// Runs deleted since an id last started, and the last incarnations
        /// deleted, newest at `gone_next - 1`: their rows are checked gone.
        deleted: [RUNS.len]bool = @splat(false),
        gone: [GONE]?GoneL = @splat(null),
        gone_next: usize = 0,
    };
    const GONE = 32;
    pub const RateL = struct { bytes: [rm.MAX_START_RATE]u8, len: u8 };
    pub const GoneL = struct { wf: usize, run: usize, idem: ?usize, created_ns: u64, completed_ms: i64, orphaned: bool };

    pub const FAMILIES = [_]u16{ rm.RunFam.ID, hm.Workflows.ID, rm.OutFam.ID, rm.IdemFam.ID, rm.PerDefFam.ID, rm.Parents.ID, calls_mod.Calls.ID, rm.SigFam.ID, rm.RunAtFam.ID, rm.RunAllFam.ID, hm.UsageFam.ID, @import("../budget/history_quota.zig").WorkflowReserved.ID, rm.EndedAtFam.ID, rm.StartRateFam.ID, @import("../budget/run_share.zig").RunsFam.ID, @import("../budget/run_share.zig").TotalFam.ID };
    pub const FAMILY_NAMES = [_][]const u8{ "workflow.run", "history.wf", "workflow.out", "workflow.idem", "workflow.per_def", "workflow.parents", "step.calls", "workflow.sig", "workflow.run_at", "workflow.run_all", "history.usage", "workflow.reserved", "workflow.ended_at", "workflow.start_rate", "runs.held", "runs.total" };

    pub const Kind = enum { start, step, complete, child_start, child_refuse, reply, done, retry, clear, signal, delete, bulk_delete };

    pub const Effect = struct {
        kind: Kind,
        refused: bool,
        broke: ?[]const u8 = null,
        classes: Classes = .empty,
    };

    pub const Classes = std.EnumSet(Class);

    pub const Counts = struct {
        applied: [std.enums.values(Kind).len]u64 = @splat(0),
        refused: [std.enums.values(Kind).len]u64 = @splat(0),
        classes: [std.enums.values(Class).len]u64 = @splat(0),

        pub fn count(self: *Counts, o: Effect) void {
            const k = @backingInt(o.kind);
            if (o.refused) self.refused[k] += 1 else self.applied[k] += 1;
            var it = o.classes.iterator();
            while (it.next()) |c| self.classes[@backingInt(c)] += 1;
        }

        pub fn add(self: *Counts, o: Counts) void {
            for (&self.applied, o.applied) |*a, b| a.* += b;
            for (&self.refused, o.refused) |*a, b| a.* += b;
            for (&self.classes, o.classes) |*a, b| a.* += b;
        }
    };

    pub fn init(allocator: Allocator) WorkflowRuns {
        return .{ .scratch = std.heap.ArenaAllocator.init(allocator) };
    }

    pub fn deinit(self: *WorkflowRuns) void {
        self.landed.deinit(self.scratch.child_allocator);
        self.scratch.deinit();
    }

    /// Replay re-applies from the start: the ledger goes with the store.
    pub fn reset(self: *WorkflowRuns) void {
        self.ledger = .{};
        self.landed.clear(self.scratch.child_allocator);
    }

    pub fn owns(entry_type: u8) bool {
        return switch (@as(EntryType, @fromBackingInt(entry_type))) {
            .workflow_start, .workflow_step, .workflow_complete, .child_start, .child_refuse, .workflow_signal, .workflow_run_delete, .workflow_runs_delete => true,
            .call_reply, .call_done, .step_call_retry, .step_call_clear => true,
            else => false,
        };
    }

    fn indexOf(comptime list: []const []const u8, s: []const u8) ?usize {
        for (list, 0..) |x, i| if (std.mem.eql(u8, x, s)) return i;
        return null;
    }

    fn slotIndex(slot: u16) ?usize {
        for (PARENT_SLOTS, 0..) |s, i| if (s == slot) return i;
        return null;
    }

    /// A message the ledger says the entry sends: a parent's answer, or a
    /// call's start.
    const Send = struct {
        entry_type: EntryType,
        to: u16,
        run: []const u8,
        answer: ?ae.Answer = null,
        why: ?[]const u8 = null,
        done: ?ae.DoneStatus = null,
        result: []const u8 = "",
        /// A start's caller run, and a child start's parent slot.
        caller: []const u8 = "",
        parent_slot: u16 = 0,
        /// A child start's seed, or a done's end pace.
        pace: PaceL = .{},
    };
    /// What an entry does: its sends, or refused, with why the ledger
    /// refuses it, which a failure names.
    const Want = struct { refused: ?[]const u8 = null, sends: [2]?Send = @splat(null), classes: Classes = .empty };

    fn refuse(comptime kind: Kind, comptime why: []const u8) Want {
        return .{ .refused = "the runs machine applied a " ++ @tagName(kind) ++ " the ledger refuses: " ++ why };
    }

    fn refuseAs(comptime kind: Kind, comptime why: []const u8, class: Class) Want {
        var w = refuse(kind, why);
        w.classes.insert(class);
        return w;
    }

    /// Why a machine's refusal of an entry the ledger applies fails.
    const REFUSED_APPLIES = blk: {
        var out: [std.enums.values(Kind).len][]const u8 = undefined;
        for (std.enums.values(Kind), &out) |k, *x| x.* = "the runs machine refused a " ++ @tagName(k) ++ " the ledger applies";
        break :blk out;
    };

    fn doneOf(s: RunStatus) ae.DoneStatus {
        return switch (s) {
            .completed => .completed,
            .cancelled => .cancelled,
            .timed_out => .timed_out,
            else => .failed,
        };
    }

    /// The history a signal of type `ty` to run `r` sends as it applies: the
    /// run's pending events, when its own event no longer fits their chunk.
    /// Those are the ledger's: `runRule` checks them at each entry of the run.
    fn signalChunk(rv: view_mod.ReadView, r: usize, ty: usize) ?u64 {
        var kb: [64]u8 = undefined;
        const g = ((rv.get(rm.RunFam, view_mod.idKey(&kb, NS, RUNS[r]) catch return null) catch return null) orelse return null).v;
        const event = rm.HistRec.encodedSize(.{ .seq = g.hist_next, .event = "signal_received", .detail = SIG_TYPES[ty], .extra = "", .at_ms = 0 }) catch return null;
        if (g.hist_pending.len == 0 or g.hist_pending.len + event <= rm.HIST_CHUNK) return 0;
        return he.Chunk.encodedSize(.{ .ns = NS.int(), .family = @backingInt(he.Family.workflow), .owner = g.workflow, .run = RUNS[r], .created_ns = g.created_ns, .first_seq = g.hist_flushed, .last_seq = g.hist_next - 1, .final = false, .completed_ms = 0, .records = g.hist_pending }) catch null;
    }

    /// The bytes of the chunk a start sends as it applies: a run that starts
    /// ended sends its one event, and an event of over half a chunk goes at
    /// once.
    fn startChunk(s: *const rm.Start, r: usize, stamp_ns: u64) ?u64 {
        const ended = s.status.isTerminal();
        const detail = if (s.reason.len > 0) s.reason else s.input;
        const event = rm.HistRec.encodedSize(.{ .seq = 0, .event = s.event, .detail = detail, .extra = "", .at_ms = 0 }) catch return null;
        if (!ended and event <= rm.HIST_CHUNK / 2) return 0;
        const empty = he.Chunk.encodedSize(.{ .ns = NS.int(), .family = @backingInt(he.Family.workflow), .owner = s.workflow, .run = RUNS[r], .created_ns = stamp_ns, .first_seq = 0, .last_seq = 0, .final = ended, .completed_ms = 0, .records = "" }) catch return null;
        return empty + event;
    }

    /// The start a call sends to its target's slot.
    fn startOf(c: CallL, callee: usize) Send {
        return .{
            .entry_type = if (c.kind == .action) .action_invoke else .child_start,
            .to = slotOf(targetOf(c.kind)),
            .run = CALLEES[callee],
            .caller = RUNS[c.caller],
            .parent_slot = slotOf(NAMES[c.wf]),
            .pace = if (c.kind == .workflow) c.seed else .{},
        };
    }

    /// `run` ended `status`: no longer counted, its wait gone, and a
    /// child's parent told, in `want.sends[at]`.
    fn endL(l: *Ledger, r: usize, run: *RunL, status: RunStatus, output: ?[]const u8, back: PaceL, stamp_ms: i64, want: *Want, at: usize) void {
        run.status = status;
        run.completed_ms = stamp_ms;
        run.output = output;
        // Its record keeps a long one's start; its history has the whole.
        if (output) |o| if (o.len > rm.OUTPUT_PREVIEW) {
            run.hist_next += 1;
        };
        run.wait = .{};
        run.progress = "";
        // Its step outputs go: its history holds them.
        run.outs = @splat(null);
        // Its signals go with it.
        if (run.held_n > 0) want.classes.insert(.ended_holding);
        run.held_n = 0;
        run.woken_rev = null;
        if (l.per_def[run.wf]) |*per| per.active -|= 1;
        if (l.parents[r]) |f| {
            want.sends[at] = .{ .entry_type = .call_done, .to = PARENT_SLOTS[f.slot], .run = RUNS[r], .done = doneOf(status), .result = output orelse "", .pace = back };
            l.parents[r] = null;
        }
    }

    /// What the ledger says `e` does, made so in the ledger: a refusal
    /// returns before it writes. Null for an entry the workload never makes.
    fn predict(self: *WorkflowRuns, defs: *const defs_family.WorkflowDefs, store: *store_mod.Store, e: *const entry_mod.Entry, kind: Kind) ?Want {
        var want: Want = .{};
        const l = &self.ledger;
        const stamp_ms: i64 = @intCast(e.header.timestamp_ns / std.time.ns_per_ms);
        var diag: schema.Diagnostic = .{};
        switch (kind) {
            .child_start => {
                const p = ae.ChildStart.decodeAll(e.payload, &diag) catch return null;
                const r = indexOf(&RUNS, p.run) orelse return null;
                const slot = slotIndex(p.parent_slot) orelse return null;
                const pr = indexOf(&PARENT_RUNS, p.parent_run) orelse return null;
                if (l.parents[r]) |f| {
                    // The same call sent again: the first stands.
                    if (f.slot == slot and f.parent_run == pr) return want;
                    want.sends[0] = .{ .entry_type = .call_reply, .to = PARENT_SLOTS[slot], .run = RUNS[r], .answer = .conflict };
                    return want;
                }
                // Its parent record past the share the shard committed to:
                // answered over_budget, recording nothing.
                if (settings.boundShare(.{ .store = store })) |b| {
                    const row = rm.Parent.encodedSize(.{ .parent_slot = p.parent_slot, .parent_run = p.parent_run, .parent_workflow = p.parent_workflow, .workflow = p.workflow, .version = p.version, .input = p.input, .state = .pending, .pace_tokens = p.pace_tokens, .pace_paced_ms = p.pace_paced_ms, .pace_unpaced_ms = p.pace_unpaced_ms, .pace_in_stretch = p.pace_in_stretch }) catch return null;
                    if (pool.useOf(store) +| (4 + p.run.len + row + pool.RESIDENT_RECORD) > b.share_bytes) {
                        want.sends[0] = .{ .entry_type = .call_reply, .to = PARENT_SLOTS[slot], .run = RUNS[r], .answer = .over_budget };
                        want.classes.insert(.child_held);
                        return want;
                    }
                }
                l.parents[r] = .{ .slot = slot, .parent_run = pr, .started = false, .pace = .{ .tokens = p.pace_tokens, .paced_ms = p.pace_paced_ms, .unpaced_ms = p.pace_unpaced_ms, .in_stretch = p.pace_in_stretch } };
            },
            .child_refuse => {
                const p = ae.ChildRefuse.decodeAll(e.payload, &diag) catch return null;
                const r = indexOf(&RUNS, p.run) orelse return null;
                const f = l.parents[r] orelse return want;
                if (f.started) return want;
                want.sends[0] = .{ .entry_type = .call_reply, .to = PARENT_SLOTS[f.slot], .run = RUNS[r], .answer = p.answer, .why = p.why };
                l.parents[r] = null;
            },
            .reply, .done, .retry, .clear => return self.predictCall(e, kind),
            .bulk_delete => {
                const p = ae.RunsDelete.decodeAll(e.payload, &diag) catch return null;
                // Each run as its own delete would take it: of this
                // workflow and incarnation, ended when it says and before
                // the bound; any other is passed over.
                var it = p.runs.iterator();
                while (it.next() catch return null) |item| {
                    const r = indexOf(&RUNS, item.run) orelse continue;
                    const run = l.runs[r] orelse continue;
                    if (run.created_ns != item.created_ns or !std.mem.eql(u8, NAMES[run.wf], p.owner)) continue;
                    if (!run.status.isTerminal() or run.completed_ms != item.completed_ms or run.completed_ms >= p.before_ms) continue;
                    if (run.idem) |k| if (l.idem[run.wf][k] == r) {
                        l.idem[run.wf][k] = null;
                    };
                    l.runs[r] = null;
                    l.deleted[r] = true;
                    const orphan = history_lane.orphaned(NAMES[run.wf], RUNS[r], run.created_ns);
                    if (orphan) want.classes.insert(.delete_orphaned);
                    l.gone[l.gone_next % GONE] = .{ .wf = run.wf, .run = r, .idem = run.idem, .created_ns = run.created_ns, .completed_ms = run.completed_ms, .orphaned = orphan };
                    l.gone_next += 1;
                    want.classes.insert(.bulk_deleted);
                }
            },
            .start, .step, .complete, .signal, .delete => {
                const cmd = entry_mod.CommandPayload.deserialize(e.payload) orelse return null;
                const r = indexOf(&RUNS, cmd.key[4..]) orelse return null;
                switch (kind) {
                    .step => {
                        const st = rm.Step.decodeAll(cmd.value, &diag) catch return null;
                        var run = l.runs[r] orelse return refuse(.step, "the run isn't there");
                        // Decided for an earlier incarnation of the id: this
                        // simulator's leader proposes from a lagging view, as a
                        // ready one never does.
                        if (!std.mem.eql(u8, st.workflow, NAMES[run.wf])) return refuseAs(.step, "it names an earlier incarnation's workflow", .workflow_mismatch);
                        if (st.created_ns != run.created_ns) return refuseAs(.step, "it names another incarnation", .stale_incarnation);
                        const ends: ?RunStatus = if (st.ends == 0) null else blk: {
                            const s = std.enums.fromInt(RunStatus, st.ends) orelse return null;
                            if (!s.isTerminal()) return null;
                            break :blk s;
                        };
                        if (run.status.isTerminal()) return refuse(.step, "the run has ended");
                        if (st.rev != run.rev) {
                            // Decided before a signal woke the run.
                            if (run.woken_rev == run.rev and st.rev +% 1 == run.rev) return refuseAs(.step, "the run moved on from that rev", .wake_moved_rev);
                            return refuse(.step, "the run moved on from that rev");
                        }
                        // The signals its waits took: each the earliest held
                        // of its type that this step hasn't named already.
                        var picked: [SIGNAL_BOUND]usize = undefined;
                        var np: usize = 0;
                        var repeats = false;
                        var takes = st.takes.iterator();
                        while (takes.next() catch return null) |t| {
                            const ty = indexOf(&SIG_TYPES, t.type) orelse return null;
                            for (picked[0..np]) |i| {
                                if (run.held[i].type == ty) repeats = true;
                            }
                            const i = earliestHeld(&run, ty, picked[0..np]) orelse return refuseAs(.step, "its takes name a signal its run doesn't hold", .takes_missing);
                            if (np == picked.len) return null;
                            picked[np] = i;
                            np += 1;
                        }
                        // Waiting on a type it would still hold: stale.
                        if (st.wait == .signal) if (indexOf(&SIG_TYPES, st.wait_on)) |ty| if (earliestHeld(&run, ty, picked[0..np]) != null)
                            return refuseAs(.step, "it waits on a signal its run holds", .stale_wait);
                        if (st.progress.len > rm.MAX_PROGRESS) return refuse(.step, "its counters are past their bound");
                        const leaves = run.wait.wait == .call and !(st.wait == .call and std.mem.eql(u8, st.wait_on, run.wait.on));
                        if (leaves and ends == null and st.settles.len == 0) return refuse(.step, "it leaves its run's call without taking its end");
                        const so = slotOwner(run.wf);
                        var settled: ?usize = null;
                        var result: ?struct { step: usize, out: OutL } = null;
                        if (st.settles.len > 0) {
                            if (run.wait.wait != .call or !std.mem.eql(u8, run.wait.on, st.settles)) return refuse(.step, "it takes the end of a call its run doesn't wait on");
                            if (st.caller_slot != slotOf(NAMES[run.wf])) return null;
                            const c = indexOf(&CALLEES, st.settles) orelse return null;
                            if (st.takes_result) {
                                const call = l.calls[so][c] orelse return refuseAs(.step, "it takes the result of a call that is gone", .result_refused);
                                if (call.state != .done or call.status != @backingInt(ae.DoneStatus.completed)) return refuseAs(.step, "it takes the result of a call that didn't complete", .result_refused);
                                result = .{ .step = call.step, .out = .{
                                    .outcome = if (call.outcome.len == 0) "success" else call.outcome,
                                    .output = if (call.result.len == 0) "{}" else call.result,
                                } };
                            }
                            if (l.calls[so][c]) |call| switch (call.state) {
                                .sent, .started => return refuse(.step, "it takes its run's call's end before the call has one"),
                                .done, .refused, .no_action, .over_budget, .over_quota => {},
                            };
                            settled = c;
                        }
                        // It applies: the signals it took go, the settled
                        // call's record goes, then its own is recorded.
                        if (np > 0) {
                            var kept: usize = 0;
                            for (run.held[0..run.held_n], 0..) |h, i| {
                                if (std.mem.indexOfScalar(usize, picked[0..np], i) != null) continue;
                                run.held[kept] = h;
                                kept += 1;
                            }
                            run.held_n = kept;
                            if (repeats) want.classes.insert(.takes_repeat);
                        }
                        if (settled) |c| l.calls[so][c] = null;
                        var sends: usize = 0;
                        if (st.call.len > 0) {
                            const p = ae.Call.decodeAll(st.call, &diag) catch return null;
                            const c = indexOf(&CALLEES, p.run) orelse return null;
                            if (st.wait != .call or !std.mem.eql(u8, p.run, st.wait_on) or !std.mem.eql(u8, p.caller_run, RUNS[r]) or
                                !std.mem.eql(u8, p.caller_workflow, NAMES[run.wf]) or !std.mem.eql(u8, p.target, targetOf(p.kind))) return null;
                            if (l.calls[so][c] == null) {
                                const at: u64 = @as(u64, @intCast(stamp_ms)) * std.time.ns_per_ms;
                                const call: CallL = .{
                                    .kind = p.kind,
                                    .caller = r,
                                    .caller_created_ns = run.created_ns,
                                    .wf = run.wf,
                                    .step = indexOf(&STEPS, p.step) orelse return null,
                                    .can_wait = p.can_wait,
                                    .state = .sent,
                                    .attempts = 1,
                                    .first_ns = at,
                                    .last_ns = at,
                                    .seed = .{ .tokens = p.pace_tokens, .paced_ms = p.pace_paced_ms, .unpaced_ms = p.pace_unpaced_ms, .in_stretch = p.pace_in_stretch },
                                };
                                l.calls[so][c] = call;
                                want.sends[sends] = startOf(call, c);
                                sends += 1;
                            }
                        }
                        for (0..st.events.count) |_| {
                            run.hist[run.hist_next % HIST_RING] = .{ .kind = .step };
                            run.hist_next += 1;
                        }
                        // Its own outputs, then the result it takes, over
                        // what it kept before. Each step's output as a run
                        // ending here may name it: its own comes first.
                        if (result) |res| {
                            run.outs[res.step] = res.out;
                            want.classes.insert(.result_kept);
                        }
                        var outs = st.outputs.iterator();
                        while (outs.next() catch return null) |o| {
                            const step = indexOf(&STEPS, o.step) orelse return null;
                            // The call's result stands over the step's own.
                            if (ends == null) if (result) |res| if (res.step == step) continue;
                            run.outs[step] = .{ .outcome = static(&OUTCOMES, o.outcome) orelse return null, .output = static(&OUTPUTS, o.output) orelse return null };
                        }
                        run.rev += 1;
                        run.woken_rev = null;
                        run.stepped = true;
                        run.step = if (st.step.len == 0) null else indexOf(&STEPS, st.step) orelse return null;
                        run.wait = .{
                            .wait = st.wait,
                            .kind = st.wait_kind,
                            .slot = st.wait_slot,
                            .on = if (st.wait_on.len == 0) "" else static(&WAIT_ONS, st.wait_on) orelse return null,
                            .due_ms = st.wait_due_ms,
                            .timeout_to = if (st.wait_timeout_to.len == 0) "" else static(&STEPS, st.wait_timeout_to) orelse return null,
                        };
                        run.progress = static(&PROGRESS, st.progress) orelse return null;
                        run.status = if (st.wait == .none) .running else .waiting;
                        if (ends) |s| {
                            const output: ?[]const u8 = switch (st.output_of) {
                                .none => null,
                                .value => static(&OUTPUTS, st.output) orelse return null,
                                .input => INPUTS[run.input],
                                .step => if (run.outs[indexOf(&STEPS, st.output) orelse return null]) |o| o.output else null,
                            };
                            endL(l, r, &run, s, output, .{ .tokens = st.end_tokens_milli, .paced_ms = st.end_paced_ms, .unpaced_ms = st.end_unpaced_ms, .in_stretch = st.end_in_stretch, .reported = true }, stamp_ms, &want, sends);
                        }
                        l.runs[r] = run;
                    },
                    .start => {
                        const s = rm.Start.parse(cmd.value) orelse return null;
                        const w = indexOf(&NAMES, s.workflow) orelse return null;
                        const ev = indexOf(&EVENTS, s.event) orelse return null;
                        const k: ?usize = if (s.idem) |key| indexOf(&IDEMS, key) orelse return null else null;
                        // Its bucket is stored, not read: refused only past
                        // its bound.
                        if (s.rate) |b| if (b.len > rm.MAX_START_RATE) return refuse(.start, "its rate bucket is past its bound");
                        // The server's key on a start the server doesn't make:
                        // refused first.
                        if (k) |ki| if (IDEMS[ki][0] == '_' and ev != SCHEDULE and ev != TRIGGER) return refuse(.start, "its key is the server's");
                        const at: ?PlaceL = if (s.trigger) |t| .{
                            .ns = t.ns,
                            .made = t.made,
                            .stream = indexOf(&T_STREAMS, t.stream) orelse return null,
                            .ts = t.ts,
                            .seq = t.seq,
                        } else null;
                        // A key that started a run answers with it; a
                        // trigger's start read again still moves its place.
                        if (k) |ki| if (l.idem[w][ki] != null) {
                            if (at) |p| {
                                var per = l.per_def[w] orelse PerDefL{ .active = 0, .fired_ms = 0 };
                                per.place = placeAfter(per.place, p);
                                l.per_def[w] = per;
                            }
                            return want;
                        };
                        // A schedule's slot fires once: one at or before the
                        // slot fired is refused, its run deleted or not.
                        if (ev == SCHEDULE) if (k) |ki| if (SLOT_OF[ki]) |slot| {
                            const fired = if (l.per_def[w]) |per| per.fired_ms else 0;
                            if (slot <= fired) return refuse(.start, "a schedule's slot at or before one fired");
                        };
                        if (l.runs[r] != null) return refuse(.start, "its run exists");
                        // A trigger's start follows the place logged, or is refused.
                        if (s.trigger) |t| {
                            const was = placeIn(if (l.per_def[w]) |per| per.place else null, at.?);
                            if (was[0] != t.after_ts or was[1] != t.after_seq) return refuseAs(.start, "a trigger's start doesn't follow the place logged", .trigger_out_of_order);
                        }
                        // A child's start answers its parent's pending
                        // record, and nothing else.
                        if (ev == CHILD) {
                            const f = l.parents[r];
                            if (f == null or f.?.started) {
                                want.classes.insert(.child_unasked);
                                return want;
                            }
                        }
                        const disabled = if (defs.ledger[w]) |d| !d.enabled else false;
                        if (disabled) {
                            if (ev == CHILD) {
                                const f = l.parents[r] orelse return want;
                                if (f.started) return want;
                                want.sends[0] = .{ .entry_type = .call_reply, .to = PARENT_SLOTS[f.slot], .run = RUNS[r], .answer = .refused, .why = DISABLED_WHY };
                                l.parents[r] = null;
                                return want;
                            }
                            if (ev != TRIGGER) return refuse(.start, "its workflow is disabled");
                        }
                        // Past its namespace's quota, judged before memory:
                        // nothing of it lands, and a child's parent is
                        // answered over_quota. One that starts ended
                        // reserves nothing of its own. What it sends at once
                        // counts for either.
                        const own = if (s.status.isTerminal()) 0 else rm.reserveOf(s.workflow, RUNS[r]);
                        const sent = startChunk(&s, r, e.header.timestamp_ns) orelse return null;
                        const rv: view_mod.ReadView = .{ .store = store };
                        const over = if (settings.heldPart(rv, NS)) |part| blk: {
                            const use = hq.inFlight(rv, NS) +| sent;
                            break :blk use >= part or use +| hq.reservedOf(hq.WorkflowReserved, rv, NS) +| hq.reservedOf(hq.ActionReserved, rv, NS) +| own > part;
                        } else false;
                        if (over) {
                            if (ev != CHILD) return refuse(.start, "past its namespace's quota");
                            const f = l.parents[r].?;
                            want.sends[0] = .{ .entry_type = .call_reply, .to = PARENT_SLOTS[f.slot], .run = RUNS[r], .answer = .over_quota };
                            l.parents[r] = null;
                            return want;
                        }
                        // Its namespace's runs at their limit, or the
                        // shard's run budget full, judged after the quota:
                        // the same, answered over_quota too. From the
                        // figures, not the verdict, so a verdict that
                        // admits past them is caught.
                        if (@import("../budget/run_share.zig").wouldRefuse(.{ .store = store }, NS, rm.startReserve(NS, RUNS[r], s.workflow, s.version, s.idem orelse ""), if (ev == CHILD) .call else .start) != null) {
                            if (ev != CHILD) return refuse(.start, "its namespace's runs at their limit, or the shard's run budget full");
                            const f = l.parents[r].?;
                            want.sends[0] = .{ .entry_type = .call_reply, .to = PARENT_SLOTS[f.slot], .run = RUNS[r], .answer = .over_quota };
                            l.parents[r] = null;
                            return want;
                        }
                        // Past the share the shard committed to, what it
                        // writes but its sends: nothing of it lands, and a
                        // child's parent is answered over_budget.
                        if (settings.boundShare(.{ .store = store })) |b| {
                            const add = memory_gate.startAddData(&rm.machine, store, e) orelse return null;
                            if (!gate.fits(pool.useOf(store), add, b.share_bytes)) {
                                if (ev != CHILD) return refuseAs(.start, "past its shard's share", .start_held);
                                const f = l.parents[r].?;
                                want.sends[0] = .{ .entry_type = .call_reply, .to = PARENT_SLOTS[f.slot], .run = RUNS[r], .answer = .over_budget };
                                want.classes.insert(.child_start_held);
                                l.parents[r] = null;
                                return want;
                            }
                        }
                        if (l.deleted[r]) want.classes.insert(.deleted_id_reused);
                        if (s.rate) |b| {
                            var rl: RateL = .{ .bytes = undefined, .len = @intCast(b.len) };
                            @memcpy(rl.bytes[0..b.len], b);
                            l.rate = rl;
                            want.classes.insert(.rate_stored);
                        }
                        l.deleted[r] = false;
                        const input = indexOf(&INPUTS, s.input) orelse return null;
                        if (s.status == .failed) {
                            if (!std.mem.eql(u8, s.reason, REASON)) return null;
                            want.classes.insert(.started_failed);
                        }
                        if (input == LARGE) want.classes.insert(.large_start);
                        // A start that ends its run keeps no attributes.
                        const attributes = !s.status.isTerminal() and if (defs.ledger[w]) |d| d.version == defs_family.WITH_ATTRIBUTES else false;
                        l.runs[r] = .{ .input = input, .attributes = attributes, .wf = w, .status = s.status, .stepped = false, .idem = k, .created_ms = stamp_ms, .created_ns = e.header.timestamp_ns, .completed_ms = if (s.status.isTerminal()) stamp_ms else 0, .hist_next = 1, .started = ev };
                        if (attributes and LEFT_OUT_OF[input] != null) {
                            l.runs[r].?.hist[1] = .{ .kind = .left_out, .at_ms = stamp_ms };
                            l.runs[r].?.hist_next = 2;
                            want.classes.insert(if (input == 2) .attributes_unread else .attributes_no_room);
                        }
                        if (k) |ki| l.idem[w][ki] = r;
                        var per = l.per_def[w] orelse PerDefL{ .active = 0, .fired_ms = 0 };
                        if (!s.status.isTerminal()) per.active += 1;
                        if (ev == SCHEDULE) if (k) |ki| if (SLOT_OF[ki]) |slot| {
                            per.fired_ms = @max(per.fired_ms, slot);
                        };
                        if (at) |p| per.place = placeAfter(per.place, p);
                        l.per_def[w] = per;
                        if (ev == CHILD) if (l.parents[r]) |f| if (!f.started) {
                            l.parents[r].?.started = true;
                            want.sends[0] = .{ .entry_type = .call_reply, .to = PARENT_SLOTS[f.slot], .run = RUNS[r], .answer = .started };
                        };
                    },
                    .complete => {
                        const c = rm.Complete.parse(cmd.value) orelse return null;
                        var run = l.runs[r] orelse return refuse(.complete, "its run isn't there");
                        if (!std.mem.eql(u8, c.workflow, NAMES[run.wf])) return refuseAs(.complete, "it names an earlier incarnation's workflow", .workflow_mismatch);
                        if (c.created_ns != run.created_ns) return refuseAs(.complete, "it names another incarnation", .stale_incarnation);
                        if (run.status.isTerminal()) {
                            if (run.status == c.status) return want;
                            return refuse(.complete, "its run ended otherwise");
                        }
                        const output: ?[]const u8 = if (c.output) |o| static(&OUTPUTS, o) orelse return null else null;
                        run.ended_at = run.hist_next;
                        run.hist_next += 1;
                        endL(l, r, &run, c.status, output, .{ .tokens = c.end.tokens_milli, .paced_ms = c.end.paced_ms, .unpaced_ms = c.end.unpaced_ms, .in_stretch = c.end.in_stretch, .reported = true }, stamp_ms, &want, 0);
                        l.runs[r] = run;
                    },
                    .signal => {
                        const sg = rm.Signal.decodeAll(cmd.value, &diag) catch return null;
                        const ty = indexOf(&SIG_TYPES, sg.type) orelse return null;
                        const pl = indexOf(&SIG_PAYLOADS, sg.payload) orelse return null;
                        var run = l.runs[r] orelse return refuseAs(.signal, "its run isn't there", .signal_to_unknown);
                        if (run.status.isTerminal()) return refuseAs(.signal, "its run has ended", .signal_to_ended);
                        if (run.held_n >= SIGNAL_BOUND) return refuseAs(.signal, "its run holds as many signals as it may", .signal_full);
                        run.held[run.held_n] = .{ .type = ty, .payload = pl, .seq = run.sig_next, .at_ms = stamp_ms };
                        run.held_n += 1;
                        run.sig_next += 1;
                        run.hist[run.hist_next % HIST_RING] = .{ .kind = .received, .type = @intCast(ty), .at_ms = stamp_ms };
                        run.hist_next += 1;
                        // Past the share the shard committed to, what it
                        // writes but its sends: refused, unless it wakes its
                        // run and the slack holds it.
                        const wakes = run.wait.wait == .signal and std.mem.eql(u8, run.wait.on, SIG_TYPES[ty]);
                        // At its namespace's quota's usage, the chunk it
                        // sends counted, one that doesn't wake its run is
                        // refused, before memory.
                        const rv: view_mod.ReadView = .{ .store = store };
                        if (!wakes) if (settings.heldPart(rv, NS)) |part| if (hq.inFlight(rv, NS) +| (signalChunk(rv, r, ty) orelse return null) >= part) return refuse(.signal, "at its namespace's quota");
                        if (settings.boundShare(.{ .store = store })) |b| {
                            const add = memory_gate.wouldAddData(&rm.machine, store, e) orelse return null;
                            const use = pool.useOf(store);
                            if (!gate.fits(use, add, b.share_bytes)) {
                                if (!wakes or !gate.fits(use, add, b.share_bytes +| start_verdict.WAKE_SLACK_BYTES)) return refuseAs(.signal, "past its shard's share", .signal_held);
                                want.classes.insert(.wake_in_slack);
                            }
                        }
                        // Its type is the one the run waits on: it wakes.
                        if (wakes) {
                            run.hist[run.hist_next % HIST_RING] = .{ .kind = .matched, .type = @intCast(ty), .at_ms = stamp_ms };
                            run.hist_next += 1;
                            run.wait = .{};
                            run.status = .running;
                            run.rev += 1;
                            run.woken_rev = run.rev;
                        }
                        l.runs[r] = run;
                    },
                    .delete => {
                        const d = rm.Delete.parse(cmd.value) orelse return null;
                        const run = l.runs[r] orelse return refuseAs(.delete, "its run isn't there", .delete_missing);
                        const idem: []const u8 = if (run.idem) |k| IDEMS[k] else "";
                        if (run.created_ns != d.created_ns or !std.mem.eql(u8, NAMES[run.wf], d.workflow) or !std.mem.eql(u8, idem, d.idem))
                            return refuseAs(.delete, "it names another incarnation", .delete_other_incarnation);
                        if (!run.status.isTerminal()) return refuseAs(.delete, "its run hasn't ended", .delete_live);
                        if (run.idem) |k| if (l.idem[run.wf][k] == r) {
                            l.idem[run.wf][k] = null;
                        };
                        l.runs[r] = null;
                        l.deleted[r] = true;
                        const orphan = history_lane.orphaned(NAMES[run.wf], RUNS[r], run.created_ns);
                        if (orphan) want.classes.insert(.delete_orphaned);
                        l.gone[l.gone_next % GONE] = .{ .wf = run.wf, .run = r, .idem = run.idem, .created_ns = run.created_ns, .completed_ms = run.completed_ms, .orphaned = orphan };
                        l.gone_next += 1;
                    },
                    else => unreachable,
                }
            },
        }
        return want;
    }

    /// The earliest signal of type `ty` the run holds, past those `picked`.
    fn earliestHeld(run: *const RunL, ty: usize, picked: []const usize) ?usize {
        for (run.held[0..run.held_n], 0..) |h, i| {
            if (h.type == ty and std.mem.indexOfScalar(usize, picked, i) == null) return i;
        }
        return null;
    }

    /// The call an answer, retry or clear names: its workflow's slot owner
    /// and its callee, null for one no step records.
    const CallAt = struct { slot: u16, at: ?struct { so: usize, c: usize } };

    fn callAt(e: *const entry_mod.Entry, kind: Kind) ?CallAt {
        var diag: schema.Diagnostic = .{};
        const slot: u16, const run: []const u8 = switch (kind) {
            .reply => blk: {
                const p = ae.Reply.decodeAll(e.payload, &diag) catch return null;
                break :blk .{ p.slot, p.run };
            },
            .done => blk: {
                const p = ae.Done.decodeAll(e.payload, &diag) catch return null;
                break :blk .{ p.slot, p.run };
            },
            .retry => blk: {
                const p = ae.CallRetry.decodeAll(e.payload, &diag) catch return null;
                break :blk .{ p.slot, p.run };
            },
            .clear => blk: {
                const p = ae.CallClear.decodeAll(e.payload, &diag) catch return null;
                break :blk .{ p.slot, p.run };
            },
            else => unreachable,
        };
        const so = slotOwnerOf(slot) orelse return .{ .slot = slot, .at = null };
        const c = indexOf(&CALLEES, run) orelse return .{ .slot = slot, .at = null };
        return .{ .slot = slot, .at = .{ .so = so, .c = c } };
    }

    /// How a call moves. Its step records it sent. Its callee's reply
    /// answers only a sent call: the run is there (started), no action
    /// took it (no action), or it has no run and won't (refused, saying
    /// why when the reply does). A call settles once, so its run's end
    /// moves it to done only from sent or started; one done, refused or
    /// with no action stays as it is. A retry asks again only for a call no
    /// action took, sending its start again. A clear drops it. Every move
    /// stamps the entry's time; an answer for a call that isn't there
    /// moves nothing.
    fn predictCall(self: *WorkflowRuns, e: *const entry_mod.Entry, kind: Kind) ?Want {
        var want: Want = .{};
        var diag: schema.Diagnostic = .{};
        const at = callAt(e, kind) orelse return null;
        const stamp = e.header.timestamp_ns;
        const held: ?*?CallL = if (at.at) |x| &self.ledger.calls[x.so][x.c] else null;
        // A moved answer is refused whatever it names: nothing sends one.
        if (kind == .reply) if ((ae.Reply.decodeAll(e.payload, &diag) catch return null).answer == .moved) return refuse(.reply, "no answer is moved yet");
        const slot = held orelse return want;
        if (kind == .clear) {
            slot.* = null;
            return want;
        }
        const c: *CallL = if (slot.*) |*x| x else return want;
        switch (kind) {
            .reply => {
                if (c.state != .sent) return want;
                const p = ae.Reply.decodeAll(e.payload, &diag) catch return null;
                c.state = switch (p.answer) {
                    .started => .started,
                    .no_action => .no_action,
                    .over_budget => .over_budget,
                    .over_quota => .over_quota,
                    else => .refused,
                };
                if (c.state == .over_budget or c.state == .over_quota) want.classes.insert(.call_held);
                if (p.why) |w| c.outcome = static(&WHYS, w) orelse return null;
            },
            .done => {
                const open = c.state == .sent or c.state == .started;
                if (!open) return want;
                const p = ae.Done.decodeAll(e.payload, &diag) catch return null;
                c.state = .done;
                c.status = @backingInt(p.status);
                c.outcome = if (p.outcome.len == 0) "" else static(&DONE_OUTCOMES, p.outcome) orelse return null;
                c.result = if (p.result.len == 0) "" else static(&RESULTS, p.result) orelse return null;
                c.back = .{ .tokens = p.back_tokens_milli, .paced_ms = p.back_paced_ms, .unpaced_ms = p.back_unpaced_ms, .in_stretch = p.back_in_stretch, .reported = p.back_reported };
            },
            .retry => {
                if (c.state != .no_action and c.state != .over_budget and c.state != .over_quota) return want;
                if (c.state == .over_budget or c.state == .over_quota) {
                    want.classes.insert(.held_call_retried);
                    c.first_ns = stamp;
                }
                c.state = .sent;
                c.attempts += 1;
                want.sends[0] = startOf(c.*, at.at.?.c);
            },
            else => unreachable,
        }
        c.last_ns = stamp;
        return want;
    }

    /// The run `e` names; null for a call's answer, which names its callee.
    fn runOf(e: *const entry_mod.Entry, kind: Kind) ?usize {
        var diag: schema.Diagnostic = .{};
        return switch (kind) {
            .child_start => indexOf(&RUNS, (ae.ChildStart.decodeAll(e.payload, &diag) catch return null).run),
            .child_refuse => indexOf(&RUNS, (ae.ChildRefuse.decodeAll(e.payload, &diag) catch return null).run),
            .reply, .done, .retry, .clear => null,
            else => indexOf(&RUNS, (entry_mod.CommandPayload.deserialize(e.payload) orelse return null).key[4..]),
        };
    }

    fn kindOf(t: EntryType) Kind {
        return switch (t) {
            .workflow_start => .start,
            .workflow_step => .step,
            .workflow_complete => .complete,
            .child_start => .child_start,
            .call_reply => .reply,
            .call_done => .done,
            .step_call_retry => .retry,
            .step_call_clear => .clear,
            .workflow_signal => .signal,
            .workflow_run_delete => .delete,
            .workflow_runs_delete => .bulk_delete,
            else => .child_refuse,
        };
    }

    /// Apply `e` as the shard does, on the definitions' `store`, then check
    /// it against the ledger. A refusal must leave every family as it was.
    pub fn apply(self: *WorkflowRuns, store: *store_mod.Store, defs: *const defs_family.WorkflowDefs, e: *const entry_mod.Entry) (persistence.ApplyError || error{RefusalChangedState})!Effect {
        const kind = kindOf(@fromBackingInt(e.header.entry_type));
        // The incarnations live before it: only they, and a run it starts,
        // may send history.
        var live_before: [RUNS.len]?u64 = @splat(null);
        for (self.ledger.runs, &live_before, 0..) |x, *id, i| if (x) |run| if (!run.status.isTerminal()) {
            id.* = incarnation(run, i);
        };
        const want = self.predict(defs, store, e, kind) orelse return error.Halt;
        var before: [FAMILIES.len + 1]u64 = undefined;
        for (FAMILIES, before[0..FAMILIES.len]) |fam, *b| b.* = store.families[fam].commits;
        before[FAMILIES.len] = store.families[channels.OutFam.ID].commits;
        const seqs = nextSeqs(store);
        var out: persistence.Result = .{};
        out.reset(e);
        try machine_mod.applyEntry(&rm.machine, store, &self.scratch, e, &out);
        // The history it sent, delivered at once, as a shard's driver
        // delivers its own, and checked as it lands.
        const landed = try self.landed.deliver(store, &self.scratch, e);
        var effect: Effect = .{ .kind = kind, .refused = out.refused() != null, .classes = want.classes };
        if (effect.refused) {
            for (FAMILIES, before[0..FAMILIES.len]) |fam, b| if (b != store.families[fam].commits) return error.RefusalChangedState;
            if (before[FAMILIES.len] != store.families[channels.OutFam.ID].commits) return error.RefusalChangedState;
            if (want.refused == null) effect.broke = REFUSED_APPLIES[@backingInt(kind)];
        } else if (want.refused) |why| effect.broke = why;
        if (effect.broke == null) effect.broke = landed;
        if (effect.broke == null) effect.broke = self.sentBy(live_before, e, kind);
        if (effect.broke == null) effect.broke = sentRule(store, seqs, want.sends);
        // The whole store at the indices the checksums are sampled at; the
        // run the entry names, and the calls, at every one.
        if (effect.broke == null) effect.broke = self.rule(store, runOf(e, kind), e.header.index % SWEEP_EVERY == 0);
        if (effect.broke == null) effect.broke = self.heldRule(store, e, kind, effect.refused);
        return effect;
    }

    /// Past its part, a namespace's in-flight history grows only by what
    /// the reserves live when it got there count: the step hold holds every
    /// step but one per run in flight, and that, a wake and an end are each
    /// run's reserve.
    fn heldRule(self: *WorkflowRuns, store: *store_mod.Store, e: *const entry_mod.Entry, kind: Kind, refused: bool) ?[]const u8 {
        const rv: view_mod.ReadView = .{ .store = store };
        if (!hq.atUsage(rv, NS)) {
            self.quota_cap = null;
            self.held_stepped = @splat(false);
            return null;
        }
        const now = hq.inFlight(rv, NS);
        const cap = self.quota_cap orelse {
            self.quota_crossings += 1;
            self.quota_cap = now +| hq.reservedOf(hq.WorkflowReserved, rv, NS) +| hq.reservedOf(hq.ActionReserved, rv, NS);
            return null;
        };
        if (kind == .step and !refused) if (runOf(e, kind)) |r| {
            self.held_stepped[r] = true;
        };
        if (now > cap) return "past its namespace's part, its runs' history grew past what their reserves held";
        return null;
    }

    fn incarnation(run: RunL, r: usize) u64 {
        return history_lane.Landed.idOf(.{ .ns = NS.int(), .family = @backingInt(he.Family.workflow), .owner = NAMES[run.wf], .run = RUNS[r], .created_ns = run.created_ns, .first_seq = 0, .last_seq = 0, .final = false, .completed_ms = 0 });
    }

    /// Why the history `e`'s apply landed breaks the rule that no apply
    /// sends history for a run ended before it or not there, or null.
    fn sentBy(self: *const WorkflowRuns, live_before: [RUNS.len]?u64, e: *const entry_mod.Entry, kind: Kind) ?[]const u8 {
        const started: ?u64 = if (kind == .start) blk: {
            const r = runOf(e, kind) orelse break :blk null;
            const run = self.ledger.runs[r] orelse break :blk null;
            break :blk if (run.created_ns == e.header.timestamp_ns) incarnation(run, r) else null;
        } else null;
        for (self.landed.freshIds()) |f| {
            if (started == f.id) continue;
            if (std.mem.indexOfScalar(?u64, &live_before, f.id) == null) return "an apply sent history for a run ended before it or not there";
        }
        return null;
    }

    /// The groups a message's slot can be in, under the store's place.
    const GROUPS = 2;

    /// Each group's next outbox seq: the outbox is never drained here, so
    /// an entry's messages are found by these, not by a walk.
    fn nextSeqs(store: *store_mod.Store) [GROUPS]u64 {
        var out: [GROUPS]u64 = undefined;
        for (&out, 0..) |*seq, g| {
            var kb: [channels.CHAN_KEY]u8 = undefined;
            const got = (view_mod.ReadView{ .store = store }).get(channels.MetaFam, channels.chanKey(&kb, @intCast(g), .main)) catch null;
            seq.* = if (got) |m| m.v.next_seq else 1;
        }
        return out;
    }

    /// The messages the entry left in the outbox, against the ledger's.
    fn sentRule(store: *store_mod.Store, before: [GROUPS]u64, wanted: [2]?Send) ?[]const u8 {
        var got: [2]?channels.Out.Value = @splat(null);
        var n: usize = 0;
        const after = nextSeqs(store);
        // In the order sent: a group's seqs are, but two groups' aren't
        // ordered between them, so each message is matched to the ledger's
        // by its type.
        for (before, after, 0..) |from, to, g| for (from..to) |seq| {
            var kb: [channels.OUT_KEY]u8 = undefined;
            const item = ((view_mod.ReadView{ .store = store }).get(channels.OutFam, channels.outKey(&kb, @intCast(g), .main, seq)) catch null) orelse
                return "an entry's message is missing from the outbox";
            if (n >= got.len) return "an entry sent a parent more than the ledger's messages";
            got[n] = item.v;
            n += 1;
        };
        var matched: [2]bool = @splat(false);
        for (got[0..n]) |maybe| {
            const m = maybe.?;
            const i = for (wanted, 0..) |w, i| {
                if (w != null and !matched[i] and m.entry_type == @backingInt(w.?.entry_type)) break i;
            } else return "an entry sent a parent a message the ledger doesn't";
            matched[i] = true;
            if (whyNot(m, wanted[i].?)) |why| return why;
        }
        for (wanted, matched) |w, m| if (w != null and !m) return "a parent the ledger tells heard nothing";
        return null;
    }

    fn whyNot(m: channels.Out.Value, w: Send) ?[]const u8 {
        if (m.slot != w.to) return "a parent's message is not the ledger's";
        var diag: schema.Diagnostic = .{};
        switch (w.entry_type) {
            .call_reply => {
                const rp = ae.Reply.decodeAll(m.payload, &diag) catch return "a parent's reply doesn't decode";
                if (!std.mem.eql(u8, rp.run, w.run) or rp.answer != w.answer.?) return "a parent's reply is not the ledger's";
                if (w.why) |why| if (rp.why == null or !std.mem.eql(u8, rp.why.?, why)) return "a parent's refusal doesn't say why";
            },
            .call_done => {
                const d = ae.Done.decodeAll(m.payload, &diag) catch return "a parent's call_done doesn't decode";
                if (!std.mem.eql(u8, d.run, w.run) or d.status != w.done.? or !std.mem.eql(u8, d.result, w.result)) return "a parent's call_done is not the ledger's";
                if (d.back_paced_ms != w.pace.paced_ms or d.back_unpaced_ms != w.pace.unpaced_ms or d.back_in_stretch != w.pace.in_stretch or
                    d.back_tokens_milli != w.pace.tokens or d.back_reported != w.pace.reported) return "a child's end pace is not its ending entry's";
            },
            .action_invoke => {
                const p = ae.Invoke.decodeAll(m.payload, &diag) catch return "a call's start doesn't decode";
                if (!std.mem.eql(u8, p.run, w.run) or !std.mem.eql(u8, p.action, ACTION_TARGET) or p.caller_run == null or
                    !std.mem.eql(u8, p.caller_run.?, w.caller)) return "a call's start is not the ledger's";
            },
            .child_start => {
                const p = ae.ChildStart.decodeAll(m.payload, &diag) catch return "a call's start doesn't decode";
                if (!std.mem.eql(u8, p.run, w.run) or !std.mem.eql(u8, p.workflow, CHILD_TARGET) or
                    !std.mem.eql(u8, p.parent_run, w.caller) or p.parent_slot != w.parent_slot) return "a call's start is not the ledger's";
                if (p.pace_tokens != w.pace.tokens or p.pace_paced_ms != w.pace.paced_ms or p.pace_unpaced_ms != w.pace.unpaced_ms or p.pace_in_stretch != w.pace.in_stretch) return "a child's seed is not its call's";
            },
            else => unreachable,
        }
        return null;
    }

    /// The families against the ledger, and the invariants that hold of the
    /// store alone; a run's history and step outputs only for `touched`, the
    /// one run the entry names.
    fn rule(self: *WorkflowRuns, store: *store_mod.Store, touched: ?usize, sweep: bool) ?[]const u8 {
        return self.ruleOrOom(store, touched, sweep) catch "out of memory checking the runs";
    }

    fn ruleOrOom(self: *WorkflowRuns, store: *store_mod.Store, touched: ?usize, sweep: bool) error{OutOfMemory}!?[]const u8 {
        _ = self.scratch.reset(.retain_capacity);
        const a = self.scratch.allocator();
        const rv: view_mod.ReadView = .{ .store = store };
        const l = &self.ledger;

        if (try self.callsRule(store, a)) |why| return why;
        if (try hm.ruleOf(hm.Workflows, rv, a)) |why| return why;
        // The start bucket the last admitted start carried, byte for byte:
        // apply stores it and decides nothing from it.
        const rate_row = rm.startRateOf(rv, NS);
        if (l.rate) |want_rate| {
            const got = rate_row orelse return "an admitted start's rate bucket wasn't stored";
            if (!std.mem.eql(u8, got, want_rate.bytes[0..want_rate.len])) return "the namespace's start bucket isn't the last admitted start's";
        } else if (rate_row != null) return "a start bucket stored with no admitted start carrying one";
        if (!sweep) return if (touched) |t| self.runRule(store, a, t, true) else null;
        if (store.history_usage_drift != 0) return "a history usage subtract went past zero";
        if (try hm.usageRule(rv, a)) |why| return why;
        if (try @import("../contract/channels.zig").historyTakenRule(rv, a)) |why| return why;
        if (try rm.reserveRule(store, a)) |why| return why;
        if (try @import("simulator.zig").Simulator.shareBroke(store, a)) |why| return why;
        // On the store alone: counts, idempotency keys naming their run, and
        // a run's wait agreeing with its status.
        var active: [NAMES.len]u32 = @splat(0);
        var ended: [NAMES.len]u64 = @splat(0);
        if (store.ended_drift != 0) return "a workflow's ended count went past zero";
        var runs = rv.range(rm.RunFam, "");
        var stored: usize = 0;
        while (runs.next() catch return "a run could not be read") |item| : (stored += 1) {
            const v = item.value.v;
            const w = indexOf(&NAMES, v.workflow) orelse return "a run of a workflow the workload never names";
            const s = std.enums.fromInt(RunStatus, v.status) orelse return "a run's status is not a status";
            if (!s.isTerminal()) active[w] += 1 else {
                ended[w] += 1;
                // Each ended run in its workflow's ended index, at its end.
                if ((rv.get(rm.EndedAtFam, try rm.endedAtKey(a, NS, v.workflow, v.completed_at_ms, item.key[4..])) catch return "an ended-index row could not be read") == null)
                    return "an ended run isn't in its workflow's ended index";
            }
            if (if (s.isTerminal()) v.wait != .none else (s == .waiting) != (v.wait != .none)) return "a run's status and its wait disagree";
        }
        for (NAMES, active, l.per_def) |name, n, want| {
            const got = rm.perDefOf(rv, view_mod.idKey(try a.alloc(u8, 4 + name.len), NS, name) catch unreachable);
            if ((if (got) |g| g.active else 0) != n) return "a workflow's count is not its runs not ended";
            if ((if (got) |g| g.ended else 0) != ended[indexOf(&NAMES, name).?]) return "a workflow's ended count is not its ended runs";
            if ((got == null) != (want == null)) return "a workflow's record is not the ledger's";
            if (got) |g| if (g.active != want.?.active or g.fired_ms != want.?.fired_ms) return "a workflow's count or fired slot is not the ledger's";
            if (got) |g| if (!samePlace(g, want.?.place)) return "a workflow's trigger place is not the ledger's";
        }
        var idems = rv.range(rm.IdemFam, "");
        var held_idems: usize = 0;
        while (idems.next() catch return "an idempotency key could not be read") |item| : (held_idems += 1) {
            const run = rm.runOf(rv, view_mod.idKey(try a.alloc(u8, 4 + item.value.v.run.len), NS, item.value.v.run) catch unreachable) orelse
                return "an idempotency key names no run";
            const want = try rm.idemKey(a, NS, run.workflow, run.idempotency_key);
            if (!std.mem.eql(u8, want, item.key)) return "an idempotency key names a run of another workflow or key";
        }

        // A deleted run's history rows are gone once its drop landed, or
        // stay, marked orphaned, when it was lost past its retries.
        for (l.gone) |x| {
            const gn = x orelse continue;
            const owner = NAMES[gn.wf];
            const at: u64 = @intCast(@max(gn.completed_ms, 0));
            if (gn.orphaned) {
                if ((hm.orphanRow(rv, a, .workflow, NS, owner, RUNS[gn.run], gn.created_ns) catch return "a history row could not be read") == null) return "a deleted run whose drop was lost past its retries isn't marked orphaned";
                if ((hm.endedRow(rv, a, .workflow, NS, owner, RUNS[gn.run], gn.created_ns, at) catch return "a history row could not be read") == null) return "an orphaned run's history rows are gone";
            } else if (try hm.holdsAny(rv, a, .workflow, NS, owner, RUNS[gn.run], gn.created_ns, at)) return "a deleted run's history rows aren't gone";
            const ms: i64 = @intCast(gn.created_ns / std.time.ns_per_ms);
            if (l.runs[gn.run] == null or l.runs[gn.run].?.created_ns / std.time.ns_per_ms != gn.created_ns / std.time.ns_per_ms or l.runs[gn.run].?.wf != gn.wf) {
                if ((rv.get(rm.RunAtFam, try rm.runAtKey(a, NS, owner, ms, RUNS[gn.run])) catch return "an index row could not be read") != null)
                    return "a deleted run is still in its workflow's list";
            }
        }

        // Against the ledger, run by run.
        var want_runs: usize = 0;
        var want_idems: usize = 0;
        for (l.idem) |row| for (row) |x| {
            if (x != null) want_idems += 1;
        };
        if (held_idems != want_idems) return "the idempotency keys are not the ledger's";
        for (0..RUNS.len) |r| {
            if (try self.runRule(store, a, r, r == touched)) |why| return why;
            if (l.runs[r] != null) want_runs += 1;
        }
        if (stored != want_runs) return "the runs are not the ledger's";
        // One place in each list per run, and none besides.
        for ([_]u16{ rm.RunAtFam.ID, rm.RunAllFam.ID }) |fam| {
            var rows = store.range(fam, "");
            var n: usize = 0;
            while (rows.next()) |_| n += 1;
            if (n != want_runs) return "the lists' index rows are not one per run";
        }
        // One ended-index row per ended run, and none besides.
        var total_ended: u64 = 0;
        for (ended) |n| total_ended += n;
        var ended_rows = store.range(rm.EndedAtFam.ID, "");
        var held_ended: u64 = 0;
        while (ended_rows.next()) |_| held_ended += 1;
        if (held_ended != total_ended) return "the ended index's rows are not one per ended run";
        return null;
    }

    /// `step.calls` against the ledger, and on the store alone: each call's
    /// caller has ended or waits on it. Few enough to check at every entry.
    fn callsRule(self: *WorkflowRuns, store: *store_mod.Store, a: Allocator) error{OutOfMemory}!?[]const u8 {
        const rv: view_mod.ReadView = .{ .store = store };
        const l = &self.ledger;
        var it = rv.range(calls_mod.Calls, "");
        var held: usize = 0;
        while (it.next() catch return "a call could not be read") |item| : (held += 1) {
            const k = item.key;
            if (k.len < 6) return "a call's key is not (slot, callee)";
            const callee = k[6..];
            const so = slotOwnerOf(std.mem.readInt(u16, k[4..6], .big)) orelse return "a call is recorded under a slot no workflow's runs are on";
            const c = indexOf(&CALLEES, callee) orelse return "a call is recorded of a callee no step names";
            const want = l.calls[so][c] orelse return "a call the ledger doesn't hold is recorded";
            const v = item.value.v;
            if (v.kind != want.kind or !std.mem.eql(u8, v.caller_run, RUNS[want.caller]) or !std.mem.eql(u8, v.caller_workflow, NAMES[want.wf]) or
                !std.mem.eql(u8, v.step, STEPS[want.step]) or !std.mem.eql(u8, v.target, targetOf(want.kind)) or v.can_wait != want.can_wait)
                return "a call's record is not its step's";
            if (v.state != want.state or v.attempts != want.attempts or v.first_ns != want.first_ns or v.last_ns != want.last_ns or
                v.status != want.status or !std.mem.eql(u8, v.outcome, want.outcome) or !std.mem.eql(u8, v.result, want.result))
                return "a call's state is not the ledger's";
            if (v.pace_tokens != want.seed.tokens or v.pace_paced_ms != want.seed.paced_ms or v.pace_unpaced_ms != want.seed.unpaced_ms or v.pace_in_stretch != want.seed.in_stretch)
                return "a call's seed is not its step's";
            if (v.back_paced_ms != want.back.paced_ms or v.back_unpaced_ms != want.back.unpaced_ms or v.back_in_stretch != want.back.in_stretch or
                v.back_tokens_milli != want.back.tokens or v.back_reported != want.back.reported)
                return "a call's end pace is not its done's";
            // A call whose caller the ledger deleted, or deleted and started
            // again since the call was made, stays recorded: the leader's
            // sweep clears a call only once its caller has ended or is gone,
            // so one whose id started again keeps it until that run ends.
            const ledger_caller = l.runs[want.caller] orelse continue;
            if (ledger_caller.created_ns != want.caller_created_ns) continue;
            const caller = rm.runOf(rv, view_mod.idKey(try a.alloc(u8, 4 + v.caller_run.len), NS, v.caller_run) catch unreachable) orelse
                return "a call's caller run is gone";
            const s = std.enums.fromInt(RunStatus, caller.status) orelse return "a run's status is not a status";
            if (!s.isTerminal() and !(caller.wait == .call and std.mem.eql(u8, caller.wait_on, callee))) return "a call is recorded that its caller doesn't wait on";
        }
        var want_held: usize = 0;
        for (l.calls) |row| for (row) |x| {
            if (x != null) want_held += 1;
        };
        if (held != want_held) return "the calls are not the ledger's";
        return null;
    }

    /// Run `r` against the ledger: its record, its parent's, its workflow's
    /// count, its idempotency key, and if `walk`, its history and step
    /// outputs.
    fn runRule(self: *WorkflowRuns, store: *store_mod.Store, a: Allocator, r: usize, walk: bool) error{OutOfMemory}!?[]const u8 {
        const rv: view_mod.ReadView = .{ .store = store };
        const l = &self.ledger;
        const name = RUNS[r];
        const want = l.runs[r];
        const parent = l.parents[r];
        const key = view_mod.idKey(try a.alloc(u8, 4 + name.len), NS, name) catch unreachable;
        const got = rm.runOf(rv, key);
        const pgot = rm.parentOf(rv, NS, name);
        if ((pgot == null) != (parent == null)) return "a child's parent record is not the ledger's";
        if (parent) |p| {
            const g = pgot.?;
            if (g.parent_slot != PARENT_SLOTS[p.slot] or !std.mem.eql(u8, g.parent_run, PARENT_RUNS[p.parent_run])) return "a child's parent is not the ledger's";
            if ((g.state == .started) != p.started) return "whether a child started is not the ledger's";
            if (g.pace_tokens != p.pace.tokens or g.pace_paced_ms != p.pace.paced_ms or g.pace_unpaced_ms != p.pace.unpaced_ms or g.pace_in_stretch != p.pace.in_stretch) return "a child's parent record's seed is not its start's";
            if (g.state == .started and got == null) return "a started child's run is gone";
        }
        const prefix = try rm.runRange(a, NS, name);
        const run = want orelse {
            if (got != null) return "a run the ledger doesn't hold is stored";
            var none = rv.range(rm.SigFam, prefix);
            if ((none.next() catch return "a signal could not be read") != null) return "a run the ledger doesn't hold has signals";
            return null;
        };
        const g = got orelse return "a run the ledger holds is gone";
        if ((rv.get(rm.RunAtFam, try rm.runAtKey(a, NS, NAMES[run.wf], run.created_ms, name)) catch return "an index row could not be read") == null or
            (rv.get(rm.RunAllFam, try rm.runAllKey(a, NS, run.created_ms, name)) catch return "an index row could not be read") == null)
            return "a run isn't in its lists' index";
        if (!std.mem.eql(u8, g.workflow, NAMES[run.wf])) return "a run's workflow is not its start's";
        if (g.status != @backingInt(run.status)) return "a run's status is not the ledger's";
        if (run.woken_rev != null and g.rev != run.rev) return "a woken run's rev is not the ledger's";
        if ((g.rev > 0) != run.stepped or g.rev != run.rev) return "whether a run's first step was taken is not the ledger's";
        if (g.created_at_ms != run.created_ms or g.completed_at_ms != run.completed_ms) return "a run's stamps are not the ledger's";
        if (!std.mem.eql(u8, g.idempotency_key, if (run.idem) |k| IDEMS[k] else "")) return "a run's idempotency key is not its start's";
        const output = run.output orelse "";
        if ((g.has_output != 0) != (run.output != null) or g.output_truncated != (output.len > rm.OUTPUT_PREVIEW) or
            !std.mem.eql(u8, g.output, output[0..@min(output.len, rm.OUTPUT_PREVIEW)])) return "a run's output is not its completion's";
        if (!std.mem.eql(u8, g.step, if (run.step) |s| STEPS[s] else "")) return "a run's step is not its last step's";
        const tags = if (run.attributes and !run.status.isTerminal()) try std.fmt.allocPrint(a, "{{\"at\":{d},{s}}}", .{ run.created_ms, KEPT_OF[run.input] }) else "";
        if (!std.mem.eql(u8, g.search_tags, tags)) return "a run's search attributes are not its definition's and input's";
        const w = run.wait;
        if (g.wait != w.wait or g.wait_kind != w.kind or g.wait_slot != w.slot or !std.mem.eql(u8, g.wait_on, w.on) or
            g.wait_due_ms != w.due_ms or !std.mem.eql(u8, g.wait_timeout_to, w.timeout_to)) return "a run's wait is not its last step's";
        if (!std.mem.eql(u8, g.progress, run.progress)) return "a run's counters are not its last step's";
        if (g.hist_next != run.hist_next) return "a run's history counts are not the ledger's";
        if (g.hist_flushed > g.hist_next or g.hist_pending.len > rm.HIST_CHUNK) return "a run's pending history is past its bounds";
        if (run.status.isTerminal() and (g.hist_flushed != g.hist_next or g.hist_pending.len != 0)) return "an ended run holds history it hasn't sent";
        if (g.created_ns / std.time.ns_per_ms != @as(u64, @intCast(run.created_ms))) return "a run's incarnation is not its start's";
        // Ended, its history is one row, found from its summary alone: what
        // a delete's drop is built from.
        if (run.status.isTerminal()) {
            const at: u64 = @intCast(@max(g.completed_at_ms, 0));
            if ((hm.endedRow(rv, a, .workflow, NS, g.workflow, name, g.created_ns, at) catch return "a history row could not be read") == null) return "an ended run's history row is not where its summary says";
            var live = try hm.rowsOf(rv, a, .workflow, NS, g.workflow, name, g.created_ns, null);
            if (live.next() != null) return "an ended run keeps live history rows";
        }
        // Its workflow's record, whatever the sweep finds of the rest.
        const wname = NAMES[run.wf];
        const per = rm.perDefOf(rv, view_mod.idKey(try a.alloc(u8, 4 + wname.len), NS, wname) catch unreachable);
        const per_want = l.per_def[run.wf].?;
        if (per == null or per.?.active != per_want.active or per.?.fired_ms != per_want.fired_ms) return "a workflow's count or fired slot is not the ledger's";
        if (!samePlace(per.?, per_want.place)) return "a workflow's trigger place is not the ledger's";
        if (run.idem) |k| {
            const got_idem = (rv.get(rm.IdemFam, try rm.idemKey(a, NS, wname, IDEMS[k])) catch return "an idempotency key could not be read") orelse return "the idempotency keys are not the ledger's";
            if (!std.mem.eql(u8, got_idem.v.run, RUNS[l.idem[run.wf][k].?])) return "the idempotency keys are not the ledger's";
        }
        // Its signals, at every entry naming it.
        if (run.status.isTerminal()) {
            var after = rv.range(rm.SigFam, prefix);
            if ((after.next() catch return "a signal could not be read") != null or g.sig_held != 0) return "an ended run holds signals";
        }
        if (g.sig_next != run.sig_next) return "a run's signal seq is not the ledger's";
        if (g.sig_held != run.held_n) return "a run's held signal count is not the ledger's";
        var sigs = rv.range(rm.SigFam, prefix);
        var si: usize = 0;
        while (sigs.next() catch return "a signal could not be read") |item| : (si += 1) {
            if (si >= run.held_n) return "a run holds signals the ledger doesn't";
            const h = run.held[si];
            const v = item.value.v;
            if (std.mem.readInt(u64, item.key[item.key.len - 8 ..][0..8], .big) != h.seq or !std.mem.eql(u8, v.type, SIG_TYPES[h.type]) or
                !std.mem.eql(u8, v.payload, SIG_PAYLOADS[h.payload]) or v.at_ms != h.at_ms) return "a run's held signals are not the ledger's";
        }
        if (si != run.held_n) return "a run's held signals are not the ledger's";
        if (!walk) return null;
        // Its pending events: those since what it sent, each its own.
        var hd: schema.Diagnostic = .{};
        var hr: schema.Reader = .{ .bytes = g.hist_pending, .diag = &hd };
        var seq = g.hist_flushed;
        if (run.hist_next - seq > HIST_RING) return "a run holds more pending history than a chunk";
        while (hr.pos < g.hist_pending.len) : (seq += 1) {
            const h = rm.HistRec.decode(&hr, "event") catch return "a run's pending history doesn't decode";
            if (seq >= run.hist_next) return "a run holds more history than it made";
            if (h.seq != seq) return "a run's pending history is not its next seqs";
            if (seq == 0) {
                if (!std.mem.eql(u8, h.event, EVENTS[run.started]) or !std.mem.eql(u8, h.detail, INPUTS[run.input]) or h.at_ms != run.created_ms) return "a run's first event is not its start's";
            } else if (run.ended_at == seq) {
                if (!std.mem.eql(u8, h.event, CANCEL_EVENT) or h.at_ms != run.completed_ms) return "a run's last event is not its cancel's";
            } else switch (run.hist[seq % HIST_RING].kind) {
                .step => if (!std.mem.eql(u8, h.event, STEP_EVENT) or h.at_ms != 0 or h.detail.len != 0) return "a run's history is not its steps'",
                .left_out => if (!std.mem.eql(u8, h.event, rm.ATTRIBUTES_LEFT_OUT) or !std.mem.eql(u8, h.detail, LEFT_OUT_OF[run.input].?) or h.at_ms != run.created_ms) return "a run's history is not what its attributes left out",
                .received, .matched => |k| {
                    const hl = run.hist[seq % HIST_RING];
                    const event = if (k == .received) "signal_received" else "signal_matched";
                    if (!std.mem.eql(u8, h.event, event) or !std.mem.eql(u8, h.detail, SIG_TYPES[hl.type]) or h.at_ms != hl.at_ms) return "a run's history is not its signals'";
                },
            }
        }
        if (seq != run.hist_next) return "a run's pending history is missing events";
        var outs = rv.range(rm.OutFam, prefix);
        var kept: usize = 0;
        while (outs.next() catch return "a step output could not be read") |item| {
            const step = indexOf(&STEPS, item.key[prefix.len..]) orelse return "a step output under a step no step names";
            const o = run.outs[step] orelse return "a run's step outputs are not its steps'";
            if (!std.mem.eql(u8, item.value.v.outcome, o.outcome)) return "a step's outcome is not its step's";
            if (!std.mem.eql(u8, item.value.v.output, o.output)) return "a step's output is not its step's";
            kept += 1;
        }
        for (run.outs) |o| kept -%= @intFromBool(o != null);
        if (kept != 0) return "a run's step outputs are not its steps'";
        return null;
    }

    pub fn checksums(store: *store_mod.Store) [FAMILIES.len]u64 {
        var sums: [FAMILIES.len]u64 = undefined;
        for (FAMILIES, &sums) |fam, *sum| sum.* = store_mod.checksum(store, fam);
        return sums;
    }
};

pub const Made = struct { entry_type: EntryType, payload: []const u8 };

/// A runs entry, as the workflows handler, a parent's call and a call's
/// callee make them, from the leader's own applied ledger: starts of every
/// kind (some of a disabled workflow, some repeating a key or a run), steps
/// at a run's rev (some at one another leader moved past, some carrying
/// enough events that a run's history passes what it keeps, some waiting
/// or calling, some taking a call's end before it has one), child calls
/// and refusals, a call's answers, and cancels of runs it holds. `store` is
/// the leader's, for how near its share it stands. `large` when the ring has
/// room for a start of `LARGE_ENTRY`.
pub fn make(r: std.Random, buf: []u8, leader: *const WorkflowRuns, store: *store_mod.Store, large: bool) ?Made {
    const l = &leader.ledger;
    // The runs as the leader holds them, so most entries find what they
    // name: a free id for a start, a pending parent for its child's start,
    // a run not yet stepped or ended for a step or a completion.
    var free: Pick = .{};
    var live: Pick = .{};
    var unstepped: Pick = .{};
    var held: Pick = .{};
    var pending: Pick = .{};
    for (l.runs, l.parents, 0..) |x, p, i| {
        if (x) |run| {
            held.add(i);
            if (!run.status.isTerminal()) live.add(i);
            if (!run.status.isTerminal() and !run.stepped) unstepped.add(i);
        } else {
            if (p == null) free.add(i);
            if (p != null and !p.?.started) pending.add(i);
        }
    }
    const any = r.uintLessThan(usize, RUNS.len);
    var kb: [16]u8 = undefined;
    // Only in the bulk-deletes slice, so no other draws from the stream
    // move: a bulk delete of one workflow's runs that ended before a bound,
    // as its leader read them: mostly right; now and then naming another
    // incarnation, another end, or a run still live, each passed over.
    if (leader.bulk_percent > 0 and r.uintLessThan(u8, 100) < leader.bulk_percent and held.n > 0) {
        const w = l.runs[held.at(r)].?.wf;
        var list: [ae.MAX_RUNS_DELETE * ae.DeletedRun.max_size]u8 = undefined;
        var at: usize = 0;
        var n: u32 = 0;
        var latest: i64 = 0;
        for (l.runs, 0..) |x, i| {
            const run = x orelse continue;
            if (run.wf != w or n == ae.MAX_RUNS_DELETE) continue;
            if (!run.status.isTerminal() and r.uintLessThan(u8, 100) >= 10) continue;
            var item: ae.DeletedRun.Value = .{ .run = RUNS[i], .created_ns = run.created_ns, .completed_ms = run.completed_ms };
            const k = r.uintLessThan(u8, 100);
            if (k < 5) item.created_ns +%= 1 else if (k < 10) item.completed_ms += 1;
            latest = @max(latest, run.completed_ms);
            const b = ae.DeletedRun.encodeInto(list[at..], item) catch break;
            at += b.len;
            n += 1;
        }
        // A bound past them all, or one that cuts through them.
        const before = if (r.boolean()) latest + 1 else latest - @as(i64, r.uintLessThan(u8, 50));
        const p = ae.RunsDelete.encodeInto(buf, .{ .ns = NS.int(), .owner = NAMES[w], .before_ms = before, .runs = .{ .bytes = list[0..at], .count = n }, .orphans = .{ .bytes = "", .count = 0 } }) catch return null;
        return .{ .entry_type = .workflow_runs_delete, .payload = p };
    }
    // Under a share only, so no other draws from the stream move: near it, a
    // step that leaves a run waiting on a signal, then that signal, which is
    // taken past the share within the slack. Left to the draws below, a
    // swarm seldom meets both at once: few runs start there.
    if (nearShare(store)) {
        var waits: Pick = .{};
        var idle: Pick = .{};
        var answered: Pick = .{};
        var calling: Pick = .{};
        for (live.ids[0..live.n]) |i| {
            const run = l.runs[i].?;
            if (callCompleted(l, run)) answered.add(i);
            if (callOut(l, run)) calling.add(i);
            if (run.wait.wait == .signal and run.held_n < SIGNAL_BOUND) waits.add(i);
            if (run.wait.wait == .none) idle.add(i);
        }
        if (waits.n > 0 and r.uintLessThan(u8, 100) < WAKE_NEAR_SHARE_PERCENT) {
            const c = waits.at(r);
            return signalOf(r, buf, &kb, c, l.runs[c].?.wait.on);
        }
        // Few runs' calls end here otherwise, so few steps take a result.
        if (calling.n > 0 and answered.n == 0 and r.uintLessThan(u8, 100) < DONE_NEAR_SHARE_PERCENT) {
            const run = l.runs[calling.at(r)].?;
            return endOf(r, buf, slotOf(NAMES[run.wf]), run.wait.on, .completed);
        }
        // Past its namespace's part the leader holds steps, as below. One
        // that takes a completed call's result copies it, whatever the share.
        if (answered.n > 0 and leader.quota_cap == null and r.uintLessThan(u8, 100) < TAKE_NEAR_SHARE_PERCENT) {
            const c = answered.at(r);
            const value = stepValue(r, buf[buf.len / 2 ..], c, l.runs[c].?, .{ .spare = true, .completed = true }) orelse return null;
            return command(buf[0 .. buf.len / 2], .workflow_step, view_mod.idKey(&kb, NS, RUNS[c]) catch unreachable, value);
        }
        // Nor is a run often left waiting on a call here: half of these are.
        if (waits.n == 0 and idle.n > 0 and leader.quota_cap == null and r.uintLessThan(u8, 100) < WAIT_NEAR_SHARE_PERCENT) {
            const c = idle.at(r);
            const value = stepValue(r, buf[buf.len / 2 ..], c, l.runs[c].?, .{ .spare = true, .waits = if (r.boolean()) .signal else .call }) orelse return null;
            return command(buf[0 .. buf.len / 2], .workflow_step, view_mod.idKey(&kb, NS, RUNS[c]) catch unreachable, value);
        }
    }
    const roll = r.uintLessThan(u8, 100);
    // The live run holding the most signals: pressed on until it holds as
    // many as it may, and mostly spared ending and taking meanwhile; once
    // full, it is a run like any other.
    var most: ?usize = null;
    for (live.ids[0..live.n]) |i| {
        if (most == null or l.runs[i].?.held_n > l.runs[most.?].?.held_n) most = i;
    }
    const most_held: usize = if (most) |m| l.runs[m].?.held_n else 0;
    const hoard: ?usize = if (most_held >= 8 and most_held < SIGNAL_BOUND) most else null;
    if (roll < 12) {
        const run = free.or_(r, 50, any);
        const p = ae.ChildStart.encodeInto(buf, .{
            .ns = NS.int(),
            .parent_slot = PARENT_SLOTS[r.uintLessThan(usize, PARENT_SLOTS.len)],
            .parent_run = PARENT_RUNS[r.uintLessThan(usize, PARENT_RUNS.len)],
            .parent_workflow = "pwf",
            .workflow = NAMES[r.uintLessThan(usize, NAMES.len)],
            .version = "",
            .run = RUNS[run],
            .input = INPUT,
            // Any pace: apply stores it as sent, never reads it.
            .pace_tokens = r.int(u32),
            .pace_paced_ms = r.int(u32),
            .pace_unpaced_ms = r.int(u16),
            .pace_in_stretch = r.boolean(),
        }) catch return null;
        return .{ .entry_type = .child_start, .payload = p };
    }
    if (roll < 17) {
        const answers = [_]ae.Answer{ .no_action, .conflict };
        const p = ae.ChildRefuse.encodeInto(buf, .{ .ns = NS.int(), .run = RUNS[pending.or_(r, 70, any)], .answer = answers[r.uintLessThan(usize, answers.len)], .why = null }) catch return null;
        return .{ .entry_type = .child_refuse, .payload = p };
    }
    // A step of a run the leader holds, at its rev, or now and then a rev
    // another leader moved past.
    // Past the part the leader holds steps: one per run is decided before
    // it got there, and lands after.
    if (roll < 34 and held.n > 0 and !(leader.quota_cap != null and r.uintLessThan(u8, 100) >= 10)) {
        // Now and then the run with the longest history, so some pass
        // what a run keeps.
        var longest: ?usize = null;
        for (live.ids[0..live.n]) |i| {
            if (longest == null or l.runs[i].?.hist_next > l.runs[longest.?].?.hist_next) longest = i;
        }
        // Now and then a run waiting on a signal, or one a signal just woke:
        // a step decided from the wait may meet the moved rev.
        // Or one whose call completed: a step may take its result.
        var waiting: Pick = .{};
        var answered: Pick = .{};
        for (live.ids[0..live.n]) |i| {
            const run = l.runs[i].?;
            if (run.wait.wait == .signal or run.woken_rev == run.rev) waiting.add(i);
            if (callCompleted(l, run)) answered.add(i);
        }
        const pick = r.uintLessThan(u8, 100);
        const c = if (longest != null and pick < 25) longest.? else if (pick < 45) waiting.or_(r, 100, live.or_(r, 80, held.at(r))) else if (pick < 60) answered.or_(r, 100, live.or_(r, 80, held.at(r))) else live.or_(r, 80, unstepped.or_(r, 30, held.at(r)));
        // A run that took its one step past the part is held.
        if (leader.quota_cap != null and leader.held_stepped[c]) return null;
        const vb = buf[buf.len / 2 ..];
        const spare = hoard == c and r.uintLessThan(u8, 100) < 90;
        // Now and then one decided for an incarnation of this id deleted
        // since: refused for its incarnation, or its workflow.
        var as = l.runs[c].?;
        if (staleOf(l, c)) |g| if (r.uintLessThan(u8, 100) < 8) {
            as.wf = g.wf;
            as.created_ns = g.created_ns;
        };
        const value = stepValue(r, vb, c, as, .{ .spare = spare, .completed = callCompleted(l, as) }) orelse return null;
        return command(buf[0 .. buf.len / 2], .workflow_step, view_mod.idKey(&kb, NS, RUNS[c]) catch unreachable, value);
    }
    // A call's answer, retry or clear: mostly of a call the leader holds.
    if (roll < 48) return callAnswer(r, buf, l);
    // A signal: a quarter of them, or most once it holds many, to the live
    // run holding the most, so its bound is reached; the rest mostly to a
    // live run, now and then to an ended or an unknown one.
    if (roll < 60) {
        // Once it holds many, mostly to it: runs end and steps take
        // signals, so the bound is reached only by pressing on one. A full
        // one gets a few more, refused.
        const k = r.uintLessThan(u8, 100);
        const press: u8 = if (hoard != null) 85 else if (most_held >= SIGNAL_BOUND) 8 else 25;
        const c = if (most != null and k < press) most.? else if (k < 85) live.or_(r, 90, held.or_(r, 50, any)) else held.or_(r, 50, any);
        // To a run waiting on a signal, mostly its type: it wakes, and a
        // step decided from the wait meets the moved rev.
        var ty = SIG_TYPES[r.uintLessThan(usize, SIG_TYPES.len)];
        if (l.runs[c]) |run| if (run.wait.wait == .signal and r.uintLessThan(u8, 100) < 60) {
            ty = run.wait.on;
        };
        return signalOf(r, buf, &kb, c, ty);
    }
    // A completion names a run the leader holds, and its workflow.
    if (roll < 68 and held.n > 0) {
        var c = live.or_(r, 75, held.at(r));
        if (hoard == c and r.uintLessThan(u8, 100) < 95) c = held.at(r);
        const vb = buf[buf.len / 2 ..];
        var wf = l.runs[c].?.wf;
        var created_ns = l.runs[c].?.created_ns;
        if (staleOf(l, c)) |g| if (r.uintLessThan(u8, 100) < 8) {
            wf = g.wf;
            created_ns = g.created_ns;
        };
        const value = completeValue(r, vb, ENDS[r.uintLessThan(usize, ENDS.len)], NAMES[wf], created_ns) orelse return null;
        return command(buf[0 .. buf.len / 2], .workflow_complete, view_mod.idKey(&kb, NS, RUNS[c]) catch unreachable, value);
    }
    // A delete: mostly of an ended run, as the leader holds it; now and
    // then of a live one, of another incarnation, or sent again.
    if (roll < 72 and held.n > 0) {
        var ended: Pick = .{};
        for (held.ids[0..held.n]) |i| if (l.runs[i].?.status.isTerminal()) ended.add(i);
        const k = r.uintLessThan(u8, 100);
        var vb: [128]u8 = undefined;
        if (k < 12 and l.gone_next > 0) {
            const g = l.gone[(l.gone_next - 1 - r.uintLessThan(usize, @min(l.gone_next, WorkflowRuns.GONE))) % WorkflowRuns.GONE].?;
            const d: rm.Delete = .{ .workflow = NAMES[g.wf], .idem = if (g.idem) |i| IDEMS[i] else "", .created_ns = g.created_ns };
            return command(buf, .workflow_run_delete, view_mod.idKey(&kb, NS, RUNS[g.run]) catch unreachable, d.encode(&vb).?);
        }
        const c = if (k < 85) ended.or_(r, 100, held.at(r)) else held.at(r);
        const run = l.runs[c].?;
        var d: rm.Delete = .{ .workflow = NAMES[run.wf], .idem = if (run.idem) |i| IDEMS[i] else "", .created_ns = run.created_ns };
        if (k >= 94) d.created_ns +%= 1;
        return command(buf, .workflow_run_delete, view_mod.idKey(&kb, NS, RUNS[c]) catch unreachable, d.encode(&vb).?);
    }
    const ev = r.uintLessThan(usize, EVENTS.len);
    const run = if (ev == CHILD) pending.or_(r, 70, any) else free.or_(r, 75, any);
    const idem: []const u8 = if (ev == CHILD or r.boolean()) "" else IDEMS[r.uintLessThan(usize, IDEMS.len)];
    const w = r.uintLessThan(usize, NAMES.len);
    // A trigger's start says where it read, and mostly follows the place
    // the leader has logged, as a leader's chain does; now and then not.
    const at: ?rm.TriggerAt = if (ev == TRIGGER) blk: {
        const stream = r.uintLessThan(usize, T_STREAMS.len);
        var t: rm.TriggerAt = .{
            .ns = T_NS[r.uintLessThan(usize, T_NS.len)],
            .made = T_MADE[r.uintLessThan(usize, T_MADE.len)],
            .stream = T_STREAMS[stream],
            .ts = r.uintLessThan(u64, 4),
            .seq = r.uintLessThan(u64, 2),
            .after_ts = r.uintLessThan(u64, 4),
            .after_seq = r.uintLessThan(u64, 2),
        };
        if (r.uintLessThan(u8, 100) < 80) {
            const was = WorkflowRuns.placeIn(if (l.per_def[w]) |per| per.place else null, .{ .ns = t.ns, .made = t.made, .stream = stream, .ts = 0, .seq = 0 });
            t.after_ts = was[0];
            t.after_seq = was[1];
        }
        break :blk t;
    } else null;
    // Its bucket as a leader logs it, none, bytes no leader writes (apply
    // stores what it is given), or past the bound. Drawn from a stream of
    // its own, seeded from what this start already drew and the bucket
    // last stored: drawing from `r` would move every recorded seed.
    var h = std.hash.Wyhash.init(0x5ea7);
    h.update(std.mem.asBytes(&[_]u64{ ev, run, w, idem.len, if (at) |t| t.ts *% 7 +% t.seq else 99 }));
    if (leader.ledger.rate) |lr| h.update(lr.bytes[0..lr.len]);
    var own = std.Random.DefaultPrng.init(h.final());
    const rr = own.random();
    var rb: [rm.MAX_START_RATE + 1]u8 = undefined;
    for (&rb) |*b| b.* = rr.int(u8);
    const rate_roll = rr.uintLessThan(u8, 100);
    const rate: ?[]const u8 = if (rate_roll < 20) null else if (rate_roll < 80) rb[0..5] else if (rate_roll < 96) rb[0 .. 1 + rr.uintLessThan(usize, rm.MAX_START_RATE)] else rb[0..];
    // Now and then a trigger's start of a failed run, or one of the longest
    // event a stream takes: from the same draws, for the same reason.
    const kind = rr.uintLessThan(u8, 100);
    const failed = at != null and kind < 15;
    const input = if (failed) INPUT else if (at != null and large and kind < 20) &LARGE_INPUT else INPUTS[inputOf(run)];
    const start: rm.Start = .{
        .workflow = NAMES[w],
        .version = "1",
        .status = if (failed) .failed else .running,
        .event = EVENTS[ev],
        .idem = if (idem.len > 0) idem else null,
        .trigger = at,
        .rate = rate,
        .reason = if (failed) REASON else "",
        .input = input,
    };
    // Its value goes at the end of the buffer its entry is made in.
    const vb = buf[buf.len / 2 ..];
    return command(buf[0 .. buf.len / 2], .workflow_start, view_mod.idKey(&kb, NS, RUNS[run]) catch unreachable, start.encode(vb).?);
}

/// How often an entry made near the share is a waiting run's own signal.
const WAKE_NEAR_SHARE_PERCENT: u8 = 25;

/// How often, when none waits on a signal, one is a step that leaves a run
/// waiting on a signal or on a call.
const WAIT_NEAR_SHARE_PERCENT: u8 = 50;

/// How often one is the end of a call a run waits on, when no such call has
/// completed yet.
const DONE_NEAR_SHARE_PERCENT: u8 = 75;

/// How often one is a step that takes a completed call's result, when a run
/// waits on such a call.
const TAKE_NEAR_SHARE_PERCENT: u8 = 75;

/// Whether `store` has a share bound and is within about one signal of it.
fn nearShare(store: *store_mod.Store) bool {
    const b = settings.boundShare(.{ .store = store }) orelse return false;
    return pool.useOf(store) +| 1024 > b.share_bytes;
}

/// A signal of type `ty` to run `c`.
fn signalOf(r: std.Random, buf: []u8, kb: []u8, c: usize, ty: []const u8) ?Made {
    var sb: [64]u8 = undefined;
    const value = rm.Signal.encodeInto(&sb, .{ .type = ty, .payload = SIG_PAYLOADS[r.uintLessThan(usize, SIG_PAYLOADS.len)] }) catch return null;
    return command(buf, .workflow_signal, view_mod.idKey(kb, NS, RUNS[c]) catch unreachable, value);
}

/// A callee's answer to a call (a reply or its end), its step's retry, or
/// its clear: of a call the leader holds 80% of the time, a retry mostly of
/// one no action took.
fn callAnswer(r: std.Random, buf: []u8, l: *const WorkflowRuns.Ledger) ?Made {
    const At = struct { so: usize, c: usize };
    var calls: [NAMES.len * CALLEES.len]At = undefined;
    var no_action: [NAMES.len * CALLEES.len]At = undefined;
    var n: usize = 0;
    var na: usize = 0;
    for (l.calls, 0..) |row, so| for (row, 0..) |x, c| if (x) |call| {
        calls[n] = .{ .so = so, .c = c };
        n += 1;
        if (call.state == .no_action or call.state == .over_budget or call.state == .over_quota) {
            no_action[na] = .{ .so = so, .c = c };
            na += 1;
        }
    };
    const k = r.uintLessThan(u8, 100);
    var at: At = .{ .so = r.uintLessThan(usize, NAMES.len), .c = r.uintLessThan(usize, CALLEES.len) };
    if (k >= 70 and k < 90 and na > 0 and r.uintLessThan(u8, 100) < 70) {
        at = no_action[r.uintLessThan(usize, na)];
    } else if (n > 0 and r.uintLessThan(u8, 100) < 80) at = calls[r.uintLessThan(usize, n)];
    const slot = slotOf(NAMES[at.so]);
    const run = CALLEES[at.c];
    if (k < 35) {
        const answers = [_]ae.Answer{ .started, .started, .started, .no_action, .no_action, .over_budget, .over_quota, .conflict, .refused, .skipped };
        // A moved answer is refused: nothing sends one until slots move.
        const answer: ae.Answer = if (r.uintLessThan(u8, 100) < 3) .moved else answers[r.uintLessThan(usize, answers.len)];
        const why: ?[]const u8 = if (r.uintLessThan(u8, 100) < 30) WHYS[0] else null;
        const p = ae.Reply.encodeInto(buf, .{ .ns = NS.int(), .slot = slot, .run = run, .answer = answer, .why = why }) catch return null;
        return .{ .entry_type = .call_reply, .payload = p };
    }
    if (k < 70) {
        const statuses = std.enums.values(ae.DoneStatus);
        return endOf(r, buf, slot, run, if (r.boolean()) .completed else statuses[r.uintLessThan(usize, statuses.len)]);
    }
    if (k < 90) {
        const p = ae.CallRetry.encodeInto(buf, .{ .ns = NS.int(), .slot = slot, .run = run }) catch return null;
        return .{ .entry_type = .step_call_retry, .payload = p };
    }
    const p = ae.CallClear.encodeInto(buf, .{ .ns = NS.int(), .slot = slot, .run = run }) catch return null;
    return .{ .entry_type = .step_call_clear, .payload = p };
}

/// Callee `run`'s end, told its caller at `slot`.
fn endOf(r: std.Random, buf: []u8, slot: u16, run: []const u8, status: ae.DoneStatus) ?Made {
    const p = ae.Done.encodeInto(buf, .{
        .ns = NS.int(),
        .slot = slot,
        .run = run,
        .status = status,
        .outcome = DONE_OUTCOMES[r.uintLessThan(usize, DONE_OUTCOMES.len)],
        .result = RESULTS[r.uintLessThan(usize, RESULTS.len)],
        // Any pace: apply stores it as sent, never reads it.
        .back_paced_ms = r.int(u32),
        .back_unpaced_ms = r.int(u16),
        .back_in_stretch = r.boolean(),
        .back_tokens_milli = r.int(u32),
        .back_reported = r.boolean(),
    }) catch return null;
    return .{ .entry_type = .call_done, .payload = p };
}

/// Run ids to pick from.
const Pick = struct {
    ids: [RUNS.len]usize = undefined,
    n: usize = 0,

    fn add(self: *Pick, i: usize) void {
        self.ids[self.n] = i;
        self.n += 1;
    }

    fn at(self: *const Pick, r: std.Random) usize {
        return self.ids[r.uintLessThan(usize, self.n)];
    }

    /// One of these, `percent` of the time when there are any; else `other`.
    fn or_(self: *const Pick, r: std.Random, percent: u8, other: usize) usize {
        if (self.n == 0 or r.uintLessThan(u8, 100) >= percent) return other;
        return self.at(r);
    }
};

fn command(buf: []u8, t: EntryType, key: []const u8, value: []const u8) ?Made {
    const cmd: entry_mod.CommandPayload = .{ .namespace_id = NS, .key_length = @intCast(key.len), .value_length = @intCast(value.len), .key = key, .value = value };
    const n = cmd.serialize(buf) orelse return null;
    return .{ .entry_type = t, .payload = buf[0..n] };
}

/// Whether the machine's place is the ledger's (none: nothing recorded).
fn samePlace(g: rm.PerDef.Value, want: ?WorkflowRuns.PlaceL) bool {
    const p = want orelse return g.trig_ns == 0 and g.trig_made == 0 and g.trig_stream.len == 0 and g.trig_ts == 0 and g.trig_seq == 0;
    return g.trig_ns == p.ns and g.trig_made == p.made and std.mem.eql(u8, g.trig_stream, T_STREAMS[p.stream]) and g.trig_ts == p.ts and g.trig_seq == p.seq;
}

/// A step of run `c` at its rev (now and then the next one): some events,
/// now and then nearly a step's most, so a run's history passes what it
/// keeps; maybe some step outputs. A run waiting on a call mostly takes
/// its end (refused while the call hasn't one), or keeps waiting, ends, or
/// now and then leaves it unsettled or takes another call's end (both
/// refused). Any other run waits for nothing, a call, a signal or a timer,
/// or ends.
fn stepValue(r: std.Random, buf: []u8, c: usize, run: WorkflowRuns.RunL, how: struct {
    /// It neither ends its run nor takes its signals.
    spare: bool = false,
    /// The call its run waits on completed.
    completed: bool = false,
    /// It leaves its run, waiting for nothing now, waiting on this.
    waits: enum { any, signal, call } = .any,
}) ?[]const u8 {
    const spare = how.spare;
    const wf = NAMES[run.wf];
    // Long steps are rare, but likelier for a run already long: every
    // replica's checksums walk them all.
    const long_percent: u8 = if (run.hist_next >= 64) 50 else 4;
    const events: u32 = if (r.uintLessThan(u8, 100) < long_percent) r.intRangeAtMost(u32, 56, rm.MAX_STEP_EVENTS) else r.uintLessThan(u32, 4);
    var eb: [rm.MAX_STEP_EVENTS * 24]u8 = undefined;
    var ew: schema.Writer = .{ .buf = &eb };
    for (0..events) |_| rm.Event.encode(&ew, .{ .event = STEP_EVENT, .detail = "", .at_ms = 0 }) catch return null;
    var ob: [STEPS.len * 32]u8 = undefined;
    var ow: schema.Writer = .{ .buf = &ob };
    var outs: u32 = 0;
    for (STEPS) |step| if (r.uintLessThan(u8, 100) < 30) {
        const o = r.uintLessThan(usize, OUTCOMES.len);
        rm.StepOutput.encode(&ow, .{ .step = step, .outcome = OUTCOMES[o], .output = OUTPUTS[o] }) catch return null;
        outs += 1;
    };
    var value: rm.Step.Value = .{
        .created_ns = run.created_ns,
        // Now and then a rev another leader moved past; for a run a signal
        // woke, often the rev from before the wake, as a step decided from
        // the wait and applied after the signal is.
        .rev = if (run.woken_rev == run.rev and r.uintLessThan(u8, 100) < 40) run.rev -% 1 else if (r.uintLessThan(u8, 100) < 10) run.rev +% 1 else run.rev,
        .step = STEPS[r.uintLessThan(usize, STEPS.len)],
        .events = .{ .bytes = ew.written(), .count = events },
        .outputs = .{ .bytes = ow.written(), .count = outs },
        .wait = .none,
        .wait_kind = .action,
        .wait_slot = 0,
        .wait_on = "",
        .wait_due_ms = 0,
        .wait_timeout_to = "",
        .progress = if (r.uintLessThan(u8, 100) < 3) &OVERSIZED else PROGRESS[r.uintLessThan(usize, PROGRESS.len)],
        .settles = "",
        .takes = .{ .bytes = "", .count = 0 },
        .caller_slot = 0,
        .workflow = wf,
        .ends = 0,
        .takes_result = false,
        .output_of = .none,
        .output = "",
        .call = "",
        .end_paced_ms = r.int(u32),
        .end_unpaced_ms = r.int(u16),
        .end_in_stretch = r.boolean(),
        .end_tokens_milli = r.int(u32),
    };
    var next = true;
    const roll = r.uintLessThan(u8, 100);
    if (run.wait.wait == .call) {
        if (roll < 55 or roll >= 91) {
            // Its call's end, or another callee's (refused).
            value.settles = if (roll < 55) run.wait.on else CALLEES[r.uintLessThan(usize, CALLEES.len)];
            value.caller_slot = slotOf(wf);
            // Its result too: refused when it has none.
            value.takes_result = r.uintLessThan(u8, 100) < @as(u8, if (how.completed) 75 else 25);
            // Now and then the run's last: its output may be that result.
            if (!spare and r.uintLessThan(u8, 100) < 25) {
                next = false;
                endStep(r, &value);
            }
        } else if (roll < 70) {
            setWait(&value, run.wait);
            next = false;
        } else if (roll < 82) {
            next = false;
            if (!spare) endStep(r, &value);
        } else next = false;
    } else if (roll < 6 and !spare) {
        next = false;
        endStep(r, &value);
    }
    // Signals its waits took: mostly ones it holds, now and then one more
    // than it holds of a type, or one it holds none of.
    var tb: [SIGNAL_BOUND * 8]u8 = undefined;
    var tw: schema.Writer = .{ .buf = &tb };
    var takes: u32 = 0;
    if (!spare and r.uintLessThan(u8, 100) < 35) {
        const want_n = r.intRangeAtMost(usize, 1, 3);
        for (0..want_n) |_| {
            const ty = if (run.held_n > 0 and r.uintLessThan(u8, 100) < 85) run.held[r.uintLessThan(usize, run.held_n)].type else r.uintLessThan(usize, SIG_TYPES.len);
            rm.Take.encode(&tw, .{ .type = SIG_TYPES[ty] }) catch return null;
            takes += 1;
        }
    }
    value.takes = .{ .bytes = tw.written(), .count = takes };
    var cb: [256]u8 = undefined;
    if (next) {
        const w: u8 = switch (how.waits) {
            .call => 0,
            .signal => 30,
            .any => r.uintLessThan(u8, 100),
        };
        if (w < 30) {
            const kind: ae.CallKind = if (r.boolean()) .action else .workflow;
            const callee = CALLEES[r.uintLessThan(usize, CALLEES.len)];
            value.call = ae.Call.encodeInto(&cb, .{
                .ns = NS.int(),
                .kind = kind,
                .caller_run = RUNS[c],
                .caller_workflow = wf,
                .step = value.step,
                .target = targetOf(kind),
                .version = "",
                .run = callee,
                .input = INPUT,
                .can_wait = r.boolean(),
                .pace_tokens = r.int(u32),
                .pace_paced_ms = r.int(u32),
                .pace_unpaced_ms = r.int(u16),
                .pace_in_stretch = r.boolean(),
            }) catch return null;
            setWait(&value, .{ .wait = .call, .kind = kind, .slot = slotOf(targetOf(kind)), .on = callee });
        } else if (w < 47) {
            setWait(&value, .{ .wait = .signal, .on = SIG_TYPES[r.uintLessThan(usize, SIG_TYPES.len)], .due_ms = if (r.boolean()) 0 else 5000, .timeout_to = if (r.boolean()) "" else STEPS[r.uintLessThan(usize, STEPS.len)] });
        } else if (w < 62) {
            setWait(&value, .{ .wait = .timer, .due_ms = r.intRangeAtMost(i64, 1000, 9000) });
        }
    }
    return rm.Step.encodeInto(buf, value) catch null;
}

fn setWait(v: *rm.Step.Value, w: WorkflowRuns.WaitL) void {
    v.wait = w.wait;
    v.wait_kind = w.kind;
    v.wait_slot = w.slot;
    v.wait_on = w.on;
    v.wait_due_ms = w.due_ms;
    v.wait_timeout_to = w.timeout_to;
}

/// Whether `run` waits on a call that completed.
fn callCompleted(l: *const WorkflowRuns.Ledger, run: WorkflowRuns.RunL) bool {
    if (run.wait.wait != .call) return false;
    const call = l.calls[run.wf][WorkflowRuns.indexOf(&CALLEES, run.wait.on) orelse return false] orelse return false;
    return call.state == .done and call.status == @backingInt(ae.DoneStatus.completed);
}

/// Whether `run` waits on a call that hasn't ended.
fn callOut(l: *const WorkflowRuns.Ledger, run: WorkflowRuns.RunL) bool {
    if (run.wait.wait != .call) return false;
    const call = l.calls[run.wf][WorkflowRuns.indexOf(&CALLEES, run.wait.on) orelse return false] orelse return false;
    return call.state == .sent or call.state == .started;
}

/// The step ends its run, maybe with an output.
fn endStep(r: std.Random, v: *rm.Step.Value) void {
    v.ends = @backingInt(ENDS[r.uintLessThan(usize, ENDS.len)]);
    v.output_of = r.enumValue(rm.OutputOf);
    v.output = switch (v.output_of) {
        .none, .input => "",
        .value => OUTPUTS[r.uintLessThan(usize, OUTPUTS.len)],
        .step => STEPS[r.uintLessThan(usize, STEPS.len)],
    };
}

/// A deleted incarnation of run `c`'s id, another than the run's now.
fn staleOf(l: *const WorkflowRuns.Ledger, c: usize) ?WorkflowRuns.GoneL {
    const now = l.runs[c] orelse return null;
    for (l.gone) |x| if (x) |g| if (g.run == c and g.created_ns != now.created_ns) return g;
    return null;
}

/// A cancel's completion, as `Complete.parse` reads it: maybe an output.
fn completeValue(r: std.Random, buf: []u8, status: RunStatus, wf: []const u8, created_ns: u64) ?[]const u8 {
    const c: rm.Complete = .{
        .status = status,
        .output = if (r.boolean()) OUTPUTS[r.uintLessThan(usize, OUTPUTS.len)] else null,
        .event = CANCEL_EVENT,
        .detail = "",
        .workflow = wf,
        .created_ns = created_ns,
        // Any end pace: apply carries it to the caller as it is.
        .end = .{ .paced_ms = r.int(u32), .unpaced_ms = r.int(u16), .in_stretch = r.boolean(), .tokens_milli = r.int(u32) },
    };
    return c.encode(buf);
}
