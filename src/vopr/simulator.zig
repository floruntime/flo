//! VOPR Simulator — a deterministic cluster of real replicas under fault
//! injection and invariant checking
//!
//! The unit under test is the production replica (`src/replica`) and the
//! `RaftNode` it drives: frames in, the Raft clock, the leader loop, and
//! every frame serialized through the wire codec in both directions. The
//! simulator is each replica's `Io` — its clock, its links, its disk —
//! and its host: what the shard does for it (applying, the leader's own
//! membership changes, stopping when it diverges) is modelled here, with
//! the invariant checks on the way.
//!
//! One run is two-phase: a safety phase under full fault injection, then
//! a liveness phase where a random quorum-sized "core" is healed, its
//! faults frozen, and every non-core node permanently isolated — bugs
//! that random healing would mask must now surface as convergence
//! failures. The seed is the whole repro.

const std = @import("std");
const hard_state_mod = @import("../raft/hard_state.zig");
const stdx = @import("stdx");
const PRNG = @import("stdx").PRNG;
const raft_node = @import("../raft/node.zig");
const raft_log_mod = @import("../raft/log.zig");
const entry_mod = @import("../storage/ual/entry.zig");
const repair = @import("../node/repair.zig");
const replay = @import("../node/replay.zig");
const snapshot_load = @import("../node/snapshot_load.zig");
const snapshots_mod = @import("snapshots.zig");
const silent_loss = @import("../node/silent_loss.zig");
const plant = @import("../plant.zig");
const pool_mod = @import("../budget/pool.zig");
const memory_gate = @import("memory_gate.zig");
const settings_machine = @import("../settings/machine.zig");
const store_mod = @import("../contract/store.zig");
const hm = @import("../stream/history_machine.zig");
const scenario_mod = @import("scenario.zig");
const workload_mod = @import("workload.zig");
const network_mod = @import("network.zig");
const membership = @import("../raft/membership.zig");
const transport = @import("../raft/transport.zig");
const RaftFrame = @import("../raft/raft_queue.zig").Frame;
const replica_mod = @import("../replica/replica.zig");
const families = @import("families.zig");
const action_workload = @import("action_workload.zig");
const queue_workload = @import("queue_workload.zig");
const processing_family = @import("processing_family.zig");
const workflow_defs_family = @import("workflow_defs_family.zig");
const workflow_runs_family = @import("workflow_runs_family.zig");
const kv_reap_workload = @import("kv_reap_workload.zig");
const group_family = @import("group_family.zig");
const group_workload = @import("group_workload.zig");
const namespace_entries = @import("../protocol/namespace_entries.zig");
const access_entries = @import("../protocol/access_entries.zig");
const access_machine = @import("../access/machine.zig");
const settings_entries = @import("../protocol/settings_entries.zig");
const schema = @import("../protocol/schema.zig");
const quota_walk_mod = @import("../settings/quota_walk.zig");
const kv_entries = @import("../protocol/kv_entries.zig");
const limits = @import("../protocol/limits.zig");
const NamespaceHandler = @import("../namespace/handler.zig").NamespaceHandler;
const log = @import("stdx").log;

const Allocator = std.mem.Allocator;
const RaftNode = raft_node.RaftNode;
const Scenario = scenario_mod.Scenario;
const Workload = workload_mod.Workload;
const SimNetwork = network_mod.SimNetwork;
const Message = network_mod.Message;
const NodeId = network_mod.NodeId;

pub const MAX_NODES = network_mod.MAX_NODES;
const MAX_PEERS = raft_node.MAX_PEERS;
const MAX_BATCH = scenario_mod.MAX_BATCH;
const HASH_SEED: u64 = 0x5EED;

// ═══════════════════════════════════════════════════════════════════════════════
// Violations
// ═══════════════════════════════════════════════════════════════════════════════

pub const Invariant = enum {
    /// A snapshot on a node's disk that its boot refuses, or that loads
    /// other state than replaying the log to its index builds.
    snapshot_state,
    election_safety,
    state_machine_safety,
    leader_completeness,
    durability,
    term_monotonicity,
    applied_integrity,
    /// A committed config that is not a legal next step from the one
    /// committed before it: two in flight, or voters changed by more than
    /// one.
    config_safety,
    /// A committed entry stamped no later than the one before it: the
    /// leader's stamps must order the log whatever the clocks do.
    stamp_order,
    /// A node found the group's log contradicting history it had applied
    /// and stopped taking part. Only an async-mode crash can erase applied
    /// history; anywhere else it is a safety bug.
    divergence,
    /// Nodes that halted did so at different entries: a halt must come
    /// from the entry alone, the same on every replica.
    halt_agreement,
    /// Two replicas hold different family state after applying the same
    /// history, or a replica rebuilt by replay holds other state than one
    /// that applied those entries live: apply read something besides the
    /// entry and the state.
    state_checksum,
    /// An entry a server machine refused changed a family anyway. Every
    /// replica would agree on it, so `state_checksum` can't see it.
    refusal_wrote,
    /// Keys that go: a reap drops every named key gone by its stamp, a
    /// tombstone keeps no history, and a key written after it went never
    /// repeats a version it had.
    kv_reap_rule,
    /// An applied action entry broke a rule a lease must keep: delivered
    /// early, ended by a stale report or key, a failure uncounted. Every
    /// replica would apply the bug alike, so only the entry shows it.
    action_rule,
    /// An applied queue entry broke a rule a message must keep: delivered
    /// out of order, ended by a stale report or key, a failure uncounted,
    /// counts that aren't what the queue holds.
    queue_rule,
    /// An applied processing job entry did otherwise than the ledger: a
    /// stop that didn't stop, a remove that kept its job, a job past the
    /// shard's limit.
    processing_rule,
    /// An applied workflow definition entry did otherwise than the ledger:
    /// a redefinition that re-enabled, an anchor moved without a disable,
    /// a record the ledger doesn't hold.
    workflow_rule,
    /// An applied workflow run entry did otherwise than the ledger: a
    /// count, a fired slot, a history, an idempotency key or a parent's
    /// message the ledger doesn't hold, or a step or end taken twice.
    workflow_run_rule,
    /// An applied consumer-group entry did otherwise than the ledger: it
    /// leased other records, ended or counted a delivery otherwise, left a
    /// record, a key, a count or a floor the ledger doesn't hold.
    group_rule,
    /// A store's memory-pool use, read from its counters, isn't what its
    /// charged records hold, or two replicas whose families hold the same
    /// show different use after the same history.
    pool_use_recount,
    /// The memory gate refused a write within its shard's share, took one
    /// past it, refused for memory what is never refused, or a group's
    /// deliver at its share took a fresh record (`memory_gate.zig`).
    memory_gate,
    /// A leader proposed a KV batch above its own transaction limit.
    txn_gate,
    /// More messages than a run has any reason to send: replication is going
    /// round without getting anywhere. Checked only when asked for.
    message_storm,
    /// A namespace create was refused because another create took its id:
    /// its leader chose the id from state behind what was committed, which
    /// the readiness gate is there to prevent.
    ns_stale_id,
    /// A namespace create took an id past the next free one, with no
    /// create refused before it: a leader proposed from an in-flight id
    /// that outlived its leadership. Every replica agrees on the gap.
    ns_dense_id,
    /// A namespace record or count the store holds breaks what every create
    /// keeps true: an id of its own, below the next free one, and the live
    /// count one past the names.
    ns_rule,
    /// An access row or count breaks what every access entry keeps true.
    access_rule,
    /// The copy built from the access rows answers otherwise than they say.
    access_copy,
    convergence,
    api_error, // error return from a public API on protocol-legal input
};

pub const Violation = struct {
    invariant: Invariant,
    node: NodeId,
    index: u64,
    tick: u64,
    detail: []const u8, // static string

    pub fn format(self: Violation, writer: anytype) !void {
        try writer.print("[{s}] node={d} index={d} tick={d}: {s}", .{
            @tagName(self.invariant), self.node, self.index, self.tick, self.detail,
        });
    }
};

// ═══════════════════════════════════════════════════════════════════════════════
// SimDisk — the stable-storage model
// ═══════════════════════════════════════════════════════════════════════════════

/// What a correct node persists. Log appends arrive via the UAL
/// `on_append` hook; term and vote arrive through the node's own
/// `HardStateSink`, before the node acts on them — the same contract as
/// production's HARDSTATE file. Nothing else writes hard state here.
const zero_commit: u64 = 0;

const SimDisk = struct {
    allocator: Allocator,
    term: u64 = 0,
    voted_for: u32 = 0,
    lost_log: bool = false,
    vouch: hard_state_mod.Vouch = .{},
    entries: std.ArrayListUnmanaged(DiskEntry) = .empty,
    /// entries[0..durable_len] survive a crash.
    durable_len: usize = 0,
    /// One per flush that wrote entries, as production seals a segment:
    /// the last index it holds and the commit index it was taken under.
    segments: std.ArrayListUnmanaged(Segment) = .empty,
    /// The node's commit index, read at each flush.
    commit_index: *const u64 = &zero_commit,
    last_flush: u64 = 0,
    /// The snapshots it holds, oldest first. A server writes a root only
    /// once its log is durable through it, so a crash drops those past
    /// what the log kept (`crash`).
    snapshots: std.ArrayListUnmanaged(snapshots_mod.Snapshot) = .empty,
    /// Replication batches the log read from here, below its ring: a run
    /// that never does has not exercised catch-up. Applies read here too
    /// (a restarted node's log outgrows its ring) and are not counted.
    catch_up_reads: u64 = 0,
    applying: bool = false,
    /// A leader's reads below the ring for a peer, answered `pending` and
    /// done later, as the bulk I/O thread does (`Scenario.pendingReads`).
    /// A read keeps the entries it found when asked, across any truncation
    /// after: only the log's own check stops a stale one being sent.
    pending_permille: u16 = 0,
    pending_max_ticks: u32 = 0,
    /// The sim's tick, set by it as each begins.
    now: u64 = 0,
    rng: std.Random.DefaultPrng = .init(0),
    waits: std.ArrayListUnmanaged(Wait) = .empty,
    /// Pending reads handed back done.
    pending_served: u64 = 0,

    const Segment = struct { last: u64, stamp: u64 };

    const Wait = struct { start: u64, ready_at: u64, entries: []DiskEntry };

    const DiskEntry = struct {
        entry_type: u8,
        flags: u16,
        term: u64,
        timestamp_ns: u64,
        payload: []u8,
    };

    fn deinit(self: *SimDisk) void {
        for (self.entries.items) |e| self.allocator.free(e.payload);
        self.entries.deinit(self.allocator);
        self.segments.deinit(self.allocator);
        self.forgetWaits();
        self.waits.deinit(self.allocator);
        self.dropSnapshotsPast(0);
        self.snapshots.deinit(self.allocator);
    }

    /// Adds the snapshot just taken. Of those the log is durable through,
    /// only it and the newest before it can matter to a restart.
    fn addSnapshot(self: *SimDisk, snap: snapshots_mod.Snapshot) void {
        while (self.snapshots.items.len > 1 and self.snapshots.items[1].s <= self.durable_len) {
            var old = self.snapshots.orderedRemove(0);
            old.deinit();
        }
        self.snapshots.append(self.allocator, snap) catch @panic("sim disk OOM");
    }

    fn dropSnapshotsPast(self: *SimDisk, index: u64) void {
        while (self.snapshots.items.len > 0 and self.snapshots.items[self.snapshots.items.len - 1].s > index) {
            var snap = self.snapshots.pop().?;
            snap.deinit();
        }
    }

    fn forgetWaits(self: *SimDisk) void {
        for (self.waits.items) |w| self.freeWait(w);
        self.waits.clearRetainingCapacity();
    }

    fn freeWait(self: *SimDisk, w: Wait) void {
        for (w.entries) |e| self.allocator.free(e.payload);
        self.allocator.free(w.entries);
    }

    /// Entry `index`, its payload this disk's.
    fn entryAt(self: *const SimDisk, index: u64) entry_mod.Entry {
        const e = self.entries.items[@intCast(index - 1)];
        var out = entry_mod.buildEntry(@fromBackingInt(@intCast(e.entry_type)), e.flags, e.term, index, e.timestamp_ns, e.payload);
        out.header.crc32c = out.computeCrc();
        return out;
    }

    /// The highest stamp any segment carries: what a restart applies
    /// through before any leader speaks.
    fn watermark(self: *const SimDisk) u64 {
        var mark: u64 = 0;
        for (self.segments.items) |seg| mark = @max(mark, seg.stamp);
        return mark;
    }

    /// UAL fires this on every log append. Truncation reaches the disk
    /// through its own hook first, so an append never lands at or below
    /// the tip; one that does is a log bug, not a disk event.
    fn onAppend(ctx: *anyopaque, entry: *const entry_mod.Entry) void {
        const self: *SimDisk = @ptrCast(@alignCast(ctx));
        const idx = entry.header.index;
        if (idx != self.entries.items.len + 1) @panic("sim disk: append is not at the tip");
        const payload = self.allocator.dupe(u8, entry.payload) catch @panic("sim disk OOM");
        self.entries.append(self.allocator, .{
            .entry_type = entry.header.entry_type,
            .flags = entry.header.flags,
            .term = entry.header.term,
            .timestamp_ns = entry.header.timestamp_ns,
            .payload = payload,
        }) catch @panic("sim disk OOM");
    }

    /// The log truncated a conflicting suffix; the disk drops the same one.
    /// Durability is clamped too: the suffix is gone from the log a correct
    /// disk would persist.
    fn onTruncate(ctx: *anyopaque, after_index: u64) void {
        const self: *SimDisk = @ptrCast(@alignCast(ctx));
        var i = self.entries.items.len;
        while (i > after_index) : (i -= 1) {
            self.allocator.free(self.entries.items[i - 1].payload);
        }
        self.entries.shrinkRetainingCapacity(@intCast(@min(after_index, self.entries.items.len)));
        self.durable_len = @min(self.durable_len, self.entries.items.len);
        self.dropSnapshotsPast(after_index);
        // As production's truncation: the segments above the cut go with
        // their stamps, and the one it cuts through keeps min(stamp, cut).
        var keep: usize = 0;
        var first: u64 = 1;
        for (self.segments.items) |seg| {
            if (first > after_index) break;
            self.segments.items[keep] = if (seg.last > after_index) .{ .last = after_index, .stamp = @min(seg.stamp, after_index) } else seg;
            keep += 1;
            first = seg.last + 1;
        }
        self.segments.shrinkRetainingCapacity(keep);
    }

    /// The log reads below its ring from here: the production runtime's
    /// writer buffer plus sealed segments, as one array.
    fn readRange(ctx: *anyopaque, start: u64, buf: []entry_mod.Entry, arena: []u8) raft_log_mod.CatchUpResult {
        const self: *SimDisk = @ptrCast(@alignCast(ctx));
        var n: usize = 0;
        var used: usize = 0;
        while (n < buf.len and start - 1 + n < self.entries.items.len) : (n += 1) {
            const de = self.entries.items[start - 1 + n];
            if (used + de.payload.len > arena.len) break;
            @memcpy(arena[used..][0..de.payload.len], de.payload);
            buf[n] = entry_mod.buildEntry(
                @fromBackingInt(@intCast(de.entry_type)),
                de.flags,
                de.term,
                start + n,
                de.timestamp_ns,
                arena[used..][0..de.payload.len],
            );
            used += de.payload.len;
        }
        if (!self.applying) self.catch_up_reads += 1;
        return .{ .count = n };
    }

    /// A leader's read for a peer: some answer `pending` and are done a few
    /// ticks later, with the entries as they were when asked.
    fn readRangeAsync(ctx: *anyopaque, start: u64, buf: []entry_mod.Entry, arena: []u8) raft_log_mod.CatchUpResult {
        const self: *SimDisk = @ptrCast(@alignCast(ctx));
        for (self.waits.items, 0..) |w, i| {
            if (w.start != start) continue;
            if (self.now < w.ready_at) return .{ .pending = true };
            _ = self.waits.swapRemove(i);
            defer self.freeWait(w);
            self.pending_served += 1;
            return copyEntries(w.entries, start, buf, arena);
        }
        if (self.rng.random().uintLessThan(u16, 1000) >= self.pending_permille) return readRange(ctx, start, buf, arena);
        const have = self.entries.items.len -| (start - 1);
        const n = @min(have, buf.len);
        const copies = self.allocator.alloc(DiskEntry, n) catch @panic("sim OOM");
        for (copies, self.entries.items[start - 1 ..][0..n]) |*c, de| {
            c.* = de;
            c.payload = self.allocator.dupe(u8, de.payload) catch @panic("sim OOM");
        }
        const ready_at = self.now + self.rng.random().intRangeAtMost(u64, 1, @max(1, self.pending_max_ticks));
        self.waits.append(self.allocator, .{ .start = start, .ready_at = ready_at, .entries = copies }) catch @panic("sim OOM");
        return .{ .pending = true };
    }

    fn copyEntries(from: []const DiskEntry, start: u64, buf: []entry_mod.Entry, arena: []u8) raft_log_mod.CatchUpResult {
        var n: usize = 0;
        var used: usize = 0;
        while (n < buf.len and n < from.len) : (n += 1) {
            const de = from[n];
            if (used + de.payload.len > arena.len) break;
            @memcpy(arena[used..][0..de.payload.len], de.payload);
            buf[n] = entry_mod.buildEntry(@fromBackingInt(@intCast(de.entry_type)), de.flags, de.term, start + n, de.timestamp_ns, arena[used..][0..de.payload.len]);
            used += de.payload.len;
        }
        return .{ .count = n };
    }

    /// RaftNode persists through this before granting a vote, adopting a
    /// term, or starting or ending its lost-log guard. The sim disk never
    /// fails a write.
    fn persistHardState(ctx: *anyopaque, term: u64, voted_for: u32, lost_log: bool, vouch: *const hard_state_mod.Vouch) bool {
        const self: *SimDisk = @ptrCast(@alignCast(ctx));
        self.term = term;
        self.voted_for = voted_for;
        self.lost_log = lost_log;
        self.vouch = vouch.*;
        return true;
    }

    /// Everything the log holds is on disk: a config entry is made durable
    /// before it takes effect, in either durability mode.
    fn flushLog(ctx: *anyopaque) bool {
        const self: *SimDisk = @ptrCast(@alignCast(ctx));
        self.flush();
        return true;
    }

    fn flush(self: *SimDisk) void {
        // Nothing buffered seals nothing, so stamps nothing.
        if (self.durable_len == self.entries.items.len) return;
        self.durable_len = self.entries.items.len;
        self.segments.append(self.allocator, .{ .last = self.entries.items.len, .stamp = self.commit_index.* }) catch @panic("sim disk OOM");
    }

    /// The disk is gone: log and hard state alike, as a replaced volume.
    fn wipe(self: *SimDisk) void {
        for (self.entries.items) |e| self.allocator.free(e.payload);
        self.entries.clearRetainingCapacity();
        self.dropSnapshotsPast(0);
        self.durable_len = 0;
        self.segments.clearRetainingCapacity();
        self.last_flush = 0;
        self.term = 0;
        self.voted_for = 0;
        self.lost_log = false;
    }

    fn crash(self: *SimDisk) void {
        // Reads in flight lived in the process.
        self.forgetWaits();
        var i = self.entries.items.len;
        while (i > self.durable_len) : (i -= 1) {
            self.allocator.free(self.entries.items[i - 1].payload);
        }
        self.entries.shrinkRetainingCapacity(self.durable_len);
        if (!plant.is(.snapshot_before_durable)) self.dropSnapshotsPast(self.durable_len);
    }
};

// ═══════════════════════════════════════════════════════════════════════════════
// SimNode
// ═══════════════════════════════════════════════════════════════════════════════

const SimNode = struct {
    id: NodeId,
    up: bool,
    raft: RaftNode,
    replica: Replica,
    /// The simulator, for the replica's `Io`. Set at the start of every
    /// tick: `Simulator.init` returns by value, so an address taken there
    /// would not survive the move.
    sim: *Simulator = undefined,
    disk: SimDisk,
    /// Highest term this node has ever held — restarting below it is the
    /// term-monotonicity violation (fires only for a node without a
    /// hard-state sink: volatile mode).
    max_term_seen: u64,
    /// Its disk was wiped while down: it restarts as a lost-log node.
    wiped: bool = false,
    /// Diverged where no config could spare it: left as it is.
    beyond_tolerance: bool = false,
    /// Vouches its earlier lives took.
    vouches_before_restart: u64 = 0,
    /// Only its hard state was lost: it restarts with its log, and must
    /// confirm the term before it votes.
    lost_hard_state: bool = false,
    /// A lost-log node the convergence phase waits on to finish its guard.
    guard_watched: bool = false,
    /// Its clock runs at 1 + this / 1e6 of the simulation's.
    clock_rate_ppm: i32 = 0,
    /// Its wall clock's error, and the wall clock its Raft node reads,
    /// set each tick.
    wall_offset_ms: i64 = 0,
    wall_ns: u64 = 0,
    /// The last config this node applied, for `config_safety`.
    applied_config: membership.Config = .{},
    /// The entry it halted at, 0 for none: it applies nothing from it on.
    halted_at: u64 = 0,
    /// It took the committed repair that skips the group's halt, and
    /// passes over that entry.
    skipped: bool = false,
    /// The tick it applied each index at (index i at [i - 1]), for judging
    /// whether a crash could have erased what it applied.
    applied_ticks: std.ArrayListUnmanaged(u64) = .empty,
    learned: Learned = .{},
    /// The toy family it applies, and the index it last applied it at.
    counter: families.Counter = .{},
    /// The server's KV machine on this replica's own store.
    kv: families.Kv,
    /// The server's actions machine, likewise.
    actions: families.Actions,
    /// The term this node last proposed action entries in, and when it
    /// first did: a leader's expire duty waits out a grace from then.
    actions_term: u64 = 0,
    actions_term_since_ns: u64 = 0,
    /// The server's queue machine, likewise, and its duty's term.
    queues: families.Queues,
    /// The server's processing machine's jobs, on a store of their own.
    jobs: families.Jobs,
    /// The server's workflow definitions machine, likewise.
    wf_defs: workflow_defs_family.WorkflowDefs,
    /// The server's workflow runs machine, on the definitions' store.
    wf_runs: workflow_runs_family.WorkflowRuns,
    queues_term: u64 = 0,
    queues_term_since_ns: u64 = 0,
    /// The server's group machine and stream projection, on the queues'
    /// store as a shard keeps them, and its leader's term.
    groups: group_family.ConsumerGroups,
    groups_term: u64 = 0,
    groups_term_since_ns: u64 = 0,
    /// Shard 0's namespace handler, on this replica's own table.
    ns: families.Namespaces,
    /// Shard 0's access rows.
    access: families.Access,
    /// Its leader's walk of that table for the quota parts to bind, as a
    /// shard's leader walks its own. Leader memory: none after a restart.
    quota_walk: quota_walk_mod.Walk = .{},
    /// It applies nothing before this tick (`apply_lag_permille`).
    apply_paused_until: u64 = 0,
    families_index: u64 = 0,
    /// Its apply rewound without a restart, so the family holds entries
    /// the log no longer does and cannot roll them back: the checker
    /// leaves it out until it restarts.
    families_stale: bool = false,
    /// A hash over every entry it applied in this life, in order: two
    /// replicas' states are compared only after the same history.
    history: u64 = 0,
    /// The highest index it applied before its last restart; applying one
    /// at or below it rebuilds state, above it is live.
    replay_through: u64 = 0,
};

// ═══════════════════════════════════════════════════════════════════════════════
// SimIo — the replica's clock, links, disk and host
// ═══════════════════════════════════════════════════════════════════════════════

const Replica = replica_mod.Replica(SimIo);

const SimIo = struct {
    fn of(r: *Replica) *SimNode {
        return @alignCast(@fieldParentPtr("replica", r));
    }

    pub fn nowMs(r: *Replica) u64 {
        const node = of(r);
        return node.sim.nodeNow(node);
    }

    pub fn networked(_: *Replica) bool {
        return true;
    }

    pub fn send(r: *Replica, peer: u32, msg_type: transport.MsgType, group: u32, payload: []const u8) bool {
        _ = group;
        const node = of(r);
        const sim = node.sim;
        sim.net.send(&sim.prng, &sim.scenario, sim.now, node.id, @intCast(peer), msg_type, payload) catch @panic("sim OOM");
        return true;
    }

    pub fn durableCommits(r: *Replica) bool {
        return of(r).sim.scenario.durability == .sync;
    }

    /// Asked only when commits are durable: the batch is on disk before the
    /// ack, as the shard's segment flush makes it. Async mode flushes on
    /// its interval alone (`syncStableStorage`), as production's does.
    pub fn flushForAck(r: *Replica) bool {
        of(r).disk.flush();
        return true;
    }

    /// The simulator's disk never stalls its flushes, so the async-flush write
    /// bound is never crossed here: the follower-ack-withhold path stays inert,
    /// and the safety phase still proves the surrounding refactor is sound.
    /// Exercising the withhold needs a sim disk-stall fault (would reshuffle the
    /// PRNG stream and the pins), tracked separately.
    pub fn asyncAckBlocked(_: *Replica) bool {
        return false;
    }

    /// The network takes any member's frames; the replica's own guard
    /// decides whom it hears.
    pub fn setVoters(_: *Replica, _: []const u32) void {}

    pub const Host = struct {
        pub fn raftNode(r: *Replica) *RaftNode {
            return &of(r).raft;
        }

        /// Removal here drops a member without a tombstone, so no node is
        /// ever told it was removed.
        pub fn isRemoved(_: *Replica) bool {
            return false;
        }

        pub fn checkRemoved(_: *Replica, _: u64) bool {
            return false;
        }

        pub fn tickMembership(r: *Replica, _: u64) void {
            const node = of(r);
            if (node.raft.role != .leader) return;
            node.sim.writeConfig(node);
            node.sim.changeMembership(node);
        }

        pub fn applyCommitted(r: *Replica) bool {
            const node = of(r);
            node.sim.applyCommitted(node);
            return true;
        }

        /// The simulator applies through its own disk model and does not yet
        /// model a blocked read.
        pub fn readBlocked(_: *Replica) bool {
            return false;
        }

        /// The simulator does not yet model an async_flush disk-staging gap.
        pub fn gapHolding(_: *Replica) bool {
            return false;
        }

        pub fn clearRemovalNotices(_: *Replica) void {}

        pub fn strangerFrame(r: *Replica, _: RaftFrame) void {
            of(r).sim.stranger_frames += 1;
        }

        // The simulator routes no client write through a replica, so no
        // replica forwards one to refuse: a no-op keeps the sim unchanged.
        pub fn refuseReplicaForward(_: *Replica, _: RaftFrame) void {}

        // The simulator sends none of these: joiners are added by the
        // leader, and clients propose on the leader directly.
        pub fn handleJoinRequest(r: *Replica, _: u32) void {
            of(r).sim.unexpected_frames += 1;
        }

        pub fn takeRemovedNotice(r: *Replica, _: RaftFrame) void {
            of(r).sim.unexpected_frames += 1;
        }

        pub fn runForwardedWrite(r: *Replica, _: RaftFrame) void {
            of(r).sim.unexpected_frames += 1;
        }

        pub fn takeForwardReply(r: *Replica, _: RaftFrame) void {
            of(r).sim.unexpected_frames += 1;
        }

        // Memory figures are advertised by the shard, which the simulator
        // doesn't run.
        pub fn takeNodeMem(r: *Replica, _: RaftFrame) void {
            of(r).sim.unexpected_frames += 1;
        }

        /// As the shard: lead nothing. A diverged node is a finding unless
        /// an async-mode crash could have erased what it applied; then it
        /// is repaired as its operator would (`repairDiverged`).
        pub fn stopTakingPart(r: *Replica, message: []const u8) void {
            const node = of(r);
            if (node.raft.role == .leader) {
                node.raft.role = .follower;
                node.raft.leader_id = 0;
            }
            stoppedLeading(r, message);
            if (node.replica.diverged) node.sim.onDiverged(node);
        }

        pub fn stoppedLeading(r: *Replica, _: []const u8) void {
            of(r).sim.steps_down += 1;
            if (of(r).sim.options.family_mutant != .ns_keeps_alloc) of(r).ns.handler.stoppedLeading();
        }
    };
};

// ═══════════════════════════════════════════════════════════════════════════════
// Checker
// ═══════════════════════════════════════════════════════════════════════════════

const Canon = struct { term: u64, hash: u64, op_id: ?u64, recorded_at: u64 };
/// The server machines' families compared: KV's, then actions', then
/// queues', groups', then the namespaces.
const SAMPLED = families.Kv.FAMILIES.len + families.Actions.FAMILIES.len + families.Queues.FAMILIES.len + group_family.SUMS + families.Jobs.FAMILIES.len + workflow_defs_family.WorkflowDefs.FAMILIES.len + workflow_runs_family.WorkflowRuns.FAMILIES.len + families.Access.FAMILIES.len + 1;
const Sums = [SAMPLED]u64;
const StateCanon = struct { history: u64, checksum: u64, rebuilt: bool, sums: ?Sums, pool: u64 = 0 };

/// The machines' families are compared at every index this divides: a
/// checksum walks a whole family, so one at every index would cost the
/// run's square. The indices are the same on every replica.
const SAMPLE_EVERY = 16;
/// Entries a node reads to apply are copied into a buffer this large at
/// least: a channel's inbound entry outgrows a workload payload.
const APPLY_BUF_FLOOR = workflow_runs_family.LARGE_ENTRY;
/// A ring that takes a workflow's largest starts among the rest.
const LARGE_RING = 4 * std.math.ceilPowerOfTwoAssert(usize, workflow_runs_family.LARGE_ENTRY);

const FAMILY_NAMES = blk: {
    const names = [_][]const u8{ "kv.value", "kv.history", "kv.ns_counts" } ++ families.Actions.NAMES ++ families.Queues.NAMES ++ group_family.NAMES ++ families.Jobs.NAMES ++ workflow_defs_family.WorkflowDefs.FAMILY_NAMES ++ workflow_runs_family.WorkflowRuns.FAMILY_NAMES ++ families.Access.NAMES ++ [_][]const u8{"namespaces"};
    break :blk @as([SAMPLED][]const u8, names);
};

/// What a checksum mismatch names, by family.
const MISMATCH = blk: {
    var out: [SAMPLED][2][]const u8 = undefined;
    for (FAMILY_NAMES, &out) |name, *m| m.* = .{
        "two replicas hold different " ++ name ++ " after the same history",
        "a replica rebuilt by replay holds other " ++ name ++ " than one that applied live",
    };
    break :blk out;
};

/// The same, for what a snapshot loaded against the log replayed to it.
const LOADED_OTHER = blk: {
    var out: [SAMPLED][]const u8 = undefined;
    for (FAMILY_NAMES, &out) |name, *m| m.* = "a snapshot loaded other " ++ name ++ " than replaying the log to it builds";
    break :blk out;
};

/// When a node first saw each index committed (index i at `ticks[i - 1]`):
/// its apply can come later, while it is paused.
const Learned = struct {
    ticks: std.ArrayListUnmanaged(u64) = .empty,
    through: u64 = 0,
    /// Raft's `committed_conflicts` at the last `note`.
    seen_conflicts: u64 = 0,

    /// Brings the ticks up to `commit_index` as of `now`. An async rewind
    /// lowers commit and raises it again in one append, so commit alone
    /// never shows it: the indices from its cut are learned again.
    fn note(self: *Learned, allocator: Allocator, commit_index: u64, committed_conflicts: u64, conflict_index: u64, now: u64) Allocator.Error!void {
        if (committed_conflicts != self.seen_conflicts) {
            self.seen_conflicts = committed_conflicts;
            if (committed_conflicts > 0) self.through = @min(self.through, conflict_index - 1);
        }
        self.through = @min(self.through, commit_index);
        while (self.through < commit_index) : (self.through += 1) {
            if (self.ticks.items.len <= self.through) try self.ticks.append(allocator, 0);
            self.ticks.items[self.through] = now;
        }
    }
};

/// What leaders did with the workload's namespace creates at submit.
const NsSubmits = struct {
    proposed: u64 = 0,
    /// Refused while the leader applied an earlier term's entries.
    catching_up: u64 = 0,
    /// Refused at its principal's limit.
    at_limit: u64 = 0,
    refused: u64 = 0,
    /// Not offered: the leader's families went stale in an apply rewind,
    /// so its handler holds less than it applied. Production rebuilds the
    /// shard instead.
    stale_host: u64 = 0,
};

const Checker = struct {
    allocator: Allocator,
    /// Leader completeness assumes committed entries survive on a quorum.
    /// Under async_flush a crashed quorum legally loses its unflushed
    /// suffix (the mode's documented contract, the same grace the final
    /// durability check gets). Asserted until the first async-mode crash
    /// makes erasure possible; sync mode asserts it throughout.
    check_completeness: bool = true,
    /// Under async_flush a cluster-wide crash inside the flush window can
    /// legally erase applied history, and a newer term rewrites those
    /// indices — cross-term canonical immutability doesn't hold. What
    /// always holds is same-term immutability: one leader wrote that
    /// index exactly once. Sync mode asserts full immutability, and even
    /// async mode only permits a rewrite when a crash actually happened
    /// after the canonical entry was recorded — without one, nothing
    /// could have legally erased it. A legal rewrite can carry an OLDER
    /// term, not just a newer one: when the newer quorum loses its
    /// unflushed entries, a survivor's older flushed suffix can win the
    /// next election and be re-committed at the same indices.
    allow_cross_term_rewrite: bool = false,
    /// The longest an ack is in flight: the network's largest delay.
    ack_flight_ms: u64 = 0,
    /// canonical[i] is the first-applied (term, payload-hash) at index i+1.
    /// First applier sets it; every later applier must match. A mismatch
    /// is a violation whichever side is "right" — two nodes applied
    /// different entries at one index.
    canonical: std.ArrayListUnmanaged(?Canon) = .empty,
    /// term → leader for election safety, checked on the become-leader
    /// event (a per-tick sweep misses a leader elected and deposed within
    /// one tick's message processing).
    leaders: std.AutoHashMapUnmanaged(u64, NodeId) = .empty,
    violations: std.ArrayListUnmanaged(Violation) = .empty,
    /// states[i] is the first family state recorded after index i+1, with
    /// the history that led to it.
    states: std.ArrayListUnmanaged(?StateCanon) = .empty,
    /// States compared after the same history, and how many of those set
    /// a rebuilt replica against a live one.
    state_checks: u64 = 0,
    rebuilt_checks: u64 = 0,
    /// Of those, the ones that compared KV's families too.
    family_checks: u64 = 0,

    fn deinit(self: *Checker) void {
        self.canonical.deinit(self.allocator);
        self.states.deinit(self.allocator);
        self.leaders.deinit(self.allocator);
        self.violations.deinit(self.allocator);
    }

    fn fail(self: *Checker, v: Violation) void {
        self.violations.append(self.allocator, v) catch @panic("checker OOM");
    }

    fn onLeader(self: *Checker, node: *const SimNode, tick: u64) void {
        const term = node.raft.current_term;
        const prev = self.leaders.get(term);
        if (prev) |p| {
            if (p != node.id) self.fail(.{
                .invariant = .election_safety,
                .node = node.id,
                .index = term,
                .tick = tick,
                .detail = "second leader elected in the same term",
            });
        } else {
            self.leaders.put(self.allocator, term, node.id) catch @panic("checker OOM");
        }
        // Leader completeness: the new leader's log must contain every
        // canonically committed entry, at the committed term.
        if (!self.check_completeness) return;
        for (self.canonical.items, 1..) |maybe, idx| {
            const canon = maybe orelse continue;
            const t = node.raft.log.entryTerm(idx) orelse {
                self.fail(.{
                    .invariant = .leader_completeness,
                    .node = node.id,
                    .index = idx,
                    .tick = tick,
                    .detail = "new leader's log is missing a committed entry",
                });
                continue;
            };
            if (t != canon.term) self.fail(.{
                .invariant = .leader_completeness,
                .node = node.id,
                .index = idx,
                .tick = tick,
                .detail = "new leader holds a different term at a committed index",
            });
        }
    }

    fn onState(self: *Checker, node: NodeId, idx: u64, history: u64, checksum: u64, sums: ?Sums, pool: u64, rebuilt: bool, tick: u64) void {
        while (self.states.items.len < idx) self.states.append(self.allocator, null) catch @panic("checker OOM");
        const slot = &self.states.items[idx - 1];
        const here: StateCanon = .{ .history = history, .checksum = checksum, .rebuilt = rebuilt, .sums = sums, .pool = pool };
        const canon = slot.* orelse {
            slot.* = here;
            return;
        };
        // Another history reached this index: async mode can erase applied
        // history, and the log's own checks judge whether it was legal.
        // States after it are compared from here on.
        if (canon.history != history) {
            slot.* = here;
            return;
        }
        self.state_checks += 1;
        if (canon.rebuilt != rebuilt) self.rebuilt_checks += 1;
        var contents_match = canon.sums != null and sums != null;
        if (canon.sums != null and sums != null) {
            self.family_checks += 1;
            for (canon.sums.?, sums.?, MISMATCH) |want, got, why| {
                if (want != got) contents_match = false;
                if (want != got) self.fail(.{
                    .invariant = .state_checksum,
                    .node = node,
                    .index = idx,
                    .tick = tick,
                    .detail = why[@intFromBool(canon.rebuilt != rebuilt)],
                });
            }
        }
        if (canon.checksum != checksum) return self.fail(.{
            .invariant = .state_checksum,
            .node = node,
            .index = idx,
            .tick = tick,
            .detail = if (canon.rebuilt != rebuilt)
                "a replica rebuilt by replay holds other state than one that applied the same history live"
            else
                "two replicas hold different state after applying the same history",
        });
        // Only where both replicas' families are known to hold the same:
        // a divergence in them is `state_checksum`'s, and pool use differing
        // too is its symptom. Here it means the counters drifted alone.
        if (contents_match and canon.pool != pool) self.fail(.{
            .invariant = .pool_use_recount,
            .node = node,
            .index = idx,
            .tick = tick,
            .detail = if (canon.rebuilt != rebuilt)
                "a replica rebuilt by replay shows other pool use than one that applied the same history live, its families the same"
            else
                "two replicas show different pool use after the same history, their families the same",
        });
    }

    /// Like `onState` for the machines' families alone, at an index
    /// sampling passed over: the first node there records them, later ones
    /// compare.
    fn onFinalSums(self: *Checker, node: NodeId, idx: u64, history: u64, sums: Sums, rebuilt: bool, tick: u64) void {
        if (idx > self.states.items.len) return;
        const slot = &(self.states.items[idx - 1] orelse return);
        if (slot.history != history) return;
        const want = slot.sums orelse {
            slot.sums = sums;
            slot.rebuilt = rebuilt;
            return;
        };
        self.family_checks += 1;
        for (want, sums, MISMATCH) |w, got, why| {
            if (w != got) self.fail(.{
                .invariant = .state_checksum,
                .node = node,
                .index = idx,
                .tick = tick,
                .detail = why[@intFromBool(slot.rebuilt != rebuilt)],
            });
        }
    }

    fn onApply(
        self: *Checker,
        workload: *const Workload,
        node: NodeId,
        idx: u64,
        term: u64,
        entry_type: u8,
        payload: []const u8,
        is_op: bool,
        tick: u64,
        /// When this node first saw the entry committed: an apply paused
        /// past a crash still learned it before.
        learned_at: u64,
        latest_crash: u64,
    ) void {
        const hash = std.hash.Wyhash.hash(HASH_SEED, payload);
        const op_id = if (is_op) workload.opIdAt(term, idx, entry_type, payload) else null;
        while (self.canonical.items.len < idx) {
            self.canonical.append(self.allocator, null) catch @panic("checker OOM");
        }
        if (self.canonical.items[idx - 1]) |canon| {
            if (canon.term == term and canon.hash != hash) {
                self.fail(.{
                    .invariant = .state_machine_safety,
                    .node = node,
                    .index = idx,
                    .tick = tick,
                    .detail = "two different entries applied at one index in the same term",
                });
            } else if (canon.term != term) {
                // An ack can be on the wire when its sender crashes: the
                // leader commits on it, and applies, up to one delivery
                // after the crash that erased it.
                const erasable = self.allow_cross_term_rewrite and latest_crash + self.ack_flight_ms >= canon.recorded_at;
                if (erasable) {
                    // History at this index was legally erased; whatever
                    // is now being applied is the surviving version.
                    self.canonical.items[idx - 1] = .{ .term = term, .hash = hash, .op_id = op_id, .recorded_at = learned_at };
                } else {
                    self.fail(.{
                        .invariant = .state_machine_safety,
                        .node = node,
                        .index = idx,
                        .tick = tick,
                        .detail = "applied entry differs from the canonical entry at this index",
                    });
                }
            }
        } else {
            self.canonical.items[idx - 1] = .{ .term = term, .hash = hash, .op_id = op_id, .recorded_at = learned_at };
        }
        // Applied-entry integrity: a workload payload must hash to what
        // the oracle recorded when it was synthesized, or for an action op
        // when its leader made it. An action op is found by where it was
        // proposed, so one never acked is checked only if its entry is the
        // one that applied there; the durability check holds acked ones.
        if (op_id) |id| {
            if (id >= workload.ops.items.len or workload.ops.items[id].payload_hash != hash) {
                self.fail(.{
                    .invariant = .applied_integrity,
                    .node = node,
                    .index = idx,
                    .tick = tick,
                    .detail = "applied payload does not match its synthesized content",
                });
            }
        }
    }
};

// ═══════════════════════════════════════════════════════════════════════════════
// Simulator
// ═══════════════════════════════════════════════════════════════════════════════

pub const Options = struct {
    /// Give nodes no hard-state sink: what a node with no data dir does.
    /// Every restart then re-enters term 0 — the double-vote hazard the
    /// sink exists to close, kept here as the demonstrator of its absence.
    volatile_hard_state: bool = false,
    /// Restart wiped nodes without the lost-log guard: the demonstrator
    /// of what the guard prevents.
    no_lost_log_guard: bool = false,
    /// The guard without its boot wait: the demonstrator of the split vote
    /// the wait prevents.
    no_lost_log_wait: bool = false,
    /// A bug planted in the toy family's apply or checksum: the
    /// demonstrator of what `state_checksum` catches.
    family_mutant: families.Mutant = .none,
    /// Print per-phase progress.
    verbose: bool = false,
    /// Fail `message_storm` past this many delivered messages; 0 for no limit.
    max_delivered: u64 = 0,
    /// Emit `progress tick=N` every N ticks (0 = never) — a swarm parent
    /// uses the last such line to tell a slow child from a hung one.
    progress_every: u64 = 0,
};

pub const Summary = struct {
    seed: u64,
    ok: bool,
    ticks: u64,
    ops_submitted: u64,
    ops_acked: u64,
    ops_lost: u64,
    max_committed: u64,
    elections_won: u64,
    crashes: u64,
    restarts: u64,
    /// Of those, the ones that came up with commit past 0: a watermark
    /// survived.
    warm_restarts: u64,
    /// Crashes that also lost the disk, or its hard state.
    wipes: u64,
    /// Guarded nodes the convergence phase waited on to finish.
    guards_watched: u64,
    messages_delivered: u64,
    messages_dropped: u64,
    apply_stalls: u64,
    /// Replication batches read from below the leaders' rings.
    catch_up_reads: u64,
    /// Reads below the ring that answered pending and were handed back done.
    pending_reads: u64 = 0,
    /// Diverged nodes wiped and rejoined (async mode, after a crash).
    divergences: u64,
    /// Diverged nodes no config could spare, left diverged; a run with one
    /// is excused from converging.
    divergences_beyond_tolerance: u64,
    /// Committed configs taken on a member's word by a node that had
    /// missed them.
    vouches_taken: u64,
    /// Wyhash over the canonical history — two runs of one seed must agree.
    canonical_hash: u64,
    /// Family states compared after the same history; of those, a
    /// replica rebuilt by replay against one that applied live.
    state_checks: u64,
    rebuilt_checks: u64,
    family_checks: u64,
    /// What KV's machine did with the run's entries, each counted once.
    kv: families.Kv.Counts,
    /// And the actions machine.
    actions: families.Actions.Counts,
    /// And the queue machine.
    queues: families.Queues.Counts,
    /// And the group machine.
    groups: group_family.ConsumerGroups.Counts,
    /// And the processing machine's jobs.
    jobs: families.Jobs.Counts,
    /// And the workflow definitions machine.
    wf_defs: workflow_defs_family.WorkflowDefs.Counts,
    /// And the workflow runs machine.
    wf_runs: workflow_runs_family.WorkflowRuns.Counts,
    /// How far KV batches went past the nodes' own limits.
    txn: families.TxnCounts,
    /// What the workload's namespace creates came to: at submit, and at
    /// apply, each counted once.
    ns_submits: NsSubmits,
    ns_stale_from_ready: u64,
    ns: families.Namespaces.Counts,
    access: families.Access.Counts,
    violation_count: usize,
};

/// Machines a driver of several simulators adds to each (channels, between
/// groups): it says which entry types it owns, takes each one a node
/// applies, live or in replay, and starts over when a node restarts.
pub const Extension = struct {
    ctx: *anyopaque,
    owns: *const fn (entry_type: u8) bool,
    apply: *const fn (ctx: *anyopaque, node: NodeId, e: *const entry_mod.Entry) void,
    reset: *const fn (ctx: *anyopaque, node: NodeId) void,
    /// What its entries apply to on `node`: snapshotted with the node's own.
    store: *const fn (ctx: *anyopaque, node: NodeId) *store_mod.Store,
};

pub const Simulator = struct {
    allocator: Allocator,
    extension: ?Extension = null,
    /// How far ahead of the tick this simulator's flush clock runs: 0 alone,
    /// and each group its own on one node.
    flush_phase_ms: u64 = 0,
    /// Under `async_flush`, nothing is flushed before this tick: a disk that
    /// stopped flushing.
    flush_stalled_until: u64 = 0,
    /// No crash before this tick. A stalled disk's acked writes would
    /// outgrow the one flush interval an async crash may lose; production
    /// refuses writes it can't flush instead, which this doesn't model.
    no_crash_before: u64 = 0,
    scenario: Scenario,
    options: Options,
    prng: PRNG,
    /// Clock skew and steps draw from their own stream, so a scenario
    /// without skew replays as it did before skew existed.
    clock_prng: PRNG,
    /// The outsider's choices draw from their own stream, so every other
    /// slice replays as it did before the outsider existed.
    outsider_prng: PRNG,
    /// Frames the outsider sent, by kind: votes, appends, term checks.
    outsider_sent: [3]u64 = @splat(0),
    nodes: []SimNode,
    net: SimNetwork,
    workload: Workload,
    checker: Checker,
    now: u64,
    phase: enum { safety, convergence },
    core: [MAX_NODES]bool,
    pending_ops: std.ArrayListUnmanaged(u64),
    acked_at: std.AutoHashMapUnmanaged(u64, u64),
    /// Every crash tick, in order — the async_flush durability grace must
    /// ask "did any crash land inside this op's flush window", not
    /// "did the last crash".
    crash_ticks: std.ArrayListUnmanaged(u64),
    /// The erasability gate for cross-term canonical rewrites: a rewrite
    /// is legal only if some crash happened after the entry was recorded.
    latest_crash_at: u64,
    /// Wall-clock at init, for progress lines only.
    started_ms: i64,
    /// Highest log index of any acked op — the convergence target.
    /// Tracked incrementally; recomputing it from all ops every tick is
    /// O(ops x ticks) and dominates the whole run.
    max_acked_index: u64,
    /// Where the first node halted, which every other must match.
    halt: ?struct { index: u64, term: u64, hash: u64 } = null,
    /// Where the leader put the repair that skips the halt (`repair_halt`),
    /// 0 until it does.
    repair_at: u64 = 0,
    // Scratch, allocated once.
    apply_buf: []u8,
    delivery: std.ArrayListUnmanaged(Message),

    crashes: u64 = 0,
    restarts: u64 = 0,
    warm_restarts: u64 = 0,
    wipes: u64 = 0,
    /// KV entries by outcome, counted at the first apply of each index.
    kv_counts: families.Kv.Counts = .{},
    txn_counts: families.TxnCounts = .{},
    /// Action entries likewise.
    action_counts: families.Actions.Counts = .{},
    queue_counts: families.Queues.Counts = .{},
    group_counts: group_family.ConsumerGroups.Counts = .{},
    job_counts: families.Jobs.Counts = .{},
    wf_def_counts: workflow_defs_family.WorkflowDefs.Counts = .{},
    wf_run_counts: workflow_runs_family.WorkflowRuns.Counts = .{},
    /// Action entries draw from their own stream, so a scenario without
    /// them replays as it did before they existed.
    action_prng: PRNG,
    action_buf: []u8,
    /// A run's completion carries its history, past a workload payload.
    runs_buf: []u8,
    /// Namespace creates by outcome at apply, counted the same way, and
    /// what their leaders did with them at submit.
    ns_counts: families.Namespaces.Counts = .{},
    ns_submits: NsSubmits = .{},
    /// Access entries at apply, each counted once: keyed by index and
    /// payload, as an index can hold another entry after a new term.
    access_counts: families.Access.Counts = .{},
    access_seen: std.AutoHashMapUnmanaged(u64, void) = .empty,
    /// Acked ops not in canonical history once a violation had stopped the
    /// run: how many, and the first.
    durability_after_stop: ?struct { count: u64, term: u64, index: u64 } = null,
    /// Of the stale-id refusals, those whose leader said it was ready.
    ns_stale_from_ready: u64 = 0,
    /// Whether the leader that proposed each create op said it was ready
    /// (`leaderReady`). Keyed by op: under volatile hard state two leaders
    /// can share a term, and so a (term, index).
    ns_ready: std.AutoHashMapUnmanaged(u64, bool) = .empty,
    /// Each create entry (index, payload hash) counted and checked once.
    /// By entry, not index: a create in history rewritten after an async
    /// loss is another entry at the same index, and is checked too.
    ns_seen: std.AutoHashMapUnmanaged([2]u64, void) = .empty,
    /// Apply pauses draw from their own stream, so a scenario without them
    /// replays as it did before they existed.
    lag_prng: PRNG,
    /// Which entries a node snapshots at, and which restarts start from one:
    /// a stream of their own, as above.
    snapshot_prng: PRNG,
    snapshots_taken: u64 = 0,
    /// Restarts that started from a snapshot, and of those, the ones whose
    /// log ended there.
    snapshot_boots: u64 = 0,
    snapshot_boots_at_end: u64 = 0,
    config_written: bool = false,
    /// What was acked when convergence began: every member must apply it.
    /// The probes acked after are the leader's to commit; the final
    /// durability check holds every acked op either way.
    convergence_target: u64 = 0,
    elections_won: u64 = 0,
    apply_stalls: u64 = 0,
    /// Client writes the sim did not propose because the target leader was
    /// still applying earlier terms (not leaderReady) — the LEADER_NOT_READY
    /// refusal production answers. Modelled so the sim never commits a write
    /// production would have refused.
    leader_not_ready_refused: u64 = 0,
    /// Quota alters and binds proposed (`submitQuotaOp`).
    quota_alters: u64 = 0,
    quota_binds: u64 = 0,
    /// Frames from a node outside the receiver's membership, dropped.
    stranger_frames: u64 = 0,
    /// Join, removal and forward frames, which nothing here sends.
    unexpected_frames: u64 = 0,
    steps_down: u64 = 0,
    divergences: u64 = 0,
    divergences_beyond_tolerance: u64 = 0,

    const RAFT_GROUP: u32 = 1;

    pub fn init(allocator: Allocator, scenario: Scenario, options: Options) !Simulator {
        std.debug.assert(scenario.node_count >= 1 and scenario.node_count <= MAX_NODES);
        std.debug.assert(scenario.outsider_permille == 0 or scenario.node_count < MAX_NODES);
        var self = Simulator{
            .allocator = allocator,
            .scenario = scenario,
            .options = options,
            .prng = PRNG.init(scenario.seed ^ 0x51D0_2A7E),
            .clock_prng = PRNG.init(scenario.seed ^ 0xC10C_5EED),
            .outsider_prng = PRNG.init(scenario.seed ^ 0x0075_1DE7),
            .action_prng = PRNG.init(scenario.seed ^ 0x00AC_7105),
            .action_buf = try allocator.alloc(u8, @as(usize, scenario.payload_max)),
            .runs_buf = try allocator.alloc(u8, 2 * workflow_runs_family.LARGE_ENTRY),
            .lag_prng = PRNG.init(scenario.seed ^ 0x1A6_1A6),
            .snapshot_prng = PRNG.init(scenario.seed ^ 0x5_4A95_4077),
            .nodes = try allocator.alloc(SimNode, scenario.node_count),
            .net = SimNetwork.init(allocator),
            .workload = try Workload.init(allocator, &scenario),
            .checker = .{
                .allocator = allocator,
                .allow_cross_term_rewrite = scenario.durability == .async_flush,
                .ack_flight_ms = scenario.msg_delay_max_ms,
            },
            .now = 0,
            .phase = .safety,
            .core = @splat(false),
            .pending_ops = .empty,
            .acked_at = .empty,
            .crash_ticks = .empty,
            .latest_crash_at = 0,
            .started_ms = stdx.time.milliTimestamp(),
            .max_acked_index = 0,
            // Room for the largest workload payload, or a group's inbound
            // entry of up to 64 small channel messages.
            .apply_buf = try allocator.alloc(u8, @max(@as(usize, scenario.payload_max), APPLY_BUF_FLOOR) + 64),
            .delivery = .empty,
        };
        for (self.nodes, 0..) |*node, i| {
            const id: NodeId = @intCast(i + 1);
            node.* = .{
                .id = id,
                .up = true,
                .raft = try RaftNode.init(allocator, id, RAFT_GROUP, scenario.log_capacity, self.raftConfig()),
                .replica = try newReplica(allocator, &scenario),
                .disk = .{ .allocator = allocator },
                .max_term_seen = 0,
                .kv = families.Kv.init(allocator),
                .actions = families.Actions.init(allocator),
                .queues = families.Queues.init(allocator),
                .jobs = families.Jobs.init(allocator),
                .wf_defs = workflow_defs_family.WorkflowDefs.init(allocator),
                .wf_runs = workflow_runs_family.WorkflowRuns.init(allocator),
                .groups = group_family.ConsumerGroups.init(allocator),
                .ns = families.Namespaces.init(allocator),
                .access = families.Access.init(allocator),
            };
            node.groups.config_percent = scenario.stream_config_percent;
            node.wf_runs.bulk_percent = scenario.bulk_delete_percent;
            node.actions.bulk_percent = scenario.bulk_delete_percent;
            // Drawn only with drift on, so a run without it replays as before.
            if (scenario.clock_drift_ppm > 0) {
                const d: i32 = @intCast(scenario.clock_drift_ppm);
                node.clock_rate_ppm = self.prng.random().intRangeAtMost(i32, -d, d);
            }
            if (scenario.clock_skew_ms > 0) {
                const k: i64 = scenario.clock_skew_ms;
                node.wall_offset_ms = self.clock_prng.random().intRangeAtMost(i64, -k, k);
            }
            attachHost(node);
            for (self.nodes, 0..) |_, j| {
                if (i != j) node.raft.addPeer(@intCast(j + 1));
            }
            self.commitAllMembers(node);
        }
        // Hooks attach after (empty) replay, mirroring production wiring.
        for (self.nodes) |*node| self.attachDisk(node);
        if (scenario.memory_share > 0) {
            memory_gate.enable(allocator);
            for (self.nodes) |*node| bindShare(node, scenario.memory_share);
        }
        self.setWallClocks();
        return self;
    }

    pub fn deinit(self: *Simulator) void {
        for (self.nodes) |*node| {
            node.raft.deinit();
            node.disk.deinit();
            node.applied_ticks.deinit(self.allocator);
            node.learned.ticks.deinit(self.allocator);
            node.counter.deinit(self.allocator);
            node.kv.deinit();
            node.actions.deinit();
            node.queues.deinit();
            node.jobs.deinit();
            node.wf_defs.deinit();
            node.wf_runs.deinit();
            node.groups.deinit();
            node.ns.deinit();
            node.access.deinit();
            self.allocator.free(node.replica.rpc_entries);
            self.allocator.free(node.replica.rpc_arena);
            self.allocator.free(node.replica.rpc_out);
        }
        self.allocator.free(self.nodes);
        self.net.deinit();
        self.workload.deinit();
        self.checker.deinit();
        self.pending_ops.deinit(self.allocator);
        self.acked_at.deinit(self.allocator);
        self.crash_ticks.deinit(self.allocator);
        self.ns_ready.deinit(self.allocator);
        self.ns_seen.deinit(self.allocator);
        self.access_seen.deinit(self.allocator);
        self.allocator.free(self.apply_buf);
        self.allocator.free(self.action_buf);
        self.allocator.free(self.runs_buf);
        for (self.delivery.items) |*m| self.net.release(m);
        self.delivery.deinit(self.allocator);
    }

    /// The node owns its election timer and its jitter; the seed comes
    /// from the run PRNG so a seed replays exactly and identical-log
    /// candidates do not time out in lockstep.
    fn raftConfig(self: *Simulator) raft_node.Config {
        return .{
            .election_timeout_min_ms = self.scenario.election_timeout_min_ms,
            .election_timeout_max_ms = self.scenario.election_timeout_max_ms,
            .heartbeat_interval_ms = self.scenario.heartbeat_interval_ms,
            .enable_pre_vote = true,
            .durable_commits = self.scenario.durability == .sync,
            // A leader's own copy counts once on disk, as the runtime sets it.
            .self_counts_when_durable = self.scenario.durability == .sync,
            .rng_seed = self.prng.random().int(u64) | 1,
            .rpc_timeout_ms = self.scenario.rpc_timeout_ms,
        };
    }

    /// A replica's scratch, sized for the scenario's largest batch: up to
    /// MAX_BATCH entries of the largest payload, and the frame that holds
    /// them.
    fn newReplica(allocator: Allocator, scenario: *const Scenario) !Replica {
        const arena_len = @max(@as(usize, scenario.payload_max) * MAX_BATCH, workflow_runs_family.LARGE_ENTRY) + 64;
        const rpc_entries = try allocator.alloc(entry_mod.Entry, MAX_BATCH);
        errdefer allocator.free(rpc_entries);
        const rpc_arena = try allocator.alloc(u8, arena_len);
        errdefer allocator.free(rpc_arena);
        const rpc_out = try allocator.alloc(u8, transport.APPEND_REQ_PREFIX + MAX_BATCH * entry_mod.HEADER_SIZE + arena_len);
        return .{ .id = 0, .rpc_entries = rpc_entries, .rpc_arena = rpc_arena, .rpc_out = rpc_out, .diverged = false };
    }

    /// The replica a restarted node gets: its scratch, nothing else.
    fn resetReplica(node: *SimNode) void {
        // What the run counts survives the restart; the replica's state
        // does not.
        node.vouches_before_restart += node.replica.vouches_taken;
        node.replica = .{
            .id = 0,
            .rpc_entries = node.replica.rpc_entries,
            .rpc_arena = node.replica.rpc_arena,
            .rpc_out = node.replica.rpc_out,
            .diverged = false,
        };
    }

    /// Log appends, truncations and hard state all flow into the sim disk
    /// through the node's own hooks, and reads below the ring come back
    /// from it. Volatile mode attaches no hard-state sink.
    fn attachDisk(self: *Simulator, node: *SimNode) void {
        node.raft.log.ual.on_append_ctx = @ptrCast(&node.disk);
        node.raft.log.ual.on_append = SimDisk.onAppend;
        node.raft.log.on_truncate_ctx = @ptrCast(&node.disk);
        node.raft.log.on_truncate = SimDisk.onTruncate;
        if (!plant.is(.no_catch_up)) node.raft.log.catch_up = .{
            .ctx = @ptrCast(&node.disk),
            .read_range = SimDisk.readRange,
            .read_range_async = if (self.scenario.pending_read_permille > 0) SimDisk.readRangeAsync else null,
        };
        node.disk.pending_permille = self.scenario.pending_read_permille;
        node.disk.pending_max_ticks = self.scenario.pending_read_max_ticks;
        node.disk.rng = .init(self.scenario.seed ^ (@as(u64, node.id) *% 0x9E37_79B9_7F4A_7C15) ^ 0x7E4D_1A9C);
        node.raft.log_flush_sink = .{ .ctx = @ptrCast(&node.disk), .flush = SimDisk.flushLog };
        node.disk.commit_index = &node.raft.commit_index;
        if (!self.options.volatile_hard_state) {
            node.raft.hard_state_sink = .{ .ctx = @ptrCast(&node.disk), .persist = SimDisk.persistHardState };
        }
    }

    fn node_(self: *Simulator, id: NodeId) *SimNode {
        return &self.nodes[id - 1];
    }

    fn peerSlot(node: *const SimNode, peer: NodeId) ?usize {
        for (0..node.raft.peer_count) |i| {
            if (node.raft.peer_ids[i] == peer) return i;
        }
        return null;
    }

    // ── Fault injection ────────────────────────────────────────────────

    fn crashNode(self: *Simulator, node: *SimNode) void {
        // Some crashes come just after a snapshot: the next boot's log often
        // ends where it does, as no draw per entry would leave it.
        if (node.up and self.snapshotsOn(node) and self.snapshot_prng.random().uintLessThan(u8, 4) == 0) self.takeSnapshot(node);
        node.up = false;
        node.disk.crash();
        self.crashes += 1;
        self.latest_crash_at = self.now;
        self.crash_ticks.append(self.allocator, self.now) catch @panic("sim OOM");
        // From here on an async-mode quorum can legally lose committed
        // entries, so leader completeness stops being assertable.
        if (self.scenario.durability == .async_flush) self.checker.check_completeness = false;
    }

    /// A crash that loses the disk too: log and hard state. The node comes
    /// back with nothing, so its highest seen term starts over.
    fn wipeNode(self: *Simulator, node: *SimNode) void {
        self.crashNode(node);
        node.disk.wipe();
        node.wiped = true;
        node.max_term_seen = 0;
        self.wipes += 1;
    }

    /// Only the hard state is gone: the term and vote, not the log.
    fn wipeHardState(self: *Simulator, node: *SimNode) void {
        self.crashNode(node);
        node.disk.term = 0;
        node.disk.voted_for = 0;
        node.disk.lost_log = false;
        node.lost_hard_state = true;
        node.max_term_seen = 0;
        self.wipes += 1;
    }

    /// Wiped and down, or back but still guarded.
    fn isLost(node: *const SimNode) bool {
        return node.replica.diverged or node.wiped or node.lost_hard_state or node.disk.lost_log or (node.up and node.raft.lost_log != .none);
    }

    /// No other node may be lost now: at most the scenario's `max_lost_nodes` at once,
    /// since losing a majority's disks loses committed data whatever Raft
    /// does.
    fn anyLostLog(self: *const Simulator) bool {
        var lost: u8 = 0;
        for (self.nodes) |*node| lost += @intFromBool(isLost(node));
        return lost >= self.scenario.max_lost_nodes;
    }

    /// Whether `candidate` may be lost now: within `max_lost_nodes`, and
    /// every config a node holds keeps a majority of voters that are not
    /// lost. A guarded voter votes for no one until a leader has caught it
    /// up, so losing more than a config tolerates has no way back short of
    /// force-members — the operator's, not the protocol's, to take.
    fn mayLose(self: *const Simulator, candidate: NodeId) bool {
        if (self.anyLostLog()) return false;
        for (self.nodes) |*node| {
            if (!self.toleratesLoss(&node.raft.latest_config, candidate)) return false;
        }
        return true;
    }

    fn toleratesLoss(self: *const Simulator, cfg: *const membership.Config, also: NodeId) bool {
        if (cfg.member_count == 0) return true;
        var voters: u8 = 0;
        var lost: u8 = 0;
        for (cfg.memberSlice()) |m| {
            if (!m.voter) continue;
            voters += 1;
            if (m.id == also or isLost(&self.nodes[m.id - 1])) lost += 1;
        }
        return voters - lost >= voters / 2 + 1;
    }

    /// `node` reached the halting op's entry: as production's shard does,
    /// it applies nothing from it on and proposes only configs and no-ops.
    fn haltNode(self: *Simulator, node: *SimNode, e: *const entry_mod.Entry) void {
        const at: @TypeOf(self.halt.?) = .{ .index = e.header.index, .term = e.header.term, .hash = std.hash.Wyhash.hash(HASH_SEED, e.payload) };
        node.halted_at = at.index;
        node.raft.halt_at = .{ .index = e.header.index, .term = e.header.term, .crc = e.header.crc32c };
        if (self.halt) |first| {
            if (first.index != at.index or first.term != at.term or first.hash != at.hash) self.checker.fail(.{
                .invariant = .halt_agreement,
                .node = node.id,
                .index = at.index,
                .tick = self.now,
                .detail = "halted at another entry than the first node to halt",
            });
        } else self.halt = at;
    }

    /// The simulator's `replay.ReplayApply`: it drives the real boot-replay
    /// decisions (restore, watermark gate, stamp halt) over the durable log and
    /// applies each prefix entry through the sim's own checker and family model,
    /// so the checker's view is built the same whether an entry arrives by
    /// replay or live. The sim models repairs through `self.halt`, not a
    /// `repair.Skips` set — it passes an empty set, so the pass-over never runs
    /// — and a node that comes up at the entry the group halted at stops replay
    /// there, as production's crash marker does.
    const SimReplay = struct {
        sim: *Simulator,
        node: *SimNode,
        /// Set when apply() itself returns a halt (the node came up halted, or a
        /// halt_op injection), to tell that apart from replayOneEntry's own
        /// stamp-regression halt, which is a bug the checker must see.
        apply_halt: bool = false,

        fn applier(self: *SimReplay) replay.ReplayApply {
            return .{ .ctx = self, .apply = apply, .pass_over = passOver };
        }

        fn apply(ctx: *anyopaque, entry: *const entry_mod.Entry) replay.Verdict {
            const self: *SimReplay = @ptrCast(@alignCast(ctx));
            const sim = self.sim;
            const node = self.node;
            const idx = entry.header.index;
            // Comes up halted at the entry the group halted at: replay applies
            // up to it and no further, as production's crash marker stops it.
            if (sim.halt) |h| {
                if (h.index == idx and h.term == entry.header.term and
                    std.hash.Wyhash.hash(HASH_SEED, entry.payload) == h.hash)
                {
                    self.apply_halt = true;
                    return .{ .halt = "halted here before the restart" };
                }
            }
            const is_op = entry.header.entry_type != @backingInt(entry_mod.EntryType.raft_noop) and
                entry.header.entry_type != @backingInt(entry_mod.EntryType.raft_config) and
                entry.header.entry_type != @backingInt(entry_mod.EntryType.repair_skip);
            if (is_op and sim.scenario.halt_op != 0 and
                sim.workload.opIdAt(entry.header.term, idx, entry.header.entry_type, entry.payload) == sim.scenario.halt_op - 1)
            {
                self.apply_halt = true;
                return .{ .halt = "halt_op injection" };
            }
            sim.applyEntryModel(node, entry, idx, is_op);
            return .applied;
        }

        fn passOver(ctx: *anyopaque, entry: *const entry_mod.Entry) ?silent_loss.Damage {
            _ = ctx;
            _ = entry;
            // The sim carries no repair.Skips into replay, so this never runs.
            return null;
        }
    };

    /// Whether `node` snapshots and may start from one. Not a member of a
    /// group that flushes on an interval: it may lose what it applied, and
    /// a leader then rewrites what a snapshot holds, so it applies only what
    /// a leader commits, from the start. A group of one has no such leader.
    fn snapshotsOn(self: *const Simulator, node: *const SimNode) bool {
        return self.scenario.snapshot_permille > 0 and !node.families_stale and !node.replica.diverged and
            (self.scenario.durability == .sync or self.scenario.node_count == 1);
    }

    const MAX_STORES = 8;

    /// Every store the node's machines apply to, the extension's too.
    fn allStores(self: *Simulator, node: *SimNode, buf: *[MAX_STORES]*store_mod.Store) []*store_mod.Store {
        buf[0..7].* = poolStores(node) ++ [1]*store_mod.Store{&node.access.store};
        const x = self.extension orelse return buf[0..7];
        buf[7] = x.store(x.ctx, node.id);
        return buf;
    }

    /// Every family a store can hold, named or not: its checksum.
    const StoreSums = [store_mod.MAX_FAMILIES]u64;

    fn storeSums(store: *store_mod.Store) StoreSums {
        var out: StoreSums = undefined;
        for (&out, 0..) |*sum, fam| sum.* = store_mod.checksum(store, @intCast(fam));
        return out;
    }

    /// The node's state as it stands after its last applied entry, and what
    /// its log says there.
    fn takeSnapshot(self: *Simulator, node: *SimNode) void {
        const raft = &node.raft;
        const s = raft.last_applied;
        if (s == 0 or s != node.families_index) return;
        const held = node.disk.snapshots.items;
        if (held.len > 0 and held[held.len - 1].s >= s) return;
        const e = raft.log.getEntryCopy(s, self.apply_buf) orelse return;
        var at: snapshots_mod.At = .{
            .s = s,
            .term = e.header.term,
            .entry_crc = e.header.crc32c,
            .applied_stamp = raft.applied_stamp,
            .config_index = 0,
            .config_term = 0,
            .config = "",
            .term_runs = raft.log.term_runs.items,
        };
        var cb: [membership.MAX_SIZE]u8 = undefined;
        for (raft.config_records[0..raft.config_record_count]) |*rec| {
            if (rec.index > s or rec.index <= at.config_index) continue;
            at.config_index = rec.index;
            at.config_term = rec.term;
            at.config = membership.encode(&rec.config, &cb);
        }
        var sb: [MAX_STORES]*store_mod.Store = undefined;
        node.disk.addSnapshot(snapshots_mod.Snapshot.take(self.allocator, node.id, at, self.allStores(node, &sb)) catch @panic("sim OOM"));
        self.snapshots_taken += 1;
    }

    /// Starts `node`, just emptied, from the newest snapshot on its disk,
    /// and says what its boot goes on from. Null for a boot by replay alone.
    ///
    /// The checker's own models (each family's ledger) have no encoding, so
    /// they come from applying the log to the snapshot's index, as a boot by
    /// replay does. That leaves the state such a boot would have there: the
    /// twin what the snapshot loads is held to, before the stores take it.
    fn bootFromSnapshot(self: *Simulator, node: *SimNode) ?snapshot_load.Seed {
        if (!self.snapshotsOn(node)) return null;
        const held = node.disk.snapshots.items;
        if (held.len == 0 or self.snapshot_prng.random().uintLessThan(u8, 4) == 0) return null;
        const snap = &held[held.len - 1];
        var arena = std.heap.ArenaAllocator.init(self.allocator);
        defer arena.deinit();

        // Nothing here damages a disk, so a root on it that is refused was
        // put there wrongly.
        const last: u64 = node.disk.durable_len;
        const at_s: ?entry_mod.Entry = if (snap.s <= last) node.disk.entryAt(snap.s) else null;
        const roots = switch (snap.ready(arena.allocator(), node.id, .{
            .last = last,
            .entry = if (at_s) |e| .{ .term = e.header.term, .crc = e.header.crc32c } else null,
        }) catch @panic("sim OOM")) {
            .roots => |r| r,
            .refused => |why| {
                self.failSnapshot(node, snap.s, switch (why) {
                    inline else => |r| "a boot refuses a snapshot on an undamaged disk: " ++ comptime r.text(),
                });
                return null;
            },
            .not_ours => {
                self.failSnapshot(node, snap.s, "a node's own snapshot is taken for another's");
                return null;
            },
        };

        var stamp: u64 = 0;
        for (1..snap.s + 1) |i| {
            const e = node.disk.entryAt(i);
            // Applied through `s`, so a halt at or below it was skipped.
            const skipped = if (self.halt) |h| h.index == i else false;
            self.applyFamilies(node, &e, i, !skipped and isOp(&e));
            if (!skipped) stamp = @max(stamp, e.header.timestamp_ns);
        }
        const sums = sumsOf(node);
        const pool = poolUseOf(node);
        var sb: [MAX_STORES]*store_mod.Store = undefined;
        const stores = self.allStores(node, &sb);
        const twin = arena.allocator().alloc(StoreSums, stores.len) catch @panic("sim OOM");
        for (stores, twin) |store, *t| t.* = storeSums(store);
        snap.fill(roots, stores) catch @panic("a snapshot that passed its check would not load");
        node.ns.handler.publishAll() catch @panic("sim OOM");
        for (sums, sumsOf(node), LOADED_OTHER) |want, got, why| if (want != got) self.failSnapshot(node, snap.s, why);
        // The named families' sums say which; these miss none.
        for (stores, twin) |store, *t| if (!std.mem.eql(u64, t, &storeSums(store))) {
            self.failSnapshot(node, snap.s, "a snapshot loaded a store other than replaying the log to it builds");
        };
        if (pool != poolUseOf(node)) self.failSnapshot(node, snap.s, "a snapshot loaded stores that count other memory than the replayed ones");

        const from = snapshot_load.seed(&node.raft, &roots[0]) catch @panic("sim OOM");
        if (from.outcome.last_stamp != stamp) self.failSnapshot(node, snap.s, "a snapshot's applied stamp isn't that of the last entry applied below it");
        if (from.config) |c| {
            node.applied_config = c.config;
            node.raft.setMembership(&c.config, c.index);
            node.raft.membership_term = c.term;
        }
        self.snapshot_boots += 1;
        if (snap.s == last) self.snapshot_boots_at_end += 1;
        return from;
    }

    fn failSnapshot(self: *Simulator, node: *const SimNode, s: u64, why: []const u8) void {
        self.checker.fail(.{ .invariant = .snapshot_state, .node = node.id, .index = s, .tick = self.now, .detail = why });
    }

    /// Whether an entry is the workload's, not the group's own.
    fn isOp(e: *const entry_mod.Entry) bool {
        return e.header.entry_type != @backingInt(entry_mod.EntryType.raft_noop) and
            e.header.entry_type != @backingInt(entry_mod.EntryType.raft_config) and
            e.header.entry_type != @backingInt(entry_mod.EntryType.repair_skip);
    }

    fn restartNode(self: *Simulator, node: *SimNode) !void {
        const prev_term = node.max_term_seen;
        node.raft.deinit();
        node.raft = try RaftNode.init(
            self.allocator,
            node.id,
            RAFT_GROUP,
            self.scenario.log_capacity,
            self.raftConfig(),
        );
        attachHost(node);
        // Its apply starts again from the log, and halts where it did.
        node.halted_at = 0;
        for (self.nodes, 0..) |_, j| {
            if (j + 1 != node.id) node.raft.addPeer(@intCast(j + 1));
        }
        self.commitAllMembers(node);
        // Replay re-applies from the start, so reset the models it rebuilds
        // before any entry applies.
        node.applied_config = .{};
        node.replay_through = node.applied_ticks.items.len;
        node.counter.reset(self.allocator, @intCast(@min(node.disk.durable_len, std.math.maxInt(u32))));
        node.kv.reset();
        node.actions.reset();
        node.queues.reset();
        node.jobs.reset();
        node.wf_defs.reset();
        node.wf_runs.reset();
        node.groups.reset();
        node.ns.reset();
        node.access.reset();
        node.quota_walk = .{};
        if (self.scenario.memory_share > 0) bindShare(node, self.scenario.memory_share);
        if (self.extension) |x| x.reset(x.ctx, node.id);
        node.apply_paused_until = 0;
        node.families_index = 0;
        node.families_stale = false;
        node.history = 0;
        // What was flushed under a commit index is committed, as production's
        // boot takes the segments' watermark; the rest waits for a leader.
        // Under async flush a crashed quorum can lose what this node kept, and
        // a leader then rewrites it: an entry applied can't be taken back, so
        // the data waits for a leader, as production's async boot does.
        const mark = @min(node.disk.watermark(), node.disk.durable_len);
        const cold = self.scenario.durability == .async_flush and !plant.is(.async_boot_applies);
        // Replay the durable log before attaching the hook, exactly as
        // production wires persistence after segment replay — a hook active
        // during replay would re-feed the disk. Drive the real boot-replay
        // decisions (restore, watermark gate, stamp halt) through replayOneEntry;
        // the sim's model is the applier below the mark. The skip set is empty
        // (the sim models repairs via self.halt), so the pass-over never runs.
        const from = self.bootFromSnapshot(node);
        const snapshot_at = if (from) |f| f.outcome.applied_through else 0;
        var sim_replay: SimReplay = .{ .sim = self, .node = node };
        const empty_skips: repair.Skips = .{};
        const ctx: replay.ReplayCtx = .{
            .raft_log = &node.raft.log,
            .snapshot_at = snapshot_at,
            .watermark = if (cold) 0 else mark,
            .skips = &empty_skips,
            .shard_id = @intCast(node.id),
            .apply = sim_replay.applier(),
        };
        var out: replay.ReplayOutcome = if (from) |f| f.outcome else .{};
        for (node.disk.entries.items[0..node.disk.durable_len], 1..) |e, idx| {
            var entry = node.disk.entryAt(idx);
            replay.replayOneEntry(ctx, &entry, &out);
            // Damage is a restore failure over a hole; the sim writes its durable
            // log in index order, so it never leaves one — a gap is a sim bug.
            if (out.damage != null) @panic("sim boot replay hit a durable-log gap");
            // Blocked is a resource shortage restoring an entry (production refuses
            // the boot to retry). The sim restores from an in-memory log that never
            // runs short, so it is unreachable here.
            if (out.blocked != null) @panic("sim boot replay hit a resource block");
            if (idx <= snapshot_at) continue;
            // The configs the log holds set the membership for routing, as
            // production's boot reads the latest config from the restored log.
            if (e.entry_type == @backingInt(entry_mod.EntryType.raft_config)) {
                if (membership.decode(e.payload)) |cfg| {
                    node.raft.recordConfig(@intCast(idx), e.term, &cfg);
                    node.raft.setMembership(&cfg, @intCast(idx));
                    node.raft.membership_term = e.term;
                }
            }
        }
        // Replay left the applied stamp and index here; live apply continues
        // from them, as production's boot feeds replay's last stamp through
        // noteApplied. A boot that halted comes up halted there, having applied
        // only what precedes it.
        node.raft.last_applied = out.applied_through;
        node.raft.noteApplied(out.last_stamp);
        if (out.halt) |h| {
            if (node.raft.log.getEntryCopy(h.index, self.apply_buf)) |he| self.haltNode(node, &he);
            // replayOneEntry's own stamp-regression halt is a Flo bug the oracle
            // must see; a halt the applier returned (came up halted, or a
            // halt_op) is a modelled outcome, not a bug.
            if (!sim_replay.apply_halt) self.checker.fail(.{
                .invariant = .stamp_order,
                .node = node.id,
                .index = h.index,
                .tick = self.now,
                .detail = "boot replay found an entry stamped no later than the one before it",
            });
        }
        // What the sink persisted is what comes back — nothing in volatile
        // mode, so such a node restarts at term 0.
        // The log is evidence of the term too, as in production's boot.
        // Volatile mode keeps the demonstrator of a node with no hard state
        // at all: it restarts at term 0.
        node.raft.current_term = if (self.options.volatile_hard_state) node.disk.term else @max(node.disk.term, node.raft.log.lastTerm());
        node.raft.commit_index = @max(node.raft.commit_index, if (cold) 0 else mark);
        if (node.raft.commit_index > 0) self.warm_restarts += 1;
        node.raft.voted_for = node.disk.voted_for;
        if (node.disk.lost_log) {
            node.raft.resumeLostLog();
            node.raft.vouch = node.disk.vouch;
        }
        self.attachDisk(node);
        if (node.wiped) {
            node.wiped = false;
            if (!self.options.no_lost_log_guard) node.raft.enterLostLog() catch unreachable;
        }
        if (node.lost_hard_state) {
            node.lost_hard_state = false;
            if (!self.options.no_lost_log_guard) node.raft.enterLostVote() catch unreachable;
        }
        if (self.options.no_lost_log_wait) node.raft.hold_pending = false;
        resetReplica(node);
        node.up = true;
        self.restarts += 1;
        // The replay above applied the prefix; this notes what the node has
        // learned, flushes a sync disk, and resumes past a skip if there is
        // one. Commit sits at what was applied, so a boot that halted commits
        // only that, as production's does.
        self.applyCommitted(node);
        node.raft.commit_index = node.raft.last_applied;
        // A cold boot still commits the configs under the mark, as a warm
        // one does: a removed node that forgot them answers vouch asks with
        // its founding config, and a member stuck on an old one never hears
        // the leader.
        if (cold) node.raft.commitConfigsThrough(mark);
        if (node.raft.current_term < prev_term) {
            self.checker.fail(.{
                .invariant = .term_monotonicity,
                .node = node.id,
                .index = node.raft.current_term,
                .tick = self.now,
                .detail = "node restarted below its highest seen term",
            });
        }
    }

    /// An up node now and then stops applying for a while, as a busy
    /// shard does, while Raft runs on: its commit index passes what it
    /// has applied, and it can win an election that way.
    fn injectApplyLag(self: *Simulator) void {
        if (self.scenario.apply_lag_permille == 0) return;
        const r = self.lag_prng.random();
        for (self.nodes) |*node| {
            if (!node.up or node.apply_paused_until > self.now) continue;
            if (r.uintLessThan(u16, 1000) >= self.scenario.apply_lag_permille) continue;
            node.apply_paused_until = self.now + r.intRangeAtMost(u64, 1, self.scenario.apply_lag_max_ms);
        }
    }

    fn injectFaults(self: *Simulator) !void {
        if (self.phase == .convergence) return;
        self.injectApplyLag();
        const r = self.prng.random();
        for (self.nodes) |*node| {
            if (node.up) {
                if (r.uintLessThan(u16, 1000) < self.scenario.crash_permille) {
                    // Drawn either way, so holding crashes off moves no draw.
                    const held = self.now < self.no_crash_before;
                    if (r.uintLessThan(u16, 1000) < self.scenario.wipe_permille and self.mayLose(node.id)) {
                        const whole_disk = r.boolean();
                        if (!held) if (whole_disk) self.wipeNode(node) else self.wipeHardState(node);
                    } else if (!held) {
                        self.crashNode(node);
                    }
                }
            } else {
                if (r.uintLessThan(u16, 1000) < self.scenario.restart_permille) {
                    try self.restartNode(node);
                }
            }
        }
        self.net.maybeHeal(self.now);
        if (!self.net.partition_active and
            r.uintLessThan(u16, 1000) < self.scenario.partition_permille)
        {
            const duration = r.intRangeAtMost(
                u64,
                self.scenario.partition_min_ms,
                self.scenario.partition_max_ms,
            );
            self.net.startPartition(&self.prng, self.scenario.node_count, self.now + duration);
        }
    }

    // ── Message handling ───────────────────────────────────────────────

    fn deliverAll(self: *Simulator) !void {
        self.delivery.clearRetainingCapacity();
        try self.net.deliverDue(self.now, &self.delivery);
        // Drain from the front so a message is out of the list before it
        // is handled — anything still listed on an error path is released
        // exactly once, by deinit.
        while (self.delivery.items.len > 0) {
            var msg = self.delivery.orderedRemove(0);
            defer self.net.release(&msg);
            // The outsider reads nothing it is sent.
            if (msg.to > self.nodes.len) continue;
            const node = self.node_(msg.to);
            if (!node.up) continue;
            self.drive(node, .{
                .source_node = msg.from,
                .group_id = RAFT_GROUP,
                .msg_type = msg.msg_type,
                .payload = msg.payload,
            });
        }
    }

    // ── The outsider: the secret, no seat ──────────────────────────────

    fn outsiderId(self: *const Simulator) NodeId {
        return @intCast(self.nodes.len + 1);
    }

    /// Now and then the outsider sends a member something only a member
    /// may: a vote request at a raised term, skipping pre-vote; an append
    /// claiming to lead, its prefix a real member's history (as a removed
    /// member's log would be) and forged entries after it with a commit
    /// index covering them; or a term check. Whatever it gets back is
    /// dropped. Taken as genuine, these elect it or commit what it forged:
    /// the checker's election, state-machine and integrity invariants.
    fn outsiderActs(self: *Simulator) !void {
        if (self.scenario.outsider_permille == 0) return;
        const r = self.outsider_prng.random();
        if (r.uintLessThan(u16, 1000) >= self.scenario.outsider_permille) return;
        const to: NodeId = @intCast(1 + r.uintLessThan(usize, self.nodes.len));
        const me = self.outsiderId();
        // The freshest history any member holds: what it claims to lead.
        var src = &self.nodes[0];
        for (self.nodes) |*node| {
            if (node.raft.current_term > src.raft.current_term or (node.raft.current_term == src.raft.current_term and node.raft.log.lastIndex() > src.raft.log.lastIndex())) src = node;
        }
        const term = src.raft.current_term + 1 + r.uintLessThan(u64, 3);
        const kind = r.uintLessThan(u8, 3);
        self.outsider_sent[kind] += 1;
        switch (kind) {
            0 => {
                var buf: [transport.VOTE_REQ_SIZE]u8 = undefined;
                const n = transport.serializeVoteRequest(.{ .term = term, .candidate_id = me, .last_log_index = src.raft.log.lastIndex() + 10, .last_log_term = term, .is_pre_vote = false }, &buf).?;
                try self.net.send(&self.prng, &self.scenario, self.now, me, to, .request_vote, buf[0..n]);
            },
            1 => {
                const last = src.raft.log.lastIndex();
                const prev = if (last == 0) 0 else r.uintAtMost(u64, last);
                const prev_term = src.raft.log.entryTerm(prev) orelse return;
                var entries: [3]entry_mod.Entry = undefined;
                var payloads: [3][32]u8 = undefined;
                const count = 1 + r.uintLessThan(usize, 3);
                for (entries[0..count], 0..) |*e, k| {
                    // An op id the workload made, with bytes it didn't.
                    std.mem.writeInt(u64, payloads[k][0..8], 0, .little);
                    r.bytes(payloads[k][8..]);
                    e.* = entry_mod.buildEntry(.kv_put, 0, term, prev + 1 + k, (WALL_EPOCH_MS + self.now) * std.time.ns_per_ms, &payloads[k]);
                    e.header.crc32c = e.computeCrc();
                }
                var buf: [transport.APPEND_REQ_PREFIX + 3 * (entry_mod.HEADER_SIZE + 32)]u8 = undefined;
                const n = transport.serializeAppendRequest(.{ .term = term, .leader_id = me, .prev_log_index = prev, .prev_log_term = prev_term, .leader_commit = prev + count, .entries = entries[0..count] }, &buf).?;
                try self.net.send(&self.prng, &self.scenario, self.now, me, to, .append_entries, buf[0..n]);
            },
            else => {
                var buf: [transport.TERM_CHECK_SIZE]u8 = undefined;
                const n = transport.serializeTermCheck(.{ .term = term, .from = me }, &buf).?;
                try self.net.send(&self.prng, &self.scenario, self.now, me, to, .term_check, buf[0..n]);
            },
        }
    }

    /// One call into a replica: a frame, or (null) its tick. A leadership
    /// won inside the call is seen when it returns — no call both wins and
    /// loses one.
    fn drive(self: *Simulator, node: *SimNode, frame: ?RaftFrame) void {
        const was_leader = node.raft.role == .leader;
        const was_term = node.raft.current_term;
        if (frame) |f| node.replica.handleRaftFrame(f) else node.replica.tickRaft();
        node.max_term_seen = @max(node.max_term_seen, node.raft.current_term);
        if (node.raft.role == .leader and (!was_leader or node.raft.current_term != was_term)) self.onWon(node);
    }

    fn onWon(self: *Simulator, node: *SimNode) void {
        self.elections_won += 1;
        self.checker.onLeader(node, self.now);
        self.writeConfig(node);
        // A change the moment a leader wins, before its term's noop
        // commits: what the own-term gate is for, when an earlier term
        // left a change uncommitted.
        if (self.config_written and self.scenario.config_change_permille > 0 and self.prng.random().boolean()) self.randomChange(node);
        // A create the moment a leader wins, while its earlier terms'
        // tail is still unapplied: what the readiness gate is for.
        if (self.scenario.namespace_creates) {
            const op = self.workload.nextCreate() catch @panic("sim OOM");
            self.submitCreate(node, op.id, op.payload) catch @panic("sim OOM");
        }
    }

    /// A replica stopped taking part: its log contradicts history it
    /// applied. Sync mode never erases applied history, and async mode
    /// only in a crash.
    /// The history it applied that the leader contradicts begins just
    /// past its rewound commit index. Only a crash at or after an ack for
    /// that entry left its sender, one network delay before this node
    /// learned it committed, could have erased it.
    fn onDiverged(self: *Simulator, node: *SimNode) void {
        // A leader said it applied the entry this node halted at. Every
        // replica here halts at the same entry on the same build, so none
        // ever does.
        if (node.replica.halted_alone) return self.checker.fail(.{
            .invariant = .halt_agreement,
            .node = node.id,
            .index = node.halted_at,
            .tick = self.now,
            .detail = "a halted node was told a leader applied the entry it halted at",
        });
        const contradicted = node.raft.commit_index + 1;
        const learned_at: ?u64 = if (contradicted <= node.learned.ticks.items.len) node.learned.ticks.items[contradicted - 1] else null;
        const erasable = self.scenario.durability == .async_flush and self.crashes > 0 and
            (learned_at == null or self.latest_crash_at + self.scenario.msg_delay_max_ms >= learned_at.?);
        if (!erasable) self.checker.fail(.{
            .invariant = .divergence,
            .node = node.id,
            .index = node.raft.commit_index,
            .tick = self.now,
            .detail = "a node's applied history contradicts the group's log",
        });
    }

    /// What the replica's message tells its operator: move the data aside
    /// and rejoin. It comes back as a wiped node, under the lost-log guard.
    ///
    /// Only within what the configs tolerate losing, as every other wipe
    /// here. A diverged voter the group can't spare stays diverged: the
    /// async crash that erased its history cost the group its quorum, and
    /// the way back is the operator's force-members, which only a
    /// hand-built test here models. That run is excused from converging.
    fn repairDiverged(self: *Simulator) !void {
        for (self.nodes) |*node| {
            if (!node.up or !node.replica.diverged) continue;
            if (!self.mayRepair(node.id)) {
                if (!node.beyond_tolerance) {
                    node.beyond_tolerance = true;
                    self.divergences_beyond_tolerance += 1;
                }
                continue;
            }
            self.divergences += 1;
            self.wipeNode(node);
            try self.restartNode(node);
            if (self.phase == .convergence and self.core[node.id - 1]) try self.refillCore();
        }
    }

    /// A core node repaired during convergence comes back under the
    /// lost-log guard, whose acks no leader counts: the core takes healthy
    /// nodes from outside it, lowest id first, until it holds a quorum
    /// without the guarded ones. Isolated outside the core, they would
    /// leave it unable to commit.
    fn refillCore(self: *Simulator) !void {
        const quorum = self.scenario.node_count / 2 + 1;
        var whole: u8 = 0;
        for (self.nodes, 0..) |*node, i| whole += @intFromBool(self.core[i] and !isLost(node));
        for (self.nodes, 0..) |*node, i| {
            if (whole >= quorum) break;
            if (self.core[i] or isLost(node)) continue;
            self.core[i] = true;
            self.net.core = self.core;
            self.net.unisolate(node.id);
            if (!node.up) try self.restartNode(node);
            whole += 1;
        }
    }

    /// `mayLose` for a node that is lost already (diverged): the limits
    /// count the others, and every config must spare it.
    fn mayRepair(self: *const Simulator, id: NodeId) bool {
        var lost: u8 = 0;
        for (self.nodes) |*node| lost += @intFromBool(node.id != id and isLost(node));
        if (lost >= self.scenario.max_lost_nodes) return false;
        for (self.nodes) |*node| {
            if (!self.toleratesLoss(&node.raft.latest_config, id)) return false;
        }
        return true;
    }

    /// Every node is a member from the start: the committed membership a
    /// truncation can fall back to, as production's founding config is.
    fn commitAllMembers(self: *Simulator, node: *SimNode) void {
        var ids: [network_mod.MAX_NODES]NodeId = undefined;
        for (0..self.scenario.node_count) |i| ids[i] = @intCast(i + 1);
        const cfg = membership.Config.ofVoters(ids[0..self.scenario.node_count]);
        node.raft.commitMembership(&cfg, 0);
    }

    /// A leader with no config writes one naming every node, as
    /// production's founder does: membership the logs carry, so a wiped
    /// node's term check reads its committed config from the log it caught
    /// up to. Not only the first leader: one whose founding config was cut
    /// from the log before it committed leaves the next to write it.
    fn writeConfig(self: *Simulator, node: *SimNode) void {
        if (node.raft.latest_config.member_count != 0) return;
        var ids: [network_mod.MAX_NODES]NodeId = undefined;
        for (0..self.scenario.node_count) |i| ids[i] = @intCast(i + 1);
        const cfg = membership.Config.ofVoters(ids[0..self.scenario.node_count]);
        const outcome = self.proposeConfig(node, &cfg) orelse return;
        if (outcome != .proposed) return;
        self.config_written = true;
    }

    // ── Node tick: the replica's clock ─────────────────────────────────

    fn tickNodes(self: *Simulator) void {
        for (self.nodes) |*node| {
            if (node.up) self.drive(node, null);
        }
    }

    /// A membership change through the node's own gate, checked: a leader
    /// that is not a voter starts no change, and only the lone voter of a
    /// config makes two voters at once, the step whose old and new
    /// majorities need not meet. History alone cannot show who proposed.
    fn proposeConfig(self: *Simulator, node: *SimNode, next: *const membership.Config) ?RaftNode.ConfigProposal {
        const prev = node.raft.latest_config;
        const was_voter = node.raft.timer_enabled;
        const outcome = node.raft.proposeConfig(next) catch return null;
        if (outcome != .proposed or prev.member_count == 0) return outcome;
        const why: ?[]const u8 = if (!was_voter)
            "a leader that is not a voter proposed a membership change"
        else if (prev.voterCount() == 1 and next.voterCount() == 3 and !prev.isVoter(node.id))
            "two voters added at once by a node that is not the lone voter"
        else
            null;
        if (why) |detail| self.checker.fail(.{ .invariant = .config_safety, .node = node.id, .index = outcome.proposed.index, .tick = self.now, .detail = detail });
        return outcome;
    }

    /// Where the simulation's wall clock starts: far enough from 0 that no
    /// skew takes a node's below it.
    const WALL_EPOCH_MS: u64 = 1_700_000_000_000;

    /// What the shard gives its Raft node: the wall clock, one build for
    /// every node (a versioned one, so a leader's halt verdict counts), and
    /// whether a repair skipped an entry.
    fn attachHost(node: *SimNode) void {
        node.raft.wall_clock = .{ .ctx = &node.wall_ns, .now_ns = readWall };
        node.raft.build = 1;
        node.raft.repaired = .{ .ctx = node, .check = nodeRepaired };
    }

    fn nodeRepaired(ctx: ?*anyopaque, h: raft_node.HaltAt) bool {
        const node: *SimNode = @ptrCast(@alignCast(ctx.?));
        const halt = node.sim.halt orelse return false;
        return node.skipped and h.index == halt.index and h.term == halt.term;
    }

    /// A halted node takes a committed repair that names its halt, as the
    /// shard's apply does, and goes on past it.
    fn resumeIfSkipped(self: *Simulator, node: *SimNode) bool {
        const h = node.raft.halt_at orelse return false;
        var idx = h.index + 1;
        while (idx <= node.raft.commit_index) : (idx += 1) {
            const e = node.raft.log.getEntryCopy(idx, self.apply_buf) orelse continue;
            const skip = repair.Skip.decode(&e) orelse continue;
            if (skip.index != h.index or skip.term != h.term or skip.crc != h.crc) continue;
            node.skipped = true;
            node.halted_at = 0;
            node.raft.halt_at = null;
            return true;
        }
        return false;
    }

    /// The operator's repair, once every core member the leader knows halted: the leader
    /// proposes the skip. One a later leader cut from the log is proposed
    /// again.
    fn repairHalt(self: *Simulator) !void {
        if (!self.scenario.repair_halt) return;
        const h = self.halt orelse return;
        const leader = for (self.nodes) |*node| {
            if (node.up and node.raft.role == .leader) break node;
        } else return;
        // The members the leader knows: a node the group removed is never told,
        // and never reaches the halt.
        var ids: [membership.MAX_MEMBERS]u32 = undefined;
        for (self.nodes, 0..) |*node, i| {
            if (!self.core[i] or (!plant.is(.repair_waits_on_removed) and !membership.names(leader.raft.memberIds(&ids), node.id))) continue;
            if (!node.up or node.halted_at != h.index) return;
        }
        if (self.repair_at != 0) {
            if (leader.raft.log.getEntryCopy(self.repair_at, self.apply_buf)) |e| if (repair.Skip.decode(&e)) |sk| if (sk.index == h.index) return;
        }
        const halted = leader.raft.log.getEntryCopy(h.index, self.apply_buf) orelse return;
        var p: [repair.Skip.MAX_PAYLOAD]u8 = undefined;
        const proposed = leader.raft.propose(.repair_skip, entry_mod.Flags.NONE, repair.Skip.of(&halted, "vopr").encode(&p)) catch return;
        self.repair_at = proposed.index;
    }

    fn readWall(ctx: ?*anyopaque) u64 {
        const wall: *const u64 = @ptrCast(@alignCast(ctx.?));
        return wall.*;
    }

    /// Each node's wall clock for this tick: its own drifting time, off by
    /// its skew. Now and then one steps, mostly back, as a host's does when
    /// NTP corrects it.
    fn setWallClocks(self: *Simulator) void {
        const k: i64 = self.scenario.clock_skew_ms;
        if (k > 0) {
            const r = self.clock_prng.random();
            if (r.uintLessThan(u32, 2000) == 0) {
                const node = &self.nodes[r.uintLessThan(usize, self.nodes.len)];
                const step = r.intRangeAtMost(i64, 1, k);
                node.wall_offset_ms += if (r.uintLessThan(u8, 4) == 0) step else -step;
                node.wall_offset_ms = std.math.clamp(node.wall_offset_ms, -2 * k, 2 * k);
            }
        }
        for (self.nodes) |*node| {
            const ms = @as(i64, @intCast(WALL_EPOCH_MS + self.nodeNow(node))) + node.wall_offset_ms;
            node.wall_ns = @as(u64, @intCast(ms)) * std.time.ns_per_ms;
        }
    }

    /// The node's own clock: the simulation's, run fast or slow by its
    /// drift, as a real host's is against another's.
    fn nodeNow(self: *const Simulator, node: *const SimNode) u64 {
        const skew = @divTrunc(@as(i128, self.now) * node.clock_rate_ppm, 1_000_000);
        return @intCast(@max(0, @as(i128, self.now) + skew));
    }

    /// The leader's own changes (promote caught-up replicas, age out
    /// joiners), and now and then one the scenario makes: add a node that
    /// is not a member as a replica, promote a replica, or remove a voter,
    /// the leader itself included. Each goes through `proposeConfig`, so a
    /// change too soon after an election, or with one in flight, is refused
    /// there, and a leader cut off holds a change the others never take.
    fn changeMembership(self: *Simulator, node: *SimNode) void {
        // Convergence asks a fixed core to finish; the membership holds.
        if (!self.config_written or self.phase == .convergence) return;
        const raft = &node.raft;
        var peers_progress: [MAX_PEERS]membership.Progress = undefined;
        if (membership.nextAutomatic(&raft.latest_config, raft.memberProgress(&peers_progress), self.nodeNow(node), raft.voterCountBefore())) |next| {
            _ = self.proposeConfig(node, &next);
            return;
        }
        const r = self.prng.random();
        if (self.scenario.config_change_permille == 0 or r.uintLessThan(u16, 1000) >= self.scenario.config_change_permille) return;
        self.randomChange(node);
    }

    /// One change the scenario makes: add a node that is not a member as a
    /// replica, promote a replica, or remove a voter.
    fn randomChange(self: *Simulator, node: *SimNode) void {
        const raft = &node.raft;
        const r = self.prng.random();
        const cfg = raft.latest_config;
        if (cfg.member_count == 0) return;
        var outside: ?NodeId = null;
        for (self.nodes) |*other| {
            if (!cfg.names(other.id)) outside = other.id;
        }
        const next = if (outside != null and r.boolean())
            cfg.withJoiner(outside.?, true)
        else blk: {
            const pick = cfg.members[r.uintLessThan(u8, cfg.member_count)];
            if (!pick.voter) break :blk cfg.withMember(.{ .id = pick.id, .voter = true, .may_vote = true, .caught_up = true });
            // Without a tombstone, so the node can be added back.
            break :blk cfg.without(pick.id, null);
        };
        // Within what the voters tolerate, as fault injection stays.
        if (!self.toleratesLoss(&next, 0)) return;
        _ = self.proposeConfig(node, &next);
    }

    // ── Workload ───────────────────────────────────────────────────────

    fn submitOps(self: *Simulator) !void {
        const r = self.prng.random();
        const chance: u8 = if (self.phase == .safety)
            self.scenario.request_percent
        else
            // Convergence probes: a trickle, so the checker sees a live
            // cluster, not one that only ever catches up.
            5;
        if (r.uintLessThan(u8, 100) >= chance) return;

        // Submit to whichever node believes it is leader; several may,
        // across a partition — the client picking a stale leader is the
        // dangerous case the oracle must handle, not avoid.
        var leaders: [MAX_NODES]NodeId = undefined;
        var n: usize = 0;
        for (self.nodes) |*node| {
            if (node.up and node.raft.role == .leader and !self.isIsolated(node.id)) {
                leaders[n] = node.id;
                n += 1;
            }
        }
        if (n == 0) return;
        const target = self.node_(leaders[r.uintLessThan(usize, n)]);
        if (self.scenario.action_percent > 0 and self.action_prng.random().uintLessThan(u8, 100) < self.scenario.action_percent) return self.submitActionOp(target);
        if (self.scenario.queue_percent > 0 and self.action_prng.random().uintLessThan(u8, 100) < self.scenario.queue_percent) return self.submitQueueOp(target);
        if (self.scenario.group_percent > 0 and self.action_prng.random().uintLessThan(u8, 100) < self.scenario.group_percent) return self.submitGroupOp(target);
        if (self.scenario.processing_percent > 0 and self.action_prng.random().uintLessThan(u8, 100) < self.scenario.processing_percent) return self.submitJobOp(target);
        if (self.scenario.workflow_percent > 0 and self.action_prng.random().uintLessThan(u8, 100) < self.scenario.workflow_percent) return self.submitWorkflowDefOp(target);
        if (self.scenario.kv_reap_percent > 0 and self.action_prng.random().uintLessThan(u8, 100) < self.scenario.kv_reap_percent) return self.submitKvReapOp(target);
        if (self.scenario.quota_percent > 0 and self.action_prng.random().uintLessThan(u8, 100) < self.scenario.quota_percent) return self.submitQuotaOp(target);
        if (self.scenario.access_percent > 0 and self.action_prng.random().uintLessThan(u8, 100) < self.scenario.access_percent) return self.submitAccessOp(target);
        const op = try self.workload.nextOp();
        if (op.entry_type == .namespace_create) return self.submitCreate(target, op.id, op.payload);
        // Production refuses a client write on a leader still applying earlier
        // terms (LEADER_NOT_READY). The sim proposes straight to raft, so model
        // the refusal: mark the op refused — the checker then treats it as never
        // applied — and skip. Creates run the real handler, which refuses while
        // catching up on its own, so they are left to submitCreate.
        if (!target.raft.leaderReady()) {
            self.workload.markRefused(op.id);
            self.leader_not_ready_refused += 1;
            return;
        }
        // The model of `[kv] max_txn_ops`: a leader takes a transaction only
        // within its own limit, whatever the node it came from allows.
        if (op.entry_type == .kv_batch and self.scenario.hasTxnLimits() and self.options.family_mutant != .leader_ignores_limit and kv_entries.batchOpCount(op.payload) > self.scenario.txnLimit(target.id)) {
            self.workload.markRefused(op.id);
            self.txn_counts.leader_refused += 1;
            return;
        }
        // Invariant: the sim never proposes a client op on a leader still
        // applying earlier terms — production refuses it. The gate above keeps
        // this true; the assert fails loudly if the gate ever regresses.
        std.debug.assert(target.raft.leaderReady());
        const res = target.raft.propose(op.entry_type, 0, op.payload) catch return;
        self.workload.recordProposal(op.id, target.id, res.term, res.index);
        try self.pending_ops.append(self.allocator, op.id);
    }

    /// An action entry, made from the leader's own applied action state as
    /// its handler would make it.
    fn submitActionOp(self: *Simulator, target: *SimNode) !void {
        // Same LEADER_NOT_READY refusal as submitOps: do not draw or propose an
        // action op while the target leader is still applying earlier terms.
        if (!target.raft.leaderReady()) {
            self.leader_not_ready_refused += 1;
            return;
        }
        const now = target.raft.wall_clock.read();
        if (target.actions_term != target.raft.current_term) {
            target.actions_term = target.raft.current_term;
            target.actions_term_since_ns = now;
        }
        const leader: action_workload.Leader = .{ .now_ns = now, .term_since_ns = target.actions_term_since_ns, .long_values = self.scenario.memory_share == 0 };
        const op_id = self.workload.next_op_id;
        const made = action_workload.make(&target.actions, leader, self.action_prng.random(), op_id, self.action_buf, self.scenario.payload_max) orelse return;
        const id = try self.workload.nextActionOp(made.entry_type, made.payload);
        std.debug.assert(id == op_id);
        std.debug.assert(target.raft.leaderReady());
        const res = target.raft.propose(made.entry_type, 0, made.payload) catch return;
        self.workload.recordProposal(id, target.id, res.term, res.index);
        try self.pending_ops.append(self.allocator, id);
    }

    /// The default namespace's quota set as an alter on shard 0 sets it, to
    /// figures near a few runs' reserves, none or the default; or this
    /// leader's binds of the parts its walk finds due, as a shard's leader
    /// proposes them (`quota_walk`). One group stands for every shard: the
    /// part is the whole quota.
    /// An access entry, as shard 0's admin ops will propose one: ids from
    /// the leader's applied rows, now and then a stale, reserved or wrong
    /// one, so the machine's named refusals are met too.
    fn submitAccessOp(self: *Simulator, target: *SimNode) !void {
        if (!target.raft.leaderReady()) {
            self.leader_not_ready_refused += 1;
            return;
        }
        const A = families.Access;
        const ae = access_entries;
        const r = self.action_prng.random();
        const rd = target.access.read();
        const m = access_machine.meta(rd) catch unreachable;
        // Mostly an id given; now and then 0 or the next, never given.
        const any_p = if (r.uintLessThan(u8, 8) == 0) r.uintLessThan(u64, m.next_principal_id + 1) else r.intRangeLessThan(u64, 1, @max(2, m.next_principal_id));
        const any_k = if (m.admin_key_id != 0 and r.uintLessThan(u8, 16) == 0) m.admin_key_id else if (r.uintLessThan(u8, 8) == 0) r.uintLessThan(u64, m.next_key_id + 1) else r.intRangeLessThan(u64, 1, @max(2, m.next_key_id));
        const buf = self.action_buf;
        const payload: []const u8, const etype: entry_mod.EntryType = switch (r.uintLessThan(u8, 17)) {
            0...2 => blk: {
                const id: u64 = switch (r.uintLessThan(u8, 10)) {
                    0 => access_machine.SYSTEM,
                    1 => m.next_principal_id -| 1,
                    else => m.next_principal_id,
                };
                // A name of its own, but now and then one another took.
                var nb: [24]u8 = undefined;
                const name = std.fmt.bufPrint(&nb, "p{d}", .{if (r.uintLessThan(u8, 8) == 0) any_p else id}) catch unreachable;
                var gb: [4 * ae.Grant.max_size]u8 = undefined;
                var w: schema.Writer = .{ .buf = &gb };
                const n = r.uintAtMost(u8, 3);
                for (0..n) |_| ae.Grant.encode(&w, .{ .role = @fromBackingInt(@intCast(r.intRangeAtMost(u8, 1, 3))), .pattern = A.PATTERNS[r.uintLessThan(usize, A.PATTERNS.len)] }) catch return;
                break :blk .{ ae.PrincipalCreate.encodeInto(buf, .{ .principal_id = id, .name = name, .grants = .{ .bytes = w.written(), .count = n } }) catch return, .access_principal_create };
            },
            3...5 => blk: {
                const id = if (r.uintLessThan(u8, 8) == 0) m.next_key_id -| 1 else m.next_key_id;
                const s = A.sha(id);
                break :blk .{ ae.KeyCreate.encodeInto(buf, .{ .key_id = id, .principal_id = any_p, .sha256 = &s }) catch return, .access_key_create };
            },
            6...7 => blk: {
                const owner = if (access_machine.key(rd, any_k) catch unreachable) |k| (if (r.uintLessThan(u8, 8) == 0) k.principal_id + 1 else k.principal_id) else any_p;
                break :blk .{ ae.KeyRevoke.encodeInto(buf, .{ .key_id = any_k, .principal_id = owner }) catch return, .access_key_revoke };
            },
            8 => blk: {
                // Mostly its own hash, now and then another key's.
                const s = A.sha(if (r.uintLessThan(u8, 8) == 0) any_k +% 1 else any_k);
                break :blk .{ ae.KeyDelete.encodeInto(buf, .{ .key_id = any_k, .sha256 = &s }) catch return, .access_key_delete };
            },
            9...10 => .{ ae.GrantSet.encodeInto(buf, .{ .principal_id = any_p, .role = @fromBackingInt(@intCast(r.intRangeAtMost(u8, 1, 3))), .pattern = A.PATTERNS[r.uintLessThan(usize, A.PATTERNS.len)] }) catch return, .access_grant },
            11...12 => .{ ae.Ungrant.encodeInto(buf, .{ .principal_id = any_p, .pattern = A.PATTERNS[r.uintLessThan(usize, A.PATTERNS.len)] }) catch return, .access_ungrant },
            // A node's first admin, its key its own: proposed whether or not
            // one is made, as leaders that never heard of each other's do.
            16 => blk: {
                const key_id = access_machine.OFF_SERVER_FIRST + target.id + 16 * r.uintLessThan(u64, 4);
                const s = A.sha(key_id);
                break :blk .{ ae.AuthInit.encodeInto(buf, .{ .principal_id = m.next_principal_id, .key_id = key_id, .sha256 = &s }) catch return, .access_auth_init };
            },
            13...14 => .{ ae.Enable.encodeInto(buf, .{ .principal_id = any_p, .enabled = r.boolean() }) catch return, .access_principal_enable },
            else => blk: {
                // Mostly one that can go (no live key, no grant), so
                // deletes are met applied as well as refused.
                var pid = any_p;
                if (r.uintLessThan(u8, 4) != 0) {
                    var it = rd.range(access_machine.PrincipalFam, "");
                    while (it.next() catch null) |rec| if (rec.value.v.live_keys == 0 and rec.value.v.grants == 0) {
                        pid = std.mem.readInt(u64, rec.key[1..9], .big);
                        break;
                    };
                }
                const name = if (access_machine.principal(rd, pid) catch unreachable) |p| p.name else "p0";
                break :blk .{ ae.PrincipalDelete.encodeInto(buf, .{ .principal_id = pid, .name = name }) catch return, .access_principal_delete };
            },
        };
        const id = try self.workload.nextActionOp(etype, payload);
        const res = target.raft.propose(etype, 0, payload) catch return;
        self.workload.recordProposal(id, target.id, res.term, res.index);
        try self.pending_ops.append(self.allocator, id);
    }

    fn submitQuotaOp(self: *Simulator, target: *SimNode) !void {
        if (!target.raft.leaderReady()) {
            self.leader_not_ready_refused += 1;
            return;
        }
        const r = self.action_prng.random();
        const payload: []const u8, const etype: entry_mod.EntryType = if (r.boolean()) blk: {
            const floor = @import("../budget/history_reserve.zig").PART_FLOOR;
            const figures = [_]u64{ floor, floor + floor / 2, 2 * floor, 4 * floor, 1 << 22 };
            const k = r.uintLessThan(u8, 10);
            const mode: @import("../protocol/namespace_ops.zig").QuotaMode = if (k == 0) .none else if (k == 1) .default else .bytes;
            const bytes: u64 = if (mode == .bytes) figures[r.uintLessThan(usize, figures.len)] else 0;
            const out = namespace_entries.Alter.encodeInto(self.action_buf, .{ .name = "default", .mode = mode, .bytes = bytes }) catch return;
            break :blk .{ out, .namespace_alter };
        } else blk: {
            const Item = settings_entries.QuotaItem;
            var items: [settings_entries.MAX_QUOTA_BINDS]Item.Value = undefined;
            // Now and then a part either side of the workflow runs'
            // in-flight history, below any quota an alter can set: a run's history
            // here is far smaller than the floor, and this is how the step
            // hold, the usage arm and their rules are met. The walk binds
            // the published part again after it.
            const wf_read: @import("../contract/view.zig").ReadView = .{ .store = &target.wf_defs.store };
            const hq = @import("../budget/history_quota.zig");
            const bound = settings_machine.boundQuota(wf_read, .default);
            const n: usize = if (bound != null and r.uintLessThan(u8, 3) == 0) blk2: {
                items[0] = .{ .ns = @import("../namespace/table.zig").Id.default.int(), .part_bytes = @max(1, if (r.boolean()) hq.inFlight(wf_read, .default) +| r.uintLessThan(u64, 16 * 1024) else hq.inFlight(wf_read, .default) -| r.uintLessThan(u64, 4 * 1024)), .published_index = bound.?.published_index };
                break :blk2 1;
            } else target.quota_walk.due(target.ns.handler.table, .{ .store = &target.actions.store }, target.raft.current_term, 1, &items);
            if (n == 0) return;
            var ib: [settings_entries.MAX_QUOTA_BINDS * Item.max_size]u8 = undefined;
            var w: schema.Writer = .{ .buf = &ib };
            for (items[0..n]) |it| Item.encode(&w, it) catch return;
            const out = settings_machine.SetQuotaBind.encodeInto(self.action_buf, .{ .items = .{ .bytes = w.written(), .count = @intCast(n) } }) catch return;
            break :blk .{ out, .settings_quota_bind };
        };
        const id = try self.workload.nextActionOp(etype, payload);
        const res = target.raft.propose(etype, 0, payload) catch return;
        if (etype == .namespace_alter) self.quota_alters += 1 else self.quota_binds += 1;
        self.workload.recordProposal(id, target.id, res.term, res.index);
        try self.pending_ops.append(self.allocator, id);
    }

    /// The most admissions any one replica refused at the quota in its
    /// life: a run's evidence that the arms were met.
    pub fn quotaRefusals(self: *const Simulator) u64 {
        var most: u64 = 0;
        for (self.nodes) |*node| most = @max(most, node.actions.store.quota_refusals + node.wf_defs.store.quota_refusals);
        return most;
    }

    /// The most times any one replica's workflow runs reached their part
    /// and were held there: a run's evidence the step hold's rule was met.
    pub fn quotaHeld(self: *const Simulator) u64 {
        var most: u64 = 0;
        for (self.nodes) |*node| most = @max(most, node.wf_runs.quota_crossings);
        return most;
    }

    /// A queue entry, made from the leader's own applied queue state as its
    /// handler would make it.
    fn submitQueueOp(self: *Simulator, target: *SimNode) !void {
        // Same LEADER_NOT_READY refusal as submitOps: do not draw or propose a
        // queue op while the target leader is still applying earlier terms.
        if (!target.raft.leaderReady()) {
            self.leader_not_ready_refused += 1;
            return;
        }
        const now = target.raft.wall_clock.read();
        if (target.queues_term != target.raft.current_term) {
            target.queues_term = target.raft.current_term;
            target.queues_term_since_ns = now;
        }
        const leader: action_workload.Leader = .{ .now_ns = now, .term_since_ns = target.queues_term_since_ns, .term = target.raft.current_term };
        const op_id = self.workload.next_op_id;
        const made = queue_workload.make(&target.queues, leader, self.action_prng.random(), op_id, self.action_buf, self.scenario.payload_max) orelse return;
        const id = try self.workload.nextActionOp(made.entry_type, made.payload);
        std.debug.assert(id == op_id);
        std.debug.assert(target.raft.leaderReady());
        const res = target.raft.propose(made.entry_type, 0, made.payload) catch return;
        self.workload.recordProposal(id, target.id, res.term, res.index);
        try self.pending_ops.append(self.allocator, id);
    }

    /// A processing job entry, as a client's request to a handler proposes it.
    fn submitJobOp(self: *Simulator, target: *SimNode) !void {
        if (!target.raft.leaderReady()) {
            self.leader_not_ready_refused += 1;
            return;
        }
        const op_id = self.workload.next_op_id;
        const made = processing_family.make(self.action_prng.random(), self.action_buf) orelse return;
        const id = try self.workload.nextActionOp(made.entry_type, made.payload);
        std.debug.assert(id == op_id);
        const res = target.raft.propose(made.entry_type, 0, made.payload) catch return;
        self.workload.recordProposal(id, target.id, res.term, res.index);
        try self.pending_ops.append(self.allocator, id);
    }

    /// A workflow definition or run entry, as a client's request to a
    /// handler, the leader's own duties, or a parent's call proposes it.
    fn submitWorkflowDefOp(self: *Simulator, target: *SimNode) !void {
        if (!target.raft.leaderReady()) {
            self.leader_not_ready_refused += 1;
            return;
        }
        const op_id = self.workload.next_op_id;
        // Runs more than definitions: a run's entries depend on how its
        // workflow stands.
        const made: workflow_defs_family.Made = if (self.action_prng.random().uintLessThan(u8, 100) < 65) blk: {
            const m = workflow_runs_family.make(self.action_prng.random(), self.runs_buf, &target.wf_runs, &target.wf_defs.store, self.scenario.log_capacity >= LARGE_RING) orelse return;
            break :blk .{ .entry_type = m.entry_type, .payload = m.payload };
        } else workflow_defs_family.make(self.action_prng.random(), self.action_buf) orelse return;
        const id = try self.workload.nextActionOp(made.entry_type, made.payload);
        std.debug.assert(id == op_id);
        const res = target.raft.propose(made.entry_type, 0, made.payload) catch return;
        self.workload.recordProposal(id, target.id, res.term, res.index);
        try self.pending_ops.append(self.allocator, id);
    }

    /// A KV entry of keys that go (`kv_reap_workload`): a reap made from the
    /// leader's own applied store at its clock, as its reap duty makes one.
    fn submitKvReapOp(self: *Simulator, target: *SimNode) !void {
        if (!target.raft.leaderReady()) {
            self.leader_not_ready_refused += 1;
            return;
        }
        const made = kv_reap_workload.make(self.action_prng.random(), self.action_buf, &target.kv.store, target.raft.wall_clock.read()) orelse return;
        const id = try self.workload.nextActionOp(made.entry_type, made.payload);
        const res = target.raft.propose(made.entry_type, 0, made.payload) catch return;
        self.workload.recordProposal(id, target.id, res.term, res.index);
        try self.pending_ops.append(self.allocator, id);
    }

    /// A consumer-group or stream entry, made from the leader's own applied
    /// group state and stream as its handlers would make it.
    fn submitGroupOp(self: *Simulator, target: *SimNode) !void {
        if (!target.raft.leaderReady()) {
            self.leader_not_ready_refused += 1;
            return;
        }
        // The log's clock, which stamps the entry: a lease past half by it is
        // past half where it applies, whatever the leader's wall clock says.
        const now = target.raft.now();
        if (target.groups_term != target.raft.current_term) {
            target.groups_term = target.raft.current_term;
            target.groups_term_since_ns = now;
        }
        const leader: action_workload.Leader = .{ .now_ns = now, .term_since_ns = target.groups_term_since_ns, .term = target.raft.current_term };
        const made = group_workload.make(&target.groups, &target.queues.store, leader, self.action_prng.random(), self.action_buf, self.scenario.payload_max) orelse return;
        const id = try self.workload.nextActionOp(made.entry_type, made.payload);
        std.debug.assert(target.raft.leaderReady());
        const res = target.raft.propose(made.entry_type, made.flags, made.payload) catch return;
        self.workload.recordProposal(id, target.id, res.term, res.index);
        try self.pending_ops.append(self.allocator, id);
    }

    /// A batch's conditions are on a key only it writes, so the entry alone says
    /// how they come out, on every replica alike.
    fn checkBatchAnswer(self: *Simulator, node: *SimNode, e: *const entry_mod.Entry, idx: u64, first: bool, effect: families.Kv.Effect) void {
        if (e.header.entry_type != @backingInt(entry_mod.EntryType.kv_batch)) return;
        const answer = Workload.batchAnswer(e.payload) orelse return;
        if (effect == .memory_refused) return;
        const refused = effect == .batch_condition_refused;
        // `Kv.apply` judges the reason and op of what the machine refuses, so
        // `.staged_refused` on a batch that must refuse is a mutant refusing early.
        const wrong = if (answer == .holds) refused else !refused and effect != .staged_refused;
        if (wrong) self.checker.fail(.{
            .invariant = .applied_integrity,
            .node = node.id,
            .index = idx,
            .tick = self.now,
            .detail = if (refused) "the KV machine refused a batch for a condition that holds" else "the KV machine didn't refuse a batch for a condition that can't hold",
        });
        if (first and !refused and answer == .holds) self.kv_counts.batch_conditions_held += 1;
    }

    /// What a batch did at this replica, after the machine answered: one it
    /// refused reached nothing. Its proposer's limit is checked either way.
    fn countTxn(self: *Simulator, node: *SimNode, e: *const entry_mod.Entry, idx: u64, first: bool, live: bool, effect: families.Kv.Effect, txns_before: i64) void {
        const c = &self.txn_counts;
        const ops = kv_entries.batchOpCount(e.payload);
        if (self.workload.opIdAt(e.header.term, idx, e.header.entry_type, e.payload)) |id| {
            const proposer = self.workload.ops.items[id].proposer;
            if (proposer != 0 and ops > self.scenario.txnLimit(proposer)) self.checker.fail(.{
                .invariant = .txn_gate,
                .node = node.id,
                .index = idx,
                .tick = self.now,
                .detail = "a leader proposed a batch above its own transaction limit",
            });
        }
        // Past its share: refused whatever it holds, which the memory
        // checker judges.
        if (effect == .memory_refused) return;
        if (effect == .staged_refused or effect == .refused or effect == .batch_condition_refused) {
            if (first) c.machine_refused += 1;
            // The planted refusal diverges a replica, which is the checksums'
            // to catch, not this check's.
            if (self.options.family_mutant != .kv_refuses_over_own_limit and !Workload.txnCanRefuse(e.payload)) self.checker.fail(.{
                .invariant = .applied_integrity,
                .node = node.id,
                .index = idx,
                .tick = self.now,
                .detail = "the KV machine refused a batch none of whose ops can be refused",
            });
            return;
        }
        if (node.kv.counter(workload_mod.TXN_APPLIED_STORED_KEY) != txns_before + 1) self.checker.fail(.{
            .invariant = .applied_integrity,
            .node = node.id,
            .index = idx,
            .tick = self.now,
            .detail = "the KV machine applied a batch without reaching its last op",
        });
        const large = ops > limits.MAX_OPS_PER_TXN / 2;
        if (first) {
            c.applied += 1;
            if (ops > limits.DEFAULT_MAX_OPS_PER_TXN) c.over_default += 1;
            if (large) c.over_half += 1;
            c.largest = @max(c.largest, ops);
        }
        if (large and !live) c.large_replayed += 1;
        if (ops <= self.scenario.txnLimit(node.id)) return;
        if (!live) {
            c.over_own_replayed += 1;
            return;
        }
        c.over_own_live += 1;
        if (large) c.large_over_own_live += 1;
        if (node.raft.role == .leader and e.header.term < node.raft.current_term) {
            c.over_own_across_leaders += 1;
            if (large) c.large_across_leaders += 1;
        }
    }

    /// A workload create, proposed as shard 0's leader proposes one: the
    /// handler chooses its id, and refuses it while the leader is still
    /// applying an earlier term's entries.
    fn submitCreate(self: *Simulator, target: *SimNode, op_id: u64, synthesized: []const u8) !void {
        var diag: @import("../protocol/schema.zig").Diagnostic = .{};
        const c = namespace_entries.Create.decodeAll(synthesized, &diag) catch unreachable;
        var name_buf: [64]u8 = undefined;
        const name = name_buf[0..c.name.len];
        @memcpy(name, c.name);
        if (target.families_stale) {
            self.ns_submits.stale_host += 1;
            self.workload.markRefused(op_id);
            return;
        }
        // The mutants: Raft says ready whatever the leader has applied, or
        // once it has committed every earlier term's entry.
        const ready_index = target.raft.ready_index;
        defer target.raft.ready_index = ready_index;
        switch (self.options.family_mutant) {
            .ns_ungated => target.raft.ready_index = 0,
            .ns_ready_on_commit => if (target.raft.commit_index >= ready_index) {
                target.raft.ready_index = 0;
            },
            else => {},
        }
        const ready = target.raft.leaderReady();
        const creator: @import("../namespace/machine.zig").Creator = switch (op_id % 8) {
            0 => .admin,
            1 => .unnamed,
            2 => .{ .principal = 2 },
            // Most to one, so that a longer run meets its limit.
            else => .{ .principal = 1 },
        };
        // The mutant: a leader doesn't count what it has in flight.
        if (self.options.family_mutant == .ns_limit_skips_in_flight) {
            var it = target.ns.handler.pending_creates.valueIterator();
            while (it.next()) |p| p.principal = null;
        }
        const res = switch (target.ns.handler.proposeCreateOn(&target.raft, name, creator)) {
            .proposed => |res| res,
            .refused => |r| {
                const counted = if (std.mem.eql(u8, r.message, NamespaceHandler.CATCHING_UP_MESSAGE)) &self.ns_submits.catching_up else if (std.mem.eql(u8, r.message, NamespaceHandler.PRINCIPAL_LIMIT_MESSAGE)) &self.ns_submits.at_limit else &self.ns_submits.refused;
                counted.* += 1;
                self.workload.markRefused(op_id);
                return;
            },
            .failed => {
                self.ns_submits.refused += 1;
                self.workload.markRefused(op_id);
                return;
            },
        };
        self.ns_submits.proposed += 1;
        const e = target.raft.log.getEntryCopy(res.index, self.apply_buf).?;
        self.workload.recordPayload(op_id, e.payload);
        self.workload.recordProposal(op_id, target.id, res.term, res.index);
        try self.ns_ready.put(self.allocator, op_id, ready);
        try self.pending_ops.append(self.allocator, op_id);
    }

    fn isIsolated(self: *const Simulator, id: NodeId) bool {
        return self.net.isolated[id - 1];
    }

    fn ackSweep(self: *Simulator) !void {
        var i: usize = 0;
        while (i < self.pending_ops.items.len) {
            const op_id = self.pending_ops.items[i];
            const op = self.workload.ops.items[op_id];
            const proposer = self.node_(op.proposer);
            if (!proposer.up) {
                i += 1;
                continue;
            }
            const t = proposer.raft.log.entryTerm(op.index);
            if (t != null and t.? != op.term) {
                // A conflicting term overwrote the slot before commit.
                self.workload.markLost(op_id);
                _ = self.pending_ops.swapRemove(i);
                continue;
            }
            if (t != null and proposer.raft.commit_index >= op.index) {
                self.workload.ack(op_id);
                try self.acked_at.put(self.allocator, op_id, self.now);
                self.max_acked_index = @max(self.max_acked_index, op.index);
                _ = self.pending_ops.swapRemove(i);
                continue;
            }
            i += 1;
        }
    }

    // ── Apply loop ─────────────────────────────────────────────────────

    fn applyAll(self: *Simulator) void {
        for (self.nodes) |*node| {
            if (node.up) self.applyCommitted(node);
        }
    }

    /// A committed entry's effect on this node's model: the checker's view,
    /// the committed config, and the families' state. Shared by live apply
    /// and the restart-prefix replay (through `replayOneEntry`) so an entry
    /// reaches the checker the same way whichever path applied it. The stamp
    /// bookkeeping (noteApplied) and last_applied stay with each caller, since
    /// live and replay carry the stamp differently.
    fn applyEntryModel(self: *Simulator, node: *SimNode, e: *const entry_mod.Entry, idx: u64, is_op: bool) void {
        while (node.applied_ticks.items.len < idx) node.applied_ticks.append(self.allocator, 0) catch @panic("sim OOM");
        node.applied_ticks.items[idx - 1] = self.now;
        const learned_at = if (plant.is(.erasure_from_apply)) self.now else if (idx <= node.learned.ticks.items.len) @min(self.now, node.learned.ticks.items[idx - 1]) else self.now;
        self.checker.onApply(&self.workload, node.id, idx, e.header.term, e.header.entry_type, e.payload, is_op, self.now, learned_at, self.latest_crash_at);
        // A config applied is committed, as production's applier records it.
        if (e.header.entry_type == @backingInt(entry_mod.EntryType.raft_config)) {
            if (membership.decode(e.payload)) |cfg| {
                // Each committed config follows from the one before: what one
                // change at a time, after an own-term commit, is there to
                // guarantee.
                if (node.applied_config.member_count > 0) {
                    // Who proposed is not in the entry: a lone voter's own
                    // two-at-once step passes here, and `proposeConfig` checks
                    // the proposer.
                    var lone: [membership.MAX_MEMBERS]u32 = undefined;
                    const prev_voters = node.applied_config.voterIds(&lone);
                    const proposer: u32 = if (prev_voters.len == 1) prev_voters[0] else 0;
                    if (membership.checkChange(&node.applied_config, &cfg, proposer)) |why| self.checker.fail(.{
                        .invariant = .config_safety,
                        .node = node.id,
                        .index = idx,
                        .tick = self.now,
                        .detail = why.message(),
                    });
                }
                node.applied_config = cfg;
                node.raft.commitMembership(&cfg, idx);
                node.raft.recordConfig(idx, e.header.term, &cfg);
            }
        }
        self.applyFamilies(node, e, idx, is_op);
    }

    /// The host's apply: with sync durability the log is flushed and the
    /// node told so first, as the shard does before every apply — a
    /// leader's own copy counts toward commit only once on disk.
    fn applyCommitted(self: *Simulator, node: *SimNode) void {
        // A diverged node's log contradicts history it already applied (an async
        // rewind took the leader's past its committed tail); it applies nothing
        // more, as production's applyThrough returns on self.replica.diverged.
        // Re-applying over the cut is what would stamp an entry before the one
        // this node lost.
        if (node.replica.diverged) return;
        if (self.scenario.durability == .sync) {
            node.disk.flush();
            node.raft.markDurable(node.raft.log.lastIndex());
        }
        node.learned.note(self.allocator, node.raft.commit_index, node.raft.committed_conflicts, node.raft.conflict_index, self.now) catch @panic("sim OOM");
        // Paused only while faults run: convergence applies everything.
        if (self.phase == .safety and node.apply_paused_until > self.now) return;
        node.disk.applying = true;
        defer node.disk.applying = false;
        if (node.halted_at != 0 and !self.resumeIfSkipped(node)) return;
        {
            while (node.raft.last_applied < node.raft.commit_index) {
                const idx = node.raft.last_applied + 1;
                // Never bare getEntry (the wrap-null trap). A restarted
                // node's durable log can exceed its ring; the log reads the
                // rest from the disk itself.
                const e = node.raft.log.getEntryCopy(idx, self.apply_buf) orelse {
                    self.apply_stalls += 1;
                    break;
                };
                // The group's own entries (noops, configs) are history too,
                // but carry no workload op.
                // An entry a repair skips is passed over: it applies nothing.
                const passed_over = node.skipped and self.halt != null and idx == self.halt.?.index;
                const is_op = !passed_over and e.header.entry_type != @backingInt(entry_mod.EntryType.raft_noop) and e.header.entry_type != @backingInt(entry_mod.EntryType.raft_config) and e.header.entry_type != @backingInt(entry_mod.EntryType.repair_skip);
                if (is_op and self.scenario.halt_op != 0 and self.workload.opIdAt(e.header.term, idx, e.header.entry_type, e.payload) == self.scenario.halt_op - 1) {
                    self.haltNode(node, &e);
                    break;
                }
                // The same rule production halts a live apply on (applyThrough):
                // a committed entry's stamp never falls at or before the last
                // applied one's, a skip excepted. Production halts as a defence
                // against a Flo bug; the sim's job is to find it, so it fails the
                // checker on the condition instead. A passed-over entry neither
                // checks nor moves the stamp, as applyThrough's skip path
                // continues past it.
                if (!passed_over) {
                    if (node.raft.applied_stamp != 0 and e.header.timestamp_ns <= node.raft.applied_stamp and !replay.isSkip(&e)) self.checker.fail(.{
                        .invariant = .stamp_order,
                        .node = node.id,
                        .index = idx,
                        .tick = self.now,
                        .detail = "committed entry stamped no later than the one before it",
                    });
                    node.raft.noteApplied(e.header.timestamp_ns);
                }
                self.applyEntryModel(node, &e, idx, is_op);
                node.raft.last_applied = idx;
                if (self.snapshotsOn(node) and self.snapshot_prng.random().uintLessThan(u16, 1000) < self.scenario.snapshot_permille) self.takeSnapshot(node);
            }
        }
    }

    /// The families' apply, then their state for the checker.
    fn applyFamilies(self: *Simulator, node: *SimNode, e: *const entry_mod.Entry, idx: u64, is_op: bool) void {
        if (idx <= node.families_index) node.families_stale = true;
        node.families_index = idx;
        if (node.families_stale) return;
        const step = [2]u64{ e.header.term, std.hash.Wyhash.hash(HASH_SEED, e.payload) };
        node.history = std.hash.Wyhash.hash(node.history, std.mem.asBytes(&step));
        const live = idx > node.replay_through;
        const mutant = self.options.family_mutant;
        const replica: families.Replica = .{
            .mutant = mutant,
            .node_now = self.nodeNow(node),
            .node_wall_ns = node.wall_ns,
            .leader = node.raft.role == .leader,
            .live = live,
            .txn_limit = if (self.scenario.hasTxnLimits()) self.scenario.txnLimit(node.id) else 0,
        };
        if (is_op and families.Counter.owns(e.header.entry_type)) _ = node.counter.apply(self.allocator, e, replica);
        if (is_op) if (self.extension) |x| if (x.owns(e.header.entry_type)) x.apply(x.ctx, node.id, e);
        // Counted where the first replica reaches the index, so an entry
        // counts once, not once per replica and replay.
        const first = idx > self.checker.states.items.len or self.checker.states.items[idx - 1] == null;
        const is_txn = is_op and self.scenario.hasTxnLimits() and e.header.entry_type == @backingInt(entry_mod.EntryType.kv_batch);
        const txns_before = if (is_txn) node.kv.counter(workload_mod.TXN_APPLIED_STORED_KEY) else 0;
        if (is_op and families.Kv.owns(e.header.entry_type)) if (node.kv.apply(e, replica)) |effect| {
            if (first) self.kv_counts.count(effect);
            self.checkBatchAnswer(node, e, idx, first, effect);
            if (is_txn) self.countTxn(node, e, idx, first, live, effect, txns_before);
        } else |err| self.checker.fail(switch (err) {
            error.RefusalChangedState => .{
                .invariant = .refusal_wrote,
                .node = node.id,
                .index = idx,
                .tick = self.now,
                .detail = "a KV entry the machine refused changed a family",
            },
            error.BatchRefusedWrong => .{
                .invariant = .applied_integrity,
                .node = node.id,
                .index = idx,
                .tick = self.now,
                .detail = "the KV machine refused a batch for another reason or op than its entry says",
            },
            error.ConditionDecidedWrong => .{
                .invariant = .applied_integrity,
                .node = node.id,
                .index = idx,
                .tick = self.now,
                .detail = "the KV machine decided a put's condition other than its key says",
            },
            error.ReapRuleBroken => .{
                .invariant = .kv_reap_rule,
                .node = node.id,
                .index = idx,
                .tick = self.now,
                .detail = node.kv.reap_broke orelse "a KV reap rule broke",
            },
            else => .{
                .invariant = .applied_integrity,
                .node = node.id,
                .index = idx,
                .tick = self.now,
                .detail = "the KV machine failed a workload entry it should apply",
            },
        });
        if (is_op and families.Actions.owns(e.header.entry_type)) if (node.actions.apply(e, replica)) |effect| {
            if (first) self.action_counts.count(effect);
            if (effect.broke) |why| self.checker.fail(.{ .invariant = .action_rule, .node = node.id, .index = idx, .tick = self.now, .detail = why });
        } else |err| self.checker.fail(switch (err) {
            error.RefusalChangedState => .{
                .invariant = .refusal_wrote,
                .node = node.id,
                .index = idx,
                .tick = self.now,
                .detail = "an action entry the machine refused changed a family",
            },
            else => .{
                .invariant = .applied_integrity,
                .node = node.id,
                .index = idx,
                .tick = self.now,
                .detail = "the actions machine failed a workload entry it should apply",
            },
        });
        if (is_op and families.Queues.owns(e.header.entry_type)) if (node.queues.apply(e, replica)) |effect| {
            if (first) self.queue_counts.count(effect);
            if (effect.broke) |why| self.checker.fail(.{ .invariant = .queue_rule, .node = node.id, .index = idx, .tick = self.now, .detail = why });
        } else |err| self.checker.fail(switch (err) {
            error.RefusalChangedState => .{
                .invariant = .refusal_wrote,
                .node = node.id,
                .index = idx,
                .tick = self.now,
                .detail = "a queue entry the machine refused changed a family",
            },
            else => .{
                .invariant = .applied_integrity,
                .node = node.id,
                .index = idx,
                .tick = self.now,
                .detail = "the queue machine failed a workload entry it should apply",
            },
        });
        if (is_op and families.Jobs.owns(e.header.entry_type)) if (node.jobs.apply(e, replica)) |effect| {
            if (first) self.job_counts.count(effect);
            if (effect.broke) |why| self.checker.fail(.{ .invariant = .processing_rule, .node = node.id, .index = idx, .tick = self.now, .detail = why });
        } else |err| self.checker.fail(switch (err) {
            error.RefusalChangedState => .{
                .invariant = .refusal_wrote,
                .node = node.id,
                .index = idx,
                .tick = self.now,
                .detail = "a job entry the machine refused changed a family",
            },
            else => .{
                .invariant = .applied_integrity,
                .node = node.id,
                .index = idx,
                .tick = self.now,
                .detail = "the processing machine failed a workload entry it should apply",
            },
        });
        if (is_op and workflow_defs_family.WorkflowDefs.owns(e.header.entry_type)) if (node.wf_defs.apply(e)) |effect| {
            if (first) self.wf_def_counts.count(effect);
            if (first and effect.memory) self.wf_run_counts.classes[@backingInt(workflow_runs_family.WorkflowRuns.Class.create_held)] += 1;
            if (effect.broke) |why| self.checker.fail(.{ .invariant = .workflow_rule, .node = node.id, .index = idx, .tick = self.now, .detail = why });
        } else |err| self.checker.fail(switch (err) {
            error.RefusalChangedState => .{
                .invariant = .refusal_wrote,
                .node = node.id,
                .index = idx,
                .tick = self.now,
                .detail = "a workflow definition entry the machine refused changed a family",
            },
            else => .{
                .invariant = .applied_integrity,
                .node = node.id,
                .index = idx,
                .tick = self.now,
                .detail = "the definitions machine failed a workload entry it should apply",
            },
        });
        if (is_op and workflow_runs_family.WorkflowRuns.owns(e.header.entry_type)) if (node.wf_runs.apply(&node.wf_defs.store, &node.wf_defs, e)) |effect| {
            if (first) self.wf_run_counts.count(effect);
            if (effect.broke) |why| self.checker.fail(.{ .invariant = .workflow_run_rule, .node = node.id, .index = idx, .tick = self.now, .detail = why });
        } else |err| self.checker.fail(switch (err) {
            error.RefusalChangedState => .{
                .invariant = .refusal_wrote,
                .node = node.id,
                .index = idx,
                .tick = self.now,
                .detail = "a workflow run entry the machine refused changed a family",
            },
            else => .{
                .invariant = .applied_integrity,
                .node = node.id,
                .index = idx,
                .tick = self.now,
                .detail = "the runs machine failed a workload entry it should apply",
            },
        });
        if (is_op and group_family.ConsumerGroups.ownsEntry(e.header.entry_type, e.payload)) if (node.groups.apply(&node.queues.store, e, replica)) |effect| {
            if (first) self.group_counts.count(effect);
            if (effect.broke) |why| self.checker.fail(.{ .invariant = .group_rule, .node = node.id, .index = idx, .tick = self.now, .detail = why });
        } else |err| self.checker.fail(switch (err) {
            error.RefusalChangedState => .{
                .invariant = .refusal_wrote,
                .node = node.id,
                .index = idx,
                .tick = self.now,
                .detail = "a group entry the machine refused changed a family",
            },
            else => .{
                .invariant = .applied_integrity,
                .node = node.id,
                .index = idx,
                .tick = self.now,
                .detail = "the group machine failed a workload entry it should apply",
            },
        });
        // The quota's own entries: an alter on shard 0, published to the
        // table, and a bind on every store a shard's machines share.
        if (is_op and e.header.entry_type == @backingInt(entry_mod.EntryType.namespace_alter)) node.ns.applyAlter(e) catch self.checker.fail(.{ .invariant = .applied_integrity, .node = node.id, .index = idx, .tick = self.now, .detail = "the namespaces machine failed a quota alter" });
        if (is_op and e.header.entry_type == @backingInt(entry_mod.EntryType.settings_quota_bind)) {
            families.applyQuotaBind(&node.actions.store, &node.actions.scratch, e) catch self.checker.fail(.{ .invariant = .applied_integrity, .node = node.id, .index = idx, .tick = self.now, .detail = "the settings machine failed a quota bind" });
            families.applyQuotaBind(&node.wf_defs.store, &node.wf_defs.scratch, e) catch self.checker.fail(.{ .invariant = .applied_integrity, .node = node.id, .index = idx, .tick = self.now, .detail = "the settings machine failed a quota bind" });
        }
        if (is_op and families.Access.owns(e.header.entry_type)) if (node.access.apply(e, self.options.family_mutant)) |effect| {
            if (node.access.rule()) |why| self.checker.fail(.{ .invariant = .access_rule, .node = node.id, .index = idx, .tick = self.now, .detail = why });
            if (node.access.copyBroke(idx)) |why| self.checker.fail(.{ .invariant = .access_copy, .node = node.id, .index = idx, .tick = self.now, .detail = why });
            if (!(self.access_seen.getOrPut(self.allocator, std.hash.Wyhash.hash(idx, e.payload) ^ e.header.entry_type) catch @panic("sim OOM")).found_existing) {
                switch (effect) {
                    .applied => self.access_counts.applied += 1,
                    .refused => self.access_counts.refused += 1,
                }
                if (effect == .applied and e.header.entry_type == @backingInt(entry_mod.EntryType.access_key_revoke)) self.access_counts.revokes += 1;
                if (effect == .applied and e.header.entry_type == @backingInt(entry_mod.EntryType.access_principal_delete)) self.access_counts.principal_deletes += 1;
                if (e.header.entry_type == @backingInt(entry_mod.EntryType.access_auth_init)) {
                    if (effect == .applied) self.access_counts.inits += 1 else self.access_counts.inits_refused += 1;
                }
            }
        } else |_| self.checker.fail(.{ .invariant = .applied_integrity, .node = node.id, .index = idx, .tick = self.now, .detail = "the access machine failed an entry it should refuse by name or apply" });
        if (is_op and families.Namespaces.owns(e.header.entry_type)) if (node.ns.apply(e, self.options.family_mutant)) |effect| {
            if (node.ns.rule()) |why| self.checker.fail(.{ .invariant = .ns_rule, .node = node.id, .index = idx, .tick = self.now, .detail = why });
            const first_entry = !(self.ns_seen.getOrPut(self.allocator, .{ idx, std.hash.Wyhash.hash(HASH_SEED, e.payload) }) catch @panic("sim OOM")).found_existing;
            // A refused create may have spent the id its leader chose, so the
            // ids stay dense only while none is refused.
            if (first_entry and effect == .past_next and self.ns_counts.refusals == 0 and self.ns_counts.stale_ids == 0) self.checker.fail(.{
                .invariant = .ns_dense_id,
                .node = node.id,
                .index = idx,
                .tick = self.now,
                .detail = "a namespace create took an id past the next free one",
            });
            if (first_entry) self.ns_counts.count(effect);
            if (effect == .stale_applied) self.checker.fail(.{ .invariant = .ns_rule, .node = node.id, .index = idx, .tick = self.now, .detail = "a namespace create under an id below the next free one applied" });
            // Every replica refuses it alike: once is enough.
            if (first_entry and effect == .stale_id) {
                const op_id = Workload.opIdFromPayload(e.header.entry_type, e.payload);
                const ready = if (op_id) |id| self.ns_ready.get(id) orelse false else false;
                if (ready) self.ns_stale_from_ready += 1;
                self.checker.fail(.{
                    .invariant = .ns_stale_id,
                    .node = node.id,
                    .index = idx,
                    .tick = self.now,
                    .detail = if (ready)
                        "a namespace create its leader proposed once ready was refused for an id another create took"
                    else
                        "a namespace create its leader proposed before it was ready was refused for an id another create took",
                });
            }
        } else |_| self.checker.fail(.{
            .invariant = .applied_integrity,
            .node = node.id,
            .index = idx,
            .tick = self.now,
            .detail = "the namespace handler failed a workload create it should apply",
        });
        const sampled = idx % SAMPLE_EVERY == 0;
        if (sampled) if (node.actions.danglingRequest()) |why| self.checker.fail(.{ .invariant = .action_rule, .node = node.id, .index = idx, .tick = self.now, .detail = why });
        if (sampled) if (node.actions.historyRows()) |why| self.checker.fail(.{ .invariant = .action_rule, .node = node.id, .index = idx, .tick = self.now, .detail = why });
        if (plant.is(.pool_load_bypasses_link)) loadBypassingLink(&node.kv.store, idx);
        if (sampled) if (poolRecountBroke(node)) |why| self.checker.fail(.{ .invariant = .pool_use_recount, .node = node.id, .index = idx, .tick = self.now, .detail = why });
        if (memory_gate.take()) |b| self.checker.fail(.{ .invariant = .memory_gate, .node = node.id, .index = b.index, .tick = self.now, .detail = b.why });
        self.checker.onState(node.id, idx, node.history, node.counter.checksum(mutant), if (sampled) sumsOf(node) else null, poolUseOf(node), !live, self.now);
    }

    // ── Log durability (runs before fault injection) ───────────────────
    // Hard state is not synced here: it reaches the disk only through the
    // node's sink, so a term the node never persisted is a term it loses.
    // Sync mode flushes where the host does (before an ack, before an
    // apply); async mode on its interval alone.

    fn syncStableStorage(self: *Simulator) void {
        if (self.scenario.durability != .async_flush) return;
        // A disk that stopped flushing writes nothing until it starts again.
        if (self.now < self.flush_stalled_until) return;
        // Flushes run on their own clock, `flush_phase_ms` ahead: groups on
        // one node flush at their own times, as each shard's timer does.
        const at = self.now + self.flush_phase_ms;
        for (self.nodes) |*node| {
            if (!node.up) continue;
            if (at - node.disk.last_flush >= self.scenario.flush_interval_ms) {
                node.disk.flush();
                node.disk.last_flush = at;
            }
        }
    }

    // ── Phases ─────────────────────────────────────────────────────────

    fn transitionToConvergence(self: *Simulator) !void {
        self.phase = .convergence;
        self.convergence_target = self.max_acked_index;
        const r = self.prng.random();
        const n = self.scenario.node_count;
        const quorum = n / 2 + 1;
        // Random quorum-sized core, of nodes with their logs when there are
        // enough: a lost-log node helps elect no one until a leader has
        // caught it up, so a bare majority holding one would wait forever.
        var whole: u8 = 0;
        for (self.nodes) |*node| {
            if (!isLost(node)) whole += 1;
        }
        var chosen: u8 = 0;
        if (self.scenario.config_change_permille > 0) {
            self.chooseMembershipCore();
        } else while (chosen < quorum) {
            const pick = r.uintLessThan(u8, n);
            const p = &self.nodes[pick];
            if (isLost(p) and whole >= quorum) continue;
            if (!self.core[pick]) {
                self.core[pick] = true;
                chosen += 1;
            }
        }
        self.net.healAll();
        self.net.core_healed = true;
        self.net.core = self.core;
        for (self.nodes, 0..) |*node, i| {
            if (self.core[i]) {
                if (!node.up) try self.restartNode(node);
            } else if (isLost(node) and self.namedAnywhere(node.id)) {
                // Connected and watched: the run converges only once every
                // guarded node has finished its guard with the core's
                // leader. Isolated, a guard that never completes would pass
                // every seed.
                node.guard_watched = true;
                if (!node.up) try self.restartNode(node);
            } else {
                // Permanent isolation, not frozen fault rates: a live
                // non-core node with a crash-loop-inflated term would
                // keep the core busy answering it and turn scenario noise
                // into false liveness failures.
                self.net.isolate(node.id);
            }
        }
        if (self.options.verbose) {
            std.debug.print("[vopr] convergence: core =", .{});
            for (self.nodes, 0..) |_, i| {
                if (self.core[i]) std.debug.print(" {d}", .{i + 1});
            }
            std.debug.print("\n", .{});
        }
    }

    /// With the membership changing, which nodes the group ends with is
    /// decided in the run, so every node is healed and restarted, and the
    /// run converges once a leader has committed its latest config and
    /// every node that config names has applied every acked op
    /// (`convergedMembership`).
    fn chooseMembershipCore(self: *Simulator) void {
        for (self.core[0..self.scenario.node_count]) |*c| c.* = true;
    }

    fn namedAnywhere(self: *const Simulator, id: NodeId) bool {
        for (self.nodes) |*node| {
            if (node.raft.latest_config.names(id)) return true;
        }
        return false;
    }

    fn converged(self: *Simulator) bool {
        if (self.scenario.config_change_permille > 0) return self.convergedMembership();
        if (self.halt) |h| {
            // Halted: every core node stopped at the same entry.
            if (!self.scenario.repair_halt) {
                for (self.nodes, 0..) |*node, i| {
                    if (!self.core[i]) continue;
                    if (!node.up or node.halted_at != h.index) return false;
                }
                return true;
            }
            // Repaired: every core node goes on past it, as below.
            if (self.repair_at == 0) return false;
        }
        // Every acked op applied by every core node.
        const target = @max(self.max_acked_index, self.repair_at);
        for (self.nodes) |*node| {
            if (node.guard_watched and (!node.up or node.raft.lost_log != .none)) return false;
        }
        for (self.nodes, 0..) |*node, i| {
            if (!self.core[i]) continue;
            if (!node.up or node.halted_at != 0) return false;
            if (node.raft.last_applied < target) return false;
        }
        return true;
    }

    fn convergedMembership(self: *const Simulator) bool {
        const leader = for (self.nodes) |*node| {
            if (node.up and node.raft.role == .leader) break node;
        } else return false;
        const cfg = &leader.raft.latest_config;
        if (cfg.member_count == 0 or leader.raft.membership_index > leader.raft.commit_index) return false;
        if (self.halt == null and leader.raft.last_applied < self.max_acked_index) return false;
        for (cfg.memberSlice()) |m| {
            const node = &self.nodes[m.id - 1];
            if (!node.up or node.raft.lost_log != .none) return false;
            if (self.halt) |h| if (!self.scenario.repair_halt) {
                if (node.halted_at != h.index) return false;
                continue;
            };
            if (node.halted_at != 0) return false;
            if (node.raft.last_applied < @max(self.convergence_target, self.repair_at)) return false;
        }
        return true;
    }

    /// Durability, checked at the end: every acked op is in canonical
    /// history at its acked (term, index). Mode-aware — under
    /// async_flush, losing ops acked inside the flush window of a crash
    /// is the mode's documented contract, not a finding.
    fn finalDurabilityCheck(self: *Simulator) void {
        // A run a violation stopped never applied what it acked last, so
        // every such op would read as lost: they are summed in one
        // secondary line instead, which keeps a real loss visible.
        const stopped = self.checker.violations.items.len > 0;
        for (self.workload.ops.items) |op| {
            if (op.state != .acked) continue;
            // Past a halt nothing applies, so nothing records it; past a
            // repair, all but the skipped entry does.
            if (self.halt) |h| if (op.index == h.index or (!self.scenario.repair_halt and op.index >= h.index)) continue;
            if (self.scenario.durability == .async_flush) {
                // Excuse the op if any crash landed within a flush interval
                // on EITHER side of the ack — that loss is the mode's
                // documented contract. Before the ack matters too: the
                // leader acks on replicas that are still unflushed, so a
                // crash shortly before the ack can already have destroyed
                // a replica the ack relied on.
                const at = self.acked_at.get(op.id) orelse 0;
                const flush = self.scenario.flush_interval_ms;
                var excused = false;
                for (self.crash_ticks.items) |ct| {
                    if (ct + flush >= at and ct <= at + flush) {
                        excused = true;
                        break;
                    }
                }
                if (excused) continue;
            }
            const bad = blk: {
                if (op.index == 0 or op.index > self.checker.canonical.items.len) break :blk true;
                const canon = self.checker.canonical.items[op.index - 1] orelse break :blk true;
                break :blk canon.term != op.term or canon.op_id != op.id;
            };
            if (!bad) continue;
            if (stopped) {
                if (self.durability_after_stop) |*d| d.count += 1 else self.durability_after_stop = .{ .count = 1, .term = op.term, .index = op.index };
            } else self.checker.fail(.{
                .invariant = .durability,
                .node = op.proposer,
                .index = op.index,
                .tick = self.now,
                .detail = "acked op is missing from canonical history at its acked (term, index)",
            });
        }
    }

    // ── Main loop ──────────────────────────────────────────────────────

    /// Within-tick order is pinned (it defines ack-vs-crash semantics):
    /// deliver → replica ticks → submit → apply → ack sweep →
    /// stable-storage sync → diverged repair → faults. An op acked in the
    /// tick its acker crashes was acked before the crash — the client has
    /// the response; the guarantee stands.
    fn tick(self: *Simulator) !void {
        for (self.nodes) |*node| node.disk.now = self.now;
        for (self.nodes) |*node| node.sim = self;
        // The replicas say what a node's operator reads; the run's own
        // report is the checker's.
        const level = log.getLevel();
        if (!self.options.verbose) log.setLevel(.fatal);
        defer log.setLevel(level);
        self.now += 1;
        self.setWallClocks();
        try self.deliverAll();
        if (self.options.max_delivered != 0 and self.net.delivered > self.options.max_delivered) self.checker.fail(.{
            .invariant = .message_storm,
            .node = 0,
            .index = 0,
            .tick = self.now,
            .detail = "delivered more messages than a run has any reason to send",
        });
        try self.outsiderActs();
        self.tickNodes();
        try self.submitOps();
        self.applyAll();
        try self.ackSweep();
        try self.repairHalt();
        self.syncStableStorage();
        try self.repairDiverged();
        try self.injectFaults();
    }

    fn progress(self: *const Simulator) void {
        if (self.options.progress_every > 0 and self.now % self.options.progress_every == 0) {
            // Wall-clock only ever reaches a print — never a decision — so
            // determinism is untouched; the swarm parent uses the elapsed
            // time to tell a hung child (silent) from a slow one (advancing).
            std.debug.print("[vopr] progress tick={d} elapsed_ms={d}\n", .{ self.now, stdx.time.milliTimestamp() - self.started_ms });
        }
    }

    pub fn run(self: *Simulator) !Summary {
        while (!self.safetyDone()) try self.advance();
        var converged_ok = false;
        if (self.checker.violations.items.len == 0) {
            const deadline = try self.beginConvergence();
            while (self.now < deadline and self.checker.violations.items.len == 0) {
                try self.advance();
                self.convergenceProgress();
                if (self.converged()) {
                    converged_ok = true;
                    break;
                }
            }
        }
        return self.finish(converged_ok);
    }

    /// One tick, and its progress line. Several groups on one node step
    /// their simulators together through this.
    pub fn advance(self: *Simulator) !void {
        try self.tick();
        self.progress();
    }

    /// The safety phase is over: its ticks ran, or something failed.
    pub fn safetyDone(self: *const Simulator) bool {
        return self.now >= self.scenario.ticks_safety or self.checker.violations.items.len > 0;
    }

    /// Starts the convergence phase; returns the tick it must converge by.
    pub fn beginConvergence(self: *Simulator) !u64 {
        try self.transitionToConvergence();
        // Budget scales with repair cost: next_index backs off one
        // step per round trip, so a from-zero follower needs round
        // trips linear in the log length, at message latency.
        var max_log: u64 = 0;
        for (self.nodes) |*node| max_log = @max(max_log, node.raft.log.lastIndex());
        const budget = @max(
            self.scenario.ticks_convergence,
            max_log * (self.scenario.msg_delay_max_ms + 2) * 2,
        );
        return self.now + budget;
    }

    fn convergenceProgress(self: *Simulator) void {
        if (self.options.verbose and self.now % 5000 == 0) {
            std.debug.print("[dbg] tick={d}\n", .{self.now});
            for (self.nodes) |*nd| std.debug.print(
                "  n{d} up={} core={} role={s} term={d} dl={d} commit={d} applied={d} log={d}\n",
                .{ nd.id, nd.up, self.core[nd.id - 1], @tagName(nd.raft.role), nd.raft.current_term, nd.raft.election_deadline_ms, nd.raft.commit_index, nd.raft.last_applied, nd.raft.log.lastIndex() },
            );
        }
    }

    /// Every acked op applied by the core.
    pub fn isConverged(self: *Simulator) bool {
        return self.converged();
    }

    /// The run's end: a convergence failure if it didn't converge, then the
    /// final checks, then the summary.
    pub fn finish(self: *Simulator, converged_ok: bool) Summary {
        // Only async mode lets a crash erase applied history; sync
        // fails on any divergence (`onDiverged`).
        const excused = self.divergences_beyond_tolerance > 0 and self.scenario.durability == .async_flush;
        if (!converged_ok and self.phase == .convergence and self.checker.violations.items.len == 0 and !excused) {
            self.checker.fail(.{
                .invariant = .convergence,
                .node = 0,
                .index = 0,
                .tick = self.now,
                .detail = "core did not apply all acked ops within the budget",
            });
        }
        self.finalDurabilityCheck();
        self.finalSumsCheck();
        self.finalUsageCheck();
        return self.summary();
    }

    /// Each node's run-history usage at the end of the run, as the families
    /// check it every 16th index: what the last indexes moved is checked too.
    fn finalUsageCheck(self: *Simulator) void {
        for (self.nodes) |*node| {
            if (!node.up) continue;
            if (usageBroke(&node.actions.store)) |why| self.checker.fail(.{ .invariant = .action_rule, .node = node.id, .index = 0, .tick = self.now, .detail = why });
            if (usageBroke(&node.wf_defs.store)) |why| self.checker.fail(.{ .invariant = .workflow_run_rule, .node = node.id, .index = 0, .tick = self.now, .detail = why });
        }
    }

    /// Why `store`'s runs-held rows aren't what its runs hold, of either
    /// machine, with what lost folds and drops left; their total; or the
    /// bound; null if none.
    pub fn shareBroke(store: *store_mod.Store, a: std.mem.Allocator) error{OutOfMemory}!?[]const u8 {
        const run_share = @import("../budget/run_share.zig");
        var sums: run_share.Sums = .empty;
        var left: run_share.Sums = .empty;
        if (try @import("../workflow/runs_machine.zig").heldSums(store, a, &sums)) |why| return why;
        if (try @import("../actions/machine.zig").heldSums(store, a, &sums)) |why| return why;
        try @import("../stream/history_machine.zig").leftSums(store, a, &left);
        var it = left.iterator();
        while (it.next()) |e| try run_share.addTo(&sums, a, e.key_ptr.*, e.value_ptr.*);
        return run_share.rowsRule(store, &sums, &left);
    }

    /// Why `store`'s run-history usage isn't its rows' sum, or a subtract
    /// went past zero; null if neither.
    pub fn usageBroke(store: *store_mod.Store) ?[]const u8 {
        if (store.history_usage_drift != 0) return "a history usage subtract went past zero";
        var arena = std.heap.ArenaAllocator.init(store.allocator);
        defer arena.deinit();
        if (hm.usageRule(.{ .store = store }, arena.allocator()) catch return "the history rows could not be read") |why| return why;
        if (@import("../contract/channels.zig").historyTakenRule(.{ .store = store }, arena.allocator()) catch return "the history lane could not be read") |why| return why;
        // Each store holds one machine's runs: the other's rule finds none.
        if (@import("../workflow/runs_machine.zig").reserveRule(store, arena.allocator()) catch return "the runs could not be read") |why| return why;
        if (shareBroke(store, arena.allocator()) catch return "the runs could not be read") |why| return why;
        return @import("../actions/machine.zig").reserveRule(store, arena.allocator()) catch "the runs could not be read";
    }

    /// Node `id` crashes or comes back as it did in another group on the
    /// same node: a process crash takes every group on it.
    pub fn followFate(self: *Simulator, id: NodeId, up: bool) !void {
        const node = &self.nodes[id - 1];
        if (node.up == up) return;
        if (up) try self.restartNode(node) else self.crashNode(node);
    }

    pub fn nodeUp(self: *const Simulator, id: NodeId) bool {
        return self.nodes[id - 1].up;
    }

    /// The highest index node `id`'s crash can't lose: what its disk holds
    /// durably, an entry per index from 1.
    pub fn durableIndex(self: *const Simulator, id: NodeId) u64 {
        return self.nodes[id - 1].disk.durable_len;
    }

    /// Node `id` leads, has applied its earlier terms, and isn't halted:
    /// where a group's duties run.
    pub fn leadsReady(self: *const Simulator, id: NodeId) bool {
        const node = &self.nodes[id - 1];
        return node.up and node.raft.leaderReady();
    }

    /// Node `id` leads and is halted: it still delivers what it sent before
    /// the halt, as a shard's halted leader does.
    pub fn leadsHalted(self: *const Simulator, id: NodeId) bool {
        const node = &self.nodes[id - 1];
        return node.up and node.raft.role == .leader and node.halted_at != 0;
    }

    pub fn isHalted(self: *const Simulator, id: NodeId) bool {
        return self.nodes[id - 1].halted_at != 0;
    }

    pub fn termOf(self: *const Simulator, id: NodeId) u64 {
        return self.nodes[id - 1].raft.current_term;
    }

    /// What node `id` has applied, and the last index its log holds.
    pub fn appliedIndex(self: *const Simulator, id: NodeId) u64 {
        return self.nodes[id - 1].raft.last_applied;
    }

    pub fn lastIndex(self: *const Simulator, id: NodeId) u64 {
        return self.nodes[id - 1].raft.log.lastIndex();
    }

    /// Proposes an entry on node `id`'s log, as a duty does; false when
    /// it isn't taken.
    pub fn proposeOn(self: *Simulator, id: NodeId, etype: entry_mod.EntryType, payload: []const u8) bool {
        const node = &self.nodes[id - 1];
        if (!node.up or node.halted_at != 0) return false;
        _ = node.raft.propose(etype, entry_mod.Flags.NONE, payload) catch return false;
        return true;
    }

    /// Node `id`'s log entry at `index`, its payload copied into `buf`.
    pub fn entryAt(self: *const Simulator, id: NodeId, index: u64, buf: []u8) ?entry_mod.Entry {
        return self.nodes[id - 1].raft.log.getEntryCopy(index, buf);
    }

    /// The last index node `id`'s log holds: right after a restart, what
    /// its crash kept.
    pub fn keptIndex(self: *const Simulator, id: NodeId) u64 {
        return self.nodes[id - 1].raft.log.lastIndex();
    }

    /// The machines' families at the last index each node applied, which
    /// sampling may have passed over: a divergence in a run's last entries
    /// is caught too.
    fn finalSumsCheck(self: *Simulator) void {
        for (self.nodes) |*node| {
            if (!node.up or node.families_stale or node.families_index == 0) continue;
            if (node.families_index % SAMPLE_EVERY == 0) continue;
            self.checker.onFinalSums(node.id, node.families_index, node.history, sumsOf(node), node.families_index <= node.replay_through, self.now);
        }
    }

    /// The stores a node's server machines write, each counted once (groups
    /// share the queues', runs the workflow definitions').
    fn poolStores(node: *SimNode) [6]*store_mod.Store {
        return .{ &node.kv.store, &node.actions.store, &node.queues.store, &node.jobs.store, &node.wf_defs.store, node.ns.handler.store };
    }

    /// Every pool store of `node` held to `share`, as an applied bind holds
    /// a shard's, from before its first entry.
    fn bindShare(node: *SimNode, share: u64) void {
        for (poolStores(node)) |st| settings_machine.bindForTest(st, share) catch @panic("sim OOM");
    }

    /// The node's memory-pool use, from its stores' counters.
    fn poolUseOf(node: *SimNode) u64 {
        var total: u64 = 0;
        for (poolStores(node)) |s| total += pool_mod.useOf(s);
        return total;
    }

    /// Why a store's counted pool use isn't what a walk of its records
    /// finds, or null when every store's is.
    fn poolRecountBroke(node: *SimNode) ?[]const u8 {
        for (poolStores(node)) |s| if (pool_mod.useOf(s) != pool_mod.recount(s)) return "a store's pool use, read from its counters, isn't what its charged records hold";
        return null;
    }

    /// A record put straight into a store's tree, past `link` and its
    /// counters: what a loader that skipped them would leave. The same on
    /// every replica, so no checksum sees it.
    fn loadBypassingLink(store: *store_mod.Store, idx: u64) void {
        var kb: [16]u8 = undefined;
        const key = std.fmt.bufPrint(&kb, "loaded-{d}", .{idx}) catch unreachable;
        const fam = &store.families[61];
        if (fam.tree.getEntryFor(key).node != null) return;
        const rec = store.allocRecord(key) catch @panic("sim OOM");
        rec.value = store.allocator.dupe(u8, "point") catch @panic("sim OOM");
        // Found by the record's own key: the tree keeps the key it was found by.
        var entry = fam.tree.getEntryFor(rec.node.key);
        entry.set(&rec.node);
    }

    fn sumsOf(node: *SimNode) Sums {
        return node.kv.checksums() ++ node.actions.checksums() ++ node.queues.checksums() ++ node.groups.checksums(&node.queues.store) ++ node.jobs.checksums() ++ node.wf_defs.checksums() ++ workflow_runs_family.WorkflowRuns.checksums(&node.wf_defs.store) ++ node.access.checksums() ++ [1]u64{node.ns.checksum()};
    }

    fn summary(self: *Simulator) Summary {
        var max_committed: u64 = 0;
        for (self.nodes) |*node| max_committed = @max(max_committed, node.raft.commit_index);
        var h = std.hash.Wyhash.init(HASH_SEED);
        for (self.checker.canonical.items) |maybe| {
            if (maybe) |c| {
                h.update(std.mem.asBytes(&c.term));
                h.update(std.mem.asBytes(&c.hash));
            } else {
                h.update("hole");
            }
        }
        return .{
            .seed = self.scenario.seed,
            .ok = self.checker.violations.items.len == 0,
            .pending_reads = blk: {
                var n: u64 = 0;
                for (self.nodes) |*node| n += node.disk.pending_served;
                break :blk n;
            },
            .ticks = self.now,
            .ops_submitted = self.workload.next_op_id,
            .ops_acked = self.workload.acked_count,
            .ops_lost = self.workload.lost_count,
            .max_committed = max_committed,
            .elections_won = self.elections_won,
            .crashes = self.crashes,
            .restarts = self.restarts,
            .warm_restarts = self.warm_restarts,
            .wipes = self.wipes,
            .guards_watched = blk: {
                var n: u64 = 0;
                for (self.nodes) |*node| n += @intFromBool(node.guard_watched);
                break :blk n;
            },
            .messages_delivered = self.net.delivered,
            .messages_dropped = self.net.dropped,
            .apply_stalls = self.apply_stalls,
            .catch_up_reads = blk: {
                var n: u64 = 0;
                for (self.nodes) |*node| n += node.disk.catch_up_reads;
                break :blk n;
            },
            .divergences = self.divergences,
            .divergences_beyond_tolerance = self.divergences_beyond_tolerance,
            .vouches_taken = blk: {
                var n: u64 = 0;
                for (self.nodes) |*node| n += node.vouches_before_restart + node.replica.vouches_taken;
                break :blk n;
            },
            .canonical_hash = h.final(),
            .state_checks = self.checker.state_checks,
            .rebuilt_checks = self.checker.rebuilt_checks,
            .family_checks = self.checker.family_checks,
            .kv = self.kv_counts,
            .actions = self.action_counts,
            .queues = self.queue_counts,
            .groups = self.group_counts,
            .jobs = self.job_counts,
            .wf_defs = self.wf_def_counts,
            .wf_runs = self.wf_run_counts,
            .txn = self.txn_counts,
            .ns_submits = self.ns_submits,
            .ns = self.ns_counts,
            .access = self.access_counts,
            .ns_stale_from_ready = self.ns_stale_from_ready,
            .violation_count = self.checker.violations.items.len,
        };
    }

    pub fn printViolations(self: *const Simulator, writer: anytype) !void {
        for (self.checker.violations.items) |v| {
            try writer.print("  ", .{});
            try v.format(writer);
            try writer.print("\n", .{});
        }
        if (self.durability_after_stop) |d| try writer.print("  durability (secondary, run stopped): {d} acked ops not in canonical history; first at (term {d}, index {d})\n", .{ d.count, d.term, d.index });
    }

    pub fn printNodeStates(self: *const Simulator, writer: anytype) !void {
        for (self.nodes) |*node| {
            try writer.print(
                "  node {d}: {s} {s} term={d} commit={d} applied={d} log={d} durable={d}\n",
                .{
                    node.id,
                    if (node.up) "up" else "down",
                    @tagName(node.raft.role),
                    node.raft.current_term,
                    node.raft.commit_index,
                    node.raft.last_applied,
                    node.raft.log.lastIndex(),
                    node.disk.durable_len,
                },
            );
            // Its view of the group: who it hears from, and who votes.
            try writer.print("    guard={s} diverged={} config@{d} (committed {d}):", .{ @tagName(node.raft.lost_log), node.replica.diverged, node.raft.membership_index, node.raft.commit_index });
            for (node.raft.latest_config.memberSlice()) |m| {
                try writer.print(" {d}{s}", .{ m.id, if (m.voter) "v" else if (m.caught_up) "r+" else "r" });
            }
            try writer.print("; committed config@{d}:", .{node.raft.committed_config_index});
            for (node.raft.committed_config.memberSlice()) |m| {
                try writer.print(" {d}{s}", .{ m.id, if (m.voter) "v" else if (m.caught_up) "r+" else "r" });
            }
            try writer.print("\n", .{});
        }
    }
};

// ═══════════════════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════════════════

const testing = std.testing;

test "vopr sim: calm scenario elects, replicates, acks and converges" {
    var sim = try Simulator.init(testing.allocator, Scenario.calm(1), .{});
    defer sim.deinit();
    const s = try sim.run();
    if (!s.ok) {
        std.debug.print("calm(1) failed:\n", .{});
        var buf: [4096]u8 = undefined;
        var w: std.Io.Writer = .fixed(&buf);
        sim.printViolations(&w) catch {};
        sim.printNodeStates(&w) catch {};
        std.debug.print("{s}\n", .{w.buffered()});
    }
    try testing.expect(s.ok);
    try testing.expectEqual(@as(usize, 0), s.violation_count);
    try testing.expect(s.elections_won >= 1);
    try testing.expect(s.ops_acked > 0);
    try testing.expect(s.max_committed > 0);
}

test "vopr sim: same seed twice produces identical summaries" {
    var a = try Simulator.init(testing.allocator, Scenario.calm(42), .{});
    defer a.deinit();
    var b = try Simulator.init(testing.allocator, Scenario.calm(42), .{});
    defer b.deinit();
    const sa = try a.run();
    const sb = try b.run();
    try testing.expectEqual(sa, sb);
    // Equal counters can hide divergent checker content — compare the
    // violation lists element-wise too.
    try testing.expectEqual(a.checker.violations.items.len, b.checker.violations.items.len);
    for (a.checker.violations.items, b.checker.violations.items) |va, vb| {
        try testing.expectEqual(va.invariant, vb.invariant);
        try testing.expectEqual(va.node, vb.node);
        try testing.expectEqual(va.index, vb.index);
        try testing.expectEqual(va.tick, vb.tick);
    }
}

test "vopr sim: a node without a hard-state sink trips term monotonicity on restart" {
    var scenario = Scenario.calm(5);
    // Crashes must be rarer than election timeouts, or no node lives long
    // enough to leave term 0 and there is nothing for monotonicity to
    // violate.
    scenario.crash_permille = 1;
    scenario.restart_permille = 50;
    scenario.ticks_safety = 10_000;
    var sim = try Simulator.init(testing.allocator, scenario, .{ .volatile_hard_state = true });
    defer sim.deinit();
    const s = try sim.run();
    try testing.expect(!s.ok);
    var found = false;
    for (sim.checker.violations.items) |v| {
        if (v.invariant == .term_monotonicity) found = true;
    }
    try testing.expect(found);
}

test "vopr sim: the sink is the only path hard state takes to disk" {
    var scenario = Scenario.calm(5);
    scenario.crash_permille = 1;
    scenario.restart_permille = 50;
    scenario.ticks_safety = 10_000;
    var sim = try Simulator.init(testing.allocator, scenario, .{});
    defer sim.deinit();
    const s = try sim.run();
    try testing.expect(s.ok);
    try testing.expect(s.restarts > 0);
    try testing.expect(s.elections_won > 0);
    // With the harness's per-tick copy gone, disk and node agree only
    // because the node persisted every term and vote before using it.
    for (sim.nodes) |*node| {
        try testing.expectEqual(node.raft.current_term, node.disk.term);
        try testing.expectEqual(node.raft.voted_for, node.disk.voted_for);
        try testing.expect(node.disk.term > 0);
    }
}

test "vopr sim: crashes with sync durability still converge" {
    var scenario = Scenario.calm(77);
    scenario.crash_permille = 5;
    scenario.restart_permille = 100;
    scenario.ticks_safety = 6_000;
    var sim = try Simulator.init(testing.allocator, scenario, .{});
    defer sim.deinit();
    const s = try sim.run();
    if (!s.ok) {
        std.debug.print("crash/sync seed 77 failed:\n", .{});
        var buf: [4096]u8 = undefined;
        var w: std.Io.Writer = .fixed(&buf);
        sim.printViolations(&w) catch {};
        sim.printNodeStates(&w) catch {};
        std.debug.print("{s}\n", .{w.buffered()});
    }
    try testing.expect(s.ok);
    try testing.expect(s.crashes > 0);
    try testing.expect(s.restarts > 0);
}

/// A run with crashes and restarts, so replicas rebuild by replay.
fn restartingScenario(seed: u64) Scenario {
    var scenario = Scenario.calm(seed);
    scenario.crash_permille = 5;
    scenario.restart_permille = 100;
    scenario.ticks_safety = 6_000;
    return scenario;
}

test "vopr sim: replicas, and replicas rebuilt by replay, hold the same family state after the same history" {
    var checks: u64 = 0;
    var rebuilt: u64 = 0;
    var family_checks: u64 = 0;
    for ([_]u64{ 77, 78, 79 }) |seed| {
        for ([_]scenario_mod.DurabilityMode{ .sync, .async_flush }) |durability| {
            var scenario = restartingScenario(seed);
            scenario.durability = durability;
            var sim = try Simulator.init(testing.allocator, scenario, .{});
            defer sim.deinit();
            const s = try sim.run();
            if (!s.ok) {
                var buf: [4096]u8 = undefined;
                var w: std.Io.Writer = .fixed(&buf);
                sim.printViolations(&w) catch {};
                std.debug.print("seed {d} {s}:\n{s}\n", .{ seed, @tagName(durability), w.buffered() });
            }
            try testing.expect(s.ok);
            checks += s.state_checks;
            rebuilt += s.rebuilt_checks;
            family_checks += s.family_checks;
            // Every replica's KV store fails an undeclared key, restarted
            // ones too.
            for (sim.nodes) |*node| try testing.expect(node.kv.store.strict_keys);
        }
    }
    try testing.expect(checks >= 1000);
    try testing.expect(rebuilt >= 500);
    try testing.expect(family_checks >= 50);
}

/// What `state_checksum` found under a mutant: any violation, and one
/// that set a replica rebuilt by replay against one that applied live.
const Caught = struct { any: bool = false, rebuilt_vs_live: bool = false, kv: bool = false, refusal: bool = false };

fn stateChecksumUnder(mutant: families.Mutant) !Caught {
    var sim = try Simulator.init(testing.allocator, restartingScenario(77), .{ .family_mutant = mutant });
    defer sim.deinit();
    _ = try sim.run();
    var found: Caught = .{};
    for (sim.checker.violations.items) |v| {
        if (v.invariant == .refusal_wrote) found.refusal = true;
        if (v.invariant != .state_checksum) continue;
        found.any = true;
        if (std.mem.startsWith(u8, v.detail, "a replica rebuilt by replay")) found.rebuilt_vs_live = true;
        if (std.mem.indexOf(u8, v.detail, " kv.") != null) found.kv = true;
    }
    return found;
}

test "vopr sim: apply that reads the node's clock fails state_checksum" {
    try testing.expect((try stateChecksumUnder(.node_clock)).any);
}

test "vopr sim: a refusal decided by the replica, not the entry, fails state_checksum" {
    try testing.expect((try stateChecksumUnder(.local_refusal)).any);
}

test "vopr sim: a checksum in map order fails state_checksum between a rebuilt replica and a live one" {
    try testing.expect((try stateChecksumUnder(.map_order)).rebuilt_vs_live);
}

test "vopr sim: an effect only live apply runs fails state_checksum between a rebuilt replica and a live one" {
    try testing.expect((try stateChecksumUnder(.live_only_effect)).rebuilt_vs_live);
}

/// KV runs of swarm seeds, the lower-merge ones (7, 9) among them; each run is
/// checked on its own, not summed, and each entry counts once however many
/// replicas apply it. Re-derived after client writes to a not-ready leader are
/// refused: the old set's 1, 15, 16 no longer clear the thresholds.
fn kvRuns(seeds: []const u64) !void {
    for (seeds) |seed| {
        var sim = try Simulator.init(testing.allocator, Scenario.fromSeed(seed), .{});
        defer sim.deinit();
        const s = try sim.run();
        try testing.expect(s.ok);
        errdefer std.debug.print("seed {d}: {any}\n", .{ seed, s.kv });
        try testing.expect(s.kv.merges >= 5);
        try testing.expect(s.kv.field_deletes >= 2);
        try testing.expect(s.kv.staged_refusals >= 5);
        try testing.expect(s.kv.condition_refusals >= 5);
        try testing.expect(s.kv.conditions_held >= 5);
        try testing.expect(s.kv.batch_condition_refusals >= 1);
        try testing.expect(s.kv.batch_conditions_held >= 5);
    }
}

// In two halves: a debug build takes about 5 s a seed, and CI limits each test.
test "vopr sim: in every run, KV merges JSON patches, deletes fields, refuses batches after staging, and decides conditions both ways (seeds 2 to 6)" {
    try kvRuns(&.{ 2, 3, 4, 6 });
}

test "vopr sim: in every run, KV merges JSON patches, deletes fields, refuses batches after staging, and decides conditions both ways (seeds 7 to 13)" {
    try kvRuns(&.{ 7, 9, 10, 13 });
}

fn diskAppend(d: *SimDisk, index: u64) void {
    var e = entry_mod.buildEntry(.raft_noop, 0, 1, index, index, "");
    e.header.crc32c = e.computeCrc();
    SimDisk.onAppend(@ptrCast(d), &e);
}

test "vopr sim: the disk's watermark is the commit index a flush that wrote was taken under" {
    var commit: u64 = 0;
    var d: SimDisk = .{ .allocator = testing.allocator, .commit_index = &commit };
    defer d.deinit();
    for (1..5) |i| diskAppend(&d, i);
    commit = 3;
    d.flush();
    try testing.expectEqual(@as(u64, 3), d.watermark());
    // Nothing buffered: no seal, so commit moving on stamps nothing.
    commit = 4;
    d.flush();
    try testing.expectEqual(@as(u64, 3), d.watermark());
    // Buffered but lost in a crash: neither the entries nor a stamp.
    diskAppend(&d, 5);
    d.crash();
    try testing.expectEqual(@as(u64, 3), d.watermark());
    try testing.expectEqual(@as(usize, 4), d.durable_len);
    diskAppend(&d, 5);
    d.flush();
    try testing.expectEqual(@as(u64, 4), d.watermark());
    // A truncation below it takes the stamp down with the entries.
    SimDisk.onTruncate(@ptrCast(&d), 2);
    try testing.expectEqual(@as(u64, 2), d.watermark());
    d.wipe();
    try testing.expectEqual(@as(u64, 0), d.watermark());
    // A cut through one segment drops the ones above it with their stamps:
    // [1..20] stamped 5 and [21..40] stamped 30, cut at 14, leaves 5.
    for (1..21) |i| diskAppend(&d, i);
    commit = 5;
    d.flush();
    for (21..41) |i| diskAppend(&d, i);
    commit = 30;
    d.flush();
    try testing.expectEqual(@as(u64, 30), d.watermark());
    SimDisk.onTruncate(@ptrCast(&d), 14);
    try testing.expectEqual(@as(u64, 5), d.watermark());
    // A cut at a segment's end keeps it whole.
    for (15..31) |i| diskAppend(&d, i);
    commit = 25;
    d.flush();
    SimDisk.onTruncate(@ptrCast(&d), 14);
    try testing.expectEqual(@as(u64, 5), d.watermark());
    d.wipe();
    try testing.expectEqual(@as(u64, 0), d.watermark());
}

test "vopr sim: a node's learned commits are learned again from each rewind's cut" {
    var l: Learned = .{};
    defer l.ticks.deinit(testing.allocator);
    try l.note(testing.allocator, 10, 0, 0, 100);
    try testing.expectEqual(@as(u64, 10), l.through);
    // A rewind cut at 6 and commit back to 10 in the same append: 6 to 10
    // are learned now, 1 to 5 keep their tick.
    try l.note(testing.allocator, 10, 1, 6, 200);
    try testing.expectEqual(@as(u64, 10), l.through);
    try testing.expectEqual(@as(u64, 100), l.ticks.items[4]);
    for (l.ticks.items[5..10]) |t| try testing.expectEqual(@as(u64, 200), t);
    // A second rewind inside that range, commit left below where it was.
    try l.note(testing.allocator, 7, 2, 8, 300);
    try testing.expectEqual(@as(u64, 7), l.through);
    try testing.expectEqual(@as(u64, 200), l.ticks.items[6]);
    try l.note(testing.allocator, 9, 2, 8, 400);
    for (l.ticks.items[7..9]) |t| try testing.expectEqual(@as(u64, 400), t);
    // A cut below commit_index with commit lower still: the lower wins.
    try l.note(testing.allocator, 3, 3, 5, 500);
    try testing.expectEqual(@as(u64, 3), l.through);
    // A restarted Raft counts conflicts from 0 again.
    try l.note(testing.allocator, 4, 0, 0, 600);
    try testing.expectEqual(@as(u64, 4), l.through);
    try testing.expectEqual(@as(u64, 600), l.ticks.items[3]);
}

test "vopr sim: KV's families are compared at a run's last index even when sampling passed over it" {
    var checker: Checker = .{ .allocator = testing.allocator };
    defer checker.deinit();
    const idx = SAMPLE_EVERY + 3;
    // Applied at an unsampled index: no KV checksums yet.
    checker.onState(1, idx, 42, 7, null, 0, false, 0);
    checker.onState(2, idx, 42, 7, null, 0, false, 0);
    // The first final records them, the next compares.
    const same: Sums = .{ 1, 2, 3 } ++ @as([families.Actions.FAMILIES.len]u64, @splat(4)) ++ @as([families.Queues.FAMILIES.len]u64, @splat(6)) ++ @as([group_family.SUMS]u64, @splat(7)) ++ @as([families.Jobs.FAMILIES.len]u64, @splat(8)) ++ @as([workflow_defs_family.WorkflowDefs.FAMILIES.len]u64, @splat(10)) ++ @as([workflow_runs_family.WorkflowRuns.FAMILIES.len]u64, @splat(11)) ++ @as([families.Access.FAMILIES.len]u64, @splat(12)) ++ [1]u64{5};
    var other = same;
    other[1] = 9;
    checker.onFinalSums(1, idx, 42, same, false, 0);
    checker.onFinalSums(2, idx, 42, same, false, 0);
    try testing.expectEqual(@as(usize, 0), checker.violations.items.len);
    checker.onFinalSums(3, idx, 42, other, true, 0);
    try testing.expectEqual(@as(usize, 1), checker.violations.items.len);
    try testing.expectEqualStrings("a replica rebuilt by replay holds other kv.history than one that applied live", checker.violations.items[0].detail);
    // Another history at that index is not compared.
    checker.onFinalSums(4, idx, 43, @splat(0), false, 0);
    try testing.expectEqual(@as(usize, 1), checker.violations.items.len);
    var other_ns = same;
    other_ns[SAMPLED - 1] = 6;
    checker.onFinalSums(5, idx, 42, other_ns, false, 0);
    try testing.expectEqualStrings("two replicas hold different namespaces after the same history", checker.violations.items[1].detail);
}

test "vopr sim: a contract that commits a refused entry's staged writes fails refusal_wrote, though every replica agrees" {
    try testing.expect((try stateChecksumUnder(.kv_refused_commits)).refusal);
}

test "vopr sim: with limits on, replicas converge on large batches past their own limits, across restarts" {
    var total: families.TxnCounts = .{};
    var family_checks: u64 = 0;
    for ([_]u64{ 11, 12 }) |seed| {
        var scenario = restartingScenario(seed);
        scenario.addTxnLimits();
        // Debug: each restart replays every batch so far.
        scenario.ticks_safety = 2_500;
        var sim = try Simulator.init(testing.allocator, scenario, .{});
        defer sim.deinit();
        const s = try sim.run();
        try testing.expect(s.ok);
        total.add(s.txn);
        family_checks += s.family_checks;
    }
    try testing.expect(total.over_half > 0 and total.over_own_live > 0 and total.leader_refused > 0 and total.over_own_replayed > 0);
    try testing.expect(family_checks > 0);
}

test "vopr sim: a replica that refuses a batch above its own limit at apply fails state_checksum on KV's families" {
    var scenario = restartingScenario(11);
    scenario.addTxnLimits();
    var sim = try Simulator.init(testing.allocator, scenario, .{ .family_mutant = .kv_refuses_over_own_limit });
    defer sim.deinit();
    _ = try sim.run();
    var kv = false;
    for (sim.checker.violations.items) |v| kv = kv or (v.invariant == .state_checksum and std.mem.indexOf(u8, v.detail, " kv.") != null);
    try testing.expect(kv);
}

test "vopr sim: a KV condition one replica decides differently fails state_checksum on KV's families" {
    var sim = try Simulator.init(testing.allocator, Scenario.fromSeed(1), .{ .family_mutant = .kv_condition_local });
    defer sim.deinit();
    _ = try sim.run();
    var caught = false;
    for (sim.checker.violations.items) |v| {
        if (v.invariant == .state_checksum and std.mem.indexOf(u8, v.detail, "different kv.value") != null) caught = true;
    }
    try testing.expect(caught);
}

test "vopr sim: a wrong answer every replica agrees on fails applied_integrity" {
    const Case = struct { mutant: families.Mutant, says: []const u8 };
    for ([_]Case{
        .{ .mutant = .kv_if_absent_holds, .says = "decided a put's condition" },
        .{ .mutant = .kv_batch_conditions_ignored, .says = "a condition that can't hold" },
    }) |case| {
        var sim = try Simulator.init(testing.allocator, Scenario.fromSeed(1), .{ .family_mutant = case.mutant });
        defer sim.deinit();
        _ = try sim.run();
        var caught = false;
        for (sim.checker.violations.items) |v| {
            if (v.invariant == .applied_integrity and std.mem.indexOf(u8, v.detail, case.says) != null) caught = true;
        }
        try testing.expect(caught);
    }
}

test "vopr sim: a replay that skips KV's batches fails state_checksum on KV's families" {
    const caught = try stateChecksumUnder(.kv_replay_skips_batches);
    try testing.expect(caught.rebuilt_vs_live and caught.kv);
}

/// A small, busy actions run: three nodes that crash and restart, most ops
/// action entries, long enough for leases to expire.
fn actionsTestScenario(seed: u64) Scenario {
    var scenario = restartingScenario(seed);
    scenario.ticks_safety = 15_000;
    scenario.ticks_convergence = 5_000;
    scenario.request_percent = 60;
    scenario.action_percent = 70;
    return scenario;
}

test "vopr sim: an actions run keeps every lease rule, and its replicas agree on action state" {
    var sim = try Simulator.init(testing.allocator, actionsTestScenario(1), .{});
    defer sim.deinit();
    const s = try sim.run();
    if (!s.ok) {
        var buf: [4096]u8 = undefined;
        var w: std.Io.Writer = .fixed(&buf);
        sim.printViolations(&w) catch {};
        std.debug.print("{s}\n", .{w.buffered()});
    }
    try testing.expect(s.ok);
    // Every kind ran, and some of each the machine can refuse was.
    errdefer std.debug.print("{any}\n", .{s.actions});
    for (std.enums.values(families.Actions.Kind)) |k| {
        // Bulk deletes run only in their own slice.
        if (k == .delete or k == .runs_delete) continue;
        try testing.expect(s.actions.applied[@backingInt(k)] > 0);
        if (k != .register and k != .expire) try testing.expect(s.actions.refused[@backingInt(k)] > 0);
    }
    try testing.expect(s.family_checks > 0);
    for (sim.nodes) |*node| try testing.expect(node.actions.store.strict_keys);
}

/// The same for queues.
fn queuesTestScenario(seed: u64) Scenario {
    var scenario = actionsTestScenario(seed);
    scenario.action_percent = 0;
    scenario.queue_percent = 70;
    return scenario;
}

test "vopr sim: a queues run keeps every message rule, and its replicas agree on queue state" {
    var sim = try Simulator.init(testing.allocator, queuesTestScenario(1), .{});
    defer sim.deinit();
    const s = try sim.run();
    if (!s.ok) {
        var buf: [4096]u8 = undefined;
        var w: std.Io.Writer = .fixed(&buf);
        sim.printViolations(&w) catch {};
        std.debug.print("{s}\n", .{w.buffered()});
    }
    try testing.expect(s.ok);
    // Every kind ran but the rare purge, and reports were refused message
    // by message as well as applied.
    errdefer std.debug.print("{any}\n", .{s.queues});
    for (std.enums.values(families.Queues.Kind)) |k| {
        if (k == .purge) continue;
        try testing.expect(s.queues.applied[@backingInt(k)] > 0);
    }
    try testing.expect(s.queues.items_applied > 0 and s.queues.items_refused > 0);
    try testing.expect(s.family_checks > 0);
    for (sim.nodes) |*node| try testing.expect(node.queues.store.strict_keys);
}

/// The same for consumer groups, with queue entries beside them.
fn groupsTestScenario(seed: u64) Scenario {
    var scenario = actionsTestScenario(seed);
    scenario.action_percent = 0;
    scenario.queue_percent = 10;
    scenario.group_percent = 70;
    scenario.stream_config_percent = 4;
    // As the slice sets it: room for a group entry's items.
    scenario.payload_max = @max(scenario.payload_max, 1024);
    return scenario;
}

test "vopr sim: a consumer-groups run matches the ledger at every entry, and its replicas agree on group state" {
    var sim = try Simulator.init(testing.allocator, groupsTestScenario(1), .{});
    defer sim.deinit();
    const s = try sim.run();
    if (!s.ok) {
        var buf: [4096]u8 = undefined;
        var w: std.Io.Writer = .fixed(&buf);
        sim.printViolations(&w) catch {};
        std.debug.print("{s}\n", .{w.buffered()});
    }
    try testing.expect(s.ok);
    // Every kind ran, and reports were refused record by record as well
    // as applied.
    errdefer std.debug.print("{any}\n", .{s.groups});
    for (std.enums.values(group_family.ConsumerGroups.Kind)) |k| {
        if (k == .stream_delete or k == .stream_forget) continue;
        try testing.expect(s.groups.applied[@backingInt(k)] > 0);
    }
    try testing.expect(s.groups.items_applied > 0 and s.groups.items_refused > 0);
    try testing.expect(s.family_checks > 0);
}

test "vopr sim: a group deliver that takes the cursor's records before the ready ones fails group_rule" {
    var sim = try Simulator.init(testing.allocator, groupsTestScenario(1), .{ .family_mutant = .group_deliver_cursor_first });
    defer sim.deinit();
    const s = try sim.run();
    try testing.expect(!s.ok);
    var caught = false;
    // Whether it shows as other records leased or as a refusal the
    // ledger doesn't make depends on the caps the run meets; the mutants'
    // pinned scenario holds the words.
    for (sim.checker.violations.items) |v| caught = caught or v.invariant == .group_rule;
    try testing.expect(caught);
}

test "vopr sim: a deliver that passes over the first due message fails queue_rule" {
    var sim = try Simulator.init(testing.allocator, queuesTestScenario(1), .{ .family_mutant = .queue_deliver_wrong_order });
    defer sim.deinit();
    _ = try sim.run();
    var caught = false;
    for (sim.checker.violations.items) |v| caught = caught or (v.invariant == .queue_rule and std.mem.indexOf(u8, v.detail, "first due") != null);
    try testing.expect(caught);
}

test "vopr sim: action entries applied at the replica's own clock fail state_checksum on action state" {
    var sim = try Simulator.init(testing.allocator, actionsTestScenario(1), .{ .family_mutant = .action_node_clock });
    defer sim.deinit();
    _ = try sim.run();
    var caught = false;
    for (sim.checker.violations.items) |v| caught = caught or (v.invariant == .state_checksum and std.mem.indexOf(u8, v.detail, " action.") != null);
    try testing.expect(caught);
}

fn runTicks(sim: *Simulator, n: u64) !void {
    for (0..n) |_| try sim.tick();
}

fn leaderOf(sim: *Simulator) ?NodeId {
    for (sim.nodes) |*node| {
        if (node.up and node.raft.role == .leader) return node.id;
    }
    return null;
}

fn hasViolation(sim: *const Simulator, invariant: Invariant) bool {
    for (sim.checker.violations.items) |v| {
        if (v.invariant == invariant) return true;
    }
    return false;
}

test "vopr sim: a restarted node comes up committed and applied through its disk's watermark, with its config committed" {
    var sim = try Simulator.init(testing.allocator, Scenario.calm(7), .{});
    defer sim.deinit();
    try runTicks(&sim, 3000);
    const l = leaderOf(&sim) orelse return error.NoLeader;
    const f = sim.node_(if (l == 1) 2 else 1);
    sim.crashNode(f);
    const mark = @min(f.disk.watermark(), f.disk.durable_len);
    const warm = sim.warm_restarts;
    try testing.expect(mark > 0);
    try sim.restartNode(f);
    // Before any leader has spoken to it.
    try testing.expectEqual(@as(u64, mark), f.raft.commit_index);
    try testing.expectEqual(f.raft.commit_index, f.raft.last_applied);
    try testing.expect(f.raft.committed_config_index > 0);
    try testing.expect(f.raft.committed_config_index <= mark);
    try testing.expectEqual(warm + 1, sim.warm_restarts);
}

test "vopr sim: a core node repaired during convergence brings a healthy node into the core" {
    var sim = try Simulator.init(testing.allocator, Scenario.calm(7), .{});
    defer sim.deinit();
    try runTicks(&sim, 2000);
    try sim.transitionToConvergence();
    var outside: ?NodeId = null;
    var inside: ?NodeId = null;
    for (sim.nodes, 0..) |*node, i| {
        if (sim.core[i]) inside = node.id else outside = node.id;
    }
    try testing.expect(sim.net.isolated[outside.? - 1]);
    sim.node_(inside.?).replica.diverged = true;
    try sim.repairDiverged();
    // The repaired node is guarded and stays in the core; the outsider
    // joins it, connected, so the core holds a quorum without the guard.
    try testing.expect(Simulator.isLost(sim.node_(inside.?)));
    try testing.expect(sim.core[inside.? - 1]);
    try testing.expect(sim.core[outside.? - 1]);
    try testing.expect(sim.net.core[outside.? - 1]);
    try testing.expect(!sim.net.isolated[outside.? - 1]);
    try testing.expect(sim.node_(outside.?).up);
    // As `run` does: the convergence probes keep the target moving.
    var converged = false;
    for (0..20_000) |_| {
        try sim.tick();
        if (sim.converged()) {
            converged = true;
            break;
        }
    }
    try testing.expect(converged);
}

test "vopr sim: under async flush a restarted node applies nothing before a leader speaks, and still commits its configs" {
    var scenario = Scenario.calm(7);
    scenario.durability = .async_flush;
    var sim = try Simulator.init(testing.allocator, scenario, .{});
    defer sim.deinit();
    try runTicks(&sim, 3000);
    const l = leaderOf(&sim) orelse return error.NoLeader;
    const f = sim.node_(if (l == 1) 2 else 1);
    f.disk.flush();
    sim.crashNode(f);
    const mark = @min(f.disk.watermark(), f.disk.durable_len);
    try testing.expect(mark > 0);
    const warm = sim.warm_restarts;
    try sim.restartNode(f);
    try testing.expectEqual(@as(u64, 0), f.raft.commit_index);
    try testing.expectEqual(@as(u64, 0), f.raft.last_applied);
    try testing.expect(f.raft.committed_config_index > 0);
    try testing.expect(f.raft.committed_config_index <= mark);
    try testing.expectEqual(warm, sim.warm_restarts);
    // The leader's first append commits and applies it.
    try runTicks(&sim, 2000);
    try testing.expect(f.raft.last_applied >= mark);
}

/// Three nodes. The leader commits entries while node y is down; then the
/// leader goes down, node x loses its disk, and both come back. Returns the
/// old leader's id.
fn wipeAVoterBesideAStaleNode(sim: *Simulator) !NodeId {
    try runTicks(sim, 2000);
    const l = leaderOf(sim) orelse return error.NoLeader;
    const x: NodeId = if (l == 1) 2 else 1;
    const y: NodeId = 6 - l - x;
    sim.crashNode(sim.node_(y));
    const committed = sim.node_(l).raft.commit_index;
    try runTicks(sim, 2000);
    if (sim.node_(l).raft.commit_index <= committed) return error.NoProgress;
    sim.crashNode(sim.node_(l));
    sim.wipeNode(sim.node_(x));
    try sim.restartNode(sim.node_(x));
    try sim.restartNode(sim.node_(y));
    try runTicks(sim, 4000);
    return l;
}

test "vopr sim: a wiped voter without the guard elects a node missing committed entries" {
    var scenario = Scenario.calm(7);
    scenario.restart_permille = 0;
    var sim = try Simulator.init(testing.allocator, scenario, .{ .no_lost_log_guard = true });
    defer sim.deinit();
    _ = try wipeAVoterBesideAStaleNode(&sim);
    try testing.expect(hasViolation(&sim, .leader_completeness));
}

test "vopr sim: a wiped voter grants no vote until caught up, and rejoins once the leader is back" {
    var scenario = Scenario.calm(7);
    scenario.restart_permille = 0;
    var sim = try Simulator.init(testing.allocator, scenario, .{});
    defer sim.deinit();
    const l = try wipeAVoterBesideAStaleNode(&sim);
    try testing.expectEqual(@as(usize, 0), sim.checker.violations.items.len);
    try testing.expectEqual(@as(?NodeId, null), leaderOf(&sim));

    try sim.restartNode(sim.node_(l));
    try runTicks(&sim, 6000);
    try testing.expectEqual(@as(usize, 0), sim.checker.violations.items.len);
    for (sim.nodes) |*node| try testing.expectEqual(raft_node.LostLog.none, node.raft.lost_log);
    try testing.expect(leaderOf(&sim) != null);
}

test "vopr sim: with two of three wiped no leader is elected, and force-members on the survivor brings the group back" {
    var scenario = Scenario.calm(11);
    scenario.restart_permille = 0;
    var sim = try Simulator.init(testing.allocator, scenario, .{});
    defer sim.deinit();
    try runTicks(&sim, 2000);
    const l = leaderOf(&sim) orelse return error.NoLeader;
    for (sim.nodes) |*node| {
        if (node.id == l) sim.crashNode(node) else sim.wipeNode(node);
    }
    for (sim.nodes) |*node| try sim.restartNode(node);
    try runTicks(&sim, 5000);
    // The survivor needs a vote, and a lost-log node grants none.
    try testing.expectEqual(@as(?NodeId, null), leaderOf(&sim));
    try testing.expectEqual(@as(usize, 0), sim.checker.violations.items.len);

    // force-members: the survivor's config names only it, and the nodes
    // left out cannot reach it (in production, the retired secret).
    const s = sim.node_(l);
    s.raft.setVoters(&.{l}, s.raft.log.lastIndex());
    for (sim.nodes) |*node| {
        if (node.id != l) sim.net.isolate(node.id);
    }
    const committed = s.raft.commit_index;
    try runTicks(&sim, 3000);
    try testing.expectEqual(@as(?NodeId, l), leaderOf(&sim));
    try testing.expect(s.raft.commit_index > committed);
    try testing.expectEqual(@as(usize, 0), sim.checker.violations.items.len);
}

test "vopr sim: swarms with wiped disks keep every invariant" {
    var wipes: u64 = 0;
    var watched: u64 = 0;
    var seed: u64 = 1;
    while (seed <= 24) : (seed += 1) {
        var scenario = Scenario.fromSeed(seed);
        scenario.wipe_permille = 500;
        scenario.crash_permille = @max(scenario.crash_permille, 2);
        scenario.ticks_safety = 8_000;
        var sim = try Simulator.init(testing.allocator, scenario, .{});
        defer sim.deinit();
        const s = try sim.run();
        if (!s.ok) {
            var buf: [8192]u8 = undefined;
            var w: std.Io.Writer = .fixed(&buf);
            sim.printViolations(&w) catch {};
            std.debug.print("seed {d} (wipes={d}):\n{s}\n", .{ seed, s.wipes, w.buffered() });
        }
        try testing.expect(s.ok);
        wipes += s.wipes;
        watched += s.guards_watched;
    }
    try testing.expect(wipes >= 12);
    // Some runs end with a node still guarded, and convergence waited for
    // it to finish.
    try testing.expect(watched >= 1);
}

/// Seven nodes. A and B stand in one term t, cut off from the rest; X votes
/// for A, loses its disk, restarts, catches up from the old leader L and
/// polls. The moment X's guard is done, the votes are split: X, L and P
/// to A (X's from before the wipe), and X, Q and R to B. Two leaders in t
/// unless every candidacy in t has given up by then.
fn splitVoteAcrossAWipe(sim: *Simulator, stall_candidates: bool) !void {
    try runTicks(sim, 10_000);
    // No new writes, so every log is the same and each candidate's is
    // up to date for every voter.
    sim.scenario.request_percent = 0;
    try runTicks(sim, 2_000);
    const l = leaderOf(sim) orelse return error.NoLeader;
    var rest: [6]NodeId = undefined;
    var n: usize = 0;
    for (sim.nodes) |*node| {
        if (node.id == l) continue;
        rest[n] = node.id;
        n += 1;
    }
    const a = sim.node_(rest[0]);
    const b = sim.node_(rest[1]);
    const x = sim.node_(rest[2]);
    const p = sim.node_(rest[3]);
    const q = sim.node_(rest[4]);
    const r = sim.node_(rest[5]);
    sim.net.isolate(a.id);
    sim.net.isolate(b.id);
    const req_a = a.raft.startElectionNow().?;
    const req_b = b.raft.startElectionNow().?;
    try testing.expectEqual(req_a.term, req_b.term);
    // X had lost touch with L too when A asked.
    x.raft.last_leader_contact_ms = 0;
    const x_for_a = x.raft.handleVoteRequest(req_a);
    try testing.expect(x_for_a.vote_granted);
    // Stalled, A and B do not tick: only their deadline, checked against
    // the clock when they handle a vote, ends their candidacies.
    if (stall_candidates) {
        a.up = false;
        b.up = false;
    }

    sim.wipeNode(x);
    try sim.restartNode(x);
    var guard_ticks: u64 = 0;
    while (x.raft.lost_log != .none) : (guard_ticks += 1) {
        if (guard_ticks > 20_000) return error.GuardNeverDone;
        try sim.tick();
    }

    if (stall_candidates) {
        a.up = true;
        b.up = true;
    }
    a.raft.observeTime(sim.now);
    b.raft.observeTime(sim.now);
    // L is gone from here on, as far as X, P, Q and R can tell.
    for ([_]*SimNode{ x, p, q, r }) |node| node.raft.last_leader_contact_ms = 0;
    const x_for_b = x.raft.handleVoteRequest(req_b);
    const votes_a = [_]raft_node.VoteResponse{ x_for_a, sim.node_(l).raft.handleVoteRequest(req_a), p.raft.handleVoteRequest(req_a) };
    const votes_b = [_]raft_node.VoteResponse{ x_for_b, q.raft.handleVoteRequest(req_b), r.raft.handleVoteRequest(req_b) };
    for (votes_a) |v| if (a.raft.handleVoteResponse(v) == .won) sim.checker.onLeader(a, sim.now);
    for (votes_b) |v| if (b.raft.handleVoteResponse(v) == .won) sim.checker.onLeader(b, sim.now);
}

fn splitVoteScenario() Scenario {
    var scenario = Scenario.calm(21);
    scenario.node_count = 7;
    scenario.restart_permille = 0;
    // Long candidacies, so one is still collecting votes when a guard
    // without the wait finishes.
    scenario.election_timeout_min_ms = 2000;
    scenario.election_timeout_max_ms = 3000;
    scenario.heartbeat_interval_ms = 50;
    return scenario;
}

test "vopr sim: a wiped voter's guard without the boot wait lets a split vote elect two leaders in one term" {
    var sim = try Simulator.init(testing.allocator, splitVoteScenario(), .{ .no_lost_log_wait = true });
    defer sim.deinit();
    try splitVoteAcrossAWipe(&sim, false);
    try testing.expect(hasViolation(&sim, .election_safety));
}

test "vopr sim: with the boot wait, a split vote across a wipe elects no second leader" {
    var sim = try Simulator.init(testing.allocator, splitVoteScenario(), .{});
    defer sim.deinit();
    try splitVoteAcrossAWipe(&sim, false);
    try testing.expectEqual(@as(usize, 0), sim.checker.violations.items.len);
}

test "vopr sim: a wiped voter's acks to a stale leader count toward no commit" {
    var scenario = Scenario.calm(7);
    scenario.restart_permille = 0;
    scenario.election_timeout_min_ms = 1000;
    scenario.election_timeout_max_ms = 2000;
    scenario.heartbeat_interval_ms = 50;
    var sim = try Simulator.init(testing.allocator, scenario, .{});
    defer sim.deinit();
    sim.scenario.request_percent = 2;
    try runTicks(&sim, 6000);
    sim.scenario.request_percent = 0;
    try runTicks(&sim, 500);
    const l = leaderOf(&sim) orelse return error.NoLeader;
    const x: NodeId = if (l == 1) 2 else 1;
    const c: NodeId = 6 - l - x;
    const lead = sim.node_(l);
    const wiped = sim.node_(x);
    const other = sim.node_(c);
    // L is cut off; C wins the next term with X's vote and commits
    // through X.
    sim.net.isolate(l);
    wiped.raft.last_leader_contact_ms = 0;
    other.raft.last_leader_contact_ms = 0;
    const req = other.raft.startElectionNow().?;
    const v = wiped.raft.handleVoteRequest(req);
    try testing.expect(v.vote_granted);
    try testing.expect(other.raft.handleVoteResponse(v) == .won);
    sim.checker.onLeader(other, sim.now);
    try runTicks(&sim, 200);
    try testing.expect(other.raft.commit_index >= other.raft.log.lastIndex());

    // X loses its disk and restarts; C is cut off, and L, still leading
    // the older term inside its check-quorum window, reaches X.
    sim.wipeNode(wiped);
    try sim.restartNode(wiped);
    sim.net.isolate(c);
    sim.net.isolated[l - 1] = false;
    try testing.expect(lead.raft.role == .leader);
    const op = try sim.workload.nextOp();
    const res = try lead.raft.propose(op.entry_type, 0, op.payload);
    var i: usize = 0;
    while (i < 20 and lead.raft.commit_index < res.index) : (i += 1) try runTicks(&sim, 300);
    // X's acks are guarded, so L commits nothing over C's history.
    try testing.expect(lead.raft.commit_index < res.index);
    try testing.expectEqual(@as(usize, 0), sim.checker.violations.items.len);
}

test "vopr sim: swarms with two nodes lost at once keep every invariant" {
    var wipes: u64 = 0;
    var seed: u64 = 100;
    while (seed < 112) : (seed += 1) {
        var scenario = Scenario.fromSeed(seed);
        scenario.node_count = 7;
        scenario.wipe_permille = 700;
        scenario.crash_permille = @max(scenario.crash_permille, 3);
        scenario.ticks_safety = 8_000;
        scenario.max_lost_nodes = 2;
        var sim = try Simulator.init(testing.allocator, scenario, .{});
        defer sim.deinit();
        const s = try sim.run();
        if (!s.ok) {
            var buf: [8192]u8 = undefined;
            var w: std.Io.Writer = .fixed(&buf);
            sim.printViolations(&w) catch {};
            std.debug.print("seed {d} (wipes={d}):\n{s}\n", .{ seed, s.wipes, w.buffered() });
        }
        try testing.expect(s.ok);
        wipes += s.wipes;
    }
    try testing.expect(wipes >= 12);
}

test "vopr sim: a wiped voter does not catch up to a new leader's commit index that lags what it acked" {
    var scenario = Scenario.calm(7);
    scenario.restart_permille = 0;
    scenario.election_timeout_min_ms = 1000;
    scenario.election_timeout_max_ms = 2000;
    scenario.heartbeat_interval_ms = 50;
    scenario.msg_delay_min_ms = 40;
    scenario.msg_delay_max_ms = 50;
    var sim = try Simulator.init(testing.allocator, scenario, .{});
    defer sim.deinit();
    sim.scenario.request_percent = 60;
    try runTicks(&sim, 4000);
    const p = leaderOf(&sim) orelse return error.NoLeader;
    const x: NodeId = if (p == 1) 2 else 1;
    const d: NodeId = 6 - p - x;
    const lead = sim.node_(p);
    const wiped = sim.node_(x);
    const behind = sim.node_(d);
    // D catches up fully and crashes; P commits more with X alone.
    sim.scenario.request_percent = 0;
    try runTicks(&sim, 1500);
    sim.crashNode(behind);
    sim.scenario.request_percent = 60;
    try runTicks(&sim, 300);
    sim.scenario.request_percent = 0;
    try runTicks(&sim, 300);
    try testing.expect(lead.raft.commit_index > behind.disk.entries.items.len);
    // P crashes and X loses its disk; P and D come back and P wins the
    // next term with D's vote. P's commit index starts at 0.
    sim.crashNode(lead);
    sim.wipeNode(wiped);
    try sim.restartNode(lead);
    try sim.restartNode(behind);
    behind.raft.last_leader_contact_ms = 0;
    const req = lead.raft.startElectionNow().?;
    const v = behind.raft.handleVoteRequest(req);
    try testing.expect(v.vote_granted);
    try testing.expect(lead.raft.handleVoteResponse(v) == .won);
    sim.checker.onLeader(lead, sim.now);
    // A partial partition: P and D cannot talk; X reaches both.
    sim.net.cutPair(p, d);
    try sim.restartNode(wiped);
    var ticks: u64 = 0;
    while (wiped.raft.lost_log != .none and ticks < 20_000) : (ticks += 1) try sim.tick();
    // P goes down; D and X are left. X must not vote D in while D lacks
    // what P committed with X.
    sim.crashNode(lead);
    try runTicks(&sim, 6000);
    try testing.expectEqual(@as(usize, 0), sim.checker.violations.items.len);
}

test "vopr sim: stalled candidates past their deadline count no late vote, so a wiped voter's split vote elects no one" {
    var sim = try Simulator.init(testing.allocator, splitVoteScenario(), .{});
    defer sim.deinit();
    try splitVoteAcrossAWipe(&sim, true);
    try testing.expectEqual(@as(usize, 0), sim.checker.violations.items.len);
}

// Five nodes. Y wins term t+1 with X's and B's votes while A, the term-t
// leader, and Z are cut off; then X and Y lose their disks, B is cut off,
// and A, still leading t, keeps X and Y as guarded followers. A guarded
// node's answer is no evidence: X may count only A, Z and B, and B is
// gone, so X must stay guarded and A cannot win t+1 with X.
test "vopr sim: a guarded member's term check answer counts for nothing" {
    var scenario = Scenario.calm(31);
    scenario.node_count = 5;
    scenario.restart_permille = 0;
    scenario.election_timeout_min_ms = 1000;
    scenario.election_timeout_max_ms = 2000;
    scenario.heartbeat_interval_ms = 50;
    var sim = try Simulator.init(testing.allocator, scenario, .{});
    defer sim.deinit();
    sim.scenario.request_percent = 2;
    try runTicks(&sim, 6000);
    sim.scenario.request_percent = 0;
    try runTicks(&sim, 1000);
    const l = leaderOf(&sim) orelse return error.NoLeader;
    var rest: [4]NodeId = undefined;
    var n: usize = 0;
    for (sim.nodes) |*node| {
        if (node.id == l) continue;
        rest[n] = node.id;
        n += 1;
    }
    const a = sim.node_(l);
    const b = sim.node_(rest[0]);
    const x = sim.node_(rest[1]);
    const y = sim.node_(rest[2]);
    const z = sim.node_(rest[3]);
    for ([_]NodeId{ b.id, x.id, y.id }) |id| {
        sim.net.cutPair(a.id, id);
        sim.net.cutPair(z.id, id);
    }
    for ([_]*SimNode{ b, x, y }) |node| node.raft.last_leader_contact_ms = 0;
    const req_y = y.raft.startElectionNow().?;
    for ([_]*SimNode{ x, b }) |voter| {
        if (y.raft.handleVoteResponse(voter.raft.handleVoteRequest(req_y)) == .won) sim.checker.onLeader(y, sim.now);
    }
    try testing.expectEqual(raft_node.Role.leader, y.raft.role);

    sim.wipeNode(x);
    sim.wipeNode(y);
    try sim.restartNode(x);
    try sim.restartNode(y);
    sim.net.isolate(b.id);
    for ([_]NodeId{ x.id, y.id }) |id| {
        for ([_]NodeId{ a.id, z.id }) |other| {
            sim.net.pair_cut[id - 1][other - 1] = false;
            sim.net.pair_cut[other - 1][id - 1] = false;
        }
    }
    try runTicks(&sim, 6000);
    try testing.expect(x.raft.lost_log != .none);

    // A stands for t+1 with Z and X.
    a.raft.observeTime(sim.now);
    for ([_]*SimNode{ x, z }) |node| node.raft.last_leader_contact_ms = 0;
    const req_a = a.raft.startElectionNow().?;
    for ([_]*SimNode{ x, z }) |voter| {
        if (a.raft.handleVoteResponse(voter.raft.handleVoteRequest(req_a)) == .won) sim.checker.onLeader(a, sim.now);
    }
    try testing.expectEqual(@as(usize, 0), sim.checker.violations.items.len);
}

// A guarded node refuses a newer candidate's vote but takes its term, so
// the stale leader it was following hears that term from it and steps
// down rather than keep it as a follower.
test "vopr sim: a guarded node's refused vote moves it past a stale leader's term" {
    var scenario = Scenario.calm(41);
    scenario.restart_permille = 0;
    scenario.election_timeout_min_ms = 1000;
    scenario.election_timeout_max_ms = 2000;
    scenario.heartbeat_interval_ms = 50;
    var sim = try Simulator.init(testing.allocator, scenario, .{});
    defer sim.deinit();
    try runTicks(&sim, 5000);
    const l = leaderOf(&sim) orelse return error.NoLeader;
    const x: NodeId = if (l == 1) 2 else 1;
    const c: NodeId = 6 - l - x;
    const lead = sim.node_(l);
    const wiped = sim.node_(x);
    const other = sim.node_(c);
    sim.net.cutPair(l, c);
    sim.wipeNode(wiped);
    try sim.restartNode(wiped);
    try runTicks(&sim, 300);
    try testing.expect(wiped.raft.lost_log != .none);
    try testing.expectEqual(raft_node.Role.leader, lead.raft.role);
    // C stands; the guarded X refuses but takes C's term.
    other.raft.last_leader_contact_ms = 0;
    const req = other.raft.startElectionNow().?;
    try testing.expect(!wiped.raft.handleVoteRequest(req).vote_granted);
    try runTicks(&sim, 300);
    try testing.expect(lead.raft.role != .leader);
    try testing.expectEqual(@as(usize, 0), sim.checker.violations.items.len);
}

test "vopr sim: a truncated uncommitted config leaves the node with the members the log still names" {
    // Default seed 165: seven nodes, no crashes. A deposed leader's config
    // is truncated; without a recorded membership to fall back to, three
    // nodes were left with none and the group stopped electing.
    var sim = try Simulator.init(testing.allocator, Scenario.fromSeed(165), .{});
    defer sim.deinit();
    const s = try sim.run();
    if (!s.ok) {
        var buf: [8192]u8 = undefined;
        var w: std.Io.Writer = .fixed(&buf);
        sim.printViolations(&w) catch {};
        std.debug.print("{s}\n", .{w.buffered()});
    }
    try testing.expect(s.ok);
}

/// Catching-up seeds that run long enough to create namespaces under every
/// fault the swarm has.
// Re-derived after client writes to a not-ready leader are refused. Every seed
// must still catch ns_stale_id under both the ns_ungated and ns_ready_on_commit
// mutants and refuse creates until ready with no lost id; 76 is one whose
// stopped run also leaves acked ops unapplied (the secondary durability line),
// which the old 2, 3, 4, 6 no longer do.
const CATCHING_UP_SEEDS = [_]u64{ 3, 4, 6, 76 };

test "vopr sim: in every catching-up run, leaders refuse creates until ready, and no create loses its id; some reach a principal's limit" {
    var at_limit: u64 = 0;
    for (CATCHING_UP_SEEDS) |seed| {
        var sim = try Simulator.init(testing.allocator, Scenario.catchingUp(seed), .{});
        defer sim.deinit();
        const s = try sim.run();
        errdefer std.debug.print("seed {d}: {any} {any}\n", .{ seed, s.ns_submits, s.ns });
        try testing.expect(s.ok);
        try testing.expect(s.ns.created >= 20);
        try testing.expect(s.ns_submits.catching_up >= 5);
        try testing.expectEqual(@as(u64, 0), s.ns.stale_ids);
        at_limit += s.ns_submits.at_limit;
    }
    try testing.expect(at_limit > 0);
}

test "vopr sim: a run a violation stopped sums its unapplied acked ops in one secondary line, not as durability violations" {
    var seen_secondary = false;
    for (CATCHING_UP_SEEDS) |seed| {
        var sim = try Simulator.init(testing.allocator, Scenario.catchingUp(seed), .{ .family_mutant = .ns_ungated });
        defer sim.deinit();
        _ = try sim.run();
        try testing.expect(hasViolation(&sim, .ns_stale_id));
        try testing.expect(!hasViolation(&sim, .durability));
        const d = sim.durability_after_stop orelse continue;
        seen_secondary = true;
        var buf: [16 * 1024]u8 = undefined;
        var w: std.Io.Writer = .fixed(&buf);
        try sim.printViolations(&w);
        try testing.expect(std.mem.indexOf(u8, w.buffered(), "durability (secondary, run stopped):") != null);
        try testing.expect(d.count > 0);
    }
    try testing.expect(seen_secondary);
}

/// A calm run's first acked op, taken out of the canonical history.
fn dropAnAckedOp(sim: *Simulator) !void {
    for (sim.workload.ops.items) |op| {
        if (op.state != .acked) continue;
        sim.checker.canonical.items[op.index - 1] = null;
        return;
    }
    return error.NothingAcked;
}

test "vopr sim: a converged run that lost an acked op fails durability" {
    var sim = try Simulator.init(testing.allocator, Scenario.calm(7), .{});
    defer sim.deinit();
    const s = try sim.run();
    try testing.expect(s.ok);
    try dropAnAckedOp(&sim);
    sim.finalDurabilityCheck();
    try testing.expect(hasViolation(&sim, .durability));
    try testing.expectEqual(@as(@TypeOf(sim.durability_after_stop), null), sim.durability_after_stop);
}

test "vopr sim: the same loss after a violation is one secondary line, and no durability violation" {
    var sim = try Simulator.init(testing.allocator, Scenario.calm(7), .{});
    defer sim.deinit();
    _ = try sim.run();
    try dropAnAckedOp(&sim);
    sim.checker.fail(.{ .invariant = .convergence, .node = 0, .index = 0, .tick = sim.now, .detail = "planted" });
    sim.finalDurabilityCheck();
    try testing.expect(!hasViolation(&sim, .durability));
    try testing.expectEqual(@as(u64, 1), sim.durability_after_stop.?.count);
}

const ACCESS_SEEDS = [_]u64{ 1, 2, 3, 4 };

fn accessScenario(seed: u64) Scenario {
    var sc = Scenario.fromSeed(seed);
    sc.access_percent = Scenario.accessPercent(seed);
    return sc;
}

/// Access entries under faults: every replica holds the same rows, live or
/// rebuilt, and the copy answers as they say.
fn accessUnderFaults(seed: u64) !void {
    var sim = try Simulator.init(testing.allocator, accessScenario(seed), .{});
    defer sim.deinit();
    const s = try sim.run();
    errdefer std.debug.print("seed {d}: {any} restarts={d}\n", .{ seed, s.access, s.restarts });
    try testing.expect(s.ok);
    try testing.expect(s.access.applied >= 20);
    try testing.expect(s.access.refused >= 5);
    try testing.expect(s.access.revokes >= 1);
    // One first admin, however many nodes tried.
    try testing.expect(s.access.inits == 1 and s.access.inits_refused >= 1);
}

// A test for each seed: a debug build takes about 10 s for one, and a slow
// CI machine twice that or more, against a limit on each test.
test "vopr sim: access entries under faults: every replica holds the same rows, live or rebuilt, and the copy answers as they say (seed 1)" {
    try accessUnderFaults(ACCESS_SEEDS[0]);
}

test "vopr sim: access entries under faults: every replica holds the same rows, live or rebuilt, and the copy answers as they say (seed 2)" {
    try accessUnderFaults(ACCESS_SEEDS[1]);
}

test "vopr sim: access entries under faults: every replica holds the same rows, live or rebuilt, and the copy answers as they say (seed 3)" {
    try accessUnderFaults(ACCESS_SEEDS[2]);
}

test "vopr sim: access entries under faults: every replica holds the same rows, live or rebuilt, and the copy answers as they say (seed 4)" {
    try accessUnderFaults(ACCESS_SEEDS[3]);
}

comptime {
    std.debug.assert(ACCESS_SEEDS.len == 4); // one more seed needs its own test
}

test "vopr sim: a refused first admin recorded as the first fails access_rule" {
    for (ACCESS_SEEDS) |seed| {
        var sim = try Simulator.init(testing.allocator, accessScenario(seed), .{ .family_mutant = .access_init_twice });
        defer sim.deinit();
        _ = try sim.run();
        errdefer std.debug.print("seed {d}: not caught\n", .{seed});
        try testing.expect(hasViolation(&sim, .access_rule));
    }
}

test "vopr sim: a revoke that leaves its key live fails access_rule" {
    for (ACCESS_SEEDS) |seed| {
        var sim = try Simulator.init(testing.allocator, accessScenario(seed), .{ .family_mutant = .access_revoke_kept });
        defer sim.deinit();
        _ = try sim.run();
        errdefer std.debug.print("seed {d}: not caught\n", .{seed});
        try testing.expect(hasViolation(&sim, .access_rule));
    }
}

fn staleIdUnder(mutant: families.Mutant) !void {
    for (CATCHING_UP_SEEDS) |seed| {
        var sim = try Simulator.init(testing.allocator, Scenario.catchingUp(seed), .{ .family_mutant = mutant });
        defer sim.deinit();
        _ = try sim.run();
        var caught = false;
        for (sim.checker.violations.items) |v| caught = caught or v.invariant == .ns_stale_id;
        errdefer std.debug.print("seed {d}: not caught\n", .{seed});
        try testing.expect(caught);
    }
}

test "vopr sim: a leader that creates namespaces before it is ready fails ns_stale_id" {
    try staleIdUnder(.ns_ungated);
}

test "vopr sim: a leader ready once it has committed, not applied, earlier terms fails ns_stale_id" {
    // Only an apply pause leaves a committed tail unapplied at election:
    // without one these seeds never catch it.
    try staleIdUnder(.ns_ready_on_commit);
}

test "vopr sim: with a leader's reads below the ring answered pending and done later, the run converges" {
    var scenario = Scenario.pendingReads(3);
    // Debug builds run the sim slowly: a shorter run still reaches the ring.
    scenario.ticks_safety = 8_000;
    var sim = try Simulator.init(testing.allocator, scenario, .{});
    defer sim.deinit();
    const s = try sim.run();
    try testing.expect(s.ok);
    // The path was taken, not skipped: pending reads were handed back done.
    try testing.expect(s.pending_reads > 0);
}
