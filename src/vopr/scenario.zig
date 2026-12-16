//! VOPR Scenario — swarm-synthesized simulation configuration
//!
//! A Scenario is the complete, deterministic description of one simulation
//! run: cluster shape, fault probabilities, network behavior, durability
//! model, and workload profile. Every field derives from a single seed
//! (swarm testing, per TigerBeetle), so seed → scenario → run is fully
//! reproducible.
//!
//! Scenarios serialize to JSON (`writeJson`) so a run can be pinned and
//! replayed exactly: a pinned bare seed would silently become a
//! different, passing scenario the moment the sampling in `fromSeed`
//! changes.

const std = @import("std");
const PRNG = @import("stdx").PRNG;

/// How Raft hard state (current_term, voted_for) behaves across a crash.
/// `.persisted` is the Raft spec and the default: the node persists through
/// its hard-state sink before acting, as production does with HARDSTATE.
/// `.volatile_state` gives nodes no sink (a node with no data dir); running
/// in that mode demonstrates the split-brain hazard rather than testing
/// toward the target, so `fromSeed` never selects it — a scenario must
/// set it explicitly.
pub const HardStateMode = enum {
    persisted,
    volatile_state,

    pub fn name(self: HardStateMode) []const u8 {
        return switch (self) {
            .persisted => "persisted",
            .volatile_state => "volatile",
        };
    }
};

/// When appended log entries become durable relative to the ack.
/// Mirrors the server `Durability` config: `.sync` before responding,
/// `.async_flush` on an interval — so a crash inside the window loses
/// acked entries. That loss is `.async_flush`'s documented contract —
/// loss inside the window is the mode's semantics, not a finding.
pub const DurabilityMode = enum {
    sync,
    async_flush,

    pub fn name(self: DurabilityMode) []const u8 {
        return switch (self) {
            .sync => "sync",
            .async_flush => "async_flush",
        };
    }
};

const MAX_NODES = @import("network.zig").MAX_NODES;

/// AppendEntries batch ceiling. Payload and ring-capacity sampling are
/// constrained against this so a single batch can never evict its own
/// head mid-apply.
pub const MAX_BATCH: u32 = 64;

/// The most payload a scenario with transaction limits gives an entry: room
/// for a transaction of the built-in most ops, on a ring where `MAX_BATCH` of
/// them still fill only half (`TXN_LOG_CAPACITY`).
pub const TXN_PAYLOAD_MAX: u32 = 8192;
pub const TXN_LOG_CAPACITY: usize = TXN_PAYLOAD_MAX * MAX_BATCH * 2;
/// The most payload any other op draws beside them, the size it would be
/// without limits.
pub const TXN_OTHER_OPS_PAYLOAD_MAX: u32 = 2048;
/// What a node's limit is drawn from: the built-in default, and either side.
const TXN_LIMIT_CHOICES = [_]u16{ 8, 16, 32, 64, 128, TXN_LIMIT_MOST };
const TXN_LIMIT_MOST: u16 = 256;

/// The outsider takes the id after the members', within the network's 8.
pub const MAX_NODES_WITH_OUTSIDER: u8 = 7;

pub const Scenario = struct {
    seed: u64,

    // ── Cluster shape ──────────────────────────────────────────────────
    /// 3, 5, or 7 nodes (RaftNode MAX_PEERS = 7 caps total at 8).
    node_count: u8,
    /// Raft log hot-ring capacity in bytes per node.
    log_capacity: usize,
    /// True when this scenario deliberately violates the ring-floor
    /// constraint to exercise eviction with no catch-up path.
    small_ring: bool,

    // ── Phases (simulated milliseconds; 1 tick = 1 ms) ─────────────────
    ticks_safety: u64,
    ticks_convergence: u64,

    // ── Durability model ───────────────────────────────────────────────
    hard_state: HardStateMode,
    durability: DurabilityMode,
    /// Flush interval for `.async_flush`, in ticks.
    flush_interval_ms: u64,

    // ── Network faults ─────────────────────────────────────────────────
    msg_delay_min_ms: u64,
    msg_delay_max_ms: u64,
    /// Percent chance an individual message is dropped.
    drop_percent: u8,
    /// Percent chance an individual message is duplicated.
    duplicate_percent: u8,
    /// Per-tick per-mille chance a partition forms when none is active.
    partition_permille: u16,
    partition_min_ms: u64,
    partition_max_ms: u64,

    // ── Process faults ─────────────────────────────────────────────────
    /// Per-tick per-node crash chance (per-mille).
    crash_permille: u16,
    /// Per-tick per-crashed-node restart chance (per-mille).
    restart_permille: u16,
    /// Per-mille of crashes that also lose data: half the whole disk (the
    /// node restarts with no log), half only the hard state (it keeps its
    /// log). Guarded on restart either way; the simulator's
    /// `max_lost_nodes` (one by default) caps how many are lost at once.
    wipe_permille: u16,
    /// How many nodes may be lost (wiped and not yet done with the guard)
    /// at once. More than a minority can lose committed data whatever Raft
    /// does; two in a larger group has guarded nodes answering each
    /// other's term checks.
    max_lost_nodes: u8,

    // ── Workload ───────────────────────────────────────────────────────
    /// Percent chance per tick that a client submits an op.
    request_percent: u8,
    payload_min: u32,
    payload_max: u32,

    // ── Raft timing ────────────────────────────────────────────────────
    election_timeout_min_ms: u64,
    election_timeout_max_ms: u64,
    heartbeat_interval_ms: u64,
    /// Resend an inflight AppendEntries after this many ticks w/o reply;
    /// also the RPC slack each node's lost-log boot wait allows.
    rpc_timeout_ms: u64,

    // ── Membership and clocks ──────────────────────────────────────────
    /// Per-tick per-mille chance the leader changes the membership: adds a
    /// node that is not a member as a replica, promotes a caught-up one, or
    /// removes a voter (itself included).
    config_change_permille: u16 = 0,
    /// Each node's clock runs at 1 ± up to this many parts per million of
    /// the simulation's.
    clock_drift_ppm: u32 = 0,
    /// Each node's wall clock is set up to this far either side of true,
    /// and now and then one steps by up to this much: what the leader's
    /// stamps must stay ordered through.
    clock_skew_ms: u32 = 0,
    /// A node with the cluster secret but no seat (id `node_count + 1`):
    /// per tick, at this chance, it sends a member a vote request at a
    /// raised term, skipping pre-vote, or an append claiming to lead, with
    /// a real member's history as its prefix (a removed member's log) and
    /// forged entries after it, or a term check. It speaks under its own
    /// id: any holder of the secret can also link as a member's id, which
    /// no frame guard stops, and this mode doesn't try.
    outsider_permille: u16 = 0,
    /// One plus the id of the workload op whose entry every node fails to
    /// apply, as an applier bug would; 0 for none. Every node must halt at
    /// the same entry.
    halt_op: u64 = 0,
    /// Once every core member the leader knows halted, an operator's repair skips the entry,
    /// and every node goes on past it.
    repair_halt: bool = false,
    /// Percent of workload ops that are action entries, made from the
    /// proposing leader's own action state as its handler makes them.
    action_percent: u8 = 0,
    /// The same for queue entries.
    queue_percent: u8 = 0,
    /// Percent of ops that are consumer-group and stream entries.
    group_percent: u8 = 0,
    /// Percent of ops that are processing job entries.
    processing_percent: u8 = 0,
    /// Percent of ops that are workflow definition entries.
    workflow_percent: u8 = 0,
    /// Percent of ops that write, delete and reap keys whose TTL runs out,
    /// in a namespace of their own (`Workload.REAP_NS`).
    kv_reap_percent: u8 = 0,
    /// Of the workflow runs' entries, the share bulk deletes: 0 but in the
    /// bulk-deletes slice.
    bulk_delete_percent: u8 = 0,
    /// Percent of ops that alter the default namespace's run-history quota
    /// or bind its part, as shard 0 and a shard's leader would: the quota's
    /// arms then meet binds, stale binds and rebinds under faults.
    quota_percent: u8 = 0,
    /// Percent of ops that are access entries (principals, keys, grants),
    /// applied on shard 0 and held to the copy shards authorize against.
    access_percent: u8 = 0,
    /// The share of memory every replica's stores are bound to, so the
    /// memory gate refuses client writes past it and each verdict is
    /// checked (`memory_gate.zig`); 0 for none, as the server is unbound.
    memory_share: u64 = 0,
    /// Of consumer-group ops, the percent that create or alter one of the
    /// streams (`stream_config`); 0 in a pin made before there were any.
    stream_config_percent: u8 = 0,
    /// About one workload op in sixteen creates a namespace, through shard
    /// 0's own create path. Off, the workload is what it was before
    /// creates existed.
    namespace_creates: bool = false,
    /// Per-tick per-mille chance an up node stops applying for up to
    /// `apply_lag_max_ms`, so its committed tail runs ahead of what it has
    /// applied, and it can win an election that way. At 0, nothing is
    /// drawn for it.
    apply_lag_permille: u16 = 0,
    apply_lag_max_ms: u32 = 0,
    /// Permille of a leader's reads below the ring for a peer that answer
    /// pending, as one handed to the bulk I/O thread does, and are done
    /// within `pending_read_max_ticks`, out of order across peers.
    pending_read_permille: u16 = 0,
    pending_read_max_ticks: u32 = 0,
    /// Permille of the entries a node applies that it snapshots after; most
    /// of its restarts then start from its newest one and replay the rest of
    /// its log. 0, and nothing is drawn for it.
    snapshot_permille: u16 = 0,
    /// Each node's own limit on a KV transaction's ops, indexed by id - 1: a
    /// model of `[kv] max_txn_ops`. A leader proposes only batches within its
    /// own, and every replica applies whatever committed. All 0, the workload
    /// is what it was before limits existed: no large batches, no gate.
    txn_limits: [MAX_NODES]u16 = @splat(0),

    /// Derive a complete scenario from a seed. Every run samples a
    /// different point in fault space; the constraints below keep the
    /// main swarm out of fails-by-design territory (see `smallRing`).
    pub fn fromSeed(seed: u64) Scenario {
        var prng = PRNG.init(seed);
        const r = prng.random();

        const node_count: u8 = switch (r.uintLessThan(u8, 3)) {
            0 => 3,
            1 => 5,
            else => 7,
        };

        const election_min: u64 = r.intRangeAtMost(u64, 100, 300);
        const election_max: u64 = election_min + r.intRangeAtMost(u64, 100, 300);

        const delay_min: u64 = r.intRangeAtMost(u64, 1, 10);
        const delay_max: u64 = delay_min + r.intRangeAtMost(u64, 1, 40);

        // 64 KiB .. 1 MiB ring; payload capped so MAX_BATCH max-size
        // entries fill at most half the ring (batch cannot evict its own
        // head, EntryTooLarge unreachable from protocol-legal input).
        const log_capacity = @as(usize, 64 * 1024) << @intCast(r.uintLessThan(u8, 5));
        const payload_ceiling: u32 = @intCast(log_capacity / (2 * MAX_BATCH));
        const payload_max = @min(r.intRangeAtMost(u32, 64, 2048), payload_ceiling);

        return .{
            .seed = seed,
            .node_count = node_count,
            .log_capacity = log_capacity,
            .small_ring = false,
            .ticks_safety = r.intRangeAtMost(u64, 10_000, 40_000),
            .ticks_convergence = 60_000,
            .hard_state = .persisted,
            .durability = if (r.uintLessThan(u8, 100) < 70) DurabilityMode.sync else .async_flush,
            .flush_interval_ms = 1000,
            .msg_delay_min_ms = delay_min,
            .msg_delay_max_ms = delay_max,
            .drop_percent = r.intRangeAtMost(u8, 0, 20),
            .duplicate_percent = r.intRangeAtMost(u8, 0, 5),
            .partition_permille = r.intRangeAtMost(u16, 0, 10),
            .partition_min_ms = r.intRangeAtMost(u64, 200, 1000),
            .partition_max_ms = r.intRangeAtMost(u64, 1000, 5000),
            .crash_permille = r.intRangeAtMost(u16, 0, 5),
            .restart_permille = r.intRangeAtMost(u16, 5, 50),
            .request_percent = r.intRangeAtMost(u8, 5, 60),
            .payload_min = 16,
            .payload_max = @max(16, payload_max),
            .election_timeout_min_ms = election_min,
            .election_timeout_max_ms = election_max,
            .heartbeat_interval_ms = @max(10, election_min / 4),
            .rpc_timeout_ms = @max(50, delay_max * 3),
            // Drawn last so the fields above keep their values per seed.
            .wipe_permille = if (r.uintLessThan(u8, 3) == 0) r.intRangeAtMost(u16, 100, 500) else 0,
            .max_lost_nodes = if (node_count >= 5 and r.boolean()) 2 else 1,
            .config_change_permille = if (r.uintLessThan(u8, 3) == 0) r.intRangeAtMost(u16, 1, 5) else 0,
            .clock_drift_ppm = r.intRangeAtMost(u32, 0, 2000),
            .clock_skew_ms = if (r.boolean()) r.intRangeAtMost(u32, 1, 10_000) else 0,
        };
    }

    /// The membership slice: the leader changes the membership often, with
    /// partitions to strand a leader holding a change the others never
    /// take, and crashes to lose one across a restart.
    pub fn memberships(seed: u64) Scenario {
        var s = fromSeed(seed);
        s.config_change_permille = 5;
        s.partition_permille = @max(s.partition_permille, 3);
        s.crash_permille = @max(s.crash_permille, 2);
        s.restart_permille = @max(s.restart_permille, 20);
        return s;
    }

    /// The outsider slice: same sampling as `fromSeed`, at most seven
    /// members so the outsider has an id, and an outsider busy enough to
    /// reach every member many times a run.
    pub fn outsider(seed: u64) Scenario {
        var s = fromSeed(seed);
        s.node_count = @min(s.node_count, MAX_NODES_WITH_OUTSIDER);
        s.outsider_permille = 50;
        return s;
    }

    /// The halt slice: same sampling as `fromSeed`, with one of the first
    /// ops halting every node that applies it. Sync durability: an async
    /// crash may legally erase a committed entry, the halting one too, and
    /// agreement is only owed on history that stays.
    pub fn halting(seed: u64) Scenario {
        var s = fromSeed(seed);
        s.durability = .sync;
        var prng = PRNG.init(std.hash.Wyhash.hash(0x4A17, std.mem.asBytes(&seed)));
        s.halt_op = prng.intRange(u64, 1, 64);
        s.repair_halt = prng.boolean();
        return s;
    }

    /// The catching-up slice: same sampling as `fromSeed`, with namespace
    /// creates, and nodes that fall behind on applying long enough to win
    /// an election before they catch up: what a leader must wait out
    /// before it chooses a namespace id.
    pub fn catchingUp(seed: u64) Scenario {
        var s = fromSeed(seed);
        s.namespace_creates = true;
        s.apply_lag_permille = 2;
        s.apply_lag_max_ms = @intCast(2 * s.election_timeout_max_ms);
        return s;
    }

    /// The transaction-limit slice: same sampling as `fromSeed`, with the
    /// limits on, and a shorter safety phase, since every restart replays
    /// each large batch.
    pub fn txnLimits(seed: u64) Scenario {
        var s = fromSeed(seed);
        s.addTxnLimits();
        s.ticks_safety = @min(s.ticks_safety, 20_000);
        return s;
    }

    /// The node every shard of a multi-shard server lives on: one replica
    /// per group, so nothing to partition, no membership to change, and no
    /// disk another replica could restore.
    pub fn makeOneNode(s: *Scenario) void {
        s.node_count = 1;
        s.partition_permille = 0;
        s.config_change_permille = 0;
        s.wipe_permille = 0;
        s.max_lost_nodes = 1;
        s.outsider_permille = 0;
    }

    /// Beside any slice: nodes that snapshot, and crash often enough to start
    /// from one. A group's log is durable before it commits, since a member
    /// of one that flushes on an interval doesn't start from a snapshot
    /// (`Simulator.snapshotsOn`); a lone node keeps the mode it drew.
    pub fn addSnapshots(s: *Scenario) void {
        s.snapshot_permille = 20;
        if (s.node_count > 1) s.durability = .sync;
        s.crash_permille = @max(s.crash_permille, 1);
        s.restart_permille = @max(s.restart_permille, 20);
    }

    /// Draw each node a limit, with one node at the built-in most, and another
    /// at or below the default, so a batch that one leader may propose is
    /// always above another node's own limit. Payloads and the ring grow to
    /// hold batches that large.
    pub fn addTxnLimits(s: *Scenario) void {
        var prng = PRNG.init(std.hash.Wyhash.hash(0x7A71, std.mem.asBytes(&s.seed)));
        const r = prng.random();
        for (s.txn_limits[0..s.node_count]) |*limit| limit.* = TXN_LIMIT_CHOICES[r.uintLessThan(usize, TXN_LIMIT_CHOICES.len)];
        const high = r.uintLessThan(u8, s.node_count);
        const low = (high + 1 + r.uintLessThan(u8, s.node_count - 1)) % s.node_count;
        s.txn_limits[high] = TXN_LIMIT_MOST;
        s.txn_limits[low] = @min(s.txn_limits[low], 32);
        s.log_capacity = TXN_LOG_CAPACITY;
        s.payload_max = TXN_PAYLOAD_MAX;
    }

    pub fn hasTxnLimits(s: *const Scenario) bool {
        return std.mem.max(u16, &s.txn_limits) != 0;
    }

    /// Limits a run can do something with, as `addTxnLimits` draws them: each
    /// node has one, one is at the built-in most, one is below it, and payloads
    /// hold a batch that large. Anything else would pass having tested nothing.
    pub fn validTxnLimits(s: *const Scenario) bool {
        if (!s.hasTxnLimits()) return true;
        if (s.node_count > s.txn_limits.len) return false;
        for (s.txn_limits[s.node_count..]) |limit| if (limit != 0) return false;
        const own = s.txn_limits[0..s.node_count];
        if (std.mem.min(u16, own) == 0 or std.mem.min(u16, own) == TXN_LIMIT_MOST or std.mem.max(u16, own) != TXN_LIMIT_MOST) return false;
        return s.payload_max >= TXN_PAYLOAD_MAX and s.payload_min <= TXN_OTHER_OPS_PAYLOAD_MAX and @as(usize, s.payload_max) * MAX_BATCH <= s.log_capacity / 2;
    }

    /// The node's own limit; 0 when the scenario has none.
    pub fn txnLimit(s: *const Scenario, id: u32) u16 {
        return s.txn_limits[id - 1];
    }

    /// The lost-disk slice: same sampling as `fromSeed`, with crashes that
    /// often lose a disk or its hard state, up to two lost nodes at once in
    /// groups of five or more, and partitions to put a guarded node beside
    /// a stale leader.
    pub fn wipes(seed: u64) Scenario {
        var s = fromSeed(seed);
        s.wipe_permille = 600;
        s.crash_permille = @max(s.crash_permille, 3);
        s.restart_permille = @max(s.restart_permille, 20);
        s.partition_permille = @max(s.partition_permille, 3);
        s.max_lost_nodes = if (s.node_count >= 5) 2 else 1;
        return s;
    }

    /// The queues slice: as the actions slice, with a share of the ops
    /// queue entries instead.
    pub fn queues(seed: u64) Scenario {
        var s = fromSeed(seed);
        // The actions slice's stream: the same runs, queue entries in place
        // of action ones.
        var prng = PRNG.init(std.hash.Wyhash.hash(0xAC71, std.mem.asBytes(&seed)));
        s.queue_percent = prng.random().intRangeAtMost(u8, 25, 60);
        s.ticks_safety = @max(s.ticks_safety, prng.random().intRangeAtMost(u64, 30_000, 60_000));
        s.crash_permille = @min(s.crash_permille, 1);
        s.partition_permille = @min(s.partition_permille, 2);
        return s;
    }

    /// The processing slice: as the queues slice, with a share of the ops
    /// processing job entries instead.
    pub fn processing(seed: u64) Scenario {
        var s = queues(seed);
        var prng = PRNG.init(std.hash.Wyhash.hash(0x9B, std.mem.asBytes(&seed)));
        s.queue_percent = 0;
        s.processing_percent = prng.random().intRangeAtMost(u8, 25, 60);
        return s;
    }

    /// The workflows slice: as the queues slice, with a share of the ops
    /// workflow definition entries instead.
    pub fn workflows(seed: u64) Scenario {
        var s = queues(seed);
        var prng = PRNG.init(std.hash.Wyhash.hash(0x9C, std.mem.asBytes(&seed)));
        s.queue_percent = 0;
        s.workflow_percent = prng.random().intRangeAtMost(u8, 25, 60);
        s.quota_percent = quotaPercent(seed);
        return s;
    }

    /// The bulk-deletes slice's share, from its seed alone.
    pub fn bulkDeletePercent(seed: u64) u8 {
        var prng = PRNG.init(std.hash.Wyhash.hash(0xA3, std.mem.asBytes(&seed)));
        return prng.random().intRangeAtMost(u8, 4, 15);
    }

    /// The KV reap slice: the plain workload, with a share of the ops keys
    /// written with short TTLs, deleted and reaped, and CAS writes naming
    /// versions the keys had before they went.
    pub fn kvReaps(seed: u64) Scenario {
        var s = fromSeed(seed);
        var prng = PRNG.init(std.hash.Wyhash.hash(0x9D, std.mem.asBytes(&seed)));
        s.kv_reap_percent = prng.random().intRangeAtMost(u8, 20, 50);
        return s;
    }

    /// The consumer-groups slice: as the queues slice, with a share of the
    /// ops group and stream entries, and queue entries beside them so the
    /// shard's held bytes are shared for real.
    pub fn consumerGroups(seed: u64) Scenario {
        var s = queues(seed);
        var prng = PRNG.init(std.hash.Wyhash.hash(0xC6, std.mem.asBytes(&seed)));
        s.queue_percent = prng.random().intRangeAtMost(u8, 5, 15);
        s.group_percent = prng.random().intRangeAtMost(u8, 40, 70);
        // Fixed, not drawn, so the draws after it are what they were.
        s.stream_config_percent = 4;
        // Room for a group entry's items: a deliver's ready list, a
        // report's records, an expire's leases.
        s.payload_max = @max(s.payload_max, 1024);
        // And a ring a full batch of them still fills only half of.
        s.log_capacity = @max(s.log_capacity, std.math.ceilPowerOfTwoAssert(usize, 2 * @as(usize, s.payload_max) * MAX_BATCH));
        return s;
    }

    /// The actions slice: same sampling as `fromSeed`, with a share of the
    /// ops action entries, and a run long enough for leases to expire after
    /// a new leader's grace.
    /// A quota share of the ops in the slices whose families judge it, from a
    /// draw of its own so no other draw moves: none in a quarter of seeds.
    /// The access entries' share of the ops (`--access`), from a draw of
    /// its own so no other draw moves.
    pub fn accessPercent(seed: u64) u8 {
        var prng = PRNG.init(std.hash.Wyhash.hash(0xACC5, std.mem.asBytes(&seed)));
        return prng.random().intRangeAtMost(u8, 8, 25);
    }

    fn quotaPercent(seed: u64) u8 {
        var prng = PRNG.init(std.hash.Wyhash.hash(0x9A07, std.mem.asBytes(&seed)));
        const n = prng.random().uintAtMost(u8, 8);
        return if (n < 2) 0 else n;
    }

    pub fn actions(seed: u64) Scenario {
        var s = fromSeed(seed);
        var prng = PRNG.init(std.hash.Wyhash.hash(0xAC71, std.mem.asBytes(&seed)));
        s.action_percent = prng.random().intRangeAtMost(u8, 25, 60);
        s.quota_percent = quotaPercent(seed);
        s.ticks_safety = @max(s.ticks_safety, prng.random().intRangeAtMost(u64, 30_000, 60_000));
        // Leaders that last: a lease outlives one only if the next stays
        // up through its grace, a lease long, after taking over.
        s.crash_permille = @min(s.crash_permille, 1);
        s.partition_permille = @min(s.partition_permille, 2);
        return s;
    }

    /// The deliberately-small-ring slice: same sampling as `fromSeed` but
    /// the ring is shrunk below the floor so eviction outruns replication
    /// and every repair of a lagging follower reads below the ring. A seed
    /// here converges only if that path is whole.
    pub fn smallRing(seed: u64) Scenario {
        var s = fromSeed(seed);
        s.small_ring = true;
        s.log_capacity = 8 * 1024;
        // Eviction pressure needs traffic: an idle seed never outruns even an
        // 8 KiB ring, so force the request rate to the sampling maximum.
        s.request_percent = 60;
        // Keep single entries appendable — the point is eviction pressure,
        // not EntryTooLarge.
        s.payload_max = 256;
        return s;
    }

    /// The small ring, with a leader's reads below it for a peer answered
    /// `pending` and done later, as the bulk I/O thread does. The draws come
    /// from the disk's own generator, so the small ring's stream is the same.
    pub fn pendingReads(seed: u64) Scenario {
        var s = smallRing(seed);
        s.pending_read_permille = 400;
        s.pending_read_max_ticks = 300;
        return s;
    }

    /// No faults, small cluster, roomy ring — the sanity baseline:
    /// if calm fails, the harness is broken, not Flo.
    pub fn calm(seed: u64) Scenario {
        var s = fromSeed(seed);
        s.node_count = 3;
        s.ticks_safety = 5_000;
        s.drop_percent = 0;
        s.duplicate_percent = 0;
        s.partition_permille = 0;
        s.crash_permille = 0;
        s.wipe_permille = 0;
        s.max_lost_nodes = 1;
        s.durability = .sync;
        s.log_capacity = 4 * 1024 * 1024;
        s.payload_max = 2048;
        s.config_change_permille = 0;
        s.clock_drift_ppm = 0;
        s.clock_skew_ms = 0;
        return s;
    }

    /// Serialize to JSON. Hand-rolled: stable field order, no dependence
    /// on std.json output shape — a serialized scenario is re-loadable
    /// and replayable exactly.
    pub fn writeJson(self: *const Scenario, writer: anytype) !void {
        try writer.print(
            \\{{
            \\  "seed": {d},
            \\  "node_count": {d},
            \\  "log_capacity": {d},
            \\  "small_ring": {},
            \\  "ticks_safety": {d},
            \\  "ticks_convergence": {d},
            \\  "hard_state": "{s}",
            \\  "durability": "{s}",
            \\  "flush_interval_ms": {d},
            \\  "msg_delay_min_ms": {d},
            \\  "msg_delay_max_ms": {d},
            \\  "drop_percent": {d},
            \\  "duplicate_percent": {d},
            \\  "partition_permille": {d},
            \\  "partition_min_ms": {d},
            \\  "partition_max_ms": {d},
            \\  "crash_permille": {d},
            \\  "restart_permille": {d},
            \\  "wipe_permille": {d},
            \\  "max_lost_nodes": {d},
            \\  "request_percent": {d},
            \\  "payload_min": {d},
            \\  "payload_max": {d},
            \\  "election_timeout_min_ms": {d},
            \\  "election_timeout_max_ms": {d},
            \\  "heartbeat_interval_ms": {d},
            \\  "rpc_timeout_ms": {d},
            \\  "config_change_permille": {d},
            \\  "clock_drift_ppm": {d},
            \\  "clock_skew_ms": {d},
            \\  "outsider_permille": {d},
            \\  "halt_op": {d},
            \\
        , .{
            self.seed,                    self.node_count,            self.log_capacity,
            self.small_ring,              self.ticks_safety,          self.ticks_convergence,
            self.hard_state.name(),       self.durability.name(),     self.flush_interval_ms,
            self.msg_delay_min_ms,        self.msg_delay_max_ms,      self.drop_percent,
            self.duplicate_percent,       self.partition_permille,    self.partition_min_ms,
            self.partition_max_ms,        self.crash_permille,        self.restart_permille,
            self.wipe_permille,           self.max_lost_nodes,        self.request_percent,
            self.payload_min,             self.payload_max,           self.election_timeout_min_ms,
            self.election_timeout_max_ms, self.heartbeat_interval_ms, self.rpc_timeout_ms,
            self.config_change_permille,  self.clock_drift_ppm,       self.clock_skew_ms,
            self.outsider_permille,       self.halt_op,
        });
        // A second print: one format takes at most 32 arguments.
        try writer.print(
            \\  "repair_halt": {},
            \\  "action_percent": {d},
            \\  "queue_percent": {d},
            \\  "group_percent": {d},
            \\  "processing_percent": {d},
            \\  "workflow_percent": {d},
            \\  "kv_reap_percent": {d},
            \\  "bulk_delete_percent": {d},
            \\  "quota_percent": {d},
            \\  "access_percent": {d},
            \\  "memory_share": {d},
            \\  "stream_config_percent": {d},
            \\  "namespace_creates": {},
            \\  "apply_lag_permille": {d},
            \\  "apply_lag_max_ms": {d},
            \\  "pending_read_permille": {d},
            \\  "pending_read_max_ticks": {d},
            \\  "snapshot_permille": {d},
            \\  "txn_limits": [{d}, {d}, {d}, {d}, {d}, {d}, {d}, {d}]
            \\}}
            \\
        , .{ self.repair_halt, self.action_percent, self.queue_percent, self.group_percent, self.processing_percent, self.workflow_percent, self.kv_reap_percent, self.bulk_delete_percent, self.quota_percent, self.access_percent, self.memory_share, self.stream_config_percent, self.namespace_creates, self.apply_lag_permille, self.apply_lag_max_ms, self.pending_read_permille, self.pending_read_max_ticks, self.snapshot_permille, self.txn_limits[0], self.txn_limits[1], self.txn_limits[2], self.txn_limits[3], self.txn_limits[4], self.txn_limits[5], self.txn_limits[6], self.txn_limits[7] });
    }

    /// Parse a scenario back from `writeJson` output — the pin format.
    pub fn fromJsonSlice(allocator: std.mem.Allocator, bytes: []const u8) !Scenario {
        const parsed = try std.json.parseFromSlice(std.json.Value, allocator, bytes, .{});
        defer parsed.deinit();
        if (parsed.value != .object) return error.InvalidField;
        const obj = parsed.value.object;
        // A pin is hand-editable: an unrecognised mode must fail loudly, never
        // fall through to a default and run a different scenario.
        const hard_state: HardStateMode = if (try jsonEnum(obj, "hard_state", &.{ "persisted", "volatile" })) .persisted else .volatile_state;
        const durability: DurabilityMode = if (try jsonEnum(obj, "durability", &.{ "sync", "async_flush" })) .sync else .async_flush;
        const small_ring_v = obj.get("small_ring") orelse return error.MissingField;
        if (small_ring_v != .bool) return error.InvalidField;
        const scenario: Scenario = .{
            .seed = try jsonU64(obj, "seed"),
            .node_count = try jsonInt(u8, obj, "node_count"),
            .log_capacity = try jsonInt(usize, obj, "log_capacity"),
            .small_ring = small_ring_v.bool,
            .ticks_safety = try jsonU64(obj, "ticks_safety"),
            .ticks_convergence = try jsonU64(obj, "ticks_convergence"),
            .hard_state = hard_state,
            .durability = durability,
            .flush_interval_ms = try jsonU64(obj, "flush_interval_ms"),
            .msg_delay_min_ms = try jsonU64(obj, "msg_delay_min_ms"),
            .msg_delay_max_ms = try jsonU64(obj, "msg_delay_max_ms"),
            .drop_percent = try jsonInt(u8, obj, "drop_percent"),
            .duplicate_percent = try jsonInt(u8, obj, "duplicate_percent"),
            .partition_permille = try jsonInt(u16, obj, "partition_permille"),
            .partition_min_ms = try jsonU64(obj, "partition_min_ms"),
            .partition_max_ms = try jsonU64(obj, "partition_max_ms"),
            .crash_permille = try jsonInt(u16, obj, "crash_permille"),
            .restart_permille = try jsonInt(u16, obj, "restart_permille"),
            .wipe_permille = try jsonInt(u16, obj, "wipe_permille"),
            .max_lost_nodes = try jsonInt(u8, obj, "max_lost_nodes"),
            .request_percent = try jsonInt(u8, obj, "request_percent"),
            .payload_min = try jsonInt(u32, obj, "payload_min"),
            .payload_max = try jsonInt(u32, obj, "payload_max"),
            .election_timeout_min_ms = try jsonU64(obj, "election_timeout_min_ms"),
            .election_timeout_max_ms = try jsonU64(obj, "election_timeout_max_ms"),
            .heartbeat_interval_ms = try jsonU64(obj, "heartbeat_interval_ms"),
            .rpc_timeout_ms = try jsonU64(obj, "rpc_timeout_ms"),
            .config_change_permille = try jsonInt(u16, obj, "config_change_permille"),
            .clock_drift_ppm = try jsonInt(u32, obj, "clock_drift_ppm"),
            // Absent from pins written before it: those ran without skew.
            .clock_skew_ms = if (obj.get("clock_skew_ms") == null) 0 else try jsonInt(u32, obj, "clock_skew_ms"),
            .outsider_permille = if (obj.get("outsider_permille") == null) 0 else try jsonInt(u16, obj, "outsider_permille"),
            .halt_op = if (obj.get("halt_op") == null) 0 else try jsonU64(obj, "halt_op"),
            .repair_halt = if (obj.get("repair_halt")) |v| switch (v) {
                .bool => |b| b,
                else => return error.InvalidField,
            } else false,
            .action_percent = if (obj.get("action_percent") == null) 0 else try jsonInt(u8, obj, "action_percent"),
            .queue_percent = if (obj.get("queue_percent") == null) 0 else try jsonInt(u8, obj, "queue_percent"),
            .group_percent = if (obj.get("group_percent") == null) 0 else try jsonInt(u8, obj, "group_percent"),
            .processing_percent = if (obj.get("processing_percent") == null) 0 else try jsonInt(u8, obj, "processing_percent"),
            .workflow_percent = if (obj.get("workflow_percent") == null) 0 else try jsonInt(u8, obj, "workflow_percent"),
            .kv_reap_percent = if (obj.get("kv_reap_percent") == null) 0 else try jsonInt(u8, obj, "kv_reap_percent"),
            .bulk_delete_percent = if (obj.get("bulk_delete_percent") == null) 0 else try jsonInt(u8, obj, "bulk_delete_percent"),
            .quota_percent = if (obj.get("quota_percent") == null) 0 else try jsonInt(u8, obj, "quota_percent"),
            .access_percent = if (obj.get("access_percent") == null) 0 else try jsonInt(u8, obj, "access_percent"),
            .memory_share = if (obj.get("memory_share") == null) 0 else try jsonInt(u64, obj, "memory_share"),
            .stream_config_percent = if (obj.get("stream_config_percent") == null) 0 else try jsonInt(u8, obj, "stream_config_percent"),
            .namespace_creates = if (obj.get("namespace_creates")) |v| switch (v) {
                .bool => |b| b,
                else => return error.InvalidField,
            } else false,
            .apply_lag_permille = if (obj.get("apply_lag_permille") == null) 0 else try jsonInt(u16, obj, "apply_lag_permille"),
            .apply_lag_max_ms = if (obj.get("apply_lag_max_ms") == null) 0 else try jsonInt(u32, obj, "apply_lag_max_ms"),
            .pending_read_permille = if (obj.get("pending_read_permille") == null) 0 else try jsonInt(u16, obj, "pending_read_permille"),
            .pending_read_max_ticks = if (obj.get("pending_read_max_ticks") == null) 0 else try jsonInt(u32, obj, "pending_read_max_ticks"),
            .snapshot_permille = if (obj.get("snapshot_permille") == null) 0 else try jsonInt(u16, obj, "snapshot_permille"),
            .txn_limits = try jsonTxnLimits(obj),
        };
        if (!scenario.validTxnLimits()) return error.InvalidField;
        return scenario;
    }
};

/// Absent in a scenario recorded before limits existed: none.
fn jsonTxnLimits(obj: std.json.ObjectMap) ![MAX_NODES]u16 {
    var limits: [MAX_NODES]u16 = @splat(0);
    const v = obj.get("txn_limits") orelse return limits;
    if (v != .array or v.array.items.len != MAX_NODES) return error.InvalidField;
    for (v.array.items, &limits) |item, *limit| {
        if (item != .integer or item.integer < 0 or item.integer > TXN_LIMIT_MOST) return error.InvalidField;
        limit.* = @intCast(item.integer);
    }
    return limits;
}

fn jsonU64(obj: std.json.ObjectMap, key: []const u8) !u64 {
    const v = obj.get(key) orelse return error.MissingField;
    if (v != .integer or v.integer < 0) return error.InvalidField;
    return @intCast(v.integer);
}

/// Range-checked narrowing: an out-of-range pin value is an error, not a
/// panic.
fn jsonInt(comptime T: type, obj: std.json.ObjectMap, key: []const u8) !T {
    return std.math.cast(T, try jsonU64(obj, key)) orelse error.InvalidField;
}

/// True when the field equals `names[0]`, false for `names[1]`, error for
/// anything else.
fn jsonEnum(obj: std.json.ObjectMap, key: []const u8, names: []const []const u8) !bool {
    const v = obj.get(key) orelse return error.MissingField;
    if (v != .string) return error.InvalidField;
    if (std.mem.eql(u8, v.string, names[0])) return true;
    if (std.mem.eql(u8, v.string, names[1])) return false;
    return error.InvalidField;
}

// ═══════════════════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════════════════

const testing = std.testing;

test "vopr scenario: deterministic from seed" {
    const a = Scenario.fromSeed(42);
    const b = Scenario.fromSeed(42);
    try testing.expectEqual(a, b);
}

test "vopr scenario: different seeds differ beyond the seed field" {
    // Normalize the embedded seed first — otherwise this passes even if
    // fromSeed ignored its input entirely.
    var a = Scenario.fromSeed(1);
    const b = Scenario.fromSeed(2);
    a.seed = b.seed;
    try testing.expect(!std.meta.eql(a, b));
}

test "vopr scenario: a limits scenario gives each node a limit, some high and some low, and round-trips" {
    for (1..200) |seed| {
        const s = Scenario.txnLimits(seed);
        var lowest: u16 = 256;
        var highest: u16 = 0;
        for (s.txn_limits[0..s.node_count]) |limit| {
            lowest = @min(lowest, limit);
            highest = @max(highest, limit);
        }
        try testing.expectEqual(@as(u16, 256), highest);
        try testing.expect(lowest > 0 and lowest <= 32);
        for (s.txn_limits[s.node_count..]) |limit| try testing.expectEqual(@as(u16, 0), limit);
        // A full batch of max-size payloads must fit in half the ring.
        try testing.expect(@as(usize, s.payload_max) * MAX_BATCH <= s.log_capacity / 2);
        var buf: [4096]u8 = undefined;
        var w: std.Io.Writer = .fixed(&buf);
        try s.writeJson(&w);
        const back = try Scenario.fromJsonSlice(testing.allocator, w.buffered());
        try testing.expectEqualSlices(u16, &s.txn_limits, &back.txn_limits);
    }
    try testing.expect(!Scenario.fromSeed(1).hasTxnLimits());
}

test "vopr scenario: limits that would test nothing don't load" {
    const load = struct {
        fn of(s: Scenario) !Scenario {
            var buf: [4096]u8 = undefined;
            var w: std.Io.Writer = .fixed(&buf);
            try s.writeJson(&w);
            return Scenario.fromJsonSlice(testing.allocator, w.buffered());
        }
    }.of;
    var good = Scenario.txnLimits(1);
    good.node_count = 3;
    good.txn_limits = @splat(0);
    good.txn_limits[0] = 8;
    good.txn_limits[2] = 256;
    good.txn_limits[1] = 32;
    _ = try load(good);
    _ = try load(Scenario.fromSeed(1));

    var bad = good;
    bad.txn_limits[0] = 0; // the first node has none
    try testing.expectError(error.InvalidField, load(bad));
    bad = good;
    bad.txn_limits[1] = 0; // a node would refuse every batch
    try testing.expectError(error.InvalidField, load(bad));
    bad = good;
    bad.txn_limits[3] = 8; // past the group
    try testing.expectError(error.InvalidField, load(bad));
    bad = good;
    bad.txn_limits[2] = 128; // no node reaches the most
    try testing.expectError(error.InvalidField, load(bad));
    bad = good;
    bad.txn_limits = .{ 256, 256, 256, 0, 0, 0, 0, 0 }; // no node is below a batch
    try testing.expectError(error.InvalidField, load(bad));
    bad = good;
    bad.payload_max = 256; // payloads can't hold a large batch
    try testing.expectError(error.InvalidField, load(bad));
    bad = good;
    bad.log_capacity = 64 * 1024; // a replication batch wouldn't fit the ring
    try testing.expectError(error.InvalidField, load(bad));
    bad = good;
    bad.payload_min = TXN_OTHER_OPS_PAYLOAD_MAX + 1; // above what other ops draw
    try testing.expectError(error.InvalidField, load(bad));
}

test "vopr scenario: the consumer-groups slice keeps the batch/ring constraint with its payload floor" {
    for (0..500) |seed| {
        const s = Scenario.consumerGroups(seed);
        try testing.expect(s.payload_max >= 1024 and s.payload_max >= s.payload_min);
        try testing.expect(@as(usize, s.payload_max) * MAX_BATCH <= s.log_capacity / 2);
        try testing.expect(s.group_percent > 0);
    }
}

test "vopr scenario: swarm bounds and batch/ring constraint" {
    for (0..500) |seed| {
        const s = Scenario.fromSeed(seed);
        try testing.expect(s.node_count == 3 or s.node_count == 5 or s.node_count == 7);
        try testing.expect(s.election_timeout_max_ms > s.election_timeout_min_ms);
        try testing.expect(s.msg_delay_max_ms >= s.msg_delay_min_ms);
        try testing.expect(s.payload_min >= 16 and s.payload_max >= s.payload_min);
        // A full batch of max-size payloads must fit in half the ring.
        try testing.expect(@as(usize, s.payload_max) * MAX_BATCH <= s.log_capacity / 2);
        try testing.expect(!s.small_ring);
    }
}

test "vopr scenario: small-ring slice breaks the floor on purpose" {
    const s = Scenario.smallRing(7);
    try testing.expect(s.small_ring);
    try testing.expect(s.log_capacity < 64 * 1024);
    // Single entries still fit comfortably.
    try testing.expect(@as(usize, s.payload_max) * 4 < s.log_capacity);
}

test "vopr scenario: calm has no faults" {
    const s = Scenario.calm(123);
    try testing.expectEqual(@as(u8, 0), s.drop_percent);
    try testing.expectEqual(@as(u16, 0), s.partition_permille);
    try testing.expectEqual(@as(u16, 0), s.crash_permille);
    try testing.expectEqual(DurabilityMode.sync, s.durability);
}

test "vopr scenario: json round-trips through fromJsonSlice" {
    var buf: [4096]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    const original = Scenario.smallRing(321);
    try original.writeJson(&w);
    const loaded = try Scenario.fromJsonSlice(testing.allocator, w.buffered());
    try testing.expectEqual(original, loaded);
}

test "vopr scenario: pin parsing rejects bad values instead of guessing" {
    const bad_enum =
        \\{"seed":1,"node_count":3,"log_capacity":65536,"small_ring":false,"ticks_safety":1,"ticks_convergence":1,"hard_state":"persisted","durability":"async","flush_interval_ms":1,"msg_delay_min_ms":1,"msg_delay_max_ms":1,"drop_percent":0,"duplicate_percent":0,"partition_permille":0,"partition_min_ms":1,"partition_max_ms":1,"crash_permille":0,"restart_permille":1,"request_percent":1,"payload_min":16,"payload_max":64,"election_timeout_min_ms":1,"election_timeout_max_ms":2,"heartbeat_interval_ms":1,"rpc_timeout_ms":1}
    ;
    try testing.expectError(error.InvalidField, Scenario.fromJsonSlice(testing.allocator, bad_enum));
    const out_of_range =
        \\{"seed":1,"node_count":3,"log_capacity":65536,"small_ring":false,"ticks_safety":1,"ticks_convergence":1,"hard_state":"persisted","durability":"sync","flush_interval_ms":1,"msg_delay_min_ms":1,"msg_delay_max_ms":1,"drop_percent":300,"duplicate_percent":0,"partition_permille":0,"partition_min_ms":1,"partition_max_ms":1,"crash_permille":0,"restart_permille":1,"request_percent":1,"payload_min":16,"payload_max":64,"election_timeout_min_ms":1,"election_timeout_max_ms":2,"heartbeat_interval_ms":1,"rpc_timeout_ms":1}
    ;
    try testing.expectError(error.InvalidField, Scenario.fromJsonSlice(testing.allocator, out_of_range));
}

test "vopr scenario: the outsider's rate round-trips, and a pin without it runs with none" {
    var buf: [4096]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    const s = Scenario.outsider(5);
    try testing.expect(s.outsider_permille > 0 and s.node_count <= MAX_NODES_WITH_OUTSIDER);
    try s.writeJson(&w);
    const back = try Scenario.fromJsonSlice(testing.allocator, w.buffered());
    try testing.expectEqual(s.outsider_permille, back.outsider_permille);

    // Written before the field existed: no outsider.
    const old = w.buffered();
    const cut = std.mem.lastIndexOf(u8, old, ",\n  \"outsider_permille\"").?;
    var pin: [4096]u8 = undefined;
    const end = "\n}\n";
    @memcpy(pin[0..cut], old[0..cut]);
    @memcpy(pin[cut..][0..end.len], end);
    const legacy = try Scenario.fromJsonSlice(testing.allocator, pin[0 .. cut + end.len]);
    try testing.expectEqual(@as(u16, 0), legacy.outsider_permille);
}

test "vopr scenario: the halt slice runs sync, halts at one of its first ops, and round-trips through a pin" {
    const s = Scenario.halting(7);
    try testing.expectEqual(DurabilityMode.sync, s.durability);
    try testing.expect(s.halt_op >= 1 and s.halt_op < 64);
    var buf: [2048]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    try s.writeJson(&w);
    const back = try Scenario.fromJsonSlice(testing.allocator, w.buffered());
    try testing.expectEqual(s.halt_op, back.halt_op);
    try testing.expectEqual(s.repair_halt, back.repair_halt);
    // Pins written before it ran without one.
    try testing.expectEqual(@as(u64, 0), Scenario.fromSeed(7).halt_op);
}

test "vopr scenario: json emit parses and fields pair correctly" {
    var buf: [2048]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    const s = Scenario.smallRing(99);
    try s.writeJson(&w);
    const out = w.buffered();

    // Parse for real — a substring check would pass with swapped
    // format/argument pairing or invalid JSON.
    const parsed = try std.json.parseFromSlice(std.json.Value, testing.allocator, out, .{});
    defer parsed.deinit();
    const obj = parsed.value.object;
    try testing.expectEqual(@as(usize, 51), obj.count());
    try testing.expectEqual(@as(i64, s.snapshot_permille), obj.get("snapshot_permille").?.integer);
    try testing.expectEqual(@as(usize, MAX_NODES), obj.get("txn_limits").?.array.items.len);
    try testing.expectEqual(s.repair_halt, obj.get("repair_halt").?.bool);
    try testing.expectEqual(@as(i64, s.action_percent), obj.get("action_percent").?.integer);
    try testing.expectEqual(@as(i64, s.queue_percent), obj.get("queue_percent").?.integer);
    try testing.expectEqual(@as(i64, s.group_percent), obj.get("group_percent").?.integer);
    try testing.expectEqual(@as(i64, s.processing_percent), obj.get("processing_percent").?.integer);
    try testing.expectEqual(@as(i64, s.workflow_percent), obj.get("workflow_percent").?.integer);
    try testing.expectEqual(@as(i64, s.kv_reap_percent), obj.get("kv_reap_percent").?.integer);
    try testing.expectEqual(@as(i64, s.bulk_delete_percent), obj.get("bulk_delete_percent").?.integer);
    try testing.expectEqual(@as(i64, s.quota_percent), obj.get("quota_percent").?.integer);
    try testing.expectEqual(@as(i64, s.access_percent), obj.get("access_percent").?.integer);
    try testing.expectEqual(s.namespace_creates, obj.get("namespace_creates").?.bool);
    try testing.expectEqual(@as(i64, @intCast(s.memory_share)), obj.get("memory_share").?.integer);
    try testing.expectEqual(@as(i64, s.stream_config_percent), obj.get("stream_config_percent").?.integer);
    try testing.expectEqual(@as(i64, s.apply_lag_permille), obj.get("apply_lag_permille").?.integer);
    try testing.expectEqual(@as(i64, s.apply_lag_max_ms), obj.get("apply_lag_max_ms").?.integer);
    try testing.expectEqual(@as(i64, s.outsider_permille), obj.get("outsider_permille").?.integer);
    try testing.expectEqual(@as(i64, @intCast(s.halt_op)), obj.get("halt_op").?.integer);
    try testing.expectEqual(@as(i64, s.config_change_permille), obj.get("config_change_permille").?.integer);
    try testing.expectEqual(@as(i64, s.clock_drift_ppm), obj.get("clock_drift_ppm").?.integer);
    try testing.expectEqual(@as(i64, s.clock_skew_ms), obj.get("clock_skew_ms").?.integer);
    try testing.expectEqual(@as(i64, s.wipe_permille), obj.get("wipe_permille").?.integer);
    try testing.expectEqual(@as(i64, 99), obj.get("seed").?.integer);
    try testing.expectEqual(@as(i64, @intCast(s.log_capacity)), obj.get("log_capacity").?.integer);
    try testing.expect(obj.get("small_ring").?.bool);
    try testing.expectEqualStrings("persisted", obj.get("hard_state").?.string);
    try testing.expectEqual(@as(i64, @intCast(s.partition_min_ms)), obj.get("partition_min_ms").?.integer);
    try testing.expectEqual(@as(i64, @intCast(s.partition_max_ms)), obj.get("partition_max_ms").?.integer);
    try testing.expectEqual(@as(i64, @intCast(s.rpc_timeout_ms)), obj.get("rpc_timeout_ms").?.integer);
}

test "vopr scenario: the queues slice has queue entries and round-trips its share" {
    var buf: [4096]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    const s = Scenario.queues(9);
    try testing.expect(s.queue_percent >= 25 and s.action_percent == 0);
    try s.writeJson(&w);
    const back = try Scenario.fromJsonSlice(testing.allocator, w.buffered());
    try testing.expectEqual(s.queue_percent, back.queue_percent);
}

test "vopr scenario: the consumer-groups slice has group and queue entries and round-trips its shares" {
    var buf: [4096]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    const s = Scenario.consumerGroups(9);
    try testing.expect(s.group_percent >= 40 and s.queue_percent >= 5 and s.action_percent == 0);
    try s.writeJson(&w);
    const back = try Scenario.fromJsonSlice(testing.allocator, w.buffered());
    try testing.expectEqual(s.group_percent, back.group_percent);
    try testing.expectEqual(s.queue_percent, back.queue_percent);
}

test "vopr scenario: the catching-up slice creates namespaces and lags, and round-trips; other slices do neither" {
    var buf: [4096]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    const s = Scenario.catchingUp(9);
    try testing.expect(s.namespace_creates and s.apply_lag_permille > 0 and s.apply_lag_max_ms > 0);
    try s.writeJson(&w);
    try testing.expectEqual(s, try Scenario.fromJsonSlice(testing.allocator, w.buffered()));
    const plain = Scenario.fromSeed(9);
    try testing.expect(!plain.namespace_creates and plain.apply_lag_permille == 0);
}

test "vopr scenario: snapshots beside a slice round-trip, and put a group on durable commits" {
    var s = Scenario.queues(9);
    s.durability = .async_flush;
    s.addSnapshots();
    try testing.expect(s.snapshot_permille > 0 and s.durability == .sync);
    var one = Scenario.queues(9);
    one.durability = .async_flush;
    one.makeOneNode();
    one.addSnapshots();
    try testing.expect(one.durability == .async_flush);

    var buf: [4096]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    try s.writeJson(&w);
    const back = try Scenario.fromJsonSlice(testing.allocator, w.buffered());
    try testing.expectEqual(s.snapshot_permille, back.snapshot_permille);
}
