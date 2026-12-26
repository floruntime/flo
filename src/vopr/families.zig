//! VOPR state families: toy state machines each replica applies, so the
//! checker can compare applied state, not only the log.
//!
//! A family's checksum is a hash of its state in a canonical order (keys
//! in key order, each value field by field), never the order its map
//! happens to hold them in. Two replicas that applied the same history
//! must agree on it, and so must a replica that rebuilt by replay after a
//! restart and one that applied the same entries live.
//!
//! `Kv` is the server's own KV machine on a store of its own, compared by
//! the contract's canonical checksum of each of its families. `Actions`
//! is the same for action runs, and also checks each entry it applies
//! against the state before and after it.
//!
//! `Queues` is the same for queues' messages (`queue_family.zig`).
//!
//! `Namespaces` is shard 0's own namespace handler, its creates applied
//! through the namespaces machine as the server's applier runs it.
//!
//! `Access` is shard 0's access rows (principals, keys, grants), applied
//! through the access machine, with the copy every shard authorizes
//! against rebuilt from them after each entry and held to them.
//!
//! `Mutant` plants the bugs this check exists to catch, one at a time.

const std = @import("std");
const entry_mod = @import("../storage/ual/entry.zig");
const persistence = @import("../storage/persistence.zig");
const store_mod = @import("../contract/store.zig");
const machine_mod = @import("../contract/machine.zig");
const kv_machine = @import("../kv/machine.zig");
const view_mod = @import("../contract/view.zig");
const kv_reap_workload = @import("kv_reap_workload.zig");
const kv_entries = @import("../protocol/kv_entries.zig");
const Workload = @import("workload.zig").Workload;
const limits = @import("../protocol/limits.zig");
const schema = @import("../protocol/schema.zig");
const action_machine = @import("../actions/machine.zig");
const action_ops = @import("../protocol/action_ops.zig");
const hp = @import("../stream/history_producer.zig");
const hm = @import("../stream/history_machine.zig");
const channels = @import("../contract/channels.zig");
const history_lane = @import("history_lane.zig");
const fnv1a64 = @import("stdx").hash.fnv1a64;
const ae = @import("../protocol/action_entries.zig");
const ns_handler = @import("../namespace/handler.zig");
const NamespaceId = @import("../namespace/table.zig").Id;
const namespace_entries = @import("../protocol/namespace_entries.zig");
const ns_machine = @import("../namespace/machine.zig");
const access_machine = @import("../access/machine.zig");
const access_table = @import("../access/table.zig");
const access_entries = @import("../protocol/access_entries.zig");
const ns_table = @import("../namespace/table.zig");

const Allocator = std.mem.Allocator;
const HASH_SEED: u64 = 0xFA81_17E5;

pub const Mutant = enum {
    none,
    /// Apply reads the node's clock instead of the entry's stamp.
    node_clock,
    /// Whether an entry is refused depends on the replica (here, whether
    /// it leads), not on the entry and the state alone.
    local_refusal,
    /// The checksum walks the map in its own order. A replica rebuilt by
    /// replay reserves its map up front, as boot does, so its order
    /// differs from a replica that grew its map live.
    map_order,
    /// Part of an entry's effect runs only when it applies live (a
    /// post-apply hook that owns state), so replay rebuilds less.
    live_only_effect,
    /// A replica rebuilding by replay skips KV's batches.
    kv_replay_skips_batches,
    /// The contract commits a refused entry's staged writes, the same on
    /// every replica: no comparison sees it, so `Kv.apply` checks refusals
    /// itself.
    kv_refused_commits,
    /// A condition is decided by the replica: the leader writes what every
    /// other replica refuses.
    kv_condition_local,
    /// `if_absent` always holds, on every replica: they agree on the wrong
    /// answer, so no comparison sees it, and `Kv.apply` works it out itself.
    kv_if_absent_holds,
    /// A batch's conditions and versions are ignored, on every replica.
    kv_batch_conditions_ignored,
    // Bugs in the actions machine, each planted by rewriting the entry it
    // applies (`Actions.apply` checks the entry as it was): every replica
    // applies the same rewrite, so only the entry checks see them.
    /// A deliver doesn't wait for its run to be due.
    deliver_ignores_due,
    /// An expire ends leases before their deadline.
    expire_ignores_deadline,
    /// An expire ends the run's live lease whichever of its keys it names.
    expire_matches_delivery,
    /// A settle completes the run whatever delivery it names.
    settle_ignores_token,
    /// A failed delivery counts no failure.
    release_counts_nothing,
    /// A settle leaves its delivery's request record behind.
    settle_keeps_request,
    /// An extend holds from now, not from its deliver: past the ceiling.
    extend_ignores_held_since,
    /// Action entries apply at the replica's own clock.
    action_node_clock,
    /// A replica refuses a KV batch above its own transaction limit at apply,
    /// not only at its leader's gate: replicas with lower limits than the
    /// leader that proposed it then drop what the others applied.
    kv_refuses_over_own_limit,
    /// A leader proposes a batch above its own limit.
    leader_ignores_limit,
    /// The machine applies only the first half of a batch, on every replica,
    /// and calls it done: no comparison sees it.
    kv_stops_batch_short,
    /// The machine refuses a large batch on every replica, as a size check
    /// in its apply would: no comparison sees it.
    kv_refuses_large,
    /// Shard 0's leader proposes a create before it has applied every
    /// earlier term's entry, so it may choose an id an earlier leader's
    /// create already took.
    ns_ungated,
    /// The same, once the leader's commit index has passed every earlier
    /// term's entry, applied or not: what only a leader with an unapplied
    /// committed tail can show.
    ns_ready_on_commit,
    /// A leader that steps down keeps its in-flight namespace id: won
    /// again, it allocates past what the group created.
    ns_keeps_alloc,
    /// A create is stored under an id another create took, on every
    /// replica: the apply took an id below the next free one.
    ns_stale_accepted,
    /// A create leaves the live count where it was: the room is counted
    /// short, and the limit passed.
    ns_live_unraised,
    /// A create isn't counted to the principal it was made for.
    ns_made_uncounted,
    /// A leader's limit leaves out the creates it has in flight.
    ns_limit_skips_in_flight,
    /// A revoke leaves its key live, on every replica: only the rule and
    /// the copy check see it.
    access_revoke_kept,
    /// A second node's first admin is refused, but its key is recorded as
    /// the first admin's: the node that won would delete its operator's key.
    access_init_twice,
    // Bugs in the queue machine, planted as the actions ones are: by
    // rewriting the entry it applies, or the state just before it.
    /// A settle completes the message whatever delivery it names.
    queue_settle_ignores_token,
    /// A fail removes its message, as a settle would.
    queue_release_removes,
    /// An expire ends leases before their deadline.
    queue_expire_ignores_deadline,
    /// A deliver passes over the first due message and takes the next.
    queue_deliver_wrong_order,
    /// A deliver takes at most one message, whatever its count.
    queue_deliver_short,
    /// An expire ends only the first live lease it names past due.
    queue_expire_first_only,
    /// A settle also changes a message it doesn't name.
    queue_report_changes_unnamed,
    /// Queue entries apply at the replica's own clock.
    queue_node_clock,
    /// An enqueue applies past the caps it carries.
    queue_cap_unchecked,
    /// An enqueue is refused one short of the caps it carries.
    queue_cap_tightened,
    /// A settle leaves the bytes of the messages it removes held.
    queue_settle_keeps_bytes,
    /// A requeued message keeps its failures: its attempts aren't reset.
    queue_requeue_keeps_failures,
    /// A drop leaves the bytes of the messages it removes counted.
    queue_drop_keeps_bytes,
    // Bugs in the consumer-group machine, planted the same way; the
    // ledger in `group_family.zig` must catch each.
    /// A deliver ignores the leader's ready choice: it takes the stream's
    /// records past the cursor first.
    group_deliver_cursor_first,
    /// An abandon applies as a nack: it counts a failure.
    group_abandon_counts_failure,
    /// An expire applies as late as its latest named live lease: one not
    /// yet due ends.
    group_expire_ignores_deadline,
    /// A settle leaves the bytes of the records it removes held.
    group_settle_keeps_bytes,
    /// A trim leaves its stream's floor where it was.
    stream_trim_leaves_floor,
    /// A group delete leaves its stream's group count one too high.
    group_delete_keeps_count,
    /// An extend applies as if half a lease later: a lease with more than
    /// half left moves.
    group_extend_clock_ahead,
    /// A steal takes a record idle a millisecond, whatever idle time it names.
    group_steal_ignores_idle,
    /// A requeued record keeps a failure: its attempts aren't reset.
    group_requeue_keeps_failures,
    /// A drop leaves the bytes of the records it removes held.
    group_drop_keeps_bytes,
    /// An append's ids start over at its stream's last: it takes ids
    /// an earlier append holds.
    stream_append_reuses_id,
    /// A stop or cancel leaves its job running.
    job_stop_keeps_running,
    /// A remove leaves its job stored.
    job_remove_keeps_job,
    /// A submit past the shard's job limit is stored all the same.
    job_limit_unchecked,
    /// A forget drops a tombstone its groups still count.
    stream_forget_ignores_groups,
    /// A clean removes an append above its stream's floor too.
    stream_clean_crosses_floor,
    /// A delete's tombstone keeps no last id or floor, so a stream made
    /// again takes ids from the start.
    stream_recreate_restarts_ids,
    /// An alter adding retention leaves its stream out of the retention
    /// index, so the retention duty never visits it.
    stream_alter_drops_retained,

    /// Whether the bug is in a node's transaction limit: a run with none
    /// never reaches it.
    pub fn needsTxnLimits(m: Mutant) bool {
        return m == .kv_refuses_over_own_limit or m == .leader_ignores_limit or m == .kv_refuses_large or m == .kv_stops_batch_short;
    }

    /// Whether the bug is in the actions machine: a run with no action
    /// entries never reaches it.
    pub fn inActions(m: Mutant) bool {
        return switch (m) {
            .none, .node_clock, .local_refusal, .map_order, .live_only_effect, .kv_replay_skips_batches, .kv_refused_commits, .kv_condition_local, .kv_if_absent_holds, .kv_batch_conditions_ignored, .kv_refuses_over_own_limit, .leader_ignores_limit, .kv_refuses_large, .kv_stops_batch_short, .ns_ungated, .ns_ready_on_commit, .ns_keeps_alloc, .ns_stale_accepted, .ns_live_unraised, .ns_made_uncounted, .ns_limit_skips_in_flight, .access_revoke_kept, .access_init_twice => false,
            .deliver_ignores_due, .expire_ignores_deadline, .expire_matches_delivery, .settle_ignores_token, .release_counts_nothing, .settle_keeps_request, .extend_ignores_held_since, .action_node_clock => true,
            .queue_settle_ignores_token, .queue_release_removes, .queue_expire_ignores_deadline, .queue_deliver_wrong_order, .queue_deliver_short, .queue_expire_first_only, .queue_report_changes_unnamed, .queue_node_clock, .queue_cap_unchecked, .queue_cap_tightened, .queue_settle_keeps_bytes, .queue_requeue_keeps_failures, .queue_drop_keeps_bytes => false,
            .group_deliver_cursor_first, .group_abandon_counts_failure, .group_expire_ignores_deadline, .group_settle_keeps_bytes, .stream_trim_leaves_floor, .group_delete_keeps_count, .group_extend_clock_ahead, .group_steal_ignores_idle, .group_requeue_keeps_failures, .group_drop_keeps_bytes, .stream_append_reuses_id, .stream_forget_ignores_groups, .stream_clean_crosses_floor, .stream_recreate_restarts_ids, .stream_alter_drops_retained => false,
            .job_stop_keeps_running, .job_remove_keeps_job, .job_limit_unchecked => false,
        };
    }

    /// Whether the bug is in the access machine: a run with no access
    /// entries never reaches it.
    pub fn inAccess(m: Mutant) bool {
        return m == .access_revoke_kept or m == .access_init_twice;
    }

    /// Whether the bug is in the processing machine's jobs: a run with no
    /// job entries never reaches it.
    pub fn inProcessing(m: Mutant) bool {
        return switch (m) {
            .job_stop_keeps_running, .job_remove_keeps_job, .job_limit_unchecked => true,
            else => false,
        };
    }

    /// Whether the bug is in the queue machine: a run with no queue entries
    /// never reaches it.
    pub fn inQueues(m: Mutant) bool {
        return switch (m) {
            .queue_settle_ignores_token, .queue_release_removes, .queue_expire_ignores_deadline, .queue_deliver_wrong_order, .queue_deliver_short, .queue_expire_first_only, .queue_report_changes_unnamed, .queue_node_clock, .queue_cap_unchecked, .queue_cap_tightened, .queue_settle_keeps_bytes, .queue_requeue_keeps_failures, .queue_drop_keeps_bytes => true,
            else => false,
        };
    }

    /// Whether the bug is in the consumer-group machine: a run with no
    /// group entries never reaches it.
    pub fn inGroups(m: Mutant) bool {
        return switch (m) {
            .group_deliver_cursor_first, .group_abandon_counts_failure, .group_expire_ignores_deadline, .group_settle_keeps_bytes, .stream_trim_leaves_floor, .group_delete_keeps_count, .group_extend_clock_ahead, .group_steal_ignores_idle, .group_requeue_keeps_failures, .group_drop_keeps_bytes, .stream_append_reuses_id, .stream_forget_ignores_groups, .stream_clean_crosses_floor, .stream_recreate_restarts_ids, .stream_alter_drops_retained => true,
            else => false,
        };
    }
};

/// What a family is told about the replica applying an entry. Only a
/// mutant reads it: a correct apply depends on the entry and the state.
pub const Replica = struct {
    mutant: Mutant,
    node_now: u64,
    /// The replica's wall clock, in ns, as a stamp would read it.
    node_wall_ns: u64 = 0,
    leader: bool,
    live: bool,
    /// The replica's own transaction limit; 0 for none.
    txn_limit: u16 = 0,
};

pub const Outcome = enum { ok, refused };

/// Counters over a small key space, written by every workload op: a
/// `kv_delete` removes its key, any other op adds to it. A write is
/// refused when its condition (fresh keys only, for a third of payloads)
/// fails; its staged write is then discarded.
pub const Counter = struct {
    pub const KEYS = 8;

    pub const Value = struct {
        count: u64,
        /// A fold over the payloads written, in log order.
        fold: u64,
        /// The stamp of the last write.
        stamp: u64,
    };

    map: std.AutoHashMapUnmanaged(u64, Value) = .empty,

    pub fn deinit(self: *Counter, allocator: Allocator) void {
        self.map.deinit(allocator);
    }

    /// Empty, as a restarted replica starts. `reserve` sizes the map for
    /// the entries replay will apply, as boot reserves its index map.
    pub fn reset(self: *Counter, allocator: Allocator, reserve: u32) void {
        self.map.clearRetainingCapacity();
        if (reserve > 0) self.map.ensureTotalCapacity(allocator, reserve) catch @panic("sim OOM");
    }

    pub fn owns(entry_type: u8) bool {
        return switch (@as(entry_mod.EntryType, @fromBackingInt(entry_type))) {
            .kv_put, .kv_delete, .stream_append, .ts_write => true,
            else => false,
        };
    }

    pub fn apply(self: *Counter, allocator: Allocator, e: *const entry_mod.Entry, r: Replica) Outcome {
        const h = std.hash.Wyhash.hash(HASH_SEED, e.payload);
        const key = h % KEYS;
        if (e.header.entry_type == @backingInt(entry_mod.EntryType.kv_delete)) {
            return if (self.map.remove(key)) .ok else .refused;
        }
        const prev = self.map.get(key);
        var conditional = h % 3 == 0;
        if (r.mutant == .local_refusal) conditional = conditional and r.leader;
        if (conditional and prev != null) return .refused;
        // Staged: nothing is written until the entry is known to be ok.
        const base: Value = prev orelse .{ .count = 0, .fold = 0, .stamp = 0 };
        var staged: Value = .{
            .count = base.count + 1,
            .fold = std.hash.Wyhash.hash(base.fold, std.mem.asBytes(&h)),
            .stamp = if (r.mutant == .node_clock) r.node_now else e.header.timestamp_ns,
        };
        if (r.mutant == .live_only_effect and !r.live) staged.fold = base.fold;
        self.map.put(allocator, key, staged) catch @panic("sim OOM");
        return .ok;
    }

    pub fn checksum(self: *const Counter, mutant: Mutant) u64 {
        var hasher = std.hash.Wyhash.init(HASH_SEED);
        if (mutant == .map_order) {
            var it = self.map.iterator();
            while (it.next()) |kv| hashPair(&hasher, kv.key_ptr.*, kv.value_ptr.*);
            return hasher.final();
        }
        var keys: [KEYS]u64 = undefined;
        var n: usize = 0;
        var it = self.map.keyIterator();
        while (it.next()) |k| : (n += 1) keys[n] = k.*;
        std.mem.sortUnstable(u64, keys[0..n], {}, std.sort.asc(u64));
        for (keys[0..n]) |k| hashPair(&hasher, k, self.map.get(k).?);
        return hasher.final();
    }

    fn hashPair(hasher: *std.hash.Wyhash, key: u64, v: Value) void {
        hasher.update(std.mem.asBytes(&key));
        hasher.update(std.mem.asBytes(&v.count));
        hasher.update(std.mem.asBytes(&v.fold));
        hasher.update(std.mem.asBytes(&v.stamp));
    }
};

/// KV as the server applies it: its machine, on a store of this replica's
/// own. The store is strict, so an applier touching a key its entry didn't
/// declare fails the run; VOPR builds ReleaseSafe, where a store would only
/// count it.
pub const Kv = struct {
    store: store_mod.Store,
    scratch: std.heap.ArenaAllocator,
    /// The highest version each of the reap workload's keys has had, in any
    /// of its lives: a key written after it went must start past it.
    reap_versions: [kv_reap_workload.KEYS]?u64 = @splat(null),
    /// What `ReapRuleBroken` broke.
    reap_broke: ?[]const u8 = null,
    /// What an entry did, for a run's counts (`Counts`).
    pub const Effect = enum {
        other,
        /// Refused before staging anything.
        refused,
        /// A batch refused, which has staged writes by then.
        staged_refused,
        /// A put refused for its condition or cas_version.
        condition_refused,
        /// A batch refused for one of those, which has staged writes by then.
        batch_condition_refused,
        /// A put with a condition or cas_version that held.
        condition_held,
        /// A JSON patch merged into the value: a set below `$`.
        merged,
        /// A JSON patch that deleted a field.
        field_deleted,
        /// Refused past its shard's share, which the memory checker judges.
        memory_refused,
        /// A reap that dropped one of the keys it names.
        reaped,
    };

    /// Entries by outcome, each counted once however many replicas apply it.
    pub const Counts = struct {
        refusals: u64 = 0,
        staged_refusals: u64 = 0,
        merges: u64 = 0,
        field_deletes: u64 = 0,
        condition_refusals: u64 = 0,
        conditions_held: u64 = 0,
        batch_condition_refusals: u64 = 0,
        /// Counted by the simulator, which knows what a batch asked.
        batch_conditions_held: u64 = 0,
        reaps: u64 = 0,

        pub fn count(self: *Counts, o: Effect) void {
            switch (o) {
                .other => {},
                .refused, .memory_refused => self.refusals += 1,
                .staged_refused => {
                    self.refusals += 1;
                    self.staged_refusals += 1;
                },
                .condition_refused => {
                    self.refusals += 1;
                    self.condition_refusals += 1;
                },
                .batch_condition_refused => {
                    self.refusals += 1;
                    self.staged_refusals += 1;
                    self.condition_refusals += 1;
                    self.batch_condition_refusals += 1;
                },
                .condition_held => self.conditions_held += 1,
                .merged => self.merges += 1,
                .field_deleted => self.field_deletes += 1,
                .reaped => self.reaps += 1,
            }
        }
    };

    /// The families compared, in the order `checksums` returns them.
    pub const FAMILIES = [_]u16{ kv_machine.Values.ID, kv_machine.History.ID, kv_machine.NsCounts.ID };

    pub fn init(allocator: Allocator) Kv {
        var kv: Kv = .{ .store = store_mod.Store.init(allocator), .scratch = std.heap.ArenaAllocator.init(allocator) };
        kv.store.strict_keys = true;
        return kv;
    }

    pub fn deinit(self: *Kv) void {
        self.store.deinit();
        self.scratch.deinit();
    }

    /// Empty, as a restarted replica starts; still strict.
    pub fn reset(self: *Kv) void {
        self.reap_versions = @splat(null);
        self.store.clear();
        std.debug.assert(self.store.strict_keys);
    }

    pub fn owns(entry_type: u8) bool {
        return kv_machine.owns(@fromBackingInt(entry_type));
    }

    /// Apply `e` as the shard does. A refusal is an answer, not an error,
    /// but it must leave every family as it was: `RefusalChangedState` if
    /// one moved. `ConditionDecidedWrong` if a put's condition came out other
    /// than the key as it stood says, and `BatchRefusedWrong` if a batch that
    /// asks what can't hold was refused for another reason or op. Any other
    /// error (a halt, out of memory) is one a workload entry must never meet.
    pub fn apply(self: *Kv, e: *const entry_mod.Entry, r: Replica) (persistence.ApplyError || error{ RefusalChangedState, ConditionDecidedWrong, BatchRefusedWrong, ReapRuleBroken })!Effect {
        // Each key as it stood, its value left out: the store's bytes may
        // not outlive the apply.
        var before: [kv_reap_workload.KEYS]?kv_machine.Current = undefined;
        for (&before, 0..) |*b, i| b.* = if (self.reapKey(i)) |c| blk: {
            var copy = c;
            copy.value = "";
            break :blk copy;
        } else null;
        const effect = try self.applyEntry(e, r);
        self.reap_broke = self.reapRule(e, before);
        if (self.reap_broke != null) return error.ReapRuleBroken;
        const named = reapNamed(e);
        for (named, before, 0..) |n, b, i| if (n and b != null and self.reapKey(i) == null) return .reaped;
        return effect;
    }

    fn reapKey(self: *Kv, i: usize) ?kv_machine.Current {
        return (view_mod.ReadView{ .store = &self.store }).get(kv_machine.Values, kv_reap_workload.key(i)) catch null;
    }

    /// The reap workload's keys after `e`, which found each as `before`
    /// says: a reap drops each key it names that had gone by its stamp and
    /// leaves every other one as it was (the leader names what had gone by
    /// its clock, and a write may apply in between), a tombstone keeps no
    /// history, and a key written after it went starts past every version
    /// it had, or a CAS read before it went could match.
    fn reapRule(self: *Kv, e: *const entry_mod.Entry, before: [kv_reap_workload.KEYS]?kv_machine.Current) ?[]const u8 {
        const named = reapNamed(e);
        const stamp = e.header.timestamp_ns;
        for (0..kv_reap_workload.KEYS) |i| {
            const was = before[i];
            const now = self.reapKey(i);
            if (named[i]) if (was) |b| {
                if (kv_reap_workload.gone(b, stamp)) {
                    if (now != null) return "a reap left a key it names that had gone by its stamp";
                } else {
                    const n = now orelse return "a reap dropped a key it names that hadn't gone by its stamp";
                    if (n.version != b.version or n.lsn != b.lsn or n.timestamp_ns != b.timestamp_ns or n.expiry_ns != b.expiry_ns or n.tombstone != b.tombstone)
                        return "a reap changed a key it names that hadn't gone by its stamp";
                }
            };
            const cur = now orelse continue;
            if (cur.tombstone and cur.history_count != 0) return "a tombstone keeps its key's history";
            if (was == null) if (self.reap_versions[i]) |had| if (cur.version <= had) return "a key written after it went repeats a version it had: a CAS read before it went would match";
            self.reap_versions[i] = @max(self.reap_versions[i] orelse 0, cur.version);
        }
        return null;
    }

    /// Which of the reap workload's keys `e` reaps.
    fn reapNamed(e: *const entry_mod.Entry) [kv_reap_workload.KEYS]bool {
        var out: [kv_reap_workload.KEYS]bool = @splat(false);
        if (e.header.entry_type != @backingInt(entry_mod.EntryType.kv_reap)) return out;
        var diag: schema.Diagnostic = .{};
        const p = kv_entries.Reap.decodeAll(e.payload, &diag) catch return out;
        var it = p.keys.iterator();
        while (it.next() catch return out) |k| for (0..kv_reap_workload.KEYS) |i| {
            if (std.mem.eql(u8, k.key, kv_reap_workload.key(i))) out[i] = true;
        };
        return out;
    }

    fn applyEntry(self: *Kv, e: *const entry_mod.Entry, r: Replica) (persistence.ApplyError || error{ RefusalChangedState, ConditionDecidedWrong, BatchRefusedWrong })!Effect {
        // Every replica may agree on a wrong decision, so no checksum sees it.
        const holds: ?bool = if (r.mutant == .kv_condition_local) null else if (conditionalPut(e)) |p| self.conditionHolds(p, e.header.timestamp_ns) else null;
        if (r.mutant == .kv_replay_skips_batches and !r.live and e.header.entry_type == @backingInt(entry_mod.EntryType.kv_batch)) return .other;
        if (r.mutant == .kv_refuses_over_own_limit and r.txn_limit != 0 and e.header.entry_type == @backingInt(entry_mod.EntryType.kv_batch) and kv_entries.batchOpCount(e.payload) > r.txn_limit) return .staged_refused;
        if (r.mutant == .kv_refuses_large and e.header.entry_type == @backingInt(entry_mod.EntryType.kv_batch) and kv_entries.batchOpCount(e.payload) > limits.MAX_OPS_PER_TXN / 2) return .staged_refused;
        var out: persistence.Result = .{};
        out.reset(e);
        const before = self.commits();
        if (r.mutant == .kv_refused_commits) {
            try self.applyCommittingRefusals(e, &out);
        } else if (r.mutant == .kv_stops_batch_short and e.header.entry_type == @backingInt(entry_mod.EntryType.kv_batch)) {
            var buf: [8192]u8 = undefined;
            var short = e.*;
            short.payload = firstHalf(e.payload, &buf) orelse return error.Halt;
            try machine_mod.applyEntry(&kv_machine.machine, &self.store, &self.scratch, &short, &out);
        } else if (r.mutant == .kv_batch_conditions_ignored and e.header.entry_type == @backingInt(entry_mod.EntryType.kv_batch)) {
            var buf: [8192]u8 = undefined;
            var plain = e.*;
            plain.payload = withoutConditions(e.payload, &buf) orelse return error.Halt;
            try machine_mod.applyEntry(&kv_machine.machine, &self.store, &self.scratch, &plain, &out);
        } else if (ignoresCondition(e, r)) {
            var buf: [8192]u8 = undefined;
            var body = conditionalPut(e).?;
            body.condition = .always;
            body.cas_version = null;
            const bytes = kv_entries.Put.encodeInto(&buf, body) catch return error.Halt;
            const plain = entry_mod.buildEntry(.kv_put, e.header.flags, e.header.term, e.header.index, e.header.timestamp_ns, bytes);
            try machine_mod.applyEntry(&kv_machine.machine, &self.store, &self.scratch, &plain, &out);
        } else {
            try machine_mod.applyEntry(&kv_machine.machine, &self.store, &self.scratch, e, &out);
        }
        // Past its share a write is refused whatever it asks: the memory
        // checker judges that verdict (`memory_gate.zig`).
        if (out.refused()) |rf| if (rf.refusal.reason == .memory_budget) {
            if (!std.mem.eql(u64, &before, &self.commits())) return error.RefusalChangedState;
            return .memory_refused;
        };
        if (holds) |h| if (h != (out.refused() == null)) return error.ConditionDecidedWrong;
        const refusal = out.refused() orelse
            return if (conditionalPut(e) != null) .condition_held else patchEffect(e);
        if (!std.mem.eql(u64, &before, &self.commits())) return error.RefusalChangedState;
        const is_batch = e.header.entry_type == @backingInt(entry_mod.EntryType.kv_batch);
        if (is_batch) if (Workload.batchAnswer(e.payload)) |answer| switch (answer) {
            .holds => {},
            .refuses => |want| {
                var buf: [48]u8 = undefined;
                const prefix = std.fmt.bufPrint(&buf, "the transaction's op {d}: ", .{want.op + 1}) catch return error.Halt;
                if (refusal.refusal.reason != want.reason or !std.mem.startsWith(u8, refusal.refusal.message, prefix)) return error.BatchRefusedWrong;
            },
        };
        if (refusal.refusal.reason == .cas_mismatch or refusal.refusal.reason == .condition_failed) return if (is_batch) .batch_condition_refused else .condition_refused;
        return if (is_batch) .staged_refused else .refused;
    }

    /// Whether a mutant has this replica write `e` as a plain put.
    fn ignoresCondition(e: *const entry_mod.Entry, r: Replica) bool {
        const p = conditionalPut(e) orelse return false;
        return (r.mutant == .kv_condition_local and r.leader) or (r.mutant == .kv_if_absent_holds and p.condition == .if_absent);
    }

    /// The batch with no op asking anything, for `kv_batch_conditions_ignored`.
    fn withoutConditions(payload: []const u8, buf: []u8) ?[]const u8 {
        var diag: schema.Diagnostic = .{};
        const batch = kv_entries.Batch.decodeAll(payload, &diag) catch return null;
        var ops: [limits.MAX_OPS_PER_TXN]kv_entries.BatchOp.Value = undefined;
        var n: usize = 0;
        var it = batch.ops.iterator();
        while (it.next() catch return null) |op| : (n += 1) {
            ops[n] = op;
            ops[n].condition = .always;
            ops[n].cas_version = null;
        }
        var w: schema.Writer = .{ .buf = buf };
        kv_entries.encodeBatch(&w, batch.ns, ops[0..n]) catch return null;
        return w.written();
    }

    /// The batch's first half of its ops, for `kv_stops_batch_short`.
    fn firstHalf(payload: []const u8, buf: []u8) ?[]const u8 {
        var diag: schema.Diagnostic = .{};
        const batch = kv_entries.Batch.decodeAll(payload, &diag) catch return null;
        var ops: [limits.MAX_OPS_PER_TXN]kv_entries.BatchOp.Value = undefined;
        var n: usize = 0;
        var it = batch.ops.iterator();
        while (it.next() catch return null) |op| : (n += 1) ops[n] = op;
        var w: schema.Writer = .{ .buf = buf };
        kv_entries.encodeBatch(&w, batch.ns, ops[0 .. n / 2]) catch return null;
        return w.written();
    }

    /// The counter at stored key `stored` (`id ‖ key`) on this replica, 0
    /// if there is none.
    pub fn counter(self: *Kv, stored: []const u8) i64 {
        const bytes = self.store.get(kv_machine.Values.ID, stored) orelse return 0;
        const current = kv_machine.Current.decode(bytes) catch return 0;
        if (current.tombstone or current.value.len != 8) return 0;
        return std.mem.readInt(i64, current.value[0..8], .little);
    }

    /// What `p` should be answered at `at_ns`, from the key as it stands.
    fn conditionHolds(self: *Kv, p: kv_entries.Put.Value, at_ns: u64) bool {
        // A single-key entry carries its key as `kv.value` keeps it.
        const bytes = self.store.get(kv_machine.Values.ID, p.key);
        const current: ?kv_machine.Current = if (bytes) |b| (kv_machine.Current.decode(b) catch null) else null;
        // Written out, not `expiredAt`: a bug there would be in both, and agree.
        const version: ?u64 = if (current) |c| (if (c.tombstone or (c.expiry_ns > 0 and c.expiry_ns <= at_ns)) null else c.version) else null;
        if (p.cas_version) |want| if (want != (version orelse 0)) return false;
        return switch (p.condition) {
            .always => true,
            .if_absent => version == null,
            .if_present => version != null,
        };
    }

    /// `e` as a put that asks something of its key.
    fn conditionalPut(e: *const entry_mod.Entry) ?kv_entries.Put.Value {
        if (e.header.entry_type != @backingInt(entry_mod.EntryType.kv_put)) return null;
        var diag: schema.Diagnostic = .{};
        const p = kv_entries.Put.decodeAll(e.payload, &diag) catch return null;
        return if (p.condition != .always or p.cas_version != null) p else null;
    }

    /// An applied JSON patch: merged into the value (a set below `$`), or a
    /// field deleted. A set at `$` writes the whole value and merges nothing.
    fn patchEffect(e: *const entry_mod.Entry) Effect {
        if (e.header.entry_type != @backingInt(entry_mod.EntryType.kv_json_patch)) return .other;
        var diag: schema.Diagnostic = .{};
        const p = kv_entries.JsonPatch.decodeAll(e.payload, &diag) catch return .other;
        if (std.mem.eql(u8, p.path, "$")) return .other;
        return if (p.document != null) .merged else .field_deleted;
    }

    /// `machine.applyEntry` without its guard against committing a refused
    /// entry: the bug `kv_refused_commits` plants.
    fn applyCommittingRefusals(self: *Kv, e: *const entry_mod.Entry, out: *persistence.Result) persistence.ApplyError!void {
        _ = self.scratch.reset(.retain_capacity);
        const arena = self.scratch.allocator();
        var keys = view_mod.KeySet.init(arena);
        try kv_machine.machine.keys(e, &keys);
        var view = view_mod.View.init(&self.store, arena, &keys);
        try kv_machine.machine.apply(&view, e, out);
        try view.commit();
    }

    /// Each family's count of records linked, replaced or unlinked.
    fn commits(self: *const Kv) [FAMILIES.len]u64 {
        var out: [FAMILIES.len]u64 = undefined;
        for (FAMILIES, &out) |fam, *c| c.* = self.store.families[fam].commits;
        return out;
    }

    pub fn checksums(self: *Kv) [FAMILIES.len]u64 {
        var sums: [FAMILIES.len]u64 = undefined;
        for (FAMILIES, &sums) |fam, *sum| sum.* = store_mod.checksum(&self.store, fam);
        return sums;
    }
};

/// How far a run's KV batches went past the limits of the nodes they reached.
/// Every count but the two refusals is of batches the machine applied: one it
/// refused left nothing behind, on any replica, so it reached nothing.
pub const TxnCounts = struct {
    /// Batches a leader refused, above its own limit: never proposed.
    leader_refused: u64 = 0,
    /// Batches the machine refused at apply, each counted once.
    machine_refused: u64 = 0,
    /// Batches applied, meaning the machine didn't refuse them, each counted
    /// once however many replicas apply it. `countTxn` checks each applied in
    /// full, by its last op.
    applied: u64 = 0,
    /// Of those, above the default limit, and above half the built-in most:
    /// "large" from here on.
    over_default: u64 = 0,
    over_half: u64 = 0,
    /// The most ops any batch applied.
    largest: u64 = 0,
    /// Applies of a large batch by a replica rebuilding.
    large_replayed: u64 = 0,
    /// Applies by a replica whose own limit is below the batch: live, and
    /// rebuilding.
    over_own_live: u64 = 0,
    over_own_replayed: u64 = 0,
    /// Of the live ones, by a leader, of an earlier term's batch: it came
    /// across a leader change, to a node that would have refused to propose it.
    over_own_across_leaders: u64 = 0,
    /// The same two, of large batches only.
    large_over_own_live: u64 = 0,
    large_across_leaders: u64 = 0,

    pub fn add(self: *TxnCounts, other: TxnCounts) void {
        inline for (comptime std.meta.fieldNames(TxnCounts)) |name| {
            if (comptime std.mem.eql(u8, name, "largest")) continue;
            @field(self, name) += @field(other, name);
        }
        self.largest = @max(self.largest, other.largest);
    }
};

/// The actions machine, as the server applies it, on a strict store of
/// this replica's own. Each entry is also checked against the state
/// before and after it, by the rules a lease must keep, independent of
/// the machine's own checks: those are what a mutant breaks.
pub const Actions = struct {
    store: store_mod.Store,
    scratch: std.heap.ArenaAllocator,
    /// A mutant's rewritten payload.
    rewrite: []u8,
    /// What landed of each run's history: its store is a group of one,
    /// which sends its history to itself.
    landed: history_lane.Landed = .{},
    /// The share of entries made bulk deletes: 0 but in the bulk-deletes
    /// slice, which draws for it.
    bulk_percent: u8 = 0,

    pub const FAMILIES = [_]u16{ action_machine.Defs.ID, action_machine.Runs.ID, action_machine.Ready.ID, action_machine.Deadlines.ID, action_machine.Requests.ID, hm.Actions.ID, action_machine.RunAt.ID, action_machine.Counts.ID, hm.UsageFam.ID, @import("../budget/history_quota.zig").ActionReserved.ID, action_machine.EndedAt.ID, @import("../budget/run_share.zig").RunsFam.ID, @import("../budget/run_share.zig").TotalFam.ID };
    pub const NAMES = [_][]const u8{ "action.def", "action.run", "action.ready", "action.deadline", "action.request", "history.act", "action.run_at", "action.counts", "history.usage", "action.reserved", "action.ended_at", "runs.held", "runs.total" };
    const PLACE: view_mod.Place = .{ .group = 0, .count = 1 };

    pub const Kind = enum { register, delete, invoke, deliver, settle, release, extend, expire, run_delete, runs_delete };

    pub const Effect = struct {
        kind: Kind,
        refused: bool,
        /// A settle, or an expire ending a lease, for a delivery made in an
        /// earlier term: one that outlived its leader.
        cross_term: bool = false,
        /// The rule the entry broke, if it broke one.
        broke: ?[]const u8 = null,
    };

    /// Entries by kind and outcome, each counted once.
    pub const Counts = struct {
        applied: [std.enums.values(Kind).len]u64 = @splat(0),
        refused: [std.enums.values(Kind).len]u64 = @splat(0),
        cross_term_settles: u64 = 0,
        cross_term_expires: u64 = 0,

        pub fn count(self: *Counts, o: Effect) void {
            const k = @backingInt(o.kind);
            if (o.refused) self.refused[k] += 1 else self.applied[k] += 1;
            if (!o.cross_term) return;
            if (o.kind == .settle) self.cross_term_settles += 1 else self.cross_term_expires += 1;
        }

        pub fn add(self: *Counts, other: Counts) void {
            for (&self.applied, other.applied) |*a, b| a.* += b;
            for (&self.refused, other.refused) |*a, b| a.* += b;
            self.cross_term_settles += other.cross_term_settles;
            self.cross_term_expires += other.cross_term_expires;
        }
    };

    pub fn init(allocator: Allocator) Actions {
        var a: Actions = .{ .store = store_mod.Store.init(allocator), .scratch = std.heap.ArenaAllocator.init(allocator), .rewrite = allocator.alloc(u8, ae.Expire.max_size) catch @panic("sim OOM") };
        a.store.strict_keys = true;
        a.store.place = PLACE;
        return a;
    }

    pub fn deinit(self: *Actions) void {
        self.landed.deinit(self.store.allocator);
        self.store.allocator.free(self.rewrite);
        self.store.deinit();
        self.scratch.deinit();
    }

    pub fn reset(self: *Actions) void {
        self.store.clear();
        self.landed.clear(self.store.allocator);
        std.debug.assert(self.store.strict_keys);
        std.debug.assert(std.meta.eql(self.store.place, PLACE));
    }

    pub fn owns(entry_type: u8) bool {
        for (action_machine.machine.entry_types) |t| if (@backingInt(t) == entry_type) return true;
        return false;
    }

    pub fn read(self: *Actions) view_mod.ReadView {
        return .{ .store = &self.store };
    }

    /// A run's record, if it has one.
    pub fn run(self: *Actions, ns: NamespaceId, id: []const u8) ?action_machine.Run.Value {
        var b: [@sizeOf(u32) + ae.MAX_RUN_ID]u8 = undefined;
        const k = view_mod.idKey(&b, ns, id) catch return null;
        const got = self.read().get(action_machine.Runs, k) catch return null;
        return if (got) |r| r.v else null;
    }

    fn kindOf(t: u8) Kind {
        return switch (@as(entry_mod.EntryType, @fromBackingInt(t))) {
            .action_register => .register,
            .action_delete => .delete,
            .action_invoke => .invoke,
            .action_deliver => .deliver,
            .action_settle => .settle,
            .action_release => .release,
            .action_extend => .extend,
            .action_run_delete => .run_delete,
            .action_runs_delete => .runs_delete,
            else => .expire,
        };
    }

    /// The runs an entry names: at most one, or an expire's items.
    const MAX_TOUCHED = ae.MAX_EXPIRE_ITEMS;
    const Touched = struct {
        ns: NamespaceId,
        id: []const u8,
        before: ?action_machine.Run.Value,
    };

    /// Apply `e` as the shard does, then check it. A refusal must leave
    /// every family as it was (`RefusalChangedState`); any other error is
    /// one a workload entry must never meet.
    pub fn apply(self: *Actions, e: *const entry_mod.Entry, r: Replica) (persistence.ApplyError || error{RefusalChangedState})!Effect {
        var diag: schema.Diagnostic = .{};
        const kind = kindOf(e.header.entry_type);
        const stamp = e.header.timestamp_ns;
        // The state before, of every run the entry names; decoded values
        // point into the store, so they are copied out first.
        var before_arena = std.heap.ArenaAllocator.init(self.store.allocator);
        defer before_arena.deinit();
        const ba = before_arena.allocator();
        var touched: std.ArrayListUnmanaged(Touched) = .empty;
        switch (kind) {
            .register, .delete => {},
            .expire => {
                const p = ae.Expire.decodeAll(e.payload, &diag) catch return error.Halt;
                var it = p.items.iterator();
                while (it.next() catch return error.Halt) |item| try self.note(ba, &touched, .of(item.ns), item.run);
            },
            .runs_delete => {
                const p = ae.RunsDelete.decodeAll(e.payload, &diag) catch return error.Halt;
                var it = p.runs.iterator();
                while (it.next() catch return error.Halt) |item| try self.note(ba, &touched, .of(p.ns), item.run);
            },
            inline else => |k| {
                const P = switch (k) {
                    .invoke => ae.Invoke,
                    .deliver => ae.Deliver,
                    .settle => ae.Settle,
                    .release => ae.Release,
                    .extend => ae.Extend,
                    .run_delete => ae.RunDelete,
                    else => comptime unreachable,
                };
                const p = P.decodeAll(e.payload, &diag) catch return error.Halt;
                try self.note(ba, &touched, .of(p.ns), p.run);
            },
        }

        // The action an invoke or deliver names, as it stood: whether it
        // should have been refused.
        var def_before: ?action_machine.Def.Value = switch (kind) {
            .invoke => blk: {
                const p = ae.Invoke.decodeAll(e.payload, &diag) catch return error.Halt;
                break :blk self.def(.of(p.ns), p.action);
            },
            .deliver => blk: {
                const p = ae.Deliver.decodeAll(e.payload, &diag) catch return error.Halt;
                break :blk self.def(.of(p.ns), p.action);
            },
            else => null,
        };
        // Held across the apply, so copied out of the store.
        if (def_before) |*d| d.owner = try ba.dupe(u8, d.owner);
        // Whether an invoke of a registered action is past its namespace's
        // quota, as it stood: its own reserve on the committed usage and
        // reserves, against the part bound.
        const quota_over: bool = if (kind == .invoke) if (def_before) |d| blk: {
            const p = ae.Invoke.decodeAll(e.payload, &diag) catch return error.Halt;
            const own = @import("../budget/history_reserve.zig").action(p.action.len, p.run.len, d.max_attempts, 0, 0, 0, false);
            break :blk @import("../budget/history_quota.zig").preCheck(self.read(), .of(p.ns), own) != null;
        } else false else false;
        // Whether its namespace's runs here were at their limit, or the
        // shard's run budget full, as committed: from the figures, not the
        // verdict, so a verdict that admits past them is caught. Every
        // invoke here is direct.
        const share_over: bool = if (kind == .invoke and def_before != null and !quota_over) blk: {
            const p = ae.Invoke.decodeAll(e.payload, &diag) catch return error.Halt;
            const reserve = action_machine.invokeReserveOf(p) catch return error.Halt;
            break :blk @import("../budget/run_share.zig").wouldRefuse(self.read(), .of(p.ns), reserve, .start) != null;
        } else false;

        const applied = try self.rewritten(e, r);
        var out: persistence.Result = .{};
        out.reset(&applied);
        const before = self.commits();
        const all_before = self.allCommits();
        try machine_mod.applyEntry(&action_machine.machine, &self.store, &self.scratch, &applied, &out);
        if (out.refused() != null) {
            if (!std.mem.eql(u64, &before, &self.commits()) or all_before != self.allCommits()) return error.RefusalChangedState;
            const reason = out.refused().?.refusal.reason;
            if (reason == .history_quota) return .{ .kind = kind, .refused = true, .broke = if (quota_over) null else "an invoke was refused at its namespace's quota with room for its reserve" };
            if (reason == .memory_share) return .{ .kind = kind, .refused = true, .broke = if (share_over) null else "an invoke was refused at its namespace's run limit with room for it" };
            // The share is judged before memory too.
            if (share_over and reason == .memory_budget) return .{ .kind = kind, .refused = true, .broke = "an invoke past its namespace's run limit was refused for memory" };
            const memory = reason == .memory_budget;
            // The quota is judged before memory: one over both answers it.
            if (quota_over and memory) return .{ .kind = kind, .refused = true, .broke = "an invoke past its namespace's quota was refused for memory" };
            return .{ .kind = kind, .refused = true, .broke = if (memory) null else refusedWrongly(e, stamp, touched.items, def_before) };
        }
        var effect: Effect = .{ .kind = kind, .refused = false };
        if (quota_over) effect.broke = "an invoke was admitted past its namespace's quota";
        if (share_over) effect.broke = "an invoke was admitted past its namespace's run limit";
        // A settle's resend, or one a run already ended names, changes
        // nothing at all: no row, and no send.
        if (kind == .settle) if (touched.items[0].before) |pre| if (pre.completed_ns != 0 and all_before != self.allCommits()) {
            effect.broke = "a settle naming an ended run changed the store";
        };
        // The history it sent, delivered at once, as a shard's driver
        // delivers its own, and checked as it lands.
        const landed = try self.landed.deliver(&self.store, &self.scratch, &applied);
        if (effect.broke == null) effect.broke = landed;
        if (effect.broke == null) effect.broke = self.check(e, stamp, touched.items, &effect.cross_term);
        return effect;
    }

    /// Every family's commits: one apply that changes nothing leaves this.
    fn allCommits(self: *const Actions) u64 {
        var n: u64 = 0;
        for (self.store.families) |f| n +%= f.commits;
        return n;
    }

    /// An action's definition, if it has one.
    fn def(self: *Actions, ns: NamespaceId, name: []const u8) ?action_machine.Def.Value {
        var b: [@sizeOf(u32) + ae.MAX_ACTION_NAME]u8 = undefined;
        const k = view_mod.idKey(&b, ns, name) catch return null;
        const got = self.read().get(action_machine.Defs, k) catch return null;
        return if (got) |d| d.v else null;
    }

    /// Why an entry the machine refused should have applied, if it should.
    fn refusedWrongly(e: *const entry_mod.Entry, stamp: u64, touched: []const Touched, def_before: ?action_machine.Def.Value) ?[]const u8 {
        var diag: schema.Diagnostic = .{};
        const pre = if (touched.len == 1) touched[0].before else null;
        switch (kindOf(e.header.entry_type)) {
            .invoke => if (def_before != null and pre == null) return "an invoke of a registered action and a new run was refused",
            .deliver => {
                const p = ae.Deliver.decodeAll(e.payload, &diag) catch return null;
                const v = pre orelse return null;
                if (def_before != null and v.status == .ready and v.due_ns == p.due_ns and p.due_ns <= stamp and std.mem.eql(u8, v.action, p.action))
                    return "a deliver of a ready run, due, was refused";
            },
            .settle => {
                const p = ae.Settle.decodeAll(e.payload, &diag) catch return null;
                if (pre) |v| if (holdsDelivery(v, p.holder, p.deliveries, p.token) and std.mem.eql(u8, v.action, p.action)) return "a settle naming the live delivery was refused";
            },
            .release => {
                const p = ae.Release.decodeAll(e.payload, &diag) catch return null;
                if (pre) |v| if (holdsDelivery(v, p.holder, p.deliveries, p.token) and std.mem.eql(u8, v.action, p.action)) return "a release naming the live delivery was refused";
            },
            .extend => {
                const p = ae.Extend.decodeAll(e.payload, &diag) catch return null;
                if (pre) |v| if (holdsDelivery(v, p.holder, v.deliveries, p.token) and std.mem.eql(u8, v.action, p.action) and p.lease_ms == v.lease_ms and p.held_since_ns == v.delivered_ns)
                    return "an extend naming the live delivery and its own lease was refused";
            },
            .run_delete => {
                const p = ae.RunDelete.decodeAll(e.payload, &diag) catch return null;
                if (pre) |v| if (v.completed_ns != 0 and v.created_ns == p.created_ns and std.mem.eql(u8, v.action, p.action))
                    return "a delete of an ended run, of its own incarnation, was refused";
            },
            else => {},
        }
        return null;
    }

    fn note(self: *Actions, ba: Allocator, touched: *std.ArrayListUnmanaged(Touched), ns: NamespaceId, id: []const u8) Allocator.Error!void {
        for (touched.items) |t| if (t.ns == ns and std.mem.eql(u8, t.id, id)) return;
        const got = self.run(ns, id);
        try touched.append(ba, .{ .ns = ns, .id = try ba.dupe(u8, id), .before = if (got) |v| try copyRun(ba, v) else null });
    }

    /// A run, its every string copied out of the store: a value's slices
    /// hold only until the next apply.
    fn copyRun(a: Allocator, v: action_machine.Run.Value) Allocator.Error!action_machine.Run.Value {
        var c = v;
        c.action = try a.dupe(u8, v.action);
        c.holder = try a.dupe(u8, v.holder);
        c.input = try a.dupe(u8, v.input);
        if (v.labels) |l| c.labels = try a.dupe(u8, l);
        if (v.caller_run) |r| c.caller_run = try a.dupe(u8, r);
        if (v.caller_workflow) |w| c.caller_workflow = try a.dupe(u8, w);
        if (v.request_key) |k| c.request_key = try a.dupe(u8, k);
        c.result = try a.dupe(u8, v.result);
        c.@"error" = try a.dupe(u8, v.@"error");
        c.outcome = try a.dupe(u8, v.outcome);
        c.hist_pending = try a.dupe(u8, v.hist_pending);
        return c;
    }

    fn after(stamp_ns: u64, millis: u64) u64 {
        return stamp_ns +| (millis *| std.time.ns_per_ms);
    }

    fn holdsDelivery(run_: action_machine.Run.Value, holder: []const u8, deliveries: u32, token: ae.Token.Value) bool {
        return run_.status == .leased and run_.deliveries == deliveries and run_.token.term == token.term and run_.token.index == token.index and std.mem.eql(u8, run_.holder, holder);
    }

    /// The rules an applied entry must keep, by the entry as it was
    /// proposed and the state either side of it.
    fn check(self: *Actions, e: *const entry_mod.Entry, stamp: u64, touched: []const Touched, cross_term: *bool) ?[]const u8 {
        var diag: schema.Diagnostic = .{};
        if (kindOf(e.header.entry_type) == .run_delete) return self.deleteRule(e, touched[0]);
        if (kindOf(e.header.entry_type) == .runs_delete) return self.bulkRule(e, touched);
        for (touched) |t| {
            const pre = t.before orelse continue;
            const post = self.run(t.ns, t.id) orelse return "an applied action entry deleted a run";
            const changed = post.status != pre.status or post.deliveries != pre.deliveries or post.failures != pre.failures or post.expiry_ns != pre.expiry_ns or post.ended != pre.ended;
            var failed: u32 = 0;
            switch (kindOf(e.header.entry_type)) {
                .deliver => {
                    const p = ae.Deliver.decodeAll(e.payload, &diag) catch unreachable;
                    if (pre.status != .ready or pre.due_ns != p.due_ns) return "a deliver applied to a run that wasn't ready at its due time";
                    if (pre.due_ns > stamp) return "a run was delivered before it was due";
                    if (pre.failures >= pre.max_attempts) return "a run that spent its attempts was delivered again";
                    // What it wrote is what it names, its lease the action's.
                    if (post.status != .leased or !std.mem.eql(u8, post.holder, p.holder) or post.token.term != e.header.term or post.token.index != e.header.index or post.deliveries != pre.deliveries + 1)
                        return "a deliver leased a run other than to the delivery it names";
                    if (!std.meta.eql(post.request_key != null, p.request_key != null) or (p.request_key != null and !std.mem.eql(u8, post.request_key.?, p.request_key.?)))
                        return "a deliver leased a run other than to the delivery it names";
                    if (post.lease_ms != p.lease_ms or post.delivered_ns != stamp or post.expiry_ns != after(stamp, p.lease_ms)) return "a deliver's lease doesn't run from its stamp for its lease";
                },
                .settle => {
                    const p = ae.Settle.decodeAll(e.payload, &diag) catch unreachable;
                    if (holdsDelivery(pre, p.holder, p.deliveries, p.token)) {
                        if (post.status != .completed or post.ended != .settled or !std.mem.eql(u8, post.outcome, p.outcome))
                            return "a settle naming the live delivery didn't complete the run with its result";
                        // Its row keeps the result's preview and hash; the
                        // whole is in its history.
                        if (!std.mem.eql(u8, post.result, preview(p.result)) or post.result_truncated != (p.result.len > action_machine.PREVIEW) or post.result_hash != fnv1a64(p.result))
                            return "a completed run's preview or hash is not its settle's result's";
                        cross_term.* = cross_term.* or pre.token.term < e.header.term;
                    } else if (changed) return "a settle that names no live delivery completed a run";
                },
                .release => {
                    const p = ae.Release.decodeAll(e.payload, &diag) catch unreachable;
                    if (holdsDelivery(pre, p.holder, p.deliveries, p.token)) {
                        if (!p.abandoned) failed = 1;
                        if (post.failures != pre.failures + failed) return "a run's failures don't count the deliveries that failed";
                        const spent = !p.abandoned and (!p.retry or pre.failures + 1 >= pre.max_attempts);
                        if (post.ended != (if (p.abandoned) action_machine.Ended.abandoned else .released)) return "a release naming the live delivery didn't end it as it said";
                        if (!std.mem.eql(u8, post.@"error", preview(p.@"error")) or post.error_truncated != (p.@"error".len > action_machine.PREVIEW)) return "a released run's error is not its release's preview";
                        if (spent) {
                            if (post.status != .failed) return "a release that spent the run's attempts didn't fail it";
                        } else if (post.status != .ready or post.due_ns != after(stamp, p.delay_ms)) return "a released run isn't ready again after its delay";
                    } else if (changed) return "a release that names no live delivery ended one";
                },
                .extend => {
                    const p = ae.Extend.decodeAll(e.payload, &diag) catch unreachable;
                    if (holdsDelivery(pre, p.holder, pre.deliveries, p.token)) {
                        // The lease moves unless more than half of it is
                        // left, or the ceiling stops it.
                        const lease_ns = pre.lease_ms *| std.time.ns_per_ms;
                        const to = @min(after(stamp, p.lease_ms), after(pre.delivered_ns, ae.MAX_HOLD_MS));
                        const want = if (pre.expiry_ns -| stamp > lease_ns / 2 or to <= pre.expiry_ns) pre.expiry_ns else to;
                        if (post.expiry_ns != want) {
                            if (post.expiry_ns > after(pre.delivered_ns, ae.MAX_HOLD_MS)) return "a delivery is held past the hold ceiling";
                            return "an extend naming the live delivery didn't move its lease as it should";
                        }
                    } else if (changed) return "an extend that names no live delivery moved a lease";
                },
                .expire => if (pre.status == .leased and post.status != .leased) {
                    // The lease ended: an item named its live deadline, due.
                    const p = ae.Expire.decodeAll(e.payload, &diag) catch unreachable;
                    var named = false;
                    var it = p.items.iterator();
                    while (it.next() catch null) |item| {
                        if (item.ns == t.ns.int() and std.mem.eql(u8, item.run, t.id) and item.expiry_ns == pre.expiry_ns) named = true;
                    }
                    if (!named) return "an expire ended a lease none of its items named the deadline of";
                    if (pre.expiry_ns > stamp) return "an expire ended a lease before its deadline";
                    failed = 1;
                    cross_term.* = cross_term.* or pre.token.term < e.header.term;
                } else if (changed) return "an expire changed a run without ending its lease",
                else => {},
            }
            if (post.failures != pre.failures + failed) return "a run's failures don't count the deliveries that failed";
        }
        for (touched) |t| if (self.run(t.ns, t.id)) |post| if (self.ruleOfRun(t.ns, t.id, post)) |why| return why;
        for (touched) |t| {
            const action = if (self.run(t.ns, t.id)) |post| post.action else if (t.before) |pre| pre.action else continue;
            if (self.countsRule(t.ns, action)) |why| return why;
        }
        for (touched) |t| if (self.run(t.ns, t.id)) |post| if (self.eventsRule(e, stamp, t, post)) |why| return why;
        return null;
    }

    /// Action `action`'s counts against a recount of its runs: each move
    /// once, so a missed or doubled move is a rule broken, not a floor hit.
    fn countsRule(self: *Actions, ns: NamespaceId, action: []const u8) ?[]const u8 {
        var want = std.mem.zeroes(action_machine.CountsRec.Value);
        var it = self.read().range(action_machine.Runs, &ns.bytes());
        while (it.next() catch return "a run could not be read") |item| {
            if (!std.mem.eql(u8, item.value.v.action, action)) continue;
            switch (item.value.v.status) {
                .ready => want.ready += 1,
                .leased => want.leased += 1,
                .completed => want.completed += 1,
                .failed => want.failed += 1,
                .timed_out => want.timed_out += 1,
            }
        }
        const got = action_machine.countsOf(self.read(), ns, action);
        if (!std.meta.eql(got, want)) return "an action's counts are not a recount of its runs";
        // None left: its row is gone, not kept at zero.
        if (std.meta.eql(want, std.mem.zeroes(action_machine.CountsRec.Value))) {
            var b: [@sizeOf(u32) + 256]u8 = undefined;
            const k = view_mod.idKey(&b, ns, action) catch return null;
            if ((self.read().get(action_machine.Counts, k) catch null) != null) return "an action with no runs keeps its counts row";
        }
        return null;
    }

    /// Whether run `id` (`v`) has its place in its action's list.
    fn listed(self: *Actions, ns: NamespaceId, id: []const u8, v: action_machine.Run.Value) bool {
        var ab: action_machine.RunAtBuf = undefined;
        var kb: [@sizeOf(u32) + @sizeOf(action_machine.RunAtBuf)]u8 = undefined;
        const k = view_mod.idKey(&kb, ns, action_machine.runAtKey(&ab, v.action, @intCast(v.created_ns / std.time.ns_per_ms), id)) catch return false;
        return (self.read().get(action_machine.RunAt, k) catch null) != null;
    }

    /// An applied delete: of an ended run, its own incarnation, now gone,
    /// with its history once the drop landed, or marked orphaned when the
    /// drop was lost past its retries.
    fn deleteRule(self: *Actions, e: *const entry_mod.Entry, t: Touched) ?[]const u8 {
        var diag: schema.Diagnostic = .{};
        const p = ae.RunDelete.decodeAll(e.payload, &diag) catch unreachable;
        const pre = t.before orelse return "a delete of a run not there applied";
        if (pre.completed_ns == 0) return "a delete of a live run applied";
        if (pre.created_ns != p.created_ns or !std.mem.eql(u8, pre.action, p.action)) return "a delete of another incarnation applied";
        if (self.run(t.ns, t.id) != null) return "an applied delete left its run";
        if (self.listed(t.ns, t.id, pre)) return "a deleted run is still in its action's list";
        var arena = std.heap.ArenaAllocator.init(self.store.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const at = pre.completed_ns / std.time.ns_per_ms;
        if (history_lane.orphaned(pre.action, t.id, pre.created_ns)) {
            if ((hm.orphanRow(self.read(), a, .action, t.ns, pre.action, t.id, pre.created_ns) catch return "a history row could not be read") == null) return "a deleted run whose drop was lost past its retries isn't marked orphaned";
            if ((hm.endedRow(self.read(), a, .action, t.ns, pre.action, t.id, pre.created_ns, at) catch return "a history row could not be read") == null) return "an orphaned run's history rows are gone";
        } else if (hm.holdsAny(self.read(), a, .action, t.ns, pre.action, t.id, pre.created_ns, at) catch true) return "a deleted run's history rows aren't gone";
        return null;
    }

    /// An applied bulk delete: every run it names that its own delete
    /// would take (this action's, this incarnation, ended when it says,
    /// before the bound) is gone as a single delete leaves it, its place
    /// in the ended index too; every other is as it was.
    fn bulkRule(self: *Actions, e: *const entry_mod.Entry, touched: []const Touched) ?[]const u8 {
        var diag: schema.Diagnostic = .{};
        const p = ae.RunsDelete.decodeAll(e.payload, &diag) catch unreachable;
        var it = p.runs.iterator();
        while (it.next() catch unreachable) |item| {
            const t = for (touched) |x| {
                if (std.mem.eql(u8, x.id, item.run)) break x;
            } else unreachable;
            const pre = t.before orelse {
                if (self.run(t.ns, t.id) != null) return "a bulk delete made a run";
                continue;
            };
            const ended_ms: i64 = @intCast(pre.completed_ns / std.time.ns_per_ms);
            const takes = pre.completed_ns != 0 and pre.created_ns == item.created_ns and std.mem.eql(u8, pre.action, p.owner) and ended_ms == item.completed_ms and ended_ms < p.before_ms;
            if (!takes) {
                if (self.run(t.ns, t.id) == null) return "a bulk delete took a run its own delete wouldn't";
                continue;
            }
            if (self.run(t.ns, t.id) != null) return "a bulk delete left a run it should have taken";
            if (self.listed(t.ns, t.id, pre)) return "a bulk-deleted run is still in its action's list";
            var ab: action_machine.RunAtBuf = undefined;
            var kb: [@sizeOf(u32) + @sizeOf(action_machine.RunAtBuf)]u8 = undefined;
            const k = view_mod.idKey(&kb, t.ns, action_machine.endedAtKey(&ab, pre.action, ended_ms, t.id)) catch unreachable;
            if ((self.read().get(action_machine.EndedAt, k) catch null) != null) return "a bulk-deleted run is still in its action's ended index";
            var arena = std.heap.ArenaAllocator.init(self.store.allocator);
            defer arena.deinit();
            const a = arena.allocator();
            const at = pre.completed_ns / std.time.ns_per_ms;
            if (history_lane.orphaned(pre.action, t.id, pre.created_ns)) {
                if ((hm.orphanRow(self.read(), a, .action, t.ns, pre.action, t.id, pre.created_ns) catch return "a history row could not be read") == null) return "a bulk-deleted run whose drop was lost past its retries isn't marked orphaned";
            } else if (hm.holdsAny(self.read(), a, .action, t.ns, pre.action, t.id, pre.created_ns, at) catch true) return "a bulk-deleted run's history rows aren't gone";
        }
        return null;
    }

    const Want = struct { event: []const u8, detail: []const u8, extra: []const u8 };

    /// An attempt's event as its entry carried it: a preview, `extra`
    /// saying when it was cut.
    fn attempt(event: []const u8, whole: []const u8) Want {
        return .{ .event = event, .detail = preview(whole), .extra = if (whole.len > action_machine.PREVIEW) action_machine.TRUNCATED else "" };
    }

    /// The events entry `e` added to run `t`'s history, landed or pending,
    /// against what it carried, at its stamp.
    fn eventsRule(self: *Actions, e: *const entry_mod.Entry, stamp: u64, t: Touched, post: action_machine.Run.Value) ?[]const u8 {
        var arena = std.heap.ArenaAllocator.init(self.store.allocator);
        defer arena.deinit();
        return self.eventsRuleOrOom(arena.allocator(), e, stamp, t, post) catch "a run's history could not be read";
    }

    fn eventsRuleOrOom(self: *Actions, a: Allocator, e: *const entry_mod.Entry, stamp: u64, t: Touched, post: action_machine.Run.Value) !?[]const u8 {
        var diag: schema.Diagnostic = .{};
        var want: [2]Want = undefined;
        var n: usize = 0;
        var ended_buf: [128]u8 = undefined;
        const ended: Want = .{ .event = action_machine.EV_ENDED, .detail = std.fmt.bufPrint(&ended_buf, action_machine.ENDED_FMT, .{ post.abandons, post.deliveries_unrecorded }) catch unreachable, .extra = "" };
        switch (kindOf(e.header.entry_type)) {
            .invoke => if (t.before == null) {
                const p = ae.Invoke.decodeAll(e.payload, &diag) catch unreachable;
                want[0] = .{ .event = action_machine.EV_INVOKED, .detail = p.input, .extra = "" };
                n = 1;
            },
            .deliver => {
                const p = ae.Deliver.decodeAll(e.payload, &diag) catch unreachable;
                const pre = t.before orelse return null;
                if (post.deliveries <= action_machine.recordedDeliveries(post.max_attempts)) {
                    want[0] = attempt(action_machine.EV_DELIVERED, p.holder);
                    n = 1;
                } else if (post.deliveries_unrecorded != pre.deliveries_unrecorded + 1) return "a delivery its history doesn't record isn't counted";
            },
            .settle => {
                const p = ae.Settle.decodeAll(e.payload, &diag) catch unreachable;
                const pre = t.before orelse return null;
                if (holdsDelivery(pre, p.holder, p.deliveries, p.token)) {
                    want[0] = .{ .event = action_machine.EV_SETTLED, .detail = p.result, .extra = p.outcome };
                    want[1] = ended;
                    n = 2;
                }
            },
            .release => {
                const p = ae.Release.decodeAll(e.payload, &diag) catch unreachable;
                const pre = t.before orelse return null;
                if (holdsDelivery(pre, p.holder, p.deliveries, p.token)) {
                    if (p.abandoned) {
                        if (pre.abandons < pre.max_attempts) {
                            want[0] = attempt(action_machine.EV_ABANDONED, p.@"error");
                            n = 1;
                        }
                    } else if (!p.retry or pre.failures + 1 >= pre.max_attempts) {
                        want[0] = .{ .event = action_machine.EV_RELEASED, .detail = p.@"error", .extra = "" };
                        want[1] = ended;
                        n = 2;
                    } else {
                        want[0] = attempt(action_machine.EV_RELEASED, p.@"error");
                        n = 1;
                    }
                }
            },
            .expire => {
                const pre = t.before orelse return null;
                if (pre.status == .leased and post.status != .leased) {
                    want[0] = .{ .event = action_machine.EV_EXPIRED, .detail = action_machine.LEASE_EXPIRED, .extra = "" };
                    want[1] = ended;
                    n = if (post.completed_ns != 0) 2 else 1;
                }
            },
            .register, .delete, .extend, .run_delete, .runs_delete => {},
        }
        // What it added: the records past the run's seq before it, in the
        // chunks it landed and then still pending.
        const from = if (t.before) |b| b.hist_next else 0;
        var parts: std.ArrayListUnmanaged([]const u8) = .empty;
        try self.landed.freshOf(&parts, a, t.ns.int(), .action, post.action, t.id, post.created_ns);
        try parts.append(a, post.hist_pending);
        var got: usize = 0;
        const at_ms: i64 = @intCast(stamp / std.time.ns_per_ms);
        for (parts.items) |bytes| {
            var r: schema.Reader = .{ .bytes = bytes, .diag = &diag };
            while (r.pos < bytes.len) {
                const rec = hp.HistRec.decode(&r, "event") catch return "a run's history doesn't decode";
                if (rec.seq < from) continue;
                if (got == n) return "an entry added events to a run's history it didn't carry";
                const w = want[got];
                if (!std.mem.eql(u8, rec.event, w.event) or !std.mem.eql(u8, rec.detail, w.detail) or !std.mem.eql(u8, rec.extra, w.extra) or rec.at_ms != at_ms)
                    return "a run's history event isn't what its entry carried";
                got += 1;
            }
        }
        if (got != n) return "a run's history is missing an event its entry carried";
        return null;
    }

    fn preview(whole: []const u8) []const u8 {
        return whole[0..@min(whole.len, action_machine.PREVIEW)];
    }

    /// What every run must be, whatever entry left it so.
    fn ruleOfRun(self: *Actions, ns: NamespaceId, id: []const u8, v: action_machine.Run.Value) ?[]const u8 {
        if (!self.listed(ns, id, v)) return "a run isn't in its action's list";
        if (v.failures >= v.max_attempts and v.status != .failed and v.status != .timed_out) return "a run that spent its attempts didn't end";
        if (historyRule(self, ns, id, v)) |why| return why;
        var b: [512]u8 = undefined;
        var kb: [512]u8 = undefined;
        switch (v.status) {
            .ready => {
                const k = view_mod.idKey(&kb, ns, action_machine.readyKey(&b, v.action, {}, v.due_ns, id)) catch return null;
                if (self.store.get(action_machine.Ready.ID, k) == null) return "a ready run has no ready key at its due time";
            },
            .leased => {
                if (v.expiry_ns > v.delivered_ns +| ae.MAX_HOLD_MS * std.time.ns_per_ms) return "a delivery is held past the hold ceiling";
                const k = view_mod.key(&kb, "", action_machine.deadlineKey(&b, v.expiry_ns, ns, id)) catch return null;
                if (self.store.get(action_machine.Deadlines.ID, k) == null) return "a leased run has no deadline key at its expiry";
            },
            else => {},
        }
        return null;
    }

    /// A run's history as its row holds it: its pending events its next
    /// seqs, and, ended, all of it sent, its row where its summary says,
    /// and no input or labels kept.
    fn historyRule(self: *Actions, ns: NamespaceId, id: []const u8, v: action_machine.Run.Value) ?[]const u8 {
        if (v.hist_flushed > v.hist_next or v.hist_pending.len > hp.HIST_CHUNK) return "a run's pending history is past its bounds";
        var diag: schema.Diagnostic = .{};
        var r: schema.Reader = .{ .bytes = v.hist_pending, .diag = &diag };
        var seq = v.hist_flushed;
        while (r.pos < v.hist_pending.len) : (seq += 1) {
            const h = hp.HistRec.decode(&r, "event") catch return "a run's pending history doesn't decode";
            if (h.seq != seq) return "a run's pending history is not its next seqs";
        }
        if (seq != v.hist_next) return "a run's pending history is missing events";
        if (v.result.len > action_machine.PREVIEW or v.@"error".len > action_machine.PREVIEW) return "a run keeps more than a preview";
        if (v.completed_ns == 0) {
            if (v.status != .ready and v.status != .leased) return "a run ended with no end stamp";
            return null;
        }
        if (v.status == .ready or v.status == .leased) return "a live run has an end stamp";
        if (v.hist_flushed != v.hist_next or v.hist_pending.len != 0) return "an ended run holds history it hasn't sent";
        if (v.input.len != 0 or v.labels != null) return "an ended run keeps its input or labels";
        var arena = std.heap.ArenaAllocator.init(self.store.allocator);
        defer arena.deinit();
        if ((hm.endedRow(self.read(), arena.allocator(), .action, ns, v.action, id, v.created_ns, v.completed_ns / std.time.ns_per_ms) catch return "a history row could not be read") == null) return "an ended run's history row is not where its summary says";
        return null;
    }

    /// The history families' own rule, over every row. Walks them, so the
    /// simulator calls it when it samples.
    pub fn historyRows(self: *Actions) ?[]const u8 {
        var arena = std.heap.ArenaAllocator.init(self.store.allocator);
        defer arena.deinit();
        if (hm.ruleOf(hm.Actions, self.read(), arena.allocator()) catch return "the history rows could not be read") |why| return why;
        if (self.store.history_usage_drift != 0) return "a history usage subtract went past zero";
        if (hm.usageRule(self.read(), arena.allocator()) catch return "the history rows could not be read") |why| return why;
        if (@import("../contract/channels.zig").historyTakenRule(self.read(), arena.allocator()) catch return "the history lane could not be read") |why| return why;
        if (action_machine.reserveRule(&self.store, arena.allocator()) catch return "the runs could not be read") |why| return why;
        return @import("simulator.zig").Simulator.shareBroke(&self.store, arena.allocator()) catch "the runs could not be read";
    }

    /// Every request record names its run's live delivery. Walks the
    /// family, so the simulator calls it when it samples.
    pub fn danglingRequest(self: *Actions) ?[]const u8 {
        var it = self.store.range(action_machine.Requests.ID, "");
        while (it.next()) |rec| {
            const k = rec.key();
            if (k.len < 4) return "a request record's key names no namespace";
            const ns: NamespaceId = .of(std.mem.readInt(u32, k[0..4], .big));
            const req = (action_machine.Requests.Value.decode(rec.value) catch return "a request record doesn't decode").v;
            const v = self.run(ns, req.run) orelse return "a request record names no run";
            if (v.status != .leased or v.token.term != req.term or v.token.index != req.index) return "a request record names a delivery that isn't live";
        }
        return null;
    }

    /// The entry a mutant applies in place of `e`; `e` itself otherwise.
    fn rewritten(self: *Actions, e: *const entry_mod.Entry, r: Replica) persistence.ApplyError!entry_mod.Entry {
        var out = e.*;
        var diag: schema.Diagnostic = .{};
        const stamp = e.header.timestamp_ns;
        switch (r.mutant) {
            .action_node_clock => out.header.timestamp_ns = r.node_wall_ns,
            .deliver_ignores_due => if (kindOf(e.header.entry_type) == .deliver) {
                const p = ae.Deliver.decodeAll(e.payload, &diag) catch return error.Halt;
                out.header.timestamp_ns = @max(stamp, p.due_ns);
            },
            .expire_ignores_deadline => if (kindOf(e.header.entry_type) == .expire) {
                out.header.timestamp_ns = std.math.maxInt(u64) / 2;
            },
            .expire_matches_delivery => if (kindOf(e.header.entry_type) == .expire) {
                // An item for a key past due ends its run's live lease.
                const p = ae.Expire.decodeAll(e.payload, &diag) catch return error.Halt;
                var w: schema.Writer = .{ .buf = self.rewrite[4..] };
                var it = p.items.iterator();
                var latest = stamp;
                while (it.next() catch return error.Halt) |item| {
                    var moved = item;
                    if (item.expiry_ns <= stamp) if (self.run(.of(item.ns), item.run)) |v| if (v.status == .leased) {
                        moved.expiry_ns = v.expiry_ns;
                        latest = @max(latest, v.expiry_ns);
                    };
                    ae.ExpireItem.encode(&w, moved) catch return error.Halt;
                }
                out.payload = ae.Expire.encodeInto(self.rewrite, .{ .items = .{ .bytes = try self.scratch.allocator().dupe(u8, w.buf[0..w.pos]), .count = p.items.count } }) catch return error.Halt;
                out.header.timestamp_ns = latest;
            },
            .settle_ignores_token => if (kindOf(e.header.entry_type) == .settle) {
                var p = ae.Settle.decodeAll(e.payload, &diag) catch return error.Halt;
                if (self.run(.of(p.ns), p.run)) |v| if (v.status == .leased) {
                    p.holder = try self.scratch.allocator().dupe(u8, v.holder);
                    p.deliveries = v.deliveries;
                    p.token = v.token;
                    p.expiry_ns = v.expiry_ns;
                    p.request_key = if (v.request_key) |k| try self.scratch.allocator().dupe(u8, k) else null;
                };
                out.payload = ae.Settle.encodeInto(self.rewrite, p) catch return error.Halt;
            },
            .settle_keeps_request => if (kindOf(e.header.entry_type) == .settle) {
                var p = ae.Settle.decodeAll(e.payload, &diag) catch return error.Halt;
                p.request_key = null;
                out.payload = ae.Settle.encodeInto(self.rewrite, p) catch return error.Halt;
            },
            .release_counts_nothing => if (kindOf(e.header.entry_type) == .release) {
                var p = ae.Release.decodeAll(e.payload, &diag) catch return error.Halt;
                p.abandoned = true;
                out.payload = ae.Release.encodeInto(self.rewrite, p) catch return error.Halt;
            },
            .extend_ignores_held_since => if (kindOf(e.header.entry_type) == .extend) {
                // Held from now: the run's start moves, so the extend is
                // still its lease's, and the ceiling with it.
                const p = ae.Extend.decodeAll(e.payload, &diag) catch return error.Halt;
                if (self.run(.of(p.ns), p.run)) |v| if (v.status == .leased and v.delivered_ns == p.held_since_ns) {
                    var moved = p;
                    moved.held_since_ns = stamp;
                    try self.moveStart(.of(p.ns), p.run, stamp);
                    out.payload = ae.Extend.encodeInto(self.rewrite, moved) catch return error.Halt;
                };
            },
            else => {},
        }
        return out;
    }

    /// Set a run's `delivered_ns` in place: `extend_ignores_held_since`'s
    /// state half. Its value is copied, so the store owns what it holds.
    fn moveStart(self: *Actions, ns: NamespaceId, id: []const u8, to: u64) persistence.ApplyError!void {
        var b: [@sizeOf(u32) + ae.MAX_RUN_ID]u8 = undefined;
        const k = view_mod.idKey(&b, ns, id) catch return error.Halt;
        const node = self.store.find(action_machine.Runs.ID, k) orelse return;
        var v = (action_machine.Runs.Value.decode(store_mod.Record.of(node).value) catch return error.Halt).v;
        v.delivered_ns = to;
        const bytes = try self.store.allocator.alloc(u8, action_machine.Run.encodedSize(v) catch return error.Halt);
        _ = action_machine.Run.encodeInto(bytes, v) catch return error.Halt;
        self.store.replace(action_machine.Runs.ID, node, bytes);
    }

    fn commits(self: *const Actions) [FAMILIES.len]u64 {
        var out: [FAMILIES.len]u64 = undefined;
        for (FAMILIES, &out) |fam, *c| c.* = self.store.families[fam].commits;
        return out;
    }

    pub fn checksums(self: *Actions) [FAMILIES.len]u64 {
        var sums: [FAMILIES.len]u64 = undefined;
        for (FAMILIES, &sums) |fam, *sum| sum.* = store_mod.checksum(&self.store, fam);
        return sums;
    }
};

/// A quota bind applied to a family's store, as the settings machine
/// applies it on a shard: each family's store stands for the shard's one.
pub fn applyQuotaBind(store: *store_mod.Store, scratch: *std.heap.ArenaAllocator, e: *const entry_mod.Entry) persistence.ApplyError!void {
    var out: persistence.Result = .{};
    out.reset(e);
    try machine_mod.applyEntry(&@import("../settings/machine.zig").machine, store, scratch, e, &out);
}

pub const Queues = @import("queue_family.zig").Queues;
pub const Jobs = @import("processing_family.zig").Jobs;

/// Shard 0's namespace registry: the server's handler, on a table of its
/// own. The simulator proposes creates through it as shard 0's leader does
/// (`proposeCreateOn`) and applies them through the namespaces machine.
/// Nothing is published: shard 0's create path reads its store, never the
/// table.
pub const Namespaces = struct {
    handler: ns_handler.NamespaceHandler,

    /// `past_next`: created, at an id beyond the next free one. Every
    /// replica agrees on the gap, so no checksum shows it. `stale_id`: the
    /// machine halted on an id below the next free one, as it must;
    /// `stale_applied`: it applied one.
    pub const Effect = enum { created, past_next, stale_id, stale_applied, refused };

    /// Creates by outcome, each counted once however many replicas apply it.
    pub const Counts = struct {
        created: u64 = 0,
        past_next: u64 = 0,
        stale_ids: u64 = 0,
        refusals: u64 = 0,

        pub fn count(self: *Counts, e: Effect) void {
            switch (e) {
                .created => self.created += 1,
                .past_next => {
                    self.created += 1;
                    self.past_next += 1;
                },
                .stale_id, .stale_applied => self.stale_ids += 1,
                .refused => self.refusals += 1,
            }
        }
    };

    pub fn init(allocator: Allocator) Namespaces {
        return .{ .handler = ns_handler.NamespaceHandler.init(allocator) catch @panic("sim OOM") };
    }

    pub fn deinit(self: *Namespaces) void {
        self.handler.deinit();
    }

    /// Empty, as a restarted replica starts.
    pub fn reset(self: *Namespaces) void {
        const allocator = self.handler.allocator;
        self.handler.deinit();
        self.* = init(allocator);
    }

    pub fn owns(entry_type: u8) bool {
        return entry_type == @backingInt(entry_mod.EntryType.namespace_create);
    }

    /// Apply `e` as shard 0 does, with `mutant` planted. An error is one a
    /// workload create must never meet.
    pub fn apply(self: *Namespaces, e: *const entry_mod.Entry, mutant: Mutant) persistence.ApplyError!Effect {
        var out: persistence.Result = .{};
        out.reset(e);
        const next = self.handler.nextId();
        var diag: schema.Diagnostic = .{};
        const c = namespace_entries.Create.decodeAll(e.payload, &diag) catch return error.Halt;
        // The machine decides; the model only says, after, whether it
        // halted on an id below the next free one, as it must, or applied it.
        self.handler.applyCommitted(e, &out) catch |err| return switch (err) {
            error.Halt => if (c.id < next) .stale_id else .refused,
            else => err,
        };
        if (c.id < next) return .stale_applied;
        // Planted in the state the apply left, the same on every replica,
        // so only the rule sees it.
        const first = ns_table.FIRST_ALLOCATED.int();
        if (mutant == .ns_stale_accepted and c.id > first) try self.rewrite(c.name, first, null);
        if (mutant == .ns_live_unraised) try self.rewrite(null, 0, ns_machine.counts(self.read()).live - 1);
        if (mutant == .ns_made_uncounted) if (c.principal_id) |id| {
            const st = self.handler.store;
            var kb: [ns_machine.MADE_KEY_LEN]u8 = undefined;
            var bytes: [16]u8 = undefined;
            const value = ns_machine.Made.encodeInto(&bytes, .{ .count = ns_machine.made(self.read(), id) - 1 }) catch return error.Halt;
            st.replace(ns_machine.MadeFam.ID, st.find(ns_machine.MadeFam.ID, ns_machine.madeKey(&kb, id)).?, try st.allocator.dupe(u8, value));
        };
        return if (c.id == next) .created else .past_next;
    }

    fn read(self: *const Namespaces) view_mod.ReadView {
        return .{ .store = self.handler.store };
    }

    /// Apply an alter as shard 0 does, then publish what the store holds to
    /// this replica's table, as its settle would once on disk: the leader's
    /// quota walk reads the table. A refused alter (a namespace not there)
    /// changes nothing. An error is one a workload alter must never meet.
    pub fn applyAlter(self: *Namespaces, e: *const entry_mod.Entry) persistence.ApplyError!void {
        var out: persistence.Result = .{};
        out.reset(e);
        try self.handler.applyCommitted(e, &out);
        try self.handler.publishAll();
    }

    /// Rewrite `name`'s id, or the live count, in the store.
    fn rewrite(self: *Namespaces, name: ?[]const u8, id: u32, live: ?u32) persistence.ApplyError!void {
        const st = self.handler.store;
        var kb: [1 + ns_machine.MAX_NAME_LEN]u8 = undefined;
        var bytes: [64]u8 = undefined;
        const fam: u16, const key: []const u8, const value: []const u8 = if (name) |n| blk: {
            var m = ns_machine.meta(self.read(), n).?;
            m.id = id;
            break :blk .{ ns_machine.NameFam.ID, ns_machine.nameKey(&kb, n), ns_machine.Meta.encodeInto(&bytes, m) catch return error.Halt };
        } else blk: {
            var cnt = ns_machine.counts(self.read());
            cnt.live = live.?;
            break :blk .{ ns_machine.CountsFam.ID, view_mod.key(&kb, "", "ids") catch unreachable, ns_machine.Counts.encodeInto(&bytes, cnt) catch return error.Halt };
        };
        const owned = try st.allocator.dupe(u8, value);
        st.replace(fam, st.find(fam, key).?, owned);
    }

    /// What every create's record must hold: an id of its own, taken below
    /// the next free one, and the live count one past the names ("default"
    /// has none).
    pub fn rule(self: *const Namespaces) ?[]const u8 {
        const c = ns_machine.counts(self.read());
        var taken: std.StaticBitSet(ns_table.CAPACITY) = .empty;
        var names: u32 = 0;
        var it = self.read().range(ns_machine.NameFam, ns_machine.NAME_PREFIX);
        while (it.next() catch return "a namespace record doesn't decode") |rec| {
            const id = rec.value.v.id;
            if (id < ns_table.FIRST_ALLOCATED.int() or id >= c.next_id) return "a namespace holds an id it was never given: below the first allocated, or at or past the next free one";
            if (taken.isSet(id)) return "two namespaces hold one id";
            taken.set(id);
            names += 1;
        }
        if (c.live != names + 1) return "the live namespace count isn't the namespaces held, with default";
        var counted: u32 = 0;
        var mit = self.read().range(ns_machine.MadeFam, "\x00");
        while (mit.next() catch return "a principal's namespace count doesn't decode") |rec| {
            const who = std.mem.readInt(u64, rec.key[1..9], .big);
            var held: u32 = 0;
            var nit = self.read().range(ns_machine.NameFam, ns_machine.NAME_PREFIX);
            while (nit.next() catch unreachable) |n| held += @intFromBool(n.value.v.principal_id == who);
            if (held != rec.value.v.count) return "a principal's namespace count isn't the namespaces made for it";
            if (held > @import("../namespace/handler.zig").NamespaceHandler.MAX_PER_PRINCIPAL) return "a principal made more namespaces than it may";
            counted += held;
        }
        var owned: u32 = 0;
        var oit = self.read().range(ns_machine.NameFam, ns_machine.NAME_PREFIX);
        while (oit.next() catch unreachable) |n| owned += @intFromBool(n.value.v.principal_id != null);
        if (counted != owned) return "a principal that made a namespace has no count";
        return null;
    }

    /// The registry and its counts, hashed in the store's key order.
    pub fn checksum(self: *const Namespaces) u64 {
        const c = ns_machine.counts(self.read());
        var hasher = std.hash.Wyhash.init(HASH_SEED);
        hasher.update(std.mem.asBytes(&[2]u32{ c.next_id, c.live }));
        var it = self.read().range(ns_machine.NameFam, ns_machine.NAME_PREFIX);
        while (it.next() catch unreachable) |rec| {
            hasher.update(rec.key);
            const m = rec.value.v;
            hasher.update(std.mem.asBytes(&[3]u64{ m.id, m.created_at_ns, m.created_index }));
        }
        // How many each principal's writes made.
        var mit = self.read().range(ns_machine.MadeFam, "\x00");
        while (mit.next() catch unreachable) |rec| {
            hasher.update(rec.key);
            hasher.update(std.mem.asBytes(&rec.value.v.count));
        }
        // Each namespace's quota setting, and the index that set it.
        var qit = self.read().range(ns_machine.SettingsFam, ns_machine.NAME_PREFIX);
        while (qit.next() catch unreachable) |rec| {
            hasher.update(rec.key);
            const q = rec.value.v;
            hasher.update(std.mem.asBytes(&[3]u64{ @backingInt(q.mode), q.bytes, q.set_index }));
        }
        return hasher.final();
    }
};

/// Shard 0's access rows, applied as its applier does, with the copy
/// shards authorize against rebuilt after every entry and checked against
/// them: the rows say what a key and a grant may do, and the copy must
/// answer exactly that once everything is on disk.
pub const Access = struct {
    store: store_mod.Store,
    scratch: std.heap.ArenaAllocator,
    allocator: Allocator,
    /// The first rule on the first admin an entry broke.
    init_broke: ?[]const u8 = null,

    pub const FAMILIES = [_]u16{ access_machine.PrincipalFam.ID, access_machine.NameFam.ID, access_machine.KeyFam.ID, access_machine.GrantFam.ID, access_machine.MetaFam.ID, access_machine.HashFam.ID };
    pub const NAMES = [_][]const u8{ "access.principal", "access.name", "access.key", "access.grant", "access.meta", "access.hash" };
    /// The patterns the workload grants and the namespaces the copy check
    /// asks about: each pattern matches some of them and misses others.
    pub const PATTERNS = [_][]const u8{ "*", "team-a-*", "orders", "team-b-x" };
    pub const NAMESPACES = [_][]const u8{ "orders", "team-a-x", "team-b-x", "ledger" };

    pub const Effect = enum { applied, refused };

    pub const Counts = struct {
        applied: u64 = 0,
        refused: u64 = 0,
        revokes: u64 = 0,
        principal_deletes: u64 = 0,
        inits: u64 = 0,
        inits_refused: u64 = 0,
    };

    pub fn init(allocator: Allocator) Access {
        var a: Access = .{ .store = store_mod.Store.init(allocator), .scratch = std.heap.ArenaAllocator.init(allocator), .allocator = allocator };
        a.store.place = .{ .group = 0, .count = 1 };
        return a;
    }

    pub fn deinit(self: *Access) void {
        self.store.deinit();
        self.scratch.deinit();
    }

    /// Empty, as a restarted replica starts.
    pub fn reset(self: *Access) void {
        self.store.clear();
    }

    pub fn owns(entry_type: u8) bool {
        return entry_type >= @backingInt(entry_mod.EntryType.access_principal_create) and entry_type <= @backingInt(entry_mod.EntryType.access_auth_init);
    }

    pub fn read(self: *const Access) view_mod.ReadView {
        return .{ .store = @constCast(&self.store) };
    }

    /// The secret's digest a workload key is created with: its id's, so a
    /// check knows it without the log.
    pub fn sha(key_id: u64) [32]u8 {
        var out: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(std.mem.asBytes(&key_id), &out, .{});
        return out;
    }

    /// Apply `e` as shard 0 does, with `mutant` planted. An error is one a
    /// workload entry must never meet: every bad one is a named no-op.
    pub fn apply(self: *Access, e: *const entry_mod.Entry, mutant: Mutant) persistence.ApplyError!Effect {
        const before = access_machine.meta(self.read()) catch unreachable;
        var out: persistence.Result = .{};
        out.reset(e);
        const init_entry = e.header.entry_type == @backingInt(entry_mod.EntryType.access_auth_init);
        var diag0: schema.Diagnostic = .{};
        const first = if (init_entry) access_entries.AuthInit.decodeAll(e.payload, &diag0) catch return error.Halt else null;
        const had_key = if (first) |c| (access_machine.key(self.read(), c.key_id) catch unreachable) != null else false;
        try machine_mod.applyEntry(&access_machine.machine, &self.store, &self.scratch, e, &out);
        const refused = out.refused() != null;
        if (mutant == .access_init_twice and init_entry and refused) {
            var m = access_machine.meta(self.read()) catch unreachable;
            m.admin_key_id = first.?.key_id;
            try self.putMeta(m);
        }
        if (self.init_broke == null) self.init_broke = self.initRule(before, first, had_key, refused);
        if (refused) return .refused;
        if (mutant == .access_revoke_kept and e.header.entry_type == @backingInt(entry_mod.EntryType.access_key_revoke)) {
            var diag: schema.Diagnostic = .{};
            const c = access_entries.KeyRevoke.decodeAll(e.payload, &diag) catch return error.Halt;
            var row = (access_machine.key(self.read(), c.key_id) catch unreachable).?;
            row.revoked = false;
            var kb: [9]u8 = undefined;
            var bytes: [access_machine.KeyRow.max_size]u8 = undefined;
            const k = access_machine.idKey(&kb, c.key_id);
            const owned = try self.store.allocator.dupe(u8, access_machine.KeyRow.encodeInto(&bytes, row) catch return error.Halt);
            self.store.replace(access_machine.KeyFam.ID, self.store.find(access_machine.KeyFam.ID, k).?, owned);
        }
        return .applied;
    }

    fn putMeta(self: *Access, m: access_machine.Meta.Value) persistence.ApplyError!void {
        const held = self.store.find(access_machine.MetaFam.ID, "\x00ids") orelse return;
        var bytes: [access_machine.Meta.max_size]u8 = undefined;
        self.store.replace(access_machine.MetaFam.ID, held, try self.store.allocator.dupe(u8, access_machine.Meta.encodeInto(&bytes, m) catch return error.Halt));
    }

    /// The first admin is made by one entry, whole or not at all, and which
    /// key was its first never changes: `first` is the entry, if it makes one.
    fn initRule(self: *const Access, before: access_machine.Meta.Value, first: ?access_entries.AuthInit.Value, had_key: bool, refused: bool) ?[]const u8 {
        const rd = self.read();
        const after = access_machine.meta(rd) catch unreachable;
        const c = first orelse return if (after.admin_key_id == before.admin_key_id) null else "an entry that makes no first admin changed which key was its first";
        if (refused) {
            if (after.admin_key_id != before.admin_key_id) return "a refused first admin changed which key was its first";
            if (!std.meta.eql(after, before)) return "a refused first admin moved a count or an id";
            if (!had_key and (access_machine.key(rd, c.key_id) catch unreachable) != null) return "a refused first admin left its key";
            return null;
        }
        if (before.admin_key_id != 0) return "a second first admin applied";
        if (after.admin_key_id != c.key_id) return "the first admin's key isn't the one recorded as its first";
        if ((access_machine.principalByName(rd, access_machine.ADMIN_NAME) catch unreachable) != c.principal_id) return "the first admin's name doesn't lead to it";
        const g = (access_machine.grant(rd, c.principal_id, "*") catch unreachable) orelse return "the first admin holds no grant on every namespace";
        if (g.role != .admin) return "the first admin's grant isn't admin";
        const k = (access_machine.key(rd, c.key_id) catch unreachable) orelse return "the first admin has no key";
        if (k.revoked or k.principal_id != c.principal_id or !std.mem.eql(u8, k.sha256, c.sha256)) return "the first admin's key isn't the entry's";
        return null;
    }

    /// What the rows must keep true: counts that match what is held, ids
    /// given before they are held, none reserved, a name per principal.
    pub fn rule(self: *const Access) ?[]const u8 {
        if (self.init_broke) |why| return why;
        const rd = self.read();
        const m = access_machine.meta(rd) catch unreachable;
        var principals: u32 = 0;
        var pit = rd.range(access_machine.PrincipalFam, "");
        while (pit.next() catch return "a principal row doesn't decode") |rec| {
            const id = std.mem.readInt(u64, rec.key[1..9], .big);
            if (id < access_machine.FIRST_ID or id >= m.next_principal_id) return "a principal holds an id it was never given";
            const p = rec.value.v;
            if ((access_machine.principalByName(rd, p.name) catch unreachable) != id) return "a principal's name doesn't lead back to it";
            var grants: u32 = 0;
            var git = rd.range(access_machine.GrantFam, rec.key[0..9]);
            while (git.next() catch return "a grant row doesn't decode") |_| grants += 1;
            if (grants != p.grants) return "a principal's grant count isn't the grants it holds";
            principals += 1;
        }
        if (principals != m.principals) return "the principal count isn't the principals held";
        var keys: u32 = 0;
        var live: std.AutoHashMapUnmanaged(u64, u32) = .empty;
        defer live.deinit(self.allocator);
        var kit = rd.range(access_machine.KeyFam, "");
        while (kit.next() catch return "a key row doesn't decode") |rec| {
            const id = std.mem.readInt(u64, rec.key[1..9], .big);
            if (!access_machine.offServer(id) and (id < access_machine.FIRST_ID or id >= m.next_key_id)) return "a key holds an id it was never given";
            const k = rec.value.v;
            if ((access_machine.keyByHash(rd, k.sha256) catch unreachable) != id) return "a key's hash doesn't lead back to it";
            if (!k.revoked) {
                if ((access_machine.principal(rd, k.principal_id) catch unreachable) == null) return "a live key's principal is gone";
                const g = live.getOrPut(self.allocator, k.principal_id) catch @panic("sim OOM");
                g.value_ptr.* = if (g.found_existing) g.value_ptr.* + 1 else 1;
            }
            keys += 1;
        }
        if (keys != m.keys) return "the key count isn't the keys held";
        var hashes: u32 = 0;
        var hit = rd.range(access_machine.HashFam, "");
        while (hit.next() catch return "a hash row doesn't decode") |_| hashes += 1;
        if (hashes != keys) return "a hash row is held for no key";
        if (m.admin_key_id != 0 and !access_machine.offServer(m.admin_key_id)) return "the first admin's key id isn't an off-server id";
        pit = rd.range(access_machine.PrincipalFam, "");
        while (pit.next() catch unreachable) |rec| {
            const id = std.mem.readInt(u64, rec.key[1..9], .big);
            if ((live.get(id) orelse 0) != rec.value.v.live_keys) return "a principal's live-key count isn't its keys not revoked";
        }
        return null;
    }

    /// Build the copy from the rows, all on disk, and hold it to them: a
    /// key authenticates as its row and its principal say, and a
    /// principal's role on a namespace is the highest grant matching it.
    pub fn copyBroke(self: *const Access, index: u64) ?[]const u8 {
        const rd = self.read();
        const c = access_table.build(self.allocator, rd, null, .{ .build_seq = 1, .removed_through = 0, .watermark = index }) catch @panic("sim OOM");
        defer c.destroy(self.allocator);
        var kit = rd.range(access_machine.KeyFam, "");
        while (kit.next() catch unreachable) |rec| {
            const id = std.mem.readInt(u64, rec.key[1..9], .big);
            const k = rec.value.v;
            const want: std.meta.Tag(access_table.Authentication) = if (k.revoked) .revoked else if (access_machine.principal(rd, k.principal_id) catch unreachable) |p| (if (p.enabled) .ok else .disabled) else .unknown_key;
            const s = sha(id);
            if (std.meta.activeTag(c.authenticate(id, &s)) != want) return "the copy authenticates a key otherwise than its rows say";
            var wrong = s;
            wrong[0] ^= 1;
            if (c.authenticate(id, &wrong) == .ok) return "the copy authenticates a key with the wrong secret";
        }
        const m = access_machine.meta(rd) catch unreachable;
        if (c.authenticate(m.next_key_id, &sha(m.next_key_id)) != .not_visible) return "the copy answers a key past its horizon as anything but not visible";
        var pit = rd.range(access_machine.PrincipalFam, "");
        while (pit.next() catch unreachable) |rec| {
            const id = std.mem.readInt(u64, rec.key[1..9], .big);
            for (NAMESPACES) |ns| {
                var best: ?access_entries.Role = null;
                for (PATTERNS) |pat| if (access_machine.matches(pat, ns)) if (access_machine.grant(rd, id, pat) catch unreachable) |g| {
                    if (best == null or g.role.level() > best.?.level()) best = g.role;
                };
                if (c.roleOn(id, ns) != best) return "the copy's role on a namespace isn't the highest grant matching it";
            }
        }
        return null;
    }

    pub fn checksums(self: *Access) [FAMILIES.len]u64 {
        var sums: [FAMILIES.len]u64 = undefined;
        for (FAMILIES, &sums) |fam, *sum| sum.* = store_mod.checksum(&self.store, fam);
        return sums;
    }
};

const testing = std.testing;

fn put(c: *Counter, payload: []const u8, stamp: u64, r: Replica) Outcome {
    var e = entry_mod.buildEntry(.kv_put, 0, 1, 1, stamp, payload);
    e.header.crc32c = e.computeCrc();
    return c.apply(testing.allocator, &e, r);
}

test "families: the checksum is the same whatever the map's capacity" {
    const live: Replica = .{ .mutant = .none, .node_now = 0, .leader = false, .live = true };
    var a: Counter = .{};
    defer a.deinit(testing.allocator);
    var b: Counter = .{};
    defer b.deinit(testing.allocator);
    b.reset(testing.allocator, 4096);
    var payload: [8]u8 = undefined;
    for (0..64) |i| {
        std.mem.writeInt(u64, &payload, i, .little);
        try testing.expectEqual(put(&a, &payload, i + 1, live), put(&b, &payload, i + 1, live));
    }
    try testing.expectEqual(a.checksum(.none), b.checksum(.none));
    try testing.expect(a.checksum(.map_order) != b.checksum(.map_order));
}

test "families: a refused put leaves the state as it was" {
    const live: Replica = .{ .mutant = .none, .node_now = 0, .leader = false, .live = true };
    var c: Counter = .{};
    defer c.deinit(testing.allocator);
    var payload: [8]u8 = undefined;
    // A conditional payload, put twice: the second finds its key taken.
    var i: u64 = 0;
    while (std.hash.Wyhash.hash(HASH_SEED, std.mem.asBytes(&i)) % 3 != 0) i += 1;
    std.mem.writeInt(u64, &payload, i, .little);
    try testing.expectEqual(Outcome.ok, put(&c, &payload, 1, live));
    const before = c.checksum(.none);
    try testing.expectEqual(Outcome.refused, put(&c, &payload, 2, live));
    try testing.expectEqual(before, c.checksum(.none));
}

test "families: a KV replica's store is strict, and stays so once reset" {
    var kv = Kv.init(testing.allocator);
    defer kv.deinit();
    try testing.expect(kv.store.strict_keys);
    var body_buf: [64]u8 = undefined;
    const p = try @import("../protocol/kv_entries.zig").Put.encodeInto(&body_buf, .{ .key = @import("../namespace/table.zig").DEFAULT.bytes() ++ "k", .value = "v", .ttl_ms = null, .condition = .always, .cas_version = null });
    var e = entry_mod.buildEntry(.kv_put, 0, 1, 1, 1, p);
    e.header.crc32c = e.computeCrc();
    const empty = kv.checksums();
    try testing.expectEqual(Kv.Effect.other, try kv.apply(&e, .{ .mutant = .none, .node_now = 0, .leader = false, .live = true }));
    try testing.expect(kv.checksums()[0] != empty[0]);
    kv.reset();
    try testing.expect(kv.store.strict_keys);
    try testing.expectEqual(empty, kv.checksums());
}

/// A run's life on one replica, for the tests: entries applied in order,
/// one index after another, each a second after the one before.
const ActionsTest = struct {
    a: Actions,
    index: u64 = 0,
    stamp: u64 = 1_000 * std.time.ns_per_s,
    buf: [4096]u8 = undefined,
    mutant: Mutant = .none,

    fn init() ActionsTest {
        return .{ .a = Actions.init(testing.allocator) };
    }

    fn deinit(t: *ActionsTest) void {
        t.a.deinit();
    }

    fn at(t: *ActionsTest, comptime P: type, comptime et: entry_mod.EntryType, v: P.Value, stamp: u64) !Actions.Effect {
        t.index += 1;
        t.stamp = stamp;
        const payload = try P.encodeInto(&t.buf, v);
        var e = entry_mod.buildEntry(et, 0, 1, t.index, stamp, payload);
        e.header.crc32c = e.computeCrc();
        return t.a.apply(&e, .{ .mutant = t.mutant, .node_now = 0, .node_wall_ns = stamp + 7 * std.time.ns_per_s, .leader = false, .live = true });
    }

    fn next(t: *ActionsTest, comptime P: type, comptime et: entry_mod.EntryType, v: P.Value) !Actions.Effect {
        return t.at(P, et, v, t.stamp + std.time.ns_per_s);
    }

    /// Registered, invoked and delivered to `w`; the deliver's token.
    fn delivered(t: *ActionsTest, lease_ms: u64, max_attempts: u32, request_key: ?[]const u8) !ae.Token.Value {
        _ = try t.next(ae.Register, .action_register, .{ .ns = NamespaceId.default.int(), .name = "act", .owner = "", .lease_ms = lease_ms, .max_attempts = max_attempts });
        _ = try t.next(ae.Invoke, .action_invoke, .{ .ns = NamespaceId.default.int(), .action = "act", .run = "r", .input = "", .labels = null, .source = .direct, .caller_run = null, .caller_workflow = null });
        const due = t.stamp;
        const d = try t.next(ae.Deliver, .action_deliver, .{ .ns = NamespaceId.default.int(), .action = "act", .run = "r", .due_ns = due, .holder = "w", .request_key = request_key, .lease_ms = lease_ms });
        try testing.expect(!d.refused);
        return .{ .term = 1, .index = t.index };
    }

    fn live(t: *ActionsTest) action_machine.Run.Value {
        return t.a.run(.default, "r").?;
    }

    fn expire(t: *ActionsTest, expiry_ns: u64, stamp: u64) !?[]const u8 {
        return expireAt(t, expiry_ns, stamp);
    }
};

test "families: an action run's entries keep their rules, and each refused one changes nothing" {
    var t = ActionsTest.init();
    defer t.deinit();
    const token = try t.delivered(5_000, 2, "k");
    try testing.expectEqual(@as(?[]const u8, null), t.a.danglingRequest());
    // A stale token is refused; the live one fails the run, retried.
    const stale = try t.next(ae.Release, .action_release, .{ .ns = NamespaceId.default.int(), .action = "act", .run = "r", .holder = "w", .request_key = "k", .deliveries = 1, .token = .{ .term = 1, .index = 99 }, .expiry_ns = t.live().expiry_ns, .abandoned = false, .retry = true, .delay_ms = 0, .@"error" = "" });
    try testing.expect(stale.refused);
    const rel = try t.next(ae.Release, .action_release, .{ .ns = NamespaceId.default.int(), .action = "act", .run = "r", .holder = "w", .request_key = "k", .deliveries = 1, .token = token, .expiry_ns = t.live().expiry_ns, .abandoned = false, .retry = true, .delay_ms = 0, .@"error" = "" });
    try testing.expectEqual(@as(?[]const u8, null), rel.broke);
    try testing.expectEqual(@as(u32, 1), t.live().failures);
    try testing.expectEqual(@as(?[]const u8, null), t.a.danglingRequest());
}

/// What a mutant breaks in a run's life: the rule `steps` reports.
fn brokenUnder(mutant: Mutant, comptime steps: fn (*ActionsTest) anyerror!?[]const u8) !?[]const u8 {
    var t = ActionsTest.init();
    defer t.deinit();
    t.mutant = mutant;
    return steps(&t);
}

const mutant_steps = struct {
    fn earlyDeliver(t: *ActionsTest) !?[]const u8 {
        _ = try t.next(ae.Register, .action_register, .{ .ns = NamespaceId.default.int(), .name = "act", .owner = "", .lease_ms = 5_000, .max_attempts = 2 });
        _ = try t.next(ae.Invoke, .action_invoke, .{ .ns = NamespaceId.default.int(), .action = "act", .run = "r", .input = "", .labels = null, .source = .direct, .caller_run = null, .caller_workflow = null });
        const due = t.stamp;
        // Due at `due`, delivered a second before it.
        return (try t.at(ae.Deliver, .action_deliver, .{ .ns = NamespaceId.default.int(), .action = "act", .run = "r", .due_ns = due, .holder = "w", .request_key = null, .lease_ms = 5_000 }, due - std.time.ns_per_s)).broke;
    }

    fn earlyExpire(t: *ActionsTest) !?[]const u8 {
        _ = try t.delivered(5_000, 2, null);
        return t.expire(t.live().expiry_ns, t.stamp + std.time.ns_per_s);
    }

    fn staleKeyExpire(t: *ActionsTest) !?[]const u8 {
        const token = try t.delivered(10_000, 2, null);
        const old = t.live().expiry_ns;
        // Extended past half its lease: the old key stays, now past due.
        _ = try t.at(ae.Extend, .action_extend, .{ .ns = NamespaceId.default.int(), .action = "act", .run = "r", .holder = "w", .deliveries = 1, .token = token, .expiry_ns = old, .held_since_ns = t.live().delivered_ns, .lease_ms = 10_000 }, t.stamp + 6 * std.time.ns_per_s);
        return t.expire(old, old + std.time.ns_per_s);
    }

    fn staleSettle(t: *ActionsTest) !?[]const u8 {
        _ = try t.delivered(5_000, 2, null);
        return (try t.next(ae.Settle, .action_settle, .{ .ns = NamespaceId.default.int(), .action = "act", .run = "r", .holder = "other", .request_key = null, .deliveries = 1, .token = .{ .term = 1, .index = 99 }, .expiry_ns = t.live().expiry_ns, .outcome = "", .result = "" })).broke;
    }

    fn failedRelease(t: *ActionsTest) !?[]const u8 {
        const token = try t.delivered(5_000, 3, null);
        return (try t.next(ae.Release, .action_release, .{ .ns = NamespaceId.default.int(), .action = "act", .run = "r", .holder = "w", .request_key = null, .deliveries = 1, .token = token, .expiry_ns = t.live().expiry_ns, .abandoned = false, .retry = true, .delay_ms = 0, .@"error" = "" })).broke;
    }

    fn settleWithKey(t: *ActionsTest) !?[]const u8 {
        const token = try t.delivered(5_000, 2, "k");
        const s = try t.next(ae.Settle, .action_settle, .{ .ns = NamespaceId.default.int(), .action = "act", .run = "r", .holder = "w", .request_key = "k", .deliveries = 1, .token = token, .expiry_ns = t.live().expiry_ns, .outcome = "", .result = "" });
        return s.broke orelse t.a.danglingRequest();
    }

    fn longHold(t: *ActionsTest) !?[]const u8 {
        const lease = ae.MAX_LEASE_MS;
        const token = try t.delivered(lease, 2, null);
        const since = t.live().delivered_ns;
        // Past half the lease: the extend moves it, to the ceiling at most.
        return (try t.at(ae.Extend, .action_extend, .{ .ns = NamespaceId.default.int(), .action = "act", .run = "r", .holder = "w", .deliveries = 1, .token = token, .expiry_ns = t.live().expiry_ns, .held_since_ns = since, .lease_ms = lease }, since + 7 * 60 * 60 * std.time.ns_per_s)).broke;
    }
};

fn expireAt(t: *ActionsTest, expiry_ns: u64, stamp: u64) !?[]const u8 {
    var ib: [512]u8 = undefined;
    const item = try ae.ExpireItem.encodeInto(&ib, .{ .ns = NamespaceId.default.int(), .action = "act", .run = "r", .expiry_ns = expiry_ns, .holder = "w", .request_key = null });
    return (try t.at(ae.Expire, .action_expire, .{ .items = .{ .bytes = item, .count = 1 } }, stamp)).broke;
}

test "families: each actions mutant breaks the rule it plants a bug against, and none breaks it unplanted" {
    const Case = struct { mutant: Mutant, steps: fn (*ActionsTest) anyerror!?[]const u8, want: []const u8 };
    const cases = [_]Case{
        .{ .mutant = .deliver_ignores_due, .steps = mutant_steps.earlyDeliver, .want = "a run was delivered before it was due" },
        .{ .mutant = .expire_ignores_deadline, .steps = mutant_steps.earlyExpire, .want = "an expire ended a lease before its deadline" },
        .{ .mutant = .expire_matches_delivery, .steps = mutant_steps.staleKeyExpire, .want = "an expire ended a lease none of its items named the deadline of" },
        .{ .mutant = .settle_ignores_token, .steps = mutant_steps.staleSettle, .want = "a settle that names no live delivery completed a run" },
        .{ .mutant = .release_counts_nothing, .steps = mutant_steps.failedRelease, .want = "a run's failures don't count the deliveries that failed" },
        .{ .mutant = .settle_keeps_request, .steps = mutant_steps.settleWithKey, .want = "a request record names a delivery that isn't live" },
        .{ .mutant = .extend_ignores_held_since, .steps = mutant_steps.longHold, .want = "a delivery is held past the hold ceiling" },
    };
    inline for (cases) |c| {
        errdefer std.debug.print("mutant {t}\n", .{c.mutant});
        try testing.expectEqual(@as(?[]const u8, null), try brokenUnder(.none, c.steps));
        try testing.expectEqualStrings(c.want, (try brokenUnder(c.mutant, c.steps)) orelse "nothing broken");
    }
}

fn nsCreate(n: *Namespaces, index: u64, name: []const u8, id: u32) !Namespaces.Effect {
    var buf: [256]u8 = undefined;
    const p = try namespace_entries.Create.encodeInto(&buf, .{ .name = name, .id = id, .creator = .unnamed, .principal_id = null });
    var e = entry_mod.buildEntry(.namespace_create, 0, 1, index, index, p);
    e.header.crc32c = e.computeCrc();
    return n.apply(&e, .none);
}

test "families: a namespace create refused for its id leaves the checksum as it was, and resets" {
    const first = @import("../namespace/table.zig").FIRST_ALLOCATED.int();
    var a = Namespaces.init(testing.allocator);
    defer a.deinit();
    var b = Namespaces.init(testing.allocator);
    defer b.deinit();
    const empty = a.checksum();
    try testing.expectEqual(Namespaces.Effect.created, try nsCreate(&a, 1, "orders", first));
    try testing.expectEqual(Namespaces.Effect.created, try nsCreate(&b, 1, "orders", first));
    try testing.expectEqual(a.checksum(), b.checksum());
    const created = a.checksum();
    // "ledger" asks for the id "orders" took: refused on both alike. No
    // write waits behind a create, so the refusal leaves nothing to keep.
    try testing.expectEqual(Namespaces.Effect.stale_id, try nsCreate(&a, 2, "ledger", first));
    try testing.expectEqual(created, a.checksum());
    try testing.expectEqual(Namespaces.Effect.stale_id, try nsCreate(&b, 2, "ledger", first));
    try testing.expectEqual(a.checksum(), b.checksum());
    a.reset();
    try testing.expectEqual(empty, a.checksum());
}

test "families: a namespace create past the next free id is told apart from one at it" {
    const first = @import("../namespace/table.zig").FIRST_ALLOCATED.int();
    var n = Namespaces.init(testing.allocator);
    defer n.deinit();
    try testing.expectEqual(Namespaces.Effect.created, try nsCreate(&n, 1, "orders", first));
    try testing.expectEqual(Namespaces.Effect.past_next, try nsCreate(&n, 2, "ledger", first + 2));
    try testing.expectEqual(Namespaces.Effect.created, try nsCreate(&n, 3, "audit", first + 3));
}
