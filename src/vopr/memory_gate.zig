//! The memory gate's checker: every verdict the gate gives a top-level
//! entry, judged from the store alone, apart from the gate's own figures.
//!
//! A taken entry's charged bytes are what its commit moved the pool by; a
//! refused one's are what it would have moved it by, applied again on a
//! copy of the store with no share bound. Then:
//! - a refused entry was refusable, not a sink's, and would have passed the
//!   share;
//! - a taken refusable entry freed bytes or stayed within the share;
//! - nothing never refused is refused for memory;
//! - a group's deliver at its share takes no fresh record;
//! - a run's start is refused or held for memory only past the share, and
//!   one that made its run stayed within it, its sends apart (they are
//!   written after its verdict, `memory_budget.OWN_SENDS_BYTES`);
//! - a signal likewise, but taken within the share and the wake slack.

const std = @import("std");
const entry_mod = @import("../storage/ual/entry.zig");
const persistence = @import("../storage/persistence.zig");
const store_mod = @import("../contract/store.zig");
const machine_mod = @import("../contract/machine.zig");
const gate = @import("../budget/gate.zig");
const start_verdict = @import("../budget/start_verdict.zig");
const pool = @import("../budget/pool.zig");
const run_share = @import("../budget/run_share.zig");
const settings = @import("../settings/machine.zig");
const group_machine = @import("../stream/group_machine.zig");

const Store = store_mod.Store;
const Entry = entry_mod.Entry;

/// The first verdict found wrong since the last `take`, and the entry it was.
var broke: ?struct { why: []const u8, index: u64 } = null;
var checking = false;
var allocator: std.mem.Allocator = undefined;
/// Verdicts checked, refusals among them: a run that refused nothing
/// tested little.
pub var judged: u64 = 0;
pub var refused: u64 = 0;

pub fn enable(a: std.mem.Allocator) void {
    allocator = a;
    machine_mod.gate_watch = &WATCH;
}

/// The wrong verdict found since the last call, if any.
pub fn take() ?struct { why: []const u8, index: u64 } {
    defer broke = null;
    const b = broke orelse return null;
    return .{ .why = b.why, .index = b.index };
}

fn fail(e: *const Entry, why: []const u8) void {
    if (broke == null) broke = .{ .why = why, .index = e.header.index };
}

const WATCH: machine_mod.GateWatch = .{ .before = noteBefore, .after = watch };

/// The store's pool use and group items before the entry being applied.
var use_before: u64 = 0;
var data_before: u64 = 0;
var items_before: u64 = 0;

fn noteBefore(store: *Store) void {
    if (checking) return;
    use_before = pool.useOf(store);
    data_before = pool.dataUseOf(store);
    items_before = store.family(group_machine.Items.ID).count;
}

fn watch(m: *const machine_mod.Machine, store: *Store, e: *const Entry, out: *const persistence.Result) void {
    // A copy's own apply, below, is not a verdict.
    if (checking) return;
    const before = use_before;
    const share = (settings.boundShare(.{ .store = store }) orelse return).share_bytes;
    const t = std.enums.fromInt(entry_mod.EntryType, e.header.entry_type) orelse return;
    // Nothing a channel carries is refused for memory: a sink's message was
    // held before it was proposed, and the rest are the node's own.
    if (t == .channel_inbound or t == .channel_unpark) for (store.messages.items) |*msg| {
        if (msg.result.refused()) |r| if (r.refusal.reason == .memory_budget) return fail(e, "a channel's message was refused for memory");
    };
    const refusable = gate.refusable(e);
    const memory = if (out.refused()) |r| r.refusal.reason == .memory_budget else false;
    if (memory) refused += 1;
    if (refusable) judged += 1;
    // A run-limit refusal: only of a start or an invoke, with a budget
    // bound; whether the rule refused it rightly is the runs models' to
    // judge. A signal never is.
    if (out.refused()) |r| if (r.refusal.reason == .memory_share) {
        if (t != .workflow_start and t != .action_invoke) return fail(e, "an entry the run limit never judges was refused for it");
        const ns: @import("../namespace/table.zig").Id = if (t == .workflow_start) (entry_mod.CommandPayload.deserialize(e.payload) orelse return fail(e, "a start refused for its share has no command")).namespace_id else blk: {
            var diag: @import("../protocol/schema.zig").Diagnostic = .{};
            const p = @import("../protocol/action_entries.zig").Invoke.decodeAll(e.payload, &diag) catch return fail(e, "an invoke refused for its share doesn't decode");
            break :blk .of(p.ns);
        };
        // Its reserve is the runs machines' to judge, and their models'.
        _ = run_share.limits(.{ .store = store }) orelse return fail(e, "refused for a run limit with no share bound");
        _ = ns;
        return;
    };
    if (t == .group_deliver) return judgeDeliver(store, e, memory, before, share);
    if (t == .workflow_start) return judgeStart(m, store, e, out, memory, before, share);
    if (t == .workflow_signal) return judgeSignal(m, store, e, out, memory, before, share);
    if (memory and !refusable) return fail(e, "an entry never refused for memory was refused for it");
    if (!refusable) return;
    if (out.refused() != null and !memory) return;
    const delta: i64 = if (memory) wouldAdd(m, store, e) orelse return else @as(i64, @intCast(pool.useOf(store))) - @as(i64, @intCast(before));
    if (memory and gate.fits(before, delta, share)) return fail(e, "a write within its shard's share was refused for memory");
    if (!memory and !gate.fits(before, delta, share)) return fail(e, "a write past its shard's share was taken");
}

/// A deliver's own rule: at its share it takes no fresh record, and it is
/// refused for memory only there.
fn judgeDeliver(store: *Store, e: *const Entry, memory: bool, before: u64, share: u64) void {
    if (memory and before < share) return fail(e, "a group's deliver under its shard's share was refused for memory");
    if (memory or before < share) return;
    if (store.family(group_machine.Items.ID).count > items_before) return fail(e, "a group's deliver at its shard's share took a fresh record");
}

/// A start's own rule: refused for memory only when what it writes but its
/// sends would pass the share; taken, having made its run, only within it.
fn judgeStart(m: *const machine_mod.Machine, store: *Store, e: *const Entry, out: *const persistence.Result, memory: bool, before: u64, share: u64) void {
    judged += 1;
    if (memory) {
        const add = startAddData(m, store, e) orelse return;
        if (gate.fits(before, add, share)) return fail(e, "a run's start within its shard's share was refused for memory");
        return;
    }
    if (out.refused() != null) return;
    var r = out.reader();
    if ((r.int(u8) orelse 0) != 1) return;
    const add = @as(i64, @intCast(pool.dataUseOf(store))) - @as(i64, @intCast(data_before));
    if (!gate.fits(before, add, share)) return fail(e, "a run's start past its shard's share made its run");
}

/// A signal's: refused for memory only past the share, and taken only
/// within it and the slack a wake may use.
fn judgeSignal(m: *const machine_mod.Machine, store: *Store, e: *const Entry, out: *const persistence.Result, memory: bool, before: u64, share: u64) void {
    judged += 1;
    if (memory) {
        const add = wouldAddData(m, store, e) orelse return;
        if (gate.fits(before, add, share)) return fail(e, "a signal within its shard's share was refused for memory");
        return;
    }
    if (out.refused() != null) return;
    const add = @as(i64, @intCast(pool.dataUseOf(store))) - @as(i64, @intCast(data_before));
    if (!gate.fits(before, add, share +| start_verdict.WAKE_SLACK_BYTES)) return fail(e, "a signal past its shard's share and slack was taken");
}

/// What `e` would add to the charged families but the channels' of `store`,
/// applied on a copy of it with no share bound: what a run's start is judged
/// by, its sends written after. Null when the copy can't be made.
/// A start's: its verdict is judged before its start bucket is written,
/// so the bucket's own change isn't in it.
pub fn startAddData(m: *const machine_mod.Machine, store: *Store, e: *const Entry) ?i64 {
    const d = deltas(m, store, e) orelse return null;
    return d.data - d.rate;
}

pub fn wouldAddData(m: *const machine_mod.Machine, store: *Store, e: *const Entry) ?i64 {
    return (deltas(m, store, e) orelse return null).data;
}

/// What `e` adds, applied on a copy of `store` with no share bound: to the
/// whole pool, and to its families but the channels'.
const Deltas = struct { use: i64, data: i64, rate: i64 };

/// An entry as applied to a store: every replica applies one at the same
/// place to the same store (the state checks hold them to it), and the
/// runs model asks of a start before the checker does, so one copy serves
/// them all. The uses before make a store that drifted ask again.
const Key = struct { term: u64, index: u64, crc: u32, machine: usize, use: u64, data: u64 };
var known: std.AutoHashMapUnmanaged(Key, Deltas) = .empty;
/// Past this many, the map starts again: entries far behind aren't asked of.
const KNOWN_MAX = 4096;
/// Copies made, for a swarm's cost.
pub var copies: u64 = 0;

fn deltas(m: *const machine_mod.Machine, store: *Store, e: *const Entry) ?Deltas {
    const key: Key = .{ .term = e.header.term, .index = e.header.index, .crc = e.header.crc32c, .machine = @intFromPtr(m), .use = pool.useOf(store), .data = pool.dataUseOf(store) };
    if (known.get(key)) |d| return d;
    // Thrown away whole: one arena, freed at once, not a free per record.
    var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena.deinit();
    var copy = copyUnbound(arena.allocator(), store) orelse return null;
    applyOnCopy(arena.allocator(), m, &copy, e) orelse return null;
    copies += 1;
    const d: Deltas = .{
        .use = @as(i64, @intCast(pool.useOf(&copy))) - @as(i64, @intCast(key.use)),
        .data = @as(i64, @intCast(pool.dataUseOf(&copy))) - @as(i64, @intCast(key.data)),
        .rate = @as(i64, @intCast(rateUse(&copy))) - @as(i64, @intCast(rateUse(store))),
    };
    if (known.count() >= KNOWN_MAX) known.clearRetainingCapacity();
    // The process's own: it lives as long as the swarm's seed does.
    known.put(std.heap.page_allocator, key, d) catch {};
    return d;
}

fn rateUse(store: *const Store) u64 {
    const f = store.family(@import("../workflow/runs_machine.zig").StartRateFam.ID);
    return f.encoded_bytes + f.count * (pool.RESIDENT_RECORD - store_mod.RECORD_OVERHEAD);
}

fn copyUnbound(a: std.mem.Allocator, store: *Store) ?Store {
    var copy = Store.init(a);
    copy.strict_keys = false;
    copy.place = store.place;
    for (0..store_mod.MAX_FAMILIES) |id| {
        if (id == settings.BindFam.ID) continue;
        var it = store.range(@intCast(id), "");
        while (it.next()) |rec| {
            const r = copy.allocRecord(rec.key()) catch return null;
            copy.link(@intCast(id), r, a.dupe(u8, rec.value) catch return null);
        }
    }
    return copy;
}

fn applyOnCopy(a: std.mem.Allocator, m: *const machine_mod.Machine, copy: *Store, e: *const Entry) ?void {
    checking = true;
    defer checking = false;
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    var out: persistence.Result = .{};
    out.reset(e);
    machine_mod.applyEntry(m, copy, &scratch, e, &out) catch return null;
}

/// What `e` would add to the pool of `store`, applied on a copy of it with
/// no share bound: null when the copy can't be made.
fn wouldAdd(m: *const machine_mod.Machine, store: *Store, e: *const Entry) ?i64 {
    return (deltas(m, store, e) orelse return null).use;
}
