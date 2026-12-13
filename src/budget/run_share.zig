//! Each namespace's share of a shard's memory for its completed runs.
//!
//! A completed run is kept until it is deleted, and holds pool bytes for
//! all that time. Without a per-namespace bound one namespace's completed
//! runs could fill the shard's memory share, and the gate would then refuse
//! every namespace's writes there (`gate.over`). So the runs a namespace
//! has completed on a shard are counted (`CompletedFam`), and an op that
//! would make more of them, a run's start or an action's invoke, is refused
//! `memory_share` once the namespace holds its share. Nothing else is: its
//! data writes, signals, steps and deletes are left to the gate.
//!
//! The rule, per shard, from committed state alone:
//!
//! - `C`, the completed-run budget, is `RUN_SHARE_PERMILLE` of the bound
//!   memory share `B`.
//! - While the shard's completed runs `T` are under `C`, a namespace may
//!   hold `max(C / N_f, FLOOR)`, `N_f` counting the namespaces at or past
//!   `FLOOR` (itself too, if it is below). Many near-empty namespaces then
//!   shrink nobody's share.
//! - At or past `C`, a namespace may hold `C / N`, `N` counting every
//!   namespace holding completed runs (itself too, if it holds none).
//!
//! A namespace that holds its share and then sees others grow keeps what it
//! holds, so completed runs stay under `2C` plus the runs in flight when
//! they end: two thirds of `B`, leaving at least a third for data.
//!
//! Every input is committed state at the entry's index (the bind row and
//! this family), so every replica and replay reaches the same verdict.

const std = @import("std");
const schema = @import("../protocol/schema.zig");
const view_mod = @import("../contract/view.zig");
const delivery = @import("../contract/delivery.zig");
const persistence = @import("../storage/persistence.zig");
const settings = @import("../settings/machine.zig");
const pool = @import("pool.zig");
const plant = @import("../plant.zig");
const NamespaceId = @import("../namespace/table.zig").Id;

const View = view_mod.View;
const ReadView = view_mod.ReadView;
const KeySet = view_mod.KeySet;
const Int = schema.Int;

/// A shard's completed-run budget, thousandths of its bound memory share.
pub const RUN_SHARE_PERMILLE: u64 = 333;

/// The least a namespace may hold while the shard's completed runs are
/// under budget: a light namespace stays startable however many there are.
pub const FLOOR: u64 = 4 << 20;

/// A namespace's row: the pool bytes its completed runs hold here. The
/// total row's: their sum over every namespace, and how many namespaces
/// hold `FLOOR` or more.
pub const Completed = schema.Record(&.{
    .{ .name = "bytes", .T = Int(u64) },
    .{ .name = "at_floor", .T = Int(u32) },
});

/// One row per namespace with completed runs on the shard, under its id,
/// and the total row under `totalKey`, a key no namespace's can be. Moved
/// in apply only, by the runs' machines.
pub const CompletedFam = view_mod.Family(89, "history.completed", .id, delivery.Stored(Completed));

/// The total row's key: under the id no namespace has, and longer than a
/// namespace row's, so it can't be one.
const TOTAL_TAIL = "total";

fn nsKey(buf: *[4]u8, ns: NamespaceId) []const u8 {
    return view_mod.idKey(buf, ns, "") catch unreachable;
}

pub fn totalKey(buf: *[4 + TOTAL_TAIL.len]u8) []const u8 {
    return view_mod.idKey(buf, .invalid, TOTAL_TAIL) catch unreachable;
}

/// The keys an entry that moves or judges `ns`'s completed runs declares:
/// its row and the total.
pub fn addKeys(out: *KeySet, ns: NamespaceId) error{OutOfMemory}!void {
    try out.addIn(CompletedFam.ID, ns, "");
    try out.addIn(CompletedFam.ID, .invalid, TOTAL_TAIL);
}

/// What a record of `key_len` and `value_len` bytes charges the pool, as
/// `pool.useOf` counts it.
pub fn recordCharge(key_len: usize, value_len: usize) u64 {
    return pool.RESIDENT_RECORD + key_len + value_len;
}

/// `ns`'s completed runs moved by `add` bytes in and `sub` out, as staged
/// in `view`; the total moves with it, and so does its count of
/// namespaces at the floor when the row crosses it. A row at 0 is deleted.
/// A move below 0 is a Flo bug: saturated and counted
/// (`View.share_drift`), never a halt, and the total drops by what the row
/// actually lost.
pub fn move(view: *View, ns: NamespaceId, add: u64, sub: u64) persistence.ApplyError!void {
    if (add == sub) return;
    var kb: [4]u8 = undefined;
    const k = nsKey(&kb, ns);
    const was: u64 = if (try view.get(CompletedFam, k)) |r| r.v.bytes else 0;
    const raised = was +| add;
    if (sub > raised) view.share_drift += 1;
    const now = raised -| sub;
    if (now == 0) {
        if (was > 0) try view.delete(CompletedFam, k);
    } else try view.put(CompletedFam, k, .{ .v = .{ .bytes = now, .at_floor = 0 } });

    var tb: [4 + TOTAL_TAIL.len]u8 = undefined;
    const tk = totalKey(&tb);
    const total: Completed.Value = if (try view.get(CompletedFam, tk)) |r| r.v else .{ .bytes = 0, .at_floor = 0 };
    var bytes = total.bytes;
    if (now > was) bytes +|= now - was else {
        const lost = was - now;
        if (lost > bytes) view.share_drift += 1;
        bytes -|= lost;
    }
    var at_floor = total.at_floor;
    if (was < FLOOR and now >= FLOOR) at_floor +|= 1;
    if (was >= FLOOR and now < FLOOR) {
        if (at_floor == 0) view.share_drift += 1;
        at_floor -|= 1;
    }
    if (bytes == 0 and at_floor == 0) {
        if (total.bytes > 0 or total.at_floor > 0) try view.delete(CompletedFam, tk);
    } else try view.put(CompletedFam, tk, .{ .v = .{ .bytes = bytes, .at_floor = at_floor } });
    if (now < was) view.share_eased.add(ns.int());
}

/// What a share verdict weighed, for the refusal and the operator.
pub const Over = struct {
    /// The namespace's own completed-run bytes here, and its share.
    own: u64,
    share: u64,
    /// The shard's: its completed-run budget and total, and the two counts.
    budget: u64,
    total: u64,
    at_floor: u64,
    holding: u64,
};

/// The share figures for `ns` on the shard `read` reads, as committed;
/// null when no memory share is bound (the gate's own case).
pub fn figures(read: ReadView, ns: NamespaceId) ?Over {
    const bound = (settings.boundShare(read) orelse return null).share_bytes;
    const budget = bound / 1000 * RUN_SHARE_PERMILLE + bound % 1000 * RUN_SHARE_PERMILLE / 1000;
    var kb: [4]u8 = undefined;
    const own: u64 = if (read.get(CompletedFam, nsKey(&kb, ns)) catch null) |r| r.v.bytes else 0;
    var tb: [4 + TOTAL_TAIL.len]u8 = undefined;
    const total_row = read.get(CompletedFam, totalKey(&tb)) catch null;
    const total: u64 = if (total_row) |r| r.v.bytes else 0;
    const at_floor: u64 = if (total_row) |r| r.v.at_floor else 0;
    // Every row is a namespace's but the total's; one holding none counts
    // itself. Never below 1, so no divide by zero.
    const rows: u64 = read.store.family(CompletedFam.ID).count;
    const holding = rows - @intFromBool(total_row != null) + @intFromBool(own == 0);
    const share = if (total < budget)
        @max(budget / @max(at_floor + @intFromBool(own < FLOOR), 1), FLOOR)
    else
        budget / @max(holding, 1);
    return .{ .own = own, .share = share, .budget = budget, .total = total, .at_floor = at_floor, .holding = holding };
}

/// The shard's figures, for the operator: its completed-run budget, the
/// bytes its namespaces' completed runs hold, how many namespaces hold any,
/// and how many hold the floor or more. Null when no share is bound.
pub const ShardFigures = struct { budget: u64, total: u64, namespaces: u64, at_floor: u64 };

pub fn shardFigures(read: ReadView) ?ShardFigures {
    const bound = (settings.boundShare(read) orelse return null).share_bytes;
    var tb: [4 + TOTAL_TAIL.len]u8 = undefined;
    const total_row = read.get(CompletedFam, totalKey(&tb)) catch null;
    const rows: u64 = read.store.family(CompletedFam.ID).count;
    return .{
        .budget = bound / 1000 * RUN_SHARE_PERMILLE + bound % 1000 * RUN_SHARE_PERMILLE / 1000,
        .total = if (total_row) |r| r.v.bytes else 0,
        .namespaces = rows - @intFromBool(total_row != null),
        .at_floor = if (total_row) |r| r.v.at_floor else 0,
    };
}

/// The figures when `ns` holds its share: it may not make more completed
/// runs here until it deletes some. Null when it may. Read as committed:
/// what an entry stages doesn't move it, since a run counts at its end.
/// One holding none is never over: a share of 0 (a bound share too small
/// to have a budget) leaves the shard's memory to the gate.
pub fn verdict(read: ReadView, ns: NamespaceId) ?Over {
    if (plant.is(.share_admits_over)) return null;
    const f = figures(read, ns) orelse return null;
    if (f.own > 0 and f.own >= f.share) return f;
    return null;
}

/// The client's refusal of a start or invoke over the share. It names only
/// the namespace's own figures: the shard's describe other tenants.
pub fn refuse(out: *persistence.Result, view: *const View, ns: NamespaceId, o: Over) void {
    view.store.share_refusals += 1;
    var buf: [persistence.Result.MESSAGE_MAX]u8 = undefined;
    out.refuse(.limit, .memory_share, why(&buf, ns, if (view.store.place) |pl| pl.group else 0, o));
}

/// What a refusal over the share says, for a client or a parent's call.
pub fn why(buf: []u8, ns: NamespaceId, shard: u16, o: Over) []const u8 {
    return std.fmt.bufPrint(buf, "limit: ns {d} on shard {d} holds {d} bytes of completed runs, its share {d}: delete runs to start more", .{ ns.int(), shard, o.own, o.share }) catch "limit: completed runs past the namespace's share: delete runs to start more";
}

/// What ended runs hold, per namespace, as the store holds their rows:
/// each runs machine adds its own (`completedSums`).
pub const Sums = std.AutoHashMapUnmanaged(u32, u64);

/// `sums`' namespace `ns` gains `bytes`.
pub fn addTo(sums: *Sums, a: std.mem.Allocator, ns: u32, bytes: u64) error{OutOfMemory}!void {
    const e = try sums.getOrPut(a, ns);
    if (!e.found_existing) e.value_ptr.* = 0;
    e.value_ptr.* +|= bytes;
}

/// The pool charge of `fam`'s record at `key` in `store`, 0 if there is none.
pub fn storedCharge(store: *const @import("../contract/store.zig").Store, fam: u16, key: []const u8) u64 {
    const v = @constCast(store).get(fam, key) orelse return 0;
    return recordCharge(key.len, v.len);
}

/// Why a namespace's row isn't what its ended runs' rows hold (`sums`), or
/// the rows aren't their total (`totalRule`). Null if neither. A VOPR rule.
pub fn rowsRule(store: *const @import("../contract/store.zig").Store, sums: *const Sums) ?[]const u8 {
    if (totalRule(store)) |broke| return broke;
    const read: ReadView = .{ .store = @constCast(store) };
    var it = sums.iterator();
    while (it.next()) |e| {
        var kb: [4]u8 = undefined;
        const row: u64 = if (read.get(CompletedFam, nsKey(&kb, NamespaceId.of(e.key_ptr.*))) catch return "a completed-run row doesn't decode") |r| r.v.bytes else 0;
        if (row != e.value_ptr.*) return "a namespace's completed-run row isn't what its ended runs hold";
    }
    var rows = read.range(CompletedFam, "");
    while (rows.next() catch return "a completed-run row doesn't decode") |item| {
        if (item.key.len != 4) continue;
        if (!sums.contains(std.mem.readInt(u32, item.key[0..4], .big))) return "a completed-run row for a namespace with no ended runs";
    }
    return null;
}

test "run share: the total row's key is no namespace's" {
    var tb: [4 + TOTAL_TAIL.len]u8 = undefined;
    var kb: [4]u8 = undefined;
    try std.testing.expect(totalKey(&tb).len != nsKey(&kb, .default).len);
    try std.testing.expect(nsKey(&kb, .default).len == 4);
}

/// Why `CompletedFam` isn't what its rows sum to: the total's bytes and its
/// count at the floor against the namespace rows, a row at 0, or a move
/// that went below 0. Null if none. A VOPR rule.
pub fn totalRule(store: *const @import("../contract/store.zig").Store) ?[]const u8 {
    if (store.share_drift != 0) return "a completed-run share move went past zero";
    const read: ReadView = .{ .store = @constCast(store) };
    var sum: u64 = 0;
    var at_floor: u64 = 0;
    var total: ?Completed.Value = null;
    var it = read.range(CompletedFam, "");
    while (it.next() catch return "a completed-run row doesn't decode") |item| {
        if (item.key.len == 4) {
            if (item.value.v.bytes == 0) return "a namespace's completed-run row holds 0";
            sum += item.value.v.bytes;
            if (item.value.v.bytes >= FLOOR) at_floor += 1;
            continue;
        }
        var tb: [4 + TOTAL_TAIL.len]u8 = undefined;
        if (!std.mem.eql(u8, item.key, totalKey(&tb))) return "a completed-run row under a key no namespace or total has";
        total = item.value.v;
    }
    const t = total orelse return if (sum == 0) null else "completed runs held with no total row";
    if (t.bytes != sum) return "the completed-run total isn't its namespaces' sum";
    if (t.at_floor != at_floor) return "the completed-run total's count at the floor is off";
    if (t.bytes == 0 and t.at_floor == 0) return "a completed-run total row at 0";
    return null;
}

test "run share: below the budget a namespace is held to the floor or its part of the budget among those at the floor; at it, to the budget over every namespace holding runs" {
    const store_mod = @import("../contract/store.zig");
    var store = store_mod.Store.init(std.testing.allocator);
    defer store.deinit();
    const read: ReadView = .{ .store = &store };
    // A budget of 256 MiB: more than twenty namespaces under the floor.
    const budget: u64 = 256 << 20;
    try settings.bindForTest(&store, budget * 1000 / RUN_SHARE_PERMILLE);
    const c = figures(read, .default).?.budget;
    try std.testing.expect(c <= budget and c + 1 >= budget);
    // Nothing held: the whole budget, and nobody is over.
    try std.testing.expectEqual(c, figures(read, .default).?.share);
    try std.testing.expect(verdict(read, .default) == null);
    // Twenty namespaces, each under the floor: none shrinks another's
    // share, each held to the budget over the one at the floor it would be.
    var i: u32 = 0;
    while (i < 20) : (i += 1) try moveForTest(&store, .of(100 + i), FLOOR - 1, 0);
    try std.testing.expectEqual(c, figures(read, .of(100)).?.share);
    // Four at the floor: each held to a quarter of the budget, and one
    // under the floor to a fifth.
    i = 0;
    while (i < 4) : (i += 1) try moveForTest(&store, .of(100 + i), 1, 0);
    try std.testing.expectEqual(@as(u64, 4), figures(read, .of(100)).?.at_floor);
    try std.testing.expectEqual(c / 4, figures(read, .of(100)).?.share);
    try std.testing.expectEqual(c / 5, figures(read, .of(110)).?.share);
    // Past the budget: each held to it over every namespace holding runs,
    // one with none counting itself; the ones past that are over.
    try moveForTest(&store, .of(100), c, 0);
    const past = figures(read, .of(101)).?;
    try std.testing.expect(past.total >= c);
    try std.testing.expectEqual(c / 20, past.share);
    try std.testing.expectEqual(c / 21, figures(read, .of(999)).?.share);
    try std.testing.expect(verdict(read, .of(100)) != null);
    try std.testing.expect(verdict(read, .of(999)) == null);
    // A move past zero saturates, counted; the total drops by what was
    // there.
    const before = past.total;
    try moveForTest(&store, .of(119), 0, FLOOR);
    try std.testing.expectEqual(@as(u64, 1), store.share_drift);
    try std.testing.expectEqual(before - (FLOOR - 1), figures(read, .of(101)).?.total);
    store.share_drift = 0;
    try std.testing.expect(totalRule(&store) == null);
}

/// `ns`'s completed runs moved in `store` as an apply would.
fn moveForTest(store: *@import("../contract/store.zig").Store, ns: NamespaceId, add: u64, sub: u64) !void {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var keys = KeySet.init(arena.allocator());
    try addKeys(&keys, ns);
    var view = View.init(store, arena.allocator(), &keys);
    try move(&view, ns, add, sub);
    try view.commit();
}
