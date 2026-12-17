//! What a namespace's runs, live and completed, hold of a shard's memory,
//! and the bound on it.
//!
//! A run holds pool bytes from its start until it is deleted, and a
//! completed run is kept until then. So each run is charged a reserve at
//! its start or invoke, `r`, the most its rows can hold once it ends; its
//! end trues that down to what they hold, and its delete takes that off.
//! Every move after the admission lowers. The charges are summed per
//! namespace (`RunsFam`), with a total row, and an admission is judged on
//! `own + r` and `T + r`:
//!
//! - `C`, the shard's run budget, is `RUN_SHARE_PERMILLE` of its bound
//!   memory share; at 0 there is no bound here, only the gate.
//! - `K = min(max(C / 8, FLOOR), C)`, a namespace's limit;
//!   `G = C / CAPACITY`, what every namespace may always hold: `CAPACITY`
//!   counts every id the namespace table can hold, the reserved ones too,
//!   so `N`, the namespaces holding runs, is at most `CAPACITY`.
//! - Admitted iff `own + r <= G`, or `T + r <= C` and `own + r <= K`.
//! - A start that isn't a workflow step's call stops at 3/4 of `C` and of
//!   `K` (`Asker`), where that quarter is worth keeping (`LEAST_KEPT`):
//!   the last quarter is for calls. Without it, live
//!   parents fill the limit while each waits for a child it has no room
//!   for, and none ever ends.
//!
//! So `T - sum(min(own, G)) <= C` after every apply: an admission by the
//! first lane raises both sides alike, one by the second leaves `T <= C`,
//! and every later move lowers `T` by as much as the sum or more. Hence
//! `T <= C + N * G <= 2C`. One kind of move raises it: history rows left
//! outside any run's reserve, which the history machine charges as they
//! stay (`history_machine.zig`). They come only from an operator's repair
//! skips: online, the admin `cluster_repair_skip`; offline, `flo server
//! repair skip`. Nothing else skips a message. A run is left that way only
//! when the skip takes every retry of its last fold (it ends at its live
//! rows) or of its drop (it keeps its rows, marked orphaned, and chunks
//! landing after grow them). With `L` their bytes, the bound is
//! `T <= 2C + L`.
//!
//! All of this is for one `C`. A re-bind to a smaller share, or the first
//! bind after admissions while unbound, can leave `T - sum(min(own, G))`
//! above the new `C`: nothing is taken back, and admissions are refused
//! until deletes bring it under. The VOPR binds once, before the first
//! entry, so its rule holds `C` fixed.
//!
//! A namespace's delete, when it exists, must take its row off the total
//! and remove the row, as its runs' deletes would.
//!
//! Every input is the bind row and this family as the entry stages them,
//! so every replica and replay reaches the same verdict.

const std = @import("std");
const schema = @import("../protocol/schema.zig");
const view_mod = @import("../contract/view.zig");
const delivery = @import("../contract/delivery.zig");
const persistence = @import("../storage/persistence.zig");
const settings = @import("../settings/machine.zig");
const pool = @import("pool.zig");
const plant = @import("../plant.zig");
const ns_table = @import("../namespace/table.zig");
const NamespaceId = ns_table.Id;

const View = view_mod.View;
const ReadView = view_mod.ReadView;
const KeySet = view_mod.KeySet;
const Int = schema.Int;

/// A shard's run budget, thousandths of its bound memory share.
pub const RUN_SHARE_PERMILLE: u64 = 333;

/// The least a namespace's limit is, where the budget allows: a namespace
/// on a small node still runs a useful number of runs.
pub const FLOOR: u64 = 4 << 20;

/// The budget over a namespace's limit: eight namespaces fill it.
pub const LIMIT_PARTS: u64 = 8;

/// A namespace's row: the bytes its runs hold here, live ones at their
/// reserve. The total row's: their sum.
pub const Held = schema.Record(&.{
    .{ .name = "bytes", .T = Int(u64) },
});

/// One row per namespace with runs on the shard, under its id, and the
/// total in its own family (`TotalFam`). Moved in apply
/// only: by the runs' machines, and by the history machine for the rows a
/// lost fold or drop leaves.
pub const RunsFam = view_mod.Family(89, "runs.held", .id, delivery.Stored(Held));
/// The shard's total, over every namespace: a call any namespace sends
/// moves it, so it is no namespace's.
pub const TotalFam = view_mod.Family(90, "runs.total", .aggregate, delivery.Stored(Held));

/// The two families alone, applying nothing: for a test's channels over
/// machines that judge or move runs without declaring them, which the
/// workflow runs machine does.
pub const families_only: @import("../contract/machine.zig").Machine = .{
    .name = "runs held",
    .entry_types = &.{},
    .families = &.{ @import("../contract/machine.zig").info(RunsFam), @import("../contract/machine.zig").info(TotalFam) },
    .keys = struct {
        fn f(_: *const @import("../storage/ual/entry.zig").Entry, _: *KeySet) error{OutOfMemory}!void {}
    }.f,
    .apply = struct {
        fn f(_: *View, _: *const @import("../storage/ual/entry.zig").Entry, _: *persistence.Result) persistence.ApplyError!void {}
    }.f,
};

/// The total row's key.
pub const TOTAL_KEY = "\x00total";

fn nsKey(buf: *[4]u8, ns: NamespaceId) []const u8 {
    return view_mod.idKey(buf, ns, "") catch unreachable;
}

/// The keys an entry that moves or judges `ns`'s runs declares: its row
/// and the total.
pub fn addKeys(out: *KeySet, ns: NamespaceId) error{OutOfMemory}!void {
    try out.addIn(RunsFam.ID, ns, "");
    try out.add(TotalFam.ID, "", TOTAL_KEY[1..]);
}

/// What a record of `key_len` and `value_len` bytes charges the pool, as
/// `pool.useOf` counts it.
pub fn recordCharge(key_len: usize, value_len: usize) u64 {
    return pool.RESIDENT_RECORD + key_len + value_len;
}

/// `ns`'s runs moved by `add` bytes in and `sub` out, as staged in `view`;
/// the total moves with it. A row at 0 is deleted. A move below 0 is a Flo
/// bug: saturated and counted (`View.share_drift`), never a halt, and the
/// total drops by what the row actually lost.
pub fn move(view: *View, ns: NamespaceId, add: u64, sub: u64) persistence.ApplyError!void {
    if (add == sub) return;
    var kb: [4]u8 = undefined;
    const k = nsKey(&kb, ns);
    const was: u64 = if (try view.get(RunsFam, k)) |r| r.v.bytes else 0;
    const raised = was +| add;
    if (sub > raised) view.share_drift += 1;
    const now = raised -| sub;
    if (now == 0) {
        if (was > 0) try view.delete(RunsFam, k);
    } else try view.put(RunsFam, k, .{ .v = .{ .bytes = now } });

    const tk = TOTAL_KEY;
    const total: u64 = if (try view.get(TotalFam, tk)) |r| r.v.bytes else 0;
    var bytes = total;
    if (now > was) bytes +|= now - was else {
        const lost = was - now;
        if (lost > bytes) view.share_drift += 1;
        bytes -|= lost;
    }
    if (bytes == 0) {
        if (total > 0) try view.delete(TotalFam, tk);
    } else try view.put(TotalFam, tk, .{ .v = .{ .bytes = bytes } });
    if (now < was) view.share_eased.add(ns.int());
}

/// Lower `ns`'s charge for a run from its reserve `r` to what its rows
/// hold, `held`. Rows past the reserve are a Flo bug (a reserve that
/// missed a field), counted as drift and charged as they are.
pub fn trueUp(view: *View, ns: NamespaceId, r: u64, held: u64) persistence.ApplyError!void {
    if (held > r) {
        view.share_drift += 1;
        return move(view, ns, held - r, 0);
    }
    return move(view, ns, 0, r - held);
}

/// The figures an admission is judged on. Null when no memory share is
/// bound, or its budget is 0: the gate's own case.
pub const Limits = struct {
    /// The shard's run budget `C`, a namespace's limit `K`, and what every
    /// namespace may always hold, `G`.
    budget: u64,
    limit: u64,
    always: u64,
};

pub fn limits(read: ReadView) ?Limits {
    return limitsFor((settings.boundShare(read) orelse return null).share_bytes);
}

/// The figures a bound share of `bound` bytes gives; null when its budget
/// is 0.
pub fn limitsFor(bound: u64) ?Limits {
    const c = bound / 1000 * RUN_SHARE_PERMILLE + bound % 1000 * RUN_SHARE_PERMILLE / 1000;
    if (c == 0) return null;
    return .{
        .budget = c,
        .limit = @min(@max(c / LIMIT_PARTS, FLOOR), c),
        .always = c / ns_table.CAPACITY,
    };
}

/// Who asks for a run: a workflow step's call, a child run or an action's,
/// or anything else that starts one. A call may use the whole of each bound.
pub const Asker = enum { call, start };

/// The least quarter worth keeping for calls: one that holds any run a call
/// makes, which both runs machines check at compile time.
/// Under it, a bound of less than 64 KiB, none is kept: a start that fits
/// the bound would be refused for a quarter no call may fit. It turns on
/// the bound alone, never on the run, so two checks of one start, on an
/// estimate and then on its real size, keep alike.
pub const LEAST_KEPT: u64 = 16 << 10;

/// How much of `bound` the runs of `who` may fill.
fn upTo(bound: u64, who: Asker) u64 {
    const kept = bound / 4;
    return if (who == .call or kept < LEAST_KEPT) bound else bound - kept;
}

/// The figure a start from a source is held at, for the operator: what the
/// bound `kind` lets runs that aren't calls fill.
pub fn startBound(l: Limits, kind: Over.Kind) u64 {
    return upTo(switch (kind) {
        .own => l.limit,
        .full => l.budget,
    }, .start);
}

/// Which bound an admission would pass, and the namespace's own bytes, the
/// one figure its client is told.
pub const Over = struct {
    pub const Kind = enum { own, full };
    kind: Kind,
    own: u64,
};

/// The verdict on a reserve of `r` for a namespace holding `own` on a
/// shard holding `total`: null when admitted.
pub fn judge(l: Limits, own: u64, total: u64, r: u64, who: Asker) ?Over {
    if (plant.is(.share_admits_over)) return null;
    return judgeFigures(l, own, total, r, who);
}

/// The rule itself, which no plant touches: for a model to judge by.
pub fn judgeFigures(l: Limits, own: u64, total: u64, r: u64, who: Asker) ?Over {
    if (own +| r <= l.always) return null;
    if (own +| r > upTo(l.limit, who)) return .{ .kind = .own, .own = own };
    if (total +| r > upTo(l.budget, who)) return .{ .kind = .full, .own = own };
    return null;
}

/// `ns`'s bytes and the shard's total, as `view` stages them.
pub fn heldIn(view: *View, ns: NamespaceId) persistence.ApplyError!struct { own: u64, total: u64 } {
    var kb: [4]u8 = undefined;
    return .{
        .own = if (try view.get(RunsFam, nsKey(&kb, ns))) |r| r.v.bytes else 0,
        .total = if (try view.get(TotalFam, TOTAL_KEY)) |r| r.v.bytes else 0,
    };
}

/// The same, as committed.
pub fn heldOf(read: ReadView, ns: NamespaceId) struct { own: u64, total: u64 } {
    var kb: [4]u8 = undefined;
    return .{
        .own = if (read.get(RunsFam, nsKey(&kb, ns)) catch null) |r| r.v.bytes else 0,
        .total = if (read.get(TotalFam, TOTAL_KEY) catch null) |r| r.v.bytes else 0,
    };
}

/// The verdict on admitting a run of reserve `r` in `ns`, as `view`
/// stages the rows: what an apply judges.
pub fn verdict(view: *View, ns: NamespaceId, r: u64, who: Asker) persistence.ApplyError!?Over {
    const l = limits(.{ .store = view.store }) orelse return null;
    const h = try heldIn(view, ns);
    return judge(l, h.own, h.total, r, who);
}

/// The same as committed: a leader's check before it proposes.
pub fn preCheck(read: ReadView, ns: NamespaceId, r: u64, who: Asker) ?Over {
    const l = limits(read) orelse return null;
    const h = heldOf(read, ns);
    return judge(l, h.own, h.total, r, who);
}

/// How many starts of reserve `r` in `ns` the rule admits one after another, as
/// committed: null when nothing is bound. Each lane's test only fails
/// later as both figures rise, so the count is the longer lane's.
pub fn roomFor(read: ReadView, ns: NamespaceId, r: u64, who: Asker) ?u64 {
    const l = limits(read) orelse return null;
    if (plant.is(.share_admits_over)) return null;
    const h = heldOf(read, ns);
    const each = @max(r, 1);
    const always = (l.always -| h.own) / each;
    const shared = @min((upTo(l.budget, who) -| h.total) / each, (upTo(l.limit, who) -| h.own) / each);
    return @max(always, shared);
}

/// Whether the rule, as committed, refuses a reserve of `r` in `ns`: for a
/// model, from the figures, so a verdict that admits past them is caught.
pub fn wouldRefuse(read: ReadView, ns: NamespaceId, r: u64, who: Asker) ?Over {
    const l = limits(read) orelse return null;
    const h = heldOf(read, ns);
    return judgeFigures(l, h.own, h.total, r, who);
}

/// The client's refusal of a start or invoke past a bound, counted by
/// which. It names only the namespace's own bytes.
pub fn refuse(out: *persistence.Result, view: *const View, o: Over) void {
    count(view.store, o);
    var buf: [persistence.Result.MESSAGE_MAX]u8 = undefined;
    out.refuse(.limit, .memory_share, why(&buf, if (view.store.place) |pl| pl.group else 0, o));
}

/// One refusal more, by which bound.
pub fn count(store: *@import("../contract/store.zig").Store, o: Over) void {
    switch (o.kind) {
        .own => store.share_refusals_own += 1,
        .full => store.share_refusals_full += 1,
    }
}

/// What a refusal says, for a client or a parent's call.
/// The caller knows the namespace it named, so it isn't said.
pub fn why(buf: []u8, shard: u16, o: Over) []const u8 {
    return switch (o.kind) {
        .own => std.fmt.bufPrint(buf, "limit: this namespace holds {d} bytes of runs, the most it may hold and start another: delete runs to start more", .{o.own}) catch "limit: this namespace's runs hold the most they may and start another: delete runs to start more",
        .full => std.fmt.bufPrint(buf, "limit: shard {d}'s memory for runs is full: delete runs or retry later", .{shard}) catch "limit: the shard's memory for runs is full: delete runs or retry later",
    };
}

/// The shard's figures, for the operator: its run budget, a namespace's
/// limit and what each may always hold, the bytes runs hold, and how many
/// namespaces hold any. Null when there is no bound.
pub const ShardFigures = struct { budget: u64, limit: u64, always: u64, total: u64, namespaces: u64 };

pub fn shardFigures(read: ReadView) ?ShardFigures {
    const l = limits(read) orelse return null;
    const total_row = read.get(TotalFam, TOTAL_KEY) catch null;
    return .{
        .budget = l.budget,
        .limit = l.limit,
        .always = l.always,
        .total = if (total_row) |r| r.v.bytes else 0,
        .namespaces = read.store.family(RunsFam.ID).count,
    };
}

/// `ns`'s bytes here, as committed: the operator's per-namespace figure.
pub fn heldBy(read: ReadView, ns: NamespaceId) u64 {
    return heldOf(read, ns).own;
}

/// What each namespace's runs hold, as the store holds their rows: each
/// runs machine adds its own (`heldSums`), the history machine what lost
/// folds and drops left (`history_machine.leftSums`).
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

/// Why a namespace's row isn't what its runs hold (`sums`), the rows
/// aren't their total, or the bound doesn't hold; null if none. `left` is
/// what lost folds and drops left, per namespace: the one charge the
/// bound doesn't cover. A VOPR rule.
pub fn rowsRule(store: *const @import("../contract/store.zig").Store, sums: *const Sums, left: *const Sums) ?[]const u8 {
    if (totalRule(store)) |broke| return broke;
    const read: ReadView = .{ .store = @constCast(store) };
    var it = sums.iterator();
    while (it.next()) |e| {
        var kb: [4]u8 = undefined;
        const row: u64 = if (read.get(RunsFam, nsKey(&kb, NamespaceId.of(e.key_ptr.*))) catch return "a runs-held row doesn't decode") |r| r.v.bytes else 0;
        if (row != e.value_ptr.*) return "a namespace's runs-held row isn't what its runs hold";
    }
    var rows = read.range(RunsFam, "");
    while (rows.next() catch return "a runs-held row doesn't decode") |item| {
        if (!sums.contains(std.mem.readInt(u32, item.key[0..4], .big))) return "a runs-held row for a namespace holding no runs";
    }
    return boundRule(store, left);
}

/// Why `T - sum(min(own, G)) <= C` doesn't hold, the charges lost folds
/// and drops left (`left`) taken off both; null if it does or nothing is
/// bound. A VOPR rule, for a share bound once and never re-bound.
pub fn boundRule(store: *const @import("../contract/store.zig").Store, left: *const Sums) ?[]const u8 {
    const read: ReadView = .{ .store = @constCast(store) };
    const l = limits(read) orelse return null;
    var total: u64 = 0;
    var floor_sum: u64 = 0;
    var rows = read.range(RunsFam, "");
    while (rows.next() catch return "a runs-held row doesn't decode") |item| {
        const own = item.value.v.bytes -| (left.get(std.mem.readInt(u32, item.key[0..4], .big)) orelse 0);
        total += own;
        floor_sum += @min(own, l.always);
    }
    if (total -| floor_sum > l.budget) return "runs hold past the shard's run budget beyond what every namespace may always hold";
    return null;
}

/// Why `TotalFam` isn't what `RunsFam`'s rows sum to: the total against the
/// namespace rows, a row at 0, or a move that went below 0 or past a
/// reserve. Null if none. A VOPR rule.
pub fn totalRule(store: *const @import("../contract/store.zig").Store) ?[]const u8 {
    if (store.share_drift != 0) return "a runs-held move went past zero or past its reserve";
    const read: ReadView = .{ .store = @constCast(store) };
    var sum: u64 = 0;
    var total: ?u64 = null;
    var it = read.range(RunsFam, "");
    while (it.next() catch return "a runs-held row doesn't decode") |item| {
        if (item.key.len != 4) return "a runs-held row under a key no namespace has";
        if (item.value.v.bytes == 0) return "a namespace's runs-held row holds 0";
        sum += item.value.v.bytes;
    }
    var totals = read.range(TotalFam, "");
    while (totals.next() catch return "a runs-total row doesn't decode") |item| {
        if (!std.mem.eql(u8, item.key, TOTAL_KEY)) return "a runs-total row under another key";
        total = item.value.v.bytes;
    }
    const t = total orelse return if (sum == 0) null else "runs held with no total row";
    if (t != sum) return "the runs-held total isn't its namespaces' sum";
    if (t == 0) return "a runs-held total row at 0";
    return null;
}

test "run share: a namespace is admitted within what it may always hold, or within its limit while the shard has room; the limit is an eighth of the budget, raised to the floor and held to the budget" {
    // A budget of 256 MiB: the limit is an eighth of it.
    const big: Limits = .{ .budget = 256 << 20, .limit = 32 << 20, .always = (256 << 20) / ns_table.CAPACITY };
    try std.testing.expect(judge(big, 0, 0, 1000, .call) == null);
    try std.testing.expectEqual(Over.Kind.own, judge(big, big.limit - 999, 0, 1000, .call).?.kind);
    try std.testing.expect(judge(big, big.limit - 1000, 0, 1000, .call) == null);
    // The shard full: refused past what it may always hold, admitted within.
    try std.testing.expectEqual(Over.Kind.full, judge(big, big.always, big.budget, 1, .call).?.kind);
    try std.testing.expect(judge(big, big.always - 1000, big.budget + 5000, 1000, .call) == null);
    // The limit, from a bound share: an eighth, the floor, the budget.
    const store_mod = @import("../contract/store.zig");
    var store = store_mod.Store.init(std.testing.allocator);
    defer store.deinit();
    const read: ReadView = .{ .store = &store };
    try settings.bindForTest(&store, (256 << 20) * 1000 / RUN_SHARE_PERMILLE);
    const l = limits(read).?;
    try std.testing.expectEqual(l.budget / LIMIT_PARTS, l.limit);
    try settings.bindForTest(&store, (16 << 20) * 1000 / RUN_SHARE_PERMILLE);
    try std.testing.expectEqual(FLOOR, limits(read).?.limit);
    try settings.bindForTest(&store, (2 << 20) * 1000 / RUN_SHARE_PERMILLE);
    const small = limits(read).?;
    try std.testing.expectEqual(small.budget, small.limit);
    try settings.bindForTest(&store, 1);
    try std.testing.expect(limits(read) == null);
}

test "run share: moves keep the total the namespaces' sum; one past zero saturates, counted; a true-up past the reserve charges it, counted" {
    const store_mod = @import("../contract/store.zig");
    var store = store_mod.Store.init(std.testing.allocator);
    defer store.deinit();
    const read: ReadView = .{ .store = &store };
    try moveForTest(&store, .of(100), 5000, 0);
    try moveForTest(&store, .of(101), 3000, 0);
    try std.testing.expectEqual(@as(u64, 8000), heldOf(read, .of(100)).total);
    try std.testing.expect(totalRule(&store) == null);
    try moveForTest(&store, .of(101), 0, 4000);
    try std.testing.expectEqual(@as(u64, 1), store.share_drift);
    try std.testing.expectEqual(@as(u64, 5000), heldOf(read, .of(100)).total);
    store.share_drift = 0;
    try std.testing.expect(totalRule(&store) == null);
}

/// `ns`'s row set to `bytes` in `store`, the total with it: a test's
/// other tenants.
pub fn setForTest(store: *@import("../contract/store.zig").Store, ns: NamespaceId, bytes: u64) !void {
    if (!@import("builtin").is_test) @compileError("setForTest is for tests");
    const was = heldOf(.{ .store = store }, ns).own;
    if (bytes > was) try moveForTest(store, ns, bytes - was, 0) else try moveForTest(store, ns, 0, was - bytes);
}

/// `ns`'s runs moved in `store` as an apply would.
fn moveForTest(store: *@import("../contract/store.zig").Store, ns: NamespaceId, add: u64, sub: u64) !void {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var keys = KeySet.init(arena.allocator());
    try addKeys(&keys, ns);
    var view = View.init(store, arena.allocator(), &keys);
    try move(&view, ns, add, sub);
    try view.commit();
}

/// A shard's run budget under test: starts judged and charged as the
/// machines do, a reserve at a time, on `store`'s rows.
const Fill = struct {
    store: @import("../contract/store.zig").Store,
    /// What fills it: calls, which may use the whole bound, unless it says.
    who: Asker = .call,
    /// Whether every start checks the bound, a walk of every namespace.
    each: bool = true,

    fn init(budget: u64) !Fill {
        var f: Fill = .{ .store = .init(std.testing.allocator) };
        try settings.bindForTest(&f.store, budget * 1000 / RUN_SHARE_PERMILLE + 1000);
        return f;
    }

    fn deinit(f: *Fill) void {
        f.store.deinit();
    }

    fn limitsOf(f: *Fill) Limits {
        return limits(.{ .store = &f.store }).?;
    }

    /// One start of reserve `r` in `ns`: admitted and charged, or refused.
    fn start(f: *Fill, ns: u32, r: u64) !?Over {
        if (preCheck(.{ .store = &f.store }, .of(ns), r, f.who)) |o| return o;
        try moveForTest(&f.store, .of(ns), r, 0);
        if (f.each) try f.holds();
        return null;
    }

    /// Starts in `ns` until one is refused, at most `most`: how many were
    /// admitted.
    fn fill(f: *Fill, ns: u32, r: u64, most: usize) !usize {
        for (0..most) |i| if (try f.start(ns, r) != null) return i;
        return most;
    }

    fn delete(f: *Fill, ns: u32, bytes: u64) !void {
        try moveForTest(&f.store, .of(ns), 0, bytes);
        try f.holds();
    }

    fn own(f: *Fill, ns: u32) u64 {
        return heldOf(.{ .store = &f.store }, .of(ns)).own;
    }

    fn total(f: *Fill) u64 {
        return heldOf(.{ .store = &f.store }, .default).total;
    }

    /// The bound, and what it leaves the shard's other data: runs hold at
    /// most twice their budget, which is a third of the share.
    fn holds(f: *Fill) !void {
        const left: Sums = .empty;
        if (boundRule(&f.store, &left)) |broke| {
            std.debug.print("{s}\n", .{broke});
            return error.TestUnexpectedResult;
        }
        try std.testing.expect(f.total() <= 2 * f.limitsOf().budget);
        try std.testing.expectEqual(@as(u64, 0), f.store.share_drift);
    }
};

test "run share fills: sixteen namespaces filling in turn, each to the budget over its place, then 390 light ones: each light one starts up to what it may always hold; runs never pass twice the budget, leaving the shard's other data its third" {
    var f = try Fill.init(256 << 20);
    defer f.deinit();
    const l = f.limitsOf();
    const r = l.always / 4;
    for (1..17) |i| {
        const want = l.budget / i;
        _ = try f.fill(@intCast(100 + i), r, want / r);
        try std.testing.expect(f.own(@intCast(100 + i)) <= l.limit);
    }
    // The first eight took the budget; the rest, what they may always hold
    // and what room the budget had left.
    try std.testing.expect(f.total() + r > l.budget);
    for (9..17) |i| try std.testing.expect(f.own(@intCast(100 + i)) <= l.always + r);
    for (0..390) |i| {
        const n = try f.fill(@intCast(1000 + i), r, 1000);
        try std.testing.expectEqual(@as(usize, l.always / r), n);
        try std.testing.expectEqual(Over.Kind.full, (try f.start(@intCast(1000 + i), r)).?.kind);
    }
}

test "run share fills: with the budget full a light namespace starts up to what it may always hold, and again after deleting its own; the heavy one is refused at its limit, not the budget" {
    var f = try Fill.init(64 << 20);
    defer f.deinit();
    const l = f.limitsOf();
    const r = l.always / 4;
    for (0..8) |i| _ = try f.fill(@intCast(100 + i), r * 64, 1 << 20);
    try std.testing.expectEqual(Over.Kind.own, (try f.start(100, r * 64)).?.kind);
    // Eight limits fall short of the budget by its rounding: a ninth takes
    // what is left.
    _ = try f.fill(99, r, 1 << 20);
    try std.testing.expect(f.total() + r > l.budget);
    try std.testing.expectEqual(@as(usize, 4), try f.fill(7, r, 100));
    try std.testing.expectEqual(Over.Kind.full, (try f.start(7, r)).?.kind);
    try f.delete(7, 2 * r);
    try std.testing.expectEqual(@as(usize, 2), try f.fill(7, r, 100));
}

test "run share fills: a budget below the floor is one namespace's whole limit; between the floor and eight floors, the floor is" {
    // Below the floor: the limit is the budget, which one namespace fills.
    var small = try Fill.init(FLOOR / 2);
    defer small.deinit();
    const s = small.limitsOf();
    try std.testing.expectEqual(s.budget, s.limit);
    const r = 4096;
    _ = try small.fill(1, r, 1 << 20);
    try std.testing.expect(small.own(1) <= s.budget and small.own(1) + r > s.budget);
    // Four floors: an eighth is half the floor; a namespace takes the floor.
    var mid = try Fill.init(4 * FLOOR);
    defer mid.deinit();
    const m = mid.limitsOf();
    try std.testing.expectEqual(FLOOR, m.limit);
    _ = try mid.fill(1, r, 1 << 20);
    try std.testing.expect(mid.own(1) > m.budget / LIMIT_PARTS);
    try std.testing.expect(mid.own(1) <= FLOOR and mid.own(1) + r > FLOOR);
}

test "run share fills: deletes and starts churning at the full budget never carry runs past the bound, and never take a light namespace's room" {
    var f = try Fill.init(64 << 20);
    defer f.deinit();
    const l = f.limitsOf();
    const r = l.always / 4;
    for (0..8) |i| _ = try f.fill(@intCast(100 + i), r * 16, 1 << 20);
    // A light namespace at half what it may always hold.
    try std.testing.expectEqual(@as(usize, 2), try f.fill(7, r, 2));
    const light = f.own(7);
    var prng = std.Random.DefaultPrng.init(42);
    const rand = prng.random();
    for (0..4000) |_| {
        const ns: u32 = 100 + rand.uintLessThan(u32, 8);
        if (rand.boolean() and f.own(ns) >= r * 16) try f.delete(ns, r * 16) else _ = try f.start(ns, r * 16);
        try std.testing.expect(f.total() <= l.budget + 8 * l.always + l.always);
    }
    // Its room untouched: it starts its other half, whatever the total.
    try std.testing.expectEqual(light, f.own(7));
    try std.testing.expect(try f.start(7, r) == null);
    try std.testing.expect(try f.start(7, r) == null);
}

test "run share fills: every namespace the shard may hold at what it may always hold, the budget full besides: runs hold twice the budget at most" {
    var f = try Fill.init(64 << 20);
    defer f.deinit();
    f.each = false;
    const l = f.limitsOf();
    const r = l.always / 2;
    for (0..8) |i| _ = try f.fill(@intCast(100 + i), r * 256, 1 << 20);
    _ = try f.fill(99, r, 1 << 20);
    for (0..ns_table.CAPACITY - 9) |i| try std.testing.expectEqual(@as(usize, 2), try f.fill(@intCast(10_000 + i), r, 10));
    try f.holds();
    try std.testing.expect(f.total() > l.budget + (ns_table.CAPACITY - 9) * l.always - l.always);
    try std.testing.expect(f.total() <= 2 * l.budget);
}

test "run share: roomFor is how many starts the rule admits in turn, in each lane and across both" {
    // Each case: the namespace's own bytes, other namespaces' bytes, and the
    // reserve. A namespace inside what it may always hold, one past it with
    // the budget's room, one whose limit binds before the budget, one the
    // budget binds, a reserve no lane fits, and the budget full.
    var f = try Fill.init(64 << 20);
    defer f.deinit();
    f.each = false;
    const l = f.limitsOf();
    const cases = [_][3]u64{
        .{ 0, 0, l.always / 3 },
        .{ l.always / 2, l.budget - l.limit, l.always / 3 },
        .{ l.limit - 5 * 1000, 0, 1000 },
        .{ l.always * 2, l.budget - 7 * 1000 - l.always * 2, 1000 },
        .{ 0, l.budget, l.always * 2 },
        // The budget full: only what it may always hold is left.
        .{ 0, l.budget, l.always / 3 },
    };
    for ([_]Asker{ .call, .start }) |who| for (cases, 0..) |c, k| {
        f.who = who;
        const ns: u32 = @intCast(200 + k);
        const other: u32 = @intCast(300 + k);
        // Each case on its own: the earlier ones' bytes taken off.
        var it = (ReadView{ .store = &f.store }).range(RunsFam, "");
        var held: std.ArrayList(struct { ns: u32, bytes: u64 }) = .empty;
        defer held.deinit(std.testing.allocator);
        while (try it.next()) |row| try held.append(std.testing.allocator, .{ .ns = std.mem.readInt(u32, row.key[0..4], .big), .bytes = row.value.v.bytes });
        for (held.items) |h| try moveForTest(&f.store, .of(h.ns), 0, h.bytes);
        if (c[0] > 0) try moveForTest(&f.store, .of(ns), c[0], 0);
        if (c[1] > 0) try moveForTest(&f.store, .of(other), c[1], 0);
        const room = roomFor(.{ .store = &f.store }, .of(ns), c[2], who).?;
        const n = try f.fill(ns, c[2], 1 << 20);
        std.testing.expectEqual(@as(usize, @intCast(room)), n) catch |err| {
            std.debug.print("{t} case {d}: roomFor {d}, admitted {d}\n", .{ who, k, room, n });
            return err;
        };
    };
}

test "run share: starts stop at three quarters of the namespace's limit and of the shard's budget, and calls go on to the whole of each" {
    const r = 4096;
    // One namespace: its own limit.
    var f = try Fill.init(64 << 20);
    defer f.deinit();
    f.each = false;
    const l = f.limitsOf();
    f.who = .start;
    _ = try f.fill(1, r, 1 << 20);
    try std.testing.expect(f.own(1) <= l.limit - l.limit / 4 and f.own(1) + r > l.limit - l.limit / 4);
    try std.testing.expectEqual(Over.Kind.own, (try f.start(1, r)).?.kind);
    f.who = .call;
    try std.testing.expect(try f.fill(1, r, 1 << 20) > 0);
    try std.testing.expect(f.own(1) <= l.limit and f.own(1) + r > l.limit);
    // Many: the shard's budget, each far from its own limit.
    var g = try Fill.init(64 << 20);
    defer g.deinit();
    g.each = false;
    g.who = .start;
    for (0..12) |i| _ = try g.fill(@intCast(100 + i), r, @intCast(l.budget / 12 / r));
    try std.testing.expect(g.total() <= l.budget - l.budget / 4 + 12 * l.always);
    try std.testing.expectEqual(Over.Kind.full, (try g.start(100, r)).?.kind);
    g.who = .call;
    try std.testing.expect(try g.start(100, r) == null);
    // What a namespace may always hold is never taken by the quarter kept.
    g.who = .start;
    try moveForTest(&g.store, .of(99), l.budget, 0);
    try std.testing.expect(try g.start(7, l.always) == null);
}

test "run share: a bound whose quarter can't hold any run keeps none, whatever the run's size; one that can keeps it" {
    const small: Limits = .{ .budget = 4 * LEAST_KEPT - 4, .limit = 4 * LEAST_KEPT - 4, .always = 0 };
    const large: Limits = .{ .budget = 4 * LEAST_KEPT, .limit = 4 * LEAST_KEPT, .always = 0 };
    // A start judged on an estimate, then on its real, smaller size, at
    // every fill: never let go on and then refused.
    for ([_]Limits{ small, large }) |l| {
        var own: u64 = 0;
        while (own <= l.limit) : (own += 512) for ([_]u64{ 1, 2_000, 4_000, LEAST_KEPT }) |real| for ([_]u64{ 0, 500, 5_000 }) |more| {
            if (judge(l, own, own, real + more, .start) == null) try std.testing.expect(judge(l, own, own, real, .start) == null);
        };
    }
    try std.testing.expect(judge(small, small.limit - 1_000, 0, 1_000, .start) == null);
    try std.testing.expectEqual(small.limit, startBound(small, .own));
    try std.testing.expectEqual(Over.Kind.own, judge(large, 3 * LEAST_KEPT - 999, 0, 1_000, .start).?.kind);
    try std.testing.expect(judge(large, 3 * LEAST_KEPT - 999, 0, 1_000, .call) == null);
    try std.testing.expectEqual(3 * LEAST_KEPT, startBound(large, .full));
}
