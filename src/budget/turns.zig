//! Whose turn it is, where many items of many namespaces share one thing:
//! a tick's budget, or the room for pages from other shards.
//!
//! The namespace that has waited longest goes first, then its item that
//! has. So how many items a namespace has never lengthens another's wait:
//! of N namespaces that can use a turn, each has one within N turns.
//!
//! One counter only rises, and a turn takes its next number. A namespace
//! keeps one number for each kind of turn: with a single one, an item busy
//! with one kind makes its namespace look just served, and its items
//! waiting for the other kind go behind everybody's.
//!
//! Only the numbers and the order are here. The caller keeps its items and
//! each one's number, says when a turn is over, and hands in only those
//! that could use one now. For each turn it calls exactly one of `itemTook`
//! and `turnTook`, and keeps the answer as the item's number. Leader-local:
//! nothing here is in the log.
//!
//! A caller that gets this wrong upsets only the order, so a namespace that
//! isn't here is said and never stops the server.

const std = @import("std");
const Allocator = std.mem.Allocator;
const NamespaceId = @import("../namespace/table.zig").Id;
const log = std.log.scoped(.turns);

/// One of the caller's items, for one call.
pub const Item = struct {
    ns: NamespaceId,
    /// What `joined`, `itemTook` or `turnTook` last gave it.
    num: u64,
    /// The caller's own index for it.
    at: u32,

    // `rounds` keeps its working state here, so it allocates nothing.
    ns_num: u64 = 0,
    cursor: u32 = 0,
    end: u32 = 0,
    link: u32 = 0,

    fn before(_: void, a: Item, b: Item) bool {
        if (a.ns_num != b.ns_num) return a.ns_num < b.ns_num;
        // Only namespaces that aren't here share a number: each one's items
        // stay together.
        if (a.ns != b.ns) return a.ns.int() < b.ns.int();
        return a.num < b.num;
    }
};

/// `Kind` is an enum of the kinds of turn.
pub fn Turns(comptime Kind: type) type {
    return struct {
        const Self = @This();

        const Record = struct {
            last: std.EnumArray(Kind, u64),
            items: u32,
        };

        /// The last number given.
        count: u64 = 0,
        /// The namespaces with an item.
        records: std.AutoHashMapUnmanaged(NamespaceId, Record) = .empty,
        /// A caller's mistake was said: once, as it could make one a turn.
        missing_said: bool = false,

        pub fn deinit(t: *Self, gpa: Allocator) void {
            t.records.deinit(gpa);
            t.* = undefined;
        }

        /// Every item is gone, as when the lead is lost. The count goes on,
        /// so a number a caller kept from before never looks new.
        pub fn clear(t: *Self) void {
            t.records.clearRetainingCapacity();
        }

        /// A new item's number: the newest, as its namespace's is if this is
        /// its first. A namespace with others keeps its own, so adding items
        /// gains it nothing and costs it nothing. An item that replaces
        /// another joins before that one leaves: a namespace's only one would
        /// lose its place otherwise. If the caller then can't keep the new one,
        /// it calls `left` for it. On an error nothing has joined.
        pub fn joined(t: *Self, gpa: Allocator, ns: NamespaceId) Allocator.Error!u64 {
            const r = try t.records.getOrPut(gpa, ns);
            t.count += 1;
            if (!r.found_existing) r.value_ptr.* = .{ .last = .initFill(t.count), .items = 0 };
            r.value_ptr.items += 1;
            return t.count;
        }

        /// An item is gone. Its namespace's numbers stay while it has others.
        pub fn left(t: *Self, ns: NamespaceId) void {
            const r = t.records.getPtr(ns) orelse return t.missing(ns);
            r.items -= 1;
            if (r.items == 0) _ = t.records.remove(ns);
        }

        /// The new number of an item that was served outside its namespace's
        /// turn, which its namespace doesn't pay for.
        pub fn itemTook(t: *Self) u64 {
            t.count += 1;
            return t.count;
        }

        /// The new number of an item that had its namespace's turn: one that
        /// used any of what they share, whether or not anything came of it.
        pub fn turnTook(t: *Self, ns: NamespaceId, kind: Kind) u64 {
            t.count += 1;
            if (t.records.getPtr(ns)) |r| r.last.set(kind, t.count) else t.missing(ns);
            return t.count;
        }

        /// A namespace's number for a kind of turn; one that isn't here
        /// goes last.
        fn lastOf(t: *const Self, ns: NamespaceId, kind: Kind) u64 {
            return if (t.records.getPtr(ns)) |r| r.last.get(kind) else std.math.maxInt(u64);
        }

        fn missing(t: *Self, ns: NamespaceId) void {
            if (t.missing_said) return;
            t.missing_said = true;
            log.warn("turns: namespace {d} has no item in line; the order may be off", .{ns.int()});
        }

        /// The item whose turn is next, by the caller's index.
        pub fn lowest(t: *const Self, kind: Kind, items: []Item) ?u32 {
            var best: ?usize = null;
            for (items, 0..) |*item, i| {
                item.ns_num = t.lastOf(item.ns, kind);
                if (best == null or Item.before({}, item.*, items[best.?])) best = i;
            }
            return if (best) |i| items[i].at else null;
        }

        /// Every one of `items` once, in the order `lowest` would give them
        /// if each were taken out and those that took a turn had it counted.
        /// One sort for them all. Reorders `items`, which it uses until done.
        pub fn rounds(t: *const Self, kind: Kind, items: []Item) Rounds {
            for (items) |*item| item.ns_num = t.lastOf(item.ns, kind);
            std.mem.sortUnstable(Item, items, {}, Item.before);
            // Each namespace's first item holds where the namespace is, and
            // links to the next one's; the last links to the first.
            var first: u32 = 0;
            for (items, 0..) |item, i| {
                if (item.ns != items[first].ns) {
                    items[first].link = @intCast(i);
                    first = @intCast(i);
                }
                items[i].cursor = @intCast(i);
                items[first].end = @intCast(i + 1);
            }
            if (items.len > 0) items[first].link = 0;
            return .{ .items = items, .prev = first, .group = 0, .unseen = items.len };
        }
    };
}

/// One pass over the items: one that takes a turn from each namespace, then
/// another from each.
pub const Rounds = struct {
    items: []Item,
    /// The first items of the namespace before this one, and of this one.
    prev: u32,
    group: u32,
    unseen: usize,

    /// The next item, by the caller's index. Unless `took` is called for it,
    /// it was passed over, and its namespace's next comes after it: one with
    /// nothing to do would use up its namespace's place in the round, and
    /// a busy one behind it could wait for good.
    pub fn next(r: *Rounds) ?u32 {
        if (r.unseen == 0) return null;
        r.unseen -= 1;
        // One used up is unlinked, so later rounds don't look at it again:
        // that saves time and changes nothing in the order.
        while (r.items[r.group].cursor == r.items[r.group].end) {
            r.group = r.items[r.group].link;
            r.items[r.prev].link = r.group;
        }
        const first = &r.items[r.group];
        defer first.cursor += 1;
        return r.items[first.cursor].at;
    }

    /// The item `next` last gave has had its turn: another namespace's now.
    pub fn took(r: *Rounds) void {
        if (r.items.len == 0) return;
        r.prev = r.group;
        r.group = r.items[r.group].link;
    }
};

const testing = std.testing;
const TestKind = enum { local, page };
const TestTurns = Turns(TestKind);

/// A caller with its items, as the tests below need one.
const TestCaller = struct {
    t: TestTurns = .{},
    ns: std.ArrayListUnmanaged(NamespaceId) = .empty,
    num: std.ArrayListUnmanaged(u64) = .empty,
    buf: [2048]Item = undefined,

    fn deinit(c: *TestCaller) void {
        c.t.deinit(testing.allocator);
        c.ns.deinit(testing.allocator);
        c.num.deinit(testing.allocator);
    }

    fn add(c: *TestCaller, ns: u32) !u32 {
        try c.num.append(testing.allocator, try c.t.joined(testing.allocator, .of(ns)));
        try c.ns.append(testing.allocator, .of(ns));
        return @intCast(c.ns.items.len - 1);
    }

    fn list(c: *TestCaller, which: []const u32) []Item {
        for (which, c.buf[0..which.len]) |at, *item| item.* = .{ .ns = c.ns.items[at], .num = c.num.items[at], .at = at };
        return c.buf[0..which.len];
    }

    fn next(c: *TestCaller, kind: TestKind, which: []const u32) ?u32 {
        return c.t.lowest(kind, c.list(which));
    }

    fn turn(c: *TestCaller, kind: TestKind, at: u32) void {
        c.num.items[at] = c.t.turnTook(c.ns.items[at], kind);
    }
};

test "turns: another namespace's thousand items never lengthen a wait" {
    var c: TestCaller = .{};
    defer c.deinit();
    var all: [1002]u32 = undefined;
    for (all[0..1000]) |*at| at.* = try c.add(16);
    all[1000] = try c.add(17);
    all[1001] = try c.add(17);
    var last: [1002]usize = @splat(0);
    for (1..5001) |turn| {
        const at = c.next(.local, &all).?;
        // Two namespaces, two items in the second: every fourth turn.
        if (at >= 1000) try testing.expect(turn - last[at] <= 4);
        last[at] = turn;
        c.turn(.local, at);
    }
    // And the thousand share the other half in turn.
    for (last[0..1000]) |at| try testing.expect(5000 - at <= 2000);
    try testing.expect(5000 - last[1000] <= 4 and 5000 - last[1001] <= 4);
}

test "turns: one kind of turn doesn't put a namespace back for the other" {
    var c: TestCaller = .{};
    defer c.deinit();
    const v = try c.add(16);
    const w = try c.add(17);
    c.turn(.page, w);
    for (0..10) |_| c.turn(.local, v);
    try testing.expectEqual(v, c.next(.page, &.{ v, w }).?);
    try testing.expectEqual(w, c.next(.local, &.{ v, w }).?);
}

test "turns: a new item takes the newest number, and its namespace keeps its own" {
    var c: TestCaller = .{};
    defer c.deinit();
    const v = try c.add(16);
    const w = try c.add(17);
    // One is added before every turn: the older one still has its turn, and
    // so does its namespace.
    var many: std.ArrayListUnmanaged(u32) = .empty;
    defer many.deinit(testing.allocator);
    try many.appendSlice(testing.allocator, &.{ v, w });
    try many.append(testing.allocator, try c.add(16));
    try testing.expectEqual(v, c.next(.local, many.items).?);
    c.turn(.local, v);
    try many.append(testing.allocator, try c.add(16));
    try testing.expectEqual(w, c.next(.local, many.items).?);
    c.turn(.local, w);
    try many.append(testing.allocator, try c.add(16));
    // The first of the three added, not the newest.
    try testing.expectEqual(@as(u32, 2), c.next(.local, many.items).?);
}

test "turns: a namespace's number outlives the item that was served" {
    var c: TestCaller = .{};
    defer c.deinit();
    const a = try c.add(16);
    const b = try c.add(16);
    const w = try c.add(17);
    c.turn(.local, w);
    c.turn(.local, b);
    // The one just served goes: its namespace is still the last served.
    c.t.left(.of(16));
    try testing.expectEqual(w, c.next(.local, &.{ a, w }).?);
    // Its only one is replaced, the new one first: the number stays.
    c.turn(.local, w);
    const d = try c.add(16);
    c.t.left(.of(16));
    try testing.expectEqual(d, c.next(.local, &.{ d, w }).?);
    // Its last goes and another comes: a new namespace, at the end.
    c.t.left(.of(16));
    try testing.expectEqual(@as(u32, 1), c.t.records.count());
    const e = try c.add(16);
    try testing.expectEqual(w, c.next(.local, &.{ e, w }).?);
}

test "turns: an item served out of turn doesn't cost its namespace one" {
    var c: TestCaller = .{};
    defer c.deinit();
    const v = try c.add(16);
    const w = try c.add(17);
    c.turn(.page, w);
    // Again and again let go early while another is next.
    for (0..3) |_| c.num.items[v] = c.t.itemTook();
    try testing.expectEqual(v, c.next(.page, &.{ v, w }).?);
}

test "turns: rounds gives one of each namespace, and passes over within one" {
    var c: TestCaller = .{};
    defer c.deinit();
    var all: [6]u32 = undefined;
    for (&all, [_]u32{ 16, 16, 16, 17, 18, 18 }) |*at, ns| at.* = try c.add(ns);
    var r = c.t.rounds(.local, c.list(&all));
    for ([_]u32{ 0, 3, 4, 1, 5, 2 }) |want| {
        try testing.expectEqual(want, r.next().?);
        r.took();
    }
    try testing.expectEqual(null, r.next());
    // The first two take nothing: the third has the namespace's place.
    r = c.t.rounds(.local, c.list(&all));
    for ([_]u32{ 0, 1, 2, 3, 4, 5 }, [_]bool{ false, false, true, true, true, true }) |want, took| {
        try testing.expectEqual(want, r.next().?);
        if (took) r.took();
    }
    try testing.expectEqual(null, r.next());
    r = c.t.rounds(.local, &.{});
    r.took();
    try testing.expectEqual(null, r.next());
    r.took();
    try testing.expectEqual(null, c.t.lowest(.local, &.{}));
}

test "turns: items with nothing to do don't keep their namespace's busy one waiting" {
    var c: TestCaller = .{};
    defer c.deinit();
    // Twenty idle ones, looked at every pass, older than the busy one; each
    // pass has room for one turn, which another namespace can always use.
    var all: [22]u32 = undefined;
    for (all[0..21]) |*at| at.* = try c.add(16);
    all[21] = try c.add(17);
    var served: [2]usize = .{ 0, 0 };
    for (0..100) |_| {
        var r = c.t.rounds(.local, c.list(&all));
        while (r.next()) |at| {
            if (at < 20) continue;
            c.turn(.local, at);
            r.took();
            served[at - 20] += 1;
            break;
        }
    }
    try testing.expectEqual([2]usize{ 50, 50 }, served);
}

test "turns: rounds is the order lowest gives, one at a time" {
    var prng = std.Random.DefaultPrng.init(1);
    const rand = prng.random();
    for (0..300) |_| {
        var c: TestCaller = .{};
        defer c.deinit();
        const n = rand.intRangeAtMost(u32, 1, 40);
        const spaces = rand.intRangeAtMost(u32, 1, 8);
        for (0..n) |_| _ = try c.add(16 + rand.uintLessThan(u32, spaces));
        for (0..60) |_| {
            const at = rand.uintLessThan(u32, n);
            if (rand.boolean()) c.turn(rand.enumValue(TestKind), at) else c.num.items[at] = c.t.itemTook();
        }
        var rest: std.ArrayListUnmanaged(u32) = .empty;
        defer rest.deinit(testing.allocator);
        for (0..n) |at| if (rand.uintLessThan(u8, 4) != 0) try rest.append(testing.allocator, @intCast(at));
        var own: [40]Item = undefined;
        const items = own[0..rest.items.len];
        @memcpy(items, c.list(rest.items));
        var r = c.t.rounds(.page, items);
        while (c.next(.page, rest.items)) |want| {
            try testing.expectEqual(want, r.next().?);
            _ = rest.swapRemove(std.mem.indexOfScalar(u32, rest.items, want).?);
            if (rand.boolean()) {
                c.turn(.page, want);
                r.took();
            }
        }
        try testing.expectEqual(null, r.next());
    }
}

test "turns: out of memory, nothing joins; cleared, no number comes back" {
    var t: TestTurns = .{};
    defer t.deinit(testing.allocator);
    try testing.expectError(error.OutOfMemory, t.joined(testing.failing_allocator, .of(16)));
    try testing.expectEqual(@as(u32, 0), t.records.count());
    const first = try t.joined(testing.allocator, .of(16));
    t.clear();
    try testing.expectEqual(@as(u32, 0), t.records.count());
    try testing.expect(try t.joined(testing.allocator, .of(16)) > first);
}

test "turns: cleared under a caller that goes on, nothing stops and its items go last" {
    testing.log_level = .err;
    defer testing.log_level = .warn;
    var c: TestCaller = .{};
    defer c.deinit();
    const v = try c.add(16);
    c.turn(.local, v);
    const before = c.num.items[v];
    c.t.clear();
    c.t.left(.of(16));
    c.turn(.local, v);
    try testing.expect(c.num.items[v] > before);
    try testing.expectEqual(@as(u32, 0), c.t.records.count());
    // Alone it still has its turn; beside one that joined, it goes last.
    try testing.expectEqual(v, c.next(.local, &.{v}).?);
    const w = try c.add(17);
    c.turn(.local, w);
    try testing.expectEqual(w, c.next(.local, &.{ v, w }).?);
    var r = c.t.rounds(.local, c.list(&.{ v, w }));
    for ([_]u32{ w, v }) |want| {
        try testing.expectEqual(want, r.next().?);
        r.took();
    }
    try testing.expectEqual(null, r.next());
}

test "turns: items of namespaces that aren't here each come once, a namespace's together" {
    var c: TestCaller = .{};
    defer c.deinit();
    var gone: [4]u32 = undefined;
    // Added in turn, so by their numbers alone the two would be mixed.
    for (&gone, [_]u32{ 16, 17, 16, 17 }) |*at, ns| at.* = try c.add(ns);
    c.t.clear();
    const w = try c.add(18);
    var r = c.t.rounds(.local, c.list(&.{ gone[0], gone[1], gone[2], gone[3], w }));
    for ([_]u32{ w, 0, 1, 2, 3 }) |want| {
        try testing.expectEqual(want, r.next().?);
        r.took();
    }
    try testing.expectEqual(null, r.next());
    // None takes a turn: one namespace's, then the other's.
    r = c.t.rounds(.local, c.list(&gone));
    for ([_]u32{ 0, 2, 1, 3 }) |want| try testing.expectEqual(want, r.next().?);
    try testing.expectEqual(null, r.next());
}
