//! Who starts a run next in a namespace whose sources have more to start than
//! its start rate admits. Each namespace has one line of its stream triggers
//! and schedules, first in, first out: the first that can start takes a turn
//! and goes to the back while it has more. Its runs' children go before them,
//! since a parent waits for its child to end, but while one waits for them,
//! one start in four is a schedule's and one in sixteen a trigger's
//! (`share`).
//!
//! Leader memory only: the line says who goes next, never whether a start is
//! admitted (`start_rate.decide`), and a new leader begins it again.

const std = @import("std");
const Allocator = std.mem.Allocator;

pub const Kind = enum { trigger, schedule };

const KINDS = std.enums.values(Kind);

/// While children wait, one start in this many is `kind`'s, all of that kind
/// together, when one of them can take it. A trigger's events wait, so few:
/// more, and runs that call many children would begin faster than they end.
/// A schedule's slot is lost once the next is due, and each asks for one
/// start a slot at most.
pub fn share(kind: Kind) u32 {
    return switch (kind) {
        .trigger => 16,
        .schedule => 4,
    };
}

/// A trigger's or schedule's place in its namespace's line.
pub const Source = struct {
    link: std.DoublyLinkedList.Node = .{},
    /// Its place among its own kind.
    kin: std.DoublyLinkedList.Node = .{},
    kind: Kind,
    /// The number its state holds too: one removed or defined again has no
    /// state, or another number, and its place is dropped when met.
    id: u64,
    /// Its workflow's key, owned.
    key: []const u8,
    /// Not tried again in this pass.
    passed: u64 = 0,
    /// The last pass its turn came in with no page to start from.
    pageless: u64 = 0,

    fn of(node: ?*std.DoublyLinkedList.Node) ?*Source {
        return @fieldParentPtr("link", node orelse return null);
    }

    fn ofKin(node: ?*std.DoublyLinkedList.Node) ?*Source {
        return @fieldParentPtr("kin", node orelse return null);
    }

    pub fn after(s: *Source) ?*Source {
        return of(s.link.next);
    }
};

/// A read of a stream another shard owns, in flight: one at a time for each
/// owner, so a shard that doesn't answer holds back only its own streams.
pub const Ask = struct { owner: u16, id: u64, sent_ms: i64 };

/// Entries proposed for a namespace, through the log's `index`: how many,
/// and the bytes they take of its runs' limit and of its history quota.
pub const Flight = struct { index: u64 = 0, entries: u64 = 0, runs: u64 = 0, history: u64 = 0 };

pub const Line = struct {
    sources: std.DoublyLinkedList = .{},
    /// The same, each kind's own: one owed a start is found without a walk
    /// past the other's.
    kin: std.EnumArray(Kind, std.DoublyLinkedList) = .initFill(.{}),
    len: usize = 0,
    /// The next source this pass tries: those before it can't start now.
    next: ?*Source = null,
    next_kin: std.EnumArray(Kind, ?*Source) = .initFill(null),
    /// Starts of any others since each kind's last. Kept from one pass to
    /// the next.
    since: std.EnumArray(Kind, u32) = .initFill(0),
    asks: std.ArrayListUnmanaged(Ask) = .empty,

    /// The namespace's parent records hold some, as last looked.
    children: bool = false,
    /// Where the look for its next child to start stopped; that child's own
    /// key when one is `child_ready`.
    child_at: std.ArrayListUnmanaged(u8) = .empty,
    child_ready: bool = false,

    /// Until when the start rate holds it, when something waits.
    wait_ms: ?i64 = null,

    /// Its starts proposed and maybe not applied, the older batch and the one
    /// being added to: what they take of its bounds, which the figures
    /// committed don't show yet. A batch goes once all of it applied, so a
    /// steady stream of starts counts at most one batch too long.
    flying: [2]Flight = .{ .{}, .{} },

    // A pass's own.
    /// The next source to ask a page for.
    ask_next: ?*Source = null,
    /// The pages its triggers keep or have asked for, once counted.
    pages: ?usize = null,
    /// Those of them that came, counted with them.
    kept: usize = 0,
    /// Parent records this pass may still look at for it.
    looks: usize = 0,
    /// Nothing more of it starts in this pass.
    done: bool = false,
    /// Its history's lane is full, as this pass last looked.
    lane_full: bool = false,
    /// The longest workflow name in line whose start its bounds could ever
    /// admit: every source is held to room for that one, so short names
    /// don't take each space that frees.
    longest: usize = 0,
    /// The most of its namespace's run limit one of those starts needs.
    largest: u64 = 0,

    pub fn deinit(l: *Line, a: Allocator) void {
        while (Source.of(l.sources.first)) |s| l.leave(a, s);
        l.asks.deinit(a);
        l.child_at.deinit(a);
    }

    /// `key`'s source at the back, under `id`.
    pub fn join(l: *Line, a: Allocator, kind: Kind, id: u64, key: []const u8) error{OutOfMemory}!void {
        const s = try a.create(Source);
        errdefer a.destroy(s);
        s.* = .{ .kind = kind, .id = id, .key = try a.dupe(u8, key) };
        l.sources.append(&s.link);
        l.kin.getPtr(kind).append(&s.kin);
        l.len += 1;
    }

    pub fn first(l: *const Line) ?*Source {
        return Source.of(l.sources.first);
    }

    pub fn find(l: *const Line, id: u64) ?*Source {
        var s = l.first();
        while (s) |v| : (s = v.after()) if (v.id == id) return v;
        return null;
    }

    /// A pass begins at the front, the log applied through `applied`.
    pub fn begin(l: *Line, applied: u64) void {
        l.next = l.first();
        for (KINDS) |k| l.next_kin.set(k, Source.ofKin(l.kin.get(k).first));
        l.wait_ms = null;
        l.done = false;
        l.lane_full = false;
        if (applied < l.flying[0].index) return;
        l.flying = .{ l.flying[1], .{} };
        if (applied >= l.flying[0].index) l.flying[0] = .{};
    }

    /// Entries proposed for it, the last at `index`.
    pub fn flew(l: *Line, f: Flight) void {
        const n = &l.flying[1];
        n.* = .{ .index = f.index, .entries = n.entries +| f.entries, .runs = n.runs +| f.runs, .history = n.history +| f.history };
    }

    /// What its starts in flight take, together.
    pub fn inFlight(l: *const Line) Flight {
        const a = l.flying[0];
        const b = l.flying[1];
        return .{ .index = @max(a.index, b.index), .entries = a.entries +| b.entries, .runs = a.runs +| b.runs, .history = a.history +| b.history };
    }

    /// It starts nothing until something it waits for passes: its pages may
    /// go to a namespace that can start.
    pub fn cantStart(l: *const Line) bool {
        return l.wait_ms != null or l.lane_full;
    }

    /// The next source to try in `pass`, of `kind` if one is given.
    pub fn peek(l: *Line, pass: u64, kind: ?Kind) ?*Source {
        if (kind) |k| {
            const next = l.next_kin.getPtr(k);
            while (next.*) |s| : (next.* = Source.ofKin(s.kin.next)) if (s.passed != pass) return s;
        } else while (l.next) |s| : (l.next = s.after()) if (s.passed != pass) return s;
        return null;
    }

    /// To the back, tried again in this pass once the others were.
    pub fn toBack(l: *Line, s: *Source) void {
        l.unlink(s);
        l.sources.append(&s.link);
        l.kin.getPtr(s.kind).append(&s.kin);
        if (l.next == null) l.next = s;
        const next = l.next_kin.getPtr(s.kind);
        if (next.* == null) next.* = s;
    }

    fn unlink(l: *Line, s: *Source) void {
        if (l.next == s) l.next = s.after();
        const next = l.next_kin.getPtr(s.kind);
        if (next.* == s) next.* = Source.ofKin(s.kin.next);
        l.sources.remove(&s.link);
        l.kin.getPtr(s.kind).remove(&s.kin);
    }

    /// Out of the line, and its ask forgotten.
    pub fn leave(l: *Line, a: Allocator, s: *Source) void {
        l.unlink(s);
        l.forgetAsk(s.id);
        l.len -= 1;
        a.free(s.key);
        a.destroy(s);
    }

    /// The ask in flight to `owner`, unless it was sent `deadline_ms` ago.
    pub fn askOf(l: *Line, owner: u16, now_ms: i64, deadline_ms: i64) ?Ask {
        for (l.asks.items, 0..) |q, i| if (q.owner == owner) {
            if (now_ms - q.sent_ms < deadline_ms) return q;
            _ = l.asks.swapRemove(i);
            return null;
        };
        return null;
    }

    pub fn forgetAsk(l: *Line, id: u64) void {
        for (l.asks.items, 0..) |q, i| if (q.id == id) {
            _ = l.asks.swapRemove(i);
            return;
        };
    }

    /// How many starts one turn makes, with room for `room`: an even part of
    /// it among those waiting. While a child waits, one, for the others.
    pub fn turn(room: usize, waiting: usize) usize {
        return @max(1, room / @max(waiting, 1));
    }

    /// A start of `kind`'s, or of a child's if null.
    pub fn started(l: *Line, kind: ?Kind) void {
        for (KINDS) |k| l.since.set(k, if (kind == k) 0 else l.since.get(k) +| 1);
    }

    /// The others have had theirs: the next start is `kind`'s, if one waits
    /// and can take it.
    pub fn owed(l: *const Line, kind: Kind) bool {
        return l.kin.get(kind).first != null and l.since.get(kind) >= share(kind) - 1;
    }

    /// How many children may start before a trigger or schedule is owed one.
    /// One owed already couldn't take it, and holds none of them back.
    pub fn untilOwed(l: *const Line) usize {
        var n: usize = std.math.maxInt(usize);
        for (KINDS) |k| if (l.kin.get(k).first != null and !l.owed(k)) {
            n = @min(n, share(k) - 1 - l.since.get(k));
        };
        return n;
    }

    /// Nothing waits here, no child may, and all it started has applied: the
    /// line can go. Gone sooner, the next would count from none.
    pub fn idle(l: *const Line, applied: u64) bool {
        return l.len == 0 and !l.children and applied >= l.inFlight().index;
    }
};

const testing = std.testing;

fn order(l: *Line, buf: []u8) []const u8 {
    var n: usize = 0;
    var s = l.first();
    while (s) |v| : (s = v.after()) {
        buf[n] = v.key[0];
        n += 1;
    }
    return buf[0..n];
}

test "start line: the first that can start goes, then waits behind the others; one that can't keeps its place" {
    const a = testing.allocator;
    var l: Line = .{};
    defer l.deinit(a);
    for ("abcd", 1..) |c, id| try l.join(a, .trigger, id, &.{c});
    var buf: [8]u8 = undefined;
    l.begin(0);
    // a can't start; b does and has more; c's turn next.
    l.peek(1, null).?.passed = 1;
    l.toBack(l.peek(1, null).?);
    try testing.expectEqual(@as(u8, 'c'), l.peek(1, null).?.key[0]);
    try testing.expectEqualStrings("acdb", order(&l, &buf));
    l.toBack(l.peek(1, null).?);
    l.toBack(l.peek(1, null).?);
    // Round to b again, in the same pass; a isn't asked again.
    try testing.expectEqual(@as(u8, 'b'), l.peek(1, null).?.key[0]);
    try testing.expectEqualStrings("abcd", order(&l, &buf));
    // The next pass begins at the front.
    l.begin(0);
    try testing.expectEqual(@as(u8, 'a'), l.peek(2, null).?.key[0]);
}

test "start line: the last in line going to the back is tried again; one put off to the next pass isn't" {
    const a = testing.allocator;
    var l: Line = .{};
    defer l.deinit(a);
    try l.join(a, .schedule, 1, "a");
    l.begin(0);
    l.toBack(l.peek(1, null).?);
    const s = l.peek(1, null).?;
    s.passed = 1;
    l.toBack(s);
    try testing.expect(l.peek(1, null) == null);
    l.begin(0);
    try testing.expect(l.peek(2, null) == s);
    // Gone while next: the pass goes on past it.
    try l.join(a, .schedule, 2, "b");
    l.leave(a, s);
    try testing.expectEqual(@as(u64, 2), l.peek(2, null).?.id);
    try testing.expectEqual(@as(usize, 1), l.len);
    try testing.expect(l.find(1) == null);
}

test "start line: one of a kind is found past the other kind, and both lists keep their order" {
    const a = testing.allocator;
    var l: Line = .{};
    defer l.deinit(a);
    for ("abcde", 1..) |c, id| try l.join(a, if (c == 'c' or c == 'e') .schedule else .trigger, id, &.{c});
    var buf: [8]u8 = undefined;
    l.begin(0);
    try testing.expectEqual(@as(u8, 'c'), l.peek(1, .schedule).?.key[0]);
    // c goes to the back; e can't start; then c again, and no other.
    l.toBack(l.peek(1, .schedule).?);
    l.peek(1, .schedule).?.passed = 1;
    try testing.expectEqualStrings("abdec", order(&l, &buf));
    try testing.expectEqual(@as(u8, 'c'), l.peek(1, .schedule).?.key[0]);
    l.peek(1, .schedule).?.passed = 1;
    try testing.expect(l.peek(1, .schedule) == null);
    // Neither is tried again as the whole line's next.
    for ("abd") |c| {
        try testing.expectEqual(c, l.peek(1, null).?.key[0]);
        l.peek(1, null).?.passed = 1;
    }
    try testing.expect(l.peek(1, null) == null and l.peek(1, .trigger) == null);
    l.begin(0);
    l.leave(a, l.peek(2, .schedule).?);
    try testing.expectEqual(@as(u8, 'c'), l.peek(2, .schedule).?.key[0]);
    try testing.expectEqualStrings("abdc", order(&l, &buf));
}

test "start line: a kind is owed its share only while one waits, and one that can't take it holds no child back" {
    const a = testing.allocator;
    var l: Line = .{};
    defer l.deinit(a);
    for (0..20) |_| l.started(null);
    try testing.expect(!l.owed(.schedule) and !l.owed(.trigger));
    try testing.expectEqual(@as(usize, std.math.maxInt(usize)), l.untilOwed());
    try l.join(a, .schedule, 1, "s");
    try testing.expect(l.owed(.schedule) and !l.owed(.trigger));
    try testing.expectEqual(@as(usize, std.math.maxInt(usize)), l.untilOwed());
    l.started(.schedule);
    try testing.expectEqual(@as(usize, 3), l.untilOwed());
    for (0..2) |_| l.started(null);
    try testing.expect(!l.owed(.schedule));
    try testing.expectEqual(@as(usize, 1), l.untilOwed());
    l.started(null);
    try testing.expect(l.owed(.schedule));
    // The count stops at its top. Still one start, not one for each missed.
    l.since.set(.schedule, std.math.maxInt(u32));
    l.started(null);
    try testing.expect(l.owed(.schedule));
    l.started(.schedule);
    try testing.expect(!l.owed(.schedule));
}

test "start line: one ask at a time to an owner, until its answer, its source's leaving or its deadline" {
    const a = testing.allocator;
    var l: Line = .{};
    defer l.deinit(a);
    try l.join(a, .trigger, 1, "a");
    try l.asks.append(a, .{ .owner = 3, .id = 1, .sent_ms = 100 });
    try testing.expect(l.askOf(3, 200, 5_000) != null);
    try testing.expect(l.askOf(4, 200, 5_000) == null);
    try testing.expect(l.askOf(3, 5_100, 5_000) == null);
    try testing.expectEqual(@as(usize, 0), l.asks.items.len);
    try l.asks.append(a, .{ .owner = 3, .id = 1, .sent_ms = 100 });
    l.leave(a, l.first().?);
    try testing.expectEqual(@as(usize, 0), l.asks.items.len);
}

test "start line: a turn is an even part of the room, and never none" {
    try testing.expectEqual(@as(usize, 25), Line.turn(100, 4));
    try testing.expectEqual(@as(usize, 1), Line.turn(3, 4));
    try testing.expectEqual(@as(usize, 7), Line.turn(7, 1));
}

test "start line: what its starts in flight take counts until they apply, and one batch too long at most; the line stays until then" {
    var l: Line = .{};
    l.flew(.{ .index = 7, .entries = 1, .runs = 100, .history = 10 });
    l.begin(6);
    l.flew(.{ .index = 9, .entries = 1, .runs = 50, .history = 5 });
    l.begin(6);
    try testing.expectEqual(Flight{ .index = 9, .entries = 2, .runs = 150, .history = 15 }, l.inFlight());
    // The first applied: the second alone counts, though more come.
    l.begin(7);
    try testing.expectEqual(@as(u64, 50), l.inFlight().runs);
    l.flew(.{ .index = 12, .entries = 1, .runs = 1, .history = 1 });
    l.begin(9);
    try testing.expectEqual(@as(u64, 1), l.inFlight().runs);
    try testing.expect(!l.idle(11));
    try testing.expect(l.idle(12));
    l.begin(12);
    try testing.expectEqual(Flight{}, l.inFlight());
}
