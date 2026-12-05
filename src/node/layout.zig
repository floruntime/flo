//! Which group owns a slot: the one owner view every routing path reads.
//!
//! A slot's owner is `slot mod groups` while the cluster's layout record is
//! absent, and it is absent until a slot first moves (FLO-173's record is
//! group 0's state, "absent means initial"). Routing reads the node's view,
//! built at boot from the shard count the data directory was made with;
//! apply never reads it (it lags differently on each replica) and takes the
//! group count from its own `Place` instead. Both come from the same boot
//! value, so they agree.

const std = @import("std");
const router_mod = @import("router.zig");
const stdx = @import("stdx");
const scan = @import("../source_scan.zig");
const Place = @import("../contract/view.zig").Place;

pub const SLOTS = router_mod.SLOTS;

/// The most groups a layout can hold: a group id is a `u16` here and in a
/// channel's `Place`, and a `u32` on the wire.
pub const MAX_GROUPS: u32 = std.math.maxInt(u16);

comptime {
    // Every slot can have a group of its own.
    std.debug.assert(SLOTS <= MAX_GROUPS);
}

/// The group that owns `slot` among `groups`. Not public: a caller passing
/// a count of its own would route by it, so each caller reaches it through
/// what holds the count (a layout, the router it built, apply's `Place`).
fn owner(groups: u16, slot: u32) u16 {
    return @intCast(slot % groups);
}

/// The group that owns `slot`, by apply's own `Place` (the guard holds this
/// to `contract/`). `place.count` is at least 1: apply checks it.
pub fn ownerIn(place: Place, slot: u32) u16 {
    return owner(place.count, slot);
}

/// The shard that owns `slot`, by a router's count: the router's own
/// `slotToShard`. A router is built only by a layout, so its count is the
/// layout's.
pub fn routerOwner(r: router_mod.Router, slot: u32) u16 {
    return owner(r.shard_count, slot);
}

/// The slot `group` owns in the block of `groups` slots that holds `near`:
/// for a test or the simulator that wants a slot of a given owner.
pub fn slotOwnedBy(groups: u16, near: u32, group: u16) u32 {
    return near - near % groups + group;
}

/// A node's layout as routing sees it. A shard builds its one instance at
/// boot (`init`), and everything that routes for it reads that instance,
/// so a layout that changes changes for all of them at once.
pub const Layout = struct {
    groups: u16,

    /// The shard's own, once, at boot. The guard below holds it to that.
    pub fn init(groups: u16) Layout {
        std.debug.assert(groups >= 1 and groups <= SLOTS);
        return .{ .groups = groups };
    }

    /// A layout for a test to route by. It doesn't compile outside a test
    /// build, so no running node routes by one.
    pub fn forTest(groups: u16) Layout {
        if (!@import("builtin").is_test) @compileError("Layout.forTest is for tests; a node routes by its shard's layout");
        return init(groups);
    }

    pub fn groupOfSlot(self: Layout, slot: u32) u16 {
        return owner(self.groups, slot);
    }

    /// The router for shard `local` on a node with this layout: the only
    /// place one is built outside tests of the router itself.
    pub fn router(self: Layout, local: u16) router_mod.Router {
        return router_mod.Router.init(self.groups, local);
    }
};

test "layout: a slot's owner is its slot mod the group count, for every slot, the same as the router's" {
    for ([_]u16{ 1, 2, 3, 8, 12, 16, 4096 }) |g| {
        const l = Layout.forTest(g);
        const r = l.router(0);
        var s: u32 = 0;
        while (s < SLOTS) : (s += 1) {
            try std.testing.expectEqual(@as(u16, @intCast(s % g)), l.groupOfSlot(s));
            try std.testing.expectEqual(l.groupOfSlot(s), r.slotToShard(s));
        }
    }
}

// Every path that routes by slot must read the owner from the shard's one
// layout, or slots can't move: a caller that builds its own layout or
// router, or takes a slot or hash modulo a count, keeps the initial layout
// after a move. Runs from the repo root (the unit step's cwd).
test "layout: only the shard builds a layout, nothing builds a router, nothing routes by a modulo" {
    const roots = [_][]const u8{ "src", "tests", "bench" };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var stack: std.ArrayList([]const u8) = .empty;
    for (roots) |r| try stack.append(a, r);
    var seen: usize = 0;
    var inits: usize = 0;
    var i: usize = 0;
    while (i < stack.items.len) : (i += 1) {
        const dir_path = stack.items[i];
        var dir = try stdx.fs.openDir(dir_path, .{ .iterate = true });
        defer stdx.fs.closeDir(dir);
        var it = dir.iterate();
        while (try it.next(stdx.io.instance())) |entry| {
            const path = try std.fs.path.join(a, &.{ dir_path, entry.name });
            if (entry.kind == .directory) {
                try stack.append(a, path);
                continue;
            }
            if (!std.mem.endsWith(u8, entry.name, ".zig")) continue;
            seen += 1;
            const text = try stdx.fs.readFileAlloc(a, path, 64 << 20);
            if (try routesAroundLayout(a, path, text, &inits)) |why| {
                std.debug.print("{s} routes around the shard's layout: {s}\n", .{ path, why });
                return error.RoutesAroundLayout;
            }
        }
    }
    // The walk saw the tree, not an empty directory, and the shard's one
    // layout is built where it should be.
    try std.testing.expect(seen > 100);
    try std.testing.expectEqual(@as(usize, 1), inits);
}

/// Why `text` (the file at `path`) routes around the shard's layout, or
/// null. Counts its `Layout.init(` calls into `inits`.
fn routesAroundLayout(a: std.mem.Allocator, path: []const u8, text: []const u8, inits: *usize) !?[]const u8 {
    const is_layout = std.mem.eql(u8, path, "src/node/layout.zig");
    const is_router = std.mem.eql(u8, path, "src/node/router.zig");
    // Tests included: a test that builds the boot layout tests nothing
    // the shard does.
    const all = try scan.blankLiterals(a, try scan.withoutComments(a, text));
    const n = scan.count(all, "Layout.init(");
    if (n > 0) {
        if (!std.mem.eql(u8, path, "src/node/shard.zig")) return "Layout.init( outside the shard; a test takes Layout.forTest(";
        inits.* += n;
    }
    // The owner rule itself.
    if (is_layout) return null;
    const code = try scan.blankLiterals(a, try scan.codeOf(a, text));
    if (is_router) {
        if (modulo(code, true)) |line| return try std.fmt.allocPrint(a, "{s} -- the router takes nothing modulo but SLOTS", .{line});
        return null;
    }
    if (scan.wordIndex(all, "Router.init(") != null) return "Router.init(; take the router from the layout";
    if (std.mem.indexOf(u8, all, ".local_shard_id") != null) return "a Router built field by field";
    if (builtLayout(a, all)) |why| return why;
    // Apply's owner is by its `Place`, in `contract/` only: elsewhere a
    // `Place` of any count would route by it. Tests may compare against it.
    if (!std.mem.startsWith(u8, path, "src/contract/") and scan.wordIndex(code, "ownerIn") != null) return "ownerIn outside contract/; routing takes the owner from the shard's layout";
    if (scan.wordIndex(all, "routerOwner") != null) return "routerOwner outside the router; take the router from the layout";
    if (modulo(code, false)) |line| return try std.fmt.allocPrint(a, "{s} -- a modulo by a count name; if this isn't routing (a ring buffer, say), rename the operand, else take the owner from the shard's layout", .{line});
    return null;
}

/// Why `all` builds a layout other than through `init`, or null: a
/// `Layout{` literal, `.groups =` in a file that names `Layout`, or an
/// anonymous literal stored straight into a `layout` field.
fn builtLayout(a: std.mem.Allocator, all: []const u8) ?[]const u8 {
    if (std.mem.indexOf(u8, all, "Layout{") != null) return "a Layout literal; the shard's comes from Layout.init, a test's from Layout.forTest";
    const tight = withoutSpace(a, all) catch return "out of memory";
    if (scan.wordIndex(all, "Layout") != null and std.mem.indexOf(u8, tight, ".groups=") != null) return ".groups = in a file that names Layout; a layout comes from Layout.init";
    if (std.mem.indexOf(u8, tight, "layout=.{") != null or std.mem.indexOf(u8, tight, "layout=&.{") != null) return "an anonymous literal stored as a layout";
    return null;
}

fn withoutSpace(a: std.mem.Allocator, text: []const u8) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    for (text) |c| if (!std.ascii.isWhitespace(c)) try out.append(a, c);
    return out.items;
}

/// The count names a slot or hash taken modulo is checked against outside
/// the router: the names the tree's routing code has used for a group
/// count, or for a slice with one entry per group (read through `.len`).
/// A count under another name passes; see the guard's tests.
const count_names = [_][]const u8{ "shard_count", "peer_shard_count", "shards", "groups", "count", "n", "g", "G", "mailboxes", "peers" };

/// A modulo in `code` that routes by slot: `%`, `%=`, `@mod` or `@rem` by
/// one of `count_names`, read as the last name inside the operand, so a
/// cast or parenthesis around the count doesn't hide it. In the router
/// only `% SLOTS` (a hash to its slot) is allowed. The acceptor's
/// round-robin spreads connections; it doesn't route by slot.
fn modulo(code: []const u8, is_router: bool) ?[]const u8 {
    var i: usize = 0;
    while (i < code.len) : (i += 1) {
        var rhs: []const u8 = undefined;
        if (code[i] == '%') {
            // `+%`, `-%`, `*%` (and `+%=`) wrap; they aren't a modulo.
            if (i > 0 and (code[i - 1] == '+' or code[i - 1] == '-' or code[i - 1] == '*')) continue;
            var r = i + 1;
            if (r < code.len and code[r] == '=') r += 1;
            rhs = operandAfter(code, r);
        } else if (std.mem.startsWith(u8, code[i..], "@mod(") or std.mem.startsWith(u8, code[i..], "@rem(")) {
            // The second argument at the call's own depth: either may be a
            // call itself.
            var depth: usize = 0;
            var comma: ?usize = null;
            var close: ?usize = null;
            var j = i + 5;
            while (j < code.len and close == null) : (j += 1) switch (code[j]) {
                '(', '[' => depth += 1,
                ')', ']' => if (depth == 0) {
                    close = j;
                } else {
                    depth -= 1;
                },
                ',' => if (depth == 0 and comma == null) {
                    comma = j;
                },
                else => {},
            };
            const c = comma orelse continue;
            rhs = std.mem.trim(u8, code[c + 1 .. close orelse continue], " ");
        } else continue;
        const line = scan.lineAround(code, i);
        if (std.mem.indexOf(u8, line, "rr_counter % self.shard_count") != null) continue;
        if (std.mem.eql(u8, lastName(rhs), "SLOTS")) continue;
        if (is_router) return line;
        for (count_names) |c| if (std.mem.eql(u8, lastName(rhs), c)) return line;
    }
    return null;
}

/// The operand starting at `at`, after spaces: a parenthesized or builtin
/// call's whole argument list (`(n)`, `@as(u32, n)`), else a name chain
/// with any call or index on it.
fn operandAfter(code: []const u8, at: usize) []const u8 {
    var start = at;
    while (start < code.len and code[start] == ' ') start += 1;
    var end = start;
    if (end < code.len and code[end] == '@') end += 1;
    while (end < code.len) {
        if (scan.isIdent(code[end]) or code[end] == '.') {
            end += 1;
        } else if (code[end] == '(' or code[end] == '[') {
            end = closing(code, end) orelse return code[start..code.len];
        } else break;
    }
    return code[start..end];
}

/// Just past the bracket that closes the one at `open`, or null.
fn closing(code: []const u8, open: usize) ?usize {
    var depth: usize = 0;
    var i = open;
    while (i < code.len) : (i += 1) switch (code[i]) {
        '(', '[' => depth += 1,
        ')', ']' => {
            depth -= 1;
            if (depth == 0) return i + 1;
        },
        else => {},
    };
    return null;
}

/// The last name inside an operand: `count` of `place.count`, of
/// `@as(u32, place.count)` and of `(count)`. A slice's length is named by
/// its slice: `shards` of `self.shards.len`.
fn lastName(operand: []const u8) []const u8 {
    var end = operand.len;
    while (end > 0 and !scan.isIdent(operand[end - 1])) end -= 1;
    var start = end;
    while (start > 0 and scan.isIdent(operand[start - 1])) start -= 1;
    if (std.mem.eql(u8, operand[start..end], "len") and start > 0 and operand[start - 1] == '.') return lastName(operand[0 .. start - 1]);
    return operand[start..end];
}

test "layout: the routing scan catches each way around the layout and passes what isn't routing" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var inits: usize = 0;
    const caught = [_][]const u8{
        "const o = @mod(slot, count);\n",
        "const o = @mod(router.slot(routeNsKey(id(ns), key)), self.peer_shard_count);\n",
        "const o = @rem(m.slot, place.count);\n",
        "const o = slot % n;\n",
        "const o = h % r.shard_count;\n",
        "const o: u16 = @intCast(s.slot % place.count);\n",
        "const o = hashKey(k) % groups;\n",
        "x %= self.shard_count;\n",
        "const r: Router = .{ .shard_count = 4, .local_shard_id = 0 };\n",
        "const r = Router.init(4, 0);\n",
        "const l = Layout.init(4);\n",
        "const o = slot % @as(u32, self.peer_shard_count);\n",
        "const o = slot % (n);\n",
        "const o = @mod(slot, @as(u32, count));\n",
        "const o = @rem(slot, @intCast(place.count));\n",
        "const l = Layout{ .groups = n };\n",
        "const l: Layout = .{ .groups = n };\n",
        "fn l(n: u16) Layout {\n    return .{ .groups = n };\n}\n",
        "h.layout = &.{ .groups = n };\n",
        "const o = layout.ownerIn(.{ .group = 0, .count = n }, slot);\n",
        "const f = layout.ownerIn;\n",
        "const o = layout.routerOwner(r, slot);\n",
        "const o = slot % self.shards.len;\n",
        "const o = slot % self.mailboxes.len;\n",
        "const o = x % cfg.shards.len;\n",
        "const o: u16 = @intCast(slot % peers.len);\n",
    };
    for (caught) |c| try std.testing.expect(try routesAroundLayout(a, "src/x.zig", c, &inits) != null);
    const passed = [_][]const u8{
        "const s = hash % SLOTS;\n",
        "const t = self.rr_counter % self.shard_count;\n",
        "i +%= 1; const w = a *% b;\n",
        "const at = (head + len) % QUEUE_CAPACITY;\n",
        "log(\"100% of n\", .{});\n",
        "// slot % n\n",
        "test \"t\" {\n    const l = Layout.forTest(4);\n    _ = l;\n}\n",
        "const at = (head + 1) % @as(u32, QUEUE_CAPACITY);\n",
        "self.groups = 3;\n",
        "const at = (head + 1) % self.items.len;\n",
    };
    for (passed) |c| try std.testing.expect(try routesAroundLayout(a, "src/x.zig", c, &inits) == null);
    // A test in tests/ may build a layout to route by; the boot one only
    // the shard.
    try std.testing.expect(try routesAroundLayout(a, "tests/e2e/x.zig", "const l = Layout.forTest(4);\n", &inits) == null);
    try std.testing.expect(try routesAroundLayout(a, "tests/e2e/x.zig", "const l = Layout.init(4);\n", &inits) != null);
    // Apply takes its owner by its Place.
    try std.testing.expect(try routesAroundLayout(a, "src/contract/x.zig", "return node_layout.ownerIn(place, slot);\n", &inits) == null);
    // The router takes nothing modulo but SLOTS.
    try std.testing.expect(try routesAroundLayout(a, "src/node/router.zig", "return @intCast(s % self.shard_count);\n", &inits) != null);
    try std.testing.expect(try routesAroundLayout(a, "src/node/router.zig", "return @intCast(hash % SLOTS);\n", &inits) == null);
    try std.testing.expectEqual(@as(usize, 0), inits);
}

// Pinned from the routing before any of it read this file: a change to the
// owner rule, the slot hash or a namespace's place in it moves where every
// key lives, and with data on disk that loses it.
test "layout: the owner table and where keys land are unchanged" {
    const tables = [_]struct { u16, u32 }{
        .{ 1, 0xd8f49994 },  .{ 2, 0xf0753649 },  .{ 3, 0x26ae57c1 },    .{ 8, 0xac8a294a },
        .{ 12, 0x9778af1b }, .{ 16, 0x808747b4 }, .{ 4096, 0x7e7df227 },
    };
    for (tables) |t| {
        var crc = std.hash.Crc32.init();
        var s: u32 = 0;
        while (s < SLOTS) : (s += 1) {
            var b: [2]u8 = undefined;
            std.mem.writeInt(u16, &b, owner(t[0], s), .big);
            crc.update(&b);
        }
        try std.testing.expectEqual(t[1], crc.final());
    }
    const NsId = router_mod.NamespaceId;
    const keys = [_]struct { u32, []const u8, u16 }{
        .{ 1, "user:1", 4 }, .{ 1, "order-17", 1 },       .{ 1, "{tag}a", 2 },
        .{ 2, "user:1", 2 }, .{ 7, "stream/events", 11 }, .{ 300, "k", 9 },
    };
    const l = Layout.forTest(12);
    for (keys) |k| try std.testing.expectEqual(k[2], l.groupOfSlot(router_mod.slot(router_mod.routeNsKey(NsId.of(k[0]), k[1]))));
}
