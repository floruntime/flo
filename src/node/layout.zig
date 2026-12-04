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

pub const SLOTS = router_mod.SLOTS;

/// The most groups a layout can hold: a group id is a `u16` here and in a
/// channel's `Place`, and a `u32` on the wire.
pub const MAX_GROUPS: u32 = std.math.maxInt(u16);

comptime {
    // Every slot can have a group of its own.
    std.debug.assert(SLOTS <= MAX_GROUPS);
}

/// The group that owns `slot` among `groups`. `groups` is at least 1:
/// every caller holds a count checked at boot (`Layout.init`) or a
/// `Place` whose count apply has checked.
pub fn owner(groups: u16, slot: u32) u16 {
    return @intCast(slot % groups);
}

/// A node's layout as routing sees it.
pub const Layout = struct {
    groups: u16,

    pub fn init(groups: u16) Layout {
        std.debug.assert(groups >= 1 and groups <= SLOTS);
        return .{ .groups = groups };
    }

    pub fn ownerOf(self: Layout, slot: u32) u16 {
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
        const l = Layout.init(g);
        const r = l.router(0);
        var s: u32 = 0;
        while (s < SLOTS) : (s += 1) {
            try std.testing.expectEqual(@as(u16, @intCast(s % g)), l.ownerOf(s));
            try std.testing.expectEqual(l.ownerOf(s), r.slotToShard(s));
        }
    }
}

// Every path that routes by slot must read the owner from here, or slots
// can't move: a caller that builds its own router or takes a count modulo
// keeps the initial layout after a move. Runs from the repo root (the unit
// step's cwd). The acceptor's round-robin spreads connections, it doesn't
// route by slot.
test "layout: nothing outside the layout view builds a router or routes by slot mod a count" {
    const roots = [_][]const u8{ "src", "tests", "bench" };
    const own = [_][]const u8{ "src/node/layout.zig", "src/node/router.zig" };
    const banned = [_][]const u8{ "Router.init(", "% shard_count", "% self.shard_count", "% self.peer_shard_count", "%shard_count" };
    const allowed_lines = [_][]const u8{"rr_counter % self.shard_count"};
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var stack: std.ArrayList([]const u8) = .empty;
    for (roots) |r| try stack.append(a, r);
    var seen: usize = 0;
    var i: usize = 0;
    while (i < stack.items.len) : (i += 1) {
        const dir_path = stack.items[i];
        var dir = try stdx.fs.openDir(dir_path, .{ .iterate = true });
        defer stdx.fs.closeDir(dir);
        var it = dir.iterate();
        files: while (try it.next(stdx.io.instance())) |entry| {
            const path = try std.fs.path.join(a, &.{ dir_path, entry.name });
            if (entry.kind == .directory) {
                try stack.append(a, path);
                continue;
            }
            if (!std.mem.endsWith(u8, entry.name, ".zig")) continue;
            for (own) |o| if (std.mem.eql(u8, path, o)) continue :files;
            const text = try stdx.fs.readFileAlloc(a, path, 64 << 20);
            seen += 1;
            var lines = std.mem.splitScalar(u8, text, '\n');
            var n: usize = 0;
            lines: while (lines.next()) |line| {
                n += 1;
                for (allowed_lines) |ok| if (std.mem.indexOf(u8, line, ok) != null) continue :lines;
                for (banned) |b| if (wordAt(line, b)) {
                    std.debug.print("{s}:{d} routes around the layout view ({s})\n", .{ path, n, b });
                    return error.RoutesAroundLayout;
                };
            }
        }
    }
    // The walk saw the tree, not an empty directory.
    try std.testing.expect(seen > 100);
}

/// Whether `word` is in `line` with no identifier character just before it.
fn wordAt(line: []const u8, word: []const u8) bool {
    var from: usize = 0;
    while (std.mem.indexOfPos(u8, line, from, word)) |at| : (from = at + 1) {
        if (at == 0) return true;
        const c = line[at - 1];
        if (!std.ascii.isAlphanumeric(c) and c != '_') return true;
    }
    return false;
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
    const l = Layout.init(12);
    for (keys) |k| try std.testing.expectEqual(k[2], l.ownerOf(router_mod.slot(router_mod.routeNsKey(NsId.of(k[0]), k[1]))));
}
