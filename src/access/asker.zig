//! Who asked for a request, as the shard its client is on judged the key it
//! came with. It travels with the request to every shard and node that runs
//! part of it, beside the address its answer goes to (`ReplyTo`): a
//! connection may send its key later than the request, so what the request
//! came with can't be read off the connection again.

const std = @import("std");

pub const Asker = struct {
    is: Is,
    /// The build of the key table that judged it (`table.Stamp.build_seq`),
    /// 0 with none. Counts this node's own builds: another node can't
    /// compare it.
    seen: u64 = 0,
    /// What that shard said of the request itself.
    home: Home = .unjudged,

    pub const Is = union(enum) {
        /// Sent no key, or one that isn't accepted.
        nobody,
        /// On the node's admin socket, which goes by who may open it.
        admin,
        /// The node itself: no client asked.
        system,
        /// Sent the key of this id, which couldn't be judged just then. It
        /// may be a good one, so this is not `nobody`.
        unsettled: u64,
        known: Known,
    };

    pub const Known = struct { principal: u64, key: u64 };

    pub const Home = enum { unjudged, yes, no };

    pub const nobody: Asker = .{ .is = .nobody };
    pub const admin: Asker = .{ .is = .admin };
    pub const system: Asker = .{ .is = .system };

    /// Whether `b` is the same client as `a`, by its principal: one may use
    /// several keys. Null while either isn't settled.
    pub fn sameClient(a: Asker, b: Asker) ?bool {
        if (a.is == .unsettled or b.is == .unsettled) return null;
        return switch (a.is) {
            .known => |k| b.is == .known and b.is.known.principal == k.principal,
            else => std.meta.activeTag(a.is) == std.meta.activeTag(b.is),
        };
    }

    /// Its size beside a request sent to another shard or node; a multiple
    /// of 8, so what follows keeps its alignment.
    pub const SIZE = 32;

    pub fn toBytes(a: Asker) [SIZE]u8 {
        var out: [SIZE]u8 = @splat(0);
        out[1] = @backingInt(a.home);
        const x: u64, const y: u64 = switch (a.is) {
            .nobody, .admin, .system => .{ 0, 0 },
            .unsettled => |id| .{ 0, id },
            .known => |k| .{ k.principal, k.key },
        };
        out[0] = switch (a.is) {
            .nobody => 0,
            .admin => 1,
            .system => 2,
            .unsettled => 3,
            .known => 4,
        };
        std.mem.writeInt(u64, out[8..16], x, .little);
        std.mem.writeInt(u64, out[16..24], y, .little);
        std.mem.writeInt(u64, out[24..32], a.seen, .little);
        return out;
    }

    /// Null for bytes `toBytes` doesn't write.
    pub fn of(bytes: *const [SIZE]u8) ?Asker {
        const x = std.mem.readInt(u64, bytes[8..16], .little);
        const y = std.mem.readInt(u64, bytes[16..24], .little);
        const a: Asker = .{
            .is = switch (bytes[0]) {
                0 => .nobody,
                1 => .admin,
                2 => .system,
                3 => .{ .unsettled = y },
                4 => .{ .known = .{ .principal = x, .key = y } },
                else => return null,
            },
            .seen = std.mem.readInt(u64, bytes[24..32], .little),
            .home = switch (bytes[1]) {
                0 => .unjudged,
                1 => .yes,
                2 => .no,
                else => return null,
            },
        };
        return if (std.mem.eql(u8, &a.toBytes(), bytes)) a else null;
    }
};

const testing = std.testing;
const one_of_each = [_]Asker{ .nobody, .admin, .system, .{ .is = .{ .unsettled = 7 }, .seen = 2 }, .{ .is = .{ .known = .{ .principal = 3, .key = 7 } }, .seen = 9, .home = .yes } };

test "asker: every kind comes back from its bytes as it went, and other bytes are none" {
    comptime std.debug.assert(@typeInfo(Asker.Is).@"union".field_names.len == one_of_each.len);
    for (one_of_each) |a| for ([_]Asker.Home{ .unjudged, .yes, .no }) |home| {
        var b = a;
        b.home = home;
        try testing.expectEqual(b, Asker.of(&b.toBytes()).?);
    };
    for ([_]struct { usize, u8 }{ .{ 0, 5 }, .{ 1, 3 }, .{ 2, 1 }, .{ 8, 1 } }) |bad| {
        var bytes = Asker.nobody.toBytes();
        bytes[bad[0]] = bad[1];
        try testing.expectEqual(@as(?Asker, null), Asker.of(&bytes));
    }
}

test "asker: one client is the same by its principal, whichever of its keys it used, and nothing is said of an unsettled one" {
    for (one_of_each, 0..) |a, i| for (one_of_each, 0..) |b, k| {
        const want: ?bool = if (a.is == .unsettled or b.is == .unsettled) null else i == k;
        try testing.expectEqual(want, a.sameClient(b));
    };
    const first: Asker = .{ .is = .{ .known = .{ .principal = 3, .key = 7 } }, .seen = 1 };
    try testing.expectEqual(@as(?bool, true), first.sameClient(.{ .is = .{ .known = .{ .principal = 3, .key = 8 } }, .seen = 2 }));
    try testing.expectEqual(@as(?bool, false), first.sameClient(.{ .is = .{ .known = .{ .principal = 4, .key = 7 } }, .seen = 1 }));
}
