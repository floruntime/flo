//! A table keyed by text a client chose, with a keyed hash: where a name
//! lands mustn't be known outside. Each table draws a key of its own, which
//! is never logged, sent or stored. The order of its entries is that of
//! adding and removing, and a table built again may have another: no answer
//! and no applied state may follow it.

const std = @import("std");

pub fn TextMap(comptime V: type) type {
    return std.ArrayHashMapUnmanaged([]const u8, V, Context, true);
}

pub const Context = struct {
    key: [16]u8,

    const SipHash = std.crypto.auth.siphash.SipHash64(1, 3);

    pub fn random() Context {
        var c: Context = undefined;
        @import("stdx").io.instance().random(&c.key);
        return c;
    }

    pub fn hash(c: Context, text: []const u8) u32 {
        return @truncate(SipHash.toInt(text, &c.key));
    }

    pub fn eql(_: Context, a: []const u8, b: []const u8, _: usize) bool {
        return std.mem.eql(u8, a, b);
    }
};

test "text map: two tables hash the same text apart" {
    const a: Context = .random();
    const b: Context = .random();
    // Any one may collide by chance; eight don't.
    var same: usize = 0;
    for ([_][]const u8{ "a", "b", "c", "d", "e", "f", "g", "h" }) |k| {
        if (a.hash(k) == b.hash(k)) same += 1;
    }
    try std.testing.expect(same < 8);
}
