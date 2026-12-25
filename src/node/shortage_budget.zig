//! How many refusals for want of room a shard answers its clients before
//! those it refuses wait their turn: `CAP` at once, `PER_MS` more a
//! millisecond. A client told to retry may do so at once, and answering a
//! crowd of them would leave the shard no time for what does have room.
//!
//! It bounds the shard's time, not a client's behaviour: nothing is held
//! against a connection for being refused this way.

const std = @import("std");

pub const CAP = 512;
/// Thousandths of a token, so `CAP` every 10 ms.
const PER_MS = CAP * ONE / 10;
/// Answers from other shards are charged though it is spent. Never owed more
/// than half a second's worth, so the line can't stand still for longer.
pub const FLOOR = -25_600;

const ONE = 1000;

pub const Budget = struct {
    milli: i64 = CAP * ONE,
    refilled_ms: u64 = 0,

    pub fn refill(b: *Budget, now: u64) void {
        const gained = std.math.cast(i64, (now -| b.refilled_ms) *| PER_MS) orelse CAP * ONE;
        b.milli = @min(CAP * ONE, b.milli +| gained);
        b.refilled_ms = @max(b.refilled_ms, now);
    }

    pub fn take(b: *Budget, now: u64, n: u32) void {
        b.refill(now);
        b.milli = @max(FLOOR * ONE, b.milli - @as(i64, n) * ONE);
    }

    /// Whether another refusal is covered.
    pub fn covers(b: *const Budget) bool {
        return b.milli >= ONE;
    }

    /// How long from the last refill until it covers one, rounded up.
    pub fn coversInMs(b: *const Budget) u64 {
        if (b.covers()) return 0;
        return std.math.divCeil(u64, @intCast(ONE - b.milli), PER_MS) catch unreachable;
    }
};

test "shortage budget: 512 at once, 512 more in 10 ms, and never more than 512 saved" {
    var b: Budget = .{};
    b.refill(1_000_000);
    for (0..CAP) |_| {
        try std.testing.expect(b.covers());
        b.take(1_000_000, 1);
    }
    try std.testing.expect(!b.covers());
    b.refill(1_000_010);
    try std.testing.expectEqual(@as(i64, CAP * ONE), b.milli);
    b.refill(9_000_000);
    try std.testing.expectEqual(@as(i64, CAP * ONE), b.milli);
}

test "shortage budget: charged past its floor it owes half a second, and covers one when it says" {
    var b: Budget = .{ .refilled_ms = 5 };
    b.take(5, 1_000_000);
    try std.testing.expectEqual(@as(i64, FLOOR * ONE), b.milli);
    const in = b.coversInMs();
    try std.testing.expectEqual(@as(u64, 501), in);
    var before = b;
    before.refill(5 + in - 1);
    try std.testing.expect(!before.covers());
    b.refill(5 + in);
    try std.testing.expect(b.covers());
}
