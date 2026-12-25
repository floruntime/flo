//! How many refusals a client connection may be answered before its requests
//! wait: a token a refusal, `CAP` at most, `RATE` more a second. A refusal
//! can cost the node as much as a request that runs, and a client that sends
//! it again at once would otherwise be held back by nothing.
//!
//! It goes into debt: answers come back for requests already running, some
//! from other shards, after it is empty.

const std = @import("std");

pub const CAP = 64;
/// A second; so a thousandth of a token is gained `RATE` times a millisecond.
pub const RATE = 64;
/// A new connection has fewer, so reconnecting gains a client little.
pub const START = 8;

const ONE = 1000;

pub const Bucket = struct {
    /// Thousandths of a token, so that no refill is rounded away.
    milli: i64,
    /// No default: from 0 the first refill would credit all the time the
    /// host has been up, and every new connection would start full.
    refilled_ms: u64,

    /// A connection's, opened at `now`.
    pub fn starting(now: u64) Bucket {
        return .{ .milli = START * ONE, .refilled_ms = now };
    }

    pub fn refill(b: *Bucket, now: u64) void {
        const gained = (now -| b.refilled_ms) *| RATE;
        b.milli = @min(CAP * ONE, b.milli +| (std.math.cast(i64, gained) orelse CAP * ONE));
        b.refilled_ms = @max(b.refilled_ms, now);
    }

    /// One refusal. Refilled first: what it gained before can't pay for it
    /// past the cap.
    pub fn take(b: *Bucket, now: u64) void {
        b.takeMany(now, 1);
    }

    /// One refusal that cost the node as much as `n`.
    pub fn takeMany(b: *Bucket, now: u64, n: u32) void {
        b.refill(now);
        b.milli -|= @as(i64, n) * ONE;
    }

    /// Whether another refusal is covered: a whole token.
    pub fn covered(b: *const Bucket) bool {
        return b.milli >= ONE;
    }

    pub fn full(b: *const Bucket) bool {
        return b.milli >= CAP * ONE;
    }

    /// How long from the last refill until it covers one, rounded up: a
    /// wait a fraction short would find it still empty and wait again.
    pub fn coveredInMs(b: *const Bucket) u64 {
        if (b.covered()) return 0;
        return std.math.divCeil(u64, @intCast(ONE - b.milli), RATE) catch unreachable;
    }

    pub fn forgive(b: *Bucket) void {
        b.milli = @max(b.milli, ONE);
    }
};

test "refusal bucket: a new one covers 8, a full one 64, and it gains 64 a second" {
    var b: Bucket = .starting(100);
    for (0..START) |_| {
        try std.testing.expect(b.covered());
        b.take(100);
    }
    try std.testing.expect(!b.covered());
    b.refill(100 + 1000);
    try std.testing.expect(b.full());
    b.refill(1_000_000);
    for (0..CAP) |_| {
        try std.testing.expect(b.covered());
        b.take(1_000_000);
    }
    try std.testing.expect(!b.covered());
    // Long idle first, then a burst: what it gained idle is capped.
    b.take(9_000_000);
    try std.testing.expectEqual(@as(i64, (CAP - 1) * ONE), b.milli);
}

test "refusal bucket: whatever it owes, it covers one at the time it says and not a millisecond before" {
    for (0..2049) |owed| {
        const from: Bucket = .{ .milli = -@as(i64, @intCast(owed)) * ONE, .refilled_ms = 5 };
        const in = from.coveredInMs();
        var b = from;
        b.refill(5 + in - 1);
        try std.testing.expect(!b.covered());
        b.refill(5 + in);
        try std.testing.expect(b.covered());
    }
}

test "refusal bucket: refilled a millisecond at a time it gains what one refill gives" {
    var b: Bucket = .{ .milli = 0, .refilled_ms = 0 };
    for (1..501) |now| b.refill(now);
    try std.testing.expectEqual(@as(i64, 32 * ONE), b.milli);
}
