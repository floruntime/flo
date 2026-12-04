//! A workflow run's pace: how often its leader takes its next pass (a lap).
//!
//! Each run holds a bucket of laps, logged with its step counters
//! (`progress.zig`) and read only by its leader's decision; apply stores the
//! bytes and never reads them, so pacing can't make replicas differ. A lap
//! spends one; the bucket refills at the run's rate, up to `CAP`. A pass
//! that finds it empty is deferred, unlogged, until its next lap is due.
//!
//! A run paced for two minutes with no logged second off ends failed: the
//! time is counted from the logged gaps between its paced laps, not from
//! the clock, so a step of the clock can neither fire it nor put it off.
//!
//! A child run starts from its parent's bucket (`Seed`, carried by the call),
//! so recursing doesn't refill it. The seed carries no stamp: no leader reads
//! another node's clock.

const std = @import("std");

/// Laps a second a run takes when its definition sets no `lap_rate`.
pub const DEFAULT_RATE: u32 = 64;
/// The least a definition's `lap_rate` or a server's `max_lap_rate` may be.
pub const MIN_RATE: u32 = 16;
/// The most a definition's `lap_rate` or a server's `max_lap_rate` may be.
pub const MAX_RATE: u32 = 65_535;
/// The default `max_lap_rate`.
pub const DEFAULT_MAX_RATE: u32 = 256;

/// A lap, and the bucket's room, in thousandths of a lap.
pub const LAP: u32 = 1000;
pub const CAP: u32 = @import("progress.zig").LAP_CAP_MILLI;

/// Paced time that ends a run. Short in the fault binary, for its e2e.
pub const SPIN_MS: u32 = if (@import("build_options").test_faults) 2_000 else 120_000;
/// Unpaced time that ends a paced stretch.
pub const IDLE_MS: u32 = 1_000;
/// What a caller keeps of a child's paced time the first time it catches a
/// spinner: short of the window, so it can handle the failure. A caller
/// already at it takes the child's whole, and a retry loop ends after about
/// this much more paced time.
pub const GRACE_MS: u32 = if (@import("build_options").test_faults) 200 else 10_000;
pub const ADOPT_CAP_MS: u32 = SPIN_MS -| GRACE_MS;

/// The pace a run's step counters log.
pub const Bucket = struct {
    tokens_milli: u32 = CAP,
    at_ms: i64 = 0,
    paced_ms: u32 = 0,
    unpaced_ms: u16 = 0,
    in_stretch: bool = false,
};

/// What a child starts from: its parent's bucket after the lap that called
/// it, without the stamp.
pub const Seed = struct {
    tokens_milli: u32,
    paced_ms: u32,
    unpaced_ms: u16,
    in_stretch: bool,

    pub fn of(b: Bucket) Seed {
        return .{ .tokens_milli = b.tokens_milli, .paced_ms = b.paced_ms, .unpaced_ms = b.unpaced_ms, .in_stretch = b.in_stretch };
    }
};

pub const Input = struct {
    bucket: Bucket,
    /// The run's first lap, starting from its parent's seed: the bucket's
    /// stamp means nothing here.
    first_from_seed: bool = false,
    /// When this leader first deferred the run, if it has (its pace entry).
    first_seen_ms: ?i64 = null,
    now_ms: i64,
    rate: u32,
    /// The pace a child run this pass resumes from ended with (its call's
    /// done): durations only.
    child: ?Report = null,
};

/// A child run's pace as it ended, told its caller: its bucket, which the
/// caller takes over (a call tree shares one), and its paced time.
pub const Report = struct { tokens_milli: u32 = 0, paced_ms: u32 = 0, unpaced_ms: u16 = 0, in_stretch: bool = false };

pub const Outcome = union(enum) {
    /// Not yet: the run's next lap is due then.
    defer_until: i64,
    take: Taken,
};

pub const Taken = struct {
    bucket: Bucket,
    /// This lap opened a paced stretch: said once in its history.
    stretch_began: bool,
    /// Paced for `SPIN_MS`: the run ends.
    spun: bool,
    /// Its paced time is its child's: a spin is the child's loop.
    adopted: bool = false,
};

/// The effective rate: the definition's, or the default, within the
/// deciding leader's ceiling. Never below `MIN_RATE`.
pub fn rateOf(def_rate: ?u32, max_rate: u32) u32 {
    return std.math.clamp(def_rate orelse DEFAULT_RATE, MIN_RATE, @max(max_rate, MIN_RATE));
}

pub fn decide(in: Input) Outcome {
    if (in.child) |c| return resumed(in, c);
    const rate: u64 = @max(in.rate, 1);
    const tokens: u64 = @min(in.bucket.tokens_milli, CAP);
    // What the refill counts from, on this leader's clock: its first sight
    // of a seeded child, or the stamp its last lap logged. A seed alone has
    // none, so it refills nothing.
    const since: ?i64 = if (in.first_from_seed) in.first_seen_ms else in.bucket.at_ms;
    var r: u64 = tokens;
    var granted = false;
    var gap: i64 = 0;
    if (since) |s| {
        if (in.now_ms < s) {
            // A clock behind the stamp: one lap, so no run strands until it
            // catches up; its stamp then re-bases on this clock. The lap is
            // paced, so a clock that keeps stepping back spends the run's
            // whole window as a burst of SPIN_MS / ceil(LAP / rate) laps,
            // never at the rate. Accepted: no client can step a clock, it
            // happens once, and slowing the grant would strand the run again.
            if (r < LAP) {
                r = LAP;
                granted = true;
            }
        } else {
            // Past CAP / rate ms the bucket is full whatever the rate.
            // Saturating: a logged stamp is a leader's, but arithmetic on a
            // logged value must never trap.
            const elapsed: u64 = @min(@as(u64, @intCast(in.now_ms -| s)), CAP);
            r = @min(CAP, tokens + elapsed * rate);
            gap = in.now_ms -| s;
        }
    }
    if (r < LAP) return .{ .defer_until = in.now_ms +| @as(i64, @intCast(std.math.divCeil(u64, LAP - r, rate) catch unreachable)) };

    var b = in.bucket;
    b.tokens_milli = @intCast(r - LAP);
    b.at_ms = in.now_ms;
    const g: u32 = @intCast(std.math.clamp(gap, 0, IDLE_MS));
    const paced = in.first_seen_ms != null or granted;
    const least: u32 = @intCast(std.math.divCeil(u64, LAP, rate) catch unreachable);
    var began = false;
    if (paced) {
        began = !b.in_stretch;
        b.in_stretch = true;
        b.unpaced_ms = 0;
        b.paced_ms +|= @max(g, least);
    } else if (b.in_stretch) {
        b.unpaced_ms = @intCast(@min(IDLE_MS, @as(u32, b.unpaced_ms) + g));
        if (b.unpaced_ms >= IDLE_MS) {
            b.in_stretch = false;
            b.paced_ms = 0;
            b.unpaced_ms = 0;
        }
    }
    return .{ .take = .{ .bucket = b, .stretch_began = began, .spun = b.paced_ms >= SPIN_MS } };
}

/// The lap a caller resumes on from a child that reported its pace (its
/// call's done). A call tree shares one bucket: the caller takes the
/// child's count as it is, refilling nothing over its wait, which the
/// child's own clock already counted; its own count, frozen since its call,
/// is not read. The lap costs no token and never waits: the child's first
/// lap paid, so a tree takes at most twice its rate in laps. No stamp
/// crosses, so no clock does.
fn resumed(in: Input, c: Report) Outcome {
    var b = in.bucket;
    const gap: i64 = in.now_ms -| b.at_ms;
    b.tokens_milli = @min(c.tokens_milli, CAP);
    b.at_ms = in.now_ms;
    var began = false;
    var adopted = false;
    // The child took paced time of its own: more than the caller gave it in
    // its seed, compared before any cap. Its seed carries the caller's open
    // stretch down, so `in_stretch` alone would only echo the caller's own.
    if (c.paced_ms > b.paced_ms) {
        // The loop through it was paced, so the caller's stretch survives
        // the wait, whatever came of the cap. Its time in the child is the
        // child's, counted on the child's clock: a floor here would count the
        // same time twice. The first catch keeps
        // short of the window, so a caller can handle a spinner's failure;
        // one already at the cap takes the child's whole, and its retry loop
        // ends.
        const take = if (b.paced_ms >= ADOPT_CAP_MS) c.paced_ms else @min(c.paced_ms, ADOPT_CAP_MS);
        adopted = take > b.paced_ms;
        began = !b.in_stretch;
        b.paced_ms = @max(b.paced_ms, take);
        b.unpaced_ms = 0;
        b.in_stretch = true;
    } else if (b.in_stretch) {
        // Not paced below: the caller's own wait, on its own clock.
        const g: u32 = @intCast(std.math.clamp(gap, 0, IDLE_MS));
        b.unpaced_ms = @intCast(@min(IDLE_MS, @as(u32, b.unpaced_ms) + g));
        if (b.unpaced_ms >= IDLE_MS) {
            b.in_stretch = false;
            b.paced_ms = 0;
            b.unpaced_ms = 0;
        }
    }
    return .{ .take = .{ .bucket = b, .stretch_began = began, .spun = b.paced_ms >= SPIN_MS, .adopted = adopted } };
}

const testing = std.testing;

/// Bounds the test loops below by laps as well as time: a broken rule that
/// stops time advancing fails its test instead of hanging it.
const MOST_LAPS: u64 = 2_000_000;

/// Laps `rate` a second, each deferral served `late_ms` after its due;
/// how long until the run is ended, and after how many laps.
fn spinsAfter(rate: u32, late_ms: i64, limit_ms: i64) ?struct { ms: i64, laps: u64 } {
    var b: Bucket = .{ .at_ms = 0 };
    var now: i64 = 0;
    var seen: ?i64 = null;
    var laps: u64 = 0;
    var steps: u64 = 0;
    while (now < limit_ms and steps < MOST_LAPS) : (steps += 1) {
        switch (decide(.{ .bucket = b, .first_seen_ms = seen, .now_ms = now, .rate = rate })) {
            .defer_until => |at| {
                if (seen == null) seen = now;
                now = at + late_ms;
            },
            .take => |t| {
                b = t.bucket;
                seen = null;
                laps += 1;
                if (t.spun) return .{ .ms = now, .laps = laps };
            },
        }
    }
    return null;
}

test "pacing: a run held at its rate is ended after two minutes paced, about 1 905 laps past its first wait at 16/s" {
    const got = spinsAfter(16, 0, 10 * 60_000).?;
    // Each paced lap counts ceil(1000 / 16) = 63 ms against 62.5 taken.
    try testing.expect(got.ms >= SPIN_MS - 2_000 and got.ms <= SPIN_MS + 2_000);
    try testing.expect(got.laps >= 16 + 1_900 and got.laps <= 16 + 1_925);
}

test "pacing: at 256 laps/s with every wait served 100 ms late, the run is still ended at two minutes paced" {
    const got = spinsAfter(256, 100, 10 * 60_000).?;
    try testing.expect(got.ms >= SPIN_MS and got.ms <= 190_000);
}

test "pacing: a run idle an hour takes 16 laps at once, then waits" {
    var b: Bucket = .{ .tokens_milli = 0, .at_ms = 0 };
    var n: u32 = 0;
    while (n < 1000) : (n += 1) switch (decide(.{ .bucket = b, .now_ms = 3_600_000, .rate = 16 })) {
        .take => |t| b = t.bucket,
        .defer_until => break,
    };
    try testing.expectEqual(@as(u32, 16), n);
}

test "pacing: a clock behind the logged stamp grants one lap, stamped by this clock, and the lap is paced" {
    const t = decide(.{ .bucket = .{ .tokens_milli = 0, .at_ms = 10_000 }, .now_ms = 9_000, .rate = 16 }).take;
    try testing.expectEqual(@as(i64, 9_000), t.bucket.at_ms);
    try testing.expect(t.bucket.in_stretch);
    try testing.expectEqual(@as(u32, 63), t.bucket.paced_ms);
}

test "pacing: a clock stepping back every lap ends the run within SPIN_MS / ceil(1000 / rate) laps, at 16/s and at 65 535/s" {
    for ([_]u32{ 16, MAX_RATE }) |rate| {
        var b: Bucket = .{ .tokens_milli = 0, .at_ms = 1_000_000 };
        var now: i64 = 999_999;
        var laps: u64 = 0;
        const most = std.math.divCeil(u32, SPIN_MS, std.math.divCeil(u32, LAP, rate) catch unreachable) catch unreachable;
        while (laps <= most) : (now -= 1) {
            const t = decide(.{ .bucket = b, .now_ms = now, .rate = rate }).take;
            b = t.bucket;
            b.tokens_milli = 0;
            laps += 1;
            if (t.spun) break;
        }
        try testing.expect(laps <= most);
    }
}

test "pacing: one wait, then 500 ms laps for three minutes, is not a spin" {
    var b: Bucket = .{ .tokens_milli = 0, .at_ms = 0 };
    const first = decide(.{ .bucket = b, .now_ms = 0, .rate = 16 });
    const at = first.defer_until;
    b = decide(.{ .bucket = b, .first_seen_ms = 0, .now_ms = at, .rate = 16 }).take.bucket;
    try testing.expect(b.in_stretch);
    var now = at;
    while (now < at + 180_000) : (now += 500) {
        const t = decide(.{ .bucket = b, .now_ms = now + 500, .rate = 16 }).take;
        try testing.expect(!t.spun);
        b = t.bucket;
    }
    try testing.expect(!b.in_stretch);
}

test "pacing: a child seeded at 100 s paced, lapping at 2/s, ends its stretch instead of failing" {
    const seed: Seed = .{ .tokens_milli = CAP, .paced_ms = 100_000, .unpaced_ms = 0, .in_stretch = true };
    var b: Bucket = .{ .tokens_milli = seed.tokens_milli, .paced_ms = seed.paced_ms, .unpaced_ms = seed.unpaced_ms, .in_stretch = seed.in_stretch };
    var t = decide(.{ .bucket = b, .first_from_seed = true, .now_ms = 50_000, .rate = 16 }).take;
    try testing.expect(!t.spun);
    b = t.bucket;
    var now: i64 = 50_000;
    for (0..40) |_| {
        now += 500;
        t = decide(.{ .bucket = b, .now_ms = now, .rate = 16 }).take;
        try testing.expect(!t.spun);
        b = t.bucket;
    }
    try testing.expect(!b.in_stretch);
    try testing.expectEqual(@as(u32, 0), b.paced_ms);
}

test "pacing: a seeded first lap reads no stamp: a dry seed defers whatever the clocks, and refills only from this leader's first sight" {
    const b: Bucket = .{ .tokens_milli = 400, .at_ms = 0 };
    // Any clock, far ahead of or behind whatever the parent's was: no refill.
    for ([_]i64{ -5_000, 0, 5_000, 1 << 40 }) |now| {
        const d = decide(.{ .bucket = b, .first_from_seed = true, .now_ms = now, .rate = 16 });
        try testing.expectEqual(now + 38, d.defer_until);
    }
    // From its first sight, on its own clock.
    try testing.expect(decide(.{ .bucket = b, .first_from_seed = true, .first_seen_ms = 7_000, .now_ms = 7_037, .rate = 16 }) == .defer_until);
    const t = decide(.{ .bucket = b, .first_from_seed = true, .first_seen_ms = 7_000, .now_ms = 7_038, .rate = 16 }).take;
    try testing.expectEqual(@as(i64, 7_038), t.bucket.at_ms);
    try testing.expect(t.bucket.in_stretch);
}

test "pacing: a seed's paced time carries on: a dry chain of seeded laps is ended at SPIN_MS of its total" {
    var seed: Seed = .{ .tokens_milli = CAP, .paced_ms = 0, .unpaced_ms = 0, .in_stretch = false };
    var now: i64 = 0;
    var links: u64 = 0;
    while (links < 10_000) : (links += 1) {
        var b: Bucket = .{ .tokens_milli = seed.tokens_milli, .paced_ms = seed.paced_ms, .unpaced_ms = seed.unpaced_ms, .in_stretch = seed.in_stretch };
        var seen: ?i64 = null;
        const t = while (true) switch (decide(.{ .bucket = b, .first_from_seed = true, .first_seen_ms = seen, .now_ms = now, .rate = 16 })) {
            .defer_until => |at| {
                if (seen == null) seen = now;
                now = at;
            },
            .take => |t| break t,
        };
        b = t.bucket;
        if (t.spun) break;
        seed = .of(b);
    }
    try testing.expect(links >= 15 + 1_900 and links <= 15 + 1_925);
}

test "pacing: the rate is the definition's within the leader's ceiling, 64 by default, never below 16" {
    try testing.expectEqual(@as(u32, 64), rateOf(null, 256));
    try testing.expectEqual(@as(u32, 100), rateOf(100, 256));
    try testing.expectEqual(@as(u32, 16), rateOf(16, 256));
    try testing.expectEqual(@as(u32, 64), rateOf(100, 64));
    // A ceiling under the default holds an unset rate to it.
    try testing.expectEqual(@as(u32, 32), rateOf(null, 32));
    try testing.expectEqual(@as(u32, 16), rateOf(100, 1));
}

test "pacing: SPIN_MS of paced gaps ends a run; one ms short doesn't" {
    // A paced lap adds at least ceil(1000 / 16) = 63 ms, else its gap.
    const b: Bucket = .{ .tokens_milli = LAP, .at_ms = 0, .paced_ms = SPIN_MS - 64, .in_stretch = true };
    try testing.expect(!decide(.{ .bucket = b, .first_seen_ms = 0, .now_ms = 63, .rate = 16 }).take.spun);
    try testing.expect(decide(.{ .bucket = b, .first_seen_ms = 0, .now_ms = 64, .rate = 16 }).take.spun);
    // Two minutes, outside the fault binary.
    if (!@import("build_options").test_faults) try testing.expectEqual(@as(u32, 120_000), SPIN_MS);
}

/// One lap of a run, its pace queue served on time: put off as long as its
/// bucket says, then taken. `first` for a child's first lap, from its seed.
fn lapOf(b: Bucket, now: *i64, rate: u32, first: bool) Taken {
    var seen: ?i64 = null;
    var waits: u32 = 0;
    while (true) : (waits += 1) {
        // A due time that never comes is a broken rule, not a wait.
        if (waits > 1000) @panic("lapOf: deferred 1000 times");
        switch (decide(.{ .bucket = b, .first_from_seed = first, .first_seen_ms = seen, .now_ms = now.*, .rate = rate })) {
            .defer_until => |at| {
                if (seen == null) seen = now.*;
                now.* = at;
            },
            .take => |t| return t,
        }
    }
}

/// A parent looping through a child: each cycle the child starts from the
/// parent's bucket, takes its first lap, waits `child_ms`, takes its ending
/// lap, and reports its bucket and pace back; the parent resumes on it, free,
/// and calls again. When the parent is ended, if within `limit_ms`, and how
/// many child runs it made.
const LoopEnd = struct { spun_at: ?i64, children: u64 };

fn loopThroughChild(rate: u32, child_ms: i64, limit_ms: i64, start_tokens: u32, last: ?*Bucket) LoopEnd {
    return loopFrom(.{ .tokens_milli = start_tokens, .at_ms = 0 }, rate, child_ms, limit_ms, last);
}

fn loopFrom(start: Bucket, rate: u32, child_ms: i64, limit_ms: i64, last: ?*Bucket) LoopEnd {
    var now: i64 = 0;
    var par = lapOf(start, &now, rate, false).bucket;
    var children: u64 = 0;
    while (now < limit_ms and children < MOST_LAPS) {
        const seed: Bucket = .{ .tokens_milli = par.tokens_milli, .paced_ms = par.paced_ms, .unpaced_ms = par.unpaced_ms, .in_stretch = par.in_stretch };
        var kid = lapOf(seed, &now, rate, true).bucket;
        children += 1;
        now += child_ms;
        kid = lapOf(kid, &now, rate, false).bucket;
        const t = decide(.{ .bucket = par, .now_ms = now, .rate = rate, .child = .{ .tokens_milli = kid.tokens_milli, .paced_ms = kid.paced_ms, .unpaced_ms = kid.unpaced_ms, .in_stretch = kid.in_stretch } }).take;
        par = t.bucket;
        if (t.spun) return .{ .spun_at = now, .children = children };
    }
    if (last) |l| l.* = par;
    return .{ .spun_at = null, .children = children };
}

test "pacing: a parent looping through a child that ends at once runs children at the rate and is ended at two minutes paced" {
    const got = loopThroughChild(64, 0, 10 * 60_000, CAP, null);
    const at = got.spun_at.?;
    try testing.expect(at >= SPIN_MS - 3_000 and at <= SPIN_MS + 3_000);
    // Two charged laps a child, its first and its ending one: R / 2 children
    // a second, past the first 8.
    const per_s = @as(f64, @floatFromInt(got.children)) / (@as(f64, @floatFromInt(at)) / 1000.0);
    try testing.expect(per_s >= 30 and per_s <= 34);
}

test "pacing: a parent looping through a child that waits 500 ms after one burst is not a spin: no echo" {
    var last: Bucket = .{};
    try testing.expectEqual(@as(?i64, null), loopThroughChild(64, 500, 3 * 60_000, 0, &last).spun_at);
    // Not just short of the window: its stretch closed and stays closed.
    try testing.expect(!last.in_stretch);
    try testing.expectEqual(@as(u32, 0), last.paced_ms);
}

test "pacing: a caller resumes from its child's tokens, without refilling over the wait, and the resume costs none" {
    const par: Bucket = .{ .tokens_milli = 0, .at_ms = 0 };
    const t = decide(.{ .bucket = par, .now_ms = 10_000, .rate = 64, .child = .{ .tokens_milli = 3_000 } }).take;
    try testing.expectEqual(@as(u32, 3_000), t.bucket.tokens_milli);
    try testing.expectEqual(@as(i64, 10_000), t.bucket.at_ms);
}

test "pacing: a caller's await is never credited: a child that ended dry leaves its caller dry however long it ran" {
    const par: Bucket = .{ .tokens_milli = 0, .at_ms = 0 };
    const t = decide(.{ .bucket = par, .now_ms = 3_600_000, .rate = 64, .child = .{ .tokens_milli = 0 } }).take;
    try testing.expectEqual(@as(u32, 0), t.bucket.tokens_milli);
    // Its next child starts dry and waits for its token.
    try testing.expect(decide(.{ .bucket = .{ .tokens_milli = t.bucket.tokens_milli }, .first_from_seed = true, .now_ms = 3_600_000, .rate = 64 }) == .defer_until);
}

test "pacing: tokens cross a skew either way without a refill: the count comes back as it went" {
    for ([_]i64{ -5_000, 5_000 }) |skew| {
        const par: Bucket = .{ .tokens_milli = 2_000, .at_ms = 100_000 };
        const t = decide(.{ .bucket = par, .now_ms = 100_000 + skew, .rate = 64, .child = .{ .tokens_milli = 1_500 } }).take;
        try testing.expectEqual(@as(u32, 1_500), t.bucket.tokens_milli);
        try testing.expectEqual(@as(i64, 100_000 + skew), t.bucket.at_ms);
    }
}

test "pacing: a child hands back at most a full bucket" {
    const t = decide(.{ .bucket = .{ .tokens_milli = 0 }, .now_ms = 1, .rate = 64, .child = .{ .tokens_milli = 99_999 } }).take;
    try testing.expectEqual(CAP, t.bucket.tokens_milli);
}

test "pacing: sequential children refill no faster than the rate: one bucket for the tree" {
    // Children of 200 ms each: the tree's laps over a minute stay within a
    // bucket and the rate, not a bucket per child.
    const got = loopThroughChild(16, 200, 60_000, CAP, null);
    _ = got.spun_at;
    // Two charged laps a child: at most (16 + 16 * 60) / 2 children.
    try testing.expect(got.children <= (16 + 16 * 60) / 2 + 1);
}

test "pacing: a caller adopts a paced subtree's time whatever its own wait, and adds its floor" {
    const par: Bucket = .{ .tokens_milli = CAP, .at_ms = 0, .paced_ms = 1_000, .in_stretch = true };
    const t = decide(.{ .bucket = par, .now_ms = 600_000, .rate = 64, .child = .{ .paced_ms = 50_000, .in_stretch = true } }).take;
    try testing.expect(t.adopted);
    try testing.expect(t.bucket.in_stretch);
    try testing.expectEqual(@as(u32, 50_000), t.bucket.paced_ms);
}

test "pacing: a caller's own paced time is the max with its child's, not the sum" {
    const par: Bucket = .{ .tokens_milli = CAP, .at_ms = 0, .paced_ms = 10_000, .in_stretch = true };
    const t = decide(.{ .bucket = par, .now_ms = 100, .rate = 64, .child = .{ .paced_ms = 10_063, .in_stretch = true } }).take;
    try testing.expectEqual(@as(u32, 10_063), t.bucket.paced_ms);
}

test "pacing: a supervisor that catches a spinner once keeps short of the window, and ends normally" {
    var b: Bucket = .{ .tokens_milli = CAP, .at_ms = 0 };
    const t = decide(.{ .bucket = b, .now_ms = 100, .rate = 64, .child = .{ .paced_ms = SPIN_MS, .in_stretch = true } }).take;
    try testing.expect(!t.spun);
    try testing.expectEqual(ADOPT_CAP_MS, t.bucket.paced_ms);
    // Its failure transition: three laps on the dry bucket the spinner
    // handed back, each waiting for its token, then its end.
    b = t.bucket;
    var now: i64 = 100;
    for (0..3) |_| {
        const u = lapOf(b, &now, 64, false);
        try testing.expect(!u.spun);
        b = u.bucket;
    }
}

test "pacing: a caller at the cap that keeps catching a spinning child is ended on the next catch" {
    const at_cap: Bucket = .{ .tokens_milli = CAP, .at_ms = 0, .paced_ms = ADOPT_CAP_MS, .in_stretch = true };
    // The child it called next started from that and spun GRACE_MS later.
    const t = decide(.{ .bucket = at_cap, .now_ms = 30_000, .rate = 64, .child = .{ .paced_ms = SPIN_MS, .in_stretch = true } }).take;
    try testing.expect(t.spun);
    try testing.expect(t.adopted);
}

test "pacing: a caller past the cap keeps its stretch over a paced child's wait, though the capped value isn't greater" {
    // Seeded at the caller's time and paced a little more: the cap would cut
    // it below the caller's own, yet the wait was paced below, so no clear,
    // however long.
    const at_cap: Bucket = .{ .tokens_milli = CAP, .at_ms = 0, .paced_ms = ADOPT_CAP_MS - 100, .in_stretch = true };
    const t = decide(.{ .bucket = at_cap, .now_ms = 5_000, .rate = 64, .child = .{ .paced_ms = ADOPT_CAP_MS + 500, .in_stretch = true } }).take;
    try testing.expect(t.bucket.in_stretch);
    try testing.expectEqual(ADOPT_CAP_MS, t.bucket.paced_ms);
}

test "pacing: a child that took no paced time of its own reports its seed back, and that alone keeps no stretch: no echo" {
    // Its caller in a stretch, the child seeded with it, unpaced itself.
    const par: Bucket = .{ .tokens_milli = CAP, .at_ms = 0, .paced_ms = 5_000, .in_stretch = true };
    const t = decide(.{ .bucket = par, .now_ms = 1_500, .rate = 64, .child = .{ .tokens_milli = CAP, .paced_ms = 5_000, .in_stretch = true } }).take;
    try testing.expect(!t.adopted);
    try testing.expect(!t.bucket.in_stretch);
}

test "pacing: a supervisor that waits two seconds on its own after catching clears its stretch, and its next child starts with a full window" {
    const caught: Bucket = .{ .tokens_milli = CAP, .at_ms = 0, .paced_ms = ADOPT_CAP_MS, .in_stretch = true };
    // A timer of 2 s: an ordinary lap, its own wait.
    const t = decide(.{ .bucket = caught, .now_ms = 2_000, .rate = 64 }).take;
    try testing.expect(!t.bucket.in_stretch);
    try testing.expectEqual(@as(u32, 0), t.bucket.paced_ms);
}

test "pacing: a long-lived child paced 100 s, then quiet, ends with its stretch closed, and its parent doesn't adopt it" {
    // The child: paced 100 s, then a quiet minute of unpaced laps.
    var b: Bucket = .{ .tokens_milli = CAP, .at_ms = 0, .paced_ms = 100_000, .in_stretch = true };
    var now: i64 = 0;
    for (0..60) |_| {
        now += 1_000;
        b = decide(.{ .bucket = b, .now_ms = now, .rate = 16 }).take.bucket;
    }
    try testing.expect(!b.in_stretch);
    const par: Bucket = .{ .tokens_milli = CAP, .at_ms = now - 10, .paced_ms = 0 };
    const t = decide(.{ .bucket = par, .now_ms = now, .rate = 16, .child = .{ .paced_ms = b.paced_ms, .unpaced_ms = b.unpaced_ms, .in_stretch = b.in_stretch } }).take;
    try testing.expect(!t.spun);
    try testing.expect(!t.adopted);
}

test "pacing: one late pop adds at most a second to the window" {
    // Put off, then taken back five seconds late (a quota hold, a busy
    // shard): its gap counts as one second, not five.
    const b: Bucket = .{ .tokens_milli = 0, .at_ms = 0, .paced_ms = 1_000, .in_stretch = true };
    const t = decide(.{ .bucket = b, .first_seen_ms = 0, .now_ms = 5_000, .rate = 16 }).take;
    try testing.expectEqual(@as(u32, 2_000), t.bucket.paced_ms);
}

test "pacing: with 100 ms between a paced lap and an unpaced one, a paced lap closes the unpaced gap and the spinner still fails" {
    // The loop's real rhythm until it wakes on time: a lap taken back from
    // the pace queue, then one on the tokens its late wake refilled.
    var b: Bucket = .{ .tokens_milli = 0, .at_ms = 0, .paced_ms = 0 };
    var now: i64 = 0;
    var spun = false;
    while (now < 10 * 60_000 and !spun) {
        now += 100;
        const paced = decide(.{ .bucket = .{ .tokens_milli = 0, .at_ms = b.at_ms, .paced_ms = b.paced_ms, .unpaced_ms = b.unpaced_ms, .in_stretch = b.in_stretch }, .first_seen_ms = now - 100, .now_ms = now, .rate = 16 }).take;
        b = paced.bucket;
        spun = paced.spun;
        if (spun) break;
        now += 100;
        const unpaced = decide(.{ .bucket = .{ .tokens_milli = CAP, .at_ms = b.at_ms, .paced_ms = b.paced_ms, .unpaced_ms = b.unpaced_ms, .in_stretch = b.in_stretch }, .now_ms = now, .rate = 16 }).take;
        b = unpaced.bucket;
        spun = unpaced.spun;
    }
    try testing.expect(spun);
}

/// A supervisor that catches its child's failure and calls a new child
/// each time: each child loops on its own, from the supervisor's bucket,
/// until its window ends it. When the supervisor is ended, if ever.
fn catchingLoop(rate: u32, limit_ms: i64) ?i64 {
    var now: i64 = 0;
    var sup = lapOf(.{ .tokens_milli = CAP, .at_ms = 0 }, &now, rate, false).bucket;
    var laps: u64 = 0;
    while (now < limit_ms and laps < MOST_LAPS) {
        // The child: from the seed, lapping until its own window ends it.
        var kid = lapOf(.{ .tokens_milli = sup.tokens_milli, .paced_ms = sup.paced_ms, .unpaced_ms = sup.unpaced_ms, .in_stretch = sup.in_stretch }, &now, rate, true);
        while (!kid.spun and now < limit_ms and laps < MOST_LAPS) : (laps += 1) kid = lapOf(kid.bucket, &now, rate, false);
        // The supervisor catches it, free, and calls again.
        const t = decide(.{ .bucket = sup, .now_ms = now, .rate = rate, .child = .{ .tokens_milli = kid.bucket.tokens_milli, .paced_ms = kid.bucket.paced_ms, .unpaced_ms = kid.bucket.unpaced_ms, .in_stretch = kid.bucket.in_stretch } }).take;
        sup = t.bucket;
        if (t.spun) return now;
    }
    return null;
}

test "pacing: a supervisor that keeps catching a spinning child is ended after its first child's window and about GRACE_MS more" {
    const at = catchingLoop(64, 10 * 60_000).?;
    // The first child spins at SPIN_MS of paced time; the supervisor keeps
    // short of it; the second, seeded there, spins GRACE_MS later, and that
    // ends it. A paced lap counts ceil(1000 / 64) = 16 ms for 15.6 taken, so
    // paced time runs ~2.4% ahead of wall time.
    try testing.expect(at > SPIN_MS);
    try testing.expect(at >= SPIN_MS + GRACE_MS - 4_000 and at <= SPIN_MS + GRACE_MS + 3_000);
}

test "pacing: a loop at the cap through children each paced a little keeps its stretch and is ended within about GRACE_MS" {
    // Its stretch at the cap: each child it seeds is paced past it, so the
    // wait is paced below, and the cap can't clear it.
    const at = loopFrom(.{ .tokens_milli = 0, .at_ms = 0, .paced_ms = ADOPT_CAP_MS, .in_stretch = true }, 64, 0, 60_000, null).spun_at.?;
    try testing.expect(at <= GRACE_MS + 2_000);
}
