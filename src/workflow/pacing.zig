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

/// Laps a second a run takes when its definition sets no `lap_rate`; the
/// least it may set.
pub const DEFAULT_RATE: u32 = 16;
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

/// A child run's pace as it ended, told its caller.
pub const Report = struct { paced_ms: u32 = 0, unpaced_ms: u16 = 0, in_stretch: bool = false };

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
/// deciding leader's ceiling. Never below the default.
pub fn rateOf(def_rate: ?u32, max_rate: u32) u32 {
    return std.math.clamp(def_rate orelse DEFAULT_RATE, DEFAULT_RATE, @max(max_rate, DEFAULT_RATE));
}

pub fn decide(in: Input) Outcome {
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
    // A child that took paced time itself, ended within a second of this
    // run's last lap: the loop through it was paced, so its stretch is this
    // run's. A child seeded with an open stretch that took none reports
    // the same time back, and changes nothing: only time some run in the
    // loop spent put off counts. Waited a second or more: this run was
    // idle, whatever the child says.
    if (in.child) |c| if (gap < IDLE_MS and c.paced_ms > b.paced_ms) {
        began = !b.in_stretch and c.in_stretch;
        if (paced) {
            b.paced_ms = @max(b.paced_ms +| @max(g, least), c.paced_ms);
            b.in_stretch = true;
            b.unpaced_ms = 0;
        } else {
            b.paced_ms = c.paced_ms;
            b.unpaced_ms = c.unpaced_ms;
            b.in_stretch = c.in_stretch;
        }
        return .{ .take = .{ .bucket = b, .stretch_began = began, .spun = b.paced_ms >= SPIN_MS, .adopted = true } };
    };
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

const testing = std.testing;

/// Laps `rate` a second, each deferral served `late_ms` after its due;
/// how long until the run is ended, and after how many laps.
fn spinsAfter(rate: u32, late_ms: i64, limit_ms: i64) ?struct { ms: i64, laps: u64 } {
    var b: Bucket = .{ .at_ms = 0 };
    var now: i64 = 0;
    var seen: ?i64 = null;
    var laps: u64 = 0;
    while (now < limit_ms) {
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
    while (true) : (n += 1) switch (decide(.{ .bucket = b, .now_ms = 3_600_000, .rate = 16 })) {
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

test "pacing: the rate is the definition's within the leader's ceiling, never below 16" {
    try testing.expectEqual(@as(u32, 16), rateOf(null, 256));
    try testing.expectEqual(@as(u32, 100), rateOf(100, 256));
    try testing.expectEqual(@as(u32, 64), rateOf(100, 64));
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

/// A parent looping through a child that ends at once, each lap waiting
/// `child_ms` in the child: how long until the parent is ended, if ever
/// within `limit_ms`. The child starts from the parent's bucket and reports
/// its pace back, as the call carries both.
fn loopThroughChild(rate: u32, child_ms: i64, limit_ms: i64, start_tokens: u32, last: ?*Bucket) ?i64 {
    var par: Bucket = .{ .tokens_milli = start_tokens, .at_ms = 0 };
    var now: i64 = 0;
    var par_seen: ?i64 = null;
    var report: ?Report = null;
    while (now < limit_ms) {
        // The parent's lap: the call.
        switch (decide(.{ .bucket = par, .first_seen_ms = par_seen, .now_ms = now, .rate = rate, .child = report })) {
            .defer_until => |at| {
                if (par_seen == null) par_seen = now;
                now = at;
                continue;
            },
            .take => |t| {
                par = t.bucket;
                par_seen = null;
                if (t.spun) return now;
            },
        }
        // The child's one lap, from the seed, then its wait and end.
        const b: Bucket = .{ .tokens_milli = par.tokens_milli, .paced_ms = par.paced_ms, .unpaced_ms = par.unpaced_ms, .in_stretch = par.in_stretch };
        var seen: ?i64 = null;
        const kid = while (true) switch (decide(.{ .bucket = b, .first_from_seed = true, .first_seen_ms = seen, .now_ms = now, .rate = rate })) {
            .defer_until => |at| {
                if (seen == null) seen = now;
                now = at;
            },
            .take => |t| break t.bucket,
        };
        now += child_ms;
        report = .{ .paced_ms = kid.paced_ms, .unpaced_ms = kid.unpaced_ms, .in_stretch = kid.in_stretch };
    }
    if (last) |l| l.* = par;
    return null;
}

test "pacing: a parent looping through a child that ends at once is ended at two minutes paced" {
    const at = loopThroughChild(16, 0, 10 * 60_000, CAP, null).?;
    try testing.expect(at >= SPIN_MS - 3_000 and at <= SPIN_MS + 3_000);
}

test "pacing: a parent looping through a child that waits 500 ms after one burst is not a spin: no echo" {
    // Its bucket empty at the start: one wait opens a stretch, which the
    // kid it seeds reports back each cycle without having been paced.
    var last: Bucket = .{};
    try testing.expectEqual(@as(?i64, null), loopThroughChild(16, 500, 3 * 60_000, 0, &last));
    // Not just short of the window: its stretch closed and stays closed.
    try testing.expect(!last.in_stretch);
    try testing.expectEqual(@as(u32, 0), last.paced_ms);
}

test "pacing: a child's report is the max with the parent's own paced time, not the sum" {
    const b: Bucket = .{ .tokens_milli = LAP, .at_ms = 0, .paced_ms = 10_000, .in_stretch = true };
    const t = decide(.{ .bucket = b, .first_seen_ms = 0, .now_ms = 100, .rate = 16, .child = .{ .paced_ms = 10_063, .in_stretch = true } }).take;
    try testing.expectEqual(@as(u32, 10_100), t.bucket.paced_ms);
    try testing.expect(t.adopted);
}

test "pacing: a parent that waited a second or more for its child ignores the child's report" {
    const b: Bucket = .{ .tokens_milli = CAP, .at_ms = 0, .paced_ms = 100_000, .in_stretch = true };
    const t = decide(.{ .bucket = b, .now_ms = 600_000, .rate = 16, .child = .{ .paced_ms = 119_999, .in_stretch = true } }).take;
    try testing.expect(!t.adopted);
    try testing.expect(!t.spun);
    try testing.expect(!t.bucket.in_stretch);
}

test "pacing: a child ended by its own spin ends a parent resuming at once" {
    const b: Bucket = .{ .tokens_milli = CAP, .at_ms = 0, .paced_ms = 1_000, .in_stretch = true };
    const t = decide(.{ .bucket = b, .now_ms = 50, .rate = 16, .child = .{ .paced_ms = SPIN_MS, .in_stretch = true } }).take;
    try testing.expect(t.spun);
    try testing.expect(t.adopted);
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
