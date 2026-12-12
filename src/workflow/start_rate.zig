//! How fast a namespace may start runs on a shard: a token bucket per
//! namespace, and one per shard over all of them.
//!
//! A rate needs a clock, and apply has none it may read, so the shard's
//! leader decides at propose and the start entry carries the namespace's
//! bucket as it left it. Apply stores those bytes and never reads them: a
//! replica replays the leader's decision, never the rate (which is node
//! config). The shard's bucket is the leader's alone and is not logged.
//!
//! A bucket stamps no time: no leader reads another's clock. A new leader
//! refills a logged bucket from the time it became ready, which is later
//! than the last debit its predecessor logged, so it mints nothing.

const std = @import("std");

/// A start, and a bucket's room, in thousandths of a start.
pub const START: u32 = 1000;

/// The logged form: `[version:u8][tokens_milli:u32 LE]`.
pub const VERSION: u8 = 1;
pub const ENCODED_LEN: usize = 5;

pub fn encode(tokens_milli: u32, buf: *[ENCODED_LEN]u8) []const u8 {
    buf[0] = VERSION;
    std.mem.writeInt(u32, buf[1..5], tokens_milli, .little);
    return buf;
}

/// A logged bucket's tokens; null for bytes this version can't read, which
/// the leader seeds empty.
pub fn decode(bytes: []const u8) ?u32 {
    if (bytes.len != ENCODED_LEN or bytes[0] != VERSION) return null;
    return std.mem.readInt(u32, bytes[1..5], .little);
}

/// A bucket in leader memory: its tokens as of `since_ms`, on this
/// leader's monotonic clock.
pub const Bucket = struct {
    tokens_milli: u32,
    since_ms: i64,

    /// Its tokens at `now_ms`: refilled at `rate` a second, up to `burst`.
    pub fn at(b: Bucket, now_ms: i64, rate: u32, burst: u32) u32 {
        const cap: u64 = @as(u64, burst) * START;
        const have: u64 = @min(b.tokens_milli, cap);
        if (now_ms <= b.since_ms) return @intCast(have);
        // Past cap / rate ms it is full whatever the rate. Saturating.
        const elapsed: u64 = @min(@as(u64, @intCast(now_ms - b.since_ms)), cap);
        return @intCast(@min(cap, have + elapsed * rate));
    }

    /// When it next holds a whole start, from `tokens` at `now_ms`:
    /// rounded up, so a wake never lands just before the token exists.
    pub fn dueAt(tokens: u32, now_ms: i64, rate: u32) i64 {
        if (tokens >= START) return now_ms;
        const r: u64 = @max(rate, 1);
        return now_ms +| @as(i64, @intCast(std.math.divCeil(u64, START - tokens, r) catch unreachable));
    }
};

/// Starts a second a namespace may make on a shard, and how many at once;
/// and the same for the shard's namespaces together. Node config, read only
/// by the leader deciding (`[workflows] start_rate` and the rest).
/// A tree of runs paced at the most `max_lap_rate` (256) starts at most that
/// rate after a burst of 17, which the namespace's rate must admit. Each
/// burst is one second of its rate: a refused start takes no token, so a
/// client that backs off between resends gets at most a burst each time,
/// and one backing off up to a second then still gets its whole rate.
pub const DEFAULT_RATE: u32 = 256;
pub const DEFAULT_BURST: u32 = DEFAULT_RATE;
pub const DEFAULT_SHARD_RATE: u32 = 1024;
pub const DEFAULT_SHARD_BURST: u32 = DEFAULT_SHARD_RATE;
/// The most a rate or burst may be: a burst in thousandths fits a u32.
pub const MAX_SETTING: u32 = 1_000_000;

/// A namespace's rate and burst, starts a second; never above the shard's
/// rate, so no namespace's own bucket admits what the shard's can't.
pub const Limits = struct {
    rate: u32 = DEFAULT_RATE,
    burst: u32 = DEFAULT_BURST,
    shard_rate: u32 = DEFAULT_SHARD_RATE,
    shard_burst: u32 = DEFAULT_SHARD_BURST,

    pub fn nsRate(l: Limits) u32 {
        return @max(@min(l.rate, l.shard_rate), 1);
    }
};

/// The window a fair share is counted over.
pub const WINDOW_MS: i64 = 1000;

/// The shard's bucket and its fair share, in leader memory.
pub const Shard = struct {
    bucket: Bucket,
    /// When the current window began.
    window_ms: i64,
    /// Namespaces that asked this bucket in the current window, and in the
    /// one before: the share's divisor.
    asked_now: u32 = 0,
    asked_before: u32 = 0,

    /// Seeded empty when its leader becomes ready, so a leader change
    /// admits no burst.
    pub fn init(ready_ms: i64) Shard {
        return .{ .bucket = .{ .tokens_milli = 0, .since_ms = ready_ms }, .window_ms = ready_ms };
    }

    fn roll(s: *Shard, now_ms: i64) void {
        if (now_ms < s.window_ms + WINDOW_MS) return;
        // A gap of a whole window with no ask leaves no one asking.
        s.asked_before = if (now_ms < s.window_ms + 2 * WINDOW_MS) s.asked_now else 0;
        s.asked_now = 0;
        s.window_ms = now_ms;
    }
};

/// A namespace's bucket and its part of the current window.
pub const Ns = struct {
    bucket: Bucket,
    /// The window this namespace last asked the shard in, and what it took
    /// from it there.
    window_ms: i64 = std.math.minInt(i64),
    taken: u32 = 0,
};

pub const Verdict = union(enum) {
    /// Admitted: the namespace bucket's tokens as the start leaves them,
    /// for the entry to carry.
    take: u32,
    /// Not before then.
    wait_until: i64,
};

/// One start for `ns`, at `now_ms`. Admitted only when the namespace's
/// bucket, the shard's, and, while the shard's is contended, the
/// namespace's share all allow it; both buckets are then debited. Turned
/// away, nothing is debited and the wait is the latest of the three, so a
/// source held by the shard or its share doesn't wake before it could pass.
pub fn decide(shard: *Shard, ns: *Ns, now_ms: i64, l: Limits) Verdict {
    shard.roll(now_ms);
    const ns_rate = l.nsRate();
    const ns_has = ns.bucket.at(now_ms, ns_rate, l.burst);
    // Held by its own rate: it hasn't asked the shard, and counts for no
    // one's share.
    if (ns_has < START) return .{ .wait_until = Bucket.dueAt(ns_has, now_ms, ns_rate) };

    if (ns.window_ms != shard.window_ms) {
        ns.window_ms = shard.window_ms;
        ns.taken = 0;
        shard.asked_now +|= 1;
    }
    const shard_rate = @max(l.shard_rate, 1);
    const shard_has = shard.bucket.at(now_ms, shard_rate, l.shard_burst);
    var wait: i64 = now_ms;
    if (shard_has < START) wait = Bucket.dueAt(shard_has, now_ms, shard_rate);
    // Contended: the shard's bucket below half its burst. Each namespace
    // then takes at most its share of a window; one left unused isn't
    // handed on. The cutoff reads only the bucket and the operator's
    // burst, never how many namespaces ask, so the asking can't move where
    // shares begin. Above it an idle shard throttles no namespace below
    // its own rate.
    const contended = @as(u64, shard_has) * 2 < @as(u64, l.shard_burst) * START;
    if (contended) {
        const share = @max(1, shard_rate / @max(shard.asked_before, 1));
        if (ns.taken >= share) wait = @max(wait, shard.window_ms + WINDOW_MS);
    }
    if (wait > now_ms) return .{ .wait_until = wait };

    ns.bucket = .{ .tokens_milli = ns_has - START, .since_ms = now_ms };
    shard.bucket = .{ .tokens_milli = shard_has - START, .since_ms = now_ms };
    ns.taken +|= 1;
    return .{ .take = ns.bucket.tokens_milli };
}

/// A start `decide` admitted that was never logged: its propose failed.
/// Both tokens go back.
pub fn undo(shard: *Shard, ns: *Ns, l: Limits) void {
    ns.bucket.tokens_milli = @min(ns.bucket.tokens_milli +| START, l.burst *| START);
    shard.bucket.tokens_milli = @min(shard.bucket.tokens_milli +| START, l.shard_burst *| START);
    ns.taken -|= 1;
}

const testing = std.testing;

fn lim(rate: u32, burst: u32, shard_rate: u32, shard_burst: u32) Limits {
    return .{ .rate = rate, .burst = burst, .shard_rate = shard_rate, .shard_burst = shard_burst };
}

test "start rate: a logged bucket round-trips, and unreadable bytes read as none" {
    var buf: [ENCODED_LEN]u8 = undefined;
    try testing.expectEqual(@as(?u32, 12_345), decode(encode(12_345, &buf)));
    try testing.expectEqual(@as(?u32, null), decode(buf[0..4]));
    buf[0] = VERSION + 1;
    try testing.expectEqual(@as(?u32, null), decode(&buf));
}

test "start rate: by default a client resending every second gets its namespace's whole rate" {
    const l: Limits = .{};
    var sh = Shard.init(0);
    var ns: Ns = .{ .bucket = .{ .tokens_milli = 0, .since_ms = 0 } };
    // Idle a second at a time, then everything asked at once: what a
    // backing-off client sees. The shard's bucket, empty at ready, refills
    // faster and never runs short.
    var now: i64 = 0;
    for (0..3) |_| {
        now += 1000;
        var took: u32 = 0;
        while (decide(&sh, &ns, now, l) == .take) took += 1;
        try testing.expectEqual(l.nsRate(), took);
    }
}

test "start rate: a namespace starts at its rate after its burst" {
    const l = lim(100, 3, 10_000, 10_000);
    var sh = Shard.init(0);
    sh.bucket.tokens_milli = 10_000 * START;
    var ns: Ns = .{ .bucket = .{ .tokens_milli = 3 * START, .since_ms = 0 } };
    for (0..3) |_| try testing.expect(decide(&sh, &ns, 0, l) == .take);
    // Empty: the next is due in 1000 / 100 = 10 ms.
    try testing.expectEqual(Verdict{ .wait_until = 10 }, decide(&sh, &ns, 0, l));
    try testing.expectEqual(Verdict{ .wait_until = 10 }, decide(&sh, &ns, 9, l));
    try testing.expect(decide(&sh, &ns, 10, l) == .take);
}

test "start rate: one start the shard turns away waits for the shard, not past it" {
    // The shard's bucket is empty at ready: a namespace with tokens waits
    // for the shard's refill, never a wake already past.
    const l = lim(1000, 10, 100, 100);
    var sh = Shard.init(50);
    var ns: Ns = .{ .bucket = .{ .tokens_milli = START, .since_ms = 50 } };
    const v = decide(&sh, &ns, 50, l);
    try testing.expectEqual(Verdict{ .wait_until = 60 }, v);
    // Nothing was debited.
    try testing.expectEqual(START, ns.bucket.at(50, l.nsRate(), l.burst));
    try testing.expect(decide(&sh, &ns, 60, l) == .take);
}

test "start rate: a namespace never runs above the shard's rate" {
    const l = lim(1000, 1, 10, 10);
    try testing.expectEqual(@as(u32, 10), l.nsRate());
}

test "start rate: under contention each namespace takes its share, and waits for the window" {
    const l = lim(1000, 1000, 4, 1000);
    var sh = Shard.init(0);
    // Two namespaces asked in the window before.
    sh.asked_before = 2;
    sh.bucket.tokens_milli = 3 * START; // under half its burst: contended
    var a: Ns = .{ .bucket = .{ .tokens_milli = 1000 * START, .since_ms = 0 } };
    var b: Ns = .{ .bucket = .{ .tokens_milli = 1000 * START, .since_ms = 0 } };
    try testing.expect(decide(&sh, &a, 0, l) == .take);
    try testing.expect(decide(&sh, &a, 0, l) == .take);
    // a's share (4 / 2) is spent: it waits for the window's end, and b
    // still gets the token left.
    try testing.expectEqual(Verdict{ .wait_until = WINDOW_MS }, decide(&sh, &a, 0, l));
    try testing.expect(decide(&sh, &b, 0, l) == .take);
}

test "start rate: on a shard above half its burst no namespace is held to a share, however many asked" {
    // Eight namespaces asked in the window before; at 1024 / 8 = 128 each a
    // share would hold one below its own 256.
    const l = lim(256, 256, 1024, 1024);
    var sh = Shard.init(0);
    sh.asked_before = 8;
    sh.bucket.tokens_milli = 1024 * START;
    var a: Ns = .{ .bucket = .{ .tokens_milli = 256 * START, .since_ms = 0 } };
    for (0..200) |_| try testing.expect(decide(&sh, &a, 0, l) == .take);
}

test "start rate: while one namespace holds the shard below half its burst, a bystander still gets in" {
    const l = lim(1000, 1000, 100, 100);
    var sh = Shard.init(0);
    sh.asked_before = 4; // a share of 100 / 4
    sh.bucket.tokens_milli = 40 * START; // below 50: contended
    var a: Ns = .{ .bucket = .{ .tokens_milli = 1000 * START, .since_ms = 0 } };
    var b: Ns = .{ .bucket = .{ .tokens_milli = 1000 * START, .since_ms = 0 } };
    var took: usize = 0;
    while (decide(&sh, &a, 0, l) == .take) took += 1;
    try testing.expectEqual(@as(usize, 25), took);
    try testing.expectEqual(Verdict{ .wait_until = WINDOW_MS }, decide(&sh, &a, 0, l));
    // a's share spent, the shard still holds b's start.
    try testing.expect(decide(&sh, &b, 0, l) == .take);
}

test "start rate: a share never rounds to zero, and none asking divides by one" {
    const l = lim(1000, 1000, 2, 1000);
    var sh = Shard.init(0);
    sh.asked_before = 0;
    sh.bucket.tokens_milli = START;
    var a: Ns = .{ .bucket = .{ .tokens_milli = 10 * START, .since_ms = 0 } };
    try testing.expect(decide(&sh, &a, 0, l) == .take);
    sh.asked_before = 50;
    sh.window_ms = 0;
    var b: Ns = .{ .bucket = .{ .tokens_milli = 10 * START, .since_ms = 0 } };
    sh.bucket = .{ .tokens_milli = START, .since_ms = 0 };
    try testing.expect(decide(&sh, &b, 0, l) == .take);
}

test "start rate: a namespace held by its own rate doesn't count as asking" {
    const l = lim(10, 1, 1000, 1000);
    var sh = Shard.init(0);
    var a: Ns = .{ .bucket = .{ .tokens_milli = 0, .since_ms = 0 } };
    try testing.expect(decide(&sh, &a, 0, l) == .wait_until);
    try testing.expectEqual(@as(u32, 0), sh.asked_now);
}

test "start rate: an undone start gives both tokens back" {
    const l = lim(100, 2, 100, 2);
    var sh = Shard.init(0);
    sh.bucket.tokens_milli = 2 * START;
    var a: Ns = .{ .bucket = .{ .tokens_milli = 2 * START, .since_ms = 0 } };
    try testing.expect(decide(&sh, &a, 0, l) == .take);
    undo(&sh, &a, l);
    try testing.expectEqual(2 * START, a.bucket.tokens_milli);
    try testing.expectEqual(2 * START, sh.bucket.tokens_milli);
}

test "start rate: a refill never passes the burst, and a clock behind the stamp refills nothing" {
    const b: Bucket = .{ .tokens_milli = 0, .since_ms = 100 };
    try testing.expectEqual(@as(u32, 0), b.at(50, 1000, 5));
    try testing.expectEqual(5 * START, b.at(1_000_000, 1000, 5));
}
