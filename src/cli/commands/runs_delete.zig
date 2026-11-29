//! `flo workflow runs-delete` and `flo action runs-delete`: an owner's runs
//! that ended before a time deleted, a batch per request, asking again
//! while the server says more ended before it.

const std = @import("std");
const commander = @import("../commander/mod.zig");
const outcome = @import("../outcome.zig");
const client_mod = @import("../client/mod.zig");
const cli_config = @import("../config.zig");
const schema = @import("../../protocol/schema.zig");
const proto = @import("../../protocol/proto.zig");
const action_ops = @import("../../protocol/action_ops.zig");
const output = @import("../output.zig");

const Client = client_mod.Client;

/// The command, for an owner named by positional `key`.
pub fn builder(allocator: std.mem.Allocator, comptime key: []const u8, comptime about: []const u8, comptime example: []const u8, handler: commander.RunFn) *commander.Builder {
    return commander.newBuilder(allocator)
        .name("runs-delete")
        .about(about)
        .arg(key, "Whose ended runs to delete")
        .stringFlag("older-than", 0, "", "Delete runs that ended longer ago than this: a number and s, m, h or d (30d)")
        .stringFlag("ended-before", 0, "", "Delete runs that ended before this, in Unix milliseconds")
        .examples(&.{example})
        .action(handler);
}

/// The bound a run's end must be before, in Unix ms, from the flags; null
/// when neither or both were given, or one doesn't parse.
fn boundOf(ctx: *commander.Context, now_ms: i64) ?i64 {
    const older = ctx.getString("older-than") orelse "";
    const before = ctx.getString("ended-before") orelse "";
    if ((older.len == 0) == (before.len == 0)) return null;
    if (before.len > 0) return std.fmt.parseInt(i64, before, 10) catch null;
    return now_ms -| (durationMs(older) orelse return null);
}

/// `30d`, `12h`, `90m`, `45s` in ms; null for anything else.
pub fn durationMs(s: []const u8) ?i64 {
    if (s.len < 2) return null;
    const n = std.fmt.parseInt(i64, s[0 .. s.len - 1], 10) catch return null;
    if (n < 0) return null;
    const unit: i64 = switch (s[s.len - 1]) {
        's' => 1000,
        'm' => 60 * 1000,
        'h' => 60 * 60 * 1000,
        'd' => 24 * 60 * 60 * 1000,
        else => return null,
    };
    return std.math.mul(i64, n, unit) catch null;
}

/// What the loop does after an answer.
pub const Step = union(enum) {
    /// None left before the bound: done.
    done,
    /// Ask again after this many ms (0: at once).
    again: u64,
    /// Nothing deleted for too long, too many answers that moved nothing,
    /// or more calls than any delete needs: stop, and say why.
    stop: enum { stuck, waited, calls },
};

/// The loop's state across answers.
pub const LoopState = struct {
    /// The wait after an in-progress answer; doubles to `MAX_WAIT_MS`.
    wait_ms: u64 = 0,
    /// Answers in a row that deleted nothing and walked nothing.
    stuck: u32 = 0,
    /// When the current run of answers that deleted nothing began (ms), 0
    /// with none.
    idle_since_ms: u64 = 0,
    /// Answers so far.
    calls: u64 = 0,

    pub const FIRST_WAIT_MS: u64 = 20;
    pub const MAX_WAIT_MS: u64 = 500;
    /// Answers in a row with more, nothing deleted and no walk going on.
    pub const MAX_STUCK: u32 = 8;
    /// How long answers that delete nothing may go on.
    pub const MAX_IDLE_MS: u64 = 60_000;
    /// The most calls one delete makes. Every call that takes something
    /// resets the other two limits, so a server that answered "took some,
    /// more" for ever (an orphan whose drop it can never note as sent is
    /// taken again each call) would never stop. 100,000 calls is room for
    /// 6.3 million runs and orphans at 63 a batch, past any owner's: a
    /// delete that needs more is asked again by its caller.
    pub const MAX_CALLS: u64 = 100_000;
};

/// The next step after answer `r` at `now_ms`. None left comes first: for a
/// past bound it's final, whatever else is in flight. A call that deleted
/// runs or dropped orphans made progress. An in-progress answer waits,
/// backing off; one that walked orphans (its cursor not empty) asks again
/// at once; neither is a stall, but neither may go on taking nothing past
/// `MAX_IDLE_MS`.
pub fn nextStep(r: action_ops.RunsDeleteResponse.Value, st: *LoopState, now_ms: u64) Step {
    if (!r.more) return .done;
    st.calls += 1;
    if (st.calls >= LoopState.MAX_CALLS) return .{ .stop = .calls };
    if (r.deleted > 0 or r.orphans_taken > 0) {
        st.* = .{ .calls = st.calls };
        return .{ .again = 0 };
    }
    if (st.idle_since_ms == 0) st.idle_since_ms = now_ms;
    if (now_ms -| st.idle_since_ms >= LoopState.MAX_IDLE_MS) return .{ .stop = .waited };
    if (r.in_progress) {
        st.wait_ms = if (st.wait_ms == 0) LoopState.FIRST_WAIT_MS else @min(st.wait_ms * 2, LoopState.MAX_WAIT_MS);
        return .{ .again = st.wait_ms };
    }
    st.wait_ms = 0;
    if (r.orphans_cursor.len > 0) return .{ .again = 0 };
    st.stuck += 1;
    if (st.stuck >= LoopState.MAX_STUCK) return .{ .stop = .stuck };
    return .{ .again = 0 };
}

/// Sends `op` for the owner `key` names until none is left before the
/// bound, which is computed once: every call of one delete carries it, and
/// the cursor each answer gives back.
pub fn run(ctx: *commander.Context, comptime op: proto.OpCode, comptime key: []const u8) commander.Error!void {
    const owner = ctx.getPositional(key) orelse return outcome.usage(ctx, key ++ " is required", .{});
    const stdx = @import("stdx");
    const before_ms = boundOf(ctx, stdx.time.milliTimestamp()) orelse
        return outcome.usage(ctx, "give exactly one of --older-than (30d) or --ended-before (Unix ms)", .{});
    const namespace = cli_config.getNamespace(ctx);
    var client = Client.init(ctx.allocator, cli_config.getEndpoint(ctx));
    defer client.deinit();
    client.connect() catch |err| return outcome.connectFailed(ctx, err, client.endpoint);

    var deleted: u64 = 0;
    var left: u32 = 0;
    var more = false;
    var stopped: ?@FieldType(Step, "stop") = null;
    var cursor_buf: [action_ops.MAX_ORPHANS_CURSOR]u8 = undefined;
    var cursor: []const u8 = "";
    var st: LoopState = .{};
    while (true) {
        var body: [action_ops.RunsDeleteRequest.max_size]u8 = undefined;
        const value = action_ops.RunsDeleteRequest.encodeInto(&body, .{ .ended_before_ms = before_ms, .limit = action_ops.MAX_RUNS_DELETE, .orphans_cursor = cursor }) catch return outcome.malformed(ctx, "request");
        var result = client.sendRequest(op, namespace, owner, value) catch |err| return outcome.requestFailed(ctx, err);
        defer result.deinit();
        try outcome.check(ctx, result);
        const data = result.asRawData() orelse return outcome.malformed(ctx, "runs-delete response (empty)");
        var diag: schema.Diagnostic = .{};
        const r = action_ops.RunsDeleteResponse.decodeAll(data, &diag) catch return outcome.malformed(ctx, "runs-delete response");
        deleted += r.deleted;
        left = r.orphans_left;
        more = r.more;
        @memcpy(cursor_buf[0..r.orphans_cursor.len], r.orphans_cursor);
        cursor = cursor_buf[0..r.orphans_cursor.len];
        switch (nextStep(r, &st, stdx.time.monotonicMs())) {
            .done => break,
            .again => |ms| if (ms > 0) stdx.time.sleep(ms * std.time.ns_per_ms),
            .stop => |why| {
                stopped = why;
                break;
            },
        }
    }
    if (output.getFormat(ctx) == .json) {
        const why: []const u8 = if (stopped) |s| switch (s) {
            .stuck => "\"stuck\"",
            .waited => "\"waited\"",
            .calls => "\"calls\"",
        } else "null";
        ctx.print("{{\"deleted\":{d},\"more\":{},\"orphans_left\":{d},\"stopped\":{s}}}\n", .{ deleted, more, left, why });
        return;
    }
    ctx.print("Deleted {d} ended run(s) of {s}\n", .{ deleted, owner });
    if (stopped) |why| switch (why) {
        .waited => ctx.print("Nothing deleted for {d} s (a delete of this {s}'s may still be in flight on the leader, which may lack a quorum); run it again later\n", .{ LoopState.MAX_IDLE_MS / 1000, key }),
        // Answers kept saying more and moved nothing: another delete may
        // be taking them, or they changed since read.
        .stuck => ctx.print("More ended before then; run it again to delete them\n", .{}),
        .calls => ctx.print("Stopped after {d} calls; run it again to go on\n", .{LoopState.MAX_CALLS}),
    };
    // An orphan whose drop is on its way isn't sent again: it goes when that
    // drop lands, so asking again needn't take it.
    if (left > 0) ctx.print("{d} orphaned histories are left; they go as their drops land\n", .{left});
}

test "runs-delete: a duration's units" {
    try std.testing.expectEqual(@as(?i64, 30 * 24 * 60 * 60 * 1000), durationMs("30d"));
    try std.testing.expectEqual(@as(?i64, 90 * 60 * 1000), durationMs("90m"));
    try std.testing.expectEqual(@as(?i64, 45_000), durationMs("45s"));
    try std.testing.expectEqual(@as(?i64, null), durationMs("30"));
    try std.testing.expectEqual(@as(?i64, null), durationMs("-1d"));
    try std.testing.expectEqual(@as(?i64, null), durationMs("1w"));
}

test "runs-delete stops on none left before it looks at in progress, waits with backoff while in progress, sends the cursor back, never counts a walking answer toward giving up, and stops after 8 stuck answers, 60 s with nothing deleted, or its call cap" {
    const V = action_ops.RunsDeleteResponse.Value;
    const none: V = .{ .deleted = 0, .more = false, .orphans_left = 0, .orphans_taken = 0, .in_progress = true, .orphans_cursor = "" };
    var st: LoopState = .{};
    try std.testing.expectEqual(Step.done, nextStep(none, &st, 1));
    // In progress: backs off, and doesn't count toward the 8.
    const waiting: V = .{ .deleted = 0, .more = true, .orphans_left = 0, .orphans_taken = 0, .in_progress = true, .orphans_cursor = "" };
    st = .{};
    try std.testing.expectEqual(Step{ .again = 20 }, nextStep(waiting, &st, 1));
    try std.testing.expectEqual(Step{ .again = 40 }, nextStep(waiting, &st, 2));
    for (0..10) |i| _ = nextStep(waiting, &st, 3 + i);
    try std.testing.expectEqual(Step{ .again = 500 }, nextStep(waiting, &st, 20));
    try std.testing.expectEqual(@as(u32, 0), st.stuck);
    // A batch of orphans only, nothing deleted: progress, as a deletion is.
    const orphans: V = .{ .deleted = 0, .more = true, .orphans_left = 0, .orphans_taken = 63, .in_progress = false, .orphans_cursor = "" };
    st = .{};
    for (0..20) |i| try std.testing.expectEqual(Step{ .again = 0 }, nextStep(orphans, &st, 1 + i * 10_000));
    // A long walk (40,000 skipped rows, 10 answers) is progress, not a stall.
    const walking: V = .{ .deleted = 0, .more = true, .orphans_left = 0, .orphans_taken = 0, .in_progress = false, .orphans_cursor = "c" };
    st = .{};
    for (0..10) |i| try std.testing.expectEqual(Step{ .again = 0 }, nextStep(walking, &st, 1 + i));
    // A deletion resets everything; 8 answers that moved nothing stop it.
    const stuck: V = .{ .deleted = 0, .more = true, .orphans_left = 0, .orphans_taken = 0, .in_progress = false, .orphans_cursor = "" };
    const some: V = .{ .deleted = 3, .more = true, .orphans_left = 0, .orphans_taken = 0, .in_progress = false, .orphans_cursor = "" };
    st = .{};
    for (0..7) |i| try std.testing.expectEqual(Step{ .again = 0 }, nextStep(stuck, &st, 1 + i));
    try std.testing.expectEqual(Step{ .again = 0 }, nextStep(some, &st, 9));
    for (0..7) |i| try std.testing.expectEqual(Step{ .again = 0 }, nextStep(stuck, &st, 10 + i));
    try std.testing.expectEqual(Step{ .stop = .stuck }, nextStep(stuck, &st, 20));
    // Answers that each take some, for ever: stopped at the call cap.
    st = .{};
    var i: u64 = 0;
    const step = while (i < LoopState.MAX_CALLS + 1) : (i += 1) {
        const got = nextStep(orphans, &st, 1);
        if (got != .again) break got;
    } else Step.done;
    try std.testing.expectEqual(Step{ .stop = .calls }, step);
    try std.testing.expectEqual(LoopState.MAX_CALLS, st.calls);
    // 60 s of answers that deleted nothing, of any kind: stop.
    st = .{};
    _ = nextStep(waiting, &st, 1000);
    try std.testing.expectEqual(Step{ .stop = .waited }, nextStep(walking, &st, 1000 + LoopState.MAX_IDLE_MS));
}
