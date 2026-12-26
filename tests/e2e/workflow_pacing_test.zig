//! A workflow run's steps are paced: a run that loops takes 64 laps a
//! second by default, past a first 16 at once, and one held at its pace for
//! two minutes of paced time ends failed, saying why. A run and every run
//! it calls share one bucket. A definition may raise its rate up to
//! the server's `max_lap_rate`, and may bound its steps (`max_steps`).
//! The fault binary's window is 2 s, so its tests see the failure.

const std = @import("std");
const testing = std.testing;
const stdx = @import("stdx");
const keyed = @import("helpers/keyed.zig");
const router = @import("src").node.router;

const SHARDS = 12;
const NS = "pace";
/// The first namespace a server creates gets this id.
const FIRST_NS: router.NamespaceId = .of(16);

fn shardOf(name: []const u8) u16 {
    return switch (@import("src").node.layout.Layout.forTest(SHARDS).router(0).route(router.routeNsKey(FIRST_NS, name))) {
        .local => 0,
        .shard => |s| s.shard_id,
    };
}

/// A name in `NS` from `stem` on `shard`, or off shard 0 when null.
fn nameOn(buf: []u8, stem: []const u8, shard: ?u16) ![]const u8 {
    var i: usize = 0;
    while (i < 4096) : (i += 1) {
        const name = try std.fmt.bufPrint(buf, "{s}{d}", .{ stem, i });
        const s = shardOf(name);
        if (if (shard) |want| s == want else s != 0) return name;
    }
    return error.TooFewShards;
}

/// A loop with no worker, both at 16 laps a second so a slow lap still
/// passes its pace: `par` calls `kid`, which calls a workflow that
/// doesn't exist and fails; `par` calls it again. All three names share
/// one shard off shard 0 (the first `par` name the router puts off shard
/// 0 among 12, shard 9 at this writing), so a lap crosses no shard and
/// runs well past its pace.
const Loop = struct {
    nb: [3][32]u8 = undefined,
    par: []const u8 = "",
    kid: []const u8 = "",

    fn make(self: *Loop, ctx: *stdx.testing.TestContext, stem: []const u8, extra: []const u8) !void {
        var sb: [16]u8 = undefined;
        self.par = try nameOn(&self.nb[0], try std.fmt.bufPrint(&sb, "{s}p", .{stem}), null);
        const shard = shardOf(self.par);
        self.kid = try nameOn(&self.nb[1], try std.fmt.bufPrint(&sb, "{s}k", .{stem}), shard);
        const none = try nameOn(&self.nb[2], "none", shard);
        var db: [1024]u8 = undefined;
        try create(ctx, try std.fmt.bufPrint(&db,
            \\{{"kind":"Workflow","name":"{s}","version":"1.0.0","lap_rate":16,"start":{{"run":"@workflow/{s}","transitions":{{"success":"flo.Completed","failure":"flo.Failed","target_not_found":"flo.Failed"}}}}}}
        , .{ self.kid, none }), "e2e-pace-kid.yaml");
        var eb: [128]u8 = undefined;
        try create(ctx, try loopDef(&db, self.par, self.kid, try std.fmt.bufPrint(&eb, "\"lap_rate\":16,{s}", .{extra})), "e2e-pace-par.yaml");
    }
};

fn loopDef(buf: []u8, name: []const u8, kid: []const u8, extra: []const u8) ![]const u8 {
    return std.fmt.bufPrint(buf,
        \\{{"kind":"Workflow","name":"{s}","version":"1.0.0",{s}
        \\"start":{{"run":"@workflow/{s}","transitions":{{"success":"flo.Completed","failure":"again"}}}},
        \\"steps":{{"again":{{"run":"@workflow/{s}","transitions":{{"success":"flo.Completed","failure":"again"}}}}}}}}
    , .{ name, extra, kid, kid });
}

fn create(ctx: *stdx.testing.TestContext, def: []const u8, file: []const u8) !void {
    const path = try stdx.testing.writeTempYaml(testing.allocator, def, file);
    defer stdx.testing.cleanupTempFile(testing.allocator, path);
    try ctx.exec(&.{ "workflow", "create", "-f", path, "-n", NS });
}

/// How many of `event` run `run`'s history holds.
fn eventsOf(ctx: *stdx.testing.TestContext, run: []const u8, event: []const u8) !usize {
    const out = try ctx.execCapture(&.{ "workflow", "history", run, "--limit", "100000", "-o", "json", "-n", NS });
    var needle: [256]u8 = undefined;
    const n = try std.fmt.bufPrint(&needle, "\"{s}\"", .{event});
    return std.mem.count(u8, out, n);
}

/// How long a test waits for a run to end at the window. The fault
/// binary's window is 2 s; this debug binary, beside other e2e on a loaded
/// machine, can take several times that. A run that ends returns at once,
/// so the margin costs a passing test nothing.
const END_WAIT_MS: u64 = 30_000;
/// A call tree's window ends later: each level's laps wait on its own.
const TREE_END_WAIT_MS: u64 = 60_000;

/// Whether every run these tests sample must reach its rate. CI sets
/// FLO_E2E_REQUIRE_PACE=1: there a runner too starved to pace fails the
/// test, rather than quietly skip asserting the run's end.
fn paceRequired() bool {
    const v = std.c.getenv("FLO_E2E_REQUIRE_PACE") orelse return false;
    return std.mem.eql(u8, std.mem.span(v), "1");
}

/// The samples not required to reach their rate, even on CI. A lap that
/// crosses shards waits on the sending shard's async flush, about a second,
/// before its message goes (2 laps in 3 s), so it can't reach 64 a second
/// until that flush waits less.
const NOT_REQUIRED = [_][]const u8{
    "worker-less spin, target on another shard",
};

/// The split every end-at-window test takes. Only laps put off count
/// toward the window, so a run slower than its rate never reaches it: its
/// caller asserts the ceiling first, always, then asserts the end only if
/// the sample shows the run at its rate (`got` of `want`). Says which
/// branch ran. Where `required`, and `what` isn't in `NOT_REQUIRED`, the
/// slow branch fails under `paceRequired`.
fn reachedPace(what: []const u8, got: usize, want: usize, required: bool) !bool {
    const reached = got >= want;
    const exempt = for (NOT_REQUIRED) |n| {
        if (std.mem.startsWith(u8, what, n)) break true;
    } else false;
    std.debug.print("{s}: {d} in the sample, {d} at its rate: {s}{s}\n", .{ what, got, want, if (reached) "at its rate, end asserted" else "below its rate, end NOT asserted", if (exempt) " (not required)" else "" });
    if (!reached and required and !exempt and paceRequired()) return error.TooSlowToPace;
    return reached;
}

/// What a run at `rate` laps a second takes in `ms`, past a first `burst`
/// at once, with a quarter's slack for the sample's edges and a busy runner.
fn atRate(burst: usize, rate: usize, ms: usize) usize {
    return burst + rate * ms * 3 / 4 / 1000;
}

/// Runs `case` on a fresh server. Under `paceRequired`, a case whose sample
/// fell short of its rate (`TooSlowToPace`) runs once more on another, and
/// fails only if that one falls short too: a busy runner gets a second
/// sample, while a lap that stalls again fails both.
fn twice(config: stdx.testing.TestContext.Config, comptime case: fn (*stdx.testing.TestContext) anyerror!void) !void {
    for (0..2) |attempt| {
        var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, config);
        defer ctx.deinit();
        try ctx.exec(&.{ "namespace", "create", NS });
        case(ctx) catch |err| {
            if (err == error.TooSlowToPace and attempt == 0) {
                std.debug.print("below its rate: once more, on a fresh server\n", .{});
                continue;
            }
            return err;
        };
        return;
    }
}

/// The times `event` was logged in `run`'s history, oldest first.
fn stampsOf(ctx: *stdx.testing.TestContext, run: []const u8, event: []const u8, out: []i64) ![]i64 {
    const json = try ctx.execCapture(&.{ "workflow", "history", run, "--limit", "100000", "-o", "json", "-n", NS });
    var needle: [256]u8 = undefined;
    const n = try std.fmt.bufPrint(&needle, "\"type\":\"{s}\"", .{event});
    var got: usize = 0;
    var at: usize = 0;
    while (std.mem.indexOfPos(u8, json, at, n)) |i| {
        const k = "\"timestamp\":";
        const t = (std.mem.indexOfPos(u8, json, i, k) orelse break) + k.len;
        var end = t;
        while (end < json.len and (std.ascii.isDigit(json[end]) or json[end] == '-')) end += 1;
        if (got == out.len) break;
        out[got] = try std.fmt.parseInt(i64, json[t..end], 10);
        got += 1;
        at = end;
    }
    return out[0..got];
}

/// The median of the gaps between `stamps` past the first `skip`.
fn medianGap(stamps: []const i64, skip: usize, buf: []i64) i64 {
    if (stamps.len < skip + 2) return -1;
    const gaps = buf[0 .. stamps.len - skip - 1];
    for (gaps, 0..) |*g, i| g.* = stamps[skip + i + 1] - stamps[skip + i];
    std.mem.sort(i64, gaps, {}, std.sort.asc(i64));
    return gaps[gaps.len / 2];
}

/// When `run`'s last stretch opened (`steps_paced`), and when it failed.
fn windowOf(ctx: *stdx.testing.TestContext, run: []const u8) !Window {
    var pb: [64]i64 = undefined;
    const paced = try stampsOf(ctx, run, "steps_paced", &pb);
    var fb: [4]i64 = undefined;
    const failed = try stampsOf(ctx, run, "workflow_failed", &fb);
    if (paced.len == 0 or failed.len == 0) return error.NoWindow;
    return .{ .opened = paced[paced.len - 1], .ended = failed[0] };
}

const Window = struct {
    opened: i64,
    ended: i64,

    fn wall(w: Window) i64 {
        return w.ended - w.opened;
    }

    /// Whether it ended about when its length says. One that ended late
    /// with a server stall in it says nothing: a lap the stall made late on
    /// its own isn't paced, nor are those after it while the bucket it
    /// filled lasts, so they all lengthen it. Nothing excuses an early end.
    fn judge(w: Window, stamps: []const i64, rate: usize) enum { on_time, stalled, wrong } {
        if (w.wall() < WINDOW_MS - WINDOW_MS / 4) return .wrong;
        if (w.wall() <= WINDOW_WALL_MAX_MS) return .on_time;
        return if (w.stalledMs(stamps, rate) >= STALL_MS) .stalled else .wrong;
    }

    /// How far past their pace its late laps came, in all.
    fn stalledMs(w: Window, stamps: []const i64, rate: usize) i64 {
        const due: i64 = @intCast(1000 / rate);
        var late: i64 = 0;
        var last = w.opened;
        for (stamps) |at| {
            if (at <= w.opened or at > w.ended) continue;
            if (at - last > lateGap(rate)) late += at - last - due;
            last = at;
        }
        if (w.ended - last > lateGap(rate)) late += w.ended - last - due;
        return late;
    }
};

/// The fault binary's window, and how far past it in wall time its end
/// may come once every lap is put off and taken when due. The stretch's
/// first lap counts the gap before it, so the end may come a lap early.
const WINDOW_MS: i64 = 2_000;
const WINDOW_WALL_MAX_MS: i64 = WINDOW_MS * 6 / 5;
/// Late laps adding up to this much are a stall: a slow disk's flush holds
/// a server for several times it.
const STALL_MS: i64 = 100;

/// A gap past this is a lap later than its pace.
fn lateGap(rate: usize) i64 {
    return @divFloor(@as(i64, @intCast(1000 / rate)) * 13, 10) + 3;
}

/// Whether `run`'s laps past its first 32 came about 1000/`rate` ms apart:
/// every lap put off and taken when due, so its paced time keeps step with
/// the wall clock. A lap that comes later on its own isn't paced and adds
/// nothing to the window.
fn everyLapPaced(stamps: []const i64, rate: usize) bool {
    var gb: [4096]i64 = undefined;
    if (stamps.len < 40 or stamps.len > gb.len) return false;
    const gaps = gb[0 .. stamps.len - 33];
    for (gaps, 0..) |*g, i| g.* = stamps[33 + i] - stamps[32 + i];
    std.mem.sort(i64, gaps, {}, std.sort.asc(i64));
    const due: i64 = @intCast(1000 / rate);
    return gaps[gaps.len / 2] >= @divFloor(due * 9, 10) and gaps[gaps.len * 9 / 10] <= lateGap(rate);
}

/// The end of a run at its rate, at the window; and, if every lap was put
/// off and the server didn't stall, about when the window's length says.
/// Under `paceRequired` both must hold.
fn endsAtWindow(ctx: *stdx.testing.TestContext, run: []const u8, lap_event: []const u8, rate: usize) !void {
    try testing.expect(try waitFor(ctx, &.{ "workflow", "status", run, "-n", NS }, "failed", END_WAIT_MS));
    var sb: [4096]i64 = undefined;
    const stamps = try stampsOf(ctx, run, lap_event, &sb);
    const window = try windowOf(ctx, run);
    const wall = window.wall();
    if (everyLapPaced(stamps, rate)) {
        try endsOnTime(run, window, stamps, rate);
    } else {
        std.debug.print("{s}: not every lap put off (a lap slower than its pace on its own), window ended {d} ms after it opened: its length NOT asserted\n", .{ run, wall });
        if (paceRequired()) return error.TooSlowToPace;
    }
}

/// `window`'s length asserted, unless the server stalled in it.
fn endsOnTime(what: []const u8, window: Window, stamps: []const i64, rate: usize) !void {
    const got = window.judge(stamps, rate);
    std.debug.print("{s}: at its pace, its {d} ms window ended {d} ms after it opened, {d} ms of late laps in it: {t}\n", .{ what, WINDOW_MS, window.wall(), window.stalledMs(stamps, rate), got });
    switch (got) {
        .on_time => {},
        .stalled => if (paceRequired()) return error.TooSlowToPace,
        .wrong => return error.WindowWrongLength,
    }
}

test "e2e/workflow_pacing: a window that ends late is excused only by a server stall in it, and one that ends early by nothing" {
    var at: [64]i64 = undefined;
    const S = struct {
        /// Laps 62 ms apart, the tenth `late` ms later, for `ms`.
        fn laps(buf: []i64, ms: i64, late: i64) struct { []const i64, Window } {
            var now: i64 = 1_000;
            var n: usize = 0;
            while (now + 62 <= 1_000 + ms) : (n += 1) {
                now += if (n == 10) 62 + late else 62;
                buf[n] = now;
            }
            return .{ buf[0..n], .{ .opened = 1_000, .ended = buf[n - 1] } };
        }
    };
    for ([_]struct { ms: i64, late: i64, want: []const u8 }{
        .{ .ms = 2_000, .late = 0, .want = "on_time" },
        .{ .ms = 2_300, .late = 370, .want = "on_time" },
        .{ .ms = 2_600, .late = 370, .want = "stalled" },
        .{ .ms = 2_600, .late = 0, .want = "wrong" },
        // Late, but no stall.
        .{ .ms = 2_600, .late = 60, .want = "wrong" },
        .{ .ms = 1_200, .late = 370, .want = "wrong" },
    }) |c| {
        const stamps, const window = S.laps(&at, c.ms, c.late);
        try testing.expectEqualStrings(c.want, @tagName(window.judge(stamps, 16)));
    }
}

fn waitFor(ctx: *stdx.testing.TestContext, args: []const []const u8, expected: []const u8, within_ms: u64) !bool {
    const start = stdx.time.monotonicMs();
    while (true) {
        var r = try ctx.cli.run(args);
        defer r.deinit();
        if (r.stdoutContains(expected)) return true;
        if (stdx.time.monotonicMs() - start >= within_ms) return false;
        stdx.time.sleep(100 * std.time.ns_per_ms);
    }
}

test "e2e/workflow_pacing: on 12 shards, in a namespace of its own, a looping run off shard 0 calls its child at half its rate past its first 8, and goes on" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = SHARDS } });
    defer ctx.deinit();
    try ctx.exec(&.{ "namespace", "create", NS });
    var loop: Loop = .{};
    try loop.make(ctx, "loop", "");
    try ctx.exec(&.{ "workflow", "start", loop.par, "{}", "--run-id", "p1", "-n", NS });
    stdx.time.sleep(3 * std.time.ns_per_s);
    const laps = try eventsOf(ctx, "p1", "step_started");
    // Two charged laps a cycle, the child's first and its ending one; the
    // parent's resume is free: 8 cycles at once, then 8 a second.
    try testing.expect(laps >= 8 + 4);
    try testing.expect(laps <= 8 + 8 * 3 + 8);
    // Said once a stretch: a loop just past its pace may end one and open
    // another.
    try testing.expect(try eventsOf(ctx, "p1", "steps_paced") >= 1);
    // Still going: waiting on its kid between laps, never failed.
    var st = try ctx.cli.run(&.{ "workflow", "status", "p1", "-n", NS });
    defer st.deinit();
    try testing.expect(st.stdoutContains("waiting") or st.stdoutContains("running"));
    try testing.expect(!st.stdoutContains("failed"));
}

test "e2e/workflow_pacing: a run held at its pace for the window ends failed, saying how to change it" {
    // One shard: the loop runs far past its pace, so every lap after the
    // first 16 is paced.
    try twice(.{ .server = .{ .shards = 1, .faults = true } }, heldRunCase);
}

fn heldRunCase(ctx: *stdx.testing.TestContext) !void {
    var loop: Loop = .{};
    try loop.make(ctx, "spin", "");
    try ctx.exec(&.{ "workflow", "start", loop.par, "{}", "--run-id", "s1", "-n", NS });
    stdx.time.sleep(1500 * std.time.ns_per_ms);
    // A cycle at a time (see the 12-shard loop): 8 at once, then 8 a second.
    const laps = try eventsOf(ctx, "s1", "step_started");
    try testing.expect(laps >= 8);
    try testing.expect(laps <= 8 + 8 * 2 + 8);
    // The bar sits barely above what a lap stalled ~100 ms on its call
    // reaches, so the sample hardly tells a stall from a pace: the end below,
    // or `paceRequired` failing the slow branch, is what catches one.
    if (!try reachedPace("held run through its kid", laps, atRate(8, 8, 1500), true)) return;
    try testing.expect(try waitFor(ctx, &.{ "workflow", "status", "s1", "-n", NS }, "failed", END_WAIT_MS));
    // The loop runs through its kid, so its paced time is the kid's: the
    // detail names the kid and both rates.
    const out = try ctx.execCapture(&.{ "workflow", "history", "s1", "--limit", "100000", "-n", NS });
    try testing.expect(std.mem.indexOf(u8, out, "a run it called (") != null);
    try testing.expect(std.mem.indexOf(u8, out, ") stepped at its pace for 2 minutes of paced time; set lap_rate on the workflows in the tree above the loop's rate, or max_steps to bound it") != null);
}

test "e2e/workflow_pacing: a workflow that calls itself grows its chain at its pace, and the chain ends at the window" {
    try twice(.{ .server = .{ .shards = 1, .faults = true } }, chainCase);
}

fn chainCase(ctx: *stdx.testing.TestContext) !void {
    var nb: [32]u8 = undefined;
    const name = try nameOn(&nb, "rec", null);
    var db: [1024]u8 = undefined;
    const def = try std.fmt.bufPrint(&db,
        \\{{"kind":"Workflow","name":"{s}","version":"1.0.0","lap_rate":16,
        \\"start":{{"run":"@workflow/{s}","transitions":{{"success":"flo.Completed","failure":"flo.Failed"}}}}}}
    , .{ name, name });
    try create(ctx, def, "e2e-pace-rec.yaml");
    try ctx.exec(&.{ "workflow", "start", name, "{}", "--run-id", "c0", "-n", NS });
    stdx.time.sleep(1500 * std.time.ns_per_ms);
    // Its links share one bucket: 16 at once, then 16 a second.
    const listed = try ctx.execCapture(&.{ "workflow", "list-runs", "-w", name, "--limit", "1000", "-n", NS });
    const runs = std.mem.count(u8, listed, name) -| 1;
    try testing.expect(runs >= 16);
    try testing.expect(runs <= 16 + 16 * 2 + 8);
    if (!try reachedPace("self-calling chain", runs, atRate(16, 16, 1500), true)) return;
    // At the window its newest link fails, and each failure fails its
    // parent: the first run ends failed.
    try testing.expect(try waitFor(ctx, &.{ "workflow", "status", "c0", "-n", NS }, "failed", END_WAIT_MS));
}

/// A raw `workflow_create` to the server, for its status.
fn rawCreate(ctx: *stdx.testing.TestContext, name: []const u8, def: []const u8, out: []u8) !struct { status: u8, data: []const u8 } {
    const proto = @import("src").protocol.proto;
    const header = proto.RequestHeader.init(proto.OpCode.workflow_create, 7);
    const req: proto.Request = .{ .header = header, .namespace = "", .key = name, .value = def, .options = "" };
    var buf: [4096]u8 = undefined;
    const bytes = try keyed.frame(req, &buf);
    const fd = try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, ctx.getPort(), 1000);
    defer _ = std.c.close(fd);
    _ = std.c.write(fd, bytes.ptr, bytes.len);
    var got: usize = 0;
    var waited: u32 = 0;
    while (waited < 300) : (waited += 1) {
        const rc = std.c.read(fd, out[got..].ptr, out.len - got);
        if (rc > 0) got += @intCast(rc) else if (rc == 0) break;
        if (proto.Response.parse(out[0..got])) |resp| return .{ .status = resp.header.status, .data = if (resp.header.status == 0) resp.data else (try resp.refused()).message } else |_| {}
        stdx.time.sleep(10 * std.time.ns_per_ms);
    }
    return error.NoResponse;
}

test "e2e/workflow_pacing: a lap_rate above the server's max_lap_rate is refused by status, saying both, and nothing is stored" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    const proto = @import("src").protocol.proto;
    var db: [1024]u8 = undefined;
    var out: [4096]u8 = undefined;
    const r = try rawCreate(ctx, "fast", try loopDef(&db, "fast", "kid", "\"lap_rate\":257,"), &out);
    try testing.expectEqual(@backingInt(proto.StatusCode.bad_request), r.status);
    try testing.expectEqualStrings("lap_rate 257 is above this server's max_lap_rate 256", r.data);
    var got = try ctx.cli.run(&.{ "workflow", "get", "fast" });
    defer got.deinit();
    try testing.expect(!got.stdoutContains("\"fast\""));
    // At the ceiling, taken.
    const ok = try rawCreate(ctx, "fast", try loopDef(&db, "fast", "kid", "\"lap_rate\":256,"), &out);
    try testing.expectEqual(@as(u8, 0), ok.status);
}

test "e2e/workflow_pacing: a run past its definition's max_steps ends failed, saying so" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = SHARDS } });
    defer ctx.deinit();
    try ctx.exec(&.{ "namespace", "create", NS });
    var loop: Loop = .{};
    try loop.make(ctx, "most", "\"max_steps\":5,");
    try ctx.exec(&.{ "workflow", "start", loop.par, "{}", "--run-id", "m1", "-n", NS });
    try testing.expect(try waitFor(ctx, &.{ "workflow", "status", "m1", "-n", NS }, "failed", END_WAIT_MS));
    try testing.expectEqual(@as(usize, 1), try eventsOf(ctx, "m1", "the run took its definition's max_steps (5)"));
    try testing.expectEqual(@as(usize, 5), try eventsOf(ctx, "m1", "step_started"));
}

/// The fastest loop with no worker: a run calls a workflow that doesn't
/// exist and, told so, calls it again (`target_not_found` to itself). Each
/// refusal settles its call with no pace to carry back, so the run is paced
/// on its own bucket. On the fault binary the window is 2 s.
fn selfLoopDef(buf: []u8, name: []const u8, none: []const u8) ![]const u8 {
    return selfLoopDefWith(buf, name, none, "");
}

fn selfLoopDefWith(buf: []u8, name: []const u8, none: []const u8, extra: []const u8) ![]const u8 {
    return std.fmt.bufPrint(buf,
        \\{{"kind":"Workflow","name":"{s}","version":"1.0.0",{s}
        \\"start":{{"run":"@workflow/{s}","transitions":{{"success":"flo.Completed","failure":"again","target_not_found":"again"}}}},
        \\"steps":{{"again":{{"run":"@workflow/{s}","transitions":{{"success":"flo.Completed","failure":"again","target_not_found":"again"}}}}}}}}
    , .{ name, extra, none, none });
}

/// Starts the self-loop at `rate` (the default, 64, when null), checks it
/// laps at its pace, not its own speed (an unpaced one takes hundreds a
/// second), and, once at its rate, that the window ends it about when due.
fn workerlessSpin(ctx: *stdx.testing.TestContext, name: []const u8, none: []const u8, rate: ?u32) !void {
    var db: [1024]u8 = undefined;
    var eb: [32]u8 = undefined;
    const extra = if (rate) |r| try std.fmt.bufPrint(&eb, "\"lap_rate\":{d},", .{r}) else "";
    const r: usize = rate orelse 64;
    try create(ctx, try selfLoopDefWith(&db, name, none, extra), "e2e-pace-self.yaml");
    try ctx.exec(&.{ "workflow", "start", name, "{}", "--run-id", "w1", "-n", NS });
    stdx.time.sleep(1500 * std.time.ns_per_ms);
    const laps = try eventsOf(ctx, "w1", "step_started");
    // 16 at once, then `r` a second: never past the rate, and at least
    // the burst and some.
    try testing.expect(laps >= 16 + 8);
    try testing.expect(laps <= 16 + r * 3 / 2 + 8);
    var wb: [64]u8 = undefined;
    if (!try reachedPace(try std.fmt.bufPrint(&wb, "worker-less spin at {d} a second", .{r}), laps, atRate(16, r, 1500), true)) return;
    try endsAtWindow(ctx, "w1", "step_started", r);
    var mb: [256]u8 = undefined;
    const out = try ctx.execCapture(&.{ "workflow", "history", "w1", "--limit", "100000", "-n", NS });
    try testing.expect(std.mem.indexOf(u8, out, try std.fmt.bufPrint(&mb, "the run stepped at its pace ({d} laps a second) for 2 minutes of paced time; set lap_rate above the loop's rate, or max_steps to bound it", .{r})) != null);
}

test "e2e/workflow_pacing: worker-less spin, 1 shard: a run calling a missing workflow on its own target_not_found is held at its lap_rate and ends at the window" {
    try twice(.{ .server = .{ .shards = 1, .faults = true } }, spinOneShardCase);
}

fn spinOneShardCase(ctx: *stdx.testing.TestContext) !void {
    try workerlessSpin(ctx, "selfloop", "no-such-workflow", 16);
}

test "e2e/workflow_pacing: worker-less spin, 12 shards: in a namespace of its own, a run off shard 0 calling a missing workflow on its own target_not_found is held at its lap_rate and ends at the window" {
    try twice(.{ .server = .{ .shards = SHARDS, .faults = true } }, spinShardsCase);
}

fn spinShardsCase(ctx: *stdx.testing.TestContext) !void {
    var nb: [32]u8 = undefined;
    const name = try nameOn(&nb, "self", null);
    // The missing workflow on the run's own shard: a lap crosses no shard.
    var mb: [32]u8 = undefined;
    const none = try nameOn(&mb, "none", shardOf(name));
    try workerlessSpin(ctx, name, none, 16);
}

/// A name in `NS` from `stem` on any shard but `not`.
fn nameOff(buf: []u8, stem: []const u8, not: u16) ![]const u8 {
    var i: usize = 0;
    while (i < 4096) : (i += 1) {
        const name = try std.fmt.bufPrint(buf, "{s}{d}", .{ stem, i });
        if (shardOf(name) != not) return name;
    }
    return error.TooFewShards;
}

test "e2e/workflow_pacing: worker-less spin, 12 shards, target on another shard: in a namespace of its own, a run off shard 0 calling a missing workflow on another shard never laps past its pace, and ends at the window once its laps reach it" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = SHARDS, .faults = true } });
    defer ctx.deinit();
    try ctx.exec(&.{ "namespace", "create", NS });
    var nb: [32]u8 = undefined;
    const name = try nameOn(&nb, "far", null);
    var mb: [32]u8 = undefined;
    const none = try nameOff(&mb, "none", shardOf(name));
    try testing.expect(shardOf(name) != 0);
    try testing.expect(shardOf(none) != shardOf(name));
    var db: [1024]u8 = undefined;
    try create(ctx, try selfLoopDef(&db, name, none), "e2e-pace-far.yaml");
    try ctx.exec(&.{ "workflow", "start", name, "{}", "--run-id", "f1", "-n", NS });
    stdx.time.sleep(3 * std.time.ns_per_s);
    const laps = try eventsOf(ctx, "f1", "step_started");
    // Never past its pace, however fast a cross-shard lap is.
    try testing.expect(laps <= 16 + 64 * 3 + 8);
    // At least a lap back: each waits on the async flush, about a second.
    try testing.expect(laps >= 2);
    var wb: [96]u8 = undefined;
    if (!try reachedPace(try std.fmt.bufPrint(&wb, "worker-less spin, target on another shard (run on shard {d}, target on {d})", .{ shardOf(name), shardOf(none) }), laps, atRate(16, 64, 3000), true)) return;
    try testing.expect(try waitFor(ctx, &.{ "workflow", "status", "f1", "-n", NS }, "failed", END_WAIT_MS));
    const out = try ctx.execCapture(&.{ "workflow", "history", "f1", "--limit", "100000", "-n", NS });
    try testing.expect(std.mem.indexOf(u8, out, "the run stepped at its pace (64 laps a second) for 2 minutes of paced time") != null);
}

fn roleOf(cluster: *stdx.testing.ClusterContext, node: usize) ![]const u8 {
    const out = try cluster.execCaptureOn(node, &.{ "cluster", "status", "-o", "json" });
    defer cluster.allocator.free(out);
    for ([_][]const u8{ "leader", "follower", "replica" }) |role| {
        var buf: [32]u8 = undefined;
        if (std.mem.indexOf(u8, out, try std.fmt.bufPrint(&buf, "\"role\":\"{s}\"", .{role})) != null) return role;
    }
    return "other";
}

fn leaderOf(cluster: *stdx.testing.ClusterContext, not: ?usize) !usize {
    for (0..150) |_| {
        for (0..cluster.node_count) |i| {
            if (not) |n| if (i == n) continue;
            if (cluster.getServer(i) == null) continue;
            if (std.mem.eql(u8, roleOf(cluster, i) catch continue, "leader")) return i;
        }
        stdx.time.sleep(200 * std.time.ns_per_ms);
    }
    return error.NoLeader;
}

/// The laps run `run` took, read on `node`.
fn lapsOn(cluster: *stdx.testing.ClusterContext, node: usize, run: []const u8) !usize {
    const out = try cluster.execCaptureOn(node, &.{ "workflow", "history", run, "--limit", "100000", "-o", "json", "-n", NS });
    defer cluster.allocator.free(out);
    return std.mem.count(u8, out, "\"step_started\"");
}

test "e2e/workflow_pacing/cluster: a paced run survives its leader's death: no burst past its bucket, no lost wake, still paced" {
    var cluster = try stdx.testing.ClusterContext.initDefault(testing.allocator);
    defer cluster.deinit();
    errdefer cluster.printLogs();
    const leader = try leaderOf(&cluster, null);
    try cluster.execOn(leader, &.{ "namespace", "create", NS });
    var db: [1024]u8 = undefined;
    const path = try stdx.testing.writeTempYaml(testing.allocator, try selfLoopDefWith(&db, "selfloop", "no-such-workflow", "\"lap_rate\":16,"), "e2e-pace-cluster.yaml");
    defer stdx.testing.cleanupTempFile(testing.allocator, path);
    try cluster.execOn(leader, &.{ "workflow", "create", "-f", path, "-n", NS });
    try cluster.execOn(leader, &.{ "workflow", "start", "selfloop", "{}", "--run-id", "c1", "-n", NS });
    stdx.time.sleep(2 * std.time.ns_per_s);
    const before = try lapsOn(&cluster, leader, "c1");
    // At its pace already: past its first 16.
    try testing.expect(before >= 16 + 8);
    const killed_at = stdx.time.milliTimestamp();
    cluster.killNode(leader);
    const next = try leaderOf(&cluster, leader);
    stdx.time.sleep(3 * std.time.ns_per_s);
    const after = try lapsOn(&cluster, next, "c1");
    const elapsed_s: usize = @intCast(@divFloor(stdx.time.milliTimestamp() - killed_at, 1000) + 1);
    // No saved-up burst: at most a full bucket more than its pace gave it
    // over the whole gap, failover included.
    try testing.expect(after - before <= 16 + 16 * elapsed_s + 8);
    // No lost wake: still lapping on the new leader, and still paced.
    stdx.time.sleep(2 * std.time.ns_per_s);
    const later = try lapsOn(&cluster, next, "c1");
    try testing.expect(later > after + 8);
    try testing.expect(later - after <= 16 * 3 + 8);
}

/// A kid run of `kid` still going (not failed, cancelled or completed), not
/// in `seen`, from its listing; copied into `out`.
fn liveKid(ctx: *stdx.testing.TestContext, kid: []const u8, seen: []const []const u8, out: []u8) !?[]const u8 {
    const listed = try ctx.execCapture(&.{ "workflow", "list-runs", "-w", kid, "--limit", "1000", "-n", NS });
    var lines = std.mem.splitScalar(u8, listed, '\n');
    rows: while (lines.next()) |line| {
        var cols = std.mem.tokenizeScalar(u8, line, ' ');
        const id = cols.next() orelse continue;
        const wf = cols.next() orelse continue;
        const status = cols.next() orelse continue;
        if (!std.mem.eql(u8, wf, kid)) continue;
        for ([_][]const u8{ "failed", "cancelled", "completed" }) |ended| if (std.mem.eql(u8, status, ended)) continue :rows;
        for (seen) |s| if (std.mem.eql(u8, s, id)) continue :rows;
        @memcpy(out[0..id.len], id);
        return out[0..id.len];
    }
    return null;
}

/// A parent that calls `kid` again whenever it ends; `kid` is the worker-less
/// self-loop, paced on the bucket it inherits. The test cancels each kid
/// about 600 ms into its run, so its parent resumes within a second and adopts
/// the pace the cancel carried back. Paced time then grows across kids until
/// one is ended by its own window, and the parent with it. Whether a cancel's
/// pace reached the parent at all shows in the parent opening a stretch.
/// Returns whether the parent adopted from a cancel.
fn cancelAdopt(ctx: *stdx.testing.TestContext, par: []const u8, kid: []const u8, none: []const u8, assert_end: bool) !bool {
    var db: [1024]u8 = undefined;
    try create(ctx, try selfLoopDefWith(&db, kid, none, "\"lap_rate\":16,"), "e2e-pace-ckid.yaml");
    try create(ctx, try loopDef(&db, par, kid, "\"lap_rate\":16,"), "e2e-pace-cpar.yaml");
    try ctx.exec(&.{ "workflow", "start", par, "{}", "--run-id", "cp1", "-n", NS });
    var ids: [8][64]u8 = undefined;
    var seen: [8][]const u8 = undefined;
    var cancels: usize = 0;
    var adopted = false;
    var first_laps: usize = 0;
    while (cancels < seen.len) {
        // The next kid, as soon as it is listed.
        var waited: usize = 0;
        const id = while (waited < 200) : (waited += 1) {
            if (try liveKid(ctx, kid, seen[0..cancels], &ids[cancels])) |k| break k;
            if (try eventsOf(ctx, "cp1", "workflow_failed") > 0) break null;
            stdx.time.sleep(10 * std.time.ns_per_ms);
        } else null;
        const k = id orelse break;
        seen[cancels] = k;
        stdx.time.sleep(600 * std.time.ns_per_ms);
        if (cancels == 0) first_laps = try eventsOf(ctx, k, "step_started");
        // Ended by its own window meanwhile: nothing to cancel.
        var r = try ctx.cli.run(&.{ "workflow", "cancel", k, "-n", NS });
        r.deinit();
        cancels += 1;
        // Only the first cancel decides it: a later kid ended by its own
        // window opens the stretch too, without a cancel.
        if (cancels == 1) for (0..50) |_| {
            if (try eventsOf(ctx, "cp1", "steps_paced") > 0) {
                adopted = true;
                break;
            }
            stdx.time.sleep(10 * std.time.ns_per_ms);
        };
        if (try eventsOf(ctx, "cp1", "workflow_failed") > 0) break;
    }
    // Some kid ran: else the loop above ended on nothing, and a caller that
    // doesn't require the pace would assert nothing at all.
    try testing.expect(cancels >= 1);
    try testing.expect(first_laps >= 1);
    // The first kid starts from its parent's bucket, less the parent's lap.
    const reached = try reachedPace("cancelled kid's laps before its cancel", first_laps, atRate(15, 16, 600), assert_end);
    if ((assert_end and reached) or adopted) {
        // The first cancel's pace opened the parent's stretch: the kid's
        // paced time crossed through the cancel, its done and the call.
        try testing.expect(adopted);
        try testing.expect(try waitFor(ctx, &.{ "workflow", "status", "cp1", "-n", NS }, "failed", END_WAIT_MS));
        const out = try ctx.execCapture(&.{ "workflow", "history", "cp1", "--limit", "100000", "-n", NS });
        try testing.expect(std.mem.indexOf(u8, out, "a run it called (") != null);
        try testing.expect(std.mem.indexOf(u8, out, ") stepped at its pace for 2 minutes of paced time; set lap_rate on the workflows in the tree above the loop's rate, or max_steps to bound it") != null);
    }
    return adopted;
}

test "e2e/workflow_pacing: a paced child cancelled under its parent carries its pace back: the parent opens its stretch from the cancel, and ends at the window, naming the child" {
    try twice(.{ .server = .{ .shards = 1, .faults = true } }, cancelCase);
}

fn cancelCase(ctx: *stdx.testing.TestContext) !void {
    _ = try cancelAdopt(ctx, "cpar", "ckid", "no-such-workflow", true);
}

test "e2e/workflow_pacing: on 12 shards, a paced child on another shard cancelled under its parent carries its pace back once its parent resumes within a second" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = SHARDS, .faults = true } });
    defer ctx.deinit();
    try ctx.exec(&.{ "namespace", "create", NS });
    var pb: [32]u8 = undefined;
    const par = try nameOn(&pb, "cpar", null);
    var kb: [32]u8 = undefined;
    const kid = try nameOff(&kb, "ckid", shardOf(par));
    // The kid's own loop stays on its shard: only the call and its end cross.
    var nb: [32]u8 = undefined;
    const none = try nameOn(&nb, "none", shardOf(kid));
    try testing.expect(shardOf(par) != 0);
    try testing.expect(shardOf(kid) != shardOf(par));
    // Not required to reach its pace: the kid's end crosses shards, and so
    // waits on the sending shard's async flush, as `NOT_REQUIRED`'s case does.
    const adopted = try cancelAdopt(ctx, par, kid, none, false);
    std.debug.print("cancel carries pace, kid on another shard (parent on shard {d}, kid on {d}): {s}\n", .{ shardOf(par), shardOf(kid), if (adopted) "the parent adopted a cancelled kid's pace: end asserted" else "the parent's resume came a second or more after its call: adoption NOT asserted" });
}

/// A level of the tree: `calls` sequential calls of `next`, then done (or,
/// for the root, round again). A failure below ends it.
fn levelDef(buf: []u8, name: []const u8, next: []const u8, calls: usize, root: bool) ![]const u8 {
    var w: std.Io.Writer = .fixed(buf);
    try w.print("{{\"kind\":\"Workflow\",\"name\":\"{s}\",\"version\":\"1.0.0\",\"lap_rate\":16,\"start\":{{\"run\":\"@workflow/{s}\",\"transitions\":{{\"success\":\"c1\",\"failure\":\"flo.Failed\"}}}},\"steps\":{{", .{ name, next });
    for (1..calls) |i| {
        const after: []const u8 = if (i + 1 < calls) "" else if (root) "c1" else "flo.Completed";
        if (i > 1) try w.writeAll(",");
        if (after.len > 0) {
            try w.print("\"c{d}\":{{\"run\":\"@workflow/{s}\",\"transitions\":{{\"success\":\"{s}\",\"failure\":\"flo.Failed\"}}}}", .{ i, next, after });
        } else {
            try w.print("\"c{d}\":{{\"run\":\"@workflow/{s}\",\"transitions\":{{\"success\":\"c{d}\",\"failure\":\"flo.Failed\"}}}}", .{ i, next, i + 1 });
        }
    }
    try w.writeAll("}}");
    return w.buffered();
}

test "e2e/workflow_pacing: a five-level call tree shares one bucket: its runs start at its pace, and it ends at the window" {
    try twice(.{ .server = .{ .shards = 1, .faults = true } }, treeCase);
}

fn treeCase(ctx: *stdx.testing.TestContext) !void {
    var db: [4096]u8 = undefined;
    // The leaf calls a workflow that doesn't exist and completes.
    try create(ctx,
        \\{"kind":"Workflow","name":"t4","version":"1.0.0","lap_rate":16,"start":{"run":"@workflow/no-such-workflow","transitions":{"success":"flo.Completed","failure":"flo.Completed","target_not_found":"flo.Completed"}}}
    , "e2e-pace-t4.yaml");
    try create(ctx, try levelDef(&db, "t3", "t4", 5, false), "e2e-pace-t3.yaml");
    try create(ctx, try levelDef(&db, "t2", "t3", 6, false), "e2e-pace-t2.yaml");
    try create(ctx, try levelDef(&db, "t1", "t2", 7, false), "e2e-pace-t1.yaml");
    try create(ctx, try levelDef(&db, "t0", "t1", 8, true), "e2e-pace-t0.yaml");
    try ctx.exec(&.{ "workflow", "start", "t0", "{}", "--run-id", "root", "-n", NS });
    stdx.time.sleep(1500 * std.time.ns_per_ms);
    // Every run's first lap is paid from the tree's one bucket: 16 at once,
    // then 16 a second (each level's lap_rate, low so a debug build's tree
    // is past it), across every level. A bucket copied to each child would
    // refill once per copy: such a tree laps without bound and never ends.
    var started: usize = 0;
    for ([_][]const u8{ "t1", "t2", "t3", "t4" }) |wf| {
        const listed = try ctx.execCapture(&.{ "workflow", "list-runs", "-w", wf, "--limit", "1000", "-n", NS });
        started += std.mem.count(u8, listed, wf) -| 1;
    }
    try testing.expect(started >= 16);
    try testing.expect(started <= 16 + 16 * 2 + 8);
    // Most of its runs are leaves, and a leaf spends two laps, its first
    // and its call's answer (a missing workflow reports no pace, so it isn't
    // the free resume): at its rate, runs start at about half of it. As for
    // the held run, the bar is barely above a stalled call's count: the end
    // below, or `paceRequired`, is what catches a stall.
    if (!try reachedPace("call tree, runs started under the root", started, atRate(8, 8, 1500), true)) return;
    // Paced, its time reaches the window, and the root ends.
    try testing.expect(try waitFor(ctx, &.{ "workflow", "status", "root", "-n", NS }, "failed", TREE_END_WAIT_MS));
    try testing.expect(try eventsOf(ctx, "root", "steps_paced") >= 1);
}

test "e2e/workflow_pacing: worker-less spin, lap_rate 16: an explicit rate below the default is taken and held, 16 laps a second, not raised to 64" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 1 } });
    defer ctx.deinit();
    try ctx.exec(&.{ "namespace", "create", NS });
    var db: [1024]u8 = undefined;
    try create(ctx, try selfLoopDefWith(&db, "slow", "no-such-workflow", "\"lap_rate\":16,"), "e2e-pace-slow.yaml");
    try ctx.exec(&.{ "workflow", "start", "slow", "{}", "--run-id", "r16", "-n", NS });
    stdx.time.sleep(1500 * std.time.ns_per_ms);
    const laps = try eventsOf(ctx, "r16", "step_started");
    std.debug.print("worker-less spin: {d} laps in 1.5 s at lap_rate 16\n", .{laps});
    // 16 at once, then 16 a second: ~40, far under the default's ~110.
    try testing.expect(laps >= 16 + 8);
    try testing.expect(laps <= 16 + 16 * 2 + 8);
}

/// A run that waits `ms` for a signal that never comes, and on its timeout
/// waits again: a loop of timers alone, no call.
fn waitLoopDef(buf: []u8, name: []const u8, ms: u32, extra: []const u8) ![]const u8 {
    return std.fmt.bufPrint(buf,
        \\{{"kind":"Workflow","name":"{s}","version":"1.0.0",{s}
        \\"start":{{"wait_for_signal":{{"type":"go","timeout_ms":{d},"on_timeout":"again"}},"transitions":{{"success":"flo.Completed"}}}},
        \\"steps":{{"again":{{"wait_for_signal":{{"type":"go","timeout_ms":{d},"on_timeout":"again"}},"transitions":{{"success":"flo.Completed"}}}}}}}}
    , .{ name, extra, ms, ms });
}

/// Starts a timer loop of `ms` waits at `rate` (the default when null) on
/// the fault binary, and samples it 1.5 s in: never past its rate. Returns
/// its laps by then.
fn timerLoop(ctx: *stdx.testing.TestContext, name: []const u8, ms: u32, rate: ?u32) !usize {
    var db: [1024]u8 = undefined;
    var eb: [32]u8 = undefined;
    const extra = if (rate) |r| try std.fmt.bufPrint(&eb, "\"lap_rate\":{d},", .{r}) else "";
    try create(ctx, try waitLoopDef(&db, name, ms, extra), "e2e-pace-timer.yaml");
    try ctx.exec(&.{ "workflow", "start", name, "{}", "--run-id", name, "-n", NS });
    stdx.time.sleep(1500 * std.time.ns_per_ms);
    const laps = try eventsOf(ctx, name, "signal_timeout");
    try testing.expect(laps <= 16 + @as(usize, rate orelse 64) * 3 / 2 + 8);
    return laps;
}

test "e2e/workflow_pacing: a timer loop at lap_rate 16 laps 16 a second, each lap put off about 62 ms, and ends within 1.2 times its window" {
    try twice(.{ .server = .{ .shards = 1, .faults = true } }, tick16Case);
}

fn tick16Case(ctx: *stdx.testing.TestContext) !void {
    const laps = try timerLoop(ctx, "tick16", 1, 16);
    if (!try reachedPace("1 ms timer loop at 16 a second", laps, atRate(16, 16, 1500), true)) return;
    var sb: [4096]i64 = undefined;
    // The sample comes about 40 laps in, just what `everyLapPaced` needs, so
    // a fast machine can read one short. From 44 on, one late lap doesn't
    // decide it either. The run ends at about 48: only one whose laps come
    // late is still short after 2 s more, and it is judged as it stands.
    const sampled = stdx.time.monotonicMs();
    var stamps = try stampsOf(ctx, "tick16", "signal_timeout", &sb);
    while (stamps.len < 44 and stdx.time.monotonicMs() - sampled < 2_000) {
        stdx.time.sleep(100 * std.time.ns_per_ms);
        stamps = try stampsOf(ctx, "tick16", "signal_timeout", &sb);
    }
    var gb: [4096]i64 = undefined;
    const gap = medianGap(stamps, 32, &gb);
    std.debug.print("1 ms timer loop at 16 a second: median {d} ms between laps past its first 32\n", .{gap});
    // A lap late on its own, on a busy runner, isn't the pace's.
    if (!everyLapPaced(stamps, 16)) return error.TooSlowToPace;
    try testing.expect(gap >= 60 and gap <= 66);
    try testing.expect(try waitFor(ctx, &.{ "workflow", "status", "tick16", "-n", NS }, "failed", END_WAIT_MS));
    // All its laps, not the sample's alone: the stall may come after it.
    try endsOnTime("tick16", try windowOf(ctx, "tick16"), try stampsOf(ctx, "tick16", "signal_timeout", &sb), 16);
}

test "e2e/workflow_pacing: default rate: a timer loop that sets no lap_rate is held at 64 laps a second and ends at the window" {
    try twice(.{ .server = .{ .shards = 1, .faults = true } }, tick64Case);
}

fn tick64Case(ctx: *stdx.testing.TestContext) !void {
    const laps = try timerLoop(ctx, "tick64", 1, null);
    if (!try reachedPace("1 ms timer loop at the default 64 a second", laps, atRate(16, 64, 1500), true)) return;
    try endsAtWindow(ctx, "tick64", "signal_timeout", 64);
    const out = try ctx.execCapture(&.{ "workflow", "history", "tick64", "--limit", "100000", "-n", NS });
    try testing.expect(std.mem.indexOf(u8, out, "the run stepped at its pace (64 laps a second) for 2 minutes of paced time") != null);
}

test "e2e/workflow_pacing: a 5 ms signal wait times out in a few ms, not on the shard's idle wake" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 1 } });
    defer ctx.deinit();
    try ctx.exec(&.{ "namespace", "create", NS });
    var db: [1024]u8 = undefined;
    // Ten waits, all inside the first 16 laps: none is put off. Longer
    // than a debug server's tick, so the loop must sleep to it.
    try create(ctx, try waitLoopDef(&db, "blink", 5, "\"max_steps\":10,"), "e2e-pace-blink.yaml");
    try ctx.exec(&.{ "workflow", "start", "blink", "{}", "--run-id", "b1", "-n", NS });
    try testing.expect(try waitFor(ctx, &.{ "workflow", "status", "b1", "-n", NS }, "failed", END_WAIT_MS));
    var sb: [64]i64 = undefined;
    const stamps = try stampsOf(ctx, "b1", "signal_timeout", &sb);
    try testing.expect(stamps.len >= 8);
    var gb: [64]i64 = undefined;
    const gap = medianGap(stamps, 0, &gb);
    std.debug.print("5 ms wait: median {d} ms between timeouts\n", .{gap});
    // On the shard's 100 ms idle wake it was about 100; a debug server's
    // lap costs about 12 ms of its own.
    try testing.expect(gap >= 5 and gap <= 40);
}

test "e2e/workflow_pacing: a timer loop whose wait is shorter than its pace's lap is paced and ends at the window" {
    try twice(.{ .server = .{ .shards = 1, .faults = true } }, tick20Case);
}

fn tick20Case(ctx: *stdx.testing.TestContext) !void {
    // 20 ms waits against 16 a second's 62 ms lap. On the shard's idle wake
    // such a loop took about 100 ms a lap, under its rate, and ran for ever.
    const laps = try timerLoop(ctx, "tick20", 20, 16);
    if (!try reachedPace("20 ms timer loop at 16 a second", laps, atRate(16, 16, 1500), true)) return;
    try endsAtWindow(ctx, "tick20", "signal_timeout", 16);
}

test "e2e/workflow_pacing: a timer loop whose wait is longer than its pace's lap is never paced and goes on past the window" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 1, .faults = true } });
    defer ctx.deinit();
    try ctx.exec(&.{ "namespace", "create", NS });
    var db: [1024]u8 = undefined;
    // 100 ms waits against 16 a second's 62 ms lap: about 9 laps a second,
    // so its bucket never empties and no lap is put off.
    try create(ctx, try waitLoopDef(&db, "tick100", 100, "\"lap_rate\":16,"), "e2e-pace-tick100.yaml");
    try ctx.exec(&.{ "workflow", "start", "tick100", "{}", "--run-id", "tick100", "-n", NS });
    stdx.time.sleep(5 * std.time.ns_per_s);
    const laps = try eventsOf(ctx, "tick100", "signal_timeout");
    std.debug.print("100 ms timer loop at 16 a second: {d} laps in 5 s\n", .{laps});
    try testing.expect(laps >= 10 and laps <= 10 * 5 + 8);
    try testing.expectEqual(@as(usize, 0), try eventsOf(ctx, "tick100", "steps_paced"));
    var st = try ctx.cli.run(&.{ "workflow", "status", "tick100", "-n", NS });
    defer st.deinit();
    try testing.expect(st.stdoutContains("waiting") or st.stdoutContains("running"));
    try testing.expect(!st.stdoutContains("failed"));
}

test "e2e/workflow_pacing: a child ended by an output too large for its step, under a parent that calls it again, ends failed each time and its parent goes on at its pace" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 1 } });
    defer ctx.deinit();
    try ctx.exec(&.{ "namespace", "create", NS });
    try ctx.exec(&.{ "action", "register", "big", "-n", NS });
    // Its output holds its action's result twice: more than a step can log.
    try create(ctx,
        \\{"kind":"Workflow","name":"bigkid","version":"1.0.0","lap_rate":16,
        \\"output":"{\"a\":\"$.steps.start.output\",\"b\":\"$.steps.start.output\"}",
        \\"start":{"run":"@actions/big","transitions":{"success":"flo.Completed","failure":"flo.Failed"}}}
    , "e2e-pace-bigkid.yaml");
    var db: [1024]u8 = undefined;
    try create(ctx, try loopDef(&db, "bigpar", "bigkid", "\"lap_rate\":16,"), "e2e-pace-bigpar.yaml");
    try ctx.exec(&.{ "workflow", "start", "bigpar", "{}", "--run-id", "bp1", "-n", NS });
    const result = try testing.allocator.alloc(u8, 40_000);
    defer testing.allocator.free(result);
    @memset(result, 'a');
    @memcpy(result[0..6], "{\"x\":\"");
    @memcpy(result[result.len - 2 ..], "\"}");
    const cycles = 3;
    var i: usize = 0;
    while (true) : (i += 1) {
        const listed = try ctx.execCapture(&.{ "workflow", "list-runs", "-w", "bigkid", "--limit", "100", "-n", NS });
        if (std.mem.count(u8, listed, "failed") >= cycles) break;
        if (i > cycles * 4) return error.TooManyTasks;
        var taken = try ctx.cli.run(&.{ "worker", "await", "big", "--worker-id", "w", "--block", "5000", "-n", NS });
        defer taken.deinit();
        const start = std.mem.indexOf(u8, taken.stdout, "Task: ") orelse {
            std.debug.print("no task at {d}: {s}\n{s}\n", .{ i, taken.stdout, try ctx.execCapture(&.{ "workflow", "history", "bp1", "--limit", "100", "-n", NS }) });
            return error.NoTask;
        };
        const line = taken.stdout[start + 6 ..];
        const id = line[0 .. std.mem.indexOfScalar(u8, line, '\n') orelse line.len];
        var done = try ctx.cli.run(&.{ "worker", "complete", id, "--worker-id", "w", "--result", result, "-n", NS });
        defer done.deinit();
        try testing.expectEqual(@as(u8, 0), done.exit_code);
    }
    // Each kid ended too large, and the parent called the next.
    var lb: [8][64]u8 = undefined;
    var seen: [8][]const u8 = undefined;
    var n: usize = 0;
    const listed = try ctx.execCapture(&.{ "workflow", "list-runs", "-w", "bigkid", "--limit", "100", "-n", NS });
    var lines = std.mem.splitScalar(u8, listed, '\n');
    while (lines.next()) |l| {
        if (std.mem.indexOf(u8, l, "failed") == null or n == seen.len) continue;
        var cols = std.mem.tokenizeScalar(u8, l, ' ');
        const id = cols.next() orelse continue;
        @memcpy(lb[n][0..id.len], id);
        seen[n] = lb[n][0..id.len];
        n += 1;
    }
    for (seen[0..n]) |k| {
        const out = try ctx.execCapture(&.{ "workflow", "history", k, "--limit", "1000", "-n", NS });
        try testing.expect(std.mem.indexOf(u8, out, "the run's output: it is over ") != null);
    }
    // The parent goes on: waiting on its next kid, never past its pace.
    const laps = try eventsOf(ctx, "bp1", "step_started");
    try testing.expect(laps >= cycles and laps <= 16 + cycles + 8);
    var st = try ctx.cli.run(&.{ "workflow", "status", "bp1", "-n", NS });
    defer st.deinit();
    try testing.expect(st.stdoutContains("waiting") or st.stdoutContains("running"));
}

/// Counter `name`'s value on the server's /metrics.
fn counterOf(ctx: *stdx.testing.TestContext, name: []const u8) !u64 {
    var http = try ctx.createMetricsHttp();
    defer http.deinit();
    var resp = try http.get("/metrics");
    defer resp.deinit();
    try testing.expectEqual(@as(u16, 200), resp.status);
    var lb: [128]u8 = undefined;
    const line = try std.fmt.bufPrint(&lb, "\n{s} ", .{name});
    const at = std.mem.indexOf(u8, resp.body, line) orelse return error.NoSuchCounter;
    const rest = resp.body[at + line.len ..];
    return std.fmt.parseInt(u64, rest[0 .. std.mem.indexOfScalar(u8, rest, '\n') orelse rest.len], 10);
}

test "e2e/workflow_pacing: /metrics counts the loop turns a run's timer or paced lap cut short and the timers that fired: none idle, both under a 1 ms timer loop" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 1, .metrics_enabled = true } });
    defer ctx.deinit();
    try ctx.exec(&.{ "namespace", "create", NS });
    stdx.time.sleep(500 * std.time.ns_per_ms);
    try testing.expectEqual(@as(u64, 0), try counterOf(ctx, "flo_workflow_step_deadline_wakes_total"));
    try testing.expectEqual(@as(u64, 0), try counterOf(ctx, "flo_workflow_timers_fired_total"));
    const laps = try timerLoop(ctx, "tickm", 1, 16);
    const wakes = try counterOf(ctx, "flo_workflow_step_deadline_wakes_total");
    const fired = try counterOf(ctx, "flo_workflow_timers_fired_total");
    std.debug.print("1 ms timer loop at 16 a second: {d} laps, {d} deadline wakes, {d} timers fired\n", .{ laps, wakes, fired });
    try testing.expect(wakes > 0);
    // Each timeout after the first lap is a timer that fired.
    try testing.expect(fired + 1 >= laps);
}
