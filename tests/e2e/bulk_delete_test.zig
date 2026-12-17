//! Bulk deletes of ended runs run by several clients at once: each run
//! goes once, no client stops early, and a leader keeps one batch per
//! owner in flight, so the log takes none twice.

const std = @import("std");
const testing = std.testing;
const stdx = @import("stdx");
const ClusterContext = stdx.testing.ClusterContext;

/// Runs per owner: two full batches.
const RUNS = 126;
const CLIENTS = 4;

/// A CLI command run in the background (`CliRunner.runAsync`'s).
const Async = @typeInfo(@typeInfo(@TypeOf(stdx.testing.CliRunner.runAsync)).@"fn".return_type.?).error_union.payload;

fn roleOf(cluster: *ClusterContext, node: usize) ![]const u8 {
    const out = try cluster.execCaptureOn(node, &.{ "cluster", "status", "-o", "json" });
    defer cluster.allocator.free(out);
    for ([_][]const u8{ "leader", "follower", "replica" }) |role| {
        var buf: [32]u8 = undefined;
        if (std.mem.indexOf(u8, out, try std.fmt.bufPrint(&buf, "\"role\":\"{s}\"", .{role})) != null) return role;
    }
    return "other";
}

/// The term node `node` reports.
fn termOf(cluster: *ClusterContext, node: usize) !u64 {
    const out = try cluster.execCaptureOn(node, &.{ "cluster", "status", "-o", "json" });
    defer cluster.allocator.free(out);
    const start = (std.mem.indexOf(u8, out, "\"term\":") orelse return error.NoTerm) + "\"term\":".len;
    var end = start;
    while (end < out.len and std.ascii.isDigit(out[end])) end += 1;
    return std.fmt.parseInt(u64, out[start..end], 10);
}

fn leaderOf(cluster: *ClusterContext) !usize {
    for (0..100) |_| {
        for (0..cluster.node_count) |i| {
            if (cluster.getServer(i) == null) continue;
            if (std.mem.eql(u8, roleOf(cluster, i) catch continue, "leader")) return i;
        }
        stdx.time.sleep(200 * std.time.ns_per_ms);
    }
    return error.NoLeader;
}

fn taskIdOf(output: []const u8) ?[]const u8 {
    const start = (std.mem.indexOf(u8, output, "Task: ") orelse return null) + "Task: ".len;
    const end = std.mem.indexOfScalarPos(u8, output, start, '\n') orelse output.len;
    return if (end > start) output[start..end] else null;
}

/// The count a runs-delete printed ("Deleted N ended run(s) of …").
fn deletedOf(out: []const u8) ?u64 {
    const start = (std.mem.indexOf(u8, out, "Deleted ") orelse return null) + "Deleted ".len;
    const end = std.mem.indexOfScalarPos(u8, out, start, ' ') orelse return null;
    return std.fmt.parseInt(u64, out[start..end], 10) catch null;
}

/// The first shard row's `field` in `namespace info -o json`, a count.
fn countOf(out: []const u8, comptime field: []const u8) ?u64 {
    const k = "\"" ++ field ++ "\":";
    const start = (std.mem.indexOf(u8, out, k) orelse return null) + k.len;
    var end = start;
    while (end < out.len and std.ascii.isDigit(out[end])) end += 1;
    return std.fmt.parseInt(u64, out[start..end], 10) catch null;
}

/// `RUNS` ended runs of action `action` in `ns`, through node `node`.
fn endRuns(cluster: *ClusterContext, node: usize, ns: []const u8, action: []const u8) !void {
    try cluster.execOn(node, &.{ "action", "register", action, "-n", ns });
    var wb: [32]u8 = undefined;
    const worker = try std.fmt.bufPrint(&wb, "{s}-w", .{action});
    try cluster.execOn(node, &.{ "worker", "register", worker, action, "-n", ns });
    for (0..RUNS) |_| try cluster.execOn(node, &.{ "action", "invoke", action, "{}", "-n", ns });
    for (0..RUNS) |_| {
        const got = try cluster.execCaptureOn(node, &.{ "worker", "await", action, "--worker-id", worker, "--block", "5000", "-n", ns });
        defer cluster.allocator.free(got);
        const task = taskIdOf(got) orelse return error.NoTask;
        try cluster.execOn(node, &.{ "worker", "complete", task, "--worker-id", worker, "-n", ns });
    }
}

/// `ns`'s log bytes on `node`, once no history of its runs is on its way. A
/// delete answers before the drops of its runs' history apply, and a drop
/// applied after the reading would count in the next phase. One answer
/// gives all three counts, so they are from one moment.
fn logBytes(cluster: *ClusterContext, node: usize, ns: []const u8) !u64 {
    for (0..300) |_| {
        const out = try cluster.execCaptureOn(node, &.{ "namespace", "info", ns, "-o", "json" });
        defer cluster.allocator.free(out);
        if (try settledLogBytes(out)) |n| return n;
        stdx.time.sleep(100 * std.time.ns_per_ms);
    }
    return error.HistoryStillOnItsWay;
}

/// The log bytes an info's answer gives, or null with history on its way.
fn settledLogBytes(out: []const u8) !?u64 {
    const landed = countOf(out, "usage_bytes") orelse return error.NoUsage;
    const in_flight = countOf(out, "in_flight_bytes") orelse return error.NoInFlight;
    if (in_flight != landed) return null;
    return countOf(out, "log_bytes") orelse error.NoLogBytes;
}

/// What `clients` concurrent runs-deletes did: deleted in all, whether any
/// stopped early, and the output of one that printed no count, if any,
/// with whether it was refused for leadership (which a retry may meet).
const Outcome = struct {
    deleted: u64,
    early: bool,
    failure: ?[]u8 = null,
    leadership: bool = false,

    fn deinit(o: *Outcome) void {
        if (o.failure) |f| testing.allocator.free(f);
    }
};

fn deleteConcurrently(cluster: *ClusterContext, node: usize, kind: []const u8, ns: []const u8, owner: []const u8, clients: usize) !Outcome {
    var cmds: [CLIENTS]Async = undefined;
    for (cmds[0..clients]) |*c| c.* = try cluster.clis[node].?.runAsync(&.{ kind, "runs-delete", owner, "--ended-before", "9999999999999", "-n", ns });
    var o: Outcome = .{ .deleted = 0, .early = false };
    for (cmds[0..clients]) |c| {
        defer c.deinit();
        var r = try c.waitWithTimeout(120_000);
        defer r.deinit();
        // The CLI exits 0 on a refusal: its output says.
        if (r.stdoutContains("run it again") or r.stderrContains("run it again")) o.early = true;
        o.deleted += deletedOf(r.stdout) orelse {
            if (o.failure == null) o.failure = try std.fmt.allocPrint(testing.allocator, "{s}{s}", .{ r.stdout, r.stderr });
            if (leadershipChanged(r.stdout) or leadershipChanged(r.stderr)) o.leadership = true;
            continue;
        };
    }
    return o;
}

test "e2e/action/cluster: four concurrent runs-delete of one action, sent to the leader, delete every run once, none stops early, and the log takes no batch twice" {
    var cluster = try ClusterContext.initDefault(testing.allocator);
    defer cluster.deinit();
    errdefer cluster.printLogs();
    // A leader that stays put through both phases, or the phases again on
    // new owners: a refusal mid-run ends a client, and the bytes then
    // measure that, not the hold.
    var attempt: usize = 0;
    while (attempt < 3) : (attempt += 1) {
        const leader = try leaderOf(&cluster);
        var nb: [16]u8 = undefined;
        const ns = try std.fmt.bufPrint(&nb, "bd-ns-{d}", .{attempt});
        try cluster.execOn(leader, &.{ "namespace", "create", ns });
        // Equal-length owners: each is in every batch and every drop.
        var ab: [16]u8 = undefined;
        var bb: [16]u8 = undefined;
        const a = try std.fmt.bufPrint(&ab, "act-a{d}", .{attempt});
        const b = try std.fmt.bufPrint(&bb, "act-b{d}", .{attempt});
        try endRuns(&cluster, leader, ns, a);
        try endRuns(&cluster, leader, ns, b);
        // One client: the baseline.
        const term = try termOf(&cluster, leader);
        const before_a = try logBytes(&cluster, leader, ns);
        var one = try deleteConcurrently(&cluster, leader, "action", ns, a, 1);
        defer one.deinit();
        const after_a = try logBytes(&cluster, leader, ns);
        // Four at once.
        var many = try deleteConcurrently(&cluster, leader, "action", ns, b, CLIENTS);
        defer many.deinit();
        const after_b = try logBytes(&cluster, leader, ns);
        if (try settled(&cluster, leader, term, &.{ one, many })) |again| if (again) continue;
        try testing.expectEqual(@as(u64, RUNS), one.deleted);
        try testing.expectEqual(@as(u64, RUNS), many.deleted);
        try testing.expect(!one.early and !many.early);
        var left = try cluster.clis[leader].?.run(&.{ "action", "runs", b, "-n", ns });
        defer left.deinit();
        try testing.expect(!left.stdoutContains("completed"));
        // With the hold, the four take B's runs in the same batches the one
        // took A's in. A duplicate batch adds its entry (apply passes its
        // runs over, so no drops): at least 63 ids and two stamps each.
        const one_delta = after_a - before_a;
        const many_delta = after_b - after_a;
        try testing.expect(many_delta < one_delta + 63 * 18);
        return;
    }
    std.debug.print("leadership moved in each of 3 attempts; no bytes asserted\n", .{});
    return error.LeadershipChurn;
}

/// Whether a refusal says leadership changed under the request: a new or
/// lost leader, not one that is only busy or broken (overloaded, writes
/// stopped, an entry it can't read), which a retry wouldn't fix.
fn leadershipChanged(out: []const u8) bool {
    const changes = [_][]const u8{
        "leader changed",
        "the leader changed",
        "lost leadership",
        "lost the leader",
        "stopped leading",
        "leadership isn't settled",
        "a leader was just elected",
        "electing a leader",
        "a new leader is catching up",
        "still applying what earlier leaders committed",
    };
    for (changes) |c| if (std.mem.indexOf(u8, out, c) != null) return true;
    return false;
}

/// Whether to run a phase again: only when leadership moved under it
/// (the term or the leader changed, or a client was refused for it). A
/// client that printed no count for any other reason fails the test now,
/// with its output. Null when every client finished.
fn settled(cluster: *ClusterContext, leader: usize, term: u64, outcomes: []const Outcome) !?bool {
    const moved = (try leaderOf(cluster)) != leader or (try termOf(cluster, leader)) != term;
    return decide(moved, outcomes);
}

fn decide(moved: bool, outcomes: []const Outcome) !?bool {
    for (outcomes) |o| if (o.failure) |f| {
        if (moved or o.leadership) return true;
        std.debug.print("a runs-delete printed no count, and leadership didn't move:\n{s}\n", .{f});
        return error.ClientRefused;
    };
    if (moved) return true;
    return null;
}

/// `RUNS` ended runs of a new workflow `wf` in `ns`, through node `node`:
/// each started, then cancelled.
fn endWorkflowRuns(cluster: *ClusterContext, node: usize, ns: []const u8, wf: []const u8) !void {
    var yb: [512]u8 = undefined;
    const def = try std.fmt.bufPrint(&yb,
        \\kind: Workflow
        \\name: {s}
        \\version: 1.0.0
        \\start:
        \\  wait_for_signal:
        \\    type: proceed
        \\  transitions:
        \\    success: flo.Completed
        \\
    , .{wf});
    var fb: [64]u8 = undefined;
    const yb_mod = stdx.testing.yaml_builder;
    const path = try yb_mod.writeTempYaml(testing.allocator, def, try std.fmt.bufPrint(&fb, "bulk-delete-{s}.yaml", .{wf}));
    defer yb_mod.cleanupTempFile(testing.allocator, path);
    try cluster.execOn(node, &.{ "workflow", "create", "-f", path, "-n", ns });
    for (0..RUNS) |_| {
        const started = try cluster.execCaptureOn(node, &.{ "workflow", "start", wf, "{}", "-o", "json", "-n", ns });
        defer cluster.allocator.free(started);
        const parsed = try std.json.parseFromSlice(struct { run_id: []const u8 }, testing.allocator, started, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        try cluster.execOn(node, &.{ "workflow", "cancel", parsed.value.run_id, "-n", ns });
    }
}

test "e2e/workflow/cluster: four concurrent runs-delete of one workflow, sent to the leader, delete every run once, none stops early, and the log takes no batch twice" {
    var cluster = try ClusterContext.init(testing.allocator, .{});
    defer cluster.deinit();
    errdefer cluster.printLogs();
    var attempt: usize = 0;
    while (attempt < 3) : (attempt += 1) {
        const leader = try leaderOf(&cluster);
        var nb: [16]u8 = undefined;
        const ns = try std.fmt.bufPrint(&nb, "bdw-ns-{d}", .{attempt});
        try cluster.execOn(leader, &.{ "namespace", "create", ns });
        var ab: [16]u8 = undefined;
        var bb: [16]u8 = undefined;
        const a = try std.fmt.bufPrint(&ab, "wf-a{d}", .{attempt});
        const b = try std.fmt.bufPrint(&bb, "wf-b{d}", .{attempt});
        try endWorkflowRuns(&cluster, leader, ns, a);
        try endWorkflowRuns(&cluster, leader, ns, b);
        const term = try termOf(&cluster, leader);
        const before_a = try logBytes(&cluster, leader, ns);
        var one = try deleteConcurrently(&cluster, leader, "workflow", ns, a, 1);
        defer one.deinit();
        const after_a = try logBytes(&cluster, leader, ns);
        var many = try deleteConcurrently(&cluster, leader, "workflow", ns, b, CLIENTS);
        defer many.deinit();
        const after_b = try logBytes(&cluster, leader, ns);
        if (try settled(&cluster, leader, term, &.{ one, many })) |again| if (again) continue;
        try testing.expectEqual(@as(u64, RUNS), one.deleted);
        try testing.expectEqual(@as(u64, RUNS), many.deleted);
        try testing.expect(!one.early and !many.early);
        try testing.expect(after_b - after_a < after_a - before_a + 63 * 18);
        return;
    }
    return error.LeadershipChurn;
}

/// The shard `name` routes to among `shards`, in namespace `id`.
fn shardOfName(shards: u16, id: @import("src").node.router.NamespaceId, name: []const u8) u16 {
    const router = @import("src").node.router;
    return switch (@import("src").node.layout.Layout.forTest(shards).router(0).route(router.routeNsKey(id, name))) {
        .local => 0,
        .shard => |s| s.shard_id,
    };
}

test "e2e/action/runs-delete: on 12 shards, in a namespace of its own, four concurrent runs-delete of an action off shard 0 delete every run once, and none stops early" {
    const shards = 12;
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = shards } });
    defer ctx.deinit();
    const ns = "bd-many";
    try ctx.exec(&.{ "namespace", "create", ns });
    const first: @import("src").node.router.NamespaceId = .of(16);
    var nb: [16]u8 = undefined;
    const action = blk: {
        var i: usize = 0;
        while (i < 256) : (i += 1) {
            const name = try std.fmt.bufPrint(&nb, "bd-act-{d}", .{i});
            if (shardOfName(shards, first, name) != 0) break :blk name;
        }
        return error.TooFewShards;
    };
    try ctx.exec(&.{ "action", "register", action, "-n", ns });
    try ctx.exec(&.{ "worker", "register", "bd-w", action, "-n", ns });
    for (0..RUNS) |_| try ctx.exec(&.{ "action", "invoke", action, "{}", "-n", ns });
    for (0..RUNS) |_| {
        var got = try ctx.cli.run(&.{ "worker", "await", action, "--worker-id", "bd-w", "--block", "5000", "-n", ns });
        defer got.deinit();
        const task = taskIdOf(got.stdout) orelse return error.NoTask;
        try ctx.exec(&.{ "worker", "complete", task, "--worker-id", "bd-w", "-n", ns });
    }
    var cmds: [CLIENTS]Async = undefined;
    for (&cmds) |*c| c.* = try ctx.cli.runAsync(&.{ "action", "runs-delete", action, "--ended-before", "9999999999999", "-n", ns });
    var deleted: u64 = 0;
    for (cmds) |c| {
        defer c.deinit();
        var r = try c.waitWithTimeout(120_000);
        defer r.deinit();
        try testing.expect(!r.stdoutContains("run it again"));
        deleted += deletedOf(r.stdout) orelse return error.NoCount;
    }
    try testing.expectEqual(@as(u64, RUNS), deleted);
    var info = try ctx.cli.run(&.{ "action", "info", action, "-n", ns });
    defer info.deinit();
    try stdx.testing.assertContains(info, "completed: 0");
}

test "e2e/bulk-delete: a namespace's log bytes are read only once none of its history is on its way" {
    const row = "{{\"shards\":[{{\"shard\":0,\"usage_bytes\":{d},\"in_flight_bytes\":{d},\"log_bytes\":900}}]}}";
    var b: [128]u8 = undefined;
    try testing.expectEqual(@as(?u64, null), try settledLogBytes(try std.fmt.bufPrint(&b, row, .{ 40, 45 })));
    try testing.expectEqual(@as(?u64, 900), try settledLogBytes(try std.fmt.bufPrint(&b, row, .{ 40, 40 })));
    try testing.expectError(error.NoUsage, settledLogBytes("{}"));
}

test "e2e/bulk-delete: a client's refusal counts as leadership moving only when it says leadership changed; any other fails at once" {
    try testing.expect(leadershipChanged("unavailable: leader changed, write not applied — retry"));
    try testing.expect(leadershipChanged("unavailable: lost leadership before commit — write may still apply"));
    try testing.expect(leadershipChanged("unavailable: this node's leadership isn't settled yet — retry"));
    // Mention the leader, and are no change of it.
    for ([_][]const u8{
        "overloaded: too many requests waiting for the leader; this one was not run — retry",
        "unavailable: the leader stopped taking writes (an entry could not reach disk); restart it, then repair",
        "unavailable: the leader can't read that entry right now — retry",
    }) |busy| {
        try testing.expect(!leadershipChanged(busy));
        const f = try testing.allocator.dupe(u8, busy);
        const o: Outcome = .{ .deleted = 0, .early = false, .failure = f, .leadership = leadershipChanged(busy) };
        defer testing.allocator.free(f);
        try testing.expectError(error.ClientRefused, decide(false, &.{o}));
    }
    // A leadership refusal, or leadership seen moving: run it again.
    const lost: Outcome = .{ .deleted = 0, .early = false, .failure = null, .leadership = true };
    try testing.expectEqual(@as(?bool, true), try decide(true, &.{lost}));
    try testing.expectEqual(@as(?bool, null), try decide(false, &.{.{ .deleted = 1, .early = false }}));
}
