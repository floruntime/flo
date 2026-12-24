//! The per-node memory budget on a default single node (no cluster). The
//! shard-0 leader proposes the genesis pool-share and its own row in its tick,
//! the budget derives, and it shows on the dashboard — the single node is the
//! main mode, so the budget has to appear there without a cluster.

const std = @import("std");
const testing = std.testing;
const stdx = @import("stdx");
const src = @import("src");

test "e2e/memory_budget: a single node shows a non-zero budget" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .dashboard_enabled = true, .node_id = 7 },
    });
    defer ctx.deinit();

    var http = try ctx.createDashboardHttp();
    defer http.deinit();

    // The budget derives in the server's own tick after boot (propose → apply
    // → derive), with no client activity, so poll until it appears.
    var budget: i64 = 0;
    var governing: i64 = 0;
    var provisional: i64 = -1;
    var tries: usize = 0;
    while (tries < 100) : (tries += 1) {
        var resp = try http.get("/api/v1/metrics");
        defer resp.deinit();
        try testing.expectEqual(@as(u16, 200), resp.status);

        const parsed = std.json.parseFromSlice(std.json.Value, testing.allocator, resp.body, .{}) catch {
            stdx.time.sleep(50 * std.time.ns_per_ms);
            continue;
        };
        defer parsed.deinit();

        if (parsed.value.object.get("memory_budget")) |mb| {
            budget = mb.object.get("budget_bytes").?.integer;
            governing = mb.object.get("governing_node").?.integer;
            provisional = mb.object.get("provisional_node").?.integer;
            if (budget > 0) break;
        }
        stdx.time.sleep(50 * std.time.ns_per_ms);
    }

    try testing.expect(budget > 0); // the budget appears without a cluster
    try testing.expectEqual(@as(i64, 7), governing); // this node (id 7) is the sole data-holder and governs
    try testing.expectEqual(@as(i64, 0), provisional); // its own row applied, so not provisional
}

/// The node's pool use as the dashboard shows it, and shard 0's.
fn poolUse(http: anytype) !struct { node: i64, shard0: i64 } {
    var resp = try http.get("/api/v1/metrics");
    defer resp.deinit();
    const parsed = try std.json.parseFromSlice(std.json.Value, testing.allocator, resp.body, .{});
    defer parsed.deinit();
    const mb = parsed.value.object.get("memory_budget").?;
    const by_shard = mb.object.get("pool_use_by_shard").?.array.items;
    return .{ .node = mb.object.get("pool_use_bytes").?.integer, .shard0 = by_shard[0].integer };
}

test "e2e/memory_budget: the pool's use rises with what a client writes and falls when it deletes it" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .dashboard_enabled = true },
    });
    defer ctx.deinit();
    var http = try ctx.createDashboardHttp();
    defer http.deinit();

    const keys = 50;
    const value: []const u8 = &@as([2000]u8, @splat('v'));
    var key_buf: [32]u8 = undefined;
    const before = (try poolUse(http)).node;
    for (0..keys) |i| try ctx.exec(&.{ "kv", "set", try std.fmt.bufPrint(&key_buf, "pool-{d}", .{i}), value });

    // Published each tick: poll until the writes show.
    var during: i64 = 0;
    for (0..100) |_| {
        during = (try poolUse(http)).node;
        if (during >= before + keys * value.len) break;
        stdx.time.sleep(50 * std.time.ns_per_ms);
    }
    try testing.expect(during >= before + keys * value.len);

    for (0..keys) |i| try ctx.exec(&.{ "kv", "delete", try std.fmt.bufPrint(&key_buf, "pool-{d}", .{i}) });
    // A delete frees the value: what's left is the tombstones, far less.
    var after: i64 = during;
    for (0..100) |_| {
        after = (try poolUse(http)).node;
        if (after < before + keys * value.len / 4) break;
        stdx.time.sleep(50 * std.time.ns_per_ms);
    }
    try testing.expect(after < before + keys * value.len / 4);
    // The node's figure is its shards', summed.
    const now = try poolUse(http);
    try testing.expect(now.node >= now.shard0);
}

test "e2e/memory_budget: each shard binds its equal share of the budget" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .dashboard_enabled = true, .shards = 4 },
    });
    defer ctx.deinit();
    var http = try ctx.createDashboardHttp();
    defer http.deinit();

    // Each shard's leader binds once shard 0 has recorded a clean budget, in
    // the server's own ticks: poll until every shard shows a share.
    var bound = false;
    for (0..100) |_| {
        var resp = try http.get("/api/v1/metrics");
        defer resp.deinit();
        const parsed = std.json.parseFromSlice(std.json.Value, testing.allocator, resp.body, .{}) catch {
            stdx.time.sleep(50 * std.time.ns_per_ms);
            continue;
        };
        defer parsed.deinit();
        const mb = parsed.value.object.get("memory_budget").?.object;
        const budget = mb.get("budget_bytes").?.integer;
        const shares = mb.get("shares").?.array.items;
        try testing.expectEqual(@as(usize, 4), shares.len);
        var all = budget > 0;
        for (shares) |sh| {
            const share = sh.object.get("share_bytes") orelse {
                // Unbound says so, and claims no share.
                try testing.expectEqualStrings("off: no budget bound", sh.object.get("enforcement").?.string);
                all = false;
                continue;
            };
            try testing.expectEqual(@divFloor(budget, @as(i64, @intCast(shares.len))), share.integer);
            try testing.expect(!sh.object.get("over_share").?.bool);
        }
        if (all) {
            bound = true;
            break;
        }
        stdx.time.sleep(50 * std.time.ns_per_ms);
    }
    try testing.expect(bound);
}

/// Whether a CLI run's output says its write was past its shard's share.
fn pastShare(r: anytype) bool {
    return std.mem.indexOf(u8, r.stdout, "would pass its share") != null or std.mem.indexOf(u8, r.stderr, "would pass its share") != null;
}

test "e2e/memory_budget: past its share a shard refuses a write, takes a delete, and takes writes again once under" {
    // The faults binary binds this share in place of the budget's.
    const env: []const [2][]const u8 = &.{.{ src.node.test_faults.SHARE_ENV, "262144" }};
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .dashboard_enabled = true, .metrics_enabled = true, .faults = true },
        .env = env,
    });
    defer ctx.deinit();
    var http = try ctx.createDashboardHttp();
    defer http.deinit();
    // Bound in the server's own ticks: wait for the share to show.
    for (0..100) |_| {
        var resp = try http.get("/api/v1/metrics");
        defer resp.deinit();
        if (std.mem.indexOf(u8, resp.body, "\"share_bytes\":262144") != null) break;
        stdx.time.sleep(50 * std.time.ns_per_ms);
    } else return error.ShareNeverBound;

    const value: []const u8 = &@as([2000]u8, @splat('v'));
    var key_buf: [32]u8 = undefined;
    var taken: usize = 0;
    var refused = false;
    while (taken < 400) : (taken += 1) {
        var r = try ctx.execResult(&.{ "kv", "set", try std.fmt.bufPrint(&key_buf, "fill-{d}", .{taken}), value });
        defer r.deinit();
        if (pastShare(r)) {
            refused = true;
            break;
        }
    }
    try testing.expect(refused);
    // 256 KiB of 2 KiB values, with what the node holds besides.
    try testing.expect(taken > 50 and taken < 130);
    // Nothing of the refused write is kept.
    {
        var r = try ctx.execResult(&.{ "kv", "get", try std.fmt.bufPrint(&key_buf, "fill-{d}", .{taken}) });
        defer r.deinit();
        try testing.expect(std.mem.indexOf(u8, r.stdout, "vvvv") == null);
    }
    // A delete over the share is taken, and frees room for the next write.
    for (0..4) |i| try ctx.exec(&.{ "kv", "delete", try std.fmt.bufPrint(&key_buf, "fill-{d}", .{i}) });
    var r = try ctx.execResult(&.{ "kv", "set", try std.fmt.bufPrint(&key_buf, "fill-{d}", .{taken}), value });
    defer r.deinit();
    try testing.expect(!pastShare(r));
    var got = try ctx.execResult(&.{ "kv", "get", try std.fmt.bufPrint(&key_buf, "fill-{d}", .{taken}) });
    defer got.deinit();
    try testing.expect(std.mem.indexOf(u8, got.stdout, "vvvv") != null);
    // The refusal is counted.
    var metrics = try ctx.createMetricsHttp();
    defer metrics.deinit();
    var resp = try metrics.get("/metrics");
    defer resp.deinit();
    try testing.expect(std.mem.indexOf(u8, resp.body, "flo_shard_memory_refusals_total{shard_id=\"0\"} 1\n") != null);
}

test "e2e/memory_budget: past its share a shard takes a stream alter that adds retention, and its use falls, while a stream create is refused" {
    const env: []const [2][]const u8 = &.{.{ src.node.test_faults.SHARE_ENV, "262144" }};
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .dashboard_enabled = true, .faults = true },
        .env = env,
    });
    defer ctx.deinit();
    var http = try ctx.createDashboardHttp();
    defer http.deinit();
    for (0..100) |_| {
        var resp = try http.get("/api/v1/metrics");
        defer resp.deinit();
        if (std.mem.indexOf(u8, resp.body, "\"share_bytes\":262144") != null) break;
        stdx.time.sleep(50 * std.time.ns_per_ms);
    } else return error.ShareNeverBound;

    // A stream with appends and no retention, then the shard filled.
    for (0..40) |_| try ctx.exec(&.{ "stream", "append", "keep", "a-record-the-user-no-longer-needs" });
    const value: []const u8 = &@as([2000]u8, @splat('v'));
    var key_buf: [32]u8 = undefined;
    var refused = false;
    for (0..400) |i| {
        var r = try ctx.execResult(&.{ "kv", "set", try std.fmt.bufPrint(&key_buf, "fill-{d}", .{i}), value });
        defer r.deinit();
        if (pastShare(r)) {
            refused = true;
            break;
        }
    }
    try testing.expect(refused);
    // Then small writes, till not even one fits: a stream's create adds more.
    refused = false;
    for (0..400) |i| {
        var r = try ctx.execResult(&.{ "kv", "set", try std.fmt.bufPrint(&key_buf, "tight-{d}", .{i}), "small" });
        defer r.deinit();
        if (pastShare(r)) {
            refused = true;
            break;
        }
    }
    try testing.expect(refused);

    // A new stream would grow the shard: refused.
    {
        var r = try ctx.execResult(&.{ "stream", "create", "more", "--retention-count", "2" });
        defer r.deinit();
        try testing.expect(pastShare(r));
    }
    // Retention on the stream it holds is how the user frees memory: taken.
    const at_share = (try poolUse(http)).node;
    {
        var r = try ctx.execResult(&.{ "stream", "alter", "keep", "--retention-count", "2", "--output", "json" });
        defer r.deinit();
        try testing.expect(!pastShare(r));
        try testing.expect(r.contains("\"status\":\"altered\""));
    }
    // The retention duty removes all but two appends: the use falls.
    var after = at_share;
    for (0..200) |_| {
        after = (try poolUse(http)).node;
        if (after < at_share) break;
        stdx.time.sleep(50 * std.time.ns_per_ms);
    }
    try testing.expect(after < at_share);
}

test "e2e/memory_budget: past its share a shard refuses a workflow's create, keeping nothing of it" {
    const env: []const [2][]const u8 = &.{.{ src.node.test_faults.SHARE_ENV, "262144" }};
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .dashboard_enabled = true, .faults = true },
        .env = env,
    });
    defer ctx.deinit();
    var http = try ctx.createDashboardHttp();
    defer http.deinit();
    for (0..100) |_| {
        var resp = try http.get("/api/v1/metrics");
        defer resp.deinit();
        if (std.mem.indexOf(u8, resp.body, "\"share_bytes\":262144") != null) break;
        stdx.time.sleep(50 * std.time.ns_per_ms);
    } else return error.ShareNeverBound;

    // Definitions of 4 KiB each, till a shard holding them is full.
    const pad: []const u8 = &@as([4000]u8, @splat('x'));
    var name_buf: [32]u8 = undefined;
    var file_buf: [48]u8 = undefined;
    var refused_name: ?[]const u8 = null;
    var taken: usize = 0;
    while (taken < 400) : (taken += 1) {
        const name = try std.fmt.bufPrint(&name_buf, "mbwf-{d:0>4}", .{taken});
        const yaml = try std.fmt.allocPrint(testing.allocator, "kind: Workflow\nname: {s}\nversion: 1.0.0\nstart:\n  run: \"@actions/validate\"\n  transitions:\n    success: flo.Completed\n    failure: flo.Failed\n# {s}\n", .{ name, pad });
        defer testing.allocator.free(yaml);
        const path = try stdx.testing.writeTempYaml(testing.allocator, yaml, try std.fmt.bufPrint(&file_buf, "memory-budget-{s}.yaml", .{name}));
        defer stdx.testing.cleanupTempFile(testing.allocator, path);
        var r = try ctx.execResult(&.{ "workflow", "create", "-f", path });
        defer r.deinit();
        if (pastShare(r)) {
            // Refused with its status and reason, not only the text.
            try testing.expectEqual(@as(u8, 3), r.exit_code);
            try testing.expect(r.stderrContains("[limit/memory_budget]"));
            refused_name = name;
            break;
        }
    }
    try testing.expect(refused_name != null);
    try testing.expect(taken > 10);
    // The refused definition isn't kept; the first is.
    var list = try ctx.execResult(&.{ "workflow", "list" });
    defer list.deinit();
    try testing.expect(std.mem.indexOf(u8, list.stdout, refused_name.?) == null);
    try testing.expect(std.mem.indexOf(u8, list.stdout, "mbwf-0000") != null);
}

test "e2e/memory_budget: past its share a shard holds a run's child, its parent waits rather than fails, and the child runs once memory frees" {
    const env: []const [2][]const u8 = &.{.{ src.node.test_faults.SHARE_ENV, "262144" }};
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .dashboard_enabled = true, .faults = true },
        .env = env,
    });
    defer ctx.deinit();
    var http = try ctx.createDashboardHttp();
    defer http.deinit();
    for (0..100) |_| {
        var resp = try http.get("/api/v1/metrics");
        defer resp.deinit();
        if (std.mem.indexOf(u8, resp.body, "\"share_bytes\":262144") != null) break;
        stdx.time.sleep(50 * std.time.ns_per_ms);
    } else return error.ShareNeverBound;

    // A child that ends on its own, and a parent that calls it once told to.
    const kid = "kind: Workflow\nname: mb-kid\nversion: 1.0.0\nstart:\n  wait_for_signal:\n    type: go\n    timeout_ms: 100\n    on_timeout: flo.Completed\n  transitions:\n    success: flo.Completed\n";
    const par = "kind: Workflow\nname: mb-par\nversion: 1.0.0\nstart:\n  wait_for_signal:\n    type: go\n  transitions:\n    success: call\nsteps:\n  call:\n    run: \"@workflow/mb-kid\"\n    transitions:\n      success: flo.Completed\n      failure: flo.Failed\n";
    for ([_][2][]const u8{ .{ kid, "memory-budget-kid.yaml" }, .{ par, "memory-budget-par.yaml" } }) |d| {
        const path = try stdx.testing.writeTempYaml(testing.allocator, d[0], d[1]);
        defer stdx.testing.cleanupTempFile(testing.allocator, path);
        try ctx.exec(&.{ "workflow", "create", "-f", path });
    }
    try ctx.exec(&.{ "workflow", "start", "mb-par", "{}", "--run-id", "mb-par-1" });

    // Fill the shard to its share.
    const value: []const u8 = &@as([2000]u8, @splat('v'));
    var key_buf: [32]u8 = undefined;
    var filled: usize = 0;
    while (filled < 400) : (filled += 1) {
        var r = try ctx.execResult(&.{ "kv", "set", try std.fmt.bufPrint(&key_buf, "wfill-{d}", .{filled}), value });
        defer r.deinit();
        if (pastShare(r)) break;
    }
    try testing.expect(filled < 400);
    // Then small writes, so less room is left than a run's start takes,
    // whatever the bytes before it came to.
    while (filled < 800) : (filled += 1) {
        var r = try ctx.execResult(&.{ "kv", "set", try std.fmt.bufPrint(&key_buf, "wfill-{d}", .{filled}), "v" });
        defer r.deinit();
        if (pastShare(r)) break;
    }
    try testing.expect(filled < 800);
    // A new run is refused there, with its status and reason.
    {
        var r = try ctx.execResult(&.{ "workflow", "start", "mb-kid", "{}", "--run-id", "mb-refused" });
        defer r.deinit();
        try testing.expectEqual(@as(u8, 3), r.exit_code);
        try testing.expect(r.stderrContains("[limit/memory_budget]"));
    }
    // The parent goes on to its call: the child is held, the parent waits.
    try ctx.exec(&.{ "workflow", "signal", "mb-par-1", "--type", "go" });
    var held = false;
    for (0..100) |_| {
        var h = try ctx.execResult(&.{ "workflow", "history", "mb-par-1" });
        defer h.deinit();
        try testing.expect(std.mem.indexOf(u8, h.stdout, "child_refused") == null);
        if (std.mem.indexOf(u8, h.stdout, "call_held_over_budget") != null) {
            held = true;
            break;
        }
        stdx.time.sleep(50 * std.time.ns_per_ms);
    }
    try testing.expect(held);
    // Memory frees: asked again, the child runs and ends, and so does the
    // parent.
    for (0..filled) |i| try ctx.exec(&.{ "kv", "delete", try std.fmt.bufPrint(&key_buf, "wfill-{d}", .{i}) });
    if (!try statusIs(ctx, "default", "mb-par-1", "completed")) return error.RunNeverCompleted;
}

test "e2e/memory_budget: past its share a shard refuses a signal, but takes one that wakes its run" {
    const env: []const [2][]const u8 = &.{.{ src.node.test_faults.SHARE_ENV, "262144" }};
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .dashboard_enabled = true, .faults = true },
        .env = env,
    });
    defer ctx.deinit();
    var http = try ctx.createDashboardHttp();
    defer http.deinit();
    for (0..100) |_| {
        var resp = try http.get("/api/v1/metrics");
        defer resp.deinit();
        if (std.mem.indexOf(u8, resp.body, "\"share_bytes\":262144") != null) break;
        stdx.time.sleep(50 * std.time.ns_per_ms);
    } else return error.ShareNeverBound;

    const wf = "kind: Workflow\nname: mb-wait\nversion: 1.0.0\nstart:\n  wait_for_signal:\n    type: go\n  transitions:\n    success: flo.Completed\n";
    const path = try stdx.testing.writeTempYaml(testing.allocator, wf, "memory-budget-wait.yaml");
    defer stdx.testing.cleanupTempFile(testing.allocator, path);
    try ctx.exec(&.{ "workflow", "create", "-f", path });
    try ctx.exec(&.{ "workflow", "start", "mb-wait", "{}", "--run-id", "mb-wait-1" });
    // It waits on "go" before the shard fills.
    var waiting = false;
    for (0..100) |_| {
        var h = try ctx.execResult(&.{ "workflow", "history", "mb-wait-1" });
        defer h.deinit();
        if (std.mem.indexOf(u8, h.stdout, "waiting_for_signal") != null) {
            waiting = true;
            break;
        }
        stdx.time.sleep(50 * std.time.ns_per_ms);
    }
    try testing.expect(waiting);

    const value: []const u8 = &@as([2000]u8, @splat('v'));
    var key_buf: [32]u8 = undefined;
    var filled: usize = 0;
    while (filled < 400) : (filled += 1) {
        var r = try ctx.execResult(&.{ "kv", "set", try std.fmt.bufPrint(&key_buf, "sfill-{d}", .{filled}), value });
        defer r.deinit();
        if (pastShare(r)) break;
    }
    try testing.expect(filled < 400);
    // One it doesn't wait for, larger than a fill value, so past the share
    // whatever room the last fill left: refused, with its status and reason.
    {
        const payload = "{\"p\":\"" ++ @as([4000]u8, @splat('p')) ++ "\"}";
        var r = try ctx.execResult(&.{ "workflow", "signal", "mb-wait-1", "--type", "other", "--payload", payload });
        defer r.deinit();
        try testing.expectEqual(@as(u8, 3), r.exit_code);
        try testing.expect(r.stderrContains("[limit/memory_budget]"));
    }
    // The one it waits for, as large: past the share too, but it wakes the
    // run, so the slack takes it, and the run ends.
    {
        const payload = "{\"p\":\"" ++ @as([4000]u8, @splat('p')) ++ "\"}";
        var r = try ctx.execResult(&.{ "workflow", "signal", "mb-wait-1", "--type", "go", "--payload", payload });
        defer r.deinit();
        try testing.expectEqual(@as(u8, 0), r.exit_code);
    }
    var done = false;
    for (0..100) |_| {
        var h = try ctx.execResult(&.{ "workflow", "history", "mb-wait-1" });
        defer h.deinit();
        if (std.mem.indexOf(u8, h.stdout, "signal_matched") != null) {
            done = true;
            break;
        }
        stdx.time.sleep(50 * std.time.ns_per_ms);
    }
    try testing.expect(done);
}

/// A workflow `wf` in `ns` whose runs wait for a signal, and a run of it
/// started then cancelled: one completed run. Returns the run's start
/// result, or null when the start was refused (its result in `refused`).
fn endOneRun(ctx: *stdx.testing.TestContext, ns: []const u8, wf: []const u8, refused: *?stdx.testing.CommandResult, ids: *std.ArrayList([]u8)) !bool {
    var r = try ctx.execResult(&.{ "workflow", "start", wf, "{}", "-o", "json", "-n", ns });
    if (r.exit_code != 0) {
        refused.* = r;
        return false;
    }
    defer r.deinit();
    const parsed = try std.json.parseFromSlice(struct { run_id: []const u8 }, testing.allocator, r.stdout, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    try ctx.exec(&.{ "workflow", "cancel", parsed.value.run_id, "-n", ns });
    try ids.append(testing.allocator, try testing.allocator.dupe(u8, parsed.value.run_id));
    return true;
}

fn createWaitingWorkflow(ctx: *stdx.testing.TestContext, ns: []const u8, wf: []const u8) !void {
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
    const path = try stdx.testing.writeTempYaml(testing.allocator, def, try std.fmt.bufPrint(&fb, "completed-share-{s}-{s}.yaml", .{ ns, wf }));
    defer stdx.testing.cleanupTempFile(testing.allocator, path);
    try ctx.exec(&.{ "workflow", "create", "-f", path, "-n", ns });
}

test "e2e/memory_budget: a namespace at its run limit is refused memory_share on a start, and another at the full run budget too, each told which; data writes are taken; the refusals survive a restart, and deletes let both start again" {
    const env: []const [2][]const u8 = &.{.{ src.node.test_faults.SHARE_ENV, "262144" }};
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .dashboard_enabled = true, .metrics_enabled = true, .faults = true },
        .env = env,
    });
    defer ctx.deinit();
    var http = try ctx.createDashboardHttp();
    defer http.deinit();
    for (0..100) |_| {
        var resp = try http.get("/api/v1/metrics");
        defer resp.deinit();
        if (std.mem.indexOf(u8, resp.body, "\"share_bytes\":262144") != null) break;
        stdx.time.sleep(50 * std.time.ns_per_ms);
    } else return error.ShareNeverBound;
    try ctx.exec(&.{ "namespace", "create", "heavy" });
    try ctx.exec(&.{ "namespace", "create", "light" });
    try createWaitingWorkflow(ctx, "heavy", "hw");
    try createWaitingWorkflow(ctx, "light", "lw");

    var ids: std.ArrayList([]u8) = .empty;
    defer {
        for (ids.items) |id| testing.allocator.free(id);
        ids.deinit(testing.allocator);
    }
    var refused: ?stdx.testing.CommandResult = null;
    defer if (refused) |*r| r.deinit();
    // A third of the share is the shard's run budget; a share this small
    // is one namespace's whole limit: tens of runs.
    while (ids.items.len < 400) if (!try endOneRun(ctx, "heavy", "hw", &refused, &ids)) break;
    const r = refused orelse return error.NeverRefused;
    try testing.expectEqual(@as(u8, 3), r.exit_code);
    try testing.expect(r.stderrContains("[limit/memory_share]"));
    try testing.expect(r.stderrContains("delete runs to start more"));
    try testing.expect(ids.items.len > 10);
    // Another namespace, the budget full, is told so, with no figure.
    var light = try ctx.execResult(&.{ "workflow", "start", "lw", "{}", "-n", "light" });
    defer light.deinit();
    try testing.expectEqual(@as(u8, 3), light.exit_code);
    try testing.expect(light.stderrContains("[limit/memory_share]"));
    try testing.expect(light.stderrContains("memory for runs is full: delete runs or retry later"));
    try testing.expect(!light.stderrContains("bytes"));
    // Data writes are the gate's, not the runs': both namespaces' land.
    for ([_][]const u8{ "heavy", "light" }) |ns| {
        try ctx.exec(&.{ "kv", "set", "k", "v", "-n", ns });
        var got = try ctx.execResult(&.{ "kv", "get", "k", "-n", ns });
        defer got.deinit();
        try testing.expect(std.mem.indexOf(u8, got.stdout, "v") != null);
    }
    // The operator sees the shard's figures, the two refusals apart, and
    // the namespace's own on the admin socket.
    {
        var metrics = try ctx.createMetricsHttp();
        defer metrics.deinit();
        // Refreshed on the shard's tick: asked until it shows.
        for (0..100) |i| {
            var resp = try metrics.get("/status");
            defer resp.deinit();
            if (std.mem.indexOf(u8, resp.body, "\"namespaces\":1,\"refused_at_limit\":1,\"refused_full\":1}") != null) break;
            if (i == 99) {
                std.debug.print("status: {s}\n", .{resp.body});
                return error.RunsMemoryNeverShown;
            }
            stdx.time.sleep(50 * std.time.ns_per_ms);
        }
        var info = try ctx.execResult(&.{ "namespace", "info", "heavy", "-o", "json", "--config", ctx.server.config_file });
        defer info.deinit();
        try testing.expect(std.mem.indexOf(u8, info.stdout, "\"runs_bytes\":0") == null);
        try testing.expect(std.mem.indexOf(u8, info.stdout, "\"runs_bytes\":") != null);
    }
    // Restarted, the runs' charge is rebuilt from the log: still refused.
    try ctx.restartServer();
    var after = try ctx.execResult(&.{ "workflow", "start", "hw", "{}", "-n", "heavy" });
    defer after.deinit();
    try testing.expect(after.stderrContains("[limit/memory_share]"));
    // Deletes bring it under: it starts again, and so does the other.
    for (ids.items[0..8]) |id| try ctx.exec(&.{ "workflow", "run-delete", id, "-n", "heavy" });
    var again = try ctx.execResult(&.{ "workflow", "start", "hw", "{}", "-n", "heavy" });
    defer again.deinit();
    try testing.expectEqual(@as(u8, 0), again.exit_code);
    var light_again = try ctx.execResult(&.{ "workflow", "start", "lw", "{}", "-n", "light" });
    defer light_again.deinit();
    try testing.expectEqual(@as(u8, 0), light_again.exit_code);
}

/// The shard `name` routes to among `shards`, in the first namespace made.
fn shardOf(shards: u16, name: []const u8) u16 {
    if (shards == 1) return 0;
    const router = src.node.layout.Layout.forTest(shards).router(0);
    return switch (router.route(src.node.router.routeNsKey(src.namespace_table.FIRST_ALLOCATED, name))) {
        .local => 0,
        .shard => |sh| sh.shard_id,
    };
}

/// The first `prefix`-N on shard `at` if given, else on none of `not` nor
/// shard 0; on one shard, the first.
fn nameAt(buf: []u8, prefix: []const u8, shards: u16, at: ?u16, not: []const u16) ![]const u8 {
    var i: usize = 0;
    while (true) : (i += 1) {
        const name = try std.fmt.bufPrint(buf, "{s}{d}", .{ prefix, i });
        if (shards == 1) return name;
        const s = shardOf(shards, name);
        if (at) |want| {
            if (s == want) return name;
            continue;
        }
        if (s == 0) continue;
        for (not) |n| {
            if (n == s) break;
        } else return name;
    }
}

fn createDef(ctx: *stdx.testing.TestContext, ns: []const u8, yaml: []const u8, name: []const u8) !void {
    var fb: [256]u8 = undefined;
    const path = try stdx.testing.writeTempYaml(testing.allocator, yaml, try std.fmt.bufPrint(&fb, "share-wait-{s}.yaml", .{name}));
    defer stdx.testing.cleanupTempFile(testing.allocator, path);
    try ctx.exec(&.{ "workflow", "create", "-f", path, "-n", ns });
}

/// Polls `run`'s history in `ns` until it shows `what`.
fn historyHas(ctx: *stdx.testing.TestContext, ns: []const u8, run: []const u8, what: []const u8) !bool {
    for (0..300) |_| {
        var h = try ctx.execResult(&.{ "workflow", "history", run, "-n", ns });
        defer h.deinit();
        if (std.mem.indexOf(u8, h.stdout, what) != null) return true;
        stdx.time.sleep(100 * std.time.ns_per_ms);
    }
    return false;
}

/// How many runs of `wf` in `ns` the server lists.
fn runsOfWf(ctx: *stdx.testing.TestContext, ns: []const u8, wf: []const u8) !usize {
    var r = try ctx.execResult(&.{ "workflow", "list-runs", "--workflow", wf, "--limit", "1000", "-n", ns, "-o", "json" });
    defer r.deinit();
    return std.mem.count(u8, r.stdout, "\"run_id\"");
}

/// The task id `worker await` printed, if it printed one: its action's
/// name is part of it.
fn taskOf(out: []const u8) ?[]const u8 {
    const start = (std.mem.indexOf(u8, out, "Task: ") orelse return null) + "Task: ".len;
    const end = std.mem.indexOfScalarPos(u8, out, start, '\n') orelse out.len;
    return if (end > start and end - start <= 512) out[start..end] else null;
}

/// Polls `run`'s status in `ns` until its status line is `want`.
fn statusIs(ctx: *stdx.testing.TestContext, ns: []const u8, run: []const u8, want: []const u8) !bool {
    var wb: [48]u8 = undefined;
    const needle = try std.fmt.bufPrint(&wb, "Status:   {s}\n", .{want});
    for (0..300) |_| {
        var st = try ctx.execResult(&.{ "workflow", "status", run, "-n", ns });
        defer st.deinit();
        if (std.mem.indexOf(u8, st.stdout, needle) != null) return true;
        stdx.time.sleep(100 * std.time.ns_per_ms);
    }
    return false;
}

/// The node's count of calls asked for again.
fn callRetries(ctx: *stdx.testing.TestContext) !u64 {
    var metrics = try ctx.createMetricsHttp();
    defer metrics.deinit();
    var resp = try metrics.get("/metrics");
    defer resp.deinit();
    const tag = "\nflo_workflow_action_call_retries_total ";
    const at = std.mem.indexOf(u8, resp.body, tag) orelse return error.NoRetryMetric;
    const rest = resp.body[at + tag.len ..];
    return std.fmt.parseInt(u64, rest[0 .. std.mem.indexOfScalar(u8, rest, '\n') orelse rest.len], 10);
}

/// A workflow's call to an action and a parent's child, each answered
/// over_quota while its target's shard holds its namespace at its run
/// limit, wait, said once, and go on after runs are deleted, asked again a
/// bounded number of times; a schedule held at the limit fires after.
fn waitsAtShare(shards: u16) !void {
    const env: []const [2][]const u8 = &.{.{ src.node.test_faults.SHARE_ENV, "262144" }};
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        // A message to another shard goes once its write is on disk: with
        // the default, at the next flush, up to a second each way. Some
        // twenty calls in a row would take up to 40 s.
        .server = .{ .dashboard_enabled = true, .metrics_enabled = true, .faults = true, .shards = @intCast(shards), .durability = if (shards > 1) .sync else .async_flush },
        .env = env,
    });
    defer ctx.deinit();
    var http = try ctx.createDashboardHttp();
    defer http.deinit();
    for (0..100) |_| {
        var resp = try http.get("/api/v1/metrics");
        defer resp.deinit();
        if (std.mem.indexOf(u8, resp.body, "\"share_bytes\":262144") != null) break;
        stdx.time.sleep(50 * std.time.ns_per_ms);
    } else return error.ShareNeverBound;
    const ns = "sw-ns";
    try ctx.exec(&.{ "namespace", "create", ns });

    // The targets, a filler on each target's shard, and the callers on
    // shards of their own. The targets' names are long, so a run of one is
    // the larger: the room the last filler leaves never fits it.
    const long = comptime stdx.repeat("-a-long-name", 14);
    var ab: [200]u8 = undefined;
    const act = try nameAt(&ab, "sw-act" ++ long ++ "-", shards, null, &.{});
    var kb: [200]u8 = undefined;
    const kid = try nameAt(&kb, "sw-kid" ++ long ++ "-", shards, null, &.{shardOf(shards, act)});
    var fab: [16]u8 = undefined;
    const fill_a = try nameAt(&fab, "sw-fa-", shards, shardOf(shards, act), &.{});
    var fkb: [16]u8 = undefined;
    const fill_k = try nameAt(&fkb, "sw-fk-", shards, shardOf(shards, kid), &.{});
    var cb: [16]u8 = undefined;
    const caller = try nameAt(&cb, "sw-caller-", shards, null, &.{ shardOf(shards, act), shardOf(shards, kid) });
    var pb: [16]u8 = undefined;
    const parent = try nameAt(&pb, "sw-par-", shards, null, &.{ shardOf(shards, act), shardOf(shards, kid), shardOf(shards, caller) });
    var sb: [16]u8 = undefined;
    const sched = try nameAt(&sb, "sw-sched-", shards, shardOf(shards, act), &.{});
    try ctx.exec(&.{ "action", "register", act, "-n", ns });
    var y: [5][1024]u8 = undefined;
    try createDef(ctx, ns, try std.fmt.bufPrint(&y[0], "kind: Workflow\nname: {s}\nversion: 1.0.0\nstart:\n  wait_for_signal:\n    type: go\n    timeout_ms: 100\n    on_timeout: flo.Completed\n  transitions:\n    success: flo.Completed\n", .{kid}), kid);
    try createDef(ctx, ns, try std.fmt.bufPrint(&y[1], "kind: Workflow\nname: {s}\nversion: 1.0.0\nstart:\n  wait_for_signal:\n    type: go\n  transitions:\n    success: call\nsteps:\n  call:\n    run: \"@actions/{s}\"\n    transitions:\n      success: flo.Completed\n      failure: flo.Failed\n", .{ caller, act }), caller);
    try createDef(ctx, ns, try std.fmt.bufPrint(&y[2], "kind: Workflow\nname: {s}\nversion: 1.0.0\nstart:\n  wait_for_signal:\n    type: go\n  transitions:\n    success: call\nsteps:\n  call:\n    run: \"@workflow/{s}\"\n    transitions:\n      success: flo.Completed\n      failure: flo.Failed\n", .{ parent, kid }), parent);
    try createWaitingWorkflow(ctx, ns, fill_a);
    if (!std.mem.eql(u8, fill_k, fill_a)) try createWaitingWorkflow(ctx, ns, fill_k);
    // A workflow on each target's shard that ends by itself, and one whose
    // step calls it again and again.
    var lb: [2][2][16]u8 = undefined;
    var loops: [2][]const u8 = undefined;
    for ([_][]const u8{ act, kid }, &lb, &loops, 0..) |target, *bufs, *loop, i| {
        const called = try nameAt(&bufs[0], if (i == 0) "sw-ea-" else "sw-ek-", shards, shardOf(shards, target), &.{});
        loop.* = try nameAt(&bufs[1], if (i == 0) "sw-la-" else "sw-lk-", shards, null, &.{ shardOf(shards, act), shardOf(shards, kid) });
        var eb: [512]u8 = undefined;
        try createDef(ctx, ns, try std.fmt.bufPrint(&eb, "kind: Workflow\nname: {s}\nversion: 1.0.0\nstart:\n  wait_for_signal:\n    type: go\n    timeout_ms: 20\n    on_timeout: flo.Completed\n  transitions:\n    success: flo.Completed\n", .{called}), called);
        try createDef(ctx, ns, try std.fmt.bufPrint(&eb, "kind: Workflow\nname: {s}\nversion: 1.0.0\nstart:\n  wait_for_signal:\n    type: go\n  transitions:\n    success: call\nsteps:\n  call:\n    run: \"@workflow/{s}\"\n    transitions:\n      success: call\n      failure: flo.Failed\n", .{ loop.*, called }), loop.*);
        var ib: [16]u8 = undefined;
        try ctx.exec(&.{ "workflow", "start", loop.*, "{}", "--run-id", try std.fmt.bufPrint(&ib, "sw-loop-{d}", .{i}), "-n", ns });
    }
    // The callers' runs, started before their shards could fill.
    try ctx.exec(&.{ "workflow", "start", caller, "{}", "--run-id", "sw-call-1", "-n", ns });
    try ctx.exec(&.{ "workflow", "start", parent, "{}", "--run-id", "sw-par-1", "-n", ns });

    // Each target's shard filled with runs as far as starts may.
    var ids: std.ArrayList([]u8) = .empty;
    defer {
        for (ids.items) |id| testing.allocator.free(id);
        ids.deinit(testing.allocator);
    }
    for ([_][]const u8{ fill_a, fill_k }) |filler| {
        var refused: ?stdx.testing.CommandResult = null;
        defer if (refused) |*r| r.deinit();
        var n: usize = 0;
        while (n < 400) : (n += 1) if (!try endOneRun(ctx, ns, filler, &refused, &ids)) break;
        const r = refused orelse return error.NeverRefused;
        try testing.expect(r.stderrContains("[limit/memory_share]"));
    }
    // No more starts, but a workflow's calls still run, to the limit itself.
    for ([_][]const u8{ "sw-loop-0", "sw-loop-1" }) |run| {
        try ctx.exec(&.{ "workflow", "signal", run, "--type", "go", "-n", ns });
        if (!try historyHas(ctx, ns, run, "call_held_over_quota")) return error.CallsNeverHeld;
        // On one shard the first fills it for both.
        if (shards > 1 or std.mem.eql(u8, run, "sw-loop-0")) if (!try historyHas(ctx, ns, run, "child_completed")) return error.CallNeverRan;
        try ctx.exec(&.{ "workflow", "cancel", run, "-n", ns });
    }
    // A schedule on the action's shard: held there, it starts nothing.
    try createDef(ctx, ns, try std.fmt.bufPrint(&y[3], "kind: Workflow\nname: {s}\nversion: 1.0.0\nschedule:\n  interval: 200\nstart:\n  wait_for_signal:\n    type: never\n  transitions:\n    success: flo.Completed\n", .{sched}), sched);

    const retries_before = try callRetries(ctx);
    try ctx.exec(&.{ "workflow", "signal", "sw-call-1", "--type", "go", "-n", ns });
    try ctx.exec(&.{ "workflow", "signal", "sw-par-1", "--type", "go", "-n", ns });
    // Both wait, said once, with the share's words; neither fails.
    for ([_][]const u8{ "sw-call-1", "sw-par-1" }) |run| {
        if (!try historyHas(ctx, ns, run, "call_held_over_quota")) return error.NotHeld;
        var h = try ctx.execResult(&.{ "workflow", "history", run, "-n", ns });
        defer h.deinit();
        try testing.expectEqual(@as(usize, 1), std.mem.count(u8, h.stdout, "call_held_over_quota"));
        try testing.expect(std.mem.indexOf(u8, h.stdout, "bytes of runs, the most it may hold and start another") != null);
        var st = try ctx.execResult(&.{ "workflow", "status", run, "-n", ns });
        defer st.deinit();
        try testing.expect(std.mem.indexOf(u8, st.stdout, "failed") == null);
    }
    stdx.time.sleep(1000 * std.time.ns_per_ms);
    try testing.expectEqual(@as(usize, 0), try runsOfWf(ctx, ns, sched));

    // Each asks again once, 5 s after its hold, and is held again.
    var first: u64 = 0;
    for (0..150) |_| {
        first = try callRetries(ctx) - retries_before;
        if (first >= 2) break;
        stdx.time.sleep(100 * std.time.ns_per_ms);
    }
    try testing.expectEqual(@as(u64, 2), first);
    // The quota raised: an ease, on every shard, that frees no share room.
    // It wakes neither call: no retry until their next backoff, 10 s on.
    var qb: [32]u8 = undefined;
    try ctx.exec(&.{ "namespace", "alter", ns, "--history-quota", try std.fmt.bufPrint(&qb, "{d}", .{@as(u64, 1) << 40}), "--config", ctx.server.config_file });
    stdx.time.sleep(4000 * std.time.ns_per_ms);
    try testing.expectEqual(@as(u64, 2), try callRetries(ctx) - retries_before);
    for ([_][]const u8{ "sw-call-1", "sw-par-1" }) |run| {
        var h = try ctx.execResult(&.{ "workflow", "history", run, "-n", ns });
        defer h.deinit();
        try testing.expectEqual(@as(usize, 1), std.mem.count(u8, h.stdout, "call_held_over_quota"));
        try testing.expect(std.mem.indexOf(u8, h.stdout, "call_started") == null);
    }

    // Deleted: each goes on, on its backoff, and the schedule fires.
    for (ids.items) |id| try ctx.exec(&.{ "workflow", "run-delete", id, "-n", ns });
    if (!try historyHas(ctx, ns, "sw-par-1", "child_completed")) return error.ChildNeverRan;
    // Only now: one that sends no heartbeats is soon given no work.
    try ctx.exec(&.{ "worker", "register", "sw-w", act, "-n", ns });
    var task_buf: [512]u8 = undefined;
    var task: ?[]const u8 = null;
    for (0..60) |_| {
        var got = try ctx.execResult(&.{ "worker", "await", act, "--worker-id", "sw-w", "--block", "1000", "-n", ns });
        defer got.deinit();
        if (taskOf(got.stdout)) |t| {
            @memcpy(task_buf[0..t.len], t);
            task = task_buf[0..t.len];
            break;
        }
    }
    try ctx.exec(&.{ "worker", "complete", task orelse return error.CallNeverRan, "--worker-id", "sw-w", "-n", ns });
    for ([_][]const u8{ "sw-call-1", "sw-par-1" }) |run| {
        if (!try statusIs(ctx, ns, run, "completed")) return error.RunNeverCompleted;
    }
    var fired = false;
    for (0..50) |_| {
        if (try runsOfWf(ctx, ns, sched) > 0) {
            fired = true;
            break;
        }
        stdx.time.sleep(100 * std.time.ns_per_ms);
    }
    try testing.expect(fired);
    // Asked again on a doubling backoff from 5 s: a few times each, never
    // in a loop.
    // Each asks on its backoff alone, at 5, 15 and 35 s after its hold,
    // until one goes on: two or three asks each, never a loop.
    const retries = try callRetries(ctx) - retries_before;
    if (retries < 4 or retries > 6) std.debug.print("call retries while held: {d}\n", .{retries});
    try testing.expect(retries >= 4 and retries <= 6);
}

test "e2e/memory_budget: a call and a child held at their namespace's run limit wait over_quota, said once, and go on after runs are deleted; a held schedule fires" {
    try waitsAtShare(1);
}

test "e2e/memory_budget: on 12 shards, a call and a child whose targets' shards hold the namespace at its run limit wait over_quota and go on after runs are deleted; a held schedule fires" {
    try waitsAtShare(12);
}
