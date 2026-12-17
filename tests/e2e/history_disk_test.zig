//! A run's history that has left memory is read back from its sealed
//! segments: a workflow's and an action's, to the end, both ways, over the
//! wire and by the CLI.

const std = @import("std");
const testing = std.testing;
const stdx = @import("stdx");
const src = @import("src");
const proto = src.protocol.proto;
const Client = src.cli_client.Client;
const Response = src.cli_client.Response;
const action_ops = src.protocol.action_ops;
const workflow = src.cli_client.workflow;
const action = src.cli_client.action;

const History = action_ops.op("action.history").response;
const Task = action_ops.Task;
const LIMIT = 1000;
/// Turns of each run, some 100 chunks of history.
const TURNS = 500;
const SIGNAL = "go-" ++ stdx.repeat("x", 200);
const ERROR = stdx.repeat("e", 256);

fn ok(r: Response) !Response {
    var done = r;
    errdefer done.deinit();
    if (done.status != .ok) {
        std.debug.print("refused: {s}\n", .{done.errorMessage()});
        return error.TestRefused;
    }
    return done;
}

fn expectOk(r: Response) !void {
    var done = try ok(r);
    done.deinit();
}

fn historyOf(conn: *Client, comptime family: enum { workflow, action }, run: []const u8, limit: u32, cursor: ?u64, newest_first: bool) !Response {
    return if (family == .workflow)
        workflow.historyPage(conn, "", run, limit, cursor, newest_first)
    else
        conn.call(comptime action_ops.op("action.history"), "", run, .{ .limit = limit, .cursor = cursor, .newest_first = newest_first });
}

const Walked = struct {
    events: std.ArrayList(u64) = .empty,
    pages: usize = 0,
    short: usize = 0,
    turns: usize = 0,
};

/// The run's whole history by its cursor, no page refused: each event as a
/// hash, in the order answered.
fn walk(a: std.mem.Allocator, conn: *Client, comptime family: anytype, run: []const u8, turn: []const u8, newest_first: bool) !Walked {
    var w: Walked = .{};
    errdefer w.events.deinit(a);
    var cursor: ?u64 = null;
    while (true) {
        var r = try ok(try historyOf(conn, family, run, LIMIT, cursor, newest_first));
        defer r.deinit();
        var diag: src.protocol.schema.Diagnostic = .{};
        const page = try History.decodeAll(r.data, &diag);
        try testing.expect(page.events.count > 0);
        var it = page.events.iterator();
        while (try it.next()) |e| {
            if (std.mem.startsWith(u8, e.event_type, "history_")) return error.HistoryLost;
            if (std.mem.eql(u8, e.event_type, turn)) w.turns += 1;
            var h: std.hash.Wyhash = .init(0);
            h.update(e.event_type);
            h.update(e.detail);
            h.update(std.mem.asBytes(&e.timestamp_ms));
            try w.events.append(a, h.final());
        }
        w.pages += 1;
        if (!page.has_more) break;
        if (page.events.count < LIMIT and r.data.len < 128 * 1024) w.short += 1;
        const next = page.cursor orelse return error.NoCursor;
        if (cursor) |was| try testing.expect(if (newest_first) next < was else next > was);
        cursor = next;
    }
    return w;
}

fn expectReadBothWays(conn: *Client, comptime family: anytype, run: []const u8, turn: []const u8) !void {
    const a = testing.allocator;
    var up = try walk(a, conn, family, run, turn, false);
    defer up.events.deinit(a);
    try testing.expectEqual(@as(usize, TURNS), up.turns);
    // Cold: a page ended where what had come back from disk did.
    try testing.expect(up.short > 0);
    var down = try walk(a, conn, family, run, turn, true);
    defer down.events.deinit(a);
    std.mem.reverse(u64, down.events.items);
    try testing.expectEqualSlices(u64, up.events.items, down.events.items);
}

/// One page as the CLI prints it: how many events, and the cursor it gives
/// to go on from, if it says there are more.
fn cliPage(ctx: *stdx.testing.TestContext, run: []const u8, cursor: ?u64, json: bool) !struct { events: usize, next: ?u64 } {
    var cb: [24]u8 = undefined;
    var args: [9][]const u8 = undefined;
    const base: []const []const u8 = if (json)
        &.{ "-o", "json", "action", "history", run, "--limit", "1000" }
    else
        &.{ "action", "history", run, "--limit", "1000" };
    @memcpy(args[0..base.len], base);
    var n = base.len;
    if (cursor) |c| {
        args[n] = "--cursor";
        args[n + 1] = try std.fmt.bufPrint(&cb, "{d}", .{c});
        n += 2;
    }
    var r = try ctx.cli.run(args[0..n]);
    defer r.deinit();
    try stdx.testing.assertSucceeded(r);
    if (json) {
        const p = try std.json.parseFromSlice(std.json.Value, testing.allocator, r.stdout, .{});
        defer p.deinit();
        const o = p.value.object;
        return .{
            .events = o.get("events").?.array.items.len,
            .next = if (o.get("has_more").?.bool) @intCast(o.get("cursor").?.integer) else null,
        };
    }
    var events: usize = 0;
    var more: ?bool = null;
    var next: ?u64 = null;
    var lines = std.mem.splitScalar(u8, r.stdout, '\n');
    while (lines.next()) |line| {
        if (std.mem.startsWith(u8, line, "action_")) events += 1;
        if (std.mem.startsWith(u8, line, "has_more: ")) more = std.mem.eql(u8, line["has_more: ".len..], "true");
        if (std.mem.startsWith(u8, line, "cursor: ")) next = try std.fmt.parseInt(u64, line["cursor: ".len..], 10);
    }
    if (!(more orelse return error.SaysNothingOfMore)) return .{ .events = events, .next = null };
    return .{ .events = events, .next = next orelse return error.NoCursor };
}

fn cliWalk(ctx: *stdx.testing.TestContext, run: []const u8, json: bool) !usize {
    var cursor: ?u64 = null;
    var events: usize = 0;
    while (true) {
        const p = try cliPage(ctx, run, cursor, json);
        try testing.expect(p.events > 0);
        events += p.events;
        cursor = p.next orelse return events;
    }
}

test "e2e/history-disk: a workflow's and an action's history past the warm store is read to its end both ways, and a short page says there is more" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .tiered_log = .{ .hot_buffer_capacity = 2 * 1024 * 1024 } } });
    defer ctx.deinit();
    var conn = Client.init(testing.allocator, ctx.endpoint);
    defer conn.deinit();
    try conn.connect();

    const filler = try testing.allocator.alloc(u8, 60 * 1024);
    defer testing.allocator.free(filler);
    @memset(filler, 'f');

    // A workflow that takes one signal after another.
    try expectOk(try workflow.create(&conn, "", "turns",
        \\kind: Workflow
        \\name: turns
        \\version: "1.0.0"
        \\start:
        \\  wait_for_signal:
    ++ "\n    type: " ++ SIGNAL ++ "\n" ++
        \\    timeout_ms: 600000
        \\  transitions:
        \\    success: again
        \\    timeout: flo.Failed
        \\steps:
        \\  again:
        \\    wait_for_signal:
    ++ "\n      type: " ++ SIGNAL ++ "\n" ++
        \\      timeout_ms: 600000
        \\    transitions:
        \\      success: again
        \\      timeout: flo.Failed
        \\
    ));
    try expectOk(try workflow.start(&conn, "", "turns", "", "{}", null, "wf-run"));

    // An action's run that fails and is tried again as often.
    try expectOk(try action.register(&conn, "", "flaky", "", 0, TURNS + 10));
    try ctx.exec(&.{ "worker", "register", "w1", "flaky" });
    var run_buf: [128]u8 = undefined;
    const run = blk: {
        const out = try ctx.execCapture(&.{ "action", "invoke", "flaky", "{}" });
        const at = (std.mem.indexOf(u8, out, "act-") orelse return error.NoRunId);
        const id = std.mem.sliceTo(out[at..], '\n');
        @memcpy(run_buf[0..id.len], id);
        break :blk run_buf[0..id.len];
    };
    for (0..TURNS) |i| {
        try expectOk(try workflow.signal(&conn, "", "wf-run", SIGNAL, null));
        var got = try ok(try action.workerAwait(&conn, "", "w1", &.{"flaky"}, 5_000));
        defer got.deinit();
        var diag: src.protocol.schema.Diagnostic = .{};
        const answer = try action_ops.op("action.await").response.decodeAll(got.data, &diag);
        const task = answer.task orelse return error.NoTask;
        try expectOk(try action.workerFail(&conn, "", "w1", .of(task), ERROR, true, false, 0));
        // Their chunks lie apart in the log.
        if (i % 8 == 0) _ = try src.cli_client.stream.append(&conn, "", "s", &.{filler}, null);
    }
    // The workflow takes its signals at its pace, behind the sends: every
    // turn is in its history before that leaves memory.
    for (0..200) |_| {
        var w = try walk(testing.allocator, &conn, .workflow, "wf-run", "step_completed", false);
        defer w.events.deinit(testing.allocator);
        if (w.turns == TURNS) break;
        stdx.time.sleep(100 * std.time.ns_per_ms);
    } else return error.TurnsNeverTaken;
    // About 42 MiB more: past the 2 MiB ring and the 32 MiB warm store.
    for (0..700) |_| _ = try src.cli_client.stream.append(&conn, "", "s", &.{filler}, null);

    // The CLI shows a page at a time: a short one isn't the whole history.
    const first = try cliPage(ctx, run, null, false);
    try testing.expect(first.events > 0 and first.events < LIMIT);
    try testing.expect(first.next != null);
    try expectReadBothWays(&conn, .workflow, "wf-run", "step_completed");
    try expectReadBothWays(&conn, .action, run, "action_released");
    const shown = try cliWalk(ctx, run, false);
    try testing.expect(shown >= 2 * TURNS);
    try testing.expectEqual(shown, try cliWalk(ctx, run, true));
}
