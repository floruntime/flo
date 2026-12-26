//! A namespace starts runs on each shard no faster than `[workflows]
//! start_rate`. A client start over it is refused by status, `limit`, with
//! the reason `start_rate` and nothing run; once the bucket refills a start
//! goes again. A trigger or a child over it is held, and starts in time.

const std = @import("std");
const testing = std.testing;
const stdx = @import("stdx");
const keyed = @import("helpers/keyed.zig");
const proto = @import("src").protocol.proto;
const reason = proto;

const SHARDS = 12;
const STARTS = 48;

const Answer = struct { status: proto.StatusCode, reason: ?reason.Reason = null, ran: ?reason.Ran = null, message: [256]u8 = undefined, message_len: usize = 0 };

/// One connection, requests pipelined; answers matched by id, since a
/// multi-shard server answers out of order.
const Conn = struct {
    fd: std.c.fd_t,
    ns: []const u8 = "",
    buf: [65536]u8 = undefined,
    got: usize = 0,

    fn send(self: *Conn, id: u64, op: proto.OpCode, key: []const u8, value: []const u8) !void {
        const req: proto.Request = .{ .header = proto.RequestHeader.init(op, id), .namespace = self.ns, .key = key, .value = value, .options = "" };
        var frame_buf: [2048]u8 = undefined;
        const frame = try keyed.frame(req, &frame_buf);
        var off: usize = 0;
        while (off < frame.len) {
            const n = std.c.write(self.fd, frame.ptr + off, frame.len - off);
            if (n <= 0) return error.ShortWrite;
            off += @intCast(n);
        }
    }

    /// Every answer to ids 1..=n, into `out` by id.
    fn collect(self: *Conn, out: []Answer) !void {
        var left = out.len;
        const deadline = stdx.time.milliTimestamp() + 20_000;
        while (left > 0) {
            if (proto.Response.parse(self.buf[0..self.got])) |r| {
                const total = @sizeOf(proto.ResponseHeader) + r.data.len;
                defer {
                    std.mem.copyForwards(u8, self.buf[0..], self.buf[total..self.got]);
                    self.got -= total;
                }
                const id = r.header.request_id;
                if (id == 0 or id > out.len) return error.UnknownId;
                var a: Answer = .{ .status = @fromBackingInt(r.header.status) };
                if (a.status != .ok) {
                    const why = try r.refused();
                    a.reason = why.reason;
                    a.ran = why.ran;
                    a.message_len = @min(why.message.len, a.message.len);
                    @memcpy(a.message[0..a.message_len], why.message[0..a.message_len]);
                }
                out[id - 1] = a;
                left -= 1;
                continue;
            } else |_| {}
            const rc = std.c.recv(self.fd, self.buf[self.got..].ptr, self.buf.len - self.got, std.c.MSG.DONTWAIT);
            if (rc > 0) {
                self.got += @intCast(rc);
                continue;
            }
            if (rc == 0) return error.Closed;
            if (stdx.time.milliTimestamp() > deadline) return error.NoAnswer;
            stdx.time.sleep(50 * std.time.ns_per_us);
        }
    }
};

const DEF =
    \\{"kind":"Workflow","name":"flow","version":"1.0.0",
    \\"start":{"wait_for_signal":{"type":"never"},"transitions":{"success":"flo.Completed"}}}
;

test "e2e/workflow_start_rate: on 12 shards a burst of client starts past the rate is refused as limit, start_rate, not run; a start after the refill goes" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{
        .shards = SHARDS,
        .extra_config = "[workflows]\nstart_rate = 1\nstart_burst = 1\n",
    } });
    defer ctx.deinit();
    var conn: Conn = .{ .fd = try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, ctx.getPort(), 2000) };
    defer _ = std.c.close(conn.fd);

    try conn.send(1, .workflow_create, "flow", DEF);
    var created: [1]Answer = undefined;
    try conn.collect(&created);
    try testing.expectEqual(proto.StatusCode.ok, created[0].status);

    // All at once: each shard's namespace bucket holds one start, so at most
    // one a shard, and one more for each second the burst took, goes.
    const began = stdx.time.monotonicMs();
    for (1..STARTS + 1) |id| try conn.send(id, .workflow_start, "flow", "");
    var answers: [STARTS]Answer = undefined;
    try conn.collect(&answers);
    const took_s = (stdx.time.monotonicMs() - began) / 1000;

    var started: usize = 0;
    var refused: usize = 0;
    for (answers) |a| switch (a.status) {
        .ok => started += 1,
        .limit => {
            refused += 1;
            try testing.expectEqual(reason.Reason.start_rate, a.reason.?);
            try testing.expectEqual(reason.Ran.no, a.ran.?);
            try testing.expect(std.mem.indexOf(u8, a.message[0..a.message_len], "at its rate of 1 a second") != null);
        },
        else => {
            std.debug.print("unexpected answer: {t} {s}\n", .{ a.status, a.message[0..a.message_len] });
            return error.UnexpectedStatus;
        },
    };
    try testing.expectEqual(@as(usize, STARTS), started + refused);
    try testing.expect(started >= 1);
    try testing.expect(started <= SHARDS * (1 + took_s));
    try testing.expect(refused > 0);

    // Each refused start ran nothing: the runs listed are the ones started.
    const listed = try ctx.execCapture(&.{ "workflow", "list-runs", "--workflow", "flow", "--limit", "1000", "-o", "json" });
    try testing.expectEqual(started, std.mem.count(u8, listed, "\"run_id\""));

    // A refilled bucket takes a start again.
    stdx.time.sleep(1100 * std.time.ns_per_ms);
    try conn.send(1, .workflow_start, "flow", "");
    var again: [1]Answer = undefined;
    try conn.collect(&again);
    try testing.expectEqual(proto.StatusCode.ok, again[0].status);
}

/// `flo_workflow_starts_rate_refused_total` for `by`.
fn refusedBy(body: []const u8, by: []const u8) !u64 {
    var b: [96]u8 = undefined;
    const name = try std.fmt.bufPrint(&b, "\nflo_workflow_starts_rate_refused_total{{by=\"{s}\"}} ", .{by});
    const rest = body[(std.mem.indexOf(u8, body, name) orelse return error.NoSuchSeries) + name.len ..];
    return std.fmt.parseInt(u64, rest[0 .. std.mem.indexOfScalar(u8, rest, '\n') orelse rest.len], 10);
}

test "e2e/workflow_start_rate: a start the shard's rate refuses is told the shard is busy, with no figure, and the metric says what held it" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{
        .shards = 1,
        .metrics_enabled = true,
        .extra_config = "[workflows]\nshard_start_rate = 1\n",
    } });
    defer ctx.deinit();
    var conn: Conn = .{ .fd = try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, ctx.getPort(), 2000) };
    defer _ = std.c.close(conn.fd);
    try conn.send(1, .workflow_create, "flow", DEF);
    var created: [1]Answer = undefined;
    try conn.collect(&created);
    try testing.expectEqual(proto.StatusCode.ok, created[0].status);

    for (1..STARTS + 1) |id| try conn.send(id, .workflow_start, "flow", "");
    var answers: [STARTS]Answer = undefined;
    try conn.collect(&answers);
    var refused: u64 = 0;
    for (answers) |a| {
        if (a.status == .ok) continue;
        try testing.expectEqual(proto.StatusCode.limit, a.status);
        try testing.expectEqual(reason.Reason.starts_busy, a.reason.?);
        try testing.expectEqualStrings("limit: shard 0 is busy starting runs: ns 1 may start again shortly", a.message[0..a.message_len]);
        refused += 1;
    }
    try testing.expect(refused > 0);

    var http = try ctx.createMetricsHttp();
    defer http.deinit();
    var resp = try http.get("/metrics");
    defer resp.deinit();
    try testing.expectEqual(refused, try refusedBy(resp.body, "shard") + try refusedBy(resp.body, "share"));
    try testing.expectEqual(@as(u64, 0), try refusedBy(resp.body, "namespace"));
}

test "e2e/workflow_start_rate: at a shard rate of 3, a namespace starts runs while another sends many more just before each of its own" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{
        .shards = 1,
        .extra_config = "[workflows]\nshard_start_rate = 3\n",
    } });
    defer ctx.deinit();
    try ctx.exec(&.{ "namespace", "create", "light" });
    var conns: [2]Conn = undefined;
    for (&conns, [_][]const u8{ "", "light" }) |*c, ns| {
        c.* = .{ .fd = try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, ctx.getPort(), 2000), .ns = ns };
        try c.send(1, .workflow_create, "flow", DEF);
        var created: [1]Answer = undefined;
        try c.collect(&created);
        try testing.expectEqual(proto.StatusCode.ok, created[0].status);
    }
    defer for (conns) |c| {
        _ = std.c.close(c.fd);
    };
    // Six seconds: 18 starts in all, two namespaces, a share of one each.
    var started: [2]usize = @splat(0);
    const until = stdx.time.monotonicMs() + 6_000;
    while (stdx.time.monotonicMs() < until) : (stdx.time.sleep(5 * std.time.ns_per_ms)) {
        inline for (.{ 8, 1 }, 0..) |n, i| {
            for (1..n + 1) |id| try conns[i].send(id, .workflow_start, "flow", "");
            var answers: [n]Answer = undefined;
            try conns[i].collect(&answers);
            for (answers) |a| started[i] += @intFromBool(a.status == .ok);
        }
    }
    try testing.expect(started[0] >= 3);
    try testing.expect(started[1] >= 3);
}

const TRIGGERED =
    \\{"kind":"Workflow","name":"fed","version":"1.0.0","trigger":{"stream":"feed"},
    \\"start":{"wait_for_signal":{"type":"never"},"transitions":{"success":"flo.Completed"}}}
;

fn runsOf(ctx: *stdx.testing.TestContext, workflow: []const u8) !usize {
    const listed = try ctx.execCapture(&.{ "workflow", "list-runs", "--workflow", workflow, "--limit", "1000", "-o", "json" });
    return std.mem.count(u8, listed, "\"run_id\"");
}

test "e2e/workflow_start_rate: on 12 shards a trigger over the rate is held, not dropped: every event starts one run, at the rate" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{
        .shards = SHARDS,
        .extra_config = "[workflows]\nstart_rate = 4\nstart_burst = 1\n",
    } });
    defer ctx.deinit();
    var conn: Conn = .{ .fd = try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, ctx.getPort(), 2000) };
    defer _ = std.c.close(conn.fd);
    try conn.send(1, .workflow_create, "fed", TRIGGERED);
    var created: [1]Answer = undefined;
    try conn.collect(&created);
    try testing.expectEqual(proto.StatusCode.ok, created[0].status);

    const EVENTS = 20;
    const began = stdx.time.monotonicMs();
    for (0..EVENTS) |i| {
        var b: [32]u8 = undefined;
        try ctx.exec(&.{ "stream", "append", "feed", try std.fmt.bufPrint(&b, "{{\"n\":{d}}}", .{i}) });
    }
    // Held: at 4 a second from one token, fewer than all have started
    // while the appends took under 3 s.
    const early = try runsOf(ctx, "fed");
    const took_ms = stdx.time.monotonicMs() - began;
    if (took_ms < 3000) try testing.expect(early < EVENTS);

    // Every event starts its run once the bucket lets it.
    const deadline = stdx.time.monotonicMs() + 30_000;
    var n = early;
    while (n < EVENTS and stdx.time.monotonicMs() < deadline) {
        stdx.time.sleep(250 * std.time.ns_per_ms);
        n = try runsOf(ctx, "fed");
    }
    try testing.expectEqual(@as(usize, EVENTS), n);
    // And no more: none started twice.
    stdx.time.sleep(1500 * std.time.ns_per_ms);
    try testing.expectEqual(@as(usize, EVENTS), try runsOf(ctx, "fed"));
}

test "e2e/workflow_start_rate: ten triggers over the rate take turns: a long backlog doesn't hold the short ones, and every event starts one run" {
    for ([_]u8{ 1, SHARDS }) |shards| {
        var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{
            .shards = shards,
            .extra_config = "[workflows]\nstart_rate = 10\nstart_burst = 1\n",
        } });
        defer ctx.deinit();
        const TRIGGERS = 10;
        const LONG = 60;
        const SHORT = 4;
        // The backlogs are there before the triggers.
        for (0..TRIGGERS) |i| {
            var nb: [16]u8 = undefined;
            const stream = try std.fmt.bufPrint(&nb, "feed{d}", .{i});
            for (0..if (i == 0) LONG else SHORT) |_| try ctx.exec(&.{ "stream", "append", stream, "{}" });
        }
        var conn: Conn = .{ .fd = try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, ctx.getPort(), 2000) };
        defer _ = std.c.close(conn.fd);
        for (0..TRIGGERS) |i| {
            var nb: [16]u8 = undefined;
            var db: [512]u8 = undefined;
            const name = try std.fmt.bufPrint(&nb, "fed{d}", .{i});
            try conn.send(i + 1, .workflow_create, name, try std.fmt.bufPrint(&db, "{{\"kind\":\"Workflow\",\"name\":\"{s}\",\"version\":\"1.0.0\",\"trigger\":{{\"stream\":\"feed{d}\"}},\"start\":{{\"wait_for_signal\":{{\"type\":\"never\"}},\"transitions\":{{\"success\":\"flo.Completed\"}}}}}}", .{ name, i }));
        }
        var created: [TRIGGERS]Answer = undefined;
        try conn.collect(&created);
        for (created) |c| try testing.expectEqual(proto.StatusCode.ok, c.status);

        // The long one read first, so it is never overstated.
        const deadline = stdx.time.monotonicMs() + 60_000;
        var long: usize = 0;
        while (true) {
            try testing.expect(stdx.time.monotonicMs() < deadline);
            long = try runsOf(ctx, "fed0");
            var short: usize = 0;
            for (1..TRIGGERS) |i| {
                var nb: [16]u8 = undefined;
                short += try runsOf(ctx, try std.fmt.bufPrint(&nb, "fed{d}", .{i}));
            }
            if (short == (TRIGGERS - 1) * SHORT) break;
            stdx.time.sleep(100 * std.time.ns_per_ms);
        }
        // On one shard all ten share one rate: the others were done while
        // most of the long backlog still waited.
        if (shards == 1) try testing.expect(long < LONG / 2);
        while (long < LONG and stdx.time.monotonicMs() < deadline) : (stdx.time.sleep(250 * std.time.ns_per_ms)) long = try runsOf(ctx, "fed0");
        try testing.expectEqual(@as(usize, LONG), long);
        // And no more: none started twice.
        stdx.time.sleep(1500 * std.time.ns_per_ms);
        try testing.expectEqual(@as(usize, LONG), try runsOf(ctx, "fed0"));
    }
}

const KIDS = 6;

const KID =
    \\{"kind":"Workflow","name":"kid","version":"1.0.0",
    \\"start":{"run":"@workflow/none","transitions":{"success":"flo.Completed","failure":"flo.Completed","target_not_found":"flo.Completed"}}}
;

test "e2e/workflow_start_rate: a parent's children over the rate are held, not refused: each starts once, at the rate, and the parent completes" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{
        .shards = 1,
        .extra_config = "[workflows]\nstart_rate = 2\nstart_burst = 1\n",
    } });
    defer ctx.deinit();

    // The parent calls `kid` KIDS times, one after another.
    var db: [2048]u8 = undefined;
    var w: std.Io.Writer = .fixed(&db);
    try w.writeAll(
        \\{"kind":"Workflow","name":"par","version":"1.0.0",
        \\"start":{"run":"@workflow/kid","transitions":{"success":"k1","failure":"flo.Failed"}},"steps":{
    );
    for (1..KIDS) |i| {
        var nb: [16]u8 = undefined;
        const next = if (i + 1 == KIDS) "flo.Completed" else try std.fmt.bufPrint(&nb, "k{d}", .{i + 1});
        try w.print("{s}\"k{d}\":{{\"run\":\"@workflow/kid\",\"transitions\":{{\"success\":\"{s}\",\"failure\":\"flo.Failed\"}}}}", .{ if (i == 1) "" else ",", i, next });
    }
    try w.writeAll("}}");
    const def = w.buffered();

    for ([_]struct { []const u8, []const u8 }{ .{ KID, "e2e-rate-kid.yaml" }, .{ def, "e2e-rate-par.yaml" } }) |d| {
        const path = try stdx.testing.writeTempYaml(testing.allocator, d[0], d[1]);
        defer stdx.testing.cleanupTempFile(testing.allocator, path);
        try ctx.exec(&.{ "workflow", "create", "-f", path });
    }

    const began = stdx.time.monotonicMs();
    try ctx.exec(&.{ "workflow", "start", "par", "{}", "--run-id", "p1" });
    const deadline = began + 30_000;
    while (stdx.time.monotonicMs() < deadline) : (stdx.time.sleep(100 * std.time.ns_per_ms)) {
        const st = try ctx.execCapture(&.{ "workflow", "status", "p1" });
        if (std.mem.indexOf(u8, st, "completed") != null) break;
    }
    const took = stdx.time.monotonicMs() - began;
    const st = try ctx.execCapture(&.{ "workflow", "status", "p1" });
    try testing.expect(std.mem.indexOf(u8, st, "completed") != null);
    // Seven starts at 2 a second from one token: held, at least 2.5 s.
    try testing.expect(took >= 2500);
    // Each child started once.
    try testing.expectEqual(@as(usize, KIDS), try runsOf(ctx, "kid"));
}

test "e2e/workflow_start_rate: with sync durability, a server killed while its trigger is part way through a large append goes on where its last start left off, in full batches" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{
        .durability = .sync,
        .extra_config = "[workflows]\nstart_rate = 5\nstart_burst = 1\n",
    } });
    defer ctx.deinit();
    const EVENTS = 40;
    const BATCH = 3;
    {
        // All in one append, there before the trigger: no batch ends with it
        // but the last.
        var blob: std.Io.Writer.Allocating = .init(testing.allocator);
        defer blob.deinit();
        const w = &blob.writer;
        try w.writeInt(u32, EVENTS, .little);
        for (0..EVENTS) |_| {
            try w.writeInt(u32, 2, .little);
            try w.writeAll("{}");
            try w.writeInt(u16, 0, .little);
        }
        var conn: Conn = .{ .fd = try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, ctx.getPort(), 2000) };
        defer _ = std.c.close(conn.fd);
        try conn.send(1, .stream_append, "many", blob.written());
        try conn.send(2, .workflow_create, "thirds", std.fmt.comptimePrint(
            \\{{"kind":"Workflow","name":"thirds","version":"1.0.0","trigger":{{"stream":"many","batch_size":{d}}},
            \\"start":{{"wait_for_signal":{{"type":"never"}},"transitions":{{"success":"flo.Completed"}}}}}}
        , .{BATCH}));
        var answers: [2]Answer = undefined;
        try conn.collect(&answers);
        for (answers) |a| try testing.expectEqual(proto.StatusCode.ok, a.status);
    }
    // One run of each three events, and one of the last: a batch lost at a
    // kill, or run again, would leave another number.
    const RUNS = (EVENTS + BATCH - 1) / BATCH;
    const deadline = stdx.time.monotonicMs() + 60_000;
    for ([_]usize{ 3, 7 }) |at| {
        while (try runsOf(ctx, "thirds") < at) {
            try testing.expect(stdx.time.monotonicMs() < deadline);
            stdx.time.sleep(50 * std.time.ns_per_ms);
        }
        ctx.server.kill();
        try ctx.restartServer();
        const n = try runsOf(ctx, "thirds");
        // None that was seen is lost, and it wasn't done yet.
        try testing.expect(n >= at and n < RUNS);
    }
    while (try runsOf(ctx, "thirds") < RUNS) {
        try testing.expect(stdx.time.monotonicMs() < deadline);
        stdx.time.sleep(100 * std.time.ns_per_ms);
    }
    stdx.time.sleep(1500 * std.time.ns_per_ms);
    try testing.expectEqual(@as(usize, RUNS), try runsOf(ctx, "thirds"));
}
