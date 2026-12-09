//! The dashboard's lists and details on a node of more shards than one list
//! page asks, with the same names in two namespaces: every list holds every
//! item once, under its own namespace, and a detail answers the asked
//! namespace's item.

const std = @import("std");
const testing = std.testing;
const stdx = @import("stdx");

const SHARDS = 12;
const NAMES = 30;
const SPACES = [_][]const u8{ "na", "nb" };

fn count(body: []const u8, needle: []const u8) usize {
    var n: usize = 0;
    var at: usize = 0;
    while (std.mem.indexOfPos(u8, body, at, needle)) |i| : (at = i + needle.len) n += 1;
    return n;
}

/// GET `path` answers 200, and holds each of `fmt`'s NAMES once.
fn expectEachOnce(http: anytype, path: []const u8, comptime fmt: []const u8, args: anytype) !void {
    var resp = try http.get(path);
    defer resp.deinit();
    try testing.expectEqual(@as(u16, 200), resp.status);
    for (0..NAMES) |i| {
        var buf: [96]u8 = undefined;
        const needle = try std.fmt.bufPrint(&buf, fmt, .{i} ++ args);
        const c = count(resp.body, needle);
        if (c != 1) std.debug.print("{s}: {s} found {d} times in\n{s}\n", .{ path, needle, c, resp.body });
        try testing.expectEqual(@as(usize, 1), c);
    }
}

test "e2e/dashboard: on many shards, lists hold every item of every namespace once, and details answer the asked namespace" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .dashboard_enabled = true, .shards = SHARDS },
    });
    defer ctx.deinit();

    // The same names in both namespaces; nb's hold one record more, so a
    // detail shows which namespace answered.
    for (SPACES, 1..) |ns, records| {
        try ctx.exec(&.{ "ns", "create", ns });
        for (0..NAMES) |i| {
            var name_buf: [16]u8 = undefined;
            const s = try std.fmt.bufPrint(&name_buf, "st-{d:0>2}", .{i});
            for (0..records) |_| try ctx.exec(&.{ "stream", "append", s, "x", "-n", ns });
            var q_buf: [16]u8 = undefined;
            const q = try std.fmt.bufPrint(&q_buf, "q-{d:0>2}", .{i});
            for (0..records) |_| try ctx.exec(&.{ "queue", "enqueue", q, "x", "-n", ns });
            var a_buf: [16]u8 = undefined;
            try ctx.exec(&.{ "action", "register", try std.fmt.bufPrint(&a_buf, "act-{d:0>2}", .{i}), "-n", ns });
        }
    }

    var http = try ctx.createDashboardHttp();
    defer http.deinit();

    // Each entry carries its item's own fields from its own shard: a
    // queue's ready count (na's hold one message, nb's two) and an action's
    // owner.
    for (SPACES, 1..) |ns, records| {
        var path_buf: [96]u8 = undefined;
        try expectEachOnce(http, try std.fmt.bufPrint(&path_buf, "/api/v1/streams?namespace={s}", .{ns}), "\"name\":\"st-{d:0>2}\",\"namespace\":\"{s}\"", .{ns});
        try expectEachOnce(http, try std.fmt.bufPrint(&path_buf, "/api/v1/queues?namespace={s}", .{ns}), "\"name\":\"q-{d:0>2}\",\"namespace\":\"{s}\",\"ready\":{d},\"inflight\":0,", .{ ns, records });
        try expectEachOnce(http, try std.fmt.bufPrint(&path_buf, "/api/v1/actions?namespace={s}", .{ns}), "\"name\":\"act-{d:0>2}\",\"namespace\":\"{s}\",\"owner\":\"cli\"", .{ns});
    }
    // With no namespace asked, the queue list holds every namespace's.
    for (SPACES) |ns| try expectEachOnce(http, "/api/v1/queues", "\"name\":\"q-{d:0>2}\",\"namespace\":\"{s}\"", .{ns});

    // A detail answers the asked namespace's item: na's hold one record,
    // nb's two.
    for (SPACES, 1..) |ns, records| {
        var path_buf: [96]u8 = undefined;
        var want_buf: [48]u8 = undefined;
        {
            var resp = try http.get(try std.fmt.bufPrint(&path_buf, "/api/v1/streams/st-07?namespace={s}", .{ns}));
            defer resp.deinit();
            try testing.expectEqual(@as(u16, 200), resp.status);
            try testing.expect(std.mem.indexOf(u8, resp.body, try std.fmt.bufPrint(&want_buf, "\"total_count\":{d},", .{records})) != null);
        }
        {
            var resp = try http.get(try std.fmt.bufPrint(&path_buf, "/api/v1/queues/q-07?namespace={s}", .{ns}));
            defer resp.deinit();
            try testing.expectEqual(@as(u16, 200), resp.status);
            try testing.expect(std.mem.indexOf(u8, resp.body, try std.fmt.bufPrint(&want_buf, "\"enqueued\":{d},", .{records})) != null);
        }
    }

    // A stream's groups are its own: st-07's in each namespace, a group by
    // the namespace's name and one both have, with a member in it. A
    // default-namespace stream named like a namespace ("na") holds none of
    // that namespace's groups, though their keys start with its name. A
    // member is a consumer holding a record.
    try ctx.exec(&.{ "stream", "append", "na", "x" });
    for (SPACES) |ns| {
        try ctx.exec(&.{ "stream", "group", "create", "st-07", "--group", ns, "-n", ns });
        try ctx.exec(&.{ "stream", "group", "create", "st-07", "--group", "both", "-n", ns });
        try ctx.exec(&.{ "stream", "group", "read", "st-07", "--group", "both", "--consumer", "c-1", "--limit", "1", "-n", ns });
    }
    for (SPACES, [_][]const u8{ "nb", "na" }) |ns, other| {
        var path_buf: [96]u8 = undefined;
        var want_buf: [64]u8 = undefined;
        var resp = try http.get(try std.fmt.bufPrint(&path_buf, "/api/v1/streams/st-07?namespace={s}", .{ns}));
        defer resp.deinit();
        try testing.expectEqual(@as(u16, 200), resp.status);
        // By name: "both" then the namespace's own.
        const want = try std.fmt.bufPrint(&want_buf, "\"consumer_groups\":[{{\"name\":\"both\",\"members\":1,", .{});
        if (std.mem.indexOf(u8, resp.body, want) == null) std.debug.print("{s}\n", .{resp.body});
        try testing.expect(std.mem.indexOf(u8, resp.body, want) != null);
        try testing.expectEqual(@as(usize, 1), count(resp.body, try std.fmt.bufPrint(&want_buf, "{{\"name\":\"{s}\",\"members\":0,", .{ns})));
        try testing.expectEqual(@as(usize, 0), count(resp.body, try std.fmt.bufPrint(&want_buf, "\"name\":\"{s}\"", .{other})));

        var members = try http.get(try std.fmt.bufPrint(&path_buf, "/api/v1/streams/st-07/groups/both/members?namespace={s}", .{ns}));
        defer members.deinit();
        try testing.expectEqual(@as(u16, 200), members.status);
        try testing.expect(std.mem.indexOf(u8, members.body, "{\"members\":[{\"id\":\"c-1\",\"state\":\"active\",\"pending\":1,") != null);
        var none = try http.get(try std.fmt.bufPrint(&path_buf, "/api/v1/streams/st-07/groups/{s}/members?namespace={s}", .{ other, ns }));
        defer none.deinit();
        try testing.expectEqual(@as(u16, 404), none.status);
    }
    var default_na = try http.get("/api/v1/streams/na?namespace=default");
    defer default_na.deinit();
    try testing.expect(std.mem.indexOf(u8, default_na.body, "\"consumer_groups\":[],") != null);

    // A stream no namespace holds is not found, not an empty one.
    var missing = try http.get("/api/v1/streams/no-such-stream?namespace=na");
    defer missing.deinit();
    try testing.expectEqual(@as(u16, 404), missing.status);
}

test "e2e/dashboard: on many shards, the runs list holds every run of the asked namespace, and a run's detail and history answer in its namespace" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .dashboard_enabled = true, .shards = SHARDS },
    });
    defer ctx.deinit();

    const runs = 12;
    var ids: [SPACES.len][runs][64]u8 = undefined;
    var id_lens: [SPACES.len][runs]usize = undefined;
    for (SPACES, 0..) |ns, s| {
        try ctx.exec(&.{ "ns", "create", ns });
        const def =
            \\kind: Workflow
            \\name: shard-wf
            \\version: 1.0.0
            \\start.run: @actions/validate
            \\start.transitions.success: flo.Completed
            \\start.transitions.failure: flo.Failed
        ;
        const path = try stdx.testing.writeDottedToTempYaml(testing.allocator, def, "shard-wf.yaml");
        defer stdx.testing.cleanupTempFile(testing.allocator, path);
        try ctx.exec(&.{ "workflow", "create", "-f", path, "-n", ns });
        for (0..runs) |r| {
            const out = std.mem.trim(u8, try ctx.execCapture(&.{ "workflow", "start", "shard-wf", "{}", "-n", ns, "-o", "raw" }), &std.ascii.whitespace);
            @memcpy(ids[s][r][0..out.len], out);
            id_lens[s][r] = out.len;
        }
    }

    var http = try ctx.createDashboardHttp();
    defer http.deinit();

    for (SPACES, 0..) |ns, s| {
        var path_buf: [96]u8 = undefined;
        var list = try http.get(try std.fmt.bufPrint(&path_buf, "/api/v1/workflow/runs?namespace={s}&limit=200", .{ns}));
        defer list.deinit();
        try testing.expectEqual(@as(u16, 200), list.status);
        // Every run of this namespace once; none of the other's.
        for (SPACES, 0..) |_, other| for (0..runs) |r| {
            var needle_buf: [96]u8 = undefined;
            const needle = try std.fmt.bufPrint(&needle_buf, "\"run_id\":\"{s}\"", .{ids[other][r][0..id_lens[other][r]]});
            try testing.expectEqual(@as(usize, if (other == s) 1 else 0), count(list.body, needle));
        };

        const run_id = ids[s][3][0..id_lens[s][3]];
        var detail = try http.get(try std.fmt.bufPrint(&path_buf, "/api/v1/workflow/runs/{s}?namespace={s}", .{ run_id, ns }));
        defer detail.deinit();
        try testing.expectEqual(@as(u16, 200), detail.status);
        try testing.expect(std.mem.indexOf(u8, detail.body, "\"workflow\":\"shard-wf\"") != null);
        var history = try http.get(try std.fmt.bufPrint(&path_buf, "/api/v1/workflow/runs/{s}/history?namespace={s}", .{ run_id, ns }));
        defer history.deinit();
        try testing.expectEqual(@as(u16, 200), history.status);
        try testing.expect(std.mem.indexOf(u8, history.body, "\"event_type\"") != null);

        // In the other namespace the run is not found.
        const elsewhere = SPACES[1 - s];
        var miss = try http.get(try std.fmt.bufPrint(&path_buf, "/api/v1/workflow/runs/{s}?namespace={s}", .{ run_id, elsewhere }));
        defer miss.deinit();
        try testing.expectEqual(@as(u16, 404), miss.status);

        // Paged five at a time, following each page's cursor, the list holds
        // every run once; a page may end short with more after it.
        var seen = @as([runs]usize, @splat(0));
        var cursor_buf: [256]u8 = undefined;
        var cursor: ?[]const u8 = null;
        var pages: usize = 0;
        while (pages < 40) : (pages += 1) {
            var url_buf: [384]u8 = undefined;
            const url = if (cursor) |c|
                try std.fmt.bufPrint(&url_buf, "/api/v1/workflow/runs?namespace={s}&limit=5&cursor={s}", .{ ns, c })
            else
                try std.fmt.bufPrint(&url_buf, "/api/v1/workflow/runs?namespace={s}&limit=5", .{ns});
            var page = try http.get(url);
            defer page.deinit();
            try testing.expectEqual(@as(u16, 200), page.status);
            for (0..runs) |r| {
                var needle_buf: [96]u8 = undefined;
                seen[r] += count(page.body, try std.fmt.bufPrint(&needle_buf, "\"run_id\":\"{s}\"", .{ids[s][r][0..id_lens[s][r]]}));
            }
            const key = "\"next_cursor\":\"";
            const at = std.mem.indexOf(u8, page.body, key) orelse {
                try testing.expect(std.mem.indexOf(u8, page.body, "\"has_more\":false") != null);
                break;
            };
            const start = at + key.len;
            const end = std.mem.indexOfScalarPos(u8, page.body, start, '"').?;
            @memcpy(cursor_buf[0 .. end - start], page.body[start..end]);
            cursor = cursor_buf[0 .. end - start];
        }
        try testing.expect(pages > 1);
        for (seen) |n| try testing.expectEqual(@as(usize, 1), n);
    }

    // A cursor the dashboard never sent is refused, not a wrong page.
    for ([_][]const u8{ "run-3", "01" }) |c| {
        var bad_path: [96]u8 = undefined;
        var bad = try http.get(try std.fmt.bufPrint(&bad_path, "/api/v1/workflow/runs?namespace=na&cursor={s}", .{c}));
        defer bad.deinit();
        try testing.expectEqual(@as(u16, 400), bad.status);
    }

    // A run's input that isn't JSON comes back as a string, in a detail that
    // is still JSON.
    const odd = std.mem.trim(u8, try ctx.execCapture(&.{ "workflow", "start", "shard-wf", "not json\",\"evil\":\"1", "-n", "na", "-o", "raw" }), &std.ascii.whitespace);
    var odd_path: [160]u8 = undefined;
    var odd_detail = try http.get(try std.fmt.bufPrint(&odd_path, "/api/v1/workflow/runs/{s}?namespace=na", .{odd}));
    defer odd_detail.deinit();
    try testing.expectEqual(@as(u16, 200), odd_detail.status);
    var parsed = try std.json.parseFromSlice(std.json.Value, testing.allocator, odd_detail.body, .{});
    defer parsed.deinit();
    try testing.expectEqualStrings("not json\",\"evil\":\"1", parsed.value.object.get("input").?.string);
    try testing.expect(parsed.value.object.get("evil") == null);
}

test "e2e/dashboard: a runs list asks each of its first 100 runs' status, and no more" {
    // 103 starts back to back; this tests the runs list, not the start rate.
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .dashboard_enabled = true, .extra_config = stdx.testing.NO_START_LIMIT },
    });
    defer ctx.deinit();
    const def =
        \\kind: Workflow
        \\name: many-wf
        \\version: 1.0.0
        \\start.run: @actions/validate
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;
    const path = try stdx.testing.writeDottedToTempYaml(testing.allocator, def, "many-wf.yaml");
    defer stdx.testing.cleanupTempFile(testing.allocator, path);
    try ctx.exec(&.{ "workflow", "create", "-f", path });
    for (0..103) |_| try ctx.exec(&.{ "workflow", "start", "many-wf", "{}" });

    var http = try ctx.createDashboardHttp();
    defer http.deinit();
    var list = try http.get("/api/v1/workflow/runs?limit=200");
    defer list.deinit();
    try testing.expectEqual(@as(u16, 200), list.status);
    try testing.expectEqual(@as(usize, 103), count(list.body, "\"run_id\":"));
    // A run's status always names its step; past the first 100 rows it
    // wasn't asked.
    try testing.expectEqual(@as(usize, 3), count(list.body, "\"current_step\":null"));
}
