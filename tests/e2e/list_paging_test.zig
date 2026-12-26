//! Every list op pages: a request's value is `[limit:u32][cursor]`, and the
//! answer ends `[has_more:u8][cursor_len:u16][cursor]`; a list on the op
//! table pages by its schema's `limit` and `cursor`. Each family is paged
//! two at a time and must return every name exactly once.

const std = @import("std");
const testing = std.testing;
const stdx = @import("stdx");
const keyed = @import("helpers/keyed.zig");
const kv_ops = @import("src").protocol.kv_ops;
const namespace_ops = @import("src").protocol.namespace_ops;
const proto = @import("src").protocol.proto;

/// How one entry of a family's list answer is laid out; returns the name
/// and advances `pos` past the entry.
const Entry = *const fn (data: []const u8, pos: *usize) []const u8;

fn nameU16(d: []const u8, pos: *usize) []const u8 {
    const n = std.mem.readInt(u16, d[pos.*..][0..2], .little);
    const name = d[pos.* + 2 ..][0..n];
    pos.* += 2 + n;
    return name;
}

/// [key_len:u16][key][value_len:u32]
fn scanEntry(d: []const u8, pos: *usize) []const u8 {
    const name = nameU16(d, pos);
    pos.* += 4;
    return name;
}

/// [name_len:u32][name][partition_count:u32][retention_age_s:u64][retention_count:u64]
fn streamEntry(d: []const u8, pos: *usize) []const u8 {
    const n = std.mem.readInt(u32, d[pos.*..][0..4], .little);
    const name = d[pos.* + 4 ..][0..n];
    pos.* += 4 + n + 4 + 8 + 8;
    return name;
}

/// [name_len:u16][name][series:u32][fields:u32][fields_capped:u8][points:u64]
fn tsEntry(d: []const u8, pos: *usize) []const u8 {
    const name = nameU16(d, pos);
    pos.* += 4 + 4 + 1 + 8;
    return name;
}

/// [name_len:u32][name][ns_len:u32][ns][ready,leased,enqueued,dequeued,dlq:u64]
fn queueEntry(d: []const u8, pos: *usize) []const u8 {
    const n = std.mem.readInt(u32, d[pos.*..][0..4], .little);
    const name = d[pos.* + 4 ..][0..n];
    pos.* += 4 + n;
    const ns = std.mem.readInt(u32, d[pos.*..][0..4], .little);
    pos.* += 4 + ns + 5 * 8;
    return name;
}

fn listPage(ctx: *stdx.testing.TestContext, op: proto.OpCode, cursor: []const u8, out: []u8) ![]const u8 {
    // The namespace catalog is the operator's, on the admin socket.
    const fd = if (op == .namespace_list)
        (try stdx.net.unixConnect(ctx.server.admin_socket)).handle
    else
        try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, ctx.getPort(), 1000);
    defer _ = std.c.close(fd);
    return listPageOn(fd, op, 2, cursor, out);
}

fn listPageOn(fd: std.c.fd_t, op: proto.OpCode, limit: u32, cursor: []const u8, out: []u8) ![]const u8 {
    if (op == .kv_scan) return tablePage(kv_ops.op("kv.scan"), fd, limit, cursor, out);
    if (op == .namespace_list) return tablePage(namespace_ops.op("namespace.list"), fd, limit, cursor, out);
    var value: [4 + 256]u8 = undefined;
    std.mem.writeInt(u32, value[0..4], limit, .little);
    @memcpy(value[4..][0..cursor.len], cursor);
    return call(fd, op, "", value[0 .. 4 + cursor.len], out);
}

/// A page of a list on the op table (kv.scan, namespace.list), sent as the
/// table op it is and given back in the other families' layout, so one
/// pager reads them all.
fn tablePage(comptime op: @import("src").protocol.ops.Op, fd: std.c.fd_t, limit: u32, cursor: []const u8, out: []u8) ![]const u8 {
    var body_buf: [op.request.max_size]u8 = undefined;
    const body = try op.request.encodeInto(&body_buf, .{ .limit = limit, .cursor = cursor });
    var answer_buf: [256 * 1024]u8 = undefined;
    const data = try call(fd, @fromBackingInt(op.code), "", body, &answer_buf);
    var diag: @import("src").protocol.schema.Diagnostic = .{};
    const page = try op.response.decodeAll(data, &diag);
    var pos: usize = 4;
    std.mem.writeInt(u32, out[0..4], page.names.count, .little);
    var it = page.names.iterator();
    while (try it.next()) |name| {
        std.mem.writeInt(u16, out[pos..][0..2], @intCast(name.len), .little);
        @memcpy(out[pos + 2 ..][0..name.len], name);
        std.mem.writeInt(u32, out[pos + 2 + name.len ..][0..4], 0, .little);
        pos += 2 + name.len + 4;
    }
    const next = page.cursor orelse "";
    out[pos] = @intFromBool(page.cursor != null);
    std.mem.writeInt(u16, out[pos + 1 ..][0..2], @intCast(next.len), .little);
    @memcpy(out[pos + 3 ..][0..next.len], next);
    return out[0 .. pos + 3 + next.len];
}

/// Sends one request on `fd` and returns the data of its ok answer.
fn call(fd: std.c.fd_t, op: proto.OpCode, key: []const u8, value: []const u8, out: []u8) ![]const u8 {
    const h = proto.RequestHeader.init(op, 1);
    const req: proto.Request = .{ .header = h, .namespace = "default", .key = key, .value = value, .options = "" };
    var frame_buf: [1024]u8 = undefined;
    const frame = try keyed.frame(req, &frame_buf);

    if (std.c.write(fd, frame.ptr, frame.len) != @as(isize, @intCast(frame.len))) return error.ShortWrite;
    // Wait on the socket rather than a fixed sleep: the big-shard test makes
    // 3300 calls, and a 10 ms sleep after each was most of its 34 s.
    const deadline = stdx.time.monotonicMs() + 3000;
    var got: usize = 0;
    while (true) {
        const rc = std.c.read(fd, out[got..].ptr, out.len - got);
        if (rc > 0) got += @intCast(rc) else if (rc == 0) break;
        if (proto.Response.parse(out[0..got])) |r| {
            try testing.expectEqual(@backingInt(proto.StatusCode.ok), r.header.status);
            return r.data;
        } else |_| {}
        const now = stdx.time.monotonicMs();
        if (now >= deadline) break;
        var fds = [_]std.posix.pollfd{.{ .fd = fd, .events = std.posix.POLL.IN, .revents = 0 }};
        _ = std.posix.poll(&fds, @intCast(deadline - now)) catch break;
    }
    return error.NoResponse;
}

/// Pages `op` two at a time and checks each of `want` comes back once.
fn expectPagesThrough(ctx: *stdx.testing.TestContext, op: proto.OpCode, entry: Entry, want: []const []const u8) !void {
    var seen = @as([16]usize, @splat(0));
    var cursor_buf: [kv_ops.MAX_CURSOR]u8 = undefined;
    var cursor: []const u8 = "";
    var pages: usize = 0;
    var out: [16 * 1024]u8 = undefined;
    while (pages < 50) : (pages += 1) {
        const d = try listPage(ctx, op, cursor, &out);
        const count = std.mem.readInt(u32, d[0..4], .little);
        try testing.expect(count <= 2);
        var pos: usize = 4;
        for (0..count) |_| {
            const name = entry(d, &pos);
            for (want, 0..) |w, i| if (std.mem.eql(u8, w, name)) {
                seen[i] += 1;
            };
        }
        const has_more = d[pos] != 0;
        const clen = std.mem.readInt(u16, d[pos + 1 ..][0..2], .little);
        if (!has_more) break;
        @memcpy(cursor_buf[0..clen], d[pos + 3 ..][0..clen]);
        cursor = cursor_buf[0..clen];
    }
    for (want, 0..) |_, i| try testing.expectEqual(@as(usize, 1), seen[i]);
}

const NAMES = [_][]const u8{ "pg-a", "pg-b", "pg-c", "pg-d", "pg-e", "pg-f", "pg-g" };

test "e2e/list: every list family pages by cursor, each name once" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4 } });
    defer ctx.deinit();

    for (NAMES) |n| {
        try ctx.exec(&.{ "stream", "append", n, "x" });
        try ctx.exec(&.{ "queue", "enqueue", n, "x" });
        try ctx.exec(&.{ "action", "register", n });
        try ctx.exec(&.{ "kv", "set", n, "x" });
        try ctx.exec(&.{ "ts", "write", n, "--value", "1" });
        var ns: [16]u8 = undefined;
        try ctx.exec(&.{ "ns", "create", std.fmt.bufPrint(&ns, "{s}-ns", .{n}) catch unreachable });
    }

    try expectPagesThrough(ctx, .stream_list, streamEntry, &NAMES);
    try expectPagesThrough(ctx, .queue_list, queueEntry, &NAMES);
    try expectPagesThrough(ctx, .action_list, scanEntryWithValue, &NAMES);
    try expectPagesThrough(ctx, .kv_scan, scanEntry, &NAMES);
    try expectPagesThrough(ctx, .ts_list, tsEntry, &NAMES);
    const ns_names = [_][]const u8{ "pg-a-ns", "pg-b-ns", "pg-c-ns", "pg-d-ns", "pg-e-ns", "pg-f-ns", "pg-g-ns" };
    try expectPagesThrough(ctx, .namespace_list, scanEntry, &ns_names);
}

test "e2e/list: the CLI's --limit is the server's page size" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4 } });
    defer ctx.deinit();
    for (NAMES) |n| try ctx.exec(&.{ "stream", "append", n, "x" });

    var r = try ctx.cli.run(&.{ "stream", "list", "--limit", "3", "-o", "json" });
    defer r.deinit();
    try testing.expectEqual(@as(usize, 3), r.stdoutCount("\"name\":\"pg-"));
}

/// Runs `args` and checks exactly three of NAMES are printed, each once.
fn expectThreeListed(ctx: *stdx.testing.TestContext, args: []const []const u8) !void {
    var r = try ctx.cli.run(args);
    defer r.deinit();
    var listed: usize = 0;
    for (NAMES) |n| {
        const c = r.stdoutCount(n);
        try testing.expect(c <= 1);
        listed += c;
    }
    if (listed != 3) std.debug.print("{s} listed {d}:\n{s}\n", .{ args[0], listed, r.stdout });
    try testing.expectEqual(@as(usize, 3), listed);
}

test "e2e/list: queue, ts and kv lists take --limit as the page size" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4 } });
    defer ctx.deinit();
    for (NAMES) |n| {
        try ctx.exec(&.{ "queue", "enqueue", n, "x" });
        try ctx.exec(&.{ "ts", "write", n, "--value", "1" });
        try ctx.exec(&.{ "kv", "set", n, "x" });
    }
    try expectThreeListed(ctx, &.{ "queue", "list", "--limit", "3" });
    try expectThreeListed(ctx, &.{ "ts", "list", "--limit", "3" });
    try expectThreeListed(ctx, &.{ "kv", "scan", "--limit", "3" });
}

/// [key_len:u16][key][value_len:u32][value]
fn scanEntryWithValue(d: []const u8, pos: *usize) []const u8 {
    const name = scanEntry(d, pos);
    pos.* += std.mem.readInt(u32, d[pos.* - 4 ..][0..4], .little);
    return name;
}

/// More than the 1024 names a local scan once held.
const BIG = 1100;

/// Writes BIG names "big-NNNN" through `write`, then pages `list` 300 at a
/// time and checks each comes back once.
fn expectBigShardListed(ctx: *stdx.testing.TestContext, write: proto.OpCode, value: []const u8, list: proto.OpCode, entry: Entry) !void {
    const fd = try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, ctx.getPort(), 1000);
    defer _ = std.c.close(fd);
    var out: [256 * 1024]u8 = undefined;
    var body_buf: [64]u8 = undefined;
    const sent = if (write == .kv_put) try kv_ops.plainSetBody(&body_buf, value) else value;
    for (0..BIG) |i| {
        var key_buf: [16]u8 = undefined;
        _ = try call(fd, write, try std.fmt.bufPrint(&key_buf, "big-{d:0>4}", .{i}), sent, &out);
    }

    var seen = @as([BIG]u8, @splat(0));
    var cursor_buf: [kv_ops.MAX_CURSOR]u8 = undefined;
    var cursor: []const u8 = "";
    for (0..20) |_| {
        const d = try listPageOn(fd, list, 300, cursor, &out);
        const count = std.mem.readInt(u32, d[0..4], .little);
        try testing.expect(count <= 300);
        var pos: usize = 4;
        for (0..count) |_| seen[try std.fmt.parseInt(usize, entry(d, &pos)[4..], 10)] += 1;
        const has_more = d[pos] != 0;
        const clen = std.mem.readInt(u16, d[pos + 1 ..][0..2], .little);
        if (!has_more) break;
        @memcpy(cursor_buf[0..clen], d[pos + 3 ..][0..clen]);
        cursor = cursor_buf[0..clen];
    }
    for (seen) |n| try testing.expectEqual(@as(u8, 1), n);
}

test "e2e/list: a shard holding more names than one page lists them all" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 1 } });
    defer ctx.deinit();
    // One record: [count:u32][len:u32][payload][header_count:u16]
    const one_record = [_]u8{ 1, 0, 0, 0, 1, 0, 0, 0, 'x', 0, 0 };
    try expectBigShardListed(ctx, .kv_put, "x", .kv_scan, scanEntryWithValue);
    try expectBigShardListed(ctx, .stream_append, &one_record, .stream_list, streamEntry);
    try expectBigShardListed(ctx, .queue_enqueue, "x", .queue_list, queueEntry);
}

const cli = @import("src").cli_client;

/// Runs one CLI list call against a socketpair holding a canned ok answer
/// and checks the request it sent: its limit in the value, no options.
fn expectLimitInValue(comptime list: fn (*cli.Client) anyerror!cli.Response, op: proto.OpCode) !void {
    var pair: [2]std.c.fd_t = undefined;
    try testing.expectEqual(@as(c_int, 0), std.c.socketpair(std.c.AF.UNIX, std.c.SOCK.STREAM, 0, &pair));
    defer _ = std.c.close(pair[1]);
    var client = cli.Client.init(testing.allocator, "127.0.0.1:0");
    client.stream = .{ .handle = pair[0] };
    defer client.deinit();

    var answer_buf: [64]u8 = undefined;
    const answer = try proto.Response.serializeOk(0, "", &answer_buf);
    try testing.expectEqual(@as(isize, @intCast(answer.len)), std.c.write(pair[1], answer.ptr, answer.len));
    var resp = try list(&client);
    resp.deinit();

    var sent: [1024]u8 = undefined;
    const n = std.c.read(pair[1], &sent, sent.len);
    try testing.expect(n > 0);
    const req = try proto.Request.parse(sent[0..@intCast(n)]);
    try testing.expectEqual(@backingInt(op), req.header.op_code);
    try testing.expectEqualSlices(u8, &.{ 3, 0, 0, 0 }, req.value);
    try testing.expectEqual(@as(usize, 0), req.options.len);
}

test "e2e/list: each CLI list client sends its limit in the value" {
    const Calls = struct {
        fn stream(c: *cli.Client) anyerror!cli.Response {
            return cli.stream.list(c, "default", 3, null);
        }
        fn queue(c: *cli.Client) anyerror!cli.Response {
            return cli.queue.list(c, "default", 3, null);
        }
        fn ts(c: *cli.Client) anyerror!cli.Response {
            return cli.ts.list(c, "default", 3, null);
        }
    };
    // kv.scan is a table op: its limit is a field of its body.
    try expectLimitInValue(Calls.stream, .stream_list);
    try expectLimitInValue(Calls.queue, .queue_list);
    try expectLimitInValue(Calls.ts, .ts_list);
}

/// More shards than a page asks at once: a list holds a cursor before its
/// last page, and a CLI that read only the first page lost the rest.
/// (Processing jobs all live on shard 0, so its list never spans them;
/// its paging is `WirePages`'s unit test.)
const WIDE_SHARDS = 12;

fn expectEachListedOnce(ctx: *stdx.testing.TestContext, args: []const []const u8, comptime prefix: []const u8, n: usize) !void {
    var r = try ctx.cli.run(args);
    defer r.deinit();
    var listed: usize = 0;
    for (0..n) |i| {
        var buf: [64]u8 = undefined;
        const c = r.stdoutCount(try std.fmt.bufPrint(&buf, "\"" ++ prefix ++ "{d:0>2}\"", .{i}));
        if (c != 1) std.debug.print("{s}{d:0>2} listed {d} times:\n{s}\n", .{ prefix, i, c, r.stdout });
        try testing.expectEqual(@as(usize, 1), c);
        listed += c;
    }
    try testing.expectEqual(n, listed);
}

test "e2e/list: the CLI's workflow list returns definitions on every shard" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = WIDE_SHARDS } });
    defer ctx.deinit();

    const workflows = 40;
    for (0..workflows) |i| {
        var def_buf: [256]u8 = undefined;
        const def = try std.fmt.bufPrint(&def_buf,
            \\kind: Workflow
            \\name: lp-wf-{d:0>2}
            \\version: 1.0.0
            \\start.run: @actions/validate
            \\start.transitions.success: flo.Completed
            \\start.transitions.failure: flo.Failed
        , .{i});
        var file_buf: [32]u8 = undefined;
        const path = try stdx.testing.writeDottedToTempYaml(testing.allocator, def, try std.fmt.bufPrint(&file_buf, "lp-wf-{d:0>2}.yaml", .{i}));
        defer stdx.testing.cleanupTempFile(testing.allocator, path);
        try ctx.exec(&.{ "workflow", "create", "-f", path });
    }
    try expectEachListedOnce(ctx, &.{ "workflow", "list", "-o", "json" }, "lp-wf-", workflows);
}

test "e2e/list: an action list with a prefix lists only the actions it names, on every shard" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = WIDE_SHARDS } });
    defer ctx.deinit();

    const wanted = 20;
    for (0..wanted) |i| {
        var name: [16]u8 = undefined;
        try ctx.exec(&.{ "action", "register", try std.fmt.bufPrint(&name, "ap-{d:0>2}", .{i}) });
    }
    for (0..10) |i| {
        var name: [16]u8 = undefined;
        try ctx.exec(&.{ "action", "register", try std.fmt.bufPrint(&name, "aq-{d:0>2}", .{i}) });
    }

    const fd = try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, ctx.getPort(), 1000);
    defer _ = std.c.close(fd);
    var seen = @as([wanted]usize, @splat(0));
    var cursor_buf: [kv_ops.MAX_CURSOR]u8 = undefined;
    var cursor: []const u8 = "";
    var out: [16 * 1024]u8 = undefined;
    var pages: usize = 0;
    while (pages < 100) : (pages += 1) {
        var value: [4 + 256]u8 = undefined;
        std.mem.writeInt(u32, value[0..4], 3, .little);
        @memcpy(value[4..][0..cursor.len], cursor);
        const d = try call(fd, .action_list, "ap-", value[0 .. 4 + cursor.len], &out);
        const count = std.mem.readInt(u32, d[0..4], .little);
        var pos: usize = 4;
        for (0..count) |_| {
            const name = scanEntryWithValue(d, &pos);
            try testing.expect(std.mem.startsWith(u8, name, "ap-"));
            seen[try std.fmt.parseInt(usize, name["ap-".len..], 10)] += 1;
        }
        const has_more = d[pos] != 0;
        const clen = std.mem.readInt(u16, d[pos + 1 ..][0..2], .little);
        if (!has_more) break;
        @memcpy(cursor_buf[0..clen], d[pos + 3 ..][0..clen]);
        cursor = cursor_buf[0..clen];
    }
    for (seen) |s| try testing.expectEqual(@as(usize, 1), s);

    // The CLI sends its --prefix.
    var r = try ctx.cli.run(&.{ "action", "list", "--prefix", "aq-" });
    defer r.deinit();
    try testing.expectEqual(@as(usize, 10), r.stdoutCount("aq-"));
    try testing.expectEqual(@as(usize, 0), r.stdoutCount("ap-"));
}

/// One page of every workflow's runs that `search` matches:
/// `[limit:u32][status_len:u16 = 0][cursor_len:u16][cursor][search_len:u16][search]`.
fn runsPage(fd: std.c.fd_t, limit: u32, cursor: []const u8, search: []const u8, out: []u8) ![]const u8 {
    var value: [4 + 2 + 2 + 8 + 596 + 2 + 64]u8 = undefined;
    var w: std.Io.Writer = .fixed(&value);
    try w.writeInt(u32, limit, .little);
    try w.writeInt(u16, 0, .little);
    try w.writeInt(u16, @intCast(cursor.len), .little);
    try w.writeAll(cursor);
    try w.writeInt(u16, @intCast(search.len), .little);
    try w.writeAll(search);
    return call(fd, .workflow_list_runs, "", w.buffered(), out);
}

test "e2e/list: every workflow's runs page through every shard, newest first, each once" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = WIDE_SHARDS } });
    defer ctx.deinit();

    const runs = 30;
    for (0..runs) |i| {
        var def_buf: [256]u8 = undefined;
        const def = try std.fmt.bufPrint(&def_buf,
            \\kind: Workflow
            \\name: lr-wf-{d:0>2}
            \\version: 1.0.0
            \\start.run: @actions/validate
            \\start.transitions.success: flo.Completed
            \\start.transitions.failure: flo.Failed
        , .{i});
        var file_buf: [32]u8 = undefined;
        const path = try stdx.testing.writeDottedToTempYaml(testing.allocator, def, try std.fmt.bufPrint(&file_buf, "lr-wf-{d:0>2}.yaml", .{i}));
        defer stdx.testing.cleanupTempFile(testing.allocator, path);
        try ctx.exec(&.{ "workflow", "create", "-f", path });
        var wf: [16]u8 = undefined;
        var rid: [16]u8 = undefined;
        try ctx.exec(&.{ "workflow", "start", try std.fmt.bufPrint(&wf, "lr-wf-{d:0>2}", .{i}), "{}", "--run-id", try std.fmt.bufPrint(&rid, "lr-run-{d:0>2}", .{i}) });
    }

    // Two at a time: a page that stops at a shard holding more resumes
    // after its last run, and none is listed twice or skipped.
    const fd = try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, ctx.getPort(), 1000);
    defer _ = std.c.close(fd);
    var seen = @as([runs]usize, @splat(0));
    var cursor_buf: [512]u8 = undefined;
    var cursor: []const u8 = "";
    var newest_left: i64 = std.math.maxInt(i64);
    var out: [16 * 1024]u8 = undefined;
    var pages: usize = 0;
    while (pages < 100) : (pages += 1) {
        const d = try runsPage(fd, 2, cursor, "lr-run-", &out);
        const count = std.mem.readInt(u32, d[0..4], .little);
        try testing.expect(count <= 2);
        var pos: usize = 4;
        for (0..count) |_| {
            const run_id = nameU16(d, &pos);
            _ = nameU16(d, &pos);
            _ = nameU16(d, &pos);
            const created_at = std.mem.readInt(i64, d[pos..][0..8], .little);
            pos += 8;
            try testing.expect(created_at <= newest_left);
            newest_left = created_at;
            const i = try std.fmt.parseInt(usize, run_id["lr-run-".len..], 10);
            seen[i] += 1;
        }
        const has_more = d[pos] != 0;
        const clen = std.mem.readInt(u16, d[pos + 1 ..][0..2], .little);
        try testing.expectEqual(has_more, clen > 0);
        if (!has_more) break;
        try testing.expect(count > 0);
        @memcpy(cursor_buf[0..clen], d[pos + 3 ..][0..clen]);
        cursor = cursor_buf[0..clen];
    }
    for (seen) |s| try testing.expectEqual(@as(usize, 1), s);

    // The CLI follows the cursor until it has the runs asked for.
    try expectEachListedOnce(ctx, &.{ "workflow", "list-runs", "--search", "lr-run-", "--limit", "30", "-o", "json" }, "lr-run-", runs);
    // And through pages of seven, each cursor moving on: at least five
    // pages, told on stderr, where one read would do without paging.
    try expectEachListedOnce(ctx, &.{ "workflow", "list-runs", "--search", "lr-run-", "--limit", "30", "--page", "7", "-o", "json" }, "lr-run-", runs);
    var paged = try ctx.cli.run(&.{ "workflow", "list-runs", "--search", "lr-run-", "--limit", "30", "--page", "7", "-o", "json", "--verbose" });
    defer paged.deinit();
    try testing.expect(paged.stderrCount("page: ") >= 5);
}

/// A run id of `RUN_ID_LEN` bytes: `lp-NNN-`, `needle-` for every 200th,
/// then padding, so a page's entries pass a shard's share of the room.
fn longRunId(buf: *[RUN_ID_LEN]u8, i: usize) []const u8 {
    const head = std.fmt.bufPrint(buf, "lp-{d:0>3}-{s}", .{ i, if (i % 200 == 0) "needle-" else "" }) catch unreachable;
    @memset(buf[head.len..], 'x');
    return buf;
}
const RUN_ID_LEN = 300;
const MANY_RUNS = 1000;
const MANY_WORKFLOWS = 10;

/// The runs of every page of every workflow's runs `search` matches, at
/// `limit` a page, each counted in `seen` by its number; every page in the
/// list's order, newest first, then by id.
fn pageAll(fd: std.c.fd_t, limit: u32, search: []const u8, seen: []usize, out: []u8) !usize {
    var cursor_buf: [8 + 596]u8 = undefined;
    var cursor: []const u8 = "";
    var prev_at: i64 = std.math.maxInt(i64);
    var prev_id_buf: [RUN_ID_LEN]u8 = undefined;
    var prev_id: []const u8 = "";
    var pages: usize = 0;
    while (pages < 2 * MANY_RUNS) : (pages += 1) {
        const d = try runsPage(fd, limit, cursor, search, out);
        const count = std.mem.readInt(u32, d[0..4], .little);
        try testing.expect(count <= limit);
        var pos: usize = 4;
        for (0..count) |_| {
            const run_id = nameU16(d, &pos);
            _ = nameU16(d, &pos);
            _ = nameU16(d, &pos);
            const created_at = std.mem.readInt(i64, d[pos..][0..8], .little);
            pos += 8;
            // The list's order across every shard: older, or as old with a
            // greater id.
            try testing.expect(created_at < prev_at or (created_at == prev_at and std.mem.order(u8, run_id, prev_id) == .gt));
            prev_at = created_at;
            @memcpy(prev_id_buf[0..run_id.len], run_id);
            prev_id = prev_id_buf[0..run_id.len];
            const i = try std.fmt.parseInt(usize, run_id[3..6], 10);
            seen[i] += 1;
        }
        const has_more = d[pos] != 0;
        const clen = std.mem.readInt(u16, d[pos + 1 ..][0..2], .little);
        try testing.expectEqual(has_more, clen > 0);
        if (!has_more) return pages + 1;
        @memcpy(cursor_buf[0..clen], d[pos + 3 ..][0..clen]);
        cursor = cursor_buf[0..clen];
    }
    return error.TestUnexpectedResult;
}

test "e2e/list: a thousand long-named runs page through every shard by room, each once, and a search matching five finds each once" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = WIDE_SHARDS } });
    defer ctx.deinit();
    for (0..MANY_WORKFLOWS) |w| {
        var def_buf: [256]u8 = undefined;
        const def = try std.fmt.bufPrint(&def_buf,
            \\kind: Workflow
            \\name: lp-wf-{d}
            \\version: 1.0.0
            \\start.wait_for_signal.type: never
            \\start.transitions.success: flo.Completed
        , .{w});
        var file_buf: [32]u8 = undefined;
        const path = try stdx.testing.writeDottedToTempYaml(testing.allocator, def, try std.fmt.bufPrint(&file_buf, "lp-wf-{d}.yaml", .{w}));
        defer stdx.testing.cleanupTempFile(testing.allocator, path);
        try ctx.exec(&.{ "workflow", "create", "-f", path });
    }
    for (0..MANY_RUNS) |i| {
        var wf: [16]u8 = undefined;
        var rid: [RUN_ID_LEN]u8 = undefined;
        try ctx.exec(&.{ "workflow", "start", try std.fmt.bufPrint(&wf, "lp-wf-{d}", .{i % MANY_WORKFLOWS}), "{}", "--run-id", longRunId(&rid, i) });
    }
    const fd = try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, ctx.getPort(), 1000);
    defer _ = std.c.close(fd);
    const out = try testing.allocator.alloc(u8, 512 * 1024);
    defer testing.allocator.free(out);

    // As many as a page may hold: each shard's share of the answer's room
    // stops it first, so pages end where a shard's stop bounds them.
    var seen = @as([MANY_RUNS]usize, @splat(0));
    const pages = try pageAll(fd, 1024, "lp-", &seen, out);
    for (seen) |s| try testing.expectEqual(@as(usize, 1), s);
    try testing.expect(pages > 1);

    // A search matching five of them, two at a time.
    var found = @as([MANY_RUNS]usize, @splat(0));
    _ = try pageAll(fd, 2, "needle", &found, out);
    for (found, 0..) |s, i| try testing.expectEqual(@as(usize, if (i % 200 == 0) 1 else 0), s);
}
