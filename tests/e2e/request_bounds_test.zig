//! Requests whose sizes sit at the edges of the wire format are refused or
//! answered, and the node keeps serving afterwards.

const std = @import("std");
const testing = std.testing;
const stdx = @import("stdx");
const keyed = @import("helpers/keyed.zig");
const kv_ops = @import("src").protocol.kv_ops;
const proto = @import("src").protocol.proto;

const Reply = struct { status: u8, data: []const u8 };

/// Sends one frame as given and returns the reply: these frames are ones the
/// CLI client can't produce.
fn send(ctx: *stdx.testing.TestContext, frame: []const u8, out: []u8) !Reply {
    const fd = try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, ctx.getPort(), 1000);
    defer _ = std.c.close(fd);
    if (std.c.write(fd, frame.ptr, frame.len) != @as(isize, @intCast(frame.len))) return error.ShortWrite;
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

fn header(op: proto.OpCode) proto.RequestHeader {
    const h = proto.RequestHeader.init(op, 7);
    return h;
}

fn request(op: proto.OpCode, namespace: []const u8, key: []const u8, value: []const u8) ![]const u8 {
    const req: proto.Request = .{ .header = header(op), .namespace = namespace, .key = key, .value = value, .options = "" };
    const buf = try testing.allocator.alloc(u8, req.wireSize() + keyed.LEN);
    defer testing.allocator.free(buf);
    return testing.allocator.dupe(u8, try keyed.frame(req, buf));
}

fn kvAlive(ctx: *stdx.testing.TestContext) !bool {
    var set_buf: [32]u8 = undefined;
    var get_buf: [16]u8 = undefined;
    const put = try request(.kv_put, "", "alive", try kv_ops.plainSetBody(&set_buf, "yes"));
    defer testing.allocator.free(put);
    const get = try request(.kv_get, "", "alive", try kv_ops.plainGetBody(&get_buf));
    defer testing.allocator.free(get);
    var out: [4096]u8 = undefined;
    if ((try send(ctx, put, &out)).status != @backingInt(proto.StatusCode.ok)) return false;
    const r = try send(ctx, get, &out);
    if (r.status != @backingInt(proto.StatusCode.ok)) return false;
    var diag: @import("src").protocol.schema.Diagnostic = .{};
    return std.mem.eql(u8, (try kv_ops.op("kv.get").response.decodeAll(r.data, &diag)).value, "yes");
}

test "e2e/bounds: a stream, series or group name over 4096 bytes is refused, and the log still replays" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    const key = try testing.allocator.alloc(u8, 65530);
    defer testing.allocator.free(key);
    @memset(key, 'k');
    var point: [8]u8 = undefined;
    std.mem.writeInt(u64, &point, @bitCast(@as(f64, 1.5)), .little);

    // A group-create's value is the length-prefixed group name; one this
    // long is refused before it is proposed.
    const group = try testing.allocator.alloc(u8, 2 + 5000);
    defer testing.allocator.free(group);
    std.mem.writeInt(u16, group[0..2], 5000, .little);
    @memset(group[2..], 'g');

    var out: [4096]u8 = undefined;
    for ([_]struct { op: proto.OpCode, key: []const u8, value: []const u8, why: []const u8 = "key or name too long" }{
        .{ .op = .stream_group_create, .key = "s", .value = group, .why = "group name too long" },
        .{ .op = .stream_append, .key = key, .value = "x", .why = "stream name too long" },
        .{ .op = .ts_write, .key = key, .value = &point },
    }) |c| {
        const frame = try request(c.op, "", c.key, c.value);
        defer testing.allocator.free(frame);
        const r = try send(ctx, frame, &out);
        try testing.expectEqual(@backingInt(proto.StatusCode.bad_request), r.status);
        try testing.expect(std.mem.indexOf(u8, r.data, c.why) != null);
    }
    try testing.expect(try kvAlive(ctx));
    try ctx.restartServer();
    try testing.expect(try kvAlive(ctx));
}

test "e2e/bounds: a write whose options don't end where it does is refused, not run without them" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    var out: [4096]u8 = undefined;
    // [tag:u8][len:u8][data]
    const tags = "host=a";
    const options = [_]u8{ @backingInt(proto.OptionTag.ts_tags), tags.len } ++ tags.*;
    const value: [8]u8 = @bitCast(@as(f64, 1));
    for ([_]struct { name: []const u8, tags_len: u8 = tags.len, options_len: u16 = options.len }{
        .{ .name = "whole" },
        .{ .name = "cut", .tags_len = tags.len + 1 },
        .{ .name = "after", .options_len = 0 },
    }) |c| {
        const req: proto.Request = .{ .header = header(.ts_write), .namespace = "", .key = c.name, .value = &value, .options = &options };
        const buf = try testing.allocator.alloc(u8, req.wireSize());
        defer testing.allocator.free(buf);
        const size = (try req.serialize(buf)).len;
        // The trailer: [options_len:u16][options].
        const at = size - options.len - 2;
        std.mem.writeInt(u16, buf[at..][0..2], c.options_len, .little);
        buf[at + 3] = c.tags_len;
        const h: *align(1) proto.RequestHeader = std.mem.bytesAsValue(proto.RequestHeader, buf[0..@sizeOf(proto.RequestHeader)]);
        h.crc32 = h.computeCRC32(buf[@sizeOf(proto.RequestHeader)..size]);
        const sent = try testing.allocator.alloc(u8, size + keyed.LEN);
        defer testing.allocator.free(sent);
        const r = try send(ctx, try keyed.frameOf(buf[0..size], sent), &out);
        if (std.mem.eql(u8, c.name, "whole")) {
            try testing.expectEqual(@backingInt(proto.StatusCode.ok), r.status);
        } else {
            try testing.expectEqual(@backingInt(proto.StatusCode.bad_request), r.status);
            try testing.expectEqualStrings("bad request: a field runs past the request's end", r.data);
        }
    }
    const listed = try ctx.execCapture(&.{ "ts", "list" });
    try testing.expect(std.mem.indexOf(u8, listed, "whole") != null);
    try testing.expect(std.mem.indexOf(u8, listed, "cut") == null);
    try testing.expect(std.mem.indexOf(u8, listed, "after") == null);
    try testing.expect(try kvAlive(ctx));
}

test "e2e/bounds: a workflow start whose lengths run past its value is refused, and the node keeps serving" {
    // Several shards: which one a start goes to is read from its value.
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4 } });
    defer ctx.deinit();
    const path = try stdx.testing.writeDottedToTempYaml(testing.allocator,
        \\kind: Workflow
        \\name: wf
        \\version: 1.0.0
        \\start.run: @actions/validate
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    , "wf-lengths.yaml");
    defer stdx.testing.cleanupTempFile(testing.allocator, path);
    try ctx.exec(&.{ "workflow", "create", "-f", path });

    var out: [4096]u8 = undefined;
    // [ver_len:u16][ver][has_idem:u8][key_len:u16][key]: the first length,
    // then the second.
    for ([_][]const u8{ "", "\x00\x00\x01" }) |before| for ([_]u16{ 65_533, 65_534, 65_535 }) |n| {
        var value: [16]u8 = undefined;
        var w: std.Io.Writer = .fixed(&value);
        try w.writeAll(before);
        try w.writeInt(u16, n, .little);
        try w.writeAll("{}");
        const frame = try request(.workflow_start, "", "wf", w.buffered());
        defer testing.allocator.free(frame);
        const r = try send(ctx, frame, &out);
        try testing.expectEqual(@backingInt(proto.StatusCode.bad_request), r.status);
        try testing.expectEqualStrings("malformed start request", r.data);
    };
    try testing.expect(try kvAlive(ctx));
}

test "e2e/bounds: a request without the options trailer is answered when it is forwarded to another shard" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4 } });
    defer ctx.deinit();

    // [ns_len=0][key_len=2]"qN"[value_len=1]"m", and no options_len; 16
    // queues so some route to another of the 4 shards. queue_enqueue is coded
    // by hand, so its frame has the trailer to leave out.
    for (0..16) |i| {
        var h = header(.queue_enqueue);
        const payload = [_]u8{ 0, 0, 2, 0, 'q', 'a' + @as(u8, @intCast(i)), 1, 0, 0, 0, 'm' };
        h.payload_length = payload.len;
        h.crc32 = h.computeCRC32(&payload);
        var frame: [@sizeOf(proto.RequestHeader) + payload.len]u8 = undefined;
        @memcpy(frame[0..@sizeOf(proto.RequestHeader)], std.mem.asBytes(&h));
        @memcpy(frame[@sizeOf(proto.RequestHeader)..], &payload);
        var sent: [frame.len + keyed.LEN]u8 = undefined;
        var out: [4096]u8 = undefined;
        try testing.expectEqual(@backingInt(proto.StatusCode.ok), (try send(ctx, try keyed.frameOf(&frame, &sent), &out)).status);
    }
    try testing.expect(try kvAlive(ctx));
}

test "e2e/bounds: a percent-encoded dashboard key path longer than any key is not found, and the dashboard still answers" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .dashboard_enabled = true } });
    defer ctx.deinit();
    var http = try ctx.createDashboardHttp();
    defer http.deinit();

    var long = try http.get("/api/v1/kv/namespaces/default/keys/" ++ stdx.repeat("a", 5000) ++ "%41");
    defer long.deinit();
    try testing.expectEqual(@as(u16, 404), long.status);

    try ctx.exec(&.{ "kv", "set", "k", "v" });
    var ok = try http.get("/api/v1/kv/namespaces/default/keys/k");
    defer ok.deinit();
    try testing.expectEqual(@as(u16, 200), ok.status);
}

test "e2e/bounds: a ts write value that isn't one finite f64 is refused by name" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    var nan: [8]u8 = undefined;
    std.mem.writeInt(u64, &nan, @bitCast(std.math.nan(f64)), .little);
    var inf: [8]u8 = undefined;
    std.mem.writeInt(u64, &inf, @bitCast(std.math.inf(f64)), .little);

    var out: [4096]u8 = undefined;
    for ([_]struct { value: []const u8, why: []const u8 }{
        .{ .value = "1234567", .why = "ts write: value must be 8 bytes (f64, little-endian)" },
        .{ .value = "1234.5678", .why = "ts write: value must be 8 bytes (f64, little-endian)" },
        .{ .value = &nan, .why = "ts write: value must be a finite number" },
        .{ .value = &inf, .why = "ts write: value must be a finite number" },
    }) |c| {
        const frame = try request(.ts_write, "", "m", c.value);
        defer testing.allocator.free(frame);
        const r = try send(ctx, frame, &out);
        try testing.expectEqual(@backingInt(proto.StatusCode.bad_request), r.status);
        try testing.expectEqualStrings(c.why, r.data);
    }

    var read = try ctx.cli.run(&.{ "ts", "read", "m", "--from", "0", "-o", "raw" });
    defer read.deinit();
    // Nothing was written: raw prints an empty read as nothing.
    try testing.expectEqualStrings("", read.stdout);
}

/// Sends one `op` request on `fd` and returns its answer, which must be
/// the only bytes the server wrote back.
fn roundTrip(fd: std.c.fd_t, op: u16, out: []u8) !proto.Response {
    var h = header(.kv_get);
    h.op_code = op;
    const payload = [_]u8{ 0, 0, 1, 0, 'k', 0, 0, 0, 0, 0, 0 };
    h.payload_length = payload.len;
    h.crc32 = h.computeCRC32(&payload);
    var frame: [@sizeOf(proto.RequestHeader) + payload.len]u8 = undefined;
    @memcpy(frame[0..@sizeOf(proto.RequestHeader)], std.mem.asBytes(&h));
    @memcpy(frame[@sizeOf(proto.RequestHeader)..], &payload);
    var buf: [frame.len + keyed.LEN]u8 = undefined;
    const sent = try keyed.frameOf(&frame, &buf);
    if (std.c.write(fd, sent.ptr, sent.len) != @as(isize, @intCast(sent.len))) return error.ShortWrite;

    var got: usize = 0;
    const r = for (0..300) |_| {
        const rc = std.c.read(fd, out[got..].ptr, out.len - got);
        if (rc > 0) got += @intCast(rc) else if (rc == 0) return error.Closed;
        if (proto.Response.parse(out[0..got])) |r| break r else |_| {}
        stdx.time.sleep(10 * std.time.ns_per_ms);
    } else return error.NoResponse;
    try testing.expectEqual(got, @sizeOf(proto.ResponseHeader) + r.data.len);
    return r;
}

test "e2e/bounds: an op no handler serves is refused as unknown, and the connection keeps serving" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4 } });
    defer ctx.deinit();

    const fd = try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, ctx.getPort(), 1000);
    defer _ = std.c.close(fd);
    var out: [4096]u8 = undefined;
    // 0x0FFE and 0xFFFF lie past the op table.
    for ([_]u16{ 0x0FFE, 0xFFFF }) |op| {
        const r = try roundTrip(fd, op, &out);
        try testing.expectEqual(@backingInt(proto.StatusCode.bad_request), r.header.status);
        var want: [32]u8 = undefined;
        const refusal = try r.refused();
        try testing.expectEqualStrings(std.fmt.bufPrint(&want, "unknown op 0x{x}", .{op}) catch unreachable, refusal.message);
        try testing.expectEqual(proto.Reason.unknown_op, refusal.reason);
        try testing.expectEqual(proto.Ran.no, refusal.ran);
    }
    // The same connection still answers.
    const pong = try roundTrip(fd, @backingInt(proto.OpCode.ping), &out);
    try testing.expectEqual(@backingInt(proto.StatusCode.ok), pong.header.status);
    try testing.expectEqualStrings("PONG", pong.data);
}

test "e2e/bounds: a stream append of more than 1000 records, or not a batch, is refused by name" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    const n = 1001;
    const big = try testing.allocator.alloc(u8, 4 + n * 7);
    defer testing.allocator.free(big);
    std.mem.writeInt(u32, big[0..4], n, .little);
    for (0..n) |i| {
        const at = 4 + i * 7;
        std.mem.writeInt(u32, big[at..][0..4], 1, .little);
        big[at + 4] = 'x';
        std.mem.writeInt(u16, big[at + 5 ..][0..2], 0, .little);
    }

    var out: [4096]u8 = undefined;
    for ([_]struct { value: []const u8, why: []const u8 }{
        .{ .value = big, .why = "stream append: a batch of 1001 records is over the limit of 1000" },
        .{ .value = "not a batch", .why = "stream append: malformed batch" },
    }) |c| {
        const frame = try request(.stream_append, "", "s", c.value);
        defer testing.allocator.free(frame);
        const r = try send(ctx, frame, &out);
        try testing.expectEqual(@backingInt(proto.StatusCode.bad_request), r.status);
        try testing.expectEqualStrings(c.why, r.data);
    }

    // Refused, they made no stream: a read finds none.
    var read = try ctx.cli.run(&.{ "stream", "read", "s", "--limit", "10", "-o", "json" });
    defer read.deinit();
    try testing.expectEqual(@as(u8, 1), read.exit_code);
    try testing.expect(read.stderrContains("stream not found"));
}
