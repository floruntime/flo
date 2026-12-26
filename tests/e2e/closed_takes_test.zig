//! A client that waits for work and goes away takes none: what comes after
//! its close is there for the next client, its attempts untouched.

const std = @import("std");
const testing = std.testing;
const stdx = @import("stdx");
const keyed = @import("helpers/keyed.zig");
const src = @import("src");
const c = std.c;
const proto = src.protocol.proto;
const queue_ops = src.protocol.queue_ops;
const action_ops = src.protocol.action_ops;
const schema = src.protocol.schema;
const TestContext = stdx.testing.TestContext;

/// Waiting clients a test closes, each on its own key: on 12 shards some
/// wait on their own shard and some on another.
const CLIENTS = 12;

const Close = enum { full, half };
const Family = enum { queue, queue_ack, group, action };

fn connect(port: u16) !c.fd_t {
    return stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, port, 1000);
}

fn send(fd: c.fd_t, op: proto.OpCode, key: []const u8, value: []const u8, options: []const u8) !void {
    const req: proto.Request = .{ .header = proto.RequestHeader.init(op, 7), .namespace = "", .key = key, .value = value, .options = options };
    var frame_buf: [1024]u8 = undefined;
    const frame = try keyed.frame(req, &frame_buf);
    if (c.write(fd, frame.ptr, frame.len) != @as(isize, @intCast(frame.len))) return error.ShortWrite;
}

/// One answer from `fd` within `wait_ms`, or null.
fn answer(fd: c.fd_t, buf: []u8, wait_ms: u32) !?proto.Response {
    var got: usize = 0;
    var waited: u32 = 0;
    while (waited <= wait_ms) : (waited += 10) {
        const rc = c.recv(fd, buf[got..].ptr, buf.len - got, c.MSG.DONTWAIT);
        if (rc > 0) got += @intCast(rc) else if (rc == 0) return null;
        if (proto.Response.parse(buf[0..got])) |r| return r else |_| {}
        stdx.time.sleep(10 * std.time.ns_per_ms);
    }
    return null;
}

fn sendDequeue(fd: c.fd_t, queue: []const u8, consumer: []const u8, block_ms: u64, ack: bool) !void {
    var body: [128]u8 = undefined;
    try send(fd, .queue_dequeue, queue, try queue_ops.op("queue.dequeue").request.encodeInto(&body, .{ .consumer = consumer, .count = 1, .lease_ms = 5_000, .block_ms = block_ms, .ack = ack }), "");
}

fn sendAwait(fd: c.fd_t, worker: []const u8, action: []const u8, block_ms: u64) !void {
    var names: [action_ops.ActionName.max_size]u8 = undefined;
    var body: [512]u8 = undefined;
    try send(fd, .action_await, worker, try action_ops.op("action.await").request.encodeInto(&body, .{ .actions = try action_ops.actionNames(&names, &.{action}), .block_ms = block_ms, .request_key = null }), "");
}

fn sendGroupRead(fd: c.fd_t, stream: []const u8, consumer: []const u8, block_ms: u32) !void {
    var body: [128]u8 = undefined;
    var w: usize = 0;
    for ([_][]const u8{ "g", consumer }) |s| {
        std.mem.writeInt(u16, body[w..][0..2], @intCast(s.len), .little);
        @memcpy(body[w + 2 ..][0..s.len], s);
        w += 2 + s.len;
    }
    var opts: [64]u8 = undefined;
    var b = proto.OptionsBuilder.init(&opts);
    try b.addU32(.block_ms, block_ms);
    try send(fd, .stream_group_read, stream, body[0..w], b.getOptions());
}

/// What the next client finds of an item.
const Found = enum { ready, failed_attempt, not_ready };

fn find(ctx: *TestContext, fd: c.fd_t, family: Family, key: []const u8) !Found {
    var buf: [8192]u8 = undefined;
    var diag: schema.Diagnostic = .{};
    switch (family) {
        .queue, .queue_ack => {
            try sendDequeue(fd, key, "next", 0, false);
            const r = (try answer(fd, &buf, 5_000)) orelse return error.NoAnswer;
            try testing.expectEqual(@backingInt(proto.StatusCode.ok), r.header.status);
            const v = try queue_ops.op("queue.dequeue").response.decodeAll(r.data, &diag);
            var it = v.messages.iterator();
            const m = (try it.next()) orelse return .not_ready;
            return if (m.deliveries == 1) .ready else .failed_attempt;
        },
        .action => {
            try sendAwait(fd, "next", key, 0);
            const r = (try answer(fd, &buf, 5_000)) orelse return error.NoAnswer;
            try testing.expectEqual(@backingInt(proto.StatusCode.ok), r.header.status);
            const t = (try action_ops.op("action.await").response.decodeAll(r.data, &diag)).task orelse return .not_ready;
            return if (t.attempt == 1) .ready else .failed_attempt;
        },
        .group => {
            var r = try ctx.cli.run(&.{ "stream", "group", "read", key, "--group", "g", "--consumer", "next", "--limit", "1", "-o", "json" });
            defer r.deinit();
            try testing.expectEqual(@as(u8, 0), r.exit_code);
            if (!r.stdoutContains("\"data\":\"work\"")) return .not_ready;
            return if (r.stdoutContains("\"deliveries\":1")) .ready else .failed_attempt;
        },
    }
}

fn closedTakesNothing(family: Family, shards: u8, how: Close) !void {
    var ctx = try TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = shards } });
    defer ctx.deinit();
    const port = ctx.getPort();
    var keys: [CLIENTS][24]u8 = undefined;
    var fds: [CLIENTS]c.fd_t = undefined;
    for (&keys, &fds, 0..) |*kb, *fd, i| {
        const key = try std.fmt.bufPrint(kb, "closed-takes-{d:0>2}", .{i});
        switch (family) {
            .queue, .queue_ack => {},
            .group => try ctx.exec(&.{ "stream", "group", "create", key, "--group", "g" }),
            .action => try ctx.exec(&.{ "action", "register", key }),
        }
        fd.* = try connect(port);
        switch (family) {
            .queue, .queue_ack => try sendDequeue(fd.*, key, "gone", 60_000, family == .queue_ack),
            .group => try sendGroupRead(fd.*, key, "gone", 60_000),
            .action => try sendAwait(fd.*, key, key, 60_000),
        }
    }
    stdx.time.sleep(500 * std.time.ns_per_ms);
    // Every one is waiting, not refused.
    var buf: [8192]u8 = undefined;
    for (fds) |fd| try testing.expectEqual(@as(?proto.Response, null), try answer(fd, &buf, 0));
    for (fds) |fd| switch (how) {
        .full => _ = c.close(fd),
        .half => try testing.expectEqual(@as(c_int, 0), c.shutdown(fd, c.SHUT.WR)),
    };
    // One that only closed its side is answered as at its wait's end, once,
    // and closed then rather than kept for what it is owed.
    if (how == .half) for (fds) |fd| {
        try expectTookNothing(family, fd);
        _ = c.close(fd);
    };
    stdx.time.sleep(300 * std.time.ns_per_ms);
    for (&keys) |*kb| {
        const key = kb[0.."closed-takes-00".len];
        switch (family) {
            .queue, .queue_ack => try ctx.exec(&.{ "queue", "enqueue", key, "work" }),
            .group => try ctx.exec(&.{ "stream", "append", key, "work" }),
            .action => try ctx.exec(&.{ "action", "invoke", key, "work" }),
        }
    }
    stdx.time.sleep(300 * std.time.ns_per_ms);

    const next = try connect(port);
    defer _ = c.close(next);
    var ready: usize = 0;
    for (&keys) |*kb| {
        if (try find(ctx, next, family, kb[0.."closed-takes-00".len]) == .ready) ready += 1;
    }
    try testing.expectEqual(@as(usize, CLIENTS), ready);
}

/// `fd`'s one answer, of nothing taken, then its end, well inside the 8 s a
/// half-closed connection may be kept.
fn expectTookNothing(family: Family, fd: c.fd_t) !void {
    var buf: [1024]u8 = undefined;
    var got: usize = 0;
    var waited: u32 = 0;
    while (true) : (waited += 10) {
        const rc = c.recv(fd, buf[got..].ptr, buf.len - got, c.MSG.DONTWAIT);
        if (rc == 0) break;
        if (rc > 0) got += @intCast(rc) else stdx.time.sleep(10 * std.time.ns_per_ms);
        if (waited > 4_000) return error.KeptOpen;
    }
    const r = try proto.Response.parse(buf[0..got]);
    try testing.expectEqual(got, @sizeOf(proto.ResponseHeader) + r.data.len);
    try testing.expectEqual(@backingInt(proto.StatusCode.ok), r.header.status);
    var diag: schema.Diagnostic = .{};
    switch (family) {
        .queue, .queue_ack => try testing.expectEqual(@as(u32, 0), (try queue_ops.op("queue.dequeue").response.decodeAll(r.data, &diag)).messages.count),
        .action => try testing.expect((try action_ops.op("action.await").response.decodeAll(r.data, &diag)).task == null),
        .group => try testing.expectEqualSlices(u8, &@as([28]u8, @splat(0)), r.data),
    }
}

test "e2e/closed-takes: a closed client's waiting dequeue with ack loses no message" {
    try closedTakesNothing(.queue_ack, 1, .full);
    try closedTakesNothing(.queue_ack, 12, .full);
}

test "e2e/closed-takes: a half-closed client's waiting dequeue with ack loses no message" {
    try closedTakesNothing(.queue_ack, 1, .half);
    try closedTakesNothing(.queue_ack, 12, .half);
}

test "e2e/closed-takes: a closed client's waiting dequeue leases no message" {
    try closedTakesNothing(.queue, 1, .full);
    try closedTakesNothing(.queue, 12, .full);
}

test "e2e/closed-takes: a half-closed client's waiting dequeue leases no message" {
    try closedTakesNothing(.queue, 1, .half);
    try closedTakesNothing(.queue, 12, .half);
}

test "e2e/closed-takes: a closed client's waiting group read leases no record" {
    try closedTakesNothing(.group, 1, .full);
    try closedTakesNothing(.group, 12, .full);
}

test "e2e/closed-takes: a half-closed client's waiting group read leases no record" {
    try closedTakesNothing(.group, 1, .half);
    try closedTakesNothing(.group, 12, .half);
}

test "e2e/closed-takes: a closed client's waiting await holds no run" {
    try closedTakesNothing(.action, 1, .full);
    try closedTakesNothing(.action, 12, .full);
}

test "e2e/closed-takes: a half-closed client's waiting await holds no run" {
    try closedTakesNothing(.action, 1, .half);
    try closedTakesNothing(.action, 12, .half);
}

test "e2e/closed-takes: with sync durability, a dequeue with ack from a client that half-closes at once comes to it, once" {
    for ([_]u8{ 1, 12 }) |shards| {
        var ctx = try TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = shards, .durability = .sync } });
        defer ctx.deinit();
        var keys: [CLIENTS][24]u8 = undefined;
        for (&keys, 0..) |*kb, i| try ctx.exec(&.{ "queue", "enqueue", try std.fmt.bufPrint(kb, "acked-takes-{d:0>2}", .{i}), "work" });
        const len = "acked-takes-00".len;
        var buf: [8192]u8 = undefined;
        var diag: schema.Diagnostic = .{};
        for (&keys) |*kb| {
            const fd = try connect(ctx.getPort());
            defer _ = c.close(fd);
            try sendDequeue(fd, kb[0..len], "gone", 0, true);
            try testing.expectEqual(@as(c_int, 0), c.shutdown(fd, c.SHUT.WR));
            const r = (try answer(fd, &buf, 5_000)) orelse return error.NoAnswer;
            try testing.expectEqual(@backingInt(proto.StatusCode.ok), r.header.status);
            const v = try queue_ops.op("queue.dequeue").response.decodeAll(r.data, &diag);
            try testing.expectEqual(@as(u32, 1), v.messages.count);
        }
        // Past the 5 s lease it would have come back from.
        stdx.time.sleep(7 * std.time.ns_per_s);
        const next = try connect(ctx.getPort());
        defer _ = c.close(next);
        for (&keys) |*kb| try testing.expectEqual(Found.not_ready, try find(ctx, next, .queue, kb[0..len]));
    }
}

test "e2e/closed-takes: a half-closed client's waiting stream read is kept, and gets the record" {
    for ([_]u8{ 1, 12 }) |shards| {
        var ctx = try TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = shards } });
        defer ctx.deinit();
        var keys: [CLIENTS][24]u8 = undefined;
        var fds: [CLIENTS]c.fd_t = undefined;
        const len = "kept-reads-00".len;
        for (&keys, &fds, 0..) |*kb, *fd, i| {
            const key = try std.fmt.bufPrint(kb, "kept-reads-{d:0>2}", .{i});
            try ctx.exec(&.{ "stream", "create", key });
            fd.* = try connect(ctx.getPort());
            var opts: [64]u8 = undefined;
            var b = proto.OptionsBuilder.init(&opts);
            try b.addU32(.block_ms, 60_000);
            try send(fd.*, .stream_read, key, "", b.getOptions());
        }
        defer for (fds) |fd| {
            _ = c.close(fd);
        };
        stdx.time.sleep(500 * std.time.ns_per_ms);
        var buf: [8192]u8 = undefined;
        for (fds) |fd| try testing.expectEqual(@as(?proto.Response, null), try answer(fd, &buf, 0));
        for (fds) |fd| try testing.expectEqual(@as(c_int, 0), c.shutdown(fd, c.SHUT.WR));
        stdx.time.sleep(300 * std.time.ns_per_ms);
        for (&keys) |*kb| try ctx.exec(&.{ "stream", "append", kb[0..len], "kept-4c1e" });
        for (fds) |fd| {
            const r = (try answer(fd, &buf, 5_000)) orelse return error.NoAnswer;
            try testing.expectEqual(@backingInt(proto.StatusCode.ok), r.header.status);
            try testing.expect(std.mem.indexOf(u8, r.data, "kept-4c1e") != null);
        }
    }
}
