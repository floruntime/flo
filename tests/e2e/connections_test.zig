//! Connections that last no time at all: the server closes its side and goes
//! on serving.

const std = @import("std");
const testing = std.testing;
const stdx = @import("stdx");
const keyed = @import("helpers/keyed.zig");
const c = std.c;
const posix = std.posix;
const ServerProcess = stdx.testing.ServerProcess;
const proto = @import("src").protocol.proto;
const RequestBuilder = @import("src").protocol.request_builder.RequestBuilder;
const kv_ops = @import("src").protocol.kv_ops;

const CONNECTIONS = 512;
const BURST = 64;

/// Open connections to `port` and close each at once, some after sending
/// `bytes`: part of a request, or a whole one.
fn shortLivedConnections(port: u16, bytes: []const []const u8) !void {
    const addr: c.sockaddr.in = .{ .port = std.mem.nativeToBig(u16, port), .addr = std.mem.nativeToBig(u32, 0x7f000001) };
    for (0..CONNECTIONS) |i| {
        const fd = c.socket(c.AF.INET, c.SOCK.STREAM, 0);
        try testing.expect(fd >= 0);
        try testing.expectEqual(@as(c_int, 0), c.connect(fd, @ptrCast(&addr), @sizeOf(c.sockaddr.in)));
        // Every other one sends nothing.
        if (i % 2 == 1) {
            const these = bytes[(i / 2) % bytes.len];
            _ = c.write(fd, these.ptr, these.len);
        }
        const no_linger = extern struct { onoff: c_int, linger: c_int }{ .onoff = 1, .linger = 0 };
        _ = c.setsockopt(fd, posix.SOL.SOCKET, posix.SO.LINGER, &no_linger, @sizeOf(@TypeOf(no_linger)));
        _ = c.close(fd);
        if (i % BURST == BURST - 1) stdx.time.sleep(2 * std.time.ns_per_ms);
    }
}

fn expectKvServes(allocator: std.mem.Allocator, server: *ServerProcess) !void {
    var ep: [32]u8 = undefined;
    const cli = try stdx.testing.CliRunner.init(allocator, server.flo_binary, try std.fmt.bufPrint(&ep, "127.0.0.1:{d}", .{server.getPort()}));
    defer cli.deinit();
    var put = try cli.run(&.{ "kv", "set", "after-connections", "still-serving" });
    defer put.deinit();
    var got = try cli.run(&.{ "kv", "get", "after-connections" });
    defer got.deinit();
    try testing.expect(got.stdoutContains("still-serving"));
}

/// An HTTP listener still answers a whole request.
fn expectHttpAnswers(port: u16, path: []const u8) !void {
    const addr: c.sockaddr.in = .{ .port = std.mem.nativeToBig(u16, port), .addr = std.mem.nativeToBig(u32, 0x7f000001) };
    const fd = c.socket(c.AF.INET, c.SOCK.STREAM, 0);
    defer _ = c.close(fd);
    try testing.expectEqual(@as(c_int, 0), c.connect(fd, @ptrCast(&addr), @sizeOf(c.sockaddr.in)));
    var req: [128]u8 = undefined;
    const text = try std.fmt.bufPrint(&req, "GET {s} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n", .{path});
    _ = c.write(fd, text.ptr, text.len);
    var answer: [16]u8 = undefined;
    const n = c.read(fd, &answer, answer.len);
    try testing.expect(n > 0);
    try testing.expect(std.mem.startsWith(u8, answer[0..@intCast(n)], "HTTP/1.1 "));
}

test "e2e/connections: short-lived connections leave the client, metrics and dashboard ports serving" {
    const allocator = testing.allocator;
    const server = try ServerProcess.initWithConfig(allocator, .{ .shards = 1, .metrics_enabled = true, .dashboard_enabled = true });
    defer server.deinit();
    try server.start();

    var builder = RequestBuilder.init(allocator);
    const request = builder.build(proto.OpCode.kv_get, "default", "a-key", "", "");
    var frame: [256]u8 = undefined;
    const whole = try keyed.frame(request, &frame);
    try shortLivedConnections(server.getPort(), &.{ whole[0 .. whole.len / 2], whole });
    try expectKvServes(allocator, server);

    try shortLivedConnections(server.getMetricsPort(), &.{ "GET /me", "GET /metrics HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n" });
    try expectHttpAnswers(server.getMetricsPort(), "/metrics");

    try shortLivedConnections(server.getDashboardPort(), &.{ "GET /he", "GET / HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n" });
    try expectHttpAnswers(server.getDashboardPort(), "/");
    try expectKvServes(allocator, server);
}

test "e2e/connections: short-lived connections leave the node serving" {
    const allocator = testing.allocator;
    const server = try ServerProcess.initWithConfig(allocator, .{ .shards = 1, .cluster_enabled = true });
    defer server.deinit();
    try server.start();

    try shortLivedConnections(server.getRaftPort(), &.{"\x00\x01"});
    try expectKvServes(allocator, server);
}

/// Connect to `port` and keep the socket open (the caller closes it).
fn connectKept(port: u16) !c_int {
    const addr: c.sockaddr.in = .{ .port = std.mem.nativeToBig(u16, port), .addr = std.mem.nativeToBig(u32, 0x7f000001) };
    const fd = c.socket(c.AF.INET, c.SOCK.STREAM, 0);
    if (fd < 0) return error.Socket;
    errdefer _ = c.close(fd);
    if (c.connect(fd, @ptrCast(&addr), @sizeOf(c.sockaddr.in)) != 0) return error.Connect;
    stdx.net.sysFcntlSetNonblocking(fd) catch {};
    return fd;
}

/// A non-blocking read: 0 (EOF) or ECONNRESET means the server closed its side;
/// EAGAIN means the connection is still held open.
fn closedByServer(fd: c_int) bool {
    var buf: [1]u8 = undefined;
    const n = c.read(fd, &buf, 1);
    if (n == 0) return true;
    if (n < 0) return std.posix.errno(@as(c_int, -1)) == .CONNRESET;
    return false;
}

/// Held open and told nothing: a read finds no data and no end. A connection
/// refused for its address has a refusal frame waiting, so it fails this.
fn heldQuiet(fd: c_int) bool {
    var buf: [1]u8 = undefined;
    const n = c.read(fd, &buf, 1);
    return n < 0 and std.posix.errno(@as(c_int, -1)) == .AGAIN;
}

fn waitClosedByServer(fd: c_int) bool {
    var tries: usize = 0;
    while (tries < 200) : (tries += 1) {
        if (closedByServer(fd)) return true;
        stdx.time.sleep(5 * std.time.ns_per_ms);
    }
    return false;
}

test "e2e/connections: at the cap a new connection is refused while the held ones work, and a freed slot is reused" {
    const allocator = testing.allocator;
    const server = try ServerProcess.initWithConfig(allocator, .{ .shards = 1, .extra_config = "[server]\nmax_connections = 3\nmax_connections_per_address = 0\n" });
    defer server.deinit();
    try server.start();
    const port = server.getPort();

    // Three connections reserve the three slots; give the acceptor time to
    // accept and reserve all of them.
    var held: [3]c_int = .{ -1, -1, -1 };
    defer for (held) |fd| {
        if (fd >= 0) _ = c.close(fd);
    };
    for (&held) |*fd| fd.* = try connectKept(port);
    stdx.time.sleep(150 * std.time.ns_per_ms);

    // A fourth is accepted and closed at once; the three held ones stay open.
    const fourth = try connectKept(port);
    defer _ = c.close(fourth);
    try testing.expect(waitClosedByServer(fourth));
    for (held) |fd| try testing.expect(!closedByServer(fd));

    // An operator still gets in: the admin socket has no part in the cap.
    const cli = try stdx.testing.CliRunner.init(allocator, server.flo_binary, "127.0.0.1:1");
    defer cli.deinit();
    var status = try cli.runRaw(&.{ "cluster", "status", "--config", server.adminConfig().?, "-o", "json" });
    defer status.deinit();
    try testing.expectEqual(@as(u8, 0), status.exit_code);
    try testing.expect(status.stdoutContains("\"address\":"));

    // Free one slot: the shard releases it on close, so a new connection is
    // accepted and held, not refused.
    _ = c.close(held[0]);
    held[0] = -1;
    stdx.time.sleep(150 * std.time.ns_per_ms);
    const fifth = try connectKept(port);
    defer _ = c.close(fifth);
    stdx.time.sleep(50 * std.time.ns_per_ms);
    try testing.expect(!closedByServer(fifth));
}

/// Each of `count` connections sends `bytes` and closes its side with a
/// FIN (no reset), keeping its socket: the server closes its end.
fn sendAndShutWrite(port: u16, bytes: []const u8, fds: []c_int) !void {
    for (fds) |*fd| {
        fd.* = try connectKept(port);
        _ = c.write(fd.*, bytes.ptr, bytes.len);
        try testing.expectEqual(@as(c_int, 0), c.shutdown(fd.*, c.SHUT.WR));
    }
}

test "e2e/connections: a client that sends part of a request and closes its side is closed, and its slot freed" {
    const allocator = testing.allocator;
    const server = try ServerProcess.initWithConfig(allocator, .{ .shards = 1, .extra_config = "[server]\nmax_connections = 4\nmax_connections_per_address = 0\n" });
    defer server.deinit();
    try server.start();
    const port = server.getPort();

    var builder = RequestBuilder.init(allocator);
    const request = builder.build(proto.OpCode.kv_get, "default", "a-key", "", "");
    var frame: [256]u8 = undefined;
    const whole = try keyed.frame(request, &frame);

    // Rounds of four use every slot; each must be given back for the next.
    for (0..8) |_| {
        var fds: [4]c_int = .{ -1, -1, -1, -1 };
        defer for (fds) |fd| {
            if (fd >= 0) _ = c.close(fd);
        };
        try sendAndShutWrite(port, whole[0 .. whole.len / 2], &fds);
        for (fds) |fd| try testing.expect(waitClosedByServer(fd));
        stdx.time.sleep(50 * std.time.ns_per_ms);
    }
    // All four slots are free: four held connections are kept, not refused.
    var held: [4]c_int = .{ -1, -1, -1, -1 };
    defer for (held) |fd| {
        if (fd >= 0) _ = c.close(fd);
    };
    for (&held) |*fd| fd.* = try connectKept(port);
    stdx.time.sleep(150 * std.time.ns_per_ms);
    for (held) |fd| try testing.expect(!closedByServer(fd));
}

/// Sends `n` whole gets for keys spread over the shards, closes its write
/// side, and reads to the end: every answer comes before the close.
fn halfClosedAnswered(allocator: std.mem.Allocator, port: u16, n: usize) !void {
    var wire: std.ArrayList(u8) = .empty;
    defer wire.deinit(allocator);
    var builder = RequestBuilder.init(allocator);
    var body: [64]u8 = undefined;
    const get = try kv_ops.plainGetBody(&body);
    for (0..n) |i| {
        var key: [32]u8 = undefined;
        const request = builder.build(proto.OpCode.kv_get, "default", try std.fmt.bufPrint(&key, "half-closed-{d}", .{i}), get, "");
        var frame: [256]u8 = undefined;
        try wire.appendSlice(allocator, try keyed.frame(request, &frame));
    }
    const fd = try connectKept(port);
    defer _ = c.close(fd);
    try testing.expectEqual(@as(isize, @intCast(wire.items.len)), c.write(fd, wire.items.ptr, wire.items.len));
    try testing.expectEqual(@as(c_int, 0), c.shutdown(fd, c.SHUT.WR));

    var got: std.ArrayList(u8) = .empty;
    defer got.deinit(allocator);
    var buf: [4096]u8 = undefined;
    var ended = false;
    for (0..1000) |_| {
        const r = c.read(fd, &buf, buf.len);
        if (r == 0) {
            ended = true;
            break;
        }
        if (r < 0) {
            stdx.time.sleep(5 * std.time.ns_per_ms);
            continue;
        }
        try got.appendSlice(allocator, buf[0..@intCast(r)]);
    }
    try testing.expect(ended);
    var off: usize = 0;
    var answers: usize = 0;
    while (off < got.items.len) : (answers += 1) {
        const resp = try proto.Response.parse(got.items[off..]);
        try testing.expectEqual(@backingInt(proto.StatusCode.not_found), resp.header.status);
        off += @sizeOf(proto.ResponseHeader) + resp.data.len;
    }
    try testing.expectEqual(n, answers);
}

test "e2e/connections: a client that sends whole requests and closes its side is answered, then closed" {
    const allocator = testing.allocator;
    const server = try ServerProcess.initWithConfig(allocator, .{ .shards = 1 });
    defer server.deinit();
    try server.start();
    for (0..4) |_| try halfClosedAnswered(allocator, server.getPort(), 16);
    try expectKvServes(allocator, server);
}

test "e2e/connections: on several shards, a half-closed client is answered by every shard, then closed" {
    const allocator = testing.allocator;
    const server = try ServerProcess.initWithConfig(allocator, .{ .shards = 4 });
    defer server.deinit();
    try server.start();
    for (0..4) |_| try halfClosedAnswered(allocator, server.getPort(), 16);
    try expectKvServes(allocator, server);
}

/// Sends `wire` on one connection, closes its write side, and reads to the
/// end: the answers, in order, as statuses.
fn halfClosedStatuses(allocator: std.mem.Allocator, port: u16, wire: []const u8, out: *std.ArrayList(u8)) !void {
    const fd = try connectKept(port);
    defer _ = c.close(fd);
    var off: usize = 0;
    while (off < wire.len) {
        const w = c.write(fd, wire[off..].ptr, wire.len - off);
        if (w > 0) off += @intCast(w) else stdx.time.sleep(std.time.ns_per_ms);
    }
    try testing.expectEqual(@as(c_int, 0), c.shutdown(fd, c.SHUT.WR));
    var got: std.ArrayList(u8) = .empty;
    defer got.deinit(allocator);
    var buf: [16384]u8 = undefined;
    var ended = false;
    for (0..2000) |_| {
        const r = c.read(fd, &buf, buf.len);
        if (r == 0) {
            ended = true;
            break;
        }
        if (r < 0) {
            stdx.time.sleep(5 * std.time.ns_per_ms);
            continue;
        }
        try got.appendSlice(allocator, buf[0..@intCast(r)]);
    }
    try testing.expect(ended);
    var at: usize = 0;
    while (at < got.items.len) {
        const resp = try proto.Response.parse(got.items[at..]);
        try out.append(allocator, resp.header.status);
        at += @sizeOf(proto.ResponseHeader) + resp.data.len;
    }
}

/// `n` requests of `op` for keys `{prefix}{i}`, with `body`.
fn frames(allocator: std.mem.Allocator, op: proto.OpCode, prefix: []const u8, n: usize, body: []const u8) !std.ArrayList(u8) {
    var wire: std.ArrayList(u8) = .empty;
    errdefer wire.deinit(allocator);
    var builder = RequestBuilder.init(allocator);
    for (0..n) |i| {
        var key: [48]u8 = undefined;
        const request = builder.build(op, "default", try std.fmt.bufPrint(&key, "{s}{d}", .{ prefix, i }), body, "");
        var frame: [512]u8 = undefined;
        try wire.appendSlice(allocator, try keyed.frame(request, &frame));
    }
    return wire;
}

fn countStatus(statuses: []const u8, status: proto.StatusCode) usize {
    var n: usize = 0;
    for (statuses) |s| n += @intFromBool(s == @backingInt(status));
    return n;
}

test "e2e/connections: on several shards, a half-closed client's pipelined requests are all answered, past what may be out at once" {
    const allocator = testing.allocator;
    const server = try ServerProcess.initWithConfig(allocator, .{ .shards = 4 });
    defer server.deinit();
    try server.start();
    const port = server.getPort();
    var body: [128]u8 = undefined;

    for ([_]usize{ 65, 200 }) |n| {
        var wire = try frames(allocator, .kv_get, "pipelined-get-", n, try kv_ops.plainGetBody(&body));
        defer wire.deinit(allocator);
        var statuses: std.ArrayList(u8) = .empty;
        defer statuses.deinit(allocator);
        try halfClosedStatuses(allocator, port, wire.items, &statuses);
        try testing.expectEqual(n, statuses.items.len);
        try testing.expectEqual(n, countStatus(statuses.items, .not_found));
    }

    // Writes: every one acked, and every acked one there.
    var sets = try frames(allocator, .kv_put, "pipelined-set-", 200, try kv_ops.plainSetBody(&body, "v"));
    defer sets.deinit(allocator);
    var acks: std.ArrayList(u8) = .empty;
    defer acks.deinit(allocator);
    try halfClosedStatuses(allocator, port, sets.items, &acks);
    try testing.expectEqual(@as(usize, 200), acks.items.len);
    try testing.expectEqual(@as(usize, 200), countStatus(acks.items, .ok));
    var gets = try frames(allocator, .kv_get, "pipelined-set-", 200, try kv_ops.plainGetBody(&body));
    defer gets.deinit(allocator);
    var found: std.ArrayList(u8) = .empty;
    defer found.deinit(allocator);
    try halfClosedStatuses(allocator, port, gets.items, &found);
    try testing.expectEqual(@as(usize, 200), countStatus(found.items, .ok));
}

test "e2e/connections: on several shards, a half-closed client's parked reads are each answered when they end" {
    const allocator = testing.allocator;
    const server = try ServerProcess.initWithConfig(allocator, .{ .shards = 4 });
    defer server.deinit();
    try server.start();
    var body: [128]u8 = undefined;
    const wait = try kv_ops.op("kv.get").request.encodeInto(&body, .{ .wait_ms = 2_000, .wait_for = .exists, .txn = null });
    var wire = try frames(allocator, .kv_get, "parked-", 12, wait);
    defer wire.deinit(allocator);
    var statuses: std.ArrayList(u8) = .empty;
    defer statuses.deinit(allocator);
    try halfClosedStatuses(allocator, server.getPort(), wire.items, &statuses);
    try testing.expectEqual(@as(usize, 12), statuses.items.len);
}

/// The server's `flo_connections_current`.
fn connectionsNow(port: u16) !u64 {
    return metricNow(port, "flo_connections_current");
}

fn metricNow(port: u16, metric: []const u8) !u64 {
    const fd = try connectKept(port);
    defer _ = c.close(fd);
    const req = "GET /metrics HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n";
    _ = c.write(fd, req.ptr, req.len);
    var body: [1 << 17]u8 = undefined;
    var total: usize = 0;
    for (0..2000) |_| {
        const r = c.read(fd, body[total..].ptr, body.len - total);
        if (r == 0) break;
        if (r < 0) {
            stdx.time.sleep(std.time.ns_per_ms);
            continue;
        }
        total += @intCast(r);
    }
    var name_buf: [96]u8 = undefined;
    const name = try std.fmt.bufPrint(&name_buf, "\n{s} ", .{metric});
    const at = std.mem.indexOf(u8, body[0..total], name) orelse return error.NoMetric;
    const rest = body[at + name.len .. total];
    const end = std.mem.indexOfScalar(u8, rest, '\n') orelse rest.len;
    return std.fmt.parseInt(u64, std.mem.trim(u8, rest[0..end], " \r"), 10);
}

test "e2e/connections: clients that are answered and close free their connections at once" {
    const allocator = testing.allocator;
    const server = try ServerProcess.initWithConfig(allocator, .{ .shards = 1, .metrics_enabled = true });
    defer server.deinit();
    try server.start();
    const port = server.getPort();
    const baseline = try connectionsNow(server.getMetricsPort());

    var body: [128]u8 = undefined;
    var builder = RequestBuilder.init(allocator);
    const request = builder.build(proto.OpCode.kv_get, "default", "a-key", try kv_ops.plainGetBody(&body), "");
    var frame: [256]u8 = undefined;
    const whole = try keyed.frame(request, &frame);
    const N = 1000;
    var fds: [N]c_int = undefined;
    for (&fds) |*fd| {
        fd.* = try connectKept(port);
        _ = c.write(fd.*, whole.ptr, whole.len);
    }
    var answer: [256]u8 = undefined;
    for (fds) |fd| {
        var tries: usize = 0;
        while (c.read(fd, &answer, answer.len) <= 0 and tries < 1000) : (tries += 1) stdx.time.sleep(std.time.ns_per_ms);
    }
    for (fds) |fd| _ = c.close(fd);
    stdx.time.sleep(std.time.ns_per_s);
    try testing.expectEqual(baseline, try connectionsNow(server.getMetricsPort()));
}

test "e2e/connections: a request not sent in full in time is refused and closed; a silent connection is kept" {
    const allocator = testing.allocator;
    const server = try ServerProcess.initWithConfig(allocator, .{ .shards = 1, .metrics_enabled = true, .extra_config = "[server]\nrequest_receive_timeout_ms = 1000\n" });
    defer server.deinit();
    try server.start();
    const port = server.getPort();

    var builder = RequestBuilder.init(allocator);
    var body: [64]u8 = undefined;
    const request = builder.build(proto.OpCode.kv_get, "default", "a-key", try kv_ops.plainGetBody(&body), "");
    var frame: [256]u8 = undefined;
    const whole = try keyed.frame(request, &frame);

    const cut = try connectKept(port);
    defer _ = c.close(cut);
    const header = @sizeOf(proto.RequestHeader);
    try testing.expectEqual(@as(isize, header + 3), c.write(cut, whole.ptr, header + 3));

    // Refused with its request id, then closed, within the second's walk.
    var got: [512]u8 = undefined;
    var total: usize = 0;
    var ended = false;
    for (0..600) |_| {
        const n = c.read(cut, got[total..].ptr, got.len - total);
        if (n == 0) {
            ended = true;
            break;
        }
        if (n > 0) total += @intCast(n) else stdx.time.sleep(10 * std.time.ns_per_ms);
    }
    try testing.expect(ended);
    const resp = try proto.Response.parse(got[0..total]);
    try testing.expectEqual(request.header.request_id, resp.header.request_id);
    try testing.expectEqual(@backingInt(proto.StatusCode.bad_request), resp.header.status);
    try testing.expectEqualStrings("bad request: request not received in full in time", (try resp.refused()).message);
    try testing.expectEqual(@as(u64, 1), try metricNow(server.getMetricsPort(), "flo_receive_timeouts_total"));

    // Nothing sent: not this deadline. Nor between requests: one answered,
    // then quiet for several times the limit, is kept and serves again.
    // Opened only now: one that shows no key has 5 s in all.
    const silent = try connectKept(port);
    defer _ = c.close(silent);
    const between = try connectKept(port);
    defer _ = c.close(between);
    try testing.expectEqual(@as(isize, @intCast(whole.len)), c.write(between, whole.ptr, whole.len));
    try testing.expect(try readAnswers(between, 1, 5_000) == 1);
    stdx.time.sleep(3_500 * std.time.ns_per_ms);
    for ([_]c_int{ silent, between }) |fd| {
        try testing.expect(!closedByServer(fd));
        try testing.expectEqual(@as(isize, @intCast(whole.len)), c.write(fd, whole.ptr, whole.len));
        try testing.expect(try readAnswers(fd, 1, 5_000) == 1);
    }
    try expectKvServes(allocator, server);
}

test "e2e/connections: a client that showed a good key is kept however long it is quiet; one that never showed one is told after 5 s, and closed" {
    const admin_key: []const u8 = stdx.io.getenv("FLO_ADMIN_KEY") orelse "";
    if (admin_key.len == 0) return error.SkipZigTest;
    const server = try ServerProcess.initWithConfig(testing.allocator, .{ .shards = 2 });
    defer server.deinit();
    try server.start();
    var builder = RequestBuilder.init(testing.allocator);
    var body: [64]u8 = undefined;
    const request = builder.build(proto.OpCode.kv_get, "default", "a-key", try kv_ops.plainGetBody(&body), "");
    var frame: [256]u8 = undefined;
    const whole = try keyed.frame(request, &frame);
    var bare_buf: [256]u8 = undefined;
    const bare = try request.serialize(&bare_buf);

    // Several, so that each shard has some.
    var good: [4]c_int = @splat(-1);
    defer for (good) |fd| if (fd >= 0) {
        _ = c.close(fd);
    };
    for (&good) |*fd| {
        fd.* = try connectKept(server.getPort());
        try testing.expectEqual(@as(isize, @intCast(whole.len)), c.write(fd.*, whole.ptr, whole.len));
        try testing.expectEqual(@as(usize, 1), try readAnswers(fd.*, 1, 5_000));
    }
    const silent = try connectKept(server.getPort());
    defer _ = c.close(silent);
    stdx.time.sleep(7_500 * std.time.ns_per_ms);
    var got: [512]u8 = undefined;
    const n = c.read(silent, &got, got.len);
    try testing.expect(n > 0);
    try testing.expectEqual(proto.Reason.no_key, (try (try proto.Response.parse(got[0..@intCast(n)])).refused()).reason);
    try testing.expect(waitClosedByServer(silent));
    // A key is sent once: later requests carry none.
    for (good) |fd| {
        try testing.expectEqual(@as(isize, @intCast(bare.len)), c.write(fd, bare.ptr, bare.len));
        try testing.expectEqual(@as(usize, 1), try readAnswers(fd, 1, 5_000));
    }
}

/// Reads answers off `fd` until `want` have come whole or `timeout_ms`
/// passes; how many came.
fn readAnswers(fd: c_int, want: usize, timeout_ms: u64) !usize {
    var buf: [4096]u8 = undefined;
    var have: usize = 0;
    var got: usize = 0;
    const deadline = stdx.time.monotonicMs() + timeout_ms;
    while (got < want and stdx.time.monotonicMs() < deadline) {
        const n = c.read(fd, buf[have..].ptr, buf.len - have);
        if (n == 0) return error.Closed;
        if (n < 0) {
            stdx.time.sleep(5 * std.time.ns_per_ms);
            continue;
        }
        have += @intCast(n);
        while (have >= @sizeOf(proto.ResponseHeader)) {
            const h = std.mem.bytesToValue(proto.ResponseHeader, buf[0..@sizeOf(proto.ResponseHeader)]);
            const size = @sizeOf(proto.ResponseHeader) + h.data_len;
            if (have < size) break;
            got += 1;
            std.mem.copyForwards(u8, &buf, buf[size..have]);
            have -= size;
        }
    }
    return got;
}

const WRITE_STALL_MS = @import("src").node.shard.WRITE_STALL_MS;
const BIG_VALUE = 250_000;
const BIG_ANSWERS = 12;

/// `BIG_ANSWERS` keys of `BIG_VALUE` bytes each, and a connection that has
/// asked for all of them and read nothing yet.
fn askForBigAnswers(allocator: std.mem.Allocator, port: u16) !c_int {
    const value = try allocator.alloc(u8, BIG_VALUE);
    defer allocator.free(value);
    @memset(value, 'v');
    const body = try allocator.alloc(u8, BIG_VALUE + 64);
    defer allocator.free(body);
    const frame = try allocator.alloc(u8, BIG_VALUE + 512);
    defer allocator.free(frame);
    var builder = RequestBuilder.init(allocator);
    const writer = try connectKept(port);
    defer _ = c.close(writer);
    var key: [16]u8 = undefined;
    for (0..BIG_ANSWERS) |i| {
        const req = builder.build(proto.OpCode.kv_put, "default", try std.fmt.bufPrint(&key, "big-{d}", .{i}), try kv_ops.plainSetBody(body, value), "");
        try writeAll(writer, try keyed.frame(req, frame));
        try testing.expect(try readAnswers(writer, 1, 10_000) == 1);
    }
    const reader = try connectSegmented(port);
    errdefer _ = c.close(reader);
    var get_body: [64]u8 = undefined;
    var get_frame: [256]u8 = undefined;
    for (0..BIG_ANSWERS) |i| {
        const req = builder.build(proto.OpCode.kv_get, "default", try std.fmt.bufPrint(&key, "big-{d}", .{i}), try kv_ops.plainGetBody(&get_body), "");
        try writeAll(reader, try keyed.frame(req, &get_frame));
    }
    return reader;
}

/// A connection whose segments are an Ethernet path's 1,460 bytes, not
/// loopback's 64 KiB, so its window reopens as it would over a network.
/// Linux only: macOS refuses to set a client's segment size.
fn connectSegmented(port: u16) !c_int {
    const addr: c.sockaddr.in = .{ .port = std.mem.nativeToBig(u16, port), .addr = std.mem.nativeToBig(u32, 0x7f000001) };
    const fd = c.socket(c.AF.INET, c.SOCK.STREAM, 0);
    if (fd < 0) return error.Socket;
    errdefer _ = c.close(fd);
    const mss: c_int = 1460;
    if (@import("builtin").os.tag == .linux and c.setsockopt(fd, c.IPPROTO.TCP, c.TCP.MAXSEG, std.mem.asBytes(&mss), @sizeOf(c_int)) != 0) return error.SetMss;
    if (c.connect(fd, @ptrCast(&addr), @sizeOf(c.sockaddr.in)) != 0) return error.Connect;
    stdx.net.sysFcntlSetNonblocking(fd) catch {};
    return fd;
}

fn writeAll(fd: c_int, bytes: []const u8) !void {
    var off: usize = 0;
    var tries: usize = 0;
    while (off < bytes.len) : (tries += 1) {
        if (tries > 100_000) return error.WriteStuck;
        const n = c.write(fd, bytes[off..].ptr, bytes.len - off);
        if (n > 0) off += @intCast(n) else stdx.time.sleep(std.time.ns_per_ms);
    }
}

test "e2e/connections: a client reading its answers at 16 KiB/s is kept past the stall, and gets every byte" {
    // Needs a network-sized segment; see `connectSegmented`.
    if (@import("builtin").os.tag != .linux) return error.SkipZigTest;
    const allocator = testing.allocator;
    const server = try ServerProcess.initWithConfig(allocator, .{ .shards = 1, .metrics_enabled = true });
    defer server.deinit();
    try server.start();
    const reader = try askForBigAnswers(allocator, server.getPort());
    defer _ = c.close(reader);

    // 90 s at 16 KiB/s, three stall windows, behind more unread answers
    // than the kernel buffers hold. The old stall, which counted only the
    // server's own writes, cut this reader.
    var total: usize = 0;
    var chunk: [16 * 1024]u8 = undefined;
    for (0..90) |_| {
        stdx.time.sleep(std.time.ns_per_s);
        const n = c.read(reader, &chunk, chunk.len);
        try testing.expect(n != 0);
        if (n > 0) total += @intCast(n);
    }
    // Then the rest, as fast as it comes.
    const want = BIG_ANSWERS * (@sizeOf(proto.ResponseHeader) + BIG_VALUE);
    var big: [1 << 16]u8 = undefined;
    const deadline = stdx.time.monotonicMs() + 30_000;
    while (total < want and stdx.time.monotonicMs() < deadline) {
        const n = c.read(reader, &big, big.len);
        try testing.expect(n != 0);
        if (n > 0) total += @intCast(n) else stdx.time.sleep(std.time.ns_per_ms);
    }
    try testing.expect(total >= want);
    try testing.expectEqual(@as(u64, 0), try metricNow(server.getMetricsPort(), "flo_write_stalls_total"));
}

test "e2e/connections: a client that reads none of its answers is closed after the 30 s stall" {
    const allocator = testing.allocator;
    const server = try ServerProcess.initWithConfig(allocator, .{ .shards = 1, .metrics_enabled = true });
    defer server.deinit();
    try server.start();
    const reader = try askForBigAnswers(allocator, server.getPort());
    defer _ = c.close(reader);
    const asked = stdx.time.monotonicMs();
    // Read nothing. The close sits behind the unread answers, out of the
    // client's sight: the server's count shows it.
    var closed_at: ?u64 = null;
    while (stdx.time.monotonicMs() - asked < 40_000) {
        stdx.time.sleep(250 * std.time.ns_per_ms);
        if (try metricNow(server.getMetricsPort(), "flo_write_stalls_total") == 1) {
            closed_at = stdx.time.monotonicMs();
            break;
        }
    }
    const at = closed_at orelse return error.NotClosed;
    std.debug.print("never-reader closed {d} ms after asking\n", .{at - asked});
    // The stall runs from the last byte the client's kernel took, a few
    // seconds in while its receive buffer fills.
    try testing.expect(at - asked >= WRITE_STALL_MS and at - asked <= WRITE_STALL_MS + 8_000);
    try expectKvServes(allocator, server);
}

test "e2e/connections: an address at its own cap has a new connection refused while the node has room, and a freed slot is reused" {
    const allocator = testing.allocator;
    const server = try ServerProcess.initWithConfig(allocator, .{ .shards = 2, .extra_config = "[server]\nmax_connections = 100\nmax_connections_per_address = 3\n" });
    defer server.deinit();
    try server.start();
    const port = server.getPort();

    // Three connections from 127.0.0.1 that send nothing hold its three slots.
    var held: [3]c_int = .{ -1, -1, -1 };
    defer for (held) |fd| {
        if (fd >= 0) _ = c.close(fd);
    };
    for (&held) |*fd| fd.* = try connectKept(port);
    stdx.time.sleep(150 * std.time.ns_per_ms);

    // A fourth from the same address is told why and closed at once, though
    // the node holds only three of its hundred; the three held ones stay open.
    const fourth = try connectKept(port);
    defer _ = c.close(fourth);
    var answer: [256]u8 = undefined;
    var have: usize = 0;
    var tries: usize = 0;
    while (tries < 200) : (tries += 1) {
        const n = c.read(fourth, answer[have..].ptr, answer.len - have);
        if (n == 0) break;
        if (n > 0) have += @intCast(n) else stdx.time.sleep(5 * std.time.ns_per_ms);
    }
    try testing.expect(tries < 200); // the server closed it
    const r = try proto.Response.parse(answer[0..have]);
    try testing.expectEqual(proto.StatusCode.limit, r.getStatus());
    try testing.expectEqual(@as(u64, 0), r.header.request_id);
    try testing.expectEqual(proto.Reason.connections_per_address, (try r.refused()).reason);
    for (held) |fd| try testing.expect(heldQuiet(fd));

    // A closed one gives its slot back, on whichever shard held it.
    _ = c.close(held[0]);
    held[0] = -1;
    stdx.time.sleep(150 * std.time.ns_per_ms);
    const fifth = try connectKept(port);
    defer _ = c.close(fifth);
    stdx.time.sleep(50 * std.time.ns_per_ms);
    try testing.expect(heldQuiet(fifth));

    // Free the rest: a request on a new connection is answered.
    for (&held) |*fd| if (fd.* >= 0) {
        _ = c.close(fd.*);
        fd.* = -1;
    };
    _ = c.close(fifth);
    stdx.time.sleep(150 * std.time.ns_per_ms);
    try expectKvServes(allocator, server);
}

test "e2e/connections: connections closed with requests in flight on another shard, by reset or by close, give their address's slots back" {
    const allocator = testing.allocator;
    const server = try ServerProcess.initWithConfig(allocator, .{ .shards = 2, .extra_config = "[server]\nmax_connections = 100\nmax_connections_per_address = 3\n" });
    defer server.deinit();
    try server.start();
    const port = server.getPort();

    // Requests for keys spread over both shards, in one write: whichever
    // shard holds the connection, some are forwarded to the other.
    var builder = RequestBuilder.init(allocator);
    var batch: [16 * 256]u8 = undefined;
    var len: usize = 0;
    for (0..16) |k| {
        var key: [8]u8 = undefined;
        const request = builder.build(proto.OpCode.kv_get, "default", try std.fmt.bufPrint(&key, "k{d}", .{k}), "", "");
        len += (try keyed.frame(request, batch[len..])).len;
    }

    // Many more than the cap, closed as soon as the requests are sent:
    // half reset, half closed. Each must give its slot back, or the address
    // runs out of slots.
    const addr: c.sockaddr.in = .{ .port = std.mem.nativeToBig(u16, port), .addr = std.mem.nativeToBig(u32, 0x7f000001) };
    for (0..48) |i| {
        const fd = c.socket(c.AF.INET, c.SOCK.STREAM, 0);
        try testing.expect(fd >= 0);
        try testing.expectEqual(@as(c_int, 0), c.connect(fd, @ptrCast(&addr), @sizeOf(c.sockaddr.in)));
        _ = c.write(fd, &batch, len);
        if (i % 2 == 0) {
            const no_linger = extern struct { onoff: c_int, linger: c_int }{ .onoff = 1, .linger = 0 };
            _ = c.setsockopt(fd, posix.SOL.SOCKET, posix.SO.LINGER, &no_linger, @sizeOf(@TypeOf(no_linger)));
        }
        _ = c.close(fd);
        // Below the cap at any moment, so none is refused for its address.
        if (i % 2 == 1) stdx.time.sleep(20 * std.time.ns_per_ms);
    }
    stdx.time.sleep(300 * std.time.ns_per_ms);

    // Every slot came back: exactly the cap is held again, and one more refused.
    var held: [3]c_int = .{ -1, -1, -1 };
    defer for (held) |fd| {
        if (fd >= 0) _ = c.close(fd);
    };
    for (&held) |*fd| fd.* = try connectKept(port);
    stdx.time.sleep(150 * std.time.ns_per_ms);
    for (held) |fd| try testing.expect(heldQuiet(fd));
    const over = try connectKept(port);
    defer _ = c.close(over);
    try testing.expect(waitClosedByServer(over));
}

test "e2e/connections: clients that send part of a request and close or half-close give their address's slots back" {
    const allocator = testing.allocator;
    const server = try ServerProcess.initWithConfig(allocator, .{ .shards = 2, .extra_config = "[server]\nmax_connections = 100\nmax_connections_per_address = 4\n" });
    defer server.deinit();
    try server.start();
    const port = server.getPort();

    var builder = RequestBuilder.init(allocator);
    const request = builder.build(proto.OpCode.kv_get, "default", "a-key", "", "");
    var frame: [256]u8 = undefined;
    const whole = try keyed.frame(request, &frame);
    const part = whole[0 .. whole.len / 2];

    // Rounds that use every one of the address's slots, each connection
    // sending half a request: in even rounds it half-closes (FIN, socket
    // kept) and waits for the server to close; in odd ones it closes outright.
    // Each must give its slot back for the next round to be admitted.
    for (0..12) |round| {
        var fds: [4]c_int = .{ -1, -1, -1, -1 };
        defer for (fds) |fd| {
            if (fd >= 0) _ = c.close(fd);
        };
        if (round % 2 == 0) {
            try sendAndShutWrite(port, part, &fds);
            for (fds) |fd| try testing.expect(waitClosedByServer(fd));
        } else {
            for (&fds) |*fd| {
                fd.* = try connectKept(port);
                _ = c.write(fd.*, part.ptr, part.len);
                // None was refused: a refused one has a frame to read.
                try testing.expect(heldQuiet(fd.*));
            }
            for (&fds) |*fd| {
                _ = c.close(fd.*);
                fd.* = -1;
            }
        }
        stdx.time.sleep(50 * std.time.ns_per_ms);
    }

    // Every slot came back: the address holds its full four again, and a
    // fifth is told why and closed.
    var held: [4]c_int = .{ -1, -1, -1, -1 };
    defer for (held) |fd| {
        if (fd >= 0) _ = c.close(fd);
    };
    for (&held) |*fd| fd.* = try connectKept(port);
    stdx.time.sleep(150 * std.time.ns_per_ms);
    for (held) |fd| try testing.expect(heldQuiet(fd));
    const fifth = try connectKept(port);
    defer _ = c.close(fifth);
    try testing.expect(waitClosedByServer(fifth));
}
