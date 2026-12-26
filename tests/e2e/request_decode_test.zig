//! Requests whose length or type fields don't fit what follows are answered,
//! and the node keeps serving. Each frame here is one the CLI can't produce.

const std = @import("std");
const testing = std.testing;
const stdx = @import("stdx");
const keyed = @import("helpers/keyed.zig");
const kv_ops = @import("src").protocol.kv_ops;
const proto = @import("src").protocol.proto;

const Reply = struct { status: u8, data: []const u8 };

fn rawCall(ctx: *stdx.testing.TestContext, op: proto.OpCode, namespace: []const u8, key: []const u8, value: []const u8, out: []u8) !Reply {
    return rawCallOver(ctx, false, op, namespace, key, value, out);
}

/// The same, on the node's admin socket when `admin`: where the namespace
/// catalog is served.
fn rawCallOver(ctx: *stdx.testing.TestContext, admin: bool, op: proto.OpCode, namespace: []const u8, key: []const u8, value: []const u8, out: []u8) !Reply {
    const header = proto.RequestHeader.init(op, 7);
    const req: proto.Request = .{ .header = header, .namespace = namespace, .key = key, .value = value, .options = "" };
    const buf = try testing.allocator.alloc(u8, @sizeOf(proto.RequestHeader) + 10 + namespace.len + key.len + value.len + keyed.LEN);
    defer testing.allocator.free(buf);
    // A node takes no key on its admin socket.
    const bytes = if (admin) try req.serialize(buf) else try keyed.frame(req, buf);
    const fd = if (admin)
        (try stdx.net.unixConnect(ctx.server.admin_socket)).handle
    else
        try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, ctx.getPort(), 1000);
    defer _ = std.c.close(fd);
    var sent: usize = 0;
    while (sent < bytes.len) {
        const rc = std.c.write(fd, bytes[sent..].ptr, bytes.len - sent);
        if (rc <= 0) return error.ShortWrite;
        sent += @intCast(rc);
    }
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

fn alive(ctx: *stdx.testing.TestContext) !void {
    var out: [512]u8 = undefined;
    var set_buf: [32]u8 = undefined;
    var get_buf: [16]u8 = undefined;
    _ = try rawCall(ctx, .kv_put, "", "alive", try kv_ops.plainSetBody(&set_buf, "yes"), &out);
    const r = try rawCall(ctx, .kv_get, "", "alive", try kv_ops.plainGetBody(&get_buf), &out);
    try testing.expectEqual(@backingInt(proto.StatusCode.ok), r.status);
    var diag: @import("src").protocol.schema.Diagnostic = .{};
    try testing.expectEqualStrings("yes", (try kv_ops.op("kv.get").response.decodeAll(r.data, &diag)).value);
}

const Case = struct { name: []const u8, op: proto.OpCode, ns: []const u8 = "", key: []const u8, value: []const u8, status: proto.StatusCode, admin: bool = false };

test "e2e/decode: requests whose lengths or types don't fit are answered, and the node keeps serving" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    try ctx.exec(&.{ "action", "register", "act" });

    const cases = [_]Case{
        // A name length of 0xFFFE: two plus it overflows sixteen bits.
        .{ .name = "complete", .op = .action_complete, .key = "w", .value = &.{ 0xfe, 0xff }, .status = .bad_request },
        .{ .name = "fail", .op = .action_fail, .key = "w", .value = &.{ 0xfe, 0xff }, .status = .bad_request },
        .{ .name = "touch", .op = .action_touch, .key = "w", .value = &.{ 0xfe, 0xff }, .status = .bad_request },
        .{ .name = "await", .op = .action_await, .key = "w", .value = &.{ 1, 0, 0, 0, 0xff, 0xff }, .status = .bad_request },
        // [priority][delay_ms:i64][has_caller][has_idem=1][idem_len=0xFFFF]:
        // a header that doesn't parse is taken as plain input, as before.
        .{ .name = "invoke", .op = .action_invoke, .key = "act", .value = &.{ 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0xff, 0xff }, .status = .ok },
        .{ .name = "json_set", .op = .kv_json_set, .key = "k", .value = &.{ 0xfe, 0xff }, .status = .bad_request },
        // An unknown worker type.
        .{ .name = "worker", .op = .worker_register, .key = "w", .value = &.{2}, .status = .bad_request },
        .{ .name = "info", .op = .namespace_info, .key = stdx.repeat("a", 129), .value = "", .status = .bad_request, .admin = true },
    };
    var out: [4096]u8 = undefined;
    for (cases) |c| {
        const r = rawCallOver(ctx, c.admin, c.op, c.ns, c.key, c.value, &out) catch |err| {
            std.debug.print("case {s}: {}\n", .{ c.name, err });
            return err;
        };
        if (r.status != @backingInt(c.status)) std.debug.print("case {s}: status {d} {s}\n", .{ c.name, r.status, r.data });
        try testing.expectEqual(@backingInt(c.status), r.status);
    }
    try alive(ctx);
}

test "e2e/decode: a client's alter is refused for the admin socket, the retired code and the internal ops are unknown to it, and the node keeps serving" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    var out: [512]u8 = undefined;
    // namespace.alter (0x014) is served on the admin socket only: a client's
    // is refused before anything is proposed, so the default's quota stays.
    var ab: [64]u8 = undefined;
    const alter = try @import("src").protocol.namespace_ops.op("namespace.alter").request.encodeInto(&ab, .{ .history_quota_mode = .none, .history_quota_bytes = null });
    const refused = try rawCall(ctx, .namespace_alter, "", "default", alter, &out);
    try testing.expectEqual(@backingInt(proto.StatusCode.unauthorized), refused.status);
    try testing.expect(std.mem.startsWith(u8, refused.data, "unauthorized: this op is served only on the node's admin socket"));
    var default_info = try ctx.cli.run(&.{ "ns", "info", "default" });
    defer default_info.deinit();
    try stdx.testing.assertContains(default_info, "History quota: 10.0 GiB over every shard (the default)");
    // A block the old settings format would have applied (0x015, retired),
    // then namespace.ensure, which only another shard sends, and the quota
    // gather, which only shard 0 sends.
    for ([_]struct { code: u16, says: []const u8 }{
        .{ .code = 0x015, .says = "unknown op 0x15" },
        .{ .code = @backingInt(proto.OpCode.namespace_ensure), .says = "unknown op 0x16" },
        .{ .code = @backingInt(proto.OpCode.system_history_quota), .says = "unknown op 0x4" },
    }) |c| {
        const r = try rawCall(ctx, @fromBackingInt(c.code), "fresh", "default", &.{ 1, 6, 60, 0, 0, 0 }, &out);
        if (!std.mem.eql(u8, c.says, r.data)) std.debug.print("code 0x{x}: status {d} {s}\n", .{ c.code, r.status, r.data });
        try testing.expectEqual(@backingInt(proto.StatusCode.bad_request), r.status);
        try testing.expectEqualStrings(c.says, r.data);
    }
    // Refused for anything else, the two are refused alike: a bad envelope
    // namespace says so for both, so neither answer tells them apart.
    var unknown_buf: [512]u8 = undefined;
    const unknown = try rawCall(ctx, @fromBackingInt(0x017), "Bad.Name", "fresh", "", &unknown_buf);
    const internal = try rawCall(ctx, .namespace_ensure, "Bad.Name", "fresh", "", &out);
    try testing.expectEqual(unknown.status, internal.status);
    try testing.expectEqualStrings(unknown.data, internal.data);
    try testing.expect(std.mem.startsWith(u8, internal.data, "invalid namespace name"));
    var info = try ctx.cli.run(&.{ "ns", "info", "fresh" });
    defer info.deinit();
    try testing.expectEqual(@as(u8, 9), info.exit_code);
    try alive(ctx);
}
