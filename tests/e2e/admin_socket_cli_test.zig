//! The namespace catalog (create, delete, list, info) and the cluster's
//! state (status, members) go to a node's admin socket when the node is
//! named by --config or --data-dir, and to a server's client port when
//! --endpoint or --port names one. Each test names the node by the config
//! its server wrote, which says where its admin socket is.

const std = @import("std");
const testing = std.testing;
const stdx = @import("stdx");
const ServerProcess = stdx.testing.ServerProcess;
const CliRunner = stdx.testing.CliRunner;

fn started(allocator: std.mem.Allocator, opts: ServerProcess.ServerConfig) !*ServerProcess {
    const server = try ServerProcess.initWithConfig(allocator, opts);
    errdefer server.deinit();
    try server.start();
    return server;
}

/// Runs `args` exactly as given: no endpoint or config added.
fn raw(cli: *CliRunner, args: []const []const u8) !stdx.testing.CommandResult {
    return cli.runRaw(args);
}

test "e2e/admin_socket_cli: the namespace catalog and cluster status go to the admin socket --config names, with no client port in reach" {
    const allocator = testing.allocator;
    const server = try started(allocator, .{});
    defer server.deinit();
    // An endpoint nothing answers on: only the socket can.
    const cli = try CliRunner.init(allocator, server.flo_binary, "127.0.0.1:1");
    defer cli.deinit();
    const config = server.adminConfig().?;

    var created = try raw(cli, &.{ "namespace", "create", "teamx", "--config", config });
    defer created.deinit();
    try testing.expectEqual(@as(u8, 0), created.exit_code);
    try testing.expectEqualStrings("Created namespace: teamx", created.stdoutTrimmed());

    var listed = try raw(cli, &.{ "namespace", "list", "--config", config, "-o", "raw" });
    defer listed.deinit();
    try testing.expectEqual(@as(u8, 0), listed.exit_code);
    try testing.expect(std.mem.indexOf(u8, listed.stdout, "teamx\n") != null);

    var info = try raw(cli, &.{ "namespace", "info", "teamx", "--config", config, "-o", "json" });
    defer info.deinit();
    try testing.expectEqual(@as(u8, 0), info.exit_code);
    try testing.expect(info.stdoutContains("\"name\":\"teamx\""));

    // The address it reports is the socket it asked.
    var status = try raw(cli, &.{ "cluster", "status", "--config", config, "-o", "json" });
    defer status.deinit();
    try testing.expectEqual(@as(u8, 0), status.exit_code);
    const address = try std.fmt.allocPrint(allocator, "\"address\":\"{s}\"", .{server.admin_socket});
    defer allocator.free(address);
    try testing.expect(status.stdoutContains(address));
}

test "e2e/admin_socket_cli: --endpoint sends the catalog to that server's client port, even beside --config" {
    const allocator = testing.allocator;
    const server = try started(allocator, .{});
    defer server.deinit();
    const cli = try CliRunner.init(allocator, server.flo_binary, "127.0.0.1:1");
    defer cli.deinit();

    var r = try raw(cli, &.{ "namespace", "list", "--config", server.adminConfig().?, "--endpoint", "127.0.0.1:1" });
    defer r.deinit();
    try testing.expect(r.exit_code != 0);
    try testing.expect(r.stderrContains("can't reach flo at 127.0.0.1:1"));
}

test "e2e/admin_socket_cli: under --dev a first write creates a namespace, and namespace create goes over the admin socket" {
    const allocator = testing.allocator;
    const server = try started(allocator, .{ .dashboard_enabled = null, .extra_args = &.{"--dev"} });
    defer server.deinit();
    const endpoint = try server.getEndpoint(allocator);
    defer allocator.free(endpoint);
    const cli = try CliRunner.init(allocator, server.flo_binary, endpoint);
    defer cli.deinit();
    const config = server.adminConfig().?;

    var put = try cli.run(&.{ "kv", "set", "k", "v", "-n", "devfirst" });
    defer put.deinit();
    try testing.expectEqual(@as(u8, 0), put.exit_code);

    var made = try raw(cli, &.{ "namespace", "create", "devmade", "--config", config });
    defer made.deinit();
    try testing.expectEqual(@as(u8, 0), made.exit_code);
    try testing.expectEqualStrings("Created namespace: devmade", made.stdoutTrimmed());

    var listed = try raw(cli, &.{ "namespace", "list", "--config", config, "-o", "raw" });
    defer listed.deinit();
    try testing.expect(std.mem.indexOf(u8, listed.stdout, "devfirst\n") != null);
    try testing.expect(std.mem.indexOf(u8, listed.stdout, "devmade\n") != null);
}
