//! The namespace catalog and the cluster's commands go to a node's admin
//! socket, named by --config or --data-dir or found as this user's own. A
//! client endpoint named for them, by --endpoint/--port or by
//! FLO_ENDPOINT/FLO_PORT with no node named, is refused before anything is
//! sent. Each test names the node by the config its server wrote, which
//! says where its admin socket is.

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

test "e2e/admin_socket_cli: --endpoint is refused for the catalog, sending nothing, even beside --config" {
    const allocator = testing.allocator;
    const server = try started(allocator, .{});
    defer server.deinit();
    const cli = try CliRunner.init(allocator, server.flo_binary, "127.0.0.1:1");
    defer cli.deinit();

    var r = try raw(cli, &.{ "namespace", "list", "--config", server.adminConfig().?, "--endpoint", "127.0.0.1:1" });
    defer r.deinit();
    try testing.expect(r.exit_code != 0);
    try testing.expect(r.stderrContains("127.0.0.1:1, named by --endpoint/--port, is a server's client port; nothing was sent"));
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

const ADMIN_SOCKET = @import("src").node.data_format.ADMIN_SOCKET_FILENAME;

/// This process's environment without FLO_ENDPOINT or FLO_PORT, with HOME
/// at `home` and each of `set` (name, value) added. Caller deinits.
fn envFor(allocator: std.mem.Allocator, home: []const u8, set: []const [2][]const u8) !std.process.Environ.Map {
    var env = try stdx.process.currentEnv(allocator);
    errdefer env.deinit();
    _ = env.swapRemove("FLO_ENDPOINT");
    _ = env.swapRemove("FLO_PORT");
    try env.put("HOME", home);
    for (set) |kv| try env.put(kv[0], kv[1]);
    return env;
}

/// A short directory of this user's only, `/tmp/flo-adm-<pid>-<tag>`, as a
/// HOME whose default data directory, `.flo/data`, exists. Caller frees and
/// removes it.
fn homeDir(allocator: std.mem.Allocator, tag: []const u8) ![]const u8 {
    const home = try std.fmt.allocPrint(allocator, "/tmp/flo-adm-{d}-{s}", .{ std.c.getpid(), tag });
    errdefer allocator.free(home);
    for ([_][]const u8{ "", "/.flo", "/.flo/data" }) |sub| {
        var b: [128]u8 = undefined;
        const p = try std.fmt.bufPrintSentinel(&b, "{s}{s}", .{ home, sub }, 0);
        if (std.c.mkdir(p, 0o700) != 0) return error.MkdirFailed;
    }
    return home;
}

fn removeHome(allocator: std.mem.Allocator, home: []const u8) void {
    var b: [160]u8 = undefined;
    for ([_][]const u8{ "/.flo/data/" ++ ADMIN_SOCKET, "/flo.toml" }) |f| {
        const p = std.fmt.bufPrintSentinel(&b, "{s}{s}", .{ home, f }, 0) catch continue;
        _ = std.c.unlink(p);
    }
    for ([_][]const u8{ "/.flo/data", "/.flo", "" }) |sub| {
        const p = std.fmt.bufPrintSentinel(&b, "{s}{s}", .{ home, sub }, 0) catch continue;
        _ = std.c.rmdir(p);
    }
    allocator.free(home);
}

/// `namespace create name` on `server`'s admin socket.
fn createOn(cli: *CliRunner, server: *ServerProcess, name: []const u8) !void {
    var r = try raw(cli, &.{ "namespace", "create", name, "--config", server.adminConfig().? });
    defer r.deinit();
    try testing.expectEqual(@as(u8, 0), r.exit_code);
}

fn hasLine(out: []const u8, line: []const u8) bool {
    var it = std.mem.splitScalar(u8, out, '\n');
    while (it.next()) |l| if (std.mem.eql(u8, std.mem.trim(u8, l, " \r"), line)) return true;
    return false;
}

test "e2e/admin_socket_cli: a node named by --data-dir or --config whose socket nothing answers is an error, never the client port FLO_PORT names" {
    const allocator = testing.allocator;
    const live = try started(allocator, .{});
    defer live.deinit();
    const gone = try started(allocator, .{});
    defer gone.deinit();
    const cli = try CliRunner.init(allocator, live.flo_binary, "127.0.0.1:1");
    defer cli.deinit();
    try createOn(cli, live, "onlive");

    const home = try homeDir(allocator, "named");
    defer removeHome(allocator, home);
    var port_buf: [8]u8 = undefined;
    var env = try envFor(allocator, home, &.{.{ "FLO_PORT", try std.fmt.bufPrint(&port_buf, "{d}", .{live.getPort()}) }});
    defer env.deinit();

    // An empty data directory: no node, so no socket.
    const empty = try std.fmt.allocPrint(allocator, "{s}/.flo/data", .{home});
    defer allocator.free(empty);
    var r = try cli.runRawIn(&.{ "namespace", "list", "--data-dir", empty, "-o", "raw" }, &env, home);
    defer r.deinit();
    try testing.expect(r.exit_code != 0);
    const want = try std.fmt.allocPrint(allocator, "no server listens on the admin socket {s}/" ++ ADMIN_SOCKET, .{empty});
    defer allocator.free(want);
    try testing.expect(r.stderrContains(want));
    try testing.expect(!hasLine(r.stdout, "onlive"));
    try testing.expect(!hasLine(r.stdout, "default"));

    // A node that has stopped, named by its config.
    gone.stop();
    var s = try cli.runRawIn(&.{ "namespace", "list", "--config", gone.config_file, "-o", "raw" }, &env, home);
    defer s.deinit();
    try testing.expect(s.exit_code != 0);
    const want2 = try std.fmt.allocPrint(allocator, "no server listens on the admin socket {s}", .{gone.admin_socket});
    defer allocator.free(want2);
    try testing.expect(s.stderrContains(want2));
    try testing.expect(!hasLine(s.stdout, "onlive"));
}

test "e2e/admin_socket_cli: a command naming no node is refused for FLO_PORT or FLO_ENDPOINT, sending nothing, never to this user's node; else this user's node at the default data directory, else a node ./flo.toml names; a killed node's socket is an error" {
    const allocator = testing.allocator;
    const home = try homeDir(allocator, "bare");
    defer removeHome(allocator, home);
    const default_socket = try std.fmt.allocPrint(allocator, "{s}/.flo/data/" ++ ADMIN_SOCKET, .{home});
    defer allocator.free(default_socket);

    // `mine` listens where a command naming no node looks; `other` elsewhere.
    const mine = try started(allocator, .{ .admin_socket_at = default_socket });
    defer mine.deinit();
    const other = try started(allocator, .{});
    defer other.deinit();
    const cli = try CliRunner.init(allocator, mine.flo_binary, "127.0.0.1:1");
    defer cli.deinit();
    try createOn(cli, mine, "onmine");
    try createOn(cli, other, "onother");
    const list = &[_][]const u8{ "namespace", "list", "-o", "raw" };

    {
        var env = try envFor(allocator, home, &.{});
        defer env.deinit();
        var r = try cli.runRawIn(list, &env, home);
        defer r.deinit();
        try testing.expectEqual(@as(u8, 0), r.exit_code);
        try testing.expect(hasLine(r.stdout, "onmine"));
        try testing.expect(!hasLine(r.stdout, "onother"));
    }
    // The environment names a server's client port: every command here is
    // refused before anything is sent. Nothing goes to this user's node
    // instead: a create or an alter there would show, and a cluster change
    // would be answered by it.
    var port_buf: [8]u8 = undefined;
    const port = try std.fmt.bufPrint(&port_buf, "{d}", .{other.getPort()});
    var ep_buf: [32]u8 = undefined;
    const ep = try std.fmt.bufPrint(&ep_buf, "127.0.0.1:{d}", .{other.getPort()});
    for ([_][2][]const u8{ .{ "FLO_PORT", port }, .{ "FLO_ENDPOINT", ep } }) |kv| {
        var env = try envFor(allocator, home, &.{kv});
        defer env.deinit();
        const commands = [_][]const []const u8{
            list,
            &.{ "namespace", "create", "via-env" },
            &.{ "namespace", "alter", "default", "--history-quota", "2GiB" },
            &.{ "cluster", "promote", "7" },
            &.{ "cluster", "remove", "7", "--yes" },
            &.{ "cluster", "repair", "skip", "--index", "5" },
        };
        for (commands) |args| {
            errdefer std.debug.print("{s}: flo {s} {s}\n", .{ kv[0], args[0], args[1] });
            var r = try cli.runRawIn(args, &env, home);
            defer r.deinit();
            try testing.expect(r.exit_code != 0);
            try testing.expectEqual(@as(usize, 0), r.stdout.len);
            const refused = try std.fmt.allocPrint(allocator, "Error: only a node's admin socket serves this command, and {s}, named by {s}, is a server's client port; nothing was sent. Run it on the node's host, as the user its server runs as, with --data-dir <its data dir> or --config <its flo.toml>.\n", .{ ep, kv[0] });
            defer allocator.free(refused);
            // That line alone: no server answered anything.
            try testing.expectEqualStrings(refused, r.stderr);
        }
    }
    // Set and empty: still refused, saying so.
    for ([_][2][]const u8{ .{ "FLO_PORT", "" }, .{ "FLO_ENDPOINT", "" } }) |kv| {
        var env = try envFor(allocator, home, &.{kv});
        defer env.deinit();
        var r = try cli.runRawIn(&.{ "cluster", "remove", "7", "--yes" }, &env, home);
        defer r.deinit();
        try testing.expect(r.exit_code != 0);
        const by = try std.fmt.allocPrint(allocator, "named by {s} (set and empty), is a server's client port; nothing was sent", .{kv[0]});
        defer allocator.free(by);
        try testing.expect(r.stderrContains(by));
        try testing.expect(!r.stderrContains("and , named"));
    }
    {
        var env = try envFor(allocator, home, &.{});
        defer env.deinit();
        var r = try cli.runRawIn(list, &env, home);
        defer r.deinit();
        try testing.expect(!hasLine(r.stdout, "via-env"));
        var info = try cli.runRawIn(&.{ "namespace", "info", "default", "-o", "json" }, &env, home);
        defer info.deinit();
        try testing.expectEqual(@as(u8, 0), info.exit_code);
        try testing.expect(std.mem.indexOf(u8, info.stdout, "2147483648") == null);
    }
    // A flo.toml in the working directory names the node instead.
    {
        const toml = try std.fmt.allocPrint(allocator, "[admin]\nsocket = \"{s}\"\n", .{other.admin_socket});
        defer allocator.free(toml);
        var tb: [160]u8 = undefined;
        const tp = try std.fmt.bufPrintSentinel(&tb, "{s}/flo.toml", .{home}, 0);
        const f = try stdx.fs.createFile(tp, .{});
        defer stdx.fs.closeFile(f);
        try stdx.fs.writeAll(f, toml);
        var env = try envFor(allocator, home, &.{});
        defer env.deinit();
        var r = try cli.runRawIn(list, &env, home);
        defer r.deinit();
        try testing.expectEqual(@as(u8, 0), r.exit_code);
        try testing.expect(hasLine(r.stdout, "onother"));
        try testing.expect(!hasLine(r.stdout, "onmine"));
        _ = std.c.unlink(tp);
    }
    // Killed, the node leaves its socket: the command says so rather than
    // asking the default endpoint.
    mine.kill();
    {
        var env = try envFor(allocator, home, &.{});
        defer env.deinit();
        var r = try cli.runRawIn(list, &env, home);
        defer r.deinit();
        try testing.expect(r.exit_code != 0);
        const want = try std.fmt.allocPrint(allocator, "no server listens on the admin socket {s}", .{default_socket});
        defer allocator.free(want);
        try testing.expect(r.stderrContains(want));
    }
}

test "e2e/admin_socket_cli: the namespace catalog and the cluster's commands are refused for a client port, sending nothing; the socket serves them" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    try ctx.exec(&.{ "namespace", "create", "ops" });
    var port_buf: [8]u8 = undefined;
    const port = try std.fmt.bufPrint(&port_buf, "{d}", .{ctx.getPort()});
    const refused = [_][]const []const u8{
        &.{ "namespace", "list", "--port", port },
        &.{ "namespace", "info", "ops", "--port", port },
        &.{ "namespace", "create", "late", "--port", port },
        &.{ "namespace", "delete", "ops", "--port", port },
        &.{ "namespace", "alter", "ops", "--history-quota", "2GiB", "--port", port },
        &.{ "cluster", "status", "--port", port },
        &.{ "cluster", "members", "--port", port },
        &.{ "cluster", "promote", "7", "--port", port },
        &.{ "cluster", "remove", "7", "--yes", "--port", port },
        &.{ "cluster", "repair", "skip", "--index", "5", "--port", port },
    };
    for (refused) |args| {
        errdefer std.debug.print("flo {s} {s}\n", .{ args[0], args[1] });
        var r = try ctx.cli.runRaw(args);
        defer r.deinit();
        try testing.expect(r.exit_code != 0);
        try testing.expect(std.mem.indexOf(u8, r.stderr, "named by --endpoint/--port, is a server's client port; nothing was sent") != null);
        try testing.expect(std.mem.indexOf(u8, r.stdout, "ops") == null);
    }
    // Nothing was created; the socket still answers.
    var late = try ctx.cli.run(&.{ "namespace", "info", "late" });
    defer late.deinit();
    try testing.expectEqual(@as(u8, 1), late.exit_code);
    var list = try ctx.cli.run(&.{ "namespace", "list" });
    defer list.deinit();
    try testing.expectEqual(@as(u8, 0), list.exit_code);
    try testing.expect(std.mem.indexOf(u8, list.stdout, "ops") != null);
    var status = try ctx.cli.run(&.{ "cluster", "status" });
    defer status.deinit();
    try testing.expectEqual(@as(u8, 0), status.exit_code);
    // A first write still makes its namespace: that goes shard to shard,
    // not over the catalog.
    try ctx.exec(&.{ "kv", "set", "k", "v", "-n", "by-write" });
    var made = try ctx.cli.run(&.{ "namespace", "info", "by-write" });
    defer made.deinit();
    try testing.expectEqual(@as(u8, 0), made.exit_code);
}
