//! The dashboard authenticates no one yet, so it runs only when asked for:
//! `[dashboard] enabled = true` or `server start --dev`, which keeps the
//! node to loopback and out of a cluster; either way a warning names its
//! bind. Left unset, it is off and nothing listens on its port. Off
//! loopback it needs `[server] plaintext_clients = "trusted-network"`,
//! which gates only that bind for now, not the client port.

const std = @import("std");
const testing = std.testing;
const stdx = @import("stdx");
const ServerProcess = stdx.testing.ServerProcess;
const CliRunner = stdx.testing.CliRunner;
const HttpRunner = stdx.testing.HttpRunner;

/// The client port `server status` reports for `data_dir`, polled until the
/// server is up.
fn clientPort(cli: *CliRunner, data_dir: []const u8) !u16 {
    for (0..200) |_| {
        var st = try cli.run(&.{ "server", "status", "--data-dir", data_dir });
        defer st.deinit();
        if (std.mem.indexOf(u8, st.stdout, "Port:")) |at| {
            const rest = std.mem.trimStart(u8, st.stdout[at + "Port:".len ..], " ");
            const end = std.mem.indexOfScalar(u8, rest, '\n') orelse rest.len;
            return try std.fmt.parseInt(u16, rest[0..end], 10);
        }
        stdx.time.sleep(50 * std.time.ns_per_ms);
    }
    return error.NeverReady;
}

fn stopAnyway(cli: *CliRunner, data_dir: []const u8) void {
    var r = cli.run(&.{ "server", "stop", "--data-dir", data_dir, "--force" }) catch return;
    r.deinit();
}

/// Starts a server with `extra` flags, waits for it, runs `check` on its
/// client port, stops it and returns everything it printed.
fn startCheckStop(allocator: std.mem.Allocator, server: *ServerProcess, cli: *CliRunner, extra: []const []const u8, check: *const fn (u16) anyerror!void) !stdx.testing.CommandResult {
    var args: std.ArrayList([]const u8) = .empty;
    defer args.deinit(allocator);
    try args.appendSlice(allocator, &.{ "server", "start", "--data-dir", server.data_dir, "--port", "0", "--shards", "1" });
    try args.appendSlice(allocator, extra);
    const start = try cli.runAsync(args.items);
    defer start.deinit();
    defer stopAnyway(cli, server.data_dir);
    try check(try clientPort(cli, server.data_dir));
    var stop = try cli.run(&.{ "server", "stop", "--data-dir", server.data_dir });
    defer stop.deinit();
    try testing.expectEqual(@as(u8, 0), stop.exit_code);
    return start.waitWithTimeout(10_000);
}

fn refused(port: u16) bool {
    const addr = stdx.net.Address.initIp4(.{ 127, 0, 0, 1 }, port);
    const stream = stdx.net.tcpConnectToAddress(addr) catch return true;
    stream.close();
    return false;
}

fn httpOk(port: u16, path: []const u8) !void {
    const http = try HttpRunner.init(testing.allocator, "127.0.0.1", port);
    defer http.deinit();
    var r = try http.get(path);
    defer r.deinit();
    try testing.expectEqual(@as(u16, 200), r.status);
}

test "e2e/dashboard: unset, it is off and nothing listens on its port; metrics still serve" {
    const allocator = testing.allocator;
    const server = try ServerProcess.init(allocator);
    defer server.deinit();
    const cli = try CliRunner.init(allocator, server.flo_binary, "127.0.0.1:1");
    defer cli.deinit();

    var out = try startCheckStop(allocator, server, cli, &.{}, struct {
        fn check(port: u16) !void {
            try testing.expect(refused(port + 2));
            try httpOk(port + 1, "/metrics");
        }
    }.check);
    defer out.deinit();
    try testing.expect(out.stdoutContains("dashboard off: it authenticates no one yet; [dashboard] enabled = true or --dev turns it on"));
    try testing.expect(out.stdoutContains(", dashboard none\n"));
    try testing.expect(!out.stdoutContains("authenticates no one: whoever reaches it"));
}

test "e2e/dashboard: enabled = true keeps it on, with a warning naming its bind" {
    const allocator = testing.allocator;
    const server = try ServerProcess.init(allocator);
    defer server.deinit();
    const cli = try CliRunner.init(allocator, server.flo_binary, "127.0.0.1:1");
    defer cli.deinit();

    const config_path = try std.fmt.allocPrint(allocator, "{s}.toml", .{server.data_dir});
    defer allocator.free(config_path);
    {
        const f = try stdx.fs.createFile(config_path, .{});
        defer stdx.fs.closeFile(f);
        try stdx.fs.writeAll(f, "[dashboard]\nenabled = true\n");
    }
    defer stdx.fs.deleteFile(config_path) catch {};

    var out = try startCheckStop(allocator, server, cli, &.{ "--config", config_path }, struct {
        fn check(port: u16) !void {
            try httpOk(port + 2, "/health");
        }
    }.check);
    defer out.deinit();
    try testing.expect(out.stdoutContains("WRN the dashboard on 127.0.0.1 authenticates no one: whoever reaches it can read and change every namespace"));
    try testing.expect(!out.stdoutContains("dashboard off"));
}

test "e2e/dashboard: --dev turns it on and binds the node to loopback" {
    const allocator = testing.allocator;
    const server = try ServerProcess.init(allocator);
    defer server.deinit();
    const cli = try CliRunner.init(allocator, server.flo_binary, "127.0.0.1:1");
    defer cli.deinit();

    var out = try startCheckStop(allocator, server, cli, &.{"--dev"}, struct {
        fn check(port: u16) !void {
            try httpOk(port + 2, "/health");
        }
    }.check);
    defer out.deinit();
    try testing.expect(out.stdoutContains("Flo server ready on 127.0.0.1:"));
    try testing.expect(!out.stdoutContains("dashboard off"));
    try testing.expect(out.stdoutContains("WRN the dashboard on 127.0.0.1 authenticates no one: whoever reaches it can read and change every namespace\n"));
}

/// Writes `toml` beside `server`'s data dir; the caller deletes it.
fn writeConfig(allocator: std.mem.Allocator, server: *ServerProcess, toml: []const u8) ![]u8 {
    const path = try std.fmt.allocPrint(allocator, "{s}.toml", .{server.data_dir});
    errdefer allocator.free(path);
    const f = try stdx.fs.createFile(path, .{});
    defer stdx.fs.closeFile(f);
    try stdx.fs.writeAll(f, toml);
    return path;
}

test "e2e/dashboard: off loopback it starts only on the trusted-network declaration, which it names" {
    const allocator = testing.allocator;
    const server = try ServerProcess.init(allocator);
    defer server.deinit();
    const cli = try CliRunner.init(allocator, server.flo_binary, "127.0.0.1:1");
    defer cli.deinit();

    {
        const path = try writeConfig(allocator, server, "[dashboard]\nenabled = true\nbind = \"0.0.0.0\"\n");
        defer allocator.free(path);
        defer stdx.fs.deleteFile(path) catch {};
        const cmd = try cli.runAsync(&.{ "server", "start", "--data-dir", server.data_dir, "--port", "0", "--config", path });
        defer cmd.deinit();
        var out = try cmd.waitWithTimeout(10_000);
        defer out.deinit();
        try testing.expectEqual(@as(u8, 2), out.exit_code);
        try testing.expectEqualStrings("Error: the dashboard on 0.0.0.0 authenticates no one, and [server] plaintext_clients isn't \"trusted-network\": whoever reaches it can read and change every namespace. Bind it to 127.0.0.1, or add plaintext_clients = \"trusted-network\" under [server] if only trusted hosts can reach this node. That setting gates the dashboard's bind only; the client port isn't gated yet\n", out.stderr);
    }
    {
        // The setting is read: with it, the same dashboard starts.
        const path = try writeConfig(allocator, server, "[server]\nplaintext_clients = \"trusted-network\"\n\n[dashboard]\nenabled = true\nbind = \"0.0.0.0\"\n");
        defer allocator.free(path);
        defer stdx.fs.deleteFile(path) catch {};
        var out = try startCheckStop(allocator, server, cli, &.{ "--config", path }, struct {
            fn check(port: u16) !void {
                try httpOk(port + 2, "/health");
            }
        }.check);
        defer out.deinit();
        try testing.expect(out.stdoutContains("WRN the dashboard on 0.0.0.0 authenticates no one: whoever reaches it can read and change every namespace (plaintext_clients = \"trusted-network\" declares only trusted hosts can; it gates the dashboard's bind only, not yet the client port)"));
    }
}

test "e2e/dashboard: plaintext_clients takes only \"trusted-network\"" {
    const allocator = testing.allocator;
    const server = try ServerProcess.init(allocator);
    defer server.deinit();
    const cli = try CliRunner.init(allocator, server.flo_binary, "127.0.0.1:1");
    defer cli.deinit();

    const path = try writeConfig(allocator, server, "[server]\nplaintext_clients = \"trusted\"\n");
    defer allocator.free(path);
    defer stdx.fs.deleteFile(path) catch {};
    const cmd = try cli.runAsync(&.{ "server", "start", "--data-dir", server.data_dir, "--port", "0", "--config", path });
    defer cmd.deinit();
    var out = try cmd.waitWithTimeout(10_000);
    defer out.deinit();
    try testing.expectEqual(@as(u8, 2), out.exit_code);
    try testing.expect(out.stdoutContains("[server] plaintext_clients is \"trusted\"; the one value is \"trusted-network\"") or out.stderrContains("[server] plaintext_clients is \"trusted\"; the one value is \"trusted-network\""));
}

test "e2e/dashboard: --dev in a cluster or off loopback, and a port for a dashboard that is off, are refused" {
    const allocator = testing.allocator;
    const server = try ServerProcess.init(allocator);
    defer server.deinit();

    const cases = [_]struct { args: []const []const u8, want: []const u8 }{
        .{ .args = &.{ "server", "start", "--data-dir", server.data_dir, "--dev", "--cluster" }, .want = "Error: --dev runs one node on loopback, not a cluster member; drop --dev, or drop --cluster, --join and [cluster]\n" },
        .{ .args = &.{ "server", "start", "--data-dir", server.data_dir, "--dev", "--join", "127.0.0.1:1" }, .want = "Error: --dev runs one node on loopback, not a cluster member; drop --dev, or drop --cluster, --join and [cluster]\n" },
        .{ .args = &.{ "server", "start", "--data-dir", server.data_dir, "--dev", "--bind", "0.0.0.0" }, .want = "Error: --dev serves on loopback only, and the client bind is '0.0.0.0'; drop --dev, or bind 127.0.0.1\n" },
        .{ .args = &.{ "server", "start", "--data-dir", server.data_dir, "--dashboard-port", "9998" }, .want = "Error: --dashboard-port names a port for the dashboard, which is off: turn it on with [dashboard] enabled = true, or start with --dev\n" },
    };
    for (cases) |c| {
        // Bounded: a refusal that regressed would start a server and wait.
        const cli = try CliRunner.init(allocator, server.flo_binary, "127.0.0.1:1");
        defer cli.deinit();
        const cmd = try cli.runAsync(c.args);
        defer cmd.deinit();
        var out = try cmd.waitWithTimeout(10_000);
        defer out.deinit();
        try testing.expectEqual(@as(u8, 2), out.exit_code);
        try testing.expectEqualStrings(c.want, out.stderr);
    }
}

test "e2e/dashboard: FLO_PLAINTEXT_CLIENTS declares the network as the file setting does" {
    const allocator = testing.allocator;
    const server = try ServerProcess.initWithConfig(allocator, .{ .dashboard_enabled = true, .dashboard_bind = "0.0.0.0" });
    defer server.deinit();
    server.extra_env = &.{.{ "FLO_PLAINTEXT_CLIENTS", "trusted-network" }};
    try server.start();
    try httpOk(server.getDashboardPort(), "/health");
    try testing.expect(try server.logsContain("the dashboard on 0.0.0.0 authenticates no one: whoever reaches it can read and change every namespace (plaintext_clients = \"trusted-network\" declares only trusted hosts can; it gates the dashboard's bind only, not yet the client port)"));
}

test "e2e/dashboard: enabled = false keeps it off under --dev" {
    const allocator = testing.allocator;
    const server = try ServerProcess.init(allocator);
    defer server.deinit();
    const cli = try CliRunner.init(allocator, server.flo_binary, "127.0.0.1:1");
    defer cli.deinit();
    const path = try writeConfig(allocator, server, "[dashboard]\nenabled = false\n");
    defer allocator.free(path);
    defer stdx.fs.deleteFile(path) catch {};

    var out = try startCheckStop(allocator, server, cli, &.{ "--config", path, "--dev" }, struct {
        fn check(port: u16) !void {
            try testing.expect(refused(port + 2));
        }
    }.check);
    defer out.deinit();
    try testing.expect(out.stdoutContains("Flo server ready on 127.0.0.1:"));
    try testing.expect(!out.stdoutContains("authenticates no one: whoever reaches it"));
}

test "e2e/dashboard: a localhost bind parses at the listener as it does at the gate" {
    const allocator = testing.allocator;
    const server = try ServerProcess.init(allocator);
    defer server.deinit();
    const cli = try CliRunner.init(allocator, server.flo_binary, "127.0.0.1:1");
    defer cli.deinit();
    const path = try writeConfig(allocator, server, "[dashboard]\nenabled = true\nbind = \"localhost\"\n");
    defer allocator.free(path);
    defer stdx.fs.deleteFile(path) catch {};

    var out = try startCheckStop(allocator, server, cli, &.{ "--config", path }, struct {
        fn check(port: u16) !void {
            try httpOk(port + 2, "/health");
        }
    }.check);
    defer out.deinit();
    try testing.expect(out.stdoutContains("WRN the dashboard on localhost authenticates no one"));
}

test "e2e/dashboard: the warning survives a log level of error" {
    const allocator = testing.allocator;
    const server = try ServerProcess.init(allocator);
    defer server.deinit();
    const cli = try CliRunner.init(allocator, server.flo_binary, "127.0.0.1:1");
    defer cli.deinit();
    const path = try writeConfig(allocator, server, "[server]\nplaintext_clients = \"trusted-network\"\n\n[logging]\nlevel = \"error\"\n\n[dashboard]\nenabled = true\nbind = \"0.0.0.0\"\n");
    defer allocator.free(path);
    defer stdx.fs.deleteFile(path) catch {};

    var out = try startCheckStop(allocator, server, cli, &.{ "--config", path }, struct {
        fn check(port: u16) !void {
            try httpOk(port + 2, "/health");
        }
    }.check);
    defer out.deinit();
    try testing.expect(out.stderrContains("warning: the dashboard on 0.0.0.0 authenticates no one: whoever reaches it can read and change every namespace (plaintext_clients = \"trusted-network\" declares only trusted hosts can; it gates the dashboard's bind only, not yet the client port)\n"));
}

test "e2e/dashboard: --dev refuses a file that puts the node in a cluster or any listener off loopback" {
    const allocator = testing.allocator;
    const server = try ServerProcess.init(allocator);
    defer server.deinit();

    const cases = [_]struct { toml: []const u8, args: []const []const u8, want: []const u8 }{
        .{ .toml = "[cluster]\nenabled = true\n", .args = &.{"--dev"}, .want = "Error: --dev runs one node on loopback, not a cluster member; drop --dev, or drop --cluster, --join and [cluster]\n" },
        .{ .toml = "[server]\nbind = \"0.0.0.0\"\n", .args = &.{"--dev"}, .want = "Error: --dev serves on loopback only, and the client bind is '0.0.0.0'; drop --dev, or bind 127.0.0.1\n" },
        .{ .toml = "[server]\nplaintext_clients = \"trusted-network\"\n\n[dashboard]\nbind = \"0.0.0.0\"\n", .args = &.{"--dev"}, .want = "Error: --dev serves on loopback only, and the dashboard bind is '0.0.0.0'; drop --dev, or bind it to 127.0.0.1\n" },
        .{ .toml = "[metrics]\nbind = \"0.0.0.0\"\n", .args = &.{"--dev"}, .want = "Error: --dev serves on loopback only, and the metrics bind is '0.0.0.0'; drop --dev, or bind it to 127.0.0.1\n" },
        .{ .toml = "[dashboard]\nenabled = false\n", .args = &.{ "--dashboard-port", "9998" }, .want = "Error: --dashboard-port names a port for the dashboard that [dashboard] enabled = false turns off; give one or the other\n" },
        .{ .toml = "[server]\nplaintext_clients = \"trusted-network\"\n\n[dashboard]\nenabled = true\nbind = \"lo0\"\n", .args = &.{}, .want = "Error: [dashboard] bind 'lo0' isn't an IPv4 address or localhost\n" },
    };
    for (cases) |c| {
        const path = try writeConfig(allocator, server, c.toml);
        defer allocator.free(path);
        defer stdx.fs.deleteFile(path) catch {};
        var args: std.ArrayList([]const u8) = .empty;
        defer args.deinit(allocator);
        try args.appendSlice(allocator, &.{ "server", "start", "--data-dir", server.data_dir, "--port", "0", "--config", path });
        try args.appendSlice(allocator, c.args);
        // Bounded: a refusal that regressed would start a server and wait.
        const cli = try CliRunner.init(allocator, server.flo_binary, "127.0.0.1:1");
        defer cli.deinit();
        const cmd = try cli.runAsync(args.items);
        defer cmd.deinit();
        var out = try cmd.waitWithTimeout(10_000);
        defer out.deinit();
        testing.expectEqualStrings(c.want, out.stderr) catch |err| {
            std.debug.print("config:\n{s}\n", .{c.toml});
            return err;
        };
        try testing.expectEqual(@as(u8, 2), out.exit_code);
    }
}
