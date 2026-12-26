//! The dashboard authenticates no one yet, so it runs only with `server
//! start --dev`, which keeps the node to loopback and out of a cluster; a
//! warning names its bind. Otherwise it is off, nothing listens on its port,
//! and `[dashboard] enabled = true` stops the start.

const std = @import("std");
const testing = std.testing;
const stdx = @import("stdx");
const ServerProcess = stdx.testing.ServerProcess;
const CliRunner = stdx.testing.CliRunner;
const HttpRunner = stdx.testing.HttpRunner;

/// Starts a server on its own config (`opts`) and waits for its ports
/// line. The HTTP ports are read from that line, never derived: on port 0
/// each listener gets its own ephemeral port.
fn started(allocator: std.mem.Allocator, opts: ServerProcess.ServerConfig) !*ServerProcess {
    const server = try ServerProcess.initWithConfig(allocator, opts);
    errdefer server.deinit();
    try server.start();
    return server;
}

fn httpOk(port: u16, path: []const u8) !void {
    const http = try HttpRunner.init(testing.allocator, "127.0.0.1", port);
    defer http.deinit();
    var r = try http.get(path);
    defer r.deinit();
    try testing.expectEqual(@as(u16, 200), r.status);
}

test "e2e/dashboard: unset, it is off and nothing listens on its port; metrics still serve" {
    const server = try started(testing.allocator, .{ .dashboard_enabled = null, .metrics_enabled = true });
    defer server.deinit();
    try testing.expectEqual(@as(u16, 0), server.getDashboardPort());
    try httpOk(server.getMetricsPort(), "/metrics");
    try testing.expect(try server.logsContain(", dashboard none\n"));
    try testing.expect(!try server.logsContain("authenticates no one: whoever reaches it"));
}

test "e2e/dashboard: --dev turns it on and binds the node to loopback" {
    const server = try started(testing.allocator, .{ .dashboard_enabled = null, .extra_args = &.{"--dev"} });
    defer server.deinit();
    try httpOk(server.getDashboardPort(), "/health");
    try testing.expect(try server.logsContain("Flo server ready on 127.0.0.1:"));
    try testing.expect(try server.logsContain("WRN the dashboard on 127.0.0.1 authenticates no one: whoever reaches it can read and change every namespace\n"));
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
        .{ .args = &.{ "server", "start", "--data-dir", server.data_dir, "--dashboard-port", "9998" }, .want = "Error: --dashboard-port names a port for the dashboard, which runs only with --dev\n" },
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

test "e2e/dashboard: enabled = false keeps it off under --dev" {
    const server = try started(testing.allocator, .{ .dashboard_enabled = false, .extra_args = &.{"--dev"} });
    defer server.deinit();
    try testing.expectEqual(@as(u16, 0), server.getDashboardPort());
    try testing.expect(try server.logsContain("Flo server ready on 127.0.0.1:"));
    try testing.expect(!try server.logsContain("authenticates no one: whoever reaches it"));
}

test "e2e/dashboard: a localhost bind parses at the listener as it does at the gate" {
    const server = try started(testing.allocator, .{ .dashboard_enabled = true, .dashboard_bind = "localhost" });
    defer server.deinit();
    try httpOk(server.getDashboardPort(), "/health");
    try testing.expect(try server.logsContain("WRN the dashboard on localhost authenticates no one"));
}

test "e2e/dashboard: the warning survives a log level of error" {
    const server = try ServerProcess.initWithConfig(testing.allocator, .{ .dashboard_enabled = true, .log_level = "error" });
    defer server.deinit();
    // With a first admin's key set too, which the server takes out of its
    // environment. std prints this warning, and reads the environment first.
    const cli = try CliRunner.init(testing.allocator, server.flo_binary, "127.0.0.1:1");
    defer cli.deinit();
    var key = try cli.runRaw(&.{ "auth", "key", "generate" });
    defer key.deinit();
    try testing.expectEqual(@as(u8, 0), key.exit_code);
    server.extra_env = &.{.{ "FLO_ADMIN_KEY", key.stdoutTrimmed() }};
    try server.start();
    try httpOk(server.getDashboardPort(), "/health");
    try testing.expect(try server.logsContain("warning: the dashboard on 127.0.0.1 authenticates no one: whoever reaches it can read and change every namespace\n"));
}

const ONLY_DEV = "Error: [dashboard] enabled = true: the dashboard has no login yet, so it runs only with --dev, on loopback. Remove the setting, or start with --dev\n";

test "e2e/dashboard: only --dev runs it, and refuses a file that puts the node in a cluster or any listener off loopback" {
    const allocator = testing.allocator;
    const server = try ServerProcess.init(allocator);
    defer server.deinit();

    const cases = [_]struct { toml: []const u8, args: []const []const u8, want: []const u8 }{
        .{ .toml = "[cluster]\nenabled = true\n", .args = &.{"--dev"}, .want = "Error: --dev runs one node on loopback, not a cluster member; drop --dev, or drop --cluster, --join and [cluster]\n" },
        .{ .toml = "[server]\nbind = \"0.0.0.0\"\n", .args = &.{"--dev"}, .want = "Error: --dev serves on loopback only, and the client bind is '0.0.0.0'; drop --dev, or bind 127.0.0.1\n" },
        // The declaration doesn't lift it, for any listener.
        .{ .toml = "[server]\nplaintext_clients = \"trusted-network\"\nbind = \"0.0.0.0\"\n", .args = &.{"--dev"}, .want = "Error: --dev serves on loopback only, and the client bind is '0.0.0.0'; drop --dev, or bind 127.0.0.1\n" },
        .{ .toml = "[server]\nplaintext_clients = \"trusted-network\"\n\n[metrics]\nbind = \"0.0.0.0\"\n", .args = &.{"--dev"}, .want = "Error: --dev serves on loopback only, and the metrics bind is '0.0.0.0'; drop --dev, or bind it to 127.0.0.1\n" },
        .{ .toml = "[server]\nplaintext_clients = \"trusted-network\"\n\n[dashboard]\nbind = \"0.0.0.0\"\n", .args = &.{"--dev"}, .want = "Error: --dev serves on loopback only, and the dashboard bind is '0.0.0.0'; drop --dev, or bind it to 127.0.0.1\n" },
        .{ .toml = "[metrics]\nbind = \"0.0.0.0\"\n", .args = &.{"--dev"}, .want = "Error: --dev serves on loopback only, and the metrics bind is '0.0.0.0'; drop --dev, or bind it to 127.0.0.1\n" },
        .{ .toml = "[dashboard]\nenabled = false\n", .args = &.{ "--dashboard-port", "9998" }, .want = "Error: --dashboard-port names a port for the dashboard that [dashboard] enabled = false turns off; give one or the other\n" },
        .{ .toml = "[dashboard]\nbind = \"lo0\"\n", .args = &.{"--dev"}, .want = "Error: --dev serves on loopback only, and the dashboard bind is 'lo0'; drop --dev, or bind it to 127.0.0.1\n" },
        // On loopback, and declared, all the same.
        .{ .toml = "[dashboard]\nenabled = true\n", .args = &.{}, .want = ONLY_DEV },
        .{ .toml = "[server]\nplaintext_clients = \"trusted-network\"\n\n[dashboard]\nenabled = true\nbind = \"0.0.0.0\"\n", .args = &.{}, .want = ONLY_DEV },
        .{ .toml = "[cluster]\nenabled = true\nclient_keys = \"not-checked\"\n\n[dashboard]\nenabled = true\n", .args = &.{}, .want = ONLY_DEV },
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
