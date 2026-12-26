//! Where a node listens. Nothing is encrypted, clients' keys included, so
//! every listener is on loopback
//! unless its bind says otherwise and the operator declares that only
//! trusted hosts reach the node (`plaintext_clients = "trusted-network"`).

const std = @import("std");
const testing = std.testing;
const stdx = @import("stdx");
const ServerProcess = stdx.testing.ServerProcess;
const CliRunner = stdx.testing.CliRunner;

const ALLOW = ". If only trusted hosts can reach it, say so: plaintext_clients = \"trusted-network\" under [server], or FLO_PLAINTEXT_CLIENTS=trusted-network in the environment (docker run -e FLO_PLAINTEXT_CLIENTS=trusted-network ...). Otherwise bind 127.0.0.1\n";
const CLIENT_OPEN = " can be reached from other hosts, and nothing on it is encrypted: whoever is on the way can read what is sent, clients' keys included";
const CLUSTER_OPEN = " can be reached from other hosts. A cluster asks no client for a key and nothing is encrypted: whoever reaches it can read and change every namespace";

test "e2e/listen: off loopback, or on an address it can't bind, a listener stops the start, which says how to allow it and leaves no data dir" {
    const allocator = testing.allocator;
    const server = try ServerProcess.init(allocator);
    defer server.deinit();
    const dir = try std.fmt.allocPrint(allocator, "{s}-refused", .{server.data_dir});
    defer allocator.free(dir);
    const path = try std.fmt.allocPrint(allocator, "{s}.toml", .{server.data_dir});
    defer allocator.free(path);
    defer stdx.fs.deleteFile(path) catch {};

    const cases = [_]struct { toml: []const u8 = "", args: []const []const u8 = &.{}, want: []const u8 }{
        .{ .toml = "[server]\nbind = \"0.0.0.0\"\n", .want = "Error: the client port on 0.0.0.0" ++ CLIENT_OPEN ++ ALLOW },
        .{ .args = &.{ "--bind", "0.0.0.0" }, .want = "Error: the client port on 0.0.0.0" ++ CLIENT_OPEN ++ ALLOW },
        .{ .args = &.{ "--bind", "10.0.1.5" }, .want = "Error: the client port on 10.0.1.5" ++ CLIENT_OPEN ++ ALLOW },
        .{ .toml = "[metrics]\nbind = \"0.0.0.0\"\n", .want = "Error: the metrics listener on 0.0.0.0 can be reached from other hosts, and nothing on it is encrypted: whoever is on the way can read /metrics, /status and the keys sent for them" ++ ALLOW },
        // Saying that a cluster checks no keys is no word on the network.
        .{ .toml = "[cluster]\nclient_keys = \"not-checked\"\n", .args = &.{ "--cluster", "--bind", "0.0.0.0" }, .want = "Error: the client port on 0.0.0.0" ++ CLUSTER_OPEN ++ ALLOW },
        // The declaration allows an address, not one that can't be bound.
        .{ .toml = "[server]\nplaintext_clients = \"trusted-network\"\nbind = \"::1\"\n", .want = "Error: [server] bind '::1' isn't an IPv4 address or localhost\n" },
        .{ .toml = "[server]\nplaintext_clients = \"trusted-network\"\n\n[metrics]\nbind = \"::\"\n", .want = "Error: [metrics] bind '::' isn't an IPv4 address or localhost\n" },
    };
    for (cases) |c| {
        const f = try stdx.fs.createFile(path, .{ .truncate = true });
        try stdx.fs.writeAll(f, c.toml);
        stdx.fs.closeFile(f);
        var args: std.ArrayList([]const u8) = .empty;
        defer args.deinit(allocator);
        try args.appendSlice(allocator, &.{ "server", "start", "--data-dir", dir, "--port", "0", "--config", path });
        try args.appendSlice(allocator, c.args);
        const cli = try CliRunner.init(allocator, server.flo_binary, "127.0.0.1:1");
        defer cli.deinit();
        // Bounded: a refusal that regressed would start a server and wait.
        const cmd = try cli.runAsync(args.items);
        defer cmd.deinit();
        var out = try cmd.waitWithTimeout(10_000);
        defer out.deinit();
        try testing.expectEqualStrings(c.want, out.stderr);
        try testing.expectEqual(@as(u8, 2), out.exit_code);
        try testing.expectError(error.FileNotFound, stdx.fs.access(dir, .{}));
    }
}

test "e2e/listen: with the declaration, in the file or the environment, the client port listens off loopback and says so at every log level" {
    const warning = "the client port on 0.0.0.0 encrypts nothing: whoever is on the way can read what is sent, clients' keys included (plaintext_clients = \"trusted-network\" declares only trusted hosts can)\n";
    const cases = [_]struct { level: []const u8, prefix: []const u8, toml: ?[]const u8, env: []const [2][]const u8 }{
        .{ .level = "info", .prefix = "WRN ", .toml = "[server]\nplaintext_clients = \"trusted-network\"\n", .env = &.{} },
        .{ .level = "error", .prefix = "warning: ", .toml = null, .env = &.{.{ "FLO_PLAINTEXT_CLIENTS", "trusted-network" }} },
    };
    for (cases) |c| {
        const server = try ServerProcess.initWithConfig(testing.allocator, .{ .bind = "0.0.0.0", .log_level = c.level, .extra_config = c.toml });
        defer server.deinit();
        server.extra_env = c.env;
        try server.start();
        var want_buf: [512]u8 = undefined;
        try testing.expect(try server.logsContain(try std.fmt.bufPrint(&want_buf, "{s}{s}", .{ c.prefix, warning })));
        try testing.expect(try server.logsContain("Flo server ready on 0.0.0.0:"));
    }
}

test "e2e/listen: metrics alone off loopback say so at the start" {
    const server = try ServerProcess.initWithConfig(testing.allocator, .{ .metrics_enabled = true, .extra_config = "[server]\nplaintext_clients = \"trusted-network\"\n\n[metrics]\nbind = \"0.0.0.0\"\n" });
    defer server.deinit();
    try server.start();
    try testing.expect(try server.logsContain("WRN the metrics listener on 0.0.0.0 encrypts nothing: whoever is on the way can read /metrics, /status and the keys sent for them (plaintext_clients = \"trusted-network\" declares only trusted hosts can)"));
    try testing.expect(!try server.logsContain("the client port on"));
}

test "e2e/listen: a cluster's first member on loopback says that other hosts can't join" {
    const server = try ServerProcess.initWithConfig(testing.allocator, .{ .cluster_enabled = true, .shards = 1 });
    defer server.deinit();
    try server.start();
    try testing.expect(try server.logsContain("WRN cluster: [server] bind is loopback, so only nodes on this host can join; bind an address the others can reach"));
}
