//! Which servers ask clients for a key. One that runs alone does; one with
//! `--dev` doesn't, but takes no bad one; nor does a cluster yet, either way,
//! so it starts only once the operator says they know, and says so itself at
//! each start and in `/status`.

const std = @import("std");
const testing = std.testing;
const stdx = @import("stdx");
const src = @import("src");
const proto = src.protocol.proto;
const key_text = src.access.key_text;
const test_faults = src.node.test_faults;
const kv_ops = src.protocol.kv_ops;
const keyed = @import("helpers/keyed.zig");
const TestContext = stdx.testing.TestContext;
const ServerProcess = stdx.testing.ServerProcess;
const CliRunner = stdx.testing.CliRunner;

const Sent = enum { none, bad, good };

/// Runs `args` with no key, one nobody made, or the run's.
fn runWith(ctx: *TestContext, sent: Sent, args: []const []const u8) !stdx.testing.CommandResult {
    var env = try stdx.process.currentEnv(testing.allocator);
    defer env.deinit();
    var bad: [key_text.LEN]u8 = undefined;
    try key_text.generate(&bad);
    // Where a saved key would be looked for.
    try env.put("HOME", ctx.getDataDir());
    if (sent != .good) try env.put("FLO_ADMIN_KEY", "");
    if (sent == .bad) try env.put("FLO_API_KEY", &bad);
    var port_buf: [8]u8 = undefined;
    var all: [12][]const u8 = undefined;
    @memcpy(all[0..args.len], args);
    all[args.len] = "--port";
    all[args.len + 1] = try std.fmt.bufPrint(&port_buf, "{d}", .{ctx.getPort()});
    return ctx.cli.runRawIn(all[0 .. args.len + 2], &env, null);
}

fn expectExit(ctx: *TestContext, sent: Sent, args: []const []const u8, code: u8) !void {
    var r = try runWith(ctx, sent, args);
    defer r.deinit();
    errdefer std.debug.print("{s} {s}, {t} key: exit {d}: {s}{s}\n", .{ args[0], args[1], sent, r.exit_code, r.stdout, r.stderr });
    try testing.expectEqual(code, r.exit_code);
}

fn expectStatus(ctx: *TestContext, want: []const u8) !void {
    var http = try ctx.createMetricsHttp();
    defer http.deinit();
    var r = try http.get("/status");
    defer r.deinit();
    errdefer std.debug.print("{s}\n", .{r.body});
    try testing.expect(std.mem.indexOf(u8, r.body, want) != null);
}

test "e2e/keys: a server that runs alone serves only a good key, on every shard, and says so" {
    const ctx = try TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4, .metrics_enabled = true, .would_refuse = &.{ "no_key", "unknown_key", "not_visible" } } });
    defer ctx.deinit();
    try ctx.exec(&.{ "kv", "set", "k", "v" });
    // Each connection may be another shard's.
    for (0..8) |_| {
        try expectExit(ctx, .none, &.{ "kv", "get", "k" }, 7);
        try expectExit(ctx, .bad, &.{ "kv", "get", "k" }, 7);
        try expectExit(ctx, .good, &.{ "kv", "get", "k" }, 0);
    }
    try expectExit(ctx, .none, &.{ "kv", "set", "k", "other" }, 7);
    try testing.expectEqualStrings("v", try ctx.execCapture(&.{ "kv", "get", "k", "-o", "raw" }));
    try expectStatus(ctx, "\"client_keys\":\"required\"");
    try testing.expect(try ctx.serverLogsContain("clients are asked for a key: one without a good key is refused"));
    try testing.expect(!try ctx.serverLogsContain("aren't asked for a key"));
}

test "e2e/keys: with --dev a client without a key is served, and one with a bad key isn't" {
    const ctx = try TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4, .metrics_enabled = true, .dev = true } });
    defer ctx.deinit();
    for (0..8) |_| {
        try expectExit(ctx, .none, &.{ "kv", "set", "k", "v" }, 0);
        try expectExit(ctx, .bad, &.{ "kv", "get", "k" }, 7);
        try expectExit(ctx, .good, &.{ "kv", "get", "k" }, 0);
    }
    try expectStatus(ctx, "\"client_keys\":\"not_required\"");
    try testing.expect(try ctx.serverLogsContain("--dev: clients aren't asked for a key"));
}

test "e2e/keys: a cluster serves a client without a key, and says so at every start and log level" {
    const ctx = try TestContext.initWithConfig(testing.allocator, .{ .server = .{ .cluster_enabled = true, .metrics_enabled = true, .log_level = "error", .would_refuse = &.{ "no_key", "unknown_key", "not_visible" } } });
    defer ctx.deinit();
    for (0..2) |round| {
        if (round > 0) try ctx.restartServer();
        try expectExit(ctx, .none, &.{ "kv", "set", "k", "v" }, 0);
        try expectStatus(ctx, "\"client_keys\":\"not_required\"");
        try testing.expect(try ctx.serverLogsContain("warning: clients aren't asked for a key: a cluster can't do that yet"));
    }
}

test "e2e/keys: one data directory, begun with --dev, run alone, in a cluster and alone again, asks for a key each time it runs alone, and keeps what was written" {
    // No node id is given, so the cluster's node runs under the one its data has.
    const ctx = try TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 1, .dev = true, .dashboard_enabled = false, .derive_node_id = true, .would_refuse = &.{"no_key"} } });
    defer ctx.deinit();
    try expectExit(ctx, .none, &.{ "kv", "set", "k", "dev" }, 0);
    for ([_]bool{ false, true, false }, 0..) |cluster, i| {
        errdefer std.debug.print("start {d}, cluster {}\n", .{ i, cluster });
        ctx.server.config.dev = false;
        ctx.server.config.cluster_enabled = cluster;
        // Kept from the cluster's start, for a restart as a member.
        if (!cluster) ctx.server.raft_port = 0;
        try ctx.restartServer();
        try expectExit(ctx, .none, &.{ "kv", "get", "k" }, if (cluster) 0 else 7);
        try expectExit(ctx, .good, &.{ "kv", "get", "k" }, 0);
    }
}

test "e2e/keys: metrics off loopback are served for a good key alone, and in a cluster to anyone" {
    const run_key = std.mem.span(std.c.getenv("FLO_ADMIN_KEY") orelse return error.SkipZigTest);
    if (run_key.len == 0) return error.SkipZigTest;
    for ([_]bool{ false, true }) |cluster| {
        errdefer std.debug.print("cluster {}\n", .{cluster});
        const ctx = try TestContext.initWithConfig(testing.allocator, .{ .server = .{
            .cluster_enabled = cluster,
            .metrics_enabled = true,
            .extra_config = "[server]\nplaintext_clients = \"trusted-network\"\n\n[metrics]\nbind = \"0.0.0.0\"\n",
        } });
        defer ctx.deinit();
        try ctx.exec(&.{ "kv", "set", "k", "v" });
        var http = try ctx.createMetricsHttp();
        defer http.deinit();
        var bad: [key_text.LEN]u8 = undefined;
        try key_text.generate(&bad);
        for ([_][]const u8{ "/metrics", "/status" }) |path| for ([_]?[]const u8{ null, &bad, run_key }, [_]u16{ 401, 401, 200 }) |key, alone| {
            var hb: [128]u8 = undefined;
            var r = if (key) |k| try http.getWithHeaders(path, &.{.{ "Authorization", try std.fmt.bufPrint(&hb, "Bearer {s}", .{k}) }}) else try http.get(path);
            defer r.deinit();
            errdefer std.debug.print("{s}, status {d}, expected {d}\n", .{ path, r.status, if (cluster) 200 else alone });
            try testing.expectEqual(if (cluster) 200 else alone, r.status);
        };
        var r = try http.get("/ready");
        defer r.deinit();
        try testing.expectEqual(@as(u16, 200), r.status);
    }
}

test "e2e/keys: a server off loopback whose stored keys are damaged isn't ready once a revoke waits on them, serves no key, and is ready again with them whole" {
    const ctx = try TestContext.initWithConfig(testing.allocator, .{ .server = .{
        .shards = 1,
        .durability = .sync,
        .faults = true,
        .metrics_enabled = true,
        .extra_config = "[server]\nplaintext_clients = \"trusted-network\"\n\n[metrics]\nbind = \"0.0.0.0\"\n",
        .would_refuse = &.{ "no_key", "fenced", "revoked" },
    } });
    defer ctx.deinit();
    try ctx.exec(&.{ "auth", "principal", "create", "ci", "reader:*" });
    const made = try ctx.execCapture(&.{ "auth", "key", "create", "ci" });
    var idb: [24]u8 = undefined;
    const id = try std.fmt.bufPrint(&idb, "{d}", .{key_text.parse(std.mem.trim(u8, made, " \n")).?.id});
    try expectReady(ctx, 200, "ready");
    try ctx.exec(&.{ "kv", "set", test_faults.Fault.damage_keys.key(), "x" });
    // Nothing has read the rows since.
    try expectReady(ctx, 200, "ready");
    // Applied, and in no table: whatever its answer, it holds from the restart.
    var revoke = try ctx.cli.run(&.{ "auth", "key", "revoke", id });
    revoke.deinit();
    try expectReady(ctx, 503, "keys_damaged");
    try expectExit(ctx, .good, &.{ "kv", "get", "k" }, 4);
    try expectExit(ctx, .none, &.{ "kv", "get", "k" }, 7);
    try testing.expect(try ctx.serverLogsContain("the stored keys are damaged on this node; no shard accepts a key until it is rebuilt"));
    // What to do about it is long, and is told whole.
    var told = try ctx.cli.run(&.{ "auth", "list" });
    defer told.deinit();
    try stdx.testing.assertFailed(told);
    try testing.expect(told.contains("the stored keys are damaged on this node. "));
    try testing.expect(told.contains("--join <a live member>"));
    try testing.expect(try ctx.serverLogsContain("--join <a live member>"));

    ctx.server.extra_env = &.{.{ test_faults.OFF_ENV, "1" }};
    try ctx.restartServer();
    try expectReady(ctx, 200, "ready");
    try ctx.exec(&.{ "kv", "set", "k", "v" });
    var list = try ctx.cli.run(&.{ "auth", "list", "-o", "raw" });
    defer list.deinit();
    var rb: [64]u8 = undefined;
    try testing.expect(list.stdoutContains(try std.fmt.bufPrint(&rb, "key\t{s}\tci\trevoked\n", .{id})));
}

const DAMAGED = "shard 0 is offline on this node: the server's log says how to repair it";

/// A server whose log holds a key, then an entry with `damaged-here` in it,
/// then the key's revoke.
const RevokedTest = struct {
    ctx: *TestContext,
    env: std.process.Environ.Map,
    segs: []const u8,
    id_buf: [24]u8 = undefined,
    id: []const u8 = "",

    fn init(self: *RevokedTest, each_entry_its_segment: bool) !void {
        const ctx = try TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4, .durability = .sync, .metrics_enabled = true, .faults = each_entry_its_segment, .would_refuse = &.{ "no_key", "revoked", "fenced", "denied" } } });
        errdefer ctx.deinit();
        self.* = .{ .ctx = ctx, .env = try stdx.process.currentEnv(testing.allocator), .segs = try std.fmt.allocPrint(testing.allocator, "{s}/00000/segs", .{ctx.getDataDir()}) };
        errdefer {
            self.env.deinit();
            testing.allocator.free(self.segs);
        }
        if (each_entry_its_segment) try ctx.exec(&.{ "kv", "set", test_faults.Fault.seal_each_flush.key(), "x" });
        try ctx.exec(&.{ "auth", "principal", "create", "ci", "writer:*" });
        const key = std.mem.trim(u8, try ctx.execCapture(&.{ "auth", "key", "create", "ci" }), " \n");
        self.id = try std.fmt.bufPrint(&self.id_buf, "{d}", .{key_text.parse(key[0..key_text.LEN]).?.id});
        try self.env.put("HOME", ctx.getDataDir());
        try self.env.put("FLO_ADMIN_KEY", "");
        try self.env.put("FLO_API_KEY", key);
        try ctx.exec(&.{ "auth", "principal", "create", "damaged-here", "reader:*" });
        try expectSets(ctx, &self.env, 0, "version: ");
        try ctx.exec(&.{ "auth", "key", "revoke", self.id });
        try expectSets(ctx, &self.env, 7, "isn't accepted by this server");
    }

    fn deinit(self: *RevokedTest) void {
        testing.allocator.free(self.segs);
        self.env.deinit();
        self.ctx.deinit();
    }

    fn expectNoKeyTaken(self: *RevokedTest) !void {
        try expectReady(self.ctx, 503, "keys_refused");
        try expectSets(self.ctx, &self.env, 3, DAMAGED);
        try expectExit(self.ctx, .good, &.{ "kv", "get", "k" }, 3);
        try expectExit(self.ctx, .none, &.{ "kv", "get", "k" }, 7);
    }
};

test "e2e/keys: started on a log damaged before a key was revoked, a server takes no key on any shard and isn't ready; denied before the repair, the key stays out after it" {
    var t: RevokedTest = undefined;
    try t.init(false);
    defer t.deinit();
    // A flush that a crash cut short is no damage.
    t.ctx.server.kill();
    const newest = try segmentWith(t.segs, "damaged-here");
    defer newest.deinit();
    try newest.write(&.{ newest.bytes, "a flush cut short" });
    try t.ctx.restartServer();
    try expectReady(t.ctx, 200, "ready");
    try expectSets(t.ctx, null, 0, "version: ");
    try expectSets(t.ctx, &t.env, 7, "isn't accepted by this server");

    t.ctx.server.stop();
    const whole = try segmentWith(t.segs, "damaged-here");
    defer whole.deinit();
    whole.bytes[whole.at] ^= 1;
    try whole.write(&.{whole.bytes});
    try t.ctx.restartServer();
    try t.expectNoKeyTaken();
    try testing.expect(try t.ctx.serverLogsContain("before it, deny such a key with `flo server deny-key`"));

    try t.ctx.exec(&.{ "server", "deny-key", t.id });
    t.ctx.server.stop();
    const offline = try CliRunner.init(testing.allocator, t.ctx.server.flo_binary, "127.0.0.1:1");
    defer offline.deinit();
    const cut = [_][]const u8{ "server", "salvage", "--config", t.ctx.server.config_file, "--data-dir", t.ctx.getDataDir(), "--shard", "0" };
    var asked = try offline.runRaw(&cut);
    defer asked.deinit();
    const flag = "--truncate-after ";
    const from = (std.mem.lastIndexOf(u8, asked.stderr, flag) orelse return error.NoEntryNamed) + flag.len;
    const keep = asked.stderr[from..][0 .. std.mem.indexOfNone(u8, asked.stderr[from..], "0123456789") orelse return error.NoEntryNamed];
    // The advice comes while it can still be followed.
    var shown = try offline.runRaw(&(cut ++ [_][]const u8{ "--truncate-after", keep }));
    defer shown.deinit();
    try testing.expect(shown.stdoutContains("A denial outlasts the cut"));
    var done = try offline.runRaw(&(cut ++ [_][]const u8{ "--truncate-after", keep, "--yes" }));
    defer done.deinit();
    try stdx.testing.assertSucceeded(done);
    try testing.expect(done.stdoutContains("may work again"));
    try testing.expect(!done.stdoutContains("A denial outlasts the cut"));

    // Its revoke is gone, and the other keys work.
    try t.ctx.restartServer();
    try expectReady(t.ctx, 200, "ready");
    var row: [64]u8 = undefined;
    var list = try t.ctx.cli.run(&.{ "auth", "list", "-o", "raw" });
    defer list.deinit();
    try testing.expect(list.stdoutContains(try std.fmt.bufPrint(&row, "key\t{s}\tci\tlive\n", .{t.id})));
    try expectSets(t.ctx, null, 0, "version: ");
    try expectSets(t.ctx, &t.env, 7, "isn't accepted by this server");
}

test "e2e/keys: a server takes no key whatever keeps shard 0 from reading its log: a damaged entry, a damaged header, a missing segment" {
    var t: RevokedTest = undefined;
    try t.init(true);
    defer t.deinit();
    for ([_]enum { entry, header, missing }{ .entry, .header, .missing }) |kind| {
        errdefer std.debug.print("{t}\n", .{kind});
        t.ctx.server.stop();
        const s = try segmentWith(t.segs, "damaged-here");
        defer s.deinit();
        const damaged = try testing.allocator.dupe(u8, s.bytes);
        defer testing.allocator.free(damaged);
        switch (kind) {
            .entry => damaged[s.at] ^= 1,
            .header => @memset(damaged[0..64], 0xff),
            .missing => {},
        }
        if (kind == .missing) try stdx.fs.deleteFile(s.path) else try s.write(&.{damaged});
        try t.ctx.restartServer();
        try t.expectNoKeyTaken();
        t.ctx.server.stop();
        try s.write(&.{s.bytes});
        try t.ctx.restartServer();
        try expectReady(t.ctx, 200, "ready");
        try expectSets(t.ctx, null, 0, "version: ");
        try expectSets(t.ctx, &t.env, 7, "isn't accepted by this server");
    }
}

const Segment = struct {
    path: []const u8,
    bytes: []u8,
    /// Where the text looked for is.
    at: usize,

    fn deinit(self: Segment) void {
        testing.allocator.free(self.path);
        testing.allocator.free(self.bytes);
    }

    fn write(self: Segment, parts: []const []const u8) !void {
        const file = try stdx.fs.createFile(self.path, .{});
        defer stdx.fs.closeFile(file);
        for (parts) |p| try stdx.fs.writeAll(file, p);
    }
};

/// The one segment in `segs` that holds `text`.
fn segmentWith(segs: []const u8, text: []const u8) !Segment {
    var dir = try stdx.fs.openDir(segs, .{ .iterate = true });
    defer stdx.fs.closeDir(dir);
    var it = dir.iterate();
    while (try it.next(stdx.io.instance())) |entry| {
        const path = try std.fmt.allocPrint(testing.allocator, "{s}/{s}", .{ segs, entry.name });
        errdefer testing.allocator.free(path);
        const bytes = try stdx.fs.readFileAlloc(testing.allocator, path, 64 << 20);
        if (std.mem.indexOf(u8, bytes, text)) |at| return .{ .path = path, .bytes = bytes, .at = at };
        testing.allocator.free(bytes);
        testing.allocator.free(path);
    }
    return error.NotInTheLog;
}

/// Sets 12 keys, spread over the shards, with the API key in `env`, or the
/// run's: each ends with `code` and says `want`.
fn expectSets(ctx: *TestContext, env: ?*const std.process.Environ.Map, code: u8, want: []const u8) !void {
    var port_buf: [8]u8 = undefined;
    const port = try std.fmt.bufPrint(&port_buf, "{d}", .{ctx.getPort()});
    for (0..12) |i| {
        var kb: [8]u8 = undefined;
        var r = try ctx.cli.runRawIn(&.{ "kv", "set", try std.fmt.bufPrint(&kb, "k{d}", .{i}), "v", "--port", port }, env, null);
        defer r.deinit();
        errdefer std.debug.print("k{d}: exit {d}: {s}{s}\n", .{ i, r.exit_code, r.stdout, r.stderr });
        try testing.expectEqual(code, r.exit_code);
        try testing.expect(r.contains(want));
    }
}

/// Waits until `/ready` answers `status` and `word`.
fn expectReady(ctx: *TestContext, status: u16, word: []const u8) !void {
    var http = try ctx.createMetricsHttp();
    defer http.deinit();
    const until = stdx.time.monotonicMs() + 5_000;
    while (true) {
        var r = try http.get("/ready");
        defer r.deinit();
        if (r.status == status and std.mem.indexOf(u8, r.body, word) != null) return;
        if (stdx.time.monotonicMs() >= until) {
            std.debug.print("/ready: {d} {s}, expected {d} {s}\n", .{ r.status, r.body, status, word });
            return error.TestUnexpectedResult;
        }
        stdx.time.sleep(50 * std.time.ns_per_ms);
    }
}

test "e2e/keys: a cluster nobody said checks no keys, that word in another form, or for a server alone, stops the start and makes no data dir" {
    const allocator = testing.allocator;
    const server = try ServerProcess.init(allocator);
    defer server.deinit();
    const dir = try std.fmt.allocPrint(allocator, "{s}-refused", .{server.data_dir});
    defer allocator.free(dir);
    const path = try std.fmt.allocPrint(allocator, "{s}.toml", .{server.data_dir});
    defer allocator.free(path);
    defer stdx.fs.deleteFile(path) catch {};

    const UNSAID = "a cluster asks no client for a key yet: whoever reaches the client port can read and change every namespace. If that is all right, say so: client_keys = \"not-checked\" under [cluster], or FLO_CLUSTER_CLIENT_KEYS=not-checked in the environment";
    const ALONE = "[cluster] client_keys (or FLO_CLUSTER_CLIENT_KEYS) is set, but this node isn't in a cluster";
    const cases = [_]struct { toml: []const u8 = "", args: []const []const u8 = &.{}, want: []const u8 }{
        .{ .args = &.{"--cluster"}, .want = UNSAID },
        .{ .args = &.{ "--join", "127.0.0.1:1" }, .want = UNSAID },
        .{ .toml = "[cluster]\nenabled = true\n", .want = UNSAID },
        // The word on the network is no word on keys.
        .{ .toml = "[server]\nplaintext_clients = \"trusted-network\"\n", .args = &.{"--cluster"}, .want = UNSAID },
        .{ .toml = "[cluster]\nclient_keys = \"checked\"\n", .args = &.{"--cluster"}, .want = "[cluster] client_keys is \"checked\"; the one value is \"not-checked\"" },
        .{ .toml = "[cluster]\nclient_keys = \"not-checked\"\n", .want = ALONE },
        .{ .toml = "[cluster]\nclient_keys = \"not-checked\"\n", .args = &.{"--dev"}, .want = ALONE },
    };
    for (cases) |c| {
        errdefer std.debug.print("config:\n{s}\n", .{c.toml});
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
        errdefer std.debug.print("exit {d}: {s}{s}\n", .{ out.exit_code, out.stdout, out.stderr });
        try testing.expect(out.contains(c.want));
        try testing.expectEqual(@as(u8, 2), out.exit_code);
        try testing.expectError(error.FileNotFound, stdx.fs.access(dir, .{}));
    }
}

test "e2e/keys: FLO_CLUSTER_CLIENT_KEYS says it as the file setting does, and nothing else, nor for a server alone" {
    for ([_]struct { clustered: bool, value: []const u8, want: []const u8 }{
        .{ .clustered = true, .value = "yes", .want = "FLO_CLUSTER_CLIENT_KEYS is \"yes\"; the one value is \"not-checked\"" },
        .{ .clustered = false, .value = "not-checked", .want = "but this node isn't in a cluster" },
    }) |c| {
        const refused = try ServerProcess.initWithConfig(testing.allocator, .{ .cluster_enabled = c.clustered, .shards = 1, .cluster_client_keys = false });
        defer refused.deinit();
        refused.extra_env = &.{.{ "FLO_CLUSTER_CLIENT_KEYS", c.value }};
        try testing.expectError(error.ServerNotReady, refused.startWithTimeout(3000));
        try testing.expect(try refused.logsContain(c.want));
    }
    const server = try ServerProcess.initWithConfig(testing.allocator, .{ .cluster_enabled = true, .shards = 1, .cluster_client_keys = false });
    defer server.deinit();
    server.extra_env = &.{.{ "FLO_CLUSTER_CLIENT_KEYS", "not-checked" }};
    try server.start();
    try testing.expect(try server.logsContain("WRN clients aren't asked for a key: a cluster can't do that yet"));
}

/// Sends 16 gets, their keys spread over the shards, on each of 8
/// connections, every one before any answer is read: how many were refused.
fn refusedAtOnce(port: u16) !usize {
    const GETS = 16;
    var body: [64]u8 = undefined;
    const get = try kv_ops.plainGetBody(&body);
    var fds: [8]std.c.fd_t = undefined;
    var open: usize = 0;
    defer for (fds[0..open]) |fd| {
        _ = std.c.close(fd);
    };
    for (&fds) |*fd| {
        fd.* = try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, port, 1000);
        open += 1;
        var batch: [GETS * 256]u8 = undefined;
        var len: usize = 0;
        for (0..GETS) |i| {
            var key: [16]u8 = undefined;
            const req: proto.Request = .{ .header = proto.RequestHeader.init(.kv_get, i + 1), .namespace = "default", .key = try std.fmt.bufPrint(&key, "none-{d}", .{i}), .value = get, .options = "" };
            len += (try keyed.frame(req, batch[len..])).len;
        }
        try testing.expectEqual(@as(isize, @intCast(len)), std.c.write(fd.*, &batch, len));
    }
    var refused: usize = 0;
    for (fds) |fd| {
        var got: [16 * 1024]u8 = undefined;
        var n: usize = 0;
        var at: usize = 0;
        var answers: usize = 0;
        while (answers < GETS) {
            if (proto.Response.parse(got[at..n])) |r| {
                at += @sizeOf(proto.ResponseHeader) + r.data.len;
                answers += 1;
                if (r.getStatus() != .not_found) refused += 1;
                continue;
            } else |_| {}
            var ready = [_]std.posix.pollfd{.{ .fd = fd, .events = std.posix.POLL.IN, .revents = 0 }};
            if (try std.posix.poll(&ready, 10_000) == 0) return error.NoAnswer;
            const r = std.c.read(fd, got[n..].ptr, got.len - n);
            if (r <= 0) return error.Closed;
            n += @intCast(r);
        }
    }
    return refused;
}

test "e2e/keys: when the harness has started a server every shard takes the key, at a first start and at one that finds a removal at its log's end" {
    for (0..10) |i| {
        errdefer std.debug.print("round {d}\n", .{i});
        const ctx = try TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4 } });
        defer ctx.deinit();
        try testing.expectEqual(@as(usize, 0), try refusedAtOnce(ctx.getPort()));
        try ctx.exec(&.{ "auth", "principal", "create", "gone", "reader:*" });
        try ctx.exec(&.{ "auth", "principal", "disable", "gone" });
        try ctx.restartServer();
        try testing.expectEqual(@as(usize, 0), try refusedAtOnce(ctx.getPort()));
    }
}

test "e2e/keys: the first command to a server that just started is served, 100 starts in a row" {
    const server = try ServerProcess.initWithConfig(testing.allocator, .{ .shards = 2, .await_key = false });
    defer server.deinit();
    for (0..100) |i| {
        errdefer std.debug.print("start {d}\n", .{i});
        // A new directory each time: the first admin's key is made at a
        // first start, which is when a command may come too soon.
        server.stop();
        stdx.fs.deleteTree(server.data_dir) catch {};
        try stdx.fs.makePath(server.data_dir);
        try server.start();
        const endpoint = try server.getEndpoint(testing.allocator);
        defer testing.allocator.free(endpoint);
        const cli = try CliRunner.init(testing.allocator, server.flo_binary, endpoint);
        defer cli.deinit();
        var r = try cli.run(&.{ "kv", "set", "k", "v" });
        defer r.deinit();
        errdefer std.debug.print("exit {d}: {s}{s}\n", .{ r.exit_code, r.stdout, r.stderr });
        try testing.expectEqual(@as(u8, 0), r.exit_code);
    }
}

test "e2e/keys: 64 requests sent together with a bad key: the client reads the refusal, then the end" {
    const ctx = try TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4, .would_refuse = &.{ "unknown_key", "not_visible" } } });
    defer ctx.deinit();
    // Past the start, when a key nobody made may still be the first admin's.
    try ctx.exec(&.{ "kv", "set", "k", "v" });
    var key: [key_text.LEN]u8 = undefined;
    try key_text.generate(&key);
    for (0..20) |_| {
        var batch: [64 * 512]u8 = undefined;
        var len: usize = 0;
        for (0..64) |i| {
            const req: proto.Request = .{ .header = proto.RequestHeader.init(.kv_get, i + 1), .namespace = "default", .key = "k", .value = "", .options = "" };
            const frame = if (i == 0) try req.serializeWithKey(&key, batch[len..]) else try req.serialize(batch[len..]);
            len += frame.len;
        }
        const fd = try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, ctx.getPort(), 1000);
        defer _ = std.c.close(fd);
        try testing.expectEqual(@as(isize, @intCast(len)), std.c.write(fd, &batch, len));
        var got: [16 * 1024]u8 = undefined;
        var n: usize = 0;
        const ended = while (n < got.len) {
            var fds = [_]std.posix.pollfd{.{ .fd = fd, .events = std.posix.POLL.IN, .revents = 0 }};
            if (try std.posix.poll(&fds, 10_000) == 0) break false;
            const r = std.c.read(fd, got[n..].ptr, got.len - n);
            // A reset would have thrown the answer away.
            if (r < 0) return error.TestReset;
            if (r == 0) break true;
            n += @intCast(r);
        } else false;
        errdefer std.debug.print("{d} bytes, ended {}: {s}\n", .{ n, ended, got[0..n] });
        try testing.expect(ended);
        try testing.expect(std.mem.indexOf(u8, got[0..n], "isn't accepted by this server") != null);
    }
    try testing.expectEqualStrings("v", try ctx.execCapture(&.{ "kv", "get", "k", "-o", "raw" }));
}
