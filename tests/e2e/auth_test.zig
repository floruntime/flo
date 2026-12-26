//! Principals, keys and grants: managed over the node's admin socket alone,
//! by its own user, and the first admin's key a node makes when it has none.

const std = @import("std");
const testing = std.testing;
const stdx = @import("stdx");
const src = @import("src");
const access_ops = src.protocol.access_ops;
const proto = src.protocol.proto;
const TestContext = stdx.testing.TestContext;

const KEY_LEN = "flo_key_".len + 16 + 64;

/// Runs `args`, which must exit with `code`; what it printed.
fn runs(ctx: *TestContext, code: u8, args: []const []const u8) !stdx.testing.CommandResult {
    var r = try ctx.cli.run(args);
    errdefer {
        std.debug.print("flo {s} {s}: exit {d}\nstdout: {s}\nstderr: {s}\n", .{ args[0], args[1], r.exit_code, r.stdout, r.stderr });
        r.deinit();
    }
    try testing.expectEqual(code, r.exit_code);
    return r;
}

fn ok(ctx: *TestContext, args: []const []const u8) !void {
    var r = try runs(ctx, 0, args);
    r.deinit();
}

fn expectKey(text: []const u8) !void {
    try testing.expectEqual(KEY_LEN, text.len);
    try testing.expect(std.mem.startsWith(u8, text, "flo_key_"));
}

/// `auth list -o raw`.
fn listed(ctx: *TestContext) !stdx.testing.CommandResult {
    return runs(ctx, 0, &.{ "auth", "list", "-o", "raw" });
}

test "e2e/auth: a principal is made, given a key and grants, and taken apart again, over four shards and a restart" {
    var ctx = try TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4 } });
    defer ctx.deinit();

    var made = try runs(ctx, 0, &.{ "auth", "principal", "create", "ci", "writer:team-a-*", "reader:*", "-o", "raw" });
    defer made.deinit();
    const id = try std.fmt.parseInt(u64, made.stdoutTrimmed(), 10);

    // The key alone on stdout; its id is the hex after the prefix.
    var key = try runs(ctx, 0, &.{ "auth", "key", "create", "ci" });
    defer key.deinit();
    const text = key.stdoutTrimmed();
    try expectKey(text);
    const key_id = try std.fmt.parseInt(u64, text["flo_key_".len..][0..16], 16);
    var idb: [24]u8 = undefined;
    const key_arg = try std.fmt.bufPrint(&idb, "{d}", .{key_id});

    var rows_buf: [256]u8 = undefined;
    const rows = try std.fmt.bufPrint(&rows_buf, "principal\t{d}\tci\tenabled\t1\t0\twriter:team-a-*,reader:*\n", .{id});
    const key_row = try std.fmt.allocPrint(testing.allocator, "key\t{d}\tci\tlive\n", .{key_id});
    defer testing.allocator.free(key_row);
    for (0..2) |round| {
        if (round == 1) try ctx.restartServer();
        var l = try listed(ctx);
        defer l.deinit();
        errdefer std.debug.print("{s}\n", .{l.stdout});
        // Grants list in their patterns' order.
        try testing.expect(l.stdoutContains(rows) or l.stdoutContains("\tci\tenabled\t1\t0\treader:*,writer:team-a-*\n"));
        try testing.expect(l.stdoutContains(key_row));
    }

    try ok(ctx, &.{ "auth", "grant", "ci", "admin:team-a-*" });
    // One that can't be read is refused before anything is sent, by either
    // command that takes one.
    const long = "reader:" ++ @as([access_ops.Pattern.bound + 1]u8, @splat('x'));
    for ([_][2][]const u8{
        .{ "team-a-*", "team-a-* is not a grant: give role:pattern" },
        .{ "owner:team-a-*", "owner is not a role: give reader, writer or admin" },
        .{ long, "the pattern is too long" },
    }) |bad| for ([_][]const []const u8{ &.{ "auth", "grant", "ci", bad[0] }, &.{ "auth", "principal", "create", "new", bad[0] } }) |args| {
        var r = try runs(ctx, 2, args);
        defer r.deinit();
        errdefer std.debug.print("{s}\n", .{r.stderr});
        try testing.expect(std.mem.indexOf(u8, r.stderr, bad[1]) != null);
    };
    var two = try runs(ctx, 2, &.{ "auth", "grant", "ci", "writer", "team-a-*" });
    two.deinit();
    try ok(ctx, &.{ "auth", "ungrant", "ci", "*" });
    try ok(ctx, &.{ "auth", "principal", "disable", "ci" });
    {
        var l = try listed(ctx);
        defer l.deinit();
        try testing.expect(l.stdoutContains("\tci\tdisabled\t1\t0\tadmin:team-a-*\n"));
    }
    try ok(ctx, &.{ "auth", "principal", "enable", "ci" });

    // A live key holds its principal, and only a revoked one is deleted.
    var held = try runs(ctx, 3, &.{ "auth", "principal", "delete", "ci" });
    held.deinit();
    var live = try runs(ctx, 3, &.{ "auth", "key", "delete", key_arg });
    live.deinit();
    try ok(ctx, &.{ "auth", "key", "revoke", key_arg });
    try ok(ctx, &.{ "auth", "key", "delete", key_arg });
    try ok(ctx, &.{ "auth", "ungrant", "ci", "team-a-*" });
    try ok(ctx, &.{ "auth", "principal", "delete", "ci" });
    var l = try listed(ctx);
    defer l.deinit();
    try testing.expect(!l.stdoutContains("\tci\t"));
    var gone = try runs(ctx, 1, &.{ "auth", "key", "create", "ci" });
    defer gone.deinit();
    try testing.expectEqualStrings("", gone.stdoutTrimmed());

    // Nothing the server wrote down holds a key.
    const logs = try ctx.readServerLogs();
    defer testing.allocator.free(logs);
    try testing.expect(std.mem.indexOf(u8, logs, "flo_key_") == null);
}

test "e2e/auth: a key revoked, a grant taken or a principal disabled stays so when the server is killed right after the answer" {
    var ctx = try TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4, .durability = .async_flush } });
    defer ctx.deinit();
    try ok(ctx, &.{ "auth", "principal", "create", "ci", "writer:team-a-*", "reader:orders" });
    var key = try runs(ctx, 0, &.{ "auth", "key", "create", "ci" });
    defer key.deinit();
    const text = key.stdoutTrimmed();
    try expectKey(text);
    var idb: [24]u8 = undefined;
    const id = try std.fmt.bufPrint(&idb, "{d}", .{try std.fmt.parseInt(u64, text["flo_key_".len..][0..16], 16)});
    const revoked = try std.fmt.allocPrint(testing.allocator, "key\t{s}\tci\trevoked\n", .{id});
    defer testing.allocator.free(revoked);

    // Each answer came first, so each must outlive the crash.
    const steps = [_]struct { args: []const []const u8, want: []const u8 }{
        .{ .args = &.{ "auth", "ungrant", "ci", "orders" }, .want = "\tci\tenabled\t1\t0\twriter:team-a-*\n" },
        .{ .args = &.{ "auth", "principal", "disable", "ci" }, .want = "\tci\tdisabled\t1\t0\twriter:team-a-*\n" },
        .{ .args = &.{ "auth", "key", "revoke", id }, .want = revoked },
    };
    for (steps, 0..) |step, i| {
        try ok(ctx, step.args);
        // Asked again before the crash, it says the same of the disk.
        if (i > 0) try ok(ctx, step.args);
        ctx.server.kill();
        try ctx.restartServer();
        var l = try listed(ctx);
        defer l.deinit();
        errdefer std.debug.print("{s}\n", .{l.stdout});
        try testing.expect(l.stdoutContains(step.want));
    }
}

/// Sends every op on principals and keys on `conn`; each must be refused as
/// the admin socket's alone.
fn expectAllRefused(conn: *src.cli_client.Client) !void {
    const sha: [32]u8 = @splat(7);
    const none: access_ops.Grants.Value = .{ .bytes = "", .count = 0 };
    inline for (access_ops.table) |op| {
        errdefer std.debug.print("{s}\n", .{op.name});
        const body: op.request.Value = if (comptime std.mem.eql(u8, op.name, "auth.principal.create"))
            .{ .grants = none }
        else if (comptime std.mem.eql(u8, op.name, "auth.key.create"))
            .{ .sha256 = &sha }
        else if (comptime std.mem.startsWith(u8, op.name, "auth.key."))
            .{ .id = 1 }
        else if (comptime std.mem.eql(u8, op.name, "auth.grant"))
            .{ .role = .admin, .pattern = "*" }
        else if (comptime std.mem.eql(u8, op.name, "auth.ungrant"))
            .{ .pattern = "*" }
        else if (comptime std.mem.eql(u8, op.name, "auth.list"))
            .{ .limit = 10, .principal_cursor = null, .key_cursor = null }
        else if (comptime std.mem.eql(u8, op.name, "auth.deny_key"))
            .{ .key_id = 1, .sha256 = null, .denied = true }
        else
            .{};
        var r = try conn.call(op, "", "ci", body);
        defer r.deinit();
        try testing.expectEqual(proto.StatusCode.unauthorized, r.status);
        try testing.expectEqual(proto.Reason.admin_only, r.reason());
        try testing.expectEqual(proto.Ran.no, r.refused().?.ran);
    }
}

test "e2e/auth: a client port refuses every op on principals and keys, on every shard, and the command sends it none" {
    var ctx = try TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4 } });
    defer ctx.deinit();
    try ok(ctx, &.{ "auth", "principal", "create", "ci" });

    // Enough connections that they don't all land on shard 0.
    for (0..8) |_| {
        var conn = src.cli_client.Client.init(testing.allocator, ctx.endpoint);
        defer conn.deinit();
        try conn.connect();
        try expectAllRefused(&conn);
    }
    var port_buf: [8]u8 = undefined;
    const port = try std.fmt.bufPrint(&port_buf, "{d}", .{ctx.getPort()});
    for ([_][]const []const u8{ &.{ "auth", "list", "--port", port }, &.{ "auth", "key", "create", "ci", "--port", port }, &.{ "auth", "principal", "disable", "ci", "--port", port } }) |args| {
        var r = try ctx.cli.runRaw(args);
        defer r.deinit();
        try testing.expectEqual(@as(u8, 3), r.exit_code);
        try testing.expect(r.stderrContains("nothing was sent"));
        try testing.expectEqualStrings("", r.stdoutTrimmed());
    }
    var l = try listed(ctx);
    defer l.deinit();
    try testing.expect(l.stdoutContains("\tci\tenabled\t0\t0\t\n"));
}

test "e2e/auth: a node with no admin makes one, its key in admin.key for its owner alone, once" {
    var ctx = try TestContext.initWithConfig(testing.allocator, .{ .server = .{ .own_key = true } });
    defer ctx.deinit();
    const path = try std.fs.path.joinZ(testing.allocator, &.{ ctx.getDataDir(), "admin.key" });
    defer testing.allocator.free(path);

    var first: [KEY_LEN]u8 = undefined;
    try readKey(path, &first);
    const st = try stdx.fs.statFile(path, .{});
    try testing.expectEqual(@as(u32, 0o600), @as(u32, @intCast(@backingInt(st.permissions))) & 0o777);
    const id = try std.fmt.parseInt(u64, first["flo_key_".len..][0..16], 16);
    const row = try std.fmt.allocPrint(testing.allocator, "key\t{d}\t", .{id});
    defer testing.allocator.free(row);
    {
        var l = try listed(ctx);
        defer l.deinit();
        errdefer std.debug.print("{s}\n", .{l.stdout});
        try testing.expect(l.stdoutContains(row));
        try testing.expect(l.stdoutContains("\tadmin:*\n"));
    }

    // Taken away as the log says to, it isn't made again.
    stdx.fs.deleteFileAbsolute(path) catch return error.TestUnexpectedResult;
    try ctx.restartServer();
    var l = try listed(ctx);
    defer l.deinit();
    try testing.expectEqual(@as(usize, 1), l.stdoutCount("key\t"));
    try testing.expect(l.stdoutContains(row));
    stdx.time.sleep(500 * std.time.ns_per_ms);
    try testing.expectError(error.FileNotFound, stdx.fs.access(path, .{}));
}

/// The key in `path`, once the node has written it.
fn readKey(path: [:0]const u8, out: *[KEY_LEN]u8) !void {
    const until = stdx.time.monotonicMs() + 10_000;
    while (stdx.time.monotonicMs() < until) : (stdx.time.sleep(20 * std.time.ns_per_ms)) {
        const fd = std.c.open(path, .{ .ACCMODE = .RDONLY });
        if (fd < 0) continue;
        defer _ = std.c.close(fd);
        if (std.c.read(fd, out, out.len) == out.len) return expectKey(out);
    }
    return error.TestNoAdminKey;
}

test "e2e/auth: a key the operator sets is the first admin's, and one that isn't a key stops the start without being shown" {
    var generated = blk: {
        var plain = try TestContext.init(testing.allocator);
        defer plain.deinit();
        break :blk try runs(plain, 0, &.{ "auth", "key", "generate" });
    };
    defer generated.deinit();
    const key = generated.stdoutTrimmed();
    try expectKey(key);

    var ctx = try TestContext.initWithConfig(testing.allocator, .{ .server = .{ .own_key = true }, .env = &.{.{ "FLO_ADMIN_KEY", key }} });
    defer ctx.deinit();
    const row = try std.fmt.allocPrint(testing.allocator, "key\t{d}\t", .{try std.fmt.parseInt(u64, key["flo_key_".len..][0..16], 16)});
    defer testing.allocator.free(row);
    const until = stdx.time.monotonicMs() + 10_000;
    while (true) {
        var l = try listed(ctx);
        defer l.deinit();
        if (l.stdoutContains(row)) break;
        if (stdx.time.monotonicMs() > until) return error.TestNoAdmin;
        stdx.time.sleep(50 * std.time.ns_per_ms);
    }
    const logs = try ctx.readServerLogs();
    defer testing.allocator.free(logs);
    try testing.expect(std.mem.indexOf(u8, logs, key["flo_key_".len..]) == null);

    var env = try stdx.process.currentEnv(testing.allocator);
    defer env.deinit();
    try env.put("FLO_ADMIN_KEY", "not-a-key-at-all");
    var bad = try ctx.cli.runRawIn(&.{ "server", "start", "--port", "0", "--data-dir", "/tmp/flo-e2e-bad-seed" }, &env, null);
    defer bad.deinit();
    try testing.expectEqual(@as(u8, 2), bad.exit_code);
    try testing.expect(bad.stderrContains("FLO_ADMIN_KEY"));
    try testing.expect(!bad.contains("not-a-key-at-all"));
}

extern "c" fn chmod(path: [*:0]const u8, mode: std.c.mode_t) c_int;

/// The admin socket, asked by another user for a ping's answer. Becoming
/// that user takes root: this process's own, or sudo's.
const OtherUser = struct {
    const CLOSED = 10;
    const ANSWERED = 11;

    /// Becomes the user, connects, sends the request; its exit code says what
    /// came back. Any other code, or a signal, is this script failing.
    const SCRIPT =
        \\use IO::Socket::UNIX;
        \\my ($uid, $path, $hex) = @ARGV;
        \\alarm 10; $SIG{PIPE} = "IGNORE";
        \\($<, $>) = ($uid, $uid);
        \\die "still user $</$>, not $uid\n" unless $< == $uid && $> == $uid;
        \\my $s = IO::Socket::UNIX->new(Peer => $path) or die "connect $path: $!\n";
        \\syswrite($s, pack("H*", $hex));
        \\exit(sysread($s, my $b, 1) ? 11 : 10);
    ;

    fn run(argv: []const []const u8, stderr: stdx.process.StdIoBehavior) !stdx.process.Term {
        var child = stdx.process.Child.init(argv, testing.allocator);
        child.stdin_behavior = .Ignore;
        // The runner's own channel to the build.
        child.stdout_behavior = .Ignore;
        child.stderr_behavior = stderr;
        try child.spawn();
        return child.wait();
    }

    /// Whether this process can become another user. Sudo is tried on Linux
    /// alone, where CI gives it without a password: a run on someone's Mac
    /// doesn't reach for it.
    fn possible() bool {
        if (std.c.geteuid() == 0) return true;
        if (@import("builtin").os.tag != .linux) return false;
        const term = run(&.{ "sudo", "-n", "true" }, .Ignore) catch return false;
        return term == .Exited and term.Exited == 0;
    }

    fn ask(uid: std.c.uid_t, path: []const u8) !u8 {
        const ping = proto.RequestHeader.init(.ping, 1);
        const hex = std.fmt.bytesToHex(std.mem.asBytes(&ping)[0..@sizeOf(proto.RequestHeader)].*, .lower);
        var uid_buf: [16]u8 = undefined;
        const uid_arg = try std.fmt.bufPrint(&uid_buf, "{d}", .{uid});
        const argv = [_][]const u8{ "sudo", "-n", "perl", "-e", SCRIPT, uid_arg, path, &hex };
        const me = std.c.geteuid();
        const term = try run(if (me == 0 or me == uid) argv[2..] else &argv, .Inherit);
        if (term != .Exited) return error.TestOtherUserKilled;
        return term.Exited;
    }
};

test "e2e/auth: another user who can reach the admin socket is closed without an answer" {
    // CI counts skips and allows none, so there this fails rather than skips.
    if (!OtherUser.possible()) return error.SkipZigTest;
    var ctx = try TestContext.init(testing.allocator);
    defer ctx.deinit();
    // As on a file system that keeps no modes.
    const path = try testing.allocator.dupeSentinel(u8, ctx.server.admin_socket, 0);
    defer testing.allocator.free(path);
    try testing.expectEqual(@as(c_int, 0), chmod(path, 0o666));

    try testing.expectEqual(@as(u8, OtherUser.ANSWERED), try OtherUser.ask(std.c.geteuid(), path));
    try testing.expectEqual(@as(u8, OtherUser.CLOSED), try OtherUser.ask(65534, path));
    try testing.expect(try ctx.serverLogsContain("closed a connection from user 65534"));
}

/// Runs `args` against the server's client port as a user whose home is
/// `home`, with `api_key` in FLO_API_KEY when there is one.
fn asUser(ctx: *TestContext, code: u8, home: []const u8, api_key: ?[]const u8, args: []const []const u8) !stdx.testing.CommandResult {
    var env = std.process.Environ.Map.init(testing.allocator);
    defer env.deinit();
    try env.put("HOME", home);
    if (api_key) |k| try env.put("FLO_API_KEY", k);
    var port_buf: [8]u8 = undefined;
    var all: [12][]const u8 = undefined;
    @memcpy(all[0..args.len], args);
    all[args.len] = "--port";
    all[args.len + 1] = try std.fmt.bufPrint(&port_buf, "{d}", .{ctx.getPort()});
    var r = try ctx.cli.runRawIn(all[0 .. args.len + 2], &env, null);
    errdefer r.deinit();
    if (r.exit_code != code) std.debug.print("{s} {s}: exit {d}: {s}{s}\n", .{ args[0], args[1], r.exit_code, r.stdout, r.stderr });
    try testing.expectEqual(code, r.exit_code);
    return r;
}

test "e2e/auth: a client without a key is refused, told how to log in, and listed; logged in, it is served and listed no more; a revoked key is refused" {
    var ctx = try TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4, .own_key = true } });
    defer ctx.deinit();
    const home = try std.fs.path.join(testing.allocator, &.{ ctx.getDataDir(), "user" });
    defer testing.allocator.free(home);
    try stdx.fs.makePath(home);
    try ok(ctx, &.{ "auth", "principal", "create", "ci", "writer:*" });
    var made = try runs(ctx, 0, &.{ "auth", "key", "create", "ci" });
    defer made.deinit();
    const key = made.stdoutTrimmed();
    var idb: [24]u8 = undefined;
    const id = try std.fmt.bufPrint(&idb, "{d}", .{try std.fmt.parseInt(u64, key["flo_key_".len..][0..16], 16)});

    for ([_][]const u8{ "a", "b", "c" }) |k| {
        var r = try asUser(ctx, 7, home, null, &.{ "kv", "set", k, "v" });
        defer r.deinit();
        try testing.expect(r.stderrContains("this server needs an API key (CLI: flo auth login --key-file <file>"));
        try testing.expect(r.stderrContains("flo server start --dev"));
        try testing.expect(r.stderrContains("[unauthorized/no_key]"));
    }
    const Row = struct {
        /// The requests counted from this host for `why`.
        fn count(c: *TestContext, why: []const u8) !u64 {
            var l = try runs(c, 0, &.{ "auth", "would-deny", "-o", "raw" });
            defer l.deinit();
            var buf: [64]u8 = undefined;
            const start = try std.fmt.bufPrint(&buf, "127.0.0.1\t{s}\t", .{why});
            var lines = std.mem.tokenizeScalar(u8, l.stdout, '\n');
            while (lines.next()) |line| if (std.mem.startsWith(u8, line, start)) {
                var fields = std.mem.splitScalar(u8, line[start.len..], '\t');
                _ = fields.next();
                return std.fmt.parseInt(u64, fields.next().?, 10);
            };
            return 0;
        }
    };
    const without = try Row.count(ctx, "no_key");
    try testing.expect(without >= 3);

    const file = try std.fs.path.join(testing.allocator, &.{ home, "key" });
    defer testing.allocator.free(file);
    {
        const f = try stdx.fs.createFile(file, .{});
        defer stdx.fs.closeFile(f);
        try stdx.fs.writeAll(f, key);
    }
    var login = try asUser(ctx, 0, home, null, &.{ "auth", "login", "--key-file", file });
    defer login.deinit();
    try testing.expect(std.mem.indexOf(u8, login.stdout, " as ci with key ") != null);
    for ([_][]const u8{ login.stdout, login.stderr }) |said| try testing.expect(std.mem.indexOf(u8, said, "flo_key_") == null);
    for ([_][]const u8{ "a", "b", "c" }) |k| {
        // Nothing was written without a key.
        var none = try asUser(ctx, 1, home, null, &.{ "kv", "get", k });
        none.deinit();
        var r = try asUser(ctx, 0, home, null, &.{ "kv", "set", k, "v" });
        r.deinit();
    }
    try testing.expectEqual(without, try Row.count(ctx, "no_key"));

    try ok(ctx, &.{ "auth", "key", "revoke", id });
    var again = try asUser(ctx, 7, home, null, &.{ "auth", "login", "--key-file", file });
    defer again.deinit();
    try testing.expect(again.stderrContains("isn't accepted by this server"));
    // Trying to log in with it is a use of it too.
    try testing.expectEqual(@as(u64, 1), try Row.count(ctx, "revoked"));
    var refused = try asUser(ctx, 7, home, key, &.{ "kv", "get", "a" });
    defer refused.deinit();
    try testing.expect(refused.stderrContains("isn't accepted by this server"));
    try testing.expect(std.mem.indexOf(u8, refused.stderr, "flo_key_") == null);
    try testing.expectEqual(@as(u64, 2), try Row.count(ctx, "revoked"));
    var typo = try asUser(ctx, 2, home, "flo_key_12", &.{ "kv", "get", "a" });
    defer typo.deinit();
    try testing.expect(typo.stderrContains("nothing was sent"));
    try testing.expect(std.mem.indexOf(u8, typo.stderr, "flo_key_") == null);
}

test "e2e/auth: a key denied on a node is refused on every shard at once and after the server is killed, until that is taken back" {
    var ctx = try TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4, .would_refuse = &.{"denied"} } });
    defer ctx.deinit();
    const home = try std.fs.path.join(testing.allocator, &.{ ctx.getDataDir(), "user" });
    defer testing.allocator.free(home);
    try stdx.fs.makePath(home);
    try ok(ctx, &.{ "auth", "principal", "create", "ci", "writer:*" });
    var made = try runs(ctx, 0, &.{ "auth", "key", "create", "ci" });
    defer made.deinit();
    const key = made.stdoutTrimmed();
    var idb: [24]u8 = undefined;
    const id = try std.fmt.bufPrint(&idb, "{d}", .{try std.fmt.parseInt(u64, key["flo_key_".len..][0..16], 16)});
    const file = try std.fs.path.join(testing.allocator, &.{ home, "key" });
    defer testing.allocator.free(file);
    {
        const f = try stdx.fs.createFile(file, .{});
        defer stdx.fs.closeFile(f);
        try stdx.fs.writeAll(f, key);
    }
    const Login = struct {
        /// Each connection may be another shard's.
        fn expect(c: *TestContext, code: u8, dir: []const u8, with: []const u8) !void {
            for (0..8) |_| {
                var r = try asUser(c, code, dir, null, &.{ "auth", "login", "--key-file", with });
                r.deinit();
            }
        }
    };
    try Login.expect(ctx, 0, home, file);

    const row = try std.fmt.allocPrint(testing.allocator, "{s}\tci\tlive\tsaved\n", .{id});
    defer testing.allocator.free(row);
    var denied = try runs(ctx, 0, &.{ "server", "deny-key", id, "-o", "raw" });
    defer denied.deinit();
    try testing.expectEqualStrings(row, denied.stdout);
    try Login.expect(ctx, 7, home, file);

    ctx.server.kill();
    try ctx.restartServer();
    try Login.expect(ctx, 7, home, file);
    var after = try runs(ctx, 0, &.{ "server", "deny-key", "-o", "raw" });
    defer after.deinit();
    try testing.expectEqualStrings(row, after.stdout);

    var undone = try runs(ctx, 0, &.{ "server", "deny-key", "--key-file", file, "--undo", "-o", "json" });
    defer undone.deinit();
    try testing.expectEqualStrings("{\"keys\":[],\"undone\":\"live\"}\n", undone.stdout);
    try testing.expect(undone.stderrContains("accepts it again"));
    try Login.expect(ctx, 0, home, file);

    var none = try runs(ctx, 2, &.{ "server", "deny-key", "--undo" });
    none.deinit();
    const logs = try ctx.readServerLogs();
    defer testing.allocator.free(logs);
    try testing.expect(std.mem.indexOf(u8, logs, key["flo_key_".len..]) == null);
}

test "e2e/auth: the first admin's key, denied, stays refused after a restart that still names it, and the admin socket works" {
    var generated = blk: {
        var plain = try TestContext.init(testing.allocator);
        defer plain.deinit();
        break :blk try runs(plain, 0, &.{ "auth", "key", "generate" });
    };
    defer generated.deinit();
    const key = generated.stdoutTrimmed();
    var ctx = try TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4, .own_key = true }, .env = &.{.{ "FLO_ADMIN_KEY", key }} });
    defer ctx.deinit();
    const home = try std.fs.path.join(testing.allocator, &.{ ctx.getDataDir(), "user" });
    defer testing.allocator.free(home);
    try stdx.fs.makePath(home);
    const file = try std.fs.path.join(testing.allocator, &.{ home, "key" });
    defer testing.allocator.free(file);
    {
        const f = try stdx.fs.createFile(file, .{});
        defer stdx.fs.closeFile(f);
        try stdx.fs.writeAll(f, key);
    }
    var idb: [24]u8 = undefined;
    const id = try std.fmt.bufPrint(&idb, "{d}", .{try std.fmt.parseInt(u64, key["flo_key_".len..][0..16], 16)});
    const row = try std.fmt.allocPrint(testing.allocator, "key\t{s}\t", .{id});
    defer testing.allocator.free(row);
    try expectListed(ctx, row);
    var denied = try runs(ctx, 0, &.{ "server", "deny-key", id });
    denied.deinit();
    for (0..2) |i| {
        if (i > 0) try ctx.restartServer();
        try expectListed(ctx, row);
        // Each connection may be another shard's.
        for (0..8) |_| {
            var r = try asUser(ctx, 7, home, null, &.{ "auth", "login", "--key-file", file });
            r.deinit();
        }
    }
}

/// `flo auth list`, over the admin socket, shows `row` within 10 s.
fn expectListed(ctx: *TestContext, row: []const u8) !void {
    const until = stdx.time.monotonicMs() + 10_000;
    while (true) {
        var l = try listed(ctx);
        defer l.deinit();
        if (l.stdoutContains(row)) return;
        if (stdx.time.monotonicMs() > until) return error.TestNoAdmin;
        stdx.time.sleep(50 * std.time.ns_per_ms);
    }
}

/// The line or lines `flo namespace info` says of who made `name`, and the
/// same in JSON.
fn expectMadeBy(ctx: *TestContext, name: []const u8, line: ?[]const u8, json: []const u8) !void {
    var said = try runs(ctx, 0, &.{ "namespace", "info", name });
    defer said.deinit();
    errdefer std.debug.print("{s}\n", .{said.stdout});
    if (line) |l| {
        try testing.expect(said.stdoutContains(l));
    } else try testing.expect(!said.stdoutContains("Created by"));
    var j = try runs(ctx, 0, &.{ "namespace", "info", name, "-o", "json" });
    defer j.deinit();
    errdefer std.debug.print("{s}\n", .{j.stdout});
    try testing.expect(j.stdoutContains(json));
}

test "e2e/auth: a namespace says who made it, over four shards and a restart: the admin socket, a client with a key, or one without; default was made by nobody" {
    // With --dev, as a client without a key makes one only there.
    var ctx = try TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4, .dev = true } });
    defer ctx.deinit();
    const home = try std.fs.path.join(testing.allocator, &.{ ctx.getDataDir(), "user" });
    defer testing.allocator.free(home);
    try stdx.fs.makePath(home);
    var p = try runs(ctx, 0, &.{ "auth", "principal", "create", "ci", "writer:*", "-o", "raw" });
    defer p.deinit();
    const id = try std.fmt.parseInt(u64, p.stdoutTrimmed(), 10);
    var made = try runs(ctx, 0, &.{ "auth", "key", "create", "ci" });
    defer made.deinit();

    try ok(ctx, &.{ "namespace", "create", "by-admin" });
    // Several each, so their connections land on several shards.
    const N = 6;
    var nb: [32]u8 = undefined;
    for (0..N) |i| for ([_]?[]const u8{ made.stdoutTrimmed(), null }) |key| {
        const name = try std.fmt.bufPrint(&nb, "{s}-{d}", .{ if (key != null) "keyed" else "keyless", i });
        var r = try asUser(ctx, 0, home, key, &.{ "kv", "set", "k", "v", "-n", name });
        r.deinit();
    };
    var lb: [64]u8 = undefined;
    const line = try std.fmt.bufPrint(&lb, "Created by: principal {d}\n", .{id});
    var jb: [64]u8 = undefined;
    const json = try std.fmt.bufPrint(&jb, "\"creator\":\"principal\",\"principal_id\":{d},", .{id});
    for (0..2) |round| {
        if (round == 1) try ctx.restartServer();
        try expectMadeBy(ctx, "by-admin", "Created by: admin\n", "\"creator\":\"admin\",\"principal_id\":null,");
        try expectMadeBy(ctx, "default", null, "\"creator\":null,\"principal_id\":null,");
        for (0..N) |i| {
            try expectMadeBy(ctx, try std.fmt.bufPrint(&nb, "keyed-{d}", .{i}), line, json);
            try expectMadeBy(ctx, try std.fmt.bufPrint(&nb, "keyless-{d}", .{i}), "Created by: a client without a valid key\n", "\"creator\":\"unnamed\",\"principal_id\":null,");
        }
    }
}

test "e2e/auth: a client's key makes 32 namespaces over four shards, and no more after a restart; its writes to ones that exist go on" {
    var ctx = try TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4 } });
    defer ctx.deinit();
    const home = try std.fs.path.join(testing.allocator, &.{ ctx.getDataDir(), "user" });
    defer testing.allocator.free(home);
    try stdx.fs.makePath(home);
    try ok(ctx, &.{ "auth", "principal", "create", "ci", "writer:*" });
    var made = try runs(ctx, 0, &.{ "auth", "key", "create", "ci" });
    defer made.deinit();
    const key = made.stdoutTrimmed();
    var nb: [32]u8 = undefined;
    for (0..32) |i| {
        var r = try asUser(ctx, 0, home, key, &.{ "kv", "set", "k", "v", "-n", try std.fmt.bufPrint(&nb, "mine-{d}", .{i}) });
        r.deinit();
    }
    for (0..2) |round| {
        if (round == 1) try ctx.restartServer();
        var refused = try asUser(ctx, 3, home, key, &.{ "kv", "set", "k", "v", "-n", "one-more" });
        defer refused.deinit();
        try testing.expect(std.mem.indexOf(u8, refused.stderr, "namespace limit reached: this client may create 32") != null);
        var again = try asUser(ctx, 0, home, key, &.{ "kv", "set", "k", "v2", "-n", "mine-7" });
        again.deinit();
        var list = try runs(ctx, 0, &.{ "auth", "list", "-o", "json" });
        defer list.deinit();
        try testing.expect(std.mem.indexOf(u8, list.stdout, "\"live_keys\":1,\"namespaces\":32,") != null);
    }
}
