//! A server that runs alone writes a snapshot of each shard's state at its
//! bars when `[storage] snapshots = "write"`, and serves through it. Nothing
//! reads one yet: a restart replays the log, whatever the snapshot holds.

const std = @import("std");
const testing = std.testing;
const stdx = @import("stdx");
const src = @import("src");
const snapshot = src.storage.snapshot;
const ServerProcess = stdx.testing.ServerProcess;

fn status(server: *ServerProcess) !std.json.Parsed(std.json.Value) {
    const http = try stdx.testing.HttpRunner.init(testing.allocator, "127.0.0.1", server.metrics_port);
    defer http.deinit();
    var resp = try http.get("/status");
    defer resp.deinit();
    try testing.expectEqual(@as(u16, 200), resp.status);
    return std.json.parseFromSlice(std.json.Value, testing.allocator, resp.body, .{});
}

/// A number under shard 0's `snapshots` in /status; null when the shard
/// reports none.
fn snapshotsField(server: *ServerProcess, name: []const u8) !?i64 {
    const parsed = try status(server);
    defer parsed.deinit();
    const shard = parsed.value.object.get("shards").?.array.items[0].object;
    const s = shard.get("snapshots") orelse return null;
    return s.object.get(name).?.integer;
}

fn mode(path: []const u8) !u32 {
    var buf: [std.fs.max_path_bytes:0]u8 = undefined;
    const z = try std.fmt.bufPrintSentinel(&buf, "{s}", .{path}, 0);
    const meta = (try stdx.fs.lstatMeta(z)) orelse return error.FileNotFound;
    return meta.mode & 0o777;
}

test "e2e/snapshots: a lone server with snapshots on writes a root at a bar, owner-only, serves before and after it, and restarts to the same data" {
    const allocator = testing.allocator;
    const server = try ServerProcess.initWithConfig(allocator, .{ .shards = 1, .metrics_enabled = true, .snapshots = true });
    defer server.deinit();
    try server.start();
    var ep: [32]u8 = undefined;
    const cli = try stdx.testing.CliRunner.init(allocator, server.flo_binary, try std.fmt.bufPrint(&ep, "127.0.0.1:{d}", .{server.port}));
    defer cli.deinit();

    // The CLI exits 0 on a refusal too: each write is read back exactly.
    var put = try cli.run(&.{ "kv", "set", "before", "kept-4c1e" });
    put.deinit();
    try testing.expectEqual(@as(?i64, 0), try snapshotsField(server, "last_root"));

    // A bar comes every 64 MiB of log: one key set to 120 KiB, over and
    // over, so the log grows and the state doesn't. No larger: Linux takes
    // no argument past 128 KiB.
    const value = try allocator.alloc(u8, 120 << 10);
    defer allocator.free(value);
    @memset(value, 'p');
    var root_at: i64 = 0;
    var calls: u32 = 0;
    while (root_at == 0) : (calls += 1) {
        if (calls == 800) {
            server.dumpLogTail();
            return error.NoSnapshot;
        }
        var res = try cli.run(&.{ "kv", "set", "big", value });
        defer res.deinit();
        // Taken, not refused: its version is the count of sets so far.
        var want: [32]u8 = undefined;
        try testing.expectEqualStrings(try std.fmt.bufPrint(&want, "version: {d}", .{calls + 1}), std.mem.trim(u8, res.stdout, &std.ascii.whitespace));
        if (calls >= 540) root_at = (try snapshotsField(server, "last_root")).?;
    }
    try testing.expectEqual(@as(?i64, 1), try snapshotsField(server, "written"));
    try testing.expectEqual(@as(?i64, 0), try snapshotsField(server, "failed"));
    try testing.expectEqual(@as(?i64, 0), try snapshotsField(server, "abandoned"));
    {
        const parsed = try status(server);
        defer parsed.deinit();
        const shard = parsed.value.object.get("shards").?.array.items[0].object;
        try testing.expectEqual(root_at, shard.get("bars").?.object.get("last").?.integer);
    }

    // On disk: the root for that bar, readable as one, naming this shard;
    // directories and files closed to everyone but the owner.
    const dir = try std.fmt.allocPrint(allocator, "{s}/00000/snapshots/{d:0>20}", .{ server.data_dir, @as(u64, @intCast(root_at)) });
    defer allocator.free(dir);
    const root_path = try std.fmt.allocPrint(allocator, "{s}/root", .{dir});
    defer allocator.free(root_path);
    const snaps = try std.fmt.allocPrint(allocator, "{s}/00000/snapshots", .{server.data_dir});
    defer allocator.free(snaps);
    try testing.expectEqual(@as(u32, 0o700), try mode(snaps));
    try testing.expectEqual(@as(u32, 0o700), try mode(dir));
    try testing.expectEqual(@as(u32, 0o600), try mode(root_path));
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const root = try snapshot.decodeRoot(arena.allocator(), try stdx.fs.readFileAlloc(arena.allocator(), root_path, 1 << 20));
    try testing.expectEqual(@as(u64, @intCast(root_at)), root.s);
    try testing.expectEqual(@as(u16, 0), root.shard_id);
    try testing.expectEqual(src.node.data_format.CURRENT, root.format);
    try testing.expect(root.families.len > 0);
    try testing.expect(root.pieces.len > 0);
    for (root.pieces, 0..) |_, n| {
        const piece = try std.fmt.allocPrint(allocator, "{s}/{d:0>10}.piece", .{ dir, n });
        defer allocator.free(piece);
        try testing.expectEqual(@as(u32, 0o600), try mode(piece));
    }

    // Served through it.
    var set = try cli.run(&.{ "kv", "set", "after", "kept-9d02" });
    set.deinit();
    for ([_][2][]const u8{ .{ "before", "kept-4c1e" }, .{ "after", "kept-9d02" } }) |kv| {
        var got = try cli.run(&.{ "kv", "get", kv[0] });
        defer got.deinit();
        try testing.expectEqualStrings(kv[1], std.mem.trim(u8, got.stdout, &std.ascii.whitespace));
    }

    // A restart on the same data, snapshots and all: the same answers.
    server.stop();
    const again = try ServerProcess.initWithConfig(allocator, .{ .shards = 1, .metrics_enabled = true, .snapshots = true, .data_dir_of = server.data_dir });
    defer again.deinit();
    try again.start();
    const cli2 = try stdx.testing.CliRunner.init(allocator, again.flo_binary, try std.fmt.bufPrint(&ep, "127.0.0.1:{d}", .{again.port}));
    defer cli2.deinit();
    for ([_][2][]const u8{ .{ "before", "kept-4c1e" }, .{ "after", "kept-9d02" } }) |kv| {
        var got = try cli2.run(&.{ "kv", "get", kv[0] });
        defer got.deinit();
        try testing.expectEqualStrings(kv[1], std.mem.trim(u8, got.stdout, &std.ascii.whitespace));
    }
    try testing.expectEqual(@as(u32, 0o600), try mode(root_path));
}

test "e2e/snapshots: with snapshots off a server reports none and makes no snapshots directory" {
    const allocator = testing.allocator;
    const server = try ServerProcess.initWithConfig(allocator, .{ .shards = 1, .metrics_enabled = true });
    defer server.deinit();
    try server.start();
    try testing.expectEqual(@as(?i64, null), try snapshotsField(server, "last_root"));
    const snaps = try std.fmt.allocPrint(allocator, "{s}/00000/snapshots", .{server.data_dir});
    defer allocator.free(snaps);
    try testing.expectError(error.FileNotFound, mode(snaps));
}

test "e2e/snapshots: a cluster member told to write snapshots refuses to start, and says why" {
    const allocator = testing.allocator;
    const server = try ServerProcess.initWithConfig(allocator, .{ .shards = 1, .cluster_enabled = true, .snapshots = true });
    defer server.deinit();
    try testing.expectError(error.ServerNotReady, server.startWithTimeout(3000));
    try testing.expect(try server.logsContain("is for a server that runs alone"));
}
