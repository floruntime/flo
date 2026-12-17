//! A server that runs alone writes a snapshot of each shard's state at its
//! bars when `[storage] snapshots` is "write" or "on", and serves through it.
//! Under "on" it also starts from the newest one and replays the log after
//! it; otherwise a restart replays the whole log.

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

/// Sets one key over and over until a snapshot's root is written, and says
/// at which entry. A bar comes every 64 MiB of log: the log grows and the
/// state doesn't. 120 KiB each and no larger: Linux takes no argument past
/// 128 KiB.
fn writeToRoot(server: *ServerProcess, cli: *stdx.testing.CliRunner) !i64 {
    const value = try testing.allocator.alloc(u8, 120 << 10);
    defer testing.allocator.free(value);
    @memset(value, 'p');
    var calls: u32 = 0;
    while (calls < 800) : (calls += 1) {
        var res = try cli.run(&.{ "kv", "set", "big", value });
        defer res.deinit();
        // Taken, not refused: its version is the count of sets so far.
        var want: [32]u8 = undefined;
        try testing.expectEqualStrings(try std.fmt.bufPrint(&want, "version: {d}", .{calls + 1}), std.mem.trim(u8, res.stdout, &std.ascii.whitespace));
        if (calls < 540) continue;
        const at = (try snapshotsField(server, "last_root")).?;
        if (at > 0) return at;
    }
    server.dumpLogTail();
    return error.NoSnapshot;
}

/// How shard 0 says in /status it started.
const StartSaid = struct {
    from: []const u8,
    index: i64,
    entries_after: i64,
    no_good: i64,
    /// Why the newest one passed over was; empty for none.
    why: []const u8,
};

fn startSaid(a: std.mem.Allocator, server: *ServerProcess) !StartSaid {
    const parsed = try status(server);
    defer parsed.deinit();
    const shard = parsed.value.object.get("shards").?.array.items[0].object;
    const s = shard.get("snapshots").?.object.get("start").?.object;
    const bad = s.get("no_good").?.array.items;
    return .{
        .from = try a.dupe(u8, s.get("from").?.string),
        .index = s.get("index").?.integer,
        .entries_after = s.get("entries_after").?.integer,
        .no_good = s.get("no_good_total").?.integer,
        .why = if (bad.len > 0) try a.dupe(u8, bad[0].object.get("reason").?.string) else "",
    };
}

/// What a command prints, checked to be an answer by the caller.
fn printed(a: std.mem.Allocator, server: *ServerProcess, args: []const []const u8) ![]const u8 {
    var ep: [32]u8 = undefined;
    const cli = try stdx.testing.CliRunner.init(testing.allocator, server.flo_binary, try std.fmt.bufPrint(&ep, "127.0.0.1:{d}", .{server.port}));
    defer cli.deinit();
    var res = try cli.run(args);
    defer res.deinit();
    return a.dupe(u8, std.mem.trim(u8, res.stdout, &std.ascii.whitespace));
}

/// `said` whatever tier a stream's record was read from.
fn anyTier(a: std.mem.Allocator, said: []const u8) ![]const u8 {
    return std.mem.replaceOwned(u8, a, said, " [disk]: ", " [hot]: ");
}

fn mode(path: []const u8) !u32 {
    var buf: [std.fs.max_path_bytes:0]u8 = undefined;
    const z = try std.fmt.bufPrintSentinel(&buf, "{s}", .{path}, 0);
    const meta = (try stdx.fs.lstatMeta(z)) orelse return error.FileNotFound;
    return meta.mode & 0o777;
}

test "e2e/snapshots: a lone server with snapshots on writes a root at a bar, owner-only, serves before and after it, and restarts to the same data" {
    const allocator = testing.allocator;
    const server = try ServerProcess.initWithConfig(allocator, .{ .shards = 1, .metrics_enabled = true, .snapshots = .write });
    defer server.deinit();
    try server.start();
    var ep: [32]u8 = undefined;
    const cli = try stdx.testing.CliRunner.init(allocator, server.flo_binary, try std.fmt.bufPrint(&ep, "127.0.0.1:{d}", .{server.port}));
    defer cli.deinit();

    // The CLI exits 0 on a refusal too: each write is read back exactly.
    var put = try cli.run(&.{ "kv", "set", "before", "kept-4c1e" });
    put.deinit();
    try testing.expectEqual(@as(?i64, 0), try snapshotsField(server, "last_root"));

    const root_at = try writeToRoot(server, cli);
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
    const again = try ServerProcess.initWithConfig(allocator, .{ .shards = 1, .metrics_enabled = true, .snapshots = .write, .data_dir_of = server.data_dir });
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
    const server = try ServerProcess.initWithConfig(allocator, .{ .shards = 1, .cluster_enabled = true, .snapshots = .write });
    defer server.deinit();
    try testing.expectError(error.ServerNotReady, server.startWithTimeout(3000));
    try testing.expect(try server.logsContain("is for a server that runs alone"));
}

test "e2e/snapshots: killed and started again, a server comes up from its snapshot and the log after it with every acked write, and says so; with the snapshot damaged it replays the whole log to the same data, and says why" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // Acked means on disk, so the kill loses none.
    const server = try ServerProcess.initWithConfig(testing.allocator, .{ .shards = 1, .metrics_enabled = true, .snapshots = .on, .durability = .sync });
    defer server.deinit();
    try server.start();
    var ep: [32]u8 = undefined;
    const cli = try stdx.testing.CliRunner.init(testing.allocator, server.flo_binary, try std.fmt.bufPrint(&ep, "127.0.0.1:{d}", .{server.port}));
    defer cli.deinit();
    // Nothing to start from yet.
    const first = try startSaid(a, server);
    try testing.expectEqualStrings("whole_log", first.from);
    try testing.expectEqual(@as(i64, 0), first.index);

    // Below the snapshot: a key, a stream record, and a run and its history.
    const yaml = try std.fmt.allocPrint(a, "{s}/../snap-wf.yaml", .{server.data_dir});
    {
        const f = try stdx.fs.createFile(yaml, .{});
        defer stdx.fs.closeFile(f);
        try stdx.fs.writeAll(f,
            \\kind: Workflow
            \\name: snap-wf
            \\version: "1.0.0"
            \\start:
            \\  wait_for_signal:
            \\    type: proceed
            \\    timeout_ms: 300000
            \\  transitions:
            \\    success: flo.Completed
            \\    timeout: flo.Failed
            \\
        );
    }
    for ([_][]const []const u8{
        &.{ "kv", "set", "before", "kept-4c1e" },
        &.{ "stream", "append", "early", "record-77ab" },
        &.{ "workflow", "create", "-f", yaml },
        &.{ "workflow", "start", "snap-wf", "{\"n\":1}", "--run-id", "snap-run" },
        &.{ "workflow", "cancel", "snap-run", "--reason", "reason-31fd" },
    }) |args| {
        var res = try cli.run(args);
        res.deinit();
    }
    const root_at = try writeToRoot(server, cli);
    // Above it, one of them more than 64 KiB.
    const large = try a.alloc(u8, 100 << 10);
    @memset(large, 'q');
    for ([_][]const []const u8{ &.{ "kv", "set", "after", "kept-9d02" }, &.{ "kv", "set", "large", large } }) |args| {
        var res = try cli.run(args);
        res.deinit();
    }

    const asks = [_]struct { args: []const []const u8, holds: []const u8 }{
        .{ .args = &.{ "kv", "get", "before" }, .holds = "kept-4c1e" },
        .{ .args = &.{ "kv", "get", "after" }, .holds = "kept-9d02" },
        .{ .args = &.{ "kv", "get", "large" }, .holds = large },
        .{ .args = &.{ "stream", "read", "early", "--start", "0-0" }, .holds = "record-77ab" },
        .{ .args = &.{ "workflow", "history", "snap-run", "-o", "json" }, .holds = "reason-31fd" },
    };
    var said: [asks.len][]const u8 = undefined;
    for (asks, &said) |ask, *s| {
        s.* = try printed(a, server, ask.args);
        try testing.expect(std.mem.indexOf(u8, s.*, ask.holds) != null);
    }

    server.kill();
    const again = try ServerProcess.initWithConfig(testing.allocator, .{ .shards = 1, .metrics_enabled = true, .snapshots = .on, .durability = .sync, .data_dir_of = server.data_dir });
    defer again.deinit();
    try again.start();
    const from = try startSaid(a, again);
    try testing.expectEqualStrings("snapshot", from.from);
    try testing.expectEqual(root_at, from.index);
    try testing.expect(from.entries_after >= 2);
    try testing.expectEqual(@as(i64, 0), from.no_good);
    try testing.expect(try again.logsContain(try std.fmt.allocPrint(a, "started from the snapshot at {d}, with {d} entries after it", .{ root_at, from.entries_after })));
    for (asks, said) |ask, want| try testing.expectEqualStrings(want, try anyTier(a, try printed(a, again, ask.args)));
    // Covered by the snapshot, so read back from the log on disk.
    try testing.expect(std.mem.indexOf(u8, try printed(a, again, asks[3].args), "[disk]: record-77ab") != null);
    _ = try printed(a, again, &.{ "kv", "set", "later", "kept-e610" });

    // The one snapshot damaged: the whole log, and the same answers.
    again.kill();
    const piece = try std.fmt.allocPrint(a, "{s}/00000/snapshots/{d:0>20}/0000000000.piece", .{ server.data_dir, @as(u64, @intCast(root_at)) });
    const bytes = try stdx.fs.readFileAlloc(a, piece, 64 << 20);
    bytes[bytes.len - 1] ^= 1;
    {
        // In place: the file keeps its owner and mode.
        const f = try stdx.fs.createFile(piece, .{});
        defer stdx.fs.closeFile(f);
        try stdx.fs.writeAll(f, bytes);
    }
    const third = try ServerProcess.initWithConfig(testing.allocator, .{ .shards = 1, .metrics_enabled = true, .snapshots = .on, .durability = .sync, .data_dir_of = server.data_dir });
    defer third.deinit();
    try third.start();
    const whole = try startSaid(a, third);
    try testing.expectEqualStrings("whole_log_no_good", whole.from);
    try testing.expectEqual(@as(i64, 0), whole.index);
    try testing.expectEqual(@as(i64, 1), whole.no_good);
    try testing.expectEqualStrings("piece_corrupt", whole.why);
    try testing.expect(try third.logsContain(try std.fmt.allocPrint(a, "the snapshot at {d} can't be started from", .{root_at})));
    for (asks, said) |ask, want| try testing.expectEqualStrings(want, try anyTier(a, try printed(a, third, ask.args)));
    try testing.expectEqualStrings("kept-e610", try printed(a, third, &.{ "kv", "get", "later" }));
}
