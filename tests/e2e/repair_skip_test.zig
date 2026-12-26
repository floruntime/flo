//! A shard halted at an entry is repaired offline on a stopped single node:
//! `flo server repair skip` appends a skip of that entry, and the shard
//! comes up past it. The write never runs, on this build or a later one
//! that could apply it. The halting entry comes from a test fault, so these
//! run on the flo-faults e2e binary (`.faults = true`).

const std = @import("std");
const testing = std.testing;
const stdx = @import("stdx");
const keyed = @import("helpers/keyed.zig");
const test_faults = @import("src").node.test_faults;
const CliRunner = stdx.testing.CliRunner;

const Halted = struct { shard: usize, index: i64 };

/// The one halted shard in a node's `/status`, or null when none is.
fn haltedShard(port: u16) !?Halted {
    const http = try stdx.testing.HttpRunner.init(testing.allocator, "127.0.0.1", port);
    defer http.deinit();
    var resp = try http.get("/status");
    defer resp.deinit();
    try testing.expectEqual(@as(u16, 200), resp.status);
    const parsed = try std.json.parseFromSlice(std.json.Value, testing.allocator, resp.body, .{});
    defer parsed.deinit();
    var found: ?Halted = null;
    for (parsed.value.object.get("shards").?.array.items, 0..) |s, i| {
        if (!std.mem.eql(u8, s.object.get("state").?.string, "halted")) continue;
        if (found != null) return error.MoreThanOneShardHalted;
        found = .{ .shard = i, .index = s.object.get("halt_index").?.integer };
    }
    return found;
}

/// A read of a key that isn't there: exit 1, named not found.
fn expectNotFound(ctx: *stdx.testing.TestContext, key: []const u8) !void {
    var r = try ctx.execResult(&.{ "kv", "get", key });
    defer r.deinit();
    try testing.expectEqual(@as(u8, 1), r.exit_code);
    try testing.expect(std.mem.endsWith(u8, std.mem.trimEnd(u8, r.stderr, "\n"), "[not_found/not_found]"));
}

/// A lone node of two shards, halted by a kv set of the halt key; its
/// shard and index.
fn haltOne(ctx: *stdx.testing.TestContext) !Halted {
    try ctx.exec(&.{ "kv", "set", "before", "kept" });
    {
        var r = try ctx.execResult(&.{ "kv", "set", test_faults.HALT_KEY, "x" });
        defer r.deinit();
    }
    return (try haltedShard(ctx.server.metrics_port)) orelse error.NoShardHalted;
}

fn repairSkip(ctx: *stdx.testing.TestContext, h: Halted, yes: bool) !stdx.testing.CommandResult {
    var shard_buf: [8]u8 = undefined;
    const shard = try std.fmt.bufPrint(&shard_buf, "{d}", .{h.shard});
    return repairSkipArgs(ctx, h.index, &.{ "--shard", shard }, yes);
}

fn repairSkipArgs(ctx: *stdx.testing.TestContext, index: i64, shard_args: []const []const u8, yes: bool) !stdx.testing.CommandResult {
    const offline = try CliRunner.init(testing.allocator, ctx.server.flo_binary, "127.0.0.1:1");
    defer offline.deinit();
    var index_buf: [24]u8 = undefined;
    var args: [16][]const u8 = undefined;
    var n: usize = 0;
    for ([_][]const u8{ "server", "repair", "skip", "--config", ctx.server.config_file, "--data-dir", ctx.server.getDataDir() }) |a| {
        args[n] = a;
        n += 1;
    }
    for (shard_args) |a| {
        args[n] = a;
        n += 1;
    }
    for ([_][]const u8{ "--index", try std.fmt.bufPrint(&index_buf, "{d}", .{index}), "--reason", "e2e" }) |a| {
        args[n] = a;
        n += 1;
    }
    if (yes) {
        args[n] = "--yes";
        n += 1;
    }
    return offline.runRaw(args[0..n]);
}

/// Restart as a build with the faults off, which applies the halting entry.
fn startFaultsOff(ctx: *stdx.testing.TestContext) !void {
    ctx.server.extra_env = &.{.{ test_faults.OFF_ENV, "1" }};
    try ctx.restartServer();
}

test "e2e/repair: a halted shard repaired offline comes up past the entry, which never runs" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .shards = 2, .durability = .sync, .metrics_enabled = true, .faults = true },
    });
    defer ctx.deinit();
    const h = try haltOne(ctx);
    ctx.server.stop();

    // Without --yes it names the entry and changes nothing.
    {
        var dry = try repairSkip(ctx, h, false);
        defer dry.deinit();
        try testing.expect(dry.stdoutContains("kv_put"));
        try testing.expect(dry.stdoutContains("Run again with --yes"));
    }
    try ctx.restartServer();
    try testing.expectEqual(h.index, ((try haltedShard(ctx.server.metrics_port)) orelse return error.NotHalted).index);
    ctx.server.stop();

    {
        var done = try repairSkip(ctx, h, true);
        defer done.deinit();
        try testing.expect(done.stdoutContains("is skipped"));
    }
    // Twice: the repair holds across restarts.
    for (0..2) |_| {
        try ctx.restartServer();
        try testing.expect((try haltedShard(ctx.server.metrics_port)) == null);
        try expectNotFound(ctx, test_faults.HALT_KEY);
        try testing.expectEqualStrings("kept", try ctx.execCapture(&.{ "kv", "get", "before" }));
    }
    // Writes are taken again, on the repaired shard too.
    try ctx.exec(&.{ "kv", "set", "after", "taken" });
    try testing.expectEqualStrings("taken", try ctx.execCapture(&.{ "kv", "get", "after" }));
}

test "e2e/repair: a later build that could apply a skipped entry still skips it" {
    // Without the repair, a build with the fault off applies the write.
    {
        var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
            .server = .{ .shards = 2, .durability = .sync, .metrics_enabled = true, .faults = true },
        });
        defer ctx.deinit();
        _ = try haltOne(ctx);
        try startFaultsOff(ctx);
        try testing.expect((try haltedShard(ctx.server.metrics_port)) == null);
        try testing.expectEqualStrings("x", try ctx.execCapture(&.{ "kv", "get", test_faults.HALT_KEY }));
    }
    // With it, that build passes over the entry.
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .shards = 2, .durability = .sync, .metrics_enabled = true, .faults = true },
    });
    defer ctx.deinit();
    const h = try haltOne(ctx);
    ctx.server.stop();
    {
        var done = try repairSkip(ctx, h, true);
        defer done.deinit();
        try testing.expect(done.stdoutContains("is skipped"));
    }
    try startFaultsOff(ctx);
    try testing.expect((try haltedShard(ctx.server.metrics_port)) == null);
    try expectNotFound(ctx, test_faults.HALT_KEY);
    try testing.expect(!try ctx.server.logsContain("applied on this node, but the repair"));
}

test "e2e/repair: a running server's data directory is refused" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .shards = 2, .durability = .sync, .metrics_enabled = true, .faults = true },
    });
    defer ctx.deinit();
    const h = try haltOne(ctx);
    var refused = try repairSkip(ctx, h, true);
    defer refused.deinit();
    try testing.expect(refused.contains("in use by a running flo server"));
    try testing.expect(!refused.stdoutContains("is skipped"));
    try testing.expectEqual(h.index, ((try haltedShard(ctx.server.metrics_port)) orelse return error.NotHalted).index);
}

test "e2e/repair: only the entry a shard is halted at is skipped; an acked write is refused" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .shards = 1, .durability = .sync, .metrics_enabled = true, .faults = true },
    });
    defer ctx.deinit();
    try ctx.exec(&.{ "kv", "set", "acked", "yes" });
    ctx.server.stop();
    {
        var no_shard = try repairSkipArgs(ctx, 2, &.{}, true);
        defer no_shard.deinit();
        try testing.expect(no_shard.exit_code != 0);
        try testing.expect(no_shard.contains("--shard is required"));
    }
    // Every entry the log holds, the noop and config among them: none is
    // halted at, so none is skipped.
    var held: usize = 0;
    var index: i64 = 1;
    while (index <= 16) : (index += 1) {
        var r = try repairSkipArgs(ctx, index, &.{ "--shard", "0" }, true);
        defer r.deinit();
        try testing.expect(r.exit_code != 0);
        try testing.expect(!r.stdoutContains("is skipped"));
        if (r.contains("doesn't hold entry")) continue;
        held += 1;
        try testing.expect(r.contains("is not halted at entry") or r.contains("never skipped"));
    }
    try testing.expect(held >= 2);
    try ctx.restartServer();
    try testing.expectEqualStrings("yes", try ctx.execCapture(&.{ "kv", "get", "acked" }));
}

const Why = struct { h: Halted, committed: i64, seq: i64, reason_buf: [512]u8 = undefined, reason_len: usize = 0 };

/// Polls `/status` until its one shard is halted past entry `after`: where,
/// the last entry committed, the message it names (0: none), and why.
fn waitHaltedPast(ctx: *stdx.testing.TestContext, after: i64) !Why {
    const http = try stdx.testing.HttpRunner.init(testing.allocator, "127.0.0.1", ctx.server.metrics_port);
    defer http.deinit();
    for (0..100) |_| {
        var resp = try http.get("/status");
        defer resp.deinit();
        const parsed = try std.json.parseFromSlice(std.json.Value, testing.allocator, resp.body, .{});
        defer parsed.deinit();
        const s = parsed.value.object.get("shards").?.array.items[0].object;
        if (std.mem.eql(u8, s.get("state").?.string, "halted") and s.get("halt_index").?.integer > after) {
            var w: Why = .{ .h = .{ .shard = 0, .index = s.get("halt_index").?.integer }, .committed = s.get("commit_index").?.integer, .seq = 0 };
            if (s.get("halt_message")) |m| w.seq = m.object.get("seq").?.integer;
            const reason = s.get("reason").?.string;
            w.reason_len = @min(reason.len, w.reason_buf.len);
            @memcpy(w.reason_buf[0..w.reason_len], reason[0..w.reason_len]);
            return w;
        }
        stdx.time.sleep(100 * std.time.ns_per_ms);
    }
    return error.NoShardHalted;
}

fn createWorkflow(ctx: *stdx.testing.TestContext, name: []const u8, run: []const u8) !void {
    var buf: [512]u8 = undefined;
    const path = try stdx.testing.writeTempYaml(testing.allocator, try std.fmt.bufPrint(&buf, "kind: Workflow\nname: {s}\nversion: 1.0.0\nstart:\n  run: \"{s}\"\n  transitions:\n    success: flo.Completed\n    failure: flo.Failed\n", .{ name, run }), "too-long.yaml");
    defer stdx.testing.cleanupTempFile(testing.allocator, path);
    try ctx.exec(&.{ "workflow", "create", "-f", path });
}

fn oneShard() !*stdx.testing.TestContext {
    return stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .shards = 1, .durability = .sync, .metrics_enabled = true, .faults = true },
    });
}

/// Polls `run`'s status until it shows `what`.
fn runShows(ctx: *stdx.testing.TestContext, run: []const u8, what: []const u8) !bool {
    for (0..100) |_| {
        var r = try ctx.execResult(&.{ "workflow", "status", run });
        defer r.deinit();
        if (r.stdoutContains(what)) return true;
        stdx.time.sleep(100 * std.time.ns_per_ms);
    }
    return false;
}

/// Sends, as one write on a connection of its own, puts of `before`, a
/// start of `workflow` as `run`, and puts of `behind`, so the shard commits
/// them together; the caller closes it.
fn putStartPut(port: u16, before: []const []const u8, workflow: []const u8, run: []const u8, behind: []const []const u8) !std.c.fd_t {
    const proto = @import("src").protocol.proto;
    var out: [16 * 1024]u8 = undefined;
    var used: usize = 0;
    var id: u64 = 1;
    var body_buf: [16]u8 = undefined;
    const set = try @import("src").protocol.kv_ops.plainSetBody(&body_buf, "v");
    // [version_len u16][version][no key][a run id: len u16, id][input]
    var start_buf: [256]u8 = undefined;
    var w: std.Io.Writer = .fixed(&start_buf);
    try w.writeInt(u16, 0, .little);
    try w.writeAll(&.{ 0, 1 });
    try w.writeInt(u16, @intCast(run.len), .little);
    try w.writeAll(run);
    try w.writeAll("{\"k\":\"private-value\"}");
    for (before) |k| {
        used += (try keyed.frame(proto.Request{ .header = proto.RequestHeader.init(.kv_put, id), .namespace = "", .key = k, .value = set, .options = "" }, out[used..])).len;
        id += 1;
    }
    used += (try keyed.frame(proto.Request{ .header = proto.RequestHeader.init(.workflow_start, id), .namespace = "", .key = workflow, .value = w.buffered(), .options = "" }, out[used..])).len;
    id += 1;
    for (behind) |k| {
        used += (try keyed.frame(proto.Request{ .header = proto.RequestHeader.init(.kv_put, id), .namespace = "", .key = k, .value = set, .options = "" }, out[used..])).len;
        id += 1;
    }
    const fd = try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, port, 1000);
    errdefer _ = std.c.close(fd);
    if (std.c.write(fd, &out, used) != @as(isize, @intCast(used))) return error.ShortWrite;
    return fd;
}

test "e2e/repair: a client's start whose record can't be stored halts its shard, saying which field and both sizes; skipped, every write before and behind it is there, at two starts" {
    var ctx = try oneShard();
    defer ctx.deinit();
    try createWorkflow(ctx, test_faults.RUN_TOO_LONG, "@actions/none");
    const before = [_][]const u8{ "before-1", "before-2" };
    const behind = [_][]const u8{ "behind-1", "behind-2", "behind-3" };
    const fd = try putStartPut(ctx.getPort(), &before, test_faults.RUN_TOO_LONG, "long-1", &behind);
    defer _ = std.c.close(fd);
    const why = try waitHaltedPast(ctx, 0);
    // Not the last entry committed: all three writes behind it were.
    try testing.expect(why.committed >= why.h.index + behind.len);
    const reason = why.reason_buf[0..why.reason_len];
    try testing.expect(std.mem.indexOf(u8, reason, "record can't be stored: search_tags is ") != null);
    try testing.expect(std.mem.indexOf(u8, reason, " bytes, at most ") != null);
    // Nothing of the client's is in it.
    for ([_][]const u8{ "private-value", "long-1", test_faults.RUN_TOO_LONG }) |s| try testing.expect(std.mem.indexOf(u8, reason, s) == null);
    // The client whose start it was is told the same. Its id is 3.
    var in: [4096]u8 = undefined;
    const answer = try answerTo(fd, before.len + 1, &in);
    try testing.expect(std.mem.indexOf(u8, answer, "search_tags is ") != null);
    try testing.expect(std.mem.indexOf(u8, answer, " bytes, at most ") != null);

    // Without a repair it comes up halted there, with nothing behind it.
    try ctx.restartServer();
    try testing.expectEqual(why.h.index, (try waitHaltedPast(ctx, 0)).h.index);
    for (before) |k| try testing.expectEqualStrings("v", try ctx.execCapture(&.{ "kv", "get", k }));
    for (behind) |k| try expectNotFound(ctx, k);
    ctx.server.stop();
    {
        var dry = try repairSkip(ctx, why.h, false);
        defer dry.deinit();
        try testing.expect(dry.stdoutContains("workflow_start"));
        try testing.expect(dry.stdoutContains("Run again with --yes"));
    }
    {
        var done = try repairSkip(ctx, why.h, true);
        defer done.deinit();
        try testing.expect(done.stdoutContains("is skipped"));
    }
    for ([_][]const u8{ "after-1", "after-2" }) |after| {
        try ctx.restartServer();
        try testing.expect((try haltedShard(ctx.server.metrics_port)) == null);
        for (before ++ behind) |k| try testing.expectEqualStrings("v", try ctx.execCapture(&.{ "kv", "get", k }));
        var gone = try ctx.execResult(&.{ "workflow", "status", "long-1" });
        defer gone.deinit();
        try testing.expectEqual(@as(u8, 1), gone.exit_code);
        try ctx.exec(&.{ "kv", "set", after, "taken" });
    }
    try testing.expectEqualStrings("taken", try ctx.execCapture(&.{ "kv", "get", "after-1" }));
}

/// The bytes of the answer to request `id` on `fd`, read into `buf`.
fn answerTo(fd: std.c.fd_t, id: u64, buf: []u8) ![]const u8 {
    const proto = @import("src").protocol.proto;
    var got: usize = 0;
    for (0..500) |_| {
        var off: usize = 0;
        while (proto.Response.parse(buf[off..got])) |r| {
            const end = off + @sizeOf(proto.ResponseHeader) + r.header.data_len;
            if (r.header.request_id == id) return buf[off..end];
            off = end;
        } else |_| {}
        const rc = std.c.read(fd, buf[got..].ptr, buf.len - got);
        if (rc == 0) return error.ConnectionClosed;
        if (rc > 0) got += @intCast(rc) else stdx.time.sleep(10 * std.time.ns_per_ms);
    }
    return error.NoAnswer;
}

test "e2e/repair: a parent's call whose record can't be stored is skipped alone by --seq, and the parent's step fails" {
    var ctx = try oneShard();
    defer ctx.deinit();
    try createWorkflow(ctx, test_faults.CHILD_TOO_LONG, "@actions/none");
    try createWorkflow(ctx, "long-parent", "@workflow/" ++ test_faults.CHILD_TOO_LONG);
    {
        var r = try ctx.execResult(&.{ "workflow", "start", "long-parent", "{}", "--run-id", "par-1" });
        defer r.deinit();
    }
    const why = try waitHaltedPast(ctx, 0);
    try testing.expect(why.seq > 0);
    try testing.expect(std.mem.indexOf(u8, why.reason_buf[0..why.reason_len], "input is ") != null);
    ctx.server.stop();
    {
        var seq_buf: [24]u8 = undefined;
        var done = try repairSkipArgs(ctx, why.h.index, &.{ "--shard", "0", "--seq", try std.fmt.bufPrint(&seq_buf, "{d}", .{why.seq}) }, true);
        defer done.deinit();
        try testing.expect(done.stdoutContains("is skipped"));
    }
    try ctx.restartServer();
    try testing.expect(try runShows(ctx, "par-1", "failed"));
    try testing.expect((try haltedShard(ctx.server.metrics_port)) == null);
}

test "e2e/repair: a child's own start, skipped, is made again by the server and halts again until a fixed build runs" {
    var ctx = try oneShard();
    defer ctx.deinit();
    try ctx.exec(&.{ "action", "register", "long-act" });
    try createWorkflow(ctx, test_faults.RUN_TOO_LONG, "@actions/long-act");
    try createWorkflow(ctx, "long-parent", "@workflow/" ++ test_faults.RUN_TOO_LONG);
    {
        var r = try ctx.execResult(&.{ "workflow", "start", "long-parent", "{}", "--run-id", "par-1" });
        defer r.deinit();
    }
    const first = try waitHaltedPast(ctx, 0);
    ctx.server.stop();
    {
        var done = try repairSkip(ctx, first.h, true);
        defer done.deinit();
        try testing.expect(done.stdoutContains("is skipped"));
    }
    try ctx.restartServer();
    _ = try waitHaltedPast(ctx, first.h.index);
    try startFaultsOff(ctx);
    try testing.expect((try haltedShard(ctx.server.metrics_port)) == null);
    // Started: the parent waits on it.
    try testing.expect(try runShows(ctx, "par-1", "waiting"));
    try ctx.exec(&.{ "kv", "set", "after", "taken" });
}
