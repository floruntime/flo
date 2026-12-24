//! The state machines this build runs, in the order their families
//! encode. An entry type a machine here owns is applied by it alone; the
//! rest are the Raft replica's (`raft_config`) or apply nothing.

const std = @import("std");
const machine = @import("machine.zig");
const stdx = @import("stdx");
const scan = @import("../source_scan.zig");
const codeOf = scan.codeOf;

/// The machines a message from another group may be for.
const targets = [_]machine.Machine{
    @import("../kv/machine.zig").machine,
    @import("../actions/machine.zig").machine,
    @import("../workflow/runs_machine.zig").machine,
    @import("../queue/machine.zig").machine,
    @import("../stream/group_machine.zig").machine,
    @import("../stream/machine.zig").machine,
    @import("../stream/history_machine.zig").machine,
    @import("../settings/machine.zig").machine,
    @import("../ts/machine.zig").machine,
};

pub const Channels = @import("channels.zig").Channels(&targets);

pub const list = targets ++ [_]machine.Machine{ Channels.machine, @import("../processing/sinks_machine.zig").machine, @import("../namespace/machine.zig").machine, @import("../access/machine.zig").machine, @import("../workflow/defs_machine.zig").machine };

/// Families only a test machine writes: no production family may take
/// their ids either, so the check below sees them too.
const test_only = machine.Machine{
    .name = "test-only families",
    .entry_types = &.{},
    .families = &.{machine.info(@import("channel_probe.zig").GotFam)},
    .keys = struct {
        fn f(_: *const @import("../storage/ual/entry.zig").Entry, _: *@import("view.zig").KeySet) error{OutOfMemory}!void {}
    }.f,
    .apply = struct {
        fn f(_: *@import("view.zig").View, _: *const @import("../storage/ual/entry.zig").Entry, _: *@import("../storage/persistence.zig").Result) @import("../storage/persistence.zig").ApplyError!void {}
    }.f,
};

comptime {
    machine.check(&(list ++ [_]machine.Machine{test_only}));
}

/// Each machine's file, by the machine's name: the guard below must see
/// every machine, so a machine added to `list` without a row here fails to
/// compile.
const machine_files = [_]struct { []const u8, []const u8 }{
    .{ "kv", "src/kv/machine.zig" },
    .{ "actions", "src/actions/machine.zig" },
    .{ "workflow runs", "src/workflow/runs_machine.zig" },
    .{ "queues", "src/queue/machine.zig" },
    .{ "groups", "src/stream/group_machine.zig" },
    .{ "streams", "src/stream/machine.zig" },
    .{ "history", "src/stream/history_machine.zig" },
    .{ "settings", "src/settings/machine.zig" },
    .{ "time series", "src/ts/machine.zig" },
    .{ "channels", "src/contract/channels.zig" },
    .{ "processing", "src/processing/sinks_machine.zig" },
    .{ "namespaces", "src/namespace/machine.zig" },
    .{ "access", "src/access/machine.zig" },
    .{ "workflow definitions", "src/workflow/defs_machine.zig" },
};

comptime {
    if (machine_files.len != list.len) @compileError("machines: a machine in `list` has no row in `machine_files`");
    for (list) |m| {
        for (machine_files) |f| {
            if (std.mem.eql(u8, f[0], m.name)) break;
        } else @compileError("machines: machine '" ++ m.name ++ "' has no row in `machine_files`");
    }
}

/// Files whose code reads a clock, and why no apply runs that read. Every
/// other file under `src/` is scanned, so a new file is guarded by
/// default. A path ending in `/` covers its directory.
const clock_allowed = [_]struct { []const u8, []const u8 }{
    .{ "src/stdx/time.zig", "the clocks themselves" },
    .{ "src/contract/machines.zig", "this guard: it names the clocks it looks for" },
    .{ "src/stdx/log.zig", "a log line's time: logs store nothing an apply reads" },
    .{ "src/stdx/log/field.zig", "a log line's time" },
    .{ "src/stdx/testing/", "the e2e harness" },
    .{ "src/cli/", "the client binary: no server apply runs it" },
    .{ "src/vopr/", "the simulator: its clock drives the simulated nodes, outside apply" },
    .{ "src/node/dashboard/", "the console: it reads and reports, never applies" },
    .{ "src/auth/", "console login sessions, outside the log" },
    .{ "src/util/http/serve.zig", "HTTP request timeouts" },
    .{ "src/util/async.zig", "a completion's time, for the async client API" },
    .{ "src/metrics/registry.zig", "metric times, exported, never applied" },
    .{ "src/raft/node.zig", "the wall clock a leader stamps an entry with at propose: apply reads the stamp" },
    .{ "src/raft/network.zig", "peer link timeouts" },
    .{ "src/storage/durable_log.zig", "fsync timing and pacing: nothing stored depends on it" },
    .{ "src/node/shard.zig", "the event loop's ticks, timeouts and pacing; apply's one read (nowMs in applyOne) only rate-limits the loss log and stores nothing" },
    .{ "src/node/snapshot_writer.zig", "how long a tick encodes for: the bytes of a snapshot come from the store alone" },
    .{ "src/node/run_id.zig", "a run id is minted by the leader at propose and travels in the entry" },
    .{ "src/node/offline.zig", "offline repair stamps the entry it writes, as a leader does" },
    .{ "src/node/manifest.zig", "the data directory's creation time, written at init" },
    .{ "src/node/connection.zig", "client connection idle times" },
    .{ "src/node/health.zig", "health probe timing" },
    .{ "src/node/reactor.zig", "the event loop's waits" },
    .{ "src/node/acceptor.zig", "the accept thread: when an address refused at its connection cap was last logged" },
    .{ "src/node/runtime.zig", "node start-up and the loop's timing" },
    .{ "src/node/task_scheduler.zig", "periodic task timing" },
    .{ "src/node/waiter_pool.zig", "a blocked request's deadline" },
    .{ "src/kv/handler.zig", "a request's deadline, before propose" },
    .{ "src/kv/state.zig", "a read's expiry clock: apply judges expiry by the entry's stamp" },
    .{ "src/kv/txn.zig", "a transaction's id and idle time, at the edge" },
    .{ "src/namespace/handler.zig", "leader-side timing, before propose" },
    .{ "src/actions/handler.zig", "leader-side timing, before propose" },
    .{ "src/queue/handler.zig", "leader-side timing, before propose" },
    .{ "src/stream/handler.zig", "leader- and read-side timing" },
    .{ "src/stream/group_handler.zig", "leader- and read-side timing" },
    .{ "src/stream/disk_reads.zig", "read-side timing" },
    .{ "src/ts/handler.zig", "leader- and read-side timing" },
    .{ "src/worker/handler.zig", "worker liveness, at the edge" },
    .{ "src/workflow/handler.zig", "the leader's step driver, before propose" },
    .{ "src/workflow/definition.zig", "the poll backoff's jitter (PollConfig.calculateDelay), only the leader's handler calls it" },
    .{ "src/processing/handler.zig", "the leader's pipeline driver, before propose" },
};

// What an apply stores must be the same on every replica and at every
// replay. The structural guarantee: an apply sees only its View, its entry
// and its Result, and none of them carries a clock; a time comes from the
// entry's stamp. This scan is the backstop for a clock read some other way:
// every file under `src/` but `clock_allowed` must name no clock outside its
// tests and comments. Names are matched bare, so an alias or a defaulted
// clock field is caught as well as a call. Runs from the repo root (the
// unit step's cwd).
test "no file outside the allowed ones names a clock" {
    for (machine_files) |f| for (clock_allowed) |ok| {
        if (allowedPath(f[1], ok[0])) {
            std.debug.print("machine file {s} is allowed a clock\n", .{f[1]});
            return error.MachineAllowedAClock;
        }
    };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var stack: std.ArrayList([]const u8) = .empty;
    try stack.append(a, "src");
    var seen: usize = 0;
    var machines_seen: usize = 0;
    var i: usize = 0;
    while (i < stack.items.len) : (i += 1) {
        const dir_path = stack.items[i];
        var dir = try stdx.fs.openDir(dir_path, .{ .iterate = true });
        defer stdx.fs.closeDir(dir);
        var it = dir.iterate();
        files: while (try it.next(stdx.io.instance())) |entry| {
            const path = try std.fs.path.join(a, &.{ dir_path, entry.name });
            if (entry.kind == .directory) {
                try stack.append(a, path);
                continue;
            }
            if (!std.mem.endsWith(u8, entry.name, ".zig")) continue;
            for (clock_allowed) |ok| if (allowedPath(path, ok[0])) continue :files;
            var is_machine = false;
            for (machine_files) |f| {
                if (std.mem.eql(u8, f[1], path)) is_machine = true;
            }
            if (is_machine) machines_seen += 1;
            seen += 1;
            const code = try codeOf(a, try stdx.fs.readFileAlloc(a, path, 64 << 20));
            if (clockIn(code)) |c| {
                std.debug.print("{s} names a clock ({s}): an apply must take its time from the entry's stamp\n", .{ path, c });
                return error.ClockNamedUnderApply;
            }
            if (is_machine) if (clockWrapperIn(code)) |c| {
                std.debug.print("{s} names a clock wrapper ({s}): an apply must take its time from the entry's stamp\n", .{ path, c });
                return error.ClockNamedUnderApply;
            };
            if (is_machine or std.mem.startsWith(u8, path, "src/contract/")) if (routingViewIn(code)) |r| {
                std.debug.print("{s} names the routing view ({s}): apply takes a slot's owner from its Place, never from a node's view\n", .{ path, r });
                return error.RoutingViewUnderApply;
            };
        }
    }
    // The walk saw the tree, every machine's file among it.
    try std.testing.expect(seen > 100);
    try std.testing.expectEqual(machine_files.len, machines_seen);
}

fn allowedPath(path: []const u8, ok: []const u8) bool {
    return if (std.mem.endsWith(u8, ok, "/")) std.mem.startsWith(u8, path, ok) else std.mem.eql(u8, path, ok);
}

/// The clock name `code` holds, if any. `stdx.time` holds only clocks and
/// `sleep`, so naming the module is naming a clock, but for a sleep.
fn clockIn(code: []const u8) ?[]const u8 {
    const names = [_][]const u8{ "milliTimestamp", "nanoTimestamp", "microTimestamp", "monotonicMs", "monotonicNs", "clock_gettime", "gettimeofday", "mach_absolute_time", "Instant", "time.Timer", "time.timestamp", "Io.Clock", "Timestamp.now" };
    for (names) |n| if (std.mem.indexOf(u8, code, n) != null) return n;
    if (moduleTimeIn(code, "stdx.time") or moduleTimeIn(code, "\"stdx\").time")) return "stdx.time";
    // The module bound to a name first: `const s = @import("stdx");` then
    // `s.time`.
    const import = "= @import(\"stdx\")";
    var from: usize = 0;
    while (std.mem.indexOfPos(u8, code, from, import)) |at| : (from = at + 1) {
        const line_start = if (std.mem.lastIndexOfScalar(u8, code[0..at], '\n')) |nl| nl + 1 else 0;
        const decl = std.mem.trim(u8, code[line_start..at], " \t");
        const name_start = (std.mem.lastIndexOfScalar(u8, decl, ' ') orelse continue) + 1;
        const name = std.mem.trimEnd(u8, decl[name_start..], ":");
        if (name.len == 0 or std.mem.eql(u8, name, "stdx")) continue;
        var buf: [64]u8 = undefined;
        const field = std.fmt.bufPrint(&buf, "{s}.time", .{name}) catch continue;
        if (moduleTimeIn(code, field)) return "stdx.time";
    }
    return null;
}

/// Whether `code` names `module` (the stdx time module, however it's
/// reached) other than for a sleep, with no identifier character before it.
fn moduleTimeIn(code: []const u8, module: []const u8) bool {
    var from: usize = 0;
    while (std.mem.indexOfPos(u8, code, from, module)) |at| : (from = at + 1) {
        if (at > 0 and (std.ascii.isAlphanumeric(code[at - 1]) or code[at - 1] == '_')) continue;
        const after = code[at + module.len ..];
        if (after.len > 0 and (std.ascii.isAlphanumeric(after[0]) or after[0] == '_')) continue;
        if (!std.mem.startsWith(u8, after, ".sleep(")) return true;
    }
    return false;
}

/// A routing-view name `code` holds, if any. Apply must not read the
/// node's view: it lags differently on each replica, so a message's owner
/// is decided from the group's own `Place` (`layout.ownerIn(place, slot)`).
/// What keeps apply off the view is that it's handed only its `View`; these
/// names are the backstop for a pointer that reaches the view anyway.
fn routingViewIn(code: []const u8) ?[]const u8 {
    const names = [_][]const u8{ "Layout", "Router", "slotToShard", "hashToShard", ".router(", ".router.", ".layout.", "groupOfSlot" };
    for (names) |n| if (scan.wordIndex(code, n) != null) return n;
    return null;
}

/// A clock wrapper `code` names, if any: the allowlisted files' clocks,
/// reached through a type or a function that hides the read. Checked in
/// machine files only, where none of them has a reason to be.
fn clockWrapperIn(code: []const u8) ?[]const u8 {
    const names = [_][]const u8{ "nowMs", ".now(", "WallClock", "ReadClock", "read_clock", "wall_clock_ms", "mono_ms", "calculateDelay" };
    for (names) |n| if (std.mem.indexOf(u8, code, n) != null) return n;
    return null;
}

test "the clock scan skips comments, tests and strings, and catches an alias or a defaulted clock" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    try std.testing.expect(clockIn(try codeOf(aa, "// milliTimestamp\nconst x = 1;\n")) == null);
    try std.testing.expect(clockIn(try codeOf(aa, "const s = \"{\";\ntest \"t\" {\n    _ = milliTimestamp();\n    const b = \"}\";\n}\nconst y = 2;\n")) == null);
    try std.testing.expect(clockIn(try codeOf(aa, "test \"t\" {\n}\nconst wall = stdx.time.milliTimestamp;\n")) != null);
    try std.testing.expect(clockIn(try codeOf(aa, "now: *const fn () i64 = stdx.time.milliTimestamp,\n")) != null);
    try std.testing.expect(clockIn(try codeOf(aa, "const t = @import(\"stdx\").time;\n")) != null);
    try std.testing.expect(clockIn(try codeOf(aa, "_ = stdx.time.timestamp();\n")) != null);
    try std.testing.expect(clockIn(try codeOf(aa, "var t = try std.time.Timer.start();\n")) != null);
    try std.testing.expect(clockIn(try codeOf(aa, "stdx.time.sleep(1);\n")) == null);
    // A brace in a test's name doesn't hide what follows the test.
    try std.testing.expect(clockIn(try codeOf(aa, "test \"a {{ in the name\" {\n}\nconst wall = stdx.time.milliTimestamp;\n")) != null);
    try std.testing.expect(clockIn(try codeOf(aa, "test \"a } in the name\" {\n    _ = milliTimestamp();\n}\n")) == null);
    // The module bound to a name first.
    try std.testing.expect(clockIn(try codeOf(aa, "const s = @import(\"stdx\");\nconst t = s.time;\n")) != null);
    try std.testing.expect(clockIn(try codeOf(aa, "const s = @import(\"stdx\");\nfn f() void {\n    s.time.sleep(1);\n}\n")) == null);
    try std.testing.expect(clockIn(try codeOf(aa, "const s = @import(\"stdx\");\nconst x = s.timeout;\n")) == null);
    try std.testing.expect(clockIn(try codeOf(aa, "_ = std.c.gettimeofday(&tv, null);\n")) != null);
    try std.testing.expect(clockIn(try codeOf(aa, "_ = mach_absolute_time();\n")) != null);
    // A wrapper, in a machine file.
    try std.testing.expect(clockWrapperIn(try codeOf(aa, "const t = (@import(\"../raft/node.zig\").WallClock{}).read();\n")) != null);
    try std.testing.expect(clockWrapperIn(try codeOf(aa, "const t = self.now();\n")) != null);
}

test "an apply module may take a slot's owner from its Place, never from the routing view" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const caught = [_][]const u8{
        "const to = node_layout.Layout.init(place.count).groupOfSlot(slot);\n",
        "const r = node_router.Router.init(place.count, place.group);\n",
        "const to = view.shard.router.slotToShard(slot);\n",
        "const to = l.router(0).hashToShard(h);\n",
        "const to = view.shard.layout.groupOfSlot(slot);\n",
        "const to = handler.layout.?.groupOfSlot(slot);\n",
        "const f = lay.groupOfSlot;\n",
    };
    for (caught) |c| try std.testing.expect(routingViewIn(try codeOf(aa, c)) != null);
    const passed = [_][]const u8{
        "const to = node_layout.ownerIn(place, slot);\n",
        "const t = machine_mod.ownerOf(targets, et);\n",
        "m.layout_epoch = own.epoch;\n",
        "var p = ProjectionRouter.init();\n",
        "// a Router would be wrong here\n",
    };
    for (passed) |c| try std.testing.expect(routingViewIn(try codeOf(aa, c)) == null);
}

// A record that can't be encoded halts; one there is no memory for doesn't,
// so a repair never drops an entry another node could apply. `View` alone
// tells them apart, for every family.
test "no machine calls an encoding error a lack of memory" {
    const a = std.testing.allocator;
    var arena: std.heap.ArenaAllocator = .init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const others = [_][]const u8{ "src/contract/view.zig", "src/contract/channels.zig", "src/contract/delivery.zig", "src/actions/calls_machine.zig", "src/stream/history_producer.zig", "src/budget/run_share.zig", "src/budget/history_quota.zig" };
    var seen: usize = 0;
    var in_view: usize = 0;
    for (machine_files) |f| {
        seen += 1;
        try std.testing.expectEqual(@as(usize, 0), try encodeAsMemory(aa, f[1]));
    }
    for (others) |path| {
        const n = try encodeAsMemory(aa, path);
        if (std.mem.eql(u8, path, others[0])) in_view = n else try std.testing.expectEqual(@as(usize, 0), n);
    }
    // `View.encoded`, once the value's own schema has said it fits.
    try std.testing.expectEqual(@as(usize, 1), in_view);
    try std.testing.expect(seen > 10);

    // The scan sees both ways of writing one, and not an error passed on.
    try std.testing.expectEqual(@as(usize, 1), encodesAsMemory("    v.encode(&w) catch return error.OutOfMemory;\n"));
    try std.testing.expectEqual(@as(usize, 1), encodesAsMemory("    v.encode(&w) catch {\n        x();\n        return error.OutOfMemory;\n    };\n"));
    try std.testing.expectEqual(@as(usize, 0), encodesAsMemory("    v.encode(&w) catch {\n        x();\n    };\n    a.dupe(u8, b) catch return error.OutOfMemory;\n"));
    try std.testing.expectEqual(@as(usize, 0), encodesAsMemory("    v.encode(&w) catch |err| switch (err) {\n        error.OutOfMemory => return error.OutOfMemory,\n        else => return error.Halt,\n    };\n"));
}

/// How often `path`'s code encodes and answers a failure as OutOfMemory.
fn encodeAsMemory(a: std.mem.Allocator, path: []const u8) !usize {
    const n = encodesAsMemory(try codeOf(a, try stdx.fs.readFileAlloc(a, path, 64 << 20)));
    if (n > 0 and !std.mem.eql(u8, path, "src/contract/view.zig")) std.debug.print("{s} answers an encoding error as OutOfMemory\n", .{path});
    return n;
}

fn encodesAsMemory(code: []const u8) usize {
    var n: usize = 0;
    var rest = code;
    while (std.mem.indexOfScalar(u8, rest, '\n')) |end| {
        const line = rest[0..end];
        defer rest = rest[end + 1 ..];
        const at = std.mem.indexOf(u8, line, "ncode") orelse continue;
        const c = std.mem.indexOfPos(u8, line, at, " catch") orelse continue;
        // What the catch does: the line's rest, or the block it opens, which
        // ends at a `}` as far in as the line itself.
        var what = line[c..];
        if (std.mem.endsWith(u8, line, "{")) {
            const in = line.len - std.mem.trimStart(u8, line, " ").len;
            var close: usize = end + 1;
            while (std.mem.indexOfScalarPos(u8, rest, close, '\n')) |e| {
                const l = rest[close..e];
                close = e + 1;
                if (l.len > in and l[in] == '}' and std.mem.trimStart(u8, l[0..in], " ").len == 0) break;
            }
            what = rest[c..close];
        }
        if (std.mem.indexOf(u8, what, "return error.OutOfMemory") == null) continue;
        if (std.mem.indexOf(u8, what, "error.OutOfMemory =>") != null) continue;
        n += 1;
    }
    return n;
}
