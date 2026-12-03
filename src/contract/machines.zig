//! The state machines this build runs, in the order their families
//! encode. An entry type a machine here owns is applied by it alone; the
//! rest are the Raft replica's (`raft_config`) or apply nothing.

const std = @import("std");
const machine = @import("machine.zig");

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

pub const list = targets ++ [_]machine.Machine{ Channels.machine, @import("../processing/sinks_machine.zig").machine, @import("../namespace/machine.zig").machine, @import("../workflow/defs_machine.zig").machine };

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

// What an apply stores must be the same on every replica and at every
// replay, so no file an apply runs reads a clock: a time comes from the
// entry's stamp. `workflow/definition.zig` is left out: its one clock read
// seeds a retry's jitter, and only the leader's handler calls it.
test "no file an apply runs reads a clock" {
    const files = [_]struct { []const u8, []const u8 }{
        .{ "kv/machine.zig", @embedFile("../kv/machine.zig") },
        .{ "actions/machine.zig", @embedFile("../actions/machine.zig") },
        .{ "workflow/runs_machine.zig", @embedFile("../workflow/runs_machine.zig") },
        .{ "queue/machine.zig", @embedFile("../queue/machine.zig") },
        .{ "stream/group_machine.zig", @embedFile("../stream/group_machine.zig") },
        .{ "stream/machine.zig", @embedFile("../stream/machine.zig") },
        .{ "stream/history_machine.zig", @embedFile("../stream/history_machine.zig") },
        .{ "settings/machine.zig", @embedFile("../settings/machine.zig") },
        .{ "ts/machine.zig", @embedFile("../ts/machine.zig") },
        .{ "contract/channels.zig", @embedFile("channels.zig") },
        .{ "processing/sinks_machine.zig", @embedFile("../processing/sinks_machine.zig") },
        .{ "namespace/machine.zig", @embedFile("../namespace/machine.zig") },
        .{ "workflow/defs_machine.zig", @embedFile("../workflow/defs_machine.zig") },
        .{ "contract/delivery.zig", @embedFile("delivery.zig") },
        .{ "contract/view.zig", @embedFile("view.zig") },
        .{ "contract/store.zig", @embedFile("store.zig") },
        .{ "workflow/jsonpath.zig", @embedFile("../workflow/jsonpath.zig") },
        .{ "workflow/parser.zig", @embedFile("../workflow/parser.zig") },
        .{ "workflow/validator.zig", @embedFile("../workflow/validator.zig") },
        .{ "processing/parser.zig", @embedFile("../processing/parser.zig") },
    };
    const clocks = [_][]const u8{ "milliTimestamp(", "nanoTimestamp(", "monotonicMs(", "monotonicNs(", "std.time.Instant", "std.time.Timer", "clock_gettime" };
    for (files) |f| for (clocks) |c| {
        if (std.mem.indexOf(u8, f[1], c) != null) {
            std.debug.print("{s} calls {s}\n", .{ f[0], c });
            return error.ClockReadUnderApply;
        }
    };
}
