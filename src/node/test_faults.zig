//! Faults only the flo-faults e2e binary carries. The e2e tests use them to
//! reach states no valid request can, such as a halted shard. The shipped flo
//! compiles none of this in (its build_options has test_faults = false).

const std = @import("std");
const entry_mod = @import("../storage/ual/entry.zig");
const schema = @import("../protocol/schema.zig");
const kv_entries = @import("../protocol/kv_entries.zig");

/// A kv set of a key ending in one of these, in any namespace, does it on
/// every replica where the set applies.
pub const Fault = enum {
    /// Halts its shard, as an applier that refused it would.
    halt,
    /// Panics in apply.
    panic,
    /// Writes through a null pointer in apply.
    segv,
    /// Panics in the step after apply every replica takes (triggers,
    /// metrics).
    panic_after_apply,
    /// Panics in the leader's own step after apply, for its term (a run's
    /// first step): nothing records it.
    panic_leader_step,
    /// Panics answering a read that waited for the key: only a node with
    /// such a reader reaches it, so nothing records it.
    panic_answering_waiter,
    /// Opens a snapshot window at the set's entry, suspending apply for a
    /// while on every replica, as a snapshot bar does.
    snapshot_window,
    /// From the set on, each flush seals its own segment on every replica
    /// that applies it, so a test can damage one segment among several, as
    /// it could before segments were appended to.
    seal_each_flush,
    /// Applies as if this node were out of memory: the shard goes offline.
    no_memory,
    /// Makes a stored grant unreadable, as damage on disk would: seen at the
    /// next build of the key table.
    damage_keys,

    pub fn key(f: Fault) []const u8 {
        return switch (f) {
            .halt => HALT_KEY,
            .panic => "flo-test-fault-panic",
            .segv => "flo-test-fault-segv",
            .panic_after_apply => "flo-test-fault-panic-after-apply",
            .panic_leader_step => "flo-test-fault-panic-leader-step",
            .panic_answering_waiter => "flo-test-fault-panic-answering-waiter",
            .snapshot_window => "flo-test-fault-snapshot-window",
            .seal_each_flush => "flo-test-fault-seal-each-flush",
            .no_memory => "flo-test-fault-no-memory",
            .damage_keys => "flo-test-fault-damage-keys",
        };
    }
};

pub const HALT_KEY = "flo-test-fault-halt";

/// Set in a server's environment, the faults are off: the build applies
/// every entry, as a fixed build would.
pub const OFF_ENV = "FLO_TEST_FAULTS_OFF";

/// Set in a server's environment to a byte count, every shard binds that
/// share of the memory budget, not its own: a share small enough to pass.
pub const SHARE_ENV = "FLO_TEST_MEMORY_SHARE";

/// The share `SHARE_ENV` names, if it names one.
pub fn share() ?u64 {
    const v = std.c.getenv(SHARE_ENV) orelse return null;
    return std.fmt.parseInt(u64, std.mem.span(v), 10) catch null;
}

/// Set in a server's environment to a number, each of its log flushes that
/// writes takes that many milliseconds more, as on a slow disk.
pub const FLUSH_ENV = "FLO_TEST_FLUSH_MS";

/// The milliseconds `FLUSH_ENV` names, 0 if it names none.
pub fn flushMs() u64 {
    const v = std.c.getenv(FLUSH_ENV) orelse return 0;
    return std.fmt.parseInt(u64, std.mem.span(v), 10) catch 0;
}

/// The fault a kv set of `entry` asks for, if any.
pub fn of(entry: *const entry_mod.Entry) ?Fault {
    if (entry.header.entry_type != @backingInt(entry_mod.EntryType.kv_put)) return null;
    if (std.c.getenv(OFF_ENV) != null) return null;
    var diag: schema.Diagnostic = .{};
    const put = kv_entries.Put.decodeAll(entry.payload, &diag) catch return null;
    return ofKey(put.key);
}

/// The fault a key asks for, if any.
pub fn ofKey(key: []const u8) ?Fault {
    inline for (comptime std.enums.values(Fault)) |f| {
        if (std.mem.endsWith(u8, key, f.key())) return f;
    }
    return null;
}

/// A workflow named one of these makes the runs machine store a record past
/// what its schema holds, which no request can: a start of the first stores
/// too many bytes of search attributes, and a parent's request for a run of
/// the second too long a parent record.
pub const RUN_TOO_LONG = "flo-test-fault-run-too-long";
pub const CHILD_TOO_LONG = "flo-test-fault-child-too-long";

/// Whether `workflow` asks for the fault `name`.
pub fn ofWorkflow(workflow: []const u8, name: []const u8) bool {
    return std.mem.eql(u8, workflow, name) and std.c.getenv(OFF_ENV) == null;
}

/// Crash as `f` does in apply; a halt is the caller's to answer.
pub fn crash(f: Fault) void {
    switch (f) {
        .panic => @panic("test fault: panic in apply"),
        .segv => {
            const p: *allowzero volatile u8 = @ptrFromInt(0);
            p.* = 1;
        },
        .halt, .panic_after_apply, .panic_leader_step, .panic_answering_waiter, .snapshot_window, .seal_each_flush, .no_memory, .damage_keys => {},
    }
}
