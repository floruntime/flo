//! What each op names, which of its connection's earlier writes it must run
//! behind, and what it is remembered as for the requests after it
//! (`node/last_writes.zig`). An op code that isn't here must not compile: a
//! default would answer from state its own client had just changed.

const std = @import("std");
const proto = @import("proto.zig");
const op_class = @import("op_class.zig");

/// What an op's key is the name of.
pub const Thing = enum(u8) {
    /// No single thing: a list or a scan, an op whose key isn't the name of
    /// all it reads, or a write that shows under more than one name. Such a
    /// read runs behind every write, and every request behind such a write.
    none,
    kv,
    stream,
    queue,
    series,
    action,
    action_run,
    workflow,
    workflow_run,
};

/// The earlier writes to the same thing that a request runs behind, once
/// they have applied.
pub const Waits = enum {
    /// None: what it does is decided where it applies, in the log's order.
    nothing,
    /// Those that change the thing. It reads the thing's settings or
    /// whether it exists, which adding to it doesn't change.
    changes,
    all,
};

/// What a write that reached the log is remembered as.
pub const Marks = enum {
    /// Not remembered: a read, or a take, which later requests don't look
    /// for.
    nothing,
    /// It added to the thing: only a request that waits for `all` looks.
    adds,
    changes,
};

pub const Order = struct { on: Thing, waits: Waits = .all, marks: Marks = .nothing };

/// The order of op `code`, or null for a code no op has.
pub fn of(code: u16) ?Order {
    if (code >= proto.MAX_OPCODES) return null;
    return orders[code];
}

const Group = struct { Order, []const proto.OpCode };

const groups = [_]Group{
    // The node's own, and what shards ask shard 0 about namespaces, which
    // tracks the creates in flight itself. A removed op is only refused.
    // `system_auth` says how the connection's key is judged now, which is by
    // the node's published table, whatever the log still holds. The list of
    // denied keys is in no log.
    .{ .{ .on = .none, .waits = .nothing }, &.{
        .ping,          .system_auth,      .cluster_status,      .cluster_members,   .cluster_promote,    .cluster_remove,     .cluster_repair_skip,
        .auth_deny_key, .namespace_ensure, .namespace_published, .stream_group_join, .stream_group_leave, .stream_group_claim, .stream_group_configure_sweeper,
    } },
    // A worker's registration is kept in memory: these log nothing and read
    // nothing a logged write changes.
    .{ .{ .on = .none, .waits = .nothing }, &.{ .worker_register, .worker_heartbeat, .worker_deregister, .worker_drain } },
    // Reads of more than one thing, and takes from a list of them.
    .{ .{ .on = .none }, &.{
        .system_walk_page, .system_runs_page, .system_history_quota, .namespace_list,            .namespace_info,    .auth_list,       .auth_would_deny,
        .kv_mget,          .kv_scan,          .kv_begin_txn,         .kv_rollback_txn,           .stream_list,       .queue_list,      .ts_query,
        .ts_floql,         .ts_list,          .action_list,          .action_list_runs,          .action_info,       .action_await,    .action_deliver,
        .worker_list,      .worker_info,      .workflow_list_runs,   .workflow_list_definitions, .processing_status, .processing_list,
    } },
    // Writes that show under more than one name, or under one the request
    // doesn't carry: a commit's keys, a run in its workflow's list.
    .{ .{ .on = .none, .marks = .changes }, &.{
        .namespace_create,      .namespace_delete,  .namespace_alter,    .auth_principal_create, .auth_principal_disable, .auth_principal_enable,
        .auth_principal_delete, .auth_key_create,   .auth_key_revoke,    .auth_key_delete,       .auth_grant,             .auth_ungrant,
        .kv_commit_txn,         .action_run_delete, .action_runs_delete, .workflow_cancel,       .workflow_run_delete,    .workflow_runs_delete,
        .processing_submit,     .processing_stop,   .processing_cancel,  .processing_remove,
    } },

    .{ .{ .on = .kv }, &.{ .kv_get, .kv_history, .kv_json_get, .kv_exists } },
    // Outside a transaction their handlers read nothing (`Shard.askedOf`).
    .{ .{ .on = .kv, .waits = .nothing, .marks = .changes }, &.{ .kv_put, .kv_delete, .kv_incr, .kv_json_set, .kv_json_del, .kv_expire } },

    .{ .{ .on = .stream }, &.{
        .stream_read,          .stream_info,           .stream_group_read, .stream_group_pending, .stream_group_info, .stream_group_list,
        .stream_group_members, .stream_group_dlq_list,
    } },
    // With a partition key it reads the partition count (`Shard.askedOf`). The
    // stream an append makes has one partition, as one not there counts, so
    // to the next append it adds and changes nothing.
    .{ .{ .on = .stream, .waits = .nothing, .marks = .adds }, &.{.stream_append} },
    // Always logged. The lease they read is a hint: apply decides, against
    // the delivery they name, which its client learned once it had applied.
    .{ .{ .on = .stream, .waits = .nothing, .marks = .adds }, &.{ .stream_group_ack, .stream_group_nack, .stream_group_touch } },
    .{ .{ .on = .stream, .marks = .changes }, &.{
        .stream_trim,         .stream_create,      .stream_alter,             .stream_delete,           .stream_group_create,
        .stream_group_delete, .stream_group_steal, .stream_group_dlq_requeue, .stream_group_dlq_delete,
    } },

    .{ .{ .on = .queue }, &.{ .queue_stats, .queue_peek, .queue_dequeue, .queue_dlq_list } },
    .{ .{ .on = .queue, .waits = .nothing, .marks = .changes }, &.{ .queue_enqueue, .queue_complete, .queue_fail } },
    // A touch, here and of an action's run, may be answered with the lease as
    // it stands and log nothing: behind a complete, that is the old lease.
    .{ .{ .on = .queue, .marks = .changes }, &.{ .queue_purge, .queue_touch, .queue_dlq_requeue, .queue_dlq_delete } },

    .{ .{ .on = .series }, &.{ .ts_read, .ts_info } },
    .{ .{ .on = .series, .waits = .nothing, .marks = .changes }, &.{.ts_write} },
    .{ .{ .on = .series, .marks = .changes }, &.{ .ts_delete, .ts_retention } },

    // It looks up its action; another run of it changes nothing there.
    .{ .{ .on = .action, .waits = .changes, .marks = .adds }, &.{.action_invoke} },
    .{ .{ .on = .action, .marks = .changes }, &.{ .action_register, .action_delete } },
    .{ .{ .on = .action_run }, &.{ .action_status, .action_history } },
    .{ .{ .on = .action_run, .marks = .changes }, &.{ .action_complete, .action_fail, .action_touch } },

    // One that chooses its run's id also names that run (`Shard.askedOf`).
    .{ .{ .on = .workflow, .waits = .changes, .marks = .adds }, &.{.workflow_start} },
    .{ .{ .on = .workflow }, &.{.workflow_get_definition} },
    .{ .{ .on = .workflow, .marks = .changes }, &.{ .workflow_create, .workflow_disable, .workflow_enable } },
    .{ .{ .on = .workflow_run }, &.{ .workflow_status, .workflow_history, .system_holds_run } },
    // It looks up whether its run has ended; another signal doesn't end it.
    .{ .{ .on = .workflow_run, .waits = .changes, .marks = .adds }, &.{.workflow_signal} },
};

const orders: [proto.MAX_OPCODES]?Order = blk: {
    @setEvalBranchQuota(200_000);
    var out: [proto.MAX_OPCODES]?Order = @splat(null);
    for (groups) |g| for (g[1]) |op| {
        if (out[@backingInt(op)] != null) @compileError("op " ++ @tagName(op) ++ " is given an order twice");
        out[@backingInt(op)] = g[0];
    };
    for (&out, 0..) |o, code| {
        if (op_class.of(code) != null and o == null)
            @compileError(std.fmt.comptimePrint("op 0x{x} has no order: say in op_order.groups what it names and which writes it runs behind", .{code}));
        if (op_class.of(code) == null and o != null)
            @compileError(std.fmt.comptimePrint("op_order.groups gives an order to 0x{x}, which no op has", .{code}));
    }
    break :blk out;
};

test "op order: a read runs behind every write to what it names and is not remembered; a write that reaches the log is, unless it only takes" {
    for (0..proto.MAX_OPCODES) |code| {
        const info = op_class.of(@intCast(code)) orelse {
            try std.testing.expect(of(@intCast(code)) == null);
            continue;
        };
        const o = of(@intCast(code)).?;
        if (code == @backingInt(proto.OpCode.namespace_published)) {
            // Shards ask it of shard 0, which holds the answer itself until
            // the creates in flight are published (`runPublished`).
            try std.testing.expectEqual(Waits.nothing, o.waits);
        } else if (info.class == .read) {
            // An op that only reads is never let past its client's write.
            try std.testing.expectEqual(Waits.all, o.waits);
            try std.testing.expectEqual(Marks.nothing, o.marks);
        } else if (info.class == .write and o.marks == .nothing) {
            const op: proto.OpCode = @fromBackingInt(@as(u16, @intCast(code)));
            switch (op) {
                .queue_dequeue, .stream_group_read, .action_await, .action_deliver => {},
                .stream_group_join, .stream_group_leave, .stream_group_claim, .stream_group_configure_sweeper => {},
                .kv_begin_txn, .kv_rollback_txn => {},
                .worker_register, .worker_heartbeat, .worker_deregister, .worker_drain => {},
                .namespace_ensure, .namespace_published => {},
                else => {
                    std.debug.print("op 0x{x} writes and isn't remembered\n", .{code});
                    return error.TestUnexpectedResult;
                },
            }
        }
    }
}
