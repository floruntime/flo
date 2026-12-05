//! Every op code's class, scope and origin, whether the op is on the table
//! or still coded by hand. Authorization reads these, so an op code with no
//! class must not compile: a missing entry would otherwise be read as
//! whatever a default said, and a default is how a write slips through as
//! a read.

const std = @import("std");
const proto = @import("proto.zig");
const ops = @import("ops.zig");
const table = @import("table.zig");

pub const Class = ops.Class;
pub const Scope = ops.Scope;
pub const Origin = ops.Origin;

pub const Info = struct {
    class: Class,
    scope: Scope = .namespace,
    origin: Origin = .client,
};

/// The class of op `code`, or null for a code no op has.
pub fn of(code: u16) ?Info {
    if (code >= proto.MAX_OPCODES) return null;
    return infos[code];
}

/// Whether a connection that hasn't authenticated may send op `code`.
/// Nothing here answers tenant or cluster data: `ping` says only that the
/// node is up.
pub fn openToUnauthenticated(code: u16) bool {
    return code == @backingInt(proto.OpCode.ping);
}

/// The hand-coded ops: each one's class, by name. A table op takes its
/// class from the table and must not appear here.
const hand = [_]struct { proto.OpCode, Info }{
    // The node's own ops name no namespace: routing answers them without
    // resolving one.
    .{ .ping, .{ .class = .node, .scope = .server } },
    .{ .cluster_status, .{ .class = .node, .scope = .server } },
    .{ .cluster_members, .{ .class = .node, .scope = .server } },
    // Membership and repair change the voter set or the log itself.
    .{ .cluster_promote, .{ .class = .admin, .scope = .server } },
    .{ .cluster_remove, .{ .class = .admin, .scope = .server } },
    .{ .cluster_repair_skip, .{ .class = .admin, .scope = .server } },
    .{ .stream_append, .{ .class = .write } },
    .{ .stream_read, .{ .class = .read } },
    .{ .stream_trim, .{ .class = .write } },
    .{ .stream_info, .{ .class = .read } },
    .{ .stream_list, .{ .class = .read } },
    .{ .stream_create, .{ .class = .write } },
    .{ .stream_alter, .{ .class = .write } },
    .{ .stream_delete, .{ .class = .write } },
    .{ .stream_group_create, .{ .class = .write } },
    // Removed ops, refused by name whatever their class; classed as what
    // they did, so a gate that runs before that refusal treats them as
    // writes.
    .{ .stream_group_join, .{ .class = .write } },
    .{ .stream_group_leave, .{ .class = .write } },
    .{ .stream_group_claim, .{ .class = .write } },
    .{ .stream_group_configure_sweeper, .{ .class = .write } },
    // A group read takes records and commits the group's cursor.
    .{ .stream_group_read, .{ .class = .write } },
    .{ .stream_group_ack, .{ .class = .write } },
    .{ .stream_group_pending, .{ .class = .read } },
    .{ .stream_group_nack, .{ .class = .write } },
    .{ .stream_group_touch, .{ .class = .write } },
    .{ .stream_group_info, .{ .class = .read } },
    .{ .stream_group_delete, .{ .class = .write } },
    .{ .queue_enqueue, .{ .class = .write } },
    .{ .queue_stats, .{ .class = .read } },
    .{ .queue_purge, .{ .class = .write } },
    .{ .queue_list, .{ .class = .read } },
    .{ .ts_write, .{ .class = .write } },
    .{ .ts_query, .{ .class = .read } },
    .{ .ts_floql, .{ .class = .read } },
    .{ .ts_list, .{ .class = .read } },
    .{ .ts_delete, .{ .class = .write } },
    .{ .ts_retention, .{ .class = .write } },
    .{ .action_register, .{ .class = .write } },
    .{ .action_invoke, .{ .class = .write } },
    .{ .action_list, .{ .class = .read } },
    .{ .action_delete, .{ .class = .write } },
    .{ .worker_register, .{ .class = .write } },
    .{ .worker_heartbeat, .{ .class = .write } },
    .{ .worker_deregister, .{ .class = .write } },
    .{ .worker_drain, .{ .class = .write } },
    .{ .workflow_create, .{ .class = .write } },
    .{ .workflow_start, .{ .class = .write } },
    .{ .workflow_signal, .{ .class = .write } },
    .{ .workflow_cancel, .{ .class = .write } },
    .{ .workflow_status, .{ .class = .read } },
    .{ .workflow_list_runs, .{ .class = .read } },
    .{ .workflow_get_definition, .{ .class = .read } },
    .{ .workflow_disable, .{ .class = .write } },
    .{ .workflow_enable, .{ .class = .write } },
    .{ .workflow_list_definitions, .{ .class = .read } },
    .{ .processing_submit, .{ .class = .write } },
    .{ .processing_stop, .{ .class = .write } },
    .{ .processing_cancel, .{ .class = .write } },
    .{ .processing_status, .{ .class = .read } },
    .{ .processing_list, .{ .class = .read } },
};

const infos = blk: {
    @setEvalBranchQuota(200_000);
    var out: [proto.MAX_OPCODES]?Info = @splat(null);
    for (hand, 0..) |h, i| {
        const code = @backingInt(h[0]);
        if (table.isOp(code)) @compileError("op " ++ @tagName(h[0]) ++ " is on the op table, which classes it: remove it from op_class.hand");
        for (hand[0..i]) |other| if (other[0] == h[0]) @compileError("op " ++ @tagName(h[0]) ++ " is classed twice in op_class.hand");
        out[code] = h[1];
    }
    for (table.op_table) |op| out[op.code] = .{ .class = op.class, .scope = op.scope, .origin = op.origin };
    for (@typeInfo(proto.OpCode).@"enum".field_names) |name| {
        const code = @backingInt(@field(proto.OpCode, name));
        if (code >= proto.MAX_OPCODES) @compileError("op " ++ name ++ " is past MAX_OPCODES");
        if (out[code] == null) @compileError("op " ++ name ++ " has no class: put it on the op table, or give it one in op_class.hand");
    }
    break :blk out;
};

test "op class: every named op code has a class, and no unnamed code has one" {
    var named: usize = 0;
    inline for (@typeInfo(proto.OpCode).@"enum".field_names) |name| {
        try std.testing.expect(of(@backingInt(@field(proto.OpCode, name))) != null);
        named += 1;
    }
    var classed: usize = 0;
    for (0..proto.MAX_OPCODES) |c| {
        if (of(@intCast(c)) != null) classed += 1;
    }
    try std.testing.expectEqual(named, classed);
    try std.testing.expectEqual(@as(?Info, null), of(proto.MAX_OPCODES));
}

test "op class: only ping is open to a connection that hasn't authenticated" {
    var open: usize = 0;
    for (0..proto.MAX_OPCODES) |c| {
        if (openToUnauthenticated(@intCast(c))) open += 1;
    }
    try std.testing.expectEqual(@as(usize, 1), open);
    try std.testing.expect(openToUnauthenticated(@backingInt(proto.OpCode.ping)));
    try std.testing.expectEqual(Class.node, of(@backingInt(proto.OpCode.ping)).?.class);
}

test "op class: membership and repair are admin, server-scoped; a table op keeps its table class" {
    for ([_]proto.OpCode{ .cluster_promote, .cluster_remove, .cluster_repair_skip }) |op| {
        const info = of(@backingInt(op)).?;
        try std.testing.expectEqual(Class.admin, info.class);
        try std.testing.expectEqual(Scope.server, info.scope);
    }
    inline for (table.op_table) |op| {
        const info = of(op.code).?;
        try std.testing.expectEqual(op.class, info.class);
        try std.testing.expectEqual(op.scope, info.scope);
        try std.testing.expectEqual(op.origin, info.origin);
    }
}

test "op class: the hand-coded ops' node, server and origin sets are exactly these" {
    // Nothing else pins these yet, and a gate that authorizes by scope or
    // class would take a one-word edit in `hand` as the truth.
    const node = [_]proto.OpCode{ .ping, .cluster_status, .cluster_members };
    const server = [_]proto.OpCode{ .ping, .cluster_status, .cluster_members, .cluster_promote, .cluster_remove, .cluster_repair_skip };
    const removed = [_]proto.OpCode{ .stream_group_join, .stream_group_leave, .stream_group_claim, .stream_group_configure_sweeper };
    for (hand) |h| {
        const op = h[0];
        const info = h[1];
        errdefer std.debug.print("op {s}: {any}\n", .{ @tagName(op), info });
        try std.testing.expectEqual(std.mem.indexOfScalar(proto.OpCode, &node, op) != null, info.class == .node);
        try std.testing.expectEqual(std.mem.indexOfScalar(proto.OpCode, &server, op) != null, info.scope == .server);
        try std.testing.expectEqual(Origin.client, info.origin);
        if (std.mem.indexOfScalar(proto.OpCode, &removed, op) != null) try std.testing.expectEqual(Class.write, info.class);
        // Scope says what routing does: a hand op names a namespace exactly
        // when its code is past the node's own families.
        try std.testing.expectEqual(@backingInt(op) <= ops.Family.range(.cluster).hi, info.scope == .server);
    }
}
