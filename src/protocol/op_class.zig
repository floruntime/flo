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

/// Who may run a server-scoped op. A tenant's op (one naming a namespace)
/// has none: authorization of those comes with client identity.
pub const Capability = enum {
    /// Anyone: says only that the node is up.
    open,
    /// Another shard or node, never a client: the client port answers it
    /// as an unknown op.
    internal,
    /// The namespace catalog: what namespaces exist and their settings.
    operator,
    /// The node and its group: membership, repair, their state.
    node_admin,
    /// Who may use the node: principals, keys, grants. Held by where a
    /// request came from, as `operator` is, and by no grant: a grant is
    /// authority over namespaces' data, never over who may use the node.
    /// Apart from `operator` so a narrower operator never mints keys.
    access,
};

pub const Info = struct {
    class: Class,
    scope: Scope = .namespace,
    origin: Origin = .client,
    /// Server-side only: no schema or entry carries it, so it is no part
    /// of the table's hash.
    capability: ?Capability = null,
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

/// Every server-scoped op's capability, table and hand-coded ops alike.
const capabilities = [_]struct { proto.OpCode, Capability }{
    .{ .ping, .open },
    // Answers about the caller's own key alone.
    .{ .system_auth, .open },
    .{ .namespace_ensure, .internal },
    .{ .namespace_published, .internal },
    .{ .namespace_create, .operator },
    .{ .namespace_delete, .operator },
    .{ .namespace_list, .operator },
    .{ .namespace_info, .operator },
    .{ .namespace_alter, .operator },
    .{ .cluster_status, .node_admin },
    .{ .cluster_members, .node_admin },
    .{ .cluster_promote, .node_admin },
    .{ .cluster_remove, .node_admin },
    .{ .cluster_repair_skip, .node_admin },
    .{ .auth_principal_create, .access },
    .{ .auth_principal_disable, .access },
    .{ .auth_principal_enable, .access },
    .{ .auth_principal_delete, .access },
    .{ .auth_key_create, .access },
    .{ .auth_key_revoke, .access },
    .{ .auth_key_delete, .access },
    .{ .auth_grant, .access },
    .{ .auth_ungrant, .access },
    .{ .auth_list, .access },
    .{ .auth_would_deny, .access },
    .{ .auth_deny_key, .access },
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
    for (capabilities, 0..) |c, i| {
        for (capabilities[0..i]) |other| if (other[0] == c[0]) @compileError("op " ++ @tagName(c[0]) ++ " has two capabilities");
        const info = &out[@backingInt(c[0])].?;
        info.capability = c[1];
        if ((c[1] == .internal) != (info.origin == .internal)) @compileError("op " ++ @tagName(c[0]) ++ ": an internal capability is for, and only for, an internal-origin op");
    }
    // A missing capability on a server op would leave it open to every
    // client, so it must not compile; one that guards the node must not
    // be on an op a namespace's tenant reaches. This keys on scope alone:
    // an operator's op declared namespace-scoped would compile open, so
    // the tenant ops are also listed by name in a test below.
    for (out, 0..) |maybe, code| {
        const info = maybe orelse continue;
        if (info.scope == .server and info.capability == null) @compileError(std.fmt.comptimePrint("server-scoped op 0x{x} has no capability: give it one in op_class.capabilities", .{code}));
        if (info.scope != .server and info.capability != null) @compileError(std.fmt.comptimePrint("op 0x{x} names a namespace but has a capability: only server-scoped ops take one", .{code}));
    }
    break :blk out;
};

test "op class: the capabilities are exactly these, and every other op is a tenant's" {
    const expect = [_]struct { proto.OpCode, ?Capability }{
        .{ .ping, .open },
        .{ .system_auth, .open },
        .{ .namespace_ensure, .internal },
        .{ .namespace_published, .internal },
        .{ .namespace_create, .operator },
        .{ .namespace_delete, .operator },
        .{ .namespace_list, .operator },
        .{ .namespace_info, .operator },
        .{ .namespace_alter, .operator },
        .{ .cluster_status, .node_admin },
        .{ .cluster_members, .node_admin },
        .{ .cluster_promote, .node_admin },
        .{ .cluster_remove, .node_admin },
        .{ .cluster_repair_skip, .node_admin },
        .{ .auth_principal_create, .access },
        .{ .auth_principal_disable, .access },
        .{ .auth_principal_enable, .access },
        .{ .auth_principal_delete, .access },
        .{ .auth_key_create, .access },
        .{ .auth_key_revoke, .access },
        .{ .auth_key_delete, .access },
        .{ .auth_grant, .access },
        .{ .auth_ungrant, .access },
        .{ .auth_list, .access },
        .{ .auth_would_deny, .access },
        .{ .auth_deny_key, .access },
        .{ .kv_get, null },
        .{ .workflow_start, null },
        .{ .stream_append, null },
    };
    for (expect) |e| try std.testing.expectEqual(e[1], of(@backingInt(e[0])).?.capability);
    var with: usize = 0;
    for (0..proto.MAX_OPCODES) |c| {
        if (of(@intCast(c))) |info| if (info.capability != null) {
            with += 1;
        };
    }
    try std.testing.expectEqual(@as(usize, 26), with);
}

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

test "op class: the ops a key that may only read runs are exactly these" {
    // Classed as a read by mistake, an op would change data for a key that
    // may only read: check that a new one changes nothing before it goes here.
    const expect = [_][]const u8{
        "action_history",
        "action_info",
        "action_list",
        "action_list_runs",
        "action_status",
        "kv_exists",
        "kv_get",
        "kv_history",
        "kv_json_get",
        "kv_mget",
        "kv_scan",
        "processing_list",
        "processing_status",
        "queue_dlq_list",
        "queue_list",
        "queue_peek",
        "queue_stats",
        "stream_group_dlq_list",
        "stream_group_info",
        "stream_group_list",
        "stream_group_members",
        "stream_group_pending",
        "stream_info",
        "stream_list",
        "stream_read",
        "system_history_quota",
        "system_holds_run",
        "system_runs_page",
        "system_walk_page",
        "ts_floql",
        "ts_info",
        "ts_list",
        "ts_query",
        "ts_read",
        "worker_info",
        "worker_list",
        "workflow_get_definition",
        "workflow_history",
        "workflow_list_definitions",
        "workflow_list_runs",
        "workflow_status",
    };
    var n: usize = 0;
    for (0..proto.MAX_OPCODES) |c| {
        const info = of(@intCast(c)) orelse continue;
        if (info.capability != null) continue;
        const name = std.enums.tagName(proto.OpCode, @fromBackingInt(@as(u16, @intCast(c)))).?;
        const listed = for (expect) |e| {
            if (std.mem.eql(u8, e, name)) break true;
        } else false;
        errdefer std.debug.print("op {s}: {t}\n", .{ name, info.class });
        try std.testing.expectEqual(listed, info.class == .read);
        n += @intFromBool(listed);
    }
    try std.testing.expectEqual(expect.len, n);
}

test "op class: the ops with no capability, open to a namespace's tenant, are exactly these" {
    const expect = [_][]const u8{
        "system_walk_page",
        "system_holds_run",
        "system_runs_page",
        "system_history_quota",
        "kv_put",
        "kv_get",
        "kv_mget",
        "kv_delete",
        "kv_scan",
        "kv_history",
        "kv_incr",
        "kv_json_get",
        "kv_json_set",
        "kv_json_del",
        "kv_begin_txn",
        "kv_commit_txn",
        "kv_rollback_txn",
        "kv_expire",
        "kv_exists",
        "stream_append",
        "stream_read",
        "stream_trim",
        "stream_info",
        "stream_list",
        "stream_create",
        "stream_alter",
        "stream_delete",
        "stream_group_create",
        "stream_group_join",
        "stream_group_leave",
        "stream_group_read",
        "stream_group_ack",
        "stream_group_claim",
        "stream_group_pending",
        "stream_group_configure_sweeper",
        "stream_group_nack",
        "stream_group_touch",
        "stream_group_info",
        "stream_group_delete",
        "stream_group_list",
        "stream_group_members",
        "stream_group_steal",
        "stream_group_dlq_list",
        "stream_group_dlq_requeue",
        "stream_group_dlq_delete",
        "queue_enqueue",
        "queue_stats",
        "queue_purge",
        "queue_peek",
        "queue_dequeue",
        "queue_complete",
        "queue_fail",
        "queue_touch",
        "queue_dlq_list",
        "queue_dlq_requeue",
        "queue_dlq_delete",
        "queue_list",
        "ts_write",
        "ts_read",
        "ts_query",
        "ts_floql",
        "ts_list",
        "ts_delete",
        "ts_retention",
        "ts_info",
        "action_register",
        "action_invoke",
        "action_status",
        "action_list",
        "action_list_runs",
        "action_delete",
        "action_await",
        "action_complete",
        "action_fail",
        "action_touch",
        "action_deliver",
        "action_info",
        "action_history",
        "action_run_delete",
        "action_runs_delete",
        "worker_register",
        "worker_heartbeat",
        "worker_deregister",
        "worker_list",
        "worker_info",
        "worker_drain",
        "workflow_create",
        "workflow_start",
        "workflow_signal",
        "workflow_cancel",
        "workflow_status",
        "workflow_history",
        "workflow_list_runs",
        "workflow_get_definition",
        "workflow_disable",
        "workflow_enable",
        "workflow_list_definitions",
        "workflow_run_delete",
        "workflow_runs_delete",
        "processing_submit",
        "processing_stop",
        "processing_cancel",
        "processing_status",
        "processing_list",
        "processing_remove",
    };
    var got: std.ArrayListUnmanaged([]const u8) = .empty;
    defer got.deinit(std.testing.allocator);
    inline for (@typeInfo(proto.OpCode).@"enum".field_names) |name| {
        if (of(@backingInt(@field(proto.OpCode, name))).?.capability == null) try got.append(std.testing.allocator, name);
    }
    try std.testing.expectEqual(expect.len, got.items.len);
    for (expect, got.items) |e, g| try std.testing.expectEqualStrings(e, g);
}
