//! Who may run an op, decided once. Every path that runs a request — a
//! client's, one forwarded from another shard or node, a write held for a
//! leader, a walk across shards — gets an `Authorized` from `authorize`
//! before anything runs, and the dispatcher runs nothing without one.

const std = @import("std");
const proto = @import("../protocol/proto.zig");
const table = @import("../protocol/table.zig");
const op_class = @import("../protocol/op_class.zig");

/// Who is asking, as the shard its client is on judged its key.
pub const Principal = @import("../access/asker.zig").Asker;

/// Where a request came from, which decides the checks it has already had.
pub const Origin = enum {
    /// A client's socket.
    client,
    /// The node's admin socket: a Unix socket only its owner may connect
    /// to, so the host's file permission is the check.
    admin,
    /// Another shard of this node, which routed it.
    shard,
    /// Another node, which forwarded its client's request to its leader
    /// here.
    peer,
    /// The same, for a request that came in on that node's admin socket.
    peer_admin,
    /// A request this node held, and took from its own client or another
    /// shard.
    held,
    /// The same, from an admin socket.
    held_admin,

    /// Whether it first came in on an admin socket. Kept through every
    /// forward and hold, so where a request has been never adds to what it
    /// may do.
    pub fn isAdmin(o: Origin) bool {
        return switch (o) {
            .admin, .peer_admin, .held_admin => true,
            .client, .shard, .peer, .held => false,
        };
    }

    pub fn fromPeer(o: Origin) bool {
        return o == .peer or o == .peer_admin;
    }

    /// What a request from here is once this node has held it.
    pub fn whenHeld(o: Origin) Origin {
        return if (o.isAdmin()) .held_admin else .held;
    }
};

/// Proof that `op` was authorized for `principal`. Only `authorize` makes
/// one; a test checks no other file does.
pub const Authorized = struct {
    op: u16,
    principal: Principal,
    origin: Origin,
    seal: Seal,
};

const Seal = struct { by_authorize: void = {} };

pub const Refused = struct {
    status: proto.StatusCode,
    refusal: proto.Refusal,
};

/// What keeps a node from judging keys: every shard goes by shard 0's table.
pub const KeysWait = enum {
    /// It just started, or a key was just taken away.
    moment,
    /// Shard 0 waits for its group's leader.
    catching_up,
    /// Shard 0 is offline, halted, or out of its group: until an operator
    /// repairs or restarts it.
    offline,
    halted,
    diverged,

    /// Told to a client whose key is not judged, so never what is wrong with
    /// the data, nor the command that repairs it: those are in the log.
    fn message(w: KeysWait) []const u8 {
        return switch (w) {
            .moment => "unavailable: the server can't check keys just now, as it just started or one was just taken away; this request was not run — retry",
            .catching_up => "unavailable: this node restarted and is catching up with its group's leader, and can't check keys until then; this request was not run — retry",
            .offline => "unavailable: the server can't check keys, as shard 0 is offline on this node: the server's log says how to repair it; this request was not run",
            .halted => "unavailable: the server can't check keys, as shard 0 has halted on this node: the server's log says why; this request was not run",
            .diverged => "unavailable: the server can't check keys, as shard 0 has stopped taking part in its group on this node: the server's log says why; use another node; this request was not run",
        };
    }

    /// Clients send a request again by themselves for `keys_behind`, and not
    /// for a shard that waits for its operator.
    fn reason(w: KeysWait) proto.Reason {
        return switch (w) {
            .moment, .catching_up => .keys_behind,
            .offline, .halted, .diverged => .shard_halted,
        };
    }
};

/// What a shard makes of a request's key, for that request.
pub const KeySays = union(enum) {
    /// Its key lets it in, or it needs none.
    yes,
    /// One is asked for and none was sent.
    no_key: struct {
        /// The client is on this machine, so `--dev` may be what it wants.
        loopback: bool = false,
    },
    /// Not known, revoked, disabled, denied, or another key's secret: the
    /// client isn't told which. Its id, 0 where that isn't known.
    bad_key: u64,
    /// No grant covers the namespace.
    no_namespace,
    /// One does, at too low a role.
    role_too_low,
    /// This shard can't judge keys just now. The key may be good.
    behind: KeysWait,
    /// This node doesn't know the key, but another of its cluster may have
    /// just made it.
    not_visible,
};

/// The refusal `says` is, for an op that acts on a namespace; null when it
/// lets the request in. Its message is valid until the thread's next call.
pub fn keyRefusal(says: KeySays) ?Refused {
    const S = struct {
        threadlocal var buf: [96]u8 = undefined;
    };
    const status: proto.StatusCode, const reason: proto.Reason, const message: []const u8 = switch (says) {
        .yes => return null,
        .no_key => |of| .{ .unauthorized, .no_key, if (of.loopback) NO_KEY_MESSAGE ++ NO_KEY_LOOPBACK else NO_KEY_MESSAGE },
        .bad_key => |id| .{ .unauthorized, .bad_key, if (id == 0) "this key isn't accepted by this server: ask an admin for a new key" else std.fmt.bufPrint(&S.buf, "key {d} isn't accepted by this server: ask an admin for a new key", .{id}) catch unreachable },
        // Never whether the namespace exists: the key may not know that.
        .no_namespace => .{ .no_namespace, .not_found, "namespace not found, or this key has no role on it" },
        .role_too_low => .{ .forbidden, .role_too_low, "this key's role on the namespace is too low for this op: ask an admin for a higher one" },
        .behind => |why| .{ .unavailable, why.reason(), why.message() },
        .not_visible => .{ .unavailable, .key_not_visible, "unavailable: this node doesn't know the key; one made a moment ago through another node can take a moment to be seen here — retry, and check the key if that goes on" },
    };
    return .{ .status = status, .refusal = .{ .reason = reason, .ran = .no, .message = message } };
}

/// `keyRefusal` for namespace `ns`, which a definition reads and the request
/// itself doesn't name: it says which one.
pub fn readRefusal(says: KeySays, ns: []const u8) ?Refused {
    const S = struct {
        threadlocal var buf: [READS_NAMESPACE.len + @import("../protocol/limits.zig").MAX_NAMESPACE_NAME]u8 = undefined;
    };
    var r = keyRefusal(says) orelse return null;
    if (says == .no_namespace) r.refusal.message = std.fmt.bufPrint(&S.buf, READS_NAMESPACE, .{ns}) catch r.refusal.message;
    return r;
}

const READS_NAMESPACE = @import("../protocol/names.zig").DEFINITION_READS ++ "{s}': not found, or this key has no role on it";

const NO_KEY_MESSAGE = "this server needs an API key (CLI: flo auth login --key-file <file>; programs: set FLO_API_KEY)";
const NO_KEY_LOOPBACK = " (local development? restart with flo server start --dev)";

/// Whether op `op` from `origin` runs only for a key that lets it in. Not
/// one that any client may run, one served on the admin socket alone or
/// between shards alone, nor one no handler serves: those are answered the
/// same with a key or without. But a create that one shard asks another for
/// is for a client's write, and is for good.
pub fn needsKey(op: u16, origin: Origin) bool {
    const info = op_class.of(op) orelse return false;
    if (internalFromClient(op, origin)) return false;
    return info.capability == null or op == @backingInt(proto.OpCode.namespace_ensure);
}

/// Whether `principal` may run `req`, by its op's capability and by what
/// this shard says of its key. The namespace catalog, the node's own state
/// and membership, and who may use the node run only for a request that
/// first came in on an admin socket, this node's or the one that forwarded
/// it here, whatever the key.
pub fn authorize(principal: Principal, origin: Origin, says: KeySays, req: proto.Request) union(enum) { ok: Authorized, refused: Refused } {
    // A code with no class has no handler either (a test over the shard's
    // registrations holds that), so it is answered as an unknown op, which
    // is what a newer client needs from an older node.
    const capability = if (op_class.of(req.header.op_code)) |info| info.capability else null;
    if (capability) |c| switch (c) {
        // An internal op from a client is answered as unknown, by
        // `internalFromClient`, wherever that would be answered.
        .open, .internal => {},
        .operator, .node_admin, .access => if (!origin.isAdmin())
            return .{ .refused = .{ .status = .unauthorized, .refusal = .{ .reason = .admin_only, .ran = .no, .message = ADMIN_ONLY_MESSAGE } } },
    };
    if (needsKey(req.header.op_code, origin)) if (keyRefusal(says)) |r| return .{ .refused = r };
    return .{ .ok = .{ .op = req.header.op_code, .principal = principal, .origin = origin, .seal = .{} } };
}

/// The refusal of an op no handler serves: the dispatcher's for an unknown
/// code, and an internal op's from a client (`Shard.dispatchLocal`). Its
/// message is valid until the thread's next call.
pub fn unknownOp(op: u16) Refused {
    const S = struct {
        threadlocal var buf: [32]u8 = undefined;
    };
    const message = std.fmt.bufPrint(&S.buf, "unknown op 0x{x}", .{op}) catch unreachable;
    return .{ .status = .bad_request, .refusal = .{ .reason = .unknown_op, .ran = .no, .message = message } };
}

/// An op only another shard or node sends, from a client's socket or the
/// admin socket: answered exactly as an unknown op, wherever that would be
/// answered, so the client port says nothing of what peers send.
pub fn internalFromClient(op: u16, origin: Origin) bool {
    return table.isInternal(op) and (origin == .client or origin == .admin);
}

pub const ADMIN_ONLY_MESSAGE = "unauthorized: this op is served only on the node's admin socket (admin.sock in its data directory, unless [admin] socket places it elsewhere); run the command on the node itself";

/// What makes an Authorized without `authorize`, or reaches a handler
/// around `Dispatcher.dispatch`: matched with whitespace removed, so
/// spacing doesn't hide one. These are checked everywhere but run.zig; past
/// them, the name `Authorized` may appear only in the files that pass one
/// along, and the handler table only in the dispatcher.
const forgeries = [_][]const u8{
    ".seal=",
    "Seal{.",
    "Authorized{.",
    "Authorized=undefined",
    "Authorized,undefined",
    "zeroes(run.Authorized)",
    "zeroes(run_mod.Authorized)",
    "zeroes(Authorized)",
    "zeroInit(",
    "bytesToValue(run.Authorized",
    "bytesToValue(run_mod.Authorized",
    "bytesToValue(Authorized",
};

/// What a file may touch: run.zig makes Authorized values; dispatcher.zig
/// and shard.zig take and pass them; only dispatcher.zig holds the handler
/// table.
const Allowed = struct { authorized: bool, handlers: bool };

fn allowedFor(path: []const u8) Allowed {
    const dispatcher = std.mem.eql(u8, path, "src/node/dispatcher.zig");
    return .{
        .authorized = dispatcher or std.mem.eql(u8, path, "src/node/shard.zig"),
        .handlers = dispatcher,
    };
}

/// The line of the first forgery in `source`, or null.
fn forgery(allocator: std.mem.Allocator, source: []const u8, allowed: Allowed) !?usize {
    const dense = try allocator.alloc(u8, source.len);
    defer allocator.free(dense);
    const at = try allocator.alloc(u32, source.len);
    defer allocator.free(at);
    var n: usize = 0;
    for (source, 0..) |c, i| {
        if (c == ' ' or c == '\t' or c == '\n' or c == '\r') continue;
        dense[n] = c;
        at[n] = @intCast(i);
        n += 1;
    }
    const text = dense[0..n];
    for (forgeries) |needle| if (std.mem.indexOf(u8, text, needle)) |k| return lineOf(source, at[k]);
    if (!allowed.handlers) {
        if (word(text, ".handlers")) |k| return lineOf(source, at[k]);
        // `@field(d, "handlers")` reaches the table by name.
        if (std.mem.indexOf(u8, text, "\"handlers\"")) |k| return lineOf(source, at[k]);
    }
    if (!allowed.authorized) {
        // An alias, an @as, any spelling: the name itself is the tell.
        if (word(text, "Authorized")) |k| return lineOf(source, at[k]);
    }
    return null;
}

/// Where `name` first occurs not followed by more of an identifier.
fn word(text: []const u8, name: []const u8) ?usize {
    var from: usize = 0;
    while (std.mem.indexOfPos(u8, text, from, name)) |k| : (from = k + 1) {
        const before_ok = k == 0 or !(std.ascii.isAlphanumeric(text[k - 1]) or text[k - 1] == '_') or name[0] == '.';
        const after = k + name.len;
        const after_ok = after == text.len or !(std.ascii.isAlphanumeric(text[after]) or text[after] == '_');
        if (before_ok and after_ok) return k;
    }
    return null;
}

fn lineOf(source: []const u8, index: usize) usize {
    return std.mem.count(u8, source[0..index], "\n") + 1;
}

test "run: each way of forging an Authorized or skipping dispatch is caught" {
    const a = std.testing.allocator;
    const nobody: Allowed = .{ .authorized = false, .handlers = false };
    const shard: Allowed = .{ .authorized = true, .handlers = false };
    const dispatcher: Allowed = .{ .authorized = true, .handlers = true };
    // Caught even in the files that may pass an Authorized along.
    const forged_anywhere = [_][]const u8{
        "const x: run.Authorized = .{ .op = 1, .principal = .nobody, .origin = .client, .seal = .{} };",
        "x.seal= .{};",
        "var x: run.Authorized = undefined;",
        "var x: Authorized=   undefined;",
        "const x = std.mem.zeroes( run.Authorized );",
        "const x = run.Authorized { .op = 1 };",
        "const x = std.mem.zeroInit(run.Authorized, .{});",
        "const x = @as(run.Authorized, undefined);",
        "const x = std.mem.bytesToValue(run_mod.Authorized, &buf);",
    };
    for (forged_anywhere) |src| {
        try std.testing.expect((try forgery(a, src, nobody)) != null);
        try std.testing.expect((try forgery(a, src, shard)) != null);
    }
    // Caught outside the files that pass one along: any mention of the name,
    // and any reach for the handler table.
    const forged_elsewhere = [_][]const u8{
        "const A = run.Authorized;\nvar x: A = undefined;",
        "fn f() run.Authorized {\n    return x;\n}",
        "shard.dispatcher.handlers[op].?(s, c, req);",
        "const h = d.handlers;",
        "const h = @field(d, \"handlers\");",
    };
    for (forged_elsewhere) |src| try std.testing.expect((try forgery(a, src, nobody)) != null);

    try std.testing.expectEqual(@as(?usize, null), try forgery(a, "self.handlers[idx] = handler; const h = @field(self, \"handlers\");", dispatcher));
    try std.testing.expect((try forgery(a, "const h = d.handlers;", shard)) != null);
    try std.testing.expectEqual(@as(?usize, null), try forgery(a, "const auth = run.authorize(.nobody, .client, .yes, req).ok; d.handlers_count += 1;", nobody));
    try std.testing.expectEqual(@as(?usize, null), try forgery(a, "fn dispatchLocal(auth: run_mod.Authorized) void {\n    return x;\n}\nw.commit_index_at_seal = 1;", shard));
    try std.testing.expectEqual(@as(?usize, 3), try forgery(a, "a\nb\nx.seal = y;", nobody));
}

test "run: no file but this one makes an Authorized, and none but the dispatcher touches its handlers" {
    const stdx = @import("stdx");
    const a = std.testing.allocator;
    var stack: std.ArrayListUnmanaged([]const u8) = .empty;
    defer {
        for (stack.items) |p| a.free(p);
        stack.deinit(a);
    }
    try stack.append(a, try a.dupe(u8, "src"));
    var i: usize = 0;
    var files: usize = 0;
    var found: usize = 0;
    while (i < stack.items.len) : (i += 1) {
        const dir_path = stack.items[i];
        var dir = try stdx.fs.openDir(dir_path, .{ .iterate = true });
        defer stdx.fs.closeDir(dir);
        var it = dir.iterate();
        while (try it.next(stdx.io.instance())) |entry| {
            const path = try std.fs.path.join(a, &.{ dir_path, entry.name });
            if (entry.kind == .directory) {
                try stack.append(a, path);
                continue;
            }
            defer a.free(path);
            if (!std.mem.endsWith(u8, entry.name, ".zig") or std.mem.eql(u8, path, "src/node/run.zig")) continue;
            const source = try stdx.fs.readFileAlloc(a, path, 4 << 20);
            defer a.free(source);
            files += 1;
            if (try forgery(a, source, allowedFor(path))) |line| {
                std.debug.print("{s}:{d}: forges an Authorized or reaches a handler around dispatch; use run.authorize and Dispatcher.dispatch\n", .{ path, line });
                found += 1;
            }
        }
    }
    try std.testing.expectEqual(@as(usize, 0), found);
    try std.testing.expect(files > 100);
}

test "run: the namespace catalog and the node's state run only for a request that came in on an admin socket, wherever it went since" {
    for ([_]proto.OpCode{ .namespace_create, .namespace_delete, .namespace_list, .namespace_info, .namespace_alter, .cluster_status, .cluster_members, .cluster_promote, .cluster_remove, .cluster_repair_skip }) |op| {
        errdefer std.debug.print("op {s}\n", .{@tagName(op)});
        const req: proto.Request = .{ .header = proto.RequestHeader.init(op, 1), .namespace = "", .key = "orders", .value = "" };
        inline for (.{ Origin.admin, Origin.peer_admin, Origin.held_admin }) |o| try std.testing.expect(authorize(.nobody, o, .yes, req) == .ok);
        inline for (.{ Origin.client, Origin.shard, Origin.peer, Origin.held }) |o| {
            const r = authorize(.nobody, o, .yes, req).refused;
            try std.testing.expectEqual(proto.StatusCode.unauthorized, r.status);
            try std.testing.expectEqual(proto.Reason.admin_only, r.refusal.reason);
            try std.testing.expectEqualStrings(ADMIN_ONLY_MESSAGE, r.refusal.message);
        }
    }
    // Liveness, and what a shard asks shard 0 for, aren't the catalog.
    for ([_]proto.OpCode{ .ping, .namespace_ensure, .namespace_published }) |op| {
        const req: proto.Request = .{ .header = proto.RequestHeader.init(op, 1), .namespace = "", .key = "", .value = "" };
        inline for (@typeInfo(Origin).@"enum".field_names) |name| try std.testing.expect(authorize(.nobody, @field(Origin, name), .yes, req) == .ok);
    }
}

/// Every kind of principal a request may carry. A new one fails the count
/// until it is listed here, so the access tests below cover it too.
const every_principal = blk: {
    const list = [_]Principal{ .nobody, .admin, .system, .{ .is = .{ .unsettled = 7 } }, .{ .is = .{ .known = .{ .principal = 3, .key = 7 } }, .seen = 1, .home = .yes } };
    if (@typeInfo(Principal.Is).@"union".field_names.len != list.len) @compileError("a new kind of principal: list one of each in run.every_principal");
    break :blk list;
};

test "run: who may use the node is managed only by a request that came in on an admin socket, whatever the principal and wherever it went since" {
    const access_ops = [_]proto.OpCode{ .auth_principal_create, .auth_principal_disable, .auth_principal_enable, .auth_principal_delete, .auth_key_create, .auth_key_revoke, .auth_key_delete, .auth_grant, .auth_ungrant, .auth_list, .auth_would_deny, .auth_deny_key };
    var n: usize = 0;
    for (0..proto.MAX_OPCODES) |c| if (op_class.of(@intCast(c))) |info| if (info.capability == .access) {
        n += 1;
    };
    try std.testing.expectEqual(access_ops.len, n);
    for (access_ops) |op| {
        errdefer std.debug.print("op {s}\n", .{@tagName(op)});
        try std.testing.expectEqual(op_class.Capability.access, op_class.of(@backingInt(op)).?.capability.?);
        const req: proto.Request = .{ .header = proto.RequestHeader.init(op, 1), .namespace = "", .key = "ci", .value = "" };
        for (every_principal) |p| {
            inline for (.{ Origin.admin, Origin.peer_admin, Origin.held_admin }) |o| try std.testing.expect(authorize(p, o, .yes, req) == .ok);
            // A grant is authority over namespaces' data: no principal, an
            // admin of every namespace included, holds this on a client's
            // socket, or by way of another shard, another node or a hold.
            inline for (.{ Origin.client, Origin.shard, Origin.peer, Origin.held }) |o| {
                const r = authorize(p, o, .yes, req).refused;
                try std.testing.expectEqual(proto.StatusCode.unauthorized, r.status);
                try std.testing.expectEqual(proto.Reason.admin_only, r.refusal.reason);
            }
        }
    }
}

test "run: holding a request keeps whether it came in on an admin socket, and never adds it" {
    inline for (@typeInfo(Origin).@"enum".field_names) |name| {
        const o = @field(Origin, name);
        try std.testing.expectEqual(o.isAdmin(), o.whenHeld().isAdmin());
    }
}

test "run: across the whole cluster page, nothing is open to a client" {
    // The cluster ops (0x030–0x04F) are hand-coded, classed in op_class;
    // a new one without a capability doesn't compile. Walk the page so one
    // given anything but node_admin fails this test.
    var op: u16 = 0x030;
    while (op <= 0x04F) : (op += 1) {
        var h = proto.RequestHeader.init(.cluster_status, 1);
        h.op_code = op;
        const req: proto.Request = .{ .header = h, .namespace = "", .key = "", .value = "" };
        if (op_class.of(op) != null) {
            // The cluster's state, membership or the repair: refused from a
            // client, carried from an admin socket.
            try std.testing.expectEqual(op_class.Capability.node_admin, op_class.of(op).?.capability.?);
            const r = authorize(.nobody, .client, .yes, req).refused;
            try std.testing.expectEqual(proto.Reason.admin_only, r.refusal.reason);
            inline for (.{ Origin.admin, Origin.peer_admin, Origin.held_admin }) |o|
                try std.testing.expect(authorize(.nobody, o, .yes, req) == .ok);
        } else {
            // No class, so it must be an *unused* code: OpCode is
            // non-exhaustive, so `tagName` (not `fromInt`) tells a declared op
            // from a bare value. The gate passes an unused code; dispatch
            // answers it as unknown.
            try std.testing.expect(std.enums.tagName(proto.OpCode, @fromBackingInt(op)) == null);
            try std.testing.expect(authorize(.nobody, .client, .yes, req) == .ok);
        }
    }
}

test "run: a namespace's op runs only for a key that lets it in; any other op is answered alike whatever the key" {
    const no = [_]struct { KeySays, proto.StatusCode, proto.Reason }{
        .{ .{ .no_key = .{} }, .unauthorized, .no_key },
        .{ .{ .no_key = .{ .loopback = true } }, .unauthorized, .no_key },
        .{ .{ .bad_key = 0 }, .unauthorized, .bad_key },
        .{ .{ .bad_key = std.math.maxInt(u64) }, .unauthorized, .bad_key },
        .{ .no_namespace, .no_namespace, .not_found },
        .{ .role_too_low, .forbidden, .role_too_low },
        .{ .{ .behind = .moment }, .unavailable, .keys_behind },
        .{ .{ .behind = .offline }, .unavailable, .shard_halted },
        .{ .not_visible, .unavailable, .key_not_visible },
    };
    for (0..proto.MAX_OPCODES) |c| inline for (.{ Origin.client, Origin.shard, Origin.held, Origin.peer }) |o| {
        errdefer std.debug.print("op 0x{x} from {t}\n", .{ c, o });
        var h = proto.RequestHeader.init(.ping, 1);
        h.op_code = @intCast(c);
        const req: proto.Request = .{ .header = h, .namespace = "orders", .key = "k", .value = "" };
        const with = authorize(.nobody, o, .yes, req);
        for (no) |n| {
            const got = authorize(.nobody, o, n[0], req);
            if (needsKey(h.op_code, o)) {
                try std.testing.expect(with == .ok);
                try std.testing.expectEqual(n[1], got.refused.status);
                try std.testing.expectEqual(n[2], got.refused.refusal.reason);
                try std.testing.expectEqual(proto.Ran.no, got.refused.refusal.ran);
            } else {
                try std.testing.expectEqual(with == .ok, got == .ok);
                if (with == .refused) try std.testing.expectEqual(with.refused.refusal.reason, got.refused.refusal.reason);
            }
        }
    };
    // The way out on a developer's machine is named only there.
    try std.testing.expect(std.mem.indexOf(u8, keyRefusal(.{ .no_key = .{ .loopback = true } }).?.refusal.message, "--dev") != null);
    try std.testing.expect(std.mem.indexOf(u8, keyRefusal(.{ .no_key = .{} }).?.refusal.message, "--dev") == null);
}
