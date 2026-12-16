//! The ops on principals, keys and grants (`protocol/access_ops.zig`): they
//! run on shard 0 and only for the admin socket, which `run.authorize`
//! checks. The leader picks every id, so no client names one it could take
//! from another.
//!
//! Each change is answered once every shard of this node judges requests by
//! it (`waits.zig`), so a key handed out works, and a revoked one is
//! refused, from the answer on. That is a promise about this node alone.
//!
//! No line here logs a key's hash, and a secret never reaches the server.

const std = @import("std");
const stdx = @import("stdx");
const proto = @import("../protocol/proto.zig");
const ae = @import("../protocol/access_entries.zig");
const access_ops = @import("../protocol/access_ops.zig");
const entry_mod = @import("../storage/ual/entry.zig");
const persistence = @import("../storage/persistence.zig");
const table_run = @import("../node/table_run.zig");
const dispatcher_mod = @import("../node/dispatcher.zig");
const Shard = @import("../node/shard.zig").Shard;
const Connection = @import("../node/connection.zig").Connection;
const ReplyTo = @import("../node/reply_to.zig").ReplyTo;
const ReadView = @import("../contract/view.zig").ReadView;
const ns_machine = @import("../namespace/machine.zig");
const machine = @import("machine.zig");
const hub_mod = @import("hub.zig");
const waits_mod = @import("waits.zig");
const mint_mod = @import("mint.zig");

const Request = proto.Request;
const Result = persistence.Result;
const Outcome = table_run.Outcome;
const Refused = table_run.Refused;
const Changed = access_ops.Changed;
/// What a create answers: `auth.key.create`'s is the same record.
const Created = access_ops.op("auth.principal.create").response;
const ListResponse = access_ops.op("auth.list").response;

/// A client waiting for its change to reach every shard.
pub const Reply = struct {
    reply_to: ReplyTo,
    request_id: u64,
    /// The id a create gave, or 0 for a change that answers none.
    id: u64,
    /// The grant to remove isn't there: refused so, rather than answered.
    no_grant: bool = false,
};

pub const AccessHandler = struct {
    /// The next ids this leader would give, when past the rows': creates it
    /// proposed may not have applied yet.
    next_principal_id: u64 = 0,
    next_key_id: u64 = 0,
    /// The last entry whose apply moved the removal fence.
    fence_moved_at: u64 = 0,
    waits: waits_mod.Waits(Reply) = .{},
    /// Changes proposed and not yet applied, whose answers may join `waits`.
    parked: u32 = 0,
    /// The first admin key, on a node that may make one.
    mint: mint_mod.Mint = .{},
    /// What a list page is built in, kept between lists.
    list_buf: ?*ListBuf = null,

    const ListBuf = struct {
        principals: [ListResponse.field_list[0].T.byte_bound.?]u8,
        keys: [ListResponse.field_list[2].T.byte_bound.?]u8,
        grants: [access_ops.Grants.max_size]u8,
    };

    /// The most changes under way or waiting at once. A create sent again
    /// waits without logging anything, so no cap on the log bounds these.
    /// Only these ops count: other writes can't keep an admin from a revoke.
    pub const MAX_WAITING: usize = 1024;

    /// Those still waiting were answered at `stopping`; a shard that never
    /// ran its stop drops them here.
    pub fn deinit(self: *AccessHandler, gpa: std.mem.Allocator, hub: *hub_mod.Hub) void {
        const Drop = struct {
            pub fn waitStopped(_: @This(), _: Reply) void {}
        };
        self.waits.takeAll(hub, Drop{});
        self.waits.deinit(gpa);
        if (self.list_buf) |b| gpa.destroy(b);
    }

    pub fn register(d: *dispatcher_mod.Dispatcher) void {
        inline for (.{
            .{ "auth.principal.create", proto.OpCode.auth_principal_create, runPrincipalCreate },
            .{ "auth.principal.disable", proto.OpCode.auth_principal_disable, runDisable },
            .{ "auth.principal.enable", proto.OpCode.auth_principal_enable, runEnable },
            .{ "auth.principal.delete", proto.OpCode.auth_principal_delete, runPrincipalDelete },
            .{ "auth.key.create", proto.OpCode.auth_key_create, runKeyCreate },
            .{ "auth.key.revoke", proto.OpCode.auth_key_revoke, runKeyRevoke },
            .{ "auth.key.delete", proto.OpCode.auth_key_delete, runKeyDelete },
            .{ "auth.grant", proto.OpCode.auth_grant, runGrant },
            .{ "auth.ungrant", proto.OpCode.auth_ungrant, runUngrant },
            .{ "auth.list", proto.OpCode.auth_list, runList },
        }) |o| {
            d.register(o[1], table_run.handler(o[0], AccessHandler, o[2]));
            d.setShardRoute(o[1], toShard0);
        }
    }

    fn toShard0(_: Request) ?u16 {
        return 0;
    }

    /// This node stopped leading: creates it proposed may be cut, and the
    /// next leader gives ids of its own.
    pub fn stoppedLeading(self: *AccessHandler) void {
        self.next_principal_id = 0;
        self.next_key_id = 0;
        self.mint.stoppedLeading();
    }

    pub const Error = error{ OutOfMemory, NotReady, TooManyWaiting, NoPrincipal, NoKey, LeaderUnknown, WritesStopped, TooManyProposals, Internal };

    pub fn refusal(err: Error) Refused {
        return switch (err) {
            error.OutOfMemory => refused(.internal_error, .internal, "internal error: out of memory"),
            error.NotReady => refused(.unavailable, .leader_unknown, "unavailable: a new leader is catching up; nothing was changed — retry"),
            error.TooManyWaiting => refused(.overloaded, .too_many_waiters, "overloaded: too many key and grant changes under way; nothing was changed — retry"),
            error.NoPrincipal => refused(.not_found, .not_found, "no such principal"),
            error.NoKey => refused(.not_found, .not_found, "no such key"),
            error.LeaderUnknown => refused(.unavailable, .leader_unknown, persistence.failureMessage(error.NotLeader, "")),
            error.WritesStopped => refused(.unavailable, .writes_stopped, persistence.failureMessage(error.WritesStopped, "")),
            error.TooManyProposals => refused(.overloaded, .too_many_proposals, persistence.failureMessage(error.Overloaded, "")),
            error.Internal => refused(.internal_error, .internal, "internal error: the request couldn't be run"),
        };
    }

    fn refused(status: proto.StatusCode, reason: proto.Reason, message: []const u8) Refused {
        return .{ .status = status, .refusal = .{ .reason = reason, .ran = .no, .message = message } };
    }

    // ── Changes ─────────────────────────────────────────────────────────
    // Each checks what the applier will, so a request that can't succeed
    // writes nothing to the log. The applier stays the authority: what
    // another entry changes in between, it refuses.

    /// Shard 0's rows, on a leader that has applied everything its
    /// predecessors committed: before that it could give an id already
    /// taken, or miss the principal a request names.
    fn ready(shard: *Shard) Error!ReadView {
        std.debug.assert(shard.id == 0);
        if (shard.access_hub == null or !shard.raft_node.leaderReady()) return error.NotReady;
        const self = &shard.access_handler;
        if (self.waits.items.items.len + self.parked >= MAX_WAITING) return error.TooManyWaiting;
        return rows(shard);
    }

    fn rows(shard: *Shard) ReadView {
        return .{ .store = &shard.defaultPartition().store };
    }

    fn propose(shard: *Shard, comptime P: type, t: entry_mod.EntryType, v: P.Value) Error!persistence.ProposeResult {
        var buf: [P.max_size]u8 = undefined;
        const payload = P.encodeInto(&buf, v) catch return error.Internal;
        return shard.raft_node.propose(t, entry_mod.Flags.NONE, payload) catch |err| switch (err) {
            error.NotLeader => error.LeaderUnknown,
            error.WritesStopped => error.WritesStopped,
            error.Overloaded => error.TooManyProposals,
            error.OutOfMemory => error.OutOfMemory,
            else => error.Internal,
        };
    }

    /// The first admin's entry, which no client asks for. Its principal's
    /// id comes from the allocator every principal's does.
    pub fn proposeInit(shard: *Shard, key_id: u64, sha256: []const u8) Error!persistence.ProposeResult {
        const self = &shard.access_handler;
        const id = @max(machine.meta(rows(shard)).next_principal_id, self.next_principal_id);
        const p = try propose(shard, ae.AuthInit, .access_auth_init, .{ .principal_id = id, .key_id = key_id, .sha256 = sha256 });
        self.next_principal_id = id + 1;
        return p;
    }

    /// A proposed change, counted until its entry's answer runs or the
    /// table answers for it.
    fn park(shard: *Shard, proposed: persistence.ProposeResult, answer: Shard.AnswerFn, refusedAtApply: ?Shard.AnswerFn) table_run.Park {
        shard.access_handler.parked += 1;
        return .{ .proposed = proposed, .answer = answer, .refused = refusedAtApply, .may_defer = true, .release = unparked };
    }

    fn unparked(shard: *Shard, _: u64) void {
        shard.access_handler.parked -= 1;
    }

    fn change(shard: *Shard, comptime P: type, t: entry_mod.EntryType, v: P.Value) Error!Outcome(Changed) {
        return .{ .park = park(shard, try propose(shard, P, t, v), changed, changeRefused) };
    }

    fn runPrincipalCreate(shard: *Shard, _: *Connection, req: Request, grants: access_ops.Grants.Value) Error!Outcome(Created) {
        const read = try ready(shard);
        const self = &shard.access_handler;
        if (ns_machine.nameRefusal(req.key)) |why| return .{ .refused = refused(.bad_request, .malformed, why) };
        if (std.mem.eql(u8, req.key, machine.ADMIN_NAME)) return .{ .refused = refused(.bad_request, .reserved_key, "the name admin is kept for the first admin") };
        if (machine.principalByName(read, req.key) != null) return .{ .refused = refused(.conflict, .condition_failed, "a principal with this name exists") };
        var it = grants.iterator();
        while (it.next() catch return error.Internal) |g| if (machine.patternRefusal(g.pattern)) |why| return .{ .refused = refused(.bad_request, .malformed, why) };
        const m = machine.meta(read);
        if (m.principals >= machine.MAX_PRINCIPALS) return .{ .refused = refused(.limit, .out_of_range, "the most principals exist") };
        const id = @max(m.next_principal_id, self.next_principal_id);
        const proposed = try propose(shard, ae.PrincipalCreate, .access_principal_create, .{ .principal_id = id, .name = req.key, .grants = grants });
        self.next_principal_id = id + 1;
        return .{ .park = park(shard, proposed, created, null) };
    }

    /// A create is retried with the same secret when its answer was lost,
    /// so a secret that already has a key answers that key.
    fn runKeyCreate(shard: *Shard, conn: *Connection, req: Request, sha256: []const u8) Error!Outcome(Created) {
        const read = try ready(shard);
        const self = &shard.access_handler;
        if (sha256.len != 32) return .{ .refused = refused(.bad_request, .malformed, "a key's hash is 32 bytes") };
        const owner = machine.principalByName(read, req.key) orelse return error.NoPrincipal;
        if (machine.keyByHash(read, sha256)) |id| switch (existing(read, id, owner)) {
            .live => |index| {
                self.hold(shard, conn, req.header.request_id, index, false, id);
                return .wait;
            },
            .refused => |r| return .{ .refused = r },
        };
        const m = machine.meta(read);
        if (m.keys >= machine.MAX_KEYS) return .{ .refused = refused(.limit, .out_of_range, "4096 keys exist, revoked ones included; delete a revoked key to make room") };
        const id = @max(m.next_key_id, self.next_key_id);
        const proposed = try propose(shard, ae.KeyCreate, .access_key_create, .{ .key_id = id, .principal_id = owner, .sha256 = sha256 });
        self.next_key_id = id + 1;
        return .{ .park = park(shard, proposed, created, createRefused) };
    }

    const Existing = union(enum) {
        /// This principal's, not revoked: the index that created it.
        live: u64,
        refused: Refused,
    };

    /// What a create whose secret already is key `id`'s comes to, asked for
    /// principal `owner`. Another principal's key is told apart from none
    /// only by the conflict: nothing says whose it is.
    fn existing(read: ReadView, id: u64, owner: u64) Existing {
        const k = machine.key(read, id) orelse return .{ .refused = refused(.conflict, .condition_failed, machine.SECRET_TAKEN) };
        if (k.principal_id != owner) return .{ .refused = refused(.conflict, .condition_failed, machine.SECRET_TAKEN) };
        if (k.revoked) return .{ .refused = refused(.conflict, .condition_failed, "that key was revoked") };
        return .{ .live = k.created_index };
    }

    /// Answers a removal that was made before, changing nothing: its first
    /// answer may have been lost, or have said a crash could undo it. Waits
    /// for everything applied here, the removal with it, to be on disk and
    /// judged by.
    fn again(shard: *Shard, conn: *Connection, request_id: u64, no_grant: bool) Outcome(Changed) {
        shard.access_handler.holdReply(shard, conn, shard.raft_node.last_applied, false, .{ .reply_to = conn.replyTo(), .request_id = request_id, .id = 0, .no_grant = no_grant });
        return .wait;
    }

    fn runKeyRevoke(shard: *Shard, conn: *Connection, req: Request, id: u64) Error!Outcome(Changed) {
        const k = machine.key(try ready(shard), id) orelse return error.NoKey;
        if (k.revoked) return again(shard, conn, req.header.request_id, false);
        return change(shard, ae.KeyRevoke, .access_key_revoke, .{ .key_id = id, .principal_id = k.principal_id });
    }

    fn runKeyDelete(shard: *Shard, _: *Connection, _: Request, id: u64) Error!Outcome(Changed) {
        const k = machine.key(try ready(shard), id) orelse return error.NoKey;
        if (!k.revoked) return .{ .refused = refused(.conflict, .condition_failed, "only a revoked key is deleted; revoke it first") };
        return change(shard, ae.KeyDelete, .access_key_delete, .{ .key_id = id, .sha256 = k.sha256 });
    }

    fn runDisable(shard: *Shard, conn: *Connection, req: Request) Error!Outcome(Changed) {
        return enable(shard, conn, req, false);
    }

    fn runEnable(shard: *Shard, conn: *Connection, req: Request) Error!Outcome(Changed) {
        return enable(shard, conn, req, true);
    }

    fn enable(shard: *Shard, conn: *Connection, req: Request, enabled: bool) Error!Outcome(Changed) {
        const read = try ready(shard);
        const id = machine.principalByName(read, req.key) orelse return error.NoPrincipal;
        const p = machine.principal(read, id) orelse return error.NoPrincipal;
        if (p.enabled == enabled) return if (enabled) .{ .refused = refused(.conflict, .condition_failed, "principal already enabled") } else again(shard, conn, req.header.request_id, false);
        return change(shard, ae.Enable, .access_principal_enable, .{ .principal_id = id, .enabled = enabled });
    }

    fn runPrincipalDelete(shard: *Shard, _: *Connection, req: Request) Error!Outcome(Changed) {
        const read = try ready(shard);
        const id = machine.principalByName(read, req.key) orelse return error.NoPrincipal;
        const p = machine.principal(read, id) orelse return error.NoPrincipal;
        if (p.live_keys != 0) return .{ .refused = refused(.conflict, .condition_failed, "the principal has keys not revoked; revoke them first") };
        if (p.grants != 0) return .{ .refused = refused(.conflict, .condition_failed, "the principal holds grants; remove them first") };
        return change(shard, ae.PrincipalDelete, .access_principal_delete, .{ .principal_id = id, .name = req.key });
    }

    fn runGrant(shard: *Shard, _: *Connection, req: Request, role: ae.Role, pattern: []const u8) Error!Outcome(Changed) {
        const read = try ready(shard);
        if (machine.patternRefusal(pattern)) |why| return .{ .refused = refused(.bad_request, .malformed, why) };
        const id = machine.principalByName(read, req.key) orelse return error.NoPrincipal;
        const p = machine.principal(read, id) orelse return error.NoPrincipal;
        if (machine.grant(read, id, pattern)) |held| {
            if (held.role == role) return .{ .refused = refused(.conflict, .condition_failed, "grant already held") };
        } else if (p.grants >= machine.MAX_GRANTS) return .{ .refused = refused(.limit, .out_of_range, "a principal holds at most 64 grants") };
        return change(shard, ae.GrantSet, .access_grant, .{ .principal_id = id, .role = role, .pattern = pattern });
    }

    fn runUngrant(shard: *Shard, conn: *Connection, req: Request, pattern: []const u8) Error!Outcome(Changed) {
        const read = try ready(shard);
        const id = machine.principalByName(read, req.key) orelse return error.NoPrincipal;
        if (machine.grant(read, id, pattern) == null) return again(shard, conn, req.header.request_id, true);
        return change(shard, ae.Ungrant, .access_ungrant, .{ .principal_id = id, .pattern = pattern });
    }

    // ── Answers ─────────────────────────────────────────────────────────

    fn changed(shard: *Shard, conn: *Connection, request_id: u64, result: *const Result) void {
        const self = &shard.access_handler;
        self.hold(shard, conn, request_id, result.index, self.fence_moved_at == result.index, 0);
    }

    /// A change refused as it applied. A removal another request made first
    /// is answered as `again` does.
    fn changeRefused(shard: *Shard, conn: *Connection, request_id: u64, result: *const Result) void {
        const r = result.refused().?;
        const no_grant = std.mem.eql(u8, r.refusal.message, machine.NO_GRANT);
        if (!no_grant and !std.mem.eql(u8, r.refusal.message, machine.REVOKED_ALREADY) and !std.mem.eql(u8, r.refusal.message, machine.DISABLED_ALREADY))
            return shard.sendRefusal(conn, request_id, r.status, r.refusal);
        shard.access_handler.holdReply(shard, conn, result.index, false, .{ .reply_to = conn.replyTo(), .request_id = request_id, .id = 0, .no_grant = no_grant });
    }

    fn created(shard: *Shard, conn: *Connection, request_id: u64, result: *const Result) void {
        var r = result.reader();
        shard.access_handler.hold(shard, conn, request_id, result.index, false, r.int(u64).?);
    }

    /// A key create refused as it applied. Two sent at once with one secret
    /// both pass the check above, so the second looks again here: it is
    /// answered the first's key.
    fn createRefused(shard: *Shard, conn: *Connection, request_id: u64, result: *const Result) void {
        const r = result.refused().?;
        if (result.body().len == 0) return shard.sendRefusal(conn, request_id, r.status, r.refusal);
        var ids = result.reader();
        const id = ids.int(u64).?;
        switch (existing(rows(shard), id, ids.int(u64).?)) {
            .live => |index| shard.access_handler.hold(shard, conn, request_id, index, false, id),
            .refused => |why| shard.sendRefusal(conn, request_id, why.status, why.refusal),
        }
    }

    /// Answers once every shard judges by the entry at `index`, applied
    /// here. A request another node forwarded is answered now: its client is
    /// that node's, whose own shards are the ones it will ask.
    fn hold(self: *AccessHandler, shard: *Shard, conn: *Connection, request_id: u64, index: u64, removal: bool, id: u64) void {
        self.holdReply(shard, conn, index, removal, .{ .reply_to = conn.replyTo(), .request_id = request_id, .id = id });
    }

    fn holdReply(self: *AccessHandler, shard: *Shard, conn: *Connection, index: u64, removal: bool, reply: Reply) void {
        conn.response_deferred = true;
        const hub = shard.access_hub.?;
        if (reply.reply_to == .remote) return deliver(shard, reply, .usable);
        self.waits.add(shard.allocator, hub, index, removal, @intCast(Shard.nowMs()), reply) catch deliver(shard, reply, .unsaved);
    }

    /// The leader's answer to a change this node forwarded for `reply_to`,
    /// applied here by `index`: waits as `hold` does. Which kind of change
    /// it was isn't known here, and waiting as for an addition is never too
    /// early. False for a refusal, which says nothing of this node's shards.
    pub fn holdForwarded(self: *AccessHandler, shard: *Shard, reply_to: ReplyTo, request_id: u64, index: u64, bytes: []const u8) bool {
        const hub = shard.access_hub orelse return false;
        const resp = proto.Response.parse(bytes) catch return false;
        if (resp.header.status != @backingInt(proto.StatusCode.ok)) return false;
        var reply: Reply = .{ .reply_to = reply_to, .request_id = request_id, .id = 0 };
        // Only a create's answer carries an id.
        var diag: @import("../protocol/schema.zig").Diagnostic = .{};
        if (Created.decodeAll(resp.data, &diag)) |c| reply.id = c.id else |_| {}
        // It is committed, so it can't be refused as past the cap: it is
        // answered without the wait.
        if (self.waits.items.items.len >= MAX_WAITING) deliver(shard, reply, .unsaved) else self.waits.add(shard.allocator, hub, index, false, @intCast(Shard.nowMs()), reply) catch deliver(shard, reply, .unsaved);
        return true;
    }

    /// Shard 0, once a tick, after it built and installed what was due.
    pub fn settle(self: *AccessHandler, shard: *Shard) void {
        if (self.waits.items.items.len == 0) return;
        self.waits.finish(shard.access_hub.?, &shard.access_builder, shard.accessWatermark(), @intCast(Shard.nowMs()), Answer{ .shard = shard });
    }

    /// The loop has stopped: each waiting client's change is committed and
    /// applied, and it is told so.
    pub fn stopping(self: *AccessHandler, shard: *Shard) void {
        self.waits.takeAll(shard.access_hub orelse return, Answer{ .shard = shard });
    }

    const Answer = struct {
        shard: *Shard,

        pub fn waitOver(a: Answer, reply: Reply, outcome: waits_mod.Outcome) void {
            deliver(a.shard, reply, outcome);
        }

        pub fn waitStopped(a: Answer, reply: Reply) void {
            a.shard.deliverDeferredRefusal(reply.reply_to, reply.request_id, .unavailable, .{ .reason = .unclassified, .ran = .yes, .message = STOPPING });
        }
    };

    pub const STOPPING = "unavailable: the change is committed and the server is stopping; it holds when it starts again";

    const NOT_BUILT = "unavailable: the change is committed, but this node hasn't built the key table that shows it yet, so it isn't in force here; it will be without resending";

    const GRANT_STILL_SEEN = "unavailable: there is no such grant, but a shard may still judge by one that was just removed; it will catch up by itself";

    const UNSAVED = "unavailable: the change is committed, but it isn't known to be on this node's disk, so a crash now could undo it, and some shards may still judge by what was there before";

    pub const IN_FORCE_UNSAVED = "unavailable: the change is in force on every shard now, but it isn't saved to disk yet: a crash before it is could undo it and bring the access back. Before relying on it, run it again, or after a restart check `flo auth list`";

    fn deliver(shard: *Shard, reply: Reply, outcome: waits_mod.Outcome) void {
        const lagging: ?u16 = switch (outcome) {
            .usable => null,
            .lagging => |s| @intCast(s),
            .not_built => return shard.deliverDeferredRefusal(reply.reply_to, reply.request_id, .unavailable, .{ .reason = .committed_not_applied, .ran = .yes, .message = NOT_BUILT }),
            .unsaved => return shard.deliverDeferredRefusal(reply.reply_to, reply.request_id, .unavailable, .{ .reason = .committed_not_applied, .ran = .yes, .message = UNSAVED }),
            .in_force_unsaved => return shard.deliverDeferredRefusal(reply.reply_to, reply.request_id, .unavailable, .{ .reason = .in_force_unsaved, .ran = .yes, .message = IN_FORCE_UNSAVED }),
        };
        if (reply.no_grant) {
            if (lagging != null) return shard.deliverDeferredRefusal(reply.reply_to, reply.request_id, .unavailable, .{ .reason = .committed_not_applied, .ran = .yes, .message = GRANT_STILL_SEEN });
            return shard.deliverDeferredRefusal(reply.reply_to, reply.request_id, .not_found, .{ .reason = .not_found, .ran = .no, .message = machine.NO_GRANT });
        }
        if (reply.id == 0) return send(shard, Changed, reply, .{ .lagging_shard = lagging });
        send(shard, Created, reply, .{ .id = reply.id, .lagging_shard = lagging });
    }

    fn send(shard: *Shard, comptime Response: type, reply: Reply, v: Response.Value) void {
        var buf: [@sizeOf(proto.ResponseHeader) + Response.max_size]u8 = undefined;
        shard.deliverDeferred(reply.reply_to, table_run.encodeAnswer(Response, &buf, reply.request_id, v).?);
    }

    // ── List ────────────────────────────────────────────────────────────

    fn runList(shard: *Shard, _: *Connection, _: Request, limit: u32, principal_cursor: ?u64, key_cursor: ?u64) Error!Outcome(ListResponse) {
        const self = &shard.access_handler;
        const buf = self.list_buf orelse blk: {
            const b = try shard.allocator.create(ListBuf);
            self.list_buf = b;
            break :blk b;
        };
        return .{ .answer = try page(rows(shard), buf, limit, principal_cursor orelse 0, key_cursor orelse 0) };
    }

    /// The principals past `principal_cursor` and the keys past `key_cursor`
    /// in id order, at most `limit` of each. No id is 0 or past the last a
    /// cursor can name, so a cursor of the largest id lists none.
    fn page(read: ReadView, buf: *ListBuf, limit: u32, principal_cursor: u64, key_cursor: u64) Error!ListResponse.Value {
        const Principals = ListResponse.field_list[0].T;
        const Keys = ListResponse.field_list[2].T;
        var kb: [9]u8 = undefined;

        var principals = Principals.Builder.init(&buf.principals);
        var principals_next: ?u64 = null;
        var last: u64 = 0;
        var pit = read.rangeAfter(machine.PrincipalFam, "\x00", machine.idKey(&kb, principal_cursor));
        while (pit.next() catch return error.Internal) |item| {
            const p = item.value.v;
            const id = std.mem.readInt(u64, item.key[1..9], .big);
            var grants = access_ops.Grants.Builder.init(&buf.grants);
            var gb: [9]u8 = undefined;
            var git = read.range(machine.GrantFam, machine.grantPrefix(&gb, id));
            while (git.next() catch return error.Internal) |g| {
                if (!(grants.add(.{ .role = g.value.v.role, .pattern = g.key[9..] }) catch return error.Internal)) return error.Internal;
            }
            if (principals.count == limit or !(principals.add(.{ .id = id, .name = p.name, .enabled = p.enabled, .grants = grants.value(), .live_keys = p.live_keys }) catch return error.Internal)) {
                principals_next = last;
                break;
            }
            last = id;
        }

        var keys = Keys.Builder.init(&buf.keys);
        var keys_next: ?u64 = null;
        last = 0;
        var kit = read.rangeAfter(machine.KeyFam, "\x00", machine.idKey(&kb, key_cursor));
        while (kit.next() catch return error.Internal) |item| {
            const k = item.value.v;
            const id = std.mem.readInt(u64, item.key[1..9], .big);
            if (keys.count == limit or !(keys.add(.{ .id = id, .principal_id = k.principal_id, .revoked = k.revoked }) catch return error.Internal)) {
                keys_next = last;
                break;
            }
            last = id;
        }
        return .{ .principals = principals.value(), .principal_cursor = principals_next, .keys = keys.value(), .key_cursor = keys_next };
    }
};
