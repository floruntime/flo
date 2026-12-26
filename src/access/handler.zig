//! The ops on principals, keys and grants (`protocol/access_ops.zig`): they
//! run on shard 0 and only for the admin socket, which `run.authorize`
//! checks. The leader picks every id, so no client names one it could take
//! from another.
//!
//! Each change is answered once every shard of this node judges requests by
//! it (`waits.zig`), so a key handed out works, and a revoked one is
//! refused, from the answer on. That is a promise about this node alone.
//! Its answer, and any refusal that rests on keys, principals or grants as
//! they stand, also waits until this node's disk has what it rests on:
//! "no such key" is read as "it is gone", and a crash must not undo that.
//!
//! No line here logs a key's hash, and a secret never reaches the server.

const std = @import("std");
const stdx = @import("stdx");
const log = stdx.log;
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
const would_deny = @import("would_deny.zig");
const denied_mod = @import("denied.zig");

const Request = proto.Request;
const Result = persistence.Result;
const Outcome = table_run.Outcome;
const Refused = table_run.Refused;
const Changed = access_ops.Changed;
/// What a create answers: `auth.key.create`'s is the same record.
const Created = access_ops.op("auth.principal.create").response;
const ListResponse = access_ops.op("auth.list").response;
const WouldDenyResponse = access_ops.op("auth.would_deny").response;
const DenyResponse = access_ops.op("auth.deny_key").response;

/// A client waiting for its change to reach every shard.
pub const Reply = struct {
    reply_to: ReplyTo,
    request_id: u64,
    what: What,

    pub const What = union(enum) {
        changed,
        /// The id a create gave.
        created: u64,
        /// The removal was made before this one: what would have refused it.
        again: []const u8,
        refused: Held,
    };

    /// A refusal, its message copied: an applier's is in a buffer the next
    /// entry reuses.
    pub const Held = struct {
        status: proto.StatusCode,
        reason: proto.Reason,
        ran: proto.Ran,
        len: usize,
        text: [128]u8,

        fn of(r: Refused) Held {
            var h: Held = .{ .status = r.status, .reason = r.refusal.reason, .ran = r.refusal.ran, .len = @min(r.refusal.message.len, 128), .text = undefined };
            @memcpy(h.text[0..h.len], r.refusal.message[0..h.len]);
            return h;
        }

        fn message(h: *const Held) []const u8 {
            return h.text[0..h.len];
        }
    };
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
    /// The same for the clients without a good key.
    would_deny_buf: ?*[WouldDenyResponse.max_size]u8 = null,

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
            pub fn waitStopped(_: @This(), _: Reply, _: bool) void {}
        };
        self.waits.takeAll(hub, 0, Drop{});
        self.waits.deinit(gpa);
        if (self.list_buf) |b| gpa.destroy(b);
        if (self.would_deny_buf) |b| gpa.destroy(b);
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
            .{ "auth.would_deny", proto.OpCode.auth_would_deny, runWouldDeny },
            .{ "auth.deny_key", proto.OpCode.auth_deny_key, runDenyKey },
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

    pub const Error = error{ OutOfMemory, NotReady, TooManyWaiting, LeaderUnknown, WritesStopped, TooManyProposals, Malformed, Internal };

    pub fn refusal(err: Error) Refused {
        return switch (err) {
            error.OutOfMemory => refused(.internal_error, .internal, "internal error: out of memory"),
            error.NotReady => refused(.unavailable, .leader_unknown, "unavailable: a new leader is catching up; nothing was changed — retry"),
            error.TooManyWaiting => refused(.overloaded, .too_many_waiters, "overloaded: too many key and grant changes under way; nothing was changed — retry"),
            error.LeaderUnknown => refused(.unavailable, .leader_unknown, persistence.failureMessage(error.NotLeader, "")),
            error.WritesStopped => refused(.unavailable, .writes_stopped, persistence.failureMessage(error.WritesStopped, "")),
            error.TooManyProposals => refused(.overloaded, .too_many_proposals, persistence.failureMessage(error.Overloaded, "")),
            error.Malformed => refused(.internal_error, .internal, "the stored keys are damaged on this node; restore its data from another node or a backup"),
            error.Internal => refused(.internal_error, .internal, "internal error: the request couldn't be run"),
        };
    }

    fn refused(status: proto.StatusCode, reason: proto.Reason, message: []const u8) Refused {
        return .{ .status = status, .refusal = .{ .reason = reason, .ran = .no, .message = message } };
    }

    const NO_PRINCIPAL = refused(.not_found, .not_found, "no such principal");
    const NO_KEY = refused(.not_found, .not_found, "no such key");

    /// `r`, which rests on the rows as they stand: at once when all that
    /// applied is on disk, as on a quiet node, or else once it is.
    fn rests(comptime T: type, shard: *Shard, conn: *Connection, req: Request, r: Refused) Outcome(T) {
        const index = shard.raft_node.last_applied;
        if (conn.replyTo() == .remote or shard.accessWatermark() >= index) return .{ .refused = r };
        shard.access_handler.holdReply(shard, conn, index, .refusal, .{ .reply_to = conn.replyTo(), .request_id = req.header.request_id, .what = .{ .refused = .of(r) } });
        return .wait;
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
        const id = @max((try machine.meta(rows(shard))).next_principal_id, self.next_principal_id);
        const p = try propose(shard, ae.AuthInit, .access_auth_init, .{ .principal_id = id, .key_id = key_id, .sha256 = sha256 });
        self.next_principal_id = id + 1;
        return p;
    }

    /// A proposed change, counted until its entry's answer runs or the
    /// table answers for it.
    fn park(shard: *Shard, proposed: persistence.ProposeResult, answer: Shard.AnswerFn, on_refusal: ?Shard.AnswerFn) table_run.Park {
        shard.access_handler.parked += 1;
        return .{ .proposed = proposed, .answer = answer, .refused = on_refusal, .may_defer = true, .release = unparked };
    }

    fn unparked(shard: *Shard, _: u64) void {
        shard.access_handler.parked -= 1;
    }

    fn change(shard: *Shard, comptime P: type, t: entry_mod.EntryType, v: P.Value) Error!Outcome(Changed) {
        return .{ .park = park(shard, try propose(shard, P, t, v), changed, changeRefused) };
    }

    fn runPrincipalCreate(shard: *Shard, conn: *Connection, req: Request, grants: access_ops.Grants.Value) Error!Outcome(Created) {
        const read = try ready(shard);
        const self = &shard.access_handler;
        if (ns_machine.nameRefusal(req.key)) |why| return .{ .refused = refused(.bad_request, .malformed, why) };
        if (std.mem.eql(u8, req.key, machine.ADMIN_NAME)) return .{ .refused = refused(.bad_request, .reserved_key, "the name admin is kept for the first admin") };
        if (try machine.principalByName(read, req.key) != null) return rests(Created, shard, conn, req, refused(.conflict, .condition_failed, "a principal with this name exists"));
        var it = grants.iterator();
        while (it.next() catch return error.Internal) |g| if (machine.patternRefusal(g.pattern)) |why| return .{ .refused = refused(.bad_request, .malformed, why) };
        const m = try machine.meta(read);
        if (m.principals >= machine.MAX_PRINCIPALS) return rests(Created, shard, conn, req, refused(.limit, .out_of_range, "the most principals exist"));
        const id = @max(m.next_principal_id, self.next_principal_id);
        const proposed = try propose(shard, ae.PrincipalCreate, .access_principal_create, .{ .principal_id = id, .name = req.key, .grants = grants });
        self.next_principal_id = id + 1;
        return .{ .park = park(shard, proposed, created, changeRefused) };
    }

    /// A create is retried with the same secret when its answer was lost,
    /// so a secret that already has a key answers that key.
    fn runKeyCreate(shard: *Shard, conn: *Connection, req: Request, sha256: []const u8) Error!Outcome(Created) {
        const read = try ready(shard);
        const self = &shard.access_handler;
        if (sha256.len != 32) return .{ .refused = refused(.bad_request, .malformed, "a key's hash is 32 bytes") };
        const owner = try machine.principalByName(read, req.key) orelse return rests(Created, shard, conn, req, NO_PRINCIPAL);
        if (try machine.keyByHash(read, sha256)) |id| switch (try existing(read, id, owner)) {
            .live => |index| {
                self.hold(shard, conn, req.header.request_id, index, .addition, .{ .created = id });
                return .wait;
            },
            .refused => |r| return rests(Created, shard, conn, req, r),
        };
        const m = try machine.meta(read);
        if (m.keys >= machine.MAX_KEYS) return rests(Created, shard, conn, req, refused(.limit, .out_of_range, "4096 keys exist, revoked ones included; delete a revoked key to make room"));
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
    fn existing(read: ReadView, id: u64, owner: u64) error{Malformed}!Existing {
        const k = try machine.key(read, id) orelse return .{ .refused = refused(.conflict, .condition_failed, machine.SECRET_TAKEN) };
        if (k.principal_id != owner) return .{ .refused = refused(.conflict, .condition_failed, machine.SECRET_TAKEN) };
        if (k.revoked) return .{ .refused = refused(.conflict, .condition_failed, "that key was revoked") };
        return .{ .live = k.created_index };
    }

    /// Answers a removal that was made before, changing nothing: its first
    /// answer may have been lost, or have said a crash could undo it. Waits
    /// for everything applied here, the removal with it, to be on disk and
    /// judged by.
    fn again(shard: *Shard, conn: *Connection, request_id: u64, already: []const u8) Outcome(Changed) {
        shard.access_handler.hold(shard, conn, request_id, shard.raft_node.last_applied, .addition, .{ .again = already });
        return .wait;
    }

    fn runKeyRevoke(shard: *Shard, conn: *Connection, req: Request, id: u64) Error!Outcome(Changed) {
        const k = try machine.key(try ready(shard), id) orelse return rests(Changed, shard, conn, req, NO_KEY);
        if (k.revoked) return again(shard, conn, req.header.request_id, machine.REVOKED_ALREADY);
        return change(shard, ae.KeyRevoke, .access_key_revoke, .{ .key_id = id, .principal_id = k.principal_id });
    }

    fn runKeyDelete(shard: *Shard, conn: *Connection, req: Request, id: u64) Error!Outcome(Changed) {
        const k = try machine.key(try ready(shard), id) orelse return rests(Changed, shard, conn, req, NO_KEY);
        if (!k.revoked) return rests(Changed, shard, conn, req, refused(.conflict, .condition_failed, "only a revoked key is deleted; revoke it first"));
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
        const id = try machine.principalByName(read, req.key) orelse return rests(Changed, shard, conn, req, NO_PRINCIPAL);
        const p = try machine.principal(read, id) orelse return rests(Changed, shard, conn, req, NO_PRINCIPAL);
        if (p.enabled == enabled) return if (enabled) rests(Changed, shard, conn, req, refused(.conflict, .condition_failed, "principal already enabled")) else again(shard, conn, req.header.request_id, machine.DISABLED_ALREADY);
        return change(shard, ae.Enable, .access_principal_enable, .{ .principal_id = id, .enabled = enabled });
    }

    fn runPrincipalDelete(shard: *Shard, conn: *Connection, req: Request) Error!Outcome(Changed) {
        const read = try ready(shard);
        const id = try machine.principalByName(read, req.key) orelse return rests(Changed, shard, conn, req, NO_PRINCIPAL);
        const p = try machine.principal(read, id) orelse return rests(Changed, shard, conn, req, NO_PRINCIPAL);
        if (p.live_keys != 0) return rests(Changed, shard, conn, req, refused(.conflict, .condition_failed, "the principal has keys not revoked; revoke them first"));
        if (p.grants != 0) return rests(Changed, shard, conn, req, refused(.conflict, .condition_failed, "the principal holds grants; remove them first"));
        return change(shard, ae.PrincipalDelete, .access_principal_delete, .{ .principal_id = id, .name = req.key });
    }

    fn runGrant(shard: *Shard, conn: *Connection, req: Request, role: ae.Role, pattern: []const u8) Error!Outcome(Changed) {
        const read = try ready(shard);
        if (machine.patternRefusal(pattern)) |why| return .{ .refused = refused(.bad_request, .malformed, why) };
        const id = try machine.principalByName(read, req.key) orelse return rests(Changed, shard, conn, req, NO_PRINCIPAL);
        const p = try machine.principal(read, id) orelse return rests(Changed, shard, conn, req, NO_PRINCIPAL);
        if (try machine.grant(read, id, pattern)) |held| {
            if (held.role == role) return rests(Changed, shard, conn, req, refused(.conflict, .condition_failed, "grant already held"));
        } else if (p.grants >= machine.MAX_GRANTS) return rests(Changed, shard, conn, req, refused(.limit, .out_of_range, "a principal holds at most 64 grants"));
        return change(shard, ae.GrantSet, .access_grant, .{ .principal_id = id, .role = role, .pattern = pattern });
    }

    fn runUngrant(shard: *Shard, conn: *Connection, req: Request, pattern: []const u8) Error!Outcome(Changed) {
        const read = try ready(shard);
        const id = try machine.principalByName(read, req.key) orelse return rests(Changed, shard, conn, req, NO_PRINCIPAL);
        // For the disk alone, though a shard may not have the table without
        // it yet: the fence moved as it went, so that shard refuses every key
        // rather than honor it.
        if (try machine.grant(read, id, pattern) == null) return rests(Changed, shard, conn, req, refused(.not_found, .not_found, machine.NO_GRANT));
        return change(shard, ae.Ungrant, .access_ungrant, .{ .principal_id = id, .pattern = pattern });
    }

    // ── Answers ─────────────────────────────────────────────────────────

    fn changed(shard: *Shard, conn: *Connection, request_id: u64, result: *const Result) void {
        const self = &shard.access_handler;
        self.hold(shard, conn, request_id, result.index, if (self.fence_moved_at == result.index) .removal else .addition, .changed);
    }

    /// A change refused as it applied.
    fn changeRefused(shard: *Shard, conn: *Connection, request_id: u64, result: *const Result) void {
        const r = result.refused().?;
        refusedAtApply(shard, conn, request_id, result.index, .{ .status = r.status, .refusal = r.refusal });
    }

    /// As `again` and `rests` do before the log, for what the entry at
    /// `index` found.
    fn refusedAtApply(shard: *Shard, conn: *Connection, request_id: u64, index: u64, r: Refused) void {
        for ([_][]const u8{ machine.REVOKED_ALREADY, machine.DISABLED_ALREADY }) |already| {
            if (std.mem.eql(u8, r.refusal.message, already)) return shard.access_handler.hold(shard, conn, request_id, index, .addition, .{ .again = already });
        }
        // These judge the request alone.
        const of_rows = r.refusal.reason != .malformed and r.refusal.reason != .reserved_key;
        if (!of_rows or conn.replyTo() == .remote or shard.accessWatermark() >= index) return shard.sendRefusal(conn, request_id, r.status, r.refusal);
        shard.access_handler.hold(shard, conn, request_id, index, .refusal, .{ .refused = .of(r) });
    }

    fn created(shard: *Shard, conn: *Connection, request_id: u64, result: *const Result) void {
        var r = result.reader();
        shard.access_handler.hold(shard, conn, request_id, result.index, .addition, .{ .created = r.int(u64).? });
    }

    /// A key create refused as it applied. Two sent at once with one secret
    /// both pass the check above, so the second looks again here: it is
    /// answered the first's key.
    fn createRefused(shard: *Shard, conn: *Connection, request_id: u64, result: *const Result) void {
        const r = result.refused().?;
        if (result.body().len == 0) return refusedAtApply(shard, conn, request_id, result.index, .{ .status = r.status, .refusal = r.refusal });
        var ids = result.reader();
        const id = ids.int(u64).?;
        // A key's row it can't read rests on nothing to wait for.
        const found = existing(rows(shard), id, ids.int(u64).?) catch |err| {
            const why = refusal(err);
            return shard.sendRefusal(conn, request_id, why.status, why.refusal);
        };
        switch (found) {
            .live => |index| shard.access_handler.hold(shard, conn, request_id, index, .addition, .{ .created = id }),
            .refused => |why| refusedAtApply(shard, conn, request_id, result.index, why),
        }
    }

    /// Answers once every shard judges by the entry at `index`, applied
    /// here. A request another node forwarded is answered now: its client is
    /// that node's, whose own shards are the ones it will ask.
    fn hold(self: *AccessHandler, shard: *Shard, conn: *Connection, request_id: u64, index: u64, kind: waits_mod.Kind, what: Reply.What) void {
        self.holdReply(shard, conn, index, kind, .{ .reply_to = conn.replyTo(), .request_id = request_id, .what = what });
    }

    fn holdReply(self: *AccessHandler, shard: *Shard, conn: *Connection, index: u64, kind: waits_mod.Kind, reply: Reply) void {
        conn.response_deferred = true;
        const hub = shard.access_hub.?;
        if (reply.reply_to == .remote) return deliver(shard, reply, .usable);
        self.waits.add(shard.allocator, hub, index, kind, @intCast(Shard.nowMs()), reply) catch deliver(shard, reply, .unsaved);
    }

    /// The leader's answer to a change this node forwarded for `reply_to`,
    /// applied here by `index`: waits as `hold` does. Which kind of change
    /// it was isn't known here, and waiting as for an addition is never too
    /// early. False for a refusal, which says nothing of this node's shards.
    pub fn holdForwarded(self: *AccessHandler, shard: *Shard, reply_to: ReplyTo, request_id: u64, index: u64, bytes: []const u8) bool {
        const hub = shard.access_hub orelse return false;
        const resp = proto.Response.parse(bytes) catch return false;
        if (resp.header.status != @backingInt(proto.StatusCode.ok)) return false;
        var reply: Reply = .{ .reply_to = reply_to, .request_id = request_id, .what = .changed };
        // Only a create's answer carries an id.
        var diag: @import("../protocol/schema.zig").Diagnostic = .{};
        if (Created.decodeAll(resp.data, &diag)) |c| reply.what = .{ .created = c.id } else |_| {}
        // It is committed, so it can't be refused as past the cap: it is
        // answered without the wait.
        if (self.waits.items.items.len >= MAX_WAITING) deliver(shard, reply, .unsaved) else self.waits.add(shard.allocator, hub, index, .addition, @intCast(Shard.nowMs()), reply) catch deliver(shard, reply, .unsaved);
        return true;
    }

    /// Shard 0, once a tick, after it built and installed what was due.
    pub fn settle(self: *AccessHandler, shard: *Shard) void {
        if (self.waits.items.items.len == 0) return;
        self.waits.finish(shard.access_hub.?, &shard.access_builder, shard.accessWatermark(), @intCast(Shard.nowMs()), Answer{ .shard = shard });
    }

    /// The loop has stopped: each waiting client is told what its change or
    /// refusal comes to. The log's last flush is after this and can fail, so
    /// one is made here: only what is on disk is said to hold.
    pub fn stopping(self: *AccessHandler, shard: *Shard) void {
        if (self.waits.items.items.len == 0) return;
        shard.flushSegmentToDisk() catch |err| log.warn("access: at stop, key and grant changes may not be on disk ({s})", .{@errorName(err)});
        self.waits.takeAll(shard.access_hub.?, shard.accessWatermark(), Answer{ .shard = shard });
    }

    const Answer = struct {
        shard: *Shard,

        pub fn waitOver(a: Answer, reply: Reply, outcome: waits_mod.Outcome) void {
            deliver(a.shard, reply, outcome);
        }

        pub fn waitStopped(a: Answer, reply: Reply, saved: bool) void {
            if (!saved) return deliver(a.shard, reply, .unsaved);
            switch (reply.what) {
                .refused => deliver(a.shard, reply, .usable),
                .changed, .created, .again => unavailable(a.shard, reply, .unclassified, STOPPING),
            }
        }
    };

    pub const STOPPING = "unavailable: the change is committed and the server is stopping; it holds when it starts again";

    const NOT_BUILT = "unavailable: the change is committed, but this node hasn't built the key table that shows it yet, so it isn't in force here; it will be without resending";

    pub const UNSAVED = "unavailable: the change is committed, but it isn't known to be on this node's disk, so a crash now could undo it, and some shards may still judge by what was there before";

    pub const IN_FORCE_UNSAVED = "unavailable: the change is in force on every shard now, but it isn't known to be on disk: a crash now could undo it and bring the access back. Before relying on it, run it again, or after a restart check `flo auth list`";

    /// After what a request that changed nothing found.
    pub const FOUND_UNSAVED = ", but that isn't known to be on disk: a crash now could undo it. This request changed nothing; run it again before relying on it";

    pub const FOUND_NOT_BUILT = ", but this node hasn't built the key table that shows it yet. This request changed nothing; run it again before relying on it";

    fn unavailableFound(shard: *Shard, reply: Reply, reason: proto.Reason, found: []const u8, comptime but: []const u8) void {
        var buf: ["unavailable: ".len + 128 + but.len]u8 = undefined;
        unavailable(shard, reply, reason, std.fmt.bufPrint(&buf, "unavailable: {s}" ++ but, .{found}) catch unreachable);
    }

    fn unavailable(shard: *Shard, reply: Reply, reason: proto.Reason, message: []const u8) void {
        const ran: proto.Ran = switch (reply.what) {
            .changed, .created => .yes,
            .again, .refused => .no,
        };
        shard.deliverDeferredRefusal(reply.reply_to, reply.request_id, .unavailable, .{ .reason = reason, .ran = ran, .message = message });
    }

    fn deliver(shard: *Shard, reply: Reply, outcome: waits_mod.Outcome) void {
        const lagging: ?u16 = switch (outcome) {
            .usable => null,
            .lagging => |s| @intCast(s),
            .not_built => switch (reply.what) {
                .changed, .created => return unavailable(shard, reply, .committed_not_applied, NOT_BUILT),
                .again => |already| return unavailableFound(shard, reply, .unclassified, already, FOUND_NOT_BUILT),
                .refused => unreachable, // it waits for no build
            },
            .in_force_unsaved => return unavailable(shard, reply, .unsaved, IN_FORCE_UNSAVED),
            .unsaved => {
                const found = switch (reply.what) {
                    .changed, .created => return unavailable(shard, reply, .committed_not_applied, UNSAVED),
                    .again => |already| already,
                    .refused => |*h| h.message(),
                };
                return unavailableFound(shard, reply, .unsaved, found, FOUND_UNSAVED);
            },
        };
        switch (reply.what) {
            .changed, .again => send(shard, Changed, reply, .{ .lagging_shard = lagging }),
            .created => |id| send(shard, Created, reply, .{ .id = id, .lagging_shard = lagging }),
            .refused => |*h| shard.deliverDeferredRefusal(reply.reply_to, reply.request_id, h.status, .{ .reason = h.reason, .ran = h.ran, .message = h.message() }),
        }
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

    fn runWouldDeny(shard: *Shard, _: *Connection, _: Request) Error!Outcome(WouldDenyResponse) {
        const self = &shard.access_handler;
        const buf = self.would_deny_buf orelse blk: {
            const b = try shard.allocator.create([WouldDenyResponse.max_size]u8);
            self.would_deny_buf = b;
            break :blk b;
        };
        const m = try would_deny.Merged.of(shard.allocator, shard.access_hub.?.would_deny);
        defer m.deinit(shard.allocator);
        const now = Shard.nowMs();
        var clients = WouldDenyResponse.field_list[0].T.Builder.init(buf);
        var other = m.other;
        for (m.rows) |*r| {
            const row: access_ops.WouldDenyInfo.Value = .{ .address = std.mem.bigToNative(u32, r.address), .why = r.why, .key_id = r.key_id, .count = r.count, .ago_ms = now -| r.last_ms, .op = r.op, .namespace = r.namespace() };
            if (!(clients.add(row) catch return error.Internal)) other += r.count;
        }
        return .{ .answer = .{ .clients = clients.value(), .other = other } };
    }

    // ── Denied keys ─────────────────────────────────────────────────────

    /// Runs whatever state the shard is in, so it asks nothing of the log or
    /// of a leader.
    fn runDenyKey(shard: *Shard, _: *Connection, _: Request, key_id: ?u64, sha256: ?[]const u8, denied: bool) Error!Outcome(DenyResponse) {
        const hub = shard.access_hub orelse return error.NotReady;
        const list = &hub.denied;
        const id = key_id orelse {
            if (sha256 != null) return .{ .refused = refused(.bad_request, .malformed, "a key's hash is given with its id") };
            return deniedKeys(shard, list, null);
        };
        if (sha256) |s| if (s.len != 32) return .{ .refused = refused(.bad_request, .malformed, "a key's hash is 32 bytes") };
        if (!denied) return undeny(shard, list, id, sha256);
        if (list.path == null) return .{ .refused = refused(.conflict, .condition_failed, "this node keeps nothing on disk, so a restart would accept the key again; nothing was changed") };
        const slot = list.deny(.{ .id = id, .sha256 = hashFor(shard, id, sha256) orelse return .{ .refused = refused(.not_found, .not_found, "this node doesn't know the key, so it accepts none by that id now; to deny it anyway, give the key itself (--key-file)") } }) catch
            return .{ .refused = refused(.limit, .out_of_range, "256 keys were denied since the node started, the most it can; those taken back make room at its next start") };
        shard.denialsMoved();
        // A revoke made just before has raised the fence, and the syncs below
        // would keep every shard refusing every key until its build.
        shard.buildRemoval();
        if (list.save()) |_| {
            log.warn("key {d} is denied on this node, on every shard and after a restart too", .{id});
        } else |err| {
            log.err("key {d} is denied on this node now, but {s} couldn't be written ({s}): it may be accepted again after a restart", .{ id, denied_mod.FILENAME, @errorName(err) });
        }
        std.debug.assert(slot.on.raw);
        return deniedKeys(shard, list, null);
    }

    /// By the list, not the rows: the key may be gone from them.
    fn undeny(shard: *Shard, list: *denied_mod.List, id: u64, sha256: ?[]const u8) Error!Outcome(DenyResponse) {
        var found: ?*denied_mod.Slot = null;
        for (list.all()) |*s| if (s.on.raw and s.key.id == id and (sha256 == null or std.mem.eql(u8, &s.key.sha256, sha256.?))) {
            if (found != null) return .{ .refused = refused(.conflict, .condition_failed, "two keys with that id are denied; give the key itself (--key-file)") };
            found = s;
        };
        const slot = found orelse return .{ .refused = refused(.not_found, .not_found, "that key isn't denied on this node") };
        // As before a denial's save.
        shard.buildRemoval();
        list.undo(slot) catch |err| {
            log.err("key {d} stays denied on this node: {s} couldn't be written ({s}), and it may be accepted again after a restart", .{ id, denied_mod.FILENAME, @errorName(err) });
            return .{ .refused = .{ .status = .unavailable, .refusal = .{ .reason = .unsaved, .ran = .unknown, .message = "the key is still denied: the list couldn't be written, as the server's log says, and a restart may accept the key" } } };
        };
        shard.denialsMoved();
        const state = stateOf(shard, slot.key);
        log.warn("key {d} is no longer denied on this node; the key itself: {t}", .{ id, state });
        return deniedKeys(shard, list, state);
    }

    /// The hash of key `id`: from the copy keys are accepted by, which stays
    /// when the rows can't be read, then from the rows.
    fn hashFor(shard: *Shard, id: u64, given: ?[]const u8) ?[32]u8 {
        if (given) |g| return g[0..32].*;
        if (shard.access_local.copy) |c| if (c.key(id)) |k| return k.sha256;
        const row = (machine.key(rows(shard), id) catch return null) orelse return null;
        return if (row.sha256.len == 32) row.sha256[0..32].* else null;
    }

    fn stateOf(shard: *Shard, key: denied_mod.Known) access_ops.DeniedState {
        const read = rows(shard);
        const row = machine.key(read, key.id) catch return .unknown;
        const now: access_ops.DeniedState = if (row) |k|
            (if (!std.mem.eql(u8, k.sha256, &key.sha256)) .gone else if (k.revoked) .revoked else return .live)
        else none: {
            // No row may also mean that its create hasn't applied here.
            const m = machine.meta(read) catch return .unknown;
            const came = if (machine.offServer(key.id)) m.admin_key_id != 0 else key.id < m.next_key_id;
            break :none if (came) .gone else return .unknown;
        };
        return if (shard.accessWatermark() < shard.access_builder.last_change) .unsaved else now;
    }

    fn deniedKeys(shard: *Shard, list: *denied_mod.List, undone: ?access_ops.DeniedState) Error!Outcome(DenyResponse) {
        var keys = DenyResponse.field_list[0].T.Builder.init(shard.access_hub.?.denied_out);
        for (list.all()) |*s| if (s.on.raw) {
            const added = keys.add(.{ .key_id = s.key.id, .principal = holderOf(shard, s.key), .saved = s.saved, .state = stateOf(shard, s.key) }) catch return error.Internal;
            if (!added) return error.Internal;
        };
        return .{ .answer = .{ .keys = keys.value(), .undone = undone } };
    }

    fn holderOf(shard: *Shard, key: denied_mod.Known) ?[]const u8 {
        const read = rows(shard);
        const k = (machine.key(read, key.id) catch return null) orelse return null;
        if (!std.mem.eql(u8, k.sha256, &key.sha256)) return null;
        const p = (machine.principal(read, k.principal_id) catch return null) orelse return null;
        return p.name;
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
        while (try pit.next()) |item| {
            const p = item.value.v;
            const id = try machine.rowId(item.key);
            var grants = access_ops.Grants.Builder.init(&buf.grants);
            var gb: [9]u8 = undefined;
            var git = read.range(machine.GrantFam, machine.grantPrefix(&gb, id));
            while (try git.next()) |g| {
                if (!(grants.add(.{ .role = g.value.v.role, .pattern = g.key[9..] }) catch return error.Internal)) return error.Internal;
            }
            if (principals.count == limit or !(principals.add(.{ .id = id, .name = p.name, .enabled = p.enabled, .grants = grants.value(), .live_keys = p.live_keys, .namespaces = @import("../namespace/machine.zig").made(read, id) }) catch return error.Internal)) {
                principals_next = last;
                break;
            }
            last = id;
        }

        var keys = Keys.Builder.init(&buf.keys);
        var keys_next: ?u64 = null;
        last = 0;
        var kit = read.rangeAfter(machine.KeyFam, "\x00", machine.idKey(&kb, key_cursor));
        while (try kit.next()) |item| {
            const k = item.value.v;
            const id = try machine.rowId(item.key);
            if (keys.count == limit or !(keys.add(.{ .id = id, .principal_id = k.principal_id, .revoked = k.revoked }) catch return error.Internal)) {
                keys_next = last;
                break;
            }
            last = id;
        }
        return .{ .principals = principals.value(), .principal_cursor = principals_next, .keys = keys.value(), .key_cursor = keys_next };
    }
};
