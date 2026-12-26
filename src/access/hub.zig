//! How access copies reach a node's shards, and the fence that makes a
//! removal hold everywhere the moment it applies.
//!
//! - `Hub`, one per node: a slot per shard holding the newest copy that
//!   shard hasn't taken, each shard's installed build, and the removal
//!   fence. Shard 0 builds; every shard takes its own slot at the top of
//!   its loop, between requests.
//! - `Local`, one per shard: the copy it authorizes against and the
//!   borrows of it in flight, which must be none when a copy is replaced.
//! - `Builder`, shard 0's: when to build, and what is waiting for a flush.
//!
//! One copy per build is shared by every shard. Its holders, each one
//! reference, released exactly once:
//! - a slot's offered pointer: set by the builder (shard 0); a take moves
//!   it to the taking shard without counting; a newer offer over one never
//!   taken releases it (shard 0's thread).
//! - a shard's installed copy: released by that shard when it installs the
//!   next, or in its deinit (that shard's thread).
//! - the builder's previous copy is shard 0's installed copy: no
//!   reference of its own.
//! The count is set before the copy is published and only falls, so no
//! holder ever takes a new reference to a published copy. Whichever
//! thread releases the last frees it, with the allocator inbox payloads
//! use (built on one shard, freed on another).
//!
//! The metrics listener may have a slot of its own, after the shards'. It
//! has no installed build: nothing waits for it, so a slow scrape can't
//! hold up a revoke. The fence, read at each request, keeps an older copy
//! safe.
//!
//! A slot holds at most one copy, so nothing queues behind requests the
//! way an inbox message would, and with one builder each copy is newer
//! than the last.

const std = @import("std");
pub const table = @import("table.zig");
const entry_mod = @import("../storage/ual/entry.zig");
const view_mod = @import("../contract/view.zig");
const machine = @import("machine.zig");
const denied_mod = @import("denied.zig");
const would_deny = @import("would_deny.zig");
const Asker = @import("asker.zig").Asker;
const DeniedOut = [@import("../protocol/access_ops.zig").op("auth.deny_key").response.max_size]u8;

const Atomic = std.atomic.Value;
const Allocator = std.mem.Allocator;
pub const Copy = table.Copy;

/// What the node does with clients' keys, by its configuration.
pub const ClientKeys = enum {
    /// Judges and counts; refuses nobody.
    count,
    /// Asks for none, but a key that is sent has to be good: a client that
    /// shows one never runs as a client without.
    check,
    /// Refuses a client that shows no good key.
    require,
};

pub const Hub = struct {
    gpa: Allocator,
    /// The node's, so its shards can't differ. Fixed once made.
    client_keys: ClientKeys,
    /// One a shard, then the metrics listener's if it has one.
    slots: []Atomic(?*Copy),
    /// One a shard.
    installed_seq: []Atomic(u64),
    /// The highest index of an applied removal. A shard whose copy was
    /// built before it answers `fenced` until it installs a newer one.
    removed_through: Atomic(u64) = .init(0),
    /// Admin answers waiting for every shard to install a build: while
    /// any wait, a shard that installs wakes shard 0.
    install_waiters: Atomic(u32) = .init(0),
    /// Copies built and not yet freed: none once every holder has let go.
    live_copies: Atomic(i64) = .init(0),
    /// Each shard's count of the requests a node asking for keys would
    /// refuse. Here and not in the shard, as shard 0 reads them all.
    would_deny: []would_deny.Shared,
    would_deny_line: would_deny.Line = .{},
    /// The same, for shards that judge one request differently and for a
    /// transaction used by another client than began it.
    apart_line: would_deny.Line = .{},
    txn_line: would_deny.Line = .{},
    /// The keys this node refuses whatever a copy says.
    denied: denied_mod.List = .{},
    /// Shard 0's room to list them in. Made with the hub, so that denying a
    /// key needs no memory.
    denied_out: *DeniedOut,
    /// Offers that released a copy never taken: tests read it.
    replaced: Atomic(u64) = .init(0),

    pub fn create(gpa: Allocator, shards: usize, client_keys: ClientKeys) error{OutOfMemory}!*Hub {
        return createWith(gpa, shards, client_keys, false);
    }

    pub fn createWith(gpa: Allocator, shards: usize, client_keys: ClientKeys, listener: bool) error{OutOfMemory}!*Hub {
        const h = try gpa.create(Hub);
        errdefer gpa.destroy(h);
        const denied_out = try gpa.create(DeniedOut);
        errdefer gpa.destroy(denied_out);
        const slots = try gpa.alloc(Atomic(?*Copy), shards + @intFromBool(listener));
        errdefer gpa.free(slots);
        const seqs = try gpa.alloc(Atomic(u64), shards);
        errdefer gpa.free(seqs);
        const denied = try gpa.alloc(would_deny.Shared, shards);
        for (denied) |*d| d.* = .{};
        for (slots) |*s| s.* = .init(null);
        for (seqs) |*s| s.* = .init(0);
        h.* = .{ .gpa = gpa, .client_keys = client_keys, .slots = slots, .installed_seq = seqs, .would_deny = denied, .denied_out = denied_out };
        return h;
    }

    /// After every shard has stopped.
    pub fn destroy(h: *Hub) void {
        std.debug.assert(h.install_waiters.load(.monotonic) == 0);
        for (h.slots) |*s| if (s.swap(null, .acquire)) |c| h.release(c);
        // Every shard and the metrics listener released its own before this
        // (`Local.deinit`).
        std.debug.assert(h.live_copies.load(.acquire) == 0);
        h.gpa.free(h.slots);
        h.gpa.free(h.installed_seq);
        h.gpa.free(h.would_deny);
        h.denied.deinit(h.gpa);
        h.gpa.destroy(h.denied_out);
        h.gpa.destroy(h);
    }

    /// The metrics listener's slot, if it has one.
    pub fn listenerSlot(h: *const Hub) ?usize {
        return if (h.slots.len > h.installed_seq.len) h.installed_seq.len else null;
    }

    /// The builder hands shard `i` copy `c`; one it never took is freed.
    pub fn offer(h: *Hub, i: usize, c: *Copy) void {
        if (h.slots[i].swap(c, .acq_rel)) |old| {
            _ = h.replaced.fetchAdd(1, .monotonic);
            h.release(old);
        }
    }

    /// Lets go of one reference to `c`; the last frees it.
    pub fn release(h: *Hub, c: *Copy) void {
        if (c.refs.fetchSub(1, .acq_rel) != 1) return;
        c.destroy(h.gpa);
        _ = h.live_copies.fetchSub(1, .release);
    }

    /// Shard `i`'s newest copy, if one came since it last looked.
    pub fn take(h: *Hub, i: usize) ?*Copy {
        return h.slots[i].swap(null, .acquire);
    }

    pub fn fence(h: *const Hub) u64 {
        return h.removed_through.load(.acquire);
    }

    /// Whether every shard has installed build `seq` or a later one.
    pub fn allInstalled(h: *const Hub, seq: u64) bool {
        for (h.installed_seq) |*s| if (s.load(.seq_cst) < seq) return false;
        return true;
    }

    /// The first shard that hasn't installed build `seq`, for an answer
    /// that names it.
    pub fn lagging(h: *const Hub, seq: u64) ?usize {
        for (h.installed_seq, 0..) |*s, i| if (s.load(.seq_cst) < seq) return i;
        return null;
    }
};

pub const Verdict = enum {
    ok,
    /// No copy yet: the node is still starting. Retryable.
    not_ready,
    /// A removal applied that this shard's copy doesn't show yet.
    /// Retryable; the admin socket is exempt.
    fenced,
    /// A key id at or past the copy's horizon. Retryable.
    not_visible,
    unknown_key,
    revoked,
    disabled,
    /// No grant covers the namespace.
    no_namespace,
    /// A grant covers it, at too low a role.
    forbidden,
    /// The key is good, but an operator denied it on this node.
    denied,
};

pub const Local = struct {
    copy: ?*Copy = null,
    borrows: u32 = 0,

    /// Replaces this shard's copy with `c` and frees the old one. Between
    /// requests only: no borrow may be in flight.
    pub fn install(l: *Local, hub: *Hub, shard_id: usize, c: *Copy) void {
        l.adopt(hub, c);
        // Before the read of `install_waiters` that follows an install, as a
        // waiter counts itself before reading this: one sees the other.
        hub.installed_seq[shard_id].store(c.stamp.build_seq, .seq_cst);
    }

    /// `install` for a holder no one waits for: the metrics listener.
    pub fn adopt(l: *Local, hub: *Hub, c: *Copy) void {
        std.debug.assert(l.borrows == 0);
        if (l.copy) |old| hub.release(old);
        l.copy = c;
    }

    pub fn deinit(l: *Local, hub: *Hub) void {
        std.debug.assert(l.borrows == 0);
        if (l.copy) |c| hub.release(c);
        l.copy = null;
    }

    /// Whether the key `key_id` with secret hash `sha256` may act on
    /// namespace `ns` with role `need`, judged against this shard's copy.
    /// `admin_origin` (the admin socket) is exempt from the fence. With no
    /// `need`, the key alone is judged: the op acts on no namespace.
    pub fn check(l: *Local, hub: *const Hub, admin_origin: bool, key_id: u64, sha256: *const [32]u8, ns: []const u8, need: ?table.Role) Verdict {
        l.borrows += 1;
        defer l.borrows -= 1;
        return switch (l.holderOf(hub, admin_origin, key_id, sha256)) {
            .is => |who| roleVerdict(l.copy.?, who, ns, need),
            .no => |v| v,
        };
    }

    /// `check` for what shows something of every namespace, those still to
    /// be made among them: a grant on `*` itself, at any role.
    pub fn checkAll(l: *Local, hub: *const Hub, key_id: u64, sha256: *const [32]u8) Verdict {
        l.borrows += 1;
        defer l.borrows -= 1;
        return switch (l.holderOf(hub, false, key_id, sha256)) {
            .is => |who| if (l.copy.?.grantRole(who, "*") != null) .ok else .no_namespace,
            .no => |v| v,
        };
    }

    /// Whether a key this copy doesn't show may be the first admin's, which
    /// this node hasn't made yet.
    pub fn maybeFirstAdmin(l: *const Local, key_id: u64) bool {
        const c = l.copy orelse return false;
        return c.stamp.makes_admin and c.admin_key_id == 0 and machine.offServer(key_id);
    }

    /// The principal of an accepted key, or why it isn't one.
    fn holderOf(l: *const Local, hub: *const Hub, admin_origin: bool, key_id: u64, sha256: *const [32]u8) union(enum) { is: u64, no: Verdict } {
        // Before the fence, though used after it: a shard that misses a denial
        // taken back sees the fence, if the key's revoke raised it before that.
        const denied = hub.denied.has(key_id, sha256);
        const c: *const Copy = l.copy orelse return .{ .no = .not_ready };
        if (!admin_origin and c.stamp.removed_through < hub.fence()) return .{ .no = .fenced };
        const who = switch (c.authenticate(key_id, sha256)) {
            .ok => |p| p,
            .not_visible => return .{ .no = .not_visible },
            .unknown_key => return .{ .no = .unknown_key },
            .revoked => return .{ .no = .revoked },
            .disabled => return .{ .no = .disabled },
        };
        // Before the role: a denied key learns nothing of its grants.
        return if (denied) .{ .no = .denied } else .{ .is = who };
    }

    fn roleVerdict(c: *const Copy, principal: u64, ns: []const u8, need: ?table.Role) Verdict {
        const least = need orelse return .ok;
        const role = c.roleOn(principal, ns) orelse return .no_namespace;
        return if (role.level() >= least.level()) .ok else .forbidden;
    }

    /// `check` for a request another shard sent here, whose client's key
    /// that shard already accepted: by its ids, as the key itself isn't
    /// sent on. `known` is only ever what a shard of this node carried; a
    /// client that names a key is judged by `check`, which wants its secret.
    pub fn checkCarried(l: *Local, hub: *const Hub, known: Asker.Known, seen: u64, ns: []const u8, need: ?table.Role) Carried {
        l.borrows += 1;
        defer l.borrows -= 1;
        const c: *const Copy = l.copy orelse return .{ .verdict = .not_ready, .copy = .older };
        const copy: Carried.Age = switch (std.math.order(c.stamp.build_seq, seen)) {
            .lt => .older,
            .eq => .same,
            .gt => .newer,
        };
        // By this copy's hash: an id gets another one only after a restart
        // that lost the log's end, and then every copy is new. Before the
        // fence, as in `check`.
        const row = c.key(known.key);
        const denied = if (row) |r| hub.denied.has(known.key, &r.sha256) else false;
        if (c.stamp.removed_through < hub.fence()) return .{ .verdict = .fenced, .copy = copy };
        const k = row orelse return .{ .verdict = .unknown_key, .copy = copy };
        if (k.revoked) return .{ .verdict = .revoked, .copy = copy };
        const holder = c.principal(k.principal_id);
        if (holder == null or k.principal_id != known.principal) return .{ .verdict = .unknown_key, .copy = copy };
        if (!holder.?.enabled) return .{ .verdict = .disabled, .copy = copy };
        if (denied) return .{ .verdict = .denied, .copy = copy };
        return .{ .verdict = roleVerdict(c, known.principal, ns, need), .copy = copy };
    }

    /// Whether what was let in here and has waited since may still be
    /// answered: `.ok`, a final no, or `.not_ready` for a no that can't be
    /// explained. Never one to ask again about, as nothing would. So the
    /// fence is no reason: a key whose revoke has answered would keep its
    /// read, for a later wake to serve. `seen` is the build that let it in; a
    /// no from an older one is not final: the newer one said yes, and judges
    /// it when it comes here, if it holds a removal. `ns` is null for a
    /// namespace this shard has no name for.
    pub fn checkHeld(l: *Local, hub: *const Hub, known: Asker.Known, seen: u64, ns: ?[]const u8, need: ?table.Role) Verdict {
        l.borrows += 1;
        defer l.borrows -= 1;
        const c: *const Copy = l.copy orelse return .not_ready;
        const older = c.stamp.build_seq < seen;
        // Denied by the id alone while its row, and so its hash, isn't here.
        // The key may be another one of that id, given out after a restart
        // that lost the log's end.
        const k = c.key(known.key) orelse return if (hub.denied.hasId(known.key)) .not_ready else if (older) .ok else .unknown_key;
        if (hub.denied.has(known.key, &k.sha256)) return .denied;
        const verdict: Verdict = no: {
            if (k.revoked) break :no .revoked;
            const holder = c.principal(k.principal_id);
            if (holder == null or k.principal_id != known.principal) break :no .unknown_key;
            if (!holder.?.enabled) break :no .disabled;
            break :no roleVerdict(c, known.principal, ns orelse break :no .not_ready, need);
        };
        return switch (verdict) {
            .ok, .not_ready => verdict,
            else => if (older) .ok else verdict,
        };
    }
};

/// What a shard makes of a request another one let in.
pub const Carried = struct {
    verdict: Verdict,
    /// This shard's copy, against the one that judged the request first.
    copy: Age,

    pub const Age = enum { older, same, newer };

    /// A no from an older copy is never final: the grant or key the first
    /// shard went by may not have reached this one. A denial is no part of a
    /// copy.
    pub fn says(c: Carried) enum { yes, no, ask_again } {
        return switch (c.verdict) {
            .ok => .yes,
            .denied => .no,
            .not_ready, .fenced, .not_visible => .ask_again,
            .unknown_key, .revoked, .disabled, .no_namespace, .forbidden => if (c.copy == .older) .ask_again else .no,
        };
    }
};

/// Builds wait this long after the last build when only additions are
/// pending, so a scripted run of creates costs a build per 50 ms, not one
/// each. A removal builds at once.
pub const ADDITION_BUILD_MS: i64 = 50;
/// How long after a build that failed for memory the next is tried.
pub const RETRY_MS: i64 = 100;

pub const Builder = struct {
    dirty: bool = false,
    seq: u64 = 0,
    /// The fence the last build was stamped with.
    built_removed_through: u64 = 0,
    /// What shard 0 had applied when it last built, and what was on disk:
    /// the disk can be ahead, so neither stands for the other.
    built_applied: u64 = 0,
    built_watermark: u64 = 0,
    /// The lowest index of a field held back for its flush, or 0: each
    /// build recomputes it, and an apply lowers it.
    oldest_unflushed: u64 = 0,
    last_build_ms: i64 = std.math.minInt(i64) / 2,
    retry_at_ms: i64 = 0,
    /// The last change to keys in the log that shard 0 hadn't applied when
    /// it started, or 0. The fence stands there, and nothing is built until
    /// it applies: a build would lift the fence without that change.
    tail: u64 = 0,
    /// The start couldn't read shard 0's log to its end, so `tail` stands for
    /// what it can't know and never settles: another start has to read it.
    log_damaged: bool = false,
    makes_admin: bool = false,
    /// The last change to keys that applied. A row that is gone says nothing
    /// of when it went, so this stands for each of them.
    last_change: u64 = 0,

    pub fn removalPending(b: *const Builder, hub: *const Hub) bool {
        return hub.fence() > b.built_removed_through;
    }

    /// After an access entry applied on shard 0, on every replica. A
    /// refused entry wrote nothing and changes nothing here. One that
    /// lowers access against the last copy moves the fence and builds;
    /// anything else waits for its flush. Answers whether it moved the
    /// fence, which is what an answer to it waits on (`waits.zig`).
    pub fn applied(b: *Builder, hub: *Hub, prev: ?*const Copy, e: *const entry_mod.Entry, refused: bool) bool {
        if (refused or !isAccess(e)) return false;
        b.last_change = e.header.index;
        if (table.lowers(prev, e)) {
            markRemoval(b, hub, e.header.index);
            return true;
        }
        b.holdFor(e.header.index);
        return false;
    }

    /// A build must wait for `index` to reach the disk; 0 asks nothing.
    pub fn holdFor(b: *Builder, index: u64) void {
        if (index == 0) return;
        if (b.oldest_unflushed == 0 or index < b.oldest_unflushed) b.oldest_unflushed = index;
    }

    /// The flush reached `watermark`: what waited on it can build.
    pub fn flushed(b: *Builder, on_disk: u64) void {
        if (b.oldest_unflushed != 0 and on_disk >= b.oldest_unflushed) b.dirty = true;
    }

    pub fn shouldBuild(b: *const Builder, hub: *const Hub, now_ms: i64) bool {
        if (b.tail != 0 or !b.dirty or now_ms < b.retry_at_ms) return false;
        return b.removalPending(hub) or now_ms - b.last_build_ms >= ADDITION_BUILD_MS;
    }

    /// Every shard has the first copy, built with nothing of the log above
    /// what had applied: no key is accepted until `index` applies.
    pub fn holdForTail(b: *Builder, hub: *Hub, index: u64) void {
        std.debug.assert(hub.fence() < index);
        b.tail = index;
        hub.removed_through.store(index, .release);
    }

    /// At a start that found shard 0's log damaged: the part it couldn't read
    /// may revoke a key that the copies still show, so none is accepted until
    /// a repair and another start.
    pub fn holdForRepair(b: *Builder, hub: *Hub) void {
        b.holdForTail(hub, std.math.maxInt(u64));
        b.log_damaged = true;
    }

    /// Before each build. A new leader can cut the tail off a follower's
    /// log: the fence falls to the log's end then, or it would stand until
    /// the log grew that long again. While it holds, no applied removal has
    /// moved it, as each is below it; and nothing was built, so no copy is
    /// stamped with an index a later removal could take.
    pub fn settleTail(b: *Builder, hub: *Hub, applied_index: u64, log_end: u64) void {
        if (b.tail == 0 or b.log_damaged) return;
        if (log_end < b.tail) {
            b.tail = log_end;
            hub.removed_through.store(log_end, .release);
        }
        if (applied_index < b.tail) return;
        b.tail = 0;
        b.dirty = true;
    }

    /// How long shard 0 may sleep with the builder as it is: 0 only for a
    /// removal not yet built and not backing off.
    pub fn timeoutMs(b: *const Builder, hub: *const Hub, now_ms: i64) ?u32 {
        // The loop is kept up by committed entries left to apply, if any, and
        // sleeps as ever while none are.
        if (b.tail != 0 or !b.dirty) return null;
        if (now_ms < b.retry_at_ms) return @intCast(b.retry_at_ms - now_ms);
        if (b.removalPending(hub)) return 0;
        const at = b.last_build_ms + ADDITION_BUILD_MS;
        return if (at <= now_ms) 0 else @intCast(at - now_ms);
    }

    /// Builds one copy from `read` and publishes it to every slot, or on
    /// failure publishes nothing and stays dirty: built and filled whole,
    /// then counted, then offered. Shard 0's reference is installed in
    /// `local0` directly; the rest go to their slots. `applied_index` is
    /// the last entry `read` holds.
    pub fn buildAll(b: *Builder, hub: *Hub, local0: *Local, read: view_mod.ReadView, applied_index: u64, on_disk: u64, now_ms: i64) table.BuildError!void {
        const n = hub.slots.len;
        std.debug.assert(b.tail == 0);
        const stamp: table.Stamp = .{ .build_seq = b.seq + 1, .removed_through = hub.fence(), .watermark = on_disk, .makes_admin = b.makes_admin };
        const c = table.build(hub.gpa, read, local0.copy, stamp) catch |err| {
            b.retry_at_ms = now_ms + RETRY_MS;
            return err;
        };
        _ = hub.live_copies.fetchAdd(1, .monotonic);
        c.refs.store(@intCast(n), .monotonic);
        b.seq = stamp.build_seq;
        b.built_removed_through = stamp.removed_through;
        b.built_applied = applied_index;
        b.built_watermark = on_disk;
        b.oldest_unflushed = c.oldest_unflushed;
        b.dirty = false;
        b.last_build_ms = now_ms;
        b.retry_at_ms = 0;
        // Each offer's swap publishes the count and contents (release).
        for (1..n) |i| hub.offer(i, c);
        local0.install(hub, 0, c);
    }
};

/// What a build may hold: whatever is on disk. A store restored from a
/// snapshot holds rows up to the snapshot's last index with no log behind
/// them, and those are on disk too, so the restore base counts as
/// flushed.
pub fn watermark(flushed_index: u64, restore_base_index: u64) u64 {
    return @max(flushed_index, restore_base_index);
}

/// The one place the fence moves and the builder is told: a removal
/// applied at `index`.
pub fn markRemoval(b: *Builder, hub: *Hub, index: u64) void {
    if (index > hub.removed_through.load(.monotonic)) hub.removed_through.store(index, .release);
    b.dirty = true;
}

pub fn isAccess(e: *const entry_mod.Entry) bool {
    const t: entry_mod.EntryType = @fromBackingInt(@intCast(e.header.entry_type));
    return switch (t) {
        .access_principal_create, .access_key_create, .access_key_revoke, .access_key_delete, .access_grant, .access_ungrant, .access_principal_enable, .access_principal_delete, .access_auth_init => true,
        else => false,
    };
}

// ─── Tests ───────────────────────────────────────────────────────────────────

const testing = std.testing;
const Fixture = machine.Fixture;
const Role = table.Role;
const ae = @import("../protocol/access_entries.zig");

fn entryOf(comptime P: type, t: entry_mod.EntryType, index: u64, v: P.Value, buf: []u8) !entry_mod.Entry {
    return entry_mod.buildEntry(t, 0, 1, index, index, try P.encodeInto(buf, v));
}

test "access hub: a copy offered over one never taken frees it; a shard installs what it takes and reports the build" {
    var f = Fixture.init(0);
    defer f.deinit();
    const hub = try Hub.create(testing.allocator, 2, .count);
    defer hub.destroy();
    var l0: Local = .{};
    defer l0.deinit(hub);
    var l1: Local = .{};
    defer l1.deinit(hub);
    var b: Builder = .{ .dirty = true };
    try b.buildAll(hub, &l0, f.read(), 0, 0, 0);
    b.dirty = true;
    try b.buildAll(hub, &l0, f.read(), 0, 0, 100);
    // Shard 1 never took build 1: the slot holds build 2 alone.
    const got = hub.take(1).?;
    try testing.expectEqual(@as(u64, 2), got.stamp.build_seq);
    try testing.expect(hub.take(1) == null);
    try testing.expectEqual(@as(u64, 1), hub.replaced.load(.monotonic));
    l1.install(hub, 1, got);
    try testing.expect(hub.allInstalled(2));
    try testing.expect(!hub.allInstalled(3));
}

test "access hub: a failed build publishes nothing, stays dirty and backs off, even with a removal pending" {
    var f = Fixture.init(0);
    defer f.deinit();
    _ = try f.principalCreate(1, 1, "ci", &.{.{ .role = .reader, .pattern = "*" }});
    _ = try f.keyCreate(2, 10, 1);
    // Each allocation the build makes, failed once, until one builds.
    var fail_at: usize = 0;
    while (true) : (fail_at += 1) {
        var failing: table.OneShotFailing = .{ .inner = testing.allocator, .fail_at = fail_at };
        const hub = try Hub.create(testing.allocator, 3, .count);
        defer hub.destroy();
        hub.gpa = failing.allocator();
        var l0: Local = .{};
        var b: Builder = .{ .dirty = true };
        markRemoval(&b, hub, 2);
        b.buildAll(hub, &l0, f.read(), 2, 2, 10) catch |err| {
            try testing.expectEqual(error.OutOfMemory, err);
            try testing.expect(failing.failed);
        };
        if (!failing.failed) {
            defer l0.deinit(hub);
            try testing.expect(fail_at >= 2);
            try testing.expect(!b.dirty and b.seq == 1);
            break;
        }
        try testing.expect(b.dirty);
        try testing.expectEqual(@as(u64, 0), b.seq);
        try testing.expect(l0.copy == null);
        try testing.expect(hub.take(1) == null and hub.take(2) == null);
        // A removal is pending, yet shard 0 sleeps out the back-off
        // rather than spinning on a build that just failed.
        try testing.expect(b.removalPending(hub));
        try testing.expectEqual(@as(?u32, RETRY_MS - 5), b.timeoutMs(hub, 15));
        try testing.expect(!b.shouldBuild(hub, 15));
        try testing.expectEqual(@as(?u32, 0), b.timeoutMs(hub, 10 + RETRY_MS));
        hub.gpa = testing.allocator;
    }
}

test "access hub: a revoke moves the fence and builds; a no-op revoke moves nothing; a fenced shard answers fenced, the admin socket doesn't" {
    var f = Fixture.init(0);
    defer f.deinit();
    _ = try f.principalCreate(1, 1, "ci", &.{.{ .role = .writer, .pattern = "orders" }});
    _ = try f.keyCreate(2, 10, 1);
    const hub = try Hub.create(testing.allocator, 2, .count);
    defer hub.destroy();
    var l0: Local = .{};
    defer l0.deinit(hub);
    var l1: Local = .{};
    defer l1.deinit(hub);
    var b: Builder = .{ .dirty = true };
    try b.buildAll(hub, &l0, f.read(), 2, 2, 0);
    l1.install(hub, 1, hub.take(1).?);
    try testing.expectEqual(Verdict.ok, l1.check(hub, false, 10, &Fixture.hashOf(10), "orders", .writer));
    try testing.expectEqual(Verdict.forbidden, l1.check(hub, false, 10, &Fixture.hashOf(10), "orders", .admin));
    try testing.expectEqual(Verdict.no_namespace, l1.check(hub, false, 10, &Fixture.hashOf(10), "ledger", .reader));
    var buf: [64]u8 = undefined;
    // A revoke of a key no copy has: refused at apply, nothing moves.
    const noop = try entryOf(ae.KeyRevoke, .access_key_revoke, 3, .{ .key_id = 99, .principal_id = 1 }, &buf);
    _ = b.applied(hub, l0.copy, &noop, true);
    try testing.expectEqual(@as(u64, 0), hub.fence());
    try testing.expect(!b.dirty);
    // A real revoke: the fence moves at apply; shard 1 is fenced until it
    // installs the build that has it; the admin socket isn't.
    _ = try f.run(ae.KeyRevoke, .access_key_revoke, 4, .{ .key_id = 10, .principal_id = 1 });
    const rv = try entryOf(ae.KeyRevoke, .access_key_revoke, 4, .{ .key_id = 10, .principal_id = 1 }, &buf);
    _ = b.applied(hub, l0.copy, &rv, false);
    try testing.expectEqual(@as(u64, 4), hub.fence());
    try testing.expect(b.removalPending(hub));
    try testing.expectEqual(@as(?u32, 0), b.timeoutMs(hub, 1));
    try testing.expectEqual(Verdict.fenced, l1.check(hub, false, 10, &Fixture.hashOf(10), "orders", .writer));
    try testing.expectEqual(Verdict.ok, l1.check(hub, true, 10, &Fixture.hashOf(10), "orders", .writer));
    try testing.expect(b.shouldBuild(hub, 1));
    try b.buildAll(hub, &l0, f.read(), 2, 2, 1);
    try testing.expect(!b.removalPending(hub));
    l1.install(hub, 1, hub.take(1).?);
    try testing.expectEqual(Verdict.revoked, l1.check(hub, false, 10, &Fixture.hashOf(10), "orders", .writer));
}

test "access hub: a store restored above its log tip counts as flushed through the restore base" {
    try testing.expectEqual(@as(u64, 7), watermark(7, 0));
    try testing.expectEqual(@as(u64, 50), watermark(7, 50));
    try testing.expectEqual(@as(u64, 60), watermark(60, 50));
}

test "access hub: an addition waits for its flush, then builds no sooner than 50 ms after the last build" {
    var f = Fixture.init(0);
    defer f.deinit();
    const hub = try Hub.create(testing.allocator, 1, .count);
    defer hub.destroy();
    var l0: Local = .{};
    defer l0.deinit(hub);
    var b: Builder = .{ .dirty = true };
    try b.buildAll(hub, &l0, f.read(), 0, 0, 1000);
    _ = try f.principalCreate(5, 1, "ci", &.{});
    var buf: [256]u8 = undefined;
    const pc = try entryOf(ae.PrincipalCreate, .access_principal_create, 5, .{ .principal_id = 1, .name = "ci", .grants = .{ .bytes = "", .count = 0 } }, &buf);
    _ = b.applied(hub, l0.copy, &pc, false);
    try testing.expectEqual(@as(u64, 5), b.oldest_unflushed);
    try testing.expect(!b.dirty);
    try testing.expectEqual(@as(?u32, null), b.timeoutMs(hub, 1001));
    b.flushed(4);
    try testing.expect(!b.dirty);
    b.flushed(5);
    try testing.expect(b.dirty);
    try testing.expect(!b.shouldBuild(hub, 1020));
    try testing.expectEqual(@as(?u32, 30), b.timeoutMs(hub, 1020));
    try testing.expect(b.shouldBuild(hub, 1050));
    try b.buildAll(hub, &l0, f.read(), 5, 5, 1050);
    try testing.expect(l0.copy.?.principal(1) != null);
    try testing.expectEqual(@as(u64, 0), b.oldest_unflushed);
}

test "access hub: what waits is judged by the copy and the denials alone: a no is final unless a newer copy let it in, and a removal not built is no reason" {
    var f = Fixture.init(0);
    defer f.deinit();
    _ = try f.principalCreate(1, 1, "ci", &.{.{ .role = .reader, .pattern = "team-a" }});
    for (0..2) |i| _ = try f.keyCreate(2 + i, 100 + i, 1);
    const hub = try Hub.create(testing.allocator, 1, .require);
    defer hub.destroy();
    var l: Local = .{};
    defer l.deinit(hub);
    var b: Builder = .{ .dirty = true };
    const known: Asker.Known = .{ .principal = 1, .key = 100 };
    try testing.expectEqual(Verdict.not_ready, l.checkHeld(hub, known, 1, "team-a", .reader));
    try b.buildAll(hub, &l, f.read(), 3, 3, 0);

    const Case = struct { who: Asker.Known = .{ .principal = 1, .key = 100 }, ns: ?[]const u8 = "team-a", need: Role = .reader, want: Verdict, older: Verdict };
    const cases = [_]Case{
        .{ .want = .ok, .older = .ok },
        .{ .need = .writer, .want = .forbidden, .older = .ok },
        .{ .ns = "team-b", .want = .no_namespace, .older = .ok },
        .{ .ns = null, .want = .not_ready, .older = .not_ready },
        .{ .who = .{ .principal = 2, .key = 100 }, .want = .unknown_key, .older = .ok },
        .{ .who = .{ .principal = 1, .key = 300 }, .want = .unknown_key, .older = .ok },
    };
    // Another key's removal applied and isn't built yet.
    for ([_]u64{ 0, 50 }) |fence| {
        hub.removed_through.store(fence, .release);
        for (cases) |c| {
            try testing.expectEqual(c.want, l.checkHeld(hub, c.who, 1, c.ns, c.need));
            try testing.expectEqual(c.older, l.checkHeld(hub, c.who, 2, c.ns, c.need));
        }
    }
    hub.removed_through.store(0, .release);

    // A denied key, and one whose row isn't here yet.
    _ = try hub.denied.deny(.{ .id = 101, .sha256 = Fixture.hashOf(101) });
    _ = try hub.denied.deny(.{ .id = 300, .sha256 = Fixture.hashOf(300) });
    // Another key of a good one's id.
    _ = try hub.denied.deny(.{ .id = 100, .sha256 = Fixture.hashOf(300) });
    for ([_]u64{ 1, 2 }) |seen| {
        try testing.expectEqual(Verdict.denied, l.checkHeld(hub, .{ .principal = 1, .key = 101 }, seen, "team-a", .reader));
        try testing.expectEqual(Verdict.not_ready, l.checkHeld(hub, .{ .principal = 1, .key = 300 }, seen, "team-a", .reader));
        try testing.expectEqual(Verdict.ok, l.checkHeld(hub, known, seen, "team-a", .reader));
    }

    _ = try f.run(ae.KeyRevoke, .access_key_revoke, 4, .{ .key_id = 100, .principal_id = 1 });
    b.dirty = true;
    try b.buildAll(hub, &l, f.read(), 4, 4, 100);
    try testing.expectEqual(Verdict.revoked, l.checkHeld(hub, known, 1, "team-a", .reader));
    try testing.expectEqual(Verdict.revoked, l.checkHeld(hub, known, 2, "team-a", .reader));
    try testing.expectEqual(Verdict.ok, l.checkHeld(hub, known, 3, "team-a", .reader));
}

test "access hub: threaded stress, copies hand off and free under load, and no shard allows a key once it is denied, nor as its revoke takes over" {
    const KEYS = 24;
    const READERS = 3;
    var gpa_state: std.heap.DebugAllocator(.{ .thread_safe = true }) = .init;
    defer std.debug.assert(gpa_state.deinit() == .ok);
    const gpa = gpa_state.allocator();

    var f = Fixture.init(0);
    defer f.deinit();
    _ = try f.principalCreate(1, 1, "ci", &.{.{ .role = .writer, .pattern = "*" }});
    for (0..KEYS) |i| _ = try f.keyCreate(2 + i, 100 + i, 1);
    const flushed: u64 = 1 + KEYS;

    // One shard more than readers, never taking: every build replaces its
    // slot's copy while the readers race, and the stop finds it untaken.
    const IDLE = READERS + 1;
    const hub = try Hub.create(gpa, IDLE + 1, .count);
    var locals: [IDLE + 1]Local = @splat(.{});
    var b: Builder = .{ .dirty = true };
    try b.buildAll(hub, &locals[0], f.read(), flushed, flushed, 0);
    for (1..READERS + 1) |i| locals[i].install(hub, i, hub.take(i).?);

    // Per key: whether it was denied, which its revoke then takes over from.
    var revoked: [KEYS]Atomic(bool) = @splat(.init(false));
    var stop: Atomic(bool) = .init(false);
    var violations: Atomic(u32) = .init(0);

    const Reader = struct {
        fn run(h: *Hub, l: *Local, id: usize, rv: *[KEYS]Atomic(bool), st: *Atomic(bool), bad: *Atomic(u32)) void {
            var n: usize = 0;
            var last_seq: u64 = 0;
            while (!st.load(.acquire)) : (n += 1) {
                if (h.take(id)) |c| l.install(h, id, c);
                // A copy this shard holds is live, and never older than
                // the one before it: a freed one read here would fail one.
                const held = l.copy.?;
                if (held.refs.load(.acquire) < 1 or held.stamp.build_seq < last_seq) _ = bad.fetchAdd(1, .monotonic);
                last_seq = held.stamp.build_seq;
                const k = n % KEYS;
                const was_revoked = rv[k].load(.acquire);
                const v = l.check(h, false, 100 + k, &Fixture.hashOf(100 + k), "orders", .writer);
                if (was_revoked and v == .ok) _ = bad.fetchAdd(1, .monotonic);
            }
            if (h.take(id)) |c| l.install(h, id, c);
        }
    };
    var threads: [READERS]std.Thread = undefined;
    for (&threads, 1..) |*t, i| t.* = try std.Thread.spawn(.{}, Reader.run, .{ hub, &locals[i], i, &revoked, &stop, &violations });

    // The builder: revoke each key in turn, as shard 0 does: rows, then
    // the fence, then a build; between revokes, extra builds churn copies.
    var index: u64 = flushed + 1;
    // Each is denied before its revoke and until after it, so it is refused
    // at every moment from the denial on.
    for (0..KEYS) |k| {
        var buf: [64]u8 = undefined;
        const denial = try hub.denied.deny(.{ .id = 100 + k, .sha256 = Fixture.hashOf(100 + k) });
        revoked[k].store(true, .release);
        _ = try f.run(ae.KeyRevoke, .access_key_revoke, index, .{ .key_id = 100 + k, .principal_id = 1 });
        const e = try entryOf(ae.KeyRevoke, .access_key_revoke, index, .{ .key_id = 100 + k, .principal_id = 1 }, &buf);
        _ = b.applied(hub, locals[0].copy, &e, false);
        denial.on.store(false, .release);
        try b.buildAll(hub, &locals[0], f.read(), index, index, @intCast(index * 100));
        // Mixed: a grant lowered (a removal) and raised back (an addition,
        // flushed at once), each built.
        index += 1;
        const role: Role = if (k % 2 == 0) .reader else .writer;
        _ = try f.run(ae.GrantSet, .access_grant, index, .{ .principal_id = 1, .role = role, .pattern = "*" });
        const g = try entryOf(ae.GrantSet, .access_grant, index, .{ .principal_id = 1, .role = role, .pattern = "*" }, &buf);
        _ = b.applied(hub, locals[0].copy, &g, false);
        b.dirty = true;
        try b.buildAll(hub, &locals[0], f.read(), index, index, @intCast(index * 100 + 10));
        for (0..4) |_| {
            b.dirty = true;
            try b.buildAll(hub, &locals[0], f.read(), index, index, @intCast(index * 100 + 60));
        }
        index += 1;
    }
    stop.store(true, .release);
    for (threads) |t| t.join();
    try testing.expectEqual(@as(u32, 0), violations.load(.monotonic));
    for (1..READERS + 1) |i| try testing.expectEqual(b.seq, locals[i].copy.?.stamp.build_seq);
    try testing.expect(locals[IDLE].copy == null);
    try testing.expect(hub.replaced.load(.monotonic) >= b.seq - 1);
    for (&locals) |*l| l.deinit(hub);
    // Only the idle shard's slot still holds a reference.
    try testing.expectEqual(@as(i64, 1), hub.live_copies.load(.acquire));
    hub.destroy();
}

test "access hub: an unflushed upgrade, then a downgrade back to what the copy holds, moves no fence, and the copy keeps the lower role" {
    var f = Fixture.init(0);
    defer f.deinit();
    const hub = try Hub.create(testing.allocator, 1, .count);
    defer hub.destroy();
    var l0: Local = .{};
    defer l0.deinit(hub);
    _ = try f.principalCreate(1, 1, "ci", &.{.{ .role = .reader, .pattern = "*" }});
    var b: Builder = .{ .dirty = true };
    try b.buildAll(hub, &l0, f.read(), 1, 1, 0);
    var buf: [128]u8 = undefined;
    const up: ae.GrantSet.Value = .{ .principal_id = 1, .role = .writer, .pattern = "*" };
    _ = try f.run(ae.GrantSet, .access_grant, 10, up);
    _ = b.applied(hub, l0.copy, &(try entryOf(ae.GrantSet, .access_grant, 10, up, &buf)), false);
    const back: ae.GrantSet.Value = .{ .principal_id = 1, .role = .reader, .pattern = "*" };
    _ = try f.run(ae.GrantSet, .access_grant, 11, back);
    _ = b.applied(hub, l0.copy, &(try entryOf(ae.GrantSet, .access_grant, 11, back, &buf)), false);
    try testing.expectEqual(@as(u64, 0), hub.fence());
    try testing.expectEqual(@as(u64, 10), b.oldest_unflushed);
    b.dirty = true;
    try b.buildAll(hub, &l0, f.read(), 9, 9, 100);
    try testing.expectEqual(Role.reader, l0.copy.?.roleOn(1, "orders").?);
}

test "access hub: at boot the copy is built before the deferred tail applies; a removal in the tail moves the fence against it, and the first tick builds" {
    var f = Fixture.init(0);
    defer f.deinit();
    const hub = try Hub.create(testing.allocator, 2, .count);
    defer hub.destroy();
    var l0: Local = .{};
    defer l0.deinit(hub);
    var l1: Local = .{};
    defer l1.deinit(hub);
    // What replayed before the copy: a principal and its key.
    _ = try f.principalCreate(1, 1, "ci", &.{});
    _ = try f.keyCreate(2, 10, 1);
    // The boot build (`installAccessAtBoot`), every shard installing it.
    var b: Builder = .{ .dirty = true };
    try b.buildAll(hub, &l0, f.read(), 2, 2, 0);
    l1.install(hub, 1, hub.take(1).?);
    try testing.expect(l1.copy.?.key(10) != null);
    // The deferred tail: a revoke, compared against the boot copy.
    var buf: [64]u8 = undefined;
    const rv: ae.KeyRevoke.Value = .{ .key_id = 10, .principal_id = 1 };
    _ = try f.run(ae.KeyRevoke, .access_key_revoke, 3, rv);
    _ = b.applied(hub, l0.copy, &(try entryOf(ae.KeyRevoke, .access_key_revoke, 3, rv, &buf)), false);
    try testing.expect(b.dirty);
    try testing.expectEqual(@as(u64, 3), hub.fence());
    try testing.expectEqual(Verdict.fenced, l1.check(hub, false, 10, &Fixture.hashOf(10), "orders", .reader));
    try testing.expectEqual(@as(?u32, 0), b.timeoutMs(hub, 1));
    // The first tick builds it.
    try testing.expect(b.shouldBuild(hub, 1));
    try b.buildAll(hub, &l0, f.read(), 3, 3, 1);
    l1.install(hub, 1, hub.take(1).?);
    try testing.expectEqual(Verdict.revoked, l1.check(hub, false, 10, &Fixture.hashOf(10), "orders", .reader));
}

test "access hub: a removal built inside the 50 ms window carries an addition already flushed" {
    var f = Fixture.init(0);
    defer f.deinit();
    const hub = try Hub.create(testing.allocator, 1, .count);
    defer hub.destroy();
    var l0: Local = .{};
    defer l0.deinit(hub);
    _ = try f.principalCreate(1, 1, "ci", &.{});
    _ = try f.keyCreate(2, 10, 1);
    var b: Builder = .{ .dirty = true };
    try b.buildAll(hub, &l0, f.read(), 2, 2, 1000);
    var buf: [256]u8 = undefined;
    // An addition, flushed but held back by the window.
    _ = try f.principalCreate(5, 2, "ops", &.{});
    const pc = try entryOf(ae.PrincipalCreate, .access_principal_create, 5, .{ .principal_id = 2, .name = "ops", .grants = .{ .bytes = "", .count = 0 } }, &buf);
    _ = b.applied(hub, l0.copy, &pc, false);
    b.flushed(5);
    try testing.expect(!b.shouldBuild(hub, 1010));
    // A removal 10 ms into the window builds at once, and carries it.
    const rv: ae.KeyRevoke.Value = .{ .key_id = 10, .principal_id = 1 };
    _ = try f.run(ae.KeyRevoke, .access_key_revoke, 6, rv);
    _ = b.applied(hub, l0.copy, &(try entryOf(ae.KeyRevoke, .access_key_revoke, 6, rv, &buf)), false);
    try testing.expect(b.shouldBuild(hub, 1010));
    try b.buildAll(hub, &l0, f.read(), 5, 5, 1010);
    try testing.expect(l0.copy.?.principal(2) != null);
    try testing.expect(l0.copy.?.authenticate(10, &Fixture.hashOf(10)) == .revoked);
    try testing.expect(!b.removalPending(hub));
}

test "access hub: a log cut below the change to keys a start waits for lowers the fence to its end, and a removal after it fences again" {
    var f = Fixture.init(0);
    defer f.deinit();
    const hub = try Hub.create(testing.allocator, 1, .count);
    defer hub.destroy();
    var l0: Local = .{};
    defer l0.deinit(hub);
    var b: Builder = .{ .dirty = true };
    try b.buildAll(hub, &l0, f.read(), 3, 3, 0);
    b.holdForTail(hub, 9);
    b.settleTail(hub, 5, 12);
    try testing.expectEqual(@as(u64, 9), hub.fence());
    // Cut to 7, which hasn't applied either.
    b.settleTail(hub, 5, 7);
    try testing.expectEqual(@as(u64, 7), hub.fence());
    try testing.expect(!b.shouldBuild(hub, 1000) and b.timeoutMs(hub, 1000) == null);
    // Longer again: what came after the cut isn't waited for.
    b.settleTail(hub, 7, 20);
    try testing.expect(b.shouldBuild(hub, 1000));
    try b.buildAll(hub, &l0, f.read(), 7, 7, 1000);
    const sha: [32]u8 = @splat(1);
    try testing.expectEqual(Verdict.not_visible, l0.check(hub, false, 1, &sha, "", null));
    markRemoval(&b, hub, 8);
    try testing.expectEqual(Verdict.fenced, l0.check(hub, false, 1, &sha, "", null));
}
