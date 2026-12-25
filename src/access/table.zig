//! A copy of the access state, as the node's shards authorize against it:
//! built by shard 0 from its access rows once per build, immutable once
//! published, and shared by every shard under a reference count
//! (`access/hub.zig`). Nothing in a copy but `refs` is written after it is
//! published; the last holder to release it frees it.
//!
//! What a copy holds is the flushed baseline plus flushed additions: a
//! field whose setting is past the build's watermark (not yet on disk)
//! holds the weaker of its new value and its value in the previous copy.
//! So an unflushed upgrade waits for its flush, and an unflushed downgrade
//! takes effect at once; a failing disk can delay access, never keep it.
//!
//! Lookups take ids and return values; nothing hands out a pointer or an
//! index into a copy, so nothing can outlive the copy it came from.

const std = @import("std");
const builtin = @import("builtin");
const view_mod = @import("../contract/view.zig");
const access_entries = @import("../protocol/access_entries.zig");
const machine = @import("machine.zig");
const entry_mod = @import("../storage/ual/entry.zig");
const schema = @import("../protocol/schema.zig");

const ReadView = view_mod.ReadView;
const Allocator = std.mem.Allocator;
pub const Role = machine.Role;

const MAX_PATTERN = access_entries.Pattern.bound;

pub const Key = struct {
    id: u64,
    principal_id: u64,
    sha256: [32]u8,
    revoked: bool,
};

pub const Principal = struct {
    id: u64,
    /// Told to the holder of a key just accepted, and to nobody else.
    name: []const u8,
    enabled: bool,
    grants_start: u32,
    grants_len: u32,
};

pub const Grant = struct {
    role: Role,
    pattern_len: u8,
    pattern: [MAX_PATTERN]u8,

    pub fn patternOf(g: *const Grant) []const u8 {
        return g.pattern[0..g.pattern_len];
    }
};

/// What a build stamps a copy with, read before it walks the rows.
pub const Stamp = struct {
    build_seq: u64,
    /// The node-wide removal fence as it stood when the build started.
    removed_through: u64,
    /// The highest index whose additions this copy may hold: what is on
    /// disk.
    watermark: u64,
    /// Whether this node makes the first admin. While a copy shows none, a
    /// key made off the server may be the one it is about to be made with.
    makes_admin: bool = false,
};

pub const Copy = struct {
    /// Holders of this copy: set once before it is published, then only
    /// counted down. The only word written after publish.
    refs: std.atomic.Value(u32) = .init(0),
    /// The copy's own memory: filled by `build` on shard 0, then touched
    /// only by the last holder's `destroy`. Shards read one copy at once,
    /// so every read takes `*const Copy`, through which the arena can't
    /// allocate.
    arena: std.heap.ArenaAllocator,
    stamp: Stamp,
    /// Counter ids at or past this may exist but aren't in this copy yet:
    /// the lowest id whose create is past the watermark, else the next id.
    next_key_id: u64,
    /// The first admin's key, or 0 while keys aren't initialized or that
    /// key is held back: an id made off the server may exist until then.
    /// It stays set once that key is deleted.
    admin_key_id: u64,
    /// Sorted by id.
    keys: []const Key,
    /// Sorted by id.
    principals: []const Principal,
    grants: []const Grant,
    /// The lowest index of a field this build held back for its flush, or
    /// 0: what the builder must flush, and then build again.
    oldest_unflushed: u64,

    pub fn destroy(c: *Copy, gpa: Allocator) void {
        var arena = c.arena;
        gpa.destroy(c);
        arena.deinit();
    }

    pub fn key(c: *const Copy, id: u64) ?Key {
        const i = std.sort.binarySearch(Key, c.keys, id, cmpKey) orelse return null;
        return c.keys[i];
    }

    pub fn principal(c: *const Copy, id: u64) ?Principal {
        const i = std.sort.binarySearch(Principal, c.principals, id, cmpPrincipal) orelse return null;
        return c.principals[i];
    }

    /// The role `principal_id` holds on `pattern` exactly, or null.
    pub fn grantRole(c: *const Copy, principal_id: u64, pattern: []const u8) ?Role {
        const p = c.principal(principal_id) orelse return null;
        for (c.grants[p.grants_start..][0..p.grants_len]) |*g| {
            if (std.mem.eql(u8, g.patternOf(), pattern)) return g.role;
        }
        return null;
    }

    /// The highest role any of `principal_id`'s grants gives on namespace
    /// `ns`, or null.
    pub fn roleOn(c: *const Copy, principal_id: u64, ns: []const u8) ?Role {
        const p = c.principal(principal_id) orelse return null;
        var best: ?Role = null;
        for (c.grants[p.grants_start..][0..p.grants_len]) |*g| {
            if (!machine.matches(g.patternOf(), ns)) continue;
            if (best == null or g.role.level() > best.?.level()) best = g.role;
        }
        return best;
    }

    /// Who a presented key is, judged against this copy alone. Every answer
    /// costs the same: the row is found, the secret compared and the
    /// principal looked up before any is given, so its timing doesn't say
    /// whether an id exists or why a key isn't accepted.
    pub fn authenticate(c: *const Copy, key_id: u64, sha256: *const [32]u8) Authentication {
        const found = c.key(key_id);
        const k = found orelse NO_KEY;
        const same_secret = std.crypto.timing_safe.eql([32]u8, k.sha256, sha256.*);
        const p = c.principal(k.principal_id);
        // Unused on some of the paths below: kept from being skipped there.
        std.mem.doNotOptimizeAway(same_secret);
        std.mem.doNotOptimizeAway(&p);
        if (builtin.is_test) {
            work_done.compared += 1;
            work_done.looked_up += 1;
        }
        // An id made off the server isn't the counter's, so its horizon
        // says nothing of one: it is looked up.
        const off_server = machine.offServer(key_id);
        if (!off_server and key_id >= c.next_key_id) return .not_visible;
        if (found == null) return if (off_server and c.admin_key_id == 0) .not_visible else .unknown_key;
        // Told apart for the operator only: a client gets one answer for
        // these and for an unknown key.
        if (!same_secret) return .unknown_key;
        if (k.revoked) return .revoked;
        const holder = p orelse return .unknown_key;
        if (!holder.enabled) return .disabled;
        return .{ .ok = k.principal_id };
    }
};

/// What an id with no row is compared against. Never accepted, whatever is
/// sent: the missing row is what answers.
const NO_KEY: Key = .{ .id = 0, .principal_id = 0, .sha256 = @splat(0), .revoked = false };

/// Tests only: how often `authenticate` did each half of its work.
threadlocal var work_done: struct { compared: u32 = 0, looked_up: u32 = 0 } = .{};

pub const Authentication = union(enum) {
    ok: u64,
    /// At or past the copy's key horizon: may be a key not on disk here
    /// yet. Retryable.
    not_visible,
    unknown_key,
    revoked,
    disabled,
};

fn cmpKey(id: u64, k: Key) std.math.Order {
    return std.math.order(id, k.id);
}

fn cmpPrincipal(id: u64, p: Principal) std.math.Order {
    return std.math.order(id, p.id);
}

fn weakerRole(a: ?Role, b: ?Role) ?Role {
    const x = a orelse return null;
    const y = b orelse return null;
    return if (x.level() <= y.level()) x else y;
}

/// Why a build failed: memory, or a row that doesn't decode (the store
/// is damaged; the build retries, as for memory, and says which).
pub const BuildError = error{ OutOfMemory, Malformed };

/// Builds a copy from `read` (shard 0's access rows), holding each
/// addition past `stamp.watermark` back to its value in `prev`. All or
/// nothing: any failure frees what it built and returns no copy.
pub fn build(gpa: Allocator, read: ReadView, prev: ?*const Copy, stamp: Stamp) BuildError!*Copy {
    var arena = std.heap.ArenaAllocator.init(gpa);
    errdefer arena.deinit();
    const a = arena.allocator();
    const wm = stamp.watermark;
    const m = try machine.meta(read);
    var oldest: u64 = 0;
    const noteHeld = struct {
        fn f(o: *u64, index: u64) void {
            if (o.* == 0 or index < o.*) o.* = index;
        }
    }.f;

    // Sized once from the counts: in an arena a list that grows leaves
    // every buffer it outgrew behind until the copy is freed (10x the
    // copy at the cap). Appends still check, should a count be off.
    var keys: std.ArrayList(Key) = try .initCapacity(a, m.keys);
    var horizon: u64 = m.next_key_id;
    var admin_key_id: u64 = m.admin_key_id;
    {
        var it = read.range(machine.KeyFam, "\x00");
        while (try it.next()) |item| {
            const v = item.value.v;
            const id = try machine.rowId(item.key);
            if (v.sha256.len != 32) return error.Malformed;
            if (v.created_index > wm) {
                noteHeld(&oldest, v.created_index);
                const was = if (prev) |p| p.key(id) else null;
                if (was == null) {
                    if (id < horizon) horizon = id;
                    if (id == admin_key_id) admin_key_id = 0;
                    continue;
                }
            }
            var k: Key = .{ .id = id, .principal_id = v.principal_id, .sha256 = undefined, .revoked = v.revoked };
            @memcpy(&k.sha256, v.sha256[0..32]);
            try keys.append(a, k);
        }
    }

    var principals: std.ArrayList(Principal) = try .initCapacity(a, m.principals);
    var grants: std.ArrayList(Grant) = blk: {
        var n: usize = 0;
        var it = read.range(machine.PrincipalFam, "\x00");
        while (try it.next()) |item| n += item.value.v.grants;
        break :blk try .initCapacity(a, n);
    };
    {
        var it = read.range(machine.PrincipalFam, "\x00");
        while (try it.next()) |item| {
            const v = item.value.v;
            const id = try machine.rowId(item.key);
            const was = if (prev) |p| p.principal(id) else null;
            if (v.created_index > wm) noteHeld(&oldest, v.created_index);
            if (v.created_index > wm and was == null) continue;
            var enabled = v.enabled;
            if (v.enabled_index > wm) {
                noteHeld(&oldest, v.enabled_index);
                // Disabled is weaker than enabled.
                enabled = v.enabled and (if (was) |w| w.enabled else false);
            }
            const start: u32 = @intCast(grants.items.len);
            var pb: [9]u8 = undefined;
            var git = read.range(machine.GrantFam, machine.grantPrefix(&pb, id));
            while (try git.next()) |g| {
                const pattern = g.key[9..];
                if (pattern.len > MAX_PATTERN) return error.Malformed;
                var role: ?Role = g.value.v.role;
                if (g.value.v.set_index > wm) {
                    noteHeld(&oldest, g.value.v.set_index);
                    role = weakerRole(role, if (prev) |p| p.grantRole(id, pattern) else null);
                }
                const r = role orelse continue;
                var gr: Grant = .{ .role = r, .pattern_len = @intCast(pattern.len), .pattern = undefined };
                @memcpy(gr.pattern[0..pattern.len], pattern);
                try grants.append(a, gr);
            }
            try principals.append(a, .{ .id = id, .name = try a.dupe(u8, v.name), .enabled = enabled, .grants_start = start, .grants_len = @as(u32, @intCast(grants.items.len)) - start });
        }
    }

    const c = try gpa.create(Copy);
    c.* = .{
        .refs = .init(0),
        .arena = undefined,
        .stamp = stamp,
        .next_key_id = horizon,
        .admin_key_id = admin_key_id,
        .keys = keys.items,
        .principals = principals.items,
        .grants = grants.items,
        .oldest_unflushed = oldest,
    };
    c.arena = arena;
    return c;
}

/// Whether entry `e`, applied and not refused, lowers someone's access
/// against `prev`, the copy the builder last made: a removal, which the
/// fence takes at once. Judged per field, conservatively: a key revoked, a
/// grant gone or lowered, a principal disabled or deleted. With no copy yet (boot,
/// before the first build) every removal-shaped entry counts.
pub fn lowers(prev: ?*const Copy, e: *const entry_mod.Entry) bool {
    const t: entry_mod.EntryType = @fromBackingInt(@intCast(e.header.entry_type));
    var d: schema.Diagnostic = .{};
    switch (t) {
        .access_key_revoke => {
            const c = access_entries.KeyRevoke.decodeAll(e.payload, &d) catch return true;
            const p = prev orelse return true;
            const k = p.key(c.key_id) orelse return false;
            return !k.revoked;
        },
        .access_ungrant => {
            const c = access_entries.Ungrant.decodeAll(e.payload, &d) catch return true;
            const p = prev orelse return true;
            return p.grantRole(c.principal_id, c.pattern) != null;
        },
        .access_grant => {
            const c = access_entries.GrantSet.decodeAll(e.payload, &d) catch return true;
            const p = prev orelse return true;
            const was = p.grantRole(c.principal_id, c.pattern) orelse return false;
            return c.role.level() < was.level();
        },
        .access_principal_enable => {
            const c = access_entries.Enable.decodeAll(e.payload, &d) catch return true;
            if (c.enabled) return false;
            const p = prev orelse return true;
            const was = p.principal(c.principal_id) orelse return false;
            return was.enabled;
        },
        .access_principal_delete => {
            const c = access_entries.PrincipalDelete.decodeAll(e.payload, &d) catch return true;
            const p = prev orelse return true;
            return p.principal(c.principal_id) != null;
        },
        else => return false,
    }
}

// ─── Tests ───────────────────────────────────────────────────────────────────

const testing = std.testing;
const Fixture = machine.Fixture;
const ae = access_entries;

fn stampAt(seq: u64, wm: u64) Stamp {
    return .{ .build_seq = seq, .removed_through = 0, .watermark = wm };
}

const H: [32]u8 = @splat(0xab);

/// Fails exactly the allocation numbered `fail_at` (from 0) and no other:
/// a build that swallowed that one failure would go on and finish, short.
pub const OneShotFailing = struct {
    inner: Allocator,
    fail_at: usize,
    count: usize = 0,
    failed: bool = false,

    pub fn allocator(self: *OneShotFailing) Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }
    fn alloc(ctx: *anyopaque, len: usize, al: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *OneShotFailing = @ptrCast(@alignCast(ctx));
        defer self.count += 1;
        if (self.count == self.fail_at) {
            self.failed = true;
            return null;
        }
        return self.inner.rawAlloc(len, al, ra);
    }
    fn resize(ctx: *anyopaque, m: []u8, al: std.mem.Alignment, n: usize, ra: usize) bool {
        const self: *OneShotFailing = @ptrCast(@alignCast(ctx));
        return self.inner.rawResize(m, al, n, ra);
    }
    fn remap(ctx: *anyopaque, m: []u8, al: std.mem.Alignment, n: usize, ra: usize) ?[*]u8 {
        const self: *OneShotFailing = @ptrCast(@alignCast(ctx));
        return self.inner.rawRemap(m, al, n, ra);
    }
    fn free(ctx: *anyopaque, m: []u8, al: std.mem.Alignment, ra: usize) void {
        const self: *OneShotFailing = @ptrCast(@alignCast(ctx));
        self.inner.rawFree(m, al, ra);
    }
};

test "access table: a build is all or nothing: failing any one allocation returns no copy, never a short one" {
    var f = Fixture.init(0);
    defer f.deinit();
    const N = 300;
    for (0..N) |i| {
        var nb: [16]u8 = undefined;
        const name = try std.fmt.bufPrint(&nb, "p{d}", .{i});
        try testing.expectEqual(null, try f.principalCreate(2 * i + 1, i + 1, name, &.{.{ .role = .reader, .pattern = "orders" }}));
        try testing.expectEqual(null, try f.keyCreate(2 * i + 2, i + 1, i + 1));
    }
    var fail_at: usize = 0;
    var points: usize = 0;
    while (true) : (fail_at += 1) {
        var one: OneShotFailing = .{ .inner = testing.allocator, .fail_at = fail_at };
        const got = build(one.allocator(), f.read(), null, stampAt(1, 2 * N));
        if (got) |c| {
            defer c.destroy(one.allocator());
            // Whole, whether or not an allocation failed along the way.
            try testing.expectEqual(@as(usize, N), c.keys.len);
            try testing.expectEqual(@as(usize, N), c.principals.len);
            try testing.expectEqual(@as(usize, N), c.grants.len);
            if (!one.failed) break;
        } else |err| {
            try testing.expectEqual(error.OutOfMemory, err);
            try testing.expect(one.failed);
            points += 1;
        }
    }
    // Every allocation the build makes was failed once: the sweep ends at
    // the first build none of whose allocations was numbered `fail_at`.
    try testing.expectEqual(fail_at, points);
    try testing.expect(points >= 3);
}

test "access table: a principal created past the watermark and absent from the last copy is left out, not added disabled" {
    var f = Fixture.init(0);
    defer f.deinit();
    _ = try f.principalCreate(1, 1, "ci", &.{.{ .role = .reader, .pattern = "orders" }});
    const c = try build(testing.allocator, f.read(), null, stampAt(1, 0));
    defer c.destroy(testing.allocator);
    try testing.expect(c.principal(1) == null);
    try testing.expectEqual(@as(usize, 0), c.principals.len);
    try testing.expectEqual(@as(u64, 1), c.oldest_unflushed);
}

test "access table: a build holds an addition past the watermark back, and takes it once flushed" {
    var f = Fixture.init(0);
    defer f.deinit();
    _ = try f.principalCreate(1, 1, "ci", &.{.{ .role = .reader, .pattern = "orders" }});
    _ = try f.keyCreate(2, 10, 1);
    const c1 = try build(testing.allocator, f.read(), null, stampAt(1, 1));
    defer c1.destroy(testing.allocator);
    // The key's create isn't flushed: past the horizon, not unknown.
    try testing.expectEqual(@as(u64, 10), c1.next_key_id);
    try testing.expectEqual(Authentication.not_visible, c1.authenticate(10, &Fixture.hashOf(10)));
    try testing.expectEqual(@as(u64, 2), c1.oldest_unflushed);
    const c2 = try build(testing.allocator, f.read(), c1, stampAt(2, 2));
    defer c2.destroy(testing.allocator);
    try testing.expectEqual(Authentication{ .ok = 1 }, c2.authenticate(10, &Fixture.hashOf(10)));
    try testing.expectEqual(@as(u64, 0), c2.oldest_unflushed);
    var wrong = H;
    wrong[0] ^= 1;
    try testing.expectEqual(Authentication.unknown_key, c2.authenticate(10, &wrong));
}

test "access table: interleaving A, a removal build between a create's apply and its flush loses nothing" {
    var f = Fixture.init(0);
    defer f.deinit();
    _ = try f.principalCreate(1, 1, "ci", &.{});
    _ = try f.keyCreate(2, 10, 1);
    _ = try f.keyCreate(3, 11, 1);
    const c0 = try build(testing.allocator, f.read(), null, stampAt(1, 3));
    defer c0.destroy(testing.allocator);
    // Create key 12 at 4 (flush fails); revoke key 11 at 5: build 1, then
    // the flush lands: build 2 has key 12.
    _ = try f.keyCreate(4, 12, 1);
    _ = try f.run(ae.KeyRevoke, .access_key_revoke, 5, .{ .key_id = 11, .principal_id = 1 });
    const b1 = try build(testing.allocator, f.read(), c0, stampAt(2, 3));
    defer b1.destroy(testing.allocator);
    try testing.expectEqual(Authentication.revoked, b1.authenticate(11, &Fixture.hashOf(11)));
    try testing.expectEqual(Authentication.not_visible, b1.authenticate(12, &Fixture.hashOf(12)));
    const b2 = try build(testing.allocator, f.read(), b1, stampAt(3, 5));
    defer b2.destroy(testing.allocator);
    try testing.expectEqual(Authentication{ .ok = 1 }, b2.authenticate(12, &Fixture.hashOf(12)));
    try testing.expectEqual(Authentication.revoked, b2.authenticate(11, &Fixture.hashOf(11)));
}

test "access table: an unflushed downgrade takes effect at once, an unflushed upgrade waits, a chain settles on the weakest" {
    var f = Fixture.init(0);
    defer f.deinit();
    _ = try f.principalCreate(1, 1, "ci", &.{.{ .role = .writer, .pattern = "orders" }});
    const base = try build(testing.allocator, f.read(), null, stampAt(1, 1));
    defer base.destroy(testing.allocator);
    // Downgrade, unflushed: reader at once.
    _ = try f.run(ae.GrantSet, .access_grant, 2, .{ .principal_id = 1, .role = .reader, .pattern = "orders" });
    const down = try build(testing.allocator, f.read(), base, stampAt(2, 1));
    defer down.destroy(testing.allocator);
    try testing.expectEqual(Role.reader, down.roleOn(1, "orders").?);
    // Upgrade to admin, unflushed: still reader.
    _ = try f.run(ae.GrantSet, .access_grant, 3, .{ .principal_id = 1, .role = .admin, .pattern = "orders" });
    const up = try build(testing.allocator, f.read(), down, stampAt(3, 2));
    defer up.destroy(testing.allocator);
    try testing.expectEqual(Role.reader, up.roleOn(1, "orders").?);
    // Flushed: admin.
    const done = try build(testing.allocator, f.read(), up, stampAt(4, 3));
    defer done.destroy(testing.allocator);
    try testing.expectEqual(Role.admin, done.roleOn(1, "orders").?);
}

test "access table: grant, ungrant, re-grant with the flush failing leaves neither; disable flushed and re-enable unflushed stays disabled" {
    var g = Fixture.init(0);
    defer g.deinit();
    _ = try g.principalCreate(1, 1, "ci", &.{.{ .role = .reader, .pattern = "orders" }});
    const g0 = try build(testing.allocator, g.read(), null, stampAt(1, 1));
    defer g0.destroy(testing.allocator);
    _ = try g.run(ae.Ungrant, .access_ungrant, 2, .{ .principal_id = 1, .pattern = "orders" });
    const g1 = try build(testing.allocator, g.read(), g0, stampAt(2, 1));
    defer g1.destroy(testing.allocator);
    try testing.expect(g1.roleOn(1, "orders") == null);
    _ = try g.run(ae.GrantSet, .access_grant, 3, .{ .principal_id = 1, .role = .reader, .pattern = "orders" });
    const g2 = try build(testing.allocator, g.read(), g1, stampAt(3, 2));
    defer g2.destroy(testing.allocator);
    try testing.expect(g2.roleOn(1, "orders") == null);
    // Disable flushed, re-enable unflushed: disabled.
    _ = try g.run(ae.Enable, .access_principal_enable, 4, .{ .principal_id = 1, .enabled = false });
    const g3 = try build(testing.allocator, g.read(), g2, stampAt(4, 4));
    defer g3.destroy(testing.allocator);
    _ = try g.run(ae.Enable, .access_principal_enable, 5, .{ .principal_id = 1, .enabled = true });
    const g4 = try build(testing.allocator, g.read(), g3, stampAt(5, 4));
    defer g4.destroy(testing.allocator);
    try testing.expect(!g4.principal(1).?.enabled);
}

test "access table: lowers names a revoke, an ungrant, a lower role, a disable and a delete against the last copy, and nothing else" {
    var f = Fixture.init(0);
    defer f.deinit();
    _ = try f.principalCreate(1, 1, "ci", &.{.{ .role = .writer, .pattern = "orders" }});
    _ = try f.keyCreate(2, 10, 1);
    const c = try build(testing.allocator, f.read(), null, stampAt(1, 2));
    defer c.destroy(testing.allocator);
    const Case = struct { t: entry_mod.EntryType, bytes: []const u8, want: bool };
    var b: [6][128]u8 = undefined;
    const cases = [_]Case{
        .{ .t = .access_key_revoke, .bytes = try ae.KeyRevoke.encodeInto(&b[0], .{ .key_id = 10, .principal_id = 1 }), .want = true },
        .{ .t = .access_key_revoke, .bytes = try ae.KeyRevoke.encodeInto(&b[1], .{ .key_id = 99, .principal_id = 1 }), .want = false },
        .{ .t = .access_ungrant, .bytes = try ae.Ungrant.encodeInto(&b[2], .{ .principal_id = 1, .pattern = "orders" }), .want = true },
        .{ .t = .access_grant, .bytes = try ae.GrantSet.encodeInto(&b[3], .{ .principal_id = 1, .role = .reader, .pattern = "orders" }), .want = true },
        .{ .t = .access_grant, .bytes = try ae.GrantSet.encodeInto(&b[4], .{ .principal_id = 1, .role = .admin, .pattern = "orders" }), .want = false },
        .{ .t = .access_principal_enable, .bytes = try ae.Enable.encodeInto(&b[5], .{ .principal_id = 1, .enabled = false }), .want = true },
    };
    for (cases) |k| {
        const e = entry_mod.buildEntry(k.t, 0, 1, 9, 9, k.bytes);
        try testing.expectEqual(k.want, lowers(c, &e));
        // Before any copy, every one counts: the boot build settles it.
        try testing.expect(lowers(null, &e));
    }
    // A delete of a principal the copy holds is a removal; the rest
    // below are not, against this copy.
    _ = try f.principalCreate(3, 2, "gone", &.{});
    _ = try f.keyCreate(4, 11, 1);
    _ = try f.run(ae.KeyRevoke, .access_key_revoke, 5, .{ .key_id = 11, .principal_id = 1 });
    const c2 = try build(testing.allocator, f.read(), c, stampAt(2, 5));
    defer c2.destroy(testing.allocator);
    var sb: [5]u8 = @splat(1);
    var b2: [8][160]u8 = undefined;
    const more = [_]Case{
        .{ .t = .access_principal_delete, .bytes = try ae.PrincipalDelete.encodeInto(&b2[0], .{ .principal_id = 2, .name = "gone" }), .want = true },
        .{ .t = .access_principal_delete, .bytes = try ae.PrincipalDelete.encodeInto(&b2[1], .{ .principal_id = 7, .name = "never" }), .want = false },
        .{ .t = .access_principal_create, .bytes = try ae.PrincipalCreate.encodeInto(&b2[2], .{ .principal_id = 3, .name = "new", .grants = .{ .bytes = "", .count = 0 } }), .want = false },
        .{ .t = .access_key_create, .bytes = try ae.KeyCreate.encodeInto(&b2[3], .{ .key_id = 12, .principal_id = 1, .sha256 = &(sb ++ @as([27]u8, @splat(0))) }), .want = false },
        .{ .t = .access_key_delete, .bytes = try ae.KeyDelete.encodeInto(&b2[4], .{ .key_id = 11, .sha256 = &Fixture.hashOf(11) }), .want = false },
        .{ .t = .access_principal_enable, .bytes = try ae.Enable.encodeInto(&b2[5], .{ .principal_id = 1, .enabled = true }), .want = false },
        .{ .t = .access_key_revoke, .bytes = try ae.KeyRevoke.encodeInto(&b2[6], .{ .key_id = 11, .principal_id = 1 }), .want = false },
        .{ .t = .access_grant, .bytes = try ae.GrantSet.encodeInto(&b2[7], .{ .principal_id = 1, .role = .writer, .pattern = "orders" }), .want = false },
    };
    _ = &sb;
    for (more) |k| {
        const e = entry_mod.buildEntry(k.t, 0, 1, 9, 9, k.bytes);
        errdefer std.debug.print("{t}\n", .{k.t});
        try testing.expectEqual(k.want, lowers(c2, &e));
    }
}

test "access table: size and build time at the cap" {
    var f = Fixture.init(0);
    defer f.deinit();
    var index: u64 = 1;
    var gl: [machine.MAX_GRANTS]ae.Grant.Value = undefined;
    var names: [machine.MAX_GRANTS][24]u8 = undefined;
    for (&gl, 0..) |*g, i| g.* = .{ .role = .writer, .pattern = std.fmt.bufPrint(&names[i], "tenant-namespace-{d:0>4}-*", .{i}) catch unreachable };
    var nb: [32]u8 = undefined;
    for (0..machine.MAX_PRINCIPALS) |p| {
        _ = try f.principalCreate(index, p + 1, try std.fmt.bufPrint(&nb, "principal-{d}", .{p}), &gl);
        index += 1;
        _ = try f.keyCreate(index, p + 1, p + 1);
        index += 1;
    }
    const started = @import("stdx").time.monotonicNs();
    const c = try build(testing.allocator, f.read(), null, stampAt(1, index));
    defer c.destroy(testing.allocator);
    const ns = @import("stdx").time.monotonicNs() - started;
    const bytes = c.keys.len * @sizeOf(Key) + c.principals.len * @sizeOf(Principal) + c.grants.len * @sizeOf(Grant);
    // Measured at the cap: 17.9 MB a copy, one per build. A bound, so a
    // layout change that grows it is seen here (`bench-access` times it).
    try testing.expect(bytes <= 18 << 20);
    _ = ns;
    try testing.expectEqual(@as(usize, machine.MAX_KEYS), c.keys.len);
}

test "access table: a namespace's role is the highest any matching pattern gives" {
    var f = Fixture.init(0);
    defer f.deinit();
    _ = try f.principalCreate(1, 1, "ci", &.{ .{ .role = .reader, .pattern = "*" }, .{ .role = .writer, .pattern = "team-a-*" } });
    const c = try build(testing.allocator, f.read(), null, stampAt(1, 1));
    defer c.destroy(testing.allocator);
    try testing.expectEqual(Role.writer, c.roleOn(1, "team-a-x").?);
    try testing.expectEqual(Role.reader, c.roleOn(1, "team-b-x").?);
    try testing.expect(c.roleOn(1, "_flo") == null);
}

test "access table: a copy holds nothing mutable but its count: no atomics or mutable pointers besides refs" {
    const info = @typeInfo(Copy).@"struct";
    inline for (info.field_names, info.field_types) |name, T| {
        if (comptime std.mem.eql(u8, name, "refs") or std.mem.eql(u8, name, "arena")) continue;
        switch (@typeInfo(T)) {
            .int, .bool => {},
            .pointer => |ptr| if (!ptr.attrs.@"const") @compileError("access copy field '" ++ name ++ "' is a mutable pointer"),
            .@"struct" => if (T != Stamp) @compileError("access copy field '" ++ name ++ "' is a struct that may hold mutable state"),
            else => @compileError("access copy field '" ++ name ++ "' is not plain immutable data"),
        }
    }
}

test "access table: every read of a shared copy takes it const, so no read can reach its arena" {
    // Every method on Copy but the last holder's `destroy`: found by
    // walking its declarations, so a new one is held to it too.
    const info = @typeInfo(Copy).@"struct";
    comptime var reads = 0;
    inline for (info.decl_names) |name| {
        const D = @TypeOf(@field(Copy, name));
        if (@typeInfo(D) != .@"fn") continue;
        const params = @typeInfo(D).@"fn".param_types;
        if (params.len == 0) continue;
        const first = params[0] orelse continue;
        if (first != *Copy and first != *const Copy) continue;
        if (comptime std.mem.eql(u8, name, "destroy")) continue;
        if (first != *const Copy) @compileError("Copy." ++ name ++ " must take *const Copy");
        reads += 1;
    }
    try testing.expect(reads >= 5);
    inline for (.{ build, lowers }) |f| {
        const prev = @typeInfo(@TypeOf(f)).@"fn".param_types[if (@TypeOf(f) == @TypeOf(build)) 2 else 0].?;
        if (prev != ?*const Copy) @compileError("a build reads the previous copy const");
    }
}

test "access table: every answer to a key is given after the same work, whatever the key" {
    const sha: [32]u8 = @splat(7);
    const wrong: [32]u8 = @splat(8);
    const zero: [32]u8 = @splat(0);
    var c: Copy = .{
        .arena = .init(testing.allocator),
        .stamp = .{ .build_seq = 1, .removed_through = 0, .watermark = 1 },
        .next_key_id = 10,
        .admin_key_id = 0,
        .keys = &.{
            .{ .id = 1, .principal_id = 1, .sha256 = sha, .revoked = false },
            .{ .id = 2, .principal_id = 1, .sha256 = sha, .revoked = true },
            .{ .id = 3, .principal_id = 2, .sha256 = sha, .revoked = false },
            .{ .id = 4, .principal_id = 9, .sha256 = sha, .revoked = false },
        },
        .principals = &.{
            .{ .id = 1, .name = "", .enabled = true, .grants_start = 0, .grants_len = 0 },
            .{ .id = 2, .name = "", .enabled = false, .grants_start = 0, .grants_len = 0 },
        },
        .grants = &.{},
        .oldest_unflushed = 0,
    };
    const Case = struct { u64, *const [32]u8, Authentication };
    for ([_]Case{
        .{ 1, &sha, .{ .ok = 1 } },
        .{ 1, &wrong, .unknown_key },
        .{ 2, &sha, .revoked },
        .{ 2, &wrong, .unknown_key },
        .{ 3, &sha, .disabled },
        // Its principal has no row.
        .{ 4, &sha, .unknown_key },
        .{ 5, &sha, .unknown_key },
        // The very value an id with no row is compared against.
        .{ 5, &zero, .unknown_key },
        .{ 0, &zero, .unknown_key },
        .{ 10, &sha, .not_visible },
        .{ 10, &zero, .not_visible },
        .{ machine.OFF_SERVER_FIRST, &sha, .not_visible },
    }) |case| {
        const id, const secret, const want = case;
        work_done = .{};
        try testing.expectEqual(want, c.authenticate(id, secret));
        try testing.expectEqual(@as(u32, 1), work_done.compared);
        try testing.expectEqual(@as(u32, 1), work_done.looked_up);
    }
}

test "access table: an id made off the server is looked up past the counter's horizon: not visible until keys are initialized, then unknown unless it is the admin's key with its secret" {
    var f = Fixture.init(0);
    defer f.deinit();
    const off = machine.OFF_SERVER_FIRST + 42;
    const other = off + 1;
    const sha = Fixture.hashOf(off);
    const wrong: [32]u8 = @splat(0xee);
    const before = try build(testing.allocator, f.read(), null, stampAt(1, 0));
    defer before.destroy(testing.allocator);
    try testing.expectEqual(Authentication.not_visible, before.authenticate(off, &sha));

    try testing.expectEqual(null, try f.authInit(5, 1, off, &sha));
    // Held back for its flush: still not a definite no.
    const held = try build(testing.allocator, f.read(), before, stampAt(2, 4));
    defer held.destroy(testing.allocator);
    try testing.expectEqual(@as(u64, 0), held.admin_key_id);
    try testing.expectEqual(Authentication.not_visible, held.authenticate(off, &sha));
    try testing.expectEqual(Authentication.not_visible, held.authenticate(other, &sha));

    const after = try build(testing.allocator, f.read(), held, stampAt(3, 5));
    defer after.destroy(testing.allocator);
    try testing.expectEqual(Authentication{ .ok = 1 }, after.authenticate(off, &sha));
    // A wrong secret answers as an id that isn't there.
    try testing.expectEqual(Authentication.unknown_key, after.authenticate(off, &wrong));
    try testing.expectEqual(Authentication.unknown_key, after.authenticate(other, &sha));
    // A counter id past the horizon is as it was.
    try testing.expectEqual(Authentication.not_visible, after.authenticate(1, &sha));

    _ = try f.run(ae.KeyRevoke, .access_key_revoke, 6, .{ .key_id = off, .principal_id = 1 });
    _ = try f.keyDelete(7, off);
    const gone = try build(testing.allocator, f.read(), after, stampAt(4, 7));
    defer gone.destroy(testing.allocator);
    try testing.expectEqual(@as(u64, off), gone.admin_key_id);
    try testing.expectEqual(Authentication.unknown_key, gone.authenticate(off, &sha));
}

test "access table: a damaged row of any kind a build reads is an error, not a panic, and no copy comes of it" {
    for ([_]u16{ machine.KeyFam.ID, machine.PrincipalFam.ID, machine.GrantFam.ID, machine.MetaFam.ID }) |fam| {
        var f = Fixture.init(0);
        defer f.deinit();
        _ = try f.principalCreate(1, 1, "ci", &.{.{ .role = .reader, .pattern = "*" }});
        _ = try f.keyCreate(2, 10, 1);
        try Fixture.damage(&f.store, fam);
        try testing.expectError(error.Malformed, build(testing.allocator, f.read(), null, stampAt(1, 2)));
    }
    // One that decodes, with a hash too short to be one.
    var f = Fixture.init(0);
    defer f.deinit();
    _ = try f.principalCreate(1, 1, "ci", &.{});
    _ = try f.keyCreate(2, 10, 1);
    var buf: [machine.KeyRow.max_size]u8 = undefined;
    const row = try machine.KeyRow.encodeInto(&buf, .{ .principal_id = 1, .sha256 = "short", .revoked = false, .created_index = 2 });
    var it = f.store.range(machine.KeyFam.ID, "\x00");
    const node = f.store.find(machine.KeyFam.ID, it.next().?.key()).?;
    f.store.replace(machine.KeyFam.ID, node, try f.store.allocator.dupe(u8, row));
    try testing.expectError(error.Malformed, build(testing.allocator, f.read(), null, stampAt(1, 2)));
    for ([_]u16{ machine.KeyFam.ID, machine.PrincipalFam.ID }) |fam| {
        var g = Fixture.init(0);
        defer g.deinit();
        _ = try g.principalCreate(1, 1, "ci", &.{});
        _ = try g.keyCreate(2, 10, 1);
        try Fixture.shortKey(&g.store, fam);
        try testing.expectError(error.Malformed, build(testing.allocator, g.read(), null, stampAt(1, 2)));
    }
}
