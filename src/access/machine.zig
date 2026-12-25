//! The access machine: principals, their keys and their grants, logged on
//! shard 0 alone. Every replica applies the same entries to the same rows;
//! what a shard authorizes against is a copy built from these rows by
//! shard 0 (`access/table.zig`), never the rows themselves.
//!
//! - `access.principal`, keyed by principal id: its name, whether it is
//!   enabled and the index that set that, and the index that created it.
//! - `access.name`, keyed by name: the principal id.
//! - `access.key`, keyed by key id: the principal, the secret's SHA-256,
//!   whether it is revoked, and the index that created it.
//! - `access.grant`, keyed by principal id then pattern: the role on that
//!   pattern and the index that set it. One role per pattern, so a grant
//!   on a pattern already held replaces its role.
//! - `access.meta`, one record: the next ids and how many principals and
//!   keys exist. Ids only rise, so none is ever given twice.
//!
//! Each field that can add access carries the index that set it, so the
//! copy builder can hold an addition back until it is on disk.
//!
//! A well-formed entry that can't apply is refused and writes nothing: the
//! op that proposes it checks the same rules first, so a refusal here is a
//! race lost across a leader change, never damage. Only an entry that
//! doesn't decode, or one logged anywhere but shard 0, halts.

const std = @import("std");
const schema = @import("../protocol/schema.zig");
const view_mod = @import("../contract/view.zig");
const machine_mod = @import("../contract/machine.zig");
const delivery = @import("../contract/delivery.zig");
const persistence = @import("../storage/persistence.zig");
const entry_mod = @import("../storage/ual/entry.zig");
const access_entries = @import("../protocol/access_entries.zig");
const ns_machine = @import("../namespace/machine.zig");

const Entry = entry_mod.Entry;
const EntryType = entry_mod.EntryType;
const View = view_mod.View;
const ReadView = view_mod.ReadView;
const KeySet = view_mod.KeySet;
const Result = persistence.Result;
const ApplyError = persistence.ApplyError;
const Int = schema.Int;
const Record = schema.Record;
const Stored = delivery.Stored;

pub const Role = access_entries.Role;
pub const MAX_GRANTS = access_entries.MAX_GRANTS;

/// The most keys that exist, revoked ones included: a copy of the table
/// holds every one, so a revoked key answers as revoked. Deleting a revoked
/// key makes room.
pub const MAX_KEYS: u32 = 4096;
/// The most principals: one per key at most is the common case, and a
/// principal with no key costs a row all the same.
pub const MAX_PRINCIPALS: u32 = MAX_KEYS;

/// The principal id the admin socket's own principal carries across a
/// forward. No logged principal may take it.
pub const LOCAL_ADMIN: u64 = std.math.maxInt(u64);
/// The node's own engine work, as a principal distinct from the admin
/// socket's. No logged principal may take it either.
pub const SYSTEM: u64 = std.math.maxInt(u64) - 1;

fn reserved(id: u64) bool {
    return id == LOCAL_ADMIN or id == SYSTEM;
}

/// The first id a principal or key is given; 0 is never one.
pub const FIRST_ID: u64 = 1;

/// Key ids split in two so neither source can take the other's. Below
/// this, the replicated counter gives them, to keys made through the
/// admin socket. From it, a key's id is fixed before the server sees it:
/// the first admin's, and keys made with `flo auth key generate`. A key
/// made there enters only through `auth_init`, which never moves the
/// counter, so a counter id is never one a file already holds.
pub const OFF_SERVER_FIRST: u64 = 1 << 63;
/// The last off-server id: the two above it are the node's own.
pub const OFF_SERVER_LAST: u64 = SYSTEM - 1;

pub fn offServer(id: u64) bool {
    return id >= OFF_SERVER_FIRST and id <= OFF_SERVER_LAST;
}

/// The first admin's name: kept for `auth_init`, refused to any other.
pub const ADMIN_NAME = "admin";

/// What a removal already made is refused with. Its answer tells that the
/// removal holds, so it waits for the disk as the first one's did.
pub const REVOKED_ALREADY = "key already revoked";
pub const DISABLED_ALREADY = "principal already disabled";
pub const NO_GRANT = "no such grant";
pub const SECRET_TAKEN = "a key with this secret exists";

pub const PrincipalRow = Record(&.{
    .{ .name = "name", .T = access_entries.Name },
    .{ .name = "enabled", .T = schema.Bool },
    .{ .name = "enabled_index", .T = Int(u64) },
    .{ .name = "created_index", .T = Int(u64) },
    .{ .name = "grants", .T = Int(u32) },
    // Its keys not revoked: a principal is deleted only with none.
    .{ .name = "live_keys", .T = Int(u32) },
});

pub const NameRow = Record(&.{
    .{ .name = "principal_id", .T = Int(u64) },
});

pub const KeyRow = Record(&.{
    .{ .name = "principal_id", .T = Int(u64) },
    .{ .name = "sha256", .T = access_entries.Sha256 },
    .{ .name = "revoked", .T = schema.Bool },
    .{ .name = "created_index", .T = Int(u64) },
});

pub const GrantRow = Record(&.{
    .{ .name = "role", .T = schema.Enum(Role) },
    .{ .name = "set_index", .T = Int(u64) },
});

pub const HashRow = Record(&.{
    .{ .name = "key_id", .T = Int(u64) },
});

pub const Meta = Record(&.{
    .{ .name = "next_principal_id", .T = Int(u64) },
    .{ .name = "next_key_id", .T = Int(u64) },
    .{ .name = "principals", .T = Int(u32) },
    .{ .name = "keys", .T = Int(u32) },
    // The first admin's key, set by `auth_init` alone and never cleared,
    // so keys are initialized once: deleting that key later leaves it set.
    .{ .name = "admin_key_id", .T = Int(u64) },
});

pub const PrincipalFam = view_mod.Family(84, "access.principal", .shard, Stored(PrincipalRow));
pub const NameFam = view_mod.Family(85, "access.name", .shard, Stored(NameRow));
pub const KeyFam = view_mod.Family(86, "access.key", .shard, Stored(KeyRow));
pub const GrantFam = view_mod.Family(87, "access.grant", .shard, Stored(GrantRow));
pub const MetaFam = view_mod.Family(88, "access.meta", .shard, Stored(Meta));
/// Keyed by a key's SHA-256: its key id. A hash is one key's across every
/// principal, so a create retried with the same secret finds the key it
/// made rather than making a second. Only shard 0's rows read it; the copy
/// shards authorize against doesn't hold it.
pub const HashFam = view_mod.Family(91, "access.hash", .shard, Stored(HashRow));

pub const INITIAL: Meta.Value = .{ .next_principal_id = FIRST_ID, .next_key_id = FIRST_ID, .principals = 0, .keys = 0, .admin_key_id = 0 };

const META_KEY = "ids";
/// An id's key bytes: big-endian, so a family iterates in id order.
pub const ID_KEY_LEN = 1 + 8;
/// A grant's key: the principal id, then the pattern, so a principal's
/// grants sort together.
const GRANT_KEY_LEN = 1 + 8 + access_entries.Pattern.bound;

pub fn idKey(buf: *[ID_KEY_LEN]u8, id: u64) []const u8 {
    var b: [8]u8 = undefined;
    std.mem.writeInt(u64, &b, id, .big);
    return view_mod.key(buf, "", &b) catch unreachable;
}

pub fn grantKey(buf: *[GRANT_KEY_LEN]u8, principal_id: u64, pattern: []const u8) []const u8 {
    std.debug.assert(pattern.len <= access_entries.Pattern.bound);
    buf[0] = 0;
    std.mem.writeInt(u64, buf[1..9], principal_id, .big);
    @memcpy(buf[9..][0..pattern.len], pattern);
    return buf[0 .. 9 + pattern.len];
}

/// Every grant key of `principal_id` starts with this.
pub fn grantPrefix(buf: *[ID_KEY_LEN]u8, principal_id: u64) []const u8 {
    buf[0] = 0;
    std.mem.writeInt(u64, buf[1..9], principal_id, .big);
    return buf[0..9];
}

/// The id a key's or principal's row is stored under, back from its key.
pub fn rowId(row_key: []const u8) error{Malformed}!u64 {
    if (row_key.len != 9) return error.Malformed;
    return std.mem.readInt(u64, row_key[1..9], .big);
}

fn nameKey(buf: *[1 + access_entries.Name.bound]u8, name: []const u8) []const u8 {
    return view_mod.key(buf, "", name) catch unreachable; // a checked name fits
}

fn metaKey(buf: *[1 + META_KEY.len]u8) []const u8 {
    return view_mod.key(buf, "", META_KEY) catch unreachable;
}

const HASH_KEY_LEN = 1 + 32;

fn hashKey(buf: *[HASH_KEY_LEN]u8, sha256: []const u8) []const u8 {
    std.debug.assert(sha256.len == 32);
    return view_mod.key(buf, "", sha256) catch unreachable;
}

/// Why `p` can't be a grant's pattern, or null: an exact namespace name,
/// `prefix-*` with a valid name before the `-`, or `*`. No pattern can
/// name a namespace starting with `_`, so none matches the system's.
/// The applier checks it, so it is part of the replicated state: any
/// change to it, looser or tighter, applies an old entry otherwise on
/// replay than it applied live, and is a format change.
pub fn patternRefusal(p: []const u8) ?[]const u8 {
    if (std.mem.eql(u8, p, "*")) return null;
    if (std.mem.endsWith(u8, p, "-*")) {
        const prefix = p[0 .. p.len - 2];
        if (prefix.len == 0) return "invalid pattern: a prefix pattern needs a prefix before '-*'";
        // The prefix is a name's start: it may end in '-' once '-*' follows.
        if (ns_machine.nameRefusal(prefix)) |why| return why;
        return null;
    }
    if (std.mem.indexOfScalar(u8, p, '*') != null) return "invalid pattern: '*' only as the whole pattern or after a trailing '-'";
    return ns_machine.nameRefusal(p);
}

/// Whether `pattern` covers namespace `ns`. `prefix-*` matches names that
/// start with `prefix-`, so `acme-*` never matches `acmecorp`.
pub fn matches(pattern: []const u8, ns: []const u8) bool {
    if (ns.len > 0 and ns[0] == '_') return false;
    if (std.mem.eql(u8, pattern, "*")) return true;
    if (std.mem.endsWith(u8, pattern, "-*")) return std.mem.startsWith(u8, ns, pattern[0 .. pattern.len - 1]) and ns.len > pattern.len - 1;
    return std.mem.eql(u8, pattern, ns);
}

// ─── Reads ─────────────────────────────────────────────────────────────────
// A row that doesn't decode is damage on disk, not a bug here: the reader says
// so, since a panic would take down the admin socket that could show it.

pub fn meta(read: ReadView) error{Malformed}!Meta.Value {
    var kb: [1 + META_KEY.len]u8 = undefined;
    const got = try read.get(MetaFam, metaKey(&kb));
    return if (got) |s| s.v else INITIAL;
}

pub fn principal(read: ReadView, id: u64) error{Malformed}!?PrincipalRow.Value {
    var kb: [ID_KEY_LEN]u8 = undefined;
    const got = try read.get(PrincipalFam, idKey(&kb, id));
    return if (got) |s| s.v else null;
}

pub fn principalByName(read: ReadView, name: []const u8) error{Malformed}!?u64 {
    if (name.len == 0 or name.len > access_entries.Name.bound) return null;
    var kb: [1 + access_entries.Name.bound]u8 = undefined;
    const got = try read.get(NameFam, nameKey(&kb, name));
    return if (got) |s| s.v.principal_id else null;
}

pub fn key(read: ReadView, id: u64) error{Malformed}!?KeyRow.Value {
    var kb: [ID_KEY_LEN]u8 = undefined;
    const got = try read.get(KeyFam, idKey(&kb, id));
    return if (got) |s| s.v else null;
}

/// The key whose secret hashes to `sha256`, or null.
pub fn keyByHash(read: ReadView, sha256: []const u8) error{Malformed}!?u64 {
    if (sha256.len != 32) return null;
    var kb: [HASH_KEY_LEN]u8 = undefined;
    const got = try read.get(HashFam, hashKey(&kb, sha256));
    return if (got) |s| s.v.key_id else null;
}

pub fn grant(read: ReadView, principal_id: u64, pattern: []const u8) error{Malformed}!?GrantRow.Value {
    if (pattern.len > access_entries.Pattern.bound) return null;
    var kb: [GRANT_KEY_LEN]u8 = undefined;
    const got = try read.get(GrantFam, grantKey(&kb, principal_id, pattern));
    return if (got) |s| s.v else null;
}

// ─── Apply ─────────────────────────────────────────────────────────────────

fn typeOf(e: *const Entry) EntryType {
    return @fromBackingInt(@intCast(e.header.entry_type));
}

fn decode(comptime P: type, e: *const Entry) ApplyError!P.Value {
    var diag: schema.Diagnostic = .{};
    return P.decodeAll(e.payload, &diag) catch error.Halt;
}

fn keys(e: *const Entry, out: *KeySet) error{OutOfMemory}!void {
    var idb: [8]u8 = undefined;
    const meta_k = META_KEY;
    switch (typeOf(e)) {
        .access_principal_create => {
            var d: schema.Diagnostic = .{};
            const c = access_entries.PrincipalCreate.decodeAll(e.payload, &d) catch return;
            std.mem.writeInt(u64, &idb, c.principal_id, .big);
            try out.add(PrincipalFam.ID, "", &idb);
            try out.add(NameFam.ID, "", c.name);
            try out.add(MetaFam.ID, "", meta_k);
            var it = c.grants.iterator();
            while (it.next() catch return) |g| {
                var gk: [8 + access_entries.Pattern.bound]u8 = undefined;
                @memcpy(gk[0..8], &idb);
                @memcpy(gk[8..][0..g.pattern.len], g.pattern);
                try out.add(GrantFam.ID, "", gk[0 .. 8 + g.pattern.len]);
            }
        },
        .access_key_create => {
            var d: schema.Diagnostic = .{};
            const c = access_entries.KeyCreate.decodeAll(e.payload, &d) catch return;
            std.mem.writeInt(u64, &idb, c.key_id, .big);
            try out.add(KeyFam.ID, "", &idb);
            std.mem.writeInt(u64, &idb, c.principal_id, .big);
            try out.add(PrincipalFam.ID, "", &idb);
            try out.add(MetaFam.ID, "", meta_k);
            if (c.sha256.len == 32) try out.add(HashFam.ID, "", c.sha256);
        },
        .access_auth_init => {
            var d: schema.Diagnostic = .{};
            const c = access_entries.AuthInit.decodeAll(e.payload, &d) catch return;
            std.mem.writeInt(u64, &idb, c.principal_id, .big);
            try out.add(PrincipalFam.ID, "", &idb);
            var gk: [8 + 1]u8 = undefined;
            @memcpy(gk[0..8], &idb);
            gk[8] = '*';
            try out.add(GrantFam.ID, "", &gk);
            try out.add(NameFam.ID, "", ADMIN_NAME);
            std.mem.writeInt(u64, &idb, c.key_id, .big);
            try out.add(KeyFam.ID, "", &idb);
            try out.add(MetaFam.ID, "", meta_k);
            if (c.sha256.len == 32) try out.add(HashFam.ID, "", c.sha256);
        },
        .access_key_revoke => {
            var d: schema.Diagnostic = .{};
            const c = access_entries.KeyRevoke.decodeAll(e.payload, &d) catch return;
            std.mem.writeInt(u64, &idb, c.key_id, .big);
            try out.add(KeyFam.ID, "", &idb);
            std.mem.writeInt(u64, &idb, c.principal_id, .big);
            try out.add(PrincipalFam.ID, "", &idb);
        },
        .access_key_delete => {
            var d: schema.Diagnostic = .{};
            const c = access_entries.KeyDelete.decodeAll(e.payload, &d) catch return;
            std.mem.writeInt(u64, &idb, c.key_id, .big);
            try out.add(KeyFam.ID, "", &idb);
            try out.add(MetaFam.ID, "", meta_k);
            if (c.sha256.len == 32) try out.add(HashFam.ID, "", c.sha256);
        },
        .access_principal_delete => {
            var d: schema.Diagnostic = .{};
            const c = access_entries.PrincipalDelete.decodeAll(e.payload, &d) catch return;
            std.mem.writeInt(u64, &idb, c.principal_id, .big);
            try out.add(PrincipalFam.ID, "", &idb);
            try out.add(MetaFam.ID, "", meta_k);
            try out.add(NameFam.ID, "", c.name);
        },
        .access_grant => {
            var d: schema.Diagnostic = .{};
            const c = access_entries.GrantSet.decodeAll(e.payload, &d) catch return;
            std.mem.writeInt(u64, &idb, c.principal_id, .big);
            try out.add(PrincipalFam.ID, "", &idb);
            var gk: [8 + access_entries.Pattern.bound]u8 = undefined;
            @memcpy(gk[0..8], &idb);
            @memcpy(gk[8..][0..c.pattern.len], c.pattern);
            try out.add(GrantFam.ID, "", gk[0 .. 8 + c.pattern.len]);
        },
        .access_ungrant => {
            var d: schema.Diagnostic = .{};
            const c = access_entries.Ungrant.decodeAll(e.payload, &d) catch return;
            std.mem.writeInt(u64, &idb, c.principal_id, .big);
            var gk: [8 + access_entries.Pattern.bound]u8 = undefined;
            @memcpy(gk[0..8], &idb);
            @memcpy(gk[8..][0..c.pattern.len], c.pattern);
            try out.add(GrantFam.ID, "", gk[0 .. 8 + c.pattern.len]);
            try out.add(PrincipalFam.ID, "", &idb);
        },
        .access_principal_enable => {
            var d: schema.Diagnostic = .{};
            const c = access_entries.Enable.decodeAll(e.payload, &d) catch return;
            std.mem.writeInt(u64, &idb, c.principal_id, .big);
            try out.add(PrincipalFam.ID, "", &idb);
        },
        else => {},
    }
}

fn apply(view: *View, e: *const Entry, out: *Result) ApplyError!void {
    // Only shard 0 logs access entries; one elsewhere was never proposed.
    if (view.place) |p| if (p.group != 0) return error.Halt;
    switch (typeOf(e)) {
        .access_principal_create => try applyPrincipalCreate(view, e, try decode(access_entries.PrincipalCreate, e), out),
        .access_key_create => try applyKeyCreate(view, e, try decode(access_entries.KeyCreate, e), out),
        .access_key_revoke => try applyKeyRevoke(view, try decode(access_entries.KeyRevoke, e), out),
        .access_key_delete => try applyKeyDelete(view, try decode(access_entries.KeyDelete, e), out),
        .access_auth_init => try applyAuthInit(view, e, try decode(access_entries.AuthInit, e), out),
        .access_grant => try applyGrant(view, e, try decode(access_entries.GrantSet, e), out),
        .access_ungrant => try applyUngrant(view, try decode(access_entries.Ungrant, e), out),
        .access_principal_enable => try applyEnable(view, e, try decode(access_entries.Enable, e), out),
        .access_principal_delete => try applyPrincipalDelete(view, try decode(access_entries.PrincipalDelete, e), out),
        else => return error.Halt,
    }
}

fn getMeta(view: *View) ApplyError!Meta.Value {
    var kb: [1 + META_KEY.len]u8 = undefined;
    return if (try view.get(MetaFam, metaKey(&kb))) |s| s.v else INITIAL;
}

fn putMeta(view: *View, m: Meta.Value) ApplyError!void {
    var kb: [1 + META_KEY.len]u8 = undefined;
    try view.put(MetaFam, metaKey(&kb), .{ .v = m });
}

fn applyPrincipalCreate(view: *View, e: *const Entry, c: access_entries.PrincipalCreate.Value, out: *Result) ApplyError!void {
    if (ns_machine.nameRefusal(c.name)) |why| return out.refuse(.bad_request, .malformed, why);
    // Only `auth_init` makes `admin`, with its grant and key in the same
    // entry: one made here first would be an admin without them.
    if (std.mem.eql(u8, c.name, ADMIN_NAME)) return out.refuse(.bad_request, .reserved_key, "the name admin is kept for the first admin");
    const m = try getMeta(view);
    if (reserved(c.principal_id)) return out.refuse(.bad_request, .reserved_key, "principal id reserved for the node");
    if (c.principal_id < m.next_principal_id) return out.refuse(.conflict, .condition_failed, "principal id already given");
    if (m.principals >= MAX_PRINCIPALS) return out.refuse(.limit, .out_of_range, "the most principals exist");
    var nb: [1 + access_entries.Name.bound]u8 = undefined;
    const nk = nameKey(&nb, c.name);
    if (try view.get(NameFam, nk) != null) return out.refuse(.conflict, .condition_failed, "a principal with this name exists");
    // Check every grant before writing any: a refusal writes nothing.
    var n: u32 = 0;
    var check = c.grants.iterator();
    while (check.next() catch return error.Halt) |g| : (n += 1) {
        if (patternRefusal(g.pattern)) |why| return out.refuse(.bad_request, .malformed, why);
    }
    if (n > MAX_GRANTS) return out.refuse(.limit, .out_of_range, "a principal holds at most 64 grants");
    var distinct: u32 = 0;
    var it = c.grants.iterator();
    while (it.next() catch return error.Halt) |g| {
        var gk: [GRANT_KEY_LEN]u8 = undefined;
        const k = grantKey(&gk, c.principal_id, g.pattern);
        // A pattern named twice keeps its higher role.
        const role = if (try view.get(GrantFam, k)) |prev| if (prev.v.role.level() > g.role.level()) prev.v.role else g.role else blk: {
            distinct += 1;
            break :blk g.role;
        };
        try view.put(GrantFam, k, .{ .v = .{ .role = role, .set_index = e.header.index } });
    }
    var ib: [ID_KEY_LEN]u8 = undefined;
    try view.put(PrincipalFam, idKey(&ib, c.principal_id), .{ .v = .{ .name = c.name, .enabled = true, .enabled_index = e.header.index, .created_index = e.header.index, .grants = distinct, .live_keys = 0 } });
    try view.put(NameFam, nk, .{ .v = .{ .principal_id = c.principal_id } });
    try putMeta(view, .{ .next_principal_id = c.principal_id + 1, .next_key_id = m.next_key_id, .principals = m.principals + 1, .keys = m.keys, .admin_key_id = m.admin_key_id });
    out.putInt(u64, c.principal_id);
}

fn applyKeyCreate(view: *View, e: *const Entry, c: access_entries.KeyCreate.Value, out: *Result) ApplyError!void {
    if (c.sha256.len != 32) return out.refuse(.bad_request, .malformed, "a key's hash is 32 bytes");
    const m = try getMeta(view);
    if (reserved(c.key_id)) return out.refuse(.bad_request, .reserved_key, "key id reserved for the node");
    // The admin socket's and the node's own identities are where a request
    // came from, never a principal: a key that authenticated as one would
    // carry that origin's authority onto the client port.
    if (reserved(c.principal_id)) return out.refuse(.bad_request, .reserved_key, "principal id reserved for the node");
    if (c.key_id >= OFF_SERVER_FIRST) return out.refuse(.bad_request, .reserved_key, "key id in the range kept for keys made off the server");
    if (c.key_id < m.next_key_id) return out.refuse(.conflict, .condition_failed, "key id already given");
    if (m.keys >= MAX_KEYS) return out.refuse(.limit, .out_of_range, "4096 keys exist, revoked ones included; delete a revoked key to make room");
    var hb: [HASH_KEY_LEN]u8 = undefined;
    const hk = hashKey(&hb, c.sha256);
    // The refusal names nothing of the key that holds it: it may be another
    // principal's. Its id and the asker's go beside it for the op that
    // answers, which tells a create sent twice from another's secret.
    if (try view.get(HashFam, hk)) |held| {
        out.putInt(u64, held.v.key_id);
        out.putInt(u64, c.principal_id);
        return out.refuse(.conflict, .condition_failed, SECRET_TAKEN);
    }
    var pb: [ID_KEY_LEN]u8 = undefined;
    const pk = idKey(&pb, c.principal_id);
    const p = (try view.get(PrincipalFam, pk)) orelse return out.refuse(.not_found, .not_found, "no such principal");
    var pv = p.v;
    pv.live_keys += 1;
    try view.put(PrincipalFam, pk, .{ .v = pv });
    var kb: [ID_KEY_LEN]u8 = undefined;
    try view.put(KeyFam, idKey(&kb, c.key_id), .{ .v = .{ .principal_id = c.principal_id, .sha256 = c.sha256, .revoked = false, .created_index = e.header.index } });
    try view.put(HashFam, hk, .{ .v = .{ .key_id = c.key_id } });
    try putMeta(view, .{ .next_principal_id = m.next_principal_id, .next_key_id = c.key_id + 1, .principals = m.principals, .keys = m.keys + 1, .admin_key_id = m.admin_key_id });
    out.putInt(u64, c.key_id);
}

fn applyKeyRevoke(view: *View, c: access_entries.KeyRevoke.Value, out: *Result) ApplyError!void {
    var kb: [ID_KEY_LEN]u8 = undefined;
    const k = idKey(&kb, c.key_id);
    const row = (try view.get(KeyFam, k)) orelse return out.refuse(.not_found, .not_found, "no such key");
    if (row.v.principal_id != c.principal_id) return out.refuse(.bad_request, .condition_failed, "the key belongs to another principal");
    if (row.v.revoked) return out.refuse(.conflict, .condition_failed, REVOKED_ALREADY);
    var v = row.v;
    v.revoked = true;
    try view.put(KeyFam, k, .{ .v = v });
    var pb: [ID_KEY_LEN]u8 = undefined;
    const pk = idKey(&pb, row.v.principal_id);
    // A key's principal stays while it has a live key, which counts it:
    // a store without either contradicts itself, which no entry can make
    // it do, so the group halts rather than apply over it.
    const p = (try view.get(PrincipalFam, pk)) orelse return error.Halt;
    var pv = p.v;
    pv.live_keys = std.math.sub(u32, pv.live_keys, 1) catch return error.Halt;
    try view.put(PrincipalFam, pk, .{ .v = pv });
}

/// A principal with no live key and no grant: its rows and name go, its
/// id is never given again. Revoked keys that named it stay until deleted
/// and answer as revoked.
fn applyPrincipalDelete(view: *View, c: access_entries.PrincipalDelete.Value, out: *Result) ApplyError!void {
    var pb: [ID_KEY_LEN]u8 = undefined;
    const pk = idKey(&pb, c.principal_id);
    const p = (try view.get(PrincipalFam, pk)) orelse return out.refuse(.not_found, .not_found, "no such principal");
    if (!std.mem.eql(u8, p.v.name, c.name)) return out.refuse(.bad_request, .condition_failed, "the principal has another name");
    if (p.v.live_keys != 0) return out.refuse(.conflict, .condition_failed, "the principal has keys not revoked; revoke them first");
    if (p.v.grants != 0) return out.refuse(.conflict, .condition_failed, "the principal holds grants; remove them first");
    var nb: [1 + access_entries.Name.bound]u8 = undefined;
    try view.delete(NameFam, nameKey(&nb, p.v.name));
    try view.delete(PrincipalFam, pk);
    const m = try getMeta(view);
    try putMeta(view, .{ .next_principal_id = m.next_principal_id, .next_key_id = m.next_key_id, .principals = m.principals - 1, .keys = m.keys, .admin_key_id = m.admin_key_id });
}

fn applyKeyDelete(view: *View, c: access_entries.KeyDelete.Value, out: *Result) ApplyError!void {
    var kb: [ID_KEY_LEN]u8 = undefined;
    const k = idKey(&kb, c.key_id);
    const row = (try view.get(KeyFam, k)) orelse return out.refuse(.not_found, .not_found, "no such key");
    if (!std.mem.eql(u8, row.v.sha256, c.sha256)) return out.refuse(.bad_request, .condition_failed, "the key has another hash");
    if (!row.v.revoked) return out.refuse(.conflict, .condition_failed, "only a revoked key is deleted; revoke it first");
    try view.delete(KeyFam, k);
    var hb: [HASH_KEY_LEN]u8 = undefined;
    try view.delete(HashFam, hashKey(&hb, c.sha256));
    const m = try getMeta(view);
    try putMeta(view, .{ .next_principal_id = m.next_principal_id, .next_key_id = m.next_key_id, .principals = m.principals, .keys = m.keys - 1, .admin_key_id = m.admin_key_id });
}

/// The first admin, whole or not at all: every check before any write. It
/// is the one writer of `admin_key_id`, and once that is set it refuses,
/// so keys are initialized once whatever later happens to that key.
fn applyAuthInit(view: *View, e: *const Entry, c: access_entries.AuthInit.Value, out: *Result) ApplyError!void {
    if (c.sha256.len != 32) return out.refuse(.bad_request, .malformed, "a key's hash is 32 bytes");
    const m = try getMeta(view);
    if (m.admin_key_id != 0) return out.refuse(.conflict, .condition_failed, "keys are already initialized");
    if (reserved(c.principal_id)) return out.refuse(.bad_request, .reserved_key, "principal id reserved for the node");
    if (c.principal_id < m.next_principal_id) return out.refuse(.conflict, .condition_failed, "principal id already given");
    if (!offServer(c.key_id)) return out.refuse(.bad_request, .reserved_key, "the first admin's key id must be in the range kept for keys made off the server");
    if (m.principals >= MAX_PRINCIPALS) return out.refuse(.limit, .out_of_range, "the most principals exist");
    if (m.keys >= MAX_KEYS) return out.refuse(.limit, .out_of_range, "4096 keys exist, revoked ones included; delete a revoked key to make room");
    var nb: [1 + access_entries.Name.bound]u8 = undefined;
    const nk = nameKey(&nb, ADMIN_NAME);
    if (try view.get(NameFam, nk) != null) return out.refuse(.conflict, .condition_failed, "a principal named admin exists");
    var kb: [ID_KEY_LEN]u8 = undefined;
    const k = idKey(&kb, c.key_id);
    if (try view.get(KeyFam, k) != null) return out.refuse(.conflict, .condition_failed, "the first admin's key id is taken");
    var hb: [HASH_KEY_LEN]u8 = undefined;
    const hk = hashKey(&hb, c.sha256);
    if (try view.get(HashFam, hk) != null) return out.refuse(.conflict, .condition_failed, "another key has the first admin's secret: revoke and delete that key, then restart the node");

    var gk: [GRANT_KEY_LEN]u8 = undefined;
    try view.put(GrantFam, grantKey(&gk, c.principal_id, "*"), .{ .v = .{ .role = .admin, .set_index = e.header.index } });
    var ib: [ID_KEY_LEN]u8 = undefined;
    try view.put(PrincipalFam, idKey(&ib, c.principal_id), .{ .v = .{ .name = ADMIN_NAME, .enabled = true, .enabled_index = e.header.index, .created_index = e.header.index, .grants = 1, .live_keys = 1 } });
    try view.put(NameFam, nk, .{ .v = .{ .principal_id = c.principal_id } });
    try view.put(KeyFam, k, .{ .v = .{ .principal_id = c.principal_id, .sha256 = c.sha256, .revoked = false, .created_index = e.header.index } });
    try view.put(HashFam, hk, .{ .v = .{ .key_id = c.key_id } });
    // The counter is the socket's: an off-server id never moves it.
    try putMeta(view, .{ .next_principal_id = c.principal_id + 1, .next_key_id = m.next_key_id, .principals = m.principals + 1, .keys = m.keys + 1, .admin_key_id = c.key_id });
}

fn applyGrant(view: *View, e: *const Entry, c: access_entries.GrantSet.Value, out: *Result) ApplyError!void {
    if (patternRefusal(c.pattern)) |why| return out.refuse(.bad_request, .malformed, why);
    var pb: [ID_KEY_LEN]u8 = undefined;
    const pk = idKey(&pb, c.principal_id);
    const p = (try view.get(PrincipalFam, pk)) orelse return out.refuse(.not_found, .not_found, "no such principal");
    var gk: [GRANT_KEY_LEN]u8 = undefined;
    const k = grantKey(&gk, c.principal_id, c.pattern);
    if (try view.get(GrantFam, k)) |prev| {
        if (prev.v.role == c.role) return out.refuse(.conflict, .condition_failed, "grant already held");
    } else {
        if (p.v.grants >= MAX_GRANTS) return out.refuse(.limit, .out_of_range, "a principal holds at most 64 grants");
        var v = p.v;
        v.grants += 1;
        try view.put(PrincipalFam, pk, .{ .v = v });
    }
    try view.put(GrantFam, k, .{ .v = .{ .role = c.role, .set_index = e.header.index } });
}

fn applyUngrant(view: *View, c: access_entries.Ungrant.Value, out: *Result) ApplyError!void {
    var gk: [GRANT_KEY_LEN]u8 = undefined;
    const k = grantKey(&gk, c.principal_id, c.pattern);
    if (try view.get(GrantFam, k) == null) return out.refuse(.not_found, .not_found, NO_GRANT);
    var pb: [ID_KEY_LEN]u8 = undefined;
    const pk = idKey(&pb, c.principal_id);
    // A grant row has its principal, which counts it: a delete waits for
    // its grants to go. A store without either contradicts itself, as
    // with a revoke above.
    const p = (try view.get(PrincipalFam, pk)) orelse return error.Halt;
    var v = p.v;
    v.grants = std.math.sub(u32, v.grants, 1) catch return error.Halt;
    try view.put(PrincipalFam, pk, .{ .v = v });
    try view.delete(GrantFam, k);
}

fn applyEnable(view: *View, e: *const Entry, c: access_entries.Enable.Value, out: *Result) ApplyError!void {
    var pb: [ID_KEY_LEN]u8 = undefined;
    const k = idKey(&pb, c.principal_id);
    const row = (try view.get(PrincipalFam, k)) orelse return out.refuse(.not_found, .not_found, "no such principal");
    if (row.v.enabled == c.enabled) return out.refuse(.conflict, .condition_failed, if (c.enabled) "principal already enabled" else DISABLED_ALREADY);
    var v = row.v;
    v.enabled = c.enabled;
    v.enabled_index = e.header.index;
    try view.put(PrincipalFam, k, .{ .v = v });
}

pub const machine: machine_mod.Machine = .{
    .name = "access",
    .entry_types = &.{ .access_principal_create, .access_key_create, .access_key_revoke, .access_key_delete, .access_grant, .access_ungrant, .access_principal_enable, .access_principal_delete, .access_auth_init },
    .families = &.{ machine_mod.info(PrincipalFam), machine_mod.info(NameFam), machine_mod.info(KeyFam), machine_mod.info(GrantFam), machine_mod.info(MetaFam), machine_mod.info(HashFam) },
    .keys = keys,
    .apply = apply,
};

// ─── Tests ───────────────────────────────────────────────────────────────────

const testing = std.testing;
const Store = @import("../contract/store.zig").Store;

pub const Fixture = struct {
    store: Store,
    scratch: std.heap.ArenaAllocator,

    pub fn init(group: u16) Fixture {
        return initWith(testing.allocator, group);
    }

    pub fn initWith(allocator: std.mem.Allocator, group: u16) Fixture {
        var f: Fixture = .{ .store = Store.init(allocator), .scratch = .init(allocator) };
        f.store.place = .{ .group = group, .count = group + 1 };
        return f;
    }

    pub fn deinit(f: *Fixture) void {
        f.store.deinit();
        f.scratch.deinit();
    }

    pub fn read(f: *Fixture) ReadView {
        return .{ .store = &f.store };
    }

    /// Applies `P`'s payload `v` as entry type `t` at `index`: the refusal,
    /// if any, as its reason.
    pub fn run(f: *Fixture, comptime P: type, t: EntryType, index: u64, v: P.Value) !?@import("../protocol/proto.zig").Reason {
        var buf: [P.max_size]u8 = undefined;
        const bytes = try P.encodeInto(&buf, v);
        const e = entry_mod.buildEntry(t, 0, 1, index, index * 1000, bytes);
        var out = Result.start(&e);
        try machine_mod.applyEntry(&machine, &f.store, &f.scratch, &e, &out);
        return if (out.refused()) |r| r.refusal.reason else null;
    }

    /// Makes the first row of family `fam` in `store` unreadable.
    pub fn damage(store: *Store, fam: u16) !void {
        var it = store.range(fam, "\x00");
        const node = store.find(fam, it.next().?.key()).?;
        const junk = try store.allocator.alloc(u8, 1);
        junk[0] = 0xff;
        store.replace(fam, node, junk);
    }

    /// Adds to family `fam` its first row again, under a key cut short.
    pub fn shortKey(store: *Store, fam: u16) !void {
        var it = store.range(fam, "\x00");
        const value = try store.allocator.dupe(u8, it.next().?.value);
        store.link(fam, try store.allocRecord("\x00\x01\x02"), value);
    }

    pub fn principalCreate(f: *Fixture, index: u64, id: u64, name: []const u8, grants: []const access_entries.Grant.Value) !?@import("../protocol/proto.zig").Reason {
        var lb: [access_entries.PrincipalCreate.max_size]u8 = undefined;
        var w: schema.Writer = .{ .buf = &lb };
        for (grants) |g| try access_entries.Grant.encode(&w, g);
        return f.run(access_entries.PrincipalCreate, .access_principal_create, index, .{ .principal_id = id, .name = name, .grants = .{ .bytes = lb[0..w.pos], .count = @intCast(grants.len) } });
    }

    /// A test key's hash: its id's, so every key has its own.
    pub fn hashOf(key_id: u64) [32]u8 {
        var out: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(std.mem.asBytes(&key_id), &out, .{});
        return out;
    }

    pub fn keyCreate(f: *Fixture, index: u64, key_id: u64, principal_id: u64) !?@import("../protocol/proto.zig").Reason {
        const h = hashOf(key_id);
        return f.run(access_entries.KeyCreate, .access_key_create, index, .{ .key_id = key_id, .principal_id = principal_id, .sha256 = &h });
    }

    pub fn keyDelete(f: *Fixture, index: u64, key_id: u64) !?@import("../protocol/proto.zig").Reason {
        const h = hashOf(key_id);
        return f.run(access_entries.KeyDelete, .access_key_delete, index, .{ .key_id = key_id, .sha256 = &h });
    }

    pub fn authInit(f: *Fixture, index: u64, principal_id: u64, key_id: u64, sha256: []const u8) !?@import("../protocol/proto.zig").Reason {
        return f.run(access_entries.AuthInit, .access_auth_init, index, .{ .principal_id = principal_id, .key_id = key_id, .sha256 = sha256 });
    }
};

test "access machine: a principal is created with its grants; a key is given to it; ids only rise" {
    var f = Fixture.init(0);
    defer f.deinit();
    try testing.expectEqual(null, try f.principalCreate(3, 1, "ci", &.{ .{ .role = .writer, .pattern = "team-a-*" }, .{ .role = .reader, .pattern = "*" } }));
    const p = (try principal(f.read(), 1)).?;
    try testing.expectEqualStrings("ci", p.name);
    try testing.expect(p.enabled);
    try testing.expectEqual(@as(u64, 3), p.created_index);
    try testing.expectEqual(@as(u32, 2), p.grants);
    try testing.expectEqual(@as(?u64, 1), try principalByName(f.read(), "ci"));
    try testing.expectEqual(Role.writer, (try grant(f.read(), 1, "team-a-*")).?.role);
    try testing.expectEqual(@as(u64, 3), (try grant(f.read(), 1, "*")).?.set_index);
    try testing.expectEqual(null, try f.keyCreate(4, 10, 1));
    const k = (try key(f.read(), 10)).?;
    try testing.expectEqual(@as(u64, 1), k.principal_id);
    try testing.expect(!k.revoked);
    try testing.expectEqual(Meta.Value{ .next_principal_id = 2, .next_key_id = 11, .principals = 1, .keys = 1, .admin_key_id = 0 }, try meta(f.read()));
}

test "access machine: every refusal is a named no-op that writes nothing; only a non-shard-0 entry halts" {
    var f = Fixture.init(0);
    defer f.deinit();
    try testing.expectEqual(null, try f.principalCreate(1, 5, "ci", &.{}));
    try testing.expectEqual(null, try f.keyCreate(2, 7, 5));
    const before = try meta(f.read());
    // A name taken, an id given, the reserved id, a bad pattern, a bad name.
    try testing.expect(try f.principalCreate(3, 6, "ci", &.{}) != null);
    try testing.expect(try f.principalCreate(4, 5, "other", &.{}) != null);
    try testing.expect(try f.principalCreate(5, LOCAL_ADMIN, "admin2", &.{}) != null);
    try testing.expect(try f.principalCreate(6, 6, "bad", &.{.{ .role = .reader, .pattern = "acme*" }}) != null);
    try testing.expect(try f.principalCreate(7, 6, "_sys", &.{}) != null);
    // A key id given, an unknown principal.
    try testing.expect(try f.keyCreate(8, 7, 5) != null);
    try testing.expect(try f.keyCreate(9, 6, 5) != null);
    try testing.expect(try f.keyCreate(10, 8, 99) != null);
    // Revoke unknown; delete unrevoked; ungrant absent; enable enabled.
    try testing.expect(try f.run(access_entries.KeyRevoke, .access_key_revoke, 11, .{ .key_id = 99, .principal_id = 5 }) != null);
    try testing.expect(try f.keyDelete(12, 7) != null);
    try testing.expect(try f.run(access_entries.Ungrant, .access_ungrant, 13, .{ .principal_id = 5, .pattern = "x" }) != null);
    try testing.expect(try f.run(access_entries.Enable, .access_principal_enable, 14, .{ .principal_id = 5, .enabled = true }) != null);
    try testing.expectEqual(before, try meta(f.read()));
    try testing.expect(try principalByName(f.read(), "other") == null);
    try testing.expect(try key(f.read(), 8) == null);
    var other = Fixture.init(1);
    defer other.deinit();
    try testing.expectError(error.Halt, other.principalCreate(1, 1, "ci", &.{}));
}

test "access machine: a grant sets one role per pattern and counts toward 64; ungrant removes it; revoke then delete frees a key's room" {
    var f = Fixture.init(0);
    defer f.deinit();
    try testing.expectEqual(null, try f.principalCreate(1, 1, "ci", &.{}));
    try testing.expectEqual(null, try f.run(access_entries.GrantSet, .access_grant, 2, .{ .principal_id = 1, .role = .writer, .pattern = "orders" }));
    try testing.expectEqual(null, try f.run(access_entries.GrantSet, .access_grant, 3, .{ .principal_id = 1, .role = .reader, .pattern = "orders" }));
    try testing.expectEqual(Role.reader, (try grant(f.read(), 1, "orders")).?.role);
    try testing.expectEqual(@as(u64, 3), (try grant(f.read(), 1, "orders")).?.set_index);
    try testing.expectEqual(@as(u32, 1), (try principal(f.read(), 1)).?.grants);
    var nb: [16]u8 = undefined;
    for (1..MAX_GRANTS) |i| try testing.expectEqual(null, try f.run(access_entries.GrantSet, .access_grant, 10 + i, .{ .principal_id = 1, .role = .reader, .pattern = try std.fmt.bufPrint(&nb, "ns{d}", .{i}) }));
    try testing.expect(try f.run(access_entries.GrantSet, .access_grant, 200, .{ .principal_id = 1, .role = .reader, .pattern = "one-more" }) != null);
    try testing.expectEqual(null, try f.run(access_entries.Ungrant, .access_ungrant, 201, .{ .principal_id = 1, .pattern = "orders" }));
    try testing.expect(try grant(f.read(), 1, "orders") == null);
    try testing.expectEqual(MAX_GRANTS - 1, (try principal(f.read(), 1)).?.grants);
    try testing.expectEqual(null, try f.keyCreate(202, 1, 1));
    try testing.expectEqual(null, try f.run(access_entries.KeyRevoke, .access_key_revoke, 203, .{ .key_id = 1, .principal_id = 1 }));
    try testing.expect((try key(f.read(), 1)).?.revoked);
    try testing.expectEqual(null, try f.keyDelete(204, 1));
    try testing.expect(try key(f.read(), 1) == null);
    try testing.expectEqual(@as(u32, 0), (try meta(f.read())).keys);
    // A deleted key's id is never given again.
    try testing.expect(try f.keyCreate(205, 1, 1) != null);
}

test "access machine: patterns are a name, prefix-* or *, and none matches a system namespace" {
    try testing.expect(patternRefusal("orders") == null);
    try testing.expect(patternRefusal("team-a-*") == null);
    try testing.expect(patternRefusal("*") == null);
    for ([_][]const u8{ "", "acme*", "-*", "_flo", "*-x", "a*b", "Orders" }) |p| try testing.expect(patternRefusal(p) != null);
    try testing.expect(matches("acme-*", "acme-x"));
    try testing.expect(!matches("acme-*", "acmecorp"));
    try testing.expect(!matches("acme-*", "acme-"));
    try testing.expect(matches("*", "orders"));
    try testing.expect(!matches("*", "_flo"));
    try testing.expect(matches("orders", "orders"));
    try testing.expect(!matches("orders", "orders2"));
}

test "access machine: both reserved ids are refused as principals, and a principal is deleted only with no live key and no grant, freeing its name but never its id" {
    var f = Fixture.init(0);
    defer f.deinit();
    try testing.expect(try f.principalCreate(1, LOCAL_ADMIN, "a", &.{}) != null);
    try testing.expect(try f.principalCreate(2, SYSTEM, "b", &.{}) != null);
    try testing.expectEqual(null, try f.principalCreate(3, 1, "ci", &.{.{ .role = .reader, .pattern = "orders" }}));
    try testing.expectEqual(null, try f.keyCreate(4, 1, 1));
    const del = access_entries.PrincipalDelete;
    // A live key, then a grant, block it; a wrong name is refused.
    try testing.expect(try f.run(del, .access_principal_delete, 5, .{ .principal_id = 1, .name = "ci" }) != null);
    try testing.expectEqual(null, try f.run(access_entries.KeyRevoke, .access_key_revoke, 6, .{ .key_id = 1, .principal_id = 1 }));
    try testing.expectEqual(@as(u32, 0), (try principal(f.read(), 1)).?.live_keys);
    try testing.expect(try f.run(del, .access_principal_delete, 7, .{ .principal_id = 1, .name = "ci" }) != null);
    try testing.expectEqual(null, try f.run(access_entries.Ungrant, .access_ungrant, 8, .{ .principal_id = 1, .pattern = "orders" }));
    try testing.expect(try f.run(del, .access_principal_delete, 9, .{ .principal_id = 1, .name = "other" }) != null);
    try testing.expectEqual(null, try f.run(del, .access_principal_delete, 10, .{ .principal_id = 1, .name = "ci" }));
    try testing.expect(try principal(f.read(), 1) == null);
    try testing.expect(try principalByName(f.read(), "ci") == null);
    try testing.expectEqual(@as(u32, 0), (try meta(f.read())).principals);
    // The name is free again; the id isn't.
    try testing.expect(try f.principalCreate(11, 1, "ci", &.{}) != null);
    try testing.expectEqual(null, try f.principalCreate(12, 2, "ci", &.{}));
    // A revoke naming the wrong principal is refused.
    try testing.expectEqual(null, try f.keyCreate(13, 2, 2));
    try testing.expect(try f.run(access_entries.KeyRevoke, .access_key_revoke, 14, .{ .key_id = 2, .principal_id = 1 }) != null);
}

test "access machine: key ids reserved for the node are refused; a pattern named twice in one create is one grant, at its higher role" {
    var f = Fixture.init(0);
    defer f.deinit();
    try testing.expectEqual(null, try f.principalCreate(1, 1, "ci", &.{ .{ .role = .reader, .pattern = "orders" }, .{ .role = .admin, .pattern = "orders" }, .{ .role = .writer, .pattern = "orders" } }));
    try testing.expectEqual(@as(u32, 1), (try principal(f.read(), 1)).?.grants);
    try testing.expectEqual(Role.admin, (try grant(f.read(), 1, "orders")).?.role);
    try testing.expect(try f.keyCreate(2, LOCAL_ADMIN, 1) != null);
    try testing.expect(try f.keyCreate(3, SYSTEM, 1) != null);
    try testing.expectEqual(@as(u32, 0), (try meta(f.read())).keys);
    try testing.expectEqual(null, try f.keyCreate(4, 1, 1));
}

test "access machine: auth_init writes the first admin whole, keeps the counter, and is refused once keys are initialized" {
    var f = Fixture.init(0);
    defer f.deinit();
    const kid = OFF_SERVER_FIRST + 7;
    const h = Fixture.hashOf(kid);
    try testing.expectEqual(null, try f.authInit(1, 1, kid, &h));
    const p = (try principal(f.read(), 1)).?;
    try testing.expectEqualStrings(ADMIN_NAME, p.name);
    try testing.expectEqual(@as(u32, 1), p.grants);
    try testing.expectEqual(@as(u32, 1), p.live_keys);
    try testing.expectEqual(Role.admin, (try grant(f.read(), 1, "*")).?.role);
    try testing.expectEqual(@as(?u64, 1), try principalByName(f.read(), ADMIN_NAME));
    try testing.expectEqual(@as(u64, 1), (try key(f.read(), kid)).?.principal_id);
    try testing.expectEqual(@as(?u64, kid), try keyByHash(f.read(), &h));
    // The off-server id leaves the socket's counter where it was.
    try testing.expectEqual(Meta.Value{ .next_principal_id = 2, .next_key_id = FIRST_ID, .principals = 1, .keys = 1, .admin_key_id = kid }, try meta(f.read()));
    try testing.expectEqual(null, try f.keyCreate(2, 1, 1));

    // Once set, never again: not after its key is revoked and deleted.
    const h2 = Fixture.hashOf(kid + 1);
    try testing.expect(try f.authInit(3, 2, kid + 1, &h2) != null);
    try testing.expectEqual(null, try f.run(access_entries.KeyRevoke, .access_key_revoke, 4, .{ .key_id = kid, .principal_id = 1 }));
    try testing.expectEqual(null, try f.keyDelete(5, kid));
    try testing.expect(try f.authInit(6, 2, kid + 1, &h2) != null);
    try testing.expectEqual(kid, (try meta(f.read())).admin_key_id);
}

test "access machine: auth_init refuses a counter-range key id, a secret another key has, and a bad hash, writing nothing" {
    var f = Fixture.init(0);
    defer f.deinit();
    try testing.expectEqual(null, try f.principalCreate(1, 1, "ci", &.{}));
    try testing.expectEqual(null, try f.keyCreate(2, 1, 1));
    const before = try meta(f.read());
    const taken = Fixture.hashOf(1);
    const fresh = Fixture.hashOf(OFF_SERVER_FIRST);
    // A counter id; the node's own ids; a secret key 1 holds; a short hash.
    try testing.expect(try f.authInit(3, 2, 5, &fresh) != null);
    try testing.expect(try f.authInit(4, 2, SYSTEM, &fresh) != null);
    try testing.expect(try f.authInit(5, 2, LOCAL_ADMIN, &fresh) != null);
    try testing.expect(try f.authInit(6, 2, OFF_SERVER_FIRST, &taken) != null);
    try testing.expect(try f.authInit(7, 2, OFF_SERVER_FIRST, fresh[0..31]) != null);
    // A principal id already given.
    try testing.expect(try f.authInit(8, 1, OFF_SERVER_FIRST, &fresh) != null);
    try testing.expectEqual(before, try meta(f.read()));
    try testing.expect(try principalByName(f.read(), ADMIN_NAME) == null);
    try testing.expect(try key(f.read(), OFF_SERVER_FIRST) == null);
    try testing.expect(try keyByHash(f.read(), &fresh) == null);
    try testing.expectEqual(null, try f.authInit(9, 2, OFF_SERVER_LAST, &fresh));
}

test "access machine: the name admin is kept for auth_init; a key created takes a counter id and a secret no other key has; delete frees the secret" {
    var f = Fixture.init(0);
    defer f.deinit();
    try testing.expect(try f.principalCreate(1, 1, ADMIN_NAME, &.{}) != null);
    try testing.expectEqual(null, try f.principalCreate(2, 1, "ci", &.{}));
    try testing.expectEqual(null, try f.principalCreate(3, 2, "other", &.{}));
    const h = Fixture.hashOf(1);
    try testing.expect(try f.run(access_entries.KeyCreate, .access_key_create, 4, .{ .key_id = OFF_SERVER_FIRST, .principal_id = 1, .sha256 = &h }) != null);
    try testing.expectEqual(null, try f.keyCreate(5, 1, 1));
    try testing.expectEqual(@as(?u64, 1), try keyByHash(f.read(), &h));
    // The same secret again, for either principal.
    try testing.expect(try f.run(access_entries.KeyCreate, .access_key_create, 6, .{ .key_id = 2, .principal_id = 1, .sha256 = &h }) != null);
    try testing.expect(try f.run(access_entries.KeyCreate, .access_key_create, 7, .{ .key_id = 2, .principal_id = 2, .sha256 = &h }) != null);
    try testing.expectEqual(@as(u32, 1), (try meta(f.read())).keys);
    // A delete naming another hash is refused; the right one frees it.
    try testing.expectEqual(null, try f.run(access_entries.KeyRevoke, .access_key_revoke, 8, .{ .key_id = 1, .principal_id = 1 }));
    const other = Fixture.hashOf(2);
    try testing.expect(try f.run(access_entries.KeyDelete, .access_key_delete, 9, .{ .key_id = 1, .sha256 = &other }) != null);
    try testing.expect(try key(f.read(), 1) != null);
    try testing.expectEqual(null, try f.keyDelete(10, 1));
    try testing.expect(try keyByHash(f.read(), &h) == null);
    try testing.expectEqual(null, try f.run(access_entries.KeyCreate, .access_key_create, 11, .{ .key_id = 2, .principal_id = 2, .sha256 = &h }));
    try testing.expectEqual(@as(?u64, 2), try keyByHash(f.read(), &h));
}

test "access machine: a key naming the node's own principal ids is refused as reserved, not as unknown" {
    var f = Fixture.init(0);
    defer f.deinit();
    for ([_]u64{ LOCAL_ADMIN, SYSTEM }, 1..) |pid, i| {
        const h = Fixture.hashOf(i);
        const why = try f.run(access_entries.KeyCreate, .access_key_create, i, .{ .key_id = i, .principal_id = pid, .sha256 = &h });
        try testing.expectEqual(@as(?@import("../protocol/proto.zig").Reason, .reserved_key), why);
    }
    try testing.expectEqual(@as(u32, 0), (try meta(f.read())).keys);
}
