//! Principals, keys and grants: who may use the node. Their rows have one
//! owner, shard 0, so every op routes there. They run only from the node's
//! admin socket, or as a request a peer forwarded from one: the client port
//! refuses them whatever key the client presents, since a grant is
//! authority over namespaces' data and never over who may use the node.
//!
//! A key's secret is made by the caller and never sent: `auth.key.create`
//! carries its SHA-256 alone.

const std = @import("std");
const ops = @import("ops.zig");
const schema = @import("schema.zig");
const access_entries = @import("access_entries.zig");
const limits = @import("limits.zig");

const Int = schema.Int;
const Optional = schema.Optional;
const Record = schema.Record;
const Defaulted = schema.Defaulted;

pub const Name = access_entries.Name;
pub const Pattern = access_entries.Pattern;
pub const Role = access_entries.Role;
pub const Grant = access_entries.Grant;
pub const Grants = schema.List(Grant, access_entries.MAX_GRANTS);
pub const MAX_GRANTS = access_entries.MAX_GRANTS;

/// The most principals or keys one page lists; the byte bounds below end a
/// page sooner when its rows are long.
pub const MAX_LIST: u32 = 4096;
const PRINCIPALS_BYTES: u32 = 160 * 1024;
const KEYS_BYTES: u32 = 64 * 1024;

pub const PrincipalInfo = Record(&.{
    .{ .name = "id", .T = Int(u64), .doc = "The principal's id" },
    .{ .name = "name", .T = Name, .doc = "Its name" },
    .{ .name = "enabled", .T = schema.Bool, .doc = "Whether its keys authenticate" },
    .{ .name = "grants", .T = Grants, .doc = "Its roles, each on the namespaces a pattern matches" },
    .{ .name = "live_keys", .T = Int(u32), .doc = "Its keys not revoked" },
    .{ .name = "namespaces", .T = Int(u32), .doc = "The namespaces its writes made, which the server limits" },
});

pub const KeyInfo = Record(&.{
    .{ .name = "id", .T = Int(u64), .doc = "The key's id" },
    .{ .name = "principal_id", .T = Int(u64), .doc = "The principal it authenticates as" },
    .{ .name = "revoked", .T = schema.Bool, .doc = "Whether it is revoked" },
});

/// Why a node that asks for keys refuses a request.
pub const WouldDeny = enum(u8) {
    no_key = 1,
    unknown_key,
    revoked,
    disabled,
    no_namespace,
    forbidden,
    /// Retryable: the node couldn't judge the key yet.
    not_visible,
    not_ready,
    fenced,
    /// Its key is denied on this node.
    denied,
};

/// What this node knows of a key denied on it. Only `revoked` and `gone` say
/// that nothing is lost by taking the denial back.
pub const DeniedState = enum(u8) {
    /// Not revoked: only the denial refuses it.
    live = 1,
    /// Revoked or deleted, but not on this node's disk yet: a crash can still
    /// undo that.
    unsaved,
    revoked,
    /// Deleted, or its id is another key's.
    gone,
    /// The node can't read its keys, or hasn't come as far as this one.
    unknown,
};

/// The most keys denied on a node.
pub const MAX_DENIED: u32 = @import("../access/denied.zig").MAX;

pub const DeniedInfo = Record(&.{
    .{ .name = "key_id", .T = Int(u64), .doc = "The key's id" },
    .{ .name = "principal", .T = Optional(Name), .doc = "The principal it authenticates as, where this node has the key" },
    .{ .name = "saved", .T = schema.Bool, .doc = "Whether a restart keeps the denial for certain" },
    .{ .name = "state", .T = schema.Enum(DeniedState), .doc = "The key itself on this node: live, unsaved (its revoke or delete isn't on disk yet), revoked, gone or unknown" },
});

/// The most clients `auth.would_deny` lists.
pub const MAX_WOULD_DENY: u32 = 1024;

pub const WouldDenyInfo = Record(&.{
    .{ .name = "address", .T = Int(u32), .doc = "The client's IPv4 address, its first number the highest byte; 0 when it isn't known. Behind a proxy or NAT, that one's" },
    .{ .name = "why", .T = schema.Enum(WouldDeny), .doc = "Why its requests are refused, or would be" },
    .{ .name = "key_id", .T = Int(u64), .doc = "The id of the key it sent, which may be made up; 0 for none" },
    .{ .name = "count", .T = Int(u64), .doc = "Its requests so counted since the node started" },
    .{ .name = "ago_ms", .T = Int(u64), .doc = "How long ago the last was" },
    .{ .name = "op", .T = Int(u16), .doc = "The last one's op code" },
    .{ .name = "namespace", .T = schema.Bytes(limits.MAX_NAMESPACE_NAME), .doc = "The last one's namespace: the client's bytes, not checked" },
});

/// A change is answered once every shard of the node judges by it, or after
/// a second with the shard still behind: the change holds either way.
const lagging_shard: schema.Field = .{ .name = "lagging_shard", .T = Optional(Int(u16)), .doc = "A shard yet to catch up with the change: after a removal it refuses keys until it has, otherwise it judges by what was there before. None once every shard judges by the change" };
pub const Changed = Record(&.{lagging_shard});

const principal_key: ops.KeyArg = .{ .name = "principal", .doc = "The principal's name" };

pub const table = [_]ops.Op{
    .{
        .name = "auth.principal.create",
        .code = 0x050,
        .class = .admin,
        .scope = .server,
        .route = .shard0,
        .request = Record(&.{
            .{ .name = "grants", .T = Grants, .doc = "Its roles from the start: role and pattern each" },
        }),
        .response = Record(&.{
            .{ .name = "id", .T = Int(u64), .doc = "The principal's id" },
            lagging_shard,
        }),
        .cli = .{ .expose = .hand, .key = principal_key, .examples = &.{ "flo auth principal create ci", "flo auth principal create ci writer:team-a-* reader:*" } },
        .doc = "Create a principal, with grants and no key; on the admin socket only.",
    },
    .{
        .name = "auth.principal.disable",
        .code = 0x051,
        .class = .admin,
        .scope = .server,
        .route = .shard0,
        .request = Record(&.{}),
        .response = Changed,
        .cli = .{ .key = principal_key, .examples = &.{"flo auth principal disable ci"} },
        .doc = "Stop every key of a principal authenticating, until it is enabled; asked again, it is answered the same. On the admin socket only.",
    },
    .{
        .name = "auth.principal.enable",
        .code = 0x052,
        .class = .admin,
        .scope = .server,
        .route = .shard0,
        .request = Record(&.{}),
        .response = Changed,
        .cli = .{ .key = principal_key, .examples = &.{"flo auth principal enable ci"} },
        .doc = "Let a disabled principal's keys authenticate again; on the admin socket only.",
    },
    .{
        .name = "auth.principal.delete",
        .code = 0x053,
        .class = .admin,
        .scope = .server,
        .route = .shard0,
        .request = Record(&.{}),
        .response = Changed,
        .cli = .{ .key = principal_key, .examples = &.{"flo auth principal delete ci"} },
        .doc = "Delete a principal with no key not revoked and no grant, freeing its name; its id is never given again. On the admin socket only.",
    },
    .{
        .name = "auth.key.create",
        .code = 0x054,
        .class = .admin,
        .scope = .server,
        .route = .shard0,
        .request = Record(&.{
            .{ .name = "sha256", .T = access_entries.Sha256, .doc = "The SHA-256 of the key's secret, which the caller made and keeps" },
        }),
        .response = Record(&.{
            .{ .name = "id", .T = Int(u64), .doc = "The key's id: the one already given if this secret's key exists for this principal" },
            lagging_shard,
        }),
        // Makes the secret and prints it once, which the generated command can't.
        .cli = .{ .expose = .hand, .key = principal_key, .examples = &.{"flo auth key create ci"} },
        .doc = "Give a principal a key, from its secret's SHA-256. Sent again with the same secret, it answers the same key. On the admin socket only.",
    },
    .{
        .name = "auth.key.revoke",
        .code = 0x055,
        .class = .admin,
        .scope = .server,
        .route = .shard0,
        .request = Record(&.{
            .{ .name = "id", .T = Int(u64), .doc = "The key's id" },
        }),
        .response = Changed,
        .cli = .{ .key = null, .args = &.{"id"}, .examples = &.{"flo auth key revoke 7"} },
        .doc = "Revoke a key: it never authenticates again, and its id stays taken. Asked again, it is answered the same. On the admin socket only.",
    },
    .{
        .name = "auth.key.delete",
        .code = 0x056,
        .class = .admin,
        .scope = .server,
        .route = .shard0,
        .request = Record(&.{
            .{ .name = "id", .T = Int(u64), .doc = "The key's id" },
        }),
        .response = Changed,
        .cli = .{ .key = null, .args = &.{"id"}, .examples = &.{"flo auth key delete 7"} },
        .doc = "Delete a revoked key's row, to make room under the cap on keys; its id is never given again. On the admin socket only.",
    },
    .{
        .name = "auth.grant",
        .code = 0x057,
        .class = .admin,
        .scope = .server,
        .route = .shard0,
        .request = Record(&.{
            .{ .name = "role", .T = schema.Enum(Role), .doc = "reader, writer or admin, each covering the ones before it" },
            .{ .name = "pattern", .T = Pattern, .doc = "A namespace's name, prefix-* or *" },
        }),
        .response = Changed,
        // Takes role:pattern as one argument, as principal create does.
        .cli = .{ .expose = .hand, .key = principal_key, .examples = &.{"flo auth grant ci writer:team-a-*"} },
        .doc = "Set a principal's role on the namespaces a pattern matches, replacing its role on that pattern. On the admin socket only.",
    },
    .{
        .name = "auth.ungrant",
        .code = 0x058,
        .class = .admin,
        .scope = .server,
        .route = .shard0,
        .request = Record(&.{
            .{ .name = "pattern", .T = Pattern, .doc = "The pattern whose grant goes" },
        }),
        .response = Changed,
        .cli = .{ .key = principal_key, .args = &.{"pattern"}, .examples = &.{"flo auth ungrant ci team-a-*"} },
        .doc = "Remove a principal's grant on a pattern. On the admin socket only.",
    },
    .{
        .name = "auth.list",
        .code = 0x059,
        .class = .read,
        .scope = .server,
        .route = .shard0,
        .request = Record(&.{
            .{ .name = "limit", .T = Defaulted(schema.Range(u32, 1, MAX_LIST), MAX_LIST), .doc = "Most principals, and most keys, on the page" },
            .{ .name = "principal_cursor", .T = Optional(Int(u64)), .doc = "The last principal id of the page before; omit to start" },
            .{ .name = "key_cursor", .T = Optional(Int(u64)), .doc = "The last key id of the page before; omit to start" },
        }),
        .response = Record(&.{
            .{ .name = "principals", .T = schema.BoundedList(PrincipalInfo, MAX_LIST, PRINCIPALS_BYTES), .doc = "Principals in id order, with their grants" },
            .{ .name = "principal_cursor", .T = Optional(Int(u64)), .doc = "Where the next page of principals starts; none on the last" },
            .{ .name = "keys", .T = schema.BoundedList(KeyInfo, MAX_LIST, KEYS_BYTES), .doc = "Keys in id order" },
            .{ .name = "key_cursor", .T = Optional(Int(u64)), .doc = "Where the next page of keys starts; none on the last" },
        }),
        // It follows both cursors to their last pages, so it stays written by hand.
        .cli = .{ .expose = .hand, .key = null, .render = .table, .examples = &.{"flo auth list"} },
        .doc = "List principals, their grants, and keys as shard 0 has applied them, which may be ahead of what clients authenticate against, and of the disk: a change listed but not yet answered as done can still be undone by a crash. On the admin socket only.",
    },
    .{
        .name = "auth.would_deny",
        .code = 0x05A,
        .class = .read,
        .scope = .server,
        .route = .shard0,
        .request = Record(&.{}),
        .response = Record(&.{
            .{ .name = "clients", .T = schema.List(WouldDenyInfo, MAX_WOULD_DENY), .doc = "A row for each address, reason and key id: those whose key id may be made up last, then the most requests first" },
            .{ .name = "other", .T = Int(u64), .doc = "Requests counted with no row here: the node keeps the latest clients only" },
        }),
        .cli = .{ .expose = .hand, .key = null, .render = .table, .examples = &.{"flo auth would-deny"} },
        .doc = "List the clients whose requests a node that asks for keys refuses, and why. A node with --dev or in a cluster asks for none, and lists those it would refuse. Counted since the node started. On the admin socket only.",
    },
    .{
        .name = "auth.deny_key",
        .code = 0x05B,
        .class = .node,
        .scope = .server,
        .route = .shard0,
        .request = Record(&.{
            .{ .name = "key_id", .T = Optional(Int(u64)), .doc = "The key's id; none only lists the keys denied" },
            .{ .name = "sha256", .T = Optional(access_entries.Sha256), .doc = "The SHA-256 of the key's secret, for a key this node doesn't know" },
            .{ .name = "denied", .T = schema.Bool, .doc = "True to deny the key, false to take that back" },
        }),
        .response = Record(&.{
            .{ .name = "keys", .T = schema.List(DeniedInfo, MAX_DENIED), .doc = "Every key denied on this node now" },
            .{ .name = "undone", .T = Optional(schema.Enum(DeniedState)), .doc = "What this node knows of the key whose denial was taken back" },
        }),
        .cli = .{ .expose = .hand, .key = null, .render = .table },
        .doc = "Refuse a key on this node alone, at once and after a restart too, whatever state its shards are in; or list the keys refused so. On the admin socket only.",
    },
};

pub fn op(comptime name: []const u8) ops.Op {
    for (table) |o| if (std.mem.eql(u8, o.name, name)) return o;
    @compileError("no auth op named '" ++ name ++ "'");
}

comptime {
    ops.check(&table);
}

test "auth.list's largest page fits one response body" {
    try std.testing.expect(op("auth.list").response.max_size <= ops.MAX_RESPONSE_BODY);
}
