//! The access family's log entries: principals, their keys and their
//! grants, logged on shard 0 alone. Only a key's SHA-256 is ever logged;
//! its secret never leaves the node that generated it.

const std = @import("std");
const schema = @import("schema.zig");
const entries = @import("entries.zig");
const limits = @import("limits.zig");

const Record = schema.Record;
const Int = schema.Int;

/// A grant's role on the namespaces its pattern matches. Ordered: each
/// covers what the ones below it do, so a lower role set over a higher one
/// takes access away. A namespace's role is the highest any matching
/// pattern gives (grants only add; there is no deny), so `reader:*` with
/// `writer:team-a-*` is writer on `team-a-x` and reader elsewhere.
/// `admin` here is namespace data authority only: operator authority
/// (key management, server-scope ops) is the admin socket's, never a
/// grant's.
pub const Role = enum(u8) {
    reader = 1,
    writer = 2,
    admin = 3,

    pub fn level(r: Role) u8 {
        return @backingInt(r);
    }
};

/// The most grants a principal holds.
pub const MAX_GRANTS: u32 = 64;

/// A grant's namespace pattern: an exact name, `prefix-*` or `*`. Its
/// longest form is a whole name with `-*` after it.
pub const Pattern = schema.Bytes(limits.MAX_NAMESPACE_NAME + 2);
pub const Name = schema.Bytes(limits.MAX_NAMESPACE_NAME);
pub const Id = Int(u64);
pub const Sha256 = schema.Bytes(32);

pub const Grant = Record(&.{
    .{ .name = "role", .T = schema.Enum(Role) },
    .{ .name = "pattern", .T = Pattern },
});

pub const PrincipalCreate = Record(&.{
    .{ .name = "principal_id", .T = Id },
    .{ .name = "name", .T = Name },
    .{ .name = "grants", .T = schema.List(Grant, MAX_GRANTS) },
});

pub const KeyCreate = Record(&.{
    .{ .name = "key_id", .T = Id },
    .{ .name = "principal_id", .T = Id },
    .{ .name = "sha256", .T = Sha256 },
});

/// A delete names the key's hash too, so its apply declares the hash row
/// it frees; one that doesn't match the key is refused.
pub const KeyDelete = Record(&.{
    .{ .name = "key_id", .T = Id },
    .{ .name = "sha256", .T = Sha256 },
});

/// The first admin, whole: the principal `admin` with `admin` on `*`, its
/// key and the node's record that keys are initialized, in one entry so no
/// state between them can be seen or refused.
pub const AuthInit = Record(&.{
    .{ .name = "principal_id", .T = Id },
    .{ .name = "key_id", .T = Id },
    .{ .name = "sha256", .T = Sha256 },
});

pub const GrantSet = Record(&.{
    .{ .name = "principal_id", .T = Id },
    .{ .name = "role", .T = schema.Enum(Role) },
    .{ .name = "pattern", .T = Pattern },
});

pub const Ungrant = Record(&.{
    .{ .name = "principal_id", .T = Id },
    .{ .name = "pattern", .T = Pattern },
});

/// A revoke names the key's principal too, so its apply declares the
/// principal row it counts down; one that doesn't match the key is refused.
pub const KeyRevoke = Record(&.{
    .{ .name = "key_id", .T = Id },
    .{ .name = "principal_id", .T = Id },
});

/// A delete names the principal's name too, so its apply declares the
/// name row it frees; one that doesn't match is refused.
pub const PrincipalDelete = Record(&.{
    .{ .name = "principal_id", .T = Id },
    .{ .name = "name", .T = Name },
});

pub const Enable = Record(&.{
    .{ .name = "principal_id", .T = Id },
    .{ .name = "enabled", .T = schema.Bool },
});

pub const table = [_]entries.Entry{
    .{ .name = "access.principal_create", .type_code = 0xB0, .payload = PrincipalCreate, .max_payload = PrincipalCreate.max_size, .doc = "A principal created with its name and grants." },
    .{ .name = "access.key_create", .type_code = 0xB1, .payload = KeyCreate, .max_payload = KeyCreate.max_size, .doc = "A key given to a principal: its id and its secret's SHA-256." },
    .{ .name = "access.key_revoke", .type_code = 0xB2, .payload = KeyRevoke, .max_payload = KeyRevoke.max_size, .doc = "A key revoked; its id stays taken." },
    .{ .name = "access.key_delete", .type_code = 0xB3, .payload = KeyDelete, .max_payload = KeyDelete.max_size, .doc = "A revoked key's row and its hash's removed, to make room." },
    .{ .name = "access.grant", .type_code = 0xB4, .payload = GrantSet, .max_payload = GrantSet.max_size, .doc = "A principal's role on a pattern set." },
    .{ .name = "access.ungrant", .type_code = 0xB5, .payload = Ungrant, .max_payload = Ungrant.max_size, .doc = "A principal's grant on a pattern removed." },
    .{ .name = "access.principal_enable", .type_code = 0xB6, .payload = Enable, .max_payload = Enable.max_size, .doc = "A principal disabled or enabled." },
    .{ .name = "access.principal_delete", .type_code = 0xB7, .payload = PrincipalDelete, .max_payload = PrincipalDelete.max_size, .doc = "A principal with no live key and no grant removed, its name freed; its id is never given again." },
    .{ .name = "access.auth_init", .type_code = 0xB8, .payload = AuthInit, .max_payload = AuthInit.max_size, .doc = "The first admin: its principal, its grant on every namespace, its key and the record that keys are initialized, at once." },
};

comptime {
    entries.check(&table);
}
