//! KV on the contract: its state is three families, changed only through a
//! `View` in `apply`, so a refused entry changes nothing.
//!
//! - `kv.value`: each key's current version (value, version, lsn, term,
//!   stamp, expiry, tombstone, type) and its history's count and bytes.
//! - `kv.history`: each key's older versions, keyed by version so a key's
//!   chain is oldest first; past either bound the oldest go. Best effort:
//!   a delete, or an overwrite with a smaller value, drops the chain, so
//!   what a key holds is never more than it held before.
//! - `kv.ns_counts`: per namespace, its live keys, the bytes it stores,
//!   its history's charge, the versions evicted, and its version floor.
//!   Kept by the same entries that change the keys, so every replica counts
//!   the same.
//!
//! The leader's reap (`kv_reap`) drops a key whose TTL ran out, and a
//! tombstone once it is `kv_ops.TOMBSTONE_KEEP_MS` old, with its history.
//! A key's versions never repeat: the reap raises its namespace's floor to
//! the dropped key's version, and a key written where none is starts past
//! the floor, so a CAS read before the key went can't match its next life.
//! Versions grow per namespace, not per key's life. The floor is the
//! shard's, in its namespace's counts: a key lives on one shard, so that
//! holds; a logged move or split of keys between shards must carry the
//! namespace's floor with them.
//!
//! Every key leads with its namespace's id (`id ‖ key`), in every family
//! and every namespace, so a namespace's keys are one prefix and a key in
//! one namespace can never be read as another's.

const std = @import("std");
const entry_mod = @import("../storage/ual/entry.zig");
const persistence = @import("../storage/persistence.zig");
const schema = @import("../protocol/schema.zig");
const kv_entries = @import("../protocol/kv_entries.zig");
const kv_ops = @import("../protocol/kv_ops.zig");
const limits = @import("../protocol/limits.zig");
const time_units = @import("../util/time_units.zig");
const view_mod = @import("../contract/view.zig");
const machine_mod = @import("../contract/machine.zig");
const plant = @import("../plant.zig");

const Entry = entry_mod.Entry;
const View = view_mod.View;
const KeySet = view_mod.KeySet;
const Result = persistence.Result;
const ApplyError = persistence.ApplyError;

/// A stored value's kind: opaque bytes, an 8-byte counter, a JSON document.
pub const ValueType = enum(u8) { string = 0, counter = 1, json = 2 };

/// A key's current version.
pub const Current = struct {
    version: u64,
    lsn: u64,
    term: u64,
    timestamp_ns: u64,
    /// 0 for none.
    expiry_ns: u64,
    tombstone: bool,
    value_type: ValueType,
    /// Its older versions in `kv.history`, and what they are charged.
    history_count: u32,
    history_bytes: u64,
    /// Empty for a tombstone.
    value: []const u8,

    const FIXED = 8 * 5 + 1 + 1 + 4 + 8;

    pub fn encode(self: Current, w: *std.Io.Writer) std.Io.Writer.Error!void {
        var b: [FIXED]u8 = undefined;
        std.mem.writeInt(u64, b[0..8], self.version, .little);
        std.mem.writeInt(u64, b[8..16], self.lsn, .little);
        std.mem.writeInt(u64, b[16..24], self.term, .little);
        std.mem.writeInt(u64, b[24..32], self.timestamp_ns, .little);
        std.mem.writeInt(u64, b[32..40], self.expiry_ns, .little);
        b[40] = @intFromBool(self.tombstone);
        b[41] = @backingInt(self.value_type);
        std.mem.writeInt(u32, b[42..46], self.history_count, .little);
        std.mem.writeInt(u64, b[46..54], self.history_bytes, .little);
        try w.writeAll(&b);
        try w.writeAll(self.value);
    }

    pub fn decode(bytes: []const u8) error{Malformed}!Current {
        if (bytes.len < FIXED or bytes[40] > 1) return error.Malformed;
        return .{
            .version = std.mem.readInt(u64, bytes[0..8], .little),
            .lsn = std.mem.readInt(u64, bytes[8..16], .little),
            .term = std.mem.readInt(u64, bytes[16..24], .little),
            .timestamp_ns = std.mem.readInt(u64, bytes[24..32], .little),
            .expiry_ns = std.mem.readInt(u64, bytes[32..40], .little),
            .tombstone = bytes[40] != 0,
            .value_type = std.enums.fromInt(ValueType, bytes[41]) orelse return error.Malformed,
            .history_count = std.mem.readInt(u32, bytes[42..46], .little),
            .history_bytes = std.mem.readInt(u64, bytes[46..54], .little),
            .value = bytes[FIXED..],
        };
    }

    /// Whether its TTL had run out by `at_ns`.
    pub fn expiredAt(self: Current, at_ns: u64) bool {
        return self.expiry_ns > 0 and self.expiry_ns <= at_ns;
    }

    /// Whether a reap stamped `at_ns` drops it: its TTL ran out, or it is a
    /// tombstone deleted `TOMBSTONE_KEEP_MS` before.
    pub fn reapableAt(self: Current, at_ns: u64) bool {
        if (self.tombstone) return at_ns >= self.timestamp_ns +| kv_ops.TOMBSTONE_KEEP_MS * std.time.ns_per_ms;
        if (plant.is(.kv_reap_keeps_expired)) return false;
        return self.expiredAt(at_ns);
    }
};

/// An older version of a key.
pub const Version = struct {
    version: u64,
    lsn: u64,
    term: u64,
    timestamp_ns: u64,
    tombstone: bool,
    value: []const u8,

    const FIXED = 8 * 4 + 1;

    pub fn encode(self: Version, w: *std.Io.Writer) std.Io.Writer.Error!void {
        var b: [FIXED]u8 = undefined;
        std.mem.writeInt(u64, b[0..8], self.version, .little);
        std.mem.writeInt(u64, b[8..16], self.lsn, .little);
        std.mem.writeInt(u64, b[16..24], self.term, .little);
        std.mem.writeInt(u64, b[24..32], self.timestamp_ns, .little);
        b[32] = @intFromBool(self.tombstone);
        try w.writeAll(&b);
        try w.writeAll(self.value);
    }

    pub fn decode(bytes: []const u8) error{Malformed}!Version {
        if (bytes.len < FIXED or bytes[32] > 1) return error.Malformed;
        return .{
            .version = std.mem.readInt(u64, bytes[0..8], .little),
            .lsn = std.mem.readInt(u64, bytes[8..16], .little),
            .term = std.mem.readInt(u64, bytes[16..24], .little),
            .timestamp_ns = std.mem.readInt(u64, bytes[24..32], .little),
            .tombstone = bytes[32] != 0,
            .value = bytes[FIXED..],
        };
    }

    /// What it counts against its key's history bound.
    pub fn charge(self: Version) u64 {
        return self.value.len + kv_ops.HISTORY_ENTRY_COST;
    }

    fn of(c: Current) Version {
        return .{ .version = c.version, .lsn = c.lsn, .term = c.term, .timestamp_ns = c.timestamp_ns, .tombstone = c.tombstone, .value = if (c.tombstone) "" else c.value };
    }
};

/// A namespace's counts.
pub const Counts = struct {
    /// Keys written and not deleted. A key past its TTL counts until it is
    /// overwritten: a delete of it writes nothing.
    live: u64 = 0,
    /// Key and current value bytes, tombstones and expired values
    /// included; history excluded.
    bytes: u64 = 0,
    /// Older versions' charge.
    history_bytes: u64 = 0,
    /// Older versions evicted by either bound, ever.
    history_evicted: u64 = 0,
    /// The highest version a reaped key had: a key written where none is
    /// starts past it.
    version_floor: u64 = 0,

    pub fn encode(self: Counts, w: *std.Io.Writer) std.Io.Writer.Error!void {
        var b: [40]u8 = undefined;
        std.mem.writeInt(u64, b[0..8], self.live, .little);
        std.mem.writeInt(u64, b[8..16], self.bytes, .little);
        std.mem.writeInt(u64, b[16..24], self.history_bytes, .little);
        std.mem.writeInt(u64, b[24..32], self.history_evicted, .little);
        std.mem.writeInt(u64, b[32..40], self.version_floor, .little);
        try w.writeAll(&b);
    }

    pub fn decode(bytes: []const u8) error{Malformed}!Counts {
        if (bytes.len != 40) return error.Malformed;
        return .{
            .live = std.mem.readInt(u64, bytes[0..8], .little),
            .bytes = std.mem.readInt(u64, bytes[8..16], .little),
            .history_bytes = std.mem.readInt(u64, bytes[16..24], .little),
            .history_evicted = std.mem.readInt(u64, bytes[24..32], .little),
            .version_floor = std.mem.readInt(u64, bytes[32..40], .little),
        };
    }
};

// Each KV entry's code is its UAL type's: `kv.put` is `kv_put`, so a
// renumbering on either side fails the build instead of mis-decoding.
comptime {
    for (kv_entries.table) |e| {
        const tag = "kv_" ++ e.name["kv.".len..];
        if (@backingInt(@field(entry_mod.EntryType, tag)) != e.type_code) @compileError("KV entry '" ++ e.name ++ "' has code " ++ std.fmt.comptimePrint("{d}", .{e.type_code}) ++ ", but " ++ tag ++ " is another");
    }
}

pub const Values = view_mod.Family(10, "kv.value", .id, Current);
pub const History = view_mod.Family(11, "kv.history", .id, Version);
pub const NsCounts = view_mod.Family(12, "kv.ns_counts", .id, Counts);

// ─── Keys ────────────────────────────────────────────────────────────────

pub const NamespaceId = @import("../namespace/table.zig").Id;

/// A key in its namespace: the namespace's id, the key the client named,
/// and the two as state and single-key entries keep them (`id ‖ raw`).
pub const Key = struct {
    ns: NamespaceId,
    raw: []const u8,
    stored: []const u8,

    /// `raw` in `ns`, its stored form written to `buf`.
    pub fn init(buf: *[limits.MAX_KV_KEY]u8, ns: NamespaceId, raw: []const u8) Key {
        return .{ .ns = ns, .raw = raw, .stored = view_mod.idKey(buf, ns, raw) catch unreachable };
    }

    /// A stored key read back, as a single-key entry or a waiter carries
    /// it; null for one too short to hold an id, or whose id names no
    /// namespace: no handler writes either.
    pub fn ofStored(stored: []const u8) ?Key {
        if (stored.len < ID_BYTES) return null;
        const ns: NamespaceId = .of(std.mem.readInt(u32, stored[0..ID_BYTES], .big));
        if (ns == .invalid) return null;
        return .{ .ns = ns, .raw = stored[ID_BYTES..], .stored = stored };
    }
};

const ID_BYTES = limits.NAMESPACE_ID_BYTES;

/// The longest key a family here stores: a stored key's id, the raw key
/// framed, and a version.
pub const MAX_KEY = ID_BYTES + 2 + limits.MAX_QUALIFIED_KEY + 8;

/// `k` in `kv.value`: its stored form.
pub fn valueKey(k: Key) []const u8 {
    return k.stored;
}

/// The prefix of `k`'s versions in `kv.history`: its namespace's id, then
/// its key length-framed, so no other key's versions share it.
pub fn historyPrefix(buf: []u8, k: Key) []const u8 {
    var framed: [2 + limits.MAX_QUALIFIED_KEY]u8 = undefined;
    return view_mod.idKey(buf, k.ns, frame(&framed, k.raw)) catch unreachable;
}

fn frame(buf: []u8, k: []const u8) []const u8 {
    std.mem.writeInt(u16, buf[0..2], @intCast(k.len), .big);
    @memcpy(buf[2..][0..k.len], k);
    return buf[0 .. 2 + k.len];
}

/// `k`'s version `version` in `kv.history`. Big-endian, so versions sort
/// oldest first.
pub fn historyKey(buf: []u8, k: Key, version: u64) []const u8 {
    const prefix = historyPrefix(buf, k);
    std.mem.writeInt(u64, buf[prefix.len..][0..8], version, .big);
    return buf[0 .. prefix.len + 8];
}

/// A namespace's counts in `kv.ns_counts`: its id alone.
pub fn countsKey(buf: []u8, ns: NamespaceId) []const u8 {
    return view_mod.idKey(buf, ns, "") catch unreachable;
}

/// The namespace a `kv.ns_counts` key names.
pub fn countsNamespace(key: []const u8) NamespaceId {
    return .of(std.mem.readInt(u32, key[0..ID_BYTES], .big));
}

fn declare(out: *KeySet, k: Key) error{OutOfMemory}!void {
    var framed: [2 + limits.MAX_QUALIFIED_KEY]u8 = undefined;
    try out.addIn(Values.ID, k.ns, k.raw);
    out.addRangeIn(History.ID, k.ns, frame(&framed, k.raw)) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        // `Key.ofStored` and a batch's decode refuse the id 0 first.
        error.NoNamespace => unreachable,
    };
    try out.addIn(NsCounts.ID, k.ns, "");
}

/// A single-key entry's key, or nothing to declare: apply halts on a key
/// with no namespace before touching anything.
fn declareStored(out: *KeySet, stored: []const u8) error{OutOfMemory}!void {
    try declare(out, Key.ofStored(stored) orelse return);
}

fn keys(e: *const Entry, out: *KeySet) error{OutOfMemory}!void {
    var diag: schema.Diagnostic = .{};
    switch (@as(entry_mod.EntryType, @fromBackingInt(@intCast(e.header.entry_type)))) {
        .kv_put => try declareStored(out, (kv_entries.Put.decodeAll(e.payload, &diag) catch return).key),
        .kv_delete => try declareStored(out, (kv_entries.Delete.decodeAll(e.payload, &diag) catch return).key),
        .kv_incr => try declareStored(out, (kv_entries.Incr.decodeAll(e.payload, &diag) catch return).key),
        .kv_expire => try declareStored(out, (kv_entries.Expire.decodeAll(e.payload, &diag) catch return).key),
        .kv_json_patch => try declareStored(out, (kv_entries.JsonPatch.decodeAll(e.payload, &diag) catch return).key),
        .kv_reap => {
            const p = kv_entries.Reap.decodeAll(e.payload, &diag) catch return;
            var it = p.keys.iterator();
            while (it.next() catch return) |k| try declareStored(out, k.key);
        },
        .kv_batch => {
            const batch = kv_entries.Batch.decodeAll(e.payload, &diag) catch return;
            const ns: NamespaceId = .of(batch.ns);
            if (ns == .invalid) return;
            var it = batch.ops.iterator();
            var kb: [limits.MAX_KV_KEY]u8 = undefined;
            while (it.next() catch return) |op| try declare(out, .init(&kb, ns, op.key));
        },
        else => {},
    }
}

// ─── Apply ───────────────────────────────────────────────────────────────

pub const CAS_MISMATCH = "conflict: cas_version isn't the key's version";
pub const CONDITION_FAILED = "conflict: the condition didn't hold";
pub const INCR_OVERFLOW = "bad request: delta would take the counter past an i64";
pub const NOT_A_COUNTER = "bad request: the key's value isn't an 8-byte counter";
pub const PATH_NOT_FOUND = "not found: nothing at that path in the document";
pub const BAD_PATH = "bad request: path isn't a JSON path";
pub const NOT_A_DOCUMENT = "bad request: the key's value isn't a JSON document";
pub const TOO_DEEP = "bad request: " ++ @import("../util/json_depth.zig").TOO_DEEP_MESSAGE;
pub const TOO_LARGE = std.fmt.comptimePrint("bad request: the value to write is more than a key holds: at most {d} bytes", .{kv_ops.MAX_VALUE});

/// The entry's place in the log, which every write it makes records.
const Stamp = struct {
    index: u64,
    term: u64,
    ns: u64,

    fn of(e: *const Entry) Stamp {
        return .{ .index = e.header.index, .term = e.header.term, .ns = e.header.timestamp_ns };
    }
};

/// A single-key entry's key, or a halt for one with no namespace: no
/// handler writes one, and its keys couldn't be declared.
fn split(stored: []const u8) ApplyError!Key {
    return Key.ofStored(stored) orelse error.Halt;
}

/// Answers: put, the key's version; delete, whether the key was there
/// (u8); incr, its version and value; expire, nothing; batch, its op
/// count (u16); reap, how many keys it dropped (u16); a JSON patch, the key's new version, 0 when it deleted the
/// key. A payload that won't decode is a bug in the proposer, and
/// halts. An incr that overflows or meets a non-counter, and an expire of a
/// key that's gone, are refused; inside a batch they refuse the whole
/// batch, so a transaction applies whole or not at all.
fn apply(view: *View, e: *const Entry, out: *Result) ApplyError!void {
    var diag: schema.Diagnostic = .{};
    const at = Stamp.of(e);
    switch (@as(entry_mod.EntryType, @fromBackingInt(@intCast(e.header.entry_type)))) {
        .kv_put => {
            const p = kv_entries.Put.decodeAll(e.payload, &diag) catch return error.Halt;
            const q = try split(p.key);
            check(view, q, p.condition, p.cas_version, at) catch |err| return refused(out, err, "");
            const version = try put(view, q, p.value, .string, at, time_units.expiryAfter(at.ns, p.ttl_ms orelse 0));
            out.putInt(u64, version);
        },
        .kv_delete => {
            const p = kv_entries.Delete.decodeAll(e.payload, &diag) catch return error.Halt;
            const q = try split(p.key);
            check(view, q, .always, p.cas_version, at) catch |err| return refused(out, err, "");
            out.putInt(u8, @intFromBool(try delete(view, q, at)));
        },
        .kv_incr => {
            const p = kv_entries.Incr.decodeAll(e.payload, &diag) catch return error.Halt;
            const r = incr(view, try split(p.key), p.delta, at) catch |err| return refused(out, err, "");
            out.putInt(u64, r.version);
            out.putInt(i64, r.value);
        },
        .kv_expire => {
            const p = kv_entries.Expire.decodeAll(e.payload, &diag) catch return error.Halt;
            expire(view, try split(p.key), time_units.expiryAfter(at.ns, p.ttl_ms), p.cas_version, at) catch |err| return refused(out, err, "");
        },
        .kv_json_patch => {
            const p = kv_entries.JsonPatch.decodeAll(e.payload, &diag) catch return error.Halt;
            out.putInt(u64, try jsonPatch(view, try split(p.key), p.path, p.document, at, out));
        },
        .kv_reap => {
            const p = kv_entries.Reap.decodeAll(e.payload, &diag) catch return error.Halt;
            var it = p.keys.iterator();
            var n: u16 = 0;
            while (it.next() catch return error.Halt) |k| n += @intFromBool(try reap(view, try split(k.key), at));
            out.putInt(u16, n);
        },
        .kv_batch => {
            // Decoded and checked whole before any op applies.
            const batch = kv_entries.Batch.decodeAll(e.payload, &diag) catch return error.Halt;
            const ns: NamespaceId = .of(batch.ns);
            if (ns == .invalid) return error.Halt;
            var all = batch.ops.iterator();
            var ops: u16 = 0;
            while (all.next() catch return error.Halt) |op| {
                if (kv_entries.batchOpRule(op) != null) return error.Halt;
                ops += 1;
            }
            var it = batch.ops.iterator();
            var n: u16 = 0;
            var kb: [limits.MAX_KV_KEY]u8 = undefined;
            while (it.next() catch return error.Halt) |op| : (n += 1) {
                const q: Key = .init(&kb, ns, op.key);
                // An expire weighs its own cas_version: an absent key is not_found first.
                check(view, q, op.condition, if (op.kind == .expire) null else op.cas_version, at) catch |err| return refusedOp(out, err, n);
                switch (op.kind) {
                    .put => _ = try put(view, q, op.value.?, .string, at, time_units.expiryAfter(at.ns, op.ttl_ms orelse 0)),
                    .delete => _ = try delete(view, q, at),
                    .incr => _ = incr(view, q, op.delta.?, at) catch |err| return refusedOp(out, err, n),
                    .expire => expire(view, q, time_units.expiryAfter(at.ns, op.ttl_ms.?), op.cas_version, at) catch |err| return refusedOp(out, err, n),
                }
            }
            out.putInt(u16, ops);
        },
        else => return error.Halt,
    }
}

/// Whether a write's condition and `cas_version` hold on `q`. A key deleted, or
/// whose TTL ran out by this entry's stamp, is absent, at version 0. A plain
/// write reads nothing here.
fn check(view: *View, q: Key, condition: kv_ops.Condition, cas_version: ?u64, at: Stamp) (ApplyError || error{ CasMismatch, ConditionFailed })!void {
    if (condition == .always and cas_version == null) return;
    const cur = try view.get(Values, valueKey(q));
    const version: ?u64 = if (cur) |c| (if (c.tombstone or c.expiredAt(at.ns)) null else c.version) else null;
    if (cas_version) |want| if ((version orelse 0) != want) return error.CasMismatch;
    switch (condition) {
        .always => {},
        .if_absent => if (version != null) return error.ConditionFailed,
        .if_present => if (version == null) return error.ConditionFailed,
    }
}

/// Refuse `out` for an op's own failure; any other error is returned.
fn refused(out: *Result, err: anyerror, prefix: []const u8) ApplyError!void {
    if (refuseOp(out, err, prefix)) |e| return e;
}

/// Refuse `out` for the failure of the transaction's op `n`, counted from 0.
fn refusedOp(out: *Result, err: anyerror, n: u16) ApplyError!void {
    var buf: [48]u8 = undefined;
    return refused(out, err, std.fmt.bufPrint(&buf, "the transaction's op {d}: ", .{n + 1}) catch "");
}

fn refuseOp(out: *Result, err: anyerror, prefix: []const u8) ?ApplyError {
    const why: struct { status: @import("../protocol/proto.zig").StatusCode, reason: @import("../protocol/proto.zig").Reason, text: []const u8 } = switch (err) {
        error.CasMismatch => .{ .status = .conflict, .reason = .cas_mismatch, .text = CAS_MISMATCH },
        error.ConditionFailed => .{ .status = .conflict, .reason = .condition_failed, .text = CONDITION_FAILED },
        error.Overflow => .{ .status = .bad_request, .reason = .out_of_range, .text = INCR_OVERFLOW },
        error.NotACounter => .{ .status = .bad_request, .reason = .wrong_type, .text = NOT_A_COUNTER },
        error.NotFound => .{ .status = .not_found, .reason = .not_found, .text = "not found" },
        error.PathNotFound, error.NotAnObject, error.NotAnArray, error.IndexOutOfBounds => .{ .status = .not_found, .reason = .not_found, .text = PATH_NOT_FOUND },
        error.InvalidPath => .{ .status = .bad_request, .reason = .malformed, .text = BAD_PATH },
        error.InvalidJson => .{ .status = .bad_request, .reason = .wrong_type, .text = NOT_A_DOCUMENT },
        error.TooDeep => .{ .status = .bad_request, .reason = .field_too_long, .text = TOO_DEEP },
        error.TooLarge => .{ .status = .bad_request, .reason = .field_too_long, .text = TOO_LARGE },
        else => return switch (err) {
            error.OutOfMemory => error.OutOfMemory,
            error.Io => error.Io,
            // The store says which record; `Halt` would drop that.
            error.Unencodable => error.Unencodable,
            else => error.Halt,
        },
    };
    if (prefix.len == 0) {
        out.refuse(why.status, why.reason, why.text);
    } else {
        out.refuseFmt(why.status, why.reason, "{s}{s}; nothing in the transaction applied", .{ prefix, why.text });
    }
    return null;
}

fn counts(view: *View, ns: NamespaceId) ApplyError!Counts {
    var kb: [MAX_KEY]u8 = undefined;
    return (try view.get(NsCounts, countsKey(&kb, ns))) orelse .{};
}

fn putCounts(view: *View, ns: NamespaceId, c: Counts) ApplyError!void {
    var kb: [MAX_KEY]u8 = undefined;
    try view.put(NsCounts, countsKey(&kb, ns), c);
}

/// Move `cur` onto `q`'s history, then evict the oldest while either bound
/// is exceeded, keeping the newest. Returns `cur`'s history fields as they
/// now are.
fn pushVersion(view: *View, q: Key, cur: Current, c: *Counts) ApplyError!struct { count: u32, bytes: u64 } {
    var kb: [MAX_KEY]u8 = undefined;
    const old = Version.of(cur);
    try view.put(History, historyKey(&kb, q, old.version), old);
    var n = cur.history_count + 1;
    var bytes = cur.history_bytes + old.charge();
    c.history_bytes += old.charge();
    while (n > 1 and (n > kv_ops.HISTORY_MAX_VERSIONS or bytes > kv_ops.HISTORY_MAX_BYTES)) {
        var pb: [MAX_KEY]u8 = undefined;
        var r = try view.range(History, historyPrefix(&pb, q));
        const oldest = (try r.next()) orelse return error.Halt;
        try view.delete(History, oldest.key);
        n -= 1;
        bytes -= oldest.value.charge();
        c.history_bytes -|= oldest.value.charge();
        c.history_evicted += 1;
    }
    return .{ .count = n, .bytes = bytes };
}

/// Write `value` as `q`'s new version; returns that version.
fn put(view: *View, q: Key, value: []const u8, value_type: ValueType, at: Stamp, expiry_ns: u64) ApplyError!u64 {
    const vk = valueKey(q);
    var c = try counts(view, q.ns);
    var next: Current = .{ .version = 1, .lsn = at.index, .term = at.term, .timestamp_ns = at.ns, .expiry_ns = expiry_ns, .tombstone = false, .value_type = value_type, .history_count = 0, .history_bytes = 0, .value = value };
    if (try view.get(Values, vk)) |cur| {
        if (cur.tombstone) c.live += 1;
        c.bytes -|= cur.value.len;
        next.version = cur.version + 1;
        // A smaller value drops the history rather than keep the larger
        // one: what the key holds never grows when its value shrinks.
        if (value.len < cur.value.len) {
            try dropHistory(view, q, cur, &c);
        } else {
            const h = try pushVersion(view, q, cur, &c);
            next.history_count = h.count;
            next.history_bytes = h.bytes;
        }
    } else {
        c.live += 1;
        c.bytes += q.raw.len;
        next.version = c.version_floor + 1;
    }
    c.bytes += value.len;
    try view.put(Values, vk, next);
    try putCounts(view, q.ns, c);
    return next.version;
}

/// Tombstone `q`; returns whether it held a live, unexpired value.
fn delete(view: *View, q: Key, at: Stamp) ApplyError!bool {
    const vk = valueKey(q);
    // Nothing to delete, nothing changes: no tombstone, version or history.
    const cur = (try view.get(Values, vk)) orelse return false;
    if (cur.tombstone or cur.expiredAt(at.ns)) return false;
    var c = try counts(view, q.ns);
    var next: Current = .{ .version = 1, .lsn = at.index, .term = at.term, .timestamp_ns = at.ns, .expiry_ns = 0, .tombstone = true, .value_type = .string, .history_count = 0, .history_bytes = 0, .value = "" };
    c.live -|= 1;
    c.bytes -|= cur.value.len;
    next.version = cur.version + 1;
    next.expiry_ns = cur.expiry_ns;
    next.value_type = cur.value_type;
    // A tombstone keeps nothing of the value: its bytes and its history go.
    if (plant.is(.kv_delete_keeps_history)) {
        const h = try pushVersion(view, q, cur, &c);
        next.history_count = h.count;
        next.history_bytes = h.bytes;
    } else try dropHistory(view, q, cur, &c);
    try view.put(Values, vk, next);
    try putCounts(view, q.ns, c);
    return true;
}

/// Drop `q`'s history, all of it.
fn dropHistory(view: *View, q: Key, cur: Current, c: *Counts) ApplyError!void {
    for (0..cur.history_count) |_| {
        var pb: [MAX_KEY]u8 = undefined;
        var r = try view.range(History, historyPrefix(&pb, q));
        const oldest = (try r.next()) orelse return error.Halt;
        try view.delete(History, oldest.key);
    }
    c.history_bytes -|= cur.history_bytes;
}

/// Drop `q` if it has gone by the reap's stamp (`Current.reapableAt`),
/// with its history, raising its namespace's version floor to its version.
/// Returns whether it dropped it.
fn reap(view: *View, q: Key, at: Stamp) ApplyError!bool {
    const vk = valueKey(q);
    const cur = (try view.get(Values, vk)) orelse return false;
    if (!plant.is(.kv_reap_trusts_leader)) if (!cur.reapableAt(at.ns)) return false;
    var c = try counts(view, q.ns);
    try dropHistory(view, q, cur, &c);
    if (!cur.tombstone) c.live -|= 1;
    c.bytes -|= q.raw.len + cur.value.len;
    if (!plant.is(.kv_reap_floor_unraised)) c.version_floor = @max(c.version_floor, cur.version);
    try view.delete(Values, vk);
    try putCounts(view, q.ns, c);
    return true;
}

/// Add `delta` to `q`'s counter, made at 0 if it has none (or one whose
/// TTL ran out by this entry's stamp, on every replica alike).
fn incr(view: *View, q: Key, delta: i64, at: Stamp) (ApplyError || error{ Overflow, NotACounter })!struct { version: u64, value: i64 } {
    var current: i64 = 0;
    if (try view.get(Values, valueKey(q))) |cur| {
        if (!cur.tombstone and !cur.expiredAt(at.ns)) {
            if (cur.value.len != 8) return error.NotACounter;
            current = std.mem.readInt(i64, cur.value[0..8], .little);
        }
    }
    const result = std.math.add(i64, current, delta) catch return error.Overflow;
    var buf: [8]u8 = undefined;
    std.mem.writeInt(i64, &buf, result, .little);
    return .{ .version = try put(view, q, &buf, .counter, at, 0), .value = result };
}

/// Set (`document`) or delete (none) the JSON at `path` in `q`'s document,
/// merged with its value as this entry finds it. `$` on a missing key
/// writes the whole document; `$` with none deletes the key. As any whole
/// write, it clears the key's TTL. Returns the new version, 0 when the key
/// was deleted; a path or document the merge can't take is refused, and
/// answers nothing.
fn jsonPatch(view: *View, q: Key, path: []const u8, document: ?[]const u8, at: Stamp, out: *Result) ApplyError!u64 {
    const json_path = @import("../util/json_path.zig");
    const cur = try view.get(Values, valueKey(q));
    const live = if (cur) |c| !c.tombstone and !c.expiredAt(at.ns) else false;
    const whole = std.mem.eql(u8, path, "$");
    if (!live and (document == null or !whole)) return refusedPatch(out, error.NotFound);
    if (whole and document == null) {
        _ = try delete(view, q, at);
        return 0;
    }
    const merged = if (!live) document.? else (if (document) |doc|
        json_path.jsonPathSet(view.arena, cur.?.value, path, doc)
    else
        json_path.jsonPathDel(view.arena, cur.?.value, path)) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return refusedPatch(out, err),
    };
    // A value past what a key holds couldn't be read back. A backstop for a
    // delete, whose result is never longer than the document it read.
    if (merged.len > kv_ops.MAX_VALUE) return refusedPatch(out, error.TooLarge);
    return put(view, q, merged, .json, at, 0);
}

/// Refuse a patch for its own failure, answering 0; any other error is
/// returned.
fn refusedPatch(out: *Result, err: anyerror) ApplyError!u64 {
    try refused(out, err, "");
    return 0;
}

/// Set `q`'s TTL without a new version: a TTL isn't a value. 0 clears it.
fn expire(view: *View, q: Key, expiry_ns: u64, cas_version: ?u64, at: Stamp) (ApplyError || error{ NotFound, CasMismatch })!void {
    const vk = valueKey(q);
    var cur = (try view.get(Values, vk)) orelse return error.NotFound;
    if (cur.tombstone or cur.expiredAt(at.ns)) return error.NotFound;
    if (cas_version) |want| if (cur.version != want) return error.CasMismatch;
    cur.expiry_ns = expiry_ns;
    cur.lsn = at.index;
    cur.term = at.term;
    cur.timestamp_ns = at.ns;
    try view.put(Values, vk, cur);
}

/// Whether `t` is one of KV's entry types.
pub fn owns(t: entry_mod.EntryType) bool {
    for (machine.entry_types) |u| if (u == t) return true;
    return false;
}

pub const machine: machine_mod.Machine = .{
    .name = "kv",
    .entry_types = &.{ .kv_put, .kv_delete, .kv_batch, .kv_incr, .kv_expire, .kv_json_patch, .kv_reap },
    .families = &.{ machine_mod.info(Values), machine_mod.info(History), machine_mod.info(NsCounts) },
    .keys = keys,
    .apply = apply,
};

/// KV state on its own, for tests: a store, the scratch an apply stages
/// in, and entries applied through the machine as a shard applies them.
pub const TestKv = struct {
    store: store_mod.Store,
    scratch: std.heap.ArenaAllocator,
    index: u64 = 0,

    const store_mod = @import("../contract/store.zig");

    pub fn init(allocator: std.mem.Allocator) TestKv {
        return .{ .store = store_mod.Store.init(allocator), .scratch = std.heap.ArenaAllocator.init(allocator) };
    }

    pub fn deinit(self: *TestKv) void {
        self.store.deinit();
        self.scratch.deinit();
    }

    /// Reads over it; good while `self` stays put.
    pub fn state(self: *TestKv) @import("state.zig").KvState {
        return .{ .store = &self.store };
    }

    /// Apply `e` as the next entry; its answer or refusal.
    pub fn apply(self: *TestKv, e: *const Entry) ApplyError!Result {
        self.index = @max(self.index, e.header.index);
        var out: Result = .{};
        out.reset(e);
        try machine_mod.applyEntry(&machine, &self.store, &self.scratch, e, &out);
        return out;
    }

    /// A put of `value` at stored key `key` (`id ‖ raw`), as the next
    /// entry, stamped `stamp`.
    pub fn put(self: *TestKv, key: []const u8, value: []const u8, stamp: u64) !void {
        const body: kv_entries.Put.Value = .{ .key = key, .value = value, .ttl_ms = null, .condition = .always, .cas_version = null };
        const buf = try self.store.allocator.alloc(u8, try kv_entries.Put.encodedSize(body));
        defer self.store.allocator.free(buf);
        const p = try kv_entries.Put.encodeInto(buf, body);
        const r = try self.apply(&entry_mod.buildEntry(.kv_put, entry_mod.Flags.NONE, 1, self.index + 1, stamp, p));
        std.debug.assert(r.refused() == null);
    }
};

test "kv machine: every record's slot follows from its stored key" {
    const sc = @import("../contract/slot_check.zig");
    const Store = @import("../contract/store.zig").Store;
    const r = @import("../node/router.zig");
    var t = TestKv.init(std.testing.allocator);
    defer t.deinit();
    // Two keys sharing a tag share a slot, the tag's.
    const want = r.nsKeySlot(.default, "{user:1}");
    for ([_][]const u8{ "{user:1}:name", "{user:1}:visits" }) |raw| {
        var kb: [limits.MAX_KV_KEY]u8 = undefined;
        const k = Key.init(&kb, .default, raw);
        try t.put(k.stored, "v1", 10);
        try t.put(k.stored, "v2", 20);
    }
    const D = struct {
        fn value(_: void, _: *Store, key: []const u8, _: []const u8) ?u32 {
            const k = Key.ofStored(key) orelse return null;
            return r.nsKeySlot(k.ns, k.raw);
        }
        // `[ns][len:u16 BE][raw][version]`.
        fn history(_: void, _: *Store, key: []const u8, _: []const u8) ?u32 {
            if (key.len < 6) return null;
            const len: usize = std.mem.readInt(u16, key[4..6], .big);
            if (key.len < 6 + len) return null;
            return r.nsKeySlot(sc.nsOf(key), key[6..][0..len]);
        }
    };
    try std.testing.expectEqual(@as(usize, 2), try sc.expectFamily(&t.store, Values.ID, want, {}, D.value));
    try std.testing.expect(try sc.expectFamily(&t.store, History.ID, want, {}, D.history) > 0);
    // `kv.ns_counts` counts a namespace's keys on the shard: derived, so
    // not placed.
}

test "kv machine: a record that can't be stored is passed on as that, so the halt says which" {
    var out: Result = .{};
    try std.testing.expectEqual(@as(?ApplyError, error.Unencodable), refuseOp(&out, error.Unencodable, ""));
    try std.testing.expectEqual(@as(?ApplyError, error.OutOfMemory), refuseOp(&out, error.OutOfMemory, ""));
    try std.testing.expectEqual(@as(?ApplyError, error.Halt), refuseOp(&out, error.Malformed, ""));
    try std.testing.expect(out.refused() == null);
}
