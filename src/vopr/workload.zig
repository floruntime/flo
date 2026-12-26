//! VOPR Workload — deterministic data synthesis + oracle
//!
//! Synthesizes the operations a client fleet would submit, with
//! *self-verifying* payloads: every byte is a pure function of
//! (scenario seed, op id), so the checker recomputes expected content
//! instead of storing it, and a corrupted or substituted payload is
//! always detectable.
//!
//! The oracle tracks each op through its lifecycle:
//!   pending (proposed to a leader) → acked (committed) | lost (legal:
//!   a conflicting term overwrote the slot before commit).
//! Only ACKED ops carry guarantees — the durability invariant is
//! "every acked op appears in canonical history exactly once, at the
//! (term, index) it was acked at".

const std = @import("std");
const PRNG = @import("stdx").PRNG;
const entry_mod = @import("../storage/ual/entry.zig");
const kv_entries = @import("../protocol/kv_entries.zig");
const proto = @import("../protocol/proto.zig");
const kv_ops = @import("../protocol/kv_ops.zig");
const namespace_entries = @import("../protocol/namespace_entries.zig");
const limits = @import("../protocol/limits.zig");
const schema = @import("../protocol/schema.zig");
const NamespaceId = @import("../namespace/table.zig").Id;
const scenario_mod = @import("scenario.zig");
const Scenario = scenario_mod.Scenario;

const Allocator = std.mem.Allocator;
pub const EntryType = entry_mod.EntryType;

/// Op kinds the workload synthesizes — opaque bytes to Raft, but a
/// realistic mix of entry types rather than a uniform one. KV ops decode as
/// their entries do, since replicas apply them through the KV machine: a
/// put's value starts with the op id, and a delete is a batch that deletes
/// a slot's key and tombstones a key naming the op, so every op is still
/// attributable from its payload alone. The marker key is the simulator's
/// own bookkeeping, there only so an oracle can name the op; no client
/// writes a delete this way. A third of puts are JSON patches instead
/// (`kvPatch`), and a third of deletes also add to a counter (`kvDelete`).
// A queue enqueue is a queue machine entry now, made by the leader
// (`queue_workload`); its old slot here stays, so the stream of draws does.
const OP_TYPES = [_]EntryType{ .kv_put, .stream_append, .stream_append, .ts_write, .kv_batch };

/// KV ops write a few keys over and over, across two namespaces, so
/// overwrites, deletes and history all happen.
const KV_SLOTS = 32;
/// Where a delete's marker key lives: `del:d` and the op id in hex.
const MARKER_PREFIX = "del:d";
/// Every third slot's key is in this namespace rather than "default". The KV
/// machine needs no create for it.
const OTHER_NS: NamespaceId = .of(17);
/// A transaction is in one namespace, which its batch names once: a large
/// one's is "default"; a small one's is its deleted slot's (`kvDelete`).
const BATCH_NS: NamespaceId = .default;
/// A patch's document opens with the op id, and a patch that deletes names
/// it in a field it deletes: `$.d` and the op id in hex.
const DOC_PREFIX = "{\"op\":";
const DEL_PATH_PREFIX = "$.d";
/// Patches write JSON keys of their own, so most land on a JSON value; one
/// in eight aims at a put's raw bytes instead.
const JSON_SLOTS = 4;
/// How far ahead a set at `$` looks for the deletes it writes fields for,
/// and at most how many.
const PATCH_LOOKAHEAD = 256;
const PATCH_DELETES_MAX = 32;
/// With creates on, one op in this many creates a namespace, chosen by a
/// hash of its id apart from the op's own draws, so every other op is what
/// it would be without creates. Its name is `o` and the op id in hex.
const CREATE_EVERY = 16;
const CREATE_SALT: u64 = 0x6E73_C2EA_7E00_0001;
/// The largest payload a scenario draws: the size of the KV encoder's
/// scratch.
pub const MAX_PAYLOAD = 8192;
const OTHER_OPS_PAYLOAD_MAX = scenario_mod.TXN_OTHER_OPS_PAYLOAD_MAX;
/// The keys a transaction writes: more than the most ops one holds, so a large
/// one declares far more keys than any other op, and overlaps the others'.
const TXN_KEYS = 1024;
/// A transaction's counters: only transactions touch them, so an add is never
/// refused for a put's raw bytes.
const TXN_COUNTERS = 16;
const TXN_COUNTER_PREFIX = "c";
/// Every transaction's last op adds 1 here, so one applied in full moves it by
/// exactly 1, on every replica. Every replica applying the same part of a batch
/// would agree on any checksum.
pub const TXN_APPLIED_KEY = TXN_COUNTER_PREFIX ++ "applied";
/// `TXN_APPLIED_KEY` as state keeps it, its namespace's id in front.
pub const TXN_APPLIED_STORED_KEY = BATCH_NS.bytes() ++ TXN_APPLIED_KEY;

pub const OpState = enum {
    /// Proposed to a leader; commit outcome not yet observed.
    pending,
    /// The proposing leader committed it at (term, index). Loss after
    /// this point is a safety violation.
    acked,
    /// A conflicting entry took its slot before commit — legal loss.
    lost,
    /// Never proposed: the leader refused it, as shard 0's leader refuses
    /// a namespace create before it is ready.
    refused,
};

pub const Op = struct {
    id: u64,
    entry_type: EntryType,
    payload_len: u32,
    /// Wyhash of the payload — recomputable from (seed, id) alone.
    payload_hash: u64,
    state: OpState,
    /// Node that accepted the proposal.
    proposer: u32,
    term: u64,
    index: u64,
    /// Made by its leader from applied state (`nextActionOp`): found by
    /// where it was proposed, not by its payload. A stream append a group
    /// workload made shares its type with the synthesized ones.
    made: bool = false,
};

pub const Workload = struct {
    allocator: Allocator,
    seed: u64,
    payload_min: u32,
    payload_max: u32,
    creates: bool,
    large_batches: bool,
    next_op_id: u64,
    /// Indexed by op id — ids are dense from 0.
    ops: std.ArrayListUnmanaged(Op),
    /// Scratch for payload generation, sized to payload_max.
    scratch: []u8,

    acked_count: u64,
    lost_count: u64,
    /// Action ops by the (term, index) they were proposed at. Their
    /// payloads are made from the leader's state, not from (seed, op id),
    /// and name only that state, so the op is found by where it went.
    action_slots: std.AutoHashMapUnmanaged([2]u64, u64) = .empty,
    refused_count: u64 = 0,

    pub fn init(allocator: Allocator, scenario: *const Scenario) !Workload {
        return .{
            .allocator = allocator,
            .seed = scenario.seed,
            .payload_min = scenario.payload_min,
            .payload_max = scenario.payload_max,
            .creates = scenario.namespace_creates,
            .large_batches = scenario.hasTxnLimits(),
            .next_op_id = 0,
            .ops = .empty,
            .scratch = try allocator.alloc(u8, scenario.payload_max),
            .acked_count = 0,
            .lost_count = 0,
        };
    }

    fn draws(self: *const Workload) Draws {
        return .{ .seed = self.seed, .payload_min = self.payload_min, .payload_max = self.payload_max, .creates = self.creates, .large_batches = self.large_batches };
    }

    pub fn deinit(self: *Workload) void {
        self.action_slots.deinit(self.allocator);
        self.ops.deinit(self.allocator);
        self.allocator.free(self.scratch);
    }

    pub const NewOp = struct { id: u64, entry_type: EntryType, payload: []const u8 };

    pub const Synthesized = struct {
        entry_type: EntryType,
        payload: []u8,
        hash: u64,
    };

    /// Deterministically derive the op with the given id into `buf`
    /// (must be ≥ payload_max). Pure function of (seed, op_id) — the
    /// checker calls this at verification time with no stored state.
    pub fn synthesize(d: Draws, op_id: u64, buf: []u8) Synthesized {
        const seed = d.seed;
        const payload_min = d.payload_min;
        const payload_max = d.payload_max;
        std.debug.assert(payload_min >= 8); // op id occupies the first 8 bytes
        std.debug.assert(buf.len >= payload_max);
        // Mix the op id so consecutive ids don't produce correlated
        // streams from the xorshift state.
        std.debug.assert(payload_max <= MAX_PAYLOAD);
        if (d.creates and isCreate(seed, op_id)) return createOf(buf[0..payload_max], op_id);
        var prng = PRNG.init(seed ^ (op_id *% 0x9E37_79B9_7F4A_7C15) ^ 0xF10F_10F1);
        const r = prng.random();
        var entry_type = OP_TYPES[r.uintLessThan(usize, OP_TYPES.len)];
        const len = r.intRangeAtMost(u32, payload_min, d.otherOpsMax());
        const kv: ?[]u8 = switch (entry_type) {
            .kv_put => if (r.uintLessThan(u8, 3) == 0) patch: {
                entry_type = .kv_json_patch;
                const shape = PatchShape.draw(r);
                break :patch kvPatch(buf[0..payload_max], d, op_id, shape, len, r);
            } else kvPut(buf[0..payload_max], op_id, len, r),
            .kv_batch => if (d.large_batches) kvTxn(buf[0..payload_max], op_id, r) else kvDelete(buf[0..payload_max], op_id, r),
            else => null,
        };
        const payload = kv orelse raw: {
            // A KV op too large for this scenario's payloads goes as raw bytes.
            if (entry_type == .kv_put or entry_type == .kv_batch or entry_type == .kv_json_patch) entry_type = .stream_append;
            const p = buf[0..len];
            // First 8 bytes carry the op id so a committed entry is
            // attributable from its payload alone.
            std.mem.writeInt(u64, p[0..8], op_id, .little);
            r.bytes(p[8..]);
            break :raw p;
        };
        return .{ .entry_type = entry_type, .payload = payload, .hash = payloadHash(payload) };
    }

    /// A put of a slot's key, `len` bytes long where the encoding allows:
    /// its value is the op id, then random bytes. A quarter carry a TTL.
    /// Null when it can't fit in `buf`.
    fn kvPut(buf: []u8, op_id: u64, len: u32, r: std.Random) ?[]u8 {
        var key_buf: [16]u8 = undefined;
        const key = storedSlotKey(&key_buf, r.uintLessThan(u8, KV_SLOTS));
        const ttl_ms: ?u64 = if (r.uintLessThan(u8, 4) == 0) r.intRangeAtMost(u64, 1, 2000) else null;
        // A quarter ask something of the key, as it stands when they apply. The
        // low versions are the ones a slot's key reaches in a run.
        var condition: kv_ops.Condition = .always;
        var cas_version: ?u64 = null;
        if (r.uintLessThan(u8, 4) == 0) switch (r.uintLessThan(u8, 3)) {
            0 => condition = .if_absent,
            1 => condition = .if_present,
            else => cas_version = r.uintLessThan(u64, 8),
        };
        var value_buf: [MAX_PAYLOAD]u8 = undefined;
        // The value that brings the payload to `len`, but at least the op id.
        var value_len: usize = 8;
        const base = kv_entries.Put.encodedSize(.{ .key = key, .value = value_buf[0..8], .ttl_ms = ttl_ms, .condition = condition, .cas_version = cas_version }) catch return null;
        if (len > base) value_len += len - base;
        while (value_len > 8) : (value_len -= 1) {
            const size = kv_entries.Put.encodedSize(.{ .key = key, .value = value_buf[0..value_len], .ttl_ms = ttl_ms, .condition = condition, .cas_version = cas_version }) catch return null;
            if (size <= len) break;
        }
        const value = value_buf[0..value_len];
        std.mem.writeInt(u64, value[0..8], op_id, .little);
        r.bytes(value[8..]);
        const body: kv_entries.Put.Value = .{ .key = key, .value = value, .ttl_ms = ttl_ms, .condition = condition, .cas_version = cas_version };
        if ((kv_entries.Put.encodedSize(body) catch return null) > buf.len) return null;
        const out = kv_entries.Put.encodeInto(buf, body) catch return null;
        return buf[0..out.len];
    }

    /// What a JSON patch does, and to which key: drawn first, so a set can
    /// tell from an op id alone what a later patch will be (`shapeOf`).
    const PatchShape = struct {
        /// At a put's raw bytes, which no patch but `$` can take.
        raw: bool,
        slot: u8,
        kind: enum { set_root, set_a, set_b, delete },

        fn draw(r: std.Random) PatchShape {
            const raw = r.uintLessThan(u8, 8) == 0;
            return .{
                .raw = raw,
                .slot = r.uintLessThan(u8, if (raw) KV_SLOTS else JSON_SLOTS),
                .kind = @fromBackingInt(@intCast(r.uintLessThan(u8, 4))),
            };
        }
    };

    /// What an op's synthesis depends on besides its id.
    pub const Draws = struct {
        seed: u64,
        payload_min: u32,
        payload_max: u32,
        creates: bool = false,
        large_batches: bool = false,

        /// The most any op but a large batch draws.
        fn otherOpsMax(d: Draws) u32 {
            return if (d.large_batches) @min(d.payload_max, OTHER_OPS_PAYLOAD_MAX) else d.payload_max;
        }
    };

    /// Op `op_id`'s patch shape, from the same draws `synthesize` makes;
    /// null when it isn't a JSON patch.
    fn shapeOf(d: Draws, op_id: u64) ?PatchShape {
        if (d.creates and isCreate(d.seed, op_id)) return null;
        var prng = PRNG.init(d.seed ^ (op_id *% 0x9E37_79B9_7F4A_7C15) ^ 0xF10F_10F1);
        const r = prng.random();
        if (OP_TYPES[r.uintLessThan(usize, OP_TYPES.len)] != .kv_put) return null;
        _ = r.intRangeAtMost(u32, d.payload_min, d.otherOpsMax());
        if (r.uintLessThan(u8, 3) != 0) return null;
        return PatchShape.draw(r);
    }

    /// A JSON patch.
    /// - A set at `$` writes a document with a field `d<id>` for each later
    ///   delete aimed at its key, so those deletes find something to delete.
    /// - A set at `$.a` or `$.b` merges with the key's value at apply.
    /// - A delete deletes its own `d<id>` field.
    /// Attributable either way: a set's document opens with the op id, and a
    /// delete's path names it. A patch the value can't take (raw bytes, no
    /// field, no key) is refused. Null when it can't fit in `buf`.
    fn kvPatch(buf: []u8, d: Draws, op_id: u64, shape: PatchShape, len: u32, r: std.Random) ?[]u8 {
        var key_buf: [16]u8 = undefined;
        const key = if (shape.raw) storedSlotKey(&key_buf, shape.slot) else jsonKey(&key_buf, shape.slot);
        var path_buf: [DEL_PATH_PREFIX.len + 16]u8 = undefined;
        const path: []const u8 = switch (shape.kind) {
            .set_root => "$",
            .set_a => "$.a",
            .set_b => "$.b",
            .delete => std.fmt.bufPrint(&path_buf, DEL_PATH_PREFIX ++ "{x:0>16}", .{op_id}) catch unreachable,
        };
        var document: ?[]const u8 = null;
        var doc_buf: [MAX_PAYLOAD]u8 = undefined;
        if (shape.kind != .delete) {
            // {"op":<id>,"d<id>":0,…,"r":"<hex>"}, padded toward `len`.
            var w: std.Io.Writer = .fixed(doc_buf[0 .. doc_buf.len - 2]);
            w.writeAll(DOC_PREFIX) catch return null;
            w.print("{d}", .{op_id}) catch return null;
            if (shape.kind == .set_root and !shape.raw) {
                var written: usize = 0;
                var next = op_id + 1;
                // As many as fit the payload, with room for the rest of it.
                const field_len = ",\"d0000000000000000\":0".len;
                while (next <= op_id + PATCH_LOOKAHEAD and written < PATCH_DELETES_MAX) : (next += 1) {
                    const later = shapeOf(d, next) orelse continue;
                    if (later.raw or later.slot != shape.slot or later.kind != .delete) continue;
                    if (w.buffered().len + field_len + 32 > buf.len) break;
                    w.print(",\"d{x:0>16}\":0", .{next}) catch return null;
                    written += 1;
                }
            }
            w.writeAll(",\"r\":\"") catch return null;
            const used = w.buffered().len;
            const pad = @min(doc_buf.len - 2 - used, if (len > used + 32) len - used - 32 else 0);
            const hex = "0123456789abcdef";
            for (doc_buf[used..][0..pad]) |*c| c.* = hex[r.uintLessThan(u8, 16)];
            doc_buf[used + pad] = '"';
            doc_buf[used + pad + 1] = '}';
            document = doc_buf[0 .. used + pad + 2];
        }
        const body: kv_entries.JsonPatch.Value = .{ .key = key, .path = path, .document = document };
        if ((kv_entries.JsonPatch.encodedSize(body) catch return null) > buf.len) return null;
        const out = kv_entries.JsonPatch.encodeInto(buf, body) catch return null;
        return buf[0..out.len];
    }

    /// What a batch asks of the op's marker key, which nothing else writes, so
    /// how it comes out is known from the entry alone (`batchAnswer`). The first
    /// put must find the key absent; the second holds only if it sees the first,
    /// staged. Most then name the version staged on a delete or an expire. One
    /// in eight asks what can't hold, which refuses the batch with writes staged.
    const MARKER_OPS = 3;
    const MARKER_VERSION = 2;
    /// Live at any version, so this is wrong however many puts came first.
    const MARKER_WRONG_VERSION = 0;

    fn markerOps(ops: *[MARKER_OPS]kv_entries.BatchOp.Value, marker: []const u8, r: std.Random) usize {
        const plain: kv_entries.BatchOp.Value = .{ .kind = .put, .key = marker, .value = "m", .ttl_ms = null, .delta = null, .condition = .always, .cas_version = null };
        const delete: kv_entries.BatchOp.Value = .{ .kind = .delete, .key = marker, .value = null, .ttl_ms = null, .delta = null, .condition = .always, .cas_version = MARKER_VERSION };
        const expire: kv_entries.BatchOp.Value = .{ .kind = .expire, .key = marker, .value = null, .ttl_ms = 3_600_000, .delta = null, .condition = .always, .cas_version = MARKER_VERSION };
        ops[0] = plain;
        ops[0].condition = .if_absent;
        ops[1] = plain;
        ops[1].condition = .if_present;
        ops[2] = switch (r.uintLessThan(u8, 8)) {
            0 => switch (r.uintLessThan(u8, 3)) {
                0 => ops[0],
                1 => wrong: {
                    var op = delete;
                    op.cas_version = MARKER_WRONG_VERSION;
                    break :wrong op;
                },
                else => wrong: {
                    var op = expire;
                    op.cas_version = MARKER_WRONG_VERSION;
                    break :wrong op;
                },
            },
            1, 2, 3 => expire,
            4, 5 => delete,
            else => return 2,
        };
        return MARKER_OPS;
    }

    fn markerOpRefuses(op: kv_entries.BatchOp.Value) bool {
        return op.condition == .if_absent or op.cas_version == MARKER_WRONG_VERSION;
    }

    pub const BatchAnswer = union(enum) {
        holds,
        /// By this op, counted from 0, for this reason.
        refuses: struct { op: u16, reason: proto.Reason },
    };

    /// How what a batch asks of its marker key comes out (`markerOps`), or null
    /// if it asks nothing.
    pub fn batchAnswer(payload: []const u8) ?BatchAnswer {
        var diag: schema.Diagnostic = .{};
        const batch = kv_entries.Batch.decodeAll(payload, &diag) catch return null;
        var it = batch.ops.iterator();
        const first = (it.next() catch return null) orelse return null;
        if (first.condition != .if_absent or !std.mem.startsWith(u8, first.key, MARKER_PREFIX)) return null;
        var n: u16 = 1;
        while (it.next() catch return null) |op| : (n += 1) {
            if (!std.mem.eql(u8, op.key, first.key)) continue;
            if (markerOpRefuses(op)) return .{ .refuses = .{ .op = n, .reason = if (op.condition == .if_absent) .condition_failed else .cas_mismatch } };
        }
        return .holds;
    }

    /// A batch asking of the op's marker key (`markerOps`), then deleting a
    /// slot's key. A third also add 1 to another slot's key: on a put's raw bytes
    /// that refuses the whole batch after its marker is staged, the refusal that
    /// must drop staged writes.
    fn kvDelete(buf: []u8, op_id: u64, r: std.Random) ?[]u8 {
        var key_buf: [16]u8 = undefined;
        var counter_buf: [16]u8 = undefined;
        var marker_buf: [MARKER_PREFIX.len + 16]u8 = undefined;
        const marker = std.fmt.bufPrint(&marker_buf, MARKER_PREFIX ++ "{x:0>16}", .{op_id}) catch unreachable;
        const slot_n = r.uintLessThan(u8, KV_SLOTS);
        const slot = slotKey(&key_buf, slot_n);
        // In the namespace puts write the deleted slot's key in.
        const ns = slotNs(slot_n);
        const with_incr = r.uintLessThan(u8, 3) == 0;
        const counter = slotKey(&counter_buf, r.uintLessThan(u8, KV_SLOTS));
        const delete: kv_entries.BatchOp.Value = .{ .kind = .delete, .key = slot, .value = null, .ttl_ms = null, .delta = null, .condition = .always, .cas_version = null };
        const incr: kv_entries.BatchOp.Value = .{ .kind = .incr, .key = counter, .value = null, .ttl_ms = null, .delta = 1, .condition = .always, .cas_version = null };
        var ops: [MARKER_OPS + 2]kv_entries.BatchOp.Value = undefined;
        const asked = markerOps(ops[0..MARKER_OPS], marker, r);
        ops[asked] = delete;
        ops[asked + 1] = incr;
        var w: schema.Writer = .{ .buf = buf };
        if (kv_entries.encodeBatch(&w, ns.int(), ops[0 .. asked + @as(usize, if (with_incr) 2 else 1)])) |_| {
            return buf[0..w.written().len];
        } else |_| {}
        // The smallest payloads hold two or three ops: keep what names the
        // op, then a refusal for its condition if one was drawn, or else the
        // delete and perhaps an add.
        const can_refuse = asked == MARKER_OPS and markerOpRefuses(ops[2]);
        ops[1] = if (can_refuse) ops[2] else delete;
        ops[2] = incr;
        w = .{ .buf = buf };
        kv_entries.encodeBatch(&w, ns.int(), ops[0..if (!can_refuse and with_incr) 3 else 2]) catch return null;
        return buf[0..w.written().len];
    }

    /// A transaction as a client commits one: up to the built-in most ops,
    /// its size a pure function of the op, so whether a leader may propose it
    /// is the leader's own limit's to say. 60% stay within the default, since
    /// every restart replays each one; 40% go past it, 15% of them all past
    /// half the most. It opens by asking of the op's marker key (`markerOps`), so
    /// it names its op. One in eight also adds to a key puts write, which
    /// refuses the whole batch if a put's raw bytes are there.
    fn kvTxn(buf: []u8, op_id: u64, r: std.Random) ?[]u8 {
        const size = r.uintLessThan(u8, 100);
        const count: usize = if (size < 60)
            r.intRangeAtMost(usize, MARKER_OPS + 1, limits.DEFAULT_MAX_OPS_PER_TXN)
        else if (size < 85)
            r.intRangeAtMost(usize, limits.DEFAULT_MAX_OPS_PER_TXN + 1, limits.MAX_OPS_PER_TXN / 2)
        else
            r.intRangeAtMost(usize, limits.MAX_OPS_PER_TXN / 2 + 1, limits.MAX_OPS_PER_TXN);
        var marker_buf: [MARKER_PREFIX.len + 16]u8 = undefined;
        var key_bufs: [limits.MAX_OPS_PER_TXN][16]u8 = undefined;
        var ops: [limits.MAX_OPS_PER_TXN]kv_entries.BatchOp.Value = undefined;
        var value: [8]u8 = undefined;
        std.mem.writeInt(u64, &value, op_id, .little);
        const marker = std.fmt.bufPrint(&marker_buf, MARKER_PREFIX ++ "{x:0>16}", .{op_id}) catch unreachable;
        const asked = markerOps(ops[0..MARKER_OPS], marker, r);
        for (ops[asked .. count - 1], key_bufs[asked .. count - 1]) |*op, *key_buf| {
            const slot = r.uintLessThan(u16, TXN_KEYS);
            const key = std.fmt.bufPrint(key_buf, "t{x:0>3}", .{slot}) catch unreachable;
            op.* = switch (r.uintLessThan(u8, 3)) {
                0 => .{ .kind = .put, .key = key, .value = &value, .ttl_ms = if (r.uintLessThan(u8, 4) == 0) r.intRangeAtMost(u64, 1, 2000) else null, .delta = null, .condition = .always, .cas_version = null },
                1 => .{ .kind = .delete, .key = key, .value = null, .ttl_ms = null, .delta = null, .condition = .always, .cas_version = null },
                else => .{ .kind = .incr, .key = std.fmt.bufPrint(key_buf, TXN_COUNTER_PREFIX ++ "{x:0>2}", .{slot % TXN_COUNTERS}) catch unreachable, .value = null, .ttl_ms = null, .delta = 1, .condition = .always, .cas_version = null },
            };
        }
        if (r.uintLessThan(u8, 8) == 0 and count - 1 > asked) ops[asked + (count - 1 - asked) / 2] = .{ .kind = .incr, .key = slotKey(&key_bufs[0], r.uintLessThan(u8, KV_SLOTS)), .value = null, .ttl_ms = null, .delta = 1, .condition = .always, .cas_version = null };
        ops[count - 1] = .{ .kind = .incr, .key = TXN_APPLIED_KEY, .value = null, .ttl_ms = null, .delta = 1, .condition = .always, .cas_version = null };
        var w: schema.Writer = .{ .buf = buf };
        kv_entries.encodeBatch(&w, BATCH_NS.int(), ops[0..count]) catch return null;
        return buf[0..w.written().len];
    }

    /// Whether anything in a `kvTxn` batch can refuse it: only a condition its
    /// marker key can't meet, or an add to a key puts write. Every replica refuses alike, so the checksums can't tell a
    /// machine that refuses a batch for its size; this can, at any size.
    pub fn txnCanRefuse(payload: []const u8) bool {
        if (batchAnswer(payload)) |answer| if (answer == .refuses) return true;
        var diag: schema.Diagnostic = .{};
        const batch = kv_entries.Batch.decodeAll(payload, &diag) catch return true;
        var it = batch.ops.iterator();
        while (it.next() catch return true) |op| {
            if (op.kind == .incr and !std.mem.startsWith(u8, op.key, TXN_COUNTER_PREFIX)) return true;
        }
        return false;
    }

    /// Op `op_id`'s create. The leader chooses the id when it proposes the
    /// create, so the payload's hash is recorded then (`recordPayload`).
    fn createOf(buf: []u8, op_id: u64) Synthesized {
        var name_buf: [17]u8 = undefined;
        const out = namespace_entries.Create.encodeInto(buf, .{ .name = createName(&name_buf, op_id), .id = 0, .creator = .unnamed, .principal_id = null }) catch unreachable;
        return .{ .entry_type = .namespace_create, .payload = buf[0..out.len], .hash = std.hash.Wyhash.hash(0x5EED, out) };
    }

    /// Whether op `op_id` creates a namespace.
    pub fn isCreate(seed: u64, op_id: u64) bool {
        return std.hash.Wyhash.hash(seed ^ CREATE_SALT, std.mem.asBytes(&op_id)) % CREATE_EVERY == 0;
    }

    /// The namespace op `op_id` creates.
    pub fn createName(buf: *[17]u8, op_id: u64) []const u8 {
        return std.fmt.bufPrint(buf, "o{x:0>16}", .{op_id}) catch unreachable;
    }

    /// A JSON slot's key, as a single-key entry carries it: one only
    /// patches write.
    fn jsonKey(buf: *[16]u8, slot: u8) []const u8 {
        return std.fmt.bufPrint(buf, "{s}j{d}", .{ &NamespaceId.default.bytes(), slot }) catch unreachable;
    }

    /// A slot's key as a single-key entry carries it: every third slot in a
    /// namespace of its own.
    fn storedSlotKey(buf: *[16]u8, slot: u8) []const u8 {
        return std.fmt.bufPrint(buf, "{s}k{d:0>2}", .{ &slotNs(slot).bytes(), slot }) catch unreachable;
    }

    /// The namespace puts write a slot's key in.
    fn slotNs(slot: u8) NamespaceId {
        return if (slot % 3 == 0) OTHER_NS else .default;
    }

    /// A slot's key as a batch op carries it, in the batch's namespace.
    fn slotKey(buf: *[16]u8, slot: u8) []const u8 {
        return std.fmt.bufPrint(buf, "k{d:0>2}", .{slot}) catch unreachable;
    }

    /// Generate the next op. The payload points into the workload's
    /// scratch buffer — valid until the next `nextOp` or `expectedHash`
    /// call (both reuse `scratch`).
    pub fn nextOp(self: *Workload) !NewOp {
        return self.appendOp(synthesize(self.draws(), self.next_op_id, self.scratch));
    }

    /// The next op as a namespace create, whatever its id would draw: for
    /// a leader that has just won. A JSON set before it may name a delete
    /// this id would have drawn; that field just stays.
    pub fn nextCreate(self: *Workload) !NewOp {
        return self.appendOp(createOf(self.scratch, self.next_op_id));
    }

    fn appendOp(self: *Workload, gen: Synthesized) !NewOp {
        const id = self.next_op_id;
        self.next_op_id += 1;
        try self.ops.append(self.allocator, .{
            .id = id,
            .entry_type = gen.entry_type,
            .payload_len = @intCast(gen.payload.len),
            .payload_hash = gen.hash,
            .state = .pending,
            .proposer = 0,
            .term = 0,
            .index = 0,
        });
        return .{ .id = id, .entry_type = gen.entry_type, .payload = gen.payload };
    }

    /// An action op whose payload the leader made (`action_workload`): the
    /// oracle keeps its hash, as it can't recompute it.
    pub fn nextActionOp(self: *Workload, entry_type: EntryType, payload: []const u8) !u64 {
        const id = self.next_op_id;
        self.next_op_id += 1;
        try self.ops.append(self.allocator, .{
            .id = id,
            .entry_type = entry_type,
            .payload_len = @intCast(payload.len),
            .payload_hash = payloadHash(payload),
            .state = .pending,
            .proposer = 0,
            .term = 0,
            .index = 0,
            .made = true,
        });
        return id;
    }

    pub fn payloadHash(payload: []const u8) u64 {
        return std.hash.Wyhash.hash(0x5EED, payload);
    }

    /// Record where the accepting leader placed the op.
    pub fn recordProposal(self: *Workload, op_id: u64, proposer: u32, term: u64, index: u64) void {
        const op = &self.ops.items[op_id];
        op.proposer = proposer;
        op.term = term;
        op.index = index;
        if (op.made) self.action_slots.put(self.allocator, .{ term, index }, op_id) catch @panic("sim OOM");
    }

    fn isAction(entry_type: u8) bool {
        for ([_]EntryType{ .action_register, .action_delete, .action_invoke, .action_deliver, .action_settle, .action_release, .action_extend, .action_expire, .queue_enqueue, .queue_deliver, .queue_settle, .queue_release, .queue_extend, .queue_expire, .queue_purge, .queue_requeue, .queue_drop, .group_create, .group_delete, .group_deliver, .group_settle, .group_release, .group_extend, .group_expire, .group_clean, .group_steal, .group_requeue, .group_drop, .stream_trim, .stream_delete }) |t| {
            if (entry_type == @backingInt(t)) return true;
        }
        return false;
    }

    /// The op an applied entry is: an action op by where it was proposed,
    /// any other by its payload (`opIdFromPayload`). An action entry never
    /// proposed as an op at that (term, index), or one whose op was never
    /// acked, is still matched against what was proposed there; one with
    /// no op is checked by the log alone.
    pub fn opIdAt(self: *const Workload, term: u64, index: u64, entry_type: u8, payload: []const u8) ?u64 {
        if (self.action_slots.get(.{ term, index })) |id| return id;
        if (isAction(entry_type)) return null;
        return opIdFromPayload(entry_type, payload);
    }

    /// The payload proposed for an op whose leader wrote it.
    pub fn recordPayload(self: *Workload, op_id: u64, payload: []const u8) void {
        const op = &self.ops.items[op_id];
        op.payload_len = @intCast(payload.len);
        op.payload_hash = std.hash.Wyhash.hash(0x5EED, payload);
    }

    /// The leader refused the op: it was never proposed.
    pub fn markRefused(self: *Workload, op_id: u64) void {
        const op = &self.ops.items[op_id];
        std.debug.assert(op.state == .pending);
        op.state = .refused;
        self.refused_count += 1;
    }

    /// Ack: the proposing leader's commit_index reached the op's index
    /// while the entry there still carried the op's term. Idempotent.
    pub fn ack(self: *Workload, op_id: u64) void {
        const op = &self.ops.items[op_id];
        if (op.state == .pending) {
            op.state = .acked;
            self.acked_count += 1;
        }
    }

    /// Legal loss: a conflicting term overwrote the slot before commit.
    pub fn markLost(self: *Workload, op_id: u64) void {
        const op = &self.ops.items[op_id];
        if (op.state == .pending) {
            op.state = .lost;
            self.lost_count += 1;
        }
    }

    /// Recompute the expected payload hash for an op id.
    pub fn expectedHash(self: *Workload, op_id: u64) u64 {
        return synthesize(self.draws(), op_id, self.scratch).hash;
    }

    /// Recover an op id from a committed payload: a KV put's value, a KV
    /// delete's marker key, otherwise the first 8 bytes. Null for payloads
    /// no workload op has (e.g. raft_noop).
    pub fn opIdFromPayload(entry_type: u8, payload: []const u8) ?u64 {
        var diag: schema.Diagnostic = .{};
        // Channel entries are the groups' own, never a workload op.
        switch (entry_type) {
            @backingInt(EntryType.channel_probe), @backingInt(EntryType.channel_inbound), @backingInt(EntryType.channel_trim), @backingInt(EntryType.channel_unpark) => return null,
            else => {},
        }
        if (entry_type == @backingInt(EntryType.kv_put)) {
            const p = kv_entries.Put.decodeAll(payload, &diag) catch return null;
            if (p.value.len < 8) return null;
            return std.mem.readInt(u64, p.value[0..8], .little);
        }
        if (entry_type == @backingInt(EntryType.kv_json_patch)) {
            const p = kv_entries.JsonPatch.decodeAll(payload, &diag) catch return null;
            if (p.document) |doc| {
                if (!std.mem.startsWith(u8, doc, DOC_PREFIX)) return null;
                const digits = doc[DOC_PREFIX.len..];
                const end = std.mem.indexOfScalar(u8, digits, ',') orelse return null;
                return std.fmt.parseInt(u64, digits[0..end], 10) catch null;
            }
            if (!std.mem.startsWith(u8, p.path, DEL_PATH_PREFIX)) return null;
            return std.fmt.parseInt(u64, p.path[DEL_PATH_PREFIX.len..], 16) catch null;
        }
        if (entry_type == @backingInt(EntryType.namespace_create)) {
            const c = namespace_entries.Create.decodeAll(payload, &diag) catch return null;
            if (c.name.len != 17 or c.name[0] != 'o') return null;
            return std.fmt.parseInt(u64, c.name[1..], 16) catch null;
        }
        if (entry_type == @backingInt(EntryType.kv_batch)) {
            const b = kv_entries.Batch.decodeAll(payload, &diag) catch return null;
            var it = b.ops.iterator();
            while (it.next() catch return null) |op| {
                if (!std.mem.startsWith(u8, op.key, MARKER_PREFIX)) continue;
                return std.fmt.parseInt(u64, op.key[MARKER_PREFIX.len..], 16) catch null;
            }
            return null;
        }
        if (payload.len < 8) return null;
        return std.mem.readInt(u64, payload[0..8], .little);
    }
};

// ═══════════════════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════════════════

const testing = std.testing;

test "vopr workload: synthesis is deterministic and self-verifying" {
    var buf_a: [4096]u8 = undefined;
    var buf_b: [4096]u8 = undefined;
    for (0..50) |id| {
        const a = Workload.synthesize(.{ .seed = 99, .payload_min = 16, .payload_max = 2048, .creates = true }, id, &buf_a);
        const b = Workload.synthesize(.{ .seed = 99, .payload_min = 16, .payload_max = 2048, .creates = true }, id, &buf_b);
        try testing.expectEqual(a.hash, b.hash);
        try testing.expectEqual(a.entry_type, b.entry_type);
        try testing.expectEqualSlices(u8, a.payload, b.payload);
        try testing.expectEqual(@as(u64, id), Workload.opIdFromPayload(@backingInt(a.entry_type), a.payload).?);
    }
}

test "vopr workload: with limits on, batches reach the built-in most ops, within the payload limit, and name their op" {
    const d: Workload.Draws = .{ .seed = 7, .payload_min = 16, .payload_max = @import("scenario.zig").TXN_PAYLOAD_MAX, .large_batches = true };
    var buf: [MAX_PAYLOAD]u8 = undefined;
    var largest: u32 = 0;
    var past_half: u64 = 0;
    var batches: u64 = 0;
    for (0..4000) |id| {
        const gen = Workload.synthesize(d, id, &buf);
        try testing.expectEqual(@as(u64, id), Workload.opIdFromPayload(@backingInt(gen.entry_type), gen.payload).?);
        if (gen.entry_type != .kv_batch) {
            try testing.expect(gen.payload.len <= OTHER_OPS_PAYLOAD_MAX + 256);
            continue;
        }
        const ops = kv_entries.batchOpCount(gen.payload);
        var diag: schema.Diagnostic = .{};
        try testing.expectEqual(ops, (try kv_entries.Batch.decodeAll(gen.payload, &diag)).ops.count);
        batches += 1;
        largest = @max(largest, ops);
        if (ops > limits.MAX_OPS_PER_TXN / 2) past_half += 1;
    }
    try testing.expectEqual(@as(u32, limits.MAX_OPS_PER_TXN), largest);
    try testing.expect(batches > 500 and past_half * 10 > batches);
}

test "vopr workload: only a batch with a condition it can't meet or an add to a key puts write can be refused" {
    const d: Workload.Draws = .{ .seed = 7, .payload_min = 16, .payload_max = @import("scenario.zig").TXN_PAYLOAD_MAX, .large_batches = true };
    var buf: [MAX_PAYLOAD]u8 = undefined;
    var can: u64 = 0;
    var cannot: u64 = 0;
    for (0..4000) |id| {
        const gen = Workload.synthesize(d, id, &buf);
        if (gen.entry_type != .kv_batch) continue;
        if (Workload.txnCanRefuse(gen.payload)) can += 1 else cannot += 1;
    }
    // One in eight of each.
    try testing.expect(can > 0 and can * 2 < cannot);
}

test "vopr workload: different seeds produce different payloads" {
    var buf_a: [4096]u8 = undefined;
    var buf_b: [4096]u8 = undefined;
    const a = Workload.synthesize(.{ .seed = 1, .payload_min = 16, .payload_max = 2048 }, 0, &buf_a);
    const b = Workload.synthesize(.{ .seed = 2, .payload_min = 16, .payload_max = 2048 }, 0, &buf_b);
    try testing.expect(a.hash != b.hash);
}

test "vopr workload: payload length respects bounds" {
    var buf: [4096]u8 = undefined;
    for (0..200) |id| {
        const gen = Workload.synthesize(.{ .seed = 7, .payload_min = 16, .payload_max = 100 }, id, &buf);
        try testing.expect(gen.payload.len <= 100);
        // A KV delete is as long as its encoding.
        if (gen.entry_type != .kv_batch) try testing.expect(gen.payload.len >= 16);
    }
}

test "vopr workload: KV ops decode as their entries, with every kind in the mix" {
    var buf: [4096]u8 = undefined;
    var puts: usize = 0;
    var deletes: usize = 0;
    var patches: usize = 0;
    var diag: schema.Diagnostic = .{};
    for (0..400) |id| {
        const gen = Workload.synthesize(.{ .seed = 5, .payload_min = 16, .payload_max = 2048 }, id, &buf);
        switch (gen.entry_type) {
            .kv_put => {
                _ = try kv_entries.Put.decodeAll(gen.payload, &diag);
                puts += 1;
            },
            .kv_batch => {
                _ = try kv_entries.Batch.decodeAll(gen.payload, &diag);
                deletes += 1;
            },
            .kv_json_patch => {
                _ = try kv_entries.JsonPatch.decodeAll(gen.payload, &diag);
                patches += 1;
            },
            else => {},
        }
    }
    try testing.expect(puts > 40 and deletes > 40 and patches > 20);
}

test "vopr workload: one op in about sixteen creates a namespace, named by its op" {
    var buf: [4096]u8 = undefined;
    var creates: usize = 0;
    var diag: schema.Diagnostic = .{};
    for (0..1600) |id| {
        const gen = Workload.synthesize(.{ .seed = 5, .payload_min = 16, .payload_max = 2048, .creates = true }, id, &buf);
        var plain_buf: [4096]u8 = undefined;
        try testing.expect(Workload.synthesize(.{ .seed = 5, .payload_min = 16, .payload_max = 2048 }, id, &plain_buf).entry_type != .namespace_create);
        if (gen.entry_type != .namespace_create) continue;
        creates += 1;
        const c = try namespace_entries.Create.decodeAll(gen.payload, &diag);
        var name_buf: [17]u8 = undefined;
        try testing.expectEqualStrings(Workload.createName(&name_buf, id), c.name);
        try testing.expect(@import("../namespace/handler.zig").nameRefusal(c.name) == null);
    }
    try testing.expect(creates > 60 and creates < 140);
}

test "vopr workload: op lifecycle and idempotent transitions" {
    const scenario = Scenario.calm(7);
    var w = try Workload.init(testing.allocator, &scenario);
    defer w.deinit();

    const op = try w.nextOp();
    try testing.expectEqual(@as(u64, 0), op.id);
    w.recordProposal(op.id, 1, 1, 2);
    w.ack(op.id);
    try testing.expectEqual(OpState.acked, w.ops.items[0].state);
    try testing.expectEqual(@as(u64, 1), w.acked_count);
    // Idempotent: a second ack or a late markLost must not double-count
    // or demote.
    w.ack(op.id);
    w.markLost(op.id);
    try testing.expectEqual(OpState.acked, w.ops.items[0].state);
    try testing.expectEqual(@as(u64, 1), w.acked_count);
    try testing.expectEqual(@as(u64, 0), w.lost_count);

    const op2 = try w.nextOp();
    w.recordProposal(op2.id, 2, 3, 9);
    w.markLost(op2.id);
    try testing.expectEqual(OpState.lost, w.ops.items[1].state);
    try testing.expectEqual(@as(u64, 1), w.lost_count);
}

test "vopr workload: expectedHash matches generated op" {
    const scenario = Scenario.calm(11);
    var w = try Workload.init(testing.allocator, &scenario);
    defer w.deinit();
    const op = try w.nextOp();
    const recorded = w.ops.items[op.id].payload_hash;
    try testing.expectEqual(recorded, w.expectedHash(op.id));
}
