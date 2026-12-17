//! UAL Entry — Unified Append Log entry format
//!
//! Every mutation in Flo (KV put, stream append, queue enqueue, etc.)
//! is serialized as a UAL entry. The format has a fixed 40-byte header
//! followed by a variable-length payload.
//!
//! ## Header Layout (40 bytes)
//!
//! ```
//! magic:        u32  (0x0A10_E001)
//! version:      u8   (1)
//! entry_type:   u8   (EntryType enum)
//! flags:        u16  (compression, etc.)
//! term:         u64  (Raft term)
//! index:        u64  (Raft/UAL monotonic index, starts at 1)
//! timestamp_ns: u64  (wall clock nanoseconds)
//! payload_len:  u32  (bytes of payload following header)
//! crc32c:       u32  (CRC32C of header[0..36] + payload)
//! ```
//!
//! ## CRC Computation
//!
//! CRC32C (Castagnoli) covers the first 36 bytes of the header (everything
//! except the crc32c field itself) plus the entire payload. This allows
//! a single-pass streaming checksum.
//!
//! ## Payload
//!
//! KV entries declare their payloads in the entry table
//! (`protocol/kv_entries.zig`). The other key-value commands
//! (stream_append, ts_write, etc.) use a common "command payload"
//! layout:
//!
//! ```
//! namespace_id: u32
//! key_length:     u16
//! value_length:   u32
//! key:            [key_length]u8
//! value:          [value_length]u8
//! ```
//!
//! Raft control entries (noop, config) may have different payload formats.

const std = @import("std");
const NamespaceId = @import("../../namespace/table.zig").Id;
const checksum_mod = @import("../../util/checksum.zig");

// ═══════════════════════════════════════════════════════════════════════════════
// Constants
// ═══════════════════════════════════════════════════════════════════════════════

pub const ENTRY_MAGIC: u32 = 0x0A10_E001;
pub const ENTRY_VERSION: u8 = 1;
pub const HEADER_SIZE: usize = 40;
/// Bytes of header covered by CRC (everything except the crc32c field).
pub const CRC_HEADER_SIZE: usize = 36;

// ═══════════════════════════════════════════════════════════════════════════════
// EntryType
// ═══════════════════════════════════════════════════════════════════════════════

pub const EntryType = enum(u8) {
    // ── KV ──
    kv_put = 0x01,
    kv_delete = 0x02,
    kv_batch = 0x03,
    kv_incr = 0x04,
    kv_expire = 0x05,
    kv_json_patch = 0x06,
    kv_reap = 0x07,

    // ── Stream ──
    stream_append = 0x10,
    stream_trim = 0x11,
    stream_delete = 0x12,
    /// A stream created or altered: its partition count and retention.
    stream_config = 0x13,
    /// The retention duty's: remove a bounded batch of a stream's appends
    /// at or below its floor, a live stream's or a deleted one's.
    stream_clean = 0x14,
    /// The retention duty's: drop a deleted stream's tombstone once it holds
    /// no appends and no group counts it.
    stream_forget = 0x15,
    /// A run's history, sent to its own group on the history lane and kept
    /// by the stream machine (`protocol/history_entries.zig`).
    history_chunk = 0x16,
    history_index = 0x17,
    history_drop = 0x18,

    // ── Queue ──
    queue_enqueue = 0x20,
    queue_deliver = 0x21,
    queue_settle = 0x22,
    queue_release = 0x23,
    queue_extend = 0x24,
    queue_expire = 0x25,
    queue_purge = 0x26,
    queue_requeue = 0x27,
    queue_drop = 0x28,

    // ── TimeSeries ──
    ts_write = 0x30,
    ts_write_batch = 0x31,
    ts_delete = 0x32,
    ts_retention = 0x33,

    // ── Consumer Groups ──
    // 0x40 and 0x42 were a group's cursor and delete, before groups'
    // deliveries were logged; retired. 0x41 is never written.
    cg_create = 0x41,
    group_create = 0x43,
    group_delete = 0x44,
    group_deliver = 0x45,
    group_settle = 0x46,
    group_release = 0x47,
    group_extend = 0x48,
    group_expire = 0x49,
    group_clean = 0x4A,
    group_steal = 0x4B,
    group_requeue = 0x4C,
    group_drop = 0x4D,

    // ── Raft Control ──
    raft_config = 0xF0,
    raft_noop = 0xF1,
    raft_snapshot = 0xF2,
    /// A repair: the entry a shard halted at applies nothing, on every
    /// replica, and the shard goes on past it.
    repair_skip = 0xF3,

    // ── Workflow ──
    workflow_create = 0x50,
    workflow_start = 0x51,
    workflow_complete = 0x52,
    /// A workflow disabled or enabled: `[enabled:u8]` for "namespace:name".
    workflow_enabled = 0x53,
    /// A step a run's leader took (`runs_machine.Step`), keyed by the run.
    workflow_step = 0x57,
    /// A client's signal to a run (`runs_machine.Signal`), keyed by the run.
    workflow_signal = 0x58,
    /// A child workflow's start, a message from its parent's call; and a
    /// child its shard couldn't start.
    child_start = 0x55,
    child_refuse = 0x56,
    /// An ended run deleted, its history with it: keyed by the run, its
    /// incarnation in the value (`runs_machine.Delete`).
    workflow_run_delete = 0x54,
    /// A workflow's or an action's ended runs deleted, oldest first, with
    /// their histories (`action_entries.RunsDelete`).
    workflow_runs_delete = 0x59,
    action_runs_delete = 0x5A,

    // ── Namespace ──
    namespace_create = 0x60,
    // 0x61 and 0x62 were a namespace delete and settings, never written;
    // 0x63 was another shard's bind of a name to its id. Retired.
    /// A namespace's settings changed on shard 0: its run-history quota.
    namespace_alter = 0x64,

    // ── Actions ──
    action_register = 0x70,
    action_delete = 0x71,
    action_invoke = 0x72,
    // 0x73 was a run update, before deliveries were logged; retired.
    action_deliver = 0x74,
    action_settle = 0x75,
    action_release = 0x76,
    action_extend = 0x77,
    action_expire = 0x78,
    /// An ended action run deleted, its history with it.
    action_run_delete = 0x79,
    /// A workflow step's call asked for again and dropped, on the workflow's
    /// shard; and the two messages that answer it. The call itself is
    /// recorded by the `workflow_step` that makes it.
    step_call_retry = 0x7A,
    step_call_clear = 0x7B,
    call_reply = 0x7C,
    call_done = 0x7D,
    /// A task its await couldn't give, logged where the await was and sent
    /// to its run's shard, which ends the lease once the message commits.
    action_abandon_send = 0x7E,
    action_abandon = 0x7F,

    // ── Processing ──
    processing_submit = 0x80,
    processing_stop = 0x81,
    processing_cancel = 0x82,
    processing_remove = 0x86,
    processing_sink_batch = 0x87,

    // ── Cluster settings (the memory-budget policy and per-node RAM) ──
    settings_pool_share = 0x90,
    settings_node_mem = 0x91,
    settings_node_del = 0x92,
    settings_budget_clean = 0x93,
    settings_budget_bind = 0x94,
    /// The run-history quota parts a shard holds, bound by its own leader
    /// from what shard 0 published.
    settings_quota_bind = 0x95,

    // ── Access (principals, keys and grants, on shard 0) ──
    access_principal_create = 0xB0,
    access_key_create = 0xB1,
    access_key_revoke = 0xB2,
    access_key_delete = 0xB3,
    access_grant = 0xB4,
    access_ungrant = 0xB5,
    access_principal_enable = 0xB6,
    access_principal_delete = 0xB7,
    access_auth_init = 0xB8,

    // ── Channels (messages between groups) ──
    channel_inbound = 0xA0,
    channel_trim = 0xA1,
    channel_probe = 0xA2,
    channel_unpark = 0xA3,

    /// Returns true if this type carries a key-value command payload. KV
    /// entries don't: their payloads are schemas (`protocol/kv_entries.zig`).
    pub fn hasKeyValue(self: EntryType) bool {
        return switch (self) {
            .kv_put, .kv_delete, .kv_batch, .kv_incr, .kv_expire, .kv_json_patch, .kv_reap => false,
            .namespace_create, .namespace_alter => false,
            .access_principal_create, .access_key_create, .access_key_revoke, .access_key_delete, .access_grant, .access_ungrant, .access_principal_enable, .access_principal_delete, .access_auth_init => false,
            .action_register, .action_delete, .action_invoke, .action_deliver, .action_settle, .action_release, .action_extend, .action_expire, .action_run_delete, .action_runs_delete => false,
            .step_call_retry, .step_call_clear, .call_reply, .call_done, .action_abandon_send, .action_abandon => false,
            .child_start, .child_refuse, .workflow_runs_delete => false,
            .stream_append, .stream_trim, .stream_delete, .stream_config, .stream_clean, .stream_forget => true,
            // A run's history's payloads are schemas (`protocol/history_entries.zig`).
            .history_chunk, .history_index, .history_drop => false,
            .queue_enqueue, .queue_deliver, .queue_settle, .queue_release, .queue_extend, .queue_expire, .queue_purge, .queue_requeue, .queue_drop => false,
            .group_create, .group_delete, .group_deliver, .group_settle, .group_release, .group_extend, .group_expire, .group_clean, .group_steal, .group_requeue, .group_drop => false,
            .ts_write, .ts_write_batch, .ts_delete, .ts_retention => true,
            .cg_create => true,
            .workflow_create, .workflow_start, .workflow_complete, .workflow_enabled, .workflow_step, .workflow_signal, .workflow_run_delete => true,
            .processing_submit, .processing_stop, .processing_cancel, .processing_remove => true,
            // A sink batch's payload is a schema (`protocol/processing_entries.zig`).
            .processing_sink_batch => false,
            // Cluster-settings entries touch no namespace projection; they are node-level state on shard 0.
            .settings_pool_share, .settings_node_mem, .settings_node_del, .settings_budget_clean, .settings_budget_bind, .settings_quota_bind => false,
            // A message's own target says what it touches, at its apply.
            .channel_inbound, .channel_trim, .channel_probe, .channel_unpark => false,
            .raft_config, .raft_noop, .raft_snapshot, .repair_skip => false,
        };
    }
};

// ═══════════════════════════════════════════════════════════════════════════════
// Flags
// ═══════════════════════════════════════════════════════════════════════════════

pub const Flags = struct {
    pub const NONE: u16 = 0;
    pub const COMPRESSED_LZ4: u16 = 1 << 0;
    pub const COMPRESSED_ZSTD: u16 = 1 << 1;
    pub const HAS_TTL: u16 = 1 << 2;
    pub const TOMBSTONE: u16 = 1 << 3;
    /// A stream delete given `--force`: it drops the stream whatever it holds.
    pub const FORCE: u16 = 1 << 4;
    /// A processing pipeline's sink write, sent as a channel message. One
    /// its target is full for is parked, not lost; one its target refuses
    /// for good is counted by its receiver.
    pub const SINK: u16 = 1 << 5;
    /// A workflow create whose trigger names its workflow's own namespace,
    /// as the leader that proposed it read the request: every replica reads
    /// the trigger's stream as the workflow's own, whether or not its
    /// namespace table has the name yet.
    pub const OWN_NAMESPACE: u16 = 1 << 6;
    /// A run's history, sent as a channel message to its own group: it
    /// rides the channels' history lane, never behind a sink's message.
    pub const HISTORY: u16 = 1 << 7;
};

// ═══════════════════════════════════════════════════════════════════════════════
// Entry Header (extern for exact memory layout)
// ═══════════════════════════════════════════════════════════════════════════════

pub const Header = extern struct {
    magic: u32 align(1),
    version: u8 align(1),
    entry_type: u8 align(1),
    flags: u16 align(1),
    term: u64 align(1),
    index: u64 align(1),
    timestamp_ns: u64 align(1),
    payload_len: u32 align(1),
    crc32c: u32 align(1),

    comptime {
        if (@sizeOf(Header) != HEADER_SIZE) {
            @compileError("Header must be exactly 40 bytes");
        }
    }

    /// Get a byte view of the header.
    pub fn asBytes(self: *const Header) *const [HEADER_SIZE]u8 {
        return @ptrCast(self);
    }

    /// Get a mutable byte view of the header.
    pub fn asBytesMut(self: *Header) *[HEADER_SIZE]u8 {
        return @ptrCast(self);
    }
};

// ═══════════════════════════════════════════════════════════════════════════════
// Command Payload Layout
// ═══════════════════════════════════════════════════════════════════════════════

/// Common payload prefix for key-value command entries.
/// Fixed 10-byte prefix: namespace_id(4) + key_length(2) + value_length(4)
pub const COMMAND_PREFIX_SIZE: usize = @import("../../protocol/limits.zig").COMMAND_PREFIX_SIZE;

pub const CommandPayload = struct {
    /// The namespace the command is in; never 0 for a tenant's.
    namespace_id: NamespaceId,
    key_length: u16,
    value_length: u32,
    key: []const u8,
    value: []const u8,

    /// Total serialized size of this payload.
    pub fn serializedSize(self: *const CommandPayload) usize {
        return COMMAND_PREFIX_SIZE + self.key.len + self.value.len;
    }

    /// Serialize into a buffer. Returns the number of bytes written.
    pub fn serialize(self: *const CommandPayload, buf: []u8) ?usize {
        const total = self.serializedSize();
        if (buf.len < total) return null;

        std.mem.writeInt(u32, buf[0..4], self.namespace_id.int(), .little);
        std.mem.writeInt(u16, buf[4..6], self.key_length, .little);
        std.mem.writeInt(u32, buf[6..10], self.value_length, .little);

        if (self.key.len > 0) {
            @memcpy(buf[COMMAND_PREFIX_SIZE .. COMMAND_PREFIX_SIZE + self.key.len], self.key);
        }
        const value_start = COMMAND_PREFIX_SIZE + self.key.len;
        if (self.value.len > 0) {
            @memcpy(buf[value_start .. value_start + self.value.len], self.value);
        }

        return total;
    }

    /// Deserialize from a byte slice.
    pub fn deserialize(data: []const u8) ?CommandPayload {
        if (data.len < COMMAND_PREFIX_SIZE) return null;

        const ns_id: NamespaceId = .of(std.mem.readInt(u32, data[0..4], .little));
        // usize: `COMMAND_PREFIX_SIZE + key_len` overflows u16 for keys near the limit.
        const key_len: usize = std.mem.readInt(u16, data[4..6], .little);
        const val_len: usize = std.mem.readInt(u32, data[6..10], .little);

        const total: usize = COMMAND_PREFIX_SIZE + key_len + val_len;
        if (data.len < total) return null;

        return .{
            .namespace_id = ns_id,
            .key_length = @intCast(key_len),
            .value_length = @intCast(val_len),
            .key = data[COMMAND_PREFIX_SIZE .. COMMAND_PREFIX_SIZE + key_len],
            .value = data[COMMAND_PREFIX_SIZE + key_len .. COMMAND_PREFIX_SIZE + key_len + val_len],
        };
    }
};

// ═══════════════════════════════════════════════════════════════════════════════
// Entry (deserialized view)
// ═══════════════════════════════════════════════════════════════════════════════

pub const Entry = struct {
    header: Header,
    payload: []const u8,

    /// Total serialized size (header + payload).
    pub fn totalSize(self: *const Entry) usize {
        return HEADER_SIZE + self.payload.len;
    }

    /// Compute the CRC32C over header[0..36] + payload.
    pub fn computeCrc(self: *const Entry) u32 {
        var stream = checksum_mod.ChecksumStream.init();
        // Feed first 36 bytes of header (excluding the crc32c field)
        const hdr_bytes = self.header.asBytes();
        stream.add(hdr_bytes[0..CRC_HEADER_SIZE]);
        // Feed payload
        if (self.payload.len > 0) {
            stream.add(self.payload);
        }
        return stream.checksum();
    }

    /// Validate the entry: check magic, version, type, CRC, lengths. Every
    /// later `@enumFromInt` of the type relies on the type check.
    pub fn validate(self: *const Entry) error{ InvalidMagic, InvalidVersion, InvalidType, InvalidCrc, InvalidLength }!void {
        if (self.header.magic != ENTRY_MAGIC) return error.InvalidMagic;
        if (self.header.version != ENTRY_VERSION) return error.InvalidVersion;
        if (std.enums.fromInt(EntryType, self.header.entry_type) == null) return error.InvalidType;
        if (self.header.payload_len != @as(u32, @intCast(self.payload.len))) return error.InvalidLength;

        const expected_crc = self.computeCrc();
        if (self.header.crc32c != expected_crc) return error.InvalidCrc;
    }

    /// Parse the payload as a command (key-value) payload.
    pub fn commandPayload(self: *const Entry) ?CommandPayload {
        const et = std.enums.fromInt(EntryType, self.header.entry_type) orelse return null;
        if (!et.hasKeyValue()) return null;
        return CommandPayload.deserialize(self.payload);
    }

    /// Serialize the complete entry (header + payload) into a buffer.
    /// Returns the number of bytes written, or null if buffer too small.
    pub fn serialize(self: *const Entry, buf: []u8) ?usize {
        const total = self.totalSize();
        if (buf.len < total) return null;

        const hdr_bytes = self.header.asBytes();
        @memcpy(buf[0..HEADER_SIZE], hdr_bytes);
        if (self.payload.len > 0) {
            @memcpy(buf[HEADER_SIZE .. HEADER_SIZE + self.payload.len], self.payload);
        }
        return total;
    }

    /// Deserialize an entry from a byte buffer. The returned entry borrows
    /// from the buffer (zero-copy for payload).
    pub fn deserialize(data: []const u8) ?Entry {
        if (data.len < HEADER_SIZE) return null;

        const hdr: *const Header = @ptrCast(@alignCast(data[0..HEADER_SIZE]));
        const payload_len: usize = hdr.payload_len;

        if (data.len < HEADER_SIZE + payload_len) return null;

        return .{
            .header = hdr.*,
            .payload = data[HEADER_SIZE .. HEADER_SIZE + payload_len],
        };
    }
};

// ═══════════════════════════════════════════════════════════════════════════════
// Builder — convenient entry construction
// ═══════════════════════════════════════════════════════════════════════════════

/// Build a UAL entry with correct magic, version, payload length, and CRC.
pub fn buildEntry(
    entry_type: EntryType,
    flags: u16,
    term: u64,
    index: u64,
    timestamp_ns: u64,
    payload: []const u8,
) Entry {
    var entry = Entry{
        .header = .{
            .magic = ENTRY_MAGIC,
            .version = ENTRY_VERSION,
            .entry_type = @backingInt(entry_type),
            .flags = flags,
            .term = term,
            .index = index,
            .timestamp_ns = timestamp_ns,
            .payload_len = @intCast(payload.len),
            .crc32c = 0, // will be computed below
        },
        .payload = payload,
    };
    entry.header.crc32c = entry.computeCrc();
    return entry;
}

/// Build a key-value command entry. The caller must provide a scratch buffer
/// for the serialized payload (CommandPayload prefix + key + value).
pub fn buildCommandEntry(
    entry_type: EntryType,
    flags: u16,
    term: u64,
    index: u64,
    timestamp_ns: u64,
    namespace_id: NamespaceId,
    key: []const u8,
    value: []const u8,
    payload_buf: []u8,
) ?Entry {
    const cmd = CommandPayload{
        .namespace_id = namespace_id,
        .key_length = @intCast(key.len),
        .value_length = @intCast(value.len),
        .key = key,
        .value = value,
    };
    const written = cmd.serialize(payload_buf) orelse return null;
    return buildEntry(entry_type, flags, term, index, timestamp_ns, payload_buf[0..written]);
}

// ═══════════════════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════════════════

test "entry: header size is 40 bytes" {
    try std.testing.expectEqual(@as(usize, 40), @sizeOf(Header));
}

test "entry: buildEntry sets magic, version, CRC" {
    const payload = "hello, world";
    const entry = buildEntry(.kv_put, Flags.NONE, 1, 42, 1234567890, payload);

    try std.testing.expectEqual(ENTRY_MAGIC, entry.header.magic);
    try std.testing.expectEqual(ENTRY_VERSION, entry.header.version);
    try std.testing.expectEqual(@as(u8, 0x01), entry.header.entry_type);
    try std.testing.expectEqual(@as(u64, 1), entry.header.term);
    try std.testing.expectEqual(@as(u64, 42), entry.header.index);
    try std.testing.expectEqual(@as(u32, 12), entry.header.payload_len);
    try std.testing.expect(entry.header.crc32c != 0);
}

test "entry: validate accepts correct entry" {
    const payload = "test payload";
    const entry = buildEntry(.kv_put, Flags.NONE, 1, 1, 999, payload);
    try entry.validate();
}

test "entry: validate rejects bad magic" {
    const payload = "test";
    var entry = buildEntry(.kv_put, Flags.NONE, 1, 1, 0, payload);
    entry.header.magic = 0xDEADDEAD;
    try std.testing.expectError(error.InvalidMagic, entry.validate());
}

test "entry: validate rejects bad CRC" {
    const payload = "test";
    var entry = buildEntry(.kv_put, Flags.NONE, 1, 1, 0, payload);
    entry.header.crc32c ^= 0xFF; // corrupt CRC
    try std.testing.expectError(error.InvalidCrc, entry.validate());
}

test "entry: validate rejects bad version" {
    const payload = "test";
    var entry = buildEntry(.kv_put, Flags.NONE, 1, 1, 0, payload);
    entry.header.version = 99;
    // CRC will also be wrong, but version is checked first
    try std.testing.expectError(error.InvalidVersion, entry.validate());
}

test "entry: serialize and deserialize roundtrip" {
    const payload = "roundtrip data";
    const original = buildEntry(.stream_append, Flags.HAS_TTL, 3, 100, 5555, payload);

    var buf: [256]u8 = undefined;
    const written = original.serialize(&buf);
    try std.testing.expect(written != null);
    try std.testing.expectEqual(@as(usize, HEADER_SIZE + 14), written.?);

    const recovered = Entry.deserialize(buf[0..written.?]);
    try std.testing.expect(recovered != null);

    const e = recovered.?;
    try std.testing.expectEqual(ENTRY_MAGIC, e.header.magic);
    try std.testing.expectEqual(@as(u8, 0x10), e.header.entry_type); // stream_append
    try std.testing.expectEqual(@as(u64, 3), e.header.term);
    try std.testing.expectEqual(@as(u64, 100), e.header.index);
    try std.testing.expectEqualStrings("roundtrip data", e.payload);
    try e.validate();
}

test "entry: CommandPayload serialize/deserialize" {
    const cmd = CommandPayload{
        .namespace_id = .of(0xABCD_1234),
        .key_length = 5,
        .value_length = 3,
        .key = "hello",
        .value = "bye",
    };

    var buf: [128]u8 = undefined;
    const written = cmd.serialize(&buf);
    try std.testing.expect(written != null);
    try std.testing.expectEqual(@as(usize, COMMAND_PREFIX_SIZE + 5 + 3), written.?);

    const parsed = CommandPayload.deserialize(buf[0..written.?]);
    try std.testing.expect(parsed != null);

    const p = parsed.?;
    try std.testing.expectEqual(NamespaceId.of(0xABCD_1234), p.namespace_id);
    try std.testing.expectEqual(@as(u16, 5), p.key_length);
    try std.testing.expectEqual(@as(u32, 3), p.value_length);
    try std.testing.expectEqualStrings("hello", p.key);
    try std.testing.expectEqualStrings("bye", p.value);
}

test "entry: buildCommandEntry end-to-end" {
    var payload_buf: [256]u8 = undefined;

    const entry = buildCommandEntry(
        .stream_append,
        Flags.NONE,
        2,
        50,
        9999,
        .of(0x12345678),
        "mykey",
        "myvalue",
        &payload_buf,
    );
    try std.testing.expect(entry != null);

    const e = entry.?;
    try e.validate();

    // Extract command payload
    const cmd = e.commandPayload();
    try std.testing.expect(cmd != null);
    try std.testing.expectEqual(NamespaceId.of(0x12345678), cmd.?.namespace_id);
    try std.testing.expectEqualStrings("mykey", cmd.?.key);
    try std.testing.expectEqualStrings("myvalue", cmd.?.value);
}

test "entry: empty payload (raft_noop)" {
    const entry = buildEntry(.raft_noop, Flags.NONE, 5, 1, 0, &[_]u8{});
    try entry.validate();
    try std.testing.expectEqual(@as(u32, 0), entry.header.payload_len);

    // Should not parse as command
    try std.testing.expectEqual(@as(?CommandPayload, null), entry.commandPayload());
}

test "entry: EntryType hasKeyValue" {
    try std.testing.expect(!EntryType.kv_put.hasKeyValue());
    try std.testing.expect(!EntryType.kv_batch.hasKeyValue());
    try std.testing.expect(EntryType.stream_append.hasKeyValue());
    try std.testing.expect(!EntryType.queue_enqueue.hasKeyValue());
    try std.testing.expect(EntryType.ts_write.hasKeyValue());
    try std.testing.expect(!EntryType.raft_noop.hasKeyValue());
    try std.testing.expect(!EntryType.raft_config.hasKeyValue());
}

test "entry: deserialize rejects truncated data" {
    // Too short for header
    try std.testing.expectEqual(@as(?Entry, null), Entry.deserialize("short"));

    // Header OK but payload truncated
    const payload = "test data";
    const entry = buildEntry(.kv_put, Flags.NONE, 1, 1, 0, payload);
    var buf: [256]u8 = undefined;
    const written = entry.serialize(&buf).?;
    // Truncate the last byte of payload
    try std.testing.expectEqual(@as(?Entry, null), Entry.deserialize(buf[0 .. written - 1]));
}

test "entry: CRC changes when payload changes" {
    const entry1 = buildEntry(.kv_put, Flags.NONE, 1, 1, 0, "payload_a");
    const entry2 = buildEntry(.kv_put, Flags.NONE, 1, 1, 0, "payload_b");
    try std.testing.expect(entry1.header.crc32c != entry2.header.crc32c);
}

test "entry: CRC changes when header fields change" {
    const payload = "same payload";
    const entry1 = buildEntry(.kv_put, Flags.NONE, 1, 1, 0, payload);
    const entry2 = buildEntry(.kv_put, Flags.NONE, 2, 1, 0, payload); // different term
    try std.testing.expect(entry1.header.crc32c != entry2.header.crc32c);
}

test "entry: a command payload whose lengths overrun the data is refused" {
    // key_len 0xFFFF on a short buffer.
    try std.testing.expect(CommandPayload.deserialize(&[_]u8{ 0, 0, 0, 0, 0xff, 0xff, 0, 0, 0, 0, 'k' }) == null);
    // value_len 0xFFFFFFFF.
    try std.testing.expect(CommandPayload.deserialize(&[_]u8{ 0, 0, 0, 0, 1, 0, 0xff, 0xff, 0xff, 0xff, 'k' }) == null);
}

test "entry: a command payload with a key near the u16 limit decodes" {
    const key_len: usize = 65530;
    const data = try std.testing.allocator.alloc(u8, COMMAND_PREFIX_SIZE + key_len + 1);
    defer std.testing.allocator.free(data);
    @memset(data, 'k');
    std.mem.writeInt(u32, data[0..4], 0, .little);
    std.mem.writeInt(u16, data[4..6], @intCast(key_len), .little);
    std.mem.writeInt(u32, data[6..10], 1, .little);
    const cmd = CommandPayload.deserialize(data).?;
    try std.testing.expectEqual(key_len, cmd.key.len);
    try std.testing.expectEqual(@as(usize, 1), cmd.value.len);
}

test "entry: an unknown entry type has no command payload" {
    var buf: [64]u8 = undefined;
    var e = buildCommandEntry(.stream_append, Flags.NONE, 1, 1, 0, .default, "k", "v", &buf).?;
    try std.testing.expect(e.commandPayload() != null);
    e.header.entry_type = 0xfe;
    try std.testing.expect(e.commandPayload() == null);
}

test "entry: validate refuses an unknown entry type" {
    var e = buildEntry(.kv_put, Flags.NONE, 1, 1, 0, "v");
    e.header.entry_type = 0xfe;
    e.header.crc32c = e.computeCrc();
    try std.testing.expectError(error.InvalidType, e.validate());
}
