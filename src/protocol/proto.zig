const std = @import("std");
const NamespaceId = @import("../namespace/table.zig").Id;
const stdx = @import("stdx");
const Allocator = std.mem.Allocator;
const reason_mod = @import("reason.zig");
const checksum = @import("../util/checksum.zig");
pub const Refusal = reason_mod.Refusal;
pub const Reason = reason_mod.Reason;
pub const TRUNCATED_MARKER = reason_mod.TRUNCATED_MARKER;
pub const Ran = reason_mod.Ran;

/// Flo Protocol
/// Binary wire protocol: a 32-byte header carrying the protocol version and
/// the op table's hash, CRC32C over header and payload.
///
/// Protocol magic number: "FLO\0" (0x004F4C46 in little-endian)
/// Null-terminated string representation for clean identification
pub const MAGIC: u32 = 0x004F4C46;

/// The frame layout's version. Its byte's offset never moves, so a client
/// from any version can read a refusal answered in its own version byte.
/// 3: the header checksum is CRC32C, not IEEE CRC32.
/// 4: a request may end with the client's key.
pub const VERSION: u8 = 0x04;

/// Request flag: the payload's last `key_text.LEN` bytes are the client's
/// key, as text. Last, because the acceptor picks a shard from the first
/// bytes, where the namespace and key are. One is enough per connection.
pub const REQUEST_HAS_KEY: u8 = 0x01;

/// The hash of the op and entry tables this build serves. Every request and
/// answer header carries it; a server refuses a request carrying another.
pub const TABLE_HASH: u64 = table.HASH;

const table = @import("table.zig");
const key_text = @import("../access/key_text.zig");

/// Most records one stream append may carry; the server refuses more.
pub const MAX_STREAM_BATCH_RECORDS: u32 = 1000;

/// Most records one stream read returns. A read returns whole appends, so
/// it holds at least one: this is never below MAX_STREAM_BATCH_RECORDS.
pub const MAX_STREAM_READ_RECORDS: u32 = 1000;

/// Most data one answer frame carries.
pub const MAX_ANSWER_BYTES: usize = 256 * 1024;

/// The largest request frame, header included, that a server reads.
pub const MAX_REQUEST_BYTES: usize = 256 * 1024;

comptime {
    std.debug.assert(MAX_STREAM_BATCH_RECORDS <= MAX_STREAM_READ_RECORDS);
}

/// Maximum number of opcodes supported by the dispatch table.
/// Layout: Infra(0x0__) + Data(0x1__–0x2__) + Compute(0x3__)
pub const MAX_OPCODES: u16 = 1024;

/// Operation codes — three-layer layout:
///   Infra  (0x000–0x0FF): System, Namespace, Cluster
///   Data   (0x100–0x2FF): KV, Streams, Queues, TS, Vectors
///   Compute(0x300–0x3FF): Actions, Workers, Workflows, Processing, Emit
pub const OpCode = enum(u16) {

    // =========================================================================
    // INFRASTRUCTURE — Page 0x0__ (256 slots)
    // =========================================================================

    // ── System (0x000 – 0x00F) ───────────────────────────────────────────────
    ping = 0x000,
    /// A shard asking another for its page of a list or scan.
    system_walk_page = 0x001,
    /// A shard asking another whether it holds a workflow run, by an id the
    /// client chose, which names no shard.
    system_holds_run = 0x003,
    /// A shard asking another for its page of a workflow's runs.
    system_runs_page = 0x002,
    /// A shard asking another for a namespace's quota part and usage there.
    system_history_quota = 0x004,
    /// A client's key with nothing to ask yet: says whether it works.
    system_auth = 0x005,

    // ── Namespace (0x010 – 0x02F) ────────────────────────────────────────────
    namespace_create = 0x010,
    namespace_delete = 0x011,
    namespace_list = 0x012,
    namespace_info = 0x013,
    /// A namespace's settings set: its run-history quota. (0x014 was a
    /// settings op no release supported; 0x015 stays retired.)
    namespace_alter = 0x014,
    /// A shard asking shard 0 for a namespace's id, creating it if new.
    namespace_ensure = 0x016,
    namespace_published = 0x017,

    // ── Cluster (0x030 – 0x04F) ──────────────────────────────────────────────
    cluster_status = 0x030,
    cluster_members = 0x031,
    /// `[id:u32]`: make a caught-up replica a voter.
    cluster_promote = 0x032,
    /// `[id:u32][yes:u8]`: remove a member; `yes` accepts a change that
    /// leaves an even number of voters, or two.
    cluster_remove = 0x033,
    /// `[index:u64][yes:u8][reason]`: skip the entry the group halted at
    /// (`cluster_wire.RepairSkip`). Served only on a node's admin socket.
    cluster_repair_skip = 0x034,

    // ── Auth: principals, keys, grants (0x050 – 0x06F) ──────────────────────
    auth_principal_create = 0x050,
    auth_principal_disable = 0x051,
    auth_principal_enable = 0x052,
    auth_principal_delete = 0x053,
    auth_key_create = 0x054,
    auth_key_revoke = 0x055,
    auth_key_delete = 0x056,
    auth_grant = 0x057,
    auth_ungrant = 0x058,
    auth_list = 0x059,
    auth_would_deny = 0x05A,
    auth_deny_key = 0x05B,

    // 0x070–0x0FF: infra reserve (rate-limit, telemetry, audit)

    // =========================================================================
    // DATA — Pages 0x1__ + 0x2__ (512 slots)
    // =========================================================================

    // ── KV + Transactions + Snapshots (0x100 – 0x12F) ───────────────────────
    kv_put = 0x100,
    kv_get = 0x101,
    kv_mget = 0x102,
    kv_delete = 0x103,
    kv_scan = 0x104,
    kv_history = 0x105,
    // ── KV Extended (atomic counters, JSON ops) ─────────────────────────
    kv_incr = 0x10B,
    kv_json_get = 0x10C,
    kv_json_set = 0x10D,
    kv_json_del = 0x10E,
    // ── KV Per-Shard Transactions ───────────────────────────────────────
    // Pinned at BEGIN to the shard the request's key routes to; the id names
    // that shard. COMMIT emits one batched UAL entry (EntryType.kv_batch);
    // ROLLBACK discards the in-memory write set.
    kv_begin_txn = 0x110,
    kv_commit_txn = 0x111,
    kv_rollback_txn = 0x112,
    // ── KV Extended (TTL, exists) ───────────────────────────────────────
    kv_expire = 0x113,
    kv_exists = 0x115,

    // ── Streams (0x130 – 0x14F) ──────────────────────────────────────────────
    stream_append = 0x130,
    stream_read = 0x131,
    stream_trim = 0x132,
    stream_info = 0x133,
    stream_list = 0x13B,
    stream_create = 0x13D,
    stream_alter = 0x13F,
    stream_delete = 0x140,

    // ── Stream Consumer Groups (0x150 – 0x16F) ──────────────────────────────
    stream_group_create = 0x150,
    /// Removed: refused, naming what replaces it.
    stream_group_join = 0x151,
    stream_group_leave = 0x152,
    stream_group_read = 0x153,
    stream_group_ack = 0x154,
    stream_group_claim = 0x155,
    stream_group_pending = 0x156,
    stream_group_configure_sweeper = 0x157,
    stream_group_nack = 0x159,
    stream_group_touch = 0x15A,
    stream_group_info = 0x15B,
    stream_group_delete = 0x15C,
    stream_group_list = 0x15D,
    stream_group_members = 0x15E,
    stream_group_steal = 0x15F,
    stream_group_dlq_list = 0x160,
    stream_group_dlq_requeue = 0x161,
    stream_group_dlq_delete = 0x162,

    // ── Queues (0x170 – 0x19F) ───────────────────────────────────────────────
    queue_enqueue = 0x170,
    // 0x171, 0x172 and 0x174 were dequeue, complete and fail before they
    // moved onto the op table at 0x181-0x183.
    // 0x176-0x178 were the dead-letter list, delete and requeue before they
    // moved onto the op table at 0x185-0x187.
    queue_stats = 0x17B,
    // 0x17C was queue_peek before it moved onto the op table at 0x180.
    queue_purge = 0x17F,

    queue_peek = 0x180,
    queue_dequeue = 0x181,
    queue_complete = 0x182,
    queue_fail = 0x183,
    queue_touch = 0x184,
    queue_dlq_list = 0x185,
    queue_dlq_requeue = 0x186,
    queue_dlq_delete = 0x187,
    queue_list = 0x198,

    // ── Time-Series (0x1A0 – 0x1BF) ─────────────────────────────────────────
    ts_write = 0x1A0,
    ts_read = 0x1A1,
    ts_query = 0x1A2,
    ts_floql = 0x1A3,
    ts_list = 0x1A4,
    ts_delete = 0x1A5,
    ts_retention = 0x1A6,
    ts_info = 0x1A7,

    // 0x1C0–0x2FF: data reserve (vectors, documents, geospatial, counters)

    // =========================================================================
    // COMPUTE — Page 0x3__ (256 slots)
    // =========================================================================

    // ── Actions (0x300 – 0x31F) ──────────────────────────────────────────────
    action_register = 0x300,
    action_invoke = 0x301,
    action_status = 0x302,
    action_list = 0x303,
    action_list_runs = 0x304,
    action_delete = 0x305,
    // 0x306-0x309 were await, complete, fail and touch before deliveries
    // were logged; retired.
    action_await = 0x30A,
    action_complete = 0x30B,
    action_fail = 0x30C,
    action_touch = 0x30D,
    action_deliver = 0x30E,
    action_info = 0x30F,
    action_history = 0x310,
    action_run_delete = 0x311,
    action_runs_delete = 0x312,

    // ── Workers (0x320 – 0x33F) ──────────────────────────────────────────────
    worker_register = 0x320,
    worker_heartbeat = 0x321,
    worker_deregister = 0x322,
    worker_list = 0x323,
    worker_info = 0x324,
    worker_drain = 0x325,

    // ── Workflows (0x340 – 0x35F) ────────────────────────────────────────────
    workflow_create = 0x340,
    workflow_start = 0x341,
    workflow_signal = 0x342,
    workflow_cancel = 0x343,
    workflow_status = 0x344,
    workflow_history = 0x345,
    workflow_list_runs = 0x346,
    workflow_get_definition = 0x347,
    workflow_disable = 0x348,
    workflow_enable = 0x349,
    workflow_list_definitions = 0x34A,
    workflow_run_delete = 0x34B,
    workflow_runs_delete = 0x34C,

    // ── Processing (0x360 – 0x37F) ───────────────────────────────────────────
    processing_submit = 0x360,
    processing_stop = 0x361,
    processing_cancel = 0x362,
    processing_status = 0x363,
    processing_list = 0x364,
    processing_remove = 0x365,

    // 0x380–0x3FF: compute reserve (emit, future compute — 128 slots)

    _,
};

/// Where a stream record's payload was read from, the tier byte of each
/// record a read returns. In the op table, so every SDK decodes the same
/// values: hand-kept copies drifted from the server's.
pub const StorageTier = enum(u8) {
    /// The hot ring of recent appends.
    hot = 0,
    /// The warm store of payload copies: an entry that wraps the ring's end,
    /// or history when the ring is smaller than the store.
    warm = 1,
    /// The durable log: its sealed segment, or the segment writer's buffer
    /// before a flush.
    disk = 2,
};

/// Status codes for responses
pub const StatusCode = enum(u8) {
    ok = 0,
    error_generic = 1,
    not_found = 2,
    bad_request = 3,
    cross_core_transaction = 4,
    no_active_transaction = 5,
    group_locked = 6, // Exclusive consumer group mode
    unauthorized = 7,
    conflict = 8,
    internal_error = 9,
    overloaded = 10,
    rate_limited = 11, // Request rate limit exceeded (WebSocket)
    /// The write reached no leader, or its leader changed before it
    /// committed; the message says whether it may still apply.
    unavailable = 12,
    /// The write committed but has not applied: its shard halted at it or
    /// before it. The message says which: one past the halt applies when
    /// the shard resumes; the one it halted at a repair skips. Resending it
    /// unchanged would write it twice, or halt again.
    outcome_pending = 13,
    /// The namespace the request names doesn't exist. Not `not_found`,
    /// which means a missing key, so a client never mistakes one for the
    /// other.
    no_namespace = 14,
    /// The node is at a limit on what it holds: retrying won't help until
    /// something is deleted. Most limits are built in; the memory budget
    /// also rises with more memory. The reason names which limit; it never
    /// ran. Two are rates, not holds: `start_rate` refuses a start while
    /// its namespace's bucket is spent, and `starts_busy` while the shard's
    /// is, or (when that runs short) its namespace's share of it. A namespace's bucket
    /// on a shard starts full, its burst. A retry after a short
    /// wait may pass; while the shard is contended it isn't sure to, as
    /// held triggers, schedules and children take the refill as it comes.
    limit = 15,
    /// The client's key may act on the namespace, but not do this there.
    forbidden = 16,
    _,
};

// =============================================================================
// TLV Options System
// =============================================================================
// Options are encoded as: [tag: u8] [len: u8] [data: len bytes]
// This allows operation-specific parameters without polluting the base Request.

/// Option tags for TLV-encoded operation parameters
/// Organized by feature area to allow extensibility
pub const OptionTag = enum(u8) {
    // KV Options (0x01 - 0x0F)
    ttl_ms = 0x01, // u64: Time-to-live in milliseconds (0 = no expiration)
    cas_version = 0x02, // u64: Expected version for compare-and-swap
    if_not_exists = 0x03, // void: Only set if key doesn't exist (NX)
    if_exists = 0x04, // void: Only set if key exists (XX)
    limit = 0x05, // u32: Maximum number of results for scan/list operations

    // Queue Options (0x10 - 0x1F)
    priority = 0x10, // u8: Message priority (0-255; lower is taken first)
    delay_ms = 0x11, // u64: How long before an enqueued message is ready (at most a day)
    dedup_key = 0x13, // string: Refused: queues keep no deduplication window
    count = 0x15, // u32: Number of messages to dequeue
    block_ms = 0x17, // u32: Block timeout - wait until exists (at most 5 min; 0 = don't wait)

    // Stream Options (0x20 - 0x2F) - StreamID-native ONLY
    // All stream positioning uses StreamID (timestamp_ms + sequence) - no legacy offset/timestamp modes
    // 0x20 reserved
    stream_start = 0x21, // [16]u8: Read records after this StreamID (exclusive)
    stream_end = 0x22, // [16]u8: End StreamID for reads (inclusive)
    stream_tail = 0x23, // void: Flag indicating tail read (start from end of stream)
    partition = 0x24, // u32: Explicit partition index
    partition_key = 0x25, // string: Key for partition routing
    max_age_seconds = 0x26, // u64: Maximum age in seconds for retention
    max_bytes = 0x27, // u64: Maximum size in bytes for retention
    dry_run = 0x28, // void: Flag to preview what would be deleted without deleting
    retention_count = 0x29, // u64: Retention policy - max event count
    retention_age = 0x2A, // u64: Retention policy - max age in seconds
    retention_bytes = 0x2B, // u64: Retention policy - max bytes
    force = 0x2C, // void: Force a destructive op (e.g. delete a non-empty stream)
    retention_age_clear = 0x2D, // void: Alter only: drop the stream's age bound
    retention_count_clear = 0x2E, // void: Alter only: drop the stream's count bound

    // Consumer Group Options (0x30 - 0x3F)
    ack_timeout_ms = 0x30, // u32: A group's lease: a record not acked this long is redelivered (5 s to 12 h; default 30 s)
    max_deliver = 0x31, // u8: A group's attempts: a record is dead once nacked or expired this many times (default 5, 1 to 255)
    dead = 0x32, // void: A nack dead-letters its records now
    abandon = 0x34, // void: A nack hands its records back unstarted: ready at once, no attempt spent

    // Worker/Action Options (0x40 - 0x4F)

    // Workflow Options (0x50 - 0x5F)

    // Time-Series Options (0x60 - 0x6F)
    ts_from_ns = 0x60, // i64: start of the range, inclusive, in Unix ns (0 = none)
    ts_to_ns = 0x61, // i64: end of the range, inclusive, in Unix ns (0 = none)
    ts_window_ns = 0x62, // i64: aggregation window width, in ns (absent = a minute; 0 is refused)
    ts_aggregation = 0x63, // string: Aggregation function name (avg, sum, count, min, max)
    ts_field = 0x64, // string: Field name filter (empty = "value")
    ts_tags = 0x65, // string: Comma-separated tag filters "key=val,key2=val2"
    ts_timestamp_ns = 0x67, // i64: a write's time in ns (0 = the server's time; negative is refused)
    ts_raw_ttl = 0x68, // string: Raw data TTL (e.g., "7d")
    ts_downsample = 0x69, // string: refused — downsampling isn't supported

    _,
};

/// A single TLV option
pub const Option = struct {
    tag: OptionTag,
    data: []const u8,

    /// Get option value as u8
    pub fn asU8(self: Option) ?u8 {
        if (self.data.len != 1) return null;
        return self.data[0];
    }

    /// Get option value as u16
    pub fn asU16(self: Option) ?u16 {
        if (self.data.len != 2) return null;
        return std.mem.readInt(u16, self.data[0..2], .little);
    }

    /// Get option value as u32
    pub fn asU32(self: Option) ?u32 {
        if (self.data.len != 4) return null;
        return std.mem.readInt(u32, self.data[0..4], .little);
    }

    /// Get option value as u64
    pub fn asU64(self: Option) ?u64 {
        if (self.data.len != 8) return null;
        return std.mem.readInt(u64, self.data[0..8], .little);
    }

    /// Get option value as i64
    pub fn asI64(self: Option) ?i64 {
        if (self.data.len != 8) return null;
        return std.mem.readInt(i64, self.data[0..8], .little);
    }

    /// Get option value as string
    pub fn asString(self: Option) []const u8 {
        return self.data;
    }

    /// Check if this is a void/flag option (present = true)
    pub fn isFlag(self: Option) bool {
        return self.data.len == 0;
    }

    /// Get option value as StreamID (16 bytes: timestamp_ms BE + sequence BE)
    /// Returns null if data is not exactly 16 bytes
    pub fn asStreamId(self: Option) ?struct { timestamp_ms: u64, sequence: u64 } {
        if (self.data.len != 16) return null;
        return .{
            .timestamp_ms = std.mem.readInt(u64, self.data[0..8], .big),
            .sequence = std.mem.readInt(u64, self.data[8..16], .big),
        };
    }
};

/// Helper for building options into a buffer
pub const OptionsBuilder = struct {
    buffer: []u8,
    offset: usize = 0,

    pub fn init(buffer: []u8) OptionsBuilder {
        return .{ .buffer = buffer };
    }

    /// Add a u8 option
    pub fn addU8(self: *OptionsBuilder, tag: OptionTag, value: u8) !void {
        try self.ensureCapacity(3);
        self.buffer[self.offset] = @backingInt(tag);
        self.buffer[self.offset + 1] = 1; // length
        self.buffer[self.offset + 2] = value;
        self.offset += 3;
    }

    /// Add a u16 option
    pub fn addU16(self: *OptionsBuilder, tag: OptionTag, value: u16) !void {
        try self.ensureCapacity(4);
        self.buffer[self.offset] = @backingInt(tag);
        self.buffer[self.offset + 1] = 2; // length
        std.mem.writeInt(u16, self.buffer[self.offset + 2 ..][0..2], value, .little);
        self.offset += 4;
    }

    /// Add a u32 option
    pub fn addU32(self: *OptionsBuilder, tag: OptionTag, value: u32) !void {
        try self.ensureCapacity(6);
        self.buffer[self.offset] = @backingInt(tag);
        self.buffer[self.offset + 1] = 4; // length
        std.mem.writeInt(u32, self.buffer[self.offset + 2 ..][0..4], value, .little);
        self.offset += 6;
    }

    /// Add a u64 option
    pub fn addU64(self: *OptionsBuilder, tag: OptionTag, value: u64) !void {
        try self.ensureCapacity(10);
        self.buffer[self.offset] = @backingInt(tag);
        self.buffer[self.offset + 1] = 8; // length
        std.mem.writeInt(u64, self.buffer[self.offset + 2 ..][0..8], value, .little);
        self.offset += 10;
    }

    /// Add an i64 option
    pub fn addI64(self: *OptionsBuilder, tag: OptionTag, value: i64) !void {
        try self.ensureCapacity(10);
        self.buffer[self.offset] = @backingInt(tag);
        self.buffer[self.offset + 1] = 8; // length
        std.mem.writeInt(i64, self.buffer[self.offset + 2 ..][0..8], value, .little);
        self.offset += 10;
    }

    /// Add a string option
    pub fn addString(self: *OptionsBuilder, tag: OptionTag, value: []const u8) !void {
        if (value.len > 255) return error.OptionValueTooLarge;
        try self.ensureCapacity(2 + value.len);
        self.buffer[self.offset] = @backingInt(tag);
        self.buffer[self.offset + 1] = @intCast(value.len);
        @memcpy(self.buffer[self.offset + 2 ..][0..value.len], value);
        self.offset += 2 + value.len;
    }

    /// Add a bytes option (alias for addString, for clarity)
    pub fn addBytes(self: *OptionsBuilder, tag: OptionTag, value: []const u8) !void {
        return self.addString(tag, value);
    }

    /// Add a flag option (presence indicates true)
    pub fn addFlag(self: *OptionsBuilder, tag: OptionTag) !void {
        try self.ensureCapacity(2);
        self.buffer[self.offset] = @backingInt(tag);
        self.buffer[self.offset + 1] = 0; // length = 0 for flags
        self.offset += 2;
    }

    /// Add a StreamID option (16 bytes: timestamp_ms BE + sequence BE)
    /// StreamID is encoded in big-endian for lexicographic sorting
    pub fn addStreamId(self: *OptionsBuilder, tag: OptionTag, timestamp_ms: u64, sequence: u64) !void {
        try self.ensureCapacity(2 + 16);
        self.buffer[self.offset] = @backingInt(tag);
        self.buffer[self.offset + 1] = 16; // length
        std.mem.writeInt(u64, self.buffer[self.offset + 2 ..][0..8], timestamp_ms, .big);
        std.mem.writeInt(u64, self.buffer[self.offset + 10 ..][0..8], sequence, .big);
        self.offset += 18;
    }

    /// Get the built options slice
    pub fn getOptions(self: *const OptionsBuilder) []const u8 {
        return self.buffer[0..self.offset];
    }

    fn ensureCapacity(self: *OptionsBuilder, needed: usize) !void {
        if (self.offset + needed > self.buffer.len) {
            return error.OptionsBufferTooSmall;
        }
    }
};

/// Iterator for parsing options from a buffer
pub const OptionsIterator = struct {
    data: []const u8,
    offset: usize = 0,

    pub fn init(data: []const u8) OptionsIterator {
        return .{ .data = data };
    }

    pub fn next(self: *OptionsIterator) ?Option {
        if (self.offset + 2 > self.data.len) return null;

        const tag: OptionTag = @fromBackingInt(@intCast(self.data[self.offset]));
        const len: usize = self.data[self.offset + 1];

        if (self.offset + 2 + len > self.data.len) return null;

        const option = Option{
            .tag = tag,
            .data = self.data[self.offset + 2 ..][0..len],
        };

        self.offset += 2 + len;
        return option;
    }

    /// Whether the last option ends where `data` does.
    fn whole(data: []const u8) bool {
        var iter: OptionsIterator = .init(data);
        while (iter.next()) |_| {}
        return iter.offset == data.len;
    }

    /// Find a specific option by tag
    pub fn find(self: *OptionsIterator, tag: OptionTag) ?Option {
        self.offset = 0; // Reset to start
        while (self.next()) |opt| {
            if (opt.tag == tag) return opt;
        }
        return null;
    }
};

/// Request header (32 bytes total)
/// Fields ordered to avoid padding: 8-byte aligned first, then 4-byte, then 2-byte, then 1-byte
pub const RequestHeader = extern struct {
    magic: u32, // 0-3 (4 bytes)
    payload_length: u32, // 4-7 (4 bytes)
    request_id: u64, // 8-15 (8 bytes) - must be 8-byte aligned
    crc32: u32, // 16-19 (4 bytes)
    op_code: u16, // 20-21 (2 bytes)
    version: u8, // 22 (1 byte)
    flags: u8, // 23 (1 byte) - REQUEST_HAS_KEY; any other bit set is refused
    table_hash: u64, // 24-31 (8 bytes) - the client's TABLE_HASH

    /// A request header for this build: its version and table hash, no
    /// flags. Length and CRC are filled in when the request is serialized.
    pub fn init(op: OpCode, request_id: u64) RequestHeader {
        return .{
            .magic = MAGIC,
            .payload_length = 0,
            .request_id = request_id,
            .crc32 = 0,
            .op_code = @backingInt(op),
            .version = VERSION,
            .flags = 0,
            .table_hash = TABLE_HASH,
        };
    }

    /// Whether this header was built from another protocol version or
    /// table: such a request is refused before its payload is read.
    pub fn foreign(self: RequestHeader) bool {
        return self.version != VERSION or self.table_hash != TABLE_HASH;
    }

    /// The bytes the whole request takes: its header and the payload its
    /// header promises. A request is whole once this many have arrived;
    /// `Request.parse` waits for no more than that.
    pub fn frameSize(self: RequestHeader) u64 {
        return @as(u64, @sizeOf(RequestHeader)) + self.payload_length;
    }

    pub fn validate(self: RequestHeader) !void {
        if (self.magic != MAGIC) {
            return error.InvalidMagic;
        }
        if (self.foreign()) {
            return error.TableMismatch;
        }
        if (self.flags & ~REQUEST_HAS_KEY != 0) {
            return error.UnknownFlag;
        }
        // Validate reasonable sizes (prevent DoS)
        if (self.payload_length > 100 * 1024 * 1024) { // 100MB max
            return error.PayloadTooLarge;
        }
    }

    /// CRC32C of the header (without its crc32 field) and the payload.
    pub fn computeCRC32(self: RequestHeader, payload: []const u8) u32 {
        var hasher = checksum.ChecksumStream.init();

        // Hash header as bytes, but skip the crc32 field (bytes 16-19)
        const header_bytes = std.mem.asBytes(&self);
        // Hash bytes 0-15 (magic, payload_length, request_id)
        hasher.add(header_bytes[0..16]);
        // Skip bytes 16-19 (crc32 field)
        // Hash bytes 20-31 (op_code, version, flags, table_hash)
        hasher.add(header_bytes[20..32]);

        // Hash payload
        hasher.add(payload);

        return hasher.checksum();
    }
};

/// Response header (32 bytes, matches request header structure)
/// Response flag: the answer reads state its shard can't bring up to date,
/// because the shard is halted, diverged or blocked reading its log, so
/// writes since may be missing from it.
pub const RESPONSE_STALE: u8 = 0x01;

/// Set while a halted shard answers a read on this thread: every answer
/// built meanwhile carries `RESPONSE_STALE`.
pub threadlocal var answering_stale: bool = false;

pub const ResponseHeader = extern struct {
    magic: u32, // 0-3 (4 bytes)
    data_len: u32, // 4-7 (4 bytes)
    request_id: u64, // 8-15 (8 bytes) - must be 8-byte aligned
    crc32: u32, // 16-19 (4 bytes)
    version: u8, // 20 (1 byte)
    status: u8, // 21 (1 byte)
    flags: u8, // 22 (1 byte) - RESPONSE_STALE
    _pad: u8, // 23 (1 byte) - structural padding
    table_hash: u64, // 24-31 (8 bytes) - the server's TABLE_HASH

    /// An answer from a server built from another protocol version or
    /// table: its body is not read, since its layout is unknown.
    pub fn validate(self: ResponseHeader) !void {
        if (self.magic != MAGIC) {
            return error.InvalidMagic;
        }
        if (self.version != VERSION or self.table_hash != TABLE_HASH) {
            return error.TableMismatch;
        }
    }

    /// The checksum a client of this header's version checks: versions
    /// before 3 used IEEE CRC32. Only a refusal answered in such a client's
    /// version byte carries one, so it reads "upgrade" rather than a
    /// checksum failure.
    pub fn checksumForVersion(self: ResponseHeader, data: []const u8) u32 {
        if (self.version >= 3) return self.computeCRC32(data);
        var hasher = std.hash.Crc32.init();
        const header_bytes = std.mem.asBytes(&self);
        hasher.update(header_bytes[0..16]);
        hasher.update(header_bytes[20..32]);
        hasher.update(data);
        return hasher.final();
    }

    /// CRC32C of the header (without its crc32 field) and the data.
    pub fn computeCRC32(self: ResponseHeader, data: []const u8) u32 {
        var hasher = checksum.ChecksumStream.init();

        // Hash header as bytes, but skip the crc32 field (bytes 16-19)
        const header_bytes = std.mem.asBytes(&self);
        // Hash bytes 0-15 (magic, data_len, request_id)
        hasher.add(header_bytes[0..16]);
        // Skip bytes 16-19 (crc32 field)
        // Hash bytes 20-31 (version, status, flags, pad, table_hash)
        hasher.add(header_bytes[20..32]);

        hasher.add(data);

        return hasher.checksum();
    }
};

/// The namespace a request names when it names none. Decoding writes it in
/// place of an empty namespace, so routing, storage and metrics see one
/// spelling: the router hashes the bytes as given, so two spellings would
/// send one key to two shards.
pub const DEFAULT_NAMESPACE = "default";

/// Request with namespace support and TLV options
/// Payload format: [namespace_len: u16] [namespace] [key_len: u16] [key] [value_len: u32] [value] [options_len: u16] [options...]
/// Options are TLV encoded: [tag: u8] [len: u8] [data: len bytes]
///
/// A table op's payload is `[namespace_len: u16] [namespace] [key_len: u16] [key] [body]`,
/// the body coded by the op's request schema; `value` holds the body and
/// `options` is empty.
pub const Request = struct {
    header: RequestHeader,
    namespace: []const u8,
    key: []const u8,
    value: []const u8,
    options: []const u8 = "", // TLV-encoded options blob
    /// The namespace's id, as the node's table has it: resolved from
    /// `namespace` where the request enters a shard, never sent or read on
    /// the wire. `.invalid` for a name the table doesn't have.
    ns_id: NamespaceId = .invalid,

    /// What `takeKey` found at a frame's end.
    pub const TakenKey = struct {
        /// The whole frame without its key, as if none had been sent.
        frame: []const u8,
        key: ?key_text.Known,
    };

    /// Takes the key off the request at the front of `data`, where the
    /// header says it has one, and wipes its text there: what is parsed,
    /// copied or sent on after this holds no secret. Before any field is
    /// read, since a table op's body is all that is left of the payload.
    /// The checksum is checked first, then made anew.
    pub fn takeKey(data: []u8) !TakenKey {
        const header_size = @sizeOf(RequestHeader);
        if (data.len < header_size) return error.IncompleteRequest;
        var header = std.mem.bytesToValue(RequestHeader, data[0..header_size]);
        try header.validate();
        const size = header.frameSize();
        if (data.len < size) return error.IncompleteRequest;
        const frame = data[0..@intCast(size)];
        if (header.flags & REQUEST_HAS_KEY == 0) return .{ .frame = frame, .key = null };

        const payload = frame[header_size..];
        // A frame that is refused is still wiped: its sender meant a key.
        errdefer std.crypto.secureZero(u8, payload);
        if (header.computeCRC32(payload) != header.crc32) return error.InvalidChecksum;
        if (payload.len < key_text.LEN) return error.MalformedKey;
        const rest = payload[0 .. payload.len - key_text.LEN];
        const text = payload[rest.len..];
        const known = key_text.parse(text) orelse return error.MalformedKey;
        std.crypto.secureZero(u8, text);

        header.flags &= ~REQUEST_HAS_KEY;
        header.payload_length = @intCast(rest.len);
        header.crc32 = header.computeCRC32(rest);
        @memcpy(frame[0..header_size], std.mem.asBytes(&header));
        return .{ .frame = frame[0 .. header_size + rest.len], .key = known };
    }

    /// `serialize`, with the client's key at the end.
    pub fn serializeWithKey(self: Request, key: *const [key_text.LEN]u8, buffer: []u8) ![]const u8 {
        const bare = try self.serialize(buffer);
        const size = bare.len + key_text.LEN;
        if (buffer.len < size) return error.BufferTooSmall;
        buffer[bare.len..][0..key_text.LEN].* = key.*;
        var header = std.mem.bytesToValue(RequestHeader, buffer[0..@sizeOf(RequestHeader)]);
        header.flags |= REQUEST_HAS_KEY;
        header.payload_length += key_text.LEN;
        header.crc32 = header.computeCRC32(buffer[@sizeOf(RequestHeader)..size]);
        @memcpy(buffer[0..@sizeOf(RequestHeader)], std.mem.asBytes(&header));
        return buffer[0..size];
    }

    /// Parse request from wire format. One whose key is still on it is
    /// refused: `takeKey` goes first.
    pub fn parse(data: []const u8) !Request {
        const header_size = @sizeOf(RequestHeader);
        if (data.len < header_size) {
            return error.IncompleteRequest;
        }

        // Parse header
        const header = @as(*align(1) const RequestHeader, @ptrCast(data.ptr)).*;
        try header.validate();
        if (header.flags & REQUEST_HAS_KEY != 0) return error.KeyNotTaken;

        // Verify total size
        const expected_size = header.frameSize();
        if (data.len < expected_size) {
            return error.IncompleteRequest;
        }

        // Extract payload
        const payload = data[header_size..expected_size];

        // Verify the checksum
        const computed_crc = header.computeCRC32(payload);
        if (computed_crc != header.crc32) {
            return error.InvalidChecksum;
        }

        // Handle system commands with no payload (ping, etc.)
        if (payload.len == 0) {
            return Request{
                .header = header,
                .namespace = DEFAULT_NAMESPACE,
                .key = "",
                .value = "",
                .options = "",
            };
        }

        // The payload is all here: a field that runs past its end is the
        // request's fault, never more bytes to wait for.
        // Parse payload: namespace_len(u16) + namespace + key_len(u16) + key + value_len(u32) + value + options_len(u16) + options
        var offset: usize = 0;

        // Namespace
        if (payload.len < offset + 2) return error.TruncatedField;
        const namespace_len = std.mem.readInt(u16, payload[offset..][0..2], .little);
        offset += 2;

        if (payload.len < offset + namespace_len) return error.TruncatedField;
        const namespace = if (namespace_len == 0) DEFAULT_NAMESPACE else payload[offset..][0..namespace_len];
        offset += namespace_len;

        // Key
        if (payload.len < offset + 2) return error.TruncatedField;
        const key_len = std.mem.readInt(u16, payload[offset..][0..2], .little);
        offset += 2;

        if (payload.len < offset + key_len) return error.TruncatedField;
        const key = payload[offset..][0..key_len];
        offset += key_len;

        if (table.isOp(header.op_code)) return Request{
            .header = header,
            .namespace = namespace,
            .key = key,
            .value = payload[offset..],
        };

        // Value
        if (payload.len < offset + 4) return error.TruncatedField;
        const value_len = std.mem.readInt(u32, payload[offset..][0..4], .little);
        offset += 4;

        if (payload.len < offset + value_len) return error.TruncatedField;
        const value = payload[offset..][0..value_len];
        offset += value_len;

        // Options, which may be left out. When they are here they end the
        // payload: one that is cut short, or left past their length, is never
        // dropped, or the request would run without its condition or expiry.
        var options: []const u8 = "";
        if (offset < payload.len) {
            if (payload.len < offset + 2) return error.TruncatedField;
            const options_len = std.mem.readInt(u16, payload[offset..][0..2], .little);
            offset += 2;

            if (payload.len != offset + options_len) return error.TruncatedField;
            options = payload[offset..][0..options_len];
            if (!OptionsIterator.whole(options)) return error.TruncatedField;
        }

        return Request{
            .header = header,
            .namespace = namespace,
            .key = key,
            .value = value,
            .options = options,
        };
    }

    /// The payload's size on the wire: `serialize` always writes the
    /// options trailer of a hand-coded op.
    fn payloadSize(self: Request) usize {
        const envelope = 2 + self.namespace.len + 2 + self.key.len;
        if (table.isOp(self.header.op_code)) return envelope + self.value.len;
        return envelope + 4 + self.value.len + 2 + self.options.len;
    }

    /// The request's size once serialized.
    pub fn wireSize(self: Request) usize {
        return @sizeOf(RequestHeader) + self.payloadSize();
    }

    /// Serialize request to wire format
    pub fn serialize(self: Request, buffer: []u8) ![]const u8 {
        const header_size = @sizeOf(RequestHeader);
        const payload_size = self.payloadSize();
        const total_size = header_size + payload_size;
        const table_op = table.isOp(self.header.op_code);

        if (buffer.len < total_size) {
            return error.BufferTooSmall;
        }

        // Build payload first (needed for the checksum)
        var payload_offset: usize = 0;
        var payload_buffer = buffer[header_size..total_size];

        // Write namespace
        std.mem.writeInt(u16, payload_buffer[payload_offset..][0..2], @intCast(self.namespace.len), .little);
        payload_offset += 2;
        @memcpy(payload_buffer[payload_offset..][0..self.namespace.len], self.namespace);
        payload_offset += self.namespace.len;

        // Write key
        std.mem.writeInt(u16, payload_buffer[payload_offset..][0..2], @intCast(self.key.len), .little);
        payload_offset += 2;
        @memcpy(payload_buffer[payload_offset..][0..self.key.len], self.key);
        payload_offset += self.key.len;

        if (table_op) {
            @memcpy(payload_buffer[payload_offset..][0..self.value.len], self.value);
            payload_offset += self.value.len;
        } else {
            // Write value
            std.mem.writeInt(u32, payload_buffer[payload_offset..][0..4], @intCast(self.value.len), .little);
            payload_offset += 4;
            if (self.value.len > 0) {
                @memcpy(payload_buffer[payload_offset..][0..self.value.len], self.value);
                payload_offset += self.value.len;
            }

            // Write options
            std.mem.writeInt(u16, payload_buffer[payload_offset..][0..2], @intCast(self.options.len), .little);
            payload_offset += 2;
            if (self.options.len > 0) {
                @memcpy(payload_buffer[payload_offset..][0..self.options.len], self.options);
                payload_offset += self.options.len;
            }
        }

        // Write header with correct payload_length FIRST (needed for the checksum)
        var header = self.header;
        header.payload_length = @intCast(payload_size);
        header.crc32 = 0; // Zero out CRC32 before computing

        // Compute the checksum with the correct payload_length set
        const crc = header.computeCRC32(payload_buffer[0..payload_offset]);
        header.crc32 = crc;

        @memcpy(buffer[0..header_size], std.mem.asBytes(&header));

        return buffer[0..total_size];
    }

    pub fn getOpCode(self: Request) OpCode {
        return @fromBackingInt(@intCast(self.header.op_code));
    }

    /// Get an iterator over the TLV options
    pub fn getOptionsIterator(self: Request) OptionsIterator {
        return OptionsIterator.init(self.options);
    }

    /// Find a specific option by tag
    pub fn findOption(self: Request, tag: OptionTag) ?Option {
        var iter = self.getOptionsIterator();
        return iter.find(tag);
    }

    /// The TTL option in milliseconds, if present. One of another width is
    /// an error, not absent: read as absent, the key would never expire.
    pub fn getTtlMs(self: Request) error{TtlNot8Bytes}!?u64 {
        const opt = self.findOption(.ttl_ms) orelse return null;
        return opt.asU64() orelse error.TtlNot8Bytes;
    }

    /// Get CAS version option if present (convenience method)
    pub fn getCasVersion(self: Request) ?u64 {
        if (self.findOption(.cas_version)) |opt| {
            return opt.asU64();
        }
        return null;
    }

    /// Get limit option if present (convenience method)
    pub fn getLimit(self: Request) ?u32 {
        if (self.findOption(.limit)) |opt| {
            return opt.asU32();
        }
        return null;
    }

    /// Get count option if present (convenience method)
    pub fn getCount(self: Request) ?u32 {
        if (self.findOption(.count)) |opt| {
            return opt.asU32();
        }
        return null;
    }

    /// Get priority option if present (convenience method)
    pub fn getPriority(self: Request) ?u8 {
        if (self.findOption(.priority)) |opt| {
            return opt.asU8();
        }
        return null;
    }

    /// The block_ms option, or null for no wait: 0 means do not wait, as
    /// if it were absent.
    pub fn getBlockMs(self: Request) ?u32 {
        if (self.findOption(.block_ms)) |opt| {
            const ms = opt.asU32() orelse return null;
            return if (ms == 0) null else ms;
        }
        return null;
    }

    /// Get if_not_exists option (NX - only set if key doesn't exist)
    pub fn getIfNotExists(self: Request) bool {
        if (self.findOption(.if_not_exists)) |opt| {
            return opt.isFlag() or (opt.asU8() orelse 0) != 0;
        }
        return false;
    }

    /// Get if_exists option (XX - only set if key exists)
    pub fn getIfExists(self: Request) bool {
        if (self.findOption(.if_exists)) |opt| {
            return opt.isFlag() or (opt.asU8() orelse 0) != 0;
        }
        return false;
    }
};

/// Response envelope
pub const Response = struct {
    header: ResponseHeader,
    prefix: ?u64 = null, // Optional 8-byte prefix (e.g. version) to prepend to data
    data: []const u8,

    /// Instance method: serialize this response to a buffer
    pub fn serialize(self: Response, buffer: []u8) ![]const u8 {
        const header_size = @sizeOf(ResponseHeader);
        var payload_len = self.data.len;
        if (self.prefix) |_| payload_len += 8;

        const total_size = header_size + payload_len;

        if (buffer.len < total_size) {
            return error.BufferTooSmall;
        }

        // Prepare payload in buffer first (for CRC)
        var payload_offset: usize = header_size;

        if (self.prefix) |p| {
            std.mem.writeInt(u64, buffer[payload_offset..][0..8], p, .little);
            payload_offset += 8;
        }

        @memcpy(buffer[payload_offset..][0..self.data.len], self.data);

        // Compute the checksum on the full payload (prefix + data)
        var header = self.header;
        header.data_len = @intCast(payload_len);
        header.crc32 = header.checksumForVersion(buffer[header_size..total_size]);

        // Write header
        @memcpy(buffer[0..header_size], std.mem.asBytes(&header));

        return buffer[0..total_size];
    }

    /// An ok answer whose body is already in `buffer` after the header's
    /// room, `body_len` bytes of it: a body encoded in place, not copied.
    pub fn sealOk(request_id: u64, buffer: []u8, body_len: usize) []const u8 {
        const header_size = @sizeOf(ResponseHeader);
        var header = Response.ok(request_id, "").header;
        header.data_len = @intCast(body_len);
        header.crc32 = header.computeCRC32(buffer[header_size..][0..body_len]);
        @memcpy(buffer[0..header_size], std.mem.asBytes(&header));
        return buffer[0 .. header_size + body_len];
    }

    /// An ok answer, serialized.
    pub fn serializeOk(request_id: u64, data: []const u8, buffer: []u8) ![]const u8 {
        return Response.ok(request_id, data).serialize(buffer);
    }

    /// A refusal, serialized whatever its message's length: one that
    /// doesn't fit `buffer` is cut at a UTF-8 code-point boundary and
    /// marked, so a client always gets its answer.
    pub fn serializeRefusal(status: StatusCode, request_id: u64, r: Refusal, buffer: []u8) []const u8 {
        const header_size = @sizeOf(ResponseHeader);
        std.debug.assert(buffer.len >= header_size + 64);
        var body: [4096]u8 = undefined;
        const room = @min(buffer.len - header_size, body.len);
        const encoded = r.encode(body[0..room]);
        return Response.refusal(status, request_id, encoded).serialize(buffer) catch unreachable;
    }

    pub fn parse(data: []const u8) !Response {
        const header_size = @sizeOf(ResponseHeader);
        if (data.len < header_size) {
            return error.IncompleteResponse;
        }

        const header = @as(*align(1) const ResponseHeader, @ptrCast(data.ptr)).*;
        try header.validate();

        const expected_size = header_size + header.data_len;
        if (data.len < expected_size) {
            return error.IncompleteResponse;
        }

        const response_data = data[header_size..][0..header.data_len];

        // Verify the checksum
        const computed_crc = header.computeCRC32(response_data);
        if (computed_crc != header.crc32) {
            return error.InvalidChecksum;
        }

        return Response{
            .header = header,
            .data = response_data,
        };
    }

    pub fn getStatus(self: Response) StatusCode {
        return @fromBackingInt(@intCast(self.header.status));
    }

    /// An ok answer carrying `data`.
    pub fn ok(request_id: u64, data: []const u8) Response {
        return make(request_id, .ok, data);
    }

    /// A refusal carrying an encoded `Refusal` body: every non-ok answer is
    /// one, so a client reads every refusal the same way.
    pub fn refusal(status: StatusCode, request_id: u64, encoded: []const u8) Response {
        std.debug.assert(status != .ok);
        std.debug.assert(if (Refusal.decode(encoded)) |_| true else |_| false);
        return make(request_id, status, encoded);
    }

    /// Every answer this server sends is built here, carrying its table hash.
    fn make(request_id: u64, status: StatusCode, data: []const u8) Response {
        return Response{
            .header = .{
                .magic = MAGIC,
                .version = VERSION,
                .status = @backingInt(status),
                .flags = if (answering_stale) RESPONSE_STALE else 0,
                ._pad = 0,
                .table_hash = TABLE_HASH,
                .data_len = @intCast(data.len),
                .request_id = request_id,
                .crc32 = 0, // Will be computed during serialization
            },
            .data = data,
        };
    }

    /// A refusal's reason, `ran` and message; an error for an ok answer or
    /// a body that isn't a refusal.
    pub fn refused(self: Response) error{Malformed}!Refusal {
        if (self.header.status == @backingInt(StatusCode.ok)) return error.Malformed;
        return Refusal.decode(self.data);
    }
};

/// Whether a refused request took effect, judged from its status alone, for
/// a refusal whose site can't say. Only `unavailable` and `internal_error`
/// may follow a write that reached the log, so only they are `unknown`.
pub fn ranOf(status: StatusCode) Ran {
    return switch (status) {
        .unavailable, .internal_error, .outcome_pending => .unknown,
        else => .no,
    };
}

/// A refusal from a site not yet on the op table that refused before
/// anything ran.
pub fn notRun(message: []const u8) Refusal {
    return .{ .reason = .unclassified, .ran = .no, .message = message };
}

/// A refusal from a site not yet on the op table.
pub fn unclassified(status: StatusCode, message: []const u8) Refusal {
    return .{ .reason = .unclassified, .ran = ranOf(status), .message = message };
}

comptime {
    // Verify header sizes at compile time
    if (@sizeOf(RequestHeader) != 32) {
        @compileError("RequestHeader must be exactly 32 bytes");
    }
    if (@sizeOf(ResponseHeader) != 32) {
        @compileError("ResponseHeader must be exactly 32 bytes");
    }
}

test "a frame's checksum is CRC32C over the header without its crc32 field, then the body" {
    // The SDKs check their own against these frames. Request: header bytes
    // 464c4f00 05000000 0700000000000000, then 0101 04 00 0807060504030201,
    // then "hello", checksum 0x91ddeba0. Answer: the same first 16 bytes,
    // then 04 00 00 00 0807060504030201, then "hello", checksum 0xdd9dbf79.
    const body = "hello";
    var header = RequestHeader.init(.kv_get, 7);
    header.payload_length = body.len;
    header.table_hash = 0x0102030405060708;
    const bytes = std.mem.asBytes(&header);
    var reference = std.hash.crc.@"CRC-32/ISCSI".init();
    reference.update(bytes[0..16]);
    reference.update(bytes[20..32]);
    reference.update(body);
    try std.testing.expectEqual(reference.final(), header.computeCRC32(body));
    try std.testing.expectEqual(@as(u32, 0x91ddeba0), header.computeCRC32(body));
    try std.testing.expectEqual(@as(u32, 0x91ddeba0), bitwiseCrc32c(&.{ bytes[0..16], bytes[20..32], body }));

    var answer: ResponseHeader = std.mem.zeroes(ResponseHeader);
    answer.magic = MAGIC;
    answer.data_len = body.len;
    answer.request_id = 7;
    answer.version = VERSION;
    answer.table_hash = 0x0102030405060708;
    const abytes = std.mem.asBytes(&answer);
    var areference = std.hash.crc.@"CRC-32/ISCSI".init();
    areference.update(abytes[0..16]);
    areference.update(abytes[20..32]);
    areference.update(body);
    try std.testing.expectEqual(areference.final(), answer.computeCRC32(body));
    try std.testing.expectEqual(@as(u32, 0xdd9dbf79), answer.computeCRC32(body));
    try std.testing.expectEqual(@as(u32, 0xdd9dbf79), bitwiseCrc32c(&.{ abytes[0..16], abytes[20..32], body }));
    try std.testing.expectEqual(@as(u32, 0xe3069283), bitwiseCrc32c(&.{"123456789"}));
}

/// CRC32C a bit at a time, sharing nothing with util/checksum or std.
fn bitwiseCrc32c(parts: []const []const u8) u32 {
    var crc: u32 = 0xffffffff;
    for (parts) |part| for (part) |byte| {
        crc ^= byte;
        for (0..8) |_| crc = (crc >> 1) ^ (if (crc & 1 == 1) @as(u32, 0x82f63b78) else 0);
    };
    return crc ^ 0xffffffff;
}

test "OpCode validation" {
    // Verify opcode names exist
    _ = OpCode.kv_put;
    _ = OpCode.kv_get;
    _ = OpCode.kv_delete;
}

test "TLV OptionsBuilder and Iterator" {
    var buffer: [64]u8 = undefined;
    var builder = OptionsBuilder.init(&buffer);

    // Build some options
    try builder.addU64(.ttl_ms, 3600);
    try builder.addU8(.priority, 5);
    try builder.addString(.partition_key, "abc123");
    try builder.addFlag(.if_not_exists);

    const options = builder.getOptions();

    // Parse them back
    var iter = OptionsIterator.init(options);

    // TTL
    const ttl_opt = iter.next().?;
    try std.testing.expectEqual(OptionTag.ttl_ms, ttl_opt.tag);
    try std.testing.expectEqual(@as(u64, 3600), ttl_opt.asU64().?);

    // Priority
    const priority_opt = iter.next().?;
    try std.testing.expectEqual(OptionTag.priority, priority_opt.tag);
    try std.testing.expectEqual(@as(u8, 5), priority_opt.asU8().?);

    // A string
    const dedup_opt = iter.next().?;
    try std.testing.expectEqual(OptionTag.partition_key, dedup_opt.tag);
    try std.testing.expectEqualStrings("abc123", dedup_opt.asString());

    // Flag
    const flag_opt = iter.next().?;
    try std.testing.expectEqual(OptionTag.if_not_exists, flag_opt.tag);
    try std.testing.expect(flag_opt.isFlag());

    // No more options
    try std.testing.expect(iter.next() == null);
}

test "TLV options of every length read back, alone and before another; one cut short isn't read" {
    const bytes: [255]u8 = @splat('v');
    for ([_]usize{ 0, 1, 253, 254, 255 }) |n| {
        var buffer: [2 * (2 + 255)]u8 = undefined;
        var builder = OptionsBuilder.init(&buffer);
        try builder.addBytes(.ts_tags, bytes[0..n]);
        const alone = builder.getOptions();

        var iter = OptionsIterator.init(alone);
        const only = iter.next().?;
        try std.testing.expectEqual(OptionTag.ts_tags, only.tag);
        try std.testing.expectEqualStrings(bytes[0..n], only.data);
        try std.testing.expect(iter.next() == null);

        iter = .init(alone[0 .. alone.len - 1]);
        try std.testing.expect(iter.next() == null);

        try builder.addU8(.priority, 7);
        iter = .init(builder.getOptions());
        try std.testing.expectEqualStrings(bytes[0..n], iter.next().?.data);
        const second = iter.next().?;
        try std.testing.expectEqual(OptionTag.priority, second.tag);
        try std.testing.expectEqual(@as(u8, 7), second.asU8().?);
        try std.testing.expect(iter.next() == null);
        try std.testing.expectEqual(@as(u8, 7), iter.find(.priority).?.asU8().?);
    }
}

test "TLV OptionsIterator find" {
    var buffer: [64]u8 = undefined;
    var builder = OptionsBuilder.init(&buffer);

    try builder.addU64(.ttl_ms, 7200);
    try builder.addU8(.priority, 10);

    const options = builder.getOptions();
    var iter = OptionsIterator.init(options);

    // Find priority (not first)
    const priority = iter.find(.priority).?;
    try std.testing.expectEqual(@as(u8, 10), priority.asU8().?);

    // Find TTL (after reset by find)
    const ttl = iter.find(.ttl_ms).?;
    try std.testing.expectEqual(@as(u64, 7200), ttl.asU64().?);

    // Find non-existent
    try std.testing.expect(iter.find(.cas_version) == null);
}

test "Request with TLV options serialization" {
    var options_buf: [32]u8 = undefined;
    var builder = OptionsBuilder.init(&options_buf);
    try builder.addU64(.ttl_ms, 86400); // 1 day

    const request = Request{
        .header = RequestHeader.init(.queue_enqueue, 42),
        .namespace = "test",
        .key = "mykey",
        .value = "myvalue",
        .options = builder.getOptions(),
    };

    var buffer: [256]u8 = undefined;
    const serialized = try request.serialize(&buffer);

    // Parse it back
    const parsed = try Request.parse(serialized);

    try std.testing.expectEqualStrings("test", parsed.namespace);
    try std.testing.expectEqualStrings("mykey", parsed.key);
    try std.testing.expectEqualStrings("myvalue", parsed.value);
    try std.testing.expectEqual(@as(?u64, 86400), try parsed.getTtlMs());
}

test "an empty namespace decodes as default" {
    var buffer: [256]u8 = undefined;
    const empty = Request{ .header = RequestHeader.init(.kv_put, 1), .namespace = "", .key = "k", .value = "v" };
    const named = Request{ .header = RequestHeader.init(.kv_put, 1), .namespace = DEFAULT_NAMESPACE, .key = "k", .value = "v" };
    const a = try Request.parse(try empty.serialize(&buffer));
    try std.testing.expectEqualStrings(DEFAULT_NAMESPACE, a.namespace);
    var buffer2: [256]u8 = undefined;
    const b = try Request.parse(try named.serialize(&buffer2));
    try std.testing.expectEqualStrings(a.namespace, b.namespace);
}

test "Response with prefix_u64 serialization" {
    var resp = Response.ok(123, "hello");
    resp.prefix = 999;

    var buffer: [256]u8 = undefined;
    const serialized = try resp.serialize(&buffer);

    // Parse it back
    const parsed = try Response.parse(serialized);

    try std.testing.expectEqual(StatusCode.ok, parsed.getStatus());
    try std.testing.expectEqual(@as(u64, 123), parsed.header.request_id);

    // The parsed data should include the prefix
    try std.testing.expectEqual(8 + 5, parsed.data.len);

    const version = std.mem.readInt(u64, parsed.data[0..8], .little);
    try std.testing.expectEqual(@as(u64, 999), version);

    const value = parsed.data[8..];
    try std.testing.expectEqualStrings("hello", value);
}

test "Response.serializeRefusal: every refusal carries its reason and ran, and a long message is cut and marked" {
    var buf: [@sizeOf(ResponseHeader) + 64]u8 = undefined;
    const room = 64 - Refusal.HEADER_LEN;

    // Exactly the room: sent whole.
    const exact = stdx.repeat("a", room);
    var r = try Response.parse(Response.serializeRefusal(.bad_request, 7, notRun(exact), &buf));
    var body = try r.refused();
    try std.testing.expectEqualStrings(exact, body.message);
    try std.testing.expectEqual(Reason.unclassified, body.reason);
    try std.testing.expectEqual(Ran.no, body.ran);
    try std.testing.expectEqual(@as(u64, 7), r.header.request_id);

    // One over: cut and marked, still a refusal body.
    r = try Response.parse(Response.serializeRefusal(.unavailable, 7, unclassified(.unavailable, stdx.repeat("a", (room + 1))), &buf));
    body = try r.refused();
    try std.testing.expect(std.mem.endsWith(u8, body.message, reason_mod.TRUNCATED_MARKER));
    try std.testing.expectEqual(Ran.unknown, body.ran);
    try std.testing.expect(r.data.len <= 64);
}

test "ranOf: only a status that can follow a write in the log is unknown" {
    inline for (@typeInfo(StatusCode).@"enum".field_values) |value| {
        const status: StatusCode = @fromBackingInt(@intCast(value));
        const want: Ran = if (status == .unavailable or status == .internal_error or status == .outcome_pending) .unknown else .no;
        try std.testing.expectEqual(want, ranOf(status));
    }
}

test "Request.takeKey: a key leaves the frame as if none had been sent, a frame cut anywhere is waited for untouched, and a bad one is refused with its key wiped" {
    var text: [key_text.LEN]u8 = undefined;
    try key_text.generate(&text);
    // A table op, whose body is all that is left of the payload, and one
    // coded by hand, whose options may be left out.
    for ([_]Request{
        .{ .header = RequestHeader.init(.kv_get, 7), .namespace = "ns", .key = "k", .value = "\x00\x00\x00" },
        .{ .header = RequestHeader.init(.stream_append, 8), .namespace = "", .key = "s", .value = "v", .options = "" },
        .{ .header = RequestHeader.init(.ping, 9), .namespace = "", .key = "", .value = "" },
    }) |req| {
        var bare_buf: [256]u8 = undefined;
        const bare = try req.serialize(&bare_buf);
        var sent_buf: [256]u8 = undefined;
        const sent = try req.serializeWithKey(&text, &sent_buf);
        try std.testing.expectEqual(bare.len + key_text.LEN, sent.len);

        var buf: [256]u8 = undefined;
        for (0..sent.len) |cut| {
            @memcpy(buf[0..cut], sent[0..cut]);
            try std.testing.expectError(error.IncompleteRequest, Request.takeKey(buf[0..cut]));
            try std.testing.expectEqualSlices(u8, sent[0..cut], buf[0..cut]);
        }
        @memcpy(buf[0..sent.len], sent);
        try std.testing.expectError(error.KeyNotTaken, Request.parse(buf[0..sent.len]));
        // What is behind it is another request's.
        buf[sent.len] = 0x5a;
        const got = try Request.takeKey(buf[0 .. sent.len + 1]);
        try std.testing.expectEqualSlices(u8, bare, got.frame);
        try std.testing.expect(got.key.?.eql(key_text.parse(&text).?));
        try std.testing.expect(std.mem.allEqual(u8, buf[bare.len..sent.len], 0));
        try std.testing.expectEqual(@as(u8, 0x5a), buf[sent.len]);
        _ = try Request.parse(got.frame);

        const again = try Request.takeKey(@constCast(got.frame));
        try std.testing.expect(again.key == null);

        // A damaged byte anywhere in the payload.
        @memcpy(buf[0..sent.len], sent);
        buf[sent.len - 1] ^= 1;
        try std.testing.expectError(error.InvalidChecksum, Request.takeKey(buf[0..sent.len]));
        try std.testing.expect(std.mem.allEqual(u8, buf[@sizeOf(RequestHeader)..sent.len], 0));
    }

    // Keys of every wrong shape, in frames whose checksum is right.
    var upper = text;
    upper[key_text.LEN - 1] = 'A';
    var prefix = text;
    prefix[0] = 'F';
    for ([_][]const u8{ "", "flo_key_", text[1..], &upper, &prefix, &(@as([key_text.LEN]u8, @splat(0))) }) |payload| {
        var buf: [256]u8 = undefined;
        var h = RequestHeader.init(.ping, 1);
        h.flags |= REQUEST_HAS_KEY;
        h.payload_length = @intCast(payload.len);
        h.crc32 = h.computeCRC32(payload);
        const frame = buf[0 .. @sizeOf(RequestHeader) + payload.len];
        @memcpy(frame[0..@sizeOf(RequestHeader)], std.mem.asBytes(&h));
        @memcpy(frame[@sizeOf(RequestHeader)..], payload);
        try std.testing.expectError(error.MalformedKey, Request.takeKey(frame));
        try std.testing.expect(std.mem.allEqual(u8, frame[@sizeOf(RequestHeader)..], 0));
    }
}

test "Request.parse: a request with every byte its header promises is parsed or refused, never waited on" {
    // Payloads cut inside each field, and garbage, for every op: whole by
    // length, so the caller must never wait for more (it would wait for good).
    var payloads: [8][]const u8 = undefined;
    payloads[0] = &.{0x05};
    payloads[1] = &.{ 0x05, 0x00, 'a', 'b' };
    payloads[2] = &.{ 0x01, 0x00, 'n', 0x09, 0x00, 'k', 'e', 'y' };
    payloads[3] = &.{ 0x00, 0x00, 0x00 };
    payloads[4] = &.{ 0x00, 0x00, 0x01, 0x00, 'k', 0xff, 0xff, 0xff };
    payloads[5] = &.{ 0x00, 0x00, 0x01, 0x00, 'k', 0x10, 0x00, 0x00, 0x00, 'v' };
    payloads[6] = &(@as([64]u8, @splat(0xff)));
    payloads[7] = "";
    var buf: [128]u8 = undefined;
    inline for (@typeInfo(OpCode).@"enum".field_names) |name| {
        for (payloads) |payload| {
            var h = RequestHeader.init(@field(OpCode, name), 7);
            h.payload_length = @intCast(payload.len);
            h.crc32 = h.computeCRC32(payload);
            const frame = buf[0 .. @sizeOf(RequestHeader) + payload.len];
            @memcpy(frame[0..@sizeOf(RequestHeader)], std.mem.asBytes(&h));
            @memcpy(frame[@sizeOf(RequestHeader)..], payload);
            try std.testing.expectEqual(@as(u64, frame.len), h.frameSize());
            if (Request.parse(frame)) |_| {} else |err| try std.testing.expect(err != error.IncompleteRequest);
        }
    }
}

test "Request.parse: options that don't end where the request does are refused, wherever they are cut" {
    var obuf: [64]u8 = undefined;
    var builder: OptionsBuilder = .init(&obuf);
    try builder.addU64(.ttl_ms, 3600);
    try builder.addFlag(.if_not_exists);
    try builder.addString(.partition_key, "abc");
    const options = builder.getOptions();
    const req: Request = .{ .header = RequestHeader.init(.stream_append, 7), .namespace = "ns", .key = "s", .value = "body", .options = options };
    var buf: [256]u8 = undefined;
    const whole = (try req.serialize(&buf)).len;
    const at = whole - options.len - 2;
    const header: *align(1) RequestHeader = std.mem.bytesAsValue(RequestHeader, buf[0..@sizeOf(RequestHeader)]);

    const got = try Request.parse(buf[0..whole]);
    try std.testing.expectEqualSlices(u8, options, got.options);
    try std.testing.expectEqual(3600, (try got.getTtlMs()).?);

    // The request ends early, and the options' length still names them all:
    // only one with no trailer at all has no options.
    for (at..whole) |end| {
        header.payload_length = @intCast(end - @sizeOf(RequestHeader));
        header.crc32 = header.computeCRC32(buf[@sizeOf(RequestHeader)..end]);
        const cut = Request.parse(buf[0..end]);
        if (end == at) try std.testing.expectEqualStrings("", (try cut).options) else try std.testing.expectError(error.TruncatedField, cut);
    }
    // The length fits, and an option in them doesn't.
    for (0..options.len + 1) |n| {
        const between = n == 0 or n == 10 or n == 12 or n == options.len;
        std.mem.writeInt(u16, buf[at..][0..2], @intCast(n), .little);
        const end = at + 2 + n;
        header.payload_length = @intCast(end - @sizeOf(RequestHeader));
        header.crc32 = header.computeCRC32(buf[@sizeOf(RequestHeader)..end]);
        const cut = Request.parse(buf[0..end]);
        if (between) try std.testing.expectEqualSlices(u8, options[0..n], (try cut).options) else try std.testing.expectError(error.TruncatedField, cut);
    }
    // Every option is there, and the length stops before the last of them.
    header.payload_length = @intCast(whole - @sizeOf(RequestHeader));
    for (0..options.len) |n| {
        std.mem.writeInt(u16, buf[at..][0..2], @intCast(n), .little);
        header.crc32 = header.computeCRC32(buf[@sizeOf(RequestHeader)..whole]);
        try std.testing.expectError(error.TruncatedField, Request.parse(buf[0..whole]));
    }
}

test "Request.takeKey: a hand-coded op whose options trailer is left out keeps its value, and its key isn't read as options" {
    var text: [key_text.LEN]u8 = undefined;
    try key_text.generate(&text);
    const req: Request = .{ .header = RequestHeader.init(.stream_append, 7), .namespace = "ns", .key = "s", .value = "body" };
    try std.testing.expect(!table.isOp(req.header.op_code));
    var buf: [512]u8 = undefined;
    const whole = try req.serialize(&buf);
    // Off with the two bytes of an empty trailer, on with the key.
    const bare = whole.len - 2;
    buf[bare..][0..key_text.LEN].* = text;
    const len = bare + key_text.LEN;
    const header: *align(1) RequestHeader = std.mem.bytesAsValue(RequestHeader, buf[0..@sizeOf(RequestHeader)]);
    header.flags = REQUEST_HAS_KEY;
    header.payload_length = @intCast(len - @sizeOf(RequestHeader));
    header.crc32 = header.computeCRC32(buf[@sizeOf(RequestHeader)..len]);
    const taken = try Request.takeKey(buf[0..len]);
    try std.testing.expect(taken.key.?.eql(key_text.parse(&text).?));
    const got = try Request.parse(taken.frame);
    try std.testing.expectEqualStrings("ns", got.namespace);
    try std.testing.expectEqualStrings("s", got.key);
    try std.testing.expectEqualStrings("body", got.value);
    try std.testing.expectEqualStrings("", got.options);
}
