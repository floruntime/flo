//! Server configuration loader for flo.toml
//! Parses TOML config and converts to RuntimeConfig

const std = @import("std");
const limits = @import("../protocol/limits.zig");
const qe = @import("../protocol/queue_entries.zig");
const pacing = @import("../workflow/pacing.zig");
const start_rate = @import("../workflow/start_rate.zig");
const log = @import("stdx").log;
const Allocator = std.mem.Allocator;
const toml = @import("toml.zig");
const RuntimeConfig = @import("../node/runtime.zig").RuntimeConfig;

/// Storage durability level — controls how writes are persisted.
/// In the rewritten architecture, durability is controlled per-partition
/// via the UAL configuration.
pub const Durability = enum(u8) {
    /// Wait for fdatasync before returning
    sync = 0,
    /// Return after WAL append (async flush) — DEFAULT
    async_flush = 1,

    /// Parse durability from CLI input; rejects unknown values.
    pub fn parseDurability(s: []const u8) error{InvalidDurability}!Durability {
        if (std.mem.eql(u8, s, "sync")) return .sync;
        if (std.mem.eql(u8, s, "async_flush")) return .async_flush;
        return error.InvalidDurability;
    }
};

/// Whether a shard writes a snapshot of its state at each bar, and starts
/// from one.
pub const Snapshots = enum(u8) {
    off = 0,
    /// Written, and not started from: a restart replays the whole log.
    write = 1,
    /// Written, and a restart starts from the newest one it can use.
    on = 2,

    pub fn parse(s: []const u8) error{InvalidSnapshots}!Snapshots {
        if (std.mem.eql(u8, s, "off")) return .off;
        if (std.mem.eql(u8, s, "write")) return .write;
        if (std.mem.eql(u8, s, "on")) return .on;
        return error.InvalidSnapshots;
    }
};

const metrics_config = @import("metrics.zig");
pub const MetricsConfig = metrics_config.MetricsConfig;

const dashboard_config = @import("dashboard.zig");
pub const DashboardConfig = dashboard_config.DashboardConfig;

const cluster_config = @import("cluster.zig");
pub const ClusterConfig = cluster_config.ClusterConfig;

const tiered_log_config = @import("tiered_log.zig");
pub const TieredLogConfig = tiered_log_config.TieredLogConfig;

/// Maximum shards per node: a cross-shard message names its sender in one byte.
pub const MAX_SHARDS: u16 = 256;

/// What a config that still sets the partition count is told, whatever its
/// value or type.
pub const PARTITIONS_GONE = "partition_count is no longer a setting: every cluster has 4096 key partitions; remove it from the config";

/// Upper bounds for the async-flush write bound (the value itself, not a
/// default): an hour of failing flushes, and 64 GiB unflushed, are already
/// far past any healthy run — a larger setting is a typo, not an intent.
pub const ASYNC_FLUSH_BOUND_SECONDS_MAX: i64 = 3600;
pub const ASYNC_FLUSH_BOUND_MB_MAX: i64 = 65536;
/// `[server] request_receive_timeout_ms`: the default and the range. 0 is not
/// allowed: a node always closes a client that stops mid-request.
pub const REQUEST_RECEIVE_TIMEOUT_MS_DEFAULT: u32 = 15_000;
pub const REQUEST_RECEIVE_TIMEOUT_MS_MIN: i64 = 1_000;
pub const REQUEST_RECEIVE_TIMEOUT_MS_MAX: i64 = 600_000;

/// How long a worker may go without a heartbeat.
pub const WorkersConfig = struct {
    /// Silent this long, a worker is unhealthy and takes no work.
    heartbeat_timeout_ms: u64 = 90_000,
    /// Silent this long, a worker is removed.
    remove_after_ms: u64 = 600_000,
};

/// Workflow settings an operator sets.
pub const WorkflowsConfig = struct {
    /// How long a step waits for its action to be registered, on the node
    /// leading the workflow's shard, which asks again 5 s after the answer,
    /// doubling to a minute; 0 fails it at once.
    missing_action_wait_ms: u64 = 600_000,
    /// The most laps a second a definition's `lap_rate` may give its runs,
    /// on the node leading the run's shard: a definition asking for more
    /// is refused here, and one stored before is held to it. A definition
    /// that sets no rate gets the default (64) held to this, so below 64 an
    /// unset one runs at this rate while one that spells out 64 is refused:
    /// only a rate asked for is refused. Set it the same on every node,
    /// since whichever node leads a run's shard paces it.
    max_lap_rate: u32 = pacing.DEFAULT_MAX_RATE,
    /// How fast a namespace may start runs on a shard, and every namespace
    /// together: starts a second and how many at once. A client over it is
    /// refused; a trigger, schedule or child start waits. Set them the same
    /// on every node, since whichever node leads a shard decides.
    start_limits: start_rate.Limits = .{},
};

/// KV limits an operator sets.
pub const KvConfig = struct {
    /// The most ops one transaction may buffer, on this node when it leads.
    max_txn_ops: u16 = limits.DEFAULT_MAX_OPS_PER_TXN,
    /// The most key and value bytes one transaction may buffer, likewise.
    max_txn_bytes: u32 = limits.DEFAULT_MAX_BYTES_PER_TXN,
};

/// What queues may hold, on this node when it leads; the leader's govern.
pub const QueuesConfig = struct {
    /// Messages one queue may hold, ready, leased and dead.
    max_messages: u32 = qe.DEFAULT_MAX_MESSAGES,
    /// Bytes one queue may hold, likewise: each message's payload, error
    /// text and 512 bytes besides.
    max_bytes: u64 = qe.DEFAULT_MAX_BYTES,
    /// Bytes all of a shard's queues may hold together, counted the same.
    shard_held_bytes: u64 = qe.DEFAULT_SHARD_HELD_BYTES,
};

/// Server configuration loaded from flo.toml
pub const ServerConfig = struct {
    // [server] section
    port: u16 = 9000,
    /// The client port's address, an IPv4 literal or "localhost". Clients
    /// send their keys unencrypted, so off loopback it needs `trusted_network`.
    bind: []const u8 = "127.0.0.1",
    data_dir: []const u8 = "~/.flo/data",
    /// Whether the config file set `data_dir`, rather than leaving the
    /// default: what a command that deletes the directory insists on.
    data_dir_set: bool = false,
    /// `server start --dev`: one node on loopback, with the dashboard on
    /// unless `[dashboard] enabled = false`.
    dev: bool = false,
    /// `[server] plaintext_clients = "trusted-network"` (or
    /// FLO_PLAINTEXT_CLIENTS): the operator says only trusted hosts can
    /// reach this node's listeners, which encrypt nothing.
    /// Without it none of them binds off loopback.
    trusted_network: bool = false,
    shards: u16 = 0, // 0 = auto-detect CPU count; defines data topology (permanent!)
    max_connections: u32 = 0, // 0 = auto from the open-file limit and memory; client connections held at once
    /// A client that has begun a request and doesn't send the rest within
    /// this long, counted while its connection is read, is closed. Raising it
    /// lets one connection hold its slot longer.
    request_receive_timeout_ms: u32 = REQUEST_RECEIVE_TIMEOUT_MS_DEFAULT,
    /// `[processing] aggregate_memory_mb`; null = by the node's memory.
    aggregate_memory_mb: ?u32 = null,
    max_connections_per_address: ?u32 = null, // null = a share of max_connections; 0 = no per-address cap
    // With async_flush, a write is acked before it reaches disk. If the disk
    // stops keeping up, refuse new writes rather than acknowledge more that
    // aren't durable: once flushing has been failing this long, or this many
    // MiB sit unflushed, writes are refused (unavailable, not run) until a
    // flush lands. 0 on either disables that bound. No effect under sync.
    // The time bound counts from the first flush that failed, and flushes run
    // on an interval (~1 s), so the real refusal window is this plus up to one
    // interval. The size bound measures only the writer's in-memory buffer —
    // bytes staged for the next flush, not bytes already on disk.
    async_flush_bound_seconds: u32 = 3, // 0 = no time bound
    async_flush_bound_mb: u32 = 64, // 0 = no size bound

    // [storage] section — unified tier configuration
    // NOTE: memtable_size_mb removed - no SpilloverEngine in "Log is Data" architecture
    durability: Durability = .async_flush, // sync or async_flush
    snapshots: Snapshots = .off,

    // Tier settings (parsed from [storage] section)
    tiered_log: TieredLogConfig = .{},

    // [metrics] section
    metrics: MetricsConfig = .{},

    // [dashboard] section
    dashboard: DashboardConfig = .{},

    // [cluster] section
    cluster: ClusterConfig = .{},

    // [workers] section
    workers: WorkersConfig = .{},
    workflows: WorkflowsConfig = .{},

    // [kv] section
    kv: KvConfig = .{},
    queues: QueuesConfig = .{},

    // [admin] section: where the admin socket listens; null for admin.sock
    // in the data dir.
    admin_socket: ?[]const u8 = null,

    // [logging] section
    log_level: LogLevel = .info,
    log_format: LogFormat = .text,

    // Memory management
    allocator: Allocator,
    _owned_strings: std.ArrayListUnmanaged([]const u8) = .empty,

    pub const LogLevel = enum {
        debug,
        info,
        warn,
        err,

        pub fn fromString(s: []const u8) ?LogLevel {
            if (std.mem.eql(u8, s, "debug")) return .debug;
            if (std.mem.eql(u8, s, "info")) return .info;
            if (std.mem.eql(u8, s, "warn") or std.mem.eql(u8, s, "warning")) return .warn;
            if (std.mem.eql(u8, s, "error") or std.mem.eql(u8, s, "err")) return .err;
            return null;
        }
    };

    pub const LogFormat = enum {
        text,
        json,

        pub fn fromString(s: []const u8) ?LogFormat {
            if (std.mem.eql(u8, s, "json")) return .json;
            if (std.mem.eql(u8, s, "text")) return .text;
            return null;
        }
    };

    pub fn init(allocator: Allocator) ServerConfig {
        return .{
            .allocator = allocator,
        };
    }

    pub fn deinit(self: *ServerConfig) void {
        for (self._owned_strings.items) |s| {
            self.allocator.free(s);
        }
        self._owned_strings.deinit(self.allocator);
    }

    /// Convert to RuntimeConfig for use with Runtime.init()
    pub fn toRuntimeConfig(self: *const ServerConfig) RuntimeConfig {
        return RuntimeConfig{
            .num_shards = self.shards,
            .max_connections = self.max_connections,
            .request_receive_timeout_ms = self.request_receive_timeout_ms,
            .max_connections_per_address = self.max_connections_per_address,
            .async_flush_bound_seconds = self.async_flush_bound_seconds,
            .async_flush_bound_mb = self.async_flush_bound_mb,
            .data_dir = self.data_dir,
            .listen_port = self.port,
            .listen_addr = self.bind,
            .durability = self.durability,
            .snapshots = self.snapshots,
            .tiered_log = self.tiered_log,
            .metrics_enabled = self.metrics.enabled,
            .metrics_port = self.metrics.port,
            .metrics_bind = self.metrics.bind,
            .dev = self.dev,
            .dashboard_enabled = self.dashboard.enabled orelse self.dev,
            .dashboard_port = self.dashboard.port,
            .dashboard_bind = self.dashboard.bind,
            .trusted_network = self.trusted_network,
            .dashboard_cors_origins = self.dashboard.cors_origins,
            .dashboard_hosts = self.dashboard.hosts,
            .cluster_enabled = self.cluster.enabled,
            .cluster_node_id = self.cluster.node_id,
            .cluster_raft_port = self.cluster.raft_port,
            .cluster_seeds = self.cluster.seeds,
            .cluster_secret = self.cluster.secret,
            .cluster_client_keys_unchecked = self.cluster.client_keys_unchecked,
            .cluster_failover_timeout_ms = self.cluster.failover_timeout_ms,
            .admin_socket = self.admin_socket,
            .worker_heartbeat_timeout_ms = self.workers.heartbeat_timeout_ms,
            .worker_remove_after_ms = self.workers.remove_after_ms,
            .missing_action_wait_ms = self.workflows.missing_action_wait_ms,
            .max_lap_rate = self.workflows.max_lap_rate,
            .start_limits = self.workflows.start_limits,
            .aggregate_memory_mb = self.aggregate_memory_mb,
            .max_txn_ops = self.kv.max_txn_ops,
            .max_txn_bytes = self.kv.max_txn_bytes,
            .queue_caps = .{ .max_messages = self.queues.max_messages, .max_bytes = self.queues.max_bytes, .shard_held_bytes = self.queues.shard_held_bytes },
        };
    }

    pub fn dupeString(self: *ServerConfig, s: []const u8) ![]const u8 {
        const owned = try self.allocator.dupe(u8, s);
        try self._owned_strings.append(self.allocator, owned);
        return owned;
    }
};

const Kind = enum { string, integer, boolean, string_or_array };
const Key = struct {
    name: []const u8,
    kind: Kind,
    /// Integer bounds checked before load reads the value.
    min: i64 = 0,
    max: i64 = std.math.maxInt(i64),
};
const Section = struct { name: []const u8, keys: []const Key };

const PORT_MAX: i64 = std.math.maxInt(u16);

/// 1 TiB a shard: more than any node holds, and its sum over the shards
/// can't overflow.
const AGGREGATE_MEMORY_MB_MAX: i64 = 1 << 20;

/// Every section and key flo.toml may hold. Anything else is refused at
/// start, not ignored: a line that parses clean and changes nothing is the
/// bug an operator finds at 2am. A value of the wrong type or out of range is
/// refused for the same reason.
const sections = [_]Section{
    .{
        .name = "server",
        .keys = &.{
            .{ .name = "port", .kind = .integer, .max = PORT_MAX },
            .{ .name = "bind", .kind = .string },
            .{ .name = "plaintext_clients", .kind = .string },
            .{ .name = "data_dir", .kind = .string },
            // Range-checked by load, which names the automatic value.
            .{ .name = "shards", .kind = .integer, .min = std.math.minInt(i64) },
            .{ .name = "max_connections", .kind = .integer, .min = 0, .max = std.math.maxInt(u32) },
            .{ .name = "request_receive_timeout_ms", .kind = .integer, .min = REQUEST_RECEIVE_TIMEOUT_MS_MIN, .max = REQUEST_RECEIVE_TIMEOUT_MS_MAX },
            .{ .name = "max_connections_per_address", .kind = .integer, .min = 0, .max = std.math.maxInt(u32) },
            .{ .name = "async_flush_bound_seconds", .kind = .integer, .min = 0, .max = ASYNC_FLUSH_BOUND_SECONDS_MAX },
            .{ .name = "async_flush_bound_mb", .kind = .integer, .min = 0, .max = ASYNC_FLUSH_BOUND_MB_MAX },
        },
    },
    .{ .name = "storage", .keys = &.{
        .{ .name = "durability", .kind = .string },
        .{ .name = "snapshots", .kind = .string },
        .{ .name = "hot_buffer_capacity", .kind = .integer, .min = tiered_log_config.MIN_HOT_BUFFER },
        .{ .name = "max_hot_entries", .kind = .integer },
        .{ .name = "hot_flush_seconds", .kind = .integer },
    } },
    .{ .name = "logging", .keys = &.{
        .{ .name = "level", .kind = .string },
        .{ .name = "format", .kind = .string },
    } },
    .{ .name = "metrics", .keys = &.{
        .{ .name = "enabled", .kind = .boolean },
        .{ .name = "port", .kind = .integer, .max = PORT_MAX },
        .{ .name = "bind", .kind = .string },
    } },
    .{ .name = "dashboard", .keys = &.{
        .{ .name = "enabled", .kind = .boolean },
        .{ .name = "port", .kind = .integer, .max = PORT_MAX },
        .{ .name = "bind", .kind = .string },
        .{ .name = "cors_origins", .kind = .string },
        .{ .name = "hosts", .kind = .string },
    } },
    .{ .name = "cluster", .keys = &.{
        .{ .name = "enabled", .kind = .boolean },
        .{ .name = "secret", .kind = .string },
        .{ .name = "secret_file", .kind = .string },
        .{ .name = "client_keys", .kind = .string },
        .{ .name = "node_id", .kind = .integer, .max = std.math.maxInt(u32) },
        .{ .name = "raft_port", .kind = .integer, .max = PORT_MAX },
        .{ .name = "seeds", .kind = .string_or_array },
        .{ .name = "failover_timeout_ms", .kind = .integer },
    } },
    .{ .name = "admin", .keys = &.{
        .{ .name = "socket", .kind = .string },
    } },
    .{ .name = "kv", .keys = &.{
        .{ .name = "max_txn_ops", .kind = .integer, .min = 1, .max = limits.MAX_OPS_PER_TXN },
        .{ .name = "max_txn_bytes", .kind = .integer, .min = 1, .max = limits.MAX_PAYLOAD_PER_TXN },
    } },
    .{ .name = "queues", .keys = &.{
        .{ .name = "max_messages", .kind = .integer, .min = 1, .max = qe.MAX_MAX_MESSAGES },
        .{ .name = "max_bytes", .kind = .integer, .min = qe.MAX_MESSAGE, .max = qe.MAX_MAX_BYTES },
        .{ .name = "shard_held_bytes", .kind = .integer, .min = qe.MAX_MESSAGE, .max = qe.MAX_SHARD_HELD_BYTES },
    } },
    .{ .name = "workers", .keys = &.{
        .{ .name = "heartbeat_timeout_ms", .kind = .integer, .min = 1000 },
        .{ .name = "remove_after_ms", .kind = .integer, .min = 1000 },
    } },
    .{ .name = "workflows", .keys = &.{
        .{ .name = "missing_action_wait_ms", .kind = .integer, .min = 0 },
        .{ .name = "max_lap_rate", .kind = .integer, .min = pacing.MIN_RATE, .max = pacing.MAX_RATE },
        .{ .name = "start_rate", .kind = .integer, .min = 1, .max = start_rate.MAX_SETTING },
        .{ .name = "start_burst", .kind = .integer, .min = 1, .max = start_rate.MAX_SETTING },
        .{ .name = "shard_start_rate", .kind = .integer, .min = 1, .max = start_rate.MAX_SETTING },
        .{ .name = "shard_start_burst", .kind = .integer, .min = 1, .max = start_rate.MAX_SETTING },
    } },
    .{ .name = "processing", .keys = &.{
        .{ .name = "aggregate_memory_mb", .kind = .integer, .min = 1, .max = AGGREGATE_MEMORY_MB_MAX },
    } },
};

/// Sections and keys that are refused with a reason rather than the list of
/// what is valid: they were removed, or nothing reads them yet.
const removed = [_]struct { name: []const u8, why: []const u8 }{
    .{ .name = "auth", .why = "[auth] was removed: keys and grants are managed with `flo auth`, and a server that runs alone asks every client for a key unless it runs with --dev. Remove the section." },
    .{ .name = "websocket", .why = "[websocket] was removed along with the WebSocket endpoint. Remove the section." },
    .{ .name = "background_tasks", .why = "[background_tasks] was removed: namespace delete is refused, so there is no deletion task to tune. Remove the section." },
    .{ .name = "kv.expose_internal_keys", .why = "[kv] expose_internal_keys was never read: internal keys stay hidden. Remove the line." },
    .{ .name = "storage.max_local_segments", .why = "[storage] max_local_segments isn't wired up: nothing reads it. Remove the line." },
    .{ .name = "server.partition_count", .why = "[server] " ++ PARTITIONS_GONE },
    .{ .name = "storage.enable_wal_truncation", .why = "[storage] enable_wal_truncation isn't wired up: nothing reads it. Remove the line." },
};

fn removedWhy(name: []const u8) ?[]const u8 {
    for (removed) |r| if (std.mem.eql(u8, r.name, name)) return r.why;
    return null;
}

fn kindOf(v: toml.Value) ?Kind {
    return switch (v) {
        .string => .string,
        .integer => .integer,
        .boolean => .boolean,
        .table => null,
        .array => .string_or_array,
    };
}

fn kindName(k: Kind) []const u8 {
    return switch (k) {
        .string => "a string",
        .integer => "an integer",
        .boolean => "true or false",
        .string_or_array => "a string or a list of strings",
    };
}

fn findSection(name: []const u8) ?*const Section {
    for (&sections) |*sec| if (std.mem.eql(u8, sec.name, name)) return sec;
    return null;
}

/// Refuse anything in `root` that `sections` doesn't name, or names with
/// another type or out of range.
/// Whether `value` declares the network trusted: exactly "trusted-network",
/// so a near miss is refused rather than taken as either answer.
pub fn isTrustedNetwork(value: []const u8) bool {
    return std.mem.eql(u8, value, "trusted-network");
}

fn checkSchema(root: *const toml.Table) error{ UnknownSetting, InvalidSetting }!void {
    var it = root.entries.iterator();
    while (it.next()) |e| {
        const name = e.key_ptr.*;
        if (removedWhy(name)) |why| {
            log.err("{s}", .{why});
            return error.UnknownSetting;
        }
        if (e.value_ptr.* != .table) {
            log.err("{s} is outside any section; settings go under [server], [storage] and the like. Move or remove the line.", .{name});
            return error.UnknownSetting;
        }
        const sec = findSection(name) orelse {
            log.err("[{s}] is not a section; the sections are {s}. Remove it.", .{ name, sectionList() });
            return error.UnknownSetting;
        };
        try checkSection(sec, &e.value_ptr.table);
    }
}

fn checkSection(sec: *const Section, table: *const toml.Table) error{ UnknownSetting, InvalidSetting }!void {
    var it = table.entries.iterator();
    while (it.next()) |e| {
        var buf: [128]u8 = undefined;
        const path = std.fmt.bufPrint(&buf, "{s}.{s}", .{ sec.name, e.key_ptr.* }) catch "";
        if (removedWhy(path)) |why| {
            log.err("{s}", .{why});
            return error.UnknownSetting;
        }
        const key = for (sec.keys) |k| {
            if (std.mem.eql(u8, k.name, e.key_ptr.*)) break k;
        } else {
            log.err("[{s}] {s} is not a setting; the keys are {s}. Remove the line.", .{ sec.name, e.key_ptr.*, keyList(sec) });
            return error.UnknownSetting;
        };
        const got = kindOf(e.value_ptr.*);
        var fits = got == key.kind or (key.kind == .string_or_array and got == .string);
        // A list must hold strings only: anything else would be skipped.
        if (fits and e.value_ptr.* == .array) {
            for (e.value_ptr.array) |item| {
                if (item != .string) fits = false;
            }
        }
        if (!fits) {
            log.err("[{s}] {s} must be {s}", .{ sec.name, key.name, kindName(key.kind) });
            return error.InvalidSetting;
        }
        if (key.kind == .integer) {
            const v = e.value_ptr.integer;
            if (v < key.min or v > key.max) {
                log.err("[{s}] {s} = {d}: must be {d} to {d}", .{ sec.name, key.name, v, key.min, key.max });
                return error.InvalidSetting;
            }
        }
    }
}

/// The sections' names as "a, b and c", for messages.
fn sectionList() []const u8 {
    const S = struct {
        threadlocal var buf: [256]u8 = undefined;
    };
    var w: std.Io.Writer = .fixed(&S.buf);
    for (sections, 0..) |sec, i| {
        const sep = if (i == 0) "" else if (i + 1 == sections.len) " and " else ", ";
        w.print("{s}{s}", .{ sep, sec.name }) catch break;
    }
    return w.buffered();
}

/// "a, b and c", for messages. Sections are short enough for a fixed buffer.
fn keyList(sec: *const Section) []const u8 {
    const S = struct {
        threadlocal var buf: [512]u8 = undefined;
    };
    var w: std.Io.Writer = .fixed(&S.buf);
    for (sec.keys, 0..) |k, i| {
        const sep = if (i == 0) "" else if (i + 1 == sec.keys.len) " and " else ", ";
        w.print("{s}{s}", .{ sep, k.name }) catch break;
    }
    return w.buffered();
}

/// Load server configuration from flo.toml file
pub fn load(allocator: Allocator, path: []const u8) !ServerConfig {
    var config = ServerConfig.init(allocator);
    errdefer config.deinit();

    var table = try toml.parseFile(allocator, path);
    defer table.deinit();
    try checkSchema(&table);

    // Parse [server] section
    if (table.getTable("server")) |server| {
        if (server.getInt("port")) |p| {
            config.port = @intCast(p);
        }
        if (server.getString("bind")) |b| {
            config.bind = try config.dupeString(b);
        }
        if (server.getString("plaintext_clients")) |v| {
            if (!isTrustedNetwork(v)) {
                log.err("[server] plaintext_clients is \"{s}\"; the one value is \"trusted-network\", saying only trusted hosts can reach this node. Fix or remove the line.", .{v});
                return error.InvalidSetting;
            }
            config.trusted_network = true;
        }
        if (server.getString("data_dir")) |d| {
            config.data_dir = try config.dupeString(d);
            config.data_dir_set = true;
        }
        if (server.getInt("shards")) |s| {
            if (s < 0 or s > MAX_SHARDS) {
                log.err("[server] shards = {d}: must be 0 (automatic) to {d}", .{ s, MAX_SHARDS });
                return error.InvalidShardCount;
            }
            config.shards = @intCast(s);
        }
        if (server.getInt("max_connections")) |mc| {
            if (mc < 0 or mc > std.math.maxInt(u32)) {
                log.err("[server] max_connections = {d}: must be 0 (automatic) to {d}", .{ mc, std.math.maxInt(u32) });
                return error.InvalidSetting;
            }
            config.max_connections = @intCast(mc);
        }
        if (server.getInt("request_receive_timeout_ms")) |t| {
            if (t < REQUEST_RECEIVE_TIMEOUT_MS_MIN or t > REQUEST_RECEIVE_TIMEOUT_MS_MAX) {
                log.err("[server] request_receive_timeout_ms = {d}: must be {d} to {d}", .{ t, REQUEST_RECEIVE_TIMEOUT_MS_MIN, REQUEST_RECEIVE_TIMEOUT_MS_MAX });
                return error.InvalidSetting;
            }
            config.request_receive_timeout_ms = @intCast(t);
        }
        if (server.getInt("max_connections_per_address")) |mc| {
            if (mc < 0 or mc > std.math.maxInt(u32)) {
                log.err("[server] max_connections_per_address = {d}: must be 0 (no cap) to {d}", .{ mc, std.math.maxInt(u32) });
                return error.InvalidSetting;
            }
            config.max_connections_per_address = @intCast(mc);
        }
        if (server.getInt("async_flush_bound_seconds")) |s| {
            if (s < 0 or s > ASYNC_FLUSH_BOUND_SECONDS_MAX) {
                log.err("[server] async_flush_bound_seconds = {d}: must be 0 (no bound) to {d}", .{ s, ASYNC_FLUSH_BOUND_SECONDS_MAX });
                return error.InvalidSetting;
            }
            config.async_flush_bound_seconds = @intCast(s);
        }
        if (server.getInt("async_flush_bound_mb")) |m| {
            if (m < 0 or m > ASYNC_FLUSH_BOUND_MB_MAX) {
                log.err("[server] async_flush_bound_mb = {d}: must be 0 (no bound) to {d}", .{ m, ASYNC_FLUSH_BOUND_MB_MAX });
                return error.InvalidSetting;
            }
            config.async_flush_bound_mb = @intCast(m);
        }
    }

    // Parse [storage] section — unified tier configuration
    if (table.getTable("storage")) |storage| {
        // NOTE: memtable_size_mb parsing removed - no SpilloverEngine
        if (storage.getString("durability")) |d| {
            config.durability = Durability.parseDurability(d) catch {
                log.err("[storage] durability = \"{s}\": use sync or async_flush", .{d});
                return error.InvalidSetting;
            };
        }
        if (storage.getString("snapshots")) |v| {
            config.snapshots = Snapshots.parse(v) catch {
                log.err("[storage] snapshots = \"{s}\": use off, write or on", .{v});
                return error.InvalidSetting;
            };
        }
        // Tier settings (all under [storage])
        if (storage.getInt("hot_buffer_capacity")) |b| {
            config.tiered_log.hot_buffer_capacity = @intCast(b);
        }
        if (storage.getInt("max_hot_entries")) |m| {
            config.tiered_log.max_hot_entries = @intCast(m);
        }
        if (storage.getInt("hot_flush_seconds")) |h| {
            config.tiered_log.hot_flush_seconds = @intCast(h);
        }
    }

    // Parse [logging] section
    if (table.getTable("logging")) |logging| {
        if (logging.getString("level")) |level| {
            config.log_level = ServerConfig.LogLevel.fromString(level) orelse {
                log.err("[logging] level = \"{s}\": use debug, info, warn or error", .{level});
                return error.InvalidSetting;
            };
        }
        if (logging.getString("format")) |format| {
            config.log_format = ServerConfig.LogFormat.fromString(format) orelse {
                log.err("[logging] format = \"{s}\": use text or json", .{format});
                return error.InvalidSetting;
            };
        }
    }

    // Parse [kv] section
    if (table.getTable("kv")) |kv| {
        if (kv.getInt("max_txn_ops")) |n| config.kv.max_txn_ops = @intCast(n);
        if (kv.getInt("max_txn_bytes")) |n| config.kv.max_txn_bytes = @intCast(n);
    }

    // Parse [queues] section
    if (table.getTable("queues")) |q| {
        if (q.getInt("max_messages")) |n| config.queues.max_messages = @intCast(n);
        if (q.getInt("max_bytes")) |n| config.queues.max_bytes = @intCast(n);
        if (q.getInt("shard_held_bytes")) |n| config.queues.shard_held_bytes = @intCast(n);
    }

    // Parse [workers] section
    if (table.getTable("workers")) |w| {
        if (w.getInt("heartbeat_timeout_ms")) |t| config.workers.heartbeat_timeout_ms = @intCast(t);
        if (w.getInt("remove_after_ms")) |t| config.workers.remove_after_ms = @intCast(t);
        if (config.workers.remove_after_ms < config.workers.heartbeat_timeout_ms) {
            log.err("[workers] remove_after_ms = {d} is below heartbeat_timeout_ms = {d}: a worker would be removed before it is marked unhealthy", .{ config.workers.remove_after_ms, config.workers.heartbeat_timeout_ms });
            return error.InvalidSetting;
        }
    }

    if (table.getTable("workflows")) |w| {
        if (w.getInt("missing_action_wait_ms")) |t| config.workflows.missing_action_wait_ms = @intCast(t);
        if (w.getInt("max_lap_rate")) |r| config.workflows.max_lap_rate = @intCast(r);
        const l = &config.workflows.start_limits;
        if (w.getInt("start_rate")) |r| l.rate = @intCast(r);
        if (w.getInt("shard_start_rate")) |r| l.shard_rate = @intCast(r);
        // A burst left unset follows its rate: a raised rate with the old
        // burst would not be reached by a client that backs off.
        l.burst = if (w.getInt("start_burst")) |r| @intCast(r) else l.rate;
        l.shard_burst = if (w.getInt("shard_start_burst")) |r| @intCast(r) else start_rate.shardBurst(l.shard_rate);
    }

    if (table.getTable("processing")) |p| {
        if (p.getInt("aggregate_memory_mb")) |mb| config.aggregate_memory_mb = @intCast(mb);
    }

    if (table.getTable("admin")) |a| {
        if (a.getString("socket")) |sock| config.admin_socket = try config.dupeString(sock);
    }

    // Parse [metrics] section
    if (table.getTable("metrics")) |m| {
        if (m.getBool("enabled")) |e| {
            config.metrics.enabled = e;
        }
        if (m.getInt("port")) |p| {
            config.metrics.port = @intCast(p);
        }
        if (m.getString("bind")) |b| {
            config.metrics.bind = try config.dupeString(b);
        }
    }

    // Parse [dashboard] section
    if (table.getTable("dashboard")) |d| {
        if (d.getBool("enabled")) |e| {
            config.dashboard.enabled = e;
        }
        if (d.getInt("port")) |p| {
            config.dashboard.port = @intCast(p);
        }
        if (d.getString("bind")) |b| {
            config.dashboard.bind = try config.dupeString(b);
        }
        if (d.getString("cors_origins")) |c| {
            if (dashboard_config.originsRefusal(c)) |why| {
                log.err("[dashboard] cors_origins: {s} (e.g. \"https://ops.example.com:8443\")", .{why});
                return error.InvalidSetting;
            }
            config.dashboard.cors_origins = try config.dupeString(c);
        }
        if (d.getString("hosts")) |hs| {
            if (dashboard_config.hostsRefusal(hs)) |why| {
                log.err("[dashboard] hosts: {s} (e.g. \"flo.internal, 10.0.1.5\")", .{why});
                return error.InvalidSetting;
            }
            config.dashboard.hosts = try config.dupeString(hs);
        }
    }

    if (table.getTable("cluster")) |c| {
        config.cluster = try cluster_config.parseClusterConfig(allocator, c, &config._owned_strings);
    }

    return config;
}

/// Load config with CLI flag overrides
pub fn loadWithOverrides(
    allocator: Allocator,
    config_path: ?[]const u8,
    port_override: ?u16,
    data_dir_override: ?[]const u8,
    shards_override: ?u32,
    log_level_override: ?[]const u8,
    log_format_override: ?[]const u8,
    durability_override: ?[]const u8,
) !ServerConfig {
    // Load base config
    var config = if (config_path) |path|
        load(allocator, path) catch |err| {
            // A file named on the command line is meant to be read; starting
            // on defaults instead would hide the typo.
            if (err == error.FileNotFound) log.err("config file {s} not found; check the path, or omit --config to use ./flo.toml or the defaults", .{path});
            return err;
        }
    else blk: {
        // Try default paths
        const cfg = load(allocator, "flo.toml") catch |err| {
            if (err == error.FileNotFound) {
                break :blk ServerConfig.init(allocator);
            }
            return err;
        };
        break :blk cfg;
    };
    errdefer config.deinit();

    // Apply CLI overrides
    if (port_override) |p| {
        config.port = p;
    }
    if (data_dir_override) |d| {
        config.data_dir = try config.dupeString(d);
    }
    if (shards_override) |s| {
        if (s > MAX_SHARDS) {
            log.err("--shards {d}: must be 0 (automatic) to {d}", .{ s, MAX_SHARDS });
            return error.InvalidShardCount;
        }
        config.shards = @intCast(s);
    }
    if (log_level_override) |level| {
        config.log_level = ServerConfig.LogLevel.fromString(level) orelse {
            log.err("--log-level {s}: use debug, info, warn or error", .{level});
            return error.InvalidSetting;
        };
    }
    if (log_format_override) |format| {
        config.log_format = ServerConfig.LogFormat.fromString(format) orelse {
            log.err("--log-format {s}: use text or json", .{format});
            return error.InvalidSetting;
        };
    }
    // Durability override via CLI is permitted but warned on downgrade.
    // The flag is allowed for tests and explicit overrides, but a warning is
    // emitted when it asks for less durability than the file, so the choice
    // is never silent.
    if (durability_override) |d| {
        if (d.len > 0) {
            const requested = try Durability.parseDurability(d);
            if (@backingInt(requested) > @backingInt(config.durability)) {
                std.debug.print(
                    "warning: --durability {s} is LESS durable than configured ({s}); data loss possible on restart\n",
                    .{ d, @tagName(config.durability) },
                );
            }
            config.durability = requested;
        }
    }

    return config;
}

/// Generate default flo.toml content
pub fn generateDefaultConfig() []const u8 {
    return
    \\# Flo Server Configuration
    \\# See documentation at https://github.com/floruntime/flo
    \\
    \\[server]
    \\# TCP port for client connections (binary protocol)
    \\port = 9000
    \\
    \\# Bind address, an IPv4 address or "localhost". Loopback by default:
    \\# nothing is encrypted, a client's key included. Any other address also
    \\# needs plaintext_clients below.
    \\bind = "127.0.0.1"
    \\
    \\# "trusted-network" says only trusted hosts can reach this node. Without
    \\# it no listener (clients, metrics) binds off loopback: nothing is
    \\# encrypted, and whoever is on the way can read what is sent, clients'
    \\# keys included. A cluster asks no client for a key, so there whoever
    \\# reaches the client port can use it.
    \\# plaintext_clients = "trusted-network"
    \\
    \\# Data directory for WAL and storage files
    \\data_dir = "~/.flo/data"
    \\
    \\# Number of data shards (partitions)
    \\# CRITICAL: This defines the on-disk data layout, NOT just CPU usage.
    \\# Set to 0 to auto-detect CPU count on first run (recommended).
    \\# WARNING: Cannot be changed after data exists without rebalancing!
    \\# Keys are hashed to shards - mismatch = data loss.
    \\shards = 0
    \\
    \\# Client connections held at once. 0 = auto: from the open-file limit and
    \\# this node's memory, at most 16384; the start log says which set it.
    \\# Over this, a new connection is accepted and closed at once.
    \\# max_connections = 0
    \\
    \\# How long a client may take to send the rest of a request it has begun
    \\# (1000 to 600000 ms). A slower one is closed. A 256 KiB request needs
    \\# about 17 KiB/s at the default; raising it lets one connection hold its
    \\# slot longer.
    \\# Separately, a connection whose client takes none of its answers for
    \\# 30 s is closed (not configurable). A client that leaves more answer
    \\# bytes unread than the kernel buffers hold (about 2.5 MB) and then
    \\# reads slower than about 8 KiB/s can be closed this way: from the
    \\# server, its kernel looks the same as one not reading.
    \\# request_receive_timeout_ms = 15000
    \\
    \\# Client connections one IP address may hold at once. Clients behind one
    \\# NAT or proxy share its address and so share this; raise it for them.
    \\# Over it, a new connection is told why and closed. 0 turns this
    \\# protection off: then one source can hold every connection the node has.
    \\# Unset, a quarter of the connections held at once, at most 256.
    \\# max_connections_per_address = 256
    \\
    \\# With async_flush, refuse writes once the disk has fallen too far behind,
    \\# rather than acknowledge more that aren't on disk yet. After this long
    \\# with flushes failing, or this many MiB unflushed, writes are refused
    \\# (unavailable, not run) until a flush lands. 0 disables that bound.
    \\# async_flush_bound_seconds = 3
    \\# async_flush_bound_mb = 64
    \\
    \\[storage]
    \\# --- WAL Durability ---
    \\# sync: Wait for fsync after every write (strongest guarantee)
    \\# async_flush: Background flush about once a second (highest throughput, default)
    \\durability = "async_flush"
    \\
    \\# --- Snapshots ---
    \\# A snapshot is a shard's state on disk, so that a restart needn't replay
    \\# the whole log.
    \\# off: write none, and replay the whole log at a restart (default)
    \\# write: write them, and still replay the whole log at a restart
    \\# on: write them, and at a restart load the newest that can be used and
    \\#   replay only the log after it. With none, replay the whole log.
    \\# What write and on cost: a snapshot is taken each time the log has grown
    \\# by the state's size, 64 MiB at least. The shard's writes wait for it, up
    \\# to 2.5 s; a state too large for that gets none. It takes up to 64 MiB of
    \\# memory a shard while it is written, and the newest two are kept on disk
    \\# beside the log, which is kept whole. After a start from a snapshot, damage
    \\# to the older log shows only when something reads it.
    \\# Only a server that runs alone takes write or on: a cluster member with
    \\# either doesn't start.
    \\# snapshots = "off"
    \\
    \\# --- Hot Tier (RAM Ring Buffer) ---
    \\# Per-partition mmap'd ring buffer capacity in bytes (default: 64MB)
    \\hot_buffer_capacity = 67108864
    \\
    \\# Max seconds entries stay in hot tier before flush to warm (0 = disabled)
    \\# Recommended production value: 300 (5 minutes)
    \\# hot_flush_seconds = 300
    \\
    \\# Max entries in hot tier before eviction (0 = rely on buffer capacity only)
    \\# Non-zero values useful for testing deterministic spill behavior
    \\# max_hot_entries = 0
    \\
    \\[logging]
    \\# Log level: debug, info, warn, error
    \\level = "info"
    \\
    \\[metrics]
    \\# Enable HTTP metrics endpoint for Prometheus scraping
    \\enabled = true
    \\# Port for metrics HTTP server (0 = auto: listen_port + 1)
    \\# port = 9001
    \\# Bind address for metrics server. Loopback by default. To let other hosts
    \\# scrape /metrics and /status, bind another address and set [server]
    \\# plaintext_clients = "trusted-network"; they then send, as a Bearer
    \\# token, a key that may read every namespace (a cluster asks for none).
    \\# bind = "127.0.0.1"
    \\
    \\[dashboard]
    \\# The web console and its REST API. They authenticate no one yet, so
    \\# they run only with --dev, on loopback; false turns them off there too.
    \\# enabled = false
    \\# Port for dashboard HTTP server (0 = auto: listen_port + 2)
    \\# port = 9002
    \\# Bind address for the dashboard: an IPv4 loopback address or "localhost".
    \\# bind = "127.0.0.1"
    \\# Other origins whose pages may call the API, exact, comma-separated
    \\# cors_origins = "http://localhost:5173"
    \\# Host names the dashboard answers to besides localhost, 127.0.0.1 and
    \\# [::1], comma-separated: needed to reach it by any other name
    \\# hosts = "flo.internal"
    \\
    \\[cluster]
    \\# true starts this node as the first member of a cluster (same as
    \\# --cluster); false with no seeds runs a single node.
    \\enabled = false
    \\
    \\# This node's id, unique in the cluster. Read on first boot and then stored
    \\# with the data; to change it, start from an empty data dir.
    \\# node_id = 1
    \\
    \\# Peer port: Raft RPCs and forwarded writes between members (0 = auto: listen_port + 500)
    \\# raft_port = 9500
    \\
    \\# Peer ports of members to join (same as --join); a node with seeds joins
    \\# them, so it does not also set enabled = true.
    \\# seeds = ["192.168.1.10:9500", "192.168.1.11:9500"]
    \\
    \\# Shared secret every member must hold; required whenever the peer
    \\# listener starts (--cluster, --join, or seeds here). Only one made by
    \\# `flo server secret` is accepted. Or keep it in a file only its owner
    \\# can read (chmod 600) and name the file instead.
    \\# secret = "flo-secret-..."
    \\# secret_file = "/etc/flo/cluster.secret"
    \\
    \\# A cluster asks no client for a key yet: whoever reaches the client port
    \\# can read and change every namespace. A member starts only when this says
    \\# you know (or FLO_CLUSTER_CLIENT_KEYS=not-checked).
    \\# client_keys = "not-checked"
    \\
    \\# Replacing a leader that has gone quiet begins after half of this and
    \\# is certain by all of it; heartbeats are a sixth of it. Minimum 100.
    \\# failover_timeout_ms = 1500
    \\
    \\[workers]
    \\# A worker silent this long is unhealthy and takes no work; the SDKs
    \\# heartbeat every 30 s. Minimum 1000.
    \\# heartbeat_timeout_ms = 90000
    \\# A worker silent this long is removed. At least heartbeat_timeout_ms.
    \\# remove_after_ms = 600000
    \\
    \\[workflows]
    \\# How long a workflow step waits for its action to be registered before
    \\# it takes its target_not_found outcome. It asks again 5 s after it is
    \\# told the action isn't there, doubling to a minute. 0 fails it at once.
    \\# missing_action_wait_ms = 600000
    \\# The most laps a second (passes between waits) a workflow definition's
    \\# lap_rate may give its runs, 16 to 65535. Runs take 64 a second (or this,
    \\# if lower) unless their definition sets lap_rate; one asking for more
    \\# than this is refused. Set it the same on every node.
    \\# max_lap_rate = 256
    \\# How fast one namespace may start runs on a shard: starts a second, and
    \\# how many at once. A client start over it is refused (start_rate); a
    \\# trigger, schedule or child start waits for room. No namespace runs
    \\# above the shard's rate below. Set them the same on every node. A
    \\# burst left unset is its rate.
    \\# start_rate = 256
    \\# start_burst = 256
    \\# How fast every namespace together may start runs on a shard. A client
    \\# start over it is refused (starts_busy). A quarter
    \\# of it (or of the burst, if lower) is kept for namespaces that started
    \\# little in the last second; a rate or burst under 4 keeps none. A burst
    \\# left unset is the rate and a quarter; set lower, starts that come all
    \\# at once get less than the rate.
    \\# shard_start_rate = 1024
    \\# shard_start_burst = 1280
    \\# Runs, live and completed, are kept until deleted. On each shard they
    \\# may hold a third of its memory share; one namespace an eighth of that
    \\# (at least 4 MiB). A start past either is refused until runs are
    \\# deleted. Every namespace is always let hold 1/4112 of that third:
    \\# below about 24 MiB of share per shard that is less than one run, so
    \\# a namespace holding none may be refused while the shard's run memory is full.
    \\# Only run records are bounded so: one namespace's data (kv, streams,
    \\# queues, a live run's input, signals and outputs) can still fill a
    \\# shard's memory, and other namespaces' writes there are refused.
    \\
    \\[processing]
    \\# What each shard may keep in memory for its jobs' aggregates, in MiB:
    \\# their running values, one for each key. One namespace's jobs may use
    \\# half of it. Past it a record with a new key is skipped, counted and
    \\# shown in the job's status; the keys already there go on. All of it is
    \\# held back from the node's data. Unset, it is a 32nd of the shard's
    \\# share of the node's memory, from 8 to 64.
    \\# aggregate_memory_mb = 64
    \\
    \\[kv]
    \\# What one transaction may hold: ops, 1 to 256, and key and value bytes,
    \\# up to 1 MiB. Set the same values on every node: the leader's decide.
    \\# The shard does nothing else while it applies a transaction, so raising
    \\# them costs latency, not correctness: a full one took about 130 us at
    \\# these defaults and about 535 us at 256 ops and 1 MiB (ReleaseSafe, on a
    \\# shared Apple-silicon Mac under load; your hardware will differ).
    \\# max_txn_ops = 64
    \\# max_txn_bytes = 262144
    \\
    \\[queues]
    \\# What one queue may hold, ready, leased and dead together: messages, up
    \\# to 16777216, and held bytes, up to 1 GiB. And the held bytes all of a
    \\# shard's queues may hold, up to 64 GiB. A message holds its payload, its
    \\# error text and 512 bytes besides. Every replica holds every
    \\# message in memory. Past a cap an enqueue is refused, overloaded; nothing
    \\# held is dropped. Set the same values on every node: the leader's decide.
    \\# max_messages = 100000
    \\# max_bytes = 268435456
    \\# shard_held_bytes = 1073741824
    \\
    ;
}

// Tests
test "a transaction's limits default to 64 ops and 256 KiB, and reach the runtime" {
    var config = ServerConfig.init(std.testing.allocator);
    defer config.deinit();
    const runtime = config.toRuntimeConfig();
    try std.testing.expectEqual(@as(u16, 64), runtime.max_txn_ops);
    try std.testing.expectEqual(@as(u32, 262144), runtime.max_txn_bytes);
}

test "queue caps default to 100,000 messages, 256 MiB a queue and 1 GiB a shard, and reach the runtime" {
    var config = ServerConfig.init(std.testing.allocator);
    defer config.deinit();
    const runtime = config.toRuntimeConfig();
    try std.testing.expectEqual(@as(u32, 100_000), runtime.queue_caps.max_messages);
    try std.testing.expectEqual(@as(u64, 256 << 20), runtime.queue_caps.max_bytes);
    try std.testing.expectEqual(@as(u64, 1 << 30), runtime.queue_caps.shard_held_bytes);
}

test "load default config" {
    const allocator = std.testing.allocator;
    var config = ServerConfig.init(allocator);
    defer config.deinit();

    try std.testing.expectEqual(@as(u16, 9000), config.port);
    try std.testing.expectEqualStrings("127.0.0.1", config.bind);
    try std.testing.expectEqualStrings("~/.flo/data", config.data_dir);
    try std.testing.expectEqual(@as(u16, 0), config.shards); // 0 = auto-detect
}

test "Durability.parseDurability accepts known values" {
    try std.testing.expectEqual(Durability.sync, try Durability.parseDurability("sync"));
    try std.testing.expectEqual(Durability.async_flush, try Durability.parseDurability("async_flush"));
    try std.testing.expectError(error.InvalidDurability, Durability.parseDurability("invalid"));
}

test "loadWithOverrides applies durability flag" {
    const allocator = std.testing.allocator;
    var config = try loadWithOverrides(allocator, null, null, null, null, null, null, "sync");
    defer config.deinit();
    try std.testing.expectEqual(Durability.sync, config.durability);
}

test "[storage] snapshots is off unless the file says write or on, and the runtime is given what the file says" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try @import("stdx").fs.dirRealpathAlloc(tmp.dir, allocator, ".");
    defer allocator.free(dir);
    const path = try std.fmt.allocPrint(allocator, "{s}/flo.toml", .{dir});
    defer allocator.free(path);
    for ([_][]const u8{ "", "[storage]\nsnapshots = \"off\"\n", "[storage]\nsnapshots = \"write\"\n", "[storage]\nsnapshots = \"on\"\n" }, [_]Snapshots{ .off, .off, .write, .on }) |body, want| {
        const f = try @import("stdx").fs.createFileAbsolute(path, .{ .truncate = true });
        try @import("stdx").fs.writeAll(f, body);
        @import("stdx").fs.closeFile(f);
        var config = try load(allocator, path);
        defer config.deinit();
        try std.testing.expectEqual(want, config.snapshots);
        try std.testing.expectEqual(want, config.toRuntimeConfig().snapshots);
    }
}

test "the sample config says what each snapshots setting does" {
    inline for (@typeInfo(Snapshots).@"enum".field_names) |name| {
        errdefer std.debug.print("the sample has no line for snapshots = \"{s}\"\n", .{name});
        try std.testing.expect(std.mem.find(u8, generateDefaultConfig(), "\n# " ++ name ++ ": ") != null);
    }
}

test "toRuntimeConfig conversion" {
    const allocator = std.testing.allocator;
    var config = ServerConfig.init(allocator);
    defer config.deinit();

    config.port = 9001;
    config.shards = 4;

    const runtime_config = config.toRuntimeConfig();
    try std.testing.expectEqual(@as(u16, 9001), runtime_config.listen_port);
    try std.testing.expectEqual(@as(u16, 4), runtime_config.num_shards);
}

test "a shard count out of range is refused, not cast, from the file or the command line" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try @import("stdx").fs.dirRealpathAlloc(tmp.dir, allocator, ".");
    defer allocator.free(dir);
    for ([_][]const u8{ "[server]\nshards = 257\n", "[server]\nshards = -1\n", "[server]\nshards = 70000\n" }) |body| {
        const path = try std.fmt.allocPrint(allocator, "{s}/flo.toml", .{dir});
        defer allocator.free(path);
        const f = try @import("stdx").fs.createFileAbsolute(path, .{ .truncate = true });
        try @import("stdx").fs.writeAll(f, body);
        @import("stdx").fs.closeFile(f);
        try std.testing.expectError(error.InvalidShardCount, load(allocator, path));
    }
    const path = try std.fmt.allocPrint(allocator, "{s}/flo.toml", .{dir});
    defer allocator.free(path);
    const g = try @import("stdx").fs.createFileAbsolute(path, .{ .truncate = true });
    @import("stdx").fs.closeFile(g);
    try std.testing.expectError(error.InvalidShardCount, loadWithOverrides(allocator, path, null, null, 70000, null, null, null));
    var config = try loadWithOverrides(allocator, path, null, null, MAX_SHARDS, null, null, null);
    defer config.deinit();
    try std.testing.expectEqual(MAX_SHARDS, config.shards);
}

test "partition_count is refused at any value or type, the automatic one too" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try @import("stdx").fs.dirRealpathAlloc(tmp.dir, allocator, ".");
    defer allocator.free(dir);
    for ([_][]const u8{ "[server]\npartition_count = 0\n", "[server]\npartition_count = 4096\n", "[server]\npartition_count = 16385\n", "[server]\npartition_count = \"auto\"\n" }) |body| {
        const path = try std.fmt.allocPrint(allocator, "{s}/flo.toml", .{dir});
        defer allocator.free(path);
        const f = try @import("stdx").fs.createFileAbsolute(path, .{ .truncate = true });
        try @import("stdx").fs.writeAll(f, body);
        @import("stdx").fs.closeFile(f);
        try std.testing.expectError(error.UnknownSetting, load(allocator, path));
    }
}

test "dashboard origins and hosts that could never match are refused at load" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try @import("stdx").fs.dirRealpathAlloc(tmp.dir, allocator, ".");
    defer allocator.free(dir);
    const path = try std.fmt.allocPrint(allocator, "{s}/flo.toml", .{dir});
    defer allocator.free(path);
    for ([_][]const u8{
        "[dashboard]\ncors_origins = \"*\"\n",
        "[dashboard]\ncors_origins = \"null\"\n",
        "[dashboard]\ncors_origins = \"https://ops.example.com/\"\n",
        "[dashboard]\nhosts = \"flo.internal:9002\"\n",
    }) |body| {
        const f = try @import("stdx").fs.createFileAbsolute(path, .{ .truncate = true });
        try @import("stdx").fs.writeAll(f, body);
        @import("stdx").fs.closeFile(f);
        try std.testing.expectError(error.InvalidSetting, load(allocator, path));
    }
}

test "config: what flo.toml can't hold is refused, not ignored" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try @import("stdx").fs.dirRealpathAlloc(tmp.dir, allocator, ".");
    defer allocator.free(dir);
    const path = try std.fmt.allocPrint(allocator, "{s}/flo.toml", .{dir});
    defer allocator.free(path);
    const Case = struct { body: []const u8, err: anyerror };
    for ([_]Case{
        .{ .body = "[server]\nprot = 9000\n", .err = error.UnknownSetting },
        .{ .body = "[servr]\nport = 9000\n", .err = error.UnknownSetting },
        .{ .body = "port = 9000\n", .err = error.UnknownSetting },
        .{ .body = "[auth]\nenabled = true\n", .err = error.UnknownSetting },
        .{ .body = "[websocket]\nping_interval_ms = 1\n", .err = error.UnknownSetting },
        .{ .body = "[cold_storage]\nprovider = \"file\"\n", .err = error.UnknownSetting },
        .{ .body = "[background_tasks]\nnamespace_deletion_interval_ms = 5\n", .err = error.UnknownSetting },
        .{ .body = "[kv]\nexpose_internal_keys = true\n", .err = error.UnknownSetting },
        .{ .body = "[storage]\nmax_local_segments = 5\n", .err = error.UnknownSetting },
        .{ .body = "[cluster]\nelection_timeout_min_ms = 150\n", .err = error.UnknownSetting },
        .{ .body = "[server]\nport = \"9000\"\n", .err = error.InvalidSetting },
        .{ .body = "[server]\nport = 70000\n", .err = error.InvalidSetting },
        .{ .body = "[metrics]\nport = -1\n", .err = error.InvalidSetting },
        .{ .body = "[storage]\nhot_buffer_capacity = 0\n", .err = error.InvalidSetting },
        // Smaller than the largest entry: every such write would be refused.
        .{ .body = "[storage]\nhot_buffer_capacity = 1048576\n", .err = error.InvalidSetting },
        .{ .body = "[storage]\ndurability = \"fast\"\n", .err = error.InvalidSetting },
        .{ .body = "[storage]\nsnapshots = \"yes\"\n", .err = error.InvalidSetting },
        .{ .body = "[storage]\nsnapshots = true\n", .err = error.InvalidSetting },
        .{ .body = "[logging]\nlevel = \"loud\"\n", .err = error.InvalidSetting },
        .{ .body = "[logging]\nformat = \"xml\"\n", .err = error.InvalidSetting },
        .{ .body = "[dashboard]\nenabled = \"yes\"\n", .err = error.InvalidSetting },
        .{ .body = "[cluster]\nseeds = [9500]\n", .err = error.InvalidSetting },
        .{ .body = "[cluster]\nclient_keys = \"checked\"\n", .err = error.InvalidSetting },
        .{ .body = "[cluster]\nclient_keys = \"\"\n", .err = error.InvalidSetting },
        .{ .body = "[cluster]\nclient_keys = false\n", .err = error.InvalidSetting },
        .{ .body = "[kv]\nmax_txn_ops = 0\n", .err = error.InvalidSetting },
        .{ .body = "[kv]\nmax_txn_ops = 257\n", .err = error.InvalidSetting },
        .{ .body = "[kv]\nmax_txn_bytes = 0\n", .err = error.InvalidSetting },
        .{ .body = "[kv]\nmax_txn_bytes = 1048577\n", .err = error.InvalidSetting },
        .{ .body = "[queues]\nmax_messages = 0\n", .err = error.InvalidSetting },
        .{ .body = "[queues]\nmax_messages = 16777217\n", .err = error.InvalidSetting },
        .{ .body = "[queues]\nmax_bytes = 1073741825\n", .err = error.InvalidSetting },
        .{ .body = "[queues]\nshard_held_bytes = 1024\n", .err = error.InvalidSetting },
        .{ .body = "[workers]\nheartbeat_timeout_ms = 10\n", .err = error.InvalidSetting },
        .{ .body = "[workers]\nheartbeat_timeout_ms = 5000\nremove_after_ms = 2000\n", .err = error.InvalidSetting },
    }) |c| {
        const f = try @import("stdx").fs.createFileAbsolute(path, .{ .truncate = true });
        try @import("stdx").fs.writeAll(f, c.body);
        @import("stdx").fs.closeFile(f);
        std.testing.expectError(c.err, load(allocator, path)) catch |e| {
            std.debug.print("case: {s}", .{c.body});
            return e;
        };
    }
    // A valid file, so the refusal is the flag's.
    const ok = try @import("stdx").fs.createFileAbsolute(path, .{ .truncate = true });
    try @import("stdx").fs.writeAll(ok, "[server]\nport = 9000\n");
    @import("stdx").fs.closeFile(ok);
    try std.testing.expectError(error.InvalidSetting, loadWithOverrides(allocator, path, null, null, null, "loud", null, null));
    try std.testing.expectError(error.InvalidSetting, loadWithOverrides(allocator, path, null, null, null, null, "xml", null));
}

test "config: the file config init writes loads, and a named file that is missing is refused" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try @import("stdx").fs.dirRealpathAlloc(tmp.dir, allocator, ".");
    defer allocator.free(dir);
    const path = try std.fmt.allocPrint(allocator, "{s}/flo.toml", .{dir});
    defer allocator.free(path);
    try std.testing.expectError(error.FileNotFound, loadWithOverrides(allocator, path, null, null, null, null, null, null));
    const f = try @import("stdx").fs.createFileAbsolute(path, .{ .truncate = true });
    try @import("stdx").fs.writeAll(f, generateDefaultConfig());
    @import("stdx").fs.closeFile(f);
    var config = try load(allocator, path);
    defer config.deinit();
    // Loopback, so `server start --dev` takes the generated file.
    try std.testing.expectEqualStrings("127.0.0.1", config.bind);
    try std.testing.expect(!config.trusted_network);
}

test "config: [workflows] missing_action_wait_ms reaches the runtime config, and defaults to ten minutes" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try @import("stdx").fs.dirRealpathAlloc(tmp.dir, allocator, ".");
    defer allocator.free(dir);
    const path = try std.fmt.allocPrint(allocator, "{s}/flo.toml", .{dir});
    defer allocator.free(path);

    const f = try @import("stdx").fs.createFileAbsolute(path, .{ .truncate = true });
    try @import("stdx").fs.writeAll(f, "[workflows]\nmissing_action_wait_ms = 0\n");
    @import("stdx").fs.closeFile(f);
    var set = try load(allocator, path);
    defer set.deinit();
    try std.testing.expectEqual(@as(u64, 0), set.toRuntimeConfig().missing_action_wait_ms);

    var defaults = ServerConfig.init(allocator);
    defer defaults.deinit();
    try std.testing.expectEqual(@as(u64, 600_000), defaults.toRuntimeConfig().missing_action_wait_ms);
}

test "config: [workflows] the four start-rate settings reach the runtime config, each its own field" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try @import("stdx").fs.dirRealpathAlloc(tmp.dir, allocator, ".");
    defer allocator.free(dir);
    const path = try std.fmt.allocPrint(allocator, "{s}/flo.toml", .{dir});
    defer allocator.free(path);

    const f = try @import("stdx").fs.createFileAbsolute(path, .{ .truncate = true });
    try @import("stdx").fs.writeAll(f, "[workflows]\nstart_rate = 11\nstart_burst = 12\nshard_start_rate = 13\nshard_start_burst = 14\n");
    @import("stdx").fs.closeFile(f);
    var set = try load(allocator, path);
    defer set.deinit();
    const l = set.toRuntimeConfig().start_limits;
    try std.testing.expectEqual(@as(u32, 11), l.rate);
    try std.testing.expectEqual(@as(u32, 12), l.burst);
    try std.testing.expectEqual(@as(u32, 13), l.shard_rate);
    try std.testing.expectEqual(@as(u32, 14), l.shard_burst);

    var defaults = ServerConfig.init(allocator);
    defer defaults.deinit();
    try std.testing.expectEqual(start_rate.Limits{}, defaults.toRuntimeConfig().start_limits);
}

test "config: [workflows] a start burst left unset follows its rate; one set stays as set" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try @import("stdx").fs.dirRealpathAlloc(tmp.dir, allocator, ".");
    defer allocator.free(dir);
    const path = try std.fmt.allocPrint(allocator, "{s}/flo.toml", .{dir});
    defer allocator.free(path);
    for ([_]struct { []const u8, start_rate.Limits }{
        .{ "[workflows]\nmax_lap_rate = 100\n", .{} },
        .{ "[workflows]\nstart_rate = 1000\n", .{ .rate = 1000, .burst = 1000 } },
        .{ "[workflows]\nshard_start_rate = 2000\n", .{ .shard_rate = 2000, .shard_burst = 2500 } },
        .{ "[workflows]\nstart_rate = 1000\nstart_burst = 7\nshard_start_rate = 2000\nshard_start_burst = 9\n", .{ .rate = 1000, .burst = 7, .shard_rate = 2000, .shard_burst = 9 } },
    }) |c| {
        const f = try @import("stdx").fs.createFileAbsolute(path, .{ .truncate = true });
        try @import("stdx").fs.writeAll(f, c[0]);
        @import("stdx").fs.closeFile(f);
        var set = try load(allocator, path);
        defer set.deinit();
        try std.testing.expectEqual(c[1], set.toRuntimeConfig().start_limits);
    }
}

test "config: [processing] aggregate_memory_mb reaches the runtime config in bytes, unset stays unset, and 0 or past 1 TiB is refused" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try @import("stdx").fs.dirRealpathAlloc(tmp.dir, allocator, ".");
    defer allocator.free(dir);
    const path = try std.fmt.allocPrint(allocator, "{s}/flo.toml", .{dir});
    defer allocator.free(path);
    for ([_]struct { []const u8, ?u64 }{
        .{ "[processing]\naggregate_memory_mb = 1\n", 1 << 20 },
        .{ "[processing]\naggregate_memory_mb = 1048576\n", 1 << 40 },
        .{ "[processing]\naggregate_memory_mb = 0\n", null },
        .{ "[processing]\naggregate_memory_mb = 1048577\n", null },
    }) |c| {
        const f = try @import("stdx").fs.createFileAbsolute(path, .{ .truncate = true });
        try @import("stdx").fs.writeAll(f, c[0]);
        @import("stdx").fs.closeFile(f);
        const want = c[1] orelse {
            try std.testing.expectError(error.InvalidSetting, load(allocator, path));
            continue;
        };
        var set = try load(allocator, path);
        defer set.deinit();
        try std.testing.expectEqual(@as(?u64, want), set.toRuntimeConfig().aggregateBytes());
    }
    var defaults = ServerConfig.init(allocator);
    defer defaults.deinit();
    try std.testing.expectEqual(@as(?u64, null), defaults.toRuntimeConfig().aggregateBytes());
}

test "config: [workflows] a start-rate setting of 0 or past 1000000 is refused" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try @import("stdx").fs.dirRealpathAlloc(tmp.dir, allocator, ".");
    defer allocator.free(dir);
    const path = try std.fmt.allocPrint(allocator, "{s}/flo.toml", .{dir});
    defer allocator.free(path);
    for ([_][]const u8{ "start_rate", "start_burst", "shard_start_rate", "shard_start_burst" }) |key| {
        for ([_]u32{ 0, 1_000_001 }) |v| {
            var text: [96]u8 = undefined;
            const f = try @import("stdx").fs.createFileAbsolute(path, .{ .truncate = true });
            try @import("stdx").fs.writeAll(f, try std.fmt.bufPrint(&text, "[workflows]\n{s} = {d}\n", .{ key, v }));
            @import("stdx").fs.closeFile(f);
            try std.testing.expectError(error.InvalidSetting, load(allocator, path));
        }
    }
}

test "config: [workflows] max_lap_rate reaches the runtime config and defaults to 256; below 16 or past 65535 is refused" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try @import("stdx").fs.dirRealpathAlloc(tmp.dir, allocator, ".");
    defer allocator.free(dir);
    const path = try std.fmt.allocPrint(allocator, "{s}/flo.toml", .{dir});
    defer allocator.free(path);
    for ([_][]const u8{ "[workflows]\nmax_lap_rate = 1000\n", "[workflows]\nmax_lap_rate = 15\n", "[workflows]\nmax_lap_rate = 65536\n" }, 0..) |text, i| {
        const f = try @import("stdx").fs.createFileAbsolute(path, .{ .truncate = true });
        try @import("stdx").fs.writeAll(f, text);
        @import("stdx").fs.closeFile(f);
        if (i == 0) {
            var set = try load(allocator, path);
            defer set.deinit();
            try std.testing.expectEqual(@as(u32, 1000), set.toRuntimeConfig().max_lap_rate);
        } else if (load(allocator, path)) |s| {
            var set = s;
            set.deinit();
            return error.TestUnexpectedResult;
        } else |_| {}
    }
    var defaults = ServerConfig.init(allocator);
    defer defaults.deinit();
    try std.testing.expectEqual(@as(u32, 256), defaults.toRuntimeConfig().max_lap_rate);
}

test "config: [queues] caps reach the runtime config" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try @import("stdx").fs.dirRealpathAlloc(tmp.dir, allocator, ".");
    defer allocator.free(dir);
    const path = try std.fmt.allocPrint(allocator, "{s}/flo.toml", .{dir});
    defer allocator.free(path);

    const f = try @import("stdx").fs.createFileAbsolute(path, .{ .truncate = true });
    try @import("stdx").fs.writeAll(f, "[queues]\nmax_messages = 3\nmax_bytes = 70000\nshard_held_bytes = 80000\n");
    @import("stdx").fs.closeFile(f);
    var set = try load(allocator, path);
    defer set.deinit();
    const caps = set.toRuntimeConfig().queue_caps;
    try std.testing.expectEqual(@as(u32, 3), caps.max_messages);
    try std.testing.expectEqual(@as(u64, 70000), caps.max_bytes);
    try std.testing.expectEqual(@as(u64, 80000), caps.shard_held_bytes);
}

test "config: [server] max_connections reaches the runtime config, and defaults to 0 (auto)" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try @import("stdx").fs.dirRealpathAlloc(tmp.dir, allocator, ".");
    defer allocator.free(dir);
    const path = try std.fmt.allocPrint(allocator, "{s}/flo.toml", .{dir});
    defer allocator.free(path);

    const f = try @import("stdx").fs.createFileAbsolute(path, .{ .truncate = true });
    try @import("stdx").fs.writeAll(f, "[server]\nmax_connections = 5000\n");
    @import("stdx").fs.closeFile(f);
    var set = try load(allocator, path);
    defer set.deinit();
    try std.testing.expectEqual(@as(u32, 5000), set.toRuntimeConfig().max_connections);

    var defaults = ServerConfig.init(allocator);
    defer defaults.deinit();
    try std.testing.expectEqual(@as(u32, 0), defaults.toRuntimeConfig().max_connections);
}

test "config: [server] max_connections_per_address reaches the runtime config, 0 too, and unset stays unset" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try @import("stdx").fs.dirRealpathAlloc(tmp.dir, allocator, ".");
    defer allocator.free(dir);
    const path = try std.fmt.allocPrint(allocator, "{s}/flo.toml", .{dir});
    defer allocator.free(path);

    for ([_]struct { toml: []const u8, want: u32 }{
        .{ .toml = "[server]\nmax_connections_per_address = 7\n", .want = 7 },
        .{ .toml = "[server]\nmax_connections_per_address = 0\n", .want = 0 },
    }) |c| {
        const f = try @import("stdx").fs.createFileAbsolute(path, .{ .truncate = true });
        try @import("stdx").fs.writeAll(f, c.toml);
        @import("stdx").fs.closeFile(f);
        var set = try load(allocator, path);
        defer set.deinit();
        try std.testing.expectEqual(@as(?u32, c.want), set.toRuntimeConfig().max_connections_per_address);
    }

    var defaults = ServerConfig.init(allocator);
    defer defaults.deinit();
    try std.testing.expectEqual(@as(?u32, null), defaults.toRuntimeConfig().max_connections_per_address);
}

test "config: [server] async_flush bound keys reach the runtime config, default to 3 s / 64 MiB, and refuse out-of-range" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try @import("stdx").fs.dirRealpathAlloc(tmp.dir, allocator, ".");
    defer allocator.free(dir);
    const path = try std.fmt.allocPrint(allocator, "{s}/flo.toml", .{dir});
    defer allocator.free(path);

    const write = struct {
        fn toml(p: []const u8, body: []const u8) !void {
            const f = try @import("stdx").fs.createFileAbsolute(p, .{ .truncate = true });
            try @import("stdx").fs.writeAll(f, body);
            @import("stdx").fs.closeFile(f);
        }
    }.toml;

    // Set values reach the runtime config, including 0 to disable a bound.
    try write(path, "[server]\nasync_flush_bound_seconds = 10\nasync_flush_bound_mb = 128\n");
    var set = try load(allocator, path);
    defer set.deinit();
    try std.testing.expectEqual(@as(u32, 10), set.toRuntimeConfig().async_flush_bound_seconds);
    try std.testing.expectEqual(@as(u32, 128), set.toRuntimeConfig().async_flush_bound_mb);

    try write(path, "[server]\nasync_flush_bound_seconds = 0\nasync_flush_bound_mb = 0\n");
    var off = try load(allocator, path);
    defer off.deinit();
    try std.testing.expectEqual(@as(u32, 0), off.toRuntimeConfig().async_flush_bound_seconds);
    try std.testing.expectEqual(@as(u32, 0), off.toRuntimeConfig().async_flush_bound_mb);

    // Defaults when absent.
    var defaults = ServerConfig.init(allocator);
    defer defaults.deinit();
    try std.testing.expectEqual(@as(u32, 3), defaults.toRuntimeConfig().async_flush_bound_seconds);
    try std.testing.expectEqual(@as(u32, 64), defaults.toRuntimeConfig().async_flush_bound_mb);

    // Out of range is refused, not clamped — a bad bound shouldn't run.
    try write(path, "[server]\nasync_flush_bound_seconds = 99999\n");
    try std.testing.expectError(error.InvalidSetting, load(allocator, path));
    try write(path, "[server]\nasync_flush_bound_mb = 99999999\n");
    try std.testing.expectError(error.InvalidSetting, load(allocator, path));
}

test "config: [workers] timeouts reach the runtime config, and default when absent" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try @import("stdx").fs.dirRealpathAlloc(tmp.dir, allocator, ".");
    defer allocator.free(dir);
    const path = try std.fmt.allocPrint(allocator, "{s}/flo.toml", .{dir});
    defer allocator.free(path);

    const f = try @import("stdx").fs.createFileAbsolute(path, .{ .truncate = true });
    try @import("stdx").fs.writeAll(f, "[workers]\nheartbeat_timeout_ms = 5000\nremove_after_ms = 60000\n");
    @import("stdx").fs.closeFile(f);
    var set = try load(allocator, path);
    defer set.deinit();
    const rt = set.toRuntimeConfig();
    try std.testing.expectEqual(@as(u64, 5000), rt.worker_heartbeat_timeout_ms);
    try std.testing.expectEqual(@as(u64, 60000), rt.worker_remove_after_ms);

    var defaults = ServerConfig.init(allocator);
    defer defaults.deinit();
    try std.testing.expectEqual(@as(u64, 90_000), defaults.toRuntimeConfig().worker_heartbeat_timeout_ms);
    try std.testing.expectEqual(@as(u64, 600_000), defaults.toRuntimeConfig().worker_remove_after_ms);
}

test "config: plaintext_clients declares a trusted network by its one exact value" {
    try std.testing.expect(isTrustedNetwork("trusted-network"));
    for ([_][]const u8{ "", "trusted", "Trusted-Network", "trusted-network ", "true", "yes" }) |v| {
        try std.testing.expect(!isTrustedNetwork(v));
    }

    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try @import("stdx").fs.dirRealpathAlloc(tmp.dir, allocator, ".");
    defer allocator.free(dir);
    const path = try std.fmt.allocPrint(allocator, "{s}/flo.toml", .{dir});
    defer allocator.free(path);
    for ([_]struct { toml: []const u8, trusted: ?bool }{
        .{ .toml = "[server]\nplaintext_clients = \"trusted-network\"\n", .trusted = true },
        .{ .toml = "[server]\nport = 9000\n", .trusted = false },
        .{ .toml = "[server]\nplaintext_clients = \"trusted\"\n", .trusted = null },
    }) |c| {
        const f = try @import("stdx").fs.createFileAbsolute(path, .{ .truncate = true });
        try @import("stdx").fs.writeAll(f, c.toml);
        @import("stdx").fs.closeFile(f);
        if (c.trusted) |want| {
            var config = try load(allocator, path);
            defer config.deinit();
            try std.testing.expectEqual(want, config.trusted_network);
        } else {
            try std.testing.expectError(error.InvalidSetting, load(allocator, path));
        }
    }
}

test "config: [server] request_receive_timeout_ms reaches the runtime config, defaults to 15 s, and refuses 0 and out-of-range" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try @import("stdx").fs.dirRealpathAlloc(tmp.dir, allocator, ".");
    defer allocator.free(dir);
    const path = try std.fmt.allocPrint(allocator, "{s}/flo.toml", .{dir});
    defer allocator.free(path);
    const write = struct {
        fn toml(p: []const u8, body: []const u8) !void {
            const f = try @import("stdx").fs.createFileAbsolute(p, .{ .truncate = true });
            try @import("stdx").fs.writeAll(f, body);
            @import("stdx").fs.closeFile(f);
        }
    }.toml;

    try write(path, "[server]\nrequest_receive_timeout_ms = 2500\n");
    var set = try load(allocator, path);
    defer set.deinit();
    try std.testing.expectEqual(@as(u32, 2500), set.toRuntimeConfig().request_receive_timeout_ms);

    var defaults = ServerConfig.init(allocator);
    defer defaults.deinit();
    try std.testing.expectEqual(@as(u32, 15_000), defaults.toRuntimeConfig().request_receive_timeout_ms);

    for ([_][]const u8{ "0", "999", "600001" }) |bad| {
        var buf: [64]u8 = undefined;
        try write(path, try std.fmt.bufPrint(&buf, "[server]\nrequest_receive_timeout_ms = {s}\n", .{bad}));
        if (load(allocator, path)) |c| {
            var cfg = c;
            cfg.deinit();
            return error.TestUnexpectedResult;
        } else |_| {}
    }
}
