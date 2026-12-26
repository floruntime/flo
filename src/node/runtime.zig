//! Node Runtime — boot sequence, thread management, graceful shutdown
//!
//! The Runtime is the top-level lifecycle manager for a Flo node.
//!
//! ## Boot Sequence
//!
//! 1. Detect CPU count (or use configured shard count)
//! 2. Create per-shard pipes (acceptor → shard hand-off)
//! 3. Spawn N Shard threads
//! 4. Wait for all shards to be ready
//! 5. Spawn Acceptor thread → bind + listen
//! 6. Enter steady state
//!
//! ## Shutdown (reverse order)
//!
//! 1. Stop Acceptor (close listen socket)
//! 2. Send shutdown to each shard's inbox
//! 3. Join all shard threads
//! 4. Clean up pipes and resources

const std = @import("std");
const builtin = @import("builtin");
const stdx = @import("stdx");
const log = @import("stdx").log;
const shard_mod = @import("shard.zig");
const Shard = shard_mod.Shard;
const Acceptor = @import("acceptor.zig").Acceptor;
const Mailbox = @import("mailbox.zig").Mailbox;
const InboxMessage = @import("inbox.zig").Message;
const proto = @import("../protocol/proto.zig");
const server_config = @import("../config/server.zig");
const listen = @import("../config/listen.zig");
const Durability = server_config.Durability;
const TieredLogConfig = @import("../config/tiered_log.zig").TieredLogConfig;
const memory_budget = @import("memory_budget.zig");
const RaftNetwork = @import("../raft/network.zig").RaftNetwork;
const RaftNodeConfig = @import("../raft/node.zig").Config;
const RaftQueue = @import("../raft/raft_queue.zig").RaftQueue;
const RAFT_QUEUE_CAPACITY = @import("../raft/network.zig").RAFT_QUEUE_CAPACITY;
const cluster_config = @import("../config/cluster.zig");
const offline = @import("offline.zig");
const raft_hard_state = @import("../raft/hard_state.zig");
const ActionsHandler = @import("../actions/handler.zig").ActionsHandler;
const manifest = @import("manifest.zig");
const data_format = @import("data_format.zig");
const ns_table = @import("../namespace/table.zig");
const access_hub = @import("../access/hub.zig");
const mint_mod = @import("../access/mint.zig");
const DashboardServer = @import("dashboard/mod.zig").DashboardServer;
const DashboardServerConfig = @import("dashboard/mod.zig").DashboardServerConfig;
const DashboardContext = @import("dashboard/api.zig").DashboardContext;
const MetricsRegistry = @import("../metrics/registry.zig").MetricsRegistry;
const HttpMetricsServer = @import("../metrics/http_server.zig").HttpMetricsServer;
const BulkIo = @import("../storage/bulk_io.zig").BulkIo;
const BulkTasks = @import("../storage/bulk_io.zig").BulkTasks;
const NodeHealth = @import("health.zig").NodeHealth;

/// Runtime configuration produced by ServerConfig.toRuntimeConfig()
///
/// ## Port Derivation
///
/// Auxiliary ports (metrics, dashboard, raft) default to 0, meaning
/// "derive from listen_port + offset". Use the `effective*Port()` methods
/// instead of accessing the port fields directly. This allows running multiple
/// instances with a single `--port` flag:
///
///   --port 10000  →  metrics=10001, dashboard=10002, raft=10500
///
pub const RuntimeConfig = struct {
    // =========================================================================
    // Port Offset Constants
    // =========================================================================
    // All auxiliary ports are derived from the base listen_port when set to 0.
    // This allows running multiple instances with a single --port flag.
    pub const PORT_OFFSET_METRICS: u16 = 1; // listen_port + 1
    pub const PORT_OFFSET_DASHBOARD: u16 = 2; // listen_port + 2
    pub const PORT_OFFSET_RAFT: u16 = 500; // listen_port + 500

    num_shards: u16 = 0,
    data_dir: []const u8 = "~/.flo/data",

    /// TCP port for client connections (default: 9000)
    listen_port: u16 = 9000,
    /// Loopback unless asked: nothing on it is encrypted, keys included.
    listen_addr: []const u8 = "127.0.0.1",
    /// `--dev`: one node on loopback, for one person, that asks no client
    /// for a key and so starts without an admin socket if it must. The
    /// dashboard runs only with it.
    dev: bool = false,
    /// `[server] plaintext_clients = "trusted-network"`; without it no
    /// listener binds off loopback.
    trusted_network: bool = false,

    durability: Durability = .async_flush,
    /// Whether each shard writes a snapshot at its bars and, with `on`,
    /// starts from one: a lone server only.
    snapshots: server_config.Snapshots = .off,
    tiered_log: TieredLogConfig = .{},

    metrics_enabled: bool = true,
    /// Port for HTTP metrics server (0 = derive from listen_port + 1)
    metrics_port: u16 = 0,
    /// Bind address for the metrics server. Was parsed from `[metrics] bind`
    /// and then dropped on the floor — the exporter always listened on
    /// 0.0.0.0 regardless of what the operator configured.
    metrics_bind: []const u8 = "127.0.0.1",

    /// Only with `dev`: the dashboard authenticates no one yet.
    dashboard_enabled: bool = false,
    /// Port for dashboard HTTP server (0 = derive from listen_port + 2)
    dashboard_port: u16 = 0,
    /// Localhost unless a test asks: the dashboard authenticates no one yet.
    dashboard_bind: []const u8 = "127.0.0.1",
    dashboard_cors_origins: ?[]const u8 = null,
    dashboard_hosts: ?[]const u8 = null,

    /// Start the peer-facing Raft listener even without seeds. See
    /// `ClusterConfig.enabled`.
    cluster_enabled: bool = false,
    cluster_node_id: u32 = 0,
    /// Port for Raft RPC communication (0 = derive from listen_port + 500)
    cluster_raft_port: u16 = 0,
    cluster_seeds: []const []const u8 = &.{},
    /// Proven by every peer before it is one; required with the listener.
    cluster_secret: ?[]const u8 = null,
    /// `[cluster] client_keys = "not-checked"`. A cluster asks no client for
    /// a key, and doesn't start until the operator says they know.
    cluster_client_keys_unchecked: bool = false,
    /// The one timing knob: a leader unheard for this long is replaced.
    /// Election timeouts are [½, 1] × this, heartbeats a sixth of it.
    cluster_failover_timeout_ms: u32 = 1500,
    /// Where the admin socket listens; null for admin.sock in the data dir.
    admin_socket: ?[]const u8 = null,
    /// The key the operator set for the first admin. Not this node's to
    /// keep: wiped once the first admin exists, or can't be made here.
    admin_seed: ?*@import("../access/key_text.zig").Held = null,
    /// A worker silent this long is unhealthy; this long, removed.
    worker_heartbeat_timeout_ms: u64 = 90_000,
    max_txn_ops: u16 = @import("../protocol/limits.zig").DEFAULT_MAX_OPS_PER_TXN,
    max_txn_bytes: u32 = @import("../protocol/limits.zig").DEFAULT_MAX_BYTES_PER_TXN,
    /// What queues may hold (`[queues]`), stamped into the enqueues this
    /// node proposes when it leads.
    queue_caps: @import("../queue/handler.zig").Caps = .{},
    /// How many client connections the node holds at once. 0 derives it from
    /// the open-file limit and the node's memory (`connectionCap`); a set
    /// value is used as given. Over it, a new connection is accepted and closed
    /// at once rather than held.
    max_connections: u32 = 0,
    /// `[server] request_receive_timeout_ms`: each shard's receive deadline.
    request_receive_timeout_ms: u32 = 15_000,
    /// How many of those one address may hold; 0 = no per-address cap, null =
    /// not set: a share of them (`connectionsPerAddress`).
    max_connections_per_address: ?u32 = null,
    /// With async_flush, refuse new writes once flushing has been failing for
    /// this many seconds, or this many MiB sit unflushed — rather than ack more
    /// writes that aren't on disk. 0 on either disables that bound. No effect
    /// under sync, which already refuses a write it can't flush.
    async_flush_bound_seconds: u32 = 3,
    async_flush_bound_mb: u32 = 64,
    worker_remove_after_ms: u64 = 600_000,
    /// How long a workflow step waits for its action to be registered.
    missing_action_wait_ms: u64 = 600_000,
    /// The most laps a second a workflow definition may ask for.
    max_lap_rate: u32 = @import("../workflow/pacing.zig").DEFAULT_MAX_RATE,
    /// How fast namespaces may start runs on a shard.
    start_limits: @import("../workflow/start_rate.zig").Limits = .{},
    /// What each shard keeps for its jobs' aggregates; null = not set: by the
    /// node's memory.
    aggregate_memory_mb: ?u32 = null,

    pub fn aggregateBytes(self: RuntimeConfig) ?u64 {
        return if (self.aggregate_memory_mb) |mb| @as(u64, mb) << 20 else null;
    }

    // =========================================================================
    // Port Derivation Methods
    // =========================================================================
    // Use these instead of accessing port fields directly.
    //
    // `listen_port = 0` means "bind an ephemeral port", so it is not a base an
    // offset can be added to: listen_port + 1 is port 1, + 2 is port 2, + 500 is
    // port 500 — all privileged, and all refused on Linux without
    // CAP_NET_BIND_SERVICE. An unresolved base therefore derives an unresolved
    // (ephemeral) port rather than a low one.

    /// Get effective metrics port (derives from listen_port + 1 if set to 0)
    pub fn effectiveMetricsPort(self: RuntimeConfig) u16 {
        if (self.metrics_port > 0) return self.metrics_port;
        if (self.listen_port == 0) return 0;
        return self.listen_port +| PORT_OFFSET_METRICS;
    }

    /// Get effective dashboard port (derives from listen_port + 2 if set to 0)
    pub fn effectiveDashboardPort(self: RuntimeConfig) u16 {
        if (self.dashboard_port > 0) return self.dashboard_port;
        if (self.listen_port == 0) return 0;
        return self.listen_port +| PORT_OFFSET_DASHBOARD;
    }

    /// Get effective Raft RPC port (derives from listen_port + 500 if set to 0)
    pub fn effectiveRaftPort(self: RuntimeConfig) u16 {
        if (self.cluster_raft_port > 0) return self.cluster_raft_port;
        if (self.listen_port == 0) return 0;
        return self.listen_port +| PORT_OFFSET_RAFT;
    }

    /// Whether this node should bring up the peer-facing Raft listener.
    ///
    /// True when peers are possible: the operator started the first member
    /// (`--cluster`, `[cluster] enabled`) or named seeds to join. A plain
    /// single-node server leaves the port unbound.
    pub fn clusterListenerWanted(self: RuntimeConfig) bool {
        return self.cluster_enabled or self.cluster_seeds.len > 0;
    }

    /// What the node does with clients' keys. Only `--dev` and a cluster ask
    /// for none, whatever address the node listens on.
    pub fn clientKeys(self: RuntimeConfig) access_hub.ClientKeys {
        return if (self.dev or self.clusterListenerWanted()) .check else .require;
    }

    /// Refuses, before a start touches anything, to serve where no key is
    /// asked for and nobody said so.
    fn judgeKeys(self: RuntimeConfig) error{ DashboardWithoutDev, ClusterKeysNotChecked }!void {
        if (self.dashboard_enabled and !self.dev) {
            log.err("[dashboard] enabled = true without --dev: the dashboard authenticates no one yet", .{});
            return error.DashboardWithoutDev;
        }
        if (self.clusterListenerWanted() and !self.cluster_client_keys_unchecked) {
            log.err("cluster: no client is asked for a key, and [cluster] client_keys doesn't say \"not-checked\"", .{});
            return error.ClusterKeysNotChecked;
        }
    }

    /// Judges the address of every listener that is on, before a start
    /// touches anything, and returns the client port's.
    fn judgeBinds(self: RuntimeConfig) error{ InvalidBindAddress, UntrustedBind }![4]u8 {
        if (self.metrics_enabled) _ = try self.judgeBind("[metrics]", self.metrics_bind);
        if (self.dashboard_enabled) _ = try self.judgeBind("[dashboard]", self.dashboard_bind);
        return self.judgeBind("[server]", self.listen_addr);
    }

    fn judgeBind(self: RuntimeConfig, section: []const u8, bind: []const u8) error{ InvalidBindAddress, UntrustedBind }![4]u8 {
        switch (listen.bindRule(bind, self.trusted_network and !self.dev)) {
            .ok => |ip| return ip,
            .invalid => {
                log.err("{s} bind '{s}' isn't an IPv4 address or localhost", .{ section, bind });
                return error.InvalidBindAddress;
            },
            .untrusted => {
                if (self.dev) log.err("{s} bind {s} is off loopback, and --dev serves on loopback only", .{ section, bind }) else log.err("{s} bind {s} is off loopback and [server] plaintext_clients isn't \"trusted-network\"", .{ section, bind });
                return error.UntrustedBind;
            },
        }
    }
};

/// Node runtime — manages shard threads, acceptor thread, and lifecycle.
pub const LOCK_FILENAME = data_format.LOCK_FILENAME;

pub const ADMIN_SOCKET_FILENAME = data_format.ADMIN_SOCKET_FILENAME;

/// The admin socket's path: `configured`, else admin.sock in `data_dir`.
/// Both are expanded already. The server and the CLI agree through this.
pub fn adminSocketPath(buf: []u8, data_dir: []const u8, configured: ?[]const u8) error{NoSpaceLeft}![]const u8 {
    if (configured) |c| return std.fmt.bufPrint(buf, "{s}", .{c});
    return std.fmt.bufPrint(buf, "{s}/{s}", .{ data_dir, ADMIN_SOCKET_FILENAME });
}

/// Why the bound admin socket `file` can't be the node's admin door, or
/// null when it can. The socket is the only check on admin commands, so it
/// must be a socket this user owns that no group or other user may open.
/// The server sets 0600 before listening; this catches a file system that
/// doesn't keep that.
pub fn adminSocketUnsafe(file: stdx.fs.Meta, uid: u32) ?[]const u8 {
    if (!file.isSocket()) return "is not a socket";
    if (file.uid != uid) return "is owned by another user";
    if (file.mode & 0o077 != 0) return "can be opened by its group or by other users";
    return null;
}

/// Why the data directory can't be this node's, or null when it can. The
/// admin socket and the first admin's key live in it, and on some systems a
/// socket's own mode doesn't keep others out: nobody else may reach them.
pub fn dataDirUnsafe(dir: stdx.fs.Meta, uid: u32) ?[]const u8 {
    if (dir.uid != uid) return "is owned by another user";
    if (dir.mode & 0o077 != 0) return "can be entered or read by its group or by other users";
    return null;
}

/// Make `dir` owner-only, saying so when group or other could get in, and
/// louder when it may still be open. Only the directory itself.
pub fn tightenDataDir(dir: []const u8) stdx.fs.Tightened {
    const t = stdx.fs.tightenDir(dir, std.c.geteuid());
    switch (t) {
        .already => {},
        .made => log.warn("{s} was readable by other users; it is now owner-only (0700)", .{dir}),
        .failed => log.err("could not make {s} owner-only (0700): other local users may be able to read it. It must be this user's own directory, on a file system that keeps modes", .{dir}),
    }
    return t;
}

/// Directories this start made owner-only, and those it couldn't: counted
/// apart in /status and /metrics.
pub const DirsTightened = struct {
    made: u32 = 0,
    failed: u32 = 0,

    pub fn add(self: *DirsTightened, t: stdx.fs.Tightened) void {
        switch (t) {
            .already => {},
            .made => self.made += 1,
            .failed => self.failed += 1,
        }
    }
};

/// Take the data dir's lock, or refuse if another server holds it. The lock
/// is the OS's (flock), so it goes when the holder exits, however it exits.
pub fn lockDataDir(data_dir: []const u8) !stdx.fs.File {
    try stdx.fs.makePath(data_dir);
    return lockMade(data_dir);
}

/// Whether `data_dir` holds a lock file, held or not.
pub fn lockFileExists(data_dir: []const u8) bool {
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = std.fmt.bufPrint(&buf, "{s}/{s}", .{ data_dir, LOCK_FILENAME }) catch return false;
    stdx.fs.access(path, .{}) catch return false;
    return true;
}

/// Removes `data_dir`'s lock file: for a command that made it and then
/// refused the directory, so a refusal leaves nothing behind. The lock
/// itself goes when its holder closes it.
pub fn removeLockFile(data_dir: []const u8) void {
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = std.fmt.bufPrint(&buf, "{s}/{s}", .{ data_dir, LOCK_FILENAME }) catch return;
    stdx.fs.deleteFile(path) catch {};
}

/// The same lock for an offline tool, which must not create a data dir a
/// mistyped path names.
pub fn lockExistingDataDir(data_dir: []const u8) !stdx.fs.File {
    const dir = stdx.fs.openDir(data_dir, .{}) catch |err| switch (err) {
        error.FileNotFound => {
            log.err("data dir {s} does not exist", .{data_dir});
            return error.DataDirMissing;
        },
        else => return err,
    };
    stdx.fs.closeDir(dir);
    return lockMade(data_dir);
}

fn lockMade(data_dir: []const u8) !stdx.fs.File {
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&buf, "{s}/{s}", .{ data_dir, LOCK_FILENAME });
    const file = stdx.fs.createFile(path, .{ .truncate = false, .lock = .exclusive, .lock_nonblocking = true }) catch |err| switch (err) {
        error.WouldBlock => {
            log.err("data dir {s} is in use by another flo server ({s} is locked); stop that server, or give this one another --data-dir", .{ data_dir, LOCK_FILENAME });
            return error.DataDirInUse;
        },
        else => return err,
    };
    if (otherProcessCanLock(path)) {
        var fs_buf: [64]u8 = undefined;
        log.warn("data dir {s} is on a filesystem ({s}) that doesn't enforce flock between processes: nothing stops a second flo server on it, and two servers on one data dir lose data. Put the data dir on a local filesystem (for Docker on a Mac, a named volume, not a bind mount)", .{ data_dir, filesystemOf(data_dir, &fs_buf) orelse "unknown" });
    }
    return file;
}

/// Whether another process can take the exclusive lock this one holds on
/// `path`, i.e. whether the filesystem ignores flock (Docker Desktop's Mac
/// bind mounts do). The probe is a forked child, not a second fd here: NFS
/// emulates flock with per-process POSIX locks, which a second fd in the same
/// process would take. The child only opens, tries LOCK_NB and exits, so it
/// can't block or outlive the check.
fn otherProcessCanLock(path: []const u8) bool {
    var buf: [std.fs.max_path_bytes:0]u8 = undefined;
    if (path.len >= buf.len) return false;
    @memcpy(buf[0..path.len], path);
    buf[path.len] = 0;

    const pid = std.c.fork();
    if (pid < 0) return false;
    if (pid == 0) {
        const fd = std.c.open(&buf, .{ .ACCMODE = .RDONLY, .CLOEXEC = true });
        std.c._exit(if (fd >= 0 and std.c.flock(fd, std.posix.LOCK.EX | std.posix.LOCK.NB) == 0) 0 else 1);
    }
    var status: c_int = 0;
    while (std.c.waitpid(pid, &status, 0) < 0) {
        if (std.c._errno().* != @backingInt(std.c.E.INTR)) return false;
    }
    return std.c.W.IFEXITED(@bitCast(status)) and std.c.W.EXITSTATUS(@bitCast(status)) == 0;
}

/// The type of the filesystem `dir` is on ("ext4", "nfs4", "fakeowner"), from the longest matching mount
/// point in /proc/self/mountinfo. Null off Linux or when it can't be read.
fn filesystemOf(dir: []const u8, out: []u8) ?[]const u8 {
    if (@import("builtin").os.tag != .linux) return null;
    var real_buf: [std.fs.max_path_bytes]u8 = undefined;
    const real_len = stdx.fs.cwd().realPathFile(stdx.io.instance(), dir, &real_buf) catch return null;
    const real = real_buf[0..real_len];
    var buf: [64 * 1024]u8 = undefined;
    const text = stdx.fs.readFile("/proc/self/mountinfo", &buf) catch return null;
    var best_len: usize = 0;
    var best: ?[]const u8 = null;
    var lines = std.mem.splitScalar(u8, text, '\n');
    while (lines.next()) |line| {
        // "id parent maj:min root mount-point options... - fstype source ..."
        var fields = std.mem.tokenizeScalar(u8, line, ' ');
        for (0..4) |_| _ = fields.next() orelse break;
        const mount_point = fields.next() orelse continue;
        const sep = std.mem.indexOf(u8, line, " - ") orelse continue;
        var after = std.mem.tokenizeScalar(u8, line[sep + 3 ..], ' ');
        const fstype = after.next() orelse continue;
        // Mount points with spaces are escaped (\040); those never match.
        const under = std.mem.eql(u8, mount_point, "/") or (std.mem.startsWith(u8, real, mount_point) and
            (real.len == mount_point.len or real[mount_point.len] == '/'));
        if (under and mount_point.len >= best_len) {
            best_len = mount_point.len;
            best = fstype;
        }
    }
    const fstype = best orelse return null;
    const n = @min(fstype.len, out.len);
    @memcpy(out[0..n], fstype[0..n]);
    return out[0..n];
}

pub const Runtime = struct {
    allocator: std.mem.Allocator,
    config: RuntimeConfig,

    /// Effective shard count (auto-detected or configured).
    shard_count: u16,

    /// The node's live count of held client connections, for the acceptor's
    /// connection cap: the acceptor reserves a slot before hand-off, a shard
    /// releases it when the connection closes. Owned here so the cap holds
    /// whether or not metrics are on, and lives as long as the shards and the
    /// acceptor that point at it.
    active_connections: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),
    /// Client connections per peer address, for the same lifetime: the
    /// acceptor takes a slot, the closing shard gives it back.
    per_address: @import("acceptor.zig").PerAddress,

    /// Per-shard state. Each shard runs on its own thread.
    shards: ?[]Shard,

    /// Per-shard pipes: [i][0] = read (shard), [i][1] = write (acceptor).
    pipes: ?[][2]i32,

    /// Shard threads.
    shard_threads: ?[]std.Thread,
    /// What the shards share while they stop, so each can answer the
    /// others' clients before any closes its sockets.
    stopping: Shard.Stopping,

    /// Acceptor.
    acceptor: ?Acceptor,

    /// Acceptor thread.
    acceptor_thread: ?std.Thread,
    /// The admin socket's path while it listens, to remove at stop.
    admin_path_buf: [std.fs.max_path_bytes]u8 = undefined,
    admin_path_len: usize = 0,
    /// The file it bound: only that is removed at stop.
    admin_file: ?stdx.fs.Meta = null,
    /// What a test says the bound admin socket looks like, in place of the
    /// file system's answer: no test can make a file system drop a mode.
    test_data_dir: if (builtin.is_test) ?stdx.fs.Meta else void = if (builtin.is_test) null else {},
    /// What a test says of `stdx.net.ownUidShared`, in place of the system.
    test_uid_shared: if (builtin.is_test) ?stdx.net.UidShared else void = if (builtin.is_test) null else {},
    test_admin_file: if (builtin.is_test) ?stdx.fs.Meta else void = if (builtin.is_test) null else {},

    /// Write-ends of shard pipes (slice into pipes for acceptor).
    pipe_write_ends: ?[]i32,

    /// Whether the runtime has been started.
    started: bool,

    /// Raft networking layer for cluster entry replication.
    raft_network: ?*RaftNetwork,
    /// Reads of sealed segments off the shard threads, for a leader's peers:
    /// only when there can be peers.
    bulk_io: ?*BulkIo = null,
    /// The thread snapshots are written on; none when no shard writes them.
    bulk_tasks: ?*BulkTasks = null,
    /// Frames from peers to shard 0; owned here, outlives both ends.
    raft_queue: ?*RaftQueue,

    /// Dashboard HTTP server (serves REST API + static files).
    dashboard_server: ?*DashboardServer,

    /// Dashboard context (metrics + shard info for API handlers).
    dashboard_ctx: ?*DashboardContext,

    /// Metrics registry for dashboard and Prometheus endpoint.
    metrics_registry: ?*MetricsRegistry,

    /// Prometheus exporter (serves GET /metrics on the metrics port).
    metrics_server: ?*HttpMetricsServer,

    /// Each shard's published state, for /ready and /status. Outlives both
    /// HTTP servers.
    health: ?*NodeHealth,
    /// The node's namespace table: shard 0 publishes it, every shard reads it.
    namespaces: ?*ns_table.Table = null,
    /// The node's access hub: shard 0 publishes key tables to every shard
    /// through it.
    access: ?*access_hub.Hub = null,

    /// Every shard's mailbox — allocated during wirePeerMailboxes, freed on deinit.
    peer_mailboxes_slice: ?[]*Mailbox,

    /// Cross-shard shard pointer array — allocated during wirePeerShards, freed on deinit.
    peer_shards_slice: ?[]*Shard,

    /// Held for the runtime's life: a second server on the same data dir
    /// would interleave writes to the same segments and manifest.
    data_dir_lock: ?stdx.fs.File,
    /// Directories this start found open to other users, the data
    /// directory's root then each shard's: made owner-only, or not.
    data_dir_tightened: DirsTightened = .{},

    /// The client port this runtime bound: the configured one, or the one
    /// the OS picked for port 0. 0 before `start` binds it.
    client_port: u16 = 0,

    /// Told the ports once the HTTP listeners are up, before the shards
    /// replay: with port 0 the only way to reach a booting node.
    on_listening: ?Listening = null,

    pub const Listening = struct {
        ctx: *anyopaque,
        f: *const fn (ctx: *anyopaque, ports: Ports) void,
    };

    /// The ports this node bound; null for a listener it does not run.
    /// The peer port is bound after the HTTP listeners, so it is null
    /// until then.
    pub const Ports = struct {
        client: u16,
        peer: ?u16,
        metrics: ?u16,
        dashboard: ?u16,
    };

    pub fn ports(self: *const Runtime) Ports {
        return .{
            .client = self.client_port,
            .peer = if (self.raft_network) |rn| rn.listen_port else null,
            .metrics = if (self.metrics_server) |ms| ms.port else null,
            .dashboard = if (self.dashboard_server) |ds| ds.config.port else null,
        };
    }

    pub fn init(allocator: std.mem.Allocator, config: RuntimeConfig) !Runtime {
        if (config.num_shards > server_config.MAX_SHARDS) {
            log.err("shards = {d}: at most {d} per node", .{ config.num_shards, server_config.MAX_SHARDS });
            return error.InvalidShardCount;
        }
        // A cluster replicates one shard until every shard has a group, so
        // an automatic count resolves to one there; an explicit larger
        // count is refused at start.
        const shard_count = if (config.clusterListenerWanted() and config.num_shards == 0) 1 else detectShardCount(config.num_shards);

        return .{
            .allocator = allocator,
            .config = config,
            .shard_count = shard_count,
            .shards = null,
            .pipes = null,
            .shard_threads = null,
            .stopping = .{},
            .acceptor = null,
            .acceptor_thread = null,
            .pipe_write_ends = null,
            .started = false,
            .raft_network = null,
            .raft_queue = null,
            .dashboard_server = null,
            .dashboard_ctx = null,
            .metrics_registry = null,
            .metrics_server = null,
            .health = null,
            .data_dir_lock = null,
            .peer_mailboxes_slice = null,
            .peer_shards_slice = null,
            // Not set, `start` gives it its share of the cap worked out there.
            .per_address = .init(allocator, config.max_connections_per_address orelse 0),
        };
    }

    /// Only a server that runs alone writes snapshots. A member's would
    /// have to agree with its group's, and be installed on a member that
    /// fell behind it: neither is built.
    fn snapshotsFit(role: shard_mod.ClusterRole, snapshots: server_config.Snapshots) error{SnapshotsNeedLoneNode}!void {
        if (role != .single and snapshots != .off) return error.SnapshotsNeedLoneNode;
    }

    /// Stops the snapshot thread, as the bulk thread is stopped: before the
    /// shards whose jobs it holds are freed.
    fn freeBulkTasks(self: *Runtime) void {
        const tasks = self.bulk_tasks orelse return;
        tasks.deinit();
        self.allocator.destroy(tasks);
        self.bulk_tasks = null;
    }

    pub fn deinit(self: *Runtime) void {
        if (self.started) {
            self.stop();
        }
        defer self.per_address.deinit();

        // Clean up dashboard
        if (self.dashboard_server) |server| {
            server.deinit();
            self.allocator.destroy(server);
            self.dashboard_server = null;
        }
        if (self.dashboard_ctx) |ctx| {
            self.allocator.destroy(ctx);
            self.dashboard_ctx = null;
        }
        // Stop the exporter before freeing the registry it reads from.
        if (self.metrics_server) |ms| {
            ms.deinit();
            self.allocator.destroy(ms);
            self.metrics_server = null;
        }
        if (self.health) |h| {
            h.deinit(self.allocator);
            self.allocator.destroy(h);
            self.health = null;
        }
        if (self.namespaces) |t| {
            t.destroy();
            self.namespaces = null;
        }

        // Clean up raft network, then the queue it fed (the shards that
        // drained it have stopped by now).
        if (self.raft_network) |rn| {
            rn.deinit();
            self.allocator.destroy(rn);
            self.raft_network = null;
        }
        if (self.raft_queue) |q| {
            q.deinit();
            self.allocator.destroy(q);
            self.raft_queue = null;
        }

        // Clean up pipes
        if (self.pipes) |pipes| {
            for (pipes) |pipe| {
                if (pipe[0] >= 0) _ = std.c.close(pipe[0]);
                if (pipe[1] >= 0) _ = std.c.close(pipe[1]);
            }
            self.allocator.free(pipes);
        }

        if (self.peer_mailboxes_slice) |s| {
            self.allocator.free(s);
            self.peer_mailboxes_slice = null;
        }

        // Clean up peer shards array
        if (self.peer_shards_slice) |s| {
            self.allocator.free(s);
            self.peer_shards_slice = null;
        }

        // Before the shards: it may still be writing into their buffers, on a
        // start that failed after it began as well as after a stop.
        if (self.bulk_io) |bulk| {
            bulk.deinit();
            self.allocator.destroy(bulk);
            self.bulk_io = null;
        }
        self.freeBulkTasks();

        // Clean up shards
        if (self.shards) |shards| {
            for (shards) |*shard| {
                shard.deinit();
            }
            self.allocator.free(shards);
        }
        // After the shards: each releases its access copy into it.
        if (self.access) |h| {
            h.destroy();
            self.access = null;
        }

        if (self.shard_threads) |threads| {
            self.allocator.free(threads);
        }

        if (self.pipe_write_ends) |ends| {
            self.allocator.free(ends);
        }

        // After everything that records into it: the shards hold it, and the
        // Raft network's peers set the linked-peers gauge as they close.
        if (self.metrics_registry) |metrics| {
            metrics.deinit();
            self.allocator.destroy(metrics);
            self.metrics_registry = null;
        }

        // Last: everything that writes to the data dir has stopped.
        if (self.data_dir_lock) |f| {
            stdx.fs.closeFile(f);
            self.data_dir_lock = null;
        }
    }

    const NodeIdentity = struct {
        id: u32,
        source: enum { stored, configured, derived },
    };

    /// The id this node runs under. Shard 0's HARDSTATE wins once it exists;
    /// a configured id that disagrees with it is refused rather than split
    /// into "the id on disk" and "the id on the wire".
    fn resolveClusterNodeId(self: *Runtime, data_dir: []const u8) !NodeIdentity {
        var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
        const shard0_dir = try std.fmt.bufPrint(&dir_buf, "{s}/{d:0>5}", .{ data_dir, 0 });
        const stored: ?u32 = blk: {
            const hs = raft_hard_state.load(shard0_dir) catch |err| {
                log.err("cluster: cannot read {s}/{s}: {s}", .{ shard0_dir, raft_hard_state.FILENAME, @errorName(err) });
                return err;
            };
            const h = hs orelse break :blk null;
            break :blk if (h.node_id != 0) h.node_id else null;
        };
        const configured: ?u32 = if (self.config.cluster_node_id > 0) self.config.cluster_node_id else null;

        if (stored != null and configured != null and stored.? != configured.?) {
            log.err("cluster: data dir {s} belongs to node {d} but [cluster] node_id = {d}; `flo server inspect --data-dir {s}` shows what it holds. Remove node_id from the config to keep this data, or point data_dir at an empty directory to start a new node", .{ data_dir, stored.?, configured.?, data_dir });
            return error.NodeIdMismatch;
        }
        if (stored) |id| return .{ .id = id, .source = .stored };
        if (configured) |id| return .{ .id = id, .source = .configured };

        var host_buf: [std.posix.HOST_NAME_MAX]u8 = undefined;
        const host = std.posix.gethostname(&host_buf) catch "localhost";
        return .{ .id = cluster_config.ClusterConfig.generateNodeId(host, self.client_port), .source = .derived };
    }

    /// Start the runtime: create shards, spawn threads, start acceptor.
    pub fn start(self: *Runtime) !void {
        // A runtime started again counts its shards' stop afresh.
        self.stopping = .{};
        // A start that fails has no use for the first admin's key.
        errdefer if (self.config.admin_seed) |s| s.wipe();
        const uid_shared = if (builtin.is_test) self.test_uid_shared orelse stdx.net.ownUidShared() else stdx.net.ownUidShared();
        if (uid_shared != .no) {
            const uid = std.c.geteuid();
            if (uid_shared == .shared)
                log.err("the server won't start as user {d}: in this user namespace every user from outside it shows as that one, so on the admin socket another user would pass for the server's own. Run it as a user the container maps (Docker: --user), or without user-namespace remapping", .{uid})
            else
                log.err("the server won't start as user {d}: Linux can show other users as that one, and /proc/self/uid_map or /proc/sys/kernel/overflowuid couldn't be read to tell whether it does here. Run the server as another user (Docker: --user), or make both files readable to it", .{uid});
            return error.ServerUserAmbiguous;
        }
        // Expand a leading `~` to $HOME at the single point where the configured
        // data dir first becomes real directories. Without this, a default or
        // CLI-bypassing `~/.flo/data` would have `makePath` create a literal `~`
        // directory under the current working directory (both here via
        // ensureTopology and below via each Shard.init).
        const data_dir = try stdx.fs.expandTilde(self.allocator, self.config.data_dir);
        defer self.allocator.free(data_dir);

        // `[server] bind` names the interface this node serves on, clients
        // and peers alike.
        const bind_ip = try self.config.judgeBinds();
        try self.config.judgeKeys();
        if (self.config.cluster_enabled and stdx.net.isLoopback(bind_ip)) log.warn("cluster: [server] bind is loopback, so only nodes on this host can join; bind an address the others can reach", .{});

        @import("reactor.zig").Reactor.warnIfOldKernel();

        // A directory refused for its format, or as not Flo's, is left as
        // it was found: without the lock file, if this start made it, and
        // with its mode.
        const lock_was_there = lockFileExists(data_dir);
        self.data_dir_lock = try lockDataDir(data_dir);

        log.debug("Runtime.start: shard_count={d} listen_port={d} data_dir={s}", .{
            self.shard_count,
            self.config.listen_port,
            data_dir,
        });

        // 0. The data directory's format, then its topology: a newer format
        // is refused before anything in it is read.
        data_format.check(self.allocator, data_dir) catch |err| {
            if (data_format.isRefusal(err) and !lock_was_there) removeLockFile(data_dir);
            return err;
        };
        // Owner-only, as everything this process makes in it is, once it's
        // known to be a Flo data directory: one another local user could
        // read was made by an older build, or by hand. Said, and counted in
        // /status, not refused.
        self.data_dir_tightened.add(tightenDataDir(data_dir));
        // Read again, whatever that reported, and through a link: a data
        // directory that is one is judged by what it names.
        {
            const dir_z = std.posix.toPosixPath(data_dir) catch return error.NameTooLong;
            const on_disk = (try stdx.fs.statMeta(&dir_z)) orelse return error.FileNotFound;
            const seen = if (builtin.is_test) self.test_data_dir orelse on_disk else on_disk;
            if (dataDirUnsafe(seen, std.c.geteuid())) |why| {
                log.err("{s} {s}, so the server won't start: anyone who can reach its admin socket can run admin commands on this node. Run `chmod 700` on it, or `chown` it to the user the server runs as. Where the file system ignores both, as a Docker bind mount on a Mac can, use a named Docker volume", .{ data_dir, why });
                return error.DataDirUnsafe;
            }
        }
        try manifest.ensureTopology(
            self.allocator,
            data_dir,
            self.shard_count,
        );

        // The client socket is bound before anything uses this node's
        // client port (the derived node id, the dashboard, the peer hello):
        // with port 0 the OS picks it here. It listens only once the shards
        // run.
        const client_fd = try Acceptor.bindSocket(bind_ip, self.config.listen_port);
        var client_fd_owned = true;
        errdefer if (client_fd_owned) stdx.net.sysClose(client_fd);
        // The admin socket too, before any shard starts: a refused socket
        // stops the node before it has threads to tear down.
        const admin_fd = try self.listenAdmin(data_dir);
        var admin_fd_owned = admin_fd != null;
        errdefer if (admin_fd_owned) {
            _ = std.c.close(admin_fd.?);
            self.unlinkAdmin();
        };
        self.client_port = (try stdx.net.sysLocalIp4(client_fd)).port;

        // 1. Create per-shard pipes
        const pipes = try self.allocator.alloc([2]i32, self.shard_count);
        var pipes_created: usize = 0;
        errdefer {
            for (0..pipes_created) |i| {
                _ = std.c.close(pipes[i][0]);
                _ = std.c.close(pipes[i][1]);
            }
            self.allocator.free(pipes);
            self.pipes = null;
        }

        for (0..self.shard_count) |i| {
            // Non-blocking read end so shard's acceptFromPipe drain loop
            // returns WouldBlock instead of blocking when pipe is empty.
            var fds: [2]std.posix.fd_t = undefined;
            if (std.c.pipe(&fds) != 0) return error.SystemResources;
            // Mark both ends non-blocking via fcntl.
            const F = std.posix.F;
            const O = std.posix.O;
            const r_flags = std.c.fcntl(fds[0], F.GETFL, @as(c_int, 0));
            _ = std.c.fcntl(fds[0], F.SETFL, r_flags | @as(c_int, @bitCast(O{ .NONBLOCK = true })));
            pipes[i] = .{ fds[0], fds[1] };
            pipes_created += 1;
        }
        self.pipes = pipes;

        // Build write-end array for acceptor
        const write_ends = try self.allocator.alloc(i32, self.shard_count);
        errdefer {
            self.allocator.free(write_ends);
            self.pipe_write_ends = null;
        }
        for (0..self.shard_count) |i| {
            write_ends[i] = pipes[i][1];
        }
        self.pipe_write_ends = write_ends;

        log.debug("Runtime.start: created {d} shard pipes", .{self.shard_count});

        // This node's cluster identity exists whether or not the Raft listener
        // runs — `flo cluster status` reports it single-node too. Once the
        // data dir holds it, it is fixed: a node keeps its id across restarts
        // and port changes, so a member that moves is an update, not a stranger.
        const identity = try self.resolveClusterNodeId(data_dir);
        const cluster_node_id = identity.id;
        // A derived id comes from hostname:port, and port 0 is another port
        // every start. The id is stored only once the node first persists a
        // term, and a leader names a joiner in the membership before that:
        // a joiner restarted in between would come back as a stranger.
        if (self.config.clusterListenerWanted() and identity.source == .derived and self.config.listen_port == 0) {
            log.err("cluster: --port 0 picks another port on every start, and this node's id would be derived from it; give its first start [cluster] node_id (or --node-id), or a fixed --port", .{});
            return error.ClusterNodeIdUnstable;
        }
        if (self.config.clusterListenerWanted()) {
            log.info("cluster: this node is {d} ({s})", .{ cluster_node_id, switch (identity.source) {
                .stored => "stored in the data dir",
                .configured => "configured",
                .derived => "derived from hostname:port; set [cluster] node_id on cloned images",
            } });
        }

        // How shard 0's group comes up: alone, as the first member, or
        // joining the seeds. Only shard 0 has peers until every shard
        // replicates, so a cluster runs one shard.
        if (self.config.cluster_enabled and self.config.cluster_seeds.len > 0) {
            log.err("cluster: --cluster starts the first member and --join joins members that exist; pass one, not both", .{});
            return error.ClusterRoleAmbiguous;
        }
        if (self.config.cluster_raft_port > 0 and !self.config.clusterListenerWanted()) {
            log.err("cluster: raft_port (or --raft-port) is set but this node is neither the first member (--cluster) nor joining one (--join); pass one, or remove the port", .{});
            return error.ClusterRoleUnset;
        }
        const shard0_role: shard_mod.ClusterRole = if (!self.config.clusterListenerWanted())
            .single
        else if (self.config.cluster_seeds.len > 0)
            .join
        else
            .bootstrap;
        if (shard0_role != .single and self.shard_count > 1) {
            log.err("cluster: a cluster replicates one shard for now; leave shards (or --shards) at its default or set 1 (this node has {d})", .{self.shard_count});
            return error.ClusterNeedsOneShard;
        }
        snapshotsFit(shard0_role, self.config.snapshots) catch |err| {
            log.err("cluster: [storage] snapshots = \"{s}\" is for a server that runs alone; a cluster member doesn't write snapshots yet. Remove the line, or set it to \"off\"", .{@tagName(self.config.snapshots)});
            return err;
        };
        var raft_config = RaftNodeConfig.fromFailover(self.config.cluster_failover_timeout_ms);
        raft_config.durable_commits = self.config.durability == .sync;
        raft_config.self_counts_when_durable = self.config.durability == .sync;

        // 1.5 HTTP before the shards: replaying a large log takes a while,
        //     and a probe that finds nothing listening reads it as dead.
        const node_health = try self.allocator.create(NodeHealth);
        node_health.* = NodeHealth.init(self.allocator, cluster_node_id, self.shard_count) catch |err| {
            self.allocator.destroy(node_health);
            return err;
        };
        node_health.data_dir_tightened.store(self.data_dir_tightened.made, .monotonic);
        node_health.data_dir_left_open.store(self.data_dir_tightened.failed, .monotonic);
        node_health.client_keys_required = self.config.clientKeys() == .require;
        node_health.dev = self.config.dev;
        self.health = node_health;
        try self.startHttp(bind_ip);
        if (self.on_listening) |l| l.f(l.ctx, self.ports());

        // 2. Create shards, replaying each one's log, several at once.
        const shards = try self.allocator.alloc(Shard, self.shard_count);
        // Until the boot below has run and its outcome is handled.
        var boot_handled = false;
        errdefer if (!boot_handled) {
            self.allocator.free(shards);
            self.stopHttp();
        };
        // Before any shard boots, and afresh on each start: shard 0
        // publishes into it as it replays.
        if (self.namespaces) |t| t.destroy();
        self.namespaces = null;
        self.namespaces = try ns_table.Table.create(self.allocator);
        if (self.access) |h| h.destroy();
        self.access = null;
        self.access = try access_hub.Hub.createWith(self.allocator, self.shard_count, self.config.clientKeys(), self.metrics_server != null);
        // Before the shards replay, which can take long.
        try self.access.?.denied.load(self.allocator, data_dir);
        var boot: ShardBoot = .{
            .runtime = self,
            .shards = shards,
            .health = node_health,
            .namespaces = self.namespaces.?,
            .access = self.access.?,
            .data_dir = data_dir,
            .pipes = pipes,
            .cluster_node_id = cluster_node_id,
            .shard0_role = shard0_role,
            .raft_config = raft_config,
            .failed = try self.allocator.alloc(?anyerror, self.shard_count),
        };
        defer self.allocator.free(boot.failed);
        @memset(boot.failed, null);
        boot.run();
        boot_handled = true;
        if (boot.firstError()) |err| {
            for (shards, boot.failed) |*shard, failed| {
                if (failed == null) shard.deinit();
            }
            self.allocator.free(shards);
            self.stopHttp();
            return err;
        }
        errdefer {
            for (shards) |*shard| shard.deinit();
            self.allocator.free(shards);
            self.shards = null;
        }
        // Runs before the shards are freed: the dashboard reads them.
        errdefer self.stopHttp();
        self.shards = shards;
        const shards_created = shards.len;
        for (shards) |*s| switch (s.data_dir_tightened) {
            .already => {},
            .made => _ = node_health.data_dir_tightened.fetchAdd(1, .monotonic),
            .failed => _ = node_health.data_dir_left_open.fetchAdd(1, .monotonic),
        };
        // Copied once every shard's directory is counted: the exporter
        // started before the shards did.
        if (self.metrics_registry) |m| {
            m.server.data_dir_tightened.store(node_health.data_dir_tightened.load(.monotonic), .monotonic);
            m.server.data_dir_left_open.store(node_health.data_dir_left_open.load(.monotonic), .monotonic);
        }
        // Every replay has finished on the workers above, and no shard
        // thread has started: shard 0 reads the others' maps safely.
        try shard_mod.raiseNamespaceIdFloor(shards);
        try shard_mod.installAccessAtBoot(shards);
        // Not before: its thread runs already, and the copy is offered
        // before the fence is raised for the log's tail.
        if (self.metrics_server) |ms| ms.gate.open(self.access.?);
        try mint_mod.startRefusal(&shards[0]);
        mint_mod.unusedSeed(&shards[0].access_handler.mint, .{ .store = &shards[0].defaultPartition().store });

        wireWalkContexts(shards);
        for (shards) |*s| {
            if (s.dispatcher.unwiredWalk()) |op| {
                log.err("op 0x{x} lists across shards, but its shards have no walk context for it", .{op});
                return error.UnwiredWalk;
            }
        }

        // 2.56 Give every shard every shard's mailbox.
        try self.wirePeerMailboxes(shards);

        // 2.57 Wire cross-shard shard pointers for pre-route forwarding.
        try self.wirePeerShards(shards);

        // 2.6 Register cooperative background tasks (hot_flush, etc.).
        // Must happen after shards are at final heap addresses.
        // Also wire shard back-pointers for handlers that need Raft access.
        for (0..self.shard_count) |i| {
            shards[i].active_connections = &self.active_connections;
            shards[i].per_address = &self.per_address;
            shards[i].worker_handler.heartbeat_timeout_ms = self.config.worker_heartbeat_timeout_ms;
            shards[i].kv_handler.txn_table.max_ops = self.config.max_txn_ops;
            shards[i].kv_handler.txn_table.max_bytes = self.config.max_txn_bytes;
            shards[i].queue_handler.caps = self.config.queue_caps;
            shards[i].worker_handler.remove_after_ms = self.config.worker_remove_after_ms;
            shards[i].actions_handler.missing_action_wait_ms = self.config.missing_action_wait_ms;
            shards[i].workflow_handler.max_lap_rate = self.config.max_lap_rate;
            shards[i].workflow_handler.start_limits = self.config.start_limits;
            shards[i].registerBackgroundTasks();
            shards[i].wireHandlerShardPtrs();
            try shards[i].finishBoot();
        }
        if (self.metrics_registry) |metrics| {
            for (shards) |*shard| shard.setMetricsRegistry(metrics);
        }
        // Derive the memory budget once now that boot is done and metrics are
        // wired: replay applied its entries without the live refresh path.
        for (shards) |*shard| shard.refreshBudgetOnBoot();
        for (shards) |*shard| shard.publishHealth();
        if (self.dashboard_ctx) |ctx| ctx.markShardsReady(.of(self.namespaces.?));

        log.debug("Runtime.start: {d} shards initialized", .{shards_created});

        // 3. The shard threads' table, and their teardown if anything below fails
        const threads = try self.allocator.alloc(std.Thread, self.shard_count);
        self.shard_threads = threads;

        var threads_spawned: usize = 0;
        // If a later startup step fails (e.g. AddressInUse on the acceptor), we
        // must signal every already-running shard to stop and join it BEFORE the
        // outer shard errdefer calls shard.deinit().  deinit() closes the kqueue
        // poll_fd, and a thread still blocked in kevent() would get EBADF, which
        // hits the `unreachable` branch in std.posix and turns a clean "port busy"
        // error into an SIGABRT crash.  Zig errdefers fire in LIFO order, so this
        // one runs first (threads stop), then the shard errdefer runs (deinit ok).
        errdefer {
            self.stopping.of = @intCast(threads_spawned);
            for (0..threads_spawned) |i| shards[i].shutdown();
            for (0..threads_spawned) |i| threads[i].join();
            self.allocator.free(threads);
            self.shard_threads = null;
            // Then the bulk thread, once no shard can ask it for a read and
            // before the shard errdefer frees the buffers it writes into.
            if (self.bulk_io) |bulk| {
                bulk.deinit();
                self.allocator.destroy(bulk);
                self.bulk_io = null;
            }
            self.freeBulkTasks();
        }

        // 3.5. Start the peer-facing Raft listener only when this node can
        // have peers, before the shard threads run, so shard 0 never ticks
        // without its queue and network. Note this cannot be decided
        // by comparing effectiveRaftPort() against listen_port: that helper
        // *derives* listen_port + 500, so such a check is true even for a
        // lone node.
        if (self.config.clusterListenerWanted()) {
            const raft_port = self.config.effectiveRaftPort();
            const node_id = cluster_node_id;
            const secret = self.config.cluster_secret orelse "";
            if (secret.len == 0) {
                log.err("cluster: the peer listener needs [cluster] secret (the same value on every member, made by `flo server secret`); refusing to start it open", .{});
                return error.ClusterSecretRequired;
            }
            if (!cluster_config.secretWellFormed(secret)) {
                log.err("cluster: [cluster] secret is not one `flo server secret` made; run it once and give every member its output (in [cluster] secret, secret_file or FLO_CLUSTER_SECRET)", .{});
                return error.ClusterSecretMalformed;
            }
            // After force-members the old secret must never link again: the
            // members it left out still hold it.
            if (try offline.retiredAt(self.allocator, data_dir, secret)) |when| {
                var date: [10]u8 = undefined;
                log.err("cluster: this node's cluster secret was retired by force-members on {s}; give every node a new secret (flo server secret)", .{offline.formatDate(&date, when)});
                return error.ClusterSecretRetired;
            }

            const q = try self.allocator.create(RaftQueue);
            errdefer self.allocator.destroy(q);
            q.* = try RaftQueue.init(self.allocator, RAFT_QUEUE_CAPACITY);
            errdefer q.deinit();

            const rn = try self.allocator.create(RaftNetwork);
            // RaftNetwork.init binds a socket and can fail (the port is in
            // use). Nothing is published to this runtime's teardown until
            // both exist and the network thread is up.
            errdefer self.allocator.destroy(rn);
            rn.* = try RaftNetwork.init(self.allocator, node_id, raft_port, self.client_port, bind_ip, secret);
            errdefer rn.deinit();
            rn.setRaftQueue(q);
            if (self.metrics_registry) |metrics| rn.setReplicationMetrics(&metrics.replication);
            try rn.start();
            self.raft_queue = q;
            shards[0].raft_queue = q;
            shards[0].raft_network = rn;
            self.raft_network = rn;
        }

        // 3.6. Seeds are resolved here and dialed by the peer loop, so startup
        // never waits on a peer and only that thread touches the peer table.
        // Before the shard threads: a refusal below must not unwind shards
        // that are already running.
        if (self.raft_network) |rn| {
            var dialed: usize = 0;
            for (self.config.cluster_seeds) |seed| {
                const target = parseSeedAddress(seed) orelse {
                    log.warn("cluster: ignoring seed '{s}': expected host:port", .{seed});
                    continue;
                };
                // Retry a few times: in a container the seed's name may not
                // resolve until it is up.
                var attempt: usize = 0;
                while (attempt < SEED_RESOLVE_ATTEMPTS) : (attempt += 1) {
                    const ip4 = stdx.net.resolveIp4(self.allocator, target.host) catch |err| {
                        if (attempt + 1 == SEED_RESOLVE_ATTEMPTS) log.warn("cluster: seed '{s}' did not resolve: {s}", .{ seed, @errorName(err) });
                        stdx.time.sleep(200 * std.time.ns_per_ms);
                        continue;
                    };
                    switch (seedUsability(bind_ip, ip4, target.port, rn.listen_port)) {
                        .usable => {
                            rn.dialSeed(ip4, target.port);
                            dialed += 1;
                        },
                        .self => log.warn("cluster: seed '{s}' is this node and does not count", .{seed}),
                        .unreachable_from_loopback => {
                            log.err("cluster: [server] bind is loopback but seed '{s}' is on another host — peers could never reach this node; bind an interface they can", .{seed});
                            return error.BindUnreachableByPeers;
                        },
                    }
                    break;
                }
            }
            // A joiner with nobody to dial would follow nothing forever:
            // no vote, no leader, every write refused.
            if (self.config.cluster_seeds.len > 0 and dialed == 0) {
                log.err("cluster: no seed resolved to another node's address; this node cannot join anyone. Check the seed addresses (a seed that is this node does not count), or start the first member with --cluster", .{});
                return error.NoSeedReachable;
            }
        }

        // 3.6. The bulk I/O thread, before any shard can ask it for a read:
        // a leader's catch-up reads, and stream payloads read back from disk.
        {
            const bulk = try self.allocator.create(BulkIo);
            errdefer self.allocator.destroy(bulk);
            bulk.* = try BulkIo.init(self.allocator);
            errdefer bulk.deinit();
            try bulk.start();
            self.bulk_io = bulk;
            for (shards) |*shard| shard.attachBulkIo(bulk);
        }
        // Snapshot writes on a thread of their own: a write and its fsync
        // never stand before a read someone waits on.
        if (self.config.snapshots != .off) {
            const tasks = try self.allocator.create(BulkTasks);
            errdefer self.allocator.destroy(tasks);
            tasks.* = try BulkTasks.init();
            errdefer tasks.deinit();
            try tasks.start();
            self.bulk_tasks = tasks;
            for (shards) |*shard| shard.attachBulkTasks(tasks);
        }

        // 3.7. Spawn shard threads
        for (0..self.shard_count) |i| {
            threads[i] = try std.Thread.spawn(.{}, shardThread, .{&shards[i]});
            threads_spawned += 1;
            log.debug("Runtime.start: spawned shard thread {d}", .{i});
        }

        // 4. Create and start acceptor
        var acceptor = Acceptor.init(write_ends, shards[0].router);
        const acceptor_mod = @import("acceptor.zig");
        const soft_limit = stdx.process.softOpenFileLimit();
        const memory = @import("host_memory.zig").detect();
        const room: acceptor_mod.Room = .{
            .ram_bytes = memory.bytes,
            .reserve = memory_budget.reserve(memory.bytes, self.shard_count, memory_budget.ringBytesPerShard(self.config.tiered_log.hot_buffer_capacity), memory_budget.DEFAULT_MARGIN_BYTES, self.config.aggregateBytes()),
        };
        const cap = acceptor_mod.connectionCap(self.config.max_connections, soft_limit, self.shard_count, room);
        // No shard looks at it before the acceptor hands over a connection.
        if (self.config.max_connections_per_address == null) self.per_address.cap = acceptor_mod.connectionsPerAddress(cap.value);
        acceptor.active_connections = &self.active_connections;
        acceptor.max_connections = cap.value;
        // Sized for the node's cap now, so the table doesn't grow while the
        // node holds no more than that.
        if (self.per_address.cap > 0) try self.per_address.reserve(cap.value);
        acceptor.per_address = &self.per_address;
        if (self.config.max_connections_per_address != null and self.per_address.cap >= cap.value) {
            log.warn("[server] max_connections_per_address = {d} is at or above the {d} client connections the node holds, so one address can still take them all; set it lower, or 0 to say the cap is off on purpose", .{ self.per_address.cap, cap.value });
        }
        if (self.metrics_registry) |m| acceptor.server_metrics = &m.server;
        var memory_buf: [96]u8 = undefined;
        var share_buf: [48]u8 = undefined;
        const share = if (self.per_address.cap == 0) "with no limit for one address" else try std.fmt.bufPrint(&share_buf, "{d} from any one address", .{self.per_address.cap});
        log.info("holding up to {d} client connections at once, set by {s}, {s}; over that, a connection is accepted and closed", .{ cap.value, cap.from.text(), share });
        if (cap.from == .limit_unreadable) {
            log.warn("could not read the open-file limit; holding a fixed {d} client connections. Set [server] max_connections, or check the limit", .{cap.value});
        } else if (cap.crowded) {
            log.warn("this node's {d} shard(s) leave little of its memory, {s}, for clients, so only {d} connections are held; give it more memory or fewer shards, or set [server] max_connections", .{ self.shard_count, memory.describe(&memory_buf), cap.value });
        } else if (cap.from == .open_files and (cap.floored or cap.value < 1024)) {
            log.warn("the open-file limit ({d}) is low, so only {d} client connections are held; raise the limit (a packaged unit sets LimitNOFILE) or set [server] max_connections", .{ soft_limit, cap.value });
        }
        // A configured value above what the limit leaves is allowed, but say so:
        // the node may run out of descriptors for its files, HTTP and peers.
        if (self.config.max_connections > 0 and soft_limit > 0 and self.config.max_connections > soft_limit -| acceptor_mod.connectionReserve(self.shard_count)) {
            log.warn("[server] max_connections = {d} is above what the open-file limit ({d}) leaves after the reserve; the node may run short of descriptors for files, HTTP and peers", .{ self.config.max_connections, soft_limit });
        }
        if (self.config.max_connections > 0 and self.config.max_connections *| acceptor_mod.CONNECTION_BYTES > room.ram_bytes / 8) {
            log.warn("[server] max_connections = {d}: that many connections can take {d} MiB before any sends a request, over an eighth of this node's memory, {s}; the node may run out of memory", .{ self.config.max_connections, (self.config.max_connections *| acceptor_mod.CONNECTION_BYTES) >> 20, memory.describe(&memory_buf) });
        }
        try acceptor.listenOn(client_fd);
        // The acceptor owns both sockets from here, so nothing between this
        // and storing it may fail.
        client_fd_owned = false;
        if (admin_fd) |fd| acceptor.admin_fd = fd;
        admin_fd_owned = false;
        self.acceptor = acceptor;
        log.debug("Runtime.start: acceptor listening on {s}:{d}", .{ self.config.listen_addr, self.client_port });

        // 5. Spawn acceptor thread. `running` is set before it, not by it: a
        // `stop` before the thread's first step would be undone.
        self.acceptor.?.running.store(true, .release);
        errdefer {
            self.acceptor.?.close();
            self.acceptor = null;
            self.unlinkAdmin();
        }
        self.acceptor_thread = try std.Thread.spawn(.{}, acceptorThread, .{&self.acceptor.?});
        log.debug("Runtime.start: acceptor thread spawned", .{});
        node_health.accepting.store(true, .release);

        self.started = true;
        log.debug("Runtime.start: all components started, node is ready", .{});
    }

    /// Bind and check the admin socket: its fd, or null when a node on
    /// `--dev` starts without one. Any other doesn't start: only over that
    /// socket can a key be made, revoked or denied. One whose path another
    /// server answers on, or someone else's file holds, is always refused:
    /// `[admin] socket` names it outside the data dir's lock, so two nodes
    /// could be configured onto one path.
    fn listenAdmin(self: *Runtime, data_dir: []const u8) !?i32 {
        const configured = if (self.config.admin_socket) |c| stdx.fs.expandTilde(self.allocator, c) catch
            return self.noAdminSocket("cannot expand [admin] socket \"{s}\"", .{c}) else null;
        defer if (configured) |c| self.allocator.free(c);
        const len = if (configured) |c| c.len else data_dir.len + 1 + ADMIN_SOCKET_FILENAME.len;
        if (len > stdx.net.UNIX_PATH_MAX)
            return self.noAdminSocket("its path is {d} bytes, past the {d} a Unix socket path may hold ({s})", .{ len, stdx.net.UNIX_PATH_MAX, configured orelse data_dir });
        const path = try adminSocketPath(&self.admin_path_buf, data_dir, configured);
        const l = stdx.net.unixListen(path) catch |err| switch (err) {
            error.PathInUse => {
                log.err("admin socket: a server already answers on {s}; give each node its own [admin] socket, or leave it unset for admin.sock in the data directory", .{path});
                return error.AdminSocketInUse;
            },
            error.PathNotOurs => {
                log.err("admin socket: {s} is held by a file that isn't this user's socket; remove it, or set [admin] socket to a path only this user can write", .{path});
                return error.AdminSocketInUse;
            },
            error.UnsafeDirectory => return self.noAdminSocket("the directory of {s} can be written by other users and isn't sticky", .{path}),
            // A failed chmod leaves no socket: `unixListen` unlinks the
            // path and closes it before returning, and it never listened.
            else => return self.noAdminSocket("cannot listen at {s}: {s}", .{ path, @errorName(err) }),
        };
        const seen = if (builtin.is_test) self.test_admin_file orelse l.file else l.file;
        if (adminSocketUnsafe(seen, std.c.geteuid())) |why| {
            stdx.net.unixUnlink(path, l.file);
            _ = std.c.close(l.fd);
            log.err("admin socket: {s} {s}. Anyone who can connect to it can run admin commands on this node, so the server won't start. Put it on a local file system that keeps a file's owner and mode: set [admin] socket to a path in a directory only this user can write", .{ path, why });
            return error.AdminSocketUnsafe;
        }
        self.admin_file = l.file;
        self.admin_path_len = path.len;
        return l.fd;
    }

    fn noAdminSocket(self: *const Runtime, comptime why: []const u8, args: anytype) error{NoAdminSocket}!?i32 {
        const way = std.fmt.comptimePrint("Set [admin] socket to a full path of at most {d} bytes, in a directory only this user can write", .{stdx.net.UNIX_PATH_MAX});
        if (self.config.dev) {
            log.warn("admin socket: " ++ why ++ "; starting without one, so admin commands (flo auth, flo cluster repair skip) can't reach this node. " ++ way, args);
            return null;
        }
        log.err("admin socket: " ++ why ++ ", so the server won't start: without that socket no key can be made or revoked. " ++ way, args);
        return error.NoAdminSocket;
    }

    /// Remove the admin socket's path, if it is still the one this node bound.
    fn unlinkAdmin(self: *Runtime) void {
        if (self.admin_file) |file| {
            stdx.net.unixUnlink(self.admin_path_buf[0..self.admin_path_len], file);
            self.admin_file = null;
            self.admin_path_len = 0;
        }
    }

    /// The metrics registry, the exporter and the dashboard, before any
    /// shard exists. Until the shards are wired the dashboard's data APIs
    /// answer that the node is replaying; /health, /ready and /status
    /// answer throughout.
    fn startHttp(self: *Runtime, bind_ip: [4]u8) !void {
        const node_health = self.health.?;
        // Shared by the exporter and the dashboard; created when either is.
        if (self.config.metrics_enabled or self.config.dashboard_enabled) {
            const metrics = try self.allocator.create(MetricsRegistry);
            metrics.* = MetricsRegistry.init(self.allocator);
            self.metrics_registry = metrics;

            // Size the per-shard counter table. Without this `shardCount()`
            // stays 0 and the shard metric family is omitted entirely.
            metrics.initShards(self.shard_count) catch |err| {
                log.warn("metrics: initShards({d}) failed: {s}", .{ self.shard_count, @errorName(err) });
            };
        }

        if (self.config.metrics_enabled) {
            const metrics = self.metrics_registry.?;
            const ms = try self.allocator.create(HttpMetricsServer);
            ms.* = HttpMetricsServer.init(self.allocator, self.config.effectiveMetricsPort(), self.config.metrics_bind, metrics, self.config.clientKeys() == .require);
            ms.trusted_network = self.config.trusted_network;
            ms.health = node_health;
            // A node asked for metrics that cannot serve them does not
            // start without them: /metrics and /status would be missing
            // with nothing but a log line to say so.
            ms.start() catch |err| {
                log.err("[metrics] cannot listen on {s}:{d}: {s}; free the port, set [metrics] port, or set [metrics] enabled = false", .{ self.config.metrics_bind, self.config.effectiveMetricsPort(), @errorName(err) });
                self.allocator.destroy(ms);
                return err;
            };
            self.metrics_server = ms;
        }

        if (self.config.dashboard_enabled) {
            const metrics = self.metrics_registry.?;

            const ctx = try self.allocator.create(DashboardContext);
            ctx.* = DashboardContext.init(self.allocator, metrics, self.shard_count);
            ctx.listen_port = self.client_port;
            // Dashboard writes go through the client port; a node bound to one
            // interface is not reachable at 127.0.0.1.
            ctx.client_ip4 = if (std.mem.eql(u8, &bind_ip, &stdx.net.any_ip4)) .{ 127, 0, 0, 1 } else bind_ip;
            ctx.health = node_health;
            self.dashboard_ctx = ctx;

            const server = try self.allocator.create(DashboardServer);
            server.* = DashboardServer.init(self.allocator, .{
                .port = self.config.effectiveDashboardPort(),
                .bind = self.config.dashboard_bind,
                .cors_origins = self.config.dashboard_cors_origins orelse "",
                .hosts = self.config.dashboard_hosts orelse "",
                .trusted_network = self.config.trusted_network,
            }, ctx);
            self.dashboard_server = server;
            server.start() catch |err| {
                log.err("[dashboard] cannot listen on {s}:{d}: {s}; free the port, set [dashboard] port, or set [dashboard] enabled = false", .{ self.config.dashboard_bind, self.config.effectiveDashboardPort(), @errorName(err) });
                return err;
            };
        }
    }

    fn stopHttp(self: *Runtime) void {
        if (self.dashboard_server) |server| server.stop();
        if (self.dashboard_ctx) |ctx| ctx.markShardsGone();
        if (self.metrics_server) |ms| ms.stop();
    }

    /// Give every shard every shard's mailbox (requests, replies and wakes).
    fn wirePeerMailboxes(self: *Runtime, shards: []Shard) !void {
        const n = self.shard_count;
        const mailboxes = try self.allocator.alloc(*Mailbox, n);
        for (0..n) |i| {
            mailboxes[i] = shards[i].mailbox;
        }
        self.peer_mailboxes_slice = mailboxes;
        const memory = @import("host_memory.zig").detect();
        const caps = @import("../contract/channel_driver.zig").OutboxCaps.of(memory.bytes, @intCast(n));
        var mb: [96]u8 = undefined;
        var sb: [16]u8 = undefined;
        var cb: [16]u8 = undefined;
        var ssb: [16]u8 = undefined;
        var scb: [16]u8 = undefined;
        const driver = @import("../contract/channel_driver.zig");
        log.info("channel outboxes: {s} a shard and {s} a channel, and for sinks' messages {s} a shard and {s} a channel besides, from {s} over {d} shards", .{ driver.bytesText(&sb, caps.other.shard), driver.bytesText(&cb, caps.other.channel), driver.bytesText(&ssb, caps.sink.shard), driver.bytesText(&scb, caps.sink.channel), memory.describe(&mb), n });
        for (0..n) |i| {
            shards[i].peer_mailboxes = mailboxes;
            shards[i].stopping = &self.stopping;
            shards[i].outbox_caps = caps;
        }
    }

    /// Wire cross-shard shard pointers so runRequest can forward
    /// pre-routed requests to the correct shard's handlers.
    fn wirePeerShards(self: *Runtime, shards: []Shard) !void {
        const n = self.shard_count;
        const ptrs = try self.allocator.alloc(*Shard, n);
        for (0..n) |i| {
            ptrs[i] = &shards[i];
        }
        self.peer_shards_slice = ptrs;
        for (0..n) |i| {
            shards[i].peer_shards = ptrs;
        }
    }

    /// Give each shard's dispatcher its own scan context for each walk op.
    /// A walk asks the other shards for their pages, so no shard holds
    /// another's.
    fn wireWalkContexts(shards: []Shard) void {
        for (shards) |*s| {
            s.dispatcher.setWalkContext(.ts_list, @ptrCast(&s.defaultPartition().ts));
            s.dispatcher.setWalkContext(.kv_scan, @ptrCast(&s.defaultPartition().kv));
            s.dispatcher.setWalkContext(.stream_list, @ptrCast(s.stream_handler));
            s.dispatcher.setWalkContext(.action_list, @ptrCast(s));
            s.dispatcher.setWalkContext(.queue_list, @ptrCast(s.queue_handler));
            s.dispatcher.setWalkContext(.processing_list, @ptrCast(s.processing_handler));
            s.dispatcher.setWalkContext(.workflow_list_definitions, @ptrCast(s.workflow_handler));
        }
    }

    /// The client port this runtime bound: the configured one, or the one
    /// the OS picked for port 0. 0 before `start`.
    pub fn boundPort(self: *const Runtime) u16 {
        return self.client_port;
    }

    /// Graceful shutdown in reverse order.
    pub fn stop(self: *Runtime) void {
        if (!self.started) return;
        log.debug("Runtime.stop: initiating graceful shutdown", .{});

        // 0. Stop the HTTP servers first. The exporter must go down with the
        //    dashboard: otherwise it keeps answering /health with ok and
        //    serving /metrics for a node that has stopped, for the whole
        //    window between stop() and deinit() — which includes every
        //    shard's final flush.
        self.stopHttp();

        // 0.5 Stop raft network
        if (self.raft_network) |rn| {
            rn.stop();
        }

        // 1. Stop acceptor
        if (self.acceptor) |*acc| {
            acc.stop();
        }

        // 2. Join acceptor thread
        if (self.acceptor_thread) |t| {
            t.join();
            self.acceptor_thread = null;
        }

        // Close acceptor listen socket
        if (self.acceptor) |*acc| {
            acc.close();
            self.acceptor = null;
        }
        self.unlinkAdmin();

        // 3. Send shutdown to each shard
        if (self.shards) |shards| {
            self.stopping.of = @intCast(shards.len);
            for (shards) |*shard| {
                _ = shard.mailbox.inbox.send(.{
                    .tag = .shutdown,
                    .src_shard = 0xFF, // from runtime
                    .partition_id = 0,
                    .payload_len = 0,
                    .sequence = 0,
                    .payload_ptr = null,
                    ._padding = .{ 0, 0, 0, 0, 0, 0, 0, 0 },
                });
                shard.shutdown();
            }
        }

        // 4. Join shard threads
        if (self.shard_threads) |threads| {
            for (threads) |t| {
                t.join();
            }
        }

        // 5. Then the bulk thread: no shard asks it for anything now, and it
        //    stops before the shards' buffers it writes into are freed.
        if (self.bulk_io) |bulk| bulk.stop();
        if (self.bulk_tasks) |tasks| tasks.stop();

        self.started = false;
        log.debug("Runtime.stop: shutdown complete", .{});
    }
};

// ═══════════════════════════════════════════════════════════════════════════════
// Booting the shards
// ═══════════════════════════════════════════════════════════════════════════════

/// Initialises every shard, replaying each one's log, on up to one worker
/// per CPU. Each worker takes the next shard and builds it in its slot.
/// What a shard creates (its reactor, io_uring ring or kqueue, mailbox and
/// files) is tied to no thread, so it can be built on a worker and run on
/// its own thread after. A failure stops the other replays early.
const ShardBoot = struct {
    runtime: *Runtime,
    shards: []Shard,
    health: *NodeHealth,
    namespaces: *ns_table.Table,
    access: *access_hub.Hub,
    data_dir: []const u8,
    pipes: []const [2]i32,
    cluster_node_id: u32,
    shard0_role: shard_mod.ClusterRole,
    raft_config: RaftNodeConfig,
    /// Per shard: why its init failed, or null once it is built.
    failed: []?anyerror,
    next: std.atomic.Value(usize) = .init(0),
    cancel: std.atomic.Value(bool) = .init(false),

    fn run(self: *ShardBoot) void {
        const cpus = std.Thread.getCpuCount() catch 1;
        const workers = @max(1, @min(self.shards.len, cpus));
        var threads: [server_config.MAX_SHARDS]std.Thread = undefined;
        var spawned: usize = 0;
        // This thread is one of the workers.
        while (spawned + 1 < workers) : (spawned += 1) {
            threads[spawned] = std.Thread.spawn(.{}, work, .{self}) catch break;
        }
        self.work();
        for (threads[0..spawned]) |t| t.join();
    }

    fn work(self: *ShardBoot) void {
        const rt = self.runtime;
        while (true) {
            const i = self.next.fetchAdd(1, .monotonic);
            if (i >= self.shards.len) return;
            if (self.cancel.load(.monotonic)) {
                self.failed[i] = error.BootCancelled;
                continue;
            }
            const slot = &self.health.shards[i];
            slot.set(.replaying);
            if (Shard.init(
                rt.allocator,
                @intCast(i),
                rt.shard_count,
                self.pipes[i][0],
                self.data_dir,
                rt.config.tiered_log.hot_buffer_capacity,
                rt.config.tiered_log.max_hot_entries,
                rt.config.tiered_log.hot_flush_seconds,
                rt.config.durability,
                self.cluster_node_id,
                if (i == 0) self.shard0_role else .single,
                self.raft_config,
                .{
                    .health = slot,
                    .node_health = self.health.shards,
                    .cancel = &self.cancel,
                    .namespaces = self.namespaces,
                    .access = self.access,
                    .async_flush_bound_ms = @as(u64, rt.config.async_flush_bound_seconds) * 1000,
                    .async_flush_bound_bytes = @as(u64, rt.config.async_flush_bound_mb) * 1024 * 1024,
                    .aggregate_bytes = rt.config.aggregateBytes(),
                    .snapshots = rt.config.snapshots,
                    .request_receive_timeout_ms = rt.config.request_receive_timeout_ms,
                    .mint = .{ .allowed = i == 0 and self.shard0_role != .join, .node_id = self.cluster_node_id, .seed = if (i == 0) rt.config.admin_seed else null },
                },
            )) |shard| {
                self.shards[i] = shard;
                self.failed[i] = null;
                // Replayed: say so now, not when every shard is done. Its
                // thread has not started, so publishing here races nothing.
                self.shards[i].publishHealth();
            } else |err| {
                self.failed[i] = err;
                if (err != error.BootCancelled) {
                    log.err("shard {d} could not start: {s}", .{ i, @errorName(err) });
                    self.cancel.store(true, .monotonic);
                }
            }
        }
    }

    /// The error that failed the boot: the first that was not another
    /// shard stopping because of it.
    fn firstError(self: *const ShardBoot) ?anyerror {
        var cancelled = false;
        for (self.failed) |f| {
            const err = f orelse continue;
            if (err != error.BootCancelled) return err;
            cancelled = true;
        }
        return if (cancelled) error.BootCancelled else null;
    }
};

// ═══════════════════════════════════════════════════════════════════════════════
// Thread entry points
// ═══════════════════════════════════════════════════════════════════════════════

fn shardThread(shard: *Shard) void {
    // From here only this thread asks, lands and evicts in the shard's disk
    // cache; other threads copy out of it.
    if (shard.stream_disk) |d| d.setOwner();
    shard.run() catch {};
}

fn acceptorThread(acc: *Acceptor) void {
    while (acc.running.load(.acquire)) {
        // An error (not a no-op "nothing pending") means accept itself failed —
        // the open-file limit reached, say. Without a longer pause it would
        // retry thousands of times a second; wait as the HTTP servers do until a
        // descriptor frees, rather than busy-spin.
        const accept_failed = if (acc.acceptOne()) |_| false else |_| true;
        acc.acceptAdmin() catch {};
        stdx.time.sleep(if (accept_failed) 10_000_000 else 100_000); // 10ms on failure, else a 100μs yield
    }
}

// ═══════════════════════════════════════════════════════════════════════════════
// Helpers
// ═══════════════════════════════════════════════════════════════════════════════

/// Detect number of shards. If configured > 0, use that; else auto-detect CPUs.
///
/// On 4+ cores, reserves 1 core for the OS kernel (ksoftirqd, kworker, etc.).
/// The acceptor, dashboard, and metrics threads are I/O-bound and lightweight
/// enough to share cores with shard reactor threads.
fn detectShardCount(configured: u16) u16 {
    if (configured > 0) return configured;
    const cpus = std.Thread.getCpuCount() catch 1;
    const shards = if (cpus >= 4) cpus - 1 else cpus;
    return @intCast(@max(1, @min(shards, server_config.MAX_SHARDS)));
}

const SeedAddress = struct { host: []const u8, port: u16 };

const SEED_RESOLVE_ATTEMPTS: usize = 30;

const SeedUsability = enum { usable, self, unreachable_from_loopback };

/// Whether a resolved seed is worth dialing from a node bound to `bind`.
/// Our own listener — the bind address, or any loopback address when bound
/// to 0.0.0.0 — is not; a seed reached by another of our addresses is
/// recognised on connect (our address at both ends) and dropped. A seed on
/// another host cannot dial us back if we only listen on loopback.
fn seedUsability(bind: [4]u8, seed_ip: [4]u8, seed_port: u16, our_raft_port: u16) SeedUsability {
    // Listening on every interface, any loopback address is ours; bound to
    // one address, only that address is.
    const bind_is_any = std.mem.eql(u8, &bind, &stdx.net.any_ip4);
    const seed_is_us = std.mem.eql(u8, &seed_ip, &bind) or (bind_is_any and stdx.net.isLoopback(seed_ip));
    if (seed_is_us and seed_port == our_raft_port) return .self;
    if (stdx.net.isLoopback(bind) and !stdx.net.isLoopback(seed_ip)) return .unreachable_from_loopback;
    return .usable;
}

test "runtime: every listener binds where the config file's default does, loopback" {
    const config = @import("../config/mod.zig");
    const c: RuntimeConfig = .{};
    for ([_][]const u8{ c.listen_addr, c.metrics_bind, c.dashboard_bind }) |b| try std.testing.expectEqualStrings("127.0.0.1", b);
    try std.testing.expect(!c.trusted_network);
    var file = config.ServerConfig.init(std.testing.allocator);
    defer file.deinit();
    try std.testing.expectEqualStrings(file.bind, c.listen_addr);
    try std.testing.expectEqualStrings(file.metrics.bind, c.metrics_bind);
    try std.testing.expectEqualStrings(file.dashboard.bind, c.dashboard_bind);
}

test "runtime: a listener's bind that is refused stops the start before the data dir is made; one that is off isn't judged" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try stdx.fs.dirRealpathAlloc(tmp.dir, std.testing.allocator, ".");
    defer std.testing.allocator.free(base);
    const dir = try std.fmt.allocPrint(std.testing.allocator, "{s}/data", .{base});
    defer std.testing.allocator.free(dir);

    const on: RuntimeConfig = .{ .num_shards = 1, .listen_port = 0, .data_dir = dir, .metrics_enabled = true, .dashboard_enabled = true };
    var client = on;
    client.listen_addr = "0.0.0.0";
    var metrics = on;
    metrics.metrics_bind = "10.0.1.5";
    var dashboard = on;
    dashboard.dashboard_bind = "0.0.0.0";
    for ([_]RuntimeConfig{ client, metrics, dashboard }) |c| {
        var runtime = try Runtime.init(std.testing.allocator, c);
        defer runtime.deinit();
        try std.testing.expectError(error.UntrustedBind, runtime.start());
        try std.testing.expectError(error.FileNotFound, stdx.fs.access(dir, .{}));
        var said = c;
        said.trusted_network = true;
        _ = try said.judgeBinds();
    }

    var off = on;
    off.metrics_enabled = false;
    off.dashboard_enabled = false;
    off.metrics_bind = "0.0.0.0";
    off.dashboard_bind = "::";
    try std.testing.expectEqual([4]u8{ 127, 0, 0, 1 }, try off.judgeBinds());
}

test "runtime: a dashboard without --dev, or a cluster nobody said checks no keys, stops the start before the data dir is made" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try stdx.fs.dirRealpathAlloc(tmp.dir, std.testing.allocator, ".");
    defer std.testing.allocator.free(base);
    const dir = try std.fmt.allocPrint(std.testing.allocator, "{s}/data", .{base});
    defer std.testing.allocator.free(dir);

    // A word on the network is none on keys.
    const alone: RuntimeConfig = .{ .num_shards = 1, .listen_port = 0, .data_dir = dir, .trusted_network = true, .cluster_secret = "flo-secret-" ++ stdx.repeat("5e", 32) };
    var dashboard = alone;
    dashboard.dashboard_enabled = true;
    var first = alone;
    first.cluster_enabled = true;
    var joining = alone;
    joining.cluster_seeds = &.{"127.0.0.1:1"};
    for ([_]RuntimeConfig{ dashboard, first, joining }, [_]anyerror{ error.DashboardWithoutDev, error.ClusterKeysNotChecked, error.ClusterKeysNotChecked }) |c, want| {
        var runtime = try Runtime.init(std.testing.allocator, c);
        defer runtime.deinit();
        try std.testing.expectError(want, runtime.start());
        try std.testing.expectError(error.FileNotFound, stdx.fs.access(dir, .{}));
    }
    dashboard.dev = true;
    try dashboard.judgeKeys();
    first.cluster_client_keys_unchecked = true;
    try first.judgeKeys();
    // The word for a cluster is none for a dashboard.
    first.dashboard_enabled = true;
    try std.testing.expectError(error.DashboardWithoutDev, first.judgeKeys());
}

test "runtime: a node asks clients for a key unless it runs with --dev or in a cluster, wherever it listens" {
    const alone: RuntimeConfig = .{};
    try std.testing.expectEqual(access_hub.ClientKeys.require, alone.clientKeys());
    var c = alone;
    c.trusted_network = true;
    c.listen_addr = "0.0.0.0";
    c.cluster_client_keys_unchecked = true;
    try std.testing.expectEqual(access_hub.ClientKeys.require, c.clientKeys());
    c = alone;
    c.dev = true;
    try std.testing.expectEqual(access_hub.ClientKeys.check, c.clientKeys());
    c = alone;
    c.cluster_enabled = true;
    try std.testing.expectEqual(access_hub.ClientKeys.check, c.clientKeys());
    c = alone;
    c.cluster_seeds = &.{"10.0.0.1:9500"};
    try std.testing.expectEqual(access_hub.ClientKeys.check, c.clientKeys());

    // The file's settings reach it.
    var file = server_config.ServerConfig.init(std.testing.allocator);
    defer file.deinit();
    try std.testing.expectEqual(access_hub.ClientKeys.require, file.toRuntimeConfig().clientKeys());
    file.dev = true;
    try std.testing.expect(file.toRuntimeConfig().dev);
    file.dev = false;
    file.cluster.client_keys_unchecked = true;
    try std.testing.expect(file.toRuntimeConfig().cluster_client_keys_unchecked);
}

test "Runtime: an acceptor stopped before its thread's first step doesn't run" {
    const Late = struct {
        acc: Acceptor,
        returned: std.atomic.Value(bool) = .init(false),

        fn run(self: *@This()) void {
            acceptorThread(&self.acc);
            self.returned.store(true, .release);
        }
    };
    var pipes: [1]i32 = .{-1};
    var late: Late = .{ .acc = Acceptor.init(&pipes, @import("layout.zig").Layout.forTest(1).router(0)) };
    late.acc.running.store(true, .release);
    late.acc.stop();
    const t = try std.Thread.spawn(.{}, Late.run, .{&late});
    const deadline = stdx.time.monotonicMs() + 5_000;
    while (!late.returned.load(.acquire) and stdx.time.monotonicMs() < deadline) stdx.time.sleep(std.time.ns_per_ms);
    const returned = late.returned.load(.acquire);
    // One that runs all the same ends here, so that this fails and doesn't
    // hang.
    late.acc.stop();
    t.join();
    try std.testing.expect(returned);
}

test "seedUsability: our own listener and unreachable binds are caught" {
    const lo: [4]u8 = .{ 127, 0, 0, 1 };
    const any: [4]u8 = .{ 0, 0, 0, 0 };
    const eth: [4]u8 = .{ 10, 0, 1, 12 };
    const other: [4]u8 = .{ 10, 0, 1, 13 };
    try std.testing.expectEqual(SeedUsability.self, seedUsability(any, lo, 9500, 9500));
    try std.testing.expectEqual(SeedUsability.self, seedUsability(eth, eth, 9500, 9500));
    try std.testing.expectEqual(SeedUsability.usable, seedUsability(any, lo, 9501, 9500));
    try std.testing.expectEqual(SeedUsability.usable, seedUsability(any, other, 9500, 9500));
    try std.testing.expectEqual(SeedUsability.usable, seedUsability(eth, other, 9500, 9500));
    try std.testing.expectEqual(SeedUsability.unreachable_from_loopback, seedUsability(lo, other, 9500, 9500));
    try std.testing.expectEqual(SeedUsability.usable, seedUsability(lo, .{ 127, 0, 0, 2 }, 9500, 9500));
}

/// Split a seed like "10.0.1.10:9500" or "flo-2:9500" into host and port.
/// Peer links are IPv4 only, so a bracketed IPv6 literal is not accepted.
fn parseSeedAddress(seed: []const u8) ?SeedAddress {
    const colon_idx = std.mem.lastIndexOfScalar(u8, seed, ':') orelse return null;
    if (colon_idx == 0 or colon_idx + 1 >= seed.len) return null;
    const host = seed[0..colon_idx];
    if (std.mem.indexOfScalar(u8, host, ':') != null or host[0] == '[') return null;
    const port = std.fmt.parseInt(u16, seed[colon_idx + 1 ..], 10) catch return null;
    if (port == 0) return null;
    return .{ .host = host, .port = port };
}

test "parseSeedAddress keeps the host and rejects what the dialer cannot use" {
    const a = parseSeedAddress("10.0.1.10:9500").?;
    try std.testing.expectEqualStrings("10.0.1.10", a.host);
    try std.testing.expectEqual(@as(u16, 9500), a.port);
    const b = parseSeedAddress("flo-2:9500").?;
    try std.testing.expectEqualStrings("flo-2", b.host);
    try std.testing.expect(parseSeedAddress("9500") == null);
    try std.testing.expect(parseSeedAddress(":9500") == null);
    try std.testing.expect(parseSeedAddress("host:") == null);
    try std.testing.expect(parseSeedAddress("host:0") == null);
    try std.testing.expect(parseSeedAddress("[::1]:9500") == null);
}

// ═══════════════════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════════════════

test "Runtime: detect shard count" {
    // Explicit config
    try std.testing.expectEqual(@as(u16, 4), detectShardCount(4));
    try std.testing.expectEqual(@as(u16, 1), detectShardCount(1));

    // Auto-detect (just verify it returns something reasonable)
    const auto = detectShardCount(0);
    try std.testing.expect(auto >= 1);
    try std.testing.expect(auto <= 256);
}

test "Runtime: more shards than a node can address are refused" {
    try std.testing.expectError(error.InvalidShardCount, Runtime.init(std.testing.allocator, .{ .num_shards = server_config.MAX_SHARDS + 1, .listen_port = 0 }));
    var ok = try Runtime.init(std.testing.allocator, .{ .num_shards = server_config.MAX_SHARDS, .listen_port = 0 });
    ok.deinit();
}

test "Runtime: init and deinit" {
    var runtime = try Runtime.init(std.testing.allocator, .{
        .num_shards = 2,
        .listen_port = 0,
        .dev = true,
    });
    defer runtime.deinit();

    try std.testing.expectEqual(@as(u16, 2), runtime.shard_count);
    try std.testing.expect(!runtime.started);
}

test "Runtime: boot 2 shards and shutdown" {
    // Use an isolated temp data dir — never the default `~/.flo/data`, which
    // would otherwise persist into the developer's real home directory.
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const data_dir = try stdx.fs.dirRealpathAlloc(tmp.dir, std.testing.allocator, ".");
    defer std.testing.allocator.free(data_dir);

    var runtime = try Runtime.init(std.testing.allocator, .{
        .num_shards = 2,
        .listen_port = 0, // ephemeral port
        .dev = true,
        .data_dir = data_dir,
        .request_receive_timeout_ms = 2_500,
    });
    defer runtime.deinit();

    try runtime.start();
    try std.testing.expect(runtime.started);
    try std.testing.expect(runtime.shards != null);
    try std.testing.expectEqual(@as(usize, 2), runtime.shards.?.len);
    // Each shard runs the configured receive deadline, not its default.
    for (runtime.shards.?) |shard| try std.testing.expectEqual(@as(u64, 2_500), shard.request_receive_timeout_ms);

    // Let it run briefly
    stdx.time.sleep(10_000_000); // 10ms

    runtime.stop();
    try std.testing.expect(!runtime.started);
}

test "Runtime: a list of denied keys that can't be read stops the start, and one that can is there before any shard runs" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const data_dir = try stdx.fs.dirRealpathAlloc(tmp.dir, std.testing.allocator, ".");
    defer std.testing.allocator.free(data_dir);
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&pb, "{s}/" ++ @import("../access/denied.zig").FILENAME, .{data_dir});
    var sb: [64]u8 = undefined;
    const config: RuntimeConfig = .{ .num_shards = 2, .listen_port = 0, .data_dir = data_dir, .metrics_enabled = false, .dashboard_enabled = false, .admin_socket = try shortSocketPath(&sb, "denied") };
    try writeFormatFile(data_dir);
    try stdx.fs.createOwnerNoReplace(path, "7\n");
    {
        var refused = try Runtime.init(std.testing.allocator, config);
        defer refused.deinit();
        try std.testing.expectError(error.DeniedKeysUnusable, refused.start());
    }
    const sha: [32]u8 = @splat(0xab);
    const line = try std.fmt.allocPrint(std.testing.allocator, "{x:0>16} {x}\n", .{ 7, &sha });
    defer std.testing.allocator.free(line);
    try stdx.fs.replaceOwner(path, line);
    var runtime = try Runtime.init(std.testing.allocator, config);
    defer runtime.deinit();
    try runtime.start();
    defer runtime.stop();
    try std.testing.expect(runtime.access.?.denied.has(7, &sha));
}

test "Runtime: a first start leaves the first admin's key in the data directory, and a file there that holds no key refuses one" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const data_dir = try stdx.fs.dirRealpathAlloc(tmp.dir, std.testing.allocator, ".");
    defer std.testing.allocator.free(data_dir);
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&pb, "{s}/{s}", .{ data_dir, mint_mod.FILENAME });
    const config: RuntimeConfig = .{ .num_shards = 2, .listen_port = 0, .data_dir = data_dir, .dev = true, .metrics_enabled = false, .dashboard_enabled = false };

    try writeFormatFile(data_dir);
    try stdx.fs.createOwnerNoReplace(path, "dev\n");
    {
        var refused = try Runtime.init(std.testing.allocator, config);
        defer refused.deinit();
        try std.testing.expectError(error.AdminKeyMalformed, refused.start());
    }
    try stdx.fs.deleteFileAbsolute(path);

    var runtime = try Runtime.init(std.testing.allocator, config);
    defer runtime.deinit();
    try runtime.start();
    defer runtime.stop();
    var buf: [256]u8 = undefined;
    const text = for (0..500) |_| {
        switch (try stdx.fs.readOwner(path, &buf)) {
            .bytes => |b| break b,
            else => stdx.time.sleep(10 * std.time.ns_per_ms),
        }
    } else return error.NoKeyMade;
    const key_text = @import("../access/key_text.zig");
    try std.testing.expect(key_text.parseOffServer(key_text.trimmed(text)) != null);
}

test "Runtime: /metrics can judge keys only once a start is through with the access hub" {
    // Read from the source: the other way round, a key revoked in the part
    // of the log not applied yet would pass for a moment, which no run shows
    // reliably.
    const source = @embedFile("runtime.zig");
    const production = source[0..std.mem.indexOf(u8, source, "\ntest \"").?];
    const installed = "shard_mod.installAccessAtBoot(shards);";
    const opened = ".gate.open(";
    for ([_][]const u8{ installed, opened }) |once| try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, production, once));
    try std.testing.expect(std.mem.indexOf(u8, production, installed).? < std.mem.indexOf(u8, production, opened).?);
}

test "Runtime: the first admin's key, sent to /metrics from the listener's first moment, is told to try again and then let in, at a first start and the next" {
    const key_text = @import("../access/key_text.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const data_dir = try stdx.fs.dirRealpathAlloc(tmp.dir, std.testing.allocator, ".");
    defer std.testing.allocator.free(data_dir);
    var key: [key_text.LEN]u8 = undefined;
    try key_text.generate(&key);
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    try writeFormatFile(data_dir);
    try stdx.fs.createOwnerNoReplace(try std.fmt.bufPrint(&pb, "{s}/{s}", .{ data_dir, mint_mod.FILENAME }), &key);

    const Scraper = struct {
        req: [256]u8 = undefined,
        len: usize = 0,
        thread: ?std.Thread = null,
        let_in: std.atomic.Value(bool) = .init(false),
        stop: std.atomic.Value(bool) = .init(false),
        /// Answers that are neither 200 nor 503, and a 503 after a 200.
        other: std.atomic.Value(u32) = .init(0),

        /// The listener is up, no shard is.
        fn listening(ctx: *anyopaque, ports_: Runtime.Ports) void {
            const s: *@This() = @ptrCast(@alignCast(ctx));
            s.thread = std.Thread.spawn(.{}, scrape, .{ s, ports_.metrics.? }) catch null;
        }

        fn scrape(s: *@This(), port: u16) void {
            while (!s.stop.load(.acquire)) {
                const fd = stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, port, 1000) catch continue;
                defer _ = std.c.close(fd);
                _ = std.c.write(fd, &s.req, s.len);
                var pfd = [_]std.posix.pollfd{.{ .fd = fd, .events = std.posix.POLL.IN, .revents = 0 }};
                if ((std.posix.poll(&pfd, 5_000) catch 0) == 0) continue;
                var out: [64]u8 = undefined;
                const n = std.c.read(fd, &out, out.len);
                if (n < 12) continue;
                const was_in = s.let_in.load(.acquire);
                if (std.mem.eql(u8, out[9..12], "200")) {
                    s.let_in.store(true, .release);
                } else if (was_in or !std.mem.eql(u8, out[9..12], "503")) _ = s.other.fetchAdd(1, .monotonic);
            }
        }
    };

    var sb: [64]u8 = undefined;
    for (0..2) |_| {
        var runtime = try Runtime.init(std.testing.allocator, .{ .num_shards = 2, .listen_port = 0, .data_dir = data_dir, .dashboard_enabled = false, .trusted_network = true, .metrics_bind = "0.0.0.0", .admin_socket = try shortSocketPath(&sb, "scrape") });
        defer runtime.deinit();
        var s: Scraper = .{};
        s.len = (try std.fmt.bufPrint(&s.req, "GET /metrics HTTP/1.1\r\nHost: flo.example\r\nAuthorization: Bearer {s}\r\n\r\n", .{&key})).len;
        runtime.on_listening = .{ .ctx = &s, .f = Scraper.listening };
        defer if (s.thread) |t| {
            s.stop.store(true, .release);
            t.join();
        };
        try runtime.start();
        const begun = stdx.time.monotonicMs();
        while (!s.let_in.load(.acquire) and stdx.time.monotonicMs() - begun < 10_000) stdx.time.sleep(5 * std.time.ns_per_ms);
        try std.testing.expect(s.let_in.load(.acquire));
        try std.testing.expectEqual(@as(u32, 0), s.other.load(.monotonic));
        // Before the node stops, so that no scrape meets a closed listener.
        s.stop.store(true, .release);
        s.thread.?.join();
        s.thread = null;
        runtime.stop();
    }
}

/// A path for a test's admin socket: one in its data directory would be too
/// long. A node that asks for keys doesn't start without that socket.
fn shortSocketPath(buf: []u8, comptime name: []const u8) ![]const u8 {
    return std.fmt.bufPrint(buf, "/tmp/flo-test-" ++ name ++ "-{d}.sock", .{std.c.getpid()});
}

/// A FORMAT in `data_dir`, as a server that ran there wrote it: what a
/// test that builds a data directory by hand needs before a start reads it.
fn writeFormatFile(data_dir: []const u8) !void {
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const f = try stdx.fs.createFileAbsolute(try std.fmt.bufPrint(&buf, "{s}/{s}", .{ data_dir, data_format.FILENAME }), .{});
    defer stdx.fs.closeFile(f);
    try stdx.fs.writeAll(f, std.fmt.comptimePrint("{d}\n", .{data_format.CURRENT}));
}

test "Runtime: a shard that cannot boot fails the start with its own error, and nothing is left behind" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const data_dir = try stdx.fs.dirRealpathAlloc(tmp.dir, std.testing.allocator, ".");
    defer std.testing.allocator.free(data_dir);
    // Shard 2's directory is a file, so its init fails; the others boot,
    // or stop early, and are freed.
    try writeFormatFile(data_dir);
    {
        const path = try std.fmt.allocPrint(std.testing.allocator, "{s}/00002", .{data_dir});
        defer std.testing.allocator.free(path);
        const f = try stdx.fs.createFileAbsolute(path, .{});
        stdx.fs.closeFile(f);
    }

    var runtime = try Runtime.init(std.testing.allocator, .{
        .num_shards = 4,
        .listen_port = 0,
        .dev = true,
        .data_dir = data_dir,
        .metrics_enabled = false,
        .dashboard_enabled = false,
    });
    defer runtime.deinit();
    // Shard 2's own error, not the others' stopping because of it.
    try std.testing.expectError(error.NotDir, runtime.start());
    try std.testing.expect(!runtime.started);
    try std.testing.expect(runtime.shards == null);
}

/// A shard log of `entries` queue enqueues in `data_dir`, as shard `id` of
/// `shard_count`, flushed to segments.
fn writeShardLog(data_dir: []const u8, id: u16, shard_count: u16, entries: usize) !void {
    const pipe_fds = try stdx.io.pipe();
    defer _ = std.c.close(pipe_fds[0]);
    defer _ = std.c.close(pipe_fds[1]);
    var shard = try Shard.init(std.testing.allocator, id, shard_count, pipe_fds[0], data_dir, @import("../storage/partition.zig").Partition.DEFAULT_UAL_CAPACITY, 0, 0, .async_flush, 1, .single, .{}, .{});
    defer shard.deinit();
    shard.wireHandlerShardPtrs();
    for (0..entries) |i| {
        _ = try @import("../queue/handler.zig").proposeEnqueue(&shard, "q", "x");
        _ = shard.applyCommitted();
        if (i % 2000 == 1999) try shard.flushSegmentToDisk();
    }
    try shard.flushSegmentToDisk();
}

test "Runtime: each shard says it is done replaying as soon as it is, not when every shard is" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const data_dir = try stdx.fs.dirRealpathAlloc(tmp.dir, std.testing.allocator, ".");
    defer std.testing.allocator.free(data_dir);
    for (0..2) |i| try writeShardLog(data_dir, @intCast(i), 2, 100);

    var runtime = try Runtime.init(std.testing.allocator, .{ .num_shards = 2, .listen_port = 0, .data_dir = data_dir, .dev = true, .metrics_enabled = false, .dashboard_enabled = false });
    defer runtime.deinit();
    var health = try NodeHealth.init(std.testing.allocator, 1, 2);
    defer health.deinit(std.testing.allocator);
    var pipes: [2][2]i32 = undefined;
    for (&pipes) |*p| p.* = try stdx.io.pipe();
    defer for (pipes) |p| {
        _ = std.c.close(p[0]);
        _ = std.c.close(p[1]);
    };
    var shards: [2]Shard = undefined;
    var failed: [2]?anyerror = .{ null, null };
    const namespaces = try ns_table.Table.create(std.testing.allocator);
    defer namespaces.destroy();
    // Destroyed after the shards' deinit below, which releases into it.
    const access = try access_hub.Hub.create(std.testing.allocator, shards.len, .count);
    defer access.destroy();
    var boot: ShardBoot = .{
        .runtime = &runtime,
        .shards = &shards,
        .access = access,
        .health = &health,
        .namespaces = namespaces,
        .data_dir = data_dir,
        .pipes = &pipes,
        .cluster_node_id = 1,
        .shard0_role = .single,
        .raft_config = .{},
        .failed = &failed,
    };
    boot.run();
    defer for (&shards) |*shard| shard.deinit();
    try std.testing.expect(boot.firstError() == null);
    // Published by its worker, before anything after the boot runs.
    for (health.shards) |*slot| try std.testing.expect(slot.get() != .replaying and slot.get() != .loading);
}

test "Runtime: a shard that cannot boot stops the others' replays before they finish" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const data_dir = try stdx.fs.dirRealpathAlloc(tmp.dir, std.testing.allocator, ".");
    defer std.testing.allocator.free(data_dir);
    for ([_]u16{ 0, 1, 3 }) |id| try writeShardLog(data_dir, id, 4, 20_000);
    try writeFormatFile(data_dir);
    {
        const path = try std.fmt.allocPrint(std.testing.allocator, "{s}/00002", .{data_dir});
        defer std.testing.allocator.free(path);
        const f = try stdx.fs.createFileAbsolute(path, .{});
        stdx.fs.closeFile(f);
    }

    var runtime = try Runtime.init(std.testing.allocator, .{ .num_shards = 4, .listen_port = 0, .data_dir = data_dir, .dev = true, .metrics_enabled = false, .dashboard_enabled = false });
    defer runtime.deinit();
    try std.testing.expectError(error.NotDir, runtime.start());
    // However many ran at once, one of the others never reached its last
    // index: it stopped early, or was never started.
    var stopped_early = false;
    for ([_]usize{ 0, 1, 3 }) |i| {
        const slot = &runtime.health.?.shards[i];
        const last = slot.replay_last.load(.monotonic);
        if (last == 0 or slot.replay_index.load(.monotonic) < last) stopped_early = true;
    }
    try std.testing.expect(stopped_early);
}

test "RuntimeConfig: single-node does not want a Raft listener" {
    const plain = RuntimeConfig{ .listen_port = 9000 };
    try std.testing.expect(!plain.clusterListenerWanted());

    // A derived Raft port always differs from listen_port, so it must not be
    // used to infer whether this node is clustered.
    try std.testing.expectEqual(@as(u16, 9500), plain.effectiveRaftPort());
    try std.testing.expect(plain.effectiveRaftPort() != plain.listen_port);
}

test "RuntimeConfig: the listener comes up when peers are possible" {
    const seeded = RuntimeConfig{ .listen_port = 9000, .cluster_seeds = &.{"10.0.0.1:9500"} };
    try std.testing.expect(seeded.clusterListenerWanted());

    // A port alone names no role: startup refuses it rather than guessing.
    const explicit_port = RuntimeConfig{ .listen_port = 9000, .cluster_raft_port = 9500 };
    try std.testing.expect(!explicit_port.clusterListenerWanted());

    const enabled = RuntimeConfig{ .listen_port = 9000, .cluster_enabled = true };
    try std.testing.expect(enabled.clusterListenerWanted());
}

test "RuntimeConfig: an ephemeral listen_port must not derive a privileged Raft port" {
    // `listen_port = 0` means "pick an ephemeral port", so offsetting it would
    // yield privileged ports — 500 here, which Linux refuses. It must derive
    // ephemeral instead, and nothing about this config implies peers anyway.
    const ephemeral = RuntimeConfig{ .listen_port = 0 };
    try std.testing.expectEqual(@as(u16, 0), ephemeral.effectiveRaftPort());
    try std.testing.expect(!ephemeral.clusterListenerWanted());
}

test "RuntimeConfig: an ephemeral listen_port derives ephemeral ports, not privileged ones" {
    // listen_port = 0 asks the OS for any port, so there is no base to offset
    // from — offsetting anyway yields ports 1, 2 and 500, all privileged and
    // all refused on Linux. macOS permits bind(0.0.0.0:<low>), so a test that
    // only runs there will not catch a regression here.
    const ephemeral = RuntimeConfig{ .listen_port = 0 };
    try std.testing.expectEqual(@as(u16, 0), ephemeral.effectiveMetricsPort());
    try std.testing.expectEqual(@as(u16, 0), ephemeral.effectiveDashboardPort());
    try std.testing.expectEqual(@as(u16, 0), ephemeral.effectiveRaftPort());

    // A real base still derives as documented.
    const real = RuntimeConfig{ .listen_port = 9000 };
    try std.testing.expectEqual(@as(u16, 9001), real.effectiveMetricsPort());
    try std.testing.expectEqual(@as(u16, 9002), real.effectiveDashboardPort());
    try std.testing.expectEqual(@as(u16, 9500), real.effectiveRaftPort());

    // An explicit port always wins, even off an ephemeral base.
    const explicit = RuntimeConfig{ .listen_port = 0, .dashboard_port = 8080 };
    try std.testing.expectEqual(@as(u16, 8080), explicit.effectiveDashboardPort());
}

test "runtime: a data dir is locked by one holder at a time, and freed when it lets go" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try stdx.fs.dirRealpathAlloc(tmp.dir, std.testing.allocator, ".");
    defer std.testing.allocator.free(dir);

    const first = try lockDataDir(dir);
    try std.testing.expectError(error.DataDirInUse, lockDataDir(dir));
    stdx.fs.closeFile(first);
    stdx.fs.closeFile(try lockDataDir(dir));
}

test "runtime: the lock probe sees a lock another process holds, and a free one" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try stdx.fs.dirRealpathAlloc(tmp.dir, std.testing.allocator, ".");
    defer std.testing.allocator.free(dir);
    const path = try std.fs.path.join(std.testing.allocator, &.{ dir, LOCK_FILENAME });
    defer std.testing.allocator.free(path);

    const held = try lockDataDir(dir);
    try std.testing.expect(!otherProcessCanLock(path));
    stdx.fs.closeFile(held);
    // Unheld, the child takes it: what a filesystem that ignores flock looks like.
    try std.testing.expect(otherProcessCanLock(path));
}

/// Keeps the watched blocks, poisoned, when they are freed, so a write after
/// free shows as a changed byte; everything else passes through. Watched by
/// address: other allocations may share a block's size.
const PoisonFreed = struct {
    backing: std.mem.Allocator,
    watch: [2]usize = .{ 0, 0 },
    kept: [8][]u8 = undefined,
    kept_n: usize = 0,

    const POISON: u8 = 0xdb;

    fn allocator(self: *PoisonFreed) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret: usize) ?[*]u8 {
        const self: *PoisonFreed = @ptrCast(@alignCast(ctx));
        return self.backing.rawAlloc(len, alignment, ret);
    }

    fn resize(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) bool {
        const self: *PoisonFreed = @ptrCast(@alignCast(ctx));
        return self.backing.rawResize(memory, alignment, new_len, ret);
    }

    fn remap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) ?[*]u8 {
        const self: *PoisonFreed = @ptrCast(@alignCast(ctx));
        return self.backing.rawRemap(memory, alignment, new_len, ret);
    }

    fn free(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret: usize) void {
        const self: *PoisonFreed = @ptrCast(@alignCast(ctx));
        const at = @intFromPtr(memory.ptr);
        if ((at == self.watch[0] or at == self.watch[1]) and self.kept_n < self.kept.len) {
            @memset(memory, POISON);
            self.kept[self.kept_n] = memory;
            self.kept_n += 1;
            return;
        }
        self.backing.rawFree(memory, alignment, ret);
    }

    /// Whether every kept block is still all poison, then frees them.
    fn untouched(self: *PoisonFreed) bool {
        var clean = true;
        for (self.kept[0..self.kept_n]) |m| {
            for (m) |b| if (b != POISON) {
                clean = false;
                break;
            };
            self.backing.rawFree(m, std.mem.Alignment.of(MetricsRegistry), @returnAddress());
        }
        self.kept_n = 0;
        return clean;
    }
};

test "Runtime: a cluster start that fails after the bulk thread began stops it before freeing the shards" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try stdx.fs.dirRealpathAlloc(tmp.dir, std.testing.allocator, ".");
    defer std.testing.allocator.free(dir);
    // Another server answers on the admin socket, so the start fails past
    // the bulk thread and the shard threads. A short path: the tmp dir's
    // may be past what a Unix socket path holds.
    var path_buf: [64]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, "/tmp/flo-bulk-admin-{d}.sock", .{std.c.getpid()});
    const held = try stdx.net.unixListen(path);
    defer {
        _ = std.c.close(held.fd);
        stdx.fs.deleteFileAbsolute(path) catch {};
    }

    var runtime = try Runtime.init(std.testing.allocator, .{ .num_shards = 1, .listen_port = 0, .data_dir = dir, .dashboard_enabled = false, .metrics_enabled = false, .cluster_enabled = true, .cluster_node_id = 1, .cluster_client_keys_unchecked = true, .cluster_secret = "flo-secret-" ++ stdx.repeat("8", 64), .admin_socket = path });
    defer runtime.deinit();
    try std.testing.expectError(error.AdminSocketInUse, runtime.start());
    // The start's own cleanup took the bulk thread down, before the shards
    // whose buffers it writes into: not left to deinit, which comes after.
    try std.testing.expect(runtime.bulk_io == null);
    try std.testing.expect(runtime.shards == null);
}

test "Runtime: an admin socket is unsafe unless it is a socket this user owns that no group or other user may open" {
    const uid: u32 = 501;
    const ok: stdx.fs.Meta = .{ .dev = 1, .ino = 2, .mode = stdx.fs.Meta.IFSOCK | 0o600, .uid = uid, .ctime_ns = 0 };
    try std.testing.expectEqual(@as(?[]const u8, null), adminSocketUnsafe(ok, uid));
    // Owner bits other than read and write don't open it to anyone else.
    var owner_only = ok;
    owner_only.mode = stdx.fs.Meta.IFSOCK | 0o700;
    try std.testing.expectEqual(@as(?[]const u8, null), adminSocketUnsafe(owner_only, uid));

    for ([_]u32{ 0o660, 0o606, 0o640, 0o604, 0o620, 0o602, 0o610, 0o601, 0o666 }) |bits| {
        var open = ok;
        open.mode = stdx.fs.Meta.IFSOCK | bits;
        try std.testing.expectEqualStrings("can be opened by its group or by other users", adminSocketUnsafe(open, uid).?);
    }
    var file = ok;
    file.mode = 0o100000 | 0o600;
    try std.testing.expectEqualStrings("is not a socket", adminSocketUnsafe(file, uid).?);
    try std.testing.expectEqualStrings("is owned by another user", adminSocketUnsafe(ok, uid + 1).?);
}

test "Runtime: a data directory another user owns or may enter refuses the start, whatever making it owner-only reported" {
    const mine: stdx.fs.Meta = .{ .dev = 1, .ino = 2, .mode = 0o040700, .uid = 501, .ctime_ns = 0 };
    try std.testing.expect(dataDirUnsafe(mine, 501) == null);
    try std.testing.expectEqualStrings("is owned by another user", dataDirUnsafe(mine, 0).?);
    for ([_]u32{ 0o010, 0o001, 0o040, 0o004, 0o020, 0o002 }) |bits| {
        var open = mine;
        open.mode |= bits;
        try std.testing.expect(dataDirUnsafe(open, 501) != null);
    }

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try stdx.fs.dirRealpathAlloc(tmp.dir, std.testing.allocator, ".");
    defer std.testing.allocator.free(dir);
    var runtime = try Runtime.init(std.testing.allocator, .{ .num_shards = 1, .listen_port = 0, .data_dir = dir, .dev = true, .dashboard_enabled = false, .metrics_enabled = false });
    defer runtime.deinit();
    // As a file system that ignored the chmod would leave it.
    runtime.test_data_dir = .{ .dev = 0, .ino = 0, .mode = 0o040755, .uid = std.c.geteuid(), .ctime_ns = 0 };
    try std.testing.expectError(error.DataDirUnsafe, runtime.start());
}

test "Runtime: a server whose user others could pass for refuses the start, makes nothing, and wipes the first admin's key" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const parent = try stdx.fs.dirRealpathAlloc(tmp.dir, std.testing.allocator, ".");
    defer std.testing.allocator.free(parent);
    const dir = try std.fs.path.join(std.testing.allocator, &.{ parent, "data" });
    defer std.testing.allocator.free(dir);
    const key_text = @import("../access/key_text.zig");
    var seed: key_text.Held = .{ .set = true };
    try key_text.generate(&seed.text);
    var runtime = try Runtime.init(std.testing.allocator, .{ .num_shards = 1, .listen_port = 0, .data_dir = dir, .dev = true, .dashboard_enabled = false, .metrics_enabled = false, .admin_seed = &seed });
    defer runtime.deinit();
    for ([_]stdx.net.UidShared{ .unknown, .shared }) |shared| {
        runtime.test_uid_shared = shared;
        try std.testing.expectError(error.ServerUserAmbiguous, runtime.start());
    }
    try std.testing.expectError(error.FileNotFound, stdx.fs.access(dir, .{}));
    try std.testing.expect(!seed.set and std.mem.allEqual(u8, &seed.text, 0));
}

/// The sockets below 1024 this process has open, one bit each.
fn openSockets() std.StaticBitSet(1024) {
    var set: std.StaticBitSet(1024) = .empty;
    for (0..1024) |fd| {
        if (@import("builtin").os.tag == .linux) {
            var sx: std.os.linux.Statx = undefined;
            if (std.c.statx(@intCast(fd), "", std.c.AT.EMPTY_PATH, .{ .TYPE = true }, &sx) == 0 and sx.mode & std.c.S.IFMT == std.c.S.IFSOCK) set.set(fd);
        } else {
            var st: std.c.Stat = undefined;
            if (std.c.fstat(@intCast(fd), &st) == 0 and st.mode & std.c.S.IFMT == std.c.S.IFSOCK) set.set(fd);
        }
    }
    return set;
}

test "Runtime: a node that can't have its admin socket doesn't start, whatever keeps it from one, and does on --dev" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try stdx.fs.dirRealpathAlloc(tmp.dir, std.testing.allocator, ".");
    defer std.testing.allocator.free(dir);
    var shared_buf: [64]u8 = undefined;
    const shared = try std.fmt.bufPrintSentinel(&shared_buf, "/tmp/flo-shared-admin-{d}", .{std.c.getpid()}, 0);
    try stdx.fs.makePath(shared);
    defer _ = std.c.rmdir(shared);
    try std.testing.expectEqual(@as(c_int, 0), std.c.chmod(shared, 0o777));
    var in_shared_buf: [80]u8 = undefined;
    const in_shared = try std.fmt.bufPrint(&in_shared_buf, "{s}/admin.sock", .{shared});

    for ([_][]const u8{
        // A test is refused the home directory, as a user without one is.
        "~/admin.sock",
        "/tmp/" ++ stdx.repeat("a", stdx.net.UNIX_PATH_MAX) ++ ".sock",
        "/" ++ stdx.repeat("a", 2 * std.fs.max_path_bytes),
        in_shared,
        "/tmp/flo-no-such-directory/admin.sock",
    }) |path| for ([_]bool{ false, true }) |dev| {
        errdefer std.debug.print("{s}, dev {}\n", .{ path[0..@min(path.len, 80)], dev });
        var runtime = try Runtime.init(std.testing.allocator, .{ .num_shards = 1, .listen_port = 0, .data_dir = dir, .dev = dev, .dashboard_enabled = false, .metrics_enabled = false, .admin_socket = path });
        defer runtime.deinit();
        if (dev) {
            try runtime.start();
            runtime.stop();
        } else {
            try std.testing.expectError(error.NoAdminSocket, runtime.start());
            try std.testing.expect(runtime.shards == null);
        }
    };
}

test "Runtime: a node whose admin socket other users could open refuses to start and leaves no socket or descriptor behind" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try stdx.fs.dirRealpathAlloc(tmp.dir, std.testing.allocator, ".");
    defer std.testing.allocator.free(dir);
    // A short path: the tmp dir's may be past what a Unix socket path holds.
    var path_buf: [64]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, "/tmp/flo-unsafe-admin-{d}.sock", .{std.c.getpid()});
    defer stdx.fs.deleteFileAbsolute(path) catch {};

    const before = openSockets();
    var runtime = try Runtime.init(std.testing.allocator, .{ .num_shards = 1, .listen_port = 0, .data_dir = dir, .dev = true, .dashboard_enabled = false, .metrics_enabled = false, .admin_socket = path });
    var live = true;
    defer if (live) runtime.deinit();
    // As a file system that ignored the server's chmod would leave it.
    runtime.test_admin_file = .{ .dev = 0, .ino = 0, .mode = stdx.fs.Meta.IFSOCK | 0o660, .uid = std.c.geteuid(), .ctime_ns = 0 };
    try std.testing.expectError(error.AdminSocketUnsafe, runtime.start());

    var z: [64]u8 = undefined;
    const path_z = try std.fmt.bufPrintSentinel(&z, "{s}", .{path}, 0);
    try std.testing.expectEqual(@as(?stdx.fs.Meta, null), try stdx.fs.lstatMeta(path_z));
    try std.testing.expect(runtime.shards == null);
    // The client port and the admin socket are closed with it.
    runtime.deinit();
    live = false;
    // Only new sockets, so another test's files coming and going don't count.
    var left = openSockets();
    left.setIntersection(before.complement());
    try std.testing.expectEqual(@as(usize, 0), left.count());
}

test "Runtime: a cluster member's shutdown writes nothing to its metrics after freeing them, with a peer linked" {
    var poison: PoisonFreed = .{ .backing = std.testing.allocator };
    const gpa = poison.allocator();
    const secret = "flo-secret-" ++ stdx.repeat("7", 64);

    var tmp_a = std.testing.tmpDir(.{});
    defer tmp_a.cleanup();
    const dir_a = try stdx.fs.dirRealpathAlloc(tmp_a.dir, std.testing.allocator, ".");
    defer std.testing.allocator.free(dir_a);
    var tmp_b = std.testing.tmpDir(.{});
    defer tmp_b.cleanup();
    const dir_b = try stdx.fs.dirRealpathAlloc(tmp_b.dir, std.testing.allocator, ".");
    defer std.testing.allocator.free(dir_b);

    var a = try Runtime.init(gpa, .{ .num_shards = 1, .listen_port = 0, .data_dir = dir_a, .dashboard_enabled = false, .cluster_enabled = true, .cluster_node_id = 1, .dev = true, .cluster_client_keys_unchecked = true, .cluster_secret = secret });
    var a_up = false;
    defer if (a_up) a.deinit();
    try a.start();
    a_up = true;
    try std.testing.expect(a.metrics_registry != null);

    var seed_buf: [32]u8 = undefined;
    const seed = try std.fmt.bufPrint(&seed_buf, "127.0.0.1:{d}", .{a.raft_network.?.listen_port});
    var b = try Runtime.init(gpa, .{ .num_shards = 1, .listen_port = 0, .data_dir = dir_b, .dashboard_enabled = false, .cluster_node_id = 2, .cluster_seeds = &.{seed}, .dev = true, .cluster_client_keys_unchecked = true, .cluster_secret = secret });
    var b_up = false;
    defer if (b_up) b.deinit();
    try b.start();
    b_up = true;

    poison.watch = .{ @intFromPtr(a.metrics_registry.?), @intFromPtr(b.metrics_registry.?) };
    var tries: usize = 0;
    while (!a.raft_network.?.isLinked(2) or !b.raft_network.?.isLinked(1)) : (tries += 1) {
        if (tries == 200) return error.NeverLinked;
        stdx.time.sleep(50 * std.time.ns_per_ms);
    }
    b.deinit();
    b_up = false;
    a.deinit();
    a_up = false;
    try std.testing.expectEqual(@as(usize, 2), poison.kept_n);
    try std.testing.expect(poison.untouched());
}

test "runtime: the per-address connection cap reaches the shared table, 0 leaves it off, and unset it is worked out at start" {
    inline for (.{ 0, 5 }) |cap| {
        var runtime = try Runtime.init(std.testing.allocator, .{ .num_shards = 1, .listen_port = 0, .max_connections_per_address = cap });
        defer runtime.deinit();
        try std.testing.expectEqual(@as(u32, cap), runtime.per_address.cap);
    }
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const data_dir = try stdx.fs.dirRealpathAlloc(tmp.dir, std.testing.allocator, ".");
    defer std.testing.allocator.free(data_dir);
    // Eight connections, so two an address.
    var defaults = try Runtime.init(std.testing.allocator, .{ .num_shards = 1, .listen_port = 0, .data_dir = data_dir, .dev = true, .max_connections = 8 });
    defer defaults.deinit();
    try defaults.start();
    defer defaults.stop();
    try std.testing.expectEqual(@as(u32, 2), defaults.per_address.cap);
}

test "Runtime: a cluster member, first or joining, is refused snapshots; a server alone takes them, and any role takes off" {
    for ([_]@import("../config/server.zig").Snapshots{ .write, .on }) |how| {
        try std.testing.expectError(error.SnapshotsNeedLoneNode, Runtime.snapshotsFit(.bootstrap, how));
        try std.testing.expectError(error.SnapshotsNeedLoneNode, Runtime.snapshotsFit(.join, how));
        try Runtime.snapshotsFit(.single, how);
    }
    for ([_]shard_mod.ClusterRole{ .single, .bootstrap, .join }) |role| try Runtime.snapshotsFit(role, .off);
}
