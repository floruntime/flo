//! Cluster Test Context
//!
//! Manages a multi-node Flo cluster for end-to-end testing.
//! Supports configurable node count (2-5 nodes) with automatic
//! cluster formation via Raft.
//!
//! ## Usage
//! ```zig
//! const stdx = @import("stdx");
//!
//! test "cluster test" {
//!     // Create a 3-node cluster
//!     var cluster = try stdx.testing.ClusterContext.init(allocator, .{ .node_count = 3 });
//!     defer cluster.deinit();
//!
//!     // Execute on specific node
//!     try cluster.execOn(0, &.{ "kv", "set", "key", "value" });
//!
//!     // Capture output from another node
//!     const value = try cluster.execCaptureOn(1, &.{ "kv", "get", "key" });
//!     defer allocator.free(value);
//!
//!     // Stop a specific node (for failure testing)
//!     cluster.stopNode(0);
//!
//!     // Restart a stopped node
//!     try cluster.restartNode(0);
//! }
//! ```

const std = @import("std");
const stdx = @import("../../mod.zig");
const Allocator = std.mem.Allocator;
const ServerProcess = @import("server.zig").ServerProcess;
const CliRunner = @import("client.zig").CliRunner;

/// Start a server with retry: under heavy test load, port allocation
/// or readiness checks can transiently fail.
fn startServerWithRetry(server: *ServerProcess) !void {
    const max_retries: u8 = 3;
    var attempt: u8 = 0;
    while (true) {
        // Only the last attempt prints the server's log tail; earlier ones are
        // usually the same failure and would triple the output.
        server.dump_log_on_failure = (attempt + 1 >= max_retries);
        server.start() catch |err| {
            attempt += 1;
            if (attempt >= max_retries) return err;
            std.debug.print("[cluster] Server start attempt {d}/{d} failed, retrying...\n", .{ attempt, max_retries });
            stdx.time.sleep(1000 * std.time.ns_per_ms);
            continue;
        };
        return;
    }
}

/// Maximum number of nodes supported in a test cluster
pub const MAX_NODES = 5;

/// Configuration for cluster initialization
pub const ClusterConfig = struct {
    /// Number of nodes (2-5)
    node_count: u8 = 3,
    /// Cluster nodes log at debug by default. Most of startup — everything
    /// between topology verification and the acceptor going live — logs only
    /// at debug, so at info a node that stalls in there leaves no trace of how
    /// far it got. The log is only printed as a bounded tail on failure, so
    /// this costs nothing when tests pass.
    log_level: []const u8 = "debug",
    /// Durability mode for all nodes
    durability: ServerProcess.Durability = .sync,
    /// Longest wait for the cluster to form: every node a voter, or past
    /// the third, a caught-up replica (joiners vote only once the leader
    /// promotes them, and it promotes up to three).
    formation_delay_ns: u64 = 30 * std.time.ns_per_s,
    /// Number of shards per node
    shards: u8 = 1,
    /// Tiered-log config applied to every node (e.g. a small hot_buffer_capacity
    /// to force hot-ring wrap/spill in replication tests).
    tiered_log: ServerProcess.TieredLogConfig = .{},
    /// Serve each node's metrics port, for its `/status`.
    metrics_enabled: bool = false,
    /// Environment added to each node's, by node: one node's build behaving
    /// unlike the others'.
    node_env: [MAX_NODES][]const [2][]const u8 = @splat(&.{}),
    /// Config file text added to each node's, by node.
    node_config: [MAX_NODES]?[]const u8 = @splat(null),
    /// Spawn the flo-faults binary on every node (the fault e2e drive). The
    /// fault e2e files set this. See ServerConfig.faults.
    faults: bool = false,
};

/// Multi-node cluster context for e2e testing
pub const ClusterContext = struct {
    const Self = @This();

    allocator: Allocator,
    config: ClusterConfig,
    servers: [MAX_NODES]?*ServerProcess,
    clis: [MAX_NODES]?*CliRunner,
    endpoints: [MAX_NODES]?[]const u8,
    node_count: u8,
    /// Every joiner's `--join`, kept for as long as a node may restart.
    seed_endpoint: ?[]const u8 = null,

    /// Initialize a cluster with the given configuration
    pub fn init(allocator: Allocator, config: ClusterConfig) !Self {
        if (config.node_count < 2 or config.node_count > MAX_NODES) {
            return error.InvalidNodeCount;
        }

        var self = Self{
            .allocator = allocator,
            .config = config,
            .servers = @as([MAX_NODES]?*ServerProcess, @splat(null)),
            .clis = @as([MAX_NODES]?*CliRunner, @splat(null)),
            .endpoints = @as([MAX_NODES]?[]const u8, @splat(null)),
            .node_count = config.node_count,
        };

        // Start node 1 (seed node - no --join)
        // Note: Don't set explicit node_id - let it be auto-generated from host:port
        // This ensures consistency with how joining nodes compute peer_node_id
        // Set cluster_enabled to ensure raft_port is allocated for cluster networking
        self.servers[0] = try ServerProcess.initWithConfig(allocator, .{
            .durability = config.durability,
            .shards = config.shards,
            .tiered_log = config.tiered_log,
            .log_level = config.log_level,
            .cluster_enabled = true, // Seed node needs Raft listener
            .metrics_enabled = config.metrics_enabled,
            .extra_config = config.node_config[0],
            .faults = config.faults,
        });
        self.servers[0].?.extra_env = config.node_env[0];
        // Covers every node created so far. A per-iteration `errdefer` in the
        // join loop below would only fire for its own iteration, leaking the
        // nodes already started when a later one fails.
        errdefer self.deinitServers();
        startServerWithRetry(self.servers[0].?) catch |err| {
            std.debug.print("[cluster] Seed node failed to start: {}\n", .{err});
            return err;
        };

        // Get seed node's raft endpoint
        const seed_endpoint = try self.servers[0].?.getRaftEndpoint(allocator);
        self.seed_endpoint = seed_endpoint;

        // Start remaining nodes (join seed)
        // Note: Don't set explicit node_id - let it be auto-generated from host:port
        for (1..config.node_count) |i| {
            self.servers[i] = try ServerProcess.initWithConfig(allocator, .{
                .durability = config.durability,
                .shards = config.shards,
                .tiered_log = config.tiered_log,
                .log_level = config.log_level,
                .join_addresses = seed_endpoint,
                .metrics_enabled = config.metrics_enabled,
                .extra_config = config.node_config[i],
                .faults = config.faults,
            });
            self.servers[i].?.extra_env = config.node_env[i];
            startServerWithRetry(self.servers[i].?) catch |err| {
                std.debug.print("[cluster] Node {d} of {d} failed to start: {}\n", .{ i, config.node_count, err });
                return err;
            };
        }

        // Create CLI runners for each node
        for (0..config.node_count) |i| {
            self.endpoints[i] = try self.servers[i].?.getEndpoint(allocator);
            errdefer if (self.endpoints[i]) |e| allocator.free(e);
            self.clis[i] = try CliRunner.init(allocator, self.servers[i].?.flo_binary, self.endpoints[i].?);
            errdefer if (self.clis[i]) |c| c.deinit();
            if (self.servers[i].?.adminConfig()) |c| try self.clis[i].?.setNodeConfig(c);
        }

        try self.awaitFormed(config.formation_delay_ns);
        return self;
    }

    /// Wait until three nodes report a voter's role and the rest a
    /// replica's; which joiners the leader promotes is whichever catch up
    /// first. With fewer than three, the seed alone votes: the leader
    /// promotes only into an odd count.
    fn awaitFormed(self: *Self, limit_ns: u64) !void {
        const want_voters: usize = if (self.node_count >= 3) 3 else 1;
        const step_ms = 250;
        var waited_ns: u64 = 0;
        while (waited_ns < limit_ns) : (waited_ns += step_ms * std.time.ns_per_ms) {
            var voters: usize = 0;
            var replicas: usize = 0;
            for (0..self.node_count) |i| {
                const out = self.execCaptureAnyOn(i, &.{ "cluster", "status", "-o", "json" }) catch break;
                defer self.allocator.free(out);
                if (std.mem.indexOf(u8, out, "\"role\":\"leader\"") != null or std.mem.indexOf(u8, out, "\"role\":\"follower\"") != null) voters += 1;
                if (std.mem.indexOf(u8, out, "\"role\":\"replica\"") != null) replicas += 1;
            }
            if (voters == want_voters and voters + replicas == self.node_count) return;
            stdx.time.sleep(step_ms * std.time.ns_per_ms);
        }
        std.debug.print("[cluster] not formed within {d} s\n", .{limit_ns / std.time.ns_per_s});
        self.printLogs();
        return error.ClusterNotFormed;
    }

    /// Initialize with default 3-node configuration
    pub fn initDefault(allocator: Allocator) !Self {
        return init(allocator, .{});
    }

    /// Tear down any servers created so far. Safe to call with unset slots,
    /// so it doubles as the error-path cleanup for a partially built cluster.
    fn deinitServers(self: *Self) void {
        for (0..self.node_count) |i| {
            if (self.servers[i]) |server| {
                server.stop();
                server.deinit();
                self.servers[i] = null;
            }
        }
        if (self.seed_endpoint) |e| self.allocator.free(e);
        self.seed_endpoint = null;
    }

    /// Clean up all resources
    pub fn deinit(self: *Self) void {
        for (0..self.node_count) |i| {
            if (self.clis[i]) |cli| {
                cli.deinit();
                self.clis[i] = null;
            }
            if (self.endpoints[i]) |endpoint| {
                self.allocator.free(endpoint);
                self.endpoints[i] = null;
            }
            if (self.servers[i]) |server| {
                server.stop();
                server.deinit();
                self.servers[i] = null;
            }
        }
        if (self.seed_endpoint) |e| self.allocator.free(e);
        self.seed_endpoint = null;
    }

    /// Fail the test loudly if any node has exited unexpectedly. Called from
    /// every command path below — including the retry/poll loops, which reach it
    /// through these base calls each attempt — so a node that died mid-test (a
    /// peer-bind collision, a crash) is reported as that exit, with the node
    /// index and reason, instead of masking as a not_found on a surviving node
    /// that the poll then spins on. An intentional stopNode (the SIGTERM/SIGKILL
    /// the harness sent) and an awaited crash are not flagged.
    pub fn assertNodesAlive(self: *Self) void {
        for (self.servers[0..self.node_count], 0..) |maybe, i| {
            const server = maybe orelse continue;
            var buf: [32]u8 = undefined;
            server.assertAlive(std.fmt.bufPrint(&buf, "cluster node {d}", .{i}) catch "a cluster node");
        }
    }

    /// Execute command on specific node (fire-and-forget, asserts success)
    pub fn execOn(self: *Self, node: usize, args: []const []const u8) !void {
        if (node >= self.node_count) return error.InvalidNodeIndex;
        self.assertNodesAlive();
        const cli = self.clis[node] orelse return error.NodeNotRunning;

        var result = try cli.run(args);
        defer result.deinit();
        if (!result.succeeded()) {
            std.debug.print("Node {d} command failed:\n  stdout: {s}\n  stderr: {s}\n", .{
                node,
                result.stdout,
                result.stderr,
            });
            return error.CommandFailed;
        }
    }

    /// Run an admin command on `node` — one the node serves on its admin
    /// socket (cluster promote/remove, repair) rather than the client port —
    /// passing `--config` so the CLI finds that node's `[admin]` socket. The
    /// node carries the change to the leader, so any member may run it.
    pub fn execAdminOn(self: *Self, node: usize, args: []const []const u8) !void {
        if (node >= self.node_count) return error.InvalidNodeIndex;
        const server = self.servers[node] orelse return error.NodeNotRunning;
        var full: std.ArrayListUnmanaged([]const u8) = .empty;
        defer full.deinit(self.allocator);
        try full.appendSlice(self.allocator, args);
        try full.append(self.allocator, "--config");
        try full.append(self.allocator, server.config_file);
        return self.execOn(node, full.items);
    }

    /// The config file for `node`, to pass as `--config` when driving an admin
    /// command whose result the caller inspects itself.
    pub fn configFileOf(self: *const Self, node: usize) ?[]const u8 {
        if (node >= self.node_count) return null;
        const server = self.servers[node] orelse return null;
        return server.config_file;
    }

    /// Execute command and capture output on specific node
    /// Caller owns returned memory
    pub fn execCaptureOn(self: *Self, node: usize, args: []const []const u8) ![]const u8 {
        if (node >= self.node_count) return error.InvalidNodeIndex;
        self.assertNodesAlive();
        const cli = self.clis[node] orelse return error.NodeNotRunning;

        var result = try cli.run(args);
        defer result.deinit();
        if (!result.succeeded()) {
            std.debug.print("Node {d} command failed:\n  stdout: {s}\n  stderr: {s}\n", .{
                node,
                result.stdout,
                result.stderr,
            });
            return error.CommandFailed;
        }
        return try self.allocator.dupe(u8, result.stdout);
    }

    /// Execute command and capture output regardless of exit code
    /// Useful for checking "not found" results
    /// Caller owns returned memory
    pub fn execCaptureAnyOn(self: *Self, node: usize, args: []const []const u8) ![]const u8 {
        if (node >= self.node_count) return error.InvalidNodeIndex;
        self.assertNodesAlive();
        const cli = self.clis[node] orelse return error.NodeNotRunning;

        var result = try cli.run(args);
        defer result.deinit();
        // Return stdout regardless of exit code
        return try self.allocator.dupe(u8, result.stdout);
    }

    /// Execute command on a node with retries.
    /// Retries up to `max_retries` times with `delay_ms` between attempts.
    /// Useful after leader failover or when waiting for Raft replication.
    pub fn execOnWithRetry(self: *Self, node: usize, args: []const []const u8, max_retries: u8, delay_ms: u64) !void {
        var attempts: u8 = 0;
        while (true) {
            self.execOn(node, args) catch |err| {
                attempts += 1;
                if (attempts > max_retries) return err;
                stdx.time.sleep(delay_ms * std.time.ns_per_ms);
                continue;
            };
            return;
        }
    }

    /// Execute command and capture output with retries.
    /// Retries up to `max_retries` times with `delay_ms` between attempts.
    /// Caller owns returned memory.
    pub fn execCaptureOnWithRetry(self: *Self, node: usize, args: []const []const u8, max_retries: u8, delay_ms: u64) ![]const u8 {
        var attempts: u8 = 0;
        while (true) {
            return self.execCaptureOn(node, args) catch |err| {
                attempts += 1;
                if (attempts > max_retries) return err;
                stdx.time.sleep(delay_ms * std.time.ns_per_ms);
                continue;
            };
        }
    }

    /// Poll a command until its output contains `expected`.
    /// Retries up to `max_retries` times with `delay_ms` between attempts.
    /// Useful when replication may return stale (but successful) data.
    /// Caller owns returned memory.
    pub fn pollUntilContains(self: *Self, node: usize, args: []const []const u8, expected: []const u8, max_retries: u8, delay_ms: u64) ![]const u8 {
        var attempts: u8 = 0;
        while (true) {
            const output = self.execCaptureOn(node, args) catch |err| {
                attempts += 1;
                if (attempts > max_retries) return err;
                stdx.time.sleep(delay_ms * std.time.ns_per_ms);
                continue;
            };
            if (std.mem.indexOf(u8, output, expected) != null) return output;
            self.allocator.free(output);
            attempts += 1;
            if (attempts > max_retries) return error.CommandFailed;
            stdx.time.sleep(delay_ms * std.time.ns_per_ms);
        }
    }

    /// Poll a command (ignoring exit code) until its output contains `expected`.
    /// Caller owns returned memory.
    pub fn pollAnyUntilContains(self: *Self, node: usize, args: []const []const u8, expected: []const u8, max_retries: u8, delay_ms: u64) ![]const u8 {
        var attempts: u8 = 0;
        while (true) {
            const output = self.execCaptureAnyOn(node, args) catch |err| {
                attempts += 1;
                if (attempts > max_retries) return err;
                stdx.time.sleep(delay_ms * std.time.ns_per_ms);
                continue;
            };
            if (std.mem.indexOf(u8, output, expected) != null) return output;
            self.allocator.free(output);
            attempts += 1;
            if (attempts > max_retries) return error.CommandFailed;
            stdx.time.sleep(delay_ms * std.time.ns_per_ms);
        }
    }

    /// Stop a specific node (for failure testing)
    pub fn stopNode(self: *Self, node: usize) void {
        if (node >= self.node_count) return;
        if (self.servers[node]) |server| {
            server.stop();
        }
    }

    /// Kill a node at once, as a crash would.
    pub fn killNode(self: *Self, node: usize) void {
        if (node >= self.node_count) return;
        if (self.servers[node]) |server| server.kill();
    }

    /// Restart a previously stopped node
    pub fn restartNode(self: *Self, node: usize) !void {
        if (node >= self.node_count) return error.InvalidNodeIndex;
        const server = self.servers[node] orelse return error.NodeNotInitialized;
        try server.start();
        // A restart takes a new port: the node's CLI follows it.
        const endpoint = try server.getEndpoint(self.allocator);
        errdefer self.allocator.free(endpoint);
        const cli = try CliRunner.init(self.allocator, server.flo_binary, endpoint);
        errdefer cli.deinit();
        if (server.adminConfig()) |c| try cli.setNodeConfig(c);
        if (self.clis[node]) |old| old.deinit();
        if (self.endpoints[node]) |old| self.allocator.free(old);
        self.clis[node] = cli;
        self.endpoints[node] = endpoint;

        // Small delay for node to rejoin cluster
        stdx.time.sleep(500 * std.time.ns_per_ms);
    }

    /// Get the number of running nodes
    pub fn runningNodeCount(self: *const Self) u8 {
        var count: u8 = 0;
        for (0..self.node_count) |i| {
            if (self.servers[i]) |server| {
                if (server.started) count += 1;
            }
        }
        return count;
    }

    /// Get the endpoint for a specific node
    pub fn getNodeEndpoint(self: *const Self, node: usize) ?[]const u8 {
        if (node >= self.node_count) return null;
        return self.endpoints[node];
    }

    /// Get the server process for a specific node
    pub fn getServer(self: *const Self, node: usize) ?*ServerProcess {
        if (node >= self.node_count) return null;
        return self.servers[node];
    }

    /// Dump logs from all nodes (for debugging test failures)
    /// Returns the combined log output as an allocated string
    pub fn dumpLogs(self: *const Self, max_bytes_per_node: usize) ![]const u8 {
        var output: std.ArrayListUnmanaged(u8) = .empty;
        errdefer output.deinit(self.allocator);

        for (0..self.node_count) |i| {
            if (self.servers[i]) |s| {
                const log_file = stdx.fs.openFileAbsolute(s.log_file_path, .{}) catch |e| {
                    try output.appendSlice(self.allocator, "--- Node ");
                    try output.append(self.allocator, @as(u8, @intCast(i)) + '0');
                    try output.appendSlice(self.allocator, " log: Could not open: ");
                    try output.appendSlice(self.allocator, @errorName(e));
                    try output.appendSlice(self.allocator, " ---\n");
                    continue;
                };
                defer stdx.fs.closeFile(log_file);

                // Write header
                try output.appendSlice(self.allocator, "\n--- Node ");
                try output.append(self.allocator, @as(u8, @intCast(i)) + '0');
                try output.appendSlice(self.allocator, " log (");
                try output.appendSlice(self.allocator, s.log_file_path);
                try output.appendSlice(self.allocator, ") ---\n");

                // Read log content
                const buf = try self.allocator.alloc(u8, max_bytes_per_node);
                defer self.allocator.free(buf);
                const n = stdx.fs.readAll(log_file, buf) catch 0;
                try output.appendSlice(self.allocator, buf[0..n]);
                try output.append(self.allocator, '\n');
            }
        }

        return output.toOwnedSlice(self.allocator);
    }

    /// Print logs from all nodes to stderr (for test debugging)
    pub fn printLogs(self: *const Self) void {
        const logs = self.dumpLogs(262144) catch |e| {
            std.debug.print("Failed to dump logs: {}\n", .{e});
            return;
        };
        defer self.allocator.free(logs);
        std.debug.print("{s}", .{logs});
    }

    /// Get cluster stats summary (for debugging)
    pub fn getClusterSummary(self: *const Self) void {
        std.debug.print("\n=== Cluster Summary ===\n", .{});
        std.debug.print("Node count: {d}, Running: {d}\n", .{ self.node_count, self.runningNodeCount() });
        for (0..self.node_count) |i| {
            if (self.servers[i]) |s| {
                const status = if (s.started) "RUNNING" else "STOPPED";
                std.debug.print("  Node {d}: {s} (flo:{d}, raft:{d})\n", .{
                    i,
                    status,
                    s.port,
                    s.raft_port,
                });
            }
        }
        std.debug.print("=======================\n", .{});
    }
};
