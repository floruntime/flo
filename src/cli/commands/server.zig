//! Server management commands for Flo CLI using Commander framework
//!
//! Usage:
//!   flo server start [--config flo.toml] [--port 9000] [--data-dir ./data] [--shards N]
//!   flo server stop [--data-dir ./data] [--force]
//!   flo server status [--data-dir ./data]
//!   flo server repair skip --data-dir ./data --shard N --index I [--yes]
//!   flo server salvage --data-dir ./data --shard N --truncate-after I [--yes]
//!   flo server wipe --data-dir ./data [--keep-as NAME] [--yes]

const std = @import("std");
const admin_seed = @import("../../access/seed.zig");
const stdx = @import("stdx");
const Allocator = std.mem.Allocator;
const commander = @import("../commander/mod.zig");
const outcome = @import("../outcome.zig");
const limits = @import("../../protocol/limits.zig");
const output = @import("../output.zig");
const build_info = @import("../../build_info.zig");
const server_config = @import("../../config/mod.zig").server;
const cluster_config = @import("../../config/cluster.zig");
const Runtime = @import("../../node/runtime.zig").Runtime;
const runtime_mod = @import("../../node/runtime.zig");
const offline = @import("../../node/offline.zig");
const silent_loss = @import("../../node/silent_loss.zig");
const SalvageCommand = silent_loss.SalvageCommand;
const data_format = @import("../../node/data_format.zig");
const membership = @import("../../raft/membership.zig");
const RuntimeConfig = @import("../../node/runtime.zig").RuntimeConfig;
const listen = @import("../../config/listen.zig");
const posix = std.posix;

/// Wrapper to cast *anyopaque to *Context
fn wrapHandler(comptime handler: fn (*commander.Context) commander.Error!void) commander.RunFn {
    return struct {
        fn run(ctx_ptr: *anyopaque) commander.Error!void {
            const ctx: *commander.Context = @ptrCast(@alignCast(ctx_ptr));
            return handler(ctx);
        }
    }.run;
}

/// What `server start --partitions` is told, after "unknown flag --partitions: ".
pub const PARTITIONS_FLAG_GONE = "no longer a flag: every cluster has 4096 key partitions; leave it off";

/// Create the server command tree
pub fn createServerCommand(allocator: Allocator) !*commander.Command {
    const cmd = try commander.newBuilder(allocator)
        .name("server")
        .about("Server management commands")
        .group("Server Commands")
        .longAbout(
            \\Manage the Flo server lifecycle.
            \\
            \\The server command provides subcommands for starting, stopping,
            \\and managing the Flo server instance.
        )
        .subcommand(
            commander.newBuilder(allocator)
                .name("start")
                .about("Start the Flo server")
                .longAbout(
                    \\Start the Flo server with the specified configuration.
                    \\
                    \\Configuration priority (highest to lowest):
                    \\  1. Command-line flags
                    \\  2. flo.toml config file
                    \\  3. Built-in defaults
                    \\
                    \\Cluster mode:
                    \\  Neither flag:  a single node; nothing to configure
                    \\  --cluster:     the first member; it leads alone until others join
                    \\  --join host:port[,...]: joins the members it can reach and is added by the leader
                    \\  Restart a member with --join, never --cluster: a member that lost its
                    \\  data and starts with --cluster founds a second cluster. With --join it
                    \\  rejoins and votes only once it has caught up; if a majority lost theirs,
                    \\  see `flo server inspect` and `flo server force-members`.
                    \\  Every member proves the same shared secret at the peer port:
                    \\  make one with `flo server secret`, then set it in [cluster] secret,
                    \\  [cluster] secret_file (mode 600) or FLO_CLUSTER_SECRET.
                    \\  A cluster replicates one shard: leave --shards at its default, or set 1.
                    \\
                    \\Development:
                    \\  --dev runs one node with every listener on 127.0.0.1 and the web
                    \\  dashboard on. The dashboard authenticates no one yet, so it is off
                    \\  otherwise unless [dashboard] enabled = true.
                    \\
                    \\Note: Shard count defines data topology and cannot be changed after
                    \\      initial data is written without running a rebalance operation.
                )
                .examples(&.{
                    "flo server start",
                    "flo server start --dev",
                    "flo server start --port 9000",
                    "flo server start --config /etc/flo/flo.toml",
                    "flo server start -p 9000 --data-dir /var/lib/flo",
                    "flo server start --durability sync --data-dir /var/lib/flo",
                    "flo server start --cluster",
                    "flo server start --join 192.168.1.10:9500",
                    "flo server start --join 192.168.1.10:9500,192.168.1.11:9500",
                })
                .stringFlag("config", 'c', "", "Path to flo.toml config file")
                .uintFlag("port", 'p', 0, "TCP port to listen on (default: 9000; 0 picks a free one, printed when ready)")
                .stringFlag("data-dir", 'd', "", "Data directory for storage")
                .stringFlag("durability", 0, "", "Storage durability: sync or async_flush")
                .uintFlag("shards", 's', 0, "Number of data shards (0=auto)")
                .uintFlag("max-txn-ops", 0, 0, "Most ops one KV transaction may hold, 1 to 256 (default: 64); more costs latency")
                .uintFlag("max-txn-bytes", 0, 0, "Most key and value bytes one KV transaction may hold, up to 1048576 (default: 262144); more costs latency")
                .stringFlag("log-level", 'l', "", "Log level: debug, info, warn, error")
                .stringFlag("log-format", 0, "", "Log format: text, json")
                .stringFlag("bind", 0, "", "Address to listen on (default: 127.0.0.1; off loopback also set [server] plaintext_clients)")
                .boolFlag("cluster", 0, "Start as the first member of a cluster: listen for peers, lead a group of one until others join")
                .stringFlag("join", 'j', "", "Join existing cluster (host:port[,host:port,...])")
                .uintFlag("node-id", 0, 0, "Node ID (0=auto-generate from hostname:port)")
                .uintFlag("raft-port", 0, 0, "Peer port, with --cluster or --join (default: listen_port + 500)")
                .uintFlag("metrics-port", 0, 0, "Metrics HTTP port (default: listen_port + 1)")
                .uintFlag("dashboard-port", 0, 0, "Dashboard HTTP port (default: listen_port + 2)")
                .boolFlag("no-metrics", 0, "Disable metrics server")
                .boolFlag("no-dashboard", 0, "Disable web dashboard")
                .boolFlag("dev", 0, "Development: one node on loopback, with the web dashboard on")
                .action(wrapHandler(runStart)),
        )
        .subcommand(
            commander.newBuilder(allocator)
                .name("secret")
                .about("Print a new cluster secret")
                .longAbout(
                    \\Print a new secret for the peer port, from 32 random bytes. Give
                    \\every member the same one: in [cluster] secret, in a file named
                    \\by [cluster] secret_file (mode 600), or in FLO_CLUSTER_SECRET.
                    \\A cluster starts only with a secret in this form.
                )
                .examples(&.{
                    "flo server secret",
                    "flo server secret > /etc/flo/cluster.secret && chmod 600 /etc/flo/cluster.secret",
                })
                .action(wrapHandler(runSecret)),
        )
        .subcommand(
            commander.newBuilder(allocator)
                .name("inspect")
                .about("Show a stopped node's log, term and members")
                .longAbout(
                    \\Read the cluster group's log and hard state from a stopped node's
                    \\data directory: last index and term, what is committed, the latest
                    \\member list, and whether its lost-log guard is still on. Writes
                    \\nothing. When a majority has lost its data, run it on each survivor
                    \\and pick the most up-to-date log for force-members: the highest last
                    \\term, then the highest last index.
                )
                .examples(&.{
                    "flo server inspect --data-dir /var/lib/flo",
                })
                .stringFlag("config", 'c', "", "Config file naming the data directory")
                .stringFlag("data-dir", 'd', "", "Data directory (overrides the config)")
                .action(wrapHandler(runInspect)),
        )
        .subcommand(
            commander.newBuilder(allocator)
                .name("force-members")
                .about("Make a stopped node the cluster's only voter")
                .longAbout(
                    \\For when a majority of the cluster has lost its data and no leader
                    \\can be elected. Run on the stopped survivor with the most up-to-date
                    \\log (see inspect: the highest last term, then the highest last
                    \\index). It writes a member list naming only this node and retires
                    \\this node's cluster secret, so the server refuses to start with it.
                    \\Then restart this node with a new secret (flo server secret): the new
                    \\secret is what keeps the nodes left out from linking. Reset the
                    \\other nodes' data before they rejoin with --join and that secret.
                    \\
                    \\Without --yes it prints what it would change and stops.
                )
                .examples(&.{
                    "flo server force-members --data-dir /var/lib/flo",
                    "flo server force-members --data-dir /var/lib/flo --yes",
                })
                .stringFlag("config", 'c', "", "Config file naming the data directory and the secret")
                .stringFlag("data-dir", 'd', "", "Data directory (overrides the config)")
                .boolFlag("yes", 0, "Make the change")
                .action(wrapHandler(runForceMembers)),
        )
        .subcommand(
            commander.newBuilder(allocator)
                .name("repair")
                .about("Repair a stopped single node's halted shard")
                .subcommand(
                commander.newBuilder(allocator)
                    .name("skip")
                    .about("Skip the entry a shard halted at")
                    .longAbout(
                        \\For a shard halted at an entry no build can apply (its /status says
                        \\where, and why). On a stopped single node, it appends a repair that
                        \\skips that entry: the shard comes up past it, and the write never
                        \\runs, on this build or any later one. Its client was told so. The
                        \\other entries apply in order.
                        \\
                        \\Only the entry the shard is halted at is skipped: the one its last
                        \\run halted at, or whose apply crashed it.
                        \\
                        \\A skip settles a client's entry, or one message named with
                        \\--seq. If the server made the entry (a trigger's, a schedule's
                        \\or a child run's start), it may make it again, and the shard
                        \\halts again until a fixed build runs.
                        \\
                        \\Without --yes it prints the entry it would skip and stops.
                    )
                    .examples(&.{
                        "flo server repair skip --data-dir /var/lib/flo --shard 3 --index 18234",
                        "flo server repair skip --data-dir /var/lib/flo --shard 3 --index 18234 --reason \"malformed invoke\" --yes",
                    })
                    .stringFlag("config", 'c', "", "Config file naming the data directory")
                    .stringFlag("data-dir", 'd', "", "Data directory (overrides the config)")
                    .uintFlag("shard", 0, 0, "The halted shard")
                    .uintFlag("index", 0, 0, "The entry it halted at")
                    .stringFlag("reason", 0, "", "Why, recorded with the repair")
                    .boolFlag("yes", 0, "Append the repair")
                    .uintFlag("seq", 0, 0, "For a channel inbound: skip that message alone")
                    .boolFlag("whole-entry", 0, "For a channel inbound: skip every message it carries")
                    .action(wrapHandler(runRepairSkip)),
            ),
        )
        .subcommand(
            commander.newBuilder(allocator)
                .name("salvage")
                .about("Cut a stopped single node's damaged shard back to what reads")
                .longAbout(
                    \\For a shard offline on a single node because its data won't read (its
                    \\/status says why). On the stopped node, it drops every entry after the
                    \\one named, and the shard comes up with the entries through it. What it
                    \\drops is gone for good, committed writes included: their clients were
                    \\told they succeeded.
                    \\
                    \\A repair after the cut that skips an entry before it would be dropped
                    \\too, and that entry would run again: salvage refuses, unless
                    \\--undo-repairs says to. So it does where a segment is missing, or
                    \\its header won't read, since it may have held one. A cut that undoes a
                    \\repair, or may, also sets every snapshot of the shard aside: one may
                    \\hold the repair's effect. A log that lost its end, as a snapshot past
                    \\it shows, has that done too.
                    \\
                    \\Where the entry after the cut was the server's own (a trigger's, a
                    \\schedule's or a child run's start), the server may make it again.
                    \\
                    \\A snapshot of entries the log won't hold, or holds otherwise, keeps the
                    \\shard offline too. Those are renamed to end in .aside, never deleted.
                    \\Where they are all that is wrong, name the log's last entry, or 0 for a
                    \\shard whose log is gone: they are set aside and nothing is cut.
                    \\
                    \\On shard 0, which holds the keys and grants, a cut can bring access
                    \\back, and so can entries already gone: a key revoked, a principal
                    \\disabled, or a grant withdrawn or lowered in them works again from
                    \\the moment the shard starts. Salvage names those it can read. Look at
                    \\`flo auth list` before clients can reach the node, and take them away
                    \\again. Do it before making a key or principal: a new one may get the
                    \\id of one that was dropped.
                    \\
                    \\Without --truncate-after it names the highest entry it can keep, or
                    \\says what to do about the entry the shard went offline applying.
                    \\Without --yes it prints what it would drop, and the highest entry it can
                    \\keep (the last before the damage), and stops.
                )
                .examples(&.{
                    "flo server salvage --data-dir /var/lib/flo --shard 3 --truncate-after 18233",
                    "flo server salvage --data-dir /var/lib/flo --shard 3 --truncate-after 18233 --yes",
                })
                .stringFlag("config", 'c', "", "Config file naming the data directory")
                .stringFlag("data-dir", 'd', "", "Data directory (overrides the config)")
                .uintFlag("shard", 0, 0, "The damaged shard")
                .uintFlag("truncate-after", 0, 0, "The last entry to keep")
                .boolFlag("undo-repairs", 0, "Cut even where it drops a repair that skips an entry it keeps")
                .boolFlag("yes", 0, "Drop the entries")
                .action(wrapHandler(runSalvage)),
        )
        .subcommand(
            commander.newBuilder(allocator)
                .name("wipe")
                .about("Empty a stopped node's data directory")
                .longAbout(
                    \\For a data directory this binary refuses to start on: one written by an
                    \\older Flo (there is no migration), or one you mean to start over. On the
                    \\stopped node, it deletes everything in the directory, keeping the
                    \\directory itself, so it works on a mount point. Everything in it is gone
                    \\for good: keys, streams, queues, runs and the cluster membership.
                    \\
                    \\--keep-as NAME moves the contents into <data-dir>/.flo-kept-NAME instead,
                    \\where the next start leaves them alone.
                    \\
                    \\It needs the directory named: --data-dir, or a config that sets data_dir;
                    \\it never falls back to a default. It refuses a directory that holds no
                    \\Flo data (no FORMAT or SYSTEM Flo wrote, no shard directory), a running
                    \\server's, and one with another file system mounted inside it. It lists
                    \\the entries Flo never writes before deleting them. It never follows a
                    \\symlink: a link in the directory is removed, not what it points at.
                    \\
                    \\Without --yes it prints what it would delete and stops.
                )
                .examples(&.{
                    "flo server wipe --data-dir /var/lib/flo",
                    "flo server wipe --data-dir /var/lib/flo --keep-as before-upgrade --yes",
                })
                .stringFlag("config", 'c', "", "Config file naming the data directory")
                .stringFlag("data-dir", 'd', "", "Data directory (overrides the config)")
                .stringFlag("keep-as", 0, "", "Move the contents into <data-dir>/.flo-kept-NAME rather than delete them")
                .boolFlag("yes", 0, "Delete (or move) the contents")
                .action(wrapHandler(runWipe)),
        )
        .subcommand(@import("auth.zig").denyKeyCommand(allocator))
        .subcommand(
            commander.newBuilder(allocator)
                .name("stop")
                .about("Stop the Flo server")
                .stringFlag("config", 'c', "", "Config file naming the data directory")
                .stringFlag("data-dir", 'd', "", "Data directory (overrides the config)")
                .boolFlag("force", 'f', "Force immediate shutdown (SIGKILL)")
                .action(wrapHandler(runStop)),
        )
        .subcommand(
            commander.newBuilder(allocator)
                .name("status")
                .about("Show the server's process and data directory")
                .stringFlag("config", 'c', "", "Config file naming the data directory")
                .stringFlag("data-dir", 'd', "", "Data directory (overrides the config)")
                .action(wrapHandler(runServerStatus)),
        )
        .subcommand(
            commander.newBuilder(allocator)
                .name("metrics")
                .about("Fetch server metrics (Prometheus format)")
                .examples(&.{
                    "flo server metrics",
                    "flo server metrics --metrics-endpoint localhost:9001",
                    "flo server metrics --format json",
                })
                // Not -e/--endpoint: that names the server's client port everywhere.
                .stringFlag("metrics-endpoint", 0, "localhost:9001", "Metrics HTTP endpoint (host:port)")
                .stringFlag("format", 'f', "text", "Output format: text (the Prometheus exposition) or json")
                .action(wrapHandler(runMetrics)),
        )
        .build();
    cmd.retired_flags = &.{.{ .long = "partitions", .hint = PARTITIONS_FLAG_GONE }};
    return cmd;
}

// Signal handling
var shutdown_requested = std.atomic.Value(bool).init(false);

fn setupSignalHandlers() void {
    const handler = struct {
        fn handle(_: std.c.SIG) callconv(.c) void {
            shutdown_requested.store(true, .release);
        }
    }.handle;

    const act = std.posix.Sigaction{
        .handler = .{ .handler = handler },
        .mask = std.posix.sigemptyset(),
        .flags = 0,
    };

    std.posix.sigaction(std.posix.SIG.INT, &act, null);
    std.posix.sigaction(std.posix.SIG.TERM, &act, null);

    // Ignore SIGPIPE - we handle broken pipes via error returns from write()
    // Without this, writing to a socket whose peer has closed will kill the process
    const ignore_act = std.posix.Sigaction{
        .handler = .{ .handler = std.posix.SIG.IGN },
        .mask = std.posix.sigemptyset(),
        .flags = 0,
    };
    std.posix.sigaction(std.posix.SIG.PIPE, &ignore_act, null);

    // A hangup says so before it ends the process. The faults (SEGV, BUS,
    // ILL, FPE) are std's handler's, set at start: it runs on the thread's
    // signal stack, prints the trace, and lets the root's
    // `debug.handleSegfault` record a crash in apply. Replacing it here
    // would lose both.
    const crash_handler = struct {
        fn handle(sig: std.c.SIG) callconv(.c) noreturn {
            const pid = std.c.getpid();
            const sig_name = if (sig == std.posix.SIG.HUP) "SIGHUP" else "UNKNOWN";
            std.debug.print("\n=== CRASH SIGNAL {s} (sig={d}) received by PID {d} ===\n", .{ sig_name, @backingInt(sig), pid });
            // Re-raise the signal to get core dump/default behavior
            const default_act = std.posix.Sigaction{
                .handler = .{ .handler = std.posix.SIG.DFL },
                .mask = std.posix.sigemptyset(),
                .flags = 0,
            };
            std.posix.sigaction(sig, &default_act, null);
            _ = std.posix.raise(sig) catch {};
            // If raise failed, just exit
            std.c.exit(@as(c_int, @intCast(128 + @backingInt(sig))));
        }
    }.handle;

    const crash_act = std.posix.Sigaction{
        .handler = .{ .handler = crash_handler },
        .mask = std.posix.sigemptyset(),
        .flags = 0,
    };

    std.posix.sigaction(std.posix.SIG.HUP, &crash_act, null);
}

/// Expand ~ to home directory in path. Delegates to the shared `stdx.fs`
/// helper so CLI and runtime share one tilde-expansion implementation.
fn expandTilde(allocator: Allocator, path: []const u8) ![]const u8 {
    return @import("stdx").fs.expandTilde(allocator, path);
}

// PID file management
const PID_FILENAME = data_format.PID_FILENAME;

fn getPidFilePath(allocator: Allocator, data_dir: []const u8) ![]const u8 {
    return std.fmt.allocPrint(allocator, "{s}/{s}", .{ data_dir, PID_FILENAME });
}

/// The PID file holds `<pid> <port>`: the process to signal, and the port
/// it bound, for `server status`.
fn writePidFile(data_dir: []const u8, port: u16) !void {
    const pid = std.c.getpid();
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const pid_path = std.fmt.bufPrint(&path_buf, "{s}/{s}", .{ data_dir, PID_FILENAME }) catch return error.PathTooLong;

    const file = @import("stdx").fs.createFile(pid_path, .{}) catch |err| {
        std.log.err("Failed to create PID file: {}", .{err});
        return err;
    };
    defer @import("stdx").fs.closeFile(file);

    var buf: [32]u8 = undefined;
    const pid_str = std.fmt.bufPrint(&buf, "{d} {d}\n", .{ pid, port }) catch return error.InvalidPid;
    @import("stdx").fs.writeAll(file, pid_str) catch |err| {
        std.log.err("Failed to write PID file: {}", .{err});
        return err;
    };
}

const PidFile = struct { pid: posix.pid_t, port: ?u16 };

fn readPidFile(allocator: Allocator, data_dir: []const u8) !?PidFile {
    const pid_path = try getPidFilePath(allocator, data_dir);
    defer allocator.free(pid_path);

    const file = @import("stdx").fs.openFile(pid_path, .{}) catch |err| {
        if (err == error.FileNotFound) return null;
        return err;
    };
    defer @import("stdx").fs.closeFile(file);

    var buf: [32]u8 = undefined;
    const len = @import("stdx").fs.readAll(file, &buf) catch return null;
    if (len == 0) return null;

    var fields = std.mem.tokenizeAny(u8, buf[0..len], " \n\r");
    const pid = std.fmt.parseInt(posix.pid_t, fields.next() orelse return null, 10) catch return null;
    const port = if (fields.next()) |p| std.fmt.parseInt(u16, p, 10) catch null else null;
    return .{ .pid = pid, .port = port };
}

fn removePidFile(data_dir: []const u8) void {
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const pid_path = std.fmt.bufPrint(&path_buf, "{s}/{s}", .{ data_dir, PID_FILENAME }) catch return;
    @import("stdx").fs.deleteFile(pid_path) catch {};
}

fn isProcessRunning(pid: posix.pid_t) bool {
    // Send signal 0 to check if process exists
    posix.kill(pid, @fromBackingInt(@intCast(0))) catch |err| {
        // ESRCH means process doesn't exist
        return err != error.NoSuchProcess;
    };
    return true; // No error means process exists
}

fn runSecret(ctx: *commander.Context) commander.Error!void {
    var out: [cluster_config.SECRET_PREFIX.len + cluster_config.SECRET_HEX_LEN]u8 = undefined;
    cluster_config.newSecret(&out) catch {
        return outcome.localRefusal(ctx, "no randomness available for a secret", .{});
    };
    defer std.crypto.secureZero(u8, &out);
    ctx.print("{s}\n", .{&out});
}

/// The peer secret, from whichever one source names it: [cluster] secret,
/// [cluster] secret_file, or FLO_CLUSTER_SECRET. A container often has no
/// config file to keep it in. Two sources are refused: the second would be
/// silently ignored.
fn resolveSecret(ctx: *commander.Context, config: *server_config.ServerConfig) commander.Error!void {
    const allocator = ctx.allocator;
    const env_secret: ?[]const u8 = if (@import("stdx").io.getenv("FLO_CLUSTER_SECRET")) |s| (if (s.len > 0) s else null) else null;
    const sources = @as(u8, @intFromBool(config.cluster.secret != null)) + @intFromBool(config.cluster.secret_file != null) + @intFromBool(env_secret != null);
    if (sources > 1) {
        return outcome.usage(ctx, "the cluster secret is set more than once ([cluster] secret, [cluster] secret_file, FLO_CLUSTER_SECRET); keep one", .{});
    }
    if (config.cluster.secret_file) |path| {
        const s = cluster_config.readSecretFile(allocator, path) catch {
            return outcome.usage(ctx, "[cluster] secret_file {s} could not be used (see the log line above)", .{path});
        };
        defer {
            std.crypto.secureZero(u8, s);
            allocator.free(s);
        }
        config.cluster.secret = try config.dupeString(s);
    }
    if (env_secret) |s| config.cluster.secret = try config.dupeString(s);
}

const CLIENT_PORT_OPEN = "the client port on {s} can be reached from other hosts. Clients aren't authenticated yet and nothing is encrypted: whoever reaches it can read and change every namespace, and whoever is on the way can read what is sent";
const METRICS_OPEN = "the metrics listener on {s} can be reached from other hosts, and whoever reaches it can read /metrics and /status";
const DASHBOARD_OPEN = "the dashboard on {s} can be reached from other hosts and authenticates no one: whoever reaches it can read and change every namespace";
const DECLARED = " (plaintext_clients = \"trusted-network\" declares only trusted hosts can)";

/// Refuses a bind the listener would refuse, before anything starts, and
/// says how to allow it. `open` says what other hosts could do there.
fn checkBind(ctx: *commander.Context, config: *const server_config.ServerConfig, comptime section: []const u8, bind: []const u8, comptime open: []const u8) commander.Error!void {
    switch (listen.bindRule(bind, config.trusted_network)) {
        .ok => {},
        .invalid => return outcome.usage(ctx, section ++ " bind '{s}' isn't an IPv4 address or localhost", .{bind}),
        .untrusted => return outcome.usage(ctx, open ++ ". If only trusted hosts can reach it, say so: plaintext_clients = \"trusted-network\" under [server], or FLO_PLAINTEXT_CLIENTS=trusted-network in the environment (docker run -e FLO_PLAINTEXT_CLIENTS=trusted-network ...). Otherwise bind 127.0.0.1", .{bind}),
    }
}

/// A warning no log level silences: an operator who turned logging down
/// still learns what a port exposes.
fn warnOpen(config: *const server_config.ServerConfig, comptime fmt: []const u8, args: anytype) void {
    if (config.log_level == .err) std.debug.print("warning: " ++ fmt ++ "\n", args) else std.log.warn(fmt, args);
}

fn runStart(ctx: *commander.Context) commander.Error!void {
    const allocator = ctx.allocator;
    // The global -e names a server to talk to; this one listens.
    if (ctx.flagChanged("endpoint")) return outcome.usage(ctx, "-e/--endpoint names a server to talk to; server start listens on --port", .{});
    if (admin_seed.bad) |why| {
        admin_seed.refused = true;
        return outcome.usage(ctx, "{s}", .{why});
    }

    // Get flag values (convert to appropriate types)
    const config_path = ctx.getString("config");
    // An explicit 0 asks for a free port, as `port = 0` does in flo.toml.
    const port = try ctx.getChangedPort("port");
    const data_dir = ctx.getString("data-dir");
    // Read wide so an out-of-range count is refused by the config check,
    // not truncated on the way in.
    const shards = ctx.getChangedUint("shards");
    const max_txn_ops = ctx.getChangedUint("max-txn-ops");
    const max_txn_bytes = ctx.getChangedUint("max-txn-bytes");
    const log_level = ctx.getString("log-level");
    const log_format = ctx.getString("log-format");
    const durability = ctx.getString("durability");

    const bind_override = ctx.getString("bind");

    // Cluster flags
    const cluster_first = ctx.getBool("cluster");
    const join_addrs = ctx.getString("join");
    const node_id_override = ctx.getChangedUint("node-id");
    const raft_port_override = try ctx.getChangedPort("raft-port");

    // Metrics and dashboard flags
    const metrics_port_override = try ctx.getChangedPort("metrics-port");
    const dashboard_port_override = try ctx.getChangedPort("dashboard-port");
    const no_metrics = ctx.getBool("no-metrics");
    const no_dashboard = ctx.getBool("no-dashboard");
    if (no_metrics and metrics_port_override != null) return outcome.usage(ctx, "--metrics-port names a port for the metrics server that --no-metrics turns off; give one or the other", .{});
    if (no_dashboard and dashboard_port_override != null) return outcome.usage(ctx, "--dashboard-port names a port for the dashboard that --no-dashboard turns off; give one or the other", .{});

    // Load configuration with CLI overrides
    var config = server_config.loadWithOverrides(
        allocator,
        stdx.nullIfEmpty(u8, config_path),
        port,
        stdx.nullIfEmpty(u8, data_dir),
        shards,
        stdx.nullIfEmpty(u8, log_level),
        stdx.nullIfEmpty(u8, log_format),
        stdx.nullIfEmpty(u8, durability),
    ) catch |err| {
        switch (err) {
            error.InvalidDurability => {
                ctx.printErr("Invalid --durability value. Use: sync or async_flush\n", .{});
            },
            // Already logged, naming the file or the flag.
            error.InvalidShardCount, error.UnknownSetting, error.InvalidSetting, error.FileNotFound => {},
            else => ctx.printErr("Error loading configuration: {}\n", .{err}),
        }
        return error.Usage;
    };
    defer config.deinit();

    if (max_txn_ops) |n| {
        if (n < 1 or n > limits.MAX_OPS_PER_TXN) return outcome.usage(ctx, "--max-txn-ops {d}: must be 1 to {d}", .{ n, limits.MAX_OPS_PER_TXN });
        config.kv.max_txn_ops = @intCast(n);
    }
    if (max_txn_bytes) |n| {
        if (n < 1 or n > limits.MAX_PAYLOAD_PER_TXN) return outcome.usage(ctx, "--max-txn-bytes {d}: must be 1 to {d}", .{ n, limits.MAX_PAYLOAD_PER_TXN });
        config.kv.max_txn_bytes = @intCast(n);
    }

    // Apply cluster CLI overrides
    if (cluster_first) config.cluster.enabled = true;
    if (node_id_override) |nid| {
        config.cluster.node_id = nid;
    }
    if (raft_port_override) |rp| {
        config.cluster.raft_port = rp;
    }
    if (metrics_port_override) |mp| {
        config.metrics.port = mp;
    }
    if (dashboard_port_override) |dp| {
        config.dashboard.port = dp;
    }
    if (no_metrics) {
        config.metrics.enabled = false;
    }
    if (no_dashboard) {
        config.dashboard.enabled = false;
    }

    try resolveSecret(ctx, &config);

    // --join flag overrides seeds from config
    var join_seeds_list: std.ArrayList([]const u8) = .empty;
    defer join_seeds_list.deinit(allocator);
    if (join_addrs) |addrs| {
        if (addrs.len > 0) {
            // Parse comma-separated addresses
            var iter = std.mem.splitScalar(u8, addrs, ',');
            while (iter.next()) |addr| {
                const trimmed = std.mem.trim(u8, addr, " \t");
                if (trimmed.len > 0) {
                    try join_seeds_list.append(allocator, trimmed);
                }
            }
            // Replace config seeds with CLI seeds
            config.cluster.seeds = join_seeds_list.items;
        }
    }

    if (bind_override) |b| {
        if (b.len > 0) {
            config.bind = try config.dupeString(b);
        }
    }

    // The dashboard authenticates no one yet: off unless asked for, by
    // [dashboard] enabled or by --dev, which keeps the node to itself.
    if (ctx.getBool("dev")) {
        if (config.cluster.enabled or config.cluster.seeds.len > 0) return outcome.usage(ctx, "--dev runs one node on loopback, not a cluster member; drop --dev, or drop --cluster, --join and [cluster]", .{});
        if (!listen.isLoopback(config.bind)) {
            return outcome.usage(ctx, "--dev serves on loopback only, and the client bind is '{s}'; drop --dev, or bind 127.0.0.1", .{config.bind});
        }
        if (config.dashboard.enabled orelse true) if (!listen.isLoopback(config.dashboard.bind)) return outcome.usage(ctx, "--dev serves on loopback only, and the dashboard bind is '{s}'; drop --dev, or bind it to 127.0.0.1", .{config.dashboard.bind});
        if (config.metrics.enabled) if (!listen.isLoopback(config.metrics.bind)) return outcome.usage(ctx, "--dev serves on loopback only, and the metrics bind is '{s}'; drop --dev, or bind it to 127.0.0.1", .{config.metrics.bind});
        config.dev = true;
    }
    if (dashboard_port_override != null and !(config.dashboard.enabled orelse config.dev)) {
        if (config.dashboard.enabled == null) return outcome.usage(ctx, "--dashboard-port names a port for the dashboard, which is off: turn it on with [dashboard] enabled = true, or start with --dev", .{});
        return outcome.usage(ctx, "--dashboard-port names a port for the dashboard that [dashboard] enabled = false turns off; give one or the other", .{});
    }

    if (@import("stdx").io.getenv("FLO_PLAINTEXT_CLIENTS")) |v| if (v.len > 0) {
        if (!server_config.isTrustedNetwork(v)) return outcome.usage(ctx, "FLO_PLAINTEXT_CLIENTS is \"{s}\"; the one value is \"trusted-network\", saying only trusted hosts can reach this node", .{v});
        config.trusted_network = true;
    };
    // Nothing off loopback without the operator's word that only trusted
    // hosts are there: each listener serves whoever reaches it.
    const dashboard_on = config.dashboard.enabled orelse config.dev;
    try checkBind(ctx, &config, "[server]", config.bind, CLIENT_PORT_OPEN);
    if (config.metrics.enabled) try checkBind(ctx, &config, "[metrics]", config.metrics.bind, METRICS_OPEN);
    if (dashboard_on) try checkBind(ctx, &config, "[dashboard]", config.dashboard.bind, DASHBOARD_OPEN);

    // Apply log configuration
    stdx.log.configure(.{
        .level = switch (config.log_level) {
            .debug => .debug,
            .info => .info,
            .warn => .warn,
            .err => .err,
        },
        .format = switch (config.log_format) {
            .text => .text,
            .json => .json,
        },
    });

    if (config.dashboard.enabled == null and !config.dev) {
        std.log.info("dashboard off: it authenticates no one yet; [dashboard] enabled = true or --dev turns it on", .{});
    } else if (dashboard_on) {
        const declared: []const u8 = if (listen.isLoopback(config.dashboard.bind)) "" else DECLARED;
        warnOpen(&config, "the dashboard on {s} authenticates no one: whoever reaches it can read and change every namespace{s}", .{ config.dashboard.bind, declared });
    }
    if (!listen.isLoopback(config.bind)) warnOpen(&config, "the client port on {s} authenticates no one yet and encrypts nothing: whoever reaches it can read and change every namespace{s}", .{ config.bind, DECLARED });
    if (config.metrics.enabled and !listen.isLoopback(config.metrics.bind)) warnOpen(&config, "the metrics listener on {s} authenticates no one: whoever reaches it can read /metrics and /status{s}", .{ config.metrics.bind, DECLARED });

    // Expand ~ in data_dir path
    const expanded_data_dir = expandTilde(allocator, config.data_dir) catch |err| {
        return outcome.usage(ctx, "cannot expand data directory path: {}", .{err});
    };
    defer allocator.free(expanded_data_dir);

    // Print startup banner
    ctx.print("\n", .{});
    ctx.print("  ╔═══════════════════════════════════════╗\n", .{});
    ctx.print("  ║             FLO SERVER                ║\n", .{});
    ctx.print("  ╚═══════════════════════════════════════╝\n", .{});
    ctx.print("\n", .{});
    ctx.print("  Port:       {d}\n", .{config.port});
    ctx.print("  Bind:       {s}\n", .{config.bind});
    ctx.print("  Data dir:   {s}\n", .{expanded_data_dir});
    const rc_preview = config.toRuntimeConfig();
    if (config.shards == 0 and rc_preview.clusterListenerWanted()) {
        ctx.print("  Shards:     1 (a cluster replicates one shard)\n", .{});
    } else if (config.shards == 0) {
        const cpu_count = std.Thread.getCpuCount() catch 1;
        ctx.print("  Shards:     auto ({d} CPUs)\n", .{cpu_count});
    } else {
        ctx.print("  Shards:     {d}\n", .{config.shards});
    }
    ctx.print("  Log level:  {s}\n", .{@tagName(config.log_level)});
    ctx.print("  Durability: {s}\n", .{@tagName(config.durability)});

    // Print cluster info
    ctx.print("\n", .{});
    ctx.print("  Cluster:\n", .{});
    if (config.cluster.node_id == 0) {
        ctx.print("    Node ID:    auto (stored in the data dir after first start)\n", .{});
    } else {
        ctx.print("    Node ID:    {d}\n", .{config.cluster.node_id});
    }
    // Report the port Raft will actually bind, not the unset config value,
    // which reads as 0 while the listener is up on listen_port + 500.
    if (rc_preview.clusterListenerWanted()) {
        ctx.print("    Peer port:  {d}\n", .{rc_preview.effectiveRaftPort()});
    } else {
        ctx.print("    Peer port:  not listening (single node)\n", .{});
    }
    if (config.cluster.seeds.len > 0) {
        ctx.print("    Mode:       joining {s}", .{config.cluster.seeds[0]});
        for (config.cluster.seeds[1..]) |seed| {
            ctx.print(",{s}", .{seed});
        }
        ctx.print("\n", .{});
    } else if (config.cluster.enabled) {
        ctx.print("    Mode:       first member of a cluster\n", .{});
    } else {
        ctx.print("    Mode:       single node\n", .{});
    }
    ctx.print("\n", .{});

    // Ensure data directory exists
    @import("stdx").fs.makePath(expanded_data_dir) catch |err| {
        if (err != error.PathAlreadyExists) {
            return outcome.localRefusal(ctx, "cannot create data directory '{s}': {}", .{ expanded_data_dir, err });
        }
    };

    // Convert to RuntimeConfig with expanded path
    var runtime_config = config.toRuntimeConfig();
    runtime_config.data_dir = expanded_data_dir;

    // Initialize runtime
    ctx.print("Starting server...\n", .{});

    // Set up signal handlers BEFORE runtime init
    // This ensures SIGPIPE is ignored before any threads start writing to sockets
    setupSignalHandlers();

    // Use every descriptor the OS allows before any socket opens: a low default
    // soft limit (256 under launchd, 1024 on a plain Linux shell) otherwise caps
    // how many connections, files and peers the node can hold at once.
    const fds = stdx.process.raiseOpenFileLimit();
    if (fds.was == 0) {
        std.log.warn("could not read the open-file limit; using it as set", .{});
    } else if (fds.refused) {
        std.log.warn("the OS refused to raise the open-file soft limit above {d}; using it as set", .{fds.was});
    } else if (fds.now > fds.was) {
        std.log.info("raised the open-file soft limit from {d} to {d}", .{ fds.was, fds.now });
    }

    // From here this process is the server, whose own clients present no key.
    @import("../client/base.zig").key_source = null;
    if (admin_seed.held.set) runtime_config.admin_seed = &admin_seed.held;
    var runtime = Runtime.init(allocator, runtime_config) catch |err| {
        return outcome.localRefusal(ctx, "cannot initialize runtime: {}", .{err});
    };
    var runtime_done = false;
    defer if (!runtime_done) runtime.deinit();
    runtime.on_listening = .{ .ctx = ctx, .f = printListening };

    // Start the runtime
    runtime.start() catch |err| {
        if (data_format.isRefusal(err)) return outcome.unusable(ctx, "cannot start runtime: {}", .{err});
        if (err == error.BootReadBlocked) {
            // A supervisor restarting at once would replay the whole log
            // again straight into the same shortage.
            stdx.time.sleep(std.time.ns_per_s);
            return outcome.localRetryable(ctx, "cannot start: a shard could not read its log at boot (a resource failure; the log names the file). Nothing says the log is damaged; a restart may succeed", .{});
        }
        // Starting it again reads the same rows.
        if (err == error.KeysDamaged) return outcome.unusable(ctx, "cannot start: the stored keys in the data directory are damaged. Restore it from another node or a backup, but keep the file denied_keys in it: it names the keys denied on this node", .{});
        if (err == error.DeniedKeysUnusable) return outcome.unusable(ctx, "cannot start: the list of denied keys in the data directory can't be used, as the log above says", .{});
        return outcome.localRefusal(ctx, "cannot start runtime: {}", .{err});
    };

    // The ports bound, not asked for: with port 0 this is the only way to
    // learn where clients and peers connect.
    const bound_port = runtime.boundPort();
    const ports = runtime.ports();
    var peer_buf: [8]u8 = undefined;
    var metrics_buf: [8]u8 = undefined;
    var dashboard_buf: [8]u8 = undefined;
    ctx.print("\n", .{});
    ctx.print("Flo server ready on {s}:{d} (peer {s}, metrics {s}, dashboard {s})\n", .{
        config.bind,
        bound_port,
        portText(&peer_buf, ports.peer),
        portText(&metrics_buf, ports.metrics),
        portText(&dashboard_buf, ports.dashboard),
    });
    ctx.print("Build: {s}\n", .{build_info.line});
    ctx.print("Press Ctrl+C to stop.\n", .{});
    ctx.print("\n", .{});

    // Write PID file for server stop/status commands
    writePidFile(expanded_data_dir, bound_port) catch |err| {
        ctx.printErr("Warning: Could not write PID file: {}\n", .{err});
    };

    // Wait for shutdown signal
    while (!shutdown_requested.load(.acquire)) {
        @import("stdx").time.sleep(100 * std.time.ns_per_ms);
    }

    ctx.print("\nShutting down...\n", .{});

    // Stop runtime (signals cores to stop and waits for threads), and
    // release everything it holds, the data dir's lock included, before
    // the PID file goes: `server stop` takes its removal to mean a new
    // server may start on this data dir.
    runtime.stop();
    runtime.deinit();
    runtime_done = true;
    removePidFile(expanded_data_dir);

    ctx.print("Server stopped.\n", .{});
}

/// The config an offline command reads: the file named, or the defaults,
/// with --data-dir over its data_dir.
fn offlineConfig(ctx: *commander.Context) commander.Error!server_config.ServerConfig {
    const config_path = ctx.getString("config");
    const data_dir = ctx.getString("data-dir");
    return server_config.loadWithOverrides(ctx.allocator, stdx.nullIfEmpty(u8, config_path), null, stdx.nullIfEmpty(u8, data_dir), null, null, null, null) catch |err| {
        switch (err) {
            error.UnknownSetting, error.InvalidSetting, error.FileNotFound => {},
            else => ctx.printErr("Error loading configuration: {}\n", .{err}),
        }
        return error.Usage;
    };
}

/// Lock the data dir and read its cluster group, printing what it holds.
fn openOffline(ctx: *commander.Context, data_dir: []const u8, lock: *stdx.fs.File) commander.Error!offline.Summary {
    try lockOffline(ctx, data_dir, lock);
    const sum = offline.summarize(ctx.allocator, data_dir) catch |err| {
        stdx.fs.closeFile(lock.*);
        if (err == error.LogReadBlocked) return outcome.localRetryable(ctx, "{s} can't be read right now (a resource failure); run this again", .{data_dir});
        if (err == error.LogDiskFailing) return outcome.localRetryable(ctx, "{s} can't be read: the disk may be failing; run again once it reads, or replace the disk", .{data_dir});
        return outcome.localRefusal(ctx, "cannot read the cluster group in {s}: {}", .{ data_dir, err });
    };
    printGroup(ctx, data_dir, 0, &sum);
    return sum;
}

/// Lock the data dir, refusing a running server's and a format this binary
/// doesn't read.
fn lockOffline(ctx: *commander.Context, data_dir: []const u8, lock: *stdx.fs.File) commander.Error!void {
    const lock_was_there = runtime_mod.lockFileExists(data_dir);
    lock.* = runtime_mod.lockExistingDataDir(data_dir) catch |err| return switch (err) {
        error.DataDirMissing => outcome.usage(ctx, "data directory {s} does not exist", .{data_dir}),
        error.DataDirInUse => outcome.localRefusal(ctx, "data directory {s} is in use by a running flo server; stop it first", .{data_dir}),
        else => outcome.localRefusal(ctx, "cannot lock data directory {s}: {}", .{ data_dir, err }),
    };
    // A format this binary doesn't read is refused before anything in it is.
    var why: [data_format.MESSAGE_MAX]u8 = undefined;
    const refusal = data_format.checkReadOnly(ctx.allocator, data_dir, &why) catch |err| {
        stdx.fs.closeFile(lock.*);
        return outcome.localRefusal(ctx, "cannot read {s}/{s}: {}", .{ data_dir, data_format.FILENAME, err });
    };
    if (refusal) |r| {
        if (!lock_was_there) runtime_mod.removeLockFile(data_dir);
        stdx.fs.closeFile(lock.*);
        return outcome.unusable(ctx, "{s}", .{r.message});
    }
}

/// What shard `shard`'s log holds; shard 0's is the cluster group.
fn printGroup(ctx: *commander.Context, data_dir: []const u8, shard: u16, sum: *const offline.Summary) void {
    if (shard == 0) ctx.print("data dir:    {s} (cluster group)\n", .{data_dir}) else ctx.print("data dir:    {s} (shard {d})\n", .{ data_dir, shard });
    if (sum.hard_state) |hs| {
        ctx.print("hard state:  node {d}, term {d}, voted for {d}{s}\n", .{ hs.node_id, hs.term, hs.voted_for, if (hs.lost_log) "; lost-log guard on, not voting yet" else "" });
    } else {
        ctx.print("hard state:  none (never written, or lost)\n", .{});
    }
    if (sum.last_index == 0) {
        ctx.print("log:         empty\n", .{});
    } else {
        ctx.print("log:         indices {d}..{d}, last term {d}\n", .{ sum.first_index, sum.last_index, sum.last_term });
        ctx.print("committed:   through {d} (as last flushed)\n", .{sum.commit});
    }
    // Only shard 0's log holds the member list.
    if (shard != 0) {} else if (sum.member_count > 0) {
        var voters: [membership.MAX_MEMBERS]u32 = undefined;
        ctx.print("members:     {any}, voters {any} (config at index {d}, term {d})\n", .{ sum.configMembers(), sum.config.voterIds(&voters), sum.config_index, sum.config_term });
        ctx.print("cluster:     {x}, generation {d}, next id {d}\n", .{ &sum.config.cluster_id, sum.config.generation, sum.config.next_id });
    } else {
        ctx.print("members:     no member list in the log\n", .{});
    }
    if (sum.truncation_pending) ctx.print("note:        a log truncation is pending; the server finishes it at its next start\n", .{});
}

fn runInspect(ctx: *commander.Context) commander.Error!void {
    var config = try offlineConfig(ctx);
    defer config.deinit();
    const data_dir = expandTilde(ctx.allocator, config.data_dir) catch |err|
        return outcome.usage(ctx, "cannot expand data directory path: {}", .{err});
    defer ctx.allocator.free(data_dir);
    var lock: stdx.fs.File = undefined;
    _ = try openOffline(ctx, data_dir, &lock);
    defer stdx.fs.closeFile(lock);
}

fn runForceMembers(ctx: *commander.Context) commander.Error!void {
    var config = try offlineConfig(ctx);
    defer config.deinit();
    try resolveSecret(ctx, &config);
    const secret = config.cluster.secret orelse {
        return outcome.usage(ctx, "force-members retires this node's cluster secret, and none is set; set it as the server does ([cluster] secret, secret_file or FLO_CLUSTER_SECRET)", .{});
    };
    const data_dir = expandTilde(ctx.allocator, config.data_dir) catch |err|
        return outcome.usage(ctx, "cannot expand data directory path: {}", .{err});
    defer ctx.allocator.free(data_dir);
    var lock: stdx.fs.File = undefined;
    var sum = try openOffline(ctx, data_dir, &lock);
    defer stdx.fs.closeFile(lock);

    if (sum.last_index == 0) {
        return outcome.localRefusal(ctx, "this node has no log; there is nothing to recover from. Run force-members on a node that has one (see inspect)", .{});
    }
    // Before the secret is retired: a node with no member list has no
    // cluster to restart.
    if (sum.config_index == 0) {
        return outcome.localRefusal(ctx, "this node's log names no member list, so it holds no cluster to restart; run force-members on a node whose inspect shows one", .{});
    }
    const hs = sum.hard_state orelse {
        return outcome.localRefusal(ctx, "this node has a log but no hard state, so its node id is not on disk and force-members cannot name it. Start it once with --join and --node-id set to its id from the member list above (it writes its hard state and waits guarded), stop it, then run force-members again", .{});
    };
    if (sum.truncation_pending) {
        return outcome.localRefusal(ctx, "a log truncation is pending; start and stop the server once to finish it, then run force-members again", .{});
    }
    if (!ctx.getBool("yes")) {
        if (hs.lost_log) ctx.print("\nWarning: this node's lost-log guard never finished; its log may be behind what the group committed. Prefer a survivor whose guard is off.\n", .{});
        ctx.print("\nWould make node {d} the only voter (a member list at index {d}, everything through it committed) and retire this node's cluster secret. Run again with --yes to do it.\n", .{ hs.node_id, sum.last_index + 1 });
        return;
    }
    // Retired first: a crash after the member list is written must not
    // leave the old secret usable.
    offline.retire(ctx.allocator, data_dir, secret, @intCast(@divFloor(@max(0, stdx.time.milliTimestamp()), 1000))) catch |err| {
        return outcome.localRefusal(ctx, "cannot record the retired secret in {s}: {}", .{ data_dir, err });
    };
    offline.forceMembers(ctx.allocator, data_dir, &sum) catch |err| {
        return outcome.localRefusal(ctx, "cannot write the member list: {}. This node's secret is already retired and its members are unchanged, which fails safe: fix the cause and run force-members again", .{err});
    };
    ctx.print("\nNode {d} is now the only voter (member list at index {d}).\n", .{ hs.node_id, sum.last_index + 1 });
    ctx.print("Restart it with a new [cluster] secret (flo server secret); with it the nodes left out cannot link.\n", .{});
    ctx.print("Reset the other nodes' data before they rejoin with --join and the new secret.\n", .{});
}

fn runRepairSkip(ctx: *commander.Context) commander.Error!void {
    const index = ctx.getUint("index") orelse 0;
    if (index == 0) return outcome.usage(ctx, "--index is required: the entry the shard halted at (its /status says, as halt_index)", .{});
    const shard_flag = ctx.getChangedUint("shard") orelse return outcome.usage(ctx, "--shard is required: the shard that halted (its /status says)", .{});
    if (shard_flag > std.math.maxInt(u16)) return outcome.usage(ctx, "--shard {d} is past the last shard", .{shard_flag});
    const shard: u16 = @intCast(shard_flag);
    var config = try offlineConfig(ctx);
    defer config.deinit();
    const data_dir = expandTilde(ctx.allocator, config.data_dir) catch |err|
        return outcome.usage(ctx, "cannot expand data directory path: {}", .{err});
    defer ctx.allocator.free(data_dir);
    var lock: stdx.fs.File = undefined;
    try lockOffline(ctx, data_dir, &lock);
    defer stdx.fs.closeFile(lock);
    var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dir = offline.shardDir(&dir_buf, data_dir, shard) catch return outcome.usage(ctx, "data directory path too long", .{});
    if (stdx.fs.openDir(dir, .{})) |d| stdx.fs.closeDir(d) else |_| {
        return outcome.localRefusal(ctx, "{s} has no shard {d}", .{ data_dir, shard });
    }
    const sum = offline.summarizeDir(ctx.allocator, dir) catch |err| {
        if (err == error.LogReadBlocked) return outcome.localRetryable(ctx, "{s} can't be read right now (a resource failure); run this again", .{data_dir});
        if (err == error.LogDiskFailing) return outcome.localRetryable(ctx, "{s} can't be read: the disk may be failing; run again once it reads, or replace the disk", .{data_dir});
        return outcome.localRefusal(ctx, "cannot read shard {d}'s log in {s}: {}", .{ shard, data_dir, err });
    };
    printGroup(ctx, data_dir, shard, &sum);
    // A member's shard is repaired by its group: skipped offline here, it
    // would hold what the others don't.
    const group = offline.summarize(ctx.allocator, data_dir) catch |err| {
        if (err == error.LogReadBlocked) return outcome.localRetryable(ctx, "{s} can't be read right now (a resource failure); run this again", .{data_dir});
        if (err == error.LogDiskFailing) return outcome.localRetryable(ctx, "{s} can't be read: the disk may be failing; run again once it reads, or replace the disk", .{data_dir});
        return outcome.localRefusal(ctx, "cannot read the cluster group in {s}: {}", .{ data_dir, err });
    };
    if (group.member_count > 1) {
        return outcome.localRefusal(ctx, "this data directory belongs to a cluster of {d}; a member's shard is repaired by the cluster (flo cluster repair skip), not offline", .{group.member_count});
    }
    if (sum.truncation_pending) {
        return outcome.localRefusal(ctx, "shard {d} has a log truncation pending; start and stop the server once to finish it, then run repair again", .{shard});
    }
    const arena = ctx.allocator.alloc(u8, 4 * 1024 * 1024) catch return outcome.localRefusal(ctx, "out of memory", .{});
    defer ctx.allocator.free(arena);
    const halted = offline.entryAt(ctx.allocator, dir, index, arena) catch |err| switch (err) {
        error.LogReadBlocked => return outcome.localRetryable(ctx, "shard {d}'s entry {d} can't be read right now (a resource failure); run this again", .{ shard, index }),
        error.LogDiskFailing => return outcome.localRetryable(ctx, "shard {d}'s entry {d} can't be read: the disk may be failing; run again once it reads, or replace the disk", .{ shard, index }),
        else => return outcome.localRefusal(ctx, "shard {d}'s log doesn't hold entry {d} (it holds {d}..{d})", .{ shard, index, sum.first_index, sum.last_index }),
    };
    const type_name = std.enums.tagName(@import("../../storage/ual/entry.zig").EntryType, @fromBackingInt(halted.header.entry_type)) orelse "unknown";
    ctx.print("\nshard {d}, entry {d}: {s}, term {d}, {d} bytes{s}\n", .{ shard, index, type_name, halted.header.term, halted.payload.len, if (index > sum.commit) " (not committed as last flushed)" else "" });
    const stopped = offline.stoppedAt(ctx.allocator, dir, shard, config.snapshots == .on);
    const stop: ?*const silent_loss.Damage = if (stopped) |*d| d else null;
    offline.skippable(dir, shard, &halted) catch |err| return skipRefusal(ctx, err, data_dir, shard, index, &halted, stop);
    // A channel inbound: one message of it or all, the operator's explicit
    // choice (offline, which message halted it isn't known here: the
    // shard's /status said, as halt_message).
    const seq = ctx.getUint("seq") orelse 0;
    const whole = ctx.getBool("whole-entry");
    if (seq != 0 and whole) return outcome.usage(ctx, "--seq and --whole-entry are two different repairs; give one", .{});
    if (halted.header.entry_type == @backingInt(@import("../../storage/ual/entry.zig").EntryType.channel_inbound)) {
        var diag: @import("../../protocol/schema.zig").Diagnostic = .{};
        const p = @import("../../protocol/channel_entries.zig").Inbound.decodeAll(halted.payload, &diag) catch null;
        var n: u64 = 0;
        if (p) |pp| {
            var it = pp.messages.iterator();
            while (it.next() catch null) |_| n += 1;
        }
        const first = if (p) |pp| pp.first_seq else 0;
        const last = if (n == 0) first else first + n - 1;
        const lane: []const u8 = if (p) |pp| (if (@import("../../contract/channels.zig").Lane.from(pp.lane)) |l| @tagName(l) else "unknown") else "unknown";
        ctx.print("a channel inbound from shard {d} on its {s} lane, carrying messages {d}..{d}\n", .{ if (p) |pp| pp.from else 0, lane, first, last });
        if (seq == 0 and !whole) return outcome.usage(ctx, "choose the repair: --seq <n> skips the message the shard halted at (its /status says, as halt_message) and the others apply; --whole-entry skips every message, {d}..{d}", .{ first, last });
        if (seq != 0 and (seq < first or seq > last)) return outcome.usage(ctx, "entry {d} carries messages {d}..{d}; it has no message {d}", .{ index, first, last, seq });
    } else if (seq != 0) return outcome.usage(ctx, "--seq names a message of a channel inbound; entry {d} isn't one, and is skipped whole", .{index});
    if (!ctx.getBool("yes")) {
        ctx.print("Would append a repair at index {d} that skips it: the write never runs, on this build or a later one. Run again with --yes to do it.\n", .{sum.last_index + 1});
        return;
    }
    const at = offline.repairSkip(ctx.allocator, dir, shard, &sum, &halted, seq, ctx.getString("reason") orelse "") catch |err| switch (err) {
        error.IsSkip, error.NotSkippable, error.NamespaceEntry, error.NotHalted => return skipRefusal(ctx, err, data_dir, shard, index, &halted, stop),
        else => return outcome.localRefusal(ctx, "cannot write the repair: {}", .{err}),
    };
    ctx.print("Entry {d} is skipped (repair at index {d}). Start the server: shard {d} comes up past it.\n", .{ index, at, shard });
}

/// `text` with its first letter a capital, to start a sentence.
fn capital(buf: *[silent_loss.REASON_MAX]u8, text: []const u8) []const u8 {
    @memcpy(buf[0..text.len], text);
    if (text.len > 0) buf[0] = std.ascii.toUpper(buf[0]);
    return buf[0..text.len];
}

fn skipRefusal(ctx: *commander.Context, err: anyerror, data_dir: []const u8, shard: u16, index: u64, halted: *const @import("../../storage/ual/entry.zig").Entry, stop: ?*const silent_loss.Damage) commander.Error!void {
    var reason_buf: [silent_loss.REASON_MAX]u8 = undefined;
    return switch (err) {
        error.IsSkip => outcome.localRefusal(ctx, "entry {d} is itself a repair; a skip is never skipped", .{index}),
        error.NotSkippable => outcome.localRefusal(ctx, "entry {d} is a config or a term's no-op, which a shard applies even while halted; it is never skipped", .{index}),
        error.NamespaceEntry => outcome.localRefusal(ctx, "entry {d} creates a namespace, and the writes behind it carry its id: skipped, they would land under an id another namespace may take. It is never skipped; cut the log before it instead (flo server salvage --data-dir <its data dir> --shard {d} --truncate-after {d}), which with --yes drops those writes with it", .{ index, shard, index -| 1 }),
        else => {
            if (stop) |d| if (d.at == index) return outcome.localRefusal(ctx, "shard {d} went offline at entry {d}, it didn't halt there: a repair skips only what no node can apply. {s}. {f}", .{ shard, index, capital(&reason_buf, d.reason()), d.advice(shard, data_dir) });
            return outcome.localRefusal(ctx, "shard {d} is not halted at entry {d} (term {d}): only the entry a shard halted at is skipped{s}", .{ shard, index, halted.header.term, if (stop == null) ". Start the server to see where it halts" else "" });
        },
    };
}

/// What to do about the entry the shard went offline at: nothing is cut
/// without a number.
fn adviseStopped(ctx: *commander.Context, data_dir: []const u8, shard: u16, r: *const offline.Readable, d: *const silent_loss.Damage) commander.Error!void {
    var reason_buf: [silent_loss.REASON_MAX]u8 = undefined;
    ctx.print("offline at:  entry {d}\n", .{d.at});
    if (d.cut) {
        var loss_buf: [400]u8 = undefined;
        ctx.print("\nCut before entry {d}, {s}\n", .{ d.at, offline.lossText(&loss_buf, r, d.at - 1, shard) });
        for (r.skips.items) |sk| if (sk.at >= d.at and sk.skipped < d.at)
            ctx.print("It would also drop the repair at entry {d}, which skips entry {d}: it needs --undo-repairs, and the shard may halt at entry {d} again.\n", .{ sk.at, sk.skipped, sk.skipped });
    }
    return outcome.usage(ctx, "nothing was cut. {s}. {f}{s}", .{ capital(&reason_buf, d.reason()), d.advice(shard, data_dir), if (d.cut) "" else ". To cut the log anyway, give the last entry to keep with --truncate-after" });
}

/// Shard 0 holds the principals, keys and grants. What was taken away after
/// the cut is back once the shard starts, whatever else the cut does, so
/// this is said whether or not the lost entries read. All that read are
/// named: once cut, nothing else says what they were.
fn warnAccess(ctx: *commander.Context, r: *const offline.Readable, after: u64, asides: []const offline.Aside) void {
    ctx.print("access:      shard 0 holds the keys and grants. A key revoked, a principal disabled, or a grant withdrawn or lowered after entry {d} may work again from the moment the shard starts. Before clients can reach the node, look at `flo auth list` and take away again what shouldn't be there. Do it before making a key or principal: a new one may get an id named here\n", .{after});
    for (r.removals.items) |x| if (x.at > after) ctx.print("access:      {f}\n", .{x});
    if (r.removalsUnread(asides)) ctx.print("access:      entries the log no longer holds, or that won't read, can't be named\n", .{});
}

fn runSalvage(ctx: *commander.Context) commander.Error!void {
    const shard_flag = ctx.getChangedUint("shard") orelse return outcome.usage(ctx, "--shard is required: the shard that is offline (its /status says)", .{});
    if (shard_flag > std.math.maxInt(u16)) return outcome.usage(ctx, "--shard {d} is past the last shard", .{shard_flag});
    const shard: u16 = @intCast(shard_flag);
    var config = try offlineConfig(ctx);
    defer config.deinit();
    const data_dir = expandTilde(ctx.allocator, config.data_dir) catch |err|
        return outcome.usage(ctx, "cannot expand data directory path: {}", .{err});
    defer ctx.allocator.free(data_dir);
    // A member's copy is replaced by rejoining: cut here, it could drop the
    // configs that name the others, and then lead alone beside them.
    if (config.cluster.enabled or config.cluster.seeds.len > 0) {
        return outcome.localRefusal(ctx, "the config names a cluster ([cluster] enabled or seeds); a member's damaged shard is recovered by rejoining (move the data directory aside and start with --join), not by salvage", .{});
    }
    var lock: stdx.fs.File = undefined;
    try lockOffline(ctx, data_dir, &lock);
    defer stdx.fs.closeFile(lock);
    // The damage is reported below, once; the readers' own lines repeat it.
    const level = stdx.log.getLevel();
    stdx.log.setLevel(.fatal);
    defer stdx.log.setLevel(level);

    // A single node never writes a config entry, so any one in the group's
    // log, read as far as it reads, means a cluster.
    var group_buf: [std.fs.max_path_bytes]u8 = undefined;
    const group_dir = offline.groupDir(&group_buf, data_dir) catch return outcome.usage(ctx, "data directory path too long", .{});
    var group = offline.readable(ctx.allocator, group_dir) catch |err| {
        return outcome.localRefusal(ctx, "cannot read the cluster group in {s}: {}", .{ data_dir, err });
    };
    defer group.deinit(ctx.allocator);
    if (group.saw_config) {
        return outcome.localRefusal(ctx, "this data directory belonged to a cluster (its log holds a member list); a member's damaged shard is recovered by rejoining (move the data directory aside and start with --join), not by salvage", .{});
    }

    var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dir = offline.shardDir(&dir_buf, data_dir, shard) catch return outcome.usage(ctx, "data directory path too long", .{});
    if (stdx.fs.openDir(dir, .{})) |d| stdx.fs.closeDir(d) else |_| {
        return outcome.localRefusal(ctx, "{s} has no shard {d}", .{ data_dir, shard });
    }
    var r = offline.readable(ctx.allocator, dir) catch |err| return switch (err) {
        error.LogStartsAfterOne => outcome.localRefusal(ctx, "shard {d}'s log doesn't start at entry 1, and salvage only cuts a log that holds its whole history", .{shard}),
        error.OverlappingSegments => outcome.localRefusal(ctx, "two of shard {d}'s segments hold the same entry with no cut pending, so nothing says which is the log", .{shard}),
        error.LogReadBlocked => outcome.localRetryable(ctx, "a segment of shard {d} can't be read right now (a resource failure), which says nothing about damage; nothing was cut. Run salvage again", .{shard}),
        error.LogDiskFailing => outcome.localRetryable(ctx, "a segment of shard {d} can't be read, which says nothing about damage; nothing was cut: the disk may be failing; run again once it reads, or replace the disk", .{shard}),
        else => outcome.localRefusal(ctx, "cannot read shard {d}'s log: {}", .{ shard, err }),
    };
    defer r.deinit(ctx.allocator);
    ctx.print("data dir:    {s}, shard {d}\n", .{ data_dir, shard });
    ctx.print("log:         indices {d}..{d}{s}, reads through {d}\n", .{ r.first_index, r.last_index, if (r.unreadable_headers > 0) " or more" else "", r.through });
    if (r.damage()) |why| ctx.print("damage:      {s}\n", .{why});
    ctx.print("committed:   through {d} (as last flushed)\n", .{r.commit});
    if (r.pending_cut) |j| ctx.print("note:        a cut after {d} is pending\n", .{j});
    // Damage below the entry stops the next start first, and a cut below it
    // is already decided: then that is what there is to say.
    const stop = if (offline.stoppedAt(ctx.allocator, dir, shard, config.snapshots == .on)) |d|
        (if (d.at <= r.through and d.at <= (r.pending_cut orelse d.at)) d else null)
    else
        null;
    const after = ctx.getChangedUint("truncate-after") orelse {
        if (stop) |*d| return adviseStopped(ctx, data_dir, shard, &r, d);
        const most = @min(r.through, r.pending_cut orelse r.through);
        return outcome.usage(ctx, "--truncate-after is required: the last entry to keep. The highest shard {d} can keep is {d}: {f} shows what it would drop; with --yes it does", .{ shard, most, SalvageCommand{ .data_dir = data_dir, .shard = shard, .after = most } });
    };

    const asides: []const offline.Aside = switch (offline.snapshotsToSetAside(ctx.allocator, dir, shard, &r, after) catch |err|
        return if (err == error.SnapshotNotSetAside)
            outcome.localRefusal(ctx, "shard {d}'s snapshots directory could not be synced, so one an earlier salvage set aside may come back; nothing was cut. Run salvage again", .{shard})
        else
            outcome.localRefusal(ctx, "cannot look for shard {d}'s snapshots: {}; nothing was cut", .{ shard, err })) {
        .list => |l| l,
        .refuse => |why| return if (why == .blocked)
            outcome.localRetryable(ctx, "shard {d}: {f}. Nothing was cut", .{ shard, why })
        else
            outcome.localRefusal(ctx, "shard {d}: {f}. Nothing was cut", .{ shard, why }),
    };
    defer ctx.allocator.free(asides);
    const what = offline.checkSalvage(&r, after, asides.len > 0) catch |err| return switch (err) {
        error.NoLog => outcome.localRefusal(ctx, "shard {d} has no log; there is nothing to salvage", .{shard}),
        error.NoLogButSnapshots => outcome.localRefusal(ctx, "shard {d} has no log, and snapshots that say it had one: they keep it offline. {f} shows what it would set aside; with --yes it does, and the shard starts empty", .{ shard, SalvageCommand{ .data_dir = data_dir, .shard = shard, .after = 0 } }),
        error.EndsBelowSnapshots => outcome.localRefusal(ctx, "shard {d}'s log ends at entry {d}, below {d}, and snapshots that don't fit it keep the shard offline. {f} shows what it would set aside; with --yes it does", .{ shard, r.last_index, after, SalvageCommand{ .data_dir = data_dir, .shard = shard, .after = r.last_index } }),
        error.KeepsNothing => outcome.localRefusal(ctx, "--truncate-after 0 keeps nothing; salvage keeps entry 1 at least. With nothing worth keeping, move the data directory aside instead", .{}),
        error.PendingCutLower => outcome.localRefusal(ctx, "a cut after entry {d} is already pending on shard {d}, and it drops more than this would: start and stop the server once to finish it, or cut there or lower. {f} shows what it would drop; with --yes it does", .{ r.pending_cut.?, shard, SalvageCommand{ .data_dir = data_dir, .shard = shard, .after = r.pending_cut.? } }),
        error.PastReadable => if (r.damage() != null)
            outcome.localRefusal(ctx, "entry {d} is past the damage: the highest entry shard {d} can keep is {d}. {f} shows what it would drop; with --yes it does", .{ after, shard, r.through, SalvageCommand{ .data_dir = data_dir, .shard = shard, .after = r.through } })
        else
            outcome.localRefusal(ctx, "shard {d}'s log ends at entry {d}; there is nothing after {d} to drop", .{ shard, r.last_index, after }),
        error.NothingToCut => outcome.localRefusal(ctx, "shard {d}'s log ends at entry {d}; there is nothing after {d} to drop", .{ shard, r.last_index, after }),
    };
    const undone_buf = ctx.allocator.alloc(offline.Readable.SkipAt, r.skips.items.len) catch return outcome.localRefusal(ctx, "out of memory", .{});
    defer ctx.allocator.free(undone_buf);
    const undone = r.undone(after, undone_buf);
    for (undone) |sk| ctx.print("repair:      the cut drops the repair at entry {d}, which skips entry {d}: entry {d} applies again at the next start, or the shard halts on it\n", .{ sk.at, sk.skipped, sk.skipped });
    if (r.skips_unread) ctx.print("repair:      past the damage, a segment that holds a repair won't read: the cut drops it, and the entry it skips may apply again\n", .{});
    if (r.hole) ctx.print("repair:      past the damage, a segment is missing and may have held a repair: an entry it skipped may apply again\n", .{});
    if (r.unreadable_headers > 0) ctx.print("repair:      past the damage, a segment's header won't read and it may hold a repair: an entry it skipped may apply again\n", .{});
    if (r.mayUndo(after) and !ctx.getBool("undo-repairs")) {
        // Where even the highest cut may undo one, keeping more is no way out.
        return outcome.localRefusal(ctx, "the cut would undo a repair, or may (above). {f} shows what it would do anyway; with --yes it does{s}", .{ SalvageCommand{ .data_dir = data_dir, .shard = shard, .after = after, .undo = true }, if (r.mayUndo(r.through)) "" else ". Or keep more with a higher --truncate-after" });
    }
    if (stop) |d| if (after >= d.at) {
        // Its number, taken as given: less the cut it isn't making.
        var kept = d;
        kept.cut = false;
        ctx.print("note:        this keeps entry {d}, which the shard went offline at: {s}. {f}\n", .{ d.at, d.reason(), kept.advice(shard, data_dir) });
    };
    if (shard == 0) warnAccess(ctx, &r, after, asides);
    for (asides) |x| switch (x.why) {
        .past_cut => ctx.print("snapshot:    the one at entry {d} holds the state through it, which the log won't: set aside, not deleted\n", .{x.s}),
        .changed => ctx.print("snapshot:    the one at entry {d} was taken of another entry than the log holds there: set aside, not deleted\n", .{x.s}),
        .repair_undone => ctx.print("snapshot:    the one at entry {d} may hold the effect of a repair the log won't hold: set aside, not deleted\n", .{x.s}),
    };
    var loss_buf: [400]u8 = undefined;
    if (what == .cut) ctx.print("\nWARNING: {s}\n", .{offline.lossText(&loss_buf, &r, after, shard)});
    if (what == .cut) ctx.print("A committed entry is a write its client was told succeeded. Dropped, it is gone from this node for good.\n", .{});
    if (what == .aside_only) ctx.print("\nWARNING: shard {d}'s log ends at entry {d} and reads whole, so nothing is cut. A snapshot above says the log held writes it doesn't hold now. Once the snapshots are set aside the shard starts without those writes, though their clients were told they succeeded.\n", .{ shard, r.last_index });
    if (group.config_unknown) ctx.print("Past the damage, the cluster group's log may hold a member list this can't read. If this node was ever a cluster member, don't salvage it: rejoin it instead.\n", .{});
    if (!ctx.getBool("yes")) {
        if (what == .cut) {
            ctx.print("\nWould cut shard {d}'s log after entry {d}. Run again with --yes to do it.\n", .{ shard, after });
        } else ctx.print("\nWould set {d} of shard {d}'s snapshots aside. Run again with --yes to do it.\n", .{ asides.len, shard });
        return;
    }
    const cleared = offline.salvage(ctx.allocator, dir, shard, &r, after, asides) catch |err| return switch (err) {
        error.SegmentUnreadable => outcome.localRefusal(ctx, "a segment of shard {d} that holds entries at or below {d} won't read, so nothing was cut; run salvage again with a lower --truncate-after", .{ shard, after }),
        error.ReadBlocked => outcome.localRetryable(ctx, "a segment of shard {d} can't be read right now (a resource failure); nothing was cut. Run salvage again", .{shard}),
        error.DiskFailing => outcome.localRetryable(ctx, "a segment of shard {d} can't be read; nothing was cut: the disk may be failing; run again once it reads, or replace the disk", .{shard}),
        error.SnapshotNotSetAside => outcome.localRefusal(ctx, "a snapshot of shard {d} could not be renamed, or the rename put on disk, so nothing was cut; look at the snapshots directory of the shard, then run salvage again", .{shard}),
        error.SalvageIncomplete => outcome.localRefusal(ctx, "shard {d}'s log still holds entries after {d} once cut; leave the data directory as it is and report this", .{ shard, after }),
        else => outcome.localRefusal(ctx, "cannot cut shard {d}'s log: {}. Run salvage again: it finishes a cut this one began", .{ shard, err }),
    };
    if (cleared.crash) |c| ctx.print("Cleared the crash on entry {d}, which the cut dropped.\n", .{c.index});
    if (cleared.halt) |h| ctx.print("Cleared the halt at entry {d}, which the cut dropped.\n", .{h.index});
    if (cleared.offline) |o| ctx.print("Cleared the record that the shard went offline at entry {d}, which the cut dropped.\n", .{o.index});
    if (asides.len > 0) ctx.print("Set {d} snapshot(s) aside, renamed to end in .aside under {s}/snapshots. Delete them once nothing in them is wanted.\n", .{ asides.len, dir });
    ctx.print("\nShard {d}'s log now ends at entry {d}. Start the server: the shard comes up with the entries through it.\n", .{ shard, after });
}

/// The client, metrics and dashboard ports, printed once the HTTP
/// listeners are up and before the shards replay, so a booting node with
/// port 0 can be probed. Clients connect only after the ready line.
fn runWipe(ctx: *commander.Context) commander.Error!void {
    const keep_as = ctx.getChangedString("keep-as") orelse "";
    if (ctx.getChangedString("keep-as") != null) {
        if (keep_as.len == 0) return outcome.usage(ctx, "--keep-as needs a name", .{});
        if (keepAsRefusal(keep_as)) |why| return outcome.usage(ctx, "--keep-as {s}", .{why});
    }
    const data_dir = try wipeDataDir(ctx);
    defer ctx.allocator.free(data_dir);

    // Not lockOffline: its format check refuses exactly the directories a
    // wipe is for.
    const lock_was_there = runtime_mod.lockFileExists(data_dir);
    const lock = runtime_mod.lockExistingDataDir(data_dir) catch |err| return switch (err) {
        error.DataDirMissing => outcome.usage(ctx, "data directory {s} does not exist", .{data_dir}),
        error.DataDirInUse => outcome.localRefusal(ctx, "data directory {s} is in use by a running flo server; stop it first", .{data_dir}),
        else => outcome.localRefusal(ctx, "cannot lock data directory {s}: {}", .{ data_dir, err }),
    };
    defer stdx.fs.closeFile(lock);

    // Opened once: everything below reads and deletes through this handle.
    const io = stdx.io.instance();
    const dir = stdx.fs.openDir(data_dir, .{ .iterate = true }) catch |err|
        return outcome.localRefusal(ctx, "cannot open data directory {s}: {}", .{ data_dir, err });
    defer stdx.fs.closeDir(dir);

    const contents = data_format.scan(ctx.allocator, dir) catch |err|
        return outcome.localRefusal(ctx, "cannot read data directory {s}: {}", .{ data_dir, err });
    if (!contents.flo) {
        if (!lock_was_there) runtime_mod.removeLockFile(data_dir);
        return outcome.localRefusal(ctx, "{s} holds no Flo data (no {s} or {s} Flo wrote, no shard directory); wipe deletes only a Flo data directory's contents", .{ data_dir, data_format.FILENAME, data_format.SYSTEM_FILENAME });
    }

    var list = wipeList(ctx.allocator, dir) catch |err|
        return outcome.localRefusal(ctx, "cannot read data directory {s}: {}", .{ data_dir, err });
    defer list.deinit(ctx.allocator);

    // A file system mounted inside the directory is someone else's data.
    if (try mountedInside(ctx, data_dir, list.names.items)) |name|
        return outcome.localRefusal(ctx, "{s}/{s} is another file system mounted inside the data directory; unmount it first", .{ data_dir, name });

    var kept_buf: [std.fs.max_name_bytes]u8 = undefined;
    const kept = std.fmt.bufPrint(&kept_buf, "{s}{s}", .{ data_format.KEPT_PREFIX, keep_as }) catch
        return outcome.usage(ctx, "--keep-as is too long", .{});
    if (keep_as.len > 0) {
        if (dir.statFile(io, kept, .{ .follow_symlinks = false })) |_| {
            return outcome.localRefusal(ctx, "{s}/{s} already exists; give --keep-as another name", .{ data_dir, kept });
        } else |err| if (err != error.FileNotFound) return outcome.localRefusal(ctx, "cannot check {s}/{s}: {}", .{ data_dir, kept, err });
    }

    if (!ctx.getBool("yes")) {
        const verb = if (keep_as.len > 0) "move" else "delete";
        ctx.print("Would {s} {d} entries from {s}:\n", .{ verb, list.names.items.len, data_dir });
        for (list.names.items) |n| ctx.print("  {s}\n", .{n});
        if (list.strays.items.len > 0) {
            ctx.print("{d} of them Flo never writes, and would go too:\n", .{list.strays.items.len});
            for (list.strays.items) |n| ctx.print("  {s}\n", .{n});
        }
        if (keep_as.len > 0) ctx.print("into {s}/{s}. Run again with --yes to do it.\n", .{ data_dir, kept }) else ctx.print("Everything in them is gone for good. Run again with --yes to do it.\n", .{});
        return;
    }
    if (list.strays.items.len > 0) {
        ctx.printErr("Warning: {d} entries in {s} are not Flo's, and go with the rest:\n", .{ list.strays.items.len, data_dir });
        for (list.strays.items) |n| ctx.printErr("  {s}\n", .{n});
    }

    if (keep_as.len > 0) {
        dir.createDir(io, kept, stdx.fs.OWNER_DIR) catch |err|
            return outcome.localRefusal(ctx, "cannot create {s}/{s}: {}", .{ data_dir, kept, err });
        const into = dir.openDir(io, kept, .{ .follow_symlinks = false }) catch |err|
            return outcome.localRefusal(ctx, "cannot open {s}/{s}: {}", .{ data_dir, kept, err });
        defer stdx.fs.closeDir(into);
        for (list.names.items) |n| {
            dir.rename(n, into, n, io) catch |err|
                return outcome.localRefusal(ctx, "cannot move {s}/{s}: {} (the entries before it were moved; run wipe again to finish)", .{ data_dir, n, err });
        }
        stdx.fs.syncDirHandle(into) catch |err| return outcome.localRefusal(ctx, "cannot sync {s}/{s}: {}", .{ data_dir, kept, err });
    } else {
        for (list.names.items) |n| {
            // Relative to the directory's handle and never following a link:
            // a symlink is unlinked, not what it names.
            dir.deleteTree(io, n) catch |err|
                return outcome.localRefusal(ctx, "cannot delete {s}/{s}: {} (the entries before it were deleted; run wipe again to finish)", .{ data_dir, n, err });
        }
    }
    stdx.fs.syncDirHandle(dir) catch |err| return outcome.localRefusal(ctx, "cannot sync {s}: {}", .{ data_dir, err });
    if (keep_as.len > 0) {
        ctx.print("Moved {d} entries into {s}/{s}. The next start begins with an empty data directory.\n", .{ list.names.items.len, data_dir, kept });
    } else {
        ctx.print("Deleted {d} entries from {s}. The next start begins with an empty data directory.\n", .{ list.names.items.len, data_dir });
    }
}

/// The directory to wipe, named on purpose: `--data-dir`, or a config file
/// that sets `data_dir`. Never a default: the one command that deletes
/// must not delete whatever an unset variable falls back to.
fn wipeDataDir(ctx: *commander.Context) commander.Error![]const u8 {
    const named = ctx.getChangedString("data-dir");
    if (named) |d| if (d.len == 0) return outcome.usage(ctx, "--data-dir is empty; wipe needs the directory it deletes named", .{});
    const config_path = ctx.getChangedString("config") orelse "";
    if (named == null and config_path.len == 0)
        return outcome.usage(ctx, "wipe needs --data-dir, or -c with a config that sets data_dir: it never deletes a default directory", .{});
    var config = try offlineConfig(ctx);
    defer config.deinit();
    if (named == null and !config.data_dir_set)
        return outcome.usage(ctx, "{s} sets no data_dir, and wipe never deletes a default directory; give --data-dir", .{config_path});
    return expandTilde(ctx.allocator, config.data_dir) catch |err|
        outcome.usage(ctx, "cannot expand data directory path: {}", .{err});
}

/// The first of `names` (entries of `data_dir`) on another file system
/// than the directory's own, or null.
fn mountedInside(ctx: *commander.Context, data_dir: []const u8, names: []const []const u8) commander.Error!?[]const u8 {
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const own_path = std.fmt.bufPrintSentinel(&buf, "{s}/.", .{data_dir}, 0) catch return outcome.usage(ctx, "data directory path too long", .{});
    const own = (stdx.fs.lstatMeta(own_path) catch null) orelse return outcome.localRefusal(ctx, "cannot stat {s}", .{data_dir});
    for (names) |n| {
        const path = std.fmt.bufPrintSentinel(&buf, "{s}/{s}", .{ data_dir, n }, 0) catch return outcome.usage(ctx, "data directory path too long", .{});
        const m = (stdx.fs.lstatMeta(path) catch null) orelse continue;
        if (m.dev != own.dev) return n;
    }
    return null;
}

const WipeList = struct {
    /// What goes, in the order it goes.
    names: std.ArrayListUnmanaged([]const u8) = .empty,
    /// Those of them Flo never writes.
    strays: std.ArrayListUnmanaged([]const u8) = .empty,

    fn deinit(self: *WipeList, allocator: Allocator) void {
        for (self.names.items) |n| allocator.free(n);
        self.names.deinit(allocator);
        self.strays.deinit(allocator);
    }
};

/// What a wipe removes: everything but what an empty directory may hold
/// and keep (a mount point's lost+found, dotfiles, and the lock this
/// command holds). FORMAT goes first, then SYSTEM, then the rest, and
/// shard directories last: a wipe cut short leaves shard data without
/// FORMAT, which the server refuses as an older Flo's, naming wipe, and
/// which a second wipe finishes.
fn wipeList(allocator: Allocator, dir: stdx.fs.Dir) !WipeList {
    var list: WipeList = .{};
    errdefer list.deinit(allocator);
    var it = dir.iterate();
    while (try it.next(stdx.io.instance())) |entry| {
        const n = entry.name;
        if (n[0] == '.' or std.mem.eql(u8, n, "lost+found") or std.mem.eql(u8, n, data_format.LOCK_FILENAME)) continue;
        const owned = try allocator.dupe(u8, n);
        list.names.append(allocator, owned) catch |err| {
            allocator.free(owned);
            return err;
        };
        if (data_format.classify(allocator, dir, n, entry.kind) == .other) try list.strays.append(allocator, owned);
    }
    const Order = struct {
        fn rank(n: []const u8) u8 {
            if (std.mem.eql(u8, n, data_format.FILENAME)) return 0;
            if (std.mem.eql(u8, n, data_format.SYSTEM_FILENAME)) return 1;
            if (data_format.isShardDir(n)) return 3;
            return 2;
        }
        fn lessThan(_: void, a: []const u8, b: []const u8) bool {
            const ra = rank(a);
            const rb = rank(b);
            return if (ra != rb) ra < rb else std.mem.lessThan(u8, a, b);
        }
    };
    std.mem.sort([]const u8, list.names.items, {}, Order.lessThan);
    std.mem.sort([]const u8, list.strays.items, {}, Order.lessThan);
    return list;
}

/// Why `name` can't be a kept copy's name: it must be one path component.
fn keepAsRefusal(name: []const u8) ?[]const u8 {
    if (std.mem.eql(u8, name, ".") or std.mem.eql(u8, name, "..")) return "must be a name, not . or ..";
    for (name) |c| switch (c) {
        '/' => return "must be a single name, without '/'",
        0 => return "must not contain NUL",
        else => {},
    };
    return null;
}

fn printListening(raw: *anyopaque, ports: Runtime.Ports) void {
    const ctx: *commander.Context = @ptrCast(@alignCast(raw));
    var metrics_buf: [8]u8 = undefined;
    var dashboard_buf: [8]u8 = undefined;
    ctx.print("Flo server ports: client {d}, metrics {s}, dashboard {s}\n", .{
        ports.client,
        portText(&metrics_buf, ports.metrics),
        portText(&dashboard_buf, ports.dashboard),
    });
}

/// A port, or "none" for a listener the node does not run.
fn portText(buf: *[8]u8, port: ?u16) []const u8 {
    const p = port orelse return "none";
    return std.fmt.bufPrint(buf, "{d}", .{p}) catch unreachable;
}

/// The admin socket of the server `server start` would run with these
/// flags: --data-dir and --config, as for `server stop`. Written to `buf`.
pub fn adminSocketPath(ctx: *commander.Context, buf: []u8) commander.Error![]const u8 {
    var config = try offlineConfig(ctx);
    defer config.deinit();
    const data_dir = expandTilde(ctx.allocator, config.data_dir) catch |err|
        return outcome.usage(ctx, "cannot expand data directory path: {}", .{err});
    defer ctx.allocator.free(data_dir);
    const configured = if (config.admin_socket) |c| expandTilde(ctx.allocator, c) catch |err|
        return outcome.usage(ctx, "cannot expand [admin] socket: {}", .{err}) else null;
    defer if (configured) |c| ctx.allocator.free(c);
    return runtime_mod.adminSocketPath(buf, data_dir, configured) catch outcome.usage(ctx, "the admin socket path is too long", .{});
}

/// The data directory a server's PID file is in, as `server start` would
/// choose it: --data-dir, else the config's data_dir, else the default.
/// Caller frees.
fn pidDataDir(ctx: *commander.Context) commander.Error![]const u8 {
    var config = try offlineConfig(ctx);
    defer config.deinit();
    return expandTilde(ctx.allocator, config.data_dir) catch |err|
        outcome.usage(ctx, "cannot expand data directory path: {}", .{err});
}

fn runStop(ctx: *commander.Context) commander.Error!void {
    const allocator = ctx.allocator;
    const force = ctx.getBool("force");
    const data_dir = try pidDataDir(ctx);
    defer allocator.free(data_dir);

    const pid_file = readPidFile(allocator, data_dir) catch |err| {
        return outcome.localRefusal(ctx, "cannot read PID file: {}", .{err});
    };

    const server_pid = (pid_file orelse
        return outcome.localRefusal(ctx, "no server running (PID file not found in {s})", .{data_dir})).pid;
    if (!isProcessRunning(server_pid)) {
        ctx.print("Server not running (stale PID file, PID {d})\n", .{server_pid});
        removePidFile(data_dir);
        return;
    }

    // Send signal to stop server
    const sig: std.c.SIG = if (force) posix.SIG.KILL else posix.SIG.TERM;
    const sig_name: []const u8 = if (force) "SIGKILL" else "SIGTERM";

    ctx.print("Sending {s} to server (PID {d})...\n", .{ sig_name, server_pid });

    _ = posix.kill(server_pid, sig) catch |err| {
        return outcome.localRefusal(ctx, "cannot send signal: {}", .{err});
    };

    if (!force) {
        // Wait for graceful shutdown (up to 30 seconds)
        ctx.print("Waiting for server to stop...\n", .{});
        var waited: u32 = 0;
        while (waited < 300) : (waited += 1) {
            @import("stdx").time.sleep(100 * std.time.ns_per_ms);
            // A server that stopped removes its PID file. Its process may
            // linger unreaped (a zombie still answers signal 0) until its
            // parent collects it, so the file is what says it stopped.
            const still = readPidFile(allocator, data_dir) catch null;
            if (!isProcessRunning(server_pid) or still == null or still.?.pid != server_pid) {
                ctx.print("Server stopped.\n", .{});
                return;
            }
        }
        return outcome.localRefusal(ctx, "server did not stop within 30 seconds. Use --force to kill immediately.", .{});
    } else {
        ctx.print("Server killed.\n", .{});
    }
}

fn runServerStatus(ctx: *commander.Context) commander.Error!void {
    const allocator = ctx.allocator;
    const data_dir = try pidDataDir(ctx);
    defer allocator.free(data_dir);

    const pid_file = readPidFile(allocator, data_dir) catch |err| {
        return outcome.localRefusal(ctx, "cannot read PID file: {}", .{err});
    };

    // Header
    ctx.print("\n╔══════════════════════════════════════════╗\n", .{});
    ctx.print("║            Flo Server Status             ║\n", .{});
    ctx.print("╚══════════════════════════════════════════╝\n\n", .{});

    if (pid_file) |running| {
        if (isProcessRunning(running.pid)) {
            ctx.print("Server:   RUNNING\n", .{});
            ctx.print("  PID:        {d}\n", .{running.pid});
            if (running.port) |p| ctx.print("  Port:       {d}\n", .{p});
        } else {
            ctx.print("Server:   NOT RUNNING (stale PID file)\n", .{});
            ctx.print("  Last PID:   {d}\n", .{running.pid});
        }
    } else {
        ctx.print("Server:   NOT RUNNING\n", .{});
    }
    printDataDir(ctx, data_dir);
    if (pid_file != null) ctx.print("\nTip: Use 'flo status' for health check, 'flo cluster status' for cluster info\n", .{});
}

/// What the data directory's FORMAT and SYSTEM say: whether this binary
/// can start on it, and the topology it was written with.
fn printDataDir(ctx: *commander.Context, data_dir: []const u8) void {
    ctx.print("Data dir: {s}\n", .{data_dir});
    stdx.fs.access(data_dir, .{}) catch {
        ctx.print("  (does not exist; a start creates it)\n", .{});
        return;
    };
    var why: [data_format.MESSAGE_MAX]u8 = undefined;
    if (data_format.checkReadOnly(ctx.allocator, data_dir, &why)) |refusal| {
        if (refusal) |r| {
            ctx.print("  Format:     refused: {s}\n", .{r.message});
        } else if (stdx.fs.access(formatPath(data_dir, &why) orelse "", .{})) |_| {
            ctx.print("  Format:     {d}\n", .{data_format.CURRENT});
        } else |_| {
            ctx.print("  Format:     none yet (empty; a start writes format {d})\n", .{data_format.CURRENT});
        }
    } else |err| ctx.print("  Format:     cannot read {s}/{s}: {}\n", .{ data_dir, data_format.FILENAME, err });
    const manifest = @import("../../node/manifest.zig").SystemManifest.load(ctx.allocator, data_dir) catch |err| {
        ctx.print("  Shards:     cannot read {s}/{s}: {}\n", .{ data_dir, data_format.SYSTEM_FILENAME, err });
        return;
    };
    if (manifest) |m| {
        ctx.print("  Shards:     {d}\n", .{m.shards});
    } else {
        ctx.print("  Shards:     none yet (no {s})\n", .{data_format.SYSTEM_FILENAME});
    }
}

fn formatPath(data_dir: []const u8, buf: []u8) ?[]const u8 {
    return std.fmt.bufPrint(buf, "{s}/{s}", .{ data_dir, data_format.FILENAME }) catch null;
}

/// The most of a metrics answer read; past it the answer is refused as cut
/// off rather than printed in part.
const MAX_METRICS_ANSWER: usize = 4 * 1024 * 1024;

fn runMetrics(ctx: *commander.Context) commander.Error!void {
    const allocator = ctx.allocator;
    // The global -e and -p name the client port; metrics are served elsewhere.
    if (ctx.flagChanged("endpoint") or ctx.flagChanged("port")) return outcome.usage(ctx, "-e/--endpoint and -p/--port name the client port; server metrics reads --metrics-endpoint", .{});
    const endpoint = ctx.getString("metrics-endpoint") orelse "localhost:9001";
    const format = ctx.getString("format") orelse "text";
    const json = if (std.mem.eql(u8, format, "json")) true else if (std.mem.eql(u8, format, "text")) false else return outcome.usage(ctx, "--format is text or json, not '{s}'", .{format});

    // Parse host:port
    const colon_pos = std.mem.indexOfScalar(u8, endpoint, ':');
    const host = if (colon_pos) |pos| endpoint[0..pos] else endpoint;
    const port_str = if (colon_pos) |pos| endpoint[pos + 1 ..] else "9001";
    const port = std.fmt.parseInt(u16, port_str, 10) catch
        return outcome.usage(ctx, "--metrics-endpoint {s}: '{s}' is not a port", .{ endpoint, port_str });

    // Resolve localhost to 127.0.0.1
    const resolved_host = if (std.mem.eql(u8, host, "localhost")) "127.0.0.1" else host;

    // Make HTTP request to /metrics endpoint
    const address = @import("stdx").net.Address.parseIp4(resolved_host, port) catch {
        return outcome.usage(ctx, "invalid address: {s}", .{resolved_host});
    };

    const stream = @import("stdx").net.tcpConnectToAddress(address) catch |err| {
        ctx.printErr("Error: can't reach the metrics server at {s}:{d}: {}\n", .{ resolved_host, port, err });
        return error.Transport;
    };
    defer stream.close();

    // Send HTTP GET request
    var request_buf: [256]u8 = undefined;
    const request = std.fmt.bufPrint(&request_buf, "GET /metrics HTTP/1.1\r\nHost: {s}\r\nConnection: close\r\n\r\n", .{resolved_host}) catch {
        return outcome.usage(ctx, "host name too long for the request: {s}", .{resolved_host});
    };
    stream.writeAll(request) catch |err| {
        ctx.printErr("Error: sending the request failed: {}\n", .{err});
        return error.Transport;
    };

    // Read the whole answer: the server closes the connection after it.
    var answer: std.ArrayList(u8) = .empty;
    defer answer.deinit(allocator);
    var chunk: [16 * 1024]u8 = undefined;
    while (true) {
        const n = stream.read(&chunk) catch |err| {
            ctx.printErr("Error: reading the answer failed: {}\n", .{err});
            return error.Transport;
        };
        if (n == 0) break;
        if (answer.items.len + n > MAX_METRICS_ANSWER) {
            ctx.printErr("Error: the metrics answer is over {d} MiB; not printing part of it\n", .{MAX_METRICS_ANSWER / (1024 * 1024)});
            return error.Transport;
        }
        try answer.appendSlice(allocator, chunk[0..n]);
    }

    const head_end = std.mem.indexOf(u8, answer.items, "\r\n\r\n") orelse
        return outcome.malformed(ctx, "metrics answer");
    const status_line = answer.items[0 .. std.mem.indexOf(u8, answer.items, "\r\n") orelse head_end];
    if (!std.mem.startsWith(u8, status_line, "HTTP/1.1 200") and !std.mem.startsWith(u8, status_line, "HTTP/1.0 200")) {
        ctx.printErr("Error: the metrics server answered '{s}'\n", .{status_line});
        return error.Refused;
    }
    const body = answer.items[head_end + 4 ..];
    if (json) {
        ctx.print("{{\"metrics\":{f}}}\n", .{output.jsonString(body)});
    } else {
        ctx.print("{s}", .{body});
    }
}

// ==================== Testing ====================

test "create server command" {
    const allocator = std.testing.allocator;

    const cmd = try createServerCommand(allocator);
    defer cmd.deinit();

    try std.testing.expectEqualStrings("server", cmd.name);
    try std.testing.expect(cmd.commands.items.len >= 2);
}

test "salvage: the command it names carries its data directory, quoted where a shell would split it" {
    var buf: [256]u8 = undefined;
    for ([_]struct { SalvageCommand, []const u8 }{
        .{ .{ .data_dir = "/var/lib/flo", .shard = 3, .after = 18233 }, "`flo server salvage --data-dir /var/lib/flo --shard 3 --truncate-after 18233`" },
        .{ .{ .data_dir = "/a b/it's", .shard = 65535, .after = 0, .undo = true }, "`flo server salvage --data-dir '/a b/it'\\''s' --shard 65535 --truncate-after 0 --undo-repairs`" },
    }) |x| try std.testing.expectEqualStrings(x[1], try std.fmt.bufPrint(&buf, "{f}", .{x[0]}));
}
