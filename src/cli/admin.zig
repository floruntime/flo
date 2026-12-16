//! How a command the node's admin socket serves reaches the node: the
//! namespace catalog and the cluster's own state, which administer or
//! describe the node rather than a tenant's data.

const std = @import("std");
const stdx = @import("stdx");
const commander = @import("commander/mod.zig");
const outcome = @import("outcome.zig");
const cli_config = @import("config.zig");
const server_cmd = @import("commands/server.zig");
const Client = @import("client/mod.zig").Client;
const Response = @import("client/base.zig").Response;

/// The flags a command that may go to the admin socket takes, to name the
/// node whose socket it is.
pub const CONFIG_FLAG_HELP = "The node's config, naming its data directory or [admin] socket";
pub const DATA_DIR_FLAG_HELP = "The node's data directory (overrides the config)";

/// Where these commands go, for their help.
pub const WHERE_HELP =
    \\
    \\
    \\Only a node's own admin socket serves these commands. Where it goes:
    \\--config/--data-dir name a node, asked on its admin socket.
    \\Otherwise the node a flo.toml in this directory names, or with none
    \\this user's node at ~/.flo/data, asked on its admin socket when a
    \\socket of this user's is there; else 127.0.0.1:9000, whose client
    \\port refuses them. A socket a killed node left behind is an error,
    \\"no server listens on the admin socket", never a fall back to a
    \\client port.
    \\
    \\--endpoint/--port, and FLO_ENDPOINT/FLO_PORT when no
    \\--config/--data-dir is given, name a server's client port: the
    \\command is refused here and nothing is sent. --config/--data-dir
    \\outrank FLO_ENDPOINT/FLO_PORT. Run it on the node's host instead,
    \\as the user its server runs as, with --data-dir or --config.
;

pub const Target = union(enum) {
    /// A server's client port.
    endpoint: []const u8,
    /// A node's admin socket.
    socket: []const u8,

    pub fn address(self: Target) []const u8 {
        return switch (self) {
            .endpoint, .socket => |a| a,
        };
    }
};

/// Where the command goes, as `WHERE_HELP` says. A node found by
/// `./flo.toml` or the default data directory is asked only when a socket
/// this user owns is at its path; a node named outright is asked whatever
/// is there, so a stopped one is an error rather than another server's
/// answer. `buf` holds the socket's path.
pub fn target(ctx: *commander.Context, buf: []u8) commander.Error!Target {
    try refuseNamedEndpoint(ctx);
    const named = ctx.flagChanged("config") or ctx.flagChanged("data-dir");
    const path = try server_cmd.adminSocketPath(ctx, buf);
    if (named or ownSocketAt(path, std.c.geteuid())) return .{ .socket = try usable(ctx, path) };
    return .{ .endpoint = cli_config.getEndpoint(ctx) };
}

/// What names a client endpoint for this command: the flags, or the
/// environment when no node is named. Null when nothing does.
fn endpointNamer(ctx: *commander.Context) ?[]const u8 {
    if (ctx.flagChanged("endpoint") or ctx.flagChanged("port")) return "--endpoint/--port";
    if (ctx.flagChanged("config") or ctx.flagChanged("data-dir")) return null;
    if (stdx.io.getenv("FLO_ENDPOINT")) |v| return if (v.len == 0) "FLO_ENDPOINT (set and empty)" else "FLO_ENDPOINT";
    if (stdx.io.getenv("FLO_PORT")) |v| return if (v.len == 0) "FLO_PORT (set and empty)" else "FLO_PORT";
    return null;
}

/// The one rule every command here keeps, checked where each finds its
/// node (`target`, `socketPath`): a client endpoint named for it is refused
/// before anything is sent. A client port would refuse it anyway, and one
/// the environment names must never fall through to this user's own node.
fn refuseNamedEndpoint(ctx: *commander.Context) commander.Error!void {
    const by = endpointNamer(ctx) orelse return;
    const endpoint = cli_config.getEndpoint(ctx);
    return outcome.localRefusal(ctx, "only a node's admin socket serves this command, and {s}, named by {s}, is a server's client port; nothing was sent. " ++ RUN_ON_NODE, .{ if (endpoint.len == 0) "an empty endpoint" else endpoint, by });
}

const RUN_ON_NODE = "Run it on the node's host, as the user its server runs as, with --data-dir <its data dir> or --config <its flo.toml>.";

/// Says why the server refused `resp`, as `outcome.check` does. The default
/// endpoint's refusal of these commands also says it was asked, and where to
/// run the command instead.
pub fn check(ctx: *commander.Context, resp: Response) commander.Error!void {
    if (resp.status == .ok) return;
    const err = outcome.refused(ctx, resp);
    if (resp.reason() == .admin_only)
        ctx.printErr("Asked the client port at {s}, the default endpoint: no admin socket of this user's was found. " ++ RUN_ON_NODE ++ "\n", .{cli_config.getEndpoint(ctx)});
    return err;
}

/// A client connected to where `target` says, which the caller deinits.
/// Its endpoint borrows `buf`.
pub fn open(ctx: *commander.Context, buf: []u8) commander.Error!Client {
    return openTarget(ctx, try target(ctx, buf));
}

/// A client connected to `to`, which the caller deinits. `to` comes only
/// from `target`, which has refused a client endpoint named for these
/// commands; never build one elsewhere.
pub fn openTarget(ctx: *commander.Context, to: Target) commander.Error!Client {
    var client = Client.init(ctx.allocator, to.address());
    errdefer client.deinit();
    switch (to) {
        .endpoint => |endpoint| client.connect() catch |err| return outcome.connectFailed(ctx, err, endpoint),
        .socket => |path| try connectSocket(ctx, &client, path),
    }
    return client;
}

/// The admin socket's path from --config/--data-dir, refused when it is
/// past what a Unix socket path holds: the node started without it then.
pub fn socketPath(ctx: *commander.Context, buf: []u8) commander.Error![]const u8 {
    try refuseNamedEndpoint(ctx);
    return usable(ctx, try server_cmd.adminSocketPath(ctx, buf));
}

fn usable(ctx: *commander.Context, path: []const u8) commander.Error![]const u8 {
    if (path.len > stdx.net.UNIX_PATH_MAX)
        return outcome.localRefusal(ctx, "the admin socket {s} is {d} bytes, past the {d} a Unix socket path may hold, so the node started without one. Set [admin] socket to a shorter path in its config and restart it", .{ path, path.len, stdx.net.UNIX_PATH_MAX });
    return path;
}

/// The flags naming the node a command here goes to.
pub fn flags(b: *commander.Builder) *commander.Builder {
    return b.stringFlag("config", 'c', "", CONFIG_FLAG_HELP).stringFlag("data-dir", 'd', "", DATA_DIR_FLAG_HELP);
}

/// `socketPath`, for an op about the node and no namespace: one named with
/// -n is refused rather than left unread.
pub fn onlySocketPath(ctx: *commander.Context, buf: []u8) commander.Error![]const u8 {
    if (ctx.flagChanged("namespace")) return outcome.usage(ctx, "-n/--namespace isn't read here: this command is about the node, not a namespace", .{});
    return socketPath(ctx, buf);
}

/// A client on the admin socket, which the caller deinits, for an op no
/// other port serves. Its endpoint borrows `buf`.
pub fn openSocket(ctx: *commander.Context, buf: []u8) commander.Error!Client {
    const path = try onlySocketPath(ctx, buf);
    var client = Client.init(ctx.allocator, path);
    errdefer client.deinit();
    try connectSocket(ctx, &client, path);
    return client;
}

/// Connect `client` to the node's admin socket at `path`, saying why not
/// when it can't. `path` comes only from `target` or `socketPath`, which
/// have refused a client endpoint named for these commands.
pub fn connectSocket(ctx: *commander.Context, client: *Client, path: []const u8) commander.Error!void {
    client.connectUnix(path) catch |err| return switch (err) {
        error.ConnectionRefused => outcome.localRefusal(ctx, "no server listens on the admin socket {s}: is a node running on this data directory? One that started without its socket logged why", .{path}),
        error.PermissionDenied => outcome.localRefusal(ctx, "permission denied on the admin socket {s}: run as the user the server runs as", .{path}),
        // Another user's socket could answer as the server would.
        error.NotOurs => outcome.localRefusal(ctx, "{s} isn't a socket you own, so it isn't your server's admin socket: run as the user the server runs as, or check [admin] socket", .{path}),
        else => outcome.localRefusal(ctx, "cannot connect to the admin socket {s}: {s}", .{ path, @errorName(err) }),
    };
}

/// Whether a socket the user `euid` owns is at `path`: a node of theirs
/// that nothing on the command line named.
fn ownSocketAt(path: []const u8, euid: std.c.uid_t) bool {
    var z: [std.fs.max_path_bytes]u8 = undefined;
    const path_z = std.fmt.bufPrintSentinel(&z, "{s}", .{path}, 0) catch return false;
    const meta = (stdx.fs.lstatMeta(path_z) catch return false) orelse return false;
    return meta.isSocket() and meta.uid == euid;
}

test "admin: a socket at the default path is this user's node only if this user owns it" {
    var z: [64]u8 = undefined;
    const path = try std.fmt.bufPrintSentinel(&z, "/tmp/flo-admin-own-{d}.sock", .{std.c.getpid()}, 0);
    const l = try stdx.net.unixListen(path);
    defer {
        _ = std.c.close(l.fd);
        stdx.net.unixUnlink(path, l.file);
    }
    const me = std.c.geteuid();
    try std.testing.expect(ownSocketAt(path, me));
    try std.testing.expect(!ownSocketAt(path, me +% 1));
    // Nothing there, or something that isn't a socket.
    try std.testing.expect(!ownSocketAt("/tmp/flo-admin-none-at-all.sock", me));
    var pz: [64]u8 = undefined;
    const plain = try std.fmt.bufPrint(&pz, "/tmp/flo-admin-plain-{d}", .{std.c.getpid()});
    stdx.fs.closeFile(try stdx.fs.createFile(plain, .{}));
    defer stdx.fs.deleteFileAbsolute(plain) catch {};
    try std.testing.expect(!ownSocketAt(plain, me));
}
