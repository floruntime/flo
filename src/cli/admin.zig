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

/// The flags a command that may go to the admin socket takes, to name the
/// node whose socket it is.
pub const CONFIG_FLAG_HELP = "The node's config, naming its data directory or [admin] socket";
pub const DATA_DIR_FLAG_HELP = "The node's data directory (overrides the config)";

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

/// Where the command goes. A server named by `--endpoint` or `--port` is
/// asked on its client port. Otherwise a node named by `--config` or
/// `--data-dir` is asked on its admin socket, then a server named by
/// FLO_ENDPOINT or FLO_PORT on its client port, then this user's node at
/// the default data directory on its admin socket when one is there, and
/// last the default endpoint. `buf` holds the socket's path.
pub fn target(ctx: *commander.Context, buf: []u8) commander.Error!Target {
    if (ctx.flagChanged("endpoint") or ctx.flagChanged("port")) return .{ .endpoint = cli_config.getEndpoint(ctx) };
    const named = ctx.flagChanged("config") or ctx.flagChanged("data-dir");
    if (!named and (stdx.io.getenv("FLO_ENDPOINT") != null or stdx.io.getenv("FLO_PORT") != null))
        return .{ .endpoint = cli_config.getEndpoint(ctx) };
    const path = try server_cmd.adminSocketPath(ctx, buf);
    if (named or ownSocketAt(path)) return .{ .socket = try usable(ctx, path) };
    return .{ .endpoint = cli_config.getEndpoint(ctx) };
}

/// A client connected to where `target` says, which the caller deinits.
/// Its endpoint borrows `buf`.
pub fn open(ctx: *commander.Context, buf: []u8) commander.Error!Client {
    return openTarget(ctx, try target(ctx, buf));
}

/// A client connected to `to`, which the caller deinits.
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
    return usable(ctx, try server_cmd.adminSocketPath(ctx, buf));
}

fn usable(ctx: *commander.Context, path: []const u8) commander.Error![]const u8 {
    if (path.len > stdx.net.UNIX_PATH_MAX)
        return outcome.localRefusal(ctx, "the admin socket {s} is {d} bytes, past the {d} a Unix socket path may hold, so the node started without one. Set [admin] socket to a shorter path in its config and restart it", .{ path, path.len, stdx.net.UNIX_PATH_MAX });
    return path;
}

/// Connect `client` to the node's admin socket at `path`, saying why not
/// when it can't.
pub fn connectSocket(ctx: *commander.Context, client: *Client, path: []const u8) commander.Error!void {
    client.connectUnix(path) catch |err| return switch (err) {
        error.ConnectionRefused => outcome.localRefusal(ctx, "no server listens on the admin socket {s}: is a node running on this data directory? One that started without its socket logged why", .{path}),
        error.PermissionDenied => outcome.localRefusal(ctx, "permission denied on the admin socket {s}: run as the user the server runs as", .{path}),
        // Another user's socket could answer as the server would.
        error.NotOurs => outcome.localRefusal(ctx, "{s} isn't a socket you own, so it isn't your server's admin socket: run as the user the server runs as, or check [admin] socket", .{path}),
        else => outcome.localRefusal(ctx, "cannot connect to the admin socket {s}: {s}", .{ path, @errorName(err) }),
    };
}

/// Whether a socket this user owns is at `path`: a node of theirs that
/// nothing on the command line named.
fn ownSocketAt(path: []const u8) bool {
    var z: [std.fs.max_path_bytes]u8 = undefined;
    const path_z = std.fmt.bufPrintSentinel(&z, "{s}", .{path}, 0) catch return false;
    const meta = (stdx.fs.lstatMeta(path_z) catch return false) orelse return false;
    return meta.isSocket() and meta.uid == std.c.geteuid();
}
