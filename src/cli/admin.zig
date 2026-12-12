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
    \\Where it goes: --endpoint/--port ask that server's client port.
    \\Otherwise --config/--data-dir name a node, asked on its admin
    \\socket. Otherwise FLO_ENDPOINT/FLO_PORT name a server's client port.
    \\Otherwise the node a flo.toml in this directory names, or with none
    \\this user's node at ~/.flo/data, asked on its admin socket when a
    \\socket of this user's is there; else 127.0.0.1:9000. A socket a
    \\killed node left behind is an error, "no server listens on the
    \\admin socket", never a fall back to a client port.
    \\
    \\A client port refuses these commands: only the node's own admin
    \\socket serves them. So --endpoint/--port, FLO_ENDPOINT and FLO_PORT
    \\get that refusal; run the command on the node's host instead, as the
    \\user its server runs as, with --data-dir or --config.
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
    if (ctx.flagChanged("endpoint") or ctx.flagChanged("port")) return .{ .endpoint = cli_config.getEndpoint(ctx) };
    const named = ctx.flagChanged("config") or ctx.flagChanged("data-dir");
    if (!named and (stdx.io.getenv("FLO_ENDPOINT") != null or stdx.io.getenv("FLO_PORT") != null))
        return .{ .endpoint = cli_config.getEndpoint(ctx) };
    const path = try server_cmd.adminSocketPath(ctx, buf);
    if (named or ownSocketAt(path, std.c.geteuid())) return .{ .socket = try usable(ctx, path) };
    return .{ .endpoint = cli_config.getEndpoint(ctx) };
}

/// Says why the server refused `resp`, as `outcome.check` does. A client
/// port's refusal of these commands also says which server was asked and
/// what chose it, and where to run the command instead.
pub fn check(ctx: *commander.Context, resp: Response) commander.Error!void {
    if (resp.status == .ok) return;
    const err = outcome.refused(ctx, resp);
    if (resp.reason() == .admin_only) {
        const by = if (ctx.flagChanged("endpoint") or ctx.flagChanged("port"))
            "--endpoint/--port"
        else if (stdx.io.getenv("FLO_ENDPOINT") != null)
            "FLO_ENDPOINT"
        else if (stdx.io.getenv("FLO_PORT") != null)
            "FLO_PORT"
        else
            "the default endpoint";
        ctx.printErr("Asked the client port at {s}, named by {s}. Run it on the node's host, as the user its server runs as, with --data-dir <its data dir> or --config <its flo.toml>.\n", .{ cli_config.getEndpoint(ctx), by });
    }
    return err;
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
