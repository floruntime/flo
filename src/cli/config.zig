//! Where a CLI command connects and which namespace it acts in.

const std = @import("std");
const commander = @import("commander/mod.zig");

/// Default endpoint for CLI commands.
/// Precedence: FLO_ENDPOINT env → "127.0.0.1:9000"
pub fn getDefaultEndpoint() []const u8 {
    return @import("stdx").io.getenv("FLO_ENDPOINT") orelse "127.0.0.1:9000";
}

/// The namespace a command uses when -n isn't given: FLO_NAMESPACE, else
/// "default". An empty FLO_NAMESPACE counts as unset.
pub fn getDefaultNamespace() []const u8 {
    const env = @import("stdx").io.getenv("FLO_NAMESPACE") orelse return "default";
    return if (env.len > 0) env else "default";
}

/// Static buffer for --port constructed endpoint (CLI is single-threaded).
var port_endpoint_buf: [21]u8 = undefined; // "127.0.0.1:" (10) + max u16 digits (5) + margin

/// Get endpoint from command flags, falling back to env/default.
/// Precedence: --endpoint > --port > FLO_ENDPOINT > FLO_PORT > "127.0.0.1:9000"
pub fn getEndpoint(ctx: *commander.Context) []const u8 {
    // --endpoint flag takes highest precedence
    if (ctx.getString("endpoint")) |ep| {
        if (ep.len > 0) return ep;
    }
    // --port flag: construct 127.0.0.1:{port}
    if (ctx.getChangedUint("port")) |port_val| {
        if (port_val > 0 and port_val <= 65535) {
            return std.fmt.bufPrint(&port_endpoint_buf, "127.0.0.1:{d}", .{port_val}) catch
                return getDefaultEndpoint();
        }
    }
    // FLO_ENDPOINT env
    if (@import("stdx").io.getenv("FLO_ENDPOINT")) |ep| return ep;
    // FLO_PORT env
    if (@import("stdx").io.getenv("FLO_PORT")) |port_str| {
        if (std.fmt.parseInt(u16, port_str, 10)) |_| {
            return std.fmt.bufPrint(&port_endpoint_buf, "127.0.0.1:{s}", .{port_str}) catch
                return "127.0.0.1:9000";
        } else |_| {}
    }
    return "127.0.0.1:9000";
}

/// The namespace a command acts in. Every command resolves it here: -n /
/// --namespace when given, even as "default"; else FLO_NAMESPACE; else
/// "default".
pub fn getNamespace(ctx: *commander.Context) []const u8 {
    if (ctx.flagChanged("namespace")) {
        if (ctx.getString("namespace")) |ns| return ns;
    }
    return getDefaultNamespace();
}

test "config: -n wins whenever given, FLO_NAMESPACE fills in, then default" {
    const outcome = @import("outcome.zig");
    const allocator = std.testing.allocator;
    const libc = struct {
        extern "c" fn setenv(name: [*:0]const u8, value: [*:0]const u8, overwrite: c_int) c_int;
        extern "c" fn unsetenv(name: [*:0]const u8) c_int;
    };
    const Probe = struct {
        var seen: [64]u8 = undefined;
        var seen_len: usize = 0;
        fn run(ctx_ptr: *anyopaque) commander.Error!void {
            const ctx: *commander.Context = @ptrCast(@alignCast(ctx_ptr));
            const ns = getNamespace(ctx);
            @memcpy(seen[0..ns.len], ns);
            seen_len = ns.len;
        }
        fn got() []const u8 {
            return seen[0..seen_len];
        }
    };
    const root = try outcome.testRoot(allocator, try commander.newBuilder(allocator).name("probe").action(Probe.run).build());
    defer root.deinit();

    // Put back whatever the process had, on every exit: later tests must
    // not inherit this one's value.
    var before_buf: [256:0]u8 = undefined;
    const before: ?[:0]const u8 = if (@import("stdx").io.getenv("FLO_NAMESPACE")) |v| (std.fmt.bufPrintSentinel(&before_buf, "{s}", .{v}, 0) catch null) else null;
    defer _ = if (before) |v| libc.setenv("FLO_NAMESPACE", v.ptr, 1) else libc.unsetenv("FLO_NAMESPACE");
    _ = libc.unsetenv("FLO_NAMESPACE");
    try root.executeSlice(&.{ "flo", "probe" });
    try std.testing.expectEqualStrings("default", Probe.got());

    try std.testing.expectEqual(@as(c_int, 0), libc.setenv("FLO_NAMESPACE", "staging", 1));
    try root.executeSlice(&.{ "flo", "probe" });
    try std.testing.expectEqualStrings("staging", Probe.got());
    try root.executeSlice(&.{ "flo", "probe", "-n", "prod" });
    try std.testing.expectEqualStrings("prod", Probe.got());
    // Asking for "default" by name is asking, not leaving it out.
    try root.executeSlice(&.{ "flo", "probe", "-n", "default" });
    try std.testing.expectEqualStrings("default", Probe.got());

    try std.testing.expectEqual(@as(c_int, 0), libc.setenv("FLO_NAMESPACE", "", 1));
    try root.executeSlice(&.{ "flo", "probe" });
    try std.testing.expectEqualStrings("default", Probe.got());
}
