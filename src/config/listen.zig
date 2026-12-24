//! Where a node's listeners may bind: one rule for the client port, the
//! metrics listener and the dashboard. The start command and each listener
//! ask it, so they can't disagree on what parses or what counts as loopback.

const std = @import("std");
const stdx = @import("stdx");

pub const BindRule = union(enum) {
    ok: [4]u8,
    /// Not an IPv4 literal or "localhost".
    invalid,
    /// Off loopback without the operator's word that only trusted hosts
    /// reach this node (`[server] plaintext_clients = "trusted-network"`):
    /// none of the listeners encrypts or asks who is calling.
    untrusted,
};

/// Judged on the address that is bound, not on how it is written.
pub fn bindRule(bind: []const u8, trusted_network: bool) BindRule {
    const ip = stdx.net.parseIp4Bind(bind) catch return .invalid;
    if (!stdx.net.isLoopback(ip) and !trusted_network) return .untrusted;
    return .{ .ok = ip };
}

pub fn isLoopback(bind: []const u8) bool {
    return switch (bindRule(bind, false)) {
        .ok => true,
        .invalid, .untrusted => false,
    };
}

test "listen: the config the image ships binds every interface and doesn't say who can reach it" {
    const a = std.testing.allocator;
    const path = "examples/docker-compose/flo.toml";
    var config = try @import("server.zig").load(a, path);
    defer config.deinit();
    try std.testing.expect(!config.trusted_network);
    try std.testing.expectEqual(BindRule.untrusted, bindRule(config.bind, config.trusted_network));

    // Nor may the image say it another way.
    const dockerfile = try stdx.fs.readFileAlloc(a, "Dockerfile", 1 << 20);
    defer a.free(dockerfile);
    try std.testing.expect(std.mem.indexOf(u8, dockerfile, "COPY " ++ path ++ " /etc/flo/flo.toml") != null);
    var lines = std.mem.splitScalar(u8, dockerfile, '\n');
    while (lines.next()) |line| {
        if (std.mem.startsWith(u8, std.mem.trimStart(u8, line, " "), "#")) continue;
        try std.testing.expect(std.mem.indexOf(u8, line, "PLAINTEXT_CLIENTS") == null);
    }
}

test "listen: the bind rule parses once and lets off-loopback through only on the declaration" {
    try std.testing.expectEqual(BindRule{ .ok = .{ 127, 0, 0, 1 } }, bindRule("127.0.0.1", false));
    try std.testing.expectEqual(BindRule{ .ok = .{ 127, 0, 0, 1 } }, bindRule("localhost", false));
    try std.testing.expectEqual(BindRule{ .ok = .{ 127, 1, 2, 3 } }, bindRule("127.1.2.3", false));
    // A private address is another host's to reach, like a public one.
    for ([_][]const u8{ "0.0.0.0", "10.0.1.5", "192.168.1.4", "203.0.113.9" }) |b| {
        try std.testing.expectEqual(BindRule.untrusted, bindRule(b, false));
        try std.testing.expect(!isLoopback(b));
    }
    try std.testing.expectEqual(BindRule{ .ok = .{ 0, 0, 0, 0 } }, bindRule("0.0.0.0", true));
    // Unparseable stays unparseable whatever the declaration says.
    for ([_][]const u8{ "::1", "::", "lo0", "", "127.0.0", "127.0.0.1.1", "256.0.0.1" }) |b| {
        try std.testing.expectEqual(BindRule.invalid, bindRule(b, false));
        try std.testing.expectEqual(BindRule.invalid, bindRule(b, true));
        try std.testing.expect(!isLoopback(b));
    }
}
