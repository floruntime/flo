//! The key the CLI presents, and where it may be sent. In order:
//! `FLO_API_KEY`; the first admin's key set for a server in this same
//! environment, to a loopback address alone; the one `flo auth login` saved
//! for the address.
//!
//! The client port isn't encrypted, so no key goes to an address off
//! loopback unless the user declares that network trusted. The rule reads
//! the address connected to, never the name typed: a name can point
//! anywhere.

const std = @import("std");
const stdx = @import("stdx");
const key_text = @import("../access/key_text.zig");
const seed = @import("../access/seed.zig");
const isTrustedNetwork = @import("../config/server.zig").isTrustedNetwork;

const Address = stdx.net.Address;
const Held = key_text.Held;

pub const KEY_VAR = "FLO_API_KEY";
pub const TRUST_VAR = "FLO_PLAINTEXT_CLIENTS";
pub const PATH = "~/.flo/credentials";

pub const Error = error{
    /// There is a key for this address, which isn't loopback nor declared
    /// on a trusted network.
    KeyOffLoopback,
    /// `FLO_API_KEY` holds something else than a key.
    KeyMalformed,
    /// The saved keys can't be read, or not safely: `unusable` says why.
    CredentialsUnusable,
};

/// Why the saved keys weren't read, after `error.CredentialsUnusable`.
pub var unusable: []const u8 = "";

/// The key `flo auth login` is trying, before it is saved.
pub var trying: ?*const Held = null;

/// The key for `address` into `out`, which stays unset when there is none.
pub fn forAddress(address: Address, out: *Held) Error!void {
    return find(address, true, out);
}

/// `forAddress` without the saved keys, for an address nobody said is the
/// server a key was saved for: another port of one IP address may be another
/// server's.
pub fn unsaved(address: Address, out: *Held) Error!void {
    return find(address, false, out);
}

fn find(address: Address, saved_too: bool, out: *Held) Error!void {
    var env: Held = .{};
    defer env.wipe();
    var from: Sources = .{ .trying = trying, .admin = &seed.held, .trusted = trusted() };
    if (stdx.io.getenv(KEY_VAR)) |v| {
        const text = key_text.trimmed(v);
        if (text.len > 0) {
            if (key_text.parse(text) == null) return error.KeyMalformed;
            env = .{ .text = text[0..key_text.LEN].*, .set = true };
            from.env = &env;
        }
    }
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    if (saved_too) from.path = credentialsPath(&path_buf);
    return choose(address, from, out);
}

fn trusted() bool {
    return isTrustedNetwork(stdx.io.getenv(TRUST_VAR) orelse "");
}

const Sources = struct {
    trying: ?*const Held = null,
    env: ?*const Held = null,
    admin: *const Held,
    path: ?[]const u8 = null,
    trusted: bool,
};

fn choose(address: Address, from: Sources, out: *Held) Error!void {
    errdefer out.wipe();
    const local = isLoopback(address);
    if (from.trying orelse from.env) |k| {
        out.* = k.*;
    } else if (local and from.admin.set) {
        out.* = from.admin.*;
    } else if (from.path) |path| {
        try saved(path, address, out);
    }
    if (out.set and !local and !from.trusted) return error.KeyOffLoopback;
}

pub fn isLoopback(address: Address) bool {
    return switch (address.inner) {
        .ip4 => |a| stdx.net.isLoopback(a.bytes),
        .ip6 => |a| if (mapped(a.bytes)) |v4| stdx.net.isLoopback(v4) else std.mem.readInt(u128, &a.bytes, .big) == 1,
    };
}

/// The IPv4 address an IPv6 one stands for (`::ffff:a.b.c.d`), if any.
fn mapped(ip6: [16]u8) ?[4]u8 {
    return if (std.mem.readInt(u96, ip6[0..12], .big) == 0xffff) ip6[12..16].* else null;
}

/// Whether two addresses are of one IP address, whatever their ports.
pub fn sameIp(a: Address, b: Address) bool {
    return std.mem.eql(u8, &ip16(a), &ip16(b));
}

fn ip16(address: Address) [16]u8 {
    return switch (address.inner) {
        .ip4 => |a| (@as([10]u8, @splat(0)) ++ [_]u8{ 0xff, 0xff } ++ a.bytes),
        .ip6 => |a| a.bytes,
    };
}

const ADDRESS_MAX = 40;

/// The address and port a key is saved under: one spelling each, so the key
/// saved for a name is found by its address and never follows the name to
/// another server.
fn addressText(buf: *[ADDRESS_MAX]u8, address: Address) []const u8 {
    const v4, const port = switch (address.inner) {
        .ip4 => |a| .{ a.bytes, a.port },
        .ip6 => |a| .{ mapped(a.bytes) orelse return std.fmt.bufPrint(buf, "{x}:{d}", .{ &a.bytes, a.port }) catch unreachable, a.port },
    };
    return std.fmt.bufPrint(buf, "{d}.{d}.{d}.{d}:{d}", .{ v4[0], v4[1], v4[2], v4[3], port }) catch unreachable;
}

/// `PATH` for this user, or null with no home directory.
pub fn credentialsPath(buf: []u8) ?[]const u8 {
    const home = stdx.io.getenv("HOME") orelse return null;
    if (home.len == 0) return null;
    return std.fmt.bufPrint(buf, "{s}" ++ PATH[1..], .{home}) catch null;
}

/// Room for several hundred servers' keys.
const FILE_MAX = 64 * 1024;

/// The file's text, each line `<address:port> <key>`; "" with no file.
fn readSaved(path: []const u8, buf: *[FILE_MAX]u8) Error![]const u8 {
    const got = stdx.fs.readOwner(path, buf) catch {
        unusable = "can't be read";
        return error.CredentialsUnusable;
    };
    switch (got) {
        .absent => return "",
        .unsafe => |why| {
            unusable = why;
            return error.CredentialsUnusable;
        },
        .bytes => |b| {
            if (b.len < buf.len) return b;
            unusable = "is too long";
            return error.CredentialsUnusable;
        },
    }
}

fn saved(path: []const u8, address: Address, out: *Held) Error!void {
    var buf: [FILE_MAX]u8 = undefined;
    defer std.crypto.secureZero(u8, &buf);
    var ab: [ADDRESS_MAX]u8 = undefined;
    const want = addressText(&ab, address);
    var lines = std.mem.tokenizeScalar(u8, try readSaved(path, &buf), '\n');
    while (lines.next()) |line| {
        const space = std.mem.findScalar(u8, line, ' ') orelse continue;
        if (!std.mem.eql(u8, line[0..space], want)) continue;
        const text = key_text.trimmed(line[space..]);
        if (key_text.parse(text) == null) {
            unusable = "holds something else than a key for this server";
            return error.CredentialsUnusable;
        }
        out.* = .{ .text = text[0..key_text.LEN].*, .set = true };
        return;
    }
}

/// Saves `key` in the file at `path` as the one for `address`, in place of
/// any there. The file is whole at every moment, and its owner's alone.
pub fn save(path: []const u8, address: Address, key: *const Held) !void {
    var buf: [FILE_MAX]u8 = undefined;
    defer std.crypto.secureZero(u8, &buf);
    var ab: [ADDRESS_MAX]u8 = undefined;
    const at = addressText(&ab, address);
    var next: [FILE_MAX]u8 = undefined;
    defer std.crypto.secureZero(u8, &next);
    var w: std.Io.Writer = .fixed(&next);
    var lines = std.mem.tokenizeScalar(u8, try readSaved(path, &buf), '\n');
    while (lines.next()) |line| {
        if (line.len > at.len and line[at.len] == ' ' and std.mem.startsWith(u8, line, at)) continue;
        w.print("{s}\n", .{line}) catch return error.TooManyKeys;
    }
    w.print("{s} {s}\n", .{ at, &key.text }) catch return error.TooManyKeys;
    // One that fills the file is one the next read refuses.
    if (w.end == FILE_MAX) return error.TooManyKeys;

    if (std.fs.path.dirname(path)) |dir| try stdx.fs.makePath(dir);
    var tb: [std.fs.max_path_bytes]u8 = undefined;
    const tmp = std.fmt.bufPrint(&tb, "{s}.{d}", .{ path, std.c.getpid() }) catch return error.NameTooLong;
    stdx.fs.deleteFile(tmp) catch |err| if (err != error.FileNotFound) return err;
    const file = try stdx.fs.createFile(tmp, .{ .exclusive = true });
    errdefer stdx.fs.deleteFile(tmp) catch {};
    {
        defer stdx.fs.closeFile(file);
        try stdx.fs.writeAll(file, w.buffered());
        try stdx.fs.sync(file);
    }
    try stdx.fs.renameDurable(tmp, path);
}

const testing = std.testing;

fn testKey() !Held {
    var h: Held = .{ .set = true };
    try key_text.generate(&h.text);
    return h;
}

fn testPath(buf: []u8, tmp: *const std.testing.TmpDir) ![]const u8 {
    return std.fmt.bufPrint(buf, ".zig-cache/tmp/{s}/flo/credentials", .{tmp.sub_path});
}

const LOCAL: Address = .initIp4(.{ 127, 0, 0, 1 }, 9000);
const REMOTE: Address = .initIp4(.{ 10, 0, 0, 7 }, 9000);

test "client key: no key goes off loopback unless the network is declared trusted, wherever the key is from" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const path = try testPath(&pb, &tmp);
    const k = try testKey();
    const none: Held = .{};
    try save(path, REMOTE, &k);
    for ([_]Sources{
        .{ .env = &k, .admin = &none, .trusted = false },
        .{ .trying = &k, .admin = &none, .trusted = false },
        .{ .path = path, .admin = &none, .trusted = false },
    }) |s| {
        var out: Held = .{};
        try testing.expectError(error.KeyOffLoopback, choose(REMOTE, s, &out));
        // Refused, it is nowhere it could be sent from.
        try testing.expect(!out.set and std.mem.allEqual(u8, &out.text, 0));
        var t = s;
        t.trusted = true;
        try choose(REMOTE, t, &out);
        try testing.expectEqualStrings(&k.text, &out.text);
    }
    // The first admin's key never leaves the host, whatever is declared, and
    // with no key to send an address off loopback is no error.
    var out: Held = .{};
    try choose(REMOTE, .{ .admin = &k, .trusted = true }, &out);
    try testing.expect(!out.set);
    try choose(REMOTE, .{ .admin = &none, .trusted = false }, &out);
    try testing.expect(!out.set);
}

test "client key: the environment's comes before the first admin's, and that before a saved one" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const path = try testPath(&pb, &tmp);
    const env = try testKey();
    const admin = try testKey();
    const file = try testKey();
    const none: Held = .{};
    try save(path, LOCAL, &file);
    var out: Held = .{};
    try choose(LOCAL, .{ .env = &env, .admin = &admin, .path = path, .trusted = false }, &out);
    try testing.expectEqualStrings(&env.text, &out.text);
    try choose(LOCAL, .{ .admin = &admin, .path = path, .trusted = false }, &out);
    try testing.expectEqualStrings(&admin.text, &out.text);
    try choose(LOCAL, .{ .admin = &none, .path = path, .trusted = false }, &out);
    try testing.expectEqualStrings(&file.text, &out.text);
}

test "client key: every way to write a loopback address is one, and no other is" {
    for ([_][]const u8{ "127.0.0.1", "127.9.9.9", "::1", "::ffff:127.0.0.1" }) |t| try testing.expect(isLoopback(try Address.parseIp(t, 1)));
    for ([_][]const u8{ "10.0.0.1", "0.0.0.0", "128.0.0.1", "::", "::2", "::ffff:10.0.0.1", "fe80::1", "7f00:1::" }) |t| try testing.expect(!isLoopback(try Address.parseIp(t, 1)));
}

test "client key: a saved key replaces that address's alone, port and all, in a file only its owner can open" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const path = try testPath(&pb, &tmp);
    const a = try testKey();
    const b = try testKey();
    const c = try testKey();
    var out: Held = .{};
    try saved(path, LOCAL, &out);
    try testing.expect(!out.set);
    try save(path, LOCAL, &a);
    // One whose text begins as the other's does.
    try save(path, .initIp4(.{ 127, 0, 0, 1 }, 90), &b);
    try save(path, LOCAL, &c);
    try saved(path, LOCAL, &out);
    try testing.expectEqualStrings(&c.text, &out.text);
    try saved(path, .initIp4(.{ 127, 0, 0, 1 }, 90), &out);
    try testing.expectEqualStrings(&b.text, &out.text);
    try saved(path, try Address.parseIp("::ffff:127.0.0.1", 9000), &out);
    try testing.expectEqualStrings(&c.text, &out.text);

    const st = try stdx.fs.statFile(path, .{});
    try testing.expectEqual(@as(u32, 0o600), @as(u32, @intCast(@backingInt(st.permissions))) & 0o777);
    const path_z = try std.posix.toPosixPath(path);
    try testing.expectEqual(@as(c_int, 0), std.c.chmod(&path_z, 0o644));
    out.wipe();
    try testing.expectError(error.CredentialsUnusable, saved(path, LOCAL, &out));
    try testing.expect(!out.set);
}

extern "c" fn symlink(target: [*:0]const u8, at: [*:0]const u8) c_int;

test "client key: a link where the saved keys go is refused, read or written, and what it points at is left alone" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const path = try testPath(&pb, &tmp);
    const k = try testKey();
    try save(path, LOCAL, &k);
    var rb: [std.fs.max_path_bytes]u8 = undefined;
    const real = try std.fmt.bufPrint(&rb, "{s}.real", .{path});
    try stdx.fs.rename(path, real);
    const path_z = try std.posix.toPosixPath(path);
    try testing.expectEqual(@as(c_int, 0), symlink("credentials.real", &path_z));

    var out: Held = .{};
    try testing.expectError(error.CredentialsUnusable, saved(path, LOCAL, &out));
    try testing.expect(!out.set);
    const other = try testKey();
    try testing.expectError(error.CredentialsUnusable, save(path, LOCAL, &other));
    try saved(real, LOCAL, &out);
    try testing.expectEqualStrings(&k.text, &out.text);
}

test "client key: a key saved under one name of an address is found by another, and stays behind when the name moves" {
    const resolve = @import("client/base.zig").resolveEndpointAddress;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const path = try testPath(&pb, &tmp);
    const none: Held = .{};
    const k = try testKey();
    try save(path, try resolve("localhost", 9000), &k);
    var from: Sources = .{ .admin = &none, .path = path, .trusted = false };
    var out: Held = .{};
    try choose(try resolve("127.0.0.1", 9000), from, &out);
    try testing.expectEqualStrings(&k.text, &out.text);

    // The name now gives another address: each connect judges the one it
    // got, so a saved key isn't found and a key from anywhere else is refused.
    out.wipe();
    try choose(REMOTE, from, &out);
    try testing.expect(!out.set);
    from.trusted = true;
    try choose(REMOTE, from, &out);
    try testing.expect(!out.set);
    from.trusted = false;
    from.env = &k;
    try choose(LOCAL, from, &out);
    try testing.expect(out.set);
    try testing.expectError(error.KeyOffLoopback, choose(REMOTE, from, &out));
    try testing.expect(!out.set);
}

test "client key: two addresses are of one IP address whatever their ports and spelling" {
    const a = try Address.parseIp("127.0.0.1", 9000);
    try testing.expect(sameIp(a, try Address.parseIp("127.0.0.1", 9001)));
    try testing.expect(sameIp(a, try Address.parseIp("::ffff:127.0.0.1", 9001)));
    for ([_][]const u8{ "127.0.0.2", "::1", "10.0.0.1", "::7f00:1" }) |t| try testing.expect(!sameIp(a, try Address.parseIp(t, 9000)));
}
