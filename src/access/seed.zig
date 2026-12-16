//! The first admin's key as the operator sets it: `FLO_ADMIN_KEY`, or the
//! file `FLO_ADMIN_KEY_FILE` names. `main` takes it before anything else
//! reads the environment or starts a thread, and wipes it there, so no
//! child process or dump of the environment carries it. From then on it is
//! in `held` alone.

const std = @import("std");
const key_text = @import("key_text.zig");

const KEY_VAR = "FLO_ADMIN_KEY";
const FILE_VAR = "FLO_ADMIN_KEY_FILE";

pub var held: key_text.Held = .{};
/// Why what the operator set can't be used, or null. A server refuses to
/// start on it: a first admin it made up instead would be one nobody has.
pub var bad: ?[]const u8 = null;
/// Whether a server start was refused for it.
pub var refused: bool = false;

const Taken = struct {
    /// The key's text, when the variable holds a key.
    key: key_text.Held = .{},
    key_set: bool = false,
    /// The file named, in the environment's own memory.
    file: ?[]const u8 = null,
};

/// The two variables in `entries`, with each `FLO_ADMIN_KEY` value's bytes
/// zeroed where they are. An empty one counts as unset. Into `t`, the
/// caller's to wipe: returned, the key would leave a copy behind.
fn scrub(entries: []const ?[*:0]const u8, t: *Taken) void {
    t.* = .{};
    for (entries) |entry| {
        const e = std.mem.span(entry orelse continue);
        const eq = std.mem.findScalar(u8, e, '=') orelse continue;
        const value = e[eq + 1 ..];
        if (value.len == 0) continue;
        if (std.mem.eql(u8, e[0..eq], FILE_VAR)) {
            if (t.file == null) t.file = value;
        } else if (std.mem.eql(u8, e[0..eq], KEY_VAR)) {
            // The environment is this process's own writable memory.
            defer std.crypto.secureZero(u8, @constCast(value));
            if (t.key_set) continue;
            t.key_set = true;
            hold(&t.key, value);
        }
    }
}

fn hold(out: *key_text.Held, text: []const u8) void {
    const key = key_text.trimmed(text);
    if (key_text.parseOffServer(key) == null) return;
    out.text = key[0..key_text.LEN].*;
    out.set = true;
}

/// The key in the file at `path`, into `out`, through links and whatever
/// its mode: a container's secrets are mounted as both.
fn readFile(path: []const u8, out: *key_text.Held) error{Unreadable}!void {
    const path_z = std.posix.toPosixPath(path) catch return error.Unreadable;
    const fd = std.c.open(&path_z, .{ .ACCMODE = .RDONLY, .CLOEXEC = true });
    if (fd < 0) return error.Unreadable;
    defer _ = std.c.close(fd);
    // One byte past a key and its line end, so a longer file holds none.
    var buf: [key_text.LEN + 3]u8 = undefined;
    defer std.crypto.secureZero(u8, &buf);
    var n: usize = 0;
    while (n < buf.len) {
        const got = std.c.read(fd, buf[n..].ptr, buf.len - n);
        if (got < 0) {
            if (std.posix.errno(got) == .INTR) continue;
            return error.Unreadable;
        }
        if (got == 0) break;
        n += @intCast(got);
    }
    hold(out, buf[0..n]);
}

/// Take the key out of this process's environment into `held`, and return
/// the environment without it. Before any thread starts.
pub fn take() std.process.Environ {
    const libc = struct {
        extern "c" fn unsetenv(name: [*:0]const u8) c_int;
    };
    var t: Taken = undefined;
    scrub(std.mem.sliceTo(std.c.environ, null), &t);
    defer t.key.wipe();
    if (t.key_set and t.file != null) {
        bad = KEY_VAR ++ " and " ++ FILE_VAR ++ " are both set; set one";
    } else if (t.key_set) {
        if (t.key.set) held = t.key else bad = KEY_VAR ++ " is not a Flo key";
    } else if (t.file) |path| {
        if (readFile(path, &t.key)) {
            if (t.key.set) held = t.key else bad = "the file " ++ FILE_VAR ++ " names does not hold a Flo key";
        } else |_| bad = "the file " ++ FILE_VAR ++ " names could not be read";
    }
    _ = libc.unsetenv(KEY_VAR);
    return .{ .block = .{ .slice = std.mem.sliceTo(std.c.environ, null) } };
}

const testing = std.testing;

test "seed: the key is taken out of the environment's own bytes, every copy of it, and other variables are left" {
    var text: [key_text.LEN]u8 = undefined;
    try key_text.generate(&text);
    var other: [key_text.LEN]u8 = undefined;
    try key_text.generate(&other);
    var b1: [256]u8 = undefined;
    var b2: [256]u8 = undefined;
    const one = try std.fmt.bufPrintSentinel(&b1, "FLO_ADMIN_KEY={s}", .{&text}, 0);
    const two = try std.fmt.bufPrintSentinel(&b2, "FLO_ADMIN_KEY={s}", .{&other}, 0);
    var t: Taken = undefined;
    scrub(&.{ "PATH=/bin", one.ptr, "FLO_ADMIN_KEYS=kept", "NOEQUALS", two.ptr }, &t);
    try testing.expect(t.key_set and t.key.set);
    try testing.expectEqualStrings(&text, &t.key.text);
    try testing.expect(std.mem.allEqual(u8, one["FLO_ADMIN_KEY=".len..], 0));
    try testing.expect(std.mem.allEqual(u8, two["FLO_ADMIN_KEY=".len..], 0));
}

test "seed: a value that is no key made off the server is set and not held; an empty one is unset" {
    var b: [64]u8 = undefined;
    const dev = try std.fmt.bufPrintSentinel(&b, "FLO_ADMIN_KEY=dev", .{}, 0);
    var t: Taken = undefined;
    scrub(&.{dev.ptr}, &t);
    try testing.expect(t.key_set and !t.key.set);
    scrub(&.{ "FLO_ADMIN_KEY=", "FLO_ADMIN_KEY_FILE=" }, &t);
    try testing.expect(!t.key_set and t.file == null);
    scrub(&.{"FLO_ADMIN_KEY_FILE=/run/k"}, &t);
    try testing.expectEqualStrings("/run/k", t.file.?);
}

test "seed: a file's key is read with its line end, and a longer file holds none" {
    const stdx = @import("stdx");
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&pb, ".zig-cache/tmp/{s}/k", .{tmp.sub_path});
    var h: key_text.Held = .{};
    try testing.expectError(error.Unreadable, readFile(path, &h));
    var text: [key_text.LEN + 1]u8 = undefined;
    try key_text.generate(text[0..key_text.LEN]);
    text[key_text.LEN] = '\n';
    try stdx.fs.createOwnerNoReplace(path, &text);
    try readFile(path, &h);
    try testing.expectEqualStrings(text[0..key_text.LEN], &h.text);
    try stdx.fs.deleteFile(path);
    try stdx.fs.createOwnerNoReplace(path, &text ++ &text);
    h.wipe();
    try readFile(path, &h);
    try testing.expect(!h.set);
}
