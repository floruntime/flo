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

const MAKE_ONE = ". Make one with `flo auth key generate`";
/// Holds a reason with the file's path in it. A path past it is cut.
var bad_buf: [512]u8 = undefined;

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
/// On failure, the cause for a person.
fn readFile(path: []const u8, out: *key_text.Held) ?[]const u8 {
    const path_z = std.posix.toPosixPath(path) catch return "its path is too long";
    const fd = std.c.open(&path_z, .{ .ACCMODE = .RDONLY, .CLOEXEC = true });
    if (fd < 0) return cause(fd);
    defer _ = std.c.close(fd);
    // One byte past a key and its line end, so a longer file holds none.
    var buf: [key_text.LEN + 3]u8 = undefined;
    defer std.crypto.secureZero(u8, &buf);
    var n: usize = 0;
    while (n < buf.len) {
        const got = std.c.read(fd, buf[n..].ptr, buf.len - n);
        if (got < 0) {
            if (std.posix.errno(got) == .INTR) continue;
            return cause(got);
        }
        if (got == 0) break;
        n += @intCast(got);
    }
    hold(out, buf[0..n]);
    return null;
}

fn cause(rc: anytype) []const u8 {
    return switch (std.posix.errno(rc)) {
        .NOENT => "there is no such file",
        .ACCES, .PERM => "permission denied",
        .ISDIR => "it is a directory",
        else => |e| @tagName(e),
    };
}

/// `path` as it may be printed. One with no `/` may be a secret set in the
/// wrong variable.
fn shown(path: []const u8) []const u8 {
    return if (std.mem.indexOfScalar(u8, path, '/') != null) path else "[hidden: it has no '/', so it may be a secret set by mistake]";
}

fn said(comptime fmt: []const u8, args: anytype) []const u8 {
    return std.fmt.bufPrint(&bad_buf, fmt, args) catch &bad_buf;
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
        if (t.key.set) held = t.key else bad = KEY_VAR ++ " is not a Flo key" ++ MAKE_ONE;
    } else if (t.file) |path| {
        // The key put where its file's path goes: the path is said below.
        bad = if (std.mem.indexOf(u8, path, key_text.PREFIX) != null)
            FILE_VAR ++ " holds a key, not the path of a file; set " ++ KEY_VAR ++ " instead"
        else if (readFile(path, &t.key)) |why|
            said(FILE_VAR ++ " names a file that can't be read: {s} ({s})", .{ shown(path), why })
        else if (!t.key.set)
            said(FILE_VAR ++ " names a file that does not hold a Flo key: {s}" ++ MAKE_ONE, .{shown(path)})
        else blk: {
            held = t.key;
            break :blk null;
        };
    }
    _ = libc.unsetenv(KEY_VAR);
    const left: std.process.Environ = .{ .block = .{ .slice = std.mem.sliceTo(std.c.environ, null) } };
    // std's own output, a panic's message among it, looks variables up in
    // the list as `main` was given it. That is one shorter now, and a look
    // by its old length would panic at the end.
    if (std.Options.debug_threaded_io) |own| {
        own.environ = .{ .process_environ = left };
        own.environ_initialized = left.block.isEmpty();
    }
    return left;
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

test "seed: once the key is taken, std's own output reads the environment as it is now" {
    const libc = struct {
        extern "c" fn setenv(name: [*:0]const u8, value: [*:0]const u8, overwrite: c_int) c_int;
    };
    const t = std.Options.debug_threaded_io.?;
    const saved = .{ t.environ, t.environ_initialized, held, bad };
    const set = libc.setenv(KEY_VAR, "no key", 1);
    // As a program starts: std holds the list with the key in it, not read yet.
    t.environ = .{ .process_environ = .{ .block = .{ .slice = std.mem.sliceTo(std.c.environ, null) } } };
    t.environ_initialized = false;
    const left = take();
    const block = t.environ.process_environ.block.slice;
    const read = t.environ_initialized;
    // Before any check: one that fails prints through the same std output.
    t.environ, t.environ_initialized, held, bad = saved;
    try testing.expectEqual(@as(c_int, 0), set);
    try testing.expectEqual(left.block.slice.len, block.len);
    for (block) |entry| try testing.expect(entry != null);
    try testing.expect(!read);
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
    try testing.expectEqualStrings("there is no such file", readFile(path, &h).?);
    var text: [key_text.LEN + 1]u8 = undefined;
    try key_text.generate(text[0..key_text.LEN]);
    text[key_text.LEN] = '\n';
    try stdx.fs.createOwnerNoReplace(path, &text);
    try testing.expect(readFile(path, &h) == null);
    try testing.expectEqualStrings(text[0..key_text.LEN], &h.text);
    try stdx.fs.deleteFile(path);
    try stdx.fs.createOwnerNoReplace(path, &text ++ &text);
    h.wipe();
    try testing.expect(readFile(path, &h) == null);
    try testing.expect(!h.set);
}
