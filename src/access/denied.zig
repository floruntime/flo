//! The keys this node refuses whatever its rows say: an operator denies one
//! where the node can't revoke it, its shard 0 halted, offline or without a
//! leader. It is this node's alone and in no log.
//!
//! Shard 0's thread writes the list and every shard reads it for each
//! request, so a denial holds everywhere from its store on. A slot never
//! changes its key while the node runs: a reader sees whole slots only.
//! `denied_keys` in the data directory brings the list back at the next start.

const std = @import("std");
const stdx = @import("stdx");
const key_text = @import("key_text.zig");

const log = stdx.log;
const Atomic = std.atomic.Value;
const Allocator = std.mem.Allocator;
pub const Known = key_text.Known;

pub const FILENAME = "denied_keys";

/// What to do about stored keys that are damaged. While the server runs, a key
/// can be denied before a backup from before its revoke brings it back. One
/// that won't start on them has no admin socket to ask: there it is taken away
/// again after.
pub const REPAIR_RUNNING = "A server that runs alone: a backup brings back what was taken away since it was made. So first deny each key revoked since, and each key of a principal disabled since, with `flo server deny-key`; then stop the server and restore its data directory, but keep the file denied_keys it has now. Before clients can reach it, take away again any grant withdrawn or lowered since. " ++ REPAIR_MEMBER;
pub const REPAIR_STOPPED = "A server that runs alone: restore its data directory from a backup, but keep the file denied_keys it has now. A key revoked, a principal disabled or a grant withdrawn or lowered since that backup works again: take it away again before clients can reach the server. " ++ REPAIR_MEMBER;
const REPAIR_MEMBER = "A cluster member: with the server stopped, move its data directory aside, and start it again with --join <a live member>";

/// The most keys denied in one run, those taken back included.
pub const MAX = 256;

/// A line: the id and the secret's hash, in hex.
const LINE = 16 + 1 + 64 + 1;

pub const Slot = struct {
    key: Known,
    on: Atomic(bool),
    /// Whether the file holds it for certain: shard 0's alone.
    saved: bool,
};

pub const List = struct {
    slots: [MAX]Slot = undefined,
    len: Atomic(u32) = .init(0),
    /// Raised by each denial and each one taken back, after its slot is
    /// stored: a shard that finds it moved judges its waiting reads again.
    moves: Atomic(u64) = .init(0),
    /// The file, owned; none on a node that keeps nothing on disk.
    path: ?[]const u8 = null,

    pub fn deinit(l: *List, gpa: Allocator) void {
        if (l.path) |p| gpa.free(p);
        l.path = null;
    }

    /// Any shard: whether this key is denied.
    pub fn has(l: *const List, id: u64, sha256: *const [32]u8) bool {
        for (l.slots[0..l.len.load(.acquire)]) |*s| {
            if (s.key.id == id and std.crypto.timing_safe.eql([32]u8, s.key.sha256, sha256.*) and s.on.load(.acquire)) return true;
        }
        return false;
    }

    /// Any shard: whether a key of this id is denied, for one whose hash
    /// isn't known there.
    pub fn hasId(l: *const List, id: u64) bool {
        for (l.slots[0..l.len.load(.acquire)]) |*s| {
            if (s.key.id == id and s.on.load(.acquire)) return true;
        }
        return false;
    }

    /// Shard 0: every slot, those taken back included.
    pub fn all(l: *List) []Slot {
        return l.slots[0..l.len.raw];
    }

    /// Shard 0: from here on no shard accepts `key`. The file doesn't have
    /// it yet.
    pub fn deny(l: *List, key: Known) error{Full}!*Slot {
        for (l.all()) |*s| if (s.key.eql(key)) {
            if (!s.on.raw) {
                s.saved = false;
                s.on.store(true, .release);
                _ = l.moves.fetchAdd(1, .release);
            }
            return s;
        };
        const n = l.len.raw;
        if (n == MAX) return error.Full;
        l.slots[n] = .{ .key = key, .on = .init(true), .saved = false };
        l.len.store(n + 1, .release);
        _ = l.moves.fetchAdd(1, .release);
        return &l.slots[n];
    }

    /// Shard 0: the file first, so that a denial never ends at a restart
    /// alone. When it fails the key stays denied, and the file may or may not
    /// hold it.
    pub fn undo(l: *List, slot: *Slot) !void {
        errdefer slot.saved = false;
        try l.write(slot);
        slot.on.store(false, .release);
        _ = l.moves.fetchAdd(1, .release);
    }

    /// Writes the list whole. When it fails the file is the old one or the
    /// new, so a key in both is still saved.
    pub fn save(l: *List) !void {
        try l.write(null);
    }

    fn write(l: *List, but: ?*const Slot) !void {
        const path = l.path orelse return error.NoDataDir;
        var buf: [MAX * LINE]u8 = undefined;
        var w: std.Io.Writer = .fixed(&buf);
        for (l.all()) |*s| if (s.on.raw and s != but) w.print("{x:0>16} {x}\n", .{ s.key.id, &s.key.sha256 }) catch unreachable;
        try stdx.fs.replaceOwner(path, w.buffered());
        for (l.all()) |*s| if (s.on.raw and s != but) {
            s.saved = true;
        };
    }

    pub const LoadError = error{ OutOfMemory, DeniedKeysUnusable };

    /// Before any shard runs. A file that can't be read stops the start:
    /// going on would accept a key someone denied.
    pub fn load(l: *List, gpa: Allocator, data_dir: []const u8) LoadError!void {
        const path = try std.fmt.allocPrint(gpa, "{s}/" ++ FILENAME, .{data_dir});
        std.debug.assert(l.path == null);
        l.path = path;
        // Never renamed, so nobody was told that it holds.
        var tb: [std.fs.max_path_bytes]u8 = undefined;
        if (std.fmt.bufPrint(&tb, "{s}" ++ stdx.fs.TMP_SUFFIX, .{path})) |tmp| stdx.fs.deleteFile(tmp) catch {} else |_| {}

        // A byte more than the longest list.
        var buf: [MAX * LINE + 1]u8 = undefined;
        const text = switch (stdx.fs.readOwner(path, &buf) catch |err| {
            log.err("cannot start: the list of denied keys, {s}, can't be read ({s}). " ++ DELETING, .{ path, @errorName(err) });
            return error.DeniedKeysUnusable;
        }) {
            .absent => return,
            .unsafe => |why| {
                log.err("cannot start: the list of denied keys, {s}, {s}; {s}. " ++ DELETING, .{ path, why, stdx.fs.secretFix(why) });
                return error.DeniedKeysUnusable;
            },
            .bytes => |b| b,
        };
        var at: usize = 0;
        var line: usize = 1;
        while (at < text.len) : (line += 1) {
            // Never its text: someone may have pasted a key there.
            const key = if (text.len - at < LINE) null else parseLine(text[at..][0..LINE]);
            const slot = l.deny(key orelse return damaged(path, line)) catch return damaged(path, line);
            slot.saved = true;
            at += LINE;
        }
        if (l.len.raw > 0) log.warn("{d} keys are denied on this node alone, as {s} says; `flo server deny-key` lists them", .{ l.len.raw, path });
    }

    fn damaged(path: []const u8, line: usize) LoadError {
        log.err("cannot start: line {d} of the list of denied keys, {s}, isn't one this server writes. Restore the file. " ++ DELETING, .{ line, path });
        return error.DeniedKeysUnusable;
    }

    const DELETING = "Deleting it accepts every key in it again that isn't revoked";
};

fn parseLine(t: *const [LINE]u8) ?Known {
    if (t[16] != ' ' or t[LINE - 1] != '\n') return null;
    for (t[0 .. LINE - 1], 0..) |c, i| if (i != 16 and !((c >= '0' and c <= '9') or (c >= 'a' and c <= 'f'))) return null;
    var k: Known = .{ .id = std.fmt.parseInt(u64, t[0..16], 16) catch return null, .sha256 = undefined };
    _ = std.fmt.hexToBytes(&k.sha256, t[17 .. LINE - 1]) catch return null;
    return k;
}

// ── Tests ───────────────────────────────────────────────────────────────

const testing = std.testing;

fn keyOf(id: u64) Known {
    return .{ .id = id, .sha256 = @splat(@truncate(id)) };
}

/// A list in a directory of its own.
const Dir = struct {
    tmp: std.testing.TmpDir,
    buf: [std.fs.max_path_bytes]u8 = undefined,
    path: []const u8 = "",

    fn init(d: *Dir) !void {
        d.* = .{ .tmp = std.testing.tmpDir(.{}) };
        d.path = try std.fmt.bufPrint(&d.buf, ".zig-cache/tmp/{s}", .{d.tmp.sub_path});
    }

    fn file(d: *Dir, buf: []u8, suffix: []const u8) ![]const u8 {
        return std.fmt.bufPrint(buf, "{s}/" ++ FILENAME ++ "{s}", .{ d.path, suffix });
    }
};

test "denied keys: one denied is found by its id and hash together, until it is taken back, and a new start reads what was saved" {
    var d: Dir = undefined;
    try d.init();
    defer d.tmp.cleanup();
    {
        var l: List = .{};
        defer l.deinit(testing.allocator);
        try l.load(testing.allocator, d.path);
        for ([_]u64{ 7, 8 }) |id| _ = try l.deny(keyOf(id));
        try testing.expect(!l.all()[0].saved);
        try l.save();
        try testing.expect(l.all()[0].saved and l.all()[1].saved);
        try testing.expect(l.has(7, &keyOf(7).sha256));
        try testing.expect(!l.has(7, &keyOf(8).sha256));
        try testing.expect(!l.has(9, &keyOf(9).sha256));
        try l.undo(&l.all()[0]);
        try testing.expect(!l.has(7, &keyOf(7).sha256));
    }
    // What a crash before the rename left is no denial.
    var fb: [std.fs.max_path_bytes]u8 = undefined;
    const beside = try d.file(&fb, stdx.fs.TMP_SUFFIX);
    try stdx.fs.createOwnerNoReplace(beside, "0000000000000009 ");
    var l: List = .{};
    defer l.deinit(testing.allocator);
    try l.load(testing.allocator, d.path);
    try testing.expectEqual(@as(usize, 1), l.all().len);
    try testing.expect(l.has(8, &keyOf(8).sha256) and l.all()[0].saved);
    try testing.expectError(error.FileNotFound, stdx.fs.deleteFile(beside));
    // Its slot is kept for it.
    _ = try l.deny(keyOf(8));
    try testing.expectEqual(@as(usize, 1), l.all().len);
    // With the last one taken back the file is empty, and a start takes it.
    try l.undo(&l.all()[0]);
    try expectInFile(&d, 0);
    var none: List = .{};
    defer none.deinit(testing.allocator);
    try none.load(testing.allocator, d.path);
    try testing.expectEqual(@as(usize, 0), none.all().len);
}

test "denied keys: each change, once its slot shows it, moves the count that shards judge their waiting reads by; saying it again doesn't" {
    var d: Dir = undefined;
    try d.init();
    defer d.tmp.cleanup();
    var l: List = .{};
    defer l.deinit(testing.allocator);
    try l.load(testing.allocator, d.path);
    try testing.expectEqual(@as(u64, 0), l.moves.raw);
    try testing.expect(!l.hasId(7));
    const slot = try l.deny(keyOf(7));
    try testing.expect(l.hasId(7) and !l.hasId(8));
    try testing.expectEqual(@as(u64, 1), l.moves.raw);
    _ = try l.deny(keyOf(7));
    try testing.expectEqual(@as(u64, 1), l.moves.raw);
    try l.undo(slot);
    try testing.expect(!l.hasId(7));
    try testing.expectEqual(@as(u64, 2), l.moves.raw);
    _ = try l.deny(keyOf(7));
    try testing.expect(l.hasId(7));
    try testing.expectEqual(@as(u64, 3), l.moves.raw);
}

test "denied keys: a file that can't be written leaves the key denied and says which aren't saved, and one that can't be taken back stays denied" {
    var d: Dir = undefined;
    try d.init();
    defer d.tmp.cleanup();
    var l: List = .{};
    defer l.deinit(testing.allocator);
    try l.load(testing.allocator, d.path);
    _ = try l.deny(keyOf(1));
    try l.save();
    // A directory where the file is first written.
    var fb: [std.fs.max_path_bytes]u8 = undefined;
    const beside = try d.file(&fb, stdx.fs.TMP_SUFFIX);
    try stdx.fs.makePath(beside);
    _ = try l.deny(keyOf(2));
    if (l.save()) |_| return error.Written else |_| {}
    try testing.expect(l.has(2, &keyOf(2).sha256));
    try testing.expect(l.all()[0].saved and !l.all()[1].saved);
    if (l.undo(&l.all()[0])) |_| return error.Written else |_| {}
    try testing.expect(l.has(1, &keyOf(1).sha256) and !l.all()[0].saved);

    const z = try std.posix.toPosixPath(beside);
    try testing.expectEqual(@as(c_int, 0), std.c.rmdir(&z));
    _ = try l.deny(keyOf(2));
    try l.save();
    try testing.expect(l.all()[0].saved and l.all()[1].saved);
}

test "denied keys: when the file is renamed and its directory can't be synced, a denial holds and isn't called saved, and one taken back stays denied" {
    // Root reads the directory whatever its mode.
    if (std.c.geteuid() == 0) return error.SkipZigTest;
    var d: Dir = undefined;
    try d.init();
    defer d.tmp.cleanup();
    const dir = try std.posix.toPosixPath(d.path);
    var l: List = .{};
    defer l.deinit(testing.allocator);
    try l.load(testing.allocator, d.path);
    // Files can be made and renamed in it, but it can't be opened to sync.
    try testing.expectEqual(@as(c_int, 0), std.c.chmod(&dir, 0o300));
    defer _ = std.c.chmod(&dir, 0o700);
    _ = try l.deny(keyOf(1));
    if (l.save()) |_| return error.Synced else |_| {}
    try testing.expect(l.has(1, &keyOf(1).sha256) and !l.all()[0].saved);
    try expectInFile(&d, 1);

    try testing.expectEqual(@as(c_int, 0), std.c.chmod(&dir, 0o700));
    try l.save();
    try testing.expect(l.all()[0].saved);
    try testing.expectEqual(@as(c_int, 0), std.c.chmod(&dir, 0o300));
    if (l.undo(&l.all()[0])) |_| return error.Synced else |_| {}
    try testing.expect(l.has(1, &keyOf(1).sha256) and !l.all()[0].saved);
    try expectInFile(&d, 0);
}

fn expectInFile(d: *Dir, keys: usize) !void {
    var fb: [std.fs.max_path_bytes]u8 = undefined;
    var buf: [4 * LINE]u8 = undefined;
    const got = try stdx.fs.readOwner(try d.file(&fb, ""), &buf);
    try testing.expectEqual(keys * LINE, got.bytes.len);
}

test "denied keys: at most 256 in one run; taking one back makes room at the next start" {
    var d: Dir = undefined;
    try d.init();
    defer d.tmp.cleanup();
    {
        var l: List = .{};
        defer l.deinit(testing.allocator);
        try l.load(testing.allocator, d.path);
        for (0..MAX) |i| _ = try l.deny(keyOf(i + 1));
        try testing.expectError(error.Full, l.deny(keyOf(MAX + 1)));
        try l.save();
        try l.undo(&l.all()[3]);
        try testing.expectError(error.Full, l.deny(keyOf(MAX + 1)));
    }
    var l: List = .{};
    defer l.deinit(testing.allocator);
    try l.load(testing.allocator, d.path);
    try testing.expectEqual(@as(usize, MAX - 1), l.all().len);
    _ = try l.deny(keyOf(MAX + 1));
}

test "denied keys: a file this server doesn't write, or that others can read, stops the start" {
    const hash: [64]u8 = @splat('a');
    const upper: [64]u8 = @splat('A');
    const good = "0000000000000007 " ++ hash ++ "\n";
    var many: [(MAX + 1) * LINE]u8 = undefined;
    for (0..MAX + 1) |i| _ = try std.fmt.bufPrint(many[i * LINE ..], "{x:0>16} {s}\n", .{ i + 1, &hash });
    for ([_][]const u8{
        "7\n",
        good[0 .. good.len - 1],
        good ++ "x",
        "000000000000000G " ++ hash ++ "\n",
        "0000000000000007 " ++ upper ++ "\n",
        "0000000000000007_" ++ hash ++ "\n",
        &many,
    }) |text| {
        var d: Dir = undefined;
        try d.init();
        defer d.tmp.cleanup();
        var fb: [std.fs.max_path_bytes]u8 = undefined;
        try stdx.fs.createOwnerNoReplace(try d.file(&fb, ""), text);
        var l: List = .{};
        defer l.deinit(testing.allocator);
        try testing.expectError(error.DeniedKeysUnusable, l.load(testing.allocator, d.path));
    }
    var d: Dir = undefined;
    try d.init();
    defer d.tmp.cleanup();
    var fb: [std.fs.max_path_bytes]u8 = undefined;
    const path = try d.file(&fb, "");
    try stdx.fs.createOwnerNoReplace(path, good);
    const z = try std.posix.toPosixPath(path);
    try testing.expectEqual(@as(c_int, 0), std.c.chmod(&z, 0o640));
    var l: List = .{};
    defer l.deinit(testing.allocator);
    try testing.expectError(error.DeniedKeysUnusable, l.load(testing.allocator, d.path));
}
