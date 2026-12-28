//! A disk that forgets, for tests: which bytes of a file only the kernel's
//! cache holds, and which a sync has put on disk. A real file can't show the
//! difference, since every read is served from the cache.
//!
//! Install one with `fs.test_disk`. It follows files written with `fs.writeAt`,
//! `fs.writeAll`, `fs.setLength` and `fs.sync`; names and directories aren't
//! followed. A file it hasn't seen counts as on disk as it was before its
//! first change.
//!
//! It is kinder than a real disk, so a test that passes on it doesn't show
//! that writes are in a safe order:
//! - A power cut drops everything not synced. A real one may keep any part
//!   of it, in any order: a later write without an earlier one, say.
//! - A failed sync loses all it was to write, never only some.
//! - A new, renamed or deleted file is on disk at once, its directory synced
//!   or not.

const std = @import("std");
const fs = @import("../fs.zig");
const io = @import("../io.zig");
const Mutex = @import("../sync.zig").Mutex;

pub const Disk = struct {
    allocator: std.mem.Allocator,
    mutex: Mutex = .{},
    files: std.AutoHashMapUnmanaged(fs.File.INode, State) = .empty,
    /// The sync that fails, counted from the next one; null for none. As on
    /// Linux, the bytes it was to write are not written by a later sync
    /// either, though reads go on returning them.
    fail_sync_in: ?usize = null,

    const Range = struct { from: u64, to: u64 };
    const State = struct {
        on_disk: std.ArrayList(u8) = .empty,
        /// Written since the last sync, whole or failed.
        dirty: std.ArrayList(Range) = .empty,
    };

    pub fn deinit(d: *Disk) void {
        var it = d.files.valueIterator();
        while (it.next()) |s| d.free(s);
        d.files.deinit(d.allocator);
    }

    fn free(d: *Disk, s: *State) void {
        s.on_disk.deinit(d.allocator);
        s.dirty.deinit(d.allocator);
    }

    fn contents(d: *Disk, file: fs.File) !std.ArrayList(u8) {
        const bytes = try d.allocator.alloc(u8, @intCast(try fs.fileLength(file)));
        errdefer d.allocator.free(bytes);
        if (try fs.readAt(file, bytes, 0) != bytes.len) return error.ShortRead;
        return .fromOwnedSlice(bytes);
    }

    fn stateOf(d: *Disk, file: fs.File) !*State {
        const inode = (try fs.statHandle(file)).inode;
        if (d.files.getPtr(inode)) |s| return s;
        var bytes = try d.contents(file);
        errdefer bytes.deinit(d.allocator);
        try d.files.put(d.allocator, inode, .{ .on_disk = bytes });
        return d.files.getPtr(inode).?;
    }

    /// A file just made: one deleted earlier may have had its inode.
    pub fn created(d: *Disk, file: fs.File) !void {
        d.mutex.lock();
        defer d.mutex.unlock();
        if (d.files.fetchRemove((try fs.statHandle(file)).inode)) |kv| {
            var s = kv.value;
            d.free(&s);
        }
    }

    /// `len` bytes at `from` are about to be written; null for all the file
    /// then holds.
    pub fn writing(d: *Disk, file: fs.File, from: u64, len: ?u64) !void {
        d.mutex.lock();
        defer d.mutex.unlock();
        const s = try d.stateOf(file);
        try s.dirty.append(d.allocator, .{ .from = from, .to = if (len) |n| from + n else std.math.maxInt(u64) });
    }

    pub fn resizing(d: *Disk, file: fs.File) !void {
        d.mutex.lock();
        defer d.mutex.unlock();
        _ = try d.stateOf(file);
    }

    /// Before a sync: whether this is the one that fails.
    pub fn syncing(d: *Disk, file: fs.File) !void {
        d.mutex.lock();
        defer d.mutex.unlock();
        const left = d.fail_sync_in orelse return;
        d.fail_sync_in = if (left == 0) null else left - 1;
        if (left > 0) return;
        (try d.stateOf(file)).dirty.clearRetainingCapacity();
        return error.InputOutput;
    }

    /// After a sync that succeeded: the file's length and what was written
    /// since the last one are on disk. Bytes a failed sync lost read as zeros.
    pub fn synced(d: *Disk, file: fs.File) !void {
        d.mutex.lock();
        defer d.mutex.unlock();
        const s = try d.stateOf(file);
        var now = try d.contents(file);
        defer now.deinit(d.allocator);
        const had = s.on_disk.items.len;
        try s.on_disk.resize(d.allocator, now.items.len);
        if (now.items.len > had) @memset(s.on_disk.items[had..], 0);
        for (s.dirty.items) |r| {
            const to: usize = @intCast(@min(r.to, now.items.len));
            const from: usize = @intCast(@min(r.from, to));
            @memcpy(s.on_disk.items[from..to], now.items[from..to]);
        }
        s.dirty.clearRetainingCapacity();
    }

    /// The power goes: the file at `path` is left with what is on disk.
    pub fn powerCut(d: *Disk, path: []const u8) !void {
        d.mutex.lock();
        defer d.mutex.unlock();
        const file = try fs.openFile(path, .{ .mode = .read_write });
        defer fs.closeFile(file);
        const s = try d.stateOf(file);
        s.dirty.clearRetainingCapacity();
        try file.setLength(io.instance(), s.on_disk.items.len);
        try file.writePositionalAll(io.instance(), s.on_disk.items, 0);
    }
};

test "a test disk keeps only what a sync wrote, and what a failed sync lost is lost until written again" {
    const testing = std.testing;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try fs.dirRealpathAlloc(tmp.dir, testing.allocator, ".");
    defer testing.allocator.free(dir);
    const path = try std.fmt.allocPrint(testing.allocator, "{s}/f", .{dir});
    defer testing.allocator.free(path);
    var disk: Disk = .{ .allocator = testing.allocator };
    defer disk.deinit();
    fs.test_disk = &disk;
    defer fs.test_disk = null;

    const file = try fs.createFile(path, .{ .read = true, .truncate = true });
    defer fs.closeFile(file);
    var buf: [16]u8 = undefined;
    try fs.writeAll(file, "ab");
    try fs.sync(file);
    try fs.writeAt(file, "cd", 2);
    try disk.powerCut(path);
    try testing.expectEqualStrings("ab", buf[0..try fs.readAt(file, &buf, 0)]);

    try fs.writeAt(file, "cd", 2);
    disk.fail_sync_in = 0;
    try testing.expectError(error.InputOutput, fs.sync(file));
    // Still read, and a sync that succeeds doesn't write them.
    try testing.expectEqualStrings("abcd", buf[0..try fs.readAt(file, &buf, 0)]);
    try fs.writeAt(file, "ef", 4);
    try fs.sync(file);
    try disk.powerCut(path);
    try testing.expectEqualStrings("ab\x00\x00ef", buf[0..try fs.readAt(file, &buf, 0)]);

    try fs.writeAt(file, "cd", 2);
    try fs.setLength(file, 5);
    try fs.sync(file);
    try disk.powerCut(path);
    try testing.expectEqualStrings("abcde", buf[0..try fs.readAt(file, &buf, 0)]);
}
