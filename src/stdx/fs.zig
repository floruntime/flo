//! stdx.fs — Compatibility shim for `std.fs` APIs that became `std.Io.Dir`/`File`
//! in Zig 0.16. These wrappers fetch the process-wide `Io` from `stdx.io.instance()`
//! so call sites don't need to thread an `Io` parameter through their signatures.
//!
//! This is **only** for boundary code (CLI, config loading, snapshots, manifests,
//! dashboard helpers). Hot-path code should not use these — the
//! reactor stays on `std.posix.system.*` directly.

const std = @import("std");
const io_mod = @import("io.zig");
const is_test = @import("builtin").is_test;
const log = @import("log.zig");

pub const Dir = std.Io.Dir;
pub const File = std.Io.File;
pub const path = std.fs.path;
pub const max_path_bytes = std.fs.max_path_bytes;
pub const max_name_bytes = std.fs.max_name_bytes;

/// Tests only: a disk that knows which bytes were synced (`testing/disk.zig`).
pub const TestDisk = @import("testing/disk.zig").Disk;
pub var test_disk: ?*TestDisk = null;

/// Get the process-wide `Io` used by all shim helpers.
fn io() std.Io {
    return io_mod.instance();
}

/// Current working directory.
pub fn cwd() Dir {
    return Dir.cwd();
}

/// Open a directory relative to cwd.
pub fn openDir(sub_path: []const u8, options: Dir.OpenOptions) Dir.OpenError!Dir {
    return cwd().openDir(io(), sub_path, options);
}

/// Open a file relative to cwd.
pub fn openFile(sub_path: []const u8, options: Dir.OpenFileOptions) File.OpenError!File {
    return cwd().openFile(io(), sub_path, options);
}

/// The mode a file is created with unless its caller asks for another:
/// owner only. A data directory holds every namespace's data and the node's
/// settings; nothing another local user runs needs to read it.
pub const OWNER_FILE: File.Permissions = .fromMode(0o600);
/// The mode a directory is created with: owner only.
pub const OWNER_DIR: File.Permissions = .fromMode(0o700);

/// `flags` with owner-only permissions unless the caller named its own:
/// std's default (0o666 under the umask) is what's replaced.
fn ownerOnly(flags: Dir.CreateFileOptions) Dir.CreateFileOptions {
    var f = flags;
    if (f.permissions == .default_file) f.permissions = OWNER_FILE;
    return f;
}

/// Create (or truncate) a file relative to cwd, owner-only unless `flags`
/// names other permissions.
pub fn createFile(sub_path: []const u8, flags: Dir.CreateFileOptions) File.OpenError!File {
    const file = try cwd().createFile(io(), sub_path, ownerOnly(flags));
    if (is_test) if (test_disk) |d| if (flags.truncate) d.created(file) catch @panic("test disk");
    return file;
}

/// Make a directory tree relative to cwd (succeeds if it already exists),
/// each directory it makes owner-only.
pub fn makePath(sub_path: []const u8) Dir.CreateDirPathError!void {
    _ = try cwd().createDirPathStatus(io(), sub_path, OWNER_DIR);
}

/// What making a directory owner-only came to.
pub const Tightened = enum {
    /// No group or other access to begin with.
    already,
    /// Group or other had access, and now has none.
    made,
    /// Group or other may still have access: the directory couldn't be
    /// read, belongs to another user (and is left as it is), the chmod
    /// failed, or it reported success on a file system that doesn't keep
    /// modes.
    failed,
};

/// Whether a directory whose Meta is `before` (null when it couldn't be
/// read) is to be chmod-ed by a process running as `euid`: only one open
/// to others that this user owns. Another user's directory is never
/// changed, even by root.
pub fn tightenWanted(before: ?Meta, euid: u32) bool {
    const b = before orelse return false;
    return b.mode & 0o077 != 0 and b.uid == euid;
}

/// What a tightening came to, from the directory's Meta before it (null
/// when it couldn't be read), whether the chmod ran and reported success,
/// and the Meta read again after it. Only the second read says the chmod
/// took.
pub fn tightenOutcome(before: ?Meta, chmod_ok: bool, after: ?Meta) Tightened {
    const b = before orelse return .failed;
    if (b.mode & 0o077 == 0) return .already;
    if (!chmod_ok) return .failed;
    const a = after orelse return .failed;
    return if (a.mode & 0o077 == 0) .made else .failed;
}

/// Make `dir_path` owner-only if it isn't and `euid` owns it, and read it
/// back to see that it is. Only this directory, never what it holds.
pub fn tightenDir(dir_path: []const u8, euid: u32) Tightened {
    return tightenDirReading(dir_path, euid, statMeta);
}

/// `tightenDir`, with the read that follows the chmod passed in, so a test
/// can show a chmod that took no effect is counted as failed.
fn tightenDirReading(dir_path: []const u8, euid: u32, comptime reread: fn ([*:0]const u8) error{Unexpected}!?Meta) Tightened {
    var buf: [std.fs.max_path_bytes:0]u8 = undefined;
    if (dir_path.len >= buf.len) return .failed;
    @memcpy(buf[0..dir_path.len], dir_path);
    buf[dir_path.len] = 0;
    const before = statMeta(&buf) catch null;
    if (!tightenWanted(before, euid)) return tightenOutcome(before, false, null);
    const chmod_ok = std.c.chmod(&buf, 0o700) == 0;
    const after = if (chmod_ok) reread(&buf) catch null else null;
    return tightenOutcome(before, chmod_ok, after);
}

/// Delete a file relative to cwd.
pub fn deleteFile(sub_path: []const u8) Dir.DeleteFileError!void {
    return cwd().deleteFile(io(), sub_path);
}

/// Delete a directory tree relative to cwd.
pub fn deleteTree(sub_path: []const u8) Dir.DeleteTreeError!void {
    return cwd().deleteTree(io(), sub_path);
}

/// Read entire file relative to cwd.
pub fn readFile(sub_path: []const u8, buffer: []u8) Dir.ReadFileError![]u8 {
    return cwd().readFile(io(), sub_path, buffer);
}

/// Read entire file with allocator.
pub fn readFileAlloc(allocator: std.mem.Allocator, sub_path: []const u8, max_bytes: usize) ![]u8 {
    return cwd().readFileAlloc(io(), sub_path, allocator, .limited(max_bytes));
}

/// Stat a file relative to cwd.
pub fn statFile(sub_path: []const u8, options: Dir.StatFileOptions) Dir.StatFileError!Dir.Stat {
    return cwd().statFile(io(), sub_path, options);
}

/// Get the canonical absolute path for `pathname`.
pub fn realpathAlloc(allocator: std.mem.Allocator, pathname: []const u8) ![]u8 {
    var buf: [max_path_bytes]u8 = undefined;
    const len = try cwd().realPathFile(io(), pathname, &buf);
    return allocator.dupe(u8, buf[0..len]);
}

/// Expand a leading `~` to `$HOME` so paths are never created literally.
///
/// `~` alone → `$HOME`; `~/x` → `$HOME/x`. Any other form (including a `~`
/// that isn't the first byte) is returned unchanged. The result is always a
/// freshly allocated copy the caller owns and must free.
///
/// This is the single choke point for tilde handling — every code path that
/// turns a configured data dir into real directories (`makePath`) must route
/// through here, otherwise an unexpanded `~/.flo/data` silently creates a
/// literal `~` directory under the current working directory.
pub fn expandTilde(allocator: std.mem.Allocator, sub_path: []const u8) ![]u8 {
    if (sub_path.len > 0 and sub_path[0] == '~') {
        // The default data dir is one: a test that names none would run on
        // the data of whoever runs it.
        if (@import("builtin").is_test) return error.HomeDirectoryInATest;
        const home = io_mod.getenv("HOME") orelse return error.NoHomeDirectory;
        if (sub_path.len == 1) {
            return allocator.dupe(u8, home);
        }
        if (sub_path[1] == '/') {
            return std.fmt.allocPrint(allocator, "{s}{s}", .{ home, sub_path[1..] });
        }
    }
    return allocator.dupe(u8, sub_path);
}

test "expandTilde: a test is refused the home directory" {
    try std.testing.expectError(error.HomeDirectoryInATest, expandTilde(std.testing.allocator, "~/.flo/data"));
    const plain = try expandTilde(std.testing.allocator, "/tmp/data");
    defer std.testing.allocator.free(plain);
    try std.testing.expectEqualStrings("/tmp/data", plain);
}

/// Get the canonical absolute path for `pathname` resolved against `dir`.
pub fn dirRealpathAlloc(dir: Dir, allocator: std.mem.Allocator, pathname: []const u8) ![]u8 {
    var buf: [max_path_bytes]u8 = undefined;
    const len = try dir.realPathFile(io(), pathname, &buf);
    return allocator.dupe(u8, buf[0..len]);
}

/// Close helpers — old `std.fs.Dir.close()` is now `Dir.close(io)`.
pub fn closeDir(dir: Dir) void {
    dir.close(io());
}

pub fn closeFile(file: File) void {
    file.close(io());
}

/// Open a file by absolute path.
pub fn openFileAbsolute(absolute_path: []const u8, options: Dir.OpenFileOptions) File.OpenError!File {
    return Dir.openFileAbsolute(io(), absolute_path, options);
}

/// Create (or truncate) a file by absolute path, owner-only unless `flags`
/// names other permissions.
pub fn createFileAbsolute(absolute_path: []const u8, flags: Dir.CreateFileOptions) File.OpenError!File {
    return Dir.createFileAbsolute(io(), absolute_path, ownerOnly(flags));
}

/// Delete a file by absolute path.
pub fn deleteFileAbsolute(absolute_path: []const u8) Dir.DeleteFileError!void {
    return Dir.deleteFileAbsolute(io(), absolute_path);
}

/// Check if `sub_path` exists / is accessible relative to cwd.
pub fn access(sub_path: []const u8, options: Dir.AccessOptions) Dir.AccessError!void {
    return cwd().access(io(), sub_path, options);
}

/// Rename `old_path` to `new_path` (both relative to cwd).
pub fn rename(old_path: []const u8, new_path: []const u8) Dir.RenameError!void {
    const c = cwd();
    return c.rename(old_path, c, new_path, io());
}

/// Directory fsyncs performed by this process. A dir fsync has no effect a
/// test can observe, so tests read this to prove a durable write made one.
pub var dir_syncs: std.atomic.Value(u64) = .init(0);

pub const SyncDirError = Dir.OpenError || File.SyncError || error{DirSyncUnsupported};

/// fsync the directory at `dir_path`. A file's own fsync covers its bytes,
/// not the directory entry that names it: after a create, rename or unlink
/// the change is atomic but can still vanish on power loss until the
/// directory itself is synced.
pub fn syncDir(dir_path: []const u8) SyncDirError!void {
    return syncDirAt(cwd(), if (dir_path.len == 0) "." else dir_path);
}

/// `syncDir` for a directory already open as `dir`.
pub fn syncDirHandle(dir: Dir) SyncDirError!void {
    return syncDirAt(dir, ".");
}

fn syncDirAt(base: Dir, sub_path: []const u8) SyncDirError!void {
    // `.iterate` because without it Linux opens the directory O_PATH, and
    // fsync on an O_PATH descriptor fails with EBADF.
    const dir = try base.openDir(io(), sub_path, .{ .iterate = true });
    defer closeDir(dir);
    // Called directly rather than through `File.sync`: std treats EINVAL as a
    // programmer bug and panics in debug builds, but some filesystems refuse
    // to sync a directory, and that must surface as an error, not a crash.
    switch (fsyncDir(dir)) {
        .SUCCESS => {},
        .INVAL => {
            log.err("cannot fsync directory {s}: its filesystem does not support it, so writes there cannot be made durable; put the data directory on a local filesystem such as ext4, XFS or APFS", .{sub_path});
            return error.DirSyncUnsupported;
        },
        .BADF => unreachable, // opened above, and not O_PATH
        .IO => return error.InputOutput,
        .NOSPC => return error.NoSpaceLeft,
        .DQUOT => return error.DiskQuota,
        .ACCES, .PERM => return error.AccessDenied,
        else => |e| return std.posix.unexpectedErrno(e),
    }
}

fn fsyncDir(dir: Dir) std.posix.E {
    while (true) switch (std.posix.errno(std.posix.system.fsync(dir.handle))) {
        .INTR => continue,
        .SUCCESS => {
            _ = dir_syncs.fetchAdd(1, .monotonic);
            return .SUCCESS;
        },
        else => |e| return e,
    };
}

/// `makePath`, then, if the directory was created, fsync its parent so its
/// entry survives power loss. A directory that already existed leaves the
/// parent alone: syncing it needs read permission, which a parent such as
/// an execute-only home directory does not give. Covers one level: create
/// nested durable directories one call per level, outermost first.
pub fn makePathDurable(sub_path: []const u8) (Dir.CreateDirPathError || SyncDirError)!void {
    const status = try cwd().createDirPathStatus(io(), sub_path, OWNER_DIR);
    if (status == .created) try syncDir(path.dirname(sub_path) orelse ".");
}

/// fsync every directory above `sub_path`, so the names that lead to it
/// survive power loss, whoever made them and however many are new. Only a
/// disk that fails is an error (`parentFailure`); a parent that can't be
/// synced otherwise is passed over with a warning: an execute-only home
/// directory, or a container's read-only root, is fine to run under.
pub fn syncParents(sub_path: []const u8) ParentSyncError!void {
    var at = sub_path;
    while (true) {
        const parent = path.dirname(at);
        // Above a relative path's first name is the working directory.
        if (parent == null and path.isAbsolute(at)) return;
        const above = parent orelse ".";
        if (cwd().openDir(io(), above, .{ .iterate = true })) |dir| {
            defer closeDir(dir);
            const e = fsyncDir(dir);
            if (parentFailure(e)) |failure| return failure;
            if (e != .SUCCESS) notSynced(above, @tagName(e), sub_path);
        } else |err| notSynced(above, @errorName(err), sub_path);
        at = parent orelse return;
    }
}

pub const ParentSyncError = error{ InputOutput, NoSpaceLeft, DiskQuota };

/// The error that syncing a parent directory is refused for, if `e` is one:
/// the disk failed. Any other says only that this directory can't be synced.
fn parentFailure(e: std.posix.E) ?ParentSyncError {
    return switch (e) {
        .IO => error.InputOutput,
        .NOSPC => error.NoSpaceLeft,
        .DQUOT => error.DiskQuota,
        else => null,
    };
}

fn notSynced(dir: []const u8, why: []const u8, sub_path: []const u8) void {
    log.warn("cannot sync directory {s} ({s}): if {s} is new, a power cut soon after could lose it", .{ dir, why, sub_path });
}

test "syncing a parent fails only for a disk that does, and passes over one that can't be opened" {
    for ([_]std.posix.E{ .SUCCESS, .ROFS, .OPNOTSUPP, .NOSYS, .INVAL, .ACCES, .PERM, .BADF }) |e| try std.testing.expectEqual(@as(?ParentSyncError, null), parentFailure(e));
    try std.testing.expectEqual(@as(?ParentSyncError, error.InputOutput), parentFailure(.IO));
    try std.testing.expectEqual(@as(?ParentSyncError, error.NoSpaceLeft), parentFailure(.NOSPC));
    try std.testing.expectEqual(@as(?ParentSyncError, error.DiskQuota), parentFailure(.DQUOT));

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io(), ".", std.testing.allocator);
    defer std.testing.allocator.free(root);
    const below = try std.fs.path.join(std.testing.allocator, &.{ root, "missing", "data" });
    defer std.testing.allocator.free(below);
    const before = dir_syncs.load(.monotonic);
    try syncParents(below);
    // Every one above the missing one is still synced.
    try std.testing.expectEqual(before + std.mem.count(u8, below, "/") - 1, dir_syncs.load(.monotonic));
}

/// Rename `old_path` to `new_path`, then fsync the directory holding
/// `new_path` so the new name survives power loss, not just a crash.
pub fn renameDurable(old_path: []const u8, new_path: []const u8) (Dir.RenameError || SyncDirError)!void {
    try rename(old_path, new_path);
    try syncDir(path.dirname(new_path) orelse ".");
}

/// Read all bytes from an opened file with allocator.
/// Replacement for `std.fs.File.readToEndAlloc`.
pub fn readToEndAlloc(file: File, allocator: std.mem.Allocator, max_bytes: usize) ![]u8 {
    const file_size = try file.length(io());
    if (file_size > max_bytes) return error.FileTooBig;
    const buf = try allocator.alloc(u8, @intCast(file_size));
    errdefer allocator.free(buf);
    var read_total: usize = 0;
    while (read_total < buf.len) {
        const n = try file.readPositional(io(), &.{buf[read_total..]}, read_total);
        if (n == 0) break;
        read_total += n;
    }
    return buf[0..read_total];
}

/// Read up to `buffer.len` bytes at `offset`, leaving the file position
/// alone; fewer only at the end of the file.
pub fn readAt(file: File, buffer: []u8, offset: u64) !usize {
    return file.readPositionalAll(io(), buffer, offset);
}

/// Read up to `buffer.len` bytes from an opened file at the current position.
/// Advances the file's position (sequential read). Returns total bytes read,
/// which may be less than `buffer.len` on EOF.
pub fn readAll(file: File, buffer: []u8) !usize {
    var read_total: usize = 0;
    while (read_total < buffer.len) {
        const n = file.readStreaming(io(), &.{buffer[read_total..]}) catch |err| switch (err) {
            error.EndOfStream => break,
            else => |e| return e,
        };
        if (n == 0) break;
        read_total += n;
    }
    return read_total;
}

/// Write all of `bytes` at `offset`, leaving the file position alone.
pub fn writeAt(file: File, bytes: []const u8, offset: u64) !void {
    if (is_test) if (test_disk) |d| d.writing(file, offset, bytes.len) catch @panic("test disk");
    return file.writePositionalAll(io(), bytes, offset);
}

/// Cut or extend a file to `len` bytes.
pub fn setLength(file: File, len: u64) !void {
    if (is_test) if (test_disk) |d| d.resizing(file) catch @panic("test disk");
    return file.setLength(io(), len);
}

/// Write all bytes to an opened file.
pub fn writeAll(file: File, bytes: []const u8) !void {
    if (is_test) if (test_disk) |d| d.writing(file, 0, null) catch @panic("test disk");
    return file.writeStreamingAll(io(), bytes);
}

/// Get file size (replacement for `file.stat().size`). Uses the process-wide Io.
pub fn fileLength(file: File) !u64 {
    return file.length(@import("io.zig").instance());
}

/// Sync file contents to disk.
pub fn sync(file: File) !void {
    if (is_test) if (test_disk) |d| try d.syncing(file);
    try file.sync(@import("io.zig").instance());
    if (is_test) if (test_disk) |d| d.synced(file) catch @panic("test disk");
    _ = file_syncs.fetchAdd(1, .monotonic);
}

/// Successful file fsyncs by `sync`, for tests, as `dir_syncs` is.
pub var file_syncs: std.atomic.Value(u64) = .init(0);

/// Stat a file via its handle.
pub fn statHandle(file: File) !File.Stat {
    return file.stat(@import("io.zig").instance());
}

/// Read up to `buf.len` bytes from current file position.
pub fn readBytes(file: File, buf: []u8) !usize {
    return readAll(file, buf);
}

test "syncDir, renameDurable and makePathDurable sync a directory, and a missing one is an error" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var buf: [max_path_bytes]u8 = undefined;
    const len = try tmp.dir.realPathFile(io(), ".", &buf);
    const dir_path = buf[0..len];

    const before = dir_syncs.load(.monotonic);
    try syncDir(dir_path);
    try std.testing.expectEqual(before + 1, dir_syncs.load(.monotonic));

    var a_buf: [max_path_bytes]u8 = undefined;
    var b_buf: [max_path_bytes]u8 = undefined;
    const a = try std.fmt.bufPrint(&a_buf, "{s}/a", .{dir_path});
    const b = try std.fmt.bufPrint(&b_buf, "{s}/b", .{dir_path});
    closeFile(try createFile(a, .{}));
    try renameDurable(a, b);
    try std.testing.expectEqual(before + 2, dir_syncs.load(.monotonic));
    try access(b, .{});

    var d_buf: [max_path_bytes]u8 = undefined;
    const d = try std.fmt.bufPrint(&d_buf, "{s}/d", .{dir_path});
    try makePathDurable(d);
    try std.testing.expectEqual(before + 3, dir_syncs.load(.monotonic));

    var gone_buf: [max_path_bytes]u8 = undefined;
    const gone = try std.fmt.bufPrint(&gone_buf, "{s}/missing", .{dir_path});
    try std.testing.expectError(error.FileNotFound, syncDir(gone));
    try std.testing.expectEqual(before + 3, dir_syncs.load(.monotonic));
}

test "makePathDurable syncs the parent only for a directory it created, so a parent it cannot read is fine on restart" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var buf: [max_path_bytes]u8 = undefined;
    const len = try tmp.dir.realPathFile(io(), ".", &buf);
    var p_buf: [max_path_bytes]u8 = undefined;
    const parent = try std.fmt.bufPrint(&p_buf, "{s}/parent", .{buf[0..len]});
    var c_buf: [max_path_bytes]u8 = undefined;
    const child = try std.fmt.bufPrint(&c_buf, "{s}/data", .{parent});

    const before = dir_syncs.load(.monotonic);
    try makePath(parent);
    try makePathDurable(child);
    try std.testing.expectEqual(before + 1, dir_syncs.load(.monotonic));

    // Write and search, but no read: opening it to sync would be refused.
    const parent_z = try std.testing.allocator.dupeSentinel(u8, parent, 0);
    defer std.testing.allocator.free(parent_z);
    try std.testing.expectEqual(@as(c_int, 0), std.c.chmod(parent_z, 0o311));
    defer _ = std.c.chmod(parent_z, 0o700);
    try makePathDurable(child);
    try std.testing.expectEqual(before + 1, dir_syncs.load(.monotonic));
}

/// A path's own identity and owner, not following a symlink: what
/// `std.Io` doesn't report.
pub const Meta = struct {
    dev: u64,
    ino: u64,
    mode: u32,
    uid: u32,
    /// When the inode last changed, in ns. A file system may give a new
    /// file a deleted one's inode number (tmpfs does), so the number alone
    /// doesn't say a file is still the one seen.
    ctime_ns: i128,
    size: u64 = 0,

    pub const IFMT: u32 = 0o170000;
    pub const IFREG: u32 = 0o100000;
    pub const IFDIR: u32 = 0o040000;
    pub const IFSOCK: u32 = 0o140000;
    pub const ISVTX: u32 = 0o1000;

    pub fn isSocket(self: Meta) bool {
        return self.mode & IFMT == IFSOCK;
    }

    pub fn same(self: Meta, other: Meta) bool {
        return self.dev == other.dev and self.ino == other.ino and self.ctime_ns == other.ctime_ns;
    }
};

/// `path`'s Meta, or null when nothing is there. A symlink is itself.
pub fn lstatMeta(at: [*:0]const u8) error{Unexpected}!?Meta {
    return metaAt(at, true);
}

/// `path`'s Meta, or null when nothing is there. A symlink is what it names.
pub fn statMeta(at: [*:0]const u8) error{Unexpected}!?Meta {
    return metaAt(at, false);
}

fn metaAt(at: [*:0]const u8, nofollow: bool) error{Unexpected}!?Meta {
    const builtin = @import("builtin");
    if (builtin.os.tag == .linux) {
        const linux = std.os.linux;
        var buf: linux.Statx = undefined;
        if (std.c.statx(std.c.AT.FDCWD, at, if (nofollow) std.c.AT.SYMLINK_NOFOLLOW else 0, STATX_WANT, &buf) != 0) {
            return if (std.posix.errno(@as(c_int, -1)) == .NOENT) null else error.Unexpected;
        }
        return ofStatx(&buf);
    }
    var st: std.c.Stat = undefined;
    if (std.c.fstatat(std.c.AT.FDCWD, at, &st, if (nofollow) std.c.AT.SYMLINK_NOFOLLOW else 0) != 0) {
        return if (std.posix.errno(@as(c_int, -1)) == .NOENT) null else error.Unexpected;
    }
    return ofStat(&st);
}

/// An open descriptor's Meta: of the file itself, whatever its name points
/// at by now.
pub fn fdMeta(fd: std.c.fd_t) error{ SystemResources, Unexpected }!Meta {
    const builtin = @import("builtin");
    if (builtin.os.tag == .linux) {
        var buf: std.os.linux.Statx = undefined;
        if (std.c.statx(fd, "", std.c.AT.EMPTY_PATH, STATX_WANT, &buf) != 0) return fdMetaFailed();
        return ofStatx(&buf);
    }
    var st: std.c.Stat = undefined;
    if (std.c.fstat(fd, &st) != 0) return fdMetaFailed();
    return ofStat(&st);
}

/// Out of memory says nothing about the file; a caller may try again.
fn fdMetaFailed() error{ SystemResources, Unexpected } {
    return if (std.posix.errno(@as(c_int, -1)) == .NOMEM) error.SystemResources else error.Unexpected;
}

const STATX_WANT: std.os.linux.STATX = .{ .TYPE = true, .MODE = true, .UID = true, .INO = true, .CTIME = true, .SIZE = true };

fn ofStatx(buf: *const std.os.linux.Statx) Meta {
    return .{ .dev = (@as(u64, buf.dev_major) << 32) | buf.dev_minor, .ino = buf.ino, .mode = buf.mode, .uid = buf.uid, .ctime_ns = @as(i128, buf.ctime.sec) * std.time.ns_per_s + buf.ctime.nsec, .size = buf.size };
}

fn ofStat(st: *const std.c.Stat) Meta {
    const ct = st.ctime();
    return .{ .dev = @intCast(st.dev), .ino = @intCast(st.ino), .mode = @intCast(st.mode), .uid = @intCast(st.uid), .ctime_ns = @as(i128, ct.sec) * std.time.ns_per_s + ct.nsec, .size = @intCast(st.size) };
}

/// Why a file holding a secret can't be trusted, or null when it can: a
/// regular file this user owns that nobody else may open.
pub fn secretFileUnsafe(m: Meta, euid: u32) ?[]const u8 {
    if (m.mode & Meta.IFMT != Meta.IFREG) return NOT_REGULAR;
    if (m.uid != euid) return NOT_MINE;
    if (m.mode & 0o077 != 0) return NOT_PRIVATE;
    return null;
}

pub const OwnerRead = union(enum) {
    /// The file's bytes, in the caller's buffer.
    bytes: []const u8,
    absent,
    /// Not read, and why.
    unsafe: []const u8,
};

/// How to put right what `secretFileUnsafe` or a link refused, in words
/// for the one `why` names.
pub fn secretFix(why: []const u8) []const u8 {
    if (std.mem.eql(u8, why, NOT_MINE)) return "make it owned by the user the server runs as (chown)";
    if (std.mem.eql(u8, why, NOT_PRIVATE)) return "make it one only its owner can read (chmod 600)";
    if (std.mem.eql(u8, why, IS_LINK)) return "put the file itself there, not a link to it";
    return "put a regular file there";
}

const NOT_REGULAR = "is not a regular file";
const NOT_MINE = "is owned by another user";
const NOT_PRIVATE = "can be opened by its group or by other users";
const IS_LINK = "is a link";

/// Read the secret in `sub_path` into `buf`: only from a file that
/// `secretFileUnsafe` passes, judged by the open file, and never through a
/// link. A file that fills `buf` is longer than any secret it is sized for.
pub fn readOwner(sub_path: []const u8, buf: []u8) error{ ReadFailed, NameTooLong }!OwnerRead {
    const path_z = std.posix.toPosixPath(sub_path) catch return error.NameTooLong;
    // Nonblocking, or opening a pipe would wait for a writer.
    const fd = std.c.open(&path_z, .{ .ACCMODE = .RDONLY, .NOFOLLOW = true, .CLOEXEC = true, .NONBLOCK = true });
    if (fd < 0) return switch (std.posix.errno(fd)) {
        .NOENT => .absent,
        .LOOP => .{ .unsafe = IS_LINK },
        else => error.ReadFailed,
    };
    defer _ = std.c.close(fd);
    if (secretFileUnsafe(fdMeta(fd) catch return error.ReadFailed, std.c.geteuid())) |why| return .{ .unsafe = why };
    var n: usize = 0;
    while (n < buf.len) {
        const got = std.c.read(fd, buf[n..].ptr, buf.len - n);
        if (got < 0) {
            if (std.posix.errno(got) == .INTR) continue;
            return error.ReadFailed;
        }
        if (got == 0) break;
        n += @intCast(got);
    }
    return .{ .bytes = buf[0..n] };
}

/// What `createOwnerNoReplace` writes before the file has its name.
pub const TMP_SUFFIX = ".tmp";

/// Create `sub_path` holding `bytes`, owner-only and on disk, or fail with
/// `PathAlreadyExists` and change nothing: it appears whole or not at all,
/// and never in place of a file already there. One caller at a time: a
/// half-written file a crash left beside it is removed.
pub fn createOwnerNoReplace(sub_path: []const u8, bytes: []const u8) !void {
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const tmp = std.fmt.bufPrint(&buf, "{s}" ++ TMP_SUFFIX, .{sub_path}) catch return error.NameTooLong;
    deleteFile(tmp) catch |err| if (err != error.FileNotFound) return err;
    // Exclusive: what the delete left clear, a link planted since doesn't fill.
    const file = try createFile(tmp, .{ .exclusive = true });
    defer deleteFile(tmp) catch {};
    {
        defer file.close(io());
        try file.writePositionalAll(io(), bytes, 0);
        try file.sync(io());
    }
    const tmp_z = std.posix.toPosixPath(tmp) catch return error.NameTooLong;
    const to_z = std.posix.toPosixPath(sub_path) catch return error.NameTooLong;
    // A link, not a rename: a rename would replace what is there.
    const rc = std.c.link(&tmp_z, &to_z);
    if (rc != 0) return switch (std.posix.errno(rc)) {
        .EXIST => error.PathAlreadyExists,
        .NOSPC => error.NoSpaceLeft,
        .DQUOT => error.DiskQuota,
        .ACCES, .PERM => error.AccessDenied,
        .ROFS => error.ReadOnlyFileSystem,
        else => error.LinkFailed,
    };
    try syncDir(path.dirname(sub_path) orelse ".");
}

/// Put `bytes` in `sub_path`, owner-only and on disk, in place of any file
/// there: a crash leaves the old one or the new, whole. After an error it may
/// be either. One caller at a time, as for `createOwnerNoReplace`.
pub fn replaceOwner(sub_path: []const u8, bytes: []const u8) !void {
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const tmp = std.fmt.bufPrint(&buf, "{s}" ++ TMP_SUFFIX, .{sub_path}) catch return error.NameTooLong;
    deleteFile(tmp) catch |err| if (err != error.FileNotFound) return err;
    const file = try createFile(tmp, .{ .exclusive = true });
    errdefer deleteFile(tmp) catch {};
    {
        defer file.close(io());
        try file.writePositionalAll(io(), bytes, 0);
        try file.sync(io());
    }
    try renameDurable(tmp, sub_path);
}

test "createOwnerNoReplace makes an owner-only file once, and leaves one already there and nothing beside it" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const p = try std.fmt.bufPrint(&buf, ".zig-cache/tmp/{s}/secret", .{tmp.sub_path});
    var tb: [std.fs.max_path_bytes]u8 = undefined;
    const beside = try std.fmt.bufPrint(&tb, "{s}" ++ TMP_SUFFIX, .{p});
    var rb: [64]u8 = undefined;

    try std.testing.expectEqual(OwnerRead.absent, try readOwner(p, &rb));
    // What a crash mid-write left.
    (try createFile(beside, .{})).close(io());
    const syncs = dir_syncs.load(.monotonic);
    try createOwnerNoReplace(p, "one");
    try std.testing.expectEqual(syncs + 1, dir_syncs.load(.monotonic));
    try std.testing.expectEqual(@as(u32, 0o600), try modeOf(p));
    try std.testing.expectError(error.PathAlreadyExists, createOwnerNoReplace(p, "two"));
    try std.testing.expectEqualStrings("one", (try readOwner(p, &rb)).bytes);
    try std.testing.expectError(error.FileNotFound, access(beside, .{}));
}

test "readOwner reads only a regular file of this user's that nobody else can open, and no link" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const p = try std.fmt.bufPrint(&buf, ".zig-cache/tmp/{s}/secret", .{tmp.sub_path});
    var lb: [std.fs.max_path_bytes]u8 = undefined;
    const l = try std.fmt.bufPrint(&lb, ".zig-cache/tmp/{s}/link", .{tmp.sub_path});
    const p_z = try std.posix.toPosixPath(p);
    const l_z = try std.posix.toPosixPath(l);
    var rb: [64]u8 = undefined;
    try createOwnerNoReplace(p, "one");
    try std.testing.expectEqual(@as(c_int, 0), std.c.symlink("secret", &l_z));
    try std.testing.expectEqualStrings("is a link", (try readOwner(l, &rb)).unsafe);
    try std.testing.expectEqual(@as(c_int, 0), std.c.chmod(&p_z, 0o640));
    try std.testing.expect((try readOwner(p, &rb)) == .unsafe);
    const me: Meta = .{ .dev = 1, .ino = 1, .mode = Meta.IFREG | 0o600, .uid = 501, .ctime_ns = 0 };
    try std.testing.expect(secretFileUnsafe(me, 501) == null);
    try std.testing.expect(secretFileUnsafe(me, 502) != null);
    try std.testing.expect((try readOwner(std.fs.path.dirname(p).?, &rb)) == .unsafe);
}

/// A path's permission bits.
fn modeOf(p: []const u8) !u32 {
    var buf: [std.fs.max_path_bytes:0]u8 = undefined;
    @memcpy(buf[0..p.len], p);
    buf[p.len] = 0;
    const meta = (try statMeta(&buf)) orelse return error.StatFailed;
    return meta.mode & 0o777;
}

test "createFile and makePath make owner-only files and directories unless the caller names other permissions" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var root_buf: [std.fs.max_path_bytes]u8 = undefined;
    const root = try std.fmt.bufPrint(&root_buf, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    var b: [std.fs.max_path_bytes]u8 = undefined;
    // A test process keeps its umask (022 here), so only the default can
    // make these owner-only.
    const dir = try std.fmt.bufPrint(&b, "{s}/a/b", .{root});
    try makePath(dir);
    try std.testing.expectEqual(@as(u32, 0o700), try modeOf(dir));
    var fb: [std.fs.max_path_bytes]u8 = undefined;
    const f = try std.fmt.bufPrint(&fb, "{s}/f", .{dir});
    (try createFile(f, .{})).close(io());
    try std.testing.expectEqual(@as(u32, 0o600), try modeOf(f));
    var db: [std.fs.max_path_bytes]u8 = undefined;
    const d = try std.fmt.bufPrint(&db, "{s}/durable", .{root});
    try makePathDurable(d);
    try std.testing.expectEqual(@as(u32, 0o700), try modeOf(d));
    // A caller that names its permissions gets them.
    var gb: [std.fs.max_path_bytes]u8 = undefined;
    const g = try std.fmt.bufPrint(&gb, "{s}/shared", .{root});
    (try createFile(g, .{ .permissions = .fromMode(0o644) })).close(io());
    try std.testing.expectEqual(@as(u32, 0o644), try modeOf(g));
}

test "tightenDir makes a directory others could enter owner-only, says so, and leaves an owner-only one be" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var b: [std.fs.max_path_bytes]u8 = undefined;
    const d = try std.fmt.bufPrint(&b, ".zig-cache/tmp/{s}/loose", .{tmp.sub_path});
    try makePath(d);
    var zb: [std.fs.max_path_bytes:0]u8 = undefined;
    @memcpy(zb[0..d.len], d);
    zb[d.len] = 0;
    try std.testing.expectEqual(@as(c_int, 0), std.c.chmod(&zb, 0o755));
    try std.testing.expectEqual(Tightened.made, tightenDir(d, std.c.geteuid()));
    try std.testing.expectEqual(@as(u32, 0o700), try modeOf(d));
    try std.testing.expectEqual(Tightened.already, tightenDir(d, std.c.geteuid()));
    var mb: [std.fs.max_path_bytes]u8 = undefined;
    try std.testing.expectEqual(Tightened.failed, tightenDir(try std.fmt.bufPrint(&mb, "{s}/missing", .{d}), std.c.geteuid()));
}

test "tightenDir leaves another user's open directory as it is, and counts a chmod a second read does not confirm as failed" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var b: [std.fs.max_path_bytes]u8 = undefined;
    const d = try std.fmt.bufPrint(&b, ".zig-cache/tmp/{s}/loose", .{tmp.sub_path});
    try makePath(d);
    var zb: [std.fs.max_path_bytes:0]u8 = undefined;
    @memcpy(zb[0..d.len], d);
    zb[d.len] = 0;
    try std.testing.expectEqual(@as(c_int, 0), std.c.chmod(&zb, 0o755));
    // Owned by someone else: not touched.
    try std.testing.expectEqual(Tightened.failed, tightenDir(d, std.c.geteuid() +% 1));
    try std.testing.expectEqual(@as(u32, 0o755), try modeOf(d));
    // The chmod runs, but the read after it still sees the directory open.
    const StillOpen = struct {
        fn read(at: [*:0]const u8) error{Unexpected}!?Meta {
            var m = (try statMeta(at)) orelse return null;
            m.mode |= 0o055;
            return m;
        }
    };
    try std.testing.expectEqual(Tightened.failed, tightenDirReading(d, std.c.geteuid(), StillOpen.read));
}

test "tightenOutcome counts a directory made owner-only only when a second read shows it is" {
    const dir = 0o040000;
    const open: Meta = .{ .dev = 1, .ino = 2, .mode = dir | 0o755, .uid = 501, .ctime_ns = 0 };
    var closed = open;
    closed.mode = dir | 0o700;
    try std.testing.expectEqual(Tightened.already, tightenOutcome(closed, false, null));
    try std.testing.expectEqual(Tightened.made, tightenOutcome(open, true, closed));
    // The chmod failed.
    try std.testing.expectEqual(Tightened.failed, tightenOutcome(open, false, null));
    // It reported success on a file system that doesn't keep modes.
    try std.testing.expectEqual(Tightened.failed, tightenOutcome(open, true, open));
    for ([_]u32{ 0o770, 0o707, 0o710, 0o701, 0o750, 0o705 }) |bits| {
        var still = open;
        still.mode = dir | bits;
        try std.testing.expectEqual(Tightened.failed, tightenOutcome(open, true, still));
    }
    // Neither read worked.
    try std.testing.expectEqual(Tightened.failed, tightenOutcome(null, false, null));
    try std.testing.expectEqual(Tightened.failed, tightenOutcome(open, true, null));
}

test "tightenWanted chmods only a directory open to others that this user owns, root included" {
    const dir = 0o040000;
    const open: Meta = .{ .dev = 1, .ino = 2, .mode = dir | 0o755, .uid = 501, .ctime_ns = 0 };
    try std.testing.expect(tightenWanted(open, 501));
    // Another user's directory, even to root: left as it is, and counted
    // as not made owner-only.
    try std.testing.expect(!tightenWanted(open, 502));
    try std.testing.expect(!tightenWanted(open, 0));
    try std.testing.expectEqual(Tightened.failed, tightenOutcome(open, false, null));
    var closed = open;
    closed.mode = dir | 0o700;
    try std.testing.expect(!tightenWanted(closed, 501));
    try std.testing.expect(!tightenWanted(null, 501));
}
