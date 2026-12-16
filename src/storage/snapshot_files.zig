//! A shard's snapshots on disk: `<shard dir>/snapshots/<index>/`, holding
//! that snapshot's pieces and, once all of it is on disk, its `root`.
//!
//! Every call blocks on the disk, so the shard runs them on the bulk I/O
//! thread. Each opens what it needs and closes it: nothing is held between
//! calls, and a call for a snapshot that was since deleted fails cleanly.
//!
//! The pieces are a second copy of every family, so directories are made
//! 0700 and files 0600 whatever the umask. Each path component is opened
//! from its parent's descriptor without following a link, and files are
//! created new: a link planted under `snapshots/` fails the call, and is
//! never written through.

const std = @import("std");
const stdx = @import("stdx");
const snapshot = @import("snapshot.zig");
const c = std.c;
const Allocator = std.mem.Allocator;

const log = stdx.log;

pub const Error = error{
    NotFound,
    NoSpaceLeft,
    AccessDenied,
    InputOutput,
    /// Something under `snapshots/` isn't what this module makes: a link,
    /// a file where a directory goes, a directory inside a snapshot.
    NotOurs,
    /// A snapshot with a root is already at this index.
    AlreadyRooted,
    Corrupt,
    OutOfMemory,
    Unexpected,
};

const DIR_MODE: c.mode_t = 0o700;
const FILE_MODE: c.mode_t = 0o600;

fn failed() Error {
    return errorOf(std.posix.errno(@as(c_int, -1)));
}

fn errorOf(e: std.posix.E) Error {
    return switch (e) {
        .NOENT => error.NotFound,
        .NOSPC, .DQUOT => error.NoSpaceLeft,
        .ACCES, .PERM, .ROFS => error.AccessDenied,
        .IO => error.InputOutput,
        .LOOP, .NOTDIR, .MLINK, .EXIST, .ISDIR, .NOTEMPTY => error.NotOurs,
        .NOMEM => error.OutOfMemory,
        else => error.Unexpected,
    };
}

fn openDirAt(at: c.fd_t, name: [*:0]const u8) Error!c.fd_t {
    const fd = c.openat(at, name, c.O{ .ACCMODE = .RDONLY, .DIRECTORY = true, .NOFOLLOW = true, .CLOEXEC = true });
    return if (fd < 0) failed() else fd;
}

/// `name` under `at`, made owner-only if it wasn't there, and made
/// owner-only if it was. Whether it was made.
fn makeDirAt(at: c.fd_t, name: [*:0]const u8, made: *bool) Error!c.fd_t {
    made.* = c.mkdirat(at, name, DIR_MODE) == 0;
    if (!made.* and std.posix.errno(@as(c_int, -1)) != .EXIST) return failed();
    const fd = try openDirAt(at, name);
    errdefer _ = c.close(fd);
    // The umask may have taken more than group and other; an existing
    // directory may give them access.
    if (c.fchmod(fd, DIR_MODE) != 0) return failed();
    return fd;
}

/// What reached the disk, as a test reads it back: the order of these is
/// what makes a root that can be read a snapshot that is whole.
pub const Step = enum {
    piece_synced,
    /// The snapshot's own directory, `<index>/`.
    snapshot_dir_synced,
    root_tmp_synced,
    root_renamed,
    /// `snapshots/`.
    snapshots_dir_synced,
    shard_dir_synced,
    snapshot_removed,
};

/// Tests only: where each step is noted as it happens.
pub var test_steps: ?*std.ArrayListUnmanaged(Step) = null;

fn did(step: Step) void {
    if (!@import("builtin").is_test) return;
    const steps = test_steps orelse return;
    steps.append(std.testing.allocator, step) catch @panic("out of memory noting a step");
}

fn sync(fd: c.fd_t, what: Step) Error!void {
    while (c.fsync(fd) != 0) {
        if (std.posix.errno(@as(c_int, -1)) != .INTR) return failed();
    }
    did(what);
}

fn writeAll(fd: c.fd_t, bytes: []const u8) Error!void {
    var at: usize = 0;
    while (at < bytes.len) {
        const n = c.write(fd, bytes[at..].ptr, bytes.len - at);
        if (n < 0) {
            if (std.posix.errno(@as(c_int, -1)) == .INTR) continue;
            return failed();
        }
        at += @intCast(n);
    }
}

/// A new file `name` under `dir` holding `parts`, on disk when this
/// returns. Never an existing file, never through a link.
fn putFile(dir: c.fd_t, name: [*:0]const u8, parts: []const []const u8, what: Step) Error!void {
    const fd = c.openat(dir, name, c.O{ .ACCMODE = .WRONLY, .CREAT = true, .EXCL = true, .NOFOLLOW = true, .CLOEXEC = true }, FILE_MODE);
    if (fd < 0) return failed();
    defer _ = c.close(fd);
    if (c.fchmod(fd, FILE_MODE) != 0) return failed();
    for (parts) |p| try writeAll(fd, p);
    try sync(fd, what);
}

/// The whole of `name` under `dir`, which must be exactly `len` bytes.
fn readFile(a: Allocator, dir: c.fd_t, name: [*:0]const u8, len: usize) Error![]u8 {
    const fd = c.openat(dir, name, c.O{ .ACCMODE = .RDONLY, .NOFOLLOW = true, .CLOEXEC = true });
    if (fd < 0) return failed();
    defer _ = c.close(fd);
    // One byte more than expected, so a longer file shows.
    const buf = try a.alloc(u8, len + 1);
    errdefer a.free(buf);
    var at: usize = 0;
    while (at < buf.len) {
        const n = c.read(fd, buf[at..].ptr, buf.len - at);
        if (n < 0) {
            if (std.posix.errno(@as(c_int, -1)) == .INTR) continue;
            return failed();
        }
        if (n == 0) break;
        at += @intCast(n);
    }
    if (at != len) return error.Corrupt;
    return buf;
}

/// A shard's directory and its `snapshots/`, open for one call.
const Open = struct {
    shard: c.fd_t,
    snaps: c.fd_t,

    fn init(shard_dir: []const u8, make: bool) Error!Open {
        var z: [std.fs.max_path_bytes:0]u8 = undefined;
        if (shard_dir.len >= z.len) return error.Unexpected;
        @memcpy(z[0..shard_dir.len], shard_dir);
        z[shard_dir.len] = 0;
        // The shard's own directory is the operator's to place: a link in
        // its path is theirs. This one open follows links and relies on
        // the data directory being owner-only; everything under it is
        // opened from its parent and follows none.
        const shard = c.openat(c.AT.FDCWD, &z, c.O{ .ACCMODE = .RDONLY, .DIRECTORY = true, .CLOEXEC = true });
        if (shard < 0) return failed();
        errdefer _ = c.close(shard);
        if (!make) return .{ .shard = shard, .snaps = try openDirAt(shard, snapshot.DIR) };
        var made = false;
        const snaps = try makeDirAt(shard, snapshot.DIR, &made);
        errdefer _ = c.close(snaps);
        if (made) try sync(shard, .shard_dir_synced);
        return .{ .shard = shard, .snaps = snaps };
    }

    fn deinit(self: Open) void {
        _ = c.close(self.snaps);
        _ = c.close(self.shard);
    }
};

/// A snapshot's files, a pass at a time: `removeAt` lists and unlinks until
/// a pass finds none.
const PASS = 256;

/// Deletes the snapshot directory `name` and what this module put in it,
/// its root first: stopped part-way, what is left names nothing. Not there
/// is done.
fn removeAt(snaps: c.fd_t, name: [*:0]const u8) Error!void {
    const dir = openDirAt(snaps, name) catch |err| return if (err == error.NotFound) {} else err;
    defer _ = c.close(dir);
    for ([_][*:0]const u8{ snapshot.ROOT, snapshot.ROOT_TMP }) |f| {
        if (c.unlinkat(dir, f, 0) != 0 and std.posix.errno(@as(c_int, -1)) != .NOENT) return failed();
    }
    const io = stdx.io.instance();
    while (true) {
        var names: [PASS][snapshot.PIECE_NAME_LEN + 1]u8 = undefined;
        var n: usize = 0;
        {
            // Its own descriptor each pass: a listing starts from the top.
            const again = try openDirAt(dir, ".");
            defer _ = c.close(again);
            const d: stdx.fs.Dir = .{ .handle = again };
            var it = d.iterate();
            while (n < PASS) {
                const de = (it.next(io) catch return error.InputOutput) orelse break;
                // Only names this module gives a file: anything else was
                // put here by someone else, and the rmdir below says so.
                if (de.name.len != snapshot.PIECE_NAME_LEN) continue;
                @memcpy(names[n][0..de.name.len], de.name);
                names[n][de.name.len] = 0;
                n += 1;
            }
        }
        if (n == 0) break;
        for (names[0..n]) |*nm| {
            if (c.unlinkat(dir, @ptrCast(nm), 0) != 0 and std.posix.errno(@as(c_int, -1)) != .NOENT) return failed();
        }
    }
    if (c.unlinkat(snaps, name, c.AT.REMOVEDIR) != 0 and std.posix.errno(@as(c_int, -1)) != .NOENT) return failed();
}

/// The snapshots under `snaps`, by index, and whether each has a root.
const Listed = struct { s: u64, rooted: bool };

/// Tests only: the root's open fails with this.
pub var test_root_open: ?std.posix.E = null;

/// Whether the snapshot in `dir` has a root. Only a root that isn't there
/// is none: one that can't be opened for any other reason (no descriptors
/// left, a failing disk) stops the caller, which would otherwise delete a
/// whole snapshot as one left without a root.
fn hasRoot(dir: c.fd_t) Error!bool {
    var e: std.posix.E = .SUCCESS;
    if (@import("builtin").is_test and test_root_open != null) {
        e = test_root_open.?;
    } else {
        const root = c.openat(dir, snapshot.ROOT, c.O{ .ACCMODE = .RDONLY, .NOFOLLOW = true, .CLOEXEC = true });
        if (root >= 0) {
            _ = c.close(root);
            return true;
        }
        e = std.posix.errno(@as(c_int, -1));
    }
    return if (e == .NOENT) false else errorOf(e);
}

fn list(a: Allocator, snaps: c.fd_t) Error![]Listed {
    var out: std.ArrayListUnmanaged(Listed) = .empty;
    errdefer out.deinit(a);
    const again = try openDirAt(snaps, ".");
    defer _ = c.close(again);
    const d: stdx.fs.Dir = .{ .handle = again };
    var it = d.iterate();
    const io = stdx.io.instance();
    while (it.next(io) catch return error.InputOutput) |de| {
        const s = snapshot.parseDirName(de.name) orelse continue;
        var nb: [snapshot.DIR_NAME_LEN + 1]u8 = undefined;
        const dir = openDirAt(snaps, snapshot.dirName(&nb, s)) catch continue;
        defer _ = c.close(dir);
        try out.append(a, .{ .s = s, .rooted = try hasRoot(dir) });
    }
    std.mem.sort(Listed, out.items, {}, struct {
        fn lt(_: void, x: Listed, y: Listed) bool {
            return x.s < y.s;
        }
    }.lt);
    return out.toOwnedSlice(a);
}

/// `removeAt` for a directory a new snapshot needs gone. One it can't
/// remove stops every snapshot on the shard, so the line names it.
fn clear(snaps: c.fd_t, shard_dir: []const u8, name: [:0]const u8) Error!void {
    removeAt(snaps, name) catch |err| {
        if (err == error.NotOurs) log.err("{s}/{s}/{s} holds something a snapshot didn't put there, and can't be removed; no snapshot is written on this shard until it is. Look at what it holds and remove the directory by hand", .{ shard_dir, snapshot.DIR, name });
        return err;
    };
}

/// Before a snapshot at `s` writes its first piece: its directory, empty,
/// and no other left without a root. A crash between a snapshot's pieces
/// and its root leaves such a directory, which nothing names.
pub fn begin(a: Allocator, shard_dir: []const u8, s: u64) Error!void {
    const o = try Open.init(shard_dir, true);
    defer o.deinit();
    var nb: [snapshot.DIR_NAME_LEN + 1]u8 = undefined;
    const name = snapshot.dirName(&nb, s);
    // Listed before anything is deleted: a listing that fails deletes
    // nothing.
    const listed = try list(a, o.snaps);
    defer a.free(listed);
    // A root already at this index is not this process's: it wrote none
    // here. Either a replay reached a bar it had a snapshot of, or the log
    // lost entries and grew back to the same index. It may hold what the
    // log no longer does, so it is kept and this snapshot is not taken.
    for (listed) |l| {
        if (l.s == s and l.rooted) return error.AlreadyRooted;
    }
    for (listed) |l| {
        if (l.rooted) continue;
        var ob: [snapshot.DIR_NAME_LEN + 1]u8 = undefined;
        try clear(o.snaps, shard_dir, snapshot.dirName(&ob, l.s));
    }
    var made = false;
    const dir = try makeDirAt(o.snaps, name, &made);
    _ = c.close(dir);
    if (!made) return error.NotOurs;
    try sync(o.snaps, .snapshots_dir_synced);
}

/// Piece `number` of the snapshot at `s`, on disk when this returns.
pub fn writePiece(shard_dir: []const u8, shard_id: u16, s: u64, number: u32, body: []const u8) Error!void {
    const o = try Open.init(shard_dir, false);
    defer o.deinit();
    var nb: [snapshot.DIR_NAME_LEN + 1]u8 = undefined;
    const dir = try openDirAt(o.snaps, snapshot.dirName(&nb, s));
    defer _ = c.close(dir);
    // Its begin refused a directory that has a root: nothing is added to
    // one, whatever piece numbers it lacks.
    if (try hasRoot(dir)) return error.AlreadyRooted;
    var pb: [snapshot.PIECE_NAME_LEN + 1]u8 = undefined;
    const header = snapshot.pieceHeader(shard_id, s, number, body);
    try putFile(dir, snapshot.pieceName(&pb, number), &.{ &header, body }, .piece_synced);
}

/// Where a test stops `writeRoot`, as a crash there would.
pub const StopAt = enum { never, before_rename, before_dir_sync, before_retire };

/// A root's pieces being read back before the root is written: each piece
/// in order by `checkPiece`, then `putRoot`. Heap-held: the verifier points
/// at its root.
pub const Check = struct {
    arena: std.heap.ArenaAllocator,
    root: snapshot.Root,
    verifier: snapshot.Verifier,
    /// The piece `checkPiece` takes next; past the last, every one passed.
    next: u32 = 0,
    /// Set by `putRoot`: the snapshots with a root above this one's index,
    /// which it left as they were.
    above: u32 = 0,

    pub fn create(a: Allocator, root_bytes: []const u8) Error!*Check {
        const self = try a.create(Check);
        errdefer a.destroy(self);
        self.arena = std.heap.ArenaAllocator.init(a);
        errdefer self.arena.deinit();
        self.root = try snapshot.decodeRoot(self.arena.allocator(), root_bytes);
        self.verifier = .{ .root = &self.root };
        self.next = 0;
        self.above = 0;
        return self;
    }

    pub fn destroy(self: *Check, a: Allocator) void {
        self.verifier.deinit(a);
        self.arena.deinit();
        a.destroy(self);
    }
};

/// Reads piece `number` back and checks it against the root. Pieces go in
/// order; one out of turn, as after one that failed, is refused.
pub fn checkPiece(a: Allocator, shard_dir: []const u8, check: *Check, number: u32) Error!void {
    if (number != check.next or number >= check.root.pieces.len) return error.Corrupt;
    const ref = check.root.pieces[number];
    if (ref.len > std.math.maxInt(usize) - snapshot.PIECE_HEADER - 1) return error.Corrupt;
    const o = try Open.init(shard_dir, false);
    defer o.deinit();
    var nb: [snapshot.DIR_NAME_LEN + 1]u8 = undefined;
    const dir = try openDirAt(o.snaps, snapshot.dirName(&nb, check.root.s));
    defer _ = c.close(dir);
    var pb: [snapshot.PIECE_NAME_LEN + 1]u8 = undefined;
    const file = try readFile(a, dir, snapshot.pieceName(&pb, number), snapshot.PIECE_HEADER + @as(usize, @intCast(ref.len)));
    defer a.free(file);
    try check.verifier.feed(a, try snapshot.pieceBody(&check.root, number, file[0 .. file.len - 1]));
    check.next = number + 1;
}

/// Makes the snapshot at `root.s` count: reads its pieces back and checks
/// them against the root, then writes the root, and only then deletes
/// older snapshots, keeping the one before it.
pub fn writeRoot(a: Allocator, shard_dir: []const u8, root_bytes: []const u8, stop: StopAt) Error!void {
    const check = try Check.create(a, root_bytes);
    defer check.destroy(a);
    for (0..check.root.pieces.len) |i| try checkPiece(a, shard_dir, check, @intCast(i));
    return putRoot(a, shard_dir, check, root_bytes, stop);
}

/// Writes the root whose every piece `check` passed, and deletes older
/// snapshots, keeping the one before it. One above it is never deleted.
/// Refused when a piece is unchecked.
///
/// The root goes down under another name and is renamed once it is on
/// disk, and its directory is synced after: a root that can be read is
/// whole, and names pieces that are all on disk.
pub fn putRoot(a: Allocator, shard_dir: []const u8, check: *Check, root_bytes: []const u8, stop: StopAt) Error!void {
    if (check.next != check.root.pieces.len) return error.Corrupt;
    try check.verifier.finish();
    const root = &check.root;
    const o = try Open.init(shard_dir, false);
    defer o.deinit();
    var nb: [snapshot.DIR_NAME_LEN + 1]u8 = undefined;
    const dir = try openDirAt(o.snaps, snapshot.dirName(&nb, root.s));
    defer _ = c.close(dir);

    // The pieces' names, on disk before the root that names them: the
    // read-back above went through the page cache, and a root must never
    // outlive a piece's directory entry.
    try sync(dir, .snapshot_dir_synced);
    // One left by a crash mid-write.
    if (c.unlinkat(dir, snapshot.ROOT_TMP, 0) != 0 and std.posix.errno(@as(c_int, -1)) != .NOENT) return failed();
    try putFile(dir, snapshot.ROOT_TMP, &.{root_bytes}, .root_tmp_synced);
    if (stop == .before_rename) return;
    if (c.renameat(dir, snapshot.ROOT_TMP, dir, snapshot.ROOT) != 0) return failed();
    did(.root_renamed);
    if (stop == .before_dir_sync) return;
    try sync(dir, .snapshot_dir_synced);
    try sync(o.snaps, .snapshots_dir_synced);
    if (stop == .before_retire) return;

    // The two newest with a root stay: this one and the one before it.
    // After this one's root is on disk, never before.
    const listed = try list(a, o.snaps);
    defer a.free(listed);
    var kept: u32 = 0;
    var above: u32 = 0;
    var i = listed.len;
    while (i > 0) {
        i -= 1;
        const l = listed[i];
        // A root above this one is of a log that reached further than this
        // one's does now. A root is written only once its log is on disk,
        // so the log lost entries it had: that root may be the only copy
        // of what they did. Left for an operator; never one of the two.
        if (l.rooted and l.s > root.s) {
            above += 1;
            continue;
        }
        if (l.rooted and kept < 2) {
            kept += 1;
            continue;
        }
        var ob: [snapshot.DIR_NAME_LEN + 1]u8 = undefined;
        if (removeAt(o.snaps, snapshot.dirName(&ob, l.s))) {
            did(.snapshot_removed);
        } else |err| {
            // The new root stands; what is left is taken at the next one.
            log.warn("{s}: could not delete the old snapshot at {d}: {s}", .{ shard_dir, l.s, @errorName(err) });
        }
    }
    try sync(o.snaps, .snapshots_dir_synced);
    check.above = above;
}

/// Deletes every snapshot left without a root: what a crash between a
/// snapshot's pieces and its root leaves, when no snapshot begins to do
/// it. No `snapshots/` is nothing to delete. Opens no root to read it.
pub fn sweep(a: Allocator, shard_dir: []const u8) Error!void {
    const o = Open.init(shard_dir, false) catch |err| return if (err == error.NotFound) {} else err;
    defer o.deinit();
    const listed = try list(a, o.snaps);
    defer a.free(listed);
    var any = false;
    for (listed) |l| {
        if (l.rooted) continue;
        var nb: [snapshot.DIR_NAME_LEN + 1]u8 = undefined;
        try clear(o.snaps, shard_dir, snapshot.dirName(&nb, l.s));
        did(.snapshot_removed);
        any = true;
    }
    if (any) try sync(o.snaps, .snapshots_dir_synced);
}

/// Deletes the directory at `s` if it has no root: what a snapshot that
/// got none leaves. One with a root is left, whoever asks. The caller
/// can't know the root isn't another's: its own begin may never have run,
/// or its root may be on disk though the call that wrote it failed.
pub fn dropUnrooted(shard_dir: []const u8, s: u64) Error!void {
    const o = Open.init(shard_dir, false) catch |err| return if (err == error.NotFound) {} else err;
    defer o.deinit();
    var nb: [snapshot.DIR_NAME_LEN + 1]u8 = undefined;
    const name = snapshot.dirName(&nb, s);
    {
        const dir = openDirAt(o.snaps, name) catch |err| return if (err == error.NotFound) {} else err;
        defer _ = c.close(dir);
        if (try hasRoot(dir)) return;
    }
    try removeAt(o.snaps, name);
    did(.snapshot_removed);
    try sync(o.snaps, .snapshots_dir_synced);
}

/// Deletes every snapshot whose index is in `from..=through`, with or
/// without a root. No `snapshots/` is nothing to delete.
pub fn drop(a: Allocator, shard_dir: []const u8, from: u64, through: u64) Error!void {
    const o = Open.init(shard_dir, false) catch |err| return if (err == error.NotFound) {} else err;
    defer o.deinit();
    const listed = try list(a, o.snaps);
    defer a.free(listed);
    for (listed) |l| {
        if (l.s < from or l.s > through) continue;
        var nb: [snapshot.DIR_NAME_LEN + 1]u8 = undefined;
        try removeAt(o.snaps, snapshot.dirName(&nb, l.s));
        did(.snapshot_removed);
    }
    try sync(o.snaps, .snapshots_dir_synced);
}

// ═══════════════════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════════════════

const testing = std.testing;
const store_mod = @import("../contract/store.zig");
const checksum_mod = @import("../util/checksum.zig");

const TestDir = struct {
    tmp: testing.TmpDir,
    path: []const u8,

    fn init() !TestDir {
        var tmp = testing.tmpDir(.{});
        errdefer tmp.cleanup();
        return .{ .tmp = tmp, .path = try stdx.fs.dirRealpathAlloc(tmp.dir, testing.allocator, ".") };
    }

    fn deinit(self: *TestDir) void {
        testing.allocator.free(self.path);
        self.tmp.cleanup();
    }

    fn z(self: *const TestDir, buf: *[std.fs.max_path_bytes:0]u8, comptime fmt: []const u8, args: anytype) ![:0]const u8 {
        return std.fmt.bufPrintSentinel(buf, "{s}/" ++ fmt, .{self.path} ++ args, 0);
    }

    fn mode(self: *const TestDir, comptime fmt: []const u8, args: anytype) !?u32 {
        var buf: [std.fs.max_path_bytes:0]u8 = undefined;
        const meta = (try stdx.fs.lstatMeta(try self.z(&buf, fmt, args))) orelse return null;
        return meta.mode & 0o777;
    }

    fn exists(self: *const TestDir, comptime fmt: []const u8, args: anytype) !bool {
        return (try self.mode(fmt, args)) != null;
    }
};

/// A snapshot of a small store at `s`, written whole: its root's bytes.
/// `salt` varies the store, so two snapshots differ.
fn testSnapshot(td: *const TestDir, s: u64, salt: u8, stop: StopAt) ![]u8 {
    const a = testing.allocator;
    var store = store_mod.Store.init(a);
    defer store.deinit();
    var kb: [16]u8 = undefined;
    var i: u32 = 0;
    while (i < 60) : (i += 1) {
        const rec = try store.allocRecord(try std.fmt.bufPrint(&kb, "k{d:0>3}", .{i}));
        const value = try a.alloc(u8, 100 + i);
        @memset(value, salt +% @as(u8, @intCast(i)));
        store.link(@intCast(4 + i % 3), rec, value);
    }
    try begin(a, td.path, s);
    var enc = snapshot.Encoder.init(a, &store);
    defer enc.deinit();
    var pieces: std.ArrayListUnmanaged(snapshot.PieceRef) = .empty;
    defer pieces.deinit(a);
    var step: snapshot.Encoder.Step = .more;
    while (step != .done) {
        var body: std.ArrayListUnmanaged(u8) = .empty;
        defer body.deinit(a);
        step = try enc.next(&body, 1500, 1500);
        if (body.items.len == 0) break;
        try writePiece(td.path, 3, s, @intCast(pieces.items.len), body.items);
        try pieces.append(a, .{ .len = body.items.len, .crc = checksum_mod.checksum(body.items) });
    }
    const root: snapshot.Root = .{
        .format = 87,
        .shard_id = 3,
        .node_id = 1,
        .s = s,
        .term = 1,
        .entry_crc = 7,
        .applied_stamp = 99,
        .last_bar = s,
        .bar_bytes = 0,
        .bar_counted_through = s,
        .bar_state_bytes = 0,
        .config_index = 0,
        .config_term = 0,
        .config = "",
        .term_runs = &.{.{ .first_index = 1, .term = 1 }},
        .log_total = 0,
        .log_bytes = &.{},
        .families = enc.sums.items,
        .pieces = pieces.items,
    };
    const bytes = try snapshot.encodeRoot(a, &root);
    errdefer a.free(bytes);
    try writeRoot(a, td.path, bytes, stop);
    return bytes;
}

test "snapshot files: a snapshot's directories are 0700 and its files 0600 whatever the umask, and the root is the bytes given" {
    var td = try TestDir.init();
    defer td.deinit();
    // A umask that would leave group and other in, and one that would take
    // the owner's own access: neither decides the modes.
    for ([_]c.mode_t{ 0o000, 0o277 }, [_]u64{ 100, 200 }) |mask, s| {
        const before = c.umask(mask);
        defer _ = c.umask(before);
        const bytes = try testSnapshot(&td, s, 1, .never);
        defer testing.allocator.free(bytes);
        try testing.expectEqual(@as(?u32, 0o700), try td.mode("snapshots", .{}));
        try testing.expectEqual(@as(?u32, 0o700), try td.mode("snapshots/{d:0>20}", .{s}));
        try testing.expectEqual(@as(?u32, 0o600), try td.mode("snapshots/{d:0>20}/root", .{s}));
        try testing.expectEqual(@as(?u32, 0o600), try td.mode("snapshots/{d:0>20}/0000000000.piece", .{s}));
        try testing.expect(!try td.exists("snapshots/{d:0>20}/root.tmp", .{s}));
        var buf: [std.fs.max_path_bytes:0]u8 = undefined;
        const back = try stdx.fs.readFileAlloc(testing.allocator, try td.z(&buf, "snapshots/{d:0>20}/root", .{s}), 1 << 20);
        defer testing.allocator.free(back);
        try testing.expectEqualSlices(u8, bytes, back);
    }
}

test "snapshot files: a snapshots directory others could enter is made owner-only when the next snapshot begins" {
    var td = try TestDir.init();
    defer td.deinit();
    var buf: [std.fs.max_path_bytes:0]u8 = undefined;
    try testing.expectEqual(@as(c_int, 0), c.mkdir(try td.z(&buf, "snapshots", .{}), 0o755));
    try testing.expectEqual(@as(c_int, 0), c.chmod(try td.z(&buf, "snapshots", .{}), 0o755));
    try begin(testing.allocator, td.path, 5);
    try testing.expectEqual(@as(?u32, 0o700), try td.mode("snapshots", .{}));
}

test "snapshot files: the two newest snapshots with a root are kept, and one is deleted only after its successor's root is on disk" {
    var td = try TestDir.init();
    defer td.deinit();
    const a = testing.allocator;
    a.free(try testSnapshot(&td, 100, 1, .never));
    a.free(try testSnapshot(&td, 200, 2, .never));
    try testing.expect(try td.exists("snapshots/{d:0>20}/root", .{@as(u64, 100)}));

    // A crash at each point of the third's root: both earlier ones intact.
    for ([_]StopAt{ .before_rename, .before_dir_sync, .before_retire }) |stop| {
        // A root the last round left is not written over: removed first,
        // as a cut of the log removes one.
        try drop(a, td.path, 300, 300);
        a.free(try testSnapshot(&td, 300, 3, stop));
        try testing.expect(try td.exists("snapshots/{d:0>20}/root", .{@as(u64, 100)}));
        try testing.expect(try td.exists("snapshots/{d:0>20}/root", .{@as(u64, 200)}));
        try testing.expect(try td.exists("snapshots/{d:0>20}/0000000000.piece", .{@as(u64, 100)}));
        try testing.expectEqual(stop != .before_rename, try td.exists("snapshots/{d:0>20}/root", .{@as(u64, 300)}));
        try testing.expectEqual(stop == .before_rename, try td.exists("snapshots/{d:0>20}/root.tmp", .{@as(u64, 300)}));
    }
    // Written through: the oldest goes, with its pieces and its directory.
    try drop(a, td.path, 300, 300);
    a.free(try testSnapshot(&td, 300, 3, .never));
    try testing.expect(!try td.exists("snapshots/{d:0>20}", .{@as(u64, 100)}));
    try testing.expect(try td.exists("snapshots/{d:0>20}/root", .{@as(u64, 200)}));
    try testing.expect(try td.exists("snapshots/{d:0>20}/root", .{@as(u64, 300)}));
}

test "snapshot files: a root above the one being written is left as it is, counted, and never one of the two kept" {
    var td = try TestDir.init();
    defer td.deinit();
    const a = testing.allocator;
    // One from a log that reached further than this one's does now.
    a.free(try testSnapshot(&td, 500, 5, .never));
    a.free(try testSnapshot(&td, 100, 1, .never));
    a.free(try testSnapshot(&td, 200, 2, .never));
    try testing.expect(try td.exists("snapshots/{d:0>20}/root", .{@as(u64, 100)}));

    const bytes = try testSnapshot(&td, 300, 3, .before_rename);
    defer a.free(bytes);
    const check = try Check.create(a, bytes);
    defer check.destroy(a);
    for (0..check.root.pieces.len) |i| try checkPiece(a, td.path, check, @intCast(i));
    try putRoot(a, td.path, check, bytes, .never);
    try testing.expectEqual(@as(u32, 1), check.above);
    // Kept: this one and the one before it. The one above took neither's
    // place, and is whole.
    try testing.expect(try td.exists("snapshots/{d:0>20}/root", .{@as(u64, 300)}));
    try testing.expect(try td.exists("snapshots/{d:0>20}/root", .{@as(u64, 200)}));
    try testing.expect(!try td.exists("snapshots/{d:0>20}", .{@as(u64, 100)}));
    try testing.expect(try td.exists("snapshots/{d:0>20}/root", .{@as(u64, 500)}));
    try testing.expect(try td.exists("snapshots/{d:0>20}/0000000000.piece", .{@as(u64, 500)}));
}

test "snapshot files: a root that can't be opened is not a missing root: the next snapshot's begin fails and deletes nothing" {
    var td = try TestDir.init();
    defer td.deinit();
    const a = testing.allocator;
    a.free(try testSnapshot(&td, 100, 1, .never));
    a.free(try testSnapshot(&td, 200, 2, .never));
    defer test_root_open = null;
    for ([_]std.posix.E{ .MFILE, .NFILE, .IO, .ACCES }) |e| {
        test_root_open = e;
        try testing.expectError(errorOf(e), begin(a, td.path, 300));
        try testing.expectError(errorOf(e), drop(a, td.path, 150, 150));
        try testing.expect(try td.exists("snapshots/{d:0>20}/root", .{@as(u64, 100)}));
        try testing.expect(try td.exists("snapshots/{d:0>20}/root", .{@as(u64, 200)}));
        try testing.expect(try td.exists("snapshots/{d:0>20}/0000000000.piece", .{@as(u64, 200)}));
    }
    // Only one that isn't there is none.
    test_root_open = .NOENT;
    try begin(a, td.path, 300);
    try testing.expect(!try td.exists("snapshots/{d:0>20}", .{@as(u64, 100)}));
    try testing.expect(!try td.exists("snapshots/{d:0>20}", .{@as(u64, 200)}));
}

test "snapshot files: a snapshot left without a root is deleted when the next begins; one with a root is not" {
    var td = try TestDir.init();
    defer td.deinit();
    const a = testing.allocator;
    a.free(try testSnapshot(&td, 100, 1, .never));
    a.free(try testSnapshot(&td, 200, 2, .before_rename));
    try testing.expect(try td.exists("snapshots/{d:0>20}/root.tmp", .{@as(u64, 200)}));
    try begin(a, td.path, 300);
    try testing.expect(!try td.exists("snapshots/{d:0>20}", .{@as(u64, 200)}));
    try testing.expect(try td.exists("snapshots/{d:0>20}/root", .{@as(u64, 100)}));
    try testing.expect(try td.exists("snapshots/{d:0>20}", .{@as(u64, 300)}));
    // Beginning again at an index left without a root starts it empty.
    try writePiece(td.path, 3, 300, 0, "left behind");
    try begin(a, td.path, 300);
    try testing.expect(try td.exists("snapshots/{d:0>20}", .{@as(u64, 300)}));
    try testing.expect(!try td.exists("snapshots/{d:0>20}/0000000000.piece", .{@as(u64, 300)}));
}

test "snapshot files: drop deletes the snapshots in its range, rooted or not, and nothing else" {
    var td = try TestDir.init();
    defer td.deinit();
    const a = testing.allocator;
    // No snapshots directory: nothing to do.
    try drop(a, td.path, 0, std.math.maxInt(u64));
    a.free(try testSnapshot(&td, 100, 1, .never));
    a.free(try testSnapshot(&td, 200, 2, .never));
    try begin(a, td.path, 300);
    try writePiece(td.path, 3, 300, 0, "x");
    try drop(a, td.path, 150, std.math.maxInt(u64));
    try testing.expect(try td.exists("snapshots/{d:0>20}/root", .{@as(u64, 100)}));
    try testing.expect(!try td.exists("snapshots/{d:0>20}", .{@as(u64, 200)}));
    try testing.expect(!try td.exists("snapshots/{d:0>20}", .{@as(u64, 300)}));
    try drop(a, td.path, 100, 100);
    try testing.expect(!try td.exists("snapshots/{d:0>20}", .{@as(u64, 100)}));
}

test "snapshot files: a root is not written over pieces that aren't its own: one changed, one missing, one longer" {
    var td = try TestDir.init();
    defer td.deinit();
    const a = testing.allocator;
    const bytes = try testSnapshot(&td, 100, 1, .before_rename);
    defer a.free(bytes);
    var buf: [std.fs.max_path_bytes:0]u8 = undefined;
    const piece = try td.z(&buf, "snapshots/{d:0>20}/0000000001.piece", .{@as(u64, 100)});
    const good = try stdx.fs.readFileAlloc(a, piece, 1 << 20);
    defer a.free(good);

    const Put = struct {
        fn put(path: [:0]const u8, parts: []const []const u8) !void {
            _ = c.unlink(path);
            const f = try stdx.fs.createFile(path, .{});
            defer stdx.fs.closeFile(f);
            for (parts) |p| try stdx.fs.writeAll(f, p);
        }
    };
    const bent = try a.dupe(u8, good);
    defer a.free(bent);
    bent[bent.len - 1] ^= 1;
    try Put.put(piece, &.{bent});
    try testing.expectError(error.Corrupt, writeRoot(a, td.path, bytes, .never));
    try Put.put(piece, &.{ good, "x" });
    try testing.expectError(error.Corrupt, writeRoot(a, td.path, bytes, .never));
    try testing.expectEqual(@as(c_int, 0), c.unlink(piece));
    try testing.expectError(error.NotFound, writeRoot(a, td.path, bytes, .never));
    try testing.expect(!try td.exists("snapshots/{d:0>20}/root", .{@as(u64, 100)}));
    try Put.put(piece, &.{good});
    try writeRoot(a, td.path, bytes, .never);
    try testing.expect(try td.exists("snapshots/{d:0>20}/root", .{@as(u64, 100)}));
}

test "snapshot files: a link planted for the snapshots directory, a snapshot's directory or a piece is refused, and nothing is written through it" {
    var td = try TestDir.init();
    defer td.deinit();
    const a = testing.allocator;
    var b1: [std.fs.max_path_bytes:0]u8 = undefined;
    var b2: [std.fs.max_path_bytes:0]u8 = undefined;
    const elsewhere = try td.z(&b1, "elsewhere", .{});
    try testing.expectEqual(@as(c_int, 0), c.mkdir(elsewhere, 0o700));

    // snapshots -> elsewhere
    const snaps = try td.z(&b2, "snapshots", .{});
    try testing.expectEqual(@as(c_int, 0), c.symlink(elsewhere, snaps));
    try testing.expectError(error.NotOurs, begin(a, td.path, 100));
    try testing.expectError(error.NotOurs, drop(a, td.path, 0, 1000));
    try testing.expect(!try td.exists("elsewhere/{d:0>20}", .{@as(u64, 100)}));
    try testing.expectEqual(@as(c_int, 0), c.unlink(snaps));

    // snapshots/<200> -> elsewhere: not entered to delete, not written into.
    try begin(a, td.path, 100);
    try testing.expectEqual(@as(c_int, 0), c.symlink(elsewhere, try td.z(&b2, "snapshots/{d:0>20}", .{@as(u64, 200)})));
    try testing.expectError(error.NotOurs, writePiece(td.path, 3, 200, 0, "body"));
    try testing.expect(!try td.exists("elsewhere/0000000000.piece", .{}));
    try testing.expectError(error.NotOurs, begin(a, td.path, 200));
    try testing.expectEqual(@as(c_int, 0), c.unlink(try td.z(&b2, "snapshots/{d:0>20}", .{@as(u64, 200)})));
    // That begin deleted 100, left without a root, before it met the link.
    try begin(a, td.path, 100);

    // A piece's name -> a file elsewhere: the piece is refused, the file untouched.
    const target = try td.z(&b1, "elsewhere/target", .{});
    {
        const f = try stdx.fs.createFile(target, .{});
        defer stdx.fs.closeFile(f);
        try stdx.fs.writeAll(f, "theirs");
    }
    try testing.expectEqual(@as(c_int, 0), c.symlink(target, try td.z(&b2, "snapshots/{d:0>20}/0000000000.piece", .{@as(u64, 100)})));
    try testing.expectError(error.NotOurs, writePiece(td.path, 3, 100, 0, "body"));
    const back = try stdx.fs.readFileAlloc(a, target, 64);
    defer a.free(back);
    try testing.expectEqualStrings("theirs", back);
    // Deleting the snapshot unlinks the link, never its target.
    try drop(a, td.path, 100, 100);
    try testing.expect(try td.exists("elsewhere/target", .{}));
}

test "snapshot files: a root's pieces are checked one a call, in order; one out of turn is refused, and no root is written while one is unchecked" {
    const a = testing.allocator;
    var td = try TestDir.init();
    defer td.deinit();
    // Pieces on disk, the root not: stopped before its rename.
    const bytes = try testSnapshot(&td, 40, 1, .before_rename);
    defer a.free(bytes);
    const check = try Check.create(a, bytes);
    defer check.destroy(a);
    try testing.expect(check.root.pieces.len >= 3);
    try testing.expectError(error.Corrupt, checkPiece(a, td.path, check, 1));
    try testing.expectError(error.Corrupt, putRoot(a, td.path, check, bytes, .never));
    try checkPiece(a, td.path, check, 0);
    try testing.expectError(error.Corrupt, checkPiece(a, td.path, check, 0));
    try testing.expectError(error.Corrupt, putRoot(a, td.path, check, bytes, .never));
    for (1..check.root.pieces.len) |n| try checkPiece(a, td.path, check, @intCast(n));
    try testing.expectError(error.Corrupt, checkPiece(a, td.path, check, @intCast(check.root.pieces.len)));
    try testing.expect(!try td.exists("snapshots/00000000000000000040/root", .{}));
    try putRoot(a, td.path, check, bytes, .never);
    try testing.expect(try td.exists("snapshots/00000000000000000040/root", .{}));
}

test "snapshot files: each piece is synced as it is written; the root goes down after its directory is synced, is synced before its rename, and its directory and snapshots/ are synced before an older snapshot is deleted" {
    const a = testing.allocator;
    var td = try TestDir.init();
    defer td.deinit();
    var steps: std.ArrayListUnmanaged(Step) = .empty;
    defer steps.deinit(a);
    test_steps = &steps;
    defer test_steps = null;

    // The first on a shard: snapshots/ is new, so the shard's directory
    // is synced for its name, then snapshots/ for the snapshot's.
    a.free(try testSnapshot(&td, 10, 1, .never));
    try testing.expectEqualSlices(Step, &.{ .shard_dir_synced, .snapshots_dir_synced }, steps.items[0..2]);
    a.free(try testSnapshot(&td, 20, 2, .never));

    // The third, whole: with two before it, it deletes the oldest.
    steps.clearRetainingCapacity();
    const bytes = try testSnapshot(&td, 30, 3, .never);
    defer a.free(bytes);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const pieces = (try snapshot.decodeRoot(arena.allocator(), bytes)).pieces.len;
    try testing.expect(pieces >= 3);
    try testing.expectEqual(Step.snapshots_dir_synced, steps.items[0]);
    for (steps.items[1 .. 1 + pieces]) |step| try testing.expectEqual(Step.piece_synced, step);
    try testing.expectEqualSlices(Step, &.{
        .snapshot_dir_synced,
        .root_tmp_synced,
        .root_renamed,
        .snapshot_dir_synced,
        .snapshots_dir_synced,
        .snapshot_removed,
        .snapshots_dir_synced,
    }, steps.items[1 + pieces ..]);
    try testing.expect(!try td.exists("snapshots/00000000000000000010", .{}));

    // A deletion is synced too.
    steps.clearRetainingCapacity();
    try drop(a, td.path, 30, 30);
    try testing.expectEqualSlices(Step, &.{ .snapshot_removed, .snapshots_dir_synced }, steps.items);
}

test "snapshot files: a directory without a root that holds something else stops the next snapshot, and stays as it was" {
    const a = testing.allocator;
    var td = try TestDir.init();
    defer td.deinit();
    try begin(a, td.path, 10);
    var buf: [std.fs.max_path_bytes:0]u8 = undefined;
    const stray = try td.z(&buf, "snapshots/00000000000000000010/notes.txt", .{});
    const fd = c.open(stray, c.O{ .ACCMODE = .WRONLY, .CREAT = true }, @as(c.mode_t, 0o600));
    try testing.expect(fd >= 0);
    _ = c.close(fd);
    try testing.expectError(error.NotOurs, begin(a, td.path, 20));
    try testing.expect(try td.exists("snapshots/00000000000000000010/notes.txt", .{}));
    try testing.expect(!try td.exists("snapshots/00000000000000000020", .{}));
}

test "snapshot files: begin at an index that already has a root takes nothing and deletes nothing, and one whose listing fails leaves what was at its own index" {
    var td = try TestDir.init();
    defer td.deinit();
    const a = testing.allocator;
    a.free(try testSnapshot(&td, 100, 1, .never));
    // Left without a root, as a killed snapshot leaves one.
    try begin(a, td.path, 150);
    try writePiece(td.path, 3, 150, 0, "left behind");

    try testing.expectError(error.AlreadyRooted, begin(a, td.path, 100));
    try testing.expectError(error.AlreadyRooted, writePiece(td.path, 3, 100, 7, "not this one's"));
    try testing.expect(try td.exists("snapshots/{d:0>20}/root", .{@as(u64, 100)}));
    try testing.expect(try td.exists("snapshots/{d:0>20}/0000000000.piece", .{@as(u64, 100)}));
    try testing.expect(!try td.exists("snapshots/{d:0>20}/0000000007.piece", .{@as(u64, 100)}));
    // Refused before anything was deleted.
    try testing.expect(try td.exists("snapshots/{d:0>20}/0000000000.piece", .{@as(u64, 150)}));

    // The listing fails: what is at the new snapshot's own index stays.
    test_root_open = .IO;
    defer test_root_open = null;
    try testing.expectError(error.InputOutput, begin(a, td.path, 150));
    try testing.expect(try td.exists("snapshots/{d:0>20}/0000000000.piece", .{@as(u64, 150)}));
    test_root_open = null;
    try begin(a, td.path, 150);
    try testing.expect(try td.exists("snapshots/{d:0>20}", .{@as(u64, 150)}));
    try testing.expect(!try td.exists("snapshots/{d:0>20}/0000000000.piece", .{@as(u64, 150)}));
}
