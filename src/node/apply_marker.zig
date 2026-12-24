//! The entry a shard was applying when the process crashed.
//!
//! An entry whose apply panics (an overflow, an out-of-bounds index in a
//! safe build) or faults panics on every replica, and again on every replay:
//! a crash loop. The panic and fault handlers (the root's `panic` and
//! `debug.handleSegfault`) call `recordCrash`, which writes the entry this
//! thread was applying to its shard's `apply.marker`. The next boot halts
//! the shard at that entry instead of applying it again.
//!
//! Only the crashing thread's own shard is named: every shard runs on its
//! own thread, and one shard's panic kills them all. A crash outside apply
//! names nothing.
//!
//! The write is one pwrite into a file opened at boot, with no fsync: a
//! crash leaves the page cache, and a power loss is not an apply bug. A
//! record cut short or never written fails its checksum and reads as none.
//!
//! The file's second record is the entry the shard is halted at, written
//! when it halts and cleared when it resumes or boots (a boot that halts
//! again writes it again). Nothing at boot reads it: it tells the offline
//! repair which entry this shard is halted at, so that repair skips only
//! that one.
//!
//! The third is the entry a lone node's shard went offline at: its own
//! apply failed here, for want of memory say, and may work at a later
//! start. It only chooses the words an operator reads. Nothing skips, stops
//! or cuts by it.

const std = @import("std");
const builtin = @import("builtin");
const build_options = @import("build_options");
const entry_mod = @import("../storage/ual/entry.zig");
const checksum = @import("../util/checksum.zig");

const log = @import("stdx").log;

pub const FILENAME = "apply.marker";

const MAGIC: u32 = 0x4d4f4c46; // "FLOM"
const RECORD_SIZE = 128;
const HALT_AT = RECORD_SIZE;
const OFFLINE_AT = 2 * RECORD_SIZE;
const BUILD_MAX = 64;

/// This build, as a crash names it. A release always builds from a clean
/// tree, so its describe tells builds apart. Two dev builds of one dirty
/// tree share a name; one retrying the other's crash is harmless, since it
/// crashes again and writes a fresh record. A build with no version (no
/// git, or an image built with the default `FLO_VERSION=dev`) is named
/// version "dev", so an upgrade between two of them halts at the entry instead of
/// retrying it.
pub const build_name: []const u8 = blk: {
    const full = std.fmt.comptimePrint("{s} zig {s} {t}", .{ build_options.version, builtin.zig_version_string, builtin.mode });
    break :blk full[0..@min(full.len, BUILD_MAX)];
};

/// This build, as a leader's halt verdict names it: 0 for a build with no
/// version, a dev or dirty one, which another build of the same name can't
/// be told apart from. Never 0 otherwise.
pub const build_hash: u64 = if (std.mem.eql(u8, build_options.version, "dev") or std.mem.endsWith(u8, build_options.version, "-dirty"))
    0
else
    @max(1, std.hash.Wyhash.hash(0, build_name));

/// A crash a marker recorded.
pub const Crash = struct {
    shard: u16,
    index: u64,
    term: u64,
    entry_crc: u32,
    build_buf: [BUILD_MAX]u8 = @splat(0),
    build_len: u8 = 0,
    /// Only of the entry a shard went offline at: why it could not apply.
    out_of_memory: bool = false,
    /// The same: the run that wrote the entry went offline at it, so it
    /// never applied here and nothing after it was acknowledged. Unset, an
    /// earlier run may have applied it, and a cut would drop good writes.
    never_applied: bool = false,

    pub fn build(self: *const Crash) []const u8 {
        return self.build_buf[0..self.build_len];
    }

    /// The entry the crash was applying: the same index, term and checksum.
    pub fn names(self: *const Crash, e: *const entry_mod.Entry) bool {
        return self.index == e.header.index and self.term == e.header.term and self.entry_crc == e.header.crc32c;
    }

    fn encode(self: *const Crash, out: *[RECORD_SIZE]u8) void {
        out.* = @splat(0);
        std.mem.writeInt(u32, out[0..4], MAGIC, .little);
        std.mem.writeInt(u16, out[8..10], self.shard, .little);
        out[10] = self.build_len;
        out[11] = @as(u8, @intFromBool(self.out_of_memory)) | @as(u8, @intFromBool(self.never_applied)) << 1;
        std.mem.writeInt(u32, out[12..16], self.entry_crc, .little);
        std.mem.writeInt(u64, out[16..24], self.index, .little);
        std.mem.writeInt(u64, out[24..32], self.term, .little);
        @memcpy(out[32..][0..BUILD_MAX], &self.build_buf);
        std.mem.writeInt(u32, out[4..8], checksum.checksum(out[8..]), .little);
    }

    fn decode(bytes: *const [RECORD_SIZE]u8) ?Crash {
        if (std.mem.readInt(u32, bytes[0..4], .little) != MAGIC) return null;
        if (std.mem.readInt(u32, bytes[4..8], .little) != checksum.checksum(bytes[8..])) return null;
        var c: Crash = .{
            .shard = std.mem.readInt(u16, bytes[8..10], .little),
            .build_len = bytes[10],
            .out_of_memory = bytes[11] & 1 != 0,
            .never_applied = bytes[11] & 2 != 0,
            .entry_crc = std.mem.readInt(u32, bytes[12..16], .little),
            .index = std.mem.readInt(u64, bytes[16..24], .little),
            .term = std.mem.readInt(u64, bytes[24..32], .little),
        };
        if (c.build_len > BUILD_MAX) return null;
        @memcpy(&c.build_buf, bytes[32..][0..BUILD_MAX]);
        return c;
    }
};

/// A shard's marker file, and the crash and the offline entry it held at
/// boot.
pub const Marker = struct {
    fd: std.posix.fd_t = -1,
    shard: u16 = 0,
    /// The crash to halt at, from this build; cleared once a different
    /// entry is found at its index.
    crashed: ?Crash = null,
    /// The entry the shard went offline at, in this run or an earlier one,
    /// until the shard gets past it.
    offline: ?Crash = null,
    /// The shard is past the entry the file still names: clearing it failed.
    clear_owed: bool = false,
    /// Only a node alone records going offline: a member is rejoined.
    lone: bool = false,

    /// Open `<shard_dir>/apply.marker` and take what it records. A crash
    /// another build recorded is cleared, so this build tries the entry
    /// again: it may carry the fix.
    ///
    /// Where it can't be opened or read, the shard may not start: a crash it
    /// records would be tried again, and the record of an entry this run gets
    /// past would stay, to suggest cutting that entry and every write
    /// acknowledged after it. `MarkerBlocked` for want of resources, which a
    /// restart may find; `MarkerUnusable` for anything else.
    pub fn open(shard_dir: []const u8, shard: u16) !Marker {
        var buf: [std.fs.max_path_bytes]u8 = undefined;
        const path = try std.fmt.bufPrintSentinel(&buf, "{s}/{s}", .{ shard_dir, FILENAME }, 0);
        const fd = std.c.open(path, .{ .ACCMODE = .RDWR, .CREAT = true, .CLOEXEC = true }, @as(std.c.mode_t, 0o600));
        if (fd < 0) return unusable(shard, "open", path);
        var m: Marker = .{ .fd = fd, .shard = shard };
        errdefer m.close();
        var recs: [3 * RECORD_SIZE]u8 = undefined;
        var n: usize = 0;
        while (n < recs.len) {
            const got = std.c.pread(fd, recs[n..].ptr, recs.len - n, @intCast(n));
            if (got < 0) return unusable(shard, "read", path);
            if (got == 0) break;
            n += @intCast(got);
        }
        m.resumed();
        if (n == recs.len) {
            if (Crash.decode(recs[OFFLINE_AT..][0..RECORD_SIZE])) |o| if (o.shard == shard) {
                m.offline = o;
            };
        } else if (n > OFFLINE_AT) {
            // Cut short in the third: it names nothing, and is made to.
            m.clear_owed = true;
            m.clearOwed();
            if (m.clear_owed) return unusable(shard, "write", path);
        }
        if (n < RECORD_SIZE) return m;
        const c = Crash.decode(recs[0..RECORD_SIZE]) orelse return m;
        if (c.shard != shard) {
            m.clear();
        } else if (!std.mem.eql(u8, c.build(), build_name)) {
            log.warn("shard {d}: entry {d} crashed build {s}; retrying it on {s}", .{ shard, c.index, c.build(), build_name });
            m.clear();
        } else {
            m.crashed = c;
        }
        return m;
    }

    fn unusable(shard: u16, what: []const u8, path: []const u8) error{ MarkerBlocked, MarkerUnusable } {
        const e = std.posix.errno(@as(c_int, -1));
        log.err("shard {d}: cannot {s} {s} ({t}): it says which entry this node crashed or went offline at, so the node will not start until it can", .{ shard, what, path, e });
        return switch (e) {
            .MFILE, .NFILE, .NOMEM => error.MarkerBlocked,
            else => error.MarkerUnusable,
        };
    }

    pub fn close(self: *Marker) void {
        if (self.fd >= 0) _ = std.c.close(self.fd);
        self.fd = -1;
    }

    /// Whether `e` is the entry that crashed this build. An entry of another
    /// term or checksum at that index (a later leader replaced it) clears
    /// the marker and applies.
    pub fn crashedOn(self: *Marker, e: *const entry_mod.Entry) bool {
        const c = &(self.crashed orelse return false);
        if (c.index != e.header.index) return false;
        if (c.names(e)) return true;
        log.info("shard {d}: entry {d} is not the one that crashed (term {d}, was {d}); applying it", .{ self.shard, c.index, e.header.term, c.term });
        self.clear();
        return false;
    }

    /// Clear a crash on an entry below `first`, the first this log holds:
    /// it was applied, or lies under a snapshot, and no apply reaches it
    /// again.
    pub fn dropBelow(self: *Marker, first: u64) void {
        const c = &(self.crashed orelse return);
        if (c.index >= first) return;
        log.info("shard {d}: entry {d} crashed this node, but the log now starts at {d}; nothing applies it again", .{ self.shard, c.index, first });
        self.clear();
    }

    /// Clear the crash: a committed repair skips its entry, so no build
    /// applies it again, this one or another.
    pub fn skipped(self: *Marker) void {
        const c = &(self.crashed orelse return);
        log.info("shard {d}: entry {d} crashed this node, and a repair skips it", .{ self.shard, c.index });
        self.clear();
    }

    /// The shard halted at the entry `index`, `term`, `crc`.
    pub fn halted(self: *Marker, index: u64, term: u64, crc: u32) void {
        if (self.fd < 0) return;
        var h: Crash = .{ .shard = self.shard, .index = index, .term = term, .entry_crc = crc, .build_len = @intCast(build_name.len) };
        @memcpy(h.build_buf[0..build_name.len], build_name);
        var rec: [RECORD_SIZE]u8 = undefined;
        h.encode(&rec);
        _ = std.c.pwrite(self.fd, &rec, rec.len, HALT_AT);
        // A halt is every replica's: a repair is what helps now.
        self.passed(index);
    }

    /// The shard is halted no more.
    pub fn resumed(self: *Marker) void {
        if (self.fd < 0) return;
        const zero: [RECORD_SIZE]u8 = @splat(0);
        _ = std.c.pwrite(self.fd, &zero, zero.len, HALT_AT);
    }

    /// The shard went offline at `e`, whose own apply failed here.
    /// `never_applied`: this run wrote it. A record already naming `e` is
    /// left alone: a later start meets the entry in its log, and would lose
    /// that. With no fsync, as the others: lost, it reads as none.
    pub fn wentOffline(self: *Marker, e: *const entry_mod.Entry, out_of_memory: bool, never_applied: bool) void {
        if (self.fd < 0 or !self.lone) return;
        if (self.offline) |*o| if (o.names(e)) return;
        var c: Crash = .{ .shard = self.shard, .index = e.header.index, .term = e.header.term, .entry_crc = e.header.crc32c, .build_len = @intCast(build_name.len), .out_of_memory = out_of_memory, .never_applied = never_applied };
        @memcpy(c.build_buf[0..build_name.len], build_name);
        var rec: [RECORD_SIZE]u8 = undefined;
        c.encode(&rec);
        if (std.c.pwrite(self.fd, &rec, rec.len, OFFLINE_AT) != rec.len) return;
        self.offline = c;
        self.clear_owed = false;
    }

    /// The shard is past every entry through `index`, or halted there: the
    /// record of one it went offline at is wrong from here on. Synced: back
    /// after a power cut, it could suggest cutting an entry that has applied
    /// since, and every write acknowledged after it. That is one fsync, and
    /// only on a shard that holds a record.
    pub fn passed(self: *Marker, index: u64) void {
        const o = &(self.offline orelse return);
        if (o.index > index) return;
        const at = o.index;
        self.offline = null;
        self.clear_owed = true;
        self.clearOwed();
        if (self.clear_owed) log.warn("shard {d}: could not clear the record that it went offline at entry {d}, which it is past now", .{ self.shard, at });
    }

    /// Clear a record `passed` could not: at each flush, until it is.
    pub fn clearOwed(self: *Marker) void {
        if (!self.clear_owed) return;
        if (builtin.is_test and test_clear_fails) return;
        const zero: [RECORD_SIZE]u8 = @splat(0);
        if (std.c.pwrite(self.fd, &zero, zero.len, OFFLINE_AT) != zero.len) return;
        if (std.c.fsync(self.fd) != 0) return;
        self.clear_owed = false;
    }

    fn clear(self: *Marker) void {
        self.crashed = null;
        const zero: [RECORD_SIZE]u8 = @splat(0);
        _ = std.c.pwrite(self.fd, &zero, zero.len, 0);
    }
};

/// What a stopped shard's marker holds, read without changing it: the
/// crash, from any build, the entry it was halted at, and the one it went
/// offline at.
pub const Held = struct { crash: ?Crash = null, halt: ?Crash = null, offline: ?Crash = null };

pub fn read(shard_dir: []const u8, shard: u16) Held {
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = std.fmt.bufPrintSentinel(&buf, "{s}/{s}", .{ shard_dir, FILENAME }, 0) catch return .{};
    const fd = std.c.open(path, .{ .ACCMODE = .RDONLY, .CLOEXEC = true });
    if (fd < 0) return .{};
    defer _ = std.c.close(fd);
    var recs: [3 * RECORD_SIZE]u8 = undefined;
    const n = std.c.pread(fd, &recs, recs.len, 0);
    var held: Held = .{};
    // Each by its own end: a file cut short in one still holds those before.
    inline for (.{ "crash", "halt", "offline" }, 0..) |name, i| {
        if (n >= (i + 1) * RECORD_SIZE) {
            if (Crash.decode(recs[i * RECORD_SIZE ..][0..RECORD_SIZE])) |c| {
                if (c.shard == shard) @field(held, name) = c;
            }
        }
    }
    return held;
}

/// Zero the records of a stopped shard's marker that name an entry above
/// `index`, which a salvage dropped: none is an entry the shard holds any
/// more. Returns what it cleared.
pub fn clearAbove(shard_dir: []const u8, shard: u16, index: u64) !Held {
    const held = read(shard_dir, shard);
    var cleared: Held = .{};
    var any = false;
    inline for (.{ "crash", "halt", "offline" }) |name| {
        if (@field(held, name)) |c| if (c.index > index) {
            @field(cleared, name) = c;
            any = true;
        };
    }
    if (!any) return cleared;
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrintSentinel(&buf, "{s}/{s}", .{ shard_dir, FILENAME }, 0);
    const fd = std.c.open(path, .{ .ACCMODE = .RDWR, .CLOEXEC = true });
    if (fd < 0) return error.MarkerOpenFailed;
    defer _ = std.c.close(fd);
    const zero: [RECORD_SIZE]u8 = @splat(0);
    inline for (.{ "crash", "halt", "offline" }, 0..) |name, i| {
        if (@field(cleared, name) != null and std.c.pwrite(fd, &zero, zero.len, i * RECORD_SIZE) != zero.len) return error.MarkerWriteFailed;
    }
    if (std.c.fsync(fd) != 0) return error.MarkerWriteFailed;
    return cleared;
}

const Applying = struct {
    fd: std.posix.fd_t,
    shard: u16,
    index: u64,
    term: u64,
    entry_crc: u32,
};

/// What this thread is applying. A thread-local, never a shard's field:
/// replay runs on a boot worker thread, and the handler must name only the
/// thread that crashed.
threadlocal var applying: ?Applying = null;
/// Set while recording, so a fault in the handler doesn't record again.
threadlocal var recording: bool = false;

/// Mark `e` as this thread's apply until `end`. Returns what to restore.
pub fn begin(marker: *const Marker, e: *const entry_mod.Entry) ?Applying {
    const prev = applying;
    if (marker.fd >= 0) applying = .{ .fd = marker.fd, .shard = marker.shard, .index = e.header.index, .term = e.header.term, .entry_crc = e.header.crc32c };
    return prev;
}

pub fn end(prev: ?Applying) void {
    applying = prev;
}

/// Called from the panic and fault handlers. Writes the marker if this
/// thread is applying an entry, and nothing else: no allocation, no
/// formatting, and a failed write is ignored, since the crash goes on as
/// it would.
pub fn recordCrash() void {
    if (recording) return;
    recording = true;
    const a = applying orelse return;
    var c: Crash = .{ .shard = a.shard, .index = a.index, .term = a.term, .entry_crc = a.entry_crc, .build_len = @intCast(build_name.len) };
    @memcpy(c.build_buf[0..build_name.len], build_name);
    var rec: [RECORD_SIZE]u8 = undefined;
    c.encode(&rec);
    _ = std.c.pwrite(a.fd, &rec, rec.len, 0);
}

const testing = std.testing;

/// Tests only: this thread's clears of the third record fail.
pub threadlocal var test_clear_fails: bool = false;

fn testEntry(index: u64, term: u64) entry_mod.Entry {
    var e = entry_mod.buildEntry(.kv_put, entry_mod.Flags.NONE, term, index, 1, "x");
    e.header.crc32c = e.computeCrc();
    return e;
}

/// Write what a crash on `e` would have, as another build or shard may.
pub fn writeCrashForTest(dir: []const u8, shard: u16, e: *const entry_mod.Entry, build: []const u8) !void {
    var m = try Marker.open(dir, shard);
    defer m.close();
    var c: Crash = .{ .shard = shard, .index = e.header.index, .term = e.header.term, .entry_crc = e.header.crc32c, .build_len = @intCast(build.len) };
    @memcpy(c.build_buf[0..build.len], build);
    var rec: [RECORD_SIZE]u8 = undefined;
    c.encode(&rec);
    try testing.expectEqual(@as(isize, RECORD_SIZE), std.c.pwrite(m.fd, &rec, rec.len, 0));
}

/// Relabel the record in `shard_dir` as `build`'s, as an upgrade finds it.
pub fn relabelForTest(shard_dir: []const u8, build: []const u8) !void {
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrintSentinel(&buf, "{s}/{s}", .{ shard_dir, FILENAME }, 0);
    const fd = std.c.open(path, .{ .ACCMODE = .RDWR, .CLOEXEC = true });
    if (fd < 0) return error.NoRecord;
    defer _ = std.c.close(fd);
    var rec: [RECORD_SIZE]u8 = undefined;
    if (std.c.pread(fd, &rec, rec.len, 0) != rec.len) return error.NoRecord;
    var c = Crash.decode(&rec) orelse return error.NoRecord;
    c.build_buf = @splat(0);
    c.build_len = @intCast(build.len);
    @memcpy(c.build_buf[0..build.len], build);
    c.encode(&rec);
    if (std.c.pwrite(fd, &rec, rec.len, 0) != rec.len) return error.WriteFailed;
}

/// Whether the marker file holds a record, whatever build wrote it.
fn holdsRecord(m: *const Marker) bool {
    var rec: [RECORD_SIZE]u8 = undefined;
    if (std.c.pread(m.fd, &rec, rec.len, 0) != rec.len) return false;
    return Crash.decode(&rec) != null;
}

test "apply marker: a halt is held until the shard resumes or boots, and a crash beside it is kept" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var pbuf: [std.fs.max_path_bytes]u8 = undefined;
    const dir = try tmpPath(&tmp, &pbuf);
    const e = testEntry(7, 3);
    try testing.expect(read(dir, 2).halt == null);
    try writeCrashForTest(dir, 2, &e, build_name);
    {
        var m = try Marker.open(dir, 2);
        defer m.close();
        m.halted(7, 3, e.header.crc32c);
        const held = read(dir, 2);
        try testing.expect(held.halt.?.names(&e));
        try testing.expect(held.crash.?.names(&e));
        try testing.expect(read(dir, 1).halt == null);
        m.resumed();
        try testing.expect(read(dir, 2).halt == null);
        m.halted(7, 3, e.header.crc32c);
    }
    var m = try Marker.open(dir, 2);
    defer m.close();
    try testing.expect(read(dir, 2).halt == null);
    try testing.expect(read(dir, 2).crash.?.names(&e));
}

fn tmpPath(tmp: *std.testing.TmpDir, buf: []u8) ![]const u8 {
    const real = try @import("stdx").fs.dirRealpathAlloc(tmp.dir, testing.allocator, ".");
    defer testing.allocator.free(real);
    return std.fmt.bufPrint(buf, "{s}", .{real});
}

test "apply marker: a crash while applying is recorded for its shard, and read back at the next open" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var pbuf: [std.fs.max_path_bytes]u8 = undefined;
    const dir = try tmpPath(&tmp, &pbuf);
    const e = testEntry(7, 3);
    {
        var m = try Marker.open(dir, 2);
        defer m.close();
        try testing.expect(m.crashed == null);
        const prev = begin(&m, &e);
        defer end(prev);
        recordCrash();
        recording = false;
    }
    var m = try Marker.open(dir, 2);
    defer m.close();
    const c = m.crashed orelse return error.NotRecorded;
    try testing.expect(c.names(&e));
    try testing.expectEqualStrings(build_name, c.build());
    try testing.expect(m.crashedOn(&e));
}

test "apply marker: a crash outside apply records nothing, and neither does a write that fails" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var pbuf: [std.fs.max_path_bytes]u8 = undefined;
    const dir = try tmpPath(&tmp, &pbuf);
    {
        var m = try Marker.open(dir, 0);
        defer m.close();
        recordCrash();
        recording = false;
    }
    {
        const m = try Marker.open(dir, 0);
        try testing.expect(m.crashed == null);
        // The file closed under it: the handler's write fails and is let go.
        const e = testEntry(4, 1);
        const prev = begin(&m, &e);
        _ = std.c.close(m.fd);
        recordCrash();
        recording = false;
        end(prev);
    }
    var m = try Marker.open(dir, 0);
    defer m.close();
    try testing.expect(m.crashed == null);
}

test "apply marker: a torn, foreign or other-shard record reads as none" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var pbuf: [std.fs.max_path_bytes]u8 = undefined;
    const dir = try tmpPath(&tmp, &pbuf);
    const e = testEntry(9, 2);
    try writeCrashForTest(dir, 1, &e, build_name);
    {
        // Shard 0's marker file never names shard 1.
        var m = try Marker.open(dir, 0);
        defer m.close();
        try testing.expect(m.crashed == null);
    }
    try writeCrashForTest(dir, 1, &e, build_name);
    {
        var m = try Marker.open(dir, 1);
        defer m.close();
        // One flipped byte: the checksum fails.
        var b: [1]u8 = undefined;
        _ = std.c.pread(m.fd, &b, 1, 40);
        b[0] ^= 0xff;
        _ = std.c.pwrite(m.fd, &b, 1, 40);
    }
    var m = try Marker.open(dir, 1);
    defer m.close();
    try testing.expect(m.crashed == null);
}

test "apply marker: a crash another build recorded is cleared, so this build tries the entry again" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var pbuf: [std.fs.max_path_bytes]u8 = undefined;
    const dir = try tmpPath(&tmp, &pbuf);
    const e = testEntry(5, 1);
    try writeCrashForTest(dir, 0, &e, "v0.0.1 zig 0.17.0 ReleaseSafe");
    {
        var m = try Marker.open(dir, 0);
        defer m.close();
        try testing.expect(m.crashed == null);
        try testing.expect(!m.crashedOn(&e));
        // Cleared, not just passed over.
        try testing.expect(!holdsRecord(&m));
    }
    var m = try Marker.open(dir, 0);
    defer m.close();
    try testing.expect(m.crashed == null);
}

test "apply marker: another entry at the crashed index clears the marker and applies" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var pbuf: [std.fs.max_path_bytes]u8 = undefined;
    const dir = try tmpPath(&tmp, &pbuf);
    const crashed = testEntry(6, 2);
    try writeCrashForTest(dir, 0, &crashed, build_name);
    {
        var m = try Marker.open(dir, 0);
        defer m.close();
        try testing.expect(!m.crashedOn(&testEntry(5, 2)));
        try testing.expect(m.crashed != null);
        // A later leader's entry at 6, in term 3.
        try testing.expect(!m.crashedOn(&testEntry(6, 3)));
        try testing.expect(m.crashed == null);
    }
    var m = try Marker.open(dir, 0);
    defer m.close();
    try testing.expect(m.crashed == null);
}

test "apply marker: a crash below the log's first entry is cleared, and one at it is kept" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var pbuf: [std.fs.max_path_bytes]u8 = undefined;
    const dir = try tmpPath(&tmp, &pbuf);
    try writeCrashForTest(dir, 0, &testEntry(6, 2), build_name);
    {
        var m = try Marker.open(dir, 0);
        defer m.close();
        m.dropBelow(6);
        try testing.expect(m.crashed != null);
        m.dropBelow(7);
        try testing.expect(m.crashed == null);
        try testing.expect(!holdsRecord(&m));
    }
    var m = try Marker.open(dir, 0);
    defer m.close();
    try testing.expect(m.crashed == null);
}

test "apply marker: a crash on one thread never names the entry another thread is applying" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var pbuf: [std.fs.max_path_bytes]u8 = undefined;
    const dir = try tmpPath(&tmp, &pbuf);
    const e = testEntry(3, 1);
    {
        var m = try Marker.open(dir, 0);
        defer m.close();
        const prev = begin(&m, &e);
        defer end(prev);
        // Another shard's thread crashes outside apply, mid-way through this
        // one's.
        const t = try std.Thread.spawn(.{}, struct {
            fn run() void {
                recordCrash();
            }
        }.run, .{});
        t.join();
    }
    var m = try Marker.open(dir, 0);
    defer m.close();
    try testing.expect(m.crashed == null);
}

test "apply marker: a fault while recording keeps the first record" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var pbuf: [std.fs.max_path_bytes]u8 = undefined;
    const dir = try tmpPath(&tmp, &pbuf);
    const first = testEntry(3, 1);
    const second = testEntry(4, 1);
    {
        var m = try Marker.open(dir, 0);
        defer m.close();
        const outer = begin(&m, &first);
        defer end(outer);
        recordCrash();
        // The handler itself faults, mid-way through another entry.
        const inner = begin(&m, &second);
        defer end(inner);
        recordCrash();
        recording = false;
    }
    var m = try Marker.open(dir, 0);
    defer m.close();
    try testing.expect(m.crashed.?.names(&first));
}

test "apply marker: a salvage clears the records above its cut and keeps those at or below" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var pbuf: [std.fs.max_path_bytes]u8 = undefined;
    const dir = try tmpPath(&tmp, &pbuf);
    try testing.expect((try clearAbove(dir, 0, 5)).crash == null);
    const crash = testEntry(9, 2);
    try writeCrashForTest(dir, 0, &crash, build_name);
    {
        var m = try Marker.open(dir, 0);
        defer m.close();
        m.halted(4, 2, 1234);
    }
    var cleared = try clearAbove(dir, 0, 5);
    try testing.expect(cleared.crash.?.names(&crash));
    try testing.expect(cleared.halt == null);
    try testing.expect(read(dir, 0).crash == null);
    try testing.expectEqual(@as(u64, 4), read(dir, 0).halt.?.index);
    cleared = try clearAbove(dir, 0, 3);
    try testing.expectEqual(@as(u64, 4), cleared.halt.?.index);
    try testing.expect(read(dir, 0).halt == null);
}

test "apply marker: the entry a shard went offline at is kept across starts, whatever stops there again, until the shard is past it" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var pbuf: [std.fs.max_path_bytes]u8 = undefined;
    const dir = try tmpPath(&tmp, &pbuf);
    const e = testEntry(7, 3);
    {
        // A member is rejoined, never salvaged: nothing to record.
        var m = try Marker.open(dir, 2);
        defer m.close();
        m.wentOffline(&e, true, true);
        try testing.expect(read(dir, 2).offline == null);
        m.lone = true;
        m.wentOffline(&e, true, true);
    }
    var m = try Marker.open(dir, 2);
    defer m.close();
    m.lone = true;
    // Met in the log at this start, it still never applied.
    m.wentOffline(&e, true, false);
    m.passed(6);
    const held = read(dir, 2);
    try testing.expect(held.offline.?.names(&e) and held.offline.?.never_applied and held.offline.?.out_of_memory);
    try testing.expect(held.halt == null and held.crash == null);
    // Another entry there, or anywhere, is another record.
    m.wentOffline(&testEntry(7, 4), false, false);
    try testing.expect(!read(dir, 2).offline.?.never_applied and !read(dir, 2).offline.?.out_of_memory);

    // A clear that fails is tried again, and only then done.
    const fd = m.fd;
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    m.fd = std.c.open(try std.fmt.bufPrintSentinel(&path_buf, "{s}/{s}", .{ dir, FILENAME }, 0), .{ .ACCMODE = .RDONLY, .CLOEXEC = true });
    m.passed(7);
    try testing.expect(m.clear_owed and read(dir, 2).offline != null);
    m.clearOwed();
    try testing.expect(m.clear_owed);
    _ = std.c.close(m.fd);
    m.fd = fd;
    m.clearOwed();
    try testing.expect(!m.clear_owed and read(dir, 2).offline == null);

    // A halt there is past it too: a repair helps then, and no cut.
    m.wentOffline(&e, true, true);
    m.halted(7, 3, e.header.crc32c);
    try testing.expect(read(dir, 2).offline == null and read(dir, 2).halt.?.names(&e));
}

test "apply marker: a file that ends in a record still gives those before it" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var pbuf: [std.fs.max_path_bytes]u8 = undefined;
    const dir = try tmpPath(&tmp, &pbuf);
    const e = testEntry(7, 3);
    var m = try Marker.open(dir, 0);
    defer m.close();
    m.lone = true;
    m.halted(7, 3, e.header.crc32c);
    // Two records, as an older build leaves them.
    try testing.expect(read(dir, 0).halt.?.names(&e) and read(dir, 0).offline == null);
    const later = testEntry(9, 3);
    m.wentOffline(&later, true, true);
    try testing.expect(read(dir, 0).halt.?.names(&e) and read(dir, 0).offline.?.names(&later));
    try testing.expectEqual(@as(c_int, 0), std.c.ftruncate(m.fd, OFFLINE_AT + 40));
    try testing.expect(read(dir, 0).halt.?.names(&e) and read(dir, 0).offline == null);
}

test "apply marker: one that can't be opened or read is refused, never taken as empty; one cut short in its last record is made whole" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var pbuf: [std.fs.max_path_bytes]u8 = undefined;
    const dir = try tmpPath(&tmp, &pbuf);
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrintSentinel(&path_buf, "{s}/{s}", .{ dir, FILENAME }, 0);
    // A directory won't open for writing.
    try testing.expectEqual(@as(c_int, 0), std.c.mkdir(path, 0o700));
    try testing.expectError(error.MarkerUnusable, Marker.open(dir, 0));
    try testing.expectEqual(@as(c_int, 0), std.c.rmdir(path));
    // A pipe opens, and has no offset to read at.
    try testing.expectEqual(@as(c_int, 0), mkfifo(path, 0o600));
    try testing.expectError(error.MarkerUnusable, Marker.open(dir, 0));
    try testing.expectEqual(@as(c_int, 0), std.c.unlink(path));

    const e = testEntry(7, 3);
    {
        var m = try Marker.open(dir, 0);
        defer m.close();
        m.lone = true;
        m.wentOffline(&e, true, true);
        try testing.expectEqual(@as(c_int, 0), std.c.ftruncate(m.fd, OFFLINE_AT + 40));
    }
    try writeCrashForTest(dir, 0, &e, build_name);
    // That opened it, and left nothing of the third.
    var last: [RECORD_SIZE]u8 = undefined;
    var m = try Marker.open(dir, 0);
    defer m.close();
    try testing.expect(m.offline == null and !m.clear_owed and m.crashed.?.names(&e));
    try testing.expectEqual(@as(isize, RECORD_SIZE), std.c.pread(m.fd, &last, last.len, OFFLINE_AT));
    try testing.expect(std.mem.allEqual(u8, &last, 0));
    // One that can't be is refused.
    try testing.expectEqual(@as(c_int, 0), std.c.ftruncate(m.fd, OFFLINE_AT + 40));
    test_clear_fails = true;
    defer test_clear_fails = false;
    try testing.expectError(error.MarkerUnusable, Marker.open(dir, 0));
}

extern "c" fn mkfifo(path: [*:0]const u8, mode: std.c.mode_t) c_int;

test "apply marker: a salvage clears a record of going offline above its cut, alone in the file" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var pbuf: [std.fs.max_path_bytes]u8 = undefined;
    const dir = try tmpPath(&tmp, &pbuf);
    const e = testEntry(7, 3);
    {
        var m = try Marker.open(dir, 0);
        defer m.close();
        m.lone = true;
        m.wentOffline(&e, true, true);
    }
    try testing.expect((try clearAbove(dir, 0, 7)).offline == null);
    try testing.expect((try clearAbove(dir, 0, 6)).offline.?.names(&e));
    try testing.expect(read(dir, 0).offline == null);
}
