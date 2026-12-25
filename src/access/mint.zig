//! The first admin key. Shard 0's leader makes it once, on a node that
//! starts a group of its own: the key goes to `admin.key` in the data
//! directory, on disk, and then one `access.auth_init` entry commits its
//! hash. A crash in between finds the file and commits the same key, so
//! what the operator holds is what works.
//!
//! No line here logs a key or its hash.

const std = @import("std");
const stdx = @import("stdx");
const log = stdx.log;
const entry_mod = @import("../storage/ual/entry.zig");
const persistence = @import("../storage/persistence.zig");
const ReadView = @import("../contract/view.zig").ReadView;
const machine = @import("machine.zig");
const key_text = @import("key_text.zig");
const handler = @import("handler.zig");
const Shard = @import("../node/shard.zig").Shard;

pub const FILENAME = "admin.key";

/// Waits between tries that fail or are refused: doubling from the first
/// to the last, so a node that can't make its admin says so now and then
/// and doesn't fill its log.
pub const RETRY_MIN_MS: i64 = 1_000;
pub const RETRY_MAX_MS: i64 = 60_000;

pub const Mint = struct {
    /// The node's data directory, or null for a node that keeps nothing:
    /// it has nowhere to leave a key.
    dir: ?[]const u8 = null,
    /// Whether this node may make the first admin: not one that joined a
    /// group, whose admin is the group's.
    allowed: bool = false,
    node_id: u32 = 0,
    /// The key the operator set for the first admin, if any.
    seed: ?*key_text.Held = null,
    in_flight: ?struct { term: u64, index: u64 } = null,
    retry_at_ms: i64 = 0,
    retry_ms: i64 = RETRY_MIN_MS,
    /// The file is to be compared with the committed key: at start, and
    /// when an entry on keys applies. Nothing else changes the answer.
    look: bool = true,
    /// This start saw the key it proposed become the admin's.
    made: bool = false,
    /// Said once per start.
    said_kept: bool = false,
    said_unsafe: bool = false,
    /// The id of the operator's key, once it was proposed as the admin's.
    seed_used: u64 = 0,

    /// The leader may have lost what it proposed.
    pub fn stoppedLeading(m: *Mint) void {
        m.in_flight = null;
    }

    /// An entry of the access module applied.
    pub fn applied(m: *Mint, entry: *const entry_mod.Entry, result: *const persistence.Result, now_ms: i64) void {
        if (m.dir == null) return;
        m.look = true;
        const refusal = result.refused() orelse {
            // Whatever stood in the way may be gone.
            m.retry_ms = RETRY_MIN_MS;
            m.retry_at_ms = @min(m.retry_at_ms, now_ms + RETRY_MIN_MS);
            return;
        };
        const p = m.in_flight orelse return;
        if (p.index != entry.header.index or p.term != entry.header.term) return;
        m.in_flight = null;
        log.err("the first admin key was not created: {s}", .{refusal.refusal.message});
        m.retryLater(now_ms);
    }

    fn retryLater(m: *Mint, now_ms: i64) void {
        m.retry_at_ms = now_ms + m.retry_ms;
        m.retry_ms = @min(m.retry_ms * 2, RETRY_MAX_MS);
    }

    /// Shard 0, once a tick, whether or not it leads.
    pub fn tick(m: *Mint, shard: *Shard, leads: bool, now_ms: i64) void {
        const dir = m.dir orelse return;
        if (!m.look and (!m.allowed or !leads or m.in_flight != null or now_ms < m.retry_at_ms)) return;
        const read: ReadView = .{ .store = &shard.defaultPartition().store };
        // Damaged rows: the table's build says so, and no admin is made.
        const admin = (machine.meta(read) catch return).admin_key_id;
        if (admin != 0) {
            if (m.in_flight != null) m.made = true;
            m.in_flight = null;
            m.allowed = false;
            if (m.seed) |s| if (s.set) {
                // Used: nothing to say of it. Otherwise the admin's entry
                // hadn't applied when the start looked.
                if (m.seed_used == admin) s.wipe() else unusedSeed(m, read);
            };
            if (m.look) m.compare(dir, read, admin);
            m.look = false;
            return;
        }
        m.look = false;
        if (!m.allowed or !leads or m.in_flight != null or now_ms < m.retry_at_ms) return;
        m.make(shard, dir) catch |err| {
            switch (err) {
                error.Unsafe, error.Malformed, error.Unreadable => {},
                else => log.err("the first admin key was not created ({s}); trying again", .{@errorName(err)}),
            }
            m.retryLater(now_ms);
        };
    }

    fn make(m: *Mint, shard: *Shard, dir: []const u8) !void {
        var pb: [std.fs.max_path_bytes]u8 = undefined;
        const path = std.fmt.bufPrint(&pb, "{s}/" ++ FILENAME, .{dir}) catch return error.NameTooLong;
        const found = try keyForFirst(path);
        if (found) |k| {
            m.saySeedDiffers(path, k);
            // Its name may not be on disk: a crash can come between making
            // the file and syncing its directory, and a commit that outlives
            // the name is an admin whose key is gone.
            try stdx.fs.syncDir(dir);
        }
        const key = found orelse made: {
            var text: [key_text.LEN + 1]u8 = undefined;
            defer std.crypto.secureZero(u8, &text);
            text[key_text.LEN] = '\n';
            const seeded = if (m.seed) |s| s.set else false;
            if (seeded) text[0..key_text.LEN].* = m.seed.?.text else try key_text.generate(text[0..key_text.LEN]);
            const k = key_text.parseOffServer(text[0..key_text.LEN]) orelse return error.Malformed;
            try stdx.fs.createOwnerNoReplace(path, &text);
            break :made k;
        };
        if (m.seed) |s| if (s.set and key_text.parse(&s.text).?.eql(key)) {
            m.seed_used = key.id;
        };
        const p = try handler.AccessHandler.proposeInit(shard, key.id, &key.sha256);
        m.in_flight = .{ .term = p.term, .index = p.index };
    }

    fn saySeedDiffers(m: *const Mint, path: []const u8, in_file: key_text.Known) void {
        const s = m.seed orelse return;
        if (!s.set or key_text.parse(&s.text).?.eql(in_file)) return;
        log.warn("{s} holds another key than FLO_ADMIN_KEY; the file's is the first admin's", .{path});
    }

    /// The admin key is committed: this node's file is either that key's or
    /// one left by a try that lost, which opens nothing and is deleted.
    fn compare(m: *Mint, dir: []const u8, read: ReadView, admin: u64) void {
        var pb: [std.fs.max_path_bytes]u8 = undefined;
        const tmp = std.fmt.bufPrint(&pb, "{s}/" ++ FILENAME ++ stdx.fs.TMP_SUFFIX, .{dir}) catch return;
        // A crash while the file was made can leave the key here too.
        stdx.fs.deleteFile(tmp) catch {};
        const path = tmp[0 .. tmp.len - stdx.fs.TMP_SUFFIX.len];
        const key = switch (look(path)) {
            .absent => return,
            .key => |k| k,
            // Not known to be a key of ours: left for its owner to judge.
            // Never to be deleted on our word, as it may be the only copy.
            else => |bad| {
                if (m.said_unsafe) return;
                m.said_unsafe = true;
                switch (bad) {
                    .unsafe => |why| log.warn("{s} {s}. The first admin's key may be in it: {s}. No other is made in its place", .{ path, why, stdx.fs.secretFix(why) }),
                    .malformed => log.warn("{s} does not hold a key. The first admin exists, so none is made in its place", .{path}),
                    .unreadable => |err| log.warn("{s} could not be read ({s}). The first admin's key may be in it, and no other is made in its place", .{ path, @errorName(err) }),
                    .absent, .key => unreachable,
                }
                return;
            },
        };
        const row = machine.key(read, admin) catch return;
        if (row != null and key.id == admin and std.mem.eql(u8, &key.sha256, row.?.sha256)) {
            if (!m.said_kept) {
                if (m.made)
                    log.info("the first admin key was created on node {d}, at {s}. Keep it somewhere safe, then delete the file", .{ m.node_id, path })
                else
                    log.info("{s} still holds the first admin's key. Keep it somewhere safe, then delete the file", .{path});
            }
            m.said_kept = true;
            return;
        }
        stdx.fs.deleteFile(path) catch |err| {
            log.err("{s} holds a key that opens nothing, and could not be deleted ({s}); delete it", .{ path, @errorName(err) });
            return;
        };
        log.warn("deleted {s}: the key in it is not the first admin's, and opens nothing", .{path});
    }
};

/// What is at the key file's path.
const InFile = union(enum) {
    absent,
    key: key_text.Known,
    /// Read, and no key.
    malformed,
    /// Not read, being a file others could have read or written, and why.
    unsafe: []const u8,
    unreadable: anyerror,
};

fn look(path: []const u8) InFile {
    // Room for one byte past a key and its line end, so a longer file fails.
    var buf: [key_text.LEN + 3]u8 = undefined;
    defer std.crypto.secureZero(u8, &buf);
    return switch (stdx.fs.readOwner(path, &buf) catch |err| return .{ .unreadable = err }) {
        .absent => .absent,
        .unsafe => |why| .{ .unsafe = why },
        .bytes => |b| if (key_text.parseOffServer(key_text.trimmed(b))) |k| .{ .key = k } else .malformed,
    };
}

/// The key to make the first admin with, or null when there is no file.
/// Says what is wrong with one that can't be used. Only where there is no
/// admin: it says to delete the file, and a key that works may be in it.
fn keyForFirst(path: []const u8) error{ Unsafe, Malformed, Unreadable }!?key_text.Known {
    switch (look(path)) {
        .absent => return null,
        .key => |k| return k,
        .malformed => {
            log.err("{s} does not hold a key made with `flo auth key generate`: delete it, and a key is made", .{path});
            return error.Malformed;
        },
        .unsafe => |why| {
            log.err("{s} {s}, so the key in it is not used: {s}, or delete it for a new key to be made", .{ path, why, stdx.fs.secretFix(why) });
            return error.Unsafe;
        },
        .unreadable => |err| {
            log.err("{s} could not be read ({s}): make it a file the user the server runs as owns (chown) and can read (chmod 600), or delete it for a new key to be made", .{ path, @errorName(err) });
            return error.Unreadable;
        },
    }
}

/// Whether the first admin may exist though this node's rows show none: its
/// entry is in the log and not applied, which a start finds when the commit
/// on disk trails the log, or another member has it. `tick` judges then,
/// once this node leads or has the rows.
fn adminMayBeUnapplied(shard: *const Shard) bool {
    const raft = shard.raft_node;
    if (raft.voterPeers() > 0) return true;
    var i = raft.last_applied + 1;
    while (i <= raft.log.lastIndex()) : (i += 1) {
        const e = raft.log.getEntry(i) orelse return true;
        if (e.header.entry_type == @backingInt(entry_mod.EntryType.access_auth_init)) return true;
    }
    return false;
}

/// At start, with shard 0 replayed and nothing running yet: refuses a node
/// that is to make its first admin from a file it can't use. Found now, not
/// after it serves with no admin.
pub fn startRefusal(shard: *Shard) error{ AdminKeyMalformed, AdminKeyUnusable, Malformed }!void {
    const m = &shard.access_handler.mint;
    const dir = m.dir orelse return;
    if (!m.allowed or (try machine.meta(.{ .store = &shard.defaultPartition().store })).admin_key_id != 0) return;
    if (adminMayBeUnapplied(shard)) return;
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const path = std.fmt.bufPrint(&pb, "{s}/" ++ FILENAME, .{dir}) catch return;
    _ = keyForFirst(path) catch |err| return switch (err) {
        error.Malformed => error.AdminKeyMalformed,
        error.Unsafe, error.Unreadable => error.AdminKeyUnusable,
    };
}

/// A key the operator set is used for a first admin only. Where there is
/// one, or this node can't make it, say that it wasn't used and whether it
/// is one the node knows, and wipe it. At start beside `startRefusal`, and
/// from `tick` where the admin shows only then.
pub fn unusedSeed(m: *const Mint, read: ReadView) void {
    const s = m.seed orelse return;
    const admin = (machine.meta(read) catch return).admin_key_id;
    if (!s.set or (m.allowed and admin == 0 and m.dir != null)) return;
    defer s.wipe();
    const k = key_text.parse(&s.text).?;
    const row = machine.key(read, k.id) catch return;
    const known = if (row) |r| std.mem.eql(u8, r.sha256, &k.sha256) else false;
    if (m.dir == null) {
        log.warn("FLO_ADMIN_KEY ignored: this node keeps nothing on disk, so it makes no first admin", .{});
        return;
    }
    if (admin == 0) {
        log.warn("FLO_ADMIN_KEY ignored: this node joins a group, whose first member makes the first admin", .{});
        return;
    }
    const as = if (!known) "unknown" else if (row.?.revoked) "known, and revoked" else "known";
    log.info("FLO_ADMIN_KEY ignored: keys are already initialized; that key is {s}", .{as});
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const path = std.fmt.bufPrint(&pb, "{s}/" ++ FILENAME, .{m.dir orelse return}) catch return;
    switch (look(path)) {
        .key => |in_file| m.saySeedDiffers(path, in_file),
        else => {},
    }
}
