//! A stopped node's cluster group, read and repaired offline: what
//! `flo server inspect` prints and what `flo server force-members` writes.
//! Only shard 0 is replicated, so only its directory is read for those. A
//! single node's halted shard is repaired offline too (`repairSkip`).
//! Callers hold the data dir's lock for the whole command.

const std = @import("std");
const stdx = @import("stdx");
const hard_state_mod = @import("../raft/hard_state.zig");
const membership = @import("../raft/membership.zig");
const entry_mod = @import("../storage/ual/entry.zig");
const durable_log_mod = @import("../storage/durable_log.zig");
const SegmentWriter = @import("../storage/ual/writer.zig").SegmentWriter;
const SegmentReader = @import("../storage/ual/reader.zig").SegmentReader;
const repair = @import("repair.zig");
const apply_marker = @import("apply_marker.zig");
const snapshot_boot = @import("snapshot_boot.zig");
const snapshot_files = @import("../storage/snapshot_files.zig");
const data_format = @import("data_format.zig");
const silent_loss = @import("silent_loss.zig");
const access_entries = @import("../protocol/access_entries.zig");

const Entry = entry_mod.Entry;

pub const GROUP_DIR = "00000";

pub const Summary = struct {
    hard_state: ?hard_state_mod.HardState = null,
    first_index: u64 = 0,
    last_index: u64 = 0,
    last_term: u64 = 0,
    /// The last entry's stamp: an entry appended offline is stamped after it.
    last_stamp: u64 = 0,
    /// What the segments were flushed under: committed as far as this node
    /// knows.
    commit: u64 = 0,
    config_index: u64 = 0,
    config_term: u64 = 0,
    config: membership.Config = .{},
    /// The config's member ids, voters and replicas.
    members: [membership.MAX_MEMBERS]u32 = undefined,
    member_count: usize = 0,
    truncation_pending: bool = false,

    pub fn configMembers(self: *const Summary) []const u32 {
        return self.members[0..self.member_count];
    }
};

pub fn groupDir(buf: []u8, data_dir: []const u8) ![]const u8 {
    return std.fmt.bufPrint(buf, "{s}/{s}", .{ data_dir, GROUP_DIR });
}

pub fn shardDir(buf: []u8, data_dir: []const u8, shard: u16) ![]const u8 {
    return std.fmt.bufPrint(buf, "{s}/{d:0>5}", .{ data_dir, shard });
}

/// Read shard 0's hard state, log range and latest config. Writes nothing.
pub fn summarize(allocator: std.mem.Allocator, data_dir: []const u8) !Summary {
    var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
    return summarizeDir(allocator, try groupDir(&dir_buf, data_dir));
}

/// The same, for the shard whose directory is `dir`.
pub fn summarizeDir(allocator: std.mem.Allocator, dir: []const u8) !Summary {
    var segs_buf: [std.fs.max_path_bytes]u8 = undefined;
    const segs = try std.fmt.bufPrint(&segs_buf, "{s}/segs", .{dir});

    var sum: Summary = .{ .hard_state = try hard_state_mod.load(dir) };
    var intent_buf: [std.fs.max_path_bytes]u8 = undefined;
    const intent = try std.fmt.bufPrint(&intent_buf, "{s}/{s}", .{ segs, durable_log_mod.INTENT_FILENAME });
    sum.truncation_pending = if (stdx.fs.openFile(intent, .{})) |f| blk: {
        stdx.fs.closeFile(f);
        break :blk true;
    } else |_| false;

    var writer = SegmentWriter.init(allocator, 0);
    defer writer.deinit();
    var dl = try durable_log_mod.DurableLog.init(allocator, &writer, segs);
    defer dl.deinit();
    // What a boot would make of the active segment, first: its mark may
    // be behind entries a crash left synced.
    _ = try dl.recoverActive();
    const files = dl.segments() catch |err| switch (err) {
        error.FileNotFound => return sum,
        else => return err,
    };
    if (files.len == 0) return sum;
    sum.first_index = std.math.maxInt(u64);
    for (files) |f| {
        sum.first_index = @min(sum.first_index, f.first_index);
        sum.last_index = @max(sum.last_index, f.last_index);
        sum.commit = @max(sum.commit, f.commit_index_at_seal);
    }

    // Walk the log for its last entry's term and its latest config.
    const arena = try allocator.alloc(u8, 4 * 1024 * 1024);
    defer allocator.free(arena);
    var batch: [256]Entry = undefined;
    var idx = sum.first_index;
    while (idx <= sum.last_index) {
        const r = dl.readRange(idx, &batch, arena);
        if (r.blocked) return if (r.disk_failing) error.LogDiskFailing else error.LogReadBlocked;
        const n = r.count;
        if (n == 0) return error.LogUnreadable;
        for (batch[0..n]) |*e| {
            sum.last_term = e.header.term;
            sum.last_stamp = e.header.timestamp_ns;
            if (e.header.entry_type != @backingInt(entry_mod.EntryType.raft_config)) continue;
            sum.config = membership.decode(e.payload) orelse continue;
            sum.member_count = sum.config.ids(&sum.members).len;
            sum.config_index = e.header.index;
            sum.config_term = e.header.term;
        }
        idx += n;
    }
    return sum;
}

pub const ForceError = error{ NoLog, NoConfig, NoHardState, TruncationIncomplete };

/// Make this node the group's only voter: append a config naming only
/// it, sealed as committed, then clear a lost-log flag. The config is on
/// disk (file and directory synced) before the flag is cleared, so a crash
/// between the two leaves the node guarded, not unguarded without the
/// config.
pub fn forceMembers(allocator: std.mem.Allocator, data_dir: []const u8, sum: *const Summary) !void {
    if (sum.last_index == 0) return error.NoLog;
    // The cluster is restarted from this node's config: with none there is
    // no cluster id to keep, and a forced one would found a nameless cluster.
    if (sum.config_index == 0) return error.NoConfig;
    const hs = sum.hard_state orelse return error.NoHardState;
    var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dir = try groupDir(&dir_buf, data_dir);
    var segs_buf: [std.fs.max_path_bytes]u8 = undefined;
    const segs = try std.fmt.bufPrint(&segs_buf, "{s}/segs", .{dir});

    var writer = SegmentWriter.init(allocator, 0);
    defer writer.deinit();
    var dl = try durable_log_mod.DurableLog.init(allocator, &writer, segs);
    defer dl.deinit();
    // What a boot would make of the active segment, first: its mark may
    // be behind entries a crash left synced.
    _ = try dl.recoverActive();
    // A cut the server recorded but did not finish leaves the summary's
    // last index unsure; the server's next boot finishes it.
    if (sum.truncation_pending) return error.TruncationIncomplete;

    var cfg_buf: [membership.MAX_SIZE]u8 = undefined;
    const term = @max(hs.term, sum.last_term);
    const index = sum.last_index + 1;
    // The only voter; removed ids stay removed, except this one: a node
    // forced back after its removal is a member again, and a config naming
    // it both ways would not decode.
    var forced = membership.Config.ofVoters(&.{hs.node_id});
    for (sum.config.removedSlice()) |rm| {
        if (rm.id == hs.node_id) continue;
        forced.removed[forced.removed_count] = rm;
        forced.removed_count += 1;
    }
    // The same cluster, started again: a config from before can't be taken
    // for one after, and no id it used is given out again.
    forced.cluster_id = sum.config.cluster_id;
    forced.generation = sum.config.generation + 1;
    forced.next_id = @max(forced.next_id, sum.config.next_id);
    // Stamped after the entry before it, as a leader stamps: apply halts on
    // a stamp that isn't.
    const now_ns: u64 = @intCast(@as(i64, @import("stdx").time.milliTimestamp()) * std.time.ns_per_ms);
    const stamp = @max(sum.last_stamp + 1, now_ns);
    var e = entry_mod.buildEntry(.raft_config, entry_mod.Flags.NONE, term, index, stamp, membership.encode(&forced, &cfg_buf));
    e.header.crc32c = e.computeCrc();
    try writer.addEntry(&e);
    try dl.flush(index);

    var cleared = hs;
    cleared.lost_log = false;
    if (hs.lost_log) try hard_state_mod.save(dir, cleared);
}

pub const SkipError = error{ NoLog, TruncationIncomplete, NotInLog, LogReadBlocked, LogDiskFailing, IsSkip, NotSkippable, NamespaceEntry, NotHalted };

/// Shard `dir`'s entry at `index`, its payload in `arena`.
pub fn entryAt(allocator: std.mem.Allocator, dir: []const u8, index: u64, arena: []u8) !Entry {
    var segs_buf: [std.fs.max_path_bytes]u8 = undefined;
    const segs = try std.fmt.bufPrint(&segs_buf, "{s}/segs", .{dir});
    var writer = SegmentWriter.init(allocator, 0);
    defer writer.deinit();
    var dl = try durable_log_mod.DurableLog.init(allocator, &writer, segs);
    defer dl.deinit();
    // What a boot would make of the active segment, first: its mark may
    // be behind entries a crash left synced.
    _ = try dl.recoverActive();
    var one: [1]Entry = undefined;
    const r = dl.readRange(index, &one, arena);
    if (r.blocked) return if (r.disk_failing) error.LogDiskFailing else error.LogReadBlocked;
    if (r.count != 1 or one[0].header.index != index) return error.NotInLog;
    return one[0];
}

/// Whether `e` is the entry the stopped shard `shard` in `dir` is halted
/// at. On a single node the majority that must have halted at it is the
/// node: its marker names the entry the shard last halted at, or whose
/// apply crashed it. Any other entry may have applied, and skipping it
/// would lose a write its client was told succeeded.
pub fn skippable(dir: []const u8, shard: u16, e: *const Entry) SkipError!void {
    switch (@as(entry_mod.EntryType, @fromBackingInt(e.header.entry_type))) {
        .repair_skip => return error.IsSkip,
        // Applied around a halt, so never what a shard halts at.
        .raft_config, .raft_noop => return error.NotSkippable,
        // The writes behind a create carry its id. Skipped, it leaves them
        // applying under an id that names another namespace or none, and a
        // later create could take it and read them. Cutting the log before
        // it drops them with it.
        .namespace_create => return error.NamespaceEntry,
        else => {},
    }
    const held = apply_marker.read(dir, shard);
    if (held.halt) |*h| if (h.names(e)) return;
    if (held.crash) |*c| if (c.names(e)) return;
    return error.NotHalted;
}

/// Whether an entry of type `t` may take away a key, a principal or a
/// grant: skipped, that goes on working.
pub fn mayTakeAccess(t: entry_mod.EntryType) bool {
    return switch (t) {
        .access_key_revoke, .access_key_delete, .access_grant, .access_ungrant, .access_principal_enable, .access_principal_delete => true,
        else => false,
    };
}

/// Append a repair skip of `halted` to the stopped shard `shard` in `dir`,
/// sealed as committed: its next boot passes over the entry, and so does
/// every boot after, if it is `skippable`. Returns the skip's index.
/// `seq`: for a channel inbound, the one message to skip (0: all of it).
pub fn repairSkip(allocator: std.mem.Allocator, dir: []const u8, shard: u16, sum: *const Summary, halted: *const Entry, seq: u64, reason: []const u8) !u64 {
    if (sum.last_index == 0) return error.NoLog;
    if (sum.truncation_pending) return error.TruncationIncomplete;
    try skippable(dir, shard, halted);
    var segs_buf: [std.fs.max_path_bytes]u8 = undefined;
    const segs = try std.fmt.bufPrint(&segs_buf, "{s}/segs", .{dir});
    // Stamped with the shard, as its own segments are.
    var writer = SegmentWriter.init(allocator, shard);
    defer writer.deinit();
    var dl = try durable_log_mod.DurableLog.init(allocator, &writer, segs);
    defer dl.deinit();
    // What a boot would make of the active segment, first: its mark may
    // be behind entries a crash left synced.
    _ = try dl.recoverActive();

    const term = if (sum.hard_state) |hs| @max(hs.term, sum.last_term) else sum.last_term;
    const index = sum.last_index + 1;
    // Stamped after the entry before it, as a leader stamps.
    const now_ns: u64 = @intCast(@as(i64, @import("stdx").time.milliTimestamp()) * std.time.ns_per_ms);
    const stamp = @max(sum.last_stamp + 1, now_ns);
    var p: [repair.Skip.MAX_PAYLOAD]u8 = undefined;
    var skip = repair.Skip.of(halted, reason);
    skip.seq = seq;
    // A stopped shard's halting message isn't known here: a skip of one
    // message names it as the halting one.
    skip.halt_seq = seq;
    var e = entry_mod.buildEntry(.repair_skip, entry_mod.Flags.NONE, term, index, stamp, skip.encode(&p));
    e.header.crc32c = e.computeCrc();
    try writer.addEntry(&e);
    // Sealed with the watermark at its own index: boot knows it committed.
    try dl.flush(index);
    return index;
}

// ─── The entry a shard went offline at ───────────────────────────────────────

/// Say of `d`, an entry this node could not apply, what else an operator
/// needs: whether a cut before it is worth suggesting, and the snapshot that
/// would get past it. `rec` is what the shard's marker holds. `this_run`:
/// this run wrote the entry, so no snapshot can hold it. `starts`: the node
/// starts from snapshots.
pub fn advise(allocator: std.mem.Allocator, d: *silent_loss.Damage, rec: ?apply_marker.Crash, dir: []const u8, this_run: bool, starts: bool) void {
    const r = rec orelse return;
    // One of another entry that was there says nothing of this one.
    if (d.at == 0 or r.index != d.at or r.term != d.term or r.entry_crc != d.entry_crc) return;
    // One at or past the entry proves this node applied it. Where that
    // can't be told, no cut is suggested.
    const held = if (this_run) 0 else snapshot_boot.holding(allocator, dir, d.at) catch return;
    if (held > 0) {
        if (!starts) d.snapshot = held;
        return;
    }
    // Salvage keeps entry 1 at least.
    d.cut = r.never_applied and d.at > 1;
}

/// The entry the stopped shard `shard` in `dir` went offline at, with what
/// to do about it, if its log still holds that entry.
pub fn stoppedAt(allocator: std.mem.Allocator, dir: []const u8, shard: u16, starts: bool) ?silent_loss.Damage {
    const rec = apply_marker.read(dir, shard).offline orelse return null;
    const arena = allocator.alloc(u8, 4 * 1024 * 1024) catch return null;
    defer allocator.free(arena);
    const e = entryAt(allocator, dir, rec.index, arena) catch return null;
    if (!rec.names(&e)) return null;
    const type_name = std.enums.tagName(entry_mod.EntryType, @fromBackingInt(e.header.entry_type)) orelse "unknown";
    var d: silent_loss.Damage = .notApplied(.applier_failed, &e, type_name, rec.out_of_memory);
    advise(allocator, &d, rec, dir, false, starts);
    return d;
}

// ─── Salvage ─────────────────────────────────────────────────────────────────

/// What a stopped shard's log holds, read as far as it reads: the walk
/// stops at the first segment that won't read, an entry that won't parse,
/// or a hole, and everything past it is counted from the headers that do
/// read. Segments past the damage that read on their own are read too, for
/// the configs and repairs they hold. Free with `deinit`.
pub const Readable = struct {
    first_index: u64 = 0,
    /// The last entry read in order from the start: the highest index a
    /// salvage can keep.
    through: u64 = 0,
    /// The highest index a readable header names.
    last_index: u64 = 0,
    /// The highest commit a readable header was sealed under.
    commit: u64 = 0,
    /// Files whose header won't read: what they held is not counted.
    unreadable_headers: usize = 0,
    /// Why the walk stopped short of `last_index`, if it did.
    damage_buf: [160]u8 = undefined,
    damage_len: usize = 0,
    /// A cut a previous run recorded but did not finish.
    pending_cut: ?u64 = null,
    /// A config entry was read: this log belonged to a group. A single
    /// node never writes one.
    saw_config: bool = false,
    /// Past the damage, a file holds entries this can't read, a config
    /// among them perhaps.
    config_unknown: bool = false,
    /// Every repair skip read.
    skips: std.ArrayListUnmanaged(SkipAt) = .empty,
    /// Past the damage, a file whose header says it holds a skip won't
    /// read: what it skips is unknown.
    skips_unread: bool = false,
    /// No segment holds some entries below ones that are held: what they
    /// were, a repair perhaps, is unknown.
    hole: bool = false,
    /// Every entry read that takes access away, on shard 0.
    removals: std.ArrayListUnmanaged(Removal) = .empty,
    /// The role each principal's pattern was last given: an entry that
    /// gives a lower one takes access away too. Keys are `roleKey`'s.
    roles: std.StringHashMapUnmanaged(access_entries.Role) = .empty,

    /// An entry a cut may undo, and what it took away.
    pub const Removal = struct {
        at: u64,
        what: union(enum) {
            key_revoked: u64,
            principal_disabled: u64,
            grant_removed: struct { principal: u64, pattern: Pattern },
            grant_lowered: struct { principal: u64, from: access_entries.Role, to: access_entries.Role, pattern: Pattern },
        },

        const Pattern = struct {
            buf: [access_entries.Pattern.bound]u8 = undefined,
            len: usize = 0,

            fn of(p: []const u8) Pattern {
                var out: Pattern = .{ .len = p.len };
                @memcpy(out.buf[0..p.len], p);
                return out;
            }

            fn text(self: *const Pattern) []const u8 {
                return self.buf[0..self.len];
            }
        };

        pub fn format(self: Removal, w: *std.Io.Writer) std.Io.Writer.Error!void {
            switch (self.what) {
                .key_revoked => |id| try w.print("entry {d} revoked key {d}", .{ self.at, id }),
                .principal_disabled => |id| try w.print("entry {d} disabled principal {d}", .{ self.at, id }),
                .grant_removed => |*g| try w.print("entry {d} removed principal {d}'s grant on {s}", .{ self.at, g.principal, g.pattern.text() }),
                .grant_lowered => |*g| try w.print("entry {d} lowered principal {d} from {t} to {t} on {s}", .{ self.at, g.principal, g.from, g.to, g.pattern.text() }),
            }
        }
    };

    /// A skip at index `at` of the entry at `skipped`.
    pub const SkipAt = struct { at: u64, skipped: u64 };

    pub fn deinit(self: *Readable, allocator: std.mem.Allocator) void {
        self.skips.deinit(allocator);
        self.removals.deinit(allocator);
        var keys = self.roles.keyIterator();
        while (keys.next()) |k| allocator.free(k.*);
        self.roles.deinit(allocator);
    }

    /// The skips a cut after `after` drops while keeping the entry they
    /// skip: that entry applies again at the next boot, or halts the shard.
    /// `out` holds at least `skips.items.len`.
    pub fn undone(self: *const Readable, after: u64, out: []SkipAt) []SkipAt {
        var n: usize = 0;
        for (self.skips.items) |sk| {
            if (sk.at <= after or sk.skipped > after) continue;
            out[n] = sk;
            n += 1;
        }
        return out[0..n];
    }

    /// Whether a cut after `after` drops a repair of an entry it keeps, or
    /// may: one in a segment that won't read, or is gone, can't be named.
    /// With such a segment nor can a snapshot be held to the log's entry at
    /// its index.
    pub fn mayUndo(self: *const Readable, after: u64) bool {
        for (self.skips.items) |sk| if (sk.at > after and sk.skipped <= after) return true;
        return self.skips_unread or self.unreadable_headers > 0 or self.hole;
    }

    pub fn damage(self: *const Readable) ?[]const u8 {
        return if (self.damage_len == 0) null else self.damage_buf[0..self.damage_len];
    }

    fn stop(self: *Readable, comptime fmt: []const u8, args: anytype) void {
        if (self.damage_len != 0) return;
        self.damage_len = if (std.fmt.bufPrint(&self.damage_buf, fmt, args)) |m| m.len else |_| self.damage_buf.len;
    }

    /// Note what `e` says about membership and repairs.
    fn note(self: *Readable, allocator: std.mem.Allocator, e: *const Entry, etype: entry_mod.EntryType) !void {
        switch (etype) {
            .raft_config => self.saw_config = true,
            .repair_skip => if (repair.Skip.decode(e)) |sk| try self.skips.append(allocator, .{ .at = e.header.index, .skipped = sk.index }),
            else => try self.noteAccess(allocator, e, etype),
        }
    }

    /// Note what `e` takes away of who may use the node.
    fn noteAccess(self: *Readable, allocator: std.mem.Allocator, e: *const Entry, etype: entry_mod.EntryType) !void {
        var diag: @import("../protocol/schema.zig").Diagnostic = .{};
        const at = e.header.index;
        switch (etype) {
            .access_key_revoke => {
                const k = access_entries.KeyRevoke.decodeAll(e.payload, &diag) catch return;
                try self.removals.append(allocator, .{ .at = at, .what = .{ .key_revoked = k.key_id } });
            },
            .access_principal_enable => {
                const p = access_entries.Enable.decodeAll(e.payload, &diag) catch return;
                if (!p.enabled) try self.removals.append(allocator, .{ .at = at, .what = .{ .principal_disabled = p.principal_id } });
            },
            .access_ungrant => {
                const g = access_entries.Ungrant.decodeAll(e.payload, &diag) catch return;
                try self.removals.append(allocator, .{ .at = at, .what = .{ .grant_removed = .{ .principal = g.principal_id, .pattern = .of(g.pattern) } } });
                var kb: [ROLE_KEY_MAX]u8 = undefined;
                if (self.roles.fetchRemove(roleKey(&kb, g.principal_id, g.pattern))) |kv| allocator.free(kv.key);
            },
            .access_grant => {
                const g = access_entries.GrantSet.decodeAll(e.payload, &diag) catch return;
                const before = try self.setRole(allocator, g.principal_id, g.pattern, g.role) orelse return;
                if (before.level() > g.role.level()) try self.removals.append(allocator, .{ .at = at, .what = .{ .grant_lowered = .{ .principal = g.principal_id, .from = before, .to = g.role, .pattern = .of(g.pattern) } } });
            },
            .access_principal_create => {
                const p = access_entries.PrincipalCreate.decodeAll(e.payload, &diag) catch return;
                var it = p.grants.iterator();
                while (it.next() catch return) |g| {
                    const before = try self.setRole(allocator, p.principal_id, g.pattern, g.role) orelse continue;
                    // A pattern named twice here keeps its higher role.
                    if (before.level() > g.role.level()) _ = try self.setRole(allocator, p.principal_id, g.pattern, before);
                }
            },
            .access_auth_init => {
                const a = access_entries.AuthInit.decodeAll(e.payload, &diag) catch return;
                _ = try self.setRole(allocator, a.principal_id, "*", .admin);
            },
            else => {},
        }
    }

    /// Whether entries this shard once held are not among those read, so that
    /// `removals` may lack some: the log is damaged, a pending cut hides its
    /// end, or a snapshot in `asides` is of an entry the log doesn't hold.
    pub fn removalsUnread(self: *const Readable, asides: []const Aside) bool {
        if (self.damage() != null or self.pending_cut != null) return true;
        for (asides) |x| if (x.s > self.last_index or x.why == .changed) return true;
        return false;
    }

    const ROLE_KEY_MAX = 8 + access_entries.Pattern.bound;

    fn roleKey(buf: *[ROLE_KEY_MAX]u8, principal: u64, pattern: []const u8) []const u8 {
        std.mem.writeInt(u64, buf[0..8], principal, .big);
        @memcpy(buf[8..][0..pattern.len], pattern);
        return buf[0 .. 8 + pattern.len];
    }

    /// The role it replaces, if there was one.
    fn setRole(self: *Readable, allocator: std.mem.Allocator, principal: u64, pattern: []const u8, role: access_entries.Role) !?access_entries.Role {
        var kb: [ROLE_KEY_MAX]u8 = undefined;
        const key = roleKey(&kb, principal, pattern);
        if (self.roles.getPtr(key)) |r| {
            defer r.* = role;
            return r.*;
        }
        const owned = try allocator.dupe(u8, key);
        errdefer allocator.free(owned);
        try self.roles.put(allocator, owned, role);
        return null;
    }
};

/// A segment read that failed for a reason that may pass: a resource
/// failure, or an IO failure the disk may recover from. An operator offered
/// a cut there could delete committed segments from a whole log, so these
/// refuse instead; only real damage (a bad header, checksum, short or
/// missing file) is offered a cut.
pub fn notNow(err: anyerror) ?anyerror {
    return switch (durable_log_mod.DurableLog.readBlockClass(err)) {
        .resource => error.LogReadBlocked,
        .disk => error.LogDiskFailing,
        .fault => null,
    };
}

/// Read the stopped shard in `dir` for a salvage. Writes nothing.
pub fn readable(allocator: std.mem.Allocator, dir: []const u8) !Readable {
    var segs_buf: [std.fs.max_path_bytes]u8 = undefined;
    const segs = try std.fmt.bufPrint(&segs_buf, "{s}/segs", .{dir});
    var r: Readable = .{};
    errdefer r.deinit(allocator);
    var intent_buf: [std.fs.max_path_bytes]u8 = undefined;
    const intent = try std.fmt.bufPrint(&intent_buf, "{s}/{s}", .{ segs, durable_log_mod.INTENT_FILENAME });
    var text: [32]u8 = undefined;
    if (stdx.fs.readFile(intent, &text)) |t| {
        r.pending_cut = std.fmt.parseInt(u64, std.mem.trim(u8, t, " \n\r\t"), 10) catch return error.CorruptTruncateIntent;
    } else |err| switch (err) {
        error.FileNotFound => {},
        else => return err,
    }

    var writer = SegmentWriter.init(allocator, 0);
    defer writer.deinit();
    var dl = try durable_log_mod.DurableLog.init(allocator, &writer, segs);
    defer dl.deinit();
    // What a boot would make of the active segment, first: its mark may
    // be behind entries a crash left synced.
    _ = try dl.recoverActive();
    const files = try dl.listSegments(false);
    defer dl.freeSegments(files);
    if (files.len == 0) return r;
    // A cut past the pending one is already decided.
    const end = r.pending_cut orelse std.math.maxInt(u64);
    for (files, 0..) |f, i| {
        if (f.unreadable) {
            r.unreadable_headers += 1;
            continue;
        }
        r.last_index = @max(r.last_index, @min(f.last_index, end));
        r.commit = @max(r.commit, @min(f.commit_index_at_seal, end));
        // Overlap is a pending cut's leftover; without one, nothing says
        // which copy is the log.
        if (r.pending_cut == null and i > 0 and !files[i - 1].unreadable and f.first_index <= files[i - 1].last_index)
            return error.OverlappingSegments;
        if (i > 0 and !files[i - 1].unreadable and files[i - 1].last_index < end and f.first_index > files[i - 1].last_index + 1) r.hole = true;
    }
    r.first_index = files[0].first_index;
    // Nothing drops a log's start, a snapshot's neither, so one that doesn't
    // begin at 1 was damaged. A start refuses it, snapshot or not.
    // Were a log's start ever dropped, a salvage of one must also say that a
    // grant lowered after the cut may go unnamed: the role it had before is
    // in none of the entries left (`noteAccess`).
    if (r.first_index > 1) return error.LogStartsAfterOne;

    var next: u64 = r.first_index;
    walk: for (files) |f| {
        const name = std.fs.path.basename(f.path);
        if (next > end) break;
        if (f.first_index < next) continue; // a pending cut's leftover
        if (f.unreadable) {
            r.stop("segment {s} has a header that will not read", .{name});
            break;
        }
        if (f.first_index != next) {
            r.stop("no segment holds entries {d}..{d}", .{ next, f.first_index - 1 });
            break;
        }
        const opened = SegmentReader.initFromFile(allocator, f.path) catch |err| {
            // Not damage: a cut offered on it would drop a whole log.
            if (notNow(err)) |e| return e;
            r.stop("segment {s} is unreadable ({s})", .{ name, @errorName(err) });
            break;
        };
        defer allocator.free(opened.buf);
        var offset: usize = 0;
        const data_len = opened.reader.data_end - opened.reader.data_start;
        while (offset < data_len and next <= end) {
            const e = opened.reader.readEntryAt(offset) orelse {
                r.stop("segment {s} holds an entry at byte {d} that will not parse", .{ name, offset });
                break :walk;
            };
            const etype = std.enums.fromInt(entry_mod.EntryType, e.header.entry_type) orelse {
                r.stop("segment {s} holds an entry at byte {d} of unknown type 0x{x:0>2}", .{ name, offset, e.header.entry_type });
                break :walk;
            };
            if (e.header.index != next) {
                r.stop("segment {s} holds entry {d} where {d} was next", .{ name, e.header.index, next });
                break :walk;
            }
            // As a start does: no whole-file checksum covers an unsealed one.
            if (!opened.reader.header.sealed()) e.validate() catch |err| {
                r.stop("segment {s} holds an entry at byte {d} that fails its check ({s})", .{ name, offset, @errorName(err) });
                break :walk;
            };
            try r.note(allocator, &e, etype);
            r.through = next;
            next += 1;
            offset += e.totalSize();
        }
    }
    if (r.damage_len == 0 and r.unreadable_headers > 0) r.stop("{d} segment(s) have a header that will not read", .{r.unreadable_headers});

    // Past the damage: what each file holds, as far as it reads on its own.
    for (files) |f| {
        if (f.first_index > end or f.last_index <= r.through) continue;
        if (f.unreadable) {
            r.config_unknown = true;
            continue;
        }
        const opened = SegmentReader.initFromFile(allocator, f.path) catch |err| {
            if (notNow(err)) |e| return e;
            r.config_unknown = true;
            if (f.holds_skip) r.skips_unread = true;
            continue;
        };
        defer allocator.free(opened.buf);
        var offset: usize = 0;
        const data_len = opened.reader.data_end - opened.reader.data_start;
        while (offset < data_len) {
            const read = opened.reader.readEntryAt(offset);
            const whole = if (read) |*e| opened.reader.header.sealed() or if (e.validate()) |_| true else |_| false else false;
            if (!whole) {
                r.config_unknown = true;
                if (f.holds_skip) r.skips_unread = true;
                break;
            }
            const e = read.?;
            offset += e.totalSize();
            if (e.header.index <= r.through or e.header.index > end) continue;
            const etype = std.enums.fromInt(entry_mod.EntryType, e.header.entry_type) orelse continue;
            try r.note(allocator, &e, etype);
        }
    }
    return r;
}

/// Entries a cut after `after` drops, as far as the readable headers say,
/// and how many of them were committed as last flushed.
pub const Lost = struct { entries: u64, committed: u64, at_least: bool };

pub fn lostAfter(r: *const Readable, after: u64) Lost {
    return .{
        .entries = r.last_index -| after,
        .committed = r.commit -| after,
        .at_least = r.unreadable_headers > 0,
    };
}

/// What a cut after `after` drops, for the operator. Where a header won't
/// read there is no count: the few the others account for, or none, would
/// read as all there is to lose.
pub fn lossText(buf: []u8, r: *const Readable, after: u64, shard: u16) []const u8 {
    const lost = lostAfter(r, after);
    if (!lost.at_least) return std.fmt.bufPrint(buf, "this drops {d} entries, {d} to {d}, from shard {d}, {d} of them committed as last flushed.", .{ lost.entries, after + 1, r.last_index, shard, lost.committed }) catch unreachable;
    const unknown = "a segment's header can't be read, so an unknown number of entries from index {d} on are lost from shard {d}, committed ones possibly among them.";
    if (lost.entries == 0) return std.fmt.bufPrint(buf, unknown, .{ after + 1, shard }) catch unreachable;
    return std.fmt.bufPrint(buf, unknown ++ " The headers that read put it at {d} or more, {d} or more of them committed.", .{ after + 1, shard, lost.entries, lost.committed }) catch unreachable;
}

pub const Aside = snapshot_boot.Aside;

/// The stopped shard's snapshots a salvage after `after` sets aside: those
/// that would keep the shard offline, and every one when the cut may undo a
/// repair, or the log lost its tail. `r` is `readable(dir)`. Renames
/// nothing; free the list.
pub fn snapshotsToSetAside(allocator: std.mem.Allocator, dir: []const u8, shard: u16, r: *const Readable, after: u64) !snapshot_boot.Asides {
    // Where the log ends short of `after`, its end is what a start holds
    // them to.
    const end = if (r.unreadable_headers > 0) after else @min(after, r.last_index);
    var segs_buf: [std.fs.max_path_bytes]u8 = undefined;
    const segs = try std.fmt.bufPrint(&segs_buf, "{s}/segs", .{dir});
    var writer = SegmentWriter.init(allocator, 0);
    defer writer.deinit();
    var dl = try durable_log_mod.DurableLog.init(allocator, &writer, segs);
    defer dl.deinit();
    _ = try dl.recoverActive();
    const Look = struct {
        dl: *durable_log_mod.DurableLog,
        arena: []u8,
        fn entryAt(ctx: *anyopaque, index: u64) durable_log_mod.DurableLog.EntryLook {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            return self.dl.entryAt(index, self.arena);
        }
    };
    const arena = try allocator.alloc(u8, 4 * 1024 * 1024);
    defer allocator.free(arena);
    var look: Look = .{ .dl = &dl, .arena = arena };
    const found = try snapshot_boot.toSetAside(allocator, dir, shard, data_format.CURRENT, end, r.last_index, r.mayUndo(after), .{ .ctx = &look, .last = end, .entryAt = Look.entryAt });
    // With none left an earlier run may have renamed the last and not synced
    // it, and where nothing is left to cut either, `salvage` stops before it
    // would.
    if (found == .list and found.list.len == 0) snapshot_files.syncNames(dir) catch return error.SnapshotNotSetAside;
    return found;
}

pub const SalvageCutError = error{ NoLog, NoLogButSnapshots, EndsBelowSnapshots, KeepsNothing, PastReadable, NothingToCut, PendingCutLower };

pub const Salvage = enum {
    cut,
    /// The log ends at `after` and reads whole: only its snapshots are in
    /// the way.
    aside_only,
};

/// Set `asides` aside, then drop every entry above `after` from the stopped
/// shard `shard` in `dir`, and clear the marker records that name one. `r`
/// is `readable(dir)`, `asides` the list of `snapshotsToSetAside`. Returns
/// the marker records it cleared.
///
/// The snapshots go first: cut first and stopped there, the shard could not
/// start. Stopped anywhere, a second run finishes.
pub fn salvage(allocator: std.mem.Allocator, dir: []const u8, shard: u16, r: *const Readable, after: u64, asides: []const snapshot_boot.Aside) !apply_marker.Held {
    const what = try checkSalvage(r, after, asides.len > 0);
    var segs_buf: [std.fs.max_path_bytes]u8 = undefined;
    const segs = try std.fmt.bufPrint(&segs_buf, "{s}/segs", .{dir});
    var writer = SegmentWriter.init(allocator, 0);
    defer writer.deinit();
    var dl = try durable_log_mod.DurableLog.init(allocator, &writer, segs);
    defer dl.deinit();
    // What a boot would make of the active segment, first: its mark may
    // be behind entries a crash left synced.
    _ = try dl.recoverActive();
    // Refused with nothing renamed.
    if (what == .cut) _ = try dl.salvageCut(after);
    for (asides) |x| {
        var name: [snapshot_files.ASIDE_NAME_LEN + 1]u8 = undefined;
        _ = snapshot_files.setAside(dir, x.s, &name) catch return error.SnapshotNotSetAside;
    }
    // With none to rename too: an earlier run may have renamed one and not
    // synced it. Cut without this, a power cut could bring it back above the
    // log's end.
    snapshot_files.syncNames(dir) catch return error.SnapshotNotSetAside;
    if (what == .aside_only) return apply_marker.clearAbove(dir, shard, after);
    try dl.salvageAfter(after);
    // Read back strictly: nothing past the cut, and no commit past it.
    for (try dl.segments()) |f| if (f.last_index > after) return error.SalvageIncomplete;
    if (try dl.watermark() > after) return error.SalvageIncomplete;
    return apply_marker.clearAbove(dir, shard, after);
}

/// What a salvage of `r` after `after` does, or why it may not. `asides`:
/// there are snapshots to set aside, which is something to do even where
/// nothing is cut. A log that lost its tail, or all of it, reads whole as
/// far as it goes, and only they keep the shard offline.
pub fn checkSalvage(r: *const Readable, after: u64, asides: bool) SalvageCutError!Salvage {
    if (r.last_index == 0 and r.unreadable_headers == 0) {
        if (!asides) return error.NoLog;
        return if (after == 0) .aside_only else error.NoLogButSnapshots;
    }
    if (after == 0) return error.KeepsNothing;
    if (r.pending_cut) |j| if (after > j) return error.PendingCutLower;
    if (after > r.through) return if (asides and r.damage() == null and r.unreadable_headers == 0) error.EndsBelowSnapshots else error.PastReadable;
    if (after >= r.last_index and r.unreadable_headers == 0) return if (asides and r.damage() == null) .aside_only else error.NothingToCut;
    return .cut;
}

// ─── Retired secrets ─────────────────────────────────────────────────────────

/// Secrets `force-members` retired, one per line: the hex SHA-256
/// fingerprint and the Unix time it was retired. A node never links with a
/// retired secret again, at any boot.
pub const RETIRED_FILENAME = "RETIRED_SECRET";

pub fn fingerprint(secret: []const u8) [32]u8 {
    var h = std.crypto.hash.sha2.Sha256.init(.{});
    h.update("flo-retired-secret\x00");
    h.update(secret);
    return h.finalResult();
}

/// When `secret` was retired in this data dir, or null.
pub fn retiredAt(allocator: std.mem.Allocator, data_dir: []const u8, secret: []const u8) !?u64 {
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, "{s}/{s}", .{ data_dir, RETIRED_FILENAME });
    const text = stdx.fs.readFileAlloc(allocator, path, 64 * 1024) catch |err| switch (err) {
        error.FileNotFound => return null,
        else => return err,
    };
    defer allocator.free(text);
    const want = std.fmt.bytesToHex(fingerprint(secret), .lower);
    var lines = std.mem.splitScalar(u8, text, '\n');
    while (lines.next()) |line| {
        var parts = std.mem.splitScalar(u8, line, ' ');
        const fp = parts.next() orelse continue;
        if (!std.mem.eql(u8, fp, &want)) continue;
        return std.fmt.parseInt(u64, parts.next() orelse "0", 10) catch 0;
    }
    return null;
}

/// Record `secret` as retired at `now_s`, durably (tmp, fsync, rename,
/// directory fsync), keeping what was retired before.
pub fn retire(allocator: std.mem.Allocator, data_dir: []const u8, secret: []const u8, now_s: u64) !void {
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, "{s}/{s}", .{ data_dir, RETIRED_FILENAME });
    var tmp_buf: [std.fs.max_path_bytes]u8 = undefined;
    const tmp = try std.fmt.bufPrint(&tmp_buf, "{s}.tmp", .{path});
    const old = stdx.fs.readFileAlloc(allocator, path, 64 * 1024) catch |err| switch (err) {
        error.FileNotFound => try allocator.dupe(u8, ""),
        else => return err,
    };
    defer allocator.free(old);
    const line = try std.fmt.allocPrint(allocator, "{s} {d}\n", .{ &std.fmt.bytesToHex(fingerprint(secret), .lower), now_s });
    defer allocator.free(line);

    const file = try stdx.fs.createFile(tmp, .{});
    errdefer stdx.fs.deleteFile(tmp) catch {};
    {
        defer stdx.fs.closeFile(file);
        try stdx.fs.writeAll(file, old);
        try stdx.fs.writeAll(file, line);
        try stdx.fs.sync(file);
    }
    try stdx.fs.renameDurable(tmp, path);
}

/// `YYYY-MM-DD` of a Unix time, for messages.
pub fn formatDate(buf: *[10]u8, unix_s: u64) []const u8 {
    const day = (std.time.epoch.EpochSeconds{ .secs = unix_s }).getEpochDay();
    const yd = day.calculateYearDay();
    const md = yd.calculateMonthDay();
    return std.fmt.bufPrint(buf, "{d:0>4}-{d:0>2}-{d:0>2}", .{ yd.year, md.month.numeric(), md.day_index + 1 }) catch buf[0..0];
}

// ─── Tests ───────────────────────────────────────────────────────────────────

const testing = std.testing;

fn writeLog(dir: []const u8, entries: []const Entry, commit: u64) !void {
    var segs_buf: [std.fs.max_path_bytes]u8 = undefined;
    const segs = try std.fmt.bufPrint(&segs_buf, "{s}/segs", .{dir});
    try stdx.fs.makePath(segs);
    var w = SegmentWriter.init(testing.allocator, 0);
    defer w.deinit();
    for (entries) |*e| try w.addEntry(e);
    w.commit_index_at_seal = commit;
    try w.writeToFile(segs);
}

test "offline: inspect reads the log's range, term and latest config; force-members makes this node the only voter, in the same cluster at the next generation" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try stdx.fs.dirRealpathAlloc(tmp.dir, testing.allocator, ".");
    defer testing.allocator.free(root);
    var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dir = try groupDir(&dir_buf, root);
    try stdx.fs.makePath(dir);

    var cfg_buf: [membership.MAX_SIZE]u8 = undefined;
    // Ids up to 7 were used; 7 has left.
    const before = membership.Config.founding(1, @splat(0x5c)).withJoiner(2, true).withJoiner(3, true).withJoiner(7, false).without(7, 5);
    var es: [3]Entry = .{
        entry_mod.buildEntry(.raft_noop, entry_mod.Flags.NONE, 1, 1, 10, ""),
        entry_mod.buildEntry(.raft_config, entry_mod.Flags.NONE, 1, 2, 20, membership.encode(&before, &cfg_buf)),
        entry_mod.buildEntry(.raft_noop, entry_mod.Flags.NONE, 4, 3, 30, ""),
    };
    for (&es) |*e| e.header.crc32c = e.computeCrc();
    try writeLog(dir, &es, 2);
    try hard_state_mod.save(dir, .{ .node_id = 2, .term = 5, .voted_for = 3, .lost_log = true });

    var sum = try summarize(testing.allocator, root);
    try testing.expectEqual(@as(u64, 1), sum.first_index);
    try testing.expectEqual(@as(u64, 3), sum.last_index);
    try testing.expectEqual(@as(u64, 4), sum.last_term);
    try testing.expectEqual(@as(u64, 2), sum.commit);
    try testing.expectEqual(@as(u64, 2), sum.config_index);
    try testing.expectEqualSlices(u32, &.{ 1, 2, 3 }, sum.configMembers());

    try forceMembers(testing.allocator, root, &sum);
    var after = try summarize(testing.allocator, root);
    try testing.expectEqual(@as(u64, 4), after.last_index);
    try testing.expectEqual(@as(u64, 4), after.commit);
    try testing.expectEqual(@as(u64, 4), after.config_index);
    try testing.expectEqual(@as(u64, 5), after.config_term);
    try testing.expectEqualSlices(u32, &.{2}, after.configMembers());
    try testing.expectEqualSlices(u8, &before.cluster_id, &after.config.cluster_id);
    try testing.expectEqual(before.generation + 1, after.config.generation);
    try testing.expectEqual(@as(u32, 8), after.config.next_id);
    try testing.expect(!after.hard_state.?.lost_log);
    // Stamped after the entry before it, so applying it doesn't halt.
    try testing.expect(after.last_stamp > 30);
}

test "offline: force-members refuses a data dir with no log" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try stdx.fs.dirRealpathAlloc(tmp.dir, testing.allocator, ".");
    defer testing.allocator.free(root);
    var sum = try summarize(testing.allocator, root);
    try testing.expectError(error.NoLog, forceMembers(testing.allocator, root, &sum));
}

test "offline: force-members refuses a log with no member list, and writes nothing" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try stdx.fs.dirRealpathAlloc(tmp.dir, testing.allocator, ".");
    defer testing.allocator.free(root);
    var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dir = try groupDir(&dir_buf, root);
    try stdx.fs.makePath(dir);
    // A founder that crashed after its term's no-op, before its config.
    var es: [1]Entry = .{entry_mod.buildEntry(.raft_noop, entry_mod.Flags.NONE, 1, 1, 10, "")};
    for (&es) |*e| e.header.crc32c = e.computeCrc();
    try writeLog(dir, &es, 1);
    try hard_state_mod.save(dir, .{ .node_id = 1, .term = 1, .voted_for = 1, .lost_log = false });

    var sum = try summarize(testing.allocator, root);
    try testing.expectError(error.NoConfig, forceMembers(testing.allocator, root, &sum));
    try testing.expectEqual(@as(u64, 1), (try summarize(testing.allocator, root)).last_index);
}

test "offline: a retired secret is recognised, with when, and others are not" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try stdx.fs.dirRealpathAlloc(tmp.dir, testing.allocator, ".");
    defer testing.allocator.free(root);
    try testing.expectEqual(@as(?u64, null), try retiredAt(testing.allocator, root, "old"));
    try retire(testing.allocator, root, "old", 1_760_000_000);
    try retire(testing.allocator, root, "older", 1_700_000_000);
    try testing.expectEqual(@as(?u64, 1_760_000_000), try retiredAt(testing.allocator, root, "old"));
    try testing.expectEqual(@as(?u64, 1_700_000_000), try retiredAt(testing.allocator, root, "older"));
    try testing.expectEqual(@as(?u64, null), try retiredAt(testing.allocator, root, "new"));
    var d: [10]u8 = undefined;
    try testing.expectEqualStrings("2025-10-09", formatDate(&d, 1_760_000_000));
}

test "offline: a skip is only of the entry the shard is halted at, and never of a config, a no-op, a skip or a namespace create" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try stdx.fs.dirRealpathAlloc(tmp.dir, testing.allocator, ".");
    defer testing.allocator.free(root);
    var cfg_buf: [membership.MAX_SIZE]u8 = undefined;
    var es: [5]Entry = .{
        entry_mod.buildEntry(.raft_noop, entry_mod.Flags.NONE, 1, 1, 10, ""),
        entry_mod.buildEntry(.raft_config, entry_mod.Flags.NONE, 1, 2, 20, membership.encode(&membership.Config.ofVoters(&.{1}), &cfg_buf)),
        entry_mod.buildEntry(.repair_skip, entry_mod.Flags.NONE, 1, 3, 30, ""),
        entry_mod.buildEntry(.namespace_create, entry_mod.Flags.NONE, 1, 4, 40, "c"),
        entry_mod.buildEntry(.kv_put, entry_mod.Flags.NONE, 1, 5, 50, "x"),
    };
    for (&es) |*e| e.header.crc32c = e.computeCrc();
    try testing.expectError(error.NotHalted, skippable(root, 0, &es[4]));
    var m = try apply_marker.Marker.open(root, 0);
    defer m.close();
    // Even halted there.
    for (es[0..4], [_]anyerror{ error.NotSkippable, error.NotSkippable, error.IsSkip, error.NamespaceEntry }) |*e, want| {
        m.halted(e.header.index, e.header.term, e.header.crc32c);
        try testing.expectError(want, skippable(root, 0, e));
    }
    m.halted(5, 1, es[4].header.crc32c);
    try skippable(root, 0, &es[4]);
    try testing.expectError(error.NotHalted, skippable(root, 1, &es[4]));
    m.halted(5, 2, es[4].header.crc32c);
    try testing.expectError(error.NotHalted, skippable(root, 0, &es[4]));
}

test "offline: an entry the repair can't read for a resource failure is not taken as missing from the log" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try stdx.fs.dirRealpathAlloc(tmp.dir, testing.allocator, ".");
    defer testing.allocator.free(dir);
    try writeLog(dir, &kvEntries(1, 3), 3);
    var arena: [1024]u8 = undefined;
    try testing.expectEqual(@as(u64, 2), (try entryAt(testing.allocator, dir, 2, &arena)).header.index);
    try testing.expectError(error.NotInLog, entryAt(testing.allocator, dir, 9, &arena));
    // Reading the segment in fails to allocate: a "not now", not a hole.
    var blocked = false;
    for (0..64) |n| {
        var failing = testing.FailingAllocator.init(testing.allocator, .{ .fail_index = n });
        _ = entryAt(failing.allocator(), dir, 2, &arena) catch |err| {
            // An allocation outside the read (the listing) may fail first.
            if (err == error.NotInLog) return error.TakenAsMissing;
            if (err == error.LogReadBlocked) blocked = true;
            continue;
        };
        break;
    }
    try testing.expect(blocked);
}

test "offline: salvage takes a segment it can't read for a resource failure as not now, never as damage to cut at" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try stdx.fs.dirRealpathAlloc(tmp.dir, testing.allocator, ".");
    defer testing.allocator.free(dir);
    try writeLog(dir, &kvEntries(1, 3), 3);
    try writeLog(dir, &kvEntries(4, 3), 6);
    // Each allocation in turn fails: whatever the read comes to, it is the
    // log read whole, or a refusal, never stopped short at a segment it
    // couldn't allocate for, which would offer to cut the rest.
    var blocked = false;
    var n: usize = 0;
    while (true) : (n += 1) {
        var failing = testing.FailingAllocator.init(testing.allocator, .{ .fail_index = n });
        var r = readable(failing.allocator(), dir) catch |err| {
            if (err == error.LogReadBlocked) blocked = true;
            continue;
        };
        defer r.deinit(failing.allocator());
        try testing.expect(r.damage() == null);
        try testing.expectEqual(@as(u64, 6), r.through);
        if (!failing.has_induced_failure) break;
    }
    try testing.expect(blocked);
}

test "offline: a segment read that fails for a resource or IO failure is refused, never offered a cut; only damage is" {
    try testing.expectEqual(@as(?anyerror, error.LogReadBlocked), notNow(error.OutOfMemory));
    try testing.expectEqual(@as(?anyerror, error.LogReadBlocked), notNow(error.ProcessFdQuotaExceeded));
    // An IO failure may pass on a retry: a cut offered on it would delete
    // committed segments from a whole log.
    try testing.expectEqual(@as(?anyerror, error.LogDiskFailing), notNow(error.InputOutput));
    try testing.expectEqual(@as(?anyerror, error.LogDiskFailing), notNow(error.Unexpected));
    // Gone or unreadable as written: damage, and a cut may be offered.
    try testing.expectEqual(@as(?anyerror, null), notNow(error.FileNotFound));
    try testing.expectEqual(@as(?anyerror, error.LogDiskFailing), notNow(error.AccessDenied));
}

fn kvEntries(comptime first: u64, comptime n: usize) [n]Entry {
    var es: [n]Entry = undefined;
    for (&es, 0..) |*e, i| {
        e.* = entry_mod.buildEntry(.kv_put, entry_mod.Flags.NONE, 1, first + i, (first + i) * 10, "v");
        e.header.crc32c = e.computeCrc();
    }
    return es;
}

fn damageSegment(dir: []const u8, first: u64, at: usize) !void {
    var name_buf: [64]u8 = undefined;
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, "{s}/segs/{s}", .{ dir, @import("../storage/ual/segment.zig").segmentFilename(&name_buf, first).? });
    const bytes = try stdx.fs.readFileAlloc(testing.allocator, path, 1 << 20);
    defer testing.allocator.free(bytes);
    bytes[at] ^= 0xff;
    const file = try stdx.fs.createFile(path, .{});
    defer stdx.fs.closeFile(file);
    try stdx.fs.writeAll(file, bytes);
}

test "offline: salvage reads up to a header that won't read, counts what lies past it as lost, and keeps the rest" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try stdx.fs.dirRealpathAlloc(tmp.dir, testing.allocator, ".");
    defer testing.allocator.free(dir);
    try writeLog(dir, &kvEntries(1, 3), 3);
    try writeLog(dir, &kvEntries(4, 3), 6);
    try writeLog(dir, &kvEntries(7, 3), 8);
    try damageSegment(dir, 4, 0);

    var r = try readable(testing.allocator, dir);
    defer r.deinit(testing.allocator);
    try testing.expectEqual(@as(u64, 3), r.through);
    try testing.expectEqual(@as(u64, 9), r.last_index);
    try testing.expectEqual(@as(u64, 8), r.commit);
    try testing.expect(std.mem.indexOf(u8, r.damage().?, "0000000004.flseg") != null);
    const lost = lostAfter(&r, 3);
    try testing.expectEqual(@as(u64, 6), lost.entries);
    try testing.expectEqual(@as(u64, 5), lost.committed);
    try testing.expect(lost.at_least);
    // At or past the damage: refused, not clamped.
    try testing.expectError(error.PastReadable, checkSalvage(&r, 4, false));

    const crashed = kvEntries(7, 1)[0];
    try apply_marker.writeCrashForTest(dir, 2, &crashed, apply_marker.build_name);
    {
        var m = try apply_marker.Marker.open(dir, 2);
        defer m.close();
        m.halted(5, 1, 0);
    }
    const cleared = try salvage(testing.allocator, dir, 2, &r, 2, &.{});
    try testing.expectEqual(@as(u64, 7), cleared.crash.?.index);
    try testing.expectEqual(@as(u64, 5), cleared.halt.?.index);
    const held = apply_marker.read(dir, 2);
    try testing.expect(held.crash == null and held.halt == null);

    const after = try summarizeDir(testing.allocator, dir);
    try testing.expectEqual(@as(u64, 2), after.last_index);
    try testing.expectEqual(@as(u64, 2), after.commit);
    try testing.expect(!after.truncation_pending);
}

test "offline: salvage stops at a segment whose entries fail their checksum, and refuses a cut with nothing to drop" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try stdx.fs.dirRealpathAlloc(tmp.dir, testing.allocator, ".");
    defer testing.allocator.free(dir);
    try writeLog(dir, &kvEntries(1, 2), 2);
    try writeLog(dir, &kvEntries(3, 2), 4);
    var r = try readable(testing.allocator, dir);
    defer r.deinit(testing.allocator);
    try testing.expectEqual(@as(u64, 4), r.through);
    try testing.expect(r.damage() == null);
    try testing.expectError(error.NothingToCut, checkSalvage(&r, 4, false));
    try testing.expectEqual(Salvage.cut, try checkSalvage(&r, 3, false));

    try damageSegment(dir, 3, @import("../storage/ual/segment.zig").HEADER_SIZE + 2);
    r.deinit(testing.allocator);
    r = try readable(testing.allocator, dir);
    try testing.expectEqual(@as(u64, 2), r.through);
    try testing.expect(std.mem.indexOf(u8, r.damage().?, "unreadable") != null);
    const lost = lostAfter(&r, 2);
    try testing.expectEqual(@as(u64, 2), lost.entries);
    try testing.expect(!lost.at_least);
    _ = try salvage(testing.allocator, dir, 0, &r, 2, &.{});
    try testing.expectEqual(@as(u64, 2), (try summarizeDir(testing.allocator, dir)).last_index);
}

test "offline: salvage keeps a lower pending cut and refuses one above it" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try stdx.fs.dirRealpathAlloc(tmp.dir, testing.allocator, ".");
    defer testing.allocator.free(dir);
    try writeLog(dir, &kvEntries(1, 6), 6);
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const intent = try std.fmt.bufPrint(&path_buf, "{s}/segs/{s}", .{ dir, durable_log_mod.INTENT_FILENAME });
    const f = try stdx.fs.createFile(intent, .{});
    try stdx.fs.writeAll(f, "4\n");
    stdx.fs.closeFile(f);

    var r = try readable(testing.allocator, dir);
    defer r.deinit(testing.allocator);
    try testing.expectEqual(@as(?u64, 4), r.pending_cut);
    try testing.expectEqual(@as(u64, 4), r.through);
    try testing.expectEqual(@as(u64, 4), r.last_index);
    // Committed as far as the pending cut keeps.
    try testing.expectEqual(@as(u64, 4), r.commit);
    try testing.expectError(error.PendingCutLower, checkSalvage(&r, 5, false));
    _ = try salvage(testing.allocator, dir, 0, &r, 3, &.{});
    const after = try summarizeDir(testing.allocator, dir);
    try testing.expectEqual(@as(u64, 3), after.last_index);
    try testing.expect(!after.truncation_pending);
}

test "offline: salvage names a repair the cut drops whose skipped entry it keeps" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try stdx.fs.dirRealpathAlloc(tmp.dir, testing.allocator, ".");
    defer testing.allocator.free(dir);
    var es = kvEntries(1, 4);
    var p: [repair.Skip.MAX_PAYLOAD]u8 = undefined;
    // Entry 4 skips entry 2.
    es[3] = entry_mod.buildEntry(.repair_skip, entry_mod.Flags.NONE, 1, 4, 40, repair.Skip.of(&es[1], "test").encode(&p));
    es[3].header.crc32c = es[3].computeCrc();
    try writeLog(dir, &es, 4);
    try writeLog(dir, &kvEntries(5, 2), 6);

    var r = try readable(testing.allocator, dir);
    defer r.deinit(testing.allocator);
    try testing.expect(!r.skips_unread);
    var out: [8]Readable.SkipAt = undefined;
    const undone = r.undone(3, &out);
    try testing.expectEqual(@as(usize, 1), undone.len);
    try testing.expectEqual(Readable.SkipAt{ .at = 4, .skipped = 2 }, undone[0]);
    // Kept with it, or dropped with it: nothing undone.
    try testing.expectEqual(@as(usize, 0), r.undone(4, &out).len);
    try testing.expectEqual(@as(usize, 0), r.undone(1, &out).len);
}

test "offline: salvage finds a repair past the damage, and one it can't read there is unread" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try stdx.fs.dirRealpathAlloc(tmp.dir, testing.allocator, ".");
    defer testing.allocator.free(dir);
    // 1-2, then 3-4 (damaged), then 5-6 where entry 6 skips entry 2.
    const kept = kvEntries(1, 2);
    try writeLog(dir, &kept, 2);
    try writeLog(dir, &kvEntries(3, 2), 4);
    var es = kvEntries(5, 2);
    var p: [repair.Skip.MAX_PAYLOAD]u8 = undefined;
    es[1] = entry_mod.buildEntry(.repair_skip, entry_mod.Flags.NONE, 1, 6, 60, repair.Skip.of(&kept[1], "test").encode(&p));
    es[1].header.crc32c = es[1].computeCrc();
    try writeLog(dir, &es, 6);
    try damageSegment(dir, 3, 0);

    var r = try readable(testing.allocator, dir);
    defer r.deinit(testing.allocator);
    try testing.expectEqual(@as(u64, 2), r.through);
    var out: [8]Readable.SkipAt = undefined;
    const undone = r.undone(2, &out);
    try testing.expectEqual(@as(usize, 1), undone.len);
    try testing.expectEqual(Readable.SkipAt{ .at = 6, .skipped = 2 }, undone[0]);
    try testing.expect(!r.skips_unread);
    try testing.expect(!r.saw_config);

    // The skip's own file damaged too: what it skips is unknown.
    try damageSegment(dir, 5, @import("../storage/ual/segment.zig").HEADER_SIZE + 2);
    var r2 = try readable(testing.allocator, dir);
    defer r2.deinit(testing.allocator);
    try testing.expect(r2.skips_unread);
    try testing.expectEqual(@as(usize, 0), r2.undone(2, &out).len);
}

test "offline: salvage sees a config past the damage, and refuses a cut that keeps nothing" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try stdx.fs.dirRealpathAlloc(tmp.dir, testing.allocator, ".");
    defer testing.allocator.free(dir);
    try writeLog(dir, &kvEntries(1, 2), 2);
    try writeLog(dir, &kvEntries(3, 2), 4);
    var cfg_buf: [membership.MAX_SIZE]u8 = undefined;
    var cfg = [_]Entry{entry_mod.buildEntry(.raft_config, entry_mod.Flags.NONE, 1, 5, 50, membership.encode(&membership.Config.ofVoters(&.{ 1, 2 }), &cfg_buf))};
    cfg[0].header.crc32c = cfg[0].computeCrc();
    try writeLog(dir, &cfg, 5);
    try damageSegment(dir, 3, 0);
    var r = try readable(testing.allocator, dir);
    defer r.deinit(testing.allocator);
    try testing.expectEqual(@as(u64, 2), r.through);
    try testing.expect(r.saw_config);
    try testing.expect(r.config_unknown); // the damaged header itself
    try testing.expectError(error.KeepsNothing, checkSalvage(&r, 0, false));
}

test "offline: inspect after a crash that lost the active segment's mark reports every entry, as a boot would" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try stdx.fs.dirRealpathAlloc(tmp.dir, testing.allocator, ".");
    defer testing.allocator.free(root);
    var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dir = try groupDir(&dir_buf, root);
    var segs_buf: [std.fs.max_path_bytes]u8 = undefined;
    const segs = try std.fmt.bufPrint(&segs_buf, "{s}/segs", .{dir});
    try stdx.fs.makePath(segs);
    const segment = @import("../storage/ual/segment.zig");
    var writer = SegmentWriter.init(testing.allocator, 0);
    defer writer.deinit();
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    var path: []const u8 = undefined;
    var early: [segment.HEADER_SIZE]u8 = undefined;
    {
        var dl = try durable_log_mod.DurableLog.init(testing.allocator, &writer, segs);
        defer dl.deinit();
        for (1..7) |i| {
            var e = entry_mod.buildEntry(.raft_noop, entry_mod.Flags.NONE, 1, i, i * 10, "");
            e.header.crc32c = e.computeCrc();
            try writer.addEntry(&e);
            if (i == 3 or i == 6) try dl.flush(i);
            if (i == 3) {
                path = try std.fmt.bufPrint(&path_buf, "{s}", .{(try dl.segments())[0].path});
                const f = try stdx.fs.openFile(path, .{});
                defer stdx.fs.closeFile(f);
                _ = try stdx.fs.readAt(f, &early, 0);
            }
        }
    }
    // The second flush's mark lost: the header as after the first.
    {
        const f = try stdx.fs.openFile(path, .{ .mode = .read_write });
        defer stdx.fs.closeFile(f);
        try stdx.fs.writeAt(f, &early, 0);
    }
    const sum = try summarizeDir(testing.allocator, dir);
    try testing.expectEqual(@as(u64, 6), sum.last_index);
}

test "offline: what a cut drops is counted and named, and said to be unknown where a header won't read" {
    var buf: [400]u8 = undefined;
    var r: Readable = .{ .last_index = 9, .commit = 8 };
    try testing.expectEqualStrings("this drops 6 entries, 4 to 9, from shard 2, 5 of them committed as last flushed.", lossText(&buf, &r, 3, 2));
    r.unreadable_headers = 1;
    const some = lossText(&buf, &r, 3, 2);
    try testing.expect(std.mem.startsWith(u8, some, "a segment's header can't be read, so an unknown number of entries from index 4 on are lost from shard 2"));
    try testing.expect(std.mem.endsWith(u8, some, "at 6 or more, 5 or more of them committed."));
    // The newest segment's: no header says anything was lost.
    const none = lossText(&buf, &r, 9, 2);
    try testing.expect(std.mem.indexOf(u8, none, "an unknown number of entries from index 10 on are lost") != null);
    try testing.expect(std.mem.indexOf(u8, none, " 0 ") == null);
    // Every number at its longest fits.
    r.last_index = std.math.maxInt(u64);
    r.commit = std.math.maxInt(u64);
    _ = lossText(&buf, &r, 1, std.math.maxInt(u16));
    r.unreadable_headers = 0;
    _ = lossText(&buf, &r, 1, std.math.maxInt(u16));
}

test "offline: a newest segment cut short in its header is a loss of unknown size, never of none" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try stdx.fs.dirRealpathAlloc(tmp.dir, testing.allocator, ".");
    defer testing.allocator.free(dir);
    try writeLog(dir, &kvEntries(1, 3), 3);
    try writeLog(dir, &kvEntries(4, 1), 4);
    const path = try std.fmt.allocPrint(testing.allocator, "{s}/segs/{d:0>10}.flseg", .{ dir, 4 });
    defer testing.allocator.free(path);
    {
        // The one `writeLog` made.
        stdx.fs.closeFile(try stdx.fs.openFile(path, .{}));
        const file = try stdx.fs.createFile(path, .{});
        defer stdx.fs.closeFile(file);
        try stdx.fs.writeAll(file, "FLSG");
    }
    var r = try readable(testing.allocator, dir);
    defer r.deinit(testing.allocator);
    try testing.expectEqual(Salvage.cut, try checkSalvage(&r, r.through, false));
    var buf: [400]u8 = undefined;
    try testing.expectEqualStrings("a segment's header can't be read, so an unknown number of entries from index 4 on are lost from shard 0, committed ones possibly among them.", lossText(&buf, &r, r.through, 0));
}

test "offline: the entry a shard went offline at is its log's own, and entry 1 is never worth cutting at" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try stdx.fs.dirRealpathAlloc(tmp.dir, testing.allocator, ".");
    defer testing.allocator.free(dir);
    const es = kvEntries(1, 3);
    try writeLog(dir, &es, 3);
    var gone = es[1];
    gone.header.term += 1;
    for ([_]struct { *const Entry, bool, bool }{
        .{ &es[1], true, true },
        .{ &es[0], true, false },
        // The log holds another entry there now.
        .{ &gone, false, false },
    }) |x| {
        {
            var m = try apply_marker.Marker.open(dir, 0);
            defer m.close();
            m.lone = true;
            m.wentOffline(x[0], true, true);
        }
        const d = stoppedAt(testing.allocator, dir, 0, false);
        try testing.expectEqual(x[1], d != null);
        if (d) |s| {
            try testing.expectEqual(x[0].header.index, s.at);
            try testing.expectEqual(x[2], s.cut);
        }
    }
}

test "offline: a record of another entry at the index suggests no cut" {
    const es = kvEntries(1, 2);
    var other = es[1];
    other.header.term += 1;
    var crc = es[1];
    crc.header.crc32c +%= 1;
    for ([_]struct { *const Entry, bool }{ .{ &es[1], true }, .{ &other, false }, .{ &crc, false } }) |x| {
        const h = &x[0].header;
        const rec: apply_marker.Crash = .{ .shard = 0, .index = h.index, .term = h.term, .entry_crc = h.crc32c, .never_applied = true };
        var d: silent_loss.Damage = .notApplied(.applier_failed, &es[1], "kv_put", true);
        advise(testing.allocator, &d, rec, "", true, false);
        try testing.expectEqual(x[1], d.cut);
    }
}

test "offline: a salvage names what took access away, a lowered grant with its old role, and not one that adds, raises or follows a removal" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try stdx.fs.dirRealpathAlloc(tmp.dir, testing.allocator, ".");
    defer testing.allocator.free(dir);
    const Set = access_entries.GrantSet;
    var bufs: [11][512]u8 = undefined;
    var es = [_]Entry{
        entry_mod.buildEntry(.access_auth_init, entry_mod.Flags.NONE, 1, 1, 1, try access_entries.AuthInit.encodeInto(&bufs[0], .{ .principal_id = 1, .key_id = 1, .sha256 = &@as([32]u8, @splat(7)) })),
        entry_mod.buildEntry(.access_grant, entry_mod.Flags.NONE, 1, 2, 2, try Set.encodeInto(&bufs[1], .{ .principal_id = 2, .role = .writer, .pattern = "team-*" })),
        entry_mod.buildEntry(.access_grant, entry_mod.Flags.NONE, 1, 3, 3, try Set.encodeInto(&bufs[2], .{ .principal_id = 2, .role = .reader, .pattern = "team-*" })),
        entry_mod.buildEntry(.access_grant, entry_mod.Flags.NONE, 1, 4, 4, try Set.encodeInto(&bufs[3], .{ .principal_id = 1, .role = .reader, .pattern = "*" })),
        entry_mod.buildEntry(.access_ungrant, entry_mod.Flags.NONE, 1, 5, 5, try access_entries.Ungrant.encodeInto(&bufs[4], .{ .principal_id = 2, .pattern = "team-*" })),
        entry_mod.buildEntry(.access_key_revoke, entry_mod.Flags.NONE, 1, 6, 6, try access_entries.KeyRevoke.encodeInto(&bufs[5], .{ .key_id = 9, .principal_id = 2 })),
        entry_mod.buildEntry(.access_principal_enable, entry_mod.Flags.NONE, 1, 7, 7, try access_entries.Enable.encodeInto(&bufs[6], .{ .principal_id = 2, .enabled = false })),
        entry_mod.buildEntry(.access_grant, entry_mod.Flags.NONE, 1, 8, 8, try Set.encodeInto(&bufs[7], .{ .principal_id = 3, .role = .reader, .pattern = "x" })),
        entry_mod.buildEntry(.access_grant, entry_mod.Flags.NONE, 1, 9, 9, try Set.encodeInto(&bufs[8], .{ .principal_id = 3, .role = .writer, .pattern = "x" })),
        entry_mod.buildEntry(.access_ungrant, entry_mod.Flags.NONE, 1, 10, 10, try access_entries.Ungrant.encodeInto(&bufs[9], .{ .principal_id = 3, .pattern = "x" })),
        // Lower than the one removed, but it takes nothing away.
        entry_mod.buildEntry(.access_grant, entry_mod.Flags.NONE, 1, 11, 11, try Set.encodeInto(&bufs[10], .{ .principal_id = 3, .role = .reader, .pattern = "x" })),
    };
    for (&es) |*e| e.header.crc32c = e.computeCrc();
    try writeLog(dir, &es, 11);
    var r = try readable(testing.allocator, dir);
    defer r.deinit(testing.allocator);
    const want = [_][]const u8{
        "entry 3 lowered principal 2 from writer to reader on team-*",
        "entry 4 lowered principal 1 from admin to reader on *",
        "entry 5 removed principal 2's grant on team-*",
        "entry 6 revoked key 9",
        "entry 7 disabled principal 2",
        "entry 10 removed principal 3's grant on x",
    };
    try testing.expectEqual(want.len, r.removals.items.len);
    var buf: [256]u8 = undefined;
    for (want, r.removals.items) |w, x| try testing.expectEqualStrings(w, try std.fmt.bufPrint(&buf, "{f}", .{x}));
}

test "offline: a skip of any entry on keys may leave access working, but one that only makes a key, a principal or the first admin" {
    for (std.enums.values(entry_mod.EntryType)) |t| {
        errdefer std.debug.print("{t}\n", .{t});
        const adds = t == .access_principal_create or t == .access_key_create or t == .access_auth_init;
        try testing.expectEqual(std.mem.startsWith(u8, @tagName(t), "access_") and !adds, mayTakeAccess(t));
    }
}

test "offline: a pattern a principal is made with twice keeps its higher role, so a lower one later is named" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try stdx.fs.dirRealpathAlloc(tmp.dir, testing.allocator, ".");
    defer testing.allocator.free(dir);
    var bufs: [3][512]u8 = undefined;
    var w: @import("../protocol/schema.zig").Writer = .{ .buf = &bufs[2] };
    for ([_]access_entries.Role{ .writer, .reader }) |role| try access_entries.Grant.encode(&w, .{ .role = role, .pattern = "x" });
    var es = [_]Entry{
        entry_mod.buildEntry(.access_principal_create, entry_mod.Flags.NONE, 1, 1, 1, try access_entries.PrincipalCreate.encodeInto(&bufs[0], .{ .principal_id = 2, .name = "ci", .grants = .{ .bytes = w.written(), .count = 2 } })),
        entry_mod.buildEntry(.access_grant, entry_mod.Flags.NONE, 1, 2, 2, try access_entries.GrantSet.encodeInto(&bufs[1], .{ .principal_id = 2, .role = .reader, .pattern = "x" })),
    };
    for (&es) |*e| e.header.crc32c = e.computeCrc();
    try writeLog(dir, &es, 2);
    var r = try readable(testing.allocator, dir);
    defer r.deinit(testing.allocator);
    try testing.expectEqual(@as(usize, 1), r.removals.items.len);
    var buf: [256]u8 = undefined;
    try testing.expectEqualStrings("entry 2 lowered principal 2 from writer to reader on x", try std.fmt.bufPrint(&buf, "{f}", .{r.removals.items[0]}));
}

test "offline: a salvage says some removals can't be named wherever the log lost entries, damaged or not" {
    var r: Readable = .{ .first_index = 1, .through = 5, .last_index = 5 };
    // Whole, with a snapshot only the cut is below.
    try testing.expect(!r.removalsUnread(&.{}));
    try testing.expect(!r.removalsUnread(&.{ .{ .s = 5, .why = .past_cut }, .{ .s = 2, .why = .repair_undone } }));
    // Its end is gone, or it holds another entry than it did.
    try testing.expect(r.removalsUnread(&.{.{ .s = 6, .why = .past_cut }}));
    try testing.expect(r.removalsUnread(&.{.{ .s = 3, .why = .changed }}));
    r.pending_cut = 5;
    try testing.expect(r.removalsUnread(&.{}));
    r.pending_cut = null;
    r.stop("segment {s} is unreadable", .{"x"});
    try testing.expect(r.removalsUnread(&.{}));
}

test "offline: no cut is suggested where a snapshot can't be read, since it may prove the entry applied here" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try stdx.fs.dirRealpathAlloc(tmp.dir, testing.allocator, ".");
    defer testing.allocator.free(dir);
    const es = kvEntries(1, 3);
    try writeLog(dir, &es, 3);
    {
        var m = try apply_marker.Marker.open(dir, 0);
        defer m.close();
        m.lone = true;
        m.wentOffline(&es[1], true, true);
    }
    try testing.expect(stoppedAt(testing.allocator, dir, 0, false).?.cut);

    var bufs: [3][std.fs.max_path_bytes]u8 = undefined;
    const all = try std.fmt.bufPrintSentinel(&bufs[0], "{s}/snapshots", .{dir}, 0);
    const one = try std.fmt.bufPrintSentinel(&bufs[1], "{s}/{d:0>20}", .{ all, 3 }, 0);
    const root = try std.fmt.bufPrintSentinel(&bufs[2], "{s}/root", .{one}, 0);
    for ([_][:0]const u8{ all, one }) |p| try testing.expectEqual(@as(c_int, 0), std.c.mkdir(p, 0o700));
    // With no root yet, it was never finished.
    try testing.expect(stoppedAt(testing.allocator, dir, 0, false).?.cut);
    // Not the node's own file.
    try testing.expectEqual(@as(c_int, 0), std.c.symlink("elsewhere", root));
    var d = stoppedAt(testing.allocator, dir, 0, false).?;
    try testing.expect(!d.cut and d.snapshot == 0);
    // One that is, past the entry: it did apply.
    try testing.expectEqual(@as(c_int, 0), std.c.unlink(root));
    const fd = std.c.open(root, .{ .ACCMODE = .WRONLY, .CREAT = true, .CLOEXEC = true }, @as(std.c.mode_t, 0o600));
    try testing.expect(fd >= 0);
    _ = std.c.close(fd);
    d = stoppedAt(testing.allocator, dir, 0, false).?;
    try testing.expect(!d.cut and d.snapshot == 3);
}
