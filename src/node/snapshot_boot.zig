//! Which of a shard's snapshots a boot starts from, if any, and what one on
//! disk says about the log. Reads and decides; the shard acts on the answer.
//!
//! A snapshot's root is written only once the log is on disk through its
//! index, and a node alone never rewrites its log. So a snapshot past the
//! log's end, or of another entry than the log holds, proves that the log
//! lost or changed writes it had acknowledged. Booting from anything else
//! would then start without them and say nothing: the shard goes offline
//! instead.
//!
//! One past the end is looked for whatever the snapshots setting is: its
//! name is enough. One of another entry is seen only by a start from a
//! snapshot, and only down to the first that can be used: a snapshot taken
//! after the change agrees with the log, and hides the older one.

const std = @import("std");
const files = @import("../storage/snapshot_files.zig");
const durable_log = @import("../storage/durable_log.zig");
const snapshot = @import("../storage/snapshot.zig");
const load = @import("snapshot_load.zig");
const repair = @import("repair.zig");
const Allocator = std.mem.Allocator;
const Reader = files.Reader;

/// What stops a node from starting, in the words its operator needs.
pub const Refuse = union(enum) {
    /// A file or directory there isn't one this node made.
    not_ours: Reader.Wrong,
    /// A whole root, but another shard's or node's.
    other_owner: struct { s: u64, owner: load.Owner },
    /// No descriptors or memory left. `s` is 0 for the listing.
    blocked: struct { s: u64 },
    /// The disk wouldn't list `snapshots/`, or say whether the snapshot at
    /// `s`, past the log's end, has a root.
    unreadable: struct { s: u64 },

    pub fn format(self: Refuse, w: *std.Io.Writer) std.Io.Writer.Error!void {
        switch (self) {
            .not_ours => |x| {
                try path(w, x.s);
                if (x.name().len > 0) try w.print("/{s}", .{x.name()});
                try w.print(" {s}. Nothing Flo does leaves it so: look at what it is, then put it right or move it away", .{x.why.text()});
            },
            .other_owner => |x| {
                try path(w, x.s);
                try w.print(" holds a snapshot of shard {d} on node {d}; the directories come from different places", .{ x.owner.shard_id, x.owner.node_id });
            },
            .blocked => |x| {
                try path(w, x.s);
                try w.writeAll(" can't be read now: no file descriptors or memory left. Free some or raise the limit, then restart");
            },
            .unreadable => |x| {
                try path(w, x.s);
                try w.writeAll(" can't be read; the disk may be failing");
            },
        }
    }

    fn path(w: *std.Io.Writer, s: u64) std.Io.Writer.Error!void {
        try w.writeAll(snapshot.DIR);
        if (s > 0) try w.print("/{d:0>20}", .{s});
    }
};

/// What the names under `snapshots/` say, before any root is read.
pub const Census = union(enum) {
    /// Nothing there is a snapshot.
    none,
    /// Open, with what it lists; the caller closes both.
    found: Open,
    /// The newest snapshot past the log's end.
    past_end: u64,
    refuse: Refuse,

    pub const Open = struct {
        reader: Reader,
        list: []Reader.Found,

        pub fn deinit(self: *Open, a: Allocator) void {
            a.free(self.list);
            self.reader.close();
        }
    };
};

/// Lists a shard's snapshots and holds their names against `last`, the log's
/// last index on disk. Only for a shard that runs alone: a group may cut a
/// member's log. Reads no root and no piece.
///
/// `writes` is whether this boot writes or deletes snapshots: it must not
/// without knowing what is there, so anything it can't tell refuses the
/// start. One that doesn't leaves everything as it is for a later one to
/// find, so the caller may warn and start; what it proves still stands.
pub fn census(a: Allocator, shard_dir: []const u8, last: u64, writes: bool) Census {
    const listed = listing(a, shard_dir);
    var open = if (listed == .found) listed.found else return listed;
    const said = judge(open.list, open.reader.wrong, last, writes) orelse return .{ .found = open };
    open.deinit(a);
    return said;
}

/// The newest snapshot at or past entry `index`, 0 for none: the shard had
/// applied that entry when it was taken. Changes nothing.
pub fn holding(a: Allocator, shard_dir: []const u8, index: u64) error{CantTell}!u64 {
    var open = switch (listing(a, shard_dir)) {
        .found => |o| o,
        .refuse => return error.CantTell,
        else => return 0,
    };
    defer open.deinit(a);
    var newest: u64 = 0;
    for (open.list) |f| {
        if (f.s < index) continue;
        switch (f.root) {
            .rooted => newest = @max(newest, f.s),
            .none => {},
            else => return error.CantTell,
        }
    }
    return newest;
}

/// `.none`, `.found` or `.refuse`.
fn listing(a: Allocator, shard_dir: []const u8) Census {
    var wrong: Reader.Wrong = .{};
    var reader = Reader.open(shard_dir, &wrong) catch |err| return if (err == error.NotFound) .none else .{ .refuse = refusal(err, wrong) };
    const list = reader.list(a) catch |err| {
        defer reader.close();
        return .{ .refuse = refusal(err, reader.wrong) };
    };
    return .{ .found = .{ .reader = reader, .list = list } };
}

/// A snapshot that can't stay once the log ends at the cut.
pub const Aside = struct {
    s: u64,
    why: enum {
        /// Past the cut: it holds the state through entries the log won't.
        past_cut,
        /// The log holds another entry at its index.
        changed,
        /// The log won't hold a repair it did, or may have, and this may
        /// hold its effect.
        repair_undone,
    },
};

pub const Asides = union(enum) {
    /// Oldest first; the caller's.
    list: []Aside,
    refuse: Refuse,
};

/// The snapshots a salvage that ends the log at `after` must set aside, by
/// what a start would find. Changes nothing. Every root at or below the cut
/// is held to the log, where a start stops at the first it can use.
///
/// `undoes`: the cut undoes a repair, or may. A snapshot taken after the
/// repair was made known, and below where it is logged, was taken with the
/// entry skipped: started from, it would leave out what a replay applies.
/// Which ones were can't be told from their roots, so every one goes. They
/// only save time. The same where one is past `last`, the log's last entry
/// before the cut: the log lost its tail, and a repair in it can't be named.
/// That one is the proof, so it is renamed last: a run stopped before it
/// leaves the next one what it needs.
pub fn toSetAside(a: Allocator, shard_dir: []const u8, shard_id: u16, format: u32, after: u64, last: u64, undoes: bool, log: Log) Allocator.Error!Asides {
    const listed = listing(a, shard_dir);
    var open = switch (listed) {
        .found => |o| o,
        .refuse => |why| return .{ .refuse = why },
        else => return .{ .list = &.{} },
    };
    defer open.deinit(a);
    var out: std.ArrayListUnmanaged(Aside) = .empty;
    defer out.deinit(a);
    const all = undoes or for (open.list) |f| {
        if (f.root == .rooted and f.s > last) break true;
    } else false;
    for (open.list) |f| {
        switch (f.root) {
            .rooted => {},
            .none => continue,
            .not_ours => return .{ .refuse = .{ .not_ours = open.reader.wrong } },
            .blocked => return .{ .refuse = .{ .blocked = .{ .s = f.s } } },
            // Unreadable now, it may read at a later start.
            .unreadable => if (f.s > after) return .{ .refuse = .{ .unreadable = .{ .s = f.s } } } else if (!all) continue,
        }
        if (f.s > after or all) {
            try out.append(a, .{ .s = f.s, .why = if (f.s > after) .past_cut else .repair_undone });
            continue;
        }
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        var at = open.reader.at(f.s) catch |err| if (asideRefusal(err, &open.reader, f.s)) |why| return .{ .refuse = why } else continue;
        defer at.close();
        const bytes = (at.rootBytes(arena.allocator()) catch |err| if (asideRefusal(err, &open.reader, f.s)) |why| return .{ .refuse = why } else continue) orelse continue;
        // One a start can't use, or another shard's, proves nothing about
        // this log: left for the start to judge.
        const root = snapshot.decodeRoot(arena.allocator(), bytes) catch |err| if (err == error.OutOfMemory) return error.OutOfMemory else continue;
        if (root.s != f.s or root.shard_id != shard_id or root.format != format) continue;
        switch (log.entryAt(log.ctx, f.s)) {
            .found => |e| if (e.term != root.term or e.crc != root.entry_crc) try out.append(a, .{ .s = f.s, .why = .changed }),
            .absent, .unreadable => {},
            .blocked => return .{ .refuse = .{ .blocked = .{ .s = f.s } } },
        }
    }
    return .{ .list = try out.toOwnedSlice(a) };
}

/// Null for a snapshot that is only damaged.
fn asideRefusal(err: Reader.Error, reader: *const Reader, s: u64) ?Refuse {
    return switch (err) {
        error.NotFound, error.Unreadable => null,
        error.Blocked, error.OutOfMemory => .{ .blocked = .{ .s = s } },
        error.NotOurs => .{ .not_ours = reader.wrong },
    };
}

fn judge(list: []const Reader.Found, wrong: Reader.Wrong, last: u64, writes: bool) ?Census {
    var past: ?u64 = null;
    var not_ours = false;
    var blocked: ?u64 = null;
    var unreadable: ?u64 = null;
    for (list) |f| switch (f.root) {
        .rooted => if (f.s > last) {
            past = f.s;
        },
        .none => {},
        .not_ours => not_ours = true,
        .blocked => blocked = f.s,
        // At or below the end it proves nothing: it is a snapshot that
        // can't be used.
        .unreadable => if (f.s > last) {
            unreadable = f.s;
        },
    };
    // Without writing, what is proved comes first: nothing else there
    // changes it. With it, a file that isn't ours comes before anything.
    if (writes and not_ours) return .{ .refuse = .{ .not_ours = wrong } };
    if (past) |s| return .{ .past_end = s };
    if (not_ours) return .{ .refuse = .{ .not_ours = wrong } };
    if (blocked) |s| return .{ .refuse = .{ .blocked = .{ .s = s } } };
    if (unreadable) |s| return .{ .refuse = .{ .unreadable = .{ .s = s } } };
    return null;
}

fn refusal(err: Reader.Error, wrong: Reader.Wrong) Refuse {
    return switch (err) {
        error.NotOurs => .{ .not_ours = wrong },
        error.Blocked, error.OutOfMemory => .{ .blocked = .{ .s = 0 } },
        error.Unreadable, error.NotFound => .{ .unreadable = .{ .s = 0 } },
    };
}

/// A snapshot passed over, and why.
pub const Bad = struct { s: u64, why: load.Refusal };

/// How a shard started, for its operator. Indexes, counts and fixed words.
pub const Start = struct {
    from: From = .whole_log,
    /// The snapshot's, or 0.
    index: u64 = 0,
    /// Entries of the log after it.
    entries_after: u64 = 0,
    /// The first few passed over, newest first, of `no_good_total`.
    no_good: [LISTED]?Bad = @splat(null),
    no_good_total: u32 = 0,
    no_good_by: std.enums.EnumArray(load.Refusal, u32) = .initFill(0),
    set_aside: u32 = 0,
    /// `snapshots/` couldn't be judged, and snapshots are off: nothing was
    /// held against the log.
    unread: bool = false,

    pub const LISTED = 4;

    pub const From = enum(u8) {
        /// It is offline: from nothing.
        none,
        /// Starting from one is off, or there was none yet.
        whole_log,
        /// There were some, and none was any good.
        whole_log_no_good,
        snapshot,
        /// Not the newest, which was no good.
        older_snapshot,
    };

    pub fn note(self: *Start, bad: []const Bad) void {
        for (bad, 0..) |b, i| {
            if (i < LISTED) self.no_good[i] = b;
            self.no_good_by.getPtr(b.why).* += 1;
        }
        self.no_good_total = @intCast(bad.len);
    }
};

/// The log as `choose` asks it.
pub const Log = struct {
    ctx: *anyopaque,
    last: u64,
    entryAt: *const fn (ctx: *anyopaque, index: u64) durable_log.DurableLog.EntryLook,
};

/// Whether the node is stopping, asked before each piece.
pub const Stop = struct {
    ctx: *const anyopaque,
    cancelled: *const fn (ctx: *const anyopaque) bool,
};

/// The snapshot a boot starts from, checked whole. Its directory stays open
/// until the store is filled: the pieces `fill` reads are found from the
/// same one. Not moved once made: `source` points at it.
pub const Chosen = struct {
    arena: std.heap.ArenaAllocator,
    root: snapshot.Root,
    at: Reader.At,
    stop: Stop,

    pub fn create(a: Allocator, at: Reader.At, stop: Stop) Allocator.Error!*Chosen {
        const self = try a.create(Chosen);
        self.* = .{ .arena = std.heap.ArenaAllocator.init(a), .root = undefined, .at = at, .stop = stop };
        return self;
    }

    pub fn destroy(self: *Chosen, a: Allocator) void {
        self.at.close();
        self.arena.deinit();
        a.destroy(self);
    }

    pub fn source(self: *Chosen) load.Source {
        return .{ .ctx = self, .read = read };
    }

    fn read(ctx: *anyopaque, number: u32, out: []u8) load.Source.ReadError!u64 {
        const self: *Chosen = @ptrCast(@alignCast(ctx));
        if (self.stop.cancelled(self.stop.ctx)) return error.Cancelled;
        return self.at.readPiece(number, out) catch |err| switch (err) {
            error.NotFound, error.Unreadable => error.Unreadable,
            error.Blocked, error.OutOfMemory => error.Blocked,
            error.NotOurs => error.NotOurs,
        };
    }
};

pub const Choice = union(enum) {
    /// The caller destroys it.
    use: *Chosen,
    /// None can be used: `bad` says why of each there was.
    whole_log,
    /// The log holds another entry than this snapshot's at its index.
    log_changed: u64,
    refuse: Refuse,
    cancelled,
};

/// The newest snapshot in `open` that can stand for the log through its
/// index. Ones passed over are added to `bad`, newest first. Changes nothing
/// on disk or in the shard.
pub fn choose(
    a: Allocator,
    open: *Census.Open,
    log: Log,
    skips: *const repair.Skips,
    format: u32,
    owner: load.Owner,
    stop: Stop,
    bad: *std.ArrayListUnmanaged(Bad),
) Allocator.Error!Choice {
    var i = open.list.len;
    while (i > 0) {
        i -= 1;
        const f = open.list[i];
        if (f.root == .none) continue;
        if (stop.cancelled(stop.ctx)) return .cancelled;
        const why: load.Refusal = switch (try tryOne(a, &open.reader, f.s, log, skips, format, owner, stop)) {
            .bad => |w| w,
            .done => |choice| return choice,
        };
        try bad.append(a, .{ .s = f.s, .why = why });
    }
    return .whole_log;
}

const Tried = union(enum) { bad: load.Refusal, done: Choice };

fn tryOne(a: Allocator, reader: *Reader, s: u64, log: Log, skips: *const repair.Skips, format: u32, owner: load.Owner, stop: Stop) Allocator.Error!Tried {
    const at = reader.at(s) catch |err| return tryFailed(err, reader, s);
    const chosen = Chosen.create(a, at, stop) catch |err| {
        var opened = at;
        opened.close();
        return err;
    };
    var keep = false;
    defer if (!keep) chosen.destroy(a);

    const arena = chosen.arena.allocator();
    const bytes = (chosen.at.rootBytes(arena) catch |err| return tryFailed(err, reader, s)) orelse return .{ .bad = .root_corrupt };
    chosen.root = switch (try load.readRoot(arena, bytes, s, format, owner)) {
        .root => |r| r,
        .refused => |why| return .{ .bad = why },
        .not_ours => |whose| return .{ .done = .{ .refuse = .{ .other_owner = .{ .s = s, .owner = whose } } } },
    };
    const entry: load.LogAt = switch (log.entryAt(log.ctx, s)) {
        .found => |e| .{ .last = log.last, .entry = .{ .term = e.term, .crc = e.crc } },
        // At or below the log's end, so a hole, or damage: what it held
        // isn't known, and replay meets it.
        .absent, .unreadable => return .{ .bad = .log_unreadable },
        .blocked => return .{ .done = .{ .refuse = .{ .blocked = .{ .s = s } } } },
    };
    const refused = load.check(a, &chosen.root, entry, skips, chosen.source()) catch |err| switch (err) {
        error.OutOfMemory, error.Blocked => return .{ .done = .{ .refuse = .{ .blocked = .{ .s = s } } } },
        error.NotOurs => return .{ .done = .{ .refuse = .{ .not_ours = reader.wrong } } },
        error.Cancelled => return .{ .done = .cancelled },
    };
    if (refused) |why| return switch (why) {
        .other_log, .above_log => .{ .done = .{ .log_changed = s } },
        else => .{ .bad = why },
    };
    keep = true;
    return .{ .done = .{ .use = chosen } };
}

fn tryFailed(err: Reader.Error, reader: *const Reader, s: u64) Tried {
    return switch (err) {
        error.NotFound, error.Unreadable => .{ .bad = .unreadable },
        error.Blocked, error.OutOfMemory => .{ .done = .{ .refuse = .{ .blocked = .{ .s = s } } } },
        error.NotOurs => .{ .done = .{ .refuse = .{ .not_ours = reader.wrong } } },
    };
}

// ═══════════════════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════════════════

const testing = std.testing;
const c = std.c;
extern "c" fn truncate(path: [*:0]const u8, len: c.off_t) c_int;
const store_mod = @import("../contract/store.zig");
const checksum_mod = @import("../util/checksum.zig");

const FORMAT = 88;
const OWNER: load.Owner = .{ .shard_id = 3, .node_id = 1 };

/// A shard directory with real snapshots in it, and a log of one term whose
/// entry at each index has that index for its checksum.
const T = struct {
    tmp: testing.TmpDir,
    buf: [std.fs.max_path_bytes]u8 = undefined,
    len: usize = 0,
    last: u64 = 1000,
    /// The one entry that answers otherwise.
    odd: ?struct { at: u64, is: durable_log.DurableLog.EntryLook } = null,
    cancel_after: u32 = std.math.maxInt(u32),
    asked: u32 = 0,
    /// Leaves no descriptors when asked this many times.
    choke_at: u32 = 0,
    skips: repair.Skips = .{},
    bad: std.ArrayListUnmanaged(Bad) = .empty,

    fn init(t: *T) !void {
        t.* = .{ .tmp = testing.tmpDir(.{}) };
        t.len = (try std.fmt.bufPrint(&t.buf, ".zig-cache/tmp/{s}", .{t.tmp.sub_path})).len;
    }

    fn deinit(t: *T) void {
        t.skips.named.deinit(testing.allocator);
        t.bad.deinit(testing.allocator);
        t.tmp.cleanup();
    }

    fn path(t: *const T) []const u8 {
        return t.buf[0..t.len];
    }

    fn z(t: *const T, b: *[std.fs.max_path_bytes:0]u8, comptime fmt: []const u8, args: anytype) ![:0]const u8 {
        return std.fmt.bufPrintSentinel(b, "{s}/" ++ fmt, .{t.path()} ++ args, 0);
    }

    const How = struct { format: u32 = FORMAT, node_id: u32 = 1, crc: ?u32 = null, rooted: bool = true };

    fn write(t: *T, s: u64, how: How) !void {
        const a = testing.allocator;
        var store = store_mod.Store.init(a);
        defer store.deinit();
        for (0..20) |i| {
            var kb: [16]u8 = undefined;
            const rec = try store.allocRecord(try std.fmt.bufPrint(&kb, "k{d:0>3}", .{i}));
            store.link(4, rec, try std.fmt.allocPrint(a, "value {d} at {d}", .{ i, s }));
        }
        try files.begin(a, t.path(), s);
        var enc = snapshot.Encoder.init(a, &store);
        defer enc.deinit();
        var pieces: std.ArrayListUnmanaged(snapshot.PieceRef) = .empty;
        defer pieces.deinit(a);
        var step: snapshot.Encoder.Step = .more;
        while (step != .done) {
            var body: std.ArrayListUnmanaged(u8) = .empty;
            defer body.deinit(a);
            step = .more;
            while (step == .more) step = try enc.next(&body, 200, 200);
            if (body.items.len == 0) break;
            try files.writePiece(t.path(), 3, s, @intCast(pieces.items.len), body.items);
            try pieces.append(a, .{ .len = body.items.len, .crc = checksum_mod.checksum(body.items) });
        }
        if (!how.rooted) return;
        const bytes = try snapshot.encodeRoot(a, &.{
            .format = how.format,
            .shard_id = 3,
            .node_id = how.node_id,
            .s = s,
            .term = 1,
            .entry_crc = how.crc orelse @intCast(s),
            .applied_stamp = s,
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
        });
        defer a.free(bytes);
        try files.writeRoot(a, t.path(), bytes, .never);
    }

    fn entryAt(ctx: *anyopaque, index: u64) durable_log.DurableLog.EntryLook {
        const t: *T = @ptrCast(@alignCast(ctx));
        if (t.odd) |o| if (o.at == index) return o.is;
        return .{ .found = .{ .term = 1, .crc = @intCast(index) } };
    }

    fn cancelled(ctx: *const anyopaque) bool {
        const t: *T = @ptrCast(@alignCast(@constCast(ctx)));
        t.asked += 1;
        if (t.asked == t.choke_at) leave(0) catch @panic("the descriptor limit was not lowered");
        return t.asked > t.cancel_after;
    }

    fn choose_(t: *T, open: *Census.Open) !Choice {
        t.bad.clearRetainingCapacity();
        return choose(testing.allocator, open, .{ .ctx = t, .last = t.last, .entryAt = entryAt }, &t.skips, FORMAT, OWNER, .{ .ctx = t, .cancelled = cancelled }, &t.bad);
    }

    /// Lowers this process's limit until `n` more descriptors can be opened,
    /// the ones below the next free number being taken.
    fn leave(n: u64) !void {
        const next = c.dup(0);
        if (next < 0) return error.TestUnexpectedResult;
        _ = c.close(next);
        const now = try std.posix.getrlimit(.NOFILE);
        try std.posix.setrlimit(.NOFILE, .{ .cur = @intCast(@as(u64, @intCast(next)) + n), .max = now.max });
    }

    /// Boots: the snapshot chosen, or why none.
    fn expectUse(t: *T, s: ?u64, bad: []const Bad) !void {
        var got = census(testing.allocator, t.path(), t.last, true);
        try testing.expectEqual(std.meta.Tag(Census).found, std.meta.activeTag(got));
        defer got.found.deinit(testing.allocator);
        const choice = try t.choose_(&got.found);
        if (s) |want| {
            defer choice.use.destroy(testing.allocator);
            try testing.expectEqual(want, choice.use.root.s);
            var store = store_mod.Store.init(testing.allocator);
            defer store.deinit();
            try load.fill(&store, &choice.use.root, choice.use.source());
            try testing.expect(store.encodedBytes() > 0);
        } else try testing.expectEqual(Choice.whole_log, choice);
        try testing.expectEqualSlices(Bad, bad, t.bad.items);
    }

    fn expectStop(t: *T, want: std.meta.Tag(Choice)) !Choice {
        var got = census(testing.allocator, t.path(), t.last, true);
        try testing.expectEqual(std.meta.Tag(Census).found, std.meta.activeTag(got));
        defer got.found.deinit(testing.allocator);
        const choice = try t.choose_(&got.found);
        try testing.expectEqual(want, std.meta.activeTag(choice));
        return choice;
    }
};

test "snapshot boot: the newest whole snapshot is used, and one that can't be falls back to the one before it, then the whole log" {
    var t: T = undefined;
    try t.init();
    defer t.deinit();
    try testing.expectEqual(Census.none, census(testing.allocator, t.path(), 10, true));
    try t.write(100, .{});
    try t.write(200, .{});
    try t.expectUse(200, &.{});
    // Left without a root: never finished, and no reason to say anything.
    try t.write(300, .{ .rooted = false });
    try t.expectUse(200, &.{});

    t.odd = .{ .at = 200, .is = .unreadable };
    try t.expectUse(100, &.{.{ .s = 200, .why = .log_unreadable }});
    t.odd = .{ .at = 200, .is = .absent };
    try t.expectUse(100, &.{.{ .s = 200, .why = .log_unreadable }});
    t.odd = null;

    // A repair between them skips an entry both may have applied; one above
    // both, of an entry between them, is the newer one's alone.
    try t.skips.named.append(testing.allocator, .{ .index = 150, .term = 1, .crc = 150, .seq = 0, .halt_seq = 0, .at = 250 });
    try t.expectUse(100, &.{.{ .s = 200, .why = .repaired_since }});
    t.skips.named.clearRetainingCapacity();

    var b: [std.fs.max_path_bytes:0]u8 = undefined;
    try testing.expectEqual(@as(c_int, 0), c.unlink(try t.z(&b, "snapshots/{d:0>20}/0000000001.piece", .{@as(u64, 200)})));
    try t.expectUse(100, &.{.{ .s = 200, .why = .piece_missing }});
    try testing.expectEqual(@as(c_int, 0), truncate(try t.z(&b, "snapshots/{d:0>20}/root", .{@as(u64, 100)}), 30));
    try t.expectUse(null, &.{ .{ .s = 200, .why = .piece_missing }, .{ .s = 100, .why = .root_corrupt } });
}

test "snapshot boot: one in another format falls back, and one of another node's stops the start" {
    var t: T = undefined;
    try t.init();
    defer t.deinit();
    try t.write(100, .{ .node_id = 2 });
    try t.write(200, .{});
    // The older one isn't judged while the newer serves.
    try t.expectUse(200, &.{});
    t.odd = .{ .at = 200, .is = .unreadable };
    const got = try t.expectStop(.refuse);
    try testing.expectEqual(load.Owner{ .shard_id = 3, .node_id = 2 }, got.refuse.other_owner.owner);
    try testing.expectEqual(@as(u64, 100), got.refuse.other_owner.s);

    var u: T = undefined;
    try u.init();
    defer u.deinit();
    try u.write(100, .{});
    try u.write(200, .{ .format = FORMAT - 1 });
    try u.expectUse(100, &.{.{ .s = 200, .why = .other_format }});
}

test "snapshot boot: a log that holds another entry at a snapshot's index stops there, with no older one tried" {
    var t: T = undefined;
    try t.init();
    defer t.deinit();
    try t.write(100, .{});
    try t.write(200, .{});
    t.odd = .{ .at = 200, .is = .{ .found = .{ .term = 2, .crc = 200 } } };
    try testing.expectEqual(@as(u64, 200), (try t.expectStop(.log_changed)).log_changed);
    t.odd = .{ .at = 200, .is = .{ .found = .{ .term = 1, .crc = 7 } } };
    try testing.expectEqual(@as(u64, 200), (try t.expectStop(.log_changed)).log_changed);
    t.odd = .{ .at = 200, .is = .{ .blocked = error.SystemResources } };
    try testing.expectEqual(@as(u64, 200), (try t.expectStop(.refuse)).refuse.blocked.s);
}

test "snapshot boot: a snapshot past the log's end is proof whatever its root holds, and one without a root is none" {
    for ([_]bool{ true, false }) |writes| {
        var t: T = undefined;
        try t.init();
        defer t.deinit();
        const a = testing.allocator;
        try t.write(100, .{});
        try t.write(200, .{});
        try testing.expectEqual(Census{ .past_end = 200 }, census(a, t.path(), 199, writes));
        // No log at all.
        try testing.expectEqual(Census{ .past_end = 200 }, census(a, t.path(), 0, writes));
        var b: [std.fs.max_path_bytes:0]u8 = undefined;
        try testing.expectEqual(@as(c_int, 0), truncate(try t.z(&b, "snapshots/{d:0>20}/root", .{@as(u64, 200)}), 3));
        try testing.expectEqual(Census{ .past_end = 200 }, census(a, t.path(), 199, writes));
        try testing.expectEqual(@as(c_int, 0), c.unlink(try t.z(&b, "snapshots/{d:0>20}/root", .{@as(u64, 200)})));
        var ok = census(a, t.path(), 199, writes);
        try testing.expectEqual(std.meta.Tag(Census).found, std.meta.activeTag(ok));
        ok.found.deinit(a);
    }
}

test "snapshot boot: what can't be told refuses, except that a boot which writes nothing still takes the proof beside it" {
    const F = Reader.Found;
    const wrong: Reader.Wrong = .{ .why = .open_to_others, .s = 100 };
    const past: F = .{ .s = 300, .root = .rooted };
    for ([_]bool{ true, false }) |writes| {
        for ([_]Reader.Look{ .not_ours, .blocked }) |look| {
            const tag: std.meta.Tag(Refuse) = if (look == .not_ours) .not_ours else .blocked;
            const got = judge(&.{.{ .s = 100, .root = look }}, wrong, 200, writes).?;
            try testing.expectEqual(tag, std.meta.activeTag(got.refuse));
        }
        // The disk won't say: proof of nothing below the end, unknown past it.
        try testing.expectEqual(@as(?Census, null), judge(&.{.{ .s = 100, .root = .unreadable }}, wrong, 200, writes));
        try testing.expectEqual(@as(u64, 300), judge(&.{.{ .s = 300, .root = .unreadable }}, wrong, 200, writes).?.refuse.unreadable.s);
        try testing.expectEqual(Census{ .past_end = 300 }, judge(&.{ .{ .s = 100, .root = .blocked }, past }, wrong, 200, writes).?);
    }
    const both = [_]F{ .{ .s = 100, .root = .not_ours }, past };
    try testing.expectEqual(std.meta.Tag(Census).refuse, std.meta.activeTag(judge(&both, wrong, 200, true).?));
    try testing.expectEqual(Census{ .past_end = 300 }, judge(&both, wrong, 200, false).?);
}

test "snapshot boot: a piece that isn't ours stops the start, a stopping node ends it, and neither tries an older one" {
    var t: T = undefined;
    try t.init();
    defer t.deinit();
    try t.write(100, .{});
    try t.write(200, .{});
    t.cancel_after = 2;
    _ = try t.expectStop(.cancelled);
    t.cancel_after = std.math.maxInt(u32);
    var b: [std.fs.max_path_bytes:0]u8 = undefined;
    try testing.expectEqual(@as(c_int, 0), c.chmod(try t.z(&b, "snapshots/{d:0>20}/0000000001.piece", .{@as(u64, 200)}), 0o644));
    const got = try t.expectStop(.refuse);
    var text: [400]u8 = undefined;
    const said = try std.fmt.bufPrint(&text, "{f}", .{got.refuse});
    try testing.expect(std.mem.startsWith(u8, said, "snapshots/00000000000000000200/0000000001.piece can be read or written by other users"));
    try testing.expectEqual(@as(usize, 0), t.bad.items.len);
}

test "snapshot boot: out of file descriptors at the listing, a snapshot, its root or a piece refuses, and never falls back or proves anything" {
    var t: T = undefined;
    try t.init();
    defer t.deinit();
    try t.write(100, .{});
    try t.write(200, .{});
    const before = try std.posix.getrlimit(.NOFILE);
    defer std.posix.setrlimit(.NOFILE, before) catch @panic("the descriptor limit was not put back");
    // More and more left, until the listing has enough: it holds the
    // shard's directory, `snapshots/`, its own, a snapshot's and a root.
    var refused: u64 = 0;
    while (true) : (refused += 1) {
        try T.leave(refused);
        var got = census(testing.allocator, t.path(), t.last, true);
        try std.posix.setrlimit(.NOFILE, before);
        switch (got) {
            .found => |*open| break open.deinit(testing.allocator),
            .refuse => |r| try testing.expectEqual(std.meta.Tag(Refuse).blocked, std.meta.activeTag(r)),
            else => return error.TestUnexpectedResult,
        }
    }
    try testing.expect(refused >= 5);

    var got = census(testing.allocator, t.path(), t.last, true);
    defer got.found.deinit(testing.allocator);
    // Its directory; its root; a piece, asked for with the directory open.
    for ([_]struct { left: ?u64, choke_at: u32 }{ .{ .left = 0, .choke_at = 0 }, .{ .left = 1, .choke_at = 0 }, .{ .left = null, .choke_at = 3 } }) |x| {
        t.asked = 0;
        t.choke_at = x.choke_at;
        if (x.left) |n| try T.leave(n);
        const choice = try t.choose_(&got.found);
        try std.posix.setrlimit(.NOFILE, before);
        try testing.expectEqual(@as(u64, 200), choice.refuse.blocked.s);
        try testing.expectEqual(@as(usize, 0), t.bad.items.len);
    }
    t.choke_at = 0;
    const choice = try t.choose_(&got.found);
    defer choice.use.destroy(testing.allocator);
    try testing.expectEqual(@as(u64, 200), choice.use.root.s);
}
