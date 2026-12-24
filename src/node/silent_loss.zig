//! Where a shard lost an entry or a segment without the client or the
//! operator being told. Each path is counted (`flo_shard_silent_loss_total`)
//! and logged, rate-limited per path, so none of them is silent any more.

const std = @import("std");
const Entry = @import("../storage/ual/entry.zig").Entry;

const log = @import("stdx").log;

/// As much of a reason as /status keeps.
pub const REASON_MAX = @import("health.zig").REASON_MAX;

pub const Path = enum {
    /// The partition refused the entry (the hot ring could not take it).
    partition_reject,
    /// A registry applier could not apply it (a payload that would not
    /// decode, an allocation that failed).
    applier_failed,
    /// No applier owns its type.
    no_applier,
    /// A committed entry this node could not read back to apply.
    unreadable_committed,
    /// A segment whose header would not read.
    segment_header_unreadable,
    /// A segment that would not open or failed its checksum.
    segment_unreadable,
    /// An entry that would not parse inside a segment whose checksum held.
    segment_bad_entry,
    /// An index no segment holds, below entries that are held.
    index_hole,
    /// The log holds another entry than the one a snapshot was taken at.
    log_changed,
    /// An entry this node applied, which a committed repair skips on every
    /// replica.
    applied_skipped,
};

pub const PATH_COUNT = @typeInfo(Path).@"enum".field_names.len;

/// How often each path may log a line while it keeps happening.
pub const WARN_INTERVAL_MS: u64 = 30_000;

pub const Counts = struct {
    counts: [PATH_COUNT]u64 = @splat(0),
    /// Counted since that path's last line, said with the next one.
    unlogged: [PATH_COUNT]u64 = @splat(0),
    last_line_ms: [PATH_COUNT]u64 = @splat(0),
    duplicate_index: u64 = 0,
    duplicate_unlogged: u64 = 0,
    duplicate_line_ms: u64 = 0,

    /// Count one loss on `path` and say why, unless that path has spoken
    /// within `WARN_INTERVAL_MS`; then the next line says how many went
    /// unsaid.
    pub fn note(self: *Counts, path: Path, now_ms: u64, shard_id: u16, comptime fmt: []const u8, args: anytype) void {
        const i = @backingInt(path);
        self.counts[i] += 1;
        if (self.last_line_ms[i] != 0 and now_ms -| self.last_line_ms[i] < WARN_INTERVAL_MS) {
            self.unlogged[i] += 1;
            return;
        }
        self.last_line_ms[i] = @max(now_ms, 1);
        log.err("shard {d}: lost ({s}): " ++ fmt ++ " ({d} more since the last line, {d} in all)", .{ shard_id, @tagName(path) } ++ args ++ .{ self.unlogged[i], self.counts[i] });
        self.unlogged[i] = 0;
    }

    pub fn total(self: *const Counts, path: Path) u64 {
        return self.counts[@backingInt(path)];
    }

    /// An entry at an index the partition already holds: refused, and not
    /// a loss, since the first entry there applied. It still means a
    /// writer wrote one index twice, so it is counted and said, rate-limited
    /// like a loss, but on its own count.
    pub fn noteDuplicate(self: *Counts, now_ms: u64, shard_id: u16, index: u64, type_name: []const u8) void {
        self.duplicate_index += 1;
        if (self.duplicate_line_ms != 0 and now_ms -| self.duplicate_line_ms < WARN_INTERVAL_MS) {
            self.duplicate_unlogged += 1;
            return;
        }
        self.duplicate_line_ms = @max(now_ms, 1);
        log.err("shard {d}: entry index={d} type={s} repeats an index the partition already holds; refused, nothing lost; a writer wrote one index twice ({d} more since the last line, {d} in all)", .{ shard_id, index, type_name, self.duplicate_unlogged, self.duplicate_index });
        self.duplicate_unlogged = 0;
    }
};

/// Damage a shard's data directory holds: which path found it and what.
/// A shard holding it serves nothing on this node (single node) or stops
/// taking part in its group (cluster).
pub const Damage = struct {
    path: Path,
    /// This node ran out of memory applying an entry: the log on disk is
    /// whole, and a restart once memory is free applies it again.
    out_of_memory: bool = false,
    /// Nothing in the log comes before it: a salvage keeps what does.
    unsalvageable: bool = false,
    /// The file itself may be whole: it can't be read for its permissions,
    /// or a disk that fails.
    unread: bool = false,
    /// The entry whose own apply failed here, 0 for any other damage.
    at: u64 = 0,
    /// That entry's term and checksum.
    term: u64 = 0,
    entry_crc: u32 = 0,
    /// Cutting the log before `at` is worth suggesting: it never applied
    /// here, so no write after it was acknowledged.
    cut: bool = false,
    /// A snapshot taken at or past `at`, which this node doesn't start
    /// from: 0 for none.
    snapshot: u64 = 0,
    buf: [REASON_MAX]u8 = undefined,
    len: usize = 0,

    pub fn init(path: Path, comptime fmt: []const u8, args: anytype) Damage {
        var d: Damage = .{ .path = path };
        // Too long for the buffer: kept cut short.
        d.len = if (std.fmt.bufPrint(&d.buf, fmt, args)) |w| w.len else |_| d.buf.len;
        return d;
    }

    /// This node could not apply `e`, and another may.
    pub fn notApplied(path: Path, e: *const Entry, type_name: []const u8, out_of_memory: bool) Damage {
        var d = init(path, "entry {d} ({s}) could not be applied on this node: {s}", .{ e.header.index, type_name, if (out_of_memory) "out of memory" else "a disk write failed" });
        d.at = e.header.index;
        d.term = e.header.term;
        d.entry_crc = e.header.crc32c;
        d.out_of_memory = out_of_memory;
        return d;
    }

    /// What is wrong, for the log and the client's `unavailable` answer.
    pub fn reason(self: *const Damage) []const u8 {
        return self.buf[0..self.len];
    }

    /// What an operator can do about it, for every place that says so.
    /// `data_dir` null leaves it to the reader: a client isn't told it.
    pub fn advice(self: *const Damage, shard: u16, data_dir: ?[]const u8) Advice {
        return .{ .damage = self, .shard = shard, .data_dir = data_dir };
    }
};

pub const Advice = struct {
    damage: *const Damage,
    shard: u16,
    data_dir: ?[]const u8,

    pub fn format(self: Advice, w: *std.Io.Writer) std.Io.Writer.Error!void {
        const d = self.damage;
        if (d.unsalvageable) return w.writeAll("No salvage can repair it: copy out what the other shards hold, then move the data directory aside and keep it: this shard's snapshots, if it has any, may still hold its state");
        if (d.at == 0 and !d.out_of_memory) return w.writeAll("The data directory needs repair");
        try w.writeAll(if (d.out_of_memory)
            "The log is intact: restart the node with memory free, or give it more, which drops nothing"
        else
            "The log is intact: restart the node once the disk is well, which drops nothing");
        if (d.snapshot > 0) try w.print(". The snapshot at entry {d} holds this one's effect: a start with [storage] snapshots = \"on\" may get past it", .{d.snapshot});
        if (d.cut) try w.print(". If it stops here again, cut the log before this entry, which loses the writes from it on: {f}", .{SalvageCommand{ .data_dir = self.data_dir, .shard = self.shard, .after = d.at - 1 }});
    }
};

/// The salvage to run, whole, as a shell takes it.
pub const SalvageCommand = struct {
    data_dir: ?[]const u8,
    shard: u16,
    after: u64,
    undo: bool = false,

    pub fn format(n: SalvageCommand, w: *std.Io.Writer) std.Io.Writer.Error!void {
        try w.writeAll("`flo server salvage --data-dir ");
        if (n.data_dir) |dir| try writeShellWord(w, dir) else try w.writeAll("<its data dir>");
        try w.print(" --shard {d} --truncate-after {d}{s}`", .{ n.shard, n.after, if (n.undo) " --undo-repairs" else "" });
    }
};

/// `word` as a shell reads it back: quoted only where it needs to be.
fn writeShellWord(w: *std.Io.Writer, word: []const u8) std.Io.Writer.Error!void {
    const plain = for (word) |c| {
        if (!std.ascii.isAlphanumeric(c) and std.mem.indexOfScalar(u8, "/._-+,:@%=", c) == null) break false;
    } else word.len > 0;
    if (plain) return w.writeAll(word);
    try w.writeByte('\'');
    for (word) |c| if (c == '\'') try w.writeAll("'\\''") else try w.writeByte(c);
    try w.writeByte('\'');
}

test "silent loss: every loss is counted, and a path speaks at most once per interval" {
    var c: Counts = .{};
    c.note(.segment_unreadable, 1_000, 3, "segment {s}", .{"a.flseg"});
    c.note(.segment_unreadable, 2_000, 3, "segment {s}", .{"b.flseg"});
    try std.testing.expectEqual(@as(u64, 2), c.total(.segment_unreadable));
    try std.testing.expectEqual(@as(u64, 1), c.unlogged[@backingInt(Path.segment_unreadable)]);
    c.note(.segment_unreadable, 1_000 + WARN_INTERVAL_MS, 3, "segment {s}", .{"c.flseg"});
    try std.testing.expectEqual(@as(u64, 0), c.unlogged[@backingInt(Path.segment_unreadable)]);
    try std.testing.expectEqual(@as(u64, 0), c.total(.index_hole));
}
