//! A shard's snapshot as bytes: the store's families cut into pieces, and
//! the root that names them and says what state they are.
//!
//! A piece is a run of records, each `[family u16][key len u32][value len
//! u32][key][value]`, families in id order and keys in byte order. Where a
//! piece ends is the writer's choice (how long it may hold the shard), so
//! two replicas cut the same state differently. What they must agree on is
//! the digest: a hash of the root's logged fields and of each family's
//! canonical sum (`contract/store.zig`'s `checksum`), which no cut changes.
//!
//! The root is written last and is what makes a snapshot count. It carries
//! what a replay of the log rebuilds outside the store, so a shard loaded
//! from it and one that replayed to the same index hold the same state.
//!
//! A leaf: the server and the simulator both drive it, so it imports
//! nothing of either.

const std = @import("std");
const store_mod = @import("../contract/store.zig");
const checksum_mod = @import("../util/checksum.zig");
const plant = @import("../plant.zig");
const Allocator = std.mem.Allocator;
const Store = store_mod.Store;

pub const TermRun = @import("../raft/log.zig").TermRun;

const ROOT_MAGIC = "FLOSNAPR";
const PIECE_MAGIC = "FLOSNAPP";

/// The layout of a root and a piece. A store record's own layout is the
/// data directory format's to pin (`Root.format`).
pub const VERSION: u16 = 2;

/// A committed membership is at most this long (`raft/membership.zig`
/// asserts it fits).
pub const MAX_CONFIG = 8192;

pub const Error = error{ Corrupt, OutOfMemory };

/// A family's records in a snapshot: how many, and their canonical sum.
pub const FamilySum = struct { id: u16, count: u64, sum: u64 };

/// A piece as its root names it. Its number is its place in the list.
pub const PieceRef = struct { len: u64, crc: u32 };

/// One namespace's log bytes on the shard.
pub const NsBytes = struct { ns: u32, bytes: u64 };

pub const Root = struct {
    /// The data directory format the records were written under. A root
    /// from another format is never decoded into a store.
    format: u32,
    /// Whose snapshot this is. Outside the digest, which every replica of
    /// a group shares; a root that names another shard or node was put
    /// here by someone else.
    shard_id: u16,
    node_id: u32,

    /// The last index the state includes, its entry's term and checksum.
    s: u64,
    term: u64,
    entry_crc: u32,
    /// The stamp of the last entry applied at or below `s`.
    applied_stamp: u64,
    last_bar: u64,
    bar_bytes: u64,
    bar_counted_through: u64,
    /// The state's size when `last_bar` fell: what the next bar is measured
    /// against. Not the size of this root's store, which holds the bar's
    /// own entry too.
    bar_state_bytes: u64,
    /// The newest membership at or below `s`, as its entry held it.
    config_index: u64,
    config_term: u64,
    config: []const u8,
    /// The log's term runs through `s`.
    term_runs: []const TermRun,
    log_total: u64,
    /// Namespaces with log bytes, by id.
    log_bytes: []const NsBytes,
    /// Families holding records, by id.
    families: []const FamilySum,
    pieces: []const PieceRef,

    /// What every replica at `s` agrees on: the logged fields above and
    /// each family's sum. Not the format, the ids or the pieces.
    pub fn digest(r: *const Root) u64 {
        var h = std.hash.Wyhash.init(0x666c_6f2d_726f_6f74); // "flo-root"
        var b: [8]u8 = undefined;
        const ints = [_]u64{ r.s, r.term, r.entry_crc, r.applied_stamp, r.last_bar, r.bar_bytes, r.bar_counted_through, r.bar_state_bytes, r.config_index, r.config_term, r.config.len };
        for (ints) |v| hashInt(&h, &b, v);
        h.update(r.config);
        hashInt(&h, &b, r.term_runs.len);
        for (r.term_runs) |run| {
            hashInt(&h, &b, run.first_index);
            hashInt(&h, &b, run.term);
        }
        hashInt(&h, &b, r.log_total);
        hashInt(&h, &b, r.log_bytes.len);
        for (r.log_bytes) |n| {
            hashInt(&h, &b, n.ns);
            hashInt(&h, &b, n.bytes);
        }
        hashInt(&h, &b, r.families.len);
        for (r.families) |f| {
            hashInt(&h, &b, f.id);
            hashInt(&h, &b, f.count);
            hashInt(&h, &b, f.sum);
        }
        return h.final();
    }
};

fn hashInt(h: *std.hash.Wyhash, b: *[8]u8, v: u64) void {
    std.mem.writeInt(u64, b, v, .little);
    h.update(b);
}

fn put(out: *std.ArrayListUnmanaged(u8), a: Allocator, comptime T: type, v: T) Allocator.Error!void {
    var b: [@sizeOf(T)]u8 = undefined;
    std.mem.writeInt(T, &b, v, .little);
    try out.appendSlice(a, &b);
}

/// The root's bytes: its fields, its digest, and a checksum of all of it.
pub fn encodeRoot(a: Allocator, r: *const Root) Allocator.Error![]u8 {
    std.debug.assert(r.config.len <= MAX_CONFIG);
    var out: std.ArrayListUnmanaged(u8) = .empty;
    errdefer out.deinit(a);
    try out.appendSlice(a, ROOT_MAGIC);
    try put(&out, a, u16, VERSION);
    try put(&out, a, u32, r.format);
    try put(&out, a, u16, r.shard_id);
    try put(&out, a, u32, r.node_id);
    try put(&out, a, u64, r.s);
    try put(&out, a, u64, r.term);
    try put(&out, a, u32, r.entry_crc);
    try put(&out, a, u64, r.applied_stamp);
    try put(&out, a, u64, r.last_bar);
    try put(&out, a, u64, r.bar_bytes);
    try put(&out, a, u64, r.bar_counted_through);
    try put(&out, a, u64, r.bar_state_bytes);
    try put(&out, a, u64, r.config_index);
    try put(&out, a, u64, r.config_term);
    try put(&out, a, u32, @intCast(r.config.len));
    try out.appendSlice(a, r.config);
    try put(&out, a, u32, @intCast(r.term_runs.len));
    for (r.term_runs) |run| {
        try put(&out, a, u64, run.first_index);
        try put(&out, a, u64, run.term);
    }
    try put(&out, a, u64, r.log_total);
    try put(&out, a, u32, @intCast(r.log_bytes.len));
    for (r.log_bytes) |n| {
        try put(&out, a, u32, n.ns);
        try put(&out, a, u64, n.bytes);
    }
    try put(&out, a, u32, @intCast(r.families.len));
    for (r.families) |f| {
        try put(&out, a, u16, f.id);
        try put(&out, a, u64, f.count);
        try put(&out, a, u64, f.sum);
    }
    try put(&out, a, u32, @intCast(r.pieces.len));
    for (r.pieces) |p| {
        try put(&out, a, u64, p.len);
        try put(&out, a, u32, p.crc);
    }
    try put(&out, a, u64, r.digest());
    try put(&out, a, u32, checksum_mod.checksum(out.items));
    return out.toOwnedSlice(a);
}

const Reader = struct {
    bytes: []const u8,
    at: usize = 0,

    fn int(r: *Reader, comptime T: type) error{Corrupt}!T {
        const n = @sizeOf(T);
        if (r.bytes.len - r.at < n) return error.Corrupt;
        defer r.at += n;
        return std.mem.readInt(T, r.bytes[r.at..][0..n], .little);
    }

    fn take(r: *Reader, n: usize) error{Corrupt}![]const u8 {
        if (r.bytes.len - r.at < n) return error.Corrupt;
        defer r.at += n;
        return r.bytes[r.at..][0..n];
    }

    /// A count of items at least `each` bytes long: one the bytes left
    /// can't hold is refused before anything is allocated for it.
    fn count(r: *Reader, each: usize) error{Corrupt}!usize {
        const n = try r.int(u32);
        if (n > (r.bytes.len - r.at) / each) return error.Corrupt;
        return n;
    }
};

/// The layout version of a root whose checksum holds, whichever it is; null
/// for bytes that aren't a whole root. Says why a root `decodeRoot` refuses
/// isn't damaged.
pub fn rootVersion(bytes: []const u8) ?u16 {
    if (bytes.len < ROOT_MAGIC.len + 2 + 4) return null;
    const body = bytes[0 .. bytes.len - 4];
    if (!std.mem.eql(u8, body[0..ROOT_MAGIC.len], ROOT_MAGIC)) return null;
    if (std.mem.readInt(u32, bytes[bytes.len - 4 ..][0..4], .little) != checksum_mod.checksum(body)) return null;
    return std.mem.readInt(u16, body[ROOT_MAGIC.len..][0..2], .little);
}

/// A root read back. Its lists live in `arena`; `config` points into
/// `bytes`. Corrupt unless the checksum, the layout and the digest all hold.
pub fn decodeRoot(arena: Allocator, bytes: []const u8) Error!Root {
    if (bytes.len < ROOT_MAGIC.len + 2 + 4) return error.Corrupt;
    const body = bytes[0 .. bytes.len - 4];
    if (std.mem.readInt(u32, bytes[bytes.len - 4 ..][0..4], .little) != checksum_mod.checksum(body)) return error.Corrupt;
    var rd: Reader = .{ .bytes = body };
    if (!std.mem.eql(u8, try rd.take(ROOT_MAGIC.len), ROOT_MAGIC)) return error.Corrupt;
    if (try rd.int(u16) != VERSION) return error.Corrupt;
    var r: Root = undefined;
    r.format = try rd.int(u32);
    r.shard_id = try rd.int(u16);
    r.node_id = try rd.int(u32);
    r.s = try rd.int(u64);
    r.term = try rd.int(u64);
    r.entry_crc = try rd.int(u32);
    r.applied_stamp = try rd.int(u64);
    r.last_bar = try rd.int(u64);
    r.bar_bytes = try rd.int(u64);
    r.bar_counted_through = try rd.int(u64);
    r.bar_state_bytes = try rd.int(u64);
    r.config_index = try rd.int(u64);
    r.config_term = try rd.int(u64);
    const config_len = try rd.int(u32);
    if (config_len > MAX_CONFIG) return error.Corrupt;
    r.config = try rd.take(config_len);

    const runs = try arena.alloc(TermRun, try rd.count(16));
    for (runs) |*run| run.* = .{ .first_index = try rd.int(u64), .term = try rd.int(u64) };
    r.term_runs = runs;
    r.log_total = try rd.int(u64);
    const log_bytes = try arena.alloc(NsBytes, try rd.count(12));
    for (log_bytes) |*n| n.* = .{ .ns = try rd.int(u32), .bytes = try rd.int(u64) };
    r.log_bytes = log_bytes;
    const families = try arena.alloc(FamilySum, try rd.count(18));
    for (families) |*f| f.* = .{ .id = try rd.int(u16), .count = try rd.int(u64), .sum = try rd.int(u64) };
    r.families = families;
    const pieces = try arena.alloc(PieceRef, try rd.count(12));
    for (pieces) |*p| p.* = .{ .len = try rd.int(u64), .crc = try rd.int(u32) };
    r.pieces = pieces;
    const digest = try rd.int(u64);
    if (rd.at != body.len) return error.Corrupt;

    // What the lists must be for the walks over them to be the canonical
    // ones: ids rising, every family one a store has, none empty.
    for (families, 0..) |f, i| {
        if (f.id >= store_mod.MAX_FAMILIES or f.count == 0) return error.Corrupt;
        if (i > 0 and families[i - 1].id >= f.id) return error.Corrupt;
    }
    for (log_bytes, 0..) |n, i| if (i > 0 and log_bytes[i - 1].ns >= n.ns) return error.Corrupt;
    for (runs, 0..) |run, i| if (i > 0 and runs[i - 1].first_index >= run.first_index) return error.Corrupt;
    if (digest != r.digest()) return error.Corrupt;
    return r;
}

// ── Pieces ───────────────────────────────────────────────────────────────────

/// What leads a piece's file: whose it is, which piece, and its body's
/// length and checksum.
pub const PIECE_HEADER = PIECE_MAGIC.len + 2 + 2 + 8 + 4 + 8 + 4;

/// What a record adds to a piece beside its key and value.
pub const PIECE_RECORD_OVERHEAD = 2 + 4 + 4;

pub fn pieceHeader(shard_id: u16, s: u64, number: u32, body: []const u8) [PIECE_HEADER]u8 {
    var h: [PIECE_HEADER]u8 = undefined;
    @memcpy(h[0..8], PIECE_MAGIC);
    std.mem.writeInt(u16, h[8..10], VERSION, .little);
    std.mem.writeInt(u16, h[10..12], shard_id, .little);
    std.mem.writeInt(u64, h[12..20], s, .little);
    std.mem.writeInt(u32, h[20..24], number, .little);
    std.mem.writeInt(u64, h[24..32], body.len, .little);
    std.mem.writeInt(u32, h[32..36], checksum_mod.checksum(body), .little);
    return h;
}

/// A piece file's body, if the file is the piece `root` names at `number`.
pub fn pieceBody(root: *const Root, number: u32, file: []const u8) error{Corrupt}![]const u8 {
    if (number >= root.pieces.len or file.len < PIECE_HEADER) return error.Corrupt;
    const ref = root.pieces[number];
    const body = file[PIECE_HEADER..];
    const want = pieceHeader(root.shard_id, root.s, number, body);
    if (!std.mem.eql(u8, file[0..PIECE_HEADER], &want)) return error.Corrupt;
    if (body.len != ref.len or std.mem.readInt(u32, file[32..36], .little) != ref.crc) return error.Corrupt;
    return body;
}

/// Cuts a store into piece bodies, a call at a time. The store must not
/// change between the first call and the last: the cursor is a key.
pub const Encoder = struct {
    allocator: Allocator,
    store: *Store,
    fam: u16 = 0,
    /// The last key written of `fam`, once one is.
    after: std.ArrayListUnmanaged(u8) = .empty,
    in_family: bool = false,
    /// Records written of `fam`.
    seen: u64 = 0,
    hash: std.hash.Wyhash = undefined,
    sums: std.ArrayListUnmanaged(FamilySum) = .empty,
    bytes: u64 = 0,

    pub fn init(allocator: Allocator, store: *Store) Encoder {
        return .{ .allocator = allocator, .store = store };
    }

    pub fn deinit(self: *Encoder) void {
        self.after.deinit(self.allocator);
        self.sums.deinit(self.allocator);
    }

    pub const Step = enum {
        /// This call's share is encoded; the piece has room.
        more,
        /// The next record doesn't fit: `out` is a whole piece.
        piece_full,
        /// The store is through: `out` is the last piece, if it holds any.
        done,
    };

    /// Appends records to the piece in `out`: at least `step` bytes of
    /// them, unless the piece reaches `piece` bytes or the store ends
    /// first. A record that alone is past `piece` goes whole into an empty
    /// `out`, so a call on an empty piece always makes progress.
    pub fn next(self: *Encoder, out: *std.ArrayListUnmanaged(u8), piece: usize, step: usize) Allocator.Error!Step {
        const a = self.allocator;
        const start = out.items.len;
        while (self.fam < store_mod.MAX_FAMILIES) {
            const f = self.store.family(self.fam);
            // The KV machine's values, which every workload writes.
            if (f.count == 0 or (plant.is(.snapshot_drops_family) and self.fam == 10)) {
                self.fam += 1;
                continue;
            }
            if (!self.in_family) {
                self.hash = std.hash.Wyhash.init(store_mod.CHECKSUM_SEED);
                store_mod.walkHead(self.fam, f.count, store_mod.HashSink{ .h = &self.hash }) catch |err| switch (err) {};
                self.in_family = true;
                self.seen = 0;
                self.after.clearRetainingCapacity();
            }
            var it = if (self.seen == 0) self.store.range(self.fam, "") else self.store.rangeAfter(self.fam, "", self.after.items);
            while (it.next()) |rec| {
                const key = rec.key();
                const size = PIECE_RECORD_OVERHEAD + key.len + rec.value.len;
                if (out.items.len > 0 and out.items.len + size > piece) return .piece_full;
                if (out.items.len - start >= step) return .more;
                // A walk that yields more than the family holds, or a key
                // not past the last, is a tree that loops: stop here, at
                // the key, not in a snapshot that never ends.
                if (self.seen >= f.count or (self.seen > 0 and std.mem.order(u8, self.after.items, key) != .lt))
                    std.debug.panic("snapshot: family {d}'s keys do not ascend at record {d} of {d}", .{ self.fam, self.seen, f.count });
                try out.ensureUnusedCapacity(a, size);
                try self.after.ensureTotalCapacity(a, key.len);
                put(out, a, u16, self.fam) catch unreachable;
                put(out, a, u32, @intCast(key.len)) catch unreachable;
                put(out, a, u32, @intCast(rec.value.len)) catch unreachable;
                out.appendSliceAssumeCapacity(key);
                out.appendSliceAssumeCapacity(rec.value);
                store_mod.walkRecord(key, rec.value, store_mod.HashSink{ .h = &self.hash }) catch |err| switch (err) {};
                self.after.clearRetainingCapacity();
                self.after.appendSliceAssumeCapacity(key);
                self.seen += 1;
                self.bytes += size;
            }
            try self.sums.append(a, .{ .id = self.fam, .count = f.count, .sum = self.hash.final() });
            self.in_family = false;
            self.fam += 1;
        }
        return .done;
    }
};

/// Reads piece bodies in order against a root, before any store is
/// touched: every family the root names arrives whole, in order, with the
/// sum the root gives it, and nothing else does.
pub const Verifier = struct {
    root: *const Root,
    at: usize = 0,
    seen: u64 = 0,
    hash: std.hash.Wyhash = undefined,
    last: std.ArrayListUnmanaged(u8) = .empty,

    pub fn deinit(self: *Verifier, a: Allocator) void {
        self.last.deinit(a);
    }

    pub fn feed(self: *Verifier, a: Allocator, body: []const u8) Error!void {
        var rd: Reader = .{ .bytes = body };
        while (rd.at < body.len) {
            const fam = try rd.int(u16);
            const key_len = try rd.int(u32);
            const value_len = try rd.int(u32);
            const key = try rd.take(key_len);
            const value = try rd.take(value_len);
            if (self.at < self.root.families.len and self.seen == self.root.families[self.at].count) try self.close();
            if (self.at >= self.root.families.len or self.root.families[self.at].id != fam) return error.Corrupt;
            if (self.seen == 0) {
                self.hash = std.hash.Wyhash.init(store_mod.CHECKSUM_SEED);
                store_mod.walkHead(fam, self.root.families[self.at].count, store_mod.HashSink{ .h = &self.hash }) catch |err| switch (err) {};
            } else if (std.mem.order(u8, self.last.items, key) != .lt) return error.Corrupt;
            store_mod.walkRecord(key, value, store_mod.HashSink{ .h = &self.hash }) catch |err| switch (err) {};
            self.last.clearRetainingCapacity();
            try self.last.appendSlice(a, key);
            self.seen += 1;
        }
    }

    fn close(self: *Verifier) error{Corrupt}!void {
        if (self.hash.final() != self.root.families[self.at].sum) return error.Corrupt;
        self.at += 1;
        self.seen = 0;
    }

    /// Every piece fed: whether they were the whole of what the root names.
    pub fn finish(self: *Verifier) error{Corrupt}!void {
        if (self.at < self.root.families.len) {
            if (self.seen != self.root.families[self.at].count) return error.Corrupt;
            try self.close();
        }
        if (self.at != self.root.families.len) return error.Corrupt;
    }
};

/// Links a verified piece body's records into `store`, which held none of
/// them. Through the store's own link, so its counts read as they do after
/// the writes that made the state.
pub fn fill(store: *Store, body: []const u8) Allocator.Error!void {
    var rd: Reader = .{ .bytes = body };
    while (rd.at < body.len) {
        const fam = rd.int(u16) catch unreachable; // verified
        const key_len = rd.int(u32) catch unreachable;
        const value_len = rd.int(u32) catch unreachable;
        const key = rd.take(key_len) catch unreachable;
        const value = rd.take(value_len) catch unreachable;
        const rec = try store.allocRecord(key);
        errdefer store.freeRecord(rec);
        const copy = try store.allocator.dupe(u8, value);
        store.link(fam, rec, copy);
    }
}

// ── Paths ────────────────────────────────────────────────────────────────────

pub const DIR = "snapshots";
pub const ROOT = "root";
/// The root while it is written: renamed to `ROOT` once it is on disk.
pub const ROOT_TMP = "root.tmp";
pub const DIR_NAME_LEN = 20;
pub const PIECE_NAME_LEN = 10 + ".piece".len;

/// A snapshot's directory under `DIR`, named by its index alone. Names are
/// built from server-assigned integers only: no name a client chose can
/// reach a path.
pub fn dirName(buf: *[DIR_NAME_LEN + 1]u8, s: u64) [:0]const u8 {
    return std.fmt.bufPrintSentinel(buf, "{d:0>20}", .{s}, 0) catch unreachable;
}

pub fn pieceName(buf: *[PIECE_NAME_LEN + 1]u8, number: u32) [:0]const u8 {
    return std.fmt.bufPrintSentinel(buf, "{d:0>10}.piece", .{number}, 0) catch unreachable;
}

/// The index a directory under `DIR` is named for, if `dirName` made it.
pub fn parseDirName(name: []const u8) ?u64 {
    if (name.len != DIR_NAME_LEN) return null;
    for (name) |ch| if (ch < '0' or ch > '9') return null;
    return std.fmt.parseInt(u64, name, 10) catch null;
}

// ═══════════════════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════════════════

const testing = std.testing;

fn testPut(store: *Store, fam: u16, key: []const u8, value: []const u8) !void {
    const rec = try store.allocRecord(key);
    errdefer store.freeRecord(rec);
    store.link(fam, rec, try store.allocator.dupe(u8, value));
}

const TEST_FAMS = [_]u16{ 4, 10, 47, 83, 127 };

fn testFill(store: *Store, order: enum { up, down }) !void {
    var kb: [16]u8 = undefined;
    var vb: [600]u8 = undefined;
    for (TEST_FAMS) |fam| {
        var n: u32 = 0;
        while (n < 40) : (n += 1) {
            const i = if (order == .up) n else 39 - n;
            const key = try std.fmt.bufPrint(&kb, "k{d:0>4}", .{i * 7 + fam});
            const value = vb[0 .. (i * 37 + fam) % vb.len];
            @memset(value, @intCast(i + fam % 7));
            try testPut(store, fam, key, value);
        }
    }
}

const Cut = struct {
    arena: std.heap.ArenaAllocator,
    bodies: std.ArrayListUnmanaged([]u8) = .empty,
    root: Root = undefined,

    fn deinit(self: *Cut) void {
        self.arena.deinit();
    }
};

/// `store` cut into pieces of about `budget` bytes, and a root over them.
fn testCut(store: *Store, budget: usize) !Cut {
    var cut: Cut = .{ .arena = std.heap.ArenaAllocator.init(testing.allocator) };
    errdefer cut.deinit();
    const a = cut.arena.allocator();
    var enc = Encoder.init(a, store);
    var pieces: std.ArrayListUnmanaged(PieceRef) = .empty;
    var step: Encoder.Step = .more;
    while (step != .done) {
        var body: std.ArrayListUnmanaged(u8) = .empty;
        // In shares a third of a piece, as a writer on a time budget takes it.
        step = .more;
        while (step == .more) step = try enc.next(&body, budget, budget / 3 + 1);
        if (body.items.len == 0) break;
        try cut.bodies.append(a, body.items);
        try pieces.append(a, .{ .len = body.items.len, .crc = checksum_mod.checksum(body.items) });
    }
    try testing.expectEqual(Encoder.Step.done, step);
    cut.root = .{
        .format = 86,
        .shard_id = 3,
        .node_id = 1,
        .s = 900,
        .term = 4,
        .entry_crc = 0xabcd,
        .applied_stamp = 1_700_000_000_000,
        .last_bar = 900,
        .bar_bytes = 0,
        .bar_counted_through = 900,
        .bar_state_bytes = 70 << 20,
        .config_index = 12,
        .config_term = 1,
        .config = "a membership",
        .term_runs = try a.dupe(TermRun, &.{ .{ .first_index = 1, .term = 1 }, .{ .first_index = 40, .term = 4 } }),
        .log_total = 5000,
        .log_bytes = try a.dupe(NsBytes, &.{ .{ .ns = 1, .bytes = 4000 }, .{ .ns = 2, .bytes = 1000 } }),
        .families = enc.sums.items,
        .pieces = pieces.items,
    };
    return cut;
}

test "snapshot: a store cut into pieces and filled back holds the same families, however small the pieces" {
    var store = Store.init(testing.allocator);
    defer store.deinit();
    try testFill(&store, .up);
    // A record past the budget: it goes whole.
    const big = try testing.allocator.alloc(u8, 5000);
    defer testing.allocator.free(big);
    @memset(big, 9);
    try testPut(&store, 47, "zz-big", big);

    for ([_]usize{ 64, 1024, 1 << 20 }) |budget| {
        var cut = try testCut(&store, budget);
        defer cut.deinit();
        if (budget == 64) try testing.expect(cut.bodies.items.len > TEST_FAMS.len * 40);
        if (budget == 1 << 20) try testing.expectEqual(@as(usize, 1), cut.bodies.items.len);

        var v: Verifier = .{ .root = &cut.root };
        defer v.deinit(testing.allocator);
        for (cut.bodies.items) |body| try v.feed(testing.allocator, body);
        try v.finish();

        var back = Store.init(testing.allocator);
        defer back.deinit();
        for (cut.bodies.items) |body| try fill(&back, body);
        var fam: u16 = 0;
        while (fam < store_mod.MAX_FAMILIES) : (fam += 1) {
            try testing.expectEqual(store_mod.checksum(&store, fam), store_mod.checksum(&back, fam));
            try testing.expectEqual(store.family(fam).count, back.family(fam).count);
            // A reader that remembered no commits sees a loaded family has some.
            try testing.expectEqual(store.family(fam).count > 0, back.family(fam).commits > 0);
        }
        try testing.expectEqual(store.encodedBytes(), back.encodedBytes());
    }
}

test "snapshot: each family's sum in the root is the store's checksum of it, and only families holding records are named" {
    var store = Store.init(testing.allocator);
    defer store.deinit();
    try testFill(&store, .up);
    var cut = try testCut(&store, 300);
    defer cut.deinit();
    try testing.expectEqual(TEST_FAMS.len, cut.root.families.len);
    for (cut.root.families, TEST_FAMS) |f, fam| {
        try testing.expectEqual(fam, f.id);
        try testing.expectEqual(@as(u64, 40), f.count);
        try testing.expectEqual(store_mod.checksum(&store, fam), f.sum);
    }
}

test "snapshot: the digest is the state's alone: equal across write order, piece size, shard and node; unequal when a value or a logged field differs" {
    var a = Store.init(testing.allocator);
    defer a.deinit();
    try testFill(&a, .up);
    var b = Store.init(testing.allocator);
    defer b.deinit();
    try testFill(&b, .down);

    var ca = try testCut(&a, 128);
    defer ca.deinit();
    var cb = try testCut(&b, 4096);
    defer cb.deinit();
    try testing.expect(ca.root.pieces.len != cb.root.pieces.len);
    cb.root.shard_id = 9;
    cb.root.node_id = 7;
    cb.root.format = 99;
    try testing.expectEqual(ca.root.digest(), cb.root.digest());

    // One byte of one value.
    const node = b.find(10, "k0010").?;
    store_mod.Record.of(node).value[0] ^= 1;
    var cc = try testCut(&b, 4096);
    defer cc.deinit();
    try testing.expect(ca.root.digest() != cc.root.digest());

    // Each logged field moves it.
    const base = ca.root.digest();
    inline for (.{ "s", "term", "entry_crc", "applied_stamp", "last_bar", "bar_bytes", "bar_counted_through", "bar_state_bytes", "config_index", "config_term", "log_total" }) |field| {
        var r = ca.root;
        @field(r, field) += 1;
        try testing.expect(r.digest() != base);
    }
    var r = ca.root;
    r.config = "b membership";
    try testing.expect(r.digest() != base);
    r = ca.root;
    r.term_runs = r.term_runs[0..1];
    try testing.expect(r.digest() != base);
    r = ca.root;
    r.log_bytes = r.log_bytes[0..1];
    try testing.expect(r.digest() != base);
}

test "snapshot: a root reads back as written; any flipped byte or a short file is corrupt" {
    var store = Store.init(testing.allocator);
    defer store.deinit();
    try testFill(&store, .up);
    var cut = try testCut(&store, 2000);
    defer cut.deinit();
    const bytes = try encodeRoot(testing.allocator, &cut.root);
    defer testing.allocator.free(bytes);

    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const back = try decodeRoot(arena.allocator(), bytes);
    try testing.expectEqual(cut.root.digest(), back.digest());
    try testing.expectEqual(cut.root.format, back.format);
    try testing.expectEqual(cut.root.shard_id, back.shard_id);
    try testing.expectEqual(cut.root.node_id, back.node_id);
    try testing.expectEqual(cut.root.s, back.s);
    try testing.expectEqual(cut.root.bar_state_bytes, back.bar_state_bytes);
    try testing.expectEqualStrings(cut.root.config, back.config);
    try testing.expectEqualSlices(TermRun, cut.root.term_runs, back.term_runs);
    try testing.expectEqualSlices(NsBytes, cut.root.log_bytes, back.log_bytes);
    try testing.expectEqualSlices(FamilySum, cut.root.families, back.families);
    try testing.expectEqualSlices(PieceRef, cut.root.pieces, back.pieces);

    const copy = try testing.allocator.dupe(u8, bytes);
    defer testing.allocator.free(copy);
    for (copy, 0..) |_, i| {
        copy[i] ^= 0x40;
        try testing.expectError(error.Corrupt, decodeRoot(arena.allocator(), copy));
        copy[i] ^= 0x40;
    }
    var n: usize = 0;
    while (n < bytes.len) : (n += 1) try testing.expectError(error.Corrupt, decodeRoot(arena.allocator(), bytes[0..n]));

    // A root of an older layout is refused, its checksum holding or not.
    std.mem.writeInt(u16, copy[ROOT_MAGIC.len..][0..2], VERSION - 1, .little);
    std.mem.writeInt(u32, copy[copy.len - 4 ..][0..4], checksum_mod.checksum(copy[0 .. copy.len - 4]), .little);
    try testing.expectError(error.Corrupt, decodeRoot(arena.allocator(), copy));
}

test "snapshot: a root whose checksum holds but whose lists aren't canonical is corrupt" {
    var store = Store.init(testing.allocator);
    defer store.deinit();
    try testFill(&store, .up);
    var cut = try testCut(&store, 2000);
    defer cut.deinit();
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Families out of order, one past the store's last, one empty.
    const fams = try a.dupe(FamilySum, cut.root.families);
    for ([_]struct { at: usize, id: u16, count: u64 }{ .{ .at = 1, .id = 4, .count = 40 }, .{ .at = 4, .id = 128, .count = 40 }, .{ .at = 0, .id = 4, .count = 0 } }) |bad| {
        @memcpy(fams, cut.root.families);
        fams[bad.at].id = bad.id;
        fams[bad.at].count = bad.count;
        var r = cut.root;
        r.families = fams;
        try testing.expectError(error.Corrupt, decodeRoot(a, try encodeRoot(a, &r)));
    }
}

test "snapshot: pieces that aren't what the root names fail before a store is touched" {
    var store = Store.init(testing.allocator);
    defer store.deinit();
    try testFill(&store, .up);
    var cut = try testCut(&store, 700);
    defer cut.deinit();
    const a = cut.arena.allocator();
    const bodies = cut.bodies.items;
    try testing.expect(bodies.len > 4);

    const Run = struct {
        fn run(root: *const Root, list: []const []const u8) Error!void {
            var v: Verifier = .{ .root = root };
            defer v.deinit(testing.allocator);
            for (list) |body| try v.feed(testing.allocator, body);
            try v.finish();
        }
    };
    try Run.run(&cut.root, bodies);
    // The last piece missing; one missing in the middle; two swapped; one twice.
    try testing.expectError(error.Corrupt, Run.run(&cut.root, bodies[0 .. bodies.len - 1]));
    var list = try a.dupe([]const u8, bodies);
    try testing.expectError(error.Corrupt, Run.run(&cut.root, list[1..]));
    std.mem.swap([]const u8, &list[1], &list[2]);
    try testing.expectError(error.Corrupt, Run.run(&cut.root, list));
    list = try a.dupe([]const u8, bodies);
    list[2] = list[1];
    try testing.expectError(error.Corrupt, Run.run(&cut.root, list));
    // A value's byte changed, lengths intact.
    list = try a.dupe([]const u8, bodies);
    const bent = try a.dupe(u8, bodies[0]);
    bent[bent.len - 1] ^= 1;
    list[0] = bent;
    try testing.expectError(error.Corrupt, Run.run(&cut.root, list));
    // A body cut short mid-record.
    list = try a.dupe([]const u8, bodies);
    list[0] = bodies[0][0 .. bodies[0].len - 3];
    try testing.expectError(error.Corrupt, Run.run(&cut.root, list));
    // A sum the root has wrong.
    const fams = try a.dupe(FamilySum, cut.root.families);
    fams[2].sum +%= 1;
    var r = cut.root;
    r.families = fams;
    try testing.expectError(error.Corrupt, Run.run(&r, bodies));
}

test "snapshot: a piece file is its root's piece at that number, for that shard and index, or it is corrupt" {
    var store = Store.init(testing.allocator);
    defer store.deinit();
    try testFill(&store, .up);
    var cut = try testCut(&store, 3000);
    defer cut.deinit();
    const a = cut.arena.allocator();
    const body = cut.bodies.items[1];
    const header = pieceHeader(cut.root.shard_id, cut.root.s, 1, body);
    const file = try std.mem.concat(a, u8, &.{ &header, body });
    try testing.expectEqualSlices(u8, body, try pieceBody(&cut.root, 1, file));

    try testing.expectError(error.Corrupt, pieceBody(&cut.root, 0, file));
    try testing.expectError(error.Corrupt, pieceBody(&cut.root, @intCast(cut.root.pieces.len), file));
    try testing.expectError(error.Corrupt, pieceBody(&cut.root, 1, file[0 .. file.len - 1]));
    try testing.expectError(error.Corrupt, pieceBody(&cut.root, 1, file[0..10]));
    var other = cut.root;
    other.shard_id += 1;
    try testing.expectError(error.Corrupt, pieceBody(&other, 1, file));
    other = cut.root;
    other.s += 1;
    try testing.expectError(error.Corrupt, pieceBody(&other, 1, file));
    const copy = try a.dupe(u8, file);
    for (copy, 0..) |_, i| {
        copy[i] ^= 0x10;
        try testing.expectError(error.Corrupt, pieceBody(&cut.root, 1, copy));
        copy[i] ^= 0x10;
    }
}

test "snapshot: names come from the index and piece number alone" {
    // No slice parameter: a name can't be passed in.
    inline for (.{ dirName, pieceName }) |f| {
        const params = @typeInfo(@TypeOf(f)).@"fn".param_types;
        try testing.expectEqual(@as(usize, 2), params.len);
        try testing.expect(@typeInfo(params[1].?) == .int);
    }
    var d: [DIR_NAME_LEN + 1]u8 = undefined;
    var p: [PIECE_NAME_LEN + 1]u8 = undefined;
    try testing.expectEqualStrings("00000000000000000042", dirName(&d, 42));
    try testing.expectEqualStrings("18446744073709551615", dirName(&d, std.math.maxInt(u64)));
    try testing.expectEqualStrings("0000000007.piece", pieceName(&p, 7));
    try testing.expectEqualStrings("4294967295.piece", pieceName(&p, std.math.maxInt(u32)));
    try testing.expectEqual(@as(?u64, 42), parseDirName("00000000000000000042"));
    for ([_][]const u8{ "42", "0000000000000000004x", "000000000000000000042", "99999999999999999999", "", "../../../../../../etc" }) |bad| {
        try testing.expectEqual(@as(?u64, null), parseDirName(bad));
    }
}
