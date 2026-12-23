//! Snapshots on a simulated disk: each of a node's stores cut into pieces
//! and a root by the server's encoder, and read back by the loader a boot
//! runs (`node/snapshot_load.zig`).
//!
//! A shard keeps one store. The simulator's families keep several, some with
//! the same family in two, so a snapshot here is a root and its pieces for
//! each store, all at one index. Windows, files and the bar that a shard
//! snapshots at aren't simulated: the shard's own tests cover those.

const std = @import("std");
const snapshot = @import("../storage/snapshot.zig");
const load = @import("../node/snapshot_load.zig");
const store_mod = @import("../contract/store.zig");
const checksum_mod = @import("../util/checksum.zig");
const Allocator = std.mem.Allocator;
const Store = store_mod.Store;

/// Small pieces, so a snapshot of a small state still has several.
const PIECE = 2048;
const STEP = 512;
/// The data format is the directory's to check: any number does here.
const FORMAT = 1;
const NO_SKIPS: @import("../node/repair.zig").Skips = .{};

/// What a root records beside the state, read off the node at `s`.
pub const At = struct {
    s: u64,
    term: u64,
    entry_crc: u32,
    applied_stamp: u64,
    config_index: u64,
    config_term: u64,
    config: []const u8,
    term_runs: []const snapshot.TermRun,
};

pub const Snapshot = struct {
    arena: std.heap.ArenaAllocator,
    s: u64,
    stores: []Stored,

    const Stored = struct {
        root: []const u8,
        files: std.ArrayListUnmanaged([]const u8),

        fn source(self: *Stored) load.Source {
            return .{ .ctx = self, .read = read };
        }

        fn read(ctx: *anyopaque, number: u32, out: []u8) load.Source.ReadError!u64 {
            const self: *Stored = @ptrCast(@alignCast(ctx));
            if (number >= self.files.items.len) return error.Unreadable;
            const file = self.files.items[number];
            const n = @min(file.len, out.len);
            @memcpy(out[0..n], file[0..n]);
            return file.len;
        }
    };

    /// `stores` as they are, at `at`.
    pub fn take(allocator: Allocator, id: u32, at: At, stores: []const *Store) !Snapshot {
        var self: Snapshot = .{ .arena = std.heap.ArenaAllocator.init(allocator), .s = at.s, .stores = undefined };
        errdefer self.arena.deinit();
        const a = self.arena.allocator();
        self.stores = try a.alloc(Stored, stores.len);
        for (stores, self.stores) |store, *out| {
            out.files = .empty;
            var enc = snapshot.Encoder.init(a, store);
            var pieces: std.ArrayListUnmanaged(snapshot.PieceRef) = .empty;
            var step: snapshot.Encoder.Step = .more;
            while (step != .done) {
                var body: std.ArrayListUnmanaged(u8) = .empty;
                step = .more;
                while (step == .more) step = try enc.next(&body, PIECE, STEP);
                if (body.items.len == 0) break;
                const header = snapshot.pieceHeader(0, at.s, @intCast(pieces.items.len), body.items);
                try out.files.append(a, try std.mem.concat(a, u8, &.{ &header, body.items }));
                try pieces.append(a, .{ .len = body.items.len, .crc = checksum_mod.checksum(body.items) });
            }
            const root: snapshot.Root = .{
                .format = FORMAT,
                .shard_id = 0,
                .node_id = id,
                .s = at.s,
                .term = at.term,
                .entry_crc = at.entry_crc,
                .applied_stamp = at.applied_stamp,
                // Bars are the partition's, which the simulator has none of.
                .last_bar = 0,
                .bar_bytes = 0,
                .bar_counted_through = at.s,
                .bar_state_bytes = 0,
                .config_index = at.config_index,
                .config_term = at.config_term,
                .config = at.config,
                .term_runs = at.term_runs,
                .log_total = 0,
                .log_bytes = &.{},
                .families = enc.sums.items,
                .pieces = pieces.items,
            };
            out.root = try snapshot.encodeRoot(a, &root);
        }
        return self;
    }

    pub fn deinit(self: *Snapshot) void {
        self.arena.deinit();
    }

    pub const Ready = union(enum) { roots: []snapshot.Root, refused: load.Refusal, not_ours };

    /// Every store's root, read and checked as a boot does before it changes
    /// anything. Allocates in `arena`. Every node here runs one build, so
    /// none applied an entry a later repair skips: there are no skips to ask.
    pub fn ready(self: *Snapshot, arena: Allocator, node_id: u32, log: load.LogAt) Allocator.Error!Ready {
        const roots = try arena.alloc(snapshot.Root, self.stores.len);
        for (self.stores, roots) |*st, *root| {
            root.* = switch (try load.readRoot(arena, st.root, self.s, FORMAT, .{ .shard_id = 0, .node_id = node_id })) {
                .root => |r| r,
                .refused => |why| return .{ .refused = why },
                .not_ours => return .not_ours,
            };
            const refused = load.check(arena, root, log, &NO_SKIPS, st.source()) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                error.Blocked, error.NotOurs, error.Cancelled => unreachable, // `read` gives none
            };
            if (refused) |why| return .{ .refused = why };
        }
        return .{ .roots = roots };
    }

    /// Empties each store and fills it from its pieces, which `ready` passed.
    pub fn fill(self: *Snapshot, roots: []const snapshot.Root, stores: []const *Store) !void {
        for (self.stores, roots, stores) |*st, *root, store| {
            store.clear();
            try load.fill(store, root, st.source());
        }
    }
};
