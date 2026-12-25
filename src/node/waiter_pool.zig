//! WaiterPool — Unified blocking/long-poll infrastructure for the shard.
//!
//! Any handler that needs to defer a response (blocking GET, blocking dequeue,
//! stream long-poll, worker await) registers a **Waiter** in the pool.  The
//! pool is owned by the shard and ticked every reactor iteration to expire
//! stale waiters.
//!
//! ## Design Principles
//!
//! 1. **One pool per shard** — no per-handler waiter arrays.  This keeps
//!    timeout scanning in a single tight loop and avoids handler coupling.
//!
//! 2. **Tag-dispatch** — Each waiter carries a `Kind` tag that tells the
//!    notification path which projection to query and how to serialize the
//!    response.  Handlers call `pool.notify(kind, key)` after mutations.
//!
//! 3. **Fixed-capacity** — The pool is a flat array with swap-remove. A
//!    key that fits the waiter's inline buffer allocates nothing; a longer
//!    one is copied to the heap and freed when its waiter goes.
//!
//! 4. **Connection-safe** — Waiters name their connection by owner shard, fd
//!    and conn id; if it closes before the waiter fires, `removeByConnection()`
//!    cleans up.
//!
//! ## Supported Blocking Operations
//!
//! | Kind          | Trigger                       | Response                          |
//! |---------------|-------------------------------|-----------------------------------|
//! | `kv_get`      | KV put/delete on matching key | Value response (with version)     |
//! | `stream_read` | Stream append on matching key | Records after the read's cursor   |
//! | `queue_dequeue`| Queue enqueue on matching key| Dequeued message                  |
//! | `action_await`| Action invoked matching key   | Task payload                      |
//!
//! ## Wire Protocol Mapping
//!
//! | CLI Flag   | Wire Option | Semantics              |
//! |------------|-------------|------------------------|
//! | `--wait`   | `block_ms`  | Wait until data exists |
//! | `--block`  | `wait_ms`   | Watch for next change  |
//! | `--follow` | `block_ms`  | Continuous tail (stream)|
//!
//! ## Integration
//!
//! ```zig
//! // In handler — register a waiter
//! shard.waiter_pool.register(.{
//!     .kind = .kv_get,
//!     .reply_to = conn.replyTo(),
//!     .request_id = req.header.request_id,
//!     .key = req.key,
//!     .min_version = current_version,
//!     .timeout_ms = block_ms,
//! });
//! conn.response_deferred = true;
//!
//! // In handler — after mutation commits
//! shard.waiter_pool.notify(.kv_get, key, shard);
//!
//! // In shard tick loop
//! shard.waiter_pool.expireTimeouts(shard);
//! ```

const std = @import("std");
const large_buffer = @import("../util/large_buffer.zig");
const proto = @import("../protocol/proto.zig");
const ReplyTo = @import("reply_to.zig").ReplyTo;
const log = @import("stdx").log;
const StreamID = @import("../stream/stream_id.zig").StreamID;
const NamespaceId = @import("../namespace/table.zig").Id;

/// Maximum concurrent waiters per shard across all subsystems: room for
/// every other shard's share of blocking reads (`ReplyPool`) beside
/// `LOCAL_WAITERS`. About 1.5 MB a shard.
pub const MAX_WAITERS: u16 = 4096;

/// Waiters for this shard's own clients' blocking reads and its parked
/// workers; the rest are for requests from other shards or nodes. Each side is held to its part (`register`), so neither can fill
/// the pool and leave the other's reads answered empty at once — a
/// consumer would spin.
pub const LOCAL_WAITERS: u16 = 1024;

/// The longest any blocking request waits: a wait with no end would leave
/// its client unanswered. A longer wait is refused when it is dispatched.
pub const MAX_BLOCK_MS: u32 = 5 * 60 * 1000;

/// Classification of what a waiter is waiting for.
/// Used by `notify()` to filter which waiters to wake and by
/// the response path to serialize the correct wire format.
pub const WaiterKind = enum(u8) {
    /// KV blocking GET — waits for a key to exist or change version.
    kv_get,

    /// Stream blocking read — waits for new messages on a stream.
    stream_read,

    /// Queue blocking dequeue — waits for a message to become available.
    queue_dequeue,

    /// Action await — blocks until an action task is dispatched.
    action_await,

    /// Stream group read — blocks until new messages arrive for a consumer group.
    stream_group_read,

    /// A stream read whose payloads are being read back from disk: made
    /// again once they are, and refused retryable if they aren't in time.
    stream_disk_read,

    /// A run's history read, of either family, whose chunks haven't all
    /// landed, or are being read back from disk: asked again as they land,
    /// and at its deadline answered with what did. Its key is the family
    /// byte, then the run's key; `stream.limit` is its limit,
    /// `stream.partition` its order and whether it has a cursor, and
    /// `min_version` the cursor.
    history_read,
};

/// The window a parked stream read covers: records of one stream strictly
/// after `after`, up to `end` inclusive, optionally in one partition. Each
/// wake-up re-runs this read rather than comparing a version, so it answers
/// only with records the read asked for, and an append proposed before the
/// read parked but applied after still wakes it.
pub const StreamWindow = struct {
    /// The stream, as its projection and its disk reads key it
    /// (`router.nsNameKey`).
    stream: [12]u8 = @splat(0),
    after: StreamID = StreamID.MIN,
    end: StreamID = StreamID.MAX,
    partition: ?u32 = null,
    limit: u32 = 0,
};

/// A single pending waiter registration.
///
/// The key is copied to avoid lifetime issues with request payloads:
/// inline when it fits `key_buf`, else onto the pool's heap.
pub const Waiter = struct {
    /// What this waiter is blocking on.
    kind: WaiterKind,

    /// Where the answer goes. The waiter lives on the data shard; the
    /// asker may be another shard's client or another node.
    reply_to: ReplyTo,

    /// Original request ID — needed for matching the response.
    request_id: u64,

    /// The request's op and namespace, by which its client's key is judged
    /// again while it waits.
    op: u16,
    ns: NamespaceId,

    /// Inline key storage (namespace + key for KV/queue/stream/action name).
    key_buf: [INLINE_KEY]u8,
    key_len: u16,
    /// A key longer than `key_buf`, owned by the pool.
    key_heap: ?[]u8 = null,

    /// Minimum version/offset threshold.
    ///   - KV:     trigger when `entry.version > min_version`
    ///   - Stream: unused; see `stream`
    ///   - Queue:  the queue's name hash
    ///   - Worker: `(ns_len << 16) | action_len`, the lengths that locate the
    ///             namespace and action name inside `key`
    min_version: u64,

    /// Stream reads: the window re-run on wake. Group reads: `stream`,
    /// and `after` = the stream's last id when the read parked.
    stream: StreamWindow,

    /// Deadline on the monotonic clock, so a wall-clock step cannot hold a
    /// waiter past its cap or end it early; always set.
    expires_at_ms: u64,

    /// Slot is occupied.
    active: bool,

    /// Get the key slice.
    pub fn key(self: *const Waiter) []const u8 {
        return self.key_heap orelse self.key_buf[0..self.key_len];
    }
};

/// Per-shard waiter pool.  Fixed-capacity, allocated once.
///
/// Waiters are stored in a flat array and managed with swap-remove.
/// This gives O(1) insert, O(1) remove, and O(n) scan for notify/expire.
/// A key this long or shorter is held inline; most are.
const INLINE_KEY = 256;

/// The longest key a waiter keeps: a KV key as state stores it, its
/// namespace's id in front, is the longest any kind waits on.
pub const MAX_WAITER_KEY = @import("../protocol/limits.zig").MAX_KV_KEY;

pub const WaiterPool = struct {
    allocator: std.mem.Allocator,
    waiters: []Waiter,
    count: u16,
    /// The shard whose clients count as local.
    owner: u16 = 0,
    /// Split between local and forwarded (`LOCAL_WAITERS`): only a shard of
    /// several, or a cluster member, has other shards' or nodes' reads to
    /// keep room for.
    split: bool = true,
    /// Waiters answering another shard or node.
    forwarded: u16 = 0,
    /// Waiters of each kind, so a change nobody waits on skips the scan.
    of_kind: [@typeInfo(WaiterKind).@"enum".field_names.len]u16 = @splat(0),
    full_warn_ms: u64 = 0,
    /// Asked before each waiter is given its answer, or what its wait ends
    /// with: whether its client's key was taken away. If so it was refused,
    /// and is removed. Gets the loop's `ctx`.
    guard: ?*const fn (waiter: *const Waiter, ctx: *anyopaque) bool = null,
    /// Loops over the waiters under way that hand something out.
    loops: u8 = 0,

    fn refused(self: *const WaiterPool, w: *const Waiter, ctx: *anyopaque) bool {
        return if (self.guard) |g| g(w, ctx) else false;
    }

    /// Remove the waiters `answered` says it answered. Never from inside a
    /// loop over them, whose place it would move.
    pub fn removeAnswered(self: *WaiterPool, answered: *const fn (waiter: *const Waiter, ctx: *anyopaque) bool, ctx: *anyopaque) void {
        std.debug.assert(self.loops == 0);
        self.loops += 1;
        defer self.loops -= 1;
        var i: u16 = 0;
        while (i < self.count) {
            if (answered(&self.waiters[i], ctx)) self.swapRemove(i) else i += 1;
        }
    }

    pub fn init(allocator: std.mem.Allocator) !WaiterPool {
        return .{
            .allocator = allocator,
            // Mapped, not filled: only the waiters in use are ever touched.
            .waiters = try large_buffer.alloc(allocator, Waiter, MAX_WAITERS),
            .count = 0,
        };
    }

    fn isForwarded(self: *const WaiterPool, reply_to: ReplyTo) bool {
        return switch (reply_to) {
            .socket => |s| s.shard != self.owner,
            .remote => true,
        };
    }

    pub fn deinit(self: *WaiterPool, allocator: std.mem.Allocator) void {
        for (self.waiters[0..self.count]) |w| if (w.key_heap) |k| allocator.free(k);
        large_buffer.free(allocator, Waiter, self.waiters);
    }

    // ── Registration ────────────────────────────────────────────────────

    pub const RegisterOpts = struct {
        kind: WaiterKind,
        /// Required — no default: a wrong address sends the answer to
        /// another client.
        reply_to: ReplyTo,
        request_id: u64,
        /// No defaults: without these its client's key isn't judged again.
        op: u16,
        ns: NamespaceId,
        key: []const u8,
        min_version: u64 = 0,
        stream: StreamWindow = .{},
        /// At most `MAX_BLOCK_MS`; callers do not register a wait of 0.
        timeout_ms: u32,
    };

    /// Register a new waiter. False when its part of the pool is full
    /// (`LOCAL_WAITERS`), the key is empty or longer than `MAX_WAITER_KEY`,
    /// or a long key can't be copied.
    pub fn register(self: *WaiterPool, opts: RegisterOpts) bool {
        // A wait is judged again by its namespace whenever a key is taken away.
        // No client gets here without one: `dispatchLocal` refuses an op that
        // waits, and what may wait for a disk alone, a history or a stream read,
        // waits under the id it has just read by. A new kind of wait must keep
        // to this.
        std.debug.assert(opts.ns != .invalid);
        const forwarded = self.isForwarded(opts.reply_to);
        const room = if (!self.split) self.count < MAX_WAITERS else if (forwarded) self.forwarded < MAX_WAITERS - LOCAL_WAITERS else self.count - self.forwarded < LOCAL_WAITERS;
        const now_ms = @import("stdx").time.monotonicMs();
        if (!room) {
            if (now_ms -| self.full_warn_ms >= 10_000) {
                self.full_warn_ms = now_ms;
                log.warn("waiter pool full ({d} waiting, {d} of them for other shards); blocking reads are refused overloaded until some return", .{ self.count, self.forwarded });
            }
            return false;
        }
        if (opts.key.len == 0 or opts.key.len > MAX_WAITER_KEY) return false;
        const heap_key = if (opts.key.len > INLINE_KEY) self.allocator.dupe(u8, opts.key) catch return false else null;

        // Waits of 0 and over the cap never get here (see the fields' docs);
        // clamped rather than trusted all the same.
        const expires: u64 = now_ms + std.math.clamp(opts.timeout_ms, 1, MAX_BLOCK_MS);

        var w = &self.waiters[self.count];
        w.kind = opts.kind;
        w.reply_to = opts.reply_to;
        w.request_id = opts.request_id;
        w.op = opts.op;
        w.ns = opts.ns;
        w.key_buf = undefined;
        w.key_heap = heap_key;
        if (heap_key == null) @memcpy(w.key_buf[0..opts.key.len], opts.key);
        w.key_len = @intCast(opts.key.len);
        w.min_version = opts.min_version;
        w.stream = opts.stream;
        w.expires_at_ms = expires;
        w.active = true;
        self.count += 1;
        if (forwarded) self.forwarded += 1;
        self.of_kind[@backingInt(opts.kind)] += 1;
        return true;
    }

    // ── Notification ────────────────────────────────────────────────────

    /// Callback type for resolving a waiter.
    ///
    /// The shard passes a resolver function that:
    ///   1. Looks up the current state (projection get/dequeue/read)
    ///   2. Serializes the wire response
    ///   3. Queues it on the connection's write buffer
    ///   4. Flushes to the client
    ///
    /// Returns `true` if the waiter was satisfied (should be removed); a
    /// resolver that returns `false` may update the waiter for its next try.
    pub const ResolverFn = *const fn (waiter: *Waiter, ctx: *anyopaque) bool;

    /// Wake all waiters matching `kind` + `key`.
    ///
    /// The `resolver` callback is responsible for checking version thresholds,
    /// building the response, and writing to the connection.  If it returns
    /// `true`, the waiter is removed.
    ///
    /// Usage from a handler:
    /// ```zig
    /// shard.waiter_pool.notify(.kv_get, key, resolveKVWaiter, shard);
    /// ```
    pub fn notify(self: *WaiterPool, kind: WaiterKind, notify_key: []const u8, resolver: ResolverFn, ctx: *anyopaque) void {
        if (self.of_kind[@backingInt(kind)] == 0) return;
        self.loops += 1;
        defer self.loops -= 1;
        var i: u16 = 0;
        while (i < self.count) {
            const w = &self.waiters[i];
            if (!w.active or w.kind != kind) {
                i += 1;
                continue;
            }

            const wkey = w.key();
            const matches = wkey.len == notify_key.len and std.mem.eql(u8, wkey, notify_key);
            if (matches) {
                if (self.refused(w, ctx) or resolver(w, ctx)) {
                    self.swapRemove(i);
                    continue; // don't increment — slot was swapped
                }
            }
            i += 1;
        }
    }

    /// Wake ALL waiters of a given kind (no key filter).
    /// Used for action_await where any pending task should wake the first waiter.
    pub fn notifyAny(self: *WaiterPool, kind: WaiterKind, resolver: ResolverFn, ctx: *anyopaque) void {
        if (self.of_kind[@backingInt(kind)] == 0) return;
        self.loops += 1;
        defer self.loops -= 1;
        var i: u16 = 0;
        while (i < self.count) {
            const w = &self.waiters[i];
            if (!w.active or w.kind != kind) {
                i += 1;
                continue;
            }
            if (self.refused(w, ctx) or resolver(w, ctx)) {
                self.swapRemove(i);
                continue;
            }
            i += 1;
        }
    }

    // ── Timeout Expiry ──────────────────────────────────────────────────

    /// Callback for sending a timeout/empty response to an expired waiter.
    pub const TimeoutFn = *const fn (waiter: *const Waiter, ctx: *anyopaque) void;

    /// Expire all waiters whose deadline has passed.
    ///
    /// The `on_timeout` callback sends the appropriate "no data" response
    /// for the waiter's kind (not_found for KV, empty list for stream, etc.)
    pub fn expireTimeouts(self: *WaiterPool, on_timeout: TimeoutFn, ctx: *anyopaque) void {
        self.loops += 1;
        defer self.loops -= 1;
        const now_ms = @import("stdx").time.monotonicMs();
        var i: u16 = 0;
        while (i < self.count) {
            const w = &self.waiters[i];
            if (!w.active) {
                i += 1;
                continue;
            }
            if (now_ms >= w.expires_at_ms) {
                if (!self.refused(w, ctx)) on_timeout(w, ctx);
                self.swapRemove(i);
                continue;
            }
            i += 1;
        }
    }

    /// Expire every waiter, due or not: the shard is stopping.
    pub fn expireAll(self: *WaiterPool, on_timeout: TimeoutFn, ctx: *anyopaque) void {
        self.loops += 1;
        defer self.loops -= 1;
        var i: u16 = 0;
        while (i < self.count) {
            const w = &self.waiters[i];
            if (!w.active) {
                i += 1;
                continue;
            }
            if (!self.refused(w, ctx)) on_timeout(w, ctx);
            self.swapRemove(i);
        }
    }

    /// Hand every waiter of the given kinds to `on_removed` and remove it,
    /// due or not.
    pub fn expireKinds(self: *WaiterPool, kinds: []const WaiterKind, on_removed: TimeoutFn, ctx: *anyopaque) void {
        var i: u16 = 0;
        while (i < self.count) {
            const w = &self.waiters[i];
            if (w.active and std.mem.indexOfScalar(WaiterKind, kinds, w.kind) != null) {
                on_removed(w, ctx);
                self.swapRemove(i);
                continue;
            }
            i += 1;
        }
    }

    // ── Connection Cleanup ──────────────────────────────────────────────

    /// Remove the waiters of one closed connection, named by the shard that
    /// owns its socket, its fd and its generation: a waiter registered for
    /// another shard's client can hold the same fd number. Each is handed to
    /// `on_removed` first, when given.
    pub fn removeByConnection(self: *WaiterPool, owner_shard: u16, fd: i32, conn_id: u32, on_removed: ?TimeoutFn, ctx: *anyopaque) void {
        var i: u16 = 0;
        while (i < self.count) {
            const w = &self.waiters[i];
            if (w.reply_to.isSocket(owner_shard, fd, conn_id)) {
                if (on_removed) |f| f(w, ctx);
                self.swapRemove(i);
                continue;
            }
            i += 1;
        }
    }

    /// The kinds a wake gives something to: a message, a record, a task.
    /// The others only read.
    pub const TAKES = [_]WaiterKind{ .queue_dequeue, .stream_group_read, .action_await };

    /// End one connection's waits that would take something, each handed to
    /// `on_ended` first; its other waits stay.
    pub fn endTakes(self: *WaiterPool, owner_shard: u16, fd: i32, conn_id: u32, on_ended: TimeoutFn, ctx: *anyopaque) void {
        for (TAKES) |k| {
            if (self.of_kind[@backingInt(k)] > 0) break;
        } else return;
        var i: u16 = 0;
        while (i < self.count) {
            const w = &self.waiters[i];
            if (std.mem.indexOfScalar(WaiterKind, &TAKES, w.kind) != null and w.reply_to.isSocket(owner_shard, fd, conn_id)) {
                on_ended(w, ctx);
                self.swapRemove(i);
                continue;
            }
            i += 1;
        }
    }

    // ── Query ───────────────────────────────────────────────────────────

    /// Waiters for one connection, named as in `removeByConnection`.
    pub fn countFor(self: *const WaiterPool, owner_shard: u16, fd: i32, conn_id: u32) u16 {
        var n: u16 = 0;
        for (self.waiters[0..self.count]) |w| {
            if (w.reply_to.isSocket(owner_shard, fd, conn_id)) n += 1;
        }
        return n;
    }

    /// Count active waiters of a specific kind.
    pub fn countByKind(self: *const WaiterPool, kind: WaiterKind) u16 {
        var n: u16 = 0;
        for (self.waiters[0..self.count]) |w| {
            if (w.active and w.kind == kind) n += 1;
        }
        return n;
    }

    /// Total active waiters.
    pub fn totalActive(self: *const WaiterPool) u16 {
        return self.count;
    }

    // ── Internal ────────────────────────────────────────────────────────

    fn swapRemove(self: *WaiterPool, index: u16) void {
        if (self.count == 0) return;
        const gone = &self.waiters[index];
        if (gone.key_heap) |k| self.allocator.free(k);
        if (self.isForwarded(gone.reply_to)) self.forwarded -= 1;
        self.of_kind[@backingInt(gone.kind)] -= 1;
        if (index < self.count - 1) {
            self.waiters[index] = self.waiters[self.count - 1];
        }
        self.count -= 1;
    }
};

// ═══════════════════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════════════════

test "WaiterPool: register and count" {
    var pool = try WaiterPool.init(std.testing.allocator);
    defer pool.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 0), pool.totalActive());

    const ok = pool.register(.{
        .kind = .kv_get,
        .reply_to = ReplyTo.socketOf(0, 10, 1, .nobody),
        .request_id = 1,
        .op = 0,
        .ns = .default,
        .key = "mykey",
        .timeout_ms = 5000,
    });
    try std.testing.expect(ok);
    try std.testing.expectEqual(@as(u16, 1), pool.totalActive());
    try std.testing.expectEqual(@as(u16, 1), pool.countByKind(.kv_get));
    try std.testing.expectEqual(@as(u16, 0), pool.countByKind(.stream_read));
}

test "WaiterPool: register rejects empty key" {
    var pool = try WaiterPool.init(std.testing.allocator);
    defer pool.deinit(std.testing.allocator);
    const ok = pool.register(.{
        .kind = .kv_get,
        .reply_to = ReplyTo.socketOf(0, 10, 1, .nobody),
        .request_id = 1,
        .op = 0,
        .ns = .default,
        .key = "",
        .timeout_ms = 5000,
    });
    try std.testing.expect(!ok);
    try std.testing.expectEqual(@as(u16, 0), pool.totalActive());
}

test "WaiterPool: a closed connection removes its own waiters, not another shard's or an older one's on the same fd" {
    var pool = try WaiterPool.init(std.testing.allocator);
    defer pool.deinit(std.testing.allocator);
    _ = pool.register(.{ .kind = .kv_get, .reply_to = ReplyTo.socketOf(0, 10, 1, .nobody), .request_id = 1, .op = 0, .ns = .default, .key = "a", .timeout_ms = 1_000 });
    _ = pool.register(.{ .kind = .stream_read, .reply_to = ReplyTo.socketOf(0, 10, 1, .nobody), .request_id = 2, .op = 0, .ns = .default, .key = "b", .timeout_ms = 1_000 });
    _ = pool.register(.{ .kind = .kv_get, .reply_to = ReplyTo.socketOf(0, 20, 2, .nobody), .request_id = 3, .op = 0, .ns = .default, .key = "c", .timeout_ms = 1_000 });
    // Forwarded here for a client of shard 3 whose socket is also fd 10.
    _ = pool.register(.{ .kind = .kv_get, .reply_to = ReplyTo.socketOf(3, 10, 1, .nobody), .request_id = 4, .op = 0, .ns = .default, .key = "d", .timeout_ms = 1_000 });
    // An earlier connection on shard 0 that also held fd 10.
    _ = pool.register(.{ .kind = .kv_get, .reply_to = ReplyTo.socketOf(0, 10, 9, .nobody), .request_id = 5, .op = 0, .ns = .default, .key = "e", .timeout_ms = 1_000 });
    try std.testing.expectEqual(@as(u16, 5), pool.totalActive());

    pool.removeByConnection(0, 10, 1, null, @ptrCast(&pool));
    try std.testing.expectEqual(@as(u16, 3), pool.totalActive());
    try std.testing.expectEqual(@as(u16, 3), pool.countByKind(.kv_get));
}

test "WaiterPool: a waiter's deadline is its wait from now, on the monotonic clock" {
    var pool = try WaiterPool.init(std.testing.allocator);
    defer pool.deinit(std.testing.allocator);
    const before = @import("stdx").time.monotonicMs();
    _ = pool.register(.{ .kind = .kv_get, .reply_to = ReplyTo.socketOf(0, 1, 1, .nobody), .request_id = 1, .op = 0, .ns = .default, .key = "a", .timeout_ms = 2_000 });
    const after = @import("stdx").time.monotonicMs();
    try std.testing.expect(pool.waiters[0].expires_at_ms >= before + 2_000 and pool.waiters[0].expires_at_ms <= after + 2_000);
}

test "WaiterPool: notify wakes matching waiters" {
    var pool = try WaiterPool.init(std.testing.allocator);
    defer pool.deinit(std.testing.allocator);
    _ = pool.register(.{ .kind = .kv_get, .reply_to = ReplyTo.socketOf(0, 10, 1, .nobody), .request_id = 1, .op = 0, .ns = .default, .key = "mykey", .min_version = 0, .timeout_ms = 1_000 });
    _ = pool.register(.{ .kind = .kv_get, .reply_to = ReplyTo.socketOf(0, 20, 2, .nobody), .request_id = 2, .op = 0, .ns = .default, .key = "other", .min_version = 0, .timeout_ms = 1_000 });
    _ = pool.register(.{ .kind = .stream_read, .reply_to = ReplyTo.socketOf(0, 30, 3, .nobody), .request_id = 3, .op = 0, .ns = .default, .key = "mykey", .min_version = 0, .timeout_ms = 1_000 });

    // Resolver that always satisfies
    const always_resolve = struct {
        fn resolve(_: *Waiter, _: *anyopaque) bool {
            return true;
        }
    }.resolve;

    var dummy: u8 = 0;
    pool.notify(.kv_get, "mykey", always_resolve, @ptrCast(&dummy));

    // Only kv_get + "mykey" was removed
    try std.testing.expectEqual(@as(u16, 2), pool.totalActive());
    try std.testing.expectEqual(@as(u16, 1), pool.countByKind(.kv_get)); // "other" remains
    try std.testing.expectEqual(@as(u16, 1), pool.countByKind(.stream_read)); // different kind
}

test "WaiterPool: notify respects resolver returning false" {
    var pool = try WaiterPool.init(std.testing.allocator);
    defer pool.deinit(std.testing.allocator);
    _ = pool.register(.{ .kind = .kv_get, .reply_to = ReplyTo.socketOf(0, 10, 1, .nobody), .request_id = 1, .op = 0, .ns = .default, .key = "mykey", .min_version = 5, .timeout_ms = 1_000 });

    // Resolver that never satisfies (version too low)
    const never_resolve = struct {
        fn resolve(_: *Waiter, _: *anyopaque) bool {
            return false;
        }
    }.resolve;

    var dummy: u8 = 0;
    pool.notify(.kv_get, "mykey", never_resolve, @ptrCast(&dummy));
    try std.testing.expectEqual(@as(u16, 1), pool.totalActive()); // still waiting
}

test "WaiterPool: this shard's clients and other shards' each have their part of the pool, and a change nobody waits on is not looked for" {
    var pool = try WaiterPool.init(std.testing.allocator);
    defer pool.deinit(std.testing.allocator);
    pool.owner = 2;
    for (0..LOCAL_WAITERS) |i| try std.testing.expect(pool.register(.{ .kind = .kv_get, .reply_to = ReplyTo.socketOf(2, @intCast(i), 1, .nobody), .request_id = i, .op = 0, .ns = .default, .key = "k", .timeout_ms = 1_000 }));
    try std.testing.expect(!pool.register(.{ .kind = .kv_get, .reply_to = ReplyTo.socketOf(2, 9999, 1, .nobody), .request_id = 0, .op = 0, .ns = .default, .key = "k", .timeout_ms = 1_000 }));
    // Other shards' reads still have theirs.
    for (0..MAX_WAITERS - LOCAL_WAITERS) |i| try std.testing.expect(pool.register(.{ .kind = .stream_read, .reply_to = ReplyTo.socketOf(0, @intCast(i), 1, .nobody), .request_id = i, .op = 0, .ns = .default, .key = "s", .timeout_ms = 1_000 }));
    try std.testing.expect(!pool.register(.{ .kind = .stream_read, .reply_to = ReplyTo.socketOf(1, 1, 1, .nobody), .request_id = 0, .op = 0, .ns = .default, .key = "s", .timeout_ms = 1_000 }));
    // One gone, one comes back in its place.
    pool.removeByConnection(0, 0, 1, null, @ptrCast(&pool));
    try std.testing.expect(pool.register(.{ .kind = .stream_read, .reply_to = ReplyTo.socketOf(1, 1, 1, .nobody), .request_id = 0, .op = 0, .ns = .default, .key = "s", .timeout_ms = 1_000 }));
    try std.testing.expectEqual(@as(u16, 0), pool.of_kind[@backingInt(WaiterKind.queue_dequeue)]);
    try std.testing.expectEqual(LOCAL_WAITERS, pool.of_kind[@backingInt(WaiterKind.kv_get)]);
    try std.testing.expectEqual(MAX_WAITERS - LOCAL_WAITERS, pool.of_kind[@backingInt(WaiterKind.stream_read)]);
    const Never = struct {
        fn resolve(_: *Waiter, _: *anyopaque) bool {
            unreachable;
        }
    };
    pool.notify(.queue_dequeue, "k", Never.resolve, @ptrCast(&pool));
}

test "WaiterPool: the split holds whichever side comes first, counts other nodes' reads as forwarded, and a shard of one does not split" {
    var pool = try WaiterPool.init(std.testing.allocator);
    defer pool.deinit(std.testing.allocator);
    pool.owner = 0;
    // Forwarded first, from another shard and another node.
    try std.testing.expect(pool.register(.{ .kind = .kv_get, .reply_to = ReplyTo.socketOf(1, 1, 1, .nobody), .request_id = 1, .op = 0, .ns = .default, .key = "k", .timeout_ms = 1_000 }));
    try std.testing.expect(pool.register(.{ .kind = .kv_get, .reply_to = .{ .remote = .{ .node = 7, .forward_id = 1, .asker = .nobody } }, .request_id = 2, .op = 0, .ns = .default, .key = "k", .timeout_ms = 1_000 }));
    try std.testing.expectEqual(@as(u16, 2), pool.forwarded);
    for (0..LOCAL_WAITERS) |i| try std.testing.expect(pool.register(.{ .kind = .kv_get, .reply_to = ReplyTo.socketOf(0, @intCast(i), 1, .nobody), .request_id = i, .op = 0, .ns = .default, .key = "k", .timeout_ms = 1_000 }));
    try std.testing.expect(!pool.register(.{ .kind = .kv_get, .reply_to = ReplyTo.socketOf(0, 9999, 1, .nobody), .request_id = 0, .op = 0, .ns = .default, .key = "k", .timeout_ms = 1_000 }));

    // Other shards' part holds with no local waiters at all.
    var remote = try WaiterPool.init(std.testing.allocator);
    defer remote.deinit(std.testing.allocator);
    for (0..MAX_WAITERS - LOCAL_WAITERS) |i| try std.testing.expect(remote.register(.{ .kind = .kv_get, .reply_to = ReplyTo.socketOf(1, @intCast(i), 1, .nobody), .request_id = i, .op = 0, .ns = .default, .key = "k", .timeout_ms = 1_000 }));
    try std.testing.expect(!remote.register(.{ .kind = .kv_get, .reply_to = ReplyTo.socketOf(1, 9999, 1, .nobody), .request_id = 0, .op = 0, .ns = .default, .key = "k", .timeout_ms = 1_000 }));

    var one = try WaiterPool.init(std.testing.allocator);
    defer one.deinit(std.testing.allocator);
    one.split = false;
    for (0..MAX_WAITERS) |i| try std.testing.expect(one.register(.{ .kind = .kv_get, .reply_to = ReplyTo.socketOf(0, @intCast(i), 1, .nobody), .request_id = i, .op = 0, .ns = .default, .key = "k", .timeout_ms = 1_000 }));
    try std.testing.expect(!one.register(.{ .kind = .kv_get, .reply_to = ReplyTo.socketOf(0, 9999, 1, .nobody), .request_id = 0, .op = 0, .ns = .default, .key = "k", .timeout_ms = 1_000 }));
}

test "WaiterPool: a key past the inline buffer, up to a qualified key's length, waits and is freed" {
    var pool = try WaiterPool.init(std.testing.allocator);
    defer pool.deinit(std.testing.allocator);
    var long: [MAX_WAITER_KEY]u8 = undefined;
    @memset(&long, 'k');
    try std.testing.expect(pool.register(.{ .kind = .kv_get, .reply_to = ReplyTo.socketOf(0, 10, 1, .nobody), .request_id = 1, .op = 0, .ns = .default, .key = long[0..300], .timeout_ms = 1_000 }));
    try std.testing.expect(pool.register(.{ .kind = .kv_get, .reply_to = ReplyTo.socketOf(0, 10, 1, .nobody), .request_id = 2, .op = 0, .ns = .default, .key = &long, .timeout_ms = 1_000 }));
    try std.testing.expectEqualSlices(u8, long[0..300], pool.waiters[0].key());
    try std.testing.expect(!pool.register(.{ .kind = .kv_get, .reply_to = ReplyTo.socketOf(0, 10, 1, .nobody), .request_id = 3, .op = 0, .ns = .default, .key = &(long ++ [_]u8{'k'}), .timeout_ms = 1_000 }));
    // Removing one frees its copy; the other is freed by deinit.
    pool.swapRemove(0);
    try std.testing.expectEqual(@as(u16, 1), pool.count);
    try std.testing.expectEqual(@as(usize, MAX_WAITER_KEY), pool.waiters[0].key().len);
}

test "WaiterPool: expireKinds takes every waiter of the kinds named, including one swapped into a taken slot" {
    var pool = try WaiterPool.init(std.testing.allocator);
    defer pool.deinit(std.testing.allocator);
    const r = ReplyTo.socketOf(0, 10, 1, .nobody);
    // The last slot is a match, so removing slot 0 swaps a match into it.
    _ = pool.register(.{ .kind = .queue_dequeue, .reply_to = r, .request_id = 1, .op = 0, .ns = .default, .key = "a", .timeout_ms = 1_000 });
    _ = pool.register(.{ .kind = .kv_get, .reply_to = r, .request_id = 2, .op = 0, .ns = .default, .key = "b", .timeout_ms = 1_000 });
    _ = pool.register(.{ .kind = .stream_read, .reply_to = r, .request_id = 3, .op = 0, .ns = .default, .key = "c", .timeout_ms = 1_000 });
    _ = pool.register(.{ .kind = .action_await, .reply_to = r, .request_id = 4, .op = 0, .ns = .default, .key = "d", .timeout_ms = 1_000 });

    const Seen = struct {
        var ids: [4]u64 = undefined;
        var n: usize = 0;
        fn f(w: *const Waiter, _: *anyopaque) void {
            ids[n] = w.request_id;
            n += 1;
        }
    };
    Seen.n = 0;
    var ctx: u8 = 0;
    pool.expireKinds(&.{ .queue_dequeue, .action_await }, Seen.f, @ptrCast(&ctx));

    try std.testing.expectEqual(@as(usize, 2), Seen.n);
    try std.testing.expectEqualSlices(u64, &.{ 1, 4 }, Seen.ids[0..2]);
    try std.testing.expectEqual(@as(u16, 2), pool.totalActive());
    try std.testing.expectEqual(@as(u16, 0), pool.countByKind(.queue_dequeue));
    try std.testing.expectEqual(@as(u16, 0), pool.countByKind(.action_await));
    try std.testing.expectEqual(@as(u16, 1), pool.countByKind(.kv_get));
    try std.testing.expectEqual(@as(u16, 1), pool.countByKind(.stream_read));
}
