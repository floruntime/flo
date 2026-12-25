//! Connection — per-client connection struct with protocol detection
//!
//! Each accepted TCP connection is wrapped in a Connection. The Acceptor
//! peeks the first bytes to detect the protocol, then hands off the fd
//! to the correct shard.
//!
//! ## Protocol Detection
//!
//! | First Bytes    | Protocol   |
//! |---------------|------------|
//! | `FLO\0`       | Binary     |
//! | HTTP method   | HTTP       |
//!
//! Anything else is read as binary, whose parser refuses it: once a
//! request header's worth has arrived, the client gets an invalid-request
//! answer and the connection is closed.
//!
//! ## Write Coalescing
//!
//! Multiple responses are accumulated in the write buffer and flushed
//! together when the fd becomes writable (reactor callback). This
//! reduces syscall overhead on high-throughput connections.

const std = @import("std");
const monotonicMs = @import("stdx").time.monotonicMs;
const ReplyTo = @import("reply_to.zig").ReplyTo;
const Asker = @import("../access/asker.zig").Asker;
const Ticket = @import("reply_pool.zig").ReplyPool.Ticket;
const proto = @import("../protocol/proto.zig");
const Bucket = @import("refusal_bucket.zig").Bucket;

// ═══════════════════════════════════════════════════════════════════════════════
// Ring Buffer
// ═══════════════════════════════════════════════════════════════════════════════

/// Power-of-2 ring buffer for I/O. Supports zero-copy reads up to
/// contiguous tail length, wrapping writes, and compact.
pub const RingBuffer = struct {
    buf: []u8,
    read_pos: usize,
    write_pos: usize,
    allocator: std.mem.Allocator,

    pub const DEFAULT_CAPACITY: usize = 64 * 1024; // 64 KB

    pub fn init(allocator: std.mem.Allocator) !RingBuffer {
        return initWithCapacity(allocator, DEFAULT_CAPACITY);
    }

    pub fn initWithCapacity(allocator: std.mem.Allocator, requested: usize) !RingBuffer {
        // Round up to power of 2
        const cap = std.math.ceilPowerOfTwo(usize, requested) catch requested;
        const buf = try allocator.alloc(u8, cap);
        return .{
            .buf = buf,
            .read_pos = 0,
            .write_pos = 0,
            .allocator = allocator,
        };
    }

    /// Wiped, as every buffer this frees is: a client's key comes through.
    pub fn deinit(self: *RingBuffer) void {
        std.crypto.secureZero(u8, self.buf);
        self.allocator.free(self.buf);
    }

    /// Bytes available for reading.
    pub fn readable(self: *const RingBuffer) usize {
        return self.write_pos - self.read_pos;
    }

    /// Free space for writing.
    pub fn writable(self: *const RingBuffer) usize {
        return self.buf.len - self.readable();
    }

    /// Peek at readable data (may wrap — returns first contiguous chunk).
    pub fn peek(self: *const RingBuffer) []const u8 {
        if (self.readable() == 0) return &[_]u8{};
        const mask = self.buf.len - 1;
        const start = self.read_pos & mask;
        const end_linear = self.buf.len; // end of physical buffer
        const avail = @min(self.readable(), end_linear - start);
        return self.buf[start .. start + avail];
    }

    /// Consume `n` bytes from the read side.
    pub fn consume(self: *RingBuffer, n: usize) void {
        const actual = @min(n, self.readable());
        self.read_pos += actual;
    }

    /// `consume`, leaving none of the bytes behind.
    pub fn consumeWiped(self: *RingBuffer, n: usize) void {
        const actual = @min(n, self.readable());
        const start = self.read_pos & (self.buf.len - 1);
        const first_len = @min(actual, self.buf.len - start);
        std.crypto.secureZero(u8, self.buf[start..][0..first_len]);
        std.crypto.secureZero(u8, self.buf[0 .. actual - first_len]);
        self.read_pos += actual;
    }

    /// Write data into the buffer. Returns number of bytes written.
    pub fn write(self: *RingBuffer, data: []const u8) usize {
        const space = self.writable();
        const to_write = @min(data.len, space);
        if (to_write == 0) return 0;

        const mask = self.buf.len - 1;
        const start = self.write_pos & mask;

        // First chunk: start → end of physical buf
        const first_len = @min(to_write, self.buf.len - start);
        @memcpy(self.buf[start .. start + first_len], data[0..first_len]);

        // Second chunk: wrap around
        if (to_write > first_len) {
            const second_len = to_write - first_len;
            @memcpy(self.buf[0..second_len], data[first_len .. first_len + second_len]);
        }

        self.write_pos += to_write;
        return to_write;
    }

    /// Copy up to `out.len` bytes from the front without consuming them.
    pub fn copyOut(self: *const RingBuffer, out: []u8) usize {
        const to_copy = @min(out.len, self.readable());
        if (to_copy == 0) return 0;
        const mask = self.buf.len - 1;
        const start = self.read_pos & mask;
        const first_len = @min(to_copy, self.buf.len - start);
        @memcpy(out[0..first_len], self.buf[start .. start + first_len]);
        if (to_copy > first_len) @memcpy(out[first_len..to_copy], self.buf[0 .. to_copy - first_len]);
        return to_copy;
    }

    /// Read up to `out.len` bytes, consuming them.
    pub fn read(self: *RingBuffer, out: []u8) usize {
        const avail = self.readable();
        const to_read = @min(out.len, avail);
        if (to_read == 0) return 0;

        const mask = self.buf.len - 1;
        const start = self.read_pos & mask;

        const first_len = @min(to_read, self.buf.len - start);
        @memcpy(out[0..first_len], self.buf[start .. start + first_len]);

        if (to_read > first_len) {
            const second_len = to_read - first_len;
            @memcpy(out[first_len .. first_len + second_len], self.buf[0..second_len]);
        }

        self.read_pos += to_read;
        return to_read;
    }

    /// Reallocate to `new_cap` (a power of two, at least what is held),
    /// keeping the held bytes in order.
    pub fn resize(self: *RingBuffer, new_cap: usize) !void {
        std.debug.assert(new_cap >= self.readable() and new_cap & (new_cap - 1) == 0);
        const fresh = try self.allocator.alloc(u8, new_cap);
        const held = self.read(fresh[0..self.readable()]);
        std.crypto.secureZero(u8, self.buf);
        self.allocator.free(self.buf);
        self.buf = fresh;
        self.read_pos = 0;
        self.write_pos = held;
    }

    /// Free bytes in one run at the write end.
    pub fn contiguousWritable(self: *const RingBuffer) usize {
        return @min(self.writable(), self.buf.len - (self.write_pos & (self.buf.len - 1)));
    }

    /// Moves the held bytes to the front, in place, so the free space is
    /// one run after them.
    pub fn linearize(self: *RingBuffer) void {
        const held = self.readable();
        std.mem.rotate(u8, self.buf, self.read_pos & (self.buf.len - 1));
        self.read_pos = 0;
        self.write_pos = held;
    }
};

// ═══════════════════════════════════════════════════════════════════════════════
// Protocol Detection
// ═══════════════════════════════════════════════════════════════════════════════

/// Detected wire protocol.
pub const Protocol = enum(u8) {
    /// Flo native binary protocol (magic `FLO\0`).
    binary = 0,
    /// Plain HTTP (REST API / dashboard).
    http = 2,
    /// Not yet determined (need more bytes).
    unknown = 0xFF,
};

/// Flo protocol magic: `FLO\0` = 0x004F4C46 little-endian.
const FLO_MAGIC = [4]u8{ 0x46, 0x4C, 0x4F, 0x00 };

/// Detect protocol from peeked bytes (typically first 4+ bytes).
///
/// The Acceptor uses `recv(fd, buf, MSG_PEEK)` to get these bytes
/// without consuming them from the socket buffer.
pub fn detectProtocol(peek_data: []const u8) Protocol {
    if (peek_data.len == 0) return .unknown;

    // Flo binary: first 4 bytes are magic
    if (peek_data.len >= 4 and std.mem.eql(u8, peek_data[0..4], &FLO_MAGIC)) return .binary;

    // HTTP methods: GET, POST, PUT, DELETE, OPTIONS, HEAD, PATCH
    if (peek_data.len >= 4) {
        if (std.mem.eql(u8, peek_data[0..4], "GET ")) {
            return .http;
        }
        if (std.mem.eql(u8, peek_data[0..4], "POST") or
            std.mem.eql(u8, peek_data[0..4], "PUT ") or
            std.mem.eql(u8, peek_data[0..4], "DELE") or
            std.mem.eql(u8, peek_data[0..4], "OPTI") or
            std.mem.eql(u8, peek_data[0..4], "HEAD") or
            std.mem.eql(u8, peek_data[0..4], "PATC"))
        {
            return .http;
        }
    }

    // Not enough data or unrecognized
    if (peek_data.len < 4) return .unknown;

    // Default: assume binary (could be a partial FLO header)
    return .binary;
}

// ═══════════════════════════════════════════════════════════════════════════════
// Connection State
// ═══════════════════════════════════════════════════════════════════════════════

/// Connection lifecycle state.
pub const State = enum(u8) {
    /// Normal operation — reading requests, sending responses.
    active = 0,
    /// Graceful shutdown — finish pending writes, reject new requests.
    draining = 1,
    /// Pending close — will be cleaned up on next reactor tick.
    closing = 2,
};

// ═══════════════════════════════════════════════════════════════════════════════
// Connection
// ═══════════════════════════════════════════════════════════════════════════════

pub const Connection = struct {
    /// File descriptor (or -1 if not yet assigned).
    fd: i32,

    /// Detected wire protocol.
    protocol: Protocol,

    /// Lifecycle state.
    state: State,

    /// Inbound data buffer.
    read_buf: RingBuffer,

    /// Outbound data buffer (write coalescing).
    write_buf: RingBuffer,

    /// Authenticated user ID.
    user_id: ?[]const u8,

    /// Total requests processed on this connection.
    requests_total: u64,

    /// Requests forwarded to other shards (for migration heuristics).
    forward_count: u64,

    /// Connection creation timestamp (nanos).
    connected_at: i64,

    /// Last activity timestamp (nanos).
    last_active: i64,

    /// Whether the write side has been armed in the reactor.
    write_armed: bool,

    /// Unique connection ID within the shard.
    id: u32,

    /// ID of the shard that owns this connection (accepted it and owns its
    /// fd, buffers, and reactor registration). Answers read it through
    /// `replyTo`, which a proxy overrides.
    owner_shard: u16,

    /// Set on a proxy (no socket of its own) to the address of the request
    /// it is running; see `replyTo`.
    proxy_for: ?ReplyTo = null,

    /// Set by handlers that intentionally defer the response (e.g. blocking GET).
    /// The dispatcher checks this before treating no answer as a handler bug.
    response_deferred: bool,

    /// `queueWrite` refused an answer: a client connection is closed at its
    /// next flush.
    write_overflow: bool = false,
    /// What `reserveWrite` handed out and `commitWrite` hasn't taken back.
    reserved: ?usize = null,
    /// Bytes ever queued to send, flushed or not, and of them those queued
    /// as deferred answers: whether a request answered itself while it ran,
    /// though a deferred answer's flush may have sent that answer already.
    bytes_queued: u64 = 0,
    deferred_queued: u64 = 0,

    /// Set when the connection must close; the shard closes it once the
    /// tick's events are handled, never while code up the stack still holds
    /// it.
    closing: bool = false,
    /// Who asked for the request being run for this client, set and put back
    /// around it: never read off `claimed`, as a request held meanwhile may
    /// have come before the key did. A proxy's is in `proxy_for`; `askedBy`
    /// reads the right one.
    asking: Asker = .nobody,
    /// The key this client sent, as its id and its secret's hash, whether
    /// or not it was good: each request is judged by it anew, so one sent
    /// while the node couldn't judge it yet needs no second send.
    claimed: ?@import("../access/key_text.zig").Known = null,
    /// Accepted on the node's admin socket.
    admin: bool = false,
    /// The IPv4 address (network order) this connection holds a slot under
    /// in the acceptor's per-address counts, given back when it closes; 0
    /// when it holds none.
    peer: u32 = 0,
    /// `clientAddress`, where `peer` holds none.
    address: u32 = 0,
    address_asked: bool = false,

    /// The client's requests are not read or run while its unsent answers
    /// pile up; resumed once they drain, or once it has read nothing for a
    /// while (see `Shard.STALL_MS`).
    reads_paused: bool = false,
    /// When the paused client last read anything, on the monotonic clock.
    paused_progress_ms: u64 = 0,
    /// Pacing is off until the unsent answers drain: a client that stopped
    /// reading while paused may be sending its whole pipeline before it
    /// reads, and pausing it again would leave both sides waiting.
    pacing_off: bool = false,
    /// A client's connection, whose refusals are paced (`noteRefusal`). Never
    /// the node's admin socket, nor what answers another shard's or node's
    /// requests: no client is behind its reads.
    counts_refusals: bool = false,
    /// This client has shown a key that is good, whatever its grants.
    showed_good_key: bool = false,
    /// Since when it has had to show one; null once it has, and where none is
    /// asked for (`Shard.closeIfKeyOverdue`).
    key_wait_since_ms: ?u64 = null,
    /// Refused for its key, and when: nothing more of its runs. It is
    /// answered what it is owed, then its side is half-closed, and what still
    /// comes is dropped until the client closes too (`Shard.refuseClient`).
    refused_at_ms: ?u64 = null,
    half_closed_at_ms: ?u64 = null,
    /// Refused, and the shard's tables were walked once for what it is owed.
    refused_walked: bool = false,
    /// Half-closed, and its socket may hold bytes to drop.
    drop_due: bool = false,
    refusals: Bucket,
    /// Its refusals used up the bucket: nothing more of this connection's is
    /// read or run until `Shard.liftThrottles` clears it. Answers still go
    /// out.
    throttled: bool = false,
    /// When it was first throttled since its last request was taken to run,
    /// on the monotonic clock: what bounds its wait (`Shard.MAX_THROTTLE_MS`)
    /// however often it is throttled again meanwhile.
    throttle_began_ms: ?u64 = null,
    /// The least its next throttle lasts: doubled by each, and back to the
    /// first once the bucket has filled.
    throttle_step_ms: u64 = THROTTLE_MIN_MS,
    /// Answers for want of room queued since the shard last charged them to
    /// its budget (`Shard.chargeShortages`).
    shortages: u32 = 0,
    /// The bytes of the request whose answer is being queued, while it is;
    /// 0 when that isn't known.
    answering_size: u32 = 0,
    /// Refused for want of room while the shard's budget for that was spent:
    /// it waits its turn in `Shard.resting_line`, neither read nor run.
    /// Answers still go out.
    resting: bool = false,
    /// Queued on the shard's resume list; keeps it to one entry.
    resume_queued: bool = false,
    /// Queued as its head's wait is over: that request runs alone, ahead of
    /// all that is queued (`Shard.runResumed`).
    head_alone: bool = false,
    /// The client closed its side: it is answered what it is owed, never
    /// read again, and closed (`Shard.notePeerClosed`). `peer_closed_at_ms`
    /// is when, on the monotonic clock, written once.
    peer_closed: bool = false,
    peer_closed_at_ms: u64 = 0,
    /// Closed because nothing was owed to it; anything found owed after is
    /// a bug the shard counts.
    drained_close: bool = false,
    /// Time counted against the request at the head of the read buffer while
    /// it is incomplete and reads are on, and since when it has counted (null
    /// while it doesn't). `Shard.noteFrameClock` keeps them.
    frame_spent_ms: u64 = 0,
    frame_since_ms: ?u64 = null,
    /// When the client last took some of its unsent answers, or when the
    /// first of them was queued; 0 with nothing unsent.
    write_progress_ms: u64 = 0,
    /// The kernel's unsent and unacknowledged bytes for this socket at the
    /// last deadline walk: a smaller count since means the client took some.
    kernel_queued: u32 = 0,

    /// Requests this client sent that went to another shard and are not yet
    /// answered, and how many of those are reads that may block.
    forwards_in_flight: u16 = 0,
    blocking_in_flight: u16 = 0,
    /// Its blocking reads parked on this shard, at most: raised as each
    /// parks, recounted near the cap (`Shard.blockingOut`).
    local_reads: u16 = 0,
    /// The slots of those blocking reads, first `blocking_in_flight`: on
    /// close, the shards holding them are told to drop them
    /// (`Shard.releaseForwardsFor`).
    blocking_slots: [MAX_BLOCKING_IN_FLIGHT]Ticket = undefined,
    /// Set while the request at the head of the read buffer waits for room
    /// to go to another shard: no more of this client's requests are read
    /// or run until it goes, or has waited `Shard.ASK_WAIT_MS` and is
    /// refused (`Shard.waitForward`, `Shard.resumeWaiting`).
    waiting: ?Waiting = null,
    /// When the head request first waited; kept while it waits again after
    /// losing the room it was resumed for, and counted into its deadline
    /// once sent.
    head_since_ms: ?u64 = null,
    /// Its live entry in the shard's waiting line (`Shard.waiting_fds`); 0
    /// for none.
    wait_seq: u32 = 0,
    /// Counted in the line for its target (`Shard.queued`): it waits for
    /// the target's room, not its own limits.
    in_queue: bool = false,
    /// Resumed with room for its head: that one request goes ahead of the
    /// line (`Shard.holdForward`), when it next can — after a pause for its
    /// unsent answers, too, for it kept its place.
    has_turn: bool = false,
    /// The write its head waited behind has applied: it waits behind no
    /// other. Until the head goes.
    order_met: bool = false,
    /// The write its head waits behind didn't apply in time: the head is
    /// refused, and nothing behind it for that.
    refuse_head: bool = false,
    /// The write such a head last waited behind, by log index, and how far
    /// the shard had applied: what waits for no more than that, or with
    /// nothing applied since, isn't given a wait of its own.
    refused_index: u64 = 0,
    refused_applied: ?u64 = null,
    /// Read interest is off for `waiting`; on again once the head goes or
    /// is refused (`Shard.processRequests`).
    reads_held: bool = false,
    /// Its requests held for room on another shard after running again from
    /// an answer (`Shard.reentries`): while any is held, nothing more of
    /// this connection's is read or run, so nothing overtakes it.
    reentries_held: u16 = 0,
    /// Its requests waiting for their namespace (`NsAsk`): later requests
    /// naming one wait behind it, unread (`WaitReason.namespace_ask`). One
    /// each; every one is in flight, so there are never more than that cap.
    ns_asks: [MAX_FORWARDS_IN_FLIGHT]NsAsk = undefined,
    ns_ask_count: u8 = 0,
    /// The head waited `Shard.ASK_WAIT_MS`: it, and every request buffered
    /// behind it then (these bytes' worth) that would wait, is answered
    /// `overloaded`, unrun, rather than each waiting its turn.
    give_up_bytes: usize = 0,
    /// The shard a refusal on the in-flight limit names, the one holding the
    /// oldest unanswered request: found at the first such refusal after a
    /// give-up (`Shard.refuseWaited`).
    give_up_blame: ?u16 = null,

    pub const Waiting = struct {
        target: u16,
        blocking: bool,
        reason: WaitReason,
        /// For `namespace_ask`: the namespace it names (`nsKey`), and
        /// whether it writes.
        ns: u64 = 0,
        writes: bool = false,
        /// For `earlier_write`: the write's log index.
        index: u64 = 0,
    };

    pub const WaitReason = enum(u3) {
        /// `MAX_FORWARDS_IN_FLIGHT` of this client's requests are unanswered.
        in_flight,
        /// `MAX_BLOCKING_IN_FLIGHT` of its reads are blocked on other shards.
        blocking_reads,
        /// The target's share of this shard's reply capacity is taken.
        reply_capacity,
        /// This shard's share of the target's inbox is unread.
        inbox,
        /// An earlier request of this connection's waits for the namespace
        /// this one names, and one of the two writes; or its requests wait
        /// for `MAX_NS_NAMESPACES` others: it runs after, not before. Its
        /// target is not known until then.
        namespace_ask,
        /// An earlier write of this connection's, to what this one names on
        /// this shard, hasn't applied: run now, it would miss it.
        earlier_write,
    };

    /// The most namespaces one connection's requests wait for at once.
    pub const MAX_NS_NAMESPACES = 4;

    /// A request of this connection's waiting for its namespace: in an ask
    /// to shard 0 or the edge's hold. `slot` and `gen` name that wait (a
    /// gather entry or an edge wait, by address and generation), so two for
    /// one namespace are two entries and neither ends the other.
    pub const NsAsk = struct { ns: u64, request_id: u64, slot: usize, gen: u64, writes: bool };

    /// Two names alike here are one namespace to `nsAsks`: a collision only
    /// orders requests that needn't be.
    pub fn nsKey(name: []const u8) u64 {
        return std.hash.Wyhash.hash(0, if (name.len == 0) "default" else name);
    }

    pub fn nsAsked(self: *const Connection, ns: u64) bool {
        for (self.ns_asks[0..self.ns_ask_count]) |a| if (a.ns == ns) return true;
        return false;
    }

    /// Whether a request naming `ns` runs after one waiting for it: a write
    /// after anything, a read after a write. Reads after reads keep no order.
    pub fn nsAskBlocks(self: *const Connection, ns: u64, writes: bool) bool {
        for (self.ns_asks[0..self.ns_ask_count]) |a| if (a.ns == ns and (writes or a.writes)) return true;
        return false;
    }

    /// How many namespaces its requests wait for.
    pub fn nsNamespaces(self: *const Connection) usize {
        var n: usize = 0;
        for (self.ns_asks[0..self.ns_ask_count], 0..) |a, i| {
            for (self.ns_asks[0..i]) |b| {
                if (b.ns == a.ns) break;
            } else n += 1;
        }
        return n;
    }

    /// Room for one more request waiting for `ns`.
    pub fn nsAskRoom(self: *const Connection, ns: u64) bool {
        return self.ns_ask_count < self.ns_asks.len and (self.nsAsked(ns) or self.nsNamespaces() < MAX_NS_NAMESPACES);
    }

    pub fn nsAskOf(self: *Connection, request_id: u64) ?*NsAsk {
        for (self.ns_asks[0..self.ns_ask_count]) |*a| if (a.request_id == request_id) return a;
        return null;
    }

    pub fn addNsAsk(self: *Connection, a: NsAsk) void {
        std.debug.assert(self.ns_ask_count < self.ns_asks.len);
        self.ns_asks[self.ns_ask_count] = a;
        self.ns_ask_count += 1;
    }

    /// The entry for the wait `slot`/`gen` goes, if there is one.
    pub fn endNsAsk(self: *Connection, slot: usize, gen: u64) void {
        for (self.ns_asks[0..self.ns_ask_count], 0..) |a, i| if (a.slot == slot and a.gen == gen) {
            self.ns_ask_count -= 1;
            self.ns_asks[i] = self.ns_asks[self.ns_ask_count];
            return;
        };
    }

    /// The most of one client's requests that may be unanswered on other
    /// shards at once, and the most of those that may be blocking reads.
    pub const MAX_FORWARDS_IN_FLIGHT: u16 = 64;
    pub const MAX_BLOCKING_IN_FLIGHT: u16 = 8;

    /// Where an answer to the request this connection is running goes: the
    /// client itself, or, on a proxy, whoever the proxied request came from.
    pub fn replyTo(self: *const Connection) ReplyTo {
        return self.proxy_for orelse ReplyTo.socketOf(self.owner_shard, self.fd, self.id, self.asking);
    }

    /// Who asked for the request this connection is running.
    pub fn askedBy(self: *const Connection) Asker {
        return if (self.proxy_for) |to| to.askerOf() else self.asking;
    }

    pub fn init(allocator: std.mem.Allocator, fd: i32, conn_id: u32, owner_shard: u16) !Connection {
        var read_buf = try RingBuffer.init(allocator);
        errdefer read_buf.deinit();
        var write_buf = try RingBuffer.init(allocator);
        errdefer write_buf.deinit();

        const now = @import("stdx").time.milliTimestamp();
        return .{
            .fd = fd,
            .protocol = .unknown,
            .state = .active,
            .read_buf = read_buf,
            .write_buf = write_buf,
            .user_id = null,
            .requests_total = 0,
            .forward_count = 0,
            .connected_at = now,
            .last_active = now,
            .write_armed = false,
            .id = conn_id,
            .owner_shard = owner_shard,
            .response_deferred = false,
            .refusals = .starting(@import("stdx").time.monotonicMs()),
        };
    }

    pub fn deinit(self: *Connection) void {
        if (self.claimed) |*k| std.crypto.secureZero(u8, std.mem.asBytes(k));
        self.read_buf.deinit();
        self.write_buf.deinit();
    }

    /// Whether nothing more this client sends will run: it closed its side,
    /// or was refused.
    pub fn ended(self: *const Connection) bool {
        return self.peer_closed or self.refused_at_ms != null;
    }

    /// The client's IPv4 address, network order, or 0 where the system
    /// doesn't say. Asked of it once.
    pub fn clientAddress(self: *Connection) u32 {
        if (self.peer != 0) return self.peer;
        if (self.address_asked) return self.address;
        self.address_asked = true;
        var addr: std.posix.sockaddr.in = undefined;
        var len: std.posix.socklen_t = @sizeOf(std.posix.sockaddr.in);
        if (self.fd >= 0 and std.c.getpeername(self.fd, @ptrCast(&addr), &len) == 0 and addr.family == std.posix.AF.INET) self.address = addr.addr;
        return self.address;
    }

    /// Whether the client is on this machine; false where the system doesn't say.
    pub fn onLoopback(self: *Connection) bool {
        return std.mem.asBytes(&self.clientAddress())[0] == 127;
    }

    /// Detect protocol from the read buffer contents.
    pub fn detectAndSetProtocol(self: *Connection) void {
        const data = self.read_buf.peek();
        self.protocol = detectProtocol(data);
    }

    pub const THROTTLE_MIN_MS = 10;

    /// A refusal was answered to this client.
    pub fn noteRefusal(self: *Connection) void {
        self.noteRefusals(1);
    }

    /// One refusal that counts as `n`.
    pub fn noteRefusals(self: *Connection, n: u32) void {
        if (!self.counts_refusals) return;
        const now = monotonicMs();
        self.refusals.refill(now);
        if (self.refusals.full()) self.throttle_step_ms = THROTTLE_MIN_MS;
        self.refusals.takeMany(now, n);
    }

    /// Count `frame`, an answer just queued, if it is a refusal a client can
    /// get again at will. Not an unknown namespace: its status is also that
    /// of one this node hasn't heard of yet, so the sites that know which it
    /// is count it. One for want of room isn't the client's doing: it is
    /// charged to the shard's budget instead.
    ///
    /// The bytes may be another shard's, or a peer's: what isn't one whole
    /// frame is sent as it is and not counted.
    fn noteAnswer(self: *Connection, frame: []const u8) void {
        if (!self.counts_refusals) return;
        switch (statusOf(frame) orelse return) {
            // A shard starting all the runs it may isn't the client's doing.
            .limit => if (reasonOf(frame) == .starts_busy) self.noteShortage() else self.noteRefusal(),
            .rate_limited, .bad_request, .unauthorized, .forbidden => self.noteRefusal(),
            // Other clients don't pay for one whose key can't be judged yet.
            .unavailable => if (reasonOf(frame) == .keys_behind) self.noteRefusal() else self.noteShortage(),
            .overloaded, .internal_error => self.noteShortage(),
            else => {},
        }
    }

    /// Charged more the larger its request: it was read, and often parsed,
    /// before the shard found no room for it.
    fn noteShortage(self: *Connection) void {
        self.shortages +|= 1 + self.answering_size / CHARGE_BYTES;
    }

    pub const CHARGE_BYTES = 4096;

    /// The reason in the refusal `frame`, a whole one; null when it is too
    /// short to hold one, or it isn't known here.
    fn reasonOf(frame: []const u8) ?proto.Reason {
        const r = proto.Refusal.decode(frame[@sizeOf(proto.ResponseHeader)..]) catch return null;
        return r.reason;
    }

    /// An answer from another shard, queued here for this client. There the
    /// status says enough: only a node in a cluster answers that a namespace
    /// may not have reached it yet, and it runs one shard.
    pub fn noteShardAnswer(self: *Connection, frame: []const u8) void {
        if (statusOf(frame) == .no_namespace) self.noteRefusal();
    }

    fn statusOf(frame: []const u8) ?proto.StatusCode {
        const size = @sizeOf(proto.ResponseHeader);
        if (frame.len < size) return null;
        const h = std.mem.bytesToValue(proto.ResponseHeader, frame[0..size]);
        if (@as(u64, h.data_len) + size != frame.len) return null;
        return std.enums.fromInt(proto.StatusCode, h.status);
    }

    /// The most a connection holds unsent; a client that lets more pile up
    /// is not reading, and is closed.
    pub const MAX_WRITE_BUFFER: usize = 4 * 1024 * 1024;

    /// Queue response data for write coalescing: all of it or none. The
    /// buffer grows to hold it, up to `MAX_WRITE_BUFFER`; past that nothing is
    /// queued and `write_overflow` is set, because a frame cut short would
    /// desynchronise the client for good. Returns the bytes queued.
    pub fn queueWrite(self: *Connection, data: []const u8) usize {
        std.debug.assert(self.reserved == null);
        if (data.len > self.write_buf.writable()) {
            const need = self.write_buf.readable() + data.len;
            const cap = std.math.ceilPowerOfTwo(usize, need) catch need;
            if (cap > MAX_WRITE_BUFFER) {
                self.write_overflow = true;
                return 0;
            }
            self.write_buf.resize(cap) catch {
                self.write_overflow = true;
                return 0;
            };
        }
        if (self.write_buf.readable() == 0) self.write_progress_ms = monotonicMs();
        const n = self.write_buf.write(data);
        self.bytes_queued += n;
        self.noteAnswer(data);
        return n;
    }

    /// Room for `n` bytes after the unsent ones, to write an answer in place
    /// rather than build it elsewhere and copy it; `commitWrite` then
    /// queues what was written, and nothing else may write in between. The
    /// held bytes move to the front when the free space wraps, and the buffer
    /// grows as `queueWrite`'s does. Null past `MAX_WRITE_BUFFER`, where
    /// `queueWrite` would refuse too: the caller sets `write_overflow`.
    pub fn reserveWrite(self: *Connection, n: usize) ?[]u8 {
        std.debug.assert(self.reserved == null);
        const ring = &self.write_buf;
        if (ring.contiguousWritable() < n) {
            if (ring.writable() >= n) {
                ring.linearize();
            } else {
                const cap = std.math.ceilPowerOfTwo(usize, ring.readable() + n) catch return null;
                if (cap > MAX_WRITE_BUFFER) return null;
                ring.resize(cap) catch return null;
            }
        }
        std.debug.assert(ring.contiguousWritable() >= n);
        self.reserved = n;
        const start = ring.write_pos & (ring.buf.len - 1);
        return ring.buf[start..][0..n];
    }

    /// Queues the first `used` bytes `reserveWrite` gave.
    pub fn commitWrite(self: *Connection, used: usize) void {
        std.debug.assert(used <= self.reserved.?);
        if (self.write_buf.readable() == 0 and used > 0) self.write_progress_ms = monotonicMs();
        self.write_buf.write_pos += used;
        self.bytes_queued += used;
        self.reserved = null;
    }

    /// Once everything is sent, give back a buffer grown for a large answer.
    pub fn shrinkWriteBuffer(self: *Connection) void {
        if (self.write_buf.readable() == 0 and self.write_buf.buf.len > KEEP_CAPACITY) {
            self.write_buf.resize(RingBuffer.DEFAULT_CAPACITY) catch {};
        }
    }

    /// Once every request is taken, give back a buffer grown for a large
    /// one: large requests are rare, unlike large answers.
    pub fn shrinkReadBuffer(self: *Connection) void {
        if (self.read_buf.readable() == 0 and self.read_buf.buf.len > RingBuffer.DEFAULT_CAPACITY) {
            self.read_buf.resize(RingBuffer.DEFAULT_CAPACITY) catch {};
        }
    }

    /// A grown buffer up to this size is kept: a client whose answers are
    /// routinely this large would otherwise reallocate on every flush.
    /// Anything larger is idle memory a few such clients could pin.
    pub const KEEP_CAPACITY: usize = 256 * 1024;

    /// Check if there's pending write data.
    pub fn hasPendingWrites(self: *const Connection) bool {
        return self.write_buf.readable() > 0;
    }

    /// Get pending write data (first contiguous chunk).
    pub fn pendingWriteData(self: *const Connection) []const u8 {
        return self.write_buf.peek();
    }

    /// Consume bytes from the write buffer after successful send.
    pub fn consumeWritten(self: *Connection, n: usize) void {
        self.write_buf.consume(n);
        self.write_progress_ms = if (self.write_buf.readable() == 0) 0 else monotonicMs();
    }

    /// Transition to draining state.
    pub fn drain(self: *Connection) void {
        if (self.state == .active) {
            self.state = .draining;
        }
    }

    /// Transition to closing state.
    pub fn close(self: *Connection) void {
        self.state = .closing;
    }

    /// Record a dispatched request.
    pub fn recordRequest(self: *Connection) void {
        self.requests_total += 1;
        self.last_active = @import("stdx").time.milliTimestamp();
    }

    /// Record a forwarded request.
    pub fn recordForward(self: *Connection) void {
        self.forward_count += 1;
    }
};

// ═══════════════════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════════════════

test "Connection: an answer that a key can't be judged yet counts against its client, another for want of room against the shard" {
    var conn = try Connection.init(std.testing.allocator, -1, 1, 0);
    defer conn.deinit();
    conn.counts_refusals = true;
    var buf: [256]u8 = undefined;
    for ([_]proto.Reason{ .keys_behind, .shard_busy }, 0..) |reason, shortages| {
        const held = conn.refusals;
        var w: [128]u8 = undefined;
        const frame = try proto.Response.refusal(.unavailable, 1, (proto.Refusal{ .reason = reason, .ran = .no, .message = "x" }).encode(&w)).serialize(&buf);
        conn.noteAnswer(frame);
        try std.testing.expectEqual(@as(u32, @intCast(shortages)), conn.shortages);
        try std.testing.expectEqual(reason == .keys_behind, !std.meta.eql(held, conn.refusals));
    }
}

test "Connection: protocol detection — binary (Flo magic)" {
    const data = [_]u8{ 0x46, 0x4C, 0x4F, 0x00, 0x01, 0x02, 0x03 };
    try std.testing.expectEqual(Protocol.binary, detectProtocol(&data));
}

test "Connection: protocol detection — a Redis command is read as binary, which refuses it" {
    const data = "*3\r\n$3\r\nSET\r\n$5\r\nmykey\r\n$5\r\nhello\r\n";
    try std.testing.expectEqual(Protocol.binary, detectProtocol(data));
}

test "Connection: protocol detection — HTTP GET" {
    const data = "GET /api/v1/health HTTP/1.1\r\nHost: localhost\r\n\r\n";
    try std.testing.expectEqual(Protocol.http, detectProtocol(data));
}

test "Connection: protocol detection — HTTP POST" {
    const data = "POST /api/v1/kv HTTP/1.1\r\n";
    try std.testing.expectEqual(Protocol.http, detectProtocol(data));
}

test "Connection: protocol detection — HTTP PUT" {
    const data = "PUT /api/v1/kv/key HTTP/1.1\r\n";
    try std.testing.expectEqual(Protocol.http, detectProtocol(data));
}

test "Connection: protocol detection — HTTP DELETE" {
    const data = "DELETE /api/v1/kv/key HTTP/1.1\r\n";
    try std.testing.expectEqual(Protocol.http, detectProtocol(data));
}

test "Connection: protocol detection — unknown (too few bytes)" {
    const data = [_]u8{ 0x46, 0x4C };
    try std.testing.expectEqual(Protocol.unknown, detectProtocol(&data));
}

test "Connection: protocol detection — empty" {
    try std.testing.expectEqual(Protocol.unknown, detectProtocol(""));
}

test "Connection: RingBuffer basic write/read" {
    var rb = try RingBuffer.initWithCapacity(std.testing.allocator, 16);
    defer rb.deinit();

    try std.testing.expectEqual(@as(usize, 0), rb.readable());
    try std.testing.expectEqual(@as(usize, 16), rb.writable());

    const written = rb.write("hello");
    try std.testing.expectEqual(@as(usize, 5), written);
    try std.testing.expectEqual(@as(usize, 5), rb.readable());

    var out: [16]u8 = undefined;
    const n = rb.read(&out);
    try std.testing.expectEqual(@as(usize, 5), n);
    try std.testing.expectEqualStrings("hello", out[0..5]);
    try std.testing.expectEqual(@as(usize, 0), rb.readable());
}

test "Connection: RingBuffer wrap-around" {
    var rb = try RingBuffer.initWithCapacity(std.testing.allocator, 8);
    defer rb.deinit();

    // Fill 6 bytes, consume 4, write 6 more (wraps)
    _ = rb.write("abcdef");
    rb.consume(4); // consume "abcd", read_pos=4
    _ = rb.write("ghijkl"); // wraps around

    try std.testing.expectEqual(@as(usize, 8), rb.readable());

    var out: [8]u8 = undefined;
    const n = rb.read(&out);
    try std.testing.expectEqual(@as(usize, 8), n);
    try std.testing.expectEqualStrings("efghijkl", out[0..8]);
}

test "Connection: write coalescing" {
    var conn = try Connection.init(std.testing.allocator, 42, 1, 0);
    defer conn.deinit();

    // Queue multiple small writes
    _ = conn.queueWrite("resp1");
    _ = conn.queueWrite("resp2");
    _ = conn.queueWrite("resp3");

    try std.testing.expect(conn.hasPendingWrites());

    // All data coalesced in write buffer
    const pending = conn.pendingWriteData();
    try std.testing.expectEqualStrings("resp1resp2resp3", pending);

    // Simulate partial flush
    conn.consumeWritten(5); // sent "resp1"
    const remaining = conn.pendingWriteData();
    try std.testing.expectEqualStrings("resp2resp3", remaining);
}

test "Connection: state transitions" {
    var conn = try Connection.init(std.testing.allocator, 42, 1, 0);
    defer conn.deinit();

    try std.testing.expectEqual(State.active, conn.state);

    conn.drain();
    try std.testing.expectEqual(State.draining, conn.state);

    conn.close();
    try std.testing.expectEqual(State.closing, conn.state);
}

test "Connection: detect protocol from read buffer" {
    var conn = try Connection.init(std.testing.allocator, 42, 1, 0);
    defer conn.deinit();

    // Write binary magic into read buffer
    _ = conn.read_buf.write(&[_]u8{ 0x46, 0x4C, 0x4F, 0x00 });
    conn.detectAndSetProtocol();
    try std.testing.expectEqual(Protocol.binary, conn.protocol);
}

test "Connection: an answer larger than the buffer is queued whole, in order, and the buffer shrinks back" {
    var conn = try Connection.init(std.testing.allocator, -1, 1, 0);
    defer conn.deinit();
    // Wrap the ring first so growth has to keep a split tail in order.
    const head = @as([(RingBuffer.DEFAULT_CAPACITY - 10)]u8, @splat('h'));
    try std.testing.expectEqual(head.len, conn.queueWrite(&head));
    conn.consumeWritten(head.len - 5);
    const big = try std.testing.allocator.alloc(u8, 200 * 1024);
    defer std.testing.allocator.free(big);
    for (big, 0..) |*b, i| b.* = @truncate(i);
    try std.testing.expectEqual(big.len, conn.queueWrite(big));
    try std.testing.expect(!conn.write_overflow);
    var out = try std.testing.allocator.alloc(u8, 5 + big.len);
    defer std.testing.allocator.free(out);
    try std.testing.expectEqual(out.len, conn.write_buf.read(out));
    try std.testing.expectEqualSlices(u8, "hhhhh", out[0..5]);
    try std.testing.expectEqualSlices(u8, big, out[5..]);
    // Grown to 256 KiB: kept, as the next answer is likely as large.
    conn.shrinkWriteBuffer();
    try std.testing.expectEqual(Connection.KEEP_CAPACITY, conn.write_buf.buf.len);

    // Grown past that: given back once sent, not before.
    const bigger = try std.testing.allocator.alloc(u8, Connection.KEEP_CAPACITY + 1);
    defer std.testing.allocator.free(bigger);
    @memset(bigger, 'b');
    try std.testing.expectEqual(bigger.len, conn.queueWrite(bigger));
    conn.shrinkWriteBuffer();
    try std.testing.expect(conn.write_buf.buf.len > Connection.KEEP_CAPACITY);
    conn.consumeWritten(conn.write_buf.readable());
    conn.shrinkWriteBuffer();
    try std.testing.expectEqual(RingBuffer.DEFAULT_CAPACITY, conn.write_buf.buf.len);
}

test "Connection: past the cap nothing is queued and the connection is marked, never cut short" {
    var conn = try Connection.init(std.testing.allocator, -1, 1, 0);
    defer conn.deinit();
    const huge = try std.testing.allocator.alloc(u8, Connection.MAX_WRITE_BUFFER + 1);
    defer std.testing.allocator.free(huge);
    @memset(huge, 'x');
    try std.testing.expectEqual(@as(usize, 0), conn.queueWrite(huge));
    try std.testing.expect(conn.write_overflow);
    try std.testing.expectEqual(@as(usize, 0), conn.write_buf.readable());
}

/// The unsent bytes, in order, however the ring holds them.
fn unsent(conn: *const Connection, out: []u8) []const u8 {
    return out[0..conn.write_buf.copyOut(out)];
}

test "Connection: reserveWrite writes after what is queued, without allocating when it fits" {
    var conn = try Connection.init(std.testing.allocator, 42, 1, 0);
    defer conn.deinit();
    const before = conn.write_buf.buf;
    _ = conn.queueWrite("head:");
    const out = conn.reserveWrite(8).?;
    @memcpy(out[0..5], "tail!");
    // Only what was written is queued.
    conn.commitWrite(5);
    try std.testing.expect(conn.reserved == null);
    var buf: [32]u8 = undefined;
    try std.testing.expectEqualStrings("head:tail!", unsent(&conn, &buf));
    try std.testing.expectEqual(before.ptr, conn.write_buf.buf.ptr);
    try std.testing.expectEqual(before.len, conn.write_buf.buf.len);
}

test "Connection: reserveWrite moves held bytes to the front, in place, when the free space wraps" {
    var conn = try Connection.init(std.testing.allocator, 42, 1, 0);
    defer conn.deinit();
    const ring = &conn.write_buf;
    const cap = ring.buf.len;
    const before = ring.buf.ptr;
    // Unsent bytes in the middle: the free space is two runs, after them
    // and before them, each smaller than the answer.
    const fill = try std.testing.allocator.alloc(u8, cap - 4000);
    defer std.testing.allocator.free(fill);
    for (fill, 0..) |*b, i| b.* = @truncate(i *% 7);
    _ = conn.queueWrite(fill);
    conn.consumeWritten(1000);
    const held = ring.readable();
    const want = cap - held - 500;
    try std.testing.expect(ring.contiguousWritable() < want);

    const out = conn.reserveWrite(want).?;
    @memset(out, 0xab);
    conn.commitWrite(want);
    try std.testing.expectEqual(before, ring.buf.ptr);
    try std.testing.expectEqual(held + want, ring.readable());
    const all = try std.testing.allocator.alloc(u8, cap);
    defer std.testing.allocator.free(all);
    const got = unsent(&conn, all);
    try std.testing.expectEqualSlices(u8, fill[1000..], got[0..held]);
    for (got[held..]) |b| try std.testing.expectEqual(@as(u8, 0xab), b);
}

test "Connection: reserveWrite grows like queueWrite, and refuses past MAX_WRITE_BUFFER" {
    var conn = try Connection.init(std.testing.allocator, 42, 1, 0);
    defer conn.deinit();
    _ = conn.queueWrite("first");
    const big = RingBuffer.DEFAULT_CAPACITY * 2;
    const out = conn.reserveWrite(big).?;
    @memset(out, 'x');
    conn.commitWrite(big);
    try std.testing.expect(conn.write_buf.buf.len >= 5 + big);
    var head: [6]u8 = undefined;
    try std.testing.expectEqualStrings("firstx", unsent(&conn, &head));

    try std.testing.expect(conn.reserveWrite(Connection.MAX_WRITE_BUFFER) == null);
    try std.testing.expect(conn.reserved == null);
    try std.testing.expectEqual(@as(usize, 5 + big), conn.write_buf.readable());
}

test "Connection: queued and reserved writes, sent in pieces, come out in order (randomized)" {
    const gpa = std.testing.allocator;
    var conn = try Connection.init(gpa, 42, 1, 0);
    defer conn.deinit();
    var model: std.ArrayList(u8) = .empty;
    defer model.deinit(gpa);
    var prng = std.Random.DefaultPrng.init(0x5eed);
    const r = prng.random();
    var next: u8 = 0;
    var src: [70 * 1024]u8 = undefined;
    for (0..200_000) |_| {
        switch (r.uintLessThan(u8, 3)) {
            0, 1 => {
                // Mostly small answers, sometimes one past the ring.
                const n = if (r.uintLessThan(u8, 50) == 0) r.uintLessThan(usize, src.len) else r.uintLessThan(usize, 512);
                for (src[0..n]) |*b| {
                    b.* = next;
                    next +%= 1;
                }
                if (r.boolean()) {
                    try std.testing.expectEqual(n, conn.queueWrite(src[0..n]));
                } else {
                    const out = conn.reserveWrite(n + r.uintLessThan(usize, 64)).?;
                    @memcpy(out[0..n], src[0..n]);
                    conn.commitWrite(n);
                }
                try model.appendSlice(gpa, src[0..n]);
            },
            else => {
                // A send takes part of the first contiguous run.
                const data = conn.pendingWriteData();
                if (data.len == 0) continue;
                const n = 1 + r.uintLessThan(usize, data.len);
                try std.testing.expectEqualSlices(u8, model.items[0..n], data[0..n]);
                conn.consumeWritten(n);
                model.replaceRangeAssumeCapacity(0, n, &.{});
                if (conn.write_buf.readable() == 0) conn.shrinkWriteBuffer();
            },
        }
        try std.testing.expectEqual(model.items.len, conn.write_buf.readable());
    }
}
