//! ReplyTo — where an answer goes.
//!
//! Every place that holds a request until it can be answered (a blocking
//! read's waiter, a parked write, a write forwarded to the leader, the
//! connection a forwarded request runs on) keeps one of these;
//! `Shard.deliverDeferred` sends the answer there.

const std = @import("std");
const Asker = @import("../access/asker.zig").Asker;

pub const ReplyTo = union(enum) {
    /// A client connection, owned by `shard`.
    socket: Socket,
    /// A node that forwarded the request to this one over the peer link;
    /// the answer goes back on that link under `forward_id`.
    remote: Remote,

    pub const Socket = struct {
        /// The shard that owns the connection's fd.
        shard: u16,
        fd: i32,
        /// The connection's generation on that shard: an fd closed and
        /// reused by a new client must not receive the old client's answer.
        conn_id: u32,
        /// For a request another shard sent here: the reply slot it holds
        /// there (`ReplyPool`), which the answer names. `NO_SLOT` when the
        /// client is this shard's own.
        slot: u16 = NO_SLOT,
        gen: u32 = 0,
        /// Who asked. No default: whoever makes one of these has to say.
        asker: Asker,
    };

    pub const NO_SLOT: u16 = 0xFFFF;

    pub const Remote = struct {
        node: u32,
        forward_id: u32,
        asker: Asker,
    };

    pub fn socketOf(shard: u16, fd: i32, conn_id: u32, by: Asker) ReplyTo {
        return .{ .socket = .{ .shard = shard, .fd = fd, .conn_id = conn_id, .asker = by } };
    }

    pub fn askerOf(self: ReplyTo) Asker {
        return switch (self) {
            inline else => |to| to.asker,
        };
    }

    /// Whether an answer to either goes to the same place, whoever asked.
    pub fn sameAddress(a: ReplyTo, b: ReplyTo) bool {
        return switch (a) {
            .socket => |s| b == .socket and s.shard == b.socket.shard and s.fd == b.socket.fd and s.conn_id == b.socket.conn_id and
                s.slot == b.socket.slot and s.gen == b.socket.gen,
            .remote => |r| b == .remote and r.node == b.remote.node and r.forward_id == b.remote.forward_id,
        };
    }

    /// Whether this is the given client connection.
    pub fn isSocket(self: ReplyTo, shard: u16, fd: i32, conn_id: u32) bool {
        return switch (self) {
            .socket => |s| s.shard == shard and s.fd == fd and s.conn_id == conn_id,
            .remote => false,
        };
    }
};

test "ReplyTo: a connection is matched by shard, fd and generation together" {
    const a = ReplyTo.socketOf(2, 10, 7, .nobody);
    try std.testing.expect(a.isSocket(2, 10, 7));
    try std.testing.expect(!a.isSocket(3, 10, 7));
    try std.testing.expect(!a.isSocket(2, 11, 7));
    try std.testing.expect(!a.isSocket(2, 10, 8));
    const r: ReplyTo = .{ .remote = .{ .node = 2, .forward_id = 10, .asker = .nobody } };
    try std.testing.expect(!r.isSocket(2, 10, 7));
}

test "ReplyTo: an address is the same whoever asked, and no other field may differ" {
    const known: Asker = .{ .is = .{ .known = .{ .principal = 3, .key = 4 } }, .seen = 9, .home = .yes };
    const a: ReplyTo = .{ .socket = .{ .shard = 2, .fd = 10, .conn_id = 7, .slot = 1, .gen = 5, .asker = .nobody } };
    var b = a;
    b.socket.asker = known;
    try std.testing.expect(a.sameAddress(b));
    try std.testing.expectEqual(known, b.askerOf());
    inline for (.{ "shard", "fd", "conn_id", "slot", "gen" }) |field| {
        var other = a;
        @field(other.socket, field) += 1;
        try std.testing.expect(!a.sameAddress(other));
    }
    const r: ReplyTo = .{ .remote = .{ .node = 2, .forward_id = 10, .asker = .nobody } };
    try std.testing.expect(r.sameAddress(.{ .remote = .{ .node = 2, .forward_id = 10, .asker = known } }));
    try std.testing.expect(!r.sameAddress(.{ .remote = .{ .node = 3, .forward_id = 10, .asker = .nobody } }));
    try std.testing.expect(!r.sameAddress(.{ .remote = .{ .node = 2, .forward_id = 11, .asker = .nobody } }));
    try std.testing.expect(!r.sameAddress(a));
}
