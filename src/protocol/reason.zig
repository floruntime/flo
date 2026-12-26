//! Why a request was refused, and whether it ran. One list shared by the
//! server, its metrics and every SDK.
//!
//! A refusal's body is `[reason:u16][ran:u8][message]`. The status in the
//! response header says whether to retry; the reason says what happened;
//! `ran` says whether the request took effect, so retry logic reads a
//! byte, not text; the message is for a person.

const std = @import("std");

pub const Reason = enum(u16) {
    /// The op code names no op this server serves to clients.
    unknown_op = 1,
    /// A value that isn't what its field declares: cut short, trailing
    /// bytes, an unknown enum value, invalid UTF-8.
    malformed = 2,
    /// A field longer than its declared bound.
    field_too_long = 3,
    /// A number outside its declared range.
    out_of_range = 4,
    /// No leader took the request: none is known, or it can't be reached.
    leader_unknown = 5,
    /// The shard that owns the request is too busy to take it.
    shard_busy = 6,
    /// The client was built from another op table.
    table_mismatch = 7,
    /// A header flag bit this server doesn't define.
    unknown_flag = 8,
    /// A bug: the server can't say more.
    internal = 9,
    /// The write committed but this node didn't apply it: resending it
    /// writes it twice.
    committed_not_applied = 10,
    /// The write committed and applied, but its answer couldn't be built.
    answer_lost = 11,
    /// A refusal from an op family not yet on the op table; its status and
    /// message say what happened. Goes once every family is on the table.
    unclassified = 12,
    /// What the request names doesn't exist.
    not_found = 13,
    /// The key is in a prefix the server keeps for itself.
    reserved_key = 14,
    /// The write's `cas_version` isn't the key's version.
    cas_mismatch = 15,
    /// The write's `condition` didn't hold.
    condition_failed = 16,
    /// No open transaction has this id here: it committed or is
    /// committing, rolled back, was begun in another namespace, or never
    /// existed.
    no_such_transaction = 17,
    /// The key doesn't route with the key its transaction was begun with:
    /// a different {tag}, or a different whole key when there is none.
    keys_not_colocated = 18,
    /// The transaction holds as many ops or bytes as it may.
    txn_too_large = 19,
    /// The shard holds as many waiting reads as it may.
    too_many_waiters = 20,
    /// Two fields given together that don't go together.
    conflicting_fields = 21,
    /// The shard stopped taking writes: one left memory before it reached
    /// disk. It takes them again once the node restarts.
    writes_stopped = 22,
    /// Too many writes wait for commit.
    too_many_proposals = 23,
    /// The key holds a value the op doesn't work on: a counter that isn't
    /// 8 bytes, a document that isn't JSON.
    wrong_type = 24,
    /// The shard holds as many open transactions as it may.
    too_many_transactions = 25,
    /// An action complete or fail for a run that has moved on: another
    /// worker holds it now, or it finished with another outcome. The
    /// report was dropped; resending it is refused the same way.
    stale_report = 26,
    /// The worker missed its heartbeats and takes no work until it sends
    /// one or registers again.
    worker_unhealthy = 27,
    /// The worker is draining and takes no new work.
    worker_draining = 28,
    /// The shard halted at an entry every replica fails the same way; it
    /// takes no writes until the entry is repaired. Or no key can be checked
    /// until shard 0 is repaired.
    shard_halted = 29,
    /// The op is served only on the node's admin socket.
    admin_only = 30,
    /// The processing job is running: stop or cancel it first.
    job_running = 31,
    /// The node's memory budget is spent: delete something, or give the
    /// node more memory. The message names the node.
    memory_budget = 32,
    /// The queue holds as many messages or bytes as its caps allow, or the
    /// shard's queues and groups together do. It drains as messages are
    /// acked: back off and send again.
    queue_full = 36,
    /// A consumer group read took nothing new: the group holds as many
    /// records as its caps allow, or the shard's queues and groups together
    /// do. Reading again won't help until room is made. A group's cap counts
    /// leased, ready and dead records: leased ones leave as consumers ack or
    /// nack, dead ones only when the group is deleted or a stream trim
    /// passes them. The shard's cap clears as its other groups and queues
    /// drain. The message says which cap was hit.
    group_held_full = 37,
    /// A repair skipped the entry, or the channel message, that carried it:
    /// it never runs, on any node. The message names the repair's entry
    /// and the message's seq.
    skipped_by_repair = 38,
    /// A delete of a run that hasn't ended: cancel it, then delete it.
    run_live = 39,
    /// The namespace's run history on this shard has reached its part of
    /// the quota, or the history its live runs may still add would pass it:
    /// delete ended runs and their history, or raise the quota. The message
    /// names the namespace's id, the shard and the figures. A run whose own
    /// reserve is past the part is told so: only a smaller run (fewer
    /// attempts) or a larger quota admits it.
    history_quota = 40,
    /// The namespace is starting runs on this shard faster than its own
    /// start rate allows: back off and start again. The message names the
    /// namespace's id, the shard and the rate.
    start_rate = 41,
    /// The namespace's runs on this shard, live and completed, are at its
    /// limit here, or the shard's memory for runs is full: delete runs to
    /// start more, or retry later. Only what makes a run is refused: a
    /// start or an action's invoke; its data writes, signals and deletes
    /// aren't. At its limit the message says what the namespace's runs
    /// hold; when the shard is full, it names the shard.
    memory_share = 42,
    /// The address this connection came from already holds as many
    /// connections as one address may: close some, or ask the operator to
    /// raise `max_connections_per_address` (a proxy in front of many
    /// clients counts as one address). Sent unasked, with request id 0,
    /// before the server closes the connection unread.
    connections_per_address = 43,
    /// On keys and grants: what was asked for isn't known to be on this
    /// node's disk yet, so a crash now could undo it. With `ran` yes, this
    /// request changed it, and every shard of the node judges by it. With no,
    /// it changed nothing: the message says what it found. Ask again before
    /// relying on either.
    unsaved = 44,
    /// This connection sent a write before this request that it might have
    /// to see, and the write hasn't applied yet, so this request was not
    /// run. Back off and retry. The write itself is answered on its own.
    earlier_write = 45,
    /// This shard is starting runs as fast as it may, for all its namespaces
    /// together: back off and start again. The message names the namespace's
    /// id and the shard.
    starts_busy = 46,
    /// The server asks for a key and this connection sent none.
    no_key = 47,
    /// The key isn't one that works here: not known, revoked, or its
    /// principal disabled. Which of them is told only to the operator.
    bad_key = 48,
    /// The key is newer than what this shard has of the keys: send the
    /// request again.
    key_not_visible = 49,
    /// The shard can't judge keys until it has the newest table of them: it
    /// just started, or one was just revoked. Send the request again.
    keys_behind = 50,
    /// The key may act on the namespace, but not with the role the op needs.
    role_too_low = 51,
};

/// Whether a refused request took effect.
pub const Ran = enum(u8) {
    no = 0,
    yes = 1,
    /// It was proposed, and may still apply: a leader change, say.
    unknown = 2,
};

/// A refusal's body, parsed.
pub const Refusal = struct {
    reason: Reason,
    ran: Ran,
    message: []const u8,

    pub const HEADER_LEN = 3;

    /// Writes the body into `buf`. A message too long for it is cut at a
    /// UTF-8 code-point boundary and marked, so every refusal is sent.
    pub fn encode(r: Refusal, buf: []u8) []const u8 {
        std.debug.assert(buf.len >= HEADER_LEN + TRUNCATED_MARKER.len);
        std.mem.writeInt(u16, buf[0..2], @backingInt(r.reason), .little);
        buf[2] = @backingInt(r.ran);
        const room = buf.len - HEADER_LEN;
        if (r.message.len <= room) {
            @memcpy(buf[HEADER_LEN..][0..r.message.len], r.message);
            return buf[0 .. HEADER_LEN + r.message.len];
        }
        var cut = room - TRUNCATED_MARKER.len;
        while (cut > 0 and r.message[cut] & 0b1100_0000 == 0b1000_0000) cut -= 1;
        @memcpy(buf[HEADER_LEN..][0..cut], r.message[0..cut]);
        @memcpy(buf[HEADER_LEN + cut ..][0..TRUNCATED_MARKER.len], TRUNCATED_MARKER);
        return buf[0 .. HEADER_LEN + cut + TRUNCATED_MARKER.len];
    }

    /// Parses a refusal body. An unknown reason or `ran` value is a body
    /// this client can't read, so it is refused, not guessed at.
    pub fn decode(body: []const u8) error{Malformed}!Refusal {
        if (body.len < HEADER_LEN) return error.Malformed;
        return .{
            .reason = std.enums.fromInt(Reason, std.mem.readInt(u16, body[0..2], .little)) orelse return error.Malformed,
            .ran = std.enums.fromInt(Ran, body[2]) orelse return error.Malformed,
            .message = body[HEADER_LEN..],
        };
    }
};

/// Marks a refusal message cut to fit its frame.
pub const TRUNCATED_MARKER = " …[truncated]";

const testing = std.testing;

test "reason: a refusal body round-trips" {
    var buf: [64]u8 = undefined;
    const body = (Refusal{ .reason = .out_of_range, .ran = .no, .message = "ttl_ms is past 86400000" }).encode(&buf);
    const r = try Refusal.decode(body);
    try testing.expectEqual(Reason.out_of_range, r.reason);
    try testing.expectEqual(Ran.no, r.ran);
    try testing.expectEqualStrings("ttl_ms is past 86400000", r.message);
}

test "reason: a long message is cut at a code point and marked" {
    var buf: [3 + 24]u8 = undefined;
    const msg = "ééééééééééééééééééééééééé"; // two bytes each
    const body = (Refusal{ .reason = .internal, .ran = .unknown, .message = msg }).encode(&buf);
    const r = try Refusal.decode(body);
    try testing.expect(std.mem.endsWith(u8, r.message, TRUNCATED_MARKER));
    try testing.expect(std.unicode.utf8ValidateSlice(r.message));
    try testing.expect(body.len <= buf.len);
}

test "reason: an unknown reason or ran value is refused" {
    try testing.expectError(error.Malformed, Refusal.decode(&.{ 0xff, 0xff, 0 }));
    try testing.expectError(error.Malformed, Refusal.decode(&.{ 1, 0, 9 }));
    try testing.expectError(error.Malformed, Refusal.decode(&.{ 1, 0 }));
}
