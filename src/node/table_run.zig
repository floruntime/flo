//! Runs the ops the op table declares. A family binds a function to each
//! of its table ops; `handler` decodes the request body by the op's schema,
//! refuses a body that doesn't decode, naming the field and the bound it
//! broke, and calls the function with each field as its own argument. The
//! function answers with an `Outcome`, or with an error that its family's
//! `refusal` turns into a reason. An error with no mapping fails the build,
//! and so does a function whose parameters aren't the op's fields.

const std = @import("std");
const proto = @import("../protocol/proto.zig");
const ops = @import("../protocol/ops.zig");
const schema = @import("../protocol/schema.zig");
const table = @import("../protocol/table.zig");
const router = @import("router.zig");
const dispatcher_mod = @import("dispatcher.zig");
const ProposeResult = @import("../raft/types.zig").ProposeResult;
const Shard = @import("shard.zig").Shard;
const Connection = @import("connection.zig").Connection;

/// What a table op's function did.
pub fn Outcome(comptime Response: type) type {
    return union(enum) {
        /// Answer now, with this.
        answer: Response.Value,
        /// The write was proposed: `answer` answers from its result once it
        /// applies.
        park: Park,
        /// A waiter holds the request, and answers it.
        wait,
        /// Refuse it, with a message the family's errors don't fix.
        refused: Refused,
    };
}

/// `refused` answers an entry refused as it applied; without one the client
/// is told the refusal itself. `release`, given `ctx`, frees what the write
/// holds however its wait ends.
///
/// With `may_defer`, `answer` and `refused` may set `response_deferred`
/// rather than answer, having given the request to another waiter: that
/// waiter alone answers it then, once. Either runs only after the write has
/// left the table, or never entered it, and neither runs when the node stops leading first or the
/// entry was cut: the table answers those itself.
pub const Park = struct { proposed: ProposeResult, answer: Shard.AnswerFn, refused: ?Shard.AnswerFn = null, may_defer: bool = false, release: ?Shard.ReleaseFn = null, ctx: u64 = 0 };

/// A refusal and the status it goes with: what a family's `refusal` gives.
pub const Refused = struct { status: proto.StatusCode, refusal: proto.Refusal };

/// The op in the table named `name`; a name not there fails the build.
pub fn op(comptime name: []const u8) ops.Op {
    @setEvalBranchQuota(4000);
    for (table.op_table) |o| if (std.mem.eql(u8, o.name, name)) return o;
    @compileError("no table op named '" ++ name ++ "'");
}

/// The dispatcher's handler for op `name`: decodes, then calls `function`
/// as `function(shard, conn, req, field...)`. `Family` declares `Error` and
/// `refusal(Error) Refused`.
pub fn handler(comptime name: []const u8, comptime Family: type, comptime function: anytype) dispatcher_mod.HandlerFn {
    const the_op = op(name);
    const Request = the_op.request;
    const fields = Request.field_list;
    const params = @typeInfo(@TypeOf(function)).@"fn".param_types;
    if (params.len != 3 + fields.len)
        @compileError(std.fmt.comptimePrint("{s}: its function takes {d} fields, the op declares {d}", .{ name, params.len - 3, fields.len }));
    inline for (fields, 0..) |f, i| {
        if (params[3 + i] != f.T.Value) @compileError(name ++ ": parameter " ++ std.fmt.comptimePrint("{d}", .{i + 3}) ++ " isn't field '" ++ f.name ++ "'s type");
    }
    return struct {
        fn run(shard_ptr: *anyopaque, conn_ptr: *anyopaque, req: proto.Request) void {
            const shard: *Shard = @ptrCast(@alignCast(shard_ptr));
            const conn: *Connection = @ptrCast(@alignCast(conn_ptr));
            var diag: schema.Diagnostic = .{};
            const body = Request.decodeAll(req.value, &diag) catch {
                var buf: [256]u8 = undefined;
                return shard.sendRefusal(conn, req.header.request_id, .bad_request, .{ .reason = diag.reason, .ran = .no, .message = decodeMessage(&buf, name, diag) });
            };
            var args: std.meta.ArgsTuple(@TypeOf(function)) = undefined;
            args[0] = shard;
            args[1] = conn;
            args[2] = req;
            inline for (fields, 0..) |f, i| args[3 + i] = @field(body, f.name);
            const outcome = @call(.auto, function, args) catch |err| {
                const r = Family.refusal(err);
                if (r.status == .no_namespace) conn.noteRefusal();
                return shard.sendRefusal(conn, req.header.request_id, r.status, r.refusal);
            };
            switch (outcome) {
                .answer => |v| answer(the_op.response, shard, conn, req.header.request_id, v),
                .park => |p| shard.parkHolding(conn, req, p),
                .wait => conn.response_deferred = true,
                .refused => |r| {
                    if (r.status == .no_namespace) conn.noteRefusal();
                    shard.sendRefusal(conn, req.header.request_id, r.status, r.refusal);
                },
            }
        }
    }.run;
}

/// Answers `request_id` with `v`, encoded by `Response` straight into the
/// connection's unsent bytes: sized first, so a small answer takes only its
/// own bytes, whatever the op's largest.
pub fn answer(comptime Response: type, shard: *Shard, conn: *Connection, request_id: u64, v: Response.Value) void {
    const header_size = @sizeOf(proto.ResponseHeader);
    const body_size = Response.encodedSize(v) catch
        return shard.sendErrorResponse(conn, request_id, .internal_error, "internal error: an answer didn't fit its schema");
    if (body_size > Response.max_size) return shard.sendErrorResponse(conn, request_id, .internal_error, "internal error: an answer didn't fit its schema");
    // Null only where `queueWrite` would refuse it too: the client isn't
    // reading, and is closed.
    const out = conn.reserveWrite(header_size + body_size) orelse {
        conn.write_overflow = true;
        return;
    };
    const body = Response.encodeInto(out[header_size..], v) catch unreachable; // sized above
    conn.commitWrite(proto.Response.sealOk(request_id, out, body.len).len);
}

/// `v` as a whole ok answer in `buf`, or null when it breaks `Response`'s
/// bounds: a server bug, never the request's.
pub fn encodeAnswer(comptime Response: type, buf: *[@sizeOf(proto.ResponseHeader) + Response.max_size]u8, request_id: u64, v: Response.Value) ?[]const u8 {
    const body = Response.encodeInto(buf[@sizeOf(proto.ResponseHeader)..], v) catch return null;
    return proto.Response.sealOk(request_id, buf, body.len);
}

/// A decode refusal's message: the op, the field and the bound it broke.
fn decodeMessage(buf: []u8, comptime name: []const u8, diag: schema.Diagnostic) []const u8 {
    const field = if (diag.field.len == 0) "body" else diag.field;
    return switch (diag.reason) {
        .field_too_long => std.fmt.bufPrint(buf, "bad request: {s}: {s} is longer than {d} bytes", .{ name, field, diag.bound }),
        .out_of_range => std.fmt.bufPrint(buf, "bad request: {s}: {s} is out of range (at {s} {d})", .{ name, field, if (diag.below) "least" else "most", diag.bound }),
        else => if (diag.field.len == 0)
            std.fmt.bufPrint(buf, "bad request: {s}: {d} bytes past the end of the body", .{ name, diag.bound })
        else
            std.fmt.bufPrint(buf, "bad request: {s}: {s} is malformed", .{ name, field }),
    } catch "bad request: the body doesn't decode";
}

// ── What routing and admission read from a table op's body ─────────────
// Each decodes the body; one that doesn't decode is answered as the
// handler refuses it, so these treat it as carrying nothing.

/// The routing hash of a table op routed by key: its key's {tag}, or the
/// whole key when it has none.
pub fn routeByKey(req: proto.Request) ?u64 {
    if (req.key.len == 0) return null;
    return router.routeNsKey(req.ns_id, req.key);
}

/// Whether a table op's body decodes.
pub fn decodes(req: proto.Request) bool {
    inline for (table.op_table) |o| {
        if (o.code == req.header.op_code) {
            var diag: schema.Diagnostic = .{};
            _ = o.request.decodeAll(req.value, &diag) catch return false;
            return true;
        }
    }
    return false;
}

/// How long a table op asks to wait, or null for no wait.
pub fn waitMs(req: proto.Request) ?u64 {
    inline for (table.op_table) |o| {
        if (o.code == req.header.op_code) {
            const w = o.wait orelse return null;
            var diag: schema.Diagnostic = .{};
            const body = o.request.decodeAll(req.value, &diag) catch return null;
            const ms: u64 = @field(body, w.field);
            return if (ms == 0) null else ms;
        }
    }
    return null;
}

/// The transaction a table op names, or null when it names none.
pub fn txnId(req: proto.Request) ?u64 {
    inline for (table.op_table) |o| {
        if (o.code == req.header.op_code) {
            const field = o.txn orelse return null;
            var diag: schema.Diagnostic = .{};
            const body = o.request.decodeAll(req.value, &diag) catch return null;
            return @field(body, field);
        }
    }
    return null;
}

/// Whether a table op goes to the leader: a write, or any op inside a
/// transaction, which lives on its leader.
pub fn writes(req: proto.Request) bool {
    inline for (table.op_table) |o| {
        if (o.code == req.header.op_code) return o.isWrite() or txnId(req) != null;
    }
    return false;
}

/// Whether a table op is a read inside a transaction. It goes to the leader
/// with the transaction's writes, but reads the leader's state past them.
pub fn readsInTxn(req: proto.Request) bool {
    inline for (table.op_table) |o| {
        if (o.code == req.header.op_code) return !o.isWrite() and txnId(req) != null;
    }
    return false;
}

/// Whether a table op may run on a leader still applying what earlier terms
/// committed. KV's writes read nothing when proposed: each is decided as its
/// entry applies, in log order, so refusing one would only cost a retry. The
/// namespace ops and a worker's await check that leader themselves: they say
/// what the asker needs, and an await gets no task.
pub fn runsOnApplyingLeader(req: proto.Request) bool {
    inline for (table.op_table) |o| {
        if (o.code == req.header.op_code) {
            const own_check = comptime std.mem.eql(u8, o.name, "namespace.create") or std.mem.eql(u8, o.name, "namespace.ensure") or std.mem.eql(u8, o.name, "action.await");
            return own_check or (comptime std.mem.startsWith(u8, o.name, "kv."));
        }
    }
    return false;
}

/// Whether a table op is a read its leader answers.
pub fn atLeader(req: proto.Request) bool {
    inline for (table.op_table) |o| {
        if (o.code == req.header.op_code) return o.at_leader;
    }
    return false;
}

// ── Gates ──────────────────────────────────────────────────────────────

/// The test that exercises each request field of each table op, by its
/// name. A field missing here fails the build's tests, and so does a name
/// no test has any more.
pub const coverage = [_]struct { op: []const u8, field: []const u8, tests: []const []const u8 }{
    .{ .op = "action.history", .field = "limit", .tests = &.{"actions: an action run's history reads back whole, a page at a time by its cursor and newest first; its status is a preview with its flag"} },
    .{ .op = "action.history", .field = "cursor", .tests = &.{"actions: an action run's history reads back whole, a page at a time by its cursor and newest first; its status is a preview with its flag"} },
    .{ .op = "action.history", .field = "newest_first", .tests = &.{"actions: an action run's history reads back whole, a page at a time by its cursor and newest first; its status is a preview with its flag"} },
    .{ .op = "workflow.history", .field = "limit", .tests = &.{"Shard: a workflow run's history read waits while its chunks are on the history lane, and is answered once they land"} },
    .{ .op = "workflow.history", .field = "cursor", .tests = &.{"Shard: a workflow run's history read waits while its chunks are on the history lane, and is answered once they land"} },
    .{ .op = "workflow.history", .field = "newest_first", .tests = &.{"Shard: a workflow run's history read waits while its chunks are on the history lane, and is answered once they land"} },
    .{ .op = "workflow.runs_delete", .field = "ended_before_ms", .tests = &.{"Shard: a workflow's bulk delete takes its runs that ended before the bound, at most limit a call, and says whether more did"} },
    .{ .op = "workflow.runs_delete", .field = "limit", .tests = &.{"Shard: a workflow's bulk delete takes its runs that ended before the bound, at most limit a call, and says whether more did"} },
    .{ .op = "action.runs_delete", .field = "ended_before_ms", .tests = &.{"actions: an action's bulk delete takes its runs that ended before the bound, at most limit a call, and says whether more did"} },
    .{ .op = "action.runs_delete", .field = "limit", .tests = &.{"actions: an action's bulk delete takes its runs that ended before the bound, at most limit a call, and says whether more did"} },
    .{ .op = "action.runs_delete", .field = "orphans_cursor", .tests = &.{ "actions: an orphan that can be taken, behind more than 4096 rows that can't, is taken by bulk deletes carrying the cursor, each visiting at most 4096", "actions: a bulk delete's cursor too long, of another version, a bad clean byte or a malformed position is refused before anything is read, and one only positions within the caller's own orphans" } },
    .{ .op = "workflow.runs_delete", .field = "orphans_cursor", .tests = &.{"Shard: a workflow's bulk delete while its batch is in flight proposes nothing and answers in progress; the mark goes when the batch applies"} },
    .{ .op = "action.await", .field = "actions", .tests = &.{"actions: an await takes a ready run under a new delivery; a complete naming it completes the run, its result and outcome kept; one naming another delivery, or another action, is refused"} },
    .{ .op = "action.await", .field = "block_ms", .tests = &.{"actions: an await with block_ms 0 answers at once with no task; one that waits is answered when a run is invoked"} },
    .{ .op = "action.await", .field = "request_key", .tests = &.{"actions: an await retried with its request key gets the task the first got, while the worker holds it; another key gets another run"} },
    .{ .op = "action.complete", .field = "action", .tests = &.{"actions: an await takes a ready run under a new delivery; a complete naming it completes the run, its result and outcome kept; one naming another delivery, or another action, is refused"} },
    .{ .op = "action.complete", .field = "worker", .tests = &.{"actions: an await takes a ready run under a new delivery; a complete naming it completes the run, its result and outcome kept; one naming another delivery, or another action, is refused"} },
    .{ .op = "action.complete", .field = "deliveries", .tests = &.{"actions: an await takes a ready run under a new delivery; a complete naming it completes the run, its result and outcome kept; one naming another delivery, or another action, is refused"} },
    .{ .op = "action.complete", .field = "term", .tests = &.{"actions: an await takes a ready run under a new delivery; a complete naming it completes the run, its result and outcome kept; one naming another delivery, or another action, is refused"} },
    .{ .op = "action.complete", .field = "index", .tests = &.{"actions: an await takes a ready run under a new delivery; a complete naming it completes the run, its result and outcome kept; one naming another delivery, or another action, is refused"} },
    .{ .op = "action.complete", .field = "outcome", .tests = &.{"actions: an await takes a ready run under a new delivery; a complete naming it completes the run, its result and outcome kept; one naming another delivery, or another action, is refused"} },
    .{ .op = "action.complete", .field = "result", .tests = &.{"actions: an await takes a ready run under a new delivery; a complete naming it completes the run, its result and outcome kept; one naming another delivery, or another action, is refused"} },
    .{ .op = "action.fail", .field = "action", .tests = &.{"actions: a fail with retry readies the run after delay_ms, one without retry fails it with its error, and an abandoned one counts no failure"} },
    .{ .op = "action.fail", .field = "worker", .tests = &.{"actions: a fail with retry readies the run after delay_ms, one without retry fails it with its error, and an abandoned one counts no failure"} },
    .{ .op = "action.fail", .field = "deliveries", .tests = &.{"actions: a fail with retry readies the run after delay_ms, one without retry fails it with its error, and an abandoned one counts no failure"} },
    .{ .op = "action.fail", .field = "term", .tests = &.{"actions: a fail with retry readies the run after delay_ms, one without retry fails it with its error, and an abandoned one counts no failure"} },
    .{ .op = "action.fail", .field = "index", .tests = &.{"actions: a fail with retry readies the run after delay_ms, one without retry fails it with its error, and an abandoned one counts no failure"} },
    .{ .op = "action.fail", .field = "retry", .tests = &.{"actions: a fail with retry readies the run after delay_ms, one without retry fails it with its error, and an abandoned one counts no failure"} },
    .{ .op = "action.fail", .field = "abandoned", .tests = &.{"actions: a fail with retry readies the run after delay_ms, one without retry fails it with its error, and an abandoned one counts no failure"} },
    .{ .op = "action.fail", .field = "delay_ms", .tests = &.{"actions: a fail with retry readies the run after delay_ms, one without retry fails it with its error, and an abandoned one counts no failure"} },
    .{ .op = "action.fail", .field = "error", .tests = &.{"actions: a fail with retry readies the run after delay_ms, one without retry fails it with its error, and an abandoned one counts no failure"} },
    .{ .op = "action.touch", .field = "action", .tests = &.{"actions: a touch with most of its lease left answers the lease as it stands and writes nothing; one naming another delivery is refused"} },
    .{ .op = "action.touch", .field = "worker", .tests = &.{"actions: a touch with most of its lease left answers the lease as it stands and writes nothing; one naming another delivery is refused"} },
    .{ .op = "action.touch", .field = "deliveries", .tests = &.{"actions: a touch with most of its lease left answers the lease as it stands and writes nothing; one naming another delivery is refused"} },
    .{ .op = "action.touch", .field = "term", .tests = &.{"actions: a touch with most of its lease left answers the lease as it stands and writes nothing; one naming another delivery is refused"} },
    .{ .op = "action.touch", .field = "index", .tests = &.{"actions: a touch with most of its lease left answers the lease as it stands and writes nothing; one naming another delivery is refused"} },
    .{ .op = "action.deliver", .field = "holder", .tests = &.{"Shard: a worker's await runs where the worker is registered, so a labelled run finds its labels"} },
    .{ .op = "action.deliver", .field = "labels", .tests = &.{"Shard: a worker's await runs where the worker is registered, so a labelled run finds its labels"} },
    .{ .op = "action.deliver", .field = "request_key", .tests = &.{"actions: an await retried with its request key gets the task the first got, while the worker holds it; another key gets another run"} },
    .{ .op = "action.deliver", .field = "again_only", .tests = &.{"actions: a retry with its request key gets the task another shard gave it before taking one here"} },
    .{ .op = "system.walk_page", .field = "op", .tests = &.{"Shard: a list asked of every shard pages through them by limit and offset, each name once, in shard order"} },
    .{ .op = "system.walk_page", .field = "cursor", .tests = &.{"Shard: a list whose scan pages itself resumes each shard after the last name it sent"} },
    .{ .op = "system.walk_page", .field = "skip", .tests = &.{"Shard: a list asked of every shard pages through them by limit and offset, each name once, in shard order"} },
    .{ .op = "system.walk_page", .field = "limit", .tests = &.{"Shard: a list asked of every shard pages through them by limit and offset, each name once, in shard order"} },
    .{ .op = "system.walk_page", .field = "room", .tests = &.{
        "Shard: a shard's page of a list stops before its entries pass the room it was given",
        "Shard: a list page holds what one answer does, its shards sharing the room, and the next page starts where it stopped",
    } },
    .{ .op = "action.list_runs", .field = "limit", .tests = &.{"actions: an action's runs list newest first by cursor, to the last page; a cursor no run can be at is refused"} },
    .{ .op = "action.list_runs", .field = "after", .tests = &.{"actions: an action's runs list newest first by cursor, to the last page; a cursor no run can be at is refused"} },
    .{ .op = "system.runs_page", .field = "status", .tests = &.{"list runs: a shard's page holds only runs with the status asked"} },
    .{ .op = "system.runs_page", .field = "search", .tests = &.{"list runs: a shard's page holds only runs the search matches"} },
    .{ .op = "system.runs_page", .field = "after", .tests = &.{"list runs: a shard's page is newest first, by id among runs started together, and resumes after the run given"} },
    .{ .op = "system.runs_page", .field = "limit", .tests = &.{"list runs: a shard's page is newest first, by id among runs started together, and resumes after the run given"} },
    .{ .op = "system.runs_page", .field = "room", .tests = &.{"list runs: a shard's page stops before its entries pass the room it was given"} },
    .{ .op = "kv.get", .field = "wait_ms", .tests = &.{"kv table: wait_ms with wait_for exists answers at once when the key exists, else when it is written"} },
    .{ .op = "kv.get", .field = "wait_for", .tests = &.{"kv table: wait_for change waits for the version after the one there"} },
    .{ .op = "kv.get", .field = "txn", .tests = &.{
        "kv table: a set in a transaction is buffered, read back inside it, and unseen outside until it commits",
        "kv table: a forged or stale transaction id is refused as no such transaction",
        "kv table: a request in a transaction goes to the leader, and to the shard its id names",
    } },
    .{ .op = "kv.set", .field = "value", .tests = &.{"kv table: a set answers its version, and a get answers the value and that version"} },
    .{ .op = "kv.set", .field = "ttl_ms", .tests = &.{"kv table: ttl_ms is written with the value, get answers when it runs out, and none means no expiry"} },
    .{ .op = "kv.set", .field = "condition", .tests = &.{"kv table: condition if_absent and if_present refuse, unrun, when they don't hold"} },
    .{ .op = "kv.set", .field = "cas_version", .tests = &.{"kv table: cas_version must be the key's version, and 0 means absent"} },
    .{ .op = "kv.set", .field = "txn", .tests = &.{
        "kv table: a set in a transaction is buffered, read back inside it, and unseen outside until it commits",
        "kv table: a forged or stale transaction id is refused as no such transaction",
    } },
    .{ .op = "kv.delete", .field = "cas_version", .tests = &.{"kv ops: delete answers whether the key existed, and cas_version guards it"} },
    .{ .op = "kv.delete", .field = "txn", .tests = &.{"kv ops: delete, incr, expire and exists in a transaction are buffered, and commit writes them as one"} },
    .{ .op = "ts.read", .field = "field", .tests = &.{"ts handler: a read takes one field, the series a tag filter names, and its time range, ends included"} },
    .{ .op = "ts.read", .field = "tags", .tests = &.{ "ts handler: a read takes one field, the series a tag filter names, and its time range, ends included", "ts handler: a read refuses an empty measurement, a bad tag filter and a cursor it didn't answer" } },
    .{ .op = "ts.read", .field = "from_ns", .tests = &.{"ts handler: a read takes one field, the series a tag filter names, and its time range, ends included"} },
    .{ .op = "ts.read", .field = "to_ns", .tests = &.{"ts handler: a read takes one field, the series a tag filter names, and its time range, ends included"} },
    .{ .op = "ts.read", .field = "limit", .tests = &.{"ts handler: read"} },
    .{ .op = "ts.read", .field = "order", .tests = &.{"ts handler: a read pages through every point, oldest or newest first, each once, across series and points sharing a time"} },
    .{ .op = "ts.read", .field = "cursor", .tests = &.{ "ts handler: a read pages through every point, oldest or newest first, each once, across series and points sharing a time", "ts handler: a read refuses an empty measurement, a bad tag filter and a cursor it didn't answer" } },
    .{ .op = "kv.scan", .field = "limit", .tests = &.{"kv ops: scan pages names by limit and cursor, under a prefix, without reserved keys"} },
    .{ .op = "kv.scan", .field = "cursor", .tests = &.{"kv ops: scan pages names by limit and cursor, under a prefix, without reserved keys"} },
    .{ .op = "kv.history", .field = "limit", .tests = &.{"kv ops: history answers versions newest first, at most limit; a missing key is not found"} },
    .{ .op = "kv.history", .field = "before_version", .tests = &.{"kv ops: history pages below before_version, and more says older versions follow"} },
    .{ .op = "kv.mget", .field = "keys", .tests = &.{"kv ops: mget answers each key in order, found or not, and next when they don't all fit"} },
    .{ .op = "kv.incr", .field = "delta", .tests = &.{"kv ops: incr adds delta to a counter from 0, and refuses a value that isn't one or a sum past i64"} },
    .{ .op = "kv.incr", .field = "txn", .tests = &.{"kv ops: delete, incr, expire and exists in a transaction are buffered, and commit writes them as one"} },
    .{ .op = "kv.expire", .field = "ttl_ms", .tests = &.{"kv ops: expire sets a TTL from now, 0 clears it, and cas_version guards it; a missing key is not found"} },
    .{ .op = "kv.expire", .field = "cas_version", .tests = &.{"kv ops: expire sets a TTL from now, 0 clears it, and cas_version guards it; a missing key is not found"} },
    .{ .op = "kv.expire", .field = "txn", .tests = &.{"kv ops: delete, incr, expire and exists in a transaction are buffered, and commit writes them as one"} },
    .{ .op = "kv.exists", .field = "txn", .tests = &.{"kv ops: delete, incr, expire and exists in a transaction are buffered, and commit writes them as one"} },
    .{ .op = "kv.json.get", .field = "path", .tests = &.{"kv ops: json_get, json_set and json_del work at a path, and $ is the whole document"} },
    .{ .op = "kv.json.set", .field = "path", .tests = &.{"kv ops: json_get, json_set and json_del work at a path, and $ is the whole document"} },
    .{ .op = "kv.json.set", .field = "document", .tests = &.{"kv ops: json_get, json_set and json_del work at a path, and $ is the whole document"} },
    .{ .op = "kv.json.del", .field = "path", .tests = &.{"kv ops: json_get, json_set and json_del work at a path, and $ is the whole document"} },
    .{ .op = "kv.txn.commit", .field = "txn", .tests = &.{ "kv ops: delete, incr, expire and exists in a transaction are buffered, and commit writes them as one", "kv ops: rollback drops a transaction's writes, and then neither rollback nor commit finds it" } },
    .{ .op = "kv.txn.rollback", .field = "txn", .tests = &.{"kv ops: rollback drops a transaction's writes, and then neither rollback nor commit finds it"} },
    .{ .op = "worker.list", .field = "limit", .tests = &.{ "worker.list: pages over shards whose ids interleave give every worker once, in id order, whatever the limit", "Shard: worker.list on a node of two shards lists both shards' workers, in id order and paged" } },
    .{ .op = "worker.list", .field = "cursor", .tests = &.{ "worker.list: pages over shards whose ids interleave give every worker once, in id order, whatever the limit", "Shard: worker.list on a node of two shards lists both shards' workers, in id order and paged" } },
    .{ .op = "auth.principal.create", .field = "grants", .tests = &.{"Shard: auth ops over the admin socket: a key answered works on every shard, a role given or taken holds on every shard, and a revoked key is refused on every shard"} },
    .{ .op = "auth.key.create", .field = "sha256", .tests = &.{"Shard: auth ops over the admin socket: a key answered works on every shard, a role given or taken holds on every shard, and a revoked key is refused on every shard"} },
    .{ .op = "auth.key.revoke", .field = "id", .tests = &.{"Shard: auth ops over the admin socket: a key answered works on every shard, a role given or taken holds on every shard, and a revoked key is refused on every shard"} },
    .{ .op = "auth.key.delete", .field = "id", .tests = &.{"Shard: auth ops over the admin socket: a key answered works on every shard, a role given or taken holds on every shard, and a revoked key is refused on every shard"} },
    .{ .op = "auth.grant", .field = "role", .tests = &.{"Shard: auth ops over the admin socket: a key answered works on every shard, a role given or taken holds on every shard, and a revoked key is refused on every shard"} },
    .{ .op = "auth.grant", .field = "pattern", .tests = &.{"Shard: auth ops over the admin socket: a key answered works on every shard, a role given or taken holds on every shard, and a revoked key is refused on every shard"} },
    .{ .op = "auth.ungrant", .field = "pattern", .tests = &.{"Shard: auth ops over the admin socket: a key answered works on every shard, a role given or taken holds on every shard, and a revoked key is refused on every shard"} },
    .{ .op = "auth.list", .field = "limit", .tests = &.{"Shard: auth.list pages principals with their grants, and keys, each by its own cursor"} },
    .{ .op = "auth.list", .field = "principal_cursor", .tests = &.{"Shard: auth.list pages principals with their grants, and keys, each by its own cursor"} },
    .{ .op = "auth.list", .field = "key_cursor", .tests = &.{"Shard: auth.list pages principals with their grants, and keys, each by its own cursor"} },
    .{ .op = "auth.deny_key", .field = "key_id", .tests = &.{"Shard: a key is denied on every shard by its id alone, and that taken back, whatever keeps shard 0 from revoking it, and nothing goes to the log or a leader"} },
    .{ .op = "auth.deny_key", .field = "sha256", .tests = &.{"Shard: a denial that can't be saved holds and says so, one that names no key this node knows is refused, and a revoke made just before is built first"} },
    .{ .op = "auth.deny_key", .field = "denied", .tests = &.{"Shard: a key is denied on every shard by its id alone, and that taken back, whatever keeps shard 0 from revoking it, and nothing goes to the log or a leader"} },
    .{ .op = "namespace.alter", .field = "history_quota_mode", .tests = &.{"namespaces machine: an alter sets a namespace's quota with its index, default's too; none and back to the default keep a row; a namespace not there, a quota of 0, below the floor, or bytes with another mode is refused and sets nothing"} },
    .{ .op = "namespace.alter", .field = "history_quota_bytes", .tests = &.{"namespaces machine: an alter sets a namespace's quota with its index, default's too; none and back to the default keep a row; a namespace not there, a quota of 0, below the floor, or bytes with another mode is refused and sets nothing"} },
    .{ .op = "namespace.list", .field = "limit", .tests = &.{"namespace handler: list pages in name order, holding default from the start"} },
    .{ .op = "namespace.list", .field = "cursor", .tests = &.{"namespace handler: list pages in name order, holding default from the start"} },
    .{ .op = "worker.list", .field = "action", .tests = &.{"worker.list: an action filter pages only that action's workers, each page full, to the last"} },
    .{ .op = "stream.group.members", .field = "group", .tests = &.{"Shard: stream.group.members answers the named group's members by id, and a group that isn't there is not found"} },
    .{ .op = "stream.group.steal", .field = "group", .tests = &.{"Shard: stream.group.steal takes a record idle at least min_idle_ms for its consumer, for lease_ms or the group's lease, and refuses one not idle"} },
    .{ .op = "stream.group.steal", .field = "consumer", .tests = &.{"Shard: stream.group.steal takes a record idle at least min_idle_ms for its consumer, for lease_ms or the group's lease, and refuses one not idle"} },
    .{ .op = "stream.group.steal", .field = "min_idle_ms", .tests = &.{"Shard: stream.group.steal takes a record idle at least min_idle_ms for its consumer, for lease_ms or the group's lease, and refuses one not idle"} },
    .{ .op = "stream.group.steal", .field = "lease_ms", .tests = &.{"Shard: stream.group.steal takes a record idle at least min_idle_ms for its consumer, for lease_ms or the group's lease, and refuses one not idle"} },
    .{ .op = "stream.group.steal", .field = "records", .tests = &.{"Shard: stream.group.steal takes a record idle at least min_idle_ms for its consumer, for lease_ms or the group's lease, and refuses one not idle"} },
    .{ .op = "stream.group.dlq_list", .field = "group", .tests = &.{"Shard: stream.group.dlq_list pages a group's dead letters by limit and after; dlq_requeue and dlq_delete take records or all up to a limit, never both, and a dry_run deletes nothing"} },
    .{ .op = "stream.group.dlq_list", .field = "limit", .tests = &.{"Shard: stream.group.dlq_list pages a group's dead letters by limit and after; dlq_requeue and dlq_delete take records or all up to a limit, never both, and a dry_run deletes nothing"} },
    .{ .op = "stream.group.dlq_list", .field = "after", .tests = &.{"Shard: stream.group.dlq_list pages a group's dead letters by limit and after; dlq_requeue and dlq_delete take records or all up to a limit, never both, and a dry_run deletes nothing"} },
    .{ .op = "stream.group.dlq_requeue", .field = "group", .tests = &.{"Shard: stream.group.dlq_list pages a group's dead letters by limit and after; dlq_requeue and dlq_delete take records or all up to a limit, never both, and a dry_run deletes nothing"} },
    .{ .op = "stream.group.dlq_requeue", .field = "records", .tests = &.{"Shard: stream.group.dlq_list pages a group's dead letters by limit and after; dlq_requeue and dlq_delete take records or all up to a limit, never both, and a dry_run deletes nothing"} },
    .{ .op = "stream.group.dlq_requeue", .field = "all", .tests = &.{"Shard: stream.group.dlq_list pages a group's dead letters by limit and after; dlq_requeue and dlq_delete take records or all up to a limit, never both, and a dry_run deletes nothing"} },
    .{ .op = "stream.group.dlq_requeue", .field = "limit", .tests = &.{"Shard: stream.group.dlq_list pages a group's dead letters by limit and after; dlq_requeue and dlq_delete take records or all up to a limit, never both, and a dry_run deletes nothing"} },
    .{ .op = "stream.group.dlq_delete", .field = "group", .tests = &.{"Shard: stream.group.dlq_list pages a group's dead letters by limit and after; dlq_requeue and dlq_delete take records or all up to a limit, never both, and a dry_run deletes nothing"} },
    .{ .op = "stream.group.dlq_delete", .field = "records", .tests = &.{"Shard: stream.group.dlq_list pages a group's dead letters by limit and after; dlq_requeue and dlq_delete take records or all up to a limit, never both, and a dry_run deletes nothing"} },
    .{ .op = "stream.group.dlq_delete", .field = "all", .tests = &.{"Shard: stream.group.dlq_list pages a group's dead letters by limit and after; dlq_requeue and dlq_delete take records or all up to a limit, never both, and a dry_run deletes nothing"} },
    .{ .op = "stream.group.dlq_delete", .field = "limit", .tests = &.{"Shard: stream.group.dlq_list pages a group's dead letters by limit and after; dlq_requeue and dlq_delete take records or all up to a limit, never both, and a dry_run deletes nothing"} },
    .{ .op = "stream.group.dlq_delete", .field = "dry_run", .tests = &.{"Shard: stream.group.dlq_list pages a group's dead letters by limit and after; dlq_requeue and dlq_delete take records or all up to a limit, never both, and a dry_run deletes nothing"} },
    .{ .op = "queue.peek", .field = "limit", .tests = &.{"Shard: queue.peek shows as many of the next ready messages as its limit asks, and takes none"} },
    .{ .op = "queue.dlq_list", .field = "limit", .tests = &.{"queues: queue.dlq_list pages a queue's dead letters by limit and after; dlq_requeue and dlq_delete take messages or all up to a limit, never both, and a dry_run deletes nothing"} },
    .{ .op = "queue.dlq_list", .field = "after", .tests = &.{ "queues: queue.dlq_list pages a queue's dead letters by limit and after; dlq_requeue and dlq_delete take messages or all up to a limit, never both, and a dry_run deletes nothing", "queues: a dead-letter list's cursor holds its place when the message it names is requeued and dies again, or is deleted, between pages" } },
    .{ .op = "queue.dlq_requeue", .field = "messages", .tests = &.{"queues: queue.dlq_list pages a queue's dead letters by limit and after; dlq_requeue and dlq_delete take messages or all up to a limit, never both, and a dry_run deletes nothing"} },
    .{ .op = "queue.dlq_requeue", .field = "all", .tests = &.{"queues: queue.dlq_list pages a queue's dead letters by limit and after; dlq_requeue and dlq_delete take messages or all up to a limit, never both, and a dry_run deletes nothing"} },
    .{ .op = "queue.dlq_requeue", .field = "limit", .tests = &.{"queues: queue.dlq_list pages a queue's dead letters by limit and after; dlq_requeue and dlq_delete take messages or all up to a limit, never both, and a dry_run deletes nothing"} },
    .{ .op = "queue.dlq_delete", .field = "messages", .tests = &.{"queues: queue.dlq_list pages a queue's dead letters by limit and after; dlq_requeue and dlq_delete take messages or all up to a limit, never both, and a dry_run deletes nothing"} },
    .{ .op = "queue.dlq_delete", .field = "all", .tests = &.{"queues: queue.dlq_list pages a queue's dead letters by limit and after; dlq_requeue and dlq_delete take messages or all up to a limit, never both, and a dry_run deletes nothing"} },
    .{ .op = "queue.dlq_delete", .field = "limit", .tests = &.{"queues: queue.dlq_list pages a queue's dead letters by limit and after; dlq_requeue and dlq_delete take messages or all up to a limit, never both, and a dry_run deletes nothing"} },
    .{ .op = "queue.dlq_delete", .field = "dry_run", .tests = &.{"queues: queue.dlq_list pages a queue's dead letters by limit and after; dlq_requeue and dlq_delete take messages or all up to a limit, never both, and a dry_run deletes nothing"} },
    .{ .op = "queue.dequeue", .field = "consumer", .tests = &.{"queues: a dequeue leases the next ready messages to its consumer under one delivery; a complete naming it removes them, and one naming another delivery or consumer is refused message by message"} },
    .{ .op = "queue.dequeue", .field = "count", .tests = &.{"queues: a dequeue leases the next ready messages to its consumer under one delivery; a complete naming it removes them, and one naming another delivery or consumer is refused message by message"} },
    .{ .op = "queue.dequeue", .field = "lease_ms", .tests = &.{"queues: a dequeue's lease is the one it names, or 30 s; a touch with half of it left or less runs a full lease from then, and one past it finds the message moved on"} },
    .{ .op = "queue.dequeue", .field = "block_ms", .tests = &.{"queues: a dequeue with block_ms 0 answers at once with none; one that waits is answered when a message is enqueued"} },
    .{ .op = "queue.dequeue", .field = "ack", .tests = &.{"queues: a dequeue with ack is answered once its complete applies, so nothing comes back"} },
    .{ .op = "queue.complete", .field = "consumer", .tests = &.{"queues: a dequeue leases the next ready messages to its consumer under one delivery; a complete naming it removes them, and one naming another delivery or consumer is refused message by message"} },
    .{ .op = "queue.complete", .field = "term", .tests = &.{"queues: a dequeue leases the next ready messages to its consumer under one delivery; a complete naming it removes them, and one naming another delivery or consumer is refused message by message"} },
    .{ .op = "queue.complete", .field = "index", .tests = &.{"queues: a dequeue leases the next ready messages to its consumer under one delivery; a complete naming it removes them, and one naming another delivery or consumer is refused message by message"} },
    .{ .op = "queue.complete", .field = "messages", .tests = &.{"queues: a dequeue leases the next ready messages to its consumer under one delivery; a complete naming it removes them, and one naming another delivery or consumer is refused message by message"} },
    .{ .op = "queue.fail", .field = "consumer", .tests = &.{"queues: a fail readies a message again after delay_ms with its error kept, and one with dead dead-letters it"} },
    .{ .op = "queue.fail", .field = "term", .tests = &.{"queues: a fail readies a message again after delay_ms with its error kept, and one with dead dead-letters it"} },
    .{ .op = "queue.fail", .field = "index", .tests = &.{"queues: a fail readies a message again after delay_ms with its error kept, and one with dead dead-letters it"} },
    .{ .op = "queue.fail", .field = "messages", .tests = &.{"queues: a fail readies a message again after delay_ms with its error kept, and one with dead dead-letters it"} },
    .{ .op = "queue.fail", .field = "delay_ms", .tests = &.{"queues: a fail readies a message again after delay_ms with its error kept, and one with dead dead-letters it"} },
    .{ .op = "queue.fail", .field = "dead", .tests = &.{"queues: a fail readies a message again after delay_ms with its error kept, and one with dead dead-letters it"} },
    .{ .op = "queue.fail", .field = "error", .tests = &.{"queues: a fail readies a message again after delay_ms with its error kept, and one with dead dead-letters it"} },
    .{ .op = "queue.touch", .field = "consumer", .tests = &.{"queues: a dequeue's lease is the one it names, or 30 s; a touch with half of it left or less runs a full lease from then, and one past it finds the message moved on"} },
    .{ .op = "queue.touch", .field = "term", .tests = &.{"queues: a dequeue's lease is the one it names, or 30 s; a touch with half of it left or less runs a full lease from then, and one past it finds the message moved on"} },
    .{ .op = "queue.touch", .field = "index", .tests = &.{"queues: a dequeue's lease is the one it names, or 30 s; a touch with half of it left or less runs a full lease from then, and one past it finds the message moved on"} },
    .{ .op = "queue.touch", .field = "messages", .tests = &.{"queues: a dequeue's lease is the one it names, or 30 s; a touch with half of it left or less runs a full lease from then, and one past it finds the message moved on"} },
};

/// The files that bind table ops' functions: where `_ = field;` would
/// drop a decoded field unread.
const handler_files = [_][]const u8{ "src/kv/handler.zig", "src/worker/handler.zig", "src/namespace/handler.zig" };

test "table_run: every request field of every table op has a test" {
    inline for (table.op_table) |o| {
        inline for (o.request.field_list) |f| {
            const listed = for (coverage) |c| {
                if (std.mem.eql(u8, c.op, o.name) and std.mem.eql(u8, c.field, f.name)) break true;
            } else false;
            if (!listed) std.debug.print("{s}.{s} has no test in table_run.coverage\n", .{ o.name, f.name });
            try std.testing.expect(listed);
        }
    }
    // And nothing listed that the table doesn't have.
    for (coverage) |c| {
        const known = inline for (table.op_table) |o| {
            if (std.mem.eql(u8, o.name, c.op)) break fieldIn(o.request.field_list, c.field);
        } else false;
        if (!known) std.debug.print("table_run.coverage lists {s}.{s}, which the table doesn't have\n", .{ c.op, c.field });
        try std.testing.expect(known);
    }
}

fn fieldIn(comptime fields: anytype, name: []const u8) bool {
    inline for (fields) |f| if (std.mem.eql(u8, f.name, name)) return true;
    return false;
}

test "table_run: every test the coverage list names exists" {
    const a = std.testing.allocator;
    const stdx = @import("stdx");
    var sources: std.ArrayListUnmanaged(u8) = .empty;
    defer sources.deinit(a);
    var stack: std.ArrayListUnmanaged([]const u8) = .empty;
    defer {
        for (stack.items) |p| a.free(p);
        stack.deinit(a);
    }
    try stack.append(a, try a.dupe(u8, "src"));
    var i: usize = 0;
    while (i < stack.items.len) : (i += 1) {
        var dir = try stdx.fs.openDir(stack.items[i], .{ .iterate = true });
        defer stdx.fs.closeDir(dir);
        var it = dir.iterate();
        while (try it.next(stdx.io.instance())) |entry| {
            const path = try std.fs.path.join(a, &.{ stack.items[i], entry.name });
            if (entry.kind == .directory) {
                try stack.append(a, path);
                continue;
            }
            defer a.free(path);
            if (!std.mem.endsWith(u8, entry.name, ".zig")) continue;
            const source = try stdx.fs.readFileAlloc(a, path, 4 << 20);
            defer a.free(source);
            try sources.appendSlice(a, source);
        }
    }
    var missing: usize = 0;
    for (coverage) |c| for (c.tests) |name| {
        const decl = try std.fmt.allocPrint(a, "test \"{s}\"", .{name});
        defer a.free(decl);
        if (std.mem.indexOf(u8, sources.items, decl) == null) {
            std.debug.print("table_run.coverage names a test that doesn't exist: \"{s}\"\n", .{name});
            missing += 1;
        }
    };
    try std.testing.expectEqual(@as(usize, 0), missing);
}

test "table_run: no table op's function drops a decoded field with `_ =`" {
    const a = std.testing.allocator;
    const stdx = @import("stdx");
    var found: usize = 0;
    for (handler_files) |path| {
        const source = try stdx.fs.readFileAlloc(a, path, 4 << 20);
        defer a.free(source);
        const dense = try a.alloc(u8, source.len);
        defer a.free(dense);
        var n: usize = 0;
        for (source) |ch| if (!std.ascii.isWhitespace(ch)) {
            dense[n] = ch;
            n += 1;
        };
        inline for (table.op_table) |o| inline for (o.request.field_list) |f| {
            if (std.mem.indexOf(u8, dense[0..n], "_=" ++ f.name ++ ";") != null) {
                std.debug.print("{s} drops {s}'s field {s} with `_ =`; use it, or take it out of the schema\n", .{ path, o.name, f.name });
                found += 1;
            }
        };
    }
    try std.testing.expectEqual(@as(usize, 0), found);
}

test "table_run: a value outside its range is answered with the side it fell on" {
    const R = schema.Record(&.{.{ .name = "lease_ms", .T = schema.Range(u64, 5_000, 43_200_000) }});
    var diag: schema.Diagnostic = .{};
    var body: [8]u8 = undefined;
    var buf: [128]u8 = undefined;
    std.mem.writeInt(u64, &body, 1_000, .little);
    try std.testing.expectError(error.Refused, R.decodeAll(&body, &diag));
    try std.testing.expectEqualStrings("bad request: q.take: lease_ms is out of range (at least 5000)", decodeMessage(&buf, "q.take", diag));
    std.mem.writeInt(u64, &body, 43_200_001, .little);
    try std.testing.expectError(error.Refused, R.decodeAll(&body, &diag));
    try std.testing.expectEqualStrings("bad request: q.take: lease_ms is out of range (at most 43200000)", decodeMessage(&buf, "q.take", diag));
}
