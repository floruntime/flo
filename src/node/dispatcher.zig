//! Table-Driven Dispatcher — opcode → handler lookup
//!
//! Replaces the old 2,900-line `dispatch()` god function with a flat
//! 512-entry function pointer table. Each subsystem (KV, Stream, Queue,
//! etc.) self-registers its handlers at startup.
//!
//! ## Handler Signature
//!
//! ```zig
//! fn handleGet(shard: *anyopaque, conn: *anyopaque, req: proto.Request) void {
//!     const s: *Shard = @ptrCast(@alignCast(shard));
//!     const c: *Connection = @ptrCast(@alignCast(conn));
//!     // ... handle get ...
//! }
//! ```
//!
//! The `*anyopaque` parameters allow testing with mocks. Real handlers
//! cast to `*Shard` and `*Connection` (defined in later phases).
//!
//! ## Pre-Route Hooks
//!
//! Each opcode may have a `PreRouteFn` that computes a routing hash
//! before dispatch. Three modes:
//!
//! | `pre_route` | Return    | Behavior                                  |
//! |-------------|-----------|-------------------------------------------|
//! | null        | —         | System command, runs where it arrives     |
//! | set         | hash      | The shard owning the hash's slot          |
//! | set         | `null`    | Names no key: a walk op walks every shard,|
//! |             |           | any other op runs on group 0 (shard 0)    |
//!
//! ## Registration
//!
//! ```zig
//! pub fn registerHandlers(d: *Dispatcher) void {
//!     d.register(.kv_get, handleGet);
//!     d.register(.kv_put, handlePut);
//!     d.registerRange(0x30, 0x3F, handleKvRange);  // bulk range
//! }
//! ```

const std = @import("std");
const proto = @import("../protocol/proto.zig");
const run_mod = @import("run.zig");
const table = @import("../protocol/table.zig");
const shard_walker_mod = @import("shard_walker.zig");

/// ShardWalker specialized for name-list operations (ts_list, stream_list, etc.).
/// All list/scan walk opcodes return `[]const u8` names.
pub const NameWalker = shard_walker_mod.ShardWalker([]const u8);
pub const WalkNamespace = shard_walker_mod.Namespace;
pub const scanScratch = shard_walker_mod.scanScratch;
pub const takeScanShort = shard_walker_mod.takeScanShort;
pub const noteScanShort = shard_walker_mod.noteScanShort;

// ═══════════════════════════════════════════════════════════════════════════════
// Types
// ═══════════════════════════════════════════════════════════════════════════════

/// Handler function — dispatched for a matched opcode.
///
/// Parameters are `*anyopaque` to allow mock testing. Real handlers
/// cast to `*Shard` and `*Connection`.
pub const HandlerFn = *const fn (shard: *anyopaque, conn: *anyopaque, req: proto.Request) void;

/// Pre-route function — computes routing hash for a request.
/// Returns `null` to trigger ShardWalker (multi-shard scan).
pub const PreRouteFn = *const fn (req: proto.Request) ?u64;

/// The shard a request must run on whatever its key, or null to route it
/// by key: a request inside a transaction runs where the transaction lives.
pub const ShardRouteFn = *const fn (req: proto.Request) ?u16;

/// Error callback — invoked when no handler is registered for an opcode.
pub const ErrorFn = *const fn (shard: *anyopaque, conn: *anyopaque, request_id: u64, op_code: u16) void;

// ═══════════════════════════════════════════════════════════════════════════════
// Dispatcher
// ═══════════════════════════════════════════════════════════════════════════════

/// Whether an opcode writes: what a node that does not lead the group
/// forwards to the leader. Hybrids count as writes — a blocking dequeue
/// acks what it takes, a group read commits its cursor, and a transaction
/// buffers on the node that runs it — so the whole exchange happens where
/// the log is written.
/// A hand-coded read the leader answers: what it reads lives only in the
/// leader's memory. Table ops say so as `at_leader`.
pub fn opReadsAtLeader(op: proto.OpCode) bool {
    return switch (op) {
        .stream_group_info, .stream_group_pending => true,
        // What a job's pipelines wait for, and the records they skipped,
        // only the leader running them knows.
        .processing_status => true,
        else => false,
    };
}

pub fn opWrites(op: proto.OpCode) bool {
    return switch (op) {
        // Membership changes are made by the leader; a follower carries
        // them there like any write.
        .cluster_promote, .cluster_remove, .cluster_repair_skip => true,
        .stream_append, .stream_trim, .stream_create, .stream_alter, .stream_delete => true,
        .stream_group_create, .stream_group_read, .stream_group_ack, .stream_group_nack, .stream_group_touch, .stream_group_delete => true,
        // Members and pending entries live in the leader's memory alone:
        // a follower would answer none.
        .queue_enqueue, .queue_dequeue, .queue_complete, .queue_fail, .queue_touch, .queue_dlq_delete, .queue_dlq_requeue, .queue_purge => true,
        .ts_write, .ts_delete, .ts_retention => true,
        .action_register, .action_invoke, .action_delete, .action_complete, .action_fail, .action_touch => true,
        // A worker's await claims a run, and claims live in the leader's
        // memory: run on a follower it would hand out the follower's copy.
        .action_await => true,
        .worker_register, .worker_heartbeat, .worker_deregister, .worker_drain => true,
        .workflow_create, .workflow_start, .workflow_signal, .workflow_cancel, .workflow_disable, .workflow_enable => true,
        .processing_submit, .processing_stop, .processing_cancel => true,
        else => false,
    };
}

/// Whether a write can bring a namespace's first data into being, and so
/// may create the namespace. The other writes act on data that must
/// already exist, and create no namespace. A table op says so itself.
pub fn opCreates(op: proto.OpCode) bool {
    if (table.isOp(@backingInt(op))) return table.creates(@backingInt(op));
    return switch (op) {
        .stream_append, .stream_create, .stream_group_create => true,
        .queue_enqueue => true,
        .ts_write => true,
        .action_register, .action_invoke => true,
        .worker_register => true,
        .workflow_create, .workflow_start => true,
        .processing_submit => true,
        else => false,
    };
}

pub const Dispatcher = struct {
    /// Handler lookup table — indexed by OpCode (u16, capped at MAX_OPCODES).
    handlers: [proto.MAX_OPCODES]?HandlerFn,

    /// Pre-route hooks — indexed by OpCode (u16).
    pre_route: [proto.MAX_OPCODES]?PreRouteFn,

    /// Shard pins — indexed by OpCode (u16); consulted before `pre_route`.
    shard_route: [proto.MAX_OPCODES]?ShardRouteFn,

    /// ShardWalker local-scan functions — indexed by OpCode (u16).
    /// Set for opcodes that need cross-shard walking (list/scan).
    /// Matches `NameWalker.LocalScanFn` signature.
    walk_fn: [proto.MAX_OPCODES]?NameWalker.LocalScanFn,
    /// The walk's scan pages itself by its own cursor (`ShardWalker.initPaged`),
    /// rather than by an offset the walker keeps.
    walk_paged: [proto.MAX_OPCODES]bool,

    /// Each walk op's scan context: this shard's own, never another's. A
    /// walk asks the other shards for their pages.
    walk_context: [proto.MAX_OPCODES]?*anyopaque,
    /// A walk op's entries for one page, written from its scan context,
    /// when its family writes them; without one an entry is the name alone.
    walk_entry: [proto.MAX_OPCODES]?WalkEntriesFn,

    /// Error callback for unknown opcodes.
    on_error: ?ErrorFn,

    /// Number of registered handlers (for diagnostics).
    handler_count: u16,

    /// Initialize with empty tables.
    pub fn init() Dispatcher {
        return .{
            .handlers = @as([proto.MAX_OPCODES]?HandlerFn, @splat(null)),
            .pre_route = @as([proto.MAX_OPCODES]?PreRouteFn, @splat(null)),
            .shard_route = @as([proto.MAX_OPCODES]?ShardRouteFn, @splat(null)),
            .walk_fn = @as([proto.MAX_OPCODES]?NameWalker.LocalScanFn, @splat(null)),
            .walk_paged = @splat(false),
            .walk_context = @as([proto.MAX_OPCODES]?*anyopaque, @splat(null)),
            .walk_entry = @splat(null),
            .on_error = null,
            .handler_count = 0,
        };
    }

    // ─── Registration ────────────────────────────────────────────────────

    /// Register a handler for a single opcode.
    pub fn register(self: *Dispatcher, opcode: proto.OpCode, handler: HandlerFn) void {
        self.registerWithRoute(opcode, handler, null);
    }

    /// Register a handler with an optional pre-route hook.
    pub fn registerWithRoute(self: *Dispatcher, opcode: proto.OpCode, handler: HandlerFn, pre_route_fn: ?PreRouteFn) void {
        const idx = @backingInt(opcode);
        if (self.handlers[idx] == null) {
            self.handler_count += 1;
        }
        self.handlers[idx] = handler;
        self.pre_route[idx] = pre_route_fn;
    }

    /// Pin `opcode`'s requests to the shard `route` names, when it names one.
    pub fn setShardRoute(self: *Dispatcher, opcode: proto.OpCode, route: ShardRouteFn) void {
        self.shard_route[@backingInt(opcode)] = route;
    }

    /// Register a walk (list/scan) opcode — handler + ShardWalker local-scan function.
    /// The handler is used as fallback for single-shard mode (no walk context set).
    /// With its context set, Shard.executeWalk() asks every shard's scan_fn.
    pub fn registerWalk(self: *Dispatcher, opcode: proto.OpCode, handler: HandlerFn, scan_fn: NameWalker.LocalScanFn) void {
        const idx = @backingInt(opcode);
        if (self.handlers[idx] == null) {
            self.handler_count += 1;
        }
        self.handlers[idx] = handler;
        self.walk_fn[idx] = scan_fn;
        // Another scan's entry would read its own context.
        self.walk_entry[idx] = null;
        // pre_route stays null — walk opcodes have no hash routing
    }

    /// A page's entries in a walk op's answer, one per name, read from the
    /// op's scan context in one go: each appended to `out`, its end in
    /// `ends`. An empty one for a name with no entry.
    pub const WalkEntriesFn = *const fn (context: *anyopaque, ns: WalkNamespace, names: []const []const u8, allocator: std.mem.Allocator, out: *std.ArrayList(u8), ends: *std.ArrayList(u32)) error{OutOfMemory}!void;

    /// Set how a walk op's family writes its entries. `registerWalk` clears
    /// it, since another scan's entries would read its own context, so it
    /// comes after.
    pub fn setWalkEntries(self: *Dispatcher, opcode: proto.OpCode, entries: WalkEntriesFn) void {
        std.debug.assert(self.walk_fn[@backingInt(opcode)] != null);
        self.walk_entry[@backingInt(opcode)] = entries;
    }

    /// `registerWalk` for a scan that pages itself by its own cursor.
    pub fn registerPagedWalk(self: *Dispatcher, opcode: proto.OpCode, handler: HandlerFn, scan_fn: NameWalker.LocalScanFn) void {
        self.registerWalk(opcode, handler, scan_fn);
        self.walk_paged[@backingInt(opcode)] = true;
    }

    /// The walker for `op`'s scan, over `shard_count` shards.
    pub fn walker(self: *const Dispatcher, op: u16, shard_count: u16) ?NameWalker {
        if (op >= proto.MAX_OPCODES) return null;
        const scan = self.walk_fn[op] orelse return null;
        return if (self.walk_paged[op]) NameWalker.initPaged(scan, shard_count) else NameWalker.init(scan, shard_count);
    }

    /// Register a walk opcode with a pre-route hook for dual-path routing.
    /// When pre_route returns a hash → single-shard dispatch via handler.
    /// When pre_route returns null → multi-shard walk via scan_fn.
    pub fn registerWalkWithRoute(self: *Dispatcher, opcode: proto.OpCode, handler: HandlerFn, scan_fn: NameWalker.LocalScanFn, pre_route_fn: PreRouteFn) void {
        const idx = @backingInt(opcode);
        if (self.handlers[idx] == null) {
            self.handler_count += 1;
        }
        self.handlers[idx] = handler;
        self.walk_fn[idx] = scan_fn;
        self.pre_route[idx] = pre_route_fn;
    }

    /// Set a walk op's scan context: this shard's own state for it.
    pub fn setWalkContext(self: *Dispatcher, opcode: proto.OpCode, context: *anyopaque) void {
        self.walk_context[@backingInt(opcode)] = context;
    }

    /// Check if an opcode is a walk (list/scan) operation.
    pub fn isWalkOp(self: *const Dispatcher, op_code: u16) bool {
        if (op_code >= proto.MAX_OPCODES) return false;
        return self.walk_fn[op_code] != null;
    }

    /// A walk op with no walk context, if any: on a node of several shards
    /// it would list the connection's shard alone.
    pub fn unwiredWalk(self: *const Dispatcher) ?u16 {
        for (self.walk_fn, self.walk_context, 0..) |scan, context, op| {
            if (scan != null and context == null) return @intCast(op);
        }
        return null;
    }

    /// Register a handler for a contiguous range of opcode values [lo, hi] inclusive.
    pub fn registerRange(self: *Dispatcher, lo: u16, hi: u16, handler: HandlerFn) void {
        var i: u16 = lo;
        while (i <= hi) : (i += 1) {
            if (self.handlers[@intCast(i)] == null) {
                self.handler_count += 1;
            }
            self.handlers[@intCast(i)] = handler;
        }
    }

    /// Set the error handler for unrecognized opcodes.
    pub fn setErrorHandler(self: *Dispatcher, err_fn: ErrorFn) void {
        self.on_error = err_fn;
    }

    // ─── Dispatch ────────────────────────────────────────────────────────

    /// Dispatch a request to the registered handler, given the proof
    /// `run.authorize` gave for it.
    ///
    /// If no handler is registered, invokes the error callback (if set).
    pub fn dispatch(self: *const Dispatcher, auth: run_mod.Authorized, shard: *anyopaque, conn: *anyopaque, req: proto.Request) void {
        const idx = req.header.op_code;
        std.debug.assert(auth.op == idx);
        if (idx >= proto.MAX_OPCODES) {
            if (self.on_error) |err_fn| err_fn(shard, conn, req.header.request_id, idx);
            return;
        }
        if (self.handlers[idx]) |handler| {
            handler(shard, conn, req);
        } else if (self.on_error) |err_fn| {
            err_fn(shard, conn, req.header.request_id, idx);
        }
    }

    /// Whether `op` has a handler: an op code past the table has none.
    pub fn serves(self: *const Dispatcher, op: u16) bool {
        return op < proto.MAX_OPCODES and self.handlers[op] != null;
    }

    /// Check if an opcode has a registered handler.
    pub fn hasHandler(self: *const Dispatcher, opcode: proto.OpCode) bool {
        return self.handlers[@backingInt(opcode)] != null;
    }

    /// Get the pre-route function for an opcode (if any).
    pub fn getPreRoute(self: *const Dispatcher, opcode: proto.OpCode) ?PreRouteFn {
        return self.pre_route[@backingInt(opcode)];
    }

    /// Unregister a handler (for testing).
    pub fn unregister(self: *Dispatcher, opcode: proto.OpCode) void {
        const idx = @backingInt(opcode);
        if (self.handlers[idx] != null) {
            self.handlers[idx] = null;
            self.pre_route[idx] = null;
            self.shard_route[idx] = null;
            self.walk_fn[idx] = null;
            self.walk_paged[idx] = false;
            self.walk_context[idx] = null;
            self.walk_entry[idx] = null;
            self.handler_count -= 1;
        }
    }
};

// ═══════════════════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════════════════

// Test helpers — mock Shard/Connection as simple counters
const TestContext = struct {
    dispatch_count: u32 = 0,
    last_opcode: u16 = 0,
    error_count: u32 = 0,
    last_error_opcode: u16 = 0,
};

fn mockHandler(shard: *anyopaque, _: *anyopaque, req: proto.Request) void {
    const ctx: *TestContext = @ptrCast(@alignCast(shard));
    ctx.dispatch_count += 1;
    ctx.last_opcode = req.header.op_code;
}

fn mockHandler2(shard: *anyopaque, _: *anyopaque, req: proto.Request) void {
    const ctx: *TestContext = @ptrCast(@alignCast(shard));
    ctx.dispatch_count += 10; // distinguishable from mockHandler
    ctx.last_opcode = req.header.op_code;
}

fn mockErrorHandler(_: *anyopaque, conn: *anyopaque, _: u64, op_code: u16) void {
    const ctx: *TestContext = @ptrCast(@alignCast(conn));
    ctx.error_count += 1;
    ctx.last_error_opcode = op_code;
}

fn testAuth(req: proto.Request) run_mod.Authorized {
    return run_mod.authorize(.nobody, .client, .yes, req).ok;
}

fn makeRequest(opcode: proto.OpCode) proto.Request {
    const header = proto.RequestHeader.init(opcode, 42);
    return .{
        .header = header,
        .namespace = "",
        .key = "",
        .value = "",
    };
}

test "Dispatcher: a hand-coded op goes to the leader exactly when its class writes" {
    // Routing and authorization must agree: an op classed as a write that
    // ran on a follower would answer from a stale copy, and one routed as
    // a write but classed as a read would let a reader key write.
    @setEvalBranchQuota(100_000);
    const op_class = @import("../protocol/op_class.zig");
    // Removed ops: refused by name wherever they arrive.
    const removed = [_]proto.OpCode{ .stream_group_join, .stream_group_leave, .stream_group_claim, .stream_group_configure_sweeper };
    inline for (@typeInfo(proto.OpCode).@"enum".field_names) |name| {
        const op = @field(proto.OpCode, name);
        const code = @backingInt(op);
        if (comptime table.isOp(code)) continue;
        if (comptime std.mem.indexOfScalar(proto.OpCode, &removed, op) != null) continue;
        const class = op_class.of(code).?.class;
        const writes = @import("../protocol/ops.zig").classWrites(class);
        std.testing.expectEqual(writes, opWrites(op)) catch |err| {
            std.debug.print("op {s}: classed {s}, opWrites says {}\n", .{ name, @tagName(class), opWrites(op) });
            return err;
        };
        if (opReadsAtLeader(op)) try std.testing.expectEqual(op_class.Class.read, class);
    }
}

test "Dispatcher: a job's status is read at its leader, which alone knows what its pipelines wait for" {
    try std.testing.expect(opReadsAtLeader(.processing_status));
    try std.testing.expect(!opWrites(.processing_status));
}

test "Dispatcher: init empty" {
    const d = Dispatcher.init();
    try std.testing.expectEqual(@as(u16, 0), d.handler_count);
    try std.testing.expect(!d.hasHandler(.ping));
    try std.testing.expect(!d.hasHandler(.kv_get));
}

test "Dispatcher: register and dispatch single opcode" {
    var d = Dispatcher.init();
    d.register(.ping, mockHandler);

    try std.testing.expect(d.hasHandler(.ping));
    try std.testing.expectEqual(@as(u16, 1), d.handler_count);

    var ctx = TestContext{};
    d.dispatch(testAuth(makeRequest(.ping)), @ptrCast(&ctx), @ptrCast(&ctx), makeRequest(.ping));
    try std.testing.expectEqual(@as(u32, 1), ctx.dispatch_count);
    try std.testing.expectEqual(@backingInt(proto.OpCode.ping), ctx.last_opcode);
}

test "Dispatcher: unrecognized opcode calls error handler" {
    var d = Dispatcher.init();
    d.setErrorHandler(mockErrorHandler);

    var ctx = TestContext{};
    // kv_get not registered
    d.dispatch(testAuth(makeRequest(.kv_get)), @ptrCast(&ctx), @ptrCast(&ctx), makeRequest(.kv_get));
    try std.testing.expectEqual(@as(u32, 0), ctx.dispatch_count);
    try std.testing.expectEqual(@as(u32, 1), ctx.error_count);
    try std.testing.expectEqual(@backingInt(proto.OpCode.kv_get), ctx.last_error_opcode);
}

test "Dispatcher: an opcode past the table calls the error handler" {
    var d = Dispatcher.init();
    d.setErrorHandler(mockErrorHandler);
    var ctx = TestContext{};
    var req = makeRequest(.kv_get);
    req.header.op_code = 0xFFFF;
    d.dispatch(testAuth(req), @ptrCast(&ctx), @ptrCast(&ctx), req);
    try std.testing.expectEqual(@as(u32, 1), ctx.error_count);
    try std.testing.expectEqual(@as(u16, 0xFFFF), ctx.last_error_opcode);
}

test "Dispatcher: unrecognized opcode without error handler is silent" {
    const d = Dispatcher.init();
    var ctx = TestContext{};
    // Should not crash
    d.dispatch(testAuth(makeRequest(.kv_get)), @ptrCast(&ctx), @ptrCast(&ctx), makeRequest(.kv_get));
    try std.testing.expectEqual(@as(u32, 0), ctx.dispatch_count);
}

test "Dispatcher: register range" {
    var d = Dispatcher.init();
    // KV opcodes: 0x100–0x10F (16 slots after u16 opcode remapping)
    d.registerRange(0x100, 0x10F, mockHandler);

    try std.testing.expectEqual(@as(u16, 16), d.handler_count);
    try std.testing.expect(d.hasHandler(.kv_get));
    try std.testing.expect(d.hasHandler(.kv_put));

    var ctx = TestContext{};
    d.dispatch(testAuth(makeRequest(.kv_get)), @ptrCast(&ctx), @ptrCast(&ctx), makeRequest(.kv_get));
    try std.testing.expectEqual(@as(u32, 1), ctx.dispatch_count);
}

test "Dispatcher: multiple handlers don't interfere" {
    var d = Dispatcher.init();
    d.register(.ping, mockHandler);
    d.register(.kv_get, mockHandler2);

    var ctx = TestContext{};
    d.dispatch(testAuth(makeRequest(.ping)), @ptrCast(&ctx), @ptrCast(&ctx), makeRequest(.ping));
    try std.testing.expectEqual(@as(u32, 1), ctx.dispatch_count); // +1

    d.dispatch(testAuth(makeRequest(.kv_get)), @ptrCast(&ctx), @ptrCast(&ctx), makeRequest(.kv_get));
    try std.testing.expectEqual(@as(u32, 11), ctx.dispatch_count); // +10
}

test "Dispatcher: unregister" {
    var d = Dispatcher.init();
    d.register(.ping, mockHandler);
    try std.testing.expect(d.hasHandler(.ping));
    try std.testing.expectEqual(@as(u16, 1), d.handler_count);

    d.unregister(.ping);
    try std.testing.expect(!d.hasHandler(.ping));
    try std.testing.expectEqual(@as(u16, 0), d.handler_count);
}

test "Dispatcher: pre-route hook" {
    var d = Dispatcher.init();

    const preRoute = struct {
        fn preFn(req: proto.Request) ?u64 {
            _ = req;
            return 12345; // deterministic hash
        }
    }.preFn;

    d.registerWithRoute(.kv_get, mockHandler, preRoute);

    const prf = d.getPreRoute(.kv_get);
    try std.testing.expect(prf != null);

    const hash = prf.?(makeRequest(.kv_get));
    try std.testing.expectEqual(@as(?u64, 12345), hash);
}

test "Dispatcher: pre-route null means shard walker" {
    var d = Dispatcher.init();

    const preRoute = struct {
        fn preFn(_: proto.Request) ?u64 {
            return null; // scan → shard walker
        }
    }.preFn;

    d.registerWithRoute(.kv_scan, mockHandler, preRoute);

    const prf = d.getPreRoute(.kv_scan);
    try std.testing.expect(prf != null);

    const hash = prf.?(makeRequest(.kv_scan));
    try std.testing.expectEqual(@as(?u64, null), hash);
}
