//! Benchmark: what a workflow start costs the shard's thread as it applies.
//!
//! By default, the machines' apply alone: each start is timed by itself,
//! over definitions and inputs of a few bytes and of nearly an entry, with
//! and without search attributes. Then how many such starts one apply pass
//! takes, the apply of a create and of a job's submit, and the parse of one
//! input by itself. It reads no disk.
//!
//! With FLO_BENCH_ENDPOINT (host:port) it instead fills that server's log
//! with FLO_BENCH_STARTS starts (500 unless set) of the largest definition,
//! so its next boot can be timed. Their input is the largest, or a few
//! bytes with FLO_BENCH_INPUT=small. Give that server a start rate that allows it:
//! `[workflows]` start_rate, start_burst, shard_start_rate and
//! shard_start_burst at 1000000.

const std = @import("std");
const src = @import("src");
const stdx = @import("stdx");
const mode = @import("mode.zig");

const contract = src.contract;
const entry_mod = src.storage.ual.entry;
const persistence = src.storage.persistence;
const runs = src.workflow.runs_machine;
const defs = src.workflow.defs_machine;
const client = src.cli_client;

const NS = src.node.router.NamespaceId.default;
/// Starts timed in each case.
const STARTS = 41;
/// An entry less its command, key and fixed fields.
const LARGE = 65_000;
/// A fill's input: the server takes a start of at most `LARGE`, its workflow,
/// version and the rest included.
const FILL = LARGE - 1_000;
/// Attributes a definition may have.
const MOST = 16;

const Allocator = std.mem.Allocator;
const List = std.ArrayList(u8);

const Format = enum { json, yaml };

/// What the attributes read: a small field each (`$.input.x0` on), or all of
/// them the input's one large value (`$.input.k`).
const Reads = enum { fields, large };

/// A definition with `attrs` attributes, grown with steps up to `size`
/// bytes. Each step leads to the next, as a create asks.
fn definition(a: Allocator, format: Format, size: usize, attrs: usize, reads: Reads) ![]u8 {
    var out: List = .empty;
    try out.appendSlice(a, switch (format) {
        .json => "{\"kind\":\"Workflow\",\"name\":\"wf\",\"version\":\"1\",\"search_attributes\":[",
        .yaml => "kind: Workflow\nname: wf\nversion: \"1\"\n",
    });
    if (format == .yaml and attrs > 0) try out.appendSlice(a, "search_attributes:\n");
    for (0..attrs) |i| {
        var fb: [8]u8 = undefined;
        const field = if (reads == .large) "k" else try std.fmt.bufPrint(&fb, "x{d}", .{i});
        switch (format) {
            .json => try out.print(a, "{s}{{\"name\":\"a{d}\",\"from\":\"$.input.{s}\"}}", .{ if (i > 0) "," else "", i, field }),
            .yaml => try out.print(a, "  - name: a{d}\n    from: $.input.{s}\n", .{ i, field }),
        }
    }
    if (format == .json) try out.append(a, ']');

    // One step's text and the end's, at their longest.
    const step_room = 160;
    const steps = (size -| (out.items.len + step_room)) / switch (format) {
        .json => json_step: {
            var b: [step_room]u8 = undefined;
            break :json_step (try std.fmt.bufPrint(&b, JSON_STEP, .{ ",", 0, 1 })).len;
        },
        .yaml => yaml_step: {
            var b: [step_room]u8 = undefined;
            break :yaml_step (try std.fmt.bufPrint(&b, YAML_STEP, .{ 0, 1 })).len;
        },
    };
    const first = if (steps > 0) "s0000" else "flo.Completed";
    switch (format) {
        .json => try out.print(a, ",\"start\":{{\"wait_for_signal\":{{\"type\":\"never\"}},\"transitions\":{{\"success\":\"{s}\"}}}}", .{first}),
        .yaml => try out.print(a, "start:\n  wait_for_signal:\n    type: never\n  transitions:\n    success: {s}\n", .{first}),
    }
    if (steps > 0) try out.appendSlice(a, if (format == .json) ",\"steps\":{" else "steps:\n");
    for (0..steps) |i| switch (format) {
        .json => try out.print(a, JSON_STEP, .{ if (i > 0) "," else "", i, i + 1 }),
        .yaml => try out.print(a, YAML_STEP, .{ i, i + 1 }),
    };
    if (steps > 0) {
        // The last step's target was one past the list.
        var b: [8]u8 = undefined;
        const past = try std.fmt.bufPrint(&b, "s{d:0>4}", .{steps});
        const at = std.mem.lastIndexOf(u8, out.items, past).?;
        try out.replaceRange(a, at, past.len, "flo.Completed");
        if (format == .json) try out.append(a, '}');
    }
    if (format == .json) try out.append(a, '}');
    return out.toOwnedSlice(a);
}

const JSON_STEP = "{s}\"s{d:0>4}\":{{\"wait_for_signal\":{{\"type\":\"never\"}},\"transitions\":{{\"success\":\"s{d:0>4}\"}}}}";
const YAML_STEP = "  s{d:0>4}:\n    wait_for_signal:\n      type: never\n    transitions:\n      success: s{d:0>4}\n";

const Shape = enum {
    /// No list: the fields the attributes read, and nothing else.
    small,
    /// A list of small numbers.
    numbers,
    /// A list of one-key objects.
    objects,
    /// One string, all ASCII.
    text,
    /// One string that starts with a character that isn't.
    text_wide,
};

/// `{"x0":0,...,"x15":15,"k":...}`, its list or string filling it to `size`.
fn inputOf(a: Allocator, shape: Shape, size: usize) ![]u8 {
    var out: List = .empty;
    try out.append(a, '{');
    for (0..MOST) |i| try out.print(a, "{s}\"x{d}\":{d}", .{ if (i > 0) "," else "", i, i });
    const item: []const u8 = switch (shape) {
        .small => "",
        .numbers => "1",
        .objects => "{\"a\":1}",
        .text, .text_wide => "",
    };
    if (shape == .text or shape == .text_wide) {
        try out.appendSlice(a, if (shape == .text) ",\"k\":\"" else ",\"k\":\"\u{e9}");
        try out.appendNTimes(a, 'x', size - out.items.len - 2);
        try out.append(a, '"');
    } else if (item.len > 0) {
        try out.appendSlice(a, ",\"k\":[");
        try out.appendSlice(a, item);
        while (out.items.len + item.len + 3 <= size) {
            try out.append(a, ',');
            try out.appendSlice(a, item);
        }
        try out.append(a, ']');
    }
    try out.append(a, '}');
    return out.toOwnedSlice(a);
}

/// One shard's state: the contract's store and its apply scratch.
const Applier = struct {
    store: contract.store.Store,
    scratch: std.heap.ArenaAllocator,
    index: u64 = 0,
    buf: []u8,
    /// The last entry's payload, what a pass charges for.
    payload: usize = 0,

    fn init(a: Allocator) !Applier {
        var b: Applier = .{ .store = .init(a), .scratch = .init(a), .buf = try a.alloc(u8, persistence.MAX_PERSIST_PAYLOAD) };
        // Its runs' history is sent to this one group's own outbox.
        b.store.place = .{ .group = 0, .count = 1 };
        return b;
    }

    fn deinit(b: *Applier, a: Allocator) void {
        b.store.deinit();
        b.scratch.deinit();
        a.free(b.buf);
    }

    /// The nanoseconds the apply took.
    fn apply(b: *Applier, m: *const contract.machine.Machine, t: entry_mod.EntryType, name: []const u8, value: []const u8) !u64 {
        b.index += 1;
        var kb: [64]u8 = undefined;
        const key = try contract.view.idKey(&kb, NS, name);
        const e = entry_mod.buildCommandEntry(t, entry_mod.Flags.NONE, 1, b.index, b.index * std.time.ns_per_s, NS, key, value, b.buf) orelse return error.EntryTooLarge;
        b.payload = e.payload.len;
        var out: persistence.Result = .{};
        out.reset(&e);
        const at = stdx.time.nanoTimestamp();
        try contract.machine.applyEntry(m, &b.store, &b.scratch, &e, &out);
        const took: u64 = @intCast(stdx.time.nanoTimestamp() - at);
        if (out.refused()) |r| {
            std.debug.print("{t} refused: {s}\n", .{ t, r.refusal.message });
            return error.Refused;
        }
        return took;
    }
};

/// `Shard.applyCost`'s figures for what this times, and a pass's budget.
/// Keep them the same as `src/node/shard.zig`'s, which are private.
const PASS_NS = std.time.ns_per_ms;
fn cost(payload: usize) u64 {
    return 1_400 + payload * 25;
}

const Case = struct { format: Format, def: usize, attrs: usize, input: Shape, reads: Reads = .fields };

fn startCase(a: Allocator, c: Case) !void {
    const def = try definition(a, c.format, c.def, c.attrs, c.reads);
    defer a.free(def);
    const input = try inputOf(a, c.input, LARGE);
    defer a.free(input);
    var b = try Applier.init(a);
    defer b.deinit(a);
    _ = try b.apply(&defs.machine, .workflow_create, "wf", def);

    const vbuf = try a.alloc(u8, persistence.MAX_PERSIST_PAYLOAD);
    defer a.free(vbuf);
    const value = (runs.Start{ .workflow = "wf", .version = "1", .status = .running, .event = "workflow_started", .idem = null, .input = input }).encode(vbuf) orelse return error.EntryTooLarge;
    var times: [STARTS]u64 = undefined;
    for (&times, 0..) |*t, i| {
        var ib: [16]u8 = undefined;
        t.* = b.apply(&runs.machine, .workflow_start, try std.fmt.bufPrint(&ib, "r{d}", .{i}), value) catch |err| {
            // Before the limit, attributes past a record's size don't apply.
            std.debug.print("  {t} {d:>6} B  {d:>3} attributes  input {t:<9} doesn't apply: {t}\n", .{ c.format, def.len, c.attrs, c.input, err });
            return;
        };
    }
    std.mem.sortUnstable(u64, &times, {}, std.sort.asc(u64));
    const p50 = times[STARTS / 2];
    // A pass takes entries until their charge reaches its budget.
    const in_pass = std.math.divCeil(u64, PASS_NS, cost(b.payload)) catch unreachable;
    std.debug.print("  {t} {d:>6} B  {d:>3} attributes  input {t:<9} {d:>6} B  p50 {d:>7} us  max {d:>7} us  scratch {d:>7} KiB  pass of {d:>4}: {d:>8} us\n", .{
        c.format,                         def.len, c.attrs,              c.input, input.len, p50 / 1000, times[STARTS - 1] / 1000,
        b.scratch.queryCapacity() / 1024, in_pass, in_pass * p50 / 1000,
    });
}

/// A job of one source and sink, and one `classify` with rules up to `size`
/// bytes: of what a job may hold, the most text to read per byte.
fn job(a: Allocator, format: Format, size: usize) ![]u8 {
    var out: List = .empty;
    // As a submit logs it: running, a batch of 100 and no home namespace.
    try out.appendSlice(a, "\x00\x64\x00\x00\x00\x00\x00");
    try out.appendSlice(a, switch (format) {
        .json => "{\"kind\":\"Processing\",\"name\":\"j\",\"sources\":[{\"stream\":{\"name\":\"in\"}}],\"sinks\":[{\"stream\":{\"name\":\"out\"}}],\"operators\":[{\"type\":\"classify\",\"rules\":[",
        .yaml => "kind: Processing\nname: j\nsources:\n  - stream:\n      name: in\nsinks:\n  - stream:\n      name: out\noperators:\n  - type: classify\n    rules:\n",
    });
    var i: usize = 0;
    while (i == 0 or out.items.len + 60 < size) : (i += 1) switch (format) {
        .json => try out.appendSlice(a, if (i > 0) "," ++ JSON_RULE else JSON_RULE),
        .yaml => try out.appendSlice(a, "      - condition: not_empty\n        tag: t\n"),
    };
    if (format == .json) try out.appendSlice(a, "]}]}");
    return out.toOwnedSlice(a);
}

const JSON_RULE = "{\"condition\":\"not_empty\",\"tag\":\"t\"}";

/// The apply of an entry that holds a definition, a create or a submit. Its
/// leader reads the definition once more after it, which this doesn't time.
fn definitionCase(a: Allocator, m: *const contract.machine.Machine, t: entry_mod.EntryType, format: Format, value: []const u8) !void {
    var b = try Applier.init(a);
    defer b.deinit(a);
    var times: [STARTS]u64 = undefined;
    for (&times) |*took| took.* = try b.apply(m, t, "d", value);
    std.mem.sortUnstable(u64, &times, {}, std.sort.asc(u64));
    const p50 = times[STARTS / 2];
    const in_pass = std.math.divCeil(u64, PASS_NS, cost(b.payload)) catch unreachable;
    std.debug.print("  {t:<17} {t} {d:>6} B  p50 {d:>7} us  {d:>4} ns a byte  max {d:>7} us  scratch {d:>7} KiB  pass of {d:>4}: {d:>8} us\n", .{
        t, format, value.len, p50 / 1000, p50 / value.len, times[STARTS - 1] / 1000, b.scratch.queryCapacity() / 1024, in_pass, in_pass * p50 / 1000,
    });
}

/// Says so where a job wouldn't parse: it would be stored as failed, and the
/// time be of that.
fn jobCase(a: Allocator, format: Format, size: usize) !void {
    const value = try job(a, format, size);
    defer a.free(value);
    var diag: src.processing.parser.Diagnostic = .{};
    var def = src.processing.parser.parseJobDefinitionWithNamespace(a, value[7..], "", &diag) catch |err| {
        std.debug.print("a job doesn't parse: {s}\n", .{diag.message()});
        return err;
    };
    def.deinit(a);
    try definitionCase(a, &src.processing.sinks_machine.machine, .processing_submit, format, value);
}

/// One parse into a tree, as an attribute's path into the input does.
fn parseCase(a: Allocator, shape: Shape) !void {
    const input = try inputOf(a, shape, LARGE);
    defer a.free(input);
    var times: [STARTS]u64 = undefined;
    var held: usize = 0;
    for (&times) |*t| {
        const at = stdx.time.nanoTimestamp();
        var parsed = try std.json.parseFromSlice(std.json.Value, a, input, .{});
        t.* = @intCast(stdx.time.nanoTimestamp() - at);
        held = parsed.arena.queryCapacity();
        parsed.deinit();
    }
    std.mem.sortUnstable(u64, &times, {}, std.sort.asc(u64));
    std.debug.print("  {t:<9} {d:>6} B  p50 {d:>7} us  max {d:>7} us  tree {d:>7} KiB\n", .{ shape, input.len, times[STARTS / 2] / 1000, times[STARTS - 1] / 1000, held / 1024 });
}

/// Starts the server's log holds for its next boot to replay.
fn fill(a: Allocator, endpoint: []const u8) !void {
    mode.printForClient();
    const starts = if (std.c.getenv("FLO_BENCH_STARTS")) |s| try std.fmt.parseInt(usize, std.mem.span(s), 10) else 500;
    const def = try definition(a, .yaml, LARGE, MOST, .fields);
    defer a.free(def);
    const shape: Shape = if (std.c.getenv("FLO_BENCH_INPUT")) |s| std.meta.stringToEnum(Shape, std.mem.span(s)) orelse return error.Usage else .objects;
    const input = try inputOf(a, shape, FILL);
    defer a.free(input);
    var conn = client.Client.init(a, endpoint);
    defer conn.deinit();
    try conn.connect();
    var created = try client.workflow.create(&conn, "", "wf", def);
    if (created.status != .ok) {
        std.debug.print("create refused: {s}\n", .{created.data});
        return error.NotOk;
    }
    created.deinit();
    for (0..starts) |i| {
        var ib: [16]u8 = undefined;
        var run = try client.workflow.start(&conn, "", "wf", "", input, null, try std.fmt.bufPrint(&ib, "r{d}", .{i}));
        if (run.status != .ok) {
            std.debug.print("start {d} refused: {s}\n", .{ i, run.data });
            return error.NotOk;
        }
        run.deinit();
    }
    std.debug.print("started {d} runs, {d} B of definition, {d} B of input each\n", .{ starts, def.len, input.len });
}

pub fn main() !void {
    const a = std.heap.c_allocator;
    if (std.c.getenv("FLO_BENCH_ENDPOINT")) |e| return fill(a, std.mem.span(e));
    mode.print();

    std.debug.print("\n=== One workflow start's apply ({d} each) ===\n\n", .{STARTS});
    for ([_]Case{
        .{ .format = .yaml, .def = 0, .attrs = 0, .input = .small },
        .{ .format = .yaml, .def = 0, .attrs = 0, .input = .numbers },
        // The definition alone.
        .{ .format = .json, .def = LARGE, .attrs = 0, .input = .small },
        .{ .format = .yaml, .def = LARGE, .attrs = 0, .input = .small },
        .{ .format = .yaml, .def = LARGE, .attrs = MOST, .input = .small },
        // The input alone; before the limit, each attribute parses it again.
        .{ .format = .yaml, .def = 0, .attrs = 1, .input = .numbers },
        .{ .format = .yaml, .def = 0, .attrs = 4, .input = .numbers },
        .{ .format = .yaml, .def = 0, .attrs = MOST, .input = .numbers },
        .{ .format = .yaml, .def = 0, .attrs = 1, .input = .objects },
        .{ .format = .yaml, .def = 0, .attrs = MOST, .input = .objects },
        // Every attribute reads one long string, which none has room for.
        .{ .format = .yaml, .def = 0, .attrs = 1, .input = .text, .reads = .large },
        .{ .format = .yaml, .def = 0, .attrs = MOST, .input = .text, .reads = .large },
        .{ .format = .yaml, .def = 0, .attrs = 1, .input = .text_wide, .reads = .large },
        .{ .format = .yaml, .def = 0, .attrs = MOST, .input = .text_wide, .reads = .large },
        // Both.
        .{ .format = .yaml, .def = LARGE, .attrs = MOST, .input = .numbers },
        .{ .format = .yaml, .def = LARGE, .attrs = MOST, .input = .objects },
    }) |c| try startCase(a, c);

    std.debug.print("\n=== One create's and one submit's apply ({d} each) ===\n\n", .{STARTS});
    for ([_]Format{ .json, .yaml }) |f| for ([_]usize{ 0, LARGE }) |size| {
        const def = try definition(a, f, size, MOST, .fields);
        defer a.free(def);
        try definitionCase(a, &defs.machine, .workflow_create, f, def);
        try jobCase(a, f, size);
    };

    std.debug.print("\n=== One parse of an input ===\n\n", .{});
    for ([_]Shape{ .numbers, .objects, .text, .text_wide }) |s| try parseCase(a, s);
    std.debug.print("\n", .{});
}
