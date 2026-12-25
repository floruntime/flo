//! JSONPath Resolver for Workflow Step Inputs
//!
//! Resolves expressions like:
//! - `$.input` - Raw workflow input
//! - `$.input.customer_id` - Nested field from workflow input
//! - `$.steps.{name}.output` - Previous step's output
//! - `$.steps.{name}.output.email` - Nested field from step output
//! - `$.flo.timestamp` - The time the caller gives: an entry's stamp at
//!   apply, the leader's time when it builds an entry. So one run sees up to
//!   three numbers: a search attribute takes the start entry's stamp
//!   (`runs_machine.zig` searchAttributes); a step's input takes the leader's
//!   clock as it advances the run (`handler.zig` advanceCopy); a run's output
//!   takes the leader's clock again as it proposes the step (`handler.zig`
//!   proposeStep). Neither leader-side time is the step entry's own stamp.
//! - `$.flo.run_id` - Current run identifier
//!
//! JSON read or built here nests at most `json_depth.MAX_DEPTH` levels.

const std = @import("std");
const mem = std.mem;
const Allocator = mem.Allocator;
const json_depth = @import("../util/json_depth.zig");
const names = @import("../protocol/names.zig");

const types = @import("types.zig");
const StepOutput = types.StepOutput;

// =============================================================================
// Paths and sources: finding a value apart from writing it
// =============================================================================

/// A path as a definition writes it, checked once. Its slices are the text's.
pub const Path = union(enum) {
    /// `$.input`, or a field of it.
    input: ?[]const u8,
    /// `$.steps.{name}.output`, or a field of it.
    output: struct { step: []const u8, field: ?[]const u8 },
    /// `$.steps.{name}.outcome`.
    outcome: []const u8,
    /// `$.flo.run_id`.
    run_id,
    /// `$.flo.timestamp`.
    timestamp,

    /// Null for a text that names nothing a run ever has.
    pub fn parse(text: []const u8) ?Path {
        if (!mem.startsWith(u8, text, "$.")) return null;
        const rest = text[2..];
        if (mem.eql(u8, rest, "flo.run_id")) return .run_id;
        if (mem.eql(u8, rest, "flo.timestamp")) return .timestamp;
        if (fieldOf(rest, "input")) |f| return .{ .input = f.field };
        if (!mem.startsWith(u8, rest, "steps.")) return null;
        const of_step = rest["steps.".len..];
        const dot = mem.indexOfScalar(u8, of_step, '.') orelse return null;
        const what = of_step[dot + 1 ..];
        if (dot == 0) return null;
        if (mem.eql(u8, what, "outcome")) return .{ .outcome = of_step[0..dot] };
        const f = fieldOf(what, "output") orelse return null;
        return .{ .output = .{ .step = of_step[0..dot], .field = f.field } };
    }

    /// `text` as `whole` or a field of it; null if it is neither.
    fn fieldOf(text: []const u8, whole: []const u8) ?struct { field: ?[]const u8 } {
        if (!mem.startsWith(u8, text, whole)) return null;
        const rest = text[whole.len..];
        if (rest.len == 0) return .{ .field = null };
        if (rest[0] != '.' or rest.len == 1) return null;
        return .{ .field = rest[1..] };
    }
};

/// A JSON text its paths look into: parsed at most once, by the first that
/// needs it, into its caller's arena. A text that can't be read is remembered
/// as that, so many paths into it cost one parse too.
///
/// Numbers keep the text they were written as: read as a float, `1e308` is
/// written back as 309 digits. So no value found is written longer than it
/// stands in the text.
pub const Source = struct {
    arena: Allocator,
    text: []const u8,
    state: union(enum) { unread, tree: std.json.Value, unreadable: Unreadable } = .unread,

    /// Texts parsed on this thread, for tests to count.
    pub threadlocal var parses: usize = 0;

    /// `field` of the text, dot by dot, or with none the text's own bytes.
    /// An empty text holds nothing. Short of memory is an error, never one
    /// of the answers: at apply, an answer is stored, and must be the same
    /// on every replica.
    pub fn find(s: *Source, field: ?[]const u8) error{OutOfMemory}!Found {
        if (s.text.len == 0) return .nothing;
        if (s.state == .unread) try s.read();
        var at = switch (s.state) {
            .unread => unreachable,
            .unreadable => |why| return .{ .unreadable = why },
            .tree => |t| t,
        };
        var rest = field orelse return .{ .bytes = s.text };
        while (rest.len > 0) {
            const end = mem.indexOfScalar(u8, rest, '.') orelse rest.len;
            if (at != .object) return .nothing;
            at = at.object.get(rest[0..end]) orelse return .nothing;
            rest = rest[@min(end + 1, rest.len)..];
        }
        return .{ .node = at };
    }

    fn read(s: *Source) error{OutOfMemory}!void {
        if (!json_depth.within(s.text)) {
            s.state = .{ .unreadable = .too_deep };
            return;
        }
        parses += 1;
        s.state = if (std.json.parseFromSliceLeaky(std.json.Value, s.arena, s.text, .{ .parse_numbers = false })) |tree|
            .{ .tree = tree }
        else |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            error.DuplicateField => .{ .unreadable = .repeated_key },
            else => .{ .unreadable = .not_json },
        };
    }
};

/// Why a text can't be looked into.
pub const Unreadable = enum {
    not_json,
    repeated_key,
    too_deep,

    /// What is wrong with it, after the text's name: "the input ...".
    pub fn says(u: Unreadable) []const u8 {
        return switch (u) {
            .not_json => "isn't JSON",
            .repeated_key => "repeats a key",
            .too_deep => std.fmt.comptimePrint("nests past {d} levels", .{json_depth.MAX_DEPTH}),
        };
    }
};

/// What a path found. The caller writes it, into a buffer it sizes: running
/// out of room is then never taken for running out of memory.
pub const Found = union(enum) {
    /// A value in a source's tree.
    node: std.json.Value,
    /// JSON as it stands.
    bytes: []const u8,
    /// Text that goes in quoted.
    text: []const u8,
    int: i64,
    nothing,
    unreadable: Unreadable,

    /// Values this thread began to write, for tests to count.
    pub threadlocal var writes: usize = 0;

    /// Writes it as JSON: `null` where nothing was found or can be read.
    pub fn write(f: Found, w: *std.Io.Writer) std.Io.Writer.Error!void {
        writes += 1;
        switch (f) {
            .node => |v| try std.json.Stringify.value(v, .{}, w),
            .bytes => |b| try w.writeAll(b),
            .text => |t| try std.json.Stringify.encodeJsonString(t, .{}, w),
            .int => |i| try w.print("{d}", .{i}),
            .nothing, .unreadable => try w.writeAll("null"),
        }
    }

    /// Whether it is sure to take more than `room` bytes written, without
    /// reading a string: `write` reads a long one to its end before it finds
    /// a small buffer full. False doesn't say that it fits.
    pub fn outgrows(f: Found, room: usize) bool {
        var left = room;
        return switch (f) {
            .node => |v| !takeLeast(v, &left),
            .bytes => |b| b.len > room,
            .text => |t| t.len + 2 > room,
            .int, .nothing, .unreadable => false,
        };
    }

    /// Takes from `left` the least `v` is written in, nothing in its strings
    /// escaped; false, and it stops, once that is more than is left.
    fn takeLeast(v: std.json.Value, left: *usize) bool {
        switch (v) {
            .null => return take(left, "null".len),
            .bool => |b| return take(left, if (b) "true".len else "false".len),
            .integer, .float => return take(left, 1),
            .number_string => |n| return take(left, n.len),
            .string => |s| return take(left, s.len + 2),
            .array => |a| {
                if (!take(left, 2 + (a.items.len -| 1))) return false;
                for (a.items) |x| if (!takeLeast(x, left)) return false;
            },
            .object => |o| {
                if (!take(left, 2 + (o.count() -| 1))) return false;
                var it = o.iterator();
                while (it.next()) |e| {
                    if (!take(left, e.key_ptr.len + "\"\":".len)) return false;
                    if (!takeLeast(e.value_ptr.*, left)) return false;
                }
            },
        }
        return true;
    }

    fn take(left: *usize, n: usize) bool {
        if (n > left.*) return false;
        left.* -= n;
        return true;
    }
};

// =============================================================================
// Mappings: a step's input or a run's output, built from what a run has
// =============================================================================

/// What a run has for its paths to read.
pub const Docs = struct {
    input: []const u8,
    outputs: []const StepOutput,
    run_id: []const u8,
    /// What `$.flo.timestamp` is: its caller's, never a clock read here.
    timestamp_ms: i64,

    /// The place of the documents: the run's input, then each step's output.
    const NONE = std.math.maxInt(u32);

    fn text(d: *const Docs, doc: u32) []const u8 {
        return if (doc == 0) d.input else d.outputs[doc - 1].output;
    }
};

/// Why a mapping gives nothing. Its slices live as long as the arena the
/// mapping was read into.
pub const Refused = struct {
    why: Why,
    /// The path to blame, when it is one's.
    path: []const u8 = "",

    pub const Why = union(enum) {
        /// The mapping itself.
        mapping: Unreadable,
        /// What the path reads.
        document: Unreadable,
        /// The path names nothing a run ever has.
        path,
        too_large,
        too_deep,
    };

    /// A path as far as it is said.
    const PATH_SHOWN = 256;

    /// What is wrong, never with a value in it. `limit` is what `build` had.
    pub fn say(r: Refused, w: *std.Io.Writer, limit: usize) std.Io.Writer.Error!void {
        switch (r.why) {
            .mapping => |u| return w.print("the mapping {s}", .{u.says()}),
            .too_large => return w.print("it is over {d} bytes, the most there is room for", .{limit}),
            .too_deep => try w.print("it nests past {d} levels", .{json_depth.MAX_DEPTH}),
            .document => |u| try w.print("what a path reads {s}", .{u.says()}),
            .path => try w.writeAll("a string that starts with \"$.\" is read as a path, and no run has this one"),
        }
        if (r.path.len == 0) return;
        // Last: escaped, it may be cut by the room there is.
        try w.print(": {f}{s}", .{ names.escaped(r.path[0..@min(r.path.len, PATH_SHOWN)]), if (r.path.len > PATH_SHOWN) "..." else "" });
    }
};

/// Whether a string in a mapping stands for a path's value.
fn isPath(text: []const u8) bool {
    return text.len > 2 and mem.startsWith(u8, text, "$.");
}

/// Whether building from `text` reads anything, itself included.
pub fn reads(text: []const u8) bool {
    return mem.indexOf(u8, text, "$.") != null;
}

/// A mapping read and its paths placed, none of its documents parsed yet:
/// `read_bytes` says what building it costs before it is built.
///
/// Built one document at a time, each parsed once and dropped before the
/// next, so its memory is two trees and two buffers of the limit however
/// many paths and documents there are.
pub const Mapping = struct {
    arena: Allocator,
    docs: Docs,
    tree: std.json.Value,
    refs: []Ref,
    /// The mapping's length and that of each document it reads.
    read_bytes: usize,

    const Ref = struct {
        path: Path,
        text: []const u8,
        doc: u32,
        /// The containers around it.
        depth: u16,
        at: usize = 0,
        len: usize = 0,
    };

    pub const Opened = union(enum) {
        /// It names no path: used as it stands, JSON or not.
        as_is,
        mapping: Mapping,
        refused: Refused,
    };

    /// `arena` is the caller's to drop, once done with the answer.
    pub fn open(arena: Allocator, text: []const u8, docs: Docs) error{OutOfMemory}!Opened {
        if (!json_depth.within(text)) return .{ .refused = .{ .why = .{ .mapping = .too_deep } } };
        if (!reads(text)) return .as_is;
        var source: Source = .{ .arena = arena, .text = text };
        const tree = switch (try source.find("")) {
            .node => |t| t,
            .unreadable => |u| return .{ .refused = .{ .why = .{ .mapping = u } } },
            else => unreachable, // a text that isn't empty, read to its top
        };
        var refs: std.ArrayListUnmanaged(Ref) = .empty;
        if (try collect(arena, &refs, tree, 0)) |bad| return .{ .refused = .{ .why = .path, .path = bad } };

        var by_name: std.StringHashMapUnmanaged(u32) = .empty;
        for (refs.items) |r| if (r.path == .output or r.path == .outcome) {
            for (docs.outputs, 1..) |o, doc| try by_name.put(arena, o.step_name, @intCast(doc));
            break;
        };
        const used = try arena.alloc(bool, docs.outputs.len + 1);
        @memset(used, false);
        var read_bytes = text.len;
        for (refs.items) |*r| {
            r.doc = switch (r.path) {
                .input => 0,
                .output => |o| by_name.get(o.step) orelse continue,
                .outcome => |name| {
                    // Its place alone: the output beside it isn't read.
                    r.doc = Docs.NONE;
                    r.at = by_name.get(name) orelse 0;
                    continue;
                },
                .run_id, .timestamp => continue,
            };
            if (used[r.doc]) continue;
            used[r.doc] = true;
            read_bytes += docs.text(r.doc).len;
        }
        return .{ .mapping = .{ .arena = arena, .docs = docs, .tree = tree, .refs = refs.items, .read_bytes = read_bytes } };
    }

    /// Every path in `value`, in the order `emit` meets them; the first that
    /// names nothing, if any.
    fn collect(arena: Allocator, refs: *std.ArrayListUnmanaged(Ref), value: std.json.Value, depth: u16) error{OutOfMemory}!?[]const u8 {
        switch (value) {
            .string => |s| if (isPath(s)) {
                const path = Path.parse(s) orelse return s;
                try refs.append(arena, .{ .path = path, .text = s, .doc = Docs.NONE, .depth = depth });
            },
            .object => |o| for (o.values()) |v| if (try collect(arena, refs, v, depth + 1)) |bad| return bad,
            .array => |a| for (a.items) |v| if (try collect(arena, refs, v, depth + 1)) |bad| return bad,
            else => {},
        }
        return null;
    }

    pub const Built = union(enum) { text: []u8, refused: Refused };

    /// The mapping with each path's value in its place, `a`'s to free, at
    /// most `limit` bytes. It stops at the first byte past it. `scratch`
    /// holds one document's tree at a time: it must give back what is freed,
    /// which an arena doesn't, or the build holds every tree it reads.
    pub fn build(m: *Mapping, a: Allocator, scratch: Allocator, limit: usize) error{OutOfMemory}!Built {
        const order = try m.arena.alloc(u32, m.refs.len);
        for (order, 0..) |*o, i| o.* = @intCast(i);
        std.sort.pdq(u32, order, m.refs, struct {
            fn less(refs: []Ref, x: u32, y: u32) bool {
                return if (refs[x].doc != refs[y].doc) refs[x].doc < refs[y].doc else x < y;
            }
        }.less);

        const values = try m.arena.alloc(u8, limit);
        var vw = std.Io.Writer.fixed(values);
        var one_doc = std.heap.ArenaAllocator.init(scratch);
        defer one_doc.deinit();
        var source: Source = undefined;
        var open_doc: ?u32 = null;
        for (order) |i| {
            const r = &m.refs[i];
            if (r.doc != Docs.NONE and open_doc != r.doc) {
                // Little of it kept: a longer document's tree doesn't fit in
                // the last one's, and would be held beside it.
                _ = one_doc.reset(.{ .retain_with_limit = 1 << 20 });
                source = .{ .arena = one_doc.allocator(), .text = m.docs.text(r.doc) };
                open_doc = r.doc;
            }
            const found: Found = switch (r.path) {
                .input => |f| try source.find(f),
                .output => |o| if (r.doc == Docs.NONE) .nothing else try source.find(o.field),
                .outcome => if (r.at == 0) .nothing else .{ .text = m.docs.outputs[r.at - 1].outcome },
                .run_id => .{ .text = m.docs.run_id },
                .timestamp => .{ .int = m.docs.timestamp_ms },
            };
            if (found == .unreadable) return .{ .refused = .{ .why = .{ .document = found.unreadable }, .path = r.text } };
            if (found.outgrows(limit - vw.end)) return .{ .refused = .{ .why = .too_large } };
            r.at = vw.end;
            found.write(&vw) catch return .{ .refused = .{ .why = .too_large } };
            r.len = vw.end - r.at;
            if (r.depth + json_depth.depth(values[r.at..][0..r.len]) > json_depth.MAX_DEPTH) return .{ .refused = .{ .why = .too_deep, .path = r.text } };
        }

        const out = try m.arena.alloc(u8, limit);
        var w = std.Io.Writer.fixed(out);
        var js: std.json.Stringify = .{ .writer = &w, .options = .{} };
        var next: usize = 0;
        m.emit(&js, m.tree, values, &next) catch return .{ .refused = .{ .why = .too_large } };
        return .{ .text = try a.dupe(u8, w.buffered()) };
    }

    fn emit(m: *const Mapping, js: *std.json.Stringify, value: std.json.Value, values: []const u8, next: *usize) std.Io.Writer.Error!void {
        switch (value) {
            .string => |s| if (isPath(s)) {
                const r = m.refs[next.*];
                next.* += 1;
                try js.beginWriteRaw();
                try js.writer.writeAll(values[r.at..][0..r.len]);
                js.endWriteRaw();
            } else try js.write(s),
            .object => |o| {
                try js.beginObject();
                for (o.keys(), o.values()) |k, v| {
                    try js.objectField(k);
                    try m.emit(js, v, values, next);
                }
                try js.endObject();
            },
            .array => |a| {
                try js.beginArray();
                for (a.items) |v| try m.emit(js, v, values, next);
                try js.endArray();
            },
            else => try js.write(value),
        }
    }
};

/// What one path alone gives: a run's `output` may be one.
pub const Alone = union(enum) { nothing, text: []u8, refused: Refused };

/// `path`'s value, `a`'s to free, at most `limit` bytes; a whole document's
/// own bytes, JSON or not.
pub fn alone(a: Allocator, path: []const u8, docs: Docs, limit: usize) error{OutOfMemory}!Alone {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const p = Path.parse(path) orelse return .{ .refused = .{ .why = .path, .path = path } };
    const at: ?*const StepOutput = switch (p) {
        .output => |o| outputOf(docs, o.step) orelse return .nothing,
        .outcome => |name| outputOf(docs, name) orelse return .nothing,
        else => null,
    };
    const found: Found = switch (p) {
        .input, .output => found: {
            const text, const field = if (p == .input) .{ docs.input, p.input } else .{ at.?.output, p.output.field };
            if (field == null) break :found if (text.len == 0) .nothing else .{ .bytes = text };
            var source: Source = .{ .arena = arena.allocator(), .text = text };
            break :found try source.find(field);
        },
        .outcome => .{ .text = at.?.outcome },
        .run_id => .{ .text = docs.run_id },
        .timestamp => .{ .int = docs.timestamp_ms },
    };
    switch (found) {
        .nothing => return .nothing,
        .unreadable => |u| return .{ .refused = .{ .why = .{ .document = u }, .path = path } },
        else => {},
    }
    if (found.outgrows(limit)) return .{ .refused = .{ .why = .too_large } };
    const out = try arena.allocator().alloc(u8, limit);
    var w = std.Io.Writer.fixed(out);
    found.write(&w) catch return .{ .refused = .{ .why = .too_large } };
    return .{ .text = try a.dupe(u8, w.buffered()) };
}

/// The bytes `alone` reads for `path`.
pub fn reading(path: []const u8, docs: Docs) usize {
    return path.len + switch (Path.parse(path) orelse return path.len) {
        .input => docs.input.len,
        .output => |o| if (outputOf(docs, o.step)) |x| x.output.len else 0,
        else => 0,
    };
}

fn outputOf(docs: Docs, step: []const u8) ?*const StepOutput {
    for (docs.outputs) |*o| if (mem.eql(u8, o.step_name, step)) return o;
    return null;
}

/// What is wrong with a definition's `text`, a step's mapping or a run's
/// `output`, whatever its runs hold. Null if a run may use it.
pub fn check(arena: Allocator, text: []const u8, may_be_path: bool) error{OutOfMemory}!?Refused {
    const trimmed = mem.trim(u8, text, " \t");
    if (may_be_path and isPath(trimmed)) return if (Path.parse(trimmed) == null) .{ .why = .path, .path = trimmed } else null;
    return switch (try Mapping.open(arena, text, .{ .input = "", .outputs = &.{}, .run_id = "", .timestamp_ms = 0 })) {
        .as_is, .mapping => null,
        .refused => |r| r,
    };
}

// =============================================================================
// Tests
// =============================================================================

const TestOutcome = union(enum) { text: []const u8, says: []const u8 };

/// `mapping` built in `arena`, or what is said of it.
fn buildForTest(arena: Allocator, mapping: []const u8, docs: Docs, limit: usize) error{OutOfMemory}!TestOutcome {
    return buildOnForTest(arena, std.testing.allocator, mapping, docs, limit);
}

/// The same, each document's tree in `scratch`.
fn buildOnForTest(arena: Allocator, scratch: Allocator, mapping: []const u8, docs: Docs, limit: usize) error{OutOfMemory}!TestOutcome {
    const bad = switch (try Mapping.open(arena, mapping, docs)) {
        .as_is => return .{ .text = mapping },
        .refused => |r| r,
        .mapping => |opened| bad: {
            var m = opened;
            switch (try m.build(arena, scratch, limit)) {
                .text => |t| return .{ .text = t },
                .refused => |r| break :bad r,
            }
        },
    };
    var w = std.Io.Writer.fixed(try arena.alloc(u8, 2048));
    bad.say(&w, limit) catch unreachable;
    return .{ .says = w.buffered() };
}

fn ranStep(step_name: []const u8, output: []const u8, outcome: []const u8) StepOutput {
    return .{ .step_name = step_name, .output = output, .outcome = outcome };
}

fn testDocs(input: []const u8, outputs: []const StepOutput) Docs {
    return .{ .input = input, .outputs = outputs, .run_id = "wfr-1", .timestamp_ms = 1_700_000_000_000 };
}

test "Mapping: what each kind of path gives, and what isn't one" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const docs = testDocs(
        \\{"a":{"b":1.0},"big":123456789012345678901234567890,"path":"$.input.a","t":"q\"\n"}
    , &.{
        ranStep("one", "{\"x\":[1, 2]}", "success"),
        ranStep("two", "", "say \"hi\""),
    });
    for ([_][2][]const u8{
        .{ "\"$.input.a\"", "{\"b\":1.0}" },
        .{ "{\"n\":\"$.input.big\",\"b\":\"$.input.a.b\"}", "{\"n\":123456789012345678901234567890,\"b\":1.0}" },
        // A trailing dot after a field changes nothing.
        .{ "[\"$.input.a.b.\"]", "[1.0]" },
        .{ "[\"$.input.t\",\"$.steps.one.output\",\"$.steps.one.output.x\"]", "[\"q\\\"\\n\",{\"x\":[1, 2]},[1,2]]" },
        // Nothing there: a field, a step that hasn't run, an empty output.
        .{ "[\"$.input.zz\",\"$.input.a.b.c\",\"$.steps.no.output\",\"$.steps.no.outcome\",\"$.steps.two.output\"]", "[null,null,null,null,null]" },
        // Quotes in an outcome are text.
        .{ "[\"$.steps.one.outcome\",\"$.steps.two.outcome\"]", "[\"success\",\"say \\\"hi\\\"\"]" },
        .{ "[\"$.flo.run_id\",\"$.flo.timestamp\"]", "[\"wfr-1\",1700000000000]" },
        // A value that looks like a path isn't one, nor is a key, nor "$.".
        .{ "{\"$.input\":\"$.input.path\",\"b\":\"$.\",\"c\":\"cost $.5\"}", "{\"$.input\":\"$.input.a\",\"b\":\"$.\",\"c\":\"cost $.5\"}" },
        // Keys keep their order, numbers their text.
        .{ "{\"z\":1.50,\"a\":\"$.flo.run_id\",\"m\":[true,null]}", "{\"z\":1.50,\"a\":\"wfr-1\",\"m\":[true,null]}" },
        // With no path in it, it goes as it stands.
        .{ "plain {text", "plain {text" },
        .{ "{\"a\" : 1}", "{\"a\" : 1}" },
    }) |c| {
        const got = try buildForTest(arena.allocator(), c[0], docs, 4096);
        errdefer std.debug.print("{s} gave {any}\n", .{ c[0], got });
        try std.testing.expectEqualStrings(c[1], got.text);
    }
}

test "Mapping: what can't be built says why, and never a value" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const docs = testDocs("secret text", &.{ ranStep("one", "{\"k\":1,\"k\":\"secret\"}", "success"), ranStep("ok", "{\"v\":\"secret secret\"}", "success") });
    for ([_][2][]const u8{
        .{ "[\"$.input\"]", "what a path reads isn't JSON: $.input" },
        .{ "[\"$.input.a\"]", "what a path reads isn't JSON: $.input.a" },
        .{ "[\"$.steps.ok.output\",\"$.steps.one.output.k\"]", "what a path reads repeats a key: $.steps.one.output.k" },
        .{ "[\"$.steps.ok.output.v\"]", "it is over 16 bytes, the most there is room for" },
        .{ "{\"a\":1,\"a\":\"$.input\"}", "the mapping repeats a key" },
        .{ "{\"a\":$.input}", "the mapping isn't JSON" },
        .{ "[\"$.50 off\"]", "a string that starts with \"$.\" is read as a path, and no run has this one: $.50 off" },
        .{ "[\"$.steps.ok.foo\"]", "a string that starts with \"$.\" is read as a path, and no run has this one: $.steps.ok.foo" },
        .{ "[\"$.input.\"]", "a string that starts with \"$.\" is read as a path, and no run has this one: $.input." },
    }) |c| {
        const got = try buildForTest(arena.allocator(), c[0], docs, 16);
        errdefer std.debug.print("{s} gave {any}\n", .{ c[0], got });
        try std.testing.expectEqualStrings(c[1], got.says);
    }
    // A long path is cut, with a mark, and nothing in it is written raw.
    const long = "[\"$.input.\\u001b" ++ @as([400]u8, @splat('x')) ++ "\"]";
    const got = try buildForTest(arena.allocator(), long, docs, 16);
    try std.testing.expect(mem.endsWith(u8, got.says, "xxx..."));
    try std.testing.expect(mem.indexOfScalar(u8, got.says, 0x1b) == null);
    try std.testing.expect(got.says.len < 320);
}

test "Mapping: a result exactly at its limit, and one byte more" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const docs = testDocs("{\"s\":\"0123456789\"}", &.{});
    for ([_][2][]const u8{
        .{ "[\"$.input.s\",\"$.input.s\"]", "[\"0123456789\",\"0123456789\"]" },
        .{ "[\"$.input\",12345]", "[{\"s\":\"0123456789\"},12345]" },
    }) |c| {
        try std.testing.expectEqualStrings(c[1], (try buildForTest(arena.allocator(), c[0], docs, c[1].len)).text);
        try std.testing.expect(try buildForTest(arena.allocator(), c[0], docs, c[1].len - 1) == .says);
    }
}

test "Mapping: a document is parsed once, however its paths are ordered" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const docs = testDocs("{\"v\":1}", &.{ ranStep("one", "{\"v\":2}", "success"), ranStep("two", "{\"v\":3}", "success") });
    var text: std.Io.Writer.Allocating = .init(a);
    try text.writer.writeAll("[0");
    for (0..500) |_| try text.writer.writeAll(",\"$.steps.one.output.v\",\"$.steps.two.output.v\"");
    try text.writer.writeAll("]");
    var m = (try Mapping.open(a, text.written(), docs)).mapping;
    // Its own text, and each document it reads once; not the input.
    try std.testing.expectEqual(text.written().len + 14, m.read_bytes);
    const before = Source.parses;
    const got = (try m.build(a, std.testing.allocator, 65_536)).text;
    try std.testing.expectEqual(@as(usize, 2), Source.parses - before);
    try std.testing.expect(mem.startsWith(u8, got, "[0,2,3,2,3,"));
}

/// The most of `child` in use at once.
const PeakAllocator = struct {
    child: Allocator,
    now: usize = 0,
    peak: usize = 0,

    fn allocator(p: *PeakAllocator) Allocator {
        return .{ .ptr = p, .vtable = &.{ .alloc = alloc, .resize = Allocator.noResize, .remap = Allocator.noRemap, .free = free } };
    }
    fn alloc(ctx: *anyopaque, len: usize, al: mem.Alignment, ra: usize) ?[*]u8 {
        const p: *PeakAllocator = @ptrCast(@alignCast(ctx));
        const got = p.child.rawAlloc(len, al, ra) orelse return null;
        p.now += len;
        p.peak = @max(p.peak, p.now);
        return got;
    }
    fn free(ctx: *anyopaque, m: []u8, al: mem.Alignment, ra: usize) void {
        const p: *PeakAllocator = @ptrCast(@alignCast(ctx));
        p.now -= m.len;
        p.child.rawFree(m, al, ra);
    }
};

test "Mapping: the memory a build takes doesn't grow with its paths or its documents" {
    var list_buf: [2001]u8 = @splat(',');
    for (0..1000) |i| list_buf[2 * i + 1] = '1';
    list_buf[0] = '[';
    list_buf[2000] = ']';
    const list: []const u8 = &list_buf;
    var outputs: [40]StepOutput = undefined;
    var names_buf: [40][4]u8 = undefined;
    for (&outputs, 0..) |*o, i| o.* = ranStep(std.fmt.bufPrint(&names_buf[i], "s{d}", .{i}) catch unreachable, list, "success");
    const docs = testDocs("{}", &outputs);

    var peaks: [3]usize = undefined;
    // One path; a hundred to one document; a hundred over forty in turn.
    for ([_][2]usize{ .{ 1, 1 }, .{ 100, 1 }, .{ 100, 40 } }, &peaks) |c, *peak| {
        var p: PeakAllocator = .{ .child = std.testing.allocator };
        var text_buf: [8192]u8 = undefined;
        var w = std.Io.Writer.fixed(&text_buf);
        try w.writeAll("[0");
        for (0..c[0]) |i| try w.print(",\"$.steps.s{d}.output.none\"", .{i % c[1]});
        try w.writeAll("]");
        var arena = std.heap.ArenaAllocator.init(p.allocator());
        defer arena.deinit();
        try std.testing.expect(try buildOnForTest(arena.allocator(), p.allocator(), w.buffered(), docs, 4096) == .text);
        peak.* = p.peak;
    }
    // The mapping's own tree and list of paths aside.
    try std.testing.expect(peaks[1] < peaks[0] + 64 * 1024);
    try std.testing.expect(peaks[2] < peaks[0] + 64 * 1024);

    // And a hundred paths to one list, in under 2 MB.
    var text_buf: [8192]u8 = undefined;
    var w = std.Io.Writer.fixed(&text_buf);
    try w.writeAll("[0");
    for (0..100) |_| try w.writeAll(",\"$.steps.s0.output\"");
    try w.writeAll("]");
    var p: PeakAllocator = .{ .child = std.testing.allocator };
    var arena = std.heap.ArenaAllocator.init(p.allocator());
    defer arena.deinit();
    try std.testing.expectEqualStrings("it is over 65536 bytes, the most there is room for", (try buildOnForTest(arena.allocator(), p.allocator(), w.buffered(), docs, 65_536)).says);
    try std.testing.expect(p.peak < 2_000_000);
}

test "Mapping: a build holds one document's tree at a time" {
    // Numbers in a list: the most tree for its length.
    var list: [60_001]u8 = @splat(',');
    for (0..30_000) |i| list[2 * i + 1] = '1';
    list[0] = '[';
    // The longest, once and again and again; and each longer than the last,
    // whose tree doesn't fit in the room of the one before.
    for ([_][]const usize{ &.{60_000}, &.{ 60_000, 60_000, 60_000 }, &.{ 24_000, 36_000, 54_000, 60_000 } }) |ends| {
        var texts: [4][60_001]u8 = @splat(list);
        var outputs: [4]StepOutput = undefined;
        for (ends, 0..) |end, i| {
            texts[i][end] = ']';
            outputs[i] = ranStep(([_][]const u8{ "a", "b", "c", "d" })[i], texts[i][0 .. end + 1], "success");
        }
        // As a step's input is built: what it leaves is in an arena, over
        // the allocator the trees are in.
        var p: PeakAllocator = .{ .child = std.testing.allocator };
        var arena = std.heap.ArenaAllocator.init(p.allocator());
        defer arena.deinit();
        const paths = "[\"$.steps.a.output.x\",\"$.steps.b.output.x\",\"$.steps.c.output.x\",\"$.steps.d.output.x\"]";
        const got = try buildOnForTest(arena.allocator(), p.allocator(), paths, testDocs("{}", outputs[0..ends.len]), 4096);
        try std.testing.expectEqualStrings("[null,null,null,null]", got.text);
        errdefer std.debug.print("{any} took {d}\n", .{ ends, p.peak });
        // One tree takes 9.3 MB as it grows; held with another's, 17.
        try std.testing.expect(p.peak < 12_000_000);
    }
}

test "Mapping: its levels and its values' count together, to 128" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_]usize{ 126, 127, 128 }) |n| {
        const docs = testDocs(try json_depth.nestedArrays(a, n), &.{});
        try std.testing.expectEqual(n <= 127, try buildForTest(a, "[\"$.input\"]", docs, 4096) == .text);
        try std.testing.expectEqual(n <= 126, try buildForTest(a, "{\"x\":[\"$.input\"]}", docs, 4096) == .text);
        try std.testing.expect(try buildForTest(a, "\"$.input\"", docs, 4096) == .text);
    }
    const docs = testDocs(try json_depth.nestedArrays(a, 129), &.{});
    try std.testing.expectEqualStrings("what a path reads nests past 128 levels: $.input", (try buildForTest(a, "\"$.input\"", docs, 4096)).says);
    const deep = try json_depth.nestedArrays(a, 129);
    try std.testing.expectEqualStrings("the mapping nests past 128 levels", (try buildForTest(a, deep, docs, 4096)).says);
}

test "Mapping: short of memory at any allocation is an error, never another answer" {
    const docs = testDocs("{\"v\":[1,2,3]}", &.{ranStep("one", "{\"v\":2}", "success")});
    try std.testing.checkAllAllocationFailures(std.testing.allocator, struct {
        fn run(a: Allocator, d: Docs) !void {
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const got = try buildOnForTest(arena.allocator(), a, "{\"a\":\"$.input.v\",\"b\":\"$.steps.one.output.v\"}", d, 64);
            try std.testing.expectEqualStrings("{\"a\":[1,2,3],\"b\":2}", got.text);
        }
    }.run, .{docs});
}

test "alone: a value as an output is one, nothing where there is none, and why it can't be" {
    const a = std.testing.allocator;
    const docs = testDocs("{\"s\":\"text\",\"n\":1.0}", &.{ ranStep("one", "not json", "success"), ranStep("two", "", "success") });
    for ([_][2][]const u8{
        .{ "$.input.s", "\"text\"" },
        .{ "$.input.n", "1.0" },
        .{ "$.input", docs.input },
        .{ "$.steps.one.output", "not json" },
        .{ "$.steps.one.outcome", "\"success\"" },
        .{ "$.flo.run_id", "\"wfr-1\"" },
        .{ "$.flo.timestamp", "1700000000000" },
    }) |c| {
        const got = try alone(a, c[0], docs, 64);
        defer a.free(got.text);
        try std.testing.expectEqualStrings(c[1], got.text);
    }
    for ([_][]const u8{ "$.input.zz", "$.steps.no.output.x", "$.steps.no.outcome", "$.steps.two.output" }) |p| try std.testing.expect(try alone(a, p, docs, 64) == .nothing);
    for ([_][]const u8{ "$.steps.one.output.x", "$.foo" }) |p| try std.testing.expect(try alone(a, p, docs, 64) == .refused);
    try std.testing.expect(try alone(a, "$.input.s", docs, 5) == .refused);
}

test "Path.parse: takes what a run can have, and nothing else" {
    try std.testing.expectEqual(Path{ .input = null }, Path.parse("$.input").?);
    try std.testing.expectEqualStrings("a.b", Path.parse("$.input.a.b").?.input.?);
    try std.testing.expectEqualStrings("s", Path.parse("$.steps.s.output").?.output.step);
    try std.testing.expectEqualStrings("a.b", Path.parse("$.steps.s.output.a.b").?.output.field.?);
    try std.testing.expectEqualStrings("s", Path.parse("$.steps.s.outcome").?.outcome);
    try std.testing.expectEqual(Path.run_id, Path.parse("$.flo.run_id").?);
    try std.testing.expectEqual(Path.timestamp, Path.parse("$.flo.timestamp").?);
    for ([_][]const u8{ "", "$", "$.", "input.a", "$input", "$.input.", "$.inputs", "$.foo", "$.flo.", "$.flo.now", "$.steps.a", "$.steps.a.", "$.steps..output", "$.steps.a.foo", "$.steps.a.output.", "$.steps.a.outcome.b" }) |p| {
        errdefer std.debug.print("took {s}\n", .{p});
        try std.testing.expect(Path.parse(p) == null);
    }
}

test "Source: many paths parse a text once, one that can't be read too, and it says why" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const deep = try json_depth.nestedArrays(arena.allocator(), json_depth.MAX_DEPTH + 1);
    const Case = struct { text: []const u8, why: ?Unreadable, parses: usize };
    for ([_]Case{
        .{ .text = "{\"a\":{\"b\":1}}", .why = null, .parses = 1 },
        .{ .text = "{\"a\":", .why = .not_json, .parses = 1 },
        .{ .text = "{\"a\":1,\"a\":2}", .why = .repeated_key, .parses = 1 },
        .{ .text = deep, .why = .too_deep, .parses = 0 },
    }) |c| {
        const before = Source.parses;
        var s: Source = .{ .arena = arena.allocator(), .text = c.text };
        for (0..16) |_| for ([_]?[]const u8{ "a.b", "x", null }) |field| {
            const found = try s.find(field);
            if (c.why) |why| try std.testing.expectEqual(why, found.unreadable) else try std.testing.expect(found != .unreadable);
        };
        try std.testing.expectEqual(c.parses, Source.parses - before);
    }
    var empty: Source = .{ .arena = arena.allocator(), .text = "" };
    try std.testing.expect(try empty.find(null) == .nothing);
}

test "Source: a value is written as it stands in the text, never longer" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const text =
        \\{"n":[1e308,0.10,-0,123456789012345678901234567890],"s":"a\"b\\ \u0001 é","t":true,"z":null,"o":{"k":[]},"":{"":7}}
    ;
    var s: Source = .{ .arena = arena.allocator(), .text = text };
    for ([_]struct { []const u8, []const u8 }{
        .{ "n", "[1e308,0.10,-0,123456789012345678901234567890]" },
        .{ "s", "\"a\\\"b\\\\ \\u0001 é\"" },
        .{ "t", "true" },
        .{ "z", "null" },
        .{ "o", "{\"k\":[]}" },
        .{ "o.", "{\"k\":[]}" },
        .{ "o.k", "[]" },
        .{ ".", "{\"\":7}" },
        .{ "t.x", "null" },
        .{ "n.0", "null" },
        .{ "gone", "null" },
    }) |c| {
        var buf: [128]u8 = undefined;
        var w: std.Io.Writer = .fixed(&buf);
        try (try s.find(c[0])).write(&w);
        try std.testing.expectEqualStrings(c[1], w.buffered());
    }
}

test "Found: a value outgrows a room only if writing it does, and one with nothing to escape at a byte less than it takes" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const Case = struct { text: []const u8, exact: bool = true };
    for ([_]Case{
        .{ .text = "null" },
        .{ .text = "true" },
        .{ .text = "false" },
        .{ .text = "1e308" },
        .{ .text = "\"\"" },
        .{ .text = "\"plain \u{e9}\"" },
        .{ .text = "[]" },
        .{ .text = "{}" },
        .{ .text = "[1]" },
        .{ .text = "[1,\"two\",[null,[]]]" },
        .{ .text = "{\"a\":1,\"bc\":{\"d\":[true,false]}}" },
        // Escaped, so longer than its least.
        .{ .text = "\"a\\\"b\\n\"", .exact = false },
        .{ .text = "{\"a\\u0001\":\"\\\\\"}", .exact = false },
    }) |c| {
        errdefer std.debug.print("{s}\n", .{c.text});
        var s: Source = .{ .arena = arena.allocator(), .text = c.text };
        try s.read();
        const found: Found = .{ .node = s.state.tree };
        var buf: [64]u8 = undefined;
        var w: std.Io.Writer = .fixed(&buf);
        try found.write(&w);
        for (w.end..buf.len + 1) |room| try std.testing.expect(!found.outgrows(room));
        try std.testing.expect(found.outgrows(0));
        if (c.exact) try std.testing.expect(found.outgrows(w.end - 1));
    }
    const text: Found = .{ .text = "r1" };
    try std.testing.expect(!text.outgrows(4) and text.outgrows(3));
    const bytes: Found = .{ .bytes = "{}" };
    try std.testing.expect(!bytes.outgrows(2) and bytes.outgrows(1));
}

test "Source: short of memory is an error at every allocation, never an answer" {
    var fail_at: usize = 0;
    while (true) : (fail_at += 1) {
        var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = fail_at });
        var arena: std.heap.ArenaAllocator = .init(failing.allocator());
        defer arena.deinit();
        var s: Source = .{ .arena = arena.allocator(), .text = "{\"a\":[1,2,{\"b\":\"c\"}]}" };
        const found = s.find("a") catch |err| {
            try std.testing.expectEqual(error.OutOfMemory, err);
            try std.testing.expect(s.state == .unread);
            continue;
        };
        try std.testing.expect(found == .node);
        break;
    }
    try std.testing.expect(fail_at > 0);
}
