//! A stream trigger's batch of events as its run's input: a JSON array with
//! one element an event.
//!
//! An event that is a JSON object, array or string goes in as it is, and
//! any other as a string of its text. What is JSON is asked of the parser
//! that reads the input later: one event it refuses would lose a mapping
//! the whole array.

const std = @import("std");
const Allocator = std.mem.Allocator;
const json_depth = @import("../util/json_depth.zig");
const writeEscaped = @import("stdx").log.format.writeJsonEscaped;

/// How one event goes into an array.
pub const Element = struct {
    payload: []const u8,
    /// As it is, not as a string.
    json: bool,
    /// The bytes it takes.
    len: usize,

    /// Parses `payload`. No memory for that says nothing about the event.
    pub fn of(a: Allocator, payload: []const u8) error{OutOfMemory}!Element {
        if (try isElement(a, payload)) return .{ .payload = payload, .json = true, .len = payload.len };
        var count: std.Io.Writer.Discarding = .init(&.{});
        writeEscaped(&count.writer, payload) catch unreachable; // it drops what it's given
        return .{ .payload = payload, .json = false, .len = @intCast(count.fullCount() + 2) };
    }

    fn isElement(a: Allocator, payload: []const u8) error{OutOfMemory}!bool {
        if (payload.len == 0) return false;
        switch (payload[0]) {
            '{', '[', '"' => {},
            else => return false,
        }
        // The array around it is a level too.
        if (json_depth.depth(payload) >= json_depth.MAX_DEPTH) return false;
        var arena: std.heap.ArenaAllocator = .init(a);
        defer arena.deinit();
        _ = std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), payload, .{}) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return false,
        };
        return true;
    }

    /// The bytes of an array that holds it alone.
    pub fn alone(e: Element) usize {
        return e.len + 2;
    }
};

/// The array as it grows. `text` is it, closed, whenever it holds an event.
pub const Batch = struct {
    buf: std.ArrayListUnmanaged(u8) = .empty,
    events: usize = 0,

    pub fn deinit(b: *Batch, a: Allocator) void {
        b.buf.deinit(a);
    }

    pub fn clear(b: *Batch) void {
        b.buf.clearRetainingCapacity();
        b.events = 0;
    }

    /// The array's bytes with `e` in it too.
    pub fn with(b: *const Batch, e: Element) usize {
        return if (b.events == 0) e.alone() else b.buf.items.len + 1 + e.len;
    }

    /// On an error nothing of `e` is in it.
    pub fn add(b: *Batch, a: Allocator, e: Element) error{OutOfMemory}!void {
        const size = b.with(e);
        try b.buf.ensureTotalCapacity(a, size);
        if (b.events == 0) {
            b.buf.appendAssumeCapacity('[');
        } else b.buf.items[b.buf.items.len - 1] = ',';
        if (e.json) {
            b.buf.appendSliceAssumeCapacity(e.payload);
        } else {
            b.buf.appendAssumeCapacity('"');
            const rest = b.buf.unusedCapacitySlice();
            var w: std.Io.Writer = .fixed(rest);
            writeEscaped(&w, e.payload) catch unreachable; // `Element.of` counted it
            b.buf.items.len += w.end;
            b.buf.appendAssumeCapacity('"');
        }
        b.buf.appendAssumeCapacity(']');
        b.events += 1;
        std.debug.assert(b.buf.items.len == size);
    }

    pub fn text(b: *const Batch) []const u8 {
        return b.buf.items;
    }
};

const testing = std.testing;

fn expectBatch(want: []const u8, payloads: []const []const u8) !void {
    var b: Batch = .{};
    defer b.deinit(testing.allocator);
    for (payloads) |p| try b.add(testing.allocator, try .of(testing.allocator, p));
    try testing.expectEqualStrings(want, b.text());
    const read = try std.json.parseFromSlice(std.json.Value, testing.allocator, b.text(), .{});
    defer read.deinit();
    try testing.expectEqual(payloads.len, read.value.array.items.len);
    try testing.expect(json_depth.within(b.text()));
}

test "event batch: JSON goes in as it is, any other event as a string of its text" {
    try expectBatch(
        \\[{"a":1},[1,2],"s"]
    , &.{ "{\"a\":1}", "[1,2]", "\"s\"" });
    try expectBatch(
        \\["plain","","5","true","null"]
    , &.{ "plain", "", "5", "true", "null" });
    // Quotes, a backslash, line ends and other control bytes, and bytes that
    // aren't UTF-8, each beside a good one.
    try expectBatch(
        \\["say \"hi\"\\\n\r\t\u0001",{"a":1},"\ufffdé\ufffd"]
    , &.{ "say \"hi\"\\\n\r\t\x01", "{\"a\":1}", "\xff\u{e9}\xc3" });
}

test "event batch: what only starts like JSON is a string" {
    try expectBatch(
        \\["{\"a\":","[1","\"open",{"a":1}]
    , &.{ "{\"a\":", "[1", "\"open", "{\"a\":1}" });
    // Two values would be two elements.
    try expectBatch(
        \\["{\"a\":1},{\"b\":2}","\"x\",\"y\""]
    , &.{ "{\"a\":1},{\"b\":2}", "\"x\",\"y\"" });
    // A repeated key: what reads the input refuses it, the whole array too.
    try expectBatch(
        \\["{\"a\":1,\"a\":2}",{"b":3}]
    , &.{ "{\"a\":1,\"a\":2}", "{\"b\":3}" });
    // Bytes in a string that aren't UTF-8.
    try expectBatch(
        \\["\"\ufffd\""]
    , &.{"\"\xff\""});
}

test "event batch: an event may nest one level less than an input may" {
    for ([_]usize{ json_depth.MAX_DEPTH - 1, json_depth.MAX_DEPTH, 300 }) |n| {
        const deep = try json_depth.nestedArrays(testing.allocator, n);
        defer testing.allocator.free(deep);
        const e: Element = try .of(testing.allocator, deep);
        try testing.expectEqual(n < json_depth.MAX_DEPTH, e.json);
        var b: Batch = .{};
        defer b.deinit(testing.allocator);
        try b.add(testing.allocator, e);
        try b.add(testing.allocator, try .of(testing.allocator, "{}"));
        try testing.expect(json_depth.within(b.text()));
        const read = try std.json.parseFromSlice(std.json.Value, testing.allocator, b.text(), .{});
        read.deinit();
    }
}

test "event batch: its size is known before an event goes in" {
    var prng = std.Random.DefaultPrng.init(1);
    const rand = prng.random();
    var b: Batch = .{};
    defer b.deinit(testing.allocator);
    for (0..2000) |i| {
        if (i % 7 == 0) b.clear();
        var bytes: [40]u8 = undefined;
        const p = bytes[0..rand.uintAtMost(usize, bytes.len)];
        rand.bytes(p);
        if (p.len > 0 and rand.boolean()) p[0] = '"';
        const e: Element = try .of(testing.allocator, p);
        const size = b.with(e);
        try b.add(testing.allocator, e);
        try testing.expectEqual(size, b.text().len);
        const read = try std.json.parseFromSlice(std.json.Value, testing.allocator, b.text(), .{});
        read.deinit();
    }
}

test "event batch: out of memory anywhere, nothing leaks and what it held stays" {
    const S = struct {
        fn build(a: Allocator) !void {
            var b: Batch = .{};
            defer b.deinit(a);
            for ([_][]const u8{ "{\"a\":[1,2,{\"b\":\"c\"}]}", "a \"b\"", "[1]" }) |p| {
                errdefer if (b.events > 0) std.testing.expect(std.mem.endsWith(u8, b.text(), "]")) catch unreachable;
                try b.add(a, try .of(a, p));
            }
        }
    };
    try testing.checkAllAllocationFailures(testing.allocator, S.build, .{});
    // Asked of each alone: in a batch, the array's own next growth fails too.
    for ([_][]const u8{ "{\"a\":[1,2,{\"b\":\"c\"}]}", "[1]", "\"s\"" }) |p|
        try testing.expectError(error.OutOfMemory, Element.of(testing.failing_allocator, p));
}
