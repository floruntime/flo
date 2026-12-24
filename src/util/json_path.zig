//! Minimal JSONPath utility for KV JSON.GET / JSON.SET / JSON.DEL operations.
//!
//! Supported syntax (intentionally a strict subset of RedisJSON / JSONPath):
//!   $              — root
//!   $.field        — object field
//!   $.a.b.c        — nested object fields
//!   $.arr[0]       — array index (0-based)
//!   $.users[0].name — combined
//!
//! Not supported: wildcards, slices, recursive descent, filters.
//!
//! All functions take JSON document bytes and return either a borrowed slice
//! (zero-copy GET) or a freshly allocated JSON document (SET/DEL).
//!
//! Documents and values nest at most `json_depth.MAX_DEPTH` levels, the
//! result of a SET included; deeper ones are refused with `TooDeep`.

const std = @import("std");
const Allocator = std.mem.Allocator;
const json_depth = @import("json_depth.zig");

pub const PathError = error{
    InvalidPath,
    PathNotFound,
    NotAnObject,
    NotAnArray,
    IndexOutOfBounds,
    OutOfMemory,
    InvalidJson,
    TooDeep,
};

/// A number stays the text it was written as: read as a float, `1e308` is
/// written back as 309 digits and `0.10` as `0.1`, in parts of the document
/// no path named. So a result is at most the bytes given, plus what
/// `jsonPathSet` writes around a field it adds: its name, escaped, and its
/// punctuation. `jsonPathDel` never gives back more than it read, but for
/// `$`, where it gives `null`.
fn parse(allocator: Allocator, json_bytes: []const u8) PathError!std.json.Parsed(std.json.Value) {
    return std.json.parseFromSlice(std.json.Value, allocator, json_bytes, .{ .parse_numbers = false }) catch |err| switch (err) {
        // Short of memory says nothing of the document: a merge at apply
        // must not refuse on one replica what another takes.
        error.OutOfMemory => error.OutOfMemory,
        else => error.InvalidJson,
    };
}

/// A single segment of a parsed path.
const Segment = union(enum) {
    field: []const u8,
    index: usize,
};

/// Parse a path expression into segments. The returned slice is owned by the
/// caller and must be freed.
fn parsePath(allocator: Allocator, path: []const u8) PathError![]Segment {
    if (path.len == 0 or path[0] != '$') return error.InvalidPath;

    var segs: std.ArrayList(Segment) = .empty;
    errdefer segs.deinit(allocator);

    var i: usize = 1;
    while (i < path.len) {
        const c = path[i];
        if (c == '.') {
            // field follows
            i += 1;
            const start = i;
            while (i < path.len and path[i] != '.' and path[i] != '[') : (i += 1) {}
            if (i == start) return error.InvalidPath;
            try segs.append(allocator, .{ .field = path[start..i] });
        } else if (c == '[') {
            // index follows
            i += 1;
            const start = i;
            while (i < path.len and path[i] != ']') : (i += 1) {}
            if (i >= path.len or i == start) return error.InvalidPath;
            const idx = std.fmt.parseInt(usize, path[start..i], 10) catch return error.InvalidPath;
            try segs.append(allocator, .{ .index = idx });
            i += 1; // skip ']'
        } else {
            return error.InvalidPath;
        }
    }

    return try segs.toOwnedSlice(allocator);
}

/// Walk segments from `root`. Returns the value at the path or error.
fn walk(root: std.json.Value, segments: []const Segment) PathError!std.json.Value {
    var current = root;
    for (segments) |seg| {
        switch (seg) {
            .field => |name| {
                switch (current) {
                    .object => |obj| {
                        current = obj.get(name) orelse return error.PathNotFound;
                    },
                    else => return error.NotAnObject,
                }
            },
            .index => |idx| {
                switch (current) {
                    .array => |arr| {
                        if (idx >= arr.items.len) return error.IndexOutOfBounds;
                        current = arr.items[idx];
                    },
                    else => return error.NotAnArray,
                }
            },
        }
    }
    return current;
}

/// JSON.GET — extract a value at `path` from `json_bytes` and return it as
/// freshly allocated JSON text. Caller owns the returned slice.
pub fn jsonPathGet(allocator: Allocator, json_bytes: []const u8, path: []const u8) PathError![]u8 {
    if (!json_depth.within(json_bytes)) return error.TooDeep;
    const parsed = try parse(allocator, json_bytes);
    defer parsed.deinit();

    const segments = try parsePath(allocator, path);
    defer allocator.free(segments);

    const value = try walk(parsed.value, segments);
    return std.json.Stringify.valueAlloc(allocator, value, .{}) catch return error.OutOfMemory;
}

/// JSON.SET — set the value at `path` to `value_json` (which must itself be
/// valid JSON text) and return the resulting document as freshly allocated
/// JSON text. If the path is "$" the entire document is replaced.
pub fn jsonPathSet(
    allocator: Allocator,
    json_bytes: []const u8,
    path: []const u8,
    value_json: []const u8,
) PathError![]u8 {
    if (!json_depth.within(json_bytes)) return error.TooDeep;
    // Validate replacement is parseable JSON.
    const new_parsed = try parse(allocator, value_json);
    defer new_parsed.deinit();

    const segments = try parsePath(allocator, path);
    defer allocator.free(segments);

    // The value lands under one container per segment.
    if (segments.len + json_depth.depth(value_json) > json_depth.MAX_DEPTH) return error.TooDeep;

    if (segments.len == 0) {
        // Replace entire document.
        return std.json.Stringify.valueAlloc(allocator, new_parsed.value, .{}) catch return error.OutOfMemory;
    }

    var root_parsed = try parse(allocator, json_bytes);
    defer root_parsed.deinit();

    // Walk to parent then mutate the leaf in-place. We must walk via pointer
    // so that mutations on the leaf object/array apply to the real document
    // rather than a stack copy.
    var parent_ptr: *std.json.Value = &root_parsed.value;
    for (segments[0 .. segments.len - 1]) |seg| {
        switch (seg) {
            .field => |name| switch (parent_ptr.*) {
                .object => |*obj| {
                    parent_ptr = obj.getPtr(name) orelse return error.PathNotFound;
                },
                else => return error.NotAnObject,
            },
            .index => |idx| switch (parent_ptr.*) {
                .array => |*arr| {
                    if (idx >= arr.items.len) return error.IndexOutOfBounds;
                    parent_ptr = &arr.items[idx];
                },
                else => return error.NotAnArray,
            },
        }
    }

    const leaf = segments[segments.len - 1];
    switch (leaf) {
        .field => |name| switch (parent_ptr.*) {
            .object => |*obj| {
                // The map belongs to the parse's arena: growing it with any
                // other allocator would free memory that allocator doesn't own.
                obj.put(root_parsed.arena.allocator(), name, new_parsed.value) catch return error.OutOfMemory;
            },
            else => return error.NotAnObject,
        },
        .index => |idx| switch (parent_ptr.*) {
            .array => |*arr| {
                if (idx >= arr.items.len) return error.IndexOutOfBounds;
                arr.items[idx] = new_parsed.value;
            },
            else => return error.NotAnArray,
        },
    }

    return std.json.Stringify.valueAlloc(allocator, root_parsed.value, .{}) catch return error.OutOfMemory;
}

/// JSON.DEL — remove the value at `path`. If path is "$" returns "null".
/// Returns the resulting document as freshly allocated JSON text.
pub fn jsonPathDel(
    allocator: Allocator,
    json_bytes: []const u8,
    path: []const u8,
) PathError![]u8 {
    const segments = try parsePath(allocator, path);
    defer allocator.free(segments);

    if (segments.len == 0) {
        return allocator.dupe(u8, "null") catch return error.OutOfMemory;
    }
    if (!json_depth.within(json_bytes)) return error.TooDeep;

    var root_parsed = try parse(allocator, json_bytes);
    defer root_parsed.deinit();

    // Pointer-walk so mutations apply to the real document.
    var parent_ptr: *std.json.Value = &root_parsed.value;
    for (segments[0 .. segments.len - 1]) |seg| {
        switch (seg) {
            .field => |name| switch (parent_ptr.*) {
                .object => |*obj| {
                    parent_ptr = obj.getPtr(name) orelse return error.PathNotFound;
                },
                else => return error.NotAnObject,
            },
            .index => |idx| switch (parent_ptr.*) {
                .array => |*arr| {
                    if (idx >= arr.items.len) return error.IndexOutOfBounds;
                    parent_ptr = &arr.items[idx];
                },
                else => return error.NotAnArray,
            },
        }
    }

    const leaf = segments[segments.len - 1];
    switch (leaf) {
        .field => |name| switch (parent_ptr.*) {
            .object => |*obj| {
                // The other fields keep their order.
                if (!obj.orderedRemove(name)) return error.PathNotFound;
            },
            else => return error.NotAnObject,
        },
        .index => |idx| switch (parent_ptr.*) {
            .array => |*arr| {
                if (idx >= arr.items.len) return error.IndexOutOfBounds;
                _ = arr.orderedRemove(idx);
            },
            else => return error.NotAnArray,
        },
    }

    return std.json.Stringify.valueAlloc(allocator, root_parsed.value, .{}) catch return error.OutOfMemory;
}

// ─── Tests ────────────────────────────────────────────────────────────────

test "parsePath: root" {
    const segs = try parsePath(std.testing.allocator, "$");
    defer std.testing.allocator.free(segs);
    try std.testing.expectEqual(@as(usize, 0), segs.len);
}

test "parsePath: nested field" {
    const segs = try parsePath(std.testing.allocator, "$.a.b.c");
    defer std.testing.allocator.free(segs);
    try std.testing.expectEqual(@as(usize, 3), segs.len);
    try std.testing.expectEqualStrings("a", segs[0].field);
    try std.testing.expectEqualStrings("b", segs[1].field);
    try std.testing.expectEqualStrings("c", segs[2].field);
}

test "parsePath: array index" {
    const segs = try parsePath(std.testing.allocator, "$.users[2].name");
    defer std.testing.allocator.free(segs);
    try std.testing.expectEqual(@as(usize, 3), segs.len);
    try std.testing.expectEqualStrings("users", segs[0].field);
    try std.testing.expectEqual(@as(usize, 2), segs[1].index);
    try std.testing.expectEqualStrings("name", segs[2].field);
}

test "jsonPathGet: simple field" {
    const result = try jsonPathGet(std.testing.allocator, "{\"name\":\"alice\",\"age\":30}", "$.name");
    defer std.testing.allocator.free(result);
    try std.testing.expectEqualStrings("\"alice\"", result);
}

test "jsonPathGet: nested" {
    const result = try jsonPathGet(std.testing.allocator, "{\"a\":{\"b\":{\"c\":42}}}", "$.a.b.c");
    defer std.testing.allocator.free(result);
    try std.testing.expectEqualStrings("42", result);
}

test "jsonPathGet: array index" {
    const result = try jsonPathGet(std.testing.allocator, "{\"xs\":[10,20,30]}", "$.xs[1]");
    defer std.testing.allocator.free(result);
    try std.testing.expectEqualStrings("20", result);
}

test "jsonPathGet: missing path" {
    const r = jsonPathGet(std.testing.allocator, "{\"a\":1}", "$.b");
    try std.testing.expectError(error.PathNotFound, r);
}

test "jsonPathSet: replace field" {
    const result = try jsonPathSet(std.testing.allocator, "{\"a\":1,\"b\":2}", "$.a", "99");
    defer std.testing.allocator.free(result);
    // Order-independent check
    try std.testing.expect(std.mem.indexOf(u8, result, "\"a\":99") != null);
    try std.testing.expect(std.mem.indexOf(u8, result, "\"b\":2") != null);
}

test "jsonPathSet: add nested field" {
    const result = try jsonPathSet(std.testing.allocator, "{\"obj\":{\"x\":1}}", "$.obj.y", "2");
    defer std.testing.allocator.free(result);
    try std.testing.expect(std.mem.indexOf(u8, result, "\"x\":1") != null);
    try std.testing.expect(std.mem.indexOf(u8, result, "\"y\":2") != null);
}

test "jsonPathSet: replace root" {
    const result = try jsonPathSet(std.testing.allocator, "{\"a\":1}", "$", "{\"b\":2}");
    defer std.testing.allocator.free(result);
    try std.testing.expectEqualStrings("{\"b\":2}", result);
}

test "jsonPathDel: remove field" {
    const result = try jsonPathDel(std.testing.allocator, "{\"a\":1,\"b\":2}", "$.a");
    defer std.testing.allocator.free(result);
    try std.testing.expect(std.mem.indexOf(u8, result, "\"a\"") == null);
    try std.testing.expect(std.mem.indexOf(u8, result, "\"b\":2") != null);
}

test "jsonPathDel: remove array element" {
    const result = try jsonPathDel(std.testing.allocator, "{\"xs\":[10,20,30]}", "$.xs[1]");
    defer std.testing.allocator.free(result);
    try std.testing.expectEqualStrings("{\"xs\":[10,30]}", result);
}

test "json_path: a get, set or delete keeps every number as it was written, and a delete keeps the other fields' order" {
    const a = std.testing.allocator;
    const doc = "{\"a\":1e308,\"b\":[0.10,1E+2,-0.0,12345678901234567890123,1e400],\"c\":2,\"d\":1.0}";
    const got = try jsonPathGet(a, doc, "$.b");
    defer a.free(got);
    try std.testing.expectEqualStrings("[0.10,1E+2,-0.0,12345678901234567890123,1e400]", got);
    const set = try jsonPathSet(a, doc, "$.c", "5e307");
    defer a.free(set);
    try std.testing.expectEqualStrings("{\"a\":1e308,\"b\":[0.10,1E+2,-0.0,12345678901234567890123,1e400],\"c\":5e307,\"d\":1.0}", set);
    const whole = try jsonPathSet(a, doc, "$", "[1e308, 1.50]");
    defer a.free(whole);
    try std.testing.expectEqualStrings("[1e308,1.50]", whole);
    const del = try jsonPathDel(a, doc, "$.a");
    defer a.free(del);
    try std.testing.expectEqualStrings("{\"b\":[0.10,1E+2,-0.0,12345678901234567890123,1e400],\"c\":2,\"d\":1.0}", del);
}

test "json_path: short of memory at any point is OutOfMemory, never a document that isn't JSON" {
    const Run = struct {
        fn all(a: Allocator) !void {
            const doc = "{\"a\":[1,2.5,\"x\\n\"],\"b\":{\"c\":null}}";
            a.free(try jsonPathGet(a, doc, "$.a"));
            a.free(try jsonPathSet(a, doc, "$.b.d", "{\"e\":1}"));
            a.free(try jsonPathDel(a, doc, "$.b.c"));
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Run.all, .{});
}

test "jsonPathGet/Del: a document nested 128 levels is read; 129 and 300 are refused" {
    const a = std.testing.allocator;
    for ([_]usize{ 128, 129, 300 }) |n| {
        const doc = try json_depth.nestedArrays(a, n);
        defer a.free(doc);
        if (n <= json_depth.MAX_DEPTH) {
            const got = try jsonPathGet(a, doc, "$");
            defer a.free(got);
            try std.testing.expectEqualStrings(doc, got);
            const rest = try jsonPathDel(a, doc, "$[0]");
            a.free(rest);
        } else {
            try std.testing.expectError(error.TooDeep, jsonPathGet(a, doc, "$"));
            try std.testing.expectError(error.TooDeep, jsonPathGet(a, doc, "$[0]"));
            try std.testing.expectError(error.TooDeep, jsonPathDel(a, doc, "$[0]"));
        }
    }
}

test "jsonPathSet: the result nests at most 128 levels" {
    const a = std.testing.allocator;
    for ([_]usize{ 128, 129, 300 }) |n| {
        const value = try json_depth.nestedArrays(a, n);
        defer a.free(value);
        // At the root the value is the whole document.
        if (n <= json_depth.MAX_DEPTH) {
            const doc = try jsonPathSet(a, "{}", "$", value);
            a.free(doc);
        } else {
            try std.testing.expectError(error.TooDeep, jsonPathSet(a, "{}", "$", value));
            try std.testing.expectError(error.TooDeep, jsonPathSet(a, value, "$[0]", "1"));
        }
        // Under a field, the object adds a level.
        const inner = value[1 .. value.len - 1];
        if (n <= json_depth.MAX_DEPTH) {
            const doc = try jsonPathSet(a, "{\"a\":1}", "$.a", inner);
            a.free(doc);
        } else {
            try std.testing.expectError(error.TooDeep, jsonPathSet(a, "{\"a\":1}", "$.a", inner));
        }
    }
}

test "jsonPathSet: adding fields to an object grows it in the document's own memory" {
    var doc = try std.testing.allocator.dupe(u8, "{}");
    defer std.testing.allocator.free(doc);
    // Enough new fields that the object's map grows more than once.
    for ("abcdefghijklmnop") |c| {
        const path = [_]u8{ '$', '.', c };
        const next = try jsonPathSet(std.testing.allocator, doc, &path, "1");
        std.testing.allocator.free(doc);
        doc = next;
    }
    try std.testing.expectEqualStrings("{\"a\":1,\"b\":1,\"c\":1,\"d\":1,\"e\":1,\"f\":1,\"g\":1,\"h\":1,\"i\":1,\"j\":1,\"k\":1,\"l\":1,\"m\":1,\"n\":1,\"o\":1,\"p\":1}", doc);
}
