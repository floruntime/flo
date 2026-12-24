//! JSONPath Resolver for Workflow Step Inputs
//!
//! Resolves expressions like:
//! - `$.input` - Raw workflow input
//! - `$.input.customer_id` - Nested field from workflow input
//! - `$.steps.{name}.output` - Previous step's output
//! - `$.steps.{name}.output.email` - Nested field from step output
//! - `$.flo.timestamp` - The time the caller gives `PathResolver.init`: an
//!   entry's stamp at apply, the leader's time when it builds an entry. So
//!   one run sees up to three numbers: a search attribute takes the start
//!   entry's stamp (`runs_machine.zig` searchAttributes); a step's input takes
//!   the leader's clock as it advances the run (`handler.zig` advanceCopy);
//!   a step's output takes the leader's clock again as it proposes the step
//!   (`handler.zig` proposeStep). Neither leader-side time is the step
//!   entry's own stamp.
//! - `$.flo.run_id` - Current run identifier
//!
//! # Usage
//!
//! ```zig
//! var resolver = PathResolver.init(allocator, input, step_outputs, run_id, timestamp_ms);
//! const value = try resolver.resolve("$.steps.enrich_company.output.email");
//! ```
//!
//! JSON read or built here nests at most `json_depth.MAX_DEPTH` levels;
//! deeper fails with `error.JsonTooDeep`.

const std = @import("std");
const mem = std.mem;
const Allocator = mem.Allocator;
const log = @import("stdx").log;
const json_depth = @import("../util/json_depth.zig");

const types = @import("types.zig");
const StepOutputMap = types.StepOutputMap;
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
// Path Resolver
// =============================================================================

pub const PathResolver = struct {
    allocator: Allocator,
    /// Workflow input JSON (for $.input resolution)
    input: ?[]const u8,
    /// Step outputs (for $.steps.{name}.output resolution)
    step_outputs: ?*const StepOutputMap,
    /// Current run ID (for $.flo.run_id)
    run_id: []const u8,
    /// Current timestamp in ms (for $.flo.timestamp)
    timestamp_ms: i64,

    const Self = @This();

    /// `timestamp_ms` is what `$.flo.timestamp` resolves to. The caller
    /// gives it, never a clock read here: a resolver run at apply must give
    /// every replica, and every replay, the same value, so it passes its
    /// entry's stamp; a leader building an entry passes its own time.
    pub fn init(
        allocator: Allocator,
        input: ?[]const u8,
        step_outputs: ?*const StepOutputMap,
        run_id: []const u8,
        timestamp_ms: i64,
    ) Self {
        return .{
            .allocator = allocator,
            .input = input,
            .step_outputs = step_outputs,
            .run_id = run_id,
            .timestamp_ms = timestamp_ms,
        };
    }

    /// Resolve a JSONPath expression to a value
    /// Returns the extracted JSON value as a string, or null for missing paths
    pub fn resolve(self: *Self, path: []const u8) !?[]u8 {
        // Must start with $
        if (path.len == 0 or path[0] != '$') return error.InvalidPath;

        // Just "$" returns everything (not supported in our minimal impl)
        if (path.len == 1) return error.InvalidPath;

        // Must have "." after "$"
        if (path[1] != '.') return error.InvalidPath;

        const rest = path[2..]; // Skip "$."

        // Dispatch based on prefix
        if (mem.startsWith(u8, rest, "input")) {
            return self.resolveInputPath(rest);
        } else if (mem.startsWith(u8, rest, "steps.")) {
            return self.resolveStepPath(rest[6..]); // Skip "steps."
        } else if (mem.startsWith(u8, rest, "flo.")) {
            return self.resolveFloPath(rest[4..]); // Skip "flo."
        }

        return error.UnknownPathPrefix;
    }

    /// Resolve $.input or $.input.field.subfield
    fn resolveInputPath(self: *Self, path: []const u8) !?[]u8 {
        const input_json = self.input orelse return null;

        // Just $.input - return the whole input
        if (mem.eql(u8, path, "input")) {
            return try self.allocator.dupe(u8, input_json);
        }

        // $.input.something - extract nested field
        if (path.len > 6 and mem.startsWith(u8, path, "input.")) {
            const field_path = path[6..]; // Skip "input."
            return self.extractJsonField(input_json, field_path);
        }

        return error.InvalidPath;
    }

    /// Resolve $.steps.{name}.output or $.steps.{name}.output.field
    fn resolveStepPath(self: *Self, path: []const u8) !?[]u8 {
        const outputs = self.step_outputs orelse return null;

        // Find step name (until next '.')
        const dot_pos = mem.indexOf(u8, path, ".") orelse return error.InvalidPath;
        const step_name = path[0..dot_pos];
        const rest = path[dot_pos + 1 ..]; // After the step name

        // Get step output
        const step = outputs.get(step_name) orelse return null;

        // $.steps.{name}.output - return whole output
        if (mem.eql(u8, rest, "output")) {
            return try self.allocator.dupe(u8, step.output);
        }

        // $.steps.{name}.outcome - return outcome as a JSON string (quoted),
        // so the mapper's JSON re-parse accepts it. A bare word like `success`
        // is not valid JSON and would otherwise fall back to the literal path.
        if (mem.eql(u8, rest, "outcome")) {
            const result = try self.allocator.alloc(u8, step.outcome.len + 2);
            result[0] = '"';
            @memcpy(result[1 .. result.len - 1], step.outcome);
            result[result.len - 1] = '"';
            return result;
        }

        // $.steps.{name}.output.field - extract nested field
        if (mem.startsWith(u8, rest, "output.")) {
            const field_path = rest[7..]; // Skip "output."
            return self.extractJsonField(step.output, field_path);
        }

        return error.InvalidPath;
    }

    /// Resolve $.flo.* meta fields
    fn resolveFloPath(self: *Self, path: []const u8) !?[]u8 {
        if (mem.eql(u8, path, "timestamp")) {
            // Return timestamp as JSON number
            var buf: [24]u8 = undefined;
            const formatted = std.fmt.bufPrint(&buf, "{d}", .{self.timestamp_ms}) catch return error.InvalidTimestamp;
            return try self.allocator.dupe(u8, formatted);
        }

        if (mem.eql(u8, path, "run_id")) {
            // Return run_id as JSON string (quoted)
            const result = try self.allocator.alloc(u8, self.run_id.len + 2);
            result[0] = '"';
            @memcpy(result[1 .. result.len - 1], self.run_id);
            result[result.len - 1] = '"';
            return result;
        }

        return error.UnknownFloField;
    }

    /// Extract a nested field from JSON
    /// Supports dot-notation: "company.email" extracts obj.company.email
    fn extractJsonField(self: *Self, json: []const u8, field_path: []const u8) !?[]u8 {
        if (!json_depth.within(json)) return error.JsonTooDeep;
        // Parse the JSON
        const parsed = std.json.parseFromSlice(std.json.Value, self.allocator, json, .{}) catch {
            return error.InvalidJson;
        };
        defer parsed.deinit();

        // Navigate through the path
        var current = parsed.value;
        var remaining = field_path;

        while (remaining.len > 0) {
            // Get next field name
            const dot_pos = mem.indexOf(u8, remaining, ".");
            const field_name = if (dot_pos) |pos| remaining[0..pos] else remaining;
            remaining = if (dot_pos) |pos| remaining[pos + 1 ..] else "";

            // Navigate into object
            switch (current) {
                .object => |obj| {
                    if (obj.get(field_name)) |val| {
                        current = val;
                    } else {
                        return null; // Field not found
                    }
                },
                else => return null, // Not an object, can't navigate
            }
        }

        // Stringify the result
        return try std.json.Stringify.valueAlloc(self.allocator, current, .{});
    }
};

// =============================================================================
// Helpers
// =============================================================================

/// Resolve JSONPath references in a step input JSON
/// String values starting with "$." are treated as path references
/// Example: {"domain": "$.input.company_domain"} → {"domain": "acme.com"}
pub fn resolveInput(
    allocator: Allocator,
    input_json: []const u8,
    workflow_input: ?[]const u8,
    step_outputs: ?*const StepOutputMap,
    run_id: []const u8,
    timestamp_ms: i64,
) ![]u8 {
    if (!json_depth.within(input_json)) return error.JsonTooDeep;

    // Fast path: no path references
    if (mem.indexOf(u8, input_json, "$.") == null) {
        return try allocator.dupe(u8, input_json);
    }

    var resolver = PathResolver.init(allocator, workflow_input, step_outputs, run_id, timestamp_ms);

    // Parse input JSON
    const parsed = std.json.parseFromSlice(std.json.Value, allocator, input_json, .{}) catch |err| {
        log.warn("Failed to parse step input JSON: {}", .{err});
        return try allocator.dupe(u8, input_json);
    };
    defer parsed.deinit();

    // Resolve path references in the JSON tree
    const resolved = try resolveJsonValue(allocator, &resolver, parsed.value, 0);
    defer freeJsonValue(allocator, resolved);

    // Stringify back to JSON
    return std.json.Stringify.valueAlloc(allocator, resolved, .{});
}

/// Recursively resolve path references in JSON values. `depth` is how
/// many containers enclose `value`; the tree built nests at most
/// `json_depth.MAX_DEPTH` levels, references' values included.
/// Returns a fully-owned JSON tree that must be freed with freeJsonValue.
fn resolveJsonValue(allocator: Allocator, resolver: *PathResolver, value: std.json.Value, depth: usize) !std.json.Value {
    switch (value) {
        .object, .array => if (depth >= json_depth.MAX_DEPTH) return error.JsonTooDeep,
        else => {},
    }
    return switch (value) {
        .string => |s| {
            // Check if string is a path reference
            if (s.len > 2 and s[0] == '$' and s[1] == '.') {
                // Resolve the path
                if (try resolver.resolve(s)) |resolved| {
                    defer allocator.free(resolved);
                    // Parse the resolved value as JSON
                    const parsed = std.json.parseFromSlice(std.json.Value, allocator, resolved, .{}) catch {
                        // If not valid JSON, keep as owned copy of original string
                        return .{ .string = try allocator.dupe(u8, s) };
                    };
                    defer parsed.deinit();
                    // Clone the parsed value since we're deferring deinit
                    return cloneJsonValue(allocator, parsed.value, depth);
                } else {
                    // Path not found, return null
                    return .null;
                }
            }
            // Not a path reference — return owned copy
            return .{ .string = try allocator.dupe(u8, s) };
        },
        .object => |obj| {
            var new: std.json.Value = .{ .object = .empty };
            errdefer freeJsonValue(allocator, new);
            var iter = obj.iterator();
            while (iter.next()) |entry| {
                const owned_key = try allocator.dupe(u8, entry.key_ptr.*);
                errdefer allocator.free(owned_key);
                const resolved_val = try resolveJsonValue(allocator, resolver, entry.value_ptr.*, depth + 1);
                errdefer freeJsonValue(allocator, resolved_val);
                try new.object.put(allocator, owned_key, resolved_val);
            }
            return new;
        },
        .array => |arr| {
            var new: std.json.Value = .{ .array = try std.json.Array.initCapacity(allocator, arr.items.len) };
            errdefer freeJsonValue(allocator, new);
            for (arr.items) |item| {
                const resolved_item = try resolveJsonValue(allocator, resolver, item, depth + 1);
                new.array.appendAssumeCapacity(resolved_item);
            }
            return new;
        },
        // A number too big for i64 is text in the parsed tree: copied, so
        // the tree built owns it, as it owns its strings.
        .number_string => |s| .{ .number_string = try allocator.dupe(u8, s) },
        else => value, // bool, integer, float, null: value types, no alloc needed
    };
}

/// Deep clone a JSON value enclosed by `depth` containers, to at most
/// `json_depth.MAX_DEPTH` levels in all.
fn cloneJsonValue(allocator: Allocator, value: std.json.Value, depth: usize) !std.json.Value {
    switch (value) {
        .object, .array => if (depth >= json_depth.MAX_DEPTH) return error.JsonTooDeep,
        else => {},
    }
    return switch (value) {
        .string => |s| .{ .string = try allocator.dupe(u8, s) },
        .object => |obj| {
            var new: std.json.Value = .{ .object = .empty };
            errdefer freeJsonValue(allocator, new);
            var iter = obj.iterator();
            while (iter.next()) |entry| {
                const cloned_key = try allocator.dupe(u8, entry.key_ptr.*);
                errdefer allocator.free(cloned_key);
                const cloned_val = try cloneJsonValue(allocator, entry.value_ptr.*, depth + 1);
                errdefer freeJsonValue(allocator, cloned_val);
                try new.object.put(allocator, cloned_key, cloned_val);
            }
            return new;
        },
        .array => |arr| {
            var new: std.json.Value = .{ .array = try std.json.Array.initCapacity(allocator, arr.items.len) };
            errdefer freeJsonValue(allocator, new);
            for (arr.items) |item| {
                new.array.appendAssumeCapacity(try cloneJsonValue(allocator, item, depth + 1));
            }
            return new;
        },
        .number_string => |s| .{ .number_string = try allocator.dupe(u8, s) },
        else => value,
    };
}

/// Free a dynamically-constructed JSON value tree (inverse of cloneJsonValue).
/// Only frees values that were allocated by resolveJsonValue/cloneJsonValue,
/// not values borrowed from a parsed tree.
fn freeJsonValue(allocator: Allocator, value: std.json.Value) void {
    switch (value) {
        .string, .number_string => |s| allocator.free(s),
        .object => |obj| {
            var it = obj.iterator();
            while (it.next()) |entry| {
                allocator.free(entry.key_ptr.*);
                freeJsonValue(allocator, entry.value_ptr.*);
            }
            // ObjectMap = StringArrayHashMap(Value) (unmanaged in 0.16 — deinit takes allocator)
            var mut_obj = obj;
            mut_obj.deinit(allocator);
        },
        .array => |arr| {
            for (arr.items) |item| {
                freeJsonValue(allocator, item);
            }
            // Array = array_list.Managed(Value) (deinit takes no allocator)
            var mut_arr = arr;
            mut_arr.deinit();
        },
        else => {},
    }
}

// =============================================================================
// Tests
// =============================================================================

test "PathResolver: resolve $.input" {
    const allocator = std.testing.allocator;
    var resolver = PathResolver.init(
        allocator,
        \\{"customer_id": "cust_123", "amount": 100}
    ,
        null,
        "run_abc",
        1_700_000_000_000,
    );

    const result = try resolver.resolve("$.input");
    defer if (result) |r| allocator.free(r);

    try std.testing.expect(result != null);
    try std.testing.expectEqualStrings(
        \\{"customer_id": "cust_123", "amount": 100}
    , result.?);
}

test "PathResolver: resolve $.input.customer_id" {
    const allocator = std.testing.allocator;
    var resolver = PathResolver.init(
        allocator,
        \\{"customer_id": "cust_123", "amount": 100}
    ,
        null,
        "run_abc",
        1_700_000_000_000,
    );

    const result = try resolver.resolve("$.input.customer_id");
    defer if (result) |r| allocator.free(r);

    try std.testing.expect(result != null);
    try std.testing.expectEqualStrings("\"cust_123\"", result.?);
}

test "PathResolver: resolve $.flo.run_id" {
    const allocator = std.testing.allocator;
    var resolver = PathResolver.init(allocator, null, null, "run_xyz", 1_700_000_000_000);

    const result = try resolver.resolve("$.flo.run_id");
    defer if (result) |r| allocator.free(r);

    try std.testing.expect(result != null);
    try std.testing.expectEqualStrings("\"run_xyz\"", result.?);
}

test "PathResolver: resolve $.flo.timestamp" {
    const allocator = std.testing.allocator;
    var resolver = PathResolver.init(allocator, null, null, "run_xyz", 1_700_000_000_000);

    const result = try resolver.resolve("$.flo.timestamp");
    defer if (result) |r| allocator.free(r);

    // The time the caller gave, as a number: never a clock read here.
    try std.testing.expectEqualStrings("1700000000000", result.?);
}

test "PathResolver: resolve $.steps.step_name.output" {
    const allocator = std.testing.allocator;

    // Build step outputs
    var outputs = StepOutputMap.init();
    defer outputs.deinit(allocator);

    try outputs.put(allocator, "validate",
        \\{"valid": true, "score": 95}
    , "success");

    var resolver = PathResolver.init(allocator, null, &outputs, "run_test", 1_700_000_000_000);

    const result = try resolver.resolve("$.steps.validate.output");
    defer if (result) |r| allocator.free(r);

    try std.testing.expect(result != null);
    try std.testing.expectEqualStrings(
        \\{"valid": true, "score": 95}
    , result.?);
}

test "PathResolver: resolve $.steps.step_name.output.field" {
    const allocator = std.testing.allocator;

    var outputs = StepOutputMap.init();
    defer outputs.deinit(allocator);

    try outputs.put(allocator, "enrich",
        \\{"email": "test@example.com", "verified": true}
    , "success");

    var resolver = PathResolver.init(allocator, null, &outputs, "run_test", 1_700_000_000_000);

    const result = try resolver.resolve("$.steps.enrich.output.email");
    defer if (result) |r| allocator.free(r);

    try std.testing.expect(result != null);
    try std.testing.expectEqualStrings("\"test@example.com\"", result.?);
}

test "PathResolver: resolveInput with path references" {
    const allocator = std.testing.allocator;

    var outputs = StepOutputMap.init();
    defer outputs.deinit(allocator);

    try outputs.put(allocator, "step1",
        \\{"value": 42, "name": "test"}
    , "success");

    const input =
        \\{"step1_val": "$.steps.step1.output.value", "run": "$.flo.run_id"}
    ;

    const result = try resolveInput(allocator, input, null, &outputs, "run_123", 1_700_000_000_000);
    defer allocator.free(result);

    // The resolved JSON should have the values replaced
    try std.testing.expectEqualStrings(
        \\{"step1_val":42,"run":"run_123"}
    , result);
}

test "PathResolver: composed workflow output mapping" {
    const allocator = std.testing.allocator;

    var outputs = StepOutputMap.init();
    defer outputs.deinit(allocator);

    try outputs.put(allocator, "validate_order",
        \\{"valid": true, "orderId": "ORD-123"}
    , "success");
    try outputs.put(allocator, "charge_payment",
        \\{"charged": true, "orderId": "ORD-123", "amount": 99.99}
    , "success");
    try outputs.put(allocator, "ship_order",
        \\{"shipped": true, "orderId": "ORD-123", "trackingId": "TRK-42"}
    , "success");

    const workflow_input =
        \\{"orderId": "ORD-123", "amount": 99.99}
    ;
    const output_mapping =
        \\{"order_id": "$.input.orderId", "tracking_id": "$.steps.ship_order.output.trackingId", "amount_charged": "$.steps.charge_payment.output.amount", "run_id": "$.flo.run_id"}
    ;

    const result = try resolveInput(allocator, output_mapping, workflow_input, &outputs, "wfr-ABC123", 1_700_000_000_000);
    defer allocator.free(result);

    // Verify all fields resolved correctly
    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, result, .{});
    defer parsed.deinit();
    const obj = parsed.value.object;

    try std.testing.expectEqualStrings("ORD-123", obj.get("order_id").?.string);
    try std.testing.expectEqualStrings("TRK-42", obj.get("tracking_id").?.string);
    try std.testing.expect(obj.get("amount_charged").?.float == 99.99);
    try std.testing.expectEqualStrings("wfr-ABC123", obj.get("run_id").?.string);
}

test "PathResolver: direct step output passthrough" {
    const allocator = std.testing.allocator;

    var outputs = StepOutputMap.init();
    defer outputs.deinit(allocator);

    // Step output could be any raw bytes (JSON, binary, etc.)
    try outputs.put(allocator, "ship_order",
        \\{"shipped": true, "trackingId": "TRK-42", "binaryRef": "s3://bucket/audio.wav"}
    , "success");

    var resolver = PathResolver.init(allocator, null, &outputs, "wfr-test", 1_700_000_000_000);

    // Direct passthrough — resolves the whole step output
    const result = try resolver.resolve("$.steps.ship_order.output");
    defer allocator.free(result.?);
    try std.testing.expectEqualStrings(
        \\{"shipped": true, "trackingId": "TRK-42", "binaryRef": "s3://bucket/audio.wav"}
    , result.?);
}

test "resolveInput: a mapping's result nests at most 128 levels" {
    const allocator = std.testing.allocator;
    for ([_]usize{ 128, 129, 300 }) |n| {
        const input = try json_depth.nestedArrays(allocator, n);
        defer allocator.free(input);

        // The whole input, as the mapping's root.
        if (n <= json_depth.MAX_DEPTH) {
            const out = try resolveInput(allocator, "\"$.input\"", input, null, "run_test", 1_700_000_000_000);
            defer allocator.free(out);
            try std.testing.expectEqualStrings(input, out);
        } else {
            try std.testing.expectError(error.JsonTooDeep, resolveInput(allocator, "\"$.input\"", input, null, "run_test", 1_700_000_000_000));
        }

        // One level inside an object: the object's level counts too.
        const inner = input[1 .. input.len - 1];
        if (n <= json_depth.MAX_DEPTH) {
            const out = try resolveInput(allocator, "{\"x\":\"$.input\"}", inner, null, "run_test", 1_700_000_000_000);
            allocator.free(out);
        } else {
            try std.testing.expectError(error.JsonTooDeep, resolveInput(allocator, "{\"x\":\"$.input\"}", inner, null, "run_test", 1_700_000_000_000));
        }
    }
}

test "PathResolver: a field read from input nested past 128 levels fails" {
    const allocator = std.testing.allocator;
    for ([_]usize{ 128, 129, 300 }) |n| {
        // {"a": <n-1 arrays>} nests n levels.
        const arrays = try json_depth.nestedArrays(allocator, n - 1);
        defer allocator.free(arrays);
        const input = try std.fmt.allocPrint(allocator, "{{\"a\":{s}}}", .{arrays});
        defer allocator.free(input);

        var resolver = PathResolver.init(allocator, input, null, "run_test", 1_700_000_000_000);
        if (n <= json_depth.MAX_DEPTH) {
            const out = (try resolver.resolve("$.input.a")).?;
            defer allocator.free(out);
            try std.testing.expectEqualStrings(arrays, out);
        } else {
            try std.testing.expectError(error.JsonTooDeep, resolver.resolve("$.input.a"));
        }
    }
}

test "resolveInput: a mapping nested past 128 levels fails" {
    const allocator = std.testing.allocator;
    const arrays = try json_depth.nestedArrays(allocator, 129);
    defer allocator.free(arrays);
    const mapping = try std.fmt.allocPrint(allocator, "{s}\"$.input\"{s}", .{ arrays[0..129], arrays[129..] });
    defer allocator.free(mapping);
    try std.testing.expectError(error.JsonTooDeep, resolveInput(allocator, mapping, "1", null, "run_test", 1_700_000_000_000));
}

test "resolveInput: a referenced integer too big for i64 comes through intact" {
    const out = try resolveInput(std.testing.allocator, "{\"n\": \"$.input.big\", \"m\": \"$.input\"}", "{\"big\": 123456789012345678901234567890}", null, "run-1", 1_700_000_000_000);
    defer std.testing.allocator.free(out);
    try std.testing.expect(std.mem.indexOf(u8, out, "\"n\":123456789012345678901234567890") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "\"m\":{\"big\":123456789012345678901234567890}") != null);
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
