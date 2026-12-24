//! KV Lookup Operator
//!
//! Enriches or filters streaming records by looking up keys in KV storage.
//! The lookup key is constructed via a **template** string that gives the
//! developer full control — no hidden separators or conventions.
//!
//! ## Modes
//!
//!   - **filter** (default): Drop the record if the constructed key is
//!     not found in KV storage.
//!   - **enrich**: Attach the KV value to the record as a JSON field.
//!     Records with no matching key pass through unchanged.
//!
//! ## lookup_key template syntax
//!
//! Templates mix literal text with `${<jsonpath>}` placeholders that are
//! resolved against the record's JSON value at runtime:
//!
//!   - `"account:${$.account_id}"`     — colon separator
//!   - `"accounts/${$.account_id}"`    — slash separator
//!   - `"${$.account_id}"`            — no prefix at all
//!   - `"user.${$.org}.${$.user_id}"` — composite multi-field key
//!
//! If no key can be made (the record is not valid JSON, has no string at a
//! placeholder's path, or gives a key no KV holds: empty, or too long), in
//! `filter` mode the record is skipped, counted with the reason; in `enrich`
//! mode it passes through unchanged.
//!
//! ## YAML example
//!
//! ```yaml
//! operators:
//!   - type: kv_lookup
//!     name: check-account
//!     lookup_key: "account:${$.account_id}"
//!     namespace: default
//!     mode: filter       # filter | enrich (default: filter)
//!     enrich_field: _kv  # JSON field name for enriched value (enrich mode only)
//! ```
//!
//! ## Runtime behaviour
//!
//! The operator does **not** call into KV storage directly — it has no
//! reference to a Shard or Partition. Instead, the processing handler
//! wires a `KvLookupFn` callback at job startup. The callback reads the KV
//! of the shard the job runs on. A job with a lookup is refused on a server
//! of more than one shard, at submit and when a stored job starts, so that
//! KV holds every key. During unit tests a simple HashMap stub is injected.

const std = @import("std");
const Allocator = std.mem.Allocator;
const path_segments = @import("path_segments.zig");
const Meter = @import("../record_memory.zig").Meter;
const Operator = @import("../operator.zig").Operator;
const context_mod = @import("../context.zig");
const OperatorContext = context_mod.OperatorContext;
const record_mod = @import("../record.zig");
const ProcessingRecord = record_mod.ProcessingRecord;
const MAX_KEY = @import("../../protocol/limits.zig").MAX_QUALIFIED_KEY;

pub const Mode = enum {
    filter,
    enrich,

    pub fn fromString(s: []const u8) ?Mode {
        if (std.mem.eql(u8, s, "filter")) return .filter;
        if (std.mem.eql(u8, s, "enrich")) return .enrich;
        return null;
    }
};

/// A segment of the compiled lookup_key template.
const TemplatePart = union(enum) {
    /// Literal text copied verbatim.
    literal: []const u8,
    /// JSONPath segments to resolve against the record value.
    json_path: []const []const u8,
};

/// Callback signature used to perform the actual KV get.
/// Accepts namespace + key, returns value or null. It counts what its search
/// reads on `meter` before it searches: only it knows how many keys there are.
pub const KvLookupFn = *const fn (ctx: *anyopaque, namespace: []const u8, key: []const u8, meter: ?*Meter) error{OutOfMemory}!?[]const u8;

pub const KvLookupOperator = struct {
    name: []const u8,
    mode: Mode,
    namespace: []const u8,
    enrich_field: []const u8,

    /// Compiled template parts (owned).
    parts: []const TemplatePart,
    /// Flat storage for all json_path segment slices.
    segment_storage: []const []const u8,
    /// Owned copy of the template string (literal parts reference this).
    template_owned: []const u8,
    /// Owned copies of json_path segment strings.
    segment_strings_owned: []const u8,

    /// KV lookup callback — wired by the processing handler at job startup.
    lookup_fn: ?KvLookupFn = null,
    lookup_ctx: ?*anyopaque = null,

    /// Scratch buffer for building the lookup key at runtime (avoids alloc per record).
    key_buf: [MAX_KEY]u8 = undefined,

    const Self = @This();

    pub fn init(
        allocator: Allocator,
        name: []const u8,
        lookup_key_template: []const u8,
        namespace: []const u8,
        mode: Mode,
        enrich_field: []const u8,
    ) !Self {
        // Own all string inputs — they may be freed after init returns.
        const owned_name = try allocator.dupe(u8, name);
        errdefer allocator.free(owned_name);
        const owned_namespace = try allocator.dupe(u8, namespace);
        errdefer allocator.free(owned_namespace);
        const owned_enrich = try allocator.dupe(u8, enrich_field);
        errdefer allocator.free(owned_enrich);
        const owned_template = try allocator.dupe(u8, lookup_key_template);
        errdefer allocator.free(owned_template);

        // Store segment index ranges temporarily (start, end) for each json_path part.
        // We'll rebase them against the final segment_storage slice after toOwnedSlice.
        const IndexRange = struct { start: usize, end: usize };
        var parts_list: std.ArrayListUnmanaged(TemplatePart) = .empty;
        errdefer parts_list.deinit(allocator);
        var ranges_list: std.ArrayListUnmanaged(IndexRange) = .empty;
        errdefer ranges_list.deinit(allocator);
        var all_segments: std.ArrayListUnmanaged([]const u8) = .empty;
        errdefer all_segments.deinit(allocator);

        // Accumulate all json_path segment characters for bulk duplication
        var seg_chars: std.ArrayListUnmanaged(u8) = .empty;
        errdefer seg_chars.deinit(allocator);

        // Parse the template: split on ${...} placeholders
        // Use owned_template so literal slices reference owned memory.
        var i: usize = 0;
        while (i < owned_template.len) {
            // Look for next "${" starting from i
            if (std.mem.indexOfPos(u8, owned_template, i, "${")) |start| {
                // Emit literal before the placeholder
                if (start > i) {
                    try parts_list.append(allocator, .{ .literal = owned_template[i..start] });
                    try ranges_list.append(allocator, .{ .start = 0, .end = 0 });
                }
                // Find closing "}"
                const end = std.mem.indexOfScalarPos(u8, owned_template, start + 2, '}') orelse {
                    // Malformed — treat rest as literal
                    try parts_list.append(allocator, .{ .literal = owned_template[start..] });
                    try ranges_list.append(allocator, .{ .start = 0, .end = 0 });
                    break;
                };
                const expr = owned_template[start + 2 .. end];
                // Parse JSONPath expression (strip "$." prefix, split on ".")
                const field_path = if (std.mem.startsWith(u8, expr, "$.")) expr[2..] else expr;
                const seg_start = all_segments.items.len;
                var iter = std.mem.splitScalar(u8, field_path, '.');
                while (iter.next()) |seg| {
                    if (seg.len > 0) {
                        // Record the segment's position in seg_chars for later rebasing
                        const char_start = seg_chars.items.len;
                        try seg_chars.appendSlice(allocator, seg);
                        // Temporarily store with offset info (will be rebased)
                        try all_segments.append(allocator, seg_chars.items[char_start..]);
                    }
                }
                const seg_end = all_segments.items.len;
                // Temporarily store a placeholder — will be rebased below
                try parts_list.append(allocator, .{ .json_path = &.{} });
                try ranges_list.append(allocator, .{ .start = seg_start, .end = seg_end });
                i = end + 1;
            } else {
                // No more placeholders — rest is literal
                if (i < owned_template.len) {
                    try parts_list.append(allocator, .{ .literal = owned_template[i..] });
                    try ranges_list.append(allocator, .{ .start = 0, .end = 0 });
                }
                break;
            }
        }

        // Finalize owned segment character storage
        const seg_strings_owned = try seg_chars.toOwnedSlice(allocator);
        errdefer allocator.free(seg_strings_owned);

        // Rebase segment slices to point into the stable owned storage.
        // We only need the .len from each entry (stored by value in all_segments),
        // then rebuild slices at the correct offset into seg_strings_owned.
        var seg_offset: usize = 0;
        for (all_segments.items) |*seg| {
            const len = seg.len;
            seg.* = seg_strings_owned[seg_offset..][0..len];
            seg_offset += len;
        }

        const segment_storage = try all_segments.toOwnedSlice(allocator);
        errdefer allocator.free(segment_storage);
        const parts = try parts_list.toOwnedSlice(allocator);
        errdefer allocator.free(parts);
        const ranges = try ranges_list.toOwnedSlice(allocator);
        defer allocator.free(ranges);

        // Rebase json_path slices against the final segment_storage
        for (parts, 0..) |*part, idx| {
            if (part.* == .json_path) {
                const r = ranges[idx];
                part.* = .{ .json_path = segment_storage[r.start..r.end] };
            }
        }

        return .{
            .name = owned_name,
            .mode = mode,
            .namespace = owned_namespace,
            .enrich_field = owned_enrich,
            .parts = parts,
            .segment_storage = segment_storage,
            .template_owned = owned_template,
            .segment_strings_owned = seg_strings_owned,
        };
    }

    pub fn deinit(self: *Self, allocator: Allocator) void {
        allocator.free(self.parts);
        allocator.free(self.segment_storage);
        allocator.free(self.template_owned);
        allocator.free(self.segment_strings_owned);
        allocator.free(self.name);
        allocator.free(self.namespace);
        allocator.free(self.enrich_field);
    }

    /// Wire the KV lookup callback. Called by the processing handler at job startup.
    pub fn setLookupFn(self: *Self, func: KvLookupFn, ctx: *anyopaque) void {
        self.lookup_fn = func;
        self.lookup_ctx = ctx;
    }

    pub fn operator(self: *Self) Operator {
        return .{
            .ptr = @ptrCast(self),
            .vtable = &vtable,
        };
    }

    const vtable = Operator.VTable{
        .processElement = processElement,
        .getName = getName,
        .close = close,
    };

    fn processElement(ptr: *anyopaque, rec: ProcessingRecord, ctx: *OperatorContext) !void {
        const self: *Self = @ptrCast(@alignCast(ptr));

        // Build the lookup key from the template
        const lookup_key = self.buildKey(rec.value, ctx.scratch(), ctx.meter) catch |err| {
            if (err == error.OutOfMemory) return error.OutOfMemory;
            // One it can't make a key from is a skip, counted, not a key
            // that isn't there; an enrich passes it on as it is.
            if (self.mode == .enrich) return ctx.emit(rec);
            return ctx.skip(switch (err) {
                error.OutOfMemory => unreachable,
                error.NotJson => "kv_lookup: the record isn't JSON its key template can read",
                error.NoField => "kv_lookup: the record has no string field its key template names",
                error.KeyEmpty => "kv_lookup: the record's lookup key is empty",
                error.KeyTooLong => std.fmt.comptimePrint("kv_lookup: the record's lookup key is longer than {d} bytes", .{MAX_KEY}),
            });
        };

        // Perform the KV lookup
        const lookup_fn = self.lookup_fn orelse {
            // No lookup function wired — pass through or drop
            if (self.mode == .enrich) try ctx.emit(rec);
            return;
        };
        const kv_value = try lookup_fn(self.lookup_ctx.?, self.namespace, lookup_key, ctx.meter);
        try ctx.step(if (kv_value) |v| v.len else 0);

        switch (self.mode) {
            .filter => {
                if (kv_value != null) {
                    try ctx.emit(rec);
                }
                // else: drop
            },
            .enrich => {
                if (kv_value) |val| {
                    // Build enriched JSON: add the KV value as a field
                    const enriched = self.enrichRecord(ctx, rec.value, val) catch |err| {
                        // Out of memory is no reason to write the record
                        // without its value.
                        if (err == error.OutOfMemory) return error.OutOfMemory;
                        // Not a JSON object — pass through unchanged
                        try ctx.emit(rec);
                        return;
                    };
                    try ctx.emitWithKey(rec.key, enriched, rec.event_time_ms);
                } else {
                    // Key not found — pass through unchanged
                    try ctx.emit(rec);
                }
            },
        }
    }

    fn getName(ptr: *anyopaque) []const u8 {
        const self: *Self = @ptrCast(@alignCast(ptr));
        return self.name;
    }

    fn close(_: *anyopaque) void {}

    // =========================================================================
    // Template resolution
    // =========================================================================

    /// The least bytes a key of `template` takes: its literal parts, split
    /// as `init` splits them; and whether that is all of it.
    pub fn literalBytes(template: []const u8) struct { bytes: usize, whole: bool } {
        var bytes: usize = 0;
        var i: usize = 0;
        while (std.mem.indexOfPos(u8, template, i, "${")) |start| {
            const end = std.mem.indexOfScalarPos(u8, template, start + 2, '}') orelse break;
            bytes += start - i;
            i = end + 1;
        } else return .{ .bytes = bytes + template.len - i, .whole = i == 0 };
        // An unclosed placeholder is a literal, with all before it.
        return .{ .bytes = bytes + template.len - i, .whole = i == 0 };
    }

    /// Build the lookup key by resolving the template against the record value,
    /// parsed once into `arena`. NoField if a JSONPath placeholder has no
    /// string there, NotJson when the record can't be read at all. Never a
    /// key no KV holds: an empty one, or one too long, which the KV's own
    /// lookup takes for granted it is not given.
    fn buildKey(self: *Self, value: []const u8, arena: std.mem.Allocator, meter: ?*Meter) error{ OutOfMemory, NotJson, NoField, KeyEmpty, KeyTooLong }![]const u8 {
        // Fast path: single literal part (no JSONPath resolution needed)
        if (self.parts.len == 1) {
            switch (self.parts[0]) {
                .literal => |lit| return if (lit.len > MAX_KEY) error.KeyTooLong else lit,
                .json_path => {},
            }
        }

        // Parse JSON once for all placeholder resolutions
        const root = std.json.parseFromSliceLeaky(std.json.Value, arena, value, .{}) catch |err|
            return if (err == error.OutOfMemory) error.OutOfMemory else error.NotJson;

        var pos: usize = 0;
        for (self.parts) |part| {
            switch (part) {
                .literal => |lit| {
                    if (pos + lit.len > self.key_buf.len) return error.KeyTooLong;
                    @memcpy(self.key_buf[pos..][0..lit.len], lit);
                    pos += lit.len;
                },
                .json_path => |segments| {
                    const resolved = try resolveJsonPath(meter, root, segments) orelse return error.NoField;
                    if (pos + resolved.len > self.key_buf.len) return error.KeyTooLong;
                    @memcpy(self.key_buf[pos..][0..resolved.len], resolved);
                    pos += resolved.len;
                },
            }
        }

        return if (pos == 0) error.KeyEmpty else self.key_buf[0..pos];
    }

    /// Walk JSON object by segment path and return string value.
    fn resolveJsonPath(meter: ?*Meter, root: std.json.Value, segments: []const []const u8) error{OutOfMemory}!?[]const u8 {
        return switch (try path_segments.find(meter, root, segments) orelse return null) {
            .string => |s| s,
            else => null,
        };
    }

    /// The record with the KV value added as `enrich_field`. The record must
    /// be a JSON object. A KV value that is a JSON object or array is added as
    /// that value; any other is added as a JSON string.
    fn enrichRecord(self: *const Self, ctx: *OperatorContext, record_value: []const u8, kv_value: []const u8) ![]const u8 {
        const scratch = ctx.scratch();
        const body = std.mem.trim(u8, record_value, " \t\n\r");
        if (body.len < 2 or body[0] != '{' or !try std.json.validate(scratch, body)) return error.NotAnObject;
        const inside = std.mem.trim(u8, body[1 .. body.len - 1], " \t\n\r");

        // Room for both and the field, so it grows only for a value written
        // as a string with escapes.
        var out: std.Io.Writer.Allocating = try .initCapacity(scratch, body.len + kv_value.len + self.enrich_field.len + 8);
        const w = &out.writer;
        w.writeAll(body[0 .. body.len - 1]) catch return error.OutOfMemory;
        if (inside.len > 0) w.writeByte(',') catch return error.OutOfMemory;
        std.json.Stringify.value(self.enrich_field, .{}, w) catch return error.OutOfMemory;
        w.writeByte(':') catch return error.OutOfMemory;
        const trimmed = std.mem.trim(u8, kv_value, " \t\n\r");
        const is_json = trimmed.len >= 2 and (trimmed[0] == '{' or trimmed[0] == '[') and try std.json.validate(scratch, trimmed);
        if (is_json) {
            w.writeAll(trimmed) catch return error.OutOfMemory;
        } else {
            std.json.Stringify.value(kv_value, .{}, w) catch return error.OutOfMemory;
        }
        w.writeByte('}') catch return error.OutOfMemory;
        return ctx.allocator.dupe(u8, out.written());
    }

    // =========================================================================
    // Test helpers
    // =========================================================================

    /// Build the lookup key for a given record value (test helper).
    pub fn buildKeyForTest(self: *Self, value: []const u8) ?[]const u8 {
        var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        defer arena.deinit();
        return self.buildKey(value, arena.allocator(), null) catch null;
    }
};

// =============================================================================
// Tests
// =============================================================================

test "KvLookupOperator — literalBytes counts the literal parts init makes" {
    for ([_][]const u8{ "", "k", "a:${$.x}", "${$.x}", "a${$.x}b${$.y}cd", "a${$.x", "a${$.x}b${$.y", "${}", "}a${$.x}}" }) |template| {
        var op = try KvLookupOperator.init(std.testing.allocator, "l", template, "default", .filter, "_kv");
        defer op.deinit(std.testing.allocator);
        var bytes: usize = 0;
        var whole = true;
        for (op.parts) |part| switch (part) {
            .literal => |lit| bytes += lit.len,
            .json_path => whole = false,
        };
        const got = KvLookupOperator.literalBytes(template);
        try std.testing.expectEqual(bytes, got.bytes);
        try std.testing.expectEqual(whole, got.whole);
    }
}

test "KvLookupOperator — template parsing: simple prefix" {
    const allocator = std.testing.allocator;
    var op = try KvLookupOperator.init(allocator, "test", "account:${$.account_id}", "default", .filter, "_kv");
    defer op.deinit(allocator);

    const key = op.buildKeyForTest("{\"account_id\":\"abc123\",\"amount\":100}");
    try std.testing.expect(key != null);
    try std.testing.expectEqualStrings("account:abc123", key.?);
}

test "KvLookupOperator — template parsing: no prefix" {
    const allocator = std.testing.allocator;
    var op = try KvLookupOperator.init(allocator, "test", "${$.id}", "default", .filter, "_kv");
    defer op.deinit(allocator);

    const key = op.buildKeyForTest("{\"id\":\"xyz\"}");
    try std.testing.expect(key != null);
    try std.testing.expectEqualStrings("xyz", key.?);
}

test "KvLookupOperator — template parsing: composite key" {
    const allocator = std.testing.allocator;
    var op = try KvLookupOperator.init(allocator, "test", "user.${$.org}.${$.user_id}", "default", .filter, "_kv");
    defer op.deinit(allocator);

    const key = op.buildKeyForTest("{\"org\":\"acme\",\"user_id\":\"42\"}");
    try std.testing.expect(key != null);
    try std.testing.expectEqualStrings("user.acme.42", key.?);
}

test "KvLookupOperator — template parsing: nested path" {
    const allocator = std.testing.allocator;
    var op = try KvLookupOperator.init(allocator, "test", "tx:${$.meta.txn_id}", "default", .filter, "_kv");
    defer op.deinit(allocator);

    const key = op.buildKeyForTest("{\"meta\":{\"txn_id\":\"t-99\"}}");
    try std.testing.expect(key != null);
    try std.testing.expectEqualStrings("tx:t-99", key.?);
}

test "KvLookupOperator — missing field returns null" {
    const allocator = std.testing.allocator;
    var op = try KvLookupOperator.init(allocator, "test", "account:${$.missing}", "default", .filter, "_kv");
    defer op.deinit(allocator);

    const key = op.buildKeyForTest("{\"account_id\":\"abc\"}");
    try std.testing.expect(key == null);
}

test "KvLookupOperator — invalid JSON returns null" {
    const allocator = std.testing.allocator;
    var op = try KvLookupOperator.init(allocator, "test", "${$.id}", "default", .filter, "_kv");
    defer op.deinit(allocator);

    const key = op.buildKeyForTest("not-json");
    try std.testing.expect(key == null);
}

test "KvLookupOperator — filter mode: drops when no lookup fn" {
    const allocator = std.testing.allocator;
    const OutputCollector = @import("../collector.zig").OutputCollector;
    const OperatorMetrics = @import("../context.zig").OperatorMetrics;

    var op = try KvLookupOperator.init(allocator, "filter-op", "${$.id}", "default", .filter, "_kv");
    defer op.deinit(allocator);

    var collector = OutputCollector.init(allocator);
    defer collector.deinit();
    var metrics = OperatorMetrics{};
    // An operator allocates in the chain's arena, as in a chain.
    var ctx_arena = std.heap.ArenaAllocator.init(allocator);
    defer ctx_arena.deinit();
    var ctx = @import("../context.zig").OperatorContext{
        .collector = &collector,
        .metrics = &metrics,
        .allocator = ctx_arena.allocator(),
        .current_processing_time_ms = 1000,
        .operator_name = "test",
    };

    const iface = op.operator();
    try iface.processElement(ProcessingRecord.init("k", "{\"id\":\"abc\"}", 100), &ctx);
    // No lookup_fn → filter drops
    try std.testing.expectEqual(@as(usize, 0), collector.count());
}

test "KvLookupOperator — enrich mode: passes through when no lookup fn" {
    const allocator = std.testing.allocator;
    const OutputCollector = @import("../collector.zig").OutputCollector;
    const OperatorMetrics = @import("../context.zig").OperatorMetrics;

    var op = try KvLookupOperator.init(allocator, "enrich-op", "${$.id}", "default", .enrich, "_kv");
    defer op.deinit(allocator);

    var collector = OutputCollector.init(allocator);
    defer collector.deinit();
    var metrics = OperatorMetrics{};
    // An operator allocates in the chain's arena, as in a chain.
    var ctx_arena = std.heap.ArenaAllocator.init(allocator);
    defer ctx_arena.deinit();
    var ctx = @import("../context.zig").OperatorContext{
        .collector = &collector,
        .metrics = &metrics,
        .allocator = ctx_arena.allocator(),
        .current_processing_time_ms = 1000,
        .operator_name = "test",
    };

    const iface = op.operator();
    try iface.processElement(ProcessingRecord.init("k", "{\"id\":\"abc\"}", 100), &ctx);
    // No lookup_fn → enrich passes through
    try std.testing.expectEqual(@as(usize, 1), collector.count());
}

test "KvLookupOperator — filter mode with stub lookup fn" {
    const allocator = std.testing.allocator;
    const OutputCollector = @import("../collector.zig").OutputCollector;
    const OperatorMetrics = @import("../context.zig").OperatorMetrics;

    // Stub KV store using a simple HashMap
    const StubKv = struct {
        map: std.StringHashMapUnmanaged([]const u8) = .{},
        fn lookup(ctx_ptr: *anyopaque, _: []const u8, key: []const u8, _: ?*Meter) error{OutOfMemory}!?[]const u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx_ptr));
            return self.map.get(key);
        }
    };

    var stub = StubKv{};
    stub.map.put(allocator, "account:alice", "active") catch unreachable;
    defer stub.map.deinit(allocator);

    var op = try KvLookupOperator.init(allocator, "filter-kv", "account:${$.account_id}", "default", .filter, "_kv");
    defer op.deinit(allocator);
    op.setLookupFn(StubKv.lookup, @ptrCast(&stub));

    var collector = OutputCollector.init(allocator);
    defer collector.deinit();
    var metrics = OperatorMetrics{};
    // An operator allocates in the chain's arena, as in a chain.
    var ctx_arena = std.heap.ArenaAllocator.init(allocator);
    defer ctx_arena.deinit();
    var ctx = @import("../context.zig").OperatorContext{
        .collector = &collector,
        .metrics = &metrics,
        .allocator = ctx_arena.allocator(),
        .current_processing_time_ms = 1000,
        .operator_name = "test",
    };

    const iface = op.operator();

    // Record with known account → passes filter
    try iface.processElement(ProcessingRecord.init("k1", "{\"account_id\":\"alice\"}", 100), &ctx);
    try std.testing.expectEqual(@as(usize, 1), collector.count());

    // Record with unknown account → dropped
    try iface.processElement(ProcessingRecord.init("k2", "{\"account_id\":\"bob\"}", 200), &ctx);
    try std.testing.expectEqual(@as(usize, 1), collector.count());
}

test "KvLookupOperator — getName" {
    const allocator = std.testing.allocator;
    var op = try KvLookupOperator.init(allocator, "my-lookup", "account:${$.id}", "default", .filter, "_kv");
    defer op.deinit(allocator);

    const iface = op.operator();
    try std.testing.expectEqualStrings("my-lookup", iface.getName());
}

test "KvLookupOperator — Mode.fromString" {
    try std.testing.expect(Mode.fromString("filter") == .filter);
    try std.testing.expect(Mode.fromString("enrich") == .enrich);
    try std.testing.expect(Mode.fromString("invalid") == null);
}

test "KvLookupOperator — literal-only template" {
    const allocator = std.testing.allocator;
    var op = try KvLookupOperator.init(allocator, "test", "static-key", "default", .filter, "_kv");
    defer op.deinit(allocator);

    // Literal template doesn't need valid JSON
    const key = op.buildKeyForTest("anything");
    try std.testing.expect(key != null);
    try std.testing.expectEqualStrings("static-key", key.?);
}

test "KvLookupOperator — slash separator" {
    const allocator = std.testing.allocator;
    var op = try KvLookupOperator.init(allocator, "test", "accounts/${$.id}", "default", .filter, "_kv");
    defer op.deinit(allocator);

    const key = op.buildKeyForTest("{\"id\":\"u-001\"}");
    try std.testing.expect(key != null);
    try std.testing.expectEqualStrings("accounts/u-001", key.?);
}

test "KvLookupOperator — enrich output is JSON for any KV value" {
    const allocator = std.testing.allocator;
    const OutputCollector = @import("../collector.zig").OutputCollector;
    const OperatorMetrics = @import("../context.zig").OperatorMetrics;
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();

    const StubKv = struct {
        value: []const u8,
        fn lookup(ctx_ptr: *anyopaque, _: []const u8, _: []const u8, _: ?*Meter) error{OutOfMemory}!?[]const u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx_ptr));
            return self.value;
        }
    };
    var op = try KvLookupOperator.init(allocator, "enrich-kv", "user:${$.id}", "default", .enrich, "tier");
    defer op.deinit(allocator);

    var collector = OutputCollector.init(allocator);
    defer collector.deinit();
    var metrics = OperatorMetrics{};
    var ctx = @import("../context.zig").OperatorContext{
        .collector = &collector,
        .metrics = &metrics,
        .allocator = arena.allocator(),
        .current_processing_time_ms = 0,
        .operator_name = "test",
    };
    const iface = op.operator();

    // A string with quotes and backslashes, and one that only looks like an
    // object, are both added as strings; a JSON object is added as itself.
    for ([_][]const u8{ "pre\"mium\\", "{\"a\":1},\"role\":\"admin\",\"z\":{}", "{\"level\":2}" }) |kv| {
        var stub = StubKv{ .value = kv };
        op.setLookupFn(StubKv.lookup, @ptrCast(&stub));
        collector.clear();
        try iface.processElement(ProcessingRecord.init("k", "{\"id\":\"u1\"}", 0), &ctx);
        const out = collector.drain();
        try std.testing.expectEqual(@as(usize, 1), out.len);
        const parsed = try std.json.parseFromSlice(std.json.Value, allocator, out[0].value, .{});
        defer parsed.deinit();
        try std.testing.expectEqual(@as(usize, 2), parsed.value.object.count());
        const tier = parsed.value.object.get("tier").?;
        if (tier == .string) try std.testing.expectEqualStrings(kv, tier.string) else try std.testing.expectEqual(@as(i64, 2), tier.object.get("level").?.integer);
    }

    // A record that isn't a JSON object passes through unchanged.
    var stub = StubKv{ .value = "x" };
    op.setLookupFn(StubKv.lookup, @ptrCast(&stub));
    collector.clear();
    const not_object = "{\"id\":\"u1\"} trailing}";
    try iface.processElement(ProcessingRecord.init("k", not_object, 0), &ctx);
    try std.testing.expectEqualStrings(not_object, collector.drain()[0].value);
}
