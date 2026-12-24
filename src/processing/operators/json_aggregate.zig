//! JSON Aggregate Operator (Declarative)
//!
//! A declarative aggregation operator that accumulates numeric values
//! extracted from JSON-encoded record values. Unlike AggregateOperator
//! (which takes Zig function pointers), this operator is configurable
//! entirely from YAML job definitions.
//!
//! Supported aggregation functions:
//!   - `sum`   — running sum of field values
//!   - `count` — count of records (field is optional)
//!   - `avg`   — arithmetic mean (sum / count)
//!   - `min`   — minimum observed value
//!   - `max`   — maximum observed value
//!
//! Window modes:
//!   - **Running** (no `window` config) — emit updated aggregate on every record
//!   - **Count-based** (`window: count`, `window_size: <n>`) —
//!     accumulate per-key, emit after every N records
//!
//! Output format (JSON):
//!   `{"value": <result>, "count": <n>}`
//!
//! Records are grouped by their key. If you need custom grouping,
//! chain a `keyby` operator before the aggregate.
//!
//! YAML examples:
//!   ```yaml
//!   # Running total (emit on every record)
//!   - type: aggregate
//!     name: running-total
//!     function: sum
//!     field: "$.amount"
//!
//!   # Average every 100 records per key
//!   - type: aggregate
//!     name: batch-avg
//!     function: avg
//!     field: "$.latency_ms"
//!     window: count
//!     window_size: 100
//!   ```

const std = @import("std");
const Allocator = std.mem.Allocator;
const path_segments = @import("path_segments.zig");
const json_out = @import("json_out.zig");
const Operator = @import("../operator.zig").Operator;
const OperatorContext = @import("../context.zig").OperatorContext;
const record_mod = @import("../record.zig");
const ProcessingRecord = record_mod.ProcessingRecord;

pub const JsonAggregateOperator = struct {
    name: []const u8,
    allocator: Allocator,

    // -- Configuration (immutable after init) --

    function: AggFunction,
    /// Pre-split JSONPath field segments (null for count without field)
    field_segments: ?[]const []const u8,
    window: WindowConfig,

    // -- Per-key state --

    groups: std.ArrayHashMapUnmanaged([]const u8, Group, KeyContext, true),
    keys: KeyContext,

    /// Keys come from records, so where one lands mustn't be known outside:
    /// a keyed hash, with a key of the table's own. The table's order is
    /// never used, so the key changes nothing that is answered.
    const KeyContext = struct {
        key: [16]u8,

        const SipHash = std.crypto.auth.siphash.SipHash64(1, 3);

        fn random() KeyContext {
            var c: KeyContext = undefined;
            @import("stdx").io.instance().random(&c.key);
            return c;
        }

        pub fn hash(c: KeyContext, key: []const u8) u32 {
            return @truncate(SipHash.toInt(key, &c.key));
        }

        pub fn eql(_: KeyContext, a: []const u8, b: []const u8, _: usize) bool {
            return std.mem.eql(u8, a, b);
        }
    };

    // =========================================================================
    // Types
    // =========================================================================

    pub const AggFunction = enum {
        sum,
        count,
        avg,
        min,
        max,

        pub fn fromString(s: []const u8) ?AggFunction {
            if (std.mem.eql(u8, s, "sum")) return .sum;
            if (std.mem.eql(u8, s, "count")) return .count;
            if (std.mem.eql(u8, s, "avg")) return .avg;
            if (std.mem.eql(u8, s, "min")) return .min;
            if (std.mem.eql(u8, s, "max")) return .max;
            return null;
        }

        pub fn toStr(self: AggFunction) []const u8 {
            return switch (self) {
                .sum => "sum",
                .count => "count",
                .avg => "avg",
                .min => "min",
                .max => "max",
            };
        }
    };

    pub const WindowConfig = union(enum) {
        /// Running aggregate — emit on every input record
        none,
        /// Count-based window — emit after N records per key; a key holds
        /// state only while its window is open
        tumbling_count: u64,
    };

    pub const Group = struct {
        sum: f64 = 0,
        count: u64 = 0,
        min: f64 = std.math.floatMax(f64),
        max: f64 = -std.math.floatMax(f64),

        fn addValue(self: *Group, val: f64) void {
            self.sum += val;
            self.count += 1;
            if (val < self.min) self.min = val;
            if (val > self.max) self.max = val;
        }

        fn addCount(self: *Group) void {
            self.count += 1;
        }

        fn getResult(self: *const Group, function: AggFunction) f64 {
            return switch (function) {
                .sum => self.sum,
                .count => @floatFromInt(self.count),
                .avg => if (self.count > 0) self.sum / @as(f64, @floatFromInt(self.count)) else 0,
                .min => if (self.count > 0) self.min else 0,
                .max => if (self.count > 0) self.max else 0,
            };
        }
    };

    const Self = @This();

    // =========================================================================
    // Lifecycle
    // =========================================================================

    pub fn init(
        allocator: Allocator,
        name: []const u8,
        function: AggFunction,
        field_expression: ?[]const u8,
        window: WindowConfig,
    ) !Self {
        const segments: ?[]const []const u8 = if (field_expression) |expr|
            try path_segments.splitOwned(allocator, expr, .skip)
        else
            null;
        errdefer if (segments) |segs| path_segments.free(allocator, segs);

        return .{
            .name = try allocator.dupe(u8, name),
            .allocator = allocator,
            .function = function,
            .field_segments = segments,
            .window = window,
            .groups = .empty,
            .keys = .random(),
        };
    }

    pub fn deinit(self: *Self) void {
        // Free duped key strings
        for (self.groups.keys()) |k| {
            self.allocator.free(k);
        }
        self.groups.deinit(self.allocator);

        // Free field segments
        if (self.field_segments) |segs| {
            for (segs) |seg| self.allocator.free(seg);
            self.allocator.free(segs);
        }
        self.allocator.free(self.name);
    }

    /// Return an Operator interface backed by this aggregate operator
    pub fn operator(self: *Self) Operator {
        return .{
            .ptr = @ptrCast(self),
            .vtable = &vtable,
        };
    }

    // =========================================================================
    // Vtable
    // =========================================================================

    const vtable = Operator.VTable{
        .processElement = processElement,
        .getName = getName,
        .close = closeFn,
    };

    fn processElement(ptr: *anyopaque, rec: ProcessingRecord, ctx: *OperatorContext) !void {
        const self: *Self = @ptrCast(@alignCast(ptr));

        // Extract numeric value (for non-count functions)
        const numeric_val: ?f64 = if (self.function != .count) switch (try self.readField(ctx, rec.value)) {
            .number => |v| v,
            .not_json => return ctx.skip("aggregate: the record isn't JSON it can read"),
            .no_number => return ctx.skip("aggregate: the record's field isn't a number"),
        } else null;

        // The record's total, built apart and kept only once all that can
        // fail has not: a record that runs out of memory leaves the groups as
        // they were, a new key's included, so running it again counts it once.
        const found = self.groups.getPtrContext(rec.key, self.keys);
        var next: Group = if (found) |g| g.* else .{};
        if (numeric_val) |val| {
            next.addValue(val);
        } else {
            next.addCount();
        }

        const emits, const keeps = switch (self.window) {
            // Running aggregate: emit on every record
            .none => .{ true, true },
            // A window that emits leaves nothing to keep: the key's next
            // record starts a fresh one, so only keys with a window open hold
            // memory.
            .tumbling_count => |threshold| .{ next.count >= threshold, next.count < threshold },
        };
        const new = found == null and keeps;
        const output: ?[]const u8 = if (emits) try resultJson(ctx, rec.key, next.getResult(self.function), next.count) else null;
        if (new) {
            // Counted by its size, not as the map grows: one record would
            // otherwise pay for the whole table.
            try ctx.hold(rec.key.len + ENTRY_BYTES);
            try self.groups.ensureUnusedCapacityContext(self.allocator, 1, self.keys);
        }
        const new_key: ?[]u8 = if (new) try self.allocator.dupe(u8, rec.key) else null;
        errdefer if (new_key) |k| self.allocator.free(k);
        // `rec.key` is the input's, which lives as long as the outputs do.
        if (output) |value| try ctx.emit(.{
            .key = rec.key,
            .value = value,
            .event_time_ms = rec.event_time_ms,
            .source = record_mod.SourceRef.EMPTY,
            .headers = &.{},
        });

        // Nothing below fails.
        if (new_key) |k| {
            self.groups.putAssumeCapacityNoClobberContext(k, next, self.keys);
        } else if (keeps) {
            found.?.* = next;
        } else if (self.groups.fetchSwapRemoveContext(rec.key, self.keys)) |kv| {
            self.allocator.free(kv.key);
        } else return; // a window of one record: nothing was kept, nothing goes
        ctx.changed_state = true;
    }

    fn getName(ptr: *anyopaque) []const u8 {
        const self: *Self = @ptrCast(@alignCast(ptr));
        return self.name;
    }

    fn closeFn(ptr: *anyopaque) void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.deinit();
    }

    // =========================================================================
    // Helpers
    // =========================================================================

    /// What a group takes beside its key's bytes: its entry, its hash, and
    /// its place in the map's index.
    const ENTRY_BYTES = @sizeOf([]const u8) + @sizeOf(Group) + 2 * @sizeOf(u64);

    /// `{"key":<key>,"value":<result>,"count":<n>}`, the key escaped as a JSON
    /// string. A result past f64's range is written as null.
    fn resultJson(ctx: *OperatorContext, key: []const u8, result: f64, count: u64) error{OutOfMemory}![]u8 {
        var out: std.Io.Writer.Allocating = .init(ctx.scratch());
        var jw: std.json.Stringify = .{ .writer = &out.writer };
        writeResult(&jw, key, result, count) catch return error.OutOfMemory;
        return ctx.allocator.dupe(u8, out.written());
    }

    fn writeResult(jw: *std.json.Stringify, key: []const u8, result: f64, count: u64) std.json.Stringify.Error!void {
        try jw.beginObject();
        try jw.objectField("key");
        try jw.write(key);
        try jw.objectField("value");
        try json_out.writeNumber(jw, result);
        try jw.objectField("count");
        try jw.write(count);
        try jw.endObject();
    }

    const Read = union(enum) { number: f64, not_json, no_number };

    /// The record's field as a number. A whole number past what an i64
    /// holds parses as text, and is read as the number it is.
    fn readField(self: *const Self, ctx: *OperatorContext, value: []const u8) error{OutOfMemory}!Read {
        const segments = self.field_segments orelse return .no_number;

        const root = std.json.parseFromSliceLeaky(std.json.Value, ctx.scratch(), value, .{}) catch |err|
            return if (err == error.OutOfMemory) error.OutOfMemory else .not_json;

        return switch (try path_segments.find(ctx.meter, root, segments) orelse return .no_number) {
            .integer => |n| .{ .number = @floatFromInt(n) },
            .float => |f| .{ .number = f },
            .number_string => |t| if (std.fmt.parseFloat(f64, t)) |f| (if (std.math.isFinite(f)) .{ .number = f } else .no_number) else |_| .no_number,
            else => .no_number,
        };
    }

    // =========================================================================
    // Test helpers
    // =========================================================================

    /// Get the current group state for a key (for testing)
    pub fn getGroup(self: *const Self, key: []const u8) ?Group {
        return self.groups.getContext(key, self.keys);
    }

    /// Get the number of active groups (for testing)
    pub fn groupCount(self: *const Self) usize {
        return self.groups.count();
    }
};

// =============================================================================
// Tests
// =============================================================================

const OutputCollector = @import("../collector.zig").OutputCollector;
const OperatorMetrics = @import("../context.zig").OperatorMetrics;

test "JsonAggregateOperator — getName" {
    const allocator = std.testing.allocator;
    var agg = try JsonAggregateOperator.init(allocator, "hourly-sum", .sum, "$.amount", .none);
    defer agg.deinit();

    const op = agg.operator();
    try std.testing.expectEqualStrings("hourly-sum", op.getName());
}

test "JsonAggregateOperator — running sum" {
    const allocator = std.testing.allocator;
    var agg = try JsonAggregateOperator.init(allocator, "total", .sum, "$.amount", .none);
    defer agg.deinit();

    // What the operator emits lives in the context's arena, as in a chain.
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    var collector = OutputCollector.init(allocator);
    defer collector.deinit();
    var metrics = OperatorMetrics{};
    var ctx = OperatorContext{
        .collector = &collector,
        .metrics = &metrics,
        .allocator = arena.allocator(),
        .current_processing_time_ms = 0,
        .operator_name = "test-agg",
    };

    const op = agg.operator();

    try op.processElement(ProcessingRecord.init("k1", "{\"amount\":10}", 100), &ctx);
    try std.testing.expectEqual(@as(usize, 1), collector.count());

    try op.processElement(ProcessingRecord.init("k1", "{\"amount\":25.5}", 200), &ctx);
    try std.testing.expectEqual(@as(usize, 2), collector.count());

    // Check the aggregate state
    const group = agg.getGroup("k1").?;
    try std.testing.expectEqual(@as(f64, 35.5), group.sum);
    try std.testing.expectEqual(@as(u64, 2), group.count);

    collector.clear();
}

test "JsonAggregateOperator — running count" {
    const allocator = std.testing.allocator;
    var agg = try JsonAggregateOperator.init(allocator, "counter", .count, null, .none);
    defer agg.deinit();

    // What the operator emits lives in the context's arena, as in a chain.
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    var collector = OutputCollector.init(allocator);
    defer collector.deinit();
    var metrics = OperatorMetrics{};
    var ctx = OperatorContext{
        .collector = &collector,
        .metrics = &metrics,
        .allocator = arena.allocator(),
        .current_processing_time_ms = 0,
        .operator_name = "test-agg",
    };

    const op = agg.operator();

    try op.processElement(ProcessingRecord.init("k1", "any-data", 100), &ctx);
    try op.processElement(ProcessingRecord.init("k1", "more-data", 200), &ctx);
    try op.processElement(ProcessingRecord.init("k2", "other", 300), &ctx);

    try std.testing.expectEqual(@as(usize, 3), collector.count());
    try std.testing.expectEqual(@as(u64, 2), agg.getGroup("k1").?.count);
    try std.testing.expectEqual(@as(u64, 1), agg.getGroup("k2").?.count);
    try std.testing.expectEqual(@as(usize, 2), agg.groupCount());

    collector.clear();
}

test "JsonAggregateOperator — running avg" {
    const allocator = std.testing.allocator;
    var agg = try JsonAggregateOperator.init(allocator, "avg-latency", .avg, "$.latency", .none);
    defer agg.deinit();

    // What the operator emits lives in the context's arena, as in a chain.
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    var collector = OutputCollector.init(allocator);
    defer collector.deinit();
    var metrics = OperatorMetrics{};
    var ctx = OperatorContext{
        .collector = &collector,
        .metrics = &metrics,
        .allocator = arena.allocator(),
        .current_processing_time_ms = 0,
        .operator_name = "test-agg",
    };

    const op = agg.operator();

    try op.processElement(ProcessingRecord.init("svc", "{\"latency\":10}", 100), &ctx);
    try op.processElement(ProcessingRecord.init("svc", "{\"latency\":30}", 200), &ctx);

    const group = agg.getGroup("svc").?;
    try std.testing.expectEqual(@as(f64, 20), group.getResult(.avg));

    collector.clear();
}

test "JsonAggregateOperator — min and max" {
    const allocator = std.testing.allocator;
    var agg_min = try JsonAggregateOperator.init(allocator, "min-price", .min, "$.price", .none);
    defer agg_min.deinit();

    // What the operator emits lives in the context's arena, as in a chain.
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    var collector = OutputCollector.init(allocator);
    defer collector.deinit();
    var metrics = OperatorMetrics{};
    var ctx = OperatorContext{
        .collector = &collector,
        .metrics = &metrics,
        .allocator = arena.allocator(),
        .current_processing_time_ms = 0,
        .operator_name = "test-agg",
    };

    const op = agg_min.operator();

    try op.processElement(ProcessingRecord.init("k", "{\"price\":50}", 100), &ctx);
    try op.processElement(ProcessingRecord.init("k", "{\"price\":20}", 200), &ctx);
    try op.processElement(ProcessingRecord.init("k", "{\"price\":80}", 300), &ctx);

    const group = agg_min.getGroup("k").?;
    try std.testing.expectEqual(@as(f64, 20), group.getResult(.min));
    try std.testing.expectEqual(@as(f64, 80), group.getResult(.max));

    collector.clear();
}

test "JsonAggregateOperator — count-based tumbling window" {
    const allocator = std.testing.allocator;
    var agg = try JsonAggregateOperator.init(
        allocator,
        "batch-sum",
        .sum,
        "$.v",
        .{ .tumbling_count = 3 },
    );
    defer agg.deinit();

    // What the operator emits lives in the context's arena, as in a chain.
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    var collector = OutputCollector.init(allocator);
    defer collector.deinit();
    var metrics = OperatorMetrics{};
    var ctx = OperatorContext{
        .collector = &collector,
        .metrics = &metrics,
        .allocator = arena.allocator(),
        .current_processing_time_ms = 0,
        .operator_name = "test-agg",
    };

    const op = agg.operator();

    // First 2 records — no emission yet (threshold = 3)
    try op.processElement(ProcessingRecord.init("k1", "{\"v\":1}", 100), &ctx);
    try op.processElement(ProcessingRecord.init("k1", "{\"v\":2}", 200), &ctx);
    try std.testing.expectEqual(@as(usize, 0), collector.count());

    // Third record triggers emission
    try op.processElement(ProcessingRecord.init("k1", "{\"v\":3}", 300), &ctx);
    try std.testing.expectEqual(@as(usize, 1), collector.count());

    // The window emitted: its key is gone from the map.
    try std.testing.expect(agg.getGroup("k1") == null);
    try std.testing.expectEqual(@as(usize, 0), agg.groups.count());
    collector.clear();

    // A later record for it starts a fresh window: it counts from one, and
    // the next window sums only its own records.
    try op.processElement(ProcessingRecord.init("k1", "{\"v\":10}", 400), &ctx);
    try std.testing.expectEqual(@as(u64, 1), agg.getGroup("k1").?.count);
    try std.testing.expectEqual(@as(f64, 10), agg.getGroup("k1").?.sum);
    try op.processElement(ProcessingRecord.init("k1", "{\"v\":20}", 500), &ctx);
    try op.processElement(ProcessingRecord.init("k1", "{\"v\":30}", 600), &ctx);
    try std.testing.expectEqual(@as(usize, 1), collector.count());
    try std.testing.expect(std.mem.indexOf(u8, collector.drain()[0].value, "\"value\":60") != null);
    try std.testing.expect(agg.getGroup("k1") == null);
    collector.clear();
}

test "JsonAggregateOperator — nested JSON field" {
    const allocator = std.testing.allocator;
    var agg = try JsonAggregateOperator.init(allocator, "nested", .sum, "$.stats.value", .none);
    defer agg.deinit();

    // What the operator emits lives in the context's arena, as in a chain.
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    var collector = OutputCollector.init(allocator);
    defer collector.deinit();
    var metrics = OperatorMetrics{};
    var ctx = OperatorContext{
        .collector = &collector,
        .metrics = &metrics,
        .allocator = arena.allocator(),
        .current_processing_time_ms = 0,
        .operator_name = "test-agg",
    };

    const op = agg.operator();

    try op.processElement(ProcessingRecord.init("k", "{\"stats\":{\"value\":42}}", 100), &ctx);
    const group = agg.getGroup("k").?;
    try std.testing.expectEqual(@as(f64, 42), group.sum);

    collector.clear();
}

test "JsonAggregateOperator — skips non-numeric / missing field" {
    const allocator = std.testing.allocator;
    var agg = try JsonAggregateOperator.init(allocator, "strict", .sum, "$.amount", .none);
    defer agg.deinit();

    // What the operator emits lives in the context's arena, as in a chain.
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    var collector = OutputCollector.init(allocator);
    defer collector.deinit();
    var metrics = OperatorMetrics{};
    var ctx = OperatorContext{
        .collector = &collector,
        .metrics = &metrics,
        .allocator = arena.allocator(),
        .current_processing_time_ms = 0,
        .operator_name = "test-agg",
    };

    const op = agg.operator();

    // Missing field — record skipped, with why
    try std.testing.expectError(error.RecordSkipped, op.processElement(ProcessingRecord.init("k", "{\"other\":1}", 100), &ctx));
    try std.testing.expectEqualStrings("aggregate: the record's field isn't a number", ctx.skipped.?);
    try std.testing.expectEqual(@as(usize, 0), collector.count());
    try std.testing.expectEqual(@as(usize, 0), agg.groupCount());

    // Invalid JSON — record skipped
    try std.testing.expectError(error.RecordSkipped, op.processElement(ProcessingRecord.init("k", "not-json", 200), &ctx));
    try std.testing.expectEqualStrings("aggregate: the record isn't JSON it can read", ctx.skipped.?);
    try std.testing.expectEqual(@as(usize, 0), collector.count());

    // Non-numeric field — record skipped
    try std.testing.expectError(error.RecordSkipped, op.processElement(ProcessingRecord.init("k", "{\"amount\":\"text\"}", 300), &ctx));
    try std.testing.expectEqual(@as(usize, 0), collector.count());

    collector.clear();
}

test "JsonAggregateOperator — multiple keys grouping" {
    const allocator = std.testing.allocator;
    var agg = try JsonAggregateOperator.init(allocator, "per-user", .sum, "$.amount", .none);
    defer agg.deinit();

    // What the operator emits lives in the context's arena, as in a chain.
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    var collector = OutputCollector.init(allocator);
    defer collector.deinit();
    var metrics = OperatorMetrics{};
    var ctx = OperatorContext{
        .collector = &collector,
        .metrics = &metrics,
        .allocator = arena.allocator(),
        .current_processing_time_ms = 0,
        .operator_name = "test-agg",
    };

    const op = agg.operator();

    try op.processElement(ProcessingRecord.init("alice", "{\"amount\":100}", 100), &ctx);
    try op.processElement(ProcessingRecord.init("bob", "{\"amount\":200}", 200), &ctx);
    try op.processElement(ProcessingRecord.init("alice", "{\"amount\":50}", 300), &ctx);

    try std.testing.expectEqual(@as(f64, 150), agg.getGroup("alice").?.sum);
    try std.testing.expectEqual(@as(f64, 200), agg.getGroup("bob").?.sum);
    try std.testing.expectEqual(@as(usize, 2), agg.groupCount());

    collector.clear();
}

test "JsonAggregateOperator — output is JSON for any key, and a value past f64's range is skipped or null" {
    const allocator = std.testing.allocator;
    var agg = try JsonAggregateOperator.init(allocator, "total", .sum, "$.amount", .none);
    defer agg.deinit();
    // What the operator emits lives in the context's arena, as in a chain.
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    var collector = OutputCollector.init(allocator);
    defer collector.deinit();
    var metrics = OperatorMetrics{};
    var ctx = OperatorContext{
        .collector = &collector,
        .metrics = &metrics,
        .allocator = arena.allocator(),
        .current_processing_time_ms = 0,
        .operator_name = "test-agg",
    };
    const op = agg.operator();
    const key = "a\"b\\c\n";

    // Past f64's range std.json keeps the number as text: skipped like a
    // non-numeric value.
    try std.testing.expectError(error.RecordSkipped, op.processElement(ProcessingRecord.init(key, "{\"amount\":1e400}", 100), &ctx));
    try std.testing.expectEqual(@as(usize, 0), collector.count());

    // A sum that overflows is written as null.
    try op.processElement(ProcessingRecord.init(key, "{\"amount\":1.5e308}", 200), &ctx);
    try op.processElement(ProcessingRecord.init(key, "{\"amount\":1.5e308}", 300), &ctx);
    const out = collector.drain();
    try std.testing.expectEqual(@as(usize, 2), out.len);
    for (out, [_]bool{ true, false }) |rec, finite| {
        const Result = struct { key: []const u8, value: ?f64, count: u64 };
        const parsed = try std.json.parseFromSlice(Result, allocator, rec.value, .{});
        defer parsed.deinit();
        try std.testing.expectEqualStrings(key, parsed.value.key);
        try std.testing.expectEqual(if (finite) @as(?f64, 1.5e308) else null, parsed.value.value);
    }
}

test "JsonAggregateOperator — a record that runs out of memory anywhere and is run again counts once, running and in a count window" {
    const allocator = std.testing.allocator;
    const Mode = struct { window: JsonAggregateOperator.WindowConfig, feed: []const []const u8, want_value: f64, want_count: u64 };
    for ([_]Mode{
        .{ .window = .none, .feed = &.{"{\"value\":5}"}, .want_value = 5, .want_count = 1 },
        .{ .window = .{ .tumbling_count = 2 }, .feed = &.{ "{\"value\":5}", "{\"value\":5}" }, .want_value = 10, .want_count = 2 },
    }) |m| {
        var fail_at: usize = 0;
        while (fail_at < 64) : (fail_at += 1) {
            var agg = try JsonAggregateOperator.init(allocator, "total", .sum, "$.value", m.window);
            defer agg.deinit();
            const op = agg.operator();
            var out: std.ArrayList(u8) = .empty;
            defer out.deinit(allocator);
            var failed_once = false;
            for (m.feed, 0..) |rec_text, i| {
                const last = i == m.feed.len - 1;
                var collector = OutputCollector.init(allocator);
                defer collector.deinit();
                var metrics = OperatorMetrics{};
                var arena = std.heap.ArenaAllocator.init(allocator);
                defer arena.deinit();
                // The last record first on memory that runs out at `fail_at`.
                var failing = std.testing.FailingAllocator.init(arena.allocator(), .{ .fail_index = fail_at });
                var ctx = OperatorContext{ .collector = &collector, .metrics = &metrics, .allocator = if (last) failing.allocator() else arena.allocator(), .current_processing_time_ms = 0, .operator_name = "t" };
                const rec = ProcessingRecord.init("", rec_text, 0);
                if (op.processElement(rec, &ctx)) |_| {} else |err| {
                    try std.testing.expectEqual(error.OutOfMemory, err);
                    failed_once = true;
                    collector.clear();
                    ctx.allocator = arena.allocator();
                    try op.processElement(rec, &ctx);
                }
                if (last) {
                    try std.testing.expectEqual(@as(usize, 1), collector.count());
                    const Result = struct { key: []const u8, value: ?f64, count: u64 };
                    const parsed = try std.json.parseFromSlice(Result, allocator, collector.records.items[0].value, .{});
                    defer parsed.deinit();
                    try std.testing.expectEqual(@as(?f64, m.want_value), parsed.value.value);
                    try std.testing.expectEqual(m.want_count, parsed.value.count);
                }
            }
            if (!failed_once) break;
        }
        // It did fail somewhere before running clean.
        try std.testing.expect(fail_at > 0);
    }
}

test "JsonAggregateOperator: two tables hash the same key apart" {
    var a = try JsonAggregateOperator.init(std.testing.allocator, "a", .count, null, .none);
    defer a.deinit();
    var b = try JsonAggregateOperator.init(std.testing.allocator, "b", .count, null, .none);
    defer b.deinit();
    // Any one key may collide by chance; eight don't.
    var same: usize = 0;
    for ([_][]const u8{ "a", "b", "c", "d", "e", "f", "g", "h" }) |k| {
        if (a.keys.hash(k) == b.keys.hash(k)) same += 1;
    }
    try std.testing.expect(same < 8);
}
