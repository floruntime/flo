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
const text_map = @import("../../util/text_map.zig");
const TextMap = text_map.TextMap;
const group_memory = @import("../group_memory.zig");
const Groups = group_memory.Groups;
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

    groups: TextMap(Group) = .empty,
    keys: text_map.Context,
    /// What the groups are allocated through: their keys and their table.
    memory: Groups,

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
            .keys = .random(),
            .memory = .{ .backing = allocator },
        };
    }

    pub fn deinit(self: *Self) void {
        self.forget();
        if (self.memory.share) |s| s.of.leave(self.allocator, s);

        // Free field segments
        if (self.field_segments) |segs| {
            for (segs) |seg| self.allocator.free(seg);
            self.allocator.free(segs);
        }
        self.allocator.free(self.name);
    }

    /// Drops every key it keeps, and its table.
    pub fn forget(self: *Self) void {
        const kept = self.memory.allocator();
        for (self.groups.keys()) |k| kept.free(k);
        self.freeTable();
    }

    /// The next one starts small, whatever size this was refused.
    fn freeTable(self: *Self) void {
        self.groups.clearAndFree(self.memory.allocator());
        self.memory.refused = 0;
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
        }
        const kept = self.memory.allocator();
        // Full, only a new key's record goes: the groups there are go on.
        const new_key: ?[]u8 = if (!new) null else self.roomFor(rec.key) catch |err| {
            const past = self.memory.past orelse return err;
            return ctx.skip(switch (past) {
                .namespace => "aggregate: no room for a new key: its namespace's jobs keep as many as they may on this shard",
                .shard => "aggregate: no room for a new key: this shard's jobs keep as many as they may",
            });
        };
        errdefer if (new_key) |k| kept.free(k);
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
            kept.free(kv.key);
            // The table never shrinks by itself: emptied, one that grew
            // large is given back to the namespace's other jobs.
            if (self.groups.count() == 0 and self.groups.capacity() > 1024) self.freeTable();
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

    /// Its own copy of `key`, and a place in the table for it.
    fn roomFor(self: *Self, key: []const u8) error{OutOfMemory}![]u8 {
        const kept = self.memory.allocator();
        try self.groups.ensureUnusedCapacityContext(kept, 1, self.keys);
        return kept.dupe(u8, key);
    }

    /// How many keys it keeps.
    pub fn groupCount(self: *const Self) usize {
        return self.groups.count();
    }

    pub const Room = enum(u8) { plenty, little, none };

    /// Whether a new key finds room now. None: not for the shortest, or its
    /// table is full and what was refused as it last grew still doesn't fit.
    /// Little: a fifth or less of what it may use is left, or its table is
    /// four fifths full and hasn't the room to grow, which takes the old
    /// table and a new one at once.
    pub fn roomLeft(self: *const Self) Room {
        const share = self.memory.share orelse return .plenty;
        const left = share.room();
        const table = self.groups.capacity();
        if (left < Groups.cost(1) or (self.groups.count() >= table and left < self.memory.refused)) return .none;
        const grown = (table + table / 2) * ENTRY_BYTES;
        const tight = left <= share.of.limit / 10 or (self.groups.count() * 5 >= table * 4 and left < grown);
        return if (tight) .little else .plenty;
    }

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

/// A `count` over its key's records, whose groups share `memory`.
const CountInShare = struct {
    agg: JsonAggregateOperator,
    arena: std.heap.ArenaAllocator,
    collector: OutputCollector,
    metrics: OperatorMetrics = .{},
    why: []const u8 = "",

    fn init(c: *CountInShare, memory: *group_memory.GroupMemory, ns: u32, window: JsonAggregateOperator.WindowConfig) !void {
        c.* = .{
            .agg = try JsonAggregateOperator.init(std.testing.allocator, "n", .count, null, window),
            .arena = .init(std.testing.allocator),
            .collector = .init(std.testing.allocator),
        };
        c.agg.memory.share = try memory.join(std.testing.allocator, .of(ns));
    }

    fn deinit(c: *CountInShare) void {
        c.agg.deinit();
        c.collector.deinit();
        c.arena.deinit();
    }

    /// Whether the record was taken; not when it was skipped, `why` saying
    /// why.
    fn take(c: *CountInShare, key: []const u8) !bool {
        defer _ = c.arena.reset(.retain_capacity);
        defer c.collector.clear();
        var ctx: OperatorContext = .{ .collector = &c.collector, .metrics = &c.metrics, .allocator = c.arena.allocator(), .current_processing_time_ms = 0, .operator_name = "n" };
        c.agg.operator().processElement(.init(key, "x", 0), &ctx) catch |err| {
            try std.testing.expectEqual(error.RecordSkipped, err);
            try std.testing.expectEqual(@as(usize, 0), c.collector.count());
            try std.testing.expect(!ctx.changed_state);
            c.why = ctx.skipped.?;
            return false;
        };
        return true;
    }

    /// New keys, numbered from `from`, until one is skipped: how many.
    fn fill(c: *CountInShare, from: usize) !usize {
        var kb: [32]u8 = undefined;
        var n: usize = 0;
        while (try c.take(try std.fmt.bufPrint(&kb, "key-{d}", .{from + n}))) n += 1;
        return n;
    }
};

test "JsonAggregateOperator: full, a new key's record is skipped with a reason, the keys it has go on, and another namespace still has room" {
    var memory: group_memory.GroupMemory = .{ .limit = 256 << 10 };
    defer memory.deinit(std.testing.allocator);
    var a: CountInShare = undefined;
    try a.init(&memory, 1, .none);
    defer a.deinit();
    // It is said before it is so.
    var early: usize = 0;
    var kb: [32]u8 = undefined;
    while (a.agg.roomLeft() == .plenty) : (early += 1) try std.testing.expect(try a.take(try std.fmt.bufPrint(&kb, "key-{d}", .{early})));
    try std.testing.expectEqual(JsonAggregateOperator.Room.little, a.agg.roomLeft());
    const n = early + try a.fill(early);
    try std.testing.expect(n > early);
    // Of about 100 bytes each, in a table that must fit beside its next self.
    try std.testing.expect(n > 400);
    try std.testing.expect(memory.held <= memory.limit / 2);
    try std.testing.expectEqualStrings("aggregate: no room for a new key: its namespace's jobs keep as many as they may on this shard", a.why);
    try std.testing.expectEqual(n, a.agg.groupCount());
    try std.testing.expectEqual(JsonAggregateOperator.Room.none, a.agg.roomLeft());
    try std.testing.expect(try a.take("key-0"));
    try std.testing.expectEqual(@as(u64, 2), a.agg.getGroup("key-0").?.count);

    // Its namespace's second job shares its half.
    var b: CountInShare = undefined;
    try b.init(&memory, 1, .none);
    _ = try b.fill(0);
    try std.testing.expectEqualStrings(a.why, b.why);
    try std.testing.expect(memory.held <= memory.limit / 2);
    // Another namespace has a half of its own.
    var c: CountInShare = undefined;
    try c.init(&memory, 2, .none);
    defer c.deinit();
    try std.testing.expect(try c.fill(0) >= n);
    try std.testing.expect(memory.held <= memory.limit);
    // A job that ends gives back what it held.
    const before = memory.held;
    const its = b.agg.memory.held;
    b.deinit();
    try std.testing.expectEqual(before - its, memory.held);
}

test "JsonAggregateOperator: it says there's no room only while there is none: filled by a neighbour, and no longer once that ends or windows close" {
    var memory: group_memory.GroupMemory = .{ .limit = 256 << 10 };
    defer memory.deinit(std.testing.allocator);
    var a: CountInShare = undefined;
    try a.init(&memory, 1, .{ .tumbling_count = 2 });
    defer a.deinit();
    try std.testing.expect(try a.take("mine"));
    // One key longer than all it may use is refused; a short one isn't.
    const long = try std.testing.allocator.alloc(u8, 200 << 10);
    defer std.testing.allocator.free(long);
    @memset(long, 'k');
    try std.testing.expect(!try a.take(long));
    try std.testing.expectEqual(JsonAggregateOperator.Room.plenty, a.agg.roomLeft());

    // Its neighbour takes the last byte there is. It was refused nothing
    // itself, and says so all the same.
    var b: CountInShare = undefined;
    try b.init(&memory, 1, .none);
    const rest = try b.agg.memory.allocator().alloc(u8, memory.limit / 2 - memory.held);
    try std.testing.expectEqual(JsonAggregateOperator.Room.none, a.agg.roomLeft());
    b.agg.memory.allocator().free(rest);
    b.deinit();
    try std.testing.expectEqual(JsonAggregateOperator.Room.plenty, a.agg.roomLeft());

    const n = try a.fill(0);
    try std.testing.expectEqual(JsonAggregateOperator.Room.none, a.agg.roomLeft());
    // A place in the table, and its key's bytes, are free again.
    try std.testing.expect(try a.take("key-0"));
    try std.testing.expect(a.agg.roomLeft() != .none);
    var kb: [32]u8 = undefined;
    for (1..n) |i| try std.testing.expect(try a.take(try std.fmt.bufPrint(&kb, "key-{d}", .{i})));
    try std.testing.expect(try a.take("mine"));
    try std.testing.expectEqual(JsonAggregateOperator.Room.plenty, a.agg.roomLeft());
}

test "JsonAggregateOperator: a window that closes gives back its key, and the last one a table that grew" {
    var memory: group_memory.GroupMemory = .{ .limit = 1 << 20 };
    defer memory.deinit(std.testing.allocator);
    var a: CountInShare = undefined;
    try a.init(&memory, 1, .{ .tumbling_count = 2 });
    defer a.deinit();
    const n = try a.fill(0);
    try std.testing.expect(a.agg.groups.capacity() > 1024);
    const full = memory.held;
    try std.testing.expect(try a.take("key-0"));
    // 32 bytes: the least a key counts for.
    try std.testing.expectEqual(full - 32, memory.held);
    try std.testing.expect(try a.take("another"));
    try std.testing.expect(try a.take("another"));
    var kb: [32]u8 = undefined;
    for (1..n) |i| try std.testing.expect(try a.take(try std.fmt.bufPrint(&kb, "key-{d}", .{i})));
    try std.testing.expectEqual(@as(usize, 0), a.agg.groupCount());
    try std.testing.expectEqual(@as(u64, 0), memory.held);
    try std.testing.expect(try a.take("key-0"));
}

test "JsonAggregateOperator: once its table is freed, the size that one was refused no longer says there's no room" {
    var memory: group_memory.GroupMemory = .{ .limit = 1 << 20 };
    defer memory.deinit(std.testing.allocator);
    var a: CountInShare = undefined;
    try a.init(&memory, 1, .none);
    defer a.deinit();
    _ = try a.fill(0);
    const refused = a.agg.memory.refused;
    try std.testing.expect(refused > 4096);
    a.agg.forget();
    // A neighbour leaves less than what was refused, and plenty for a small table.
    var b: CountInShare = undefined;
    try b.init(&memory, 1, .none);
    defer b.deinit();
    const rest = try b.agg.memory.allocator().alloc(u8, memory.limit / 2 - 4096);
    defer b.agg.memory.allocator().free(rest);
    try std.testing.expectEqual(JsonAggregateOperator.Room.little, a.agg.roomLeft());
    try std.testing.expect(try a.take("key"));
}

test "JsonAggregateOperator: a node short of memory for a new key is that, not a full table, and the key counts once after" {
    var memory: group_memory.GroupMemory = .{};
    defer memory.deinit(std.testing.allocator);
    // The table, then the key.
    for (0..2) |i| {
        var a: CountInShare = undefined;
        try a.init(&memory, 1, .none);
        defer a.deinit();
        var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = i });
        a.agg.memory.backing = failing.allocator();
        var ctx: OperatorContext = .{ .collector = &a.collector, .metrics = &a.metrics, .allocator = a.arena.allocator(), .current_processing_time_ms = 0, .operator_name = "n" };
        try std.testing.expectError(error.OutOfMemory, a.agg.operator().processElement(.init("k", "x", 0), &ctx));
        try std.testing.expectEqual(@as(usize, 0), a.agg.groupCount());
        a.agg.memory.backing = std.testing.allocator;
        try std.testing.expect(try a.take("k"));
        try std.testing.expectEqual(@as(u64, 1), a.agg.getGroup("k").?.count);
    }
}

test "JsonAggregateOperator: an output that can't be kept gives a new key's room back, and leaves a full table's keys as they were" {
    var memory: group_memory.GroupMemory = .{ .limit = 64 << 10 };
    defer memory.deinit(std.testing.allocator);
    var a: CountInShare = undefined;
    try a.init(&memory, 1, .none);
    defer a.deinit();
    const Failed = struct {
        fn take(c: *CountInShare, key: []const u8) !void {
            var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
            var collector = OutputCollector.init(failing.allocator());
            defer collector.deinit();
            defer _ = c.arena.reset(.retain_capacity);
            var ctx: OperatorContext = .{ .collector = &collector, .metrics = &c.metrics, .allocator = c.arena.allocator(), .current_processing_time_ms = 0, .operator_name = "n" };
            try std.testing.expectError(error.OutOfMemory, c.agg.operator().processElement(.init(key, "x", 0), &ctx));
            try std.testing.expect(!ctx.changed_state);
        }
    };
    try std.testing.expect(try a.take("first"));
    const held = memory.held;
    try Failed.take(&a, "second");
    try std.testing.expectEqual(held, memory.held);
    try std.testing.expectEqual(@as(usize, 1), a.agg.groupCount());

    // One whose table must grow for it: only the growth stays.
    var kb: [32]u8 = undefined;
    var more: usize = 0;
    while (a.agg.groupCount() < a.agg.groups.capacity()) : (more += 1) try std.testing.expect(try a.take(try std.fmt.bufPrint(&kb, "more-{d}", .{more})));
    const before = memory.held;
    try Failed.take(&a, "grows");
    try std.testing.expectEqual(more + 1, a.agg.groupCount());
    const grown = memory.held;
    try std.testing.expect(grown > before);
    try std.testing.expect(try a.take("grows"));
    try std.testing.expectEqual(grown + 32, memory.held);
    try std.testing.expectEqual(@as(u64, 1), a.agg.getGroup("grows").?.count);

    _ = try a.fill(0);
    const full = memory.held;
    const n = a.agg.groupCount();
    try Failed.take(&a, "key-0");
    try std.testing.expectEqual(full, memory.held);
    try std.testing.expectEqual(n, a.agg.groupCount());
    try std.testing.expectEqual(@as(u64, 1), a.agg.getGroup("key-0").?.count);
    try std.testing.expect(try a.take("key-0"));
    try std.testing.expectEqual(@as(u64, 2), a.agg.getGroup("key-0").?.count);
}
