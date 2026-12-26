/// FloQL Executor — runs a parsed FloQL AST pipeline on a SeriesSet.
///
/// The executor takes a Source-resolved SeriesSet (loaded from ColumnStore)
/// and applies each Stage in sequence. Each transform produces a new SeriesSet
/// that flows into the next stage.
///
/// Usage:
///   const query = try Parser.parse("cpu[1h] | window(5m) | avg()", allocator);
///   var initial = try loadFromColumnStore(query.source, ...);  // Source resolution
///   var result = try Executor.execute(query.stages, initial, allocator);
///   defer result.deinit();
const std = @import("std");
const Allocator = std.mem.Allocator;

const ast = @import("ast.zig");
const stages = @import("stages.zig");
const ss_mod = @import("series_set.zig");

const SeriesSet = ss_mod.SeriesSet;
const Stage = ast.Stage;

pub const ExecuteError = error{
    OutOfMemory,
    InvalidInput,
    NoData,
    UnsupportedStage,
};

/// Execute a FloQL pipeline: apply each stage in sequence to the input SeriesSet.
///
/// Note: The executor does NOT own the input. The returned SeriesSet is owned by
/// the caller; with no stages it is the input itself.
pub fn execute(
    pipeline: []const Stage,
    initial: SeriesSet,
    allocator: Allocator,
) ExecuteError!SeriesSet {
    if (pipeline.len == 0) return initial;

    // Each step has an arena of its own, freed once the next has run or on any
    // way out. What a step hands on is its own: `Series.with`.
    var done: std.heap.ArenaAllocator = .init(allocator);
    defer done.deinit();
    var current = initial;

    // Track the current window interval for aggregation stages
    // Stages work in ns; a query's durations are ms.
    var current_window_ns: i64 = std.time.ns_per_min; // Default 1m if no window stage precedes agg

    for (pipeline) |stage| {
        var step: std.heap.ArenaAllocator = .init(allocator);
        errdefer step.deinit();
        const next = try applyStage(stage, current, current_window_ns, step.allocator());
        switch (stage) {
            .window => |w| current_window_ns = try durationNs(w.interval_ms),
            else => {},
        }
        done.deinit();
        done = step;
        current = next;
    }
    return current.clone(allocator);
}

/// A query's duration, ms, in ns: one too long for an i64 of ns is refused.
fn durationNs(ms: i64) ExecuteError!i64 {
    return std.math.mul(i64, ms, std.time.ns_per_ms) catch error.InvalidInput;
}

fn applyStage(
    stage: Stage,
    input: SeriesSet,
    current_window_ns: i64,
    allocator: Allocator,
) ExecuteError!SeriesSet {
    return switch (stage) {
        .window => |w| try stages.applyWindow(input, try durationNs(w.interval_ms), allocator),
        .aggregate => |a| try stages.applyAggregate(input, a.function, current_window_ns, allocator),
        .rate => |r| try stages.applyRate(input, try durationNs(r.interval_ms), allocator),
        .delta => try stages.applyDelta(input, allocator),
        .where_filter => |w| try stages.applyWhere(input, w.predicate, allocator),
        .group_by => |g| try stages.applyGroupBy(input, g.tag, allocator),
        .topk => |t| try stages.applyTopK(input, t.k, allocator),
        .bottomk => |b| try stages.applyBottomK(input, b.k, allocator),
        .abs_stage => try stages.applyAbs(input, allocator),
        .ceil_stage => try stages.applyCeil(input, allocator),
        .floor_stage => try stages.applyFloor(input, allocator),
        .round_stage => |r| try stages.applyRound(input, r.decimals, allocator),
        .percentile => |p| try stages.applyPercentile(input, p.percentile, current_window_ns, allocator),
        .first => try stages.applyFirst(input, allocator),
        .last => try stages.applyLast(input, allocator),

        // Field stage: structural marker, resolved at source level (executor no-op)
        .field => passthrough(input, allocator),

        // Alias: rename series key (cosmetic)
        .alias_stage => |a| applyAlias(input, a.name, allocator),

        // Math: simple arithmetic on each point value (e.g., math(* 100))
        .math => |m| try stages.applyMath(input, m.op, m.operand, allocator),
    };
}

fn passthrough(input: SeriesSet, allocator: Allocator) ExecuteError!SeriesSet {
    const output_series = try allocator.alloc(ss_mod.Series, input.series.len);
    for (output_series, input.series) |*out, s| out.* = try s.with(allocator, try allocator.dupe(ss_mod.DataPoint, s.points));
    return SeriesSet.fromOwned(allocator, output_series);
}

/// The new name takes the measurement's place in each key; its tags stay, so
/// that several series are still told apart.
fn applyAlias(input: SeriesSet, name: []const u8, allocator: Allocator) ExecuteError!SeriesSet {
    const output_series = try allocator.alloc(ss_mod.Series, input.series.len);
    for (output_series, input.series) |*out, s| {
        var key: std.ArrayListUnmanaged(u8) = .empty;
        try key.appendSlice(allocator, name);
        for (s.tags) |t| try key.print(allocator, ",{s}={s}", .{ t.key, t.value });
        out.* = try s.with(allocator, try allocator.dupe(ss_mod.DataPoint, s.points));
        out.key = key.items;
        out.key_owned = true;
    }
    return SeriesSet.fromOwned(allocator, output_series);
}

// ============================================================================
// Tests
// ============================================================================

fn makeTestInput(allocator: Allocator) !SeriesSet {
    var points = try allocator.alloc(ss_mod.DataPoint, 6);
    points[0] = .{ .timestamp_ns = 0, .value = 10.0 };
    points[1] = .{ .timestamp_ns = 1000 * std.time.ns_per_ms, .value = 20.0 };
    points[2] = .{ .timestamp_ns = 2000 * std.time.ns_per_ms, .value = 30.0 };
    points[3] = .{ .timestamp_ns = 3000 * std.time.ns_per_ms, .value = 40.0 };
    points[4] = .{ .timestamp_ns = 4000 * std.time.ns_per_ms, .value = 50.0 };
    points[5] = .{ .timestamp_ns = 5000 * std.time.ns_per_ms, .value = 60.0 };

    var series = try allocator.alloc(ss_mod.Series, 1);
    series[0] = .{ .key = "cpu,host=web-01", .field = "value", .points = points };

    return SeriesSet.fromOwned(allocator, series);
}

test "executor: a window or rate too long for an i64 of nanoseconds is refused, not overflowed" {
    const allocator = std.testing.allocator;
    // 106752 days is past what an i64 of ns holds; it still parses as ms.
    const days: i64 = 106752;
    const too_long = (@import("ast.zig").parseDuration("106752d")).?;
    try std.testing.expectEqual(days * 86_400_000, too_long);
    for ([_]Stage{ .{ .window = .{ .interval_ms = too_long } }, .{ .rate = .{ .interval_ms = too_long } } }) |stage| {
        var input = try makeTestInput(allocator);
        defer input.deinit();
        try std.testing.expectError(error.InvalidInput, execute(&.{stage}, input, allocator));
    }
}

test "executor_window_avg_pipeline" {
    const allocator = std.testing.allocator;

    const pipeline = [_]Stage{
        Stage{ .window = .{ .interval_ms = 3000 } },
        Stage{ .aggregate = .{ .function = .avg } },
    };

    var input = try makeTestInput(allocator);
    defer input.deinit();

    var result = try execute(&pipeline, input, allocator);
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 1), result.series.len);
    try std.testing.expectEqual(@as(usize, 2), result.series[0].points.len);
    // avg(10, 20, 30) = 20
    try std.testing.expectEqual(@as(f64, 20.0), result.series[0].points[0].value);
    // avg(40, 50, 60) = 50
    try std.testing.expectEqual(@as(f64, 50.0), result.series[0].points[1].value);
}

test "executor_rate_pipeline" {
    const allocator = std.testing.allocator;

    const pipeline = [_]Stage{
        Stage{ .rate = .{ .interval_ms = 1000 } },
    };

    var input = try makeTestInput(allocator);
    defer input.deinit();

    var result = try execute(&pipeline, input, allocator);
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 5), result.series[0].points.len);
    // Constant rate of 10/s
    try std.testing.expectEqual(@as(f64, 10.0), result.series[0].points[0].value);
}

test "executor_where_filter_pipeline" {
    const allocator = std.testing.allocator;

    const pipeline = [_]Stage{
        Stage{ .where_filter = .{ .predicate = .{ .op = .gt, .value = 35 } } },
    };

    var input = try makeTestInput(allocator);
    defer input.deinit();

    var result = try execute(&pipeline, input, allocator);
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 3), result.series[0].points.len);
}

test "executor_chained_rate_window_avg_where" {
    const allocator = std.testing.allocator;

    const pipeline = [_]Stage{
        Stage{ .rate = .{ .interval_ms = 1000 } },
        Stage{ .where_filter = .{ .predicate = .{ .op = .gte, .value = 10 } } },
    };

    var input = try makeTestInput(allocator);
    defer input.deinit();

    var result = try execute(&pipeline, input, allocator);
    defer result.deinit();

    // All rate points should be 10/s, which passes >= 10
    try std.testing.expectEqual(@as(usize, 5), result.series[0].points.len);
}

test "executor_alias" {
    const allocator = std.testing.allocator;

    const pipeline = [_]Stage{
        Stage{ .alias_stage = .{ .name = "renamed" } },
    };

    var input = try makeTestInput(allocator);
    defer input.deinit();

    var result = try execute(&pipeline, input, allocator);
    defer result.deinit();

    try std.testing.expectEqualStrings("renamed", result.series[0].key);
}

test "executor_empty_pipeline" {
    const allocator = std.testing.allocator;
    const pipeline = [_]Stage{};

    var input = try makeTestInput(allocator);
    defer input.deinit();

    // Empty pipeline returns the input unchanged
    const result = try execute(&pipeline, input, allocator);
    // Result IS the input (no intermediate created), so don't double-deinit
    _ = result;
}

test "executor_math_pipeline" {
    const allocator = std.testing.allocator;

    const pipeline = [_]Stage{
        Stage{ .math = .{ .op = .mul, .operand = 100.0 } },
    };

    var input = try makeTestInput(allocator);
    defer input.deinit();

    var result = try execute(&pipeline, input, allocator);
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 1), result.series.len);
    try std.testing.expectEqual(@as(usize, 6), result.series[0].points.len);
    // 10 * 100 = 1000
    try std.testing.expectEqual(@as(f64, 1000.0), result.series[0].points[0].value);
    // 60 * 100 = 6000
    try std.testing.expectEqual(@as(f64, 6000.0), result.series[0].points[5].value);
}

test "executor_math_chained_pipeline" {
    const allocator = std.testing.allocator;

    // Convert from bytes to KB: divide by 1024
    const pipeline = [_]Stage{
        Stage{ .math = .{ .op = .div, .operand = 5.0 } },
        Stage{ .round_stage = .{ .decimals = 1 } },
    };

    var input = try makeTestInput(allocator);
    defer input.deinit();

    var result = try execute(&pipeline, input, allocator);
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 1), result.series.len);
    // 10/5 = 2.0, round(1) = 2.0
    try std.testing.expectEqual(@as(f64, 2.0), result.series[0].points[0].value);
}

/// Two hosts' series, each with its tag.
fn twoHosts(allocator: Allocator) !SeriesSet {
    const points = [_]ss_mod.DataPoint{ .{ .timestamp_ns = 0, .value = 10 }, .{ .timestamp_ns = std.time.ns_per_s, .value = 20 } };
    const web1: ss_mod.Series = .{ .key = "cpu,host=web-01", .field = "value", .points = @constCast(&points), .tags = &.{.{ .key = "host", .value = "web-01" }} };
    const web2: ss_mod.Series = .{ .key = "cpu,host=web-02", .field = "value", .points = @constCast(points[1..]), .tags = &.{.{ .key = "host", .value = "web-02" }} };
    var both = [_]ss_mod.Series{ web1, web2 };
    return SeriesSet.fromOwned(allocator, &both).clone(allocator);
}

/// One of each kind of step.
const EVERY_STEP = [_]Stage{
    .{ .group_by = .{ .tag = "host" } },      .{ .window = .{ .interval_ms = 1000 } }, .{ .aggregate = .{ .function = .avg } },
    .{ .rate = .{ .interval_ms = 1000 } },    .{ .delta = .{} },                       .{ .where_filter = .{ .predicate = .{ .op = .gt, .value = 0 } } },
    .{ .topk = .{ .k = 1 } },                 .{ .bottomk = .{ .k = 5 } },             .{ .alias_stage = .{ .name = "a" } },
    .{ .field = .{ .name = "value" } },       .abs_stage,                              .ceil_stage,
    .floor_stage,                             .{ .round_stage = .{ .decimals = 1 } },  .{ .math = .{ .op = .add, .operand = 1 } },
    .{ .percentile = .{ .percentile = 50 } }, .first,                                  .last,
};

/// Runs `group_by(host)` and `steps` over two hosts and reads every name in
/// the answer: freed or not freed twice, the allocator says so.
fn namesHold(allocator: Allocator, steps: []const Stage) !void {
    var input = try twoHosts(allocator);
    defer input.deinit();
    var pipeline: [3]Stage = undefined;
    pipeline[0] = EVERY_STEP[0];
    @memcpy(pipeline[1..][0..steps.len], steps);
    var result = try execute(pipeline[0 .. 1 + steps.len], input, allocator);
    defer result.deinit();
    for (result.series) |s| {
        var name: []const u8 = "cpu,host=web-0";
        for (steps) |step| if (step == .alias_stage) {
            name = "a,host=web-0";
        };
        try std.testing.expect(std.mem.startsWith(u8, s.key, name));
        try std.testing.expectEqualStrings("host", s.tags[0].key);
        try std.testing.expect(std.mem.startsWith(u8, s.tags[0].value, "web-0"));
    }
}

/// `namesHold` with its first allocation failing, then its second, until none
/// does. Not the standard library's: an arena doesn't always ask as often.
fn holdsOutOfMemory(steps: []const Stage) !void {
    for (0..1000) |n| {
        var failing: std.testing.FailingAllocator = .init(std.testing.allocator, .{ .fail_index = n });
        const got = namesHold(failing.allocator(), steps);
        try std.testing.expectEqual(failing.allocated_bytes, failing.freed_bytes);
        if (!failing.has_induced_failure) return got;
        try std.testing.expectError(error.OutOfMemory, got);
    }
    return error.NeverRanWhole;
}

test "executor: every step, and every pair of steps, after a group_by keeps the group's names, and frees all it took when any allocation fails" {
    // Every kind of step is in the list.
    inline for (std.meta.tags(std.meta.Tag(Stage))) |tag| {
        for (EVERY_STEP) |s| {
            if (s == tag) break;
        } else return error.StepNotListed;
    }
    for (EVERY_STEP) |a| {
        try holdsOutOfMemory(&.{a});
        for (EVERY_STEP) |b| try holdsOutOfMemory(&.{ a, b });
    }
}

test "executor: a step refused for its argument, first or after others, leaves nothing behind" {
    const allocator = std.testing.allocator;
    var input = try twoHosts(allocator);
    defer input.deinit();
    const bad: Stage = .{ .percentile = .{ .percentile = 101 } };
    for ([_][]const Stage{ &.{bad}, &.{ EVERY_STEP[0], bad }, &.{ EVERY_STEP[0], .abs_stage, bad } }) |steps|
        try std.testing.expectError(error.InvalidInput, execute(steps, input, allocator));
}

test "executor: a step's windows are counted over all its series" {
    const allocator = std.testing.allocator;
    const half = 500_000;
    for ([_]i64{ 0, 1 }) |over| {
        // Two series, each `half` one-second windows long, the second one more.
        const a = [_]ss_mod.DataPoint{ .{ .timestamp_ns = 0, .value = 1 }, .{ .timestamp_ns = (half - 1) * std.time.ns_per_s, .value = 2 } };
        const b = [_]ss_mod.DataPoint{ a[0], .{ .timestamp_ns = (half - 1 + over) * std.time.ns_per_s, .value = 2 } };
        var both = [_]ss_mod.Series{ .{ .key = "a", .field = "v", .points = @constCast(&a) }, .{ .key = "b", .field = "v", .points = @constCast(&b) } };
        const input: SeriesSet = .fromOwned(allocator, &both);
        for ([_]Stage{ .{ .aggregate = .{ .function = .avg } }, .{ .percentile = .{ .percentile = 50 } } }) |step| {
            const got = execute(&.{ .{ .window = .{ .interval_ms = 1000 } }, step }, input, allocator);
            if (over == 1) {
                try std.testing.expectError(error.InvalidInput, got);
            } else {
                var result = try got;
                defer result.deinit();
                try std.testing.expectEqual(4, result.totalPoints());
            }
        }
    }
}

test "executor: an answer's bytes are whole after a group_by, and without one" {
    const allocator = std.testing.allocator;
    var input = try twoHosts(allocator);
    defer input.deinit();
    const G = EVERY_STEP[0];
    const avg = [_]Stage{ .{ .window = .{ .interval_ms = 60_000 } }, .{ .aggregate = .{ .function = .avg } } };
    const w1 = "cpu,host=web-01";
    const w2 = "cpu,host=web-02";
    const Want = []const struct { []const u8, []const f64 };
    for ([_]struct { []const Stage, Want }{
        .{ &avg, &.{ .{ w1, &.{15} }, .{ w2, &.{20} } } },
        .{ &.{.{ .topk = .{ .k = 1 } }}, &.{.{ w1, &.{ 10, 20 } }} },
        .{ &.{.{ .topk = .{ .k = 9 } }}, &.{ .{ w1, &.{ 10, 20 } }, .{ w2, &.{20} } } },
        .{ &.{.{ .bottomk = .{ .k = 1 } }}, &.{.{ w2, &.{20} }} },
        .{ &.{.{ .alias_stage = .{ .name = "x" } }}, &.{ .{ "x,host=web-01", &.{ 10, 20 } }, .{ "x,host=web-02", &.{20} } } },
        .{ &.{.first}, &.{ .{ w1, &.{10} }, .{ w2, &.{20} } } },
        .{ &.{.{ .where_filter = .{ .predicate = .{ .op = .gt, .value = 0 } } }}, &.{ .{ w1, &.{ 10, 20 } }, .{ w2, &.{20} } } },
        .{ &.{.{ .where_filter = .{ .predicate = .{ .op = .gt, .value = 99 } } }}, &.{ .{ w1, &.{} }, .{ w2, &.{} } } },
    }) |c| for ([_]bool{ true, false }) |grouped| {
        var steps: [3]Stage = undefined;
        steps[0] = G;
        @memcpy(steps[1..][0..c[0].len], c[0]);
        var result = try execute(if (grouped) steps[0 .. 1 + c[0].len] else c[0], input, allocator);
        defer result.deinit();
        const got = try result.encode(allocator);
        defer allocator.free(got);
        // Written out here, a second time.
        var buf: [512]u8 = undefined;
        var w: std.Io.Writer = .fixed(&buf);
        try w.writeInt(u32, @intCast(c[1].len), .little);
        for (c[1], 0..) |s, i| {
            for ([_][]const u8{ s[0], "value" }) |name| {
                try w.writeInt(u32, @intCast(name.len), .little);
                try w.writeAll(name);
            }
            try w.writeInt(u32, @intCast(s[1].len), .little);
            // The second host's one point is a second later.
            const from: i64 = if (std.mem.eql(u8, s[0], w2) or i == 1) 1 else 0;
            for (s[1], 0..) |v, n| {
                try w.writeInt(i64, (from + @as(i64, @intCast(n))) * std.time.ns_per_s, .little);
                try w.writeInt(u64, @bitCast(v), .little);
            }
        }
        try std.testing.expectEqualSlices(u8, w.buffered(), got);
    };
}
