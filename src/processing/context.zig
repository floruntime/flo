//! Operator Context
//!
//! Provides operators with output collection, timing and metrics.
//!
//! The OperatorContext is created per-operator invocation and gives
//! each operator a consistent interface to the processing runtime.

const std = @import("std");
const Allocator = std.mem.Allocator;
const OutputCollector = @import("collector.zig").OutputCollector;
const record_mod = @import("record.zig");
const ProcessingRecord = record_mod.ProcessingRecord;
const Meter = @import("record_memory.zig").Meter;

// =============================================================================
// OperatorMetrics - Per-operator counters
// =============================================================================

/// Simple metrics for a single operator instance
pub const OperatorMetrics = struct {
    /// Records processed by this operator
    records_in: u64 = 0,
    /// Records emitted by this operator
    records_out: u64 = 0,
    /// Processing time in nanoseconds (cumulative)
    processing_time_ns: u64 = 0,
    /// Errors encountered
    errors: u64 = 0,
    /// Last processing timestamp
    last_processed_ms: i64 = 0,

    pub fn recordProcessed(self: *OperatorMetrics) void {
        self.records_in += 1;
    }

    pub fn recordEmitted(self: *OperatorMetrics, count: u64) void {
        self.records_out += count;
    }

    pub fn recordError(self: *OperatorMetrics) void {
        self.errors += 1;
    }
};

// =============================================================================
// OperatorContext - Runtime context passed to operators
// =============================================================================

/// Context available to operators during processing.
pub const OperatorContext = struct {
    /// Emit records downstream
    collector: *OutputCollector,
    /// Per-operator metrics
    metrics: *OperatorMetrics,
    /// What an operator emits is allocated here: an arena that lives until
    /// the caller has written this input's outputs, then is freed whole.
    /// An operator frees nothing it emits, and keeps nothing from here
    /// past this call (its own state uses its own allocator).
    allocator: Allocator,
    /// What an operator works in: emptied after each call, so nothing it
    /// emits may point here. Null, in an operator's own tests: `allocator`.
    working: ?Allocator = null,
    /// Counts what the source record in hand holds and the work it causes.
    /// Both allocators count in it; an operator tells it only of what it
    /// keeps past the call, and of what it reads beside its record.
    meter: ?*Meter = null,
    /// Current processing time (wall clock, milliseconds)
    current_processing_time_ms: i64,
    /// Operator name (for logging/debugging)
    operator_name: []const u8,
    /// Why the record in hand was skipped, set by `skip`.
    skipped: ?[]const u8 = null,
    /// An operator kept state from the record in hand (an aggregate's
    /// total): running the record again would count it twice.
    changed_state: bool = false,

    /// An operator that can't read its record skips it with a reason: the
    /// chain's caller counts it where the job's status shows it, so a
    /// record is never lost unseen.
    pub fn skip(self: *OperatorContext, why: []const u8) error{RecordSkipped} {
        self.skipped = why;
        return error.RecordSkipped;
    }

    /// Memory for this call alone: a parsed record, an output being built.
    pub fn scratch(self: *const OperatorContext) Allocator {
        return self.working orelse self.allocator;
    }

    /// Counts `n` bytes an operator is about to keep past the record, from
    /// its own allocator, against what the record may hold.
    pub fn hold(self: *OperatorContext, n: usize) error{OutOfMemory}!void {
        if (self.meter) |m| try m.hold(n);
    }

    /// Counts one step that reads `bytes` beside the record itself, as a
    /// value looked up. A step for each thing a record or a definition can
    /// hold many of: past the limit it fails, and so ends the loop.
    pub fn step(self: *OperatorContext, bytes: usize) error{OutOfMemory}!void {
        if (self.meter) |m| try m.step(bytes);
    }

    /// Convenience: emit a record downstream
    pub fn emit(self: *OperatorContext, rec: ProcessingRecord) !void {
        try self.collector.emit(rec);
    }

    /// Convenience: emit with re-keying
    pub fn emitWithKey(self: *OperatorContext, key: []const u8, value: []const u8, event_time_ms: i64) !void {
        try self.collector.emitWithKey(key, value, event_time_ms);
    }

    /// Get current processing time (wall clock)
    pub fn processingTime(self: *const OperatorContext) i64 {
        return self.current_processing_time_ms;
    }
};

// =============================================================================
// Tests
// =============================================================================

test "OperatorContext emit through collector" {
    const allocator = std.testing.allocator;
    var collector = OutputCollector.init(allocator);
    defer collector.deinit();

    var metrics = OperatorMetrics{};
    var ctx = OperatorContext{
        .collector = &collector,
        .metrics = &metrics,
        .allocator = allocator,
        .current_processing_time_ms = 1000,
        .operator_name = "test-op",
    };

    try ctx.emit(ProcessingRecord.init("k", "v", 100));
    try std.testing.expectEqual(@as(usize, 1), collector.count());
    try std.testing.expectEqual(@as(i64, 1000), ctx.processingTime());
}

test "OperatorMetrics counting" {
    var m = OperatorMetrics{};
    m.recordProcessed();
    m.recordProcessed();
    m.recordEmitted(3);
    m.recordError();

    try std.testing.expectEqual(@as(u64, 2), m.records_in);
    try std.testing.expectEqual(@as(u64, 3), m.records_out);
    try std.testing.expectEqual(@as(u64, 1), m.errors);
}
