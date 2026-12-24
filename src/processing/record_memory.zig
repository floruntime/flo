//! What one source record may use on its way through a job's operators and
//! sinks: the memory it holds, and the work it causes. A record is at most
//! 64 KiB, but what operators make of it needn't be small: it can be split
//! into thousands of records, each given a copy of a large value, or each
//! checked against thousands of conditions. Everything a record's operators
//! allocate is counted here, and an allocation that would pass a limit is
//! refused before it is made.

const std = @import("std");
const Allocator = std.mem.Allocator;
const Alignment = std.mem.Alignment;
const ArenaAllocator = std.heap.ArenaAllocator;
const OutputCollector = @import("collector.zig").OutputCollector;

/// The most one source record holds at once. Parsed JSON takes far more than
/// its text: one-digit numbers some 200 times as much, readings up to 70. This
/// holds any one record parsed, and ordinary JSON of 64 KiB joined with the
/// largest KV value; several times 64 KiB of nothing but digits passes it.
pub const MAX_BYTES: usize = 32 << 20;

/// The most work one source record causes, in bytes read or asked for: a
/// shard's thread runs nothing else meanwhile. Bytes, not a clock, so what a
/// record is told doesn't turn on the machine or its load. The slowest work
/// for its bytes, a text search, takes under 100 ms at this limit.
pub const MAX_WORK: u64 = 64 << 20;

/// What a step costs beside the bytes it reads: a call, a check or a lookup
/// that reads almost nothing still takes time, and a record can cause
/// millions.
pub const STEP: u64 = 64;

pub const Limits = struct {
    bytes: usize = MAX_BYTES,
    work: u64 = MAX_WORK,
};

/// Counts what one record holds, over `backing`, and the work it causes.
pub const Meter = struct {
    backing: Allocator,
    limits: Limits,
    held: usize = 0,
    /// The most it held at once.
    peak: usize = 0,
    work: u64 = 0,
    /// The limit the record passed. Every allocation fails from then on, as
    /// out of memory: this is what tells a record that needs too much from a
    /// node short of memory.
    past: ?Past = null,

    pub const Past = enum { memory, work };

    pub fn allocator(self: *Meter) Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }

    /// Counts `n` bytes the record makes something keep past it, as an
    /// aggregate's new group: held until the record is done.
    pub fn hold(self: *Meter, n: usize) error{OutOfMemory}!void {
        try self.spend(n);
        if (n > self.limits.bytes - self.held) {
            self.past = .memory;
            return error.OutOfMemory;
        }
        self.held += n;
        self.peak = @max(self.peak, self.held);
    }

    /// Counts one step that reads `bytes`. What allocates is counted by its
    /// allocations; this is for what only reads.
    pub fn step(self: *Meter, bytes: usize) error{OutOfMemory}!void {
        return self.spend(STEP + bytes);
    }

    fn spend(self: *Meter, n: u64) error{OutOfMemory}!void {
        if (self.past != null) return error.OutOfMemory;
        self.work +|= n;
        if (self.work > self.limits.work) {
            self.past = .work;
            return error.OutOfMemory;
        }
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: Alignment, ret_addr: usize) ?[*]u8 {
        const self: *Meter = @ptrCast(@alignCast(ctx));
        self.hold(len) catch return null;
        return self.backing.rawAlloc(len, alignment, ret_addr) orelse {
            self.held -= len;
            return null;
        };
    }

    // Never in place: whether that works is the heap's to say, and a record's
    // verdict must not turn on it.
    fn resize(_: *anyopaque, _: []u8, _: Alignment, _: usize, _: usize) bool {
        return false;
    }

    fn remap(_: *anyopaque, _: []u8, _: Alignment, _: usize, _: usize) ?[*]u8 {
        return null;
    }

    fn free(ctx: *anyopaque, memory: []u8, alignment: Alignment, ret_addr: usize) void {
        const self: *Meter = @ptrCast(@alignCast(ctx));
        self.backing.rawFree(memory, alignment, ret_addr);
        self.held -= memory.len;
    }
};

/// One source record's memory. Its arenas point at its meter, so it stays
/// where `init` found it.
pub const RecordMemory = struct {
    meter: Meter,
    /// What operators emit: kept until the record's outputs are written.
    outputs: ArenaAllocator,
    /// What one operator call works in: emptied after it, so thousands of
    /// small parses hold one at a time.
    working: ArenaAllocator,
    /// The records between operators. Apart from `outputs`, so each list is
    /// freed once the next operator has read it.
    collector: OutputCollector,
    /// An operator kept state from the record: run again, it would count
    /// twice.
    changed_state: bool = false,

    pub fn init(self: *RecordMemory, backing: Allocator, limits: Limits) void {
        self.* = .{
            .meter = .{ .backing = backing, .limits = limits },
            .outputs = undefined,
            .working = undefined,
            .collector = undefined,
        };
        self.outputs = .init(self.meter.allocator());
        self.working = .init(self.meter.allocator());
        self.collector = .init(self.meter.allocator());
    }

    pub fn deinit(self: *RecordMemory) void {
        self.collector.deinit();
        self.working.deinit();
        self.outputs.deinit();
    }

    /// Starts a record with nothing held: what the last one left would
    /// otherwise count against it.
    pub fn begin(self: *RecordMemory) void {
        const backing = self.meter.backing;
        const limits = self.meter.limits;
        self.deinit();
        self.init(backing, limits);
    }

    pub fn endCall(self: *RecordMemory) void {
        _ = self.working.reset(.free_all);
    }
};

const testing = std.testing;

test "record memory: an allocation past the limit is refused before it is made, and every one after it" {
    var backing = testing.FailingAllocator.init(testing.allocator, .{});
    var m: Meter = .{ .backing = backing.allocator(), .limits = .{ .bytes = 100 } };
    const a = m.allocator();
    const first = try a.alloc(u8, 60);
    try testing.expectError(error.OutOfMemory, a.alloc(u8, 41));
    try testing.expectEqual(@as(usize, 1), backing.allocations);
    try testing.expectEqual(Meter.Past.memory, m.past.?);
    a.free(first);
    try testing.expectEqual(@as(usize, 0), m.held);
    // There is room again, but the record already went without something.
    try testing.expectError(error.OutOfMemory, a.alloc(u8, 1));
    try testing.expectEqual(@as(usize, 60), m.peak);
}

test "record memory: what is freed is given back, and the limit itself fits" {
    var m: Meter = .{ .backing = testing.allocator, .limits = .{ .bytes = 100 } };
    const a = m.allocator();
    for (0..5) |_| {
        const b = try a.alloc(u8, 100);
        a.free(b);
    }
    try testing.expectEqual(@as(?Meter.Past, null), m.past);
}

test "record memory: work adds up over what is freed, and past its limit nothing more is given" {
    var m: Meter = .{ .backing = testing.allocator, .limits = .{ .bytes = 100, .work = 1000 } };
    const a = m.allocator();
    for (0..9) |_| a.free(try a.alloc(u8, 100));
    try m.step(36);
    try testing.expectEqual(@as(u64, 1000), m.work);
    try testing.expectError(error.OutOfMemory, m.step(0));
    try testing.expectEqual(Meter.Past.work, m.past.?);
    try testing.expectError(error.OutOfMemory, a.alloc(u8, 1));
}

test "record memory: a node short of memory is not a record past its limit" {
    var backing = testing.FailingAllocator.init(testing.allocator, .{ .fail_index = 0 });
    var m: Meter = .{ .backing = backing.allocator(), .limits = .{ .bytes = 100 } };
    try testing.expectError(error.OutOfMemory, m.allocator().alloc(u8, 10));
    try testing.expectEqual(@as(?Meter.Past, null), m.past);
    try testing.expectEqual(@as(usize, 0), m.held);
}

test "record memory: a record after a larger one starts from nothing" {
    var mem: RecordMemory = undefined;
    mem.init(testing.allocator, .{ .bytes = 64 * 1024 });
    defer mem.deinit();
    const run = struct {
        fn f(m: *RecordMemory, n: usize) !usize {
            m.begin();
            _ = try m.outputs.allocator().alloc(u8, n);
            _ = try m.working.allocator().alloc(u8, n);
            try m.collector.emitWithKey("", "", 0);
            m.endCall();
            return m.meter.peak;
        }
    }.f;
    const alone = try run(&mem, 1000);
    _ = try run(&mem, 15_000);
    try testing.expectError(error.OutOfMemory, run(&mem, 80_000));
    try testing.expectEqual(alone, try run(&mem, 1000));
}
