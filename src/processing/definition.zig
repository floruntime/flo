//! Job Definition — Data Types
//!
//! Defines the `JobDefinition` struct that represents a parsed stream
//! processing job configuration. Parsing logic lives in `parser.zig`.
//!
//! ## YAML Format (multi-source / multi-sink)
//!
//! ```yaml
//! kind: Processing
//! name: my-pipeline
//! batch_size: 200
//!
//! sources:
//!   - name: events-source
//!     stream:
//!       name: input-events
//!       namespace: production
//!       partitions: all            # every partition: the only value, and the default
//!       batch_size: 500            # per-source override
//!
//! sinks:
//!   - name: output
//!     stream:                     # stream sink (receives main output)
//!       name: output-events
//!       namespace: production
//!
//!   - name: late-events
//!     stream:                     # receives only records tagged "late"
//!       name: late-data
//!     match: [late]
//!
//!   - name: errors
//!     queue:                      # receives only records tagged "errors"
//!       name: error-queue
//!       namespace: default
//!     match: [errors]
//!
//!   - name: profiles
//!     kv:                         # KV sink
//!       namespace: profiles
//!       key_prefix: user
//!
//!   - name: tasks
//!     queue:                      # queue sink
//!       name: task-queue
//!       namespace: default
//!       priority: 5
//!
//! operators:
//!   - type: filter
//!     name: positive
//!     condition: "value_contains:success"
//!
//!   - type: keyby
//!     name: by-user
//!     key_expression: "$.user.id"
//!
//!   - type: passthrough
//!     name: debug-tap
//!
//!   # Declarative map — project/rename fields (1:1)
//!   - type: map
//!     name: extract-user
//!     user_name: "$.user.name"
//!     user_email: "$.user.email"
//!     source: "signup-service"     # constant value
//!
//!   # Declarative flatmap — explode array field (1:N)
//!   - type: flatmap
//!     name: explode-items
//!     array_field: "$.order.items"
//!     element_key: "$.sku"         # optional — extract key
//!
//!   # Declarative aggregate (sum/count/avg/min/max), running or per count window
//!   - type: aggregate
//!     name: total-per-100
//!     function: sum
//!     field: "$.amount"
//!     window: count
//!     window_size: 100            # records
//! ```

const std = @import("std");
const client_names = @import("../protocol/names.zig");
const limits = @import("../protocol/limits.zig");
const ts_mod = @import("../projection/ts.zig");
const KvLookupOperator = @import("operators/kv_lookup.zig").KvLookupOperator;
const Allocator = std.mem.Allocator;

// =============================================================================
// TagRegistry — maps tag names to bit positions (0–31)
// =============================================================================

/// Maps symbolic tag names to bit positions within a 32-bit bitfield.
///
/// Built at pipeline init time from:
///   - All sinks' `tags:` lists
///   - All classify operators' tag_N name values
///
/// Used to:
///   1. Resolve classify operator tag names → bit positions
///   2. Compute each sink's `required_tags` bitmask
///
/// Capacity: 32 tags per pipeline (u5 bit positions, u32 bitfield).
pub const TagRegistry = struct {
    names: [MAX_TAGS][]const u8 = undefined,
    count: u6 = 0,

    pub const MAX_TAGS: usize = 32;

    /// Look up or create a bit position for a tag name.
    /// Returns null if the registry is full (32 tags).
    /// Names are compared by value — caller must ensure strings outlive the registry.
    pub fn getOrCreate(self: *TagRegistry, name: []const u8) ?u5 {
        // Check existing entries
        for (0..@as(usize, self.count)) |i| {
            if (std.mem.eql(u8, self.names[i], name)) return @intCast(i);
        }
        // Add new entry
        if (self.count >= MAX_TAGS) return null;
        const bit: u5 = @intCast(self.count);
        self.names[self.count] = name;
        self.count += 1;
        return bit;
    }

    /// Look up a tag name's bit position. Returns null if not found.
    pub fn resolve(self: *const TagRegistry, name: []const u8) ?u5 {
        for (0..@as(usize, self.count)) |i| {
            if (std.mem.eql(u8, self.names[i], name)) return @intCast(i);
        }
        return null;
    }

    /// Build a bitmask from a list of tag names, or null if one is unknown:
    /// a mask without it would match more records than asked, and an empty
    /// one matches them all.
    pub fn buildMask(self: *const TagRegistry, names: []const []const u8) ?u32 {
        var mask: u32 = 0;
        for (names) |name| mask |= @as(u32, 1) << (self.resolve(name) orelse return null);
        return mask;
    }
};

// =============================================================================
// SourceKind — which Flo primitive the source reads from
// =============================================================================

/// Determines which Flo primitive the source reads from.
pub const SourceKind = enum(u8) {
    stream = 0,
    ts = 1,

    pub fn toStr(self: SourceKind) []const u8 {
        return switch (self) {
            .stream => "stream",
            .ts => "ts",
        };
    }
};

// =============================================================================
// SourceSpec — one logical source (Flo-Stream or Flo-TS)
// =============================================================================

/// Most sources, sinks and operators one job may declare. Every source runs
/// its own pipeline, holding every operator and sink.
pub const MAX_SOURCES: usize = 64;
pub const MAX_SINKS: usize = 64;
pub const MAX_OPERATORS: usize = 256;

/// Specification for a source endpoint in the processing topology.
///
/// A **stream** source reads every partition of its stream.
///
/// For **ts** sources the spec identifies a measurement + optional tags and
/// field to read. Each tick the handler reads the field's points past its
/// cursor, in time order, to feed the pipeline.
pub const SourceSpec = struct {
    /// Source kind: stream (default) or ts
    kind: SourceKind = .stream,

    /// Logical name within the DAG (e.g. "events-source")
    name: []const u8,
    /// Flo-Stream name (stream sources) — empty for TS sources
    stream: []const u8,
    /// Namespace (default: "default")
    namespace: []const u8,
    /// Batch size for this source (default: inherited from top-level batch_size)
    batch_size: u32,

    // -- TS-specific fields (only used when kind = .ts) --

    /// Measurement name (ts sources only)
    ts_measurement: []const u8 = "",
    /// Tag filter as flat pairs: [key1, val1, key2, val2, …]
    /// Empty = read all series for the measurement.
    ts_tags: []const []const u8 = &.{},
    /// Field name to read (ts sources only, default: "value")
    ts_field: []const u8 = "",
    /// Polling interval in milliseconds for TS source (default: 1000)
    ts_poll_interval_ms: u32 = 1000,
    /// How far behind its field's newest point a TS source reads, so a
    /// point that arrives up to this late is still read: it reads
    /// everything once the field has had no write for this long. 0 reads
    /// up to the newest point, and misses any that arrive behind it.
    ts_lateness_ms: u32 = 30_000,
};

// =============================================================================
// SinkSpec — one logical sink (stream, KV, or queue)
// =============================================================================

/// Determines which Flo primitive the sink writes to.
pub const SinkKind = enum(u8) {
    stream = 0,
    kv = 1,
    queue = 2,
    ts = 3,

    pub fn toStr(self: SinkKind) []const u8 {
        return switch (self) {
            .stream => "stream",
            .kv => "kv",
            .queue => "queue",
            .ts => "ts",
        };
    }
};

/// Specification for a sink endpoint in the processing topology.
///
/// The `kind` field determines which Flo primitive is targeted.
/// Only fields relevant to the chosen kind need to be set — the parser
/// fills defaults for unused fields.
pub const SinkSpec = struct {
    /// Logical name within the DAG (e.g. "output")
    name: []const u8,
    /// Sink type: stream, kv, or queue
    kind: SinkKind,

    // -- Target identification --

    /// Stream name (stream sinks) or queue name (queue sinks).
    /// Empty for KV sinks.
    target: []const u8,
    /// Namespace of the target resource
    namespace: []const u8,

    // -- Tag-based routing --

    /// When set, this sink receives only records whose tag bitfield
    /// matches ALL listed tag names (AND logic). When null, the sink
    /// receives all records from the main operator chain output.
    match: ?[]const []const u8 = null,

    /// Pre-computed bitmask from tag names (resolved at pipeline init).
    /// `record.tags & required_tags == required_tags` → deliver.
    required_tags: u32 = 0,

    // -- KV-specific options --

    /// Key prefix prepended to every record key (default: "")
    key_prefix: []const u8,
    /// Delimiter between prefix and record key (default: ":")
    separator: []const u8,
    /// TTL for KV entries in milliseconds (null = no expiration)
    ttl_ms: ?u64,

    // -- Queue-specific options --

    /// Message priority (0 = default)
    priority: u8,

    // -- TS-specific options --

    /// Measurement name for time-series writes (ts sinks only)
    ts_measurement: []const u8 = "",
    /// Tag extractors: pairs of (tag_key, json_key) for extracting tags from record JSON.
    /// Stored as flat pairs: [tag_key_1, json_key_1, tag_key_2, json_key_2, ...]
    ts_tag_keys: []const []const u8 = &.{},
    /// Field extractors: pairs of (field_name, json_key) for extracting numeric fields.
    /// Stored as flat pairs: [field_name_1, json_key_1, field_name_2, json_key_2, ...]
    ts_field_keys: []const []const u8 = &.{},
    /// With no `fields`: under a stream source, the record field read and
    /// written as "value"; under a TS source, the field each point is
    /// written under. "value" when not given.
    ts_value_field: []const u8 = "",
    /// Whether `value_field` was given, which `fields` would leave unread.
    ts_value_field_set: bool = false,
};

// =============================================================================
// OperatorSpec — one operator in the pipeline
// =============================================================================

/// Specification for an operator in the pipeline.
pub const OperatorSpec = struct {
    /// Operator type (e.g., "filter", "map", "flatmap", "keyby", "passthrough")
    type_name: []const u8,
    /// Operator name (e.g., "positive-filter", "transform")
    name: []const u8,
    /// Declarative configuration for native operators.
    /// Keys are operator-specific (e.g., "condition", "key_expression").
    /// Stored as string→string pairs parsed from YAML operator config block.
    config: ?[]const ConfigEntry = null,

    /// A key-value config entry for declarative operator configuration.
    pub const ConfigEntry = struct {
        key: []const u8,
        value: []const u8,
    };

    /// Look up a config value by key. Returns null if not found or no config.
    pub fn getConfig(self: *const OperatorSpec, key: []const u8) ?[]const u8 {
        const entries = self.config orelse return null;
        for (entries) |entry| {
            if (std.mem.eql(u8, entry.key, key)) return entry.value;
        }
        return null;
    }
};

// =============================================================================
// JobDefinition — parsed configuration for a processing job
// =============================================================================

/// Parsed job definition extracted from YAML/JSON.
///
/// Specifies which Flo-Streams to read from (sources), which
/// primitives to write to (sinks), and what operators to chain
/// in between.
pub const JobDefinition = struct {
    /// Job name (defaults to "unnamed-job" if not specified)
    name: []const u8,
    /// Optional human-readable description (empty string if not provided)
    description: []const u8,
    /// Namespace for this job (inherited by sources/sinks when not overridden)
    namespace: []const u8,
    /// Default batch size for sources (defaults to 100)
    batch_size: u32,

    /// Source endpoints (at least one required)
    sources: std.ArrayList(SourceSpec),
    /// Sink endpoints (at least one required)
    sinks: std.ArrayList(SinkSpec),
    /// Ordered list of operator specifications
    operators: std.ArrayList(OperatorSpec),

    // =========================================================================
    // Convenience accessors
    // =========================================================================

    /// Primary source (sources[0]) — used by handler until multi-source is wired.
    pub fn primarySource(self: *const JobDefinition) ?*const SourceSpec {
        if (self.sources.items.len == 0) return null;
        return &self.sources.items[0];
    }

    /// Primary sink (sinks[0]) — used by handler until multi-sink is wired.
    pub fn primarySink(self: *const JobDefinition) ?*const SinkSpec {
        if (self.sinks.items.len == 0) return null;
        return &self.sinks.items[0];
    }

    // =========================================================================
    // Cleanup
    // =========================================================================

    /// Every namespace the job reads or writes: its own first, then each
    /// source's, sink's and lookup's, repeats and all.
    pub fn namespaces(self: *const JobDefinition) Namespaces {
        return .{ .def = self };
    }

    pub const Namespaces = struct {
        def: *const JobDefinition,
        at: usize = 0,

        pub fn next(it: *Namespaces) ?[]const u8 {
            const def = it.def;
            while (true) {
                var i = it.at;
                it.at += 1;
                if (i == 0) return orDefault(def.namespace);
                i -= 1;
                if (i < def.sources.items.len) return orDefault(def.sources.items[i].namespace);
                i -= def.sources.items.len;
                if (i < def.sinks.items.len) return orDefault(def.sinks.items[i].namespace);
                i -= def.sinks.items.len;
                if (i >= def.operators.items.len) return null;
                // A lookup's alone: a map's `namespace` is a field it makes.
                const op = &def.operators.items[i];
                if (!std.mem.eql(u8, op.type_name, "kv_lookup")) continue;
                return orDefault(op.getConfig("namespace") orelse "");
            }
        }

        /// What an empty name reads, wherever one is left: the parser
        /// leaves none.
        fn orDefault(ns: []const u8) []const u8 {
            return if (ns.len > 0) ns else "default";
        }
    };

    /// The reason the first invalid namespace this job names (at the top,
    /// on a source or sink, or in a lookup's `namespace` setting) is
    /// refused, or null if all are valid. A job reads and writes without
    /// passing a client's request check, so its definition is checked
    /// whole, at submit.
    pub fn namespaceRefusal(self: *const JobDefinition) ?[]const u8 {
        const nameRefusal = @import("../namespace/handler.zig").nameRefusal;
        var named = self.namespaces();
        while (named.next()) |ns| if (nameRefusal(ns)) |why| return why;
        // Refused here as the stream and queue handlers would refuse them,
        // so a job never runs against a name its writes can't use. A group
        // key separates stream from group with a NUL.
        for (self.sources.items) |src| if (resourceRefusal(src.stream)) |why| return why;
        for (self.sources.items) |src| if (reservedStreamName(src.stream)) return names.RESERVED_WHY;
        // A source another shard owns is read by naming it in a message
        // whose name fields are 16-bit lengths.
        for (self.sources.items) |src| {
            if (src.ts_measurement.len > limits.MAX_QUALIFIED_KEY) return "measurement name too long";
            if (src.ts_field.len > std.math.maxInt(u16)) return "field name too long";
        }
        for (self.sinks.items) |snk| if (snk.kind != .ts) if (resourceRefusal(snk.target)) |why| return why;
        // A TS sink's measurement, field and tag-key names, and a TS
        // source's, are names as a native write's are: refused here, at
        // submit, so no job runs whose every point its apply would refuse.
        for (self.sources.items) |src| if (client_names.hasControl(src.ts_measurement) or client_names.hasControl(src.ts_field)) return TS_NAME_CONTROL;
        for (self.sinks.items) |snk| if (snk.kind == .ts) {
            if (client_names.hasControl(snk.ts_measurement) or client_names.hasControl(snk.ts_value_field)) return TS_NAME_CONTROL;
            if (snk.target.len > limits.MAX_QUALIFIED_KEY) return "measurement name too long";
            var i: usize = 0;
            while (i < snk.ts_field_keys.len) : (i += 2) if (client_names.hasControl(snk.ts_field_keys[i])) return TS_NAME_CONTROL;
            i = 0;
            while (i < snk.ts_tag_keys.len) : (i += 2) if (client_names.hasControl(snk.ts_tag_keys[i])) return TS_NAME_CONTROL;
        };
        for (self.sinks.items) |snk| if (snk.kind == .stream and reservedStreamName(snk.target)) return names.RESERVED_WHY;
        return null;
    }

    const names = @import("../stream/names.zig");

    /// A stream name the server keeps for itself: no job reads or writes one.
    fn reservedStreamName(name: []const u8) bool {
        return names.reservedStreamName(name);
    }

    /// Whether the job reads or writes a stream the server keeps: refused
    /// at submit as unauthorized, and by `namespaceRefusal` wherever else.
    pub fn namesReservedStream(self: *const JobDefinition) bool {
        for (self.sources.items) |src| if (reservedStreamName(src.stream)) return true;
        for (self.sinks.items) |snk| if (snk.kind == .stream and reservedStreamName(snk.target)) return true;
        return false;
    }

    const TS_NAME_CONTROL = client_names.controlRefusal("a measurement, field or tag key name");

    fn resourceRefusal(name: []const u8) ?[]const u8 {
        if (name.len == 0) return null; // kv and ts endpoints name no stream or queue
        if (client_names.hasControl(name)) return comptime client_names.controlRefusal("a stream or queue name");
        if (name.len > limits.MAX_QUALIFIED_KEY) return "stream or queue name too long";
        return null;
    }

    /// Why this job cannot live in `home` (the namespace it is submitted
    /// to), or null: a job lives where it is submitted and writes only
    /// there. It may read other namespaces (sources, `kv_lookup`); a sink
    /// elsewhere would write into a namespace whose owner never chose it.
    /// The message is written into `buf`.
    pub fn homeRefusal(self: *const JobDefinition, home: []const u8, buf: []u8) ?[]const u8 {
        if (!std.mem.eql(u8, self.namespace, home)) {
            return std.fmt.bufPrint(buf, "the definition's namespace '{s}' is not the one it is submitted to ('{s}'); submit it with -n {s}", .{ self.namespace, home, self.namespace }) catch "the definition's namespace is not the one it is submitted to";
        }
        for (self.sinks.items) |snk| {
            if (std.mem.eql(u8, snk.namespace, home)) continue;
            return std.fmt.bufPrint(buf, "{s} sink '{s}' writes namespace '{s}', but a job writes only into its own ('{s}'); submit a job in '{s}' that reads from '{s}' instead", .{ @tagName(snk.kind), if (snk.target.len > 0) snk.target else snk.name, snk.namespace, home, snk.namespace, home }) catch "a sink writes outside the job's namespace";
        }
        return null;
    }

    /// Why this job cannot run on a server of `shard_count` shards, or null.
    /// A `kv_lookup` reads only the KV of the shard the job runs on.
    pub fn shardRefusal(self: *const JobDefinition, shard_count: u16) ?[]const u8 {
        if (shard_count <= 1) return null;
        for (self.operators.items) |op| {
            if (std.mem.eql(u8, op.type_name, "kv_lookup")) return "kv_lookup needs a one-shard server (--shards 1) until lookups can read other shards";
        }
        return null;
    }

    /// Why this job can't run, written into `buf`, if a record it reads
    /// can make more sink writes than one entry carries: a pipeline's
    /// writes for a record go in one entry with its cursor, so such a
    /// record could never be written. Each sink writes once per record it
    /// matches; a TS sink with a `fields` map, once per field. This is the
    /// most one record can make before an operator's fan-out (a flatmap)
    /// multiplies it; a record past the limit at run time is skipped.
    pub fn sinkWritesRefusal(self: *const JobDefinition, buf: []u8) ?[]const u8 {
        const max = @import("../contract/channels.zig").MAX_SENDS;
        var writes: usize = 0;
        for (self.sinks.items) |snk| writes += if (snk.kind == .ts and snk.ts_field_keys.len > 0) snk.ts_field_keys.len / 2 else 1;
        if (writes <= max) return null;
        return std.fmt.bufPrint(buf, "a record of this job can make up to {d} sink writes (one per sink, one per field of a TS sink's fields map), and one record may make at most {d}: use fewer sinks or fields, or split the job", .{ writes, max }) catch "a record of this job can make more sink writes than one record may make: use fewer sinks or fields, or split the job";
    }

    /// Every tag the job's sinks match on and its classify operators assign,
    /// into `tags`. The first past its limit, or null if all fit.
    pub fn fillTags(self: *const JobDefinition, tags: *TagRegistry) ?[]const u8 {
        for (self.sinks.items) |snk| for (snk.match orelse continue) |tag| {
            _ = tags.getOrCreate(tag) orelse return tag;
        };
        for (self.operators.items) |op| {
            if (!std.mem.eql(u8, op.type_name, "classify")) continue;
            for (op.config orelse continue) |entry| {
                if (!std.mem.startsWith(u8, entry.key, "tag_") and !std.mem.eql(u8, entry.key, "default_tag")) continue;
                _ = tags.getOrCreate(entry.value) orelse return entry.value;
            }
        }
        return null;
    }

    /// Why this job can't run, written into `buf`, if it names more tags
    /// than a record can carry: a sink matching on one past them would be
    /// given records it never asked for.
    pub fn tagsRefusal(self: *const JobDefinition, buf: []u8) ?[]const u8 {
        var tags: TagRegistry = .{};
        const past = self.fillTags(&tags) orelse return null;
        return std.fmt.bufPrint(buf, "a job takes at most {d} different tags, in its sinks' match and its classify operators together: \"{f}\" is one too many", .{ TagRegistry.MAX_TAGS, shown(past) }) catch std.fmt.comptimePrint("a job takes at most {d} different tags, in its sinks' match and its classify operators together", .{TagRegistry.MAX_TAGS});
    }

    /// Why this job can't run, written into `buf`, if a TS sink's names
    /// leave no room for a point: every record would be dropped. A tag's
    /// value is the record's, and at least a byte. Names that fit may still
    /// be too long beside a record's values: that point is dropped, counted.
    pub fn tsSinkRefusal(self: *const JobDefinition, buf: []u8) ?[]const u8 {
        for (self.sinks.items) |snk| {
            if (snk.kind != .ts) continue;
            // `name=v`, joined by commas.
            var tags: usize = 0;
            var i: usize = 0;
            while (i < snk.ts_tag_keys.len) : (i += 2) tags += snk.ts_tag_keys[i].len + "=v".len + @intFromBool(i > 0);
            if (tags > ts_mod.MAX_TAG_STRING) return std.fmt.bufPrint(buf, "TS sink \"{f}\": its tag names leave no room for their values: written as name=value pairs they take at least {d} bytes, and a point's tags are at most {d}", .{ shown(snk.name), tags, ts_mod.MAX_TAG_STRING }) catch std.fmt.comptimePrint("a TS sink's tag names leave no room for their values: a point's tags are at most {d} bytes", .{ts_mod.MAX_TAG_STRING});
            const room = ts_mod.MAX_WRITE_VALUE - ts_mod.TsWriteValue.MIN_SIZE;
            i = 0;
            while (i < snk.ts_field_keys.len) : (i += 2) {
                const len = snk.ts_field_keys[i].len;
                if (len + tags > room) return std.fmt.bufPrint(buf, "TS sink \"{f}\": field \"{f}\" is too long: its name ({d} bytes) and the point's tags (at least {d}) take at most {d} bytes together", .{ shown(snk.name), shown(snk.ts_field_keys[i]), len, tags, room }) catch std.fmt.comptimePrint("a TS sink's field name is too long: it and the point's tags take at most {d} bytes together", .{room});
            }
        }
        return null;
    }

    /// Why this job can't run, written into `buf`, if a kv_lookup's key
    /// template can make no key a KV holds, whatever the record: it is
    /// empty, or its literal parts alone are too long.
    pub fn lookupKeyRefusal(self: *const JobDefinition, buf: []u8) ?[]const u8 {
        for (self.operators.items) |op| {
            if (!std.mem.eql(u8, op.type_name, "kv_lookup")) continue;
            const literal = KvLookupOperator.literalBytes(op.getConfig("lookup_key") orelse continue);
            if (literal.whole and literal.bytes == 0) return std.fmt.bufPrint(buf, "operator \"{f}\": its lookup_key is empty", .{shown(op.name)}) catch "a kv_lookup's lookup_key is empty";
            if (literal.bytes > limits.MAX_QUALIFIED_KEY) return std.fmt.bufPrint(buf, "operator \"{f}\": its lookup_key is too long: {d} bytes without what a record fills in, and a key is at most {d}", .{ shown(op.name), literal.bytes, limits.MAX_QUALIFIED_KEY }) catch std.fmt.comptimePrint("a kv_lookup's lookup_key is too long: a key is at most {d} bytes", .{limits.MAX_QUALIFIED_KEY});
        }
        return null;
    }

    /// The first of a job's own limits it is past, whatever server it runs
    /// on: what a submit refuses and `flo validate` reports.
    pub fn limitsRefusal(self: *const JobDefinition, buf: []u8) ?[]const u8 {
        return self.tagsRefusal(buf) orelse self.tsSinkRefusal(buf) orelse self.lookupKeyRefusal(buf);
    }

    /// A name as a refusal says it: its first bytes, escaped, so a long one
    /// leaves room for the reason.
    fn shown(name: []const u8) client_names.Escaped {
        var end = @min(name.len, 40);
        // Never inside a UTF-8 sequence.
        if (end < name.len) while (end > 0 and name[end] & 0xC0 == 0x80) : (end -= 1) {};
        return client_names.escaped(name[0..end]);
    }

    /// Free all owned memory.
    pub fn deinit(self: *JobDefinition, allocator: Allocator) void {
        allocator.free(self.name);
        allocator.free(self.description);
        allocator.free(self.namespace);

        for (self.sources.items) |src| {
            allocator.free(src.name);
            allocator.free(src.stream);
            allocator.free(src.namespace);
            // TS-specific fields
            if (src.ts_measurement.len > 0) allocator.free(src.ts_measurement);
            if (src.ts_field.len > 0) allocator.free(src.ts_field);
            for (src.ts_tags) |t| allocator.free(t);
            if (src.ts_tags.len > 0) allocator.free(src.ts_tags);
        }
        self.sources.deinit(allocator);

        for (self.sinks.items) |snk| {
            allocator.free(snk.name);
            allocator.free(snk.target);
            allocator.free(snk.namespace);
            allocator.free(snk.key_prefix);
            allocator.free(snk.separator);
            if (snk.match) |match_list| {
                for (match_list) |t| allocator.free(t);
                allocator.free(match_list);
            }
            // TS-specific fields
            if (snk.ts_measurement.len > 0) allocator.free(snk.ts_measurement);
            if (snk.ts_value_field.len > 0) allocator.free(snk.ts_value_field);
            for (snk.ts_tag_keys) |k| allocator.free(k);
            if (snk.ts_tag_keys.len > 0) allocator.free(snk.ts_tag_keys);
            for (snk.ts_field_keys) |k| allocator.free(k);
            if (snk.ts_field_keys.len > 0) allocator.free(snk.ts_field_keys);
        }
        self.sinks.deinit(allocator);

        for (self.operators.items) |op| {
            allocator.free(op.type_name);
            allocator.free(op.name);
            if (op.config) |entries| {
                for (entries) |entry| {
                    allocator.free(entry.key);
                    allocator.free(entry.value);
                }
                allocator.free(entries);
            }
        }
        self.operators.deinit(allocator);
    }
};

// =============================================================================
// TagRegistry tests
// =============================================================================

test "TagRegistry: getOrCreate adds and returns bit positions" {
    var reg: TagRegistry = .{};
    const bit0 = reg.getOrCreate("errors").?;
    const bit1 = reg.getOrCreate("warnings").?;
    try std.testing.expectEqual(@as(u5, 0), bit0);
    try std.testing.expectEqual(@as(u5, 1), bit1);
    try std.testing.expectEqual(@as(u5, 2), reg.count);
}

test "TagRegistry: getOrCreate returns existing bit position" {
    var reg: TagRegistry = .{};
    _ = reg.getOrCreate("errors");
    _ = reg.getOrCreate("warnings");
    const again = reg.getOrCreate("errors").?;
    try std.testing.expectEqual(@as(u5, 0), again);
    try std.testing.expectEqual(@as(u5, 2), reg.count);
}

test "TagRegistry: resolve finds existing tag" {
    var reg: TagRegistry = .{};
    _ = reg.getOrCreate("errors");
    _ = reg.getOrCreate("warnings");
    try std.testing.expectEqual(@as(u5, 1), reg.resolve("warnings").?);
}

test "TagRegistry: resolve returns null for unknown tag" {
    var reg: TagRegistry = .{};
    _ = reg.getOrCreate("errors");
    try std.testing.expect(reg.resolve("unknown") == null);
}

test "TagRegistry: buildMask computes bitmask from names" {
    var reg: TagRegistry = .{};
    _ = reg.getOrCreate("errors"); // bit 0
    _ = reg.getOrCreate("warnings"); // bit 1
    _ = reg.getOrCreate("info"); // bit 2

    const mask = reg.buildMask(&.{ "errors", "info" });
    try std.testing.expectEqual(@as(u32, 0b101), mask);
}

test "TagRegistry: buildMask makes no mask with an unknown name in it" {
    var reg: TagRegistry = .{};
    _ = reg.getOrCreate("errors"); // bit 0

    try std.testing.expectEqual(@as(?u32, null), reg.buildMask(&.{ "errors", "nonexistent" }));
    try std.testing.expectEqual(@as(?u32, null), reg.buildMask(&.{"nonexistent"}));
}

test "JobDefinition: a job naming a 33rd tag is refused by that tag's name, wherever it is; one naming the same tag twice counts it once" {
    const parser = @import("parser.zig");
    const allocator = std.testing.allocator;
    // `matched` sinks each matching on its own tag, and a classify operator
    // assigning `assigned` more; `t0` is in both.
    const Job = struct {
        fn of(buf: []u8, matched: usize, assigned: usize) ![]const u8 {
            var w: std.Io.Writer = .fixed(buf);
            try w.writeAll("{\"kind\":\"Processing\",\"sources\":[{\"stream\":{\"name\":\"in\"}}],\"sinks\":[");
            for (0..matched) |i| try w.print("{s}{{\"match\":\"t{d}\",\"stream\":{{\"name\":\"o{d}\"}}}}", .{ if (i == 0) "" else ",", i, i });
            try w.writeAll("],\"operators\":[{\"type\":\"classify\",\"name\":\"c\",\"rules\":[{\"condition\":\"json:a>1\",\"tag\":\"t0\"}");
            for (0..assigned) |i| try w.print(",{{\"condition\":\"json:a>1\",\"tag\":\"c{d}\"}}", .{i});
            try w.writeAll("]}]}");
            return w.buffered();
        }
    };
    var buf: [8192]u8 = undefined;
    var why: [256]u8 = undefined;
    for ([_]struct { usize, usize, ?[]const u8 }{ .{ 32, 0, null }, .{ 16, 16, null }, .{ 33, 0, "\"t32\"" }, .{ 16, 17, "\"c16\"" } }) |c| {
        var def = try parser.parseJobDefinition(allocator, try Job.of(&buf, c[0], c[1]), null);
        defer def.deinit(allocator);
        const refused = def.tagsRefusal(&why);
        const named = c[2] orelse {
            try std.testing.expect(refused == null);
            continue;
        };
        try std.testing.expect(std.mem.indexOf(u8, refused.?, "at most 32 different tags") != null);
        try std.testing.expect(std.mem.indexOf(u8, refused.?, named) != null);
    }
}

test "JobDefinition: a kv_lookup whose key template can make no key is refused, naming the operator; one a record may still fit is taken" {
    const parser = @import("parser.zig");
    const allocator = std.testing.allocator;
    const long: [limits.MAX_QUALIFIED_KEY + 1]u8 = @splat('k');
    const longest = long[0..limits.MAX_QUALIFIED_KEY];
    var buf: [limits.MAX_QUALIFIED_KEY + 512]u8 = undefined;
    var why: [256]u8 = undefined;
    for ([_]struct { []const u8, []const u8, ?[]const u8 }{
        .{ longest, "", null },
        .{ &long, "", "is too long: 4097 bytes" },
        .{ "", "", "is empty" },
        .{ "", "${$.id}", null },
        .{ longest, "${$.id}", null },
        .{ longest, "${$.id}k", "is too long: 4097 bytes" },
    }) |c| {
        const json = try std.fmt.bufPrint(&buf, "{{\"kind\":\"Processing\",\"sources\":[{{\"stream\":{{\"name\":\"in\"}}}}],\"sinks\":[{{\"stream\":{{\"name\":\"out\"}}}}],\"operators\":[{{\"type\":\"kv_lookup\",\"name\":\"look\",\"lookup_key\":\"{s}{s}\"}}]}}", .{ c[0], c[1] });
        var def = try parser.parseJobDefinition(allocator, json, null);
        defer def.deinit(allocator);
        const refused = def.limitsRefusal(&why);
        const says = c[2] orelse {
            try std.testing.expect(refused == null);
            continue;
        };
        const said = refused orelse return error.TestExpectedRefusal;
        try std.testing.expect(std.mem.indexOf(u8, said, "\"look\": its lookup_key ") != null);
        try std.testing.expect(std.mem.indexOf(u8, said, says) != null);
    }
}

test "JobDefinition: a TS sink whose names leave no room for a point is refused; at the limit its point is built" {
    const parser = @import("parser.zig");
    const sink_payload = @import("sink_payload.zig");
    const allocator = std.testing.allocator;
    const Job = struct {
        fn of(buf: []u8, tag: []const u8, field: []const u8) ![]const u8 {
            return std.fmt.bufPrint(buf, "{{\"kind\":\"Processing\",\"sources\":[{{\"stream\":{{\"name\":\"in\"}}}}],\"sinks\":[{{\"name\":\"points\",\"ts\":{{\"measurement\":\"m\",\"tags\":{{\"h\":\"h\",\"{s}\":\"t\"}},\"fields\":{{\"{s}\":\"v\"}}}}}}]}}", .{ tag, field });
        }
    };
    const long: [2048]u8 = @splat('n');
    // `h=v,` and `<tag>=v`.
    const tag_max = ts_mod.MAX_TAG_STRING - 6;
    // Beside `h=v,t=v`.
    const field_max = ts_mod.MAX_WRITE_VALUE - ts_mod.TsWriteValue.MIN_SIZE - 7;
    var buf: [4096]u8 = undefined;
    var why: [256]u8 = undefined;
    var out: [4096]u8 = undefined;
    var tags_buf: [ts_mod.MAX_TAG_STRING + 1]u8 = undefined;
    for ([_]struct { []const u8, []const u8, ?[]const u8 }{
        .{ long[0..tag_max], "f", null },
        .{ long[0 .. tag_max + 1], "f", "its tag names leave no room" },
        .{ "t", long[0..field_max], null },
        .{ "t", long[0 .. field_max + 1], "is too long: its name (1510 bytes)" },
    }) |c| {
        var def = try parser.parseJobDefinition(allocator, try Job.of(&buf, c[0], c[1]), null);
        defer def.deinit(allocator);
        const refused = def.tsSinkRefusal(&why);
        try std.testing.expectEqual(c[2] == null, refused == null);
        // The refusal is the write's own limit: the shortest point these
        // names make is built just when the job is taken.
        const tags = try std.fmt.bufPrint(&tags_buf, "h=v,{s}=v", .{c[0]});
        const built = tags.len <= ts_mod.MAX_TAG_STRING and sink_payload.ts(&out, .default, "m", c[1], 1, 0, tags) == .built;
        try std.testing.expectEqual(c[2] == null, built);
        if (c[2]) |text| {
            try std.testing.expect(std.mem.indexOf(u8, refused.?, text) != null);
            try std.testing.expect(std.mem.indexOf(u8, refused.?, "\"points\"") != null);
        }
    }
}

test "TagRegistry: capacity limit" {
    var reg: TagRegistry = .{};
    var buf: [32][10]u8 = undefined;
    for (0..32) |i| {
        const name = std.fmt.bufPrint(&buf[i], "tag{d}", .{i}) catch unreachable;
        try std.testing.expect(reg.getOrCreate(name) != null);
    }
    // 33rd tag should fail
    try std.testing.expect(reg.getOrCreate("overflow") == null);
}

test "JobDefinition: kv_lookup is refused on a server of more than one shard" {
    const parser = @import("parser.zig");
    const allocator = std.testing.allocator;
    var with = try parser.parseJobDefinition(allocator,
        \\{"kind":"Processing","sources":[{"stream":{"name":"in"}}],"sinks":[{"stream":{"name":"out"}}],
        \\ "operators":[{"type":"kv_lookup","name":"l","lookup_key":"k"}]}
    , null);
    defer with.deinit(allocator);
    var without = try parser.parseJobDefinition(allocator,
        \\{"kind":"Processing","sources":[{"stream":{"name":"in"}}],"sinks":[{"stream":{"name":"out"}}]}
    , null);
    defer without.deinit(allocator);
    try std.testing.expect(with.shardRefusal(1) == null);
    try std.testing.expect(std.mem.indexOf(u8, with.shardRefusal(2).?, "--shards 1") != null);
    try std.testing.expect(without.shardRefusal(2) == null);
}

test "JobDefinition: a job whose record could make more sink writes than one entry carries is refused" {
    const parser = @import("parser.zig");
    const allocator = std.testing.allocator;
    // One TS sink with a fields map of `n` fields, beside one stream sink.
    const Job = struct {
        fn of(buf: []u8, n: usize) ![]const u8 {
            var w: std.Io.Writer = .fixed(buf);
            try w.writeAll("{\"kind\":\"Processing\",\"sources\":[{\"stream\":{\"name\":\"in\"}}],\"sinks\":[{\"stream\":{\"name\":\"out\"}},{\"ts\":{\"measurement\":\"m\",\"fields\":{");
            for (0..n) |i| try w.print("{s}\"f{d}\":\"v{d}\"", .{ if (i == 0) "" else ",", i, i });
            try w.writeAll("}}}]}");
            return w.buffered();
        }
    };
    var buf: [4096]u8 = undefined;
    var why: [256]u8 = undefined;
    var fits = try parser.parseJobDefinition(allocator, try Job.of(&buf, 63), null);
    defer fits.deinit(allocator);
    try std.testing.expect(fits.sinkWritesRefusal(&why) == null);
    var past = try parser.parseJobDefinition(allocator, try Job.of(&buf, 64), null);
    defer past.deinit(allocator);
    try std.testing.expectEqualStrings("a record of this job can make up to 65 sink writes (one per sink, one per field of a TS sink's fields map), and one record may make at most 64: use fewer sinks or fields, or split the job", past.sinkWritesRefusal(&why).?);
}
