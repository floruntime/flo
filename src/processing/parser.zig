//! Processing Job Definition Parser
//!
//! Parses job definitions from YAML (converted to JSON internally) or JSON,
//! with the same rule as the workflow parser: a key the parser doesn't read,
//! a value of the wrong kind, an unknown operator type, or a duplicated key
//! is refused, naming the key and where it is.
//!
//! ```yaml
//! sources:
//!   - name: events-source
//!     stream:
//!       name: input-events
//!       namespace: production
//!       partitions: all
//!       batch_size: 100
//!   - name: cpu-metrics
//!     ts:
//!       measurement: cpu_usage
//!       namespace: production
//! sinks:
//!   - name: output
//!     stream:
//!       name: results
//!   - name: profiles
//!     kv:
//!       namespace: profiles
//!       key_prefix: user
//! ```
//!
//! ```zig
//! var diag: parser.Diagnostic = .{};
//! var def = try parser.parseJobDefinition(allocator, yaml_content, &diag);
//! defer def.deinit(allocator);
//! ```

const std = @import("std");
const stdx = @import("stdx");
const limits = @import("../protocol/limits.zig");
const ts_mod = @import("../projection/ts.zig");
const MAX_SENDS = @import("../contract/channels.zig").MAX_SENDS;
const mem = std.mem;
const Allocator = mem.Allocator;

const job_definition = @import("definition.zig");
const ExprFilterOperator = @import("operators/expr_filter.zig").ExprFilterOperator;
const yaml_to_json = @import("../util/yaml_to_json.zig");
const definition_diag = @import("../util/definition_diag.zig");

pub const Diagnostic = definition_diag.Diagnostic;

// Re-export types for convenience
pub const JobDefinition = job_definition.JobDefinition;
pub const SourceSpec = job_definition.SourceSpec;
pub const SourceKind = job_definition.SourceKind;
pub const SinkSpec = job_definition.SinkSpec;
pub const SinkKind = job_definition.SinkKind;
pub const OperatorSpec = job_definition.OperatorSpec;

// =============================================================================
// Parse Errors
// =============================================================================

/// The longest job name: what a list page holds of a name.
pub const MAX_JOB_NAME: usize = @import("../protocol/limits.zig").MAX_QUALIFIED_KEY;

pub const ParseError = error{
    MissingRequiredField,
    InvalidKind,
    InvalidFieldType,
    UnknownKey,
    DuplicateKey,
    UnknownOperatorType,
    MissingSource,
    MissingSink,
    MissingSourceStream,
    MissingSinkTarget,
    InvalidPartitions,
    InvalidFormat,
    /// A key or operator type the format reserves for a feature the engine doesn't run yet.
    NotYetSupported,
    OutOfMemory,
};

// =============================================================================
// Strict JSON Value Helpers
// =============================================================================

const JsonValue = std.json.Value;
const D = *Diagnostic;
const kindName = definition_diag.kindName;

fn checkKeys(d: D, obj: JsonValue, comptime allowed: []const []const u8) ParseError!void {
    return definition_diag.checkKeys(d, obj, allowed, ParseError.UnknownKey);
}

fn wrongKind(d: D, key: []const u8, want: []const u8, v: JsonValue) ParseError {
    return d.fail(ParseError.InvalidFieldType, "\"{s}\" must be {s}, not {s}", .{ key, want, kindName(v) });
}

fn optString(d: D, obj: JsonValue, key: []const u8) ParseError!?[]const u8 {
    const v = obj.object.get(key) orelse return null;
    return if (v == .string) v.string else wrongKind(d, key, "a string", v);
}

/// The namespace `obj` names. Empty is as left out: read later, an empty
/// name would mean "default", not the job's own.
fn namespaceOr(d: D, obj: JsonValue, own: []const u8) ParseError![]const u8 {
    const ns = try optString(d, obj, "namespace") orelse return own;
    return if (ns.len > 0) ns else own;
}

fn reqString(d: D, obj: JsonValue, key: []const u8, err: ParseError) ParseError![]const u8 {
    return try optString(d, obj, key) orelse d.fail(err, "missing required key \"{s}\"", .{key});
}

fn optInt(d: D, obj: JsonValue, key: []const u8) ParseError!?i64 {
    const v = obj.object.get(key) orelse return null;
    return if (v == .integer) v.integer else wrongKind(d, key, "an integer", v);
}

/// The most records one poll of a source reads. A poll reads a page a
/// tick, each page gated behind the last one's batch applying, so this
/// bounds a poll's run of back-to-back pages: 128 of a stream's 64-record
/// pages, 16 of a TS source's 512-point ones. A poll that reads all of it
/// with the source holding more waits the poll interval from its last
/// page before the next.
pub const MAX_BATCH_SIZE: u32 = 8192;

/// The least a source's `poll_interval_ms` may be: how often a poll may
/// start, and with nothing new to read, how often an idle source is read
/// again.
pub const MIN_POLL_INTERVAL_MS: u32 = 10;

/// A source's `poll_interval_ms`: `MIN_POLL_INTERVAL_MS` or more.
fn optPollInterval(d: D, obj: JsonValue) ParseError!?u32 {
    const v = try optInt(d, obj, "poll_interval_ms") orelse return null;
    if (v < MIN_POLL_INTERVAL_MS or v > std.math.maxInt(u32)) return d.fail(ParseError.InvalidFormat, "\"poll_interval_ms\" must be {d} to {d}, not {d}", .{ MIN_POLL_INTERVAL_MS, std.math.maxInt(u32), v });
    return @intCast(v);
}

/// `batch_size`, at the job or a source: 1 to `MAX_BATCH_SIZE`.
fn optBatchSize(d: D, obj: JsonValue) ParseError!?u32 {
    const v = try optInt(d, obj, "batch_size") orelse return null;
    if (v < 1 or v > MAX_BATCH_SIZE) return d.fail(ParseError.InvalidFormat, "\"batch_size\" must be 1 to {d}, not {d}", .{ MAX_BATCH_SIZE, v });
    return @intCast(v);
}

/// A positive integer key as `T`, or refused when it is zero, negative or
/// more than `T` holds.
fn optPositive(comptime T: type, d: D, obj: JsonValue, key: []const u8, err: ParseError) ParseError!?T {
    const v = try optInt(d, obj, key) orelse return null;
    if (v <= 0) return d.fail(err, "\"{s}\" must be at least 1, not {d}", .{ key, v });
    return std.math.cast(T, v) orelse d.fail(err, "\"{s}\" must be at most {d}, not {d}", .{ key, std.math.maxInt(T), v });
}

fn optBool(d: D, obj: JsonValue, key: []const u8) ParseError!?bool {
    const v = obj.object.get(key) orelse return null;
    return if (v == .bool) v.bool else wrongKind(d, key, "true or false", v);
}

fn optObject(d: D, obj: JsonValue, key: []const u8) ParseError!?JsonValue {
    const v = obj.object.get(key) orelse return null;
    return if (v == .object) v else wrongKind(d, key, "a map", v);
}

fn optArray(d: D, obj: JsonValue, key: []const u8) ParseError!?[]const JsonValue {
    const v = obj.object.get(key) orelse return null;
    return if (v == .array) v.array.items else wrongKind(d, key, "a list", v);
}

fn dupe(allocator: Allocator, s: []const u8) ParseError![]u8 {
    return allocator.dupe(u8, s) catch ParseError.OutOfMemory;
}

// =============================================================================
// Job Definition Parser
// =============================================================================

/// Parse a job definition from YAML or JSON. On a refusal other than
/// OutOfMemory, `diag` (when given) says what and where.
pub fn parseJobDefinition(allocator: Allocator, content: []const u8, diag: ?*Diagnostic) ParseError!JobDefinition {
    return parseJobDefinitionWithNamespace(allocator, content, null, diag);
}

/// Parse a job definition with an optional fallback namespace.
///
/// Resolution order for source/sink namespaces:
///   1. Explicit `namespace:` on the individual source/sink
///   2. Top-level `namespace:` in the definition
///   3. `fallback_namespace` (typically the command/job namespace)
///   4. `"default"`
pub fn parseJobDefinitionWithNamespace(allocator: Allocator, content: []const u8, fallback_namespace: ?[]const u8, diag: ?*Diagnostic) ParseError!JobDefinition {
    var scratch: Diagnostic = .{};
    const d = diag orelse &scratch;

    if (std.json.parseFromSlice(JsonValue, allocator, content, .{})) |parsed| {
        defer parsed.deinit();
        return parseJobDefinitionFromJson(allocator, parsed.value, fallback_namespace, d);
    } else |err| switch (err) {
        error.OutOfMemory => return ParseError.OutOfMemory,
        error.DuplicateField => return definition_diag.failDuplicateKey(allocator, d, content, ParseError.DuplicateKey),
        else => {},
    }

    // Not JSON: YAML, converted to JSON.
    const json_content = yaml_to_json.convert(allocator, content) catch |err| return switch (err) {
        error.OutOfMemory => ParseError.OutOfMemory,
        error.NestingTooDeep => d.fail(ParseError.InvalidFormat, "YAML nesting is limited to {d} levels", .{yaml_to_json.MAX_DEPTH}),
        else => d.fail(ParseError.InvalidFormat, "the definition is neither JSON nor YAML", .{}),
    };
    defer allocator.free(json_content);

    const parsed = std.json.parseFromSlice(JsonValue, allocator, json_content, .{}) catch |err| switch (err) {
        error.OutOfMemory => return ParseError.OutOfMemory,
        error.DuplicateField => return definition_diag.failDuplicateKey(allocator, d, json_content, ParseError.DuplicateKey),
        else => return d.fail(ParseError.InvalidFormat, "the definition is neither JSON nor YAML", .{}),
    };
    defer parsed.deinit();

    return parseJobDefinitionFromJson(allocator, parsed.value, fallback_namespace, d);
}

fn parseJobDefinitionFromJson(allocator: Allocator, root: JsonValue, fallback_namespace: ?[]const u8, d: D) ParseError!JobDefinition {
    if (root != .object) return d.fail(ParseError.InvalidFormat, "a job definition must be a map, not {s}", .{kindName(root)});
    try checkKeys(d, root, &.{
        "kind",    "name",  "description", "namespace", "batch_size",
        "sources", "sinks", "operators",
    });

    const kind = try reqString(d, root, "kind", ParseError.MissingRequiredField);
    if (!mem.eql(u8, kind, "Processing")) return d.fail(ParseError.InvalidKind, "\"kind\" must be Processing, not \"{s}\"", .{kind});

    const name = try optString(d, root, "name") orelse "unnamed-job";
    // A list page lists names this long at most: a longer one would fail
    // every page that reaches it.
    if (name.len > MAX_JOB_NAME) return d.fail(ParseError.InvalidFieldType, "a job name is at most {d} bytes, not {d}", .{ MAX_JOB_NAME, name.len });
    const description = try optString(d, root, "description") orelse "";
    const effective_namespace = try namespaceOr(d, root, fallback_namespace orelse "default");
    const batch_size = try optBatchSize(d, root) orelse 100;

    // Owns everything from here; "" frees as nothing.
    var def: JobDefinition = .{
        .name = "",
        .description = "",
        .namespace = "",
        .batch_size = batch_size,
        .sources = .empty,
        .sinks = .empty,
        .operators = .empty,
    };
    errdefer def.deinit(allocator);
    def.name = try dupe(allocator, name);
    def.description = try dupe(allocator, description);
    def.namespace = try dupe(allocator, effective_namespace);

    if (try optArray(d, root, "sources")) |arr| {
        const list_mark = d.push("sources");
        defer d.pop(list_mark);
        if (arr.len > job_definition.MAX_SOURCES) return d.fail(ParseError.InvalidFormat, "a job has at most {d} sources, not {d}", .{ job_definition.MAX_SOURCES, arr.len });
        for (arr, 0..) |item, idx| {
            const mark = d.pushIndex(idx);
            defer d.pop(mark);
            try parseOneSource(allocator, d, item, idx, batch_size, effective_namespace, &def.sources);
        }
    }

    if (try optArray(d, root, "sinks")) |arr| {
        const list_mark = d.push("sinks");
        defer d.pop(list_mark);
        if (arr.len > job_definition.MAX_SINKS) return d.fail(ParseError.InvalidFormat, "a job has at most {d} sinks, not {d}", .{ job_definition.MAX_SINKS, arr.len });
        for (arr, 0..) |item, idx| {
            const mark = d.pushIndex(idx);
            defer d.pop(mark);
            try parseOneSink(allocator, d, item, idx, effective_namespace, &def.sinks);
        }
    }

    if (try optArray(d, root, "operators")) |arr| {
        const list_mark = d.push("operators");
        defer d.pop(list_mark);
        if (arr.len > job_definition.MAX_OPERATORS) return d.fail(ParseError.InvalidFormat, "a job has at most {d} operators, not {d}", .{ job_definition.MAX_OPERATORS, arr.len });
        for (arr, 0..) |item, idx| {
            const mark = d.pushIndex(idx);
            defer d.pop(mark);
            try parseOperator(allocator, d, item, effective_namespace, &def.operators);
        }
    }

    if (def.sources.items.len == 0) return d.fail(ParseError.MissingSource, "a job needs at least one source", .{});
    for (def.sources.items, 0..) |a, i| {
        if (a.kind != .stream) continue;
        for (def.sources.items[0..i]) |b| {
            if (b.kind == .stream and mem.eql(u8, a.stream, b.stream) and mem.eql(u8, a.namespace, b.namespace)) {
                return d.fail(ParseError.InvalidFormat, "sources '{s}' and '{s}' both read stream '{s}' in namespace '{s}'; a job reads a stream once", .{ b.name, a.name, a.stream, a.namespace });
            }
        }
    }
    if (def.sinks.items.len == 0) return d.fail(ParseError.MissingSink, "a job needs at least one sink", .{});
    // A TS source's records have no key, so a KV sink would write none, or
    // every point over the last under its bare prefix.
    for (def.sources.items) |src| {
        if (src.kind != .ts) continue;
        for (def.sinks.items) |snk| {
            if (snk.kind == .kv) return d.fail(ParseError.InvalidFormat, "KV sink '{s}' can't take TS source '{s}': its records have no key to write under; use a stream, queue or TS sink", .{ snk.name, src.name });
            // A TS source's point goes on with its own value and tags, so
            // a TS sink's map of a record's fields would go unread.
            // The advice comes first so long names can't cut it off.
            if (snk.kind == .ts and (snk.ts_tag_keys.len > 0 or snk.ts_field_keys.len > 0)) {
                const maps: []const u8 = if (snk.ts_field_keys.len == 0) "tags" else if (snk.ts_tag_keys.len == 0) "fields" else "tags and fields";
                return d.fail(ParseError.InvalidFormat, "split the job to map a stream source's records: TS sink '{s}' maps {s}, but TS source '{s}' gives points, which keep their own value and tags", .{ snk.name, maps, src.name });
            }
        }
    }
    // `value_field` names the record field a stream source's records are
    // read from, written as "value", and the field a TS source's points are
    // written under: in a job with both, one sink would write each under
    // another name.
    const ts_src = for (def.sources.items) |src| {
        if (src.kind == .ts) break src;
    } else null;
    const stream_src = for (def.sources.items) |src| {
        if (src.kind == .stream) break src;
    } else null;
    if (ts_src != null and stream_src != null) for (def.sinks.items) |snk| {
        if (snk.kind == .ts and !mem.eql(u8, snk.ts_value_field, "value"))
            return d.fail(ParseError.InvalidFormat, "split the job to name a value field: TS sink '{s}' sets \"value_field\", which for stream source '{s}' names the record field read, and for TS source '{s}' the field written", .{ snk.name, stream_src.?.name, ts_src.?.name });
    };
    // With `fields`, each point is written under its own field's name from
    // the record field it maps: `value_field` would go unread. Checked after
    // the rules above, so a job to split is told so first.
    for (def.sinks.items) |snk| {
        if (snk.kind == .ts and snk.ts_value_field_set and snk.ts_field_keys.len > 0)
            return d.fail(ParseError.InvalidFormat, "TS sink '{s}' can't give both \"value_field\" and \"fields\": each of \"fields\" names the point it writes and the record field it reads", .{snk.name});
    }

    return def;
}

// =============================================================================
// Operators
// =============================================================================

/// Each operator type and the keys it reads besides `type` and `name`.
/// `map` reads every other key as an output field.
const operator_keys = [_]struct { []const u8, ?[]const []const u8 }{
    .{ "filter", &.{"condition"} },
    .{ "passthrough", &.{} },
    .{ "keyby", &.{"key_expression"} },
    .{ "aggregate", &.{ "function", "field", "window", "window_size", "window_count" } },
    .{ "map", null },
    .{ "flatmap", &.{ "array_field", "element_key" } },
    .{ "kv_lookup", &.{ "lookup_key", "namespace", "mode", "enrich_field" } },
    .{ "classify", &.{ "rules", "default_tag" } },
};

const NotYet = struct { []const u8, []const u8 };

/// Keys the format defines for event time, which the engine doesn't have yet.
/// Each names what a job can do today.
const not_yet_source_keys = [_]NotYet{
    .{ "event_time_field", "records are taken in the order they arrive" },
    .{ "max_delay_ms", "records are taken in the order they arrive, so none is late" },
};

const not_yet_aggregate_keys = [_]NotYet{
    .{ "window_size_ms", "use window: count with window_count" },
    .{ "window_slide_ms", "use window: count with window_count" },
    .{ "session_gap_ms", "use window: count with window_count" },
};

const not_yet_operator_types = [_][]const u8{ "dedup", "join", "no_event_for" };

fn refuseNotYet(d: D, obj: JsonValue, comptime keys: []const NotYet) ParseError!void {
    inline for (keys) |entry| {
        if (obj.object.contains(entry[0]))
            return d.fail(ParseError.NotYetSupported, "\"" ++ entry[0] ++ "\" isn't supported yet; " ++ entry[1], .{});
    }
}

fn freeConfig(allocator: Allocator, entries: []const OperatorSpec.ConfigEntry) void {
    for (entries) |e| {
        allocator.free(e.key);
        allocator.free(e.value);
    }
}

fn appendConfig(allocator: Allocator, config: *std.ArrayList(OperatorSpec.ConfigEntry), key: []const u8, value: []const u8) ParseError!void {
    const k = try dupe(allocator, key);
    errdefer allocator.free(k);
    const v = try dupe(allocator, value);
    errdefer allocator.free(v);
    config.append(allocator, .{ .key = k, .value = v }) catch return ParseError.OutOfMemory;
}

fn parseOperator(allocator: Allocator, d: D, item: JsonValue, default_namespace: []const u8, operators: *std.ArrayList(OperatorSpec)) ParseError!void {
    if (item != .object) return d.fail(ParseError.InvalidFieldType, "an operator must be a map, not {s}", .{kindName(item)});
    const op_type = try reqString(d, item, "type", ParseError.MissingRequiredField);
    const op_name = try optString(d, item, "name") orelse op_type;

    for (not_yet_operator_types) |t| {
        if (mem.eql(u8, op_type, t)) return d.fail(
            ParseError.NotYetSupported,
            "operator type \"{s}\" isn't supported yet (filter|passthrough|keyby|aggregate|map|flatmap|kv_lookup|classify)",
            .{op_type},
        );
    }
    if (mem.eql(u8, op_type, "aggregate")) try refuseNotYet(d, item, &not_yet_aggregate_keys);

    const allowed: ?[]const []const u8 = inline for (operator_keys) |entry| {
        if (mem.eql(u8, op_type, entry[0])) break entry[1];
    } else return d.fail(
        ParseError.UnknownOperatorType,
        "unknown operator type \"{s}\" (filter|passthrough|keyby|aggregate|map|flatmap|kv_lookup|classify)",
        .{op_type},
    );

    try checkOperatorSettings(d, item, op_type);

    var config: std.ArrayList(OperatorSpec.ConfigEntry) = .empty;
    errdefer {
        freeConfig(allocator, config.items);
        config.deinit(allocator);
    }

    var it = item.object.iterator();
    next: while (it.next()) |entry| {
        const key = entry.key_ptr.*;
        if (mem.eql(u8, key, "type") or mem.eql(u8, key, "name")) continue;
        if (allowed) |keys| {
            for (keys) |k| {
                if (mem.eql(u8, key, k)) break;
            } else return d.fail(ParseError.UnknownKey, "unknown key \"{s}\" for a {s} operator", .{ key, op_type });
        }
        if (mem.eql(u8, op_type, "classify") and mem.eql(u8, key, "rules")) continue :next;
        if (mem.eql(u8, op_type, "kv_lookup") and mem.eql(u8, key, "namespace")) continue :next;

        var num_buf: [64]u8 = undefined;
        const value: []const u8 = switch (entry.value_ptr.*) {
            .string => |s| s,
            .integer => |n| std.fmt.bufPrint(&num_buf, "{d}", .{n}) catch unreachable,
            .float => |f| std.fmt.bufPrint(&num_buf, "{d}", .{f}) catch unreachable,
            .bool => |b| if (b) "true" else "false",
            else => |v| return wrongKind(d, key, "a string, number or boolean", v),
        };
        // The operator reads a count window's size as `window_size`.
        const config_key = if (mem.eql(u8, key, "window_count")) "window_size" else key;
        try appendConfig(allocator, &config, config_key, value);
    }

    // A classify operator's `rules:` list becomes indexed condition_N/tag_N pairs.
    if (mem.eql(u8, op_type, "classify")) {
        if (try optArray(d, item, "rules")) |rules| {
            const rules_mark = d.push("rules");
            defer d.pop(rules_mark);
            for (rules, 0..) |rule, i| {
                const mark = d.pushIndex(i);
                defer d.pop(mark);
                if (rule != .object) return d.fail(ParseError.InvalidFieldType, "a rule must be a map, not {s}", .{kindName(rule)});
                try checkKeys(d, rule, &.{ "condition", "tag" });
                const cond = try reqString(d, rule, "condition", ParseError.MissingRequiredField);
                try checkCondition(d, cond);
                const tag = try reqString(d, rule, "tag", ParseError.MissingRequiredField);
                var key_buf: [32]u8 = undefined;
                try appendConfig(allocator, &config, std.fmt.bufPrint(&key_buf, "condition_{d}", .{i}) catch unreachable, cond);
                try appendConfig(allocator, &config, std.fmt.bufPrint(&key_buf, "tag_{d}", .{i}) catch unreachable, tag);
            }
        }
    }

    // A lookup that names no namespace reads the job's own, as an endpoint
    // does; resolved here so the running job and every replay of it read the
    // same one.
    if (mem.eql(u8, op_type, "kv_lookup")) {
        try appendConfig(allocator, &config, "namespace", try namespaceOr(d, item, default_namespace));
    }

    const type_d = try dupe(allocator, op_type);
    errdefer allocator.free(type_d);
    const name_d = try dupe(allocator, op_name);
    errdefer allocator.free(name_d);
    const config_s: ?[]const OperatorSpec.ConfigEntry = if (config.items.len == 0) blk: {
        config.deinit(allocator);
        break :blk null;
    } else config.toOwnedSlice(allocator) catch return ParseError.OutOfMemory;
    errdefer if (config_s) |c| {
        freeConfig(allocator, c);
        allocator.free(c);
    };

    operators.append(allocator, .{ .type_name = type_d, .name = name_d, .config = config_s }) catch return ParseError.OutOfMemory;
}

/// A filter or classify condition the operator can't evaluate, refused here
/// rather than at pipeline creation.
fn checkCondition(d: D, cond: []const u8) ParseError!void {
    if (ExprFilterOperator.check(cond)) |why| return d.fail(ParseError.InvalidFieldType, "bad condition \"{s}\": {s}", .{ cond, why });
}

/// The settings each operator type needs, and the values its enums take,
/// refused here so `flo validate processing` refuses what submit refuses,
/// with a place. Keys are checked against `operator_keys` separately.
fn checkOperatorSettings(d: D, item: JsonValue, op_type: []const u8) ParseError!void {
    const need = struct {
        fn key(dd: D, it: JsonValue, k: []const u8) ParseError!void {
            if (!it.object.contains(k)) return dd.fail(ParseError.MissingRequiredField, "missing required key \"{s}\"", .{k});
        }
        fn oneOf(dd: D, it: JsonValue, k: []const u8, comptime names: []const []const u8) ParseError!void {
            const v = try optString(dd, it, k) orelse return;
            inline for (names) |n| {
                if (mem.eql(u8, v, n)) return;
            }
            const list = comptime blk: {
                var l: []const u8 = "";
                for (names, 0..) |n, i| l = l ++ (if (i == 0) "" else "|") ++ n;
                break :blk l;
            };
            return dd.fail(ParseError.InvalidFieldType, "\"{s}\" must be one of " ++ list ++ ", not \"{s}\"", .{ k, v });
        }
    };
    if (mem.eql(u8, op_type, "filter")) {
        try need.key(d, item, "condition");
        if (try optString(d, item, "condition")) |cond| try checkCondition(d, cond);
    } else if (mem.eql(u8, op_type, "keyby")) {
        try need.key(d, item, "key_expression");
    } else if (mem.eql(u8, op_type, "flatmap")) {
        try need.key(d, item, "array_field");
    } else if (mem.eql(u8, op_type, "kv_lookup")) {
        try need.key(d, item, "lookup_key");
        try need.oneOf(d, item, "mode", &.{ "filter", "enrich" });
    } else if (mem.eql(u8, op_type, "classify")) {
        try need.key(d, item, "rules");
    } else if (mem.eql(u8, op_type, "aggregate")) {
        try need.key(d, item, "function");
        try need.oneOf(d, item, "function", &.{ "sum", "count", "avg", "min", "max" });
        const function = (try optString(d, item, "function")).?;
        if (!mem.eql(u8, function, "count")) try need.key(d, item, "field");
        const has_size = item.object.contains("window_size");
        const has_count = item.object.contains("window_count");
        if (item.object.contains("window")) {
            // A time window would need watermarks the engine doesn't have:
            // it would never emit.
            const window = (try optString(d, item, "window")) orelse "";
            inline for (.{ "tumbling", "sliding", "session" }) |w| {
                if (mem.eql(u8, window, w))
                    return d.fail(ParseError.NotYetSupported, "\"window\": " ++ w ++ " isn't supported yet; use window: count with window_count, or no window for a running aggregate", .{});
            }
            try need.oneOf(d, item, "window", &.{"count"});
            if (has_size and has_count)
                return d.fail(ParseError.InvalidFieldType, "a count window takes \"window_count\" or \"window_size\", not both", .{});
            const size_key = if (has_count) "window_count" else "window_size";
            if (try optPositive(u64, d, item, size_key, ParseError.InvalidFormat) == null)
                return d.fail(ParseError.MissingRequiredField, "missing required key \"window_count\"", .{});
        } else if (has_size or has_count) {
            return d.fail(ParseError.MissingRequiredField, "\"{s}\" needs \"window\": count", .{if (has_count) "window_count" else "window_size"});
        }
    }
}

// =============================================================================
// Sources
// =============================================================================

fn freeSource(allocator: Allocator, src: SourceSpec) void {
    allocator.free(src.name);
    allocator.free(src.stream);
    allocator.free(src.namespace);
    allocator.free(src.ts_measurement);
    allocator.free(src.ts_field);
    for (src.ts_tags) |t| allocator.free(t);
    allocator.free(src.ts_tags);
}

/// One source object: exactly one of `stream:` or `ts:`.
///
/// Stream source:
///   ```yaml
///   - name: events-source
///     stream:
///       name: input-events
///       namespace: production
///       partitions: all          # the only value, and the default
///       batch_size: 100
///       poll_interval_ms: 1000
///   ```
///
/// TS source:
///   ```yaml
///   - name: cpu-metrics
///     ts:
///       measurement: cpu
///       namespace: production
///       tags:
///         host: web-01
///       field: usage_idle
///       poll_interval_ms: 500
///       lateness_ms: 30000     # how far behind the newest point it reads
///   ```
fn parseOneSource(allocator: Allocator, d: D, item: JsonValue, index: usize, default_batch_size: u32, default_namespace: []const u8, sources: *std.ArrayList(SourceSpec)) ParseError!void {
    if (item != .object) return d.fail(ParseError.InvalidFieldType, "a source must be a map, not {s}", .{kindName(item)});
    try refuseNotYet(d, item, &not_yet_source_keys);
    try checkKeys(d, item, &.{ "name", "stream", "ts" });

    // Default the source name to a per-index unique value so multiple unnamed
    // sources (e.g. flow-style `- stream: { name: … }`) don't collide.
    var name_buf: [32]u8 = undefined;
    const base_name = try optString(d, item, "name") orelse
        (std.fmt.bufPrint(&name_buf, "default-source-{d}", .{index}) catch unreachable);

    const ts_obj = try optObject(d, item, "ts");
    const stream_obj = try optObject(d, item, "stream");
    if (ts_obj != null and stream_obj != null) return d.fail(ParseError.InvalidFieldType, "a source has \"stream\" or \"ts\", not both", .{});
    if (ts_obj) |o| {
        const mark = d.push("ts");
        defer d.pop(mark);
        return appendTsSource(allocator, d, base_name, o, default_batch_size, default_namespace, sources);
    }
    if (stream_obj) |o| {
        const mark = d.push("stream");
        defer d.pop(mark);
        return appendStreamSource(allocator, d, base_name, o, default_batch_size, default_namespace, sources);
    }
    return d.fail(ParseError.MissingSourceStream, "a source needs \"stream\" or \"ts\"", .{});
}

/// A map whose keys are user names and whose values are strings, as flat
/// key/value pairs.
fn parseStringPairs(allocator: Allocator, d: D, obj: JsonValue, key: []const u8) ParseError![]const []const u8 {
    const map = try optObject(d, obj, key) orelse return &.{};
    const mark = d.push(key);
    defer d.pop(mark);

    const pairs = allocator.alloc([]const u8, map.object.count() * 2) catch return ParseError.OutOfMemory;
    var filled: usize = 0;
    errdefer {
        for (pairs[0..filled]) |s| allocator.free(s);
        allocator.free(pairs);
    }
    var it = map.object.iterator();
    while (it.next()) |entry| {
        const v = entry.value_ptr.*;
        if (v != .string) return wrongKind(d, entry.key_ptr.*, "a string", v);
        pairs[filled] = try dupe(allocator, entry.key_ptr.*);
        filled += 1;
        pairs[filled] = try dupe(allocator, v.string);
        filled += 1;
    }
    return pairs;
}

/// A TS source's lateness window by default, and at most: a day.
pub const DEFAULT_LATENESS_MS: u32 = 30_000;
pub const MAX_LATENESS_MS: u32 = 24 * 60 * 60 * 1000;

fn appendTsSource(
    allocator: Allocator,
    d: D,
    source_name: []const u8,
    ts_obj: JsonValue,
    default_batch_size: u32,
    default_namespace: []const u8,
    sources: *std.ArrayList(SourceSpec),
) ParseError!void {
    try refuseNotYet(d, ts_obj, &not_yet_source_keys);
    try checkKeys(d, ts_obj, &.{ "measurement", "namespace", "field", "tags", "batch_size", "poll_interval_ms", "lateness_ms" });
    const measurement = try reqString(d, ts_obj, "measurement", ParseError.MissingSourceStream);
    const ns = try namespaceOr(d, ts_obj, default_namespace);
    const field = try optString(d, ts_obj, "field") orelse "";
    const bs = try optBatchSize(d, ts_obj) orelse default_batch_size;
    const poll_ms = try optPollInterval(d, ts_obj) orelse 1000;
    const lateness_ms: u32 = if (try optInt(d, ts_obj, "lateness_ms")) |v| blk: {
        if (v < 0 or v > MAX_LATENESS_MS) return d.fail(ParseError.InvalidFormat, "\"lateness_ms\" must be 0 to {d}, not {d}", .{ MAX_LATENESS_MS, v });
        break :blk @intCast(v);
    } else DEFAULT_LATENESS_MS;

    var src: SourceSpec = .{ .kind = .ts, .name = "", .stream = "", .namespace = "", .batch_size = bs, .ts_poll_interval_ms = poll_ms, .ts_lateness_ms = lateness_ms };
    errdefer freeSource(allocator, src);
    src.name = try dupe(allocator, source_name);
    src.namespace = try dupe(allocator, ns);
    src.ts_measurement = try dupe(allocator, measurement);
    src.ts_field = try dupe(allocator, field);
    src.ts_tags = try parseStringPairs(allocator, d, ts_obj, "tags");
    // The series the source reads is named by its tags as a TS write and
    // read name them: one string of `key=value` pairs joined by commas, split
    // again on `,` and each pair at its first `=`. A comma in a key or value,
    // or an `=` in a key, would split one tag into others; past the read's
    // limits the string is cut, or its hash is 0, which filters nothing and
    // reads every series of the measurement.
    for (src.ts_tags, 0..) |t, i| {
        const key = i % 2 == 0;
        if (mem.indexOfScalar(u8, t, ',') != null) return d.fail(ParseError.InvalidFormat, "a tag's {s} can't hold ',': \"{s}\"", .{ if (key) "name" else "value", t });
        if (key and mem.indexOfScalar(u8, t, '=') != null) return d.fail(ParseError.InvalidFormat, "a tag's name can't hold '=': \"{s}\"", .{t});
    }
    if (src.ts_tags.len / 2 > ts_mod.MAX_TAGS) return d.fail(ParseError.InvalidFormat, "\"tags\" takes at most {d} tags, not {d}", .{ ts_mod.MAX_TAGS, src.ts_tags.len / 2 });
    var canonical: usize = 0;
    for (src.ts_tags, 0..) |t, i| canonical += t.len + if (i % 2 == 0) @as(usize, @intFromBool(i > 0)) else 1;
    if (canonical > ts_mod.MAX_TAG_STRING) return d.fail(ParseError.InvalidFormat, "\"tags\" is at most {d} bytes written as key=value pairs joined by commas, not {d}", .{ ts_mod.MAX_TAG_STRING, canonical });
    try sources.append(allocator, src);
}

fn appendStreamSource(
    allocator: Allocator,
    d: D,
    source_name: []const u8,
    stream_obj: JsonValue,
    default_batch_size: u32,
    default_namespace: []const u8,
    sources: *std.ArrayList(SourceSpec),
) ParseError!void {
    try refuseNotYet(d, stream_obj, &not_yet_source_keys);
    try checkKeys(d, stream_obj, &.{ "name", "namespace", "partitions", "batch_size", "poll_interval_ms" });
    const stream_name = try reqString(d, stream_obj, "name", ParseError.MissingSourceStream);
    const ns = try namespaceOr(d, stream_obj, default_namespace);
    const bs = try optBatchSize(d, stream_obj) orelse default_batch_size;
    const poll_ms = try optPollInterval(d, stream_obj) orelse 1000;

    // A stream source reads every partition, so `all` is the one value.
    if (stream_obj.object.get("partitions")) |v| {
        if (v != .string or !mem.eql(u8, v.string, "all")) return d.fail(ParseError.InvalidPartitions, "\"partitions\" must be all: a stream source reads every partition; to process part of a stream, filter on a field or write that part to its own stream", .{});
    }

    var src: SourceSpec = .{ .name = "", .stream = "", .namespace = "", .batch_size = bs, .ts_poll_interval_ms = poll_ms };
    errdefer freeSource(allocator, src);
    src.name = try dupe(allocator, source_name);
    src.stream = try dupe(allocator, stream_name);
    src.namespace = try dupe(allocator, ns);
    try sources.append(allocator, src);
}

// =============================================================================
// Sinks
// =============================================================================

fn freeSink(allocator: Allocator, snk: SinkSpec) void {
    allocator.free(snk.name);
    allocator.free(snk.target);
    allocator.free(snk.namespace);
    allocator.free(snk.key_prefix);
    allocator.free(snk.separator);
    if (snk.match) |tags| {
        for (tags) |t| allocator.free(t);
        allocator.free(tags);
    }
    allocator.free(snk.ts_measurement);
    allocator.free(snk.ts_value_field);
    for (snk.ts_tag_keys) |k| allocator.free(k);
    allocator.free(snk.ts_tag_keys);
    for (snk.ts_field_keys) |k| allocator.free(k);
    allocator.free(snk.ts_field_keys);
}

/// One sink object: exactly one of `kv:`, `queue:`, `ts:` or `stream:`, and
/// optionally `match:` (a tag, or a list of tags all of which a record must
/// carry).
fn parseOneSink(allocator: Allocator, d: D, item: JsonValue, index: usize, default_namespace: []const u8, sinks: *std.ArrayList(SinkSpec)) ParseError!void {
    if (item != .object) return d.fail(ParseError.InvalidFieldType, "a sink must be a map, not {s}", .{kindName(item)});
    try checkKeys(d, item, &.{ "name", "match", "kv", "queue", "ts", "stream" });

    // Default the sink name to a per-index unique value so multiple unnamed
    // sinks don't trip the duplicate-name check.
    var name_buf: [32]u8 = undefined;
    const sink_name = try optString(d, item, "name") orelse
        (std.fmt.bufPrint(&name_buf, "default-sink-{d}", .{index}) catch unreachable);

    const kinds = [_][]const u8{ "kv", "queue", "ts", "stream" };
    var kind_key: ?[]const u8 = null;
    for (kinds) |k| {
        if (!item.object.contains(k)) continue;
        if (kind_key) |first| return d.fail(ParseError.InvalidFieldType, "a sink has one of kv, queue, ts or stream, not both \"{s}\" and \"{s}\"", .{ first, k });
        kind_key = k;
    }
    const kk = kind_key orelse return d.fail(ParseError.MissingSinkTarget, "a sink needs one of kv, queue, ts or stream", .{});
    const obj = (try optObject(d, item, kk)).?;

    var snk: SinkSpec = .{
        .name = "",
        .kind = .stream,
        .target = "",
        .namespace = "",
        .key_prefix = "",
        .separator = "",
        .ttl_ms = null,
        .priority = 0,
    };
    errdefer freeSink(allocator, snk);
    snk.name = try dupe(allocator, sink_name);
    snk.match = try parseMatch(allocator, d, item);
    snk.separator = try dupe(allocator, ":");

    const mark = d.push(kk);
    defer d.pop(mark);
    if (mem.eql(u8, kk, "kv")) {
        try checkKeys(d, obj, &.{ "namespace", "key_prefix", "separator", "ttl_ms" });
        snk.kind = .kv;
        snk.namespace = try dupe(allocator, try namespaceOr(d, obj, default_namespace));
        snk.key_prefix = try dupe(allocator, try optString(d, obj, "key_prefix") orelse "");
        if (try optString(d, obj, "separator")) |sep| {
            allocator.free(snk.separator);
            snk.separator = "";
            snk.separator = try dupe(allocator, sep);
        }
        // Every key a sink writes is prefix + separator + the record's key.
        const max_key = limits.MAX_QUALIFIED_KEY;
        if (snk.key_prefix.len > 0 and snk.key_prefix.len + snk.separator.len >= max_key) return d.fail(ParseError.InvalidFormat, "\"key_prefix\" and \"separator\" take {d} bytes, leaving no room for a key of at most {d}", .{ snk.key_prefix.len + snk.separator.len, max_key });
        if (try optPositive(u64, d, obj, "ttl_ms", ParseError.InvalidFormat)) |ttl| {
            // A TTL is applied in nanoseconds; one that can't be is refused here.
            if (ttl > std.math.maxInt(u64) / std.time.ns_per_ms) return d.fail(ParseError.InvalidFormat, "\"ttl_ms\" must be at most {d}, not {d}", .{ std.math.maxInt(u64) / std.time.ns_per_ms, ttl });
            snk.ttl_ms = ttl;
        }
    } else if (mem.eql(u8, kk, "queue")) {
        try checkKeys(d, obj, &.{ "name", "namespace", "priority" });
        snk.kind = .queue;
        snk.target = try dupe(allocator, try optString(d, obj, "name") orelse sink_name);
        snk.namespace = try dupe(allocator, try namespaceOr(d, obj, default_namespace));
        if (try optInt(d, obj, "priority")) |p| {
            snk.priority = std.math.cast(u8, p) orelse return d.fail(ParseError.InvalidFormat, "\"priority\" must be from 0 to 255, not {d}", .{p});
        }
    } else if (mem.eql(u8, kk, "ts")) {
        try checkKeys(d, obj, &.{ "measurement", "namespace", "value_field", "tags", "fields" });
        snk.kind = .ts;
        const measurement = try optString(d, obj, "measurement") orelse sink_name;
        snk.target = try dupe(allocator, measurement);
        snk.ts_measurement = try dupe(allocator, measurement);
        snk.namespace = try dupe(allocator, try namespaceOr(d, obj, default_namespace));
        const value_field = try optString(d, obj, "value_field");
        // No record field is named "", and no point is written under it.
        if (value_field) |v| if (v.len == 0) return d.fail(ParseError.InvalidFormat, "\"value_field\" can't be empty", .{});
        snk.ts_value_field = try dupe(allocator, value_field orelse "value");
        snk.ts_value_field_set = value_field != null;
        snk.ts_tag_keys = try parseStringPairs(allocator, d, obj, "tags");
        snk.ts_field_keys = try parseStringPairs(allocator, d, obj, "fields");
        // A point's tags are a TS read's: past its count no read finds them.
        if (snk.ts_tag_keys.len / 2 > ts_mod.MAX_TAGS) return d.fail(ParseError.InvalidFormat, "\"tags\" takes at most {d} tags, not {d}", .{ ts_mod.MAX_TAGS, snk.ts_tag_keys.len / 2 });
        // Each is a write of its own, and one record's writes go together:
        // with more, every record would be too large.
        if (snk.ts_field_keys.len / 2 > MAX_SENDS) return d.fail(ParseError.InvalidFormat, "\"fields\" takes at most {d} fields, not {d}", .{ MAX_SENDS, snk.ts_field_keys.len / 2 });
        // The record fields the sink reads, each named in `"name":` form
        // when a record is searched for it: one longer never matches.
        try fieldNameFits(d, "value_field", snk.ts_value_field);
        for (snk.ts_tag_keys, 0..) |v, i| if (i % 2 == 1) try fieldNameFits(d, "tags", v);
        // A point's tags are one `key=value,…` string, split again on `,`
        // and each pair at its first `=`: a tag named with either is two.
        for (snk.ts_tag_keys, 0..) |t, i| {
            if (t.len == 0) return d.fail(ParseError.InvalidFormat, "a tag's {s} can't be empty", .{if (i % 2 == 0) "name" else "record field"});
            if (i % 2 == 0) if (mem.indexOfAny(u8, t, ",=") != null) return d.fail(ParseError.InvalidFormat, "a tag's name can't hold ',' or '=': \"{s}\"", .{t});
        }
        // Names are stored trimmed: one of spaces only is no name, and two
        // that trim alike are one tag given twice, so every record would drop.
        var ti: usize = 0;
        while (ti < snk.ts_tag_keys.len) : (ti += 2) {
            const name = mem.trim(u8, snk.ts_tag_keys[ti], " \t");
            if (name.len == 0) return d.fail(ParseError.InvalidFormat, "a tag's name can't be only spaces", .{});
            var tj: usize = 0;
            while (tj < ti) : (tj += 2) if (mem.eql(u8, name, mem.trim(u8, snk.ts_tag_keys[tj], " \t")))
                return d.fail(ParseError.InvalidFormat, "tags \"{s}\" and \"{s}\" are one tag once trimmed: a point has each key once", .{ snk.ts_tag_keys[tj], snk.ts_tag_keys[ti] });
        }
        for (snk.ts_field_keys, 0..) |v, i| if (i % 2 == 1) {
            // No record field is named "": the sink would drop every record.
            if (v.len == 0) return d.fail(ParseError.InvalidFormat, "a field's record field can't be empty", .{});
            try fieldNameFits(d, "fields", v);
        };
    } else {
        try checkKeys(d, obj, &.{ "name", "namespace" });
        snk.kind = .stream;
        snk.target = try dupe(allocator, try reqString(d, obj, "name", ParseError.MissingSinkTarget));
        snk.namespace = try dupe(allocator, try namespaceOr(d, obj, default_namespace));
    }

    sinks.append(allocator, snk) catch return ParseError.OutOfMemory;
}

/// The longest record field a TS sink reads by name.
pub const MAX_SINK_FIELD_NAME: usize = 253;

fn fieldNameFits(d: D, key: []const u8, name: []const u8) ParseError!void {
    if (name.len > MAX_SINK_FIELD_NAME) return d.fail(ParseError.InvalidFormat, "\"{s}\" names a record field of at most {d} bytes, not {d}", .{ key, MAX_SINK_FIELD_NAME, name.len });
}

/// `match:` as a list of tags (a single tag is sugar for a one-tag list).
fn parseMatch(allocator: Allocator, d: D, item: JsonValue) ParseError!?[]const []const u8 {
    const v = item.object.get("match") orelse return null;
    const mark = d.push("match");
    defer d.pop(mark);
    switch (v) {
        .string => |s| {
            const list = allocator.alloc([]const u8, 1) catch return ParseError.OutOfMemory;
            errdefer allocator.free(list);
            list[0] = try dupe(allocator, s);
            return list;
        },
        .array => |arr| {
            if (arr.items.len == 0) return null;
            const list = allocator.alloc([]const u8, arr.items.len) catch return ParseError.OutOfMemory;
            var filled: usize = 0;
            errdefer {
                for (list[0..filled]) |t| allocator.free(t);
                allocator.free(list);
            }
            for (arr.items, 0..) |elem, i| {
                if (elem != .string) {
                    const im = d.pushIndex(i);
                    defer d.pop(im);
                    return d.fail(ParseError.InvalidFormat, "a tag must be a string, not {s}", .{kindName(elem)});
                }
                list[i] = try dupe(allocator, elem.string);
                filled += 1;
            }
            return list;
        },
        else => {
            d.pop(mark);
            return wrongKind(d, "match", "a tag or a list of tags", v);
        },
    }
}

// =============================================================================
// Tests
// =============================================================================

test "parser: a source's poll_interval_ms is at least MIN_POLL_INTERVAL_MS, at a stream source and a TS source" {
    const allocator = std.testing.allocator;
    var buf: [512]u8 = undefined;
    for ([_]struct { []const u8, ?u32 }{ .{ "", 1000 }, .{ "poll_interval_ms: 10", 10 }, .{ "poll_interval_ms: 9", null }, .{ "poll_interval_ms: 0", null }, .{ "poll_interval_ms: -1", null } }) |c| {
        for ([_][]const u8{
            "kind: Processing\nname: j\nsources:\n  - stream:\n      name: s\n      ",
            "kind: Processing\nname: j\nsources:\n  - ts:\n      measurement: m\n      field: f\n      ",
        }) |head| {
            const text = try std.mem.concat(allocator, u8, &.{ head, c[0], "\nsinks:\n  - stream:\n      name: o\n" });
            defer allocator.free(text);
            if (parseJobDefinition(allocator, text, null)) |d| {
                var def = d;
                defer def.deinit(allocator);
                try std.testing.expectEqual(c[1].?, def.sources.items[0].ts_poll_interval_ms);
            } else |err| {
                try std.testing.expect(c[1] == null);
                try std.testing.expectEqual(ParseError.InvalidFormat, err);
            }
        }
    }
    // Not a job's key: a job has no poll of its own.
    const top = try std.fmt.bufPrint(&buf, "kind: Processing\nname: j\npoll_interval_ms: 10\nsources:\n  - stream:\n      name: s\nsinks:\n  - stream:\n      name: o\n", .{});
    try std.testing.expectError(ParseError.UnknownKey, parseJobDefinition(allocator, top, null));
    try std.testing.expectEqual(@as(u32, 10), MIN_POLL_INTERVAL_MS);
}

test "parser: a job's batch_size, and each source's, is 1 to MAX_BATCH_SIZE" {
    const allocator = std.testing.allocator;
    var buf: [512]u8 = undefined;
    for ([_]struct { []const u8, bool }{ .{ "batch_size: 8192", true }, .{ "batch_size: 8193", false }, .{ "batch_size: 0", false } }) |c| {
        const top = try std.fmt.bufPrint(&buf, "kind: Processing\nname: j\n{s}\nsources:\n  - stream:\n      name: s\nsinks:\n  - stream:\n      name: o\n", .{c[0]});
        if (parseJobDefinition(allocator, top, null)) |d| {
            var def = d;
            def.deinit(allocator);
            try std.testing.expect(c[1]);
        } else |_| try std.testing.expect(!c[1]);
        const src = try std.fmt.bufPrint(&buf, "kind: Processing\nname: j\nsources:\n  - stream:\n      name: s\n      {s}\nsinks:\n  - stream:\n      name: o\n", .{c[0]});
        if (parseJobDefinition(allocator, src, null)) |d| {
            var def = d;
            def.deinit(allocator);
            try std.testing.expect(c[1]);
        } else |_| try std.testing.expect(!c[1]);
        const ts = try std.fmt.bufPrint(&buf, "kind: Processing\nname: j\nsources:\n  - ts:\n      measurement: m\n      field: f\n      {s}\nsinks:\n  - stream:\n      name: o\n", .{c[0]});
        if (parseJobDefinition(allocator, ts, null)) |d| {
            var def = d;
            def.deinit(allocator);
            try std.testing.expect(c[1]);
        } else |_| try std.testing.expect(!c[1]);
    }
    try std.testing.expectEqual(@as(u32, 8192), MAX_BATCH_SIZE);
}

test "parser: nested YAML full definition" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\name: my-pipeline
        \\sources:
        \\  - name: events-source
        \\    stream:
        \\      name: input-events
        \\      namespace: production
        \\      partitions: all
        \\sinks:
        \\  - name: output
        \\    stream:
        \\      name: output-events
        \\      namespace: analytics
        \\batch_size: 500
    ;

    var def = try parseJobDefinition(allocator, text, null);
    defer def.deinit(allocator);

    try std.testing.expectEqualStrings("my-pipeline", def.name);
    try std.testing.expectEqual(@as(u32, 500), def.batch_size);

    try std.testing.expectEqual(@as(usize, 1), def.sources.items.len);
    const src = def.primarySource().?;
    try std.testing.expectEqualStrings("input-events", src.stream);
    try std.testing.expectEqualStrings("production", src.namespace);
    try std.testing.expectEqual(@as(u32, 500), src.batch_size);

    try std.testing.expectEqual(@as(usize, 1), def.sinks.items.len);
    const snk = def.primarySink().?;
    try std.testing.expectEqualStrings("output-events", snk.target);
    try std.testing.expectEqualStrings("analytics", snk.namespace);
    try std.testing.expect(snk.kind == .stream);
}

test "parser: nested YAML minimal with defaults" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\sources:
        \\  - stream:
        \\      name: events
        \\sinks:
        \\  - stream:
        \\      name: results
    ;

    var def = try parseJobDefinition(allocator, text, null);
    defer def.deinit(allocator);

    try std.testing.expectEqualStrings("unnamed-job", def.name);
    try std.testing.expectEqual(@as(u32, 100), def.batch_size);

    const src = def.primarySource().?;
    try std.testing.expectEqualStrings("events", src.stream);
    try std.testing.expectEqualStrings("default", src.namespace);
    try std.testing.expectEqual(@as(u32, 100), src.batch_size);

    const snk = def.primarySink().?;
    try std.testing.expectEqualStrings("results", snk.target);
    try std.testing.expectEqualStrings("default", snk.namespace);
    try std.testing.expect(snk.kind == .stream);
}

test "parser: multi-source array" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\name: multi-src-job
        \\sources:
        \\  - name: clicks
        \\    stream:
        \\      name: click-events
        \\      namespace: prod
        \\      batch_size: 250
        \\  - name: impressions
        \\    stream:
        \\      name: impression-events
        \\sinks:
        \\  - stream:
        \\      name: results
    ;

    var def = try parseJobDefinition(allocator, text, null);
    defer def.deinit(allocator);

    try std.testing.expectEqual(@as(usize, 2), def.sources.items.len);

    try std.testing.expectEqualStrings("clicks", def.sources.items[0].name);
    try std.testing.expectEqualStrings("click-events", def.sources.items[0].stream);
    try std.testing.expectEqualStrings("prod", def.sources.items[0].namespace);
    try std.testing.expectEqual(@as(u32, 250), def.sources.items[0].batch_size);

    try std.testing.expectEqualStrings("impressions", def.sources.items[1].name);
    try std.testing.expectEqualStrings("impression-events", def.sources.items[1].stream);
    try std.testing.expectEqualStrings("default", def.sources.items[1].namespace);
    try std.testing.expectEqual(@as(u32, 100), def.sources.items[1].batch_size);
}

// =============================================================================
// Stream Source Object Form Tests
// =============================================================================

test "parser: stream source object form full" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\name: obj-stream-job
        \\sources:
        \\  - name: events-source
        \\    stream:
        \\      name: input-events
        \\      namespace: production
        \\      partitions: all
        \\      batch_size: 500
        \\sinks:
        \\  - stream:
        \\      name: out
    ;

    var def = try parseJobDefinition(allocator, text, null);
    defer def.deinit(allocator);

    try std.testing.expectEqual(@as(usize, 1), def.sources.items.len);
    const src = def.primarySource().?;
    try std.testing.expectEqualStrings("events-source", src.name);
    try std.testing.expectEqualStrings("input-events", src.stream);
    try std.testing.expectEqualStrings("production", src.namespace);
    try std.testing.expectEqual(@as(u32, 500), src.batch_size);
    try std.testing.expect(src.kind == .stream);
}

test "parser: stream source object form minimal" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\sources:
        \\  - stream:
        \\      name: events
        \\sinks:
        \\  - stream:
        \\      name: results
    ;

    var def = try parseJobDefinition(allocator, text, null);
    defer def.deinit(allocator);

    const src = def.primarySource().?;
    try std.testing.expectEqualStrings("events", src.stream);
    try std.testing.expectEqualStrings("default", src.namespace);
    try std.testing.expectEqual(@as(u32, 100), src.batch_size);
}

test "parser: stream source object form with partitions all" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\sources:
        \\  - name: full
        \\    stream:
        \\      name: txn-events
        \\      partitions: "all"
        \\sinks:
        \\  - stream:
        \\      name: out
    ;

    var def = try parseJobDefinition(allocator, text, null);
    defer def.deinit(allocator);

    try std.testing.expectEqual(@as(usize, 1), def.sources.items.len);
    try std.testing.expectEqualStrings("txn-events", def.sources.items[0].stream);
}

test "parser: stream object form missing name" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\sources:
        \\  - stream:
        \\      namespace: ns
        \\sinks:
        \\  - stream:
        \\      name: out
    ;
    try std.testing.expectError(error.MissingSourceStream, parseJobDefinition(allocator, text, null));
}

test "parser: multi-sink array (stream + kv + queue)" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\name: multi-sink-job
        \\sources:
        \\  - stream:
        \\      name: events
        \\sinks:
        \\  - name: output
        \\    stream:
        \\      name: results
        \\      namespace: analytics
        \\  - name: profiles
        \\    kv:
        \\      namespace: user-store
        \\      key_prefix: user
        \\      separator: ":"
        \\      ttl_ms: 86400000
        \\  - name: tasks
        \\    queue:
        \\      name: task-queue
        \\      namespace: work
        \\      priority: 5
    ;

    var def = try parseJobDefinition(allocator, text, null);
    defer def.deinit(allocator);

    try std.testing.expectEqual(@as(usize, 3), def.sinks.items.len);

    // Stream sink
    const s0 = def.sinks.items[0];
    try std.testing.expect(s0.kind == .stream);
    try std.testing.expectEqualStrings("output", s0.name);
    try std.testing.expectEqualStrings("results", s0.target);
    try std.testing.expectEqualStrings("analytics", s0.namespace);

    // KV sink
    const s1 = def.sinks.items[1];
    try std.testing.expect(s1.kind == .kv);
    try std.testing.expectEqualStrings("profiles", s1.name);
    try std.testing.expectEqualStrings("user-store", s1.namespace);
    try std.testing.expectEqualStrings("user", s1.key_prefix);
    try std.testing.expectEqualStrings(":", s1.separator);
    try std.testing.expectEqual(@as(?u64, 86400000), s1.ttl_ms);

    // Queue sink
    const s2 = def.sinks.items[2];
    try std.testing.expect(s2.kind == .queue);
    try std.testing.expectEqualStrings("tasks", s2.name);
    try std.testing.expectEqualStrings("task-queue", s2.target);
    try std.testing.expectEqualStrings("work", s2.namespace);
    try std.testing.expectEqual(@as(u8, 5), s2.priority);
}

test "parser: nested YAML with operator list" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\name: filtered-pipeline
        \\sources:
        \\  - stream:
        \\      name: raw-events
        \\sinks:
        \\  - stream:
        \\      name: clean-events
        \\operators:
        \\  - type: filter
        \\    name: positive
        \\    condition: not_empty
        \\  - type: map
        \\    name: transform
    ;

    var def = try parseJobDefinition(allocator, text, null);
    defer def.deinit(allocator);

    try std.testing.expectEqualStrings("filtered-pipeline", def.name);
    try std.testing.expectEqual(@as(usize, 2), def.operators.items.len);
    try std.testing.expectEqualStrings("filter", def.operators.items[0].type_name);
    try std.testing.expectEqualStrings("positive", def.operators.items[0].name);
    try std.testing.expectEqualStrings("map", def.operators.items[1].type_name);
    try std.testing.expectEqualStrings("transform", def.operators.items[1].name);
}

test "parser: missing source" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\sinks:
        \\  - stream:
        \\      name: output
    ;
    try std.testing.expectError(error.MissingSource, parseJobDefinition(allocator, text, null));
}

test "parser: missing sink" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\sources:
        \\  - stream:
        \\      name: input
    ;
    try std.testing.expectError(error.MissingSink, parseJobDefinition(allocator, text, null));
}

test "parser: source without stream field" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\sources:
        \\  - name: no-stream
        \\sinks:
        \\  - stream:
        \\      name: out
    ;
    try std.testing.expectError(error.MissingSourceStream, parseJobDefinition(allocator, text, null));
}

test "parser: sink without target" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\sources:
        \\  - stream:
        \\      name: in
        \\sinks:
        \\  - name: no-target
    ;
    try std.testing.expectError(error.MissingSinkTarget, parseJobDefinition(allocator, text, null));
}

test "parser: empty text" {
    const allocator = std.testing.allocator;
    try std.testing.expectError(error.MissingRequiredField, parseJobDefinition(allocator, "", null));
}

test "parser: comments and blank lines" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\# Pipeline configuration
        \\
        \\sources:
        \\  - stream:
        \\      name: events
        \\# Sink config
        \\sinks:
        \\  - stream:
        \\      name: results
        \\
    ;

    var def = try parseJobDefinition(allocator, text, null);
    defer def.deinit(allocator);

    try std.testing.expectEqualStrings("events", def.primarySource().?.stream);
    try std.testing.expectEqualStrings("results", def.primarySink().?.target);
}

test "parser: no operators field yields empty list" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\sources:
        \\  - stream:
        \\      name: events
        \\sinks:
        \\  - stream:
        \\      name: results
    ;

    var def = try parseJobDefinition(allocator, text, null);
    defer def.deinit(allocator);

    try std.testing.expectEqual(@as(usize, 0), def.operators.items.len);
}

test "parser: JSON input (native)" {
    const allocator = std.testing.allocator;

    const json =
        \\{
        \\  "kind": "Processing",
        \\  "name": "json-job",
        \\  "sources": [{ "stream": { "name": "in", "namespace": "prod" } }],
        \\  "sinks": [{ "stream": { "name": "out" } }],
        \\  "operators": [
        \\    { "type": "map", "name": "xform" }
        \\  ]
        \\}
    ;

    var def = try parseJobDefinition(allocator, json, null);
    defer def.deinit(allocator);

    try std.testing.expectEqualStrings("json-job", def.name);
    try std.testing.expectEqualStrings("in", def.primarySource().?.stream);
    try std.testing.expectEqualStrings("prod", def.primarySource().?.namespace);
    try std.testing.expectEqualStrings("out", def.primarySink().?.target);
    try std.testing.expectEqual(@as(usize, 1), def.operators.items.len);
    try std.testing.expectEqualStrings("map", def.operators.items[0].type_name);
    try std.testing.expectEqualStrings("xform", def.operators.items[0].name);
}

test "parser: JSON multi-source multi-sink" {
    const allocator = std.testing.allocator;

    const json =
        \\{
        \\  "kind": "Processing",
        \\  "name": "json-multi",
        \\  "sources": [
        \\    { "name": "s1", "stream": { "name": "stream-a" } },
        \\    { "name": "s2", "stream": { "name": "stream-b", "namespace": "ns2" } }
        \\  ],
        \\  "sinks": [
        \\    { "name": "out1", "stream": { "name": "out-stream" } },
        \\    { "name": "out2", "kv": { "namespace": "kv-ns", "key_prefix": "pfx" } }
        \\  ]
        \\}
    ;

    var def = try parseJobDefinition(allocator, json, null);
    defer def.deinit(allocator);

    try std.testing.expectEqual(@as(usize, 2), def.sources.items.len);
    try std.testing.expectEqualStrings("stream-a", def.sources.items[0].stream);
    try std.testing.expectEqualStrings("stream-b", def.sources.items[1].stream);
    try std.testing.expectEqualStrings("ns2", def.sources.items[1].namespace);

    try std.testing.expectEqual(@as(usize, 2), def.sinks.items.len);
    try std.testing.expect(def.sinks.items[0].kind == .stream);
    try std.testing.expectEqualStrings("out-stream", def.sinks.items[0].target);
    try std.testing.expect(def.sinks.items[1].kind == .kv);
    try std.testing.expectEqualStrings("kv-ns", def.sinks.items[1].namespace);
    try std.testing.expectEqualStrings("pfx", def.sinks.items[1].key_prefix);
}

test "parser: operator without explicit name uses type" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\sources:
        \\  - stream:
        \\      name: events
        \\sinks:
        \\  - stream:
        \\      name: results
        \\operators:
        \\  - type: passthrough
    ;

    var def = try parseJobDefinition(allocator, text, null);
    defer def.deinit(allocator);

    try std.testing.expectEqual(@as(usize, 1), def.operators.items.len);
    try std.testing.expectEqualStrings("passthrough", def.operators.items[0].type_name);
    try std.testing.expectEqualStrings("passthrough", def.operators.items[0].name);
}

test "parser: missing kind field" {
    const allocator = std.testing.allocator;

    const text =
        \\name: no-kind
        \\sources:
        \\  - stream:
        \\      name: in
        \\sinks:
        \\  - stream:
        \\      name: out
    ;
    try std.testing.expectError(error.MissingRequiredField, parseJobDefinition(allocator, text, null));
}

test "parser: invalid kind rejected" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Workflow
        \\name: wrong-kind
        \\sources:
        \\  - stream:
        \\      name: in
        \\sinks:
        \\  - stream:
        \\      name: out
    ;
    try std.testing.expectError(error.InvalidKind, parseJobDefinition(allocator, text, null));
}

test "parser: source batch_size overrides top-level" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\batch_size: 200
        \\sources:
        \\  - name: fast
        \\    stream:
        \\      name: fast-events
        \\      batch_size: 500
        \\  - name: slow
        \\    stream:
        \\      name: slow-events
        \\sinks:
        \\  - stream:
        \\      name: out
    ;

    var def = try parseJobDefinition(allocator, text, null);
    defer def.deinit(allocator);

    try std.testing.expectEqual(@as(u32, 500), def.sources.items[0].batch_size);
    try std.testing.expectEqual(@as(u32, 200), def.sources.items[1].batch_size);
}

test "parser: KV sink defaults" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\sources:
        \\  - stream:
        \\      name: events
        \\sinks:
        \\  - name: store
        \\    kv:
        \\      namespace: my-ns
    ;

    var def = try parseJobDefinition(allocator, text, null);
    defer def.deinit(allocator);

    const snk = def.primarySink().?;
    try std.testing.expect(snk.kind == .kv);
    try std.testing.expectEqualStrings("my-ns", snk.namespace);
    try std.testing.expectEqualStrings("", snk.key_prefix);
    try std.testing.expectEqualStrings(":", snk.separator);
    try std.testing.expect(snk.ttl_ms == null);
}

// =============================================================================
// Partitions
// =============================================================================

test "parser: a stream source's partitions must be all" {
    const allocator = std.testing.allocator;
    for ([_][]const u8{ "2", "-1", "\"0-3\"", "\"0-4294967295\"", "\"5-2\"", "\"0,5,10\"", "\"\"", "\"ALL\"", "[0, 1]" }) |value| {
        const text = try std.fmt.allocPrint(allocator,
            \\kind: Processing
            \\sources:
            \\  - name: clicks
            \\    stream:
            \\      name: click-events
            \\      partitions: {s}
            \\sinks:
            \\  - stream:
            \\      name: out
        , .{value});
        defer allocator.free(text);
        var diag: Diagnostic = .{};
        try std.testing.expectError(error.InvalidPartitions, parseJobDefinition(allocator, text, &diag));
        try std.testing.expect(mem.indexOf(u8, diag.message(), "\"partitions\" must be all") != null);
    }
}

// =============================================================================
// Tag-Based Routing Tests
// =============================================================================

test "parser: sink with match" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\sources:
        \\  - stream:
        \\      name: events
        \\sinks:
        \\  - name: main-output
        \\    stream:
        \\      name: results
        \\  - name: late-events
        \\    stream:
        \\      name: late-data
        \\    match:
        \\      - late
    ;

    var def = try parseJobDefinition(allocator, text, null);
    defer def.deinit(allocator);

    try std.testing.expectEqual(@as(usize, 2), def.sinks.items.len);
    try std.testing.expect(def.sinks.items[0].match == null);
    const tag_list = def.sinks.items[1].match.?;
    try std.testing.expectEqual(@as(usize, 1), tag_list.len);
    try std.testing.expectEqualStrings("late", tag_list[0]);
}

test "parser: KV sink with match" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\sources:
        \\  - stream:
        \\      name: events
        \\sinks:
        \\  - name: errors
        \\    kv:
        \\      namespace: error-store
        \\    match:
        \\      - error-records
    ;

    var def = try parseJobDefinition(allocator, text, null);
    defer def.deinit(allocator);

    const snk = def.primarySink().?;
    try std.testing.expect(snk.kind == .kv);
    const tag_list = snk.match.?;
    try std.testing.expectEqual(@as(usize, 1), tag_list.len);
    try std.testing.expectEqualStrings("error-records", tag_list[0]);
}

test "parser: queue sink with match" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\sources:
        \\  - stream:
        \\      name: events
        \\sinks:
        \\  - name: dlq
        \\    queue:
        \\      name: dead-letter
        \\    match:
        \\      - failures
    ;

    var def = try parseJobDefinition(allocator, text, null);
    defer def.deinit(allocator);

    const snk = def.primarySink().?;
    try std.testing.expect(snk.kind == .queue);
    const tag_list = snk.match.?;
    try std.testing.expectEqual(@as(usize, 1), tag_list.len);
    try std.testing.expectEqualStrings("failures", tag_list[0]);
    try std.testing.expectEqualStrings("dead-letter", snk.target);
}

test "parser: sink with multiple match tags (AND match)" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\sources:
        \\  - stream:
        \\      name: events
        \\sinks:
        \\  - name: urgent
        \\    stream:
        \\      name: urgent-stream
        \\    match:
        \\      - late
        \\      - high-value
    ;

    var def = try parseJobDefinition(allocator, text, null);
    defer def.deinit(allocator);

    const snk = def.primarySink().?;
    const tag_list = snk.match.?;
    try std.testing.expectEqual(@as(usize, 2), tag_list.len);
    try std.testing.expectEqualStrings("late", tag_list[0]);
    try std.testing.expectEqualStrings("high-value", tag_list[1]);
}

// =============================================================================
// KV Lookup Operator Tests
// =============================================================================

test "parser: kv_lookup operator with all config" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\sources:
        \\  - stream:
        \\      name: events
        \\sinks:
        \\  - stream:
        \\      name: results
        \\operators:
        \\  - type: kv_lookup
        \\    name: check-account
        \\    lookup_key: "account:${$.account_id}"
        \\    namespace: production
        \\    mode: filter
    ;

    var def = try parseJobDefinition(allocator, text, null);
    defer def.deinit(allocator);

    try std.testing.expectEqual(@as(usize, 1), def.operators.items.len);
    const op = def.operators.items[0];
    try std.testing.expectEqualStrings("kv_lookup", op.type_name);
    try std.testing.expectEqualStrings("check-account", op.name);

    // Verify config entries parsed correctly
    try std.testing.expect(op.config != null);
    try std.testing.expect(op.getConfig("lookup_key") != null);
    try std.testing.expectEqualStrings("account:${$.account_id}", op.getConfig("lookup_key").?);
    try std.testing.expectEqualStrings("production", op.getConfig("namespace").?);
    try std.testing.expectEqualStrings("filter", op.getConfig("mode").?);
}

test "parser: kv_lookup operator with enrich mode" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\sources:
        \\  - stream:
        \\      name: events
        \\sinks:
        \\  - stream:
        \\      name: enriched
        \\operators:
        \\  - type: kv_lookup
        \\    name: enrich-user
        \\    lookup_key: "user/${$.user_id}"
        \\    mode: enrich
        \\    enrich_field: user_data
    ;

    var def = try parseJobDefinition(allocator, text, null);
    defer def.deinit(allocator);

    const op = def.operators.items[0];
    try std.testing.expectEqualStrings("kv_lookup", op.type_name);
    try std.testing.expectEqualStrings("user/${$.user_id}", op.getConfig("lookup_key").?);
    try std.testing.expectEqualStrings("enrich", op.getConfig("mode").?);
    try std.testing.expectEqualStrings("user_data", op.getConfig("enrich_field").?);
}

test "parser: kv_lookup operator minimal config" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\sources:
        \\  - stream:
        \\      name: events
        \\sinks:
        \\  - stream:
        \\      name: results
        \\operators:
        \\  - type: kv_lookup
        \\    name: simple-lookup
        \\    lookup_key: "${$.id}"
    ;

    var def = try parseJobDefinitionWithNamespace(allocator, text, "acme", null);
    defer def.deinit(allocator);

    const op = def.operators.items[0];
    try std.testing.expectEqualStrings("kv_lookup", op.type_name);
    try std.testing.expectEqualStrings("${$.id}", op.getConfig("lookup_key").?);
    // No namespace named: the lookup reads the job's own, as endpoints do.
    try std.testing.expectEqualStrings("acme", op.getConfig("namespace").?);
    try std.testing.expect(op.getConfig("mode") == null);
}

// =============================================================================
// Namespace inheritance tests
// =============================================================================

test "parser: top-level namespace inherited by sources and sinks" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\namespace: production
        \\sources:
        \\  - stream:
        \\      name: events
        \\sinks:
        \\  - stream:
        \\      name: results
    ;

    var def = try parseJobDefinition(allocator, text, null);
    defer def.deinit(allocator);

    try std.testing.expectEqualStrings("production", def.namespace);
    try std.testing.expectEqualStrings("production", def.primarySource().?.namespace);
    try std.testing.expectEqualStrings("production", def.primarySink().?.namespace);
}

test "parser: source/sink namespace overrides top-level" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\namespace: production
        \\sources:
        \\  - stream:
        \\      name: events
        \\      namespace: staging
        \\sinks:
        \\  - name: out
        \\    kv:
        \\      namespace: analytics
    ;

    var def = try parseJobDefinition(allocator, text, null);
    defer def.deinit(allocator);

    try std.testing.expectEqualStrings("production", def.namespace);
    try std.testing.expectEqualStrings("staging", def.primarySource().?.namespace);
    try std.testing.expectEqualStrings("analytics", def.primarySink().?.namespace);
}

test "parser: fallback namespace from command" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\sources:
        \\  - stream:
        \\      name: events
        \\sinks:
        \\  - stream:
        \\      name: results
    ;

    // No top-level namespace in YAML, but command provides "my-team"
    var def = try parseJobDefinitionWithNamespace(allocator, text, "my-team", null);
    defer def.deinit(allocator);

    try std.testing.expectEqualStrings("my-team", def.namespace);
    try std.testing.expectEqualStrings("my-team", def.primarySource().?.namespace);
    try std.testing.expectEqualStrings("my-team", def.primarySink().?.namespace);
}

test "parser: YAML namespace takes priority over fallback" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\namespace: from-yaml
        \\sources:
        \\  - stream:
        \\      name: events
        \\sinks:
        \\  - stream:
        \\      name: results
    ;

    // YAML has namespace "from-yaml", command provides "from-command"
    var def = try parseJobDefinitionWithNamespace(allocator, text, "from-command", null);
    defer def.deinit(allocator);

    try std.testing.expectEqualStrings("from-yaml", def.namespace);
    try std.testing.expectEqualStrings("from-yaml", def.primarySource().?.namespace);
    try std.testing.expectEqualStrings("from-yaml", def.primarySink().?.namespace);
}

test "parser: namespace inheritance with TS source and TS sink" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\namespace: monitoring
        \\sources:
        \\  - name: cpu
        \\    ts:
        \\      measurement: cpu_usage
        \\sinks:
        \\  - name: metrics-out
        \\    ts:
        \\      measurement: processed_cpu
    ;

    var def = try parseJobDefinition(allocator, text, null);
    defer def.deinit(allocator);

    try std.testing.expectEqualStrings("monitoring", def.namespace);
    try std.testing.expectEqualStrings("monitoring", def.primarySource().?.namespace);
    try std.testing.expectEqualStrings("monitoring", def.primarySink().?.namespace);
}

test "parser: namespace inheritance with queue sink" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\namespace: team-x
        \\sources:
        \\  - stream:
        \\      name: events
        \\sinks:
        \\  - name: dlq
        \\    queue:
        \\      name: dead-letter
    ;

    var def = try parseJobDefinition(allocator, text, null);
    defer def.deinit(allocator);

    try std.testing.expectEqualStrings("team-x", def.namespace);
    try std.testing.expectEqualStrings("team-x", def.primarySink().?.namespace);
}

test "parser: no namespace anywhere defaults to 'default'" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\sources:
        \\  - stream:
        \\      name: events
        \\sinks:
        \\  - stream:
        \\      name: results
    ;

    var def = try parseJobDefinition(allocator, text, null);
    defer def.deinit(allocator);

    try std.testing.expectEqualStrings("default", def.namespace);
    try std.testing.expectEqualStrings("default", def.primarySource().?.namespace);
    try std.testing.expectEqualStrings("default", def.primarySink().?.namespace);
}

test "parser: classify operator with rules array" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\sources:
        \\  - stream:
        \\      name: events
        \\sinks:
        \\  - stream:
        \\      name: errors
        \\    match:
        \\      - errors
        \\  - stream:
        \\      name: all-events
        \\operators:
        \\  - type: classify
        \\    name: route-errors
        \\    rules:
        \\      - condition: value_contains:error
        \\        tag: errors
        \\      - condition: value_contains:warn
        \\        tag: warnings
    ;

    var def = try parseJobDefinition(allocator, text, null);
    defer def.deinit(allocator);

    try std.testing.expectEqual(@as(usize, 1), def.operators.items.len);
    const op = def.operators.items[0];
    try std.testing.expectEqualStrings("classify", op.type_name);
    try std.testing.expectEqualStrings("route-errors", op.name);

    // rules: array should be expanded to indexed config pairs
    try std.testing.expect(op.config != null);
    const cfg = op.config.?;
    try std.testing.expectEqual(@as(usize, 4), cfg.len);
    try std.testing.expectEqualStrings("condition_0", cfg[0].key);
    try std.testing.expectEqualStrings("value_contains:error", cfg[0].value);
    try std.testing.expectEqualStrings("tag_0", cfg[1].key);
    try std.testing.expectEqualStrings("errors", cfg[1].value);
    try std.testing.expectEqualStrings("condition_1", cfg[2].key);
    try std.testing.expectEqualStrings("value_contains:warn", cfg[2].value);
    try std.testing.expectEqualStrings("tag_1", cfg[3].key);
    try std.testing.expectEqualStrings("warnings", cfg[3].value);

    // sinks: first sink should have match, second should be firehose
    try std.testing.expectEqual(@as(usize, 2), def.sinks.items.len);
    try std.testing.expect(def.sinks.items[0].match != null);
    try std.testing.expectEqual(@as(usize, 1), def.sinks.items[0].match.?.len);
    try std.testing.expectEqualStrings("errors", def.sinks.items[0].match.?[0]);
    try std.testing.expect(def.sinks.items[1].match == null);
}

test "parser: classify operator with rules array and inline config" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\sources:
        \\  - stream:
        \\      name: events
        \\sinks:
        \\  - stream:
        \\      name: out
        \\operators:
        \\  - type: classify
        \\    name: tagger
        \\    default_tag: other
        \\    rules:
        \\      - condition: value_contains:critical
        \\        tag: critical
    ;

    var def = try parseJobDefinition(allocator, text, null);
    defer def.deinit(allocator);

    const op = def.operators.items[0];
    try std.testing.expect(op.config != null);
    const cfg = op.config.?;
    // 1 inline config entry (default_tag) + 2 from rules (condition_0, tag_0)
    try std.testing.expectEqual(@as(usize, 3), cfg.len);
    try std.testing.expectEqualStrings("default_tag", cfg[0].key);
    try std.testing.expectEqualStrings("other", cfg[0].value);
    try std.testing.expectEqualStrings("condition_0", cfg[1].key);
    try std.testing.expectEqualStrings("value_contains:critical", cfg[1].value);
    try std.testing.expectEqualStrings("tag_0", cfg[2].key);
    try std.testing.expectEqualStrings("critical", cfg[2].value);
}

test "parser: classify operator with json conditions" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\sources:
        \\  - stream:
        \\      name: events
        \\sinks:
        \\  - stream:
        \\      name: payments
        \\    match:
        \\      - payments
        \\  - stream:
        \\      name: transfers
        \\    match:
        \\      - transfers
        \\  - stream:
        \\      name: high-value
        \\    match:
        \\      - high-value
        \\  - stream:
        \\      name: all-events
        \\operators:
        \\  - type: classify
        \\    name: route-json
        \\    rules:
        \\      - condition: "json:type^=payment"
        \\        tag: payments
        \\      - condition: "json:type*=transfer"
        \\        tag: transfers
        \\      - condition: "json:amount>10000"
        \\        tag: high-value
    ;

    var def = try parseJobDefinition(allocator, text, null);
    defer def.deinit(allocator);

    const op = def.operators.items[0];
    try std.testing.expectEqualStrings("classify", op.type_name);
    try std.testing.expectEqualStrings("route-json", op.name);

    const cfg = op.config.?;
    try std.testing.expectEqual(@as(usize, 6), cfg.len);
    try std.testing.expectEqualStrings("condition_0", cfg[0].key);
    try std.testing.expectEqualStrings("json:type^=payment", cfg[0].value);
    try std.testing.expectEqualStrings("tag_0", cfg[1].key);
    try std.testing.expectEqualStrings("payments", cfg[1].value);
    try std.testing.expectEqualStrings("condition_1", cfg[2].key);
    try std.testing.expectEqualStrings("json:type*=transfer", cfg[2].value);
    try std.testing.expectEqualStrings("tag_1", cfg[3].key);
    try std.testing.expectEqualStrings("transfers", cfg[3].value);
    try std.testing.expectEqualStrings("condition_2", cfg[4].key);
    try std.testing.expectEqualStrings("json:amount>10000", cfg[4].value);
    try std.testing.expectEqualStrings("tag_2", cfg[5].key);
    try std.testing.expectEqualStrings("high-value", cfg[5].value);

    // 4 sinks: 3 tagged + 1 firehose
    try std.testing.expectEqual(@as(usize, 4), def.sinks.items.len);
    try std.testing.expect(def.sinks.items[0].match != null);
    try std.testing.expectEqualStrings("payments", def.sinks.items[0].match.?[0]);
    try std.testing.expect(def.sinks.items[1].match != null);
    try std.testing.expectEqualStrings("transfers", def.sinks.items[1].match.?[0]);
    try std.testing.expect(def.sinks.items[2].match != null);
    try std.testing.expectEqualStrings("high-value", def.sinks.items[2].match.?[0]);
    try std.testing.expect(def.sinks.items[3].match == null); // firehose
}

test "parser: classify operator with default tag" {
    const allocator = std.testing.allocator;

    const text =
        \\kind: Processing
        \\sources:
        \\  - stream:
        \\      name: events
        \\sinks:
        \\  - stream:
        \\      name: errors
        \\    match:
        \\      - errors
        \\  - stream:
        \\      name: other
        \\    match:
        \\      - other
        \\operators:
        \\  - type: classify
        \\    name: route-default
        \\    default_tag: other
        \\    rules:
        \\      - condition: "value_contains:error"
        \\        tag: errors
    ;

    var def = try parseJobDefinition(allocator, text, null);
    defer def.deinit(allocator);

    const op = def.operators.items[0];
    try std.testing.expectEqualStrings("classify", op.type_name);
    try std.testing.expectEqualStrings("route-default", op.name);

    const cfg = op.config.?;
    // Should have: default_tag=other, condition_0, tag_0
    var has_default = false;
    for (cfg) |entry| {
        if (std.mem.eql(u8, entry.key, "default_tag")) {
            try std.testing.expectEqualStrings("other", entry.value);
            has_default = true;
        }
    }
    try std.testing.expect(has_default);
}

/// Jobs that name a namespace everywhere one can, for tests: how many each
/// names, ns0 on, in the list's order. A map's `namespace` is a field it
/// makes: not on the list, nor held to a name's grammar.
pub const NAMING_JOBS = [_]struct { usize, []const u8 }{
    .{
        7,
        \\{"kind":"Processing","name":"j","namespace":"ns0","sources":[
        \\ {"name":"a","stream":{"name":"in","namespace":"ns1"}},{"name":"b","ts":{"measurement":"m","field":"f","namespace":"ns2"}}],
        \\ "sinks":[{"name":"c","queue":{"name":"q","namespace":"ns3"}},{"name":"d","ts":{"measurement":"m","namespace":"ns4"}},{"name":"e","stream":{"name":"out","namespace":"ns5"}}],
        \\ "operators":[{"type":"map","name":"f","namespace":"$.tenant"},{"type":"kv_lookup","name":"g","lookup_key":"k","namespace":"ns6"}]}
    },
    // A KV sink takes no time-series source.
    .{
        3,
        \\{"kind":"Processing","name":"j","namespace":"ns0","sources":[{"name":"a","stream":{"name":"in","namespace":"ns1"}}],"sinks":[{"name":"b","kv":{"namespace":"ns2"}}]}
    },
};

test "parser: every place a job names a namespace is on its list, and an empty one is the job's own" {
    const allocator = std.testing.allocator;
    const PLACES = 8;
    for (NAMING_JOBS) |j| {
        const n, const text = j;
        // As written, then with each empty in turn, the job's own first.
        for (0..n + 1) |e| {
            const empty: ?usize = if (e == 0) null else e - 1;
            var nb: [8]u8 = undefined;
            const given = if (empty) |i| try mem.replaceOwned(u8, allocator, text, try std.fmt.bufPrint(&nb, "ns{d}", .{i}), "") else try allocator.dupe(u8, text);
            defer allocator.free(given);
            var def = try parseJobDefinitionWithNamespace(allocator, given, "acme", null);
            defer def.deinit(allocator);
            var it = def.namespaces();
            for (0..n) |i| {
                const own = if (empty == 0) "acme" else "ns0";
                const want = if (i == 0 or i == empty) own else try std.fmt.bufPrint(&nb, "ns{d}", .{i});
                try std.testing.expectEqualStrings(want, it.next().?);
            }
            try std.testing.expect(it.next() == null);
            try std.testing.expect(def.namespaceRefusal() == null);
        }
    }
    // A key this parser learns to read a namespace from belongs in
    // `NAMING_JOBS` and on the list. Counted: allowed keys and reads, by `optString`
    // in `namespaceOr` alone.
    const all = @embedFile("parser.zig");
    const src = all[0..mem.indexOf(u8, all, "\ntest \"").?];
    try std.testing.expectEqual(1, mem.count(u8, src, "optString(d, obj, \"namespace\")"));
    try std.testing.expectEqual(PLACES, mem.count(u8, src, "try namespaceOr(d, "));
    try std.testing.expectEqual(NAMESPACE_LITERALS, mem.count(u8, src, "\"namespace\""));
}

/// `"namespace"` in the parser: allowed once in each of the eight places,
/// read in `namespaceOr`, and a lookup's kept out of its other settings and
/// put back.
const NAMESPACE_LITERALS = 8 + 1 + 2;

test "parser: a TS name holding a control character is refused at submit, each name on its own" {
    const allocator = std.testing.allocator;
    for ([_][]const u8{
        \\{"kind":"Processing","name":"j","sources":[{"ts":{"measurement":"c\npu","field":"f"}}],"sinks":[{"stream":{"name":"out"}}]}
        ,
        \\{"kind":"Processing","name":"j","sources":[{"ts":{"measurement":"cpu","field":"f\u001bx"}}],"sinks":[{"stream":{"name":"out"}}]}
        ,
        \\{"kind":"Processing","name":"j","sources":[{"stream":{"name":"in"}}],"sinks":[{"ts":{"measurement":"m\tx"}}]}
        ,
        \\{"kind":"Processing","name":"j","sources":[{"stream":{"name":"in"}}],"sinks":[{"ts":{"measurement":"m","value_field":"v\u007f"}}]}
        ,
        \\{"kind":"Processing","name":"j","sources":[{"stream":{"name":"in"}}],"sinks":[{"ts":{"measurement":"m","fields":{"lo\nad":"l"}}}]}
        ,
        \\{"kind":"Processing","name":"j","sources":[{"stream":{"name":"in"}}],"sinks":[{"ts":{"measurement":"m","tags":{"h\u0000":"h"}}}]}
    }) |json_def| {
        var def = try parseJobDefinitionWithNamespace(allocator, json_def, "acme", null);
        defer def.deinit(allocator);
        try std.testing.expectEqualStrings(comptime @import("../protocol/names.zig").controlRefusal("a measurement, field or tag key name"), def.namespaceRefusal().?);
    }
    for ([_][]const u8{
        \\{"kind":"Processing","name":"j","sources":[{"ts":{"measurement":"cpu","field":"f"}}],"sinks":[{"stream":{"name":"out"}}]}
        ,
        \\{"kind":"Processing","name":"j","sources":[{"stream":{"name":"in"}}],"sinks":[{"ts":{"measurement":"m","value_field":"v","tags":{"h":"h"}}},{"ts":{"measurement":"n","fields":{"load":"l"}}}]}
    }) |json_def| {
        var ok = try parseJobDefinitionWithNamespace(allocator, json_def, "acme", null);
        defer ok.deinit(allocator);
        try std.testing.expect(ok.namespaceRefusal() == null);
    }
}

test "parser: a stream or queue name holding a control character, or too long, is refused at submit" {
    const allocator = std.testing.allocator;
    for ([_][]const u8{
        \\{"kind":"Processing","name":"j","sources":[{"stream":{"name":"in\u0000x"}}],"sinks":[{"stream":{"name":"out"}}]}
        ,
        \\{"kind":"Processing","name":"j","sources":[{"stream":{"name":"in"}}],"sinks":[{"queue":{"name":"q\u0000x"}}]}
        ,
        \\{"kind":"Processing","name":"j","sources":[{"stream":{"name":"in\nx"}}],"sinks":[{"stream":{"name":"out"}}]}
        ,
        \\{"kind":"Processing","name":"j","sources":[{"stream":{"name":"in"}}],"sinks":[{"stream":{"name":"o\u007fut"}}]}
    }) |json_def| {
        var def = try parseJobDefinitionWithNamespace(allocator, json_def, "acme", null);
        defer def.deinit(allocator);
        try std.testing.expectEqualStrings(comptime @import("../protocol/names.zig").controlRefusal("a stream or queue name"), def.namespaceRefusal().?);
    }
    // The limit is the name's own, as for a stream or queue outside a job:
    // the namespace's name doesn't count against it.
    const max = limits.MAX_QUALIFIED_KEY;
    inline for (.{ max, max + 1 }) |len| {
        const name = stdx.repeat("s", len);
        const json_def = "{\"kind\":\"Processing\",\"name\":\"j\",\"sources\":[{\"stream\":{\"name\":\"in\"}}],\"sinks\":[{\"queue\":{\"name\":\"" ++ name ++ "\"}}]}";
        var def = try parseJobDefinitionWithNamespace(allocator, json_def, "acme", null);
        defer def.deinit(allocator);
        if (len == max) {
            try std.testing.expect(def.namespaceRefusal() == null);
        } else {
            try std.testing.expectEqualStrings("stream or queue name too long", def.namespaceRefusal().?);
        }
    }
}

test "parser: a job reading or writing a stream the server keeps is refused at submit; a queue or a look-alike isn't" {
    const allocator = std.testing.allocator;
    const reserved = @import("../stream/names.zig").RESERVED_WHY;
    for ([_][]const u8{
        \\{"kind":"Processing","name":"j","sources":[{"stream":{"name":"_flo:history"}}],"sinks":[{"stream":{"name":"out"}}]}
        ,
        \\{"kind":"Processing","name":"j","sources":[{"stream":{"name":"in"}}],"sinks":[{"stream":{"name":"_flo:history"}}]}
    }) |json_def| {
        var def = try parseJobDefinitionWithNamespace(allocator, json_def, "acme", null);
        defer def.deinit(allocator);
        try std.testing.expectEqualStrings(reserved, def.namespaceRefusal().?);
    }
    for ([_][]const u8{
        \\{"kind":"Processing","name":"j","sources":[{"stream":{"name":"in"}}],"sinks":[{"queue":{"name":"_flo:q"}}]}
        ,
        \\{"kind":"Processing","name":"j","sources":[{"stream":{"name":"_flo"}}],"sinks":[{"stream":{"name":"x_flo:y"}}]}
    }) |json_def| {
        var def = try parseJobDefinitionWithNamespace(allocator, json_def, "acme", null);
        defer def.deinit(allocator);
        try std.testing.expect(def.namespaceRefusal() == null);
    }
}

/// The diagnostic a job definition is refused with.
fn expectRefused(content: []const u8, expected: ParseError, message: []const u8) !void {
    var diag: Diagnostic = .{};
    try std.testing.expectError(expected, parseJobDefinition(std.testing.allocator, content, &diag));
    try std.testing.expectEqualStrings(message, diag.message());
}

fn job(comptime extra: []const u8, comptime source: []const u8, comptime sink: []const u8) []const u8 {
    return
    \\{ "kind": "Processing", "name": "j",
    ++ extra ++
        \\  "sources": [ { "stream": { "name": "in"
    ++ source ++
        \\ } } ],
        \\  "sinks": [ { "stream": { "name": "out" }
    ++ sink ++
        \\ } ] }
    ;
}

test "parser: an unknown key is refused by name and place" {
    try expectRefused(job("\"paralelism\": 2,", "", ""), ParseError.UnknownKey, "unknown key \"paralelism\" at the top level");
    try expectRefused(job("", ", \"batchSize\": 5", ""), ParseError.UnknownKey, "unknown key \"batchSize\" at sources[0].stream");
    try expectRefused(job("", "", ", \"matches\": \"x\""), ParseError.UnknownKey, "unknown key \"matches\" at sinks[0]");
    // Neither did anything: one job runs on one shard, and its source
    // cursor moves with each batch of its sink writes.
    try expectRefused(job("\"parallelism\": 2,", "", ""), ParseError.UnknownKey, "unknown key \"parallelism\" at the top level");
    try expectRefused(job("\"checkpointing\": { \"interval_ms\": 5 },", "", ""), ParseError.UnknownKey, "unknown key \"checkpointing\" at the top level");
    try expectRefused(
        \\{ "kind": "Processing", "sources": [ { "stream": { "name": "in" } } ],
        \\  "sinks": [ { "kv": { "write_mode": "versioned" } } ] }
    , ParseError.UnknownKey, "unknown key \"write_mode\" at sinks[0].kv");
    try expectRefused(job("\"operators\": [ { \"type\": \"filter\", \"condition\": \"key_not_empty\", \"conditon\": \"x\" } ],", "", ""), ParseError.UnknownKey, "unknown key \"conditon\" for a filter operator at operators[0]");
    try expectRefused(job("\"operators\": [ { \"type\": \"map\", \"module\": \"x.wasm\", \"a\": \"$.b\" }, { \"type\": \"passthrough\", \"module\": \"m\" } ],", "", ""), ParseError.UnknownKey, "unknown key \"module\" for a passthrough operator at operators[1]");
    try expectRefused(job("\"operators\": [ { \"type\": \"classify\", \"rules\": [ { \"condition\": \"key_not_empty\", \"tag\": \"t\", \"tags\": \"u\" } ] } ],", "", ""), ParseError.UnknownKey, "unknown key \"tags\" at operators[0].rules[0]");
}

test "parser: an unknown operator type is refused at parse" {
    try expectRefused(job("\"operators\": [ { \"type\": \"fliter\", \"condition\": \"key_not_empty\" } ],", "", ""), ParseError.UnknownOperatorType, "unknown operator type \"fliter\" (filter|passthrough|keyby|aggregate|map|flatmap|kv_lookup|classify) at operators[0]");
}

test "parser: a value of the wrong kind or out of range is refused, not ignored" {
    try expectRefused(job("", ", \"batch_size\": 0", ""), ParseError.InvalidFormat, "\"batch_size\" must be 1 to 8192, not 0 at sources[0].stream");
    try expectRefused(job("", ", \"poll_interval_ms\": \"fast\"", ""), ParseError.InvalidFieldType, "\"poll_interval_ms\" must be an integer, not a string at sources[0].stream");
    inline for (.{ .{ "5", "an integer" }, .{ "true", "a boolean" }, .{ "null", "null" } }) |c|
        try expectRefused(job("\"operators\": [ { \"type\": \"kv_lookup\", \"lookup_key\": \"k\", \"namespace\": " ++ c[0] ++ " } ],", "", ""), ParseError.InvalidFieldType, "\"namespace\" must be a string, not " ++ c[1] ++ " at operators[0]");
    try expectRefused(job("\"operators\": [ \"filter\" ],", "", ""), ParseError.InvalidFieldType, "an operator must be a map, not a string at operators[0]");
    try expectRefused(job("\"operators\": [ { \"type\": \"map\", \"out\": { \"nested\": 1 } } ],", "", ""), ParseError.InvalidFieldType, "\"out\" must be a string, number or boolean, not a map at operators[0]");
    try expectRefused(job("\"operators\": [ { \"type\": \"classify\", \"rules\": [ { \"condition\": \"key_not_empty\" } ] } ],", "", ""), ParseError.MissingRequiredField, "missing required key \"tag\" at operators[0].rules[0]");
    try expectRefused(
        \\{ "kind": "Processing", "sources": [ { "stream": { "name": "in" } } ],
        \\  "sinks": [ { "queue": { "name": "q", "priority": 300 } } ] }
    , ParseError.InvalidFormat, "\"priority\" must be from 0 to 255, not 300 at sinks[0].queue");
    try expectRefused(
        \\{ "kind": "Processing", "sources": [ { "stream": { "name": "in" } } ],
        \\  "sinks": [ { "queue": { "name": "q", "delay_ms": 1000 } } ] }
    , ParseError.UnknownKey, "unknown key \"delay_ms\" at sinks[0].queue");
    try expectRefused(
        \\{ "kind": "Processing", "sources": [ { "ts": { "measurement": "m", "tags": { "host": 1 } } } ],
        \\  "sinks": [ { "stream": { "name": "out" } } ] }
    , ParseError.InvalidFieldType, "\"host\" must be a string, not an integer at sources[0].ts.tags");
    try expectRefused(
        \\{ "kind": "Processing", "sources": [ { "stream": { "name": "in" }, "ts": { "measurement": "m" } } ],
        \\  "sinks": [ { "stream": { "name": "out" } } ] }
    , ParseError.InvalidFieldType, "a source has \"stream\" or \"ts\", not both at sources[0]");
    try expectRefused(
        \\{ "kind": "Processing", "sources": [ { "stream": { "name": "in" } } ],
        \\  "sinks": [ { "stream": { "name": "out" }, "kv": {} } ] }
    , ParseError.InvalidFieldType, "a sink has one of kv, queue, ts or stream, not both \"kv\" and \"stream\" at sinks[0]");
}

test "parser: a duplicated key is refused by name" {
    try expectRefused(
        \\kind: Processing
        \\sources:
        \\  - stream:
        \\      name: in
        \\      name: other
        \\sinks:
        \\  - stream:
        \\      name: out
    , ParseError.DuplicateKey, "key \"name\" appears twice at sources[0].stream");
}

test "parser: an operator missing what it needs, or with an unknown mode, is refused at parse" {
    try expectRefused(job("\"operators\": [ { \"type\": \"filter\" } ],", "", ""), ParseError.MissingRequiredField, "missing required key \"condition\" at operators[0]");
    try expectRefused(job("\"operators\": [ { \"type\": \"aggregate\", \"function\": \"median\", \"field\": \"$.a\" } ],", "", ""), ParseError.InvalidFieldType, "\"function\" must be one of sum|count|avg|min|max, not \"median\" at operators[0]");
    try expectRefused(job("\"operators\": [ { \"type\": \"aggregate\", \"function\": \"sum\" } ],", "", ""), ParseError.MissingRequiredField, "missing required key \"field\" at operators[0]");
    try expectRefused(job("\"operators\": [ { \"type\": \"aggregate\", \"function\": \"count\", \"window\": \"hopping\", \"window_size\": 5 } ],", "", ""), ParseError.InvalidFieldType, "\"window\" must be one of count, not \"hopping\" at operators[0]");
    try expectRefused(job("\"operators\": [ { \"type\": \"aggregate\", \"function\": \"count\", \"window\": \"count\", \"window_size\": 0 } ],", "", ""), ParseError.InvalidFormat, "\"window_size\" must be at least 1, not 0 at operators[0]");
    try expectRefused(job("\"operators\": [ { \"type\": \"kv_lookup\", \"lookup_key\": \"k\", \"mode\": \"join\" } ],", "", ""), ParseError.InvalidFieldType, "\"mode\" must be one of filter|enrich, not \"join\" at operators[0]");
}

test "parser: a filter or classify condition the operator can't evaluate is refused at parse" {
    try expectRefused(job("\"operators\": [ { \"type\": \"filter\", \"condition\": \"valeu_contains:x\" } ],", "", ""), ParseError.InvalidFieldType, "bad condition \"valeu_contains:x\": unknown condition at operators[0]");
    try expectRefused(job("\"operators\": [ { \"type\": \"filter\", \"condition\": \"\" } ],", "", ""), ParseError.InvalidFieldType, "bad condition \"\": the condition is empty at operators[0]");
    try expectRefused(job("\"operators\": [ { \"type\": \"classify\", \"rules\": [ { \"condition\": \"not_empty\", \"tag\": \"a\" }, { \"condition\": \"json:amount>lots\", \"tag\": \"b\" } ] } ],", "", ""), ParseError.InvalidFieldType, "bad condition \"json:amount>lots\": a json: >, >=, < or <= needs a finite decimal number at operators[0].rules[1]");
}

test "parser: a job's sources, sinks and operators are capped" {
    const allocator = std.testing.allocator;
    const Case = struct { list: []const u8, item: []const u8, max: usize };
    const src = "{{\"stream\":{{\"name\":\"s{d}\"}}}}";
    const snk = "{{\"stream\":{{\"name\":\"o{d}\"}}}}";
    const op = "{{\"type\":\"passthrough\",\"name\":\"p{d}\"}}";
    inline for ([_]Case{
        .{ .list = "sources", .item = src, .max = job_definition.MAX_SOURCES },
        .{ .list = "sinks", .item = snk, .max = job_definition.MAX_SINKS },
        .{ .list = "operators", .item = op, .max = job_definition.MAX_OPERATORS },
    }) |c| {
        for ([_]usize{ c.max, c.max + 1 }) |n| {
            var text: std.Io.Writer.Allocating = .init(allocator);
            defer text.deinit();
            const w = &text.writer;
            try w.writeAll("{\"kind\":\"Processing\"");
            if (!mem.eql(u8, c.list, "sources")) try w.writeAll(",\"sources\":[{\"stream\":{\"name\":\"in\"}}]");
            if (!mem.eql(u8, c.list, "sinks")) try w.writeAll(",\"sinks\":[{\"stream\":{\"name\":\"out\"}}]");
            try w.print(",\"{s}\":[", .{c.list});
            for (0..n) |i| {
                if (i > 0) try w.writeByte(',');
                try w.print(c.item, .{i});
            }
            try w.writeAll("]}");
            var diag: Diagnostic = .{};
            if (n == c.max) {
                var def = try parseJobDefinition(allocator, text.written(), &diag);
                def.deinit(allocator);
            } else {
                try std.testing.expectError(error.InvalidFormat, parseJobDefinition(allocator, text.written(), &diag));
                try std.testing.expect(mem.indexOf(u8, diag.message(), "a job has at most") != null);
            }
        }
    }
}

test "parser: two sources may not read the same stream in one namespace" {
    const allocator = std.testing.allocator;
    var diag: Diagnostic = .{};
    try std.testing.expectError(error.InvalidFormat, parseJobDefinition(allocator,
        \\{"kind":"Processing","sources":[{"name":"a","stream":{"name":"in"}},{"name":"b","stream":{"name":"in"}}],"sinks":[{"stream":{"name":"out"}}]}
    , &diag));
    try std.testing.expect(mem.indexOf(u8, diag.message(), "a job reads a stream once") != null);

    // The same stream in another namespace is another stream.
    var def = try parseJobDefinition(allocator,
        \\{"kind":"Processing","sources":[{"name":"a","stream":{"name":"in"}},{"name":"b","stream":{"name":"in","namespace":"other"}}],"sinks":[{"stream":{"name":"out"}}]}
    , null);
    def.deinit(allocator);
}

test "parser: a KV sink's empty separator is kept, not replaced by the default" {
    var def = try parseJobDefinition(std.testing.allocator,
        \\{ "kind": "Processing", "sources": [ { "stream": { "name": "in" } } ],
        \\  "sinks": [ { "kv": { "key_prefix": "user", "separator": "" } }, { "kv": { "key_prefix": "acct" } } ] }
    , null);
    defer def.deinit(std.testing.allocator);
    try std.testing.expectEqualStrings("", def.sinks.items[0].separator);
    try std.testing.expectEqualStrings(":", def.sinks.items[1].separator);
}

test "parser: a KV sink fed by a TS source is refused, prefixed or not" {
    for ([_][]const u8{ "{}", "{ \"key_prefix\": \"cpu\" }" }) |kv| {
        var buf: [256]u8 = undefined;
        const text = try std.fmt.bufPrint(&buf,
            \\{{ "kind": "Processing", "sources": [ {{ "name": "t", "ts": {{ "measurement": "cpu" }} }} ],
            \\  "sinks": [ {{ "name": "k", "kv": {s} }} ] }}
        , .{kv});
        try expectRefused(text, ParseError.InvalidFormat, "KV sink 'k' can't take TS source 't': its records have no key to write under; use a stream, queue or TS sink at the top level");
    }
}

test "parser: a KV sink whose prefix and separator leave no room for a key is refused" {
    const max_key = limits.MAX_QUALIFIED_KEY;
    const prefix = comptime @import("stdx").repeat("p", max_key);
    try std.testing.expectError(ParseError.InvalidFormat, parseJobDefinition(std.testing.allocator,
        \\{ "kind": "Processing", "sources": [ { "stream": { "name": "in" } } ],
        \\  "sinks": [ { "kv": { "key_prefix": "
    ++ prefix ++
        \\" } } ] }
    , null));
}

test "parser: an event-time source key is refused as not yet supported, naming what happens today" {
    try expectRefused(job("", ", \"event_time_field\": \"$.ts\"", ""), ParseError.NotYetSupported, "\"event_time_field\" isn't supported yet; records are taken in the order they arrive at sources[0].stream");
    try expectRefused(job("", ", \"max_delay_ms\": 5000", ""), ParseError.NotYetSupported, "\"max_delay_ms\" isn't supported yet; records are taken in the order they arrive, so none is late at sources[0].stream");
    try expectRefused(
        \\{ "kind": "Processing", "sources": [ { "ts": { "measurement": "cpu", "event_time_field": "$.ts" } } ],
        \\  "sinks": [ { "stream": { "name": "out" } } ] }
    , ParseError.NotYetSupported, "\"event_time_field\" isn't supported yet; records are taken in the order they arrive at sources[0].ts");
    try expectRefused(
        \\{ "kind": "Processing", "sources": [ { "max_delay_ms": 10, "stream": { "name": "in" } } ],
        \\  "sinks": [ { "stream": { "name": "out" } } ] }
    , ParseError.NotYetSupported, "\"max_delay_ms\" isn't supported yet; records are taken in the order they arrive, so none is late at sources[0]");
}

test "parser: a time window, or a time-window key, is refused as not yet supported, pointing to window_count" {
    const today = " isn't supported yet; use window: count with window_count, or no window for a running aggregate at operators[0]";
    try expectRefused(job("\"operators\": [ { \"type\": \"aggregate\", \"function\": \"count\", \"window\": \"tumbling\" } ],", "", ""), ParseError.NotYetSupported, "\"window\": tumbling" ++ today);
    try expectRefused(job("\"operators\": [ { \"type\": \"aggregate\", \"function\": \"count\", \"window\": \"sliding\" } ],", "", ""), ParseError.NotYetSupported, "\"window\": sliding" ++ today);
    try expectRefused(job("\"operators\": [ { \"type\": \"aggregate\", \"function\": \"count\", \"window\": \"session\" } ],", "", ""), ParseError.NotYetSupported, "\"window\": session" ++ today);
    try expectRefused(job("\"operators\": [ { \"type\": \"aggregate\", \"function\": \"count\", \"window\": \"tumbling\", \"window_size_ms\": 60000 } ],", "", ""), ParseError.NotYetSupported, "\"window_size_ms\" isn't supported yet; use window: count with window_count at operators[0]");
    try expectRefused(job("\"operators\": [ { \"type\": \"aggregate\", \"function\": \"count\", \"window_slide_ms\": 1000 } ],", "", ""), ParseError.NotYetSupported, "\"window_slide_ms\" isn't supported yet; use window: count with window_count at operators[0]");
    try expectRefused(job("\"operators\": [ { \"type\": \"aggregate\", \"function\": \"count\", \"session_gap_ms\": 1000 } ],", "", ""), ParseError.NotYetSupported, "\"session_gap_ms\" isn't supported yet; use window: count with window_count at operators[0]");
}

test "parser: a dedup, join or no_event_for operator is refused as not yet supported" {
    const types = " isn't supported yet (filter|passthrough|keyby|aggregate|map|flatmap|kv_lookup|classify) at operators[0]";
    try expectRefused(job("\"operators\": [ { \"type\": \"dedup\", \"key_expression\": \"$.id\", \"within_ms\": 1000 } ],", "", ""), ParseError.NotYetSupported, "operator type \"dedup\"" ++ types);
    try expectRefused(job("\"operators\": [ { \"type\": \"join\", \"with\": \"other\" } ],", "", ""), ParseError.NotYetSupported, "operator type \"join\"" ++ types);
    try expectRefused(job("\"operators\": [ { \"type\": \"no_event_for\", \"after_ms\": 1000 } ],", "", ""), ParseError.NotYetSupported, "operator type \"no_event_for\"" ++ types);
}

test "parser: window_count is a count window's size, the same as window_size" {
    for ([_][]const u8{
        job("\"operators\": [ { \"type\": \"aggregate\", \"function\": \"count\", \"window\": \"count\", \"window_count\": 5 } ],", "", ""),
        job("\"operators\": [ { \"type\": \"aggregate\", \"function\": \"count\", \"window\": \"count\", \"window_size\": 5 } ],", "", ""),
    }) |text| {
        var def = try parseJobDefinition(std.testing.allocator, text, null);
        defer def.deinit(std.testing.allocator);
        const config = def.operators.items[0].config.?;
        var size: ?[]const u8 = null;
        for (config) |e| {
            try std.testing.expect(!mem.eql(u8, e.key, "window_count"));
            if (mem.eql(u8, e.key, "window_size")) size = e.value;
        }
        try std.testing.expectEqualStrings("5", size.?);
    }
    try expectRefused(job("\"operators\": [ { \"type\": \"aggregate\", \"function\": \"count\", \"window\": \"count\", \"window_count\": 5, \"window_size\": 5 } ],", "", ""), ParseError.InvalidFieldType, "a count window takes \"window_count\" or \"window_size\", not both at operators[0]");
    try expectRefused(job("\"operators\": [ { \"type\": \"aggregate\", \"function\": \"count\", \"window\": \"count\", \"window_count\": 0 } ],", "", ""), ParseError.InvalidFormat, "\"window_count\" must be at least 1, not 0 at operators[0]");
    try expectRefused(job("\"operators\": [ { \"type\": \"aggregate\", \"function\": \"count\", \"window\": \"count\" } ],", "", ""), ParseError.MissingRequiredField, "missing required key \"window_count\" at operators[0]");
    try expectRefused(job("\"operators\": [ { \"type\": \"aggregate\", \"function\": \"count\", \"window_count\": 5 } ],", "", ""), ParseError.MissingRequiredField, "\"window_count\" needs \"window\": count at operators[0]");
}

test "parser: a TS source's lateness window defaults to 30 s, takes 0, and is refused past a day or below 0" {
    const allocator = std.testing.allocator;
    const Case = struct { line: []const u8, want: ?u32 };
    for ([_]Case{
        .{ .line = "", .want = DEFAULT_LATENESS_MS },
        .{ .line = "      lateness_ms: 0\n", .want = 0 },
        .{ .line = "      lateness_ms: 5000\n", .want = 5000 },
        .{ .line = "      lateness_ms: 86400001\n", .want = null },
        .{ .line = "      lateness_ms: -1\n", .want = null },
    }) |c| {
        const text = try std.fmt.allocPrint(allocator,
            \\kind: Processing
            \\sources:
            \\  - ts:
            \\      measurement: cpu
            \\{s}sinks:
            \\  - stream:
            \\      name: out
            \\
        , .{c.line});
        defer allocator.free(text);
        if (c.want) |w| {
            var def = try parseJobDefinition(allocator, text, null);
            defer def.deinit(allocator);
            try std.testing.expectEqual(w, def.primarySource().?.ts_lateness_ms);
        } else {
            try std.testing.expectError(ParseError.InvalidFormat, parseJobDefinition(allocator, text, null));
        }
    }
}

test "parser: a job name the list page can't hold is refused at submit" {
    const allocator = std.testing.allocator;
    for ([_]usize{ MAX_JOB_NAME, MAX_JOB_NAME + 1 }) |len| {
        const name = try allocator.alloc(u8, len);
        defer allocator.free(name);
        @memset(name, 'j');
        const text = try std.fmt.allocPrint(allocator, "kind: Processing\nname: {s}\nsources:\n  - stream:\n      name: events\nsinks:\n  - stream:\n      name: results\n", .{name});
        defer allocator.free(text);
        if (len == MAX_JOB_NAME) {
            var def = try parseJobDefinition(allocator, text, null);
            defer def.deinit(allocator);
            try std.testing.expectEqual(len, def.name.len);
        } else try std.testing.expectError(ParseError.InvalidFieldType, parseJobDefinition(allocator, text, null));
    }
}

test "parser: a TS source's tags are held to a TS read's limits, refused past 32 tags or 1024 bytes by name" {
    const allocator = std.testing.allocator;
    const Case = struct { tags: usize, value_len: usize, says: ?[]const u8 };
    for ([_]Case{
        // 32 tags of 25-byte values: 32 * (2 + 1 + 25) + 31 = 927 bytes.
        .{ .tags = ts_mod.MAX_TAGS, .value_len = 25, .says = null },
        .{ .tags = ts_mod.MAX_TAGS + 1, .value_len = 1, .says = "\"tags\" takes at most 32 tags, not 33" },
        // Two tags come to 7 + 2v bytes: 1023 is taken, 1025 refused.
        .{ .tags = 2, .value_len = 508, .says = null },
        .{ .tags = 2, .value_len = 509, .says = "\"tags\" is at most 1024 bytes written as key=value pairs joined by commas, not 1025" },
    }) |c| {
        // Two-letter keys, each its own.
        var keyed: std.ArrayList(u8) = .empty;
        defer keyed.deinit(allocator);
        for (0..c.tags) |i| {
            try keyed.print(allocator, "        {c}{c}: \"", .{ @as(u8, 'a') + @as(u8, @intCast(i / 26)), @as(u8, 'a') + @as(u8, @intCast(i % 26)) });
            try keyed.appendNTimes(allocator, 'v', c.value_len);
            try keyed.appendSlice(allocator, "\"\n");
        }
        const text = try std.fmt.allocPrint(allocator,
            \\kind: Processing
            \\sources:
            \\  - ts:
            \\      measurement: cpu
            \\      tags:
            \\{s}sinks:
            \\  - stream:
            \\      name: out
            \\
        , .{keyed.items});
        defer allocator.free(text);
        if (c.says) |says| {
            var diag: Diagnostic = .{};
            try std.testing.expectError(ParseError.InvalidFormat, parseJobDefinition(allocator, text, &diag));
            try std.testing.expect(mem.indexOf(u8, diag.message(), says) != null);
        } else {
            var def = try parseJobDefinition(allocator, text, null);
            defer def.deinit(allocator);
            try std.testing.expectEqual(c.tags * 2, def.primarySource().?.ts_tags.len);
        }
    }
}

/// A TS source of `values.len` tags with two-letter keys, the i-th value
/// `values[i]` bytes of `v`, or the YAML `raw` for its tags.
fn tsSourceJob(allocator: Allocator, values: []const usize, raw: []const u8) ![]u8 {
    var tags: std.ArrayList(u8) = .empty;
    defer tags.deinit(allocator);
    for (values, 0..) |len, i| {
        try tags.print(allocator, "        {c}{c}: \"", .{ @as(u8, 'a') + @as(u8, @intCast(i / 26)), @as(u8, 'a') + @as(u8, @intCast(i % 26)) });
        try tags.appendNTimes(allocator, 'v', len);
        try tags.appendSlice(allocator, "\"\n");
    }
    try tags.appendSlice(allocator, raw);
    return std.fmt.allocPrint(allocator,
        \\kind: Processing
        \\sources:
        \\  - ts:
        \\      measurement: cpu
        \\      tags:
        \\{s}sinks:
        \\  - stream:
        \\      name: out
        \\
    , .{tags.items});
}

test "parser: a TS source's tags take exactly 1024 bytes, and one tag can't be read as two" {
    const allocator = std.testing.allocator;
    const Case = struct { values: []const usize, raw: []const u8 = "", says: ?[]const u8 };
    for ([_]Case{
        // 3 + 500, 3 + 500, 3 + 13 and two commas: 1024 exactly.
        .{ .values = &.{ 500, 500, 13 }, .says = null },
        .{ .values = &.{ 500, 500, 14 }, .says = "not 1025" },
        // A comma would split a tag in two, read as another series.
        .{ .values = &.{}, .raw = "        aa: \"x,zz=q\"\n", .says = "a tag's value can't hold ','" },
        .{ .values = &.{}, .raw = "        \"a,b\": x\n", .says = "a tag's name can't hold ','" },
        .{ .values = &.{}, .raw = "        \"a=b\": x\n", .says = "a tag's name can't hold '='" },
        // An `=` in a value is the value's: a pair splits at its first.
        .{ .values = &.{}, .raw = "        aa: \"x=y\"\n", .says = null },
    }) |c| {
        const text = try tsSourceJob(allocator, c.values, c.raw);
        defer allocator.free(text);
        if (c.says) |says| {
            var diag: Diagnostic = .{};
            try std.testing.expectError(ParseError.InvalidFormat, parseJobDefinition(allocator, text, &diag));
            try std.testing.expect(mem.indexOf(u8, diag.message(), says) != null);
        } else {
            var def = try parseJobDefinition(allocator, text, null);
            def.deinit(allocator);
        }
    }
}

test "parser: a TS source at either limit names its series: the runtime's tag hash isn't 0" {
    const allocator = std.testing.allocator;
    var at_count: [ts_mod.MAX_TAGS]usize = @splat(1);
    for ([_][]const usize{ &at_count, &.{ 500, 500, 13 } }) |values| {
        const text = try tsSourceJob(allocator, values, "");
        defer allocator.free(text);
        var def = try parseJobDefinition(allocator, text, null);
        defer def.deinit(allocator);
        const tags = def.primarySource().?.ts_tags;
        var pairs: [ts_mod.MAX_TAGS]ts_mod.TagPair = undefined;
        for (0..tags.len / 2) |i| pairs[i] = .{ .key = tags[2 * i], .value = tags[2 * i + 1] };
        var buf: [ts_mod.MAX_TAG_STRING]u8 = undefined;
        try std.testing.expect(ts_mod.canonicalTagHashPairs(pairs[0 .. tags.len / 2], &buf) != 0);
    }
}

test "parser: a TS sink takes 64 fields, as many as one record may write, and no more" {
    const allocator = std.testing.allocator;
    for ([_]usize{ MAX_SENDS, MAX_SENDS + 1 }) |n| {
        var text: std.Io.Writer.Allocating = .init(allocator);
        defer text.deinit();
        const w = &text.writer;
        try w.writeAll("{\"kind\":\"Processing\",\"name\":\"j\",\"sources\":[{\"stream\":{\"name\":\"in\"}}],\"sinks\":[{\"ts\":{\"measurement\":\"m\",\"fields\":{");
        for (0..n) |i| try w.print("{s}\"f{d}\":\"r{d}\"", .{ if (i == 0) "" else ",", i, i });
        try w.writeAll("}}}]}");
        if (n > MAX_SENDS) {
            try expectRefused(text.written(), ParseError.InvalidFormat, "\"fields\" takes at most 64 fields, not 65 at sinks[0].ts");
        } else {
            var def = try parseJobDefinition(allocator, text.written(), null);
            def.deinit(allocator);
        }
    }
}

test "parser: a TS sink's tag names that trim alike, or to nothing, are refused at submit" {
    try expectRefused(
        \\{"kind":"Processing","sources":[{"stream":{"name":"in"}}],"sinks":[{"ts":{"measurement":"m","tags":{"a":"x"," a":"y"}}}]}
    , ParseError.InvalidFormat, "tags \"a\" and \" a\" are one tag once trimmed: a point has each key once at sinks[0].ts");
    try expectRefused(
        \\{"kind":"Processing","sources":[{"stream":{"name":"in"}}],"sinks":[{"ts":{"measurement":"m","tags":{"  ":"x"}}}]}
    , ParseError.InvalidFormat, "a tag's name can't be only spaces at sinks[0].ts");
}

test "parser: a TS sink takes at most 32 tags, and reads no record field named past 253 bytes" {
    const allocator = std.testing.allocator;
    var tags: std.ArrayList(u8) = .empty;
    defer tags.deinit(allocator);
    var at_limit: std.ArrayList(u8) = .empty;
    defer at_limit.deinit(allocator);
    for (0..ts_mod.MAX_TAGS) |i| try at_limit.print(allocator, "        {c}{c}: f\n", .{ @as(u8, 'a') + @as(u8, @intCast(i / 26)), @as(u8, 'a') + @as(u8, @intCast(i % 26)) });
    const thirty_two = try std.fmt.allocPrint(allocator, "      tags:\n{s}", .{at_limit.items});
    defer allocator.free(thirty_two);
    for (0..ts_mod.MAX_TAGS + 1) |i| try tags.print(allocator, "        {c}{c}: f\n", .{ @as(u8, 'a') + @as(u8, @intCast(i / 26)), @as(u8, 'a') + @as(u8, @intCast(i % 26)) });
    const long_name: []const u8 = &@as([MAX_SINK_FIELD_NAME + 1]u8, @splat('f'));
    const Case = struct { body: []const u8, says: ?[]const u8 };
    const fits_name: []const u8 = &@as([MAX_SINK_FIELD_NAME]u8, @splat('f'));
    const many = try std.fmt.allocPrint(allocator, "      tags:\n{s}", .{tags.items});
    defer allocator.free(many);
    const long_value = try std.fmt.allocPrint(allocator, "      value_field: {s}\n", .{long_name});
    defer allocator.free(long_value);
    const long_tag = try std.fmt.allocPrint(allocator, "      tags:\n        host: {s}\n", .{long_name});
    defer allocator.free(long_tag);
    const long_field = try std.fmt.allocPrint(allocator, "      fields:\n        load: {s}\n", .{long_name});
    defer allocator.free(long_field);
    const fits = try std.fmt.allocPrint(allocator, "      value_field: {s}\n", .{fits_name});
    defer allocator.free(fits);
    for ([_]Case{
        .{ .body = thirty_two, .says = null },
        .{ .body = many, .says = "\"tags\" takes at most 32 tags, not 33" },
        .{ .body = "      tags:\n        host: \"\"\n", .says = "a tag's record field can't be empty" },
        .{ .body = long_value, .says = "\"value_field\" names a record field of at most 253 bytes, not 254" },
        .{ .body = long_tag, .says = "\"tags\" names a record field of at most 253 bytes, not 254" },
        .{ .body = long_field, .says = "\"fields\" names a record field of at most 253 bytes, not 254" },
        .{ .body = fits, .says = null },
        .{ .body = "      tags:\n        \"a,b\": h\n", .says = "a tag's name can't hold ',' or '='" },
        .{ .body = "      tags:\n        \"a=b\": h\n", .says = "a tag's name can't hold ',' or '='" },
    }) |c| {
        const text = try std.fmt.allocPrint(allocator,
            \\kind: Processing
            \\sources:
            \\  - stream:
            \\      name: in
            \\sinks:
            \\  - ts:
            \\      measurement: m
            \\{s}
        , .{c.body});
        defer allocator.free(text);
        if (c.says) |says| {
            var diag: Diagnostic = .{};
            try std.testing.expectError(ParseError.InvalidFormat, parseJobDefinition(allocator, text, &diag));
            try std.testing.expect(mem.indexOf(u8, diag.message(), says) != null);
        } else {
            var def = try parseJobDefinition(allocator, text, null);
            def.deinit(allocator);
        }
    }
}

test "parser: a TS sink's tag can't be named empty, in JSON, where an empty key is kept" {
    var diag: Diagnostic = .{};
    try std.testing.expectError(ParseError.InvalidFormat, parseJobDefinition(std.testing.allocator,
        \\{"kind":"Processing","sources":[{"stream":{"name":"in"}}],"sinks":[{"ts":{"measurement":"m","tags":{"":"h"}}}]}
    , &diag));
    try std.testing.expect(mem.indexOf(u8, diag.message(), "a tag's name can't be empty") != null);
}

test "parser: a TS sink's field can't read a record field named empty" {
    var diag: Diagnostic = .{};
    try std.testing.expectError(ParseError.InvalidFormat, parseJobDefinition(std.testing.allocator,
        \\{"kind":"Processing","sources":[{"stream":{"name":"in"}}],"sinks":[{"ts":{"measurement":"m","fields":{"load":""}}}]}
    , &diag));
    try std.testing.expect(mem.indexOf(u8, diag.message(), "a field's record field can't be empty") != null);
}

test "parser: a TS sink's value_field, which means one thing per source kind, is refused in a job with both" {
    const allocator = std.testing.allocator;
    const stream_src = "  - name: events\n    stream: { name: ev }\n";
    const ts_src = "  - name: points\n    ts: { measurement: cpu }\n";
    for ([_][2][]const u8{ .{ stream_src, ts_src }, .{ ts_src, stream_src } }) |order| {
        const text = try std.fmt.allocPrint(allocator,
            \\kind: Processing
            \\sources:
            \\{s}{s}sinks:
            \\  - name: out
            \\    ts: {{ measurement: cpu_copy, value_field: usage }}
            \\
        , .{ order[0], order[1] });
        defer allocator.free(text);
        var diag: Diagnostic = .{};
        try std.testing.expectError(ParseError.InvalidFormat, parseJobDefinition(allocator, text, &diag));
        try std.testing.expectEqualStrings("split the job to name a value field: TS sink 'out' sets \"value_field\", which for stream source 'events' names the record field read, and for TS source 'points' the field written at the top level", diag.message());
    }
    // The TS sink second, beside another: refused all the same. With
    // `fields` too, the split is said first.
    for ([_][]const u8{ "value_field: usage", "value_field: usage, fields: { load: l }" }) |opts| {
        const text = try std.fmt.allocPrint(allocator, "kind: Processing\nsources:\n{s}{s}sinks:\n  - stream: {{ name: copy }}\n  - name: second\n    ts: {{ measurement: m, {s} }}\n", .{ stream_src, ts_src, opts });
        defer allocator.free(text);
        var diag: Diagnostic = .{};
        try std.testing.expectError(ParseError.InvalidFormat, parseJobDefinition(allocator, text, &diag));
        try std.testing.expect(mem.startsWith(u8, diag.message(), "split the job to "));
        try std.testing.expect(mem.indexOf(u8, diag.message(), "TS sink 'second'") != null);
    }
    // One kind of source: each meaning stands. Named "value", the two agree.
    for ([_][]const u8{
        "  - ts: { measurement: cpu }\nsinks:\n  - ts: { measurement: cpu_copy, value_field: usage }\n",
        "  - stream: { name: ev }\nsinks:\n  - ts: { measurement: cpu_copy, value_field: usage }\n",
        "  - stream: { name: ev }\n  - ts: { measurement: cpu }\nsinks:\n  - ts: { measurement: cpu_copy, value_field: value }\n",
    }) |body| {
        const text = try std.fmt.allocPrint(allocator, "kind: Processing\nsources:\n{s}", .{body});
        defer allocator.free(text);
        var def = try parseJobDefinition(allocator, text, null);
        def.deinit(allocator);
    }
}

test "parser: a TS sink's value_field beside fields, which would leave it unread, is refused" {
    const allocator = std.testing.allocator;
    var diag: Diagnostic = .{};
    try std.testing.expectError(ParseError.InvalidFormat, parseJobDefinition(allocator,
        \\kind: Processing
        \\sources:
        \\  - stream: { name: ev }
        \\sinks:
        \\  - ts: { measurement: m, value_field: v, fields: { load: l } }
        \\
    , &diag));
    try std.testing.expectEqualStrings("TS sink 'default-sink-0' can't give both \"value_field\" and \"fields\": each of \"fields\" names the point it writes and the record field it reads at the top level", diag.message());
    // Beside another sink, second: refused all the same.
    try std.testing.expectError(ParseError.InvalidFormat, parseJobDefinition(allocator,
        \\kind: Processing
        \\sources:
        \\  - stream: { name: ev }
        \\sinks:
        \\  - stream: { name: copy }
        \\  - name: pts
        \\    ts: { measurement: m, value_field: v, fields: { load: l } }
        \\
    , &diag));
    try std.testing.expect(mem.startsWith(u8, diag.message(), "TS sink 'pts' can't give both"));
    // An empty value field names nothing.
    try std.testing.expectError(ParseError.InvalidFormat, parseJobDefinition(allocator, "kind: Processing\nsources:\n  - stream: { name: ev }\nsinks:\n  - ts: { measurement: m, value_field: \"\" }\n", &diag));
    try std.testing.expectEqualStrings("\"value_field\" can't be empty at sinks[0].ts", diag.message());
    // Either alone is taken, as is an empty map of fields.
    for ([_][]const u8{ "value_field: v", "fields: { load: l }", "value_field: v, fields: {}" }) |one| {
        const text = try std.fmt.allocPrint(allocator, "kind: Processing\nsources:\n  - stream: {{ name: ev }}\nsinks:\n  - ts: {{ measurement: m, {s} }}\n", .{one});
        defer allocator.free(text);
        var def = try parseJobDefinition(allocator, text, null);
        def.deinit(allocator);
    }
}

test "parser: a TS sink in a job with a TS source can't map tags or fields, which its points would leave unread" {
    const allocator = std.testing.allocator;
    const Case = struct { map: []const u8, says: []const u8 };
    for ([_]Case{
        .{ .map = "      tags: { host: h }\n", .says = "maps tags," },
        .{ .map = "      fields: { load: l }\n", .says = "maps fields," },
        .{ .map = "      tags: { host: h }\n      fields: { load: l }\n", .says = "maps tags and fields," },
    }) |c| {
        const text = try std.fmt.allocPrint(allocator,
            \\kind: Processing
            \\sources:
            \\  - name: points
            \\    ts: {{ measurement: cpu }}
            \\sinks:
            \\  - name: out
            \\    ts:
            \\      measurement: cpu_copy
            \\{s}
        , .{c.map});
        defer allocator.free(text);
        var diag: Diagnostic = .{};
        try std.testing.expectError(ParseError.InvalidFormat, parseJobDefinition(allocator, text, &diag));
        try std.testing.expect(mem.startsWith(u8, diag.message(), "split the job to map a stream source's records: TS sink 'out' "));
        try std.testing.expect(mem.indexOf(u8, diag.message(), c.says) != null);
        try std.testing.expect(mem.indexOf(u8, diag.message(), "TS source 'points'") != null);
    }
    // A stream source beside the TS source, in either order: still refused.
    const stream_src = "  - name: events\n    stream: { name: ev }\n";
    const ts_src = "  - name: points\n    ts: { measurement: cpu }\n";
    for ([_][2][]const u8{ .{ stream_src, ts_src }, .{ ts_src, stream_src } }) |order| {
        const text = try std.fmt.allocPrint(allocator,
            \\kind: Processing
            \\sources:
            \\{s}{s}sinks:
            \\  - name: out
            \\    ts: {{ measurement: cpu_copy, tags: {{ host: h }} }}
            \\
        , .{ order[0], order[1] });
        defer allocator.free(text);
        var diag: Diagnostic = .{};
        try std.testing.expectError(ParseError.InvalidFormat, parseJobDefinition(allocator, text, &diag));
        try std.testing.expect(mem.indexOf(u8, diag.message(), "TS sink 'out' maps tags, but TS source 'points'") != null);

        // No map, and the value field's name left alone: taken.
        const plain = try std.fmt.allocPrint(allocator,
            \\kind: Processing
            \\sources:
            \\{s}{s}sinks:
            \\  - ts: {{ measurement: cpu_copy }}
            \\
        , .{ order[0], order[1] });
        defer allocator.free(plain);
        var def = try parseJobDefinition(allocator, plain, null);
        def.deinit(allocator);
    }
    // The advice survives the longest names a diagnostic can hold.
    {
        const long_name: [255]u8 = @splat('n');
        const long: []const u8 = &long_name;
        const text = try std.fmt.allocPrint(allocator,
            \\kind: Processing
            \\sources:
            \\  - name: {s}
            \\    ts: {{ measurement: cpu }}
            \\sinks:
            \\  - name: {s}
            \\    ts: {{ measurement: cpu_copy, fields: {{ load: l }} }}
            \\
        , .{ long, long });
        defer allocator.free(text);
        var diag: Diagnostic = .{};
        try std.testing.expectError(ParseError.InvalidFormat, parseJobDefinition(allocator, text, &diag));
        try std.testing.expect(mem.startsWith(u8, diag.message(), "split the job to map a stream source's records"));
    }
    // `value_field` alone is the field its points are written under: taken.
    var def = try parseJobDefinition(allocator,
        \\kind: Processing
        \\sources:
        \\  - ts: { measurement: cpu }
        \\sinks:
        \\  - ts: { measurement: cpu_copy, value_field: usage }
        \\
    , null);
    def.deinit(allocator);
}
