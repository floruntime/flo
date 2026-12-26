//! Workflow YAML/JSON Parser
//!
//! Parses workflow definitions from YAML (converted to JSON internally) or
//! JSON. Every key is spelled one way, in snake_case; a key the parser
//! doesn't read, a value of the wrong kind, or an unknown enum value is
//! refused, naming the key and where it is. A typo must not change how a
//! workflow runs.
//!
//! ```zig
//! var diag: parser.Diagnostic = .{};
//! var def = parser.parseWorkflow(allocator, yaml, &diag) catch |err| {
//!     // diag.message(): e.g. `unknown key "trasitions" at steps.charge`
//! };
//! defer def.deinit(allocator);
//! ```

const std = @import("std");
const jsonpath = @import("jsonpath.zig");
const stdx = @import("stdx");
const mem = std.mem;
const Allocator = mem.Allocator;

const definition = @import("definition.zig");
const plan_types = @import("plan_types.zig");
const pacing = @import("pacing.zig");
const types = @import("types.zig");
const yaml_to_json = @import("../util/yaml_to_json.zig");
const definition_diag = @import("../util/definition_diag.zig");

pub const Diagnostic = definition_diag.Diagnostic;

// Re-export types for convenience
pub const WorkflowDefinition = definition.WorkflowDefinition;
pub const Step = definition.Step;
pub const RunStep = definition.RunStep;
pub const WaitForSignalStep = definition.WaitForSignalStep;
pub const Transition = definition.Transition;
pub const Terminal = definition.Terminal;
pub const NamedStep = definition.NamedStep;
pub const IdempotencyMode = definition.IdempotencyMode;
pub const SearchAttrDef = definition.SearchAttrDef;
pub const SearchAttrType = definition.SearchAttrType;
pub const InlinePlan = definition.InlinePlan;
pub const ScheduleDef = definition.ScheduleDef;
pub const StreamTriggerDef = definition.StreamTriggerDef;
pub const RetryPolicy = plan_types.RetryPolicy;
pub const BackoffType = plan_types.BackoffType;
pub const ExecutorConfig = plan_types.ExecutorConfig;
pub const CircuitBreakerConfig = plan_types.CircuitBreakerConfig;
pub const SelectionStrategy = plan_types.SelectionStrategy;

// =============================================================================
// Parse Errors
// =============================================================================

pub const ParseError = error{
    InvalidFormat,
    MissingRequiredField,
    InvalidFieldType,
    UnknownKey,
    DuplicateKey,
    InvalidKind,
    InvalidIdempotencyMode,
    InvalidSelectionStrategy,
    InvalidBackoffType,
    InvalidSearchAttrType,
    DuplicateStepName,
    DuplicateExecutorName,
    DuplicatePlanName,
    EmptyExecutors,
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

fn missing(d: D, key: []const u8) ParseError {
    return d.fail(ParseError.MissingRequiredField, "missing required key \"{s}\"", .{key});
}

fn optString(d: D, obj: JsonValue, key: []const u8) ParseError!?[]const u8 {
    const v = obj.object.get(key) orelse return null;
    return if (v == .string) v.string else wrongKind(d, key, "a string", v);
}

fn reqString(d: D, obj: JsonValue, key: []const u8) ParseError![]const u8 {
    return try optString(d, obj, key) orelse missing(d, key);
}

fn optInt(d: D, obj: JsonValue, key: []const u8) ParseError!?i64 {
    const v = obj.object.get(key) orelse return null;
    return if (v == .integer) v.integer else wrongKind(d, key, "an integer", v);
}

/// An integer key as the field's type, or refused when it doesn't fit (a
/// negative count, or more than the field holds).
fn optIntAs(comptime T: type, d: D, obj: JsonValue, key: []const u8) ParseError!?T {
    const v = try optInt(d, obj, key) orelse return null;
    return std.math.cast(T, v) orelse d.fail(
        ParseError.InvalidFieldType,
        "\"{s}\" must be from {d} to {d}, not {d}",
        .{ key, std.math.minInt(T), std.math.maxInt(T), v },
    );
}

/// An integer key that must be at least `min` (0 where zero means "now",
/// 1 where a zero would never fire or never expire).
fn optAtLeast(d: D, obj: JsonValue, key: []const u8, min: i64) ParseError!?i64 {
    const v = try optInt(d, obj, key) orelse return null;
    if (v < min) return d.fail(ParseError.InvalidFieldType, "\"{s}\" must be at least {d}, not {d}", .{ key, min, v });
    return v;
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

/// `s` as one of `names`, or refused listing them.
fn oneOf(
    comptime T: type,
    d: D,
    key: []const u8,
    s: []const u8,
    comptime names: []const struct { []const u8, T },
    err: ParseError,
) ParseError!T {
    inline for (names) |n| {
        if (mem.eql(u8, s, n[0])) return n[1];
    }
    const list = comptime blk: {
        var l: []const u8 = "";
        for (names, 0..) |n, i| l = l ++ (if (i == 0) "" else "|") ++ n[0];
        break :blk l;
    };
    return d.fail(err, "\"{s}\" must be one of " ++ list ++ ", not \"{s}\"", .{ key, s });
}

fn dupe(allocator: Allocator, s: []const u8) ParseError![]u8 {
    return allocator.dupe(u8, s) catch ParseError.OutOfMemory;
}

// =============================================================================
// Workflow Parser
// =============================================================================

/// Parse a workflow definition from YAML or JSON. On a refusal other than
/// OutOfMemory, `diag` (when given) says what and where.
pub fn parseWorkflow(allocator: Allocator, content: []const u8, diag: ?*Diagnostic) ParseError!WorkflowDefinition {
    var scratch: Diagnostic = .{};
    const d = diag orelse &scratch;

    if (std.json.parseFromSlice(JsonValue, allocator, content, .{})) |parsed| {
        defer parsed.deinit();
        return parseWorkflowFromJson(allocator, parsed.value, d);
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

    return parseWorkflowFromJson(allocator, parsed.value, d);
}

fn parseWorkflowFromJson(allocator: Allocator, root: JsonValue, d: D) ParseError!WorkflowDefinition {
    if (root != .object) return d.fail(ParseError.InvalidFormat, "a workflow definition must be a map, not {s}", .{kindName(root)});
    try checkKeys(d, root, &.{
        "kind",   "name",     "version",   "description", "idempotency", "search_attributes",
        "plans",  "start",    "steps",     "terminals",   "schedule",    "trigger",
        "output", "lap_rate", "max_steps",
    });

    const kind = try reqString(d, root, "kind");
    if (!mem.eql(u8, kind, "Workflow")) return d.fail(ParseError.InvalidKind, "\"kind\" must be Workflow, not \"{s}\"", .{kind});

    const name = try reqString(d, root, "name");
    const version = try reqString(d, root, "version");
    try checkLength(d, "a version", version, MAX_VERSION);
    const description = try optString(d, root, "description") orelse "";
    // A rate from 16 up, below the default or above it; a server's own ceiling is checked
    // where it takes the definition, never here, as this runs at apply too.
    const lap_rate = try optAtLeast(d, root, "lap_rate", pacing.MIN_RATE);
    if (lap_rate) |r| if (r > pacing.MAX_RATE) return d.fail(ParseError.InvalidFieldType, "\"lap_rate\" must be at most {d}, not {d}", .{ pacing.MAX_RATE, r });
    const max_steps = try optAtLeast(d, root, "max_steps", 1);

    const idempotency = try oneOf(IdempotencyMode, d, "idempotency", try optString(d, root, "idempotency") orelse "none", &.{
        .{ "none", .none }, .{ "optional", .optional }, .{ "required", .required },
    }, ParseError.InvalidIdempotencyMode);

    const search_attributes = try parseSearchAttributes(allocator, root, d);
    errdefer {
        for (search_attributes) |*attr| {
            var ma = attr.*;
            ma.deinit(allocator);
        }
        allocator.free(search_attributes);
    }

    const plans = try parseInlinePlans(allocator, root, d);
    errdefer {
        for (plans) |*p| p.deinit(allocator);
        allocator.free(plans);
    }

    const start_obj = try optObject(d, root, "start") orelse return missing(d, "start");
    const start_mark = d.push("start");
    const start = try parseStep(allocator, start_obj, d);
    d.pop(start_mark);
    errdefer {
        var s = start;
        s.deinit(allocator);
    }

    const steps = try parseSteps(allocator, root, d);
    errdefer {
        for (steps) |*step| step.deinit(allocator);
        allocator.free(steps);
    }

    const terminals = try parseTerminals(allocator, root, d);
    errdefer {
        for (terminals) |*t| t.deinit(allocator);
        allocator.free(terminals);
    }

    const schedule = try parseSchedule(allocator, root, d);
    errdefer if (schedule) |*s| {
        var ms = s.*;
        ms.deinit(allocator);
    };

    const trigger = try parseTrigger(allocator, root, d);
    errdefer if (trigger) |*t| {
        var mt = t.*;
        mt.deinit(allocator);
    };

    // Output expression (optional JSONPath, e.g. "$.steps.process_expense.output")
    const output_expr: ?[]const u8 = if (try optString(d, root, "output")) |expr| try dupe(allocator, expr) else null;
    errdefer if (output_expr) |o| allocator.free(o);

    const name_d = try dupe(allocator, name);
    errdefer allocator.free(name_d);
    const description_d = try dupe(allocator, description);
    errdefer allocator.free(description_d);

    return WorkflowDefinition{
        .name = name_d,
        .description = description_d,
        .version = try dupe(allocator, version),
        .idempotency = idempotency,
        .search_attributes = search_attributes,
        .plans = plans,
        .start = start,
        .steps = steps,
        .terminals = terminals,
        .schedule = schedule,
        .trigger = trigger,
        .output = output_expr,
        .lap_rate = if (lap_rate) |r| @intCast(r) else null,
        .max_steps = if (max_steps) |m| @intCast(m) else null,
    };
}

/// A path a search attribute may read; null for one that names nothing a
/// starting run has.
pub fn searchPath(from: []const u8) ?jsonpath.Path {
    const path = jsonpath.Path.parse(from) orelse return null;
    return switch (path) {
        .input, .run_id, .timestamp => path,
        .output, .outcome => null,
    };
}

fn parseSearchAttributes(allocator: Allocator, root: JsonValue, d: D) ParseError![]SearchAttrDef {
    const arr = try optArray(d, root, "search_attributes") orelse return allocator.alloc(SearchAttrDef, 0) catch ParseError.OutOfMemory;
    const list_mark = d.push("search_attributes");
    defer d.pop(list_mark);

    var attrs: std.ArrayList(SearchAttrDef) = .empty;
    errdefer {
        for (attrs.items) |*a| a.deinit(allocator);
        attrs.deinit(allocator);
    }

    for (arr, 0..) |item, i| {
        const mark = d.pushIndex(i);
        defer d.pop(mark);
        if (i == MAX_SEARCH_ATTRIBUTES) return d.fail(ParseError.InvalidFieldType, "a workflow has at most {d} search attributes", .{MAX_SEARCH_ATTRIBUTES});
        if (item != .object) return d.fail(ParseError.InvalidFieldType, "a search attribute must be a map, not {s}", .{kindName(item)});
        try checkKeys(d, item, &.{ "name", "type", "from" });

        const attr_name = try reqString(d, item, "name");
        const from = try reqString(d, item, "from");
        const attr_type = try oneOf(SearchAttrType, d, "type", try optString(d, item, "type") orelse "string", &.{
            .{ "string", .string }, .{ "number", .number }, .{ "timestamp", .timestamp },
        }, ParseError.InvalidSearchAttrType);

        if (attr_name.len == 0 or attr_name.len > MAX_SEARCH_ATTRIBUTE_NAME) return d.fail(ParseError.InvalidFieldType, "a search attribute's name is 1 to {d} bytes, not {d}", .{ MAX_SEARCH_ATTRIBUTE_NAME, attr_name.len });
        for (attr_name) |c| if (std.ascii.isControl(c)) return d.fail(ParseError.InvalidFieldType, "a search attribute's name can't have a control character", .{});
        for (attrs.items) |a| if (std.mem.eql(u8, a.name, attr_name)) return d.fail(ParseError.InvalidFieldType, "two search attributes are named \"{s}\"", .{attr_name});
        if (from.len > MAX_SEARCH_ATTRIBUTE_PATH) return d.fail(ParseError.InvalidFieldType, "a search attribute's path is at most {d} bytes, not {d}", .{ MAX_SEARCH_ATTRIBUTE_PATH, from.len });
        // Worked out as a run starts, before any step has an output.
        if (searchPath(from) == null) return d.fail(ParseError.InvalidFieldType, "search attribute \"{s}\" can read only $.input, a field of it, $.flo.run_id or $.flo.timestamp, not \"{s}\"", .{ attr_name, from });

        const name_d = try dupe(allocator, attr_name);
        errdefer allocator.free(name_d);
        const from_d = try dupe(allocator, from);
        errdefer allocator.free(from_d);
        attrs.append(allocator, .{ .name = name_d, .attr_type = attr_type, .from = from_d }) catch return ParseError.OutOfMemory;
    }

    return attrs.toOwnedSlice(allocator) catch ParseError.OutOfMemory;
}

/// Inline plans, a map of plan name to plan:
/// plans:
///   payment:
///     selection: health-weighted
///     executors:
///       - name: stripe
///         run: "@actions/stripe-charge"
fn parseInlinePlans(allocator: Allocator, root: JsonValue, d: D) ParseError![]InlinePlan {
    const plans_obj = try optObject(d, root, "plans") orelse return allocator.alloc(InlinePlan, 0) catch ParseError.OutOfMemory;
    const plans_mark = d.push("plans");
    defer d.pop(plans_mark);

    var plans: std.ArrayList(InlinePlan) = .empty;
    errdefer {
        for (plans.items) |*p| p.deinit(allocator);
        plans.deinit(allocator);
    }

    var iter = plans_obj.object.iterator();
    while (iter.next()) |entry| {
        const plan_name = entry.key_ptr.*;
        try checkName(d, "a plan's name", plan_name);
        const plan_obj = entry.value_ptr.*;
        if (plan_obj != .object) return wrongKind(d, plan_name, "a map", plan_obj);

        const mark = d.push(plan_name);
        defer d.pop(mark);
        var plan = try parseInlinePlan(allocator, plan_name, plan_obj, d);
        errdefer plan.deinit(allocator);
        plans.append(allocator, plan) catch return ParseError.OutOfMemory;
    }

    return plans.toOwnedSlice(allocator) catch ParseError.OutOfMemory;
}

fn parseInlinePlan(allocator: Allocator, name: []const u8, obj: JsonValue, d: D) ParseError!InlinePlan {
    try checkKeys(d, obj, &.{ "selection", "executors" });

    const selection = try oneOf(SelectionStrategy, d, "selection", try optString(d, obj, "selection") orelse "static-order", &.{
        .{ "static-order", .static_order }, .{ "round-robin", .round_robin },
        .{ "random", .random },             .{ "health-weighted", .health_weighted },
    }, ParseError.InvalidSelectionStrategy);

    const executors = try parseExecutors(allocator, obj, d);
    errdefer {
        for (executors) |*e| {
            var me = e.*;
            me.deinit(allocator);
        }
        allocator.free(executors);
    }
    if (executors.len == 0) return d.fail(ParseError.EmptyExecutors, "\"executors\" must name at least one executor", .{});

    return InlinePlan{
        .name = try dupe(allocator, name),
        .selection = selection,
        .executors = executors,
    };
}

fn parseStep(allocator: Allocator, obj: JsonValue, d: D) ParseError!Step {
    if (obj != .object) return d.fail(ParseError.InvalidFieldType, "a step must be a map, not {s}", .{kindName(obj)});

    const has_wait = obj.object.contains("wait_for_signal");
    const has_run = obj.object.contains("run");
    if (has_wait and has_run) return d.fail(ParseError.InvalidFieldType, "a step has \"run\" or \"wait_for_signal\", not both", .{});
    if (has_wait) return parseWaitForSignalStep(allocator, obj, d);
    if (has_run) return parseRunStep(allocator, obj, d);
    return d.fail(ParseError.MissingRequiredField, "a step needs \"run\" or \"wait_for_signal\"", .{});
}

fn parseRunStep(allocator: Allocator, obj: JsonValue, d: D) ParseError!Step {
    try checkKeys(d, obj, &.{ "run", "input_mapping", "retry", "poll", "transitions" });
    const target = try reqString(d, obj, "run");
    try checkName(d, "what a step runs", target);
    if (definition.childVersion(target)) |v| try checkLength(d, "a child workflow's version", v, MAX_VERSION);

    const input_mapping: ?[]u8 = if (try optString(d, obj, "input_mapping")) |m| try dupe(allocator, m) else null;
    errdefer if (input_mapping) |m| allocator.free(m);

    const retry: ?RetryPolicy = if (try optObject(d, obj, "retry")) |r| blk: {
        // A plan's executors each retry by their own policy; a step-level
        // retry on top would run the whole plan again.
        if (mem.startsWith(u8, target, "@plan/")) return d.fail(ParseError.UnknownKey, "a plan step takes no \"retry\"; each executor retries by its own policy", .{});
        const mark = d.push("retry");
        defer d.pop(mark);
        break :blk try parseRetryPolicy(r, d);
    } else null;

    const poll: ?definition.PollConfig = if (try optObject(d, obj, "poll")) |p| blk: {
        const mark = d.push("poll");
        defer d.pop(mark);
        break :blk try parsePollConfig(p, d);
    } else null;

    const transitions = try parseTransitions(allocator, obj, d);
    errdefer freeTransitions(allocator, transitions);

    return .{
        .run = .{
            .target = try dupe(allocator, target),
            .input_mapping = input_mapping,
            .retry = retry,
            .poll = poll,
            .transitions = transitions,
        },
    };
}

fn parseWaitForSignalStep(allocator: Allocator, obj: JsonValue, d: D) ParseError!Step {
    try checkKeys(d, obj, &.{ "wait_for_signal", "transitions" });
    const wait_obj = (try optObject(d, obj, "wait_for_signal")).?;

    const mark = d.push("wait_for_signal");
    try checkKeys(d, wait_obj, &.{ "type", "timeout_ms", "on_timeout" });
    const signal_type = try reqString(d, wait_obj, "type");
    try checkLength(d, "a signal type", signal_type, MAX_SIGNAL_TYPE);
    const timeout_ms = try optAtLeast(d, wait_obj, "timeout_ms", 1);
    const on_timeout: ?[]u8 = if (try optString(d, wait_obj, "on_timeout")) |t| blk: {
        try checkName(d, "a timeout's step or terminal", t);
        break :blk try dupe(allocator, t);
    } else null;
    errdefer if (on_timeout) |t| allocator.free(t);
    d.pop(mark);

    const transitions = try parseTransitions(allocator, obj, d);
    errdefer freeTransitions(allocator, transitions);

    return .{
        .wait_for_signal = .{
            .signal_type = try dupe(allocator, signal_type),
            .timeout_ms = timeout_ms,
            .on_timeout = on_timeout,
            .transitions = transitions,
        },
    };
}

fn freeTransitions(allocator: Allocator, transitions: []Transition) void {
    for (transitions) |*t| t.deinit(allocator);
    allocator.free(transitions);
}

/// `transitions` maps an outcome (any name) to the step or terminal it leads to.
fn parseTransitions(allocator: Allocator, obj: JsonValue, d: D) ParseError![]Transition {
    const trans_obj = try optObject(d, obj, "transitions") orelse return allocator.alloc(Transition, 0) catch ParseError.OutOfMemory;
    const mark = d.push("transitions");
    defer d.pop(mark);

    var transitions: std.ArrayList(Transition) = .empty;
    errdefer {
        for (transitions.items) |*t| t.deinit(allocator);
        transitions.deinit(allocator);
    }

    var iter = trans_obj.object.iterator();
    while (iter.next()) |entry| {
        const outcome = entry.key_ptr.*;
        const target = entry.value_ptr.*;
        if (outcome.len > MAX_OUTCOME_NAME) return d.fail(ParseError.InvalidFieldType, "an outcome a transition follows is at most {d} bytes, not {d}", .{ MAX_OUTCOME_NAME, outcome.len });
        if (target != .string) return wrongKind(d, outcome, "a step or terminal name", target);
        try checkName(d, "a transition's step or terminal", target.string);

        const outcome_d = try dupe(allocator, outcome);
        errdefer allocator.free(outcome_d);
        const target_d = try dupe(allocator, target.string);
        errdefer allocator.free(target_d);
        transitions.append(allocator, .{ .outcome = outcome_d, .target = target_d }) catch return ParseError.OutOfMemory;
    }

    return transitions.toOwnedSlice(allocator) catch ParseError.OutOfMemory;
}

fn parseSteps(allocator: Allocator, root: JsonValue, d: D) ParseError![]NamedStep {
    const steps_obj = try optObject(d, root, "steps") orelse return allocator.alloc(NamedStep, 0) catch ParseError.OutOfMemory;
    const steps_mark = d.push("steps");
    defer d.pop(steps_mark);

    var steps: std.ArrayList(NamedStep) = .empty;
    errdefer {
        for (steps.items) |*s| s.deinit(allocator);
        steps.deinit(allocator);
    }

    var iter = steps_obj.object.iterator();
    while (iter.next()) |entry| {
        const step_name = entry.key_ptr.*;
        try checkName(d, "a step's name", step_name);
        const mark = d.push(step_name);
        defer d.pop(mark);

        var step = try parseStep(allocator, entry.value_ptr.*, d);
        errdefer step.deinit(allocator);
        const name_d = try dupe(allocator, step_name);
        errdefer allocator.free(name_d);
        steps.append(allocator, .{ .name = name_d, .step = step }) catch return ParseError.OutOfMemory;
    }

    return steps.toOwnedSlice(allocator) catch ParseError.OutOfMemory;
}

pub const MAX_TERMINAL_NAME: usize = 256;
/// The longest step, plan or executor name, or `run` target: a run's log
/// keeps these whole (`runs_machine.MAX_NAME`).
pub const MAX_NAME: usize = 1024;

/// The longest signal type, in bytes: a client names one with each signal, as
/// it does a workflow, an action or a group, which stop there too.
pub const MAX_SIGNAL_TYPE: usize = 256;

fn checkName(d: D, what: []const u8, name: []const u8) ParseError!void {
    return checkLength(d, what, name, MAX_NAME);
}

fn checkLength(d: D, what: []const u8, name: []const u8, most: usize) ParseError!void {
    if (name.len > most) return d.fail(ParseError.InvalidFieldType, "{s} is at most {d} bytes, not {d}", .{ what, most, name.len });
}

/// The longest version a definition names, its own or a child's: the longest
/// a step's call carries, so any workflow can be named by a parent.
pub const MAX_VERSION: usize = @import("../protocol/action_entries.zig").MAX_VERSION;

/// The longest input a schedule gives its runs, in bytes: their start must
/// fit one log entry beside its names (`WorkflowHandler.START_LIMIT`).
pub const MAX_SCHEDULE_INPUT: usize = 64_000;

/// Limits on a definition's search attributes. Its record holds each name and
/// path, and a run's holds each name with a value, or `null` where there is no
/// room for one: the names alone must always fit (`runs_machine.zig`).
pub const MAX_SEARCH_ATTRIBUTES: usize = 16;
pub const MAX_SEARCH_ATTRIBUTE_NAME: usize = 64;
pub const MAX_SEARCH_ATTRIBUTE_PATH: usize = 512;

/// The longest outcome a transition follows: the longest a worker can
/// complete a run with, so no branch is out of reach.
pub const MAX_OUTCOME_NAME: usize = @import("../protocol/action_ops.zig").MAX_OUTCOME;

fn parseTerminals(allocator: Allocator, root: JsonValue, d: D) ParseError![]Terminal {
    const terms_obj = try optObject(d, root, "terminals") orelse return allocator.alloc(Terminal, 0) catch ParseError.OutOfMemory;
    const terms_mark = d.push("terminals");
    defer d.pop(terms_mark);

    var terminals: std.ArrayList(Terminal) = .empty;
    errdefer {
        for (terminals.items) |*t| t.deinit(allocator);
        terminals.deinit(allocator);
    }

    var iter = terms_obj.object.iterator();
    while (iter.next()) |entry| {
        const term_name = entry.key_ptr.*;
        const term_obj = entry.value_ptr.*;
        // A terminal's name is the detail of the run's last history event.
        if (term_name.len > MAX_TERMINAL_NAME) return d.fail(ParseError.InvalidFieldType, "a terminal name is at most {d} bytes, not {d}", .{ MAX_TERMINAL_NAME, term_name.len });
        if (term_obj != .object) return wrongKind(d, term_name, "a map", term_obj);

        const mark = d.push(term_name);
        defer d.pop(mark);
        try checkKeys(d, term_obj, &.{"status"});
        const status = try oneOf(types.RunStatus, d, "status", try optString(d, term_obj, "status") orelse "failed", &.{
            .{ "completed", .completed }, .{ "failed", .failed }, .{ "cancelled", .cancelled }, .{ "timed_out", .timed_out },
        }, ParseError.InvalidFieldType);

        const name_d = try dupe(allocator, term_name);
        errdefer allocator.free(name_d);
        terminals.append(allocator, .{ .name = name_d, .status = status }) catch return ParseError.OutOfMemory;
    }

    return terminals.toOwnedSlice(allocator) catch ParseError.OutOfMemory;
}

/// Optional schedule block:
/// ```yaml
/// schedule:
///   cron: "*/5 * * * *"        # or interval: 30000
///   max_concurrent: 1
///   input: '{"mode": "full"}'
///   paused: false
/// ```
fn parseSchedule(allocator: Allocator, root: JsonValue, d: D) ParseError!?ScheduleDef {
    const sched_obj = try optObject(d, root, "schedule") orelse return null;
    const mark = d.push("schedule");
    defer d.pop(mark);
    try checkKeys(d, sched_obj, &.{ "cron", "interval", "max_concurrent", "input", "paused" });

    const cron = try optString(d, sched_obj, "cron");
    const interval = try optAtLeast(d, sched_obj, "interval", 1);
    if ((cron == null) == (interval == null)) return d.fail(ParseError.InvalidFieldType, "a schedule needs exactly one of \"cron\" or \"interval\"", .{});
    const max_concurrent = try optIntAs(u32, d, sched_obj, "max_concurrent") orelse 1;
    const input = try optString(d, sched_obj, "input");
    if (input) |i| try checkLength(d, "a schedule's input", i, MAX_SCHEDULE_INPUT);
    const paused = try optBool(d, sched_obj, "paused") orelse false;

    const cron_d: ?[]u8 = if (cron) |c| try dupe(allocator, c) else null;
    errdefer if (cron_d) |c| allocator.free(c);
    return ScheduleDef{
        .cron_expr = cron_d,
        .interval_ms = interval,
        .max_concurrent = max_concurrent,
        .input = if (input) |inp| try dupe(allocator, inp) else null,
        .paused = paused,
    };
}

/// Longest stream name a trigger may name: a stream's own name limit.
pub const MAX_TRIGGER_STREAM = @import("../protocol/limits.zig").MAX_QUALIFIED_KEY;

/// Optional stream trigger block:
/// ```yaml
/// trigger:
///   stream: "orders"               # source stream (required)
///   namespace: "prod"              # source namespace (optional)
///   batch_size: 1                  # events per workflow run
///   batch_timeout_ms: 5000
/// ```
fn parseTrigger(allocator: Allocator, root: JsonValue, d: D) ParseError!?StreamTriggerDef {
    const trig_obj = try optObject(d, root, "trigger") orelse return null;
    const mark = d.push("trigger");
    defer d.pop(mark);
    // Once accepted and never read: a trigger reads its stream with its own
    // cursor, so neither has anything to set.
    inline for (.{ "consumer_group", "mode" }) |gone| if (trig_obj.object.get(gone) != null)
        return d.fail(ParseError.UnknownKey, "\"{s}\" is not a trigger option: a trigger reads its stream with its own cursor, each event once, in order", .{gone});
    try checkKeys(d, trig_obj, &.{ "stream", "namespace", "batch_size", "batch_timeout_ms" });

    const stream = try reqString(d, trig_obj, "stream");
    if (stream.len == 0) return d.fail(ParseError.InvalidFieldType, "\"stream\" must not be empty", .{});
    // No stream has a longer name; the runs it starts carry it in their key.
    if (stream.len > MAX_TRIGGER_STREAM) return d.fail(ParseError.InvalidFieldType, "a stream name is at most {d} bytes, not {d}", .{ MAX_TRIGGER_STREAM, stream.len });
    const namespace = try optString(d, trig_obj, "namespace");
    const batch_size = try optIntAs(u32, d, trig_obj, "batch_size") orelse 1;
    if (batch_size == 0) return d.fail(ParseError.InvalidFieldType, "\"batch_size\" must be at least 1", .{});
    const batch_timeout_ms = try optIntAs(u32, d, trig_obj, "batch_timeout_ms") orelse 5000;

    var trig = StreamTriggerDef{
        .stream = try dupe(allocator, stream),
        .batch_size = batch_size,
        .batch_timeout_ms = batch_timeout_ms,
    };
    errdefer trig.deinit(allocator);
    if (namespace) |ns| trig.namespace = try dupe(allocator, ns);
    return trig;
}

fn parseBackoff(d: D, obj: JsonValue) ParseError!BackoffType {
    return oneOf(BackoffType, d, "backoff", try optString(d, obj, "backoff") orelse "exponential", &.{
        .{ "constant", .constant },       .{ "linear", .linear },
        .{ "exponential", .exponential }, .{ "exponential_jitter", .exponential_jitter },
    }, ParseError.InvalidBackoffType);
}

fn parseRetryPolicy(obj: JsonValue, d: D) ParseError!RetryPolicy {
    // Refused by name rather than as unknown keys: they read as settings a
    // retry honours, and nothing waits between attempts.
    inline for (.{ "backoff", "initial_delay_ms", "max_delay_ms", "within_ms" }) |key| {
        if (obj.object.get(key) != null)
            return d.fail(ParseError.UnknownKey, "\"retry\" takes no \"{s}\": a retry runs at once after a failure, and delays between retries aren't supported yet (a step's \"poll\" keeps its delays)", .{key});
    }
    try checkKeys(d, obj, &.{"max_attempts"});
    const retries = try optIntAs(u32, d, obj, "max_attempts") orelse 3;
    // Retries run back to back, each a fresh action run, so the count is all
    // that bounds them.
    if (retries > plan_types.MAX_RETRIES)
        return d.fail(ParseError.InvalidFieldType, "\"max_attempts\" is the retries after a failed run, at most {d}, not {d}: they run at once, with no delay", .{ plan_types.MAX_RETRIES, retries });
    return .{ .max_attempts = retries };
}

fn parsePollConfig(obj: JsonValue, d: D) ParseError!definition.PollConfig {
    try checkKeys(d, obj, &.{ "initial_delay_ms", "max_attempts", "base_delay_ms", "max_delay_ms", "backoff" });
    const cfg: definition.PollConfig = .{
        .initial_delay_ms = try optAtLeast(d, obj, "initial_delay_ms", 0) orelse 0,
        .max_attempts = try optIntAs(u32, d, obj, "max_attempts") orelse 10,
        .backoff = try parseBackoff(d, obj),
        .base_delay_ms = try optIntAs(u32, d, obj, "base_delay_ms") orelse 1000,
        .max_delay_ms = try optIntAs(u32, d, obj, "max_delay_ms") orelse 60000,
    };
    // Each poll is an action run and a logged step, so a run's polls are
    // bounded, and only the first may come at once: with every delay 0 a
    // pending action is re-invoked back to back.
    if (cfg.max_attempts < 1 or cfg.max_attempts > definition.MAX_POLL_ATTEMPTS)
        return d.fail(ParseError.InvalidFieldType, "\"max_attempts\" is the polls before the step times out, from 1 to {d}, not {d}", .{ definition.MAX_POLL_ATTEMPTS, cfg.max_attempts });
    if (cfg.base_delay_ms < definition.MIN_POLL_DELAY_MS)
        return d.fail(ParseError.InvalidFieldType, "\"base_delay_ms\" is the delay between polls, at least {d} ms, not {d}", .{ definition.MIN_POLL_DELAY_MS, cfg.base_delay_ms });
    if (cfg.max_delay_ms < cfg.base_delay_ms)
        return d.fail(ParseError.InvalidFieldType, "\"max_delay_ms\" caps the delay between polls, so it is at least \"base_delay_ms\" ({d} ms), not {d}", .{ cfg.base_delay_ms, cfg.max_delay_ms });
    return cfg;
}

// =============================================================================
// Plan Parsers
// =============================================================================

fn parseExecutors(allocator: Allocator, root: JsonValue, d: D) ParseError![]ExecutorConfig {
    const arr = try optArray(d, root, "executors") orelse return missing(d, "executors");
    const list_mark = d.push("executors");
    defer d.pop(list_mark);
    if (arr.len > plan_types.MAX_PLAN_EXECUTORS) return d.fail(ParseError.InvalidFieldType, "a plan lists at most {d} executors, not {d}", .{ plan_types.MAX_PLAN_EXECUTORS, arr.len });

    var executors: std.ArrayList(ExecutorConfig) = .empty;
    errdefer {
        for (executors.items) |*e| e.deinit(allocator);
        executors.deinit(allocator);
    }

    for (arr, 0..) |item, i| {
        const mark = d.pushIndex(i);
        defer d.pop(mark);
        if (item != .object) return d.fail(ParseError.InvalidFieldType, "an executor must be a map, not {s}", .{kindName(item)});
        var exec = try parseExecutorConfig(allocator, item, d);
        errdefer exec.deinit(allocator);
        executors.append(allocator, exec) catch return ParseError.OutOfMemory;
    }

    return executors.toOwnedSlice(allocator) catch ParseError.OutOfMemory;
}

fn parseExecutorConfig(allocator: Allocator, obj: JsonValue, d: D) ParseError!ExecutorConfig {
    try checkKeys(d, obj, &.{ "name", "run", "retry", "breaker" });
    const name = try reqString(d, obj, "name");
    const action = try reqString(d, obj, "run");
    try checkName(d, "an executor's name", name);
    try checkName(d, "what an executor runs", action);

    const retry: ?RetryPolicy = if (try optObject(d, obj, "retry")) |r| blk: {
        const mark = d.push("retry");
        defer d.pop(mark);
        break :blk try parseRetryPolicy(r, d);
    } else null;
    const breaker: ?CircuitBreakerConfig = if (try optObject(d, obj, "breaker")) |b| blk: {
        const mark = d.push("breaker");
        defer d.pop(mark);
        break :blk try parseCircuitBreakerConfig(b, d);
    } else null;

    const name_d = try dupe(allocator, name);
    errdefer allocator.free(name_d);
    return ExecutorConfig{
        .name = name_d,
        .action_name = try dupe(allocator, action),
        .retry = retry,
        .breaker = breaker,
    };
}

fn parseCircuitBreakerConfig(obj: JsonValue, d: D) ParseError!CircuitBreakerConfig {
    try checkKeys(d, obj, &.{ "failure_threshold", "cooldown_ms" });
    // Its defaults are the config's own, so a breaker written with none and
    // one written with the defaults are the same breaker.
    const defaults: CircuitBreakerConfig = .{};
    return .{
        // Compared with a signed count of failures, so it stays in i32 range.
        .failure_threshold = try optIntAs(u31, d, obj, "failure_threshold") orelse defaults.failure_threshold,
        .cooldown_ms = try optAtLeast(d, obj, "cooldown_ms", 1) orelse defaults.cooldown_ms,
    };
}

// =============================================================================
// Tests
// =============================================================================

test "parseWorkflow: basic workflow" {
    const testing = std.testing;
    const allocator = testing.allocator;

    const json =
        \\{
        \\  "kind": "Workflow",
        \\  "name": "process-order",
        \\  "version": "1.0.0",
        \\  "idempotency": "required",
        \\  "start": {
        \\    "run": "@actions/validate-order",
        \\    "transitions": {
        \\      "success": "charge_payment",
        \\      "failure": "flo.Failed"
        \\    }
        \\  },
        \\  "steps": {
        \\    "charge_payment": {
        \\      "run": "@plan/payment-processing",
        \\      "transitions": {
        \\        "success": "flo.Completed",
        \\        "failure": "flo.Failed"
        \\      }
        \\    }
        \\  }
        \\}
    ;

    var def = try parseWorkflow(allocator, json, null);
    defer def.deinit(allocator);

    try testing.expectEqualStrings("process-order", def.name);
    try testing.expectEqualStrings("1.0.0", def.version);
    try testing.expectEqual(IdempotencyMode.required, def.idempotency);
    try testing.expectEqualStrings("@actions/validate-order", def.start.run.target);
    try testing.expectEqual(@as(usize, 2), def.start.run.transitions.len);
    try testing.expectEqual(@as(usize, 1), def.steps.len);
}

// The docs (and BackoffType.fromString) spell the jittered strategy
// "exponential_jitter". parseBackoffStr must honor that spelling in both retry
// and poll configs rather than letting the bare "exp" prefix degrade it to
// plain .exponential.
test "parseWorkflow: exponential_jitter backoff parses to jitter" {
    const testing = std.testing;
    const allocator = testing.allocator;

    const json =
        \\{
        \\  "kind": "Workflow",
        \\  "name": "backoff-test",
        \\  "version": "1.0.0",
        \\  "start": {
        \\    "run": "@actions/x",
        \\    "poll":  { "max_attempts": 3, "backoff": "exponential_jitter", "base_delay_ms": 10 },
        \\    "transitions": { "success": "flo.Completed", "failure": "flo.Failed" }
        \\  }
        \\}
    ;

    var def = try parseWorkflow(allocator, json, null);
    defer def.deinit(allocator);

    try testing.expectEqual(BackoffType.exponential_jitter, def.start.run.poll.?.backoff);
}

test "parseWorkflow: with search attributes" {
    const testing = std.testing;
    const allocator = testing.allocator;

    const json =
        \\{
        \\  "kind": "Workflow",
        \\  "name": "order-flow",
        \\  "version": "1.0.0",
        \\  "search_attributes": [
        \\    {"name": "customer_id", "type": "string", "from": "$.input.customer_id"},
        \\    {"name": "order_amount", "type": "number", "from": "$.input.amount"}
        \\  ],
        \\  "start": {
        \\    "run": "@actions/validate",
        \\    "transitions": {"success": "flo.Completed"}
        \\  }
        \\}
    ;

    var def = try parseWorkflow(allocator, json, null);
    defer def.deinit(allocator);

    try testing.expectEqual(@as(usize, 2), def.search_attributes.len);
    try testing.expectEqualStrings("customer_id", def.search_attributes[0].name);
    try testing.expectEqual(SearchAttrType.string, def.search_attributes[0].attr_type);
    try testing.expectEqualStrings("order_amount", def.search_attributes[1].name);
    try testing.expectEqual(SearchAttrType.number, def.search_attributes[1].attr_type);
}

test "parseWorkflow: with custom terminals" {
    const testing = std.testing;
    const allocator = testing.allocator;

    const json =
        \\{
        \\  "kind": "Workflow",
        \\  "name": "payment-flow",
        \\  "version": "1.0.0",
        \\  "start": {
        \\    "run": "@actions/charge",
        \\    "transitions": {
        \\      "success": "flo.Completed",
        \\      "fraud": "FraudDetected"
        \\    }
        \\  },
        \\  "terminals": {
        \\    "FraudDetected": {"status": "failed"},
        \\    "Refunded": {"status": "cancelled"}
        \\  }
        \\}
    ;

    var def = try parseWorkflow(allocator, json, null);
    defer def.deinit(allocator);

    try testing.expectEqual(@as(usize, 2), def.terminals.len);
}

test "parseWorkflow: YAML with inline plans" {
    const testing = std.testing;
    const allocator = testing.allocator;

    // Test YAML similar to what YamlBuilder produces
    const yaml =
        \\kind: Workflow
        \\name: order-process
        \\version: "1.0.0"
        \\
        \\plans:
        \\  payment:
        \\    selection: health-weighted
        \\    executors:
        \\      - name: stripe
        \\        run: "@actions/charge-stripe"
        \\
        \\start:
        \\  run: "@plan/payment"
        \\  transitions:
        \\    success: flo.Completed
        \\    failure: flo.Failed
    ;

    var def = parseWorkflow(allocator, yaml, null) catch |err| {
        std.debug.print("Parse error: {any}\n", .{err});
        return err;
    };
    defer def.deinit(allocator);

    try testing.expectEqualStrings("order-process", def.name);
    try testing.expectEqualStrings("1.0.0", def.version);
    try testing.expectEqual(@as(usize, 1), def.plans.len);
    try testing.expectEqualStrings("payment", def.plans[0].name);
}

test "parseWorkflow: YAML with schedule block" {
    const testing = std.testing;
    const allocator = testing.allocator;

    const yaml =
        \\kind: Workflow
        \\name: e2e2-scheduled
        \\version: "1.0.0"
        \\
        \\schedule:
        \\  cron: "0 */6 * * *"
        \\  max_concurrent: 1
        \\  input: '{"mode":"full"}'
        \\
        \\start:
        \\  run: "@actions/e2e2-reconcile"
        \\  transitions:
        \\    success: generate-report
        \\    failure: flo.Failed
        \\
        \\steps:
        \\  generate-report:
        \\    run: "@actions/e2e2-report"
        \\    transitions:
        \\      success: flo.Completed
        \\      failure: flo.Failed
    ;

    var def = parseWorkflow(allocator, yaml, null) catch |err| {
        std.debug.print("Parse error: {any}\n", .{err});
        return err;
    };
    defer def.deinit(allocator);

    try testing.expectEqualStrings("e2e2-scheduled", def.name);
    try testing.expectEqualStrings("1.0.0", def.version);
    try testing.expect(def.schedule != null);
    try testing.expectEqualStrings("0 */6 * * *", def.schedule.?.cron_expr.?);
    try testing.expectEqual(@as(u32, 1), def.schedule.?.max_concurrent);
    try testing.expectEqualStrings("{\"mode\":\"full\"}", def.schedule.?.input.?);
}

test "parseWorkflow: YAML with output mapping" {
    const testing = std.testing;
    const allocator = testing.allocator;

    const yaml =
        \\kind: Workflow
        \\name: test-output
        \\version: "1.0.0"
        \\output: '{"order_id": "$.input.orderId", "tracking": "$.steps.ship.output.trackingId"}'
        \\start:
        \\  run: "@actions/ship"
        \\  transitions:
        \\    success: flo.Completed
    ;

    var def = parseWorkflow(allocator, yaml, null) catch |err| {
        std.debug.print("Parse error: {any}\n", .{err});
        return err;
    };
    defer def.deinit(allocator);

    try testing.expectEqualStrings("test-output", def.name);
    try testing.expect(def.output != null);
    // Single-quoted YAML string should be preserved as the inner JSON content
    try testing.expectEqualStrings(
        \\{"order_id": "$.input.orderId", "tracking": "$.steps.ship.output.trackingId"}
    , def.output.?);
}

test "parseWorkflow: YAML with direct step output passthrough" {
    const testing = std.testing;
    const allocator = testing.allocator;

    const yaml =
        \\kind: Workflow
        \\name: audio-pipeline
        \\version: "1.0.0"
        \\output: "$.steps.encode.output"
        \\start:
        \\  run: "@actions/encode"
        \\  transitions:
        \\    success: flo.Completed
    ;

    var def = parseWorkflow(allocator, yaml, null) catch |err| {
        std.debug.print("Parse error: {any}\n", .{err});
        return err;
    };
    defer def.deinit(allocator);

    try testing.expectEqualStrings("audio-pipeline", def.name);
    try testing.expect(def.output != null);
    try testing.expectEqualStrings("$.steps.encode.output", def.output.?);
}

test "parseWorkflow: a count or delay that doesn't fit its field is refused" {
    const testing = std.testing;
    const allocator = testing.allocator;
    for ([_][]const u8{
        "\"retry\": { \"max_attempts\": -1 }",
        "\"poll\": { \"max_attempts\": 5000000000 }",
        "\"poll\": { \"base_delay_ms\": -1 }",
    }) |field| {
        const json = try std.fmt.allocPrint(allocator,
            \\{{ "kind": "Workflow", "name": "w", "version": "1",
            \\  "start": {{ "run": "@actions/x", {s},
            \\    "transitions": {{ "success": "flo.Completed", "failure": "flo.Failed" }} }} }}
        , .{field});
        defer allocator.free(json);
        try testing.expectError(ParseError.InvalidFieldType, parseWorkflow(allocator, json, null));
    }
}

/// The diagnostic a definition is refused with.
fn expectRefused(content: []const u8, expected: ParseError, message: []const u8) !void {
    var diag: Diagnostic = .{};
    try std.testing.expectError(expected, parseWorkflow(std.testing.allocator, content, &diag));
    try std.testing.expectEqualStrings(message, diag.message());
}

fn wrap(comptime start_extra: []const u8, comptime top_extra: []const u8) []const u8 {
    return
    \\{ "kind": "Workflow", "name": "w", "version": "1",
    ++ top_extra ++
        \\  "start": { "run": "@actions/x",
    ++ start_extra ++
        \\    "transitions": { "success": "flo.Completed" } } }
    ;
}

test "parseWorkflow: an unknown key is refused by name and place" {
    try expectRefused(wrap("", "\"trasitions\": {},"), ParseError.UnknownKey, "unknown key \"trasitions\" at the top level");
    try expectRefused(wrap("\"transition\": {},", ""), ParseError.UnknownKey, "unknown key \"transition\" at start");
    try expectRefused(wrap("\"retry\": { \"max\": 3 },", ""), ParseError.UnknownKey, "unknown key \"max\" at start.retry");
    try expectRefused(wrap("\"poll\": { \"maxAttempts\": 3 },", ""), ParseError.UnknownKey, "unknown key \"maxAttempts\" at start.poll");
    try expectRefused(wrap("\"inputMapping\": \"{}\",", ""), ParseError.UnknownKey, "unknown key \"inputMapping\" at start");
    try expectRefused(wrap("", "\"steps\": { \"b\": { \"wait_for_signal\": { \"type\": \"go\", \"timeoutMs\": 5 } } },"), ParseError.UnknownKey, "unknown key \"timeoutMs\" at steps.b.wait_for_signal");
    try expectRefused(wrap("", "\"trigger\": { \"stream\": \"s\", \"consumerGroup\": \"g\" },"), ParseError.UnknownKey, "unknown key \"consumerGroup\" at trigger");
    try expectRefused(wrap("", "\"search_attributes\": [ { \"name\": \"a\", \"from\": \"$.input.a\", \"kind\": \"string\" } ],"), ParseError.UnknownKey, "unknown key \"kind\" at search_attributes[0]");
    try expectRefused(wrap("",
        \\"plans": { "p": { "executors": [ { "name": "e", "run": "@actions/e", "breaker": { "cooldownMs": 1 } } ] } },
    ), ParseError.UnknownKey, "unknown key \"cooldownMs\" at plans.p.executors[0].breaker");
    try expectRefused(wrap("", "\"terminals\": { \"T\": { \"status\": \"failed\", \"code\": 1 } },"), ParseError.UnknownKey, "unknown key \"code\" at terminals.T");
}

test "parseWorkflow: a breaker threshold past what a failure count holds is refused" {
    try expectRefused(wrap("",
        \\"plans": { "p": { "executors": [ { "name": "e", "run": "@actions/e", "breaker": { "failure_threshold": 3000000000 } } ] } },
    ), ParseError.InvalidFieldType, "\"failure_threshold\" must be from 0 to 2147483647, not 3000000000 at plans.p.executors[0].breaker");
}

test "parseWorkflow: a plan listing more executors than one pass tries is refused" {
    const one = "{ \"name\": \"e\", \"run\": \"@actions/e\" },";
    const many = comptime stdx.repeat(one, plan_types.MAX_PLAN_EXECUTORS) ++ "{ \"name\": \"e\", \"run\": \"@actions/e\" }";
    try expectRefused(wrap("", "\"plans\": { \"p\": { \"executors\": [ " ++ many ++ " ] } },"), ParseError.InvalidFieldType, "a plan lists at most 32 executors, not 33 at plans.p.executors");
}

test "parseWorkflow: a retry on a plan step is refused" {
    try expectRefused(
        \\{ "kind": "Workflow", "name": "w", "version": "1",
        \\  "plans": { "p": { "executors": [ { "name": "e", "run": "@actions/e", "retry": { "max_attempts": 2 } } ] } },
        \\  "start": { "run": "@plan/p", "retry": { "max_attempts": 3 }, "transitions": { "success": "flo.Completed" } } }
    , ParseError.UnknownKey, "a plan step takes no \"retry\"; each executor retries by its own policy at start");
}

test "parseWorkflow: a trigger's consumer_group or mode is refused, naming why" {
    const why = " is not a trigger option: a trigger reads its stream with its own cursor, each event once, in order at trigger";
    try expectRefused(wrap("", "\"trigger\": { \"stream\": \"s\", \"consumer_group\": \"g\" },"), ParseError.UnknownKey, "\"consumer_group\"" ++ why);
    try expectRefused(wrap("", "\"trigger\": { \"stream\": \"s\", \"mode\": \"exclusive\" },"), ParseError.UnknownKey, "\"mode\"" ++ why);
}

test "parseWorkflow: a trigger naming a stream longer than any stream is refused" {
    const name = comptime stdx.repeat("s", (MAX_TRIGGER_STREAM + 1));
    try expectRefused(wrap("", "\"trigger\": { \"stream\": \"" ++ name ++ "\" },"), ParseError.InvalidFieldType, std.fmt.comptimePrint("a stream name is at most {d} bytes, not {d} at trigger", .{ MAX_TRIGGER_STREAM, MAX_TRIGGER_STREAM + 1 }));
}

test "parseWorkflow: a transition's outcome longer than a worker can complete with is refused" {
    const name = comptime stdx.repeat("o", (MAX_OUTCOME_NAME + 1));
    try expectRefused("{ \"kind\": \"Workflow\", \"name\": \"w\", \"version\": \"1\", \"start\": { \"run\": \"@actions/x\", \"transitions\": { \"" ++ name ++ "\": \"flo.Completed\" } } }", ParseError.InvalidFieldType, "an outcome a transition follows is at most 256 bytes, not 257 at start.transitions");
}

test "parseWorkflow: a terminal name past its limit is refused" {
    const name = comptime stdx.repeat("T", (MAX_TERMINAL_NAME + 1));
    try expectRefused(wrap("", "\"terminals\": { \"" ++ name ++ "\": { \"status\": \"cancelled\" } },"), ParseError.InvalidFieldType, "a terminal name is at most 256 bytes, not 257 at terminals");
}

test "parseWorkflow: a value of the wrong kind is refused, not defaulted" {
    try expectRefused(wrap("\"retry\": \"3\",", ""), ParseError.InvalidFieldType, "\"retry\" must be a map, not a string at start");
    try expectRefused(wrap("\"retry\": { \"max_attempts\": \"3\" },", ""), ParseError.InvalidFieldType, "\"max_attempts\" must be an integer, not a string at start.retry");
    try expectRefused(wrap("", "\"steps\": { \"b\": \"oops\" },"), ParseError.InvalidFieldType, "a step must be a map, not a string at steps.b");
    try expectRefused(
        \\{ "kind": "Workflow", "name": "w", "version": "1",
        \\  "start": { "run": "@actions/x", "transitions": { "success": 3 } } }
    , ParseError.InvalidFieldType, "\"success\" must be a step or terminal name, not an integer at start.transitions");
    try expectRefused(wrap("", "\"search_attributes\": [ \"a\" ],"), ParseError.InvalidFieldType, "a search attribute must be a map, not a string at search_attributes[0]");
}

test "parseWorkflow: a retry delay is refused by name, on a step and on an executor" {
    const msg = "a retry runs at once after a failure, and delays between retries aren't supported yet (a step's \"poll\" keeps its delays)";
    try expectRefused(wrap("\"retry\": { \"max_attempts\": 2, \"backoff\": \"constant\" },", ""), ParseError.UnknownKey, "\"retry\" takes no \"backoff\": " ++ msg ++ " at start.retry");
    try expectRefused(wrap("\"retry\": { \"initial_delay_ms\": 10 },", ""), ParseError.UnknownKey, "\"retry\" takes no \"initial_delay_ms\": " ++ msg ++ " at start.retry");
    try expectRefused(wrap("\"retry\": { \"max_delay_ms\": 10 },", ""), ParseError.UnknownKey, "\"retry\" takes no \"max_delay_ms\": " ++ msg ++ " at start.retry");
    try expectRefused(wrap("\"retry\": { \"within_ms\": 10 },", ""), ParseError.UnknownKey, "\"retry\" takes no \"within_ms\": " ++ msg ++ " at start.retry");
    try expectRefused(wrap("",
        \\"plans": { "p": { "executors": [ { "name": "e", "run": "@actions/e", "retry": { "max_attempts": 2, "initial_delay_ms": 10 } } ] } },
    ), ParseError.UnknownKey, "\"retry\" takes no \"initial_delay_ms\": " ++ msg ++ " at plans.p.executors[0].retry");
}

test "parseWorkflow: a retry count past MAX_RETRIES is refused, on a step and on an executor" {
    const msg = "\"max_attempts\" is the retries after a failed run, at most 100, not 101: they run at once, with no delay";
    try expectRefused(wrap("\"retry\": { \"max_attempts\": 101 },", ""), ParseError.InvalidFieldType, msg ++ " at start.retry");
    try expectRefused(wrap("",
        \\"plans": { "p": { "executors": [ { "name": "e", "run": "@actions/e", "retry": { "max_attempts": 101 } } ] } },
    ), ParseError.InvalidFieldType, msg ++ " at plans.p.executors[0].retry");
    var def = try parseWorkflow(std.testing.allocator, wrap("\"retry\": { \"max_attempts\": 100 },", ""), null);
    def.deinit(std.testing.allocator);
}

test "parseWorkflow: a poll's count is from 1 to MAX_POLL_ATTEMPTS, and its delays can't all be 0" {
    const count = "\"max_attempts\" is the polls before the step times out, from 1 to 1000, not ";
    try expectRefused(wrap("\"poll\": { \"max_attempts\": 0 },", ""), ParseError.InvalidFieldType, count ++ "0 at start.poll");
    try expectRefused(wrap("\"poll\": { \"max_attempts\": 1001 },", ""), ParseError.InvalidFieldType, count ++ "1001 at start.poll");
    const base = "\"base_delay_ms\" is the delay between polls, at least 10 ms, not ";
    try expectRefused(wrap("\"poll\": { \"base_delay_ms\": 0 },", ""), ParseError.InvalidFieldType, base ++ "0 at start.poll");
    try expectRefused(wrap("\"poll\": { \"base_delay_ms\": 9 },", ""), ParseError.InvalidFieldType, base ++ "9 at start.poll");
    // A cap below the base would make every delay the cap, 0 included.
    const cap = "\"max_delay_ms\" caps the delay between polls, so it is at least \"base_delay_ms\" (50 ms), not ";
    try expectRefused(wrap("\"poll\": { \"base_delay_ms\": 50, \"max_delay_ms\": 0 },", ""), ParseError.InvalidFieldType, cap ++ "0 at start.poll");
    try expectRefused(wrap("\"poll\": { \"base_delay_ms\": 50, \"max_delay_ms\": 49 },", ""), ParseError.InvalidFieldType, cap ++ "49 at start.poll");
    // The bounds themselves, an immediate first poll, and the defaults parse.
    for ([_][]const u8{
        wrap("\"poll\": { \"max_attempts\": 1000, \"initial_delay_ms\": 0, \"base_delay_ms\": 10, \"max_delay_ms\": 10 },", ""),
        wrap("\"poll\": { \"max_attempts\": 1 },", ""),
        wrap("\"poll\": { \"base_delay_ms\": 50, \"max_delay_ms\": 50 },", ""),
        wrap("\"poll\": {},", ""),
    }) |json| {
        var def = try parseWorkflow(std.testing.allocator, json, null);
        def.deinit(std.testing.allocator);
    }
}

test "parseWorkflow: a breaker given only a threshold cools down for the default 60 s" {
    var def = try parseWorkflow(std.testing.allocator, wrap("",
        \\"plans": { "p": { "selection": "health-weighted", "executors": [ { "name": "e", "run": "@actions/e", "breaker": { "failure_threshold": 3 } } ] } },
    ), null);
    defer def.deinit(std.testing.allocator);
    const b = def.plans[0].executors[0].breaker.?;
    try std.testing.expectEqual(@as(u32, 3), b.failure_threshold);
    try std.testing.expectEqual(@as(i64, 60000), b.cooldown_ms);
    try std.testing.expectEqual(@as(i64, 60000), (plan_types.CircuitBreakerConfig{}).cooldown_ms);
}

test "parseWorkflow: an unknown enum value is refused, not defaulted" {
    try expectRefused(wrap("\"poll\": { \"backoff\": \"exp-jitter-200ms\" },", ""), ParseError.InvalidBackoffType, "\"backoff\" must be one of constant|linear|exponential|exponential_jitter, not \"exp-jitter-200ms\" at start.poll");
    try expectRefused(wrap("", "\"terminals\": { \"T\": { \"status\": \"done\" } },"), ParseError.InvalidFieldType, "\"status\" must be one of completed|failed|cancelled|timed_out, not \"done\" at terminals.T");
    try expectRefused(wrap("",
        \\"plans": { "p": { "selection": "round_robin", "executors": [ { "name": "e", "run": "@actions/e" } ] } },
    ), ParseError.InvalidSelectionStrategy, "\"selection\" must be one of static-order|round-robin|random|health-weighted, not \"round_robin\" at plans.p");
}

test "parseWorkflow: a plan option nothing enforces is refused by name" {
    // Each was once parsed and never read: refused, so a plan doesn't seem
    // to do what it can't.
    try expectRefused(wrap("",
        \\"plans": { "p": { "executors": [ { "name": "e", "run": "@actions/e", "priority": 1 } ] } },
    ), ParseError.UnknownKey, "unknown key \"priority\" at plans.p.executors[0]");
    try expectRefused(wrap("",
        \\"plans": { "p": { "executors": [ { "name": "e", "run": "@actions/e", "tracking": { "mode": "async" } } ] } },
    ), ParseError.UnknownKey, "unknown key \"tracking\" at plans.p.executors[0]");
    try expectRefused(wrap("",
        \\"plans": { "p": { "executors": [ { "name": "e", "run": "@actions/e", "rate_limit": { "max_per_second": 5 } } ] } },
    ), ParseError.UnknownKey, "unknown key \"rate_limit\" at plans.p.executors[0]");
    try expectRefused(wrap("",
        \\"plans": { "p": { "executors": [ { "name": "e", "run": "@actions/e", "breaker": { "half_open_max_calls": 2 } } ] } },
    ), ParseError.UnknownKey, "unknown key \"half_open_max_calls\" at plans.p.executors[0].breaker");
    for ([_][]const u8{ "errors", "health", "cache", "fallback" }) |key| {
        var jb: [256]u8 = undefined;
        var mb: [128]u8 = undefined;
        try expectRefused(try std.fmt.bufPrint(&jb,
            \\{{ "kind": "Workflow", "name": "w", "version": "1", "start": {{ "run": "@plan/p", "transitions": {{}} }},
            \\  "plans": {{ "p": {{ "executors": [ {{ "name": "e", "run": "@actions/e" }} ], "{s}": {{}} }} }} }}
        , .{key}), ParseError.UnknownKey, try std.fmt.bufPrint(&mb, "unknown key \"{s}\" at plans.p", .{key}));
    }
}

test "parseWorkflow: a breaker written with no settings is one written with the defaults" {
    const allocator = std.testing.allocator;
    var def = try parseWorkflow(allocator,
        \\{ "kind": "Workflow", "name": "w", "version": "1", "start": { "run": "@plan/p", "transitions": {} },
        \\  "plans": { "p": { "executors": [ { "name": "e", "run": "@actions/e", "breaker": {} } ] } } }
    , null);
    defer def.deinit(allocator);
    const defaults: CircuitBreakerConfig = .{};
    try std.testing.expectEqual(defaults, def.plans[0].executors[0].breaker.?);
}

test "parseWorkflow: a required key that was silently optional is required" {
    try expectRefused(wrap("", "\"search_attributes\": [ { \"name\": \"a\" } ],"), ParseError.MissingRequiredField, "missing required key \"from\" at search_attributes[0]");
    try expectRefused(
        \\{ "kind": "Workflow", "name": "w", "version": "1", "start": { "transitions": {} } }
    , ParseError.MissingRequiredField, "a step needs \"run\" or \"wait_for_signal\" at start");
}

test "parseWorkflow: a duplicated key is refused by name, in JSON and YAML" {
    try expectRefused(
        \\{ "kind": "Workflow", "name": "w", "version": "1",
        \\  "start": { "run": "@actions/x", "run": "@actions/y", "transitions": {} } }
    , ParseError.DuplicateKey, "key \"run\" appears twice at start");
    try expectRefused(
        \\kind: Workflow
        \\name: w
        \\version: "1"
        \\start:
        \\  run: "@actions/x"
        \\  transitions:
        \\    success: flo.Completed
        \\    success: flo.Failed
    , ParseError.DuplicateKey, "key \"success\" appears twice at start.transitions");
}

test "parseWorkflow: snake_case keys parse" {
    const allocator = std.testing.allocator;
    var diag: Diagnostic = .{};
    var def = parseWorkflow(allocator,
        \\kind: Workflow
        \\name: all-keys
        \\version: "1"
        \\search_attributes:
        \\  - name: customer
        \\    from: $.input.customer
        \\trigger:
        \\  stream: orders
        \\  batch_size: 2
        \\  batch_timeout_ms: 100
        \\plans:
        \\  pay:
        \\    selection: round-robin
        \\    executors:
        \\      - name: a
        \\        run: "@actions/a"
        \\        breaker:
        \\          failure_threshold: 3
        \\          cooldown_ms: 100
        \\start:
        \\  run: "@plan/pay"
        \\  input_mapping: '{"a": "$.input.a"}'
        \\  poll:
        \\    initial_delay_ms: 0
        \\    max_attempts: 2
        \\    base_delay_ms: 10
        \\    max_delay_ms: 20
        \\  transitions:
        \\    success: wait
        \\steps:
        \\  wait:
        \\    wait_for_signal:
        \\      type: approval
        \\      timeout_ms: 1000
        \\      on_timeout: flo.Failed
        \\    transitions:
        \\      success: flo.Completed
    , &diag) catch |err| {
        std.debug.print("refused: {s}\n", .{diag.message()});
        return err;
    };
    defer def.deinit(allocator);
    try std.testing.expectEqualStrings("{\"a\": \"$.input.a\"}", def.start.run.input_mapping.?);
    try std.testing.expectEqual(@as(u32, 2), def.start.run.poll.?.max_attempts);
    try std.testing.expectEqual(@as(?i64, 1000), def.steps[0].step.wait_for_signal.timeout_ms);
    try std.testing.expectEqual(@as(i64, 100), def.plans[0].executors[0].breaker.?.cooldown_ms);
}

test "parseWorkflow: a negative or zero duration is refused" {
    try expectRefused(wrap("\"poll\": { \"initial_delay_ms\": -1 },", ""), ParseError.InvalidFieldType, "\"initial_delay_ms\" must be at least 0, not -1 at start.poll");
    try expectRefused(wrap("", "\"steps\": { \"b\": { \"wait_for_signal\": { \"type\": \"go\", \"timeout_ms\": 0 } } },"), ParseError.InvalidFieldType, "\"timeout_ms\" must be at least 1, not 0 at steps.b.wait_for_signal");
    try expectRefused(wrap("", "\"schedule\": { \"interval\": -5 },"), ParseError.InvalidFieldType, "\"interval\" must be at least 1, not -5 at schedule");
    try expectRefused(wrap("",
        \\"plans": { "p": { "executors": [ { "name": "e", "run": "@actions/e", "breaker": { "cooldown_ms": -1 } } ] } },
    ), ParseError.InvalidFieldType, "\"cooldown_ms\" must be at least 1, not -1 at plans.p.executors[0].breaker");
}

test "parseWorkflow: a version longer than a call carries is refused, the workflow's own or a child's" {
    const testing = std.testing;
    const allocator = testing.allocator;
    for ([_]usize{ MAX_VERSION, MAX_VERSION + 1 }) |len| {
        const version = try allocator.alloc(u8, len);
        defer allocator.free(version);
        @memset(version, '1');
        const json = try std.fmt.allocPrint(allocator, "{{\"kind\":\"Workflow\",\"name\":\"wf\",\"version\":\"{s}\",\"start\":{{\"run\":\"@actions/a\",\"transitions\":{{\"success\":\"flo.Completed\",\"failure\":\"flo.Failed\"}}}}}}", .{version});
        defer allocator.free(json);
        var diag: Diagnostic = .{};
        if (len == MAX_VERSION) {
            var def = try parseWorkflow(allocator, json, &diag);
            defer def.deinit(allocator);
            try testing.expectEqual(len, def.version.len);
        } else try testing.expectError(ParseError.InvalidFieldType, parseWorkflow(allocator, json, &diag));
    }
    try testing.expectEqual(@as(usize, 128), MAX_VERSION);
    const run = "{\"kind\":\"Workflow\",\"name\":\"wf\",\"version\":\"1\",\"start\":{\"run\":\"@workflow/kid:";
    const rest = "\",\"transitions\":{\"success\":\"flo.Completed\",\"failure\":\"flo.Failed\"}}}";
    var def = try parseWorkflow(allocator, run ++ @as([MAX_VERSION]u8, @splat('1')) ++ rest, null);
    def.deinit(allocator);
    try expectRefused(run ++ @as([MAX_VERSION + 1]u8, @splat('1')) ++ rest, ParseError.InvalidFieldType, "a child workflow's version is at most 128 bytes, not 129 at start");
}

test "parseWorkflow: a schedule's input longer than its runs' start holds is refused" {
    const allocator = std.testing.allocator;
    const head = "\"schedule\": { \"interval\": 1000, \"input\": \"";
    var def = try parseWorkflow(allocator, wrap("", head ++ @as([MAX_SCHEDULE_INPUT]u8, @splat('x')) ++ "\" },"), null);
    defer def.deinit(allocator);
    try std.testing.expectEqual(MAX_SCHEDULE_INPUT, def.schedule.?.input.?.len);
    try expectRefused(wrap("", head ++ @as([MAX_SCHEDULE_INPUT + 1]u8, @splat('x')) ++ "\" },"), ParseError.InvalidFieldType, "a schedule's input is at most 64000 bytes, not 64001 at schedule");
}

fn parseAndFree(allocator: Allocator, content: []const u8) !void {
    var def = try parseWorkflow(allocator, content, null);
    def.deinit(allocator);
}

test "parser: whichever allocation fails, a definition says it is out of memory and leaks nothing" {
    const head = "{\"kind\":\"Workflow\",\"name\":\"w\",\"version\":\"1.0.0\",\"description\":\"d\",\"output\":\"$.input\"," ++
        "\"search_attributes\":[{\"name\":\"n\",\"from\":\"$.input.n\"}]," ++
        "\"plans\":{\"p\":{\"executors\":[{\"name\":\"x\",\"run\":\"@actions/a\"},{\"name\":\"y\",\"run\":\"@actions/a\"}]},\"q\":{\"executors\":[{\"name\":\"x\",\"run\":\"@actions/a\"}]}}," ++
        "\"start\":{\"run\":\"@plan/p\",\"transitions\":{\"success\":\"hold\",\"failure\":\"dropped\"}}," ++
        "\"steps\":{\"hold\":{\"wait_for_signal\":{\"type\":\"go\",\"timeout_ms\":5,\"on_timeout\":\"last\"},\"transitions\":{\"success\":\"last\"}}," ++
        "\"last\":{\"run\":\"@plan/q\",\"input_mapping\":\"{}\",\"transitions\":{\"success\":\"shipped\",\"failure\":\"dropped\"}}}," ++
        "\"terminals\":{\"shipped\":{\"status\":\"completed\"},\"dropped\":{\"status\":\"failed\"}},";
    for ([_][]const u8{
        head ++ "\"trigger\":{\"stream\":\"ev\"}}",
        head ++ "\"schedule\":{\"cron\":\"* * * * *\",\"input\":\"{}\"}}",
    }) |content| try std.testing.checkAllAllocationFailures(std.testing.allocator, parseAndFree, .{content});
}

test "parser: lap_rate and max_steps out of range are refused by name; in range they are kept" {
    try expectRefused(wrap("", "\"lap_rate\": 15,"), ParseError.InvalidFieldType, "\"lap_rate\" must be at least 16, not 15 at the top level");
    try expectRefused(wrap("", "\"lap_rate\": 65536,"), ParseError.InvalidFieldType, "\"lap_rate\" must be at most 65535, not 65536 at the top level");
    try expectRefused(wrap("", "\"max_steps\": 0,"), ParseError.InvalidFieldType, "\"max_steps\" must be at least 1, not 0 at the top level");
    var def = try parseWorkflow(std.testing.allocator, wrap("", "\"lap_rate\": 65535, \"max_steps\": 5,"), null);
    defer def.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(?u32, 65535), def.lap_rate);
    try std.testing.expectEqual(@as(?u64, 5), def.max_steps);
    var none = try parseWorkflow(std.testing.allocator, wrap("", ""), null);
    defer none.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(?u32, null), none.lap_rate);
    try std.testing.expectEqual(@as(?u64, null), none.max_steps);
}

/// A definition whose search attributes are `attrs`, JSON; the caller frees it.
fn withAttributes(a: Allocator, attrs: []const u8) ![]const u8 {
    return std.fmt.allocPrint(a, "{{\"kind\":\"Workflow\",\"name\":\"w\",\"version\":\"1\",\"search_attributes\":[{s}],\"start\":{{\"run\":\"@actions/x\",\"transitions\":{{\"success\":\"flo.Completed\"}}}}}}", .{attrs});
}

test "parseWorkflow: at most 16 search attributes" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var list: []const u8 = "";
    for (0..MAX_SEARCH_ATTRIBUTES) |i| list = try std.fmt.allocPrint(a, "{s}{s}{{\"name\":\"n{d}\",\"from\":\"$.input\"}}", .{ list, if (i == 0) "" else ",", i });
    const def = try parseWorkflow(a, try withAttributes(a, list), null);
    try std.testing.expectEqual(MAX_SEARCH_ATTRIBUTES, def.search_attributes.len);
    list = try std.fmt.allocPrint(a, "{s},{{\"name\":\"last\",\"from\":\"$.input\"}}", .{list});
    try expectRefused(try withAttributes(a, list), ParseError.InvalidFieldType, "a workflow has at most 16 search attributes at search_attributes[16]");
}

test "parseWorkflow: a search attribute's name and path are held to their bounds" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const n65: [65]u8 = @splat('n');
    const p513 = "$.input." ++ @as([505]u8, @splat('p'));
    const Case = struct { name: []const u8, from: []const u8, refused: ?[]const u8 };
    for ([_]Case{
        .{ .name = n65[0..64], .from = p513[0..512], .refused = null },
        .{ .name = &n65, .from = "$.input", .refused = "a search attribute's name is 1 to 64 bytes, not 65" },
        .{ .name = "", .from = "$.input", .refused = "a search attribute's name is 1 to 64 bytes, not 0" },
        .{ .name = "a\\nb", .from = "$.input", .refused = "a search attribute's name can't have a control character" },
        .{ .name = "a", .from = p513, .refused = "a search attribute's path is at most 512 bytes, not 513" },
        .{ .name = "a", .from = "$.flo.run_id", .refused = null },
        .{ .name = "a", .from = "$.flo.timestamp", .refused = null },
        .{ .name = "a", .from = "$.steps.s.output", .refused = "search attribute \"a\" can read only $.input, a field of it, $.flo.run_id or $.flo.timestamp, not \"$.steps.s.output\"" },
        .{ .name = "a", .from = "input.k", .refused = "search attribute \"a\" can read only $.input, a field of it, $.flo.run_id or $.flo.timestamp, not \"input.k\"" },
    }) |c| {
        errdefer std.debug.print("name {s}, from {s}\n", .{ c.name, c.from });
        const text = try withAttributes(a, try std.fmt.allocPrint(a, "{{\"name\":\"{s}\",\"from\":\"{s}\"}}", .{ c.name, c.from }));
        if (c.refused) |why| {
            try expectRefused(text, ParseError.InvalidFieldType, try std.fmt.allocPrint(a, "{s} at search_attributes[0]", .{why}));
        } else _ = try parseWorkflow(a, text, null);
    }
    try expectRefused(try withAttributes(a, "{\"name\":\"a\",\"from\":\"$.input\"},{\"name\":\"a\",\"from\":\"$.input.k\"}"), ParseError.InvalidFieldType, "two search attributes are named \"a\" at search_attributes[1]");
}

test "parser: a name a run's log couldn't keep whole is refused, and one at the bound isn't" {
    const at = comptime @import("stdx").repeat("n", MAX_NAME);
    const past = at ++ "n";
    const Case = struct { what: []const u8, def: []const u8 };
    const cases = struct {
        fn with(comptime n: []const u8) [6]Case {
            const head = "{\"kind\":\"Workflow\",\"name\":\"w\",\"version\":\"1\",";
            const end = "\"transitions\":{\"success\":\"flo.Completed\"}}";
            const start = "\"start\":{\"run\":\"@actions/a\"," ++ end;
            const wait = "\"start\":{\"wait_for_signal\":{\"timeout_ms\":5,";
            return .{
                .{ .what = "a step's name", .def = head ++ start ++ ",\"steps\":{\"" ++ n ++ "\":{\"run\":\"@actions/a\"," ++ end ++ "}}" },
                .{ .what = "what a step runs", .def = head ++ "\"start\":{\"run\":\"" ++ n ++ "\"," ++ end ++ "}" },
                .{ .what = "a transition's step or terminal", .def = head ++ "\"start\":{\"run\":\"@actions/a\",\"transitions\":{\"success\":\"" ++ n ++ "\"}}}" },
                .{ .what = "a timeout's step or terminal", .def = head ++ wait ++ "\"type\":\"t\",\"on_timeout\":\"" ++ n ++ "\"}," ++ end ++ "}" },
                .{ .what = "a plan's name", .def = head ++ start ++ ",\"plans\":{\"" ++ n ++ "\":{\"executors\":[{\"name\":\"e\",\"run\":\"@actions/a\"}]}}}" },
                .{ .what = "an executor's name", .def = head ++ start ++ ",\"plans\":{\"p\":{\"executors\":[{\"name\":\"" ++ n ++ "\",\"run\":\"@actions/a\"}]}}}" },
            };
        }
    };
    for (comptime cases.with(at), comptime cases.with(past)) |ok, bad| {
        errdefer std.debug.print("{s}\n", .{ok.what});
        var diag: Diagnostic = .{};
        var def = try parseWorkflow(std.testing.allocator, ok.def, &diag);
        def.deinit(std.testing.allocator);
        try std.testing.expectError(ParseError.InvalidFieldType, parseWorkflow(std.testing.allocator, bad.def, &diag));
        try std.testing.expect(std.mem.startsWith(u8, diag.message(), bad.what));
        try std.testing.expect(std.mem.indexOf(u8, diag.message(), "is at most 1024 bytes, not 1025") != null);
    }
}

test "parser: a signal type is at most 256 bytes, counted in bytes" {
    const repeat = @import("stdx").repeat;
    const S = struct {
        fn def(comptime signal_type: []const u8) []const u8 {
            return "{\"kind\":\"Workflow\",\"name\":\"w\",\"version\":\"1\",\"start\":{\"wait_for_signal\":{\"type\":\"" ++ signal_type ++ "\"},\"transitions\":{\"success\":\"flo.Completed\"}}}";
        }
    };
    inline for (.{ comptime repeat("s", 256), comptime repeat("\u{e9}", 128) }) |ok| {
        var def = try parseWorkflow(std.testing.allocator, comptime S.def(ok), null);
        defer def.deinit(std.testing.allocator);
        try std.testing.expectEqualStrings(ok, def.start.wait_for_signal.signal_type);
    }
    inline for (.{ .{ comptime repeat("s", 257), "257" }, .{ comptime repeat("\u{e9}", 129), "258" } }) |bad| {
        var diag: Diagnostic = .{};
        try std.testing.expectError(ParseError.InvalidFieldType, parseWorkflow(std.testing.allocator, comptime S.def(bad[0]), &diag));
        try std.testing.expect(std.mem.startsWith(u8, diag.message(), "a signal type is at most 256 bytes, not " ++ bad[1]));
    }
}

test "parseWorkflow: only a trigger names another namespace; a step, what it runs and a plan can't" {
    const testing = std.testing;
    const run = "{\"kind\":\"Workflow\",\"name\":\"w\",\"version\":\"1\",";
    const start = "\"start\":{\"run\":\"@workflow/kid\",\"transitions\":{\"success\":\"flo.Completed\"}}}";
    inline for (.{ .{ "", null }, .{ "\"trigger\":{\"stream\":\"s\"},", null }, .{ "\"trigger\":{\"stream\":\"s\",\"namespace\":\"\"},", null }, .{ "\"trigger\":{\"stream\":\"s\",\"namespace\":\"team-b\"},", "team-b" } }) |c| {
        var def = try parseWorkflow(testing.allocator, run ++ c[0] ++ start, null);
        defer def.deinit(testing.allocator);
        try testing.expectEqualDeep(@as(?[]const u8, c[1]), def.otherNamespace());
    }
    const ns = "\"namespace\":\"team-b\",";
    inline for (.{
        run ++ ns ++ start,
        run ++ "\"start\":{" ++ ns ++ "\"run\":\"@workflow/kid\",\"transitions\":{\"success\":\"flo.Completed\"}}}",
        run ++ "\"start\":{" ++ ns ++ "\"run\":\"@actions/a\",\"transitions\":{\"success\":\"flo.Completed\"}}}",
        run ++ "\"start\":{" ++ ns ++ "\"wait_for_signal\":{\"type\":\"go\"},\"transitions\":{\"success\":\"flo.Completed\"}}}",
        run ++ "\"steps\":{\"next\":{" ++ ns ++ "\"run\":\"@workflow/kid\",\"transitions\":{\"success\":\"flo.Completed\"}}}," ++ start,
        run ++ "\"plans\":{\"p\":{\"executors\":[{" ++ ns ++ "\"name\":\"e\",\"run\":\"@actions/e\"}]}}," ++ start,
    }) |text| {
        var diag: Diagnostic = .{};
        try testing.expectError(ParseError.UnknownKey, parseWorkflow(testing.allocator, text, &diag));
        try testing.expect(std.mem.indexOf(u8, diag.message(), "\"namespace\"") != null);
    }
    // A key this parser learns to read a namespace from belongs in
    // `otherNamespace` and above: now one place allows it and one reads it.
    const all = @embedFile("parser.zig");
    const src = all[0..std.mem.indexOf(u8, all, "\ntest \"").?];
    try testing.expectEqual(2, std.mem.count(u8, src, "\"namespace\""));
}
