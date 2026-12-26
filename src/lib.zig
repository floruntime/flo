// Library root for importing Flo modules
// Used by integration tests and external consumers

// =============================================================================
// Logging: Structured logging with multiple formats (text, JSON, compact)
// =============================================================================
pub const log = @import("stdx").log;

// =============================================================================
// Protocol Layer: Wire protocol, request building
// =============================================================================
pub const protocol = struct {
    pub const proto = @import("protocol/proto.zig");
    pub const kv_ops = @import("protocol/kv_ops.zig");
    pub const action_ops = @import("protocol/action_ops.zig");
    pub const namespace_ops = @import("protocol/namespace_ops.zig");
    pub const access_ops = @import("protocol/access_ops.zig");
    pub const workflow_ops = @import("protocol/workflow_ops.zig");
    pub const ts_ops = @import("protocol/ts_ops.zig");
    pub const stream_ops = @import("protocol/stream_ops.zig");
    pub const queue_ops = @import("protocol/queue_ops.zig");
    pub const ops = @import("protocol/ops.zig");
    pub const kv_entries = @import("protocol/kv_entries.zig");
    pub const access_entries = @import("protocol/access_entries.zig");
    pub const settings_entries = @import("protocol/settings_entries.zig");
    pub const action_entries = @import("protocol/action_entries.zig");
    pub const channel_entries = @import("protocol/channel_entries.zig");
    pub const schema = @import("protocol/schema.zig");
    pub const limits = @import("protocol/limits.zig");
    pub const names = @import("protocol/names.zig");
    pub const request_builder = @import("protocol/request_builder.zig");
    pub const result = @import("protocol/result.zig");
};

// =============================================================================
// Node Layer: Acceptor, Reactor, Shard, Dispatcher, Router, Inbox (NEW)
// =============================================================================
pub const node = @import("node/mod.zig");
/// Undos of fixes the VOPR's seeds guard; chosen at run time in its build alone.
pub const plant = @import("plant.zig");
pub const namespace_table = @import("namespace/table.zig");

// =============================================================================
// Storage Layer: UAL, Partition, Snapshot, Memory Controller (NEW)
// =============================================================================
pub const storage = @import("storage/mod.zig");

// =============================================================================
// Raft Consensus (NEW)
// =============================================================================
pub const raft = @import("raft/mod.zig");

// =============================================================================
// VOPR: deterministic simulation & scenario testing
// =============================================================================
pub const vopr = @import("vopr/mod.zig");

// =============================================================================
// Projection Engines: KV, Queue, Stream, TimeSeries (NEW)
// =============================================================================
pub const projection = @import("projection/mod.zig");
pub const access = struct {
    pub const machine = @import("access/machine.zig");
    pub const table = @import("access/table.zig");
    pub const hub = @import("access/hub.zig");
    pub const key_text = @import("access/key_text.zig");
};

pub const contract = struct {
    pub const store = @import("contract/store.zig");
    pub const view = @import("contract/view.zig");
    pub const machine = @import("contract/machine.zig");
    pub const channels = @import("contract/channels.zig");
    pub const channel_driver = @import("contract/channel_driver.zig");
    pub const channel_probe = @import("contract/channel_probe.zig");
};

// =============================================================================
// KV subsystem internals (handler + per-shard txn table)
// =============================================================================
pub const kv = struct {
    pub const handler = @import("kv/handler.zig");
    pub const txn = @import("kv/txn.zig");
    pub const machine = @import("kv/machine.zig");
    pub const state = @import("kv/state.zig");
};

pub const actions = struct {
    pub const machine = @import("actions/machine.zig");
};

// =============================================================================
// Cluster: Controller Raft, Partition Table
// =============================================================================

// =============================================================================
// Configuration (ADAPT)
// =============================================================================
pub const config = @import("config/mod.zig");

// =============================================================================
// Utilities (KEEP)
// =============================================================================
pub const util = struct {
    pub const checksum = @import("util/checksum.zig");
    pub const json = @import("util/json.zig");
    pub const json_path = @import("util/json_path.zig");
    pub const validation = @import("util/validation.zig");
    pub const constants = @import("util/constants.zig");
    pub const large_buffer = @import("util/large_buffer.zig");
};

// =============================================================================
// TS (FloQL, Line Protocol) — parsers are KEEP, executor is ADAPT
// =============================================================================
pub const ts = struct {
    pub const line_protocol = @import("ts/line_protocol.zig");
    pub const floql = struct {
        pub const parser = @import("ts/floql/parser.zig");
        pub const ast = @import("ts/floql/ast.zig");
    };
};

// =============================================================================
// Workflow (parsers KEEP, executor REWRITE)
// =============================================================================
pub const workflow = struct {
    pub const parser = @import("workflow/parser.zig");
    pub const definition = @import("workflow/definition.zig");
    pub const types = @import("workflow/types.zig");
    pub const runs_machine = @import("workflow/runs_machine.zig");
    pub const defs_machine = @import("workflow/defs_machine.zig");
};

// =============================================================================
// Processing (parsers KEEP, executor REWRITE)
// =============================================================================
pub const processing = struct {
    pub const parser = @import("processing/parser.zig");
    pub const definition = @import("processing/definition.zig");
    pub const sinks_machine = @import("processing/sinks_machine.zig");
};

// =============================================================================
// CLI client primitives (raw TCP protocol client) — exposed for e2e/integration
// tests that need to drive multiple concurrent connections against a live
// server. Does NOT pull in the heavier `cli` commander/commands tree.
// =============================================================================
pub const cli_client = @import("cli/client/mod.zig");

/// The mode this module was built in, which a bench prints.
pub const optimize_mode = @import("builtin").mode;
