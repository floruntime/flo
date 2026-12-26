//! Processing End-to-End Tests
//!
//! Tests the complete stream processing pipeline:
//!   CLI → TCP → Dispatcher → ProcessingHandler → Chain → FloStreamSource/FloTsSource/Sinks
//!
//! Coverage:
//! - CLI command parsing and routing
//! - Protocol serialization/deserialization for processing commands
//! - Help text generation for processing subcommands
//! - Real pipeline execution (passthrough, late-data, metrics)
//! - Job lifecycle: submit → status → stop/cancel
//! - TS sink: JSON → time-series via FloTsSink (tag/field extraction, query)
//! - TS source: time-series → JSON via FloTsSource (measurement polling, field mapping)
//! - TS-to-stream pipeline: TS source → stream sink
//! - TS-to-TS pipeline: TS source → TS sink (re-tagging / derived metrics)
//!
//! ## Dotted-Key Format
//!
//! Pipeline tests use flat dotted-key strings with `writeDottedToTempYaml`.
//! Sources and sinks use array-index notation `[N]`:
//! ```zig
//! const job_def =
//!     \\kind: Processing
//!     \\name: my-pipeline
//!     \\sources.[0].stream.name: input-events
//!     \\sinks.[0].stream.name: output-events
//! ;
//! const path = try writeDottedToTempYaml(allocator, job_def, "pipeline.yaml");
//! ```
//!
//! TS source example:
//! ```zig
//! const job_def =
//!     \\kind: Processing
//!     \\name: ts-pipeline
//!     \\sources.[0].ts.measurement: cpu_usage
//!     \\sources.[0].ts.field: idle
//!     \\sources.[0].ts.tags.host: web-01
//!     \\sinks.[0].stream.name: cpu-json-output
//! ;
//! ```

const std = @import("std");
const testing = std.testing;
const stdx = @import("stdx");
const keyed = @import("helpers/keyed.zig");
const src = @import("src");

// =============================================================================
// Processing CLI Help Tests
// =============================================================================

test "e2e/processing: help shows all subcommands" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Use runRaw to avoid appending --endpoint which is unknown to --help parser
    var result = try ctx.cli.runRaw(&.{ "processing", "--help" });
    defer result.deinit();

    // Verify all subcommands are listed
    try stdx.testing.assertContains(result, "submit");
    try stdx.testing.assertContains(result, "stop");
    try stdx.testing.assertContains(result, "cancel");
    try stdx.testing.assertContains(result, "status");
    try stdx.testing.assertContains(result, "list");
    try stdx.testing.assertContains(result, "remove");
}

test "e2e/processing: submit help shows usage" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    var result = try ctx.cli.runRaw(&.{ "processing", "submit", "--help" });
    defer result.deinit();

    try stdx.testing.assertContains(result, "Submit a processing job");
    try stdx.testing.assertContains(result, "file");
}

// =============================================================================
// Processing Command Parsing Tests
// =============================================================================

test "e2e/processing: submit requires file argument" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // No file argument should fail
    var result = try ctx.cli.run(&.{ "processing", "submit" });
    defer result.deinit();

    // Should show error or help about missing argument
    try stdx.testing.assertFailed(result);
}

test "e2e/processing: stop requires job_id argument" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    var result = try ctx.cli.run(&.{ "processing", "stop" });
    defer result.deinit();

    try stdx.testing.assertFailed(result);
}

test "e2e/processing: cancel requires job_id argument" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    var result = try ctx.cli.run(&.{ "processing", "cancel" });
    defer result.deinit();

    try stdx.testing.assertFailed(result);
}

test "e2e/processing: status requires job_id argument" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    var result = try ctx.cli.run(&.{ "processing", "status" });
    defer result.deinit();

    try stdx.testing.assertFailed(result);
}

// =============================================================================
// Processing List (no-args subcommand) Test
// =============================================================================

test "e2e/processing: list accepts no arguments" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // list should parse fine (even if connection fails since no server)
    var result = try ctx.cli.run(&.{ "processing", "list" });
    defer result.deinit();

    // Either succeeds with empty output or fails with connection error
    // Both are valid - the command parsed correctly
    // Just verify it doesn't crash
    _ = result.succeeded();
}

// =============================================================================
// Processing Protocol Serialization Tests
// =============================================================================

test "e2e/processing: protocol request building - submit" {
    const proto = src.protocol.proto;
    const RequestBuilder = src.protocol.request_builder.RequestBuilder;

    var builder = RequestBuilder.init(testing.allocator);
    const req = builder.build(
        proto.OpCode.processing_submit,
        "test-ns",
        "",
        "name: test-job\nversion: 1.0",
        "",
    );

    try testing.expectEqual(@backingInt(proto.OpCode.processing_submit), req.header.op_code);
    try testing.expect(req.header.request_id > 0);
}

test "e2e/processing: protocol request building - stop" {
    const proto = src.protocol.proto;
    const RequestBuilder = src.protocol.request_builder.RequestBuilder;

    var builder = RequestBuilder.init(testing.allocator);
    const req = builder.build(
        proto.OpCode.processing_stop,
        "test-ns",
        "job-abc-123",
        "",
        "",
    );

    try testing.expectEqual(@backingInt(proto.OpCode.processing_stop), req.header.op_code);
    try testing.expect(req.header.request_id > 0);
}

test "e2e/processing: protocol request building - list" {
    const proto = src.protocol.proto;
    const RequestBuilder = src.protocol.request_builder.RequestBuilder;

    var builder = RequestBuilder.init(testing.allocator);
    const req = builder.build(
        proto.OpCode.processing_list,
        "default",
        "",
        "",
        "",
    );

    try testing.expectEqual(@backingInt(proto.OpCode.processing_list), req.header.op_code);
}

// =============================================================================
// Processing Result Tests
// =============================================================================

// =============================================================================
// Processing OpCode Contract Tests
// =============================================================================

test "e2e/processing: processing opcodes are defined" {
    const proto = src.protocol.proto;

    // Processing opcodes must exist and have stable values (wire contract)
    try testing.expectEqual(@as(u16, 0x360), @backingInt(proto.OpCode.processing_submit));
    try testing.expectEqual(@as(u16, 0x361), @backingInt(proto.OpCode.processing_stop));
    try testing.expectEqual(@as(u16, 0x362), @backingInt(proto.OpCode.processing_cancel));
    try testing.expectEqual(@as(u16, 0x363), @backingInt(proto.OpCode.processing_status));
    try testing.expectEqual(@as(u16, 0x364), @backingInt(proto.OpCode.processing_list));
}

// =============================================================================
// Processing Pipeline E2E Tests (Real Server + CLI)
// =============================================================================

const writeDottedToTempYaml = stdx.testing.writeDottedToTempYaml;
const writeTempYaml = stdx.testing.writeTempYaml;
const cleanupTempFile = stdx.testing.cleanupTempFile;

/// Extract job ID from "Job submitted: <job_id>" output
fn extractJobId(output: []const u8) ?[]const u8 {
    const prefix = "Job submitted: ";
    const start = std.mem.indexOf(u8, output, prefix) orelse return null;
    const id_start = start + prefix.len;
    // Find end of job ID (newline or end of string)
    var id_end = id_start;
    while (id_end < output.len and output[id_end] != '\n' and output[id_end] != '\r') {
        id_end += 1;
    }
    if (id_end == id_start) return null;
    return std.mem.trim(u8, output[id_start..id_end], &std.ascii.whitespace);
}

/// Poll-read from a stream, waiting up to timeout_ms for expected data to appear.
/// Returns true if the expected content was found within the timeout.
/// NOTE: We poll with repeated non-blocking reads because ClusterHandler's
/// handleStreamRead does not implement block_ms (it reads the Raft log once
/// and returns immediately). So --block is effectively a no-op in the real
/// server path. This poll loop provides the actual waiting behavior.
fn readStreamBlocking(ctx: *stdx.testing.TestContext, stream_name: []const u8, ns: []const u8, expected: []const u8, timeout_ms_str: []const u8) !bool {
    const timeout_ms = std.fmt.parseInt(u64, timeout_ms_str, 10) catch 5000;
    const poll_interval_ns: u64 = 100 * std.time.ns_per_ms;
    const max_attempts = @max(timeout_ms / 100, 1);

    for (0..max_attempts) |_| {
        var result = try ctx.cli.run(&.{ "stream", "read", stream_name, "-n", ns, "--start", "0-0", "--limit", "100" });
        defer result.deinit();

        if (result.succeeded() and result.stdoutContains(expected)) {
            return true;
        }

        @import("stdx").time.sleep(poll_interval_ns);
    }

    // One final attempt after all sleeps
    var result = try ctx.cli.run(&.{ "stream", "read", stream_name, "-n", ns, "--start", "0-0", "--limit", "100" });
    defer result.deinit();

    return result.succeeded() and result.stdoutContains(expected);
}

/// Poll until job reaches a given state, or timeout.
/// Returns true if the state was reached.
fn pollForJobState(ctx: *stdx.testing.TestContext, job_id: []const u8, ns: []const u8, target_state: []const u8, timeout_ms: u64) !bool {
    const poll_interval_ns: u64 = 200 * std.time.ns_per_ms;
    const max_attempts = timeout_ms / 200;

    for (0..max_attempts) |_| {
        @import("stdx").time.sleep(poll_interval_ns);

        var result = try ctx.cli.run(&.{ "processing", "status", job_id, "-n", ns });
        defer result.deinit();

        if (result.succeeded() and result.stdoutContains(target_state)) {
            return true;
        }
    }
    return false;
}

test "e2e/processing: submit job and verify running state" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Scope to dedicated namespace for isolation
    try ctx.exec(&.{ "ns", "create", "proc_state" });

    // Write the job definition to a temp file
    const job_def =
        \\kind: Processing
        \\name: e2e-state-test
        \\namespace: proc_state
        \\sources.[0].stream.name: state-input
        \\sinks.[0].stream.name: state-output
        \\batch_size: 100
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-state-test.yaml");
    defer cleanupTempFile(testing.allocator, path);

    // Submit the processing job
    var submit_result = try ctx.cli.run(&.{ "processing", "submit", path, "-n", "proc_state" });
    defer submit_result.deinit();

    try stdx.testing.assertSucceeded(submit_result);

    // Extract job ID from stdout
    const submit_output = std.mem.trim(u8, submit_result.stdout, &std.ascii.whitespace);
    const job_id = extractJobId(submit_output) orelse {
        std.debug.print("\n[FAILED] Could not extract job ID from: '{s}'\n", .{submit_output});
        return error.NoJobId;
    };

    // Check status — job should be running
    var status_result = try ctx.cli.run(&.{ "processing", "status", job_id, "-n", "proc_state" });
    defer status_result.deinit();

    try stdx.testing.assertSucceeded(status_result);
    try stdx.testing.assertContains(status_result, "RUNNING");
}

test "e2e/processing: submit job then stop it" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Scope to dedicated namespace for isolation
    try ctx.exec(&.{ "ns", "create", "proc_stop" });

    const job_def =
        \\kind: Processing
        \\name: e2e-stop-test
        \\namespace: proc_stop
        \\sources.[0].stream.name: stop-input
        \\sinks.[0].stream.name: stop-output
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-stop-test.yaml");
    defer cleanupTempFile(testing.allocator, path);

    // Submit
    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_stop" });
    const job_id = extractJobId(submit_output) orelse return error.NoJobId;

    // Stop the job
    var stop_result = try ctx.cli.run(&.{ "processing", "stop", job_id, "-n", "proc_stop" });
    defer stop_result.deinit();

    try stdx.testing.assertSucceeded(stop_result);
    try stdx.testing.assertContains(stop_result, "stopped");

    // Verify status shows stopped
    var status_result = try ctx.cli.run(&.{ "processing", "status", job_id, "-n", "proc_stop" });
    defer status_result.deinit();

    try stdx.testing.assertSucceeded(status_result);
    try stdx.testing.assertContains(status_result, "STOPPED");
}

test "e2e/processing: submit job then cancel it" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Scope to dedicated namespace for isolation
    try ctx.exec(&.{ "ns", "create", "proc_cancel" });

    const job_def =
        \\kind: Processing
        \\name: e2e-cancel-test
        \\namespace: proc_cancel
        \\sources.[0].stream.name: cancel-input
        \\sinks.[0].stream.name: cancel-output
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-cancel-test.yaml");
    defer cleanupTempFile(testing.allocator, path);

    // Submit
    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_cancel" });
    const job_id = extractJobId(submit_output) orelse return error.NoJobId;

    // Cancel the job
    var cancel_result = try ctx.cli.run(&.{ "processing", "cancel", job_id, "-n", "proc_cancel" });
    defer cancel_result.deinit();

    try stdx.testing.assertSucceeded(cancel_result);
    try stdx.testing.assertContains(cancel_result, "cancelled");

    // Verify status shows cancelled
    var status_result = try ctx.cli.run(&.{ "processing", "status", job_id, "-n", "proc_cancel" });
    defer status_result.deinit();

    try stdx.testing.assertSucceeded(status_result);
    try stdx.testing.assertContains(status_result, "CANCELLED");
}

test "e2e/processing: list shows submitted jobs" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Scope to dedicated namespace for isolation
    try ctx.exec(&.{ "ns", "create", "proc_list" });

    // Submit two jobs
    const job1_def =
        \\kind: Processing
        \\name: e2e-list-job1
        \\namespace: proc_list
        \\sources.[0].stream.name: list-input1
        \\sinks.[0].stream.name: list-output1
    ;
    const path1 = try writeDottedToTempYaml(testing.allocator, job1_def, "e2e-list-job1.yaml");
    defer cleanupTempFile(testing.allocator, path1);

    const job2_def =
        \\kind: Processing
        \\name: e2e-list-job2
        \\namespace: proc_list
        \\sources.[0].stream.name: list-input2
        \\sinks.[0].stream.name: list-output2
    ;
    const path2 = try writeDottedToTempYaml(testing.allocator, job2_def, "e2e-list-job2.yaml");
    defer cleanupTempFile(testing.allocator, path2);

    _ = try ctx.execCapture(&.{ "processing", "submit", path1, "-n", "proc_list" });
    _ = try ctx.execCapture(&.{ "processing", "submit", path2, "-n", "proc_list" });

    var list_result = try ctx.cli.run(&.{ "processing", "list", "-n", "proc_list" });
    defer list_result.deinit();
    try testing.expectEqual(@as(u8, 0), list_result.exit_code);
    try testing.expectEqual(@as(usize, 1), list_result.stdoutCount("e2e-list-job1"));
    try testing.expectEqual(@as(usize, 1), list_result.stdoutCount("e2e-list-job2"));
    try testing.expectEqual(@as(usize, 2), list_result.stdoutCount("RUNNING"));

    // --limit reaches the server.
    var one = try ctx.cli.run(&.{ "processing", "list", "-n", "proc_list", "--limit", "1" });
    defer one.deinit();
    try testing.expectEqual(@as(u8, 0), one.exit_code);
    try testing.expectEqual(@as(usize, 1), one.stdoutCount("RUNNING"));
    try testing.expectEqual(@as(usize, 1), one.stdoutCount("e2e-list-job"));
}

test "e2e/processing: jobs that share a name are each listed" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    try ctx.exec(&.{ "ns", "create", "proc_same" });

    const def =
        \\kind: Processing
        \\name: e2e-same-name
        \\namespace: proc_same
        \\sources.[0].stream.name: same-input
        \\sinks.[0].stream.name: same-output
    ;
    const path = try writeDottedToTempYaml(testing.allocator, def, "e2e-same-name.yaml");
    defer cleanupTempFile(testing.allocator, path);

    var ids: [3][]const u8 = undefined;
    for (&ids) |*id| id.* = extractJobId(try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_same" })) orelse return error.NoJobId;

    var list = try ctx.cli.run(&.{ "processing", "list", "-n", "proc_same" });
    defer list.deinit();
    try testing.expectEqual(@as(u8, 0), list.exit_code);
    try testing.expectEqual(@as(usize, 3), list.stdoutCount("e2e-same-name"));
    for (ids) |id| try testing.expectEqual(@as(usize, 1), list.stdoutCount(id));
}

test "e2e/processing: passthrough pipeline - data flows from source to sink stream" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Scope to dedicated namespace for isolation
    try ctx.exec(&.{ "ns", "create", "proc_pipe" });

    // Step 1: Append test data to the source stream
    try ctx.exec(&.{ "stream", "append", "pipe-input", "hello-pipeline", "-n", "proc_pipe" });
    try ctx.exec(&.{ "stream", "append", "pipe-input", "second-record", "-n", "proc_pipe" });
    try ctx.exec(&.{ "stream", "append", "pipe-input", "third-record", "-n", "proc_pipe" });

    // Step 2: Submit a processing job that reads from pipe-input and writes to pipe-output
    const job_def =
        \\kind: Processing
        \\name: e2e-passthrough
        \\namespace: proc_pipe
        \\sources.[0].stream.name: pipe-input
        \\sinks.[0].stream.name: pipe-output
        \\batch_size: 100
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-passthrough.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_pipe" });
    const job_id = extractJobId(submit_output) orelse {
        std.debug.print("\n[FAILED] Could not extract job ID from: '{s}'\n", .{submit_output});
        return error.NoJobId;
    };

    // Step 3: Wait for the processing pipeline to move data
    // The server's tick() drives Chain.runBatch() which polls from the source
    // stream and writes to the sink stream. Give it time to process.
    const found = try readStreamBlocking(ctx, "pipe-output", "proc_pipe", "hello-pipeline", "5000");

    if (!found) {
        // Dump diagnostics on failure
        std.debug.print("\n[TIMEOUT] Data did not flow through pipeline within 5s\n", .{});
        var status = try ctx.cli.run(&.{ "processing", "status", job_id, "-n", "proc_pipe" });
        defer status.deinit();
        std.debug.print("Job status: {s}\n", .{status.stdout});
        ctx.dumpServerLogs();
        return error.PipelineTimeout;
    }

    // Step 4: Verify all records made it through
    var read_result = try ctx.cli.run(&.{ "stream", "read", "pipe-output", "-n", "proc_pipe", "--start", "0-0", "--limit", "10" });
    defer read_result.deinit();

    try stdx.testing.assertSucceeded(read_result);
    try stdx.testing.assertContains(read_result, "hello-pipeline");
    try stdx.testing.assertContains(read_result, "second-record");
    try stdx.testing.assertContains(read_result, "third-record");

    // Step 5: Verify job status shows records processed
    var status_result = try ctx.cli.run(&.{ "processing", "status", job_id, "-n", "proc_pipe" });
    defer status_result.deinit();

    try stdx.testing.assertSucceeded(status_result);
    // Should show records processed > 0
    try testing.expect(!status_result.stdoutContains("Processed:  0 records"));

    // Step 6: Clean up — stop the job
    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_pipe" });
}

test "e2e/processing: pipeline processes data appended after job submission" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Scope to dedicated namespace for isolation
    try ctx.exec(&.{ "ns", "create", "proc_late" });

    // Step 1: Submit job FIRST (no data yet in the source stream)
    const job_def =
        \\kind: Processing
        \\name: e2e-late-data
        \\namespace: proc_late
        \\sources.[0].stream.name: late-input
        \\sinks.[0].stream.name: late-output
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-late-data.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_late" });
    const job_id = extractJobId(submit_output) orelse return error.NoJobId;

    // Give the job a moment to start ticking (source will be exhausted initially)
    @import("stdx").time.sleep(300 * std.time.ns_per_ms);

    // Step 2: Now append data — the job should pick it up on subsequent ticks
    try ctx.exec(&.{ "stream", "append", "late-input", "late-arrival-1", "-n", "proc_late" });
    try ctx.exec(&.{ "stream", "append", "late-input", "late-arrival-2", "-n", "proc_late" });

    // Step 3: Wait for data to flow through the pipeline
    const found = try readStreamBlocking(ctx, "late-output", "proc_late", "late-arrival-1", "5000");

    if (!found) {
        std.debug.print("\n[TIMEOUT] Late data did not flow through pipeline\n", .{});
        var status = try ctx.cli.run(&.{ "processing", "status", job_id, "-n", "proc_late" });
        defer status.deinit();
        std.debug.print("Job status: {s}\n", .{status.stdout});
        ctx.dumpServerLogs();
        return error.PipelineTimeout;
    }

    // Both records should be in the output
    var read_result = try ctx.cli.run(&.{ "stream", "read", "late-output", "-n", "proc_late", "--start", "0-0", "--limit", "10" });
    defer read_result.deinit();

    try stdx.testing.assertSucceeded(read_result);
    try stdx.testing.assertContains(read_result, "late-arrival-1");
    try stdx.testing.assertContains(read_result, "late-arrival-2");

    // Clean up
    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_late" });
}

test "e2e/processing: job status reflects processed record count" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Scope to dedicated namespace for isolation
    try ctx.exec(&.{ "ns", "create", "proc_metrics" });

    // Append known number of records
    try ctx.exec(&.{ "stream", "append", "metrics-input", "metrics-1", "-n", "proc_metrics" });
    try ctx.exec(&.{ "stream", "append", "metrics-input", "metrics-2", "-n", "proc_metrics" });
    try ctx.exec(&.{ "stream", "append", "metrics-input", "metrics-3", "-n", "proc_metrics" });
    try ctx.exec(&.{ "stream", "append", "metrics-input", "metrics-4", "-n", "proc_metrics" });
    try ctx.exec(&.{ "stream", "append", "metrics-input", "metrics-5", "-n", "proc_metrics" });

    const job_def =
        \\kind: Processing
        \\name: e2e-metrics
        \\namespace: proc_metrics
        \\sources.[0].stream.name: metrics-input
        \\sinks.[0].stream.name: metrics-output
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-metrics.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_metrics" });
    const job_id = extractJobId(submit_output) orelse return error.NoJobId;

    // Wait for processing
    _ = try readStreamBlocking(ctx, "metrics-output", "proc_metrics", "metrics-5", "5000");

    // Check status
    var status_result = try ctx.cli.run(&.{ "processing", "status", job_id, "-n", "proc_metrics" });
    defer status_result.deinit();

    try stdx.testing.assertSucceeded(status_result);
    // Status should contain the Processed field
    try stdx.testing.assertContains(status_result, "Processed:");

    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_metrics" });
}

// =============================================================================
// Multi-Source / Multi-Sink Pipeline E2E Tests
// =============================================================================

test "e2e/processing: multi-source pipeline merges two input streams" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Scope to dedicated namespace for isolation
    try ctx.exec(&.{ "ns", "create", "proc_msrc" });

    // Append data to two separate source streams
    try ctx.exec(&.{ "stream", "append", "multi-src-a", "from-stream-a", "-n", "proc_msrc" });
    try ctx.exec(&.{ "stream", "append", "multi-src-b", "from-stream-b", "-n", "proc_msrc" });

    // Submit a job with two sources — MergingSource will round-robin poll both
    const job_def =
        \\kind: Processing
        \\name: e2e-multi-source
        \\namespace: proc_msrc
        \\sources.[0].stream.name: multi-src-a
        \\sources.[1].stream.name: multi-src-b
        \\sinks.[0].stream.name: multi-src-out
        \\batch_size: 100
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-multi-source.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_msrc" });
    const job_id = extractJobId(submit_output) orelse {
        std.debug.print("\n[FAILED] Could not extract job ID from submit\n", .{});
        return error.NoJobId;
    };

    // Wait for data from both streams to appear in the output
    const found_a = try readStreamBlocking(ctx, "multi-src-out", "proc_msrc", "from-stream-a", "5000");
    const found_b = try readStreamBlocking(ctx, "multi-src-out", "proc_msrc", "from-stream-b", "5000");

    if (!found_a or !found_b) {
        std.debug.print("\n[TIMEOUT] Multi-source merge: a={}, b={}\n", .{ found_a, found_b });
        var status = try ctx.cli.run(&.{ "processing", "status", job_id, "-n", "proc_msrc" });
        defer status.deinit();
        std.debug.print("Job status: {s}\n", .{status.stdout});
        ctx.dumpServerLogs();
        return error.PipelineTimeout;
    }

    // Verify sink has records from both source streams
    var read_result = try ctx.cli.run(&.{ "stream", "read", "multi-src-out", "-n", "proc_msrc", "--start", "0-0", "--limit", "10" });
    defer read_result.deinit();

    try stdx.testing.assertSucceeded(read_result);
    try stdx.testing.assertContains(read_result, "from-stream-a");
    try stdx.testing.assertContains(read_result, "from-stream-b");

    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_msrc" });
}

test "e2e/processing: a record reaches every sink a job declares" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "ns", "create", "proc_msink" });
    try ctx.exec(&.{ "stream", "append", "msink-input", "multi-sink-record", "-n", "proc_msink" });

    // Two sinks, both in the job's own namespace: a job writes nowhere else.
    const job_def =
        \\kind: Processing
        \\name: e2e-multi-sink
        \\sources.[0].stream.name: msink-input
        \\sinks.[0].name: primary-out
        \\sinks.[0].stream.name: msink-stream-out
        \\sinks.[1].name: secondary-kv
        \\sinks.[1].kv.key_prefix: msink
        \\batch_size: 100
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-multi-sink.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_msink" });
    const job_id = extractJobId(submit_output) orelse return error.NoJobId;

    try testing.expect(try readStreamBlocking(ctx, "msink-stream-out", "proc_msink", "multi-sink-record", "5000"));
    // With no keyby the record key is empty: the KV sink writes `msink:`.
    try testing.expect(try kvGetBlocking(ctx, "msink:", "proc_msink", "multi-sink-record", 6000));

    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_msink" });
}

// =============================================================================
// Time-Series Sink E2E Tests
// =============================================================================

/// Poll `flo ts read` until data appears or timeout.
/// Returns true if the measurement returned data within the timeout.
fn readTsBlocking(ctx: *stdx.testing.TestContext, measurement: []const u8, ns: []const u8, field: []const u8, timeout_ms: u64) !bool {
    const poll_interval_ns: u64 = 100 * std.time.ns_per_ms;
    const max_attempts = @max(timeout_ms / 100, 1);

    for (0..max_attempts) |_| {
        var result = try ctx.cli.run(&.{
            "ts",   "read",    measurement, "-n",      ns,    "--from",
            "0",    "--field", field,       "--limit", "100", "--output",
            "json",
        });
        defer result.deinit();

        if (result.succeeded() and tsReadHasPoints(result.stdout)) {
            return true;
        }

        @import("stdx").time.sleep(poll_interval_ns);
    }

    // One final attempt
    var result = try ctx.cli.run(&.{
        "ts",   "read",    measurement, "-n",      ns,    "--from",
        "0",    "--field", field,       "--limit", "100", "--output",
        "json",
    });
    defer result.deinit();

    return result.succeeded() and tsReadHasPoints(result.stdout);
}

/// A `ts read -o json` answer holding at least one point.
fn tsReadHasPoints(stdout: []const u8) bool {
    return std.mem.indexOf(u8, stdout, "\"time_ns\"") != null;
}

test "e2e/processing: ts sink - JSON records flow to time-series measurement" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Scope to dedicated namespace for isolation
    try ctx.exec(&.{ "ns", "create", "proc_tssink" });

    // Step 1: Append JSON records to the source stream
    // The FloTsSink will extract tags and fields from these JSON payloads
    try ctx.exec(&.{ "stream", "append", "ts-sink-input", "{\"hostname\":\"web-01\",\"cpu_percent\":72.5}", "-n", "proc_tssink" });
    try ctx.exec(&.{ "stream", "append", "ts-sink-input", "{\"hostname\":\"web-01\",\"cpu_percent\":85.3}", "-n", "proc_tssink" });
    try ctx.exec(&.{ "stream", "append", "ts-sink-input", "{\"hostname\":\"web-02\",\"cpu_percent\":45.0}", "-n", "proc_tssink" });

    // Step 2: Submit a processing job with a TS sink configured
    // Tags: host ← hostname (extract "hostname" field as tag "host")
    // Fields: cpu ← cpu_percent (extract "cpu_percent" as field "cpu")
    const job_def =
        \\kind: Processing
        \\name: e2e-ts-sink
        \\namespace: proc_tssink
        \\sources.[0].stream.name: ts-sink-input
        \\sinks.[0].ts.measurement: proc_cpu_metrics
        \\sinks.[0].ts.tags.host: hostname
        \\sinks.[0].ts.fields.cpu: cpu_percent
        \\batch_size: 100
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-ts-sink.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_tssink" });
    const job_id = extractJobId(submit_output) orelse {
        std.debug.print("\n[FAILED] Could not extract job ID from: '{s}'\n", .{submit_output});
        return error.NoJobId;
    };

    // Step 3: Wait for the TS sink to write data (field `cpu` ← cpu_percent)
    const found = try readTsBlocking(ctx, "proc_cpu_metrics", "proc_tssink", "cpu", 5000);

    if (!found) {
        std.debug.print("\n[TIMEOUT] TS sink data did not appear within 5s\n", .{});
        var status = try ctx.cli.run(&.{ "processing", "status", job_id, "-n", "proc_tssink" });
        defer status.deinit();
        std.debug.print("Job status: {s}\n", .{status.stdout});
        ctx.dumpServerLogs();
        return error.PipelineTimeout;
    }

    // Step 4: Verify data via `flo ts read` — field `cpu`, tag host=web-01, value 72.5
    var read_result = try ctx.cli.run(&.{
        "ts",     "read", "proc_cpu_metrics", "-n",  "proc_tssink", "--tags", "host=web-01",
        "--from", "0",    "--field",          "cpu", "--limit",     "100",    "--output",
        "json",
    });
    defer read_result.deinit();

    try stdx.testing.assertSucceeded(read_result);
    // JSON output should contain data points with the mapped value.
    try testing.expect(tsReadHasPoints(read_result.stdout));
    try testing.expect(read_result.stdoutContains("["));
    try testing.expect(read_result.stdoutContains("72.5"));

    // Step 5: Verify measurement appears in `flo ts list`
    var list_result = try ctx.cli.run(&.{ "ts", "list", "-n", "proc_tssink" });
    defer list_result.deinit();

    try stdx.testing.assertSucceeded(list_result);
    try stdx.testing.assertContains(list_result, "proc_cpu_metrics");

    // Step 6: Clean up
    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_tssink" });
}

test "e2e/processing: ts sink - value_field shorthand for scalar extraction" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Scope to dedicated namespace for isolation
    try ctx.exec(&.{ "ns", "create", "proc_tsscal" });

    // Append JSON records with a "temperature" field as the value
    try ctx.exec(&.{ "stream", "append", "ts-scalar-input", "{\"sensor\":\"A1\",\"temperature\":23.4}", "-n", "proc_tsscal" });
    try ctx.exec(&.{ "stream", "append", "ts-scalar-input", "{\"sensor\":\"A1\",\"temperature\":24.1}", "-n", "proc_tsscal" });

    // Submit job: value_field = "temperature" (shorthand — no explicit fields map)
    const job_def =
        \\kind: Processing
        \\name: e2e-ts-scalar
        \\namespace: proc_tsscal
        \\sources.[0].stream.name: ts-scalar-input
        \\sinks.[0].ts.measurement: proc_temp
        \\sinks.[0].ts.value_field: temperature
        \\sinks.[0].ts.tags.sensor: sensor
        \\batch_size: 100
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-ts-scalar.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_tsscal" });
    const job_id = extractJobId(submit_output) orelse return error.NoJobId;

    // Wait for data to appear (value_field shorthand stores under the "value" field)
    const found = try readTsBlocking(ctx, "proc_temp", "proc_tsscal", "value", 5000);

    if (!found) {
        std.debug.print("\n[TIMEOUT] TS scalar sink data did not appear within 5s\n", .{});
        var status = try ctx.cli.run(&.{ "processing", "status", job_id, "-n", "proc_tsscal" });
        defer status.deinit();
        std.debug.print("Job status: {s}\n", .{status.stdout});
        ctx.dumpServerLogs();
        return error.PipelineTimeout;
    }

    // Read with sensor tag filter
    var read_result = try ctx.cli.run(&.{
        "ts",     "read", "proc_temp", "-n",  "proc_tsscal", "--tags", "sensor=A1",
        "--from", "0",    "--limit",   "100", "--output",    "json",
    });
    defer read_result.deinit();

    try stdx.testing.assertSucceeded(read_result);
    try testing.expect(tsReadHasPoints(read_result.stdout));
    // JSON array with data points
    try testing.expect(read_result.stdoutContains("timestamp_ms"));

    // Clean up
    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_tsscal" });
}

test "e2e/processing: ts sink - late data flows through after job starts" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Scope to dedicated namespace for isolation
    try ctx.exec(&.{ "ns", "create", "proc_tslate" });

    // Step 1: Submit job FIRST (no data yet)
    const job_def =
        \\kind: Processing
        \\name: e2e-ts-late
        \\namespace: proc_tslate
        \\sources.[0].stream.name: ts-late-input
        \\sinks.[0].ts.measurement: proc_late_metric
        \\sinks.[0].ts.tags.host: host
        \\sinks.[0].ts.fields.load: load_avg
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-ts-late.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_tslate" });
    const job_id = extractJobId(submit_output) orelse return error.NoJobId;

    // Give the job time to start its tick loop
    @import("stdx").time.sleep(300 * std.time.ns_per_ms);

    // Step 2: Now append data — should be picked up on subsequent ticks
    try ctx.exec(&.{ "stream", "append", "ts-late-input", "{\"host\":\"db-01\",\"load_avg\":3.14}", "-n", "proc_tslate" });
    try ctx.exec(&.{ "stream", "append", "ts-late-input", "{\"host\":\"db-01\",\"load_avg\":2.71}", "-n", "proc_tslate" });

    // Step 3: Wait for TS data to appear (field `load` ← load_avg)
    const found = try readTsBlocking(ctx, "proc_late_metric", "proc_tslate", "load", 5000);

    if (!found) {
        std.debug.print("\n[TIMEOUT] Late TS sink data did not appear within 5s\n", .{});
        ctx.dumpServerLogs();
        return error.PipelineTimeout;
    }

    // Verify via read
    var read_result = try ctx.cli.run(&.{
        "ts",     "read", "proc_late_metric", "-n",   "proc_tslate", "--tags", "host=db-01",
        "--from", "0",    "--field",          "load", "--limit",     "100",    "--output",
        "json",
    });
    defer read_result.deinit();

    try stdx.testing.assertSucceeded(read_result);
    try testing.expect(tsReadHasPoints(read_result.stdout));

    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_tslate" });
}

test "e2e/processing: ts sink - query aggregation on pipeline-written data" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Scope to dedicated namespace for isolation
    try ctx.exec(&.{ "ns", "create", "proc_tsagg" });

    // Write records with known values for aggregation verification
    try ctx.exec(&.{ "stream", "append", "ts-agg-input", "{\"region\":\"us\",\"rps\":100.0}", "-n", "proc_tsagg" });
    try ctx.exec(&.{ "stream", "append", "ts-agg-input", "{\"region\":\"us\",\"rps\":200.0}", "-n", "proc_tsagg" });
    try ctx.exec(&.{ "stream", "append", "ts-agg-input", "{\"region\":\"us\",\"rps\":300.0}", "-n", "proc_tsagg" });

    const job_def =
        \\kind: Processing
        \\name: e2e-ts-agg
        \\namespace: proc_tsagg
        \\sources.[0].stream.name: ts-agg-input
        \\sinks.[0].ts.measurement: proc_requests
        \\sinks.[0].ts.tags.region: region
        \\sinks.[0].ts.fields.rps: rps
        \\batch_size: 100
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-ts-agg.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_tsagg" });
    const job_id = extractJobId(submit_output) orelse return error.NoJobId;

    // Wait for data to flow through (field `rps` ← rps)
    const found = try readTsBlocking(ctx, "proc_requests", "proc_tsagg", "rps", 5000);

    if (!found) {
        std.debug.print("\n[TIMEOUT] TS agg sink data did not appear within 5s\n", .{});
        ctx.dumpServerLogs();
        return error.PipelineTimeout;
    }

    // Verify via `flo ts query` with aggregation on the `rps` field
    var query_result = try ctx.cli.run(&.{
        "ts",     "query",    "proc_requests", "-n",  "proc_tsagg", "--tags", "region=us",
        "--from", "0",        "--field",       "rps", "--window",   "1h",     "--agg",
        "sum",    "--output", "json",
    });
    defer query_result.deinit();

    try stdx.testing.assertSucceeded(query_result);
    // Should have data (an empty query prints {"series":[]})
    try testing.expect(!std.mem.eql(u8, std.mem.trim(u8, query_result.stdout, &std.ascii.whitespace), "{\"series\":[]}"));

    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_tsagg" });
}

// =============================================================================
// Time-Series Source E2E Tests
// =============================================================================

test "e2e/processing: ts source - TS measurement data flows to stream sink" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Scope to dedicated namespace for isolation
    try ctx.exec(&.{ "ns", "create", "proc_tssrc" });

    // Step 1: Seed the TS measurement with data points via `flo ts write`
    try ctx.exec(&.{ "ts", "write", "src_cpu", "--tags", "host=web-01", "--value", "72.5", "-n", "proc_tssrc" });
    try ctx.exec(&.{ "ts", "write", "src_cpu", "--tags", "host=web-01", "--value", "85.3", "-n", "proc_tssrc" });
    try ctx.exec(&.{ "ts", "write", "src_cpu", "--tags", "host=web-02", "--value", "45.0", "-n", "proc_tssrc" });

    // Step 2: Submit a processing job with a TS *source* that reads from src_cpu
    // The FloTsSource wraps each point as JSON: {"measurement":..., "value":..., ...}
    const job_def =
        \\kind: Processing
        \\name: e2e-ts-src-stream
        \\namespace: proc_tssrc
        \\sources.[0].ts.measurement: src_cpu
        \\sources.[0].ts.field: value
        \\sources.[0].ts.poll_interval_ms: 200
        \\sources.[0].ts.lateness_ms: 0
        \\sinks.[0].stream.name: ts-src-stream-out
        \\batch_size: 100
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-ts-src-stream.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_tssrc" });
    const job_id = extractJobId(submit_output) orelse {
        std.debug.print("\n[FAILED] Could not extract job ID from: '{s}'\n", .{submit_output});
        return error.NoJobId;
    };

    // Step 3: Wait for data to flow through to the stream sink
    // The TS source polls the measurement and emits JSON records
    const found = try readStreamBlocking(ctx, "ts-src-stream-out", "proc_tssrc", "src_cpu", "8000");

    if (!found) {
        std.debug.print("\n[TIMEOUT] TS source data did not flow to stream sink within 8s\n", .{});
        var status = try ctx.cli.run(&.{ "processing", "status", job_id, "-n", "proc_tssrc" });
        defer status.deinit();
        std.debug.print("Job status: {s}\n", .{status.stdout});
        ctx.dumpServerLogs();
        return error.PipelineTimeout;
    }

    // Step 4: Verify the stream contains JSON-wrapped TS data
    var read_result = try ctx.cli.run(&.{ "stream", "read", "ts-src-stream-out", "-n", "proc_tssrc", "--start", "0-0", "--limit", "10" });
    defer read_result.deinit();

    try stdx.testing.assertSucceeded(read_result);
    // FloTsSource emits JSON containing measurement name and value
    try stdx.testing.assertContains(read_result, "src_cpu");

    // Step 5: Verify job status shows records processed
    var status_result = try ctx.cli.run(&.{ "processing", "status", job_id, "-n", "proc_tssrc" });
    defer status_result.deinit();

    try stdx.testing.assertSucceeded(status_result);
    try testing.expect(!status_result.stdoutContains("Processed:  0 records"));

    // Clean up
    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_tssrc" });
}

test "e2e/processing: ts source - late data written after job starts" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Scope to dedicated namespace for isolation
    try ctx.exec(&.{ "ns", "create", "proc_tsslat" });

    // Step 1: Submit job FIRST with TS source (no data yet in measurement)
    const job_def =
        \\kind: Processing
        \\name: e2e-ts-src-late
        \\namespace: proc_tsslat
        \\sources.[0].ts.measurement: src_late_cpu
        \\sources.[0].ts.field: value
        \\sources.[0].ts.poll_interval_ms: 200
        \\sources.[0].ts.lateness_ms: 0
        \\sinks.[0].stream.name: ts-src-late-out
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-ts-src-late.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_tsslat" });
    const job_id = extractJobId(submit_output) orelse return error.NoJobId;

    // Give the job time to start ticking (source will see no data initially)
    @import("stdx").time.sleep(300 * std.time.ns_per_ms);

    // Step 2: Now write TS data — the source should pick it up on subsequent polls
    try ctx.exec(&.{ "ts", "write", "src_late_cpu", "--tags", "host=db-01", "--value", "3.14", "-n", "proc_tsslat" });
    try ctx.exec(&.{ "ts", "write", "src_late_cpu", "--tags", "host=db-01", "--value", "2.71", "-n", "proc_tsslat" });

    // Step 3: Wait for data to flow through
    const found = try readStreamBlocking(ctx, "ts-src-late-out", "proc_tsslat", "src_late_cpu", "8000");

    if (!found) {
        std.debug.print("\n[TIMEOUT] Late TS source data did not flow within 8s\n", .{});
        ctx.dumpServerLogs();
        return error.PipelineTimeout;
    }

    var read_result = try ctx.cli.run(&.{ "stream", "read", "ts-src-late-out", "-n", "proc_tsslat", "--start", "0-0", "--limit", "10" });
    defer read_result.deinit();

    try stdx.testing.assertSucceeded(read_result);
    try stdx.testing.assertContains(read_result, "src_late_cpu");

    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_tsslat" });
}

test "e2e/processing: ts source - a point up to its lateness window behind is still read; one behind the cursor is not" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    try ctx.exec(&.{ "ns", "create", "proc_tswin" });
    const job_def =
        \\kind: Processing
        \\name: e2e-ts-src-window
        \\namespace: proc_tswin
        \\sources.[0].ts.measurement: src_window
        \\sources.[0].ts.field: value
        \\sources.[0].ts.poll_interval_ms: 100
        \\sources.[0].ts.lateness_ms: 3000
        \\sinks.[0].stream.name: ts-src-window-out
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-ts-src-window.yaml");
    defer cleanupTempFile(testing.allocator, path);
    const job_id = extractJobId(try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_tswin" })) orelse return error.NoJobId;

    const W = struct {
        fn point(c: *stdx.testing.TestContext, host: []const u8, ts_ms: u64) !void {
            var tb: [24]u8 = undefined;
            var hb: [16]u8 = undefined;
            try c.exec(&.{ "ts", "write", "src_window", "--tags", try std.fmt.bufPrint(&hb, "host={s}", .{host}), "--value", "1", "--timestamp", try std.fmt.bufPrint(&tb, "{d}", .{ts_ms}), "-n", "proc_tswin" });
        }
        fn seen(c: *stdx.testing.TestContext, ts_ms: u64, timeout: []const u8) !bool {
            var b: [40]u8 = undefined;
            return readStreamBlocking(c, "ts-src-window-out", "proc_tswin", try std.fmt.bufPrint(&b, "\"timestamp_ms\":{d}", .{ts_ms}), timeout);
        }
    };
    const base: u64 = 1_708_700_000_000;
    // Read once the field has had no write for the window: the cursor
    // reaches base + 10 s.
    try W.point(ctx, "a", base + 10_000);
    try testing.expect(try W.seen(ctx, base + 10_000, "10000"));
    // A newer point, then one 2 s behind it from another host: inside the
    // window, so both are read.
    try W.point(ctx, "a", base + 20_000);
    try W.point(ctx, "b", base + 18_000);
    try testing.expect(try W.seen(ctx, base + 18_000, "10000"));
    try testing.expect(try W.seen(ctx, base + 20_000, "10000"));
    // One behind the cursor is past any window, and not read.
    try W.point(ctx, "b", base + 9_000);
    try W.point(ctx, "a", base + 30_000);
    try testing.expect(try W.seen(ctx, base + 30_000, "10000"));
    // Past the window again with the field idle, so everything it would
    // ever read is out: the point behind the cursor is not among it.
    @import("stdx").time.sleep(4 * std.time.ns_per_s);
    var all = try ctx.cli.run(&.{ "stream", "read", "ts-src-window-out", "-n", "proc_tswin", "--start", "0-0", "--limit", "100" });
    defer all.deinit();
    try testing.expectEqual(@as(u8, 0), all.exit_code);
    try testing.expectEqual(@as(usize, 4), std.mem.count(u8, all.stdout, "\"timestamp_ms\""));
    var b9: [40]u8 = undefined;
    try testing.expect(std.mem.indexOf(u8, all.stdout, try std.fmt.bufPrint(&b9, "\"timestamp_ms\":{d}", .{base + 9_000})) == null);
    // Status counts it against the 5 s edge, the smallest at or above the
    // 3 s window: it came 11 s behind. The one 2 s behind isn't past it.
    var status = try ctx.cli.run(&.{ "processing", "status", job_id, "-n", "proc_tswin" });
    defer status.deinit();
    try testing.expectEqual(@as(u8, 0), status.exit_code);
    try testing.expect(std.mem.indexOf(u8, status.stdout, "\nLate points: at least 1, more than 5s behind their field's newest\n") != null);
    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_tswin" });
}

test "e2e/processing: ts source - with tag filter reads subset of data" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Scope to dedicated namespace for isolation
    try ctx.exec(&.{ "ns", "create", "proc_tssflt" });

    // Seed data with two different hosts
    try ctx.exec(&.{ "ts", "write", "src_filtered", "--tags", "host=web-01", "--value", "10.0", "-n", "proc_tssflt" });
    try ctx.exec(&.{ "ts", "write", "src_filtered", "--tags", "host=web-02", "--value", "20.0", "-n", "proc_tssflt" });
    try ctx.exec(&.{ "ts", "write", "src_filtered", "--tags", "host=web-01", "--value", "30.0", "-n", "proc_tssflt" });

    // Submit job with tag filter: only read host=web-01
    const job_def =
        \\kind: Processing
        \\name: e2e-ts-src-filtered
        \\namespace: proc_tssflt
        \\sources.[0].ts.measurement: src_filtered
        \\sources.[0].ts.field: value
        \\sources.[0].ts.tags.host: web-01
        \\sources.[0].ts.poll_interval_ms: 200
        \\sources.[0].ts.lateness_ms: 0
        \\sinks.[0].stream.name: ts-src-filtered-out
        \\batch_size: 100
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-ts-src-filtered.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_tssflt" });
    const job_id = extractJobId(submit_output) orelse return error.NoJobId;

    // Wait for data to flow
    const found = try readStreamBlocking(ctx, "ts-src-filtered-out", "proc_tssflt", "src_filtered", "8000");

    if (!found) {
        std.debug.print("\n[TIMEOUT] Filtered TS source data did not flow within 8s\n", .{});
        ctx.dumpServerLogs();
        return error.PipelineTimeout;
    }

    // Verify output contains data
    var read_result = try ctx.cli.run(&.{ "stream", "read", "ts-src-filtered-out", "-n", "proc_tssflt", "--start", "0-0", "--limit", "10" });
    defer read_result.deinit();

    try stdx.testing.assertSucceeded(read_result);
    try stdx.testing.assertContains(read_result, "src_filtered");

    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_tssflt" });
}

test "e2e/processing: ts source to ts sink - derived metrics pipeline" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Scope to dedicated namespace for isolation
    try ctx.exec(&.{ "ns", "create", "proc_ts2ts" });

    // Step 1: Seed source measurement with data points
    try ctx.exec(&.{ "ts", "write", "raw_temperature", "--tags", "sensor=A1,room=lab", "--value", "22.5", "-n", "proc_ts2ts" });
    try ctx.exec(&.{ "ts", "write", "raw_temperature", "--tags", "sensor=A1,room=lab", "--value", "23.1", "-n", "proc_ts2ts" });
    try ctx.exec(&.{ "ts", "write", "raw_temperature", "--tags", "sensor=A2,room=lab", "--value", "21.8", "-n", "proc_ts2ts" });

    // Step 2: Submit a TS-to-TS pipeline
    // Reads from raw_temperature → passthrough → writes to derived_temp
    const job_def =
        \\kind: Processing
        \\name: e2e-ts-to-ts
        \\namespace: proc_ts2ts
        \\sources.[0].ts.measurement: raw_temperature
        \\sources.[0].ts.field: value
        \\sources.[0].ts.poll_interval_ms: 200
        \\sources.[0].ts.lateness_ms: 0
        \\sinks.[0].ts.measurement: derived_temp
        \\sinks.[0].ts.value_field: value
        \\batch_size: 100
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-ts-to-ts.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_ts2ts" });
    const job_id = extractJobId(submit_output) orelse {
        std.debug.print("\n[FAILED] Could not extract job ID from: '{s}'\n", .{submit_output});
        return error.NoJobId;
    };

    // Step 3: Wait for derived measurement to appear (value_field → "value")
    const found = try readTsBlocking(ctx, "derived_temp", "proc_ts2ts", "value", 8000);

    if (!found) {
        std.debug.print("\n[TIMEOUT] TS-to-TS pipeline data did not appear within 8s\n", .{});
        var status = try ctx.cli.run(&.{ "processing", "status", job_id, "-n", "proc_ts2ts" });
        defer status.deinit();
        std.debug.print("Job status: {s}\n", .{status.stdout});
        ctx.dumpServerLogs();
        return error.PipelineTimeout;
    }

    // Step 4: Verify data in derived measurement
    var read_result = try ctx.cli.run(&.{
        "ts",       "read",       "derived_temp",
        "-n",       "proc_ts2ts", "--from",
        "0",        "--limit",    "100",
        "--output", "json",
    });
    defer read_result.deinit();

    try stdx.testing.assertSucceeded(read_result);
    try testing.expect(tsReadHasPoints(read_result.stdout));
    try testing.expect(read_result.stdoutContains("["));

    // The sink series keeps the source's tags: the source looks them up in
    // its own namespace, so each sensor's points are its own series here.
    for ([_][]const u8{ "sensor=A1", "sensor=A2" }) |tag| {
        var tagged = try ctx.cli.run(&.{ "ts", "read", "derived_temp", "--tags", tag, "-n", "proc_ts2ts", "--from", "0", "--limit", "100", "--output", "json" });
        defer tagged.deinit();
        try stdx.testing.assertSucceeded(tagged);
        try testing.expect(tsReadHasPoints(tagged.stdout));
    }

    // Step 5: Verify derived_temp appears in ts list
    var list_result = try ctx.cli.run(&.{ "ts", "list", "-n", "proc_ts2ts" });
    defer list_result.deinit();

    try stdx.testing.assertSucceeded(list_result);
    try stdx.testing.assertContains(list_result, "derived_temp");

    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_ts2ts" });
}

/// `ts read <m> --field <f> [--tags <t>] -o json` until its output holds
/// `want`, or `timeout_ms` passes: the last output, owned by the caller.
fn tsReadUntil(ctx: *stdx.testing.TestContext, ns: []const u8, measurement: []const u8, field: []const u8, tags: ?[]const u8, want: []const u8, timeout_ms: u64) !stdx.testing.CommandResult {
    const deadline = stdx.time.monotonicMs() + timeout_ms;
    while (true) {
        var r = if (tags) |t|
            try ctx.cli.run(&.{ "ts", "read", measurement, "-n", ns, "--from", "0", "--field", field, "--tags", t, "--limit", "100", "-o", "json" })
        else
            try ctx.cli.run(&.{ "ts", "read", measurement, "-n", ns, "--from", "0", "--field", field, "--limit", "100", "-o", "json" });
        if (r.stdoutContains(want) or stdx.time.monotonicMs() >= deadline) return r;
        r.deinit();
        stdx.time.sleep(100 * std.time.ns_per_ms);
    }
}

/// Submits the dotted job `def` as `file`, in `ns`: its id, in `buf`.
fn submitJob(ctx: *stdx.testing.TestContext, ns: []const u8, def: []const u8, file: []const u8, buf: []u8) ![]const u8 {
    const path = try writeDottedToTempYaml(testing.allocator, def, file);
    defer cleanupTempFile(testing.allocator, path);
    const out = try ctx.execCapture(&.{ "processing", "submit", path, "-n", ns });
    const id = extractJobId(out) orelse {
        std.debug.print("\nno job id in '{s}'\n", .{out});
        return error.NoJobId;
    };
    @memcpy(buf[0..id.len], id);
    return buf[0..id.len];
}

test "e2e/processing: ts source to ts sink - the sink writes what the operators made of each point, at its time and tags" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    const ns = "proc_tsops";
    try ctx.exec(&.{ "ns", "create", ns });
    try ctx.exec(&.{ "ts", "write", "raw", "--tags", "sensor=A1", "--value", "2", "--timestamp", "1795600000000", "-n", ns });
    try ctx.exec(&.{ "ts", "write", "raw", "--tags", "sensor=A1", "--value", "3", "--timestamp", "1795600001000", "-n", ns });
    try ctx.exec(&.{ "ts", "write", "raw", "--tags", "sensor=A2", "--value", "5", "--timestamp", "1795600002000", "-n", ns });
    const source =
        \\sources.[0].ts.measurement: raw
        \\sources.[0].ts.poll_interval_ms: 100
        \\sources.[0].ts.lateness_ms: 0
        \\
    ;
    var ids: [3][64]u8 = undefined;

    // A running sum: each point's total so far, at that point's time and tags.
    _ = try submitJob(ctx, ns, "kind: Processing\nname: run-sum\nnamespace: " ++ ns ++ "\n" ++ source ++
        \\sinks.[0].ts.measurement: summed
        \\sinks.[0].ts.value_field: total
        \\sinks.[1].stream.name: summed-out
        \\operators.[0].type: aggregate
        \\operators.[0].name: s
        \\operators.[0].function: sum
        \\operators.[0].field: "$.value"
    , "tsops-sum.yaml", &ids[0]);
    {
        var r = try tsReadUntil(ctx, ns, "summed", "total", null, "\"value\": 10.000000", 8000);
        defer r.deinit();
        for ([_][]const u8{
            "{\"timestamp_ms\": 1795600000000, \"time_ns\": 1795600000000000000, \"value\": 2.000000}",
            "{\"timestamp_ms\": 1795600001000, \"time_ns\": 1795600001000000000, \"value\": 5.000000}",
            "{\"timestamp_ms\": 1795600002000, \"time_ns\": 1795600002000000000, \"value\": 10.000000}",
        }) |pt| try stdx.testing.assertContains(r, pt);
        var a2 = try tsReadUntil(ctx, ns, "summed", "total", "sensor=A2", "10.000000", 2000);
        defer a2.deinit();
        try stdx.testing.assertContains(a2, "{\"timestamp_ms\": 1795600002000, \"time_ns\": 1795600002000000000, \"value\": 10.000000}");
        try testing.expect(!a2.stdoutContains("5.000000"));
    }

    // A count window of 2: one total, at the time of the point that closed it.
    _ = try submitJob(ctx, ns, "kind: Processing\nname: win-sum\nnamespace: " ++ ns ++ "\n" ++ source ++
        \\sinks.[0].ts.measurement: windowed
        \\sinks.[0].ts.value_field: v
        \\operators.[0].type: aggregate
        \\operators.[0].name: s
        \\operators.[0].function: sum
        \\operators.[0].field: "$.value"
        \\operators.[0].window: count
        \\operators.[0].window_size: 2
    , "tsops-win.yaml", &ids[1]);
    {
        var r = try tsReadUntil(ctx, ns, "windowed", "v", null, "5.000000", 8000);
        defer r.deinit();
        try stdx.testing.assertContains(r, "{\"points\": [\n  {\"timestamp_ms\": 1795600001000, \"time_ns\": 1795600001000000000, \"value\": 5.000000}\n], ");
    }

    // A map that echoes altered tags, field, time and measurement: only its
    // `value` is read, so the points are the source's, as they were.
    const echo_id = try submitJob(ctx, ns, "kind: Processing\nname: echo\nnamespace: " ++ ns ++ "\n" ++ source ++
        \\sinks.[0].ts.measurement: echoed
        \\sinks.[0].ts.value_field: v
        \\operators.[0].type: map
        \\operators.[0].name: m
        \\operators.[0].value: "$.value"
        \\operators.[0].tags: "sensor=EVIL"
        \\operators.[0].field: "other"
        \\operators.[0].timestamp_ms: "1"
        \\operators.[0].measurement: "elsewhere"
    , "tsops-echo.yaml", &ids[2]);
    {
        var r = try tsReadUntil(ctx, ns, "echoed", "v", null, "\"value\": 5.000000", 8000);
        defer r.deinit();
        try stdx.testing.assertContains(r, "{\"timestamp_ms\": 1795600000000, \"time_ns\": 1795600000000000000, \"value\": 2.000000}");
        try stdx.testing.assertContains(r, "{\"timestamp_ms\": 1795600002000, \"time_ns\": 1795600002000000000, \"value\": 5.000000}");
        var a1 = try tsReadUntil(ctx, ns, "echoed", "v", "sensor=A1", "3.000000", 2000);
        defer a1.deinit();
        try stdx.testing.assertContains(a1, "\"value\": 3.000000");
        var evil = try ctx.cli.run(&.{ "ts", "read", "echoed", "-n", ns, "--from", "0", "--field", "v", "--tags", "sensor=EVIL", "-o", "json" });
        defer evil.deinit();
        try stdx.testing.assertContains(evil, "has no series of field 'v' with tags sensor=EVIL");
        var other = try ctx.cli.run(&.{ "ts", "read", "echoed", "-n", ns, "--from", "0", "--field", "other", "-o", "json" });
        defer other.deinit();
        try stdx.testing.assertContains(other, "has no series of field 'other'");
        var list = try ctx.cli.run(&.{ "ts", "list", "-n", ns });
        defer list.deinit();
        try testing.expect(!list.stdoutContains("elsewhere"));
        var s = try ctx.cli.run(&.{ "processing", "status", echo_id, "-n", ns });
        defer s.deinit();
        try testing.expect(!s.stdoutContains("dropped"));
    }

    // A map without `value`, and one whose `value` is a string: every record
    // a counted drop, shown in the job's status, nothing written.
    const Bad = struct { name: []const u8, sink: []const u8, map: []const u8 };
    inline for (.{
        Bad{ .name = "no-value", .sink = "nv", .map = "operators.[0].reading: \"$.value\"" },
        Bad{ .name = "str-value", .sink = "sv", .map = "operators.[0].value: \"high\"" },
    }) |bad| {
        var bad_id: [64]u8 = undefined;
        const id = try submitJob(ctx, ns, "kind: Processing\nname: " ++ bad.name ++ "\nnamespace: " ++ ns ++ "\n" ++ source ++
            "sinks.[0].ts.measurement: " ++ bad.sink ++ "\nsinks.[0].ts.value_field: v\noperators.[0].type: map\noperators.[0].name: m\n" ++ bad.map, "tsops-" ++ bad.name ++ ".yaml", &bad_id);
        const want = "3 records dropped by a sink, the last by ts sink '" ++ bad.sink ++ "': the operators' record has no finite number `value`";
        const deadline = stdx.time.monotonicMs() + 8000;
        while (true) {
            var s = try ctx.cli.run(&.{ "processing", "status", id, "-n", ns });
            defer s.deinit();
            if (s.stdoutContains(want)) break;
            if (stdx.time.monotonicMs() >= deadline) {
                std.debug.print("\nstatus: {s}\n", .{s.stdout});
                return error.NoDrops;
            }
            stdx.time.sleep(100 * std.time.ns_per_ms);
        }
        var r = try ctx.cli.run(&.{ "ts", "read", bad.sink, "-n", ns, "--from", "0", "--field", "v", "-o", "json" });
        defer r.deinit();
        try stdx.testing.assertContains(r, "has no series of field 'v'");
    }
}

test "e2e/processing: a record an operator can't read is a counted skip in status; a point whose tags repeat a key can't be written" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    const ns = "proc_skip";
    try ctx.exec(&.{ "ns", "create", ns });

    // A stream record that isn't JSON, through a map.
    try ctx.exec(&.{ "stream", "append", "skip-in", "not json", "-n", ns });
    var id_buf: [64]u8 = undefined;
    const id = try submitJob(ctx, ns,
        \\kind: Processing
        \\name: skip-stream
        \\namespace: proc_skip
        \\sources.[0].stream.name: skip-in
        \\sinks.[0].stream.name: skip-out
        \\operators.[0].type: map
        \\operators.[0].name: m
        \\operators.[0].v: "$.v"
    , "skip-stream.yaml", &id_buf);
    const want = "1 record skipped, the last record ";
    const deadline = stdx.time.monotonicMs() + 8000;
    while (true) {
        var s = try ctx.cli.run(&.{ "processing", "status", id, "-n", ns });
        defer s.deinit();
        if (s.stdoutContains(want) and s.stdoutContains(": map: the record isn't JSON it can read")) break;
        if (stdx.time.monotonicMs() >= deadline) {
            std.debug.print("\nstatus: {s}\n", .{s.stdout});
            return error.NoSkip;
        }
        stdx.time.sleep(100 * std.time.ns_per_ms);
    }

    // A point whose tags give a key twice can't be written at all, so no
    // job ever reads one (the record's own guard, first key kept, is the
    // unit tests', which build the stored tag string directly).
    var dup = try ctx.cli.run(&.{ "ts", "write", "raw", "--tags", "a=1,a=2", "--value", "7", "--timestamp", "1795600000000", "-n", ns });
    defer dup.deinit();
    try stdx.testing.assertContains(dup, "tag key \"a\" is given twice; a series has each key once");
    var none = try ctx.cli.run(&.{ "ts", "list", "-n", ns });
    defer none.deinit();
    try testing.expect(!none.stdoutContains("raw"));
}

test "e2e/processing: ts source - a stream sink's record carries the point's field and tags" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    const ns = "proc_tsrec";
    try ctx.exec(&.{ "ns", "create", ns });
    try ctx.exec(&.{ "ts", "write", "raw", "--tags", "sensor=A1,room=lab", "--value", "2", "--timestamp", "1795600000000", "-n", ns });
    var id_buf: [64]u8 = undefined;
    _ = try submitJob(ctx, ns,
        \\kind: Processing
        \\name: plain
        \\namespace: proc_tsrec
        \\sources.[0].ts.measurement: raw
        \\sources.[0].ts.poll_interval_ms: 100
        \\sources.[0].ts.lateness_ms: 0
        \\sinks.[0].stream.name: plain-out
    , "tsrec-plain.yaml", &id_buf);
    try testing.expect(try readStreamBlocking(ctx, "plain-out", ns, "raw", "8000"));
    var r = try ctx.cli.run(&.{ "stream", "read", "plain-out", "-n", ns, "--start", "0-0", "--limit", "10" });
    defer r.deinit();
    try stdx.testing.assertContains(r, "{\"measurement\":\"raw\",\"field\":\"value\",\"value\":2,\"timestamp_ms\":1795600000000,\"tags\":{\"room\":\"lab\",\"sensor\":\"A1\"}}");
}

test "e2e/processing: ts source - job status shows RUNNING" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Scope to dedicated namespace for isolation
    try ctx.exec(&.{ "ns", "create", "proc_tsstat" });

    // Seed minimal data
    try ctx.exec(&.{ "ts", "write", "src_status_check", "--tags", "host=a", "--value", "1.0", "-n", "proc_tsstat" });

    const job_def =
        \\kind: Processing
        \\name: e2e-ts-src-status
        \\namespace: proc_tsstat
        \\sources.[0].ts.measurement: src_status_check
        \\sources.[0].ts.field: value
        \\sources.[0].ts.poll_interval_ms: 500
        \\sources.[0].ts.lateness_ms: 0
        \\sinks.[0].stream.name: ts-src-status-out
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-ts-src-status.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_tsstat" });
    const job_id = extractJobId(submit_output) orelse return error.NoJobId;

    // Check status — job should be running
    var status_result = try ctx.cli.run(&.{ "processing", "status", job_id, "-n", "proc_tsstat" });
    defer status_result.deinit();

    try stdx.testing.assertSucceeded(status_result);
    try stdx.testing.assertContains(status_result, "RUNNING");

    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_tsstat" });
}

test "e2e/processing: ts source - stop and cancel lifecycle" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Scope to dedicated namespace for isolation
    try ctx.exec(&.{ "ns", "create", "proc_tslife" });

    try ctx.exec(&.{ "ts", "write", "src_lifecycle", "--tags", "host=a", "--value", "1.0", "-n", "proc_tslife" });

    const job_def =
        \\kind: Processing
        \\name: e2e-ts-src-lifecycle
        \\namespace: proc_tslife
        \\sources.[0].ts.measurement: src_lifecycle
        \\sources.[0].ts.field: value
        \\sources.[0].ts.poll_interval_ms: 500
        \\sources.[0].ts.lateness_ms: 0
        \\sinks.[0].stream.name: ts-src-lifecycle-out
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-ts-src-lifecycle.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_tslife" });
    const job_id = extractJobId(submit_output) orelse return error.NoJobId;

    // Stop the job
    var stop_result = try ctx.cli.run(&.{ "processing", "stop", job_id, "-n", "proc_tslife" });
    defer stop_result.deinit();

    try stdx.testing.assertSucceeded(stop_result);
    try stdx.testing.assertContains(stop_result, "stopped");

    // Verify status shows stopped
    var status_result = try ctx.cli.run(&.{ "processing", "status", job_id, "-n", "proc_tslife" });
    defer status_result.deinit();

    try stdx.testing.assertSucceeded(status_result);
    try stdx.testing.assertContains(status_result, "STOPPED");
}

// =============================================================================
// Namespace Isolation Tests
// =============================================================================

test "e2e/processing: same job name in different namespaces are independent" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Create two namespaces
    try ctx.exec(&.{ "ns", "create", "proc_iso_a" });
    try ctx.exec(&.{ "ns", "create", "proc_iso_b" });

    // Submit same-named job in both namespaces with different source streams
    const job_def_a =
        \\kind: Processing
        \\name: iso-shared-name
        \\namespace: proc_iso_a
        \\sources.[0].stream.name: iso-a-input
        \\sinks.[0].stream.name: iso-a-output
    ;
    const path_a = try writeDottedToTempYaml(testing.allocator, job_def_a, "e2e-iso-a.yaml");
    defer cleanupTempFile(testing.allocator, path_a);

    const job_def_b =
        \\kind: Processing
        \\name: iso-shared-name
        \\namespace: proc_iso_b
        \\sources.[0].stream.name: iso-b-input
        \\sinks.[0].stream.name: iso-b-output
    ;
    const path_b = try writeDottedToTempYaml(testing.allocator, job_def_b, "e2e-iso-b.yaml");
    defer cleanupTempFile(testing.allocator, path_b);

    // Submit jobs in their respective namespaces
    var submit_a = try ctx.cli.run(&.{ "processing", "submit", path_a, "-n", "proc_iso_a" });
    defer submit_a.deinit();
    try stdx.testing.assertSucceeded(submit_a);
    const job_id_a = extractJobId(std.mem.trim(u8, submit_a.stdout, &std.ascii.whitespace)) orelse return error.NoJobId;

    var submit_b = try ctx.cli.run(&.{ "processing", "submit", path_b, "-n", "proc_iso_b" });
    defer submit_b.deinit();
    try stdx.testing.assertSucceeded(submit_b);
    const job_id_b = extractJobId(std.mem.trim(u8, submit_b.stdout, &std.ascii.whitespace)) orelse return error.NoJobId;

    // Both should be running independently
    var status_a = try ctx.cli.run(&.{ "processing", "status", job_id_a, "-n", "proc_iso_a" });
    defer status_a.deinit();
    try stdx.testing.assertSucceeded(status_a);
    try stdx.testing.assertContains(status_a, "RUNNING");

    var status_b = try ctx.cli.run(&.{ "processing", "status", job_id_b, "-n", "proc_iso_b" });
    defer status_b.deinit();
    try stdx.testing.assertSucceeded(status_b);
    try stdx.testing.assertContains(status_b, "RUNNING");

    // Stop only job A
    try ctx.exec(&.{ "processing", "stop", job_id_a, "-n", "proc_iso_a" });

    // A should be stopped, B should still be running
    var status_a2 = try ctx.cli.run(&.{ "processing", "status", job_id_a, "-n", "proc_iso_a" });
    defer status_a2.deinit();
    try stdx.testing.assertContains(status_a2, "STOPPED");

    var status_b2 = try ctx.cli.run(&.{ "processing", "status", job_id_b, "-n", "proc_iso_b" });
    defer status_b2.deinit();
    try stdx.testing.assertContains(status_b2, "RUNNING");

    // Clean up
    try ctx.exec(&.{ "processing", "stop", job_id_b, "-n", "proc_iso_b" });
}

test "e2e/processing: list is namespace-scoped" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "ns", "create", "proc_ls_a" });
    try ctx.exec(&.{ "ns", "create", "proc_ls_b" });

    // Submit a job only in namespace A
    const job_def =
        \\kind: Processing
        \\name: ls-scoped-job
        \\namespace: proc_ls_a
        \\sources.[0].stream.name: ls-input
        \\sinks.[0].stream.name: ls-output
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-ls-scoped.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_ls_a" });
    const job_id = extractJobId(submit_output) orelse return error.NoJobId;

    // List in namespace A — should see the job
    var list_a = try ctx.cli.run(&.{ "processing", "list", "-n", "proc_ls_a" });
    defer list_a.deinit();
    try stdx.testing.assertSucceeded(list_a);
    try testing.expect(list_a.stdoutContains("RUNNING"));

    // List in namespace B — should be empty (no jobs submitted there)
    var list_b = try ctx.cli.run(&.{ "processing", "list", "-n", "proc_ls_b" });
    defer list_b.deinit();
    try stdx.testing.assertSucceeded(list_b);
    try testing.expect(!list_b.stdoutContains("RUNNING"));

    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_ls_a" });
}

test "e2e/processing: default namespace is isolated from named namespaces" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "ns", "create", "proc_custom_ns" });

    // Submit job in default namespace (no -n flag)
    const def_job =
        \\kind: Processing
        \\name: ns-default-job
        \\sources.[0].stream.name: ns-def-input
        \\sinks.[0].stream.name: ns-def-output
    ;
    const path_def = try writeDottedToTempYaml(testing.allocator, def_job, "e2e-ns-default.yaml");
    defer cleanupTempFile(testing.allocator, path_def);

    const submit_def = try ctx.execCapture(&.{ "processing", "submit", path_def });
    const job_id_def = extractJobId(submit_def) orelse return error.NoJobId;

    // Submit same-named job in custom namespace
    const custom_job =
        \\kind: Processing
        \\name: ns-default-job
        \\namespace: proc_custom_ns
        \\sources.[0].stream.name: ns-cust-input
        \\sinks.[0].stream.name: ns-cust-output
    ;
    const path_cust = try writeDottedToTempYaml(testing.allocator, custom_job, "e2e-ns-custom.yaml");
    defer cleanupTempFile(testing.allocator, path_cust);

    const submit_cust = try ctx.execCapture(&.{ "processing", "submit", path_cust, "-n", "proc_custom_ns" });
    const job_id_cust = extractJobId(submit_cust) orelse return error.NoJobId;

    // Both should be running in their respective namespaces
    var status_def = try ctx.cli.run(&.{ "processing", "status", job_id_def });
    defer status_def.deinit();
    try stdx.testing.assertSucceeded(status_def);
    try stdx.testing.assertContains(status_def, "RUNNING");

    var status_cust = try ctx.cli.run(&.{ "processing", "status", job_id_cust, "-n", "proc_custom_ns" });
    defer status_cust.deinit();
    try stdx.testing.assertSucceeded(status_cust);
    try stdx.testing.assertContains(status_cust, "RUNNING");

    // Stop default, custom should remain running
    try ctx.exec(&.{ "processing", "stop", job_id_def });

    var status_def2 = try ctx.cli.run(&.{ "processing", "status", job_id_def });
    defer status_def2.deinit();
    try stdx.testing.assertContains(status_def2, "STOPPED");

    var status_cust2 = try ctx.cli.run(&.{ "processing", "status", job_id_cust, "-n", "proc_custom_ns" });
    defer status_cust2.deinit();
    try stdx.testing.assertContains(status_cust2, "RUNNING");

    try ctx.exec(&.{ "processing", "stop", job_id_cust, "-n", "proc_custom_ns" });
}

test "e2e/processing: pipeline data flows only within namespace scope" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Create two namespaces
    try ctx.exec(&.{ "ns", "create", "proc_scope_a" });
    try ctx.exec(&.{ "ns", "create", "proc_scope_b" });

    // Append data to same-named stream in both namespaces
    try ctx.exec(&.{ "stream", "append", "scoped-input", "data-from-ns-a", "-n", "proc_scope_a" });
    try ctx.exec(&.{ "stream", "append", "scoped-input", "data-from-ns-b", "-n", "proc_scope_b" });

    // Submit pipeline in namespace A only
    const job_def =
        \\kind: Processing
        \\name: scoped-pipeline
        \\namespace: proc_scope_a
        \\sources.[0].stream.name: scoped-input
        \\sinks.[0].stream.name: scoped-output
        \\batch_size: 100
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-scoped-pipe.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_scope_a" });
    const job_id = extractJobId(submit_output) orelse return error.NoJobId;

    // Wait for data from namespace A to flow through
    const found = try readStreamBlocking(ctx, "scoped-output", "proc_scope_a", "data-from-ns-a", "5000");

    if (!found) {
        ctx.dumpServerLogs();
        return error.PipelineTimeout;
    }

    // Verify output in namespace A contains ONLY data from namespace A
    var read_a = try ctx.cli.run(&.{ "stream", "read", "scoped-output", "-n", "proc_scope_a", "--start", "0-0", "--limit", "10" });
    defer read_a.deinit();

    try stdx.testing.assertSucceeded(read_a);
    try stdx.testing.assertContains(read_a, "data-from-ns-a");
    // Should NOT contain data from namespace B's same-named stream
    try stdx.testing.assertNotContains(read_a, "data-from-ns-b");

    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_scope_a" });
}

test "e2e/processing: multi-shard namespace isolation across shards" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Create two namespaces — names chosen to likely hash to different shards
    try ctx.exec(&.{ "ns", "create", "proc_shard_alpha" });
    try ctx.exec(&.{ "ns", "create", "proc_shard_beta" });

    // Submit same-named job in both namespaces
    const job_def_alpha =
        \\kind: Processing
        \\name: shard-test-job
        \\namespace: proc_shard_alpha
        \\sources.[0].stream.name: shard-alpha-in
        \\sinks.[0].stream.name: shard-alpha-out
    ;
    const path_alpha = try writeDottedToTempYaml(testing.allocator, job_def_alpha, "e2e-shard-alpha.yaml");
    defer cleanupTempFile(testing.allocator, path_alpha);

    const job_def_beta =
        \\kind: Processing
        \\name: shard-test-job
        \\namespace: proc_shard_beta
        \\sources.[0].stream.name: shard-beta-in
        \\sinks.[0].stream.name: shard-beta-out
    ;
    const path_beta = try writeDottedToTempYaml(testing.allocator, job_def_beta, "e2e-shard-beta.yaml");
    defer cleanupTempFile(testing.allocator, path_beta);

    // Submit in both namespaces
    var submit_alpha = try ctx.cli.run(&.{ "processing", "submit", path_alpha, "-n", "proc_shard_alpha" });
    defer submit_alpha.deinit();
    try stdx.testing.assertSucceeded(submit_alpha);
    const job_id_alpha = extractJobId(std.mem.trim(u8, submit_alpha.stdout, &std.ascii.whitespace)) orelse return error.NoJobId;

    var submit_beta = try ctx.cli.run(&.{ "processing", "submit", path_beta, "-n", "proc_shard_beta" });
    defer submit_beta.deinit();
    try stdx.testing.assertSucceeded(submit_beta);
    const job_id_beta = extractJobId(std.mem.trim(u8, submit_beta.stdout, &std.ascii.whitespace)) orelse return error.NoJobId;

    // Both should be running
    var status_alpha = try ctx.cli.run(&.{ "processing", "status", job_id_alpha, "-n", "proc_shard_alpha" });
    defer status_alpha.deinit();
    try stdx.testing.assertContains(status_alpha, "RUNNING");

    var status_beta = try ctx.cli.run(&.{ "processing", "status", job_id_beta, "-n", "proc_shard_beta" });
    defer status_beta.deinit();
    try stdx.testing.assertContains(status_beta, "RUNNING");

    // Cancel alpha — beta should be unaffected
    try ctx.exec(&.{ "processing", "cancel", job_id_alpha, "-n", "proc_shard_alpha" });

    var status_alpha2 = try ctx.cli.run(&.{ "processing", "status", job_id_alpha, "-n", "proc_shard_alpha" });
    defer status_alpha2.deinit();
    try stdx.testing.assertContains(status_alpha2, "CANCELLED");

    var status_beta2 = try ctx.cli.run(&.{ "processing", "status", job_id_beta, "-n", "proc_shard_beta" });
    defer status_beta2.deinit();
    try stdx.testing.assertContains(status_beta2, "RUNNING");

    try ctx.exec(&.{ "processing", "stop", job_id_beta, "-n", "proc_shard_beta" });
}

// =============================================================================
// Processing Persistence Tests (restart survival)
// =============================================================================

test "e2e/processing: submitted job survives restart" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .durability = .sync },
    });
    defer ctx.deinit();

    // Scope to dedicated namespace for isolation
    try ctx.exec(&.{ "ns", "create", "proc_persist" });

    // Submit a processing job
    const job_def =
        \\kind: Processing
        \\name: persist-test-job
        \\namespace: proc_persist
        \\sources.[0].stream.name: persist-input
        \\sinks.[0].stream.name: persist-output
        \\batch_size: 50
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-persist-submit.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_persist" });
    const job_id = extractJobId(submit_output) orelse return error.NoJobId;

    // Verify it exists before restart
    var before = try ctx.cli.run(&.{ "processing", "status", job_id, "-n", "proc_persist" });
    defer before.deinit();
    try stdx.testing.assertSucceeded(before);
    try stdx.testing.assertContains(before, "persist-test-job");

    // Restart the server
    try ctx.restartServer();

    // After restart, job should still exist with same metadata
    var after = try ctx.cli.run(&.{ "processing", "status", job_id, "-n", "proc_persist" });
    defer after.deinit();
    try stdx.testing.assertSucceeded(after);
    try stdx.testing.assertContains(after, "persist-test-job");
    try stdx.testing.assertContains(after, job_id);
}

test "e2e/processing: stopped job state survives restart" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .durability = .sync },
    });
    defer ctx.deinit();

    try ctx.exec(&.{ "ns", "create", "proc_persist_stop" });

    const job_def =
        \\kind: Processing
        \\name: persist-stop-job
        \\namespace: proc_persist_stop
        \\sources.[0].stream.name: pstop-input
        \\sinks.[0].stream.name: pstop-output
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-persist-stop.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_persist_stop" });
    const job_id = extractJobId(submit_output) orelse return error.NoJobId;

    // Stop the job
    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_persist_stop" });

    // Verify stopped state before restart
    var before = try ctx.cli.run(&.{ "processing", "status", job_id, "-n", "proc_persist_stop" });
    defer before.deinit();
    try stdx.testing.assertSucceeded(before);
    try stdx.testing.assertContains(before, "STOPPED");

    // Restart the server
    try ctx.restartServer();

    // After restart, job should still be stopped (not reset to running)
    var after = try ctx.cli.run(&.{ "processing", "status", job_id, "-n", "proc_persist_stop" });
    defer after.deinit();
    try stdx.testing.assertSucceeded(after);
    try stdx.testing.assertContains(after, "STOPPED");
}

test "e2e/processing: cancelled job state survives restart" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .durability = .sync },
    });
    defer ctx.deinit();

    try ctx.exec(&.{ "ns", "create", "proc_persist_cancel" });

    const job_def =
        \\kind: Processing
        \\name: persist-cancel-job
        \\namespace: proc_persist_cancel
        \\sources.[0].stream.name: pcancel-input
        \\sinks.[0].stream.name: pcancel-output
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-persist-cancel.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_persist_cancel" });
    const job_id = extractJobId(submit_output) orelse return error.NoJobId;

    // Cancel the job
    try ctx.exec(&.{ "processing", "cancel", job_id, "-n", "proc_persist_cancel" });

    // Restart the server
    try ctx.restartServer();

    // After restart, job should still be cancelled
    var after = try ctx.cli.run(&.{ "processing", "status", job_id, "-n", "proc_persist_cancel" });
    defer after.deinit();
    try stdx.testing.assertSucceeded(after);
    try stdx.testing.assertContains(after, "CANCELLED");
}

test "e2e/processing: list shows jobs after restart" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .durability = .sync },
    });
    defer ctx.deinit();

    try ctx.exec(&.{ "ns", "create", "proc_persist_list" });

    // Submit two jobs
    const job1_def =
        \\kind: Processing
        \\name: persist-list-alpha
        \\namespace: proc_persist_list
        \\sources.[0].stream.name: plist-in1
        \\sinks.[0].stream.name: plist-out1
    ;
    const path1 = try writeDottedToTempYaml(testing.allocator, job1_def, "e2e-persist-list1.yaml");
    defer cleanupTempFile(testing.allocator, path1);

    const job2_def =
        \\kind: Processing
        \\name: persist-list-beta
        \\namespace: proc_persist_list
        \\sources.[0].stream.name: plist-in2
        \\sinks.[0].stream.name: plist-out2
    ;
    const path2 = try writeDottedToTempYaml(testing.allocator, job2_def, "e2e-persist-list2.yaml");
    defer cleanupTempFile(testing.allocator, path2);

    _ = try ctx.execCapture(&.{ "processing", "submit", path1, "-n", "proc_persist_list" });
    _ = try ctx.execCapture(&.{ "processing", "submit", path2, "-n", "proc_persist_list" });

    // Restart the server
    try ctx.restartServer();

    // After restart, list should show both jobs
    var after = try ctx.cli.run(&.{ "processing", "list", "-n", "proc_persist_list" });
    defer after.deinit();
    try stdx.testing.assertSucceeded(after);
    try stdx.testing.assertContains(after, "persist-list-alpha");
    try stdx.testing.assertContains(after, "persist-list-beta");
}

test "e2e/processing: new job IDs don't collide after restart" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .durability = .sync },
    });
    defer ctx.deinit();

    try ctx.exec(&.{ "ns", "create", "proc_persist_ids" });

    // Submit a job before restart
    const job1_def =
        \\kind: Processing
        \\name: id-collision-test
        \\namespace: proc_persist_ids
        \\sources.[0].stream.name: idtest-in
        \\sinks.[0].stream.name: idtest-out
    ;
    const path1 = try writeDottedToTempYaml(testing.allocator, job1_def, "e2e-persist-ids1.yaml");
    defer cleanupTempFile(testing.allocator, path1);

    const submit1 = try ctx.execCapture(&.{ "processing", "submit", path1, "-n", "proc_persist_ids" });
    const job_id_1 = extractJobId(submit1) orelse return error.NoJobId;

    // Restart the server
    try ctx.restartServer();

    // Submit another job after restart
    const job2_def =
        \\kind: Processing
        \\name: id-collision-test-2
        \\namespace: proc_persist_ids
        \\sources.[0].stream.name: idtest-in2
        \\sinks.[0].stream.name: idtest-out2
    ;
    const path2 = try writeDottedToTempYaml(testing.allocator, job2_def, "e2e-persist-ids2.yaml");
    defer cleanupTempFile(testing.allocator, path2);

    const submit2 = try ctx.execCapture(&.{ "processing", "submit", path2, "-n", "proc_persist_ids" });
    const job_id_2 = extractJobId(submit2) orelse return error.NoJobId;

    // New job ID must be different from the pre-restart one
    try testing.expect(!std.mem.eql(u8, job_id_1, job_id_2));

    // Both jobs should be visible in list
    var list = try ctx.cli.run(&.{ "processing", "list", "-n", "proc_persist_ids" });
    defer list.deinit();
    try stdx.testing.assertSucceeded(list);
    try stdx.testing.assertContains(list, "id-collision-test");
    try stdx.testing.assertContains(list, "id-collision-test-2");
}

// =============================================================================
// Processing Definition SourceKind Tests
// =============================================================================

test "e2e/processing: SourceKind enum string representation" {
    const SourceKind = src.processing.definition.SourceKind;

    try testing.expectEqualStrings("stream", SourceKind.stream.toStr());
    try testing.expectEqualStrings("ts", SourceKind.ts.toStr());
}

test "e2e/processing: SourceKind values are stable" {
    const SourceKind = src.processing.definition.SourceKind;

    // Enum backing values must remain stable for wire compatibility
    try testing.expectEqual(@as(u8, 0), @backingInt(SourceKind.stream));
    try testing.expectEqual(@as(u8, 1), @backingInt(SourceKind.ts));
}

test "e2e/processing: TS source definition parser roundtrip" {
    const parser = src.processing.parser;

    // This YAML defines a TS source — parsed by the server-side parser
    const yaml =
        \\kind: Processing
        \\name: parser-test-ts-source
        \\sources:
        \\  - name: cpu-source
        \\    ts:
        \\      measurement: cpu_usage
        \\      namespace: production
        \\      field: idle
        \\      poll_interval_ms: 500
        \\      tags:
        \\        host: web-01
        \\sinks:
        \\  - name: output
        \\    stream:
        \\      name: output
    ;

    var def = try parser.parseJobDefinition(testing.allocator, yaml, null);
    defer def.deinit(testing.allocator);

    try testing.expectEqualStrings("parser-test-ts-source", def.name);
    try testing.expectEqual(@as(usize, 1), def.sources.items.len);

    const src_spec = def.sources.items[0];
    try testing.expectEqual(parser.SourceKind.ts, src_spec.kind);
    try testing.expectEqualStrings("cpu_usage", src_spec.ts_measurement);
    try testing.expectEqualStrings("idle", src_spec.ts_field);
    try testing.expectEqual(@as(u32, 500), src_spec.ts_poll_interval_ms);
    // Tags are stored as flat key-value pairs: ["host", "web-01"]
    try testing.expectEqual(@as(usize, 2), src_spec.ts_tags.len);
    try testing.expectEqualStrings("host", src_spec.ts_tags[0]);
    try testing.expectEqualStrings("web-01", src_spec.ts_tags[1]);
}

test "e2e/processing: stream source definition is default kind" {
    const parser = src.processing.parser;

    const yaml =
        \\kind: Processing
        \\name: parser-test-stream-default
        \\sources:
        \\  - name: events-source
        \\    stream:
        \\      name: events
        \\sinks:
        \\  - name: output
        \\    stream:
        \\      name: output
    ;

    var def = try parser.parseJobDefinition(testing.allocator, yaml, null);
    defer def.deinit(testing.allocator);

    try testing.expectEqual(@as(usize, 1), def.sources.items.len);
    try testing.expectEqual(parser.SourceKind.stream, def.sources.items[0].kind);
    try testing.expectEqualStrings("events", def.sources.items[0].stream);
}

// =============================================================================
// KV Lookup Operator Pipeline E2E Tests
// =============================================================================

test "e2e/processing: kv_lookup filter mode — only records with matching KV keys pass through" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "ns", "create", "proc_kvfilt" });

    // Step 1: Seed KV store with known accounts
    try ctx.exec(&.{ "kv", "set", "account:alice", "active", "-n", "proc_kvfilt" });
    try ctx.exec(&.{ "kv", "set", "account:bob", "active", "-n", "proc_kvfilt" });

    // Step 2: Append JSON records to source stream — mix of known and unknown accounts
    try ctx.exec(&.{ "stream", "append", "kvf-input", "{\"account_id\":\"alice\",\"amount\":100}", "-n", "proc_kvfilt" });
    try ctx.exec(&.{ "stream", "append", "kvf-input", "{\"account_id\":\"charlie\",\"amount\":200}", "-n", "proc_kvfilt" });
    try ctx.exec(&.{ "stream", "append", "kvf-input", "{\"account_id\":\"bob\",\"amount\":300}", "-n", "proc_kvfilt" });
    try ctx.exec(&.{ "stream", "append", "kvf-input", "{\"account_id\":\"dave\",\"amount\":400}", "-n", "proc_kvfilt" });

    // Step 3: Submit pipeline with kv_lookup operator in filter mode
    const job_def =
        \\kind: Processing
        \\name: e2e-kvlookup-filter
        \\namespace: proc_kvfilt
        \\sources.[0].stream.name: kvf-input
        \\sinks.[0].stream.name: kvf-output
        \\operators.[0].type: kv_lookup
        \\operators.[0].name: check-account
        \\operators.[0].lookup_key: account:${$.account_id}
        \\operators.[0].namespace: proc_kvfilt
        \\operators.[0].mode: filter
        \\batch_size: 100
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-kvlookup-filter.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_kvfilt" });
    const job_id = extractJobId(submit_output) orelse {
        std.debug.print("\n[FAILED] Could not extract job ID from: '{s}'\n", .{submit_output});
        return error.NoJobId;
    };

    // Step 4: Wait for data to flow through
    const found = try readStreamBlocking(ctx, "kvf-output", "proc_kvfilt", "alice", "5000");

    if (!found) {
        std.debug.print("\n[FAILED] kv_lookup filter pipeline did not produce output within timeout\n", .{});
        ctx.dumpServerLogs();
        return error.TimeoutWaitingForData;
    }

    // Step 5: Verify only alice and bob records passed through (charlie and dave should be filtered out)
    var read_result = try ctx.cli.run(&.{ "stream", "read", "kvf-output", "-n", "proc_kvfilt", "--start", "0-0", "--limit", "20" });
    defer read_result.deinit();

    try stdx.testing.assertSucceeded(read_result);
    try stdx.testing.assertContains(read_result, "alice");
    try stdx.testing.assertContains(read_result, "bob");
    // charlie and dave should NOT be in the output
    try testing.expect(!read_result.stdoutContains("charlie"));
    try testing.expect(!read_result.stdoutContains("dave"));

    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_kvfilt" });
}

test "e2e/processing: kv_lookup enrich mode — records are enriched with KV values" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "ns", "create", "proc_kvenr" });

    // Step 1: Seed KV with user profiles
    try ctx.exec(&.{ "kv", "set", "user:u1", "premium", "-n", "proc_kvenr" });
    try ctx.exec(&.{ "kv", "set", "user:u2", "basic", "-n", "proc_kvenr" });

    // Step 2: Append records referencing user IDs
    try ctx.exec(&.{ "stream", "append", "kve-input", "{\"user_id\":\"u1\",\"action\":\"purchase\"}", "-n", "proc_kvenr" });
    try ctx.exec(&.{ "stream", "append", "kve-input", "{\"user_id\":\"u2\",\"action\":\"browse\"}", "-n", "proc_kvenr" });
    try ctx.exec(&.{ "stream", "append", "kve-input", "{\"user_id\":\"u3\",\"action\":\"signup\"}", "-n", "proc_kvenr" });

    // Step 3: Submit pipeline with kv_lookup in enrich mode
    const job_def =
        \\kind: Processing
        \\name: e2e-kvlookup-enrich
        \\namespace: proc_kvenr
        \\sources.[0].stream.name: kve-input
        \\sinks.[0].stream.name: kve-output
        \\operators.[0].type: kv_lookup
        \\operators.[0].name: enrich-user
        \\operators.[0].lookup_key: user:${$.user_id}
        \\operators.[0].namespace: proc_kvenr
        \\operators.[0].mode: enrich
        \\operators.[0].enrich_field: tier
        \\batch_size: 100
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-kvlookup-enrich.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_kvenr" });
    const job_id = extractJobId(submit_output) orelse return error.NoJobId;

    // Step 4: Wait for data to flow through
    const found = try readStreamBlocking(ctx, "kve-output", "proc_kvenr", "u1", "5000");

    if (!found) {
        std.debug.print("\n[FAILED] kv_lookup enrich pipeline did not produce output within timeout\n", .{});
        return error.TimeoutWaitingForData;
    }

    // Step 5: Verify enriched records
    var read_result = try ctx.cli.run(&.{ "stream", "read", "kve-output", "-n", "proc_kvenr", "--start", "0-0", "--limit", "20" });
    defer read_result.deinit();

    try stdx.testing.assertSucceeded(read_result);

    // ALL 3 records should pass through (enrich mode passes everything)
    try stdx.testing.assertContains(read_result, "u1");
    try stdx.testing.assertContains(read_result, "u2");
    try stdx.testing.assertContains(read_result, "u3");

    // u1 and u2 should be enriched with their KV values
    try stdx.testing.assertContains(read_result, "premium");
    try stdx.testing.assertContains(read_result, "basic");

    // u3 has no KV entry — should pass through unchanged (no "tier" field)
    // We just verify it's there (already checked above)

    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_kvenr" });
}

test "e2e/processing: kv_lookup filter with composite key template" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "ns", "create", "proc_kvcomp" });

    // Step 1: Seed KV with org-scoped accounts
    try ctx.exec(&.{ "kv", "set", "org.acme.alice", "admin", "-n", "proc_kvcomp" });
    try ctx.exec(&.{ "kv", "set", "org.acme.bob", "member", "-n", "proc_kvcomp" });

    // Step 2: Append records with org + user fields
    try ctx.exec(&.{ "stream", "append", "kvc-input", "{\"org\":\"acme\",\"user\":\"alice\",\"event\":\"login\"}", "-n", "proc_kvcomp" });
    try ctx.exec(&.{ "stream", "append", "kvc-input", "{\"org\":\"acme\",\"user\":\"charlie\",\"event\":\"login\"}", "-n", "proc_kvcomp" });
    try ctx.exec(&.{ "stream", "append", "kvc-input", "{\"org\":\"acme\",\"user\":\"bob\",\"event\":\"logout\"}", "-n", "proc_kvcomp" });

    // Step 3: Submit pipeline — composite key: org.${$.org}.${$.user}
    const job_def =
        \\kind: Processing
        \\name: e2e-kvlookup-composite
        \\namespace: proc_kvcomp
        \\sources.[0].stream.name: kvc-input
        \\sinks.[0].stream.name: kvc-output
        \\operators.[0].type: kv_lookup
        \\operators.[0].name: org-account-check
        \\operators.[0].lookup_key: org.${$.org}.${$.user}
        \\operators.[0].namespace: proc_kvcomp
        \\operators.[0].mode: filter
        \\batch_size: 100
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-kvlookup-composite.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_kvcomp" });
    const job_id = extractJobId(submit_output) orelse return error.NoJobId;

    // Step 4: Wait for output
    const found = try readStreamBlocking(ctx, "kvc-output", "proc_kvcomp", "alice", "5000");

    if (!found) {
        std.debug.print("\n[FAILED] kv_lookup composite key pipeline did not produce output within timeout\n", .{});
        return error.TimeoutWaitingForData;
    }

    // Step 5: Verify — alice and bob pass, charlie is filtered
    var read_result = try ctx.cli.run(&.{ "stream", "read", "kvc-output", "-n", "proc_kvcomp", "--start", "0-0", "--limit", "20" });
    defer read_result.deinit();

    try stdx.testing.assertSucceeded(read_result);
    try stdx.testing.assertContains(read_result, "alice");
    try stdx.testing.assertContains(read_result, "bob");
    try testing.expect(!read_result.stdoutContains("charlie"));

    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_kvcomp" });
}

test "e2e/processing: kv_lookup filter drops all when no matching keys exist" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "ns", "create", "proc_kvnone" });

    // No KV entries seeded — all lookups will miss

    // Append records
    try ctx.exec(&.{ "stream", "append", "kvn-input", "{\"id\":\"a1\",\"data\":\"hello\"}", "-n", "proc_kvnone" });
    try ctx.exec(&.{ "stream", "append", "kvn-input", "{\"id\":\"a2\",\"data\":\"world\"}", "-n", "proc_kvnone" });

    // Submit pipeline with kv_lookup in filter mode
    const job_def =
        \\kind: Processing
        \\name: e2e-kvlookup-nomatch
        \\namespace: proc_kvnone
        \\sources.[0].stream.name: kvn-input
        \\sinks.[0].stream.name: kvn-output
        \\operators.[0].type: kv_lookup
        \\operators.[0].name: check-missing
        \\operators.[0].lookup_key: item:${$.id}
        \\operators.[0].namespace: proc_kvnone
        \\operators.[0].mode: filter
        \\batch_size: 100
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-kvlookup-nomatch.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_kvnone" });
    const job_id = extractJobId(submit_output) orelse return error.NoJobId;

    // Wait a bit for the pipeline to process the records
    @import("stdx").time.sleep(2000 * std.time.ns_per_ms);

    // Verify the job is RUNNING and has processed records (even if filtered)
    var status_result = try ctx.cli.run(&.{ "processing", "status", job_id, "-n", "proc_kvnone" });
    defer status_result.deinit();

    try stdx.testing.assertSucceeded(status_result);
    try stdx.testing.assertContains(status_result, "RUNNING");

    // The output stream should be empty — all records were filtered out
    var read_result = try ctx.cli.run(&.{ "stream", "read", "kvn-output", "-n", "proc_kvnone", "--start", "0-0", "--limit", "10" });
    defer read_result.deinit();

    // Output should have no data records (empty or not containing our test data)
    if (read_result.succeeded()) {
        try testing.expect(!read_result.stdoutContains("hello"));
        try testing.expect(!read_result.stdoutContains("world"));
    }

    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_kvnone" });
}

test "e2e/processing: kv_lookup late KV write — records written after KV seed are filtered correctly" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "ns", "create", "proc_kvlate" });

    // Step 1: Submit pipeline FIRST (no KV entries yet)
    const job_def =
        \\kind: Processing
        \\name: e2e-kvlookup-late
        \\namespace: proc_kvlate
        \\sources.[0].stream.name: kvl-input
        \\sinks.[0].stream.name: kvl-output
        \\operators.[0].type: kv_lookup
        \\operators.[0].name: check-late
        \\operators.[0].lookup_key: acct:${$.account_id}
        \\operators.[0].namespace: proc_kvlate
        \\operators.[0].mode: filter
        \\batch_size: 100
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-kvlookup-late.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_kvlate" });
    const job_id = extractJobId(submit_output) orelse return error.NoJobId;

    // Step 2: Now seed KV with an account
    try ctx.exec(&.{ "kv", "set", "acct:eve", "verified", "-n", "proc_kvlate" });

    // Step 3: Wait briefly for KV to be available, then append stream data
    @import("stdx").time.sleep(300 * std.time.ns_per_ms);
    try ctx.exec(&.{ "stream", "append", "kvl-input", "{\"account_id\":\"eve\",\"event\":\"deposit\"}", "-n", "proc_kvlate" });
    try ctx.exec(&.{ "stream", "append", "kvl-input", "{\"account_id\":\"mallory\",\"event\":\"withdraw\"}", "-n", "proc_kvlate" });

    // Step 4: Wait for eve's record to appear
    const found = try readStreamBlocking(ctx, "kvl-output", "proc_kvlate", "eve", "5000");

    if (!found) {
        std.debug.print("\n[FAILED] kv_lookup late-KV pipeline did not produce output within timeout\n", .{});
        return error.TimeoutWaitingForData;
    }

    // Step 5: Verify — only eve passes, mallory is filtered
    var read_result = try ctx.cli.run(&.{ "stream", "read", "kvl-output", "-n", "proc_kvlate", "--start", "0-0", "--limit", "20" });
    defer read_result.deinit();

    try stdx.testing.assertSucceeded(read_result);
    try stdx.testing.assertContains(read_result, "eve");
    try testing.expect(!read_result.stdoutContains("mallory"));

    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_kvlate" });
}

// =============================================================================
// Classify + Tag-Based Routing E2E Tests
// =============================================================================

test "e2e/processing: classify operator routes tagged records to filtered sink" {
    // Pipeline: source → classify (tags errors) → two sinks:
    //   - firehose sink (no match, gets ALL records)
    //   - error sink (match: [errors], gets ONLY error records)
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "ns", "create", "proc_classify" });

    // Write mixed records — some with "error", some without
    try ctx.exec(&.{ "stream", "append", "clf-input", "login succeeded", "-n", "proc_classify" });
    try ctx.exec(&.{ "stream", "append", "clf-input", "error: disk full", "-n", "proc_classify" });
    try ctx.exec(&.{ "stream", "append", "clf-input", "all systems normal", "-n", "proc_classify" });
    try ctx.exec(&.{ "stream", "append", "clf-input", "error: timeout exceeded", "-n", "proc_classify" });

    const job_def =
        \\kind: Processing
        \\name: e2e-classify-route
        \\namespace: proc_classify
        \\sources.[0].stream.name: clf-input
        \\operators.[0].type: classify
        \\operators.[0].name: error-tagger
        \\operators.[0].rules.[0].condition: value_contains:error
        \\operators.[0].rules.[0].tag: errors
        \\sinks.[0].name: all-events
        \\sinks.[0].stream.name: clf-all-out
        \\sinks.[1].name: error-events
        \\sinks.[1].stream.name: clf-err-out
        \\sinks.[1].match.[0]: errors
        \\batch_size: 100
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-classify-route.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_classify" });
    const job_id = extractJobId(submit_output) orelse return error.NoJobId;

    // Wait for error records in the tagged sink
    const found_errors = try readStreamBlocking(ctx, "clf-err-out", "proc_classify", "error:", "8000");

    if (!found_errors) {
        std.debug.print("\n[TIMEOUT] Classify tagged sink did not receive error records\n", .{});
        var status = try ctx.cli.run(&.{ "processing", "status", job_id, "-n", "proc_classify" });
        defer status.deinit();
        std.debug.print("Job status: {s}\n", .{status.stdout});
        ctx.dumpServerLogs();
        return error.PipelineTimeout;
    }

    // Wait for all records in the firehose sink
    const found_all = try readStreamBlocking(ctx, "clf-all-out", "proc_classify", "login succeeded", "5000");

    if (!found_all) {
        std.debug.print("\n[TIMEOUT] Classify firehose sink did not receive all records\n", .{});
        return error.PipelineTimeout;
    }

    // Verify firehose sink has ALL records (error + non-error)
    var all_result = try ctx.cli.run(&.{ "stream", "read", "clf-all-out", "-n", "proc_classify", "--start", "0-0", "--limit", "100" });
    defer all_result.deinit();
    try stdx.testing.assertSucceeded(all_result);
    try stdx.testing.assertContains(all_result, "login succeeded");
    try stdx.testing.assertContains(all_result, "error: disk full");
    try stdx.testing.assertContains(all_result, "all systems normal");
    try stdx.testing.assertContains(all_result, "error: timeout exceeded");

    // Verify error sink ONLY has error records
    var err_result = try ctx.cli.run(&.{ "stream", "read", "clf-err-out", "-n", "proc_classify", "--start", "0-0", "--limit", "100" });
    defer err_result.deinit();
    try stdx.testing.assertSucceeded(err_result);
    try stdx.testing.assertContains(err_result, "error: disk full");
    try stdx.testing.assertContains(err_result, "error: timeout exceeded");
    // Non-error records should NOT be in the error sink
    try testing.expect(!err_result.stdoutContains("login succeeded"));
    try testing.expect(!err_result.stdoutContains("all systems normal"));

    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_classify" });
}

test "e2e/processing: classify multi-tag routing with AND match" {
    // Pipeline: source → classify (tags: critical, errors) → three sinks:
    //   - all-sink:      no match (firehose — gets everything)
    //   - error-sink:    match: [errors] (gets errors + critical)
    //   - critical-sink: match: [critical, errors] (AND match — gets ONLY critical errors)
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "ns", "create", "proc_clftag" });

    try ctx.exec(&.{ "stream", "append", "clftag-in", "info: all good", "-n", "proc_clftag" });
    try ctx.exec(&.{ "stream", "append", "clftag-in", "error: minor glitch", "-n", "proc_clftag" });
    try ctx.exec(&.{ "stream", "append", "clftag-in", "critical error: system down", "-n", "proc_clftag" });

    const job_def =
        \\kind: Processing
        \\name: e2e-classify-and
        \\namespace: proc_clftag
        \\sources.[0].stream.name: clftag-in
        \\operators.[0].type: classify
        \\operators.[0].name: severity-tagger
        \\operators.[0].rules.[0].condition: value_contains:error
        \\operators.[0].rules.[0].tag: errors
        \\operators.[0].rules.[1].condition: value_contains:critical
        \\operators.[0].rules.[1].tag: critical
        \\sinks.[0].name: all-sink
        \\sinks.[0].stream.name: clftag-all
        \\sinks.[1].name: error-sink
        \\sinks.[1].stream.name: clftag-errors
        \\sinks.[1].match.[0]: errors
        \\sinks.[2].name: critical-sink
        \\sinks.[2].stream.name: clftag-critical
        \\sinks.[2].match.[0]: critical
        \\sinks.[2].match.[1]: errors
        \\batch_size: 100
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-classify-and.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_clftag" });
    const job_id = extractJobId(submit_output) orelse return error.NoJobId;

    // Wait for critical record in the AND-matched sink
    const found_crit = try readStreamBlocking(ctx, "clftag-critical", "proc_clftag", "critical error", "8000");

    if (!found_crit) {
        std.debug.print("\n[TIMEOUT] Classify AND-match sink did not receive critical records\n", .{});
        var status = try ctx.cli.run(&.{ "processing", "status", job_id, "-n", "proc_clftag" });
        defer status.deinit();
        std.debug.print("Job status: {s}\n", .{status.stdout});
        ctx.dumpServerLogs();
        return error.PipelineTimeout;
    }

    // Firehose sink should have all 3 records
    const found_all = try readStreamBlocking(ctx, "clftag-all", "proc_clftag", "info: all good", "5000");
    if (!found_all) {
        std.debug.print("\n[TIMEOUT] Firehose sink did not receive all records\n", .{});
        return error.PipelineTimeout;
    }

    // Error sink: gets "error: minor glitch" + "critical error: system down" (both have "error")
    const found_err = try readStreamBlocking(ctx, "clftag-errors", "proc_clftag", "minor glitch", "5000");
    if (!found_err) {
        std.debug.print("\n[TIMEOUT] Error sink did not receive error records\n", .{});
        return error.PipelineTimeout;
    }

    // Verify critical sink has ONLY the critical error (requires both match criteria)
    var crit_result = try ctx.cli.run(&.{ "stream", "read", "clftag-critical", "-n", "proc_clftag", "--start", "0-0", "--limit", "100" });
    defer crit_result.deinit();
    try stdx.testing.assertSucceeded(crit_result);
    try stdx.testing.assertContains(crit_result, "critical error: system down");
    try testing.expect(!crit_result.stdoutContains("minor glitch"));
    try testing.expect(!crit_result.stdoutContains("all good"));

    // Verify error sink has both errors but NOT info
    var err_result = try ctx.cli.run(&.{ "stream", "read", "clftag-errors", "-n", "proc_clftag", "--start", "0-0", "--limit", "100" });
    defer err_result.deinit();
    try stdx.testing.assertSucceeded(err_result);
    try stdx.testing.assertContains(err_result, "minor glitch");
    try stdx.testing.assertContains(err_result, "critical error");
    try testing.expect(!err_result.stdoutContains("all good"));

    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_clftag" });
}

// =============================================================================
// Compound Expression (OR / AND) Filter E2E Tests
// =============================================================================

test "e2e/processing: filter with OR condition — keeps records matching either branch" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "ns", "create", "proc_or" });

    // Write records with different event types
    try ctx.exec(&.{ "stream", "append", "or-input", "{\"eventType\":\"payment.deposit\",\"id\":1}", "-n", "proc_or" });
    try ctx.exec(&.{ "stream", "append", "or-input", "{\"eventType\":\"kyc.verified\",\"id\":2}", "-n", "proc_or" });
    try ctx.exec(&.{ "stream", "append", "or-input", "{\"eventType\":\"refund.issued\",\"id\":3}", "-n", "proc_or" });
    try ctx.exec(&.{ "stream", "append", "or-input", "{\"eventType\":\"payment.transfer\",\"id\":4}", "-n", "proc_or" });

    // Submit a pipeline with an OR filter: keep payment OR kyc events
    const job_def =
        \\kind: Processing
        \\name: e2e-or-filter
        \\namespace: proc_or
        \\sources.[0].stream.name: or-input
        \\operators.[0].type: filter
        \\operators.[0].name: payment-or-kyc
        \\operators.[0].condition: value_contains:payment OR value_contains:kyc
        \\sinks.[0].stream.name: or-output
        \\batch_size: 100
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-or-filter.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_or" });
    const job_id = extractJobId(submit_output) orelse return error.NoJobId;

    // Wait for data to flow through
    const found = try readStreamBlocking(ctx, "or-output", "proc_or", "payment.deposit", "8000");

    if (!found) {
        std.debug.print("\n[TIMEOUT] OR filter pipeline did not produce output\n", .{});
        var status = try ctx.cli.run(&.{ "processing", "status", job_id, "-n", "proc_or" });
        defer status.deinit();
        std.debug.print("Job status: {s}\n", .{status.stdout});
        ctx.dumpServerLogs();
        return error.PipelineTimeout;
    }

    // Verify output contains payment and kyc records, but NOT refund
    var read_result = try ctx.cli.run(&.{ "stream", "read", "or-output", "-n", "proc_or", "--start", "0-0", "--limit", "100" });
    defer read_result.deinit();

    try stdx.testing.assertSucceeded(read_result);
    try stdx.testing.assertContains(read_result, "payment.deposit");
    try stdx.testing.assertContains(read_result, "kyc.verified");
    try stdx.testing.assertContains(read_result, "payment.transfer");
    // Refund should have been filtered out
    try testing.expect(!read_result.stdoutContains("refund.issued"));

    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_or" });
}

test "e2e/processing: filter with AND condition — keeps records matching all branches" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "ns", "create", "proc_and" });

    // Write records — only one has BOTH "payment" AND "approved"
    try ctx.exec(&.{ "stream", "append", "and-input", "payment approved tx-1", "-n", "proc_and" });
    try ctx.exec(&.{ "stream", "append", "and-input", "payment pending tx-2", "-n", "proc_and" });
    try ctx.exec(&.{ "stream", "append", "and-input", "refund approved tx-3", "-n", "proc_and" });
    try ctx.exec(&.{ "stream", "append", "and-input", "refund pending tx-4", "-n", "proc_and" });

    // Submit pipeline with AND filter
    const job_def =
        \\kind: Processing
        \\name: e2e-and-filter
        \\namespace: proc_and
        \\sources.[0].stream.name: and-input
        \\operators.[0].type: filter
        \\operators.[0].name: payment-and-approved
        \\operators.[0].condition: value_contains:payment AND value_contains:approved
        \\sinks.[0].stream.name: and-output
        \\batch_size: 100
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-and-filter.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_and" });
    const job_id = extractJobId(submit_output) orelse return error.NoJobId;

    // Wait for data to flow through
    const found = try readStreamBlocking(ctx, "and-output", "proc_and", "payment approved", "8000");

    if (!found) {
        std.debug.print("\n[TIMEOUT] AND filter pipeline did not produce output\n", .{});
        var status = try ctx.cli.run(&.{ "processing", "status", job_id, "-n", "proc_and" });
        defer status.deinit();
        std.debug.print("Job status: {s}\n", .{status.stdout});
        ctx.dumpServerLogs();
        return error.PipelineTimeout;
    }

    // Verify output contains ONLY the record with both "payment" AND "approved"
    var read_result = try ctx.cli.run(&.{ "stream", "read", "and-output", "-n", "proc_and", "--start", "0-0", "--limit", "100" });
    defer read_result.deinit();

    try stdx.testing.assertSucceeded(read_result);
    try stdx.testing.assertContains(read_result, "payment approved tx-1");
    // Other records should not be present
    try testing.expect(!read_result.stdoutContains("pending"));
    try testing.expect(!read_result.stdoutContains("refund"));

    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_and" });
}

// =============================================================================
// Doc-contract regression tests
//
// Each test below asserts the behavior the docs advertise
// (https://docs.floruntime.io/orchestration/processing/). They were written from a
// live audit of the running engine that surfaced a batch of doc-vs-reality bugs
// (KV/queue sink no-ops, `json:$.` conditions, TS field/tag mapping, flow-style YAML);
// the bugs are fixed and these lock the behavior in. Do not weaken the assertions.
// =============================================================================

/// Poll `kv get <key>` until the key exists and its value contains `expected`.
fn kvGetBlocking(ctx: *stdx.testing.TestContext, key: []const u8, ns: []const u8, expected: []const u8, timeout_ms: u64) !bool {
    const poll_interval_ns: u64 = 100 * std.time.ns_per_ms;
    const max_attempts = @max(timeout_ms / 100, 1);
    for (0..max_attempts) |_| {
        var result = try ctx.cli.run(&.{ "kv", "get", key, "-n", ns });
        defer result.deinit();
        if (result.succeeded() and result.stdoutContains(expected)) return true;
        @import("stdx").time.sleep(poll_interval_ns);
    }
    var result = try ctx.cli.run(&.{ "kv", "get", key, "-n", ns });
    defer result.deinit();
    return result.succeeded() and result.stdoutContains(expected);
}

/// Poll `queue list` until the named queue appears (queues are auto-created on first enqueue,
/// so the queue's existence is proof the sink enqueued at least one record).
fn queueAppearsBlocking(ctx: *stdx.testing.TestContext, queue_name: []const u8, ns: []const u8, timeout_ms: u64) !bool {
    const poll_interval_ns: u64 = 100 * std.time.ns_per_ms;
    const max_attempts = @max(timeout_ms / 100, 1);
    for (0..max_attempts) |_| {
        var result = try ctx.cli.run(&.{ "queue", "list", "-n", ns });
        defer result.deinit();
        if (result.succeeded() and result.stdoutContains(queue_name)) return true;
        @import("stdx").time.sleep(poll_interval_ns);
    }
    var result = try ctx.cli.run(&.{ "queue", "list", "-n", ns });
    defer result.deinit();
    return result.succeeded() and result.stdoutContains(queue_name);
}

// Regression: the KV sink used to be a silent no-op.
// `writeSinkRecordFromStream` (handler.zig) switches only on .stream/.ts; .kv falls
// into `else => {}`. records_processed increments but nothing is ever written to KV.
// Docs advertise the KV sink with a full example.
test "e2e/processing: kv sink writes records to KV" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "ns", "create", "proc_bug_kvsink" });

    // keyby sets the record key to the user_id; the KV sink uses key_prefix + ":" + key.
    try ctx.exec(&.{ "stream", "append", "kvsink-input", "{\"user_id\":\"u1\",\"name\":\"alice\"}", "-n", "proc_bug_kvsink" });

    const job_def =
        \\kind: Processing
        \\name: e2e-bug-kvsink
        \\namespace: proc_bug_kvsink
        \\sources.[0].stream.name: kvsink-input
        \\operators.[0].type: keyby
        \\operators.[0].name: by-user
        \\operators.[0].key_expression: $.user_id
        \\sinks.[0].kv.namespace: proc_bug_kvsink
        \\sinks.[0].kv.key_prefix: user
        \\batch_size: 100
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-bug-kvsink.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_bug_kvsink" });
    const job_id = extractJobId(submit_output) orelse return error.NoJobId;

    // Documented behavior: the record is written under key `user:u1`.
    const found = try kvGetBlocking(ctx, "user:u1", "proc_bug_kvsink", "alice", 6000);

    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_bug_kvsink" });
    try testing.expect(found); // KV sink must persist the record.
}

// A sub-second ttl_ms used to reach KV as 0 seconds: no expiry at all.
test "e2e/processing: a kv sink's sub-second ttl_ms expires the keys it writes" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "ns", "create", "proc_kvttl" });
    try ctx.exec(&.{ "stream", "append", "kvttl-input", "{\"user_id\":\"u1\",\"name\":\"alice\"}", "-n", "proc_kvttl" });

    const job_def =
        \\kind: Processing
        \\name: e2e-kvsink-ttl
        \\namespace: proc_kvttl
        \\sources.[0].stream.name: kvttl-input
        \\operators.[0].type: keyby
        \\operators.[0].name: by-user
        \\operators.[0].key_expression: $.user_id
        \\sinks.[0].kv.namespace: proc_kvttl
        \\sinks.[0].kv.key_prefix: user
        \\sinks.[0].kv.ttl_ms: 900
        \\batch_size: 100
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-kvsink-ttl.yaml");
    defer cleanupTempFile(testing.allocator, path);
    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_kvttl" });
    const job_id = extractJobId(submit_output) orelse return error.NoJobId;

    const written = try kvGetBlocking(ctx, "user:u1", "proc_kvttl", "alice", 6000);
    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_kvttl" });
    try testing.expect(written);
    @import("stdx").time.sleep(2000 * std.time.ns_per_ms);
    var gone = try ctx.cli.run(&.{ "kv", "get", "user:u1", "-n", "proc_kvttl", "--output", "table" });
    defer gone.deinit();
    try std.testing.expectEqual(@as(u8, 1), gone.exit_code); // not found
}

// Regression: the queue sink used to be a silent no-op.
// Docs advertise the Queue sink with a full example.
test "e2e/processing: queue sink enqueues records" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "ns", "create", "proc_bug_qsink" });

    try ctx.exec(&.{ "stream", "append", "qsink-input", "{\"task\":\"do-thing\"}", "-n", "proc_bug_qsink" });

    const job_def =
        \\kind: Processing
        \\name: e2e-bug-qsink
        \\namespace: proc_bug_qsink
        \\sources.[0].stream.name: qsink-input
        \\sinks.[0].queue.name: bug-task-queue
        \\sinks.[0].queue.priority: 5
        \\batch_size: 100
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-bug-qsink.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_bug_qsink" });
    const job_id = extractJobId(submit_output) orelse return error.NoJobId;

    // Documented behavior: the record is enqueued into `bug-task-queue`.
    const appeared = try queueAppearsBlocking(ctx, "bug-task-queue", "proc_bug_qsink", 6000);

    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_bug_qsink" });
    try testing.expect(appeared); // queue sink must enqueue the record.
    // Counted where a client's enqueue is, live and as the log replays: a
    // queue registered under another key shows by name with nothing in it.
    try expectQueueCounts(ctx, "bug-task-queue", "proc_bug_qsink", 1, 1);
    try ctx.restartServer();
    try expectQueueCounts(ctx, "bug-task-queue", "proc_bug_qsink", 1, 1);
}

/// `queue` in `ns` lists once, with `enqueued` messages, `ready` of them ready.
fn expectQueueCounts(ctx: *stdx.testing.TestContext, queue: []const u8, ns: []const u8, enqueued: u64, ready: u64) !void {
    const listed = try ctx.execCapture(&.{ "queue", "list", "-o", "json", "-n", ns });
    const Stats = struct { name: []const u8, enqueued: u64, ready: u64 };
    const stats = try std.json.parseFromSlice([]const Stats, testing.allocator, listed, .{ .ignore_unknown_fields = true });
    defer stats.deinit();
    var found: usize = 0;
    for (stats.value) |q| {
        if (!std.mem.eql(u8, q.name, queue)) continue;
        found += 1;
        try testing.expectEqual(enqueued, q.enqueued);
        try testing.expectEqual(ready, q.ready);
    }
    try testing.expectEqual(@as(usize, 1), found);
}

// Regression: `json:$.<path>` conditions in `filter` used to match nothing.
// The doc uses `$.`-prefixed JSONPaths in conditions (e.g. `json:$.latency_ms>5000`),
// but the condition parser only matches plain paths (`json:amount>100`). With `$.`
// the filter drops every record.
test "e2e/processing: filter json:$. condition keeps matching records" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "ns", "create", "proc_bug_filt" });

    try ctx.exec(&.{ "stream", "append", "filt-input", "{\"amount\":250}", "-n", "proc_bug_filt" });
    try ctx.exec(&.{ "stream", "append", "filt-input", "{\"amount\":5}", "-n", "proc_bug_filt" });

    const job_def =
        \\kind: Processing
        \\name: e2e-bug-filter-dollar
        \\namespace: proc_bug_filt
        \\sources.[0].stream.name: filt-input
        \\operators.[0].type: filter
        \\operators.[0].name: big-amounts
        \\operators.[0].condition: json:$.amount>100
        \\sinks.[0].stream.name: filt-output
        \\batch_size: 100
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-bug-filter-dollar.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_bug_filt" });
    const job_id = extractJobId(submit_output) orelse return error.NoJobId;

    // Best-effort wait for the matching record to flow through.
    _ = try readStreamBlocking(ctx, "filt-output", "proc_bug_filt", "\"amount\":250", "6000");

    var read_result = try ctx.cli.run(&.{ "stream", "read", "filt-output", "-n", "proc_bug_filt", "--start", "0-0", "--limit", "20" });
    defer read_result.deinit();

    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_bug_filt" });

    try stdx.testing.assertSucceeded(read_result);
    // Documented: amount 250 passes the `$.amount>100` filter…
    try stdx.testing.assertContains(read_result, "\"amount\":250"); // `$.amount>100` keeps the matching record.
    // …and amount 5 is filtered out.
    try testing.expect(!read_result.stdoutContains("\"amount\":5"));
}

// Regression: `json:$.<path>` conditions in `classify` rules used to never set the tag,
// so tag-routed sinks (`match:`) receive nothing. The doc's routing example uses
// `json:$.latency_ms>5000`. (Plain-path classify routing works — see the passing
// non-bug classify tests — so this isolates the `$.` prefix as the cause.)
test "e2e/processing: classify json:$. routing delivers to matched sink" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "ns", "create", "proc_bug_cls" });

    try ctx.exec(&.{ "stream", "append", "cls-input", "{\"level\":\"error\",\"service\":\"api\"}", "-n", "proc_bug_cls" });

    const job_def =
        \\kind: Processing
        \\name: e2e-bug-classify-dollar
        \\namespace: proc_bug_cls
        \\sources.[0].stream.name: cls-input
        \\operators.[0].type: classify
        \\operators.[0].name: route
        \\operators.[0].rules.[0].condition: json:$.level=error
        \\operators.[0].rules.[0].tag: errors
        \\sinks.[0].stream.name: cls-main
        \\sinks.[1].stream.name: cls-errors
        \\sinks.[1].match.[0]: errors
        \\batch_size: 100
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-bug-classify-dollar.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_bug_cls" });
    const job_id = extractJobId(submit_output) orelse return error.NoJobId;

    // Sanity: classify never drops, so the unfiltered main sink must always receive the record.
    const main_found = try readStreamBlocking(ctx, "cls-main", "proc_bug_cls", "error", "6000");
    // Best-effort wait for the tagged record to reach the errors sink.
    _ = try readStreamBlocking(ctx, "cls-errors", "proc_bug_cls", "error", "6000");

    var errors_read = try ctx.cli.run(&.{ "stream", "read", "cls-errors", "-n", "proc_bug_cls", "--start", "0-0", "--limit", "20" });
    defer errors_read.deinit();

    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_bug_cls" });

    try testing.expect(main_found); // control: main sink always gets it
    try stdx.testing.assertSucceeded(errors_read);
    // Documented: the `$.level=error` rule tags the record `errors`, routing it to the errors sink.
    try stdx.testing.assertContains(errors_read, "error"); // `$.level=error` tags the record so it reaches the errors sink.
}

// Regression: the TS sink used to ignore the configured `fields:` map (and tag mapping), writing
// field literally as "value" with 0.0 when the value can't be extracted. The doc says
// `fields: { cpu: cpu_percent }` over `{"cpu_percent":72.5}` writes field cpu = 72.5.
// (The existing "ts sink - JSON records flow" test only checks that *some* data exists;
// this one asserts the actual mapped value, which is the documented contract.)
test "e2e/processing: ts sink maps configured field value" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "ns", "create", "proc_bug_tssink" });

    try ctx.exec(&.{ "stream", "append", "tssink-input", "{\"hostname\":\"web-01\",\"cpu_percent\":72.5}", "-n", "proc_bug_tssink" });

    const job_def =
        \\kind: Processing
        \\name: e2e-bug-tssink
        \\namespace: proc_bug_tssink
        \\sources.[0].stream.name: tssink-input
        \\sinks.[0].ts.measurement: bug_cpu
        \\sinks.[0].ts.tags.host: hostname
        \\sinks.[0].ts.fields.cpu: cpu_percent
        \\batch_size: 100
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-bug-tssink.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_bug_tssink" });
    const job_id = extractJobId(submit_output) orelse return error.NoJobId;

    // Wait for the sink to write the `cpu` field point.
    _ = try readTsBlocking(ctx, "bug_cpu", "proc_bug_tssink", "cpu", 6000);

    var read_result = try ctx.cli.run(&.{
        "ts",     "read", "bug_cpu", "-n",  "proc_bug_tssink", "--tags", "host=web-01",
        "--from", "0",    "--field", "cpu", "--limit",         "100",    "--output",
        "json",
    });
    defer read_result.deinit();

    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_bug_tssink" });

    try stdx.testing.assertSucceeded(read_result);
    // Documented: `fields: { cpu: cpu_percent }` writes field `cpu` = 72.5 with tag host=web-01,
    // not a hardcoded "value"=0.0. Reading field `cpu` with the tag filter must return 72.5.
    try stdx.testing.assertContains(read_result, "72.5"); // configured field mapping writes the real value.
}

// Regression: the docs' own minimal examples use YAML flow-style inline maps
// (`sources: - stream: { name: events }`), but the processing parser only accepts
// block-style nested mappings — flow style fails with "source is missing stream name".
// This is the verbatim "Stream to Stream (Passthrough)" example from the docs.
test "e2e/processing: doc flow-style YAML parses" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Verbatim from https://docs.floruntime.io/orchestration/processing/ ("Pipeline Patterns").
    const flow_yaml =
        \\kind: Processing
        \\name: mirror
        \\sources:
        \\  - stream: { name: events }
        \\sinks:
        \\  - stream: { name: events-copy }
        \\
    ;
    const path = try writeTempYaml(testing.allocator, flow_yaml, "e2e-bug-flowstyle.yaml");
    defer cleanupTempFile(testing.allocator, path);

    // `validate processing` runs the same parser the server uses, offline.
    var result = try ctx.cli.run(&.{ "validate", "processing", "--file", path });
    defer result.deinit();

    // Documented behavior: this example is valid and should parse.
    try testing.expect(!result.stdoutContains("missing stream name"));
    try stdx.testing.assertContains(result, "PASSED"); // flow-style example parses.
}

// =============================================================================
// Cross-shard sink routing (#11)
// =============================================================================

// On a multi-shard node, a KV sink must write to the shard that OWNS the key
// (the same shard a later `kv get` routes to), not the shard running the
// pipeline. The 8 distinct keyby keys below hash across all 4 shards, so most
// are written cross-shard — pre-fix those were unreadable; now all resolve.
test "e2e/processing: kv sink routes to the owning shard (multi-shard)" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .shards = 4 },
    });
    defer ctx.deinit();

    try ctx.exec(&.{ "ns", "create", "xshard" });

    const ids = [_][]const u8{ "k0", "k1", "k2", "k3", "k4", "k5", "k6", "k7" };
    inline for (ids) |id| {
        try ctx.exec(&.{ "stream", "append", "xshard-src", "{\"id\":\"" ++ id ++ "\",\"v\":\"val-" ++ id ++ "\"}", "-n", "xshard" });
    }

    const job_def =
        \\kind: Processing
        \\name: xshard-kv
        \\namespace: xshard
        \\sources.[0].stream.name: xshard-src
        \\operators.[0].type: keyby
        \\operators.[0].name: by-id
        \\operators.[0].key_expression: $.id
        \\sinks.[0].kv.namespace: xshard
        \\sinks.[0].kv.key_prefix: u
        \\batch_size: 100
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-xshard-kv.yaml");
    defer cleanupTempFile(testing.allocator, path);

    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "xshard" });
    const job_id = extractJobId(submit_output) orelse return error.NoJobId;

    // Every record's KV key must be readable, including keys whose hash shard
    // differs from the shard running the pipeline.
    inline for (ids) |id| {
        const found = try kvGetBlocking(ctx, "u:" ++ id, "xshard", "val-" ++ id, 8000);
        if (!found) {
            std.debug.print("\n[FAILED] cross-shard KV sink key 'u:{s}' not found\n", .{id});
            ctx.dumpServerLogs();
            return error.KvKeyMissing;
        }
    }

    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "xshard" });
    // Each write went through its owning shard's log, so a restart replays it.
    try ctx.restartServer();
    // Check every key, collecting all that didn't survive, before failing: a
    // contiguous missing suffix points at a replay that stopped early, a
    // scatter points elsewhere. On any loss, dump the restarted server's own
    // boot log (how many entries it replayed, any gap/writes_stopped), which
    // the test's stderr alone doesn't carry.
    var missing: usize = 0;
    inline for (ids) |id| {
        const want = "{\"id\":\"" ++ id ++ "\",\"v\":\"val-" ++ id ++ "\"}";
        var result = try ctx.execResult(&.{ "kv", "get", "u:" ++ id, "-n", "xshard" });
        const got = std.mem.trim(u8, result.stdout, &std.ascii.whitespace);
        if (!std.mem.eql(u8, got, want)) {
            missing += 1;
            std.debug.print("[xshard-restart] u:{s} not restored: exit_ok={} stdout='{s}' stderr='{s}'\n", .{ id, result.succeeded(), got, std.mem.trim(u8, result.stderr, &std.ascii.whitespace) });
        }
        result.deinit();
    }
    if (missing > 0) {
        std.debug.print("[xshard-restart] {d}/{d} sink keys missing after a graceful restart; restarted server log follows\n", .{ missing, ids.len });
        ctx.dumpServerLogs();
        return error.SinkKeysLostOnRestart;
    }
}

test "e2e/processing: a source reads every record of a batch over 100" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    try ctx.exec(&.{ "ns", "create", "proc_big" });

    var bufs: [150][16]u8 = undefined;
    var args: [5 + 150][]const u8 = undefined;
    args[0] = "stream";
    args[1] = "append";
    args[2] = "big-input";
    args[3] = "-n";
    args[4] = "proc_big";
    for (0..150) |i| args[5 + i] = std.fmt.bufPrint(&bufs[i], "pb-{d:0>3}", .{i}) catch unreachable;
    try ctx.exec(&args);

    const job_def =
        \\kind: Processing
        \\name: e2e-big-batch
        \\namespace: proc_big
        \\sources.[0].stream.name: big-input
        \\sinks.[0].stream.name: big-output
        \\batch_size: 100
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-big-batch.yaml");
    defer cleanupTempFile(testing.allocator, path);
    const submit_output = try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_big" });
    const job_id = extractJobId(submit_output) orelse return error.NoJobId;

    // Every record arrives, in order, once.
    var n: usize = 0;
    var waited: usize = 0;
    while (waited < 100) : (waited += 1) {
        var r = try ctx.cli.run(&.{ "stream", "read", "big-output", "-n", "proc_big", "--start", "0-0", "--limit", "1000", "-o", "json" });
        defer r.deinit();
        n = r.stdoutCount("pb-");
        if (n >= 150) {
            var prev: usize = 0;
            for (0..150) |i| {
                var b: [16]u8 = undefined;
                const needle = std.fmt.bufPrint(&b, "\"pb-{d:0>3}\"", .{i}) catch unreachable;
                try testing.expectEqual(@as(usize, 1), std.mem.count(u8, r.stdout, needle));
                const at = std.mem.indexOf(u8, r.stdout, needle).?;
                try testing.expect(at >= prev);
                prev = at;
            }
            break;
        }
        stdx.time.sleep(100 * std.time.ns_per_ms);
    }
    try testing.expectEqual(@as(usize, 150), n);
    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_big" });
}

test "e2e/processing: ts sink drops a value past f64's range, and a ts source writes JSON" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    try ctx.exec(&.{ "ns", "create", "proc_tsfin" });

    // Into TS through a sink: the out-of-range value is dropped.
    try ctx.exec(&.{ "stream", "append", "fin-in", "{\"v\":1e400}", "-n", "proc_tsfin" });
    try ctx.exec(&.{ "stream", "append", "fin-in", "{\"v\":2.5}", "-n", "proc_tsfin" });
    const sink_def =
        \\kind: Processing
        \\name: e2e-ts-finite
        \\namespace: proc_tsfin
        \\sources.[0].stream.name: fin-in
        \\sinks.[0].ts.measurement: fin_m
        \\sinks.[0].ts.value_field: v
    ;
    const sink_path = try writeDottedToTempYaml(testing.allocator, sink_def, "e2e-ts-finite.yaml");
    defer cleanupTempFile(testing.allocator, sink_path);
    _ = extractJobId(try ctx.execCapture(&.{ "processing", "submit", sink_path, "-n", "proc_tsfin" })) orelse return error.NoJobId;
    if (!try readTsBlocking(ctx, "fin_m", "proc_tsfin", "value", 5000)) return error.PipelineTimeout;

    // Out of TS through a source: every record is JSON.
    const src_def =
        \\kind: Processing
        \\name: e2e-ts-source-json
        \\namespace: proc_tsfin
        \\sources.[0].ts.measurement: fin_m
        \\sources.[0].ts.lateness_ms: 0
        \\sources.[0].ts.field: value
        \\sources.[0].ts.poll_interval_ms: 200
        \\sinks.[0].stream.name: fin-out
    ;
    const src_path = try writeDottedToTempYaml(testing.allocator, src_def, "e2e-ts-source-json.yaml");
    defer cleanupTempFile(testing.allocator, src_path);
    _ = extractJobId(try ctx.execCapture(&.{ "processing", "submit", src_path, "-n", "proc_tsfin" })) orelse return error.NoJobId;
    if (!try readStreamBlocking(ctx, "fin-out", "proc_tsfin", "fin_m", "8000")) return error.PipelineTimeout;

    var out = try ctx.cli.run(&.{ "stream", "read", "fin-out", "-n", "proc_tsfin", "--start", "0-0", "--limit", "20" });
    defer out.deinit();
    try testing.expectEqual(@as(u8, 0), out.exit_code);
    try testing.expect(out.contains("2.5"));
    try testing.expect(!out.contains("inf"));
    try testing.expectEqual(@as(usize, 1), std.mem.count(u8, out.stdout, "\"measurement\""));
}

/// Waits until the job's status says `want`.
fn waitForStatus(ctx: *stdx.testing.TestContext, id: []const u8, ns: []const u8, want: []const u8) !void {
    const deadline = stdx.time.monotonicMs() + 8000;
    while (true) {
        var s = try ctx.cli.run(&.{ "processing", "status", id, "-n", ns });
        defer s.deinit();
        if (s.stdoutContains(want)) return;
        if (stdx.time.monotonicMs() >= deadline) {
            std.debug.print("\nwant '{s}' in: {s}{s}\n", .{ want, s.stdout, s.stderr });
            return error.StatusTimeout;
        }
        stdx.time.sleep(100 * std.time.ns_per_ms);
    }
}

test "e2e/processing: a stream sink writes a record of a client's largest append, drops a larger one, and the job goes on" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    const ns = "proc_large";
    try ctx.exec(&.{ "ns", "create", ns });
    const DROPPED = "record too large: a stream append holds at most 64 KiB";
    var ids: [2][64]u8 = undefined;

    // The largest record a client can append to a stream with a one-letter
    // name. A stream's name counts too, so the same record fits the job's
    // sink `t` to the byte, and is one byte too large for `tt`.
    const big: [65_536 - 25]u8 = @splat('x');
    try ctx.exec(&.{ "stream", "append", "s", &big, "-n", ns });
    var refused = try ctx.cli.run(&.{ "stream", "append", "ss", &big, "-n", ns });
    defer refused.deinit();
    try stdx.testing.assertContains(refused, "takes at most 64 KiB");
    try ctx.exec(&.{ "stream", "append", "s", "after", "-n", ns });
    const id = try submitJob(ctx, ns, "kind: Processing\nname: large\nnamespace: " ++ ns ++
        "\nsources.[0].stream.name: s\nsinks.[0].stream.name: t\nsinks.[1].stream.name: tt", "large.yaml", &ids[0]);
    for ([_][]const u8{ "t", "tt" }) |name| if (!try readStreamBlocking(ctx, name, ns, "after", "8000")) return error.PipelineTimeout;
    try waitForStatus(ctx, id, ns, "1 record dropped by a sink, the last by stream sink 'tt': " ++ DROPPED);
    for ([_][]const []const u8{
        &.{ "stream", "read", "t", "-n", ns, "--start", "0-0", "--limit", "10", "-o", "json" },
        &.{ "stream", "group", "read", "t", "-n", ns, "--group", "g", "--consumer", "c", "--limit", "10", "-o", "json" },
    }) |args| {
        var r = try ctx.cli.run(args);
        defer r.deinit();
        try testing.expect(std.mem.indexOf(u8, r.stdout, &big) != null);
        try testing.expect(r.stdoutContains("after"));
    }
    var short = try ctx.cli.run(&.{ "stream", "read", "tt", "-n", ns, "--start", "0-0", "--limit", "10", "-o", "json" });
    defer short.deinit();
    try testing.expect(short.stdoutContains("after") and !short.stdoutContains("xxxx"));

    // One a map made five times as large is more than an answer holds: a
    // reader would never get past it.
    try ctx.exec(&.{ "stream", "append", "m", "{\"v\":\"" ++ @as([60_000]u8, @splat('y')) ++ "\"}", "-n", ns });
    try ctx.exec(&.{ "stream", "append", "m", "{\"v\":\"later\"}", "-n", ns });
    const map_id = try submitJob(ctx, ns, "kind: Processing\nname: copies\nnamespace: " ++ ns ++
        \\
        \\sources.[0].stream.name: m
        \\sinks.[0].stream.name: copies
        \\operators.[0].type: map
        \\operators.[0].name: c
        \\operators.[0].a: "$.v"
        \\operators.[0].b: "$.v"
        \\operators.[0].c: "$.v"
        \\operators.[0].d: "$.v"
        \\operators.[0].e: "$.v"
    , "copies.yaml", &ids[1]);
    if (!try readStreamBlocking(ctx, "copies", ns, "later", "8000")) return error.PipelineTimeout;
    try waitForStatus(ctx, map_id, ns, "1 record dropped by a sink, the last by stream sink 'copies': " ++ DROPPED);
}

test "e2e/processing: ts sink with fields drops a value past f64's range" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    try ctx.exec(&.{ "ns", "create", "proc_tsfields" });

    try ctx.exec(&.{ "stream", "append", "fields-in", "{\"v\":1e400}", "-n", "proc_tsfields" });
    try ctx.exec(&.{ "stream", "append", "fields-in", "{\"v\":2.5}", "-n", "proc_tsfields" });
    const job_def =
        \\kind: Processing
        \\name: e2e-ts-fields-finite
        \\namespace: proc_tsfields
        \\sources.[0].stream.name: fields-in
        \\sinks.[0].ts.measurement: fields_m
        \\sinks.[0].ts.fields.val: v
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-ts-fields-finite.yaml");
    defer cleanupTempFile(testing.allocator, path);
    const job_id = extractJobId(try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_tsfields" })) orelse return error.NoJobId;
    // Records are taken in order: once 2.5 is in, 1e400 was handled.
    if (!try readTsBlocking(ctx, "fields_m", "proc_tsfields", "val", 5000)) return error.PipelineTimeout;

    var read = try ctx.cli.run(&.{ "ts", "read", "fields_m", "-n", "proc_tsfields", "--from", "0", "--field", "val", "--limit", "100", "--output", "json" });
    defer read.deinit();
    try testing.expectEqual(@as(u8, 0), read.exit_code);
    try testing.expect(read.stdoutContains("2.5"));
    try testing.expectEqual(@as(usize, 1), std.mem.count(u8, read.stdout, "\"value\""));
    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_tsfields" });
}

test "e2e/processing: kv_lookup is refused on a server of more than one shard" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 2 } });
    defer ctx.deinit();
    const job_def =
        \\kind: Processing
        \\name: e2e-kvlookup-shards
        \\sources.[0].stream.name: in
        \\sinks.[0].stream.name: out
        \\operators.[0].type: kv_lookup
        \\operators.[0].name: check
        \\operators.[0].lookup_key: account:${$.id}
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job_def, "e2e-kvlookup-shards.yaml");
    defer cleanupTempFile(testing.allocator, path);
    var r = try ctx.cli.run(&.{ "processing", "submit", path });
    defer r.deinit();
    try testing.expectEqual(@as(u8, 3), r.exit_code);
    try testing.expect(r.contains("kv_lookup needs a one-shard server"));
    var listed = try ctx.cli.run(&.{ "processing", "list" });
    defer listed.deinit();
    try testing.expectEqual(@as(u8, 0), listed.exit_code);
    try testing.expect(!listed.contains("e2e-kvlookup-shards"));
}

test "e2e/processing: on 4 shards, stream sinks run on every shard, in a namespace and in default" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4 } });
    defer ctx.deinit();
    try ctx.exec(&.{ "ns", "create", "rv4" });
    const sinks =
        \\sources.[0].stream.name: rv-in
        \\sinks.[0].stream.name: rv-out0
        \\sinks.[1].stream.name: rv-out1
        \\sinks.[2].stream.name: rv-out2
        \\sinks.[3].stream.name: rv-out3
        \\sinks.[4].stream.name: rv-out4
        \\sinks.[5].stream.name: rv-out5
        \\sinks.[6].stream.name: rv-out6
        \\sinks.[7].stream.name: rv-out7
    ;
    var buf: [16]u8 = undefined;
    for ([_][]const u8{ "rv4", "default" }) |ns| {
        var ybuf: [512]u8 = undefined;
        const yaml = try std.fmt.bufPrint(&ybuf, "kind: Processing\nname: rv-pass\nnamespace: {s}\n" ++ sinks, .{ns});
        const path = try writeDottedToTempYaml(testing.allocator, yaml, "e2e-rv.yaml");
        defer cleanupTempFile(testing.allocator, path);
        const out = try ctx.execCapture(&.{ "processing", "submit", path, "-n", ns });
        _ = extractJobId(out) orelse return error.NoJobId;
        try ctx.exec(&.{ "stream", "append", "rv-in", "hello-pipeline", "-n", ns });
        for (0..8) |i| {
            if (!try readStreamBlocking(ctx, try std.fmt.bufPrint(&buf, "rv-out{d}", .{i}), ns, "hello-pipeline", "8000")) {
                ctx.dumpServerLogs();
                return error.SinkRecordMissing;
            }
        }
    }
}

test "e2e/processing: a key the engine doesn't run yet is refused by name, and window_count emits counts" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    try ctx.exec(&.{ "ns", "create", "proc_notyet" });

    const refused_def =
        \\kind: Processing
        \\name: e2e-not-yet
        \\namespace: proc_notyet
        \\sources.[0].stream.name: ny-in
        \\sinks.[0].stream.name: ny-out
        \\operators.[0].type: aggregate
        \\operators.[0].function: count
        \\operators.[0].window: tumbling
    ;
    const refused_path = try writeDottedToTempYaml(testing.allocator, refused_def, "e2e-not-yet.yaml");
    defer cleanupTempFile(testing.allocator, refused_path);
    var r = try ctx.cli.run(&.{ "processing", "submit", refused_path, "-n", "proc_notyet" });
    defer r.deinit();
    try testing.expectEqual(@as(u8, 3), r.exit_code);
    try testing.expect(r.contains("\"window\": tumbling isn't supported yet; use window: count with window_count, or no window for a running aggregate at operators[0]"));
    var listed = try ctx.cli.run(&.{ "processing", "list", "-n", "proc_notyet" });
    defer listed.deinit();
    try testing.expectEqual(@as(u8, 0), listed.exit_code);
    try testing.expect(!listed.contains("e2e-not-yet"));

    // Four records in windows of two: two counts of two.
    for (0..4) |_| try ctx.exec(&.{ "stream", "append", "ny-in", "{\"a\":1}", "-n", "proc_notyet" });
    const counted_def =
        \\kind: Processing
        \\name: e2e-window-count
        \\namespace: proc_notyet
        \\sources.[0].stream.name: ny-in
        \\sinks.[0].stream.name: ny-out
        \\operators.[0].type: aggregate
        \\operators.[0].function: count
        \\operators.[0].window: count
        \\operators.[0].window_count: 2
    ;
    const counted_path = try writeDottedToTempYaml(testing.allocator, counted_def, "e2e-window-count.yaml");
    defer cleanupTempFile(testing.allocator, counted_path);
    const job_id = extractJobId(try ctx.execCapture(&.{ "processing", "submit", counted_path, "-n", "proc_notyet" })) orelse return error.NoJobId;
    var counts: usize = 0;
    for (0..80) |_| {
        var out = try ctx.cli.run(&.{ "stream", "read", "ny-out", "-n", "proc_notyet", "--start", "0-0", "--limit", "20" });
        defer out.deinit();
        try testing.expectEqual(@as(u8, 0), out.exit_code);
        counts = std.mem.count(u8, out.stdout, "\"count\":2");
        if (counts >= 2) break;
        @import("stdx").time.sleep(100 * std.time.ns_per_ms);
    }
    try testing.expectEqual(@as(usize, 2), counts);
    try ctx.exec(&.{ "processing", "stop", job_id, "-n", "proc_notyet" });
}

// =============================================================================
// Removing a job
// =============================================================================

/// Runs `args` and checks it exits `code` with `want` in its stdout or
/// stderr.
fn expectRun(cli: anytype, args: []const []const u8, code: u8, want: []const u8) !void {
    var r = try cli.run(args);
    defer r.deinit();
    const found = std.mem.indexOf(u8, r.stdout, want) != null or std.mem.indexOf(u8, r.stderr, want) != null;
    if (r.exit_code != code or !found) std.debug.print("flo {s}: exit {d}\nstdout: {s}\nstderr: {s}\n", .{ args[1], r.exit_code, r.stdout, r.stderr });
    try testing.expectEqual(code, r.exit_code);
    try testing.expect(found);
}

const remove_job_def =
    \\kind: Processing
    \\name: remove-job
    \\namespace: proc_remove
    \\sources.[0].stream.name: remove-input
    \\sinks.[0].stream.name: remove-output
;

test "e2e/processing: remove refuses a running job, and drops a cancelled one" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    try ctx.exec(&.{ "ns", "create", "proc_remove" });
    const path = try writeDottedToTempYaml(testing.allocator, remove_job_def, "e2e-remove.yaml");
    defer cleanupTempFile(testing.allocator, path);
    const job_id = extractJobId(try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_remove" })) orelse return error.NoJobId;

    try expectRun(ctx.cli, &.{ "processing", "remove", job_id, "-n", "proc_remove" }, 3, "job is running: stop or cancel it, then remove it [conflict/job_running]");
    try expectRun(ctx.cli, &.{ "processing", "status", job_id, "-n", "proc_remove" }, 0, "RUNNING");
    // Only from its own namespace.
    try ctx.exec(&.{ "processing", "cancel", job_id, "-n", "proc_remove" });
    try expectRun(ctx.cli, &.{ "processing", "remove", job_id }, 1, "Job not found");

    try expectRun(ctx.cli, &.{ "processing", "remove", job_id, "-n", "proc_remove" }, 0, "Job removed: ");
    try expectRun(ctx.cli, &.{ "processing", "status", job_id, "-n", "proc_remove" }, 1, "Job not found");
    try expectRun(ctx.cli, &.{ "processing", "remove", job_id, "-n", "proc_remove" }, 1, "Job not found");
    var list = try ctx.cli.run(&.{ "processing", "list", "-n", "proc_remove" });
    defer list.deinit();
    try testing.expectEqual(@as(u8, 0), list.exit_code);
    try testing.expect(std.mem.indexOf(u8, list.stdout, job_id) == null);
}

test "e2e/processing: a removed job stays removed across a restart" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .durability = .sync },
    });
    defer ctx.deinit();
    try ctx.exec(&.{ "ns", "create", "proc_remove" });
    const path = try writeDottedToTempYaml(testing.allocator, remove_job_def, "e2e-remove-restart.yaml");
    defer cleanupTempFile(testing.allocator, path);
    const removed = try testing.allocator.dupe(u8, extractJobId(try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_remove" })) orelse return error.NoJobId);
    defer testing.allocator.free(removed);
    const kept = try testing.allocator.dupe(u8, extractJobId(try ctx.execCapture(&.{ "processing", "submit", path, "-n", "proc_remove" })) orelse return error.NoJobId);
    defer testing.allocator.free(kept);
    try ctx.exec(&.{ "processing", "stop", removed, "-n", "proc_remove" });
    try ctx.exec(&.{ "processing", "remove", removed, "-n", "proc_remove" });

    try ctx.restartServer();

    try expectRun(ctx.cli, &.{ "processing", "status", removed, "-n", "proc_remove" }, 1, "Job not found");
    try expectRun(ctx.cli, &.{ "processing", "status", kept, "-n", "proc_remove" }, 0, "RUNNING");
}

test "e2e/processing/cluster: a job removed through one node is gone on every node" {
    var cluster = try stdx.testing.ClusterContext.initDefault(testing.allocator);
    defer cluster.deinit();
    try cluster.execOn(0, &.{ "ns", "create", "proc_remove" });
    const path = try writeDottedToTempYaml(testing.allocator, remove_job_def, "e2e-remove-cluster.yaml");
    defer cleanupTempFile(testing.allocator, path);
    const submitted = try cluster.execCaptureOn(0, &.{ "processing", "submit", path, "-n", "proc_remove" });
    defer testing.allocator.free(submitted);
    const job_id = extractJobId(submitted) orelse return error.NoJobId;
    try cluster.execOn(0, &.{ "processing", "cancel", job_id, "-n", "proc_remove" });
    try cluster.execOn(1, &.{ "processing", "remove", job_id, "-n", "proc_remove" });

    // A node behind takes a moment to apply it.
    for (0..cluster.node_count) |node| {
        var tries: usize = 0;
        while (true) : (tries += 1) {
            var r = try cluster.clis[node].?.run(&.{ "processing", "status", job_id, "-n", "proc_remove" });
            defer r.deinit();
            if (r.exit_code == 1 and std.mem.indexOf(u8, r.stderr, "Job not found") != null) break;
            if (tries >= 50) {
                std.debug.print("node {d}: exit {d}\nstdout: {s}\nstderr: {s}\n", .{ node, r.exit_code, r.stdout, r.stderr });
                return error.StillThere;
            }
            stdx.time.sleep(100 * std.time.ns_per_ms);
        }
    }
}

// A queue sink whose queue is at its cap: the pipeline holds at the record
// instead of losing it, and every record arrives once a consumer drains it.
test "e2e/processing: a queue sink at its queue's cap holds its source, and loses no record" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .extra_config = "[queues]\nmax_messages = 2\n" } });
    defer ctx.deinit();
    const job =
        \\kind: Processing
        \\name: capped-qsink
        \\sources.[0].name: src
        \\sources.[0].stream.name: capped-in
        \\sinks.[0].name: out
        \\sinks.[0].queue.name: capped-q
    ;
    const path = try writeDottedToTempYaml(testing.allocator, job, "capped-qsink.yaml");
    defer cleanupTempFile(testing.allocator, path);
    var submit = try ctx.cli.run(&.{ "processing", "submit", path });
    defer submit.deinit();
    try testing.expectEqual(@as(u8, 0), submit.exit_code);
    for (CAPPED_RECORDS) |r| try ctx.exec(&.{ "stream", "append", "capped-in", r });

    // Two at a time fit; drained, the pipeline goes on, and each record
    // arrives exactly once.
    const seen = try drainUntilAll(ctx, "capped-q");
    for (seen) |n| try testing.expectEqual(@as(usize, 1), n);
}

const CAPPED_RECORDS = [_][]const u8{ "rec-a1", "rec-b2", "rec-c3", "rec-d4", "rec-e5", "rec-f6" };

/// Dequeues `queue` with ack until every capped record has come; how many
/// times each did.
fn drainUntilAll(ctx: *stdx.testing.TestContext, queue: []const u8) ![CAPPED_RECORDS.len]usize {
    var seen: [CAPPED_RECORDS.len]usize = @splat(0);
    var tries: usize = 0;
    while (std.mem.indexOfScalar(usize, &seen, 0) != null) : (tries += 1) {
        if (tries == 120) {
            std.debug.print("records seen: {any}\n", .{seen});
            return error.RecordsLost;
        }
        var got = try ctx.cli.run(&.{ "queue", "dequeue", queue, "--count", "10", "--ack" });
        defer got.deinit();
        try testing.expectEqual(@as(u8, 0), got.exit_code);
        for (CAPPED_RECORDS, 0..) |r, i| seen[i] += std.mem.count(u8, got.stdout, r);
        stdx.time.sleep(250 * std.time.ns_per_ms);
    }
    return seen;
}

test "e2e/processing: on 4 shards, queue sinks at their cap lose nothing: their writes park at each queue and land once as it drains" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{
        .shards = 4,
        .metrics_enabled = true,
        .extra_config = "[queues]\nmax_messages = 2\n",
    } });
    defer ctx.deinit();
    // Every submit runs on shard 0, and its job there.
    const router = src.node.layout.Layout.forTest(4).router(0);
    const shardOf = struct {
        fn f(r: src.node.router.Router, key: []const u8) u16 {
            return r.hashToShard(src.node.router.routeNsKey(.default, key));
        }
    }.f;
    const home: u16 = 0;
    var lbuf: [16]u8 = undefined;
    var rbuf: [16]u8 = undefined;
    var i: usize = 0;
    const local = while (true) : (i += 1) {
        const q = try std.fmt.bufPrint(&lbuf, "near{d}", .{i});
        if (shardOf(router, q) == home) break q;
    };
    const remote = while (true) : (i += 1) {
        const q = try std.fmt.bufPrint(&rbuf, "far{d}", .{i});
        if (shardOf(router, q) != home) break q;
    };
    // Each queue parks what it has no room for; the other goes on.
    var ybuf: [512]u8 = undefined;
    const job = try std.fmt.bufPrint(&ybuf,
        \\kind: Processing
        \\name: capped-two
        \\sources.[0].name: src
        \\sources.[0].stream.name: capped-in
        \\sinks.[0].name: near
        \\sinks.[0].queue.name: {s}
        \\sinks.[1].name: far
        \\sinks.[1].queue.name: {s}
    , .{ local, remote });
    const path = try writeDottedToTempYaml(testing.allocator, job, "capped-two.yaml");
    defer cleanupTempFile(testing.allocator, path);
    var submit = try ctx.cli.run(&.{ "processing", "submit", path });
    defer submit.deinit();
    try testing.expectEqual(@as(u8, 0), submit.exit_code);
    for (CAPPED_RECORDS) |r| try ctx.exec(&.{ "stream", "append", "capped-in", r });

    const seen = try drainUntilAll(ctx, local);
    for (seen) |n| try testing.expectEqual(@as(usize, 1), n);
    // The far queue holds the first two; the other four are parked on its
    // shard, nothing dropped, and come as it drains, once each.
    var http = try ctx.createMetricsHttp();
    defer http.deinit();
    var resp = try http.get("/metrics");
    defer resp.deinit();
    try testing.expectEqual(@as(?u64, 0), metricValue(resp.body, "flo_processing_records_dropped_total"));
    const far = try drainUntilAll(ctx, remote);
    for (far) |n| try testing.expectEqual(@as(usize, 1), n);
}

test "e2e/processing: on 4 shards, a sink on another shard writes each record once across a restart" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4, .durability = .sync } });
    defer ctx.deinit();
    var ibuf: [16]u8 = undefined;
    var obuf: [16]u8 = undefined;
    // The job runs on shard 0; its sink stream is on another.
    const input = try nameOn(&ibuf, "rst-in", 0);
    const output = try nameOn(&obuf, "rst-out", 2);
    var ybuf: [256]u8 = undefined;
    const job = try std.fmt.bufPrint(&ybuf,
        \\kind: Processing
        \\name: restart-sink
        \\sources.[0].stream.name: {s}
        \\sinks.[0].stream.name: {s}
    , .{ input, output });
    const path = try writeDottedToTempYaml(testing.allocator, job, "restart-sink.yaml");
    defer cleanupTempFile(testing.allocator, path);
    var submit = try ctx.cli.run(&.{ "processing", "submit", path });
    defer submit.deinit();
    try testing.expectEqual(@as(u8, 0), submit.exit_code);

    const markers = [_][]const u8{ "rst-rec-00", "rst-rec-01", "rst-rec-02", "rst-rec-03", "rst-rec-04", "rst-rec-05", "rst-rec-06", "rst-rec-07" };
    for (markers[0..4]) |m| try ctx.exec(&.{ "stream", "append", input, m });
    try waitForEach(ctx, output, markers[0..4]);
    try ctx.restartServer();
    // The cursor came back with the log: the first four aren't written
    // again, and the next four are, once each.
    for (markers[4..]) |m| try ctx.exec(&.{ "stream", "append", input, m });
    try waitForEach(ctx, output, &markers);
    var read = try ctx.cli.run(&.{ "stream", "read", output, "--start", "0-0", "--limit", "100" });
    defer read.deinit();
    try expectEachOnce(read.stdout, &markers, "after the restart");
}

/// Waits until stream `name` holds every marker.
fn waitForEach(ctx: *stdx.testing.TestContext, name: []const u8, markers: []const []const u8) !void {
    for (0..100) |_| {
        var read = try ctx.cli.run(&.{ "stream", "read", name, "--start", "0-0", "--limit", "100" });
        defer read.deinit();
        if (allSeen(read.stdout, markers)) return;
        stdx.time.sleep(100 * std.time.ns_per_ms);
    }
    return error.RecordsNotWritten;
}

/// An unlabeled `name <value>` series from a Prometheus body.
fn metricValue(body: []const u8, name: []const u8) ?u64 {
    var lines = std.mem.splitScalar(u8, body, '\n');
    while (lines.next()) |line| {
        if (!std.mem.startsWith(u8, line, name)) continue;
        if (line.len <= name.len or line[name.len] != ' ') continue;
        return std.fmt.parseInt(u64, std.mem.trim(u8, line[name.len + 1 ..], " \r"), 10) catch continue;
    }
    return null;
}

// ── Sinks on other shards, under load ─────────────────────────────────────

const STRESS_JOBS = 2;
const STRESS_RECORDS = 12;
const STRESS_CLIENT = 4;

/// A name of the form `prefix{n}` that the default namespace puts on `shard` of 4.
fn nameOn(buf: []u8, prefix: []const u8, shard: u16) ![]const u8 {
    const router = src.node.layout.Layout.forTest(4).router(0);
    var n: usize = 0;
    while (true) : (n += 1) {
        const name = try std.fmt.bufPrint(buf, "{s}{d}", .{ prefix, n });
        if (router.hashToShard(src.node.router.routeNsKey(.default, name)) == shard) return name;
    }
}

/// Whether every marker is in `text` at least once.
fn allSeen(text: []const u8, markers: []const []const u8) bool {
    for (markers) |m| if (std.mem.indexOf(u8, text, m) == null) return false;
    return true;
}

/// Each marker is in `text` exactly once.
fn expectEachOnce(text: []const u8, markers: []const []const u8, where: []const u8) !void {
    for (markers) |m| {
        const n = std.mem.count(u8, text, m);
        if (n != 1) {
            std.debug.print("{s}: {s} seen {d} times\n", .{ where, m, n });
            return error.WrongCount;
        }
    }
}

test "e2e/processing: on 4 shards, jobs write queues, streams and a measurement on every shard while clients write them too; each record lands once, and a restart keeps them" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4 } });
    defer ctx.deinit();
    const a = testing.allocator;
    var names: [4][2][16]u8 = undefined;
    var queues: [4][]const u8 = undefined;
    var streams: [4][]const u8 = undefined;
    for (0..4) |s| {
        queues[s] = try nameOn(&names[s][0], "sq", @intCast(s));
        streams[s] = try nameOn(&names[s][1], "ss", @intCast(s));
    }
    var mbuf: [16]u8 = undefined;
    const measurement = try nameOn(&mbuf, "sm", 3);

    // Every job writes every target; jobs run on shard 0, so most are another shard's.
    for (0..STRESS_JOBS) |j| {
        var ybuf: [1024]u8 = undefined;
        var w: std.Io.Writer = .fixed(&ybuf);
        try w.print("kind: Processing\nname: stress{d}\nsources.[0].name: src\nsources.[0].stream.name: stress-in{d}\n", .{ j, j });
        for (0..4) |s| try w.print("sinks.[{d}].name: q{d}\nsinks.[{d}].queue.name: {s}\nsinks.[{d}].name: s{d}\nsinks.[{d}].stream.name: {s}\n", .{ 2 * s, s, 2 * s, queues[s], 2 * s + 1, s, 2 * s + 1, streams[s] });
        try w.print("sinks.[8].name: m\nsinks.[8].ts.measurement: {s}\nsinks.[8].ts.value_field: v\n", .{measurement});
        var pbuf: [32]u8 = undefined;
        const path = try writeDottedToTempYaml(a, w.buffered(), try std.fmt.bufPrint(&pbuf, "stress{d}.yaml", .{j}));
        defer cleanupTempFile(a, path);
        var submit = try ctx.cli.run(&.{ "processing", "submit", path });
        defer submit.deinit();
        try testing.expectEqual(@as(u8, 0), submit.exit_code);
    }
    // Sources and clients interleaved: the jobs write while clients do.
    // Each record carries a marker with no quotes, so it reads the same
    // however the CLI prints it.
    var markers: std.ArrayList([]const u8) = .empty;
    defer {
        for (markers.items) |m| a.free(m);
        markers.deinit(a);
    }
    var ibuf: [16]u8 = undefined;
    var jbuf: [64]u8 = undefined;
    for (0..STRESS_RECORDS) |k| {
        for (0..STRESS_JOBS) |j| {
            const m = try std.fmt.allocPrint(a, "j{d}r{d}x", .{ j, k });
            try markers.append(a, m);
            try ctx.exec(&.{ "stream", "append", try std.fmt.bufPrint(&ibuf, "stress-in{d}", .{j}), try std.fmt.bufPrint(&jbuf, "{{\"v\":{d},\"id\":\"{s}\"}}", .{ k, m }) });
        }
        if (k < STRESS_CLIENT) {
            const m = try std.fmt.allocPrint(a, "client{d}x", .{k});
            try markers.append(a, m);
            for (0..4) |s| {
                try ctx.exec(&.{ "queue", "enqueue", queues[s], m });
                try ctx.exec(&.{ "stream", "append", streams[s], m });
            }
        }
    }

    // Every stream has each record once; so after a restart.
    var want_buf: [32]u8 = undefined;
    const want_points = try std.fmt.bufPrint(&want_buf, "{d}.000000", .{STRESS_JOBS * STRESS_RECORDS});
    for (0..2) |round| {
        for (streams) |s| {
            var tries: usize = 0;
            while (true) : (tries += 1) {
                var read = try ctx.cli.run(&.{ "stream", "read", s, "--limit", "1000" });
                defer read.deinit();
                try testing.expectEqual(@as(u8, 0), read.exit_code);
                if (allSeen(read.stdout, markers.items) or tries == 120) {
                    var wbuf: [48]u8 = undefined;
                    try expectEachOnce(read.stdout, markers.items, try std.fmt.bufPrint(&wbuf, "{s} ({s})", .{ s, if (round == 0) "before the restart" else "after it" }));
                    break;
                }
                stdx.time.sleep(250 * std.time.ns_per_ms);
            }
        }
        var tries: usize = 0;
        while (true) : (tries += 1) {
            const points = try ctx.execCapture(&.{ "ts", "query", measurement, "--from", "1", "--to", "99999999999999", "--window", "1000000h", "--agg", "count", "-o", "raw" });
            if (std.mem.endsWith(u8, std.mem.trim(u8, points, " \n"), want_points)) break;
            if (tries == 120) {
                std.debug.print("ts count: {s}, wanted {s}\n", .{ points, want_points });
                return error.WrongCount;
            }
            stdx.time.sleep(250 * std.time.ns_per_ms);
        }
        // Idle past a second, every pipeline's cursor is logged where its
        // reads reached, so the restart reads nothing again.
        if (round == 0) {
            stdx.time.sleep(3000 * std.time.ns_per_ms);
            try ctx.restartServer();
        }
    }

    // Each queue: every record once.
    for (queues) |q| {
        var got: std.ArrayList(u8) = .empty;
        defer got.deinit(a);
        var tries: usize = 0;
        while (!allSeen(got.items, markers.items) and tries < 120) : (tries += 1) {
            var d = try ctx.cli.run(&.{ "queue", "dequeue", q, "--count", "100", "--ack" });
            defer d.deinit();
            try testing.expectEqual(@as(u8, 0), d.exit_code);
            try got.appendSlice(a, d.stdout);
            stdx.time.sleep(100 * std.time.ns_per_ms);
        }
        try expectEachOnce(got.items, markers.items, q);
    }
}

test "e2e/processing: on 4 shards, a job reads a stream and a measurement other shards own, each record once" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4 } });
    defer ctx.deinit();
    const a = testing.allocator;
    // Jobs run on shard 0; their sources are on 2 and 3.
    var sbuf: [16]u8 = undefined;
    const stream = try nameOn(&sbuf, "far-in", 2);
    var mbuf: [16]u8 = undefined;
    const measurement = try nameOn(&mbuf, "far-m", 3);
    const n = 20;
    var markers: [n][24]u8 = undefined;
    var stamps: [n][24]u8 = undefined;
    for (0..n) |i| {
        try ctx.exec(&.{ "stream", "append", stream, try std.fmt.bufPrint(&markers[i], "far{d}x", .{i}) });
        const ts = try std.fmt.bufPrint(&stamps[i], "17000000001{d:0>2}", .{i});
        var vbuf: [8]u8 = undefined;
        try ctx.exec(&.{ "ts", "write", measurement, "--value", try std.fmt.bufPrint(&vbuf, "{d}", .{i}), "--timestamp", ts });
    }
    var ybuf: [512]u8 = undefined;
    for ([_]struct { name: []const u8, src: []const u8 }{
        .{ .name = "far-stream", .src = try std.fmt.allocPrint(a, "sources.[0].stream.name: {s}", .{stream}) },
        .{ .name = "far-ts", .src = try std.fmt.allocPrint(a, "sources.[0].ts.measurement: {s}\nsources.[0].ts.field: value", .{measurement}) },
    }) |j| {
        defer a.free(j.src);
        const yaml = try std.fmt.bufPrint(&ybuf, "kind: Processing\nname: {s}\nsources.[0].name: src\n{s}\nsinks.[0].name: out\nsinks.[0].stream.name: {s}-out\n", .{ j.name, j.src, j.name });
        const path = try writeDottedToTempYaml(a, yaml, "far-src.yaml");
        defer cleanupTempFile(a, path);
        var submit = try ctx.cli.run(&.{ "processing", "submit", path });
        defer submit.deinit();
        try testing.expectEqual(@as(u8, 0), submit.exit_code);
    }
    for ([_]struct { out: []const u8, ts: bool }{ .{ .out = "far-stream-out", .ts = false }, .{ .out = "far-ts-out", .ts = true } }) |o| {
        var tries: usize = 0;
        while (true) : (tries += 1) {
            var read = try ctx.cli.run(&.{ "stream", "read", o.out, "--limit", "1000" });
            defer read.deinit();
            var all = true;
            var once = true;
            for (0..n) |i| {
                var wbuf: [24]u8 = undefined;
                const want = if (o.ts) std.fmt.bufPrint(&wbuf, "17000000001{d:0>2}", .{i}) catch unreachable else std.fmt.bufPrint(&wbuf, "far{d}x", .{i}) catch unreachable;
                const c = std.mem.count(u8, read.stdout, want);
                if (c == 0) all = false;
                if (c > 1) once = false;
            }
            if (!once) {
                std.debug.print("{s}: a record came twice\n{s}\n", .{ o.out, read.stdout });
                return error.WrongCount;
            }
            if (all) break;
            if (tries == 120) {
                std.debug.print("{s}: records missing\n{s}\n", .{ o.out, read.stdout });
                return error.RecordsLost;
            }
            stdx.time.sleep(250 * std.time.ns_per_ms);
        }
    }
}

test "e2e/processing: on 4 shards, a job lives on its source's shard, runs there, and is stopped and removed by its id" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4 } });
    defer ctx.deinit();
    const router = src.node.layout.Layout.forTest(4).router(0);
    // A source on each shard but 0, as stream ops route it.
    for ([_]u16{ 1, 2, 3 }) |home| {
        var sbuf: [24]u8 = undefined;
        const source = for (0..256) |i| {
            const name = try std.fmt.bufPrint(&sbuf, "home{d}-in{d}", .{ home, i });
            if (router.hashToShard(src.node.router.routeNsKey(.default, name)) == home) break name;
        } else return error.NoSourceOnShard;
        var obuf: [24]u8 = undefined;
        const out = try std.fmt.bufPrint(&obuf, "home{d}-out", .{home});
        var ybuf: [256]u8 = undefined;
        const yaml = try std.fmt.bufPrint(&ybuf, "kind: Processing\nname: home{d}\nsources.[0].stream.name: {s}\nsinks.[0].stream.name: {s}\n", .{ home, source, out });
        const path = try writeDottedToTempYaml(testing.allocator, yaml, "e2e-home.yaml");
        defer cleanupTempFile(testing.allocator, path);
        const job_id = extractJobId(try ctx.execCapture(&.{ "processing", "submit", path })) orelse return error.NoJobId;
        try testing.expectEqual(home, router.slotToShard(src.node.run_id.extractSlot(job_id).?));

        try ctx.exec(&.{ "stream", "append", source, "rec-at-home" });
        try testing.expect(try readStreamBlocking(ctx, out, "default", "rec-at-home", "6000"));
        try expectRun(ctx.cli, &.{ "processing", "status", job_id }, 0, "RUNNING");
        try ctx.exec(&.{ "processing", "stop", job_id });
        try expectRun(ctx.cli, &.{ "processing", "status", job_id }, 0, "STOPPED");
        try expectRun(ctx.cli, &.{ "processing", "remove", job_id }, 0, "Job removed: ");
        try expectRun(ctx.cli, &.{ "processing", "status", job_id }, 1, "");
    }
}

test "e2e/processing/routing: on 12 shards, in a namespace of its own, jobs homed off shard 0 go through every op keyed by the job" {
    const shards = 12;
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = shards } });
    defer ctx.deinit();
    const ns = "pr-ns";
    try ctx.exec(&.{ "namespace", "create", ns });
    // The first namespace created takes the first allocated id. A job's
    // home is its first source's shard, which follows from the stream's
    // name as the server's router places it. Each job id says where the
    // server homed its job: checked below, so a wrong guess here fails
    // rather than testing shard 0.
    const router = @import("src").node.router;
    const first: router.NamespaceId = .of(16);
    const r = @import("src").node.layout.Layout.forTest(shards).router(0);

    var found: usize = 0;
    var used: [shards]bool = @splat(false);
    var i: usize = 0;
    while (found < 4) : (i += 1) {
        if (i == 256) return error.TooFewShards;
        var sb: [16]u8 = undefined;
        const stream = try std.fmt.bufPrint(&sb, "pr-in-{d}", .{i});
        const home: u16 = switch (r.route(router.routeNsKey(first, stream))) {
            .local => 0,
            .shard => |s| s.shard_id,
        };
        if (home == 0 or used[home]) continue;
        used[home] = true;
        found += 1;
        // Half are stopped, half cancelled; each is removed after.
        const cancel = found % 2 == 0;

        var jb: [16]u8 = undefined;
        const job = try std.fmt.bufPrint(&jb, "pr-job-{d}", .{i});
        try ctx.exec(&.{ "stream", "append", stream, "{\"a\":1}", "-n", ns });
        var def_buf: [256]u8 = undefined;
        const def = try std.fmt.bufPrint(&def_buf,
            \\kind: Processing
            \\name: {s}
            \\namespace: {s}
            \\sources.[0].stream.name: {s}
            \\sinks.[0].stream.name: {s}-out
        , .{ job, ns, stream, stream });
        var fb: [32]u8 = undefined;
        const path = try writeDottedToTempYaml(testing.allocator, def, try std.fmt.bufPrint(&fb, "{s}.yaml", .{job}));
        defer cleanupTempFile(testing.allocator, path);

        var id_buf: [64]u8 = undefined;
        const id = blk: {
            const out = try ctx.execCapture(&.{ "processing", "submit", path, "-n", ns });
            const got = extractJobId(out) orelse {
                std.debug.print("\nno job id in '{s}'\n", .{out});
                return error.NoJobId;
            };
            @memcpy(id_buf[0..got.len], got);
            break :blk id_buf[0..got.len];
        };
        try testing.expectEqual(home, r.slotToShard(@import("src").node.run_id.extractSlot(id) orelse return error.NoJobId));
        {
            var s = try ctx.cli.run(&.{ "processing", "status", id, "-n", ns });
            defer s.deinit();
            try stdx.testing.assertContains(s, job);
            try stdx.testing.assertContains(s, "RUNNING");
            var other = try ctx.cli.run(&.{ "processing", "status", id });
            defer other.deinit();
            try stdx.testing.assertContains(other, "Job not found");
        }
        // A running job isn't removed.
        var running = try ctx.cli.run(&.{ "processing", "remove", id, "-n", ns });
        defer running.deinit();
        try stdx.testing.assertContains(running, "job is running: stop or cancel it, then remove it");

        var ended = try ctx.cli.run(&.{ "processing", if (cancel) "cancel" else "stop", id, "-n", ns });
        defer ended.deinit();
        try stdx.testing.assertContains(ended, if (cancel) "cancelled" else "Job stopped");
        {
            var s = try ctx.cli.run(&.{ "processing", "status", id, "-n", ns });
            defer s.deinit();
            try stdx.testing.assertContains(s, if (cancel) "CANCELLED" else "STOPPED");
        }
        var removed = try ctx.cli.run(&.{ "processing", "remove", id, "-n", ns });
        defer removed.deinit();
        try stdx.testing.assertContains(removed, "Job removed: ");
        {
            var s = try ctx.cli.run(&.{ "processing", "status", id, "-n", ns });
            defer s.deinit();
            try stdx.testing.assertContains(s, "Job not found");
        }
    }
}

/// The shard `name` routes to among `shards`, in namespace `id`.
fn pagesShardOf(shards: u16, id: src.node.router.NamespaceId, name: []const u8) u16 {
    const router = src.node.router;
    return switch (@import("src").node.layout.Layout.forTest(shards).router(0).route(router.routeNsKey(id, name))) {
        .local => 0,
        .shard => |s| s.shard_id,
    };
}

/// The records `stream` holds, from `stream info`.
fn streamRecords(ctx: *stdx.testing.TestContext, stream: []const u8, ns: []const u8) !u64 {
    var r = try ctx.cli.run(&.{ "stream", "info", stream, "-n", ns });
    defer r.deinit();
    const at = std.mem.indexOf(u8, r.stdout, "Records: ") orelse return 0;
    const rest = r.stdout[at + "Records: ".len ..];
    const end = std.mem.indexOfAny(u8, rest, " \r\n") orelse rest.len;
    return std.fmt.parseInt(u64, rest[0..end], 10) catch 0;
}

// A poll reads its batch_size even when the source's appends hold several
// records each: a page of whole appends shorter than a page's records is
// not the stream's end. 16,000 records in 500-record appends at batch_size
// 8192 take two polls; before, a poll stopped at each append's last page,
// 500 records a second, about 32 s for them. Meanwhile a client's reads in
// another namespace, on the job's own shard, are timed.
test "e2e/processing: on 12 shards, a source of 500-record appends drains at its batch_size a poll, and a read on the job's shard in another namespace stays quick" {
    const shards = 12;
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = shards } });
    defer ctx.deinit();
    // Namespace ids are allocated in order from 16: the bystander's first,
    // the job's next. The job's id says where the server homed it, checked
    // below, so a wrong guess fails rather than testing other shards.
    const by_ns = "poll-bystander";
    const ns = "poll-pages";
    try ctx.exec(&.{ "namespace", "create", by_ns });
    try ctx.exec(&.{ "namespace", "create", ns });
    const by_id: src.node.router.NamespaceId = .of(16);
    const id: src.node.router.NamespaceId = .of(17);
    var sb: [32]u8 = undefined;
    var ob: [32]u8 = undefined;
    var kb: [32]u8 = undefined;
    var source: []const u8 = "";
    var sink: []const u8 = "";
    var i: usize = 0;
    while (i < 256 and sink.len == 0) : (i += 1) {
        const s = try std.fmt.bufPrint(&sb, "pages-src-{d}", .{i});
        if (pagesShardOf(shards, id, s) == 0) continue;
        var j: usize = 0;
        while (j < 256) : (j += 1) {
            const o = try std.fmt.bufPrint(&ob, "pages-out-{d}", .{j});
            const os = pagesShardOf(shards, id, o);
            if (os != 0 and os != pagesShardOf(shards, id, s)) {
                source = s;
                sink = o;
                break;
            }
        }
    }
    if (sink.len == 0) return error.TooFewShards;
    const job_shard = pagesShardOf(shards, id, source);
    const key = blk: {
        var k: usize = 0;
        while (k < 4096) : (k += 1) {
            const name = try std.fmt.bufPrint(&kb, "by-{d}", .{k});
            if (pagesShardOf(shards, by_id, name) == job_shard) break :blk name;
        }
        return error.TooFewShards;
    };
    try ctx.exec(&.{ "kv", "set", key, "v", "-n", by_ns });

    const APPENDS = 32;
    const PER = 500;
    var args: [5 + PER][]const u8 = undefined;
    var recs: [PER][16]u8 = undefined;
    for (0..APPENDS) |a| {
        args[0] = "stream";
        args[1] = "append";
        args[2] = source;
        for (0..PER) |k| args[3 + k] = try std.fmt.bufPrint(&recs[k], "r{d}-{d}", .{ a, k });
        args[3 + PER] = "-n";
        args[4 + PER] = ns;
        try ctx.exec(&args);
    }
    try testing.expectEqual(@as(u64, APPENDS * PER), try streamRecords(ctx, source, ns));

    var yb: [512]u8 = undefined;
    const job = try std.fmt.bufPrint(&yb, "kind: Processing\nname: pages\nnamespace: {s}\nbatch_size: 8192\nsources:\n  - stream:\n      name: {s}\nsinks:\n  - stream:\n      name: {s}\n", .{ ns, source, sink });
    const path = try writeTempYaml(testing.allocator, job, "poll-pages.yaml");
    defer cleanupTempFile(testing.allocator, path);
    const job_id = extractJobId(try ctx.execCapture(&.{ "processing", "submit", path, "-n", ns })) orelse return error.NoJobId;
    const router = src.node.layout.Layout.forTest(shards).router(0);
    try testing.expectEqual(job_shard, router.slotToShard(src.node.run_id.extractSlot(job_id).?));

    const t0 = stdx.time.milliTimestamp();
    var reads: [1024]i64 = undefined;
    var nreads: usize = 0;
    var got: u64 = 0;
    while (got < APPENDS * PER and stdx.time.milliTimestamp() - t0 < 30_000) {
        const r0 = stdx.time.milliTimestamp();
        var r = try ctx.cli.run(&.{ "kv", "get", key, "-n", by_ns });
        r.deinit();
        if (nreads < reads.len) {
            reads[nreads] = stdx.time.milliTimestamp() - r0;
            nreads += 1;
        }
        got = try streamRecords(ctx, sink, ns);
    }
    const took = stdx.time.milliTimestamp() - t0;
    try testing.expect(nreads > 4);
    std.mem.sort(i64, reads[0..nreads], {}, std.sort.asc(i64));
    const median_read_ms = reads[nreads / 2];
    std.debug.print("16000 records in 500-record appends drained in {d} ms; {d} bystander gets on shard {d}: median {d} ms, slowest {d} ms\n", .{ took, nreads, job_shard, median_read_ms, reads[nreads - 1] });
    try testing.expectEqual(@as(u64, APPENDS * PER), got);
    try testing.expect(took < 10_000);
    try testing.expect(median_read_ms < BYSTANDER_MEDIAN_MS);
}

/// A bystander get's median during the drain: measured 67-71 ms against
/// ~62 ms idle (the CLI's own start is most of it), the slowest 144-157 ms.
/// About 3.5 times the measured median, as a loaded machine stretches
/// every read.
const BYSTANDER_MEDIAN_MS = 250;

test "e2e/processing: a job whose batch_size is over 8192 is refused, at the job and at a source" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    try ctx.exec(&.{ "namespace", "create", "poll-cap" });
    for ([_][]const u8{
        "kind: Processing\nname: cap\nnamespace: poll-cap\nbatch_size: 8193\nsources:\n  - stream:\n      name: s\nsinks:\n  - stream:\n      name: o\n",
        "kind: Processing\nname: cap\nnamespace: poll-cap\nsources:\n  - stream:\n      name: s\n      batch_size: 8193\nsinks:\n  - stream:\n      name: o\n",
    }) |job| {
        const path = try writeTempYaml(testing.allocator, job, "poll-cap.yaml");
        defer cleanupTempFile(testing.allocator, path);
        var r = try ctx.cli.run(&.{ "processing", "submit", path, "-n", "poll-cap" });
        defer r.deinit();
        try testing.expect(r.stdoutContains("\"batch_size\" must be 1 to 8192, not 8193") or r.stderrContains("\"batch_size\" must be 1 to 8192, not 8193"));
        try testing.expect(!r.stdoutContains("Job submitted"));
    }
    // At the cap, it runs.
    const ok = "kind: Processing\nname: cap\nnamespace: poll-cap\nbatch_size: 8192\nsources:\n  - stream:\n      name: s\nsinks:\n  - stream:\n      name: o\n";
    const path = try writeTempYaml(testing.allocator, ok, "poll-cap-ok.yaml");
    defer cleanupTempFile(testing.allocator, path);
    var r = try ctx.cli.run(&.{ "processing", "submit", path, "-n", "poll-cap" });
    defer r.deinit();
    try testing.expect(r.stdoutContains("Job submitted"));
}

/// A processing request sent as bytes, not through the CLI, in namespace
/// `ns`: its status and its answer's text (or refusal's message).
const RawAnswer = struct {
    status: u8,
    buf: [512]u8 = undefined,
    len: usize = 0,
    fn text(self: *const RawAnswer) []const u8 {
        return self.buf[0..self.len];
    }
};

fn sendRawIn(ctx: *stdx.testing.TestContext, ns: []const u8, op: src.protocol.proto.OpCode, definition: []const u8) !RawAnswer {
    const proto = src.protocol.proto;
    const req: proto.Request = .{ .header = proto.RequestHeader.init(op, 11), .namespace = ns, .key = "", .value = definition, .options = "" };
    var buf: [2048]u8 = undefined;
    const bytes = try keyed.frame(req, &buf);
    const fd = try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, ctx.getPort(), 1000);
    defer _ = std.c.close(fd);
    if (std.c.write(fd, bytes.ptr, bytes.len) != @as(isize, @intCast(bytes.len))) return error.ShortWrite;
    var out: [1024]u8 = undefined;
    var got: usize = 0;
    for (0..300) |_| {
        const rc = std.c.read(fd, out[got..].ptr, out.len - got);
        if (rc > 0) got += @intCast(rc) else if (rc == 0) break;
        if (proto.Response.parse(out[0..got])) |resp| {
            var answer: RawAnswer = .{ .status = resp.header.status };
            const t = if (resp.header.status == 0) resp.data else (try resp.refused()).message;
            answer.len = @min(t.len, answer.buf.len);
            @memcpy(answer.buf[0..answer.len], t[0..answer.len]);
            return answer;
        } else |_| {}
        stdx.time.sleep(10 * std.time.ns_per_ms);
    }
    return error.NoResponse;
}

// A source's poll_interval_ms is at least 10, refused below that by name
// as a raw request; at 10, the job runs and a record appended reaches its
// sink within a few polls, not the default second.
test "e2e/processing: on 12 shards, a source polled every 9 ms or 0 is refused, and one polled every 10 ms delivers within tens of ms" {
    const shards = 12;
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = shards } });
    defer ctx.deinit();
    const ns = "poll-floor";
    try ctx.exec(&.{ "namespace", "create", ns });
    // The first namespace created after boot's: checked below by the job's id.
    const id: src.node.router.NamespaceId = .of(16);
    var sb: [32]u8 = undefined;
    var ob: [32]u8 = undefined;
    var source: []const u8 = "";
    var sink: []const u8 = "";
    var i: usize = 0;
    while (i < 256 and sink.len == 0) : (i += 1) {
        const s = try std.fmt.bufPrint(&sb, "floor-src-{d}", .{i});
        const ss = pagesShardOf(shards, id, s);
        if (ss == 0) continue;
        var j: usize = 0;
        while (j < 256) : (j += 1) {
            const o = try std.fmt.bufPrint(&ob, "floor-out-{d}", .{j});
            // The sink on the source's own shard: its writes wait for no
            // other shard's flush, so the poll is what delivery waits on.
            if (pagesShardOf(shards, id, o) == ss) {
                source = s;
                sink = o;
                break;
            }
        }
    }
    if (sink.len == 0) return error.TooFewShards;

    var yb: [512]u8 = undefined;
    for ([_][]const u8{ "9", "0" }) |ms| {
        const stream = try std.fmt.bufPrint(&yb, "kind: Processing\nname: floor\nsources:\n  - stream:\n      name: {s}\n      poll_interval_ms: {s}\nsinks:\n  - stream:\n      name: {s}\n", .{ source, ms, sink });
        var a = try sendRawIn(ctx, ns, .processing_submit, stream);
        try testing.expect(a.status != 0);
        var want: [96]u8 = undefined;
        try testing.expectEqualStrings(try std.fmt.bufPrint(&want, "\"poll_interval_ms\" must be 10 to 4294967295, not {s} at sources[0].stream", .{ms}), a.text());
        const ts = try std.fmt.bufPrint(&yb, "kind: Processing\nname: floor\nsources:\n  - ts:\n      measurement: {s}\n      field: f\n      poll_interval_ms: {s}\nsinks:\n  - stream:\n      name: {s}\n", .{ source, ms, sink });
        a = try sendRawIn(ctx, ns, .processing_submit, ts);
        try testing.expect(a.status != 0);
        try testing.expectEqualStrings(try std.fmt.bufPrint(&want, "\"poll_interval_ms\" must be 10 to 4294967295, not {s} at sources[0].ts", .{ms}), a.text());
    }

    const ok = try std.fmt.bufPrint(&yb, "kind: Processing\nname: floor\nsources:\n  - stream:\n      name: {s}\n      poll_interval_ms: 10\nsinks:\n  - stream:\n      name: {s}\n", .{ source, sink });
    const a = try sendRawIn(ctx, ns, .processing_submit, ok);
    try testing.expectEqual(@as(u8, 0), a.status);
    const job_id = extractJobId(a.text()) orelse a.text();
    const router = src.node.layout.Layout.forTest(shards).router(0);
    try testing.expectEqual(pagesShardOf(shards, id, source), router.slotToShard(src.node.run_id.extractSlot(job_id) orelse return error.NoJobId));

    const N = 11;
    var waits: [N]i64 = undefined;
    for (0..N) |k| {
        var rb: [16]u8 = undefined;
        try ctx.exec(&.{ "stream", "append", source, try std.fmt.bufPrint(&rb, "r{d}", .{k}), "-n", ns });
        const t0 = stdx.time.milliTimestamp();
        while (try streamRecords(ctx, sink, ns) < k + 1) {
            if (stdx.time.milliTimestamp() - t0 > 10_000) return error.NotDelivered;
            stdx.time.sleep(2 * std.time.ns_per_ms);
        }
        waits[k] = stdx.time.milliTimestamp() - t0;
    }
    std.mem.sort(i64, &waits, {}, std.sort.asc(i64));
    std.debug.print("poll_interval_ms 10: append to sink median {d} ms, slowest {d} ms\n", .{ waits[N / 2], waits[N - 1] });
    try testing.expect(waits[N / 2] < POLL_FLOOR_MEDIAN_MS);
}

/// Measured: 64 ms at the median polling every 10 ms (most of it the CLI's
/// own start), 923 ms polling every 1000 ms.
const POLL_FLOOR_MEDIAN_MS = 300;
