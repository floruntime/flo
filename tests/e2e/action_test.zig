//! Action & Worker End-to-End Tests
//!
//! Tests the complete path for Layer 2 Actions:
//!   CLI → TCP → Dispatcher → ActionHandler → KV/Queue (via dispatch)
//!
//! Actions compose Layer 1 primitives (KV + Queue) without direct storage access.
//! This tests that the composition works correctly through Raft.
//!
//! ## Result Flow Tested
//!
//! ```
//! ┌─────────┐   action_invoke    ┌───────────────┐
//! │  Client │ ────────────────►  │  ActionRun    │ (status=pending, input=...)
//! └─────────┘                    │  + Queue Task │
//!                                └───────────────┘
//!                                       │
//! ┌─────────┐  action_await_task         ▼
//! │  Worker │ ◄──────────────── task_assignment {task_id, payload=input}
//! └─────────┘
//!       │
//!       │  action_complete_task(result="{...}")
//!       ▼
//! ┌───────────────┐
//! │  ActionRun    │ (status=completed, output=result)
//! └───────────────┘
//!       │
//! ┌─────────┐  action_status            │
//! │  Client │ ◄─────────────────────────┘  {output: result, status: "completed"}
//! └─────────┘
//! ```
//!
//! TODO: WASM execution tests need a compiled .wasm fixture — skipped for now.

const std = @import("std");
const testing = std.testing;
const stdx = @import("stdx");
const keyed = @import("helpers/keyed.zig");

// =============================================================================
// Action Registration
// =============================================================================

test "e2e/action: register succeeds" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // flo action register test-action (should not error)
    try ctx.exec(&.{ "action", "register", "test-action" });
}

test "e2e/action: register with all options" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // flo action register handler --owner myteam --timeout 60000 --retries 5
    try ctx.exec(&.{
        "action",  "register",       "handler",
        "--owner", "myteam",         "--timeout",
        "60000",   "--max-attempts", "5",
    });
}

test "e2e/action: register and delete" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Register
    try ctx.exec(&.{ "action", "register", "to-delete" });

    // Delete (should succeed)
    try ctx.exec(&.{ "action", "delete", "to-delete" });
}

test "e2e/action: register and list" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Register two actions
    try ctx.exec(&.{ "action", "register", "list-action-alpha" });
    try ctx.exec(&.{ "action", "register", "list-action-beta" });

    // List actions
    var result = try ctx.cli.run(&.{ "action", "list" });
    defer result.deinit();

    std.debug.print("\n[TEST] action list: succeeded={}, stdout='{s}', stderr='{s}'\n", .{
        result.succeeded(),
        std.mem.trim(u8, result.stdout, &std.ascii.whitespace),
        std.mem.trim(u8, result.stderr, &std.ascii.whitespace),
    });

    try stdx.testing.assertSucceeded(result);

    const output = std.mem.trim(u8, result.stdout, &std.ascii.whitespace);

    // Output must not be empty or "(no actions)"
    try testing.expect(output.len > 0);
    try testing.expect(!std.mem.eql(u8, output, "(no actions)"));

    // Both registered actions must appear in the listing
    try testing.expect(std.mem.indexOf(u8, output, "list-action-alpha") != null);
    try testing.expect(std.mem.indexOf(u8, output, "list-action-beta") != null);
}

// =============================================================================
// Action Invocation
// =============================================================================

test "e2e/action: invoke registered action" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Register an action first
    try ctx.exec(&.{ "action", "register", "process" });

    // Invoke the action
    var invoke_result = try ctx.cli.run(&.{
        "action", "invoke", "process", "{\"key\":\"value\"}",
    });
    defer invoke_result.deinit();

    try stdx.testing.assertSucceeded(invoke_result);
}

// NOTE: This test verifies current behavior - invoke on non-existent action
// currently succeeds (creates run in pending state). This may change.
test "e2e/action: invoke non-existent action behavior" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Try to invoke an action that doesn't exist
    // Current behavior: succeeds and creates a pending run
    var result = try ctx.cli.run(&.{
        "action", "invoke", "nonexistent-action", "{}",
    });
    defer result.deinit();

    // Just verify it doesn't crash - behavior may vary
    _ = result.succeeded();
}

// =============================================================================
// Worker Registration
// =============================================================================

test "e2e/worker: register succeeds" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // flo worker register worker-1 task_a
    try ctx.exec(&.{ "worker", "register", "worker-1", "task_a" });
}

test "e2e/worker: register multiple workers" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Register multiple workers
    try ctx.exec(&.{ "worker", "register", "worker-a", "process" });
    try ctx.exec(&.{ "worker", "register", "worker-b", "process" });
    try ctx.exec(&.{ "worker", "register", "worker-c", "analyze" });
}

// =============================================================================
// Worker Task Processing
// =============================================================================

test "e2e/worker: await with short timeout" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Register a worker
    try ctx.exec(&.{ "worker", "register", "await-worker", "empty-queue" });

    // Await with short timeout (should return quickly with no task)
    var result = try ctx.cli.run(&.{
        "worker",      "await",        "empty-queue",
        "--worker-id", "await-worker",
        "--block", "100", // 100ms timeout
    });
    defer result.deinit();

    // Should succeed (timeout is not an error)
    try stdx.testing.assertSucceeded(result);
}

// =============================================================================
// Full Workflow
// =============================================================================

test "e2e/action/worker: invoke and await task" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    const action_name = "workflow-test";
    const worker_id = "workflow-worker";

    // 1. Register the action
    try ctx.exec(&.{ "action", "register", action_name });

    // 2. Register a worker for this action type
    try ctx.exec(&.{ "worker", "register", worker_id, action_name });

    // 3. Invoke the action
    var invoke_result = try ctx.cli.run(&.{
        "action", "invoke", action_name, "{\"task\":\"process-data\"}",
    });
    defer invoke_result.deinit();
    try stdx.testing.assertSucceeded(invoke_result);

    const run_id = extractRunId(invoke_result.stdout) orelse return error.NoRunId;

    // 4. The worker gets the run, its payload exactly as invoked: nothing of
    // the assignment's caller block before it.
    var await_result = try ctx.cli.run(&.{
        "worker",      "await",   action_name,
        "--worker-id", worker_id, "--block",
        "2000",
    });
    defer await_result.deinit();
    // Its task id names the run's first delivery: the term and log index
    // its deliver was made at, then the action.
    const id = action_ops.TaskId.parse(taskIdOf(await_result.stdout) orelse return error.NoTask) orelse return error.NoTask;
    try testing.expect(id.term >= 1 and id.index >= 1);
    const want = try std.fmt.allocPrint(testing.allocator, "Task: {s}:1:{d}:{d}:{s}\nAction: {s}\nAttempt: 1\nPayload: {{\"task\":\"process-data\"}}\n", .{ run_id, id.term, id.index, action_name, action_name });
    defer testing.allocator.free(want);
    try testing.expectEqualStrings(want, await_result.stdout);
}

test "e2e/action/worker: a touch keeps a task, and a complete may name its outcome, at most 256 bytes" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    try ctx.exec(&.{ "action", "register", "kept" });
    const run_id = extractRunId(try ctx.execCapture(&.{ "action", "invoke", "kept", "{}" })) orelse return error.NoRunId;
    var taken = try ctx.cli.run(&.{ "worker", "await", "kept", "--worker-id", "kw", "--block", "5000" });
    defer taken.deinit();
    try testing.expectEqual(@as(u8, 0), taken.exit_code);
    const id = taskIdOf(taken.stdout) orelse return error.NoTask;

    var touch = try ctx.cli.run(&.{ "worker", "touch", id, "--worker-id", "kw" });
    defer touch.deinit();
    try testing.expectEqual(@as(u8, 0), touch.exit_code);
    try testing.expect(std.mem.startsWith(u8, touch.stdout, "Expires at: "));
    // Another worker can't keep it.
    var other = try ctx.cli.run(&.{ "worker", "touch", id, "--worker-id", "someone-else" });
    defer other.deinit();
    try testing.expectEqual(@as(u8, 3), other.exit_code);

    const long: [257]u8 = @splat('o');
    var too_long = try ctx.cli.run(&.{ "worker", "complete", id, "--worker-id", "kw", "--outcome", &long });
    defer too_long.deinit();
    try testing.expectEqual(@as(u8, 2), too_long.exit_code);
    var done = try ctx.cli.run(&.{ "worker", "complete", id, "--worker-id", "kw", "--outcome", "approved", "--result", "{\"ok\":1}" });
    defer done.deinit();
    try testing.expectEqual(@as(u8, 0), done.exit_code);
    var status = try ctx.cli.run(&.{ "action", "status", run_id });
    defer status.deinit();
    try testing.expect(status.contains("status: completed\n"));
}

// =============================================================================
// Namespace Isolation
// =============================================================================

test "e2e/action: different namespaces" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Register same action name in different namespaces
    try ctx.exec(&.{ "action", "register", "shared-name", "--namespace", "ns1" });
    try ctx.exec(&.{ "action", "register", "shared-name", "--namespace", "ns2" });

    // Invoke in ns1
    var result1 = try ctx.cli.run(&.{
        "action",      "invoke", "shared-name", "{}",
        "--namespace", "ns1",
    });
    defer result1.deinit();
    try stdx.testing.assertSucceeded(result1);

    // Invoke in ns2
    var result2 = try ctx.cli.run(&.{
        "action",      "invoke", "shared-name", "{}",
        "--namespace", "ns2",
    });
    defer result2.deinit();
    try stdx.testing.assertSucceeded(result2);
}

// =============================================================================
// Error Handling
// =============================================================================

test "e2e/action: status on invalid run_id" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Try to get status of non-existent run
    var result = try ctx.cli.run(&.{
        "action", "status", "invalid-run-id-12345",
    });
    defer result.deinit();

    // An unknown run is not found.
    try testing.expectEqual(@as(u8, 1), result.exit_code);
}

test "e2e/worker: complete non-existent task" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Register worker first
    try ctx.exec(&.{ "worker", "register", "error-worker", "any" });

    // Try to complete a non-existent task
    var result = try ctx.cli.run(&.{
        "worker",      "complete",     "nonexistent-task-id",
        "--worker-id", "error-worker", "--result",
        "{}",
    });
    defer result.deinit();

    // Not a task id await printed: refused before anything is sent.
    try testing.expectEqual(@as(u8, 2), result.exit_code);
    // One that names no run: not found.
    var missing = try ctx.cli.run(&.{ "worker", "complete", "act-0:1:1:1:any", "--worker-id", "error-worker", "--result", "{}" });
    defer missing.deinit();
    try testing.expectEqual(@as(u8, 1), missing.exit_code);
}

test "e2e/worker: fail non-existent task" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Register worker first
    try ctx.exec(&.{ "worker", "register", "error-worker-2", "any" });

    // Try to fail a non-existent task
    var result = try ctx.cli.run(&.{
        "worker",      "fail",           "nonexistent-task-id-2",
        "--worker-id", "error-worker-2", "--error",
        "test error",
    });
    defer result.deinit();

    // Not a task id await printed: refused before anything is sent.
    try testing.expectEqual(@as(u8, 2), result.exit_code);
    var missing = try ctx.cli.run(&.{ "worker", "fail", "act-0:1:1:1:any", "--worker-id", "error-worker-2", "--error", "test error" });
    defer missing.deinit();
    try testing.expectEqual(@as(u8, 1), missing.exit_code);
}

// =============================================================================
// Full Result Flow (SDK-Ready Tests)
// =============================================================================

/// The task id an await printed ("Task: {id}").
fn taskIdOf(output: []const u8) ?[]const u8 {
    const start = (std.mem.indexOf(u8, output, "Task: ") orelse return null) + "Task: ".len;
    const end = std.mem.indexOfScalarPos(u8, output, start, '\n') orelse output.len;
    return if (end > start) output[start..end] else null;
}

/// Helper to extract run_id from invoke output ("Result: {run_id}")
fn extractRunId(output: []const u8) ?[]const u8 {
    const prefix = "Result: ";
    if (std.mem.startsWith(u8, output, prefix)) {
        // Find end of run_id (newline or end of string)
        const run_id_start = prefix.len;
        var end = run_id_start;
        while (end < output.len and output[end] != '\n' and output[end] != '\r') {
            end += 1;
        }
        if (end > run_id_start) {
            return output[run_id_start..end];
        }
    }
    return null;
}

test "extractRunId helper" {
    try testing.expectEqualStrings("myaction-123-1", extractRunId("Result: myaction-123-1\n").?);
    try testing.expectEqualStrings("test-id", extractRunId("Result: test-id").?);
    try testing.expect(extractRunId("OK") == null);
    try testing.expect(extractRunId("Result: ") == null);
}

/// Poll a CLI command until it succeeds (exit code 0), retrying up to timeout_ms.
fn pollUntilSuccess(ctx: *stdx.testing.TestContext, args: []const []const u8, timeout_ms: u64) !stdx.testing.CommandResult {
    const interval_ns: u64 = 200 * std.time.ns_per_ms;
    const max_attempts = @max(timeout_ms / 200, 1);
    var last: stdx.testing.CommandResult = try ctx.cli.run(args);
    if (last.succeeded()) return last;
    for (1..max_attempts) |_| {
        last.deinit();
        @import("stdx").time.sleep(interval_ns);
        last = try ctx.cli.run(args);
        if (last.succeeded()) return last;
    }
    return last;
}

/// Poll a CLI command until stdout contains `needle`, retrying up to timeout_ms.
fn pollForOutput(ctx: *stdx.testing.TestContext, args: []const []const u8, needle: []const u8, timeout_ms: u64) !stdx.testing.CommandResult {
    const interval_ns: u64 = 200 * std.time.ns_per_ms;
    const max_attempts = @max(timeout_ms / 200, 1);
    var last: stdx.testing.CommandResult = try ctx.cli.run(args);
    if (last.succeeded() and last.stdoutContains(needle)) return last;
    for (1..max_attempts) |_| {
        last.deinit();
        @import("stdx").time.sleep(interval_ns);
        last = try ctx.cli.run(args);
        if (last.succeeded() and last.stdoutContains(needle)) return last;
    }
    return last;
}

test "e2e/action/worker: full result flow - invoke, await, complete, verify" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    const action_name = "result-flow-test";
    const worker_id = "result-worker";
    const input_payload = "{\"task\":\"process\",\"data\":42}";
    const result_payload = "{\"status\":\"success\",\"processed\":true,\"count\":100}";

    // 1. Register the action
    try ctx.exec(&.{ "action", "register", action_name });

    // 2. Register a worker for this action type
    try ctx.exec(&.{ "worker", "register", worker_id, action_name });

    // 3. Invoke the action and capture run_id
    const invoke_output = try ctx.execCapture(&.{
        "action", "invoke", action_name, input_payload,
    });

    const run_id = extractRunId(invoke_output) orelse {
        std.debug.print("\nFailed to extract run_id from: '{s}'\n", .{invoke_output});
        return error.TestFailed;
    };

    std.debug.print("\n[TEST] Invoked action, got run_id: {s}\n", .{run_id});

    // 4. Check initial status (should be pending) — poll to let Raft commit
    var status1 = try pollUntilSuccess(ctx, &.{ "action", "status", run_id }, 5000);
    defer status1.deinit();
    try stdx.testing.assertSucceeded(status1);
    // No worker has taken it yet.
    try testing.expect(!status1.stdoutContains("worker_id:"));
    var pending_json = try ctx.cli.run(&.{ "action", "status", run_id, "-o", "json" });
    defer pending_json.deinit();
    try testing.expect(pending_json.stdoutContains("\"worker_id\":null"));

    // 5. Worker awaits and receives task (using blocking)
    var await_result = try ctx.cli.run(&.{
        "worker",      "await",   action_name,
        "--worker-id", worker_id,
        "--block", "5000", // Block up to 5 seconds waiting for task
    });
    defer await_result.deinit();

    std.debug.print("[TEST] Await result: succeeded={}, stdout='{s}', stderr='{s}'\n", .{
        await_result.succeeded(),
        std.mem.trim(u8, await_result.stdout, &std.ascii.whitespace),
        std.mem.trim(u8, await_result.stderr, &std.ascii.whitespace),
    });

    if (!await_result.succeeded()) {
        std.debug.print("\nWorker await failed\n", .{});
        ctx.dumpServerLogs();
        return error.TestFailed;
    }

    const output = std.mem.trim(u8, await_result.stdout, &std.ascii.whitespace);
    if (output.len == 0 or std.mem.eql(u8, output, "(no tasks)")) {
        std.debug.print("\nWorker did not receive task\n", .{});
        ctx.dumpServerLogs();
        return error.TestFailed;
    }

    // 6. Worker completes the task with result
    const task_id = taskIdOf(output) orelse return error.TestFailed;
    var complete_result = try ctx.cli.run(&.{
        "worker",       "complete", task_id,
        "--worker-id",  worker_id,  "--result",
        result_payload,
    });
    defer complete_result.deinit();

    if (!complete_result.succeeded()) {
        std.debug.print("\n[TEST] Worker complete FAILED:\n", .{});
        std.debug.print("  stdout: {s}\n", .{complete_result.stdout});
        std.debug.print("  stderr: {s}\n", .{complete_result.stderr});
        ctx.dumpServerLogs();
        return error.TestFailed;
    }
    try stdx.testing.assertSucceeded(complete_result);

    // 7. The final status is completed, with the output the worker sent.
    var status2 = try ctx.cli.run(&.{ "action", "status", run_id, "-o", "json" });
    defer status2.deinit();
    try testing.expectEqual(@as(u8, 0), status2.exit_code);
    const parsed = try std.json.parseFromSlice(std.json.Value, testing.allocator, status2.stdout, .{});
    defer parsed.deinit();
    const s = parsed.value.object;
    try testing.expectEqualStrings(run_id, s.get("run_id").?.string);
    try testing.expectEqualStrings("completed", s.get("status").?.string);
    try testing.expectEqualStrings(result_payload, s.get("output").?.string);
    try testing.expectEqual(@as(i64, 1), s.get("attempt").?.integer);
    try testing.expect(s.get("completed_at_ms").? == .integer);
    try testing.expect(s.get("error").? == .null);
    try testing.expectEqualStrings(worker_id, s.get("worker_id").?.string);

    var human = try ctx.cli.run(&.{ "action", "status", run_id });
    defer human.deinit();
    try testing.expect(human.stdoutContains("worker_id: " ++ worker_id ++ "\n"));
}

test "e2e/action/worker: worker fails task with retry" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    const action_name = "retry-test";
    const worker_id = "retry-worker";

    // 1. Register action with retries
    try ctx.exec(&.{
        "action",         "register", action_name,
        "--max-attempts", "3",
    });

    // 2. Register worker
    try ctx.exec(&.{ "worker", "register", worker_id, action_name });

    // 3. Invoke
    const invoke_output = try ctx.execCapture(&.{
        "action", "invoke", action_name, "{}",
    });

    const run_id = extractRunId(invoke_output) orelse {
        std.debug.print("\nFailed to extract run_id from: '{s}'\n", .{invoke_output});
        return error.TestFailed;
    };

    // 4. Worker awaits task — poll to let Raft enqueue
    var await_result = try ctx.cli.run(&.{
        "worker",      "await",   action_name,
        "--worker-id", worker_id, "--block",
        "5000",
    });
    defer await_result.deinit();

    // The invoke has applied, so the task is there to take.
    try testing.expectEqual(@as(u8, 0), await_result.exit_code);
    try testing.expect(await_result.stdoutContains(run_id));

    // 5. Worker fails the task (with retry enabled)
    var fail_result = try ctx.cli.run(&.{
        "worker",            "fail",    taskIdOf(await_result.stdout) orelse return error.TestFailed,
        "--worker-id",       worker_id, "--error",
        "Temporary failure",
    });
    defer fail_result.deinit();
    try stdx.testing.assertSucceeded(fail_result);

    // 6. The run is pending again, its first attempt's error kept.
    const status = try runStatusJson(ctx, run_id);
    defer status.deinit();
    const s = status.value.object;
    try testing.expectEqualStrings("pending", s.get("status").?.string);
    try testing.expectEqual(@as(i64, 1), s.get("attempt").?.integer);
    try testing.expectEqualStrings("Temporary failure", s.get("error").?.string);
    try testing.expect(s.get("output").? == .null);
}

test "e2e/action/worker: worker fails task permanently" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    const action_name = "fail-test";
    const worker_id = "fail-worker";

    // 1. Register action
    try ctx.exec(&.{ "action", "register", action_name });

    // 2. Register worker
    try ctx.exec(&.{ "worker", "register", worker_id, action_name });

    // 3. Invoke
    const invoke_output = try ctx.execCapture(&.{
        "action", "invoke", action_name, "{}",
    });

    const run_id = extractRunId(invoke_output) orelse {
        std.debug.print("\nFailed to extract run_id from: '{s}'\n", .{invoke_output});
        return error.TestFailed;
    };

    // 4. Worker awaits task — poll to let Raft enqueue
    var await_result = try ctx.cli.run(&.{
        "worker",      "await",   action_name,
        "--worker-id", worker_id, "--block",
        "5000",
    });
    defer await_result.deinit();

    // The invoke has applied, so the task is there to take.
    try testing.expectEqual(@as(u8, 0), await_result.exit_code);
    try testing.expect(await_result.stdoutContains(run_id));

    // 5. Worker fails the task (NO retry - permanent failure)
    var fail_result = try ctx.cli.run(&.{
        "worker",                           "fail",       taskIdOf(await_result.stdout) orelse return error.TestFailed,
        "--worker-id",                      worker_id,    "--error",
        "Permanent failure: invalid input", "--no-retry",
    });
    defer fail_result.deinit();
    try stdx.testing.assertSucceeded(fail_result);

    // 6. The run has failed, with the worker's error and no output.
    const status = try runStatusJson(ctx, run_id);
    defer status.deinit();
    const s = status.value.object;
    try testing.expectEqualStrings("failed", s.get("status").?.string);
    try testing.expectEqual(@as(i64, 1), s.get("attempt").?.integer);
    try testing.expectEqualStrings("Permanent failure: invalid input", s.get("error").?.string);
    try testing.expect(s.get("output").? == .null);
    try testing.expect(s.get("completed_at_ms").? == .integer);
}

/// A run's `action status -o json`, which must exit 0 and parse.
fn runStatusJson(ctx: *stdx.testing.TestContext, run_id: []const u8) !std.json.Parsed(std.json.Value) {
    var result = try ctx.cli.run(&.{ "action", "status", run_id, "-o", "json" });
    defer result.deinit();
    if (result.exit_code != 0) {
        std.debug.print("\naction status failed: '{s}' '{s}'\n", .{ result.stdout, result.stderr });
        return error.TestFailed;
    }
    return std.json.parseFromSlice(std.json.Value, testing.allocator, result.stdout, .{});
}
// =============================================================================
// Persistence / Restart
// =============================================================================

test "e2e/action: registered action survives restart" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .durability = .sync },
    });
    defer ctx.deinit();

    // Register an action
    try ctx.exec(&.{ "action", "register", "persist-test-action" });

    // Verify it exists before restart
    var before = try ctx.cli.run(&.{ "action", "list" });
    defer before.deinit();
    try stdx.testing.assertSucceeded(before);
    const before_output = std.mem.trim(u8, before.stdout, &std.ascii.whitespace);
    try testing.expect(std.mem.indexOf(u8, before_output, "persist-test-action") != null);

    // Restart the server
    try ctx.restartServer();

    // After restart, action should still exist
    var after = try ctx.cli.run(&.{ "action", "list" });
    defer after.deinit();
    try stdx.testing.assertSucceeded(after);

    const after_output = std.mem.trim(u8, after.stdout, &std.ascii.whitespace);
    try testing.expect(std.mem.indexOf(u8, after_output, "persist-test-action") != null);
}

test "e2e/action/runs: runs survive restart" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .durability = .sync },
    });
    defer ctx.deinit();

    // Register, invoke, verify run exists
    try ctx.exec(&.{ "action", "register", "persist-runs-action" });
    try ctx.exec(&.{ "action", "invoke", "persist-runs-action", "{}" });

    var before = try ctx.cli.run(&.{ "action", "runs", "persist-runs-action" });
    defer before.deinit();
    try stdx.testing.assertSucceeded(before);
    const before_output = std.mem.trim(u8, before.stdout, &std.ascii.whitespace);
    try testing.expect(std.mem.indexOf(u8, before_output, "pending") != null);

    // Restart the server
    try ctx.restartServer();

    // After restart, action and runs should still exist
    var after_list = try ctx.cli.run(&.{ "action", "list" });
    defer after_list.deinit();
    try stdx.testing.assertSucceeded(after_list);
    const after_list_output = std.mem.trim(u8, after_list.stdout, &std.ascii.whitespace);
    try testing.expect(std.mem.indexOf(u8, after_list_output, "persist-runs-action") != null);

    var after = try ctx.cli.run(&.{ "action", "runs", "persist-runs-action" });
    defer after.deinit();
    try stdx.testing.assertSucceeded(after);

    const after_output = std.mem.trim(u8, after.stdout, &std.ascii.whitespace);
    try testing.expect(std.mem.indexOf(u8, after_output, "pending") != null);
}

// =============================================================================
// Action Runs Listing
// =============================================================================

test "e2e/action/runs: empty runs returns no runs" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Register an action but don't invoke it
    try ctx.exec(&.{ "action", "register", "no-runs-action" });

    // List runs — should show (no runs) or empty table
    var result = try ctx.cli.run(&.{ "action", "runs", "no-runs-action" });
    defer result.deinit();

    try stdx.testing.assertSucceeded(result);
    const output = std.mem.trim(u8, result.stdout, &std.ascii.whitespace);
    try testing.expect(std.mem.eql(u8, output, "(no runs)"));
}

test "e2e/action/runs: shows pending run after invoke" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    const action_name = "runs-pending-test";

    // Register and invoke
    try ctx.exec(&.{ "action", "register", action_name });
    try ctx.exec(&.{ "action", "invoke", action_name, "{\"x\":1}" });

    // List runs
    var result = try ctx.cli.run(&.{ "action", "runs", action_name });
    defer result.deinit();

    try stdx.testing.assertSucceeded(result);
    const output = std.mem.trim(u8, result.stdout, &std.ascii.whitespace);

    // Should contain table header and at least one row with "pending"
    try testing.expect(std.mem.indexOf(u8, output, "RUN ID") != null);
    try testing.expect(std.mem.indexOf(u8, output, "pending") != null);
    try testing.expect(std.mem.indexOf(u8, output, action_name) != null);
}

test "e2e/action/runs: shows multiple runs" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    const action_name = "runs-multi-test";

    // Register and invoke 3 times
    try ctx.exec(&.{ "action", "register", action_name });
    try ctx.exec(&.{ "action", "invoke", action_name, "{\"n\":1}" });
    try ctx.exec(&.{ "action", "invoke", action_name, "{\"n\":2}" });
    try ctx.exec(&.{ "action", "invoke", action_name, "{\"n\":3}" });

    // List runs
    var result = try ctx.cli.run(&.{ "action", "runs", action_name });
    defer result.deinit();

    try stdx.testing.assertSucceeded(result);
    const output = std.mem.trim(u8, result.stdout, &std.ascii.whitespace);

    // Count occurrences of "pending" — should be at least 3
    var pending_count: usize = 0;
    var search_pos: usize = 0;
    while (std.mem.indexOfPos(u8, output, search_pos, "pending")) |pos| {
        pending_count += 1;
        search_pos = pos + 7;
    }
    try testing.expect(pending_count >= 3);
}

test "e2e/action/runs: completed run shows completed status" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    const action_name = "runs-completed-test";
    const worker_id = "runs-complete-worker";

    // 1. Register action and worker
    try ctx.exec(&.{ "action", "register", action_name });
    try ctx.exec(&.{ "worker", "register", worker_id, action_name });

    // 2. Invoke
    const invoke_output = try ctx.execCapture(&.{
        "action", "invoke", action_name, "{\"data\":\"test\"}",
    });

    const run_id = extractRunId(invoke_output) orelse {
        std.debug.print("\nFailed to extract run_id from: '{s}'\n", .{invoke_output});
        return error.TestFailed;
    };

    // 3. Worker awaits and gets task
    var await_result = try ctx.cli.run(&.{
        "worker",      "await",   action_name,
        "--worker-id", worker_id, "--block",
        "5000",
    });
    defer await_result.deinit();

    if (!await_result.succeeded()) {
        std.debug.print("\nWorker await failed\n", .{});
        return error.TestFailed;
    }

    const await_output = std.mem.trim(u8, await_result.stdout, &std.ascii.whitespace);
    if (await_output.len == 0 or std.mem.eql(u8, await_output, "(no tasks)")) {
        std.debug.print("\nWorker did not receive task\n", .{});
        return error.TestFailed;
    }

    // 4. Worker completes the task
    // The task is the run's delivery.
    try testing.expect(std.mem.startsWith(u8, taskIdOf(await_result.stdout) orelse "", run_id));
    var complete_result = try ctx.cli.run(&.{
        "worker",          "complete", taskIdOf(await_result.stdout) orelse return error.TestFailed,
        "--worker-id",     worker_id,  "--result",
        "{\"done\":true}",
    });
    defer complete_result.deinit();
    try stdx.testing.assertSucceeded(complete_result);

    // 5. List runs — poll until "completed" appears (Raft commit lag)
    var runs_result = try pollForOutput(ctx, &.{ "action", "runs", action_name }, "completed", 5000);
    defer runs_result.deinit();

    try stdx.testing.assertSucceeded(runs_result);
    const runs_output = std.mem.trim(u8, runs_result.stdout, &std.ascii.whitespace);
    try testing.expect(std.mem.indexOf(u8, runs_output, "completed") != null);
}

test "e2e/action/runs: limit flag restricts output" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    const action_name = "runs-limit-test";

    // Register and invoke 5 times
    try ctx.exec(&.{ "action", "register", action_name });
    for (0..5) |_| {
        try ctx.exec(&.{ "action", "invoke", action_name, "{}" });
    }

    // List with --limit 2
    var result = try ctx.cli.run(&.{ "action", "runs", action_name, "--limit", "2" });
    defer result.deinit();

    try stdx.testing.assertSucceeded(result);
    const output = std.mem.trim(u8, result.stdout, &std.ascii.whitespace);

    // Count "pending" rows — should be exactly 2
    var pending_count: usize = 0;
    var search_pos: usize = 0;
    while (std.mem.indexOfPos(u8, output, search_pos, "pending")) |pos| {
        pending_count += 1;
        search_pos = pos + 7;
    }
    try testing.expect(pending_count == 2);
}

test "e2e/action/runs: pages of two, three of them, list every run once, newest first" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    const action_name = "runs-page-test";
    try ctx.exec(&.{ "action", "register", action_name });
    for (0..5) |_| try ctx.exec(&.{ "action", "invoke", action_name, "{}" });

    var result = try ctx.cli.run(&.{ "action", "runs", action_name, "--page", "2", "-o", "json", "--verbose" });
    defer result.deinit();
    try testing.expectEqual(@as(u8, 0), result.exit_code);
    // Three pages, each told on stderr: only paging reads more than one.
    try testing.expectEqual(@as(usize, 2), result.stderrCount("page: 2 runs, more"));
    try testing.expectEqual(@as(usize, 1), result.stderrCount("page: 1 runs, the last"));
    const parsed = try std.json.parseFromSlice([]const struct { run_id: []const u8, created_at_ms: i64 }, testing.allocator, result.stdout, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    const runs = parsed.value;
    try testing.expectEqual(@as(usize, 5), runs.len);
    for (runs, 0..) |r, i| {
        if (i == 0) continue;
        const prev = runs[i - 1];
        try testing.expect(r.created_at_ms < prev.created_at_ms or (r.created_at_ms == prev.created_at_ms and std.mem.order(u8, r.run_id, prev.run_id) == .gt));
    }
}

test "e2e/action/runs: a page past the most one holds, or a limit of 0, is refused saying so" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    try ctx.exec(&.{ "action", "register", "runs-page-bound" });
    for ([_][]const []const u8{
        &.{ "action", "runs", "runs-page-bound", "--page", "2000", "--limit", "5000" },
        &.{ "action", "runs", "runs-page-bound", "--limit", "0" },
        &.{ "workflow", "list-runs", "--search", "x", "--page", "2000" },
        &.{ "workflow", "list-runs", "--search", "x", "--limit", "0" },
    }, [_][]const u8{ "--page is at most 1024", "--limit is at least 1", "--page is at most 1024", "--limit is at least 1" }) |args, want| {
        var r = try ctx.cli.run(args);
        defer r.deinit();
        try testing.expect(r.exit_code != 0);
        try testing.expectEqual(@as(usize, 1), r.stderrCount(want));
    }
}

test "e2e/action/runs: only shows runs for specified action" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Register two different actions
    try ctx.exec(&.{ "action", "register", "runs-filter-alpha" });
    try ctx.exec(&.{ "action", "register", "runs-filter-beta" });

    // Invoke both
    try ctx.exec(&.{ "action", "invoke", "runs-filter-alpha", "{}" });
    try ctx.exec(&.{ "action", "invoke", "runs-filter-beta", "{}" });

    // List runs for alpha only
    var result = try ctx.cli.run(&.{ "action", "runs", "runs-filter-alpha" });
    defer result.deinit();

    try stdx.testing.assertSucceeded(result);
    const output = std.mem.trim(u8, result.stdout, &std.ascii.whitespace);

    // Should contain alpha runs
    try testing.expect(std.mem.indexOf(u8, output, "runs-filter-alpha") != null);
    // Should NOT contain beta runs
    try testing.expect(std.mem.indexOf(u8, output, "runs-filter-beta") == null);
}

// =============================================================================
// Label-Based Worker Filtering
// =============================================================================

test "e2e/worker: register with labels" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Register worker with JSON labels
    try ctx.exec(&.{
        "worker",   "register",                          "gpu-worker-1", "render",
        "--labels", "{\"gpu\":\"a100\",\"vram_gb\":16}",
    });
}

test "e2e/action/labels: matching worker receives task" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    const action_name = "label-match-test";
    const worker_id = "label-match-worker";

    // 1. Register action
    try ctx.exec(&.{ "action", "register", action_name });

    // 2. Register worker with labels
    try ctx.exec(&.{
        "worker",   "register",                              worker_id, action_name,
        "--labels", "{\"region\":\"us-east\",\"gpu\":true}",
    });

    // 3. Invoke with matching required labels (subset of worker labels)
    const invoke_output = try ctx.execCapture(&.{
        "action",                    "invoke",   action_name,
        "{\"task\":\"gpu-render\"}", "--labels", "{\"gpu\":true}",
    });

    const run_id = extractRunId(invoke_output) orelse {
        std.debug.print("\nFailed to extract run_id from: '{s}'\n", .{invoke_output});
        return error.TestFailed;
    };

    std.debug.print("\n[TEST] Invoked with labels, got run_id: {s}\n", .{run_id});

    // 4. Worker awaits - should receive the task (labels match)
    var await_result = try ctx.cli.run(&.{
        "worker",      "await",   action_name,
        "--worker-id", worker_id, "--block",
        "5000",
    });
    defer await_result.deinit();

    if (!await_result.succeeded()) {
        std.debug.print("\n[TEST] Worker await failed\n", .{});
        ctx.dumpServerLogs();
        return error.TestFailed;
    }

    const output = std.mem.trim(u8, await_result.stdout, &std.ascii.whitespace);
    std.debug.print("[TEST] Label-match await result: '{s}'\n", .{output});

    if (output.len == 0 or std.mem.eql(u8, output, "(no tasks)")) {
        std.debug.print("\n[TEST] Worker did not receive task despite matching labels\n", .{});
        ctx.dumpServerLogs();
        return error.TestFailed;
    }

    // Verify the task contains our payload
    try testing.expect(std.mem.indexOf(u8, output, "gpu-render") != null);
}

test "e2e/action/labels: mismatched worker gets no task" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    const action_name = "label-mismatch-test";
    const worker_id = "mismatch-worker";

    // 1. Register action
    try ctx.exec(&.{ "action", "register", action_name });

    // 2. Register worker with labels that do NOT match what the invoke requires
    try ctx.exec(&.{
        "worker",   "register",                               worker_id, action_name,
        "--labels", "{\"region\":\"eu-west\",\"gpu\":false}",
    });

    // 3. Invoke with required labels that don't match the worker
    var invoke_result = try ctx.cli.run(&.{
        "action",                   "invoke",   action_name,
        "{\"task\":\"needs-gpu\"}", "--labels", "{\"gpu\":true}",
    });
    defer invoke_result.deinit();
    try stdx.testing.assertSucceeded(invoke_result);

    // 4. Worker awaits with short timeout - should NOT receive the task
    var await_result = try ctx.cli.run(&.{
        "worker",      "await",   action_name,
        "--worker-id", worker_id,
        "--block", "1000", // 1 second - enough to try, not too long
    });
    defer await_result.deinit();

    // The worker should succeed but get no task assignment (label mismatch)
    const output = std.mem.trim(u8, await_result.stdout, &std.ascii.whitespace);
    std.debug.print("[TEST] Mismatch await result: succeeded={}, stdout='{s}'\n", .{
        await_result.succeeded(),
        output,
    });

    // Worker should get empty/no-tasks response due to label mismatch
    if (output.len > 0 and !std.mem.eql(u8, output, "(no tasks)")) {
        // If the worker somehow got a task, it should NOT contain our payload
        // because the label filter should have rejected it
        if (std.mem.indexOf(u8, output, "needs-gpu") != null) {
            std.debug.print("\n[TEST] FAIL: Mismatched worker received the task!\n", .{});
            return error.TestFailed;
        }
    }
    // Either empty, (no tasks), or timeout - all acceptable for label mismatch
}

test "e2e/action/labels: invoke without labels works for any worker" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    const action_name = "no-label-test";
    const worker_id = "any-worker";

    // 1. Register action
    try ctx.exec(&.{ "action", "register", action_name });

    // 2. Register worker WITH labels (but invoke won't require any)
    try ctx.exec(&.{
        "worker",   "register",                 worker_id, action_name,
        "--labels", "{\"region\":\"us-east\"}",
    });

    // 3. Invoke WITHOUT --labels (no label requirement)
    const invoke_output = try ctx.execCapture(&.{
        "action", "invoke", action_name, "{\"task\":\"universal\"}",
    });

    const run_id = extractRunId(invoke_output) orelse {
        std.debug.print("\nFailed to extract run_id from: '{s}'\n", .{invoke_output});
        return error.TestFailed;
    };
    _ = run_id;

    // 4. Worker should receive the task (no label filter applied)
    var await_result = try ctx.cli.run(&.{
        "worker",      "await",   action_name,
        "--worker-id", worker_id, "--block",
        "5000",
    });
    defer await_result.deinit();

    if (!await_result.succeeded()) {
        std.debug.print("\n[TEST] Worker await failed\n", .{});
        ctx.dumpServerLogs();
        return error.TestFailed;
    }

    const output = std.mem.trim(u8, await_result.stdout, &std.ascii.whitespace);
    std.debug.print("[TEST] No-label await result: '{s}'\n", .{output});

    if (output.len == 0 or std.mem.eql(u8, output, "(no tasks)")) {
        std.debug.print("\n[TEST] Worker did not receive task (no label filter should allow any)\n", .{});
        ctx.dumpServerLogs();
        return error.TestFailed;
    }

    try testing.expect(std.mem.indexOf(u8, output, "universal") != null);
}

test "e2e/action/labels/blocking: matching worker receives task via blocking" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    const action_name = "label-blocking-test";
    const worker_id = "label-blocking-worker";
    const input_payload = "{\"task\":\"labeled-blocking\"}";

    // 1. Register action
    try ctx.exec(&.{ "action", "register", action_name });

    // 2. Register worker with labels
    try ctx.exec(&.{
        "worker",   "register",               worker_id, action_name,
        "--labels", "{\"tier\":\"premium\"}",
    });

    // 3. Start worker await in background BEFORE invoke (blocking path)
    const ThreadResult = struct {
        result: ?stdx.testing.CommandResult = null,
        err: bool = false,
    };
    var thread_result = ThreadResult{};

    var await_thread = try std.Thread.spawn(.{}, struct {
        fn run(test_ctx: *stdx.testing.TestContext, act_name: []const u8, wkr_id: []const u8, result: *ThreadResult) void {
            result.result = test_ctx.cli.run(&.{
                "worker",      "await", act_name,
                "--worker-id", wkr_id,  "--block",
                "10000",
            }) catch {
                result.err = true;
                return;
            };
        }
    }.run, .{ ctx, action_name, worker_id, &thread_result });

    // 4. Wait for worker to start blocking
    @import("stdx").time.sleep(300 * std.time.ns_per_ms);

    // 5. Invoke with matching labels
    const invoke_output = try ctx.execCapture(&.{
        "action",      "invoke",   action_name,
        input_payload, "--labels", "{\"tier\":\"premium\"}",
    });

    const run_id = extractRunId(invoke_output) orelse {
        std.debug.print("\nFailed to extract run_id from: '{s}'\n", .{invoke_output});
        return error.TestFailed;
    };
    std.debug.print("\n[TEST] Invoked with labels, got run_id: {s}\n", .{run_id});

    // 6. Wait for worker thread
    await_thread.join();

    if (thread_result.err) {
        std.debug.print("\n[TEST] Worker thread failed\n", .{});
        return error.TestFailed;
    }

    if (thread_result.result) |*await_result| {
        defer await_result.deinit();

        const output = std.mem.trim(u8, await_result.stdout, &std.ascii.whitespace);
        std.debug.print("[TEST] Label-blocking await result: succeeded={}, stdout='{s}'\n", .{
            await_result.succeeded(),
            output,
        });

        if (await_result.succeeded() and output.len > 0 and !std.mem.eql(u8, output, "(no tasks)")) {
            std.debug.print("[TEST] SUCCESS: Worker received labeled task via blocking!\n", .{});
            try std.testing.expect(std.mem.indexOf(u8, output, "labeled-blocking") != null);
        } else {
            std.debug.print("[TEST] Worker did not receive labeled task via blocking\n", .{});
            ctx.dumpServerLogs();
            return error.TestFailed;
        }
    } else {
        std.debug.print("\n[TEST] No result from worker thread\n", .{});
        return error.TestFailed;
    }
}

test "e2e/action/blocking: worker await blocks until task arrives" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    const action_name = "blocking-test";
    const worker_id = "blocking-worker";
    const input_payload = "{\"blocking\":true}";

    // 1. Register the action
    try ctx.exec(&.{ "action", "register", action_name });

    // 2. Register a worker
    try ctx.exec(&.{ "worker", "register", worker_id, action_name });

    // 3. Start worker await in background with blocking (before any invoke)
    // This should block waiting for a task
    const ThreadResult = struct {
        result: ?stdx.testing.CommandResult = null,
        err: bool = false,
    };
    var thread_result = ThreadResult{};

    var await_thread = try std.Thread.spawn(.{}, struct {
        fn run(test_ctx: *stdx.testing.TestContext, act_name: []const u8, wkr_id: []const u8, result: *ThreadResult) void {
            result.result = test_ctx.cli.run(&.{
                "worker",      "await", act_name,
                "--worker-id", wkr_id,
                "--block", "10000", // Block up to 10 seconds waiting for task
            }) catch {
                result.err = true;
                return;
            };
        }
    }.run, .{ ctx, action_name, worker_id, &thread_result });

    // 4. Wait a bit to ensure worker is blocking
    @import("stdx").time.sleep(200 * std.time.ns_per_ms);

    // 5. Now invoke the action - this should wake up the blocked worker
    const invoke_output = try ctx.execCapture(&.{
        "action", "invoke", action_name, input_payload,
    });

    const run_id = extractRunId(invoke_output) orelse {
        std.debug.print("\nFailed to extract run_id from: '{s}'\n", .{invoke_output});
        return error.TestFailed;
    };
    std.debug.print("\n[TEST] Invoked action, got run_id: {s}\n", .{run_id});

    // 6. Wait for the worker thread to complete (should be quick now)
    await_thread.join();

    if (thread_result.err) {
        std.debug.print("\n[TEST] Worker thread failed\n", .{});
        return error.TestFailed;
    }

    if (thread_result.result) |*await_result| {
        defer await_result.deinit();

        // 7. Verify worker received the task
        const output = std.mem.trim(u8, await_result.stdout, &std.ascii.whitespace);
        std.debug.print("[TEST] Await result: succeeded={}, stdout='{s}'\n", .{ await_result.succeeded(), output });

        if (await_result.succeeded() and output.len > 0 and !std.mem.eql(u8, output, "(no tasks)")) {
            std.debug.print("[TEST] SUCCESS: Worker received task via blocking!\n", .{});
            // Task should contain our payload
            try std.testing.expect(std.mem.indexOf(u8, output, "blocking") != null);
        } else {
            std.debug.print("[TEST] Worker did not receive task via blocking\n", .{});
            ctx.dumpServerLogs();
            return error.TestFailed;
        }
    } else {
        std.debug.print("\n[TEST] No result from worker thread\n", .{});
        return error.TestFailed;
    }
}

// =============================================================================
// Await answered once
// =============================================================================

const proto = @import("src").protocol.proto;

/// Reads one whole response frame from `fd`, or null if none arrives in
/// `wait_ms`.
fn readFrame(fd: std.c.fd_t, buf: []u8, wait_ms: u32) !?proto.Response {
    var got: usize = 0;
    var waited: u32 = 0;
    while (waited < wait_ms) : (waited += 10) {
        const rc = std.c.recv(fd, buf[got..].ptr, buf.len - got, std.c.MSG.DONTWAIT);
        if (rc > 0) got += @intCast(rc) else if (rc == 0) return error.Closed;
        // A partial frame waits for the rest.
        if (proto.Response.parse(buf[0..got])) |r| {
            // Exactly one frame: anything past it is a second answer.
            try testing.expectEqual(got, @sizeOf(proto.ResponseHeader) + r.data.len);
            return r;
        } else |_| {}
        stdx.time.sleep(10 * std.time.ns_per_ms);
    }
    return null;
}

test "e2e/action: each await on one connection gets its own task and nothing else" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "once" });
    try ctx.exec(&.{ "action", "invoke", "once", "first-input" });
    try ctx.exec(&.{ "action", "invoke", "once", "second-input" });

    const fd = try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, ctx.getPort(), 1000);
    defer _ = std.c.close(fd);

    var await_buf: [64]u8 = undefined;
    const await_value = try awaitBody(&await_buf, "once");
    var inputs: [2][]const u8 = undefined;
    var buf: [4096]u8 = undefined;
    var copies: [2][64]u8 = undefined;
    for (0..2) |i| {
        const h = proto.RequestHeader.init(.action_await, 100 + i);
        const req: proto.Request = .{ .header = h, .namespace = "", .key = "worker-1", .value = await_value, .options = "" };
        var frame_buf: [256]u8 = undefined;
        const frame = try keyed.frame(req, &frame_buf);
        if (std.c.write(fd, frame.ptr, frame.len) != @as(isize, @intCast(frame.len))) return error.ShortWrite;

        const r = (try readFrame(fd, &buf, 3000)) orelse return error.NoAnswer;
        try testing.expectEqual(@as(u64, 100 + i), r.header.request_id);
        try testing.expectEqual(@backingInt(proto.StatusCode.ok), r.header.status);
        // The input closes the task.
        const input = if (std.mem.endsWith(u8, r.data, "first-input")) "first-input" else if (std.mem.endsWith(u8, r.data, "second-input")) "second-input" else return error.NoTask;
        @memcpy(copies[i][0..input.len], input);
        inputs[i] = copies[i][0..input.len];
    }
    try testing.expect(!std.mem.eql(u8, inputs[0], inputs[1]));
    // No stray frame follows either answer.
    try testing.expectEqual(@as(?proto.Response, null), try readFrame(fd, &buf, 300));
}

// =============================================================================
// Invoke value layout
// =============================================================================

/// Sends one request on `fd` and returns its answer.
fn rawCall(fd: std.c.fd_t, op: proto.OpCode, key: []const u8, value: []const u8, buf: []u8) !proto.Response {
    const h = proto.RequestHeader.init(op, 1);
    const req: proto.Request = .{ .header = h, .namespace = "", .key = key, .value = value, .options = "" };
    var frame_buf: [512]u8 = undefined;
    const frame = try keyed.frame(req, &frame_buf);
    if (std.c.write(fd, frame.ptr, frame.len) != @as(isize, @intCast(frame.len))) return error.ShortWrite;
    return (try readFrame(fd, buf, 5000)) orelse error.NoAnswer;
}

const action_ops = @import("src").protocol.action_ops;

/// An await's body naming `action`, waiting the server's default.
fn awaitBody(buf: []u8, action: []const u8) ![]const u8 {
    var names: [action_ops.ActionName.max_size]u8 = undefined;
    return action_ops.op("action.await").request.encodeInto(buf, .{ .actions = try action_ops.actionNames(&names, &.{action}), .block_ms = 30_000, .request_key = null });
}

/// The input of the task an await's answer carries, which must have no caller.
fn assignedPayload(data: []const u8) ![]const u8 {
    var diag: @import("src").protocol.schema.Diagnostic = .{};
    const task = (try action_ops.op("action.await").response.decodeAll(data, &diag)).task orelse return error.NoTask;
    try testing.expect(task.caller_run == null);
    return task.input;
}

test "e2e/action: an invoke value is a has_labels byte, the labels if set, then the input, byte for byte" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "layout" });
    try ctx.exec(&.{ "worker", "register", "w-plain", "layout" });
    try ctx.exec(&.{ "worker", "register", "w-gpu", "layout", "--labels", "{\"gpu\":true}" });

    const fd = try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, ctx.getPort(), 1000);
    defer _ = std.c.close(fd);
    var buf: [4096]u8 = undefined;

    // The labelled run first: a worker without the label must skip it.
    const labelled = try rawCall(fd, .action_invoke, "layout", "\x01\x0c\x00{\"gpu\":true}xy", &buf);
    try testing.expectEqual(@backingInt(proto.StatusCode.ok), labelled.header.status);
    const plain = try rawCall(fd, .action_invoke, "layout", "\x00z", &buf);
    try testing.expectEqual(@backingInt(proto.StatusCode.ok), plain.header.status);

    var await_buf: [64]u8 = undefined;
    const await_value = try awaitBody(&await_buf, "layout");
    const to_plain = try rawCall(fd, .action_await, "w-plain", await_value, &buf);
    try testing.expectEqual(@backingInt(proto.StatusCode.ok), to_plain.header.status);
    try testing.expectEqualStrings("z", try assignedPayload(to_plain.data));

    const to_gpu = try rawCall(fd, .action_await, "w-gpu", await_value, &buf);
    try testing.expectEqual(@backingInt(proto.StatusCode.ok), to_gpu.header.status);
    try testing.expectEqualStrings("xy", try assignedPayload(to_gpu.data));

    // Malformed values are refused, not read some other way.
    for ([_][]const u8{
        "",
        "\x02x",
        "\x01\x0d\x00{\"gpu\":true}",
        "\x01\x04\x00true",
    }) |value| {
        const r = try rawCall(fd, .action_invoke, "layout", value, &buf);
        try testing.expectEqual(@backingInt(proto.StatusCode.bad_request), r.header.status);
    }
}

test "e2e/action: a task held past its action's timeout goes back to pending, then times out" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // The shortest lease an action may have.
    try ctx.exec(&.{ "action", "register", "slow-task", "--timeout", "5000", "--max-attempts", "2" });
    try ctx.exec(&.{ "worker", "register", "slow-worker", "slow-task" });
    const run_id = extractRunId(try ctx.execCapture(&.{ "action", "invoke", "slow-task", "{}" })) orelse return error.TestFailed;

    for ([_][]const u8{ "pending", "timed_out" }) |want| {
        // Taken, then neither completed nor touched past the timeout.
        var taken = try ctx.cli.run(&.{ "worker", "await", "slow-task", "--worker-id", "slow-worker", "--block", "5000" });
        defer taken.deinit();
        try testing.expectEqual(@as(u8, 0), taken.exit_code);
        try testing.expect(taken.contains(run_id));
        // The lease, plus slack for the duty's next tick.
        stdx.time.sleep(7000 * std.time.ns_per_ms);

        var status = try ctx.cli.run(&.{ "action", "status", run_id });
        defer status.deinit();
        try testing.expectEqual(@as(u8, 0), status.exit_code);
        var line_buf: [64]u8 = undefined;
        const line = try std.fmt.bufPrint(&line_buf, "status: {s}\n", .{want});
        if (!status.contains(line)) {
            std.debug.print("\nwanted {s}, got: {s}\n", .{ want, status.stdout });
            return error.TestUnexpectedResult;
        }
    }
}

/// `action info -o json` for `name`, which must exit 0 and parse.
fn actionInfoJson(ctx: *stdx.testing.TestContext, name: []const u8) !std.json.Parsed(std.json.Value) {
    var result = try ctx.cli.run(&.{ "action", "info", name, "-o", "json" });
    defer result.deinit();
    if (result.exit_code != 0) return error.TestFailed;
    return std.json.parseFromSlice(std.json.Value, testing.allocator, result.stdout, .{});
}

test "e2e/action/register: no --timeout or --max-attempts leaves both to the server" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    try ctx.exec(&.{ "action", "register", "defaulted" });
    try ctx.exec(&.{ "action", "register", "named", "--timeout", "6000", "--max-attempts", "1" });
    const d = try actionInfoJson(ctx, "defaulted");
    defer d.deinit();
    try testing.expectEqual(@as(i64, 300000), d.value.object.get("timeout_ms").?.integer);
    try testing.expectEqual(@as(i64, 3), d.value.object.get("max_attempts").?.integer);
    const n = try actionInfoJson(ctx, "named");
    defer n.deinit();
    try testing.expectEqual(@as(i64, 6000), n.value.object.get("timeout_ms").?.integer);
    try testing.expectEqual(@as(i64, 1), n.value.object.get("max_attempts").?.integer);
}

/// Invoke `action` and take its task as `worker`: the run id and task id.
fn takeOne(ctx: *stdx.testing.TestContext, action: []const u8, worker: []const u8, run_buf: []u8, task_buf: []u8) !struct { run: []const u8, task: []const u8 } {
    const invoked = try ctx.execCapture(&.{ "action", "invoke", action, "{}" });
    const run = extractRunId(invoked) orelse return error.TestFailed;
    @memcpy(run_buf[0..run.len], run);
    var await_result = try ctx.cli.run(&.{ "worker", "await", action, "--worker-id", worker, "--block", "5000" });
    defer await_result.deinit();
    const task = taskIdOf(await_result.stdout) orelse return error.TestFailed;
    @memcpy(task_buf[0..task.len], task);
    return .{ .run = run_buf[0..run.len], .task = task_buf[0..task.len] };
}

test "e2e/action/worker: fail retries unless told not to, and --abandoned counts no attempt" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    try ctx.exec(&.{ "action", "register", "flaky", "--max-attempts", "3" });
    try ctx.exec(&.{ "worker", "register", "fw", "flaky" });
    var rb: [64]u8 = undefined;
    var tb: [256]u8 = undefined;

    // Plain fail: the run is tried again.
    const one = try takeOne(ctx, "flaky", "fw", &rb, &tb);
    try ctx.exec(&.{ "worker", "fail", one.task, "--worker-id", "fw", "--error", "once" });
    {
        const s = try runStatusJson(ctx, one.run);
        defer s.deinit();
        try testing.expectEqualStrings("pending", s.value.object.get("status").?.string);
    }
    // Handed back: the second delivery's attempt isn't counted, so the run
    // has used one, as before it was taken.
    var tb2: [256]u8 = undefined;
    var await2 = try ctx.cli.run(&.{ "worker", "await", "flaky", "--worker-id", "fw", "--block", "5000" });
    defer await2.deinit();
    const second = taskIdOf(await2.stdout) orelse return error.TestFailed;
    @memcpy(tb2[0..second.len], second);
    try ctx.exec(&.{ "worker", "fail", tb2[0..second.len], "--worker-id", "fw", "--abandoned" });
    {
        const s = try runStatusJson(ctx, one.run);
        defer s.deinit();
        try testing.expectEqualStrings("pending", s.value.object.get("status").?.string);
        try testing.expectEqual(@as(i64, 1), s.value.object.get("attempt").?.integer);
    }
    // --abandoned and --no-retry contradict each other.
    var both = try ctx.cli.run(&.{ "worker", "fail", tb2[0..second.len], "--worker-id", "fw", "--abandoned", "--no-retry" });
    defer both.deinit();
    try testing.expect(both.exit_code != 0);
}

test "e2e/action/run-delete: a live run is refused; an ended one goes, with its history" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    try ctx.exec(&.{ "action", "register", "gone" });
    try ctx.exec(&.{ "worker", "register", "gw", "gone" });
    var rb: [64]u8 = undefined;
    var tb: [256]u8 = undefined;
    const t = try takeOne(ctx, "gone", "gw", &rb, &tb);
    var live = try ctx.cli.run(&.{ "action", "run-delete", t.run });
    defer live.deinit();
    try stdx.testing.assertFailed(live);
    try stdx.testing.assertContains(live, "the run hasn't ended; delete it once it ends");

    try ctx.exec(&.{ "worker", "complete", t.task, "--worker-id", "gw" });
    var deleted = try ctx.cli.run(&.{ "action", "run-delete", t.run });
    defer deleted.deinit();
    try stdx.testing.assertSucceeded(deleted);
    for ([_][]const u8{ "status", "history", "run-delete" }) |verb| {
        var r = try ctx.cli.run(&.{ "action", verb, t.run });
        defer r.deinit();
        try stdx.testing.assertFailed(r);
        try stdx.testing.assertContains(r, "not found");
    }
}

test "e2e/action/status: a completed run's named outcome is shown" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    try ctx.exec(&.{ "action", "register", "decide" });
    try ctx.exec(&.{ "worker", "register", "dw", "decide" });
    var rb: [64]u8 = undefined;
    var tb: [256]u8 = undefined;
    const t = try takeOne(ctx, "decide", "dw", &rb, &tb);
    try ctx.exec(&.{ "worker", "complete", t.task, "--worker-id", "dw", "--outcome", "approved" });
    const s = try runStatusJson(ctx, t.run);
    defer s.deinit();
    try testing.expectEqualStrings("approved", s.value.object.get("outcome").?.string);
    const table = try ctx.execCapture(&.{ "action", "status", t.run });
    try testing.expect(std.mem.indexOf(u8, table, "outcome: approved") != null);
}

/// The shard `name` routes to in namespace `id` on `shards` shards, as the
/// server's router places an action or a stream by its name.
fn shardOfName(shards: u16, id: @import("src").node.router.NamespaceId, name: []const u8) u16 {
    const router = @import("src").node.router;
    return switch (@import("src").node.layout.Layout.forTest(shards).router(0).route(router.routeNsKey(id, name))) {
        .local => 0,
        .shard => |s| s.shard_id,
    };
}

test "e2e/action/routing: on 12 shards, in a namespace of its own, runs of actions off shard 0 go through every op keyed by the run" {
    const shards = 12;
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = shards } });
    defer ctx.deinit();
    const ns = "ar-ns";
    try ctx.exec(&.{ "namespace", "create", ns });
    // The first namespace created takes the first allocated id, so its
    // actions' shards follow from it, as the server routes them. Each run
    // id says where the server put its run: checked below, so a wrong
    // guess here fails rather than testing shard 0.
    const first: @import("src").node.router.NamespaceId = .of(16);

    // Actions whose runs live off shard 0, each on a shard of its own.
    var names: [4][16]u8 = undefined;
    var lens: [4]usize = undefined;
    var used: [shards]bool = @splat(false);
    var found: usize = 0;
    var i: usize = 0;
    while (found < names.len) : (i += 1) {
        if (i == 256) return error.TooFewShards;
        var b: [16]u8 = undefined;
        const name = try std.fmt.bufPrint(&b, "ar-act-{d}", .{i});
        const s = shardOfName(shards, first, name);
        if (s == 0 or used[s]) continue;
        used[s] = true;
        @memcpy(names[found][0..name.len], name);
        lens[found] = name.len;
        found += 1;
    }

    for (&names, lens) |*nb, len| {
        const action = nb[0..len];
        var wb: [24]u8 = undefined;
        const worker = try std.fmt.bufPrint(&wb, "{s}-w", .{action});
        try ctx.exec(&.{ "action", "register", action, "--max-attempts", "2", "-n", ns });
        try ctx.exec(&.{ "worker", "register", worker, action, "-n", ns });

        var run_buf: [64]u8 = undefined;
        const run = blk: {
            const out = try ctx.execCapture(&.{ "action", "invoke", action, "{\"n\":1}", "-n", ns });
            const r = extractRunId(out) orelse {
                std.debug.print("\nno run id in '{s}'\n", .{out});
                return error.TestFailed;
            };
            @memcpy(run_buf[0..r.len], r);
            break :blk run_buf[0..r.len];
        };
        // The run is on the shard its id's slot names, the action's, and not 0.
        {
            const slot = @import("src").node.run_id.extractSlot(run) orelse return error.TestFailed;
            const at = @import("src").node.layout.Layout.forTest(shards).router(0).slotToShard(slot);
            try testing.expect(at != 0);
            try testing.expectEqual(shardOfName(shards, first, action), at);
        }

        // Delivered, touched and failed: pending again, with the error.
        var first_task = try ctx.cli.run(&.{ "worker", "await", action, "--worker-id", worker, "--block", "5000", "-n", ns });
        defer first_task.deinit();
        try testing.expect(first_task.stdoutContains(run));
        const task1 = taskIdOf(first_task.stdout) orelse return error.TestFailed;
        var touched = try ctx.cli.run(&.{ "worker", "touch", task1, "--worker-id", worker, "-n", ns });
        defer touched.deinit();
        try stdx.testing.assertContains(touched, "Expires at: ");
        var failed = try ctx.cli.run(&.{ "worker", "fail", task1, "--worker-id", worker, "--error", "first try", "-n", ns });
        defer failed.deinit();
        try testing.expectEqualStrings("OK\n", failed.stdout);
        {
            var s = try ctx.cli.run(&.{ "action", "status", run, "-n", ns });
            defer s.deinit();
            try stdx.testing.assertContains(s, "status: pending");
            try stdx.testing.assertContains(s, "error: first try");
        }
        // A live run isn't deleted.
        var live = try ctx.cli.run(&.{ "action", "run-delete", run, "-n", ns });
        defer live.deinit();
        try stdx.testing.assertContains(live, "the run hasn't ended; delete it once it ends");

        // Delivered again and completed.
        var second_task = try ctx.cli.run(&.{ "worker", "await", action, "--worker-id", worker, "--block", "5000", "-n", ns });
        defer second_task.deinit();
        const task2 = taskIdOf(second_task.stdout) orelse return error.TestFailed;
        try testing.expect(!std.mem.eql(u8, task1, task2));
        var completed = try ctx.cli.run(&.{ "worker", "complete", task2, "--worker-id", worker, "--result", "done", "-n", ns });
        defer completed.deinit();
        try testing.expectEqualStrings("OK\n", completed.stdout);
        {
            var s = try ctx.cli.run(&.{ "action", "status", run, "-n", ns });
            defer s.deinit();
            try stdx.testing.assertContains(s, "status: completed");
            try stdx.testing.assertContains(s, "attempt: 2");
            try stdx.testing.assertContains(s, "output: done");
        }
        {
            var h = try ctx.cli.run(&.{ "action", "history", run, "-n", ns });
            defer h.deinit();
            for ([_][]const u8{ "action_invoked\t{\"n\":1}", "action_released\tfirst try", "action_settled\tdone", "action_ended\t", "has_more: false" }) |line|
                try stdx.testing.assertContains(h, line);
        }
        // Not in another namespace.
        {
            var other = try ctx.cli.run(&.{ "action", "status", run });
            defer other.deinit();
            try stdx.testing.assertContains(other, "Run not found");
        }

        // Deleted once ended, its history with it.
        var deleted = try ctx.cli.run(&.{ "action", "run-delete", run, "-n", ns });
        defer deleted.deinit();
        try testing.expectEqualStrings("OK\n", deleted.stdout);
        {
            var s = try ctx.cli.run(&.{ "action", "status", run, "-n", ns });
            defer s.deinit();
            try stdx.testing.assertContains(s, "Run not found");
            var h = try ctx.cli.run(&.{ "action", "history", run, "-n", ns });
            defer h.deinit();
            try stdx.testing.assertContains(h, "no such run");
        }
    }
}

test "e2e/action/runs-delete: on 12 shards, in a namespace of its own, an action off shard 0 has its ended runs deleted, its live one kept" {
    const shards = 12;
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = shards } });
    defer ctx.deinit();
    const ns = "rd-ns";
    try ctx.exec(&.{ "namespace", "create", ns });
    const first: @import("src").node.router.NamespaceId = .of(16);
    var nb: [16]u8 = undefined;
    const action = blk: {
        var i: usize = 0;
        while (i < 256) : (i += 1) {
            const name = try std.fmt.bufPrint(&nb, "rd-act-{d}", .{i});
            if (shardOfName(shards, first, name) != 0) break :blk name;
        }
        return error.TooFewShards;
    };
    try ctx.exec(&.{ "action", "register", action, "-n", ns });
    try ctx.exec(&.{ "worker", "register", "rd-w", action, "-n", ns });
    var runs: [3][64]u8 = undefined;
    var lens: [3]usize = undefined;
    for (0..3) |k| {
        const out = try ctx.execCapture(&.{ "action", "invoke", action, "{}", "-n", ns });
        const r = extractRunId(out) orelse return error.TestFailed;
        @memcpy(runs[k][0..r.len], r);
        lens[k] = r.len;
        // The run is on the shard its id's slot names, the action's, and not
        // 0: a wrong guess at the namespace's id fails here.
        const slot = @import("src").node.run_id.extractSlot(r) orelse return error.TestFailed;
        const at = @import("src").node.layout.Layout.forTest(shards).router(0).slotToShard(slot);
        try testing.expect(at != 0);
        try testing.expectEqual(shardOfName(shards, first, action), at);
    }
    // Two complete; the third is taken and stays live.
    for (0..3) |k| {
        var got = try ctx.cli.run(&.{ "worker", "await", action, "--worker-id", "rd-w", "--block", "5000", "-n", ns });
        defer got.deinit();
        const task = taskIdOf(got.stdout) orelse return error.TestFailed;
        if (k < 2) try ctx.exec(&.{ "worker", "complete", task, "--worker-id", "rd-w", "-n", ns });
    }
    // Neither bound, or both: a usage error, nothing sent.
    var neither = try ctx.cli.run(&.{ "action", "runs-delete", action, "-n", ns });
    defer neither.deinit();
    try stdx.testing.assertFailed(neither);
    try stdx.testing.assertContains(neither, "give exactly one of --older-than");
    // Ended before far in the future: the two that ended go.
    var deleted = try ctx.cli.run(&.{ "action", "runs-delete", action, "--ended-before", "9999999999999", "-n", ns });
    defer deleted.deinit();
    try stdx.testing.assertContains(deleted, "Deleted 2 ended run(s) of ");
    var gone: usize = 0;
    for (&runs, lens) |*rb, len| {
        var s = try ctx.cli.run(&.{ "action", "status", rb[0..len], "-n", ns });
        defer s.deinit();
        if (s.stdoutContains("Run not found") or s.stderrContains("Run not found")) gone += 1 else try stdx.testing.assertContains(s, "status: running");
    }
    try testing.expectEqual(@as(usize, 2), gone);
    // Again: nothing left before the bound.
    var again = try ctx.cli.run(&.{ "action", "runs-delete", action, "--ended-before", "9999999999999", "-n", ns });
    defer again.deinit();
    try stdx.testing.assertContains(again, "Deleted 0 ended run(s) of ");
    // Its counts moved with them.
    var info = try ctx.cli.run(&.{ "action", "info", action, "-n", ns });
    defer info.deinit();
    try stdx.testing.assertContains(info, "completed: 0");
}
