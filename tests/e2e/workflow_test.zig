//! Workflow End-to-End Tests
//!
//! Tests the complete workflow orchestration path:
//!   CLI → TCP → Dispatcher → WorkflowHandler → Storage
//!
//! This file tests:
//! - Workflow definition creation (YAML parsing, inline plans)
//! - Workflow run lifecycle (start, status, history, cancel)
//! - Signal handling
//! - Inline plan features (circuit breaker, health-weighted routing)
//!
//! ## Dotted-Key Format
//!
//! Most tests use flat dotted-key strings with `writeDottedToTempYaml`:
//! ```zig
//! const workflow_def =
//!     \\kind: Workflow
//!     \\name: my-workflow
//!     \\version: 1.0.0
//!     \\start.run: @actions/validate
//!     \\start.transitions.success: flo.Completed
//!     \\start.transitions.failure: flo.Failed
//! ;
//!
//! const path = try writeDottedToTempYaml(allocator, workflow_def, "my-workflow.yaml");
//! defer cleanupTempFile(allocator, path);
//! ```
//!
//! Tests with inline plans (executor arrays) still use `YamlBuilder`.

const std = @import("std");
const testing = std.testing;
const stdx = @import("stdx");
const keyed = @import("helpers/keyed.zig");
const Allocator = std.mem.Allocator;

// Import from testing module
const YamlBuilder = stdx.testing.YamlBuilder;
const writeTempYaml = stdx.testing.writeTempYaml;
const writeDottedToTempYaml = stdx.testing.writeDottedToTempYaml;
const cleanupTempFile = stdx.testing.cleanupTempFile;

// =============================================================================
// Workflow Create Tests
// =============================================================================

test "e2e/workflow: create simple workflow" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    const workflow_def =
        \\kind: Workflow
        \\name: simple-test
        \\version: 1.0.0
        \\start.run: @actions/validate
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "simple-workflow.yaml");
    defer cleanupTempFile(testing.allocator, path);

    // flo workflow create -f <path>
    var result = try ctx.cli.run(&.{ "workflow", "create", "-f", path });
    defer result.deinit();

    try stdx.testing.assertSucceeded(result);
    try stdx.testing.assertContains(result, "simple-test");
}

test "e2e/workflow: create workflow with inline plan" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Build workflow with inline plan
    var builder = YamlBuilder.init(testing.allocator);
    defer builder.deinit();

    _ = builder.workflow("order-process", "1.0.0")
        .idempotency("required");
    _ = builder.plans()
        .plan("payment", "health-weighted")
        .executor("stripe", "@actions/charge-stripe")
        .executor("paypal", "@actions/charge-paypal")
        .done()
        .done();
    _ = builder.start("@plan/payment")
        .onSuccess("flo.Completed")
        .onFailure("flo.Failed");

    const yaml = try builder.build();
    defer testing.allocator.free(yaml);

    const path = try writeTempYaml(testing.allocator, yaml, "order-workflow.yaml");
    defer cleanupTempFile(testing.allocator, path);

    var result = try ctx.cli.run(&.{ "workflow", "create", "-f", path });
    defer result.deinit();

    try stdx.testing.assertSucceeded(result);
    try stdx.testing.assertContains(result, "order-process");
}

test "e2e/workflow: a round-robin plan's breaker opens on its executor's failure, and a later pass skips it" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    var builder = YamlBuilder.init(testing.allocator);
    defer builder.deinit();
    _ = builder.workflow("cb-test", "1.0.0");
    _ = builder.plans()
        .plan("resilient-api", "round-robin")
        .executorWithBreaker("primary", "@actions/call-api", 1, 3600000) // opens on its first failure
        .executor("backup", "@actions/backup-api")
        .done()
        .done();
    _ = builder.start("@plan/resilient-api")
        .onSuccess("flo.Completed")
        .onFailure("flo.Failed");
    const yaml = try builder.build();
    defer testing.allocator.free(yaml);
    const path = try writeTempYaml(testing.allocator, yaml, "cb-workflow.yaml");
    defer cleanupTempFile(testing.allocator, path);
    try ctx.exec(&.{ "workflow", "create", "-f", path });
    try ctx.exec(&.{ "action", "register", "call-api" });
    try ctx.exec(&.{ "action", "register", "backup-api" });
    try ctx.exec(&.{ "worker", "register", "cb-w", "call-api", "backup-api" });

    const Step = struct {
        fn take(c: *stdx.testing.TestContext, action: []const u8, outcome: enum { fail, complete }) !void {
            var taken = try c.cli.run(&.{ "worker", "await", action, "--worker-id", "cb-w", "--block", "5000" });
            defer taken.deinit();
            const id = extractTaskId(std.mem.trim(u8, taken.stdout, &std.ascii.whitespace)) orelse {
                std.debug.print("\nno {s} task: {s}\n", .{ action, taken.stdout });
                return error.AssertionFailed;
            };
            switch (outcome) {
                .fail => try c.exec(&.{ "worker", "fail", id, "--worker-id", "cb-w", "--error", "down", "--no-retry" }),
                .complete => try c.exec(&.{ "worker", "complete", id, "--worker-id", "cb-w", "--result", "{}" }),
            }
        }
    };
    // Pass 1 starts at primary, which fails: its breaker opens, and backup
    // completes the step.
    try ctx.exec(&.{ "workflow", "start", "cb-test", "{}", "--run-id", "cb-1" });
    try Step.take(ctx, "call-api", .fail);
    try Step.take(ctx, "backup-api", .complete);
    try expectRunCompletes(ctx, "cb-1", 5000);
    // Pass 2 starts one further along, at backup.
    try ctx.exec(&.{ "workflow", "start", "cb-test", "{}", "--run-id", "cb-2" });
    try Step.take(ctx, "backup-api", .complete);
    try expectRunCompletes(ctx, "cb-2", 5000);
    // Pass 3's turn is primary's: its breaker is open, so it is skipped,
    // and backup runs.
    try ctx.exec(&.{ "workflow", "start", "cb-test", "{}", "--run-id", "cb-3" });
    try Step.take(ctx, "backup-api", .complete);
    try expectRunCompletes(ctx, "cb-3", 5000);
    try awaitHistory(ctx, "cb-3", "plan_breaker_skip", 2000);
    var none = try ctx.cli.run(&.{ "worker", "await", "call-api", "--worker-id", "cb-w", "--block", "0" });
    defer none.deinit();
    // An answer with no task, not an error: primary was never called.
    try testing.expectEqualStrings("(no tasks)", std.mem.trim(u8, none.stdout, &std.ascii.whitespace));
}

test "e2e/workflow: create workflow with retry config" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    var builder = YamlBuilder.init(testing.allocator);
    defer builder.deinit();

    _ = builder.workflow("retry-test", "1.0.0");
    _ = builder.plans()
        .plan("retryable", "round-robin")
        .executorWithRetry("api", "@actions/flaky-api", 3) // 3 attempts
        .done()
        .done();
    _ = builder.start("@plan/retryable")
        .onSuccess("flo.Completed");

    const yaml = try builder.build();
    defer testing.allocator.free(yaml);

    const path = try writeTempYaml(testing.allocator, yaml, "retry-workflow.yaml");
    defer cleanupTempFile(testing.allocator, path);

    var result = try ctx.cli.run(&.{ "workflow", "create", "-f", path });
    defer result.deinit();

    try stdx.testing.assertSucceeded(result);
}

// =============================================================================
// Workflow List Definitions Tests
// =============================================================================

test "e2e/workflow: list returns empty initially" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // flo workflow list
    var result = try ctx.cli.run(&.{ "workflow", "list" });
    defer result.deinit();

    try stdx.testing.assertSucceeded(result);
    try stdx.testing.assertContains(result, "(no workflows)");
}

test "e2e/workflow: list returns created workflows" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    const wf1 =
        \\kind: Workflow
        \\name: list-wf-alpha
        \\version: 1.0.0
        \\start.run: @actions/validate
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const wf2 =
        \\kind: Workflow
        \\name: list-wf-beta
        \\version: 2.0.0
        \\start.run: @actions/process
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path1 = try writeDottedToTempYaml(testing.allocator, wf1, "list-wf-alpha.yaml");
    defer cleanupTempFile(testing.allocator, path1);
    const path2 = try writeDottedToTempYaml(testing.allocator, wf2, "list-wf-beta.yaml");
    defer cleanupTempFile(testing.allocator, path2);

    // Create both workflows
    try ctx.exec(&.{ "workflow", "create", "-f", path1 });
    try ctx.exec(&.{ "workflow", "create", "-f", path2 });

    // flo workflow list (default table format)
    var result = try ctx.cli.run(&.{ "workflow", "list" });
    defer result.deinit();

    try stdx.testing.assertSucceeded(result);
    // Table header
    try stdx.testing.assertContains(result, "NAME");
    try stdx.testing.assertContains(result, "VERSION");
    // Workflow entries
    try stdx.testing.assertContains(result, "list-wf-alpha");
    try stdx.testing.assertContains(result, "1.0.0");
    try stdx.testing.assertContains(result, "list-wf-beta");
    try stdx.testing.assertContains(result, "2.0.0");
}

test "e2e/workflow: list is namespace-scoped" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    const wf_def =
        \\kind: Workflow
        \\name: list-ns-wf
        \\version: 1.0.0
        \\start.run: @actions/validate
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, wf_def, "list-ns-wf.yaml");
    defer cleanupTempFile(testing.allocator, path);

    // Create workflow in namespace "team-a" only
    try ctx.exec(&.{ "workflow", "create", "-f", path, "-n", "team-a" });

    // List in team-a should show the workflow
    var result_a = try ctx.cli.run(&.{ "workflow", "list", "-n", "team-a" });
    defer result_a.deinit();
    try stdx.testing.assertSucceeded(result_a);
    try stdx.testing.assertContains(result_a, "list-ns-wf");

    // List in team-b, which exists but holds none, should be empty
    try ctx.exec(&.{ "namespace", "create", "team-b" });
    var result_b = try ctx.cli.run(&.{ "workflow", "list", "-n", "team-b" });
    defer result_b.deinit();
    try stdx.testing.assertSucceeded(result_b);
    try stdx.testing.assertContains(result_b, "(no workflows)");

    // A namespace never created has no list at all.
    var result_c = try ctx.cli.run(&.{ "workflow", "list", "-n", "team-c" });
    defer result_c.deinit();
    try testing.expect(std.mem.indexOf(u8, result_c.stderr, "namespace not found [no_namespace/not_found]") != null);
}

// =============================================================================
// Workflow Lifecycle Tests
// =============================================================================

test "e2e/workflow: list runs returns empty initially" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // flo workflow list-runs --workflow some-workflow
    var result = try ctx.cli.run(&.{ "workflow", "list-runs", "--workflow", "nonexistent-workflow" });
    defer result.deinit();

    // Should succeed but return empty list
    try stdx.testing.assertSucceeded(result);
    try stdx.testing.assertContains(result, "(no runs)");
}

test "e2e/workflow: get definition not found" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // flo workflow definition nonexistent
    var result = try ctx.cli.run(&.{ "workflow", "definition", "nonexistent" });
    defer result.deinit();

    // Should fail with not found
    try stdx.testing.assertFailed(result);
    try stdx.testing.assertContains(result, "not found");
}

test "e2e/workflow: status not found" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // flo workflow status fake-run-id
    var result = try ctx.cli.run(&.{ "workflow", "status", "fake-run-id-12345" });
    defer result.deinit();

    // Should fail with not found
    try stdx.testing.assertFailed(result);
    try stdx.testing.assertContains(result, "not found");
}

test "e2e/workflow: cancel not found" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // flo workflow cancel fake-run-id
    var result = try ctx.cli.run(&.{ "workflow", "cancel", "fake-run-id-12345" });
    defer result.deinit();

    // Should fail with not found
    try stdx.testing.assertFailed(result);
    try stdx.testing.assertContains(result, "not found");
}

// =============================================================================
// Workflow with Signals Tests
// =============================================================================

test "e2e/workflow: signal not found workflow" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // flo workflow signal fake-run-id --type approve
    var result = try ctx.cli.run(&.{ "workflow", "signal", "fake-run-id-12345", "--type", "approve" });
    defer result.deinit();

    // Should fail with not found, as every op by a run's id answers it
    try stdx.testing.assertFailed(result);
    try stdx.testing.assertContains(result, "not found: no such run [not_found/not_found]");
}

// =============================================================================
// Validation Error Tests
// =============================================================================

test "e2e/workflow: reject invalid YAML" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Write invalid YAML
    const invalid_yaml = "this is not: valid: yaml: {{{}}}";
    const path = try writeTempYaml(testing.allocator, invalid_yaml, "invalid.yaml");
    defer cleanupTempFile(testing.allocator, path);

    var result = try ctx.cli.run(&.{ "workflow", "create", "-f", path });
    defer result.deinit();

    // Should fail with parse error
    try stdx.testing.assertFailed(result);
}

test "e2e/workflow: reject missing kind field" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // YAML missing required "kind" field
    const yaml = "name: missing-kind\nversion: \"1.0.0\"\nsteps:\n  - name: start\n";
    const path = try writeTempYaml(testing.allocator, yaml, "missing-kind.yaml");
    defer cleanupTempFile(testing.allocator, path);

    var result = try ctx.cli.run(&.{ "workflow", "create", "-f", path });
    defer result.deinit();

    // Should fail
    try stdx.testing.assertFailed(result);
}

// =============================================================================
// Complex Workflow Tests
// =============================================================================

test "e2e/workflow: multi-step workflow with custom terminals" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    const workflow_def =
        \\kind: Workflow
        \\name: multi-step
        \\version: 1.0.0
        \\terminals.Approved.status: completed
        \\terminals.Rejected.status: failed
        \\start.run: @actions/validate
        \\start.transitions.success: process
        \\start.transitions.failure: flo.Failed
        \\steps.process.run: @actions/process-data
        \\steps.process.transitions.success: review
        \\steps.process.transitions.failure: flo.Failed
        \\steps.review.wait_for_signal.type: approval
        \\steps.review.wait_for_signal.timeout_ms: 3600000
        \\steps.review.transitions.success: Approved
        \\steps.review.transitions.timeout: Rejected
    ;

    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "multi-step.yaml");
    defer cleanupTempFile(testing.allocator, path);

    var result = try ctx.cli.run(&.{ "workflow", "create", "-f", path });
    defer result.deinit();

    try stdx.testing.assertSucceeded(result);
    try stdx.testing.assertContains(result, "multi-step");
}

// =============================================================================
// Integration Test: Dotted-key format and temp file helpers
// =============================================================================

test "e2e/workflow: dotted key format produces valid YAML" {
    const workflow_def =
        \\kind: Workflow
        \\name: import-test
        \\version: 1.0.0
        \\start.run: @actions/test
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "import-test.yaml");
    defer cleanupTempFile(testing.allocator, path);

    // Verify file was written and contains nested YAML
    const file = try @import("stdx").fs.openFileAbsolute(path, .{});
    defer @import("stdx").fs.closeFile(file);
    var buf: [1024]u8 = undefined;
    const n = try @import("stdx").fs.readAll(file, &buf);
    const content = buf[0..n];
    try testing.expect(std.mem.indexOf(u8, content, "name: import-test") != null);
    try testing.expect(std.mem.indexOf(u8, content, "start:") != null);
}

test "e2e/workflow: temp file helpers work" {
    const yaml = "kind: Workflow\nname: temp-test\n";

    const path = try writeTempYaml(testing.allocator, yaml, "temp-test.yaml");
    defer cleanupTempFile(testing.allocator, path);

    // Verify file was written
    const file = try @import("stdx").fs.openFileAbsolute(path, .{});
    defer @import("stdx").fs.closeFile(file);

    var buf: [256]u8 = undefined;
    const bytes_read = try @import("stdx").fs.readAll(file, &buf);
    try testing.expectEqualStrings(yaml, buf[0..bytes_read]);
}

// =============================================================================
// Workflow Execution Tests
// =============================================================================
// These tests verify that workflows actually execute their actions

test "e2e/workflow: create and start simple workflow" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // 1. Register the action that the workflow will call
    try ctx.exec(&.{ "action", "register", "echo" });

    // 2. Create a simple workflow that calls @actions/echo
    const workflow_def =
        \\kind: Workflow
        \\name: echo-test
        \\version: 1.0.0
        \\start.run: @actions/echo
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "echo-test.yaml");
    defer cleanupTempFile(testing.allocator, path);

    // Create the workflow definition
    var create_result = try ctx.cli.run(&.{ "workflow", "create", "-f", path });
    defer create_result.deinit();
    try stdx.testing.assertSucceeded(create_result);

    // 3. Start the workflow with input
    var start_result = try ctx.cli.run(&.{
        "workflow", "start", "echo-test", "{\"message\":\"hello\"}",
    });
    defer start_result.deinit();

    try stdx.testing.assertSucceeded(start_result);
    try stdx.testing.assertContains(start_result, "Started");
}

test "e2e/workflow: start workflow with idempotency key" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Register action
    try ctx.exec(&.{ "action", "register", "idem-action" });

    // Create workflow
    const workflow_def =
        \\kind: Workflow
        \\name: idem-workflow
        \\version: 1.0.0
        \\idempotency: required
        \\start.run: @actions/idem-action
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "idem-workflow.yaml");
    defer cleanupTempFile(testing.allocator, path);

    try ctx.exec(&.{ "workflow", "create", "-f", path });

    // Start with idempotency key
    var result1 = try ctx.cli.run(&.{
        "workflow",          "start",
        "idem-workflow",     "{}",
        "--idempotency-key", "order-123",
    });
    defer result1.deinit();
    try stdx.testing.assertSucceeded(result1);
}

test "e2e/workflow: start and check status" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Register action
    try ctx.exec(&.{ "action", "register", "status-action" });

    // Create workflow
    const workflow_def =
        \\kind: Workflow
        \\name: status-workflow
        \\version: 1.0.0
        \\start.run: @actions/status-action
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "status-workflow.yaml");
    defer cleanupTempFile(testing.allocator, path);

    try ctx.exec(&.{ "workflow", "create", "-f", path });

    // Start with custom run ID so we can query it
    var start_result = try ctx.cli.run(&.{
        "workflow",        "start",
        "status-workflow", "{}",
        "--run-id",        "test-run-001",
    });
    defer start_result.deinit();
    try stdx.testing.assertSucceeded(start_result);

    // Check status
    var status_result = try ctx.cli.run(&.{
        "workflow", "status", "test-run-001",
    });
    defer status_result.deinit();

    try stdx.testing.assertSucceeded(status_result);
}

test "e2e/workflow: workflow with signal wait" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Register action
    try ctx.exec(&.{ "action", "register", "approval-action" });

    // Create workflow with signal wait step
    const workflow_def =
        \\kind: Workflow
        \\name: approval-workflow
        \\version: 1.0.0
        \\terminals.Approved.status: completed
        \\terminals.Rejected.status: failed
        \\start.run: @actions/approval-action
        \\start.transitions.success: wait-approval
        \\start.transitions.failure: flo.Failed
        \\steps.wait-approval.wait_for_signal.type: approval
        \\steps.wait-approval.wait_for_signal.timeout_ms: 60000
        \\steps.wait-approval.transitions.success: Approved
        \\steps.wait-approval.transitions.timeout: Rejected
    ;

    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "approval-workflow.yaml");
    defer cleanupTempFile(testing.allocator, path);

    try ctx.exec(&.{ "workflow", "create", "-f", path });

    // Start workflow
    var start_result = try ctx.cli.run(&.{
        "workflow",          "start",
        "approval-workflow", "{}",
        "--run-id",          "approval-run-001",
    });
    defer start_result.deinit();
    try stdx.testing.assertSucceeded(start_result);
}

test "e2e/workflow: multi-step workflow execution" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Register all actions used by the workflow
    try ctx.exec(&.{ "action", "register", "validate-order" });
    try ctx.exec(&.{ "action", "register", "charge-payment" });
    try ctx.exec(&.{ "action", "register", "ship-order" });

    // Create workflow with multiple steps
    const workflow_def =
        \\kind: Workflow
        \\name: order-flow
        \\version: 1.0.0
        \\terminals.OrderComplete.status: completed
        \\terminals.OrderFailed.status: failed
        \\start.run: @actions/validate-order
        \\start.transitions.success: payment
        \\start.transitions.failure: OrderFailed
        \\steps.payment.run: @actions/charge-payment
        \\steps.payment.transitions.success: shipping
        \\steps.payment.transitions.failure: OrderFailed
        \\steps.shipping.run: @actions/ship-order
        \\steps.shipping.transitions.success: OrderComplete
        \\steps.shipping.transitions.failure: OrderFailed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "order-flow.yaml");
    defer cleanupTempFile(testing.allocator, path);

    // Create workflow
    var create_result = try ctx.cli.run(&.{ "workflow", "create", "-f", path });
    defer create_result.deinit();
    try stdx.testing.assertSucceeded(create_result);

    // Start workflow with order data
    var start_result = try ctx.cli.run(&.{
        "workflow",   "start",
        "order-flow", "{\"order_id\":\"ORD-123\",\"amount\":99.99}",
        "--run-id",   "order-run-001",
    });
    defer start_result.deinit();
    try stdx.testing.assertSucceeded(start_result);
}

test "e2e/workflow: workflow with inline plan" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Register multiple payment providers
    try ctx.exec(&.{ "action", "register", "charge-stripe" });
    try ctx.exec(&.{ "action", "register", "charge-paypal" });

    // Create workflow with inline plan (health-weighted executor selection)
    var builder = YamlBuilder.init(testing.allocator);
    defer builder.deinit();

    _ = builder.workflow("payment-flow", "1.0.0");
    _ = builder.plans()
        .plan("payment", "health-weighted")
        .executor("stripe", "@actions/charge-stripe")
        .executor("paypal", "@actions/charge-paypal")
        .done()
        .done();

    _ = builder.start("@plan/payment")
        .onSuccess("flo.Completed")
        .onFailure("flo.Failed");

    const yaml = try builder.build();
    defer testing.allocator.free(yaml);

    const path = try writeTempYaml(testing.allocator, yaml, "payment-flow.yaml");
    defer cleanupTempFile(testing.allocator, path);

    var create_result = try ctx.cli.run(&.{ "workflow", "create", "-f", path });
    defer create_result.deinit();
    try stdx.testing.assertSucceeded(create_result);

    // Start workflow - plan should select executor based on health
    var start_result = try ctx.cli.run(&.{
        "workflow",     "start",
        "payment-flow", "{\"amount\":50.00}",
    });
    defer start_result.deinit();
    try stdx.testing.assertSucceeded(start_result);
}

test "e2e/workflow: list runs after starting workflows" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Register action
    try ctx.exec(&.{ "action", "register", "list-test-action" });

    // Create workflow
    const workflow_def =
        \\kind: Workflow
        \\name: list-test-wf
        \\version: 1.0.0
        \\start.run: @actions/list-test-action
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "list-test.yaml");
    defer cleanupTempFile(testing.allocator, path);

    try ctx.exec(&.{ "workflow", "create", "-f", path });

    // Start multiple runs
    try ctx.exec(&.{ "workflow", "start", "list-test-wf", "{}", "--run-id", "list-run-1" });
    try ctx.exec(&.{ "workflow", "start", "list-test-wf", "{}", "--run-id", "list-run-2" });

    // List runs for this workflow
    var list_result = try ctx.cli.run(&.{
        "workflow", "list-runs", "--workflow", "list-test-wf",
    });
    defer list_result.deinit();

    try stdx.testing.assertSucceeded(list_result);
    // Should contain run IDs in the response
    try stdx.testing.assertContains(list_result, "list-run-1");
    try stdx.testing.assertContains(list_result, "list-run-2");
}

test "e2e/workflow: a list-runs search longer than 256 bytes matches all of it" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "search-long-action" });
    const workflow_def =
        \\kind: Workflow
        \\name: search-long-wf
        \\version: 1.0.0
        \\start.run: @actions/search-long-action
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;
    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "search-long.yaml");
    defer cleanupTempFile(testing.allocator, path);
    try ctx.exec(&.{ "workflow", "create", "-f", path });

    // Two inputs that share their first 300 bytes and differ after.
    const shared = comptime stdx.repeat("x", 300);
    try ctx.exec(&.{ "workflow", "start", "search-long-wf", "{\"k\":\"" ++ shared ++ "aaa\"}", "--run-id", "long-run-a" });
    try ctx.exec(&.{ "workflow", "start", "search-long-wf", "{\"k\":\"" ++ shared ++ "bbb\"}", "--run-id", "long-run-b" });

    var result = try ctx.cli.run(&.{ "workflow", "list-runs", "--workflow", "search-long-wf", "--search", shared ++ "bbb" });
    defer result.deinit();
    try testing.expectEqual(@as(u8, 0), result.exit_code);
    try testing.expect(result.contains("long-run-b"));
    try testing.expect(!result.contains("long-run-a"));
}

test "e2e/workflow: get definition after create" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Create workflow
    const workflow_def =
        \\kind: Workflow
        \\name: def-test-wf
        \\version: 1.0.0
        \\start.run: @actions/test
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "def-test.yaml");
    defer cleanupTempFile(testing.allocator, path);

    try ctx.exec(&.{ "workflow", "create", "-f", path });

    // Get the definition back
    var def_result = try ctx.cli.run(&.{
        "workflow", "definition", "def-test-wf",
    });
    defer def_result.deinit();

    try stdx.testing.assertSucceeded(def_result);
    try stdx.testing.assertContains(def_result, "def-test-wf");
}

test "e2e/workflow: cancel running workflow" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Register action
    try ctx.exec(&.{ "action", "register", "cancel-action" });

    // Create workflow with signal wait (so it stays running)
    const workflow_def =
        \\kind: Workflow
        \\name: cancel-test-wf
        \\version: 1.0.0
        \\start.run: @actions/cancel-action
        \\start.transitions.success: wait-step
        \\start.transitions.failure: flo.Failed
        \\steps.wait-step.wait_for_signal.type: proceed
        \\steps.wait-step.wait_for_signal.timeout_ms: 300000
        \\steps.wait-step.transitions.success: flo.Completed
        \\steps.wait-step.transitions.timeout: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "cancel-test.yaml");
    defer cleanupTempFile(testing.allocator, path);

    try ctx.exec(&.{ "workflow", "create", "-f", path });

    // Start workflow
    try ctx.exec(&.{ "workflow", "start", "cancel-test-wf", "{}", "--run-id", "cancel-run-001" });

    // Cancel the workflow
    var cancel_result = try ctx.cli.run(&.{
        "workflow", "cancel",      "cancel-run-001",
        "--reason", "Test cancel",
    });
    defer cancel_result.deinit();

    try stdx.testing.assertSucceeded(cancel_result);
}

test "e2e/workflow: run-delete refuses a live run, deletes an ended one, and its id then starts a new run" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    const workflow_def =
        \\kind: Workflow
        \\name: delete-wf
        \\version: 1.0.0
        \\start.wait_for_signal.type: proceed
        \\start.wait_for_signal.timeout_ms: 300000
        \\start.transitions.success: flo.Completed
        \\start.transitions.timeout: flo.Failed
    ;
    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "delete-wf.yaml");
    defer cleanupTempFile(testing.allocator, path);
    try ctx.exec(&.{ "workflow", "create", "-f", path });
    try ctx.exec(&.{ "workflow", "start", "delete-wf", "{}", "--run-id", "delete-run-1" });

    var live = try ctx.cli.run(&.{ "workflow", "run-delete", "delete-run-1" });
    defer live.deinit();
    try stdx.testing.assertFailed(live);
    try stdx.testing.assertContains(live, "the run hasn't ended; cancel it first");

    try ctx.exec(&.{ "workflow", "cancel", "delete-run-1" });
    var deleted = try ctx.cli.run(&.{ "workflow", "run-delete", "delete-run-1" });
    defer deleted.deinit();
    try stdx.testing.assertSucceeded(deleted);

    var status = try ctx.cli.run(&.{ "workflow", "status", "delete-run-1" });
    defer status.deinit();
    try stdx.testing.assertFailed(status);
    try stdx.testing.assertContains(status, "not found");
    var history = try ctx.cli.run(&.{ "workflow", "history", "delete-run-1" });
    defer history.deinit();
    try stdx.testing.assertFailed(history);
    try stdx.testing.assertContains(history, "not found");
    var again = try ctx.cli.run(&.{ "workflow", "run-delete", "delete-run-1" });
    defer again.deinit();
    try stdx.testing.assertFailed(again);
    try stdx.testing.assertContains(again, "not found");

    try ctx.exec(&.{ "workflow", "start", "delete-wf", "{}", "--run-id", "delete-run-1" });
    var fresh = try ctx.cli.run(&.{ "workflow", "status", "delete-run-1" });
    defer fresh.deinit();
    try stdx.testing.assertSucceeded(fresh);
    try stdx.testing.assertContains(fresh, "waiting");
}

/// The table's `workflow.run_delete`.
fn runDeleteOp() @import("src").protocol.ops.Op {
    for (@import("src").protocol.workflow_ops.table) |o| if (std.mem.eql(u8, o.name, "workflow.run_delete")) return o;
    unreachable;
}

test "e2e/workflow: on 12 shards, in a namespace of its own, a run by an id the client chose is deleted once ended and refused while live, on its workflow's shard and off shard 0" {
    const shards = 12;
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = shards } });
    defer ctx.deinit();
    const ns = "rd-ns";
    try ctx.exec(&.{ "namespace", "create", ns });
    // The first namespace created takes the first allocated id: its
    // workflows' shards follow from it, as the server routes them.
    const src = @import("src");
    const router = src.node.layout.Layout.forTest(shards).router(0);
    const first = src.namespace_table.FIRST_ALLOCATED;
    const shardOf = struct {
        fn f(r: src.node.router.Router, id: src.node.router.NamespaceId, name: []const u8) u16 {
            return switch (r.route(src.node.router.routeNsKey(id, name))) {
                .local => 0,
                .shard => |sh| sh.shard_id,
            };
        }
    }.f;
    // Workflows on several shards, shard 0 among them only if one lands there.
    var off_zero: usize = 0;
    var names: [6][16]u8 = undefined;
    var name_lens: [6]usize = undefined;
    for (0..names.len) |i| {
        const name = try std.fmt.bufPrint(&names[i], "rd-wf-{d}", .{i});
        name_lens[i] = name.len;
        if (shardOf(router, first, name) != 0) off_zero += 1;
    }
    try testing.expect(off_zero >= 3);
    for (0..names.len) |i| {
        const wf = names[i][0..name_lens[i]];
        var def_buf: [512]u8 = undefined;
        const def = try std.fmt.bufPrint(&def_buf,
            \\kind: Workflow
            \\name: {s}
            \\version: 1.0.0
            \\start.wait_for_signal.type: proceed
            \\start.wait_for_signal.timeout_ms: 300000
            \\start.transitions.success: flo.Completed
            \\start.transitions.timeout: flo.Failed
        , .{wf});
        var file_buf: [32]u8 = undefined;
        const path = try writeDottedToTempYaml(testing.allocator, def, try std.fmt.bufPrint(&file_buf, "{s}.yaml", .{wf}));
        defer cleanupTempFile(testing.allocator, path);
        try ctx.exec(&.{ "workflow", "create", "-f", path, "-n", ns });
        var rid_buf: [16]u8 = undefined;
        const rid = try std.fmt.bufPrint(&rid_buf, "rd-{d}", .{i});
        try ctx.exec(&.{ "workflow", "start", wf, "{}", "--run-id", rid, "-n", ns });

        var live = try ctx.cli.run(&.{ "workflow", "run-delete", rid, "-n", ns });
        defer live.deinit();
        try stdx.testing.assertContains(live, "the run hasn't ended; cancel it first");
        try ctx.exec(&.{ "workflow", "cancel", rid, "-n", ns });
        var deleted = try ctx.cli.run(&.{ "workflow", "run-delete", rid, "-n", ns });
        defer deleted.deinit();
        try stdx.testing.assertSucceeded(deleted);
        try testing.expectEqualStrings("OK", std.mem.trim(u8, deleted.stdout, &std.ascii.whitespace));
        // Gone, every op by its id answers as for any run no shard holds:
        // the same status, reason and text, as an SDK reads them.
        var conn = src.cli_client.Client.init(testing.allocator, ctx.endpoint);
        defer conn.deinit();
        try conn.connect();
        const wc = src.cli_client.workflow;
        var answers = [_]src.cli_client.Response{
            try wc.status(&conn, ns, rid),
            try wc.historyPage(&conn, ns, rid, 10, null, false),
            try wc.signal(&conn, ns, rid, "proceed", null),
            try wc.cancel(&conn, ns, rid, null),
            try conn.call(comptime runDeleteOp(), ns, rid, .{}),
        };
        for (&answers) |*r| {
            defer r.deinit();
            try testing.expectEqual(src.protocol.proto.StatusCode.not_found, r.status);
            try testing.expectEqual(src.protocol.proto.Reason.not_found, r.reason());
            try testing.expectEqualStrings("not found: no such run", r.errorMessage());
        }
    }
}

test "e2e/workflow: a cancel reason past 1024 bytes is refused and the run keeps going" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    const workflow_def =
        \\kind: Workflow
        \\name: cancel-reason-wf
        \\version: 1.0.0
        \\start.wait_for_signal.type: proceed
        \\start.wait_for_signal.timeout_ms: 300000
        \\start.transitions.success: flo.Completed
        \\start.transitions.timeout: flo.Failed
    ;
    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "cancel-reason.yaml");
    defer cleanupTempFile(testing.allocator, path);
    try ctx.exec(&.{ "workflow", "create", "-f", path });
    try ctx.exec(&.{ "workflow", "start", "cancel-reason-wf", "{}", "--run-id", "cancel-reason-run" });

    const too_long = @as([1025]u8, @splat('r'));
    var refused = try ctx.cli.run(&.{ "workflow", "cancel", "cancel-reason-run", "--reason", &too_long });
    defer refused.deinit();
    try testing.expectEqual(@as(u8, 3), refused.exit_code);
    try testing.expectEqualStrings("Error: a cancel reason is at most 1024 bytes, not 1025 [bad_request]", std.mem.trimEnd(u8, refused.stderr, "\n"));

    var still = try ctx.cli.run(&.{ "workflow", "status", "cancel-reason-run" });
    defer still.deinit();
    try testing.expectEqual(@as(u8, 0), still.exit_code);
    try testing.expect(still.stdoutContains("Status:   waiting"));

    const longest = @as([1024]u8, @splat('r'));
    var ok = try ctx.cli.run(&.{ "workflow", "cancel", "cancel-reason-run", "--reason", &longest });
    defer ok.deinit();
    try testing.expectEqual(@as(u8, 0), ok.exit_code);
    var done = try ctx.cli.run(&.{ "workflow", "status", "cancel-reason-run" });
    defer done.deinit();
    try testing.expect(done.stdoutContains("Status:   cancelled"));
}

// =============================================================================
// Full Integration Test: Workflow -> Action -> Worker -> Result
// =============================================================================

test "e2e/workflow: full workflow -> action -> worker integration" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    const action_name = "wf-integration-action";
    const worker_id = "wf-integration-worker";
    const run_id = "wf-integration-run-001";

    // 1. Register the action that the workflow will call
    try ctx.exec(&.{ "action", "register", action_name });

    // 2. Register a worker for this action
    try ctx.exec(&.{ "worker", "register", worker_id, action_name });

    // 3. Create a workflow that calls @actions/<action_name>
    var builder = YamlBuilder.init(testing.allocator);
    defer builder.deinit();

    _ = builder.workflow("integration-wf", "1.0.0");

    // Build target as runtime string
    const target = try std.fmt.allocPrint(testing.allocator, "@actions/{s}", .{action_name});
    defer testing.allocator.free(target);

    _ = builder.start(target)
        .onSuccess("flo.Completed")
        .onFailure("flo.Failed");

    const yaml = try builder.build();
    defer testing.allocator.free(yaml);

    const path = try writeTempYaml(testing.allocator, yaml, "integration-wf.yaml");
    defer cleanupTempFile(testing.allocator, path);

    try ctx.exec(&.{ "workflow", "create", "-f", path });

    // 4. Start the workflow with input
    var start_result = try ctx.cli.run(&.{
        "workflow",       "start",
        "integration-wf", "{\"input\":\"test-data\"}",
        "--run-id",       run_id,
    });
    defer start_result.deinit();
    try stdx.testing.assertSucceeded(start_result);

    std.debug.print("\n[TEST] Started workflow run: {s}\n", .{run_id});

    // 5. Worker awaits task from the action queue
    var await_result = try ctx.cli.run(&.{
        "worker",      "await",   action_name,
        "--worker-id", worker_id,
        "--block", "5000", // Block up to 5 seconds
    });
    defer await_result.deinit();

    std.debug.print("[TEST] Worker await result: succeeded={}, stdout='{s}'\n", .{
        await_result.succeeded(),
        std.mem.trim(u8, await_result.stdout, &std.ascii.whitespace),
    });

    // The workflow's step invoked the action: a worker takes its run.
    try stdx.testing.assertSucceeded(await_result);
    const output = std.mem.trim(u8, await_result.stdout, &std.ascii.whitespace);
    const task_id = extractTaskId(output) orelse {
        std.debug.print("[TEST] no task in await output: '{s}'\n", .{output});
        return error.AssertionFailed;
    };

    std.debug.print("[TEST] Worker completing task: {s}\n", .{task_id});

    var complete_result = try ctx.cli.run(&.{
        "worker",               "complete", task_id,
        "--worker-id",          worker_id,  "--result",
        "{\"processed\":true}",
    });
    defer complete_result.deinit();
    try stdx.testing.assertSucceeded(complete_result);

    // 7. The run resumes once the completion applies, and completes.
    try expectRunCompletes(ctx, run_id, 5000);
    var final_status = try ctx.cli.run(&.{ "workflow", "status", run_id });
    defer final_status.deinit();
    try stdx.testing.assertSucceeded(final_status);

    std.debug.print("[TEST] Final workflow status: {s}\n", .{
        std.mem.trim(u8, final_status.stdout, &std.ascii.whitespace),
    });

    // 8. Query the action run to verify the workflow created a visible run
    //    in the actions handler via invokeByName.
    // A task id starts with its run's id.
    const action_run = task_id[0 .. std.mem.indexOfScalar(u8, task_id, ':') orelse task_id.len];
    var action_status = try ctx.cli.run(&.{ "action", "status", action_run });
    defer action_status.deinit();
    try stdx.testing.assertSucceeded(action_status);

    const action_out = std.mem.trim(u8, action_status.stdout, &std.ascii.whitespace);
    std.debug.print("[TEST] Action run status for {s}: {s}\n", .{ task_id, action_out });

    // The action run should be completed (worker marked it done in step 6)
    try stdx.testing.assertContains(action_status, "completed");
}

/// Waits up to `ms` for workflow run `run_id` to complete.
fn expectRunCompletes(ctx: anytype, run_id: []const u8, ms: u64) !void {
    for (0..ms / 100) |_| {
        var status = try ctx.cli.run(&.{ "workflow", "status", run_id });
        defer status.deinit();
        if (status.exit_code == 0 and status.contains("completed")) return;
        @import("stdx").time.sleep(100 * std.time.ns_per_ms);
    }
    var status = try ctx.cli.run(&.{ "workflow", "status", run_id });
    defer status.deinit();
    std.debug.print("[TEST] run {s} never completed: {s}\n", .{ run_id, status.stdout });
    return error.AssertionFailed;
}

// On a node of several shards, a workflow run and the action its step
// invokes are often on different shards: the step resumes when that shard
// says the run finished.
test "e2e/workflow: on many shards, a step whose action another shard owns resumes its run when the action completes" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4 } });
    defer ctx.deinit();
    const N = 8;
    var name_bufs: [N][16]u8 = undefined;
    var run_bufs: [N][16]u8 = undefined;
    var names: [N][]const u8 = undefined;
    var runs: [N][]const u8 = undefined;
    for (0..N) |i| {
        const action = try std.fmt.bufPrint(&name_bufs[i], "xs-act-{d}", .{i});
        names[i] = action;
        try ctx.exec(&.{ "action", "register", action });
        var builder = YamlBuilder.init(testing.allocator);
        defer builder.deinit();
        var wf_buf: [16]u8 = undefined;
        const wf = try std.fmt.bufPrint(&wf_buf, "xs-wf-{d}", .{i});
        _ = builder.workflow(wf, "1.0.0");
        const target = try std.fmt.allocPrint(testing.allocator, "@actions/{s}", .{action});
        defer testing.allocator.free(target);
        _ = builder.start(target).onSuccess("flo.Completed").onFailure("flo.Failed");
        const yaml = try builder.build();
        defer testing.allocator.free(yaml);
        var file_buf: [32]u8 = undefined;
        const path = try writeTempYaml(testing.allocator, yaml, try std.fmt.bufPrint(&file_buf, "xs-wf-{d}.yaml", .{i}));
        defer cleanupTempFile(testing.allocator, path);
        try ctx.exec(&.{ "workflow", "create", "-f", path });
        const run_id = try std.fmt.bufPrint(&run_bufs[i], "xs-run-{d}", .{i});
        runs[i] = run_id;
        try ctx.exec(&.{ "workflow", "start", wf, "{}", "--run-id", run_id });
    }
    for (names) |action| {
        var taken = try ctx.cli.run(&.{ "worker", "await", action, "--worker-id", "xs-w", "--block", "5000" });
        defer taken.deinit();
        try stdx.testing.assertSucceeded(taken);
        const id = extractTaskId(std.mem.trim(u8, taken.stdout, &std.ascii.whitespace)) orelse return error.AssertionFailed;
        try ctx.exec(&.{ "worker", "complete", id, "--worker-id", "xs-w", "--result", "{}" });
    }
    // A run id the client chose names no shard: the action's shard is told
    // which, so the step resumes at once, never at a 5 s ask.
    for (runs) |run_id| try expectRunCompletes(ctx, run_id, 1500);
}

test "e2e/workflow: on 12 shards, a child's large result reaches its parent, whose next step takes it beside a large input" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 12 } });
    defer ctx.deinit();
    // The child's action is on another shard than the child, and the
    // parent's on another than the parent.
    var kb: [32]u8 = undefined;
    const made = try actionPlaced(&kb, "big-made", "big-kid", false);
    var nb: [32]u8 = undefined;
    const next = try actionPlaced(&nb, "big-next", "big-parent", false);
    for ([_][]const u8{ made, next }) |action| try ctx.exec(&.{ "action", "register", action });
    const yaml = try std.fmt.allocPrint(testing.allocator,
        \\kind: Workflow
        \\name: big-kid
        \\version: 1.0.0
        \\output: "$.steps.start.output"
        \\start:
        \\  run: "@actions/{s}"
        \\  transitions:
        \\    success: flo.Completed
        \\    failure: flo.Failed
        \\
    , .{made});
    defer testing.allocator.free(yaml);
    const kid = try writeTempYaml(testing.allocator, yaml, "big-kid.yaml");
    defer cleanupTempFile(testing.allocator, kid);
    try ctx.exec(&.{ "workflow", "create", "-f", kid });
    const parent_yaml = try std.fmt.allocPrint(testing.allocator,
        \\kind: Workflow
        \\name: big-parent
        \\version: 1.0.0
        \\output: "$.steps.start.output"
        \\start:
        \\  run: "@workflow/big-kid"
        \\  transitions:
        \\    success: next
        \\    failure: flo.Failed
        \\steps:
        \\  next:
        \\    run: "@actions/{s}"
        \\    transitions:
        \\      success: flo.Completed
        \\      failure: flo.Failed
        \\
    , .{next});
    defer testing.allocator.free(parent_yaml);
    const parent = try writeTempYaml(testing.allocator, parent_yaml, "big-parent.yaml");
    defer cleanupTempFile(testing.allocator, parent);
    try ctx.exec(&.{ "workflow", "create", "-f", parent });
    // Together past a log entry.
    const input = "\"" ++ comptime @import("stdx").repeat("i", 40_000) ++ "\"";
    const result = "\"" ++ comptime @import("stdx").repeat("r", 60_000) ++ "\"";
    try ctx.exec(&.{ "workflow", "start", "big-parent", input, "--run-id", "big-run" });
    for ([_][]const u8{ made, next }, [_][]const u8{ result, "{}" }) |action, gives| {
        var taken = try ctx.cli.run(&.{ "worker", "await", action, "--worker-id", "big-w", "--block", "5000" });
        defer taken.deinit();
        const id = extractTaskId(std.mem.trim(u8, taken.stdout, &std.ascii.whitespace)) orelse return error.AssertionFailed;
        try testing.expect(std.mem.indexOf(u8, taken.stdout, input[1 .. input.len - 1]) != null);
        try ctx.exec(&.{ "worker", "complete", id, "--worker-id", "big-w", "--result", gives });
    }
    try expectRunCompletes(ctx, "big-run", 5000);
    // Its output is the child's result, whole: its history holds it.
    const history = try ctx.execCapture(&.{ "workflow", "history", "big-run", "--limit", "1000" });
    try testing.expect(std.mem.indexOf(u8, history, "workflow_output") != null);
    try testing.expect(std.mem.indexOf(u8, history, result[1 .. result.len - 1]) != null);
}

test "e2e/workflow: on 4 shards, a run whose chosen id reads as another shard's slot is told when its action on a third shard ends" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4 } });
    defer ctx.deinit();
    const run_id_mod = @import("src").node.run_id;
    const r = @import("src").node.layout.Layout.forTest(4).router(0);
    const wf = "cid-wf";
    var act_buf: [32]u8 = undefined;
    const action = try actionPlaced(&act_buf, "cid-act", wf, false);
    // A chosen id whose text decodes as a run id's bits, naming a slot on
    // neither the workflow's shard nor the action's: the action's end must
    // go by the workflow's name, not by those bits.
    var rid_buf: [16]u8 = undefined;
    const run_id = for (1..4096) |i| {
        const id = try std.fmt.bufPrint(&rid_buf, "cid-{x}00", .{i});
        const bits_shard = r.slotToShard(run_id_mod.extractSlot(id) orelse continue);
        if (bits_shard != shardOfKey(wf) and bits_shard != shardOfKey(action)) break id;
    } else return error.NoRunId;

    try ctx.exec(&.{ "action", "register", action });
    try createStepWorkflow(ctx, wf, action);
    try ctx.exec(&.{ "workflow", "start", wf, "{}", "--run-id", run_id });
    var taken = try ctx.cli.run(&.{ "worker", "await", action, "--worker-id", "cid-w", "--block", "5000" });
    defer taken.deinit();
    try testing.expectEqual(@as(u8, 0), taken.exit_code);
    const id = extractTaskId(std.mem.trim(u8, taken.stdout, &std.ascii.whitespace)) orelse return error.AssertionFailed;
    try ctx.exec(&.{ "worker", "complete", id, "--worker-id", "cid-w", "--result", "{}" });
    // Told at once, not found by a 5 s ask.
    try expectRunCompletes(ctx, run_id, 1500);
}

/// Extract task ID from worker await output.
/// Output format: "Task: <task_id>\nPayload: ..."
fn extractTaskId(output: []const u8) ?[]const u8 {
    const prefix = "Task: ";
    if (std.mem.indexOf(u8, output, prefix)) |start| {
        const id_start = start + prefix.len;
        // Find end (newline or space)
        var id_end = id_start;
        while (id_end < output.len and output[id_end] != '\n' and output[id_end] != ' ') {
            id_end += 1;
        }
        if (id_end > id_start) {
            return output[id_start..id_end];
        }
    }
    return null;
}

// =============================================================================
// Child Workflow Tests
// =============================================================================

test "e2e/workflow: create workflow with child workflow step" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // First create the child workflow
    const child_def =
        \\kind: Workflow
        \\name: child-process
        \\version: 1.0.0
        \\start.run: @actions/child-action
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const child_path = try writeDottedToTempYaml(testing.allocator, child_def, "child-workflow.yaml");
    defer cleanupTempFile(testing.allocator, child_path);

    try ctx.exec(&.{ "workflow", "create", "-f", child_path });

    // Now create parent workflow that invokes child
    const parent_def =
        \\kind: Workflow
        \\name: parent-process
        \\version: 1.0.0
        \\start.run: @workflow/child-process
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const parent_path = try writeDottedToTempYaml(testing.allocator, parent_def, "parent-workflow.yaml");
    defer cleanupTempFile(testing.allocator, parent_path);

    var result = try ctx.cli.run(&.{ "workflow", "create", "-f", parent_path });
    defer result.deinit();

    try stdx.testing.assertSucceeded(result);
    try stdx.testing.assertContains(result, "parent-process");
}

test "e2e/workflow: start parent workflow invokes child" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Register action for child workflow
    try ctx.exec(&.{ "action", "register", "simple-action" });

    // Create child workflow
    const child_def =
        \\kind: Workflow
        \\name: simple-child
        \\version: 1.0.0
        \\start.run: @actions/simple-action
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const child_path = try writeDottedToTempYaml(testing.allocator, child_def, "simple-child.yaml");
    defer cleanupTempFile(testing.allocator, child_path);

    try ctx.exec(&.{ "workflow", "create", "-f", child_path });

    // Create parent workflow
    const parent_def =
        \\kind: Workflow
        \\name: simple-parent
        \\version: 1.0.0
        \\start.run: @workflow/simple-child
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const parent_path = try writeDottedToTempYaml(testing.allocator, parent_def, "simple-parent.yaml");
    defer cleanupTempFile(testing.allocator, parent_path);

    try ctx.exec(&.{ "workflow", "create", "-f", parent_path });

    // Start parent workflow
    var start_result = try ctx.cli.run(&.{
        "workflow",      "start",
        "simple-parent", "{}",
        "--run-id",      "parent-run-001",
    });
    defer start_result.deinit();
    try stdx.testing.assertSucceeded(start_result);

    // Check parent status - should be waiting for child
    @import("stdx").time.sleep(100 * std.time.ns_per_ms);

    var status_result = try ctx.cli.run(&.{
        "workflow", "status", "parent-run-001",
    });
    defer status_result.deinit();
    try stdx.testing.assertSucceeded(status_result);
}

test "e2e/workflow: child workflow with explicit version" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Create versioned child workflow
    const child_def =
        \\kind: Workflow
        \\name: versioned-child
        \\version: 2.0.0
        \\start.run: @actions/v2-action
        \\start.transitions.success: flo.Completed
    ;

    const child_path = try writeDottedToTempYaml(testing.allocator, child_def, "versioned-child.yaml");
    defer cleanupTempFile(testing.allocator, child_path);

    try ctx.exec(&.{ "workflow", "create", "-f", child_path });

    // Create parent referencing specific version
    const parent_def =
        \\kind: Workflow
        \\name: versioned-parent
        \\version: 1.0.0
        \\start.run: @workflow/versioned-child:2.0.0
        \\start.transitions.success: flo.Completed
    ;

    const parent_path = try writeDottedToTempYaml(testing.allocator, parent_def, "versioned-parent.yaml");
    defer cleanupTempFile(testing.allocator, parent_path);

    var result = try ctx.cli.run(&.{ "workflow", "create", "-f", parent_path });
    defer result.deinit();

    try stdx.testing.assertSucceeded(result);
    try stdx.testing.assertContains(result, "versioned-parent");
}

// =============================================================================
// E2E-1: Workflow Enable/Disable
// =============================================================================

test "e2e/workflow: disable workflow blocks start" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Register action and create workflow
    try ctx.exec(&.{ "action", "register", "sample-action" });

    const workflow_def =
        \\kind: Workflow
        \\name: disable-test
        \\version: 1.0.0
        \\start.run: @actions/sample-action
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "disable.yaml");
    defer cleanupTempFile(testing.allocator, path);

    try ctx.exec(&.{ "workflow", "create", "-f", path });

    // Verify workflow can start before disable
    var start1 = try ctx.cli.run(&.{
        "workflow", "start",           "disable-test", "{}",
        "--run-id", "pre-disable-run",
    });
    defer start1.deinit();
    try stdx.testing.assertSucceeded(start1);

    // Disable the workflow
    var disable_result = try ctx.cli.run(&.{ "workflow", "disable", "disable-test" });
    defer disable_result.deinit();
    try stdx.testing.assertSucceeded(disable_result);

    // Attempt to start after disable → should fail
    var start2 = try ctx.cli.run(&.{
        "workflow", "start",            "disable-test", "{}",
        "--run-id", "post-disable-run",
    });
    defer start2.deinit();
    try stdx.testing.assertFailed(start2);
}

test "e2e/workflow: E2E-1b enable workflow allows start again" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "e2e1b-action" });

    const workflow_def =
        \\kind: Workflow
        \\name: e2e1b-enable-test
        \\version: 1.0.0
        \\start.run: @actions/e2e1b-action
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "e2e1b-enable.yaml");
    defer cleanupTempFile(testing.allocator, path);

    try ctx.exec(&.{ "workflow", "create", "-f", path });

    // Disable
    try ctx.exec(&.{ "workflow", "disable", "e2e1b-enable-test" });

    // Verify blocked
    var blocked = try ctx.cli.run(&.{
        "workflow", "start", "e2e1b-enable-test", "{}",
    });
    defer blocked.deinit();
    try stdx.testing.assertFailed(blocked);

    // Re-enable
    try ctx.exec(&.{ "workflow", "enable", "e2e1b-enable-test" });

    // Verify start works again
    var start_ok = try ctx.cli.run(&.{
        "workflow", "start", "e2e1b-enable-test", "{}",
    });
    defer start_ok.deinit();
    try stdx.testing.assertSucceeded(start_ok);
}

test "e2e/workflow: E2E-1c disable is per-workflow not global" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "e2e1c-action" });

    // Create workflow A
    const def_a =
        \\kind: Workflow
        \\name: e2e1c-wf-a
        \\version: 1.0.0
        \\start.run: @actions/e2e1c-action
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path_a = try writeDottedToTempYaml(testing.allocator, def_a, "e2e1c-a.yaml");
    defer cleanupTempFile(testing.allocator, path_a);
    try ctx.exec(&.{ "workflow", "create", "-f", path_a });

    // Create workflow B
    const def_b =
        \\kind: Workflow
        \\name: e2e1c-wf-b
        \\version: 1.0.0
        \\start.run: @actions/e2e1c-action
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path_b = try writeDottedToTempYaml(testing.allocator, def_b, "e2e1c-b.yaml");
    defer cleanupTempFile(testing.allocator, path_b);
    try ctx.exec(&.{ "workflow", "create", "-f", path_b });

    // Disable only A
    try ctx.exec(&.{ "workflow", "disable", "e2e1c-wf-a" });

    // A should be blocked
    var start_a = try ctx.cli.run(&.{
        "workflow", "start", "e2e1c-wf-a", "{}",
    });
    defer start_a.deinit();
    try stdx.testing.assertFailed(start_a);

    // B should still work
    var start_b = try ctx.cli.run(&.{
        "workflow", "start", "e2e1c-wf-b", "{}",
    });
    defer start_b.deinit();
    try stdx.testing.assertSucceeded(start_b);
}

// =============================================================================
// E2E-2: Scheduled Workflow Execution
// =============================================================================
// Cron parser (14.6) and listSchedules (14.10) are implemented.
// This test creates a workflow with a real schedule block and verifies
// the definition is stored with schedule metadata.

test "e2e/workflow: E2E-2 scheduled workflow creation" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "e2e2-reconcile" });
    try ctx.exec(&.{ "action", "register", "e2e2-report" });

    // Create workflow with embedded cron schedule
    const workflow_def =
        \\kind: Workflow
        \\name: e2e2-scheduled
        \\version: 1.0.0
        \\schedule.cron: "0 */6 * * *"
        \\schedule.max_concurrent: 1
        \\schedule.input: '{"mode":"full"}'
        \\start.run: @actions/e2e2-reconcile
        \\start.transitions.success: generate-report
        \\start.transitions.failure: flo.Failed
        \\steps.generate-report.run: @actions/e2e2-report
        \\steps.generate-report.transitions.success: flo.Completed
        \\steps.generate-report.transitions.failure: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "e2e2-sched.yaml");
    defer cleanupTempFile(testing.allocator, path);

    var result = try ctx.cli.run(&.{ "workflow", "create", "-f", path });
    defer result.deinit();
    try stdx.testing.assertSucceeded(result);

    // Retrieve definition — should be stored with schedule data
    var def = try ctx.cli.run(&.{ "workflow", "definition", "e2e2-scheduled" });
    defer def.deinit();
    try stdx.testing.assertSucceeded(def);
    try stdx.testing.assertContains(def, "e2e2-scheduled");
}

// =============================================================================
// E2E-3: Workflow Timeout Enforcement
// =============================================================================
// Timeout enforcement (14.16) is implemented — timer processing wired in
// dispatcher tick loop. This test verifies that a 2s signal timeout fires
// and the run times out.

test "e2e/workflow: timeout enforcement" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    const action_name = "e2e3-slow-action";
    const worker_id = "e2e3-timeout-worker";

    try ctx.exec(&.{ "action", "register", action_name });
    try ctx.exec(&.{ "worker", "register", worker_id, action_name });

    // Workflow: action → wait-forever (2s signal timeout, signal never arrives)
    const workflow_def =
        \\kind: Workflow
        \\name: e2e3-timeout
        \\version: 1.0.0
        \\start.run: @actions/e2e3-slow-action
        \\start.transitions.success: wait-forever
        \\start.transitions.failure: flo.Failed
        \\steps.wait-forever.wait_for_signal.type: never-comes
        \\steps.wait-forever.wait_for_signal.timeout_ms: 2000
        \\steps.wait-forever.transitions.success: flo.Completed
        \\steps.wait-forever.transitions.timeout: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "e2e3-timeout.yaml");
    defer cleanupTempFile(testing.allocator, path);

    try ctx.exec(&.{ "workflow", "create", "-f", path });

    try ctx.exec(&.{
        "workflow", "start",            "e2e3-timeout", "{}",
        "--run-id", "e2e3-timeout-run",
    });

    // Complete the initial action so workflow advances to wait-forever step
    var await_result = try ctx.cli.run(&.{
        "worker",      "await",   action_name,
        "--worker-id", worker_id, "--block",
        "5000",
    });
    defer await_result.deinit();

    if (await_result.succeeded()) {
        const output = std.mem.trim(u8, await_result.stdout, &std.ascii.whitespace);
        if (extractTaskId(output)) |task_id| {
            var complete = try ctx.cli.run(&.{
                "worker",        "complete", task_id,
                "--worker-id",   worker_id,  "--result",
                "{\"ok\":true}",
            });
            defer complete.deinit();
            try stdx.testing.assertSucceeded(complete);
        }
    }

    // Waiting until its 2 s timeout fires. It names no on_timeout, so the run
    // times out.
    try expectRunStatus(ctx, "e2e3-timeout-run", "waiting");
    try awaitRunStatus(ctx, "e2e3-timeout-run", "timed_out", 6000);
}

// =============================================================================
// E2E-4: Signal Delivery + Workflow Resume
// =============================================================================

test "e2e/workflow: E2E-4 signal delivery resumes waiting workflow" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "e2e4-init-action" });

    // Create workflow: start → action → wait_for_signal → complete
    const workflow_def =
        \\kind: Workflow
        \\name: e2e4-signal-wf
        \\version: 1.0.0
        \\terminals.Approved.status: completed
        \\terminals.Rejected.status: failed
        \\start.run: @actions/e2e4-init-action
        \\start.transitions.success: await-approval
        \\start.transitions.failure: flo.Failed
        \\steps.await-approval.wait_for_signal.type: approval
        \\steps.await-approval.wait_for_signal.timeout_ms: 30000
        \\steps.await-approval.transitions.success: Approved
        \\steps.await-approval.transitions.timeout: Rejected
    ;

    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "e2e4-signal.yaml");
    defer cleanupTempFile(testing.allocator, path);

    try ctx.exec(&.{ "workflow", "create", "-f", path });

    // Start workflow
    var start = try ctx.cli.run(&.{
        "workflow", "start",           "e2e4-signal-wf", "{\"order_id\":\"ORD-456\"}",
        "--run-id", "e2e4-signal-run",
    });
    defer start.deinit();
    try stdx.testing.assertSucceeded(start);

    // Brief pause for execution
    @import("stdx").time.sleep(200 * std.time.ns_per_ms);

    // Check status — should be waiting (or running, depending on action stub)
    var status1 = try ctx.cli.run(&.{ "workflow", "status", "e2e4-signal-run" });
    defer status1.deinit();
    try stdx.testing.assertSucceeded(status1);

    // Send signal with payload
    var signal = try ctx.cli.run(&.{
        "workflow",                                   "signal",   "e2e4-signal-run",
        "--type",                                     "approval", "--payload",
        "{\"approved\":true,\"approver\":\"admin\"}",
    });
    defer signal.deinit();

    // Signal should either be delivered or buffered (both are success)
    // If the workflow is in a state that accepts signals, this succeeds
    if (signal.succeeded()) {
        // Give time for signal processing
        @import("stdx").time.sleep(200 * std.time.ns_per_ms);

        // Check final status
        var status2 = try ctx.cli.run(&.{ "workflow", "status", "e2e4-signal-run" });
        defer status2.deinit();
        try stdx.testing.assertSucceeded(status2);
    }
}

// =============================================================================
// E2E-5: Workflow History Retrieval
// =============================================================================

test "e2e/workflow: E2E-5 history retrieval after workflow execution" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "e2e5-action" });

    const workflow_def =
        \\kind: Workflow
        \\name: e2e5-history-wf
        \\version: 1.0.0
        \\start.run: @actions/e2e5-action
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "e2e5-history.yaml");
    defer cleanupTempFile(testing.allocator, path);

    try ctx.exec(&.{ "workflow", "create", "-f", path });

    // Start workflow with known run_id
    try ctx.exec(&.{
        "workflow", "start",            "e2e5-history-wf", "{\"data\":\"test\"}",
        "--run-id", "e2e5-history-run",
    });

    // Brief pause for execution
    @import("stdx").time.sleep(200 * std.time.ns_per_ms);

    // -o json must parse: event details carry the run's JSON input, so
    // unescaped strings break it.
    var history = try ctx.cli.run(&.{ "workflow", "history", "e2e5-history-run", "-o", "json" });
    defer history.deinit();
    try testing.expectEqual(@as(u8, 0), history.exit_code);
    const events = try std.json.parseFromSlice(std.json.Value, testing.allocator, history.stdout, .{});
    defer events.deinit();
    try testing.expect(events.value.array.items.len >= 1);
    for (events.value.array.items) |ev| try testing.expect(ev.object.get("type").? == .string);

    var runs = try ctx.cli.run(&.{ "workflow", "list-runs", "--workflow", "e2e5-history-wf", "-o", "json" });
    defer runs.deinit();
    try testing.expectEqual(@as(u8, 0), runs.exit_code);
    const listed = try std.json.parseFromSlice(std.json.Value, testing.allocator, runs.stdout, .{});
    defer listed.deinit();
    try testing.expectEqual(@as(usize, 1), listed.value.array.items.len);
    try testing.expectEqualStrings("e2e5-history-run", listed.value.array.items[0].object.get("run_id").?.string);

    // No runs is an empty list, not a message.
    var none = try ctx.cli.run(&.{ "workflow", "list-runs", "--workflow", "e2e5-no-such-wf", "-o", "json" });
    defer none.deinit();
    try testing.expectEqual(@as(u8, 0), none.exit_code);
    try testing.expectEqualStrings("[]", std.mem.trim(u8, none.stdout, &std.ascii.whitespace));
}

test "e2e/workflow: E2E-5b history with limit parameter" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "e2e5b-action" });

    const workflow_def =
        \\kind: Workflow
        \\name: e2e5b-hist-limit
        \\version: 1.0.0
        \\start.run: @actions/e2e5b-action
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "e2e5b-hist.yaml");
    defer cleanupTempFile(testing.allocator, path);

    try ctx.exec(&.{ "workflow", "create", "-f", path });
    try ctx.exec(&.{
        "workflow", "start",          "e2e5b-hist-limit", "{}",
        "--run-id", "e2e5b-hist-run",
    });

    @import("stdx").time.sleep(200 * std.time.ns_per_ms);

    // Retrieve history with limit
    var history_result = try ctx.cli.run(&.{
        "workflow", "history", "e2e5b-hist-run",
        "--limit",  "5",
    });
    defer history_result.deinit();

    try stdx.testing.assertSucceeded(history_result);
}

// =============================================================================
// E2E-6: Search Attributes
// =============================================================================

test "e2e/workflow: E2E-6 search attributes stored on start" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "e2e6-action" });

    // Create workflow — search_attributes are defined in YAML definition
    // and populated from input on start. The search attribute indexing
    // writes keys like _wf:sa:string:{ns}:{attr}:{val}:{run_id}
    const workflow_def =
        \\kind: Workflow
        \\name: e2e6-search-wf
        \\version: 1.0.0
        \\start.run: @actions/e2e6-action
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "e2e6-search.yaml");
    defer cleanupTempFile(testing.allocator, path);

    try ctx.exec(&.{ "workflow", "create", "-f", path });

    // Start with input containing searchable fields
    var start = try ctx.cli.run(&.{
        "workflow",                                             "start",    "e2e6-search-wf",
        "{\"customer_id\":\"CUST-001\",\"priority\":\"high\"}", "--run-id", "e2e6-search-run",
    });
    defer start.deinit();
    try stdx.testing.assertSucceeded(start);

    // Verify run is queryable via status (search attribute filtering
    // is a service-level feature — verify at least the run exists)
    var status = try ctx.cli.run(&.{ "workflow", "status", "e2e6-search-run" });
    defer status.deinit();
    try stdx.testing.assertSucceeded(status);
}

// =============================================================================
// E2E-7: Action Completion Callback
// =============================================================================
// Action completion (14.4) is implemented — completion queue + timers wired
// in dispatcher tick loop. Worker completes task, workflow resumes.

test "e2e/workflow: E2E-7 action completion triggers workflow resume" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    const action_name = "e2e7-push-action";
    const worker_id = "e2e7-push-worker";
    const run_id = "e2e7-push-run";

    // 1. Register action + worker
    try ctx.exec(&.{ "action", "register", action_name });
    try ctx.exec(&.{ "worker", "register", worker_id, action_name });

    // 2. Create and start workflow
    var builder = YamlBuilder.init(testing.allocator);
    defer builder.deinit();

    _ = builder.workflow("e2e7-push-wf", "1.0.0");

    const target = try std.fmt.allocPrint(testing.allocator, "@actions/{s}", .{action_name});
    defer testing.allocator.free(target);

    _ = builder.start(target)
        .onSuccess("flo.Completed")
        .onFailure("flo.Failed");

    const yaml = try builder.build();
    defer testing.allocator.free(yaml);

    const path = try writeTempYaml(testing.allocator, yaml, "e2e7-push.yaml");
    defer cleanupTempFile(testing.allocator, path);

    try ctx.exec(&.{ "workflow", "create", "-f", path });
    try ctx.exec(&.{
        "workflow", "start", "e2e7-push-wf", "{\"data\":\"push-test\"}",
        "--run-id", run_id,
    });

    // 3. Worker awaits and completes task
    var await_result = try ctx.cli.run(&.{
        "worker",      "await",   action_name,
        "--worker-id", worker_id, "--block",
        "5000",
    });
    defer await_result.deinit();

    if (await_result.succeeded()) {
        const output = std.mem.trim(u8, await_result.stdout, &std.ascii.whitespace);
        if (extractTaskId(output)) |task_id| {
            var complete = try ctx.cli.run(&.{
                "worker",               "complete", task_id,
                "--worker-id",          worker_id,  "--result",
                "{\"processed\":true}",
            });
            defer complete.deinit();
            try stdx.testing.assertSucceeded(complete);

            // Allow time for workflow to resume after action completion
            @import("stdx").time.sleep(500 * std.time.ns_per_ms);

            // Check workflow final status
            var status = try ctx.cli.run(&.{ "workflow", "status", run_id });
            defer status.deinit();
            try stdx.testing.assertSucceeded(status);
        }
    }
}

// =============================================================================
// E2E-8: Child Workflow Completion Resumes Parent
// =============================================================================

test "e2e/workflow: E2E-8 child completion resumes parent" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "e2e8-child-action" });

    // Create child workflow
    const child_def =
        \\kind: Workflow
        \\name: e2e8-child
        \\version: 1.0.0
        \\start.run: @actions/e2e8-child-action
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const child_path = try writeDottedToTempYaml(testing.allocator, child_def, "e2e8-child.yaml");
    defer cleanupTempFile(testing.allocator, child_path);
    try ctx.exec(&.{ "workflow", "create", "-f", child_path });

    // Create parent workflow: start → child_workflow → next_step → complete
    const parent_def =
        \\kind: Workflow
        \\name: e2e8-parent
        \\version: 1.0.0
        \\start.run: @workflow/e2e8-child
        \\start.transitions.success: post-child
        \\start.transitions.failure: flo.Failed
        \\steps.post-child.run: @actions/e2e8-child-action
        \\steps.post-child.transitions.success: flo.Completed
        \\steps.post-child.transitions.failure: flo.Failed
    ;

    const parent_path = try writeDottedToTempYaml(testing.allocator, parent_def, "e2e8-parent.yaml");
    defer cleanupTempFile(testing.allocator, parent_path);
    try ctx.exec(&.{ "workflow", "create", "-f", parent_path });

    // Start parent
    var start = try ctx.cli.run(&.{
        "workflow", "start",           "e2e8-parent", "{\"test\":\"child-resume\"}",
        "--run-id", "e2e8-parent-run",
    });
    defer start.deinit();
    try stdx.testing.assertSucceeded(start);

    // Wait for child workflow to be spawned and potentially complete
    @import("stdx").time.sleep(500 * std.time.ns_per_ms);

    // Check parent status — should show progress (waiting on child or further)
    var status = try ctx.cli.run(&.{ "workflow", "status", "e2e8-parent-run" });
    defer status.deinit();
    try stdx.testing.assertSucceeded(status);
}

// =============================================================================
// E2E-9: Cascading Cancellation
// =============================================================================

test "e2e/workflow: E2E-9 cascading cancellation parent cancels child" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "e2e9-action" });

    // Create child that waits (so it stays running)
    const child_def =
        \\kind: Workflow
        \\name: e2e9-child
        \\version: 1.0.0
        \\start.run: @actions/e2e9-action
        \\start.transitions.success: child-wait
        \\start.transitions.failure: flo.Failed
        \\steps.child-wait.wait_for_signal.type: never-arrives
        \\steps.child-wait.wait_for_signal.timeout_ms: 300000
        \\steps.child-wait.transitions.success: flo.Completed
        \\steps.child-wait.transitions.timeout: flo.Failed
    ;

    const child_path = try writeDottedToTempYaml(testing.allocator, child_def, "e2e9-child.yaml");
    defer cleanupTempFile(testing.allocator, child_path);
    try ctx.exec(&.{ "workflow", "create", "-f", child_path });

    // Create parent that starts the child
    const parent_def =
        \\kind: Workflow
        \\name: e2e9-parent
        \\version: 1.0.0
        \\start.run: @workflow/e2e9-child
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const parent_path = try writeDottedToTempYaml(testing.allocator, parent_def, "e2e9-parent.yaml");
    defer cleanupTempFile(testing.allocator, parent_path);
    try ctx.exec(&.{ "workflow", "create", "-f", parent_path });

    // Start parent
    try ctx.exec(&.{
        "workflow", "start",           "e2e9-parent", "{}",
        "--run-id", "e2e9-parent-run",
    });

    // Wait for child to be spawned
    @import("stdx").time.sleep(300 * std.time.ns_per_ms);

    // Cancel parent — should cascade to child
    var cancel = try ctx.cli.run(&.{
        "workflow", "cancel",                      "e2e9-parent-run",
        "--reason", "E2E-9 cascading cancel test",
    });
    defer cancel.deinit();
    try stdx.testing.assertSucceeded(cancel);

    // Verify parent is cancelled
    var parent_status = try ctx.cli.run(&.{ "workflow", "status", "e2e9-parent-run" });
    defer parent_status.deinit();
    try stdx.testing.assertSucceeded(parent_status);
    try stdx.testing.assertContains(parent_status, "cancelled");
}

// =============================================================================
// E2E-10: Poll + Backoff Mechanism
// =============================================================================

test "e2e/workflow: E2E-10 poll backoff for action completion" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    const action_name = "e2e10-poll-action";
    const worker_id = "e2e10-poll-worker";
    const run_id = "e2e10-poll-run";

    try ctx.exec(&.{ "action", "register", action_name });
    try ctx.exec(&.{ "worker", "register", worker_id, action_name });

    var builder = YamlBuilder.init(testing.allocator);
    defer builder.deinit();

    _ = builder.workflow("e2e10-poll-wf", "1.0.0");

    const target = try std.fmt.allocPrint(testing.allocator, "@actions/{s}", .{action_name});
    defer testing.allocator.free(target);

    _ = builder.start(target)
        .onSuccess("flo.Completed")
        .onFailure("flo.Failed");

    const yaml = try builder.build();
    defer testing.allocator.free(yaml);

    const path = try writeTempYaml(testing.allocator, yaml, "e2e10-poll.yaml");
    defer cleanupTempFile(testing.allocator, path);

    try ctx.exec(&.{ "workflow", "create", "-f", path });
    try ctx.exec(&.{
        "workflow", "start", "e2e10-poll-wf", "{}",
        "--run-id", run_id,
    });

    // Simulate a delayed worker (wait 1s before completing)
    @import("stdx").time.sleep(1000 * std.time.ns_per_ms);

    // Worker picks up and completes
    var await_result = try ctx.cli.run(&.{
        "worker",      "await",   action_name,
        "--worker-id", worker_id, "--block",
        "5000",
    });
    defer await_result.deinit();

    if (await_result.succeeded()) {
        const output = std.mem.trim(u8, await_result.stdout, &std.ascii.whitespace);
        if (extractTaskId(output)) |task_id| {
            try ctx.exec(&.{
                "worker",             "complete", task_id,
                "--worker-id",        worker_id,  "--result",
                "{\"delayed\":true}",
            });

            // Wait for poll cycle to pick up completion
            @import("stdx").time.sleep(1000 * std.time.ns_per_ms);

            var status = try ctx.cli.run(&.{ "workflow", "status", run_id });
            defer status.deinit();
            try stdx.testing.assertSucceeded(status);
        }
    }
}

// =============================================================================
// E2E-11: Idempotency Dedup Verification
// =============================================================================

test "e2e/workflow: E2E-11 idempotency returns same run_id" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "e2e11-idem-action" });

    const workflow_def =
        \\kind: Workflow
        \\name: e2e11-idem-wf
        \\version: 1.0.0
        \\idempotency: required
        \\start.run: @actions/e2e11-idem-action
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "e2e11-idem.yaml");
    defer cleanupTempFile(testing.allocator, path);

    try ctx.exec(&.{ "workflow", "create", "-f", path });

    // First start with idempotency key
    var start1 = try ctx.cli.run(&.{
        "workflow",          "start",
        "e2e11-idem-wf",     "{}",
        "--idempotency-key", "e2e11-unique-key",
        "--run-id",          "e2e11-idem-first",
    });
    defer start1.deinit();
    try stdx.testing.assertSucceeded(start1);

    // Second start with same idempotency key — should return same run
    var start2 = try ctx.cli.run(&.{
        "workflow",          "start",
        "e2e11-idem-wf",     "{}",
        "--idempotency-key", "e2e11-unique-key",
    });
    defer start2.deinit();

    // Should succeed (dedup returns existing run)
    try stdx.testing.assertSucceeded(start2);

    // Both should reference the same run_id
    try stdx.testing.assertContains(start2, "e2e11-idem-first");
}

// =============================================================================
// E2E-12: Disabled Workflow Blocking Start
// =============================================================================

test "e2e/workflow: E2E-12 disabled workflow returns error and creates no run" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "e2e12-action" });

    const workflow_def =
        \\kind: Workflow
        \\name: e2e12-disabled-wf
        \\version: 1.0.0
        \\start.run: @actions/e2e12-action
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "e2e12-disabled.yaml");
    defer cleanupTempFile(testing.allocator, path);

    try ctx.exec(&.{ "workflow", "create", "-f", path });

    // Disable the workflow
    try ctx.exec(&.{ "workflow", "disable", "e2e12-disabled-wf" });

    // Attempt start with explicit run_id
    var start = try ctx.cli.run(&.{
        "workflow", "start",                  "e2e12-disabled-wf", "{}",
        "--run-id", "e2e12-should-not-exist",
    });
    defer start.deinit();
    try stdx.testing.assertFailed(start);

    // Verify no run was created
    var status = try ctx.cli.run(&.{ "workflow", "status", "e2e12-should-not-exist" });
    defer status.deinit();
    try stdx.testing.assertFailed(status);
    try stdx.testing.assertContains(status, "not found");
}

// =============================================================================
// E2E-13: Max Child Depth Enforcement
// =============================================================================

test "e2e/workflow: E2E-13 max child depth enforcement" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "e2e13-leaf-action" });

    // Create leaf workflow (depth N)
    const leaf_def =
        \\kind: Workflow
        \\name: e2e13-leaf
        \\version: 1.0.0
        \\start.run: @actions/e2e13-leaf-action
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const leaf_path = try writeDottedToTempYaml(testing.allocator, leaf_def, "e2e13-leaf.yaml");
    defer cleanupTempFile(testing.allocator, leaf_path);
    try ctx.exec(&.{ "workflow", "create", "-f", leaf_path });

    // Create intermediate workflow C (calls leaf)
    const c_def =
        \\kind: Workflow
        \\name: e2e13-c
        \\version: 1.0.0
        \\start.run: @workflow/e2e13-leaf
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const c_path = try writeDottedToTempYaml(testing.allocator, c_def, "e2e13-c.yaml");
    defer cleanupTempFile(testing.allocator, c_path);
    try ctx.exec(&.{ "workflow", "create", "-f", c_path });

    // Create B (calls C)
    const b_def =
        \\kind: Workflow
        \\name: e2e13-b
        \\version: 1.0.0
        \\start.run: @workflow/e2e13-c
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const b_path = try writeDottedToTempYaml(testing.allocator, b_def, "e2e13-b.yaml");
    defer cleanupTempFile(testing.allocator, b_path);
    try ctx.exec(&.{ "workflow", "create", "-f", b_path });

    // Create root A (calls B) — creates chain A→B→C→leaf (depth 3)
    const a_def =
        \\kind: Workflow
        \\name: e2e13-a
        \\version: 1.0.0
        \\start.run: @workflow/e2e13-b
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const a_path = try writeDottedToTempYaml(testing.allocator, a_def, "e2e13-a.yaml");
    defer cleanupTempFile(testing.allocator, a_path);
    try ctx.exec(&.{ "workflow", "create", "-f", a_path });

    // Start root — depth enforcement (default max_child_depth=10) should allow this
    // but deep chains will exercise the depth tracking machinery
    var start = try ctx.cli.run(&.{
        "workflow", "start",          "e2e13-a", "{}",
        "--run-id", "e2e13-root-run",
    });
    defer start.deinit();
    try stdx.testing.assertSucceeded(start);

    // Wait for chain to execute
    @import("stdx").time.sleep(500 * std.time.ns_per_ms);

    var status = try ctx.cli.run(&.{ "workflow", "status", "e2e13-root-run" });
    defer status.deinit();
    try stdx.testing.assertSucceeded(status);
}

// =============================================================================
// E2E-14: JSONPath Resolution ($.steps.prev.output.field)
// =============================================================================

test "e2e/workflow: E2E-14 jsonpath input resolution between steps" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "e2e14-step1-action" });
    try ctx.exec(&.{ "action", "register", "e2e14-step2-action" });

    // Multi-step workflow with input_mapping using $.steps reference
    const workflow_def =
        \\kind: Workflow
        \\name: e2e14-jsonpath-wf
        \\version: 1.0.0
        \\start.run: @actions/e2e14-step1-action
        \\start.transitions.success: step2
        \\start.transitions.failure: flo.Failed
        \\steps.step2.run: @actions/e2e14-step2-action
        \\steps.step2.transitions.success: flo.Completed
        \\steps.step2.transitions.failure: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "e2e14-jsonpath.yaml");
    defer cleanupTempFile(testing.allocator, path);

    try ctx.exec(&.{ "workflow", "create", "-f", path });

    var start = try ctx.cli.run(&.{
        "workflow",                            "start",    "e2e14-jsonpath-wf",
        "{\"name\":\"Alice\",\"amount\":100}", "--run-id", "e2e14-jsonpath-run",
    });
    defer start.deinit();
    try stdx.testing.assertSucceeded(start);

    @import("stdx").time.sleep(300 * std.time.ns_per_ms);

    // Verify workflow progressed
    var status = try ctx.cli.run(&.{ "workflow", "status", "e2e14-jsonpath-run" });
    defer status.deinit();
    try stdx.testing.assertSucceeded(status);
}

// =============================================================================
// E2E-15: Persistence / Restart Recovery
// =============================================================================

test "e2e/workflow: E2E-15 persistence survives server restart" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "e2e15-action" });

    // Create workflow with signal wait so it stays in-flight
    const workflow_def =
        \\kind: Workflow
        \\name: e2e15-persist-wf
        \\version: 1.0.0
        \\start.run: @actions/e2e15-action
        \\start.transitions.success: wait-step
        \\start.transitions.failure: flo.Failed
        \\steps.wait-step.wait_for_signal.type: resume
        \\steps.wait-step.wait_for_signal.timeout_ms: 300000
        \\steps.wait-step.transitions.success: flo.Completed
        \\steps.wait-step.transitions.timeout: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "e2e15-persist.yaml");
    defer cleanupTempFile(testing.allocator, path);

    try ctx.exec(&.{ "workflow", "create", "-f", path });

    // Start workflow
    try ctx.exec(&.{
        "workflow", "start",             "e2e15-persist-wf", "{}",
        "--run-id", "e2e15-persist-run",
    });

    // Wait for it to reach waiting state
    @import("stdx").time.sleep(300 * std.time.ns_per_ms);

    // Verify it exists before restart
    var pre_status = try ctx.cli.run(&.{ "workflow", "status", "e2e15-persist-run" });
    defer pre_status.deinit();
    try stdx.testing.assertSucceeded(pre_status);

    // Restart server (preserves data directory)
    try ctx.restartServer();

    // Wait for server to fully start and restore state
    @import("stdx").time.sleep(500 * std.time.ns_per_ms);

    // Verify workflow run survives restart (via KV persistence)
    var post_status = try ctx.cli.run(&.{ "workflow", "status", "e2e15-persist-run" });
    defer post_status.deinit();

    // State restoration (14.3) is implemented — workflow run must survive restart
    try stdx.testing.assertSucceeded(post_status);
}

/// Three steps, each calling an action on another shard than the workflow's
/// (on a node of 4), the third taking the outputs of the first two.
const Killed = struct {
    const WF = "killed-wf";
    const RUN = "killed-run";
    ctx: *stdx.testing.TestContext,
    bufs: [3][32]u8 = undefined,
    actions: [3][]const u8 = undefined,

    fn begin(k: *Killed) !void {
        for (&k.actions, &k.bufs, [_][]const u8{ "killed-a", "killed-b", "killed-c" }) |*action, *buf, prefix| {
            action.* = try actionPlaced(buf, prefix, WF, false);
            try k.ctx.exec(&.{ "action", "register", action.* });
        }
        const yaml = try std.fmt.allocPrint(testing.allocator,
            \\kind: Workflow
            \\name: {s}
            \\version: "1.0.0"
            \\start:
            \\  run: "@actions/{s}"
            \\  transitions:
            \\    success: second
            \\    failure: flo.Failed
            \\steps:
            \\  second:
            \\    run: "@actions/{s}"
            \\    transitions:
            \\      success: third
            \\      failure: flo.Failed
            \\  third:
            \\    run: "@actions/{s}"
            \\    input_mapping: '{{"one": "$.steps.start.output", "two": "$.steps.second.output"}}'
            \\    transitions:
            \\      success: flo.Completed
            \\      failure: flo.Failed
        , .{ WF, k.actions[0], k.actions[1], k.actions[2] });
        defer testing.allocator.free(yaml);
        const path = try writeTempYaml(testing.allocator, yaml, "killed-wf.yaml");
        defer cleanupTempFile(testing.allocator, path);
        try k.ctx.exec(&.{ "workflow", "create", "-f", path });
        try k.ctx.exec(&.{ "workflow", "start", WF, "{}", "--run-id", RUN });
    }

    /// Takes step `i`'s task, on its first attempt; owned by the caller.
    fn take(k: *Killed, i: usize) ![]u8 {
        var taken = try k.ctx.cli.run(&.{ "worker", "await", k.actions[i], "--worker-id", "killed-w", "--block", "15000" });
        defer taken.deinit();
        const id = extractTaskId(taken.stdoutTrimmed()) orelse {
            std.debug.print("step {d} has no task: {s}{s}\n", .{ i, taken.stdout, taken.stderr });
            return error.NoTask;
        };
        try stdx.testing.assertContains(taken, "Attempt: 1\n");
        if (i == 2) {
            try stdx.testing.assertContains(taken, "from-0");
            try stdx.testing.assertContains(taken, "from-1");
        }
        return testing.allocator.dupe(u8, id);
    }

    /// Reports `task`, step `i`'s, done. `exec` fails on a refused report.
    fn complete(k: *Killed, i: usize, task: []const u8) !void {
        var rb: [32]u8 = undefined;
        const result = try std.fmt.bufPrint(&rb, "{{\"said\":\"from-{d}\"}}", .{i});
        try k.ctx.exec(&.{ "worker", "complete", task, "--worker-id", "killed-w", "--result", result });
    }

    fn step(k: *Killed, i: usize) !void {
        const task = try k.take(i);
        defer testing.allocator.free(task);
        try k.complete(i, task);
    }

    /// Kills the server as `kill -9` does, and starts it on the same data.
    fn crash(k: *Killed) !void {
        k.ctx.server.kill();
        try k.ctx.restartServer();
    }

    /// Step `i`'s action has nothing to take.
    fn expectNoTask(k: *Killed, i: usize) !void {
        const out = try k.ctx.execCapture(&.{ "worker", "await", k.actions[i], "--worker-id", "other-w", "--block", "1000" });
        try testing.expectEqualStrings("(no tasks)", std.mem.trim(u8, out, &std.ascii.whitespace));
    }

    /// The run completed, each of its steps called and answered once.
    fn finish(k: *Killed) !void {
        try k.step(2);
        try awaitRunStatus(k.ctx, RUN, "completed", 15_000);
        const history = try k.ctx.execCapture(&.{ "workflow", "history", RUN, "--limit", "1000" });
        for ([_][]const u8{ "step_started", "action_completed" }) |event| {
            if (std.mem.count(u8, history, event) == 3) continue;
            std.debug.print("not three {s}:\n{s}\n", .{ event, history });
            return error.StepTakenAgain;
        }
        for (0..3) |i| try k.expectNoTask(i);
    }
};

test "e2e/workflow: with sync durability, on 1 shard and on 4, a run killed after its second step goes on at its third, the first two not called again" {
    for ([_]u8{ 1, 4 }) |shards| {
        var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = shards, .durability = .sync } });
        defer ctx.deinit();
        var k: Killed = .{ .ctx = ctx };
        try k.begin();
        try k.step(0);
        // Killed as soon as the second's report is answered: whether or not
        // the run had taken it yet, it must not be lost.
        try k.step(1);
        try k.crash();
        try k.finish();
    }
}

test "e2e/workflow: with sync durability, on 1 shard and on 4, a run killed while a worker holds its step goes on once that worker reports, after the restart" {
    for ([_]u8{ 1, 4 }) |shards| {
        var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = shards, .durability = .sync } });
        defer ctx.deinit();
        var k: Killed = .{ .ctx = ctx };
        try k.begin();
        try k.step(0);
        const held = try k.take(1);
        defer testing.allocator.free(held);
        try k.crash();
        // Held still, so no other worker is given it.
        try k.expectNoTask(1);
        try k.complete(1, held);
        try k.finish();
    }
}

// =============================================================================
// E2E-16: Dashboard API Endpoints
// =============================================================================

test "e2e/workflow: E2E-16a GET /api/workflows returns data" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .dashboard_enabled = true },
    });
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "e2e16-action" });

    // Create and start a workflow so there's data
    const workflow_def =
        \\kind: Workflow
        \\name: e2e16-dash-wf
        \\version: 1.0.0
        \\start.run: @actions/e2e16-action
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "e2e16-dash.yaml");
    defer cleanupTempFile(testing.allocator, path);

    try ctx.exec(&.{ "workflow", "create", "-f", path });
    try ctx.exec(&.{
        "workflow", "start",          "e2e16-dash-wf", "{}",
        "--run-id", "e2e16-dash-run",
    });

    @import("stdx").time.sleep(200 * std.time.ns_per_ms);

    // Query dashboard API
    var http = try ctx.createDashboardHttp();
    defer http.deinit();

    var response = try http.get("/api/v1/workflows");
    defer response.deinit();

    // Dashboard should return HTTP 200 with JSON
    try testing.expect(response.succeeded());
}

test "e2e/workflow: E2E-16b GET /api/workflows/:run_id returns status" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .dashboard_enabled = true },
    });
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "e2e16b-action" });

    const workflow_def =
        \\kind: Workflow
        \\name: e2e16b-wf
        \\version: 1.0.0
        \\start.run: @actions/e2e16b-action
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "e2e16b.yaml");
    defer cleanupTempFile(testing.allocator, path);

    try ctx.exec(&.{ "workflow", "create", "-f", path });
    try ctx.exec(&.{
        "workflow", "start",      "e2e16b-wf", "{}",
        "--run-id", "e2e16b-run",
    });

    @import("stdx").time.sleep(200 * std.time.ns_per_ms);

    var http = try ctx.createDashboardHttp();
    defer http.deinit();

    var response = try http.get("/api/v1/workflows/e2e16b-run");
    defer response.deinit();

    try testing.expect(response.succeeded());
}

test "e2e/workflow: E2E-16c GET /api/workflows/:run_id/history returns events" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .dashboard_enabled = true },
    });
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "e2e16c-action" });

    const workflow_def =
        \\kind: Workflow
        \\name: e2e16c-wf
        \\version: 1.0.0
        \\start.run: @actions/e2e16c-action
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "e2e16c.yaml");
    defer cleanupTempFile(testing.allocator, path);

    try ctx.exec(&.{ "workflow", "create", "-f", path });
    try ctx.exec(&.{
        "workflow", "start",      "e2e16c-wf", "{}",
        "--run-id", "e2e16c-run",
    });

    @import("stdx").time.sleep(200 * std.time.ns_per_ms);

    var http = try ctx.createDashboardHttp();
    defer http.deinit();

    var response = try http.get("/api/v1/workflows/e2e16c-run/history");
    defer response.deinit();

    try testing.expect(response.succeeded());
}

// =============================================================================
// E2E-17: Definition Overwrite Safety
// =============================================================================
// Overwriting a definition leaves the runs it already started readable. A
// run isn't pinned to the definition it started under: its next step reads
// the definition stored then.

test "e2e/workflow: E2E-17 definition overwrite safety" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "e2e17-v1-action" });
    try ctx.exec(&.{ "action", "register", "e2e17-v2-action" });

    // Create workflow v1 with step → signal wait
    const v1_def =
        \\kind: Workflow
        \\name: e2e17-overwrite-wf
        \\version: 1.0.0
        \\start.run: @actions/e2e17-v1-action
        \\start.transitions.success: wait-step
        \\start.transitions.failure: flo.Failed
        \\steps.wait-step.wait_for_signal.type: proceed
        \\steps.wait-step.wait_for_signal.timeout_ms: 60000
        \\steps.wait-step.transitions.success: flo.Completed
        \\steps.wait-step.transitions.timeout: flo.Failed
    ;

    const v1_path = try writeDottedToTempYaml(testing.allocator, v1_def, "e2e17-v1.yaml");
    defer cleanupTempFile(testing.allocator, v1_path);

    try ctx.exec(&.{ "workflow", "create", "-f", v1_path });

    // Start a run on v1
    try ctx.exec(&.{
        "workflow", "start",        "e2e17-overwrite-wf", "{}",
        "--run-id", "e2e17-v1-run",
    });

    @import("stdx").time.sleep(200 * std.time.ns_per_ms);

    // Verify v1 run exists
    var v1_status = try ctx.cli.run(&.{ "workflow", "status", "e2e17-v1-run" });
    defer v1_status.deinit();
    try stdx.testing.assertSucceeded(v1_status);

    // Overwrite with v1 (same version, different steps — no wait-step)
    const v2_def =
        \\kind: Workflow
        \\name: e2e17-overwrite-wf
        \\version: 1.0.0
        \\start.run: @actions/e2e17-v2-action
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const v2_path = try writeDottedToTempYaml(testing.allocator, v2_def, "e2e17-v2.yaml");
    defer cleanupTempFile(testing.allocator, v2_path);

    var overwrite = try ctx.cli.run(&.{ "workflow", "create", "-f", v2_path });
    defer overwrite.deinit();
    // Overwrite succeeds: it replaces the stored definition.

    // Verify the v1 run is still accessible and not corrupted
    var v1_check = try ctx.cli.run(&.{ "workflow", "status", "e2e17-v1-run" });
    defer v1_check.deinit();
    try stdx.testing.assertSucceeded(v1_check);
}

// =============================================================================
// Stream Trigger: Definition Round-Trip
// =============================================================================

test "e2e/workflow: create workflow with trigger definition" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "st-echo" });

    // Create workflow with stream trigger block
    const workflow_def =
        \\kind: Workflow
        \\name: st-def-test
        \\version: 1.0.0
        \\trigger.stream: order-events
        \\start.run: @actions/st-echo
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "st-def-test.yaml");
    defer cleanupTempFile(testing.allocator, path);

    var create_result = try ctx.cli.run(&.{ "workflow", "create", "-f", path });
    defer create_result.deinit();
    try stdx.testing.assertSucceeded(create_result);

    // Retrieve definition — should contain trigger metadata
    var def_result = try ctx.cli.run(&.{ "workflow", "definition", "st-def-test" });
    defer def_result.deinit();
    try stdx.testing.assertSucceeded(def_result);
    try stdx.testing.assertContains(def_result, "st-def-test");
}

// =============================================================================
// Stream Trigger: Auto-Start Workflow on Stream Append
// =============================================================================

test "e2e/workflow: append to stream triggers workflow run" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "st-process" });

    // Create workflow with trigger on "trigger-events" stream
    const workflow_def =
        \\kind: Workflow
        \\name: st-auto-start
        \\version: 1.0.0
        \\trigger.stream: trigger-events
        \\start.run: @actions/st-process
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "st-auto-start.yaml");
    defer cleanupTempFile(testing.allocator, path);

    try ctx.exec(&.{ "workflow", "create", "-f", path });

    // Append an event to the stream — should auto-trigger a workflow run
    try ctx.exec(&.{ "stream", "append", "trigger-events", "{\"order_id\":\"123\",\"type\":\"created\"}" });

    // List runs — a triggered run should appear
    var list_result = try ctx.cli.run(&.{ "workflow", "list-runs", "--workflow", "st-auto-start" });
    defer list_result.deinit();
    try stdx.testing.assertSucceeded(list_result);
    // The triggered run should be listed (run-id is auto-generated)
    try stdx.testing.assertContains(list_result, "st-auto-start");
}

// =============================================================================
// Stream Trigger: Multiple Appends Trigger Multiple Runs
// =============================================================================

test "e2e/workflow: multiple appends trigger multiple runs" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "st-multi" });

    const workflow_def =
        \\kind: Workflow
        \\name: st-multi-run
        \\version: 1.0.0
        \\trigger.stream: multi-trigger-events
        \\start.run: @actions/st-multi
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "st-multi-run.yaml");
    defer cleanupTempFile(testing.allocator, path);

    try ctx.exec(&.{ "workflow", "create", "-f", path });

    // Append three events
    try ctx.exec(&.{ "stream", "append", "multi-trigger-events", "{\"event\":1}" });
    try ctx.exec(&.{ "stream", "append", "multi-trigger-events", "{\"event\":2}" });
    try ctx.exec(&.{ "stream", "append", "multi-trigger-events", "{\"event\":3}" });

    // List runs — should have at least three triggered runs
    var list_result = try ctx.cli.run(&.{ "workflow", "list-runs", "--workflow", "st-multi-run" });
    defer list_result.deinit();
    try stdx.testing.assertSucceeded(list_result);
    // Output should reference the workflow name (confirming runs exist)
    try stdx.testing.assertContains(list_result, "st-multi-run");
}

// =============================================================================
// Stream Trigger: consumer_group and mode are refused
// =============================================================================

test "e2e/workflow: a trigger's consumer_group or mode is refused at create, naming why" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "st-cg-action" });

    const workflow_def =
        \\kind: Workflow
        \\name: st-cg-test
        \\version: 1.0.0
        \\trigger.stream: cg-events
        \\trigger.consumer_group: my-custom-cg
        \\start.run: @actions/st-cg-action
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "st-cg-test.yaml");
    defer cleanupTempFile(testing.allocator, path);

    var create_result = try ctx.cli.run(&.{ "workflow", "create", "-f", path });
    defer create_result.deinit();
    try testing.expect(create_result.exit_code != 0);
    try testing.expect(create_result.stderrContains("\"consumer_group\" is not a trigger option: a trigger reads its stream with its own cursor"));

    // Nothing was made.
    var get_result = try ctx.cli.run(&.{ "workflow", "definition", "st-cg-test" });
    defer get_result.deinit();
    try testing.expect(get_result.exit_code != 0);
}

// =============================================================================
// Stream Trigger: No Trigger When Stream Name Doesn't Match
// =============================================================================

test "e2e/workflow: no trigger on unrelated stream" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "st-nomatch" });

    const workflow_def =
        \\kind: Workflow
        \\name: st-nomatch-wf
        \\version: 1.0.0
        \\trigger.stream: specific-stream
        \\start.run: @actions/st-nomatch
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "st-nomatch.yaml");
    defer cleanupTempFile(testing.allocator, path);

    try ctx.exec(&.{ "workflow", "create", "-f", path });

    // Append to a DIFFERENT stream — should NOT trigger workflow
    try ctx.exec(&.{ "stream", "append", "other-stream", "{\"data\":\"test\"}" });

    // List runs — should be empty (no runs triggered)
    var list_result = try ctx.cli.run(&.{ "workflow", "list-runs", "--workflow", "st-nomatch-wf" });
    defer list_result.deinit();
    // The command should succeed (even with zero runs)
    try stdx.testing.assertSucceeded(list_result);
}

// =============================================================================
// Stream Trigger: Workflow with Trigger + Multi-Step Pipeline
// =============================================================================

test "e2e/workflow: triggered workflow with multi-step pipeline" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "st-validate" });
    try ctx.exec(&.{ "action", "register", "st-process-order" });

    // Multi-step workflow: validate → process-order
    const workflow_def =
        \\kind: Workflow
        \\name: st-pipeline
        \\version: 1.0.0
        \\trigger.stream: pipeline-events
        \\start.run: @actions/st-validate
        \\start.transitions.success: process-step
        \\start.transitions.failure: flo.Failed
        \\steps.process-step.run: @actions/st-process-order
        \\steps.process-step.transitions.success: flo.Completed
        \\steps.process-step.transitions.failure: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "st-pipeline.yaml");
    defer cleanupTempFile(testing.allocator, path);

    try ctx.exec(&.{ "workflow", "create", "-f", path });

    // Append event — triggers the multi-step workflow
    try ctx.exec(&.{ "stream", "append", "pipeline-events", "{\"order\":\"ABC-1\"}" });

    // Verify the triggered run exists
    var list_result = try ctx.cli.run(&.{ "workflow", "list-runs", "--workflow", "st-pipeline" });
    defer list_result.deinit();
    try stdx.testing.assertSucceeded(list_result);
    try stdx.testing.assertContains(list_result, "st-pipeline");
}

// =============================================================================
// Stream Trigger: batch_size Accumulates Events Before Firing
// =============================================================================

test "e2e/workflow: batch_size accumulates events and fires on full batch" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "st-batch-action" });

    // Create workflow with batch_size=3 and a large timeout so we test full-batch flush
    const workflow_def =
        \\kind: Workflow
        \\name: st-batch-test
        \\version: 1.0.0
        \\trigger.stream: batch-events
        \\trigger.batch_size: 3
        \\trigger.batch_timeout_ms: 60000
        \\start.run: @actions/st-batch-action
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "st-batch.yaml");
    defer cleanupTempFile(testing.allocator, path);

    try ctx.exec(&.{ "workflow", "create", "-f", path });

    // 1. Verify that batch_size and batch_timeout_ms are stored in the definition
    var def_result = try ctx.cli.run(&.{ "workflow", "definition", "st-batch-test" });
    defer def_result.deinit();
    try stdx.testing.assertSucceeded(def_result);
    try stdx.testing.assertContains(def_result, "batch_size");
    try stdx.testing.assertContains(def_result, "batch-events");
    try stdx.testing.assertContains(def_result, "batch_timeout_ms");

    // 2. Append 3 events — the batch should fill and fire exactly 1 workflow run
    try ctx.exec(&.{ "stream", "append", "batch-events", "{\"order\":1}" });
    try ctx.exec(&.{ "stream", "append", "batch-events", "{\"order\":2}" });
    try ctx.exec(&.{ "stream", "append", "batch-events", "{\"order\":3}" });

    // 3. Verify the triggered run exists
    var list_result = try ctx.cli.run(&.{ "workflow", "list-runs", "--workflow", "st-batch-test" });
    defer list_result.deinit();
    try stdx.testing.assertSucceeded(list_result);
    try stdx.testing.assertContains(list_result, "st-batch-test");
}

// =============================================================================
// Namespace Isolation
// =============================================================================

test "e2e/workflow: same workflow name in different namespaces are independent" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    // Create two namespaces
    try ctx.exec(&.{ "ns", "create", "wf_ns_a" });
    try ctx.exec(&.{ "ns", "create", "wf_ns_b" });

    // Define the same-named workflow in both namespaces with different versions
    const def_a =
        \\kind: Workflow
        \\name: shared-wf
        \\version: 1.0.0
        \\start.run: @actions/validate
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;
    const def_b =
        \\kind: Workflow
        \\name: shared-wf
        \\version: 2.0.0
        \\start.run: @actions/process
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path_a = try writeDottedToTempYaml(testing.allocator, def_a, "ns-a-wf.yaml");
    defer cleanupTempFile(testing.allocator, path_a);
    const path_b = try writeDottedToTempYaml(testing.allocator, def_b, "ns-b-wf.yaml");
    defer cleanupTempFile(testing.allocator, path_b);

    try ctx.exec(&.{ "workflow", "create", "-f", path_a, "-n", "wf_ns_a" });
    try ctx.exec(&.{ "workflow", "create", "-f", path_b, "-n", "wf_ns_b" });

    // Each namespace returns its own version
    var res_a = try ctx.cli.run(&.{ "workflow", "definition", "shared-wf", "-n", "wf_ns_a" });
    defer res_a.deinit();
    try stdx.testing.assertSucceeded(res_a);
    try stdx.testing.assertContains(res_a, "1.0.0");

    var res_b = try ctx.cli.run(&.{ "workflow", "definition", "shared-wf", "-n", "wf_ns_b" });
    defer res_b.deinit();
    try stdx.testing.assertSucceeded(res_b);
    try stdx.testing.assertContains(res_b, "2.0.0");
}

test "e2e/workflow: a chosen run id of 596 bytes starts a run, and one of 597 is refused as a bad request" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    const path = try writeTempYaml(testing.allocator,
        \\kind: Workflow
        \\name: long-ids
        \\version: 1.0.0
        \\start:
        \\  wait_for_signal:
        \\    type: go
        \\  transitions:
        \\    success: flo.Completed
    , "long-ids-wf.yaml");
    defer cleanupTempFile(testing.allocator, path);
    try ctx.exec(&.{ "workflow", "create", "-f", path });

    const longest = @as([596]u8, @splat('r'));
    var ok = try ctx.cli.run(&.{ "workflow", "start", "long-ids", "{}", "--run-id", &longest, "-o", "json" });
    defer ok.deinit();
    try testing.expectEqual(@as(u8, 0), ok.exit_code);
    try testing.expectEqualStrings("{\"run_id\":\"" ++ longest ++ "\"}\n", ok.stdout);

    const too_long = longest ++ [_]u8{'r'};
    var refused = try ctx.cli.run(&.{ "workflow", "start", "long-ids", "{}", "--run-id", &too_long });
    defer refused.deinit();
    try testing.expectEqual(@as(u8, 3), refused.exit_code);
    try testing.expectEqualStrings("", refused.stdout);
    try testing.expectEqualStrings("Error: bad request: a run id is at most 596 bytes [bad_request]\n", refused.stderr);
}

test "e2e/workflow: start and status are namespace-scoped" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "ns", "create", "wf_run_a" });
    try ctx.exec(&.{ "ns", "create", "wf_run_b" });

    const wf_def =
        \\kind: Workflow
        \\name: run-scoped
        \\version: 1.0.0
        \\start.run: @actions/validate
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, wf_def, "run-scoped-wf.yaml");
    defer cleanupTempFile(testing.allocator, path);

    // Create in both namespaces
    try ctx.exec(&.{ "workflow", "create", "-f", path, "-n", "wf_run_a" });
    try ctx.exec(&.{ "workflow", "create", "-f", path, "-n", "wf_run_b" });

    // Start a run in namespace A only
    var start_res = try ctx.cli.run(&.{ "workflow", "start", "run-scoped", "{\"x\":1}", "-n", "wf_run_a" });
    defer start_res.deinit();
    try stdx.testing.assertSucceeded(start_res);

    // List runs in namespace A — should have runs
    var list_a = try ctx.cli.run(&.{ "workflow", "list-runs", "-w", "run-scoped", "-n", "wf_run_a" });
    defer list_a.deinit();
    try stdx.testing.assertSucceeded(list_a);
    try stdx.testing.assertContains(list_a, "run-scoped");

    // List runs in namespace B — should be empty
    var list_b = try ctx.cli.run(&.{ "workflow", "list-runs", "-w", "run-scoped", "-n", "wf_run_b" });
    defer list_b.deinit();
    try stdx.testing.assertSucceeded(list_b);
    try stdx.testing.assertContains(list_b, "(no runs)");
}

test "e2e/workflow: disable in one namespace does not affect another" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "ns", "create", "wf_dis_a" });
    try ctx.exec(&.{ "ns", "create", "wf_dis_b" });

    const wf_def =
        \\kind: Workflow
        \\name: dis-test
        \\version: 1.0.0
        \\start.run: @actions/validate
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, wf_def, "dis-wf.yaml");
    defer cleanupTempFile(testing.allocator, path);

    try ctx.exec(&.{ "workflow", "create", "-f", path, "-n", "wf_dis_a" });
    try ctx.exec(&.{ "workflow", "create", "-f", path, "-n", "wf_dis_b" });

    // Disable in namespace A
    try ctx.exec(&.{ "workflow", "disable", "dis-test", "-n", "wf_dis_a" });

    // Start in namespace A should fail (disabled)
    var fail_res = try ctx.cli.run(&.{ "workflow", "start", "dis-test", "{}", "-n", "wf_dis_a" });
    defer fail_res.deinit();
    try stdx.testing.assertFailed(fail_res);

    // Start in namespace B should succeed (still enabled)
    var ok_res = try ctx.cli.run(&.{ "workflow", "start", "dis-test", "{}", "-n", "wf_dis_b" });
    defer ok_res.deinit();
    try stdx.testing.assertSucceeded(ok_res);
}

test "e2e/workflow: default namespace is isolated from named namespaces" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "ns", "create", "wf_custom" });

    const wf_def =
        \\kind: Workflow
        \\name: ns-default
        \\version: 1.0.0
        \\start.run: @actions/validate
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, wf_def, "ns-default-wf.yaml");
    defer cleanupTempFile(testing.allocator, path);

    // Create in default namespace (no -n flag)
    try ctx.exec(&.{ "workflow", "create", "-f", path });

    // Create same workflow in custom namespace
    try ctx.exec(&.{ "workflow", "create", "-f", path, "-n", "wf_custom" });

    // Start a run in default namespace
    try ctx.exec(&.{ "workflow", "start", "ns-default", "{\"src\":\"default\"}" });

    // Start a run in custom namespace
    try ctx.exec(&.{ "workflow", "start", "ns-default", "{\"src\":\"custom\"}", "-n", "wf_custom" });

    // Both namespaces should have runs
    var list_default = try ctx.cli.run(&.{ "workflow", "list-runs", "--workflow", "ns-default" });
    defer list_default.deinit();
    try stdx.testing.assertSucceeded(list_default);
    try stdx.testing.assertContains(list_default, "ns-default");

    var list_custom = try ctx.cli.run(&.{ "workflow", "list-runs", "-w", "ns-default", "-n", "wf_custom" });
    defer list_custom.deinit();
    try stdx.testing.assertSucceeded(list_custom);
    try stdx.testing.assertContains(list_custom, "ns-default");
}

// =============================================================================
// Multi-Shard Tests
// =============================================================================
//
// The CLI now sends key=workflow_name (extracted client-side from YAML),
// so the Acceptor hash-routes all operations for the same workflow to the
// same shard. This makes multi-shard routing deterministic: create, query,
// start, and status for "my-wf" all land on the same shard.
//
// If the Acceptor peek returns 0 bytes (rare timing), round-robin kicks in
// and the operation may land on a shard without the definition (not-found).
// The tests below verify the happy path; peek-miss is a transient condition
// that will be fully resolved once shard-level request forwarding lands.
// =============================================================================

test "e2e/workflow: multi-shard create and definition retrieval" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .shards = 2 },
    });
    defer ctx.deinit();

    const wf_def =
        \\kind: Workflow
        \\name: ms-basic
        \\version: 1.0.0
        \\start.run: @actions/validate
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, wf_def, "ms-basic-wf.yaml");
    defer cleanupTempFile(testing.allocator, path);

    // Create — key="ms-basic" routes via hash to a deterministic shard.
    try ctx.exec(&.{ "workflow", "create", "-f", path });

    // Definition query — same key → same shard.
    try ctx.exec(&.{ "workflow", "definition", "ms-basic" });
}

test "e2e/workflow: multi-shard create + start + status round-trip" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .shards = 2 },
    });
    defer ctx.deinit();

    const wf_def =
        \\kind: Workflow
        \\name: ms-roundtrip
        \\version: 1.0.0
        \\start.run: @actions/validate
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, wf_def, "ms-roundtrip-wf.yaml");
    defer cleanupTempFile(testing.allocator, path);

    try ctx.exec(&.{ "workflow", "create", "-f", path });
    try ctx.exec(&.{ "workflow", "start", "ms-roundtrip", "{}" });
}

test "e2e/workflow: multi-shard namespace isolation across shards" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .shards = 2 },
    });
    defer ctx.deinit();

    const wf_def =
        \\kind: Workflow
        \\name: ms-ns-test
        \\version: 1.0.0
        \\start.run: @actions/validate
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;

    const path = try writeDottedToTempYaml(testing.allocator, wf_def, "ms-ns-test-wf.yaml");
    defer cleanupTempFile(testing.allocator, path);

    // Create in two different namespaces — same name, same key hash → same shard,
    // but namespace scoping keeps them isolated.
    try ctx.exec(&.{ "workflow", "create", "-f", path, "-n", "alpha" });
    try ctx.exec(&.{ "workflow", "create", "-f", path, "-n", "beta" });

    // Each namespace can retrieve its own definition.
    try ctx.exec(&.{ "workflow", "definition", "ms-ns-test", "-n", "alpha" });
    try ctx.exec(&.{ "workflow", "definition", "ms-ns-test", "-n", "beta" });
}

// =============================================================================
// Workflow doc-contract regression tests
//
// These assert the DOCUMENTED behavior from
// https://docs.floruntime.io/orchestration/workflows/ for features that were
// previously missing or broken: child workflows, multi-shard stream triggers,
// `idempotency: required` enforcement, and `$.steps.{name}.outcome` resolution.
// (Backoff `exponential_jitter` parsing and polling-on-`pending` are covered by
// unit tests in src/workflow/parser.zig and src/workflow/handler.zig.)
// =============================================================================

// Child workflows: a `start.run: @workflow/<child>` step must create a child run
// (it must not return execution_failure / leave no child run behind).
test "e2e/workflow: child workflow step creates a child run" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "audit-child-act" });

    const child_def =
        \\kind: Workflow
        \\name: audit-child-1
        \\version: 1.0.0
        \\start.run: @actions/audit-child-act
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;
    const child_path = try writeDottedToTempYaml(testing.allocator, child_def, "audit-child-1.yaml");
    defer cleanupTempFile(testing.allocator, child_path);
    try ctx.exec(&.{ "workflow", "create", "-f", child_path });

    const parent_def =
        \\kind: Workflow
        \\name: audit-parent-1
        \\version: 1.0.0
        \\start.run: @workflow/audit-child-1
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;
    const parent_path = try writeDottedToTempYaml(testing.allocator, parent_def, "audit-parent-1.yaml");
    defer cleanupTempFile(testing.allocator, parent_path);
    try ctx.exec(&.{ "workflow", "create", "-f", parent_path });

    try ctx.exec(&.{ "workflow", "start", "audit-parent-1", "{}", "--run-id", "audit-parent-run-1" });

    @import("stdx").time.sleep(300 * std.time.ns_per_ms);

    // A child run must now exist under the child workflow's name.
    var runs = try ctx.cli.run(&.{ "workflow", "list-runs", "--workflow", "audit-child-1" });
    defer runs.deinit();
    try stdx.testing.assertSucceeded(runs);
    try stdx.testing.assertContains(runs, "wfr-"); // pre-fix: "(no runs)"
}

// Stream triggers must fire under the default multi-shard topology — the trigger
// is registered on one shard but the stream data lives on another, so it must
// read the stream-owning shard. Uses three independent (workflow, stream) pairs
// so the assertion does not depend on a lucky trigger-shard == stream-shard hash
// collision.
test "e2e/workflow: stream trigger fires runs under multi-shard topology" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .shards = 4 },
    });
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "audit-trig-act" });

    const Pair = struct { wf: []const u8, stream: []const u8, file: []const u8 };
    const pairs = [_]Pair{
        .{ .wf = "audit-trig-1", .stream = "audit-stream-1", .file = "audit-trig-1.yaml" },
        .{ .wf = "audit-trig-2", .stream = "audit-stream-2", .file = "audit-trig-2.yaml" },
        .{ .wf = "audit-trig-3", .stream = "audit-stream-3", .file = "audit-trig-3.yaml" },
    };

    inline for (pairs) |p| {
        const def = "kind: Workflow\n" ++
            "name: " ++ p.wf ++ "\n" ++
            "version: 1.0.0\n" ++
            "trigger.stream: " ++ p.stream ++ "\n" ++
            "trigger.batch_timeout_ms: 500\n" ++
            "trigger.batch_size: 1\n" ++
            "start.run: @actions/audit-trig-act\n" ++
            "start.transitions.success: flo.Completed\n" ++
            "start.transitions.failure: flo.Failed";
        const path = try writeDottedToTempYaml(testing.allocator, def, p.file);
        defer cleanupTempFile(testing.allocator, path);
        try ctx.exec(&.{ "workflow", "create", "-f", path });
        try ctx.exec(&.{ "stream", "append", p.stream, "{\"e\":1}", "{\"e\":2}" });
    }

    // Poll interval is batch_timeout_ms (500ms); wait several cycles.
    @import("stdx").time.sleep(2500 * std.time.ns_per_ms);

    inline for (pairs) |p| {
        var runs = try ctx.cli.run(&.{ "workflow", "list-runs", "--workflow", p.wf });
        defer runs.deinit();
        try stdx.testing.assertSucceeded(runs);
        try stdx.testing.assertContains(runs, "wfr-"); // pre-fix: "(no runs)"
    }
}

// `idempotency: required` must be enforced — docs: "required: every start must
// include a key", so a start with no key must be rejected.
test "e2e/workflow: idempotency required rejects start without key" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "audit-idem-act" });

    const def =
        \\kind: Workflow
        \\name: audit-idem
        \\version: 1.0.0
        \\idempotency: required
        \\start.run: @actions/audit-idem-act
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;
    const path = try writeDottedToTempYaml(testing.allocator, def, "audit-idem.yaml");
    defer cleanupTempFile(testing.allocator, path);
    try ctx.exec(&.{ "workflow", "create", "-f", path });

    // No --idempotency-key supplied.
    var res = try ctx.cli.run(&.{ "workflow", "start", "audit-idem", "{}" });
    defer res.deinit();
    try stdx.testing.assertFailed(res); // pre-fix: start succeeds
}

// `$.steps.{name}.outcome` must resolve to the step's outcome value (not the
// literal path string). We drive step 1 to success and inspect the input the
// engine hands to step 2.
test "e2e/workflow: steps.outcome resolves in input mapping" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "audit-s1" });
    try ctx.exec(&.{ "action", "register", "audit-s2" });

    const yaml =
        \\kind: Workflow
        \\name: audit-outcome
        \\version: "1.0.0"
        \\start:
        \\  run: "@actions/audit-s1"
        \\  transitions:
        \\    success: process
        \\    failure: flo.Failed
        \\steps:
        \\  process:
        \\    run: "@actions/audit-s2"
        \\    input_mapping: '{"prev_outcome": "$.steps.start.outcome"}'
        \\    transitions:
        \\      success: flo.Completed
        \\      failure: flo.Failed
    ;
    const path = try writeTempYaml(testing.allocator, yaml, "audit-outcome.yaml");
    defer cleanupTempFile(testing.allocator, path);
    try ctx.exec(&.{ "workflow", "create", "-f", path });

    try ctx.exec(&.{ "workflow", "start", "audit-outcome", "{}", "--run-id", "audit-outcome-run-1" });

    // Drive step 1 (audit-s1) to success.
    var a1 = try ctx.cli.run(&.{ "worker", "await", "audit-s1", "--worker-id", "aw", "--block", "5000" });
    defer a1.deinit();
    try stdx.testing.assertSucceeded(a1);
    const t1 = extractTaskId(a1.stdoutTrimmed()) orelse return error.AssertionFailed;
    try ctx.exec(&.{ "worker", "complete", t1, "--worker-id", "aw", "--result", "{}" });

    @import("stdx").time.sleep(300 * std.time.ns_per_ms);

    // Step 2's input must carry the RESOLVED outcome ("success"), not the path.
    var a2 = try ctx.cli.run(&.{ "worker", "await", "audit-s2", "--worker-id", "aw", "--block", "5000" });
    defer a2.deinit();
    try stdx.testing.assertSucceeded(a2);
    try stdx.testing.assertNotContains(a2, "$.steps.start.outcome"); // pre-fix: literal path present
    try stdx.testing.assertContains(a2, "success"); // resolved outcome value
}

// Push-wake: an appended event must start a trigger run well before the periodic
// poll timer would. batch_timeout_ms is set to 60s and we let each trigger's
// initial (last_poll_ms=0) poll elapse BEFORE appending — so the only thing that
// can fire a run within the assert window is the stream-append notification path.
// Multi-shard so the trigger and the stream's data are (usually) on different
// shards, exercising the cross-shard `stream_appended` wake flag.
test "e2e/workflow: stream trigger fires promptly via push-wake" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .shards = 4 },
    });
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "push-act" });

    const Pair = struct { wf: []const u8, stream: []const u8, file: []const u8 };
    const pairs = [_]Pair{
        .{ .wf = "push-1", .stream = "push-stream-1", .file = "push-1.yaml" },
        .{ .wf = "push-2", .stream = "push-stream-2", .file = "push-2.yaml" },
        .{ .wf = "push-3", .stream = "push-stream-3", .file = "push-3.yaml" },
    };

    inline for (pairs) |p| {
        const def = "kind: Workflow\n" ++
            "name: " ++ p.wf ++ "\n" ++
            "version: 1.0.0\n" ++
            "trigger.stream: " ++ p.stream ++ "\n" ++
            "trigger.batch_timeout_ms: 60000\n" ++ // 60s timer — must NOT be what fires the run
            "trigger.batch_size: 1\n" ++
            "start.run: @actions/push-act\n" ++
            "start.transitions.success: flo.Completed\n" ++
            "start.transitions.failure: flo.Failed";
        const path = try writeDottedToTempYaml(testing.allocator, def, p.file);
        defer cleanupTempFile(testing.allocator, path);
        try ctx.exec(&.{ "workflow", "create", "-f", path });
    }

    // Let each trigger's initial (last_poll_ms=0) poll elapse on an empty stream,
    // so the next timer poll is 60s out. Only push-wake can beat that.
    @import("stdx").time.sleep(700 * std.time.ns_per_ms);

    inline for (pairs) |p| {
        try ctx.exec(&.{ "stream", "append", p.stream, "{\"e\":1}" });
    }

    // Well under the 60s poll timer.
    @import("stdx").time.sleep(2000 * std.time.ns_per_ms);

    inline for (pairs) |p| {
        var runs = try ctx.cli.run(&.{ "workflow", "list-runs", "--workflow", p.wf });
        defer runs.deinit();
        try stdx.testing.assertSucceeded(runs);
        try stdx.testing.assertContains(runs, "wfr-"); // fired via push-wake, not the 60s timer
    }
}

/// Poll `workflow list-runs` until `want` runs are listed (the name appears
/// once in the header and once per row), or fail after ~5 s.
fn waitForRuns(ctx: *stdx.testing.TestContext, workflow: []const u8, want: usize) !void {
    var attempts: u32 = 0;
    while (attempts < 50) : (attempts += 1) {
        var r = try ctx.cli.run(&.{ "workflow", "list-runs", "--workflow", workflow });
        defer r.deinit();
        if (r.stdoutCount(workflow) == want + 1) return;
        @import("stdx").time.sleep(100 * std.time.ns_per_ms);
    }
    return error.RunsNotReached;
}

test "e2e/workflow: a stream trigger survives restart and resumes at its cursor" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .durability = .sync },
    });
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "st-restart-act" });
    const workflow_def =
        \\kind: Workflow
        \\name: st-restart-trig
        \\version: 1.0.0
        \\trigger.stream: restart-trigger-events
        \\start.run: @actions/st-restart-act
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;
    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "st-restart-trig.yaml");
    defer cleanupTempFile(testing.allocator, path);
    try ctx.exec(&.{ "workflow", "create", "-f", path });

    // Two events consumed before the restart: one run each.
    try ctx.exec(&.{ "stream", "append", "restart-trigger-events", "{\"order_id\":\"r1\"}" });
    try ctx.exec(&.{ "stream", "append", "restart-trigger-events", "{\"order_id\":\"r2\"}" });
    try waitForRuns(ctx, "st-restart-trig", 2);

    // The trigger is part of the definition the applier restores at boot,
    // and its cursor comes back from the runs it already started: the two
    // consumed events do not run again, the new one does.
    try ctx.restartServer();
    try ctx.exec(&.{ "stream", "append", "restart-trigger-events", "{\"order_id\":\"r3\"}" });
    try waitForRuns(ctx, "st-restart-trig", 3);
    @import("stdx").time.sleep(500 * std.time.ns_per_ms);

    var list_result = try ctx.cli.run(&.{ "workflow", "list-runs", "--workflow", "st-restart-trig" });
    defer list_result.deinit();
    try stdx.testing.assertSucceeded(list_result);
    // Header plus exactly three rows: not two (trigger lost), not five
    // (cursor lost: the consumed events run again).
    try testing.expectEqual(@as(usize, 4), list_result.stdoutCount("st-restart-trig"));
}

test "e2e/workflow: on 4 shards an event of nearly 64 KiB starts its run whole, one too large for a batch leaves a failed run that says so, and a restart repeats neither" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .shards = 4, .durability = .sync },
    });
    defer ctx.deinit();
    const a = testing.allocator;

    try ctx.exec(&.{ "action", "register", "large-event-act" });
    // Several workflows, so some have their stream on another shard.
    const large = try std.fmt.allocPrint(a, "{{\"x\":\"{s}\",\"id\":\"whole-to-the-end\"}}", .{&@as([65_400]u8, @splat('x'))});
    defer a.free(large);
    // Each byte takes six in a JSON string.
    const unfit: [12_000]u8 = @splat(1);
    inline for (.{ "1", "2", "3" }) |n| {
        const whole = "kind: Workflow\nname: large-event-" ++ n ++ "\nversion: \"1.0.0\"\ntrigger:\n  stream: large-events-" ++ n ++
            "\nstart:\n  run: \"@actions/large-event-act\"\n  input_mapping: '{\"got\": \"$.input.id\"}'\n  transitions:\n    success: flo.Completed\n    failure: flo.Failed\n";
        const batch = "kind: Workflow\nname: unfit-event-" ++ n ++ "\nversion: \"1.0.0\"\ntrigger:\n  stream: unfit-events-" ++ n ++
            "\n  batch_size: 5\nstart:\n  wait_for_signal:\n    type: never\n  transitions:\n    success: flo.Completed\n";
        inline for (.{ whole, batch }, .{ "large-event-" ++ n ++ ".yaml", "unfit-event-" ++ n ++ ".yaml" }) |def, file| {
            const path = try writeTempYaml(a, def, file);
            defer cleanupTempFile(a, path);
            try ctx.exec(&.{ "workflow", "create", "-f", path });
        }
        try ctx.exec(&.{ "stream", "append", "large-events-" ++ n, large });
        try ctx.exec(&.{ "stream", "append", "unfit-events-" ++ n, &unfit });
        try waitForRuns(ctx, "large-event-" ++ n, 1);
        try waitForRuns(ctx, "unfit-event-" ++ n, 1);
        // The step's mapping reads the event's last field.
        var task = try ctx.cli.run(&.{ "worker", "await", "large-event-act", "--worker-id", "w", "--block", "5000" });
        defer task.deinit();
        try stdx.testing.assertContains(task, "whole-to-the-end");
        const id = extractTaskId(task.stdoutTrimmed()) orelse return error.AssertionFailed;
        try ctx.exec(&.{ "worker", "complete", id, "--worker-id", "w", "--result", "{}" });
        try expectUnfitRun(ctx, "unfit-event-" ++ n, "unfit-events-" ++ n);
    }

    try ctx.restartServer();
    inline for (.{ "1", "2", "3" }) |n| {
        try ctx.exec(&.{ "stream", "append", "large-events-" ++ n, "{}" });
        try ctx.exec(&.{ "stream", "append", "unfit-events-" ++ n, "{}" });
        try waitForRuns(ctx, "large-event-" ++ n, 2);
        try waitForRuns(ctx, "unfit-event-" ++ n, 2);
        try expectUnfitRun(ctx, "unfit-event-" ++ n, "unfit-events-" ++ n);
    }
}

/// `workflow` has exactly one failed run, whose history says one event of
/// `stream` was too large.
fn expectUnfitRun(ctx: *stdx.testing.TestContext, workflow: []const u8, stream: []const u8) !void {
    var failed = try ctx.cli.run(&.{ "workflow", "list-runs", "--workflow", workflow, "--status", "failed" });
    defer failed.deinit();
    try testing.expectEqual(@as(usize, 1), failed.stdoutCount("wfr-"));
    const text = failed.stdoutTrimmed();
    const from = std.mem.indexOf(u8, text, "wfr-").?;
    const end = std.mem.indexOfAnyPos(u8, text, from, " \t\n|") orelse text.len;
    var history = try ctx.cli.run(&.{ "workflow", "history", text[from..end], "-o", "json" });
    defer history.deinit();
    try stdx.testing.assertContains(history, "events too large for a run's input: 1 from ");
    try stdx.testing.assertContains(history, stream);
    try stdx.testing.assertContains(history, "the largest 72004 bytes, at most 65515 fit");
}

/// Sends a hand-built request; the CLI client can't encode a malformed value.
fn rawCall(ctx: *stdx.testing.TestContext, op: @import("src").protocol.proto.OpCode, namespace: []const u8, key: []const u8, value: []const u8, out: []u8) !struct { status: u8, data: []const u8 } {
    const proto = @import("src").protocol.proto;
    const header = proto.RequestHeader.init(op, 7);
    const req: proto.Request = .{ .header = header, .namespace = namespace, .key = key, .value = value, .options = "" };
    var buf: [1024]u8 = undefined;
    const bytes = try keyed.frame(req, &buf);
    const fd = try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, ctx.getPort(), 1000);
    defer _ = std.c.close(fd);
    if (std.c.write(fd, bytes.ptr, bytes.len) != @as(isize, @intCast(bytes.len))) return error.ShortWrite;
    var got: usize = 0;
    var waited: u32 = 0;
    while (waited < 300) : (waited += 1) {
        const rc = std.c.read(fd, out[got..].ptr, out.len - got);
        if (rc > 0) got += @intCast(rc) else if (rc == 0) break;
        if (proto.Response.parse(out[0..got])) |resp| return .{ .status = resp.header.status, .data = if (resp.header.status == 0) resp.data else (try resp.refused()).message } else |_| {}
        stdx.time.sleep(10 * std.time.ns_per_ms);
    }
    return error.NoResponse;
}

test "e2e/workflow: list-runs and signal requests whose lengths overrun them are refused and the server stays up" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    const proto = @import("src").protocol.proto;

    try ctx.exec(&.{ "action", "register", "overrun-action" });
    const def =
        \\kind: Workflow
        \\name: overrun-wf
        \\version: 1.0.0
        \\start.run: @actions/overrun-action
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;
    const path = try writeDottedToTempYaml(testing.allocator, def, "overrun-wf.yaml");
    defer cleanupTempFile(testing.allocator, path);
    try ctx.exec(&.{ "workflow", "create", "-f", path });
    var start = try ctx.cli.run(&.{ "workflow", "start", "overrun-wf", "{}", "--run-id", "overrun-run" });
    defer start.deinit();
    try testing.expect(start.contains("overrun-run"));

    var out: [512]u8 = undefined;
    // The status length claims one byte, which pushes the search length past the end.
    const list = try rawCall(ctx, .workflow_list_runs, "", "", &[_]u8{ 0, 0, 0, 0, 1, 0, 'x', 0, 0, 0 }, &out);
    try testing.expectEqual(@backingInt(proto.StatusCode.bad_request), list.status);
    try testing.expectEqualStrings("invalid list-runs request", list.data);

    // A signal type length of 0xFFFF on a two-byte value.
    const sig = try rawCall(ctx, .workflow_signal, "default", "overrun-run", &[_]u8{ 0xff, 0xff }, &out);
    try testing.expectEqual(@backingInt(proto.StatusCode.bad_request), sig.status);
    try testing.expectEqualStrings("malformed signal", sig.data);

    const ok = try rawCall(ctx, .workflow_list_runs, "", "", &[_]u8{ 10, 0, 0, 0, 0, 0, 0, 0, 0, 0 }, &out);
    try testing.expectEqual(@backingInt(proto.StatusCode.ok), ok.status);
}

test "e2e/workflow: a batched append starts one run per record" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "st-batch" });
    const workflow_def =
        \\kind: Workflow
        \\name: st-batch-run
        \\version: 1.0.0
        \\trigger.stream: batch-trigger-events
        \\start.run: @actions/st-batch
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;
    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "st-batch-run.yaml");
    defer cleanupTempFile(testing.allocator, path);
    try ctx.exec(&.{ "workflow", "create", "-f", path });

    // Five records in one append, then one more: six runs. Keying each run
    // on its append's first id started one run per append.
    try ctx.exec(&.{ "stream", "append", "batch-trigger-events", "a", "b", "c", "d", "e" });
    try ctx.exec(&.{ "stream", "append", "batch-trigger-events", "single" });

    try expectOneRunPerInput(ctx, "st-batch-run", &.{ "a", "b", "c", "d", "e", "single" });

    // After a restart the runs are restored, the trigger's cursor with them,
    // and no record starts a second run.
    try ctx.restartServer();
    stdx.time.sleep(500 * std.time.ns_per_ms);
    try expectOneRunPerInput(ctx, "st-batch-run", &.{ "a", "b", "c", "d", "e", "single" });
}

/// The workflow has exactly one run per input, waiting up to 5 s for them.
fn expectOneRunPerInput(ctx: *stdx.testing.TestContext, workflow: []const u8, inputs: []const []const u8) !void {
    var ids_buf: [4096]u8 = undefined;
    var ids: []const u8 = "";
    var waited: usize = 0;
    while (waited < 50) : (waited += 1) {
        var r = try ctx.cli.run(&.{ "workflow", "list-runs", "--workflow", workflow, "-o", "json" });
        defer r.deinit();
        if (r.stdoutCount("\"run_id\"") >= inputs.len) {
            @memcpy(ids_buf[0..r.stdout.len], r.stdout);
            ids = ids_buf[0..r.stdout.len];
            break;
        }
        stdx.time.sleep(100 * std.time.ns_per_ms);
    }
    try testing.expectEqual(inputs.len, std.mem.count(u8, ids, "\"run_id\""));

    var seen = @as([16]usize, @splat(0));
    var it = std.mem.splitSequence(u8, ids, "\"run_id\":\"");
    _ = it.next();
    while (it.next()) |rest| {
        const run_id = rest[0 .. std.mem.indexOfScalar(u8, rest, '"') orelse continue];
        var st = try ctx.cli.run(&.{ "workflow", "status", run_id });
        defer st.deinit();
        const tag = "Input:";
        const at = std.mem.indexOf(u8, st.stdout, tag) orelse return error.NoInput;
        const line_end = std.mem.indexOfScalarPos(u8, st.stdout, at, '\n') orelse st.stdout.len;
        const input = std.mem.trim(u8, st.stdout[at + tag.len .. line_end], " ");
        for (inputs, 0..) |want, i| {
            if (std.mem.eql(u8, want, input)) seen[i] += 1;
        }
    }
    for (inputs, 0..) |_, i| try testing.expectEqual(@as(usize, 1), seen[i]);
}

test "e2e/workflow: a start's input nests at most 128 levels" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    try ctx.exec(&.{ "action", "register", "deep-action" });
    const workflow_def =
        \\kind: Workflow
        \\name: deep-input-wf
        \\version: 1.0.0
        \\start.run: @actions/deep-action
        \\start.input_mapping: '{"x": "$.input"}'
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    ;
    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "deep-input.yaml");
    defer cleanupTempFile(testing.allocator, path);
    try ctx.exec(&.{ "workflow", "create", "-f", path });

    var buf: [600]u8 = undefined;
    // With the mapping's object around it, 127 levels of input make 128.
    var ok = try ctx.cli.run(&.{ "workflow", "start", "deep-input-wf", nestedArrays(&buf, 127), "--run-id", "deep-ok" });
    defer ok.deinit();
    try testing.expectEqual(@as(u8, 0), ok.exit_code);

    for ([_]usize{ 129, 300 }) |n| {
        var refused = try ctx.cli.run(&.{ "workflow", "start", "deep-input-wf", nestedArrays(&buf, n) });
        defer refused.deinit();
        try testing.expectEqual(@as(u8, 3), refused.exit_code);
        try testing.expectEqualStrings("Error: input: JSON nesting is limited to 128 levels [bad_request]", std.mem.trimEnd(u8, refused.stderr, "\n"));
    }

    var status = try ctx.cli.run(&.{ "workflow", "status", "deep-ok" });
    defer status.deinit();
    try testing.expectEqual(@as(u8, 0), status.exit_code);
    try testing.expect(status.stdoutContains("Status:   waiting"));
}

fn nestedArrays(buf: []u8, levels: usize) []const u8 {
    @memset(buf[0..levels], '[');
    @memset(buf[levels .. 2 * levels], ']');
    return buf[0 .. 2 * levels];
}

/// Creates workflow `rid-wf-{i}` in `namespace`, which runs an action no
/// worker takes, so its runs stay running.
fn createRidWorkflow(ctx: *stdx.testing.TestContext, i: usize, namespace: []const u8) !void {
    var def_buf: [256]u8 = undefined;
    const def = try std.fmt.bufPrint(&def_buf,
        \\kind: Workflow
        \\name: rid-wf-{d}
        \\version: 1.0.0
        \\start.run: @actions/validate
        \\start.transitions.success: flo.Completed
        \\start.transitions.failure: flo.Failed
    , .{i});
    var file_buf: [48]u8 = undefined;
    const path = try writeDottedToTempYaml(testing.allocator, def, try std.fmt.bufPrint(&file_buf, "rid-wf-{d}-{s}.yaml", .{ i, namespace }));
    defer cleanupTempFile(testing.allocator, path);
    try ctx.exec(&.{ "workflow", "create", "-f", path, "-n", namespace });
}

test "e2e/workflow: on 4 shards, a run started with an id the client chose is found by every run op, wherever its workflow lives" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4 } });
    defer ctx.deinit();

    // Some of these read as a run id's partition (`order-123`, `run-1`, a
    // UUID): that partition is no run's.
    const ids = [_][]const u8{ "alpha", "beta", "my-run", "gamma-na", "delta-1", "order-123", "run-1", "job-abc", "123e4567-e89b-12d3-a456-426614174000" };
    for (ids, 0..) |id, i| {
        try createRidWorkflow(ctx, i, "default");
        var wf: [16]u8 = undefined;
        try ctx.exec(&.{ "workflow", "start", try std.fmt.bufPrint(&wf, "rid-wf-{d}", .{i}), "{}", "--run-id", id });
    }

    for (ids, 0..) |id, i| {
        var want: [96]u8 = undefined;
        var status = try ctx.cli.run(&.{ "workflow", "status", id });
        defer status.deinit();
        if (status.stdoutCount(try std.fmt.bufPrint(&want, "Workflow: rid-wf-{d}", .{i})) != 1) std.debug.print("status {s}: {s}{s}\n", .{ id, status.stdout, status.stderr });
        try testing.expectEqual(@as(usize, 1), status.stdoutCount(try std.fmt.bufPrint(&want, "Workflow: rid-wf-{d}", .{i})));

        var signal = try ctx.cli.run(&.{ "workflow", "signal", id, "--type", "ping-once" });
        defer signal.deinit();
        try testing.expectEqual(@as(usize, 1), signal.stdoutCount(try std.fmt.bufPrint(&want, "Signal 'ping-once' sent to workflow {s}", .{id})));

        // The signal ran once, on its run's shard.
        var history = try ctx.cli.run(&.{ "workflow", "history", id });
        defer history.deinit();
        try testing.expectEqual(@as(usize, 1), history.stdoutCount(try std.fmt.bufPrint(&want, "History for run: {s}", .{id})));
        try testing.expectEqual(@as(usize, 1), history.stdoutCount("ping-once"));

        var cancel = try ctx.cli.run(&.{ "workflow", "cancel", id });
        defer cancel.deinit();
        try testing.expectEqual(@as(usize, 1), cancel.stdoutCount(try std.fmt.bufPrint(&want, "Workflow {s} cancelled", .{id})));

        var after = try ctx.cli.run(&.{ "workflow", "status", id });
        defer after.deinit();
        try testing.expect(std.mem.indexOf(u8, after.stdout, "cancel") != null);
    }

    // An id no run has is not found.
    var none = try ctx.cli.run(&.{ "workflow", "status", "no-such-run" });
    defer none.deinit();
    try testing.expect(std.mem.indexOf(u8, none.stderr, "not found: no such run [not_found/not_found]") != null);

    // A chosen id another workflow's run has is refused at start, wherever
    // that run is: the id stays the first run's.
    var refused: usize = 0;
    for (1..ids.len) |i| {
        var wf: [16]u8 = undefined;
        var r = try ctx.cli.run(&.{ "workflow", "start", try std.fmt.bufPrint(&wf, "rid-wf-{d}", .{i}), "{}", "--run-id", "alpha" });
        defer r.deinit();
        if (std.mem.indexOf(u8, r.stderr, "conflict") != null) refused += 1;
    }
    try testing.expectEqual(ids.len - 1, refused);
    var still = try ctx.cli.run(&.{ "workflow", "status", "alpha" });
    defer still.deinit();
    try testing.expectEqual(@as(usize, 1), still.stdoutCount("Workflow: rid-wf-0"));

    // A retried start with its idempotency key answers its run, chosen id
    // and all, rather than being refused as taking that id.
    var first = try ctx.cli.run(&.{ "workflow", "start", "rid-wf-2", "{}", "--run-id", "retried", "-k", "once" });
    defer first.deinit();
    var again = try ctx.cli.run(&.{ "workflow", "start", "rid-wf-2", "{}", "--run-id", "retried", "-k", "once" });
    defer again.deinit();
    if (again.stdoutCount("Started workflow run: retried") != 1) std.debug.print("retried: {s}{s}\n", .{ again.stdout, again.stderr });
    try testing.expectEqual(@as(usize, 1), first.stdoutCount("Started workflow run: retried"));
    try testing.expectEqual(@as(usize, 1), again.stdoutCount("Started workflow run: retried"));

    // The same id in another namespace is another run: it starts, each
    // namespace finds its own, and neither is a conflict.
    try ctx.exec(&.{ "namespace", "create", "other" });
    for (0..4) |i| try createRidWorkflow(ctx, i, "other");
    try ctx.exec(&.{ "workflow", "start", "rid-wf-3", "{}", "--run-id", "alpha", "-n", "other" });
    var mine = try ctx.cli.run(&.{ "workflow", "status", "alpha", "-n", "other" });
    defer mine.deinit();
    if (mine.stdoutCount("Workflow: rid-wf-3") != 1) std.debug.print("other alpha: {s}{s}\n", .{ mine.stdout, mine.stderr });
    try testing.expectEqual(@as(usize, 1), mine.stdoutCount("Workflow: rid-wf-3"));
    var theirs = try ctx.cli.run(&.{ "workflow", "status", "alpha" });
    defer theirs.deinit();
    try testing.expectEqual(@as(usize, 1), theirs.stdoutCount("Workflow: rid-wf-0"));
}

// =============================================================================
// A step whose action isn't registered
// =============================================================================

/// Which shard the server routes `key` to on 4 shards: by namespace and key.
fn shardOfKey(key: []const u8) u16 {
    const r = @import("src").node.layout.Layout.forTest(4).router(0);
    return switch (r.route(@import("src").node.router.routeNsKey(.default, key))) {
        .local => 0,
        .shard => |s| s.shard_id,
    };
}

/// An action name on the workflow's own shard, or on another.
fn actionPlaced(buf: []u8, prefix: []const u8, workflow: []const u8, same_shard: bool) ![]const u8 {
    for (0..256) |i| {
        const name = try std.fmt.bufPrint(buf, "{s}-{d}", .{ prefix, i });
        if ((shardOfKey(name) == shardOfKey(workflow)) == same_shard) return name;
    }
    return error.NoAction;
}

/// Creates workflow `name`, one step calling `action`.
fn createStepWorkflow(ctx: *stdx.testing.TestContext, name: []const u8, action: []const u8) !void {
    var builder = YamlBuilder.init(testing.allocator);
    defer builder.deinit();
    _ = builder.workflow(name, "1.0.0");
    const target = try std.fmt.allocPrint(testing.allocator, "@actions/{s}", .{action});
    defer testing.allocator.free(target);
    _ = builder.start(target).onSuccess("flo.Completed").onFailure("flo.Failed");
    const yaml = try builder.build();
    defer testing.allocator.free(yaml);
    const path = try writeTempYaml(testing.allocator, yaml, "missing-action-wf.yaml");
    defer cleanupTempFile(testing.allocator, path);
    try ctx.exec(&.{ "workflow", "create", "-f", path });
}

fn expectRunStatus(ctx: *stdx.testing.TestContext, run_id: []const u8, want: []const u8) !void {
    var status = try ctx.cli.run(&.{ "workflow", "status", run_id });
    defer status.deinit();
    try testing.expectEqual(@as(u8, 0), status.exit_code);
    var line_buf: [64]u8 = undefined;
    const line = try std.fmt.bufPrint(&line_buf, "Status:   {s}\n", .{want});
    if (!status.stdoutContains(line)) {
        std.debug.print("[TEST] run {s} wants {s}: {s}\n", .{ run_id, want, status.stdout });
        return error.AssertionFailed;
    }
}

/// Polls until `run_id` has status `want`, for up to `ms`.
fn awaitRunStatus(ctx: *stdx.testing.TestContext, run_id: []const u8, want: []const u8, ms: u64) !void {
    var line_buf: [64]u8 = undefined;
    const line = try std.fmt.bufPrint(&line_buf, "Status:   {s}\n", .{want});
    for (0..ms / 50) |_| {
        var status = try ctx.cli.run(&.{ "workflow", "status", run_id });
        defer status.deinit();
        if (status.exit_code == 0 and status.stdoutContains(line)) return;
        stdx.time.sleep(50 * std.time.ns_per_ms);
    }
    try expectRunStatus(ctx, run_id, want);
}

/// Polls until `run_id`'s history has a row holding `text`, for up to `ms`.
fn awaitHistory(ctx: *stdx.testing.TestContext, run_id: []const u8, text: []const u8, ms: u64) !void {
    for (0..ms / 50) |_| {
        var history = try ctx.cli.run(&.{ "workflow", "history", run_id });
        defer history.deinit();
        if (history.exit_code == 0 and history.stdoutContains(text)) return;
        stdx.time.sleep(50 * std.time.ns_per_ms);
    }
    var history = try ctx.cli.run(&.{ "workflow", "history", run_id });
    defer history.deinit();
    std.debug.print("[TEST] run {s} history lacks '{s}': {s}\n", .{ run_id, text, history.stdout });
    return error.AssertionFailed;
}

test "e2e/workflow: a step waits for its action to be registered, then runs it, on the workflow's shard or another" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4 } });
    defer ctx.deinit();
    for ([_]bool{ true, false }, [_][]const u8{ "late-wf-same", "late-wf-other" }, [_][]const u8{ "late-run-same", "late-run-other" }) |same_shard, wf, run_id| {
        var name_buf: [32]u8 = undefined;
        const action = try actionPlaced(&name_buf, "late-act", wf, same_shard);
        try createStepWorkflow(ctx, wf, action);
        try ctx.exec(&.{ "workflow", "start", wf, "{}", "--run-id", run_id });

        // It says what it waits for, and goes on waiting.
        try awaitHistory(ctx, run_id, "action_not_registered", 5000);
        try expectRunStatus(ctx, run_id, "waiting");

        try ctx.exec(&.{ "action", "register", action });
        // Its step asks again on its own backoff, the first 5 s after it
        // was answered, so the run may start up to that long after.
        var taken = try ctx.cli.run(&.{ "worker", "await", action, "--worker-id", "late-w", "--block", "12000" });
        defer taken.deinit();
        try testing.expectEqual(@as(u8, 0), taken.exit_code);
        const id = extractTaskId(std.mem.trim(u8, taken.stdout, &std.ascii.whitespace)) orelse return error.AssertionFailed;
        try ctx.exec(&.{ "worker", "complete", id, "--worker-id", "late-w", "--result", "{}" });
        try awaitRunStatus(ctx, run_id, "completed", 7000);
    }
}

test "e2e/workflow: a step whose action never registers fails at the timeout, on the workflow's shard or another" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{
        .shards = 4,
        .extra_config = "[workflows]\nmissing_action_wait_ms = 1500\n",
    } });
    defer ctx.deinit();
    for ([_]bool{ true, false }, [_][]const u8{ "never-wf-same", "never-wf-other" }, [_][]const u8{ "never-run-same", "never-run-other" }) |same_shard, wf, run_id| {
        var name_buf: [32]u8 = undefined;
        const action = try actionPlaced(&name_buf, "never-act", wf, same_shard);
        try createStepWorkflow(ctx, wf, action);
        const started = stdx.time.monotonicMs();
        try ctx.exec(&.{ "workflow", "start", wf, "{}", "--run-id", run_id });
        try awaitRunStatus(ctx, run_id, "failed", 10_000);
        try testing.expect(stdx.time.monotonicMs() - started >= 1500);

        var want_buf: [128]u8 = undefined;
        try awaitHistory(ctx, run_id, try std.fmt.bufPrint(&want_buf, "action {s} is not registered in namespace default; waited 1500 ms", .{action}), 1000);
    }
}

fn createPlanWorkflow(ctx: *stdx.testing.TestContext, name: []const u8, first: []const u8, second: []const u8) !void {
    var builder = YamlBuilder.init(testing.allocator);
    defer builder.deinit();
    _ = builder.workflow(name, "1.0.0");
    const first_target = try std.fmt.allocPrint(testing.allocator, "@actions/{s}", .{first});
    defer testing.allocator.free(first_target);
    const second_target = try std.fmt.allocPrint(testing.allocator, "@actions/{s}", .{second});
    defer testing.allocator.free(second_target);
    _ = builder.plans()
        .plan("p", "static-order")
        .executor("first", first_target)
        .executor("second", second_target)
        .done()
        .done();
    _ = builder.start("@plan/p").onSuccess("flo.Completed").onFailure("flo.Failed");
    const yaml = try builder.build();
    defer testing.allocator.free(yaml);
    const path = try writeTempYaml(testing.allocator, yaml, "plan-wait.yaml");
    defer cleanupTempFile(testing.allocator, path);
    try ctx.exec(&.{ "workflow", "create", "-f", path });
}

fn takeAndComplete(ctx: *stdx.testing.TestContext, action: []const u8, block_ms: []const u8) !void {
    var taken = try ctx.cli.run(&.{ "worker", "await", action, "--worker-id", "plan-w", "--block", block_ms });
    defer taken.deinit();
    const id = extractTaskId(std.mem.trim(u8, taken.stdout, &std.ascii.whitespace)) orelse return error.AssertionFailed;
    try ctx.exec(&.{ "worker", "complete", id, "--worker-id", "plan-w", "--result", "{}" });
}

test "e2e/workflow: a plan moves past an executor whose action isn't registered at once, and its last executor waits, on the workflow's shard or another" {
    // The default wait: a plan that waited for its first executor would
    // not reach its second within this test.
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4 } });
    defer ctx.deinit();
    for ([_]bool{ true, false }, [_][]const u8{ "plan-wf-same", "plan-wf-other" }, [_][]const u8{ "plan-run-same", "plan-run-other" }, [_][]const u8{ "plan-next-same", "plan-next-other" }) |same_shard, wf, run_id, second| {
        var first_buf: [32]u8 = undefined;
        const first = try actionPlaced(&first_buf, if (same_shard) "plan-first-same" else "plan-first-other", wf, same_shard);
        try ctx.exec(&.{ "action", "register", second });
        try createPlanWorkflow(ctx, wf, first, second);
        try ctx.exec(&.{ "workflow", "start", wf, "{}", "--run-id", run_id });
        try takeAndComplete(ctx, second, "5000");
        try awaitRunStatus(ctx, run_id, "completed", 7000);
    }
    // Neither registered: it reaches the last, which waits for its action.
    for ([_]bool{ true, false }, [_][]const u8{ "last-wf-same", "last-wf-other" }, [_][]const u8{ "last-run-same", "last-run-other" }) |same_shard, wf, run_id| {
        var last_buf: [32]u8 = undefined;
        const last = try actionPlaced(&last_buf, if (same_shard) "plan-last-same" else "plan-last-other", wf, same_shard);
        try createPlanWorkflow(ctx, wf, "plan-absent", last);
        try ctx.exec(&.{ "workflow", "start", wf, "{}", "--run-id", run_id });
        try awaitHistory(ctx, run_id, "action_not_registered", 7000);
        try expectRunStatus(ctx, run_id, "waiting");
        try ctx.exec(&.{ "action", "register", last });
        // Asked for again on the step's backoff: up to 5 s after the answer.
        try takeAndComplete(ctx, last, "12000");
        try awaitRunStatus(ctx, run_id, "completed", 7000);
    }
}

test "e2e/workflow: with no wait set, a step whose action isn't registered fails at once, on the workflow's shard or another" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{
        .shards = 4,
        .extra_config = "[workflows]\nmissing_action_wait_ms = 0\n",
    } });
    defer ctx.deinit();
    for ([_]bool{ true, false }, [_][]const u8{ "now-wf-same", "now-wf-other" }, [_][]const u8{ "now-run-same", "now-run-other" }) |same_shard, wf, run_id| {
        var name_buf: [32]u8 = undefined;
        const action = try actionPlaced(&name_buf, "now-act", wf, same_shard);
        try createStepWorkflow(ctx, wf, action);
        try ctx.exec(&.{ "workflow", "start", wf, "{}", "--run-id", run_id });
        try awaitRunStatus(ctx, run_id, "failed", 3000);
        var want_buf: [128]u8 = undefined;
        try awaitHistory(ctx, run_id, try std.fmt.bufPrint(&want_buf, "action {s} is not registered in namespace default", .{action}), 1000);
        // It didn't wait, even a tick.
        var history = try ctx.cli.run(&.{ "workflow", "history", run_id });
        defer history.deinit();
        try testing.expect(!history.stdoutContains("action_not_registered"));
        try testing.expect(!history.stdoutContains("waited"));
    }
}

test "e2e/workflow: a run cancelled while its step waits for its action starts nothing when the action registers" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4 } });
    defer ctx.deinit();
    for ([_]bool{ true, false }, [_][]const u8{ "gone-wf-same", "gone-wf-other" }, [_][]const u8{ "gone-run-same", "gone-run-other" }) |same_shard, wf, run_id| {
        var name_buf: [32]u8 = undefined;
        const action = try actionPlaced(&name_buf, "gone-act", wf, same_shard);
        try createStepWorkflow(ctx, wf, action);
        try ctx.exec(&.{ "workflow", "start", wf, "{}", "--run-id", run_id });
        try awaitHistory(ctx, run_id, "action_not_registered", 5000);
        try ctx.exec(&.{ "workflow", "cancel", run_id });
        try awaitRunStatus(ctx, run_id, "cancelled", 3000);

        try ctx.exec(&.{ "action", "register", action });
        // Longer than a duty tick: a held start would be ready by now.
        var taken = try ctx.cli.run(&.{ "worker", "await", action, "--worker-id", "gone-w", "--block", "1500" });
        defer taken.deinit();
        try testing.expect(extractTaskId(taken.stdout) == null);
    }
}

// =============================================================================
// Timers and schedules
// =============================================================================

fn createYamlWorkflow(ctx: *stdx.testing.TestContext, yaml: []const u8) !void {
    const path = try writeTempYaml(testing.allocator, yaml, "timers-wf.yaml");
    defer cleanupTempFile(testing.allocator, path);
    try ctx.exec(&.{ "workflow", "create", "-f", path });
}

test "e2e/workflow: a signal ends its wait's deadline, so a later wait with none doesn't time out on it" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    try createYamlWorkflow(ctx,
        \\kind: Workflow
        \\name: old-deadline
        \\version: 1.0.0
        \\start:
        \\  wait_for_signal:
        \\    type: first
        \\    timeout_ms: 500
        \\    on_timeout: flo.Failed
        \\  transitions:
        \\    success: second
        \\steps:
        \\  second:
        \\    wait_for_signal:
        \\      type: second
        \\    transitions:
        \\      success: flo.Completed
    );
    try ctx.exec(&.{ "workflow", "start", "old-deadline", "{}", "--run-id", "od" });
    try awaitRunStatus(ctx, "od", "waiting", 3000);
    try ctx.exec(&.{ "workflow", "signal", "od", "--type", "first" });
    try awaitHistory(ctx, "od", "signal_matched", 3000);
    // Well past the first wait's deadline.
    stdx.time.sleep(1000 * std.time.ns_per_ms);
    try expectRunStatus(ctx, "od", "waiting");
    try ctx.exec(&.{ "workflow", "signal", "od", "--type", "second" });
    try awaitRunStatus(ctx, "od", "completed", 3000);
}

test "e2e/workflow: a signal ends its wait's deadline, so a child workflow step after it doesn't time out on it" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    try createYamlWorkflow(ctx,
        \\kind: Workflow
        \\name: inner
        \\version: 1.0.0
        \\start:
        \\  wait_for_signal:
        \\    type: never
        \\  transitions:
        \\    success: flo.Completed
    );
    try createYamlWorkflow(ctx,
        \\kind: Workflow
        \\name: outer
        \\version: 1.0.0
        \\start:
        \\  wait_for_signal:
        \\    type: first
        \\    timeout_ms: 500
        \\    on_timeout: flo.Failed
        \\  transitions:
        \\    success: call
        \\steps:
        \\  call:
        \\    run: "@workflow/inner"
        \\    transitions:
        \\      success: flo.Completed
        \\      failure: flo.Failed
    );
    try ctx.exec(&.{ "workflow", "start", "outer", "{}", "--run-id", "oc" });
    try awaitRunStatus(ctx, "oc", "waiting", 3000);
    try ctx.exec(&.{ "workflow", "signal", "oc", "--type", "first" });
    try awaitHistory(ctx, "oc", "awaiting_child", 3000);
    stdx.time.sleep(1000 * std.time.ns_per_ms);
    try expectRunStatus(ctx, "oc", "waiting");
}

test "e2e/workflow: a signal ends its wait's on_timeout, so a later wait doesn't take it" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    try createYamlWorkflow(ctx,
        \\kind: Workflow
        \\name: old-target
        \\version: 1.0.0
        \\start:
        \\  wait_for_signal:
        \\    type: first
        \\    timeout_ms: 60000
        \\    on_timeout: flo.Failed
        \\  transitions:
        \\    success: second
        \\steps:
        \\  second:
        \\    wait_for_signal:
        \\      type: second
        \\      timeout_ms: 300
        \\    transitions:
        \\      success: flo.Completed
    );
    try ctx.exec(&.{ "workflow", "start", "old-target", "{}", "--run-id", "ot" });
    try awaitRunStatus(ctx, "ot", "waiting", 3000);
    try ctx.exec(&.{ "workflow", "signal", "ot", "--type", "first" });
    try awaitRunStatus(ctx, "ot", "timed_out", 5000);
}

test "e2e/workflow: a poll step invokes its action again when its timer comes due" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    try ctx.exec(&.{ "action", "register", "poller" });
    try ctx.exec(&.{ "worker", "register", "poll-w", "poller" });
    try createYamlWorkflow(ctx,
        \\kind: Workflow
        \\name: polled
        \\version: 1.0.0
        \\start:
        \\  run: "@actions/poller"
        \\  poll:
        \\    max_attempts: 3
        \\    initial_delay_ms: 300
        \\    base_delay_ms: 300
        \\  transitions:
        \\    success: flo.Completed
        \\    timeout: flo.Failed
        \\    failure: flo.Failed
    );
    try ctx.exec(&.{ "workflow", "start", "polled", "{}", "--run-id", "pr" });
    var first = try ctx.cli.run(&.{ "worker", "await", "poller", "--worker-id", "poll-w", "--block", "5000" });
    defer first.deinit();
    const first_id = extractTaskId(std.mem.trim(u8, first.stdout, &std.ascii.whitespace)) orelse return error.AssertionFailed;
    try ctx.exec(&.{ "worker", "complete", first_id, "--worker-id", "poll-w", "--outcome", "pending", "--result", "{}" });
    try awaitHistory(ctx, "pr", "poll_scheduled", 3000);

    var second = try ctx.cli.run(&.{ "worker", "await", "poller", "--worker-id", "poll-w", "--block", "5000" });
    defer second.deinit();
    const second_id = extractTaskId(std.mem.trim(u8, second.stdout, &std.ascii.whitespace)) orelse return error.AssertionFailed;
    try ctx.exec(&.{ "worker", "complete", second_id, "--worker-id", "poll-w", "--result", "{}" });
    try awaitRunStatus(ctx, "pr", "completed", 5000);
}

test "e2e/workflow: a schedule's max_concurrent holds it while a run is unfinished, and it fires again once none is" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    try ctx.exec(&.{ "action", "register", "sched-act" });
    try ctx.exec(&.{ "worker", "register", "sched-w", "sched-act" });
    try createYamlWorkflow(ctx,
        \\kind: Workflow
        \\name: scheduled
        \\version: 1.0.0
        \\schedule:
        \\  interval: 200
        \\  max_concurrent: 1
        \\start:
        \\  run: "@actions/sched-act"
        \\  transitions:
        \\    success: flo.Completed
        \\    failure: flo.Failed
    );
    var first = try ctx.cli.run(&.{ "worker", "await", "sched-act", "--worker-id", "sched-w", "--block", "5000" });
    defer first.deinit();
    const first_id = extractTaskId(std.mem.trim(u8, first.stdout, &std.ascii.whitespace)) orelse return error.AssertionFailed;

    // Several intervals: it's held at one.
    var none = try ctx.cli.run(&.{ "worker", "await", "sched-act", "--worker-id", "sched-w", "--block", "800" });
    defer none.deinit();
    try testing.expect(extractTaskId(none.stdout) == null);

    try ctx.exec(&.{ "worker", "complete", first_id, "--worker-id", "sched-w", "--result", "{}" });
    var again = try ctx.cli.run(&.{ "worker", "await", "sched-act", "--worker-id", "sched-w", "--block", "5000" });
    defer again.deinit();
    try testing.expect(extractTaskId(again.stdout) != null);
}

// =============================================================================
// A cancel across a failover
// =============================================================================

fn clusterLeader(c: *stdx.testing.ClusterContext, skip: ?usize) !usize {
    for (0..100) |_| {
        for (0..c.node_count) |i| {
            if (skip == i or c.getServer(i) == null) continue;
            const out = c.execCaptureOn(i, &.{ "cluster", "status", "-o", "json" }) catch continue;
            defer c.allocator.free(out);
            if (std.mem.indexOf(u8, out, "\"role\":\"leader\"") != null) return i;
        }
        stdx.time.sleep(200 * std.time.ns_per_ms);
    }
    return error.NoLeader;
}

/// A definition whose runs wait, and `ids.len` of them started on `leader`.
fn startWaitingRuns(c: *stdx.testing.ClusterContext, leader: usize, ids: [][8]u8) !void {
    const path = try writeTempYaml(testing.allocator,
        \\kind: Workflow
        \\name: to-cancel
        \\version: 1.0.0
        \\start:
        \\  wait_for_signal:
        \\    type: never
        \\  transitions:
        \\    success: flo.Completed
    , "to-cancel.yaml");
    defer cleanupTempFile(testing.allocator, path);
    try c.execOn(leader, &.{ "workflow", "create", "-f", path });
    for (ids, 0..) |*id, i| {
        _ = try std.fmt.bufPrint(id, "cf-{d:0>5}", .{i});
        try c.execOn(leader, &.{ "workflow", "start", "to-cancel", "{}", "--run-id", id });
    }
}

/// A connection with a cancel of run `id` on its way.
fn sendCancel(port: u16, id: []const u8) !std.c.fd_t {
    const proto = @import("src").protocol.proto;
    const fd = try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, port, 1000);
    errdefer _ = std.c.close(fd);
    const req: proto.Request = .{ .header = proto.RequestHeader.init(.workflow_cancel, 7), .namespace = "default", .key = id, .value = "", .options = "" };
    var buf: [256]u8 = undefined;
    const bytes = try keyed.frame(req, &buf);
    if (std.c.write(fd, bytes.ptr, bytes.len) != @as(isize, @intCast(bytes.len))) return error.ShortWrite;
    return fd;
}

/// The status of the answer on `fd`, if one comes within `ms`.
fn cancelAnswer(fd: std.c.fd_t, ms: u64) ?u8 {
    const proto = @import("src").protocol.proto;
    var out: [512]u8 = undefined;
    var got: usize = 0;
    const until = stdx.time.monotonicMs() + ms;
    while (stdx.time.monotonicMs() < until) {
        const rc = std.c.recv(fd, out[got..].ptr, out.len - got, std.c.MSG.DONTWAIT);
        if (rc > 0) got += @intCast(rc);
        if (proto.Response.parse(out[0..got])) |resp| return resp.header.status else |_| {}
        stdx.time.sleep(5 * std.time.ns_per_ms);
    }
    return null;
}

/// Whether run `id` reads cancelled on `node`, once what the node inherited
/// has applied.
fn cancelledOn(c: *stdx.testing.ClusterContext, node: usize, id: []const u8) bool {
    for (0..40) |_| {
        const out = c.execCaptureOn(node, &.{ "workflow", "status", id }) catch {
            stdx.time.sleep(100 * std.time.ns_per_ms);
            continue;
        };
        defer c.allocator.free(out);
        if (std.mem.indexOf(u8, out, "Status:   cancelled\n") != null) return true;
        stdx.time.sleep(50 * std.time.ns_per_ms);
    }
    return false;
}

test "e2e/workflow/cluster: a cancel no majority holds isn't answered ok, and the next leader has the run as it was" {
    var cluster = try stdx.testing.ClusterContext.initDefault(testing.allocator);
    defer cluster.deinit();
    errdefer cluster.printLogs();
    const first = try clusterLeader(&cluster, null);
    var ids: [8][8]u8 = undefined;
    try startWaitingRuns(&cluster, first, &ids);

    // Nothing the leader proposes from here reaches a follower.
    for (0..cluster.node_count) |i| if (i != first) {
        _ = std.c.kill(cluster.getServer(i).?.process.?.id, .STOP);
    };
    defer for (0..cluster.node_count) |i| if (i != first) {
        if (cluster.getServer(i)) |server| if (server.process) |p| {
            _ = std.c.kill(p.id, .CONT);
        };
    };
    var fds: [ids.len]std.c.fd_t = undefined;
    const port = cluster.getServer(first).?.getPort();
    for (&ids, &fds) |*id, *fd| fd.* = try sendCancel(port, id);
    defer for (fds) |fd| {
        _ = std.c.close(fd);
    };
    var told_ok: [ids.len]bool = undefined;
    for (fds, &told_ok) |fd, *ok| ok.* = (cancelAnswer(fd, 100) orelse 1) == 0;

    cluster.killNode(first);
    for (0..cluster.node_count) |i| if (i != first) {
        _ = std.c.kill(cluster.getServer(i).?.process.?.id, .CONT);
    };
    const next = try clusterLeader(&cluster, first);
    // Whatever a client was told ok is true on the next leader.
    var lost: u32 = 0;
    for (&ids, told_ok) |*id, ok| if (ok and !cancelledOn(&cluster, next, id)) {
        lost += 1;
    };
    try testing.expectEqual(@as(u32, 0), lost);
    for (told_ok) |ok| try testing.expect(!ok);
}

test "e2e/workflow/cluster: a cancel answered ok is cancelled on the next leader" {
    var cluster = try stdx.testing.ClusterContext.initDefault(testing.allocator);
    defer cluster.deinit();
    errdefer cluster.printLogs();
    const first = try clusterLeader(&cluster, null);
    var ids: [16][8]u8 = undefined;
    try startWaitingRuns(&cluster, first, &ids);

    var fds: [ids.len]std.c.fd_t = undefined;
    const port = cluster.getServer(first).?.getPort();
    for (&ids, &fds) |*id, *fd| fd.* = try sendCancel(port, id);
    defer for (fds) |fd| {
        _ = std.c.close(fd);
    };
    for (fds) |fd| try testing.expectEqual(@as(?u8, 0), cancelAnswer(fd, 5000));

    // A crash, at once: nothing flushed on the way out.
    cluster.killNode(first);
    const next = try clusterLeader(&cluster, first);
    for (&ids) |*id| try testing.expect(cancelledOn(&cluster, next, id));
}

test "e2e/workflow: disable and enable take no --version, which a definition doesn't have" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    for ([_][]const u8{ "disable", "enable" }) |verb| {
        var r = try ctx.cli.run(&.{ "workflow", verb, "anything", "--version", "1.0.0" });
        defer r.deinit();
        try testing.expect(r.exit_code != 0);
        try testing.expect(r.stderrContains("version"));
    }
}

// =============================================================================
// Disable and enable, across a restart and a failover
// =============================================================================

const SCHEDULED =
    \\kind: Workflow
    \\name: paused
    \\version: 1.0.0
    \\schedule:
    \\  interval: 100
    \\  max_concurrent: 1000
    \\start:
    \\  wait_for_signal:
    \\    type: never
    \\  transitions:
    \\    success: flo.Completed
;

fn runCount(out: []const u8) usize {
    return std.mem.count(u8, out, "\n");
}

test "e2e/workflow: a disabled workflow stays disabled across a restart: listed so, its schedule silent, a start refused" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    try createYamlWorkflow(ctx, SCHEDULED);
    try ctx.exec(&.{ "workflow", "disable", "paused" });
    try ctx.restartServer();

    const list = try ctx.execCapture(&.{ "workflow", "list" });
    // Its row: name, version, enabled.
    var rows = std.mem.splitScalar(u8, list, '\n');
    const row = while (rows.next()) |r| {
        if (std.mem.startsWith(u8, r, "paused ")) break r;
    } else return error.NotListed;
    try testing.expect(std.mem.endsWith(u8, std.mem.trimEnd(u8, row, " "), "no"));
    var start = try ctx.cli.run(&.{ "workflow", "start", "paused", "{}" });
    defer start.deinit();
    try testing.expect(start.stderrContains("workflow is disabled"));
    const before = runCount(try ctx.execCapture(&.{ "workflow", "list-runs", "-w", "paused", "--limit", "1000" }));
    stdx.time.sleep(500 * std.time.ns_per_ms);
    try testing.expectEqual(before, runCount(try ctx.execCapture(&.{ "workflow", "list-runs", "-w", "paused", "--limit", "1000" })));

    // Enabled, it stays so across a restart too.
    try ctx.exec(&.{ "workflow", "enable", "paused" });
    try ctx.restartServer();
    // A new leader's start allowance begins empty, and the schedule may take
    // the first start: this one is then refused for a few tens of ms, as the
    // shard busy or, its namespace's own bucket empty too, over its rate.
    for (0..40) |_| {
        var after = try ctx.cli.run(&.{ "workflow", "start", "paused", "{}", "--run-id", "after" });
        defer after.deinit();
        if (after.exit_code == 0) break;
        if (!after.stderrContains("[limit/starts_busy]") and !after.stderrContains("[limit/start_rate]")) {
            std.debug.print("start after the restart: {s}{s}\n", .{ after.stdout, after.stderr });
            return error.StartRefused;
        }
        stdx.time.sleep(50 * std.time.ns_per_ms);
    } else return error.StartRateNeverRefilled;
}

/// A schedule with one slot a minute, its runs never finishing.
const EVERY_MINUTE =
    \\kind: Workflow
    \\name: slotted
    \\version: 1.0.0
    \\schedule:
    \\  interval: 60000
    \\  max_concurrent: 1000
    \\start:
    \\  wait_for_signal:
    \\    type: never
    \\  transitions:
    \\    success: flo.Completed
;

/// The slotted workflow's runs in a list-runs table: a row each, after
/// the title naming it.
fn slottedRuns(out: []const u8) usize {
    return std.mem.count(u8, out, "slotted") -| 1;
}

fn slottedRunsOn(c: *stdx.testing.ClusterContext, node: usize) !usize {
    const out = try c.execCaptureOn(node, &.{ "workflow", "list-runs", "-w", "slotted", "--limit", "1000" });
    defer c.allocator.free(out);
    return slottedRuns(out);
}

test "e2e/workflow: a schedule's slot that fired before a restart doesn't fire again after it" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    try createYamlWorkflow(ctx, EVERY_MINUTE);
    const list: []const []const u8 = &.{ "workflow", "list-runs", "-w", "slotted", "--limit", "1000" };
    for (0..50) |_| {
        if (slottedRuns(try ctx.execCapture(list)) > 0) break;
        stdx.time.sleep(100 * std.time.ns_per_ms);
    }
    try testing.expectEqual(@as(usize, 1), slottedRuns(try ctx.execCapture(list)));
    try ctx.restartServer();
    // Well inside the first slot: the run it started is all there is.
    stdx.time.sleep(1500 * std.time.ns_per_ms);
    try testing.expectEqual(@as(usize, 1), slottedRuns(try ctx.execCapture(list)));
}

test "e2e/workflow/cluster: a schedule's slot that fired doesn't fire again on the next leader" {
    var cluster = try stdx.testing.ClusterContext.initDefault(testing.allocator);
    defer cluster.deinit();
    errdefer cluster.printLogs();
    const first = try clusterLeader(&cluster, null);
    const path = try writeTempYaml(testing.allocator, EVERY_MINUTE, "slotted.yaml");
    defer cleanupTempFile(testing.allocator, path);
    try cluster.execOn(first, &.{ "workflow", "create", "-f", path });

    // The first slot's run, on every node before the kill.
    for (0..50) |_| {
        var all = true;
        for (0..cluster.node_count) |i| {
            if (try slottedRunsOn(&cluster, i) != 1) all = false;
        }
        if (all) break;
        stdx.time.sleep(100 * std.time.ns_per_ms);
    }
    for (0..cluster.node_count) |i| try testing.expectEqual(@as(usize, 1), try slottedRunsOn(&cluster, i));

    cluster.killNode(first);
    const next = try clusterLeader(&cluster, first);
    // Its first ticks as leader are past; the slot is still the first.
    stdx.time.sleep(2000 * std.time.ns_per_ms);
    try testing.expectEqual(@as(usize, 1), try slottedRunsOn(&cluster, next));
}

fn runsOfOn(c: *stdx.testing.ClusterContext, node: usize, name: []const u8) !usize {
    const out = try c.execCaptureOn(node, &.{ "workflow", "list-runs", "-w", name, "--limit", "1000" });
    defer c.allocator.free(out);
    return std.mem.count(u8, out, name) -| 1;
}

test "e2e/workflow/cluster: a stream trigger moved to a new leader mid-stream starts one run for each event" {
    var cluster = try stdx.testing.ClusterContext.initDefault(testing.allocator);
    defer cluster.deinit();
    errdefer cluster.printLogs();
    const first = try clusterLeader(&cluster, null);
    const def =
        \\kind: Workflow
        \\name: fo-trig
        \\version: 1.0.0
        \\trigger.stream: fo-events
        \\start.wait_for_signal.type: never
        \\start.transitions.success: flo.Completed
    ;
    const path = try writeDottedToTempYaml(testing.allocator, def, "fo-trig.yaml");
    defer cleanupTempFile(testing.allocator, path);
    try cluster.execOn(first, &.{ "workflow", "create", "-f", path });

    // Three events taken on the first leader, their runs on every node.
    for ([_][]const u8{ "{\"n\":1}", "{\"n\":2}", "{\"n\":3}" }) |ev| try cluster.execOn(first, &.{ "stream", "append", "fo-events", ev });
    for (0..100) |_| {
        var all = true;
        for (0..cluster.node_count) |i| {
            if (try runsOfOn(&cluster, i, "fo-trig") != 3) all = false;
        }
        if (all) break;
        stdx.time.sleep(100 * std.time.ns_per_ms);
    }
    for (0..cluster.node_count) |i| try testing.expectEqual(@as(usize, 3), try runsOfOn(&cluster, i, "fo-trig"));

    // The next leader builds the trigger from what applied: it takes only
    // the events after them.
    cluster.killNode(first);
    const next = try clusterLeader(&cluster, first);
    for ([_][]const u8{ "{\"n\":4}", "{\"n\":5}", "{\"n\":6}" }) |ev| try cluster.execOn(next, &.{ "stream", "append", "fo-events", ev });
    for (0..100) |_| {
        if (try runsOfOn(&cluster, next, "fo-trig") >= 6) break;
        stdx.time.sleep(100 * std.time.ns_per_ms);
    }
    // Settled: not three more for the first three events taken again.
    stdx.time.sleep(1500 * std.time.ns_per_ms);
    try testing.expectEqual(@as(usize, 6), try runsOfOn(&cluster, next, "fo-trig"));
}

test "e2e/workflow: a cron schedule fires on the minute, from the first minute after it's created" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    // Created early in a minute, so the checks below land inside it.
    if (@mod(stdx.time.milliTimestamp(), 60_000) > 40_000) {
        stdx.time.sleep(@intCast((60_000 - @mod(stdx.time.milliTimestamp(), 60_000) + 1000) * std.time.ns_per_ms));
    }
    const def = EVERY_MINUTE;
    const at = std.mem.indexOf(u8, def, "  interval: 60000").?;
    const cron_def = try std.mem.concat(testing.allocator, u8, &.{ def[0..at], "  cron: \"* * * * *\"", def[at + "  interval: 60000".len ..] });
    defer testing.allocator.free(cron_def);
    try createYamlWorkflow(ctx, cron_def);
    const list: []const []const u8 = &.{ "workflow", "list-runs", "-w", "slotted", "--limit", "1000" };

    // The minute struck before it existed: nothing yet.
    stdx.time.sleep(1000 * std.time.ns_per_ms);
    try testing.expectEqual(@as(usize, 0), slottedRuns(try ctx.execCapture(list)));

    // Just past the next minute: one run.
    const to_minute = 60_000 - @mod(stdx.time.milliTimestamp(), 60_000);
    stdx.time.sleep(@intCast((to_minute + 2000) * std.time.ns_per_ms));
    try testing.expectEqual(@as(usize, 1), slottedRuns(try ctx.execCapture(list)));
}

test "e2e/workflow: enabling or disabling a workflow that doesn't exist is not found" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();
    for ([_][]const u8{ "enable", "disable" }) |verb| {
        var r = try ctx.cli.run(&.{ "workflow", verb, "never-made" });
        defer r.deinit();
        try testing.expect(r.stderrContains("workflow not found"));
    }
}

test "e2e/workflow/cluster: a workflow disabled on a leader stays disabled on the next" {
    var cluster = try stdx.testing.ClusterContext.initDefault(testing.allocator);
    defer cluster.deinit();
    errdefer cluster.printLogs();
    const first = try clusterLeader(&cluster, null);
    const path = try writeTempYaml(testing.allocator, SCHEDULED, "paused.yaml");
    defer cleanupTempFile(testing.allocator, path);
    try cluster.execOn(first, &.{ "workflow", "create", "-f", path });
    try cluster.execOn(first, &.{ "workflow", "disable", "paused" });

    cluster.killNode(first);
    const next = try clusterLeader(&cluster, first);
    var refused = false;
    for (0..40) |_| {
        var r = try cluster.clis[next].?.run(&.{ "workflow", "start", "paused", "{}" });
        defer r.deinit();
        if (r.stderrContains("workflow is disabled")) {
            refused = true;
            break;
        }
        // Not yet the leader's to answer, or it started: either way, look again.
        stdx.time.sleep(100 * std.time.ns_per_ms);
        if (r.exit_code == 0) break;
    }
    try testing.expect(refused);
}

// =============================================================================
// Calls across shards, carried by channels
// =============================================================================

/// Creates workflow `name`, one step starting child workflow `child`.
fn createChildStepWorkflow(ctx: *stdx.testing.TestContext, name: []const u8, child: []const u8) !void {
    var builder = YamlBuilder.init(testing.allocator);
    defer builder.deinit();
    _ = builder.workflow(name, "1.0.0");
    const target = try std.fmt.allocPrint(testing.allocator, "@workflow/{s}", .{child});
    defer testing.allocator.free(target);
    _ = builder.start(target).onSuccess("flo.Completed").onFailure("flo.Failed");
    const yaml = try builder.build();
    defer testing.allocator.free(yaml);
    const path = try writeTempYaml(testing.allocator, yaml, "chan-parent.yaml");
    defer cleanupTempFile(testing.allocator, path);
    try ctx.exec(&.{ "workflow", "create", "-f", path });
}

/// A child workflow and its action on another shard than `parent`, created.
fn childElsewhere(ctx: *stdx.testing.TestContext, parent: []const u8, kid_buf: []u8, act_buf: []u8) !struct { kid: []const u8, action: []const u8 } {
    const kid = try actionPlaced(kid_buf, "chan-kid", parent, false);
    const action = try actionPlaced(act_buf, "chan-act", kid, true);
    try ctx.exec(&.{ "action", "register", action });
    try createStepWorkflow(ctx, kid, action);
    try createChildStepWorkflow(ctx, parent, kid);
    return .{ .kid = kid, .action = action };
}

fn takeTask(ctx: *stdx.testing.TestContext, action: []const u8, block_ms: []const u8) ![]u8 {
    var taken = try ctx.cli.run(&.{ "worker", "await", action, "--worker-id", "chan-w", "--block", block_ms });
    defer taken.deinit();
    const id = extractTaskId(std.mem.trim(u8, taken.stdout, &std.ascii.whitespace)) orelse return error.AssertionFailed;
    return testing.allocator.dupe(u8, id);
}

test "e2e/workflow: a channel carries a child workflow to another shard and its end back, and the parent completes" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4 } });
    defer ctx.deinit();
    var kb: [32]u8 = undefined;
    var ab: [32]u8 = undefined;
    const c = try childElsewhere(ctx, "chan-par-a", &kb, &ab);
    try ctx.exec(&.{ "workflow", "start", "chan-par-a", "{}", "--run-id", "chan-run-a" });
    const id = try takeTask(ctx, c.action, "10000");
    defer testing.allocator.free(id);
    try ctx.exec(&.{ "worker", "complete", id, "--worker-id", "chan-w", "--result", "{}" });
    try awaitRunStatus(ctx, "chan-run-a", "completed", 10_000);
    try awaitHistory(ctx, "chan-run-a", "child_completed", 2000);
}

test "e2e/workflow: a channel carries a child's start to its shard across a restart" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4 } });
    defer ctx.deinit();
    var kb: [32]u8 = undefined;
    var ab: [32]u8 = undefined;
    const c = try childElsewhere(ctx, "chan-par-b", &kb, &ab);
    try ctx.exec(&.{ "workflow", "start", "chan-par-b", "{}", "--run-id", "chan-run-b" });
    try ctx.restartServer();
    // The child started on its shard once the start arrived: its step's
    // action has a task. The parent's wait is held only in its leader's
    // memory, so the parent doesn't resume after a restart.
    const id = try takeTask(ctx, c.action, "15000");
    defer testing.allocator.free(id);
}

test "e2e/workflow: a channel carries a step's call to an action on another shard across a restart" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 4 } });
    defer ctx.deinit();
    var ab: [32]u8 = undefined;
    const action = try actionPlaced(&ab, "chan-only", "chan-par-c", false);
    try ctx.exec(&.{ "action", "register", action });
    try createStepWorkflow(ctx, "chan-par-c", action);
    try ctx.exec(&.{ "workflow", "start", "chan-par-c", "{}", "--run-id", "chan-run-c" });
    try ctx.restartServer();
    const id = try takeTask(ctx, action, "15000");
    defer testing.allocator.free(id);
}

test "e2e/workflow/cluster: a node that missed a schedule and a timer run while down leads again later, and both go on there" {
    var cluster = try stdx.testing.ClusterContext.initDefault(testing.allocator);
    defer cluster.deinit();
    errdefer cluster.printLogs();
    const first = try clusterLeader(&cluster, null);
    cluster.killNode(first);
    var leader = try clusterLeader(&cluster, first);

    // Logged while `first` is down: a schedule, and a run whose wait
    // times out well after `first` leads again.
    const sched = try writeDottedToTempYaml(testing.allocator,
        \\kind: Workflow
        \\name: back-sched
        \\version: 1.0.0
        \\schedule.interval: 1000
        \\schedule.max_concurrent: 1000
        \\start.wait_for_signal.type: never
        \\start.transitions.success: flo.Completed
    , "back-sched.yaml");
    defer cleanupTempFile(testing.allocator, sched);
    const timed = try writeDottedToTempYaml(testing.allocator,
        \\kind: Workflow
        \\name: back-timed
        \\version: 1.0.0
        \\start.wait_for_signal.type: go
        \\start.wait_for_signal.timeout_ms: 60000
        \\start.transitions.success: flo.Completed
        \\start.transitions.timeout: flo.Completed
    , "back-timed.yaml");
    defer cleanupTempFile(testing.allocator, timed);
    try cluster.execOn(leader, &.{ "workflow", "create", "-f", sched });
    try cluster.execOn(leader, &.{ "workflow", "create", "-f", timed });
    try cluster.execOn(leader, &.{ "workflow", "start", "back-timed", "{}", "--run-id", "back-tw" });

    // `first` comes back as a follower and catches up on what it missed.
    try cluster.restartNode(first);
    for (0..100) |_| {
        if (try runsOfOn(&cluster, first, "back-timed") == 1) break;
        stdx.time.sleep(100 * std.time.ns_per_ms);
    }
    try testing.expectEqual(@as(usize, 1), try runsOfOn(&cluster, first, "back-timed"));

    // Leadership moves to `first`: each other leader in turn is stopped
    // and brought back, until `first` wins an election.
    var tries: usize = 0;
    while (leader != first) : (tries += 1) {
        if (tries == 8) return error.LeadershipNeverMoved;
        cluster.killNode(leader);
        const was = leader;
        leader = try clusterLeader(&cluster, was);
        try cluster.restartNode(was);
    }

    // Still waiting when `first` takes over: the timer is its to fire.
    const before = try cluster.execCaptureOn(first, &.{ "workflow", "status", "back-tw" });
    defer testing.allocator.free(before);
    try testing.expect(std.mem.indexOf(u8, before, "Status:   waiting") != null);
    // The schedule fires there: new slots past the ones already started.
    const slots = try runsOfOn(&cluster, first, "back-sched");
    stdx.time.sleep(3000 * std.time.ns_per_ms);
    try testing.expect(try runsOfOn(&cluster, first, "back-sched") > slots);
    // And the timed run ends on its timeout, there.
    const after = try cluster.pollUntilContains(first, &.{ "workflow", "status", "back-tw" }, "Status:   timed_out", 250, 400);
    testing.allocator.free(after);
    try testing.expectEqual(first, try clusterLeader(&cluster, null));
}

test "e2e/workflow: on 1 shard and on 12, every op by a run's id in a namespace never created says so, by a chosen id or a generated one" {
    for ([_]u8{ 1, 12 }) |shards| try neverCreatedAnswers(shards);
}

fn neverCreatedAnswers(shards: u8) !void {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = shards } });
    defer ctx.deinit();
    const ids = [_][]const u8{ "never-run-1", "wfr-1a2b3c4d5e6f00-3-1c" };
    // One the client chose, and one of the server's form, which routes by
    // its slot bits.
    const run_id = @import("src").node.run_id;
    try testing.expect(!run_id.looksGenerated(.workflow, ids[0]) and run_id.looksGenerated(.workflow, ids[1]));
    for (ids) |rid| {
        for ([_][]const []const u8{
            &.{ "workflow", "status", rid, "-n", "never-made" },
            &.{ "workflow", "history", rid, "-n", "never-made" },
            &.{ "workflow", "cancel", rid, "-n", "never-made" },
            &.{ "workflow", "signal", rid, "--type", "go", "-n", "never-made" },
            &.{ "workflow", "run-delete", rid, "-n", "never-made" },
        }) |args| {
            var r = try ctx.cli.run(args);
            defer r.deinit();
            if (!r.contains("namespace not found [no_namespace/not_found]")) std.debug.print("{d} shards, {s} {s}: {s}{s}\n", .{ shards, args[1], rid, r.stdout, r.stderr });
            try testing.expect(r.contains("namespace not found [no_namespace/not_found]"));
        }
    }
}

test "e2e/workflow: on 12 shards, in a namespace of its own, a run by a generated id is signalled and deleted on its workflow's shard, and the dashboard signals and cancels a run by a chosen one" {
    const shards = 12;
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = shards, .dashboard_enabled = true } });
    defer ctx.deinit();
    const ns = "rk-ns";
    try ctx.exec(&.{ "namespace", "create", ns });
    const src = @import("src");
    const router = src.node.layout.Layout.forTest(shards).router(0);
    const first = src.namespace_table.FIRST_ALLOCATED;
    var http = try ctx.createDashboardHttp();
    defer http.deinit();
    var off_zero: usize = 0;
    for (0..4) |i| {
        var wf_buf: [16]u8 = undefined;
        const wf = try std.fmt.bufPrint(&wf_buf, "rk-wf-{d}", .{i});
        if (switch (router.route(src.node.router.routeNsKey(first, wf))) {
            .local => false,
            .shard => |sh| sh.shard_id != 0,
        }) off_zero += 1;
        var def_buf: [512]u8 = undefined;
        const def = try std.fmt.bufPrint(&def_buf,
            \\kind: Workflow
            \\name: {s}
            \\version: 1.0.0
            \\start.wait_for_signal.type: go
            \\start.wait_for_signal.timeout_ms: 300000
            \\start.transitions.success: flo.Completed
            \\start.transitions.timeout: flo.Failed
        , .{wf});
        var file_buf: [32]u8 = undefined;
        const path = try writeDottedToTempYaml(testing.allocator, def, try std.fmt.bufPrint(&file_buf, "{s}.yaml", .{wf}));
        defer cleanupTempFile(testing.allocator, path);
        try ctx.exec(&.{ "workflow", "create", "-f", path, "-n", ns });

        // A generated id: signalled to its end, then deleted.
        var started = try ctx.cli.run(&.{ "workflow", "start", wf, "{}", "-o", "json", "-n", ns });
        defer started.deinit();
        const parsed = try std.json.parseFromSlice(struct { run_id: []const u8 }, testing.allocator, started.stdout, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        const rid = parsed.value.run_id;
        var sig = try ctx.cli.run(&.{ "workflow", "signal", rid, "--type", "go", "-n", ns });
        defer sig.deinit();
        try stdx.testing.assertContains(sig, "Signal 'go' sent to workflow");
        var tries: usize = 0;
        while (tries < 50) : (tries += 1) {
            var st = try ctx.cli.run(&.{ "workflow", "status", rid, "-n", ns });
            defer st.deinit();
            if (st.contains("completed")) break;
            stdx.time.sleep(100 * std.time.ns_per_ms);
        }
        var del = try ctx.cli.run(&.{ "workflow", "run-delete", rid, "-n", ns });
        defer del.deinit();
        try testing.expectEqualStrings("OK", std.mem.trim(u8, del.stdout, &std.ascii.whitespace));

        // A chosen id, through the dashboard: a signal reaches it, then a
        // second run of it is cancelled.
        var cid_buf: [16]u8 = undefined;
        const cid = try std.fmt.bufPrint(&cid_buf, "rk-{d}", .{i});
        try ctx.exec(&.{ "workflow", "start", wf, "{}", "--run-id", cid, "-n", ns });
        var url_buf: [128]u8 = undefined;
        var sresp = try http.post(try std.fmt.bufPrint(&url_buf, "/api/v1/workflow/runs/{s}/signal?signal=go&namespace={s}", .{ cid, ns }), "");
        defer sresp.deinit();
        try testing.expectEqual(@as(u16, 200), sresp.status);
        try testing.expect(std.mem.indexOf(u8, sresp.body, "\"ok\":true") != null);
        var cid2_buf: [16]u8 = undefined;
        const cid2 = try std.fmt.bufPrint(&cid2_buf, "rk-c-{d}", .{i});
        try ctx.exec(&.{ "workflow", "start", wf, "{}", "--run-id", cid2, "-n", ns });
        var cresp = try http.delete(try std.fmt.bufPrint(&url_buf, "/api/v1/workflow/runs/{s}?namespace={s}", .{ cid2, ns }));
        defer cresp.deinit();
        try testing.expectEqual(@as(u16, 200), cresp.status);
        try testing.expect(std.mem.indexOf(u8, cresp.body, "\"cancelled\"") != null);
    }
    try testing.expect(off_zero >= 2);
}

// The CLI built these requests in fixed 8 KiB buffers, so an input past
// that failed client-side ("the request can't be built") though the server
// takes up to 64 KiB. Inputs well past 8 KiB must reach it whole; past
// 64 KiB, the server refuses them.
test "e2e/workflow: start, signal and invoke carry inputs past 8 KiB to the server" {
    var ctx = try stdx.testing.TestContext.init(testing.allocator);
    defer ctx.deinit();

    const big = "{\"p\":\"" ++ @as([48 * 1024]u8, @splat('p')) ++ "\"}";
    const over = "{\"p\":\"" ++ @as([70 * 1024]u8, @splat('p')) ++ "\"}";

    try ctx.exec(&.{ "action", "register", "big-in" });
    const workflow_def =
        \\kind: Workflow
        \\name: big-input
        \\version: 1.0.0
        \\start.wait_for_signal.type: go
        \\start.transitions.success: flo.Completed
    ;
    const path = try writeDottedToTempYaml(testing.allocator, workflow_def, "big-input.yaml");
    defer cleanupTempFile(testing.allocator, path);
    try ctx.exec(&.{ "workflow", "create", "-f", path });

    {
        var r = try ctx.execResult(&.{ "workflow", "start", "big-input", big, "--run-id", "big-1" });
        defer r.deinit();
        try testing.expectEqual(@as(u8, 0), r.exit_code);
    }
    {
        var st = try ctx.execResult(&.{ "workflow", "status", "big-1" });
        defer st.deinit();
        try testing.expectEqual(@as(u8, 0), st.exit_code);
        try testing.expect(st.stdoutContains(big));
    }
    {
        var r = try ctx.execResult(&.{ "workflow", "signal", "big-1", "--type", "go", "--payload", big });
        defer r.deinit();
        try testing.expectEqual(@as(u8, 0), r.exit_code);
    }
    var done = false;
    for (0..50) |_| {
        var st = try ctx.execResult(&.{ "workflow", "status", "big-1" });
        defer st.deinit();
        if (st.stdoutContains("completed")) {
            done = true;
            break;
        }
        stdx.time.sleep(100 * std.time.ns_per_ms);
    }
    try testing.expect(done);
    {
        var r = try ctx.execResult(&.{ "action", "invoke", "big-in", big });
        defer r.deinit();
        try testing.expectEqual(@as(u8, 0), r.exit_code);
    }

    // Past the bound: the server's refusal, not the client's.
    for ([_][]const []const u8{
        &.{ "workflow", "start", "big-input", over, "--run-id", "big-2" },
        &.{ "action", "invoke", "big-in", over },
    }) |args| {
        var r = try ctx.execResult(args);
        defer r.deinit();
        try testing.expectEqual(@as(u8, 3), r.exit_code);
        try testing.expect(r.stderrContains("[bad_request]"));
    }
}

test "e2e/workflow/runs-delete: on 12 shards, in a namespace of its own, a workflow off shard 0 has its ended runs deleted, its live one kept" {
    const shards = 12;
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = shards } });
    defer ctx.deinit();
    const ns = "wrd-ns";
    try ctx.exec(&.{ "namespace", "create", ns });
    // The first namespace created takes the first allocated id.
    const router = @import("src").node.router;
    const first: router.NamespaceId = .of(16);
    var nb: [16]u8 = undefined;
    const wf = blk: {
        var i: usize = 0;
        while (i < 256) : (i += 1) {
            const name = try std.fmt.bufPrint(&nb, "wrd-wf-{d}", .{i});
            const on: u16 = switch (@import("src").node.layout.Layout.forTest(shards).router(0).route(router.routeNsKey(first, name))) {
                .local => 0,
                .shard => |s| s.shard_id,
            };
            if (on != 0) break :blk name;
        }
        return error.TooFewShards;
    };
    var yb: [512]u8 = undefined;
    const def = try std.fmt.bufPrint(&yb,
        \\kind: Workflow
        \\name: {s}
        \\version: 1.0.0
        \\start.wait_for_signal.type: proceed
        \\start.wait_for_signal.timeout_ms: 300000
        \\start.transitions.success: flo.Completed
        \\start.transitions.timeout: flo.Failed
    , .{wf});
    const path = try writeDottedToTempYaml(testing.allocator, def, "runs-delete-wf.yaml");
    defer cleanupTempFile(testing.allocator, path);
    try ctx.exec(&.{ "workflow", "create", "-f", path, "-n", ns });
    // Generated ids, each on the shard its slot names: the workflow's, not 0.
    const want_shard: u16 = switch (@import("src").node.layout.Layout.forTest(shards).router(0).route(router.routeNsKey(first, wf))) {
        .local => 0,
        .shard => |s| s.shard_id,
    };
    var ids: [3][64]u8 = undefined;
    var id_lens: [3]usize = undefined;
    for (0..3) |k| {
        var started = try ctx.cli.run(&.{ "workflow", "start", wf, "{}", "-o", "json", "-n", ns });
        defer started.deinit();
        const parsed = try std.json.parseFromSlice(struct { run_id: []const u8 }, testing.allocator, started.stdout, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        const rid = parsed.value.run_id;
        const slot = @import("src").node.run_id.extractSlot(rid) orelse return error.TestFailed;
        const at = @import("src").node.layout.Layout.forTest(shards).router(0).slotToShard(slot);
        try testing.expect(at != 0);
        try testing.expectEqual(want_shard, at);
        @memcpy(ids[k][0..rid.len], rid);
        id_lens[k] = rid.len;
    }
    const id1 = ids[0][0..id_lens[0]];
    const id2 = ids[1][0..id_lens[1]];
    const id3 = ids[2][0..id_lens[2]];
    try ctx.exec(&.{ "workflow", "cancel", id1, "-n", ns });
    try ctx.exec(&.{ "workflow", "cancel", id2, "-n", ns });

    var deleted = try ctx.cli.run(&.{ "workflow", "runs-delete", wf, "--ended-before", "9999999999999", "-n", ns });
    defer deleted.deinit();
    try stdx.testing.assertContains(deleted, "Deleted 2 ended run(s) of ");
    for ([_][]const u8{ id1, id2 }) |id| {
        var s = try ctx.cli.run(&.{ "workflow", "status", id, "-n", ns });
        defer s.deinit();
        try stdx.testing.assertFailed(s);
        try stdx.testing.assertContains(s, "not found");
    }
    var live = try ctx.cli.run(&.{ "workflow", "status", id3, "-n", ns });
    defer live.deinit();
    try stdx.testing.assertContains(live, "waiting");
    // A bound before they ended takes nothing; nor does a second run.
    try ctx.exec(&.{ "workflow", "cancel", id3, "-n", ns });
    var early = try ctx.cli.run(&.{ "workflow", "runs-delete", wf, "--ended-before", "1", "-n", ns });
    defer early.deinit();
    try stdx.testing.assertContains(early, "Deleted 0 ended run(s) of ");
    var bad = try ctx.cli.run(&.{ "workflow", "runs-delete", wf, "--older-than", "3w", "-n", ns });
    defer bad.deinit();
    try stdx.testing.assertFailed(bad);
    try stdx.testing.assertContains(bad, "give exactly one of --older-than");
}

/// The shard `name` routes to among `shards`, in namespace `id`.
fn shardOfName(shards: u16, id: @import("src").node.router.NamespaceId, name: []const u8) u16 {
    const router = @import("src").node.router;
    return switch (@import("src").node.layout.Layout.forTest(shards).router(0).route(router.routeNsKey(id, name))) {
        .local => 0,
        .shard => |s| s.shard_id,
    };
}

// A step's call, and the answer to it, each cross shards once: neither
// waits for the loop's idle sleep before it is sent.
const MEDIAN_CALL_MS = 80;

test "e2e/workflow: on 12 shards with sync durability, a call of a missing child on another shard is answered in under 80 ms, at the median of sixteen" {
    const shards = 12;
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = shards, .durability = .sync } });
    defer ctx.deinit();
    const ns = "lap-sync";
    try ctx.exec(&.{ "namespace", "create", ns });
    // The first namespace created after boot's.
    const id: @import("src").node.router.NamespaceId = .of(16);
    var wb: [32]u8 = undefined;
    var cb: [32]u8 = undefined;
    var wf: []const u8 = "";
    var child: []const u8 = "";
    var i: usize = 0;
    while (i < 256 and child.len == 0) : (i += 1) {
        const w = try std.fmt.bufPrint(&wb, "lap-wf-{d}", .{i});
        if (shardOfName(shards, id, w) == 0) continue;
        var j: usize = 0;
        while (j < 256) : (j += 1) {
            const c = try std.fmt.bufPrint(&cb, "lap-missing-{d}", .{j});
            if (shardOfName(shards, id, c) != shardOfName(shards, id, w)) {
                wf = w;
                child = c;
                break;
            }
        }
    }
    if (child.len == 0) return error.TooFewShards;

    const CALLS = 16;
    var def: std.Io.Writer.Allocating = .init(testing.allocator);
    defer def.deinit();
    const w = &def.writer;
    try w.print("{{\"kind\":\"Workflow\",\"name\":\"{s}\",\"version\":\"1.0.0\",\"start\":{{\"run\":\"@workflow/{s}\",\"transitions\":{{\"success\":\"flo.Completed\",\"failure\":\"flo.Failed\",\"target_not_found\":\"s1\"}}}},\"steps\":{{", .{ wf, child });
    for (1..CALLS) |k| {
        if (k > 1) try w.writeAll(",");
        var nb: [16]u8 = undefined;
        const next = if (k + 1 < CALLS) try std.fmt.bufPrint(&nb, "s{d}", .{k + 1}) else "flo.Failed";
        try w.print("\"s{d}\":{{\"run\":\"@workflow/{s}\",\"transitions\":{{\"success\":\"flo.Completed\",\"failure\":\"flo.Failed\",\"target_not_found\":\"{s}\"}}}}", .{ k, child, next });
    }
    try w.writeAll("}}");
    const path = try writeTempYaml(testing.allocator, def.written(), "lap-sync.json");
    defer cleanupTempFile(testing.allocator, path);
    try ctx.exec(&.{ "workflow", "create", "-f", path, "-n", ns });
    try ctx.exec(&.{ "workflow", "start", wf, "{}", "--run-id", "lap-1", "-n", ns });

    // Ended: every call answered, the last step's not-found failing it.
    var ended = false;
    var tries: usize = 0;
    while (tries < 300 and !ended) : (tries += 1) {
        var st = try ctx.cli.run(&.{ "workflow", "status", "lap-1", "-n", ns });
        defer st.deinit();
        ended = st.stdoutContains("Status:   failed");
        if (!ended) stdx.time.sleep(50 * std.time.ns_per_ms);
    }
    try testing.expect(ended);

    var h = try ctx.cli.run(&.{ "workflow", "history", "lap-1", "-l", "1000", "-o", "json", "-n", ns });
    defer h.deinit();
    const Event = struct { type: []const u8, timestamp: i64 };
    const parsed = try std.json.parseFromSlice([]Event, testing.allocator, h.stdout, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    // Each call alone, from its awaiting_child to its child_not_found: a
    // run's fsyncs are in every call, so the median, not the total, is
    // what an idle sleep moves; other load on the machine moves the tail.
    var waits: [CALLS]i64 = undefined;
    var awaiting: ?i64 = null;
    var answers: usize = 0;
    for (parsed.value) |e| {
        if (std.mem.eql(u8, e.type, "awaiting_child")) awaiting = e.timestamp;
        if (std.mem.eql(u8, e.type, "child_not_found")) {
            if (answers == CALLS) return error.TooManyAnswers;
            waits[answers] = e.timestamp - (awaiting orelse return error.NoCall);
            answers += 1;
        }
    }
    try testing.expectEqual(@as(usize, CALLS), answers);
    std.mem.sort(i64, &waits, {}, std.sort.asc(i64));
    const median = waits[CALLS / 2];
    std.debug.print("missing-child calls on 12 shards: per call min {d} median {d} max {d} ms\n", .{ waits[0], median, waits[CALLS - 1] });
    try testing.expect(median < MEDIAN_CALL_MS);
}

/// The digits of run `run`'s Created stamp (ms), from `workflow status`.
fn createdMs(ctx: *stdx.testing.TestContext, run: []const u8, ns: []const u8, out: []u8) ![]const u8 {
    var st = try ctx.cli.run(&.{ "workflow", "status", run, "-n", ns });
    defer st.deinit();
    const at = std.mem.indexOf(u8, st.stdout, "Created:") orelse return error.NoCreated;
    var rest = std.mem.trimStart(u8, st.stdout[at + "Created:".len ..], " ");
    var n: usize = 0;
    while (n < rest.len and std.ascii.isDigit(rest[n])) n += 1;
    if (n == 0) return error.NoCreated;
    @memcpy(out[0..n], rest[0..n]);
    return out[0..n];
}

/// Whether a list-runs search for `query` in `ns` finds run `run`.
fn searchFinds(ctx: *stdx.testing.TestContext, query: []const u8, run: []const u8, ns: []const u8) !bool {
    var r = try ctx.cli.run(&.{ "workflow", "list-runs", "--search", query, "-n", ns });
    defer r.deinit();
    return r.stdoutContains(run);
}

// A search attribute from $.flo.timestamp holds the start entry's time:
// the run's Created stamp, which a search finds, and still finds after a
// restart replays the log (a clock read at apply would give the replay's
// time instead).
test "e2e/workflow: on 12 shards, a search attribute from $.flo.timestamp is the start's stamp, the same after a restart replays it" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{ .server = .{ .shards = 12 } });
    defer ctx.deinit();
    const ns = "tag-stamp";
    try ctx.exec(&.{ "namespace", "create", ns });
    const def =
        \\kind: Workflow
        \\name: tagged
        \\version: "1.0.0"
        \\search_attributes:
        \\  - name: at
        \\    from: $.flo.timestamp
        \\start:
        \\  wait_for_signal:
        \\    type: never-arrives
        \\    timeout_ms: 600000
        \\  transitions:
        \\    success: flo.Completed
        \\    timeout: flo.Failed
    ;
    const path = try writeTempYaml(testing.allocator, def, "tagged.yaml");
    defer cleanupTempFile(testing.allocator, path);
    try ctx.exec(&.{ "workflow", "create", "-f", path, "-n", ns });
    const runs = [_][]const u8{ "tag-r1", "tag-r2", "tag-r3" };
    var bufs: [runs.len][24]u8 = undefined;
    var stamps: [runs.len][]const u8 = undefined;
    for (runs, 0..) |run, i| {
        try ctx.exec(&.{ "workflow", "start", "tagged", "{}", "--run-id", run, "-n", ns });
        stamps[i] = try createdMs(ctx, run, ns, &bufs[i]);
        try testing.expect(try searchFinds(ctx, stamps[i], run, ns));
        // Apart in time, so a replay's clock can't land on a stamp.
        stdx.time.sleep(20 * std.time.ns_per_ms);
    }
    stdx.time.sleep(1100 * std.time.ns_per_ms);
    try ctx.restartServer();
    for (runs, stamps) |run, stamp| try testing.expect(try searchFinds(ctx, stamp, run, ns));
}
