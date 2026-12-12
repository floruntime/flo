//! HTTP API E2E Tests
//!
//! Tests for Flo's REST API endpoints (dashboard API).
//! Requires dashboard to be enabled in server config.

const std = @import("std");
const testing = std.testing;
const stdx = @import("stdx");

// =============================================================================
// Health Check Tests
// =============================================================================

test "e2e/http: health check returns 200" {
    // Enable dashboard for HTTP tests
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .dashboard_enabled = true },
    });
    defer ctx.deinit();

    var http = try ctx.createDashboardHttp();
    defer http.deinit();

    var resp = try http.get("/health");
    defer resp.deinit();

    try testing.expectEqual(@as(u16, 200), resp.status);
}

test "e2e/http: health check body contains ok" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .dashboard_enabled = true },
    });
    defer ctx.deinit();

    var http = try ctx.createDashboardHttp();
    defer http.deinit();

    var resp = try http.get("/health");
    defer resp.deinit();

    try testing.expect(resp.succeeded());
    // Health endpoint typically returns simple OK or JSON status
    try testing.expect(resp.body.len > 0);
}

// =============================================================================
// API Endpoints Tests
// =============================================================================

test "e2e/http: cluster stats endpoint" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .dashboard_enabled = true },
    });
    defer ctx.deinit();

    var http = try ctx.createDashboardHttp();
    defer http.deinit();

    var resp = try http.get("/api/v1/cluster/stats");
    defer resp.deinit();

    try testing.expectEqual(@as(u16, 200), resp.status);
    try testing.expect(resp.isJson());
}

test "e2e/http: namespaces list endpoint" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .dashboard_enabled = true },
    });
    defer ctx.deinit();

    var http = try ctx.createDashboardHttp();
    defer http.deinit();

    var resp = try http.get("/api/v1/namespaces");
    defer resp.deinit();

    try testing.expectEqual(@as(u16, 200), resp.status);
    try testing.expect(resp.isJson());
}

test "e2e/http: the console lists namespaces from the node's own table, and creates none" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .dashboard_enabled = true },
    });
    defer ctx.deinit();
    // Created over the admin socket and never written to, so only the
    // node's namespace table knows it.
    try ctx.exec(&.{ "namespace", "create", "ops" });

    var http = try ctx.createDashboardHttp();
    defer http.deinit();
    var list = try http.get("/api/v1/namespaces");
    defer list.deinit();
    try testing.expectEqual(@as(u16, 200), list.status);
    try testing.expect(list.bodyContains("\"name\":\"ops\""));
    try testing.expect(list.bodyContains("\"name\":\"default\""));
    // Names and the console's own counts only: nothing of the catalog's.
    try testing.expect(!list.bodyContains("quota"));

    var create = try http.post("/api/v1/namespaces", "{\"name\":\"made-by-console\"}");
    defer create.deinit();
    try testing.expectEqual(@as(u16, 405), create.status);
    var info = try ctx.cli.run(&.{ "namespace", "info", "made-by-console" });
    defer info.deinit();
    try testing.expectEqual(@as(u8, 1), info.exit_code);
}

test "e2e/http: streams list endpoint" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .dashboard_enabled = true },
    });
    defer ctx.deinit();

    var http = try ctx.createDashboardHttp();
    defer http.deinit();

    var resp = try http.get("/api/v1/streams");
    defer resp.deinit();

    try testing.expectEqual(@as(u16, 200), resp.status);
    try testing.expect(resp.isJson());
}

test "e2e/http: queues list endpoint" {
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .dashboard_enabled = true },
    });
    defer ctx.deinit();

    var http = try ctx.createDashboardHttp();
    defer http.deinit();

    var resp = try http.get("/api/v1/queues");
    defer resp.deinit();

    try testing.expectEqual(@as(u16, 200), resp.status);
    try testing.expect(resp.isJson());
}

// =============================================================================
// Unknown Endpoint Tests
// =============================================================================

test "e2e/http: unknown endpoint handled by SPA" {
    // Note: Dashboard is an SPA that serves index.html for unknown routes,
    // so unknown API paths return 200 (HTML) rather than 404
    var ctx = try stdx.testing.TestContext.initWithConfig(testing.allocator, .{
        .server = .{ .dashboard_enabled = true },
    });
    defer ctx.deinit();

    var http = try ctx.createDashboardHttp();
    defer http.deinit();

    var resp = try http.get("/api/v1/nonexistent");
    defer resp.deinit();

    // SPA serves HTML for unknown routes
    try testing.expectEqual(@as(u16, 200), resp.status);
}
