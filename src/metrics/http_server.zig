//! HTTP Metrics Server
//!
//! Lightweight HTTP server for Prometheus metrics scraping.
//! Listens on a dedicated port and serves GET /metrics, and the node's
//! probes: /health (the process answers), /ready (every shard can serve)
//! and /status (each shard's state).
//!
//! Usage:
//! ```zig
//! var server = HttpMetricsServer.init(allocator, 9001, "127.0.0.1", registry);
//! try server.start();
//! // ... later ...
//! server.stop();
//! server.deinit();
//! ```

const std = @import("std");
const stdx = @import("stdx");
const Allocator = std.mem.Allocator;
const MetricsRegistry = @import("registry.zig").MetricsRegistry;
const http = @import("../util/http/mod.zig");
const NodeHealth = @import("../node/health.zig").NodeHealth;
const listen = @import("../config/listen.zig");

pub const HttpMetricsServer = struct {
    const Self = @This();

    allocator: Allocator,
    port: u16,
    bind: []const u8,
    registry: *MetricsRegistry,
    /// `[server] plaintext_clients = "trusted-network"`: without it the
    /// listener stays on loopback, as it asks no one who they are.
    trusted_network: bool = false,
    /// Each shard's published state; null in a test with no shards.
    health: ?*const NodeHealth = null,
    listener: ?std.posix.socket_t = null,
    thread: ?std.Thread = null,
    running: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),

    pub fn init(allocator: Allocator, port: u16, bind: []const u8, registry: *MetricsRegistry) Self {
        return .{
            .allocator = allocator,
            .port = port,
            .bind = bind,
            .registry = registry,
        };
    }

    pub fn deinit(self: *Self) void {
        self.stop();
        if (self.listener) |sock| {
            _ = std.c.close(sock);
            self.listener = null;
        }
    }

    pub fn start(self: *Self) !void {
        // Create listening socket.
        const sock = try stdx.net.sysSocket(std.posix.AF.INET, std.posix.SOCK.STREAM, 0);
        errdefer _ = std.c.close(sock);

        // Allow address reuse
        const one: u32 = 1;
        try std.posix.setsockopt(sock, std.posix.SOL.SOCKET, std.posix.SO.REUSEADDR, std.mem.asBytes(&one));

        const bind_ip = switch (listen.bindRule(self.bind, self.trusted_network)) {
            .ok => |ip| ip,
            .invalid => return error.InvalidBindAddress,
            .untrusted => return error.UntrustedBind,
        };
        const addr = stdx.net.SocketAddrV4.initIp4(bind_ip, self.port);
        try stdx.net.sysBind(sock, addr.anyPtr(), addr.anyLen());
        try stdx.net.sysListen(sock, 16);
        // Port 0 asks the OS for one; from here on `port` is the one bound.
        self.port = (try stdx.net.sysLocalIp4(sock)).port;

        self.listener = sock;
        self.running.store(true, .release);

        // On a spawn failure the errdefer above closes `sock`, so clear the
        // fields that would otherwise make a later deinit()->stop() close a
        // recycled fd number.
        self.thread = std.Thread.spawn(.{}, serverLoop, .{self}) catch |err| {
            self.listener = null;
            self.running.store(false, .release);
            return err;
        };

        std.log.info("Metrics HTTP server listening on {s}:{d}", .{ self.bind, self.port });
    }

    pub fn stop(self: *Self) void {
        if (!self.running.load(.acquire)) return;

        self.running.store(false, .release);

        // Close listener to unblock accept
        if (self.listener) |sock| {
            // Shutdown first to interrupt any blocked accept()
            _ = std.c.shutdown(sock, 2); // SHUT_RDWR
            _ = std.c.close(sock);
            self.listener = null;
        }

        // Wait for thread (should exit quickly now)
        if (self.thread) |t| {
            t.join();
            self.thread = null;
        }

        std.log.info("Metrics HTTP server stopped", .{});
    }

    fn serverLoop(self: *Self) void {
        const listener = self.listener orelse return;
        http.serve.serve(self.allocator, listener, &self.running, self, http.serve.MAX_HEAD);
    }

    /// A request from the accept loop, read whole.
    pub fn handle(self: *Self, client: std.posix.socket_t, request: []const u8) void {
        self.handleRequest(client, request) catch |err| {
            std.log.debug("Metrics HTTP: request error: {}", .{err});
        };
    }

    const writeAll = http.serve.writeAll;

    fn handleRequest(self: *Self, client: std.posix.socket_t, request: []const u8) !void {
        const parsed = http.parseRequest(request) orelse
            return http.writeResponse(client, .bad_request, .text, "Bad Request\n");
        if (parsed.pathStartsWith("/metrics")) {
            try self.sendMetrics(client);
        } else if (std.mem.eql(u8, parsed.path, "/health") or std.mem.eql(u8, parsed.path, "/")) {
            try http.writeResponse(client, .ok, .text, "ok\n");
        } else if (std.mem.eql(u8, parsed.path, "/ready")) {
            try self.sendReady(client);
        } else if (std.mem.eql(u8, parsed.path, "/status")) {
            try self.sendStatus(client);
        } else {
            try http.writeResponse(client, .not_found, .text, "Not Found\n");
        }
    }

    fn sendMetrics(self: *Self, client: std.posix.socket_t) !void {
        const body = try self.registry.exportPrometheus(self.allocator);
        defer self.allocator.free(body);

        var header_buf: [256]u8 = undefined;
        const header = http.formatResponseHeaders(&header_buf, .ok, .prometheus, body.len) orelse
            return error.BufferTooSmall;

        try writeAll(client, header);
        try writeAll(client, body);
    }

    fn sendReady(self: *Self, client: std.posix.socket_t) !void {
        const h = self.health orelse return http.writeResponse(client, .service_unavailable, .text, "loading\n");
        const r = h.readiness();
        var buf: [32]u8 = undefined;
        const body = std.fmt.bufPrint(&buf, "{s}\n", .{r.word}) catch unreachable;
        try http.writeResponse(client, if (r.ready) .ok else .service_unavailable, .text, body);
    }

    fn sendStatus(self: *Self, client: std.posix.socket_t) !void {
        const h = self.health orelse return http.writeResponse(client, .service_unavailable, .text, "loading\n");
        var out: std.Io.Writer.Allocating = .init(self.allocator);
        defer out.deinit();
        h.writeStatus(&out.writer, self.registry) catch return error.OutOfMemory;
        try http.writeResponse(client, .ok, .json, out.written());
    }

    /// Get the actual bound port (useful when port was 0)
    pub fn getBoundPort(self: *const Self) !u16 {
        const sock = self.listener orelse return error.NotListening;
        var addr: std.posix.sockaddr.in = undefined;
        var len: std.posix.socklen_t = @sizeOf(std.posix.sockaddr.in);
        if (std.c.getsockname(sock, @ptrCast(&addr), &len) != 0) return error.GetSockNameFailed;
        return std.mem.bigToNative(u16, addr.port);
    }
};

// =============================================================================
// Tests
// =============================================================================

test "HttpMetricsServer: start refuses a bind off loopback without the declaration, and one that doesn't parse" {
    var registry = MetricsRegistry.init(std.testing.allocator);
    defer registry.deinit();
    for ([_]struct { bind: []const u8, trusted: bool, want: anyerror }{
        .{ .bind = "0.0.0.0", .trusted = false, .want = error.UntrustedBind },
        .{ .bind = "10.0.0.1", .trusted = false, .want = error.UntrustedBind },
        .{ .bind = "::1", .trusted = true, .want = error.InvalidBindAddress },
    }) |c| {
        var srv = HttpMetricsServer.init(std.testing.allocator, 0, c.bind, &registry);
        defer srv.deinit();
        srv.trusted_network = c.trusted;
        try std.testing.expectError(c.want, srv.start());
    }
}

test "HttpMetricsServer basic functionality" {
    const allocator = std.testing.allocator;

    var registry = @import("registry.zig").MetricsRegistry.init(allocator);
    defer registry.deinit();

    var server = HttpMetricsServer.init(allocator, 0, "127.0.0.1", &registry); // Port 0 = auto-assign
    defer server.deinit();

    try server.start();
    const port = try server.getBoundPort();

    // Make HTTP request.
    const net = stdx.net;
    const stream = try net.tcpConnectToAddress(net.Address.initIp4(.{ 127, 0, 0, 1 }, port));
    defer stream.close();

    _ = try stream.write("GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n");

    // Read until the peer closes. A single read() races the server: the
    // response can arrive split across segments, which made this test fail
    // roughly two runs in three under the full suite.
    var response_buf: [8192]u8 = undefined;
    var response_len: usize = 0;
    while (response_len < response_buf.len) {
        const n = stream.read(response_buf[response_len..]) catch break;
        if (n == 0) break;
        response_len += n;
    }
    const response = response_buf[0..response_len];

    // Verify response
    try std.testing.expect(std.mem.indexOf(u8, response, "200 OK") != null);
    try std.testing.expect(std.mem.indexOf(u8, response, "flo_connections_current") != null);

    server.stop();
}
