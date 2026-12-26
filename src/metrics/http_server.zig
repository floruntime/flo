//! HTTP Metrics Server
//!
//! Lightweight HTTP server for Prometheus metrics scraping.
//! Listens on a dedicated port and serves GET /metrics, and the node's
//! probes: /health (the process answers), /ready (every shard can serve)
//! and /status (each shard's state). Who may read /metrics and /status is
//! `gate.zig`'s to say; the probes answer anyone.
//!
//! Usage:
//! ```zig
//! var server = HttpMetricsServer.init(allocator, 9001, "127.0.0.1", registry, true);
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
const Gate = @import("gate.zig").Gate;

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
    gate: Gate,
    listener: ?std.posix.socket_t = null,
    thread: ?std.Thread = null,
    running: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),

    pub fn init(allocator: Allocator, port: u16, bind: []const u8, registry: *MetricsRegistry, asks_keys: bool) Self {
        return .{
            .allocator = allocator,
            .port = port,
            .bind = bind,
            .registry = registry,
            .gate = .{ .asks_keys = asks_keys },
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
        // By the address, not the caller's: on 0.0.0.0 a proxy on this
        // machine would look local.
        self.gate.on_loopback = bind_ip[0] == 127;
        const addr = stdx.net.SocketAddrV4.initIp4(bind_ip, self.port);
        try stdx.net.sysBind(sock, addr.anyPtr(), addr.anyLen());
        try stdx.net.sysListen(sock, http.serve.BACKLOG);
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

        // The loop looks at `running` at least every 100 ms.
        if (self.thread) |t| {
            t.join();
            self.thread = null;
        }
        // Not before: the loop would poll and accept on whatever got the
        // number next.
        if (self.listener) |sock| {
            _ = std.c.close(sock);
            self.listener = null;
        }

        std.log.info("Metrics HTTP server stopped", .{});
    }

    fn serverLoop(self: *Self) void {
        const listener = self.listener orelse return;
        defer self.gate.letGo();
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
        // Judged before the page is built, so a refusal costs little.
        if (std.mem.eql(u8, parsed.path, "/metrics")) {
            if (try self.refused(client, parsed.headers_raw)) return;
            try self.sendMetrics(client);
        } else if (std.mem.eql(u8, parsed.path, "/health") or std.mem.eql(u8, parsed.path, "/")) {
            try http.writeResponse(client, .ok, .text, "ok\n");
        } else if (std.mem.eql(u8, parsed.path, "/ready")) {
            try self.sendReady(client);
        } else if (std.mem.eql(u8, parsed.path, "/status")) {
            if (try self.refused(client, parsed.headers_raw)) return;
            try self.sendStatus(client);
        } else {
            try http.writeResponse(client, .not_found, .text, "Not Found\n");
        }
    }

    fn refused(self: *Self, client: std.posix.socket_t, headers: []const u8) !bool {
        switch (self.gate.judge(headers)) {
            .ok => return false,
            .not_local => try http.writeResponse(client, .misdirected_request, .text, "Served to this machine only: the Host must be localhost, 127.0.0.1 or [::1], and the request can't come through a proxy\n"),
            .not_ready => try http.writeResponse(client, .service_unavailable, .text, "Keys can't be checked right now; try again\n"),
            // The same bytes whatever is wrong with the key.
            .bad_key => try writeAll(client, BAD_KEY),
            .no_grant => try http.writeResponse(client, .forbidden, .text, "This key may not read every namespace: it needs a grant on *\n"),
        }
        return true;
    }

    const BAD_KEY_TEXT = "Send a key this server accepts, as 'Authorization: Bearer <key>'\n";
    const BAD_KEY = std.fmt.comptimePrint("HTTP/1.1 401 Unauthorized\r\nWWW-Authenticate: Bearer\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: {d}\r\nConnection: close\r\n\r\n{s}", .{ BAD_KEY_TEXT.len, BAD_KEY_TEXT });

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
        var srv = HttpMetricsServer.init(std.testing.allocator, 0, c.bind, &registry, false);
        defer srv.deinit();
        srv.trusted_network = c.trusted;
        try std.testing.expectError(c.want, srv.start());
    }
}

test "HttpMetricsServer basic functionality" {
    const allocator = std.testing.allocator;

    var registry = @import("registry.zig").MetricsRegistry.init(allocator);
    defer registry.deinit();

    var server = HttpMetricsServer.init(allocator, 0, "127.0.0.1", &registry, false); // Port 0 = auto-assign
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

const hub_mod = @import("../access/hub.zig");
const key_text = @import("../access/key_text.zig");

/// Sends `req` and returns the answer, as much as `out` holds, until the
/// server closes.
fn ask(port: u16, req: []const u8, out: []u8) ![]const u8 {
    const stream = try stdx.net.tcpConnectToAddress(stdx.net.Address.initIp4(.{ 127, 0, 0, 1 }, port));
    defer stream.close();
    try stream.writeAll(req);
    var got: usize = 0;
    while (got < out.len) {
        const n = stream.read(out[got..]) catch break;
        if (n == 0) break;
        got += n;
    }
    return out[0..got];
}

fn expectStatus(port: u16, req: []const u8, status: []const u8) !void {
    var out: [4096]u8 = undefined;
    const answer = try ask(port, req, &out);
    errdefer std.debug.print("{s}\n -> {s}\n", .{ req, answer });
    try std.testing.expect(answer.len >= 12);
    try std.testing.expectEqualStrings(status, answer[9..12]);
}

test "HttpMetricsServer: on loopback /metrics and /status are for requests that name this machine, and the probes for any" {
    var registry = MetricsRegistry.init(std.testing.allocator);
    defer registry.deinit();
    var server = HttpMetricsServer.init(std.testing.allocator, 0, "127.0.0.1", &registry, false);
    defer server.deinit();
    try server.start();
    const port = server.port;
    inline for (.{ "/metrics", "/status" }) |path| {
        // No shards here, so /status says it is loading once it is let in.
        const in = if (comptime std.mem.eql(u8, path, "/metrics")) "200" else "503";
        try expectStatus(port, "GET " ++ path ++ " HTTP/1.1\r\nHost: localhost\r\n\r\n", in);
        try expectStatus(port, "GET " ++ path ++ "?x=1 HTTP/1.1\r\nHost: 127.0.0.1:9001\r\n\r\n", in);
        try expectStatus(port, "GET " ++ path ++ " HTTP/1.1\r\nHost: flo.example\r\n\r\n", "421");
        try expectStatus(port, "GET " ++ path ++ "?x=1 HTTP/1.1\r\nHost: flo.example\r\n\r\n", "421");
        try expectStatus(port, "GET " ++ path ++ " HTTP/1.0\r\n\r\n", "421");
        try expectStatus(port, "GET " ++ path ++ " HTTP/1.1\r\nHost: localhost\r\nX-Forwarded-For: 10.0.0.1\r\n\r\n", "421");
    }
    try expectStatus(port, "GET /metricsx HTTP/1.1\r\nHost: localhost\r\n\r\n", "404");
    inline for (.{ "/", "/health" }) |path| try expectStatus(port, "GET " ++ path ++ " HTTP/1.1\r\nHost: flo.example\r\n\r\n", "200");
    try expectStatus(port, "GET /ready HTTP/1.0\r\n\r\n", "503");
}

test "HttpMetricsServer: every key that isn't accepted gets the same bytes, and a flood of them leaves /health answered" {
    var f = @import("../access/machine.zig").Fixture.init(0);
    defer f.deinit();
    const hub = try hub_mod.Hub.createWith(std.testing.allocator, 1, .require, true);
    defer hub.destroy();
    var l0: hub_mod.Local = .{};
    defer l0.deinit(hub);
    var texts: [3][key_text.LEN]u8 = undefined;
    for (&texts, [_]u64{ 10, 10, 9 }, 1..) |*t, id, n| key_text.format(t, id, &@as([32]u8, @splat(@intCast(n))));
    _ = try f.principalCreate(1, 1, "scraper", &.{.{ .role = .reader, .pattern = "*" }});
    const good = key_text.parse(&texts[0]).?;
    _ = try f.run(@import("../protocol/access_entries.zig").KeyCreate, .access_key_create, 2, .{ .key_id = 10, .principal_id = 1, .sha256 = &good.sha256 });
    var b: hub_mod.Builder = .{ .dirty = true };
    try b.buildAll(hub, &l0, f.read(), 2, 2, 0);

    var registry = MetricsRegistry.init(std.testing.allocator);
    defer registry.deinit();
    var server = HttpMetricsServer.init(std.testing.allocator, 0, "127.0.0.1", &registry, true);
    defer server.deinit();
    try server.start();
    // As one bound off loopback, on a node that asks for keys. No request
    // has come yet.
    server.gate.on_loopback = false;
    server.gate.open(hub);

    const form = "GET /metrics HTTP/1.1\r\nHost: flo.example\r\nAuthorization: Bearer {s}\r\n\r\n";
    var reqs: [3][256]u8 = undefined;
    var lens: [3]usize = undefined;
    for (&reqs, &lens, &texts) |*r, *n, *t| n.* = (try std.fmt.bufPrint(r, form, .{t})).len;
    try expectStatus(server.port, reqs[0][0..lens[0]], "200");
    var outs: [3][512]u8 = undefined;
    const wrong_secret = try ask(server.port, reqs[1][0..lens[1]], &outs[0]);
    const unknown = try ask(server.port, reqs[2][0..lens[2]], &outs[1]);
    const none = try ask(server.port, "GET /status HTTP/1.1\r\nHost: localhost\r\n\r\n", &outs[2]);
    try std.testing.expect(std.mem.startsWith(u8, wrong_secret, "HTTP/1.1 401 "));
    try std.testing.expect(std.mem.indexOf(u8, wrong_secret, "\r\nWWW-Authenticate: Bearer\r\n") != null);
    try std.testing.expectEqualStrings(wrong_secret, unknown);
    try std.testing.expectEqualStrings(wrong_secret, none);

    const Flood = struct {
        fn run(port: u16, req: []const u8, stop: *const std.atomic.Value(bool)) void {
            var out: [512]u8 = undefined;
            while (!stop.load(.acquire)) _ = ask(port, req, &out) catch stdx.time.sleep(std.time.ns_per_ms);
        }
    };
    var stop = std.atomic.Value(bool).init(false);
    var threads: [4]std.Thread = undefined;
    var started: usize = 0;
    defer for (threads[0..started]) |t| t.join();
    defer stop.store(true, .release);
    for (&threads) |*t| {
        t.* = try std.Thread.spawn(.{}, Flood.run, .{ server.port, reqs[1][0..lens[1]], &stop });
        started += 1;
    }
    // The best of five, so that a loaded machine doesn't fail it.
    var best: u64 = std.math.maxInt(u64);
    for (0..5) |_| {
        const start = stdx.time.monotonicMs();
        try expectStatus(server.port, "GET /health HTTP/1.1\r\nHost: x\r\n\r\n", "200");
        best = @min(best, stdx.time.monotonicMs() - start);
    }
    try std.testing.expect(best < 1_000);
}
