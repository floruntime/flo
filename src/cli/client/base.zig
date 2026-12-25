//! Base Client - Core TCP connection and request/response handling
//!
//! This module provides the foundational Client struct and low-level
//! protocol communication. Primitive-specific operations (KV, Queue, etc.)
//! are in separate modules that use this base client.

const std = @import("std");
const Allocator = std.mem.Allocator;
const posix = std.posix;
const stdx = @import("stdx");
const stdx_net = stdx.net;
const proto = @import("../../protocol/proto.zig");
const ops = @import("../../protocol/ops.zig");
const RequestBuilder = @import("../../protocol/request_builder.zig").RequestBuilder;
const key_text = @import("../../access/key_text.zig");

/// Default connection timeout in seconds
const CONNECTION_TIMEOUT_SEC: u32 = 5;
/// Default read/write timeout in seconds
const IO_TIMEOUT_SEC: u32 = 30;

/// Response from the server
pub const Response = struct {
    status: proto.StatusCode,
    data: []const u8,
    allocator: Allocator,
    /// The answer read state its shard couldn't bring up to date
    /// (`RESPONSE_STALE`): writes since may be missing from it.
    stale: bool = false,

    pub fn deinit(self: *Response) void {
        if (self.data.len > 0) {
            self.allocator.free(self.data);
        }
    }

    /// Check if this is an error response
    pub fn isError(self: Response) bool {
        return self.status != .ok;
    }

    /// Check if this is a not-found response
    pub fn isNotFound(self: Response) bool {
        return self.status == .not_found;
    }

    /// The answer's data as it came, when ok and not empty.
    pub fn asRawData(self: Response) ?[]const u8 {
        if (self.status == .ok and self.data.len > 0) {
            return self.data;
        }
        return null;
    }

    /// A refusal's body, or null for an ok answer or one that isn't a
    /// refusal body.
    pub fn refused(self: Response) ?proto.Refusal {
        if (self.status == .ok) return null;
        return proto.Refusal.decode(self.data) catch null;
    }

    /// Why the server refused, or `unclassified` when it didn't say.
    pub fn reason(self: Response) proto.Reason {
        return if (self.refused()) |r| r.reason else .unclassified;
    }

    /// The server's message for a refusal, or one for its status when it
    /// gave none.
    pub fn errorMessage(self: Response) []const u8 {
        if (self.refused()) |r| if (r.message.len > 0) return r.message;
        return switch (self.status) {
            .ok => "OK",
            .error_generic => "Generic error",
            .not_found => "Not found",
            .bad_request => "Bad request",
            .cross_core_transaction => "Cross-core transaction not supported",
            .no_active_transaction => "No active transaction",
            .group_locked => "Consumer group is locked (exclusive mode)",
            .unauthorized => "Unauthorized",
            .forbidden => "The key may not do this in this namespace",
            .conflict => "Conflict",
            .internal_error => "Internal server error",
            .overloaded => "Server overloaded",
            .rate_limited => "Rate limit exceeded",
            .unavailable => "Unavailable",
            .outcome_pending => "Committed, not applied: its shard halted — do not resend it unchanged",
            .no_namespace => "Namespace not found",
            .limit => "At a limit on what the node holds",
            _ => "Unknown error",
        };
    }
};

/// The version and table hash a server answered with when they weren't this
/// build's (`error.TableMismatch`), for the CLI to name: the error alone
/// can't carry them.
pub var foreign_server: ?struct { version: u8, table_hash: u64 } = null;

/// The length an answer claimed when it was over what an answer can hold
/// (`error.AnswerTooLarge`), for the CLI to name.
pub var oversized_answer: u32 = 0;

/// Where the CLI warns, once per process, that an answer read stale state.
/// Null says nothing: the server's own loopback clients and tests read
/// answers that aren't shown to anyone as they come.
pub var stale_warning_fd: ?std.posix.fd_t = null;
var stale_warned = false;

pub const STALE_WARNING = "Warning: this answer may be out of date: the shard that served it is halted, diverged or can't read its log, so writes since may be missing from it. The node's /status says why.\n";

/// Finds the key to present to an address, set by the CLI for its commands.
/// Null sends none: the server's own loopback clients must not act with a key
/// found in the environment it was started from.
pub var key_source: ?*const fn (address: stdx_net.Address, out: *key_text.Held) KeyError!void = null;
pub const KeyError = error{ KeyOffLoopback, KeyMalformed, CredentialsUnusable };

/// Warn again at the next stale answer: the REPL warns once per line.
pub fn rearmStaleWarning() void {
    stale_warned = false;
}

fn noteStale() void {
    const fd = stale_warning_fd orelse return;
    if (stale_warned) return;
    stale_warned = true;
    _ = @import("stdx").io.writeFd(fd, STALE_WARNING);
}

/// Flo Protocol Client
pub const Client = struct {
    allocator: Allocator,
    endpoint: []const u8,
    stream: ?@import("stdx").net.Stream = null,
    builder: RequestBuilder,
    /// The server's message for the last request that failed with
    /// `error.ServerError`, which a caller has no response to read it from.
    server_error_buf: [256]u8 = undefined,
    server_error_len: usize = 0,
    server_error_status: proto.StatusCode = .ok,
    server_error_reason: proto.Reason = .unclassified,
    /// Read an answer that the namespace doesn't exist as one that the item
    /// isn't found: for a reader that shows a namespace never created as
    /// holding nothing (the dashboard), not for the CLI, which says which.
    no_namespace_as_not_found: bool = false,
    /// Look for a key when connecting. Off for a ping, which needs none and
    /// shouldn't fail for one that can't be sent.
    presents_key: bool = true,
    /// The address `connect` last went to.
    address: ?stdx_net.Address = null,
    /// Goes with the connection's first request, which the server judges the
    /// rest by, and is wiped then.
    key: key_text.Held = .{},

    const Self = @This();

    pub fn keepError(self: *Self, response: Response) void {
        const msg = response.errorMessage();
        self.server_error_len = @min(msg.len, self.server_error_buf.len);
        @memcpy(self.server_error_buf[0..self.server_error_len], msg[0..self.server_error_len]);
        self.server_error_status = response.status;
        self.server_error_reason = response.reason();
    }

    pub fn serverError(self: *const Self) []const u8 {
        return self.server_error_buf[0..self.server_error_len];
    }

    pub fn init(allocator: Allocator, endpoint: []const u8) Self {
        return .{
            .allocator = allocator,
            .endpoint = endpoint,
            .builder = RequestBuilder.init(allocator),
        };
    }

    pub fn deinit(self: *Self) void {
        self.key.wipe();
        if (self.stream) |s| {
            s.close();
        }
    }

    /// Connect to the Flo server
    pub fn connect(self: *Self) !void {
        // Parse endpoint. Support both "host:port" and IPv6 bracketed form "[::1]:port".
        var host: []const u8 = undefined;
        var port_str: []const u8 = undefined;

        if (self.endpoint.len > 0 and self.endpoint[0] == '[') {
            const close_idx = std.mem.indexOf(u8, self.endpoint, "]") orelse return error.InvalidEndpoint;
            host = self.endpoint[1..close_idx];
            if (close_idx + 1 >= self.endpoint.len or self.endpoint[close_idx + 1] != ':') return error.InvalidEndpoint;
            port_str = self.endpoint[close_idx + 2 ..];
        } else {
            const colon_idx = std.mem.indexOf(u8, self.endpoint, ":") orelse return error.InvalidEndpoint;
            host = self.endpoint[0..colon_idx];
            port_str = self.endpoint[colon_idx + 1 ..];
        }
        const port = try std.fmt.parseInt(u16, port_str, 10);

        // Connect
        const address = try resolveEndpointAddress(host, port);
        self.address = address;
        self.key.wipe();
        if (self.presents_key) if (key_source) |find| try find(address, &self.key);
        self.stream = @import("stdx").net.tcpConnectToAddress(address) catch |err| {
            return switch (err) {
                error.ConnectionRefused => error.ConnectionRefused,
                error.ConnectionTimedOut => error.ConnectionTimedOut,
                error.NetworkUnreachable => error.NetworkUnreachable,
                else => err,
            };
        };

        // Set socket timeouts so we don't hang forever
        const stream = self.stream.?;
        const read_timeout = posix.timeval{ .sec = @intCast(IO_TIMEOUT_SEC), .usec = 0 };
        const write_timeout = posix.timeval{ .sec = @intCast(IO_TIMEOUT_SEC), .usec = 0 };
        stdx_net.setConnectionOption(stream.handle, posix.SOL.SOCKET, posix.SO.RCVTIMEO, std.mem.asBytes(&read_timeout));
        stdx_net.setConnectionOption(stream.handle, posix.SOL.SOCKET, posix.SO.SNDTIMEO, std.mem.asBytes(&write_timeout));
    }

    /// Connect to a node's admin socket at `path`.
    pub fn connectUnix(self: *Self, path: []const u8) !void {
        // Reaching the socket is the authority there: no key goes on it.
        self.key.wipe();
        self.stream = try @import("stdx").net.unixConnectOwned(path);
        const timeout = posix.timeval{ .sec = @intCast(IO_TIMEOUT_SEC), .usec = 0 };
        stdx_net.setConnectionOption(self.stream.?.handle, posix.SOL.SOCKET, posix.SO.RCVTIMEO, std.mem.asBytes(&timeout));
        stdx_net.setConnectionOption(self.stream.?.handle, posix.SOL.SOCKET, posix.SO.SNDTIMEO, std.mem.asBytes(&timeout));
    }

    /// Set socket read timeout in seconds. Use 0 to disable (wait forever).
    /// Must be called after connect().
    pub fn setReadTimeoutSec(self: *Self, seconds: u32) void {
        const stream = self.stream orelse return;
        if (seconds == 0) {
            // Disable timeout (wait forever)
            const zero_tv = posix.timeval{ .sec = 0, .usec = 0 };
            stdx_net.setConnectionOption(stream.handle, posix.SOL.SOCKET, posix.SO.RCVTIMEO, std.mem.asBytes(&zero_tv));
        } else {
            const tv = posix.timeval{ .sec = @intCast(seconds), .usec = 0 };
            stdx_net.setConnectionOption(stream.handle, posix.SOL.SOCKET, posix.SO.RCVTIMEO, std.mem.asBytes(&tv));
        }
    }

    /// Set the socket read timeout in milliseconds; at least one. Must be
    /// called after connect().
    pub fn setReadTimeoutMs(self: *Self, ms: u32) void {
        const stream = self.stream orelse return;
        const at_least = @max(ms, 1);
        const tv = posix.timeval{ .sec = @intCast(at_least / 1000), .usec = @intCast((at_least % 1000) * 1000) };
        stdx_net.setConnectionOption(stream.handle, posix.SOL.SOCKET, posix.SO.RCVTIMEO, std.mem.asBytes(&tv));
    }

    /// Send a request and receive response (low-level)
    pub fn sendRequest(
        self: *Self,
        op_code: proto.OpCode,
        namespace: []const u8,
        key: []const u8,
        value: []const u8,
    ) !Response {
        return self.sendRequestWithOptions(op_code, namespace, key, value, "");
    }

    /// Send table op `op` with `body`, coded by its request schema. The
    /// answer's body, when ok, decodes by its response schema.
    pub fn call(self: *Self, comptime op: ops.Op, namespace: []const u8, key: []const u8, body: op.request.Value) !Response {
        const buf = try self.allocator.alloc(u8, op.request.max_size);
        defer self.allocator.free(buf);
        const encoded = op.request.encodeInto(buf, body) catch return error.InvalidRequest;
        return self.sendRequest(@fromBackingInt(@intCast(op.code)), namespace, key, encoded);
    }

    /// Writes `request`, with the key if it hasn't gone yet.
    fn write(self: *Self, stream: stdx_net.Stream, request: proto.Request, buf: []u8) !void {
        if (!self.key.set) return stream.writeAll(try request.serialize(buf));
        defer std.crypto.secureZero(u8, buf);
        try stream.writeAll(try request.serializeWithKey(&self.key.text, buf));
        self.key.wipe();
    }

    /// How long a request is sent again for that the server didn't run and
    /// says to try again soon.
    const RETRY_MS: u64 = 5_000;
    const RETRY_FIRST_MS: u64 = 50;
    const RETRY_MOST_MS: u64 = 1_000;

    /// Whether `resp` says that the request wasn't run, for a reason that
    /// passes within moments.
    fn passesSoon(resp: Response) bool {
        const r = resp.refused() orelse return false;
        if (r.ran != .no) return false;
        return switch (r.reason) {
            .keys_behind, .starts_busy, .start_rate => true,
            else => false,
        };
    }

    /// Send a request with options and receive response. One refused for a
    /// reason that passes soon is sent again for a while; then its refusal is
    /// the answer.
    pub fn sendRequestWithOptions(
        self: *Self,
        op_code: proto.OpCode,
        namespace: []const u8,
        key: []const u8,
        value: []const u8,
        options: []const u8,
    ) !Response {
        const began = stdx.time.monotonicMs();
        // Two processes started in one millisecond still differ by their pid.
        var prng = std.Random.DefaultPrng.init(began ^ (@as(u64, @intCast(std.c.getpid())) << 32));
        var most = RETRY_FIRST_MS;
        while (true) {
            var resp = try self.sendOnce(op_code, namespace, key, value, options);
            if (!passesSoon(resp)) return resp;
            // At random, so that clients refused together don't come back
            // together.
            const wait = prng.random().intRangeAtMost(u64, most / 2, most);
            if (stdx.time.monotonicMs() + wait -| began >= RETRY_MS) return resp;
            resp.deinit();
            stdx.time.sleep(wait * std.time.ns_per_ms);
            most = @min(most * 2, RETRY_MOST_MS);
        }
    }

    fn sendOnce(
        self: *Self,
        op_code: proto.OpCode,
        namespace: []const u8,
        key: []const u8,
        value: []const u8,
        options: []const u8,
    ) !Response {
        const stream = self.stream orelse return error.NotConnected;

        // Build request using RequestBuilder
        const request = self.builder.build(op_code, namespace, key, value, options);

        const total_size = request.wireSize() + if (self.key.set) key_text.LEN else 0;

        // Use stack buffer for small requests, heap for large (e.g., WASM uploads)
        if (total_size <= 8192) {
            var send_buf: [8192]u8 = undefined;
            try self.write(stream, request, &send_buf);
        } else {
            const send_buf = try self.allocator.alloc(u8, total_size);
            defer self.allocator.free(send_buf);
            try self.write(stream, request, send_buf);
        }

        // Read response header
        var header_buf: [@sizeOf(proto.ResponseHeader)]u8 = undefined;
        try readExact(stream, &header_buf);

        const response_header = @as(*align(1) const proto.ResponseHeader, @ptrCast(&header_buf)).*;
        response_header.validate() catch |err| {
            // The body's layout is unknown, so it is left unread and the
            // connection closed: nothing after it on the socket can be read.
            if (err == error.TableMismatch) foreign_server = .{ .version = response_header.version, .table_hash = response_header.table_hash };
            stream.close();
            self.stream = null;
            return err;
        };

        if (response_header.data_len > proto.MAX_ANSWER_BYTES - @sizeOf(proto.ResponseHeader)) {
            oversized_answer = response_header.data_len;
            stream.close();
            self.stream = null;
            return error.AnswerTooLarge;
        }

        // Read response data
        // Normalize type to mutable slice always; allocate 0 bytes for empty payload
        const data: []u8 = if (response_header.data_len > 0)
            try self.allocator.alloc(u8, response_header.data_len)
        else
            try self.allocator.alloc(u8, 0);

        if (response_header.data_len > 0) {
            errdefer self.allocator.free(data);
            try readExact(stream, data);
        }

        if (response_header.computeCRC32(data) != response_header.crc32) {
            // The damage may be in the header, so nothing after it on the
            // socket can be trusted. A data_len inflated within the limit
            // never gets here: the read waits for more and times out.
            self.allocator.free(data);
            stream.close();
            self.stream = null;
            return error.InvalidChecksum;
        }

        const status: proto.StatusCode = @fromBackingInt(@intCast(response_header.status));
        const stale = response_header.flags & proto.RESPONSE_STALE != 0;
        if (stale) noteStale();
        return Response{
            .status = if (self.no_namespace_as_not_found and status == .no_namespace) .not_found else status,
            .data = data,
            .allocator = self.allocator,
            .stale = stale,
        };
    }
};

/// Read exactly n bytes from the stream
fn readExact(stream: @import("stdx").net.Stream, buf: []u8) !void {
    var total: usize = 0;
    while (total < buf.len) {
        const bytes_read = stream.read(buf[total..]) catch |err| {
            return switch (err) {
                error.WouldBlock => error.ConnectionTimedOut, // SO_RCVTIMEO triggers WouldBlock
                else => err,
            };
        };
        if (bytes_read == 0) return error.UnexpectedEof;
        total += bytes_read;
    }
}

/// Resolve a host (which may be a hostname like `localhost` or an IP) into
/// a @import("stdx").net.Address suitable for tcpConnectToAddress. This is split out to
/// make it easy to unit test the hostname handling logic without opening a
/// network socket.
/// Room for a list request's value: a limit and the longest cursor the
/// server hands back.
pub const WALK_VALUE_MAX = 4 + 1024;

/// A list request's value, as every list op reads it: `[limit:u32][cursor]`.
/// A null limit is 0, the server's default.
pub fn walkValue(buf: *[WALK_VALUE_MAX]u8, limit: ?u32, cursor: ?[]const u8) ![]const u8 {
    const c = cursor orelse "";
    if (c.len > buf.len - 4) return error.CursorTooLong;
    std.mem.writeInt(u32, buf[0..4], limit orelse 0, .little);
    @memcpy(buf[4..][0..c.len], c);
    return buf[0 .. 4 + c.len];
}

pub fn resolveEndpointAddress(host: []const u8, port: u16) !@import("stdx").net.Address {
    // First try numeric parsing (IPv4 / IPv6 literal)
    const parse_result = @import("stdx").net.Address.parseIp(host, port) catch {
        // If parsing failed because this is not a numeric IP literal, try
        // resolving via DNS (getAddressList). Use a temporary allocator arena
        // — getAddressList abstracts platform differences and returns usable
        // @import("stdx").net.Address values for both IPv4 and IPv6.
        var addr_list = try @import("stdx").net.getAddressList(std.heap.page_allocator, host, port);
        defer addr_list.deinit();

        if (addr_list.addrs.len == 0) return error.HostLacksNetworkAddresses;

        // Prefer IPv4 addresses if present, otherwise return the first address.
        var idx: usize = 0;
        while (idx < addr_list.addrs.len) : (idx += 1) {
            if (addr_list.addrs[idx].inner == .ip4) {
                return addr_list.addrs[idx];
            }
        }

        return addr_list.addrs[0];
    };

    return parse_result;
}

test "resolveEndpointAddress accepts localhost and numeric addresses" {
    // ensure our helper treats localhost as an acceptable address
    _ = resolveEndpointAddress("localhost", 9000) catch {
        try std.testing.expect(false);
        return;
    };

    // ensure numeric address still works (IPv4)
    _ = resolveEndpointAddress("127.0.0.1", 9000) catch {
        try std.testing.expect(false);
        return;
    };

    // ensure IPv6 literal parses
    _ = resolveEndpointAddress("::1", 9000) catch {
        try std.testing.expect(false);
        return;
    };
}

test "an answer that fails its checksum is refused and the connection closed" {
    const outcome = @import("../outcome.zig");
    const header_len = @sizeOf(proto.ResponseHeader);
    const request_id = @offsetOf(proto.ResponseHeader, "request_id");
    // Bytes validate() doesn't read, in an ok answer, an empty one and a
    // refusal.
    for ([_]struct { status: proto.StatusCode, body: []const u8, offset: usize }{
        .{ .status = .ok, .body = "hello", .offset = header_len + 1 },
        .{ .status = .ok, .body = "hello", .offset = request_id },
        .{ .status = .ok, .body = "", .offset = request_id },
        .{ .status = .conflict, .body = "taken", .offset = header_len + proto.Refusal.HEADER_LEN },
    }) |c| {
        const server = try outcome.FakeServer.startCorrupt(c.status, c.body, c.offset);
        defer server.stop();
        var ep: [32]u8 = undefined;
        var client = Client.init(std.testing.allocator, server.endpoint(&ep));
        defer client.deinit();
        try client.connect();
        try std.testing.expectError(error.InvalidChecksum, client.sendRequest(.ping, "", "", ""));
        try std.testing.expect(client.stream == null);
    }
}

test "an answer claiming more than an answer can hold is refused before allocating" {
    const outcome = @import("../outcome.zig");
    // data_len's high byte: the claim grows by 16 MiB.
    const server = try outcome.FakeServer.startCorrupt(.ok, "hello", @offsetOf(proto.ResponseHeader, "data_len") + 3);
    defer server.stop();
    var ep: [32]u8 = undefined;
    var client = Client.init(std.testing.allocator, server.endpoint(&ep));
    defer client.deinit();
    try client.connect();
    try std.testing.expectError(error.AnswerTooLarge, client.sendRequest(.ping, "", "", ""));
    try std.testing.expect(client.stream == null);
    try std.testing.expectEqual(@as(u32, 5 + (1 << 24)), oversized_answer);
}

test "an answer marked stale says so, once per process, where the CLI warns" {
    const outcome = @import("../outcome.zig");
    var pipe: [2]std.posix.fd_t = undefined;
    if (std.c.pipe(&pipe) != 0) return error.PipeFailed;
    defer _ = std.c.close(pipe[0]);
    defer _ = std.c.close(pipe[1]);
    stale_warning_fd = pipe[1];
    defer {
        stale_warning_fd = null;
        stale_warned = false;
    }
    for ([_]bool{ false, true, true }) |stale| {
        const server = if (stale) try outcome.FakeServer.startStale("kept") else try outcome.FakeServer.start(.ok, "fresh");
        defer server.stop();
        var ep: [32]u8 = undefined;
        var client = Client.init(std.testing.allocator, server.endpoint(&ep));
        defer client.deinit();
        try client.connect();
        var resp = try client.sendRequest(.ping, "", "", "");
        defer resp.deinit();
        try std.testing.expectEqual(stale, resp.stale);
    }
    // Two stale answers, one warning.
    _ = std.c.close(pipe[1]);
    pipe[1] = std.c.open("/dev/null", .{ .ACCMODE = .WRONLY });
    var buf: [2 * STALE_WARNING.len]u8 = undefined;
    var got: usize = 0;
    while (true) {
        const n = std.c.read(pipe[0], buf[got..].ptr, buf.len - got);
        if (n <= 0) break;
        got += @intCast(n);
    }
    try std.testing.expectEqualStrings(STALE_WARNING, buf[0..got]);
}

test "Client: each connect asks for the key of the address it dials, and dials nothing when that is refused" {
    const Source = struct {
        var asked: [2]stdx_net.Address = undefined;
        var n: usize = 0;
        fn find(address: stdx_net.Address, out: *key_text.Held) KeyError!void {
            asked[n] = address;
            n += 1;
            if (n == 2) return error.KeyOffLoopback;
            key_text.format(&out.text, 1, &(@as([32]u8, @splat(7))));
            out.set = true;
        }
    };
    const server = try @import("../outcome.zig").FakeServer.start(.ok, "");
    defer server.stop();
    var buf: [32]u8 = undefined;
    var c = Client.init(std.testing.allocator, try std.fmt.bufPrint(&buf, "127.0.0.1:{d}", .{server.port}));
    defer c.deinit();
    key_source = Source.find;
    defer key_source = null;
    try c.connect();
    try std.testing.expect(c.key.set);
    try std.testing.expectEqual(server.port, Source.asked[0].inner.ip4.port);
    c.stream.?.close();
    c.stream = null;
    try std.testing.expectError(error.KeyOffLoopback, c.connect());
    try std.testing.expect(c.stream == null and !c.key.set);
}

test "client: a request is sent again only when it wasn't run and the reason passes soon" {
    const Case = struct { proto.StatusCode, proto.Reason, proto.Ran, bool };
    for ([_]Case{
        .{ .unavailable, .keys_behind, .no, true },
        .{ .limit, .starts_busy, .no, true },
        .{ .limit, .start_rate, .no, true },
        .{ .unavailable, .keys_behind, .unknown, false },
        .{ .unavailable, .shard_halted, .no, false },
        .{ .unavailable, .key_not_visible, .no, false },
        .{ .unauthorized, .no_key, .no, false },
        .{ .unauthorized, .bad_key, .no, false },
    }) |c| {
        var buf: [256]u8 = undefined;
        const frame = proto.Response.serializeRefusal(c[0], 1, .{ .reason = c[1], .ran = c[2], .message = "m" }, &buf);
        const resp: Response = .{ .status = c[0], .data = frame[@sizeOf(proto.ResponseHeader)..], .allocator = std.testing.allocator };
        try std.testing.expectEqual(c[3], Client.passesSoon(resp));
    }
    try std.testing.expect(!Client.passesSoon(.{ .status = .ok, .data = "", .allocator = std.testing.allocator }));
}
