//! Accept loop for the small HTTP listeners (dashboard, metrics).
//!
//! Requests are read without blocking, many connections at once, each with a
//! deadline, so a client that sends slowly or not at all holds up no one:
//! `/health` answers while it waits. A request read whole is handed to the
//! handler, one at a time, on the loop's thread; one past the limits, or
//! whose body is not delimited by one plain Content-Length, is refused and
//! never handed on. When every slot is taken, one is dropped to make room,
//! so a connection once accepted always gets a slot: of the address that
//! holds the most, the one that has waited longest for its request. Until it
//! is accepted it waits in the kernel's queue, which a caller connecting
//! without pause can fill; it then connects again. So one address can't
//! push the others out by connecting; callers behind one address still can
//! each other. Each response is written within one deadline; responses are
//! written one after another, so clients that read slowly each hold the loop
//! up to that long.
//!
//! A request may carry a key: its bytes are wiped once it is answered or
//! dropped, and no copy of them is left behind as it grows.

const std = @import("std");
const posix = std.posix;
const stdx = @import("stdx");
const request = @import("request.zig");

/// How long a client has to send its whole request.
pub const READ_TIMEOUT_MS: i64 = 5_000;
/// How long writing one response may take, all of it, before the connection
/// is dropped.
pub const WRITE_TIMEOUT_MS: i64 = 5_000;
/// Connections being read at once.
pub const MAX_CONNECTIONS: usize = 64;
/// Connections accepted before those already here are looked at again.
const ACCEPTS_PER_PASS: usize = 16;
/// Connections the kernel holds until they are accepted.
pub const BACKLOG: u31 = 128;
/// The largest request line and headers; past it, 431.
pub const MAX_HEAD: usize = 8192;
/// The largest request, headers and body, a listener that takes bodies
/// should accept; past its limit, 413.
pub const MAX_REQUEST: usize = 1 << 20;

/// Every deadline here runs on the monotonic clock: a wall-clock step would
/// otherwise drop every connection or stretch every timeout.
fn nowMs() i64 {
    return @intCast(stdx.time.monotonicMs());
}

const Conn = struct {
    fd: posix.socket_t = -1,
    /// The caller's address, or 0 if the kernel didn't say.
    addr: u32 = 0,
    deadline_ms: i64 = 0,
    buf: std.ArrayListUnmanaged(u8) = .empty,
};

/// Serve `listener` until `running` is cleared, handing each request, read
/// whole and cut to its Content-Length, to `handler.handle(fd, bytes)`.
/// Requests are at most `max_request` bytes (`MAX_HEAD` for a listener
/// that takes no body). The handler writes with `writeAll`; the connection
/// is closed after it returns.
pub fn serve(allocator: std.mem.Allocator, listener: posix.socket_t, running: *const std.atomic.Value(bool), handler: anytype, max_request: usize) void {
    const conns = allocator.alloc(Conn, MAX_CONNECTIONS) catch {
        std.log.err("http: no memory for connection slots; listener not served", .{});
        return;
    };
    defer allocator.free(conns);
    for (conns) |*c| c.* = .{};
    defer for (conns) |*c| if (c.fd >= 0) close(allocator, c);
    // An accept that waits would keep the loop from its connections, and a
    // stop from ever ending it.
    stdx.net.sysFcntlSetNonblocking(listener) catch |err| {
        std.log.err("http: cannot make the listener non-blocking: {s}; it is not served", .{@errorName(err)});
        return;
    };
    serving = running;
    defer serving = null;

    var fds: [1 + MAX_CONNECTIONS]posix.pollfd = undefined;
    var slot_of: [1 + MAX_CONNECTIONS]usize = undefined;
    while (running.load(.acquire)) {
        var n: usize = 0;
        fds[n] = .{ .fd = listener, .events = posix.POLL.IN, .revents = 0 };
        n += 1;
        for (conns, 0..) |*c, i| {
            if (c.fd < 0) continue;
            fds[n] = .{ .fd = c.fd, .events = posix.POLL.IN, .revents = 0 };
            slot_of[n] = i;
            n += 1;
        }
        _ = posix.poll(fds[0..n], 100) catch {
            // A poll that keeps failing would otherwise spin the thread.
            stdx.time.sleep(10 * std.time.ns_per_ms);
            continue;
        };
        if (!running.load(.acquire)) break;
        // Not after the answers below: a request that arrives during one is
        // read in the next pass, however long that answer took.
        const now = nowMs();

        for (fds[1..n], slot_of[1..n]) |pf, i| {
            if (pf.revents == 0) continue;
            // Each answer may take its whole deadline: a stop waits for one
            // at most, not for all that are due.
            if (!running.load(.acquire)) return;
            readInto(allocator, &conns[i], handler, max_request);
        }
        if (fds[0].revents != 0 and !acceptSome(allocator, listener, conns)) {
            // Out of descriptors (or another accept error): the connection
            // stays queued and the listener stays readable, so without a
            // pause every poll returns at once and the thread spins.
            stdx.time.sleep(10 * std.time.ns_per_ms);
        }

        for (conns) |*c| {
            if (c.fd >= 0 and now > c.deadline_ms) close(allocator, c);
        }
    }
}

/// Accept what is queued, a pass's worth at most: a caller that connects
/// without pause would otherwise keep the loop here, or push out others
/// before their requests are read. False on an error other than "none left".
fn acceptSome(allocator: std.mem.Allocator, listener: posix.socket_t, conns: []Conn) bool {
    for (0..ACCEPTS_PER_PASS) |_| {
        var from: posix.sockaddr.in = undefined;
        var from_len: posix.socklen_t = @sizeOf(posix.sockaddr.in);
        const rc = std.c.accept(listener, @ptrCast(&from), &from_len);
        if (rc < 0) switch (posix.errno(rc)) {
            .AGAIN => return true,
            .INTR, .CONNABORTED => continue,
            else => return false,
        };
        const fd: posix.socket_t = @intCast(rc);
        stdx.net.sysFcntlSetNonblocking(fd) catch {
            _ = std.c.close(fd);
            continue;
        };
        const slot = freeSlot(conns) orelse toDrop(conns);
        if (slot.fd >= 0) close(allocator, slot);
        slot.* = .{
            .fd = fd,
            .addr = if (from_len >= @sizeOf(posix.sockaddr.in) and from.family == posix.AF.INET) from.addr else 0,
            .deadline_ms = nowMs() + READ_TIMEOUT_MS,
        };
    }
    return true;
}

fn freeSlot(conns: []Conn) ?*Conn {
    for (conns) |*c| if (c.fd < 0) return c;
    return null;
}

/// Of the address with the most connections, the one that has waited
/// longest; of all, if no address has more than another.
fn toDrop(conns: []Conn) *Conn {
    var drop = &conns[0];
    var most: usize = 0;
    for (conns) |*c| {
        var held: usize = 0;
        for (conns) |*o| held += @intFromBool(o.addr == c.addr);
        if (held > most or (held == most and c.deadline_ms < drop.deadline_ms)) {
            drop = c;
            most = held;
        }
    }
    return drop;
}

/// Room for the longest head and what may be read along with it.
const HEAD_ROOM: usize = 2 * MAX_HEAD;

/// Reads into the connection's own buffer, and makes room there only through
/// `grow`: a copy on the stack or in memory given back would keep a key.
fn readInto(allocator: std.mem.Allocator, c: *Conn, handler: anytype, max_request: usize) void {
    if (c.buf.capacity == 0) c.buf.ensureTotalCapacityPrecise(allocator, HEAD_ROOM) catch return close(allocator, c);
    while (true) {
        // Never empty: a head past its limit was refused with room left, and
        // a request whose length is known has room for all of it.
        const room = c.buf.unusedCapacitySlice();
        std.debug.assert(room.len > 0);
        const rc = std.c.read(c.fd, room.ptr, room.len);
        if (rc < 0) switch (posix.errno(rc)) {
            .AGAIN => return,
            .INTR => continue,
            else => return close(allocator, c),
        };
        // The client stopped sending before its request was whole.
        if (rc == 0) return close(allocator, c);
        c.buf.items.len += @intCast(rc);

        const data = c.buf.items;
        const head_end = std.mem.indexOf(u8, data, "\r\n\r\n") orelse {
            if (data.len > MAX_HEAD) return refuse(allocator, c, "431 Request Header Fields Too Large");
            continue;
        };
        if (head_end + 4 > MAX_HEAD) return refuse(allocator, c, "431 Request Header Fields Too Large");
        const expected = switch (request.framing(data).?) {
            .size => |n| n,
            // A body delimited any other way would be read as one of some
            // other length.
            .transfer_encoding => return refuse(allocator, c, "501 Not Implemented"),
            .bad_length => return refuse(allocator, c, "400 Bad Request"),
        };
        // Never handed on cut short: a truncated body would be stored or
        // applied as if whole.
        if (expected > max_request) return refuse(allocator, c, "413 Content Too Large");
        if (data.len >= expected) return dispatch(allocator, c, handler, data[0..expected]);
        if (expected > c.buf.capacity) grow(allocator, c, expected) catch return close(allocator, c);
    }
}

/// Room for `size` bytes, what was read moved there and wiped where it was.
fn grow(allocator: std.mem.Allocator, c: *Conn, size: usize) error{OutOfMemory}!void {
    var larger: std.ArrayListUnmanaged(u8) = try .initCapacity(allocator, size);
    larger.appendSliceAssumeCapacity(c.buf.items);
    wipe(allocator, c);
    c.buf = larger;
}

fn wipe(allocator: std.mem.Allocator, c: *Conn) void {
    std.crypto.secureZero(u8, c.buf.allocatedSlice());
    c.buf.deinit(allocator);
}

/// Answer `status` without the handler, and close.
fn refuse(allocator: std.mem.Allocator, c: *Conn, status: []const u8) void {
    var buf: [128]u8 = undefined;
    const resp = std.fmt.bufPrint(&buf, "HTTP/1.1 {s}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n", .{status}) catch unreachable;
    write_deadline_ms = nowMs() + WRITE_TIMEOUT_MS;
    defer write_deadline_ms = 0;
    writeAll(c.fd, resp) catch {};
    close(allocator, c);
}

/// The deadline `writeAll` keeps while a handler runs: one for the whole
/// response, however many writes it takes.
threadlocal var write_deadline_ms: i64 = 0;

/// What the loop on this thread runs by, for a write that waits: a stop
/// doesn't wait for a client that reads slowly.
threadlocal var serving: ?*const std.atomic.Value(bool) = null;

/// Milliseconds left before the response being handled must be written,
/// for a handler that waits on others to keep inside it; null outside one.
/// Never negative: 0 once the deadline has passed, so a caller handing it
/// to a timeout can't turn a spent deadline into a wait without end.
pub fn responseMsLeft() ?i64 {
    if (write_deadline_ms == 0) return null;
    return @max(0, write_deadline_ms - nowMs());
}

fn dispatch(allocator: std.mem.Allocator, c: *Conn, handler: anytype, bytes: []const u8) void {
    write_deadline_ms = nowMs() + WRITE_TIMEOUT_MS;
    defer write_deadline_ms = 0;
    handler.handle(c.fd, bytes);
    close(allocator, c);
}

/// Write all of `bytes` to a non-blocking socket, waiting for room until
/// the response's deadline (or `WRITE_TIMEOUT_MS` outside a handler).
pub fn writeAll(fd: posix.socket_t, bytes: []const u8) error{WriteFailed}!void {
    const deadline = if (write_deadline_ms != 0) write_deadline_ms else nowMs() + WRITE_TIMEOUT_MS;
    var off: usize = 0;
    while (off < bytes.len) {
        // Before every write, not only when one would block: a reader that
        // keeps up would otherwise let a slow response run past it.
        if (nowMs() >= deadline) return error.WriteFailed;
        const rc = std.c.write(fd, bytes[off..].ptr, bytes.len - off);
        if (rc > 0) {
            off += @intCast(rc);
            continue;
        }
        if (rc == 0) return error.WriteFailed;
        switch (posix.errno(rc)) {
            .INTR => continue,
            .AGAIN => {
                const left = deadline - nowMs();
                if (left <= 0) return error.WriteFailed;
                if (serving) |running| if (!running.load(.acquire)) return error.WriteFailed;
                var pfd = [_]posix.pollfd{.{ .fd = fd, .events = posix.POLL.OUT, .revents = 0 }};
                _ = posix.poll(&pfd, @intCast(@min(left, 100))) catch {};
            },
            else => return error.WriteFailed,
        }
    }
}

/// A plain close: what was written is still sent, then FIN. The request was
/// read whole first, so no unread input turns the close into a reset.
fn close(allocator: std.mem.Allocator, c: *Conn) void {
    _ = std.c.close(c.fd);
    wipe(allocator, c);
    c.* = .{};
}

// ═══════════════════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════════════════

const testing = std.testing;

const Echo = struct {
    served: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),
    last: [64]u8 = undefined,
    last_len: usize = 0,
    /// Bytes of body to answer with.
    body_len: usize = 2,
    /// A pause before each body chunk, for a response that writes slowly.
    chunk_delay_ms: u64 = 0,
    /// When the last answer began, and when it was given up or finished.
    begun_ms: std.atomic.Value(i64) = std.atomic.Value(i64).init(0),
    done_ms: std.atomic.Value(i64) = std.atomic.Value(i64).init(0),
    /// Body bytes the last answer wrote before it ended.
    body_sent: std.atomic.Value(usize) = std.atomic.Value(usize).init(0),
    /// What `responseMsLeft` said as the last answer began.
    left_ms: std.atomic.Value(i64) = std.atomic.Value(i64).init(-1),
    fn handle(self: *Echo, fd: posix.socket_t, bytes: []const u8) void {
        _ = self.served.fetchAdd(1, .monotonic);
        self.begun_ms.store(nowMs(), .release);
        self.body_sent.store(0, .release);
        self.left_ms.store(responseMsLeft() orelse -1, .release);
        defer self.done_ms.store(nowMs(), .release);
        const tail = bytes[bytes.len - @min(bytes.len, self.last.len) ..];
        @memcpy(self.last[0..tail.len], tail);
        self.last_len = tail.len;
        var hdr: [128]u8 = undefined;
        const h = std.fmt.bufPrint(&hdr, "HTTP/1.1 200 OK\r\nContent-Length: {d}\r\n\r\n", .{self.body_len}) catch return;
        writeAll(fd, h) catch return;
        var chunk: [4096]u8 = undefined;
        @memset(&chunk, 'o');
        var left = self.body_len;
        while (left > 0) {
            const n = @min(left, chunk.len);
            if (self.chunk_delay_ms > 0) stdx.time.sleep(self.chunk_delay_ms * std.time.ns_per_ms);
            writeAll(fd, chunk[0..n]) catch return;
            left -= n;
            _ = self.body_sent.fetchAdd(n, .release);
        }
    }
};

const Listening = struct { fd: posix.socket_t, port: u16 };

fn listenLocal() !Listening {
    const fd = try stdx.net.sysSocket(posix.AF.INET, posix.SOCK.STREAM, 0);
    const addr = stdx.net.SocketAddrV4.initIp4(.{ 127, 0, 0, 1 }, 0);
    try stdx.net.sysBind(fd, addr.anyPtr(), addr.anyLen());
    try stdx.net.sysListen(fd, 128);
    return .{ .fd = fd, .port = (try stdx.net.sysLocalIp4(fd)).port };
}

fn get(port: u16) ![]const u8 {
    const fd = try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, port, 1000);
    defer _ = std.c.close(fd);
    const req = "GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n";
    _ = std.c.write(fd, req, req.len);
    var buf: [256]u8 = undefined;
    var got: usize = 0;
    var waited: u64 = 0;
    while (waited < 3000) : (waited += 10) {
        const rc = std.c.read(fd, buf[got..].ptr, buf.len - got);
        if (rc > 0) got += @intCast(rc) else if (rc == 0) break else stdx.time.sleep(10 * std.time.ns_per_ms);
    }
    return if (std.mem.indexOf(u8, buf[0..got], "200 OK") != null) "200" else "none";
}

test "serve: clients that connect and send nothing hold up no one, even past the connection cap" {
    const l = try listenLocal();
    var running = std.atomic.Value(bool).init(true);
    var echo = Echo{};
    const t = try std.Thread.spawn(.{}, serve, .{ testing.allocator, l.fd, &running, &echo, MAX_REQUEST });
    defer {
        running.store(false, .release);
        t.join();
        _ = std.c.close(l.fd);
    }
    // More idle connections than there are slots.
    var idle: [MAX_CONNECTIONS + 8]posix.socket_t = undefined;
    for (&idle) |*fd| fd.* = try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, l.port, 1000);
    defer for (idle) |fd| {
        _ = std.c.close(fd);
    };
    stdx.time.sleep(200 * std.time.ns_per_ms);
    // A real request still gets its answer, at once.
    const start = nowMs();
    try testing.expectEqualStrings("200", try get(l.port));
    try testing.expect(nowMs() - start < READ_TIMEOUT_MS);
    try testing.expectEqual(@as(u32, 1), echo.served.load(.monotonic));
}

test "serve: a handler sees what is left of its response's deadline, and none outside one" {
    try testing.expectEqual(@as(?i64, null), responseMsLeft());
    const l = try listenLocal();
    var running = std.atomic.Value(bool).init(true);
    var echo = Echo{};
    const t = try std.Thread.spawn(.{}, serve, .{ testing.allocator, l.fd, &running, &echo, MAX_REQUEST });
    defer {
        running.store(false, .release);
        t.join();
        _ = std.c.close(l.fd);
    }
    try testing.expectEqualStrings("200", try get(l.port));
    const left = echo.left_ms.load(.acquire);
    try testing.expect(left > 0 and left <= WRITE_TIMEOUT_MS);
}

test "serve: a connection that has not sent its whole request in time is closed" {
    const l = try listenLocal();
    var running = std.atomic.Value(bool).init(true);
    var echo = Echo{};
    const t = try std.Thread.spawn(.{}, serve, .{ testing.allocator, l.fd, &running, &echo, MAX_REQUEST });
    defer {
        running.store(false, .release);
        t.join();
        _ = std.c.close(l.fd);
    }
    const fd = try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, l.port, 1000);
    defer _ = std.c.close(fd);
    _ = std.c.write(fd, "GET /hea", 8);
    stdx.time.sleep(@intCast((READ_TIMEOUT_MS + 500) * std.time.ns_per_ms));
    var b: [16]u8 = undefined;
    try testing.expectEqual(@as(isize, 0), std.c.read(fd, &b, b.len));
    try testing.expectEqual(@as(u32, 0), echo.served.load(.monotonic));
}

const Served = struct {
    l: Listening,
    running: std.atomic.Value(bool) = std.atomic.Value(bool).init(true),
    echo: Echo = .{},
    max: usize = MAX_REQUEST,
    thread: std.Thread = undefined,

    fn start(self: *Served) !void {
        self.l = try listenLocal();
        self.thread = try std.Thread.spawn(.{}, serve, .{ testing.allocator, self.l.fd, &self.running, &self.echo, self.max });
    }
    fn stop(self: *Served) void {
        self.running.store(false, .release);
        self.thread.join();
        _ = std.c.close(self.l.fd);
    }
};

/// Send `req` and return the first bytes of the answer, waiting up to 3 s.
fn exchange(port: u16, req: []const u8, out: []u8) ![]const u8 {
    const fd = try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, port, 1000);
    defer _ = std.c.close(fd);
    var off: usize = 0;
    while (off < req.len) {
        const rc = std.c.write(fd, req[off..].ptr, req.len - off);
        if (rc <= 0) break;
        off += @intCast(rc);
    }
    try stdx.net.sysFcntlSetNonblocking(fd);
    var got: usize = 0;
    var waited: u64 = 0;
    while (waited < 3000 and got < out.len) : (waited += 10) {
        const rc = std.c.read(fd, out[got..].ptr, out.len - got);
        if (rc > 0) got += @intCast(rc) else if (rc == 0) break else stdx.time.sleep(10 * std.time.ns_per_ms);
    }
    return out[0..got];
}

test "serve: a request past the limits is answered 413 or 431 and never handled, and a body is cut to its length" {
    var srv = Served{ .l = undefined };
    try srv.start();
    defer srv.stop();
    var out: [256]u8 = undefined;

    const big = "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 2000000\r\n\r\n";
    try testing.expect(std.mem.startsWith(u8, try exchange(srv.l.port, big, &out), "HTTP/1.1 413"));

    const huge_head = "GET / HTTP/1.1\r\nX: " ++ stdx.repeat("h", (MAX_HEAD + 10)) ++ "\r\n\r\n";
    try testing.expect(std.mem.startsWith(u8, try exchange(srv.l.port, huge_head, &out), "HTTP/1.1 431"));

    // A head that never ends is not buffered past the limit either.
    const endless_head = "GET / HTTP/1.1\r\nX: " ++ stdx.repeat("h", (MAX_HEAD + 10));
    try testing.expect(std.mem.startsWith(u8, try exchange(srv.l.port, endless_head, &out), "HTTP/1.1 431"));

    const bad_length = "POST / HTTP/1.1\r\nContent-Length: lots\r\n\r\n";
    try testing.expect(std.mem.startsWith(u8, try exchange(srv.l.port, bad_length, &out), "HTTP/1.1 400"));
    const disagreeing = "POST / HTTP/1.1\r\nContent-Length: 2\r\nContent-Length: 5\r\n\r\nhello";
    try testing.expect(std.mem.startsWith(u8, try exchange(srv.l.port, disagreeing, &out), "HTTP/1.1 400"));
    const chunked = "POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\n\r\n";
    try testing.expect(std.mem.startsWith(u8, try exchange(srv.l.port, chunked, &out), "HTTP/1.1 501"));
    try testing.expectEqual(@as(u32, 0), srv.echo.served.load(.monotonic));

    // Any spelling of the header; what follows the body is not part of it.
    const cut = "POST / HTTP/1.1\r\nCONTENT-length: 3\r\n\r\nabcEXTRA";
    try testing.expect(std.mem.startsWith(u8, try exchange(srv.l.port, cut, &out), "HTTP/1.1 200"));
    try testing.expectEqual(@as(u32, 1), srv.echo.served.load(.monotonic));
    try testing.expect(std.mem.endsWith(u8, srv.echo.last[0..srv.echo.last_len], "\r\n\r\nabc"));
}

/// That the echo's last answer was given up at its deadline: its body cut
/// short, ended no sooner than the deadline, and not long after it. Timed
/// from when the handler began, which is when the deadline starts: on a
/// loaded machine the request can wait well over a second to be read.
fn expectCutAtDeadline(echo: *const Echo) !void {
    const begun = echo.begun_ms.load(.acquire);
    const done = echo.done_ms.load(.acquire);
    const left = echo.left_ms.load(.acquire);
    try testing.expect(begun != 0 and done != 0 and left > 0);
    try testing.expect(echo.body_sent.load(.acquire) < echo.body_len);
    try testing.expect(done - begun >= left);
    // Well short of the uncut response, which takes twice the deadline
    // or more in either test.
    try testing.expect(done - begun < WRITE_TIMEOUT_MS + 2_500);
}

test "serve: a client that reads slowly is cut off at the response deadline, not held to it write by write" {
    var srv = Served{ .l = undefined };
    srv.echo.body_len = 16 << 20;
    try srv.start();
    defer srv.stop();

    const fd = try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, srv.l.port, 1000);
    defer _ = std.c.close(fd);
    const req = "GET / HTTP/1.1\r\nHost: x\r\n\r\n";
    _ = std.c.write(fd, req, req.len);
    // Read a trickle, so every single write makes some progress, until the
    // server gives the answer up. At this pace the whole body would take
    // over a minute; what the kernel buffered may still arrive after.
    const start = nowMs();
    var got: usize = 0;
    var buf: [4096]u8 = undefined;
    while (srv.echo.done_ms.load(.acquire) == 0 and nowMs() - start < 15_000) {
        const rc = std.c.read(fd, &buf, buf.len);
        if (rc > 0) got += @intCast(rc);
        stdx.time.sleep(20 * std.time.ns_per_ms);
    }
    try expectCutAtDeadline(&srv.echo);
    try testing.expect(got > 0);
}

test "serve: a response that writes slowly is cut off at its deadline even when every write goes through" {
    var srv = Served{ .l = undefined };
    // 200 chunks, 50 ms apart: 10 s, twice the deadline.
    srv.echo.body_len = 200 * 4096;
    srv.echo.chunk_delay_ms = 50;
    try srv.start();
    defer srv.stop();

    const fd = try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, srv.l.port, 1000);
    defer _ = std.c.close(fd);
    const req = "GET / HTTP/1.1\r\nHost: x\r\n\r\n";
    _ = std.c.write(fd, req, req.len);
    // Read everything at once, so the socket always has room and no write
    // ever waits: only the clock can end the response early.
    const start = nowMs();
    var buf: [65536]u8 = undefined;
    while (nowMs() - start < 15_000) {
        const rc = std.c.read(fd, &buf, buf.len);
        if (rc == 0) break;
        if (rc < 0) {
            // The socket is non-blocking: wait until there is more to read.
            var pfd = [_]posix.pollfd{.{ .fd = fd, .events = posix.POLL.IN, .revents = 0 }};
            _ = posix.poll(&pfd, 100) catch {};
        }
    }
    try expectCutAtDeadline(&srv.echo);
}

test "serve: a listener that takes no body is limited to its head" {
    var srv = Served{ .l = undefined, .max = MAX_HEAD };
    try srv.start();
    defer srv.stop();
    var out: [256]u8 = undefined;
    const body = "POST / HTTP/1.1\r\nContent-Length: 8192\r\n\r\n";
    try testing.expect(std.mem.startsWith(u8, try exchange(srv.l.port, body, &out), "HTTP/1.1 413"));
    try testing.expect(std.mem.startsWith(u8, try exchange(srv.l.port, "GET / HTTP/1.1\r\n\r\n", &out), "HTTP/1.1 200"));
}

test "serve: with every slot taken, the address that holds the most gives one up, its oldest" {
    var conns: [MAX_CONNECTIONS]Conn = undefined;
    for (&conns, 0..) |*c, i| c.* = .{ .fd = 1, .addr = 1, .deadline_ms = 100 - @as(i64, @intCast(i)) };
    // The oldest of all, and of an address with only two.
    conns[3] = .{ .fd = 1, .addr = 2, .deadline_ms = 1 };
    conns[4] = .{ .fd = 1, .addr = 2, .deadline_ms = 2 };
    try testing.expectEqual(&conns[MAX_CONNECTIONS - 1], toDrop(&conns));
    // One each: the oldest.
    for (&conns, 0..) |*c, i| c.addr = @intCast(i);
    try testing.expectEqual(&conns[3], toDrop(&conns));
}

test "serve: a pass accepts no more than its share of those waiting" {
    const l = try listenLocal();
    defer _ = std.c.close(l.fd);
    try stdx.net.sysFcntlSetNonblocking(l.fd);
    var fds: [ACCEPTS_PER_PASS + 4]posix.socket_t = undefined;
    var n: usize = 0;
    defer for (fds[0..n]) |fd| {
        _ = std.c.close(fd);
    };
    for (&fds) |*fd| {
        fd.* = try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, l.port, 1000);
        n += 1;
    }
    var conns: [MAX_CONNECTIONS]Conn = @splat(.{});
    defer for (&conns) |*c| if (c.fd >= 0) close(testing.allocator, c);
    for ([_]usize{ ACCEPTS_PER_PASS, fds.len, fds.len }) |want| {
        try testing.expect(acceptSome(testing.allocator, l.fd, &conns));
        var held: usize = 0;
        for (&conns) |*c| held += @intFromBool(c.fd >= 0);
        try testing.expectEqual(want, held);
    }
}

test "serve: an accepted connection keeps its caller's address, which says who gives one up" {
    const l = try listenLocal();
    defer _ = std.c.close(l.fd);
    try stdx.net.sysFcntlSetNonblocking(l.fd);
    const fd = try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, l.port, 1000);
    defer _ = std.c.close(fd);
    var conns: [MAX_CONNECTIONS]Conn = @splat(.{});
    defer for (&conns) |*c| if (c.fd >= 0) close(testing.allocator, c);
    try testing.expect(acceptSome(testing.allocator, l.fd, &conns));
    try testing.expect(conns[0].fd >= 0);
    try testing.expectEqualSlices(u8, &.{ 127, 0, 0, 1 }, std.mem.asBytes(&conns[0].addr));
}

test "serve: one address connecting without pause doesn't keep another from its answer" {
    // Only Linux takes 127.0.0.2 as a second address of this machine.
    if (@import("builtin").os.tag != .linux) return error.SkipZigTest;
    var srv = Served{ .l = undefined };
    try srv.start();
    defer srv.stop();
    const Flood = struct {
        fn run(port: u16, stop: *const std.atomic.Value(bool), made: *std.atomic.Value(u32)) void {
            // Held open, sending nothing, the oldest closed for the next.
            var held: [2 * MAX_CONNECTIONS]posix.socket_t = @splat(-1);
            defer for (held) |fd| {
                if (fd >= 0) _ = std.c.close(fd);
            };
            const from = stdx.net.SocketAddrV4.initIp4(.{ 127, 0, 0, 2 }, 0);
            const to = stdx.net.SocketAddrV4.initIp4(.{ 127, 0, 0, 1 }, port);
            var i: usize = 0;
            while (!stop.load(.acquire)) : (i += 1) {
                // Faster than the loop accepts, but not so much that the
                // kernel's queue is always full: no one would get in then.
                if (i % 16 == 15) stdx.time.sleep(std.time.ns_per_ms);
                const slot = &held[i % held.len];
                if (slot.* >= 0) _ = std.c.close(slot.*);
                slot.* = stdx.net.sysSocket(posix.AF.INET, posix.SOCK.STREAM | posix.SOCK.NONBLOCK, 0) catch -1;
                if (slot.* < 0) continue;
                stdx.net.sysBind(slot.*, from.anyPtr(), from.anyLen()) catch continue;
                _ = std.c.connect(slot.*, to.anyPtr(), to.anyLen());
                _ = made.fetchAdd(1, .monotonic);
            }
        }
    };
    var stop = std.atomic.Value(bool).init(false);
    var made = std.atomic.Value(u32).init(0);
    const t = try std.Thread.spawn(.{}, Flood.run, .{ srv.l.port, &stop, &made });
    defer t.join();
    defer stop.store(true, .release);
    while (made.load(.monotonic) < 4 * MAX_CONNECTIONS) stdx.time.sleep(std.time.ns_per_ms);
    for (0..10) |_| {
        const begun = nowMs();
        // The flood may fill the kernel's queue as we connect, and a SYN
        // dropped for it is sent again only after a second.
        const answer = while (true) break get(srv.l.port) catch |err| {
            if (nowMs() - begun > 5_000) return err;
            continue;
        };
        try testing.expectEqualStrings("200", answer);
        try testing.expect(nowMs() - begun < 6_000);
    }
}

test "serve: a request that arrives during another's slow answer is read, though its deadline passes meanwhile" {
    var srv = Served{ .l = undefined };
    srv.echo.body_len = 64 << 20;
    try srv.start();
    defer srv.stop();
    // Accepted first, so its deadline is the earlier; it asks only once the
    // loop is held by an answer nobody reads.
    const waiting = try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, srv.l.port, 1000);
    defer _ = std.c.close(waiting);
    stdx.time.sleep(300 * std.time.ns_per_ms);
    const slow = try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, srv.l.port, 1000);
    defer _ = std.c.close(slow);
    const req = "GET / HTTP/1.1\r\nHost: x\r\n\r\n";
    _ = std.c.write(slow, req, req.len);
    const begun = nowMs();
    while (srv.echo.begun_ms.load(.acquire) == 0 and nowMs() - begun < 3_000) stdx.time.sleep(std.time.ns_per_ms);
    _ = std.c.write(waiting, req, req.len);
    var pfd = [_]posix.pollfd{.{ .fd = waiting, .events = posix.POLL.IN, .revents = 0 }};
    try testing.expectEqual(@as(usize, 1), try posix.poll(&pfd, 2 * WRITE_TIMEOUT_MS));
    var buf: [12]u8 = undefined;
    try testing.expectEqual(@as(isize, buf.len), std.c.read(waiting, &buf, buf.len));
    try testing.expectEqualStrings("HTTP/1.1 200", &buf);
}

test "serve: a stop waits for no client that reads slowly, however many are owed an answer" {
    var srv = Served{ .l = undefined };
    srv.echo.body_len = 64 << 20;
    try srv.start();
    var stopped = false;
    defer if (!stopped) srv.stop();
    var fds: [8]posix.socket_t = undefined;
    for (&fds) |*fd| {
        fd.* = try stdx.net.tcpConnectIp4Timeout(.{ 127, 0, 0, 1 }, srv.l.port, 1000);
        const req = "GET / HTTP/1.1\r\nHost: x\r\n\r\n";
        _ = std.c.write(fd.*, req, req.len);
    }
    defer for (fds) |fd| {
        _ = std.c.close(fd);
    };
    const begun = nowMs();
    while (srv.echo.begun_ms.load(.acquire) == 0 and nowMs() - begun < 3_000) stdx.time.sleep(std.time.ns_per_ms);
    const start = nowMs();
    srv.stop();
    stopped = true;
    // The first answer alone could have held it for its whole deadline.
    try testing.expect(nowMs() - start < WRITE_TIMEOUT_MS - 2_000);
    try testing.expect(srv.echo.served.load(.monotonic) < fds.len);
}
