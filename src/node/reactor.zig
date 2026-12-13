// Reactor — Unified event loop for a Shard.
//
// Each shard has exactly ONE Reactor that drives ALL async I/O:
//   - Network I/O (client TCP connections)
//   - Acceptor hand-off pipe (new connections)
//   - Raft peer sockets
//   - Inbox notification (cross-shard messages)
//   - Timer (Raft tick, TTL sweep, etc.)
//
// On macOS/FreeBSD: kqueue
// On Linux: io_uring (multi-shot poll, native async I/O)
//
// See: NODE_NETWORK_DESIGN.md §5 — The Reactor

const std = @import("std");
const builtin = @import("builtin");
const posix = std.posix;
const Allocator = std.mem.Allocator;
const assert = std.debug.assert;
const linux = if (is_linux) std.os.linux else void;

const log = std.log.scoped(.reactor);

const is_linux = builtin.target.os.tag == .linux;
const is_bsd = builtin.target.os.tag == .macos or builtin.target.os.tag == .freebsd or
    builtin.target.os.tag == .openbsd or builtin.target.os.tag == .netbsd;

/// Sentinel user_data for poll timeout SQEs — filtered out from results.
const TIMEOUT_SENTINEL: u64 = std.math.maxInt(u64);

/// High bit flag for internal operations (poll_update, poll_remove results).
/// CQEs with this flag set in user_data are filtered out — not real poll events.
const INTERNAL_FLAG: u64 = 1 << 63;

// ───── Compatibility wrappers (Zig 0.16: posix.k* functions removed) ─────

const KEventError = error{ Interrupted, Unexpected, SystemResources };

inline fn kqueueCreate() KEventError!i32 {
    const fd = std.c.kqueue();
    if (fd < 0) return error.SystemResources;
    return fd;
}

inline fn keventCall(
    kq: i32,
    changes: []const posix.Kevent,
    events: []posix.Kevent,
    timeout: ?*const posix.timespec,
) KEventError!usize {
    const rc = std.c.kevent(
        kq,
        changes.ptr,
        @intCast(changes.len),
        events.ptr,
        @intCast(events.len),
        timeout,
    );
    if (rc < 0) {
        return switch (std.posix.errno(@as(c_int, -1))) {
            .INTR => error.Interrupted,
            else => error.Unexpected,
        };
    }
    return @intCast(rc);
}

/// Tags for event source identification.
/// Each registered fd carries a tag so the shard loop can dispatch correctly.
pub const Tag = enum(u8) {
    /// Client TCP connection — readable (request data available)
    client_read,
    /// Client TCP connection — writable (send buffer has space)
    client_write,
    /// Client TCP connection — hangup / error
    client_hangup,
    /// Acceptor pipe — new connection to register
    acceptor_pipe,
    /// Raft peer socket — inbound Raft RPC
    raft_read,
    /// Raft peer socket — outbound Raft RPC
    raft_write,
    /// UAL write completion (io_uring async; on kqueue: used as notification)
    ual_completion,
    /// Inbox eventfd / pipe — cross-shard messages pending
    inbox_ready,
    /// Periodic timer for background tasks
    timer,
};

/// Interest flags for event registration.
pub const Interests = packed struct(u8) {
    readable: bool = false,
    writable: bool = false,
    _padding: u6 = 0,
};

/// An event source to register with the Reactor.
pub const EventSource = struct {
    fd: i32,
    tag: Tag,
    interests: Interests,
    /// Opaque user data (e.g., pointer to Connection)
    user_data: usize = 0,
    /// Registration generation, assigned by `addSource` and carried in the
    /// backend's event identity (io_uring user_data high bits, kqueue udata). An
    /// fd number is reused across connections; a completion that outlives its fd
    /// (a lingering io_uring multishot CQE, a batched kevent) would otherwise
    /// route by fd to the connection that now holds the number. The poll loop
    /// drops any event whose gen does not match the live source. 0 = never
    /// bumped (timers, which are not reused). On Linux the poll's identity is
    /// `armed_gen` instead.
    gen: u32 = 0,
    /// Linux: the generation in the user_data of the poll the ring holds for
    /// this source, 0 when none is armed. Every change of interests cancels
    /// that poll and adds a fresh one under a new generation, so a completion
    /// from a poll since replaced or removed fails the check and is dropped.
    armed_gen: u32 = 0,
    /// Linux: the mask that poll was armed with.
    armed_mask: u32 = 0,
    /// Multishot poll ends that came back as a kernel error (a negative CQE, not
    /// `-ECANCELED`), with no good completion in between. A good completion
    /// resets it; a long enough run means re-arming only spins, so the reactor
    /// gives up. Reset whenever the source is re-registered.
    neg_ends: u8 = 0,
    /// Events reported for this source since it was registered: a stalled
    /// connection's line at shutdown tells "never woken" from "woken, then
    /// stuck". Wraps; only a change matters.
    events: u32 = 0,
};

/// A fired event returned by poll().
pub const Event = struct {
    fd: i32,
    tag: Tag,
    user_data: usize,
    readable: bool,
    writable: bool,
    err: bool,
    hangup: bool,
};

/// Maximum events returned per poll call.
const MAX_EVENTS = 256;

pub const Reactor = struct {
    /// Backend fd: kqueue on BSD (unused on Linux — io_uring handles it).
    poll_fd: if (is_bsd) i32 else void,
    allocator: Allocator,

    // Map fd → EventSource metadata for dispatch
    sources: std.AutoHashMap(i32, EventSource),

    // io_uring ring instance (Linux only)
    ring: if (is_linux) linux.IoUring else void,

    // Timer bookkeeping — timerfd per timer on Linux,
    // kqueue handles timers natively on BSD.
    timer_fds: if (is_linux) std.AutoHashMap(usize, i32) else void,

    // Reusable event buffers (platform-specific)
    kqueue_buf: if (is_bsd) [MAX_EVENTS]posix.Kevent else void,
    cqe_buf: if (is_linux) [MAX_EVENTS]linux.io_uring_cqe else void,

    // Internal result cache to hold converted events between poll calls
    result_cache: [MAX_EVENTS]Event = undefined,

    /// Poll arms the ring refused even after submitting to make room: a client
    /// fd is then closed, an infrastructure fd tried again at the next poll.
    /// The owner reads this for a metric.
    rearm_failures: u64 = 0,

    /// Next registration generation (see `EventSource.gen`). Starts at 1 so a
    /// zero gen means "never registered through addSource" (timers); wraps
    /// within 31 bits so it fits beside the fd in the io_uring user_data.
    next_gen: u32 = 1,

    /// Completions dropped because their generation no longer matched the live
    /// source: an event from a poll since replaced or removed (on Linux), or
    /// for an fd since closed and reused. The end of a poll this reactor
    /// cancelled is not counted. The owner reads this for a metric.
    stale_events_dropped: u64 = 0,

    /// Poll cancels rejected for an unexpected reason. Their CQEs carry
    /// INTERNAL_FLAG and are otherwise skipped, so a failing one would be
    /// invisible. Success isn't posted, and -ENOENT (a poll the kernel had
    /// already ended) is expected. The owner reads this for a metric; each is
    /// logged, at most once a second.
    internal_op_failures: u64 = 0,

    /// Monotonic ms of the last deferred-re-arm log, so a burst under load logs
    /// at most once an interval rather than per fd.
    arm_log_ms: u64 = 0,

    /// Linux: what each poll must become at the next flush (see `PollChanges`).
    changes: PollChanges = .{},
    /// Linux: what the last flush left: fds whose arm the ring refused and
    /// removed sources whose cancel it could not submit. The owner reads these
    /// for gauges; both are 0 in a healthy run.
    dirty_after_flush: u32 = 0,
    orphans_after_flush: u32 = 0,

    /// Tests only (gated on `builtin.is_test`): when set, the next `pollAdd`
    /// returns this error instead of touching the ring, and clears it. Every
    /// arm goes through the flush's `pollAdd`. Null in production.
    test_arm_error: ?anyerror = null,
    /// Tests only: while above zero, each `pollAdd` fails with
    /// `error.SubmissionQueueFull` and counts it down.
    test_arm_failures: u32 = 0,
    /// Multishot polls the kernel ended with -ECANCELED while still current
    /// (this reactor only cancels polls it has already replaced).
    cancel_ends: u64 = 0,

    const Self = @This();

    /// Once per node: below Linux 6.0 a full completion queue can leave a
    /// connection never polled again (see the -ECANCELED case in
    /// iouringProcessCqes). Warn, don't refuse.
    pub fn warnIfOldKernel() void {
        if (comptime !is_linux) return;
        const uts = posix.uname();
        const release = std.mem.sliceTo(&uts.release, 0);
        if (kernelBefore6(release)) log.warn("Linux {s} is older than 6.0: under heavy load a connection can stop being read. Flo needs Linux 6.0 or newer.", .{release});
    }

    fn kernelBefore6(release: []const u8) bool {
        const end = std.mem.indexOfScalar(u8, release, '.') orelse release.len;
        const major = std.fmt.parseInt(u32, release[0..end], 10) catch return false;
        return major < 6;
    }

    pub fn init(allocator: Allocator) !Self {
        if (comptime is_bsd) {
            const kq = try kqueueCreate();
            return .{
                .poll_fd = kq,
                .allocator = allocator,
                .sources = std.AutoHashMap(i32, EventSource).init(allocator),
                .ring = {},
                .timer_fds = {},
                .kqueue_buf = undefined,
                .cqe_buf = {},
            };
        } else if (comptime is_linux) {
            // A bare `error.PermissionDenied` here is nearly undiagnosable: it
            // names neither io_uring nor seccomp, and the usual cause is a
            // container runtime's default seccomp profile blocking the
            // io_uring syscalls.
            const ring = linux.IoUring.init(256, 0) catch |err| {
                switch (err) {
                    error.PermissionDenied, error.SystemOutdated => log.err(
                        "io_uring is unavailable ({s}). Flo's event loop requires io_uring on Linux.\n" ++
                            "  * Under a container runtime's default seccomp profile the io_uring syscalls are blocked.\n" ++
                            "    Run with `--security-opt seccomp=unconfined`, or use a profile that allows\n" ++
                            "    io_uring_setup, io_uring_enter and io_uring_register.\n" ++
                            "  * On kernels older than 5.1, io_uring does not exist and Flo cannot start.",
                        .{@errorName(err)},
                    ),
                    else => log.err("io_uring initialisation failed: {s}", .{@errorName(err)}),
                }
                return err;
            };
            return .{
                .poll_fd = {},
                .allocator = allocator,
                .sources = std.AutoHashMap(i32, EventSource).init(allocator),
                .ring = ring,
                .timer_fds = std.AutoHashMap(usize, i32).init(allocator),
                .kqueue_buf = {},
                .cqe_buf = undefined,
            };
        } else {
            @compileError("Unsupported OS — Reactor requires macOS/FreeBSD (kqueue) or Linux (io_uring)");
        }
    }

    pub fn deinit(self: *Self) void {
        if (comptime is_linux) {
            // Close all timerfd file descriptors
            var it = self.timer_fds.valueIterator();
            while (it.next()) |tfd_ptr| {
                _ = std.c.close(tfd_ptr.*);
            }
            self.timer_fds.deinit();
            self.ring.deinit();
        }
        self.sources.deinit();
        self.changes.deinit(self.allocator);
        if (comptime is_bsd) {
            _ = std.c.close(self.poll_fd);
        }
    }

    /// Register an event source (fd + interests). Each registration gets a fresh
    /// generation, so a reused fd number is a distinct source and a completion
    /// left over from the previous owner is dropped rather than misdelivered.
    pub fn addSource(self: *Self, source_in: EventSource) !void {
        var source = source_in;
        source.gen = self.nextGen();
        source.armed_gen = 0;
        if (comptime is_bsd) {
            try self.kqueueAddSource(source);
        } else if (comptime is_linux) {
            // A registration over a live one: its poll goes like a removed one.
            if (self.sources.get(source.fd)) |old| try self.changes.orphan(self.allocator, source.fd, old);
            try self.sources.put(source.fd, source);
            self.changes.mark(self.allocator, source.fd) catch |err| {
                _ = self.sources.remove(source.fd);
                return err;
            };
            return;
        }
        try self.sources.put(source.fd, source);
    }

    /// A fresh registration generation in `[1, 2^31)`, so it never collides with
    /// a timer's 0 and always fits beside the fd in a 64-bit io_uring user_data.
    fn nextGen(self: *Self) u32 {
        const g = self.next_gen;
        self.next_gen = if (self.next_gen >= 0x7FFF_FFFF) 1 else self.next_gen + 1;
        return g;
    }

    /// Pack an fd and its generation into an io_uring poll user_data: fd in the
    /// low 32 bits, gen in bits [32..62]. Bit 63 stays clear for INTERNAL_FLAG.
    fn pollUserData(fd: i32, gen: u32) u64 {
        return @as(u64, @as(u32, @bitCast(fd))) | (@as(u64, gen) << 32);
    }

    /// Remove an fd from the reactor. On Linux its poll is cancelled at the
    /// next flush, by its full user_data: the caller closes the fd at once,
    /// and the number may be reused before then.
    pub fn removeSource(self: *Self, fd: i32) void {
        if (comptime is_bsd) {
            self.kqueueRemoveSource(fd);
        } else if (comptime is_linux) {
            if (self.sources.get(fd)) |s| self.changes.orphan(self.allocator, fd, s) catch {
                // No room to hold it: cancel now, or the poll keeps the file open.
                self.queueCancel(pollUserData(fd, s.armed_gen)) catch |err|
                    log.err("reactor: could not stop polling fd {d}: {s}", .{ fd, @errorName(err) });
            };
        }
        _ = self.sources.remove(fd);
    }

    /// The live registration for `fd`, if any: its interests as the reactor
    /// records them, and its event count. For diagnostics.
    pub fn sourceOf(self: *const Self, fd: i32) ?EventSource {
        return self.sources.get(fd);
    }

    /// Modify event interests for an existing fd.
    pub fn modifyInterests(self: *Self, fd: i32, interests: Interests) !void {
        if (self.sources.getPtr(fd)) |source| {
            if (comptime is_bsd) {
                try self.kqueueModifyInterests(fd, interests, source);
            } else if (comptime is_linux) {
                if (interests.readable != source.interests.readable or interests.writable != source.interests.writable)
                    try self.changes.mark(self.allocator, fd);
            }
            source.interests = interests;
        }
    }

    /// Arm writable interest for a connection (commonly used after queueing response bytes).
    pub fn armWritable(self: *Self, fd: i32) !void {
        if (self.sources.getPtr(fd)) |source| {
            if (!source.interests.writable) {
                if (comptime is_bsd) {
                    var changelist: [1]posix.Kevent = undefined;
                    changelist[0] = makeKevent(fd, posix.system.EVFILT.WRITE, posix.system.EV.ADD | posix.system.EV.ENABLE, source.gen);
                    _ = try keventCall(self.poll_fd, &changelist, &.{}, null);
                } else if (comptime is_linux) {
                    try self.changes.mark(self.allocator, fd);
                }
                source.interests.writable = true;
            }
        }
    }

    /// Disarm writable interest (buffer drained, no more data to send).
    pub fn disarmWritable(self: *Self, fd: i32) !void {
        if (self.sources.getPtr(fd)) |source| {
            if (source.interests.writable) {
                if (comptime is_bsd) {
                    var changelist: [1]posix.Kevent = undefined;
                    changelist[0] = makeKevent(fd, posix.system.EVFILT.WRITE, posix.system.EV.DELETE, 0);
                    _ = try keventCall(self.poll_fd, &changelist, &.{}, null);
                } else if (comptime is_linux) {
                    try self.changes.mark(self.allocator, fd);
                }
                source.interests.writable = false;
            }
        }
    }

    /// Add a one-shot or repeating timer.
    /// `ident` is a unique timer ID, `interval_ms` is the period.
    pub fn addTimer(self: *Self, ident: usize, interval_ms: u32) !void {
        if (comptime is_bsd) {
            var changelist: [1]posix.Kevent = undefined;
            changelist[0] = .{
                .ident = ident,
                .filter = posix.system.EVFILT.TIMER,
                .flags = posix.system.EV.ADD | posix.system.EV.ENABLE,
                .fflags = 0,
                .data = @intCast(interval_ms),
                .udata = ident,
            };
            _ = try keventCall(self.poll_fd, &changelist, &.{}, null);
        } else if (comptime is_linux) {
            const tfd_rc = linux.timerfd_create(.MONOTONIC, .{ .CLOEXEC = true });
            if (posix.errno(@as(isize, @bitCast(tfd_rc))) != .SUCCESS) return error.TimerCreateFailed;
            const tfd: i32 = @intCast(tfd_rc);
            errdefer _ = std.c.close(tfd);

            // Convert interval_ms to itimerspec (repeating timer)
            const secs: i64 = @intCast(interval_ms / 1000);
            const nsecs: i64 = @intCast((@as(u64, interval_ms) % 1000) * 1_000_000);
            const spec = linux.itimerspec{
                .it_interval = .{ .sec = secs, .nsec = nsecs },
                .it_value = .{ .sec = secs, .nsec = nsecs },
            };
            const settime_rc = linux.timerfd_settime(tfd, .{}, &spec, null);
            if (posix.errno(@as(isize, @bitCast(settime_rc))) != .SUCCESS) return error.TimerSetFailed;

            // Register timerfd as a source with .timer tag so poll identifies it
            try self.sources.put(tfd, .{
                .fd = tfd,
                .tag = .timer,
                .interests = .{ .readable = true },
                .user_data = ident,
            });

            // Armed with a multishot poll at the next flush.
            try self.changes.mark(self.allocator, tfd);

            // Track timerfd so we can close it in deinit
            try self.timer_fds.put(ident, tfd);
        }
    }

    /// Poll for events. Returns slice of fired events.
    /// `timeout_ms`: 0 = non-blocking, null = block indefinitely
    pub fn poll(self: *Self, timeout_ms: ?u32) ![]const Event {
        if (comptime is_bsd) {
            return self.kqueuePoll(timeout_ms);
        } else if (comptime is_linux) {
            return self.iouringPoll(timeout_ms);
        }
    }

    // ───────────────────────────────────────────────────────────────
    //  kqueue backend (macOS / FreeBSD)
    // ───────────────────────────────────────────────────────────────

    fn kqueueAddSource(self: *Self, source: EventSource) !void {
        var changelist: [2]posix.Kevent = undefined;
        var nchanges: usize = 0;

        // The kevent udata carries the registration generation, not the
        // Connection pointer: the poll loop reads user_data back from the live
        // source, and uses the udata only to drop a stale event after fd reuse.
        if (source.interests.readable) {
            changelist[nchanges] = makeKevent(
                source.fd,
                posix.system.EVFILT.READ,
                posix.system.EV.ADD | posix.system.EV.ENABLE,
                source.gen,
            );
            nchanges += 1;
        }

        if (source.interests.writable) {
            changelist[nchanges] = makeKevent(
                source.fd,
                posix.system.EVFILT.WRITE,
                posix.system.EV.ADD | posix.system.EV.ENABLE,
                source.gen,
            );
            nchanges += 1;
        }

        if (nchanges > 0) {
            _ = try keventCall(self.poll_fd, changelist[0..nchanges], &.{}, null);
        }
    }

    fn kqueueRemoveSource(self: *Self, fd: i32) void {
        var changelist: [2]posix.Kevent = undefined;
        changelist[0] = makeKevent(fd, posix.system.EVFILT.READ, posix.system.EV.DELETE, 0);
        changelist[1] = makeKevent(fd, posix.system.EVFILT.WRITE, posix.system.EV.DELETE, 0);
        _ = keventCall(self.poll_fd, &changelist, &.{}, null) catch {};
    }

    fn kqueueModifyInterests(self: *Self, fd: i32, interests: Interests, source: *EventSource) !void {
        var changelist: [2]posix.Kevent = undefined;
        var nchanges: usize = 0;

        if (interests.readable and !source.interests.readable) {
            changelist[nchanges] = makeKevent(fd, posix.system.EVFILT.READ, posix.system.EV.ADD | posix.system.EV.ENABLE, source.gen);
            nchanges += 1;
        } else if (!interests.readable and source.interests.readable) {
            changelist[nchanges] = makeKevent(fd, posix.system.EVFILT.READ, posix.system.EV.DELETE, 0);
            nchanges += 1;
        }

        if (interests.writable and !source.interests.writable) {
            changelist[nchanges] = makeKevent(fd, posix.system.EVFILT.WRITE, posix.system.EV.ADD | posix.system.EV.ENABLE, source.gen);
            nchanges += 1;
        } else if (!interests.writable and source.interests.writable) {
            changelist[nchanges] = makeKevent(fd, posix.system.EVFILT.WRITE, posix.system.EV.DELETE, 0);
            nchanges += 1;
        }

        if (nchanges > 0) {
            _ = try keventCall(self.poll_fd, changelist[0..nchanges], &.{}, null);
        }
    }

    fn kqueuePoll(self: *Self, timeout_ms: ?u32) ![]const Event {
        const timeout: ?posix.timespec = if (timeout_ms) |ms| .{
            .sec = @intCast(ms / 1000),
            .nsec = @intCast((@as(u64, ms) % 1000) * 1_000_000),
        } else null;

        const nready = keventCall(
            self.poll_fd,
            &.{}, // no changes
            &self.kqueue_buf,
            if (timeout) |*t| t else null,
        ) catch |err| {
            if (err == error.Interrupted) return &.{};
            return err;
        };

        var count: usize = 0;
        for (self.kqueue_buf[0..nready]) |kev| {
            const fd: i32 = @intCast(kev.ident);

            // Timer events
            if (kev.filter == posix.system.EVFILT.TIMER) {
                self.result_cache[count] = .{
                    .fd = fd,
                    .tag = .timer,
                    .user_data = kev.udata,
                    .readable = false,
                    .writable = false,
                    .err = false,
                    .hangup = false,
                };
                count += 1;
                continue;
            }

            const source = self.sources.getPtr(fd);
            // Drop a stale event whose generation no longer matches the live
            // source — the fd was closed and reused since this kevent was armed.
            if (source) |s| {
                if (s.gen != @as(u32, @intCast(kev.udata & 0x7FFF_FFFF))) {
                    self.stale_events_dropped += 1;
                    continue;
                }
            }
            const tag = if (source) |s| s.tag else Tag.client_read;
            const udata = if (source) |s| s.user_data else 0;

            if (source) |s| s.events +%= 1;
            // EOF on the read filter with no error is the client closing its
            // side: reported readable, as Linux does, so what came with it
            // is read and answered and the read of 0 says it closed. With
            // an error (a reset) it is an error. The write filter's EOF is
            // left to the failed write.
            const is_eof = (kev.flags & posix.system.EV.EOF) != 0;
            const is_err = (kev.flags & posix.system.EV.ERROR) != 0 or
                (is_eof and kev.filter == posix.system.EVFILT.READ and kev.fflags != 0);

            self.result_cache[count] = .{
                .fd = fd,
                .tag = tag,
                .user_data = udata,
                .readable = kev.filter == posix.system.EVFILT.READ,
                .writable = kev.filter == posix.system.EVFILT.WRITE,
                .err = is_err,
                .hangup = false,
            };
            count += 1;
        }

        return self.result_cache[0..count];
    }

    // ───────────────────────────────────────────────────────────────
    //  io_uring backend (Linux)
    //  Multi-shot poll for network/timer fds, native async I/O.
    // ───────────────────────────────────────────────────────────────

    // The ring's submission queue holds 256 entries, so a flush with more
    // changes than that fills it. Each queueing below then submits what is
    // queued and tries again, up to ARM_TRIES times, within the same flush.

    /// How many times a queueing submits the queue and tries again before it
    /// returns the error. A full submission queue clears once the kernel takes
    /// it, so this fails only when the submit itself does.
    const ARM_TRIES = 3;

    fn pollAdd(self: *Self, user_data: u64, fd: i32, mask: u32) !void {
        if (builtin.is_test) {
            if (self.test_arm_error) |e| {
                self.test_arm_error = null;
                return e;
            }
            if (self.test_arm_failures > 0) {
                self.test_arm_failures -= 1;
                return error.SubmissionQueueFull;
            }
        }
        var tries: u8 = 0;
        while (true) : (tries += 1) {
            if (self.ring.poll_add(user_data, fd, mask)) |sqe| {
                sqe.len = linux.IORING_POLL_ADD_MULTI;
                return;
            } else |err| {
                if (tries + 1 >= ARM_TRIES) return err;
                _ = try self.ring.submit();
            }
        }
    }

    /// Queue a cancel of the poll whose user_data is `target`. Unlike an
    /// in-place update or remove, a cancel is not refused when a wake owns the
    /// poll: the owner sees it and ends the poll with -ECANCELED. Its own
    /// success isn't posted; a poll already ended gives -ENOENT.
    fn queueCancel(self: *Self, target: u64) !void {
        var tries: u8 = 0;
        while (true) : (tries += 1) {
            if (self.ring.cancel(target | INTERNAL_FLAG, target, 0)) |sqe| {
                sqe.flags |= linux.IOSQE_CQE_SKIP_SUCCESS;
                return;
            } else |err| {
                if (tries + 1 >= ARM_TRIES) return err;
                _ = try self.ring.submit();
            }
        }
    }

    /// The ring, as `PollChanges.flush` uses it.
    const RingOps = struct {
        reactor: *Self,
        pub fn cancel(ops: RingOps, user_data: u64) !void {
            return ops.reactor.queueCancel(user_data);
        }
        pub fn add(ops: RingOps, user_data: u64, fd: i32, mask: u32) !void {
            return ops.reactor.pollAdd(user_data, fd, mask);
        }
    };

    /// Top of each poll: bring every poll to what its source wants. A client
    /// fd whose arm the ring refused is reported as an error, at the front of
    /// `result_cache`, so the shard closes it; an infrastructure fd, or a
    /// client fd with no room left to report it, stays marked for the next
    /// poll, which then doesn't sleep. Returns how many error events it wrote.
    fn flushChanges(self: *Self) usize {
        self.changes.flush(&self.sources, RingOps{ .reactor = self }) catch |err| {
            self.orphans_after_flush = @intCast(self.changes.orphans.items.len);
            if (self.armLogDue()) log.err("reactor: could not submit poll cancels ({s}); trying again next poll", .{@errorName(err)});
            return 0;
        };
        // Every removed source's poll is cancelled within the flush after its
        // removal, so no orphan outlives a tick.
        assert(self.changes.orphans.items.len == 0);
        self.orphans_after_flush = 0;
        var errs: usize = 0;
        var i: usize = 0;
        while (i < self.changes.dirty.count()) {
            const fd = self.changes.dirty.keys()[i];
            self.rearm_failures += 1;
            const source = self.sources.get(fd).?; // the flush dropped those without one
            if (source.tag == .client_read and errs < self.result_cache.len) {
                self.result_cache[errs] = .{ .fd = fd, .tag = source.tag, .user_data = source.user_data, .readable = false, .writable = false, .err = true, .hangup = false };
                errs += 1;
                self.changes.dirty.swapRemoveAt(i);
            } else i += 1;
        }
        self.dirty_after_flush = @intCast(self.changes.dirty.count());
        if ((errs > 0 or self.dirty_after_flush > 0) and self.armLogDue())
            log.warn("reactor: the ring refused poll arms: closed {d} connections, {d} fds wait for the next poll (rearm_failures={d})", .{ errs, self.dirty_after_flush, self.rearm_failures });
        return errs;
    }

    /// A poll that ended while its source still wants events: re-armed at the
    /// next flush.
    fn markDirty(self: *Self, fd: i32) void {
        self.changes.mark(self.allocator, fd) catch {
            self.rearm_failures += 1;
            log.err("reactor: fd {d} could not be marked to re-arm; it is no longer polled", .{fd});
        };
    }

    fn iouringPoll(self: *Self, timeout_ms: ?u32) ![]const Event {
        // Bring every poll to what its source wants, then submit. Error events
        // the flush raises (a client fd it could not arm) go at the front of
        // result_cache; this tick's completions follow.
        const start = self.flushChanges();
        _ = try self.ring.submit();
        // An fd still to arm must not wait out a sleep.
        const wait: ?u32 = if (self.changes.dirty.count() > 0) 0 else timeout_ms;

        // Take only as many completions as result_cache has room for: each
        // yields at most one event, so none is dropped. A multishot poll
        // reports data once, as it arrives, so an event dropped here would
        // never be reported again. The rest stay in the completion queue for
        // the next poll.
        const room = self.result_cache.len - start;
        if (room == 0) return self.result_cache[0..start];
        const cqes = self.cqe_buf[0..room];

        // With error events already in hand, return them now rather than wait.
        if (start > 0) return self.iouringProcessCqes(start, try self.ring.copy_cqes(cqes, 0));

        if (wait) |ms| {
            if (ms == 0) {
                // Non-blocking: just check for available completions
                const n = try self.ring.copy_cqes(cqes, 0);
                return self.iouringProcessCqes(start, n);
            }
            // Timed wait: submit a timeout SQE, then block until an event or timeout
            var ts = linux.kernel_timespec{
                .sec = @intCast(ms / 1000),
                .nsec = @intCast((@as(u64, ms) % 1000) * 1_000_000),
            };
            // count = 1: the timeout completes with the first other event,
            // so a wake does not leave it armed to fire an empty tick later.
            _ = try self.ring.timeout(TIMEOUT_SENTINEL, &ts, 1, 0);
            // A signal landing on this thread (a stop, say) is an empty poll,
            // as on kqueue, not a failed tick.
            _ = self.ring.submit_and_wait(1) catch |err| switch (err) {
                error.SignalInterrupt => return self.result_cache[0..start],
                else => return err,
            };
            const n = try self.ring.copy_cqes(cqes, 0);
            return self.iouringProcessCqes(start, n);
        } else {
            // Block indefinitely until at least one event
            const n = try self.ring.copy_cqes(cqes, 1);
            return self.iouringProcessCqes(start, n);
        }
    }

    /// Each of the `n` CQEs adds at most one event to `result_cache` after the
    /// `start` already there: a client fd given up on (giveUpSource, then
    /// `continue`) or a readiness event, never both. iouringPoll copies at
    /// most `result_cache.len - start` CQEs, so every write below has room.
    fn iouringProcessCqes(self: *Self, start: usize, n: u32) ![]const Event {
        assert(start + n <= self.result_cache.len);
        var count: usize = start;
        for (self.cqe_buf[0..n]) |cqe| {
            // Skip timeout sentinel CQEs
            if (cqe.user_data == TIMEOUT_SENTINEL) continue;

            // A cancel's own completion carries no event. Success isn't posted
            // and -ENOENT means the poll had already ended; anything else is a
            // rejected cancel, which must not vanish: count it and log it.
            if (cqe.user_data & INTERNAL_FLAG != 0) {
                if (cqe.res < 0 and cqe.res != -@as(i32, @backingInt(linux.E.NOENT))) {
                    self.internal_op_failures += 1;
                    if (self.armLogDue()) log.warn("reactor: an internal poll op (a cancel) was rejected ({d}); internal_op_failures={d}", .{ cqe.res, self.internal_op_failures });
                }
                continue;
            }

            const fd: i32 = @bitCast(@as(u32, @intCast(cqe.user_data & 0xFFFFFFFF)));
            const source = self.sources.getPtr(fd) orelse continue;

            // Only the poll armed now speaks for the source. A completion from
            // one since replaced or removed (its last events, its -ECANCELED,
            // or an earlier owner's of a reused fd) is dropped: the poll that
            // replaced it reports what is ready as it is armed.
            const gen: u32 = @intCast((cqe.user_data >> 32) & 0x7FFF_FFFF);
            if (source.armed_gen != gen) {
                if (cqe.res != -@as(i32, @backingInt(linux.E.CANCELED))) self.stale_events_dropped += 1;
                continue;
            }

            // A negative result on the current poll is the kernel ending it:
            // this reactor only cancels polls it has already replaced. Linux
            // 5.18 and 5.19 end one with -ECANCELED when the completion queue
            // is full. Re-arm it at the next flush; but a re-arm the kernel
            // fails at once would hot-loop, so after a run of them give up.
            if (cqe.res < 0) {
                source.armed_gen = 0;
                if (cqe.res == -@as(i32, @backingInt(linux.E.CANCELED))) self.cancel_ends += 1;
                source.neg_ends +|= 1;
                if (source.neg_ends > MAX_NEG_ENDS) {
                    count = self.giveUpSource(fd, source.*, count);
                } else {
                    self.markDirty(fd);
                }
                continue;
            }
            // A good completion: the poll is healthy, so forget earlier failures.
            source.neg_ends = 0;

            // Timer: drain the timerfd counter to prevent re-triggering
            if (source.tag == .timer) {
                var buf: [8]u8 = undefined;
                _ = posix.read(fd, &buf) catch {};
            }

            // Between a change and the flush that applies it, the armed poll
            // still has the old mask: report only what is asked for now, as
            // kqueue does, or a connection taken off reading would be read.
            const revents: u32 = @intCast(cqe.res);
            const event: Event = .{
                .fd = fd,
                .tag = source.tag,
                .user_data = source.user_data,
                .readable = (revents & linux.POLL.IN) != 0 and source.interests.readable,
                .writable = (revents & linux.POLL.OUT) != 0 and source.interests.writable,
                .err = (revents & linux.POLL.ERR) != 0,
                .hangup = (revents & linux.POLL.HUP) != 0,
            };
            if (event.readable or event.writable or event.err or event.hangup) {
                source.events +%= 1;
                // This CQE's one event: count <= start + (CQEs before it) < start + n.
                assert(count < self.result_cache.len);
                self.result_cache[count] = event;
                count += 1;
            }

            // A multishot poll the kernel dropped (IORING_CQE_F_MORE not set)
            // must be re-armed, or the fd is never polled again.
            if (cqe.flags & linux.IORING_CQE_F_MORE == 0) {
                source.armed_gen = 0;
                self.markDirty(fd);
            }
        }
        return self.result_cache[0..count];
    }

    /// After `MAX_NEG_ENDS` immediate re-arm failures in a row, stop re-arming
    /// `fd`. A client fd is surfaced as an error event (appended at `count`) so
    /// the shard closes it; an infrastructure fd cannot be closed, so it is
    /// logged loudly and left. Either way it is no longer marked to re-arm.
    /// Called only from iouringProcessCqes, where the appended event is the
    /// one event of the CQE being processed (the caller then `continue`s), so
    /// it is counted within that CQE's room.
    fn giveUpSource(self: *Self, fd: i32, source: EventSource, count: usize) usize {
        _ = self.changes.dirty.swapRemove(fd);
        if (source.tag == .client_read) {
            assert(count < self.result_cache.len);
            self.result_cache[count] = .{ .fd = fd, .tag = source.tag, .user_data = source.user_data, .readable = false, .writable = false, .err = true, .hangup = false };
            return count + 1;
        }
        if (self.armLogDue()) log.err("reactor: fd {d} ({s}) keeps failing to re-arm; giving up on it", .{ fd, @tagName(source.tag) });
        return count;
    }

    const ARM_LOG_INTERVAL_MS = 1000;
    /// Consecutive immediate re-arm failures tolerated before giving up on an fd.
    const MAX_NEG_ENDS = 3;

    /// Rate-limit the arm-failure logs to one per `ARM_LOG_INTERVAL_MS`.
    fn armLogDue(self: *Self) bool {
        const now = @import("stdx").time.monotonicMs();
        if (now -| self.arm_log_ms < ARM_LOG_INTERVAL_MS) return false;
        self.arm_log_ms = now;
        return true;
    }

    // ───────────────────────────────────────────────────────────────
    //  Shared helpers
    // ───────────────────────────────────────────────────────────────

    fn makeKevent(fd: i32, filter: i16, flags: u16, udata: usize) posix.Kevent {
        return .{
            .ident = @intCast(fd),
            .filter = filter,
            .flags = flags,
            .fflags = 0,
            .data = 0,
            .udata = udata,
        };
    }
};

/// Poll bits as Linux defines them. `PollChanges` is the Linux backend's, but
/// is tested on every OS.
const POLL_IN: u32 = 0x001;
const POLL_OUT: u32 = 0x004;
comptime {
    if (is_linux) assert(POLL_IN == linux.POLL.IN and POLL_OUT == linux.POLL.OUT);
}

fn pollMask(interests: Interests) u32 {
    var mask: u32 = 0;
    if (interests.readable) mask |= POLL_IN;
    if (interests.writable) mask |= POLL_OUT;
    return mask;
}

/// The Linux backend's poll bookkeeping, kept apart from the ring so it is
/// tested on every OS. A change of interests only records what the source
/// wants (`EventSource.interests`) and marks its fd; `flush`, once at the top
/// of each poll, brings the ring to that: it cancels the armed poll by its
/// full user_data and adds a fresh one under a new generation. A cancel takes
/// effect even when a wake owns the poll, where an in-place update or remove
/// can be refused and leave the old mask armed.
pub const PollChanges = struct {
    /// fds whose poll may not match what their source wants. Not marked means
    /// it does, or the source was given up on.
    dirty: std.AutoArrayHashMapUnmanaged(i32, void) = .empty,
    /// The user_data of polls whose source was removed, cancelled first at the
    /// next flush. Held by the full user_data, never the fd: the caller closes
    /// the fd at once and the number is reused.
    orphans: std.ArrayListUnmanaged(u64) = .empty,
    /// Next poll generation, in `[1, GEN_MAX]`.
    next_gen: u32 = 1,

    /// Generations share the user_data's top 31 bits with INTERNAL_FLAG above.
    pub const GEN_MAX: u32 = 0x7FFF_FFFF;

    pub fn deinit(self: *PollChanges, allocator: Allocator) void {
        self.dirty.deinit(allocator);
        self.orphans.deinit(allocator);
    }

    pub fn mark(self: *PollChanges, allocator: Allocator, fd: i32) !void {
        try self.dirty.put(allocator, fd, {});
    }

    /// `fd`'s source is going: nothing is armed for it again, and its armed
    /// poll, if any, is cancelled at the next flush.
    pub fn orphan(self: *PollChanges, allocator: Allocator, fd: i32, source: EventSource) !void {
        _ = self.dirty.swapRemove(fd);
        if (source.armed_gen != 0) try self.orphans.append(allocator, Reactor.pollUserData(fd, source.armed_gen));
    }

    /// A generation for a new poll on `fd`. Every applied change takes one,
    /// so the counter wraps (in hours, under heavy churn). That is safe
    /// because no poll outlives a wrap: a replaced poll is cancelled in the
    /// same submit as its replacement is added, and a removed source's poll
    /// at the next flush, which submits and continues when the queue fills;
    /// what either posts is dropped by the generation check long before the
    /// counter comes round. While either is still live on `fd`, its
    /// generation is skipped: `replacing`, and any orphan's. Never 0, which
    /// means none armed.
    pub fn nextGenFor(self: *PollChanges, fd: i32, replacing: u32) u32 {
        while (true) {
            const g = self.next_gen;
            self.next_gen = if (g >= GEN_MAX) 1 else g + 1;
            if (g == replacing or self.orphaned(Reactor.pollUserData(fd, g))) continue;
            return g;
        }
    }

    fn orphaned(self: *const PollChanges, user_data: u64) bool {
        for (self.orphans.items) |o| if (o == user_data) return true;
        return false;
    }

    /// Cancel every orphan, then bring each marked fd's poll to what its
    /// source wants. `ring` has `cancel(user_data)` and `add(user_data, fd,
    /// mask)`, each `!void`, queued in call order: an fd's cancel always
    /// precedes its add. An fd whose change the ring refused stays marked.
    /// Fails only when an orphan's cancel can't be queued; the orphans are
    /// kept for the next flush then (a repeated cancel gives -ENOENT).
    pub fn flush(self: *PollChanges, sources: *std.AutoHashMap(i32, EventSource), ring: anytype) !void {
        for (self.orphans.items) |user_data| try ring.cancel(user_data);
        var i: usize = 0;
        while (i < self.dirty.count()) {
            const fd = self.dirty.keys()[i];
            const source = sources.getPtr(fd) orelse {
                self.dirty.swapRemoveAt(i);
                continue;
            };
            if (self.apply(fd, source, ring)) self.dirty.swapRemoveAt(i) else i += 1;
        }
        // Held until the adds above were given their generations.
        self.orphans.clearRetainingCapacity();
    }

    /// True when `fd`'s poll now matches what its source wants. A change
    /// back to the armed mask still replaces the poll: a multishot poll
    /// reports readiness once, and what it reported may not have been read
    /// (reads were held); a fresh poll reports what is ready now.
    fn apply(self: *PollChanges, fd: i32, source: *EventSource, ring: anytype) bool {
        const want = pollMask(source.interests);
        const replacing = source.armed_gen;
        if (replacing != 0) {
            ring.cancel(Reactor.pollUserData(fd, replacing)) catch return false;
            source.armed_gen = 0;
        }
        if (want == 0) return true;
        const g = self.nextGenFor(fd, replacing);
        ring.add(Reactor.pollUserData(fd, g), fd, want) catch return false;
        source.armed_gen = g;
        source.armed_mask = want;
        return true;
    }
};

// ── Tests ──

test "Reactor: each event reported for a source is counted on it, and a source not woken counts none" {
    const pipe = try @import("stdx").io.pipe();
    defer {
        _ = std.c.close(pipe[0]);
        _ = std.c.close(pipe[1]);
    }
    const quiet = try @import("stdx").io.pipe();
    defer {
        _ = std.c.close(quiet[0]);
        _ = std.c.close(quiet[1]);
    }
    var reactor = try Reactor.init(std.testing.allocator);
    defer reactor.deinit();
    try reactor.addSource(.{ .fd = pipe[0], .tag = .client_read, .interests = .{ .readable = true } });
    try reactor.addSource(.{ .fd = quiet[0], .tag = .client_read, .interests = .{ .readable = true } });
    _ = std.c.write(pipe[1], "X", 1);
    _ = try reactor.poll(100);
    try std.testing.expectEqual(@as(u32, 1), reactor.sourceOf(pipe[0]).?.events);
    try std.testing.expectEqual(@as(u32, 0), reactor.sourceOf(quiet[0]).?.events);
    try std.testing.expect(reactor.sourceOf(-1) == null);
}

test "Reactor: a client that writes and closes its side is reported readable, not as an error or hangup" {
    var pair: [2]std.posix.fd_t = undefined;
    try std.testing.expectEqual(@as(c_int, 0), std.c.socketpair(std.c.AF.UNIX, std.c.SOCK.STREAM, 0, &pair));
    defer {
        _ = std.c.close(pair[0]);
        _ = std.c.close(pair[1]);
    }
    var reactor = try Reactor.init(std.testing.allocator);
    defer reactor.deinit();
    try reactor.addSource(.{ .fd = pair[0], .tag = .client_read, .interests = .{ .readable = true } });
    _ = std.c.write(pair[1], "X", 1);
    try std.testing.expectEqual(@as(c_int, 0), std.c.shutdown(pair[1], std.c.SHUT.WR));
    var seen = false;
    for (0..10) |_| {
        for (try reactor.poll(100)) |ev| {
            if (ev.fd != pair[0]) continue;
            seen = true;
            try std.testing.expect(ev.readable);
            try std.testing.expect(!ev.err);
            try std.testing.expect(!ev.hangup);
        }
        if (seen) break;
    }
    try std.testing.expect(seen);
}

test "Reactor: create and destroy" {
    const allocator = std.testing.allocator;
    var reactor = try Reactor.init(allocator);
    defer reactor.deinit();
}

test "Reactor: register pipe fd, verify callback fires" {
    const allocator = std.testing.allocator;

    // Create a pipe
    const pipe = try @import("stdx").io.pipe();
    defer {
        _ = std.c.close(pipe[0]);
        _ = std.c.close(pipe[1]);
    }

    var reactor = try Reactor.init(allocator);
    defer reactor.deinit();

    // Register read end for readable interest
    try reactor.addSource(.{
        .fd = pipe[0],
        .tag = .acceptor_pipe,
        .interests = .{ .readable = true },
        .user_data = 42,
    });

    // Write a byte to make the pipe readable
    _ = std.c.write(pipe[1], "X", 1);

    // Poll — should fire
    const events = try reactor.poll(100);
    try std.testing.expect(events.len >= 1);

    var found = false;
    for (events) |ev| {
        if (ev.fd == pipe[0] and ev.tag == .acceptor_pipe) {
            try std.testing.expect(ev.readable);
            try std.testing.expectEqual(@as(usize, 42), ev.user_data);
            found = true;
        }
    }
    try std.testing.expect(found);
}

test "Reactor: timer fires" {
    const allocator = std.testing.allocator;
    var reactor = try Reactor.init(allocator);
    defer reactor.deinit();

    // Add a 10ms timer
    try reactor.addTimer(99, 10);

    // Sleep a bit then poll
    @import("stdx").time.sleep(20 * std.time.ns_per_ms);

    const events = try reactor.poll(50);
    var timer_fired = false;
    for (events) |ev| {
        if (ev.tag == .timer and ev.user_data == 99) {
            timer_fired = true;
        }
    }
    try std.testing.expect(timer_fired);
}

test "Reactor: add and remove source" {
    const allocator = std.testing.allocator;

    const pipe = try @import("stdx").io.pipe();
    defer {
        _ = std.c.close(pipe[0]);
        _ = std.c.close(pipe[1]);
    }

    var reactor = try Reactor.init(allocator);
    defer reactor.deinit();

    try reactor.addSource(.{
        .fd = pipe[0],
        .tag = .client_read,
        .interests = .{ .readable = true },
    });

    // Should be registered
    try std.testing.expect(reactor.sources.contains(pipe[0]));

    // Remove
    reactor.removeSource(pipe[0]);
    try std.testing.expect(!reactor.sources.contains(pipe[0]));
}

test "Reactor: arm and disarm writable" {
    const allocator = std.testing.allocator;

    const pipe = try @import("stdx").io.pipe();
    defer {
        _ = std.c.close(pipe[0]);
        _ = std.c.close(pipe[1]);
    }

    var reactor = try Reactor.init(allocator);
    defer reactor.deinit();

    // Register with readable only
    try reactor.addSource(.{
        .fd = pipe[1],
        .tag = .client_write,
        .interests = .{ .readable = false, .writable = false },
    });

    // Arm writable
    try reactor.armWritable(pipe[1]);
    {
        const source = reactor.sources.get(pipe[1]).?;
        try std.testing.expect(source.interests.writable);
    }

    // Disarm writable
    try reactor.disarmWritable(pipe[1]);
    {
        const source = reactor.sources.get(pipe[1]).?;
        try std.testing.expect(!source.interests.writable);
    }
}

test "Reactor: a connection not read for a while, with nothing to send, is read again once asked" {
    var pair: [2]std.posix.fd_t = undefined;
    try std.testing.expectEqual(@as(c_int, 0), std.c.socketpair(std.c.AF.UNIX, std.c.SOCK.STREAM, 0, &pair));
    defer for (pair) |fd| {
        _ = std.c.close(fd);
    };
    var reactor = try Reactor.init(std.testing.allocator);
    defer reactor.deinit();
    try reactor.addSource(.{ .fd = pair[0], .tag = .client_read, .interests = .{ .readable = true } });
    _ = std.c.write(pair[1], "X", 1);

    const Seen = struct {
        fn of(events: []const Event, fd: i32) ?Event {
            for (events) |ev| if (ev.fd == fd) return ev;
            return null;
        }
    };
    // Reads off, and something to send: only writable is reported, though
    // a byte waits to be read.
    try reactor.modifyInterests(pair[0], .{ .readable = false, .writable = false });
    try reactor.armWritable(pair[0]);
    const writable = Seen.of(try reactor.poll(100), pair[0]).?;
    try std.testing.expect(writable.writable and !writable.readable);
    // Sent: no interest left at all, and nothing is reported.
    try reactor.disarmWritable(pair[0]);
    try std.testing.expect(Seen.of(try reactor.poll(10), pair[0]) == null);
    // Asked to read again: the waiting byte is reported.
    try reactor.modifyInterests(pair[0], .{ .readable = true, .writable = false });
    const readable = Seen.of(try reactor.poll(100), pair[0]).?;
    try std.testing.expect(readable.readable);
    if (comptime is_linux) try std.testing.expectEqual(@as(u64, 0), reactor.internal_op_failures);
}

test "Reactor: reads turned off and on again before a poll report the data waiting, and data sent after" {
    // A connection held and released within one tick: the old poll's end
    // and the new one reach the next poll together.
    var pair: [2]std.posix.fd_t = undefined;
    try std.testing.expectEqual(@as(c_int, 0), std.c.socketpair(std.c.AF.UNIX, std.c.SOCK.STREAM, 0, &pair));
    defer for (pair) |fd| {
        _ = std.c.close(fd);
    };
    try @import("stdx").net.sysFcntlSetNonblocking(pair[0]);
    var reactor = try Reactor.init(std.testing.allocator);
    defer reactor.deinit();
    try reactor.addSource(.{ .fd = pair[0], .tag = .client_read, .interests = .{ .readable = true } });
    const Seen = struct {
        fn readable(r: *Reactor, fd: i32) !bool {
            for (0..4) |_| {
                for (try r.poll(50)) |ev| if (ev.fd == fd and ev.readable) return true;
            }
            return false;
        }
    };
    _ = std.c.write(pair[1], "X", 1);
    try std.testing.expect(try Seen.readable(&reactor, pair[0]));
    // Off and on, no poll between: the byte still waits, and is reported.
    try reactor.modifyInterests(pair[0], .{ .readable = false, .writable = false });
    try reactor.modifyInterests(pair[0], .{ .readable = true, .writable = false });
    try std.testing.expect(try Seen.readable(&reactor, pair[0]));
    // Read out; what comes next is reported too: the source isn't lost.
    var buf: [8]u8 = undefined;
    _ = std.c.read(pair[0], &buf, buf.len);
    _ = std.c.write(pair[1], "Y", 1);
    try std.testing.expect(try Seen.readable(&reactor, pair[0]));
    if (comptime is_linux) try std.testing.expectEqual(@as(u64, 0), reactor.internal_op_failures);
}

test "Reactor: more interest changes in one tick than the submission queue holds all take effect" {
    // Only io_uring queues changes; kqueue applies each at once.
    if (comptime !is_linux) return error.SkipZigTest;
    const n = 300; // each loop below makes 300 changes: more than the ring's 256 entries
    var pairs: [n][2]std.posix.fd_t = undefined;
    var opened: usize = 0;
    defer for (pairs[0..opened]) |p| {
        _ = std.c.close(p[0]);
        _ = std.c.close(p[1]);
    };
    var reactor = try Reactor.init(std.testing.allocator);
    defer reactor.deinit();
    for (&pairs) |*p| {
        try std.testing.expectEqual(@as(c_int, 0), std.c.socketpair(std.c.AF.UNIX, std.c.SOCK.STREAM, 0, p));
        opened += 1;
        try reactor.addSource(.{ .fd = p[0], .tag = .client_read, .interests = .{ .readable = true } });
    }
    _ = try reactor.poll(0);
    for (pairs) |p| try reactor.modifyInterests(p[0], .{ .readable = false, .writable = false });
    for (pairs) |p| try reactor.modifyInterests(p[0], .{ .readable = true, .writable = false });
    for (pairs) |p| try reactor.armWritable(p[0]);
    for (pairs) |p| try reactor.disarmWritable(p[0]);
    // Net of the above, nothing changed. Now a real change for every fd: a
    // cancel and an add each, twice what the queue holds, in one flush.
    for (pairs) |p| try reactor.armWritable(p[0]);
    for (pairs) |p| _ = std.c.write(p[1], "X", 1);

    var seen = std.AutoHashMap(i32, void).init(std.testing.allocator);
    defer seen.deinit();
    var polls: usize = 0;
    while (seen.count() < n and polls < 50) : (polls += 1) {
        for (try reactor.poll(100)) |ev| {
            if (ev.readable) try seen.put(ev.fd, {});
        }
    }
    try std.testing.expectEqual(@as(usize, n), seen.count());
    // Polls the full completion queue ended are marked again as they are
    // reaped; what each flush leaves is what matters.
    try std.testing.expectEqual(@as(u32, 0), reactor.dirty_after_flush);
    try std.testing.expectEqual(@as(u64, 0), reactor.internal_op_failures);
}

test "Reactor: a multishot poll the kernel ends is re-armed at the next poll" {
    if (is_linux) {
        var pair: [2]std.posix.fd_t = undefined;
        try std.testing.expectEqual(@as(c_int, 0), std.c.socketpair(std.c.AF.UNIX, std.c.SOCK.STREAM, 0, &pair));
        defer {
            _ = std.c.close(pair[0]);
            _ = std.c.close(pair[1]);
        }
        var reactor = try Reactor.init(std.testing.allocator);
        defer reactor.deinit();
        try reactor.addSource(.{ .fd = pair[0], .tag = .client_read, .interests = .{ .readable = true } });
        _ = try reactor.poll(0);
        const armed = reactor.sources.get(pair[0]).?.armed_gen;
        try std.testing.expect(armed != 0);

        // A readable completion with no F_MORE: the event is reported, and the
        // fd is marked with nothing armed.
        reactor.cqe_buf[0] = .{ .user_data = Reactor.pollUserData(pair[0], armed), .res = @intCast(linux.POLL.IN), .flags = 0 };
        const events = try reactor.iouringProcessCqes(0, 1);
        try std.testing.expectEqual(@as(usize, 1), events.len);
        try std.testing.expect(events[0].readable);
        try std.testing.expectEqual(@as(u32, 0), reactor.sources.get(pair[0]).?.armed_gen);
        try std.testing.expect(reactor.changes.dirty.contains(pair[0]));

        // The next poll arms a fresh poll (the real one, still armed, is
        // cancelled first), and what arrives after is reported.
        _ = try reactor.poll(0);
        try std.testing.expect(reactor.sources.get(pair[0]).?.armed_gen != 0);
        _ = std.c.write(pair[1], "X", 1);
        var saw = false;
        for (0..4) |_| {
            for (try reactor.poll(50)) |ev| {
                if (ev.fd == pair[0] and ev.readable) saw = true;
            }
            if (saw) break;
        }
        try std.testing.expect(saw);
    } else return error.SkipZigTest;
}

test "Reactor: a client fd whose arm the ring refuses is reported as an error, so the shard closes it" {
    if (is_linux) {
        var pair: [2]std.posix.fd_t = undefined;
        try std.testing.expectEqual(@as(c_int, 0), std.c.socketpair(std.c.AF.UNIX, std.c.SOCK.STREAM, 0, &pair));
        defer {
            _ = std.c.close(pair[0]);
            _ = std.c.close(pair[1]);
        }
        var reactor = try Reactor.init(std.testing.allocator);
        defer reactor.deinit();
        try reactor.addSource(.{ .fd = pair[0], .tag = .client_read, .interests = .{ .readable = true } });
        reactor.test_arm_error = error.SubmissionQueueFull;
        const events = try reactor.poll(0);
        try std.testing.expectEqual(@as(usize, 1), events.len);
        try std.testing.expect(events[0].err);
        try std.testing.expectEqual(pair[0], events[0].fd);
        try std.testing.expectEqual(@as(usize, 0), reactor.changes.dirty.count());
        try std.testing.expectEqual(@as(u64, 1), reactor.rearm_failures);
    } else return error.SkipZigTest;
}

test "Reactor: an infrastructure fd whose arm the ring refuses is armed at the next poll, which does not sleep" {
    if (is_linux) {
        const pipe = try @import("stdx").io.pipe();
        defer {
            _ = std.c.close(pipe[0]);
            _ = std.c.close(pipe[1]);
        }
        var reactor = try Reactor.init(std.testing.allocator);
        defer reactor.deinit();
        try reactor.addSource(.{ .fd = pipe[0], .tag = .inbox_ready, .interests = .{ .readable = true } });
        reactor.test_arm_error = error.SubmissionQueueFull;
        const before = @import("stdx").time.monotonicMs();
        try std.testing.expectEqual(@as(usize, 0), (try reactor.poll(5_000)).len);
        try std.testing.expect(@import("stdx").time.monotonicMs() -| before < 2_000);
        try std.testing.expect(reactor.changes.dirty.contains(pipe[0]));
        try std.testing.expectEqual(@as(u32, 1), reactor.dirty_after_flush);
        _ = std.c.write(pipe[1], "X", 1);
        var saw = false;
        for (try reactor.poll(100)) |ev| {
            if (ev.fd == pipe[0] and ev.readable) saw = true;
        }
        try std.testing.expect(saw);
        try std.testing.expectEqual(@as(u32, 0), reactor.dirty_after_flush);
    } else return error.SkipZigTest;
}

test "Reactor: a removed fd's pending change is dropped, so a reused fd gets one poll, not two" {
    if (is_linux) {
        var pair: [2]std.posix.fd_t = undefined;
        try std.testing.expectEqual(@as(c_int, 0), std.c.socketpair(std.c.AF.UNIX, std.c.SOCK.STREAM, 0, &pair));
        defer {
            _ = std.c.close(pair[0]);
            _ = std.c.close(pair[1]);
        }
        var reactor = try Reactor.init(std.testing.allocator);
        defer reactor.deinit();
        try reactor.addSource(.{ .fd = pair[0], .tag = .client_read, .interests = .{ .readable = true } });
        _ = try reactor.poll(0);
        try reactor.armWritable(pair[0]);
        try std.testing.expect(reactor.changes.dirty.contains(pair[0]));
        reactor.removeSource(pair[0]);
        try std.testing.expectEqual(@as(usize, 0), reactor.changes.dirty.count());
        try std.testing.expectEqual(@as(usize, 1), reactor.changes.orphans.items.len);
        try reactor.addSource(.{ .fd = pair[0], .tag = .client_read, .interests = .{ .readable = true } });
        _ = try reactor.poll(0);
        try std.testing.expectEqual(@as(usize, 0), reactor.changes.orphans.items.len);
        _ = std.c.write(pair[1], "X", 1);
        var reported: usize = 0;
        for (0..3) |_| {
            for (try reactor.poll(50)) |ev| {
                if (ev.fd == pair[0] and ev.readable) reported += 1;
            }
        }
        try std.testing.expectEqual(@as(usize, 1), reported);
    } else return error.SkipZigTest;
}

test "Reactor: a source closed in the tick it was added arms nothing" {
    if (is_linux) {
        var pair: [2]std.posix.fd_t = undefined;
        try std.testing.expectEqual(@as(c_int, 0), std.c.socketpair(std.c.AF.UNIX, std.c.SOCK.STREAM, 0, &pair));
        defer _ = std.c.close(pair[1]);
        try @import("stdx").net.sysFcntlSetNonblocking(pair[1]);
        var reactor = try Reactor.init(std.testing.allocator);
        defer reactor.deinit();
        try reactor.addSource(.{ .fd = pair[0], .tag = .client_read, .interests = .{ .readable = true } });
        reactor.removeSource(pair[0]);
        _ = std.c.close(pair[0]);
        try std.testing.expectEqual(@as(usize, 0), reactor.changes.orphans.items.len);
        try std.testing.expectEqual(@as(usize, 0), reactor.changes.dirty.count());
        _ = try reactor.poll(0);
        var b: [1]u8 = undefined;
        try std.testing.expectEqual(@as(isize, 0), std.c.read(pair[1], &b, 1));
    } else return error.SkipZigTest;
}

/// After `polls` polls, whether the peer of a closed socket sees its end: a
/// poll left on the ring would hold the closed socket open.
fn peerSeesEnd(reactor: *Reactor, peer: std.posix.fd_t, polls: usize) !bool {
    var b: [64]u8 = undefined;
    for (0..polls) |_| {
        _ = try reactor.poll(10);
        while (true) {
            const n = std.c.read(peer, &b, b.len);
            if (n == 0) return true;
            if (n < 0) break;
        }
    }
    return false;
}

test "Reactor: closing an fd whose poll is armed takes the poll off the ring: the peer sees the end" {
    if (is_linux) {
        var pair: [2]std.posix.fd_t = undefined;
        try std.testing.expectEqual(@as(c_int, 0), std.c.socketpair(std.c.AF.UNIX, std.c.SOCK.STREAM, 0, &pair));
        defer _ = std.c.close(pair[1]);
        try @import("stdx").net.sysFcntlSetNonblocking(pair[1]);
        var reactor = try Reactor.init(std.testing.allocator);
        defer reactor.deinit();
        try reactor.addSource(.{ .fd = pair[0], .tag = .client_read, .interests = .{ .readable = true } });
        _ = try reactor.poll(0);
        // No shutdown(): only the cancel lets the socket go.
        reactor.removeSource(pair[0]);
        _ = std.c.close(pair[0]);
        try std.testing.expect(try peerSeesEnd(&reactor, pair[1], 4));
        try std.testing.expectEqual(@as(usize, 0), reactor.changes.orphans.items.len);
        try std.testing.expectEqual(@as(u64, 0), reactor.internal_op_failures);
    } else return error.SkipZigTest;
}

test "Reactor: an fd closed while its poll is firing still has the poll taken off the ring" {
    // The peer sends, so the poll is waking, and the fd is closed in the same
    // tick, before the poll is reaped: the cancel lands on a poll a wake may
    // own. Repeated so some land in that window.
    if (is_linux) {
        var reactor = try Reactor.init(std.testing.allocator);
        defer reactor.deinit();
        for (0..64) |round| {
            var pair: [2]std.posix.fd_t = undefined;
            try std.testing.expectEqual(@as(c_int, 0), std.c.socketpair(std.c.AF.UNIX, std.c.SOCK.STREAM, 0, &pair));
            defer _ = std.c.close(pair[1]);
            try @import("stdx").net.sysFcntlSetNonblocking(pair[1]);
            try reactor.addSource(.{ .fd = pair[0], .tag = .client_read, .interests = .{ .readable = true } });
            _ = try reactor.poll(0);
            _ = std.c.write(pair[1], "X", 1);
            if (round % 2 == 1) try reactor.armWritable(pair[0]);
            reactor.removeSource(pair[0]);
            _ = std.c.close(pair[0]);
            try std.testing.expect(try peerSeesEnd(&reactor, pair[1], 4));
            try std.testing.expectEqual(@as(usize, 0), reactor.changes.orphans.items.len);
        }
        try std.testing.expectEqual(@as(u64, 0), reactor.internal_op_failures);
    } else return error.SkipZigTest;
}

test "Reactor: under a writer on another thread, what is armed matches what is wanted once quiet" {
    if (is_linux) {
        const n = 32;
        var fds: [n][2]std.posix.fd_t = undefined;
        try testPairs(&fds);
        defer closePairs(&fds);
        var reactor = try Reactor.init(std.testing.allocator);
        defer reactor.deinit();
        for (fds) |p| try reactor.addSource(.{ .fd = p[0], .tag = .client_read, .interests = .{ .readable = true } });
        const Writer = struct {
            fn run(pairs: *const [n][2]std.posix.fd_t, stop: *std.atomic.Value(bool)) void {
                var i: usize = 0;
                while (!stop.load(.acquire)) : (i +%= 1) {
                    _ = std.c.write(pairs[i % n][1], "x", 1);
                    if (i % 64 == 0) std.Thread.yield() catch {};
                }
            }
        };
        var stop = std.atomic.Value(bool).init(false);
        const t = try std.Thread.spawn(.{}, Writer.run, .{ &fds, &stop });
        var prng = std.Random.DefaultPrng.init(0x5eed);
        const rand = prng.random();
        var buf: [256]u8 = undefined;
        for (0..400) |_| {
            for (0..8) |_| {
                const p = fds[rand.uintLessThan(usize, n)];
                try reactor.modifyInterests(p[0], .{ .readable = rand.boolean(), .writable = rand.boolean() });
            }
            for (try reactor.poll(0)) |ev| {
                if (ev.readable) _ = std.c.read(ev.fd, &buf, buf.len);
            }
        }
        stop.store(true, .release);
        t.join();
        // Quiet: polls until one leaves nothing marked once its completions
        // are reaped too.
        for (0..16) |_| {
            _ = try reactor.poll(0);
            if (reactor.changes.dirty.count() == 0) break;
        }
        var it = reactor.sources.iterator();
        while (it.next()) |e| {
            const src = e.value_ptr.*;
            const want = pollMask(src.interests);
            if (want == 0) continue;
            try std.testing.expect(src.armed_gen != 0);
            try std.testing.expectEqual(want, src.armed_mask);
        }
        try std.testing.expectEqual(@as(usize, 0), reactor.changes.dirty.count());
        try std.testing.expectEqual(@as(u64, 0), reactor.internal_op_failures);
    } else return error.SkipZigTest;
}

test "Reactor: a writable arm and its undoing within a tick report only what is wanted after" {
    // Between a change and the flush the old poll still speaks: its events
    // are filtered by what the source wants now. OUT: armed, then dropped
    // before the poll that applies it, on a socket ready to write.
    if (is_linux) {
        var pair: [2]std.posix.fd_t = undefined;
        try std.testing.expectEqual(@as(c_int, 0), std.c.socketpair(std.c.AF.UNIX, std.c.SOCK.STREAM, 0, &pair));
        defer {
            _ = std.c.close(pair[0]);
            _ = std.c.close(pair[1]);
        }
        var reactor = try Reactor.init(std.testing.allocator);
        defer reactor.deinit();
        try reactor.addSource(.{ .fd = pair[0], .tag = .client_read, .interests = .{ .readable = true } });
        _ = try reactor.poll(0);
        try reactor.armWritable(pair[0]);
        _ = try reactor.poll(0); // armed {IN, OUT}; the socket is writable
        try reactor.disarmWritable(pair[0]);
        _ = std.c.write(pair[1], "X", 1);
        var readable = false;
        for (0..3) |_| {
            for (try reactor.poll(50)) |ev| {
                if (ev.fd != pair[0]) continue;
                try std.testing.expect(!ev.writable);
                if (ev.readable) readable = true;
            }
        }
        try std.testing.expect(readable);
        try std.testing.expectEqual(POLL_IN, reactor.sources.get(pair[0]).?.armed_mask);
        try std.testing.expectEqual(@as(u64, 0), reactor.internal_op_failures);
    } else return error.SkipZigTest;
}

test "Reactor: a source whose re-arm the kernel fails at once is given up, not hot-looped" {
    if (is_linux) {
        var pair: [2]std.posix.fd_t = undefined;
        try std.testing.expectEqual(@as(c_int, 0), std.c.socketpair(std.c.AF.UNIX, std.c.SOCK.STREAM, 0, &pair));
        defer {
            _ = std.c.close(pair[0]);
            _ = std.c.close(pair[1]);
        }
        var reactor = try Reactor.init(std.testing.allocator);
        defer reactor.deinit();
        try reactor.addSource(.{ .fd = pair[0], .tag = .client_read, .interests = .{ .readable = true } });

        // Each poll delivers a negative end (not -ECANCELED), as a re-arm the ring
        // accepted but the kernel failed immediately would. The first MAX_NEG_ENDS
        // re-arm silently; the next gives up with an error event instead of
        // spinning forever.
        var k: usize = 0;
        while (k <= Reactor.MAX_NEG_ENDS) : (k += 1) {
            _ = try reactor.poll(0); // re-arms what the last end left marked
            reactor.cqe_buf[0] = .{ .user_data = Reactor.pollUserData(pair[0], reactor.sources.get(pair[0]).?.armed_gen), .res = -5, .flags = 0 };
            const evs = try reactor.iouringProcessCqes(0, 1);
            if (k < Reactor.MAX_NEG_ENDS) {
                try std.testing.expectEqual(@as(usize, 0), evs.len);
            } else {
                try std.testing.expectEqual(@as(usize, 1), evs.len);
                try std.testing.expect(evs[0].err);
                try std.testing.expectEqual(pair[0], evs[0].fd);
                try std.testing.expect(!reactor.changes.dirty.contains(pair[0]));
            }
        }
    } else return error.SkipZigTest;
}

test "Reactor: re-registering an fd gives it a new generation, and a re-add keeps it" {
    var pair: [2]std.posix.fd_t = undefined;
    try std.testing.expectEqual(@as(c_int, 0), std.c.socketpair(std.c.AF.UNIX, std.c.SOCK.STREAM, 0, &pair));
    defer {
        _ = std.c.close(pair[0]);
        _ = std.c.close(pair[1]);
    }
    var reactor = try Reactor.init(std.testing.allocator);
    defer reactor.deinit();
    try reactor.addSource(.{ .fd = pair[0], .tag = .client_read, .interests = .{ .readable = true } });
    const g1 = reactor.sources.get(pair[0]).?.gen;
    try std.testing.expect(g1 != 0);

    // Interests to none and back keeps the same generation (only addSource bumps
    // it), so the re-added poll's completions still match the live source.
    try reactor.modifyInterests(pair[0], .{ .readable = false, .writable = false });
    try reactor.modifyInterests(pair[0], .{ .readable = true, .writable = false });
    try std.testing.expectEqual(g1, reactor.sources.get(pair[0]).?.gen);

    // Removing and re-adding the same fd (a reused number) bumps the generation.
    reactor.removeSource(pair[0]);
    try reactor.addSource(.{ .fd = pair[0], .tag = .client_read, .interests = .{ .readable = true } });
    try std.testing.expect(reactor.sources.get(pair[0]).?.gen != g1);
}

test "Reactor: a completion for a reused fd's earlier registration is dropped, not misrouted" {
    if (is_linux) {
        var pair: [2]std.posix.fd_t = undefined;
        try std.testing.expectEqual(@as(c_int, 0), std.c.socketpair(std.c.AF.UNIX, std.c.SOCK.STREAM, 0, &pair));
        defer {
            _ = std.c.close(pair[0]);
            _ = std.c.close(pair[1]);
        }
        var reactor = try Reactor.init(std.testing.allocator);
        defer reactor.deinit();
        try reactor.addSource(.{ .fd = pair[0], .tag = .client_read, .interests = .{ .readable = true } });
        _ = try reactor.poll(0);
        const gen1 = reactor.sources.get(pair[0]).?.armed_gen;
        reactor.removeSource(pair[0]);
        try reactor.addSource(.{ .fd = pair[0], .tag = .client_read, .interests = .{ .readable = true } });
        _ = try reactor.poll(0);
        const gen2 = reactor.sources.get(pair[0]).?.armed_gen;
        try std.testing.expect(gen1 != gen2);
        const stale_before = reactor.stale_events_dropped;

        // A lingering completion from the first registration (gen1) must be
        // dropped and counted, not delivered to the new connection.
        reactor.cqe_buf[0] = .{ .user_data = Reactor.pollUserData(pair[0], gen1), .res = @intCast(linux.POLL.IN), .flags = linux.IORING_CQE_F_MORE };
        try std.testing.expectEqual(@as(usize, 0), (try reactor.iouringProcessCqes(0, 1)).len);
        try std.testing.expectEqual(stale_before + 1, reactor.stale_events_dropped);

        // A completion for the current registration is delivered.
        reactor.cqe_buf[0] = .{ .user_data = Reactor.pollUserData(pair[0], gen2), .res = @intCast(linux.POLL.IN), .flags = linux.IORING_CQE_F_MORE };
        const evs = try reactor.iouringProcessCqes(0, 1);
        try std.testing.expectEqual(@as(usize, 1), evs.len);
        try std.testing.expect(evs[0].readable);
        try std.testing.expectEqual(stale_before + 1, reactor.stale_events_dropped);
    } else return error.SkipZigTest;
}

test "Reactor: removing an fd takes its poll off the ring, so a reused fd gets no stale event (real ring)" {
    // Exercises a real io_uring: poll_remove/poll_update must target the poll's
    // full user_data (fd + gen), or the multishot is never removed and a reused
    // fd gets duplicate/stale events. Hand-injected CQEs can't catch this.
    if (is_linux) {
        var pair: [2]std.posix.fd_t = undefined;
        try std.testing.expectEqual(@as(c_int, 0), std.c.socketpair(std.c.AF.UNIX, std.c.SOCK.STREAM, 0, &pair));
        defer {
            _ = std.c.close(pair[0]);
            _ = std.c.close(pair[1]);
        }
        var reactor = try Reactor.init(std.testing.allocator);
        defer reactor.deinit();

        // Arm, then remove, then re-register the same fd — each flushed to the
        // ring before the next, and all before the socket becomes readable, so
        // only the current registration's poll can fire.
        try reactor.addSource(.{ .fd = pair[0], .tag = .client_read, .interests = .{ .readable = true } });
        _ = try reactor.poll(0);
        reactor.removeSource(pair[0]);
        _ = try reactor.poll(0);
        try reactor.addSource(.{ .fd = pair[0], .tag = .client_read, .interests = .{ .readable = true } });
        _ = try reactor.poll(0);

        _ = std.c.write(pair[1], "X", 1);
        var saw = false;
        for (try reactor.poll(100)) |ev| {
            if (ev.fd == pair[0] and ev.readable) saw = true;
        }
        try std.testing.expect(saw);
        // The removed poll was really gone, so nothing fired with the old gen
        // (its -ECANCELED end is not counted).
        try std.testing.expectEqual(@as(u64, 0), reactor.stale_events_dropped);
    } else return error.SkipZigTest;
}

test "Reactor: kqueue drops a stale event whose generation no longer matches" {
    // kqueue only; io_uring has its own real-ring stale-drop test.
    if (is_bsd) {
        var pair: [2]std.posix.fd_t = undefined;
        try std.testing.expectEqual(@as(c_int, 0), std.c.socketpair(std.c.AF.UNIX, std.c.SOCK.STREAM, 0, &pair));
        defer {
            _ = std.c.close(pair[0]);
            _ = std.c.close(pair[1]);
        }
        var reactor = try Reactor.init(std.testing.allocator);
        defer reactor.deinit();
        try reactor.addSource(.{ .fd = pair[0], .tag = .client_read, .interests = .{ .readable = true } });

        // The kevent was armed with the original gen; a reuse would give the live
        // source a newer one. Bump it to stand in for that, then fire a readable:
        // the event carries the old gen and must be dropped, not delivered.
        reactor.sources.getPtr(pair[0]).?.gen +%= 1;
        _ = std.c.write(pair[1], "X", 1);
        var saw = false;
        for (try reactor.poll(100)) |ev| {
            if (ev.fd == pair[0] and ev.readable) saw = true;
        }
        try std.testing.expect(!saw);
        try std.testing.expectEqual(@as(u64, 1), reactor.stale_events_dropped);
    }
    // On Linux this falls through to a passing no-op (not a skip — the Linux
    // job asserts zero skips); the io_uring real-ring test covers that backend.
}

test "Reactor: armWritable arms POLLOUT on a live readable poll, which still serves IN (real ring)" {
    // A rejected internal op is skipped but for a counter, so a miscoded one
    // is silent: armWritable once never armed POLLOUT this way. A real ring
    // proves the replacement poll arms OUT and serves IN too.
    if (is_linux) {
        var pair: [2]std.posix.fd_t = undefined;
        try std.testing.expectEqual(@as(c_int, 0), std.c.socketpair(std.c.AF.UNIX, std.c.SOCK.STREAM, 0, &pair));
        defer {
            _ = std.c.close(pair[0]);
            _ = std.c.close(pair[1]);
        }
        var reactor = try Reactor.init(std.testing.allocator);
        defer reactor.deinit();
        try reactor.addSource(.{ .fd = pair[0], .tag = .client_read, .interests = .{ .readable = true } });
        _ = try reactor.poll(0);

        try reactor.armWritable(pair[0]);

        // Socket is writable (empty send buffer), so a writable event fires.
        var saw_writable = false;
        for (try reactor.poll(100)) |ev| {
            if (ev.fd == pair[0] and ev.writable) saw_writable = true;
        }
        try std.testing.expect(saw_writable);

        // The same poll still reports readable (the update kept POLLIN).
        _ = std.c.write(pair[1], "X", 1);
        var saw_readable = false;
        for (try reactor.poll(100)) |ev| {
            if (ev.fd == pair[0] and ev.readable) saw_readable = true;
        }
        try std.testing.expect(saw_readable);
    } else return error.SkipZigTest;
}

test "Reactor: a rejected poll cancel is counted, but ENOENT and success are not" {
    if (is_linux) {
        var reactor = try Reactor.init(std.testing.allocator);
        defer reactor.deinit();
        const iud: u64 = INTERNAL_FLAG | 0x5;

        // A rejected cancel must not vanish: -EALREADY, which a cancel of a
        // poll never gives, would be one.
        reactor.cqe_buf[0] = .{ .user_data = iud, .res = -@as(i32, @backingInt(linux.E.ALREADY)), .flags = 0 };
        _ = try reactor.iouringProcessCqes(0, 1);
        try std.testing.expectEqual(@as(u64, 1), reactor.internal_op_failures);

        // -ENOENT: the poll had already ended (a race, not a failure).
        reactor.cqe_buf[0] = .{ .user_data = iud, .res = -@as(i32, @backingInt(linux.E.NOENT)), .flags = 0 };
        _ = try reactor.iouringProcessCqes(0, 1);
        try std.testing.expectEqual(@as(u64, 1), reactor.internal_op_failures);

        // Success (not posted by this reactor's cancels, but harmless).
        reactor.cqe_buf[0] = .{ .user_data = iud, .res = 0, .flags = 0 };
        _ = try reactor.iouringProcessCqes(0, 1);
        try std.testing.expectEqual(@as(u64, 1), reactor.internal_op_failures);
    } else return error.SkipZigTest;
}

/// `n` socketpairs, each end non-blocking; `fds[i][0]` is the end a
/// reactor polls, `fds[i][1]` the end a test writes.
fn testPairs(fds: [][2]std.posix.fd_t) !void {
    for (fds) |*p| {
        try std.testing.expectEqual(@as(c_int, 0), std.c.socketpair(std.c.AF.UNIX, std.c.SOCK.STREAM, 0, p));
        try @import("stdx").net.sysFcntlSetNonblocking(p[0]);
        try @import("stdx").net.sysFcntlSetNonblocking(p[1]);
    }
}

fn closePairs(fds: []const [2]std.posix.fd_t) void {
    for (fds) |p| {
        _ = std.c.close(p[0]);
        _ = std.c.close(p[1]);
    }
}

/// A ring for `PollChanges.flush` that records what it is asked.
const FakeRing = struct {
    ops: std.ArrayListUnmanaged(Op) = .empty,
    refuse_adds: u32 = 0,

    const Op = union(enum) {
        cancel: u64,
        add: struct { user_data: u64, fd: i32, mask: u32 },
    };

    fn deinit(self: *FakeRing) void {
        self.ops.deinit(std.testing.allocator);
    }
    pub fn cancel(self: *FakeRing, user_data: u64) !void {
        try self.ops.append(std.testing.allocator, .{ .cancel = user_data });
    }
    pub fn add(self: *FakeRing, user_data: u64, fd: i32, mask: u32) !void {
        if (self.refuse_adds > 0) {
            self.refuse_adds -= 1;
            return error.SubmissionQueueFull;
        }
        try self.ops.append(std.testing.allocator, .{ .add = .{ .user_data = user_data, .fd = fd, .mask = mask } });
    }
};

const TestPolls = struct {
    sources: std.AutoHashMap(i32, EventSource),
    changes: PollChanges = .{},
    ring: FakeRing = .{},

    fn init() TestPolls {
        return .{ .sources = std.AutoHashMap(i32, EventSource).init(std.testing.allocator) };
    }
    fn deinit(self: *TestPolls) void {
        self.sources.deinit();
        self.changes.deinit(std.testing.allocator);
        self.ring.deinit();
    }
    fn want(self: *TestPolls, fd: i32, interests: Interests) !void {
        const gop = try self.sources.getOrPut(fd);
        if (!gop.found_existing) gop.value_ptr.* = .{ .fd = fd, .tag = .client_read, .interests = .{} };
        gop.value_ptr.interests = interests;
        try self.changes.mark(std.testing.allocator, fd);
    }
    /// Flush; the ops it queued.
    fn flush(self: *TestPolls) ![]const FakeRing.Op {
        const from = self.ring.ops.items.len;
        try self.changes.flush(&self.sources, &self.ring);
        return self.ring.ops.items[from..];
    }
    fn armed(self: *TestPolls, fd: i32) u32 {
        return self.sources.get(fd).?.armed_gen;
    }
};

test "Poll changes: several changes to one fd before a flush apply as one, from what it wants last, the cancel first" {
    var t = TestPolls.init();
    defer t.deinit();
    try t.want(5, .{ .readable = true });
    const first = try t.flush();
    try std.testing.expectEqual(@as(usize, 1), first.len);
    const g1 = t.armed(5);
    try std.testing.expect(g1 != 0);
    try std.testing.expectEqual(Reactor.pollUserData(5, g1), first[0].add.user_data);
    try std.testing.expectEqual(POLL_IN, first[0].add.mask);

    try t.want(5, .{});
    try t.want(5, .{ .readable = true, .writable = true });
    try t.want(5, .{ .writable = true });
    const ops = try t.flush();
    try std.testing.expectEqual(@as(usize, 2), ops.len);
    try std.testing.expectEqual(Reactor.pollUserData(5, g1), ops[0].cancel);
    try std.testing.expectEqual(POLL_OUT, ops[1].add.mask);
    const g2 = t.armed(5);
    try std.testing.expect(g2 != g1 and g2 != 0);
    try std.testing.expectEqual(Reactor.pollUserData(5, g2), ops[1].add.user_data);
    try std.testing.expectEqual(POLL_OUT, t.sources.get(5).?.armed_mask);
    try std.testing.expectEqual(@as(usize, 0), t.changes.dirty.count());
}

test "Poll changes: a change and its undoing before a flush still replace the poll; a move to nothing only cancels" {
    var t = TestPolls.init();
    defer t.deinit();
    try t.want(5, .{ .readable = true });
    _ = try t.flush();
    const g1 = t.armed(5);
    try t.want(5, .{});
    try t.want(5, .{ .readable = true });
    const fresh = try t.flush();
    try std.testing.expectEqual(@as(usize, 2), fresh.len);
    try std.testing.expectEqual(Reactor.pollUserData(5, g1), fresh[0].cancel);
    try std.testing.expectEqual(POLL_IN, fresh[1].add.mask);
    const g2 = t.armed(5);
    try std.testing.expect(g2 != g1);

    try t.want(5, .{});
    const ops = try t.flush();
    try std.testing.expectEqual(@as(usize, 1), ops.len);
    try std.testing.expectEqual(Reactor.pollUserData(5, g2), ops[0].cancel);
    try std.testing.expectEqual(@as(u32, 0), t.armed(5));
    // Nothing armed, nothing wanted: nothing to do.
    try t.want(5, .{});
    try std.testing.expectEqual(@as(usize, 0), (try t.flush()).len);
}

test "Poll changes: a removed source's poll is cancelled by its full user_data, before any add, and only once" {
    var t = TestPolls.init();
    defer t.deinit();
    try t.want(5, .{ .readable = true });
    _ = try t.flush();
    const g1 = t.armed(5);
    // Removed with a change still pending: the change goes with it.
    try t.want(5, .{ .writable = true });
    try t.changes.orphan(std.testing.allocator, 5, t.sources.get(5).?);
    _ = t.sources.remove(5);
    try std.testing.expectEqual(@as(usize, 0), t.changes.dirty.count());
    // The number is reused at once, and another fd changes too.
    try t.want(6, .{ .readable = true });
    try t.want(5, .{ .readable = true });
    const ops = try t.flush();
    try std.testing.expectEqual(@as(usize, 3), ops.len);
    try std.testing.expectEqual(Reactor.pollUserData(5, g1), ops[0].cancel);
    for (ops[1..]) |op| try std.testing.expect(op == .add);
    try std.testing.expect(t.armed(5) != g1);
    try std.testing.expectEqual(@as(usize, 0), t.changes.orphans.items.len);
    try std.testing.expectEqual(@as(usize, 0), (try t.flush()).len);
}

test "Poll changes: an add the ring refuses leaves the fd marked with nothing armed, and the next flush adds it" {
    var t = TestPolls.init();
    defer t.deinit();
    try t.want(5, .{ .readable = true });
    _ = try t.flush();
    const g1 = t.armed(5);
    try t.want(5, .{ .writable = true });
    t.ring.refuse_adds = 1;
    const ops = try t.flush();
    try std.testing.expectEqual(@as(usize, 1), ops.len);
    try std.testing.expectEqual(Reactor.pollUserData(5, g1), ops[0].cancel);
    try std.testing.expectEqual(@as(u32, 0), t.armed(5));
    try std.testing.expect(t.changes.dirty.contains(5));
    const again = try t.flush();
    try std.testing.expectEqual(@as(usize, 1), again.len);
    try std.testing.expectEqual(POLL_OUT, again[0].add.mask);
    try std.testing.expectEqual(@as(usize, 0), t.changes.dirty.count());
}

test "Poll changes: generations wrap past the top to 1, never 0, and skip the poll being replaced" {
    var c: PollChanges = .{};
    defer c.deinit(std.testing.allocator);
    c.next_gen = PollChanges.GEN_MAX;
    try std.testing.expectEqual(PollChanges.GEN_MAX, c.nextGenFor(5, 0));
    try std.testing.expectEqual(@as(u32, 1), c.nextGenFor(5, 0));
    // The counter has come round to the gen of the poll being replaced.
    c.next_gen = 7;
    try std.testing.expectEqual(@as(u32, 8), c.nextGenFor(5, 7));
    // Through a real flush: a wrap onto the armed poll's own gen.
    var t = TestPolls.init();
    defer t.deinit();
    try t.want(5, .{ .readable = true });
    _ = try t.flush();
    const g1 = t.armed(5);
    t.changes.next_gen = g1;
    try t.want(5, .{ .writable = true });
    _ = try t.flush();
    try std.testing.expect(t.armed(5) != g1 and t.armed(5) != 0);
}

test "Poll changes: while a removed source's poll waits to be cancelled, its fd and generation go to no new poll" {
    var c: PollChanges = .{};
    defer c.deinit(std.testing.allocator);
    try c.orphan(std.testing.allocator, 5, .{ .fd = 5, .tag = .client_read, .interests = .{ .readable = true }, .armed_gen = 9 });
    c.next_gen = 9;
    try std.testing.expectEqual(@as(u32, 10), c.nextGenFor(5, 0));
    c.next_gen = 9;
    try std.testing.expectEqual(@as(u32, 9), c.nextGenFor(6, 0)); // another fd: free

    // Through a flush: the counter wrapped onto the orphan's gen as the
    // number was reused; the new source is armed under another.
    var t = TestPolls.init();
    defer t.deinit();
    try t.want(5, .{ .readable = true });
    _ = try t.flush();
    const g = t.armed(5);
    try t.changes.orphan(std.testing.allocator, 5, t.sources.get(5).?);
    _ = t.sources.remove(5);
    try t.want(5, .{ .readable = true });
    t.changes.next_gen = g;
    const ops = try t.flush();
    try std.testing.expectEqual(Reactor.pollUserData(5, g), ops[0].cancel);
    try std.testing.expect(t.armed(5) != g);
    try std.testing.expect(ops[1].add.user_data != Reactor.pollUserData(5, g));
}

test "Reactor: a kernel release below 6 is recognised" {
    try std.testing.expect(Reactor.kernelBefore6("5.19.0-50-generic"));
    try std.testing.expect(Reactor.kernelBefore6("4.4.0"));
    try std.testing.expect(!Reactor.kernelBefore6("6.0.0"));
    try std.testing.expect(!Reactor.kernelBefore6("7.0.0-1020-azure"));
    try std.testing.expect(!Reactor.kernelBefore6("7.0.14-linuxkit"));
    try std.testing.expect(!Reactor.kernelBefore6("garbage"));
}

/// `failing` client fds whose arm the ring refuses (one error event each, at
/// the front of the result), then a full batch of readable fds:
/// every error and every readable fd is reported within a few polls.
fn expectErrorsAheadOfFullBatchKept(failing: usize) !void {
    const fds = try std.testing.allocator.alloc([2]std.posix.fd_t, MAX_EVENTS + failing);
    defer std.testing.allocator.free(fds);
    try testPairs(fds);
    defer closePairs(fds);
    var reactor = try Reactor.init(std.testing.allocator);
    defer reactor.deinit();
    for (fds) |p| try reactor.addSource(.{ .fd = p[0], .tag = .client_read, .interests = .{ .readable = true } });
    _ = try reactor.poll(0);
    for (fds[0..MAX_EVENTS]) |p| try std.testing.expectEqual(@as(isize, 1), std.c.write(p[1], "x", 1));
    // A change for each failing fd, applied first (they're the only ones
    // marked): its add is refused.
    for (fds[MAX_EVENTS..]) |p| try reactor.armWritable(p[0]);
    reactor.test_arm_failures = @intCast(failing);
    var seen = std.AutoHashMap(i32, void).init(std.testing.allocator);
    defer seen.deinit();
    var errs: usize = 0;
    for (0..4) |_| {
        for (try reactor.poll(0)) |ev| {
            if (ev.err) errs += 1;
            if (ev.readable) try seen.put(ev.fd, {});
        }
    }
    try std.testing.expectEqual(failing, errs);
    try std.testing.expectEqual(@as(usize, MAX_EVENTS), seen.count());
}

test "Reactor: a poll with error events ahead of a full batch of completions loses none of them" {
    // A multishot poll reports data once, as it arrives: an event dropped
    // for want of room is never reported again. Error events from deferred
    // arms take the front of the result first: one, all but one slot,
    // and every slot (no room for completions at all).
    if (is_linux) {
        try expectErrorsAheadOfFullBatchKept(1);
        try expectErrorsAheadOfFullBatchKept(MAX_EVENTS - 1);
        try expectErrorsAheadOfFullBatchKept(MAX_EVENTS);
    } else return error.SkipZigTest;
}

test "Reactor: client fds whose arm is refused when the error room is full stay marked" {
    if (is_linux) {
        var fds: [MAX_EVENTS + 2][2]std.posix.fd_t = undefined;
        try testPairs(&fds);
        defer closePairs(&fds);
        var reactor = try Reactor.init(std.testing.allocator);
        defer reactor.deinit();
        for (fds) |p| try reactor.addSource(.{ .fd = p[0], .tag = .client_read, .interests = .{ .readable = true } });
        _ = try reactor.poll(0);
        for (fds) |p| try reactor.armWritable(p[0]);
        // Every add refused: room for MAX_EVENTS error events; the rest must
        // wait for the next poll, not be dropped un-polled.
        reactor.test_arm_failures = fds.len;
        try std.testing.expectEqual(@as(usize, MAX_EVENTS), reactor.flushChanges());
        try std.testing.expectEqual(@as(usize, fds.len - MAX_EVENTS), reactor.changes.dirty.count());
    } else return error.SkipZigTest;
}

test "Reactor: after the completion queue overflows, every fd still reports new data" {
    // More readable fds than the completion queue holds, all reported
    // before one poll: whatever the kernel does with a multishot poll it
    // can't post to (keep it, or end it), each fd must report again.
    if (is_linux) {
        const n = 3 * MAX_EVENTS;
        var fds: [n][2]std.posix.fd_t = undefined;
        try testPairs(&fds);
        defer closePairs(&fds);
        var reactor = try Reactor.init(std.testing.allocator);
        defer reactor.deinit();
        for (fds) |p| try reactor.addSource(.{ .fd = p[0], .tag = .client_read, .interests = .{ .readable = true } });
        _ = try reactor.poll(0);
        var buf: [8]u8 = undefined;
        for (0..2) |round| {
            for (fds) |p| try std.testing.expectEqual(@as(isize, 1), std.c.write(p[1], "x", 1));
            var seen = std.AutoHashMap(i32, void).init(std.testing.allocator);
            defer seen.deinit();
            var polls: usize = 0;
            while (seen.count() < n and polls < 64) : (polls += 1) {
                for (try reactor.poll(0)) |ev| if (ev.readable) try seen.put(ev.fd, {});
            }
            if (seen.count() < n) std.debug.print("round {d}: {d} of {d} fds reported; ECANCELED ends dropped so far: {d}\n", .{ round, seen.count(), n, reactor.cancel_ends });
            try std.testing.expectEqual(@as(usize, n), seen.count());
            for (fds) |p| _ = std.c.read(p[0], &buf, buf.len);
        }
    } else return error.SkipZigTest;
}
