//! Who may read `/metrics` and `/status`.
//!
//! On loopback, whoever is on this machine: but the request must name this
//! machine as its host, and carry no header a proxy adds. A page in a
//! browser here could otherwise read it under a name of its own that
//! resolves to 127.0.0.1, and a proxy would show it to its own callers. One
//! that adds no such header and sends a local Host can't be told apart.
//!
//! Off loopback, where the node asks its clients for keys, whoever sends one
//! that may read every namespace, as the page names them all. It is judged
//! as a shard judges it: by the same table, removal fence and denied keys.
//! The table is this thread's own copy, taken before each verdict, and no
//! revoke waits for it: the fence, read each time, refuses until a newer copy
//! is here. So a slow scrape delays nobody's revoke.

const std = @import("std");
const http = @import("../util/http/mod.zig");
const hub_mod = @import("../access/hub.zig");
const key_text = @import("../access/key_text.zig");
const Hub = hub_mod.Hub;

pub const Answer = enum {
    ok,
    /// On loopback, a request that doesn't name this machine, or carries a
    /// header a proxy adds.
    not_local,
    /// The keys can't be judged yet: the node is starting, or a removal
    /// isn't in any copy. The next scrape may pass.
    not_ready,
    /// No key, or one that isn't accepted: never which, nor why.
    bad_key,
    /// A good key that may not read every namespace.
    no_grant,
};

pub const Gate = struct {
    on_loopback: bool = true,
    /// Whether the node asks its clients for keys. No default: one left
    /// unset would serve everyone.
    asks_keys: bool,
    hub: std.atomic.Value(?*Hub) = .init(null),
    /// The listener thread's alone.
    local: hub_mod.Local = .{},

    /// The keys can be judged from here on. Only once the boot is through
    /// with the hub: the first copy is offered before the fence is raised for
    /// removals still to be applied from the log, and a revoked key would
    /// pass in between.
    pub fn open(g: *Gate, hub: *Hub) void {
        std.debug.assert(hub.listenerSlot() != null);
        g.hub.store(hub, .release);
    }

    /// The listener's thread, when it is done: its copy goes back before the
    /// hub does.
    pub fn letGo(g: *Gate) void {
        if (g.hub.load(.acquire)) |hub| g.local.deinit(hub);
    }

    pub fn judge(g: *Gate, headers: []const u8) Answer {
        if (g.on_loopback) return if (isLocal(headers)) .ok else .not_local;
        if (!g.asks_keys) return .ok;
        const hub = g.hub.load(.acquire) orelse return .not_ready;
        const known = bearer(headers) orelse return .bad_key;
        g.takeCopy(hub);
        var v = g.local.checkAll(hub, known.id, &known.sha256);
        // The copy that shows the removal may have come since.
        if (v == .fenced) {
            g.takeCopy(hub);
            v = g.local.checkAll(hub, known.id, &known.sha256);
        }
        return switch (v) {
            .ok => .ok,
            .not_ready, .fenced => .not_ready,
            .not_visible => if (g.local.maybeFirstAdmin(known.id)) .not_ready else .bad_key,
            .unknown_key, .revoked, .disabled, .denied => .bad_key,
            .no_namespace, .forbidden => .no_grant,
        };
    }

    fn takeCopy(g: *Gate, hub: *Hub) void {
        g.local.adopt(hub, hub.take(hub.listenerSlot().?) orelse return);
    }
};

const Headers = struct {
    lines: std.mem.SplitIterator(u8, .sequence),

    fn of(raw: []const u8) Headers {
        return .{ .lines = std.mem.splitSequence(u8, raw, "\r\n") };
    }

    fn next(h: *Headers) ?http.Header {
        while (h.lines.next()) |line| {
            const colon = std.mem.indexOfScalar(u8, line, ':') orelse continue;
            return .{ .name = std.mem.trim(u8, line[0..colon], " \t"), .value = std.mem.trim(u8, line[colon + 1 ..], " \t") };
        }
        return null;
    }
};

/// The value of the one header `name`: null for none, and for two, as what
/// is in front of the server may have gone by the other.
fn only(raw: []const u8, name: []const u8) ?[]const u8 {
    var found: ?[]const u8 = null;
    var it = Headers.of(raw);
    while (it.next()) |h| if (std.ascii.eqlIgnoreCase(h.name, name)) {
        if (found != null) return null;
        found = h.value;
    };
    return found;
}

fn isLocal(raw: []const u8) bool {
    var it = Headers.of(raw);
    while (it.next()) |h| {
        if (std.ascii.eqlIgnoreCase(h.name, "forwarded") or std.ascii.eqlIgnoreCase(h.name, "via")) return false;
        if (std.ascii.startsWithIgnoreCase(h.name, "x-forwarded-")) return false;
    }
    const host = only(raw, "host") orelse return false;
    for ([_][]const u8{ "localhost", "127.0.0.1", "[::1]" }) |name| {
        if (!std.ascii.startsWithIgnoreCase(host, name)) continue;
        const rest = host[name.len..];
        if (rest.len == 0) return true;
        if (rest[0] != ':') continue;
        for (rest[1..]) |c| if (!std.ascii.isDigit(c)) return false;
        return true;
    }
    return false;
}

/// The key in the one `Authorization: Bearer` header, or null.
fn bearer(raw: []const u8) ?key_text.Known {
    const v = only(raw, "authorization") orelse return null;
    const scheme = "bearer ";
    if (!std.ascii.startsWithIgnoreCase(v, scheme)) return null;
    return key_text.parse(std.mem.trimStart(u8, v[scheme.len..], " "));
}

// ─── Tests ───────────────────────────────────────────────────────────────────

const testing = std.testing;
const ae = @import("../protocol/access_entries.zig");
const Fixture = @import("../access/machine.zig").Fixture;

test "gate: on loopback only a request that names this machine, once, and came through no proxy is let in, keys asked for or not" {
    for ([_]bool{ false, true }) |asks| {
        var g: Gate = .{ .asks_keys = asks };
        for ([_][]const u8{
            "Host: localhost",
            "host:LOCALHOST:9001",
            "Host: 127.0.0.1",
            "Accept: */*\r\nHost: 127.0.0.1:9001\r\nUser-Agent: x",
            "Host: [::1]",
            "Host: [::1]:9001",
        }) |ok| {
            errdefer std.debug.print("{s}\n", .{ok});
            try testing.expectEqual(Answer.ok, g.judge(ok));
        }
        for ([_][]const u8{
            "",
            "Accept: */*",
            "Host:",
            "Host: flo.example",
            "Host: localhost.example",
            "Host: localhost.",
            "Host: 127.0.0.1.example:9001",
            "Host: 127.0.0.1:9001.example",
            "Host: 127.0.0.11",
            "Host: ::1",
            "Host: localhost\r\nHost: localhost",
            "Host: localhost\r\nhost: flo.example",
            "Host: localhost\r\nForwarded: for=10.0.0.1",
            "Host: localhost\r\nX-Forwarded-For: 10.0.0.1",
            "x-forwarded-proto: https\r\nHost: localhost",
            "Host: localhost\r\nVIA: 1.1 proxy",
        }) |no| {
            errdefer std.debug.print("{s}\n", .{no});
            try testing.expectEqual(Answer.not_local, g.judge(no));
        }
    }
}

/// A key as its holder sends it, its secret made of `n`.
const TestKey = struct {
    text: [key_text.LEN]u8 = undefined,
    known: key_text.Known = undefined,
    line: [128]u8 = undefined,

    fn of(id: u64, n: u8) TestKey {
        var k: TestKey = .{};
        const secret: [32]u8 = @splat(n);
        key_text.format(&k.text, id, &secret);
        k.known = key_text.parse(&k.text).?;
        return k;
    }

    fn header(k: *TestKey) []const u8 {
        return std.fmt.bufPrint(&k.line, "Authorization: Bearer {s}", .{&k.text}) catch unreachable;
    }

    fn create(k: *const TestKey, f: *Fixture, index: u64, principal: u64) !void {
        try testing.expect(try f.run(ae.KeyCreate, .access_key_create, index, .{ .key_id = k.known.id, .principal_id = principal, .sha256 = &k.known.sha256 }) == null);
    }
};

/// One shard's hub with the listener's slot, its builder, and a gate that
/// asks for keys.
const Rig = struct {
    f: Fixture,
    hub: *Hub,
    l0: hub_mod.Local = .{},
    b: hub_mod.Builder = .{ .dirty = true },
    g: Gate = .{ .on_loopback = false, .asks_keys = true },

    fn init() !Rig {
        return .{ .f = .init(0), .hub = try Hub.createWith(testing.allocator, 1, .require, true) };
    }

    /// The hub's own check, on destroy, that every copy came back.
    fn deinit(r: *Rig) void {
        r.g.letGo();
        r.l0.deinit(r.hub);
        r.hub.destroy();
        r.f.deinit();
    }

    fn build(r: *Rig, index: u64) !void {
        try r.b.buildAll(r.hub, &r.l0, r.f.read(), index, index, 0);
    }
};

test "gate: off loopback a key is asked for only where the node asks its clients for one, and then one that may read every namespace" {
    var open: Gate = .{ .on_loopback = false, .asks_keys = false };
    try testing.expectEqual(Answer.ok, open.judge("Host: flo.example"));

    var r = try Rig.init();
    defer r.deinit();
    var reader = TestKey.of(10, 1);
    var team = TestKey.of(11, 2);
    var off = TestKey.of(12, 3);
    var gone = TestKey.of(13, 4);
    var denied = TestKey.of(14, 5);
    var unknown = TestKey.of(9, 6);
    var ahead = TestKey.of(500, 6);
    var wrong = TestKey.of(10, 7);
    _ = try r.f.principalCreate(1, 1, "scraper", &.{.{ .role = .reader, .pattern = "*" }});
    _ = try r.f.principalCreate(2, 2, "team", &.{ .{ .role = .admin, .pattern = "team-*" }, .{ .role = .reader, .pattern = "default" } });
    _ = try r.f.principalCreate(3, 3, "off", &.{.{ .role = .admin, .pattern = "*" }});
    try reader.create(&r.f, 4, 1);
    try team.create(&r.f, 5, 2);
    try off.create(&r.f, 6, 3);
    try gone.create(&r.f, 7, 1);
    try denied.create(&r.f, 8, 1);
    try testing.expect(try r.f.run(ae.Enable, .access_principal_enable, 9, .{ .principal_id = 3, .enabled = false }) == null);
    try testing.expect(try r.f.run(ae.KeyRevoke, .access_key_revoke, 10, .{ .key_id = 13, .principal_id = 1 }) == null);
    _ = try r.hub.denied.deny(denied.known);

    // Before the hub is handed over, and before it holds a copy.
    try testing.expectEqual(Answer.not_ready, r.g.judge(reader.header()));
    r.g.open(r.hub);
    try testing.expectEqual(Answer.not_ready, r.g.judge(reader.header()));
    try r.build(10);

    try testing.expectEqual(Answer.ok, r.g.judge(reader.header()));
    try testing.expectEqual(Answer.no_grant, r.g.judge(team.header()));
    for ([_]*TestKey{ &off, &gone, &denied, &unknown, &ahead, &wrong }) |k|
        try testing.expectEqual(Answer.bad_key, r.g.judge(k.header()));

    // Exactly one header, of one shape. The Host says nothing here.
    var buf: [512]u8 = undefined;
    for ([_][]const u8{
        "",
        "Host: localhost",
        "Authorization:",
        "Authorization: Bearer",
        try std.fmt.bufPrint(buf[0..128], "Authorization: {s}", .{&reader.text}),
        try std.fmt.bufPrint(buf[128..256], "Authorization: Basic {s}", .{&reader.text}),
        try std.fmt.bufPrint(buf[256..512], "Authorization: Bearer {s}\r\nauthorization: Bearer {s}", .{ &reader.text, &reader.text }),
    }) |no| {
        errdefer std.debug.print("{s}\n", .{no});
        try testing.expectEqual(Answer.bad_key, r.g.judge(no));
    }
    try testing.expectEqual(Answer.bad_key, r.g.judge(reader.header()[0 .. reader.header().len - 1]));
}

test "gate: a revoke doesn't wait for the listener, which refuses every key from then until a copy shows it, and reads on with an older copy while only additions wait" {
    var r = try Rig.init();
    defer r.deinit();
    var one = TestKey.of(10, 1);
    var two = TestKey.of(11, 2);
    _ = try r.f.principalCreate(1, 1, "scraper", &.{.{ .role = .reader, .pattern = "*" }});
    try one.create(&r.f, 2, 1);
    try two.create(&r.f, 3, 1);
    try r.build(3);
    r.g.open(r.hub);
    try testing.expectEqual(Answer.ok, r.g.judge(one.header()));

    // An addition no build has shown yet.
    r.b.dirty = true;
    try testing.expectEqual(Answer.ok, r.g.judge(one.header()));

    // A removal, and no build: none may have been possible.
    try testing.expect(try r.f.run(ae.KeyRevoke, .access_key_revoke, 4, .{ .key_id = 10, .principal_id = 1 }) == null);
    hub_mod.markRemoval(&r.b, r.hub, 4);
    try testing.expectEqual(Answer.not_ready, r.g.judge(one.header()));
    try testing.expectEqual(Answer.not_ready, r.g.judge(two.header()));

    // Built: in force on every shard, though the listener took nothing.
    try r.build(4);
    try testing.expect(r.hub.allInstalled(r.b.seq));
    try testing.expectEqual(@as(?usize, null), r.hub.lagging(r.b.seq));
    try testing.expectEqual(Answer.bad_key, r.g.judge(one.header()));
    try testing.expectEqual(Answer.ok, r.g.judge(two.header()));
}

test "gate: until the node has made its first admin, a key made off the server may be that one" {
    var r = try Rig.init();
    defer r.deinit();
    const machine = @import("../access/machine.zig");
    var admin = TestKey.of(machine.OFF_SERVER_FIRST + 5, 1);
    var counter = TestKey.of(5, 1);
    r.b.makes_admin = true;
    try r.build(1);
    r.g.open(r.hub);
    try testing.expectEqual(Answer.not_ready, r.g.judge(admin.header()));
    try testing.expectEqual(Answer.bad_key, r.g.judge(counter.header()));
    try testing.expect(try r.f.authInit(2, 1, admin.known.id, &admin.known.sha256) == null);
    r.b.dirty = true;
    try r.build(2);
    try testing.expectEqual(Answer.ok, r.g.judge(admin.header()));
}
