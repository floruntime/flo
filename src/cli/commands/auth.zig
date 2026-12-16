//! Who may use the node: principals, their grants, and keys. Every command
//! here goes to the node's admin socket and nowhere else.
//!
//! A key's secret is made here and never sent: the server is given its
//! SHA-256. So `auth key create` prints the key once and can't show it
//! again, and sending the same secret after a lost answer gets the same key
//! rather than a second one.

const std = @import("std");
const Allocator = std.mem.Allocator;
const stdx = @import("stdx");
const commander = @import("../commander/mod.zig");
const outcome = @import("../outcome.zig");
const output = @import("../output.zig");
const admin = @import("../admin.zig");
const gen = @import("../gen.zig");
const client_mod = @import("../client/mod.zig");
const Client = client_mod.Client;
const ops = @import("../../protocol/ops.zig");
const schema = @import("../../protocol/schema.zig");
const access_ops = @import("../../protocol/access_ops.zig");
const key_text = @import("../../access/key_text.zig");

const List = access_ops.op("auth.list");
const KeyCreate = access_ops.op("auth.key.create");
const PrincipalCreate = access_ops.op("auth.principal.create");

fn wrapHandler(comptime handler: fn (*commander.Context) commander.Error!void) commander.RunFn {
    return struct {
        fn run(ctx_ptr: *anyopaque) commander.Error!void {
            return handler(@ptrCast(@alignCast(ctx_ptr)));
        }
    }.run;
}

pub fn createAuthCommand(allocator: Allocator) !*commander.Command {
    const principal = commander.newBuilder(allocator).name("principal").about("Principals: who a key authenticates as")
        .subcommand(admin.flags(commander.newBuilder(allocator)
        .name("create")
        .about(PrincipalCreate.doc)
        .examples(PrincipalCreate.cli.examples)
        .arg("principal", "The principal's name")
        .variadicArg("grants", "Its roles from the start, each role:pattern: reader, writer or admin on a namespace's name, prefix-* or *"))
        .action(wrapHandler(runPrincipalCreate)));
    const key = commander.newBuilder(allocator).name("key").about("Keys: what a client presents")
        .subcommand(admin.flags(commander.newBuilder(allocator)
            .name("create")
            .about("Give a principal a key and print it, this once: the server keeps only a hash of its secret")
            .examples(KeyCreate.cli.examples)
            .arg("principal", "The principal's name"))
            .action(wrapHandler(runKeyCreate)))
        .subcommand(commander.newBuilder(allocator)
        .name("generate")
        .about("Print a new key without a server, for FLO_ADMIN_KEY or the file FLO_ADMIN_KEY_FILE names: a node that has no admin yet makes it its first one's")
        .examples(&.{"FLO_ADMIN_KEY=$(flo auth key generate) flo server start"})
        .action(wrapHandler(runKeyGenerate)));
    const auth = commander.newBuilder(allocator)
        .name("auth")
        .about("Principals, keys and grants: who may use the node")
        .group("Admin Commands")
        .longAbout("Manage who may use this Flo: principals, the keys that authenticate as\n" ++
        "them, and the namespaces each may read, write or administer." ++ admin.WHERE_HELP);
    inline for (access_ops.table) |op| if (op.cli.expose == .command) {
        const at = if (comptime ops.groupOf(op.name)) |g| (if (comptime std.mem.eql(u8, g, "auth.principal")) principal else if (comptime std.mem.eql(u8, g, "auth.key")) key else @compileError("no command holds " ++ g)) else auth;
        _ = at.subcommand(gen.command(allocator, op));
    };
    return auth
        .subcommand(principal)
        .subcommand(key)
        .subcommand(admin.flags(commander.newBuilder(allocator)
            .name("list")
            .about(List.doc)
            .examples(List.cli.examples))
            .action(wrapHandler(runList)))
        .build();
}

fn lagging(ctx: *commander.Context, shard: ?u16) void {
    if (shard) |s| ctx.printErr("Note: shard {d} has yet to catch up with this: until it does, by itself, it may refuse keys or judge by what was there before.\n", .{s});
}

fn runPrincipalCreate(ctx: *commander.Context) commander.Error!void {
    const name = ctx.getPositional("principal").?;
    const Grants = access_ops.Grants;
    const buf = try ctx.allocator.alloc(u8, Grants.max_size);
    defer ctx.allocator.free(buf);
    var grants = Grants.Builder.init(buf);
    for (ctx.getVariadicArgs("grants") orelse &.{}) |text| {
        const colon = std.mem.indexOfScalar(u8, text, ':') orelse return outcome.usage(ctx, "{s} is not a grant: give role:pattern, as in writer:team-a-*", .{text});
        const role = std.meta.stringToEnum(access_ops.Role, text[0..colon]) orelse return outcome.usage(ctx, "{s} is not a role: give reader, writer or admin", .{text[0..colon]});
        const added = grants.add(.{ .role = role, .pattern = text[colon + 1 ..] }) catch return outcome.usage(ctx, "{s}: the pattern is too long", .{text});
        if (!added) return outcome.usage(ctx, "a principal holds at most {d} grants", .{access_ops.MAX_GRANTS});
    }
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    var client = try admin.openSocket(ctx, &path_buf);
    defer client.deinit();
    var resp = client.call(PrincipalCreate, "", name, .{ .grants = grants.value() }) catch |err| return outcome.requestFailed(ctx, err);
    defer resp.deinit();
    try admin.check(ctx, resp);
    var diag: schema.Diagnostic = .{};
    const made = PrincipalCreate.response.decodeAll(resp.data, &diag) catch return outcome.malformed(ctx, "auth.principal.create answer");
    switch (output.getFormat(ctx)) {
        .json => ctx.print("{{\"id\":{f}}}\n", .{jsonId(made.id)}),
        .raw => ctx.print("{d}\n", .{made.id}),
        .table => ctx.print("Created principal {s}, id {d}\n", .{ name, made.id }),
    }
    lagging(ctx, made.lagging_shard);
}

fn runKeyGenerate(ctx: *commander.Context) commander.Error!void {
    var text: [key_text.LEN]u8 = undefined;
    defer std.crypto.secureZero(u8, &text);
    key_text.generate(&text) catch |err| return outcome.localRefusal(ctx, "this system gave no random bytes: {s}", .{@errorName(err)});
    ctx.print("{s}\n", .{&text});
}

// ── auth key create ─────────────────────────────────────────────────────

/// How long one command goes on asking with the same secret.
const CREATE_MS: u64 = 30_000;
const FIRST_WAIT_MS: u64 = 100;
const MOST_WAIT_MS: u64 = 2_000;

/// What one ask for a key came to.
const Asked = union(enum) {
    made: KeyCreate.response.Value,
    /// Worth asking again with the same secret. `maybe`: this ask may have
    /// made the key.
    again: struct { maybe: bool },
    over: struct { err: commander.Error, maybe: bool = false },
};

fn runKeyCreate(ctx: *commander.Context) commander.Error!void {
    const name = ctx.getPositional("principal").?;
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try admin.onlySocketPath(ctx, &path_buf);

    var secret: [32]u8 = undefined;
    defer std.crypto.secureZero(u8, &secret);
    stdx.io.instance().randomSecure(&secret) catch |err| return outcome.localRefusal(ctx, "this system gave no random bytes: {s}", .{@errorName(err)});
    var sha: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(&secret, &sha, .{});

    var server: Server = .{ .ctx = ctx, .path = path, .name = name, .sha = &sha };
    defer server.deinit();
    const made = try keyFrom(ctx, &server, RealClock{});

    var text: [key_text.LEN]u8 = undefined;
    defer std.crypto.secureZero(u8, &text);
    key_text.format(&text, made.id, &secret);
    switch (output.getFormat(ctx)) {
        .json => ctx.print("{{\"id\":{f},\"key\":\"{s}\"}}\n", .{ jsonId(made.id), &text }),
        // The key alone on stdout, so a script can take it.
        .raw, .table => ctx.print("{s}\n", .{&text}),
    }
    if (output.getFormat(ctx) == .table) ctx.printErr("Note: key {d}, for {s}. Keep it now: it can't be shown again.\n", .{ made.id, name });
    lagging(ctx, made.lagging_shard);
}

const RealClock = struct {
    fn now(_: RealClock) u64 {
        return stdx.time.monotonicMs();
    }
    fn sleep(_: RealClock, ms: u64) void {
        stdx.time.sleep(ms * std.time.ns_per_ms);
    }
};

/// The key `server` makes for the one secret it asks with, asked again
/// while an answer is lost or says to: the server answers a secret it has
/// with the key it made, so asking twice makes one.
fn keyFrom(ctx: *commander.Context, server: anytype, clock: anytype) commander.Error!KeyCreate.response.Value {
    const start = clock.now();
    var wait = FIRST_WAIT_MS;
    var maybe = false;
    const err = while (true) {
        switch (server.ask()) {
            .made => |k| return k,
            .over => |o| {
                maybe = maybe or o.maybe;
                break o.err;
            },
            .again => |a| {
                maybe = maybe or a.maybe;
                if (clock.now() - start + wait > CREATE_MS) break server.report();
            },
        }
        clock.sleep(wait);
        wait = @min(wait * 2, MOST_WAIT_MS);
    };
    if (maybe) ctx.printErr("Warning: a key may have been made, and its secret is lost: look for it with flo auth list and revoke it.\n", .{});
    return err;
}

const Server = struct {
    ctx: *commander.Context,
    path: []const u8,
    name: []const u8,
    sha: *const [32]u8,
    client: ?Client = null,
    resp: ?client_mod.Response = null,
    /// Why the last ask got no answer.
    lost: ?anyerror = null,
    reached: bool = false,

    fn deinit(s: *Server) void {
        s.drop();
        if (s.client) |*c| c.deinit();
    }

    fn drop(s: *Server) void {
        if (s.resp) |*r| r.deinit();
        s.resp = null;
        s.lost = null;
    }

    fn ask(s: *Server) Asked {
        s.drop();
        if (s.client == null) {
            var c = Client.init(s.ctx.allocator, s.path);
            if (!s.reached) {
                admin.connectSocket(s.ctx, &c, s.path) catch |err| {
                    c.deinit();
                    return .{ .over = .{ .err = err } };
                };
                s.reached = true;
            } else c.connectUnix(s.path) catch |err| {
                // It answered before: it may be restarting.
                c.deinit();
                s.lost = err;
                return .{ .again = .{ .maybe = false } };
            };
            s.client = c;
        }
        s.resp = s.client.?.call(KeyCreate, "", s.name, .{ .sha256 = s.sha }) catch |err| {
            s.client.?.deinit();
            s.client = null;
            switch (err) {
                // Neither can read the other, however often it is asked.
                error.TableMismatch, error.InvalidRequest, error.OutOfMemory => return .{ .over = .{ .err = outcome.requestFailed(s.ctx, err) } },
                else => {},
            }
            s.lost = err;
            return .{ .again = .{ .maybe = true } };
        };
        const r = s.resp.?;
        if (r.status == .ok) {
            var diag: schema.Diagnostic = .{};
            return .{ .made = KeyCreate.response.decodeAll(r.data, &diag) catch return .{ .over = .{ .err = outcome.malformed(s.ctx, "auth.key.create answer"), .maybe = true } } };
        }
        const ran = if (r.refused()) |why| why.ran else .unknown;
        const again = r.reason() == .committed_not_applied or
            (r.reason() != .shard_halted and outcome.ofStatus(r.status) == error.Retryable);
        if (again) return .{ .again = .{ .maybe = ran != .no } };
        return .{ .over = .{ .err = s.report(), .maybe = ran != .no } };
    }

    /// Say why the last ask made no key.
    fn report(s: *Server) commander.Error {
        if (s.lost) |err| return outcome.requestFailed(s.ctx, err);
        admin.check(s.ctx, s.resp.?) catch |err| return err;
        unreachable; // an ok answer is a key
    }
};

// ── auth list ───────────────────────────────────────────────────────────

/// An id as JSON: past 2^53, which a reader that parses doubles rounds, as
/// a string. A key made off the server has such an id.
const JsonId = struct {
    id: u64,
    pub fn format(j: JsonId, w: *std.Io.Writer) std.Io.Writer.Error!void {
        if (j.id < 1 << 53) try w.print("{d}", .{j.id}) else try w.print("\"{d}\"", .{j.id});
    }
};

fn jsonId(id: u64) JsonId {
    return .{ .id = id };
}

/// Principals and keys a page at a time, each list by its own cursor. The
/// one that ends first is asked past its last row from then on, so it isn't
/// listed twice. Printed at the end, so a page that fails leaves no half
/// list.
fn runList(ctx: *commander.Context) commander.Error!void {
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    var client = try admin.openSocket(ctx, &path_buf);
    defer client.deinit();
    var arena_state = std.heap.ArenaAllocator.init(ctx.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    var all: Listed = .{};
    while (true) {
        var resp = client.call(List, "", "", .{ .limit = access_ops.MAX_LIST, .principal_cursor = all.principal_at, .key_cursor = all.key_at }) catch |err| return outcome.requestFailed(ctx, err);
        defer resp.deinit();
        try admin.check(ctx, resp);
        var diag: schema.Diagnostic = .{};
        const page = List.response.decodeAll(resp.data, &diag) catch return outcome.malformed(ctx, "auth.list answer");
        const more = all.take(a, page) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            error.Corrupt => return outcome.malformed(ctx, "auth.list answer"),
            error.Stuck => return outcome.malformed(ctx, "auth.list answer (its cursor didn't advance)"),
        };
        if (!more) break;
    }
    const format = output.getFormat(ctx);
    const text = all.render(a, format) catch return error.OutOfMemory;
    if (format != .table) return ctx.print("{s}", .{text});

    tables(ctx, a, &all) catch return error.OutOfMemory;
}

fn tables(ctx: *commander.Context, a: Allocator, all: *const Listed) !void {
    if (all.principals.items.len == 0) return output.printEmptyList(ctx, "(no principals)");
    var principals = output.Table.init(a);
    for ([_][]const u8{ "PRINCIPAL", "ID", "STATE", "KEYS", "GRANTS" }) |h| try principals.addColumn(h, .left);
    for (all.principals.items) |p| try principals.addRow(&.{
        p.name,
        try std.fmt.allocPrint(a, "{d}", .{p.id}),
        if (p.enabled) "enabled" else "disabled",
        try std.fmt.allocPrint(a, "{d}", .{p.live_keys}),
        if (p.grants.len == 0) "-" else p.grants,
    });
    principals.print(ctx);
    if (all.keys.items.len == 0) return;
    ctx.print("\n", .{});
    var keys = output.Table.init(a);
    for ([_][]const u8{ "KEY", "PRINCIPAL", "STATE" }) |h| try keys.addColumn(h, .left);
    for (all.keys.items) |k| try keys.addRow(&.{
        try std.fmt.allocPrint(a, "{d}", .{k.id}),
        try all.nameOf(a, k.principal_id),
        if (k.revoked) "revoked" else "live",
    });
    keys.print(ctx);
}

const Listed = struct {
    const Principal = struct { id: u64, name: []const u8, enabled: bool, live_keys: u32, grants: []const u8 };

    principals: std.ArrayList(Principal) = .empty,
    keys: std.ArrayList(access_ops.KeyInfo.Value) = .empty,
    /// The last row of each list had so far.
    principal_at: ?u64 = null,
    key_at: ?u64 = null,

    /// Adds a page; whether either list has more.
    fn take(l: *Listed, a: Allocator, page: List.response.Value) error{ OutOfMemory, Corrupt, Stuck }!bool {
        const had = .{ l.principal_at orelse 0, l.key_at orelse 0 };
        var pit = page.principals.iterator();
        while (try pit.next()) |p| {
            if (p.id <= l.principal_at orelse 0) return error.Stuck;
            var grants: std.ArrayList(u8) = .empty;
            var git = p.grants.iterator();
            while (try git.next()) |g| try grants.print(a, "{s}{s}:{s}", .{ if (grants.items.len == 0) "" else ",", @tagName(g.role), g.pattern });
            try l.principals.append(a, .{ .id = p.id, .name = try a.dupe(u8, p.name), .enabled = p.enabled, .live_keys = p.live_keys, .grants = grants.items });
            l.principal_at = p.id;
        }
        var kit = page.keys.iterator();
        while (try kit.next()) |k| {
            if (k.id <= l.key_at orelse 0) return error.Stuck;
            try l.keys.append(a, k);
            l.key_at = k.id;
        }
        // More to come with no row to ask past would ask forever.
        if (page.principal_cursor != null and (l.principal_at orelse 0) == had[0]) return error.Stuck;
        if (page.key_cursor != null and (l.key_at orelse 0) == had[1]) return error.Stuck;
        return page.principal_cursor != null or page.key_cursor != null;
    }

    /// A principal listed on an earlier page may be gone by a later one, or
    /// made since: then its id.
    fn nameOf(l: *const Listed, a: Allocator, id: u64) ![]const u8 {
        const order = struct {
            fn f(want: u64, p: Principal) std.math.Order {
                return std.math.order(want, p.id);
            }
        }.f;
        const i = std.sort.binarySearch(Principal, l.principals.items, id, order) orelse return std.fmt.allocPrint(a, "#{d}", .{id});
        return l.principals.items[i].name;
    }

    fn render(l: *const Listed, a: Allocator, format: output.Format) ![]const u8 {
        var out: std.ArrayList(u8) = .empty;
        switch (format) {
            .table => {},
            .raw => {
                for (l.principals.items) |p| try out.print(a, "principal\t{d}\t{s}\t{s}\t{d}\t{s}\n", .{ p.id, p.name, if (p.enabled) "enabled" else "disabled", p.live_keys, p.grants });
                for (l.keys.items) |k| try out.print(a, "key\t{d}\t{s}\t{s}\n", .{ k.id, try l.nameOf(a, k.principal_id), if (k.revoked) "revoked" else "live" });
            },
            .json => {
                try out.appendSlice(a, "{\"principals\":[");
                for (l.principals.items, 0..) |p, i| {
                    try out.print(a, "{s}{{\"id\":{f},\"name\":{f},\"enabled\":{},\"live_keys\":{d},\"grants\":[", .{ if (i == 0) "" else ",", jsonId(p.id), output.jsonString(p.name), p.enabled, p.live_keys });
                    var it = std.mem.tokenizeScalar(u8, p.grants, ',');
                    var n: usize = 0;
                    while (it.next()) |g| : (n += 1) {
                        const colon = std.mem.indexOfScalar(u8, g, ':').?;
                        try out.print(a, "{s}{{\"role\":\"{s}\",\"pattern\":{f}}}", .{ if (n == 0) "" else ",", g[0..colon], output.jsonString(g[colon + 1 ..]) });
                    }
                    try out.appendSlice(a, "]}");
                }
                try out.appendSlice(a, "],\"keys\":[");
                for (l.keys.items, 0..) |k, i| try out.print(a, "{s}{{\"id\":{f},\"principal_id\":{f},\"revoked\":{}}}", .{ if (i == 0) "" else ",", jsonId(k.id), jsonId(k.principal_id), k.revoked });
                try out.appendSlice(a, "]}\n");
            },
        }
        return out.items;
    }
};

// ── Tests ───────────────────────────────────────────────────────────────

const testing = std.testing;

/// Answers as scripted, then says nothing came back.
const ScriptedServer = struct {
    script: []const Asked,
    asks: usize = 0,

    fn ask(s: *ScriptedServer) Asked {
        defer s.asks += 1;
        return if (s.asks < s.script.len) s.script[s.asks] else .{ .again = .{ .maybe = false } };
    }
    fn report(_: *ScriptedServer) commander.Error {
        return error.Retryable;
    }
};

const FakeClock = struct {
    ms: *u64,
    fn now(c: FakeClock) u64 {
        return c.ms.*;
    }
    fn sleep(c: FakeClock, ms: u64) void {
        c.ms.* += ms;
    }
};

test "auth key create: a lost answer is asked for again, a refusal isn't, and giving up says whether a key may be left" {
    var quiet = try outcome.QuietContext.init(testing.allocator);
    defer quiet.deinit();
    var pipe: [2]std.posix.fd_t = undefined;
    try testing.expectEqual(@as(c_int, 0), std.c.pipe(&pipe));
    defer for (pipe) |fd| {
        _ = std.c.close(fd);
    };
    try stdx.net.sysFcntlSetNonblocking(pipe[0]);
    quiet.ctx.stderr_file = pipe[1];

    const Case = struct { script: []const Asked, want: commander.Error!u64, asks: ?usize, warns: bool };
    const refused: Asked = .{ .over = .{ .err = error.Refused } };
    for ([_]Case{
        .{ .script = &.{ .{ .again = .{ .maybe = true } }, .{ .again = .{ .maybe = false } }, .{ .made = .{ .id = 7, .lagging_shard = null } } }, .want = 7, .asks = 3, .warns = false },
        .{ .script = &.{refused}, .want = error.Refused, .asks = 1, .warns = false },
        .{ .script = &.{ .{ .again = .{ .maybe = true } }, refused }, .want = error.Refused, .asks = 2, .warns = true },
        .{ .script = &.{}, .want = error.Retryable, .asks = null, .warns = false },
        .{ .script = &.{.{ .again = .{ .maybe = true } }}, .want = error.Retryable, .asks = null, .warns = true },
    }) |c| {
        var server: ScriptedServer = .{ .script = c.script };
        var ms: u64 = 5;
        const got = keyFrom(&quiet.ctx, &server, FakeClock{ .ms = &ms });
        if (c.want) |id| try testing.expectEqual(id, (try got).id) else |err| try testing.expectError(err, got);
        if (c.asks) |n| try testing.expectEqual(n, server.asks) else try testing.expect(server.asks > 5);
        try testing.expect(ms - 5 <= CREATE_MS);
        var buf: [256]u8 = undefined;
        const n = std.c.read(pipe[0], &buf, buf.len);
        try testing.expectEqual(c.warns, n > 0);
    }
}

fn testPage(a: Allocator, principals: []const u64, p_more: ?u64, keys: []const u64, k_more: ?u64) !List.response.Value {
    const Principals = List.response.field_list[0].T;
    const Keys = List.response.field_list[2].T;
    var grants = access_ops.Grants.Builder.init(try a.alloc(u8, 256));
    _ = try grants.add(.{ .role = .writer, .pattern = "team-a-*" });
    _ = try grants.add(.{ .role = .reader, .pattern = "*" });
    var pb = Principals.Builder.init(try a.alloc(u8, 4096));
    for (principals) |id| _ = try pb.add(.{ .id = id, .name = try std.fmt.allocPrint(a, "p{d}", .{id}), .enabled = id != 2, .grants = grants.value(), .live_keys = 1 });
    var kb = Keys.Builder.init(try a.alloc(u8, 4096));
    for (keys) |id| _ = try kb.add(.{ .id = id, .principal_id = id % 10, .revoked = id == 2 });
    return .{ .principals = pb.value(), .principal_cursor = p_more, .keys = kb.value(), .key_cursor = k_more };
}

test "auth list: each list is followed to its own end, a key made off the server keeps its digits, and a page that goes nowhere ends it" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const far: u64 = (1 << 63) + 1; // its principal, 9, isn't listed
    var l: Listed = .{};
    try testing.expect(try l.take(a, try testPage(a, &.{1}, 1, &.{1}, null)));
    // The keys ended: asked past the last of them from here on.
    try testing.expectEqual(@as(?u64, 1), l.key_at);
    try testing.expect(try l.take(a, try testPage(a, &.{2}, 2, &.{}, null)));
    try testing.expectEqual(@as(?u64, 1), l.key_at);
    try testing.expect(!try l.take(a, try testPage(a, &.{3}, null, &.{far}, null)));
    try testing.expectEqualStrings(
        "{\"principals\":[" ++
            "{\"id\":1,\"name\":\"p1\",\"enabled\":true,\"live_keys\":1,\"grants\":[{\"role\":\"writer\",\"pattern\":\"team-a-*\"},{\"role\":\"reader\",\"pattern\":\"*\"}]}," ++
            "{\"id\":2,\"name\":\"p2\",\"enabled\":false,\"live_keys\":1,\"grants\":[{\"role\":\"writer\",\"pattern\":\"team-a-*\"},{\"role\":\"reader\",\"pattern\":\"*\"}]}," ++
            "{\"id\":3,\"name\":\"p3\",\"enabled\":true,\"live_keys\":1,\"grants\":[{\"role\":\"writer\",\"pattern\":\"team-a-*\"},{\"role\":\"reader\",\"pattern\":\"*\"}]}" ++
            "],\"keys\":[{\"id\":1,\"principal_id\":1,\"revoked\":false},{\"id\":\"9223372036854775809\",\"principal_id\":9,\"revoked\":false}]}\n",
        try l.render(a, .json),
    );
    try testing.expectEqualStrings("#9", try l.nameOf(a, 9));
    try testing.expectEqualStrings("p2", try l.nameOf(a, 2));
    try testing.expectError(error.Stuck, l.take(a, try testPage(a, &.{3}, null, &.{}, null)));
    try testing.expectError(error.Stuck, l.take(a, try testPage(a, &.{}, null, &.{}, 5)));
}

test "auth: every op of the family is a command, and only those that reach a server take a node" {
    const auth = try createAuthCommand(testing.allocator);
    defer auth.deinit();
    inline for (access_ops.table) |op| {
        errdefer std.debug.print("{s}\n", .{op.name});
        const at = if (comptime ops.groupOf(op.name)) |g| auth.getSubCommand(g["auth.".len..]).? else auth;
        const cmd = at.getSubCommand(comptime ops.verbOf(op.name)) orelse return error.TestNoCommand;
        try testing.expect(cmd.getFlag("data-dir") != null and cmd.getFlag("config") != null);
    }
    const generate = auth.getSubCommand("key").?.getSubCommand("generate").?;
    try testing.expect(generate.getFlag("data-dir") == null);
}
