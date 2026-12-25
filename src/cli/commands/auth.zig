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

const names = @import("../../protocol/names.zig");
const system_ops = @import("../../protocol/system_ops.zig");
const cli_config = @import("../config.zig");
const client_key = @import("../client_key.zig");
const proto = @import("../../protocol/proto.zig");
const would_deny = @import("../../access/would_deny.zig");

const List = access_ops.op("auth.list");
const WouldDeny = access_ops.op("auth.would_deny");
const KeyCreate = access_ops.op("auth.key.create");
const PrincipalCreate = access_ops.op("auth.principal.create");
const DenyKey = access_ops.op("auth.deny_key");
const GrantOp = access_ops.op("auth.grant");

const ROLE_PATTERN = "role:pattern: reader, writer or admin on a namespace's name, prefix-* or *";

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
        .variadicArg("grants", "Its roles from the start, each " ++ ROLE_PATTERN))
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
        .subcommand(commander.newBuilder(allocator)
            .name("login")
            .about("Check a key with a server and save it, for later commands to that server's address")
            .longAbout("Reads the key from --key-file, or else from the terminal or a pipe: there is\n" ++
                "no flag for the key itself, which other users could see in the process list.\n" ++
                "It is saved in " ++ client_key.PATH ++ ", which only you can open.\n\n" ++
                "A command presents " ++ client_key.KEY_VAR ++ " when it is set, else the saved key.\n" ++
                "The connection isn't encrypted, so a key goes only to a loopback address, or\n" ++
                "anywhere with " ++ client_key.TRUST_VAR ++ "=trusted-network, which says only trusted\n" ++
                "hosts can reach that network.")
            .examples(&.{ "flo auth login", "flo auth login --key-file ./data/admin.key", "flo auth login --endpoint localhost:9000" })
            .stringFlag("key-file", 'k', "", "A file holding the key")
            .action(wrapHandler(runLogin)))
        .subcommand(principal)
        .subcommand(key)
        .subcommand(admin.flags(commander.newBuilder(allocator)
            .name("grant")
            .about(GrantOp.doc)
            .examples(GrantOp.cli.examples)
            .arg("principal", "The principal's name")
            .arg("grant", "The role, as " ++ ROLE_PATTERN))
            .action(wrapHandler(runGrant)))
        .subcommand(admin.flags(commander.newBuilder(allocator)
            .name("list")
            .about(List.doc)
            .examples(List.cli.examples))
            .action(wrapHandler(runList)))
        .subcommand(admin.flags(commander.newBuilder(allocator)
            .name("would-deny")
            .about(WouldDeny.doc)
            .examples(WouldDeny.cli.examples))
            .action(wrapHandler(runWouldDeny)))
        .build();
}

fn lagging(ctx: *commander.Context, shard: ?u16) void {
    if (shard) |s| ctx.printErr("Note: shard {d} has yet to catch up with this: until it does, by itself, it may refuse keys or judge by what was there before.\n", .{s});
}

/// The grant `text` gives, as `role:pattern`.
fn grantOf(ctx: *commander.Context, text: []const u8) commander.Error!access_ops.Grant.Value {
    const colon = std.mem.indexOfScalar(u8, text, ':') orelse return outcome.usage(ctx, "{s} is not a grant: give role:pattern, as in writer:team-a-*", .{text});
    const role = std.meta.stringToEnum(access_ops.Role, text[0..colon]) orelse return outcome.usage(ctx, "{s} is not a role: give reader, writer or admin", .{text[0..colon]});
    const pattern = text[colon + 1 ..];
    if (pattern.len > access_ops.Pattern.bound) return patternTooLong(ctx, text);
    return .{ .role = role, .pattern = pattern };
}

fn patternTooLong(ctx: *commander.Context, text: []const u8) commander.Error {
    return outcome.usage(ctx, "{s}: the pattern is too long", .{text});
}

fn runGrant(ctx: *commander.Context) commander.Error!void {
    const g = try grantOf(ctx, ctx.getPositional("grant").?);
    return gen.send(ctx, GrantOp, ctx.getPositional("principal").?, .{ .role = g.role, .pattern = g.pattern });
}

fn runPrincipalCreate(ctx: *commander.Context) commander.Error!void {
    const name = ctx.getPositional("principal").?;
    const Grants = access_ops.Grants;
    const buf = try ctx.allocator.alloc(u8, Grants.max_size);
    defer ctx.allocator.free(buf);
    var grants = Grants.Builder.init(buf);
    for (ctx.getVariadicArgs("grants") orelse &.{}) |text| {
        const added = grants.add(try grantOf(ctx, text)) catch return patternTooLong(ctx, text);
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
    for ([_][]const u8{ "PRINCIPAL", "ID", "STATE", "KEYS", "NAMESPACES", "GRANTS" }) |h| try principals.addColumn(h, .left);
    for (all.principals.items) |p| try principals.addRow(&.{
        p.name,
        try std.fmt.allocPrint(a, "{d}", .{p.id}),
        if (p.enabled) "enabled" else "disabled",
        try std.fmt.allocPrint(a, "{d}", .{p.live_keys}),
        try std.fmt.allocPrint(a, "{d}", .{p.namespaces}),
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
    const Principal = struct { id: u64, name: []const u8, enabled: bool, live_keys: u32, namespaces: u32, grants: []const u8 };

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
            try l.principals.append(a, .{ .id = p.id, .name = try a.dupe(u8, p.name), .enabled = p.enabled, .live_keys = p.live_keys, .namespaces = p.namespaces, .grants = grants.items });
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
                for (l.principals.items) |p| try out.print(a, "principal\t{d}\t{s}\t{s}\t{d}\t{d}\t{s}\n", .{ p.id, p.name, if (p.enabled) "enabled" else "disabled", p.live_keys, p.namespaces, p.grants });
                for (l.keys.items) |k| try out.print(a, "key\t{d}\t{s}\t{s}\n", .{ k.id, try l.nameOf(a, k.principal_id), if (k.revoked) "revoked" else "live" });
            },
            .json => {
                try out.appendSlice(a, "{\"principals\":[");
                for (l.principals.items, 0..) |p, i| {
                    try out.print(a, "{s}{{\"id\":{f},\"name\":{f},\"enabled\":{},\"live_keys\":{d},\"namespaces\":{d},\"grants\":[", .{ if (i == 0) "" else ",", jsonId(p.id), output.jsonString(p.name), p.enabled, p.live_keys, p.namespaces });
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

// ── auth login ──────────────────────────────────────────────────────────

const Check = system_ops.op("system.auth");

/// How long to ask again while the server can't judge the key yet: it just
/// started, or the key was just made.
const LOGIN_WAIT_MS: u64 = 2_000;

fn runLogin(ctx: *commander.Context) commander.Error!void {
    var held: key_text.Held = .{};
    defer held.wipe();
    const file = ctx.getString("key-file") orelse "";
    try readKey(ctx, file, &held);
    const id = key_text.parse(&held.text).?.id;

    const endpoint = cli_config.getEndpoint(ctx);
    client_key.trying = &held;
    defer client_key.trying = null;
    var client = Client.init(ctx.allocator, endpoint);
    defer client.deinit();
    client.connect() catch |err| return outcome.connectFailed(ctx, err, endpoint);
    var name_buf: [access_ops.Name.bound]u8 = undefined;
    var name: []const u8 = "";
    const until = stdx.time.monotonicMs() + LOGIN_WAIT_MS;
    while (true) {
        var resp = client.call(Check, "", "", .{}) catch |err| return outcome.requestFailed(ctx, err);
        defer resp.deinit();
        try outcome.check(ctx, resp);
        var diag: schema.Diagnostic = .{};
        const got = Check.response.decodeAll(resp.data, &diag) catch return outcome.malformed(ctx, "system.auth answer");
        switch (got.key) {
            .ok => {
                const who = got.principal orelse return outcome.malformed(ctx, "system.auth answer");
                @memcpy(name_buf[0..who.len], who);
                name = name_buf[0..who.len];
                break;
            },
            .bad => {
                ctx.printErr("Error: key {d} isn't accepted by this server: ask an admin for a new key\n", .{id});
                return error.KeyRefused;
            },
            // One was sent.
            .none => return outcome.malformed(ctx, "system.auth answer"),
            .unsettled => {
                if (stdx.time.monotonicMs() >= until) return outcome.localRetryable(ctx, "the server can't check keys yet; try again", .{});
                stdx.time.sleep(50 * std.time.ns_per_ms);
            },
        }
    }

    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = client_key.credentialsPath(&path_buf) orelse return outcome.localRefusal(ctx, "the key works, but there is no home directory to save it in; set " ++ client_key.KEY_VAR ++ " instead", .{});
    client_key.save(path, client.address.?, &held) catch |err| switch (err) {
        error.CredentialsUnusable => return outcome.connectFailed(ctx, err, endpoint),
        else => return outcome.localRefusal(ctx, "the key works, but {s} can't be written: {s}", .{ path, @errorName(err) }),
    };
    ctx.print("Logged in to {s} as {f} with key {d}, saved in {s}\n", .{ endpoint, names.escaped(name), id, path });
    if (file.len > 0) ctx.printErr("Note: {s} still holds the key; delete it if nothing else reads it.\n", .{file});
    if (stdx.io.getenv(client_key.KEY_VAR)) |v| if (v.len > 0) ctx.printErr("Note: " ++ client_key.KEY_VAR ++ " is set, and commands present it before the saved key.\n", .{});
}

/// The key from the file named, the terminal or a pipe.
fn readKey(ctx: *commander.Context, file: []const u8, out: *key_text.Held) commander.Error!void {
    // Room for a key and its line end, and a byte more: a longer text is none.
    var buf: [key_text.LEN + 3]u8 = undefined;
    defer std.crypto.secureZero(u8, &buf);
    var fd: std.posix.fd_t = std.posix.STDIN_FILENO;
    if (file.len > 0) {
        const path_z = std.posix.toPosixPath(file) catch return outcome.usage(ctx, "the key file's path is too long", .{});
        fd = std.c.open(&path_z, .{ .ACCMODE = .RDONLY, .CLOEXEC = true });
        if (fd < 0) return outcome.usage(ctx, "can't read the key file {s}: {s}", .{ file, @tagName(std.posix.errno(fd)) });
    }
    defer if (file.len > 0) {
        _ = std.c.close(fd);
    };
    const typed = file.len == 0 and std.c.isatty(fd) != 0;
    const before: ?std.posix.termios = if (typed) std.posix.tcgetattr(fd) catch null else null;
    if (typed) {
        // Never typed where the terminal would show it.
        var quiet = before orelse return outcome.usage(ctx, "can't hide what is typed on this terminal; use --key-file", .{});
        quiet.lflag.ECHO = false;
        quiet.lflag.ICANON = false;
        // An interrupt is read as a byte, so the terminal is always put back.
        quiet.lflag.ISIG = false;
        std.posix.tcsetattr(fd, .FLUSH, quiet) catch return outcome.usage(ctx, "can't hide what is typed on this terminal; use --key-file", .{});
        ctx.printErr("Key: ", .{});
    }
    defer if (before) |b| {
        std.posix.tcsetattr(fd, .FLUSH, b) catch {};
        ctx.printErr("\n", .{});
    };
    const text = readText(fd, typed, &buf) catch |err| return outcome.usage(ctx, "no key was read: {s}", .{@errorName(err)});
    const key = key_text.trimmed(text);
    if (key_text.parse(key) == null) return outcome.usage(ctx, "that is not a Flo key", .{});
    out.* = .{ .text = key[0..key_text.LEN].*, .set = true };
}

/// What `fd` holds, to its end or, when `typed`, to the line's.
fn readText(fd: std.posix.fd_t, typed: bool, buf: []u8) error{ Cancelled, ReadFailed }![]const u8 {
    var n: usize = 0;
    while (n < buf.len) {
        const got = std.c.read(fd, buf[n..].ptr, if (typed) 1 else buf.len - n);
        if (got < 0) {
            if (std.posix.errno(got) == .INTR) continue;
            return error.ReadFailed;
        }
        if (got == 0) break;
        if (typed) switch (buf[n]) {
            '\r', '\n', 0x04 => break,
            0x03, 0x1a, 0x1c => return error.Cancelled,
            0x08, 0x7f => {
                n -|= 1;
                continue;
            },
            else => {},
        };
        n += @intCast(got);
    }
    return buf[0..n];
}

// ── auth would-deny ─────────────────────────────────────────────────────

fn runWouldDeny(ctx: *commander.Context) commander.Error!void {
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    var client = try admin.openSocket(ctx, &path_buf);
    defer client.deinit();
    var resp = client.call(WouldDeny, "", "", .{}) catch |err| return outcome.requestFailed(ctx, err);
    defer resp.deinit();
    try admin.check(ctx, resp);
    var diag: schema.Diagnostic = .{};
    const got = WouldDeny.response.decodeAll(resp.data, &diag) catch return outcome.malformed(ctx, "auth.would_deny answer");
    var arena_state = std.heap.ArenaAllocator.init(ctx.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const format = output.getFormat(ctx);
    if (format != .table) {
        const text = renderWouldDeny(a, got, format) catch |err| return if (err == error.Corrupt) outcome.malformed(ctx, "auth.would_deny answer") else error.OutOfMemory;
        return ctx.print("{s}", .{text});
    }
    if (got.clients.count == 0 and got.other == 0) return output.printEmptyList(ctx, "(no such clients since the node started)");
    wouldDenyTable(ctx, a, got) catch |err| return if (err == error.Corrupt) outcome.malformed(ctx, "auth.would_deny answer") else error.OutOfMemory;
}

fn addressOf(row: access_ops.WouldDenyInfo.Value) would_deny.Address {
    return .{ .address = std.mem.nativeToBig(u32, row.address) };
}

/// An op's name, or its code where this build knows none.
fn opName(a: Allocator, code: u16) ![]const u8 {
    return std.enums.tagName(proto.OpCode, @fromBackingInt(code)) orelse std.fmt.allocPrint(a, "0x{x:0>3}", .{code});
}

/// The namespace is the client's bytes, so it is escaped wherever it prints.
fn wouldDenyTable(ctx: *commander.Context, a: Allocator, got: WouldDeny.response.Value) !void {
    var t = output.Table.init(a);
    for ([_][]const u8{ "CLIENT", "WHY", "KEY", "REQUESTS", "LAST", "LAST OP", "NAMESPACE" }) |h| try t.addColumn(h, .left);
    var it = got.clients.iterator();
    while (try it.next()) |r| try t.addRow(&.{
        try std.fmt.allocPrint(a, "{f}", .{addressOf(r)}),
        @tagName(r.why),
        if (r.key_id == 0) "-" else try std.fmt.allocPrint(a, "{d}", .{r.key_id}),
        try std.fmt.allocPrint(a, "{d}", .{r.count}),
        try std.fmt.allocPrint(a, "{d} s ago", .{r.ago_ms / 1000}),
        try opName(a, r.op),
        if (r.namespace.len == 0) "-" else try std.fmt.allocPrint(a, "{f}", .{names.escaped(r.namespace)}),
    });
    t.print(ctx);
    if (got.other > 0) ctx.print("\n{d} more requests, from clients no longer listed\n", .{got.other});
}

fn renderWouldDeny(a: Allocator, got: WouldDeny.response.Value, format: output.Format) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    if (format == .json) try out.appendSlice(a, "{\"clients\":[");
    var it = got.clients.iterator();
    var n: usize = 0;
    while (try it.next()) |r| : (n += 1) {
        const op = try opName(a, r.op);
        if (format == .json)
            try out.print(a, "{s}{{\"address\":\"{f}\",\"why\":\"{s}\",\"key_id\":{f},\"requests\":{d},\"last_ms_ago\":{d},\"last_op\":\"{s}\",\"last_namespace\":{f}}}", .{ if (n == 0) "" else ",", addressOf(r), @tagName(r.why), jsonId(r.key_id), r.count, r.ago_ms, op, output.jsonString(r.namespace) })
        else
            try out.print(a, "{f}\t{s}\t{d}\t{d}\t{d}\t{s}\t{f}\n", .{ addressOf(r), @tagName(r.why), r.key_id, r.count, r.ago_ms, op, names.escaped(r.namespace) });
    }
    if (format == .json) try out.print(a, "],\"other_requests\":{d}}}\n", .{got.other}) else if (got.other > 0) try out.print(a, "other\t{d}\n", .{got.other});
    return out.items;
}

// ── server deny-key ─────────────────────────────────────────────────────

/// Under `flo server`, as it is about one node: `flo auth` changes what every
/// node goes by.
pub fn denyKeyCommand(allocator: Allocator) *commander.Builder {
    return admin.flags(commander.newBuilder(allocator)
        .name("deny-key")
        .about("Refuse a key on one node, at once")
        .longAbout("For a node that can't revoke a key: its shard 0 is halted, offline or has no\n" ++
            "leader. Every shard of the node refuses the key at once, and after a restart\n" ++
            "too. It changes nothing on other nodes: run it on each. Where\n" ++
            "`flo auth key revoke` works, use that, and use it too once it works again.\n\n" ++
            "With no key it lists the keys denied on the node, and what the node knows of\n" ++
            "each: live, unsaved (its revoke or delete isn't on disk yet, so a crash can\n" ++
            "undo it), revoked, gone or unknown. Take a denial back only once its key is\n" ++
            "revoked or gone, unless you want the key to work again.\n\n" ++
            "The node must know the key. For one it doesn't, name a file holding the key\n" ++
            "with --key-file: only its id and a hash are sent.\n\n" ++
            "The key in FLO_ADMIN_KEY stays denied after a restart too: that leaves only the\n" ++
            "admin socket to manage keys with.\n\n" ++
            "The denials are in the file denied_keys in the node's data directory. Keep it\n" ++
            "when you restore the directory from a copy." ++ admin.WHERE_HELP)
        .examples(&.{ "flo server deny-key 7", "flo server deny-key 7 --undo", "flo server deny-key" })
        .optionalArg("key", "The key's id"))
        .stringFlag("key-file", 'k', "", "A file holding the key, for one the node doesn't know")
        .boolFlag("undo", 0, "Take the denial back")
        .action(wrapHandler(runDenyKey));
}

fn runDenyKey(ctx: *commander.Context) commander.Error!void {
    var id: ?u64 = if (ctx.getPositional("key")) |text| std.fmt.parseInt(u64, text, 10) catch
        return outcome.usage(ctx, "a key's id is a number, as `flo auth list` shows it; for the key itself use --key-file", .{}) else null;
    const file = ctx.getString("key-file") orelse "";
    const undo = ctx.getBool("undo");
    var known: ?key_text.Known = null;
    if (file.len > 0) {
        var held: key_text.Held = .{};
        defer held.wipe();
        try readKey(ctx, file, &held);
        known = key_text.parse(&held.text).?;
        if (id != null and id.? != known.?.id) return outcome.usage(ctx, "{s} holds key {d}, not {d}", .{ file, known.?.id, id.? });
        id = known.?.id;
    }
    if (undo and id == null) return outcome.usage(ctx, "--undo needs the key: its id, or --key-file", .{});

    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    var client = try admin.openSocket(ctx, &path_buf);
    defer client.deinit();
    var resp = client.call(DenyKey, "", "", .{ .key_id = id, .sha256 = if (known) |*k| &k.sha256 else null, .denied = !undo }) catch |err| {
        const e = outcome.requestFailed(ctx, err);
        if (id != null) ctx.printErr(MAY_HAVE_RUN, .{});
        return e;
    };
    defer resp.deinit();
    admin.check(ctx, resp) catch |err| {
        if (id != null and resp.status == .unavailable) ctx.printErr(MAY_HAVE_RUN, .{});
        return err;
    };
    var diag: schema.Diagnostic = .{};
    const got = DenyKey.response.decodeAll(resp.data, &diag) catch return outcome.malformed(ctx, "auth.deny_key answer");
    var arena_state = std.heap.ArenaAllocator.init(ctx.allocator);
    defer arena_state.deinit();
    const shown = renderDenied(ctx, arena_state.allocator(), got, if (undo) null else id) catch |err|
        return if (err == error.Corrupt) outcome.malformed(ctx, "auth.deny_key answer") else error.OutOfMemory;
    if (got.undone) |state| switch (state) {
        .live, .revoked, .gone => ctx.printErr("Note: {s}\n", .{undoneNote(state)}),
        .unsaved, .unknown => ctx.printErr("Warning: {s}\n", .{undoneNote(state)}),
    };
    if (!shown.saved) {
        ctx.printErr("Error: every shard of this node refuses the key now, but the list couldn't be written, as the server's log says: a restart may accept the key. Run this again once the disk can be written\n", .{});
        return error.Refused;
    }
}

const MAY_HAVE_RUN = "It may have been done, or be done yet: `flo server deny-key` lists the keys this node denies.\n";

fn undoneNote(state: access_ops.DeniedState) []const u8 {
    return switch (state) {
        .live => "this key isn't revoked as far as this node has applied its log, so this node accepts it again.",
        .unsaved => "this key's revoke or delete isn't on this node's disk yet. A crash now could undo it, and the key would work again.",
        .revoked => "this key is revoked, so it stays refused.",
        .gone => "this key is deleted, so it stays refused.",
        .unknown => "this node can't tell whether the key is revoked, so it may accept it again.",
    };
}

/// Prints the keys denied, `first` before the others. `saved` is whether a
/// restart keeps the one just asked for.
fn renderDenied(ctx: *commander.Context, a: Allocator, got: DenyKey.response.Value, first: ?u64) !struct { saved: bool } {
    var rows: std.ArrayList(access_ops.DeniedInfo.Value) = .empty;
    var saved = true;
    var it = got.keys.iterator();
    while (try it.next()) |r| {
        if (first != null and r.key_id == first.?) {
            saved = saved and r.saved;
            try rows.insert(a, 0, r);
        } else try rows.append(a, r);
    }
    switch (output.getFormat(ctx)) {
        .table => {
            if (rows.items.len == 0) {
                output.printEmptyList(ctx, "(no key is denied on this node)");
                return .{ .saved = saved };
            }
            var t = output.Table.init(a);
            for ([_][]const u8{ "KEY", "PRINCIPAL", "THE KEY ITSELF", "AFTER A RESTART" }) |h| try t.addColumn(h, .left);
            for (rows.items) |r| try t.addRow(&.{
                try std.fmt.allocPrint(a, "{d}", .{r.key_id}),
                r.principal orelse "-",
                @tagName(r.state),
                if (r.saved) "denied" else "may be accepted",
            });
            t.print(ctx);
        },
        .raw => for (rows.items) |r| ctx.print("{d}\t{s}\t{t}\t{s}\n", .{ r.key_id, r.principal orelse "-", r.state, if (r.saved) "saved" else "unsaved" }),
        .json => {
            ctx.print("{{\"keys\":[", .{});
            for (rows.items, 0..) |r, i| {
                ctx.print("{s}{{\"key_id\":{f},\"principal\":", .{ if (i == 0) "" else ",", jsonId(r.key_id) });
                if (r.principal) |p| ctx.print("{f}", .{output.jsonString(p)}) else ctx.print("null", .{});
                ctx.print(",\"state\":\"{t}\",\"saved\":{}}}", .{ r.state, r.saved });
            }
            ctx.print("],\"undone\":", .{});
            if (got.undone) |s| ctx.print("\"{t}\"}}\n", .{s}) else ctx.print("null}}\n", .{});
        },
    }
    return .{ .saved = saved };
}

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
    for (principals) |id| _ = try pb.add(.{ .id = id, .name = try std.fmt.allocPrint(a, "p{d}", .{id}), .enabled = id != 2, .grants = grants.value(), .live_keys = 1, .namespaces = @intCast(id * 10) });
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
            "{\"id\":1,\"name\":\"p1\",\"enabled\":true,\"live_keys\":1,\"namespaces\":10,\"grants\":[{\"role\":\"writer\",\"pattern\":\"team-a-*\"},{\"role\":\"reader\",\"pattern\":\"*\"}]}," ++
            "{\"id\":2,\"name\":\"p2\",\"enabled\":false,\"live_keys\":1,\"namespaces\":20,\"grants\":[{\"role\":\"writer\",\"pattern\":\"team-a-*\"},{\"role\":\"reader\",\"pattern\":\"*\"}]}," ++
            "{\"id\":3,\"name\":\"p3\",\"enabled\":true,\"live_keys\":1,\"namespaces\":30,\"grants\":[{\"role\":\"writer\",\"pattern\":\"team-a-*\"},{\"role\":\"reader\",\"pattern\":\"*\"}]}" ++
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
    const server = try @import("server.zig").createServerCommand(testing.allocator);
    defer server.deinit();
    inline for (access_ops.table) |op| {
        errdefer std.debug.print("{s}\n", .{op.name});
        // About one node, so it is under `flo server`.
        const at = if (comptime std.mem.eql(u8, op.name, "auth.deny_key")) server else if (comptime ops.groupOf(op.name)) |g| auth.getSubCommand(g["auth.".len..]).? else auth;
        const cmd = at.getSubCommand(comptime ops.verbOf(op.name)) orelse return error.TestNoCommand;
        try testing.expect(cmd.getFlag("data-dir") != null and cmd.getFlag("config") != null);
    }
    const generate = auth.getSubCommand("key").?.getSubCommand("generate").?;
    try testing.expect(generate.getFlag("data-dir") == null);
}

test "auth would-deny: a namespace with control bytes prints escaped, an op this build doesn't know prints its code, and a large key id keeps its digits" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var buf: [512]u8 = undefined;
    var b = WouldDeny.response.field_list[0].T.Builder.init(&buf);
    try testing.expect(try b.add(.{ .address = 0x0A010203, .why = .revoked, .key_id = 1 << 60, .count = 4, .ago_ms = 1500, .op = @backingInt(proto.OpCode.kv_put), .namespace = "a\n\x1b[2J" }));
    try testing.expect(try b.add(.{ .address = 0, .why = .no_key, .key_id = 0, .count = 1, .ago_ms = 0, .op = 0xFFF, .namespace = "" }));
    const got: WouldDeny.response.Value = .{ .clients = b.value(), .other = 2 };
    try testing.expectEqualStrings("10.1.2.3\trevoked\t1152921504606846976\t4\t1500\tkv_put\ta\\x0a\\x1b[2J\n" ++
        "unknown\tno_key\t0\t1\t0\t0xfff\t\n" ++ "other\t2\n", try renderWouldDeny(a, got, .raw));
    const json = try renderWouldDeny(a, got, .json);
    try testing.expect(try std.json.validate(a, json));
    try testing.expect(std.mem.indexOf(u8, json, "\"key_id\":\"1152921504606846976\"") != null);
    try testing.expect(std.mem.indexOfScalar(u8, json, 0x1b) == null);
}

test "auth login: a typed key ends at its line, takes back what is erased, and an interrupt gives none" {
    var p: [2]std.posix.fd_t = undefined;
    try testing.expectEqual(@as(c_int, 0), std.c.pipe(&p));
    defer _ = std.c.close(p[0]);
    const typed = "abx\x7fc\rre";
    try testing.expectEqual(@as(isize, typed.len), std.c.write(p[1], typed, typed.len));
    var buf: [16]u8 = undefined;
    try testing.expectEqualStrings("abc", try readText(p[0], true, &buf));
    try testing.expectEqualStrings("re", try readText(p[0], false, buf[0..2]));
    try testing.expectEqual(@as(isize, 1), std.c.write(p[1], "\x03", 1));
    _ = std.c.close(p[1]);
    try testing.expectError(error.Cancelled, readText(p[0], true, &buf));
}
