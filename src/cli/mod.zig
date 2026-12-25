//! CLI Commander - Flo CLI using Commander framework
//!
//! A comprehensive CLI with grouped commands, examples, and configuration sections.

const std = @import("std");
const build_options = @import("build_options");
const commander = @import("commander/mod.zig");
const commands = @import("commands/mod.zig");
const proto = @import("../protocol/proto.zig");
const build_info = @import("../build_info.zig");

// Re-export useful modules
pub const output = @import("output.zig");
pub const client = @import("client/mod.zig");
pub const toml = @import("toml.zig");

const outcome = @import("outcome.zig");
// Server config for flo.toml generation
const server_config = @import("../config/server.zig");

/// A global port out of range is refused before any command runs, not
/// read as no port at all.
fn checkGlobalFlags(ctx_ptr: *anyopaque) commander.Error!void {
    const ctx: *commander.Context = @ptrCast(@alignCast(ctx_ptr));
    _ = try ctx.getChangedPort("port");
}

/// Wrapper to cast *anyopaque to *Context
fn wrapHandler(comptime handler: fn (*commander.Context) commander.Error!void) commander.RunFn {
    return struct {
        fn run(ctx_ptr: *anyopaque) commander.Error!void {
            const ctx: *commander.Context = @ptrCast(@alignCast(ctx_ptr));
            return handler(ctx);
        }
    }.run;
}

/// Run the CLI
pub fn run(allocator: std.mem.Allocator, args: []const []const u8) !void {
    const root = try buildRoot(allocator);
    defer root.deinit();

    @import("client/base.zig").stale_warning_fd = std.posix.STDERR_FILENO;
    @import("client/base.zig").key_source = @import("client_key.zig").forAddress;
    // Pass through the args slice provided by main (Juicy Main).
    const result = root.executeSlice(args);
    // Only a server makes the first admin: to anything else this is a slip
    // in the environment it shares, not a reason to fail.
    const seed = @import("../access/seed.zig");
    if (seed.bad) |why| if (!seed.refused) {
        var buf: [256]u8 = undefined;
        _ = @import("stdx").io.writeFd(std.posix.STDERR_FILENO, std.fmt.bufPrint(&buf, "warning: {s}\n", .{why}) catch "");
    };
    result catch |err| switch (err) {
        // Each of these already said why.
        error.HelpRequested, error.VersionRequested => {},
        error.NotFound, error.Usage, error.Refused, error.Retryable, error.Pending, error.KeyRefused, error.Forbidden, error.NoNamespace, error.Unusable, error.Transport => {},
        // The commander names the word or flag it couldn't use.
        error.UnknownCommand, error.UnknownFlag, error.MissingFlagValue, error.InvalidFlagValue => {},
        error.MissingRequiredFlag, error.MissingRequiredArg, error.TooManyArgs => {},
        else => {
            var stderr_buf: [512]u8 = undefined;
            const msg = std.fmt.bufPrint(&stderr_buf, "Error: {s}\n", .{@errorName(err)}) catch "Error\n";
            _ = @import("stdx").io.writeFd(std.posix.STDERR_FILENO, msg);
        },
    };
    const code = outcome.exitCode(result);
    if (code != 0) {
        // `main`'s own wipe doesn't run past an exit.
        seed.held.wipe();
        std.process.exit(code);
    }
}

/// The whole command tree.
fn buildRoot(allocator: std.mem.Allocator) !*commander.Command {
    // Create commands from dedicated modules
    const server = try commands.createServerCommand(allocator);
    const cluster = try commands.createClusterCommand(allocator);
    const status = try commands.createStatusCommand(allocator);
    const kv = try commands.createKvCommand(allocator);
    const queue = try commands.createQueueCommand(allocator);
    const stream = try commands.createStreamCommand(allocator);
    const action = try commands.createActionCommand(allocator);
    const worker = try commands.createWorkerCommand(allocator);
    const repl = try commands.createReplCommand(allocator);
    const namespace = try commands.createNamespaceCommand(allocator);
    const auth = try commands.createAuthCommand(allocator);
    const workflow = try commands.createWorkflowCommand(allocator);
    const processing = try commands.createProcessingCommand(allocator);
    const ts = try commands.createTsCommand(allocator);
    const validate = try commands.createValidateCommand(allocator);

    return commander.newBuilder(allocator)
        .name("flo")
        .about("Flo - High-performance distributed platform")
        .usage("flo <command> [args...]")
        .version(short_version)
        .examples(&.{
            "flo server start --port 9000 --data-dir ./data",
            "flo status --endpoint localhost:9000",
            "flo kv set mykey \"hello world\"",
            "flo kv get mykey --output json",
            "flo stream append events \"user clicked\" \"page loaded\"",
            "flo stream read events --limit 10",
            "flo cluster status",
        })
        .helpSections(&.{
            .{
                .title = "Configuration",
                .content = "Server config: ./flo.toml",
            },
            .{
                .title = "Exit codes",
                .content =
                \\0  ok
                \\1  not found: something named is absent
                \\2  usage: a flag, an argument, or a file or stdin to read
                \\3  refused by the server (bad request, conflict, unauthorized, a halted shard, a server bug)
                \\4  retryable: the server is overloaded or has no leader; try again
                \\5  transport failure, timeout, version mismatch, a cut-off answer, or the CLI out of memory
                \\6  pending: the write committed but hasn't applied; never resend it unchanged
                \\7  no key was sent, or the server doesn't accept it
                \\8  the key may not do this in this namespace
                \\9  no such namespace, or the key has no access to it
                \\78 the data directory can't be used: another format (see flo server wipe), or not Flo's
                ,
            },
        })
        .flag("verbose", .{ .short = 'v', .desc = "Enable verbose output", .persistent = true })
        .persistentFlag("output", .{ .short = 'o', .value = .{ .string = "table" }, .desc = "Output format: table, json, raw (json replaces invalid UTF-8; use -o raw for exact bytes)" })
        .persistentFlag("endpoint", .{ .short = 'e', .value = .{ .string = "" }, .desc = "Server endpoint (host:port)" })
        .persistentFlag("port", .{ .short = 'p', .value = .{ .uint = 0 }, .desc = "Server port (shorthand for --endpoint 127.0.0.1:<port>)" })
        .persistentFlag("namespace", .{ .short = 'n', .value = .{ .string = "default" }, .desc = "Namespace to use" })
        .persistentPreRun(checkGlobalFlags)

        // Server Commands (pre-built)
        .addCommand(server)

        // Status (health check)
        .addCommand(status)

        // Cluster Commands (pre-built)
        .addCommand(cluster)

        // Data Commands (pre-built)
        .addCommand(kv)
        .addCommand(queue)
        .addCommand(stream)
        .addCommand(action)
        .addCommand(workflow)
        .addCommand(processing)
        .addCommand(ts)
        .addCommand(worker)
        .addCommand(repl)

        // Admin Commands (pre-built)
        .addCommand(namespace)
        .addCommand(auth)

        // Validation (offline)
        .addCommand(validate)

        // Config Commands
        .subcommand(
            commander.newBuilder(allocator)
                .name("config")
                .about("Configuration management")
                .group("CONFIG COMMANDS")
                .subcommand(
                commander.newBuilder(allocator)
                    .name("init")
                    .about("Generate default flo.toml")
                    .action(wrapHandler(configInit)),
            ),
        )

        // Other Commands
        .subcommand(
            commander.newBuilder(allocator)
                .name("version")
                .about("Show version information")
                .group("Other Commands")
                .examples(&.{ "flo version", "flo version --verbose" })
                .boolFlag("verbose", 'v', "Also show the protocol version, op table hash and build")
                .action(wrapHandler(showVersion)),
        )
        .subcommand(
            commander.newBuilder(allocator)
                .name("help")
                .about("Show this help message")
                .group("Other Commands")
                .action(wrapHandler(showHelp)),
        )
        .build();
}

// ==================== Command Handlers ====================

fn configInit(ctx: *commander.Context) commander.Error!void {
    // Generate default flo.toml
    const default_config = server_config.generateDefaultConfig();

    // Readable by all: it holds no secret, and root may write it for a
    // service user to read. The umask would cut a named 0644 to 0600, so
    // it's set again once made.
    const file = @import("stdx").fs.createFile("flo.toml", .{ .exclusive = true, .permissions = .fromMode(0o644) }) catch |err| {
        if (err == error.PathAlreadyExists) {
            ctx.printErr("Error: flo.toml already exists\n", .{});
            return error.Refused;
        }
        ctx.printErr("Error creating flo.toml: {}\n", .{err});
        return error.Refused;
    };
    defer @import("stdx").fs.closeFile(file);
    file.setPermissions(@import("stdx").io.instance(), .fromMode(0o644)) catch |err| {
        ctx.printErr("Error setting flo.toml's permissions: {}\n", .{err});
        return error.Refused;
    };

    @import("stdx").fs.writeAll(file, default_config) catch |err| {
        ctx.printErr("Error writing flo.toml: {}\n", .{err});
        return error.Refused;
    };

    ctx.print("Created flo.toml with default configuration\n", .{});
}

/// The release: what `-V`, `--version` and `flo version` print.
const short_version = "flo " ++ build_options.version;

/// The release, the protocol version and op table this build speaks (a
/// client or SDK must carry the same table hash to be served), and how it
/// was built: `flo version --verbose`.
const verbose_version = std.fmt.comptimePrint("{s} (protocol {d}, table 0x{x:0>16}; {s})", .{ short_version, proto.VERSION, proto.TABLE_HASH, build_info.line });

fn showVersion(ctx: *commander.Context) commander.Error!void {
    ctx.print("{s}\n", .{if (ctx.getBool("verbose")) verbose_version else short_version});
}

fn showHelp(ctx: *commander.Context) commander.Error!void {
    // Print root command help
    if (ctx.command.parent) |parent| {
        var root = parent;
        while (root.parent) |p| {
            root = p;
        }
        root.printHelp();
    } else {
        ctx.command.printHelp();
    }
}

// A short flag must mean one thing wherever it can be typed: a command's own
// `-e` shadows the inherited `-e`, so `flo stream read -e host:port` once set
// the end ID instead of the endpoint.
test "cli: every short flag means one thing in each command" {
    const gpa = std.testing.allocator;
    const root = try buildRoot(gpa);
    defer root.deinit();
    var clashes: usize = 0;
    try checkShortFlags(gpa, root, &clashes);
    try std.testing.expectEqual(@as(usize, 0), clashes);
}

fn checkShortFlags(gpa: std.mem.Allocator, cmd: *commander.Command, clashes: *usize) !void {
    var visible: std.ArrayListUnmanaged(commander.Flag) = .empty;
    defer visible.deinit(gpa);
    try visible.appendSlice(gpa, cmd.flags.items);
    try visible.appendSlice(gpa, cmd.persistent_flags.items);
    var up = cmd.parent;
    while (up) |p| : (up = p.parent) try visible.appendSlice(gpa, p.persistent_flags.items);

    for (visible.items, 0..) |a, i| for (visible.items[i + 1 ..]) |b| {
        const same_long = std.mem.eql(u8, a.long, b.long);
        const short_clash = a.short != 0 and a.short == b.short and !same_long;
        const long_clash = same_long and a.short != b.short;
        // The same flag declared again must read as the same thing: a
        // global given before the command applies to the command's copy.
        const type_clash = same_long and a.short == b.short and a.value_type != b.value_type;
        if (short_clash or long_clash or type_clash) {
            var names: [8][]const u8 = undefined;
            var depth: usize = 0;
            var at: ?*commander.Command = cmd;
            while (at) |c| : (at = c.parent) {
                if (depth < names.len) names[depth] = c.name;
                depth += 1;
            }
            var k = @min(depth, names.len);
            while (k > 0) {
                k -= 1;
                std.debug.print("{s} ", .{names[k]});
            }
            std.debug.print(": -{c} --{s} vs -{c} --{s}\n", .{ if (a.short == 0) ' ' else a.short, a.long, if (b.short == 0) ' ' else b.short, b.long });
            clashes.* += 1;
        }
    };
    for (cmd.commands.items) |sub| try checkShortFlags(gpa, sub, clashes);
}
