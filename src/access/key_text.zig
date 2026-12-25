//! A key as its holder has it: `flo_key_`, its id as 16 hex digits, then a
//! 32-byte secret as 64. One run of letters and digits, so a double click
//! takes all of it and a secret scanner can match the prefix. Lowercase
//! only: a key has one spelling.
//!
//! What the server keeps is the id and the SHA-256 of the secret's bytes.
//! A 256-bit random secret needs no slower hash.

const std = @import("std");
const stdx = @import("stdx");
const machine = @import("machine.zig");

pub const PREFIX = "flo_key_";
const ID_HEX = 16;
const SECRET_HEX = 64;
pub const LEN = PREFIX.len + ID_HEX + SECRET_HEX;

/// A key as the server knows it.
pub const Known = struct {
    id: u64,
    sha256: [32]u8,

    pub fn eql(a: Known, b: Known) bool {
        return a.id == b.id and std.crypto.timing_safe.eql([32]u8, a.sha256, b.sha256);
    }
};

/// The id and hash of the key in `text`, or null when it isn't one.
pub fn parse(text: []const u8) ?Known {
    if (text.len != LEN or !std.mem.startsWith(u8, text, PREFIX)) return null;
    const hex = text[PREFIX.len..];
    for (hex) |c| if (!((c >= '0' and c <= '9') or (c >= 'a' and c <= 'f'))) return null;
    var id: [ID_HEX / 2]u8 = undefined;
    var secret: [SECRET_HEX / 2]u8 = undefined;
    defer std.crypto.secureZero(u8, &secret);
    _ = std.fmt.hexToBytes(&id, hex[0..ID_HEX]) catch return null;
    _ = std.fmt.hexToBytes(&secret, hex[ID_HEX..]) catch return null;
    var k: Known = .{ .id = std.mem.readInt(u64, &id, .big), .sha256 = undefined };
    std.crypto.hash.sha2.Sha256.hash(&secret, &k.sha256, .{});
    return k;
}

/// `parse` for a key made off the server: one whose id the server's own
/// counter could give is refused as malformed.
pub fn parseOffServer(text: []const u8) ?Known {
    const k = parse(text) orelse return null;
    return if (machine.offServer(k.id)) k else null;
}

/// What a file or a variable holding a key carries around it: a newline
/// from an editor or `echo`.
pub fn trimmed(text: []const u8) []const u8 {
    return std.mem.trim(u8, text, " \t\r\n");
}

/// The text of the key with this id and secret.
pub fn format(out: *[LEN]u8, id: u64, secret: *const [SECRET_HEX / 2]u8) void {
    _ = std.fmt.bufPrint(out, PREFIX ++ "{x:0>16}{x}", .{ id, secret }) catch unreachable;
}

/// A new key made off the server, its id and secret random.
pub fn generate(out: *[LEN]u8) !void {
    const io = stdx.io.instance();
    var id: u64 = 0;
    while (!machine.offServer(id)) {
        var b: [8]u8 = undefined;
        try io.randomSecure(&b);
        id = machine.OFF_SERVER_FIRST | std.mem.readInt(u64, &b, .big);
    }
    var secret: [SECRET_HEX / 2]u8 = undefined;
    defer std.crypto.secureZero(u8, &secret);
    try io.randomSecure(&secret);
    format(out, id, &secret);
}

/// One key's text, held until its one use and then wiped.
pub const Held = struct {
    text: [LEN]u8 = @splat(0),
    set: bool = false,

    pub fn wipe(h: *Held) void {
        std.crypto.secureZero(u8, &h.text);
        h.set = false;
    }
};

const testing = std.testing;

test "key text: a generated key parses to an off-server id and its secret's hash, and no two are alike" {
    var a: [LEN]u8 = undefined;
    var b: [LEN]u8 = undefined;
    try generate(&a);
    try generate(&b);
    const ka = parseOffServer(&a).?;
    const kb = parseOffServer(&b).?;
    try testing.expect(ka.id != kb.id and !std.mem.eql(u8, &ka.sha256, &kb.sha256));
    try testing.expect(ka.eql(parse(&a).?) and !ka.eql(kb));
    try testing.expect(!ka.eql(.{ .id = ka.id, .sha256 = kb.sha256 }));
}

test "key text: the id comes first, and the hash is of the secret's bytes" {
    const secret: [32]u8 = @splat(0xab);
    var out: [LEN]u8 = undefined;
    format(&out, 5, &secret);
    try testing.expectEqualStrings("flo_key_0000000000000005", out[0 .. LEN - SECRET_HEX]);
    for (out[LEN - SECRET_HEX ..], 0..) |c, i| try testing.expectEqual("ab"[i % 2], c);
    var want: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(&secret, &want, .{});
    const k = parse(&out).?;
    try testing.expectEqual(@as(u64, 5), k.id);
    try testing.expectEqualSlices(u8, &want, &k.sha256);
    // A counter's id: a key, but not one made off the server.
    try testing.expect(parseOffServer(&out) == null);
}

test "key text: anything but one lowercase run of the right length is refused, and so is an id kept for the node" {
    var good: [LEN]u8 = undefined;
    try generate(&good);
    try testing.expect(parse(good[0 .. LEN - 1]) == null);
    try testing.expect(parse("dev") == null and parse("") == null);
    var bad = good;
    bad[0] = 'F';
    try testing.expect(parse(&bad) == null);
    bad = good;
    bad[LEN - 1] = 'A';
    try testing.expect(parse(&bad) == null);
    bad[LEN - 1] = '\n';
    try testing.expect(parse(&bad) == null);
    const secret: [32]u8 = @splat(1);
    for ([_]u64{ machine.SYSTEM, machine.LOCAL_ADMIN }) |id| {
        format(&bad, id, &secret);
        try testing.expect(parseOffServer(&bad) == null);
    }
    format(&bad, machine.OFF_SERVER_LAST, &secret);
    try testing.expect(parseOffServer(&bad) != null);
    const line = good ++ [_]u8{'\n'};
    try testing.expectEqualStrings(&good, trimmed(&line));
}
