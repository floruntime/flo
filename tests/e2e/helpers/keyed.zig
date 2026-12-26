//! The run's key (`FLO_ADMIN_KEY`, which the runner sets) on what a test
//! sends without the CLI: each server the suite starts makes it its first
//! admin's. The CLI and its client in the test's own process add it
//! themselves.

const std = @import("std");
const stdx = @import("stdx");
const src = @import("src");
const proto = src.protocol.proto;
const key_text = src.access.key_text;

/// What a key adds to a request, for a buffer sized to one.
pub const LEN = key_text.LEN;

/// `req` as a client with the run's key sends it.
pub fn frame(req: proto.Request, buffer: []u8) ![]const u8 {
    const key = runKey() orelse return req.serialize(buffer);
    return req.serializeWithKey(key, buffer);
}

/// The request a test laid out by hand in `bare`, with the run's key added.
pub fn frameOf(bare: []const u8, buffer: []u8) ![]const u8 {
    const header_size = @sizeOf(proto.RequestHeader);
    @memcpy(buffer[0..bare.len], bare);
    const key = runKey() orelse return buffer[0..bare.len];
    const size = bare.len + LEN;
    if (buffer.len < size) return error.BufferTooSmall;
    buffer[bare.len..][0..LEN].* = key.*;
    var header = std.mem.bytesToValue(proto.RequestHeader, buffer[0..header_size]);
    header.flags |= proto.REQUEST_HAS_KEY;
    header.payload_length += LEN;
    header.crc32 = header.computeCRC32(buffer[header_size..size]);
    @memcpy(buffer[0..header_size], std.mem.asBytes(&header));
    return buffer[0..size];
}

fn runKey() ?*const [LEN]u8 {
    const text = stdx.io.getenv("FLO_ADMIN_KEY") orelse return null;
    return if (text.len == LEN) text[0..LEN] else null;
}
