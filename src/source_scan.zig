//! Reading Zig source as code, for the guards that scan the tree (no clock
//! under apply, one owner view): what runs outside tests, without comments.
//! Their tests pin each shape this handles.

const std = @import("std");

/// `text` without its comments and its `test` blocks: what runs outside
/// tests. String literals are kept, so a brace or `//` in one doesn't cut.
pub fn codeOf(a: std.mem.Allocator, text: []const u8) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    var i: usize = 0;
    while (i < text.len) {
        if (std.mem.startsWith(u8, text[i..], "//")) {
            i = std.mem.indexOfScalarPos(u8, text, i, '\n') orelse text.len;
        } else if (std.mem.startsWith(u8, text[i..], "\\\\")) {
            const end = std.mem.indexOfScalarPos(u8, text, i, '\n') orelse text.len;
            try out.appendSlice(a, text[i..end]);
            i = end;
        } else if (text[i] == '"' or text[i] == '\'') {
            const end = literalEnd(text, i);
            try out.appendSlice(a, text[i..end]);
            i = end;
        } else if (std.mem.startsWith(u8, text[i..], "test ") and (i == 0 or text[i - 1] == '\n')) {
            // The name first, so a brace in it isn't taken for the body's.
            var at = i + "test ".len;
            if (at < text.len and text[at] == '"') at = literalEnd(text, at);
            i = blockEnd(text, std.mem.indexOfScalarPos(u8, text, at, '{') orelse text.len);
        } else {
            try out.append(a, text[i]);
            i += 1;
        }
    }
    return out.items;
}

/// `text` without its comments, test blocks kept.
pub fn withoutComments(a: std.mem.Allocator, text: []const u8) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    var i: usize = 0;
    while (i < text.len) {
        if (std.mem.startsWith(u8, text[i..], "//")) {
            i = std.mem.indexOfScalarPos(u8, text, i, '\n') orelse text.len;
        } else if (text[i] == '"' or text[i] == '\'') {
            const end = literalEnd(text, i);
            try out.appendSlice(a, text[i..end]);
            i = end;
        } else {
            try out.append(a, text[i]);
            i += 1;
        }
    }
    return out.items;
}

/// `code` with every string and character literal's contents blanked, so
/// an operator inside one (`"100%"`) isn't read as code. Line breaks stay.
pub fn blankLiterals(a: std.mem.Allocator, code: []const u8) ![]const u8 {
    const out = try a.dupe(u8, code);
    var i: usize = 0;
    while (i < out.len) {
        if (std.mem.startsWith(u8, out[i..], "\\\\")) {
            const end = std.mem.indexOfScalarPos(u8, out, i, '\n') orelse out.len;
            @memset(out[i..end], ' ');
            i = end;
        } else if (out[i] == '"' or out[i] == '\'') {
            const end = literalEnd(out, i);
            if (end > i + 2) @memset(out[i + 1 .. end - 1], ' ');
            i = end;
        } else {
            i += 1;
        }
    }
    return out;
}

/// Just past the string or character literal opening at `i`.
pub fn literalEnd(text: []const u8, i: usize) usize {
    const q = text[i];
    var j = i + 1;
    while (j < text.len and text[j] != q and text[j] != '\n') : (j += 1) {
        if (text[j] == '\\') j += 1;
    }
    return @min(j + 1, text.len);
}

/// Just past the brace that closes the one at `open`.
pub fn blockEnd(text: []const u8, open: usize) usize {
    var depth: usize = 0;
    var j = open;
    while (j < text.len) {
        if (std.mem.startsWith(u8, text[j..], "//") or std.mem.startsWith(u8, text[j..], "\\\\")) {
            j = std.mem.indexOfScalarPos(u8, text, j, '\n') orelse text.len;
        } else if (text[j] == '"' or text[j] == '\'') {
            j = literalEnd(text, j);
        } else {
            if (text[j] == '{') depth += 1;
            if (text[j] == '}') {
                depth -= 1;
                if (depth == 0) return j + 1;
            }
            j += 1;
        }
    }
    return text.len;
}

pub fn isIdent(c: u8) bool {
    return std.ascii.isAlphanumeric(c) or c == '_';
}

/// Where `word` first stands in `code` with no identifier character on
/// either side, or null.
pub fn wordIndex(code: []const u8, word: []const u8) ?usize {
    var from: usize = 0;
    while (std.mem.indexOfPos(u8, code, from, word)) |at| : (from = at + 1) {
        if (at > 0 and isIdent(code[at - 1]) and isIdent(word[0])) continue;
        const end = at + word.len;
        if (end < code.len and isIdent(code[end]) and isIdent(word[word.len - 1])) continue;
        return at;
    }
    return null;
}

/// How many times `needle` occurs in `code`.
pub fn count(code: []const u8, needle: []const u8) usize {
    var n: usize = 0;
    var from: usize = 0;
    while (std.mem.indexOfPos(u8, code, from, needle)) |at| : (from = at + 1) n += 1;
    return n;
}

/// The line of `code` around byte `at`, trimmed, for a guard's message.
pub fn lineAround(code: []const u8, at: usize) []const u8 {
    const start = if (std.mem.lastIndexOfScalar(u8, code[0..at], '\n')) |nl| nl + 1 else 0;
    const end = std.mem.indexOfScalarPos(u8, code, at, '\n') orelse code.len;
    return std.mem.trim(u8, code[start..end], " \t");
}
