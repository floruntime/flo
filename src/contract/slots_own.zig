//! Which slots this group owns, and at which layout epoch: FLO-173's
//! `slots.own`, kept in the group's own log, so its applier checks a
//! message against this, never against group 0's state.
//!
//! Nothing writes a row until a slot first moves. Until then a slot with no
//! row reads as owned at epoch 0 by the group the initial layout gives it
//! (`slot mod groups`), and as not this group's otherwise.

const std = @import("std");
const schema = @import("../protocol/schema.zig");
const view_mod = @import("view.zig");
const delivery = @import("delivery.zig");
const node_layout = @import("../node/layout.zig");

const View = view_mod.View;
const ApplyError = @import("../storage/persistence.zig").ApplyError;

/// A slot's state on its group. Only `owned` and `frozen` mean anything
/// before slots move; the rest are the fence's (FLO-173 §3).
pub const State = enum(u8) { owned = 0, frozen = 1, released = 2, staging = 3, moved = 4 };

pub const Row = schema.Record(&.{
    .{ .name = "epoch", .T = schema.Int(u32) },
    .{ .name = "state", .T = schema.Int(u8) },
});

/// In the system block of family ids (`store.zig`'s allocation).
pub const Fam = view_mod.Family(6, "slots.own", .shard, delivery.Stored(Row));

/// A slot's key: its number, big-endian.
pub fn key(buf: *[2]u8, slot: u16) []const u8 {
    std.mem.writeInt(u16, buf, slot, .big);
    return buf;
}

/// What this group holds of `slot`.
pub const Own = struct {
    /// The slot is this group's to apply and to send for.
    owned: bool,
    /// Owned, but sends for it wait (a move under way).
    frozen: bool,
    /// The layout epoch this group holds the slot at.
    epoch: u32,
};

/// `slot` as this group's `slots.own` gives it, the initial layout where it
/// has no row. `place.count` is nonzero (the callers check it).
pub fn of(view: *View, place: view_mod.Place, slot: u16) ApplyError!Own {
    var kb: [2]u8 = undefined;
    if (try view.getOwn(Fam, key(&kb, slot))) |r| {
        const state = std.enums.fromInt(State, r.v.state) orelse return error.Halt;
        return .{ .owned = state == .owned or state == .frozen, .frozen = state == .frozen, .epoch = r.v.epoch };
    }
    return .{ .owned = node_layout.owner(place.count, slot) == place.group, .frozen = false, .epoch = 0 };
}
