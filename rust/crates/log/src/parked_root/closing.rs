//! Whether a fence closes a restore's segment over its one packet, and whether a root ends where the log was compared.
//!
//! `verification/verus/compared_end` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a restore put its record.
#[derive(Clone, Copy)]
pub(super) struct Place {
    /// The last position before it.
    pub previous: u64,
    pub at: u64,
}

/// The last packet of the segment, as its signed seal gives it.
#[derive(Clone, Copy)]
pub(super) struct Packet {
    pub previous_last: u64,
    pub last: u64,
    /// It stands on the keeper chain that the fence gave.
    pub fenced_chain: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The packet holds the restore's record, begins right after the position before it, and is the one that was fenced.
pub(super) open spec fn holds(packet: Packet, place: Place) -> bool {
    packet.previous_last == place.previous && packet.last == place.at && packet.fenced_chain
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == holds(packet, place)))]
pub(super) fn is_the_packet(packet: Packet, place: Place) -> bool {
    packet.previous_last == place.previous && packet.last == place.at && packet.fenced_chain
}

/// A fence as a restore's receipt keeps it.
#[derive(Clone, Copy)]
pub(super) struct Fence {
    /// It names a root, so it is a checkpoint and no bare fence.
    pub rooted: bool,
    pub own_segment: bool,
    pub through: u64,
}

/// Whether the fence closes the restore's segment at its record. The replies in it are judged after this.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!fence.rooted && fence.own_segment && fence.through == place.at && holds(packet, place)),
))]
pub(super) fn closes(fence: Fence, packet: Packet, place: Place) -> bool {
    !fence.rooted && fence.own_segment && fence.through == place.at && is_the_packet(packet, place)
}

/// Whether a root that is exact at `cut` may be parked at the compared `end`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (cut == end)))]
pub(super) fn ends_there(cut: u64, end: u64) -> bool { cut == end }
