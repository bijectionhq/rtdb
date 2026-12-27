//! The end of a parked restore.

use crate::closing::*;
use vstd::prelude::*;

verus! {

/// A root cut at `cut` is parked over a restore only where the record, the packet and the fence end, and over their chain.
pub(crate) fn a_restored_park_ends_at_its_record(fence: Fence, packet: Packet, place: Place, cut: u64, same_chain: bool) -> (parks: bool)
    ensures parks ==> same_chain && cut == place.at && cut == packet.last && cut == fence.through && packet.previous_last == place.previous,
{
    closes(fence, packet, place) && ends_there(cut, place.at, same_chain)
}

}
