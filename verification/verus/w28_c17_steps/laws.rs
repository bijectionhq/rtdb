//! What one message to the attach turns can start.

use crate::attach_turns::{AttachTurns, PoolNews, StartScan, one_scan_each};
use crate::contract::{ActorCore, Law};
use vstd::{multiset::Multiset, prelude::*};

verus! {

/// Whatever comes from outside, the scans that it starts and those that already run hold no pool twice.
pub(crate) fn an_arrival_starts_no_second_scan<K: Ord + Clone, S: Default>(
    turns: AttachTurns<K, S>, running: Ghost<Multiset<StartScan<K, S>>>, message: PoolNews<K, S>,
) -> (out: (AttachTurns<K, S>, Vec<StartScan<K, S>>))
    requires
        turns.holds(running@),
        AttachTurns::<K, S>::arrives(message),
    ensures
        forall|e: StartScan<K, S>| #[trigger] running@.add(out.1@.to_multiset()).count(e) <= 1,
{
    let out = turns.step(message);
    proof { one_scan_each(&out.0, running@.add(out.1@.to_multiset())); }
    out
}

} // verus!
