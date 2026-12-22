// The scans for stopped fork attaches, over every run of the loop that carries them out (`rtdb_effects::actor::drive`).
use crate::attach_turns::{AttachTurns, PoolNews, StartScan, named, one_scan_each};
use crate::contract::{Schedule, every_run_keeps_the_invariant};
use vstd::{multiset::Multiset, prelude::*};

verus! {

/// From the first review on, however reviews and ends of scans interleave, no pool has two running scans.
pub(crate) fn no_run_scans_a_pool_twice_at_a_time<K: Ord + Clone, S: Default, T>(
    schedule: &mut T, turns: usize,
) -> (out: (AttachTurns<K, S>, Ghost<Multiset<StartScan<K, S>>>))
    where T: Schedule<PoolNews<K, S>, StartScan<K, S>, AttachTurns<K, S>>
    requires named::<K>(),
    ensures
        forall|e: StartScan<K, S>| #[trigger] out.1@.count(e) <= 1,
        forall|a: StartScan<K, S>, b: StartScan<K, S>|
            #[trigger] out.1@.count(a) > 0 && #[trigger] out.1@.count(b) > 0 && a.pool == b.pool ==> a == b,
{
    let first = AttachTurns::<K, S>::new();
    let out = every_run_keeps_the_invariant(first, Ghost(Multiset::empty()), schedule, turns);
    proof { one_scan_each(&out.0, out.1@); }
    out
}

} // verus!
