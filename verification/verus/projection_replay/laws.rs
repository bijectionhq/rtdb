// The recovery of a projection over any claims and any frames that the log can answer.
use crate::replay_step::{extends, owed_tip};
use vstd::prelude::*;

verus! {

/// A tip at or past the owed position holds the root and the end of every admitted claim.
fn a_tip_that_is_owed_covers_the_root_and_each_admitted_claim(root: u64, claims: &Vec<(bool, u64)>, tip: u64) {
    let mut owed = root;
    let mut i: usize = 0;
    while i < claims.len()
        invariant
            i <= claims.len(),
            root <= owed,
            forall|j: int| 0 <= j < i && (#[trigger] claims@[j]).0 ==> claims@[j].1 <= owed,
        decreases claims.len() - i,
    {
        let (admitted, claimed) = claims[i];
        owed = owed_tip(owed, admitted, claimed);
        i += 1;
    }
    if owed <= tip {
        assert(root <= tip);
        assert(forall|j: int| 0 <= j < claims.len() && (#[trigger] claims@[j]).0 ==> claims@[j].1 <= tip);
    }
}

/// An excluded claim leaves nothing for the log to hold, so it cannot turn a sound tip into a fault.
fn an_excluded_claim_owes_nothing(owed: u64, claimed: u64) {
    let after = owed_tip(owed, false, claimed);
    assert(after == owed);
}

/// A replay takes the positions after the root one by one. Where it stands at the tip, it took each of them exactly once, and
/// no version went back.
fn a_replay_that_ends_at_the_tip_took_each_position_once(
    root: u64, version: u64, tip: u64, frames: &Vec<(bool, u64, u64)>,
)
    requires root <= tip,
{
    let mut through = root;
    let mut held = version;
    let mut i: usize = 0;
    while i < frames.len()
        invariant
            i <= frames.len(),
            root <= tip,
            through == root + i,
            through <= tip,
            version <= held,
            forall|j: int| 0 <= j < i ==> (#[trigger] frames@[j]).2 == root + j + 1,
        decreases frames.len() - i,
    {
        let (same_database, next, at) = frames[i];
        if !extends(same_database, held, next, through, at, tip) { return; }
        assert(same_database);
        through = at;
        held = next;
        i += 1;
    }
    if through == tip {
        assert(frames.len() == tip - root);
        assert(version <= held);
    }
}

} // verus!
