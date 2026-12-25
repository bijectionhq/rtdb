//! Which records above the last decision have to be looked at before the cut of that decision is named at the head.
//!
//! `verification/verus/unseen_records` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The versions through the head of which it is not known yet that they decide nothing.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Unseen {
    /// The decision or the root stands above the head, so the head holds no cut of its own.
    Above,
    /// There are none.
    Nothing,
    /// All from this version through the head.
    From { first: u64 },
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether the record at `version` is the last decision, below it, or in the root that this state opened from.
pub open spec fn is_answered(rooted: Option<u64>, decided: u64, version: u64) -> bool {
    version <= decided || (rooted is Some && version <= rooted->0)
}

}

/// `decided` is the version of the last decision and `rooted` the last one that the opened root answers for.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Above <==> decided > head || (rooted is Some && rooted->0 > head),
        out is Nothing ==> is_answered(rooted, decided, head),
        out matches Unseen::From { first } ==> first <= head
            && forall|version: u64| version <= head ==> (#[trigger] is_answered(rooted, decided, version) <==> version < first),
))]
pub(super) fn unseen(rooted: Option<u64>, decided: u64, head: u64) -> Unseen {
    let known = match rooted {
        Some(rooted) => if rooted > decided { rooted } else { decided },
        None => decided,
    };
    if known > head { return Unseen::Above; }
    if known == head { return Unseen::Nothing; }
    Unseen::From { first: known + 1 }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_record_above_the_decision_and_the_root_is_looked_at() {
        assert_eq!((unseen(None, 4, 7), unseen(Some(5), 4, 7), unseen(Some(3), 4, 7)),
            (Unseen::From { first: 5 }, Unseen::From { first: 6 }, Unseen::From { first: 5 }));
        assert_eq!((unseen(None, 7, 7), unseen(Some(7), 4, 7)), (Unseen::Nothing, Unseen::Nothing));
        assert_eq!((unseen(None, 8, 7), unseen(Some(8), 4, 7)), (Unseen::Above, Unseen::Above));
    }
}
