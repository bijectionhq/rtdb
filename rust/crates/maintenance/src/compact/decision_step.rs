#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Disposition {
    MarkerBelow,
    Masked,
    Invisible,
    Current,
    RouteAt(i64),
}

#[cfg(verus_keep_ghost)]
verus! {
    // lean-link: compaction_step = RTDB.Repr.Merge.markerWithinFloor
    pub open spec fn marker_may_elide(pos: nat, bound: nat) -> bool {
        pos <= bound
    }
}

/// `prune_through` is a bound already authorized by the table floor and complete input coverage.
/// `visible_recency` is absent for an empty visible region, and `i64::MAX` denotes an unbounded region.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        erase ==> (out == Disposition::MarkerBelow <==>
            prune_through is Some && marker_may_elide(position as nat, prune_through->Some_0 as nat)),
        erase && out != Disposition::MarkerBelow ==> out == Disposition::Current,
        !erase && masked ==> out == Disposition::Masked,
        !erase && !masked && visible_recency is None ==> out == Disposition::Invisible,
        !erase && !masked && visible_recency is Some && visible_recency->Some_0 == i64::MAX ==> out == Disposition::Current,
        !erase && !masked && visible_recency is Some && visible_recency->Some_0 < i64::MAX ==>
            out == Disposition::RouteAt(visible_recency->Some_0),
))]
pub fn emission(
    erase: bool,
    position: u64,
    prune_through: Option<u64>,
    masked: bool,
    visible_recency: Option<i64>,
) -> Disposition {
    if erase {
        if let Some(bound) = prune_through {
            if position <= bound {
                return Disposition::MarkerBelow;
            }
        }
        return Disposition::Current;
    }
    if masked {
        return Disposition::Masked;
    }
    match visible_recency {
        None => Disposition::Invisible,
        Some(i64::MAX) => Disposition::Current,
        Some(recency) => Disposition::RouteAt(recency),
    }
}

#[cfg(test)]
mod differential;

#[cfg(test)]
mod stream;
