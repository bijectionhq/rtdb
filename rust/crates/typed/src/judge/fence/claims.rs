//! Whether every fence claim of a submission stands.
//!
//! A claim says that its caller holds a fence at a value. It stands only while the ledger is enrolled, the lineage is confirmed
//! in this incarnation and the fence is still at that value. The Verus area is `fence_claims`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One claim, with what the predecessor says of its fence.
#[derive(Clone, Copy)]
pub struct Observed {
    pub enrolled: bool,
    pub confirmed: bool,
    /// The value that the fence is at. An absent or a sealed fence is at none.
    pub current: Option<u64>,
    pub claimed: u64,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Refused {
    Unenrolled,
    Unconfirmed,
    Fenced,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn stands(claim: Observed) -> bool {
    claim.enrolled && claim.confirmed && claim.current == Some(claim.claimed)
}

pub open spec fn refused(claim: Observed, why: Refused) -> bool {
    match why {
        Refused::Unenrolled => !claim.enrolled,
        Refused::Unconfirmed => claim.enrolled && !claim.confirmed,
        Refused::Fenced => claim.enrolled && claim.confirmed && claim.current != Some(claim.claimed),
    }
}

/// `out` is the first claim that does not stand, or none where all of them stand.
pub open spec fn judged_round(claims: Seq<Observed>, out: Option<(usize, Refused)>) -> bool {
    match out {
        None => forall|i: int| 0 <= i < claims.len() ==> stands(#[trigger] claims[i]),
        Some((at, why)) => {
            &&& at < claims.len()
            &&& refused(claims[at as int], why)
            &&& forall|i: int| 0 <= i < at ==> stands(#[trigger] claims[i])
        },
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    None => stands(claim),
    Some(why) => refused(claim, why),
}))]
fn judged(claim: Observed) -> Option<Refused> {
    if !claim.enrolled { return Some(Refused::Unenrolled); }
    if !claim.confirmed { return Some(Refused::Unconfirmed); }
    match claim.current {
        Some(current) => if current == claim.claimed { None } else { Some(Refused::Fenced) },
        None => Some(Refused::Fenced),
    }
}

/// The first claim that does not stand, and why.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures judged_round(claims@, out)))]
pub fn first_refused(claims: &[Observed]) -> Option<(usize, Refused)> {
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant next <= claims@.len(), forall|i: int| 0 <= i < next ==> stands(#[trigger] claims@[i]),
        decreases claims@.len() - next,
    ))]
    while next < claims.len() {
        if let Some(why) = judged(claims[next]) { return Some((next, why)); }
        next += 1;
    }
    None
}
