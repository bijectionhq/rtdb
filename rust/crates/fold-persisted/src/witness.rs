//! Keeper bounds have already been widened at their source. A root
//! stores the folded lower bound exactly and reopening never widens it.

#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The already widened time bound used for expiry of receipts and pins.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct HeadWitness(pub Option<Timestamp>);

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for HeadWitness {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 is None,))]
    fn default() -> Self { Self(None) }
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn encoded(time: Option<Timestamp>) -> Option<i64> {
    match time {
        None => None,
        Some(t) => Some(t.0),
    }
}

// lean-link: witnessed_floor = RTDB.System.OpenedHead.raise
pub open spec fn combine(prior: Option<Timestamp>, lo: Timestamp) -> Option<Timestamp> {
    match prior {
        Some(prev) => if prev.0 >= lo.0 { prior } else { Some(lo) },
        None => Some(lo),
    }
}

/// `next` refuses every key that `held` refuses.
// lean-link: witnessed_floor = RTDB.Core.DecidedOnce.Covers
pub open spec fn covering(next: Option<Timestamp>, held: Option<Timestamp>) -> bool {
    held matches Some(h) ==> (next matches Some(n) && h.0 <= n.0)
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl HeadWitness {
    /// A frame supplies a safe lower bound. Keep the strongest such bound.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures final(self).0 == combine(old(self).0, lo),
    ))]
    pub(crate) fn witness(&mut self, lo: Timestamp) {
        if let Some(prior) = self.0 {
            if prior.0 >= lo.0 { return; }
        }
        self.0 = Some(lo);
    }

    /// Whether this bound is at least the one `held` folded.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == covering(self.0, held.0),
    ))]
    pub(crate) fn covers(&self, held: HeadWitness) -> bool {
        match (self.0, held.0) {
            (_, None) => true,
            (None, Some(_)) => false,
            (Some(next), Some(prior)) => prior.0 <= next.0,
        }
    }

    /// The bound a head replacing one that folded `held` must still fold. Compaction drops the receipt of a bounded key
    /// once a published root reaches its horizon, so a head that forgot the bound would decide such a key a second time.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is None <==> covering(self.0, held.0),
            out matches Some(lo) ==> held.0 == Some(lo) && combine(self.0, lo) == held.0,
    ))]
    pub(crate) fn owes(&self, held: HeadWitness) -> Option<Timestamp> {
        if self.covers(held) { None } else { held.0 }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == encoded(self.0),
    ))]
    pub(super) fn persisted(&self) -> Option<i64> {
        match self.0 {
            None => None,
            Some(t) => Some(t.0),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures encoded(out.0) == value,
))]
pub(super) fn reopened(value: Option<i64>) -> HeadWitness {
    HeadWitness(match value {
        None => None,
        Some(t) => Some(Timestamp(t)),
    })
}

/// The bound a birth passes on: the one its source `held`, raised to the keeper time `observed` at the birth. The child
/// inherits its source's receipts without those compaction dropped, so it refuses every key either bound refuses.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        covering(out, held),
        covering(out, observed),
        out == held || out == observed,
))]
pub fn inherited_bound(held: Option<Timestamp>, observed: Option<Timestamp>) -> Option<Timestamp> {
    let mut bound = HeadWitness(held);
    if let Some(lo) = observed { bound.witness(lo); }
    bound.0
}
