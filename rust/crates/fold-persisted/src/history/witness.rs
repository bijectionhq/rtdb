//! Keeper bounds have already been widened at their source. A root
//! stores the folded lower bound exactly and reopening never widens it.

#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The already widened time bound used for expiry of receipts and pins.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Default, PartialEq, Eq))]
pub struct HeadWitness(pub Option<Timestamp>);

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn encoded(time: Option<Timestamp>) -> Option<i64> {
    match time {
        None => None,
        Some(t) => Some(t.0),
    }
}

pub(super) open spec fn combine(prior: Option<Timestamp>, lo: Timestamp) -> Option<Timestamp> {
    match prior {
        Some(prev) if prev.0 >= lo.0 => prior,
        _ => Some(lo),
    }
}

} // verus!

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
