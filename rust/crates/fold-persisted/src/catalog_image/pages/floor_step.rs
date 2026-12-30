//! Every move of a catalog's history floor.
//!
//! The floor is the first time from which the files of the catalog hold every version. A merge drops what ended before it,
//! so a floor that fell would serve a history with versions missing. An image records the floor of its cut. Between two
//! images a later floor stands beside the recorded one, and the next image records it.
//!
//! The Verus area `compaction_step` mounts this file. Its law `no_rewrite_dropped_from_the_floor_on` says what a history
//! has from it.

#![allow(unexpected_cfgs)]

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The history floor of a catalog, in microseconds. Only a rise and an image change it.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Serialize, Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub(super) struct CatalogFloor {
    /// The floor that the last image records; `None` before any.
    recorded: Option<i64>,
    /// The floor raised since that image. The bytes of the image do not hold it.
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(skip))]
    raised: Option<i64>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn later(left: i64, right: i64) -> i64 { if left < right { right } else { left } }

impl CatalogFloor {
    pub closed spec fn initial(&self) -> bool { self.recorded is None && self.raised is None }

    /// The one raised since the image, else the one the image records, else the first time.
    pub closed spec fn time(&self) -> i64 {
        match self.raised {
            Some(at) => at,
            None => match self.recorded { Some(at) => at, None => i64::MIN },
        }
    }

    /// The image records the whole floor.
    pub closed spec fn on_page(&self) -> bool { self.raised is None }
}

}

#[allow(clippy::derivable_impls, reason = "Verus needs the postcondition on the initial floor.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for CatalogFloor {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.initial(), out.time() == i64::MIN, out.on_page(),
    ))]
    fn default() -> Self {
        Self { recorded: None, raised: None }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CatalogFloor {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.time()))]
    pub(super) fn at(&self) -> i64 {
        match self.raised {
            Some(at) => at,
            None => match self.recorded { Some(at) => at, None => i64::MIN },
        }
    }

    /// Whether an image made now holds the whole floor.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.on_page()))]
    pub(super) fn is_recorded(&self) -> bool { self.raised.is_none() }

    /// The floor rises to `time`, or stays.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).time() == later(old(self).time(), time),
        time <= old(self).time() ==> *final(self) == *old(self),
    ))]
    pub(super) fn raise(&mut self, time: i64) {
        if time > self.at() { self.raised = Some(time); }
    }

    /// The next image records the same floor, with nothing left beside it.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures final(self).time() == old(self).time(), final(self).on_page()))]
    pub(super) fn record(&mut self) {
        if self.raised.is_some() { self.recorded = self.raised; }
        self.raised = None;
    }
}

/// Where a root asks the floor to rise: to the start of the window, and no further than the oldest pin.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= start, pin is Some ==> out <= pin->Some_0, out == start || pin == Some(out),
))]
pub(super) fn trailing(start: i64, pin: Option<i64>) -> i64 {
    match pin {
        Some(at) => if at < start { at } else { start },
        None => start,
    }
}
