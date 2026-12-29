//! Whether the time bounds of a page enclose the times of its rows.
//!
//! A read passes over a page whose bounds exclude what it looks for, so a time outside its bounds is a row that vanishes.
//! The summary of a page stores the bounds as floating-point seconds, and a reader widens them again. Nothing here speaks of
//! floating point. The writer reads its bounds as a reader does and asks [`enclosed`] for the times of the page, and a page
//! that fails is not written. A page that an earlier build wrote was not asked, so a rewrite asks [`LeafTimes::hold`] of each
//! row that it reads. The Verus area `page_instants` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;

use crate::trie::reach_step::Extent;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `time` lies within the bounds that are known.
pub open spec fn within(least: Option<Timestamp>, most: Option<Timestamp>, time: i64) -> bool {
    &&& match least { Some(least) => least.0 <= time, None => true }
    &&& match most { Some(most) => time <= most.0, None => true }
}

impl LeafTimes {
    /// The bounds enclose a row of these times.
    pub open spec fn encloses(self, valid_from: i64, valid_to: i64, system_from: i64) -> bool {
        &&& within(self.least_valid_from, None, valid_from)
        &&& within(None, self.most_valid_to, valid_to)
        &&& within(self.least_system_from, self.most_system_from, system_from)
    }
}

}

/// The bounds that the statistics of a leaf keep of the times of its rows, as a reader finds them. None where they keep none.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct LeafTimes {
    pub least_valid_from: Option<Timestamp>,
    pub most_valid_to: Option<Timestamp>,
    pub least_system_from: Option<Timestamp>,
    pub most_system_from: Option<Timestamp>,
}

#[allow(clippy::derivable_impls, reason = "Mounted proofs need the absence of every page bound.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for LeafTimes {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.least_valid_from is None, out.most_valid_to is None,
        out.least_system_from is None, out.most_system_from is None,
    ))]
    fn default() -> Self {
        Self { least_valid_from: None, most_valid_to: None, least_system_from: None, most_system_from: None }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LeafTimes {
    /// Whether the bounds enclose a row of these times. A read can pass over a row that they do not enclose.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.encloses(valid_from.0, valid_to.0, system_from.0),
    ))]
    pub fn hold(&self, valid_from: Timestamp, valid_to: Timestamp, system_from: Timestamp) -> bool {
        let starts = match self.least_valid_from { Some(least) => least.0 <= valid_from.0, None => true };
        let ends = match self.most_valid_to { Some(most) => valid_to.0 <= most.0, None => true };
        let after = match self.least_system_from { Some(least) => least.0 <= system_from.0, None => true };
        let before = match self.most_system_from { Some(most) => system_from.0 <= most.0, None => true };
        starts && ends && after && before
    }

    /// The valid time of the rows, from the least start up to the greatest end. A page that misses one of the two has none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(span) ==> forall|valid_from: i64, valid_to: i64, system_from: i64|
            #[trigger] self.encloses(valid_from, valid_to, system_from) ==> span.0.0 <= valid_from && valid_to <= span.1.0,
    ))]
    pub fn valid(&self) -> Option<(Timestamp, Timestamp)> {
        match (self.least_valid_from, self.most_valid_to) {
            (Some(from), Some(to)) => Some((from, to)),
            _ => None,
        }
    }

    /// The bounds that a scan passes the page over by. A page that misses one of them has none, and is read.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(extent) ==> forall|valid_from: i64, valid_to: i64, system_from: i64|
            #[trigger] self.encloses(valid_from, valid_to, system_from) ==> extent.valid.0 <= valid_from
                && valid_to <= extent.valid.1 && extent.system.0 <= system_from <= extent.system.1,
    ))]
    pub(crate) fn extent(&self) -> Option<Extent> {
        match (self.least_valid_from, self.most_valid_to, self.least_system_from, self.most_system_from) {
            (Some(from), Some(to), Some(least), Some(most)) => Some(Extent { valid: (from.0, to.0), system: (least.0, most.0) }),
            _ => None,
        }
    }
}

/// The least and the greatest of `times`, or none where there is no time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        None => times@.len() == 0,
        Some((least, most)) => {
            &&& forall|i: int| 0 <= i < times@.len() ==> least <= #[trigger] times@[i] <= most
            &&& exists|i: int| 0 <= i < times@.len() && #[trigger] times@[i] == least
            &&& exists|i: int| 0 <= i < times@.len() && #[trigger] times@[i] == most
        }
    },
))]
pub(crate) fn extremes(times: &[i64]) -> Option<(i64, i64)> {
    if times.is_empty() { return None; }
    let mut least = times[0];
    let mut most = times[0];
    let mut next = 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= next <= times@.len(),
            forall|i: int| 0 <= i < next ==> least <= #[trigger] times@[i] <= most,
            exists|i: int| 0 <= i < next && #[trigger] times@[i] == least,
            exists|i: int| 0 <= i < next && #[trigger] times@[i] == most,
        decreases times@.len() - next,
    ))]
    while next < times.len() {
        let time = times[next];
        if time < least { least = time; }
        if most < time { most = time; }
        next += 1;
    }
    Some((least, most))
}

/// Whether every one of `times` lies within the bounds that are known.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == forall|i: int| 0 <= i < times@.len() ==> within(least, most, #[trigger] times@[i]),
))]
pub(crate) fn enclosed(least: Option<Timestamp>, most: Option<Timestamp>, times: &[i64]) -> bool {
    let Some((first, last)) = extremes(times) else { return true; };
    let above = match least { Some(least) => least.0 <= first, None => true };
    let below = match most { Some(most) => last <= most.0, None => true };
    above && below
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_bounds_of_a_leaf_hold_a_row_only_where_each_of_them_does() {
        let bound = |time| Some(Timestamp(time));
        let times = LeafTimes { least_valid_from: bound(2), most_valid_to: bound(9), least_system_from: bound(4), most_system_from: bound(6) };
        let hold = |times: LeafTimes, from, to, system| times.hold(Timestamp(from), Timestamp(to), Timestamp(system));
        assert!(hold(times, 2, 9, 4) && hold(times, 3, 5, 6));
        for (from, to, system) in [(1, 9, 5), (2, 10, 5), (2, 9, 3), (2, 9, 7)] { assert!(!hold(times, from, to, system)); }
        let unknown = LeafTimes::default();
        assert!(hold(unknown, i64::MIN, i64::MAX, i64::MIN));
        assert!(hold(unknown, i64::MIN, i64::MAX, 0));
        assert!(hold(unknown, i64::MIN, i64::MAX, i64::MAX));
        assert!(unknown.valid().is_none());
        assert!(unknown.extent().is_none());
    }

    #[test]
    fn a_page_has_an_extent_only_where_every_bound_is_known() {
        let bound = |time| Some(Timestamp(time));
        let times = LeafTimes { least_valid_from: bound(2), most_valid_to: bound(9), least_system_from: bound(4), most_system_from: bound(6) };
        let extent = times.extent().unwrap();
        assert_eq!((extent.valid, extent.system), ((2, 9), (4, 6)));
        for times in [
            LeafTimes { least_valid_from: None, ..times }, LeafTimes { most_valid_to: None, ..times },
            LeafTimes { least_system_from: None, ..times }, LeafTimes { most_system_from: None, ..times },
        ] {
            assert!(times.extent().is_none());
        }
    }

    #[test]
    fn bounds_enclose_a_page_only_where_they_hold_its_extremes() {
        let times = [3, -7, i64::MAX, 0];
        assert_eq!(extremes(&times), Some((-7, i64::MAX)));
        assert_eq!(extremes(&[]), None);
        let bound = |time| Some(Timestamp(time));
        assert!(enclosed(bound(-7), bound(i64::MAX), &times));
        assert!(enclosed(None, None, &times));
        assert!(enclosed(bound(1), bound(0), &[]));
        assert!(!enclosed(bound(-6), None, &times));
        assert!(!enclosed(None, bound(i64::MAX - 1), &times));
    }
}
