//! File time bounds shared by the wire codec and catalog pruning.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The least and the greatest of one time of some rows. Both are `None` where there is no row.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Extremes {
    pub least: Option<i64>,
    pub most: Option<i64>,
}

/// The extremes of each time of some rows.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RowTimes {
    pub valid_from: Extremes,
    pub valid_to: Extremes,
    pub system_from: Extremes,
}

#[allow(clippy::derivable_impls, reason = "Mounted proofs need the empty endpoints.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for Extremes {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.least is None, out.most is None))]
    fn default() -> Self { Self { least: None, most: None } }
}

#[allow(clippy::derivable_impls, reason = "Mounted proofs need the initial bounds on all three axes.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for RowTimes {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.valid_from.least is None, out.valid_from.most is None,
        out.valid_to.least is None, out.valid_to.most is None,
        out.system_from.least is None, out.system_from.most is None,
    ))]
    fn default() -> Self {
        let empty = Extremes::default();
        Self { valid_from: empty, valid_to: empty, system_from: empty }
    }
}

#[cfg(verus_keep_ghost)]
verus! {

impl Extremes {
    /// A row of this time is within the extremes.
    pub open spec fn encloses(self, time: i64) -> bool {
        &&& self.least matches Some(least) && least <= time
        &&& self.most matches Some(most) && time <= most
    }

    /// These are the extremes of the rows of `left` and of `right` together.
    pub open spec fn joins(self, left: Self, right: Self) -> bool {
        &&& forall|time: i64| #[trigger] left.encloses(time) ==> self.encloses(time)
        &&& forall|time: i64| #[trigger] right.encloses(time) ==> self.encloses(time)
        &&& self.least == left.least || self.least == right.least
        &&& self.most == left.most || self.most == right.most
        &&& left.least matches Some(low) ==> (self.least matches Some(at) && at <= low)
        &&& right.least matches Some(low) ==> (self.least matches Some(at) && at <= low)
        &&& left.most matches Some(high) ==> (self.most matches Some(at) && at >= high)
        &&& right.most matches Some(high) ==> (self.most matches Some(at) && at >= high)
    }
}

}

/// The extremes of two sets of rows together.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.joins(left, right)))]
fn joined(left: Extremes, right: Extremes) -> Extremes {
    let least = match (left.least, right.least) {
        (Some(left), Some(right)) => Some(if left <= right { left } else { right }),
        (Some(left), None) => Some(left),
        (None, right) => right,
    };
    let most = match (left.most, right.most) {
        (Some(left), Some(right)) => Some(if left >= right { left } else { right }),
        (Some(left), None) => Some(left),
        (None, right) => right,
    };
    Extremes { least, most }
}

/// The times of two sets of rows together.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.valid_from.joins(left.valid_from, right.valid_from), out.valid_to.joins(left.valid_to, right.valid_to),
    out.system_from.joins(left.system_from, right.system_from),
))]
pub fn merged(left: RowTimes, right: RowTimes) -> RowTimes {
    RowTimes {
        valid_from: joined(left.valid_from, right.valid_from), valid_to: joined(left.valid_to, right.valid_to),
        system_from: joined(left.system_from, right.system_from),
    }
}

#[cfg(test)]
#[test]
fn empty_file_times_are_an_identity_even_for_partial_bounds() {
    let empty = RowTimes::default();
    let absent = Extremes { least: None, most: None };
    assert_eq!(empty, RowTimes { valid_from: absent, valid_to: absent, system_from: absent });
    let times = RowTimes {
        valid_from: Extremes { least: Some(4), most: None },
        valid_to: Extremes { least: None, most: Some(9) },
        system_from: Extremes { least: Some(-7), most: Some(-2) },
    };
    assert_eq!(merged(empty, times), times);
    assert_eq!(merged(times, empty), times);
}

#[cfg(test)]
#[test]
fn complementary_endpoints_merge_in_both_orders_without_crossing_axes() {
    let low = Extremes { least: Some(-7), most: None };
    let high = Extremes { least: None, most: Some(5) };
    let empty = Extremes::default();
    let left = RowTimes { valid_from: low, valid_to: empty, system_from: high };
    let right = RowTimes { valid_from: high, valid_to: low, system_from: empty };
    let both = RowTimes {
        valid_from: Extremes { least: Some(-7), most: Some(5) },
        valid_to: low,
        system_from: high,
    };
    assert_eq!(merged(left, right), both);
    assert_eq!(merged(right, left), both);
    assert_eq!(merged(both, both), both);
}
