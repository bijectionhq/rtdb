//! The least and the greatest times of the rows of a file. A read passes over a file whose times exclude what it looks for,
//! so a time that takes the place of another one hides rows.
//!
//! The six numbers of a stored summary are taken apart here and nowhere else into three pairs, each of one time.
//! `verification/verus/told` proves it against the declaration of the message.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

use crate::trie::proto::TemporalMetadata;

/// The least and the greatest of one time of some rows. Both are `None` where there is no row.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Default, PartialEq, Eq))]
pub struct Extremes {
    pub least: Option<i64>,
    pub most: Option<i64>,
}

/// The extremes of each time of some rows.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Default, PartialEq, Eq))]
pub struct RowTimes {
    pub valid_from: Extremes,
    pub valid_to: Extremes,
    pub system_from: Extremes,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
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
    }
}

}

/// The extremes of two sets of rows together.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out.joins(left, right)))]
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
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.valid_from.joins(left.valid_from, right.valid_from), out.valid_to.joins(left.valid_to, right.valid_to),
    out.system_from.joins(left.system_from, right.system_from),
))]
pub fn merged(left: RowTimes, right: RowTimes) -> RowTimes {
    RowTimes {
        valid_from: joined(left.valid_from, right.valid_from), valid_to: joined(left.valid_to, right.valid_to),
        system_from: joined(left.system_from, right.system_from),
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.valid_from.least == wire.min_valid_from, out.valid_from.most == wire.max_valid_from,
    out.valid_to.least == wire.min_valid_to, out.valid_to.most == wire.max_valid_to,
    out.system_from.least == wire.min_system_from, out.system_from.most == wire.max_system_from,
))]
pub fn row_times(wire: &TemporalMetadata) -> RowTimes {
    let TemporalMetadata { min_valid_from, max_valid_from, min_valid_to, max_valid_to, min_system_from, max_system_from } = wire;
    RowTimes {
        valid_from: Extremes { least: *min_valid_from, most: *max_valid_from },
        valid_to: Extremes { least: *min_valid_to, most: *max_valid_to },
        system_from: Extremes { least: *min_system_from, most: *max_system_from },
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.min_valid_from == times.valid_from.least, out.max_valid_from == times.valid_from.most,
    out.min_valid_to == times.valid_to.least, out.max_valid_to == times.valid_to.most,
    out.min_system_from == times.system_from.least, out.max_system_from == times.system_from.most,
))]
pub fn row_times_message(times: RowTimes) -> TemporalMetadata {
    let RowTimes { valid_from, valid_to, system_from } = times;
    TemporalMetadata {
        min_valid_from: valid_from.least, max_valid_from: valid_from.most, min_valid_to: valid_to.least, max_valid_to: valid_to.most,
        min_system_from: system_from.least, max_system_from: system_from.most,
    }
}
