//! Expiry clocks and eligibility for spatial filtering and lifetime index order.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The clock for resolving point histories after shadowing, erasure and scope admission.
#[derive(Clone, Copy)]
pub enum RowTime {
    Cut,
    At(Timestamp),
    /// Only for system columns of expired, unswept rows.
    Stored,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn clock(time: RowTime, cut: Timestamp) -> Option<Timestamp> {
    match time {
        RowTime::Stored => None,
        RowTime::At(at) => Some(at),
        RowTime::Cut => Some(cut),
    }
}

pub(super) open spec fn spatial_candidate(shape: bool, reads_expiry: bool) -> bool {
    shape && !reads_expiry
}

pub(super) open spec fn expiry_candidate(
    expires: bool, ascending: bool, unstaged: bool, unit: bool, membership: bool, continued: bool,
) -> bool {
    expires && ascending && unstaged && !(unit || membership || continued)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == clock(time, cut)))]
pub(super) fn resolve(time: RowTime, cut: Timestamp) -> Option<Timestamp> {
    match time {
        RowTime::Cut => Some(cut),
        RowTime::At(at) => Some(at),
        RowTime::Stored => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == spatial_candidate(shape, reads_expiry)))]
pub(super) fn may_filter_spatial(shape: bool, reads_expiry: bool) -> bool {
    !reads_expiry && shape
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == expiry_candidate(expires, ascending, unstaged, unit, membership, continued),
))]
pub(super) fn may_order_expiry(
    expires: bool, ascending: bool, unstaged: bool, unit: bool, membership: bool, continued: bool,
) -> bool {
    expires && ascending && unstaged && !unit && !membership && !continued
}
