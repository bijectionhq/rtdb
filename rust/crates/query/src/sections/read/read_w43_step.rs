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

pub(super) enum OrderedAccess<T> {
    Expiries(T),
    Declared,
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

// lean-link: served_page = RTDB.Read.PageLaws.orderedAccess
pub(super) open spec fn admits_ordered_access(allowed: bool, lifetime: bool, declared: bool) -> bool {
    allowed && (lifetime || declared)
}

}

/// An admitted lifetime range takes precedence over a declared index.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> admits_ordered_access(allowed, expiry is Some, declared),
    out == if !allowed { None } else {
        match expiry {
            Some(range) => Some(OrderedAccess::Expiries(range)),
            None => if declared { Some(OrderedAccess::<T>::Declared) } else { None },
        }
    },
))]
pub(super) fn ordered_access<T>(allowed: bool, expiry: Option<T>, declared: bool) -> Option<OrderedAccess<T>> {
    if !allowed { return None; }
    match expiry {
        Some(range) => Some(OrderedAccess::Expiries(range)),
        None if declared => Some(OrderedAccess::Declared),
        None => None,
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

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn lifetime_order_requires_access_and_precedes_declared_order() {
    assert!(ordered_access(false, Some(7), true).is_none());
    assert!(matches!(ordered_access(true, Some(7), true), Some(OrderedAccess::Expiries(7))));
    assert!(matches!(ordered_access::<u8>(true, None, true), Some(OrderedAccess::Declared)));
    assert!(ordered_access::<u8>(true, None, false).is_none());
}
