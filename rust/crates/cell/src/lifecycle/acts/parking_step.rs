//! Parking eligibility, failure cleanup and the versions of a parked seal.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn selected(held: Option<bool>) -> bool { held == Some(true) }

pub open spec fn claimed(left: bool) -> bool { !left }

pub open spec fn served(unserved: bool) -> bool { !unserved }

pub open spec fn relinquish(recheck: Option<bool>) -> bool { recheck == Some(true) }

pub open spec fn may_read(quarantined: bool) -> bool { !quarantined }

pub open spec fn may_derive(ended: bool) -> bool { !ended }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> selected(held),
))]
pub(crate) fn same_seat(held: Option<bool>) -> bool {
    matches!(held, Some(true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> claimed(left),
))]
pub(crate) fn skip_claimed(left: bool) -> bool {
    !left
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> served(unserved),
))]
pub(crate) fn skip_served(unserved: bool) -> bool {
    !unserved
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ((*parked) is Err),
))]
pub(crate) fn recheck_on_failure<T, E>(parked: &Result<T, E>) -> bool {
    parked.is_err()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> relinquish(recheck),
))]
pub(crate) fn release(recheck: Option<bool>) -> bool {
    matches!(recheck, Some(true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> may_read(quarantined),
))]
pub(crate) fn read_head(quarantined: bool) -> bool {
    !quarantined
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> may_derive(ended),
))]
pub(crate) fn derive_park(ended: bool) -> bool {
    !ended
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires version < u64::MAX,
    ensures out.0 == version, out.1 == version + 1,
))]
pub(crate) fn seal_versions(version: u64) -> (u64, u64) {
    (version, version + 1)
}
