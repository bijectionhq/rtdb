//! Acceptance of the first matching plain put in the remaining replay stream.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn accepts(units_agree: Option<bool>) -> bool {
    units_agree == Some(true)
}

}

/// A missing image and an image carrying different units both refuse the record.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == accepts(units_agree),
))]
pub(super) fn accept_put(units_agree: Option<bool>) -> bool {
    matches!(units_agree, Some(true))
}
