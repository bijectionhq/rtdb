//! Once a retired anchor has decoded, trailing bytes take precedence over the layout refusal.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum AnchorFault { Retired, TrailingBytes }

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn trailing(remaining: usize) -> bool {
    remaining > 0
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is TrailingBytes <==> trailing(remaining),
        out is Retired <==> remaining == 0,
))]
pub(super) fn anchor_fault(remaining: usize) -> AnchorFault {
    if remaining == 0 { AnchorFault::Retired } else { AnchorFault::TrailingBytes }
}
