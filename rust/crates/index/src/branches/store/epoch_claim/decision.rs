#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum PriorClaim {
    Drop,
    Keep,
    Pending,
    WrongOwner,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out == PriorClaim::Drop) == (masked && ready),
    (out == PriorClaim::Keep) == (!masked && ready && owner_matches),
    (out == PriorClaim::Pending) == !ready,
    (out == PriorClaim::WrongOwner) == (!masked && ready && !owner_matches),
))]
pub(super) fn prior_claim(masked: bool, ready: bool, owner_matches: bool) -> PriorClaim {
    if !ready {
        PriorClaim::Pending
    } else if masked {
        PriorClaim::Drop
    } else if owner_matches {
        PriorClaim::Keep
    } else {
        PriorClaim::WrongOwner
    }
}
