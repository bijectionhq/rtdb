//! Which failure of the signer custody is definite.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the caller of the custody is told.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Told<D> {
    /// Storage denied the operation, and denies it again until the grant changes.
    Denied(D),
    /// The trust roots are unavailable for now.
    Unavailable,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn telling<D>(denial: Option<D>) -> Told<D> {
    match denial { Some(denial) => Told::Denied(denial), None => Told::Unavailable }
}
}

/// `denial` names the operation that storage denied, if the failure was a denial.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == telling(denial)))]
pub(super) fn told<D>(denial: Option<D>) -> Told<D> {
    match denial {
        Some(denial) => Told::Denied(denial),
        None => Told::Unavailable,
    }
}
