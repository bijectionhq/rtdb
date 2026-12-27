//! Which binding reference the refusal of a Stage names.
//!
//! `verification/verus/w36_c07_steps` mounts this file and `rust/crates/tx` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A number of the context is an ordinal only when it is one of 32 bits. It is never cut to fit.
pub open spec fn narrowed(stated: u64) -> Option<u32> {
    if stated <= u32::MAX { Some(stated as u32) } else { None }
}

/// Both ordinals of a refusal that names a closed unit. One of them alone names no reference.
pub open spec fn named(erased: bool, mutation: Option<u32>, binding: Option<u32>) -> Option<(u32, u32)> {
    if erased && mutation is Some && binding is Some { Some((mutation->0, binding->0)) } else { None }
}

}

/// The ordinal that a refusal states as a wider number.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == narrowed(stated)))]
pub(crate) fn ordinal(stated: u64) -> Option<u32> {
    if stated <= u32::MAX as u64 { Some(stated as u32) } else { None }
}

/// The mutation and the binding reference that a refusal names. The refusal of a unit that a row carries names none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == named(erased, mutation, binding)))]
pub(crate) fn reference(erased: bool, mutation: Option<u32>, binding: Option<u32>) -> Option<(u32, u32)> {
    match (mutation, binding) {
        (Some(mutation), Some(binding)) => if erased { Some((mutation, binding)) } else { None },
        _ => None,
    }
}
