//! Which extensions an attachment answers for.
//!
//! `verification/verus/w41_c03_steps` mounts this file, and `rust/crates/attachment` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a restricted birth stated, or `nothing` for an attachment whose birth stated none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    stated matches Some(held) ==> out == held,
    stated is None ==> out == nothing,
))]
pub(super) fn stated_or_nothing<'a, T>(stated: Option<&'a T>, nothing: &'a T) -> &'a T {
    match stated {
        Some(held) => held,
        None => nothing,
    }
}
