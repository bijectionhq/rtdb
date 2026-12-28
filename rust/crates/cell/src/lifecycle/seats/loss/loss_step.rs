//! A loss is bound to the standing revision and the recorded birth terms.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the head still stands at the version over which the loss is judged.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> found == expected))]
pub(super) fn holds_version(found: u64, expected: u64) -> bool {
    found == expected
}

/// Whether a birth root carries the terms of the birth record. `same` compares the two, and is `None` for a root without terms.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same == Some(true)))]
pub(super) fn terms_stand(same: Option<bool>) -> bool {
    match same {
        Some(same) => same,
        None => false,
    }
}
