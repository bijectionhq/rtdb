//! What the birth record under a planned id says to the commission of a founder.
//!
//! `verification/verus/w34_c10_steps` mounts this file and `rust/crates/cell` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A birth record stands under the id and answers `said`. An id without a record answers nothing.
pub open spec fn record_says(answer: Option<bool>, said: bool) -> bool {
    answer matches Some(given) && given == said
}

}

/// Whether the id belongs to a member of a family, which takes its authority from its founder. `inherits` is `None` where no
/// birth record stands under the id.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> record_says(inherits, true)))]
pub(super) fn is_family_member(inherits: Option<bool>) -> bool {
    match inherits {
        Some(inherits) => inherits,
        None => false,
    }
}

/// Whether the birth record under the id of a genesis database is of another birth. `matches` is `None` where no birth record
/// stands under the id, which is the state that the first create finds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> record_says(matches, false)))]
pub(super) fn conflicts_with_birth(matches: Option<bool>) -> bool {
    match matches {
        Some(matches) => !matches,
        None => false,
    }
}
