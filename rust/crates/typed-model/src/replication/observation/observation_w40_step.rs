//! Which page of a predecessor's units a custodian may answer, and whose birth a signed cut is of.
//!
//! `verification/verus/w40_c05_steps` mounts this file and `rust/crates/typed-model` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// Every page but the last is full, and only the first may be empty.
pub(super) open spec fn paged(units: usize, full: usize, terminal: bool, ordinal: u64) -> bool {
    units <= full && (units < full ==> terminal) && (units == 0 ==> ordinal == 0)
}
}

/// Whether a page has the size that its place in the manifest asks for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> paged(units, full, terminal, ordinal)))]
pub(super) fn is_page(units: usize, full: usize, terminal: bool, ordinal: u64) -> bool {
    units <= full && (terminal || units == full) && (units != 0 || ordinal == 0)
}

/// Whether the units of a page are those of its basis: each is in the scope, and the basis lists none beside them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (listed_apart || !in_scope)))]
pub(super) fn is_of_scope(listed_apart: bool, in_scope: bool) -> bool {
    !listed_apart && in_scope
}

/// Whether an answer about one page is of the head's own database, from a basis that the head has reached.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!same_database || position > head)))]
pub(super) fn is_reached(same_database: bool, position: u64, head: u64) -> bool {
    same_database && position <= head
}

/// Whether a predecessor is of the birth that signed: the same writer and the same incarnation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!same_writer || !same_incarnation)))]
pub(super) fn is_of_birth(same_writer: bool, same_incarnation: bool) -> bool {
    same_writer && same_incarnation
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_the_last_page_is_short_and_only_the_first_is_empty() {
        assert!(is_page(4, 4, false, 3) && is_page(1, 4, true, 3) && is_page(0, 4, true, 0));
        assert!(!is_page(5, 4, true, 0) && !is_page(1, 4, false, 0) && !is_page(0, 4, true, 1));
    }
}
