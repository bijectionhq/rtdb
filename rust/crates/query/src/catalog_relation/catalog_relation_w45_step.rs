//! Which index declaration a listing shows, and which one defines a stored artefact.
//!
//! `verification/verus/w45_c10_steps` mounts this file and `rust/crates/query` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn newer(held: u64, next: u64) -> bool { held < next }

/// A generation in a signed column. One beyond the column shows as its largest value.
pub(crate) open spec fn shown(generation: u64) -> int {
    if generation as int <= i64::MAX as int { generation as int } else { i64::MAX as int }
}

pub(crate) open spec fn defined_by(same_kind: bool, generation: u64, version: i64) -> bool {
    same_kind && generation as int == version as int
}

}

/// Whether the declaration of generation `next` takes the place of the one of `held`. The first of two equals stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> newer(held, next)))]
pub(crate) fn supersedes(held: u64, next: u64) -> bool {
    next > held
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == shown(generation)))]
pub(crate) fn shown_generation(generation: u64) -> i64 {
    if generation <= i64::MAX as u64 { generation as i64 } else { i64::MAX }
}

/// Whether a declaration defines an artefact of `version`. A generation that no artefact can state defines none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> defined_by(same_kind, generation, version)))]
pub(crate) fn defines(same_kind: bool, generation: u64, version: i64) -> bool {
    same_kind && generation <= i64::MAX as u64 && generation as i64 == version
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn the_first_declaration_of_the_newest_generation_is_shown() {
        assert!(supersedes(3, 4));
        assert!(!supersedes(4, 4) && !supersedes(4, 3));
    }

    #[test]
    fn a_generation_beyond_the_column_is_capped_and_defines_nothing() {
        assert_eq!(shown_generation(11), 11);
        assert_eq!(shown_generation(u64::MAX), i64::MAX);
        assert!(defines(true, 11, 11));
        assert!(!defines(false, 11, 11) && !defines(true, 12, 11));
        assert!(!defines(true, u64::MAX, -1) && !defines(true, 1 << 63, i64::MAX));
    }
}
