//! What the part of a stored version means for the labels of a batch, and which versions are of the table of today.
//!
//! [`crate::ended_label_step`] decides the part. `verification/verus/w27_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::ended_label_step::Part;

#[cfg(verus_keep_ghost)]
verus! {

/// Where a table began. One without a definition began with the database.
pub(super) open spec fn began(defined: Option<u64>) -> u64 {
    match defined { Some(generation) => generation, None => 0 }
}

}

/// Whether a table ever had a column of labels.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> columns > 0))]
pub(super) fn has_columns(columns: usize) -> bool { columns != 0 }

/// Where the table of today began, so that a version of an earlier one is told apart.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == began(defined)))]
pub(super) fn generation_of(defined: Option<u64>) -> u64 {
    match defined {
        Some(generation) => generation,
        None => 0,
    }
}

/// Whether a version hides the older ones at its valid time, with a label or without one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(part is Out)))]
pub(super) fn takes_place(part: Part) -> bool {
    match part {
        Part::Covers | Part::Labels => true,
        Part::Out => false,
    }
}

/// Whether the label of a version is named.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> part is Labels))]
pub(super) fn gives_label(part: Part) -> bool {
    match part {
        Part::Labels => true,
        Part::Covers | Part::Out => false,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_version_without_a_label_still_hides_older_ones() {
        assert!(takes_place(Part::Covers) && !gives_label(Part::Covers));
        assert!(takes_place(Part::Labels) && gives_label(Part::Labels));
        assert!(!takes_place(Part::Out) && !gives_label(Part::Out));
    }

    #[test]
    fn a_table_without_a_definition_began_with_the_database() {
        assert_eq!((generation_of(None), generation_of(Some(7))), (0, 7));
        assert!(!has_columns(0) && has_columns(1));
    }
}
