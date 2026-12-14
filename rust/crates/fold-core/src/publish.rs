//! The catalog publication decisions over typed versions.
//!
//! Every coordinate a catalog decision compares is a [`Version`]: the catalog folds each event at its record's version
//! under the stream map. The verified kernels in `publish_step` decide over the bare numbers Verus reasons about; this
//! module is their only entry point, so a log position cannot reach them without an explicit conversion at the caller.

use rtdb_value::coord::Version;

use crate::publish_step;

/// A flush's tail `(lower, upper]` attaches to the table's flushed prefix and ends before the record at `at`.
pub fn attaches_tail(flushed: Version, lower: Version, upper: Version, at: Version) -> bool {
    publish_step::attaches_tail(flushed.0, lower.0, upper.0, at.0)
}

/// An erase between the planning cut `base` and `at` that the publication's `absorbed` witness does not cover.
pub fn erase_since_plan(base: Version, erase: Version, at: Version, absorbed: Option<Version>) -> bool {
    publish_step::erase_since_plan(base.0, erase.0, at.0, absorbed.map(|absorbed| absorbed.0))
}

/// An input admitted at `admitted` predates `erase`, or the publication witnesses exactly that erase.
pub fn erase_witness_covers_input(admitted: Version, erase: Version, witness: Option<Version>) -> bool {
    publish_step::erase_witness_covers_input(admitted.0, erase.0, witness.map(|witness| witness.0))
}

/// The erase's catalog event folds at its own transaction record, at or after the catalog's position.
pub fn accepts_erase_position(catalog: Version, applying: Version, erase: Version) -> bool {
    publish_step::accepts_erase_position(catalog.0, applying.0, erase.0)
}

/// Markers below `bound` close only when the table's floor and flushed prefix both reach it.
pub fn can_close_below(bound: Version, floor: Version, flushed: Version) -> bool {
    publish_step::can_close_below(bound.0, floor.0, flushed.0)
}

/// A file's life `[open, close)` contains `cut`.
pub fn covers_cut(open: Version, close: Option<Version>, cut: Version) -> bool {
    publish_step::covers_cut(open.0, close.map(|close| close.0), cut.0)
}

pub use publish_step::input_available;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_life_contains_its_opening_version_and_not_its_removal() {
        assert!(covers_cut(Version(3), Some(Version(5)), Version(3)));
        assert!(!covers_cut(Version(3), Some(Version(5)), Version(5)));
        assert!(covers_cut(Version(3), None, Version(u64::MAX)));
    }

    #[test]
    fn an_erase_folds_only_at_its_own_record() {
        assert!(accepts_erase_position(Version(4), Version(6), Version(6)));
        assert!(!accepts_erase_position(Version(4), Version(7), Version(6)));
    }

    #[test]
    fn a_tail_attaches_only_to_the_flushed_prefix() {
        assert!(attaches_tail(Version(4), Version(4), Version(9), Version(10)));
        assert!(!attaches_tail(Version(3), Version(4), Version(9), Version(10)));
    }
}
