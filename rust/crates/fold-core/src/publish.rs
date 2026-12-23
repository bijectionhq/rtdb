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

/// How the table's latest `erase` stands to a publication at `at` that was planned at `base` over inputs admitted at
/// `admitted`, and that names the erase it masked in `witness`.
pub fn erase_standing(base: Version, erase: Version, at: Version, witness: Option<Version>, admitted: &[Version]) -> EraseStanding {
    let admitted: Vec<u64> = admitted.iter().map(|admitted| admitted.0).collect();
    publish_step::erase_standing(base.0, erase.0, at.0, witness.map(|witness| witness.0), &admitted)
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

pub use publish_step::{EraseStanding, input_available};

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
    fn a_publication_stands_only_where_it_masked_the_latest_erase() {
        let standing = |base, erase, at, witness: Option<u64>, admitted: &[u64]| {
            let admitted: Vec<_> = admitted.iter().copied().map(Version).collect();
            erase_standing(Version(base), Version(erase), Version(at), witness.map(Version), &admitted)
        };
        assert_eq!(standing(5, 4, 9, None, &[4, 7]), EraseStanding::Masked);
        assert_eq!(standing(5, 4, 9, None, &[4, 3, 2]), EraseStanding::Taints(1));
        assert_eq!(standing(5, 4, 9, Some(4), &[4, 3, 2]), EraseStanding::Masked);
        assert_eq!(standing(3, 4, 9, None, &[]), EraseStanding::FollowsPlan);
        assert_eq!(standing(3, 4, 9, Some(3), &[1]), EraseStanding::FollowsPlan);
        assert_eq!(standing(3, 4, 9, Some(4), &[1]), EraseStanding::Masked);
        assert_eq!(standing(5, 9, 9, Some(9), &[]), EraseStanding::FollowsPlan);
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
