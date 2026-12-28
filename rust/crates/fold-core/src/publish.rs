//! The catalog publication decisions over typed versions.
//!
//! Every coordinate a catalog decision compares is a [`Version`]: the catalog folds each event at its record's version
//! under the stream map. `publish_rule` judges a whole publication. The steps in `publish_step` decide over bare numbers, and
//! nothing outside this crate reaches them, so a log position gets there only by an explicit conversion at the caller.

use rtdb_storage_encoding::coord::Version;

use crate::publish_step;

/// The erase's catalog event folds at its own transaction record, at or after the catalog's position.
pub fn accepts_erase_position(catalog: Version, applying: Version, erase: Version) -> bool {
    publish_step::accepts_erase_position(catalog.0, applying.0, erase.0)
}

/// A file's life `[open, close)` contains `cut`.
pub fn covers_cut(open: Version, close: Option<Version>, cut: Version) -> bool {
    publish_step::covers_cut(open.0, close.map(|close| close.0), cut.0)
}

pub use crate::forget_rule::{ended_lives, forgotten_through};
pub use crate::publish_rule::{
    Claim, Extended, Lifetime, Named, Plan, Table, Verdict, first_version, judge_derived, judge_files, judge_successor,
};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::publish_step::{EraseStanding, attaches_tail};

    #[test]
    fn a_life_contains_its_opening_version_and_not_its_removal() {
        assert!(covers_cut(Version(3), Some(Version(5)), Version(3)));
        assert!(!covers_cut(Version(3), Some(Version(5)), Version(5)));
        assert!(covers_cut(Version(3), None, Version(u64::MAX)));
    }

    #[test]
    fn a_publication_stands_only_where_it_masked_the_latest_erase() {
        let standing = |base, erase, at, witness: Option<u64>, admitted: &[u64]| {
            publish_step::erase_standing(base, erase, at, witness, admitted)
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
        assert!(attaches_tail(4, 4, 9, 10));
        assert!(!attaches_tail(3, 4, 9, 10));
    }
}
