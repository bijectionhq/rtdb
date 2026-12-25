//! Which dates a block of a series may carry: those of its samples and those of the masks that hide them.
//!
//! A read at a cut takes a block by the version that created it, so the block must date its samples as they were written.
//! Blocks at or below the retained floor may pack the samples of several versions, because no read asks for a cut below the
//! floor. The Verus area `block_dates` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::coord::Version;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why a mask does not belong to a block.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum MaskRefusal {
    /// It was committed before the block was created.
    Predates,
    /// It names a row that the block does not have.
    OutOfBounds,
}

/// What a block says of its content beside its name and its source.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Shape {
    pub(super) encoded_bytes: u64,
    pub(super) row_count: usize,
    pub(super) created_at: Version,
}

/// What becomes of a block that comes again under the name of a held one.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Repeat {
    /// It is another block.
    Conflicts,
    /// It hides samples at every cut that the held one shows.
    HidesUndated,
    /// It is the held block, which takes its dated masks.
    Merges,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Each row that a mask with the row `greatest` as its last can name is a row of the block.
pub(super) open spec fn within(greatest: Option<u32>, row_count: usize) -> bool {
    match greatest { Some(row) => row < row_count, None => true }
}

/// A sample written at `origin` may stand in a block created at `created_at` behind the block created at `prior`.
pub(super) open spec fn dated(origin: int, registered_at: int, prior: Option<Version>, created_at: int, retained_floor: int) -> bool {
    &&& 0 < origin && registered_at <= origin <= created_at
    &&& match prior { Some(prior) => prior.0 < origin, None => true }
    &&& origin == created_at || created_at <= retained_floor
}

}

/// Why a mask committed at `committed_at`, whose last row is `greatest`, does not belong to a block of `row_count` rows
/// created at `created_at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        None => created_at.0 <= committed_at.0 && within(greatest, row_count),
        Some(MaskRefusal::Predates) => committed_at.0 < created_at.0,
        Some(MaskRefusal::OutOfBounds) => !within(greatest, row_count),
    },
))]
pub(super) fn mask_refusal(created_at: Version, row_count: usize, committed_at: Version, greatest: Option<u32>) -> Option<MaskRefusal> {
    if committed_at.0 < created_at.0 { return Some(MaskRefusal::Predates); }
    match greatest {
        Some(row) if row as usize >= row_count => Some(MaskRefusal::OutOfBounds),
        _ => None,
    }
}

/// Whether a sample written at `origin` may stand in a block created at `created_at`, for a table registered at
/// `registered_at`, behind a block created at `prior`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == dated(origin.0 as int, registered_at.0 as int, prior, created_at.0 as int, retained_floor as int),
))]
pub(super) fn origin_fits(
    origin: Version, registered_at: Version, prior: Option<Version>, created_at: Version, retained_floor: u64,
) -> bool {
    let behind = match prior { Some(prior) => prior.0 < origin.0, None => true };
    0 < origin.0 && registered_at.0 <= origin.0 && origin.0 <= created_at.0 && behind
        && (origin.0 == created_at.0 || created_at.0 <= retained_floor)
}

/// What becomes of the block `again` that comes under the name of `held`, given whether both have one source and whether the
/// held block already hides at every cut what `again` does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Repeat::Conflicts => !same_source || held != again,
        Repeat::HidesUndated => same_source && held == again && !base_held,
        Repeat::Merges => same_source && held == again && base_held,
    },
))]
pub(super) fn repeat(held: Shape, again: Shape, same_source: bool, base_held: bool) -> Repeat {
    let same = same_source && held.encoded_bytes == again.encoded_bytes && held.row_count == again.row_count
        && held.created_at.0 == again.created_at.0;
    if !same {
        Repeat::Conflicts
    } else if !base_held {
        Repeat::HidesUndated
    } else {
        Repeat::Merges
    }
}

/// Whether a sample may stand in a new block, where `before_hidden` says whether the newest sample of its start in the blocks
/// before it is hidden at the creation of the new one. It is none where they hold no sample of that start.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (before_hidden != Some(false))))]
pub(super) fn succeeds(before_hidden: Option<bool>) -> bool {
    match before_hidden { Some(hidden) => hidden, None => true }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_mask_belongs_to_a_block_that_exists_and_has_its_rows() {
        let refusal = |at, greatest| mask_refusal(Version(5), 3, Version(at), greatest);
        assert_eq!(refusal(5, Some(2)), None);
        assert_eq!(refusal(5, None), None);
        assert_eq!(refusal(4, Some(2)), Some(MaskRefusal::Predates));
        assert_eq!(refusal(5, Some(3)), Some(MaskRefusal::OutOfBounds));
    }

    #[test]
    fn a_block_comes_again_only_as_itself_and_hides_nothing_undated() {
        let held = Shape { encoded_bytes: 9, row_count: 3, created_at: Version(5) };
        assert_eq!(repeat(held, held, true, true), Repeat::Merges);
        assert_eq!(repeat(held, held, true, false), Repeat::HidesUndated);
        assert_eq!(repeat(held, held, false, true), Repeat::Conflicts);
        for again in [Shape { encoded_bytes: 8, ..held }, Shape { row_count: 2, ..held }, Shape { created_at: Version(6), ..held }] {
            assert_eq!(repeat(held, again, true, true), Repeat::Conflicts);
        }
    }

    #[test]
    fn a_sample_follows_only_a_hidden_one_of_its_start() {
        assert!(succeeds(None) && succeeds(Some(true)) && !succeeds(Some(false)));
    }

    #[test]
    fn only_a_block_at_or_below_the_floor_packs_older_samples() {
        let fits = |origin, floor| origin_fits(Version(origin), Version(2), Some(Version(3)), Version(6), floor);
        assert!(fits(6, 0) && fits(4, 6));
        assert!(!fits(4, 5) && !fits(3, 6) && !fits(7, 6));
        assert!(!origin_fits(Version(1), Version(2), None, Version(6), 6) && !origin_fits(Version(0), Version(0), None, Version(6), 6));
    }
}
