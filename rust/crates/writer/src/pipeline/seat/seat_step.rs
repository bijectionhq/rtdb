//! Pure Verus-verified root recovery, ledger preload and fork basis decisions for `writer/src/pipeline/seat.rs`.
//!
//! `verification/verus/w10_wte_steps` mounts this file and `rust/crates/writer` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a clean cold wake may preload its own erase ledgers in parallel (depth 0, no declared loss).
#[cfg_attr(verus_keep_ghost, verus_spec(eligible =>
    ensures
        eligible == (depth == 0 && !has_lost),
))]
pub fn preload_own_ledgers_eligible(depth: u32, has_lost: bool) -> bool {
    depth == 0 && !has_lost
}

/// Whether the decoded parent root image matches the fork child's inherited publication coordinates.
#[cfg_attr(verus_keep_ghost, verus_spec(matches =>
    ensures
        matches == (through == fork_at && frontier == fork_frontier && same_root),
))]
pub fn fork_inherited_root_matches(
    through: u64,
    fork_at: u64,
    frontier: u64,
    fork_frontier: u64,
    same_root: bool,
) -> bool {
    through == fork_at && frontier == fork_frontier && same_root
}

/// Whether a fork birth's staged filter opening is consistent (present whenever a staged filter exists).
#[cfg_attr(verus_keep_ghost, verus_spec(consistent =>
    ensures
        consistent == (has_opening || !has_staged),
))]
pub fn birth_filter_consistent(has_opening: bool, has_staged: bool) -> bool {
    has_opening || !has_staged
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !(root >= end || !retained_only),
))]
pub(super) fn missing_closing_root(root: u64, end: u64, retained_only: bool) -> bool {
    root < end && retained_only
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> end == applied,
))]
pub(super) fn terminal_complete(applied: u64, end: u64) -> bool {
    applied == end
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> root == through,
))]
pub(super) fn at_opening_root(through: u64, root: u64) -> bool {
    through == root
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    through < u64::MAX ==> out == through + 1,
    through == u64::MAX ==> out == through,
))]
pub(super) fn birth_position(through: u64) -> u64 {
    through.saturating_add(1)
}

/// Only a successful read without an image establishes that the image is missing.
pub(super) enum RootFailure<E> {
    Missing,
    Read(E),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    read matches Ok(Some(image)) ==> out == Ok::<I, RootFailure<E>>(image),
    read matches Ok(None) ==> out == Err::<I, RootFailure<E>>(RootFailure::Missing),
    read matches Err(error) ==> out == Err::<I, RootFailure<E>>(RootFailure::Read(error)),
))]
pub(super) fn root_image<I, E>(read: Result<Option<I>, E>) -> Result<I, RootFailure<E>> {
    match read {
        Ok(Some(image)) => Ok(image),
        Ok(None) => Err(RootFailure::Missing),
        Err(error) => Err(RootFailure::Read(error)),
    }
}

/// Keep the installed marker even when replay starts from an older image.
/// Damage remains visible on recovery and is fatal without a replay base.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    older matches Some(image) ==> out == Ok::<(R, I, Option<E>), E>((installed, image, Some(damaged))),
    older is None ==> out == Err::<(R, I, Option<E>), E>(damaged),
))]
pub(super) fn recovered_root<R, I, E>(installed: R, older: Option<I>, damaged: E) -> Result<(R, I, Option<E>), E> {
    match older {
        Some(image) => Ok((installed, image, Some(damaged))),
        None => Err(damaged),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (unpublished <= quota)))]
pub(super) fn quota_covers_unpublished(quota: u64, unpublished: u64) -> bool {
    quota >= unpublished
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quota_may_equal_but_never_undershoot_the_bound() {
        assert!(quota_covers_unpublished(7, 7));
        assert!(quota_covers_unpublished(8, 7));
        assert!(!quota_covers_unpublished(6, 7));
    }

    #[test]
    fn missing_image_and_failed_read_are_distinct() {
        assert!(matches!(root_image::<_, u8>(Ok(Some(7))), Ok(7)));
        assert!(matches!(root_image::<u8, u8>(Ok(None)), Err(RootFailure::Missing)));
        assert!(matches!(root_image::<u8, _>(Err(9)), Err(RootFailure::Read(9))));
    }

    #[test]
    fn replay_keeps_the_installed_marker_and_reports_damage() {
        assert_eq!(recovered_root(11, Some(7), 9), Ok((11, 7, Some(9))));
        assert_eq!(recovered_root(11, None::<u8>, 9), Err(9));
    }
}
