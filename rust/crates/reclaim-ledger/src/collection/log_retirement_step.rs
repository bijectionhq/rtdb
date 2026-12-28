//! Conditional edits of the logical retirement frontier.
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An absent row starts from the empty retirement and must be created.
/// A replacement must compare against the tag that supplied the edited row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match observed {
        None => out == (empty, None),
        Some((row, tag)) => out == (row, Some(tag)),
    },
))]
pub(super) fn observation_step<R, T>(observed: Option<(R, T)>, empty: R) -> (R, Option<T>) {
    match observed {
        Some((row, tag)) => (row, Some(tag)),
        None => (empty, None),
    }
}

/// Only an edit that changes the observed row attempts a tagged write.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Edit {
    Unchanged,
    CompareAndSet(bool),
}

/// A lost comparison discards the proposal. The caller must edit the winner afresh.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if outcome == Edit::CompareAndSet(false) { None } else { Some(next) },
))]
pub(super) fn finish_edit<R>(outcome: Edit, next: R) -> Option<R> {
    match outcome {
        Edit::Unchanged | Edit::CompareAndSet(true) => Some(next),
        Edit::CompareAndSet(false) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_existing_empty_row_still_requires_its_tag() {
        assert_eq!(observation_step(None::<(u64, u64)>, 0), (0, None));
        assert_eq!(observation_step(Some((0, 7)), 0), (0, Some(7)));
        assert_eq!(observation_step(Some((9, 8)), 0), (9, Some(8)));
    }

    #[test]
    fn a_lost_comparison_discards_the_proposed_row() {
        assert_eq!(finish_edit(Edit::Unchanged, 7), Some(7));
        assert_eq!(finish_edit(Edit::CompareAndSet(true), 8), Some(8));
        assert_eq!(finish_edit(Edit::CompareAndSet(false), 8), None);
    }

}
