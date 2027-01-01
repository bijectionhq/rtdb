//! Which cuts a page may answer, what fits into one, and which continuation opens the next. Verus area `directory_page`.
//!
//! A sealed database answers from its pinned floor through its terminal cut and says of any other cut why not. A page never
//! drops an item: what does not fit waits for the next page, and an item that no page can carry is refused.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a sealed database says of a cut that a read asks for.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SealedCut {
    Answers,
    /// The cut lies above the terminal cut, so nothing ever seals it here.
    Unsealable,
    /// The cut lies below the pinned floor.
    Retired,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Answers <==> floor <= at <= terminal,
    out is Unsealable <==> at > terminal,
    out is Retired <==> at <= terminal && at < floor,
))]
pub(super) fn sealed_cut(at: u64, floor: u64, terminal: u64) -> SealedCut {
    if at > terminal { return SealedCut::Unsealable; }
    if at < floor { return SealedCut::Retired; }
    SealedCut::Answers
}

/// A successful read does not survive a change of binding, pool or reader scope.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_database && same_pool && same_scope)))]
pub(super) fn same_reader(same_database: bool, same_pool: bool, same_scope: bool) -> bool {
    same_database && same_pool && same_scope
}

/// Only an unhinted read or one asking for Home may request a new Home time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (hint is None || hint == Some(home))))]
pub(super) fn may_advance_home(hint: Option<u32>, home: u32) -> bool {
    match hint {
        None => true,
        Some(owner) => owner == home,
    }
}

/// The bound of a range of changes that lies above the terminal cut of a sealed database, if one does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> after <= terminal && (through is Some ==> through->0 <= terminal),
    out is Some ==> out->0 > terminal && (out->0 == after || through == out),
))]
pub(super) fn beyond_terminal(after: u64, through: Option<u64>, terminal: u64) -> Option<u64> {
    if after > terminal { return Some(after); }
    match through {
        Some(through) if through > terminal => Some(through),
        _ => None,
    }
}

/// What a page does with the next item.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Room {
    Takes,
    /// The item waits for the next page.
    Full,
    /// No page can carry the item.
    TooLarge,
}

/// `held` is the size of the page before the item and `grown` its size with it. A page that holds nothing takes any item that
/// one message can carry, so an item larger than the `target` still leaves.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Takes ==> grown <= transport,
    out is TooLarge <==> empty && grown > transport,
    out is Full ==> !empty,
    !empty && held <= target && grown <= target && grown <= transport ==> out is Takes,
))]
pub(super) fn room(empty: bool, held: usize, grown: usize, target: usize, transport: usize) -> Room {
    if empty {
        return if grown > transport { Room::TooLarge } else { Room::Takes };
    }
    if held > target || grown > target || grown > transport { return Room::Full; }
    Room::Takes
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum HistoryAccess<T> {
    Resolve,
    Confirm(T),
    Unavailable,
}

/// A capability must confirm its interval even if the configured name would resolve.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Resolve) <==> !capability,
    (out is Unavailable) <==> capability && watch is None,
    out matches HistoryAccess::Confirm(selected) ==> capability && watch == Some(selected),
))]
pub(super) fn history_access<T>(capability: bool, watch: Option<T>) -> HistoryAccess<T> {
    match (capability, watch) {
        (false, _) => HistoryAccess::Resolve,
        (true, Some(selected)) => HistoryAccess::Confirm(selected),
        (true, None) => HistoryAccess::Unavailable,
    }
}

/// A retired floor and a named restore marker each supply a position alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (position, None::<i64>)))]
pub(super) fn position_only(position: u64) -> (u64, Option<i64>) {
    (position, None)
}

/// Whether more batches follow the last one of a page, which ends at `last`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (last < through)))]
pub(super) fn history_goes_on(last: u64, through: u64) -> bool {
    last < through
}

/// Only a seal listing supplies a timestamp. A restore listing may start at an unnamed latest marker.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum HistoryQuestion {
    Seals { through: u64, time_micros: Option<i64> },
    Restores { from_marker: Option<u64> },
    Floors,
}

/// An unsealable refusal names exactly the cut the request supplied.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match question {
        HistoryQuestion::Seals { through, time_micros } => Some((through, time_micros)),
        HistoryQuestion::Restores { from_marker } => match from_marker {
            Some(marker) => Some((marker, None::<i64>)),
            None => None,
        },
        HistoryQuestion::Floors => None,
    },
))]
pub(super) fn unsealable_anchor(question: HistoryQuestion) -> Option<(u64, Option<i64>)> {
    match question {
        HistoryQuestion::Seals { through, time_micros } => Some((through, time_micros)),
        HistoryQuestion::Restores { from_marker: Some(position) } => Some(position_only(position)),
        HistoryQuestion::Restores { from_marker: None } | HistoryQuestion::Floors => None,
    }
}

/// The marker and its cap name distinct positions but carry the same optional cap instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == (marker, cap_time),
    out.1 == (cap, cap_time),
))]
pub(super) fn restored_cuts(marker: u64, cap: u64, cap_time: Option<i64>) -> ((u64, Option<i64>), (u64, Option<i64>)) {
    ((marker, cap_time), (cap, cap_time))
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_page_requires_the_same_database_pool_and_reader() {
        assert!(same_reader(true, true, true));
        assert!(!same_reader(false, true, true));
        assert!(!same_reader(true, false, true));
        assert!(!same_reader(true, true, false));
        assert!(may_advance_home(None, 0));
        assert!(may_advance_home(Some(0), 0));
        assert!(!may_advance_home(Some(1), 0));
    }

    #[test]
    fn a_missing_watch_never_sends_a_capability_to_name_resolution() {
        assert_eq!(history_access(false, Some(4)), HistoryAccess::Resolve);
        assert_eq!(history_access(true, Some(4)), HistoryAccess::Confirm(4));
        assert_eq!(history_access(true, None::<u8>), HistoryAccess::Unavailable);
        assert_eq!(position_only(0), (0, None));
    }

    #[test]
    fn an_item_larger_than_the_target_leaves_alone() {
        assert_eq!(room(true, 0, 90, 10, 100), Room::Takes);
        assert_eq!(room(false, 5, 90, 10, 100), Room::Full);
        assert_eq!(room(true, 0, 101, 10, 100), Room::TooLarge);
    }
}

/// Only a non-final page can offer its last seal as a continuation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if more { last } else { None },
))]
pub(super) fn continuation_seal<T>(more: bool, last: Option<T>) -> Option<T> {
    if more { last } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if retired { Some(named) } else { None },
))]
pub(super) fn retired_snapshot<T>(retired: bool, named: T) -> Option<T> {
    if retired { Some(named) } else { None }
}

/// Only a successfully opened exact frame may stand for the snapshot.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match opened {
        Some(Ok(proof)) => out == Some(proof),
        Some(Err(_)) | None => out is None,
    },
))]
pub(super) fn snapshot_frame<T, E>(opened: Option<Result<T, E>>) -> Option<T> {
    match opened { Some(Ok(evidence)) => Some(evidence), _ => None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn final_seal_and_failed_frame_are_never_offered() {
    assert_eq!(continuation_seal(false, Some(9)), None);
    assert_eq!(continuation_seal(true, Some(9)), Some(9));
    assert_eq!(snapshot_frame::<u8, _>(Some(Err(()))), None);
    assert_eq!(snapshot_frame::<_, ()>(Some(Ok(7))), Some(7));
    assert_eq!(retired_snapshot(false, 7), None);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if discontinuous { incomplete } else { unsealable },
))]
pub(crate) fn history_gap<T>(discontinuous: bool, incomplete: T, unsealable: T) -> T {
    if discontinuous { incomplete } else { unsealable }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn discontinuous_history_cannot_assert_unsealability() {
    assert_eq!(history_gap(true, 1, 2), 1);
    assert_eq!(history_gap(false, 1, 2), 2);
}
