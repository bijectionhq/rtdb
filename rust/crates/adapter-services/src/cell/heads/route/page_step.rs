//! Which cuts a page may answer, what fits into one, and which continuation opens the next. Verus area `directory_page`.
//!
//! A sealed database answers from its pinned floor through its terminal cut and says of any other cut why not. A page never
//! drops an item: what does not fit waits for the next page, and an item that no page can carry is refused.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a sealed database says of a cut that a read asks for.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

/// A terminal snapshot has no writer authority to substitute for unrestricted Read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!every_place || unrestricted)))]
pub(super) fn snapshot_allowed(unrestricted: bool, every_place: bool) -> bool {
    unrestricted || !every_place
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

/// A scoped deadline page reports no raw progress and therefore carries no opening for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if unrestricted { Some((position, time)) } else { None }),
))]
pub(super) fn deadline_progress(unrestricted: bool, position: u64, time: Option<i64>) -> Option<(u64, Option<i64>)> {
    if unrestricted { Some((position, time)) } else { None }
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
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

/// Whether the seal that a caller presents opens the history of a database through `through`: it is of that database and of
/// its birth, and it lies within what the caller asks for. `seal` is the last position it covers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (seal is Some && seal->0 <= through && same_database && same_birth),
))]
pub(super) fn history_opens(seal: Option<u64>, through: u64, same_database: bool, same_birth: bool) -> bool {
    match seal {
        Some(last) => last <= through && same_database && same_birth,
        None => false,
    }
}

/// Whether more seals follow the last one of a page. `seal` is the last position it covers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (seal is Some && seal->0 < through)))]
pub(super) fn history_goes_on(seal: Option<u64>, through: u64) -> bool {
    match seal {
        Some(last) => last < through,
        None => false,
    }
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

/// The first byte of a sealed token of pending deadlines says which of the two it is.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const PENDING_CURSOR: u8 = 1;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const PENDING_WATERMARK: u8 = 2;

/// How a list of pending deadlines resumes.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Resumes {
    Cursor,
    Watermark,
    /// The token is not of the kind that the caller presents it as.
    Refused,
}

/// `continued` says that the caller presents the token as a continuation, and not as a watermark.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Cursor <==> tag == Some(PENDING_CURSOR) && continued,
    out is Watermark <==> tag == Some(PENDING_WATERMARK) && !continued,
))]
pub(super) fn resumes(tag: Option<u8>, continued: bool) -> Resumes {
    match tag {
        Some(tag) if tag == PENDING_CURSOR && continued => Resumes::Cursor,
        Some(tag) if tag == PENDING_WATERMARK && !continued => Resumes::Watermark,
        _ => Resumes::Refused,
    }
}

/// Whether a token of pending deadlines resumes the question that it comes with. `after` is the size of the key it stopped at.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_question && after > 0)))]
pub(super) fn token_resumes(same_question: bool, after: usize) -> bool {
    same_question && after > 0
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_scoped_snapshot_never_opens_every_place_or_discloses_raw_progress() {
        assert!(snapshot_allowed(false, false));
        assert!(!snapshot_allowed(false, true));
        assert!(snapshot_allowed(true, true));
        assert_eq!(deadline_progress(false, 8, Some(10)), None);
        assert_eq!(deadline_progress(true, 0, None), Some((0, None)));
    }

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

    #[test]
    fn a_watermark_is_no_continuation() {
        assert_eq!(resumes(Some(PENDING_WATERMARK), true), Resumes::Refused);
        assert_eq!(resumes(None, false), Resumes::Refused);
    }
}
