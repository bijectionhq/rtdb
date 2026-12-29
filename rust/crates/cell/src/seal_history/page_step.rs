//! Where a page of a database's restores begins, how the packets of a page of its history follow each other, and which positions
//! of the page are asked whether a restore undid them. The Verus area `history_page` proves these steps.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum RestoreSource {
    Local,
    Retired(u64),
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: history_page = RTDB.Serve.RestoreChain.localHistory
pub(super) open spec fn local_history(ended: Option<u64>) -> bool {
    ended == None
}

// lean-link: history_page = RTDB.Serve.RestoreChain.headMatches
pub(super) open spec fn head_matches(marker: u64, held: Option<u64>) -> bool {
    held == Some(marker)
}

// lean-link: history_page = RTDB.Serve.RestoreChain.historyRetired
pub(super) open spec fn history_retired(cursor: u64, floor_lsn: u64) -> bool {
    cursor < floor_lsn
}
}

/// A database that ended is restored no more. One that left the pool was answered before this.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Local <==> local_history(ended),
    out matches RestoreSource::Retired(end) ==> ended == Some(end),
))]
pub(super) fn restore_source(ended: Option<u64>) -> RestoreSource {
    match ended {
        Some(end) => RestoreSource::Retired(end),
        None => RestoreSource::Local,
    }
}

/// A different marker must be fetched through the retained index.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> head_matches(marker, match held { Some((at, _)) => Some(at), None => None }),
    out matches Some(entry) ==> held == Some((marker, entry)),
))]
pub(super) fn head_restore<T>(marker: u64, held: Option<(u64, T)>) -> Option<T> {
    match held {
        Some((at, entry)) if at == marker => Some(entry),
        Some(_) | None => None,
    }
}

/// Where a page of restores begins, which is read from the newest restore back.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Begin {
    At(u64),
    /// The database was never restored.
    NothingRestored,
    /// No restore stands at position zero.
    NoMarker,
    /// The caller names a marker that can still be read, and it is later than the last restore.
    Unknown,
}

/// `from` is the marker that the caller goes on from, `last` the marker of the last restore, and below `floor` the history may
/// be gone. A marker below the floor is taken, so that the caller hears of the floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Begin::At(marker) ==> (from is None ==> last == Some(marker)) && (from is Some ==> from == Some(marker)),
        out matches Begin::At(marker) ==> from is None || marker < floor || (last matches Some(newest) && marker <= newest),
        out is NothingRestored <==> from is None && last is None,
        out is NoMarker <==> from == Some(0u64),
        out is Unknown ==> (from matches Some(asked) && asked >= floor && (last matches Some(newest) ==> newest < asked)),
))]
pub(super) fn begin(from: Option<u64>, floor: u64, last: Option<u64>) -> Begin {
    match (from, last) {
        (None, None) => Begin::NothingRestored,
        (None, Some(newest)) => Begin::At(newest),
        (Some(0), _) => Begin::NoMarker,
        (Some(asked), Some(newest)) => if asked < floor || asked <= newest { Begin::At(asked) } else { Begin::Unknown },
        (Some(asked), None) => if asked < floor { Begin::At(asked) } else { Begin::Unknown },
    }
}

/// Whether a packet that begins at `first` takes up the history right behind `at`. One that begins earlier holds `at` itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> first == at + 1))]
pub(super) fn follows(at: u64, first: u64) -> bool {
    at < first && first - at == 1
}

/// Whether a page behind `at` has to hold a packet.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> at < through && limit > 0))]
pub(super) fn expects_packets(at: u64, through: u64, limit: usize) -> bool {
    at < through && limit > 0
}

/// Only an empty response to a nonempty request leaves the archive unable to supply a cursor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (count == 0 && after < through && limit > 0),
    out is Some ==> out == Some(after),
))]
pub(super) fn page_start_step(after: u64, through: u64, limit: usize, count: usize) -> Option<u64> {
    if count == 0 && expects_packets(after, through, limit) { None } else { Some(after) }
}

/// A whole packet advances the cursor to its last record, including when it crosses the requested end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if first == at + 1 { Some(last) } else { None },
))]
pub(super) fn packet_cursor_step(at: u64, first: u64, last: u64) -> Option<u64> {
    if follows(at, first) { Some(last) } else { None }
}

/// The positions of a page that are asked whether a restore undid them.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Ends {
    pub(super) first: Option<u64>,
    /// `None` where the page ends before the first frame.
    pub(super) last: Option<u64>,
}

/// The floor version identifies a frame, but retirement compares physical log positions.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> history_retired(at, floor_lsn),
    out matches Some(end) ==> end == floor_lsn,
))]
pub(super) fn retired_at(at: u64, floor_lsn: u64) -> Option<u64> {
    if at < floor_lsn { Some(floor_lsn) } else { None }
}

/// The ends of a page that goes on behind `at` and stops at `through`. The record at `at` is asked, because the caller holds it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.first == if 0 < at < through { Some(at) } else { None },
        out.last == if through > 0 { Some(through) } else { None },
))]
pub(super) fn ends(at: u64, through: u64) -> Ends {
    Ends {
        first: if at > 0 && at < through { Some(at) } else { None },
        last: if through > 0 { Some(through) } else { None },
    }
}

/// Retirement takes precedence over restore lookup, even for a database that has never been restored.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Err <==> (floor matches Some(end) && at < end),
    out matches Err(end) ==> floor == Some(end),
    out is Ok ==> match restore {
        None => out == Ok(None),
        Some(frame) => out == Ok(Some((frame, Ends {
            first: if 0 < at < through { Some(at) } else { None },
            last: if through == 0 { None } else { Some(through) },
        }))),
    },
))]
pub(super) fn page_bounds_step(
    at: u64, through: u64, floor: Option<u64>, restore: Option<u64>,
) -> Result<Option<(u64, Ends)>, u64> {
    if let Some(position) = floor {
        if let Some(end) = retired_at(at, position) { return Err(end); }
    }
    match restore {
        Some(frame) => Ok(Some((frame, ends(at, through)))),
        None => Ok(None),
    }
}

/// An anchor at the requested end is valid even though the page is empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (at <= through)))]
pub(super) fn anchor(at: u64, through: u64) -> bool {
    at <= through
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_required_page_needs_a_packet_and_advances_by_whole_packets() {
        assert_eq!(page_start_step(5, 6, 1, 0), None);
        assert_eq!(page_start_step(5, 5, 1, 0), Some(5));
        assert_eq!(page_start_step(5, 6, 0, 0), Some(5));
        assert_eq!(page_start_step(5, 6, 1, 1), Some(5));
        assert_eq!(packet_cursor_step(5, 6, 9), Some(9));
        assert_eq!(packet_cursor_step(5, 5, 9), None);
        assert_eq!(packet_cursor_step(5, 7, 9), None);
        assert_eq!(packet_cursor_step(u64::MAX, 0, 1), None);
    }

    #[test]
    fn a_retired_cursor_never_opens_a_restore() {
        assert_eq!(page_bounds_step(5, 9, Some(6), None), Err(6));
        assert_eq!(page_bounds_step(5, 9, Some(6), Some(11)), Err(6));
        assert_eq!(page_bounds_step(5, 9, Some(5), None), Ok(None));
        assert_eq!(page_bounds_step(5, 9, Some(5), Some(11)), Ok(Some((11, ends(5, 9)))));
        assert_eq!(page_bounds_step(0, 9, None, Some(11)), Ok(Some((11, ends(0, 9)))));
    }

    #[test]
    fn a_page_retires_only_before_the_physical_boundary_of_the_floor() {
        assert_eq!(retired_at(6, 7), Some(7));
        assert_eq!(retired_at(7, 7), None);
        assert_eq!(retired_at(8, 7), None);
        assert_eq!(retired_at(u64::MAX - 1, u64::MAX), Some(u64::MAX));
    }

    #[test]
    fn only_a_live_database_supplies_its_own_restore() {
        assert!(matches!(restore_source(None), RestoreSource::Local));
        assert!(matches!(restore_source(Some(11)), RestoreSource::Retired(11)));
        assert_eq!(head_restore(7, Some((7, 42))), Some(42));
        assert_eq!(head_restore(6, Some((7, 42))), None);
        assert_eq!(head_restore::<u8>(7, None), None);
    }

    #[test]
    fn a_page_takes_up_exactly_the_next_position() {
        assert!(follows(0, 1), "the birth follows position zero");
        assert!(follows(u64::MAX - 1, u64::MAX));
        for first in [4, 5, 7] { assert!(!follows(5, first), "{first} skips a record or repeats one"); }
        assert!(!follows(u64::MAX, 0));
        assert!(expects_packets(5, 6, 1));
        assert!(!expects_packets(6, 6, 1));
        assert!(!expects_packets(5, 6, 0));
        assert!(anchor(u64::MAX, u64::MAX));
        assert!(!anchor(6, 5));
    }

    #[test]
    fn a_page_asks_the_record_that_the_caller_holds_and_its_own_end() {
        assert_eq!(ends(0, 0), Ends { first: None, last: None });
        assert_eq!(ends(0, 9), Ends { first: None, last: Some(9) });
        assert_eq!(ends(5, 9), Ends { first: Some(5), last: Some(9) });
        assert_eq!(ends(9, 9), Ends { first: None, last: Some(9) });
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> marker <= version,
))]
pub(super) fn marker_can_undo(marker: u64, version: u64) -> bool {
    marker > version
}
