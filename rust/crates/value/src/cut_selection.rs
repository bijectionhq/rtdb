//! The cut view's admission decision over plain positions (`CutView` CV1, CV3): a read selects a cut `c` of the
//! retained interval `[floor, head]`. It is retired below the floor in force and ahead past the head the view replayed;
//! otherwise it is admitted. Every cut read's floor check and head check call this one decision (`rtdb-database`'s
//! read admission, `rtdb-history`'s basis selection, `rtdb-fold-persisted`'s raised history floor), so a head selector
//! changes only which `head` it is given, never the rule.
//!
//! Freshness is the same decision in another coordinate: an epoch expectation is a cut view whose coordinate is the
//! epoch, its floor and its head the expected epoch and its position the epoch in force at the read's cut
//! ([`select_epoch`]; `rtdb_value::epochs::StructuralEpochs::check` judges every epoch through it). Below the floor the
//! cut is older than what the caller derived from; past the head a change advanced it since.
//!
//! Lean: `RTDB.Read.CutView.select` and `RTDB.Read.CutView.epochSelect` (RTDB Link area `cut_view`), the carrier of
//! Bijection's `Bijection.Laws.Boundary.CutView` (a selection of a kernel `Cut`), an instance of
//! `Logkeeper.Catalog.CutView.admitted` (`RTDB.Read.EpochView`). The `cut_view` Verus area mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a cut view decides of a requested cut.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CutSelection {
    /// `floor <= c <= head`: the view answers at `c`.
    Admitted,
    /// `c < floor`: refused `CutRetired`.
    Retired,
    /// `head < c`: refused `rtdb/basis-ahead`.
    Ahead,
}

/// Whether a read at a resolved cut covers the floor that its caller must see.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FloorHeld<U> {
    Held,
    /// This restore undid the floor. A later head has a greater position and still lacks the commit.
    Undone(U),
    /// The head is below the floor too, so the same read can succeed once the head reaches it.
    HeadBehind,
    /// The head covers the floor, and the caller asked for an earlier cut. The same read never succeeds.
    AskedBefore,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: cut_view = RTDB.Read.CutView.onHistory
pub open spec fn on_history_spec(local: bool, inherited: Option<u64>, position: u64) -> bool {
    local || match inherited {
        Some(cap) => position <= cap,
        None => false,
    }
}

// lean-link: cut_view = RTDB.Read.CutView.retired
pub open spec fn cut_retired_spec(floor: u64, position: u64) -> bool {
    position < floor
}

// lean-link: cut_view = RTDB.Read.CutView.ahead
pub open spec fn cut_ahead_spec(head: u64, position: u64) -> bool {
    head < position
}

// lean-link: cut_view = RTDB.Read.CutView.select
pub open spec fn select_cut_spec(floor: u64, head: u64, position: u64) -> CutSelection {
    if cut_retired_spec(floor, position) {
        CutSelection::Retired
    } else if cut_ahead_spec(head, position) {
        CutSelection::Ahead
    } else {
        CutSelection::Admitted
    }
}

// lean-link: cut_view = RTDB.Read.CutView.epochSelect
pub open spec fn select_epoch_spec(expected: u64, observed: u64) -> CutSelection {
    select_cut_spec(expected, expected, observed)
}

}

/// A foreign origin is local only through its authenticated common prefix.
/// This places an origin, before visibility, undo and retention are judged.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == on_history_spec(local, inherited, position)))]
pub fn on_history(local: bool, inherited: Option<u64>, position: u64) -> bool {
    local || match inherited {
        Some(cap) => position <= cap,
        None => false,
    }
}

/// CV1: a cut below the floor in force is retired.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == cut_retired_spec(floor, position)))]
pub fn cut_retired(floor: u64, position: u64) -> bool {
    position < floor
}

/// CV3: a cut past the head the view replayed is ahead.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == cut_ahead_spec(head, position)))]
pub fn cut_ahead(head: u64, position: u64) -> bool {
    head < position
}

/// What a read resolved at `resolved` of a view whose head is `head` answers to a caller that must see `floor`.
/// `undone` is the restore that undid the floor in the history of that head. It is judged first: a restore in place writes its
/// record above everything that it undid, so the numbers alone would hold the floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Undone <==> undone is Some,
    out matches FloorHeld::Undone(by) ==> undone == Some(by),
    out is Held <==> undone is None && floor <= resolved,
    out is HeadBehind <==> undone is None && resolved < floor && head < floor,
    out is AskedBefore <==> undone is None && resolved < floor && floor <= head,
))]
pub fn floor_held<U>(undone: Option<U>, head: u64, resolved: u64, floor: u64) -> FloorHeld<U> {
    if let Some(by) = undone {
        return FloorHeld::Undone(by);
    }
    if !cut_ahead(resolved, floor) {
        FloorHeld::Held
    } else if cut_ahead(head, floor) {
        FloorHeld::HeadBehind
    } else {
        FloorHeld::AskedBefore
    }
}

/// The one selection of a cut in `[floor, head]`: retired first, then ahead, else admitted.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == select_cut_spec(floor, head, position)))]
pub fn select_cut(floor: u64, head: u64, position: u64) -> CutSelection {
    if cut_retired(floor, position) {
        CutSelection::Retired
    } else if cut_ahead(head, position) {
        CutSelection::Ahead
    } else {
        CutSelection::Admitted
    }
}

/// An epoch expectation as a cut view whose coordinate is the epoch: admitted exactly when the epoch `observed` at the
/// read's cut is the `expected` one, retired when it is older, ahead when a change advanced it since.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == select_epoch_spec(expected, observed)))]
pub fn select_epoch(expected: u64, observed: u64) -> CutSelection {
    select_cut(expected, expected, observed)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_cut_is_admitted_exactly_inside_the_floor_and_the_head() {
        assert_eq!(select_cut(10, 20, 9), CutSelection::Retired);
        assert_eq!(select_cut(10, 20, 10), CutSelection::Admitted);
        assert_eq!(select_cut(10, 20, 20), CutSelection::Admitted);
        assert_eq!(select_cut(10, 20, 21), CutSelection::Ahead);
    }

    #[test]
    fn a_floor_above_the_read_blames_the_head_only_where_the_head_is_below_it() {
        let held = |head, resolved, floor| floor_held(None::<u8>, head, resolved, floor);
        assert_eq!(held(20, 15, 15), FloorHeld::Held);
        assert_eq!(held(20, 15, 16), FloorHeld::AskedBefore);
        assert_eq!(held(20, 15, 20), FloorHeld::AskedBefore);
        assert_eq!(held(20, 15, 21), FloorHeld::HeadBehind);
        assert_eq!(held(20, 20, 21), FloorHeld::HeadBehind);
    }

    #[test]
    fn a_floor_that_a_restore_undid_is_refused_whatever_the_numbers_say() {
        for (head, resolved, floor) in [(20, 20, 15), (20, 10, 15), (12, 12, 15)] {
            assert_eq!(floor_held(Some(7), head, resolved, floor), FloorHeld::Undone(7));
        }
    }

    #[test]
    fn an_epoch_is_admitted_exactly_at_the_expected_epoch() {
        assert_eq!(select_epoch(4, 3), CutSelection::Retired);
        assert_eq!(select_epoch(4, 4), CutSelection::Admitted);
        assert_eq!(select_epoch(4, 5), CutSelection::Ahead);
        assert_eq!(select_epoch(0, 0), CutSelection::Admitted);
        assert_eq!(select_epoch(u64::MAX, u64::MAX), CutSelection::Admitted);
    }
}
