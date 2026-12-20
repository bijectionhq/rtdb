//! The cut view's admission decision over plain positions (`CutView` CV1, CV3): a read selects a cut `c` of the
//! retained interval `[floor, head]`. It is retired below the floor in force and ahead past the head the view replayed;
//! otherwise it is admitted. Every cut read's floor check and head check call this one decision (`rtdb-database`'s
//! read admission, `rtdb-history`'s basis selection, `rtdb-fold-persisted`'s raised history floor), so a head selector
//! changes only which `head` it is given, never the rule.
//!
//! Lean: `RTDB.Read.CutView.select` (RTDB Link area `cut_view`), the carrier of Bijection's
//! `Bijection.Laws.Boundary.CutView` (a selection of a kernel `Cut`). The `cut_view` Verus area mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a cut view decides of a requested cut.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum CutSelection {
    /// `floor <= c <= head`: the view answers at `c`.
    Admitted,
    /// `c < floor`: refused `CutRetired`.
    Retired,
    /// `head < c`: refused `rtdb/basis-ahead`.
    Ahead,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn on_history_spec(local: bool, inherited: Option<u64>, position: u64) -> bool {
    local || match inherited {
        Some(cap) => position <= cap,
        None => false,
    }
}

pub open spec fn cut_retired_spec(floor: u64, position: u64) -> bool {
    position < floor
}

pub open spec fn cut_ahead_spec(head: u64, position: u64) -> bool {
    head < position
}

pub open spec fn select_cut_spec(floor: u64, head: u64, position: u64) -> CutSelection {
    if cut_retired_spec(floor, position) {
        CutSelection::Retired
    } else if cut_ahead_spec(head, position) {
        CutSelection::Ahead
    } else {
        CutSelection::Admitted
    }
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
}
