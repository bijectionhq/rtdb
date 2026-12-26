//! How far a raise of the history floor goes, and what of it is still owed.
//!
//! `verification/verus/floor_raise_step` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: writer_floor
pub(super) enum PinReport {
    Outside,
    Below,
    Witness,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: writer_floor
pub(super) enum ReactionWindow {
    Live(u64, u64),
    Checkpoint(u64),
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: writer_floor
pub open spec fn below(floor: Option<u64>, at: u64) -> bool {
    match floor {
        Some(floor) => floor < at,
        None => true,
    }
}

// lean-link: writer_floor = RTDB.Writer.FloorRaise.admitted
pub open spec fn within_head_spec(requested: u64, head: u64) -> bool { head >= requested }

// lean-link: writer_floor = RTDB.Writer.FloorRaise.binding
pub open spec fn limits_raise_spec(held: u64, requested: u64) -> bool { requested > held }

// lean-link: writer_floor = RTDB.Writer.FloorRaise.pinReport
pub(super) open spec fn pin_report_spec(held: u64, requested: u64, clamp: u64) -> PinReport {
    if held >= requested { PinReport::Outside }
    else if held == clamp { PinReport::Witness }
    else { PinReport::Below }
}

// lean-link: writer_floor = RTDB.Writer.FloorRaise.rollover
pub open spec fn roll_past_cut_spec(cut: Option<Option<u64>>, raised: Option<u64>) -> bool {
    match cut { Some(previous) => previous != raised, None => false }
}

// lean-link: writer_floor = RTDB.Writer.FloorRaise.reactionWindow
pub(super) open spec fn reaction_window_spec(head: u64, floor: u64, cap: Option<u64>) -> ReactionWindow {
    match cap { Some(last) => ReactionWindow::Checkpoint(last), None => ReactionWindow::Live(head, floor) }
}

// lean-link: writer_floor = RTDB.Writer.FloorRaise.target
pub open spec fn raise_end_spec(requested: u64, clamp: Option<u64>) -> u64 {
    match clamp {
        Some(held) => if limits_raise_spec(held, requested) { held } else { requested },
        None => requested,
    }
}

// lean-link: writer_floor = RTDB.Writer.FloorRaise.record
pub open spec fn needs_record_spec(target: u64, effective: u64, folded: Option<u64>) -> bool {
    effective < target && below(folded, target)
}

// lean-link: writer_floor = RTDB.Writer.FloorRaise.pending
pub open spec fn unfinished_spec(target: u64, effective: u64, root: Option<u64>) -> bool {
    effective < target || below(root, target)
}

// lean-link: writer_floor = RTDB.Writer.FloorRaise.collect
pub open spec fn collection_owed_spec(collected: u64, target: u64, effective: u64) -> bool {
    collected < (if target < effective { target } else { effective })
}

/// The lowest of the first `n` holds.
pub open spec fn lowest(holds: Seq<u64>, n: int) -> Option<u64>
    decreases n,
{
    if n <= 0 {
        None
    } else {
        match lowest(holds, n - 1) {
            Some(held) => if holds[n - 1] < held { Some(holds[n - 1]) } else { Some(held) },
            None => Some(holds[n - 1]),
        }
    }
}

} // verus!

/// An unreadable root warrants rolling past an unpublished cut only if the cut and head folded different raises.
/// No cut and a cut that folded no raise are distinct.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == roll_past_cut_spec(cut, raised),
        out == (cut matches Some(floor) && floor != raised),
))]
pub(super) fn roll_past_cut(cut: Option<Option<u64>>, raised: Option<u64>) -> bool {
    match (cut, raised) {
        (None, _) | (Some(None), None) => false,
        (Some(None), Some(_)) | (Some(Some(_)), None) => true,
        (Some(Some(at)), Some(head)) => at != head,
    }
}

/// A report names every binding pin, but only a binding pin at the clamp can justify it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == pin_report_spec(held, requested, clamp)))]
pub(super) fn pin_report(held: u64, requested: u64, clamp: u64) -> PinReport {
    if !limits_raise(held, requested) { return PinReport::Outside; }
    if clamp == held { PinReport::Witness } else { PinReport::Below }
}

/// Placed lanes live elsewhere. A seated log takes precedence over a fresh reader.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if placed { None } else { match seated { Some(log) => Some(log), None => fresh } },
))]
pub(super) fn reaction_log<T>(placed: bool, seated: Option<T>, fresh: Option<T>) -> Option<T> {
    match (placed, seated) {
        (true, _) => None,
        (false, Some(log)) => Some(log),
        (false, None) => fresh,
    }
}

/// A restore reads the checkpoint at its cap, independently of the current head and floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == reaction_window_spec(head, floor, cap)))]
pub(super) fn reaction_window(head: u64, floor: u64, cap: Option<u64>) -> ReactionWindow {
    match cap {
        None => ReactionWindow::Live(head, floor),
        Some(through) => ReactionWindow::Checkpoint(through),
    }
}

/// A request past the head is refused even when a lower hold would clamp it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == within_head_spec(requested, head)))]
pub(super) fn within_head(requested: u64, head: u64) -> bool {
    requested <= head
}

/// Equal holds leave the requested cut reachable and are omitted from the clamp report.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == limits_raise_spec(at, requested)))]
pub(super) fn limits_raise(at: u64, requested: u64) -> bool {
    at < requested
}

/// Collection stops at the smaller of the clamped raise and the floor in force.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == collection_owed_spec(collected, end, in_force),
))]
pub(super) fn collection_owed(collected: u64, end: u64, in_force: u64) -> bool {
    collected < end && collected < in_force
}

/// Whether a hold at `at` clamps a raise further than the `clamp` found so far. The first of equal holds stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (clamp is None || at < clamp->0)))]
pub(super) fn clamps_further(clamp: Option<u64>, at: u64) -> bool {
    match clamp {
        Some(clamp) => at < clamp,
        None => true,
    }
}

/// Where a raise to `requested` ends under the lowest hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == raise_end_spec(requested, clamp),
))]
pub(super) fn raise_end(requested: u64, clamp: Option<u64>) -> u64 {
    match clamp {
        Some(clamp) => if clamp < requested { clamp } else { requested },
        None => requested,
    }
}

/// Whether a raise to `end` needs a record: it passes the floor in force and every raise that the head folded.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == needs_record_spec(end, in_force, folded)))]
pub(super) fn needs_record(end: u64, in_force: u64, folded: Option<u64>) -> bool {
    match folded {
        Some(folded) => in_force < end && folded < end,
        None => in_force < end,
    }
}

/// Whether a folded raise to `end` is still to be finished: the head annex, or the newest root, has a lower floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == unfinished_spec(end, in_force, root)))]
pub(super) fn unfinished(end: u64, in_force: u64, root: Option<u64>) -> bool {
    match root {
        Some(root) => in_force < end || root < end,
        None => true,
    }
}

#[test]
fn a_raise_stops_at_the_lowest_hold_and_is_recorded_once() {
    assert!(!roll_past_cut(None, Some(7)) && !roll_past_cut(Some(None), None));
    assert!(roll_past_cut(Some(None), Some(7)) && roll_past_cut(Some(Some(5)), Some(7)));
    assert!(!roll_past_cut(Some(Some(7)), Some(7)));
    assert!(within_head(7, 7) && !within_head(8, 7));
    assert!(!limits_raise(7, 7) && limits_raise(6, 7));
    assert!(collection_owed(5, 6, 7) && !collection_owed(6, 6, 7) && !collection_owed(6, 7, 6));
    assert!(clamps_further(None, 9) && clamps_further(Some(9), 8) && !clamps_further(Some(9), 9));
    assert_eq!([None, Some(4), Some(7), Some(9)].map(|clamp| raise_end(7, clamp)), [7, 4, 7, 7]);
    assert!(needs_record(7, 6, None) && needs_record(7, 6, Some(6)));
    assert!(!needs_record(7, 7, None) && !needs_record(7, 6, Some(7)));
    assert!(unfinished(7, 7, None) && unfinished(7, 6, Some(7)) && unfinished(7, 7, Some(6)) && !unfinished(7, 7, Some(7)));
}

#[test]
fn a_pin_only_witnesses_a_strict_clamp_at_its_own_cursor() {
    assert!(matches!(pin_report(4, 7, 4), PinReport::Witness));
    assert!(matches!(pin_report(5, 7, 4), PinReport::Below));
    assert!(matches!(pin_report(7, 7, 7), PinReport::Outside));
    assert!(matches!(pin_report(8, 7, 8), PinReport::Outside));
}

#[test]
fn a_capped_reaction_read_ignores_the_live_floor() {
    assert_eq!(reaction_log(true, Some(1), Some(2)), None);
    assert_eq!(reaction_log(false, Some(1), Some(2)), Some(1));
    assert_eq!(reaction_log(false, None, Some(2)), Some(2));
    assert!(matches!(reaction_window(9, 6, None), ReactionWindow::Live(9, 6)));
    assert!(matches!(reaction_window(9, 6, Some(0)), ReactionWindow::Checkpoint(0)));
}
