//! When no process acknowledges an append under an older generation of admitted builds any more. Verus area `control_words`.
//!
//! Each process judges its own term, and no keeper refuses for it. So a floor that moved permits nothing by itself. A process
//! that paused between its check and its send can still make a record durable, until the seal of an admitted successor fences
//! the segment.

#![allow(unexpected_cfgs)]

use rtdb_store::register::Ruling;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The numbers of the record. No append under a generation below `floor` is acknowledged any more.
pub(super) struct HeldFloor {
    pub(super) generation: u64,
    pub(super) floor: u64,
    pub(super) closes_after_micros: Option<i64>,
}

/// The floor and the wait that a round leaves.
pub(super) struct NextFloor {
    pub(super) floor: u64,
    pub(super) closes_after_micros: Option<i64>,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> expected + 1 <= u64::MAX))]
pub(super) fn generation_available(expected: u64) -> bool {
    expected != u64::MAX
}

/// Numbered edits treat equal content at either the seen generation or its successor as a repeat.
/// For admission only the successor can be a repeat, even if an operator submits the same list.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (held != expected && same_revisions)))]
pub(super) fn replay_candidate(held: u64, expected: u64, same_revisions: bool) -> bool {
    same_revisions && held != expected
}

/// No keeper observation from before an edit can settle the new generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.closes_after_micros is None,
    out.floor == match current { Some(floor) => floor, None => 0 },
))]
pub(super) fn opening_floor(current: Option<u64>) -> NextFloor {
    let floor = match current { Some(previous) => previous, None => 0 };
    NextFloor { floor, closes_after_micros: None }
}

/// The last instant, by the clock of a keeper that runs `behind_micros` late, at which an observation made at `hi_micros` can
/// still serve a check, `term_micros` later at most.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (
    if hi_micros as int + term_micros as int + behind_micros as int > i64::MAX as int { i64::MAX as int }
    else { hi_micros as int + term_micros as int + behind_micros as int }
)))]
// lean-link: control_words = RTDB.Cell.StoreAdmission.acceptanceEnd
pub(super) fn last_acceptance(hi_micros: i64, term_micros: u32, behind_micros: u64) -> i64 {
    let last = hi_micros as i128 + term_micros as i128 + behind_micros as i128;
    if last > i64::MAX as i128 { i64::MAX } else { last as i64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (closes < lo_micros)))]
// lean-link: control_words = RTDB.Cell.StoreAdmission.waitComplete
pub(super) fn wait_complete(lo_micros: i64, closes: i64) -> bool {
    lo_micros > closes
}

/// Judges a keeper round `[lo_micros, hi_micros]` that began after the generation `judged` was read.
///
/// An observation of an older generation began before this one was recorded, so its keeper time is at most the round's upper
/// bound and its ceiling at most one term later. The first round fixes the end of that wait. Only a round that starts beyond
/// it moves the floor. A record that moved to another generation is left alone.
/// A write carries the exact record read by the exchange so that only its floor and wait are replaced.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !(out is Refuse),
    out matches Ruling::Write((record, next)) ==> held matches Some((read, held))
        && record == read && held.generation == judged && held.floor != held.generation
        && match held.closes_after_micros {
            None => next.floor == held.floor && (next.closes_after_micros matches Some(closes)
                && closes == (if hi_micros + term_micros + behind_micros > i64::MAX { i64::MAX as int }
                    else { hi_micros + term_micros + behind_micros })),
            Some(closes) => lo_micros > closes && next.floor == held.generation && next.closes_after_micros is None,
        },
    held matches Some((_, held)) && held.generation == judged && held.floor != held.generation
        && (held.closes_after_micros matches Some(closes) ==> lo_micros > closes) ==> out is Write,
))]
pub(super) fn settling<T, R>(
    held: Option<(T, HeldFloor)>, judged: u64, lo_micros: i64, hi_micros: i64, term_micros: u32, behind_micros: u64,
) -> Ruling<(T, NextFloor), R> {
    let Some((record, held)) = held else { return Ruling::Keep };
    if held.generation != judged || held.floor == held.generation {
        return Ruling::Keep;
    }
    match held.closes_after_micros {
        None => Ruling::Write((record, NextFloor {
            floor: held.floor, closes_after_micros: Some(last_acceptance(hi_micros, term_micros, behind_micros)),
        })),
        Some(closes) => if wait_complete(lo_micros, closes) {
            Ruling::Write((record, NextFloor { floor: held.generation, closes_after_micros: None }))
        } else {
            Ruling::Keep
        },
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_saturated_wait_cannot_be_passed_by_a_representable_round() {
    let held = HeldFloor { generation: 4, floor: 2, closes_after_micros: None };
    let Ruling::Write((record, waiting)) = settling::<_, ()>(Some((17, held)), 4, 0, i64::MAX - 2, 1, 2) else { panic!() };
    assert_eq!(record, 17);
    assert_eq!((waiting.floor, waiting.closes_after_micros), (2, Some(i64::MAX)));
    let armed = HeldFloor { generation: 4, floor: waiting.floor, closes_after_micros: waiting.closes_after_micros };
    assert!(matches!(settling::<_, ()>(Some((record, armed)), 4, i64::MAX, i64::MAX, 1, 2), Ruling::Keep));
    assert_eq!(last_acceptance(i64::MIN, 0, u64::MAX), i64::MAX);
}
