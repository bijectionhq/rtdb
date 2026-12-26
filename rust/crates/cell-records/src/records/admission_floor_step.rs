//! When keepers may refuse every append of an older generation of admitted builds. Verus area `control_words`.

#![allow(unexpected_cfgs)]

use rtdb_store::register::Ruling;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The numbers of the record. No append under a generation below `floor` is accepted.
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

/// The last instant at which a keeper that runs `behind_micros` late may accept an append that was allowed at `hi_micros`
/// for `term_micros`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    hi_micros + term_micros + behind_micros <= i64::MAX ==> out == hi_micros + term_micros + behind_micros,
    hi_micros + term_micros + behind_micros > i64::MAX ==> out == i64::MAX,
))]
pub(super) fn last_acceptance(hi_micros: i64, term_micros: u32, behind_micros: u64) -> i64 {
    let last = hi_micros as i128 + term_micros as i128 + behind_micros as i128;
    if last > i64::MAX as i128 { i64::MAX } else { last as i64 }
}

/// Judges a keeper round `[lo_micros, hi_micros]` that began after the generation `judged` was read.
///
/// An observation of an older generation began before this one was recorded, so its keeper time is at most the round's upper
/// bound and its ceiling at most one term later. The first round fixes the end of that wait. Only a round that starts beyond
/// it moves the floor. A record that moved to another generation is left alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !(out is Refuse),
    out matches Ruling::Write(next) ==> held matches Some(held) && held.generation == judged && held.floor != held.generation
        && match held.closes_after_micros {
            None => next.floor == held.floor && (next.closes_after_micros matches Some(closes)
                && (hi_micros + term_micros + behind_micros <= closes || closes == i64::MAX)),
            Some(closes) => lo_micros > closes && next.floor == held.generation && next.closes_after_micros is None,
        },
    held matches Some(held) && held.generation == judged && held.floor != held.generation
        && (held.closes_after_micros matches Some(closes) ==> lo_micros > closes) ==> out is Write,
))]
pub(super) fn settling<R>(
    held: Option<HeldFloor>, judged: u64, lo_micros: i64, hi_micros: i64, term_micros: u32, behind_micros: u64,
) -> Ruling<NextFloor, R> {
    let Some(held) = held else { return Ruling::Keep };
    if held.generation != judged || held.floor == held.generation {
        return Ruling::Keep;
    }
    match held.closes_after_micros {
        None => Ruling::Write(NextFloor {
            floor: held.floor, closes_after_micros: Some(last_acceptance(hi_micros, term_micros, behind_micros)),
        }),
        Some(closes) if lo_micros > closes => Ruling::Write(NextFloor { floor: held.generation, closes_after_micros: None }),
        Some(_) => Ruling::Keep,
    }
}
