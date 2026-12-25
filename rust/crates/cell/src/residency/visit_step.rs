//! When the writer tick parks a held seat, and when it visits the seat next.
//!
//! Every time is in nanoseconds from the moment of the decision, so a time that passed is negative or zero. The Verus area
//! `visit_step` proves that a seat in use is never due to park, that no visit comes later than what is owed, and that a seat
//! which cannot park is not visited without a pause.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{arithmetic::mul::{lemma_mul_nonnegative, lemma_mul_upper_bound}, prelude::*};

/// What a seat is used for right now.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum SeatUse {
    /// Requests run on it, or a park does.
    Busy,
    /// `since`: when its last use ended, if it had one.
    Idle { since: Option<i64> },
}

/// The pauses of the writer tick.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Pauses {
    /// Before a visit that repeats an unfinished chore.
    pub(crate) again: i64,
    /// Before any visit that is not a park.
    pub(crate) least: i64,
    /// How long a seat's head may stay unread where nothing else visits the seat.
    pub(crate) unread: i64,
}

/// What asks for the next visit of a seat.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Owed {
    /// When the writer's segment is due to roll.
    pub(crate) roll: Option<i64>,
    /// The visit left a chore undone. The seat does not park before it is done.
    pub(crate) again: bool,
    pub(crate) park: Option<i64>,
    /// When the head is due to be read again, and when it was read last.
    pub(crate) standing_due: i64,
    pub(crate) standing_read: i64,
}

/// How many nanoseconds an idle seat stays where `open` of `most` places are taken, or `None` where it stays for all of `base`.
/// Above three quarters the time falls evenly to a twentieth of `base` at the last place. It is never below `least`, unless
/// `base` is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> most > 0 && 4 * open <= 3 * most,
        out matches Some(pause) ==> pause <= base,
        out matches Some(pause) ==> pause >= least || pause == base,
        out matches Some(pause) ==> pause == base || pause == least
            || pause == if open >= most { base * 5 / 100 } else { base * (385 * most - 380 * open) / (100 * most) },
))]
pub(crate) fn crowded_pause(base: u64, least: u64, open: u32, most: u32) -> Option<u64> {
    if most > 0 && 4 * (open as u64) <= 3 * (most as u64) { return None; }
    let (share, whole): (u64, u64) = if open >= most {
        (5, 100)
    } else {
        (385 * (most as u64) - 380 * (open as u64), 100 * (most as u64))
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_mul_nonnegative(base as int, share as int);
        lemma_mul_upper_bound(base as int, 0xffff_ffff_ffff_ffff, share as int, 385int * 0xffff_ffff);
    }
    let shared = (base as u128) * (share as u128) / (whole as u128);
    if shared >= base as u128 { return Some(base); }
    let shared = shared as u64;
    let pause = if shared > least { shared } else { least };
    Some(if pause < base { pause } else { base })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if a <= b { a } else { b }))]
fn earlier(a: i64, b: i64) -> i64 { if a <= b { a } else { b } }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if a <= b { b } else { a }))]
fn later(a: i64, b: i64) -> i64 { if a <= b { b } else { a } }

/// `pause` after `at`, or the last time there is. A negative pause is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= at,
        pause >= 0 && at + pause <= i64::MAX ==> out == at + pause,
        pause >= 0 && at + pause > i64::MAX ==> out == i64::MAX,
        pause < 0 ==> out == at,
))]
fn after(at: i64, pause: i64) -> i64 {
    if pause <= 0 {
        at
    } else if at > i64::MAX - pause {
        i64::MAX
    } else {
        at + pause
    }
}

/// When a seat is due to park. `erase_only`: it is held only for one erase. `idle_for`: how long an idle seat stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> used is Busy,
        used is Idle && erase_only ==> out == Some(0i64),
        !erase_only && used == (SeatUse::Idle { since: None }) ==> out == Some(0i64),
        !erase_only ==> (used matches SeatUse::Idle { since: Some(since) } ==>
            out->0 >= since
            && (idle_for >= 0 && since + idle_for <= i64::MAX ==> out->0 == since + idle_for)),
))]
pub(crate) fn park_at(used: SeatUse, erase_only: bool, idle_for: i64) -> Option<i64> {
    match used {
        SeatUse::Busy => None,
        SeatUse::Idle { since } => {
            if erase_only { return Some(0); }
            match since {
                None => Some(0),
                Some(since) => Some(after(since, idle_for)),
            }
        }
    }
}

/// When a seat that stays held is visited next.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires pauses.least >= 0,
    ensures
        out >= 0,
        // Nothing owed waits longer than the least pause beyond its time.
        owed.roll matches Some(roll) ==> out <= roll || out <= pauses.least,
        owed.again ==> out <= pauses.again || out <= pauses.least,
        !owed.again ==> (owed.park matches Some(park) ==> out <= park || out == 0),
        pauses.unread >= 0 ==> out <= owed.standing_due || out <= owed.standing_read + pauses.unread || out <= pauses.least,
        // Only a park may follow at once.
        owed.again || owed.park is None ==> out >= pauses.least,
))]
pub(crate) fn next_visit(owed: Owed, pauses: Pauses) -> i64 {
    let mut next = later(later(owed.standing_due, after(owed.standing_read, pauses.unread)), pauses.least);
    if let Some(roll) = owed.roll {
        next = earlier(next, later(roll, pauses.least));
    }
    if owed.again {
        next = earlier(next, later(pauses.again, pauses.least));
    } else if let Some(park) = owed.park {
        next = earlier(next, park);
    }
    later(next, 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    const PAUSES: Pauses = Pauses { again: 20, least: 5, unread: 60 };
    const QUIET: Owed = Owed { roll: None, again: false, park: None, standing_due: 10, standing_read: 0 };

    #[test]
    fn a_seat_parks_once_it_was_idle_long_enough() {
        assert_eq!(park_at(SeatUse::Busy, false, 30), None);
        assert_eq!(park_at(SeatUse::Busy, true, 30), None);
        assert_eq!(park_at(SeatUse::Idle { since: Some(-10) }, false, 30), Some(20));
        assert_eq!(park_at(SeatUse::Idle { since: None }, false, 30), Some(0), "a seat that was never used parks at once");
        assert_eq!(park_at(SeatUse::Idle { since: Some(-10) }, true, 30), Some(0), "so does one held for an erase that ended");
        assert_eq!(park_at(SeatUse::Idle { since: Some(1) }, false, i64::MAX), Some(i64::MAX));
    }

    #[test]
    fn a_crowded_node_keeps_an_idle_seat_for_less_time() {
        assert_eq!(crowded_pause(1_000, 10, 75, 100), None);
        assert_eq!(crowded_pause(1_000, 10, 80, 100), Some(810));
        assert_eq!(crowded_pause(1_000, 10, 90, 100), Some(430));
        assert_eq!(crowded_pause(1_000, 10, 100, 100), Some(50));
        assert_eq!(crowded_pause(1_000, 10, 7, 0), Some(50), "a node without places is full");
        assert_eq!(crowded_pause(1_000, 200, 100, 100), Some(200));
        assert_eq!(crowded_pause(100, 200, 100, 100), Some(100), "no pause grows");
        assert_eq!(crowded_pause(u64::MAX, 0, u32::MAX, u32::MAX - 1), Some(u64::MAX / 20));
    }

    #[test]
    fn the_first_thing_owed_sets_the_next_visit() {
        assert_eq!(next_visit(QUIET, PAUSES), 60, "an unvisited seat still reads its head");
        assert_eq!(next_visit(Owed { roll: Some(40), ..QUIET }, PAUSES), 40);
        assert_eq!(next_visit(Owed { roll: Some(-3), ..QUIET }, PAUSES), 5, "an overdue roll waits for the least pause");
        assert_eq!(next_visit(Owed { park: Some(30), roll: Some(40), ..QUIET }, PAUSES), 30);
        assert_eq!(next_visit(Owed { park: Some(-1), ..QUIET }, PAUSES), 0, "an overdue park does not");
        assert_eq!(next_visit(Owed { park: Some(-1), again: true, ..QUIET }, PAUSES), 20, "a seat with a chore left does not park");
    }
}
