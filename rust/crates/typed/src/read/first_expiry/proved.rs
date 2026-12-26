//! What the pages of an expiry index prove of the first expiry of a selection.
//!
//! Each place is searched below the first expiry already found. A place gives its own first expiry, or shows that it has none
//! there, or stays open from some instant on because the read reached its limit. The Verus area is `first_expiry`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the search of one place proved.
#[derive(Clone, Copy)]
pub enum Place {
    /// The first expiry of the place.
    First(i64),
    /// No row of the place expires before the instant at which its search ended.
    Nothing,
    /// No row of the place expires before this instant. The rest was not read.
    Open(i64),
}

/// A completed search of this place, or the exact key after which to resume.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Window<K> {
    Stop(Place),
    After(K),
}

/// What the places searched so far prove together.
#[derive(Clone, Copy)]
pub struct Proved {
    pub first: Option<i64>,
    /// The earliest instant from which some place was not read.
    pub open: Option<i64>,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Told {
    At(i64),
    Absent,
    /// No row expires before this instant, and more was not proved.
    Unknown(i64),
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: first_expiry = RTDB.Read.ExpirySeek.nextInstant
pub open spec fn next_instant(instant: i64, found: Option<i64>) -> bool {
    match found {
        None => instant == i64::MAX,
        Some(next) => next == instant + 1 && next <= i64::MAX,
    }
}

// lean-link: first_expiry = RTDB.Read.ExpirySeek.remaining
pub open spec fn after_examining(before: usize, examined: usize, left: usize) -> bool {
    (before <= examined && left == 0) || before == left + examined
}

pub open spec fn least(held: Option<i64>, at: i64, out: Option<i64>) -> bool {
    match out {
        None => false,
        Some(out) => out <= at && (held matches Some(held) ==> out <= held) && (out == at || held == Some(out)),
    }
}

pub open spec fn settled(proved: Proved, place: Place, out: Proved) -> bool {
    match place {
        Place::First(at) => least(proved.first, at, out.first) && out.open == proved.open,
        Place::Nothing => out == proved,
        Place::Open(from) => least(proved.open, from, out.open) && out.first == proved.first,
    }
}

pub open spec fn told(proved: Proved, out: Told) -> bool {
    match out {
        Told::At(at) => proved.first == Some(at) && (proved.open matches Some(open) ==> at <= open),
        Told::Absent => proved.first is None && proved.open is None,
        Told::Unknown(from) => proved.open == Some(from) && (proved.first matches Some(first) ==> from < first),
    }
}

}

/// Both open lower bounds and inclusive upper bounds need the next representable key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures next_instant(instant, out)))]
pub fn successor(instant: i64) -> Option<i64> {
    if instant == i64::MAX { None } else { Some(instant + 1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= remaining, out <= page, out == remaining || out == page,
))]
pub fn wanted(remaining: usize, page: usize) -> usize {
    if remaining < page { remaining } else { page }
}

/// Retired and superseded entries count even when the window returned no candidates.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures after_examining(before, examined, out)))]
pub fn entries_left(before: usize, examined: usize) -> usize {
    if examined >= before { 0 } else { before - examined }
}

/// A confirmed expiry wins even on the last page. A missing resume key alone cannot prove absence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Window::Stop(Place::First(at)) => found == Some(at),
        Window::Stop(Place::Nothing) => found is None && exhausted,
        Window::Stop(Place::Open(from)) => found is None && !exhausted && last is None && from == reached,
        Window::After(key) => found is None && !exhausted && last == Some(key),
    },
))]
pub fn after_window<K>(found: Option<i64>, exhausted: bool, last: Option<K>, reached: i64) -> Window<K> {
    if let Some(at) = found { return Window::Stop(Place::First(at)); }
    if exhausted { return Window::Stop(Place::Nothing); }
    match last {
        Some(key) => Window::After(key),
        None => Window::Stop(Place::Open(reached)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures least(held, at, Some(out))))]
fn earlier(held: Option<i64>, at: i64) -> i64 {
    match held {
        Some(held) => if held <= at { held } else { at },
        None => at,
    }
}

/// Adds what the search of one more place proved.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures settled(proved, place, out)))]
pub fn settle(proved: Proved, place: Place) -> Proved {
    match place {
        Place::First(at) => Proved { first: Some(earlier(proved.first, at)), open: proved.open },
        Place::Nothing => proved,
        Place::Open(from) => Proved { first: proved.first, open: Some(earlier(proved.open, from)) },
    }
}

/// The answer once every place was searched.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures told(proved, out)))]
pub fn tell(proved: Proved) -> Told {
    match (proved.first, proved.open) {
        (None, None) => Told::Absent,
        (Some(first), None) => Told::At(first),
        (None, Some(open)) => Told::Unknown(open),
        (Some(first), Some(open)) => if open < first { Told::Unknown(open) } else { Told::At(first) },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_seek_can_include_the_greatest_instant_but_cannot_start_after_it() {
        assert_eq!(successor(i64::MAX - 1), Some(i64::MAX));
        assert_eq!(successor(i64::MAX), None);
        assert_eq!(successor(-1), Some(0));
    }

    #[test]
    fn a_missing_resume_key_proves_nothing_without_exhaustion() {
        assert!(matches!(after_window(Some(9), true, Some(4), 7), Window::Stop(Place::First(9))));
        assert!(matches!(after_window(None, true, Some(4), 7), Window::Stop(Place::Nothing)));
        assert!(matches!(after_window(None, false, Some(4), 7), Window::After(4)));
        assert!(matches!(after_window::<u8>(None, false, None, 7), Window::Stop(Place::Open(7))));
        assert_eq!(wanted(usize::MAX, 32), 32);
        assert_eq!(wanted(entries_left(37, 32), 32), 5);
        assert_eq!(entries_left(5, 5), 0);
        assert_eq!(entries_left(5, usize::MAX), 0);
    }

    #[test]
    fn an_open_place_withholds_only_a_later_first_expiry() {
        let told = |places: &[Place]| tell(places.iter().fold(Proved { first: None, open: None }, |proved, place| settle(proved, *place)));
        assert_eq!(told(&[]), Told::Absent);
        assert_eq!(told(&[Place::Nothing, Place::First(9), Place::First(7), Place::Nothing]), Told::At(7));
        assert_eq!(told(&[Place::Open(7), Place::First(7), Place::Open(8)]), Told::At(7));
        assert_eq!(told(&[Place::First(7), Place::Open(6), Place::Open(8)]), Told::Unknown(6));
        assert_eq!(told(&[Place::Open(6), Place::Nothing]), Told::Unknown(6));
    }
}
