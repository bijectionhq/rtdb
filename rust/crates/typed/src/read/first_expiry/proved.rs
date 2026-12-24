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
    fn an_open_place_withholds_only_a_later_first_expiry() {
        let told = |places: &[Place]| tell(places.iter().fold(Proved { first: None, open: None }, |proved, place| settle(proved, *place)));
        assert_eq!(told(&[]), Told::Absent);
        assert_eq!(told(&[Place::Nothing, Place::First(9), Place::First(7), Place::Nothing]), Told::At(7));
        assert_eq!(told(&[Place::Open(7), Place::First(7), Place::Open(8)]), Told::At(7));
        assert_eq!(told(&[Place::First(7), Place::Open(6), Place::Open(8)]), Told::Unknown(6));
        assert_eq!(told(&[Place::Open(6), Place::Nothing]), Told::Unknown(6));
    }
}
