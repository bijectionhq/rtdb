//! The valid time that a row write names, and the interval that it holds over once its commit time is known.
//!
//! `verification/verus/written_valid_time` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::{time::Interval, timestamp::Timestamp};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ValidTime {
    Literal(Interval),
    Relative { from: ValidTimeBound, to: ValidTimeBound },
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ValidTimeBound {
    Instant(Timestamp),
    /// Microseconds after the commit time.
    TransactionMicros(i64),
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ValidTime {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is Literal)))]
    pub fn is_literal(self) -> bool { matches!(self, Self::Literal(_)) }
}

/// The interval of a row write, or why it has none.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Written {
    Over(Timestamp, Timestamp),
    /// A bound is no timestamp.
    OutOfRange,
    /// The bounds are in the wrong order.
    Reversed(Timestamp, Timestamp),
    Empty,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The bounds that a write names. One without a valid time holds from its commit on.
pub open spec fn named(valid: Option<ValidTime>) -> (ValidTimeBound, ValidTimeBound) {
    match valid {
        None => (ValidTimeBound::TransactionMicros(0), ValidTimeBound::Instant(Timestamp(i64::MAX))),
        Some(ValidTime::Literal(interval)) =>
            (ValidTimeBound::Instant(Timestamp(interval.ends().0)), ValidTimeBound::Instant(Timestamp(interval.ends().1))),
        Some(ValidTime::Relative { from, to }) => (from, to),
    }
}

pub open spec fn micros(bound: ValidTimeBound, time: Timestamp) -> int {
    match bound {
        ValidTimeBound::Instant(at) => at.0 as int,
        ValidTimeBound::TransactionMicros(offset) => time.0 + offset,
    }
}

pub open spec fn fits(micros: int) -> bool { i64::MIN <= micros <= i64::MAX }

pub open spec fn holds_over(valid: Option<ValidTime>, time: Timestamp) -> Written {
    let from = micros(named(valid).0, time);
    let to = micros(named(valid).1, time);
    if !fits(from) || !fits(to) {
        Written::OutOfRange
    } else if from > to {
        Written::Reversed(Timestamp(from as i64), Timestamp(to as i64))
    } else if from == to {
        Written::Empty
    } else {
        Written::Over(Timestamp(from as i64), Timestamp(to as i64))
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(at) ==> at.0 == micros(bound, time),
    out is None ==> !fits(micros(bound, time)),
))]
fn instant(bound: ValidTimeBound, time: Timestamp) -> Option<Timestamp> {
    match bound {
        ValidTimeBound::Instant(at) => Some(at),
        ValidTimeBound::TransactionMicros(offset) => match time.0.checked_add(offset) {
            Some(micros) => Some(Timestamp(micros)),
            None => None,
        },
    }
}

/// The interval of a row write that commits at `time`: from then on where it names none, and never empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == holds_over(valid, time)))]
pub fn written(valid: Option<ValidTime>, time: Timestamp) -> Written {
    let (from, to) = match valid {
        None => (ValidTimeBound::TransactionMicros(0), ValidTimeBound::Instant(Timestamp(i64::MAX))),
        Some(ValidTime::Literal(interval)) => (ValidTimeBound::Instant(interval.lower()), ValidTimeBound::Instant(interval.upper())),
        Some(ValidTime::Relative { from, to }) => (from, to),
    };
    match (instant(from, time), instant(to, time)) {
        (Some(from), Some(to)) => {
            if from.0 > to.0 {
                Written::Reversed(from, to)
            } else if from.0 == to.0 {
                Written::Empty
            } else {
                Written::Over(from, to)
            }
        }
        _ => Written::OutOfRange,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_pair_of_instants_is_literal_and_checked_before_commit() {
        use ValidTimeBound::{Instant, TransactionMicros};
        let at = Instant(Timestamp(4));
        let later = Instant(Timestamp(5));
        let empty = ValidTime::new(at, at).unwrap();
        assert!(empty.is_literal());
        assert_eq!(written(Some(empty), Timestamp(8)), Written::Empty);
        assert_eq!(ValidTime::new(later, at).unwrap_err().code, rtdb_value::errors::INVALID_TEMPORAL_RANGE);
        for (lo, hi) in [
            (TransactionMicros(-1), later),
            (at, TransactionMicros(0)),
            (TransactionMicros(-1), TransactionMicros(0)),
        ] {
            let relative = ValidTime::new(lo, hi).unwrap();
            assert!(!relative.is_literal());
            assert_eq!(written(Some(relative), Timestamp(5)), Written::Over(Timestamp(4), Timestamp(5)));
        }
    }

    #[test]
    fn a_write_holds_over_the_bounds_it_names_at_its_commit() {
        use ValidTimeBound::{Instant, TransactionMicros};
        let at = |from, to, time| written(Some(ValidTime::Relative { from, to }), Timestamp(time));
        assert_eq!(written(None, Timestamp(20)), Written::Over(Timestamp(20), Timestamp::MAX));
        assert_eq!(written(None, Timestamp::MAX), Written::Empty);
        assert_eq!(at(TransactionMicros(-5), Instant(Timestamp(30)), 20), Written::Over(Timestamp(15), Timestamp(30)));
        assert_eq!(at(TransactionMicros(1), TransactionMicros(0), 20), Written::Reversed(Timestamp(21), Timestamp(20)));
        assert_eq!(at(TransactionMicros(1), TransactionMicros(i64::MAX), 1), Written::OutOfRange);
        let literal = Interval::new(Timestamp(3), Timestamp(3)).unwrap();
        assert_eq!(written(Some(ValidTime::Literal(literal)), Timestamp(20)), Written::Empty);
    }
}
