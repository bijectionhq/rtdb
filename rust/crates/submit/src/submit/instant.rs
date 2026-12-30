//! The instants a write names, resolved at its commit's assigned time.

#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;

use rtdb_schema::model::ValidTime;

#[cfg(verus_keep_ghost)]
use rtdb_schema::model::valid_time::made;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A literal instant or an offset from the assigned commit time.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize)))]
pub enum Instant {
    At(i64),
    CommitTime { plus_micros: i64 },
}

#[cfg(verus_keep_ghost)]
verus! {
/// The instant at a commit of this time. An offset stops at either end of time.
pub open spec fn resolved(instant: Instant, time: Timestamp) -> i64 {
    match instant {
        Instant::At(micros) => micros,
        Instant::CommitTime { plus_micros } => {
            let sum = time.0 + plus_micros;
            if sum < i64::MIN { i64::MIN } else if sum > i64::MAX { i64::MAX } else { sum as i64 }
        }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Instant {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == resolved(self, time)))]
    pub fn at_commit(self, time: Timestamp) -> i64 {
        match self {
            Self::At(micros) => micros,
            Self::CommitTime { plus_micros } => match time.0.checked_add(plus_micros) {
                Some(at) => at,
                None => if plus_micros < 0 { i64::MIN } else { i64::MAX },
            },
        }
    }

    /// The interval a retract names, open where it names no edge. `None` for one that holds nowhere.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == made(
            match from { Some(bound) => resolved(bound, time), None => i64::MIN },
            match to { Some(bound) => Some(resolved(bound, time)), None => None },
        ),
    ))]
    #[allow(clippy::manual_map)] // The contract needs the explicit match.
    pub fn retract_interval(from: Option<Self>, to: Option<Self>, time: Timestamp) -> Option<ValidTime> {
        let from = match from {
            Some(bound) => bound.at_commit(time),
            None => i64::MIN,
        };
        let to = match to {
            Some(bound) => Some(bound.at_commit(time)),
            None => None,
        };
        ValidTime::new(from, to)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_offset_from_the_commit_stops_at_the_ends_of_time() {
        let at = |time, plus_micros| Instant::CommitTime { plus_micros }.at_commit(Timestamp(time));
        assert_eq!(at(5, -7), -2);
        assert_eq!(at(i64::MAX - 1, 9), i64::MAX);
        assert_eq!(at(i64::MIN + 1, -9), i64::MIN);
    }
}
