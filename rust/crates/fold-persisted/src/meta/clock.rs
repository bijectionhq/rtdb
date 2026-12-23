#![allow(unexpected_cfgs)]

//! A decision, a folded idle witness and a committed restore each constrain
//! the next grant. A missing clock and the minimum real tick are distinct.

use rtdb_value::timestamp::Timestamp;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn bound(t: Option<Timestamp>) -> int {
        match t { Some(time) => time.0 as int, None => i64::MIN - 1 }
    }

    pub(super) open spec fn micros(t: Option<Timestamp>) -> Option<i64> {
        match t { Some(time) => Some(time.0), None => None }
    }

    /// The later of two clocks, where a missing one is below every tick (Lean `History.Time.later`).
    // lean-link: batch_clock = RTDB.Core.History.Time.later
    pub(super) open spec fn later(left: Option<i64>, right: Option<i64>) -> Option<i64> {
        match left {
            None => right,
            Some(a) => match right {
                None => left,
                Some(b) => if b <= a { left } else { right },
            },
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        bound(out) >= bound(left), bound(out) >= bound(right),
        out == left || out == right,
        micros(out) == later(micros(left), micros(right)),
))]
fn latest(left: Option<Timestamp>, right: Option<Timestamp>) -> Option<Timestamp> {
    match (left, right) {
        (Some(a), Some(b)) if a.0 >= b.0 => left,
        (_, Some(_)) => right,
        _ => left,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        bound(out) >= bound(decision),
        bound(out) >= bound(witness),
        bound(out) >= bound(restore),
        out == decision || out == witness || out == restore,
        micros(out) == later(later(micros(decision), micros(witness)), micros(restore)),
))]
pub(super) fn predecessor(
    decision: Option<Timestamp>, witness: Option<Timestamp>, restore: Option<Timestamp>,
) -> Option<Timestamp> {
    latest(latest(decision, witness), restore)
}

/// The strict predecessor of a grant whose decision reads under erases other databases of its lineage chain issued.
/// A whole-row mask is ordered by time first. A write granted at or below an erase it already holds would be
/// acknowledged and read as erased.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        bound(out) >= bound(decision),
        bound(out) >= bound(erased),
        bound(out) >= bound(witness),
        bound(out) >= bound(restore),
        out == decision || out == erased || out == witness || out == restore,
        micros(out) == later(later(later(micros(decision), micros(erased)), micros(witness)), micros(restore)),
))]
pub(super) fn grant_predecessor(
    decision: Option<Timestamp>, erased: Option<Timestamp>, witness: Option<Timestamp>, restore: Option<Timestamp>,
) -> Option<Timestamp> {
    predecessor(latest(decision, erased), witness, restore)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Negative control: without the erase the predecessor is the decision at 10, and a grant at 11 is masked at 20.
    #[test]
    fn a_grant_follows_the_latest_erase_it_reads_under() {
        let (decision, erased) = (Some(Timestamp(10)), Some(Timestamp(20)));
        assert_eq!(grant_predecessor(decision, erased, None, None), erased);
        assert_eq!(grant_predecessor(None, erased, decision, decision), erased);
        assert_eq!(grant_predecessor(erased, decision, None, None), erased);
        assert_eq!(grant_predecessor(decision, None, None, None), decision);
    }

    #[test]
    fn each_clock_can_set_the_predecessor_and_none_is_below_the_first_tick() {
        let minimum = Some(Timestamp(i64::MIN));
        let decision = Some(Timestamp(10));
        let witness = Some(Timestamp(30));
        let marker = Some(Timestamp(40));
        assert_eq!(predecessor(None, None, None), None);
        assert_eq!(predecessor(None, minimum, None), minimum);
        assert_eq!(predecessor(decision, None, minimum), decision);
        assert_eq!(predecessor(decision, witness, None), witness);
        assert_eq!(predecessor(decision, witness, marker), marker);
        assert_eq!(predecessor(None, witness, marker), marker);
        assert_eq!(predecessor(marker, decision, witness), marker);
    }
}
