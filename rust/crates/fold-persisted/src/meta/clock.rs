#![allow(unexpected_cfgs)]

//! A decision, a folded idle witness and a committed restore each constrain
//! the next grant. A missing clock and the minimum real tick are distinct.

use rtdb_value::timestamp::Timestamp;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    pub(crate) open spec fn bound(t: Option<Timestamp>) -> int {
        match t { Some(time) => time.0 as int, None => i64::MIN - 1 }
    }

    pub(crate) open spec fn micros(t: Option<Timestamp>) -> Option<i64> {
        match t { Some(time) => Some(time.0), None => None }
    }

    /// The later of two clocks, where a missing one is below every tick (Lean `History.Time.later`).
    // lean-link: batch_clock = RTDB.Core.History.Time.later
    pub(crate) open spec fn later(left: Option<i64>, right: Option<i64>) -> Option<i64> {
        match left {
            None => right,
            Some(a) => match right {
                None => left,
                Some(b) => if b <= a { left } else { right },
            },
        }
    }

    /// The order time that a read's cut carries (Lean `WriterClock.readOrder`).
    // lean-link: batch_clock = RTDB.System.Compose.WriterClock.readOrder
    pub(super) closed spec fn read_order(
        recorded: Option<i64>, head: Option<i64>, witness: Option<i64>, restore: Option<i64>, moment: Option<i64>,
    ) -> Option<i64> {
        later(later(later(later(head, witness), restore), moment), recorded)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        bound(out) >= bound(left), bound(out) >= bound(right),
        out == left || out == right,
        micros(out) == later(micros(left), micros(right)),
))]
pub(crate) fn latest(left: Option<Timestamp>, right: Option<Timestamp>) -> Option<Timestamp> {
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

/// The order time of a read whose data has the time `recorded`, from the clocks of the head that answers it: the time of
/// its newest batch, its folded witness, its last restore and its census moment. A restore lowers none of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        bound(out) >= bound(recorded),
        bound(out) >= bound(head),
        bound(out) >= bound(witness),
        bound(out) >= bound(restore),
        bound(out) >= bound(moment),
        out == recorded || out == head || out == witness || out == restore || out == moment,
        micros(out) == read_order(micros(recorded), micros(head), micros(witness), micros(restore), micros(moment)),
))]
pub(super) fn order_time(
    recorded: Option<Timestamp>, head: Option<Timestamp>, witness: Option<Timestamp>, restore: Option<Timestamp>,
    moment: Option<Timestamp>,
) -> Option<Timestamp> {
    let ordered = latest(predecessor(head, witness, restore), moment);
    latest(ordered, recorded)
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

    /// Negative control: the restored data time alone is 10, below the batch at 20 that the restore took back.
    #[test]
    fn a_read_takes_the_latest_clock_of_its_head_and_never_less_than_its_data_time() {
        let (restored, undone) = (Some(Timestamp(10)), Some(Timestamp(20)));
        assert_eq!(order_time(restored, undone, None, None, None), undone);
        assert_eq!(order_time(undone, restored, None, None, None), undone);
        assert_eq!(order_time(restored, restored, undone, None, None), undone);
        assert_eq!(order_time(restored, restored, None, undone, None), undone);
        assert_eq!(order_time(restored, restored, None, None, undone), undone);
        assert_eq!(order_time(None, None, None, None, None), None);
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
