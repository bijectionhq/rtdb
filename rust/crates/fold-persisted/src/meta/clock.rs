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
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        bound(out) >= bound(left), bound(out) >= bound(right),
        out == left || out == right,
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
))]
pub(super) fn predecessor(
    decision: Option<Timestamp>, witness: Option<Timestamp>, restore: Option<Timestamp>,
) -> Option<Timestamp> {
    latest(latest(decision, witness), restore)
}

#[cfg(test)]
mod tests {
    use super::*;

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
