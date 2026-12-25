//! By when a file must be rewritten for the closed units that it may hold. Verus area `due_units`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A closed unit that is looked for, and the legal deadline of its erase in microseconds.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Due {
    pub(crate) unit: [u8; 32],
    pub(crate) erase_by: i64,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn can_answer<F: Fn(&[u8; 32]) -> bool>(asked: F) -> bool {
    forall|unit: &[u8; 32]| #[trigger] call_requires(asked, (unit,))
}

/// The evidence can answer `may` when it is asked whether the file may hold `unit`.
pub(crate) open spec fn answered<F: Fn(&[u8; 32]) -> bool>(asked: F, unit: [u8; 32], may: bool) -> bool {
    call_ensures(asked, (&unit,), may)
}

}

/// The earliest deadline of the units of `due` that the file may hold. `None` says that it holds none of them, so each unit has
/// been ruled out by itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires can_answer(asked),
    ensures
        out is None ==> forall|i: int| 0 <= i < due@.len() ==> answered(asked, (#[trigger] due@[i]).unit, false),
        out matches Some(by) ==> {
            &&& forall|i: int| 0 <= i < due@.len() ==> by <= (#[trigger] due@[i]).erase_by || answered(asked, due@[i].unit, false)
            &&& exists|i: int| 0 <= i < due@.len() && answered(asked, (#[trigger] due@[i]).unit, true) && by == due@[i].erase_by
        },
))]
pub(crate) fn earliest_due<F: Fn(&[u8; 32]) -> bool>(due: &[Due], asked: F) -> Option<i64> {
    let mut earliest: Option<i64> = None;
    let mut read: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            read <= due@.len(), can_answer(asked),
            earliest is None ==> forall|i: int| 0 <= i < read ==> answered(asked, (#[trigger] due@[i]).unit, false),
            earliest matches Some(by) ==> {
                &&& forall|i: int| 0 <= i < read ==> by <= (#[trigger] due@[i]).erase_by || answered(asked, due@[i].unit, false)
                &&& exists|i: int| 0 <= i < read && answered(asked, (#[trigger] due@[i]).unit, true) && by == due@[i].erase_by
            },
        decreases due@.len() - read,
    ))]
    while read < due.len() {
        let one = due[read];
        if asked(&one.unit) {
            earliest = match earliest {
                Some(by) if by <= one.erase_by => Some(by),
                _ => Some(one.erase_by),
            };
        }
        read += 1;
    }
    earliest
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_units_that_the_file_may_hold_set_its_deadline() {
        let due = [Due { unit: [1; 32], erase_by: 5 }, Due { unit: [2; 32], erase_by: 9 }, Due { unit: [3; 32], erase_by: 7 }];
        assert_eq!(earliest_due(&due, |_| true), Some(5));
        assert_eq!(earliest_due(&due, |unit| unit[0] != 1), Some(7));
        assert_eq!((earliest_due(&due, |_| false), earliest_due(&[], |_| true)), (None, None));
    }
}
