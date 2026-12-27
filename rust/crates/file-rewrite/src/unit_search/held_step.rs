//! By when a file must be rewritten for the closed units that it may hold. Verus area `due_units`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A closed unit that is looked for, and the legal deadline of its erase in microseconds.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Due {
    pub unit: [u8; 32],
    pub erase_by: i64,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn can_answer<F: Fn(&[u8; 32]) -> bool>(asked: F) -> bool {
    forall|unit: &[u8; 32]| #[trigger] call_requires(asked, (unit,))
}

/// The evidence can answer `may` when it is asked whether the file may hold `unit`.
pub open spec fn answered<F: Fn(&[u8; 32]) -> bool>(asked: F, unit: [u8; 32], may: bool) -> bool {
    call_ensures(asked, (&unit,), may)
}

}

/// Only negative evidence rules out a unit. A Bloom miss needs no exact lookup.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires filter != Ok::<bool, E>(false) ==> call_requires(exact, ()),
    ensures
        filter == Ok::<bool, E>(false) ==> !out,
        filter != Ok::<bool, E>(false) ==> call_ensures(exact, (), Some(out))
            || (out && call_ensures(exact, (), None::<bool>)),
))]
pub(super) fn candidate<E, F: FnOnce() -> Option<bool>>(filter: Result<bool, E>, exact: F) -> bool {
    if let Ok(false) = filter { return false; }
    match exact() {
        Some(held) => held,
        None => true,
    }
}

/// A receipt asks only about membership, so every unit has the same deadline.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.unit == unit, out.erase_by == 0))]
pub(super) fn receipt_probe(unit: [u8; 32]) -> Due {
    Due { unit, erase_by: 0 }
}

/// A deadline, including zero, witnesses a hit on either pass.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (deadline is Some),
))]
pub(super) fn has_hit(deadline: Option<i64>) -> bool {
    deadline.is_some()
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
pub fn earliest_due<F: Fn(&[u8; 32]) -> bool>(due: &[Due], asked: F) -> Option<i64> {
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
    fn receipt_probes_preserve_identity_at_deadline_zero() {
        let probe = receipt_probe([7; 32]);
        assert_eq!(probe, Due { unit: [7; 32], erase_by: 0 });
        assert!(has_hit(earliest_due(&[probe], |unit| *unit == [7; 32])));
        assert!(!has_hit(earliest_due(&[probe], |unit| *unit == [8; 32])));
    }

    #[test]
    fn only_a_negative_answer_rules_out_a_unit() {
        assert!(!candidate(Ok::<_, ()>(false), || panic!("a Bloom miss must skip the set")));
        assert!(candidate(Err(()), || None));
        assert!(!candidate(Err(()), || Some(false)));
        assert!(candidate(Ok::<_, ()>(true), || Some(true)));
        assert!(has_hit(Some(0)));
        assert!(!has_hit(None));
    }

    #[test]
    fn only_the_units_that_the_file_may_hold_set_its_deadline() {
        let due = [Due { unit: [1; 32], erase_by: 5 }, Due { unit: [2; 32], erase_by: 9 }, Due { unit: [3; 32], erase_by: 7 }];
        assert_eq!(earliest_due(&due, |_| true), Some(5));
        assert_eq!(earliest_due(&due, |unit| unit[0] != 1), Some(7));
        assert_eq!((earliest_due(&due, |_| false), earliest_due(&[], |_| true)), (None, None));
    }
}
