// What a caller without the right to read learns from the answer to its arm.

use crate::row_support::*;
use vstd::prelude::*;

verus! {

/// What one operation answers where the row that it names is there or not.
pub(crate) open spec fn answer(part: RestsOn, present: bool) -> bool {
    match part {
        RestsOn::Request => true,
        RestsOn::Stored => present,
        RestsOn::Presence { given } => given || present,
    }
}

pub(crate) open spec fn answers(arm: Seq<RestsOn>, present: spec_fn(int) -> bool) -> Seq<bool> {
    Seq::new(arm.len(), |i: int| answer(arm[i], present(i)))
}

/// An arm that needs no right to read has one answer, whatever is stored.
pub(crate) fn an_arm_without_the_right_learns_nothing(arm: &[RestsOn])
{
    let out = tells_of_rows(arm);
    proof {
        if !out {
            assert forall|one: spec_fn(int) -> bool, other: spec_fn(int) -> bool|
                #[trigger] answers(arm@, one) == #[trigger] answers(arm@, other) by
            {
                assert forall|i: int| 0 <= i < arm@.len() implies answer(arm@[i], one(i)) == answer(arm@[i], other(i)) by {
                    assert(!stored(arm@[i]));
                }
                assert(answers(arm@, one) =~= answers(arm@, other));
            }
        }
    }
}

/// An arm that needs the right does tell of a row: some store gives it another answer. So no caller is asked for too much.
pub(crate) fn an_arm_with_the_right_tells_of_a_row(arm: &[RestsOn])
{
    let out = tells_of_rows(arm);
    proof {
        if out {
            let i = choose|i: int| 0 <= i < arm@.len() && stored(#[trigger] arm@[i]);
            let there: spec_fn(int) -> bool = |_i: int| true;
            let gone: spec_fn(int) -> bool = |_i: int| false;
            assert(answers(arm@, there)[i] && !answers(arm@, gone)[i]);
        }
    }
}

}
