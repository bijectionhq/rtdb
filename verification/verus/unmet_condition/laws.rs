// What the refusal of a guard means: the guard could never fail.

use crate::unmet::*;
use vstd::prelude::*;

verus! {

/// `meets` says which conjuncts one row meets. It meets none that no row can meet.
pub open spec fn of_a_row(meets: Seq<bool>, conjuncts: Seq<Conjunct>) -> bool {
    &&& meets.len() == conjuncts.len()
    &&& forall|i: int| 0 <= i < conjuncts.len() && unmeetable(#[trigger] conjuncts[i]) ==> !meets[i]
}

/// A refused condition selects no row at all, so an absence guard over it holds whatever is stored.
pub fn a_refused_guard_could_never_fail(conjuncts: &[Conjunct], alone: bool, Ghost(meets): Ghost<Seq<bool>>)
    requires of_a_row(meets, conjuncts@),
{
    let out = first_refused(conjuncts, alone);
    proof {
        if let Some(at) = out {
            assert(unmeetable(conjuncts@[at as int]));
            assert(!meets[at as int]);
        }
    }
    assert(out is Some ==> exists|i: int| 0 <= i < meets.len() && !#[trigger] meets[i]);
}

/// A condition of which a row can meet every conjunct is never refused.
pub fn a_condition_that_a_row_can_meet_passes(conjuncts: &[Conjunct], alone: bool)
    requires forall|i: int| 0 <= i < conjuncts@.len() ==> !unmeetable(#[trigger] conjuncts@[i]),
{
    let out = first_refused(conjuncts, alone);
    assert(out is None);
}

/// A condition of one test is refused exactly where no row meets it.
pub fn a_lone_test_is_refused_where_no_row_meets_it(conjuncts: &[Conjunct])
    requires conjuncts@.len() == 1,
{
    let out = first_refused(conjuncts, true);
    assert(out is Some == unmeetable(conjuncts@[0]));
}

}
