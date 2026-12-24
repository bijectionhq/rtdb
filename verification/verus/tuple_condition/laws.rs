//! A comparison that is planned as safe fails for no row, and the order of its terms never decides whether a condition fails.

use vstd::prelude::*;

use crate::{connective::{and_then, nothing_said, Connective, Said}, kind::{allows, Kind}};

verus! {

/// TUPLE-CONDITION-1. The planner knows two columns by their types, and the row holds one value of each. Where the planner says
/// that the columns compare, the values do, by the same table.
fn a_safe_comparison_fails_for_no_row(left: Kind, right: Kind, held_left: Kind, held_right: Kind) -> (out: bool)
    requires allows(left, held_left), allows(right, held_right),
    ensures out,
{
    !left.compares(right) || held_left.compares(held_right)
}

/// TUPLE-CONDITION-2. A CASE or a COALESCE gives the value of one of its branches. A comparison that is safe for what is known of
/// both together is safe for the branch that a row takes.
fn a_safe_choice_fails_for_no_branch(first: Kind, second: Kind, takes_first: bool, other: Kind) -> (out: bool)
    ensures out,
{
    let taken = if takes_first { first } else { second };
    let either = first.or(second);
    proof {
        assert(allows(first, first) && allows(second, second));
        assert(allows(either, taken));
    }
    !either.compares(other) || taken.compares(other)
}

/// What a list of terms says as a whole.
pub open spec fn all_said(decisive: bool, terms: Seq<Result<Option<bool>, u8>>) -> Said {
    Said {
        decisive,
        decided: exists|i: int| 0 <= i < terms.len() && #[trigger] terms[i] == Ok::<Option<bool>, u8>(Some(decisive)),
        unknown: exists|i: int| 0 <= i < terms.len() && #[trigger] terms[i] == Ok::<Option<bool>, u8>(None),
        failed: exists|i: int| 0 <= i < terms.len() && (#[trigger] terms[i]) is Err,
    }
}

proof fn one_more_term(decisive: bool, terms: Seq<Result<Option<bool>, u8>>, n: int)
    requires 0 <= n < terms.len(),
    ensures all_said(decisive, terms.take(n + 1)) == and_then(all_said(decisive, terms.take(n)), terms[n]),
{
    let (before, after) = (terms.take(n), terms.take(n + 1));
    assert(after[n] == terms[n]);
    assert forall|i: int| 0 <= i < n implies #[trigger] before[i] == after[i] by {}
    assert forall|i: int| 0 <= i < n implies #[trigger] after[i] == before[i] by {}
}

/// TUPLE-CONDITION-3. An AND is false where a term is false, also beside one that fails. It fails only where a term fails and
/// none is false. An OR is the same with true. The answer speaks of the terms and not of their order, so each order of the
/// same terms gives the same truth or a failure.
fn the_order_of_the_terms_decides_nothing(terms: &Vec<Result<Option<bool>, u8>>, is_and: bool) -> (out: Result<Option<bool>, u8>)
    ensures
        ({
            let said = all_said(!is_and, terms@);
            if said.decided { out == Ok::<Option<bool>, u8>(Some(!is_and)) }
            else if said.failed { out is Err }
            else { out == Ok::<Option<bool>, u8>(if said.unknown { None } else { Some(is_and) }) }
        }),
{
    let mut connective = if is_and { Connective::and() } else { Connective::or() };
    let mut i: usize = 0;
    while i < terms.len()
        invariant
            i <= terms@.len(),
            connective.said() == all_said(!is_and, terms@.take(i as int)),
        decreases terms@.len() - i,
    {
        proof { one_more_term(!is_and, terms@, i as int); }
        connective.take(terms[i]);
        i += 1;
    }
    proof { assert(terms@.take(terms@.len() as int) =~= terms@); }
    connective.finish()
}

}
