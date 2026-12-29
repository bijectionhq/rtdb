//! Which pairs of a mark a hash of a key may leave out.
//!
//! The mark of a row is the OR of its pairs: a true one wins over a failure, and a failure over an unknown one. A pair counts
//! by its comparison where the condition is true for it, and is false elsewhere. A hash of a key leaves out only pairs whose
//! keys are not equal, so their equality is false or unknown ([`crate::keys::KeyHash`]). [`leaves_out`] says for which
//! equalities such a pair is false whatever else it holds, and `the_hashed_mark_is_the_mark` that the other pairs then give
//! the same mark (Lean `Failures.a_hashed_mark_is_the_mark`). Verus area `mark_pairs` checks the code.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where an equality stands in a mark.
#[derive(Clone, Copy)]
pub enum Place {
    /// A conjunct of the condition, which is asked as a WHERE is.
    Condition,
    /// The comparison itself.
    Comparison,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What an expression gives for a pair: `None` is a failure, and `Some(None)` is unknown.
pub type Answer = Option<Option<bool>>;

pub open spec fn no_match() -> Answer { Some(Some(false)) }

/// Lean `Failures.either`.
pub open spec fn either(first: Answer, next: Answer) -> Answer {
    if first == Some(Some(true)) || next == Some(Some(true)) {
        Some(Some(true))
    } else if first is None || next is None {
        None
    } else if first == Some(None::<bool>) || next == Some(None::<bool>) {
        Some(None)
    } else {
        no_match()
    }
}

/// Lean `Failures.anyOf`.
#[verifier::opaque]
pub open spec fn any_of(answers: Seq<Answer>) -> Answer
    decreases answers.len(),
{
    if answers.len() == 0 { no_match() } else { either(any_of(answers.drop_last()), answers.last()) }
}

/// Two conjuncts that are asked only for true (Lean `Failures.every`).
pub open spec fn every(first: Answer, next: Answer) -> Answer {
    if (first is Some && first != Some(Some(true))) || (next is Some && next != Some(Some(true))) {
        no_match()
    } else if first is None || next is None {
        None
    } else {
        Some(Some(true))
    }
}

/// What a pair adds to the mark.
pub open spec fn counted(condition: Answer, comparison: Answer) -> Answer {
    if condition is None {
        None
    } else if condition == Some(Some(true)) {
        comparison
    } else {
        no_match()
    }
}

/// The pair whose equality at `place` answers `key`. `rest` is the rest of the condition, and `other` the comparison where it
/// is not the equality.
pub open spec fn pair(place: Place, key: Answer, rest: Answer, other: Answer) -> Answer {
    match place {
        Place::Condition => counted(every(key, rest), other),
        Place::Comparison => counted(rest, key),
    }
}

/// The answers that are kept.
#[verifier::opaque]
pub open spec fn kept(answers: Seq<Answer>, met: Seq<bool>) -> Seq<Answer>
    decreases answers.len(),
{
    if answers.len() == 0 {
        Seq::empty()
    } else {
        let before = kept(answers.drop_last(), met.drop_last());
        if met.last() { before.push(answers.last()) } else { before }
    }
}

/// The pairs that the hash finds give the mark of all pairs, where each other pair is false.
pub proof fn the_hashed_mark_is_the_mark(answers: Seq<Answer>, met: Seq<bool>)
    requires
        met.len() == answers.len(),
        forall|at: int| 0 <= at < answers.len() && !met[at] ==> #[trigger] answers[at] == no_match(),
    ensures
        any_of(kept(answers, met)) == any_of(answers),
    decreases answers.len(),
{
    reveal(kept);
    reveal(any_of);
    if answers.len() > 0 {
        let (others, found) = (answers.drop_last(), met.drop_last());
        assert forall|at: int| 0 <= at < others.len() && !found[at] implies #[trigger] others[at] == no_match() by {
            assert(others[at] == answers[at]);
        }
        the_hashed_mark_is_the_mark(others, found);
        let before = kept(others, found);
        if met.last() {
            assert(before.push(answers.last()).drop_last() =~= before);
            assert(before.push(answers.last()).last() == answers.last());
        } else {
            assert(answers[answers.len() - 1] == no_match());
        }
    }
}

} // verus!

/// A volatile equality has no repeatable answer, so it supplies no failure evidence.
/// A repeatable one can exclude pairs only where its failure and its unknown answer cannot count for the mark.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (place is Condition && repeatable_can_fail == Some(false)),
        out ==> forall|key: Answer, rest: Answer, other: Answer|
            (repeatable_can_fail != Some(false) || key is Some) && key != Some(Some(true))
                ==> #[trigger] pair(place, key, rest, other) == no_match(),
))]
pub fn leaves_out(place: Place, repeatable_can_fail: Option<bool>) -> bool {
    let Some(can_fail) = repeatable_can_fail else { return false; };
    match place {
        Place::Condition => !can_fail,
        Place::Comparison => false,
    }
}
