// What the due queue, the move of a database and its disposal rely on (`rtdb_cell::maintenance::due_kind`).
use crate::due_kind::{DueKind, Told, has_own_alert, named_by_token, several_per_database, tellings};
use vstd::arithmetic::div_mod::{lemma_div_is_ordered, lemma_div_pos_is_pos};
use vstd::prelude::*;

verus! {

/// What stays when a database is disposed never moved with it: the pool that armed it takes it away.
pub fn what_outlives_the_disposal_does_not_move(kind: DueKind) {
    let follows = kind.follows_database();
    let outlives = kind.outlives_disposal();
    assert(!(follows && outlives));
}

/// A disposal clears the dues of its database by the index and takes each invitation back first. If it stops there, only its own
/// work item brings it back. The registers go by a `RegisterDisposal`, which is never among the dues that it clears.
pub fn a_disposal_keeps_its_own_work(kind: DueKind)
    requires kind is RegisterDisposal,
{
    let kept = kind.outlives_disposal();
    assert(kept);
}

/// The queue writes a retimed due under an id that it reads again: no other token takes the place of one that it checks.
pub fn a_retimed_due_can_be_read_again(kind: DueKind)
    requires named_by_token(kind),
{
    let keeps = kind.keeps_id_when_retimed();
    assert(keeps);
}

/// An arm for now is answered by another item of its kind only where no token tells two of them apart.
pub fn an_arm_is_answered_only_by_its_own_obligation(kind: DueKind)
    requires several_per_database(kind),
{
    let absorbed = kind.pays_all_owed();
    assert(!absorbed);
}

/// A due of a kind without an alert of its own is told of by the first attempt that fails a day after the first.
pub fn no_due_fails_for_a_day_in_silence(kind: DueKind, before: i64, failing: i64)
    requires before < 3_600_000, failing >= 86_400_000,
{
    if let Some(told) = kind.told() {
        proof {
            if let Some(every) = told.every { lemma_div_pos_is_pos(failing - told.after, every as int); }
        }
        let tells = told.tells(before, failing);
        assert(tells);
    } else {
        assert(has_own_alert(kind));
    }
}

/// Attempts come at any distance, and none of the times to tell is lost between two of them.
pub fn an_attempt_in_between_loses_no_telling(told: Told, before: i64, between: i64, failing: i64)
    requires told.wf(), told.every is Some, before <= between <= failing,
{
    let whole = told.tells(before, failing);
    let first = told.tells(before, between);
    let second = told.tells(between, failing);
    proof {
        let every = told.every.unwrap() as int;
        rises(told.after as int, every, before as int, between as int);
        rises(told.after as int, every, between as int, failing as int);
    }
    assert(whole == (first || second));
}

/// A repeat of an attempt at the same time tells nothing again.
pub fn one_time_is_told_once(told: Told, failing: i64)
    requires told.wf(), told.every is Some,
{
    let again = told.tells(failing, failing);
    assert(!again);
}

proof fn rises(after: int, every: int, earlier: int, later: int)
    requires every > 0, earlier <= later,
    ensures tellings(after, every, earlier) <= tellings(after, every, later),
{
    if earlier >= after {
        lemma_div_is_ordered(earlier - after, later - after, every);
    } else if later >= after {
        lemma_div_pos_is_pos(later - after, every);
    }
}

} // verus!
