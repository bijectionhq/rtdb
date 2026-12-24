// What every record that changes by an exchange relies on.
use crate::exchange::{After, Attempts, Judged, Landing, Rounds, Ruling, askable, judge, rules};
use vstd::prelude::*;

verus! {

/// REGISTER-1: a write goes out over the reading that the step judged, with the value that the step gave for it.
fn a_write_goes_only_over_the_reading_that_was_judged<T, H, R, F: FnOnce(Option<&H>) -> Ruling<T, R>>(held: Option<H>, step: F)
    requires askable(step, held),
{
    if let Judged::Write(proposal) = judge(held, step) {
        let over = proposal.over();
        let next = proposal.next();
        assert(match over { Some(reading) => held == Some(*reading), None => held is None });
        assert(rules(step, held, Ruling::<T, R>::Write(*next)));
    }
}

/// REGISTER-2: where the step refuses, nothing is offered to the store, and the caller gets a refusal of the step.
fn what_the_step_refused_is_never_written<T, H, R, F: FnOnce(Option<&H>) -> Ruling<T, R>>(held: Option<H>, step: F)
    requires askable(step, held), forall|ruling: Ruling<T, R>| #[trigger] rules(step, held, ruling) ==> ruling is Refuse,
{
    let judged = judge(held, step);
    assert(judged matches Judged::Refused(refusal) && rules(step, held, Ruling::<T, R>::Refuse(refusal)));
}

/// REGISTER-3: a write without an answer is told neither as written, nor as given up, nor is it offered again. Each of
/// those three rests on an answer.
fn a_write_without_an_answer_stays_unsettled<T, H, R, L, F: FnOnce(Option<&H>) -> Ruling<T, R>>(
    held: Option<H>, step: F, landing: Landing<L>, attempts: Attempts,
)
    requires askable(step, held),
{
    if let Judged::Write(proposal) = judge(held, step) {
        let mut rounds = Rounds::begin(attempts);
        let after = proposal.answered(landing, &mut rounds);
        assert(landing is Unknown <==> after is Unsettled);
        assert(after is Written ==> landing is Landed);
        assert(after is Contended || after is JudgeAgain ==> landing is NotLanded);
    }
}

/// REGISTER-4: after a write that did not land, the value that goes out next is judged over the new reading, whatever the
/// old one was.
fn a_retry_judges_the_new_reading<T, H, R, L, F: FnOnce(Option<&H>) -> Ruling<T, R>, G: FnOnce(Option<&H>) -> Ruling<T, R>>(
    old_reading: Option<H>, new_reading: Option<H>, step: F, again: G, attempts: Attempts,
)
    requires askable(step, old_reading), askable(again, new_reading),
{
    if let Judged::Write(stale) = judge(old_reading, step) {
        let mut rounds = Rounds::begin(attempts);
        if let After::JudgeAgain { .. } = stale.answered(Landing::<L>::NotLanded, &mut rounds) {
            if let Judged::Write(fresh) = judge(new_reading, again) {
                assert(fresh.judged_over() == new_reading);
                assert(rules(again, new_reading, Ruling::<T, R>::Write(fresh.proposed())));
            }
        }
    }
}

/// REGISTER-5: every retry spends one attempt of a budget, so a budget is never passed.
fn a_retry_spends_an_attempt<T, H, R, L, F: FnOnce(Option<&H>) -> Ruling<T, R>>(held: Option<H>, step: F, budget: usize)
    requires askable(step, held),
{
    if let Judged::Write(proposal) = judge(held, step) {
        let mut rounds = Rounds::begin(Attempts::UpTo(budget));
        if let After::JudgeAgain { .. } = proposal.answered(Landing::<L>::NotLanded, &mut rounds) {
            assert(budget > 1 && rounds.remaining() == Attempts::UpTo((budget - 1) as usize));
        }
    }
}

}
