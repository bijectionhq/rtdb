use crate::cadence::{Cadence, CadenceNews, CadenceSource, report_time};
use vstd::prelude::*;

verus! {

/// Two passes never follow each other without the job saying that the second is due.
pub(crate) fn a_pass_is_followed_by_a_rest(news: CadenceNews)
{
    let rested = Cadence::Working.turn(CadenceNews::Passed);
    assert(rested is Resting);
    let next = rested.turn(news);
    assert(next is Working ==> news is Due);
}

/// A stop ends the job in every state, and nothing starts it again.
pub(crate) fn a_stop_is_final(state: Cadence, news: CadenceNews) -> (out: Cadence)
    ensures out is Ended,
{
    state.turn(CadenceNews::Stop).turn(news)
}

pub(crate) fn a_stop_preempts_a_due_pass(state: Cadence) {
    let stop = state.priority(CadenceSource::Stop);
    let due = state.priority(CadenceSource::Due);
    assert(due is Some ==> stop == Some(0u8) && due == Some(1u8));
    assert(state is Working ==> stop == Some(0u8) && due is None);
    assert(state is Ended ==> stop is None && due is None);
}

pub(crate) fn a_report_does_not_repeat_before_the_clock_advances(since: i64, now: i64, later: i64, after: u128)
    requires later <= now,
{
    if let Some(told) = report_time(since, now, after) {
        let next = report_time(told, later, after);
        assert(next is None);
    }
}

} // verus!
