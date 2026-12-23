use crate::cadence::{Cadence, CadenceNews};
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

} // verus!
