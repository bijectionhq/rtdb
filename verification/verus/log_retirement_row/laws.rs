//! What a tagged trim edit changes for the next reader.

use super::deadline_step::judged;
use super::log_retirement_step::{Edit, finish_edit, first_retained, observation_step, trim_intent};
use vstd::prelude::*;

verus! {

fn a_retry_keeps_the_winners_tag_and_intent(stale: u64, winner: u64, tag: u64, through: u64) {
    let proposal = trim_intent(false, stale, through);
    let lost = finish_edit(Edit::CompareAndSet(false), proposal);
    assert(lost is None);
    let (observed, compared) = observation_step(Some((winner, tag)), 0u64);
    let next = trim_intent(false, observed, through);
    assert(compared == Some(tag));
    assert(next == if winner < through { through } else { winner });
}

fn a_trim_request_alone_frees_no_position(confirmed: u64, requested: u64, through: u64)
    requires confirmed <= requested, confirmed < u64::MAX,
{
    let next = trim_intent(false, requested, through);
    let (position, retiring) = first_retained(confirmed, next, false, None, 0);
    assert(position == confirmed + 1);
    assert(retiring <==> (confirmed < requested || confirmed < through));
}

fn an_unconfirmed_end_freezes_intent_and_holds_the_suffix(
    confirmed: u64, requested: u64, through: u64, lower: i64,
)
    requires confirmed <= requested,
{
    let next = trim_intent(true, requested, through);
    assert(next == requested);
    let (position, retiring) = first_retained(confirmed, next, true, None, lower);
    assert(retiring);
    assert(position == if confirmed < u64::MAX { confirmed + 1 } else { u64::MAX as int });
}

fn the_whole_log_advances_only_at_the_lower_bound(
    confirmed: u64, requested: u64, end: u64, until: i64, lower: i64, upper: i64,
)
    requires confirmed <= requested, requested <= end, lower <= upper,
{
    let verdict = judged(until, lower, upper);
    let (position, retiring) = first_retained(confirmed, requested, true, Some((end, until)), lower);
    assert(retiring);
    let ghost last = if verdict is Past { end } else { confirmed };
    assert(position == if last < u64::MAX { last + 1 } else { u64::MAX as int });
    assert(position >= confirmed);
}

}
