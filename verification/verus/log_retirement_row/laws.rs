//! What a tagged trim edit changes for the next reader.

use super::deadline_step::{judged, witnessed_past_step};
use super::log_retirement_step::{
    Edit, finish_edit, first_retained, observation_step, retirement_owed_step, trim_due_step,
    trim_intent, trim_receipt_step,
};
use vstd::prelude::*;

verus! {

/// Pruning can lack a reading and a late sweep can lack a representable deadline.
fn expiry_needs_a_deadline_and_a_reading(deadline: Option<i64>, reading: Option<(i64, i64)>) {
    let verdict = match (deadline, reading) {
        (Some(at), Some((lower, upper))) => Some(judged(at, lower, upper)),
        _ => None,
    };
    let expired = witnessed_past_step(verdict);
    assert(expired <==> (match (deadline, reading) {
        (Some(at), Some((lower, _))) => at <= lower,
        _ => false,
    }));
}

fn a_live_retry_needs_the_winning_basis(confirmed: u64, winner: u64, through: u64)
    requires confirmed <= winner,
{
    let requested = trim_intent(false, winner, through);
    let owed = retirement_owed_step(confirmed, requested, None);
    let due = trim_due_step(owed, false, requested, through);
    assert(due <==> (winner <= through && confirmed < through));
    assert((owed && !due) <==> (through < winner && confirmed < winner));
}

fn ending_debt_never_authorizes_a_prefix(
    confirmed: u64, requested: u64, through: u64, done: bool,
)
    requires confirmed <= requested,
{
    let frozen = trim_intent(true, requested, through);
    let owed = retirement_owed_step(confirmed, frozen, Some(done));
    let due = trim_due_step(owed, true, frozen, through);
    assert(owed <==> !done);
    assert(!due);
}

fn only_the_due_root_can_supply_a_confirmation(
    confirmed: u64, requested: u64, through: u64,
    same_cursor: bool, installed: [u8; 32], expected: [u8; 32],
)
    requires confirmed <= requested,
{
    let owed = retirement_owed_step(confirmed, requested, None);
    let receipt = if trim_due_step(owed, false, requested, through) {
        trim_receipt_step(same_cursor, installed, expected, through)
    } else {
        None
    };
    assert(receipt is Some <==> (
        confirmed < requested && requested == through && same_cursor && installed == expected
    ));
    assert(receipt is Some ==> receipt == Some(requested));
}

fn a_late_receipt_preserves_newer_work(
    confirmed: u64, requested: u64, through: u64, digest: [u8; 32],
)
    requires confirmed <= requested, through <= requested,
{
    let receipt = trim_receipt_step(true, digest, digest, through);
    assert(receipt == Some(through));
    if let Some(at) = receipt {
        let next = if at > confirmed { at } else { confirmed };
        let owed = retirement_owed_step(next, requested, None);
        let (position, retiring) = first_retained(next, requested, false, None, 0);
        assert(next >= confirmed && next >= through);
        assert(next == confirmed || next == through);
        assert(owed <==> (confirmed < requested && through < requested));
        assert(retiring <==> (owed || next == u64::MAX));
        assert(owed ==> (next < position && position <= requested));
    }
}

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
