//! What is left of a lost log stays until one decision about its legal holds is recorded, and that decision lasts.

use super::loss_step::{Claimed, LossRemains, Reading, Recorded, Stage, Standing, Verdict, closes_claims, covers, judge, remains, same_loss_name, writer_claim};
use vstd::prelude::*;

verus! {

/// Even a repeated decision cannot answer for another incarnation.
fn another_loss_is_refused(
    named: (u128, u128, u64), recorded: (u128, u128, u64), standing: Standing<u64>, reading: Option<Reading>,
) -> (out: Verdict<u64>)
    ensures out is OtherLoss <==> named != recorded,
{
    judge(same_loss_name(named, recorded), standing, reading)
}

/// LOSS-STEP-1: without a settled record a pass keeps what every record above the end names. Before the record exists that
/// is every record of the log.
fn an_open_loss_keeps_what_lies_above_its_end(record: Option<(u64, u64)>, position: u64)
    requires record matches Some(end) ==> end.0 < position, position > 0,
{
    let kept = unsettled(record).keeps_claimed(Claimed::Record(position));
    assert(kept);
}

/// LOSS-STEP-4: without a settled record a pass keeps an upload that no record names, unless its version is known and the
/// successor has everything up to it. Before the record exists it keeps every upload. A rewrite always stays.
fn an_open_loss_keeps_an_upload_that_can_hold_a_lost_commit(record: Option<(u64, u64)>, projected: u64)
    requires projected == 0 || (record matches Some(end) ==> end.1 < projected),
{
    let upload = unsettled(record).keeps_claimed(Claimed::Upload(projected));
    let beside = unsettled(record).keeps_claimed(writer_claim(projected, Some(false)));
    let unknown = unsettled(record).keeps_claimed(writer_claim(projected, None));
    let root = unsettled(record).keeps_claimed(writer_claim(projected, Some(true)));
    assert(beside && unknown && !root);
    let rewrite = unsettled(record).keeps_claimed(Claimed::Rewrite);
    assert(upload && rewrite);
}

/// LOSS-STEP-5: nothing is kept for ever. Once a decision is recorded, no claim keeps its object.
fn a_decided_loss_keeps_nothing(end: u64, end_version: u64, claimed: Claimed) {
    let kept = remains(true, Some(Recorded { stage: Stage::Decided, end, end_version })).keeps_claimed(claimed);
    assert(!kept);
}

/// LOSS-STEP-6: a loss that was closed as empty frees nothing. An upload that is claimed after the close stays exactly as it
/// would have before it, whatever the order of the claim and the close, and a decision can still free it.
fn an_empty_loss_frees_no_late_upload(end: u64, end_version: u64, claimed: Claimed, reading: Option<Reading>)
    requires reading matches Some(reading) ==> covers(reading),
{
    let stage = Stage::NothingLeft;
    let settled = crate::loss_step::settled(stage);
    let released = crate::loss_step::decided(stage);
    let checks_claims = remains(true, Some(Recorded { stage, end, end_version })).kept();
    assert(settled && !released && checks_claims);
    let closed = remains(true, Some(Recorded { stage: Stage::NothingLeft, end, end_version })).keeps_claimed(claimed);
    let open = remains(true, Some(Recorded { stage: Stage::Waiting, end, end_version })).keeps_claimed(claimed);
    assert(closed == open);
    let decided = judge(true, Standing::<u64>::NothingLeft, reading);
    assert(decided is Record);
}

fn unsettled(record: Option<(u64, u64)>) -> (out: LossRemains)
    ensures out == (match record {
        Some(end) => LossRemains::Kept { end: end.0, end_version: end.1 },
        None => LossRemains::Kept { end: 0, end_version: 0 },
    }),
{
    match record {
        Some((end, end_version)) => remains(true, Some(Recorded { stage: Stage::Waiting, end, end_version })),
        None => remains(true, None),
    }
}

/// LOSS-STEP-7: a loss is declared, its successor publishes a root and the release runs, and nobody has decided. A writer that
/// wakes then with acknowledged commits is not refused, and what it stores above the end stays.
fn an_undecided_loss_refuses_no_late_writer(record: Option<(u64, u64)>, last_sweep: bool, projected: u64)
    requires projected == 0 || (record matches Some(end) ==> end.1 < projected),
{
    let recorded = match record {
        Some((end, end_version)) => Some(Recorded { stage: Stage::Waiting, end, end_version }),
        None => None,
    };
    let refused = closes_claims(true, recorded, last_sweep);
    let kept = remains(true, recorded).keeps_claimed(Claimed::Upload(projected));
    assert(!refused && kept);
}

/// LOSS-STEP-8: where a pass may delete, the claims are closed, so its reading of them is complete. A loss that has nothing left
/// closes them without a decision, and only before the last sweep.
fn claims_close_only_before_the_last_reading(lost: bool, record: Option<Recorded>) {
    let pass = closes_claims(lost, record, false);
    let last = closes_claims(lost, record, true);
    let left = remains(lost, record);
    assert(pass <==> left is Free);
    assert(last && !pass ==> (record matches Some(record) && record.stage is NothingLeft));
}

/// LOSS-STEP-2: a recorded decision is never recorded over, whatever comes later.
fn a_recorded_decision_lasts(same_loss: bool, decided: u64, reading: Option<Reading>) {
    let other = judge(same_loss, Standing::Other(decided), reading);
    assert(!(other is Record) && !(other is Stands));
    let repeated = judge(same_loss, Standing::<u64>::Repeated, reading);
    assert(!(repeated is Record));
}

/// LOSS-STEP-3: a decision that was read before the missing holds came back, or that claims to have read what nobody can
/// read, frees nothing.
fn a_reading_that_misses_holds_records_nothing(reading: Reading)
    requires !covers(reading),
{
    let out = judge(true, Standing::<u64>::Waiting, Some(reading));
    assert(!(out is Record));
}

}
