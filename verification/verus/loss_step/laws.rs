//! What is left of a lost log stays until one decision about its legal holds is recorded, and that decision lasts.

use super::loss_step::{LossRemains, Reading, Standing, Verdict, covers, judge, remains};
use vstd::prelude::*;

verus! {

/// LOSS-STEP-1: without a settled record a pass keeps what every record above the end names. Before the record exists that
/// is every record of the log.
fn an_open_loss_keeps_what_lies_above_its_end(record: Option<u64>, position: u64)
    requires record matches Some(end) ==> end < position, position > 0,
{
    let read = match record { Some(end) => Some((false, end)), None => None };
    let kept = remains(true, read).keeps_record(position);
    assert(kept);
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
