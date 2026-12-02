use crate::applied_record_progress::{AppliedUpdate, Regression, applied_update};
use vstd::prelude::*;

verus! {

pub(super) fn replay_preserves_original_watermark_and_receipt<T>(
    previous_source: i64,
    previous_tx: i64,
    recorded_source: i64,
    transaction: i64,
    receipt: T,
) -> (update: Result<AppliedUpdate<T>, Regression>)
    ensures
        update is Ok <==> previous_source <= recorded_source && previous_tx < transaction,
        update matches Ok(applied) ==> applied.source == recorded_source
            && applied.completed == Some((transaction, receipt)),
{
    applied_update(previous_source, previous_tx, Some(recorded_source), Some((transaction, receipt)))
}

}
