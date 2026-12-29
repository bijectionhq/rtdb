//! Records the incident of a writer that met a fault in the history of its log.
//!
//! The writer withdrew for good and acknowledges nothing more, so nothing waits for the record but the act that let the
//! writer go. It holds the turn of the database, and no writer is seated over an incident that nobody recorded. The mark is
//! one write over the standing that it was judged at, so it is safe beside an act of another node.

use std::{sync::Arc, time::Duration};

use bijection_effects::Monotonic;
use rtdb_cell_membership::dispatch::DispatchBudget;
use rtdb_cell_registers::records::QuarantineEvidenceRecord;
use {rtdb_value::error::{Anomaly, Result}, rtdb_domain::pause::next_pause};

use super::{dispatch_unavailable, pool_heads::PoolHeads};

#[path = "equivocation_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod equivocation_step;
use equivocation_step::{Judged, judged};

/// How long an act that let a withdrawn writer go waits for the registers. Past it the incident stays owed, and each later
/// act on the database retries.
const RECORD_BUDGET: Duration = Duration::from_secs(5);
const FIRST_RETRY: Duration = Duration::from_millis(50);
const LAST_RETRY: Duration = Duration::from_secs(1);

/// Makes `incident` durable and quarantines its database, unless a later writer read the log back since.
pub(super) async fn record(heads: &PoolHeads, clock: &Arc<dyn Monotonic>, incident: &QuarantineEvidenceRecord) -> Result<()> {
    let budget = DispatchBudget::within(clock, RECORD_BUDGET);
    let mut before = None;
    loop {
        let answer = budget.run(heads.record_incident(incident)).await;
        let (error, paused) = match judged(answer, before) {
            Judged::Recorded => return Ok(()),
            Judged::Spent { last } => return Err(refusal(last)),
            Judged::Failed { error, paused } => (error, paused),
        };
        let next = next_pause(paused, FIRST_RETRY, LAST_RETRY);
        if !budget.retry_after(next).await { return Err(error); }
        before = Some((error, next));
    }
}

/// What a spent budget answers: the error of its last try, or that no try was answered.
fn refusal(last: Option<Anomaly>) -> Anomaly { last.unwrap_or_else(dispatch_unavailable) }
