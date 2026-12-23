//! Records a writer's equivocation while the writer waits, before any write of the refused batch is answered.
//!
//! The writer's own task calls it, so it never takes the database's turn: an act that holds the turn may be waiting for
//! that writer. The mark is a head CAS at the version it was judged at, so it is safe beside such an act, and the act's
//! own seal then finds the head moved.

use std::{sync::Arc, time::Duration};

use logkeeper_contract::effects::Monotonic;
use rtdb_cell_membership::dispatch::DispatchBudget;
use rtdb_cell_records::records::QuarantineEvidenceRecord;
use rtdb_store::register::Db;
use rtdb_value::{error::Result, pause::next_pause};
use rtdb_writer::{EquivocationRecorder, EquivocationReport};

use super::{dispatch_unavailable, pool_heads::PoolHeads};

/// How long a withdrawn writer waits for the registers and the head. One task visits every writer of a node in turn and
/// may wait for this one. Past it the report stays owed and each visit retries.
const RECORD_BUDGET: Duration = Duration::from_secs(5);
const FIRST_RETRY: Duration = Duration::from_millis(50);
const LAST_RETRY: Duration = Duration::from_secs(1);

/// The create-only record of `report`, whose digest the quarantine mark names.
pub(super) fn evidence(database: Db, report: &EquivocationReport) -> QuarantineEvidenceRecord {
    QuarantineEvidenceRecord {
        database, genesis: report.genesis.clone(), held: report.held.clone(), sent: report.sent.clone(),
    }
}

/// The [`EquivocationRecorder`] of a pool's writers.
pub struct PoolEquivocations {
    heads: PoolHeads,
    clock: Arc<dyn Monotonic>,
}

impl PoolEquivocations {
    pub fn new(heads: PoolHeads, clock: Arc<dyn Monotonic>) -> Self { Self { heads, clock } }
}

#[async_trait::async_trait]
impl EquivocationRecorder for PoolEquivocations {
    async fn record(&self, database: Db, report: &EquivocationReport) -> Result<()> {
        let budget = DispatchBudget::within(&self.clock, RECORD_BUDGET);
        let mut pause = None;
        let mut last = None;
        while let Some(recorded) = budget.run(self.heads.record_equivocation(database, report)).await {
            let Err(error) = recorded else { return Ok(()) };
            last = Some(error);
            let next = next_pause(pause, FIRST_RETRY, LAST_RETRY);
            if !budget.retry_after(next).await { break; }
            pause = Some(next);
        }
        Err(last.unwrap_or_else(dispatch_unavailable))
    }
}
