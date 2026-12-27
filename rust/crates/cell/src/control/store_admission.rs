//! Control's side of the cell's store admission: which RTDB builds may write, and from which generation the keepers
//! hold every append to it.

#[path = "store_admission_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod store_admission_step;

use rtdb_cell_registers::records::{StoreAdmissionEdit, StoreAdmissionRecord};
use rtdb_domain::revision::RevisionSet;

use super::*;

impl ControlPlane {
    /// The admission in force, `None` while every build may write.
    pub async fn store_admission(&self) -> Result<Option<StoreAdmissionRecord>> {
        self.desk.records().read_store_admission(self.desk.cell()).await
    }

    /// Records the generation after `expected`, or finds it recorded, then moves its floor as far as one keeper round
    /// proves. The caller repeats the same edit until the floor reaches the generation. A cell whose pools give no
    /// keeper time keeps the edit and its old floor.
    pub async fn set_store_admission(&self, expected: u64, revisions: RevisionSet) -> Result<StoreAdmissionEdit> {
        let (cell, records) = (self.desk.cell(), self.desk.records());
        let edit = records.set_store_admission(cell, expected, revisions).await?;
        let StoreAdmissionEdit::Recorded(record) = &edit else { return Ok(edit) };
        if !store_admission_step::needs_round(record.floor, record.generation) {
            return Ok(edit);
        }
        // The round begins after the generation was recorded, so it bounds every observation of an older one.
        let settled = match self.keeper_witness().await {
            Ok(witness) => records.settle_store_admission(cell, record.generation, witness).await,
            Err(error) => Err(error),
        };
        match settled {
            Ok(Some(settled)) if store_admission_step::same_edit(record.generation, settled.generation) => {
                Ok(StoreAdmissionEdit::Recorded(settled))
            }
            Ok(moved) => Ok(StoreAdmissionEdit::Conflict(moved)),
            Err(error) => {
                tracing::warn!(code = %error.code.name, generation = record.generation, "The store admission's floor did not advance");
                Ok(edit)
            }
        }
    }

    /// One keeper round, answered by a live pool under at least the cell's clock policy. The answer is the word of a node, and a
    /// floor that moves early lets a build write that the admission no longer lists. So it is widened to hold Control's own time.
    async fn keeper_witness(&self) -> Result<ForkTimeWitness> {
        let minimum = self.acquire_clock_policy().await?;
        for pool in self.membership().receipt_probe_window(None, store_admission_step::pool_limit()) {
            let budget = &DispatchBudget::within(self.dialer.monotonic(), Duration::from_secs(store_admission_step::budget_seconds()));
            if let Some(Ok(answer)) = budget.run(self.dispatcher.read(&pool, LifecycleRead::ForkTime { minimum }, budget)).await
                && let Ok(witness) = answer.fork_time_witness().and_then(|witness| self.believed(witness))
                && witness.covers(minimum.into_inner())
            {
                let until = store_admission_step::hold_until(self.wall.now().as_micros(), minimum.into_inner().max_behind_us);
                return Ok(witness.holding(rtdb_value::timestamp::Timestamp(until)));
            }
        }
        Err(Anomaly::from_code(rtdb_log::errors::UNWITNESSED, store_admission_step::unwitnessed()))
    }
}
