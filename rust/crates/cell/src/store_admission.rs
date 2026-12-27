//! Whether this process's own RTDB build may still write in its cell.
//!
//! [`StoreAdmission`] is the node's [`CellWriteFence`]. It compares the commit compiled into this process with the
//! record Control owns ([`rtdb_cell_registers::records::StoreAdmissionRecord`]), never with what a caller accepts.
//! A seat checks it before each keeper send and before it releases the acknowledgement, so work admitted, relayed or
//! queued under an earlier generation meets the current one at the append.
//!
//! One loop observes the record for every database of the node. Each observation starts with a keeper round, and the
//! appends made under it carry that round's lower bound plus one term as their keeper ceiling. A process that pauses
//! between its last check and its send is therefore refused by the keepers.

use std::{sync::Arc, time::Duration};

use logkeeper_effects::{Monotonic, Tick};
use logkeeper_contract::{BoxFuture, ReadResult, Refusal};
use rtdb_cell_registers::records::{ControlRecords, STORE_ADMISSION_TERM_MICROS};
use rtdb_domain::names::CellName;
use rtdb_log::{KeeperTime, database_scope::CellWriteFence};
use rtdb_store::register::Cell;
use rtdb_value::error::{Anomaly, Result};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use rtdb_cell_registers::passes::{Spaced, run_job};

#[path = "store_admission_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod store_admission_step;
use store_admission_step::{self as step, Judgment};

/// How often a node observes the record.
const OBSERVE_EVERY: Duration = Duration::from_secs(1);
const OBSERVE_WITHIN: Duration = Duration::from_secs(5);
/// How long one observation serves checks while later ones fail. The rest of the term covers the keepers' clock error.
const OBSERVATION_LIVES: Duration = Duration::from_secs(15);

#[derive(Clone, Copy)]
struct Observation {
    generation: u64,
    admitted: bool,
    begun: Tick,
    append_ceiling: i64,
}

/// Monitor: the newest observation of the cell's admission record, shared by every seat of the node.
pub struct StoreAdmission {
    records: ControlRecords,
    cell: Cell,
    /// The commit compiled into this process, empty when its build stated none.
    revision: String,
    monotonic: Arc<dyn Monotonic>,
    /// The region-loss enrollment, which must hold as well.
    enrollment: Option<Arc<dyn CellWriteFence>>,
    observed: watch::Sender<Option<Observation>>,
    admitted: watch::Sender<bool>,
}

impl StoreAdmission {
    pub fn new(
        records: ControlRecords, cell: Cell, revision: String, monotonic: Arc<dyn Monotonic>,
        enrollment: Option<Arc<dyn CellWriteFence>>,
    ) -> Self {
        Self {
            records, cell, revision, monotonic, enrollment,
            observed: watch::Sender::new(None), admitted: watch::Sender::new(true),
        }
    }

    /// False once an observed generation does not list this build.
    pub fn admitted(&self) -> watch::Receiver<bool> {
        self.admitted.subscribe()
    }

    /// Observes the record once. The keeper round precedes the read, so an observation of an older generation holds a
    /// keeper time from before the newer one was recorded.
    pub async fn observe(&self, time: &KeeperTime) -> Result<()> {
        let begun = self.monotonic.now();
        let round = async {
            let lower = time.witness().await?.lower().0;
            Ok::<_, Anomaly>((lower, self.records.read_store_admission(&self.cell).await?))
        };
        let (lower, record) = tokio::select! {
            observed = round => observed?,
            () = self.monotonic.sleep(OBSERVE_WITHIN) => {
                return Err(Anomaly::from_code(rtdb_log::errors::UNWITNESSED, "The store admission could not be observed in time"));
            }
        };
        let generation = step::generation_of(record.as_ref().map(|record| record.generation));
        let admitted = step::is_admitted(record.map(|record| record.admits(&self.revision)));
        let append_ceiling = step::append_ceiling(admitted, lower, STORE_ADMISSION_TERM_MICROS);
        self.observed.send_replace(Some(Observation { generation, admitted, begun, append_ceiling }));
        self.admitted.send_if_modified(|current| step::turns(std::mem::replace(current, admitted), admitted));
        Ok(())
    }

    /// Active Object: keeps the observation current until cancelled.
    pub async fn run(&self, time: KeeperTime, cancellation: CancellationToken) {
        let time = &time;
        run_job(Spaced::from_now(self.monotonic.as_ref(), OBSERVE_EVERY, || async move {
            if let Err(error) = self.observe(time).await {
                tracing::warn!(code = %error.code.name, "The store admission could not be observed; writes stop when the last observation ends");
            }
        }), cancellation.cancelled()).await;
    }

    fn judge(&self) -> ReadResult<()> {
        let observation = *self.observed.borrow();
        let aged = observation.map(|observed| {
            (observed.admitted, self.monotonic.now().saturating_duration_since(observed.begun).as_nanos())
        });
        match step::judged(aged, OBSERVATION_LIVES.as_nanos()) {
            Judgment::Admitted => Ok(()),
            Judgment::Unobserved => Err(Refusal::Unreachable),
            Judgment::Fenced => {
                let generation = step::generation_of(observation.map(|observed| observed.generation));
                tracing::warn!(revision = %self.revision, generation, "This build may no longer write in its cell");
                Err(Refusal::Fenced)
            }
        }
    }
}

impl CellWriteFence for StoreAdmission {
    fn check(&self, cell: &CellName) -> BoxFuture<'_, ReadResult<()>> {
        let enrollment = self.enrollment.as_ref().map(|enrollment| enrollment.check(cell));
        let own = cell.as_str() == self.cell.as_str();
        Box::pin(async move {
            if let Some(enrollment) = enrollment {
                enrollment.await?;
            }
            if !own {
                return Err(Refusal::Fenced);
            }
            self.judge()
        })
    }

    /// Before the first observation no instant is allowed.
    fn append_ceiling(&self) -> Option<i64> {
        Some(step::newest_ceiling((*self.observed.borrow()).map(|observed| observed.append_ceiling)))
    }

    fn region(&self) -> Option<rtdb_domain::region_answer::RegionAnswer> {
        self.enrollment.as_ref().and_then(|enrollment| enrollment.region())
    }

    fn coverage(&self, database: uuid::Uuid) -> Option<rtdb_log::database_scope::RegionCoverage> {
        self.enrollment.as_ref().and_then(|enrollment| enrollment.coverage(database))
    }
}

#[cfg(test)]
mod tests;
