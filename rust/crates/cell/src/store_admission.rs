//! Whether this process's own RTDB build may still write in its cell.
//!
//! [`StoreAdmission`] is the node's [`CellWriteFence`]. It compares the commit compiled into this process with the
//! record Control owns ([`rtdb_cell_registers::records::StoreAdmissionRecord`]), never with what a caller accepts.
//! A seat checks it before each keeper send and before it releases the acknowledgement, so work admitted, relayed or
//! queued under an earlier generation meets the current one at the append.
//!
//! One loop observes the record for every database of the node. Each observation starts with a keeper round, and it
//! serves checks only while keeper time is for certain before that round's lower bound plus one term. The process judges
//! this itself, from the upper bound of the same round and the longest time that can have passed since, on the clock that
//! counts a suspend. No keeper takes part.
//!
//! So no append is acknowledged unless the build was admitted before its send and after its quorum answered. A process that
//! pauses between the check and the send can still make a record durable past the term. That record is never
//! acknowledged, its outcome is unknown, and only the fence of the segment by an admitted successor ends such sends.

use std::{sync::Arc, time::Duration};

use bijection_effects::{Monotonic, RelayAnchor};
use {logkeeper_proto::{BoxFuture, Cause, ReadResult}, logkeeper_law::rate_max_elapsed_us};
use rtdb_cell_registers::records::{ControlRecords, STORE_ADMISSION_TERM_MICROS};
use rtdb_domain::names::CellName;
use rtdb_domain::time::TimeOracle;
use rtdb_log::database_scope::CellWriteFence;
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

#[derive(Clone)]
struct Observation {
    generation: u64,
    admitted: bool,
    /// Read before the keeper round.
    begun: RelayAnchor,
    /// The true time after `begun` for which the observation serves checks.
    lives_us: u64,
    /// The rate error that this host's clock may have.
    rate_ppm: u32,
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
    pub async fn observe(&self, time: &dyn TimeOracle) -> Result<()> {
        let begun = RelayAnchor::sample(&self.monotonic);
        let round = async {
            let witnessed = time.time_window().await?;
            Ok::<_, Anomaly>((witnessed, self.records.read_store_admission(&self.cell).await?))
        };
        let (witnessed, record) = tokio::select! {
            observed = round => observed?,
            () = self.monotonic.sleep(OBSERVE_WITHIN) => {
                return Err(Anomaly::from_code(rtdb_log::errors::UNWITNESSED, "The store admission could not be observed in time"));
            }
        };
        let generation = step::generation_of(record.as_ref().map(|record| record.generation));
        let admitted = step::is_admitted(record.map(|record| record.admits(&self.revision)));
        let lives_us = step::lives_us(witnessed.lower().bound_us(), witnessed.upper().0, STORE_ADMISSION_TERM_MICROS);
        let rate_ppm = rtdb_domain::lapse::HOST_SLOWEST_RATE_PPM;
        self.observed.send_replace(Some(Observation { generation, admitted, begun, lives_us, rate_ppm }));
        self.admitted.send_if_modified(|current| step::turns(std::mem::replace(current, admitted), admitted));
        Ok(())
    }

    /// Active Object: keeps the observation current until cancelled.
    pub async fn run(&self, time: Arc<dyn TimeOracle>, cancellation: CancellationToken) {
        let time = time.as_ref();
        run_job(Spaced::from_now(self.monotonic.as_ref(), OBSERVE_EVERY, || async move {
            if let Err(error) = self.observe(time).await {
                tracing::warn!(code = %error.code.name, "The store admission could not be observed; writes stop when the last observation ends");
            }
        }), cancellation.cancelled()).await;
    }

    /// A host without a clock that counts a suspend knows no age, so its observation serves nothing.
    fn judge(&self) -> ReadResult<()> {
        let observation = self.observed.borrow().clone();
        let aged = observation.as_ref().and_then(|observed| {
            let (_, _, elapsed) = observed.begun.observe(&self.monotonic)?;
            let age_us = rate_max_elapsed_us(step::counted_us(elapsed.as_nanos())?, observed.rate_ppm)?;
            Some((observed.admitted, age_us, observed.lives_us))
        });
        match step::judged(aged) {
            Judgment::Admitted => Ok(()),
            Judgment::Unobserved => Err(Cause::Unreachable),
            Judgment::Fenced => {
                let generation = step::generation_of(observation.map(|observed| observed.generation));
                tracing::warn!(revision = %self.revision, generation, "This build may no longer write in its cell");
                Err(Cause::Fenced)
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
                return Err(Cause::Fenced);
            }
            self.judge()
        })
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
