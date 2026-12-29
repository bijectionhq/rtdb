//! A node's part in its cell's writer generation, read from the witness that settles a regional loss.
//!
//! The witness fences both sides of a cell that was lost and came back. A writer asks it before each send and again
//! before each acknowledgement. Reads cannot pay that round, so one loop observes the generation for every database of
//! the node, and an observation serves reads for at most [`OBSERVATION_LIVES`] after it began. A retired generation never
//! serves again, so its first observation is kept for good.
//!
//! Only answers are refused. The passes that remove bytes take no answer and run on.
//!
//! In a cell that ships recovery images the node also observes the newest certified cut. The distance from it to the end of a log is
//! what a loss of the region costs ([`RegionCoverage`]).

#[path = "enrollment_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod enrollment_step;
use enrollment_step as step;

use std::{collections::BTreeMap, num::NonZeroU64, sync::Arc, time::Duration};

use bijection_effects::{Monotonic, RelayAnchor, Tick};
use futures::future::BoxFuture;
use rtdb_domain::write_fence::WriteRefusal;
use parking_lot::Mutex;
use rtdb_domain::names::CellName;
use rtdb_dr_recovery::family_head::recovery::{RecoveryActivation, cell::WriterJournal};
use rtdb_recovery_proof::{cell::{CellCoverageRead, WriterGeneration}, verified::verify_latest_cell_cut};
use rtdb_domain::region_answer::{RegionAnswer, region_answer};
use rtdb_domain::write_fence::RegionCoverage;
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use tokio_util::sync::CancellationToken;

use rtdb_cell_registers::passes::{Spaced, run_job};

/// How often a node observes the generation.
const OBSERVE_EVERY: Duration = Duration::from_secs(1);
const OBSERVE_WITHIN: Duration = Duration::from_secs(5);
/// How long one observation serves reads, from before its request was sent. A node cut off from the witness answers reads
/// this long, whether its cell was replaced meanwhile or not.
pub const OBSERVATION_LIVES: Duration = Duration::from_secs(30);
/// How often a node observes the newest certified cut, which costs two reads of the witness.
const OBSERVE_COVERAGE_EVERY: Duration = Duration::from_secs(10);

/// Serves the local writer and read checks from the same independent authority used to settle a regional loss.
pub struct CellWriterEnrollment {
    _active: Arc<RecoveryActivation>,
    generation: ObservedGeneration,
    coverage: Option<ObservedCoverage>,
}

impl CellWriterEnrollment {
    /// Enrolls the node under the generation the witness holds now. A node of a replaced cell starts too, so that its
    /// maintenance runs: it writes nothing and answers no read. `shipped` is present in a cell that ships recovery images.
    pub async fn enroll(
        active: Arc<RecoveryActivation>, journal: Arc<dyn WriterJournal>, cell: CellName, monotonic: Arc<dyn Monotonic>,
        shipped: Option<ShippedCuts>,
    ) -> Result<Self> {
        let coverage = match shipped {
            Some(shipped) => Some(ObservedCoverage::open(shipped, cell.clone()).await?),
            None => None,
        };
        Ok(Self { _active: active, generation: ObservedGeneration::open(journal, cell, monotonic).await?, coverage })
    }

    /// Active Object: keeps the observations current until cancelled.
    pub async fn run(&self, cancellation: CancellationToken) {
        tokio::join!(self.observe_generation(&cancellation), self.observe_coverage(&cancellation));
    }

    async fn observe_generation(&self, cancellation: &CancellationToken) {
        let clock = self.generation.monotonic.as_ref();
        run_job(Spaced::from_now(clock, OBSERVE_EVERY, || async move {
            if let Err(error) = self.generation.observe().await {
                tracing::warn!(code = %error.code.name, "The recovery witness could not be read; writes stop now, and reads stop when the last observation ends");
            }
        }), cancellation.cancelled()).await;
    }

    async fn observe_coverage(&self, cancellation: &CancellationToken) {
        let Some(coverage) = &self.coverage else { return };
        let clock = self.generation.monotonic.as_ref();
        run_job(Spaced::after_a_rest(clock, OBSERVE_COVERAGE_EVERY, || async move {
            let observed = tokio::select! {
                observed = coverage.observe() => observed,
                () = clock.sleep(OBSERVE_WITHIN) => Err(unanswered()),
            };
            if let Err(error) = observed {
                tracing::warn!(code = %error.code.name, "The newest certified cut could not be read; the last one stands, which overstates what a region loss costs");
            }
        }), cancellation.cancelled()).await;
    }
}

impl rtdb_domain::write_fence::CellWriteFence for CellWriterEnrollment {
    fn check(&self, cell: &CellName) -> BoxFuture<'_, std::result::Result<(), WriteRefusal>> {
        let matches = cell == &self.generation.cell;
        Box::pin(async move {
            let serving = if matches {
                match self.generation.read().await {
                    Ok(serving) => Some(serving),
                    Err(_) => None,
                }
            } else {
                None
            };
            match step::write_answer(matches, serving) {
                step::Answer::Allow => Ok(()),
                step::Answer::Fenced => Err(WriteRefusal::Fenced),
                step::Answer::Unreachable => Err(WriteRefusal::Unwitnessed),
            }
        })
    }

    fn region(&self) -> Option<RegionAnswer> { Some(self.generation.answer()) }

    fn coverage(&self, database: uuid::Uuid) -> Option<RegionCoverage> {
        self.coverage.as_ref().map(|coverage| coverage.of(database))
    }
}

/// Where a cell that ships recovery images publishes its certified cuts, and how many commits a loss may cost it.
pub struct ShippedCuts {
    pub cuts: Arc<dyn CellCoverageRead>,
    pub max_uncovered_commits: Option<NonZeroU64>,
}

/// The version that one certified cut covers of each database that it can restore, and when the census that certified it had
/// ended.
#[derive(Default)]
struct Covered(BTreeMap<uuid::Uuid, CoveredDatabase>);

#[derive(Clone, Copy)]
struct CoveredDatabase {
    version: u64,
    census: Timestamp,
    /// [`DatabaseCut::open_erase`](rtdb_recovery_proof::cell::DatabaseCut::open_erase).
    open_erase: Option<u64>,
}

/// Monitor: the newest certified cut of the cell, shared by every database of the node.
struct ObservedCoverage {
    shipped: ShippedCuts,
    cell: CellName,
    observed: Mutex<Covered>,
}

impl ObservedCoverage {
    async fn open(shipped: ShippedCuts, cell: CellName) -> Result<Self> {
        let opened = Self { shipped, cell, observed: Mutex::default() };
        opened.observe().await?;
        Ok(opened)
    }

    /// A cut that cannot be verified restores nothing, so it covers nothing. A database whose image expired is not covered
    /// either. `Err` when the witness gave no answer, which leaves the last observation in place.
    async fn observe(&self) -> Result<()> {
        let read = match self.shipped.cuts.latest(self.cell.as_str()).await {
            Err(error) => step::CoverageRead::Unavailable(error),
            Ok(None) => step::CoverageRead::Missing,
            Ok(Some((certificate, view))) => match verify_latest_cell_cut(&certificate, self.cell.as_str(), &view) {
                Ok(verified) => {
                    let living = verified.cut().living();
                    let covered = living.map(|(cut, census)| (cut.bucket.database, CoveredDatabase {
                        version: cut.covered_version, census, open_erase: cut.open_erase,
                    })).collect();
                    step::CoverageRead::Verified(Covered(covered))
                }
                Err(error) => {
                    tracing::warn!(code = %error.code.name, "The newest certified cut restores nothing, so a region loss would cost every commit");
                    step::CoverageRead::Invalid(error)
                }
            },
        };
        let covered = match step::coverage_update(read)? {
            Some(covered) => covered,
            None => Covered::default(),
        };
        *self.observed.lock() = covered;
        Ok(())
    }

    fn of(&self, database: uuid::Uuid) -> RegionCoverage {
        let observed = self.observed.lock().0.get(&database).copied();
        let (covered, open_erase, census_us) = step::coverage(observed.map(|cut| step::Cut {
            version: cut.version, census_us: cut.census.0, open_erase: cut.open_erase,
        }));
        RegionCoverage { covered, open_erase, census_us, limit: self.shipped.max_uncovered_commits }
    }
}

fn unanswered() -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::REGION_UNWITNESSED, "The recovery witness did not answer in time")
}

#[derive(Default)]
struct Observed {
    replaced: bool,
    /// When the newest observation that found the generation serving began.
    serving: Option<(Tick, RelayAnchor)>,
}

/// Monitor: the newest observation of the cell's writer generation, shared by every database of the node.
struct ObservedGeneration {
    journal: Arc<dyn WriterJournal>,
    cell: CellName,
    /// The generation the node started under, or the retired one it found.
    expected: NonZeroU64,
    monotonic: Arc<dyn Monotonic>,
    observed: Mutex<Observed>,
}

impl ObservedGeneration {
    async fn open(journal: Arc<dyn WriterJournal>, cell: CellName, monotonic: Arc<dyn Monotonic>) -> Result<Self> {
        let begun = (monotonic.now(), RelayAnchor::sample(&monotonic));
        let (expected, is_serving) = match journal.read_generation(cell.as_str()).await? {
            WriterGeneration::Serving { generation, .. } => (generation, true),
            WriterGeneration::Retired(grant) => (grant.fence.generation, false),
        };
        let (replaced, serving) = step::initial(is_serving, begun);
        Ok(Self { journal, cell, expected, monotonic, observed: Mutex::new(Observed { replaced, serving }) })
    }

    /// Reads the generation once and answers whether it still serves. `Err` when the witness gave no answer, which leaves
    /// the last observation to age.
    async fn read(&self) -> Result<bool> {
        let begun = (self.monotonic.now(), RelayAnchor::sample(&self.monotonic));
        let current = self.journal.read_generation(self.cell.as_str()).await?;
        let serving = current.admit(self.expected).is_ok();
        let mut observed = self.observed.lock();
        let older = observed.serving.as_ref().map(|(last, _)| *last < begun.0);
        observed.replaced = step::replaced_after(observed.replaced, serving);
        if step::refresh_serving(serving, older) {
            observed.serving = Some(begun);
        }
        Ok(serving)
    }

    async fn observe(&self) -> Result<()> {
        tokio::select! {
            read = self.read() => read.map(drop),
            () = self.monotonic.sleep(OBSERVE_WITHIN) => Err(unanswered()),
        }
    }

    /// The age counts a host suspend. A host without such a clock knows no age, so its observation serves nothing.
    fn answer(&self) -> RegionAnswer {
        let observed = self.observed.lock();
        let age = observed.serving.as_ref().and_then(|(_, begun)| begun.observe(&self.monotonic)).map(|(_, _, age)| age);
        let (witnessed, age_us) = step::observation(age.map(|age| age.as_micros()));
        region_answer(observed.replaced, witnessed, age_us, OBSERVATION_LIVES.as_micros() as u64)
    }
}

#[cfg(test)]
mod tests;
