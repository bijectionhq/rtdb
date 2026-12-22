//! A node's part in its cell's writer generation, read from the witness that settles a regional loss.
//!
//! The witness fences both sides of a cell that was lost and came back. A writer asks it before each send and again
//! before each acknowledgement. Reads cannot pay that round, so one loop observes the generation for every database of
//! the node, and an observation serves reads for at most [`OBSERVATION_LIVES`] after it began. A retired generation never
//! serves again, so its first observation is kept for good.
//!
//! Only answers are refused. The passes that remove bytes take no answer and run on.

use std::{num::NonZeroU64, sync::Arc, time::Duration};

use logkeeper_contract::{BoxFuture, CellId, ReadResult, Refusal, effects::{Monotonic, RelayAnchor, Tick}};
use parking_lot::Mutex;
use rtdb_keys::family_head::recovery::{RecoveryActivation, cell::{WriterGeneration, WriterJournal}};
use rtdb_log::region_answer::{RegionAnswer, region_answer};
use rtdb_value::error::{Anomaly, Result};
use tokio_util::sync::CancellationToken;

/// How often a node observes the generation.
const OBSERVE_EVERY: Duration = Duration::from_secs(1);
const OBSERVE_WITHIN: Duration = Duration::from_secs(5);
/// How long one observation serves reads, from before its request was sent. A node cut off from the witness answers reads
/// this long, whether its cell was replaced meanwhile or not.
pub const OBSERVATION_LIVES: Duration = Duration::from_secs(30);

/// Serves the local writer and read checks from the same independent authority used to settle a regional loss.
pub struct CellWriterEnrollment {
    _active: Arc<RecoveryActivation>,
    generation: ObservedGeneration,
}

impl CellWriterEnrollment {
    /// Enrolls the node under the generation the witness holds now. A node of a replaced cell starts too, so that its
    /// maintenance runs: it writes nothing and answers no read.
    pub async fn enroll(
        active: Arc<RecoveryActivation>, journal: Arc<dyn WriterJournal>, cell: CellId, monotonic: Arc<dyn Monotonic>,
    ) -> Result<Self> {
        Ok(Self { _active: active, generation: ObservedGeneration::open(journal, cell, monotonic).await? })
    }

    /// Active Object: keeps the observation current until cancelled.
    pub async fn run(&self, cancellation: CancellationToken) {
        cancellation.run_until_cancelled(async {
            loop {
                if let Err(error) = self.generation.observe().await {
                    tracing::warn!(code = %error.code.name, "The recovery witness could not be read; writes stop now, and reads stop when the last observation ends");
                }
                self.generation.monotonic.sleep(OBSERVE_EVERY).await;
            }
        }).await;
    }
}

impl rtdb_log::database_scope::CellWriteFence for CellWriterEnrollment {
    fn check(&self, cell: &CellId) -> BoxFuture<'_, ReadResult<()>> {
        let matches = cell == &self.generation.cell;
        Box::pin(async move {
            if !matches {
                return Err(Refusal::Fenced);
            }
            match self.generation.read().await {
                Ok(true) => Ok(()),
                Ok(false) => Err(Refusal::Fenced),
                Err(_) => Err(Refusal::Unreachable),
            }
        })
    }

    fn region(&self) -> Option<RegionAnswer> { Some(self.generation.answer()) }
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
    cell: CellId,
    /// The generation the node started under, or the retired one it found.
    expected: NonZeroU64,
    monotonic: Arc<dyn Monotonic>,
    observed: Mutex<Observed>,
}

impl ObservedGeneration {
    async fn open(journal: Arc<dyn WriterJournal>, cell: CellId, monotonic: Arc<dyn Monotonic>) -> Result<Self> {
        let begun = (monotonic.now(), RelayAnchor::sample(&monotonic));
        let (expected, observed) = match journal.read_generation(cell.as_str()).await? {
            WriterGeneration::Serving { generation, .. } => (generation, Observed { replaced: false, serving: Some(begun) }),
            WriterGeneration::Retired(fence) => (fence.generation, Observed { replaced: true, serving: None }),
        };
        Ok(Self { journal, cell, expected, monotonic, observed: Mutex::new(observed) })
    }

    /// Reads the generation once and answers whether it still serves. `Err` when the witness gave no answer, which leaves
    /// the last observation to age.
    async fn read(&self) -> Result<bool> {
        let begun = (self.monotonic.now(), RelayAnchor::sample(&self.monotonic));
        let current = self.journal.read_generation(self.cell.as_str()).await?;
        let serving = current.admit(self.expected).is_ok();
        let mut observed = self.observed.lock();
        if !serving {
            observed.replaced = true;
        } else if observed.serving.as_ref().is_none_or(|(last, _)| *last < begun.0) {
            observed.serving = Some(begun);
        }
        Ok(serving)
    }

    async fn observe(&self) -> Result<()> {
        tokio::select! {
            read = self.read() => read.map(drop),
            () = self.monotonic.sleep(OBSERVE_WITHIN) => Err(Anomaly::from_code(
                rtdb_log::errors::REGION_UNWITNESSED, "The recovery witness did not answer in time",
            )),
        }
    }

    /// The age counts a host suspend. A host without such a clock knows no age, so its observation serves nothing.
    fn answer(&self) -> RegionAnswer {
        let observed = self.observed.lock();
        let age = observed.serving.as_ref().and_then(|(_, begun)| begun.observe(&self.monotonic)).map(|(_, _, age)| age);
        let age_us = age.map_or(u64::MAX, |age| u64::try_from(age.as_micros()).unwrap_or(u64::MAX));
        region_answer(observed.replaced, age.is_some(), age_us, OBSERVATION_LIVES.as_micros() as u64)
    }
}

#[cfg(test)]
mod tests;
