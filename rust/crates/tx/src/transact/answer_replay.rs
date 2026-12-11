//! Signed answer reads requested by the guard judge after its dependency matcher rechecks.

use std::{collections::{BTreeMap, BTreeSet}, sync::{Arc, Mutex}};

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{
    catalog::Admission,
    head::HeadState,
    index::{Repair, repaired_sections_at},
};
use rtdb_typed::{model::Defined, read::AggregateReplay, recorded_answer::RecordedAnswer};
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{error::Result, hash::Digest, labels::ReaderScope, timestamp::Timestamp};

use crate::typed::derive::TypedDerivation;

mod ranked;

/// A decision-local exchange between the synchronous guard judge and its ordered reader.
/// Every loaded answer is consumed only in rounds at the same predecessor and assigned time.
pub struct AnswerReplays {
    memory: Arc<MemoryBudget>,
    reads: Mutex<BTreeMap<(Vec<u8>, Digest), Read>>,
}

enum Read {
    Requested(Observation),
    Compared(bool),
}

pub(super) struct Observation {
    /// The head of the one owner holding every place it reads at the pinned predecessor (SHARD-v2 R38), which a database of shards
    /// collected; `None` replays on the decider's own head, the single log's.
    pub owner: Option<HeadState>,
    pub answer: RecordedAnswer,
    pub defined: Defined,
    pub generation: u64,
    pub places: BTreeSet<Vec<u8>>,
    pub scope: ReaderScope,
    pub visibility: Option<String>,
    pub time: Timestamp,
}

impl AnswerReplays {
    pub fn new(memory: &Arc<MemoryBudget>) -> Self {
        Self { memory: Arc::clone(memory), reads: Mutex::default() }
    }

    pub(super) fn request(&self, key: &(Vec<u8>, Digest), replay: impl FnOnce() -> Observation) -> Result<bool> {
        let mut reads = self.reads.lock().expect("decision answer reads");
        match reads.entry(key.clone()).or_insert_with(|| Read::Requested(replay())) {
            Read::Requested(_) => Err(super::db_writer::need_reads()),
            Read::Compared(agrees) => Ok(*agrees),
        }
    }

    pub async fn read_at(&self, head: &HeadState, buffers: &Arc<BufferPool>, admission: &mut Admission) -> Result<()> {
        let pending: Vec<_> = {
            let mut reads = self.reads.lock().expect("decision answer reads");
            reads.extract_if(.., |_, read| matches!(read, Read::Requested(_))).collect()
        };
        for (key, read) in pending {
            let Read::Requested(mut observation) = read else { unreachable!("pending answer read") };
            let owner = observation.owner.take();
            let agrees = observation.compare(owner.as_ref().unwrap_or(head), buffers, &self.memory, admission).await?;
            self.reads.lock().expect("decision answer reads").insert(key, Read::Compared(agrees));
        }
        Ok(())
    }
}

impl Observation {
    async fn compare(self, head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, admission: &mut Admission) -> Result<bool> {
        let query = self.answer.query();
        if !self.answer.is_aggregate_page() {
            return ranked::compare(self, head, buffers, memory, admission).await;
        }
        let access = self.scope.for_table(self.visibility.is_some());
        let Some(replay) = AggregateReplay::new(
            &self.defined.def, query, self.generation, &self.places, access, self.visibility.as_deref(),
            |bytes| admission.charge(bytes),
        )? else { return Ok(false); };
        let predecessor = head.cut();
        let sections = match replay.range() {
            Some(range) => {
                let derivation = TypedDerivation {
                    cut_time: predecessor.system_time,
                    definitions: BTreeMap::from([(query.predicate.table.clone(), self.defined.clone())]),
                };
                let resident = head.make_resident(std::slice::from_ref(&replay.section().table)).await?;
                Some(repaired_sections_at(resident.snapshot(), buffers, replay.section(), &range, predecessor.basis.position(),
                    Repair { memory, derivation: &derivation }).await?)
            }
            None => None,
        };
        let cut = rtdb_value::coord::TimedCut { system_time: self.time, ..predecessor };
        self.answer.agrees_signed_answer(&replay.answer(cut, sections.as_ref().map(|sections| sections.read()))?)
    }
}
