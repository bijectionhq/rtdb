//! Signed answer reads requested by the guard judge after its dependency matcher rechecks.

use std::{collections::BTreeMap, sync::{Arc, Mutex}};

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

/// A decision-local exchange between the synchronous guard judge and its ordered reader.
/// Every loaded answer is consumed only in rounds at the same predecessor and assigned time.
pub struct AnswerReplays {
    memory: Arc<MemoryBudget>,
    reads: Mutex<BTreeMap<(Vec<u8>, Digest), Read>>,
}

enum Read {
    Requested(Aggregate),
    Compared(bool),
}

pub(super) struct Aggregate {
    pub answer: RecordedAnswer,
    pub defined: Defined,
    pub generation: u64,
    pub scope: ReaderScope,
    pub visibility: Option<String>,
    pub time: Timestamp,
}

impl AnswerReplays {
    pub fn new(memory: &Arc<MemoryBudget>) -> Self {
        Self { memory: Arc::clone(memory), reads: Mutex::default() }
    }

    pub(super) fn aggregate(&self, key: &(Vec<u8>, Digest), replay: impl FnOnce() -> Aggregate) -> Result<bool> {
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
            let Read::Requested(aggregate) = read else { unreachable!("pending answer read") };
            let agrees = aggregate.compare(head, buffers, &self.memory, admission).await?;
            self.reads.lock().expect("decision answer reads").insert(key, Read::Compared(agrees));
        }
        Ok(())
    }
}

impl Aggregate {
    async fn compare(self, head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, admission: &mut Admission) -> Result<bool> {
        let query = self.answer.query();
        let access = self.scope.for_table(self.visibility.is_some());
        let Some(replay) = AggregateReplay::new(
            &self.defined.def, query, self.generation, &query.predicate.places, access, self.visibility.as_deref(),
            |bytes| admission.charge(bytes),
        )? else { return Ok(false); };
        let predecessor = head.cut();
        let sections = match replay.range() {
            Some(range) => {
                let derivation = TypedDerivation {
                    cut_time: predecessor.system_time,
                    definitions: BTreeMap::from([(query.predicate.table.clone(), self.defined.clone())]),
                };
                Some(repaired_sections_at(head.snapshot(), buffers, replay.section(), &range, predecessor.basis.position(),
                    Repair { memory, derivation: &derivation }).await?)
            }
            None => None,
        };
        let cut = rtdb_value::coord::TimedCut { system_time: self.time, ..predecessor };
        self.answer.agrees_aggregate_page(&replay.answer(cut, sections.as_ref().map(|sections| sections.read()))?)
    }
}
