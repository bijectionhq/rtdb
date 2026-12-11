//! Signed answer reads requested by the guard judge after its dependency matcher rechecks.

use std::{collections::{BTreeMap, BTreeSet}, sync::{Arc, Mutex}};

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{
    catalog::Admission,
    head::HeadState,
    index::{IndexSections, Repair, SectionDerivation, repaired_sections_at},
};
use rtdb_index::section::SectionKey;
use rtdb_typed::{model::Defined, read::AggregateReplay, recorded_answer::RecordedAnswer, submit::Branch};
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{error::Result, hash::Digest, index_key::KeyRange, labels::ReaderScope, timestamp::Timestamp};

use crate::typed::derive::TypedDerivation;

use super::AnswerOwner;

mod ranked;

/// A decision-local exchange between the synchronous guard judge and its ordered reader.
/// Every loaded answer is consumed only in rounds at the same predecessor and assigned time.
pub struct AnswerReplays {
    memory: Arc<MemoryBudget>,
    reads: Mutex<BTreeMap<(Vec<u8>, Digest), Read>>,
    arm: Option<Mutex<ArmRead>>,
}

#[derive(Clone, Copy)]
enum ArmRead {
    Selecting,
    Requested(Branch),
    Loaded(Branch),
}

enum Read {
    Requested(Observation),
    Compared(bool),
}

pub(super) struct Observation {
    /// Every owner of the places it reads at the pinned predecessor (SHARD-v2 R38), which a database of shards collected, each
    /// with the places it answers for. Empty replays on the decider's own head, the single log's; one owner replays on its head;
    /// several merge their signed entries and rows at the one pin, as a read across them does.
    pub owners: Vec<AnswerOwner>,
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
        Self { memory: Arc::clone(memory), reads: Mutex::default(), arm: None }
    }

    /// Placed decisions let their ordered reader load a selected arm's owner evidence.
    pub fn across_owners(memory: &Arc<MemoryBudget>) -> Self {
        Self { arm: Some(Mutex::new(ArmRead::Selecting)), ..Self::new(memory) }
    }

    pub(super) fn require_arm(&self, branch: Branch) -> Result<()> {
        let Some(arm) = &self.arm else { return Ok(()) };
        let mut arm = arm.lock().expect("decision arm read");
        match *arm {
            ArmRead::Selecting => *arm = ArmRead::Requested(branch),
            ArmRead::Requested(requested) if requested == branch => {}
            ArmRead::Loaded(loaded) if loaded == branch => return Ok(()),
            ArmRead::Requested(_) | ArmRead::Loaded(_) =>
                return Err(super::frame::order_error("The selected arm changed at the ordered predecessor")),
        }
        Err(super::db_writer::need_reads())
    }

    pub fn requested_arm(&self) -> Option<Branch> {
        match *self.arm.as_ref()?.lock().expect("decision arm read") {
            ArmRead::Requested(branch) => Some(branch),
            ArmRead::Selecting | ArmRead::Loaded(_) => None,
        }
    }

    pub fn arm_loaded(&self, branch: Branch) {
        let mut arm = self.arm.as_ref().expect("ordered arm read").lock().expect("decision arm read");
        assert!(matches!(*arm, ArmRead::Requested(requested) if requested == branch));
        *arm = ArmRead::Loaded(branch);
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
            // The sole owner's head replaces the decider's, as before; several are merged inside the comparison.
            let owner = (observation.owners.len() == 1).then(|| observation.owners[0].head.clone());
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
                Some(self.sections(head, replay.section(), &range, &derivation, buffers, memory).await?)
            }
            None => None,
        };
        let cut = rtdb_value::coord::TimedCut { system_time: self.time, ..predecessor };
        self.answer.agrees_signed_answer(&replay.answer(cut, sections.as_ref().map(|sections| sections.read()))?)
    }

    /// The signed sections of `key` over `range` at the pin. At one owner (or none), the head's own. Across owners (SHARD-v2
    /// R38), each owner's repaired sections at the one pinned position, kept to the places that owner held there before any
    /// merge (R30), as one set: the read over the union merges their runs in the index's own order, so a split place sums its
    /// owners' partials exactly as a read across the owners does.
    async fn sections(
        &self, head: &HeadState, key: &SectionKey, range: &KeyRange, derivation: &dyn SectionDerivation,
        buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>,
    ) -> Result<IndexSections> {
        let tables = std::slice::from_ref(&key.table);
        if self.owners.len() < 2 {
            let resident = head.make_resident(tables).await?;
            return repaired_sections_at(resident.snapshot(), buffers, key, range, head.cut().basis.position(), Repair { memory, derivation }).await;
        }
        // One position for every owner: the decision's predecessor, never an owner's own head position.
        let position = head.cut().basis.position();
        let mut parts = Vec::with_capacity(self.owners.len());
        for owner in &self.owners {
            let resident = owner.head.make_resident(tables).await?;
            let held = repaired_sections_at(resident.snapshot(), buffers, key, range, position, Repair { memory, derivation }).await?;
            parts.push(held.retaining_places(|place| (owner.owns)(place))?);
        }
        IndexSections::union(parts).ok_or_else(super::invalid_record)
    }
}
