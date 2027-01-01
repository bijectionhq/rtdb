//! Signed answer reads requested by the guard judge after its dependency matcher rechecks.

use std::{collections::{BTreeMap, BTreeSet}, sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError}};

use rtdb_budget::memory::MemoryBudget;
use rtdb_catalog::Admission;
use rtdb_fold_persisted::{head::HeadState, index::{IndexSections, Repair, SectionDerivation, repaired_sections_at}};
use rtdb_index::section::SectionKey;
use rtdb_schema::model::Defined;
use rtdb_query::sections::{read::AggregateReplay, query_witness::QueryReplay};
use rtdb_unit_store::cache::BufferPool;
use {rtdb_storage_encoding::{hash::Digest, index_key::KeyRange}, rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_domain::scope::ScopeFilter};

use crate::typed::derive::TypedDerivation;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod comparison;
mod ranked;
pub(super) use ranked::committed_position;

use comparison::Read;

/// A decision-local exchange between the synchronous guard judge and its ordered reader.
/// Every loaded answer is consumed only in rounds at the same predecessor and assigned time.
pub struct AnswerReplays {
    memory: Arc<MemoryBudget>,
    predecessor: OnceLock<(HeadState, Timestamp)>,
    reads: Mutex<BTreeMap<(Vec<u8>, Digest), Read<Observation>>>,
}

pub(super) struct Observation {
    pub answer: QueryReplay,
    pub defined: Defined,
    pub places: BTreeSet<Vec<u8>>,
    pub scope: ScopeFilter,
    pub visibility: Option<String>,
}

impl AnswerReplays {
    pub fn new(memory: &Arc<MemoryBudget>) -> Self {
        Self { memory: Arc::clone(memory), predecessor: OnceLock::new(), reads: Mutex::new(BTreeMap::new()) }
    }

    /// A panic under the lock leaves every read whole: each enters or leaves the map in one step.
    fn reads(&self) -> MutexGuard<'_, BTreeMap<(Vec<u8>, Digest), Read<Observation>>> {
        self.reads.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Capture the judge's actual immutable head, including its family mask.
    /// No later read task can substitute a new head, even for an empty selection.
    pub(super) fn request(
        &self, key: &(Vec<u8>, Digest), head: &HeadState, time: Timestamp, replay: impl FnOnce() -> Observation,
    ) -> Result<bool> {
        rtdb_fold_persisted::index::require_read_owner(head, head.cut().basis)?;
        let (pinned, assigned) = self.predecessor.get_or_init(|| (head.clone(), time));
        // Writer rounds retain the same catalog. A control frame can
        // advance without changing the row cut, and a family erase can change
        // the mask without advancing either position.
        if !comparison::same_round(
            Arc::ptr_eq(&pinned.meta, &head.meta), Arc::ptr_eq(pinned.catalog(), head.catalog()),
            pinned.snapshot().lineage_erasures() == head.snapshot().lineage_erasures(),
            pinned.applied_version().0, head.applied_version().0, assigned.0, time.0,
        ) {
            use rtdb_storage_encoding::read_token::{DerivedReadToken, TokenPayload};
            return Err(DerivedReadToken::invalid());
        }
        let mut reads = self.reads();
        let read = reads.entry(key.clone()).or_insert_with(|| Read::Requested(replay()));
        comparison::answer(read).ok_or_else(super::db_writer::need_reads)
    }

    /// Whether the judge asked for an answer that [`Self::read_pending`] has not compared yet.
    pub(crate) fn awaits_reads(&self) -> bool {
        self.reads().values().any(|read| comparison::answer(read).is_none())
    }

    pub async fn read_pending(&self, buffers: &Arc<BufferPool>, admission: &mut Admission) -> Result<()> {
        let Some((head, time)) = self.predecessor.get() else { return Ok(()); };
        let pending: Vec<_> = {
            let mut reads = self.reads();
            reads.extract_if(.., |_, read| comparison::answer(read).is_none()).collect()
        };
        for (key, read) in pending {
            let Read::Requested(observation) = read else { continue };
            let result = observation.compare(head, *time, buffers, &self.memory, admission).await;
            let compared = comparison::finish(result)?;
            self.reads().insert(key, compared);
        }
        Ok(())
    }
}

impl Observation {
    async fn compare(self, head: &HeadState, time: Timestamp, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, admission: &mut Admission) -> Result<bool> {
        let query = self.answer.query();
        if !self.answer.is_aggregate_page() {
            return ranked::compare(self, head, time, buffers, memory, admission).await;
        }
        let access = self.scope.access();
        let generation = ranked::generation_of(head.meta.table(&query.predicate.table.table_ref()).map(|definition| definition.generation));
        let Some(replay) = AggregateReplay::new(
            &self.defined.def, query, generation, &self.places, access, self.visibility.as_deref(),
            |bytes| admission.charge(bytes),
        )? else { return Ok(false); };
        let predecessor = head.cut();
        let derivation = self.derivation(predecessor.system_time);
        let sections = match replay.range() {
            Some(range) => Some(self.sections(head, replay.section(), &range, &derivation, buffers, memory).await?),
            None => None,
        };
        let cut = rtdb_storage_encoding::coord::TimedCut { system_time: time, ..predecessor };
        self.answer.agrees_signed_answer(&replay.answer(cut, sections.as_ref().map(|sections| sections.read()))?)
    }

    /// Derives the sections of the observed table alone.
    fn derivation(&self, cut_time: Timestamp) -> TypedDerivation {
        let table = self.answer.query().predicate.table.clone();
        TypedDerivation { cut_time, definitions: Arc::new(BTreeMap::from([(table, self.defined.clone())])) }
    }

    async fn sections(
        &self, head: &HeadState, key: &SectionKey, range: &KeyRange, derivation: &dyn SectionDerivation,
        buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>,
    ) -> Result<IndexSections> {
        let tables = std::slice::from_ref(&key.table);
        let resident = head.make_resident(tables).await?;
        let snapshot = rtdb_fold_persisted::index::section_snapshot(&resident, &key.table)?;
        repaired_sections_at(snapshot, buffers, key, range, head.cut().basis.position(), Repair { memory, derivation }).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_fold_persisted::{catalog::PageCache, history::DbHead};
    use rtdb_storage_encoding::coord::{SpaceId, Version};

    #[test]
    fn a_pending_or_failed_comparison_supplies_no_answer() {
        assert_eq!(comparison::answer(&Read::Requested(3)), None);
        assert!(matches!(comparison::finish::<(), _>(Err(9u8)), Err(9)));
        for agrees in [false, true] {
            let read = comparison::finish::<(), u8>(Ok(agrees)).unwrap();
            assert_eq!(comparison::answer(&read), Some(agrees));
        }
    }

    #[test]
    fn compared_answers_cannot_cross_a_control_frame_mask_catalog_or_clock() {
        let memory = MemoryBudget::new(1 << 20);
        let store: Arc<rtdb_unit_store::unit_store::UnitStore> = rtdb_unit_store::memory::writer();
        let head = HeadState::empty(
            SpaceId([3; 32]), DbHead::genesis([1; 16]), &store, PageCache::new(Arc::clone(&memory)),
            rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys(),
        );
        let reads = AnswerReplays::new(&memory);
        let key = (vec![1], [2; 32]);
        let time = Timestamp(17);
        reads.predecessor.get_or_init(|| (head.clone(), time));
        reads.reads.lock().unwrap().insert(key.clone(), Read::Compared(true));
        let cached = |head: &HeadState, at| reads.request(&key, head, at, || unreachable!());
        assert!(cached(&head.clone(), time).unwrap());
        assert!(cached(&head, Timestamp(18)).is_err());
        let other = HeadState::empty(
            SpaceId([4; 32]), DbHead::genesis([1; 16]), &store, PageCache::new(Arc::clone(&memory)),
            rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys(),
        );
        let replaced = head.clone().with_catalog(Arc::clone(other.catalog()));
        assert!(Arc::ptr_eq(&head.meta, &replaced.meta));
        assert!(cached(&replaced, time).is_err());
        assert!(cached(&head.clone().with_applied_version(Version(1)), time).is_err());
        let mut masks = rtdb_fold_core::erasure::LineageErasures::default();
        masks.close_units([[7; 32]], Timestamp(15));
        assert!(cached(&head.with_lineage_erasures(Arc::new(masks)), time).is_err());
        let table = rtdb_storage_encoding::id::TableRef::new("app", "items");
        let meta = head.meta.define(table, rtdb_fold_persisted::meta::BranchTable::default(), Timestamp::MIN).unwrap();
        assert!(cached(&head.with_meta(Arc::new(meta)), time).is_err());
    }
}
