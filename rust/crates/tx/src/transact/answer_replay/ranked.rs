use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_catalog::Admission;
use rtdb_fold_persisted::{head::HeadState, index::{IndexSections, Repair, SectionDerivation, derive::version_of, repaired_sections_at}, persisted::{ReadKey, prefetch}, read::published_text_statistics_at_clock};
use rtdb_format::event::StoredOperation;
use rtdb_index::{projection::VersionId, router::CommittedRouter, section::SectionKey};
use rtdb_text_epochs::epochs::{PartitionLimit, PublishedStatistics};
use rtdb_typed::{model::Defined, read::{self, AdapterOrigin, AdapterRow, LocalRankedSections, RankedPageSource, VectorRouting}};
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{
    coord::{TimedCut, Version}, error::Result, id::TableRef, index_key::KeyRange, labels::{ReaderScope, RowAccess},
    timestamp::Timestamp,
};

use crate::typed::{cells, derive::{RoutedDerivation, TypedDerivation}, routers::committed_vector_routers};

use super::Observation;

pub(super) async fn compare(
    observation: Observation, head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, admission: &mut Admission,
) -> Result<bool> {
    let query = observation.answer.query();
    let table = query.predicate.table.table_ref();
    // One head replays as the single log does (the decider's, or its sole owner's). Several owners (SHARD-v2 R38) each hold
    // the part of the places they owned at the pin, read together as one cut.
    let parts = if observation.owners.len() > 1 {
        let mut parts = Vec::with_capacity(observation.owners.len());
        for owner in &observation.owners {
            parts.push(Part {
                head: owner.head.make_resident(std::slice::from_ref(&table)).await?,
                owns: Some(Arc::clone(&owner.owns)),
                anchors: Some(Arc::clone(&owner.anchors)),
            });
        }
        parts
    } else {
        vec![Part { head: head.make_resident(std::slice::from_ref(&table)).await?, owns: None, anchors: None }]
    };
    let source = SignedRanks {
        parts: &parts, position: head.cut().basis.position(), buffers, memory, scope: &observation.scope,
        visibility: observation.visibility.as_deref(), clock: observation.time,
        derivation: TypedDerivation {
            cut_time: head.cut().system_time,
            definitions: BTreeMap::from([(query.predicate.table.clone(), observation.defined.clone())]),
        },
    };
    let cut = TimedCut { system_time: observation.time, ..head.cut() };
    let access = observation.scope.for_table(observation.visibility.is_some());
    let answer = read::replay_ranked(&source, cut, &observation.defined, query, &observation.places, &mut Budget(admission), access).await?;
    observation.answer.agrees_signed_answer(&answer)
}

type Authority = Arc<dyn Fn(&[u8]) -> Result<bool> + Send + Sync>;

/// One head a ranked replay reads. `owns` and `anchors` are absent for the single head, which holds every place; across owners
/// they say which places the head answers for and whose published text statistics it holds.
struct Part {
    head: HeadState,
    owns: Option<Authority>,
    anchors: Option<Authority>,
}

impl Part {
    fn owns(&self, place: &[u8]) -> Result<bool> { self.owns.as_ref().map_or(Ok(true), |owns| owns(place)) }

    fn anchors(&self, place: &[u8]) -> Result<bool> { self.anchors.as_ref().map_or(Ok(true), |anchors| anchors(place)) }
}

struct SignedRanks<'a> {
    parts: &'a [Part],
    /// The one position every owner is read at: the decision's predecessor, never an owner's own head position.
    position: u64,
    buffers: &'a Arc<BufferPool>,
    memory: &'a Arc<MemoryBudget>,
    visibility: Option<&'a str>,
    scope: &'a ReaderScope,
    clock: Timestamp,
    derivation: TypedDerivation,
}

impl SignedRanks<'_> {
    fn first(&self) -> &HeadState { &self.parts[0].head }

    fn merged(&self) -> bool { self.parts.len() > 1 }
}

struct Budget<'a>(&'a mut Admission);

impl read::Admission for Budget<'_> {
    fn admit(&mut self, bytes: u64) -> Result<()> { self.0.charge(bytes) }
    fn charged(&self) -> u64 { read::Admission::charged(&*self.0) }
    fn release(&mut self, bytes: u64) { read::Admission::release(&mut *self.0, bytes) }
    fn ceiling(&mut self) -> &mut Option<u64> { read::Admission::ceiling(&mut *self.0) }
}

impl<'a> RankedPageSource for SignedRanks<'a> {
    type Budget = Budget<'a>;
    type Sections = LocalRankedSections<IndexSections>;

    fn generation(&self, table: &TableRef) -> u64 { self.first().meta.table(table).map_or(0, |def| def.generation) }
    fn visibility_column(&self, _: &TableRef) -> Option<&str> { self.visibility }

    /// A place's published statistics are its anchor cell's owner's at the pin, which only the anchor advances, from every
    /// owner's exact partials (SHARD-v2 R57 §3.1): never summed or recounted here. The single head is every place's anchor.
    fn text_statistics(
        &self, key: &SectionKey, place: &[u8], terms: &[&[u8]], access: RowAccess<'_>, limit: usize,
    ) -> std::result::Result<Option<PublishedStatistics>, PartitionLimit> {
        // An owner whose authority cannot be named holds no statistics: the replay then disagrees, which is a fresh read.
        let Some(part) = self.parts.iter().find(|part| part.anchors(place).unwrap_or(false)) else { return Ok(None) };
        let head = &part.head;
        let cut = head.cut();
        published_text_statistics_at_clock(head, head.snapshot().lineage_erasures(), key, place, terms, access,
            cut.basis.version(), cut.system_time, self.clock, limit)
    }

    fn text_statistics_label(&self, label: &[u8]) -> Result<[u8; 32]> {
        Ok(self.first().snapshot().lineage_keys().text_statistics_label(label))
    }

    /// Group all owners of a split place by requested point. An empty
    /// resolved group differs from a point with no answering owner.
    async fn rows(&self, def: &Defined, ranges: Vec<KeyRange>, budget: &mut Self::Budget) -> Result<Vec<Vec<(VersionId, AdapterRow)>>> {
        let table = def.def.table.table_ref();
        let access = self.scope.for_table(self.visibility.is_some());
        let generation = self.generation(&table);
        let admitted = |stored: &rtdb_value::ordered::StructFields<rtdb_value::value::Value>| {
            cells::written_position(stored).is_none_or(|position| position >= generation)
                && access.admits_cell(self.visibility.and_then(|column| stored.get(column)))
        };
        let slices = if def.def.valid_time() { usize::MAX } else { 1 };
        let mut groups = vec![None; ranges.len()];
        for part in self.parts {
            let mut mine = Vec::with_capacity(ranges.len());
            for (index, range) in ranges.iter().enumerate() {
                let (place, _) = rtdb_value::place::split_key(&range.0).ok_or_else(crate::errors::invalid_record)?;
                if part.owns(place)? { mine.push((index, range)); }
            }
            if mine.is_empty() { continue; }
            let keys = mine.iter().map(|(_, (lo, hi))| ReadKey::Seek { table: table.clone(), lo: lo.clone(), hi: hi.clone() }).collect();
            let rows = prefetch(&part.head, self.buffers, &keys, part.head.cut(), budget.0).await?;
            for (index, (lo, hi)) in mine {
                let found = groups[index].get_or_insert_with(Vec::new);
                for (id, history) in rows.seek(&table, lo, hi)? {
                    for (event, row) in cells::visible_versions(def, id, history.iter().take(slices), admitted)? {
                        if !row.live_at(self.clock.0) { continue; }
                        let StoredOperation::Put(stored) = &event.operation else { unreachable!("visible versions hold puts"); };
                        let position = cells::written_position(stored).or_else(|| event.position.and_then(|at| u64::try_from(at.transaction.0).ok()))
                            .ok_or_else(crate::errors::invalid_record)?;
                        budget.0.charge(row.charged_bytes() as u64)?;
                        found.push((version_of(event), (row, AdapterOrigin::Committed { database: None, position })));
                    }
                }
            }
        }
        groups.into_iter().map(|group| group.ok_or_else(crate::errors::invalid_record)).collect()
    }

    /// Across owners, each owner's repaired sections kept to the places it held at the pin before any merge (R30), as one set.
    async fn sections(&self, key: &SectionKey, range: &KeyRange, places: &BTreeSet<Vec<u8>>, routers: &[CommittedRouter], _: &mut Self::Budget) -> Result<Self::Sections> {
        // A missing place has no posting to trigger a later point lookup.
        for place in places {
            let mut covered = false;
            for part in self.parts {
                covered |= part.owns(place)?;
            }
            if !covered { return Err(crate::errors::invalid_record()); }
        }
        let routed = RoutedDerivation {
            base: TypedDerivation { cut_time: self.derivation.cut_time, definitions: self.derivation.definitions.clone() },
            routers: routers.to_vec(),
        };
        let derivation: &dyn SectionDerivation = if routers.is_empty() { &self.derivation } else { &routed };
        let mut held = Vec::with_capacity(self.parts.len());
        for part in self.parts {
            let sections = repaired_sections_at(part.head.snapshot(), self.buffers, key, range, self.position,
                Repair { memory: self.memory, derivation }).await?;
            held.push(if self.merged() { sections.retaining_places(|place| part.owns(place))? } else { sections });
        }
        Ok(LocalRankedSections(IndexSections::union(held).ok_or_else(crate::errors::invalid_record)?))
    }

    /// Each owner's router of a place is its own (SHARD-v2 R57 §3): the replay routes through every owner's at the pin.
    async fn routers(&self, budget: &mut Self::Budget) -> Result<Vec<CommittedRouter>> {
        let mut routers = Vec::new();
        for part in self.parts {
            let held = committed_vector_routers(&part.head, self.buffers, part.head.cut(), budget.0).await?;
            for router in held {
                if part.owns(&router.generation.id().scope.place)? { routers.push(router); }
            }
        }
        Ok(routers)
    }

    fn applied_version(&self) -> Option<Version> { self.parts.iter().map(|part| part.head.cut().basis.version()).max() }
    fn vector_routing(&self) -> VectorRouting { VectorRouting::Calibrated }
}
