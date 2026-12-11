use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{
    catalog::Admission,
    head::HeadState,
    index::{IndexSections, Repair, derive::version_of, repaired_sections_at},
    persisted::{ReadKey, prefetch},
    read::published_text_statistics_at_clock,
};
use rtdb_format::event::StoredOperation;
use rtdb_index::{projection::VersionId, router::CommittedRouter, section::SectionKey, text::epochs::{PartitionLimit, PublishedStatistics}};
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
    if observation.defined.def.valid_time && !matches!(query.predicate.valid, rtdb_typed::filter::ValidSelect::At(_)) {
        return Ok(false);
    }
    let table = query.predicate.table.table_ref();
    let resident = head.make_resident(std::slice::from_ref(&table)).await?;
    let source = SignedRanks {
        head: &resident, buffers, memory, scope: &observation.scope, visibility: observation.visibility.as_deref(),
        clock: observation.time,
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

struct SignedRanks<'a> {
    head: &'a HeadState,
    buffers: &'a Arc<BufferPool>,
    memory: &'a Arc<MemoryBudget>,
    visibility: Option<&'a str>,
    scope: &'a ReaderScope,
    clock: Timestamp,
    derivation: TypedDerivation,
}

struct Budget<'a>(&'a mut Admission);

impl read::Admission for Budget<'_> {
    fn charge(&mut self, bytes: u64) -> Result<()> { self.0.charge(bytes) }
}

impl<'a> RankedPageSource for SignedRanks<'a> {
    type Budget = Budget<'a>;
    type Sections = LocalRankedSections<IndexSections>;

    fn generation(&self, table: &TableRef) -> u64 { self.head.meta.table(table).map_or(0, |def| def.generation) }
    fn visibility_column(&self, _: &TableRef) -> Option<&str> { self.visibility }

    fn text_statistics(
        &self, key: &SectionKey, place: &[u8], terms: &[&[u8]], access: RowAccess<'_>, limit: usize,
    ) -> std::result::Result<Option<PublishedStatistics>, PartitionLimit> {
        let cut = self.head.cut();
        published_text_statistics_at_clock(self.head, self.head.snapshot().lineage_erasures(), key, place, terms, access,
            cut.basis.version(), cut.system_time, self.clock, limit)
    }

    fn text_statistics_label(&self, label: &[u8]) -> Result<[u8; 32]> {
        Ok(self.head.snapshot().lineage_keys().text_statistics_label(label))
    }

    async fn rows(&self, def: &Defined, ranges: Vec<KeyRange>, budget: &mut Self::Budget) -> Result<Vec<Vec<(VersionId, AdapterRow)>>> {
        let table = def.def.table.table_ref();
        let keys = ranges.iter().map(|(lo, hi)| ReadKey::Seek { table: table.clone(), lo: lo.clone(), hi: hi.clone() }).collect();
        let cut = self.head.cut();
        let rows = prefetch(self.head, self.buffers, &keys, cut, budget.0).await?;
        let access = self.scope.for_table(self.visibility.is_some());
        let generation = self.generation(&table);
        let admitted = |stored: &rtdb_value::ordered::StructFields<rtdb_value::value::Value>| {
            cells::written_position(stored).is_none_or(|position| position >= generation)
                && access.admits_cell(self.visibility.and_then(|column| stored.get(column)))
        };
        let slices = if def.def.valid_time { usize::MAX } else { 1 };
        ranges.into_iter().map(|(lo, hi)| {
            let mut found = Vec::new();
            for (id, history) in rows.seek(&table, &lo, &hi)? {
                for (event, row) in cells::visible_versions(def, id, history.iter().take(slices), admitted)? {
                    if !row.live_at(self.clock.0) { continue; }
                    let StoredOperation::Put(stored) = &event.operation else { unreachable!("visible versions hold puts"); };
                    let position = cells::written_position(stored).or_else(|| event.position.and_then(|at| u64::try_from(at.transaction.0).ok()))
                        .ok_or_else(crate::transact::invalid_record)?;
                    budget.0.charge(row.charged_bytes() as u64)?;
                    found.push((version_of(event), (row, AdapterOrigin::Committed { database: None, position })));
                }
            }
            Ok(found)
        }).collect()
    }

    async fn sections(&self, key: &SectionKey, range: &KeyRange, _: &BTreeSet<Vec<u8>>, routers: &[CommittedRouter], _: &mut Self::Budget) -> Result<Self::Sections> {
        let cut = self.head.cut().basis.position();
        let sections = if routers.is_empty() {
            repaired_sections_at(self.head.snapshot(), self.buffers, key, range, cut,
                Repair { memory: self.memory, derivation: &self.derivation }).await?
        } else {
            let derivation = RoutedDerivation {
                base: TypedDerivation { cut_time: self.derivation.cut_time, definitions: self.derivation.definitions.clone() },
                routers: routers.to_vec(),
            };
            repaired_sections_at(self.head.snapshot(), self.buffers, key, range, cut,
                Repair { memory: self.memory, derivation: &derivation }).await?
        };
        Ok(LocalRankedSections(sections))
    }

    async fn routers(&self, budget: &mut Self::Budget) -> Result<Vec<CommittedRouter>> {
        committed_vector_routers(self.head, self.buffers, self.head.cut(), budget.0).await
    }

    fn applied_version(&self) -> Option<Version> { Some(self.head.cut().basis.version()) }
    fn vector_routing(&self) -> VectorRouting { VectorRouting::Calibrated }
}
