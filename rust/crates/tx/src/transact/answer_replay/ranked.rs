use std::{collections::BTreeMap, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_catalog::Admission;
use rtdb_fold_persisted::{head::HeadState, index::{IndexSections, Repair, SectionDerivation, derive::version_of, ordered_fronts_at, repaired_sections_at}, persisted::{ReadKey, prefetch}, read::published_text_statistics_at_clock};
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_index::{projection::VersionId, router::CommittedRouter, section::{SectionKey, front::{RangeFront, Reading}}};
use rtdb_text_epochs::epochs::{PartitionLimit, PublishedStatistics};
use rtdb_typed_model::{model::Defined, read::{self, AdapterOrigin, AdapterRow}};
use rtdb_typed_engine::read::{RankedPageSource, VectorRouting};
use rtdb_unit_store::cache::BufferPool;
use {rtdb_storage_encoding::{coord::{TimedCut, Version}, id::Iid, index_key::{KeyRange, KeyRanges}}, rtdb_value::{error::Result, id::TableRef, timestamp::Timestamp}, rtdb_domain::scope::{ScopeFilter, RowAccess}};

use crate::typed::{cells, derive::{RoutedDerivation, TypedDerivation}, placer::row_iid};
use rtdb_fold_persisted::router_rows::committed_vector_routers;

use super::Observation;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod replay_step;
pub(super) use replay_step::generation_of;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ranked_w35_step;
use ranked_w35_step as step;

pub(super) async fn compare(
    observation: Observation, head: &HeadState, time: Timestamp, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, admission: &mut Admission,
) -> Result<bool> {
    let query = observation.answer.query();
    let table = query.predicate.table.table_ref();
    let source = SignedRanks {
        head: head.make_resident(std::slice::from_ref(&table)).await?,
        buffers, memory, scope: &observation.scope,
        visibility: observation.visibility.as_deref(), clock: time,
        derivation: TypedDerivation {
            cut_time: head.cut().system_time,
            definitions: BTreeMap::from([(query.predicate.table.clone(), observation.defined.clone())]),
        },
    };
    let cut = TimedCut { system_time: time, ..head.cut() };
    let access = observation.scope.for_table(observation.visibility.is_some());
    observation.answer.replays(&source, cut, &observation.defined, &observation.places, &mut Budget(admission), access).await
}

struct SignedRanks<'a> {
    head: HeadState,
    buffers: &'a Arc<BufferPool>,
    memory: &'a Arc<MemoryBudget>,
    visibility: Option<&'a str>,
    scope: &'a ScopeFilter,
    clock: Timestamp,
    derivation: TypedDerivation,
}

struct Budget<'a>(&'a mut Admission);

impl rtdb_budget::admission::Admission for Budget<'_> {
    fn admit(&mut self, bytes: u64) -> Result<()> { self.0.charge(bytes) }
    fn charged(&self) -> u64 { rtdb_budget::admission::Admission::charged(&*self.0) }
    fn release(&mut self, bytes: u64) { rtdb_budget::admission::Admission::release(&mut *self.0, bytes) }
    fn ceiling(&mut self) -> &mut Option<u64> { rtdb_budget::admission::Admission::ceiling(&mut *self.0) }
}

/// The position at which the version that `event` put was written.
pub(in crate::transact) fn committed_position(event: &StoredEvent) -> Result<u64> {
    let StoredOperation::Put(stored) = &event.operation else { return Err(crate::errors::invalid_record()) };
    step::row_position(cells::written_position(stored), event.position.map(|at| at.transaction.0)).ok_or_else(crate::errors::invalid_record)
}

impl SignedRanks<'_> {
    /// The row that each range asks for, by its iid and its key.
    fn points(&self, table: &TableRef, ranges: Vec<KeyRange>) -> Result<Vec<(Iid, Vec<u8>)>> {
        let (keys, class) = (self.head.snapshot().lineage_keys(), self.head.snapshot().placement(table));
        ranges.into_iter().map(|point| {
            let (id, _) = &point;
            if !step::names_row(rtdb_storage_encoding::row_key::split_key(id).is_some(), rtdb_typed_model::seek::row_point(id) == point) {
                return Err(crate::errors::invalid_record());
            }
            Ok((row_iid(keys, class, table, id)?, point.0))
        }).collect()
    }
}

impl<'a> RankedPageSource for SignedRanks<'a> {
    type Budget = Budget<'a>;
    type Sections = IndexSections;

    fn generation(&self, table: &TableRef) -> u64 { generation_of(self.head.meta.table(table).map(|def| def.generation)) }
    fn visibility_column(&self, _: &TableRef) -> Option<&str> { self.visibility }

    fn text_statistics(
        &self, key: &SectionKey, place: &[u8], terms: &[&[u8]], access: RowAccess<'_>, live_at: Timestamp, limit: usize,
    ) -> std::result::Result<Option<PublishedStatistics>, PartitionLimit> {
        let head = &self.head;
        let cut = head.cut();
        published_text_statistics_at_clock(head, head.snapshot().lineage_erasures(), key, place, terms, access,
            cut.basis.version(), cut.system_time, live_at, limit)
    }

    fn text_statistics_label(&self, label: &[u8]) -> Result<[u8; 32]> {
        Ok(self.head.snapshot().lineage_keys().text_statistics_label(label))
    }

    async fn rows(&self, def: &Defined, ranges: Vec<KeyRange>, budget: &mut Self::Budget) -> Result<Vec<Vec<(VersionId, AdapterRow)>>> {
        let table = def.def.table.table_ref();
        let access = self.scope.for_table(self.visibility.is_some());
        let generation = self.generation(&table);
        let admitted = |stored: &rtdb_value::ordered::StructFields<rtdb_value::value::Value>| {
            let predates = rtdb_fold_persisted::census::predates_generation(generation, cells::written_position(stored));
            step::is_admitted(predates, access.admits_cell(self.visibility.and_then(|column| stored.get(column))))
        };
        if ranges.is_empty() { return Ok(Vec::new()); }
        let points = self.points(&table, ranges)?;
        // Of a row that is written again and again, only the versions that stand are read.
        let asked = points.iter().map(|(iid, _)| ReadKey::Believed { table: table.clone(), iid: *iid, from: Timestamp::MIN }).collect();
        let rows = prefetch(&self.head, self.buffers, &asked, self.head.cut(), budget.0).await?;
        points.into_iter().map(|(iid, id)| {
            let mut found = Vec::new();
            for (event, row) in cells::visible_versions(def, &id, rows.believed(&table, iid, Timestamp::MIN)?.iter(), admitted)? {
                if !row.live_at(self.clock.0) { continue; }
                let position = committed_position(event)?;
                budget.0.charge(row.charged_bytes() as u64)?;
                found.push((version_of(event), (row, AdapterOrigin::Committed { database: None, position })));
            }
            Ok(found)
        }).collect()
    }

    async fn sections(&self, key: &SectionKey, ranges: &KeyRanges, routers: &[CommittedRouter], _: &mut Self::Budget) -> Result<Self::Sections> {
        let routed = RoutedDerivation {
            base: TypedDerivation { cut_time: self.derivation.cut_time, definitions: self.derivation.definitions.clone() },
            routers: routers.to_vec(),
        };
        let derivation: &dyn SectionDerivation = if routers.is_empty() { &self.derivation } else { &routed };
        let snapshot = rtdb_fold_persisted::index::section_snapshot(&self.head, &key.table)?;
        repaired_sections_at(snapshot, self.buffers, key, ranges.clone(), self.head.cut().basis.position(),
            Repair { memory: self.memory, derivation }).await
    }

    async fn fronts(&self, key: &SectionKey, ranges: &[KeyRange], reading: Reading, _: &mut Self::Budget) -> Result<Vec<RangeFront<Self::Sections>>> {
        let snapshot = rtdb_fold_persisted::index::section_snapshot(&self.head, &key.table)?;
        ordered_fronts_at(snapshot, self.buffers, key, ranges, self.head.cut().basis.position(), reading,
            Repair { memory: self.memory, derivation: &self.derivation }).await
    }

    async fn routers(&self, budget: &mut Self::Budget) -> Result<Vec<CommittedRouter>> {
        committed_vector_routers(&self.head, self.buffers, self.head.cut(), budget.0).await
    }

    fn applied_version(&self) -> Option<Version> { Some(self.head.cut().basis.version()) }
    fn vector_routing(&self) -> VectorRouting { VectorRouting::Calibrated }
}
