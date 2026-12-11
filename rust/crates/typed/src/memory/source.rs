use std::{collections::BTreeSet, sync::Arc};

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::{
    coord::TimedCut,
    error::{Anomaly, BusyKind, Kind, Result},
    id::TableRef,
    index_key::KeyRange,
    labels::ReaderScope,
    timestamp::Timestamp,
};

use rtdb_index::{projection::VersionId, router::CommittedRouter, section::{EraseMask, IndexRead, Section, SectionKey}};
use crate::{model::{Defined, TableName}, read::{AdapterRow, Admission, KeyIndex, LocalRankedSections, OwnerSectionSource, ReadSections, SectionSource, VectorRouting}, seek::{places_key, units_key}};

use super::State;

pub(super) struct MemorySections<'a> {
    pub database: [u8; 16],
    pub cut: TimedCut,
    pub scope: &'a ReaderScope,
    pub state: &'a State,
    pub mask: BTreeSet<VersionId>,
}

pub struct Budget {
    limit: Arc<MemoryBudget>,
    reservations: Vec<Arc<MemoryReservation>>,
}

impl Budget {
    pub fn new(limit: usize) -> Self {
        Self { limit: MemoryBudget::new(limit), reservations: Vec::new() }
    }
}

impl Admission for Budget {
    fn charge(&mut self, bytes: u64) -> Result<()> {
        let bytes = usize::try_from(bytes).map_err(|_| {
            let kind = Kind::Busy(BusyKind::ResourceExhausted);
            Anomaly::from_code(kind.code(), "The typed read exceeds its memory budget")
        })?;
        self.reservations.push(self.limit.reserve(bytes)?);
        Ok(())
    }
}

pub struct HeldSections {
    cut: u64,
    sections: Vec<Section>,
    mask: EraseMask,
}

impl ReadSections for HeldSections {
    fn read(&self) -> IndexRead<'_> { IndexRead::new(&self.sections, self.cut, &self.mask) }
}

fn inside((lo, hi): &KeyRange, key: &[u8]) -> bool {
    key >= lo.as_slice() && (hi.is_empty() || key < hi.as_slice())
}

impl OwnerSectionSource for MemorySections<'_> {
    type Budget = Budget;
    type Sections = HeldSections;

    async fn owner_sections(&self, key: &SectionKey, range: &KeyRange, budget: &mut Budget) -> Result<Vec<HeldSections>> {
        Ok(vec![self.sections(key, range, &[], budget).await?])
    }
}

impl SectionSource for MemorySections<'_> {
    type RankedSections = LocalRankedSections<HeldSections>;

    fn vector_routing(&self) -> VectorRouting { VectorRouting::Exact }

    async fn stage_progress(&self, key: &SectionKey) -> Result<crate::read::StageProgress> {
        let table = TableName::new(&key.table.schema, &key.table.table).ok_or_else(|| {
            Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "A staged section names an invalid typed table")
        })?;
        let table = self.state.tables.get(&table).ok_or_else(|| crate::read::unknown_table(&table))?;
        Ok(crate::read::StageProgress { coverage: table.coverage(&key.identity, self.cut.system_time.0), stall_code: None })
    }

    fn generation(&self, table: &TableRef) -> u64 {
        TableName::new(&table.schema, &table.table).and_then(|name| self.state.tables.get(&name)).map_or(0, |table| table.generation)
    }

    fn visibility_column(&self, table: &TableRef) -> Option<&str> {
        self.state.tables.get(&TableName::new(&table.schema, &table.table)?)?.visibility.as_ref().map(|label| label.column.as_str())
    }

    fn kept_erased_total(&self, key: &SectionKey, place: &[u8], valid_until: Timestamp) -> Result<rtdb_index::total::KeptTotal> {
        let start = (key.clone(), place.to_vec(), Timestamp::MIN);
        let end = (key.clone(), place.to_vec(), self.cut.system_time);
        rtdb_index::total::kept_total(self.state.kept_counts.range(start..=end).map(|((_, _, at), rows)| (*at, *rows)), valid_until)
    }

    fn kept_erased_places<'a>(&'a self, key: &'a SectionKey) -> impl Iterator<Item = &'a [u8]> {
        self.state.kept_counts.keys().filter_map(move |(section, place, _)| (section == key).then_some(place.as_slice()))
    }

    fn grouped_carries(
        &self, key: &SectionKey, prefix: &[u8], valid_until: Timestamp, width: usize,
    ) -> Result<(rtdb_index::section::WideSummary, Option<Timestamp>)> {
        self.state.grouped_carries_at(key, prefix, self.cut.system_time, valid_until, width)
    }

    async fn prepare_units(&mut self, _: &BTreeSet<TableRef>) -> Result<()> { Ok(()) }

    async fn keys(&self, index: KeyIndex, table: &TableName, ranges: Vec<KeyRange>, budget: &mut Budget) -> Result<Vec<Vec<u8>>> {
        let table = &self.state.tables[table];
        let mut keys = BTreeSet::new();
        for (key, history) in &table.rows {
            match index {
                KeyIndex::Places => {
                    // The places index covers every announced place in the table generation.
                    if let Some((place, _)) = rtdb_value::place::split_key(key) { keys.insert(places_key(place)); }
                }
                KeyIndex::Units => {
                    for (row, _) in table.visible(history, |event| self.mask.contains(&event.version)) {
                        keys.extend(row.units.iter().map(|unit| units_key(unit, key)));
                    }
                }
            }
        }
        let entries = keys.into_iter().filter(|key| ranges.iter().any(|range| inside(range, key))).collect::<Vec<_>>();
        for entry in &entries { budget.charge(entry.len() as u64)?; }
        Ok(entries)
    }

    async fn rows(&self, def: &Defined, ranges: Vec<KeyRange>, live_at: Option<Timestamp>, budget: &mut Budget) -> Result<Vec<Vec<(VersionId, AdapterRow)>>> {
        let table = &self.state.tables[&def.def.table];
        let visibility = table.visibility.as_ref();
        let access = self.scope.for_table(visibility.is_some());
        let mut entries = Vec::new();
        for range in ranges {
            let mut rows = Vec::new();
            for (_, history) in table.rows.range(range.0.clone()..).take_while(|(key, _)| inside(&range, key)) {
                for (row, event) in table.visible(history, |event| self.mask.contains(&event.version)) {
                    if row.live_at(live_at.unwrap_or(self.cut.system_time).0) && access.admits(visibility.and_then(|label| row.visibility_label(&label.column))) {
                        budget.charge(row.charged_bytes() as u64)?;
                        rows.push((event.version, (row, event.origin(self.database))));
                    }
                }
            }
            entries.push(rows);
        }
        Ok(entries)
    }

    async fn sections(&self, key: &SectionKey, range: &KeyRange, _: &[CommittedRouter], budget: &mut Budget) -> Result<HeldSections> {
        let sections: Vec<_> = self.state.sections.get(key).map(|section| section.within(range)).into_iter().collect();
        for section in &sections { budget.charge(section.read_bytes())?; }
        let mask = EraseMask::for_sections(&sections, |version| self.mask.contains(version));
        Ok(HeldSections { cut: self.cut.basis.position(), sections, mask })
    }

    async fn ranked_sections(
        &self, key: &SectionKey, range: &KeyRange, _: &BTreeSet<Vec<u8>>,
        routers: &[CommittedRouter], budget: &mut Budget,
    ) -> Result<Self::RankedSections> {
        self.sections(key, range, routers, budget).await.map(LocalRankedSections)
    }

    async fn routers(&self, _: &mut Budget) -> Result<Vec<CommittedRouter>> { Ok(Vec::new()) }
}
