//! Captured side-index reads over the shared fold.

use std::sync::Arc;

use async_trait::async_trait;
use rtdb_budget::memory::MemoryBudget;
use rtdb_catalog::Admission;
use rtdb_plan::index_read::{HeldSections, ReadCharge, SectionCapture};
use rtdb_fold_persisted::{
    index::{IndexSections, sql::{CapturedSections, captured_router_sections, captured_sections, captured_target}},
    read::Partition,
};
use rtdb_schema_vocab::index_declaration::IndexDeclaration;
use rtdb_index::{router::CommittedRouter, section::{IndexRead, SectionKey}};
use rtdb_unit_store::cache::BufferPool;
use rtdb_storage_encoding::{coord::Version, index_key::KeyRange};
use {rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_storage_encoding::id::TableRef};

struct ScanCharge(Admission);

pub fn read_charge(memory: &Arc<MemoryBudget>) -> Result<Box<dyn ReadCharge>> {
    Ok(Box::new(ScanCharge(Admission::read(memory)?)))
}

impl ReadCharge for ScanCharge {
    fn charge(&mut self, bytes: u64) -> Result<()> { self.0.charge(bytes) }

    fn release(&mut self, bytes: u64) { self.0.release(bytes); }

    fn budget(&self) -> &Arc<MemoryBudget> { self.0.reservation().budget() }
}

/// The captured sections of a partition, read through its residency buffer pool.
pub struct PartitionCapture<'a> {
    pub partition: &'a Partition,
    pub storage: &'a Arc<BufferPool>,
    pub memory: &'a Arc<MemoryBudget>,
}

#[async_trait]
impl SectionCapture for PartitionCapture<'_> {
    fn version(&self) -> Version { self.partition.cut().basis.version() }

    fn recorded_time(&self) -> Option<Timestamp> { self.partition.cut().recorded_time }

    fn has_overlays(&self) -> bool { self.partition.snapshot().has_overlays() }

    fn is_home(&self, table: &TableRef) -> bool { self.partition.snapshot().placement(table).is_home() }

    fn section_key(&self, declaration: &IndexDeclaration, ordinal: usize) -> Result<SectionKey> {
        captured_target(self.partition, declaration, ordinal).map(|target| target.key)
    }

    async fn sections(&self, declaration: &IndexDeclaration, ordinal: usize, home_range: &KeyRange) -> Result<Box<dyn HeldSections>> {
        let held = captured_sections(self.partition, self.storage, self.memory, declaration, ordinal, home_range).await?;
        Ok(Box::new(ProjectionSections(held)))
    }

    async fn router_sections(&self, declaration: &IndexDeclaration, router: &CommittedRouter) -> Result<Box<dyn HeldSections>> {
        let sections = captured_router_sections(self.partition, self.storage, self.memory, declaration, router).await?;
        Ok(Box::new(RouterSections { sections, place: [router.generation.id().scope.place.clone()] }))
    }

    fn admission(&self) -> Result<Box<dyn ReadCharge>> { read_charge(self.memory) }

    async fn routers(&self) -> Result<(Vec<CommittedRouter>, Box<dyn ReadCharge>)> {
        let mut admission = Admission::read(self.memory)?;
        let read = self.partition.read();
        let routers = match self.partition.cut().timed() {
            None => Vec::new(),
            Some(cut) => {
                let cut = rtdb_storage_encoding::coord::TimedCut { basis: read.cut().basis, ..cut };
                rtdb_fold_persisted::router_rows::committed_vector_routers(read.head(), self.storage, cut, &mut admission).await?
            }
        };
        Ok((routers, Box::new(ScanCharge(admission))))
    }
}

struct ProjectionSections(CapturedSections);

impl HeldSections for ProjectionSections {
    fn places(&self) -> &[Vec<u8>] { self.0.places() }

    fn read(&self) -> IndexRead<'_> { self.0.read() }
}

struct RouterSections {
    sections: IndexSections,
    place: [Vec<u8>; 1],
}

impl HeldSections for RouterSections {
    fn places(&self) -> &[Vec<u8>] { &self.place }

    fn read(&self) -> IndexRead<'_> { self.sections.read() }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn captured_charge_holds_its_peak_until_the_reader_drops_it() {
        let memory = MemoryBudget::new(1024);
        let mut charge = read_charge(&memory).unwrap();
        charge.charge(768).unwrap();
        charge.release(256);
        assert!(charge.charge(513).is_err());
        assert_eq!(memory.used_bytes(), 768);
        charge.charge(512).unwrap();
        assert_eq!(memory.used_bytes(), 1024);
        drop(charge);
        assert_eq!(memory.used_bytes(), 0);
    }
}
