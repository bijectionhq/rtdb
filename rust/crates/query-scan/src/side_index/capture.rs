//! The port through which a side-index plug-in reads one captured partition, and its implementation over the shared fold.

use std::sync::Arc;

use async_trait::async_trait;
use rtdb_budget::memory::MemoryBudget;
use rtdb_catalog::Admission;
use rtdb_fold_persisted::{
    index::{IndexSections, sql::{CapturedSections, captured_router_sections, captured_sections, captured_target}},
    read::Partition,
};
use rtdb_schema_vocab::index_declaration::IndexDeclaration;
use rtdb_index::{router::CommittedRouter, section::{IndexRead, SectionKey}};
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{coord::Version, error::Result, id::TableRef, index_key::KeyRange, timestamp::Timestamp};

/// The signed sections of one projection, held for as long as the plug-in reads them.
pub trait HeldSections: Send + Sync {
    /// The logical places that these sections serve.
    fn places(&self) -> &[Vec<u8>];

    fn read(&self) -> IndexRead<'_>;
}

/// One captured partition as a side-index plug-in reads it: the facts of its cut, and its signed sections at that cut.
#[async_trait]
pub trait SectionCapture: Send + Sync {
    /// The version at which the partition answers.
    fn version(&self) -> Version;

    /// The time of the data at the cut, if the partition recorded one.
    fn recorded_time(&self) -> Option<Timestamp>;

    /// Whether writes that no log holds yet lie over the cut.
    fn has_overlays(&self) -> bool;

    /// Whether `table` lies in its home place alone.
    fn is_home(&self, table: &TableRef) -> bool;

    /// The key of the projection that `declaration` maintains at `ordinal`. A declaration that the cut does not hold is refused.
    fn section_key(&self, declaration: &IndexDeclaration, ordinal: usize) -> Result<SectionKey>;

    /// Opens a projection with the writes of its transaction. `home_range` bounds the read of a table in its home place.
    async fn sections(&self, declaration: &IndexDeclaration, ordinal: usize, home_range: &KeyRange) -> Result<Box<dyn HeldSections>>;

    /// Opens the cells of one committed router, in the one place that it routes.
    async fn router_sections(&self, declaration: &IndexDeclaration, router: &CommittedRouter) -> Result<Box<dyn HeldSections>>;

    /// The routers that `records` finds committed at the cut, charged to `charge`.
    async fn routers(&self, records: &dyn RouterRecords, charge: &mut ReadCharge) -> Result<Vec<CommittedRouter>>;
}

/// Loads the committed vector routers of a partition. The write path keeps their records, so the assembly supplies it.
#[async_trait]
pub trait RouterRecords: Send + Sync {
    async fn committed(&self, capture: &PartitionCapture<'_>, admission: &mut Admission) -> Result<Vec<CommittedRouter>>;
}

/// The memory that one side-index read holds for its candidates.
#[derive(Debug)]
pub struct ReadCharge(Admission);

impl ReadCharge {
    pub fn new(memory: &Arc<MemoryBudget>) -> Result<Self> { Admission::read(memory).map(Self) }

    /// Charges `bytes`, or refuses with nothing charged.
    pub fn charge(&mut self, bytes: u64) -> Result<()> { self.0.charge(bytes) }

    pub fn release(&mut self, bytes: u64) { self.0.release(bytes); }

    pub fn budget(&self) -> &Arc<MemoryBudget> { self.0.reservation().budget() }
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
        Ok(Box::new(held))
    }

    async fn router_sections(&self, declaration: &IndexDeclaration, router: &CommittedRouter) -> Result<Box<dyn HeldSections>> {
        let sections = captured_router_sections(self.partition, self.storage, self.memory, declaration, router).await?;
        Ok(Box::new(RouterSections { sections, place: [router.generation.id().scope.place.clone()] }))
    }

    async fn routers(&self, records: &dyn RouterRecords, charge: &mut ReadCharge) -> Result<Vec<CommittedRouter>> {
        records.committed(self, &mut charge.0).await
    }
}

impl HeldSections for CapturedSections {
    fn places(&self) -> &[Vec<u8>] { self.places() }

    fn read(&self) -> IndexRead<'_> { self.read() }
}

struct RouterSections {
    sections: IndexSections,
    place: [Vec<u8>; 1],
}

impl HeldSections for RouterSections {
    fn places(&self) -> &[Vec<u8>] { &self.place }

    fn read(&self) -> IndexRead<'_> { self.sections.read() }
}
