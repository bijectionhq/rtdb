//! Staged read-capture values (Pass J §3.1): `AdmittedCut`, `Partition`, and `DatabaseCapture`.
//!
//! Capture is staged in two values:
//! 1. The cell resolves a session's `ReadSelector` to an [`AdmittedCut`], pairing the admitted head
//!    and log cut with fold-core [`TemporalBasis`]; no partition exists before binding.
//! 2. After binding and `ScanKeys`, the cell's `open` produces a principal-free [`DatabaseCapture`] holding
//!    the filtered Home read. Query assigns scan shares.

use rtdb_unit_store::unit_store::UnitStore;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use rtdb_fold_core::temporal::basis::Basis as TemporalBasis;
use rtdb_unit_store::cache::BufferPool;
use {
    rtdb_storage_encoding::{coord::TimedCut as Cut, id::StatsSeed, position::TransactionKey},
    rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp},
    rtdb_storage_encoding::id::TableRef,
    rtdb_domain::cut_selection::FloorHeld,
};

use super::partition_share::PartitionShare;
use super::{Read, ReadCut, check_erasure_pending, check_read_floor, read_prefix, session_floor};
use crate::HeadState;
use crate::history::DbHead;
use crate::index::CapturedOwner;
use crate::snapshot::Snapshot;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod capture_step;

use capture_step::{Times, Window};

/// One partition's admitted [`Read`] paired with the [`PartitionShare`] of rows it serves.
#[derive(Clone, Debug)]
pub struct Partition {
    pub read: Read,
    pub share: PartitionShare,
    /// A reported lease cannot widen the authority of the filtered read.
    pub pin: PartitionPin,
}

impl Partition {
    pub fn new(read: Read, share: PartitionShare) -> Self {
        Self { read, share, pin: PartitionPin::Whole }
    }

    pub fn whole(read: Read) -> Self {
        Self { read, share: PartitionShare::Whole, pin: PartitionPin::Whole }
    }

    /// A lease observation cannot retarget the filtered read or its scope labels.
    pub fn pinned(mut self, pin: PartitionPin) -> Self {
        self.pin = pin;
        self
    }

    /// An owner lease can expire, but even a live lease cannot establish which
    /// cells the owner held at the selected predecessor. Only Home serves the whole log.
    pub fn require_pinned(&self, table: &TableRef) -> Result<()> {
        match (&self.share, &self.pin) {
            (PartitionShare::Whole, PartitionPin::Whole) => return Ok(()),
            (_, PartitionPin::Owner(owner)) => owner.held.require_held()?,
            (_, PartitionPin::Missing(_)) | (PartitionShare::Shard { .. }, PartitionPin::Whole) => {}
        }
        Err(Anomaly::from_code(crate::errors::PIN_MISSING,
            format!("No historical ownership evidence for a partial read of {table}")))
    }

    pub fn read(&self) -> &Read {
        &self.read
    }

    pub fn snapshot(&self) -> &Snapshot {
        self.read.snapshot()
    }

    pub fn into_snapshot(self) -> Snapshot {
        self.read.into_snapshot()
    }

    pub fn share(&self) -> &PartitionShare {
        &self.share
    }

    pub fn with_system_time_cap(self, cap: Option<Timestamp>) -> Result<Self> {
        Ok(Self {
            read: self.read.with_system_time_cap(cap)?,
            share: self.share,
            pin: self.pin,
        })
    }
}

impl Partition {
    /// Only the read selected by the basis opener supplies the predecessor.
    pub fn cut(&self) -> ReadCut { self.read.cut() }

    pub fn definition(&self, table: &TableRef) -> Option<&crate::meta::BranchTable> {
        self.read.definition(table)
    }

    /// The shard this partition's pin names, `None` for a read of one shard.
    pub fn owner(&self) -> Option<u32> {
        match &self.pin {
            PartitionPin::Owner(owner) => Some(owner.shard),
            PartitionPin::Missing(shard) => Some(*shard),
            PartitionPin::Whole => None,
        }
    }

    /// The SQL declarations in force at the filtered read's cut.
    pub fn declarations(&self, table: &TableRef) -> Vec<rtdb_schema_vocab::index_declaration::IndexDeclaration> {
        self.definition(table).map(|definition| definition.side_indexes.values().cloned().collect()).unwrap_or_default()
    }

    /// Ordered and active side-index declarations in this partition's catalog at its cut.
    pub fn index_declarations(&self) -> Vec<rtdb_schema_vocab::index_declaration::IndexDeclaration> {
        self.read.meta().definitions().index_declarations(self.index_basis())
    }

    /// Ordered and active side indexes of one scanned table at the admitted cut.
    pub fn table_index_declarations<'a>(
        &'a self, table: &'a TableRef,
    ) -> impl Iterator<Item = rtdb_schema_vocab::index_declaration::IndexDeclaration> + 'a {
        self.read.meta().definitions().table_index_declarations(table, self.index_basis())
    }

    /// The ordered or active side-index declaration in force at the admitted cut.
    pub fn declaration(&self, table: &TableRef, name: &str) -> Option<rtdb_schema_vocab::index_declaration::IndexDeclaration> {
        self.read.meta().definitions().index_declaration(table, name, self.index_basis())
    }

    fn index_basis(&self) -> rtdb_storage_encoding::coord::Cut {
        self.read.meta().lookup_basis(self.read.cut().basis)
    }
}

impl CapturedOwner for Partition {
    fn require_pinned(&self, table: &TableRef) -> Result<()> { Partition::require_pinned(self, table) }
    fn head(&self) -> &HeadState { self.read.head() }
    fn basis(&self) -> rtdb_storage_encoding::coord::Cut { self.read.cut().basis }
    fn snapshot(&self) -> &Snapshot { Partition::snapshot(self) }
    fn definition(&self, table: &TableRef) -> Option<&crate::meta::BranchTable> { Partition::definition(self, table) }
    fn declaration(&self, table: &TableRef, name: &str) -> Option<rtdb_schema_vocab::index_declaration::IndexDeclaration> {
        Partition::declaration(self, table, name)
    }
}

/// What shows that one owner still holds the history of the cut a pinned read reads (SHARD-v2 ix-cut): the writer crate's
/// writer's lease check (`PinnedShard::require_held`), as this crate sees it. It refuses once the lease lapsed.
pub trait HeldOwner: Send + Sync + std::fmt::Debug {
    fn require_held(&self) -> Result<()>;
}

/// One owner's pin of a pinned read: the shard, the global cut it was pinned at, and the proof it is still held.
#[derive(Clone, Debug)]
pub struct OwnerPin {
    pub shard: u32,
    pub cut: Cut,
    pub held: Arc<dyn HeldOwner>,
}

/// How a partition's owner is pinned.
#[derive(Clone, Debug)]
pub enum PartitionPin {
    /// A read of one shard: nothing to hold beyond the read itself.
    Whole,
    /// The owner is pinned at the read's one global cut.
    Owner(OwnerPin),
    /// A read across shards that holds no pin of this owner: a follower's, or one admitted unpinned.
    Missing(u32),
}

/// The owner pins of a read across shards, at the one global cut (version and time) it was admitted at.
#[derive(Clone, Debug)]
pub struct CapturePins {
    cut: Cut,
    owners: BTreeMap<u32, Arc<dyn HeldOwner>>,
}

impl CapturePins {
    pub fn new(cut: Cut, owners: BTreeMap<u32, Arc<dyn HeldOwner>>) -> Self { Self { cut, owners } }

    /// The global cut every owner is pinned at.
    pub fn cut(&self) -> Cut { self.cut }

    /// The pin of `shard`'s partition: its evidence, or [`PartitionPin::Missing`] where the read holds none.
    pub fn of(&self, shard: u32) -> PartitionPin {
        self.owners.get(&shard)
            .map_or(PartitionPin::Missing(shard), |held| PartitionPin::Owner(OwnerPin { shard, cut: self.cut, held: Arc::clone(held) }))
    }
}

/// Computes the fold-core temporal [`TemporalBasis`] from the selected and observed data times.
fn temporal_basis_for(cut: Option<Timestamp>, seen: Option<Timestamp>) -> Result<TemporalBasis> {
    match cut {
        None => TemporalBasis::at_genesis(seen),
        Some(cut) => {
            let seen = capture_step::latest_seen(cut.0, seen.map(|seen| seen.0));
            TemporalBasis::new(cut, Timestamp(seen), cut.next()?)
        }
    }
}

/// Derives the fold-core temporal [`TemporalBasis`] of an admitted [`Read`].
///
/// A read with its own writes sees their temporal position over the admitted durable cut.
/// A committed read uses the head and cut directly; a bare-snapshot fixture instead takes its times from
/// the snapshot's transaction basis and cap.
pub fn temporal_basis_for_read(read: &Read) -> Result<TemporalBasis> {
    let cut = read.cut();
    let seen = ReadCut::row_fold(read.head(), read.head().cut());
    let last = read.snapshot().tx_basis().map(|last| last.system_time.0);
    let own = read.snapshot().has_overlays();
    match capture_step::times_from(own, last, cut.basis.position(), seen.basis.position()) {
        Times::Own(time) => temporal_basis_for(Some(Timestamp(time)), seen.recorded_time),
        Times::Recorded => temporal_basis_for(cut.recorded_time, seen.recorded_time),
        Times::Snapshot(seen) => {
            let cap = read.snapshot().system_time_cap().map(|cap| cap.0);
            let cut = Timestamp(capture_step::capped_cut(cap, seen));
            TemporalBasis::new(cut, Timestamp(seen), cut.next()?)
        }
        Times::Genesis => TemporalBasis::at_genesis(None),
    }
}

/// The admitted head and log cut paired with fold-core [`TemporalBasis`]; carries no erasure list and no history
/// authority.
#[derive(Clone, Debug)]
pub struct AdmittedCut {
    head: HeadState,
    selected: rtdb_storage_encoding::coord::Cut,
    basis: TemporalBasis,
    cap: Option<Timestamp>,
}

impl AdmittedCut {
    pub fn from_basis(
        opened: rtdb_history::basis::OpenedBasis<&HeadState>, cap: Option<Timestamp>,
    ) -> Result<Self> {
        let (basis, recorded_time) = (opened.cut(), opened.recorded_time());
        let head = opened.into_coverage().clone();
        let cut = ReadCut::answered_by(&head, basis, recorded_time);
        Self::new(head, cut, cap)
    }

    /// Admits a selected cut against `head`, enforcing floor and restore checks before consumption.
    pub fn from_head(head: HeadState, cut: ReadCut, cap: Option<Timestamp>) -> Result<Self> {
        check_read_floor(&head, cut)?;
        if cut.basis != head.cut().basis {
            head.meta.check_not_undone(cut.basis.position())?;
        }
        Self::new(head, cut, cap)
    }

    fn new(head: HeadState, cut: ReadCut, cap: Option<Timestamp>) -> Result<Self> {
        let basis = temporal_basis_for(cut.recorded_time, ReadCut::row_fold(&head, head.cut()).recorded_time)?;
        Ok(Self { head, selected: cut.basis, basis, cap })
    }

    pub fn head(&self) -> &HeadState {
        &self.head
    }

    pub fn cut(&self) -> ReadCut {
        ReadCut::answered_by(&self.head, self.selected, self.basis.cut())
    }

    pub fn floor_held(&self, floor: rtdb_storage_encoding::coord::Cut) -> FloorHeld<Anomaly> { session_floor(&self.head, self.cut(), floor) }

    pub fn basis(&self) -> TemporalBasis {
        self.basis
    }

    pub fn cap(&self) -> Option<Timestamp> {
        self.cap
    }

    pub fn tables(&self) -> BTreeSet<TableRef> {
        self.head.snapshot().tables()
    }

    pub fn contains_table(&self, table: &TableRef) -> bool {
        self.head.snapshot().contains_table(table)
    }

    pub fn row_iids(&self, table: &TableRef) -> rtdb_storage_encoding::id::RowIids {
        self.head.snapshot().row_iids(table).unwrap_or_else(|_| {
            rtdb_storage_encoding::id::RowIids::new(
                self.head.snapshot().iids(table),
                rtdb_storage_encoding::id::PlacementClass::Home,
            )
        })
    }

    /// The effective system-time upper bound for scans under this cut, combining the cut time and any explicit cap.
    pub fn system_limit(&self, extra_cap: Option<Timestamp>) -> Option<Timestamp> {
        self.basis.system_limit(rtdb_storage_encoding::tighter_limit::tighter_limit(self.cap, extra_cap))
    }

    /// Fold-core temporal basis narrowed to `exclusive_cap` for one scan window.
    pub fn for_window(&self, exclusive_cap: Timestamp) -> Result<TemporalBasis> {
        basis_for_window(self.basis, exclusive_cap)
    }

    /// The catalog a statement binds against, with no table made resident.
    pub fn unloaded(&self, storage: Arc<BufferPool>) -> Result<DatabaseCapture> {
        let read = statement_cap(read_prefix(self.head(), None, self.cut())?, self)?;
        Ok(self.capture(read, storage))
    }

    fn capture(&self, read: Read, storage: Arc<BufferPool>) -> DatabaseCapture {
        DatabaseCapture {
            basis: self.basis,
            cap: self.cap,
            read,
            storage,
        }
    }

    /// Opens exactly the stored tables the bound statement scans.
    pub async fn open(&self, tables: &[TableRef], storage: Arc<BufferPool>) -> Result<DatabaseCapture> {
        let read = self.open_read(tables).await?;
        Ok(self.capture(read, storage))
    }

    /// Opens the selected tables against the admitted fold. Residency replaces only the snapshot.
    pub async fn open_read(&self, tables: &[TableRef]) -> Result<Read> {
        check_erasure_pending(self.head(), self.cut().basis, tables).await?;
        let head = self.head().make_resident(tables).await?;
        statement_cap(read_prefix(&head, None, self.cut())?, self)
    }
}

impl rtdb_fold_core::erasure::EraseBasis for AdmittedCut {
    fn erase_head(&self) -> (rtdb_storage_encoding::coord::Cut, Option<rtdb_storage_encoding::coord::Version>) {
        rtdb_fold_core::erasure::EraseBasis::erase_head(self.head())
    }

    fn erase_masks(&self) -> Arc<rtdb_fold_core::erasure::LineageErasures> {
        rtdb_fold_core::erasure::EraseBasis::erase_masks(self.head())
    }
}

/// A selector's explicit cap may lower the recorded data time of the selected prefix.
fn statement_cap(read: Read, admitted: &AdmittedCut) -> Result<Read> {
    let cap = admitted.cap().map(|limit| limit.0);
    let recorded = admitted.cut().recorded_time.map(|time| time.0);
    match capture_step::tighter_cap(cap, recorded) {
        Some(limit) => read.with_system_time_cap(Some(Timestamp(limit))),
        None => Ok(read),
    }
}

/// A filtered Home read and its buffer pool. Its durable cut can precede its private writes.
#[derive(Clone)]
pub struct DatabaseCapture {
    basis: TemporalBasis,
    cap: Option<Timestamp>,
    read: Read,
    storage: Arc<BufferPool>,
}

impl DatabaseCapture {
    /// Single-partition capture serving every row (`PartitionShare::Whole`).
    pub fn from_read(read: Read, storage: Arc<BufferPool>) -> Result<Self> {
        let basis = temporal_basis_for_read(&read)?;
        let cap = read.snapshot().system_time_cap();
        Ok(Self { basis, cap, read, storage })
    }

    pub fn cut(&self) -> ReadCut {
        self.read.cut()
    }

    pub fn basis(&self) -> TemporalBasis {
        self.basis
    }

    pub fn cap(&self) -> Option<Timestamp> {
        self.cap
    }

    pub fn read(&self) -> &Read {
        &self.read
    }

    pub fn into_read(self) -> Read {
        self.read
    }

    pub fn storage(&self) -> &Arc<BufferPool> {
        &self.storage
    }

    pub fn system_limit(&self, extra_cap: Option<Timestamp>) -> Option<Timestamp> {
        self.basis.system_limit(rtdb_storage_encoding::tighter_limit::tighter_limit(self.cap, extra_cap))
    }

    pub fn for_window(&self, exclusive_cap: Timestamp) -> Result<TemporalBasis> {
        basis_for_window(self.basis, exclusive_cap)
    }

    /// Lowers the system-time cap on the captured read; refuses below the history floor.
    pub fn with_system_time_cap(self, cap: Option<Timestamp>) -> Result<Self> {
        let effective = rtdb_storage_encoding::tighter_limit::tighter_limit(self.cap, cap);
        Ok(Self { read: self.read.with_system_time_cap(effective)?, cap: effective, ..self })
    }

    pub fn iids(&self, table: &TableRef) -> Result<rtdb_storage_encoding::id::TableIids> {
        self.read.snapshot().id_iids(table)
    }

    pub fn row_iids(&self, table: &TableRef) -> Result<rtdb_storage_encoding::id::RowIids> {
        self.read.snapshot().row_iids(table)
    }

    pub fn stats_seed(&self) -> StatsSeed {
        self.read.snapshot().stats_seed()
    }

    /// Whether `basis` names an applied transaction recorded in this capture's fold.
    pub async fn records_transaction(
        &self,
        memory: &Arc<rtdb_budget::memory::MemoryBudget>,
        cancellation: &tokio_util::sync::CancellationToken,
        basis: TransactionKey,
    ) -> Result<bool> {
        self.read.snapshot().records_transaction(&self.storage, memory, cancellation, basis).await
    }
}

pub fn basis_for_window(basis: TemporalBasis, exclusive_cap: Timestamp) -> Result<TemporalBasis> {
    let (cut, seen) = (basis.cut().map(|cut| cut.0), basis.seen().map(|seen| seen.0));
    match capture_step::window_times(cut, seen, exclusive_cap.0) {
        Window::Applied { cut, seen } => TemporalBasis::new(Timestamp(cut), Timestamp(seen), exclusive_cap),
        Window::Genesis => Ok(basis),
        Window::Refused => Err(Anomaly::from_code(
            crate::errors::BASIS_WINDOW,
            "The read window must start from its captured prefix",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::history::DbHead;
    use crate::catalog::PageCache;
    use rtdb_storage_encoding::{coord::{SpaceId, Version}, position::TxId};
    use crate::{live::TransactionBuffer, persisted::{BasisRequest, open_basis}};

    fn empty_head() -> (HeadState, Arc<BufferPool>) {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let storage = Arc::new(BufferPool::new(Arc::clone(&store), 1 << 20, rtdb_effects::system::monotonic()));
        let head = HeadState::empty(
            SpaceId([7; 32]),
            DbHead::genesis([7; 16]),
            &store,
            PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)),
            Default::default(),
            rtdb_keys::memory::lineage_keys(),
        );
        (head, storage)
    }

    #[derive(Debug)]
    struct Lease(std::sync::atomic::AtomicBool);

    impl HeldOwner for Lease {
        fn require_held(&self) -> Result<()> {
            if self.0.load(std::sync::atomic::Ordering::Acquire) { return Ok(()); }
            Err(Anomaly::from_code(rtdb_fold_contract::errors::CUT_RETIRED, "lapsed"))
        }
    }

    fn placed_head() -> (HeadState, Arc<BufferPool>, TableRef) {
        let (head, storage) = empty_head();
        let table = TableRef::new("public", "orders");
        let placed = std::collections::BTreeMap::from([(table.clone(), rtdb_storage_encoding::id::PlacementClass::PartitionBy { column: "region".into() })]);
        (head.with_declared_placements(&placed).unwrap(), storage, table)
    }

    fn partition_of(head: &HeadState, pin: PartitionPin) -> Partition {
        Partition::whole(crate::read::read(head, None, head.cut()).unwrap()).pinned(pin)
    }

    #[test]
    fn only_a_whole_single_log_read_supplies_the_partition() {
        let (head, _storage, table) = placed_head();
        let whole = partition_of(&head, PartitionPin::Whole);
        whole.require_pinned(&table).unwrap();
        let shard = Partition::new(whole.read.clone(), PartitionShare::Shard { placed: None, home: true });
        let missing = partition_of(&head, PartitionPin::Missing(1));
        for part in [shard, missing] {
            for name in [&table, &TableRef::new("public", "plain")] {
                assert_eq!(part.require_pinned(name).unwrap_err().code, crate::errors::PIN_MISSING);
            }
        }
    }

    #[test]
    fn neither_a_live_nor_a_lapsed_pin_can_move_the_predecessor() {
        let (head, _storage, table) = placed_head();
        let lease = Arc::new(Lease(std::sync::atomic::AtomicBool::new(true)));
        let whole = partition_of(&head, PartitionPin::Whole);
        let later = Cut { basis: head.cut().basis, system_time: Timestamp(7) };
        let pins = CapturePins::new(later, BTreeMap::from([(1, Arc::clone(&lease) as Arc<dyn HeldOwner>)]));
        let part = whole.clone().pinned(pins.of(1)).with_system_time_cap(None).unwrap();
        assert_eq!(part.cut(), whole.cut());
        assert_eq!(part.declarations(&table), whole.declarations(&table));
        assert_eq!(part.require_pinned(&table).unwrap_err().code, crate::errors::PIN_MISSING);
        lease.0.store(false, std::sync::atomic::Ordering::Release);
        assert_eq!(part.require_pinned(&table).unwrap_err().code, rtdb_fold_contract::errors::CUT_RETIRED);
    }

    #[test]
    fn a_retired_admission_in_either_fold_refuses_before_reading() {
        let (head, _storage) = empty_head();
        let retired = Arc::new(crate::test_admission::admit_retired_family(&head.meta).unwrap());
        let suffix = crate::read::Suffix { writes: &[], meta: &retired };
        let read = crate::read::read;
        assert_eq!(read(&head, Some(suffix), head.cut()).unwrap_err().code, crate::errors::CROSS_SHARD);
        let moved = head.clone().with_meta(retired);
        assert_eq!(read(&moved, None, moved.cut()).unwrap_err().code, crate::errors::CROSS_SHARD);
        let suffix = crate::read::Suffix { writes: &[], meta: &head.meta };
        assert_eq!(read(&moved, Some(suffix), moved.cut()).unwrap_err().code, crate::errors::CROSS_SHARD);
    }

    #[tokio::test]
    async fn a_read_over_a_suffix_takes_the_definitions_that_no_root_holds_yet() -> Result<()> {
        use crate::{meta::BranchTable, typed_definition::{DEFINITION_CELL, definition_id, definitions, encode_definition}};
        use rtdb_schema::model::{ColumnDef, ColumnType, Defined, TableDef, TableName, Value as Typed};
        use rtdb_storage_encoding::{ordered::StructFields, value::Value};

        let (head, storage) = empty_head();
        let at = |version: u64| Cut { basis: rtdb_storage_encoding::coord::Cut::new([7; 16], version), system_time: Timestamp(version as i64 * 10) };
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 24);
        let name = TableName::new("app", "t").unwrap();
        let table = name.table_ref();
        let column = |name: &str, backfill| ColumnDef { name: name.into(), ty: ColumnType::Int64, nullable: false, backfill };
        let stage = |snapshot: Snapshot, version: u64, late: Option<Typed>| -> Result<_> {
            let mut columns = vec![column("n", None)];
            columns.extend(late.map(|late| column("late", Some(late))));
            let mut defined = Defined::fresh(TableDef {
                table: name.clone(), columns, indexes: Vec::new(), valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
            });
            defined.added = [("late".to_owned(), version)].into();
            let key = TransactionKey { tx_id: TxId(version as i64), system_time: at(version).system_time };
            let mut tx = TransactionBuffer::new(snapshot, key, Arc::clone(&memory))?;
            tx.put_byte_key(definitions(), StructFields::from([
                ("_id".into(), Value::Binary(definition_id(&name))),
                (DEFINITION_CELL.into(), encode_definition(&defined)?),
                (rtdb_schema_vocab::SystemColumn::WrittenBasis.name().into(), Value::Binary(at(version).basis.to_bytes().to_vec())),
            ]), rtdb_value::time::Interval::ALL)?;
            tx.stage()
        };
        let first = stage(head.snapshot().clone(), 3, None)?;
        let snapshot = head.snapshot().with_applied(&first)?;
        let meta = DbHead::genesis([7; 16]).advance(at(3))?.define(table.clone(), BranchTable::default(), Timestamp::MIN)?;
        let root = head.with_snapshot(snapshot).with_meta(Arc::new(meta));
        let write = Arc::new(stage(root.snapshot().clone(), 9, Some(Typed::Int64(7)))?);
        let meta = Arc::new(root.meta.advance(at(9))?.define(table.clone(), BranchTable::default(), Timestamp::MIN)?);

        let own = crate::read::read(&root, None, root.cut())?.typed_definitions(&storage).await?.of(&table, None)?;
        assert!(own.types.contains_key("n") && own.backfills.is_empty(), "the root ends before the second definition");
        let suffix = crate::read::Suffix { writes: std::slice::from_ref(&write), meta: &meta };
        let over = crate::read::read(&root, Some(suffix), root.cut())?.typed_definitions(&storage).await?.of(&table, None)?;
        assert_eq!((&over.backfills["late"].value, over.backfills["late"].added), (&Value::I64(7), 9));
        let own = crate::read::read(&root, None, root.cut())?.typed_definitions(&storage).await?.of(&table, None)?;
        assert!(own.backfills.is_empty(), "the root does not keep what the suffix read");
        Ok(())
    }

    #[test]
    fn a_staged_extension_needs_one_database_and_restore_line() -> Result<()> {
        let (head, storage) = empty_head();
        let at = |version| Cut { basis: rtdb_storage_encoding::coord::Cut::new([7; 16], version), system_time: Timestamp(100) };
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 24);
        let table = TableRef::new("public", "orders");
        let stage = |snapshot: Snapshot, id| -> Result<_> {
            let key = TransactionKey { tx_id: TxId(id), system_time: Timestamp(100) };
            let mut tx = TransactionBuffer::new(snapshot, key, Arc::clone(&memory))?;
            tx.put(table.clone(), rtdb_storage_encoding::ordered::StructFields::from([
                ("_id".into(), rtdb_storage_encoding::value::Value::I64(id)),
            ]), rtdb_value::time::Interval::ALL)?;
            tx.stage()
        };
        let first = stage(head.snapshot().clone(), 3)?;
        let snapshot = head.snapshot().with_applied(&first)?;
        let root = head.with_snapshot(snapshot).with_meta(Arc::new(DbHead::genesis([7; 16]).advance(at(3))?));
        let advanced = root.meta.advance(at(9))?;
        let restored = advanced.restored(crate::history::restore::Restore {
            position: 3, cap: Timestamp(100), marker_commit: Some(Timestamp(1100)), at: 10, through: 9,
            root: [9; 32], scope_change: None, previous_marker: None,
        })?;
        let write = Arc::new(stage(root.snapshot().clone(), 9)?);
        let repeated = [Arc::clone(&write), Arc::clone(&write)];
        let tip = Arc::new(advanced.clone());
        let duplicate = crate::read::Suffix { writes: &repeated, meta: &tip };
        assert_eq!(crate::read::read(&root, Some(duplicate), root.cut()).unwrap_err().code, crate::errors::OVERLAY_ORDER);
        let omitted = crate::read::Suffix { writes: &[], meta: &tip };
        assert_eq!(crate::read::read(&root, Some(omitted), root.cut()).unwrap_err().code, crate::errors::SUFFIX_CUT);
        let extend = |meta: DbHead| {
            let meta = Arc::new(meta);
            crate::read::read(&root, Some(crate::read::Suffix { writes: std::slice::from_ref(&write), meta: &meta }), root.cut())
        };
        assert_eq!(extend(advanced.advance(at(11))?).unwrap_err().code, crate::errors::SUFFIX_CUT);
        let held = Partition::whole(extend(advanced)?);
        assert_eq!(held.cut().basis, at(3).basis);
        let capture = DatabaseCapture::from_read(held.read.clone(), storage)?;
        assert_eq!(capture.cut().basis, at(3).basis);
        assert_eq!(capture.system_limit(Some(Timestamp(90))), Some(Timestamp(90)));
        assert_eq!(capture.system_limit(Some(Timestamp(110))), Some(Timestamp(100)));
        assert_eq!(extend(DbHead::genesis([8; 16])).unwrap_err().code, crate::errors::FOREIGN_BASIS);
        assert_eq!(extend(DbHead::genesis([7; 16])).unwrap_err().code, crate::errors::UNKNOWN_BASIS);
        assert_eq!(extend(restored).unwrap_err().code, crate::errors::SUFFIX_CUT);
        held.require_pinned(&table)
    }

    #[test]
    fn admitted_cut_and_database_capture_construct_at_genesis() {
        let (head, storage) = empty_head();
        let cut = ReadCut::row_fold(&head, head.cut());
        let admitted = AdmittedCut::from_head(head.clone(), cut, None).unwrap();
        assert_eq!(admitted.cut(), cut);
        assert_eq!(admitted.basis().cut(), None);
        assert_eq!(admitted.system_limit(None), None);
        let read = crate::read::read(&head, None, head.cut()).unwrap();
        let capture = DatabaseCapture::from_read(read, storage).unwrap();
        assert_eq!(capture.cut(), cut);
        assert_eq!(capture.basis(), admitted.basis());
    }

    #[tokio::test]
    async fn empty_applied_head_and_exact_read_the_whole_row_fold() -> Result<()> {
        let (head, storage) = empty_head();
        let head = head.with_applied_version(Version(2));
        assert_eq!(head.cut().basis.version(), Version(0));
        for request in [BasisRequest::Head, BasisRequest::Exact(Version(2))] {
            let opened = open_basis(
                &head, &storage, head.basis_head(), request, Version(0), head.catalog().fold().read_floor(), None, &head,
            ).await?;
            let admitted = AdmittedCut::from_basis(opened, None)?;
            let unloaded = admitted.unloaded(Arc::clone(&storage))?;
            let opened = admitted.open(&[], Arc::clone(&storage)).await?;
            for capture in [unloaded, opened] {
                assert_eq!(capture.cut().basis.version(), Version(2));
                assert_eq!(capture.cut().recorded_time, None);
                assert_eq!(capture.cut().order_time(), None);
                assert_eq!(capture.basis().cut(), None);
                let snapshot = capture.read().snapshot();
                assert_eq!(snapshot.tx_basis(), None);
                assert_eq!(snapshot.system_time_cap(), None);
                assert!(snapshot.admits_index_version(3, Timestamp(300)));
            }
        }
        let snapshot = head.snapshot().clone();
        assert_eq!(
            snapshot.with_system_time_cap(Some(Timestamp(100))).unwrap_err().code,
            crate::errors::FUTURE_READ_BASIS,
        );
        Ok(())
    }

    /// Negative control: the recorded time at the restore marker is 10, below the batch at 20 that a client may have seen.
    #[tokio::test]
    async fn a_restore_lowers_the_recorded_time_and_not_the_order_time() -> Result<()> {
        use rtdb_storage_encoding::order_time::OrderTime;

        let (head, storage) = empty_head();
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let state = crate::PartitionState::empty(Default::default(), head.snapshot().lineage_keys().clone())?;
        let mut meta = head.meta.as_ref().clone();
        for (version, time) in [(2, Timestamp(10)), (3, Timestamp(20))] {
            let tx = TransactionKey { tx_id: TxId(version as i64), system_time: time };
            let buffer = TransactionBuffer::new(state.snapshot(), tx, Arc::clone(&memory))?;
            state.apply(&buffer.stage()?)?;
            meta = meta.advance(Cut { basis: rtdb_storage_encoding::coord::Cut { version: Version(version), ..head.cut().basis }, system_time: time })?;
        }
        let snapshot = state.snapshot().with_system_time_cap(None)?;
        let head = head.with_snapshot(snapshot);
        let undone = meta.restored(crate::history::restore::Restore {
            position: 2, cap: Timestamp(10), marker_commit: Some(Timestamp(30)), at: 4, through: 3,
            root: [9; 32], scope_change: None, previous_marker: None,
        })?;
        let before = head.clone().with_meta(Arc::new(meta.clone())).with_applied_version(Version(3));
        let restored = head.clone().with_meta(Arc::new(undone)).with_applied_version(Version(4));
        for (head, version, recorded, order) in [
            (before.clone(), 1, None, 20),
            (before.clone(), 2, Some(10), 20),
            (before, 3, Some(20), 20),
            (restored.clone(), 2, Some(10), 30),
            (restored, 4, Some(10), 30),
        ] {
            let opened = open_basis(
                &head, &storage, head.basis_head(), BasisRequest::Exact(Version(version)), Version(0),
                head.catalog().fold().read_floor(), None, &head,
            ).await?;
            let cut = AdmittedCut::from_basis(opened, None)?.cut();
            assert_eq!((cut.basis.version(), cut.recorded_time), (Version(version), recorded.map(Timestamp)));
            assert_eq!(cut.order_time().map(OrderTime::timestamp), Some(Timestamp(order)));
        }
        Ok(())
    }

    #[test]
    fn statement_caps_only_lower_recorded_times() {
        use capture_step::tighter_cap;

        assert_eq!(tighter_cap(None, Some(10)), None);
        assert_eq!(tighter_cap(Some(9), None), None);
        assert_eq!(tighter_cap(Some(9), Some(10)), Some(9));
        assert_eq!(tighter_cap(Some(10), Some(10)), None);
        assert_eq!(tighter_cap(Some(11), Some(10)), None);
    }

    #[tokio::test]
    async fn exact_prefix_on_a_timed_fold_only_caps_a_recorded_time() -> Result<()> {
        let (head, storage) = empty_head();
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let keys = head.snapshot().lineage_keys().clone();
        let state = crate::PartitionState::empty(Default::default(), keys)?;
        let mut meta = head.meta.as_ref().clone();
        for (version, time) in [(2, Timestamp(200)), (3, Timestamp(300))] {
            let tx = TransactionKey { tx_id: TxId(version as i64), system_time: time };
            let buffer = TransactionBuffer::new(state.snapshot(), tx, Arc::clone(&memory))?;
            state.apply(&buffer.stage()?)?;
            meta = meta.advance(Cut { basis: rtdb_storage_encoding::coord::Cut { version: Version(version), ..head.cut().basis }, system_time: time })?;
        }
        let snapshot = state.snapshot().with_system_time_cap(None)?;
        let head = head.with_meta(Arc::new(meta)).with_snapshot(snapshot).with_applied_version(Version(4));
        for (version, time) in [(Version(1), None), (Version(2), Some(Timestamp(200))), (Version(3), Some(Timestamp(300))), (Version(4), Some(Timestamp(300)))] {
            let opened = open_basis(
                &head, &storage, head.basis_head(), BasisRequest::Exact(version), Version(0),
                head.catalog().fold().read_floor(), None, &head,
            ).await?;
            let admitted = AdmittedCut::from_basis(opened, None)?;
            assert_eq!(admitted.cut().recorded_time, time);
            let unloaded = admitted.unloaded(Arc::clone(&storage))?;
            let opened = admitted.open(&[], Arc::clone(&storage)).await?;
            for capture in [unloaded, opened] {
                assert_eq!(capture.cut(), admitted.cut());
                assert_eq!(capture.cut(), capture.read().cut());
                assert_eq!(capture.basis().cut(), time);
                for cap in [None, Some(Timestamp(150)), Some(Timestamp(250)), Some(Timestamp(350))] {
                    assert_eq!(capture.system_limit(cap), admitted.system_limit(cap));
                    assert_eq!(capture.system_limit(cap), time.map(|t| t.min(cap.unwrap_or(t))));
                }
                assert_eq!(capture.basis().seen(), Some(Timestamp(300)));
                assert_eq!(capture.cut().basis.version(), version);
                let snapshot = capture.read().snapshot();
                assert_eq!(snapshot.tx_basis().unwrap().system_time, Timestamp(300));
                let expected_cap = time.filter(|_| version < Version(3));
                assert_eq!(snapshot.system_time_cap(), expected_cap);
                assert_eq!(snapshot.admits_index_version(2, Timestamp(200)), version >= Version(2));
                assert_eq!(snapshot.admits_index_version(3, Timestamp(200)), version >= Version(3));
            }
        }
        let snapshot = head.snapshot().clone();
        assert_eq!(snapshot.with_system_time_cap(Some(Timestamp(301))).unwrap_err().code, crate::errors::FUTURE_READ_BASIS);
        Ok(())
    }

    #[tokio::test]
    async fn an_admitted_read_binds_unloaded_and_opens_only_its_statement_tables() {
        let (head, storage) = empty_head();
        let cut = ReadCut::row_fold(&head, head.cut());
        let admitted = AdmittedCut::from_head(head, cut, None).unwrap();
        assert_eq!(admitted.cut(), cut);
        let unloaded = admitted.unloaded(Arc::clone(&storage)).unwrap();
        assert_eq!(unloaded.cut(), cut);
        let opened = admitted.open(&[], storage).await.unwrap();
        assert_eq!(opened.cut(), cut);
        assert_eq!(opened.basis(), unloaded.basis());
    }
}
