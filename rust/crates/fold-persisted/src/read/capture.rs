//! Staged read-capture values (Pass J §3.1): `AdmittedCut`, `Partition`, `NonEmpty`, and `DatabaseCapture`.
//!
//! Capture is staged in two values:
//! 1. The cell resolves a session's `ReadSelector` to an [`AdmittedCut`], pairing the admitted head
//!    and log cut with fold-core [`TemporalBasis`]; no partition exists before binding.
//! 2. After binding and `ScanKeys`, the cell's `open` produces a principal-free [`DatabaseCapture`] holding
//!    `NonEmpty<Partition { read, share }>`.

use rtdb_value::coord::HOME_OWNER;
use rtdb_unit_store::unit_store::UnitStore;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use rtdb_fold_core::temporal::basis::Basis as TemporalBasis;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{
    coord::TimedCut as Cut,
    error::{Anomaly, Result},
    id::{StatsSeed, TableRef},
    position::TransactionKey,
    timestamp::Timestamp,
};

use super::partition_share::PartitionShare;
use super::{Read, ReadCut, RowPrefix, check_erasure_pending, check_read_floor, read_prefix};
use crate::HeadState;
use crate::history::DbHead;
use crate::snapshot::Snapshot;

/// A non-empty sequence of items (`head` followed by `tail`), making empty-partition captures unrepresentable.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NonEmpty<T> {
    pub head: T,
    pub tail: Vec<T>,
}

impl<T> NonEmpty<T> {
    pub fn new(head: T, tail: Vec<T>) -> Self {
        Self { head, tail }
    }

    pub fn single(head: T) -> Self {
        Self { head, tail: Vec::new() }
    }

    pub fn try_from_vec(items: Vec<T>) -> Option<Self> {
        let mut iter = items.into_iter();
        let head = iter.next()?;
        Some(Self { head, tail: iter.collect() })
    }

    pub fn first(&self) -> &T {
        &self.head
    }

    pub fn first_mut(&mut self) -> &mut T {
        &mut self.head
    }

    pub fn len(&self) -> usize {
        1 + self.tail.len()
    }

    pub fn is_empty(&self) -> bool {
        false
    }

    pub fn get(&self, index: usize) -> Option<&T> {
        if index == 0 {
            Some(&self.head)
        } else {
            self.tail.get(index - 1)
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = &T> {
        std::iter::once(&self.head).chain(self.tail.iter())
    }

    pub fn iter_mut(&mut self) -> impl Iterator<Item = &mut T> {
        std::iter::once(&mut self.head).chain(self.tail.iter_mut())
    }

    pub fn into_vec(mut self) -> Vec<T> {
        let mut out = Vec::with_capacity(1 + self.tail.len());
        out.push(self.head);
        out.append(&mut self.tail);
        out
    }

    pub fn try_map<U>(self, mut f: impl FnMut(T) -> Result<U>) -> Result<NonEmpty<U>> {
        let head = f(self.head)?;
        let tail = self.tail.into_iter().map(f).collect::<Result<Vec<_>>>()?;
        Ok(NonEmpty { head, tail })
    }
}

/// One partition's admitted [`Read`] paired with the [`PartitionShare`] of rows it serves.
#[derive(Clone, Debug)]
pub struct Partition {
    pub read: Read,
    pub share: PartitionShare,
    /// The evidence that the history this partition reads is held (SHARD-v2 ix-cut): [`PartitionPin::Whole`] for a read of one
    /// shard, which needs none.
    pub pin: PartitionPin,
}

impl Partition {
    pub fn new(read: Read, share: PartitionShare) -> Self {
        Self { read, share, pin: PartitionPin::Whole }
    }

    pub fn whole(read: Read) -> Self {
        Self { read, share: PartitionShare::Whole, pin: PartitionPin::Whole }
    }

    /// This partition reading under `pin`, the evidence its owner holds the cut.
    pub fn pinned(mut self, pin: PartitionPin) -> Self {
        if let PartitionPin::Owner(owner) = &pin {
            let columns = super::label_columns_at(&self.read.head.meta, owner.cut.basis.version());
            let snapshot = self.read.snapshot().clone().with_label_columns(columns);
            self.read.head = self.read.head.clone().with_snapshot(snapshot);
        }
        self.pin = pin;
        self
    }

    /// Refuses unless the partition's owner demonstrably holds the history a scan of `table` reads (SHARD-v2 ix-cut): the
    /// scan of a placed table's SQL sections reads every owner at the one cut the read was admitted at, so it needs each
    /// owner's pin, held and not past the cut. A partition of a read of one shard needs none; a partition of a read
    /// across shards that carries none refuses `rtdb.shard/pin-missing` for a placed table and reads as before for a home
    /// table; a pin the owner's lease lapsed on refuses as the lease does (`rtdb/cut-retired`).
    pub fn require_pinned(&self, table: &TableRef) -> Result<()> {
        match &self.pin {
            PartitionPin::Whole => Ok(()),
            PartitionPin::Missing(_) if self.read.snapshot().placement(table).is_home() => Ok(()),
            PartitionPin::Missing(shard) => Err(Anomaly::from_code(crate::errors::PIN_MISSING,
                "A placed table's SQL scan reads an owner whose pin at the read's cut is missing")
                .with_context("shard", (*shard).into())),
            PartitionPin::Owner(owner) => {
                if self.read.cut().basis.position() > owner.cut.basis.position() {
                    return Err(Anomaly::from_code(crate::errors::PIN_MISSING, "An owner's part reads above the cut its pin holds")
                        .with_context("shard", owner.shard.into()));
                }
                owner.held.require_held()
            }
        }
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
    /// The cut this partition's read is judged at (SHARD-v2 ix-cut): the pinned cut of an owner of a read across shards, the one
    /// version and system time (`PinnedCut::time`, home's time of the version line) every owner is read at; the read's own cut
    /// for a read of one shard. Expiry, visibility, declarations in force, label epochs and a router's calibration are all
    /// decided at it, never at an owner head's later time.
    pub fn cut(&self) -> ReadCut {
        match &self.pin {
            PartitionPin::Owner(owner) => ReadCut { basis: owner.cut.basis, recorded_time: Some(owner.cut.system_time) },
            PartitionPin::Whole | PartitionPin::Missing(_) => self.read.cut(),
        }
    }

    /// The table incarnation at the same admitted cut as its declarations.
    pub fn definition(&self, table: &TableRef) -> Option<&crate::meta::BranchTable> {
        match &self.pin {
            PartitionPin::Owner(_) => self.read.head().meta.definition_at_version(table, self.cut().basis.version())
                .filter(|definition| !definition.dropped),
            PartitionPin::Whole | PartitionPin::Missing(_) => self.read.definition(table),
        }
    }

    /// The shard this partition's pin names, `None` for a read of one shard.
    pub fn owner(&self) -> Option<u32> {
        match &self.pin {
            PartitionPin::Owner(owner) => Some(owner.shard),
            PartitionPin::Missing(shard) => Some(*shard),
            PartitionPin::Whole => None,
        }
    }

    /// The SQL declarations of `table` in force at the cut (SHARD-v2 ix-cut): for an owner of a read across shards, those of
    /// its pinned head at [`Self::cut`], resolved by the one path the typed definitions resolve through
    /// ([`crate::index::declarations_at`]), never a declaration a later version changed; a read of one shard reads its own
    /// definition as before.
    pub fn declarations(&self, table: &TableRef) -> Vec<rtdb_format::derived::IndexDeclaration> {
        self.definition(table).map(|definition| definition.side_indexes.values().cloned().collect()).unwrap_or_default()
    }

    /// Ordered and active side-index declarations in this partition's catalog at its cut.
    pub fn index_declarations(&self) -> Vec<rtdb_format::derived::IndexDeclaration> {
        self.read.meta().definitions().index_declarations(self.index_basis())
    }

    /// The ordered or active side-index declaration in force at the admitted cut.
    pub fn declaration(&self, table: &TableRef, name: &str) -> Option<rtdb_format::derived::IndexDeclaration> {
        self.read.meta().definitions().index_declaration(table, name, self.index_basis())
    }

    fn index_basis(&self) -> rtdb_value::coord::Cut {
        let meta = self.read.meta();
        match &self.pin {
            PartitionPin::Owner(_) => rtdb_value::coord::Cut::new(meta.head().basis.database_id(), self.cut().basis.position()),
            PartitionPin::Whole | PartitionPin::Missing(_) => meta.lookup_basis(self.read.cut().basis),
        }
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
        Some(cut) => TemporalBasis::new(cut, seen.map_or(cut, |seen| seen.max(cut)), cut.next()?),
    }
}

/// Derives the fold-core temporal [`TemporalBasis`] of an admitted [`Read`].
///
/// A read with its own writes sees their temporal position over the admitted durable cut.
/// A committed read uses the head and cut directly; a bare-snapshot fixture instead takes its times from
/// the snapshot's transaction basis and cap.
pub fn temporal_basis_for_read(read: &Read) -> Result<TemporalBasis> {
    let cut = read.cut();
    let seen = ReadCut::row_fold(read.head().cut());
    if read.snapshot().has_overlays() && let Some(top) = read.snapshot().tx_basis() {
        let time = top.system_time;
        return temporal_basis_for(Some(time), seen.recorded_time);
    }
    if cut.basis.position() > 0 || seen.basis.position() > 0 {
        return temporal_basis_for(cut.recorded_time, seen.recorded_time);
    }
    if let Some(head_tx) = read.snapshot().tx_basis() {
        let seen_time = head_tx.system_time;
        let cut_time = read
            .snapshot()
            .system_time_cap()
            .unwrap_or(seen_time)
            .min(seen_time);
        return TemporalBasis::new(cut_time, seen_time, cut_time.next()?);
    }
    TemporalBasis::at_genesis(None)
}

/// The admitted head and log cut paired with fold-core [`TemporalBasis`]; carries no erasure list and no history
/// authority.
#[derive(Clone, Debug)]
pub struct AdmittedCut {
    head: HeadState,
    cut: ReadCut,
    rows: RowPrefix,
    basis: TemporalBasis,
    cap: Option<Timestamp>,
}

impl AdmittedCut {
    pub fn from_basis(
        opened: rtdb_history::basis::OpenedBasis<&HeadState>, cap: Option<Timestamp>,
    ) -> Result<Self> {
        let cut = ReadCut { basis: opened.cut(), recorded_time: opened.recorded_time() };
        Self::new(opened.into_coverage().clone(), cut, cap)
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
        let basis = temporal_basis_for(cut.recorded_time, ReadCut::row_fold(head.cut()).recorded_time)?;
        let rows = RowPrefix::at(&head, cut);
        Ok(Self { head, cut, rows, basis, cap })
    }

    pub fn head(&self) -> &HeadState {
        &self.head
    }

    pub fn cut(&self) -> ReadCut {
        self.cut
    }

    pub fn basis(&self) -> TemporalBasis {
        self.basis
    }

    pub fn cap(&self) -> Option<Timestamp> {
        self.cap
    }

    /// The census register identity at this cut (Amendment 2).
    pub fn census_register(&self) -> &rtdb_format::census::CensusRegister {
        self.head.meta.census_register_at(self.cut.basis.position())
    }

    pub fn tables(&self) -> BTreeSet<TableRef> {
        self.head.snapshot().tables()
    }

    pub fn contains_table(&self, table: &TableRef) -> bool {
        self.head.snapshot().contains_table(table)
    }

    pub fn row_iids(&self, table: &TableRef) -> rtdb_value::id::RowIids {
        self.head.snapshot().row_iids(table).unwrap_or_else(|_| {
            rtdb_value::id::RowIids::new(
                self.head.snapshot().iids(table),
                rtdb_value::id::PlacementClass::Home,
            )
        })
    }

    /// The effective system-time upper bound for scans under this cut, combining the cut time and any explicit cap.
    pub fn system_limit(&self, extra_cap: Option<Timestamp>) -> Option<Timestamp> {
        let cap = match (self.cap, extra_cap) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        self.basis.cut().map(|cut| cap.map_or(cut, |cap| cap.min(cut)))
    }

    /// Fold-core temporal basis narrowed to `exclusive_cap` for one scan window.
    pub fn for_window(&self, exclusive_cap: Timestamp) -> Result<TemporalBasis> {
        basis_for_window(self.basis, exclusive_cap)
    }
}

/// The one admitted database cut that a statement binds against and opens.
#[derive(Clone, Debug)]
pub struct AdmittedRead(AdmittedCut);

impl AdmittedRead {
    pub fn new(cut: AdmittedCut) -> Self { Self(cut) }

    pub fn cut(&self) -> ReadCut { self.0.cut() }

    pub fn catalog(&self) -> &AdmittedCut { &self.0 }

    /// The catalog a statement binds against, with no table made resident.
    pub fn unloaded(&self, storage: Arc<BufferPool>) -> Result<DatabaseCapture> {
        let admitted = self.catalog();
        let read = statement_cap(read_prefix(admitted.head(), None, admitted.cut(), admitted.rows)?, admitted)?;
        Ok(DatabaseCapture::new(admitted.cut(), admitted.basis(), admitted.cap(), NonEmpty::single(Partition::whole(read)), storage))
    }

    /// Opens exactly the stored tables the bound statement scans.
    pub async fn open(&self, tables: &[TableRef], storage: Arc<BufferPool>) -> Result<DatabaseCapture> {
        let admitted = self.catalog();
        let read = admitted.open_read(tables).await?;
        Ok(DatabaseCapture::new(admitted.cut(), admitted.basis(), admitted.cap(), NonEmpty::single(Partition::whole(read)), storage))
    }
}

impl AdmittedCut {
    /// Opens the selected tables under the same row prefix established at admission.
    pub async fn open_read(&self, tables: &[TableRef]) -> Result<Read> {
        check_erasure_pending(self.head(), self.cut().basis, tables).await?;
        let head = self.head().make_resident(tables).await?;
        statement_cap(read_prefix(&head, None, self.cut(), self.rows)?, self)
    }
}

impl rtdb_fold_core::erasure::EraseBasis for AdmittedRead {
    fn erase_position(&self) -> u64 {
        rtdb_fold_core::erasure::EraseBasis::erase_position(self.catalog().head())
    }

    fn erase_masks(&self) -> Arc<rtdb_fold_core::erasure::LineageErasures> {
        rtdb_fold_core::erasure::EraseBasis::erase_masks(self.catalog().head())
    }
}

/// A selector's explicit cap may lower the recorded data time of the selected prefix.
fn statement_cap(read: Read, admitted: &AdmittedCut) -> Result<Read> {
    if let (Some(cap), Some(time)) = (admitted.cap(), admitted.cut().recorded_time)
        && cap < time
    {
        return read.with_system_time_cap(Some(cap));
    }
    Ok(read)
}

/// One database captured at one admitted cut: `NonEmpty<Partition>` and its buffer pool; principal-free.
#[derive(Clone)]
pub struct DatabaseCapture {
    cut: ReadCut,
    basis: TemporalBasis,
    cap: Option<Timestamp>,
    partitions: NonEmpty<Partition>,
    storage: Arc<BufferPool>,
}

impl DatabaseCapture {
    pub fn new(
        cut: ReadCut,
        basis: TemporalBasis,
        cap: Option<Timestamp>,
        partitions: NonEmpty<Partition>,
        storage: Arc<BufferPool>,
    ) -> Self {
        Self { cut, basis, cap, partitions, storage }
    }

    /// Single-partition capture serving every row (`PartitionShare::Whole`).
    pub fn from_read(read: Read, storage: Arc<BufferPool>) -> Result<Self> {
        let cut = read.cut();
        let basis = temporal_basis_for_read(&read)?;
        let cap = read.snapshot().system_time_cap();
        Ok(Self {
            cut,
            basis,
            cap,
            partitions: NonEmpty::single(Partition::whole(read)),
            storage,
        })
    }


    pub fn cut(&self) -> ReadCut {
        self.cut
    }

    pub fn basis(&self) -> TemporalBasis {
        self.basis
    }

    pub fn cap(&self) -> Option<Timestamp> {
        self.cap
    }

    pub fn partitions(&self) -> &NonEmpty<Partition> {
        &self.partitions
    }

    pub fn storage(&self) -> &Arc<BufferPool> {
        &self.storage
    }

    pub fn is_shared(&self) -> bool {
        self.partitions.iter().any(|part| part.share != PartitionShare::Whole)
    }

    /// Each distinct shard snapshot once, for catalog and storage-inventory listings.
    pub fn listed_partitions(&self) -> Vec<&Snapshot> {
        if !self.is_shared() {
            return self.partitions.iter().map(Partition::snapshot).collect();
        }
        let mut listed: Vec<&Snapshot> = Vec::with_capacity(self.partitions.len());
        for part in self.partitions.iter() {
            let snapshot = part.snapshot();
            if !listed.iter().any(|held| Arc::ptr_eq(held.trie_catalog_ref(), snapshot.trie_catalog_ref())) {
                listed.push(snapshot);
            }
        }
        listed
    }

    pub fn system_limit(&self, extra_cap: Option<Timestamp>) -> Option<Timestamp> {
        let cap = match (self.cap, extra_cap) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        self.basis.cut().map(|cut| cap.map_or(cut, |cap| cap.min(cut)))
    }

    pub fn for_window(&self, exclusive_cap: Timestamp) -> Result<TemporalBasis> {
        basis_for_window(self.basis, exclusive_cap)
    }

    /// Lowers the system-time cap across every partition; refuses below the history floor.
    pub fn with_system_time_cap(self, cap: Option<Timestamp>) -> Result<Self> {
        let effective = match (self.cap, cap) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        let shared = self.is_shared();
        let partitions = self.partitions.try_map(|part| {
            let part_cap = match effective {
                Some(cap_time) if shared => part.snapshot().tx_basis().map(|head| cap_time.min(head.system_time)),
                other => other,
            };
            part.with_system_time_cap(part_cap)
        })?;
        Ok(Self {
            cut: self.cut,
            basis: self.basis,
            cap: effective,
            partitions,
            storage: self.storage,
        })
    }

    pub fn iids(&self, table: &TableRef) -> Result<rtdb_value::id::TableIids> {
        self.partitions.first().snapshot().id_iids(table)
    }

    pub fn row_iids(&self, table: &TableRef) -> Result<rtdb_value::id::RowIids> {
        self.partitions.first().snapshot().row_iids(table)
    }

    pub fn stats_seed(&self) -> StatsSeed {
        self.partitions.first().snapshot().stats_seed()
    }

    /// Whether `basis` names an applied transaction recorded in this capture's fold.
    pub async fn records_transaction(
        &self,
        memory: &Arc<rtdb_budget::memory::MemoryBudget>,
        cancellation: &tokio_util::sync::CancellationToken,
        basis: TransactionKey,
    ) -> Result<bool> {
        self.partitions.first().snapshot().records_transaction(&self.storage, memory, cancellation, basis).await
    }
}

pub fn basis_for_window(basis: TemporalBasis, exclusive_cap: Timestamp) -> Result<TemporalBasis> {
    match (basis.cut(), basis.seen()) {
        (Some(cut), Some(seen)) => TemporalBasis::new(cut, seen, exclusive_cap),
        (None, _) if exclusive_cap == Timestamp::MIN => Ok(basis),
        _ => Err(Anomaly::from_code(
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
    use rtdb_value::{coord::{SpaceId, Version}, position::TxId};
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
            Err(Anomaly::from_code(crate::errors::PIN_MISSING, "lapsed"))
        }
    }

    fn placed_head() -> (HeadState, Arc<BufferPool>, TableRef) {
        let (head, storage) = empty_head();
        let table = TableRef::new("public", "orders");
        let placed = std::collections::BTreeMap::from([(table.clone(), rtdb_value::id::PlacementClass::PlaceBy { column: "region".into() })]);
        (head.with_declared_placements(&placed).unwrap(), storage, table)
    }

    fn partition_of(head: &HeadState, pin: PartitionPin) -> Partition {
        Partition::whole(crate::read::read(head, None, head.cut()).unwrap()).pinned(pin)
    }

    /// SHARD-v2 ix-cut (unrun, guessed fixture): a SQL scan of a placed table needs each owner's pin at the one cut.
    #[test]
    fn a_placed_table_scan_refuses_a_partition_with_no_owner_pin_and_a_home_table_scan_does_not() {
        let (head, _storage, table) = placed_head();
        let missing = partition_of(&head, PartitionPin::Missing(1));
        let refused = missing.require_pinned(&table).unwrap_err();
        assert_eq!(refused.code.name, crate::errors::PIN_MISSING.name);
        missing.require_pinned(&TableRef::new("public", "plain")).unwrap();
        partition_of(&head, PartitionPin::Whole).require_pinned(&table).unwrap();
    }

    #[test]
    fn a_pinned_partition_reads_while_its_pin_is_held_and_refuses_once_it_lapsed() {
        let (head, _storage, table) = placed_head();
        let lease = Arc::new(Lease(std::sync::atomic::AtomicBool::new(true)));
        let pins = CapturePins::new(head.cut(), BTreeMap::from([(1, Arc::clone(&lease) as Arc<dyn HeldOwner>)]));
        let part = partition_of(&head, pins.of(1));
        part.require_pinned(&table).unwrap();
        let capped = part.with_system_time_cap(None).unwrap();
        capped.require_pinned(&table).unwrap();
        lease.0.store(false, std::sync::atomic::Ordering::Release);
        assert!(capped.require_pinned(&table).is_err());
        let absent = partition_of(&head, pins.of(2));
        assert!(matches!(absent.pin, PartitionPin::Missing(2)), "an owner the read holds no pin of is missing evidence");
        assert!(absent.require_pinned(&table).is_err());
    }

    /// SHARD-v2 ix-cut (unrun, guessed fixture): an owner's partition is judged at the pinned cut and a read of one shard at its own.
    #[test]
    fn an_owner_partition_takes_its_cut_and_time_from_the_pin_and_a_whole_partition_from_its_read() {
        let (head, _storage, _table) = placed_head();
        let lease: Arc<dyn HeldOwner> = Arc::new(Lease(std::sync::atomic::AtomicBool::new(true)));
        let later = Cut { basis: head.cut().basis, system_time: Timestamp(head.cut().system_time.0 + 7) };
        let pins = CapturePins::new(later, BTreeMap::from([(1, lease)]));
        let owner = partition_of(&head, pins.of(1));
        assert_eq!(owner.cut().recorded_time, Some(later.system_time), "an owner is judged at the pinned cut's time");
        assert_eq!(owner.owner(), Some(1));
        let whole = partition_of(&head, PartitionPin::Whole);
        assert_eq!(whole.cut().recorded_time, None);
        assert_eq!(whole.owner(), None);
    }

    #[test]
    fn an_owner_partition_resolves_its_declarations_at_the_pinned_version() {
        let (head, _storage, table) = placed_head();
        let lease: Arc<dyn HeldOwner> = Arc::new(Lease(std::sync::atomic::AtomicBool::new(true)));
        let pins = CapturePins::new(head.cut(), BTreeMap::from([(1, lease)]));
        let owner = partition_of(&head, pins.of(1));
        assert_eq!(owner.declarations(&table), crate::index::declarations_at(&head.meta, head.cut().basis.version())
            .into_iter().filter(|declaration| declaration.table == table).collect::<Vec<_>>());
        assert!(owner.declaration(&table, "absent").is_none());
    }


    #[test]
    fn non_empty_refuses_empty_vec_and_preserves_order() {
        assert!(NonEmpty::<u32>::try_from_vec(Vec::new()).is_none());
        let items = NonEmpty::try_from_vec(vec![10, 20, 30]).unwrap();
        assert_eq!(items.len(), 3);
        assert_eq!(*items.first(), 10);
        assert_eq!(items.get(0), Some(&10));
        assert_eq!(items.get(2), Some(&30));
        assert_eq!(items.get(3), None);
        assert_eq!(items.into_vec(), vec![10, 20, 30]);
    }

    #[test]
    fn admitted_cut_and_database_capture_construct_at_genesis() {
        let (head, storage) = empty_head();
        let cut = ReadCut::row_fold(head.cut());
        let admitted = AdmittedCut::from_head(head.clone(), cut, None).unwrap();
        assert_eq!(admitted.cut(), cut);
        assert_eq!(admitted.basis().cut(), None);
        assert_eq!(admitted.system_limit(None), None);
        let read = crate::read::read(&head, None, head.cut()).unwrap();
        let capture = DatabaseCapture::from_read(read, storage).unwrap();
        assert_eq!(capture.partitions().len(), 1);
        assert!(!capture.is_shared());
        assert_eq!(capture.partitions().first().share(), &PartitionShare::Whole);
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
            let selected = AdmittedCut::from_basis(opened, None)?;
            assert_eq!(selected.rows, RowPrefix::Whole);
            let admitted = AdmittedRead::new(selected);
            let unloaded = admitted.unloaded(Arc::clone(&storage))?;
            let opened = admitted.open(&[], Arc::clone(&storage)).await?;
            for capture in [unloaded, opened] {
                assert_eq!(capture.cut().basis.version(), Version(2));
                assert_eq!(capture.cut().recorded_time, None);
                assert_eq!(capture.basis().cut(), None);
                let snapshot = capture.partitions().first().snapshot();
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
            meta = meta.advance(Cut { basis: rtdb_value::coord::Cut { version: Version(version), ..head.cut().basis }, system_time: time })?;
        }
        let snapshot = state.snapshot().with_system_time_cap(None)?;
        let head = head.with_meta(Arc::new(meta)).with_snapshot(snapshot).with_applied_version(Version(4));
        for (version, time) in [(Version(1), None), (Version(2), Some(Timestamp(200))), (Version(3), Some(Timestamp(300))), (Version(4), Some(Timestamp(300)))] {
            let opened = open_basis(
                &head, &storage, head.basis_head(), BasisRequest::Exact(version), Version(0),
                head.catalog().fold().read_floor(), None, &head,
            ).await?;
            let selected = AdmittedCut::from_basis(opened, None)?;
            assert_eq!(selected.cut().recorded_time, time);
            let admitted = AdmittedRead::new(selected);
            let unloaded = admitted.unloaded(Arc::clone(&storage))?;
            let opened = admitted.open(&[], Arc::clone(&storage)).await?;
            for capture in [unloaded, opened] {
                assert_eq!(capture.basis().cut(), time);
                let snapshot = capture.partitions().first().snapshot();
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
        let cut = ReadCut::row_fold(head.cut());
        let admitted = AdmittedRead::new(AdmittedCut::from_head(head, cut, None).unwrap());
        assert_eq!(admitted.cut(), cut);
        let unloaded = admitted.unloaded(Arc::clone(&storage)).unwrap();
        assert_eq!(unloaded.cut(), cut);
        assert_eq!(unloaded.partitions().len(), 1);
        let opened = admitted.open(&[], storage).await.unwrap();
        assert_eq!(opened.cut(), cut);
        assert!(!opened.is_shared());
        assert_eq!(opened.partitions().first().share(), &PartitionShare::Whole);
    }
}
