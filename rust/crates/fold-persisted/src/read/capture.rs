//! Staged read-capture values (Pass J §3.1): `AdmittedCut`, `Partition`, `NonEmpty`, and `DatabaseCapture`.
//!
//! Capture is staged in two values:
//! 1. The cell resolves a session's `ReadSelector` to an [`AdmittedCut`], pairing the admitted head
//!    and log cut with fold-core [`TemporalBasis`]; no partition exists before binding.
//! 2. After binding and `ScanKeys`, the cell's `open` produces a principal-free [`DatabaseCapture`] holding
//!    `NonEmpty<Partition { read, share }>`.

use rtdb_unit_store::unit_store::UnitStore;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use rtdb_fold_core::temporal::basis::Basis as TemporalBasis;
use rtdb_format::log_record::shard::ShardId;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{
    coord::TimedCut as Cut,
    error::{Anomaly, Result},
    id::{StatsSeed, TableRef},
    position::TransactionKey,
    timestamp::Timestamp,
};

use super::partition_share::PartitionShare;
use super::{Read, check_single_log_floor, within_floor};
use crate::HeadState;
use crate::history::ShardPlacement;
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
                .with_context("shard", shard.0.into())),
            PartitionPin::Owner(owner) => {
                if self.read.cut().basis.position() > owner.cut.basis.position() {
                    return Err(Anomaly::from_code(crate::errors::PIN_MISSING, "An owner's part reads above the cut its pin holds")
                        .with_context("shard", owner.shard.0.into()));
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
    pub fn cut(&self) -> Cut {
        match &self.pin {
            PartitionPin::Owner(owner) => owner.cut,
            PartitionPin::Whole | PartitionPin::Missing(_) => self.read.cut(),
        }
    }

    /// The system time of [`Self::cut`].
    pub fn cut_time(&self) -> Timestamp { self.cut().system_time }

    /// The table incarnation at the same admitted cut as its declarations.
    pub fn definition(&self, table: &TableRef) -> Option<&crate::meta::BranchTable> {
        match &self.pin {
            PartitionPin::Owner(_) => self.read.head().meta.definition_at_version(table, self.cut().basis.version())
                .filter(|definition| !definition.dropped),
            PartitionPin::Whole | PartitionPin::Missing(_) => self.read.definition(table),
        }
    }

    /// The shard this partition's pin names, `None` for a read of one shard.
    pub fn owner(&self) -> Option<ShardId> {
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

    /// Active SQL declarations in this partition's catalog at its cut.
    pub fn index_declarations(&self) -> Vec<rtdb_format::derived::IndexDeclaration> {
        match &self.pin {
            PartitionPin::Owner(_) => crate::index::declarations_at(&self.read.head().meta, self.cut().basis.version()),
            PartitionPin::Whole | PartitionPin::Missing(_) => self.read.definitions()
                .flat_map(|(_, definition)| definition.side_indexes.values().cloned()).collect(),
        }
    }

    /// The declaration `name` of `table` in force at the cut ([`Self::declarations`]).
    pub fn declaration(&self, table: &TableRef, name: &str) -> Option<rtdb_format::derived::IndexDeclaration> {
        self.definition(table)?.side_indexes.get(name).cloned()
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
    pub shard: ShardId,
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
    Missing(ShardId),
}

/// The owner pins of a read across shards, at the one global cut (version and time) it was admitted at.
#[derive(Clone, Debug)]
pub struct CapturePins {
    cut: Cut,
    owners: BTreeMap<ShardId, Arc<dyn HeldOwner>>,
}

impl CapturePins {
    pub fn new(cut: Cut, owners: BTreeMap<ShardId, Arc<dyn HeldOwner>>) -> Self { Self { cut, owners } }

    /// The global cut every owner is pinned at.
    pub fn cut(&self) -> Cut { self.cut }

    /// The pin of `shard`'s partition: its evidence, or [`PartitionPin::Missing`] where the read holds none.
    pub fn of(&self, shard: ShardId) -> PartitionPin {
        self.owners.get(&shard)
            .map_or(PartitionPin::Missing(shard), |held| PartitionPin::Owner(OwnerPin { shard, cut: self.cut, held: Arc::clone(held) }))
    }
}

/// Computes the fold-core temporal [`TemporalBasis`] for a `cut` admitted under a head whose tip is `seen`.
pub fn temporal_basis_for(cut: Cut, seen: Cut) -> Result<TemporalBasis> {
    let seen_time = (seen.basis.position() > 0).then_some(seen.system_time);
    let cut_time = (cut.basis.position() > 0).then_some(cut.system_time);
    match (cut_time, seen_time) {
        (None, seen_time) => TemporalBasis::at_genesis(seen_time),
        (Some(cut_time), Some(seen_time)) => {
            let effective_seen = seen_time.max(cut_time);
            TemporalBasis::new(cut_time, effective_seen, cut_time.next()?)
        }
        (Some(cut_time), None) => TemporalBasis::new(cut_time, cut_time, cut_time.next()?),
    }
}

/// Derives the fold-core temporal [`TemporalBasis`] of an admitted [`Read`].
///
/// A read with its own writes sees their temporal position over the admitted durable cut.
/// A committed read uses the head and cut directly; a bare-snapshot fixture instead takes its times from
/// the snapshot's transaction basis and cap.
pub fn temporal_basis_for_read(read: &Read) -> Result<TemporalBasis> {
    let cut = read.cut();
    let seen = read.head().cut();
    if read.snapshot().has_overlays() && let Some(top) = read.snapshot().tx_basis() {
        let time = top.system_time;
        return TemporalBasis::new(time, time.max(seen.system_time), time.next()?);
    }
    if cut.basis.position() > 0 || seen.basis.position() > 0 {
        return temporal_basis_for(cut, seen);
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
    cut: Cut,
    basis: TemporalBasis,
    cap: Option<Timestamp>,
}

impl AdmittedCut {
    /// Admits `cut` (and optional `cap`) against `head`, enforcing the history floor and Amendment 3 (`rtdb/undone`).
    pub fn from_head(head: HeadState, cut: Cut, cap: Option<Timestamp>) -> Result<Self> {
        let floor = head.catalog().fold().read_floor();
        within_floor(cut, floor)?;
        check_single_log_floor(&head.meta, cut)?;
        if cut != head.cut() {
            head.meta.check_not_undone(cut.basis.position())?;
        }
        if let Some(cap_time) = cap {
            within_floor(Cut { basis: cut.basis, system_time: cap_time }, floor)?;
        }
        let basis = temporal_basis_for(cut, head.cut())?;
        Ok(Self { head, cut, basis, cap })
    }

    pub fn head(&self) -> &HeadState {
        &self.head
    }

    pub fn cut(&self) -> Cut {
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

    pub fn shard_placement(&self) -> &ShardPlacement {
        self.head.meta.shard_placement()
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

/// What the cell admitted for one database read, before binding names the tables a statement opens (Pass J §3.1
/// stage 1): a cut of one head, or across shards (SHARD-v1 §4) each touched shard's cut at one version `v_r`, fixed
/// once at admission. Binding reads its catalog through [`Self::unloaded`]; [`Self::open`] makes exactly a bound
/// statement's stored tables resident, under the read law's erasure check over those tables.
#[derive(Clone, Debug)]
pub enum AdmittedRead {
    Cut(AdmittedCut),
    Shards(AdmittedShards),
}

/// The parts of a read across shards (SHARD-v1 §4) at one version: each shard's admitted cut at its own last batch at
/// or below it, in shard order, home's first where the read touches home.
#[derive(Clone, Debug)]
pub struct AdmittedShards {
    cut: Cut,
    placement: ShardPlacement,
    parts: NonEmpty<(ShardId, AdmittedCut)>,
    /// Every owner's pin at the global cut, `None` for a read admitted unpinned (a follower's).
    pins: Option<CapturePins>,
}

impl AdmittedShards {
    /// The read across shards at `cut`, the read's version with the latest system time any part reads at.
    pub fn new(cut: Cut, placement: ShardPlacement, parts: NonEmpty<(ShardId, AdmittedCut)>) -> Self {
        Self { cut, placement, parts, pins: None }
    }

    /// This read holding every owner's pin at the one global cut (SHARD-v2 ix-cut): carried through [`AdmittedRead::open`]
    /// and [`DatabaseCapture`] into each partition a SQL scan of a placed table opens.
    pub fn with_pins(mut self, pins: CapturePins) -> Self {
        self.pins = Some(pins);
        self
    }

    /// The owner pins, `None` for a read admitted unpinned.
    pub fn pins(&self) -> Option<&CapturePins> { self.pins.as_ref() }

    pub fn parts(&self) -> &NonEmpty<(ShardId, AdmittedCut)> {
        &self.parts
    }

    /// One partition per share of each part's read, the temporal basis answered by the primary part as its catalog is.
    fn capture(&self, reads: Vec<(ShardId, Read)>, storage: Arc<BufferPool>) -> Result<DatabaseCapture> {
        let basis = match reads.first() {
            Some((_, read)) => temporal_basis_for_read(read)?,
            None => return Err(Anomaly::from_code(crate::errors::NO_PART, "A read across shards holds no part")),
        };
        DatabaseCapture::from_sharded(self.cut, basis, None, &self.placement, reads, storage, self.pins.as_ref())
    }
}

impl AdmittedRead {
    /// The read's cut: its own at one shard, the version `v_r` across shards.
    pub fn cut(&self) -> Cut {
        match self {
            Self::Cut(admitted) => admitted.cut(),
            Self::Shards(shards) => shards.cut,
        }
    }

    /// The admitted head binding reads the catalog from: across shards the primary part's.
    pub fn catalog(&self) -> &AdmittedCut {
        match self {
            Self::Cut(admitted) => admitted,
            Self::Shards(shards) => &shards.parts.first().1,
        }
    }

    /// The parts of a read across shards; `None` at one shard.
    pub fn shards(&self) -> Option<&AdmittedShards> {
        match self {
            Self::Cut(_) => None,
            Self::Shards(shards) => Some(shards),
        }
    }

    /// The database at the cut with no table made resident: the catalog a statement binds against.
    pub fn unloaded(&self, storage: Arc<BufferPool>) -> Result<DatabaseCapture> {
        match self {
            Self::Cut(admitted) => {
                let read = statement_cap(super::read(admitted.head(), None, admitted.cut())?, admitted)?;
                Ok(DatabaseCapture::new(admitted.cut(), admitted.basis(), admitted.cap(), NonEmpty::single(Partition::whole(read)), storage))
            }
            Self::Shards(shards) => {
                let reads = shards.parts.iter()
                    .map(|(shard, part)| Ok((*shard, statement_cap(super::read(part.head(), None, part.cut())?, part)?)))
                    .collect::<Result<Vec<_>>>()?;
                shards.capture(reads, storage)
            }
        }
    }

    /// The database at the cut with the stored `tables` a bound statement scans resident (Pass J §3.1 stage 4), each
    /// read capped at its own cut's system time, as every read of a held capture is. Across shards each part holds
    /// those of `tables` its catalog holds: a table home created after a shard split off has no rows on that shard.
    /// The read law refuses `rtdb/erased-since-basis` over exactly the tables opened.
    pub async fn open(&self, tables: &[TableRef], storage: Arc<BufferPool>) -> Result<DatabaseCapture> {
        match self {
            Self::Cut(admitted) => {
                let read = statement_cap(super::open(admitted.head(), admitted.cut(), tables).await?, admitted)?;
                Ok(DatabaseCapture::new(admitted.cut(), admitted.basis(), admitted.cap(), NonEmpty::single(Partition::whole(read)), storage))
            }
            Self::Shards(shards) => {
                let mut reads = Vec::with_capacity(shards.parts.len());
                for (shard, part) in shards.parts.iter() {
                    let held: Vec<TableRef> = tables.iter().filter(|table| part.contains_table(table)).cloned().collect();
                    reads.push((*shard, statement_cap(super::open(part.head(), part.cut(), &held).await?, part)?));
                }
                shards.capture(reads, storage)
            }
        }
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

/// `read` capped at `admitted`'s cut time, lowered to its selector's cap, where it holds a committed transaction
/// basis, leaving an empty database uncapped: a statement of a held read reads no version its cut did not.
fn statement_cap(read: Read, admitted: &AdmittedCut) -> Result<Read> {
    if read.tx_basis().is_none() {
        return Ok(read);
    }
    let cut = admitted.cut().system_time;
    read.with_system_time_cap(Some(admitted.cap().map_or(cut, |cap| cap.min(cut))))
}

/// One database captured at one admitted cut: `NonEmpty<Partition>` and its buffer pool; principal-free.
#[derive(Clone)]
pub struct DatabaseCapture {
    cut: Cut,
    basis: TemporalBasis,
    cap: Option<Timestamp>,
    partitions: NonEmpty<Partition>,
    storage: Arc<BufferPool>,
}

impl DatabaseCapture {
    pub fn new(
        cut: Cut,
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

    /// Sharded capture at `cut`: one [`Partition`] per shard share under `placement`.
    pub fn from_sharded(
        cut: Cut,
        basis: TemporalBasis,
        cap: Option<Timestamp>,
        placement: &ShardPlacement,
        reads: Vec<(ShardId, Read)>,
        storage: Arc<BufferPool>,
        pins: Option<&CapturePins>,
    ) -> Result<Self> {
        let mut parts = Vec::new();
        for (shard, read) in reads {
            let pin = pins.map_or(PartitionPin::Missing(shard), |pins| pins.of(shard));
            let shares = PartitionShare::shares_at(shard, placement, cut.basis.position())?;
            parts.extend(shares.into_iter().map(|share| Partition::new(read.clone(), share).pinned(pin.clone())));
        }
        let partitions = NonEmpty::try_from_vec(parts).ok_or_else(|| {
            Anomaly::from_code(crate::errors::NO_PART, "A sharded capture holds no partition")
        })?;
        Ok(Self { cut, basis, cap, partitions, storage })
    }

    pub fn cut(&self) -> Cut {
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
    use rtdb_value::coord::SpaceId;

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
        let missing = partition_of(&head, PartitionPin::Missing(ShardId(1)));
        let refused = missing.require_pinned(&table).unwrap_err();
        assert_eq!(refused.code.name, crate::errors::PIN_MISSING.name);
        missing.require_pinned(&TableRef::new("public", "plain")).unwrap();
        partition_of(&head, PartitionPin::Whole).require_pinned(&table).unwrap();
    }

    #[test]
    fn a_pinned_partition_reads_while_its_pin_is_held_and_refuses_once_it_lapsed() {
        let (head, _storage, table) = placed_head();
        let lease = Arc::new(Lease(std::sync::atomic::AtomicBool::new(true)));
        let pins = CapturePins::new(head.cut(), BTreeMap::from([(ShardId(1), Arc::clone(&lease) as Arc<dyn HeldOwner>)]));
        let part = partition_of(&head, pins.of(ShardId(1)));
        part.require_pinned(&table).unwrap();
        let capped = part.with_system_time_cap(None).unwrap();
        capped.require_pinned(&table).unwrap();
        lease.0.store(false, std::sync::atomic::Ordering::Release);
        assert!(capped.require_pinned(&table).is_err());
        let absent = partition_of(&head, pins.of(ShardId(2)));
        assert!(matches!(absent.pin, PartitionPin::Missing(ShardId(2))), "an owner the read holds no pin of is missing evidence");
        assert!(absent.require_pinned(&table).is_err());
    }

    /// SHARD-v2 ix-cut (unrun, guessed fixture): an owner's partition is judged at the pinned cut and a read of one shard at its own.
    #[test]
    fn an_owner_partition_takes_its_cut_and_time_from_the_pin_and_a_whole_partition_from_its_read() {
        let (head, _storage, _table) = placed_head();
        let lease: Arc<dyn HeldOwner> = Arc::new(Lease(std::sync::atomic::AtomicBool::new(true)));
        let later = Cut { basis: head.cut().basis, system_time: Timestamp(head.cut().system_time.0 + 7) };
        let pins = CapturePins::new(later, BTreeMap::from([(ShardId(1), lease)]));
        let owner = partition_of(&head, pins.of(ShardId(1)));
        assert_eq!(owner.cut_time(), later.system_time, "an owner is judged at the pinned cut's time, not its head's");
        assert_eq!(owner.owner(), Some(ShardId(1)));
        let whole = partition_of(&head, PartitionPin::Whole);
        assert_eq!(whole.cut_time(), head.cut().system_time);
        assert_eq!(whole.owner(), None);
    }

    #[test]
    fn an_owner_partition_resolves_its_declarations_at_the_pinned_version() {
        let (head, _storage, table) = placed_head();
        let lease: Arc<dyn HeldOwner> = Arc::new(Lease(std::sync::atomic::AtomicBool::new(true)));
        let pins = CapturePins::new(head.cut(), BTreeMap::from([(ShardId(1), lease)]));
        let owner = partition_of(&head, pins.of(ShardId(1)));
        assert_eq!(owner.declarations(&table), crate::index::declarations_at(&head.meta, head.cut().basis.version())
            .into_iter().filter(|declaration| declaration.table == table).collect::<Vec<_>>());
        assert!(owner.declaration(&table, "absent").is_none());
    }

    #[tokio::test]
    async fn pins_carry_through_an_admitted_read_into_every_owner_partition_of_the_capture() {
        let (head, storage, _table) = placed_head();
        let cut = head.cut();
        let part = AdmittedCut::from_head(head, cut, None).unwrap();
        let lease: Arc<dyn HeldOwner> = Arc::new(Lease(std::sync::atomic::AtomicBool::new(true)));
        let shards = AdmittedShards::new(cut, ShardPlacement::default(), NonEmpty::single((ShardId::HOME, part)))
            .with_pins(CapturePins::new(cut, BTreeMap::from([(ShardId::HOME, lease)])));
        let capture = AdmittedRead::Shards(shards).open(&[], storage).await.unwrap();
        assert!(capture.partitions().iter().all(|part| matches!(part.pin, PartitionPin::Owner(ref owner) if owner.cut == cut)),
            "every partition holds its owner's pin at the read's one cut");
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
        let cut = head.cut();
        let admitted = AdmittedCut::from_head(head.clone(), cut, None).unwrap();
        assert_eq!(admitted.cut(), cut);
        assert_eq!(admitted.basis().cut(), None);
        assert_eq!(admitted.system_limit(None), None);
        let read = crate::read::read(&head, None, cut).unwrap();
        let capture = DatabaseCapture::from_read(read, storage).unwrap();
        assert_eq!(capture.partitions().len(), 1);
        assert!(!capture.is_shared());
        assert_eq!(capture.partitions().first().share(), &PartitionShare::Whole);
    }

    #[tokio::test]
    async fn an_admitted_read_binds_unloaded_and_opens_only_its_statement_tables() {
        let (head, storage) = empty_head();
        let cut = head.cut();
        let admitted = AdmittedRead::Cut(AdmittedCut::from_head(head, cut, None).unwrap());
        assert_eq!(admitted.cut(), cut);
        assert!(admitted.shards().is_none());
        let unloaded = admitted.unloaded(Arc::clone(&storage)).unwrap();
        assert_eq!(unloaded.cut(), cut);
        assert_eq!(unloaded.partitions().len(), 1);
        let opened = admitted.open(&[], storage).await.unwrap();
        assert_eq!(opened.cut(), cut);
        assert!(!opened.is_shared());
        assert_eq!(opened.partitions().first().share(), &PartitionShare::Whole);
    }
}
