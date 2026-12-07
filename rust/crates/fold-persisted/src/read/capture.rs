//! Staged read-capture values (Pass J §3.1): `AdmittedCut`, `Partition`, `NonEmpty`, and `DatabaseCapture`.
//!
//! Capture is staged in two values:
//! 1. The cell resolves a [`ReadSelector`](super::ReadSelector) to an [`AdmittedCut`], pairing the admitted head
//!    and log cut with fold-core [`TemporalBasis`]; no partition exists before binding.
//! 2. After binding and `ScanKeys`, the cell's `open` produces a principal-free [`DatabaseCapture`] holding
//!    `NonEmpty<Partition { read, share }>`.

use std::collections::BTreeSet;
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
use super::{Read, within_floor};
use crate::HeadState;
use crate::meta::{FoldMetaView, ShardPlacement};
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
}

impl Partition {
    pub fn new(read: Read, share: PartitionShare) -> Self {
        Self { read, share }
    }

    pub fn whole(read: Read) -> Self {
        Self { read, share: PartitionShare::Whole }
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
        })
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
/// When both the cut and head carry log positions, uses those positions directly; for bare-snapshot test
/// fixtures whose head sits at genesis while the snapshot holds applied transactions, derives the cut and
/// seen coordinates from `tx_basis` and any `system_time_cap`.
pub fn temporal_basis_for_read(read: &Read) -> Result<TemporalBasis> {
    let cut = read.cut();
    let seen = read.head().cut();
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
        let floor = head.catalog.fold().read_floor();
        within_floor(cut, floor)?;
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
        self.head.snapshot.tables()
    }

    pub fn contains_table(&self, table: &TableRef) -> bool {
        self.head.snapshot.contains_table(table)
    }

    pub fn row_iids(&self, table: &TableRef) -> rtdb_keys::lineage::RowIids {
        self.head.snapshot.row_iids(table).unwrap_or_else(|_| {
            rtdb_keys::lineage::RowIids::new(
                self.head.snapshot.iids(table),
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
    ) -> Result<Self> {
        let parts: Vec<Partition> = reads
            .into_iter()
            .flat_map(|(shard, read)| {
                PartitionShare::shares_of(shard, placement)
                    .into_iter()
                    .map(move |share| Partition::new(read.clone(), share))
            })
            .collect();
        let partitions = NonEmpty::try_from_vec(parts).ok_or_else(|| {
            Anomaly::fault("rtdb.shard/no-part", "A sharded capture holds no partition")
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

    pub fn iids(&self, table: &TableRef) -> Result<rtdb_keys::lineage::TableIids> {
        self.partitions.first().snapshot().id_iids(table)
    }

    pub fn row_iids(&self, table: &TableRef) -> Result<rtdb_keys::lineage::RowIids> {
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
        _ => Err(Anomaly::incorrect(
            "rtdb.read/basis-window",
            "The read window must start from its captured prefix",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::meta::FoldMeta;
    use crate::catalog::PageCache;
    use rtdb_budget::kernel::DatabaseId;
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_unit_store::ObjectStore;

    fn empty_head() -> (HeadState, Arc<BufferPool>) {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let storage = Arc::new(BufferPool::new(Arc::clone(&store), 1 << 20, rtdb_testkit::monotonic()));
        let head = HeadState::empty(
            DatabaseId([7; 32]),
            FoldMeta::new([7; 16]),
            &store,
            PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)),
            Default::default(),
            rtdb_testkit::keys::lineage_keys(),
        );
        (head, storage)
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
}
