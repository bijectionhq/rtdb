//! Store reads and feeds from one held head.

use std::{collections::BTreeSet, sync::Arc};

use rtdb_fold::HeadState;
use rtdb_format::data::StoredEvent;
use rtdb_types::applied_cut::Cut;
use rtdb_fold::meta::{FoldMeta, store_rows::StoreReads};
use rtdb_fold::store::{
    StoreView,
    closure_fence::{ClosureMarkerReads, closure_marker_ranges, needs_closure_check},
    sizes::{StorageSizes, store_sizes_table},
};
use rtdb_fold::persisted::{ReadKey, ReadSet};
use rtdb_keys::storage::cache::BufferPool;
use rtdb_types::{Anomaly, Iid, MemoryBudget, Result, TableRef, rtdb_v1::Basis};

use rtdb_types::store::read::{KeyRange, StorePage, StoreRead};

use crate::{StoreChangedKeys, StoreChanges, StoreTouches, batch_store_touches, read_applied_batches};

/// The bytes one read of the balances may take: one small row per bucket.
const SIZES_READ_BYTES: u64 = 8 << 20;

/// The byte balances of the whole store at the head, one row per bucket.
pub async fn store_size_snapshot(head: &HeadState, storage: &Arc<BufferPool>) -> Result<StorageSizes> {
    require_unlabelled_store(&head.meta)?;
    let cut = head.cut();
    let table = store_sizes_table();
    let key = ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() };
    let reads = rtdb_fold::persisted::read_with_limit(head, storage, &BTreeSet::from([key]), cut, SIZES_READ_BYTES).await?;
    StorageSizes::from_rows(cut.basis, reads.range(&table, &[], &[])?, cut.system_time)
}

/// The bytes one Store page may prefetch; a page whose range reads more refuses `Overloaded` before any effect.
const STORE_PAGE_READ_BYTES: u64 = 8 << 20;

/// One Store page at `cut`, read as a prefetched range of the store relation beside the closure markers its fence reads.
pub async fn store_page(head: &HeadState, storage: &Arc<BufferPool>, at: Cut, read: &StoreRead) -> Result<StorePage> {
    let range = read.range.page_range(read.after.as_deref(), read.reverse);
    let markers = closure_marker_ranges(std::slice::from_ref(&read.range), at.basis);
    let keys = std::iter::once(range).chain(markers.iter().cloned())
        .map(|range| ReadKey::Range { table: rtdb_fold::meta::store_rows::store_table(), lo: range.start, hi: range.end.unwrap_or_default() })
        .collect();
    let reads = rtdb_fold::persisted::read_with_limit(head, storage, &keys, at, STORE_PAGE_READ_BYTES).await?;
    StoreView::new(&ClosureMarkerReads::new(&reads, &markers), &head.meta, at, head.snapshot.lineage_keys()).store_page(read)
}

/// Retains the ranges of a Store answer whose closure fences must be rechecked at delivery.
pub fn closure_sensitive_store_ranges(ranges: impl IntoIterator<Item = KeyRange>) -> impl Iterator<Item = KeyRange> {
    ranges.into_iter().filter(needs_closure_check)
}

/// Refuses while a store closure over `ranges` is still building at `served`.
pub async fn require_store_closure_ready(
    head: &HeadState, storage: &Arc<BufferPool>, ranges: &[KeyRange], served: Basis,
) -> Result<()> {
    if !ranges.iter().any(needs_closure_check) {
        return ranges.iter().try_for_each(KeyRange::check);
    }
    let cut = head.cut();
    let key = ReadKey::Range { table: rtdb_fold::meta::store_rows::store_table(), lo: Vec::new(), hi: Vec::new() };
    let reads = rtdb_fold::persisted::read_with_limit(head, storage, &BTreeSet::from([key]), cut, STORE_PAGE_READ_BYTES).await?;
    StoreView::new(&WholeStore(&reads), &head.meta, cut, head.snapshot.lineage_keys()).require_store_closure_ready_at(ranges, served)
}

/// Answers every key range of the store from one read of the whole store, since a closure check reads ranges of
/// its own choosing.
struct WholeStore<'a>(&'a ReadSet);

impl StoreReads for WholeStore<'_> {
    fn point(&self, table: &TableRef, iid: Iid) -> Result<&[StoredEvent]> {
        let entries = self.0.range(table, &[], &[])?;
        Ok(entries.iter().find(|(_, events)| events.iter().any(|event| event.iid == iid))
            .map_or(&[][..], |(_, events)| events.as_slice()))
    }

    fn range(&self, table: &TableRef, lo: &[u8], hi: &[u8]) -> Result<&[(Vec<u8>, Vec<StoredEvent>)]> {
        let entries = self.0.range(table, &[], &[])?;
        let start = entries.partition_point(|(key, _)| key.as_slice() < lo);
        let end = if hi.is_empty() { entries.len() } else { entries.partition_point(|(key, _)| key.as_slice() < hi) };
        Ok(&entries[start..end.max(start)])
    }
}

/// The store keys each batch of `(after, through]` touched, read through the page [`rtdb_fold::meta::Lineage::feed_bound`] allows: a
/// page stops at the next restore's cap, and a cursor at a cap gets the restore's marker.
pub async fn store_touches(
    head: &HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, after: Basis, through: Basis,
) -> Result<StoreTouches> {
    let store = BTreeSet::from([rtdb_fold::meta::store_rows::store_table()]);
    let bound = if after.position() <= through.position() {
        head.meta.lineage().feed_bound(after.position(), through.position())?
    } else {
        rtdb_fold::meta::FeedBound { restored: None, through: through.position(), stop: None }
    };
    let batches = read_applied_batches(head, storage, memory, &store, after.position(), bound.through).await?;
    Ok(StoreTouches {
        index: batch_store_touches(&batches),
        through: Basis::new(through.database_id(), bound.through),
        restored: bound.restored,
    })
}

/// One page of the store keys changed in `(changes.after, changes.through]`, retained above `floor`.
pub async fn changed_store_keys(
    head: &HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, changes: &StoreChanges, floor: Basis,
) -> Result<StoreChangedKeys> {
    require_store_closure_ready(head, storage, changes.ranges(), changes.after).await?;
    let through = head.cut().basis;
    let store = BTreeSet::from([rtdb_fold::meta::store_rows::store_table()]);
    let upper = changes.through().position().min(through.position());
    let bound = head.meta.lineage().feed_bound(changes.after.position(), upper.max(changes.after.position()))?;
    let restarted;
    let changes = if bound.restored.is_some() && changes.continues() {
        restarted = changes.restarted();
        &restarted
    } else {
        changes
    };
    let batches = read_applied_batches(head, storage, memory, &store, changes.after.position(), bound.through).await?;
    let groups = batches.iter().map(|batch| (batch.cut.basis, batch.writes.len(), batch.store_keys()));
    let page = changes.page(floor, through, Basis::new(through.database_id(), bound.through), groups)?;
    Ok(StoreChangedKeys { restored: bound.restored, ..page })
}

pub fn require_unlabelled_store(meta: &FoldMeta) -> Result<()> {
    if meta.custody().has_groups() || meta.definitions().has_visibility_history() {
        return Err(Anomaly::unsupported("rtdb.store/unsupported", "The ordered-bytes store serves only an unlabelled database"));
    }
    Ok(())
}
