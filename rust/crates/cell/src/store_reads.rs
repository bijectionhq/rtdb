use std::{collections::BTreeSet, sync::Arc};

use rtdb_fold::{
    HeadState,
    meta::store_rows::{StoreReads, store_table},
    persisted::{ReadKey, ReadSet},
    store::{
        StoreView,
        closure_fence::{ClosureMarkerReads, closure_marker_ranges, needs_closure_check},
        sizes::{StorageSizes, store_sizes_table},
        watch::{StoreTouch, StoreWatchIndex},
    },
};
use rtdb_format::data::StoredEvent;
use rtdb_types::{
    Anomaly, Iid, MemoryBudget, Result, TableRef,
    applied_cut::{Cut, RestoreMark},
    rtdb_v1::Basis,
    store::read::{KeyRange, StorePage, StoreRead},
};

use crate::{
    read_files::DatabaseFiles,
    retained_batches::{AppliedBatch, batch_store_touches, read_applied_batches},
};

pub struct StoreSizes {
    pub at: Basis,
    pub buckets: Vec<StoreSizeBucket>,
}

pub struct StoreSizeBucket {
    pub family: u32,
    pub tablet: [u8; 16],
    pub key_bytes: u64,
    pub value_bytes: u64,
    pub presences: u64,
}

/// The bytes one read of the balances may take: one small row per bucket.
const SIZES_READ_BYTES: u64 = 8 << 20;

/// The byte balances of the whole store at the head, one row per bucket.
pub async fn store_size_snapshot(head: &HeadState, storage: &DatabaseFiles) -> Result<StoreSizes> {
    require_unlabelled_store(head)?;
    let cut = head.cut();
    let table = store_sizes_table();
    let key = ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() };
    let reads = storage.read_with_limit(head, &BTreeSet::from([key]), cut, SIZES_READ_BYTES).await?;
    let sizes = StorageSizes::from_rows(cut.basis, reads.range(&table, &[], &[])?, cut.system_time)?;
    let buckets = sizes.buckets().map(|(bucket, balance)| StoreSizeBucket {
        family: bucket.family as u32, tablet: bucket.tablet, key_bytes: balance.key_bytes,
        value_bytes: balance.value_bytes, presences: balance.presences,
    }).collect();
    Ok(StoreSizes { at: sizes.at, buckets })
}

/// The bytes one Store page may prefetch; a page whose range reads more refuses `Overloaded` before any effect.
const STORE_PAGE_READ_BYTES: u64 = 8 << 20;

/// One Store page at `cut`, read as a prefetched range of the store relation beside the closure markers its fence reads.
pub async fn store_page(head: &HeadState, storage: &DatabaseFiles, at: Cut, read: &StoreRead) -> Result<StorePage> {
    let range = read.range.page_range(read.after.as_deref(), read.reverse);
    let markers = closure_marker_ranges(std::slice::from_ref(&read.range), at.basis);
    let keys = std::iter::once(range).chain(markers.iter().cloned())
        .map(|range| ReadKey::Range { table: store_table(), lo: range.start, hi: range.end.unwrap_or_default() })
        .collect();
    let reads = storage.read_with_limit(head, &keys, at, STORE_PAGE_READ_BYTES).await?;
    StoreView::new(&ClosureMarkerReads::new(&reads, &markers), &head.meta, at, head.snapshot.lineage_keys()).store_page(read)
}

/// Retains the ranges of a Store answer whose closure fences must be rechecked at delivery.
pub fn closure_sensitive_store_ranges(ranges: impl IntoIterator<Item = KeyRange>) -> impl Iterator<Item = KeyRange> {
    ranges.into_iter().filter(needs_closure_check)
}

/// Refuses while a store closure over `ranges` is still building at `served`.
pub async fn require_store_closure_ready(
    head: &HeadState, storage: &DatabaseFiles, ranges: &[KeyRange], served: Basis,
) -> Result<()> {
    if !ranges.iter().any(needs_closure_check) {
        return ranges.iter().try_for_each(KeyRange::check);
    }
    let cut = head.cut();
    let key = ReadKey::Range { table: store_table(), lo: Vec::new(), hi: Vec::new() };
    let reads = storage.read_with_limit(head, &BTreeSet::from([key]), cut, STORE_PAGE_READ_BYTES).await?;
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
    head: &HeadState, storage: &DatabaseFiles, memory: &Arc<MemoryBudget>, after: Basis, through: Basis,
) -> Result<StoreTouches> {
    let store = BTreeSet::from([store_table()]);
    let bound = if after.position() <= through.position() {
        head.meta.lineage().feed_bound(after.position(), through.position())?
    } else {
        rtdb_types::applied_cut::FeedBound { restored: None, through: through.position(), stop: None }
    };
    let batches = read_applied_batches(head, storage, memory, &store, after.position(), bound.through).await?;
    Ok(store_touches_from_batches(&batches, Basis::new(through.database_id(), bound.through), bound.restored))
}

pub fn require_unlabelled_store(head: &HeadState) -> Result<()> {
    let meta = &head.meta;
    if meta.custody().has_groups() || meta.definitions().has_visibility_history() {
        return Err(Anomaly::unsupported("rtdb.store/unsupported", "The ordered-bytes store serves only an unlabelled database"));
    }
    Ok(())
}
/// The store keys each batch of a feed's page touched, the position the page reads through, and the restore marker
/// [`rtdb_fold::meta::Lineage::feed_bound`] reports for it.
pub struct StoreTouches {
    index: StoreWatchIndex,
    pub through: Basis,
    pub restored: Option<RestoreMark>,
}

impl StoreTouches {
    pub fn first_touch(&self, ranges: &[KeyRange], after: u64) -> Result<Option<StoreTouch>> {
        self.index.first_touch(ranges, after)
    }
}

pub fn store_touches_from_batches(batches: &[AppliedBatch], through: Basis, restored: Option<RestoreMark>) -> StoreTouches {
    StoreTouches { index: batch_store_touches(batches), through, restored }
}

/// The retained portion of a Store changes page and its optional restore boundary.
pub struct RetainedStoreChanges {
    pub batches: Vec<AppliedBatch>,
    pub through: Basis,
    pub restored: Option<RestoreMark>,
}

pub async fn read_store_changes(
    head: &HeadState, storage: &DatabaseFiles, memory: &Arc<MemoryBudget>, after: Basis, upper: u64,
) -> Result<RetainedStoreChanges> {
    let bound = head.meta.lineage().feed_bound(after.position(), upper.max(after.position()))?;
    let batches = read_applied_batches(head, storage, memory, &BTreeSet::from([store_table()]), after.position(), bound.through).await?;
    Ok(RetainedStoreChanges { batches, through: Basis::new(head.cut().basis.database_id(), bound.through), restored: bound.restored })
}
