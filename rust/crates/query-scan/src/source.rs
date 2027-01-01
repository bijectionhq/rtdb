#[path = "source_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod source_step;

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use futures::{StreamExt, future::BoxFuture, stream::FuturesOrdered};
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::persisted::AdmittedPage;
use rtdb_catalog::CatalogTrie;
use rtdb_fold_persisted::live::IndexBatch;
use rtdb_plan::IidScope;
use {rtdb_storage_encoding::{time::{EventHeader, EventOrigin, row_rank::precedes}, id::Iid}, rtdb_value::error::Result, rtdb_format_keys::table_keys::{TableSlug, TrieKey}};

use crate::{OpenedRange, PointSettling};

pub const POINT_READ_AHEAD_WORKSPACE: usize = 32 << 10;

pub struct PointRead<'a> {
    pub slug: &'a TableSlug,
    pub trie: &'a CatalogTrie,
    pub keys: Option<IidScope<'a>>,
    pub max_rows: usize,
    pub read_ahead: bool,
    pub reuse: Option<&'a PointPages>,
    /// Leaves out what the answer at one instant does not depend on. None visits every version of the rows.
    pub settling: Option<&'a PointSettling>,
    pub memory: &'a Arc<MemoryBudget>,
    pub check_cancelled: &'a (dyn Fn() -> Result<()> + Sync),
}

pub struct PointRowRead<'a> {
    pub slug: &'a TableSlug,
    pub trie: &'a CatalogTrie,
    pub pages: &'a BTreeSet<u32>,
    pub put_columns: &'a [String],
    pub memory: &'a Arc<MemoryBudget>,
    pub check_cancelled: &'a (dyn Fn() -> Result<()> + Sync),
}

pub struct PointEvent {
    pub header: EventHeader,
    pub origin: Option<EventOrigin>,
    pub page: u32,
    pub row: u32,
}

pub type PointVisitor<'a> = dyn FnMut(PointEvent, Option<&[u8]>) -> Result<bool> + Send + 'a;

#[async_trait::async_trait]
pub trait ScanSource: Send + Sync {
    async fn point_events(&self, read: PointRead<'_>, visit: &mut PointVisitor<'_>) -> Result<Option<usize>>;
    async fn point_rows(&self, read: PointRowRead<'_>, loaded: &mut Vec<((TrieKey, u32), Arc<IndexBatch>)>) -> Result<()>;
    async fn open_range(
        &self, slug: &TableSlug, trie: &CatalogTrie, demand: crate::RangeDemand, memory: &Arc<MemoryBudget>,
        admit: &mut (dyn FnMut(usize) -> Result<()> + Send),
    ) -> Result<OpenedRange>;
}

pub async fn visit_buffered_pages<'a, T: 'a>(
    mut pages: impl Iterator<Item = usize>,
    read: impl Fn(usize) -> BoxFuture<'a, Result<T>>,
    mut visit: impl FnMut(usize, T) -> Result<bool>,
) -> Result<bool> {
    const READ_AHEAD: usize = 4;
    loop {
        let mut reads = FuturesOrdered::new();
        for page in pages.by_ref().take(READ_AHEAD) {
            let read = read(page);
            reads.push_back(async move { (page, read.await) });
        }
        if source_step::batch_done(reads.len()) { return Ok(true); }
        if !visit_window(&mut reads, &mut visit).await? { return Ok(false); }
    }
}

async fn visit_window<T, F: std::future::Future<Output = (usize, Result<T>)>>(
    reads: &mut FuturesOrdered<F>, visit: &mut impl FnMut(usize, T) -> Result<bool>,
) -> Result<bool> {
    use source_step::VisitResult;
    while let Some((page, result)) = reads.next().await {
        match source_step::visit_result(result.and_then(|value| visit(page, value))) {
            VisitResult::Next => (),
            VisitResult::Stop => return Ok(false),
            VisitResult::Failed(error) => {
                finish_reads(reads, error.is_memory_exhausted()).await;
                return Err(error);
            }
        }
    }
    Ok(true)
}

async fn finish_reads<F: std::future::Future>(reads: &mut FuturesOrdered<F>, exhausted: bool) {
    if source_step::drain_reads(exhausted, reads.len()) {
        while reads.next().await.is_some() {}
    }
}

type PointPageKey = (TrieKey, u32);

pub struct PointPages {
    put_columns: Vec<String>,
    kept: parking_lot::Mutex<KeptPages>,
}

#[derive(Default)]
struct KeptPages {
    pages: BTreeMap<PointPageKey, AdmittedPage>,
    bytes: usize,
}

impl PointPages {
    pub fn new(put_columns: Vec<String>) -> Self {
        Self { put_columns, kept: parking_lot::Mutex::default() }
    }

    pub fn put_columns(&self) -> &[String] { &self.put_columns }

    pub fn keep(&self, key: (TrieKey, u32), batch: AdmittedPage) {
        let mut kept = self.kept.lock();
        let bytes = source_step::total_bytes(kept.bytes, batch.charge().bytes());
        if source_step::fits_cache(bytes, batch.charge().budget().limit_bytes()) {
            let replaced = kept.pages.insert(key, batch);
            kept.bytes = bytes - replaced.as_ref().map_or(0, |page| page.charge().bytes());
        }
    }

    pub fn keep_selected(&self, inputs: &BTreeMap<TrieKey, BTreeSet<u32>>) {
        let KeptPages { pages, bytes } = &mut *self.kept.lock();
        pages.retain(|(trie, page), held| {
            let keep = source_step::selected(inputs.get(trie).map(|pages| pages.contains(page)));
            if !keep { *bytes -= held.charge().bytes(); }
            keep
        });
    }

    pub fn take(&self, trie: &TrieKey, page: u32) -> Result<Option<Arc<IndexBatch>>> {
        let mut kept = self.kept.lock();
        let Some(held) = kept.pages.remove(&(trie.clone(), page)) else { return Ok(None); };
        kept.bytes -= held.charge().bytes();
        drop(kept);
        held.into_index_batch().map(Some)
    }

    pub fn clear(&self) { *self.kept.lock() = KeptPages::default(); }
}


pub fn check_page_order(batch: &IndexBatch, lower: Iid, upper: Iid) -> Result<()> {
    let (lower, upper) = (u128::from_be_bytes(lower.0), u128::from_be_bytes(upper.0));
    let on_path = |header: &EventHeader| source_step::on_path(u128::from_be_bytes(header.iid.0), lower, upper);
    if batch.known_ordered() && batch.first_header().is_none_or(|h| on_path(&h)) && batch.last_header().is_none_or(|h| on_path(&h)) {
        return Ok(());
    }
    let mut previous = None;
    for index in 0..batch.len() {
        let header = batch.header(index)?;
        if !on_path(&header) { return Err(invalid(crate::errors::PAGE_PATH, "Data page contains an IID outside its metadata path")); }
        let rank = header.rank((0, 0, 0));
        if !source_step::in_order(previous.map(|previous| precedes(rank, previous))) {
            return Err(invalid(crate::errors::PAGE_ORDER, "Data page is not in IID and descending system-position order"));
        }
        previous = Some(rank);
    }
    Ok(())
}

pub(super) fn invalid(code: rtdb_value::error::Code, message: &str) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(code, message)
}
