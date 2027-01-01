#[path = "source_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod source_step;

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use futures::{StreamExt, future::BoxFuture, stream::FuturesOrdered};
use rtdb_columnar::FundedBatch;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::batch::EventBatch;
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
        &self, slug: &TableSlug, trie: &CatalogTrie, memory: &Arc<MemoryBudget>,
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
    pages: parking_lot::Mutex<BTreeMap<PointPageKey, PointPage>>,
}

struct PointPage {
    batch: EventBatch,
    charge: Arc<MemoryReservation>,
}

impl PointPages {
    pub fn new(put_columns: Vec<String>) -> Self {
        Self { put_columns, pages: parking_lot::Mutex::new(BTreeMap::new()) }
    }

    pub fn put_columns(&self) -> &[String] { &self.put_columns }

    pub fn keep(&self, key: (TrieKey, u32), batch: &EventBatch, charge: Arc<MemoryReservation>) {
        let mut pages = self.pages.lock();
        let bytes = pages.values().fold(charge.bytes(), |bytes, page| source_step::total_bytes(bytes, page.charge.bytes()));
        if source_step::fits_cache(bytes, charge.budget().limit_bytes()) {
            pages.insert(key, PointPage { batch: batch.clone(), charge });
        }
    }

    pub fn keep_selected(&self, inputs: &BTreeMap<TrieKey, BTreeSet<u32>>) {
        self.pages.lock().retain(|(trie, page), _| source_step::selected(inputs.get(trie).map(|pages| pages.contains(page))));
    }

    pub fn take(&self, trie: &TrieKey, page: u32) -> Result<Option<Arc<IndexBatch>>> {
        let Some(held) = self.pages.lock().remove(&(trie.clone(), page)) else { return Ok(None); };
        let budget = Arc::clone(held.charge.budget());
        IndexBatch::from_funded(FundedBatch::admit_transport(held.batch.arrow().clone(), held.charge, None)?, &budget).map(Some)
    }

    pub fn clear(&self) { self.pages.lock().clear(); }
}


pub fn check_page_order(batch: &IndexBatch, lower: Iid, upper: Iid) -> Result<()> {
    let (lower, upper) = (u128::from_be_bytes(lower.0), u128::from_be_bytes(upper.0));
    let mut previous = None;
    for index in 0..batch.len() {
        let header = batch.header(index)?;
        if !source_step::on_path(u128::from_be_bytes(header.iid.0), lower, upper) { return Err(invalid(crate::errors::PAGE_PATH, "Data page contains an IID outside its metadata path")); }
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
