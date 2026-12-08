use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use futures::{StreamExt, future::BoxFuture, stream::FuturesOrdered};
use rtdb_columnar::FundedBatch;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::batch::EventBatch;
use rtdb_fold_persisted::catalog::CatalogTrie;
use rtdb_fold_persisted::live::IndexBatch;
use rtdb_plan::Scan;
use crate::IidScope;
use rtdb_blob::key::ObjectKey;
use {rtdb_value::{error::{BusyKind, Kind, Result}, time::{EventHeader, EventOrigin}, id::Iid}, rtdb_columnar::object_keys::{TableSlug, TrieKey}};

use crate::OpenedRange;

pub const POINT_READ_AHEAD_WORKSPACE: usize = 32 << 10;

pub struct PointRead<'a> {
    pub slug: &'a TableSlug,
    pub trie: &'a CatalogTrie,
    pub keys: Option<IidScope<'a>>,
    pub max_rows: usize,
    pub read_ahead: bool,
    pub reuse: Option<&'a PointPages>,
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
    fn cached_page(&self, key: &ObjectKey, page: usize) -> Option<Arc<ScanPage>>;
    fn cache_page(&self, key: &ObjectKey, page: usize, rows: Arc<ScanPage>) -> bool;
    async fn point_events(&self, read: PointRead<'_>, visit: &mut PointVisitor<'_>) -> Result<Option<usize>>;
    async fn point_rows(&self, read: PointRowRead<'_>, loaded: &mut Vec<((TrieKey, u32), Arc<IndexBatch>)>) -> Result<()>;
    async fn open_range(
        &self, slug: &TableSlug, trie: &CatalogTrie, memory: &Arc<MemoryBudget>,
        admit: &mut (dyn FnMut(usize) -> Result<()> + Send),
    ) -> Result<OpenedRange>;
}

pub struct ScanPage {
    pub batch: Arc<IndexBatch>,
    pub bound: usize,
}

impl ScanPage {
    pub fn point_ordinals(&self, iid: Iid) -> Result<std::ops::Range<usize>> {
        let start = self.seek(0, |header| header.iid < iid)?;
        let end = self.seek(start, |header| header.iid == iid)?;
        Ok(start..end)
    }

    fn seek(&self, mut low: usize, before: impl Fn(EventHeader) -> bool) -> Result<usize> {
        let mut high = self.batch.len();
        while low < high {
            let middle = (low + high) / 2;
            if before(self.batch.header(middle)?) { low = middle + 1; }
            else { high = middle; }
        }
        Ok(low)
    }
}

pub async fn visit_buffered_pages<'a, T: 'a>(
    mut pages: impl Iterator<Item = usize>,
    read: impl Fn(usize) -> BoxFuture<'a, Result<T>>,
    mut visit: impl FnMut(usize, T) -> Result<bool>,
) -> Result<bool> {
    const READ_AHEAD: usize = 4;
    loop {
        let group: [_; READ_AHEAD] = std::array::from_fn(|_| pages.next());
        if group[0].is_none() { return Ok(true); }
        let mut reads = FuturesOrdered::new();
        for &page in group.iter().flatten() { reads.push_back(read(page)); }
        for page in group.into_iter().flatten() {
            let result = reads.next().await.expect("one read per page").and_then(|value| visit(page, value));
            match result {
                Ok(true) => (),
                Ok(false) => return Ok(false),
                Err(error) => {
                    if error.is(&Kind::Busy(BusyKind::ResourceExhausted)) {
                        while reads.next().await.is_some() {}
                    }
                    return Err(error);
                }
            }
        }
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
    pub fn new(scan: &Scan) -> Self {
        let put_columns = scan.columns.iter().map(|field| field.name.clone())
            .chain(scan.access.matches().iter().map(|matched| matched.column.clone())).collect();
        Self { put_columns, pages: parking_lot::Mutex::new(BTreeMap::new()) }
    }

    pub fn put_columns(&self) -> &[String] { &self.put_columns }

    pub fn keep(&self, key: (TrieKey, u32), batch: &EventBatch, charge: Arc<MemoryReservation>) {
        let mut pages = self.pages.lock();
        let bytes = pages.values().fold(charge.bytes(), |bytes, page| bytes.saturating_add(page.charge.bytes()));
        if bytes <= charge.budget().limit_bytes() / 8 {
            pages.insert(key, PointPage { batch: batch.clone(), charge });
        }
    }

    pub fn keep_selected(&self, inputs: &BTreeMap<TrieKey, BTreeSet<u32>>) {
        self.pages.lock().retain(|(trie, page), _| inputs.get(trie).is_some_and(|pages| pages.contains(page)));
    }

    pub fn take(&self, trie: &TrieKey, page: u32) -> Result<Option<Arc<IndexBatch>>> {
        let Some(held) = self.pages.lock().remove(&(trie.clone(), page)) else { return Ok(None); };
        let budget = Arc::clone(held.charge.budget());
        IndexBatch::from_funded(FundedBatch::admit_transport(held.batch.arrow().clone(), held.charge, None)?, &budget).map(Some)
    }

    pub fn clear(&self) { self.pages.lock().clear(); }
}


pub fn check_page_order(batch: &IndexBatch, lower: Iid, upper: Iid) -> Result<()> {
    let mut previous: Option<EventHeader> = None;
    for index in 0..batch.len() {
        let header = batch.header(index)?;
        if header.iid < lower || header.iid > upper { return Err(invalid("page-path", "Data page contains an IID outside its metadata path")); }
        if previous.is_some_and(|previous| previous.iid > header.iid || (previous.iid == header.iid && previous.precedence() < header.precedence())) {
            return Err(invalid("page-order", "Data page is not in IID and descending system-position order"));
        }
        previous = Some(header);
    }
    Ok(())
}

pub(super) fn invalid(code: &str, message: &str) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::incorrect(format!("rtdb.query/{code}"), message)
}
