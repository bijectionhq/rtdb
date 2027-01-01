use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use futures::{StreamExt, TryStreamExt};
use rtdb_fold_core::temporal::ResolvedRow;
use rtdb_fold_persisted::{live::IndexBatch, snapshot::Snapshot};
use rtdb_format_keys::table_keys::TrieKey;
use rtdb_plan::Scan;
use rtdb_query_scan::{PointPages, PointRowRead, RowVisibility, ScanCounts, ScanObservation, gather_with_funded_columns};
use rtdb_unit_store::cache::BufferPool;
use rtdb_storage_encoding::time::EventOp;
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};

use crate::{execution::Execution, invalid};

use super::{PointRowLocation, PointTemporalBasis, ResolvedPointRow};

#[path = "gather_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod gather_step;

/// A page that was read, by its file and its place in that file.
type LoadedPage = ((TrieKey, u32), Arc<IndexBatch>);

/// One partition's scan as its point read resolves and gathers named IIDs through the intrinsic entity history.
pub(crate) struct PointGatherer<'a> {
    pub(crate) scan: &'a Scan,
    pub(crate) execution: &'a Execution,
    pub(crate) pushdowns: Option<Arc<crate::operators::join_filters::Pushdowns>>,
    pub(crate) partition: &'a Snapshot,
    pub(crate) storage: &'a Arc<BufferPool>,
    pub(crate) observation: Arc<dyn ScanObservation>,
}

impl PointTemporalBasis for PointGatherer<'_> {
    fn temporal_basis(&self, exclusive_cap: Timestamp) -> Result<Option<rtdb_fold_core::temporal::basis::Basis>> {
        self.execution
            .context
            .catalog
            .database(&self.scan.table.name.database)?
            .for_window(exclusive_cap)
    }
}

impl PointGatherer<'_> {
    /// Whether an erase of the database's lineage hides `row`: a resolved version at or below its iid's `t_e` leaves
    /// the entity absent at this cut, since every version older than it is erased too.
    pub(super) fn erased(&self, row: &ResolvedPointRow) -> bool {
        self.partition
            .lineage_erasures()
            .table(&self.scan.table.name.table)
            .is_some_and(|masks| masks.erases(row.version.iid, row.version.system_from, row.version.transaction_version().0, row.version.ordinal()))
    }

    pub(crate) async fn gather_point_rows(
        &self,
        scan: &Scan,
        rows: &[ResolvedPointRow],
        visibility: &RowVisibility,
        point_pages: Option<&PointPages>,
    ) -> Result<rtdb_columnar::ColumnBatch> {
        let memory = &self.execution.context.memory;
        let _scratch = memory.reserve(gather_step::scratch_bytes(rows.len()))?;
        let mut sources = RowSources::new(self.read_pages(scan, rows, visibility, point_pages).await?);
        let pages_used = sources.located.len();
        let resolved = sources.resolve(rows, visibility)?;
        let result = gather_with_funded_columns(&resolved, &sources.batches, &scan.columns, memory, |_| Ok(None))?;
        self.observation.record_scan(ScanCounts {
            pages_used: pages_used as u64,
            rows_read: resolved.len() as u64,
            ..ScanCounts::default()
        });
        Ok(result)
    }

    /// Reads the pages that the rows stand in, eight files at a time, in the order of the files.
    async fn read_pages(
        &self, scan: &Scan, rows: &[ResolvedPointRow], visibility: &RowVisibility, point_pages: Option<&PointPages>,
    ) -> Result<Vec<Vec<LoadedPage>>> {
        let inputs = selected_pages(rows);
        if let Some(point_pages) = point_pages { point_pages.keep_selected(&inputs); }
        if inputs.is_empty() { return Ok(Vec::new()); }
        let selected;
        let put_columns = match point_pages {
            Some(pages) => pages.put_columns(),
            None => {
                selected = visibility.put_columns(scan);
                selected.as_slice()
            }
        };
        futures::stream::iter(inputs)
            .map(|(trie, pages)| async move { self.load_file(scan, &trie, pages, put_columns, point_pages).await })
            .buffered(8).try_collect().await
    }

    /// The pages of one file: those that an earlier read kept, and then the others from the file.
    async fn load_file(
        &self, scan: &Scan, trie: &TrieKey, pages: BTreeSet<u32>, put_columns: &[String], point_pages: Option<&PointPages>,
    ) -> Result<Vec<LoadedPage>> {
        self.execution.context.check_cancelled()?;
        let mut loaded = Vec::with_capacity(pages.len());
        let missing = take_kept(point_pages, trie, pages, &mut loaded)?;
        if gather_step::reads_file(point_pages.is_some(), missing.len()) {
            self.read_file(scan, trie, &missing, put_columns, &mut loaded).await?;
        }
        Ok(loaded)
    }

    async fn read_file(
        &self, scan: &Scan, trie: &TrieKey, pages: &BTreeSet<u32>, put_columns: &[String], loaded: &mut Vec<LoadedPage>,
    ) -> Result<()> {
        let table = &scan.table.name.table;
        let entry = self.partition.table_entry(table)
            .ok_or_else(|| invalid(crate::errors::POINT_ROW, "Resolved point row has no table entry"))?;
        let record = self.partition.trie_catalog().trie(table, trie)
            .ok_or_else(|| invalid(crate::errors::POINT_ROW, "Resolved point row has no live source in this snapshot"))?;
        let source = self.execution.context.catalog.database(&scan.table.name.database)?.source_for(self.storage);
        source.point_rows(PointRowRead {
            slug: &entry.slug, trie: record, pages, put_columns, memory: &self.execution.context.memory,
            check_cancelled: &|| self.execution.context.check_cancelled(),
        }, loaded).await
    }
}

/// The stored pages that the rows stand in, by their file.
fn selected_pages(rows: &[ResolvedPointRow]) -> BTreeMap<TrieKey, BTreeSet<u32>> {
    let mut inputs = BTreeMap::<_, BTreeSet<u32>>::new();
    for row in rows {
        if let PointRowLocation::Persisted { trie, page, .. } = &row.location {
            inputs.entry(trie.clone()).or_default().insert(*page);
        }
    }
    inputs
}

/// Takes the pages that an earlier read kept into `loaded`, and answers those that are still to be read.
fn take_kept(
    point_pages: Option<&PointPages>, trie: &TrieKey, pages: BTreeSet<u32>, loaded: &mut Vec<LoadedPage>,
) -> Result<BTreeSet<u32>> {
    let Some(point_pages) = point_pages else { return Ok(pages) };
    let mut missing = BTreeSet::new();
    for page in pages {
        match point_pages.take(trie, page)? {
            Some(batch) => loaded.push(((trie.clone(), page), batch)),
            None => { missing.insert(page); }
        }
    }
    Ok(missing)
}

fn unread() -> Anomaly {
    invalid(crate::errors::POINT_ROW, "Resolved point row names a page that was not read")
}

/// The batches that the rows are gathered from: the pages that were read, then the batches of the live rows.
struct RowSources {
    batches: Vec<Arc<IndexBatch>>,
    located: BTreeMap<(TrieKey, u32), u32>,
}

impl RowSources {
    fn new(files: Vec<Vec<LoadedPage>>) -> Self {
        let mut sources = Self { batches: Vec::new(), located: BTreeMap::new() };
        for (key, batch) in files.into_iter().flatten() {
            sources.located.insert(key, sources.batches.len() as u32);
            sources.batches.push(batch);
        }
        sources
    }

    /// The number of the batch that holds a row, and the row's place in it.
    fn locate(&mut self, location: &PointRowLocation) -> Result<(u32, u32)> {
        match location {
            PointRowLocation::Persisted { trie, page, row } => {
                Ok((self.located.get(&(trie.clone(), *page)).copied().ok_or_else(unread)?, *row))
            }
            PointRowLocation::Live(source) => {
                // Consecutive live hits in the same batch share one projection source.
                if !self.batches.last().is_some_and(|last| Arc::ptr_eq(last, &source.batch)) {
                    self.batches.push(Arc::clone(&source.batch));
                }
                let batch = (self.batches.len() - 1) as u32;
                Ok((batch, u32::try_from(source.row).map_err(|error| invalid(crate::errors::POINT_ROW, error.to_string()))?))
            }
        }
    }

    /// The rows that the reader may see, each at its place. A place that holds another version than the resolved one is refused.
    fn resolve(&mut self, rows: &[ResolvedPointRow], visibility: &RowVisibility) -> Result<Vec<ResolvedRow<(u32, u32)>>> {
        let mut resolved = Vec::with_capacity(rows.len());
        for row in rows {
            let (batch, position) = self.locate(&row.location)?;
            let source = self.batches.get(batch as usize).ok_or_else(unread)?;
            require_resolved(source, position as usize, row)?;
            if !visibility.admits_winner(source, position as usize)? { continue; }
            resolved.push(ResolvedRow {
                source: (batch, position),
                valid_time: row.visibility.valid_time,
                system_time: row.visibility.system_time,
            });
        }
        Ok(resolved)
    }
}

fn require_resolved(source: &IndexBatch, position: usize, row: &ResolvedPointRow) -> Result<()> {
    let header = source.header(position)?;
    let (same_version, put) = (header.version() == row.version, header.op == EventOp::Put);
    let same_origin = if gather_step::reads_origin(same_version, put, row.origin.is_some()) {
        Some(source.view().origin(position)? == row.origin)
    } else {
        None
    };
    if gather_step::names_row(same_version, put, same_origin) {
        Ok(())
    } else {
        Err(invalid(crate::errors::POINT_ROW, "Resolved point location names a different version"))
    }
}
