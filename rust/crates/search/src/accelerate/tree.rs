
use async_lock::OnceCell;
use rtdb_columnar::object_keys::TrieKey;
use rtdb_value::error::AnomalyKind;
use rtdb_format::log::proto::{SearchRun, TermDirectoryRoot};
use rtdb_fold_persisted::io::ObjectPageStore;
use rtdb_text::RankScorer;

use super::*;
use crate::{SearchRuntime, file::{TreeFile, TreeRankOrder, TreeRanked}};
use crate::term_directory::{TermRoutes, read_routes};

pub(super) struct RecordedTree {
    pub(super) pack: Arc<super::routing::Pack>,
    pub(super) members: BTreeMap<u32, TrieKey>,
    opened: OnceCell<Arc<TreeFile>>,
    _routing: Arc<super::routing::TableRouting>,
}

impl RecordedTree {
    pub(super) fn select(runtime: &crate::SearchRuntime, request: &ScanRequest<'_>, definition: &SearchDefinition,
        include_packs: bool, history: bool) -> Result<Vec<Self>> {
        let routing = runtime.table_routing(request.snapshot, definition, request.storage, include_packs, history)?;
        Ok(routing.packs().filter_map(|pack| {
            let members = pack.visible_members(request.bounds);
            (!members.is_empty()).then(|| Self { pack: Arc::clone(pack), members,
                opened: OnceCell::new(), _routing: Arc::clone(&routing) })
        }).collect())
    }

    pub(super) async fn open(&self, runtime: &crate::SearchRuntime, request: &ScanRequest<'_>, definition: &SearchDefinition) -> Result<Arc<TreeFile>> {
        self.opened.get_or_try_init(|| async {
            let entry = request.snapshot.table_entry(&definition.table).ok_or_else(|| Anomaly::new(AnomalyCategory::Unavailable, "rtdb.search/coverage", "Search table missing from the captured catalog"))?;
            let identity = crate::file::artefact_identity(entry.slug.as_str(), &self.pack.owner, &self.pack.artefact_id, definition.version);
            match runtime.tree_file(request.storage, &self.pack.key, &self.pack.locator, &definition.columns, &identity, definition.version, false).await {
                Ok(file) => Ok(file),
                Err(crate::runtime::FileError::Missing) => Err(crate::runtime::missing_object(self.pack.key.as_str())),
                Err(crate::runtime::FileError::Corrupt(error) | crate::runtime::FileError::Unavailable(error)) => Err(error),
            }
        }).await.cloned()
    }
}

pub(super) struct LogicalCoverage<'a> {
    runs: Vec<&'a SearchRun>,
    directory: Option<&'a TermDirectoryRoot>,
    covered: BTreeSet<rtdb_value::coord::Version>,
    complete: bool,
}

pub(super) fn logical_runs<'a>(runtime: &SearchRuntime, request: &ScanRequest<'a>, definition: &SearchDefinition)
    -> Option<LogicalCoverage<'a>> {
    let format = crate::file::LOGICAL_FORMAT_VERSION;
    let id = definition.artefact_id_for(format);
    let runs: Vec<_> = request.snapshot.trie_catalog().search_runs(&definition.table)
        .filter(|run| run.names(&id) && run.definition_version() == definition.version).collect();
    if runs.is_empty() && runtime.write_format() != format { return None; }
    if !crate::lane::LogicalIndex::supports(definition) { return None; }
    let mut covered: BTreeSet<_> = runs.iter().flat_map(|run| run.sources()).collect();
    let source_rows = runs.iter().try_fold(0i64, |count, run| count.checked_add(run.source_rows()))?;
    let durable = request.snapshot.table_catalog().metadata(&definition.table).map_or(0, |meta| meta.row_count);
    let complete = request.snapshot.trie_catalog().l0_max_through(&definition.table).is_none_or(|block| {
        request.snapshot.trie_catalog().l0_source(&definition.table, rtdb_value::coord::Version(0), block)
            .map(|trie| trie.key.through()).eq(covered.iter().copied())
    }) && source_rows == durable;
    if source_rows > durable { covered.clear(); }
    if !complete && !covered.is_empty() && request.snapshot.trie_catalog().l0_max_through(&definition.table).is_some_and(|block| {
        request.snapshot.trie_catalog().l0_source(&definition.table, rtdb_value::coord::Version(0), block)
            .map(|trie| trie.key.through()).eq(covered.iter().copied())
    }) {
        covered.clear();
    }
    let directory = request.snapshot.trie_catalog().term_directory(&definition.table, &id, definition.version);
    Some(LogicalCoverage { runs, directory, covered, complete })
}

impl LogicalCoverage<'_> {
    async fn routes(&self, runtime: &SearchRuntime, request: &ScanRequest<'_>, definition: &SearchDefinition,
        field: usize, matching: &Query, scoring: &RankScorer) -> Result<Option<TermRoutes>> {
        if self.runs.is_empty() { return Ok(None); }
        let id = definition.artefact_id_for(crate::file::LOGICAL_FORMAT_VERSION);
        let Some(directory) = self.directory else {
            runtime.report_term_directory(request.database, &definition.table, &id, definition.version);
            return Ok(None);
        };
        let active = self.runs.iter().map(|run| run.identity()).collect::<Result<Vec<_>>>()?;
        if !directory.covers(active) {
            runtime.report_term_directory(request.database, &definition.table, &id, definition.version);
            return Ok(None);
        }
        let read = async {
            if directory.runs() != self.runs.len() as i64 {
                return Err(Anomaly::fault("rtdb.search/term-directory", "Directory run count differs from its snapshot"));
            }
            let _table = request.snapshot.table_entry(&definition.table)
                .ok_or_else(|| Anomaly::fault("rtdb.search/term-directory", "Directory table has no storage slug"))?;
            let _charge = request.memory.reserve(4096usize.saturating_add(self.runs.len().saturating_mul(80)))?;
            let runs = self.runs.iter().enumerate().map(|(index, run)| Ok((run.identity()?, index))).collect::<Result<BTreeMap<_, _>>>()?;
            let store = ObjectPageStore::new(Arc::clone(request.storage.object_store()), Arc::clone(request.storage));
            let root = directory.page_root()?;
            read_routes(&store, root.as_ref(), field as u32, matching, scoring, &runs, request.memory).await
        };
        match request.cancellation.run_until_cancelled(read).await {
            Some(Ok(routes)) => Ok(Some(routes)),
            Some(Err(error)) if error.category == AnomalyCategory::Interrupted => Err(error),
            Some(Err(error)) => {
                if !error.is_other_than_resource_exhausted() {
                    return Ok(None);
                }
                runtime.report_term_directory(request.database, &definition.table, &id, definition.version);
                Ok(None)
            }
            None => Err(search_cancelled()),
        }
    }
}

trait ErrorKindExt {
    fn is_other_than_resource_exhausted(&self) -> bool;
}

impl ErrorKindExt for Anomaly {
    fn is_other_than_resource_exhausted(&self) -> bool {
        !self.is(AnomalyKind::ResourceExhausted)
    }
}

fn seed_logical<'a>(runs: impl Iterator<Item = (usize, &'a rtdb_format::log::proto::SearchRun)>,
    directory: Option<&TermRoutes>) -> Vec<usize> {
    match directory {
        Some(directory) => directory.iter().map(|(index, _)| index).collect(),
        None => runs.map(|(index, _)| index).collect(),
    }
}

impl SearchAccelerator {
    pub(super) async fn logical_candidates(&self, request: &ScanRequest<'_>, definition: &SearchDefinition,
        column: &str, prepared: &rtdb_query_scan::PreparedSearchQuery, work: &mut NarrowingWork) -> Result<Option<BTreeSet<Iid>>> {
        let Some(mut coverage) = logical_runs(&self.runtime, request, definition) else { return Ok(None); };
        let Some(field) = definition.columns.iter().position(|indexed| indexed == column) else { return Ok(None); };
        let query = prepared.query();
        let Some(scorer) = prepared.scorer().for_ranking() else { return Ok(None); };
        let routes = coverage.routes(&self.runtime, request, definition, field, query, &scorer).await?;
        let mut results = BTreeSet::new();
        let credit = Credit::new(request.memory);
        let mut examined = 0usize;
        if let Some(table) = request.snapshot.table_entry(&definition.table) {
            let runs = coverage.runs.iter().copied().enumerate();
            for index in seed_logical(runs, routes.as_ref()) {
                let run = coverage.runs[index];
                if request.cancellation.is_cancelled() { return Err(search_cancelled()); }
                work.logical_roots += 1;
                let scanned = async {
                    let tree = self.runtime.logical_file(request.storage, &table.slug, run, &definition.columns).await?;
                    let mut rank = TreeRanked::open(tree, field, query, &scorer, request.bounds, TreeRankOrder::Score, request.memory).await?;
                    while rank.bound().is_some() {
                        if request.cancellation.is_cancelled() { return Err(search_cancelled()); }
                        for candidate in rank.expand(request.iid_scope(), &mut examined).await? {
                            if results.insert(candidate.iid) {
                                credit.charge(size_of::<Iid>() + 32)?;
                            }
                        }
                        if examined > self.max_candidates.saturating_mul(8) || results.len() > self.max_candidates { return Ok(false); }
                    }
                    Ok::<bool, Anomaly>(true)
                }.await;
                match scanned {
                    Ok(true) => self.runtime.record_logical_run_read(),
                    Ok(false) => { work.plain_decline = Some("logical-candidate-budget"); return Ok(None); }
                    Err(error) if error.category == AnomalyCategory::Interrupted => return Err(error),
                    Err(error) => {
                        self.runtime.repairs().report_run(request.database, &definition.table, run, &error);
                        coverage.complete = false;
                        for block in run.sources() { coverage.covered.remove(&block); }
                    }
                }
            }
        }
        if !coverage.complete {
            let available = self.max_candidates.saturating_sub(results.len());
            let Some(gaps) = rtdb_query::uncovered_history_iids(request, &coverage.covered, request.iid_scope(), available).await?
                else { work.plain_decline = Some("logical-gap-budget"); return Ok(None); };
            for iid in gaps {
                if results.insert(iid) {
                    credit.charge(size_of::<Iid>() + 32)?;
                }
            }
        }
        work.plain_events += examined;
        for segment in request.snapshot.iter_segments(&definition.table) {
            let (_, covered) = self.runtime.open_live_pages(Some(request.storage), request.database, segment, column, definition.analyzer, request.cancellation)?;
            if !self.runtime.can_scan_live_gap(segment, column, covered)? { return Ok(None); }
        }
        results.extend(self.live_candidates(request, column, query)?);
        Ok((results.len() <= self.max_candidates).then_some(results))
    }
}
