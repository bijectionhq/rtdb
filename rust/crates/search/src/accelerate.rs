#[cfg(feature = "experiments")]
pub mod experiment;
mod tree;
mod point;
pub(crate) mod routing;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt};
use rtdb_budget::credit::Credit;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::object_keys::ArtefactOwner;
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_fold_persisted::inventory::TrieState;
use rtdb_plan::{BinaryOp, Expr};
use rtdb_query::{IndexAccess, IndexAsk, IndexSupport, MatchAsk, Narrowing as IndexNarrowing, RowNarrowing, ScanRequest};
use rtdb_query_scan::{IidScope, MatchAnswers, PreparedSearchQuery};
use rtdb_blob::key::ObjectKey;
use rtdb_text::Query;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, time::{EventOp, TemporalBounds}, id::{Iid, TableRef}, timestamp::Timestamp};
use rtdb_value::error::AnomalyKind;
use tokio_util::sync::CancellationToken;

use crate::{KIND, SearchDefinition, SearchFile, runtime::{Suspect, TrieFile}};

/// Narrows a scan with a `MATCH` predicate to the IIDs whose events hold the query's terms, ranks it, and answers its MATCH, from search files (fts.allium: the query plan).
pub struct SearchAccelerator {
    /// Above this many candidates the scan runs unnarrowed: reading every page costs less than resolving that many point lookups.
    pub max_candidates: usize,
    /// Above this many bytes of tries the lane should have indexed but has not, the scan uses no search file rather than build them all itself.
    pub max_unindexed_bytes: i64,
    runtime: Arc<crate::SearchRuntime>,
}

impl SearchAccelerator {
    pub fn with_runtime(runtime: Arc<crate::SearchRuntime>) -> Self { Self { max_candidates: 100_000, max_unindexed_bytes: 64 * 1024 * 1024, runtime } }

    pub fn new(stager: &'static dyn rtdb_unit_store::artefact_io::ArtefactStager) -> Self {
        Self::with_runtime(crate::SearchRuntime::new(256 << 20, stager))
    }
}

/// The column, query and analyzer of each MATCH conjunct, whether a predicate calls it or a column the scan evaluates holds it.
fn match_conjuncts<'a>(scan: &'a rtdb_plan::Scan, expression: &'a Expr, found: &mut Vec<(&'a str, &'a Expr, rtdb_text::Analyzer)>) {
    let name = |id: &rtdb_plan::ColumnId| scan.columns.iter().find(|field| field.id == *id).map(|field| field.name.as_str());
    match expression {
        Expr::Binary { op: BinaryOp::And, left, right } => { match_conjuncts(scan, left, found); match_conjuncts(scan, right, found); }
        Expr::Call { dispatch, args, .. } if dispatch.scalar_id() == rtdb_plan::ScalarId::Match && matches!(args.len(), 2 | 3) => {
            if let Some(column) = match &args[0] { Expr::Column { id, .. } => name(id), _ => None }
                && let Ok(analyzer) = rtdb_plan::call_analyzer(dispatch.scalar_id(), args)
            {
                found.push((column, &args[1], analyzer));
            }
        }
        Expr::Column { id, .. } => if let Some(evaluated) = scan.access.matches().iter().find(|evaluated| evaluated.id == *id) {
            found.push((&evaluated.column, &evaluated.query, evaluated.analyzer));
        },
        _ => {}
    }
}

/// An event can be the visible version only if its own valid and system interval reaches the query's, and its recency is past the query's earliest instant.
/// Resolution only ever narrows an event's interval, so this rules candidates out and never in.
fn may_be_visible(valid_from: i64, valid_to: i64, system_from: i64, recency: i64, bounds: TemporalBounds) -> bool {
    let (valid, system) = (bounds.valid_time, bounds.system_time);
    valid_from < valid.upper().0 && valid_to > valid.lower().0 && system_from < system.upper().0 && valid.lower().0.min(system.lower().0) < recency
}

fn optional_build_refused(error: &Anomaly) -> bool {
    error.is(AnomalyKind::ResourceExhausted)
}

#[async_trait]
impl IndexAccess for SearchAccelerator {
    fn serves(&self, ask: &IndexAsk<'_>) -> IndexSupport {
        match ask {
            IndexAsk::Match(_) | IndexAsk::Points(_) => IndexSupport::Snapshot,
            _ => IndexSupport::Unsupported,
        }
    }

    async fn narrow<'a>(&'a self, request: ScanRequest<'a>, ask: &IndexAsk<'_>) -> Result<Option<IndexNarrowing<'a>>> {
        Ok(match ask {
            IndexAsk::Match(MatchAsk::Candidates) => self.nominate(&request).await?,
            IndexAsk::Match(MatchAsk::Answers { column, query }) =>
                self.match_answers(&request, column, query).await?.map(|answers| IndexNarrowing::Rows(RowNarrowing::Match(answers))),
            IndexAsk::Points(iids) => self.point_rows(&request, iids).await?.map(|rows| IndexNarrowing::Rows(RowNarrowing::Points(rows))),
            _ => None,
        })
    }
}

impl SearchAccelerator {
    async fn nominate<'a>(&self, request: &ScanRequest<'_>) -> Result<Option<IndexNarrowing<'a>>> {
        let mut work = NarrowingWork::default();
        let candidates = self.narrow(request, Narrowing::default(), &mut work).await.and_then(|result| {
            result.map(|iids| {
                let iids = rtdb_query_scan::CandidateIids::from_set(iids, request.memory)?;
                Ok(IndexNarrowing::Candidates(iids))
            }).transpose()
        });
        match candidates {
            Err(error) if optional_build_refused(&error) => Ok(None),
            result => result,
        }
    }

    async fn point_rows(&self, request: &ScanRequest<'_>, iids: &BTreeSet<Iid>) -> Result<Option<Vec<rtdb_query::ResolvedSearchRow>>> {
        let table = &request.scan.table.name.table;
        if TableRef::retired_owned_schema(&table.schema)
            || (self.runtime.write_format() != crate::file::LOGICAL_FORMAT_VERSION
                && request.snapshot.trie_catalog().search_runs(table).next().is_none()) { return Ok(None); }
        let result = async {
            let definitions = self.runtime.definitions(request.database, request.read, request.memory,
                request.current_time, request.cancellation).await?;
            let Some(definition) = definitions.iter().find(|definition| &definition.table == table
                && !definition.columns.is_empty() && crate::lane::LogicalIndex::supports(definition)) else { return Ok(None); };
            let sources = tree::RecordedTree::select(&self.runtime, request, definition, true, true)?;
            let history = point::PackedVisibility::new(request, table, &sources, 0, true);
            history.resolve(&self.runtime, request, definition, &sources, iids).await
                .map(|result| result.map(|rows| rows.into_iter().map(|row| row.row).collect()))
        }.await;
        match result {
            Err(error) if error.category != AnomalyCategory::Interrupted => Ok(None),
            result => result,
        }
    }

    async fn match_answers(&self, request: &ScanRequest<'_>, column: &str, query: &PreparedSearchQuery) -> Result<Option<MatchAnswers>> {
        if request.storage.prepaid_metadata_budget().is_some() { return Ok(None); }
        let Some(definition) = self.definition(request, column, query.query().analyzer()).await? else { return Ok(None) };
        if tree::logical_runs(&self.runtime, request, &definition).is_some() { return Ok(None); }
        let query = query.query();
        let files = match self.trie_files(request, &definition, column, &[query], LoadSearch::Match, None).await? {
            TrieFiles::Complete(found) | TrieFiles::Partial(found) => found.files,
        };
        let mut answers = MatchAnswers::default();
        let mut sets = BTreeMap::new();
        for trie in &files {
            let set = match sets.entry(trie.identity.as_str()) {
                std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::btree_map::Entry::Vacant(entry) => {
                    match self.runtime.match_set_for_scan(request.database, trie, column, query, request.iid_scope(), request.memory) {
                        Ok(set) => entry.insert(set),
                        Err(error) if error.is(AnomalyKind::ResourceExhausted) => continue,
                        Err(error) => return Err(error),
                    }
                }
            };
            answers.insert(&trie.data, Arc::new(set.member(trie.member)?));
        }
        Ok((!answers.is_empty()).then_some(answers))
    }


}

#[derive(Clone, Copy, Default)]
struct Narrowing<'a> {
    is_oracle: bool,
    baseline: bool,
    skip_retry: bool,
    estimate_first: bool,
    omit_packs: bool,
    omit_logical: bool,
    scope: Option<IidScope<'a>>,
}

#[derive(Default)]
struct NarrowingWork {
    tried_ranking: bool,
    filter_scope: Option<usize>,
    retry_redundant: bool,
    ranked: bool,
    decline: Option<&'static str>,
    plain_decline: Option<&'static str>,
    score_evaluations: usize,
    postings_visited: usize,
    verifier_rows: usize,
    verification_rounds: usize,
    plain_events: usize,
    estimated_postings: Option<usize>,
    tree_roots: usize,
    logical_roots: usize,
    tree_expansions: usize,
    uncovered_live_rows: usize,
    retained_rank_rows: usize,
    packed_resolved: usize,
    deferred_payloads: usize,
    shared_cutoff_prunes: usize,
    tree_io: crate::file::TreeIoStats,
    tree_decline: Option<&'static str>,
}

impl SearchAccelerator {
    async fn match_definition<'a>(&self, request: &ScanRequest<'a>) -> Result<Option<(&'a str, Arc<rtdb_query_scan::PreparedSearchQuery>, SearchDefinition)>> {
        let scan = request.scan;
        let mut conjuncts = Vec::new();
        for predicate in &scan.predicates { match_conjuncts(scan, predicate, &mut conjuncts); }
        for (column, query, analyzer) in conjuncts {
            let Some(query) = request.constants.search_query(query, analyzer).await? else { continue; };
            if let Some(definition) = self.definition(request, column, query.query().analyzer()).await? {
                return Ok(Some((column, query, definition)));
            }
        }
        Ok(None)
    }

    async fn narrow(&self, request: &ScanRequest<'_>, options: Narrowing<'_>, work: &mut NarrowingWork) -> Result<Option<BTreeSet<Iid>>> {
        let Some((column, prepared, definition)) = self.match_definition(request).await? else { return Ok(None); };
        let query = prepared.query();
        if query.terms().is_empty() { return Ok(Some(BTreeSet::new())); }
        if options.is_oracle { return Ok(None); }
        if let Some(scope) = options.scope {
            return Ok(Some(scope.iter().collect()));
        }
        if !options.omit_packs && !options.omit_logical && let Some(found) = self.logical_candidates(request, &definition, column, &prepared, work).await? {
            return Ok(Some(found));
        }
        let TrieFiles::Complete(Found { files, skipped }) = self.trie_files(request, &definition, column, &[query], LoadSearch::Match, None).await? else {
            work.plain_decline = Some("coverage");
            return Ok(None);
        };
        let cutter = Cutter::new(&files, &skipped, request);
        let Some(mut candidates) = file_candidates(&cutter, column, query, self.max_candidates, &mut work.plain_events)? else {
            work.plain_decline = Some("candidate-budget");
            return Ok(None);
        };
        candidates.extend(self.live_candidates(request, column, query)?);
        if candidates.len() > self.max_candidates { work.plain_decline = Some("candidate-budget"); return Ok(None); }
        Ok(Some(candidates))
    }
}

/// A partition's search files with complete or partial coverage of the live tries which can hold visible rows.
enum TrieFiles { Complete(Found), Partial(Found) }

/// A partition's search files, and the recorded tries left unopened because no lifespan section of theirs meets the bounds.
struct Found { files: Vec<TrieFile>, skipped: Vec<rtdb_columnar::object_keys::TrieKey> }

/// Whether the scan's other sources leave a file's document visible in the query's bounds, and whether that is exact.
enum Judged { Hidden, Visible { exact: bool } }

/// Cuts a file's documents by the events of the same entity in the partition's other tries and its live segments (fts.allium: CutByLaterEvents).
/// A trie left unopened may still hold an event that cuts, a delete say, so a document whose entity it covers is no longer exact.
struct Cutter<'a> {
    files: &'a [TrieFile],
    skipped: &'a [rtdb_columnar::object_keys::TrieKey],
    segments: Vec<&'a Arc<rtdb_fold_persisted::live::LiveTable>>,
    /// The read's erases of the table: a document's versions they erase are no version of it.
    erased: Option<&'a rtdb_fold_core::erasure::ErasedIids>,
    bounds: TemporalBounds,
    memory: &'a Arc<MemoryBudget>,
    cancellation: &'a CancellationToken,
}

impl<'a> Cutter<'a> {
    fn new(files: &'a [TrieFile], skipped: &'a [rtdb_columnar::object_keys::TrieKey], request: &'a ScanRequest<'_>) -> Self {
        let table = &request.scan.table.name.table;
        Self { files, skipped, segments: request.snapshot.iter_segments(table).collect(),
            erased: request.snapshot.lineage_erasures().table(table), bounds: request.bounds, memory: request.memory, cancellation: request.cancellation }
    }

    fn judge(&self, own: usize, doc: crate::DocMatch) -> Result<Judged> {
        let own = &self.files[own];
        // A rectangle carries no event ordinal, so one at its erase's own system time is kept: it may be a put ordered
        // after the erase, which re-inserts the entity, and the scan's masks decide it by ordinal.
        let mark = self.erased.and_then(|erased| erased.mark(Iid(doc.iid)));
        let erased = |rectangle: &[i64; 4]| mark.is_some_and(|mark| rectangle[2] < mark.time.0);
        let mut tied = mark.is_some_and(|mark| own.file.rectangles(doc.doc).any(|rectangle| rectangle[2] == mark.time.0));
        let mut rectangles = RectangleScratch::new(self.memory, own.file.rectangles(doc.doc).filter(|rectangle| !erased(rectangle)))?;
        for other in self.files {
            if other.identity == own.identity || !covers(other.trie.part(), &doc.iid) { continue; }
            tied |= rectangles.cut(other.file.event_rows(&doc.iid), self.cancellation)?;
        }
        for segment in &self.segments {
            let events = segment.iid_headers(Iid(doc.iid))?.map(|event| Ok(crate::file::KeyedEvent::from(event)));
            tied |= rectangles.cut(events, self.cancellation)?;
        }
        if !rectangles.current.iter().any(|rectangle| crate::file::meets(*rectangle, self.bounds)) { return Ok(Judged::Hidden); }
        Ok(Judged::Visible { exact: !tied && !self.skipped.iter().any(|trie| covers(trie.part(), &doc.iid)) })
    }
}

/// Whether a trie's IID path covers an entity: its part is the entity's leading base-four digits.
fn covers(part: &[u8], iid: &[u8; 16]) -> bool {
    part.iter().enumerate().all(|(depth, digit)| (iid[depth / 4] >> (6 - 2 * (depth % 4))) & 3 == *digit)
}

struct RectangleScratch {
    current: Vec<[i64; 4]>,
    kept: Vec<[i64; 4]>,
    charge: Arc<MemoryReservation>,
}

impl RectangleScratch {
    fn new(memory: &Arc<MemoryBudget>, rectangles: impl Iterator<Item = [i64; 4]>) -> Result<Self> {
        let mut scratch = Self { current: Vec::new(), kept: Vec::new(), charge: memory.reserve(0)? };
        for rectangle in rectangles {
            push_accounted(&mut scratch.current, rectangle, 0, &mut scratch.charge)?;
        }
        Ok(scratch)
    }

    fn cut(&mut self, events: impl IntoIterator<Item = Result<crate::file::KeyedEvent>>, cancellation: &CancellationToken) -> Result<bool> {
        let mut tied = false;
        for event in events {
            if cancellation.is_cancelled() { return Err(search_cancelled()); }
            let event = event?;
            let current_bytes = self.current.capacity() * size_of::<[i64; 4]>();
            for &rectangle in &self.current {
                tied |= event.system_from == rectangle[2];
                for kept in rtdb_fold_core::temporal::cut_rectangle(rectangle, event.valid_from, event.valid_to,
                    event.system_from, event.op == EventOp::Erase).into_iter().flatten() {
                    push_accounted(&mut self.kept, kept, current_bytes, &mut self.charge)?;
                }
            }
            self.current.clear();
            std::mem::swap(&mut self.current, &mut self.kept);
        }
        Ok(tied)
    }
}

fn push_accounted<T>(values: &mut Vec<T>, value: T, other_bytes: usize, charge: &mut Arc<MemoryReservation>) -> Result<()> {
    if values.len() == values.capacity() {
        let next = values.capacity().saturating_mul(2).max(8);
        let bytes = other_bytes.saturating_add(next.saturating_add(values.capacity()).saturating_mul(size_of::<T>()));
        let charge = Arc::get_mut(charge).expect("exclusive work reservation");
        charge.grow_to(bytes.max(charge.bytes()))?;
        values.try_reserve_exact(next - values.len()).map_err(|error| Anomaly::fault("rtdb.search/workspace", error.to_string()))?;
        charge.shrink_to(other_bytes.saturating_add(values.capacity().saturating_mul(size_of::<T>())))?;
    }
    values.push(value);
    Ok(())
}

impl SearchAccelerator {
    /// The definition in force whose files hold `column` under the query's analyzer; a column indexed only under another analyzer is scanned.
    async fn definition(&self, request: &ScanRequest<'_>, column: &str, analyzer: rtdb_text::Analyzer) -> Result<Option<SearchDefinition>> {
        let definitions = self.runtime.definitions(request.database, request.read, request.memory, request.current_time, request.cancellation).await?;
        let table = &request.scan.table.name.table;
        Ok(definitions.iter().find(|definition| definition.serves(table, column, analyzer)).cloned())
    }

    /// Where a trie's recorded search file is, if it has one: its key, the trie or partition group it was built over, and which member of it the trie is.
    fn recorded_key(snapshot: &Snapshot, table: &rtdb_value::id::TableRef, trie: &rtdb_fold_persisted::inventory::CatalogTrie,
        definition: &SearchDefinition, prefer_paged: bool) -> Result<Option<Recorded>> {
        let Some(entry) = snapshot.table_entry(table) else { return Ok(None) };
        let formats = [crate::file::PACKED_FORMAT_VERSION, crate::file::TREE_FORMAT_VERSION, crate::file::FORMAT_VERSION];
        let Some((format, record)) = prefer_paged.then_some(crate::file::FORMAT_VERSION).into_iter().chain(formats).find_map(|format| {
            trie.artefact(KIND, &definition.artefact_id_for(format), definition.version).map(|record| (format, record))
        }) else { return Ok(None) };
        let owner = rtdb_format::artefact_keys::artefact_owner(&trie.key, record)?;
        let member = owner.tries().iter().position(|key| key == &trie.key)
            .ok_or_else(|| Anomaly::fault("rtdb.search/artefact-owner", "Search artefact does not contain its recorded trie"))? as u32;
        let stats = record.stats.as_deref().and_then(crate::file::CatalogStatsReader::open);
        let locator = stats.as_ref().and_then(crate::file::CatalogStatsReader::footer_locator)
            .filter(|locator| i64::try_from(locator.length).ok() == record.file_size);
        let tree = stats.as_ref().and_then(crate::file::CatalogStatsReader::tree_locator)
            .filter(|locator| locator.format() == format && i64::try_from(locator.length).ok() == record.file_size);
        let sections = stats.and_then(crate::file::CatalogStatsReader::sections);
        Ok(Some(Recorded {
            key: ObjectKey::new(rtdb_format::artefact_keys::recorded_artefact_key(&entry.slug, &trie.key, record)?)?,
            artefact_id: record.artefact_id(), owner, member, format, locator, tree, sections,
        }))
    }

    async fn open_recorded(runtime: &crate::SearchRuntime, database: &str, storage: &Arc<rtdb_unit_store::cache::BufferPool>,
        source: RecordedSearch<'_>, column: &str, queries: &[&Query], load: LoadSearch,
    ) -> std::result::Result<Arc<SearchFile>, crate::runtime::FileError> {
        let RecordedSearch { recorded, definition, identity } = source;
        if recorded.format >= crate::file::TREE_FORMAT_VERSION {
            use crate::runtime::FileError;
            let locator = recorded.tree.as_ref().ok_or_else(|| FileError::Corrupt(
                crate::runtime::corrupt_file("Recorded search tree has no matching root locator")))?;
            let field = definition.columns.iter().position(|indexed| indexed == column).ok_or_else(|| FileError::Corrupt(
                crate::runtime::corrupt_file("Recorded search definition omits its indexed column")))?;
            let spec = crate::file::TreeFileSpec { locator, columns: &definition.columns, identity, version: definition.version };
            return Box::pin(runtime.exact_tree(storage, &recorded.key, spec, field, queries, load.needs_all_runs())).await;
        }
        runtime.file_with_locator(database, storage, &recorded.key, &definition.columns, recorded.locator.as_ref()).await
    }

    /// A trie's recorded search file, or `None` where it cannot be read; one that is missing or corrupt is reported to the lane.
    async fn recorded(
        &self, request: &ScanRequest<'_>, recorded: &Recorded, definition: &SearchDefinition,
        column: &str, queries: &[&Query], load: LoadSearch,
    ) -> Result<Option<Arc<SearchFile>>> {
        let table = &request.scan.table.name.table;
        let Some(entry) = request.snapshot.table_entry(table) else { return Ok(None); };
        let identity = crate::file::artefact_identity(entry.slug.as_str(), &recorded.owner, &recorded.artefact_id, definition.version);
        let source = RecordedSearch { recorded, definition, identity: &identity };
        let opened = request.cancellation.run_until_cancelled(Box::pin(Self::open_recorded(
            &self.runtime, request.database, request.storage, source, column, queries, load,
        ))).await.ok_or_else(search_cancelled)?;
        let error = match opened {
            Ok(file) if file.matches_artefact(&identity, definition.version) => {
                match file.prepare_terms(column, queries).await.and_then(|()| file.check_terms(column, queries)) {
                    Ok(()) => return Ok(Some(file)),
                    Err(error) => crate::runtime::FileError::from_anomaly(error).needs_repair(),
                }
            }
            Ok(_) => true,
            Err(error) => error.needs_repair(),
        };
        if error {
            self.runtime.repairs().report(Suspect {
                database: request.database.to_string(), table: table.clone(), owner: recorded.owner.clone(),
                artefact_id: recorded.artefact_id.clone(), version: definition.version,
            });
        }
        Ok(None)
    }

    /// The search files of the partition's live tries that can hold a visible event: every such trie's, its recorded one or one this node builds from its data file, unless the tries the lane should have indexed but has not exceed max_unindexed_bytes.
    /// The lane never indexes level 0, the partial level-1 current trie, or history for a definition that excludes it, so those do not count.
    async fn trie_files(
        &self, request: &ScanRequest<'_>, definition: &SearchDefinition, column: &str, queries: &[&Query], load: LoadSearch, exclude: Option<&BTreeSet<rtdb_columnar::object_keys::TrieKey>>,
    ) -> Result<TrieFiles> {
        let snapshot = request.snapshot;
        let bounds = request.bounds;
        let table = &request.scan.table.name.table;
        let Some(entry) = snapshot.table_entry(table) else { return Ok(TrieFiles::Complete(Found { files: Vec::new(), skipped: Vec::new() })) };
        let mut skipped = Vec::new();
        let mut files = Vec::new();
        let mut loads = BTreeMap::new();
        let mut selected = Vec::new();
        let mut unbuilt = Vec::new();
        let mut unindexed = 0i64;
        let earliest = bounds.valid_time.lower().0.min(bounds.system_time.lower().0);
        let visible = |trie: &&rtdb_fold_persisted::inventory::CatalogTrie| trie.key.recency().is_none_or(|date| date.epoch_day().saturating_mul(86_400_000_000) > earliest);
        for trie in snapshot.trie_catalog().current_tries(table).into_iter().filter(|trie| trie.state == TrieState::Live).filter(visible) {
            if exclude.is_some_and(|keys| keys.contains(&trie.key)) { continue; }
            let recorded = Self::recorded_key(snapshot, table, trie, definition, false)?;
            if recorded.as_ref().and_then(|recorded| recorded.sections.as_ref())
                .is_some_and(|sections| !sections.iter().any(|section| section.meets(bounds))) {
                skipped.push(trie.key.clone());
                continue;
            }
            let data = trie.data_key(&entry.slug)?;
            let published = recorded.map(|recorded| {
                let published = (recorded.key.clone(), recorded.member);
                loads.entry(recorded.key.clone()).or_insert(recorded);
                published
            });
            selected.push((trie, data, published));
        }
        let opened: BTreeMap<_, _> = futures::stream::iter(loads.into_values()).map(|recorded| async move {
            let file = self.recorded(request, &recorded, definition, column, queries, load).await?;
            Ok::<_, Anomaly>((recorded.key, file))
        }).buffer_unordered(8).try_collect().await?;
        for (trie, data, published) in selected {
            if let Some((key, member)) = published
                && let Some(file) = opened.get(&key).and_then(Option::as_ref) {
                files.push(TrieFile { trie: trie.key.clone(), data, identity: key.as_str().to_string(), file: Arc::clone(file), member });
                continue;
            }
            let by_policy = trie.key.level() == 0 || (trie.key.level() == 1 && trie.key.recency().is_none() && trie.data_file_size < snapshot.trie_catalog().file_size_target())
                || (!definition.history && trie.key.recency().is_some());
            if !by_policy { unindexed = unindexed.saturating_add(trie.data_file_size); }
            unbuilt.push((trie.key.clone(), data));
        }
        if unindexed > self.max_unindexed_bytes { return Ok(TrieFiles::Partial(Found { files, skipped })); }
        for (trie, data) in unbuilt {
            let build = crate::runtime::SearchBuild { trie: &trie, data: &data, columns: &definition.columns, analyzer: definition.analyzer };
            match self.runtime.try_built(request.database, request.storage, build, request.memory, request.cancellation).await? {
                Some(file) => files.push(file),
                None => return Ok(TrieFiles::Partial(Found { files, skipped })),
            }
        }
        Ok(TrieFiles::Complete(Found { files, skipped }))
    }

    fn live_candidates(&self, request: &ScanRequest<'_>, column: &str, query: &Query) -> Result<BTreeSet<Iid>> {
        let mut candidates = BTreeSet::new();
        for segment in request.snapshot.iter_segments(&request.scan.table.name.table) {
            let matching = crate::runtime::LiveMatchQuery {
                snapshot: Some(request.snapshot), storage: Some(request.storage), database: request.database, segment, column, query, phrases: true,
            };
            let complete = self.runtime.visit_live_matches_at(matching, request.cancellation, |row, _| {
                let header = segment.header(row)?;
                if may_be_visible(header.valid_time.lower().0, header.valid_time.upper().0, header.system_from.0, Timestamp::MAX.0, request.bounds) {
                    candidates.insert(header.iid);
                }
                Ok(candidates.len() <= self.max_candidates)
            })?;
            if !complete { break; }
        }
        Ok(candidates)
    }
}

struct RecordedSearch<'a> {
    recorded: &'a Recorded,
    definition: &'a SearchDefinition,
    identity: &'a str,
}

/// Where a trie's recorded search file is, and which of its members the trie is.
struct Recorded {
    key: ObjectKey,
    owner: ArtefactOwner,
    member: u32,
    artefact_id: rtdb_columnar::object_keys::ArtefactId,
    format: i32,
    locator: Option<crate::file::FooterLocator>,
    tree: Option<crate::file::TreeLocator>,
    sections: Option<Vec<crate::file::Section>>,
}

#[derive(Clone, Copy)]
enum LoadSearch {
    Match,
    Owned,
    #[cfg(feature = "experiments")]
    Experiment,
}

impl LoadSearch {
    fn needs_all_runs(self) -> bool {
        match self {
            Self::Owned => true,
            #[cfg(feature = "experiments")]
            Self::Experiment => true,
            Self::Match => false,
        }
    }
}

/// A shared file's selected members and their positions in the scan's trie list.
struct FileMembers<F> { file: F, members: BTreeMap<u32, usize> }

fn by_file(files: &[TrieFile]) -> impl Iterator<Item = FileMembers<&Arc<SearchFile>>> {
    let mut grouped = BTreeMap::new();
    for (index, trie) in files.iter().enumerate() {
        let selected = grouped.entry(trie.identity.as_str()).or_insert_with(|| FileMembers { file: &trie.file, members: BTreeMap::new() });
        selected.members.insert(trie.member, index);
    }
    grouped.into_values()
}

fn file_candidates(cutter: &Cutter<'_>, column: &str, query: &Query, max_candidates: usize, events: &mut usize) -> Result<Option<BTreeSet<Iid>>> {
    let mut candidates = BTreeSet::new();
    for selected in by_file(cutter.files) {
        let docs = selected.file.matched_runs(column, query, cutter.bounds)?;
        if cfg!(feature = "experiments") { *events = events.saturating_add(docs.len()); }
        for doc in docs.iter() {
            let Some(&own) = selected.members.get(&doc.member) else { continue };
            if !matches!(cutter.judge(own, doc)?, Judged::Hidden) { candidates.insert(Iid(doc.iid)); }
        }
        if candidates.len() > max_candidates { return Ok(None); }
    }
    Ok(Some(candidates))
}

pub(crate) fn search_cancelled() -> Anomaly {
    Anomaly::new(AnomalyCategory::Interrupted, "rtdb.search/cancelled", "Search query cancelled")
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::time::Interval;

    fn at(valid: i64, system: i64) -> TemporalBounds {
        TemporalBounds { valid_time: Interval::new(Timestamp(valid), Timestamp(valid + 1)).unwrap(), system_time: Interval::new(Timestamp(system), Timestamp(system + 1)).unwrap() }
    }

    #[tokio::test]
    async fn shared_search_uses_only_the_selected_members_for_candidates() {
        use crate::file::write_group_search_file;

        let columns = vec!["body".to_string()];
        let row = |id: u8, body: &str| crate::SearchRow {
            position: None,
            identity: None, iid: [id; 16], system_from: 0, valid_from: 0, valid_to: i64::MAX,
            op: rtdb_value::time::EventOp::Put, values: vec![Some(rtdb_text::Analyzer::Simple.tokens(body))],
        };
        let mut bytes = Vec::new();
        let members = [vec![Ok(vec![row(1, "overdue invoice")])], vec![Ok(vec![row(64, "overdue")])], Vec::new(), Vec::new()];
        write_group_search_file(&columns, members, "group", None, &mut bytes).unwrap();
        let file = Arc::new(SearchFile::open(bytes, &columns).unwrap());
        let trie = |member: u32| TrieFile {
            trie: format!("l02-rc-p{member}-b00").parse().unwrap(),
            data: ObjectKey::new(format!("tables/docs/data/l02-rc-p{member}-b00.arrow")).unwrap(),
            identity: "group".into(), file: Arc::clone(&file), member,
        };
        let bounds = at(0, 0);
        let query = Query::parse("overdue");
        let files = [trie(1)];
        let memory = MemoryBudget::new(1 << 20);
        let cancellation = CancellationToken::new();
        let cutter = Cutter { files: &files, skipped: &[], segments: Vec::new(), erased: None, bounds,
            memory: &memory, cancellation: &cancellation };
        let iids = file_candidates(&cutter, "body", &query, 1, &mut 0).unwrap().unwrap();
        assert_eq!(iids, BTreeSet::from([Iid([64; 16])]));
        assert_eq!(by_file(&[trie(0), trie(1)]).count(), 1);
    }



    #[test]
    fn an_event_stays_a_candidate_exactly_when_its_own_intervals_reach_the_query() {
        assert!(may_be_visible(10, 20, 5, i64::MAX, at(10, 5)), "an event created at the queried system instant is visible then");
        assert!(may_be_visible(10, 20, 5, i64::MAX, at(19, 100)));
        assert!(!may_be_visible(10, 20, 5, i64::MAX, at(20, 100)), "valid-to is exclusive");
        assert!(!may_be_visible(10, 20, 5, i64::MAX, at(9, 100)));
        assert!(!may_be_visible(10, 20, 6, i64::MAX, at(10, 5)), "an event recorded after the queried system time is not yet known");
        assert!(!may_be_visible(10, 100, 5, 30, at(35, 40)), "superseded by its recency before both of the query's instants");
        assert!(may_be_visible(10, 100, 5, 30, at(29, 40)), "the earlier of the two instants decides, as the scan prunes a page");
        assert!(may_be_visible(10, 100, 5, 30, at(35, 29)));
    }

    fn event(system_from: i64, valid_from: i64, valid_to: i64, op: rtdb_value::time::EventOp) -> crate::file::KeyedEvent { crate::file::KeyedEvent { position: None, system_from, valid_from, valid_to, op } }

    #[test]
    fn an_intervening_write_in_another_file_does_not_hide_the_later_match() {
        let columns = ["body".to_string()];
        let iid = [1; 16];
        let row = |system_from, valid_to, text: &str| crate::SearchRow {
            position: None,
            identity: None, iid, system_from, valid_from: 0, valid_to, op: rtdb_value::time::EventOp::Put,
            values: vec![Some(rtdb_text::Analyzer::Simple.tokens(text))],
        };
        let trie = |key: &str, rows: &[crate::SearchRow]| {
            let bytes = crate::build_search_file(&columns, rows, key).unwrap();
            TrieFile {
                trie: key.parse().unwrap(),
                data: ObjectKey::new(format!("tables/docs/data/{key}.arrow")).unwrap(),
                identity: key.to_string(),
                file: Arc::new(SearchFile::open(bytes, &columns).unwrap()),
                member: 0,
            }
        };
        let files = [
            trie("l01-r20200101-b00", &[row(30, 10, "apple"), row(10, 10, "apple")]),
            trie("l01-rc-b00", &[row(20, i64::MAX, "pear")]),
        ];
        let query = Query::parse("apple");
        let memory = MemoryBudget::new(1 << 20);
        let cancellation = CancellationToken::new();
        for (system, expected) in [(15, true), (25, false), (35, true)] {
            let cutter = Cutter {
                files: &files, skipped: &[], segments: Vec::new(), erased: None,
                bounds: at(5, system), memory: &memory, cancellation: &cancellation,
            };
            let candidates = file_candidates(&cutter, "body", &query, 1, &mut 0).unwrap().unwrap();
            assert_eq!(candidates.contains(&Iid(iid)), expected, "at system time {system}");
        }
    }

    #[test]
    fn a_later_event_takes_its_valid_interval_from_its_system_time_on_and_an_erase_takes_everything() {
        use rtdb_value::time::EventOp::{Delete, Erase, Put};
        let whole = [0, 100, 10, i64::MAX];
        let memory = MemoryBudget::new(1 << 20);
        let cancellation = CancellationToken::new();
        let cut = |rectangles: &mut Vec<_>, events: Vec<_>| {
            let mut scratch = RectangleScratch::new(&memory, rectangles.drain(..)).unwrap();
            let tied = scratch.cut(events.into_iter().map(Ok), &cancellation).unwrap();
            *rectangles = scratch.current;
            tied
        };
        let mut rectangles = vec![whole];
        assert!(!cut(&mut rectangles, vec![event(20, 30, 60, Put)]));
        rectangles.sort_unstable();
        assert_eq!(rectangles, [[0, 30, 10, i64::MAX], [30, 60, 10, 20], [60, 100, 10, i64::MAX]]);
        let mut rectangles = vec![whole];
        cut(&mut rectangles, vec![event(5, 0, 100, Put), event(10, 0, 100, Delete)]);
        assert_eq!(rectangles, [whole], "an earlier event, or one at the same instant, takes nothing");
        assert!(cut(&mut vec![whole], vec![event(10, 0, 100, Put)]), "the same instant is a tie the scan breaks");
        let mut rectangles = vec![whole];
        cut(&mut rectangles, vec![event(40, 50, 50, Delete)]);
        assert_eq!(rectangles, [whole], "an empty valid interval takes nothing");
        let mut rectangles = vec![whole, [0, 5, 1, 3], [0, 5, 40, 50]];
        cut(&mut rectangles, vec![event(30, 0, 1, Erase)]);
        assert_eq!(rectangles, [[0, 5, 40, 50]], "an erase also removes versions superseded before it");
    }

    #[test]
    fn a_trie_covers_the_entities_whose_leading_digits_are_its_part() {
        let iid = [0b0110_1100; 16];
        assert!(covers(&[], &iid));
        assert!(covers(&[1, 2, 3, 0, 1], &iid));
        assert!(!covers(&[1, 3], &iid));
    }
}
