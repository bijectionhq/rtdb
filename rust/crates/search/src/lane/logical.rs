use std::{cell::RefCell, collections::{BTreeMap, BTreeSet}, fs::File, io::BufWriter, path::Path, sync::Arc};

use arrow_array::Array;
use rtdb_format::term_directory;
use rtdb_format::log::proto::{SourceReceipt, TermDirectoryRoot};
use rtdb_index::cow_pages::ObjectPageStore;
use rtdb_format::{Retirement, entity_history::forward_owner, keys::{ArtefactId, TableSlug, TrieKey}, log::proto::{ArtefactRecord, SearchRun, SearchRunChange}};
use rtdb_index::{PartitionValue, Snapshot, StagedDerived, TrieCatalog, catalog::Decision};
use rtdb_index::table_history::{HistoryCoverage, HistoryRead, HistoryRow};
use rtdb_index::artefact::{ArtefactDefinition, ArtefactPublisher, SnapshotSource};
use rtdb_index::input::download;
use rtdb_storage::{HeldView, IoRegion, ObjectKey};
use rtdb_types::{kernel::{ObjectName, Pos}, AnomalyCategory, EventHeader, EventOp, Iid, Interval, Result, TableRef, Timestamp};
use rtdb_types::AnomalyKind;
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use crate::{SearchDefinition, file::{BuildMode, EncodedTreeLocator, FileDigestWriter, FileSpec, IndexedRow, LOGICAL_FORMAT_VERSION, LogicalDocument, SearchPage, SearchPosition, search_position, TextRevision, write_group_as}};
use super::{ArrowSearchPage, PageRows, SearchBuilder, fault, indexing_allowance, open_search_input};
use super::forward::{ForwardFile, ForwardOutput};
use crate::term_directory::{TermEdits, TermSummaries};

type Erases = BTreeMap<Iid, SearchPosition>;
type RunPair = [[u8; 32]; 2];
type UnmergeablePair = (RunPair, LogicalIndex);

const MAX_UNMERGEABLE_PAIRS: usize = 1024;

#[derive(Default)]
pub(super) struct UnmergeablePairs {
    earlier: BTreeSet<UnmergeablePair>,
    most_recent: Option<UnmergeablePair>,
}

impl UnmergeablePairs {
    fn touch(&mut self, index: &LogicalIndex, pair: RunPair) -> bool {
        let key = (pair, index.clone());
        if self.most_recent.as_ref() == Some(&key) { return true; }
        let Some(remembered) = self.earlier.take(&key) else { return false; };
        self.remember(remembered);
        true
    }

    fn insert(&mut self, index: &LogicalIndex, pair: RunPair) {
        let key = (pair, index.clone());
        if self.most_recent.as_ref() == Some(&key) { return; }
        self.earlier.remove(&key);
        self.remember(key);
    }

    fn remember(&mut self, key: UnmergeablePair) {
        if let Some(previous) = self.most_recent.replace(key)
            && self.earlier.len() < MAX_UNMERGEABLE_PAIRS - 1 {
            self.earlier.insert(previous);
        }
    }

    pub(super) fn retain_active(&mut self, catalog: &TrieCatalog) {
        let active = |(pair, index): &UnmergeablePair| pair.iter().all(|digest| {
            catalog.active_search_run(&index.table, digest).is_some_and(|run| index.owns(run))
        });
        self.earlier.retain(active);
        self.most_recent = self.most_recent.take().filter(active);
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.earlier.len() + usize::from(self.most_recent.is_some())
    }
}

/// A logical run's file, written to local disk and not yet stored.
struct RunFile {
    _dir: tempfile::TempDir,
    path: std::path::PathBuf,
}

struct PreparedLogicalRun {
    run: SearchRun,
    summaries: TermSummaries,
    file: RunFile,
}

/// A run's catalog change, and the file it publishes.
struct PreparedChange {
    change: SearchRunChange,
    file: RunFile,
}

enum DirectoryUpdate<'a> {
    Adopt { run: &'a SearchRun, summaries: &'a TermSummaries, replaces: &'a [Vec<u8>] },
    Rebuild,
}

#[derive(Default)]
struct RunContents {
    documents: Vec<LogicalDocument>,
    erases: Erases,
}

fn extend_erases(erases: &mut Erases, other: Erases) {
    for (iid, position) in other {
        erases.entry(iid).and_modify(|old| *old = (*old).max(position)).or_insert(position);
    }
}

fn scrub_documents(documents: &mut Vec<LogicalDocument>, erases: &Erases) -> bool {
    let before = documents.len();
    documents.retain(|document| erases.get(&document.iid).is_none_or(|erase| document.position >= *erase));
    documents.len() < before
}

fn keep_merge_document(
    documents: &mut BTreeMap<(Iid, usize, TextRevision), LogicalDocument>, erases: &Erases, document: LogicalDocument,
) -> Result<Option<(Iid, usize, TextRevision)>> {
    use std::collections::btree_map::Entry;

    if erases.get(&document.iid).is_some_and(|erase| document.position < *erase) {
        return Ok(None);
    }
    let key = (document.iid, document.field, document.revision);
    match documents.entry(key) {
        Entry::Vacant(entry) => { entry.insert(document); },
        Entry::Occupied(mut entry) => {
            let prior = entry.get();
            require_matching_revision(prior, &document)?;
            if document.position <= prior.position { return Ok(None); }
            entry.insert(document);
        },
    }
    Ok(Some(key))
}

fn keep_merge_page(
    documents: &mut BTreeMap<(Iid, usize, TextRevision), LogicalDocument>, erases: &Erases,
    page: &mut dyn ExactSizeIterator<Item = Result<LogicalDocument>>,
    cancellation: &CancellationToken,
) -> Result<()> {
    let token_bytes = |doc: &LogicalDocument| {
        let offsets = doc.tokens.value_offsets();
        (offsets[doc.tokens.len()] - offsets[0]) as usize + doc.tokens.len() * size_of::<i32>()
    };
    let mut page_bytes = 0usize;
    let mut selected = Vec::with_capacity(page.len());
    for document in page {
        let document = document?;
        if cancellation.is_cancelled() { return Err(crate::accelerate::search_cancelled()); }
        page_bytes = page_bytes.saturating_add(token_bytes(&document));
        if let Some(key) = keep_merge_document(documents, erases, document)? { selected.push(key); }
    }
    selected.sort_unstable();
    selected.dedup();
    let retained = selected.iter().map(|key| token_bytes(&documents[key])).sum::<usize>();
    // A sparse winner must not pin the token buffer for all discarded rows.
    if retained.saturating_mul(2) < page_bytes {
        for key in selected {
            let document = documents.get_mut(&key).expect("admitted revision");
            document.tokens = document.tokens.iter().collect();
        }
    }
    Ok(())
}

fn require_matching_revision(left: &LogicalDocument, right: &LogicalDocument) -> Result<()> {
    if left.tokens != right.tokens || left.sql_id != right.sql_id {
        return Err(fault("A logical text revision has conflicting witnesses"));
    }
    Ok(())
}

fn needs_order_replay(run: &SearchRun) -> bool { run.allocation.is_none() && run.has_erases() }

fn revision_hasher(analyzer: rtdb_text::Analyzer) -> Sha256 {
    let mut digest = Sha256::new();
    digest.update(b"rtdb/search/token-revision");
    digest.update(rtdb_text::ANALYZER_VERSION.to_le_bytes());
    hash_term(&mut digest, analyzer.name());
    digest
}

fn hash_term(digest: &mut Sha256, term: &str) {
    digest.update((term.len() as u64).to_le_bytes());
    digest.update(term.as_bytes());
}

pub(crate) fn text_revision(analyzer: rtdb_text::Analyzer, value: &str) -> TextRevision {
    let mut digest = revision_hasher(analyzer);
    analyzer.visit_tokens(value, |term| hash_term(&mut digest, term));
    digest.finalize().into()
}

/// The revision of `tokens` that `analyzer` produced.
pub(super) fn revision_of(analyzer: rtdb_text::Analyzer, tokens: &arrow_array::StringArray) -> TextRevision {
    let mut digest = revision_hasher(analyzer);
    for term in tokens.iter().flatten() { hash_term(&mut digest, term); }
    digest.finalize().into()
}

pub(crate) fn history_id(definition: &SearchDefinition) -> ArtefactId {
    definition.artefact_id_for(LOGICAL_FORMAT_VERSION).suffixed("h")
}

pub(crate) fn run_identity(slug: &TableSlug, definition: &ArtefactId, version: i64, blocks: &[i64], rebuild: i64, allocation: &[u8]) -> String {
    let base = format!("logical-search/{slug}/{definition}/{version}/{blocks:?}/{rebuild}", slug = slug.as_str());
    if allocation.is_empty() { base } else { format!("{base}/{allocation:02x?}") }
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct LogicalIndex {
    table: TableRef,
    id: ArtefactId,
    version: i64,
    analyzer: rtdb_text::Analyzer,
}

impl LogicalIndex {
    pub fn supports(definition: &SearchDefinition) -> bool {
        definition.history && !TableRef::retired_owned_schema(&definition.table.schema)
    }

    fn of(definition: &SearchDefinition) -> Self {
        Self { table: definition.table.clone(), id: definition.artefact_id_for(LOGICAL_FORMAT_VERSION), version: definition.version,
            analyzer: definition.analyzer }
    }

    pub fn from_history(definition: &ArtefactDefinition, analyzer: rtdb_text::Analyzer) -> Self {
        Self { table: definition.table.clone(), id: ArtefactId::new(definition.id.ordinal, definition.id.encoding.trim_end_matches('w')), version: definition.version, analyzer }
    }

    fn owns(&self, run: &SearchRun) -> bool {
        run.names(&self.id) && run.definition_version() == self.version
    }

    fn records<'a>(&self, snapshot: &'a Snapshot) -> Vec<&'a SearchRun> {
        snapshot.trie_catalog().search_runs(&self.table).filter(|run| self.owns(run)).collect()
    }

    fn term_directory<'a>(&self, snapshot: &'a Snapshot) -> Option<&'a TermDirectoryRoot> {
        snapshot.trie_catalog().term_directory(&self.table, &self.id, self.version)
    }
}

pub(super) fn posting_position(header: EventHeader, origin: Option<rtdb_types::EventOrigin>, page_row: usize) -> Result<u32> {
    if header.commit_position != 0 { return Ok(header.commit_position); }
    match origin {
        Some(origin) => u32::try_from(origin.ordinal()).map_err(fault),
        None => Ok(u32::MAX - u32::try_from(page_row).map_err(fault)?),
    }
}

fn record_source(batch: &rtdb_format::data::EventBatch, columns: &[String], analyzer: rtdb_text::Analyzer, include_documents: bool,
    contents: &mut RunContents, charge: &mut Arc<rtdb_types::MemoryReservation>, cancellation: &CancellationToken) -> Result<()> {
    for row in 0..batch.len() {
        record_history_row(HistoryRow::Stored { batch, row }, columns, analyzer, include_documents, contents, charge, cancellation)?;
    }
    Ok(())
}

fn record_history_row(source: HistoryRow<'_>, columns: &[String], analyzer: rtdb_text::Analyzer, include_documents: bool, contents: &mut RunContents,
    charge: &mut Arc<rtdb_types::MemoryReservation>, cancellation: &CancellationToken) -> Result<()> {
    if cancellation.is_cancelled() { return Err(crate::accelerate::search_cancelled()); }
    let (mut header, origin, row) = match source {
        HistoryRow::Stored { batch, row } => (batch.header(row)?, batch.origin(row)?, row),
        HistoryRow::Header { header, origin, page_row } => (header, origin, page_row),
    };
    if header.op == EventOp::Redacted {
        return Err(fault("Search repair requires assertion-level redaction coverage"));
    }
    if header.position.is_none() {
        header.commit_position = posting_position(header, origin, row)?;
    }
    if header.op == EventOp::Erase {
        let reservation = Arc::get_mut(charge).expect("Search repair owns its scratch");
        reservation.grow_to(reservation.bytes().saturating_add(128))?;
        contents.erases.entry(header.iid).and_modify(|old| *old = (*old).max(search_position(header))).or_insert(search_position(header));
    } else if include_documents && header.op == EventOp::Put {
        let HistoryRow::Stored { batch, row } = source else { return Err(fault("A retained search event has no verified payload")); };
        let event = batch.borrow_event(row)?;
        let sql_id = super::integer_sql_id(&event);
        for (field, column) in columns.iter().enumerate() {
            if let rtdb_format::data::PutText::Utf8(text) = event.put_text(column)? {
                let reservation = Arc::get_mut(charge).expect("Search repair owns its scratch");
                let _scratch = reservation.budget().reserve(256usize.saturating_add(text.len().saturating_mul(32)))?;
                let tokens = analyzer.analyze(text);
                let retained = tokens.get_array_memory_size().saturating_add(256);
                reservation.grow_to(reservation.bytes().saturating_add(retained))?;
                contents.documents.push(LogicalDocument { iid: header.iid, field, revision: revision_of(analyzer, &tokens),
                    sql_id, tokens, position: search_position(header) });
            }
        }
    }
    Ok(())
}

struct RecoveredRun {
    contents: RunContents,
    charge: Arc<rtdb_types::MemoryReservation>,
    receipt: SourceReceipt,
}

struct PostingPage<'a> {
    page: ArrowSearchPage,
    number: usize,
    columns: usize,
    forward: &'a RefCell<Option<ForwardOutput>>,
    revisions: Vec<Vec<Option<TextRevision>>>,
    _scratch: Option<Arc<rtdb_columnar::MemoryReservation>>,
}

impl SearchPage for PostingPage<'_> {
    fn len(&self) -> usize { self.page.len() }

    fn row(&mut self, row: usize, columns: &[String]) -> Result<IndexedRow<'_>> {
        let indexed = self.page.row(row, columns)?;
        if self._scratch.is_some() { self.revisions.push(indexed.revisions.clone()); }
        Ok(indexed)
    }

    fn complete(self) {
        let mut forward = self.forward.borrow_mut();
        if let Some(output) = forward.as_mut()
            && output.append_revisions(self.number, &self.page.events, self.columns, &self.revisions).is_err() {
            *forward = None;
        }
    }
}

impl SearchBuilder {
    async fn can_stage_logical(&self) -> Result<bool> {
        match rtdb_storage::search_staging::of(&*self.store).search_staging_owner().await {
            Ok(_) => Ok(true),
            Err(error) if error.category == AnomalyCategory::Unsupported => Ok(false),
            Err(error) => Err(error),
        }
    }

    async fn hold_logical_input(&self, snapshot: &Snapshot) -> Result<Arc<HeldView>> {
        HeldView::catalog(self.store.as_ref(), Arc::new(snapshot.clone()), snapshot.catalog_cut()).await
    }

    pub(super) async fn seal_logical(&self, index: &LogicalIndex, definition: &ArtefactDefinition, snapshot: &Arc<PartitionValue>,
        trie: &TrieKey, path: &Path, size: u64, cancellation: &CancellationToken) -> Result<Option<(ArtefactRecord, Option<ArtefactRecord>)>> {
        if !self.can_stage_logical().await? { return Ok(None); }
        let view = snapshot.snapshot();
        let seal = view.iter_segments(&index.table).next().cloned().map(|segment| (view.clone(), segment));
        let history_id = index.id.suffixed("w");
        let (columns, _) = self.columns.lock().get(&(index.table.clone(), history_id, index.version)).cloned()
            .ok_or_else(|| fault("Logical search definition has no fields"))?;
        let entry = view.table_entry(&index.table).ok_or_else(|| fault("Logical search table has no slug"))?;
        let owner = forward_owner(&entry.slug, trie, &definition.id, definition.version);
        let input = TrieInput { source: trie.through(), input: File::open(path).map_err(fault)?, size: size.min(i64::MAX as u64) as i64 };
        let (run, forward) = self.build_logical(index, &columns, &view, input, seal, Some(owner), cancellation).await?;
        let record = SearchRunChange { run: Some(run.run), ..Default::default() }.to_artefact()?;
        let forward = if let Some(forward) = forward {
            match forward.publish(self.store.as_ref(), &entry.slug, trie, definition, cancellation).await {
                Ok(record) => Some(record),
                Err(error) if super::is_search_gap(&error, cancellation) => None,
                Err(error) => return Err(error),
            }
        } else { None };
        Ok(Some((record, forward)))
    }

    async fn recover_from_history(&self, index: &LogicalIndex, columns: &[String], snapshot: &Snapshot,
        blocks: &[i64], expected: Option<&SearchRun>, cancellation: &CancellationToken) -> Result<Option<RecoveredRun>> {
        let Some(source) = &self.history else { return Ok(None); };
        let Some(through) = snapshot.catalog_cut().map(|cut| cut.through) else { return Ok(None); };
        let Some(newest) = snapshot.trie_catalog().l0_max_through(&index.table) else { return Ok(None); };
        let mut outside = RunContents::default();
        let mut contents = RunContents::default();
        let mut charge = self.memory.reserve(4096)?;
        let mut total = 0i64;
        let mut selected = 0i64;
        let mut observed = std::collections::BTreeSet::new();
        let read = HistoryRead { snapshot, storage: &self.storage, memory: &self.memory, cancellation, table: &index.table, blocks, put_columns: columns };
        let Some(coverage) = source.visit_table(read, &mut |block, row| {
            if block > newest { return Err(fault("Search history has an invalid source block")); }
            total = total.checked_add(1).ok_or_else(|| fault("Search replay row count overflow"))?;
            if blocks.binary_search(&(block.0 as i64)).is_ok() {
                observed.insert(block.0 as i64);
                selected = selected.checked_add(1).ok_or_else(|| fault("Search extent row count overflow"))?;
                record_history_row(row, columns, index.analyzer, true, &mut contents, &mut charge, cancellation)?;
            } else {
                record_history_row(row, columns, index.analyzer, false, &mut outside, &mut charge, cancellation)?;
            }
            Ok(())
        }).await? else { return Ok(None); };
        let durable = snapshot.table_catalog().metadata(&index.table).map_or(0, |meta| meta.row_count);
        let exact = total == durable && observed.iter().copied().eq(blocks.iter().copied());
        let mut frontier = outside.erases;
        extend_erases(&mut frontier, contents.erases.clone());
        let HistoryCoverage::Native { lineage, through: end } = coverage;
        if end != through || !exact
            || !expected.is_none_or(|run| run.source_rows() == selected && run.has_erases() == !contents.erases.is_empty()) {
            return Ok(None);
        }
        let mut digest = Sha256::new();
        for (iid, (time, origin_position, position)) in &frontier {
            digest.update(iid.0);
            digest.update(time.0.to_be_bytes());
            digest.update([u8::from(origin_position.is_some())]);
            if let Some(origin_position) = origin_position { digest.update(origin_position.to_bytes()); }
            digest.update(position.to_be_bytes());
        }
        let erase_frontier_digest = digest.finalize().to_vec();
        let source_rows = selected;
        if source_rows <= 0 { return Ok(None); }
        scrub_documents(&mut contents.documents, &frontier);
        let receipt = SourceReceipt {
            lineage: Some(lineage), checkpoint_boundary: Some(-1), suffix_through: Some(through.0),
            table: Some(index.table.schema_and_table()), shard_range: Some(rtdb_format::search_manifest::FULL_SHARD_RANGE.to_vec()),
            source_rows: Some(source_rows), erase_frontier_digest: Some(erase_frontier_digest),
            blocks: blocks.to_vec(), checkpoint_catalog_sha256: None,
        };
        Ok(Some(RecoveredRun { contents, charge, receipt }))
    }

    async fn build_logical(&self, index: &LogicalIndex, columns: &[String], snapshot: &Snapshot, trie: TrieInput,
        seal: Option<(Snapshot, Arc<rtdb_index::LiveTable>)>, forward_owner: Option<[u8; 32]>,
        cancellation: &CancellationToken) -> Result<(PreparedLogicalRun, Option<ForwardFile>)> {
        let TrieInput { source, input, size } = trie;
        let entry = snapshot.table_entry(&index.table).ok_or_else(|| fault("Logical search table has no slug"))?;
        let directory = tempfile::tempdir().map_err(fault)?;
        let output = directory.path().join("postings.arrow");
        let file = output.clone();
        let blocks = vec![source.0 as i64];
        let allocation = *uuid::Uuid::new_v4().as_bytes();
        let identity = run_identity(&entry.slug, &index.id, index.version, &blocks, 0, &allocation);
        let (budget, token, columns, version, analyzer) = (Arc::clone(&self.memory), cancellation.clone(), columns.to_vec(), index.version, index.analyzer);
        let indexing = self.memory.reserve(indexing_allowance(size))?;
        let (locator, digest, source_rows, has_erases, summaries, forward) = tokio::task::spawn_blocking(move || {
            let build = |forward_owner: Option<[u8; 32]>, indexing| {
                let forward = RefCell::new(forward_owner.and_then(|owner| ForwardOutput::new(owner, &budget).ok()));
                let (reader, opening) = open_search_input(input.try_clone().map_err(fault)?, &columns, &budget)?;
                let mut pages = PageRows::new(reader, opening, Arc::clone(&budget), token.clone(), analyzer);
                pages.mode = BuildMode::Postings;
                pages.seal = seal.clone();
                let mut output = FileDigestWriter::new(BufWriter::new(File::create(&file).map_err(fault)?));
                let mut source_rows = 0i64;
                let mut has_erases = false;
                let counted = pages.enumerate().map(|(number, page)| {
                    let page = page?;
                    source_rows += page.len() as i64;
                    if !has_erases {
                        for row in 0..page.len() {
                            if page.events.header(row)?.op == EventOp::Erase { has_erases = true; break; }
                        }
                    }
                    let mut forward_output = forward.borrow_mut();
                    let scratch = forward_output.as_ref().and_then(|_| budget.reserve(page.len().saturating_mul(
                        64usize.saturating_add(columns.len().saturating_mul(64)))).ok());
                    if scratch.is_none() { *forward_output = None; }
                    let capacity = if scratch.is_some() { page.len() } else { 0 };
                    Ok(PostingPage { page, number, columns: columns.len(), forward: &forward,
                        revisions: Vec::with_capacity(capacity), _scratch: scratch })
                });
                let (_, summaries, tree) = write_group_as(&columns, [counted], FileSpec { identity: &identity, version: Some(version), ceiling: None, format: LOGICAL_FORMAT_VERSION }, &mut output, Some(indexing), BuildMode::Postings)?;
                let digest = output.into_digest();
                let forward = forward.into_inner().and_then(|output| output.finish().ok());
                let tree = tree.ok_or_else(|| fault("Logical search run has no written root"))?;
                Ok::<_, rtdb_types::Anomaly>((tree.encode(), digest, source_rows, has_erases, summaries, forward))
            };
            match build(forward_owner, indexing) {
                Err(error) if forward_owner.is_some() && error.is(AnomalyKind::ResourceExhausted) && !token.is_cancelled() => {
                    build(None, budget.reserve(indexing_allowance(size))?)
                }
                result => result,
            }
        }).await.map_err(fault)??;
        if cancellation.is_cancelled() { return Err(crate::accelerate::search_cancelled()); }
        let description = RunDescription { blocks, rebuild: 0, source_rows, has_erases, locator, digest, allocation, source_receipt: None };
        let run = describe_run(index, description);
        Ok((PreparedLogicalRun { run, summaries, file: RunFile { _dir: directory, path: output } }, forward))
    }

    async fn directory_change(&self, index: &LogicalIndex, columns: &[String], snapshot: &Snapshot, prepared: PreparedLogicalRun,
        replaces: Vec<Vec<u8>>, cancellation: &CancellationToken) -> Result<PreparedChange> {
        let PreparedLogicalRun { run, summaries, file } = prepared;
        let hold = self.hold_logical_input(snapshot).await?;
        let update = IoRegion::reading(hold, self.prepare_term_directory(index, columns, snapshot,
            DirectoryUpdate::Adopt { run: &run, summaries: &summaries, replaces: &replaces }, cancellation)).await;
        let mut change = SearchRunChange { run: Some(run), replaces, ..Default::default() };
        match update {
            Ok((root, basis)) => {
                change.term_directory = Some(root);
                change.replaces_directory = Some(basis.to_vec());
            }
            Err(error) if super::is_search_gap(&error, cancellation) => {
                self.runtime.report_term_directory(&self.database, &index.table, &index.id, index.version);
            }
            Err(error) => return Err(error),
        }
        Ok(PreparedChange { change, file })
    }

    async fn prepare_term_directory(&self, index: &LogicalIndex, columns: &[String], snapshot: &Snapshot,
        update: DirectoryUpdate<'_>, cancellation: &CancellationToken)
        -> Result<(TermDirectoryRoot, [u8; 32])> {
        let entry = snapshot.table_entry(&index.table).ok_or_else(|| fault("Term directory has no table slug"))?;
        let pages = ObjectPageStore { store: Arc::clone(&self.store), storage: Arc::clone(&self.storage), prefix: term_directory::page_prefix(&entry.slug) };
        let before = index.records(snapshot);
        let current = index.term_directory(snapshot);
        let basis = term_directory::publication_basis(current, before.iter().map(|run| run.identity()).collect::<Result<Vec<_>>>()?);
        let (added, replaces) = match update {
            DirectoryUpdate::Adopt { run, summaries, replaces } => (Some((run, summaries)), replaces),
            DirectoryUpdate::Rebuild => (None, &[][..]),
        };
        let is_replaced = |run: &SearchRun| replaces.iter().any(|id| id.as_slice() == run.digest());
        let removed = before.iter().filter(|run| is_replaced(run)).count();
        if removed != replaces.len() { return Err(fault("Term directory replacement inputs are no longer active")); }
        let runs = before.len() - removed + usize::from(added.is_some());
        let record_added = |edits: &mut TermEdits| -> Result<()> {
            if let Some((run, summaries)) = added {
                let id = run.identity()?;
                summaries.visit(|field, term, stats| edits.record(field, term, id, Some(stats)))?;
            }
            Ok(())
        };
        let updated = if let Some(current) = current.filter(|_| added.is_some()) {
            let incremental = async {
                let base = current.page_root()?;
                let mut edits = TermEdits::new(&self.memory)?;
                record_added(&mut edits)?;
                for run in before.iter().copied().filter(|run| is_replaced(run)) {
                    self.collect_term_edits(&entry.slug, columns, run, &mut edits, true, cancellation).await?;
                }
                edits.apply(&pages, base.as_ref()).await
            };
            match incremental.await {
                Ok(root) => Some(root),
                Err(error) if super::is_search_gap(&error, cancellation) => None,
                Err(error) => return Err(error),
            }
        } else { None };
        let root = match updated {
            Some(root) => root,
            None => {
                let mut edits = TermEdits::new(&self.memory)?;
                record_added(&mut edits)?;
                for run in before.iter().copied().filter(|run| !is_replaced(run)) {
                    self.collect_term_edits(&entry.slug, columns, run, &mut edits, false, cancellation).await?;
                }
                edits.apply(&pages, None).await?
            }
        };
        if cancellation.is_cancelled() { return Err(crate::accelerate::search_cancelled()); }
        let mut covered = before.iter().copied().filter(|run| !is_replaced(run))
            .map(|run| run.identity()).collect::<Result<Vec<_>>>()?;
        if let Some((run, _)) = added { covered.push(run.identity()?); }
        Ok((TermDirectoryRoot { definition_ordinal: Some(index.id.ordinal), encoding: Some(index.id.encoding.clone()), definition_version: Some(index.version),
            root: Some(root.as_ref().map_or_else(Vec::new, |root| root.encode())), runs: Some(runs as i64),
            run_set: Some(term_directory::run_set(covered).to_vec()) }, basis))
    }

    async fn collect_term_edits(&self, slug: &TableSlug, columns: &[String], run: &SearchRun, edits: &mut TermEdits,
        deleting: bool, cancellation: &CancellationToken) -> Result<()> {
        let id = run.identity()?;
        let file = self.runtime.logical_file(&self.storage, slug, run, columns).await?;
        file.visit_term_summaries(|field, term, stats| {
            if cancellation.is_cancelled() { return Err(crate::accelerate::search_cancelled()); }
            edits.record(field, term, id, (!deleting).then_some(stats))
        }).await
    }

    /// Rebuilds the term directory over the active runs and publishes it on a copy of one of them, retiring the run it
    /// copies in the same record: a directory travels only on a run's record.
    async fn repair_term_directory(&self, index: &LogicalIndex, columns: &[String], snapshots: &dyn SnapshotSource, publisher: &dyn ArtefactPublisher,
        cancellation: &CancellationToken) -> Result<()> {
        let planned = snapshots.snapshot();
        let snapshot = planned.snapshot();
        let Some(run) = index.records(&snapshot).into_iter().next() else { return Ok(()); };
        if index.term_directory(&snapshot).is_some() && !self.runtime.repairs().term_directory_suspect(&self.database, &index.table, &index.id, index.version) {
            return Ok(());
        }
        let hold = self.hold_logical_input(&snapshot).await?;
        let (root, basis, file) = IoRegion::reading(hold, async {
            let (root, basis) = self.prepare_term_directory(index, columns, &snapshot, DirectoryUpdate::Rebuild, cancellation).await?;
            let directory = tempfile::tempdir().map_err(fault)?;
            let path = directory.path().join("postings.arrow");
            download(self.store.as_ref(), &self.memory, &ObjectKey::new(run.object_key()?)?, &path, cancellation).await?;
            Ok::<_, rtdb_types::Anomaly>((root, basis, RunFile { _dir: directory, path }))
        }).await?;
        let change = SearchRunChange { run: Some(SearchRun { object: None, ..run.clone() }), replaces: vec![run.digest().to_vec()],
            term_directory: Some(root.clone()), replaces_directory: Some(basis.to_vec()), ..Default::default() };
        self.publish_change(publisher, &planned, index, PreparedChange { change, file }).await?;
        if index.term_directory(&snapshots.snapshot().snapshot()) == Some(&root) {
            self.runtime.repairs().clear_term_directory(&self.database, &index.table, &index.id, index.version);
        }
        Ok(())
    }

    pub(super) async fn refresh_logical(&self, snapshots: &dyn SnapshotSource, publisher: &dyn ArtefactPublisher,
        cancellation: &CancellationToken) -> Result<()> {
        let definitions = self.search_definitions(&snapshots.snapshot(), cancellation).await?;
        let can_stage = definitions.iter().any(LogicalIndex::supports) && self.can_stage_logical().await?;
        if can_stage {
            self.repair_logical(snapshots, publisher, &definitions, cancellation).await?;
        }
        let snapshot = snapshots.snapshot().snapshot();
        let mut dropped = Vec::new();
        for table in snapshot.trie_catalog().tables() {
            let runs = snapshot.trie_catalog().search_runs(table).filter(|run| !definitions.iter().any(|definition| definition.table == *table
                && LogicalIndex::supports(definition) && run.names(&definition.artefact_id_for(LOGICAL_FORMAT_VERSION))
                && definition.version == run.definition_version())).map(run_object).collect::<Result<Vec<_>>>()?;
            if !runs.is_empty() { dropped.push((table.clone(), runs)); }
        }
        drop(snapshot);
        for (table, runs) in dropped {
            retire_runs(publisher, &snapshots.snapshot(), &table, runs).await?;
        }
        if !can_stage { return Ok(()); }
        for definition in definitions.iter().filter(|definition| LogicalIndex::supports(definition)) {
            let index = LogicalIndex::of(definition);
            let snapshot = snapshots.snapshot().snapshot();
            let Some(last) = snapshot.trie_catalog().l0_max_through(&index.table) else { continue; };
            let Some(entry) = snapshot.table_entry(&index.table) else { continue; };
            let covered = index.records(&snapshot).into_iter().flat_map(SearchRun::sources).collect::<std::collections::BTreeSet<_>>();
            for trie in snapshot.trie_catalog().l0_source(&index.table, Pos(0), last)
                .filter(|trie| !covered.contains(&trie.key.through())) {
                if cancellation.is_cancelled() { return Err(crate::accelerate::search_cancelled()); }
                let directory = tempfile::tempdir().map_err(fault)?;
                let key = trie.data_key(&entry.slug)?;
                let input = match download(self.store.as_ref(), &self.memory, &key, &directory.path().join("source.arrow"), cancellation).await {
                    Ok(file) => file,
                    Err(error) if error.is(AnomalyKind::MissingObject) => {
                        let blocks = vec![trie.key.through().0 as i64];
                        let recovered = self.recover_from_history(&index, &definition.columns, &snapshot, &blocks, None, cancellation).await;
                        let RecoveredRun { contents, charge, receipt } = match recovered {
                            Ok(Some(recovered)) => recovered,
                            Ok(None) => continue,
                            Err(error) if super::is_search_gap(&error, cancellation) => { self.runtime.record_serving_gap(); continue; }
                            Err(error) => return Err(error),
                        };
                        let prepared = self.store_documents(&index, &definition.columns, &entry.slug, RunDocuments {
                            blocks, rebuild: 0, source_rows: receipt.source_rows(), contents, indexing: charge, source_receipt: Some(receipt),
                        }, cancellation).await?;
                        let planned = snapshots.snapshot();
                        let change = self.directory_change(&index, &definition.columns, &planned.snapshot(), prepared, Vec::new(), cancellation).await?;
                        self.publish_change(publisher, &planned, &index, change).await?;
                        continue;
                    }
                    Err(error) => return Err(error),
                };
                let input = TrieInput { source: trie.key.through(), input, size: trie.data_file_size };
                let prepared = match self.build_logical(&index, &definition.columns, &snapshot, input, None, None, cancellation).await {
                    Ok((run, _)) => run,
                    Err(error) if super::is_search_gap(&error, cancellation) => { self.runtime.record_serving_gap(); break; }
                    Err(error) => return Err(error),
                };
                let planned = snapshots.snapshot();
                let change = self.directory_change(&index, &definition.columns, &planned.snapshot(), prepared, Vec::new(), cancellation).await?;
                self.publish_change(publisher, &planned, &index, change).await?;
            }
            self.merge_logical_runs(&index, &definition.columns, snapshots, publisher, cancellation).await?;
            match self.repair_term_directory(&index, &definition.columns, snapshots, publisher, cancellation).await {
                Err(error) if super::is_search_gap(&error, cancellation) => self.runtime.record_serving_gap(),
                result => result?,
            }
            match self.scrub_logical(&index, &definition.columns, snapshots, publisher, cancellation).await {
                Err(error) if super::is_search_gap(&error, cancellation) => self.runtime.record_serving_gap(),
                result => result?,
            }
        }
        Ok(())
    }

    async fn merge_logical_runs(&self, index: &LogicalIndex, columns: &[String], snapshots: &dyn SnapshotSource,
        publisher: &dyn ArtefactPublisher, cancellation: &CancellationToken) -> Result<()> {
        let limit = (self.memory.limit_bytes() / 8).min(128 << 20) as i64;
        loop {
            let planned = snapshots.snapshot();
            let snapshot = planned.snapshot();
            let mut runs = index.records(&snapshot);
            runs.sort_unstable_by_key(|run| (run.blocks.len(), run.blocks[0]));
            let candidates = runs.array_windows::<2>().copied().filter(|[left, right]| {
                left.blocks.len() == right.blocks.len() && !needs_order_replay(left) && !needs_order_replay(right)
                    && left.blocks.len() * 2 <= rtdb_format::search_manifest::MAX_RUN_BLOCKS
                    && left.file_size().saturating_add(right.file_size()) <= limit
                    && compatible_merge_inputs(left, right, self.history.is_some())
            });
            let mut adopted = false;
            for pair in candidates {
                let [left, right] = pair.map(SearchRun::identity);
                let digests = [left?, right?];
                if self.unmergeable.lock().touch(index, digests) { continue; }
                let hold = self.hold_logical_input(&snapshot).await?;
                let merged = IoRegion::reading(hold, self.merge_logical(index, columns, &snapshot, pair, cancellation)).await;
                let prepared = match merged {
                    Ok(Some(run)) => run,
                    Ok(None) => { self.unmergeable.lock().insert(index, digests); continue; }
                    Err(error) if super::is_search_gap(&error, cancellation) => { self.runtime.record_serving_gap(); break; }
                    Err(error) => return Err(error),
                };
                let inputs = digests.into_iter().map(|digest| digest.to_vec()).collect();
                let identity = prepared.run.identity()?;
                let change = self.directory_change(index, columns, &snapshot, prepared, inputs, cancellation).await?;
                self.publish_change(publisher, &planned, index, change).await?;
                adopted = index.records(&snapshots.snapshot().snapshot()).iter().any(|run| run.identity().is_ok_and(|found| found == identity));
                break;
            }
            if !adopted { return Ok(()); }
        }
    }

    async fn scrub_logical(&self, index: &LogicalIndex, columns: &[String], snapshots: &dyn SnapshotSource,
        publisher: &dyn ArtefactPublisher, cancellation: &CancellationToken) -> Result<()> {
        let snapshot = snapshots.snapshot().snapshot();
        let Some(entry) = snapshot.table_entry(&index.table) else { return Ok(()); };
        let runs = index.records(&snapshot);
        if !runs.iter().any(|run| run.has_erases()) { return Ok(()); }
        let cache_key = (index.table.clone(), index.id.clone(), index.version);
        let mut digest = Sha256::new();
        for run in &runs { digest.update(run.digest()); }
        let fingerprint = digest.finalize().into();
        if self.scrubbed.lock().get(&cache_key) == Some(&fingerprint) { return Ok(()); }
        let hold = self.hold_logical_input(&snapshot).await?;
        IoRegion::reading(hold, async {
            let mut frontier_charge = self.memory.reserve(4096)?;
            let mut erases = Erases::new();
            for run in runs.iter().filter(|run| run.has_erases()) {
                if cancellation.is_cancelled() { return Err(crate::accelerate::search_cancelled()); }
                let file = self.runtime.logical_file(&self.storage, &entry.slug, run, columns).await?;
                let (witnesses, _charge) = file.erases(&self.memory).await?;
                let frontier = Arc::get_mut(&mut frontier_charge).expect("unpublished erase frontier owns its charge");
                let need = 4096usize.saturating_add(erases.len().saturating_add(witnesses.len()).saturating_mul(128));
                if need > frontier.bytes() { frontier.grow_to(need)?; }
                extend_erases(&mut erases, witnesses);
            }
            for run in runs.into_iter().filter(|run| !needs_order_replay(run)) {
                if cancellation.is_cancelled() { return Err(crate::accelerate::search_cancelled()); }
                let indexing = self.memory.reserve(indexing_allowance(run.file_size().saturating_mul(4)))?;
                let file = self.runtime.logical_file(&self.storage, &entry.slug, run, columns).await?;
                let mut documents = file.documents().await?;
                if !scrub_documents(&mut documents, &erases) { continue; }
                let (local, _erase_charge) = if run.has_erases() { file.erases(&self.memory).await? }
                    else { (Erases::new(), self.memory.reserve(0)?) };
                let rebuild = run.rebuild().checked_add(1).ok_or_else(|| fault("Search rebuild generation exhausted"))?;
                let replacement = self.store_documents(index, columns, &entry.slug, RunDocuments {
                    blocks: run.blocks.clone(), rebuild, source_rows: run.source_rows(), contents: RunContents { documents, erases: local },
                    indexing, source_receipt: run.source_receipt.clone(),
                }, cancellation).await?;
                let planned = snapshots.snapshot();
                let change = self.directory_change(index, columns, &planned.snapshot(), replacement, vec![run.digest().to_vec()], cancellation).await?;
                self.publish_change(publisher, &planned, index, change).await?;
            }
            Ok::<_, rtdb_types::Anomaly>(())
        }).await?;
        let mut scrubbed = self.scrubbed.lock();
        if scrubbed.len() >= 1024 { scrubbed.clear(); }
        scrubbed.insert(cache_key, fingerprint);
        Ok(())
    }

    async fn read_l0_contents(&self, source: L0Source<'_>, columns: &[String], analyzer: rtdb_text::Analyzer, documents: bool,
        cancellation: &CancellationToken) -> Result<(RunContents, Arc<rtdb_types::MemoryReservation>, i64)> {
        let L0Source { slug, catalog, table, blocks } = source;
        let mut contents = RunContents::default();
        let mut charge = self.memory.reserve(4096)?;
        let mut count = 0i64;
        for &block in blocks {
            let trie = TrieKey::l0(Pos(u64::try_from(block).map_err(|_| fault("A search source precedes the log"))?))?;
            let key = catalog.trie(table, &trie).ok_or_else(|| fault("A search source block is not catalogued"))?.data_key(slug)?;
            let directory = tempfile::tempdir().map_err(fault)?;
            let input = download(self.store.as_ref(), &self.memory, &key, &directory.path().join("repair.arrow"), cancellation).await?;
            let memory = Arc::clone(&self.memory);
            let columns = columns.to_vec();
            let token = cancellation.clone();
            (contents, charge, count) = tokio::task::spawn_blocking(move || {
                let (mut reader, _opening) = open_search_input(input, if documents { &columns } else { &[] }, &memory)?;
                for page in 0..reader.page_count() {
                    let batch = rtdb_index::input::read_page(&mut reader, page, &memory)?;
                    let batch = rtdb_format::data::EventBatch::new(batch.batch().clone())?;
                    count = count.checked_add(batch.len() as i64).ok_or_else(|| fault("Search repair row count overflow"))?;
                    record_source(&batch, &columns, analyzer, documents, &mut contents, &mut charge, &token)?;
                }
                Ok::<_, rtdb_types::Anomaly>((contents, charge, count))
            }).await.map_err(fault)??;
        }
        Ok((contents, charge, count))
    }

    async fn repair_logical(&self, snapshots: &dyn SnapshotSource, publisher: &dyn ArtefactPublisher,
        definitions: &[SearchDefinition], cancellation: &CancellationToken) -> Result<()> {
        let captured = snapshots.snapshot().snapshot();
        let mut repairs: std::collections::BTreeSet<_> = self.runtime.repairs().runs(&self.database).into_iter().collect();
        for table in captured.trie_catalog().tables() {
            for run in captured.trie_catalog().search_runs(table).filter(|run| needs_order_replay(run)) {
                repairs.insert((table.clone(), run.identity()?));
            }
        }
        drop(captured);
        for (table, id) in repairs {
            let planned = snapshots.snapshot();
            let snapshot = planned.snapshot();
            let target = snapshot.trie_catalog().search_runs(&table).find(|run| run.identity().is_ok_and(|digest| digest == id));
            let Some(target) = target else { self.runtime.repairs().clear_run(&self.database, &table, id); continue; };
            let Some(definition) = definitions.iter().find(|definition| definition.table == table
                && definition.version == target.definition_version() && target.names(&definition.artefact_id_for(LOGICAL_FORMAT_VERSION))) else {
                self.runtime.repairs().clear_run(&self.database, &table, id);
                continue;
            };
            let index = LogicalIndex::of(definition);
            let hold = self.hold_logical_input(&snapshot).await?;
            let attempt = IoRegion::reading(hold, async {
                let entry = snapshot.table_entry(&table).ok_or_else(|| fault("Logical repair has no table slug"))?;
                if !needs_order_replay(target) {
                    let checked = async {
                        self.runtime.open_logical(&self.storage, &entry.slug, target, &definition.columns, true).await?.verify().await
                    }.await;
                    match checked {
                        Ok(()) => return Ok(true),
                        Err(error) if !crate::runtime::FileError::from_anomaly(error.clone()).needs_repair() => return Err(error),
                        Err(_) => {}
                    }
                }
                let rebuild = target.rebuild().checked_add(1).ok_or_else(|| fault("Search rebuild generation exhausted"))?;
                let blocks = target.blocks.clone();
                let recovered = self.recover_from_history(
                    &index, &definition.columns, &snapshot, &blocks, Some(target), cancellation,
                ).await;
                let (mut contents, charge, source_rows, receipt) = match recovered {
                    Ok(Some(RecoveredRun { contents, charge, receipt })) => (contents, charge, receipt.source_rows(), Some(receipt)),
                    Err(error) if !super::is_search_gap(&error, cancellation) => return Err(error),
                    Ok(None) | Err(_) => {
                        let source = L0Source { slug: &entry.slug, catalog: snapshot.trie_catalog(), table: &definition.table, blocks: &blocks };
                        let (mut contents, charge, source_rows) = self.read_l0_contents(source, &definition.columns, definition.analyzer, true, cancellation).await?;
                        if source_rows != target.source_rows() { return Err(fault("Search repair covers a different number of source events")); }
                        for run in index.records(&snapshot).into_iter().filter(|run| run.has_erases() && run.digest() != target.digest()) {
                            let erases = async {
                                let file = self.runtime.logical_file(&self.storage, &entry.slug, run, &definition.columns).await?;
                                file.erases(&self.memory).await
                            }.await;
                            match erases {
                                Ok((erases, _charge)) => scrub_documents(&mut contents.documents, &erases),
                                Err(error) if super::is_search_gap(&error, cancellation) => {
                                    let source = L0Source {
                                        slug: &entry.slug, catalog: snapshot.trie_catalog(), table: &definition.table, blocks: &run.blocks,
                                    };
                                    let (restored, _charge, rows) = self.read_l0_contents(source, &[], definition.analyzer, false, cancellation).await?;
                                    if rows != run.source_rows() { return Err(fault("Search erase replay covers a different number of source events")); }
                                    scrub_documents(&mut contents.documents, &restored.erases)
                                }
                                Err(error) => return Err(error),
                            };
                        }
                        (contents, charge, source_rows, target.source_receipt.clone())
                    }
                };
                scrub_documents(&mut contents.documents, &contents.erases);
                let prepared = self.store_documents(&index, &definition.columns, &entry.slug, RunDocuments {
                    blocks, rebuild, source_rows, contents, indexing: charge, source_receipt: receipt,
                }, cancellation).await?;
                let change = self.directory_change(&index, &definition.columns, &snapshot, prepared, vec![id.to_vec()], cancellation).await?;
                self.publish_change(publisher, &planned, &index, change).await?;
                Ok(!snapshots.snapshot().trie_catalog().search_runs(&table).any(|held| held.identity().is_ok_and(|held| held == id)))
            }).await;
            match attempt {
                Ok(true) => self.runtime.repairs().clear_run(&self.database, &table, id),
                Ok(false) => {
                    self.runtime.repairs().mark_run(&self.database, &table, id);
                    self.runtime.record_serving_gap();
                }
                Err(error) if super::is_search_gap(&error, cancellation) => self.runtime.record_serving_gap(),
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    async fn merge_logical(&self, index: &LogicalIndex, columns: &[String], snapshot: &Snapshot, inputs: [&SearchRun; 2],
        cancellation: &CancellationToken) -> Result<Option<PreparedLogicalRun>> {
        let entry = snapshot.table_entry(&index.table).ok_or_else(|| fault("Logical merge has no table slug"))?;
        let mut blocks = inputs.iter().flat_map(|run| run.blocks.iter().copied()).collect::<Vec<_>>();
        blocks.sort_unstable();
        let source_rows = inputs.iter().try_fold(0i64, |count, run| count.checked_add(run.source_rows()))
            .ok_or_else(|| fault("Search merge source row count overflow"))?;
        if let [Some(prior), None] | [None, Some(prior)] = inputs.map(|run| run.source_receipt.as_ref()) {
            let Some(recovered) = self.recover_from_history(index, columns, snapshot, &blocks, None, cancellation).await? else { return Ok(None); };
            let has_erases = inputs.iter().any(|run| run.has_erases());
            let recovered_has_erases = !recovered.contents.erases.is_empty();
            if recovered.receipt.source_rows() != source_rows || !recovered.receipt.extends(prior) || has_erases != recovered_has_erases {
                return Ok(None);
            }
            return self.store_documents(index, columns, &entry.slug, RunDocuments {
                blocks, rebuild: 0, source_rows, contents: recovered.contents, indexing: recovered.charge, source_receipt: Some(recovered.receipt),
            }, cancellation).await.map(Some);
        }
        let mut contents = RunContents::default();
        let bytes = inputs.iter().map(|run| run.file_size()).sum::<i64>().saturating_mul(4);
        let indexing = self.memory.reserve(indexing_allowance(bytes))?;
        let mut files = Vec::with_capacity(inputs.len());
        for run in inputs {
            if cancellation.is_cancelled() { return Err(crate::accelerate::search_cancelled()); }
            let file = self.runtime.logical_file(&self.storage, &entry.slug, run, columns).await?;
            if run.has_erases() {
                let (erases, _charge) = file.erases(&self.memory).await?;
                extend_erases(&mut contents.erases, erases);
            }
            files.push(file);
        }
        let mut documents = BTreeMap::new();
        for file in files {
            file.visit_document_pages(|page| keep_merge_page(&mut documents, &contents.erases, page, cancellation)).await?;
        }
        contents.documents = documents.into_values().collect();
        let receipt = inputs[0].source_receipt.clone().map(|mut receipt| {
            receipt.blocks.clone_from(&blocks);
            receipt.source_rows = Some(source_rows);
            receipt
        });
        let run = RunDocuments { blocks, rebuild: 0, source_rows, contents, indexing, source_receipt: receipt };
        self.store_documents(index, columns, &entry.slug, run, cancellation).await.map(Some)
    }

    async fn store_documents(&self, index: &LogicalIndex, columns: &[String], slug: &TableSlug, run: RunDocuments,
        cancellation: &CancellationToken) -> Result<PreparedLogicalRun> {
        let RunDocuments { mut blocks, rebuild, source_rows, mut contents, indexing, source_receipt } = run;
        blocks.sort_unstable();
        let has_erases = !contents.erases.is_empty();
        scrub_documents(&mut contents.documents, &contents.erases);
        let id = |doc: &LogicalDocument| (doc.iid, doc.field, doc.revision);
        contents.documents.sort_unstable_by_key(|doc| (id(doc), std::cmp::Reverse(doc.position)));
        for pair in contents.documents.windows(2) {
            let (a, b) = (&pair[0], &pair[1]);
            if id(a) == id(b) { require_matching_revision(a, b)?; }
        }
        contents.documents.dedup_by_key(|doc| id(doc));
        let mut rows: Vec<_> = contents.documents.into_iter().map(MergedRow::Document)
            .chain(contents.erases.into_iter().map(|(iid, position)| MergedRow::Erase(iid, position))).collect();
        rows.sort_unstable_by_key(|row| std::cmp::Reverse(row.position()));
        rows.sort_by_key(|row| row.iid());
        let directory = tempfile::tempdir().map_err(fault)?;
        let output = directory.path().join("postings.arrow");
        let file = output.clone();
        let allocation = *uuid::Uuid::new_v4().as_bytes();
        let (identity, columns, version) = (run_identity(slug, &index.id, index.version, &blocks, rebuild, &allocation), columns.to_vec(), index.version);
        let (locator, digest, summaries) = tokio::task::spawn_blocking(move || {
            let mut output = FileDigestWriter::new(BufWriter::new(File::create(&file).map_err(fault)?));
            let (_, summaries, tree) = write_group_as(&columns, [[Ok(MergedRows(rows))]], FileSpec { identity: &identity, version: Some(version), ceiling: None, format: LOGICAL_FORMAT_VERSION }, &mut output, Some(indexing), BuildMode::Postings)?;
            let tree = tree.ok_or_else(|| fault("Logical search run has no written root"))?;
            Ok::<_, rtdb_types::Anomaly>((tree.encode(), output.into_digest(), summaries))
        }).await.map_err(fault)??;
        if cancellation.is_cancelled() { return Err(crate::accelerate::search_cancelled()); }
        let description = RunDescription { blocks, rebuild, source_rows, has_erases, locator, digest, allocation, source_receipt };
        let run = describe_run(index, description);
        Ok(PreparedLogicalRun { run, summaries, file: RunFile { _dir: directory, path: output } })
    }

    /// Stores a prepared run's file as a derived file and publishes its change, retiring the object of each run the change
    /// replaces in the same record.
    async fn publish_change(&self, publisher: &dyn ArtefactPublisher, planned: &PartitionValue, index: &LogicalIndex,
        prepared: PreparedChange) -> Result<()> {
        let PreparedChange { change, file } = prepared;
        let catalog = planned.trie_catalog();
        let retires = change.replaces.iter().map(|digest| {
            let digest: [u8; 32] = digest.as_slice().try_into().map_err(|_| fault("A replaced search run has no SHA-256 identity"))?;
            run_object(catalog.active_search_run(&index.table, &digest).ok_or_else(|| fault("A replaced search run is no longer active"))?)
        }).collect::<Result<Vec<_>>>()?;
        let anchor = change.run.as_ref().and_then(|run| run.sources().max()).ok_or_else(|| fault("A logical search run has no source trie"))?;
        let base = planned.head()?.catalog.at();
        let staged = super::Staged::new(file._dir, file.path, change.to_artefact()?)?;
        let entry = planned.table_catalog().require_entry(&index.table)?;
        settle(rtdb_index::publish_derived_run(self.store.as_ref(), publisher, catalog, entry, base, &[TrieKey::l0(anchor)?],
            StagedDerived { file: &staged.file, sha256: staged.sha256, length: staged.length, record: staged.record }, retires).await)
    }
}

/// The documents and erases of a run to store, with the source blocks it covers, its rebuild generation, the source
/// rows it was built from, the reservation that funds writing it, and its receipt.
struct RunDocuments {
    blocks: Vec<i64>,
    rebuild: i64,
    source_rows: i64,
    contents: RunContents,
    indexing: Arc<rtdb_columnar::MemoryReservation>,
    source_receipt: Option<SourceReceipt>,
}

/// The data file of the trie through `source` that a logical run indexes, of `size` bytes.
struct TrieInput {
    source: Pos,
    input: File,
    size: i64,
}

struct L0Source<'a> {
    slug: &'a TableSlug,
    catalog: &'a TrieCatalog,
    table: &'a TableRef,
    blocks: &'a [i64],
}

struct RunDescription {
    blocks: Vec<i64>,
    rebuild: i64,
    source_rows: i64,
    has_erases: bool,
    locator: EncodedTreeLocator,
    digest: [u8; 32],
    allocation: [u8; 16],
    source_receipt: Option<SourceReceipt>,
}

fn describe_run(index: &LogicalIndex, description: RunDescription) -> SearchRun {
    let RunDescription { blocks, rebuild, source_rows, has_erases, locator, digest, allocation, source_receipt } = description;
    SearchRun { definition_ordinal: Some(index.id.ordinal), encoding: Some(index.id.encoding.clone()), definition_version: Some(index.version), blocks,
        digest: Some(digest.to_vec()), locator: Some(locator.text.into_bytes()), file_size: Some(locator.length as i64),
        publication: None, rebuild: (rebuild > 0).then_some(rebuild), source_rows: Some(source_rows),
        has_erases: has_erases.then_some(true), allocation: Some(allocation.to_vec()), source_receipt, object: None }
}

/// The object a published run is stored under.
fn run_object(run: &SearchRun) -> Result<ObjectName> {
    let object = run.object.clone().ok_or_else(|| fault("A logical search run was not published as a derived file"))?;
    ObjectName::try_from(object)
}

/// Drops the runs stored under `runs` from the table's live tries.
async fn retire_runs(publisher: &dyn ArtefactPublisher, planned: &PartitionValue, table: &TableRef, runs: Vec<ObjectName>) -> Result<()> {
    let base = planned.head()?.catalog.at();
    let entry = planned.table_catalog().require_entry(table)?;
    settle(rtdb_index::retire_derived(publisher, entry, base, runs.into_iter().map(Retirement::File).collect()).await)
}

/// The outcome of a logical publication: `InputNotLive` means a trie left the catalog after the plan, and
/// `ErasedSincePlan` or `TaintedInput` that an erase tainted its data; each leaves the catalog unchanged for the next
/// refresh to plan again.
fn settle(decision: Result<Decision>) -> Result<()> {
    match decision {
        Err(error) if error.category == AnomalyCategory::Interrupted => Err(crate::accelerate::search_cancelled()),
        Err(error) => Err(error),
        Ok(Decision::Applied | Decision::AlreadyApplied | Decision::TableRetired | Decision::InputNotLive(_)
            | Decision::ErasedSincePlan(_) | Decision::TaintedInput { .. }) => Ok(()),
        Ok(refused) => Err(fault(format!("The catalog refused a logical search publication: {refused:?}"))),
    }
}

fn compatible_merge_inputs(left: &SearchRun, right: &SearchRun, has_history: bool) -> bool {
    match (&left.source_receipt, &right.source_receipt) {
        (None, None) => true,
        (Some(left), Some(right)) => left.suffix_through == right.suffix_through && left.extends(right),
        _ => has_history,
    }
}

enum MergedRow { Document(LogicalDocument), Erase(Iid, SearchPosition) }

impl MergedRow {
    fn iid(&self) -> Iid { match self { Self::Document(doc) => doc.iid, Self::Erase(iid, _) => *iid } }
    fn position(&self) -> SearchPosition { match self { Self::Document(doc) => doc.position, Self::Erase(_, position) => *position } }
}

struct MergedRows(Vec<MergedRow>);

impl SearchPage for MergedRows {
    fn len(&self) -> usize { self.0.len() }
    fn row(&mut self, row: usize, columns: &[String]) -> Result<IndexedRow<'_>> {
        let mut values = vec![None; columns.len()];
        let mut revisions = vec![None; columns.len()];
        let row = &self.0[row];
        let (op, sql_id) = match row {
            MergedRow::Document(document) => {
                *values.get_mut(document.field).ok_or_else(|| fault("Search document references an unknown field"))? = Some(document.tokens.clone());
                revisions[document.field] = Some(document.revision);
                (EventOp::Put, document.sql_id)
            }
            MergedRow::Erase(..) => (EventOp::Erase, None),
        };
        let (system_from, position, commit_position) = row.position();
        Ok(IndexedRow { header: EventHeader { position, iid: row.iid(), system_from, commit_position,
            valid_time: Interval::ALL, op }, key: None, sql_id, values, revisions })
    }
}

#[cfg(test)]
#[test]
fn an_intact_legacy_erase_run_requires_reconstruction() {
    let mut run = SearchRun { has_erases: Some(true), ..Default::default() };
    assert!(needs_order_replay(&run));
    run.allocation = Some(vec![42; 16]);
    assert!(!needs_order_replay(&run));
    run.allocation = None;
    run.has_erases = None;
    assert!(!needs_order_replay(&run));
}

#[cfg(test)]
#[test]
fn normalized_revisions_preserve_order_and_frequency() {
    assert_eq!(text_revision(rtdb_text::Analyzer::Simple, "Quarterly Audit—REPORT"), text_revision(rtdb_text::Analyzer::Simple, "quarterly audit report"));
    assert_ne!(text_revision(rtdb_text::Analyzer::Simple, "report audit"), text_revision(rtdb_text::Analyzer::Simple, "audit report"));
    assert_ne!(text_revision(rtdb_text::Analyzer::Simple, "audit report"), text_revision(rtdb_text::Analyzer::Simple, "audit audit report"));
    assert_ne!(text_revision(rtdb_text::Analyzer::Simple, "a bc"), text_revision(rtdb_text::Analyzer::Simple, "ab c"));
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_format::{PublishRecord, data::{EventBatch, StoredEvent, StoredOperation, build_event_batch}, keys::PhysicalObjectName,
        log::proto::publication};
    use rtdb_index::{BoundedCatalog, CatalogTrie, DerivedPublisher, PartitionState, TableCatalog, TableMeta, TrieCatalog,
        catalog::pages::read::PageCache, fold_meta::FoldMeta};
    use rtdb_index::table_history::{HistoryVisitor, TableHistorySource};
    use rtdb_storage::{LocalStore, MemoryStore, ObjectStore, cache::BufferPool};
    use rtdb_types::{CatalogCut, LogicalType, ReplicaPosition, ScalarType, StorageEpoch, StorageVersion, StructFields, Value, kernel::DatabaseId};

    const REPLAY_THROUGH: ReplicaPosition = ReplicaPosition(17);
    const TEST_STORAGE: (StorageVersion, StorageEpoch) = (StorageVersion(6), StorageEpoch(0));

    #[test]
    fn merge_keeps_latest_matching_witness_after_the_erase() -> Result<()> {
        let iid = Iid([7; 16]);
        let revision = [4; 32];
        let doc = |time, text| LogicalDocument {
            iid,
            sql_id: Some(9),
            field: 0,
            revision,
            tokens: arrow_array::StringArray::from(vec![text]),
            position: (Timestamp(time), None, 0),
        };
        let erases = BTreeMap::from([(iid, (Timestamp(2), None, 0))]);
        let mut documents = BTreeMap::new();
        let _ = keep_merge_document(&mut documents, &erases, doc(1, "erased"))?;
        assert!(documents.is_empty());
        let _ = keep_merge_document(&mut documents, &erases, doc(2, "survives"))?;
        let _ = keep_merge_document(&mut documents, &erases, doc(4, "survives"))?;
        let _ = keep_merge_document(&mut documents, &erases, doc(3, "survives"))?;
        assert_eq!(documents.len(), 1);
        assert_eq!(documents[&(iid, 0, revision)].position.0, Timestamp(4));
        assert!(keep_merge_document(&mut documents, &erases, doc(5, "conflict")).is_err());
        assert_eq!(documents[&(iid, 0, revision)].position.0, Timestamp(4));
        Ok(())
    }

    #[test]
    fn sparse_merge_detaches_tokens_and_dense_merge_retains_the_page() -> Result<()> {
        let large = "x".repeat(16_384);
        let tokens = arrow_array::StringArray::from(vec!["kept", large.as_str()]);
        let source = tokens.values().as_ptr();
        let page = || (0..2).map(|row| {
            let id = row as u8 + 1;
            Ok(LogicalDocument {
                iid: Iid([id; 16]), sql_id: None, field: 0, revision: [id; 32],
                position: (Timestamp(1), None, 0), tokens: tokens.slice(row, 1),
            })
        });
        let token = CancellationToken::new();
        let mut documents = BTreeMap::new();
        let erases = BTreeMap::from([(Iid([2; 16]), (Timestamp(2), None, 0))]);
        keep_merge_page(&mut documents, &erases, &mut page(), &token)?;
        assert_eq!(documents.len(), 1);
        let selected = &documents[&(Iid([1; 16]), 0, [1; 32])].tokens;
        assert_ne!(selected.values().as_ptr(), source);
        assert_eq!(selected.value(0), "kept");
        documents.clear();
        keep_merge_page(&mut documents, &BTreeMap::new(), &mut page(), &token)?;
        assert_eq!(documents.len(), 2);
        assert!(documents.values().all(|document| document.tokens.values().as_ptr() == source));
        Ok(())
    }

    fn name(sequence: u64) -> ObjectName {
        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().unwrap();
        PhysicalObjectName { sequence, ..producer }.history_name()
    }

    fn object(sequence: u64) -> Option<publication::PhysicalObject> {
        Some(publication::PhysicalObject { sealed: None, name: Some(name(sequence).into()), sha256: Some(vec![1; 32]), length: Some(8), version: None })
    }

    /// One published level-0 trie per source position `0..=through` of each table, and each run a derived file of the trie
    /// of its newest source under a name of its own, which the run is given.
    fn published_files(tables: &BTreeSet<TableRef>, runs: &mut [(TableRef, SearchRun)], through: u64)
        -> BTreeMap<TableRef, Vec<publication::File>> {
        let mut sequence = 0;
        let mut fresh = || { sequence += 1; sequence };
        let mut files = tables.iter().map(|table| {
            let tries = (0..=through).map(|source| publication::File { data: object(fresh()), metadata: object(fresh()),
                trie_key: Some(TrieKey::l0(Pos(source)).unwrap().to_string()), ..Default::default() }).collect::<Vec<_>>();
            (table.clone(), tries)
        }).collect::<BTreeMap<_, _>>();
        for (table, run) in runs.iter_mut() {
            run.object = Some(name(fresh()).into());
            let derived = publication::DerivedFile {
                object: Some(publication::PhysicalObject { sealed: None, name: run.object.clone(), sha256: Some(vec![1; 32]), length: Some(8), version: None }),
                metadata: Some(SearchRunChange { run: Some(run.clone()), ..Default::default() }.to_artefact().unwrap()),
                planned: None,
            };
            let newest = usize::try_from(*run.blocks.last().unwrap()).unwrap();
            files.get_mut(table).unwrap()[newest].artefacts.push(derived);
        }
        files
    }

    /// The scan view the bounded catalog derives from `files`.
    fn view(files: &BTreeMap<TableRef, Vec<publication::File>>) -> TrieCatalog {
        files.iter().fold(TrieCatalog::default(), |view, (table, tries)| {
            view.with_live_tries(table.clone(), tries.iter().map(|file| CatalogTrie::published(file).unwrap()), Timestamp(1)).unwrap()
        })
    }

    /// Each table's catalog entry, holding `rows` durable rows.
    fn table_catalog(files: &BTreeMap<TableRef, Vec<publication::File>>, rows: i64) -> TableCatalog {
        let entries = files.keys().enumerate()
            .map(|(index, table)| rtdb_format::catalog::TableEntry::new(rtdb_format::catalog::FIRST_TABLE_OID + index as u32, table.clone()).unwrap());
        let tables = files.keys().map(|table| (table.clone(), TableMeta { row_count: rows, ..TableMeta::default() })).collect();
        TableCatalog::from_schema(entries, tables).unwrap()
    }

    fn replay_cut() -> CatalogCut {
        CatalogCut { storage_version: TEST_STORAGE.0, storage_epoch: TEST_STORAGE.1, replica_epoch: StorageEpoch(0), through: REPLAY_THROUGH }
    }

    /// A headed partition over published descriptors, folding each derived publication into them as the bounded catalog
    /// does and installing the view it derives.
    struct CatalogPublisher {
        partition: PartitionState,
        head: (Arc<BoundedCatalog>, Arc<FoldMeta>),
        files: parking_lot::Mutex<BTreeMap<TableRef, Vec<publication::File>>>,
        reject_once: parking_lot::Mutex<Option<TableRef>>,
        records: parking_lot::Mutex<Vec<PublishRecord>>,
    }

    impl CatalogPublisher {
        fn install(&self, files: &BTreeMap<TableRef, Vec<publication::File>>) {
            let (catalog, meta) = &self.head;
            self.partition.install_head(Arc::clone(catalog), Arc::clone(meta), Arc::new(view(files)));
        }
    }

    #[async_trait::async_trait]
    impl DerivedPublisher for CatalogPublisher {
        async fn publish_derived(&self, record: PublishRecord) -> Result<Decision> {
            let table = self.head.0.published_table(&record).expect("a registered table").clone();
            let reject = {
                let mut target = self.reject_once.lock();
                target.as_ref() == Some(&table) && target.take().is_some()
            };
            if reject { return Ok(Decision::InputNotLive(name(0))); }
            let mut files = self.files.lock();
            for file in files.get_mut(&table).expect("a published table").iter_mut() {
                file.artefacts.retain(|held| !record.retirements().iter().any(|retirement| retirement.matches(held)));
                let data = file.data.as_ref().and_then(|data| data.name.clone());
                for derivation in record.derivations().iter().filter(|derivation| data == Some(publication::ObjectName::from(derivation.trie()))) {
                    file.artefacts.extend(derivation.artefacts().iter().map(|(_, artefact)| artefact.clone()));
                }
            }
            self.install(&files);
            drop(files);
            self.records.lock().push(record);
            Ok(Decision::Applied)
        }
    }

    fn published_partition(tables: &BTreeSet<TableRef>, runs: &mut [(TableRef, SearchRun)], through: u64) -> CatalogPublisher {
        let files = published_files(tables, runs, through);
        let schema = table_catalog(&files, i64::try_from(through).unwrap() + 1);
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let catalog = Arc::new(BoundedCatalog::empty(DatabaseId([0; 32]), schema.clone(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(rtdb_types::MemoryBudget::new(1 << 20))));
        let partition = PartitionState::new(PartitionValue::loaded(TrieCatalog::default(), schema, None, Default::default(), rtdb_types::LineageKeys::for_tests()));
        let cut = replay_cut();
        partition.publish_catalog_cut(cut, rtdb_types::CatalogCheckpoint { boundary: cut.through, root: [1; 32] }).unwrap();
        let publisher = CatalogPublisher { partition, head: (catalog, Arc::new(FoldMeta::new([0; 16]))),
            files: parking_lot::Mutex::default(), reject_once: parking_lot::Mutex::default(), records: parking_lot::Mutex::default() };
        publisher.install(&files);
        *publisher.files.lock() = files;
        publisher
    }

    fn replay_partition(runs: &mut [(TableRef, SearchRun)], through: u64) -> CatalogPublisher {
        let tables = runs.iter().map(|(table, _)| table.clone()).collect();
        published_partition(&tables, runs, through)
    }

    fn recorded_run(index: &LogicalIndex, block: i64) -> SearchRun {
        let mut digest = vec![0; 32];
        digest[..8].copy_from_slice(&block.to_be_bytes());
        SearchRun { definition_ordinal: Some(index.id.ordinal), encoding: Some(index.id.encoding.clone()), definition_version: Some(index.version),
            blocks: vec![block], digest: Some(digest), file_size: Some(1), locator: Some(vec![1]),
            source_rows: Some(1), ..Default::default() }
    }

    struct TableReplay(Vec<EventBatch>);

    #[async_trait::async_trait]
    impl TableHistorySource for TableReplay {
        async fn visit_table(&self, read: HistoryRead<'_>, visit: &mut HistoryVisitor<'_>) -> Result<Option<HistoryCoverage>> {
            for (source, batch) in self.0.iter().enumerate() {
                let history = if read.blocks.binary_search(&(source as i64)).is_ok() {
                    HistoryRow::Stored { batch, row: 0 }
                } else {
                    HistoryRow::Header { header: batch.header(0)?, origin: batch.origin(0)?, page_row: 0 }
                };
                visit(Pos(source as u64), history)?;
            }
            Ok(Some(HistoryCoverage::Native { lineage: "native/log".into(), through: REPLAY_THROUGH }))
        }
    }

    fn replay_batches(events: &[StoredOperation]) -> Vec<EventBatch> {
        events.iter().enumerate().map(|(source, operation)| {
            let fields = matches!(operation, StoredOperation::Put(_))
                .then(|| StructFields::from([("body".into(), LogicalType::Scalar(ScalarType::Utf8))]));
            let event = StoredEvent { position: None, origin: None, commit_position: 1, entity_key: None,
                iid: Iid([source as u8; 16]), system_from: Timestamp(source as i64 + 1), valid_time: Interval::ALL,
                recency: None, operation: operation.clone() };
            EventBatch::new(build_event_batch(&[event], fields, None).unwrap()).unwrap()
        }).collect()
    }

    fn replay_builder(events: &[StoredOperation]) -> SearchBuilder {
        builder(Arc::new(MemoryStore::default())).with_history(Some(Arc::new(TableReplay(replay_batches(events)))))
    }

    #[test]
    fn unmergeable_pairs_belong_to_one_definition_generation() {
        let index = LogicalIndex { table: TableRef::new("public", "docs"), id: ArtefactId::new(16_390, "f16"), version: 1, analyzer: rtdb_text::Analyzer::Simple };
        let mut inputs = [0, 1].map(|block| (index.table.clone(), recorded_run(&index, block)));
        let pair = inputs.each_ref().map(|(_, run)| run.identity().unwrap());
        let published = replay_partition(&mut inputs, 1);
        let mut memo = UnmergeablePairs::default();
        memo.insert(&index, pair);

        let other_generations = [
            LogicalIndex { table: TableRef::new("public", "other"), ..index.clone() },
            LogicalIndex { id: ArtefactId::new(16_391, "f16"), ..index.clone() },
            LogicalIndex { version: 2, ..index.clone() },
        ];
        for other in &other_generations {
            assert!(!memo.touch(other, pair));
            memo.insert(other, pair);
        }

        memo.retain_active(published.partition.value().trie_catalog());
        assert_eq!(memo.len(), 1);
        assert!(memo.touch(&index, pair));
    }

    #[tokio::test]
    async fn rejected_search_repair_stays_suspect_while_another_definition_repairs() {
        let builder = replay_builder(&[StoredOperation::Erase]);
        let definitions = ["a_docs", "z_docs"].map(|name| SearchDefinition { name: name.into(), ordinal: 16_390, table: TableRef::new("public", name),
            columns: vec!["body".into()], analyzer: rtdb_text::Analyzer::Simple, version: 1, history: true });
        let mut inputs = definitions.each_ref().map(|definition| {
            let index = LogicalIndex::of(definition);
            let run = SearchRun { has_erases: Some(true), ..recorded_run(&index, 0) };
            (index.table, run)
        });
        let published = replay_partition(&mut inputs, 0);
        let [(first_table, first_run), (second_table, second_run)] = &inputs;
        *published.reject_once.lock() = Some(first_table.clone());
        let cancellation = CancellationToken::new();
        let gaps = builder.runtime.serving_gaps();

        builder.repair_logical(&published.partition, &published, &definitions, &cancellation).await.unwrap();

        let value = published.partition.value();
        let catalog = value.trie_catalog();
        assert_eq!(catalog.search_runs(first_table).next(), Some(first_run));
        assert_ne!(catalog.search_runs(second_table).next(), Some(second_run));
        assert_eq!(builder.runtime.serving_gaps(), gaps + 1);
        assert_eq!(builder.runtime.repairs().runs("xtdb"), [(first_table.clone(), first_run.identity().unwrap())]);
        let repaired = published.records.lock().pop().unwrap();
        assert_eq!(repaired.retirements(), [Retirement::File(run_object(second_run).unwrap())]);

        builder.repair_logical(&published.partition, &published, &definitions, &cancellation).await.unwrap();

        assert!(builder.runtime.repairs().runs("xtdb").is_empty());
        assert_ne!(published.partition.value().trie_catalog().search_runs(first_table).next(), Some(first_run));
    }

    #[tokio::test]
    async fn mixed_search_run_merge_replays_and_receipts_the_complete_union() {
        let events = ["repaired text", "sealed text"].map(|body| StoredOperation::Put(StructFields::from([("body".into(), Value::Utf8(body.into()))])));
        let builder = replay_builder(&events);
        let index = LogicalIndex { table: TableRef::new("public", "docs"), id: ArtefactId::new(16_390, "f16"), version: 1, analyzer: rtdb_text::Analyzer::Simple };
        let prior = SourceReceipt { lineage: Some("native/log".into()), checkpoint_boundary: Some(-1), suffix_through: Some(5),
            table: Some(index.table.schema_and_table()), shard_range: Some(rtdb_format::search_manifest::FULL_SHARD_RANGE.to_vec()),
            source_rows: Some(1), erase_frontier_digest: Some(Sha256::digest([]).to_vec()), blocks: vec![0], ..Default::default() };
        let repaired = SearchRun { source_receipt: Some(prior.clone()), ..recorded_run(&index, 0) };
        let sealed = recorded_run(&index, 1);
        let mut inputs = [(index.table.clone(), repaired), (index.table.clone(), sealed)];
        let published = replay_partition(&mut inputs, 1);
        let columns = ["body".into()];

        builder.merge_logical_runs(&index, &columns, &published.partition, &published, &CancellationToken::new()).await.unwrap();

        let merge = published.records.lock().pop().unwrap();
        assert_eq!(merge.retirements(), inputs.each_ref().map(|(_, run)| Retirement::File(run_object(run).unwrap())));
        assert_eq!(merge.derivations().iter().map(|derivation| derivation.artefacts().len()).sum::<usize>(), 1);
        let snapshot = published.partition.value().snapshot();
        let runs = index.records(&snapshot);
        assert_eq!(runs.len(), 1);
        let receipt = runs[0].source_receipt.as_ref().unwrap();
        assert!(receipt.extends(&prior));
        assert_eq!(receipt.suffix_through(), REPLAY_THROUGH.0);
        assert_eq!(receipt.blocks, [0, 1]);
        assert_eq!(receipt.source_rows(), 2);
        let directory = index.term_directory(&snapshot).unwrap();
        assert_eq!(directory.runs(), 1);
        assert!(directory.covers([runs[0].identity().unwrap()]));
        let slug = &snapshot.table_entry(&index.table).unwrap().slug;
        let file = builder.runtime.logical_file(&builder.storage, slug, runs[0], &columns).await.unwrap();
        assert_eq!(file.documents().await.unwrap().into_iter().map(|doc| doc.revision).collect::<Vec<_>>(),
            [text_revision(rtdb_text::Analyzer::Simple, "repaired text"), text_revision(rtdb_text::Analyzer::Simple, "sealed text")]);
    }

    struct RecordedReplay(TableReplay, parking_lot::Mutex<Vec<Vec<i64>>>);

    #[async_trait::async_trait]
    impl TableHistorySource for RecordedReplay {
        async fn visit_table(&self, read: HistoryRead<'_>, visit: &mut HistoryVisitor<'_>) -> Result<Option<HistoryCoverage>> {
            self.1.lock().push(read.blocks.to_vec());
            self.0.visit_table(read, visit).await
        }
    }

    #[tokio::test]
    async fn unmergeable_mixed_pair_replays_once_while_active() {
        let events = ["repaired text", "sealed text"].map(|body| StoredOperation::Put(StructFields::from([("body".into(), Value::Utf8(body.into()))])));
        let source = Arc::new(RecordedReplay(TableReplay(replay_batches(&events)), Default::default()));
        let builder = builder(Arc::new(MemoryStore::default())).with_history(Some(source.clone()));
        let index = LogicalIndex { table: TableRef::new("public", "docs"), id: ArtefactId::new(16_390, "f16"), version: 1, analyzer: rtdb_text::Analyzer::Simple };
        let prior = SourceReceipt { lineage: Some("native/another-log".into()), checkpoint_boundary: Some(-1), suffix_through: Some(5),
            table: Some(index.table.schema_and_table()), shard_range: Some(rtdb_format::search_manifest::FULL_SHARD_RANGE.to_vec()),
            source_rows: Some(1), erase_frontier_digest: Some(Sha256::digest([]).to_vec()), blocks: vec![0], ..Default::default() };
        let repaired = SearchRun { source_receipt: Some(prior), ..recorded_run(&index, 0) };
        let mut inputs = [(index.table.clone(), repaired), (index.table.clone(), recorded_run(&index, 1))];
        let published = replay_partition(&mut inputs, 1);
        let columns = ["body".into()];
        for _ in 0..2 {
            builder.merge_logical_runs(&index, &columns, &published.partition, &published, &CancellationToken::new()).await.unwrap();
        }
        assert_eq!(index.records(&published.partition.value().snapshot()).len(), 2);
        assert_eq!(*source.1.lock(), [vec![0, 1]]);
        assert_eq!(builder.unmergeable.lock().len(), 1);
        assert!(published.records.lock().is_empty());

        use rtdb_index::artefact::ArtefactBuilder;
        builder.maintain_independent(&published.partition, &published, TEST_STORAGE, &CancellationToken::new()).await.unwrap();

        assert!(index.records(&published.partition.value().snapshot()).is_empty());
        assert_eq!(builder.unmergeable.lock().len(), 0);
    }

    #[tokio::test]
    async fn unmergeable_overflow_rotates_replays_across_ordered_sweeps() {
        let source = Arc::new(RecordedReplay(TableReplay(Vec::new()), Default::default()));
        let builder = builder(Arc::new(MemoryStore::default())).with_history(Some(source.clone()));
        let index = LogicalIndex { table: TableRef::new("public", "docs"), id: ArtefactId::new(16_390, "f16"), version: 1, analyzer: rtdb_text::Analyzer::Simple };
        let last = MAX_UNMERGEABLE_PAIRS as i64 + 1;
        let mut inputs = (0..=last).map(|block| {
            let mut run = recorded_run(&index, block);
            if block % 2 == 0 {
                run.source_receipt = Some(SourceReceipt { lineage: Some("native/log".into()), checkpoint_boundary: Some(-1),
                    suffix_through: Some(5), table: Some(index.table.schema_and_table()),
                    shard_range: Some(rtdb_format::search_manifest::FULL_SHARD_RANGE.to_vec()), source_rows: Some(1),
                    erase_frontier_digest: Some(Sha256::digest([]).to_vec()), blocks: vec![block], ..Default::default() });
            }
            (index.table.clone(), run)
        }).collect::<Vec<_>>();
        let published = replay_partition(&mut inputs, last as u64);
        let columns = ["body".into()];
        let cancellation = CancellationToken::new();

        builder.merge_logical_runs(&index, &columns, &published.partition, &published, &cancellation).await.unwrap();
        assert_eq!(source.1.lock().len(), last as usize);

        for _ in 0..2 {
            builder.merge_logical_runs(&index, &columns, &published.partition, &published, &cancellation).await.unwrap();
        }

        assert_eq!(source.1.lock()[last as usize..], [vec![last - 2, last - 1], vec![last - 3, last - 2]]);
    }

    #[tokio::test]
    async fn unmergeable_pair_is_removed_when_either_input_retires() {
        let index = LogicalIndex { table: TableRef::new("public", "docs"), id: ArtefactId::new(16_390, "f16"), version: 1, analyzer: rtdb_text::Analyzer::Simple };
        let runs = [0, 1].map(|block| recorded_run(&index, block));
        let pair = runs.each_ref().map(|run| run.identity().unwrap());

        for (retired, surviving) in [(0, 1), (1, 0)] {
            let mut inputs = runs.clone().map(|run| (index.table.clone(), run));
            let published = replay_partition(&mut inputs, 1);
            let mut memo = UnmergeablePairs::default();
            memo.insert(&index, pair);
            memo.retain_active(published.partition.value().trie_catalog());
            assert!(memo.touch(&index, pair));

            let retiring = run_object(&inputs[retired].1).unwrap();
            retire_runs(&published, &published.partition.value(), &index.table, vec![retiring]).await.unwrap();

            let snapshot = published.partition.value().snapshot();
            assert_eq!(index.records(&snapshot), [&inputs[surviving].1]);
            memo.retain_active(snapshot.trie_catalog());
            assert_eq!(memo.len(), 0);
        }
    }

    #[test]
    fn unmergeable_pairs_are_bounded_across_generations() {
        let index = LogicalIndex { table: TableRef::new("public", "docs"), id: ArtefactId::new(16_390, "f16"), version: 1, analyzer: rtdb_text::Analyzer::Simple };
        let second_index = LogicalIndex { version: 2, ..index.clone() };
        let pair = |value: usize| {
            let mut right = [0; 32];
            right[..8].copy_from_slice(&(value as u64).to_be_bytes());
            [[0; 32], right]
        };
        let mut memo = UnmergeablePairs::default();
        for value in 1..=MAX_UNMERGEABLE_PAIRS {
            memo.insert(&index, pair(value));
            assert!(memo.len() <= MAX_UNMERGEABLE_PAIRS);
        }

        memo.insert(&second_index, pair(0));

        assert_eq!(memo.len(), MAX_UNMERGEABLE_PAIRS);
        assert!(memo.touch(&second_index, pair(0)));
        assert!(!memo.touch(&index, pair(MAX_UNMERGEABLE_PAIRS)));
        memo.insert(&index, pair(MAX_UNMERGEABLE_PAIRS));
        assert_eq!(memo.len(), MAX_UNMERGEABLE_PAIRS);
        assert!(!memo.touch(&second_index, pair(0)));
        assert!(memo.touch(&index, pair(MAX_UNMERGEABLE_PAIRS)));
        assert!(memo.touch(&index, pair(1)));
    }

    #[tokio::test]
    async fn a_new_run_publishes_on_its_own_source_trie_under_a_fresh_object() {
        let index = LogicalIndex { table: TableRef::new("public", "docs"), id: ArtefactId::new(16_390, "f16"), version: 1, analyzer: rtdb_text::Analyzer::Simple };
        let published = published_partition(&BTreeSet::from([index.table.clone()]), &mut [], 1);
        let builder = builder(Arc::new(MemoryStore::default()));
        let planned = published.partition.value();
        let slug = planned.snapshot().table_entry(&index.table).unwrap().slug.clone();
        let cancellation = CancellationToken::new();
        let prepared = write_run(&builder, &index, &slug, 0).await.unwrap();
        let change = builder.directory_change(&index, &["body".into()], &planned.snapshot(), prepared, Vec::new(), &cancellation).await.unwrap();

        builder.publish_change(&published, &planned, &index, change).await.unwrap();

        let record = published.records.lock().pop().unwrap();
        assert!(record.retirements().is_empty());
        let source = published.files.lock()[&index.table][0].data.as_ref().and_then(|data| data.name.clone());
        assert_eq!(record.derivations().iter().map(|derivation| Some(publication::ObjectName::from(derivation.trie()))).collect::<Vec<_>>(), [source]);
        let snapshot = published.partition.value().snapshot();
        let runs = index.records(&snapshot);
        assert_eq!(runs.iter().map(|run| run.blocks.clone()).collect::<Vec<_>>(), [vec![0]]);
        assert!(builder.store.head(&ObjectKey::new(runs[0].object_key().unwrap()).unwrap()).await.is_ok());
        assert!(index.term_directory(&snapshot).unwrap().covers([runs[0].identity().unwrap()]));
    }

    use object_store::{ClientOptions, StaticCredentialProvider, aws::AmazonS3Builder, azure::MicrosoftAzureBuilder,
        client::{HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService},
        gcp::{GcpCredential, GoogleCloudStorageBuilder}};
    use rtdb_storage::{disk_cache::DiskCache, remote::RemoteStore};

    #[derive(Clone, Copy, Debug)]
    struct NoProviderRequests;

    impl HttpConnector for NoProviderRequests {
        fn connect(&self, _: &ClientOptions) -> object_store::Result<HttpClient> { Ok(HttpClient::new(*self)) }
    }

    #[async_trait::async_trait]
    impl HttpService for NoProviderRequests {
        async fn call(&self, request: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
            panic!("Unsupported search staging sent a provider request: {}", request.method());
        }
    }

    fn builder(store: Arc<dyn ObjectStore>) -> SearchBuilder {
        let budget = rtdb_types::MemoryBudget::new(64 << 20);
        SearchBuilder::new("xtdb".into(), store.clone(), Arc::new(BufferPool::new(store, 1 << 20)), budget,
            Arc::new(|| Timestamp(0).into()), crate::SearchRuntime::with_logical_search(1 << 20))
    }

    async fn write_run(builder: &SearchBuilder, index: &LogicalIndex, slug: &TableSlug, source: i64) -> Result<PreparedLogicalRun> {
        let document = LogicalDocument { iid: Iid([1; 16]), field: 0, revision: text_revision(rtdb_text::Analyzer::Simple, "test"),
            sql_id: Some(1), tokens: rtdb_text::Analyzer::Simple.analyze("test"), position: (Timestamp(1), None, 1) };
        let contents = RunContents { documents: vec![document], ..Default::default() };
        let run = RunDocuments {
            blocks: vec![source], rebuild: 0, source_rows: 1, contents, indexing: builder.memory.reserve(indexing_allowance(0))?, source_receipt: None,
        };
        builder.store_documents(index, &["body".into()], slug, run, &CancellationToken::new()).await
    }

    #[tokio::test]
    async fn logical_search_staging_refuses_classic_cloud_stores_before_provider_io() {
        let provider = NoProviderRequests;
        let clients: [(&str, Arc<dyn object_store::ObjectStore>); 3] = [
            ("S3", Arc::new(AmazonS3Builder::new().with_bucket_name("search-fixture").with_region("us-east-1")
                .with_skip_signature(true).with_http_connector(provider).build().unwrap())),
            ("GCS", Arc::new(GoogleCloudStorageBuilder::new().with_bucket_name("search-fixture")
                .with_credentials(Arc::new(StaticCredentialProvider::new(GcpCredential { bearer: String::new() })))
                .with_http_connector(provider).build().unwrap())),
            ("Azure", Arc::new(MicrosoftAzureBuilder::new().with_account("searchfixture").with_container_name("search-fixture")
                .with_skip_signature(true).with_http_connector(provider).build().unwrap())),
        ];
        let cache_dir = tempfile::tempdir().unwrap();
        let cache = DiskCache::open(cache_dir.path(), 1 << 20, rtdb_types::MemoryBudget::new(1 << 20)).unwrap();
        for (backend, client) in clients {
            let prefix = ObjectKey::new("v06").unwrap();
            let remote = RemoteStore::new_in(client, Some(prefix), IoRegion::new()).with_catalog_ledger().unwrap();
            let store = cache.scope(ObjectKey::new(backend).unwrap(), Arc::new(remote)).unwrap();
            assert!(!builder(store).can_stage_logical().await.unwrap(), "{backend}");
        }
    }

    #[tokio::test]
    async fn logical_search_staging_retains_local_and_volatile_writers() {
        let directory = tempfile::tempdir().unwrap();
        let local = LocalStore::open(directory.path()).unwrap();
        assert!(!builder(Arc::new(local)).can_stage_logical().await.unwrap());
        let local = LocalStore::open(directory.path()).unwrap().with_catalog_ledger(StorageEpoch(0), rtdb_format::keys::is_compacted_primary_file);
        let index = LogicalIndex { table: TableRef::new("public", "docs"), id: ArtefactId::new(16_390, "f16"), version: 1, analyzer: rtdb_text::Analyzer::Simple };
        let slug = TableSlug::recorded("public$docs").unwrap();
        for builder in [builder(Arc::new(local)), builder(Arc::new(MemoryStore::default()))] {
            assert!(builder.can_stage_logical().await.unwrap());
            let prepared = write_run(&builder, &index, &slug, 0).await.unwrap();
            let bytes = std::fs::read(&prepared.file.path).unwrap();
            assert_eq!(bytes.len() as i64, prepared.run.file_size());
            let digest: [u8; 32] = Sha256::digest(&bytes).into();
            assert_eq!(prepared.run.identity().unwrap(), digest);
        }
    }

    #[test]
    fn arrow_build_forward_witnesses_keep_the_standalone_bytes() -> Result<()> {
        use rtdb_format::{data::{EventBatch, StoredEvent, StoredOperation, build_event_batch}, entity_history::HistoryWriter};
        use rtdb_types::{EventOrigin, LogicalType, ScalarType, StructFields, Value};

        let memory = rtdb_columnar::MemoryBudget::new(8 << 20);
        let columns = ["body".to_owned(), "absent".to_owned()];
        let text = "AΣ İ audit audit";
        let rows = [StoredEvent { position: None, origin: Some(EventOrigin::at([7; 16], 1, Pos(0))), commit_position: 0,
            entity_key: None, iid: Iid([1; 16]), system_from: Timestamp(2), valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([("body".into(), Value::Utf8(text.into()))])) }];
        let fields = StructFields::from([("body".into(), LogicalType::Scalar(ScalarType::Utf8))]);
        let batch = build_event_batch(&rows, Some(fields), None)?;
        let events = EventBatch::new(batch.clone())?;
        let page = ArrowSearchPage { events: EventBatch::new(batch.clone())?, analyzer: rtdb_text::Analyzer::Simple,
            _owned: rtdb_columnar::OwnedBatch::new(batch, &memory)?, with_identity: false,
            seal: None, mode: BuildMode::Postings };
        let owner = [9; 32];
        let forward = RefCell::new(Some(ForwardOutput::new(owner, &memory)?));
        let mut posting = PostingPage { page, number: 3, columns: columns.len(), forward: &forward,
            revisions: Vec::new(), _scratch: Some(memory.reserve(4096)?) };
        let indexed = posting.row(0, &columns)?;
        assert_eq!(indexed.revisions, [Some(revision_of(rtdb_text::Analyzer::Simple, indexed.values[0].as_ref().unwrap())), None]);
        posting.complete();
        let merged = forward.into_inner().unwrap().finish()?;

        let mut previous = HistoryWriter::new(Vec::new(), owner, &memory)?;
        previous.append_forward(3, &events, &columns, |text| Ok(match text {
            rtdb_format::data::PutText::Utf8(text) => Some(revision_of(rtdb_text::Analyzer::Simple, &rtdb_text::Analyzer::Simple.analyze(text))),
            _ => None,
        }))?;
        let (previous, root) = previous.finish()?;
        assert_eq!(merged.root_bytes(), root.encode());
        assert_eq!(std::fs::read(merged.path()).map_err(fault)?, previous);
        Ok(())
    }

    #[test]
    fn an_erase_scrubs_older_text_and_keeps_later_reuse_at_the_same_system_time() {
        let iid = Iid([1; 16]);
        let document = |text: &str, position| LogicalDocument {
            iid, sql_id: None, field: 0, revision: text_revision(rtdb_text::Analyzer::Simple, text), tokens: rtdb_text::Analyzer::Simple.analyze(text), position
        };
        let mut documents = vec![document("shared text", (Timestamp(1), None, 0)),
            document("old text", (Timestamp(2), None, 2)), document("shared text", (Timestamp(2), None, 4))];
        assert!(scrub_documents(&mut documents, &Erases::from([(iid, (Timestamp(2), None, 3))])));
        assert_eq!(documents.len(), 1);
        assert_eq!(documents[0].revision, text_revision(rtdb_text::Analyzer::Simple, "shared text"));
        assert_eq!(documents[0].position, (Timestamp(2), None, 4));
    }
}
