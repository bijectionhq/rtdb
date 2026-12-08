use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use async_trait::async_trait;
use rtdb_plan::{BinaryOp, Expr, ScalarId};
use rtdb_query::{IndexAccess, IndexAsk, IndexSupport, MatchAsk, Narrowing as IndexNarrowing, ScanRequest};
use rtdb_query_scan::CandidateIids;
use rtdb_text::Query;
use rtdb_value::{
    error::{Anomaly, AnomalyCategory, Result},
    id::Iid,
};

use crate::{
    SearchDefinition,
    file::{Posting, SearchReceipt, match_phrase, posting_meets_bounds, read_term_header, read_term_postings, spec_digest},
    plugin::{SEARCH_FORMAT, SEARCH_KIND, SearchSpec},
    runtime::LiveMatchQuery,
};

/// Narrows a scan with a `MATCH` predicate to candidate IIDs from Format 17 packed `CowTree` search files
/// and Residency-backed live postings (Pass K §2, `dev/doc/fts.allium`).
pub struct SearchAccelerator {
    /// Above this many candidates the scan declines narrowing and runs unnarrowed.
    pub max_candidates: usize,
    runtime: Arc<crate::SearchRuntime>,
}

impl SearchAccelerator {
    pub fn with_runtime(runtime: Arc<crate::SearchRuntime>) -> Self {
        Self {
            max_candidates: 100_000,
            runtime,
        }
    }

    pub fn new(stager: &'static dyn rtdb_unit_store::artefact_io::ArtefactStager) -> Self {
        Self::with_runtime(crate::SearchRuntime::new(256 << 20, stager))
    }
}

pub(crate) fn search_cancelled() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Interrupted,
        "rtdb.search/cancelled",
        "Search operation cancelled",
    )
}

fn match_conjuncts<'a>(
    scan: &'a rtdb_plan::Scan,
    expression: &'a Expr,
    found: &mut Vec<(&'a str, &'a Expr, rtdb_text::Analyzer)>,
) {
    let name = |id: &rtdb_plan::ColumnId| {
        scan.columns
            .iter()
            .find(|field| field.id == *id)
            .map(|field| field.name.as_str())
    };
    match expression {
        Expr::Binary {
            op: BinaryOp::And,
            left,
            right,
        } => {
            match_conjuncts(scan, left, found);
            match_conjuncts(scan, right, found);
        }
        Expr::Call { dispatch, args, .. }
            if dispatch.scalar_id() == ScalarId::Match && matches!(args.len(), 2 | 3) =>
        {
            if let Some(column) = match &args[0] {
                Expr::Column { id, .. } => name(id),
                _ => None,
            } && let Ok(analyzer) = rtdb_plan::call_analyzer(dispatch.scalar_id(), args)
            {
                found.push((column, &args[1], analyzer));
            }
        }
        Expr::Column { id, .. } => {
            if let Some(evaluated) = scan.access.matches().iter().find(|e| e.id == *id) {
                found.push((&evaluated.column, &evaluated.query, evaluated.analyzer));
            }
        }
        _ => {}
    }
}

#[async_trait]
impl IndexAccess for SearchAccelerator {
    fn serves(&self, ask: &IndexAsk<'_>) -> IndexSupport {
        match ask {
            IndexAsk::Match(MatchAsk::Candidates) => IndexSupport::Snapshot,
            _ => IndexSupport::Unsupported,
        }
    }

    async fn narrow<'a>(
        &'a self,
        request: ScanRequest<'a>,
        ask: &IndexAsk<'_>,
    ) -> Result<Option<IndexNarrowing<'a>>> {
        match ask {
            IndexAsk::Match(MatchAsk::Candidates) => self.nominate(&request).await,
            _ => Ok(None),
        }
    }
}

impl SearchAccelerator {
    async fn definition(
        &self,
        request: &ScanRequest<'_>,
        column: &str,
        analyzer: rtdb_text::Analyzer,
    ) -> Result<Option<SearchDefinition>> {
        let definitions = self
            .runtime
            .definitions(
                request.database,
                request.read,
                request.memory,
                request.current_time,
                request.cancellation,
            )
            .await?;
        let table = &request.scan.table.name.table;
        Ok(definitions
            .iter()
            .find(|def| def.serves(table, column, analyzer))
            .cloned())
    }

    async fn match_definition<'a>(
        &self,
        request: &ScanRequest<'a>,
    ) -> Result<Option<(&'a str, Arc<rtdb_query_scan::PreparedSearchQuery>, SearchDefinition)>> {
        let scan = request.scan;
        let mut conjuncts = Vec::new();
        for predicate in &scan.predicates {
            match_conjuncts(scan, predicate, &mut conjuncts);
        }
        for (column, query, analyzer) in conjuncts {
            let Some(query) = request.constants.search_query(query, analyzer).await? else {
                continue;
            };
            if let Some(definition) = self
                .definition(request, column, query.query().analyzer())
                .await?
            {
                return Ok(Some((column, query, definition)));
            }
        }
        Ok(None)
    }

    async fn nominate<'a>(&self, request: &ScanRequest<'_>) -> Result<Option<IndexNarrowing<'a>>> {
        let Some((column, prepared, definition)) = self.match_definition(request).await? else {
            return Ok(None);
        };
        let query = prepared.query();
        if query.terms().is_empty() {
            return Ok(Some(IndexNarrowing::Candidates(CandidateIids::from_set(
                BTreeSet::new(),
                request.memory,
            )?)));
        }
        if request.snapshot.trie_catalog().fork_capped() {
            return Ok(None);
        }
        let Some(col_idx) = definition
            .columns
            .iter()
            .position(|c| c == column)
            .and_then(|idx| u16::try_from(idx).ok())
        else {
            return Ok(None);
        };
        let table = &request.scan.table.name.table;
        let Some(entry) = request.snapshot.table_catalog().entry(table) else {
            return Ok(None);
        };
        let spec_bytes = SearchSpec {
            analyzer: definition.analyzer,
            history: definition.history,
        }
        .encode();
        let expected_digest = spec_digest(&definition.columns, &spec_bytes);

        let tries = request.snapshot.trie_catalog().current_tries(table);
        let mut owners = Vec::with_capacity(tries.len());
        for trie in tries {
            let resolved_view = trie.owner_view();
            let Some(record) = trie.artefacts.iter().find(|record| {
                record.kind() == SEARCH_KIND.as_str()
                    && record.typed_format_generation() == Some(SEARCH_FORMAT)
                    && record.definition_version() == definition.version
                    && record.owner_view() == resolved_view
            }) else {
                return Ok(None);
            };
            let Ok(receipt) = SearchReceipt::decode(record.stats()) else {
                return Ok(None);
            };
            if receipt.spec_digest != expected_digest {
                return Ok(None);
            }
            let object = trie.artefact_key(&entry.slug, record)?;
            owners.push((object, receipt));
        }

        let mut candidates = BTreeSet::new();
        for (object, receipt) in owners {
            if request.cancellation.is_cancelled() {
                return Err(search_cancelled());
            }
            let Some(root) = &receipt.root else {
                continue;
            };
            let Some(owner_iids) = self
                .owner_candidates(request, object, root, col_idx, query)
                .await?
            else {
                return Ok(None);
            };
            candidates.extend(owner_iids);
            if candidates.len() > self.max_candidates {
                return Ok(None);
            }
        }

        candidates.extend(self.live_candidates(request, column, query)?);
        if candidates.len() > self.max_candidates {
            return Ok(None);
        }
        Ok(Some(IndexNarrowing::Candidates(CandidateIids::from_set(
            candidates,
            request.memory,
        )?)))
    }

    async fn owner_candidates(
        &self,
        request: &ScanRequest<'_>,
        object: rtdb_blob::key::ObjectKey,
        root: &rtdb_format::cow_page::RootRef,
        col_idx: u16,
        query: &Query,
    ) -> Result<Option<BTreeSet<Iid>>> {
        let mut headers = Vec::with_capacity(query.terms().len());
        for (term_idx, term) in query.terms().iter().enumerate() {
            match read_term_header(
                request.storage,
                object.clone(),
                root,
                col_idx,
                term,
                request.memory,
            )
            .await
            {
                Ok(Some(header)) => headers.push((term_idx, term.as_str(), header)),
                Ok(None) => return Ok(Some(BTreeSet::new())),
                Err(error)
                    if matches!(
                        error.kind,
                        rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::MissingObject) | rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::CorruptObject)
                    ) =>
                {
                    return Ok(None);
                }
                Err(error) => return Err(error),
            }
        }
        headers.sort_by_key(|(_, _, header)| header.doc_freq);
        if let Some((_, _, rarest)) = headers.first()
            && rarest.doc_freq as usize > self.max_candidates
        {
            return Ok(None);
        }

        let mut loaded = Vec::with_capacity(headers.len());
        for (term_idx, term, _) in headers {
            match read_term_postings(
                request.storage,
                object.clone(),
                root,
                col_idx,
                term,
                request.memory,
            )
            .await
            {
                Ok(Some((_, postings))) => loaded.push((term_idx, postings)),
                Ok(None) => return Ok(Some(BTreeSet::new())),
                Err(error)
                    if matches!(
                        error.kind,
                        rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::MissingObject) | rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::CorruptObject)
                    ) =>
                {
                    return Ok(None);
                }
                Err(error) => return Err(error),
            }
        }

        let mut by_iid: BTreeMap<Iid, Vec<Option<&Posting>>> = BTreeMap::new();
        for posting in &loaded[0].1 {
            if !posting_meets_bounds(posting, request.bounds) {
                continue;
            }
            let slots = by_iid
                .entry(posting.iid)
                .or_insert_with(|| vec![None; query.terms().len()]);
            slots[loaded[0].0] = Some(posting);
        }
        for (term_idx, postings) in &loaded[1..] {
            for posting in postings {
                if !posting_meets_bounds(posting, request.bounds) {
                    continue;
                }
                if let Some(slots) = by_iid.get_mut(&posting.iid) {
                    slots[*term_idx] = Some(posting);
                }
            }
        }

        let mut matched = BTreeSet::new();
        for (iid, slots) in by_iid {
            if slots.iter().any(Option::is_none) {
                continue;
            }
            let phrase_ok = query.phrases().iter().all(|phrase| {
                let list: Option<Vec<&Posting>> = phrase
                    .iter()
                    .map(|word| {
                        let idx = query.terms().iter().position(|t| t == word)?;
                        slots[idx]
                    })
                    .collect();
                list.is_some_and(|postings| match_phrase(&postings))
            });
            if phrase_ok {
                matched.insert(iid);
                if matched.len() > self.max_candidates {
                    return Ok(None);
                }
            }
        }
        Ok(Some(matched))
    }

    fn live_candidates(
        &self,
        request: &ScanRequest<'_>,
        column: &str,
        query: &Query,
    ) -> Result<BTreeSet<Iid>> {
        let mut candidates = BTreeSet::new();
        for segment in request.snapshot.iter_segments(&request.scan.table.name.table) {
            self.runtime.visit_live_matches_at(
                LiveMatchQuery {
                    snapshot: Some(request.snapshot),
                    storage: Some(request.storage),
                    database: request.database,
                    segment,
                    column,
                    query,
                    phrases: true,
                },
                request.cancellation,
                |row_idx, _| {
                    let row = segment.row(row_idx)?;
                    let header = row.batch.view().borrow_event(row.row)?.header();
                    if header.valid_time.lower().0 < request.bounds.valid_time.upper().0
                        && header.valid_time.upper().0 > request.bounds.valid_time.lower().0
                        && header.system_from.0 < request.bounds.system_time.upper().0
                    {
                        candidates.insert(header.iid);
                    }
                    Ok(candidates.len() <= self.max_candidates)
                },
            )?;
        }
        Ok(candidates)
    }
}
