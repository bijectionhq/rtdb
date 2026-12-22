//! Durable sections and row histories pinned for the passive typed engine.

mod strict_scan;
pub use strict_scan::ScanPage;
pub(crate) use strict_scan::read_strict_scan_at;

use rtdb_value::timestamp::Timestamp;
use std::{collections::{BTreeMap, BTreeSet}, num::{NonZeroU32, NonZeroUsize}, sync::Arc};

use async_trait::async_trait;
use crate::{
    delivery::{AnswerRead, DeliveryGrant},
    ordered_reads::{IndexSections, OrderedRanges, OrderedSeek, text_statistics},
    read::ReadAdmission,
    read_capture::CapturedHead,
    read_files::{DatabaseFiles, ReadBudget},
    visibility::visibility_at_cut,
};
use rtdb_format::event::{EventRef, StoredEvent, StoredOperation};
use rtdb_tx::typed::{cells, derive::{RoutedDerivation, TypedDerivation}};
use rtdb_fold_persisted::index::{SectionCoverage as PersistedCoverage, require_read_owner, section_coverage};
use rtdb_fold_persisted::persisted::{ProjectedEvent, RowWindowAllowance};
use rtdb_index::{projection::VersionId, router::CommittedRouter, section::{ScanDirection, SectionKey}};
use rtdb_typed::{
    filter::Predicate,
    interest::{IndexedSelection, RegistrySnapshot, WitnessInterest},
    model::{Defined, ID, Row, TableName, ValidTime, legal_hold_definition},
    ordered_merge::{Candidate, OrderedMerge, order_slices},
    query::Query,
    read::{self, AdapterOrigin, AdapterRow, KeyIndex, OwnerSectionSource, PrimaryWalk, RowWindow, SectionSource, QueryWork, StageProgress, TypedAnswer, unknown_table},
    recorded_answer::RecordedAnswer,
};
use rtdb_value::{
    coord::{Cut as Basis, DatabaseId, TimedCut as Cut},
    error::{Anomaly, Result},
    id::{EntityId, Iid, Place, TableRef, TypedRange},
    index_key::{KeyRange, ordered_place, prefix_range, split_ordered_place, successor},
    place::{row_key, split_key},
    labels::{ReaderScope, RowAccess, Visibility},
    time::{EventHeader, EventOp},
    value::Value,
};
use rtdb_domain::{cell::{CellRange}};
use rtdb_value::cell::{Cell};
use tokio_util::sync::CancellationToken;

use crate::feeds::{AdapterChanges, AdapterChangesRequest};

/// The answer of each query at one cut, with the census register in force there, and when asked for, the SHA-256 of
/// the stored frame committed at the cut's position (none at position zero, whose anchor is the genesis).
/// `work` is read off the same view as the answers, in request order when asked for.
#[derive(Debug)]
pub struct AdapterRows {
    custody: Option<rtdb_unit_store::ephemeral::WitnessBatch>,
    pub cut: Cut,
    /// The serving head's keeper-witnessed lower bound on now, whatever `cut` is.
    pub witnessed_lo: Option<Timestamp>,
    pub incarnation: u64,
    /// One owner can supply complete ordered commit evidence for this cut.
    pub local_sections: bool,
    /// The selected owner registers joined with the masks captured during admission.
    pub custody_edep: Option<u64>,
    pub register: rtdb_format::census::CensusRegister,
    pub answers: Vec<TypedAnswer>,
    /// Zero-copy columnar Arrow row pages (by query index) for eligible primary/scan queries.
    pub columnar_answers: BTreeMap<usize, rtdb_typed::read::ColumnarRows>,
    pub recorded_answers: Vec<Option<RecordedAnswer>>,
    pub fuse_records: BTreeMap<usize, Vec<Option<RecordedAnswer>>>,
    pub frame_digest: Option<[u8; 32]>,
    pub exact_seal: Option<rtdb_log::writer_seal::WriterSeal>,
    pub read_bindings: Vec<rtdb_typed::read::ReadBinding>,
    pub scan: Option<ScanPage>,
    /// Catalog publications captured for Describe, including all held placed owners.
    pub coverage_publications: Vec<(u32, rtdb_value::coord::Version)>,
    pub frame: Option<rtdb_log::sealed_frame::FrameProof>,
    /// Opt-in keyless audit proofs populated ONLY when `AdapterReadEvidence::Audit` is requested.
    pub audit: Option<rtdb_history::audit::ReadAuditEvidence>,
    pub work: Vec<QueryWork>,
    pub global_generations: Option<rtdb_typed::submit::GlobalGenerationsAt>,
    /// Holds the read's memory admission through response projection.
    pub memory: Arc<ReadBudget>,
}

/// Exact index-coverage & late-materialization execution counters for observability and verification.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct IndexCoverageStats {
    /// Base-table page reads performed (persisted pages decoded + non-empty live-segment row seeks).
    pub base_table_page_reads: u64,
    /// Base-table row versions fetched and hydrated.
    pub base_table_rows_fetched: u64,
    /// Index sections considered before pruning.
    pub index_sections_considered: u64,
    /// Index sections pruned in O(1) via [`rtdb_index::zone_map::SectionZoneMap`].
    pub index_sections_pruned_zone_map: u64,
    /// Index entries examined across active sections.
    pub index_entries_scanned: u64,
    /// Subset of entries scanned solely for count erasure evidence.
    pub custody_entries: u64,
    /// Per-query chosen sealed [`rtdb_index::coverage::IndexCoveragePlan`], in query order.
    pub plans: Vec<Option<rtdb_index::coverage::IndexCoveragePlan>>,
}

/// Read options controlling audit-proof enforcement, page byte ceilings, and covering/late-materialization execution.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TypedReadOptions {
    /// When `true`, forces base-table materialization so keyless audit proofs have full row images.
    pub require_audit_proof: bool,
    /// Whether to record `Guard::Answer` observations.
    pub record_answers: bool,
    /// Whether to populate zero-copy columnar Arrow batches.
    pub prefer_columnar: bool,
    /// Optional caller ceiling on each materialized output page (rows plus side metadata).
    /// Does not clamp internal corpus index scanning.
    pub max_page_bytes: Option<u64>,
}

impl AdapterRows {
    /// Bind the admission to the outputs of this evaluation, including fused components.
    /// The public rows may subsequently be projected or rearranged for the wire.
    pub(crate) async fn bind_answers(
        &mut self, tokens: &crate::read_tokens::ReadTokens, admission: rtdb_unit_store::ephemeral::WitnessAdmission, head: &CapturedHead,
    ) -> Result<()> {
        let mut handles = BTreeSet::new();
        for answer in self.recorded_answers.iter().chain(self.fuse_records.values().flatten()).flatten() {
            head.fold().check_answer_erasure(answer.erasure())?;
            handles.insert(answer.record_parts()?.0);
        }
        if !handles.is_empty() { self.custody = Some(tokens.reserve_answers(admission, handles).await?); }
        Ok(())
    }

    /// Confirm the generation and floor after all conditional fills and before replying.
    pub async fn confirm_answers(&self, tokens: &crate::read_tokens::ReadTokens) -> Result<()> {
        if let Some(batch) = &self.custody { tokens.confirm_answers(batch).await?; }
        Ok(())
    }

    pub async fn hold_answer(
        &mut self, tokens: &crate::read_tokens::ReadTokens, answer: &rtdb_typed::recorded_answer::RecordedAnswer,
    ) -> Result<rtdb_typed::recorded_answer::AnswerObservation> {
        use rtdb_index::read_token::{AnswerReadToken, TokenPayload};
        let admission = self.custody.as_mut().ok_or_else(AnswerReadToken::invalid)?;
        tokens.seal_answer(admission, answer).await
    }

    /// Answers `queries` at the head or at `at` using the direct zero-copy Arrow columnar pipeline
    /// for eligible primary row queries (no `EventBatch -> Row -> RecordBatch` double-marshaling).
    pub async fn read_typed_columnar(
        head: &CapturedHead, storage: &DatabaseFiles, queries: &[Query], at: Option<u64>, scope: &ReaderScope,
        record_answers: bool, work: impl Into<read::ReadReport>,
    ) -> Result<Self> {
        read_typed_columnar(head, storage, queries, at, scope, record_answers, work).await
    }

    /// Columnar typed read honoring an optional caller `max_page_bytes` output ceiling.
    #[allow(clippy::too_many_arguments)]
    pub async fn read_typed_columnar_bounded(
        head: &CapturedHead, storage: &DatabaseFiles, queries: &[Query], at: Option<u64>, scope: &ReaderScope,
        record_answers: bool, max_page_bytes: Option<u64>, work: impl Into<read::ReadReport>,
    ) -> Result<Self> {
        let cut = crate::ordered_reads::adapter_read_cut(head, storage, at).await?;
        let register = match at {
            Some(position) => head.census_register_at(position).clone(),
            None => head.census_register().clone(),
        };
        let options = TypedReadOptions {
            record_answers,
            prefer_columnar: true,
            max_page_bytes,
            ..Default::default()
        };
        read_typed_at(head, storage, queries, cut, register, scope, options, None, &work.into()).await
    }

    pub(crate) fn canonical_typed_row_bytes(row: &Row, origin: u64) -> Vec<u8> {
        canonical_typed_row_bytes(row, origin)
    }

    pub(crate) fn canonical_columnar_row_bytes(batch: &arrow_array::RecordBatch, row: usize) -> Result<(u64, Vec<u8>)> {
        canonical_columnar_row_bytes(batch, row)
    }

    pub async fn read_typed_with_zone_map_stats(
        head: &CapturedHead, storage: &DatabaseFiles, queries: &[Query], at: Option<u64>, scope: &ReaderScope,
        work: impl Into<read::ReadReport>,
    ) -> Result<(Self, rtdb_fold_persisted::persisted::ZoneMapPruningStats)> {
        read_typed_with_zone_map_stats(head, storage, queries, at, scope, work).await
    }

    pub async fn read_typed_columnar_with_zone_map_stats(
        head: &CapturedHead, storage: &DatabaseFiles, queries: &[Query], at: Option<u64>, scope: &ReaderScope,
        record_answers: bool, work: impl Into<read::ReadReport>,
    ) -> Result<(Self, rtdb_fold_persisted::persisted::ZoneMapPruningStats)> {
        read_typed_columnar_with_zone_map_stats(head, storage, queries, at, scope, record_answers, work).await
    }

    #[cfg(test)]
    pub(crate) fn instant_series_zone_map_query(
        scope: &ReaderScope,
        valid: rtdb_typed::filter::ValidSelect,
        closed_units: Vec<[u8; 32]>,
    ) -> rtdb_format::zone_map::ZoneMapQuery {
        build_instant_series_zone_map_query(scope, valid, closed_units)
    }

    /// Answers `queries` with explicit [`TypedReadOptions`] and returns exact [`IndexCoverageStats`].
    pub async fn read_typed_with_index_stats(
        head: &CapturedHead, storage: &DatabaseFiles, queries: &[Query], at: Option<u64>, scope: &ReaderScope,
        options: TypedReadOptions, work: impl Into<read::ReadReport>,
    ) -> Result<(Self, IndexCoverageStats)> {
        read_typed_with_index_stats(head, storage, queries, at, scope, options, work).await
    }

    /// Checks whether at least one visible row matches `query`, using [`rtdb_index::coverage::IndexCoveragePlan::IndexOnlyExists`]
    /// (zero base-table page reads, short-circuiting at the first live match) whenever sound.
    pub async fn index_exists(
        head: &CapturedHead, storage: &DatabaseFiles, query: &Query, at: Option<u64>, scope: &ReaderScope,
        require_audit_proof: bool,
    ) -> Result<(bool, IndexCoverageStats)> {
        index_exists(head, storage, query, at, scope, require_audit_proof).await
    }
}

/// Answers `queries` at the head, or at the applied position `at` within the history window.
pub async fn read_typed(head: &CapturedHead, storage: &DatabaseFiles, queries: &[Query], at: Option<u64>, scope: &ReaderScope, work: impl Into<read::ReadReport>) -> Result<AdapterRows> {
    let cut = crate::ordered_reads::adapter_read_cut(head, storage, at).await?;
    let register = match at {
        Some(position) => head.census_register_at(position).clone(),
        None => head.census_register().clone(),
    };
    let options = TypedReadOptions { record_answers: true, ..Default::default() };
    read_typed_at(head, storage, queries, cut, register, scope, options, None, &work.into()).await
}

/// Answers `queries` at the head or `at` and returns exact O(1) `RTDBDIR3` zone-map pruning counters.
pub async fn read_typed_with_zone_map_stats(
    head: &CapturedHead, storage: &DatabaseFiles, queries: &[Query], at: Option<u64>, scope: &ReaderScope,
    work: impl Into<read::ReadReport>,
) -> Result<(AdapterRows, rtdb_fold_persisted::persisted::ZoneMapPruningStats)> {
    let cut = crate::ordered_reads::adapter_read_cut(head, storage, at).await?;
    let register = match at {
        Some(position) => head.census_register_at(position).clone(),
        None => head.census_register().clone(),
    };
    let mut stats = rtdb_fold_persisted::persisted::ZoneMapPruningStats::default();
    let options = TypedReadOptions { record_answers: true, ..Default::default() };
    let rows = read_typed_at_mode_inner(
        head, storage, queries, cut, register, scope, options, None, &work.into(), Some(&mut stats), None,
    ).await?;
    Ok((rows, stats))
}

/// Answers `queries` for wire projection using the zero-copy columnar Arrow pipeline for eligible primary/scan queries.
pub async fn read_typed_columnar(
    head: &CapturedHead, storage: &DatabaseFiles, queries: &[Query], at: Option<u64>, scope: &ReaderScope,
    record_answers: bool, work: impl Into<read::ReadReport>,
) -> Result<AdapterRows> {
    let cut = crate::ordered_reads::adapter_read_cut(head, storage, at).await?;
    let register = match at {
        Some(position) => head.census_register_at(position).clone(),
        None => head.census_register().clone(),
    };
    let options = TypedReadOptions { record_answers, prefer_columnar: true, ..Default::default() };
    read_typed_at(head, storage, queries, cut, register, scope, options, None, &work.into()).await
}

/// Columnar variant of [`read_typed_with_zone_map_stats`].
pub async fn read_typed_columnar_with_zone_map_stats(
    head: &CapturedHead, storage: &DatabaseFiles, queries: &[Query], at: Option<u64>, scope: &ReaderScope,
    record_answers: bool, work: impl Into<read::ReadReport>,
) -> Result<(AdapterRows, rtdb_fold_persisted::persisted::ZoneMapPruningStats)> {
    let cut = crate::ordered_reads::adapter_read_cut(head, storage, at).await?;
    let register = match at {
        Some(position) => head.census_register_at(position).clone(),
        None => head.census_register().clone(),
    };
    let mut stats = rtdb_fold_persisted::persisted::ZoneMapPruningStats::default();
    let options = TypedReadOptions { record_answers, prefer_columnar: true, ..Default::default() };
    let rows = read_typed_at_mode_inner(
        head, storage, queries, cut, register, scope, options, None, &work.into(), Some(&mut stats), None,
    ).await?;
    Ok((rows, stats))
}

/// Answers `queries` with explicit [`TypedReadOptions`] and returns exact [`IndexCoverageStats`].
pub async fn read_typed_with_index_stats(
    head: &CapturedHead, storage: &DatabaseFiles, queries: &[Query], at: Option<u64>, scope: &ReaderScope,
    options: TypedReadOptions, work: impl Into<read::ReadReport>,
) -> Result<(AdapterRows, IndexCoverageStats)> {
    let cut = crate::ordered_reads::adapter_read_cut(head, storage, at).await?;
    let register = match at {
        Some(position) => head.census_register_at(position).clone(),
        None => head.census_register().clone(),
    };
    let mut index_stats = IndexCoverageStats::default();
    let rows = read_typed_at_mode_inner(
        head, storage, queries, cut, register, scope, options, None, &work.into(), None, Some(&mut index_stats),
    ).await?;
    Ok((rows, index_stats))
}

/// Checks whether at least one visible row matches `query`, short-circuiting at the first live
/// matching index entry with zero base-table page reads whenever `IndexOnlyExists` is sound.
pub async fn index_exists(
    head: &CapturedHead, storage: &DatabaseFiles, query: &Query, at: Option<u64>, scope: &ReaderScope,
    require_audit_proof: bool,
) -> Result<(bool, IndexCoverageStats)> {
    let cut = crate::ordered_reads::adapter_read_cut(head, storage, at).await?;
    require_read_owner(head.fold(), cut.basis)?;
    let mut admission = storage.read_budget()?;
    if query.section_after.is_some() {
        return Err(Anomaly::from_code(rtdb_typed::errors::INVALID_PREDICATE, "Existence takes a predicate without a section cursor"));
    }
    let names = read::TypedPages::plan(std::slice::from_ref(query)).selected_tables();
    let (mut source, definitions) = open_typed_sections(head, storage, cut, scope, &names, &mut admission).await?;
    let shared_index_stats = Arc::new(std::sync::Mutex::new(IndexCoverageStats::default()));
    source.index_stats = Some(Arc::clone(&shared_index_stats));

    let defined = definitions.get(&query.predicate.table).ok_or_else(|| unknown_table(&query.predicate.table))?;
    query.check(&defined.def).map_err(|msg| Anomaly::from_code(rtdb_typed::errors::INVALID_PREDICATE, msg))?;
    let table = defined.def.table.table_ref();
    let visibility = visibility_at_cut(head, &table, source.cut.basis);
    let access = scope.for_table(visibility.is_some());
    if access == RowAccess::Hidden {
        return Ok((false, IndexCoverageStats::default()));
    }

    // Existence asks about the predicate, regardless of the caller's row projection.
    let mut probe_query = query.clone();
    probe_query.shape = rtdb_typed::query::Shape::Count;
    if let Some(planned) = plan_typed_covering_query(
        head,
        &source,
        defined,
        &probe_query,
        source.cut,
        visibility,
        access,
        require_audit_proof,
        false,
        true,
    ) {
        if let Ok(mut guard) = shared_index_stats.lock() {
            guard.plans.push(Some(planned.plan.clone()));
        }
        match &planned.plan {
            rtdb_index::coverage::IndexCoveragePlan::IndexOnlyExists => {
                let exists = eval_index_only_exists(&source, defined, query, &planned, visibility, access, &mut admission).await?;
                let stats = shared_index_stats.lock().map(|g| g.clone()).unwrap_or_default();
                return Ok((exists, stats));
            }
            rtdb_index::coverage::IndexCoveragePlan::LateMaterialize { .. } if planned.window.is_some() => {
                let exists = eval_late_materialize_exists(
                    &source, defined, query, &planned, visibility, access, require_audit_proof, &mut admission,
                ).await?;
                let stats = shared_index_stats.lock().map(|g| g.clone()).unwrap_or_default();
                return Ok((exists, stats));
            }
            _ => {}
        }
    }

    // A sparse section can be empty before a later match. Preserve any matching secondary
    // ordered index order so existence does not fall back to an unbounded primary scan.
    let project = rtdb_typed::query::Projection::Columns(BTreeSet::new());
    let indexed_order = if read::ordered_rows_admitted(&query.predicate, visibility.map(|v| v.column.as_str()), access)
        && let rtdb_typed::seek::ReadSeek::Ordered { index, .. } =
            rtdb_typed::seek::read_seek(&defined.def, query.predicate.row_filter())
        && let Some(rtdb_typed::model::IndexKind::Ordered { columns }) =
            defined.def.index(&index).map(|i| &i.kind)
    {
        Some(
            columns
                .iter()
                .map(|col| rtdb_typed::filter::OrderKey {
                    column: rtdb_typed::filter::Column::Field(col.clone()),
                    descending: false,
                })
                .collect::<Vec<_>>(),
        )
    } else {
        None
    };
    probe_query.shape = if let Some(order) = indexed_order {
        rtdb_typed::query::Shape::Rows { project, order, limit: 1, after: None }
    } else if query.staged.is_empty() && query.predicate.families.is_empty() && !query.predicate.has_membership() {
        rtdb_typed::query::Shape::PrimaryRows { project, limit: 1, after: None }
    } else {
        rtdb_typed::query::Shape::Rows { project, order: Vec::new(), limit: 1, after: None }
    };
    let probes = std::slice::from_ref(&probe_query);
    let cut = source.cut;
    source.populate_table_zone_maps(probes, &definitions);
    let rows = read::TypedPages::plan(probes).evaluate(
        &mut source, &mut admission, &definitions, cut, scope, head.erasure_fingerprint(),
        head.incarnation_at(head.cut().basis.position()), None, &read::ReadReport::default(),
    ).await?;
    let exists = match rows.answers.first().map(|a| &a.answer) {
        Some(rtdb_typed::query::Answer::Rows { rows, .. }) => !rows.is_empty(),
        Some(rtdb_typed::query::Answer::SectionRows { rows, .. }) if !rows.is_empty() => true,
        _ => return Err(Anomaly::from_code(rtdb_value::errors::ROW_PAGE_UNBOUNDED, "Existence requires a match or a complete empty page")),
    };
    let stats = shared_index_stats.lock().map(|g| g.clone()).unwrap_or_default();
    Ok((exists, stats))
}

fn whole() -> Result<TypedRange> {
    TypedRange::between(&EntityId::Binary(Vec::new()), None)
}

/// The binary ids in `[lo, hi)`, an empty `hi` unbounded above.
fn byte_range((lo, hi): KeyRange) -> Result<TypedRange> {
    let end = (!hi.is_empty()).then(|| EntityId::Binary(hi));
    TypedRange::between(&EntityId::Binary(lo), end.as_ref())
}

async fn seek_limited_ranges(
    captured: &OrderedRanges<'_>, table: &TableRef, ranges: Vec<KeyRange>, wanted: Option<usize>, admission: &mut ReadBudget,
) -> Result<Vec<Vec<(EntityId, Vec<StoredEvent>)>>> {
    let ranges = ranges.into_iter().map(byte_range).collect::<Result<Vec<_>>>()?;
    let seeks: Vec<_> = ranges.iter().map(|range| OrderedSeek { range, reverse: false, wanted }).collect();
    captured.seek(table, &seeks, admission).await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn read_typed_at(
    head: &CapturedHead, storage: &DatabaseFiles, queries: &[Query], cut: Cut,
    register: rtdb_format::census::CensusRegister, scope: &ReaderScope, options: TypedReadOptions,
    tokens: Option<&crate::read_tokens::ReadTokens>, work: &read::ReadReport,
) -> Result<AdapterRows> {
    read_typed_at_mode_inner(head, storage, queries, cut, register, scope, options, tokens, work, None, None).await
}

#[allow(clippy::too_many_arguments)]
async fn read_typed_at_mode_inner(
    head: &CapturedHead, storage: &DatabaseFiles, queries: &[Query], cut: Cut,
    register: rtdb_format::census::CensusRegister, scope: &ReaderScope, options: TypedReadOptions,
    tokens: Option<&crate::read_tokens::ReadTokens>, work: &read::ReadReport,
    stats_out: Option<&mut rtdb_fold_persisted::persisted::ZoneMapPruningStats>,
    index_stats_out: Option<&mut IndexCoverageStats>,
) -> Result<AdapterRows> {
    require_read_owner(head.fold(), cut.basis)?;
    let TypedReadOptions { record_answers, prefer_columnar, require_audit_proof, max_page_bytes } = options;
    read::TypedPages::plan(queries).with_max_page_bytes(max_page_bytes).check()?;
    use rtdb_index::read_token::{AnswerReadToken, TokenPayload};
    use rtdb_typed::count_contributors;

    // A view per evaluation, including shared seeks and answer recording. Never
    // attribute a pool-wide delta to a query or attach raw storage work to a reply.
    let observation = (work.enabled() && matches!(scope, ReaderScope::Unrestricted)
        && tracing::enabled!(target: "rtdb::operator::physical_read", tracing::Level::DEBUG))
        .then(|| {
            let (pool, io) = storage.engine_files().observe_io();
            (DatabaseFiles::from(pool), io)
        });
    let storage = observation.as_ref().map_or(storage, |(files, _)| files);
    let mut admission = storage.read_budget()?;
    let current_incarnation = head.incarnation_at(head.cut().basis.position());
    let version = cut.basis.version();
    if !queries.is_empty() {
        let evidence = head.owner_read_evidence();
        work.observe_cover(evidence.edep_at(version)?)?;
    }
    let mut redemption = match count_contributors::redemption(queries, tokens.is_some())? {
        Some((query, request)) => {
            let tokens = tokens.ok_or_else(AnswerReadToken::invalid)?;
            let observation = tokens.open_count_answer(request, &mut admission).await?;
            head.fold().check_answer_erasure(observation.erasure())?;
            let query = count_contributors::query_at(&observation, query, cut.basis, current_incarnation, scope)?;
            Some(([query], observation, request))
        }
        None => None,
    };
    let original_queries = queries;
    let queries = redemption.as_ref().map_or(original_queries, |(queries, _, _)| queries.as_slice());
    let names = read::TypedPages::plan(queries).selected_tables();
    let home = names.iter().any(|name| head.row_iids(&name.table_ref()).class().is_home())
        .then(|| head.fold().meta.index().edep_at(version)).flatten();
    work.observe_cover(home)?;
    let (mut source, definitions) = open_typed_sections(head, storage, cut, scope, &names, &mut admission).await?;
    let shared_zm_stats = (observation.is_some() || stats_out.is_some()).then(|| {
        Arc::new(std::sync::Mutex::new(rtdb_fold_persisted::persisted::ZoneMapPruningStats::default()))
    });
    let shared_index_stats = (observation.is_some() || index_stats_out.is_some()).then(|| {
        Arc::new(std::sync::Mutex::new(IndexCoverageStats::default()))
    });
    if !record_answers { source.series_purpose = read::series::Purpose::Page; }
    source.zone_map_stats = shared_zm_stats.clone();
    source.index_stats = shared_index_stats.clone();
    let cut = source.cut;
    let erasures = head.erasure_fingerprint();
    let now = || storage.engine_files().monotonic().now().into_std();
    let clock = work.enabled().then_some(&now as read::WorkClock<'_>);
    let incarnation = head.incarnation_at(cut.basis.position());
    if let Some(([query], _, _)) = &mut redemption {
        let defined = definitions.get(&query.predicate.table).ok_or_else(AnswerReadToken::invalid)?;
        count_contributors::rebind_cursor(&source, defined, scope, erasures, current_incarnation, query)?;
    }
    let queries = redemption.as_ref().map_or(original_queries, |(queries, _, _)| queries.as_slice());

    // Partition eligible queries onto:
    //   1. Secondary-index covering (`IndexOnlyCount`, `IndexOnlyExists`, `IndexOnlyProject`) & `LateMaterialize`,
    //   2. Primary zero-copy Arrow columnar pipeline (when `prefer_columnar`),
    //   3. Standard `TypedPages` fallback.
    let mut columnar_answers = BTreeMap::new();
    let (mut result, merged_work) = if redemption.is_some() {
        source.populate_table_zone_maps(queries, &definitions);
        #[allow(unused_mut)]
        let mut result = read::TypedPages::plan(queries)
            .with_max_page_bytes(max_page_bytes)
            .evaluate(
                &mut source, &mut admission, &definitions, cut, scope, erasures, current_incarnation, clock, work,
            ).await?;
        let w = result.work.clone();
        (result, w)
    } else {
        let mut fast_results: BTreeMap<usize, (TypedAnswer, Option<QueryWork>)> = BTreeMap::new();
        let mut fallback_indices = Vec::new();
        let mut fallback_queries = Vec::new();
        let mut recorded_plans: Vec<Option<rtdb_index::coverage::IndexCoveragePlan>> = vec![None; queries.len()];
        let fast_loop: Result<()> = async {
        for (index, query) in queries.iter().enumerate() {
            let mut handled = false;
            if max_page_bytes.is_none()
                && let Some(defined) = definitions.get(&query.predicate.table)
                && !query.is_describe()
                && query.check(&defined.def).is_ok()
                && query.predicate.families.is_empty()
                && !query.predicate.has_membership()
            {
                let table = defined.def.table.table_ref();
                let visibility = visibility_at_cut(head, &table, cut.basis);
                let access = scope.for_table(visibility.is_some());
                let can_record = record_answers && RecordedAnswer::can_record(query);

                // Phase 1: Covering / index-only scans & late materialization on secondary ordered indexes.
                if access != RowAccess::Hidden
                    && let Some(mut planned) = plan_typed_covering_query(
                        head,
                        &source,
                        defined,
                        query,
                        cut,
                        visibility,
                        access,
                        require_audit_proof,
                        can_record,
                        false,
                    )
                {
                    if let Some(after) = &query.section_after {
                        let frame = read::SectionPageCut {
                            cut, scope: scope.read_fingerprint(), erasures, incarnation: current_incarnation,
                        };
                        frame.context(query, &planned.section_key)?;
                        let rtdb_typed::query::SectionPosition::Rows { suffix, place } = &after.position else {
                            return Err(Anomaly::from_code(rtdb_typed::errors::INVALID_PREDICATE, "Expected a row section cursor"));
                        };
                        planned.ordered_page.as_mut().expect("only ordered rows resume here")
                            .after_candidate(suffix.clone(), place.clone());
                    }
                    recorded_plans[index] = Some(planned.plan.clone());
                    let started = clock.map(|now| now());
                    match &planned.plan {
                        rtdb_index::coverage::IndexCoveragePlan::IndexOnlyCount => {
                            let (answer, qwork) = eval_index_only_count(
                                &source,
                                defined,
                                query,
                                &planned,
                                visibility,
                                access,
                                can_record,
                                started,
                                &now,
                                &mut admission,
                            ).await?;
                            fast_results.insert(index, (answer, qwork));
                            handled = true;
                        }
                        rtdb_index::coverage::IndexCoveragePlan::IndexOnlyExists
                        | rtdb_index::coverage::IndexCoveragePlan::IndexOnlyProject { .. } => {
                            let (answer, maybe_col, qwork) = eval_index_only_rows(
                                &source,
                                defined,
                                query,
                                &planned,
                                visibility,
                                access,
                                scope,
                                erasures,
                                current_incarnation,
                                can_record,
                                prefer_columnar,
                                started,
                                &now,
                                &mut admission,
                            ).await?;
                            if let Some(col) = maybe_col {
                                columnar_answers.insert(index, col);
                            }
                            fast_results.insert(index, (answer, qwork));
                            handled = true;
                        }
                        rtdb_index::coverage::IndexCoveragePlan::LateMaterialize {
                            residual_columns,
                            output_columns,
                            ..
                        } if matches!(query.shape, rtdb_typed::query::Shape::Rows { .. })
                            && planned.ordered_page.is_some() =>
                        {
                            let (answer, maybe_col, qwork) = eval_late_materialize_rows(
                                &source,
                                defined,
                                query,
                                &planned,
                                residual_columns,
                                output_columns,
                                visibility,
                                access,
                                scope,
                                erasures,
                                current_incarnation,
                                can_record,
                                prefer_columnar,
                                require_audit_proof,
                                started,
                                &now,
                                &mut admission,
                            ).await?;
                            if let Some(col) = maybe_col {
                                columnar_answers.insert(index, col);
                            }
                            fast_results.insert(index, (answer, qwork));
                            handled = true;
                        }
                        rtdb_index::coverage::IndexCoveragePlan::LateMaterialize { .. }
                            if require_audit_proof
                                && matches!(
                                    query.shape,
                                    rtdb_typed::query::Shape::Count | rtdb_typed::query::Shape::CompleteCount
                                )
                                && planned.window.is_some() =>
                        {
                            let (answer, qwork) = eval_late_materialize_count(
                                &source,
                                defined,
                                query,
                                &planned,
                                visibility,
                                access,
                                require_audit_proof,
                                started,
                                &now,
                                &mut admission,
                            ).await?;
                            fast_results.insert(index, (answer, qwork));
                            handled = true;
                        }
                        _ => {}
                    }
                }

                // Phase 2: Primary zero-copy Arrow columnar pipeline when requested.
                if !handled
                    && prefer_columnar
                    && !require_audit_proof
                    && query.section_after.is_none()
                    && access != RowAccess::Hidden
                    && let Some(plan) = read::PrimaryColumnarPlan::try_new(
                        query,
                        defined,
                        source.reads_point_cells(&table),
                        None,
                    )
                {
                    let started = clock.map(|now| now());
                    let (columnar, erasure, examined) = eval_primary_columnar(
                        &source,
                        &plan,
                        visibility,
                        access,
                        can_record,
                        &mut admission,
                    ).await?;
                    let returned = columnar.num_rows() as u64;
                    let resume = columnar.resume.clone();
                    let query_work = started.map(|started| QueryWork {
                        choice: None,
                        plan: Some(fast_path_plan_receipt(
                            &defined.def,
                            visibility.is_some(),
                            access,
                            scope == &ReaderScope::Unrestricted,
                            rtdb_typed::planning::PlanDomain::Scan,
                            rtdb_typed::planning::PhysicalStrategy::PrimaryColumnarScan,
                            rtdb_typed::planning::SelectionBasis::DeclarativePreference,
                        )),
                        join: None,
                        executor: if query.predicate.row_filter().is_some() {
                            read::Executor::PrimaryArrowFilter
                        } else {
                            read::Executor::PrimaryColumnar
                        },
                        access: read::AccessPath::PrimaryKeySeek,
                        index: None,
                        secondary_index: None,
                        index_entries: 0,
                        rows_examined: examined,
                        rows_returned: returned,
                        ranked_candidates: 0,
                        sections_read: 0,
                        serve_ns: now().saturating_duration_since(started).as_nanos().min(u128::from(u64::MAX)) as u64,
                        exact: true,
                        exact_fallback: None,
                        member_roots: 0,
                    });
                    // Only decode final post-filter post-limit rows when `Guard::Answer` recording needs a digest.
                    // The wire projection (`typed_read_page`) always streams `columnar.batch` directly.
                    let answer_rows = if can_record {
                        decode_wire_batch_to_rows(&defined.def, &columnar.batch)?
                    } else {
                        Vec::new()
                    };
                    let answer = TypedAnswer {
                        def: Arc::new(defined.def.clone()),
                        visibility_column: visibility.map(|v| v.column.clone()),
                        uncovered_fields: defined.uncovered_fields.clone(),
                        answer: rtdb_typed::query::Answer::Rows { rows: answer_rows, resume },
                        section_footprint: None,
                        series_digest: None, row_erasure: erasure,
                        count_contributors: None,
                    };
                    columnar_answers.insert(index, columnar);
                    fast_results.insert(index, (answer, query_work));
                    handled = true;
                }
            }
            if !handled {
                fallback_indices.push(index);
                fallback_queries.push(query.clone());
            }
        }
        Ok(())
        }.await;
        if let Err(error) = fast_loop {
            record_partial_adapter_work(work, queries.len(), &fast_results, &[], &[]);
            return Err(error);
        }
        if let Some(sink) = &shared_index_stats
            && let Ok(mut guard) = sink.lock()
        {
            guard.plans = recorded_plans;
        }
        let mut fallback = if fallback_queries.is_empty() {
            read::ReadResult { answers: Vec::new(), fuse_inputs: BTreeMap::new(), work: Vec::new() }
        } else {
            source.populate_table_zone_maps(&fallback_queries, &definitions);
            let fb_report = read::ReadReport::from(work.enabled());
            match read::TypedPages::plan(&fallback_queries)
                .with_max_page_bytes(max_page_bytes)
                .evaluate(
                    &mut source, &mut admission, &definitions, cut, scope, erasures, current_incarnation, clock, &fb_report,
                ).await {
                Ok(result) => result,
                Err(error) => {
                    record_partial_adapter_work(work, queries.len(), &fast_results, &fallback_indices, &fb_report.refused());
                    return Err(error);
                }
            }
        };
        let mut answers = Vec::with_capacity(queries.len());
        let mut merged_work = Vec::new();
        let mut fuse_inputs = BTreeMap::new();
        let mut fb_answers = fallback.answers.into_iter();
        let mut fb_work = fallback.work.into_iter();
        for (fb_pos, orig_idx) in fallback_indices.iter().enumerate() {
            if let Some(inputs) = fallback.fuse_inputs.remove(&fb_pos) {
                fuse_inputs.insert(*orig_idx, inputs);
            }
        }
        for index in 0..queries.len() {
            if let Some((answer, qwork)) = fast_results.remove(&index) {
                answers.push(answer);
                if let Some(qwork) = qwork {
                    merged_work.push(qwork);
                }
            } else {
                answers.push(fb_answers.next().expect("fallback answer"));
                if let Some(qwork) = fb_work.next() {
                    merged_work.push(qwork);
                }
            }
        }
        if work.enabled() {
            read::record_work(work, &merged_work);
        }
        (read::ReadResult { answers, fuse_inputs, work: merged_work.clone() }, merged_work)
    };

    if let Some(([query], observation, request)) = &redemption {
        let defined = &definitions[&query.predicate.table];
        let answer = &mut result.answers[0];
        answer.count_contributors = Some(count_contributors::page(
            &source, defined, &mut admission, scope, query, cut, answer, observation, request,
        ).await?);
    }
    let records = result.record_pages(
        &source, &mut admission, &definitions, cut, incarnation, scope, queries, record_answers && redemption.is_none(), Ok,
    ).await?;
    if prefer_columnar {
        for (index, answer) in result.answers.iter().enumerate() {
            if answer.def.instant_series()
                && let rtdb_typed::query::Answer::Rows { rows, resume } = &answer.answer
            {
                // Only the authorized page crosses into the adapter schema.
                // Physical blocks may include masked rows, other labels and unit metadata.
                for (row, _) in rows { admission.charge(row.held_bytes() as u64)?; }
                let batch = build_wire_batch_from_rows(&answer.def, rows, None)?;
                columnar_answers.insert(index, read::ColumnarRows { batch, resume: resume.clone() });
            }
        }
    }
    let answers = result.answers;
    let recorded_answers = records.answers;
    let fuse_records = records.components;
    let mut coverage_publications = Vec::new();
    if queries.iter().any(Query::is_describe) {
        coverage_publications.push((rtdb_writer::cut_evidence::HOME_OWNER, head.state().catalog().at()));
    }
    if let (Some((_, io)), Some(zones), Some(index)) = (&observation, &shared_zm_stats, &shared_index_stats)
        && let Ok(zones) = zones.lock() && let Ok(index) = index.lock()
    {
        for (ordinal, report) in merged_work.iter().enumerate() {
            if let Some(choice) = &report.choice {
                tracing::debug!(
                    target: "rtdb::operator::physical_read",
                    ordinal, estimate = ?choice.estimate, choice_reason = ?choice.reason, candidates_costed = choice.costed, candidates_uncosted = choice.uncosted,
                    discarded_bytes = choice.discarded_bytes,
                    access = ?report.access, executor = ?report.executor,
                    rows_examined = report.rows_examined, rows_returned = report.rows_returned,
                    batch_queries = queries.len(),
                    "selected scalar window before residuals, staging and deduplication"
                );
            }
        }
        tracing::debug!(
            target: "rtdb::operator::physical_read",
            queries = queries.len(), io = ?io,
            pages_considered = zones.pages_considered, pages_skipped = zones.pages_skipped,
            base_candidates = index.base_table_rows_fetched,
            index_sections = index.index_sections_considered, index_pruned = index.index_sections_pruned_zone_map,
            index_entries = index.index_entries_scanned, custody_entries = index.custody_entries,
            "partial physical work for one completed typed evaluation"
        );
    }
    if let (Some(out), Some(collected)) = (stats_out, shared_zm_stats)
        && let Ok(guard) = collected.lock()
    {
        *out = *guard;
    }
    if let (Some(out), Some(collected)) = (index_stats_out, shared_index_stats)
        && let Ok(guard) = collected.lock()
    {
        *out = guard.clone();
    }
    Ok(AdapterRows {
        custody: None,
        witnessed_lo: head.witnessed_lo(),
        cut, incarnation, local_sections: true, custody_edep: work.evidence().cover,
        register, answers, columnar_answers, recorded_answers, fuse_records, frame_digest: None, exact_seal: None, frame: None, audit: None, work: merged_work,
        global_generations: None, read_bindings: Vec::new(), scan: None, coverage_publications,
        memory: Arc::new(admission),
    })
}

fn selection_tables<'p>(predicates: impl Iterator<Item = &'p Predicate>) -> BTreeSet<TableName> {
    predicates.flat_map(Predicate::selected_tables).collect()
}

#[derive(Clone)]
struct CachedTypedDefinitions {
    definitions: Arc<BTreeMap<TableName, Defined>>,
    charge_bytes: u64,
    fill_generation: u64,
    leases: Vec<(rtdb_fold_persisted::persisted::ObjectKey, rtdb_unit_store::cache::DecodedLease)>,
}

/// Snapshot-scoped passive memo of decoded `sys.definitions` keyed by `(database_id, position, system_time)`.
///
/// Bound to an immutable [`rtdb_fold_persisted::Snapshot`] via `Snapshot::memo`, so any commit,
/// schema change, overlay, or erasure update starts with a fresh memo automatically. For flushed
/// `sys.definitions` tries, every hit additionally verifies live [`rtdb_unit_store::cache::DecodedLease`]s
/// and the pool's `fill_generation`, so key revocation, lease expiry, cache clear, or unit invalidation
/// immediately misses and re-verifies storage.
#[derive(Default)]
struct TypedDefinitionsMemo {
    by_cut: parking_lot::Mutex<BTreeMap<([u8; 16], u64, i64), CachedTypedDefinitions>>,
}

async fn open_typed_sections<'a>(
    head: &'a CapturedHead, storage: &'a DatabaseFiles, cut: Cut, scope: &'a ReaderScope,
    names: &BTreeSet<TableName>, admission: &mut ReadBudget,
) -> Result<(DurableSections<'a>, BTreeMap<TableName, Defined>)> {
    let visible_table = |name: &TableName| {
        scope.for_table(visibility_at_cut(head, &name.table_ref(), cut.basis).is_some()) != RowAccess::Hidden
    };
    let mut opened: BTreeSet<TableRef> = names.iter().filter(|name| visible_table(name)).map(TableName::table_ref).collect();
    let defs_table = cells::definitions();
    // Every read opens the definitions, so a memoized answer passes the same pending-erasure check as a decoded one.
    opened.insert(defs_table.clone());
    let captured = OrderedRanges::open(head, storage, cut, &opened).await?;
    let snap = head.fold().snapshot();
    let pool = storage.engine_files();
    let cut_key = (cut.basis.database_id(), cut.basis.position(), cut.system_time.0);
    let defs_tries = snap.trie_entries(&defs_table);
    let memoizable_defs = head.fold().unresident([&defs_table]).is_empty() && snap.cold_archive(&defs_table).is_none();
    let cached_defs = if memoizable_defs && !rtdb_effects::buggify!("database::definitions_cache_miss") {
        let memo = snap.memo(TypedDefinitionsMemo::default);
        let hit = memo.by_cut.lock().get(&cut_key).cloned();
        hit.filter(|entry| {
            if defs_tries.is_empty() {
                entry.leases.is_empty()
            } else {
                !entry.leases.is_empty()
                    && pool.budget().fill_generation() == entry.fill_generation
                    && entry.leases.iter().all(|(key, lease)| lease.admits(pool, key))
            }
        })
    } else {
        None
    };

    let definitions = if let Some(entry) = cached_defs {
        admission.charge(entry.charge_bytes)?;
        (*entry.definitions).clone()
    } else {
        let charged_before = rtdb_typed::read::Admission::charged(admission);
        let definitions = registered(&captured, admission).await?;
        if memoizable_defs {
            let charged_delta = rtdb_typed::read::Admission::charged(admission).saturating_sub(charged_before);
            let lease_state = if defs_tries.is_empty() {
                Some((0, Vec::new()))
            } else {
                rtdb_fold_persisted::persisted::resident_trie_leases(pool, &defs_tries)
                    .filter(|(_, leases)| !leases.is_empty())
            };
            if let Some((fill_generation, leases)) = lease_state {
                let memo = snap.memo(TypedDefinitionsMemo::default);
                let mut map = memo.by_cut.lock();
                if map.len() < 8 || map.contains_key(&cut_key) {
                    map.insert(cut_key, CachedTypedDefinitions {
                        definitions: Arc::new(definitions.clone()),
                        charge_bytes: charged_delta,
                        fill_generation,
                        leases,
                    });
                }
            }
        }
        definitions
    };
    let source = DurableSections {
        series_purpose: read::series::Purpose::Record,
        head, storage, cut, scope, range: captured, units: None,
        derivation: TypedDerivation { cut_time: cut.system_time, definitions: definitions.clone() },
        owner_window: None,
        table_zone_maps: BTreeMap::new(),
        zone_map_stats: None,
        index_stats: None,
    };
    Ok((source, definitions))
}

pub(crate) struct SubjectPart {
    pub hits: Vec<rtdb_typed::erase::binding::SubjectHit>,
    pub next: Option<read::SubjectCandidatePosition>,
    pub custody_edep: Option<u64>,
    pub rows_scanned: u32,
}

/// The physical window clips section entries and row hydration before pagination.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn family_subject_rows(
    home: &CapturedHead, owner: &CapturedHead, storage: &DatabaseFiles, cut: Cut,
    scope: &ReaderScope, mut query: Query, window: Option<CellRange>,
    after: Option<read::SubjectCandidatePosition>, rows: NonZeroU32,
) -> Result<SubjectPart> {
    use rtdb_typed::erase::binding::SubjectHit;

    let mut budget = storage.read_budget()?;
    require_read_owner(home.fold(), cut.basis)?;
    let names = selection_tables(std::iter::once(&query.predicate));
    let (mut source, definitions) =
        open_typed_sections(home, storage, cut, scope, &names, &mut budget).await?;
    if let Some(window) = window {
        let owner_cut = at_owner(owner, cut);
        require_read_owner(owner.fold(), owner_cut.basis)?;
        let tables = names.iter().map(TableName::table_ref).collect();
        source.range = OrderedRanges::open(owner, storage, owner_cut, &tables).await?;
        source.head = owner;
        source.cut = owner_cut;
        source.owner_window = Some(window);
    }

    let custody_edep = owner.owner_read_evidence().edep_at(cut.basis.version())?;
    let (place, after) = match after {
        Some(after) if !after.suffix.is_empty() => (Some(after.place.clone()), Some(after)),
        after => (next_binding_place(&source, &query.predicate, after.as_ref().map(|after| after.place.as_slice()),
            &mut budget).await?, None),
    };
    let Some(place) = place else {
        return Ok(SubjectPart { hits: Vec::new(), next: None, custody_edep, rows_scanned: 0 });
    };
    if !query.predicate.admits_place(&place) {
        return Err(Anomaly::from_code(rtdb_typed::errors::INVALID_PREDICATE, "The binding cursor names an unselected place"));
    }
    query.predicate.places = [place.clone()].into();
    query.predicate.families.clear();
    let defined = definitions.get(&query.predicate.table).ok_or_else(|| unknown_table(&query.predicate.table))?;
    let page = read::read_subject_candidates(
        &source, &mut budget, defined, &query, cut, scope, owner.erasure_fingerprint(),
        owner.incarnation_at(cut.basis.position()), after, rows,
    ).await?;
    let hits = page.rows.into_iter().map(|(row, _)| {
        SubjectHit::from_row(DatabaseId(cut.basis.database_id()), row, cut.system_time).ok_or_else(|| Anomaly::from_code(
            rtdb_typed::errors::INVALID_PREDICATE, "The binding section returned an invalid row",
        ))
    }).collect::<Result<_>>()?;
    Ok(SubjectPart {
        hits,
        next: page.next.or_else(|| Some(read::SubjectCandidatePosition { suffix: Vec::new(), place })),
        custody_edep,
        rows_scanned: page.examined,
    })
}

/// One place is chosen from the explicit routes and the heads of their family ranges.
async fn next_binding_place(
    source: &DurableSections<'_>, predicate: &Predicate, after: Option<&[u8]>, budget: &mut ReadBudget,
) -> Result<Option<Vec<u8>>> {
    let mut next = predicate.places.iter().find(|place| after.is_none_or(|after| place.as_slice() > after)).cloned();
    if predicate.families.is_empty() { return Ok(next); }
    let table = KeyIndex::Places.table(&predicate.table);
    let start = after.map(|after| successor(&ordered_place(after)));
    let ranges = predicate.families.iter().filter_map(|family| {
        let (mut lo, hi) = rtdb_typed::seek::family_entries(family);
        if let Some(start) = &start && &lo < start { lo.clone_from(start); }
        (lo < hi).then_some((lo, hi))
    });
    let captured = OrderedRanges::open(source.head, source.storage, source.cut, &BTreeSet::from([table.clone()])).await?;
    for range in ranges {
        let wanted = NonZeroUsize::MIN;
        let mut allowance = RowWindowAllowance::new(wanted);
        let found = captured.seek_row_window(&table, &byte_range(range)?, false, wanted, &mut allowance, budget).await?;
        let Some((id, _)) = found.entries.into_iter().next() else { continue };
        let place = match id {
            EntityId::Binary(key) => split_ordered_place(&key).map(|(place, _)| place),
            _ => None,
        }.filter(|place| predicate.admits_place(place))
            .ok_or_else(|| not_typed(&predicate.table))?;
        if next.as_ref().is_none_or(|next| &place < next) {
            next = Some(place);
        }
    }
    Ok(next)
}

pub(crate) async fn capture_indexed_interest(
    head: &CapturedHead, storage: &DatabaseFiles, cut: Cut, scope: &ReaderScope,
    selection: IndexedSelection, positioned: bool, now: Timestamp, _report: &read::ReadReport,
) -> Result<WitnessInterest> {
    require_read_owner(head.fold(), cut.basis)?;
    let mut admission = storage.read_budget()?;
    let names = selection_tables(std::iter::once(selection.predicate()));
    let (source, definitions) = open_typed_sections(head, storage, cut, scope, &names, &mut admission).await?;
    selection.capture(&source, &definitions, cut, head.incarnation_at(cut.basis.position()),
        scope, now, positioned, &mut admission).await
}

/// The scoped registry selections at a sealed history's complete cut `cut`, read from home alone. The caller certified that home
/// holds the whole version line ([`super::adapter_changes::certify_home_history`]) and timed `cut` by home's own batch record, so no
/// owner is pinned for the membership clock and every registry cell is home's at every cut of the window.
pub(super) async fn capture_indexed_registry(
    head: &CapturedHead, storage: &DatabaseFiles, cut: Cut, scope: &ReaderScope,
    selections: &BTreeMap<u64, IndexedSelection>, admission: &mut ReadBudget,
) -> Result<RegistrySnapshot> {
    super::adapter_changes::certify_home_history(head)?;
    require_read_owner(head.fold(), cut.basis)?;
    let names = selection_tables(selections.values().map(IndexedSelection::predicate));
    // `cut` already carries home's batch time, the version line's: no owner is pinned for the membership clock.
    let (source, definitions) = open_typed_sections(head, storage, cut, scope, &names, admission).await?;
    let mut registry = BTreeMap::new();
    for (&id, selection) in selections {
        registry.insert(id, selection.registry_at(&source, &definitions, cut, scope, admission).await?);
    }
    Ok(RegistrySnapshot::new(cut, registry))
}



struct DurableSections<'a> {
    series_purpose: read::series::Purpose,
    head: &'a CapturedHead,
    storage: &'a DatabaseFiles,
    cut: Cut,
    scope: &'a ReaderScope,
    range: OrderedRanges<'a>,
    /// The `units` and `expires` index tables the evaluated queries seek.
    units: Option<OrderedRanges<'a>>,
    derivation: TypedDerivation,
    /// The physical window of a single certified family member owner page.
    owner_window: Option<CellRange>,
    /// Per-table salt-independent `RTDBDIR3` zone-map pruning queries derived from the active read batch.
    table_zone_maps: BTreeMap<TableRef, rtdb_format::zone_map::ZoneMapQuery>,
    /// Optional zone-map pruning counter sink shared across persisted page reads in this request.
    zone_map_stats: Option<Arc<std::sync::Mutex<rtdb_fold_persisted::persisted::ZoneMapPruningStats>>>,
    /// Optional covering / late-materialization execution counter sink.
    index_stats: Option<Arc<std::sync::Mutex<IndexCoverageStats>>>,
}

impl DurableSections<'_> {
    fn populate_table_zone_maps(&mut self, queries: &[Query], definitions: &BTreeMap<TableName, Defined>) {
        self.table_zone_maps.clear();
        for predicate in queries.iter().flat_map(Query::predicates) {
            let Some(defined) = definitions.get(&predicate.table) else { continue; };
            let table = defined.def.table.table_ref();
            let visibility = visibility_at_cut(self.head, &table, self.cut.basis);
            let access = self.scope.for_table(visibility.is_some());
            let zm_query = build_zone_map_query(self.head, &table, defined, predicate, visibility, access, self.cut);
            self.table_zone_maps
                .entry(table)
                .and_modify(|existing| *existing = existing.union(&zm_query))
                .or_insert(zm_query);
        }
    }

    fn record_zone_map_stats(&self, local: rtdb_fold_persisted::persisted::ZoneMapPruningStats) {
        if local.pages_considered == 0 && local.pages_decoded == 0 {
            return;
        }
        tracing::trace!(
            target: "rtdb::operator::zone_map_prune",
            pages_considered = local.pages_considered,
            pages_skipped = local.pages_skipped,
            pages_skipped_label = local.pages_skipped_label,
            pages_skipped_valid_time = local.pages_skipped_valid_time,
            pages_skipped_erased = local.pages_skipped_erased,
            pages_decoded = local.pages_decoded,
        );
        if let Some(sink) = &self.zone_map_stats
            && let Ok(mut guard) = sink.lock()
        {
            merge_zone_map_stats(&mut guard, local);
        }
    }

    fn record_base_table_access(&self, persisted_pages_decoded: u64, rows_fetched: u64, had_live_fetch: bool) {
        if let Some(sink) = &self.index_stats
            && let Ok(mut guard) = sink.lock()
        {
            let pages = if persisted_pages_decoded > 0 {
                persisted_pages_decoded
            } else if had_live_fetch {
                1
            } else {
                0
            };
            guard.base_table_page_reads = guard.base_table_page_reads.saturating_add(pages);
            guard.base_table_rows_fetched = guard.base_table_rows_fetched.saturating_add(rows_fetched);
        }
    }

    fn record_index_scan(&self, sections_considered: usize, sections_pruned: usize, entries_scanned: usize) {
        if let Some(sink) = &self.index_stats
            && let Ok(mut guard) = sink.lock()
        {
            guard.index_sections_considered = guard.index_sections_considered.saturating_add(sections_considered as u64);
            guard.index_sections_pruned_zone_map = guard.index_sections_pruned_zone_map.saturating_add(sections_pruned as u64);
            guard.index_entries_scanned = guard.index_entries_scanned.saturating_add(entries_scanned as u64);
        }
    }
}

fn merge_zone_map_stats(
    dst: &mut rtdb_fold_persisted::persisted::ZoneMapPruningStats,
    src: rtdb_fold_persisted::persisted::ZoneMapPruningStats,
) {
    dst.pages_considered = dst.pages_considered.saturating_add(src.pages_considered);
    dst.pages_skipped = dst.pages_skipped.saturating_add(src.pages_skipped);
    dst.pages_skipped_empty = dst.pages_skipped_empty.saturating_add(src.pages_skipped_empty);
    dst.pages_skipped_label = dst.pages_skipped_label.saturating_add(src.pages_skipped_label);
    dst.pages_skipped_valid_time = dst.pages_skipped_valid_time.saturating_add(src.pages_skipped_valid_time);
    dst.pages_skipped_erased = dst.pages_skipped_erased.saturating_add(src.pages_skipped_erased);
    dst.pages_decoded = dst.pages_decoded.saturating_add(src.pages_decoded);
}

/// Constructs a sound, salt-independent [`rtdb_format::zone_map::ZoneMapQuery`] from a typed
/// query's place restrictions, reader IFC clearance scope, valid-time window, and active closed erasure units.
pub(crate) fn build_zone_map_query(
    head: &CapturedHead,
    table: &TableRef,
    defined: &Defined,
    predicate: &Predicate,
    visibility: Option<&Visibility>,
    access: RowAccess<'_>,
    cut: Cut,
) -> rtdb_format::zone_map::ZoneMapQuery {
    use rtdb_format::zone_map::{LabelDomain, ValidTimeRange, ZoneMapQuery};
    use rtdb_typed::filter::ValidSelect;

    let mut query = ZoneMapQuery::unrestricted();

    match (visibility, access) {
        (Some(vis), RowAccess::Labels(read_labels)) => {
            let stable_column = head.fold().snapshot().label_column(table) == Some(vis.column.as_str())
                && head.fold().meta.visibility(table) == Some(vis)
                && !head
                    .fold()
                    .meta
                    .definition_changed_between(table, cut.basis.version(), head.cut().basis);
            if stable_column {
                query = query.with_labels(LabelDomain::VisibilityLabel, read_labels.iter().cloned());
            }
        }
        (_, RowAccess::All) => {
            if !predicate.places.is_empty() && predicate.families.is_empty() {
                query = query.with_places(predicate.places.iter().cloned());
            }
        }
        _ => {}
    }

    if defined.def.valid_time() {
        let valid_range = match predicate.valid {
            ValidSelect::All => None,
        ValidSelect::Present(from) => ValidTimeRange::half_open(from, i64::MAX),
            ValidSelect::At(instant) => (instant < i64::MAX).then(|| ValidTimeRange::point(instant)),
            ValidSelect::Overlaps(interval) => {
                if interval.from == i64::MIN && interval.to.is_none() {
                    None
                } else {
                    ValidTimeRange::half_open(interval.from, interval.to.unwrap_or(i64::MAX))
                }
            }
        };
        if let Some(range) = valid_range {
            query = query.with_valid_range(range);
        }
    }

    let erasures = head.fold().snapshot().lineage_erasures();
    if erasures.has_closed_units() {
        query = query.with_closed_units(erasures.closed_units().collect());
    }

    query
}

/// Constructs a [`rtdb_format::zone_map::ZoneMapQuery`] for `valid: "instant"` time-series reads
/// from the reader's clearance scope, valid-time selector, and active closed erasure units.
#[cfg(test)]
pub(crate) fn build_instant_series_zone_map_query(
    scope: &ReaderScope,
    valid: rtdb_typed::filter::ValidSelect,
    closed_units: Vec<[u8; 32]>,
) -> rtdb_format::zone_map::ZoneMapQuery {
    use rtdb_format::zone_map::{LabelDomain, ValidTimeRange, ZoneMapQuery};
    use rtdb_typed::filter::ValidSelect;

    let mut query = ZoneMapQuery::unrestricted();
    match scope {
        ReaderScope::Scoped { labels } => {
            query = query.with_labels(LabelDomain::Any, labels.read.iter().cloned());
        }
        ReaderScope::PublicOnly => {
            query = query.with_labels(LabelDomain::Any, std::iter::empty());
        }
        ReaderScope::Unrestricted => {}
    }
    let valid_range = match valid {
        ValidSelect::All => None,
        ValidSelect::Present(from) => ValidTimeRange::half_open(from, i64::MAX),
        ValidSelect::At(instant) => (instant < i64::MAX).then(|| ValidTimeRange::point(instant)),
        ValidSelect::Overlaps(interval) => {
            if interval.from == i64::MIN && interval.to.is_none() {
                None
            } else {
                ValidTimeRange::half_open(interval.from, interval.to.unwrap_or(i64::MAX))
            }
        }
    };
    if let Some(range) = valid_range {
        query = query.with_valid_range(range);
    }
    if !closed_units.is_empty() {
        query = query.with_closed_units(closed_units);
    }
    query
}




/// The typed definitions `head` holds at `cut`, which a registry's rows are read under while a witness's membership is
/// discovered ([`ScopedRegistry`]).
pub(crate) async fn registry_definitions(
    head: &CapturedHead, storage: &DatabaseFiles, cut: Cut, budget: &mut ReadBudget,
) -> Result<BTreeMap<TableName, Defined>> {
    let captured = OrderedRanges::open(head, storage, cut, &BTreeSet::from([cells::definitions()])).await?;
    registered(&captured, budget).await
}


impl DurableSections<'_> {








}









fn at_owner(head: &CapturedHead, cut: Cut) -> Cut {
    Cut { basis: Basis::new(head.cut().basis.database_id(), cut.basis.position()), system_time: cut.system_time }
}

fn not_typed_index(table: &TableRef) -> Anomaly {
    Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, format!("The index table {table} holds a key that is not binary"))
}

async fn owner_coverage(head: &CapturedHead, key: &SectionKey, position: u64) -> Result<PersistedCoverage> {
    let head = head.fold();
    let missing = head.unresident([&key.table]);
    if missing.is_empty() {
        return Ok(section_coverage(head.snapshot(), key, position));
    }
    let resident = head.make_resident(&missing).await?;
    Ok(section_coverage(resident.snapshot(), key, position))
}

impl OwnerSectionSource for DurableSections<'_> {
    type Budget = ReadBudget;
    type Sections = IndexSections;

    async fn owner_sections(&self, key: &SectionKey, range: &KeyRange, budget: &mut ReadBudget) -> Result<IndexSections> {
        self.sections(key, range, &[], budget).await
    }
}

impl SectionSource for DurableSections<'_> {
    fn instant_selection(&self, query: &Query, budget: &mut ReadBudget) -> Result<read::series::Selection> {
        let version = self.cut.basis.version();
        let head = self.head.fold();
        head.meta.check_retained_version(version)?;
        let label = self.visibility_column(&query.predicate.table.table_ref());
        let masks = head.snapshot().lineage_erasures();
        head.meta.instant_series().select_samples(query, version, self.cut.system_time,
            self.scope.for_table(label.is_some()), label, |unit| masks.closes(&unit.0), budget, self.series_purpose)
    }

    fn text_statistics(
        &self, key: &SectionKey, place: &[u8], terms: &[&[u8]], access: rtdb_value::labels::RowAccess<'_>, limit: usize,
    ) -> std::result::Result<Option<rtdb_text_epochs::epochs::PublishedStatistics>, rtdb_text_epochs::epochs::PartitionLimit> {
        self.range.text_statistics(key, place, terms, access, limit)
    }

    fn text_statistics_label(&self, label: &[u8]) -> Result<[u8; 32]> {
        Ok(self.range.text_statistics_label(label))
    }

    fn kept_erased_total(&self, key: &SectionKey, place: &[u8], valid_until: Timestamp) -> Result<rtdb_index::total::KeptTotal> {
        self.range.kept_erased_total(key, place, valid_until)
    }

    fn kept_erased_places<'a>(&'a self, key: &'a SectionKey) -> impl Iterator<Item = &'a [u8]> {
        Box::new(self.range.kept_erased_places(key)) as Box<dyn Iterator<Item = &'a [u8]> + 'a>
    }

    fn grouped_carries(
        &self, key: &SectionKey, prefix: &[u8], valid_until: Timestamp, width: usize,
    ) -> Result<(rtdb_index::section::WideSummary, Option<Timestamp>)> {
        self.range.grouped_carries(key, prefix, valid_until, width)
    }

    fn generation(&self, table: &TableRef) -> u64 { self.range.generation(table) }

    async fn stage_progress(&self, key: &SectionKey) -> Result<StageProgress> {
        let position = self.cut.basis.position();
        let coverage = owner_coverage(self.head, key, position).await?;
        Ok(StageProgress {
            coverage: coverage.counts(),
            stall_code: coverage.stalled.map(|failure| failure.code.to_string()),
        })
    }

    fn applied_version(&self) -> Option<rtdb_value::coord::Version> { Some(self.head.cut().basis.version()) }

    async fn admit_empty_range_history(&self, key: &SectionKey, _range: &KeyRange, after: rtdb_value::coord::Version) -> Result<()> {
        let head = self.head.fold();
        let meta = &head.meta;
        let through = self.cut.basis.position();
        let earliest = self.head.exact(self.storage, Basis::new(self.cut.basis.database_id(), after.0)).await?;
        let time_floor = self.head.history_floor();
        if earliest.recorded_time.map_or(time_floor > Timestamp::MIN, |time| time < time_floor)
            || self.head.raised_floor().is_some_and(|floor| after.0 < floor.position)
            || meta.restore_links().any(|link| link.marker.0 > after.0 && link.cap.0 < through)
            || meta.definition_changed_between(&key.table, after, self.cut.basis)
            || meta.definition_at_version(&key.table, after).is_none_or(|definition| definition.dropped || definition.generation != key.generation)
            || !head.snapshot().lineage_erasures().is_empty()
        {
            return Err(Anomaly::from_code(crate::errors::BASIS_UNRETAINED, "The hash interval has no complete retained definition and erase history"));
        }
        Ok(())
    }

    fn visibility_column(&self, table: &TableRef) -> Option<&str> {
        visibility_at_cut(self.head, table, self.cut.basis).map(|visibility| visibility.column.as_str())
    }

    async fn prepare_units(&mut self, tables: &BTreeSet<TableRef>) -> Result<()> {
        self.units = if tables.is_empty() { None }
            else { Some(OrderedRanges::open(self.head, self.storage, self.cut, tables).await?) };
        Ok(())
    }

    async fn expiries(
        &self, table: &TableName, range: &KeyRange, wanted: NonZeroUsize, budget: &mut ReadBudget,
    ) -> Result<read::ExpiryWindow> {
        let table = rtdb_typed::seek::Index::Expires.of(table);
        let captured = self.units.as_ref().expect("the typed reader opens the expiry indexes it seeks");
        let mut allowance = RowWindowAllowance::new(wanted);
        let found = captured.seek_row_window(&table, &byte_range(range.clone())?, false, wanted, &mut allowance, budget).await?;
        let examined = found.entries.len();
        let mut entries = Vec::new();
        let mut last = None;
        for (id, history) in found.entries {
            let EntityId::Binary(key) = id else { return Err(not_typed_index(&table)); };
            if captured.visible(&table, &history).is_some() { entries.push(key.clone()); }
            last = Some(key);
        }
        Ok(read::ExpiryWindow { entries, last, examined, exhausted: found.exhausted })
    }

    async fn keys(&self, index: KeyIndex, table: &TableName, ranges: Vec<KeyRange>, wanted: Option<usize>, budget: &mut ReadBudget)
        -> Result<Vec<Vec<u8>>>
    {
        // Check the raw range length before ownership filtering. A truncated
        // owner range cannot certify the set of places at the captured cut.
        let complete_places = |length| {
            if index == KeyIndex::Places && wanted.is_some_and(|wanted| length >= wanted) {
                return Err(Anomaly::from_code(rtdb_value::errors::ROW_PAGE_UNBOUNDED, "The place family exceeds one primary row window"));
            }
            Ok(())
        };
        let table = index.table(table);
        let place_range;
        let captured = match index {
            KeyIndex::Places => {
                place_range = OrderedRanges::open(self.head, self.storage, self.cut, &BTreeSet::from([table.clone()])).await?;
                &place_range
            }
            KeyIndex::Units => self.units.as_ref().expect("the typed reader opens the unit indexes it seeks"),
        };
        let found = seek_limited_ranges(captured, &table, ranges, wanted, budget).await?;
        for range in &found { complete_places(range.len())?; }
        let entries = found.into_iter().flatten()
            .filter(|(_, history)| index == KeyIndex::Places || captured.visible(&table, history).is_some())
            .filter_map(|(id, _)| match id { EntityId::Binary(bytes) => Some(bytes), _ => None })
            .collect();
        Ok(entries)
    }

    async fn rows(&self, def: &Defined, ranges: Vec<KeyRange>, live_at: Option<Timestamp>, budget: &mut ReadBudget)
        -> Result<Vec<Vec<(VersionId, AdapterRow)>>>
    {
        let table = def.def.table.table_ref();
        let zone_map = self.table_zone_maps.get(&table).filter(|q| !q.is_unrestricted());
        let mut local_stats = rtdb_fold_persisted::persisted::ZoneMapPruningStats::default();
        let mut rows = seek_rank_rows(
            self.head, self.storage, &self.range, self.cut, self.scope, def, ranges,
            live_at.unwrap_or(self.cut.system_time), zone_map, Some(&mut local_stats), budget,
        ).await?;
        self.record_zone_map_stats(local_stats);
        let fetched_rows: u64 = rows.iter().map(|g| g.len() as u64).sum();
        self.record_base_table_access(local_stats.pages_decoded, fetched_rows, fetched_rows > 0);
        if let Some(window) = self.owner_window {
            for group in &mut rows {
                group.retain(|(version, _)| window.contains(Cell::At(Iid(version.iid).cell())));
            }
        }
        Ok(rows)
    }


    async fn primary_rows(
        &self, def: &Defined, walk: &mut PrimaryWalk<'_>, valid: rtdb_typed::filter::ValidSelect,
        live_at: Option<Timestamp>, budget: &mut ReadBudget,
    ) -> Result<RowWindow> {
        let table = def.def.table.table_ref();
        let limit = walk.limit();
        let mut window = RowWindow::new(limit);
        let visibility = visibility_at_cut(self.head, &table, self.cut.basis);
        let access = self.scope.for_table(visibility.is_some());
        let mut allowance = RowWindowAllowance::new(limit);
        let counts = |events: &[ProjectedEvent<TypedPut>]| events.iter().any(|event| {
            event.put.as_ref().is_some_and(|(row, _)| live_at.is_none_or(|at| row.live_at(at.0)))
        });
        let zone_map = self.table_zone_maps.get(&table).filter(|q| !q.is_unrestricted());
        let mut local_stats = rtdb_fold_persisted::persisted::ZoneMapPruningStats::default();
        while let Some((range, remaining)) = walk.current() {
            let keys = byte_range(range.keys.clone())?;
            let seek = OrderedSeek { range: &keys, reverse: range.reverse, wanted: Some(remaining.get()) };
            let found = if let Some(zone_map) = zone_map {
                let key_seek = rtdb_fold_persisted::persisted::KeySeek {
                    range: seek.range,
                    reverse: seek.reverse,
                    wanted: seek.wanted,
                };
                rtdb_fold_persisted::persisted::seek_projected_with_zone_map(
                    self.range.head(),
                    self.storage.engine_files(),
                    &table,
                    self.cut,
                    &[key_seek],
                    valid,
                    shown_from(def, valid, self.cut),
                    &counts,
                    Some(&mut allowance),
                    &mut budget.0,
                    Some(zone_map),
                    Some(&mut local_stats),
                    typed_put(def, visibility, access),
                    put_bytes,
                ).await?
            } else {
                self.range.seek_projected(
                    &table, &[seek], valid, shown_from(def, valid, self.cut), &counts, Some(&mut allowance), budget,
                    typed_put(def, visibility, access), put_bytes,
                ).await?
            };
            let [entries]: [_; 1] = found.entries.try_into().map_err(|_| {
                Anomaly::from_code(rtdb_tx::errors::STORED_ROW, "Primary seek did not return exactly one range")
            })?;
            for (id, events) in entries {
                let EntityId::Binary(key) = &id else { return Err(not_typed(&def.def.table)); };
                walk.observe(key, counts(&events))?;
                visit_row_versions(&self.range, self.cut, live_at, def.def.valid_time(), events, budget,
                    |version, row| {
                        if row.0.key() != *key {
                            return Err(Anomaly::from_code(rtdb_tx::errors::STORED_ROW, "Row history belongs to another key"));
                        }
                        window.push(version, row)
                    }).await?;
            }
            if !found.exhausted { break; }
            walk.drained(range)?;
        }
        self.record_zone_map_stats(local_stats);
        self.record_base_table_access(local_stats.pages_decoded, walk.candidates() as u64, walk.candidates() > 0);
        Ok(window)
    }

    async fn sections(&self, key: &SectionKey, range: &KeyRange, routers: &[CommittedRouter], budget: &mut ReadBudget)
        -> Result<IndexSections>
    {
        if routers.is_empty() {
            let sections = self.range.index_sections(key, range, &self.derivation, budget).await?;
            Ok(match self.owner_window {
                Some(window) => sections.retaining(|entry| window.contains(Cell::At(Iid(entry.version.iid).cell()))),
                None => sections,
            })
        } else {
            let definitions = self.derivation.definitions.iter().filter(|(name, _)| name.table_ref() == key.table)
                .map(|(name, def)| (name.clone(), def.clone())).collect();
            let derivation = RoutedDerivation {
                base: TypedDerivation { cut_time: self.cut.system_time, definitions },
                routers: routers.to_vec(),
            };
            self.range.index_sections(key, range, &derivation, budget).await
        }
    }

    async fn routers(&self, budget: &mut ReadBudget) -> Result<Vec<CommittedRouter>> {
        self.range.vector_routers(budget).await
    }
}

/// The least valid time a read of `def`'s rows selecting `valid` shows at `cut`. A row of a table without valid time holds
/// over all of it, so the version shown at the cut is the one shown at every instant.
fn shown_from(def: &Defined, valid: rtdb_typed::filter::ValidSelect, cut: Cut) -> Timestamp {
    if def.def.valid_time() { Timestamp(valid.section_window().from) } else { cut.system_time }
}

#[allow(clippy::too_many_arguments)]
async fn seek_rank_rows(
    head: &CapturedHead, storage: &DatabaseFiles, captured: &OrderedRanges<'_>, cut: Cut, scope: &ReaderScope, def: &Defined,
    ranges: Vec<KeyRange>, live_at: Timestamp,
    zone_map: Option<&rtdb_format::zone_map::ZoneMapQuery>,
    stats: Option<&mut rtdb_fold_persisted::persisted::ZoneMapPruningStats>,
    budget: &mut ReadBudget,
) -> Result<Vec<Vec<(VersionId, AdapterRow)>>> {
    let table = def.def.table.table_ref();
    let ranges = ranges.into_iter().map(byte_range).collect::<Result<Vec<_>>>()?;
    let seeks: Vec<_> = ranges.iter().map(|range| rtdb_fold_persisted::persisted::KeySeek { range, reverse: false, wanted: None }).collect();
    let visibility = visibility_at_cut(head, &table, cut.basis);
    let access = scope.for_table(visibility.is_some());
    let found = rtdb_fold_persisted::persisted::seek_projected_with_zone_map(
        captured.head(), storage.engine_files(), &table, cut, &seeks, rtdb_typed::filter::ValidSelect::All,
        shown_from(def, rtdb_typed::filter::ValidSelect::All, cut), &|_| true, None, &mut budget.0,
        zone_map, stats, typed_put(def, visibility, access), put_bytes,
    ).await?.entries;
    let mut entries = Vec::with_capacity(found.len());
    for group in found {
        let mut rows = Vec::new();
        for (id, events) in group {
            let EntityId::Binary(_) = id else { return Err(not_typed(&def.def.table)); };
            visit_row_versions(captured, cut, Some(live_at), def.def.valid_time(), events, budget, |version, row| {
                rows.push((version, row));
                Ok(())
            }).await?;
        }
        entries.push(rows);
    }
    Ok(entries)
}

type TypedPut = (Row, Option<Basis>);

fn typed_put<'a>(
    defined: &'a Defined, visibility: Option<&'a Visibility>, access: RowAccess<'a>,
) -> impl Fn(&EventRef<'_>) -> Result<Option<TypedPut>> + Send + Sync + 'a {
    move |event| {
        if !access.admits(visibility.and_then(|held| cells::event_visibility_label(event, &held.column))) {
            return Ok(None);
        }
        let key = cells::event_binary(event, ID).ok_or_else(|| not_typed(&defined.def.table))?;
        let row = cells::event_row(defined, event, key)?;
        Ok(Some((row, cells::event_written_basis(event))))
    }
}

/// What a decoded row holds in memory. The fetch charges it, and the row then moves into the answer.
fn put_bytes(put: &TypedPut) -> usize { put.0.held_bytes() }

/// The typed version slices this captured cut sees, before any query-specific filter or projection. The fetch charged
/// each row it decoded, so a row shown once moves uncharged, and every further slice charges its copy before making it.
async fn visit_row_versions(
    captured: &OrderedRanges<'_>, cut: Cut, live_at: Option<Timestamp>, valid_time: bool,
    events: Vec<ProjectedEvent<TypedPut>>, budget: &mut ReadBudget, mut visit: impl FnMut(VersionId, AdapterRow) -> Result<()>,
) -> Result<()> {
    let own = cut.basis.database_id();
    if events.len() == 1 {
        let ProjectedEvent { header, put } = events.into_iter().next().expect("single event");
        if header.op == EventOp::Erase {
            return Ok(());
        }
        if let Some((mut row, written)) = put
            && live_at.is_none_or(|at| row.live_at(at.0))
        {
            let lo = header.valid_time.lower().0;
            let hi = header.valid_time.upper().0;
            if lo < hi {
                let origin = match recorded_origin(own, written, header) {
                    Some(origin) => origin,
                    None => AdapterOrigin::Committed { database: None, position: captured.written_at(header.system_from).await? },
                };
                if valid_time {
                    row.valid = ValidTime { from: lo, to: (hi < i64::MAX).then_some(hi) };
                }
                visit(header.version().into(), (row, origin))?;
            }
        }
        return Ok(());
    }
    let erase = events.iter().filter(|event| event.header.op == EventOp::Erase)
        .map(|event| event.header.precedence()).max();
    let mut covered = rtdb_index::derive::ValidCoverage::default();
    for ProjectedEvent { header, put } in events {
        if erase.is_some_and(|erase| header.precedence() <= erase) { continue; }
        let lo = header.valid_time.lower().0;
        let hi = header.valid_time.upper().0;
        if let Some((mut row, written)) = put
            && live_at.is_none_or(|at| row.live_at(at.0))
        {
            let mut shown = covered.uncovered(lo, hi).into_iter().peekable();
            if shown.peek().is_some() {
                let origin = match recorded_origin(own, written, header) {
                    Some(origin) => origin,
                    None => AdapterOrigin::Committed { database: None, position: captured.written_at(header.system_from).await? },
                };
                while let Some((from, to)) = shown.next() {
                    if valid_time {
                        row.valid = ValidTime { from, to: (to < i64::MAX).then_some(to) };
                    }
                    if shown.peek().is_none() {
                        visit(header.version().into(), (row, origin))?;
                        break;
                    }
                    budget.charge(row.held_bytes() as u64)?;
                    visit(header.version().into(), (row.clone(), origin))?;
                }
            }
        }
        covered.cover(lo, hi);
    }
    Ok(())
}

/// The typed tables defined at the captured cut, with the built-in `sys.held`.
async fn registered(captured: &OrderedRanges<'_>, admission: &mut ReadBudget) -> Result<BTreeMap<TableName, Defined>> {
    let registry = cells::definitions();
    let all = whole()?;
    let mut definitions = BTreeMap::from([(legal_hold_definition().table, Defined::fresh(legal_hold_definition()))]);
    let seek = captured.seek(&registry, &[OrderedSeek { range: &all, reverse: false, wanted: None }], admission).await?;
    for (_, events) in seek.into_iter().next().unwrap_or_default() {
        let Some(version) = captured.visible(&registry, &events) else { continue };
        let StoredOperation::Put(stored) = &version.operation else { continue };
        let defined = cells::decode_definition(stored)?;
        definitions.insert(defined.def.table.clone(), defined);
    }
    Ok(definitions)
}

/// Durable snapshot statistics source backed by `TableCatalog::metadata` + live segments +
/// HLL column sketches at the exact captured head cut. Never leaks counts or sketches outside
/// the engine and fails closed on historical cuts (`cut != head`), governed visibility,
/// valid-time/expiry tables, or dropped/invalidated sketches.
struct DurableSnapshotStats<'a> {
    head: &'a CapturedHead,
    cut: u64,
    definitions: Option<&'a BTreeMap<TableName, Defined>>,
    scope: &'a ReaderScope,
}

impl DurableSnapshotStats<'_> {
    fn has_active_erasure(&self, table_ref: &TableRef) -> bool {
        let snapshot = self.head.fold().snapshot();
        let erasures = snapshot.lineage_erasures();
        if erasures.table(table_ref).is_some()
            || erasures.inherits_erase_of(table_ref)
            || erasures.has_inherited_unit_masks()
        {
            return true;
        }
        if !erasures.has_closed_units() {
            return false;
        }
        if snapshot.iter_segments(table_ref).next().is_some() {
            return true;
        }
        snapshot.trie_entries(table_ref).into_iter().any(|trie| {
            trie.may_contain_units(
                table_ref,
                erasures.closed_units().map(rtdb_value::unit_digest::UnitDigest),
            )
            .unwrap_or(true)
        })
    }

    fn is_governed_or_restricted(&self, table_ref: &TableRef) -> bool {
        let basis = Basis::new(self.head.cut().basis.database_id(), self.cut);
        let head_basis = self.head.cut().basis;
        let governed = visibility_at_cut(self.head, table_ref, basis).is_some()
            || (head_basis != basis && visibility_at_cut(self.head, table_ref, head_basis).is_some());
        governed || self.scope.for_table(governed) != RowAccess::All
    }

    fn hll_distinct(
        sketches: &BTreeMap<String, Vec<u8>>,
        column: &str,
        flushed: u64,
        live: u64,
        total_rows: u64,
    ) -> Option<u64> {
        if total_rows == 0 {
            return Some(0);
        }
        // When unflushed live segments exceed flushed rows, head HLLs no longer reflect the
        // majority of committed rows; fail closed rather than steering non-unique joins on stale sketches.
        if flushed == 0 || live > flushed {
            return None;
        }
        let bytes = sketches.get(column)?;
        let est = rtdb_format::hll::Hll::from_bytes(bytes.clone()).ok()?.estimate().round();
        if !est.is_finite() || est < 0.0 {
            return None;
        }
        Some((est as u64).clamp(1, total_rows.max(1)))
    }
}

impl rtdb_typed::planning::SnapshotStatsSource for DurableSnapshotStats<'_> {
    fn snapshot_cut(&self) -> u64 {
        self.cut
    }

    fn relation_stats(
        &self,
        probe: &rtdb_typed::planning::RelationStatsProbe<'_>,
        access: RowAccess<'_>,
    ) -> rtdb_typed::planning::RelationStats {
        use rtdb_typed::planning::{IndexShape, RelationStats};

        if access != RowAccess::All {
            return RelationStats::withheld_by_disclosure();
        }
        let table_ref = probe.table.table_ref();
        // Disclosure and reader scope take strict precedence over cut staleness (`F07-02`).
        if self.is_governed_or_restricted(&table_ref) {
            return RelationStats::withheld_by_disclosure();
        }
        let snapshot = self.head.fold().snapshot();
        let meta = snapshot.table_catalog().metadata(&table_ref);
        if let Some(defs) = self.definitions {
            if let Some(defined) = defs.get(probe.table)
                && (defined.def.valid_time() || defined.def.expires)
            {
                return RelationStats::withheld_for_temporal_versions();
            }
        }
        if meta.is_some_and(|m| m.column_types.get(rtdb_typed::model::EXPIRES).is_some()) {
            return RelationStats::withheld_for_temporal_versions();
        }
        let head_cut = self.head.cut().basis.position();
        if self.cut != head_cut {
            return RelationStats::stale_for_cut(Some(head_cut));
        }
        if let Some(defs) = self.definitions
            && !defs.contains_key(probe.table)
        {
            return RelationStats::UNAVAILABLE;
        }
        if self.has_active_erasure(&table_ref) {
            return RelationStats::from_catalog_sketch(
                self.cut,
                0,
                None,
                probe.index_shape,
                None,
                true,
            );
        }
        let flushed = match meta {
            Some(m) => match u64::try_from(m.row_count) {
                Ok(n) => Some(n),
                Err(_) => return RelationStats::UNAVAILABLE,
            },
            None => None,
        };
        let live: u64 = match snapshot
            .iter_segments(&table_ref)
            .try_fold(0u64, |acc, seg| acc.checked_add(u64::from(seg.row_count())))
        {
            Some(n) => n,
            None => return RelationStats::UNAVAILABLE,
        };
        let known = flushed.is_some() || live > 0;
        if !known {
            if self.definitions.is_some() {
                return RelationStats::from_catalog_sketch(
                    self.cut,
                    0,
                    Some(0),
                    probe.index_shape,
                    None,
                    false,
                );
            }
            return RelationStats::UNAVAILABLE;
        }
        let Some(rows) = flushed.unwrap_or(0).checked_add(live) else {
            return RelationStats::UNAVAILABLE;
        };

        let sketches = snapshot.column_sketches(&table_ref);
        let inherited_drop = meta.is_some_and(|m| m.row_count > 0) && sketches.is_none();
        let explicit_drop = meta.is_some_and(|m| m.sketches_dropped.is_some() && m.hlls.is_empty());
        if inherited_drop || explicit_drop {
            return RelationStats::from_catalog_sketch(
                self.cut,
                0,
                None,
                probe.index_shape,
                None,
                true,
            );
        }

        let distinct_keys = match probe.key_columns {
            [] => None,
            [col] if col == ID => Some(rows),
            [col] => {
                if rows == 0 {
                    Some(0)
                } else if matches!(probe.index_shape, IndexShape::UniqueExactKey) {
                    Some(rows)
                } else {
                    sketches.and_then(|s| {
                        Self::hll_distinct(s, col, flushed.unwrap_or(0), live, rows)
                    })
                }
            }
            _ => {
                if rows == 0 {
                    Some(0)
                } else if matches!(probe.index_shape, IndexShape::UniqueExactKey) {
                    Some(rows)
                } else {
                    None
                }
            }
        };
        let selectivity_bps = probe.filter_column.and_then(|filter_col| {
            let ndv = self.table_column_distinct(probe.table, filter_col, access)?;
            if ndv == 0 {
                return None;
            }
            Some((10_000u64 / ndv).clamp(1, 10_000) as u16)
        });
        RelationStats::from_catalog_sketch(
            self.cut,
            rows,
            distinct_keys,
            probe.index_shape,
            selectivity_bps,
            false,
        )
    }

    fn table_column_distinct(
        &self,
        table: &TableName,
        column: &str,
        access: RowAccess<'_>,
    ) -> Option<u64> {
        if access != RowAccess::All {
            return None;
        }
        let table_ref = table.table_ref();
        if self.is_governed_or_restricted(&table_ref) {
            return None;
        }
        if let Some(defs) = self.definitions {
            let defined = defs.get(table)?;
            if defined.def.valid_time() || defined.def.expires {
                return None;
            }
        }
        let snapshot = self.head.fold().snapshot();
        let meta = snapshot.table_catalog().metadata(&table_ref);
        if meta.is_some_and(|m| m.column_types.get(rtdb_typed::model::EXPIRES).is_some()) {
            return None;
        }
        if self.cut != self.head.cut().basis.position() {
            return None;
        }
        if self.has_active_erasure(&table_ref) {
            return None;
        }
        let flushed = match meta {
            Some(m) => Some(u64::try_from(m.row_count).ok()?),
            None => None,
        };
        let live: u64 = snapshot
            .iter_segments(&table_ref)
            .try_fold(0u64, |acc, seg| acc.checked_add(u64::from(seg.row_count())))?;
        if flushed.is_none() && live == 0 && self.definitions.is_none() {
            return None;
        }
        let total_rows = flushed.unwrap_or(0).checked_add(live)?;
        if column == ID {
            return Some(total_rows);
        }
        let meta = meta?;
        let sketches = snapshot.column_sketches(&table_ref)?;
        if meta.sketches_dropped.is_some() && meta.hlls.is_empty() {
            return None;
        }
        Self::hll_distinct(sketches, column, flushed.unwrap_or(0), live, total_rows)
    }
}

/// Plan a bounded multiway join order against durable snapshot statistics at `cut`
/// using the single authoritative RTDB planner (`rtdb_typed::planning::plan_join_order_from_source`).
pub fn plan_join_order_at(
    head: &CapturedHead,
    cut: u64,
    definitions: Option<&BTreeMap<TableName, Defined>>,
    request: &rtdb_typed::planning::JoinOrderPlanRequest,
    scope: &ReaderScope,
) -> Result<rtdb_typed::planning::PlanChoice<Vec<usize>>> {
    let access = request.stats_access(scope);
    let source = DurableSnapshotStats { head, cut, definitions, scope };
    let choice = rtdb_typed::planning::plan_join_order_from_source(&source, request, access)?;
    rtdb_typed::planning::validate_join_order_choice(request, &choice)?;
    Ok(choice)
}

/// The defined `table` at the head, under which the typed change feed reads its rows.
pub async fn read_definition(head: &CapturedHead, storage: &DatabaseFiles, table: &TableName) -> Result<Defined> {
    let cut = crate::ordered_reads::adapter_read_cut(head, storage, None).await?;
    let captured = OrderedRanges::open(head, storage, cut, &BTreeSet::from([cells::definitions()])).await?;
    let mut admission = storage.read_budget()?;
    registered(&captured, &mut admission).await?.remove(table).ok_or_else(|| unknown_table(table))
}

/// The basis a version's batch stamped it with: the database and position that wrote it.
pub(super) fn written(cells: &rtdb_value::ordered::StructFields<Value>) -> Option<Basis> {
    match cells.get(rtdb_format::SystemColumn::WrittenBasis.name())? {
        Value::Binary(bytes) => Basis::from_bytes(bytes).ok(),
        _ => None,
    }
}

fn recorded_origin(own: [u8; 16], written: Option<Basis>, header: EventHeader) -> Option<AdapterOrigin> {
    if let Some(basis) = written {
        return Some(AdapterOrigin::Committed {
            database: (basis.database_id() != own).then_some(basis.database_id()), position: basis.position(),
        });
    }
    let position = u64::try_from(header.position?.transaction.0).ok()?;
    Some(AdapterOrigin::Committed { database: None, position })
}

#[cfg(test)]
#[test]
fn read_origin_uses_the_recorded_version_of_a_tied_row() {
    use rtdb_value::{position::TxId, time::{EventPosition, Interval}};

    let own = [1; 16];
    let event = |version| EventHeader {
        position: Some(EventPosition { transaction: TxId(version), ordinal: 1 }),
        commit_position: 0, iid: Iid([3; 16]), system_from: Timestamp(10), valid_time: Interval::ALL,
        op: EventOp::Put,
    };
    assert_eq!(recorded_origin(own, None, event(7)), Some(AdapterOrigin::Committed { database: None, position: 7 }));
    assert_eq!(recorded_origin(own, None, event(8)), Some(AdapterOrigin::Committed { database: None, position: 8 }));
    let written = Some(Basis::new([2; 16], 5));
    assert_eq!(recorded_origin(own, written, event(8)), Some(AdapterOrigin::Committed { database: Some([2; 16]), position: 5 }));
}

fn not_typed(table: &TableName) -> Anomaly {
    Anomaly::from_code(crate::errors::NOT_A_TYPED_TABLE, format!("The table {table} holds a row whose id is not binary"))
}

/// Evidence requested with a typed read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdapterReadEvidence {
    None,
    Digest,
    Exact,
    /// Exact cut evidence plus per-row keyless audit proofs (zero overhead unless selected).
    Audit,
}

fn encode_typed_audit_value(encoder: &mut rtdb_history::audit::CanonicalRowEncoder, value: &rtdb_typed::model::Value) {
    use rtdb_typed::model::Value as TV;
    match value {
        TV::Null => encoder.write_null(),
        TV::Bool(v) => encoder.write_bool(*v),
        TV::Int64(v) => encoder.write_i64(*v),
        TV::Float64(v) => encoder.write_f64(v.0),
        TV::Decimal { scale, unscaled } => encoder.write_decimal(*scale, *unscaled),
        TV::Utf8(v) => encoder.write_utf8(v),
        TV::Binary(v) | TV::Id(v) | TV::Geometry(v) => encoder.write_binary(v),
        TV::Timestamp(v) => encoder.write_timestamp(*v),
        TV::Vector(values) => {
            encoder.begin_list(values.len());
            for v in values {
                encoder.write_f32(v.0);
            }
        }
        TV::Point { lon, lat } => encoder.write_point(lon.0, lat.0),
        TV::List(values) => {
            encoder.begin_list(values.len());
            for v in values {
                encode_typed_audit_value(encoder, v);
            }
        }
        TV::Struct(fields) => {
            let non_null: Vec<(&String, &TV)> = fields.iter().filter(|(_, v)| !v.is_null()).collect();
            encoder.begin_struct(non_null.len());
            for (name, val) in non_null {
                encoder.write_column_name(name);
                encode_typed_audit_value(encoder, val);
            }
        }
    }
}

/// Encodes a typed [`Row`] and its `_origin` version into canonical audit bytes.
pub(crate) fn canonical_typed_row_bytes(row: &Row, origin: u64) -> Vec<u8> {
    let mut encoder = rtdb_history::audit::CanonicalRowEncoder::new();
    let units: Vec<&[u8]> = row.units.iter().map(Vec::as_slice).collect();
    encoder.write_header(&row.id, &row.place, &units, row.valid.from, row.valid.to, row.expires, origin);
    let non_null: Vec<(&String, &rtdb_typed::model::Value)> = row
        .columns
        .iter()
        .filter(|(name, value)| !name.starts_with('_') && !value.is_null())
        .collect();
    encoder.write_column_count(non_null.len());
    for (name, value) in non_null {
        encoder.write_column_name(name);
        encode_typed_audit_value(&mut encoder, value);
    }
    encoder.finish()
}

fn encode_arrow_audit_cell(
    encoder: &mut rtdb_history::audit::CanonicalRowEncoder,
    array: &dyn arrow_array::Array,
    row: usize,
) -> Result<()> {
    use arrow_array::{
        BinaryArray, BooleanArray, Decimal128Array, FixedSizeBinaryArray, FixedSizeListArray, Float32Array,
        Float64Array, Int64Array, ListArray, StringArray, StructArray, TimestampMicrosecondArray,
    };
    use arrow_schema::DataType;
    let bad = || Anomaly::from_code(rtdb_history::errors::CERTIFICATE_INVALID, "Malformed columnar audit cell");
    if array.is_null(row) {
        encoder.write_null();
        return Ok(());
    }
    match array.data_type() {
        DataType::Boolean => encoder.write_bool(array.as_any().downcast_ref::<BooleanArray>().ok_or_else(bad)?.value(row)),
        DataType::Int64 => encoder.write_i64(array.as_any().downcast_ref::<Int64Array>().ok_or_else(bad)?.value(row)),
        DataType::Float64 => encoder.write_f64(array.as_any().downcast_ref::<Float64Array>().ok_or_else(bad)?.value(row)),
        DataType::Float32 => encoder.write_f32(array.as_any().downcast_ref::<Float32Array>().ok_or_else(bad)?.value(row)),
        DataType::Decimal128(_, scale) => {
            let arr = array.as_any().downcast_ref::<Decimal128Array>().ok_or_else(bad)?;
            encoder.write_decimal(u8::try_from(*scale).map_err(|_| bad())?, arr.value(row));
        }
        DataType::Utf8 => encoder.write_utf8(array.as_any().downcast_ref::<StringArray>().ok_or_else(bad)?.value(row)),
        DataType::Binary => encoder.write_binary(array.as_any().downcast_ref::<BinaryArray>().ok_or_else(bad)?.value(row)),
        DataType::FixedSizeBinary(_) => encoder.write_binary(array.as_any().downcast_ref::<FixedSizeBinaryArray>().ok_or_else(bad)?.value(row)),
        DataType::Timestamp(_, _) => encoder.write_timestamp(array.as_any().downcast_ref::<TimestampMicrosecondArray>().ok_or_else(bad)?.value(row)),
        DataType::FixedSizeList(_, _) => {
            let arr = array.as_any().downcast_ref::<FixedSizeListArray>().ok_or_else(bad)?;
            let slice = arr.value(row);
            encoder.begin_list(slice.len());
            for idx in 0..slice.len() {
                encode_arrow_audit_cell(encoder, slice.as_ref(), idx)?;
            }
        }
        DataType::List(_) => {
            let arr = array.as_any().downcast_ref::<ListArray>().ok_or_else(bad)?;
            let slice = arr.value(row);
            encoder.begin_list(slice.len());
            for idx in 0..slice.len() {
                encode_arrow_audit_cell(encoder, slice.as_ref(), idx)?;
            }
        }
        DataType::Struct(fields) => {
            let arr = array.as_any().downcast_ref::<StructArray>().ok_or_else(bad)?;
            let entries: BTreeMap<&str, &dyn arrow_array::Array> = fields
                .iter()
                .enumerate()
                .filter_map(|(idx, field)| {
                    let col = arr.column(idx).as_ref();
                    (!col.is_null(row)).then_some((field.name().as_str(), col))
                })
                .collect();
            encoder.begin_struct(entries.len());
            for (name, col) in entries {
                encoder.write_column_name(name);
                encode_arrow_audit_cell(encoder, col, row)?;
            }
        }
        _ => return Err(bad()),
    }
    Ok(())
}

/// Encodes one row of a columnar [`arrow_array::RecordBatch`] into `(origin_version, canonical_row_bytes)`.
pub(crate) fn canonical_columnar_row_bytes(batch: &arrow_array::RecordBatch, row: usize) -> Result<(u64, Vec<u8>)> {
    use arrow_array::{Array as _, BinaryArray, ListArray, TimestampMicrosecondArray, UInt64Array};
    use rtdb_typed::model::{EXPIRES, PLACE, UNITS, VALID_FROM, VALID_TO};
    let bad = || Anomaly::from_code(rtdb_history::errors::CERTIFICATE_INVALID, "Malformed columnar audit row");
    let schema = batch.schema();
    let id = batch.column(schema.index_of(ID).map_err(|_| bad())?).as_any().downcast_ref::<BinaryArray>().ok_or_else(bad)?.value(row);
    let place = batch.column(schema.index_of(PLACE).map_err(|_| bad())?).as_any().downcast_ref::<BinaryArray>().ok_or_else(bad)?.value(row);
    let units_list = batch.column(schema.index_of(UNITS).map_err(|_| bad())?).as_any().downcast_ref::<ListArray>().ok_or_else(bad)?;
    let units_arr = units_list.value(row);
    let units_bin = units_arr.as_any().downcast_ref::<BinaryArray>().ok_or_else(bad)?;
    let units: Vec<&[u8]> = (0..units_bin.len()).map(|i| units_bin.value(i)).collect();
    let valid_from_arr = batch.column(schema.index_of(VALID_FROM).map_err(|_| bad())?).as_any().downcast_ref::<TimestampMicrosecondArray>().ok_or_else(bad)?;
    let valid_from = if valid_from_arr.is_null(row) { i64::MIN } else { valid_from_arr.value(row) };
    let valid_to_arr = batch.column(schema.index_of(VALID_TO).map_err(|_| bad())?).as_any().downcast_ref::<TimestampMicrosecondArray>().ok_or_else(bad)?;
    let valid_to = (!valid_to_arr.is_null(row)).then(|| valid_to_arr.value(row));
    let expires_arr = batch.column(schema.index_of(EXPIRES).map_err(|_| bad())?).as_any().downcast_ref::<TimestampMicrosecondArray>().ok_or_else(bad)?;
    let expires = (!expires_arr.is_null(row)).then(|| expires_arr.value(row));
    let origin = batch.column(schema.index_of(read::ARROW_ORIGIN).map_err(|_| bad())?).as_any().downcast_ref::<UInt64Array>().ok_or_else(bad)?.value(row);

    let mut encoder = rtdb_history::audit::CanonicalRowEncoder::new();
    encoder.write_header(id, place, &units, valid_from, valid_to, expires, origin);
    let declared: BTreeMap<&str, &dyn arrow_array::Array> = schema
        .fields()
        .iter()
        .enumerate()
        .filter_map(|(idx, field)| {
            let name = field.name().as_str();
            if name.starts_with('_') { return None; }
            let col = batch.column(idx).as_ref();
            (!col.is_null(row)).then_some((name, col))
        })
        .collect();
    encoder.write_column_count(declared.len());
    for (name, col) in declared {
        encoder.write_column_name(name);
        encode_arrow_audit_cell(&mut encoder, col, row)?;
    }
    Ok((origin, encoder.finish()))
}

/// The session's custody grant for handing one adapter response frame to the transport.
pub struct AdapterReadGrant(crate::delivery::DeliveryGrant);

impl AdapterReadGrant {
    pub fn is_bounded(&self) -> bool {
        self.0.is_bounded()
    }

    pub fn transport(&self) -> &crate::delivery::DeliveryGrant {
        &self.0
    }

    pub fn into_transport(self) -> crate::delivery::DeliveryGrant {
        self.0
    }
}

impl From<DeliveryGrant> for AdapterReadGrant {
    fn from(delivery: DeliveryGrant) -> Self {
        Self(delivery)
    }
}

/// Acquires custody for one frame from the retained view that admitted the read.
#[async_trait]
pub trait AdapterReadDelivery: Send + Sync {
    async fn grant(&self, cancellation: &CancellationToken) -> Result<AdapterReadGrant>;
}

#[async_trait]
impl AdapterReadDelivery for AnswerRead {
    async fn grant(&self, _: &CancellationToken) -> Result<AdapterReadGrant> {
        self.grant().await.map(AdapterReadGrant::from)
    }
}

// ---------------------------------------------------------------------------
// Zero-copy Arrow columnar read pipeline (Pillar 3)
// ---------------------------------------------------------------------------

struct ColumnarPut {
    key: Vec<u8>,
    place: Vec<u8>,
    id: Vec<u8>,
    units: Vec<Vec<u8>>,
    expires: Option<i64>,
    written: Option<Basis>,
    /// Keep the page array and dense put offset together until history resolution and ordering finish.
    cells: Vec<Option<(arrow_schema::FieldRef, arrow_array::ArrayRef, usize)>>,
    charged: usize,
}

impl ColumnarPut {
    fn live_at(&self, now: i64) -> bool {
        self.expires.is_none_or(|expires| expires > now)
    }
}

struct ColumnarSlice {
    key: Vec<u8>,
    version: VersionId,
    put: Arc<ColumnarPut>,
    valid: ValidTime,
    origin: AdapterOrigin,
}

fn columnar_timestamp_micros(cell: rtdb_columnar::ArrowCell<'_>) -> Option<i64> {
    use arrow_array::{
        TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray,
    };
    use arrow_schema::{DataType, TimeUnit as ArrowTimeUnit};
    use rtdb_value::logical::TimeUnit;

    let cell = cell.physical().ok()?;
    if cell.field.metadata().contains_key(rtdb_columnar::EXTENSION_NAME_KEY) || cell.array.is_null(cell.row) {
        return None;
    }
    let (unit, ticks) = match cell.field.data_type() {
        DataType::Timestamp(ArrowTimeUnit::Second, _) => (
            TimeUnit::Second,
            cell.array.as_any().downcast_ref::<TimestampSecondArray>()?.value(cell.row),
        ),
        DataType::Timestamp(ArrowTimeUnit::Millisecond, _) => (
            TimeUnit::Millisecond,
            cell.array.as_any().downcast_ref::<TimestampMillisecondArray>()?.value(cell.row),
        ),
        DataType::Timestamp(ArrowTimeUnit::Microsecond, _) => (
            TimeUnit::Microsecond,
            cell.array.as_any().downcast_ref::<TimestampMicrosecondArray>()?.value(cell.row),
        ),
        DataType::Timestamp(ArrowTimeUnit::Nanosecond, _) => (
            TimeUnit::Nanosecond,
            cell.array.as_any().downcast_ref::<TimestampNanosecondArray>()?.value(cell.row),
        ),
        _ => return None,
    };
    unit.rescale_ticks(ticks, TimeUnit::Microsecond).ok()
}

fn columnar_float64(cell: rtdb_columnar::ArrowCell<'_>) -> Option<f64> {
    use arrow_array::{Float32Array, Float64Array};
    let cell = cell.physical().ok()?;
    if cell.field.metadata().contains_key(rtdb_columnar::EXTENSION_NAME_KEY) || cell.array.is_null(cell.row) {
        return None;
    }
    if let Some(arr) = cell.array.as_any().downcast_ref::<Float64Array>() {
        return Some(arr.value(cell.row));
    }
    cell.array
        .as_any()
        .downcast_ref::<Float32Array>()
        .map(|arr| f64::from(arr.value(cell.row)))
}

fn extract_columnar_units(event: &EventRef<'_>, table: &TableName) -> Result<Vec<Vec<u8>>> {
    let Some((field, array, row)) = event.put_column(rtdb_typed::model::UNITS) else {
        return Ok(Vec::new());
    };
    let cell = rtdb_columnar::ArrowCell { field, array, row };
    if cell.is_undefined()? {
        return Ok(Vec::new());
    }
    let list = cell
        .list()
        .ok_or_else(|| Anomaly::from_code(rtdb_tx::errors::STORED_ROW, format!("A row of {table} holds units that are not a list")))?;
    let mut units = BTreeSet::new();
    for item in list {
        let bytes = item
            .binary()
            .ok_or_else(|| Anomaly::from_code(rtdb_tx::errors::STORED_ROW, format!("A row of {table} holds a unit that is not binary")))?;
        units.insert(bytes.to_vec());
    }
    Ok(units.into_iter().collect())
}

fn columnar_put<'a>(
    defined: &'a Defined,
    visibility: Option<&'a Visibility>,
    access: RowAccess<'a>,
    needed_cols: &'a [bool],
) -> impl Fn(&EventRef<'_>) -> Result<Option<ColumnarPut>> + Send + Sync + 'a {
    move |event| {
        if !access.admits(visibility.and_then(|held| cells::event_visibility_label(event, &held.column))) {
            return Ok(None);
        }
        let key = cells::event_binary(event, ID).ok_or_else(|| not_typed(&defined.def.table))?;
        let (keyed_place, id) = split_key(key)
            .ok_or_else(|| Anomaly::from_code(rtdb_tx::errors::STORED_ROW, format!("A row of {} has no place in its key", defined.def.table)))?;
        if cells::event_binary(event, rtdb_typed::model::PLACE) != Some(keyed_place) {
            return Err(Anomaly::from_code(
                rtdb_tx::errors::STORED_ROW,
                format!("A row of {} has no place, or another than its key's", defined.def.table),
            ));
        }
        let units = extract_columnar_units(event, &defined.def.table)?;
        let expires = if defined.def.expires {
            match event.put_column(rtdb_typed::model::EXPIRES) {
                Some((field, array, row)) => {
                    let cell = rtdb_columnar::ArrowCell { field, array, row };
                    if cell.is_null()? {
                        None
                    } else {
                        Some(columnar_timestamp_micros(cell).ok_or_else(|| {
                            Anomaly::from_code(rtdb_tx::errors::STORED_ROW, "A stored expiry is not a timestamp")
                        })?)
                    }
                }
                None => None,
            }
        } else {
            None
        };
        let written = cells::event_written_basis(event);
        let mut cells_vec = Vec::with_capacity(defined.def.columns.len());
        let mut charged = key.len() + keyed_place.len() + id.len() + 64
            + units.iter().map(|u| u.len() + 24).sum::<usize>();
        for (col_idx, column) in defined.def.columns.iter().enumerate() {
            if !needed_cols[col_idx] {
                cells_vec.push(None);
                continue;
            }
            if let Some((field, array, row)) = event.shared_put_column(&column.name) {
                charged = charged.saturating_add(32);
                cells_vec.push(Some((Arc::clone(field), Arc::clone(array), row)));
            } else {
                cells_vec.push(None);
            }
        }
        Ok(Some(ColumnarPut {
            key: key.to_vec(),
            place: keyed_place.to_vec(),
            id: id.to_vec(),
            units,
            expires,
            written,
            cells: cells_vec,
            charged,
        }))
    }
}

fn columnar_put_bytes(put: &ColumnarPut) -> usize {
    put.charged
}

fn append_typed_value_to_array(ty: &rtdb_typed::model::ColumnType, values: &[&rtdb_typed::model::Value]) -> Result<arrow_array::ArrayRef> {
    use arrow_array::{
        ArrayRef, BinaryArray, BooleanArray, Decimal128Array, FixedSizeListArray, Float32Array, Float64Array,
        Int64Array, ListArray, StringArray, StructArray, TimestampMicrosecondArray,
    };
    use arrow_buffer::{NullBuffer, OffsetBuffer};
    use arrow_schema::{DataType, Field, Fields};
    use rtdb_typed::model::{ColumnType, F32, F64, Value as TV};

    let mismatch = || Anomaly::from_code(rtdb_tx::errors::STORED_ROW, format!("A stored cell does not have its column's type {ty:?}"));
    Ok(match ty {
        ColumnType::Bool => Arc::new(values.iter().map(|v| match v {
            TV::Bool(b) => Ok(Some(*b)),
            TV::Null => Ok(None),
            _ => Err(mismatch()),
        }).collect::<Result<BooleanArray>>()?),
        ColumnType::Int64 => Arc::new(values.iter().map(|v| match v {
            TV::Int64(n) => Ok(Some(*n)),
            TV::Null => Ok(None),
            _ => Err(mismatch()),
        }).collect::<Result<Int64Array>>()?),
        ColumnType::Float64 => Arc::new(values.iter().map(|v| match v {
            TV::Float64(F64(f)) => Ok(Some(*f)),
            TV::Null => Ok(None),
            _ => Err(mismatch()),
        }).collect::<Result<Float64Array>>()?),
        ColumnType::Decimal { precision, scale } => {
            let arr = values.iter().map(|v| match v {
                TV::Null => Ok(None),
                TV::Decimal { unscaled, .. } if ty.admits(v) => Ok(Some(*unscaled)),
                _ => Err(mismatch()),
            }).collect::<Result<Decimal128Array>>()?;
            Arc::new(arr.with_precision_and_scale(*precision, *scale as i8).map_err(|_| mismatch())?)
        }
        ColumnType::Utf8 => Arc::new(values.iter().map(|v| match v {
            TV::Utf8(s) => Ok(Some(s.as_str())),
            TV::Null => Ok(None),
            _ => Err(mismatch()),
        }).collect::<Result<StringArray>>()?),
        ColumnType::Geometry => Arc::new(values.iter().map(|v| match v {
            TV::Geometry(b) => Ok(Some(b.as_slice())),
            TV::Null => Ok(None),
            _ => Err(mismatch()),
        }).collect::<Result<BinaryArray>>()?),
        ColumnType::Binary | ColumnType::Id => Arc::new(values.iter().map(|v| match v {
            TV::Binary(b) | TV::Id(b) => Ok(Some(b.as_slice())),
            TV::Null => Ok(None),
            _ => Err(mismatch()),
        }).collect::<Result<BinaryArray>>()?),
        ColumnType::Timestamp => Arc::new(values.iter().map(|v| match v {
            TV::Timestamp(ts) => Ok(Some(*ts)),
            TV::Null => Ok(None),
            _ => Err(mismatch()),
        }).collect::<Result<TimestampMicrosecondArray>>()?.with_timezone("UTC")),
        ColumnType::Vector { dims } => {
            let width = usize::from(*dims);
            let mut items = Vec::with_capacity(values.len() * width);
            let mut valid = Vec::with_capacity(values.len());
            for v in values {
                match v {
                    TV::Vector(vec) if vec.len() == width => {
                        items.extend(vec.iter().map(|F32(x)| *x));
                        valid.push(true);
                    }
                    TV::Null => {
                        items.extend(std::iter::repeat_n(0.0, width));
                        valid.push(false);
                    }
                    _ => return Err(mismatch()),
                }
            }
            let item = Arc::new(Field::new("item", DataType::Float32, false));
            Arc::new(
                FixedSizeListArray::try_new(item, i32::from(*dims), Arc::new(Float32Array::from(items)), Some(NullBuffer::from(valid)))
                    .map_err(|_| mismatch())?,
            )
        }
        ColumnType::Point => {
            let (mut lons, mut lats, mut valid) = (Vec::with_capacity(values.len()), Vec::with_capacity(values.len()), Vec::with_capacity(values.len()));
            for v in values {
                match v {
                    TV::Point { lon: F64(lon), lat: F64(lat) } => {
                        lons.push(*lon);
                        lats.push(*lat);
                        valid.push(true);
                    }
                    TV::Null => {
                        lons.push(0.0);
                        lats.push(0.0);
                        valid.push(false);
                    }
                    _ => return Err(mismatch()),
                }
            }
            let fields = Fields::from(vec![
                Field::new("lon", DataType::Float64, false),
                Field::new("lat", DataType::Float64, false),
            ]);
            let cols: Vec<ArrayRef> = vec![Arc::new(Float64Array::from(lons)), Arc::new(Float64Array::from(lats))];
            Arc::new(StructArray::try_new(fields, cols, Some(NullBuffer::from(valid))).map_err(|_| mismatch())?)
        }
        ColumnType::List(element) => {
            let mut offsets = vec![0usize];
            let mut items = Vec::new();
            let mut valid = Vec::with_capacity(values.len());
            for v in values {
                match v {
                    TV::List(list) => {
                        items.extend(list.iter());
                        valid.push(true);
                    }
                    TV::Null => valid.push(false),
                    _ => return Err(mismatch()),
                }
                offsets.push(items.len());
            }
            let child = append_typed_value_to_array(element, &items)?;
            Arc::new(
                ListArray::try_new(
                    Arc::new(read::arrow_field("item", element, true)),
                    OffsetBuffer::from_lengths(offsets.windows(2).map(|p| p[1] - p[0])),
                    child,
                    Some(NullBuffer::from(valid)),
                )
                .map_err(|_| mismatch())?,
            )
        }
        ColumnType::Struct(fields) => {
            let null = TV::Null;
            let mut valid = Vec::with_capacity(values.len());
            for v in values {
                match v {
                    TV::Struct(_) => valid.push(true),
                    TV::Null => valid.push(false),
                    _ => return Err(mismatch()),
                }
            }
            if fields.is_empty() {
                return Ok(Arc::new(StructArray::new_empty_fields(values.len(), Some(NullBuffer::from(valid)))));
            }
            let cols = fields.iter().map(|f| {
                let children: Vec<&TV> = values.iter().map(|v| match v {
                    TV::Struct(m) => m.get(&f.name).unwrap_or(&null),
                    _ => &null,
                }).collect();
                append_typed_value_to_array(&f.ty, &children)
            }).collect::<Result<Vec<_>>>()?;
            let arrow_fields = Fields::from(fields.iter().map(|f| read::arrow_field(&f.name, &f.ty, f.nullable)).collect::<Vec<_>>());
            Arc::new(StructArray::try_new(arrow_fields, cols, Some(NullBuffer::from(valid))).map_err(|_| mismatch())?)
        }
    })
}

fn cell_to_typed_value(ty: &rtdb_typed::model::ColumnType, cell: rtdb_columnar::ArrowCell<'_>) -> Result<rtdb_typed::model::Value> {
    use arrow_array::BooleanArray;
    use rtdb_typed::model::{ColumnType, F32, F64, Value as TV};
    use rtdb_value::logical::ListKind;

    let cell = cell.physical()?;
    if cell.is_null()? {
        return Ok(TV::Null);
    }
    let mismatch = || Anomaly::from_code(rtdb_tx::errors::STORED_ROW, format!("A stored cell does not have its column's type {ty:?}"));
    Ok(match ty {
        ColumnType::Bool if !cell.field.metadata().contains_key(rtdb_columnar::EXTENSION_NAME_KEY) => {
            TV::Bool(cell.array.as_any().downcast_ref::<BooleanArray>().ok_or_else(mismatch)?.value(cell.row))
        }
        ColumnType::Int64 => TV::Int64(cell.int64().ok_or_else(mismatch)?),
        ColumnType::Float64 => TV::Float64(F64(columnar_float64(cell).ok_or_else(mismatch)?)),
        ColumnType::Decimal { .. } => {
            let (params, bytes) = cell.decimal_coefficient()?.filter(|(p, _)| p.bit_width == 128).ok_or_else(mismatch)?;
            let unscaled = i128::from_be_bytes(*bytes.last_chunk::<16>().expect("32-byte coefficient"));
            let scale = u8::try_from(params.scale).map_err(|_| mismatch())?;
            let value = TV::Decimal { scale, unscaled };
            if !ty.admits(&value) {
                return Err(mismatch());
            }
            value
        }
        ColumnType::Utf8 => TV::Utf8(cell.utf8().ok_or_else(mismatch)?.to_owned()),
        ColumnType::Binary => TV::Binary(cell.binary().ok_or_else(mismatch)?.to_vec()),
        ColumnType::Id => TV::Id(cell.binary().ok_or_else(mismatch)?.to_vec()),
        ColumnType::Geometry => TV::Geometry(cell.binary().ok_or_else(mismatch)?.to_vec()),
        ColumnType::Timestamp => TV::Timestamp(columnar_timestamp_micros(cell).ok_or_else(mismatch)?),
        ColumnType::Vector { .. } if matches!(cell.sequence_kind(), Some(ListKind::List | ListKind::FixedSizeList(_))) => {
            TV::Vector(
                cell.sequence()
                    .ok_or_else(mismatch)?
                    .map(|el| columnar_float64(el).map(|v| F32(v as f32)).ok_or_else(mismatch))
                    .collect::<Result<_>>()?,
            )
        }
        ColumnType::Point => {
            let coord = |name| {
                cell.structure()
                    .and_then(|mut fields| fields.find(|f| f.field.name() == name))
                    .and_then(columnar_float64)
                    .map(F64)
                    .ok_or_else(mismatch)
            };
            TV::Point { lon: coord("lon")?, lat: coord("lat")? }
        }
        ColumnType::List(item) => {
            TV::List(cell.list().ok_or_else(mismatch)?.map(|c| cell_to_typed_value(item, c)).collect::<Result<_>>()?)
        }
        ColumnType::Struct(fields) => {
            let children = cell.structure().ok_or_else(mismatch)?;
            let mut map = BTreeMap::new();
            for child in children {
                if let Some(f) = fields.iter().find(|f| f.name == *child.field.name()) {
                    let v = cell_to_typed_value(&f.ty, child)?;
                    if !v.is_null() {
                        map.insert(f.name.clone(), v);
                    }
                }
            }
            TV::Struct(map)
        }
        ColumnType::Bool | ColumnType::Vector { .. } => return Err(mismatch()),
    })
}

/// Builds a wire-schema Arrow column directly from the sliced Arrow cells of `slices`, using zero-copy
/// `arrow_select::concat::concat` whenever physical storage types match the target wire type.
fn build_column_from_slices(
    defined: &Defined,
    col_idx: usize,
    column: &rtdb_typed::model::ColumnDef,
    slices: &[ColumnarSlice],
    needed: bool,
) -> Result<arrow_array::ArrayRef> {
    use arrow_array::{
        Array, ArrayRef, BinaryArray, BooleanArray, Decimal128Array, Float64Array, Int64Array, StringArray,
        TimestampMicrosecondArray, new_null_array,
    };
    use rtdb_typed::model::{ColumnType, Value as TV};

    let target_ty = read::arrow_data_type(&column.ty);
    if !needed || slices.is_empty() {
        return Ok(new_null_array(&target_ty, slices.len()));
    }
    let has_backfill = defined.added.contains_key(&column.name);

    // Direct Arrow-buffer fast path: when no backfill applies and every present slice has the exact wire DataType
    // and no extension metadata, concatenate the Arrow buffers directly without any Value intermediate.
    let direct_compatible = !has_backfill
        && matches!(
            column.ty,
            ColumnType::Bool
                | ColumnType::Int64
                | ColumnType::Float64
                | ColumnType::Utf8
                | ColumnType::Binary
                | ColumnType::Id
                | ColumnType::Timestamp
        )
        && slices.iter().all(|s| match &s.put.cells[col_idx] {
            None => true,
            Some((field, arr, _)) => {
                !field.metadata().contains_key(rtdb_columnar::EXTENSION_NAME_KEY) && arr.data_type() == &target_ty
            }
        });
    if direct_compatible {
        if let Some((_, source, start)) = &slices[0].put.cells[col_idx]
            && slices.iter().all(|s| s.put.cells[col_idx].as_ref().is_some_and(|(_, array, _)| Arc::ptr_eq(source, array)))
        {
            let offsets = slices.iter().map(|s| s.put.cells[col_idx].as_ref().unwrap().2);
            if offsets.clone().eq(*start..*start + slices.len()) {
                return Ok(source.slice(*start, slices.len()));
            }
            let indices = arrow_array::UInt64Array::from_iter_values(offsets.map(|i| i as u64));
            return arrow_select::take::take(source.as_ref(), &indices, None)
                .map_err(|e| Anomaly::from_code(rtdb_tx::errors::STORED_ROW, format!("Columnar take failed: {e}")));
        }
        let single_null = new_null_array(&target_ty, 1);
        // A merged history can span several pages or lack a column on older pages.
        // Gather directly from the source runs, including repeated valid-time slices.
        let mut sources: Vec<&dyn Array> = Vec::new();
        let mut indices = Vec::with_capacity(slices.len());
        for slice in slices {
            let (array, row) = match &slice.put.cells[col_idx] {
                Some((_, arr, offset)) => (arr.as_ref(), *offset),
                None => (single_null.as_ref(), 0),
            };
            if sources.last().is_none_or(|last| !std::ptr::eq(*last, array)) {
                sources.push(array);
            }
            indices.push((sources.len() - 1, row));
        }
        return arrow_select::interleave::interleave(&sources, &indices)
            .map_err(|e| Anomaly::from_code(rtdb_tx::errors::STORED_ROW, format!("Columnar interleave failed: {e}")));
    }

    // Typed Arrow-to-Arrow builder for scalar columns with backfills/promotions/unions, avoiding BTreeMap.
    let mismatch = || Anomaly::from_code(rtdb_tx::errors::STORED_ROW, format!("A stored cell does not have its column's type {:?}", column.ty));
    let written_pos = |s: &ColumnarSlice| s.put.written.map(|b| b.position());
    match &column.ty {
        ColumnType::Bool => {
            let mut out = Vec::with_capacity(slices.len());
            for s in slices {
                if has_backfill && defined.predates(&column.name, written_pos(s)) {
                    out.push(match column.backfill.as_ref() {
                        Some(TV::Bool(b)) => Some(*b),
                        None | Some(TV::Null) => None,
                        _ => return Err(mismatch()),
                    });
                } else if let Some((field, arr, offset)) = &s.put.cells[col_idx] {
                    let cell = rtdb_columnar::ArrowCell { field, array: arr.as_ref(), row: *offset }.physical()?;
                    if cell.is_null()? {
                        out.push(None);
                    } else if !cell.field.metadata().contains_key(rtdb_columnar::EXTENSION_NAME_KEY) {
                        out.push(Some(cell.array.as_any().downcast_ref::<BooleanArray>().ok_or_else(mismatch)?.value(cell.row)));
                    } else {
                        return Err(mismatch());
                    }
                } else {
                    out.push(None);
                }
            }
            Ok(Arc::new(BooleanArray::from(out)) as ArrayRef)
        }
        ColumnType::Int64 => {
            let mut out = Vec::with_capacity(slices.len());
            for s in slices {
                if has_backfill && defined.predates(&column.name, written_pos(s)) {
                    out.push(match column.backfill.as_ref() {
                        Some(TV::Int64(n)) => Some(*n),
                        None | Some(TV::Null) => None,
                        _ => return Err(mismatch()),
                    });
                } else if let Some((field, arr, offset)) = &s.put.cells[col_idx] {
                    let cell = rtdb_columnar::ArrowCell { field, array: arr.as_ref(), row: *offset }.physical()?;
                    if cell.is_null()? {
                        out.push(None);
                    } else {
                        out.push(Some(cell.int64().ok_or_else(mismatch)?));
                    }
                } else {
                    out.push(None);
                }
            }
            Ok(Arc::new(Int64Array::from(out)) as ArrayRef)
        }
        ColumnType::Float64 => {
            let mut out = Vec::with_capacity(slices.len());
            for s in slices {
                if has_backfill && defined.predates(&column.name, written_pos(s)) {
                    out.push(match column.backfill.as_ref() {
                        Some(TV::Float64(f)) => Some(f.0),
                        None | Some(TV::Null) => None,
                        _ => return Err(mismatch()),
                    });
                } else if let Some((field, arr, offset)) = &s.put.cells[col_idx] {
                    let cell = rtdb_columnar::ArrowCell { field, array: arr.as_ref(), row: *offset }.physical()?;
                    if cell.is_null()? {
                        out.push(None);
                    } else {
                        out.push(Some(columnar_float64(cell).ok_or_else(mismatch)?));
                    }
                } else {
                    out.push(None);
                }
            }
            Ok(Arc::new(Float64Array::from(out)) as ArrayRef)
        }
        ColumnType::Decimal { precision, scale } => {
            let mut out = Vec::with_capacity(slices.len());
            for s in slices {
                if has_backfill && defined.predates(&column.name, written_pos(s)) {
                    out.push(match column.backfill.as_ref() {
                        Some(v @ TV::Decimal { unscaled, .. }) if column.ty.admits(v) => Some(*unscaled),
                        None | Some(TV::Null) => None,
                        _ => return Err(mismatch()),
                    });
                } else if let Some((field, arr, offset)) = &s.put.cells[col_idx] {
                    let cell = rtdb_columnar::ArrowCell { field, array: arr.as_ref(), row: *offset }.physical()?;
                    if cell.is_null()? {
                        out.push(None);
                    } else {
                        let (params, bytes) = cell.decimal_coefficient()?.filter(|(p, _)| p.bit_width == 128).ok_or_else(mismatch)?;
                        let unscaled = i128::from_be_bytes(*bytes.last_chunk::<16>().expect("32-byte coefficient"));
                        let cell_scale = u8::try_from(params.scale).map_err(|_| mismatch())?;
                        let v = TV::Decimal { scale: cell_scale, unscaled };
                        if !column.ty.admits(&v) {
                            return Err(mismatch());
                        }
                        out.push(Some(unscaled));
                    }
                } else {
                    out.push(None);
                }
            }
            let arr = Decimal128Array::from(out)
                .with_precision_and_scale(*precision, *scale as i8)
                .map_err(|_| mismatch())?;
            Ok(Arc::new(arr) as ArrayRef)
        }
        ColumnType::Utf8 => {
            let mut builder = arrow_array::builder::StringBuilder::with_capacity(slices.len(), slices.len() * 16);
            for s in slices {
                if has_backfill && defined.predates(&column.name, written_pos(s)) {
                    match column.backfill.as_ref() {
                        Some(TV::Utf8(text)) => builder.append_value(text),
                        None | Some(TV::Null) => builder.append_null(),
                        _ => return Err(mismatch()),
                    }
                } else if let Some((field, arr, offset)) = &s.put.cells[col_idx] {
                    let cell = rtdb_columnar::ArrowCell { field, array: arr.as_ref(), row: *offset }.physical()?;
                    if cell.is_null()? {
                        builder.append_null();
                    } else {
                        builder.append_value(cell.utf8().ok_or_else(mismatch)?);
                    }
                } else {
                    builder.append_null();
                }
            }
            Ok(Arc::new(builder.finish()) as ArrayRef)
        }
        ColumnType::Binary | ColumnType::Id | ColumnType::Geometry => {
            let mut builder = arrow_array::builder::BinaryBuilder::with_capacity(slices.len(), slices.len() * 16);
            for s in slices {
                if has_backfill && defined.predates(&column.name, written_pos(s)) {
                    match column.backfill.as_ref() {
                        Some(TV::Binary(bytes) | TV::Id(bytes) | TV::Geometry(bytes)) => builder.append_value(bytes),
                        None | Some(TV::Null) => builder.append_null(),
                        _ => return Err(mismatch()),
                    }
                } else if let Some((field, arr, offset)) = &s.put.cells[col_idx] {
                    let cell = rtdb_columnar::ArrowCell { field, array: arr.as_ref(), row: *offset }.physical()?;
                    if cell.is_null()? {
                        builder.append_null();
                    } else {
                        builder.append_value(cell.binary().ok_or_else(mismatch)?);
                    }
                } else {
                    builder.append_null();
                }
            }
            Ok(Arc::new(builder.finish()) as ArrayRef)
        }
        ColumnType::Timestamp => {
            let mut out = Vec::with_capacity(slices.len());
            for s in slices {
                if has_backfill && defined.predates(&column.name, written_pos(s)) {
                    out.push(match column.backfill.as_ref() {
                        Some(TV::Timestamp(ts)) => Some(*ts),
                        None | Some(TV::Null) => None,
                        _ => return Err(mismatch()),
                    });
                } else if let Some((field, arr, offset)) = &s.put.cells[col_idx] {
                    let cell = rtdb_columnar::ArrowCell { field, array: arr.as_ref(), row: *offset }.physical()?;
                    if cell.is_null()? {
                        out.push(None);
                    } else {
                        out.push(Some(columnar_timestamp_micros(cell).ok_or_else(mismatch)?));
                    }
                } else {
                    out.push(None);
                }
            }
            Ok(Arc::new(TimestampMicrosecondArray::from(out).with_timezone("UTC")) as ArrayRef)
        }
        ColumnType::Vector { .. } | ColumnType::Point | ColumnType::List(_) | ColumnType::Struct(_) => {
            let mut vals = Vec::with_capacity(slices.len());
            for s in slices {
                let v = if has_backfill && defined.predates(&column.name, written_pos(s)) {
                    column.backfill.clone().unwrap_or(TV::Null)
                } else if let Some((field, arr, offset)) = &s.put.cells[col_idx] {
                    cell_to_typed_value(&column.ty, rtdb_columnar::ArrowCell { field, array: arr.as_ref(), row: *offset })?
                } else {
                    TV::Null
                };
                vals.push(v);
            }
            let refs: Vec<&TV> = vals.iter().collect();
            append_typed_value_to_array(&column.ty, &refs)
        }
    }
}

fn build_wire_batch_from_slices(
    defined: &Defined,
    slices: &[ColumnarSlice],
    needed_cols: &[bool],
) -> Result<arrow_array::RecordBatch> {
    use arrow_array::{
        ArrayRef, BinaryArray, FixedSizeBinaryArray, RecordBatch, TimestampMicrosecondArray, UInt64Array,
        builder::{BinaryBuilder, ListBuilder},
    };
    use arrow_schema::{DataType, Field};

    let schema = read::arrow_read_schema(&defined.def);
    if slices.is_empty() {
        return Ok(RecordBatch::new_empty(schema));
    }
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    columns.push(Arc::new(slices.iter().map(|s| Some(s.put.id.as_slice())).collect::<BinaryArray>()));
    columns.push(Arc::new(slices.iter().map(|s| Some(s.put.place.as_slice())).collect::<BinaryArray>()));
    let mut units = ListBuilder::new(BinaryBuilder::new()).with_field(Arc::new(Field::new("item", DataType::Binary, false)));
    for s in slices {
        for unit in &s.put.units {
            units.values().append_value(unit);
        }
        units.append(true);
    }
    columns.push(Arc::new(units.finish()));
    columns.push(Arc::new(
        TimestampMicrosecondArray::from_iter(
            slices.iter().map(|s| (s.valid != ValidTime::ALWAYS).then_some(s.valid.from)),
        )
        .with_timezone("UTC"),
    ));
    columns.push(Arc::new(
        TimestampMicrosecondArray::from_iter(slices.iter().map(|s| s.valid.to)).with_timezone("UTC"),
    ));
    columns.push(Arc::new(
        TimestampMicrosecondArray::from_iter(slices.iter().map(|s| s.put.expires)).with_timezone("UTC"),
    ));
    for (col_idx, column) in defined.def.columns.iter().enumerate() {
        columns.push(build_column_from_slices(defined, col_idx, column, slices, needed_cols[col_idx])?);
    }
    let origins: UInt64Array = slices
        .iter()
        .map(|s| match s.origin {
            AdapterOrigin::Committed { position, .. } => position,
            AdapterOrigin::Staged => 0,
        })
        .collect();
    columns.push(Arc::new(origins));
    let origin_dbs = FixedSizeBinaryArray::try_from_sparse_iter_with_size(
        slices.iter().map(|s| match s.origin {
            AdapterOrigin::Committed { database, .. } => database,
            AdapterOrigin::Staged => None,
        }),
        16,
    )
    .map_err(|e| Anomaly::from_code(rtdb_tx::errors::STORED_ROW, e.to_string()))?;
    columns.push(Arc::new(origin_dbs));
    RecordBatch::try_new(schema, columns)
        .map_err(|e| Anomaly::from_code(rtdb_tx::errors::STORED_ROW, format!("Columnar batch mismatch: {e}")))
}

fn mask_unprojected_columns(
    batch: arrow_array::RecordBatch,
    def: &rtdb_typed::model::TableDef,
    project: &rtdb_typed::query::Projection,
) -> Result<arrow_array::RecordBatch> {
    if matches!(project, rtdb_typed::query::Projection::All) {
        return Ok(batch);
    }
    let schema = batch.schema();
    let num_rows = batch.num_rows();
    let mut columns = batch.columns().to_vec();
    for (idx, col) in def.columns.iter().enumerate() {
        if !project.keeps(&col.name) {
            columns[6 + idx] = arrow_array::new_null_array(&read::arrow_data_type(&col.ty), num_rows);
        }
    }
    arrow_array::RecordBatch::try_new(schema, columns)
        .map_err(|e| Anomaly::from_code(rtdb_tx::errors::STORED_ROW, format!("Projection batch error: {e}")))
}

async fn visit_columnar_versions(
    captured: &OrderedRanges<'_>,
    cut: Cut,
    live_at: Timestamp,
    valid_time: bool,
    events: Vec<ProjectedEvent<ColumnarPut>>,
    mut visit: impl FnMut(VersionId, Arc<ColumnarPut>, ValidTime, AdapterOrigin) -> Result<()>,
) -> Result<()> {
    let own = cut.basis.database_id();
    let erase = events
        .iter()
        .filter(|event| event.header.op == EventOp::Erase)
        .map(|event| event.header.precedence())
        .max();
    let mut covered = rtdb_index::derive::ValidCoverage::default();
    for ProjectedEvent { header, put } in events {
        if erase.is_some_and(|erase| header.precedence() <= erase) {
            continue;
        }
        let lo = header.valid_time.lower().0;
        let hi = header.valid_time.upper().0;
        if let Some(put) = put
            && put.live_at(live_at.0)
        {
            let shown = covered.uncovered(lo, hi);
            if !shown.is_empty() {
                let origin = match recorded_origin(own, put.written, header) {
                    Some(origin) => origin,
                    None => AdapterOrigin::Committed {
                        database: None,
                        position: captured.written_at(header.system_from).await?,
                    },
                };
                let put = Arc::new(put);
                for (from, to) in shown {
                    let valid = if valid_time {
                        ValidTime { from, to: (to < i64::MAX).then_some(to) }
                    } else {
                        ValidTime::ALWAYS
                    };
                    visit(header.version().into(), Arc::clone(&put), valid, origin)?;
                }
            }
        }
        covered.cover(lo, hi);
    }
    Ok(())
}

async fn eval_primary_columnar(
    source: &DurableSections<'_>,
    plan: &read::PrimaryColumnarPlan<'_>,
    visibility: Option<&Visibility>,
    access: RowAccess<'_>,
    track_erasure: bool,
    budget: &mut ReadBudget,
) -> Result<(read::ColumnarRows, Option<rtdb_typed::recorded_answer::AnswerErasure>, u64)> {
    let defined = plan.defined();
    let predicate = plan.predicate();
    let table = defined.def.table.table_ref();
    let limit = NonZeroUsize::new(plan.limit()).expect("a row page has a positive limit");
    let mut walk = plan.walk()?;
    let allowance_slices = plan.limit().saturating_add(1024);

    let needed_cols = plan.project().input_columns(&defined.def, predicate.row_filter());
    let mut allowance = RowWindowAllowance::new(limit);
    let mut remaining_slices = allowance_slices;
    let mut slices = Vec::new();
    let counts = |events: &[ProjectedEvent<ColumnarPut>]| {
        events.iter().any(|event| {
            event.put.as_ref().is_some_and(|put| put.live_at(source.cut.system_time.0))
        })
    };

    let zone_map = build_zone_map_query(source.head, &table, defined, predicate, visibility, access, source.cut);
    let zone_map_ref = (!zone_map.is_unrestricted()).then_some(&zone_map);
    let mut local_stats = rtdb_fold_persisted::persisted::ZoneMapPruningStats::default();

    while let Some((range, remaining)) = walk.current() {
        let keys = byte_range(range.keys.clone())?;
        let seek = rtdb_fold_persisted::persisted::KeySeek { range: &keys, reverse: range.reverse, wanted: Some(remaining.get()) };
        let found = rtdb_fold_persisted::persisted::seek_projected_with_zone_map(
            source.range.head(),
            source.storage.engine_files(),
            &table,
            source.cut,
            &[seek],
            predicate.valid,
            shown_from(defined, predicate.valid, source.cut),
            &counts,
            Some(&mut allowance),
            &mut budget.0,
            zone_map_ref,
            Some(&mut local_stats),
            columnar_put(defined, visibility, access, &needed_cols),
            columnar_put_bytes,
        )
        .await?;
        let [entries]: [_; 1] = found.entries.try_into().map_err(|_| {
            Anomaly::from_code(rtdb_tx::errors::STORED_ROW, "Primary seek did not return exactly one range")
        })?;
        for (id, events) in entries {
            let EntityId::Binary(key) = &id else { return Err(not_typed(&defined.def.table)); };
            walk.observe(key, counts(&events))?;
            visit_columnar_versions(
                &source.range,
                source.cut,
                source.cut.system_time,
                defined.def.valid_time(),
                events,
                |version, put, valid, origin| {
                    if put.key != *key {
                        return Err(Anomaly::from_code(rtdb_tx::errors::STORED_ROW, "Columnar history belongs to another key"));
                    }
                    remaining_slices = remaining_slices.checked_sub(1).ok_or_else(|| {
                        Anomaly::from_code(
                            rtdb_value::errors::ROW_PAGE_UNBOUNDED,
                            "The row window has too many surviving valid-time slices",
                        )
                    })?;
                    // The fetch charged the put, which every slice shares. A slice adds its own slot and key.
                    budget.charge((std::mem::size_of::<ColumnarSlice>() + put.key.len()) as u64)?;
                    slices.push(ColumnarSlice { key: put.key.clone(), version, put, valid, origin });
                    Ok(())
                },
            )
            .await?;
        }
        if !found.exhausted { break; }
        walk.drained(range)?;
    }
    source.record_zone_map_stats(local_stats);
    source.record_base_table_access(local_stats.pages_decoded, slices.len() as u64, !slices.is_empty());

    slices.retain(|slice| plan.admits_slice(&slice.key, &slice.put.place, &slice.valid));
    slices.sort_by(|a, b| plan.compare_slices((&a.key, a.valid.from), (&b.key, b.valid.from)));

    let batch = build_wire_batch_from_slices(defined, &slices, &needed_cols)?;

    let window = plan.prefix(&batch, walk)?;
    let output_end = window.output_end;
    let examined_end = window.examined_end;
    let examined = examined_end as u64;
    let mut erasure = rtdb_typed::recorded_answer::AnswerErasure::default();
    if track_erasure {
        for slice in &slices[..examined_end] {
            read::PrimaryColumnarPlan::record_erasure(&mut erasure, &table, slice.version, &slice.put.units, budget)?;
        }
    }

    let prefix = batch.slice(0, output_end);
    let limited = match window.mask.as_ref().map(|bits| bits.slice(0, output_end)) {
        Some(bits) if bits.count_set_bits() != output_end => {
            let filter = arrow_array::BooleanArray::new(bits, None);
            arrow_select::filter::filter_record_batch(&prefix, &filter)
                .map_err(|e| Anomaly::from_code(rtdb_tx::errors::STORED_ROW, format!("Columnar filter error: {e}")))?
        }
        _ => prefix,
    };
    let projected = mask_unprojected_columns(limited, &defined.def, plan.project())?;
    let (resume, row_erasure) = window.finish(track_erasure.then_some(erasure));
    Ok((read::ColumnarRows { batch: projected, resume }, row_erasure, examined))
}

/// Exercise the primary projection on a single page of already resolved puts.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub fn project_event_batch_columnar(
    batch: &rtdb_format::batch::EventBatch,
    defined: &Defined,
    project: &rtdb_typed::query::Projection,
    filter: Option<&rtdb_typed::filter::Filter>,
    visibility: Option<&Visibility>,
    access: RowAccess<'_>,
    own_database: [u8; 16],
    live_at: Timestamp,
    valid_select: rtdb_typed::filter::ValidSelect,
    limit: Option<usize>,
) -> Result<arrow_array::RecordBatch> {
    let needed = project.input_columns(&defined.def, filter);
    let decode = columnar_put(defined, visibility, access, &needed);
    let mut slices = Vec::new();
    for row in 0..batch.len() {
        let event = batch.borrow_event(row)?;
        let header = event.header();
        if header.op != EventOp::Put { continue; }
        let Some(put) = decode(&event)? else { continue };
        let valid = if defined.def.valid_time() {
            ValidTime {
                from: header.valid_time.lower().0,
                to: (header.valid_time.upper() != Timestamp::MAX).then_some(header.valid_time.upper().0),
            }
        } else { ValidTime::ALWAYS };
        if !valid_select.admits(&valid) || !put.live_at(live_at.0) { continue; }
        let origin = recorded_origin(own_database, put.written, header)
            .unwrap_or(AdapterOrigin::Committed { database: None, position: 0 });
        slices.push(ColumnarSlice {
            key: put.key.clone(), version: header.version().into(), put: Arc::new(put), valid, origin,
        });
    }
    let mut result = build_wire_batch_from_slices(defined, &slices, &needed)?;
    if let Some(filter) = filter {
        result = read::filter_columnar_batch(&result, &defined.def, filter)
            .ok_or_else(|| Anomaly::from_code(rtdb_typed::errors::INVALID_PREDICATE, "Unsupported columnar filter"))??;
    }
    if let Some(limit) = limit
        && result.num_rows() > limit
    {
        result = result.slice(0, limit);
    }
    mask_unprojected_columns(result, &defined.def, project)
}

/// Decodes a final post-filter, post-limit wire-schema `RecordBatch` to `Vec<AdapterRow>` (used only when
/// `Guard::Answer` recording needs a canonical answer digest).
fn decode_wire_batch_to_rows(
    def: &rtdb_typed::model::TableDef,
    batch: &arrow_array::RecordBatch,
) -> Result<Vec<AdapterRow>> {
    use arrow_array::{
        Array, BinaryArray, FixedSizeBinaryArray, ListArray, TimestampMicrosecondArray, UInt64Array,
    };

    if batch.num_rows() == 0 {
        return Ok(Vec::new());
    }
    let bad = || Anomaly::from_code(rtdb_tx::errors::STORED_ROW, "Invalid wire columnar batch");
    let ids = batch.column_by_name(ID).and_then(|c| c.as_any().downcast_ref::<BinaryArray>()).ok_or_else(bad)?;
    let places = batch.column_by_name(rtdb_typed::model::PLACE).and_then(|c| c.as_any().downcast_ref::<BinaryArray>()).ok_or_else(bad)?;
    let units = batch.column_by_name(rtdb_typed::model::UNITS).and_then(|c| c.as_any().downcast_ref::<ListArray>()).ok_or_else(bad)?;
    let vfrom = batch.column_by_name(rtdb_typed::model::VALID_FROM).and_then(|c| c.as_any().downcast_ref::<TimestampMicrosecondArray>()).ok_or_else(bad)?;
    let vto = batch.column_by_name(rtdb_typed::model::VALID_TO).and_then(|c| c.as_any().downcast_ref::<TimestampMicrosecondArray>()).ok_or_else(bad)?;
    let exp = batch.column_by_name(rtdb_typed::model::EXPIRES).and_then(|c| c.as_any().downcast_ref::<TimestampMicrosecondArray>()).ok_or_else(bad)?;
    let origins = batch.column_by_name(read::ARROW_ORIGIN).and_then(|c| c.as_any().downcast_ref::<UInt64Array>()).ok_or_else(bad)?;
    let origin_dbs = batch.column_by_name(read::ARROW_ORIGIN_DATABASE).and_then(|c| c.as_any().downcast_ref::<FixedSizeBinaryArray>()).ok_or_else(bad)?;

    let mut rows = Vec::with_capacity(batch.num_rows());
    for i in 0..batch.num_rows() {
        let row_units = units.value(i);
        let row_units = row_units.as_any().downcast_ref::<BinaryArray>().ok_or_else(bad)?;
        let valid = match ((!vfrom.is_null(i)).then(|| vfrom.value(i)), (!vto.is_null(i)).then(|| vto.value(i))) {
            (None, None) => ValidTime::ALWAYS,
            (from, to) => ValidTime::new(from.unwrap_or(i64::MIN), to).ok_or_else(bad)?,
        };
        let mut columns = BTreeMap::new();
        for (col_idx, col) in def.columns.iter().enumerate() {
            let field = batch.schema_ref().field(6 + col_idx);
            let array = batch.column(6 + col_idx).as_ref();
            let value = cell_to_typed_value(&col.ty, rtdb_columnar::ArrowCell { field, array, row: i })?;
            if !value.is_null() {
                columns.insert(col.name.clone(), value);
            }
        }
        let origin_pos = origins.value(i);
        let origin_db = if origin_dbs.is_null(i) {
            None
        } else {
            Some(origin_dbs.value(i).try_into().map_err(|_| bad())?)
        };
        let origin = if origin_pos == 0 {
            AdapterOrigin::Staged
        } else {
            AdapterOrigin::Committed { database: origin_db, position: origin_pos }
        };
        rows.push((
            Row {
                id: ids.value(i).to_vec(),
                place: places.value(i).to_vec(),
                units: row_units.iter().flatten().map(<[u8]>::to_vec).collect(),
                valid,
                expires: (!exp.is_null(i)).then(|| exp.value(i)),
                columns,
            },
            origin,
        ));
    }
    Ok(rows)
}

// ---------------------------------------------------------------------------
// Covering / Index-Only Scans & Late Materialization (Read Endgame #1)
// ---------------------------------------------------------------------------

const INDEX_ZONE_MAP_SALT: [u8; 32] = *b"rtdb-index-zone-map-salt-v1\0\0\0\0\0";

struct TypedCoveringPlan {
    index_name: String,
    index_columns: Vec<String>,
    section_key: SectionKey,
    descriptor: rtdb_index::coverage::IndexCoverageDescriptor,
    plan: rtdb_index::coverage::IndexCoveragePlan,
    predicate_in_ranges: bool,
    window: Option<rtdb_typed::seek::OrderedWindow>,
    ordered_page: Option<rtdb_typed::seek::OrderedPage>,
    /// True when the query is a single-place primary-ordered Rows request served via a fully-pinned
    /// ordered index (so its `resume` cursor must use the physical primary storage-key format).
    use_primary_resume: bool,
    /// When `access` is `RowAccess::Labels` on a non-`_place` stored visibility column that is present
    /// in the index, holds that column name so index-only execution enforces row visibility per entry.
    indexed_visibility_column: Option<String>,
}

fn filter_all_referenced_columns(filter: &rtdb_typed::filter::Filter, out: &mut BTreeSet<String>) {
    use rtdb_index::coverage::{COL_EXPIRES, COL_ID, COL_UNITS, COL_VALID_FROM, COL_VALID_TO};
    use rtdb_typed::filter::{Column, Filter};
    let mut record = |column: &Column| match column {
        Column::Id => { out.insert(COL_ID.to_owned()); }
        Column::Units => { out.insert(COL_UNITS.to_owned()); }
        Column::ValidFrom => { out.insert(COL_VALID_FROM.to_owned()); }
        Column::ValidTo => { out.insert(COL_VALID_TO.to_owned()); }
        Column::Expires => { out.insert(COL_EXPIRES.to_owned()); }
        Column::Field(name) => { out.insert(name.clone()); }
    };
    match filter {
        Filter::Compare { column, .. }
        | Filter::In { column, .. }
        | Filter::Prefix { column, .. }
        | Filter::IsNull(column)
        | Filter::Contains { column, .. } => record(column),
        Filter::Keyset { order, .. } => {
            for key in order {
                record(&key.column);
            }
        }
        Filter::And(terms) | Filter::Or(terms) => {
            for term in terms {
                filter_all_referenced_columns(term, out);
            }
        }
        Filter::Not(inner) => filter_all_referenced_columns(inner, out),
        Filter::PlaceSet { residual, .. } | Filter::PlaceSetUnion { residual, .. } => {
            if let Some(residual) = residual {
                filter_all_referenced_columns(residual, out);
            }
        }
    }
}

fn table_has_any_units(head: &CapturedHead, table: &TableName) -> bool {
    let units_table = KeyIndex::Units.table(table);
    let snap = head.fold().snapshot();
    snap.iter_segments(&units_table).next().is_some()
        || snap
            .trie_entries(&units_table)
            .iter()
            .any(|trie| !trie.metadata.as_ref().is_some_and(|m| m.row_count == Some(0)))
}

fn ordered_field_to_typed_value(field: rtdb_value::index_key::OrderedField) -> rtdb_typed::model::Value {
    use rtdb_typed::model::{F64, Value as TV};
    use rtdb_value::index_key::OrderedField;
    match field {
        OrderedField::Null => TV::Null,
        OrderedField::Bool(v) => TV::Bool(v),
        OrderedField::Int64(v) => TV::Int64(v),
        OrderedField::Float64(v) => TV::Float64(F64(v)),
        OrderedField::Utf8(v) => TV::Utf8(v),
        OrderedField::Binary(v) => TV::Binary(v),
        OrderedField::Timestamp(v) => TV::Timestamp(v),
        OrderedField::Id(v) => TV::Id(v),
    }
}

/// Direct projected typed-row decoder for late materialization: decodes ONLY `needed_cols`
/// directly from an `EventRef` without Arrow 1-row slicing, `concat`, or intermediate `RecordBatch` roundtrips.
fn projected_typed_put<'a>(
    defined: &'a Defined,
    visibility: Option<&'a Visibility>,
    access: RowAccess<'a>,
    needed_cols: &'a [bool],
) -> impl Fn(&EventRef<'_>) -> Result<Option<TypedPut>> + Send + Sync + 'a {
    let needed_columns: Vec<(_, bool)> = defined
        .def
        .columns
        .iter()
        .enumerate()
        .filter(|(idx, _)| needed_cols[*idx])
        .map(|(_, col)| (col, defined.added.contains_key(&col.name)))
        .collect();
    move |event| {
        if !access.admits(visibility.and_then(|held| cells::event_visibility_label(event, &held.column))) {
            return Ok(None);
        }
        let key = cells::event_binary(event, ID).ok_or_else(|| not_typed(&defined.def.table))?;
        let (keyed_place, id) = split_key(key)
            .ok_or_else(|| Anomaly::from_code(rtdb_tx::errors::STORED_ROW, format!("A row of {} has no place in its key", defined.def.table)))?;
        if cells::event_binary(event, rtdb_typed::model::PLACE) != Some(keyed_place) {
            return Err(Anomaly::from_code(
                rtdb_tx::errors::STORED_ROW,
                format!("A row of {} has no place, or another than its key's", defined.def.table),
            ));
        }
        let units: BTreeSet<Vec<u8>> = extract_columnar_units(event, &defined.def.table)?.into_iter().collect();
        let expires = if defined.def.expires {
            match event.put_column(rtdb_typed::model::EXPIRES) {
                Some((field, array, row)) => {
                    let cell = rtdb_columnar::ArrowCell { field, array, row };
                    if cell.is_null()? {
                        None
                    } else {
                        Some(columnar_timestamp_micros(cell).ok_or_else(|| {
                            Anomaly::from_code(rtdb_tx::errors::STORED_ROW, "A stored expiry is not a timestamp")
                        })?)
                    }
                }
                None => None,
            }
        } else {
            None
        };
        let written = cells::event_written_basis(event);
        let written_pos = written.map(|b| b.position());
        let mut columns = BTreeMap::new();
        for &(column, has_backfill) in &needed_columns {
            let value = if has_backfill && defined.predates(&column.name, written_pos) {
                column.backfill.clone().unwrap_or(rtdb_typed::model::Value::Null)
            } else if let Some((field, array, row)) = event.put_column(&column.name) {
                cell_to_typed_value(&column.ty, rtdb_columnar::ArrowCell { field, array, row })?
            } else {
                rtdb_typed::model::Value::Null
            };
            if !value.is_null() {
                columns.insert(column.name.clone(), value);
            }
        }
        Ok(Some((
            Row {
                id: id.to_vec(),
                place: keyed_place.to_vec(),
                units,
                valid: ValidTime::ALWAYS,
                expires,
                columns,
            },
            written,
        )))
    }
}

fn decoded_entry_into_row(
    defined: &Defined,
    planned: &TypedCoveringPlan,
    decoded: rtdb_index::encoding::DecodedOrderedEntry,
) -> (VersionId, Row) {
    let valid = if defined.def.valid_time() {
        match decoded.valid {
            Some(slice) => ValidTime {
                from: slice.from,
                to: (slice.to < i64::MAX).then_some(slice.to),
            },
            None => ValidTime::ALWAYS,
        }
    } else {
        ValidTime::ALWAYS
    };
    let expires = if defined.def.expires { decoded.expires } else { None };
    let mut columns = BTreeMap::new();
    let measures = planned.descriptor.filter_columns.iter().map(|column| &column.name);
    for (name, field) in planned.index_columns.iter().zip(decoded.key_values)
        .chain(measures.zip(decoded.filter_values))
    {
        let val = ordered_field_to_typed_value(field);
        if !val.is_null() {
            columns.insert(name.clone(), val);
        }
    }
    (
        decoded.version,
        Row {
            id: decoded.id,
            place: decoded.place,
            units: BTreeSet::new(),
            valid,
            expires,
            columns,
        },
    )
}

fn decoded_entry_to_row(
    defined: &Defined,
    planned: &TypedCoveringPlan,
    decoded: &rtdb_index::encoding::DecodedOrderedEntry,
) -> Row {
    let valid = if defined.def.valid_time() {
        match decoded.valid {
            Some(slice) => ValidTime {
                from: slice.from,
                to: (slice.to < i64::MAX).then_some(slice.to),
            },
            None => ValidTime::ALWAYS,
        }
    } else {
        ValidTime::ALWAYS
    };
    let expires = if defined.def.expires { decoded.expires } else { None };
    let mut columns = BTreeMap::new();
    let measures = planned.descriptor.filter_columns.iter().map(|column| &column.name);
    for (name, field) in planned.index_columns.iter().zip(&decoded.key_values)
        .chain(measures.zip(&decoded.filter_values))
    {
        let val = ordered_field_to_typed_value(field.clone());
        if !val.is_null() {
            columns.insert(name.clone(), val);
        }
    }
    Row {
        id: decoded.id.clone(),
        place: decoded.place.clone(),
        units: BTreeSet::new(),
        valid,
        expires,
        columns,
    }
}

#[allow(clippy::too_many_arguments)]
fn plan_typed_covering_query(
    head: &CapturedHead,
    source: &DurableSections<'_>,
    defined: &Defined,
    query: &Query,
    cut: Cut,
    visibility: Option<&Visibility>,
    access: RowAccess<'_>,
    require_audit_proof: bool,
    record_answers: bool,
    existence_only: bool,
) -> Option<TypedCoveringPlan> {
    use rtdb_index::coverage::{
        COL_EXPIRES, COL_ID, COL_PLACE, COL_VALID_FROM, COL_VALID_TO, CoverageQueryShape,
        CoverageRequest, IndexCoverageDescriptor, plan_index_coverage,
    };
    use rtdb_index::encoding::ColumnFidelity;
    use rtdb_typed::{
        filter::ValidSelect,
        index_projection::{projection as typed_projection, section_key as typed_section_key},
        model::{ColumnType, IndexKind, PLACE, WRITTEN_COLUMN},
        query::{Projection, Shape},
        seek::{self, ReadSeek},
    };

    if query.predicate.places.is_empty()
        || !query.predicate.families.is_empty()
        || query.predicate.has_membership()
        || (query.section_after.is_some() && (existence_only || !matches!(query.shape, Shape::Rows { .. })))
        || !query.staged.is_empty()
        || read::query_unit(query).is_some()
        || access == RowAccess::Hidden
    {
        return None;
    }

    let table = defined.def.table.table_ref();
    let generation = source.generation(&table);
    let snap = head.fold().snapshot();
    // A base fetch can fill a missing column, but cannot discover a missing candidate.
    if snap.has_overlays() { return None; }
    let place_access = read::ordered_rows_admitted(&query.predicate, visibility.map(|v| v.column.as_str()), access);
    if !place_access && matches!(query.shape, Shape::Rows { .. }) {
        return None;
    }
    // Count and existence open one enclosing interval. Let TypedPages split scoped reads.
    if access != RowAccess::All && !matches!(query.shape, Shape::Rows { .. })
        && query.predicate.places.len() != 1
    {
        return None;
    }
    let has_fork_ancestry = !head.fold().meta.ancestors().is_empty() || !head.fold().meta.fork_caps().is_empty();
    let has_unresolved_bitemporal = defined.def.valid_time() && matches!(query.predicate.valid, ValidSelect::At(i64::MAX));

    // Resolve candidate ordered index, ranges/window, and shape.
    let (index_name, index_columns, window, predicate_in_ranges, ordered_page, use_primary_resume, shape) =
        match &query.shape {
            Shape::Count | Shape::CompleteCount => {
                let shape = if existence_only { CoverageQueryShape::Exists } else { CoverageQueryShape::Count };
                let labels = match access {
                    RowAccess::All => None,
                    RowAccess::Hidden => return None,
                    RowAccess::Labels(labels) => Some((visibility?.column.as_str(), labels)),
                };
                if let Some(agg) = seek::aggregate_index(&defined.def, query, labels) {
                    if !place_access && agg.window.ranges(query.predicate.places.first()?).nth(1).is_some() {
                        return None;
                    }
                    (
                        agg.name.to_owned(),
                        agg.columns.to_vec(),
                        Some(agg.window),
                        agg.predicate_in_ranges,
                        None,
                        false,
                        shape,
                    )
                } else if labels.is_some() {
                    // Only aggregate_index proves that the stored label is pinned.
                    return None;
                } else if let ReadSeek::Ordered { index, window, .. } =
                    seek::read_seek(&defined.def, query.predicate.row_filter())
                {
                    let Some(IndexKind::Ordered { columns }) =
                        defined.def.index(&index).map(|i| &i.kind)
                    else {
                        return None;
                    };
                    (index, columns.clone(), Some(window), false, None, false, shape)
                } else {
                    return None;
                }
            }
            Shape::Rows { project, order, limit, after } => {
                let is_primary_order = read::primary_order(&query.predicate, order);
                if is_primary_order && (record_answers || after.is_some()) {
                    // Primary-ordered pagination uses physical storage-key cursors; preserve exact primary path.
                    return None;
                }
                let page = seek::ordered_page(&defined.def, &query.predicate, order, after.as_ref())?;
                let Some(IndexKind::Ordered { columns }) =
                    defined.def.index(&page.index).map(|i| &i.kind)
                else {
                    return None;
                };
                if is_primary_order && !page.has_single_id_run() {
                    // An unordered or id-ordered query whose index columns are not pinned to a single
                    // equality value would emit rows in secondary-index order instead of `_id` order.
                    return None;
                }
                let mut requested = vec![COL_ID.to_owned(), COL_PLACE.to_owned()];
                if defined.def.valid_time() {
                    requested.push(COL_VALID_FROM.to_owned());
                    requested.push(COL_VALID_TO.to_owned());
                }
                if defined.def.expires {
                    requested.push(COL_EXPIRES.to_owned());
                }
                match project {
                    Projection::All => {
                        for col in &defined.def.columns {
                            requested.push(col.name.clone());
                        }
                        if defined.def.reads_written() {
                            requested.push(WRITTEN_COLUMN.to_owned());
                        }
                    }
                    Projection::Columns(cols) => {
                        for col in cols {
                            requested.push(col.clone());
                        }
                    }
                    Projection::Expiry => return None,
                }
                let eff_limit = rtdb_typed::query::effective_limit(*limit);
                let shape = if !has_fork_ancestry
                    && eff_limit == 1
                    && matches!(project, Projection::Columns(cols) if cols.is_empty())
                    && after.is_none()
                {
                    CoverageQueryShape::Exists
                } else {
                    CoverageQueryShape::Project { requested_columns: requested }
                };
                (
                    page.index.clone(),
                    columns.clone(),
                    None,
                    false,
                    Some(page),
                    is_primary_order,
                    shape,
                )
            }
            _ => return None,
        };

    let index_def = defined.def.index(&index_name)?;
    let projection = typed_projection(&defined.def, index_def, &[])?;
    let section_key = typed_section_key(&defined.def, &index_name, generation)?;

    // Check section completeness: if any live segment or persisted file lacks the section, we must not
    // claim zero-base-table index-only execution (repaired_sections_at would have to read base files).
    let coverage = section_coverage(snap, &section_key, cut.basis.position());
    if !coverage.complete() { return None; }

    // Classify every indexed column's encoding fidelity strictly.
    let descriptor = IndexCoverageDescriptor::from_projection(
        &projection,
        defined.def.valid_time(),
        defined.def.expires,
        |col_name| {
            if col_name == WRITTEN_COLUMN {
                return ColumnFidelity::Lossless;
            }
            match defined.def.column(col_name).map(|c| &c.ty) {
                Some(
                    ColumnType::Bool
                    | ColumnType::Int64
                    | ColumnType::Float64
                    | ColumnType::Utf8
                    | ColumnType::Binary
                    | ColumnType::Timestamp
                    | ColumnType::Id,
                ) => ColumnFidelity::Lossless,
                _ => ColumnFidelity::Lossy,
            }
        },
    );

    // Visibility soundness check.
    let (requires_unindexed_visibility, indexed_visibility_column) = match (visibility, access) {
        (_, RowAccess::All) => (false, None),
        (Some(vis), RowAccess::Labels(_)) if vis.column == PLACE => (!place_access, None),
        (Some(vis), RowAccess::Labels(_)) => {
            let stored_in_index = defined
                .def
                .column(&vis.column)
                .is_some_and(|col| col.has_stored_label_key())
                && index_columns.contains(&vis.column);
            if stored_in_index {
                (false, Some(vis.column.clone()))
            } else {
                (true, None)
            }
        }
        _ => (true, None),
    };

    let mut residual_predicate_columns = BTreeSet::new();
    if !predicate_in_ranges && let Some(filter) = query.predicate.row_filter() {
        filter_all_referenced_columns(filter, &mut residual_predicate_columns);
    }

    // For Rows answers returning `Row` (which includes `row.units` and `AdapterOrigin`), ensure
    // zero unit attachments and no cross-database fork ancestry before activating IndexOnly*.
    let returns_rows = matches!(query.shape, Shape::Rows { .. });
    let requires_unindexed_erasure_units = returns_rows && table_has_any_units(head, &defined.def.table);
    let requires_base_origin_metadata = returns_rows && has_fork_ancestry;

    // Sparse counts need the prefix work cap and continuation. Recorded residual
    // counts also need the typed evaluator's covered inputs.
    if !require_audit_proof && !existence_only && !predicate_in_ranges
        && (matches!(query.shape, Shape::Count) || record_answers && matches!(query.shape, Shape::CompleteCount))
    {
        return None;
    }

    let request = CoverageRequest {
        shape,
        predicate_in_ranges,
        residual_predicate_columns,
        require_audit_proof,
        has_unindexed_live_tail_or_overlay: false,
        has_unresolved_bitemporal_overlap: has_unresolved_bitemporal,
        requires_unindexed_visibility,
        requires_unindexed_erasure_units,
        requires_base_origin_metadata,
    };

    let plan = plan_index_coverage(&descriptor, &request);

    Some(TypedCoveringPlan {
        index_name,
        index_columns,
        section_key,
        descriptor,
        plan,
        predicate_in_ranges,
        window,
        ordered_page,
        use_primary_resume,
        indexed_visibility_column,
    })
}

fn build_wire_batch_from_rows(
    def: &rtdb_typed::model::TableDef,
    rows: &[AdapterRow],
    project: Option<&rtdb_typed::query::Projection>,
) -> Result<arrow_array::RecordBatch> {
    use arrow_array::{
        ArrayRef, BinaryArray, FixedSizeBinaryArray, RecordBatch, TimestampMicrosecondArray, UInt64Array,
        builder::{BinaryBuilder, ListBuilder},
        new_null_array,
    };
    use arrow_schema::{DataType, Field};
    use rtdb_typed::model::Value as TV;

    let schema = read::arrow_read_schema(def);
    if rows.is_empty() {
        return Ok(RecordBatch::new_empty(schema));
    }
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    columns.push(Arc::new(rows.iter().map(|(r, _)| Some(r.id.as_slice())).collect::<BinaryArray>()));
    columns.push(Arc::new(rows.iter().map(|(r, _)| Some(r.place.as_slice())).collect::<BinaryArray>()));
    let mut units = ListBuilder::new(BinaryBuilder::new()).with_field(Arc::new(Field::new("item", DataType::Binary, false)));
    for (r, _) in rows {
        for unit in &r.units {
            units.values().append_value(unit);
        }
        units.append(true);
    }
    columns.push(Arc::new(units.finish()));
    columns.push(Arc::new(
        TimestampMicrosecondArray::from_iter(
            rows.iter().map(|(r, _)| (r.valid != ValidTime::ALWAYS).then_some(r.valid.from)),
        )
        .with_timezone("UTC"),
    ));
    columns.push(Arc::new(
        TimestampMicrosecondArray::from_iter(rows.iter().map(|(r, _)| r.valid.to)).with_timezone("UTC"),
    ));
    columns.push(Arc::new(
        TimestampMicrosecondArray::from_iter(rows.iter().map(|(r, _)| r.expires)).with_timezone("UTC"),
    ));
    let null = TV::Null;
    for col in &def.columns {
        if project.is_some_and(|p| !p.keeps(&col.name)) {
            columns.push(new_null_array(&read::arrow_data_type(&col.ty), rows.len()));
            continue;
        }
        let vals: Vec<&TV> = rows
            .iter()
            .map(|(r, _)| r.columns.get(&col.name).unwrap_or(&null))
            .collect();
        columns.push(append_typed_value_to_array(&col.ty, &vals)?);
    }
    let origins: UInt64Array = rows
        .iter()
        .map(|(_, o)| match o {
            AdapterOrigin::Committed { position, .. } => *position,
            AdapterOrigin::Staged => 0,
        })
        .collect();
    columns.push(Arc::new(origins));
    let origin_dbs = FixedSizeBinaryArray::try_from_sparse_iter_with_size(
        rows.iter().map(|(_, o)| match o {
            AdapterOrigin::Committed { database, .. } => *database,
            AdapterOrigin::Staged => None,
        }),
        16,
    )
    .map_err(|e| Anomaly::from_code(rtdb_tx::errors::STORED_ROW, e.to_string()))?;
    columns.push(Arc::new(origin_dbs));
    RecordBatch::try_new(schema, columns)
        .map_err(|e| Anomaly::from_code(rtdb_tx::errors::STORED_ROW, format!("Index-only batch mismatch: {e}")))
}

fn entry_visibility_admitted(
    row: &Row,
    indexed_vis_col: Option<&str>,
    access: RowAccess<'_>,
) -> bool {
    let Some(col) = indexed_vis_col else { return true; };
    access.admits(row.visibility_label(col))
}

fn record_partial_adapter_work(
    work: &read::ReadReport,
    query_count: usize,
    fast_results: &BTreeMap<usize, (TypedAnswer, Option<QueryWork>)>,
    fallback_indices: &[usize],
    fallback_work: &[QueryWork],
) {
    if !work.enabled() {
        return;
    }
    let mut partial = vec![QueryWork::empty(); query_count];
    for (&index, (_, qwork)) in fast_results {
        if let Some(qwork) = qwork
            && let Some(slot) = partial.get_mut(index)
        {
            *slot = qwork.clone();
        }
    }
    for (fb_pos, &orig_idx) in fallback_indices.iter().enumerate() {
        if let Some(qwork) = fallback_work.get(fb_pos)
            && let Some(slot) = partial.get_mut(orig_idx)
        {
            *slot = qwork.clone();
        }
    }
    read::record_work(work, &partial);
}

fn fast_path_plan_receipt(
    def: &rtdb_typed::model::TableDef,
    has_visibility: bool,
    access: RowAccess<'_>,
    unrestricted_scope: bool,
    domain: rtdb_typed::planning::PlanDomain,
    chosen: rtdb_typed::planning::PhysicalStrategy,
    basis: rtdb_typed::planning::SelectionBasis,
) -> rtdb_typed::planning::PlanReceipt {
    let disclosure = rtdb_typed::algebra::Disclosure {
        per_row_admitted: access != RowAccess::All,
        clear_fields_only: access != RowAccess::Hidden,
        erasure_unit_sensitive: false,
        expiry_enforced: def.expires,
    };
    let allow_cost = unrestricted_scope
        && access == RowAccess::All
        && !has_visibility
        && def.place_by.is_none()
        && !def.expires;
    rtdb_typed::planning::PlanReceipt::new(domain, chosen, basis)
        .sanitize_for_disclosure(&disclosure, allow_cost)
}

/// Executes [`rtdb_index::coverage::IndexCoveragePlan::IndexOnlyCount`] with zero base-table page reads.
#[allow(clippy::too_many_arguments)]
async fn eval_index_only_count(
    source: &DurableSections<'_>,
    defined: &Defined,
    query: &Query,
    planned: &TypedCoveringPlan,
    visibility: Option<&Visibility>,
    access: RowAccess<'_>,
    can_record: bool,
    started: Option<std::time::Instant>,
    now_clock: &(dyn Fn() -> std::time::Instant + Sync),
    budget: &mut ReadBudget,
) -> Result<(TypedAnswer, Option<QueryWork>)> {
    use rtdb_index::{
        coverage::IndexCoverageExecutor,
        zone_map::section_label_mask,
    };
    use rtdb_index_witness::witness::DerivedFootprint;
    use rtdb_typed::{
        index_projection::ordered_slices,
        query::{Answer, ReadFootprint},
        summary_witness::SummaryWitness,
    };

    let window = planned.window.as_ref().expect("IndexOnlyCount requires OrderedWindow");
    let mut ranges = Vec::new();
    for range in query.predicate.places.iter().flat_map(|place| window.ranges(place)) {
        budget.charge((range.0.capacity() + range.1.capacity() + std::mem::size_of::<KeyRange>()) as u64)?;
        ranges.push(range);
    }
    // Fetch order only: a count or a presence has no row order.
    ranges.sort_unstable();

    let enclosing = ranges
        .first()
        .zip(ranges.last())
        .map(|(first, last)| (first.0.clone(), last.1.clone()));
    let temporal = ordered_slices(&defined.def).then(|| (query.predicate.valid.section_window(), source.cut.system_time.0));

    let (count, contributors) = if let Some(enclosing_range) = enclosing {
        let held = source.sections(&planned.section_key, &enclosing_range, &[], budget).await?;
        let base_read = held.read();
        let zone_maps: Vec<_> = base_read
            .sections()
            .iter()
            .map(|s| s.zone_map(&INDEX_ZONE_MAP_SALT))
            .collect();
        let clearance = Some(section_label_mask(&INDEX_ZONE_MAP_SALT, &query.predicate.places));
        let valid_win = temporal.map(|(w, _)| w);
        let read = base_read.with_zone_maps(&zone_maps, clearance, valid_win);
        let executor = IndexCoverageExecutor::new(&planned.descriptor);
        let use_fast_summary = planned.predicate_in_ranges && planned.indexed_visibility_column.is_none();
        let (count, contributors, stats) = executor.execute_count(
            &read,
            &ranges,
            temporal,
            use_fast_summary,
            |decoded| {
                let row = decoded_entry_to_row(defined, planned, decoded);
                entry_visibility_admitted(&row, planned.indexed_visibility_column.as_deref(), access)
                    && query.predicate.valid.admits(&row.valid)
                    && query.predicate.matches(&row)
            },
        )?;
        source.record_index_scan(
            stats.sections_considered,
            stats.sections_pruned_zone_map,
            stats.entries_examined,
        );
        (count, contributors)
    } else {
        (0, rtdb_index::section::ContributorDigest::default())
    };

    // The erasure obligation covers every admitted valid version in each
    // selected place, including versions outside the predicate ranges.
    let row_erasure = if can_record && planned.indexed_visibility_column.is_none()
        && !defined.def.table.is_legal_hold()
        && source.head.fold().meta.ancestors().is_empty() && source.head.fold().meta.fork_caps().is_empty()
        && !table_has_any_units(source.head, &defined.def.table)
    {
        let mut erasure = rtdb_typed::recorded_answer::AnswerErasure::default();
        for place in &query.predicate.places {
            let range = prefix_range(ordered_place(place));
            let held = source.sections(&planned.section_key, &range, &[], budget).await?;
            let read = held.read();
            let mut scanned = 0;
            let record = |entry: &rtdb_index::section::SignedEntry| {
                scanned += 1;
                erasure.add_version_id(&planned.section_key.table, entry.version, budget)
            };
            if let Some((window, now)) = temporal {
                read.scan_valid_slices(&range, window, now).try_for_each(record)?;
            } else {
                read.entries(&range, ScanDirection::Forward).try_for_each(record)?;
            }
            source.record_index_scan(read.sections().len(), 0, scanned);
            if let Some(stats) = &source.index_stats && let Ok(mut stats) = stats.lock() {
                stats.custody_entries = stats.custody_entries.saturating_add(scanned as u64);
            }
        }
        Some(erasure)
    } else {
        None
    };

    let derived = if planned.predicate_in_ranges {
        DerivedFootprint::summary(
            planned.section_key.clone(),
            ranges,
            SummaryWitness::Count { covered: None, count, contributors },
        )
    } else {
        DerivedFootprint::ranges(planned.section_key.clone(), ranges)
    };
    let footprint = ReadFootprint {
        derived: Some(derived),
        count_contributor_digest: Some(contributors.bytes()),
        aggregate_contributor_digest: None,
        ..(&query.predicate).into()
    };

    let query_work = started.map(|started| QueryWork {
        choice: None,
        plan: Some(fast_path_plan_receipt(
            &defined.def,
            visibility.is_some(),
            access,
            access == RowAccess::All,
            rtdb_typed::planning::PlanDomain::Group,
            rtdb_typed::planning::PhysicalStrategy::GroupIndexOnly,
            rtdb_typed::planning::SelectionBasis::DeclarativePreference,
        )),
        join: None,
        executor: read::Executor::IndexOnlyCount,
        access: read::AccessPath::OrderedIndexSeek,
        index: Some(planned.index_name.clone()),
        secondary_index: None,
        index_entries: count,
        rows_examined: count,
        rows_returned: 0,
        ranked_candidates: 0,
        sections_read: u64::from(count > 0),
        serve_ns: now_clock().saturating_duration_since(started).as_nanos().min(u128::from(u64::MAX)) as u64,
        exact: true,
        exact_fallback: None,
        member_roots: 0,
    });
    let answer = TypedAnswer {
        def: Arc::new(defined.def.clone()),
        visibility_column: visibility.map(|v| v.column.clone()),
        uncovered_fields: defined.uncovered_fields.clone(),
        answer: Answer::Count(count),
        section_footprint: Some(footprint),
        series_digest: None, row_erasure,
        count_contributors: None,
    };
    Ok((answer, query_work))
}

/// Executes [`rtdb_index::coverage::IndexCoveragePlan::IndexOnlyExists`] with zero base-table page reads,
/// short-circuiting at the very first live, non-erased, non-expired matching index entry.
async fn eval_index_only_exists(
    source: &DurableSections<'_>,
    defined: &Defined,
    query: &Query,
    planned: &TypedCoveringPlan,
    _visibility: Option<&Visibility>,
    access: RowAccess<'_>,
    budget: &mut ReadBudget,
) -> Result<bool> {
    use rtdb_index::{coverage::IndexCoverageExecutor, zone_map::section_label_mask};
    use rtdb_typed::index_projection::ordered_slices;

    let window = planned.window.as_ref().expect("IndexOnlyExists requires OrderedWindow");
    let mut ranges = Vec::new();
    for range in query.predicate.places.iter().flat_map(|place| window.ranges(place)) {
        budget.charge((range.0.capacity() + range.1.capacity() + std::mem::size_of::<KeyRange>()) as u64)?;
        ranges.push(range);
    }
    // Fetch order only: a count or a presence has no row order.
    ranges.sort_unstable();
    let Some((first, last)) = ranges.first().zip(ranges.last()) else {
        return Ok(false);
    };
    let enclosing = (first.0.clone(), last.1.clone());
    let held = source.sections(&planned.section_key, &enclosing, &[], budget).await?;
    let base_read = held.read();
    let temporal = ordered_slices(&defined.def).then(|| (query.predicate.valid.section_window(), source.cut.system_time.0));
    let zone_maps: Vec<_> = base_read
        .sections()
        .iter()
        .map(|s| s.zone_map(&INDEX_ZONE_MAP_SALT))
        .collect();
    let clearance = Some(section_label_mask(&INDEX_ZONE_MAP_SALT, &query.predicate.places));
    let read = base_read.with_zone_maps(&zone_maps, clearance, temporal.map(|(w, _)| w));
    let executor = IndexCoverageExecutor::new(&planned.descriptor);
    let (exists, stats) = executor.execute_exists(
        &read,
        &ranges,
        ScanDirection::Forward,
        temporal,
        |decoded| {
            let row = decoded_entry_to_row(defined, planned, decoded);
            entry_visibility_admitted(&row, planned.indexed_visibility_column.as_deref(), access)
                && query.predicate.valid.admits(&row.valid)
                && query.predicate.matches(&row)
        },
    )?;
    source.record_index_scan(
        stats.sections_considered,
        stats.sections_pruned_zone_map,
        stats.entries_examined,
    );
    Ok(exists)
}

const MAX_LATE_MATERIALIZE_BATCH: usize = 1024;

fn late_materialize_put_columns(
    defined: &Defined,
    visibility: Option<&Visibility>,
    needed_cols: &[bool],
    require_audit_proof: bool,
) -> Option<Vec<String>> {
    if require_audit_proof {
        return None;
    }
    let mut cols = BTreeSet::new();
    cols.insert(ID.to_owned());
    cols.insert(rtdb_typed::model::PLACE.to_owned());
    cols.insert(rtdb_typed::model::UNITS.to_owned());
    cols.insert(rtdb_format::SystemColumn::WrittenBasis.name().to_owned());
    if defined.def.expires {
        cols.insert(rtdb_typed::model::EXPIRES.to_owned());
    }
    if let Some(vis) = visibility {
        cols.insert(vis.column.clone());
    }
    for (col_idx, col) in defined.def.columns.iter().enumerate() {
        if needed_cols[col_idx] {
            cols.insert(col.name.clone());
        }
    }
    Some(cols.into_iter().collect())
}

/// Executes [`rtdb_index::coverage::IndexCoveragePlan::LateMaterialize`] for existence checks
/// (e.g. `require_audit_proof: true` or unindexed residual filters), verifying surviving candidates
/// directly via batched IID base-table lookups and short-circuiting on the first verified match.
#[allow(clippy::too_many_arguments)]
async fn eval_late_materialize_exists(
    source: &DurableSections<'_>,
    defined: &Defined,
    query: &Query,
    planned: &TypedCoveringPlan,
    visibility: Option<&Visibility>,
    access: RowAccess<'_>,
    require_audit_proof: bool,
    budget: &mut ReadBudget,
) -> Result<bool> {
    use rtdb_index::{encoding::decode_ordered_entry, zone_map::section_label_mask};
    use rtdb_typed::{index_projection::ordered_slices, seek};

    let window = planned.window.as_ref().expect("LateMaterialize exists requires OrderedWindow");
    let table = defined.def.table.table_ref();
    let mut ranges = Vec::new();
    for range in query.predicate.places.iter().flat_map(|place| window.ranges(place)) {
        budget.charge((range.0.capacity() + range.1.capacity() + std::mem::size_of::<KeyRange>()) as u64)?;
        ranges.push(range);
    }
    // Fetch order only: a count or a presence has no row order.
    ranges.sort_unstable();
    let Some((first, last)) = ranges.first().zip(ranges.last()) else {
        return Ok(false);
    };
    let enclosing = (first.0.clone(), last.1.clone());
    let held = source.sections(&planned.section_key, &enclosing, &[], budget).await?;
    let base_read = held.read();
    let temporal = ordered_slices(&defined.def).then(|| (query.predicate.valid.section_window(), source.cut.system_time.0));
    let zone_maps: Vec<_> = base_read
        .sections()
        .iter()
        .map(|s| s.zone_map(&INDEX_ZONE_MAP_SALT))
        .collect();
    let clearance = Some(section_label_mask(&INDEX_ZONE_MAP_SALT, &query.predicate.places));
    let read = base_read.with_zone_maps(&zone_maps, clearance, temporal.map(|(w, _)| w));
    let (sections_considered, sections_pruned) = read.zone_map_counts();

    let covered_cols = planned.descriptor.lossless_column_names();
    let index_terms: Vec<_> = query.predicate.row_filter().into_iter()
        .flat_map(seek::conjuncts)
        .filter(|term| {
            let mut refs = BTreeSet::new();
            filter_all_referenced_columns(term, &mut refs);
            refs.is_subset(&covered_cols)
        })
        .collect();

    let mut filter_cols = BTreeSet::new();
    if let Some(filter) = query.predicate.row_filter() {
        rtdb_typed::filter::collect_filter_fields(filter, &mut filter_cols);
    }
    let needed_cols: Vec<bool> = defined
        .def
        .columns
        .iter()
        .map(|col| require_audit_proof || filter_cols.contains(&col.name))
        .collect();
    let put_columns = late_materialize_put_columns(defined, visibility, &needed_cols, require_audit_proof);
    let zm_query = build_zone_map_query(source.head, &table, defined, &query.predicate, visibility, access, source.cut);
    let zm_ref = (!zm_query.is_unrestricted()).then_some(&zm_query);

    let mut entries_scanned = 0usize;
    let mut seen_iids = BTreeSet::<Iid>::new();
    let mut batch_iids = Vec::<Iid>::new();
    let mut batch_cap = 1usize;

    let mut entry_iters: Vec<Box<dyn Iterator<Item = &rtdb_index::section::SignedEntry> + Send + '_>> = ranges
        .iter()
        .map(|range| -> Box<dyn Iterator<Item = &rtdb_index::section::SignedEntry> + Send + '_> {
            match temporal {
                Some((win, now)) => Box::new(read.entries_valid_slices(range, ScanDirection::Forward, win, now)),
                None => Box::new(read.entries(range, ScanDirection::Forward)),
            }
        })
        .collect();
    let mut iter_idx = 0usize;

    loop {
        batch_iids.clear();
        while batch_iids.len() < batch_cap && iter_idx < entry_iters.len() {
            let Some(entry) = entry_iters[iter_idx].next() else {
                iter_idx += 1;
                continue;
            };
            entries_scanned += 1;
            let passes_index = if index_terms.is_empty() && planned.indexed_visibility_column.is_none() {
                true
            } else if let Some(decoded) = decode_ordered_entry(
                entry,
                planned.descriptor.partitions.len(),
                planned.descriptor.key_columns.len(),
                planned.descriptor.filter_columns.len(),
                planned.descriptor.carries_valid_slices,
            ) {
                let probe_row = decoded_entry_to_row(defined, planned, &decoded);
                entry_visibility_admitted(&probe_row, planned.indexed_visibility_column.as_deref(), access)
                    && query.predicate.valid.admits(&probe_row.valid)
                    && index_terms.iter().all(|term| term.matches(&probe_row))
            } else {
                true
            };
            if !passes_index {
                continue;
            }
            let iid = Iid(entry.version.iid);
            if seen_iids.insert(iid) {
                batch_iids.push(iid);
            }
        }

        if batch_iids.is_empty() {
            break;
        }
        // Fetch order only: a count or a presence has no row order.
        batch_iids.sort_unstable();

        let mut local_stats = rtdb_fold_persisted::persisted::ZoneMapPruningStats::default();
        let (histories, _) = rtdb_fold_persisted::persisted::seek_iids_projected_with_zone_map(
            source.range.head(),
            source.storage.engine_files(),
            &table,
            source.cut,
            shown_from(defined, query.predicate.valid, source.cut),
            &batch_iids,
            put_columns.as_deref(),
            &mut budget.0,
            zm_ref,
            Some(&mut local_stats),
            projected_typed_put(defined, visibility, access, &needed_cols),
            put_bytes,
        )
        .await?;
        source.record_zone_map_stats(local_stats);

        let mut fetched = 0u64;
        let mut found = false;
        for events in histories {
            visit_row_versions(
                &source.range,
                source.cut,
                Some(source.cut.system_time),
                defined.def.valid_time(),
                events,
                budget,
                |_version, (row, _origin)| {
                    fetched += 1;
                    if !found && query.predicate.valid.admits(&row.valid) && query.predicate.matches(&row) {
                        found = true;
                    }
                    Ok(())
                },
            )
            .await?;
            if found {
                break;
            }
        }
        source.record_base_table_access(local_stats.pages_decoded, fetched, fetched > 0);
        if found {
            source.record_index_scan(sections_considered, sections_pruned, entries_scanned);
            return Ok(true);
        }
        batch_cap = (batch_cap.saturating_mul(16)).min(MAX_LATE_MATERIALIZE_BATCH);
    }

    source.record_index_scan(sections_considered, sections_pruned, entries_scanned);
    Ok(false)
}

/// Executes [`rtdb_index::coverage::IndexCoveragePlan::LateMaterialize`] for `Shape::Count` and
/// `Shape::CompleteCount` when `require_audit_proof` is active, verifying every surviving candidate
/// row against the base table via batched IID lookups (never silently falling back to index-only count).
#[allow(clippy::too_many_arguments)]
async fn eval_late_materialize_count(
    source: &DurableSections<'_>,
    defined: &Defined,
    query: &Query,
    planned: &TypedCoveringPlan,
    visibility: Option<&Visibility>,
    access: RowAccess<'_>,
    require_audit_proof: bool,
    started: Option<std::time::Instant>,
    now_clock: &(dyn Fn() -> std::time::Instant + Sync),
    budget: &mut ReadBudget,
) -> Result<(TypedAnswer, Option<QueryWork>)> {
    use rtdb_index::{
        encoding::decode_ordered_entry,
        section::ContributorDigest,
        zone_map::section_label_mask,
    };
    use rtdb_index_witness::witness::DerivedFootprint;
    use rtdb_typed::{
        index_projection::ordered_slices,
        query::{Answer, ReadFootprint},
        seek,
        summary_witness::SummaryWitness,
    };

    let window = planned.window.as_ref().expect("LateMaterialize count requires OrderedWindow");
    let table = defined.def.table.table_ref();
    let mut ranges = Vec::new();
    for range in query.predicate.places.iter().flat_map(|place| window.ranges(place)) {
        budget.charge((range.0.capacity() + range.1.capacity() + std::mem::size_of::<KeyRange>()) as u64)?;
        ranges.push(range);
    }
    // Fetch order only: a count or a presence has no row order.
    ranges.sort_unstable();

    let enclosing = ranges
        .first()
        .zip(ranges.last())
        .map(|(first, last)| (first.0.clone(), last.1.clone()));
    let temporal = ordered_slices(&defined.def).then(|| (query.predicate.valid.section_window(), source.cut.system_time.0));

    let covered_cols = planned.descriptor.lossless_column_names();
    let index_terms: Vec<_> = query.predicate.row_filter().into_iter()
        .flat_map(seek::conjuncts)
        .filter(|term| {
            let mut refs = BTreeSet::new();
            filter_all_referenced_columns(term, &mut refs);
            refs.is_subset(&covered_cols)
        })
        .collect();

    let mut filter_cols = BTreeSet::new();
    if let Some(filter) = query.predicate.row_filter() {
        rtdb_typed::filter::collect_filter_fields(filter, &mut filter_cols);
    }
    let needed_cols: Vec<bool> = defined
        .def
        .columns
        .iter()
        .map(|col| require_audit_proof || filter_cols.contains(&col.name))
        .collect();
    let put_columns = late_materialize_put_columns(defined, visibility, &needed_cols, require_audit_proof);
    let zm_query = build_zone_map_query(source.head, &table, defined, &query.predicate, visibility, access, source.cut);
    let zm_ref = (!zm_query.is_unrestricted()).then_some(&zm_query);

    let mut count = 0u64;
    let mut rows_examined = 0u64;
    let mut contributors = ContributorDigest::default();
    let mut entries_scanned = 0usize;

    if let Some(enclosing_range) = enclosing {
        let held = source.sections(&planned.section_key, &enclosing_range, &[], budget).await?;
        let base_read = held.read();
        let zone_maps: Vec<_> = base_read
            .sections()
            .iter()
            .map(|s| s.zone_map(&INDEX_ZONE_MAP_SALT))
            .collect();
        let clearance = Some(section_label_mask(&INDEX_ZONE_MAP_SALT, &query.predicate.places));
        let read = base_read.with_zone_maps(&zone_maps, clearance, temporal.map(|(w, _)| w));
        let (sections_considered, sections_pruned) = read.zone_map_counts();

        let mut by_iid: BTreeMap<Iid, Vec<&rtdb_index::section::SignedEntry>> = BTreeMap::new();
        for range in &ranges {
            let iter: Box<dyn Iterator<Item = &rtdb_index::section::SignedEntry> + Send + '_> = match temporal {
                Some((win, now)) => Box::new(read.entries_valid_slices(range, ScanDirection::Forward, win, now)),
                None => Box::new(read.entries(range, ScanDirection::Forward)),
            };
            for entry in iter {
                entries_scanned += 1;
                let passes_index = if index_terms.is_empty() && planned.indexed_visibility_column.is_none() {
                    true
                } else if let Some(decoded) = decode_ordered_entry(
                    entry,
                    planned.descriptor.partitions.len(),
                    planned.descriptor.key_columns.len(),
                    planned.descriptor.filter_columns.len(),
                    planned.descriptor.carries_valid_slices,
                ) {
                    let probe_row = decoded_entry_to_row(defined, planned, &decoded);
                    entry_visibility_admitted(&probe_row, planned.indexed_visibility_column.as_deref(), access)
                        && query.predicate.valid.admits(&probe_row.valid)
                        && index_terms.iter().all(|term| term.matches(&probe_row))
                } else {
                    true
                };
                if passes_index {
                    by_iid.entry(Iid(entry.version.iid)).or_default().push(entry);
                }
            }
        }
        source.record_index_scan(sections_considered, sections_pruned, entries_scanned);

        let all_iids: Vec<Iid> = by_iid.keys().copied().collect();
        for chunk in all_iids.chunks(MAX_LATE_MATERIALIZE_BATCH) {
            let mut local_stats = rtdb_fold_persisted::persisted::ZoneMapPruningStats::default();
            let (histories, _) = rtdb_fold_persisted::persisted::seek_iids_projected_with_zone_map(
                source.range.head(),
                source.storage.engine_files(),
                &table,
                source.cut,
                shown_from(defined, query.predicate.valid, source.cut),
                chunk,
                put_columns.as_deref(),
                &mut budget.0,
                zm_ref,
                Some(&mut local_stats),
                projected_typed_put(defined, visibility, access, &needed_cols),
                put_bytes,
            )
            .await?;
            source.record_zone_map_stats(local_stats);

            let mut decoded_rows: Vec<AdapterRow> = Vec::with_capacity(chunk.len());
            let mut iid_ranges = Vec::with_capacity(chunk.len());
            for events in histories {
                let start = decoded_rows.len();
                visit_row_versions(
                    &source.range,
                    source.cut,
                    Some(source.cut.system_time),
                    defined.def.valid_time(),
                    events,
                    budget,
                    |_version, (row, origin)| {
                        decoded_rows.push((row, origin));
                        Ok(())
                    },
                )
                .await?;
                iid_ranges.push(start..decoded_rows.len());
            }
            let fetched = decoded_rows.len() as u64;
            source.record_base_table_access(local_stats.pages_decoded, fetched, fetched > 0);
            if decoded_rows.is_empty() {
                continue;
            }

            for (&iid, range) in chunk.iter().zip(iid_ranges) {
                let mut matched_valid = Vec::new();
                for (row, _) in &decoded_rows[range] {
                    if !query.predicate.valid.admits(&row.valid) {
                        continue;
                    }
                    rows_examined += 1;
                    if query.predicate.matches(row) {
                        count = count.checked_add(1).ok_or_else(|| {
                            Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "Audit count overflows u64")
                        })?;
                        matched_valid.push(row.valid);
                    }
                }
                if !matched_valid.is_empty()
                    && let Some(entries) = by_iid.get(&iid)
                {
                    for entry in entries {
                        let contributes = if defined.def.valid_time() {
                            match entry.temporal_bounds() {
                                Some((slice, _)) => matched_valid.iter().any(|v| {
                                    let v_to = v.to.unwrap_or(i64::MAX);
                                    v.from < slice.to && slice.from < v_to
                                }),
                                None => true,
                            }
                        } else {
                            true
                        };
                        if contributes {
                            contributors = contributors.combine(ContributorDigest::signed(entry));
                        }
                    }
                }
            }
        }
    }

    let derived = if planned.predicate_in_ranges {
        DerivedFootprint::summary(
            planned.section_key.clone(),
            ranges,
            SummaryWitness::Count { covered: None, count, contributors },
        )
    } else {
        DerivedFootprint::ranges(planned.section_key.clone(), ranges)
    };
    let footprint = ReadFootprint {
        derived: Some(derived),
        count_contributor_digest: Some(contributors.bytes()),
        aggregate_contributor_digest: None,
        ..(&query.predicate).into()
    };

    let query_work = started.map(|started| QueryWork {
        choice: None,
        plan: Some(fast_path_plan_receipt(
            &defined.def,
            visibility.is_some(),
            access,
            access == RowAccess::All,
            rtdb_typed::planning::PlanDomain::Scan,
            rtdb_typed::planning::PhysicalStrategy::OrderedIndexSeek,
            rtdb_typed::planning::SelectionBasis::DeclarativePreference,
        )),
        join: None,
        executor: read::Executor::LateMaterialize,
        access: read::AccessPath::OrderedIndexSeek,
        index: Some(planned.index_name.clone()),
        secondary_index: None,
        index_entries: entries_scanned as u64,
        rows_examined,
        rows_returned: 0,
        ranked_candidates: 0,
        sections_read: u64::from(entries_scanned > 0),
        serve_ns: now_clock().saturating_duration_since(started).as_nanos().min(u128::from(u64::MAX)) as u64,
        exact: true,
        exact_fallback: None,
        member_roots: 0,
    });
    let answer = TypedAnswer {
        def: Arc::new(defined.def.clone()),
        visibility_column: visibility.map(|v| v.column.clone()),
        uncovered_fields: defined.uncovered_fields.clone(),
        answer: Answer::Count(count),
        section_footprint: Some(footprint),
        series_digest: None, row_erasure: None,
        count_contributors: None,
    };
    Ok((answer, query_work))
}

type CoveringEntries<'read> = Box<dyn Iterator<Item = (&'read [u8], &'read rtdb_index::section::SignedEntry)> + Send + 'read>;

/// One range's live entries in the page's direction, each beside its logical key.
/// The shared ordered merge takes the row order from the keys and carries the entries along.
fn covering_entries<'read>(
    view: &'read rtdb_index::section::IndexRead<'read>,
    range: &KeyRange,
    direction: ScanDirection,
    temporal: Option<(rtdb_index::section::ValidSlice, i64)>,
    carries_valid_slices: bool,
) -> CoveringEntries<'read> {
    let logical_key = move |entry: &'read rtdb_index::section::SignedEntry| {
        let key = if carries_valid_slices {
            rtdb_index::derive::sliced_entry_key(&entry.key).unwrap_or(&entry.key)
        } else {
            &entry.key
        };
        (key, entry)
    };
    match temporal {
        Some((window, now)) => Box::new(view.entries_valid_slices(range, direction, window, now).map(logical_key)),
        None => Box::new(view.entries(range, direction).map(logical_key)),
    }
}

/// Executes [`rtdb_index::coverage::IndexCoveragePlan::IndexOnlyProject`] and
/// [`rtdb_index::coverage::IndexCoveragePlan::IndexOnlyExists`] (for `Shape::Rows { limit: 1 }`)
/// directly from decoded index entries with zero base-table page reads.
#[allow(clippy::too_many_arguments)]
async fn eval_index_only_rows(
    source: &DurableSections<'_>,
    defined: &Defined,
    query: &Query,
    planned: &TypedCoveringPlan,
    visibility: Option<&Visibility>,
    access: RowAccess<'_>,
    scope: &ReaderScope,
    erasures: [u8; 32],
    incarnation: u64,
    can_record: bool,
    prefer_columnar: bool,
    started: Option<std::time::Instant>,
    now_clock: &(dyn Fn() -> std::time::Instant + Sync),
    budget: &mut ReadBudget,
) -> Result<(TypedAnswer, Option<read::ColumnarRows>, Option<QueryWork>)> {
    use rtdb_index::{
        encoding::decode_ordered_entry,
        zone_map::section_label_mask,
    };
    use rtdb_index_witness::witness::DerivedFootprint;
    use rtdb_typed::{
        filter::Keyset,
        index_projection::ordered_slices,
        query::{Answer, ReadFootprint, SectionCursor, SectionPosition, Shape, effective_limit},
    };

    let Shape::Rows { project, order, limit, after } = &query.shape else {
        unreachable!("eval_index_only_rows requires Shape::Rows");
    };
    let page_plan = planned.ordered_page.as_ref().expect("IndexOnly rows require ordered_page");
    let table = defined.def.table.table_ref();
    let limit = effective_limit(*limit);

    let mut bounds = Vec::new();
    for bound in query.predicate.places.iter().flat_map(|place| page_plan.ranges(place)) {
        budget.charge((bound.range.0.capacity() + bound.range.1.capacity() + std::mem::size_of::<rtdb_typed::seek::OrderedRun<'_>>()) as u64)?;
        bounds.push(bound);
    }

    if bounds.is_empty() {
        let footprint = ReadFootprint {
            derived: Some(DerivedFootprint::ranges(planned.section_key.clone(), Vec::new())),
            ..(&query.predicate).into()
        };
        let col = prefer_columnar.then(|| read::ColumnarRows {
            batch: read::empty_columnar_batch(&defined.def),
            resume: None,
        });
        let qwork = started.map(|started| QueryWork {
            choice: None,
            plan: Some(fast_path_plan_receipt(
                &defined.def,
                visibility.is_some(),
                access,
                scope == &ReaderScope::Unrestricted,
                rtdb_typed::planning::PlanDomain::Scan,
                rtdb_typed::planning::PhysicalStrategy::OrderedIndexSeek,
                rtdb_typed::planning::SelectionBasis::CompleteZero,
            )),
            join: None,
            executor: read::Executor::IndexOnlyRows,
            access: read::AccessPath::OrderedIndexSeek,
            index: Some(planned.index_name.clone()),
            secondary_index: None,
            index_entries: 0,
            rows_examined: 0,
            rows_returned: 0,
            ranked_candidates: 0,
            sections_read: 0,
            serve_ns: now_clock().saturating_duration_since(started).as_nanos().min(u128::from(u64::MAX)) as u64,
            exact: true,
            exact_fallback: None,
            member_roots: 0,
        });
        return Ok((
            TypedAnswer {
                def: Arc::new(defined.def.clone()),
                visibility_column: visibility.map(|v| v.column.clone()),
                uncovered_fields: defined.uncovered_fields.clone(),
                answer: Answer::Rows { rows: Vec::new(), resume: None },
                section_footprint: Some(footprint),
                series_digest: None, row_erasure: Some(rtdb_typed::recorded_answer::AnswerErasure::default()),
                count_contributors: None,
            },
            col,
            qwork,
        ));
    }

    let windows: Vec<_> = if matches!(access, RowAccess::Labels(_)) {
        bounds.chunk_by(|left, right| left.place == right.place).collect()
    } else {
        vec![bounds.as_slice()]
    };
    let mut held = Vec::with_capacity(windows.len());
    for window in &windows {
        let lo = window.iter().map(|b| &b.range.0).min().expect("nonempty window");
        let hi = window.iter().map(|b| &b.range.1).max().expect("nonempty window");
        held.push(source.sections(&planned.section_key, &(lo.clone(), hi.clone()), &[], budget).await?);
    }

    let temporal = ordered_slices(&defined.def).then(|| (query.predicate.valid.section_window(), source.cut.system_time.0));
    let direction = if page_plan.reverse { ScanDirection::Reverse } else { ScanDirection::Forward };
    let clearance = Some(section_label_mask(&INDEX_ZONE_MAP_SALT, &query.predicate.places));
    let valid_win = temporal.map(|(w, _)| w);

    let zone_maps: Vec<Vec<rtdb_index::zone_map::SectionZoneMap>> = held
        .iter()
        .map(|h| {
            h.read()
                .sections()
                .iter()
                .map(|s| s.zone_map(&INDEX_ZONE_MAP_SALT))
                .collect()
        })
        .collect();
    let views: Vec<_> = held
        .iter()
        .zip(&zone_maps)
        .map(|(h, zm)| h.read().with_zone_maps(zm, clearance, valid_win))
        .collect();

    let mut total_considered = 0usize;
    let mut total_pruned = 0usize;
    for view in &views {
        let (c, p) = view.zone_map_counts();
        total_considered += c;
        total_pruned += p;
    }

    let runs = windows.into_iter().zip(&views).flat_map(|(window, view)| window.iter().map(move |bound| {
        (bound, covering_entries(view, &bound.range, direction, temporal, planned.descriptor.carries_valid_slices))
    }));
    let mut ordered = OrderedMerge::new(page_plan.reverse, runs)?;

    let project_keeps_all_index_cols = planned
        .index_columns
        .iter()
        .chain(planned.descriptor.filter_columns.iter().map(|c| &c.name))
        .all(|name| project.keeps(name));
    let mut rows: Vec<AdapterRow> = Vec::with_capacity(limit.min(1024));
    let mut last_keyset: Option<Keyset> = None;
    let mut erasure = rtdb_typed::recorded_answer::AnswerErasure::default();
    let mut rows_examined = 0u64;
    let mut entries_scanned = 0usize;
    let mut candidates_examined = 0usize;
    let mut last_suffix_place: Option<(&[u8], &[u8])> = None;
    let mut hit_lookahead: Option<(&[u8], &[u8])> = None;
    let mut hit_work_cap = false;

    // One buffer serves every candidate.
    let mut decoded_rows: Vec<(VersionId, Row)> = Vec::new();
    loop {
        if ordered.stops_short(candidates_examined, read::SECTION_PAGE_WORK) {
            hit_work_cap = true;
            break;
        }
        let Some(candidate) = ordered.next_candidate()? else { break; };
        candidates_examined += 1;
        entries_scanned += candidate.count();

        let decode_one = |entry: &rtdb_index::section::SignedEntry| -> Result<(VersionId, Row)> {
            let decoded = decode_ordered_entry(
                entry,
                planned.descriptor.partitions.len(),
                planned.descriptor.key_columns.len(),
                planned.descriptor.filter_columns.len(),
                planned.descriptor.carries_valid_slices,
            )
            .ok_or_else(|| {
                Anomaly::from_code(
                    rtdb_index::errors::CORRUPT_SECTION,
                    "Ordered index entry could not be decoded for index-only projection",
                )
            })?;
            Ok(decoded_entry_into_row(defined, planned, decoded))
        };

        for entry in candidate.entries() { decoded_rows.push(decode_one(entry)?); }
        if defined.def.valid_time() { order_slices(&mut decoded_rows, |(_, row)| row.valid.from); }

        for (version, row) in decoded_rows.drain(..) {
            if !entry_visibility_admitted(&row, planned.indexed_visibility_column.as_deref(), access) {
                continue;
            }
            if !query.predicate.valid.admits(&row.valid) {
                continue;
            }
            rows_examined += 1;
            if can_record {
                read::PrimaryColumnarPlan::record_erasure(&mut erasure, &table, version, &[], budget)?;
            }
            if page_plan.matches_candidate(&query.predicate, order, after.as_ref(), &row) {
                if rows.len() == limit {
                    hit_lookahead = Some((candidate.suffix, candidate.place));
                    break;
                }
                let position = if version.version != 0 {
                    version.version
                } else {
                    source.range.written_at(Timestamp(version.system_from)).await?
                };
                let origin = AdapterOrigin::Committed { database: None, position };
                if rows.len() + 1 == limit {
                    last_keyset = Some(if planned.use_primary_resume {
                        read::primary_keyset(&row, defined.def.valid_time())
                    } else {
                        Keyset::of_page(order, &row, query.predicate.spans_places(), defined.def.valid_time())
                    });
                }
                let projected_row = if project_keeps_all_index_cols { row } else { project.apply(row) };
                budget.charge(projected_row.held_bytes() as u64)?;
                rows.push((projected_row, origin));
            }
        }
        last_suffix_place = Some((candidate.suffix, candidate.place));
        if hit_lookahead.is_some() {
            break;
        }
    }

    source.record_index_scan(total_considered, total_pruned, entries_scanned);

    let returned = rows.len() as u64;
    let is_section_rows = hit_lookahead.is_none() && hit_work_cap && last_suffix_place.is_some();
    let resume_for_col = if hit_lookahead.is_some() { last_keyset.clone() } else { None };
    let columnar = if prefer_columnar && !is_section_rows {
        let batch = build_wire_batch_from_rows(&defined.def, &rows, Some(project))?;
        Some(read::ColumnarRows { batch, resume: resume_for_col })
    } else {
        None
    };

    let (answer, footprint) = if let Some((suffix, place)) = hit_lookahead {
        let ranges = bounds
            .iter()
            .filter_map(|bound| bound.through(suffix, place, page_plan.reverse))
            .collect();
        let footprint = ReadFootprint {
            derived: Some(DerivedFootprint::ranges(planned.section_key.clone(), ranges)),
            ..(&query.predicate).into()
        };
        (Answer::Rows { rows, resume: last_keyset }, footprint)
    } else if hit_work_cap && let Some((suffix, place)) = last_suffix_place {
        let ranges = bounds.iter().map(|b| b.range.clone()).collect();
        let footprint = ReadFootprint {
            derived: Some(DerivedFootprint::ranges(planned.section_key.clone(), ranges)),
            ..(&query.predicate).into()
        };
        let context = SectionCursor::context(query, &planned.section_key, scope.read_fingerprint(), erasures, incarnation);
        let cursor = SectionCursor {
            cut: source.cut.basis,
            context,
            position: SectionPosition::Rows { suffix: suffix.to_vec(), place: place.to_vec() },
        };
        (Answer::SectionRows { rows, resume: cursor }, footprint)
    } else {
        let ranges = bounds.iter().map(|b| b.range.clone()).collect();
        let footprint = ReadFootprint {
            derived: Some(DerivedFootprint::ranges(planned.section_key.clone(), ranges)),
            ..(&query.predicate).into()
        };
        (Answer::Rows { rows, resume: None }, footprint)
    };
    let qwork = started.map(|started| QueryWork {
        choice: None,
        plan: Some(fast_path_plan_receipt(
            &defined.def,
            visibility.is_some(),
            access,
            scope == &ReaderScope::Unrestricted,
            rtdb_typed::planning::PlanDomain::Scan,
            rtdb_typed::planning::PhysicalStrategy::OrderedIndexSeek,
            rtdb_typed::planning::SelectionBasis::DeclarativePreference,
        )),
        join: None,
        executor: read::Executor::IndexOnlyRows,
        access: read::AccessPath::OrderedIndexSeek,
        index: Some(planned.index_name.clone()),
        secondary_index: None,
        // Physical probes can include hidden entries. Report only admitted slices.
        index_entries: rows_examined,
        rows_examined,
        rows_returned: returned,
        ranked_candidates: 0,
        sections_read: u64::from(rows_examined > 0),
        serve_ns: now_clock().saturating_duration_since(started).as_nanos().min(u128::from(u64::MAX)) as u64,
        exact: true,
        exact_fallback: None,
        member_roots: 0,
    });

    Ok((
        TypedAnswer {
            def: Arc::new(defined.def.clone()),
            visibility_column: visibility.map(|v| v.column.clone()),
            uncovered_fields: defined.uncovered_fields.clone(),
            answer,
            section_footprint: Some(footprint),
            series_digest: None, row_erasure: Some(erasure),
            count_contributors: None,
        },
        columnar,
        qwork,
    ))
}

/// Executes [`rtdb_index::coverage::IndexCoveragePlan::LateMaterialize`]:
/// 1. Applies `SectionZoneMap` pruning and index-evaluable predicate conjuncts on index entries first.
/// 2. Collects minimal surviving `(id, place)` handles in bounded batches.
/// 3. Fetches ONLY surviving base-table rows and decodes ONLY the minimal needed columns
///    (`residual_columns ∪ output_columns ∪ index_columns`, or all columns when `require_audit_proof`).
#[allow(clippy::too_many_arguments)]
async fn eval_late_materialize_rows(
    source: &DurableSections<'_>,
    defined: &Defined,
    query: &Query,
    planned: &TypedCoveringPlan,
    residual_columns: &BTreeSet<String>,
    output_columns: &BTreeSet<String>,
    visibility: Option<&Visibility>,
    access: RowAccess<'_>,
    scope: &ReaderScope,
    erasures: [u8; 32],
    incarnation: u64,
    can_record: bool,
    prefer_columnar: bool,
    require_audit_proof: bool,
    started: Option<std::time::Instant>,
    now_clock: &(dyn Fn() -> std::time::Instant + Sync),
    budget: &mut ReadBudget,
) -> Result<(TypedAnswer, Option<read::ColumnarRows>, Option<QueryWork>)> {
    use rtdb_index::{
        derive::entry_row,
        encoding::decode_ordered_entry,
        zone_map::section_label_mask,
    };
    use rtdb_index_witness::witness::DerivedFootprint;
    use rtdb_typed::{
        filter::Keyset,
        index_projection::ordered_slices,
        query::{Answer, ReadFootprint, SectionCursor, SectionPosition, Shape, effective_limit},
        seek,
    };

    let Shape::Rows { project, order, limit, after } = &query.shape else {
        unreachable!("eval_late_materialize_rows requires Shape::Rows");
    };
    let page_plan = planned.ordered_page.as_ref().expect("LateMaterialize requires ordered_page");
    let table = defined.def.table.table_ref();
    let limit = effective_limit(*limit);

    let mut bounds = Vec::new();
    for bound in query.predicate.places.iter().flat_map(|place| page_plan.ranges(place)) {
        budget.charge((bound.range.0.capacity() + bound.range.1.capacity() + std::mem::size_of::<seek::OrderedRun<'_>>()) as u64)?;
        bounds.push(bound);
    }

    if bounds.is_empty() {
        let footprint = ReadFootprint {
            derived: Some(DerivedFootprint::ranges(planned.section_key.clone(), Vec::new())),
            ..(&query.predicate).into()
        };
        let col = prefer_columnar.then(|| read::ColumnarRows {
            batch: read::empty_columnar_batch(&defined.def),
            resume: None,
        });
        let qwork = started.map(|started| QueryWork {
            choice: None,
            plan: Some(fast_path_plan_receipt(
                &defined.def,
                visibility.is_some(),
                access,
                scope == &ReaderScope::Unrestricted,
                rtdb_typed::planning::PlanDomain::Scan,
                rtdb_typed::planning::PhysicalStrategy::OrderedIndexSeek,
                rtdb_typed::planning::SelectionBasis::CompleteZero,
            )),
            join: None,
            executor: read::Executor::LateMaterialize,
            access: read::AccessPath::OrderedIndexSeek,
            index: Some(planned.index_name.clone()),
            secondary_index: None,
            index_entries: 0,
            rows_examined: 0,
            rows_returned: 0,
            ranked_candidates: 0,
            sections_read: 0,
            serve_ns: now_clock().saturating_duration_since(started).as_nanos().min(u128::from(u64::MAX)) as u64,
            exact: true,
            exact_fallback: None,
            member_roots: 0,
        });
        return Ok((
            TypedAnswer {
                def: Arc::new(defined.def.clone()),
                visibility_column: visibility.map(|v| v.column.clone()),
                uncovered_fields: defined.uncovered_fields.clone(),
                answer: Answer::Rows { rows: Vec::new(), resume: None },
                section_footprint: Some(footprint),
                series_digest: None, row_erasure: Some(rtdb_typed::recorded_answer::AnswerErasure::default()),
                count_contributors: None,
            },
            col,
            qwork,
        ));
    }

    // Determine minimal needed base-table columns for late materialization.
    let mut filter_cols = BTreeSet::new();
    if let Some(filter) = query.predicate.row_filter() {
        rtdb_typed::filter::collect_filter_fields(filter, &mut filter_cols);
    }
    let needed_cols: Vec<bool> = defined
        .def
        .columns
        .iter()
        .map(|col| {
            require_audit_proof
                || project.keeps(&col.name)
                || output_columns.contains(&col.name)
                || residual_columns.contains(&col.name)
                || filter_cols.contains(&col.name)
                || planned.index_columns.contains(&col.name)
        })
        .collect();

    let windows: Vec<_> = if matches!(access, RowAccess::Labels(_)) {
        bounds.chunk_by(|left, right| left.place == right.place).collect()
    } else {
        vec![bounds.as_slice()]
    };
    let mut held = Vec::with_capacity(windows.len());
    for window in &windows {
        let lo = window.iter().map(|b| &b.range.0).min().expect("nonempty window");
        let hi = window.iter().map(|b| &b.range.1).max().expect("nonempty window");
        held.push(source.sections(&planned.section_key, &(lo.clone(), hi.clone()), &[], budget).await?);
    }

    let temporal = ordered_slices(&defined.def).then(|| (query.predicate.valid.section_window(), source.cut.system_time.0));
    let direction = if page_plan.reverse { ScanDirection::Reverse } else { ScanDirection::Forward };
    let clearance = Some(section_label_mask(&INDEX_ZONE_MAP_SALT, &query.predicate.places));
    let valid_win = temporal.map(|(w, _)| w);
    let covered_cols = planned.descriptor.lossless_column_names();
    let ranges_enforce_filter = page_plan.predicate_in_ranges();
    // Classify once per request. Skip index-entry re-decoding when the sought key ranges already
    // enforce the entire filter (and no valid-time narrowing requires decoding each entry).
    let index_terms: Vec<_> = if ranges_enforce_filter && (!defined.def.valid_time() || matches!(query.predicate.valid, rtdb_typed::filter::ValidSelect::All)) {
        Vec::new()
    } else {
        query.predicate.row_filter().filter(|_| !can_record).into_iter()
            .flat_map(seek::conjuncts)
            .filter(|term| {
                let mut refs = BTreeSet::new();
                filter_all_referenced_columns(term, &mut refs);
                refs.is_subset(&covered_cols)
            })
            .collect()
    };
    let project_keeps_all_needed = defined
        .def
        .columns
        .iter()
        .enumerate()
        .all(|(i, col)| !needed_cols[i] || project.keeps(&col.name));

    let zone_maps: Vec<Vec<rtdb_index::zone_map::SectionZoneMap>> = held
        .iter()
        .map(|h| {
            h.read()
                .sections()
                .iter()
                .map(|s| s.zone_map(&INDEX_ZONE_MAP_SALT))
                .collect()
        })
        .collect();
    let views: Vec<_> = held
        .iter()
        .zip(&zone_maps)
        .map(|(h, zm)| h.read().with_zone_maps(zm, clearance, valid_win))
        .collect();

    let mut total_considered = 0usize;
    let mut total_pruned = 0usize;
    for view in &views {
        let (c, p) = view.zone_map_counts();
        total_considered += c;
        total_pruned += p;
    }

    let runs = windows.into_iter().zip(&views).flat_map(|(window, view)| window.iter().map(move |bound| {
        (bound, covering_entries(view, &bound.range, direction, temporal, planned.descriptor.carries_valid_slices))
    }));
    let mut ordered = OrderedMerge::new(page_plan.reverse, runs)?;

    let mut rows: Vec<AdapterRow> = Vec::with_capacity(limit.min(1024));
    let mut last_keyset: Option<Keyset> = None;
    let mut erasure = rtdb_typed::recorded_answer::AnswerErasure::default();
    let mut entries_scanned = 0usize;
    let mut candidates_examined = 0usize;
    let mut rows_examined = 0u64;
    let mut last_suffix_place: Option<(&[u8], &[u8])> = None;
    let mut hit_lookahead: Option<(&[u8], &[u8])> = None;
    let mut hit_work_cap = false;

    let zm_query = build_zone_map_query(source.head, &table, defined, &query.predicate, visibility, access, source.cut);
    let zm_ref = (!zm_query.is_unrestricted()).then_some(&zm_query);
    let put_columns = late_materialize_put_columns(defined, visibility, &needed_cols, require_audit_proof);
    let mut min_batch = 1usize;

    loop {
        if ordered.stops_short(candidates_examined, read::SECTION_PAGE_WORK) {
            hit_work_cap = true;
            break;
        }
        let remaining = limit + 1 - rows.len();
        let wanted = remaining
            .max(min_batch)
            .min(MAX_LATE_MATERIALIZE_BATCH)
            .min(read::SECTION_PAGE_WORK - candidates_examined);
        let mut batch: Vec<(Candidate<'_, &rtdb_index::section::SignedEntry>, Iid)> = Vec::with_capacity(wanted.min(1024));

        while batch.len() < wanted {
            let Some(candidate) = ordered.next_candidate()? else { break; };
            candidates_examined += 1;
            last_suffix_place = Some((candidate.suffix, candidate.place));

            // Recorded reads owe version and unit dependencies even for a rejected
            // candidate. Get them from the base row before checking the residual.
            entries_scanned += candidate.count();
            let any_entry_passes_index_filter = index_terms.is_empty() || candidate.entries().any(|entry| {
                let Some(decoded) = decode_ordered_entry(
                    entry,
                    planned.descriptor.partitions.len(),
                    planned.descriptor.key_columns.len(),
                    planned.descriptor.filter_columns.len(),
                    planned.descriptor.carries_valid_slices,
                ) else { return true; };
                let (_, probe_row) = decoded_entry_into_row(defined, planned, decoded);
                query.predicate.valid.admits(&probe_row.valid)
                    && index_terms.iter().all(|term| term.matches(&probe_row))
            });
            if !any_entry_passes_index_filter {
                if candidates_examined == read::SECTION_PAGE_WORK {
                    break;
                }
                continue;
            }
            let _row_storage_key = entry_row(candidate.key(), page_plan.arity()).ok_or_else(|| {
                Anomaly::from_code(rtdb_typed::errors::INVALID_PREDICATE, "An ordered entry names no row")
            })?;
            // The iid is a digest of the row's storage key, and a candidate names one row.
            // A second iid would hydrate two histories, whose slices no single order covers.
            let iid = Iid(candidate.first_entry().version.iid);
            if candidate.entries().any(|entry| Iid(entry.version.iid) != iid) {
                return Err(Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "One ordered row names two instances"));
            }
            batch.push((candidate, iid));
            if candidates_examined == read::SECTION_PAGE_WORK {
                break;
            }
        }

        if batch.is_empty() {
            if !ordered.has_more() { break; }
            continue;
        }

        // Fetch ONLY surviving physical IIDs directly with ONLY minimal `put_columns`, loading each
        // overlapping persisted leaf page at most once (zero Pass-1 `_id` nomination scans).
        let mut batch_iids: Vec<Iid> = batch.iter().map(|(_, iid)| *iid).collect();
        // Fetch order only. `batch` keeps the answer order.
        batch_iids.sort_unstable();
        batch_iids.dedup();

        let mut local_stats = rtdb_fold_persisted::persisted::ZoneMapPruningStats::default();
        let (found_histories, _) = rtdb_fold_persisted::persisted::seek_iids_projected_with_zone_map(
            source.range.head(),
            source.storage.engine_files(),
            &table,
            source.cut,
            shown_from(defined, query.predicate.valid, source.cut),
            &batch_iids,
            put_columns.as_deref(),
            &mut budget.0,
            zm_ref,
            Some(&mut local_stats),
            projected_typed_put(defined, visibility, access, &needed_cols),
            put_bytes,
        )
        .await?;
        source.record_zone_map_stats(local_stats);

        page_plan.require_histories(batch_iids.len(), found_histories.len())?;
        let mut decoded_rows: Vec<(VersionId, Option<AdapterRow>)> = Vec::with_capacity(batch_iids.len());
        let mut iid_ranges = Vec::with_capacity(batch_iids.len());
        for (iid, events) in batch_iids.iter().zip(found_histories) {
            let start = decoded_rows.len();
            visit_row_versions(
                &source.range,
                source.cut,
                Some(source.cut.system_time),
                defined.def.valid_time(),
                events,
                budget,
                |version, (row, origin)| {
                    if Iid(version.iid) != *iid {
                        return Err(Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "An ordered history resolved to another IID"));
                    }
                    decoded_rows.push((version, Some((row, origin))));
                    Ok(())
                },
            )
            .await?;
            if defined.def.valid_time() {
                order_slices(&mut decoded_rows[start..], |(_, entry)| entry.as_ref().expect("present").0.valid.from);
            }
            iid_ranges.push(start..decoded_rows.len());
        }
        let batch_fetched_rows = decoded_rows.len() as u64;

        // Track remaining references per batch IID so single-use rows move without deep cloning.
        let mut iid_remaining_uses = vec![0u32; batch_iids.len()];
        for (_, iid) in &batch {
            if let Ok(idx) = batch_iids.binary_search(iid) {
                iid_remaining_uses[idx] = iid_remaining_uses[idx].saturating_add(1);
            }
        }

        for (candidate, iid) in batch {
            let idx = batch_iids
                .binary_search(&iid)
                .expect("every batch IID was fetched");
            iid_remaining_uses[idx] = iid_remaining_uses[idx].saturating_sub(1);
            let can_move = iid_remaining_uses[idx] == 0;
            for pos in iid_ranges[idx].clone() {
                let version = decoded_rows[pos].0;
                let (matches_key, valid_admitted, matches_pred) = {
                    let (row, _) = decoded_rows[pos].1.as_ref().expect("row live while referenced");
                    let matches_key = candidate.keys().any(|key| page_plan.matches_entry(key, row));
                    if !matches_key {
                        (false, false, false)
                    } else {
                        let valid_admitted = query.predicate.valid.admits(&row.valid);
                        let matches_pred = page_plan.matches_candidate(&query.predicate, order, after.as_ref(), row);
                        (true, valid_admitted, matches_pred)
                    }
                };
                if !matches_key {
                    continue;
                }
                if valid_admitted {
                    rows_examined += 1;
                    if can_record {
                        let (row, _) = decoded_rows[pos].1.as_ref().expect("row live");
                        let units: Vec<Vec<u8>> = row.units.iter().cloned().collect();
                        read::PrimaryColumnarPlan::record_erasure(
                            &mut erasure,
                            &table,
                            version,
                            &units,
                            budget,
                        )?;
                    }
                }
                if matches_pred {
                    if rows.len() == limit {
                        hit_lookahead = Some((candidate.suffix, candidate.place));
                        break;
                    }
                    let (row, origin) = if can_move {
                        decoded_rows[pos].1.take().expect("single-use row available")
                    } else {
                        let shared = decoded_rows[pos].1.as_ref().expect("shared row available");
                        budget.charge(shared.0.held_bytes() as u64)?;
                        shared.clone()
                    };
                    if rows.len() + 1 == limit {
                        last_keyset = Some(if planned.use_primary_resume {
                            read::primary_keyset(&row, defined.def.valid_time())
                        } else {
                            Keyset::of_page(order, &row, query.predicate.spans_places(), defined.def.valid_time())
                        });
                    }
                    let projected = if project_keeps_all_needed { row } else { project.apply(row) };
                    rows.push((projected, origin));
                }
            }
            if hit_lookahead.is_some() {
                break;
            }
        }
        source.record_base_table_access(local_stats.pages_decoded, batch_fetched_rows, batch_fetched_rows > 0);
        if hit_lookahead.is_some() {
            break;
        }
        if rows.len() < limit {
            min_batch = if min_batch == 1 { 512 } else { MAX_LATE_MATERIALIZE_BATCH };
        }
    }

    source.record_index_scan(total_considered, total_pruned, entries_scanned);

    let returned = rows.len() as u64;
    let is_section_rows = hit_lookahead.is_none() && hit_work_cap && last_suffix_place.is_some();
    let resume_for_col = if hit_lookahead.is_some() { last_keyset.clone() } else { None };
    let columnar = if prefer_columnar && !is_section_rows {
        let batch = build_wire_batch_from_rows(&defined.def, &rows, Some(project))?;
        Some(read::ColumnarRows { batch, resume: resume_for_col })
    } else {
        None
    };

    let (answer, footprint) = if let Some((suffix, place)) = hit_lookahead {
        let ranges = bounds
            .iter()
            .filter_map(|bound| bound.through(suffix, place, page_plan.reverse))
            .collect();
        let footprint = ReadFootprint {
            derived: Some(DerivedFootprint::ranges(planned.section_key.clone(), ranges)),
            ..(&query.predicate).into()
        };
        (Answer::Rows { rows, resume: last_keyset }, footprint)
    } else if hit_work_cap && let Some((suffix, place)) = last_suffix_place {
        let ranges = bounds.iter().map(|b| b.range.clone()).collect();
        let footprint = ReadFootprint {
            derived: Some(DerivedFootprint::ranges(planned.section_key.clone(), ranges)),
            ..(&query.predicate).into()
        };
        let context = SectionCursor::context(query, &planned.section_key, scope.read_fingerprint(), erasures, incarnation);
        let cursor = SectionCursor {
            cut: source.cut.basis,
            context,
            position: SectionPosition::Rows { suffix: suffix.to_vec(), place: place.to_vec() },
        };
        (Answer::SectionRows { rows, resume: cursor }, footprint)
    } else {
        let ranges = bounds.iter().map(|b| b.range.clone()).collect();
        let footprint = ReadFootprint {
            derived: Some(DerivedFootprint::ranges(planned.section_key.clone(), ranges)),
            ..(&query.predicate).into()
        };
        (Answer::Rows { rows, resume: None }, footprint)
    };
    let qwork = started.map(|started| QueryWork {
        choice: None,
        plan: Some(fast_path_plan_receipt(
            &defined.def,
            visibility.is_some(),
            access,
            scope == &ReaderScope::Unrestricted,
            rtdb_typed::planning::PlanDomain::Scan,
            rtdb_typed::planning::PhysicalStrategy::OrderedIndexSeek,
            rtdb_typed::planning::SelectionBasis::DeclarativePreference,
        )),
        join: None,
        executor: read::Executor::LateMaterialize,
        access: read::AccessPath::OrderedIndexSeek,
        index: Some(planned.index_name.clone()),
        secondary_index: None,
        // Physical probes can include hidden entries. Report only admitted slices.
        index_entries: rows_examined,
        rows_examined,
        rows_returned: returned,
        ranked_candidates: 0,
        sections_read: u64::from(rows_examined > 0),
        serve_ns: now_clock().saturating_duration_since(started).as_nanos().min(u128::from(u64::MAX)) as u64,
        exact: true,
        exact_fallback: None,
        member_roots: 0,
    });

    Ok((
        TypedAnswer {
            def: Arc::new(defined.def.clone()),
            visibility_column: visibility.map(|v| v.column.clone()),
            uncovered_fields: defined.uncovered_fields.clone(),
            answer,
            section_footprint: Some(footprint),
            series_digest: None, row_erasure: Some(erasure),
            count_contributors: None,
        },
        columnar,
        qwork,
    ))
}

#[cfg(test)]
mod columnar_read_tests {
    use super::*;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_format::batch::{EventBatch, build_event_batch};
    use rtdb_typed::{
        filter::{Column, Compare, Filter, Predicate, ValidSelect},
        model::{ColumnDef, ColumnType, F64, TableDef, Value as TV},
        query::Projection,
    };
    use rtdb_value::{
        position::TxId,
        time::{EventPosition, Interval},
    };

    fn test_def() -> Defined {
        let mut def = TableDef {
            table: TableName::new("app", "orders").unwrap(),
            columns: vec![
                ColumnDef { name: "amount".into(), ty: ColumnType::Int64, nullable: true, backfill: None },
                ColumnDef { name: "score".into(), ty: ColumnType::Float64, nullable: true, backfill: None },
                ColumnDef { name: "label".into(), ty: ColumnType::Utf8, nullable: true, backfill: None },
                ColumnDef { name: "active".into(), ty: ColumnType::Bool, nullable: true, backfill: None },
                ColumnDef { name: "tag".into(), ty: ColumnType::Binary, nullable: true, backfill: None },
            ],
            indexes: Vec::new(),
            valid_mode: true.into(),
            expires: true,
            place_by: None,
            domain: None,
        };
        def.columns.push(ColumnDef {
            name: "tier".into(),
            ty: ColumnType::Utf8,
            nullable: true,
            backfill: Some(TV::Utf8("standard".into())),
        });
        let mut defined = Defined::fresh(def);
        defined.added.insert("tier".into(), 5);
        defined
    }

    fn make_event_batch(defined: &Defined, own_db: [u8; 16], rows: &[(Row, u64, Option<[u8; 16]>)]) -> EventBatch {
        let mut stored = Vec::with_capacity(rows.len());
        let mut put_fields = rtdb_value::ordered::StructFields::new();
        for (idx, (row, pos, origin_db)) in rows.iter().enumerate() {
            let key = row_key(&row.place, &row.id);
            let mut doc = cells::cells(row).unwrap();
            doc.insert(ID.to_owned(), Value::Binary(key.clone()));
            let basis = Basis::new(origin_db.unwrap_or(own_db), *pos);
            doc.insert(rtdb_format::SystemColumn::WrittenBasis.name().to_owned(), Value::Binary(basis.to_bytes().to_vec()));
            let doc_types = doc.iter().map(|(k, v)| (k.clone(), v.logical_type())).collect();
            put_fields = rtdb_format::relation_types::merge_column_types(&put_fields, &doc_types);
            let valid = cells::interval(&defined.def, row.valid).unwrap();
            stored.push(StoredEvent {
                iid: Iid([(idx as u8) + 1; 16]),
                system_from: Timestamp(100 + (*pos as i64)),
                valid_time: valid,
                operation: StoredOperation::Put(doc),
                position: Some(EventPosition { transaction: TxId(*pos as i64), ordinal: 0 }),
                commit_position: 0,
                origin: None,
                admission: None,
                entity_key: None,
                recency: None,
            });
        }
        let batch = build_event_batch(&stored, Some(put_fields), None).unwrap();
        EventBatch::new(batch).unwrap()
    }

    #[test]
    fn authorized_page_shares_passing_buffers_and_matches_row_ipc() {
        use rtdb_format::ipc::{ArrowFile, write_file, write_stream};
        let defined = test_def();
        let db = [7; 16];
        let rows: Vec<_> = (0..3u8).map(|i| (Row {
            id: vec![i], place: b"us".to_vec(), units: BTreeSet::new(),
            valid: ValidTime::ALWAYS, expires: None,
            columns: BTreeMap::from([
                ("amount".into(), TV::Int64(i.into())),
                ("tag".into(), TV::Binary(vec![i % 2])),
            ]),
        }, 6, None)).collect();
        let built = make_event_batch(&defined, db, &rows);
        let bytes = write_file(&built.arrow().schema(), std::slice::from_ref(built.arrow())).unwrap();
        let mut file = ArrowFile::from_reader(std::io::Cursor::new(bytes), None).unwrap();
        let page = EventBatch::new(file.read_page(0).unwrap()).unwrap();
        let visibility = Visibility { column: "tag".into() };
        let labels = BTreeSet::from([vec![0]]);
        let both = BTreeSet::from([vec![0], vec![1]]);
        let filter = Filter::Compare { column: Column::Field("amount".into()), op: Compare::Gt, value: TV::Int64(0) };
        let project = Projection::Columns(["amount".into(), "tag".into()].into());
        for (access, predicate, selected) in [
            (RowAccess::All, None, vec![0, 1, 2]),
            (RowAccess::Labels(&both), None, vec![0, 1, 2]),
            (RowAccess::Labels(&labels), None, vec![0, 2]),
            (RowAccess::Labels(&labels), Some(&filter), vec![2]),
        ] {
            let batch = project_event_batch_columnar(
                &page, &defined, &project, predicate, Some(&visibility), access, db, Timestamp(1000), ValidSelect::All, None,
            ).unwrap();
            let expected: Vec<_> = selected.iter().map(|&i| {
                let event = page.borrow_event(i).unwrap();
                let row = cells::event_row(&defined, &event, cells::event_binary(&event, ID).unwrap()).unwrap();
                (project.apply(row), recorded_origin(db, cells::event_written_basis(&event), event.header()).unwrap())
            }).collect();
            let reference = build_wire_batch_from_rows(&defined.def, &expected, Some(&project)).unwrap();
            assert_eq!(batch, reference);
            let ipc = |b: &arrow_array::RecordBatch| write_stream(&b.schema(), std::slice::from_ref(b)).unwrap();
            assert_eq!(ipc(&batch), ipc(&reference));
            if selected.len() == page.len() {
                let event = page.borrow_event(0).unwrap();
                for name in ["amount", "tag"] {
                    let source = event.put_column(name).unwrap().1.to_data();
                    let output = batch.column_by_name(name).unwrap().to_data();
                    assert!(!source.buffers().is_empty());
                    assert_eq!(source.buffers().len(), output.buffers().len());
                    for (left, right) in source.buffers().iter().zip(output.buffers()) {
                        assert!(left.ptr_eq(right), "{name}");
                    }
                }
            }
        }
    }

    #[test]
    fn columnar_pipeline_matches_row_path_across_filters_projections_system_columns_and_limits() {
        let own_db = [7u8; 16];
        let parent_db = [9u8; 16];
        let defined = test_def();
        let sample_rows = vec![
            (
                Row {
                    id: b"ord-01".to_vec(),
                    place: b"us".to_vec(),
                    units: BTreeSet::from([b"u1".to_vec(), b"u2".to_vec()]),
                    valid: ValidTime { from: 1000, to: Some(5000) },
                    expires: Some(9000),
                    columns: BTreeMap::from([
                        ("amount".into(), TV::Int64(150)),
                        ("score".into(), TV::Float64(F64(-0.0))),
                        ("label".into(), TV::Utf8("vip-gold".into())),
                        ("active".into(), TV::Bool(true)),
                        ("tag".into(), TV::Binary(b"ab12".to_vec())),
                    ]),
                },
                3,
                Some(parent_db),
            ),
            (
                Row {
                    id: b"ord-02".to_vec(),
                    place: b"us".to_vec(),
                    units: BTreeSet::new(),
                    valid: ValidTime::ALWAYS,
                    expires: None,
                    columns: BTreeMap::from([
                        ("amount".into(), TV::Int64(40)),
                        ("score".into(), TV::Float64(F64(0.0))),
                        ("label".into(), TV::Utf8("basic".into())),
                        ("active".into(), TV::Bool(false)),
                        ("tier".into(), TV::Utf8("enterprise".into())),
                    ]),
                },
                6,
                None,
            ),
            (
                Row {
                    id: b"ord-03".to_vec(),
                    place: b"us".to_vec(),
                    units: BTreeSet::from([b"u3".to_vec()]),
                    valid: ValidTime { from: 2000, to: None },
                    expires: Some(500), // expired at live_at = 1000
                    columns: BTreeMap::from([
                        ("amount".into(), TV::Int64(999)),
                        ("label".into(), TV::Utf8("vip-expired".into())),
                        ("active".into(), TV::Bool(true)),
                    ]),
                },
                7,
                None,
            ),
            (
                Row {
                    id: b"ord-04".to_vec(),
                    place: b"us".to_vec(),
                    units: BTreeSet::from([b"u4".to_vec()]),
                    valid: ValidTime { from: 1500, to: Some(4000) },
                    expires: Some(8000),
                    columns: BTreeMap::from([
                        ("amount".into(), TV::Int64(300)),
                        ("score".into(), TV::Float64(F64(2.5))),
                        ("label".into(), TV::Utf8("vip-silver".into())),
                        ("active".into(), TV::Bool(true)),
                        ("tag".into(), TV::Binary(b"ab99".to_vec())),
                        ("tier".into(), TV::Utf8("pro".into())),
                    ]),
                },
                8,
                None,
            ),
        ];

        let event_batch = make_event_batch(&defined, own_db, &sample_rows);
        let live_at = Timestamp(1000);

        let filters: Vec<Option<Filter>> = vec![
            None,
            Some(Filter::Not(Box::new(Filter::Contains { column: Column::Units, value: TV::Binary(b"u2".to_vec()) }))),
            Some(Filter::Compare { column: Column::Field("amount".into()), op: Compare::Gt, value: TV::Int64(100) }),
            Some(Filter::And(vec![
                Filter::Prefix { column: Column::Field("label".into()), prefix: TV::Utf8("vip-".into()) },
                Filter::Compare { column: Column::Field("active".into()), op: Compare::Eq, value: TV::Bool(true) },
                Filter::Not(Box::new(Filter::IsNull(Column::Field("tag".into())))),
            ])),
            Some(Filter::In {
                column: Column::Field("tier".into()),
                values: vec![TV::Utf8("standard".into()), TV::Utf8("pro".into())],
            }),
            Some(Filter::Compare { column: Column::Field("score".into()), op: Compare::Lt, value: TV::Float64(F64(0.0)) }),
            Some(Filter::Or(vec![
                Filter::IsNull(Column::Expires),
                Filter::Compare { column: Column::Id, op: Compare::Ge, value: TV::Id(b"ord-04".to_vec()) },
            ])),
        ];
        let projections = vec![
            Projection::All,
            Projection::Columns(BTreeSet::from(["amount".into(), "tier".into()])),
        ];
        let limits = vec![None, Some(1), Some(2)];

        for filter in &filters {
            for project in &projections {
                for &limit in &limits {
                    // Row path reference: cells::event_row -> Predicate::matches -> Projection::apply -> limit.
                    let predicate = Predicate {
                        table: defined.def.table.clone(),
                        places: BTreeSet::from([b"us".to_vec()]),
                        families: BTreeSet::new(),
                        valid: ValidSelect::All,
                        filter: filter.clone(),
                    };
                    let mut expected: Vec<AdapterRow> = Vec::new();
                    for row_idx in 0..event_batch.len() {
                        let event = event_batch.borrow_event(row_idx).unwrap();
                        let key = cells::event_binary(&event, ID).unwrap();
                        let row = cells::event_row(&defined, &event, key).unwrap();
                        if !row.live_at(live_at.0) || !predicate.matches(&row) {
                            continue;
                        }
                        let written = cells::event_written_basis(&event);
                        let origin = recorded_origin(own_db, written, event.header()).unwrap();
                        expected.push((project.apply(row), origin));
                        if limit.is_some_and(|l| expected.len() == l) {
                            break;
                        }
                    }

                    // Zero-copy columnar Arrow path directly from EventBatch::arrow().
                    let columnar_batch = project_event_batch_columnar(
                        &event_batch,
                        &defined,
                        project,
                        filter.as_ref(),
                        None,
                        RowAccess::All,
                        own_db,
                        live_at,
                        ValidSelect::All,
                        limit,
                    )
                    .unwrap();
                    assert_eq!(columnar_batch.schema(), read::arrow_read_schema(&defined.def));
                    let actual = decode_wire_batch_to_rows(&defined.def, &columnar_batch).unwrap();
                    assert_eq!(actual, expected, "mismatch for filter={filter:?} project={project:?} limit={limit:?}");
                }
            }
        }
    }

    #[tokio::test]
    async fn default_database_reads_automatically_prune_rtdbdir3_pages_and_match_unpruned_scans() {
        use rtdb_catalog::{CatalogEvent, PublishRecord, proto::publication, publish::Publication, sealed_under};
        use rtdb_fold_persisted::{
            catalog::PageCache,
            head::HeadState,
            history::DbHead,
            live::{IndexBatch, LiveIndex, StagedWrite, TableWrite},
            persisted::ObjectKey,
        };
        use rtdb_format::{
            ipc::{pages::ARROW_FILE, write_file},
            metadata::MetadataBuilder,
            page_directory::PageDirectory,
            table_keys::TrieKey,
            trie::TrieConfig,
        };
        use rtdb_typed::{
            filter::{Predicate, ValidSelect},
            model::{ColumnDef, ColumnType, Defined, TableDef, TableName, ValidTime},
            query::{Answer, Projection, Query, Shape},
            read::ReadReport,
        };
        use rtdb_unit_store::{cache::BufferPool, unit_name::UnitName};
        use rtdb_value::{
            coord::{Cut as Basis, Lsn, SpaceId, Version},
            id::{EntityId, StatsSeed},
            object::{ObjectRef, PhysicalObjectName},
            ordered::StructFields,
            position::{TransactionKey, TxId},
            time::{EventPosition, Interval},
            timestamp::Timestamp,
            value::Value,
        };

        let def = TableDef {
            table: TableName::new("app", "orders").unwrap(),
            columns: vec![ColumnDef {
                name: "amount".into(),
                ty: ColumnType::Int64,
                nullable: false,
                backfill: None,
            }],
            indexes: Vec::new(),
            valid_mode: true.into(),
            expires: false,
            place_by: None,
            domain: None,
        };
        let defined = Defined::fresh(def.clone());
        let table = def.table.table_ref();
        let defs_table = cells::definitions();

        let store_backend = rtdb_unit_store::memory::writer();
        let storage_pool = Arc::new(BufferPool::new(
            Arc::clone(&store_backend),
            16 << 20,
            rtdb_effects::system::monotonic(),
        ));
        let files = DatabaseFiles::from(Arc::clone(&storage_pool));
        let memory = MemoryBudget::new(32 << 20);
        let lineage = rtdb_keys::memory::lineage_keys();

        // Register `app.orders` definition in live index.
        let def_key = cells::definition_id(&def.table);
        let def_value = cells::encode_definition(&defined).unwrap();
        let def_value_ty = def_value.logical_type();
        let def_event = StoredEvent {
            admission: None,
            position: Some(EventPosition { transaction: TxId(1), ordinal: 0 }),
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: lineage.table(&defs_table).of(&EntityId::Binary(def_key.clone())),
            system_from: Timestamp(10),
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::Binary(def_key)),
                (cells::DEFINITION_CELL.into(), def_value),
            ])),
            recency: None,
        };
        let def_fields = StructFields::from([
            ("_id".into(), Value::Binary(Vec::new()).logical_type()),
            (cells::DEFINITION_CELL.into(), def_value_ty),
        ]);
        let def_batch = IndexBatch::copy_events(&[def_event], &def_fields, &memory).unwrap();
        let tx1 = TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) };
        let live = LiveIndex::new(None, TrieConfig::default())
            .apply(&StagedWrite::new(
                tx1,
                None,
                BTreeMap::from([(defs_table.clone(), TableWrite::new(def_fields, Some(def_batch)))]),
            ).unwrap())
            .unwrap();

        // Build 4 persisted pages aligned to the 4 IID quadrants (`00`, `01`, `10`, `11`) with disjoint valid-time
        // windows. Pages 0, 2, 3 hold both `place-a` and `place-z` so their `[min_key, max_key]` key bounds span
        // `place-b` (preventing key-range pruning and exercising O(1) `RTDBDIR3` `PageZoneMap` pruning directly),
        // while Page 1 holds exclusively `place-b`.
        let page_places: [&[&[u8]]; 4] = [
            &[b"place-a", b"place-z"],
            &[b"place-b"],
            &[b"place-a", b"place-z"],
            &[b"place-a", b"place-z"],
        ];
        let all_places: [&[u8]; 3] = [b"place-a", b"place-b", b"place-z"];
        let windows: [(i64, i64); 4] = [(100, 200), (300, 400), (500, 600), (700, 800)];
        let row_fields = StructFields::from([
            ("_id".into(), Value::Binary(Vec::new()).logical_type()),
            ("_place".into(), Value::Binary(Vec::new()).logical_type()),
            ("amount".into(), Value::I64(0).logical_type()),
            (rtdb_format::SystemColumn::WrittenBasis.name().into(), Value::Binary(Vec::new()).logical_type()),
        ]);
        let db_id = [1u8; 16];
        let written_basis = Basis::new(db_id, 2).to_bytes().to_vec();

        let mut page_batches = Vec::new();
        let mut ordinal = 0u64;
        for p in 0..4usize {
            let mut rows = Vec::new();
            let mut nonce = 0u64;
            for &place in page_places[p] {
                let count = if page_places[p].len() == 1 { 3 } else { 2 };
                for item in 0..count {
                    let (key, iid) = loop {
                        let id = format!("ord-{p}-{item}-{nonce}").into_bytes();
                        nonce += 1;
                        let key = row_key(place, &id);
                        let iid = lineage.table(&table).of(&EntityId::Binary(key.clone()));
                        if (iid.as_bytes()[0] >> 6) as usize == p {
                            break (key, iid);
                        }
                    };
                    rows.push(StoredEvent {
                        admission: None,
                        position: Some(EventPosition { transaction: TxId(2), ordinal }),
                        origin: None,
                        commit_position: 2,
                        entity_key: None,
                        iid,
                        system_from: Timestamp(20),
                        valid_time: Interval::new(Timestamp(windows[p].0), Timestamp(windows[p].1)).unwrap(),
                        operation: StoredOperation::Put(StructFields::from([
                            ("_id".into(), Value::Binary(key)),
                            ("_place".into(), Value::Binary(place.to_vec())),
                            ("amount".into(), Value::I64((p as i64) * 100 + item as i64)),
                            (rtdb_format::SystemColumn::WrittenBasis.name().into(), Value::Binary(written_basis.clone())),
                        ])),
                        recency: None,
                    });
                    ordinal += 1;
                }
            }
            rows.sort_by_key(|ev| ev.iid);
            page_batches.push(build_event_batch(&rows, Some(row_fields.clone()), None).unwrap());
        }
        let data_bytes = write_file(&page_batches[0].schema(), &page_batches).unwrap();

        let build_head = |seq_base: u64, with_zone_maps: bool| {
            let store_backend = Arc::clone(&store_backend);
            let memory = Arc::clone(&memory);
            let data_bytes = data_bytes.clone();
            let page_batches = page_batches.clone();
            let live = live.clone();
            let table = table.clone();
            let defs_table = defs_table.clone();
            let lineage = lineage.clone();
            async move {
                let mut meta_builder = MetadataBuilder::new(false, false, StatsSeed::from_subkey(&[0u8; 32]));
                let leaves: Vec<usize> = page_batches.iter().map(|b| meta_builder.write_leaf(b).unwrap()).collect();
                meta_builder.write_iid_branch([Some(leaves[0]), Some(leaves[1]), Some(leaves[2]), Some(leaves[3])]).unwrap();
                let (metadata, _) = meta_builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
                let dir = if with_zone_maps {
                    PageDirectory::capture_bytes_with_zone_maps(&data_bytes, &[0x73; 32], None, &memory).unwrap()
                } else {
                    PageDirectory::capture_bytes(&data_bytes, &memory).unwrap()
                };
                let (meta_bytes, run_index) = metadata.write_run_index(&dir, Vec::new()).unwrap();

                let producer: PhysicalObjectName = "~objects/0000000000004000800000000000000a/00".parse().unwrap();
                let data_name = PhysicalObjectName { sequence: seq_base, ..producer };
                let meta_name = PhysicalObjectName { sequence: seq_base + 1, ..producer };
                let data_unit = UnitName::new(ObjectKey::new(data_name.to_string()).unwrap()).unwrap();
                let meta_unit = UnitName::new(ObjectKey::new(meta_name.to_string()).unwrap()).unwrap();
                let stored_data = store_backend.put_unit(&data_unit, &ARROW_FILE, data_bytes.into()).await.unwrap();
                let stored_meta = store_backend.put_unit(&meta_unit, &rtdb_layout::FIXED, meta_bytes.into()).await.unwrap();

                let empty = HeadState::empty(
                    SpaceId([3; 32]),
                    DbHead::genesis(db_id),
                    &store_backend,
                    PageCache::new(MemoryBudget::new(1 << 20)),
                    TrieConfig::default(),
                    lineage.clone(),
                );
                let table_catalog = empty.catalog().table_catalog().with_entries_for([defs_table, table.clone()]).unwrap();
                let registered = empty.catalog().with_allocations_of(&table_catalog).unwrap();
                let cut3 = Cut { basis: Basis::new(db_id, 3), system_time: Timestamp(30) };
                let meta = Arc::new(empty.meta.advance(cut3).unwrap());
                let state = HeadState::from_parts(registered, meta, live, lineage).unwrap();
                let oid = table_catalog.entry(&table).unwrap().oid;

                let descriptor = publication::File {
                    data: Some(publication::PhysicalObject {
                        name: Some(data_name.history_name().into()),
                        sha256: Some(stored_data.sha256.to_vec()),
                        length: Some(stored_data.length),
                        version: None,
                        sealed: sealed_under(stored_data.sealed.map(|s| (s.seal, s.pages))),
                    }),
                    metadata: Some(publication::PhysicalObject {
                        name: Some(meta_name.history_name().into()),
                        sha256: Some(stored_meta.sha256.to_vec()),
                        length: Some(stored_meta.length),
                        version: None,
                        sealed: sealed_under(stored_meta.sealed.map(|s| (s.seal, s.pages))),
                    }),
                    trie_key: Some(TrieKey::l0(Version(2)).unwrap().to_string()),
                    run_index: Some(run_index.into()),
                    ..Default::default()
                };
                let publication = Publication {
                    table_oid: oid,
                    base: Lsn(0),
                    inputs: Vec::new(),
                    tail: Some((Version(0), Version(2))),
                    outputs: vec![ObjectRef { name: data_name.history_name(), digest: stored_data.sha256 }],
                    drop_markers_below: None,
                    absorbs_erase: None,
                    horizon: None,
                };
                let published = state
                    .step(Version(3), &CatalogEvent::Publish(PublishRecord::new(&publication, vec![descriptor]).unwrap()))
                    .unwrap();
                CapturedHead::from(published)
            }
        };

        let head_v3 = build_head(10, true).await;
        let head_v1 = build_head(20, false).await;

        let make_query = |chosen_places: BTreeSet<Vec<u8>>, valid: ValidSelect| Query {
            predicate: Predicate {
                table: def.table.clone(),
                places: chosen_places,
                families: BTreeSet::new(),
                valid,
                filter: None,
            },
            shape: Shape::Rows {
                order: Vec::new(),
                project: Projection::All,
                limit: 100,
                after: None,
            },
            staged: Default::default(),
            section_after: None,
        };

        // 1. Place-restricted read via BOTH default row path and columnar path prunes 3/4 non-matching pages!
        let q_place_b = make_query(BTreeSet::from([b"place-b".to_vec()]), ValidSelect::All);
        let (rows_b, stats_b) = AdapterRows::read_typed_with_zone_map_stats(
            &head_v3, &files, std::slice::from_ref(&q_place_b), None, &ReaderScope::Unrestricted, ReadReport::default(),
        ).await.unwrap();
        assert!(stats_b.pages_skipped_label >= 3, "expected >=3 label/place skips, got {stats_b:?}");
        assert_eq!(
            match &rows_b.answers[0].answer { Answer::Rows { rows, .. } => rows.len(), _ => panic!() },
            3
        );
        let (col_b, col_stats_b) = AdapterRows::read_typed_columnar_with_zone_map_stats(
            &head_v3, &files, std::slice::from_ref(&q_place_b), None, &ReaderScope::Unrestricted, true, ReadReport::default(),
        ).await.unwrap();
        assert!(col_stats_b.pages_skipped_label >= 3, "expected >=3 columnar label/place skips, got {col_stats_b:?}");
        assert_eq!(col_b.columnar_answers[&0].num_rows(), 3);

        // A passing exclusion still needs the extra candidate for resume and erasure.
        let mut bounded = make_query(BTreeSet::from([b"place-b".to_vec()]), ValidSelect::All);
        bounded.predicate.filter = Some(Filter::Not(Box::new(Filter::Contains {
            column: Column::Units, value: TV::Binary(b"absent".to_vec()),
        })));
        let Shape::Rows { limit, .. } = &mut bounded.shape else { unreachable!() };
        *limit = 1;
        let requests = [bounded];
        let reference = read_typed(
            &head_v3, &files, &requests, None, &ReaderScope::Unrestricted, ReadReport::default(),
        ).await.unwrap();
        let direct = AdapterRows::read_typed_columnar(
            &head_v3, &files, &requests, None, &ReaderScope::Unrestricted, true, ReadReport::default(),
        ).await.unwrap();
        assert_eq!(direct.columnar_answers[&0].num_rows(), 1);
        assert!(direct.columnar_answers[&0].resume.is_some());
        assert_eq!(direct.answers[0].answer, reference.answers[0].answer);
        assert_eq!(direct.answers[0].row_erasure, reference.answers[0].row_erasure);

        let unrecorded = AdapterRows::read_typed_columnar(
            &head_v3, &files, &requests, None, &ReaderScope::Unrestricted, false, ReadReport::default(),
        ).await.unwrap();
        assert_eq!(unrecorded.columnar_answers[&0], direct.columnar_answers[&0]);
        assert!(unrecorded.answers[0].row_erasure.is_none());

        let mut descending = q_place_b.clone();
        descending.predicate.filter = Some(Filter::Not(Box::new(Filter::IsNull(Column::Field("amount".into())))));
        descending.shape = Shape::Rows {
            order: vec![rtdb_typed::filter::OrderKey { column: Column::Id, descending: true }],
            project: Projection::Columns(BTreeSet::new()), limit: 2, after: None,
        };
        let mut ids = Vec::new();
        for count in [2, 1] {
            let queries = std::slice::from_ref(&descending);
            let reference = read_typed(&head_v3, &files, queries, None, &ReaderScope::Unrestricted, ReadReport::default()).await.unwrap();
            let direct = AdapterRows::read_typed_columnar(
                &head_v3, &files, queries, None, &ReaderScope::Unrestricted, true, ReadReport::default(),
            ).await.unwrap();
            let unpruned = read_typed(&head_v1, &files, queries, None, &ReaderScope::Unrestricted, ReadReport::default()).await.unwrap();
            assert_eq!(unpruned.answers[0].answer, reference.answers[0].answer);
            let page = &direct.columnar_answers[&0];
            assert_eq!(direct.answers[0].answer, reference.answers[0].answer);
            assert_eq!(direct.answers[0].row_erasure, reference.answers[0].row_erasure);
            assert_eq!(page.num_rows(), count);
            assert_eq!(page.batch.column_by_name("amount").unwrap().null_count(), count);
            let Answer::Rows { rows, resume } = &reference.answers[0].answer else { panic!() };
            for (row, _) in rows {
                assert!(row.columns.is_empty());
                ids.push(row.id.clone());
            }
            assert_eq!(&page.resume, resume);
            let Shape::Rows { after, .. } = &mut descending.shape else { panic!() };
            after.clone_from(resume);
        }
        assert_eq!(ids.len(), 3);
        assert!(ids.windows(2).all(|pair| pair[0] > pair[1]));
        assert!(matches!(descending.shape, Shape::Rows { after: None, .. }));

        let mut sparse = q_place_b.clone();
        sparse.predicate.filter = Some(Filter::IsNull(Column::Field("amount".into())));
        let Shape::Rows { limit, .. } = &mut sparse.shape else { panic!() };
        *limit = 1;
        for prefer_columnar in [false, true] {
            let result = AdapterRows::read_typed_with_index_stats(
                &head_v3, &files, std::slice::from_ref(&sparse), None, &ReaderScope::Unrestricted,
                TypedReadOptions { prefer_columnar, ..Default::default() }, ReadReport::default(),
            ).await;
            assert_eq!(result.err().unwrap().code, rtdb_value::errors::ROW_PAGE_UNBOUNDED);
        }

        let Shape::Rows { limit, .. } = &mut sparse.shape else { panic!() };
        *limit = 2;
        let requests = std::slice::from_ref(&sparse);
        let reference = read_typed(&head_v3, &files, requests, None, &ReaderScope::Unrestricted, ReadReport::default()).await.unwrap();
        let direct = AdapterRows::read_typed_columnar(
            &head_v3, &files, requests, None, &ReaderScope::Unrestricted, true, ReadReport::default(),
        ).await.unwrap();
        assert!(matches!(&reference.answers[0].answer, Answer::Rows { rows, resume: None } if rows.is_empty()));
        assert_eq!(direct.columnar_answers[&0].num_rows(), 0);
        assert!(direct.columnar_answers[&0].resume.is_none());
        assert!(reference.answers[0].row_erasure.is_some());
        assert_eq!(direct.answers[0].row_erasure, reference.answers[0].row_erasure);

        // 2. Narrow valid-time query across ALL places prunes 3/4 out-of-window pages!
        let q_valid_c = make_query(BTreeSet::new(), ValidSelect::At(550));
        let (rows_c, stats_c) = AdapterRows::read_typed_columnar_with_zone_map_stats(
            &head_v3, &files, std::slice::from_ref(&q_valid_c), None, &ReaderScope::Unrestricted, true, ReadReport::default(),
        ).await.unwrap();
        assert!(stats_c.pages_skipped_valid_time >= 3, "expected >=3 valid-time skips, got {stats_c:?}");
        assert_eq!(
            match &rows_c.answers[0].answer { Answer::Rows { rows, .. } => rows.len(), _ => panic!() },
            4
        );

        // 3. Randomized 60-trial sweep comparing RTDBDIR3 pruned reads vs RTDBDIR1 unpruned reads (0 false negatives!).
        let mut seed = 0xCAFE_BABE_9876_5432u64;
        let mut next = || -> u64 {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            seed
        };
        let mut total_skipped = 0u64;
        for trial in 0..60usize {
            let mut chosen_places = BTreeSet::new();
            let mask = (next() % 8) as usize;
            if mask != 0 {
                for (i, p) in all_places.iter().enumerate() {
                    if (mask & (1 << i)) != 0 {
                        chosen_places.insert(p.to_vec());
                    }
                }
            }
            let valid = match next() % 3 {
                0 => ValidSelect::All,
                1 => ValidSelect::At((next() % 900) as i64),
                _ => {
                    let lo = (next() % 850) as i64;
                    let hi = lo + (next() % 200) as i64 + 1;
                    ValidSelect::Overlaps(ValidTime::new(lo, Some(hi)).unwrap())
                }
            };
            let query = make_query(chosen_places, valid);
            let use_columnar = trial % 2 == 0;
            let (pruned, stats) = if use_columnar {
                AdapterRows::read_typed_columnar_with_zone_map_stats(
                    &head_v3, &files, std::slice::from_ref(&query), None, &ReaderScope::Unrestricted, true, ReadReport::default(),
                ).await.unwrap()
            } else {
                AdapterRows::read_typed_with_zone_map_stats(
                    &head_v3, &files, std::slice::from_ref(&query), None, &ReaderScope::Unrestricted, ReadReport::default(),
                ).await.unwrap()
            };
            let unpruned = if use_columnar {
                AdapterRows::read_typed_columnar(
                    &head_v1, &files, std::slice::from_ref(&query), None, &ReaderScope::Unrestricted, true, ReadReport::default(),
                ).await.unwrap()
            } else {
                read_typed(
                    &head_v1, &files, std::slice::from_ref(&query), None, &ReaderScope::Unrestricted, ReadReport::default(),
                ).await.unwrap()
            };
            assert_eq!(pruned.answers[0].answer, unpruned.answers[0].answer, "trial {trial} mismatch (columnar={use_columnar})");
            total_skipped += stats.pages_skipped;
        }
        assert!(total_skipped > 0, "randomized sweep must prune pages via RTDBDIR3 zone maps");
    }
}

#[cfg(test)]
mod covering_scan_tests {
    use super::*;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_catalog::{CatalogEvent, PublishRecord, proto::publication, publish::Publication, sealed_under};
    use rtdb_fold_persisted::{
        catalog::PageCache,
        head::HeadState,
        history::DbHead,
        live::{IndexBatch, LiveIndex, StagedWrite, TableWrite},
        persisted::ObjectKey,
    };
    use rtdb_format::{
        batch::build_event_batch,
        ipc::{pages::ARROW_FILE, write_file},
        metadata::MetadataBuilder,
        page_directory::PageDirectory,
        table_keys::TrieKey,
        trie::TrieConfig,
    };
    use rtdb_index::{
        coverage::IndexCoveragePlan,
        derive::{IndexTarget, signed},
        section::{IndexDelta, Section, Sign},
    };
    use rtdb_typed::{
        filter::{Column, Compare, Filter, OrderKey, Predicate, ValidSelect},
        index_projection::{Image, projection as typed_projection, section_key as typed_section_key},
        model::{ColumnDef, ColumnType, Defined, IndexDef, IndexKind, Row, TableDef, TableName, ValidTime, Value as TV},
        query::{Answer, Projection, Query, Shape, Staged},
        read::ReadReport,
    };
    use rtdb_unit_store::{cache::BufferPool, unit_name::UnitName};
    use rtdb_value::{
        coord::{Cut as Basis, Lsn, SpaceId, Version},
        id::{EntityId, StatsSeed},
        object::{ObjectRef, PhysicalObjectName},
        ordered::StructFields,
        position::{TransactionKey, TxId},
        time::{EventPosition, Interval},
        timestamp::Timestamp,
        value::Value,
    };

    /// Builds a realistic database with:
    /// - A persisted file at v2 (with its signed secondary index section advertised beside it) holding:
    ///   - `ord-1` (us, status="open", amount=100, notes="persisted-live", valid=[100,1000))
    ///   - `ord-2` (us, status="open", amount=200, notes="will-be-updated", valid=[100,1000))
    ///   - `ord-3` (us, status="open", amount=300, notes="will-be-deleted", valid=[100,1000))
    ///   - `ord-4` (us, status="open", amount=400, notes="will-be-erased", valid=[100,1000))
    ///   - `ord-5` (us, status="open", amount=500, notes="expired", valid=[100,1000), expires=15)
    ///   - `ord-6` (eu, status="open", amount=600, notes="eu-only", valid=[2000,3000))
    /// - A live segment at v3 (cut time = 30) with signed `IndexDelta` holding:
    ///   - Update `ord-2` -> status="open", amount=250, notes="updated-live"
    ///   - Delete `ord-3`
    ///   - Erase `ord-4`
    ///   - Insert `ord-7` (us, status="open", amount=150, notes="live-inserted", valid=[100,1000), expires=5000)
    ///   - Insert `ord-8` (us, status="closed", amount=50, notes="live-closed", valid=[100,1000))
    ///   - Insert `ord-9` (ap, status="open", amount=700) as two slices with one index key:
    ///     notes="early" on [100,400) and notes="late" on [400,1000)
    async fn build_live_and_persisted_indexed_db() -> (CapturedHead, DatabaseFiles, TableDef) {
        build_indexed_db(None).await
    }

    /// `ties` also adds rows with status="tied" at the places `zy` and `zz`:
    /// - `tie-1` (zy and zz, amount=8), its slice [100,400) persisted and its slice [400,1000) live
    /// - `tie-2` (zy, amount=8), persisted and deleted live
    /// - `tie-3` (zy, amount=8), persisted and hidden by an erase mask alone: its section entry is never retracted
    /// - that many live `fill-NNNN` (zy, amount=7)
    async fn build_indexed_db(ties: Option<usize>) -> (CapturedHead, DatabaseFiles, TableDef) {
        let def = TableDef {
            table: TableName::new("app", "orders").unwrap(),
            columns: vec![
                ColumnDef { name: "status".into(), ty: ColumnType::Utf8, nullable: false, backfill: None },
                ColumnDef { name: "amount".into(), ty: ColumnType::Int64, nullable: false, backfill: None },
                ColumnDef { name: "notes".into(), ty: ColumnType::Utf8, nullable: true, backfill: None },
                ColumnDef { name: "fat_blob".into(), ty: ColumnType::Binary, nullable: true, backfill: None },
            ],
            indexes: vec![IndexDef {
                name: "by_status_amount".into(),
                kind: IndexKind::Ordered { columns: vec!["status".into(), "amount".into()] },
            }],
            valid_mode: true.into(),
            expires: true,
            place_by: None,
            domain: None,
        };
        let defined = Defined::fresh(def.clone());
        let table = def.table.table_ref();
        let defs_table = cells::definitions();
        let db_id = [0x42u8; 16];

        let store_backend = rtdb_unit_store::memory::writer();
        let storage_pool = Arc::new(BufferPool::new(
            Arc::clone(&store_backend),
            32 << 20,
            rtdb_effects::system::monotonic(),
        ));
        let files = DatabaseFiles::from(Arc::clone(&storage_pool));
        let memory = MemoryBudget::new(64 << 20);
        let lineage = rtdb_keys::memory::lineage_keys();

        let proj = typed_projection(&def, &def.indexes[0], &[]).unwrap();
        let sec_key = typed_section_key(&def, "by_status_amount", 0).unwrap();
        let target = IndexTarget::new(table.clone(), 0, proj, &[]);

        // Register table definition in live index at tx1.
        let def_key = cells::definition_id(&def.table);
        let def_value = cells::encode_definition(&defined).unwrap();
        let def_value_ty = def_value.logical_type();
        let def_event = StoredEvent {
            admission: None,
            position: Some(EventPosition { transaction: TxId(1), ordinal: 0 }),
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: lineage.table(&defs_table).of(&EntityId::Binary(def_key.clone())),
            system_from: Timestamp(10),
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::Binary(def_key)),
                (cells::DEFINITION_CELL.into(), def_value),
            ])),
            recency: None,
        };
        let def_fields = StructFields::from([
            ("_id".into(), Value::Binary(Vec::new()).logical_type()),
            (cells::DEFINITION_CELL.into(), def_value_ty),
        ]);
        let def_batch = IndexBatch::copy_events(&[def_event], &def_fields, &memory).unwrap();
        let live = LiveIndex::new(None, TrieConfig::default())
            .apply(
                &StagedWrite::new(
                    TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) },
                    None,
                    BTreeMap::from([(defs_table.clone(), TableWrite::new(def_fields, Some(def_batch)))]),
                )
                .unwrap(),
            )
            .unwrap();

        let make_row = |place: &[u8], id: &[u8], status: &str, amount: i64, notes: &str, valid: (i64, i64), expires: Option<i64>| Row {
            id: id.to_vec(),
            place: place.to_vec(),
            units: if id == b"ord-4" { [b"unit/erased".to_vec()].into() } else { BTreeSet::new() },
            valid: ValidTime { from: valid.0, to: Some(valid.1) },
            expires,
            columns: BTreeMap::from([
                ("status".into(), TV::Utf8(status.into())),
                ("amount".into(), TV::Int64(amount)),
                ("notes".into(), TV::Utf8(notes.into())),
                ("fat_blob".into(), TV::Binary(vec![0xAB; 256])),
            ]),
        };

        let make_put_event = |row: &Row, tx: u64, ord: u64, ts: i64, persisted: bool| -> (StoredEvent, Image) {
            let key = row.key();
            let iid = lineage.table(&table).of(&EntityId::Binary(key.clone()));
            let mut doc = cells::cells(row).unwrap();
            doc.insert(ID.to_owned(), Value::Binary(key));
            doc.insert(
                rtdb_format::SystemColumn::WrittenBasis.name().to_owned(),
                Value::Binary(Basis::new(db_id, tx).to_bytes().to_vec()),
            );
            let valid = cells::interval(&def, row.valid).unwrap();
            let ev = StoredEvent {
                admission: None,
                position: Some(EventPosition { transaction: TxId(tx as i64), ordinal: ord }),
                origin: None,
                commit_position: if persisted { tx as u32 } else { 0 },
                entity_key: None,
                iid,
                system_from: Timestamp(ts),
                valid_time: valid,
                operation: StoredOperation::Put(doc),
                recency: None,
            };
            let ver = VersionId { iid: iid.0, system_from: ts, version: tx, ordinal: ord };
            (ev, Image { row: row.clone(), version: ver })
        };

        // Persisted rows at tx2 (ts=20)
        let mut persisted_specs = vec![
            make_row(b"us", b"ord-1", "open", 100, "persisted-live", (100, 1000), None),
            make_row(b"us", b"ord-2", "open", 200, "will-be-updated", (100, 1000), None),
            make_row(b"us", b"ord-3", "open", 300, "will-be-deleted", (100, 1000), None),
            make_row(b"us", b"ord-4", "open", 400, "will-be-erased", (100, 1000), None),
            make_row(b"us", b"ord-5", "open", 500, "expired", (100, 1000), Some(15)),
            make_row(b"eu", b"ord-6", "open", 600, "eu-only", (2000, 3000), None),
        ];
        let tied = persisted_specs.len();
        if ties.is_some() {
            persisted_specs.extend([
                make_row(b"zy", b"tie-1", "tied", 8, "early", (100, 400), None),
                make_row(b"zz", b"tie-1", "tied", 8, "early", (100, 400), None),
                make_row(b"zy", b"tie-2", "tied", 8, "will-be-deleted", (100, 1000), None),
                make_row(b"zy", b"tie-3", "tied", 8, "will-be-masked", (100, 1000), None),
            ]);
        }

        let mut persisted_events = Vec::new();
        let mut persisted_images = Vec::new();
        let mut persisted_section_entries = Vec::new();
        for (ord, r) in persisted_specs.iter().enumerate() {
            let (ev, img) = make_put_event(r, 2, ord as u64, 20, true);
            let slice = (r.valid.from, r.valid.to.unwrap_or(i64::MAX));
            signed(&target, (2, 20), &img, Sign::Plus, &[slice], true, &mut persisted_section_entries);
            persisted_events.push(ev);
            persisted_images.push(img);
        }
        let mut persisted_fields = StructFields::new();
        for ev in &persisted_events {
            if let StoredOperation::Put(doc) = &ev.operation {
                let doc_types = doc.iter().map(|(k, v)| (k.clone(), v.logical_type())).collect();
                persisted_fields = rtdb_format::relation_types::merge_column_types(&persisted_fields, &doc_types);
            }
        }
        persisted_events.sort_by_key(|e| e.iid);
        let page_batch = build_event_batch(&persisted_events, Some(persisted_fields), None).unwrap();
        let data_bytes = write_file(&page_batch.schema(), std::slice::from_ref(&page_batch)).unwrap();

        let mut meta_builder = MetadataBuilder::new(false, false, StatsSeed::from_subkey(&[0u8; 32]));
        let _leaf = meta_builder.write_leaf(&page_batch).unwrap();
        let (metadata, _) = meta_builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
        let dir = PageDirectory::capture_bytes_with_zone_maps(&data_bytes, &[0x73; 32], None, &memory).unwrap();
        let (meta_bytes, run_index) = metadata.write_run_index(&dir, Vec::new()).unwrap();

        let persisted_section = Section::new(persisted_section_entries);
        let section_bytes = persisted_section.encode();

        let producer: PhysicalObjectName = "~objects/0000000000004000800000000000000b/00".parse().unwrap();
        let data_name = PhysicalObjectName { sequence: 10, ..producer };
        let meta_name = PhysicalObjectName { sequence: 11, ..producer };
        let sec_name = PhysicalObjectName { sequence: 12, ..producer };
        let data_unit = UnitName::new(ObjectKey::new(data_name.to_string()).unwrap()).unwrap();
        let meta_unit = UnitName::new(ObjectKey::new(meta_name.to_string()).unwrap()).unwrap();
        let sec_unit = UnitName::new(ObjectKey::new(sec_name.to_string()).unwrap()).unwrap();

        let stored_data = store_backend.put_unit(&data_unit, &ARROW_FILE, data_bytes.into()).await.unwrap();
        let stored_meta = store_backend.put_unit(&meta_unit, &rtdb_layout::FIXED, meta_bytes.into()).await.unwrap();
        let stored_sec = store_backend.put_unit(&sec_unit, &rtdb_layout::FIXED, section_bytes.into()).await.unwrap();

        // Live segment mutations at tx3 (ts=30):
        // - Update ord-2 (amount 200 -> 250)
        // - Delete ord-3
        // - Erase ord-4
        // - Insert ord-7 (us, open, 150, live-inserted)
        // - Insert ord-8 (us, closed, 50, live-closed)
        let ord2_updated = make_row(b"us", b"ord-2", "open", 250, "updated-live", (100, 1000), None);
        let ord7_live = make_row(b"us", b"ord-7", "open", 150, "live-inserted", (100, 1000), Some(5000));
        let ord8_closed = make_row(b"us", b"ord-8", "closed", 50, "live-closed", (100, 1000), None);

        let (ev_ord2_new, img_ord2_new) = make_put_event(&ord2_updated, 3, 0, 30, false);
        let (ev_ord7, img_ord7) = make_put_event(&ord7_live, 3, 1, 30, false);
        let (ev_ord8, img_ord8) = make_put_event(&ord8_closed, 3, 2, 30, false);

        let ord9_early = make_row(b"ap", b"ord-9", "open", 700, "early", (100, 400), None);
        let ord9_late = make_row(b"ap", b"ord-9", "open", 700, "late", (400, 1000), None);
        let (ev_ord9_early, img_ord9_early) = make_put_event(&ord9_early, 3, 5, 30, false);
        let (ev_ord9_late, img_ord9_late) = make_put_event(&ord9_late, 3, 6, 30, false);

        let ev_ord3_del = StoredEvent {
            admission: None,
            position: Some(EventPosition { transaction: TxId(3), ordinal: 3 }),
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: Iid(persisted_images[2].version.iid),
            system_from: Timestamp(30),
            valid_time: Interval::new(Timestamp(100), Timestamp(1000)).unwrap(),
            operation: StoredOperation::DELETE,
            recency: None,
        };
        let ev_ord4_erase = StoredEvent {
            admission: None,
            position: Some(EventPosition { transaction: TxId(3), ordinal: 4 }),
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: Iid(persisted_images[3].version.iid),
            system_from: Timestamp(30),
            valid_time: Interval::ALL,
            operation: StoredOperation::Erase,
            recency: None,
        };

        let mut live_entries = Vec::new();
        // Retract old ord-2, assert new ord-2
        signed(&target, (3, 30), &persisted_images[1], Sign::Minus, &[(100, 1000)], true, &mut live_entries);
        signed(&target, (3, 30), &img_ord2_new, Sign::Plus, &[(100, 1000)], true, &mut live_entries);
        // Retract deleted ord-3
        signed(&target, (3, 30), &persisted_images[2], Sign::Minus, &[(100, 1000)], true, &mut live_entries);
        // Retract erased ord-4
        signed(&target, (3, 30), &persisted_images[3], Sign::Minus, &[(100, 1000)], true, &mut live_entries);
        // Assert new ord-7 and ord-8
        signed(&target, (3, 30), &img_ord7, Sign::Plus, &[(100, 1000)], true, &mut live_entries);
        signed(&target, (3, 30), &img_ord8, Sign::Plus, &[(100, 1000)], true, &mut live_entries);
        signed(&target, (3, 30), &img_ord9_early, Sign::Plus, &[(100, 400)], true, &mut live_entries);
        signed(&target, (3, 30), &img_ord9_late, Sign::Plus, &[(400, 1000)], true, &mut live_entries);

        let mut live_events = vec![ev_ord2_new, ev_ord7, ev_ord8, ev_ord3_del, ev_ord4_erase, ev_ord9_early, ev_ord9_late];
        if let Some(fillers) = ties {
            let mut inserts = vec![
                make_row(b"zy", b"tie-1", "tied", 8, "late", (400, 1000), None),
                make_row(b"zz", b"tie-1", "tied", 8, "late", (400, 1000), None),
            ];
            inserts.extend((0..fillers).map(|number| {
                make_row(b"zy", format!("fill-{number:04}").as_bytes(), "tied", 7, "filler", (100, 1000), None)
            }));
            for (offset, row) in inserts.iter().enumerate() {
                let (event, image) = make_put_event(row, 3, 7 + offset as u64, 30, false);
                let slice = (row.valid.from, row.valid.to.unwrap_or(i64::MAX));
                signed(&target, (3, 30), &image, Sign::Plus, &[slice], true, &mut live_entries);
                live_events.push(event);
            }
            let deleted = &persisted_images[tied + 2];
            signed(&target, (3, 30), deleted, Sign::Minus, &[(100, 1000)], true, &mut live_entries);
            live_events.push(StoredEvent {
                admission: None,
                position: Some(EventPosition { transaction: TxId(3), ordinal: 7 + inserts.len() as u64 }),
                origin: None,
                commit_position: 0,
                entity_key: None,
                iid: Iid(deleted.version.iid),
                system_from: Timestamp(30),
                valid_time: Interval::new(Timestamp(100), Timestamp(1000)).unwrap(),
                operation: StoredOperation::DELETE,
                recency: None,
            });
        }

        let mut delta = IndexDelta::new();
        delta.insert(sec_key.clone(), live_entries);

        let mut live_fields = StructFields::new();
        for ev in &live_events {
            if let StoredOperation::Put(doc) = &ev.operation {
                let doc_types = doc.iter().map(|(k, v)| (k.clone(), v.logical_type())).collect();
                live_fields = rtdb_format::relation_types::merge_column_types(&live_fields, &doc_types);
            }
        }
        live_events.sort_by_key(|e| e.iid);
        let live_batch = IndexBatch::copy_events(&live_events, &live_fields, &memory).unwrap();
        let live = live
            .apply(
                &StagedWrite::new(
                    TransactionKey { tx_id: TxId(3), system_time: Timestamp(30) },
                    Some(TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) }),
                    BTreeMap::from([(table.clone(), TableWrite::new(live_fields, Some(live_batch)))]),
                )
                .unwrap()
                .with_index(delta),
            )
            .unwrap();

        let empty = HeadState::empty(
            SpaceId([7; 32]),
            DbHead::genesis(db_id),
            &store_backend,
            PageCache::new(MemoryBudget::new(2 << 20)),
            TrieConfig::default(),
            lineage.clone(),
        );
        let table_catalog = empty.catalog().table_catalog().with_entries_for([defs_table, table.clone()]).unwrap();
        let registered = empty.catalog().with_allocations_of(&table_catalog).unwrap();
        let cut3 = Cut { basis: Basis::new(db_id, 3), system_time: Timestamp(30) };
        let meta = Arc::new(empty.meta.advance(cut3).unwrap());
        let state = HeadState::from_parts(registered, meta, live, lineage).unwrap();
        let oid = table_catalog.entry(&table).unwrap().oid;

        let descriptor = publication::File {
            data: Some(publication::PhysicalObject {
                name: Some(data_name.history_name().into()),
                sha256: Some(stored_data.sha256.to_vec()),
                length: Some(stored_data.length),
                version: None,
                sealed: sealed_under(stored_data.sealed.map(|s| (s.seal, s.pages))),
            }),
            metadata: Some(publication::PhysicalObject {
                name: Some(meta_name.history_name().into()),
                sha256: Some(stored_meta.sha256.to_vec()),
                length: Some(stored_meta.length),
                version: None,
                sealed: sealed_under(stored_meta.sealed.map(|s| (s.seal, s.pages))),
            }),
            trie_key: Some(TrieKey::l0(Version(2)).unwrap().to_string()),
            run_index: Some(run_index.into()),
            sections: vec![publication::IndexSection {
                identity: Some(sec_key.identity.to_vec()),
                generation: Some(sec_key.generation),
                object: Some(publication::PhysicalObject {
                    name: Some(sec_name.history_name().into()),
                    sha256: Some(stored_sec.sha256.to_vec()),
                    length: Some(stored_sec.length),
                    version: None,
                    sealed: sealed_under(stored_sec.sealed.map(|s| (s.seal, s.pages))),
                }),
            }],
            ..Default::default()
        };
        let publication = Publication {
            table_oid: oid,
            base: Lsn(0),
            inputs: Vec::new(),
            tail: Some((Version(0), Version(2))),
            outputs: vec![ObjectRef { name: data_name.history_name(), digest: stored_data.sha256 }],
            drop_markers_below: None,
            absorbs_erase: None,
            horizon: None,
        };
        let published = state
            .step(Version(3), &CatalogEvent::Publish(PublishRecord::new(&publication, vec![descriptor]).unwrap()))
            .unwrap();
        if ties.is_none() { return (CapturedHead::from(published), files, def); }
        let masked = persisted_images[tied + 3].version;
        let mut masks = rtdb_fold_core::erasure::LineageErasures::default();
        masks.erase_version(
            &table, Iid(masked.iid),
            rtdb_fold_core::erasure::EraseMark { time: Timestamp(masked.system_from), version: masked.version, ordinal: masked.ordinal },
            (Timestamp(30), 3),
        );
        (CapturedHead::from(published.with_lineage_erasures(Arc::new(masks))), files, def)
    }

    #[tokio::test]
    async fn an_omitted_flushed_leaf_cannot_certify_an_empty_section() {
        let (head, files, def) = build_live_and_persisted_indexed_db().await;
        let table = def.table.table_ref();
        let held = head.fold();
        let absent = held.clone().with_snapshot(held.snapshot().clone().with_trie_catalog(Arc::default()));
        assert!(rtdb_fold_persisted::index::section_snapshot(&absent, &table).is_err());
        let captured = CapturedHead::from(absent);
        let opened = OrderedRanges::open(&captured, &files, head.cut(), &BTreeSet::from([table.clone()])).await.unwrap();
        let restored = rtdb_fold_persisted::index::section_snapshot(opened.head(), &table).unwrap();
        assert!(!restored.trie_entries(&table).is_empty());
    }

    #[tokio::test]
    async fn authorized_primary_page_excludes_erased_unit_and_matches_row_ipc() {
        let (head, files, def) = build_live_and_persisted_indexed_db().await;
        let queries = [Query {
            predicate: Predicate {
                table: def.table.clone(), places: [b"us".to_vec()].into(), families: BTreeSet::new(),
                valid: ValidSelect::At(500), filter: None,
            },
            shape: Shape::Rows { project: Projection::All, order: vec![], limit: 32, after: None },
            staged: Staged::default(), section_after: None,
        }];
        let scope = ReaderScope::Unrestricted;
        let reference = read_typed(&head, &files, &queries, None, &scope, ReadReport::default()).await.unwrap();
        let direct = read_typed_columnar(&head, &files, &queries, None, &scope, false, ReadReport::default()).await.unwrap();
        let Answer::Rows { rows, .. } = &reference.answers[0].answer else { panic!() };
        assert!(!rows.is_empty());
        assert!(rows.iter().all(|(row, _)| row.id != b"ord-4"));
        let expected = build_wire_batch_from_rows(&def, rows, None).unwrap();
        let actual = &direct.columnar_answers[&0].batch;
        assert_eq!(actual, &expected);
        let ipc = |b: &arrow_array::RecordBatch| rtdb_format::ipc::write_stream(&b.schema(), std::slice::from_ref(b)).unwrap();
        assert_eq!(ipc(actual), ipc(&expected));
    }

    #[tokio::test]
    async fn covering_count_exists_and_project_execute_with_zero_base_table_reads_and_match_base_scans() {
        let (head, files, def) = build_live_and_persisted_indexed_db().await;
        let us = BTreeSet::from([b"us".to_vec()]);
        let open_filter = Filter::Compare {
            column: Column::Field("status".into()),
            op: Compare::Eq,
            value: TV::Utf8("open".into()),
        };
        let open_ge_150 = Filter::And(vec![
            open_filter.clone(),
            Filter::Compare {
                column: Column::Field("amount".into()),
                op: Compare::Ge,
                value: TV::Int64(150),
            },
        ]);

        // 1. IndexOnlyCount: 0 base-table page reads, matches live + persisted + updated + deleted + erased + expired!
        let count_q = Query {
            predicate: Predicate {
                table: def.table.clone(),
                places: us.clone(),
                families: BTreeSet::new(),
                valid: ValidSelect::At(500),
                filter: Some(open_filter.clone()),
            },
            shape: Shape::Count,
            staged: Staged::default(),
            section_after: None,
        };
        let (count_res, count_stats) = AdapterRows::read_typed_with_index_stats(
            &head,
            &files,
            std::slice::from_ref(&count_q),
            None,
            &ReaderScope::Unrestricted,
            TypedReadOptions { require_audit_proof: false, record_answers: false, prefer_columnar: false, max_page_bytes: None },
            ReadReport::from(true),
        )
        .await
        .unwrap();
        assert_eq!(count_res.work[0].executor, read::Executor::IndexOnlyCount);
        assert_eq!(count_res.answers[0].answer, Answer::Count(3));
        assert_eq!(count_stats.plans, vec![Some(IndexCoveragePlan::IndexOnlyCount)]);
        assert_eq!(count_stats.base_table_page_reads, 0, "IndexOnlyCount must do 0 base-table page reads");
        assert_eq!(count_stats.base_table_rows_fetched, 0);

        // Compare against audit-mode (forced base-table scan): bit-for-bit identical!
        let (audit_count_res, audit_count_stats) = AdapterRows::read_typed_with_index_stats(
            &head,
            &files,
            std::slice::from_ref(&count_q),
            None,
            &ReaderScope::Unrestricted,
            TypedReadOptions { require_audit_proof: true, record_answers: false, prefer_columnar: false, max_page_bytes: None },
            ReadReport::from(true),
        )
        .await
        .unwrap();
        assert_eq!(audit_count_res.work[0].executor, read::Executor::LateMaterialize);
        assert_eq!(audit_count_res.answers[0].answer, count_res.answers[0].answer);
        assert!(matches!(audit_count_stats.plans[0], Some(IndexCoveragePlan::LateMaterialize { .. })));
        assert!(
            audit_count_stats.base_table_page_reads > 0,
            "audit-mode Count must verify base rows and read base pages",
        );

        // Range-bounded IndexOnlyCount (`status == "open" AND amount >= 150`): ord-7(150), ord-2(250) => 2
        let count_ge_q = Query {
            predicate: Predicate {
                filter: Some(open_ge_150.clone()),
                ..count_q.predicate.clone()
            },
            ..count_q.clone()
        };
        let (count_ge_res, count_ge_stats) = AdapterRows::read_typed_with_index_stats(
            &head,
            &files,
            std::slice::from_ref(&count_ge_q),
            None,
            &ReaderScope::Unrestricted,
            TypedReadOptions { require_audit_proof: false, record_answers: false, prefer_columnar: false, max_page_bytes: None },
            ReadReport::default(),
        )
        .await
        .unwrap();
        assert_eq!(count_ge_res.answers[0].answer, Answer::Count(2));
        assert_eq!(count_ge_stats.base_table_page_reads, 0);

        let mut complete = count_ge_q.clone();
        complete.shape = Shape::CompleteCount;
        complete.predicate.filter = Some(Filter::And(vec![open_ge_150.clone()]));
        let recorded = TypedReadOptions { record_answers: true, ..Default::default() };
        let (covered, stats) = AdapterRows::read_typed_with_index_stats(
            &head, &files, std::slice::from_ref(&complete), None, &ReaderScope::Unrestricted, recorded, true,
        ).await.unwrap();
        let (reference, _) = AdapterRows::read_typed_with_index_stats(
            &head, &files, std::slice::from_ref(&complete), None, &ReaderScope::Unrestricted,
            TypedReadOptions { require_audit_proof: true, ..recorded }, true,
        ).await.unwrap();
        assert_eq!(covered.work[0].executor, read::Executor::IndexOnlyCount);
        assert_eq!(covered.answers[0].answer, Answer::Count(2));
        assert_eq!(stats.base_table_page_reads, 0);
        assert_eq!(stats.base_table_rows_fetched, 0);
        assert_eq!(covered.answers[0].answer, reference.answers[0].answer);
        let evidence = covered.recorded_answers[0].as_ref().unwrap().erasure();
        assert_eq!(evidence, reference.recorded_answers[0].as_ref().unwrap().erasure());
        assert!(evidence.intersects(|_| false, |_, version| version.version == 2 && version.ordinal == 0));

        // 2. IndexOnlyExists: short-circuits at first live match with 0 base-table page reads!
        let (exists_yes, exists_stats) = AdapterRows::index_exists(
            &head, &files, &count_q, None, &ReaderScope::Unrestricted, false,
        )
        .await
        .unwrap();
        assert!(exists_yes);
        assert_eq!(exists_stats.plans, vec![Some(IndexCoveragePlan::IndexOnlyExists)]);
        assert_eq!(exists_stats.base_table_page_reads, 0, "IndexOnlyExists must do 0 base-table page reads");
        assert_eq!(exists_stats.index_entries_scanned, 1, "IndexOnlyExists must short-circuit on first live match");

        let nonexistent_q = Query {
            predicate: Predicate {
                filter: Some(Filter::And(vec![
                    open_filter.clone(),
                    Filter::Compare { column: Column::Field("amount".into()), op: Compare::Gt, value: TV::Int64(999) },
                ])),
                ..count_q.predicate.clone()
            },
            ..count_q.clone()
        };
        let (exists_no, exists_no_stats) = AdapterRows::index_exists(
            &head, &files, &nonexistent_q, None, &ReaderScope::Unrestricted, false,
        )
        .await
        .unwrap();
        assert!(!exists_no);
        assert_eq!(exists_no_stats.base_table_page_reads, 0);

        // 3. IndexOnlyProject (ascending & descending, row & columnar): 0 base-table page reads, exact parity!
        for descending in [false, true] {
            let order = if descending {
                vec![
                    OrderKey { column: Column::Field("amount".into()), descending: true },
                    OrderKey { column: Column::Id, descending: true },
                ]
            } else {
                vec![OrderKey { column: Column::Field("amount".into()), descending: false }]
            };
            let proj_q = Query {
                predicate: Predicate {
                    table: def.table.clone(),
                    places: us.clone(),
                    families: BTreeSet::new(),
                    valid: ValidSelect::At(500),
                    filter: Some(open_filter.clone()),
                },
                shape: Shape::Rows {
                    project: Projection::Columns(BTreeSet::from(["status".into(), "amount".into()])),
                    order,
                    limit: 10,
                    after: None,
                },
                staged: Staged::default(),
                section_after: None,
            };

            let (idx_only, idx_stats) = AdapterRows::read_typed_with_index_stats(
                &head,
                &files,
                std::slice::from_ref(&proj_q),
                None,
                &ReaderScope::Unrestricted,
                TypedReadOptions { require_audit_proof: false, record_answers: true, prefer_columnar: true, max_page_bytes: None },
                ReadReport::default(),
            )
            .await
            .unwrap();
            assert!(
                matches!(idx_stats.plans[0], Some(IndexCoveragePlan::IndexOnlyProject { .. })),
                "expected IndexOnlyProject, got {:?}",
                idx_stats.plans
            );
            assert_eq!(idx_stats.base_table_page_reads, 0, "IndexOnlyProject must do 0 base-table page reads");
            assert_eq!(idx_stats.base_table_rows_fetched, 0);

            // Audit mode forces base-table materialization; compare bit-for-bit!
            let (base_ref, base_stats) = AdapterRows::read_typed_with_index_stats(
                &head,
                &files,
                std::slice::from_ref(&proj_q),
                None,
                &ReaderScope::Unrestricted,
                TypedReadOptions { require_audit_proof: true, record_answers: true, prefer_columnar: true, max_page_bytes: None },
                ReadReport::default(),
            )
            .await
            .unwrap();
            assert!(matches!(base_stats.plans[0], Some(IndexCoveragePlan::LateMaterialize { .. })));
            assert!(base_stats.base_table_page_reads > 0, "audit mode must read base table");
            assert_eq!(idx_only.answers[0].answer, base_ref.answers[0].answer, "desc={descending} answer mismatch");
            assert_eq!(
                decode_wire_batch_to_rows(&def, &idx_only.columnar_answers[&0].batch).unwrap(),
                decode_wire_batch_to_rows(&def, &base_ref.columnar_answers[&0].batch).unwrap(),
                "desc={descending} columnar mismatch"
            );
            assert!(idx_only.recorded_answers[0].is_some(), "Guard::Answer recording preserved");
            assert!(idx_only.answers[0].section_footprint.is_some(), "ReadFootprint preserved");

            let Answer::Rows { rows, resume } = &idx_only.answers[0].answer else { panic!("expected Rows") };
            let ids: Vec<&[u8]> = rows.iter().map(|(r, _)| r.id.as_slice()).collect();
            let expected_ids: Vec<&[u8]> = if descending {
                vec![b"ord-2", b"ord-7", b"ord-1"]
            } else {
                vec![b"ord-1", b"ord-7", b"ord-2"]
            };
            assert_eq!(ids, expected_ids);
            assert!(resume.is_none());

            // Resume after the middle candidate in both directions.
            let mut resumed = proj_q.clone();
            let mut suffix = Vec::new();
            assert!(rtdb_value::index_key::ordered_field(&TV::Int64(150).field(), &mut suffix));
            rtdb_value::index_key::ordered_bytes(b"ord-7", &mut suffix);
            let section = typed_section_key(&def, "by_status_amount", 0).unwrap();
            resumed.section_after = Some(rtdb_typed::query::SectionCursor {
                cut: idx_only.cut.basis,
                context: rtdb_typed::query::SectionCursor::context(
                    &proj_q, &section, ReaderScope::Unrestricted.read_fingerprint(),
                    head.erasure_fingerprint(), head.incarnation_at(head.cut().basis.position()),
                ),
                position: rtdb_typed::query::SectionPosition::Rows { suffix, place: b"us".to_vec() },
            });
            for audit in [false, true] {
                let (page, _) = AdapterRows::read_typed_with_index_stats(
                    &head, &files, std::slice::from_ref(&resumed), None, &ReaderScope::Unrestricted,
                    TypedReadOptions { require_audit_proof: audit, ..recorded }, true,
                ).await.unwrap();
                assert_eq!(page.work[0].executor, if audit { read::Executor::LateMaterialize } else { read::Executor::IndexOnlyRows });
                let Answer::Rows { rows: tail, resume: None } = &page.answers[0].answer else { panic!() };
                assert_eq!(tail.as_slice(), &rows[2..]);
                assert!(page.recorded_answers[0].is_some());
            }
            resumed.predicate.filter = Some(open_ge_150.clone());
            assert!(AdapterRows::read_typed_with_index_stats(
                &head, &files, &[resumed], None, &ReaderScope::Unrestricted, recorded, true,
            ).await.is_err());
        }

        // 4. LateMaterialize: non-covered output column (`notes`) + index range filter (`amount >= 150`)
        //    eliminates `ord-1` (amount=100) and `ord-8` (closed) BEFORE base-table fetch!
        let late_q = Query {
            predicate: Predicate {
                table: def.table.clone(),
                places: us.clone(),
                families: BTreeSet::new(),
                valid: ValidSelect::At(500),
                filter: Some(open_ge_150.clone()),
            },
            shape: Shape::Rows {
                project: Projection::Columns(BTreeSet::from(["status".into(), "notes".into()])),
                order: vec![OrderKey { column: Column::Field("amount".into()), descending: false }],
                limit: 10,
                after: None,
            },
            staged: Staged::default(),
            section_after: None,
        };
        let (late_res, late_stats) = AdapterRows::read_typed_with_index_stats(
            &head,
            &files,
            std::slice::from_ref(&late_q),
            None,
            &ReaderScope::Unrestricted,
            TypedReadOptions { require_audit_proof: false, record_answers: true, prefer_columnar: true, max_page_bytes: None },
            ReadReport::from(true),
        )
        .await
        .unwrap();
        assert_eq!(late_res.work[0].executor, read::Executor::LateMaterialize);
        assert!(matches!(
            late_stats.plans[0],
            Some(IndexCoveragePlan::LateMaterialize { ref output_columns, .. })
            if output_columns.contains("notes") && !output_columns.contains("fat_blob")
        ));
        assert_eq!(
            late_stats.base_table_rows_fetched, 2,
            "LateMaterialize must fetch only the 2 surviving rows (ord-7 and ord-2), not ord-1 or ord-8"
        );
        let Answer::Rows { rows: late_rows, .. } = &late_res.answers[0].answer else { panic!() };
        assert_eq!(late_rows.len(), 2);
        assert_eq!(late_rows[0].0.id, b"ord-7");
        assert_eq!(late_rows[0].0.columns.get("notes"), Some(&TV::Utf8("live-inserted".into())));
        assert_eq!(late_rows[0].0.columns.get("fat_blob"), None);
        assert_eq!(late_rows[1].0.id, b"ord-2");
        assert_eq!(late_rows[1].0.columns.get("notes"), Some(&TV::Utf8("updated-live".into())));

        // 5. Residual filter on unindexed column (`notes == "live-inserted"`) falls back to LateMaterialize!
        let residual_q = Query {
            predicate: Predicate {
                table: def.table.clone(),
                places: us.clone(),
                families: BTreeSet::new(),
                valid: ValidSelect::At(500),
                filter: Some(Filter::And(vec![
                    open_filter.clone(),
                    Filter::Compare {
                        column: Column::Field("notes".into()),
                        op: Compare::Eq,
                        value: TV::Utf8("live-inserted".into()),
                    },
                ])),
            },
            shape: Shape::Rows {
                project: Projection::Columns(BTreeSet::from(["status".into(), "amount".into()])),
                order: vec![OrderKey { column: Column::Field("amount".into()), descending: false }],
                limit: 10,
                after: None,
            },
            staged: Staged::default(),
            section_after: None,
        };
        let (res_out, res_stats) = AdapterRows::read_typed_with_index_stats(
            &head,
            &files,
            std::slice::from_ref(&residual_q),
            None,
            &ReaderScope::Unrestricted,
            TypedReadOptions { require_audit_proof: false, record_answers: false, prefer_columnar: false, max_page_bytes: None },
            ReadReport::default(),
        )
        .await
        .unwrap();
        assert!(matches!(
            res_stats.plans[0],
            Some(IndexCoveragePlan::LateMaterialize { ref residual_columns, .. })
            if residual_columns.contains("notes")
        ));
        let Answer::Rows { rows: res_rows, .. } = &res_out.answers[0].answer else { panic!() };
        assert_eq!(res_rows.len(), 1);
        assert_eq!(res_rows[0].0.id, b"ord-7");

        let mut budget = files.read_budget().unwrap();
        let scope = ReaderScope::Unrestricted;
        let (source, defs) = open_typed_sections(
            &head, &files, res_out.cut, &scope, &BTreeSet::from([def.table.clone()]), &mut budget,
        ).await.unwrap();
        let labels = BTreeSet::from([b"us".to_vec()]);
        let visibility = Visibility { column: "fat_blob".into() };
        for (request, exists) in [(&residual_q, false), (&count_q, false), (&count_q, true)] {
            assert!(plan_typed_covering_query(
                &head, &source, &defs[&def.table], request, source.cut,
                Some(&visibility), RowAccess::Labels(&labels), false, false, exists,
            ).is_none());
        }

        // 6. Staged overlay mutation conservatively avoids IndexOnly* and reflects the staged edit!
        let staged = Staged::new(
            vec![Row {
                id: b"ord-99".to_vec(),
                place: b"us".to_vec(),
                units: BTreeSet::new(),
                valid: ValidTime { from: 100, to: Some(1000) },
                expires: None,
                columns: BTreeMap::from([
                    ("status".into(), TV::Utf8("open".into())),
                    ("amount".into(), TV::Int64(9999)),
                    ("notes".into(), TV::Utf8("staged".into())),
                ]),
            }],
            Vec::new(),
        )
        .unwrap();
        let staged_rows = Query { staged: staged.clone(), ..late_q.clone() };
        assert!(plan_typed_covering_query(
            &head, &source, &defs[&def.table], &staged_rows, source.cut,
            None, RowAccess::All, false, false, false,
        ).is_none());
        let staged_count_q = Query { staged, ..count_q.clone() };
        let (staged_res, staged_stats) = AdapterRows::read_typed_with_index_stats(
            &head,
            &files,
            std::slice::from_ref(&staged_count_q),
            None,
            &ReaderScope::Unrestricted,
            TypedReadOptions { require_audit_proof: false, record_answers: false, prefer_columnar: false, max_page_bytes: None },
            ReadReport::default(),
        )
        .await
        .unwrap();
        assert!(!staged_stats.plans[0].as_ref().is_some_and(IndexCoveragePlan::is_index_only));
        assert_eq!(staged_res.answers[0].answer, Answer::Count(4), "staged row must be included");
    }

    /// Every row a read delivers over all its pages, as `(place, id, valid start)`, and the number of its pages.
    /// Each page is read by the index-only, late-materialized and general readers, which must agree on the whole
    /// answer with its continuation, on its footprint and, when recorded, on its erasure dependencies.
    async fn read_every_page(
        head: &CapturedHead, files: &DatabaseFiles, mut query: Query, record: bool,
    ) -> (Vec<(Vec<u8>, Vec<u8>, i64)>, usize) {
        let options = TypedReadOptions { record_answers: record, ..Default::default() };
        let readers = [
            (read::Executor::IndexOnlyRows, options),
            (read::Executor::LateMaterialize, TypedReadOptions { require_audit_proof: true, ..options }),
            // A page byte ceiling sends the read to the general evaluator. This one never binds.
            (read::Executor::TypedPages, TypedReadOptions { max_page_bytes: Some(1 << 40), ..options }),
        ];
        let mut delivered = Vec::new();
        for page in 1.. {
            let mut reference = None;
            for (executor, options) in readers {
                let (mut read, _) = AdapterRows::read_typed_with_index_stats(
                    head, files, std::slice::from_ref(&query), None, &ReaderScope::Unrestricted, options, ReadReport::from(true),
                ).await.unwrap();
                assert_eq!(read.work[0].executor, executor);
                let answer = read.answers.remove(0);
                let seen = (read.cut, answer.answer, answer.section_footprint, record.then_some(answer.row_erasure));
                match &reference {
                    None => reference = Some(seen),
                    Some(first) => assert_eq!(first, &seen, "page {page} differs in {executor:?} for {query:?}"),
                }
            }
            let (rows, more) = match reference.unwrap().1 {
                Answer::Rows { rows, resume } => {
                    query.section_after = None;
                    let more = resume.is_some();
                    let Shape::Rows { after, .. } = &mut query.shape else { unreachable!() };
                    if more { *after = resume; }
                    (rows, more)
                }
                Answer::SectionRows { rows, resume } => {
                    query.section_after = Some(resume);
                    (rows, true)
                }
                other => panic!("expected rows, got {other:?}"),
            };
            delivered.extend(rows.into_iter().map(|(row, _)| (row.place, row.id, row.valid.from)));
            if !more { return (delivered, page); }
        }
        unreachable!("a read ends")
    }

    /// Unrun. The three readers of an ordered page agree on every page, and the pages together are the whole read.
    /// The page limits stop inside one row's slices, between two places at one suffix and between two suffixes.
    /// The work bounds stop on the tied row, just before the end of the range and exactly at it.
    #[tokio::test]
    async fn the_three_ordered_readers_agree_on_every_page_and_deliver_each_row_once() {
        const WORK: usize = read::SECTION_PAGE_WORK;
        // The residual filter rejects every filler, so only the work bound can end those pages early.
        for (fillers, residual, limits, pages) in [
            (2, false, &[1, 2, 3, 4, 5, 6, 7][..], [None, None]),
            // Ascending, the last candidate in the bound is `tie-1` at `zy`, and its twin at `zz` waits on the next page.
            (WORK - 1, true, &[1, 2, 10][..], [Some(2), Some(2)]),
            // The bound and the range end together, so nothing remains and no cursor is returned.
            (WORK - 2, true, &[10][..], [Some(1), Some(1)]),
        ] {
            let (head, files, def) = build_indexed_db(Some(fillers)).await;
            let compare = |column: &str, op, value| Filter::Compare { column: Column::Field(column.into()), op, value };
            let mut terms = vec![compare("status", Compare::Eq, TV::Utf8("tied".into()))];
            if residual { terms.push(compare("amount", Compare::Ne, TV::Int64(7))); }
            let row = |place: &[u8], id: &[u8], from| (place.to_vec(), id.to_vec(), from);
            let ties = [
                row(b"zy", b"tie-1", 100), row(b"zy", b"tie-1", 400), row(b"zz", b"tie-1", 100), row(b"zz", b"tie-1", 400),
            ];
            for descending in [false, true] {
                // A descending page reverses the suffixes. Places and slices still ascend.
                let expected: Vec<_> = match (residual, descending) {
                    (true, _) => ties.to_vec(),
                    (false, false) => [row(b"zy", b"fill-0000", 100), row(b"zy", b"fill-0001", 100)].into_iter().chain(ties.clone()).collect(),
                    (false, true) => ties.iter().cloned().chain([row(b"zy", b"fill-0001", 100), row(b"zy", b"fill-0000", 100)]).collect(),
                };
                for &limit in limits {
                    for record in [false, true] {
                        let query = Query {
                            predicate: Predicate {
                                table: def.table.clone(),
                                places: BTreeSet::from([b"zy".to_vec(), b"zz".to_vec()]),
                                families: BTreeSet::new(),
                                valid: ValidSelect::All,
                                filter: Some(Filter::And(terms.clone())),
                            },
                            shape: Shape::Rows {
                                project: Projection::Columns(BTreeSet::from(["status".into(), "amount".into()])),
                                order: vec![
                                    OrderKey { column: Column::Field("amount".into()), descending },
                                    OrderKey { column: Column::Id, descending },
                                ],
                                limit,
                                after: None,
                            },
                            staged: Staged::default(),
                            section_after: None,
                        };
                        let (delivered, read) = read_every_page(&head, &files, query, record).await;
                        assert_eq!(delivered, expected, "fillers={fillers} descending={descending} limit={limit} record={record}");
                        match pages[usize::from(descending)] {
                            Some(pages) if limit == 10 => assert_eq!(read, pages),
                            _ => assert!(read >= expected.len().div_ceil(limit as usize)),
                        }
                    }
                }
            }
        }
    }

    /// An index key names no valid slice, so one nominated slice fetches its siblings. (Unrun.)
    #[tokio::test]
    async fn late_materialize_returns_only_the_slice_valid_at_the_requested_instant() {
        let (head, files, def) = build_live_and_persisted_indexed_db().await;
        let rows_at = |valid: ValidSelect, columns: &[&str], limit: u32| Query {
            predicate: Predicate {
                table: def.table.clone(),
                places: BTreeSet::from([b"ap".to_vec()]),
                families: BTreeSet::new(),
                valid,
                filter: Some(Filter::Compare {
                    column: Column::Field("status".into()), op: Compare::Eq, value: TV::Utf8("open".into()),
                }),
            },
            shape: Shape::Rows {
                project: Projection::Columns(columns.iter().map(|column| (*column).to_owned()).collect()),
                order: vec![OrderKey { column: Column::Field("amount".into()), descending: false }],
                limit,
                after: None,
            },
            staged: Staged::default(),
            section_after: None,
        };
        for (at, from, to, note) in [(200, 100, 400, "early"), (399, 100, 400, "early"), (400, 400, 1000, "late")] {
            // A page of one also proves the sibling takes no place in the page and leaves no resume position.
            for limit in [1, 10] {
                for (columns, audit) in [
                    (&["status", "notes"][..], false), (&["status", "notes"][..], true), (&["status", "amount"][..], false),
                ] {
                    let covered = !columns.contains(&"notes");
                    let query = rows_at(ValidSelect::At(at), columns, limit);
                    let (answer, stats) = AdapterRows::read_typed_with_index_stats(
                        &head, &files, std::slice::from_ref(&query), None, &ReaderScope::Unrestricted,
                        TypedReadOptions { require_audit_proof: audit, record_answers: true, prefer_columnar: false, max_page_bytes: None },
                        ReadReport::default(),
                    ).await.unwrap();
                    assert_eq!(stats.plans[0].as_ref().unwrap().is_index_only(), covered);
                    let Answer::Rows { rows, resume } = &answer.answers[0].answer else { panic!("expected Rows") };
                    assert_eq!(rows.len(), 1, "at={at} limit={limit} columns={columns:?} audit={audit}");
                    assert_eq!(rows[0].0.valid, ValidTime { from, to: Some(to) });
                    if !covered { assert_eq!(rows[0].0.columns.get("notes"), Some(&TV::Utf8(note.into()))); }
                    assert!(resume.is_none());
                }
            }
        }
        // Both slices of ap/ord-9 have amount 700. The index and primary
        // orders coincide here, while their cursor and evidence formats differ.
        let mut indexed = rows_at(ValidSelect::All, &["status", "notes"], 1);
        let Shape::Rows { project, .. } = &indexed.shape else { unreachable!() };
        let mut primary = Query {
            shape: Shape::PrimaryRows { project: project.clone(), limit: 1, after: None },
            ..indexed.clone()
        };
        for start in [100, 400] {
            let ordered = read_typed(&head, &files, std::slice::from_ref(&indexed), None,
                &ReaderScope::Unrestricted, true).await.unwrap();
            let direct = AdapterRows::read_typed_columnar(&head, &files, std::slice::from_ref(&primary),
                None, &ReaderScope::Unrestricted, true, true).await.unwrap();
            assert_eq!(ordered.cut, direct.cut);
            assert_eq!(ordered.work[0].access, read::AccessPath::OrderedIndexSeek);
            assert_eq!(direct.work[0].access, read::AccessPath::PrimaryKeySeek);
            assert!(ordered.answers[0].section_footprint.is_some());
            assert!(direct.answers[0].section_footprint.is_none());
            assert!(direct.answers[0].row_erasure.is_some());
            let Answer::Rows { rows: hits, resume: next } = &ordered.answers[0].answer else { panic!() };
            let Answer::Rows { rows, resume } = &direct.answers[0].answer else { panic!() };
            assert_eq!(hits, rows);
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].0.valid.from, start);
            assert_eq!(resume.is_some(), start == 100);
            assert_eq!(next.is_some(), resume.is_some());
            if resume.is_some() { assert_ne!(next, resume); }
            let Shape::Rows { after, .. } = &mut indexed.shape else { unreachable!() };
            after.clone_from(next);
            let Shape::PrimaryRows { after, .. } = &mut primary.shape else { unreachable!() };
            after.clone_from(resume);
        }
        let all = rows_at(ValidSelect::All, &["status", "notes"], 10);
        let (answer, _) = AdapterRows::read_typed_with_index_stats(
            &head, &files, std::slice::from_ref(&all), None, &ReaderScope::Unrestricted,
            TypedReadOptions::default(), ReadReport::default(),
        ).await.unwrap();
        let Answer::Rows { rows, .. } = &answer.answers[0].answer else { panic!("expected Rows") };
        assert_eq!(rows.len(), 2, "a read of all valid time keeps both slices");
    }

    #[tokio::test]
    async fn late_materialize_multi_page_iid_batching_and_audit_exists_count_on_large_table() {
        const TOTAL_PAGES: usize = 16;
        const ROWS_PER_PAGE: usize = 128; // 2,048 rows total (> 1,500)
        const TOTAL_ROWS: usize = TOTAL_PAGES * ROWS_PER_PAGE;

        let db_id = [0x66u8; 16];
        let def = TableDef {
            table: TableName::new("app", "orders_mp").unwrap(),
            columns: vec![
                ColumnDef { name: "status".into(), ty: ColumnType::Utf8, nullable: false, backfill: None },
                ColumnDef { name: "amount".into(), ty: ColumnType::Int64, nullable: false, backfill: None },
                ColumnDef { name: "notes".into(), ty: ColumnType::Utf8, nullable: true, backfill: None },
                ColumnDef { name: "fat_blob".into(), ty: ColumnType::Binary, nullable: true, backfill: None },
            ],
            indexes: vec![IndexDef {
                name: "by_status_amount".into(),
                kind: IndexKind::Ordered { columns: vec!["status".into(), "amount".into()] },
            }],
            valid_mode: false.into(),
            expires: false,
            place_by: None,
            domain: None,
        };
        let defined = Defined::fresh(def.clone());
        let table = def.table.table_ref();
        let defs_table = cells::definitions();

        let store_backend = rtdb_unit_store::memory::writer();
        let storage_pool = Arc::new(BufferPool::new(
            Arc::clone(&store_backend),
            64 << 20,
            rtdb_effects::system::monotonic(),
        ));
        let files = DatabaseFiles::from(Arc::clone(&storage_pool));
        let memory = MemoryBudget::new(128 << 20);
        let lineage = rtdb_keys::memory::lineage_keys();

        let proj = typed_projection(&def, &def.indexes[0], &[]).unwrap();
        let sec_key = typed_section_key(&def, "by_status_amount", 0).unwrap();
        let target = IndexTarget::new(table.clone(), 0, proj, &[]);

        // Register table definition in live index at tx1.
        let def_key = cells::definition_id(&def.table);
        let def_value = cells::encode_definition(&defined).unwrap();
        let def_value_ty = def_value.logical_type();
        let def_event = StoredEvent {
            admission: None,
            position: Some(EventPosition { transaction: TxId(1), ordinal: 0 }),
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: lineage.table(&defs_table).of(&EntityId::Binary(def_key.clone())),
            system_from: Timestamp(10),
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::Binary(def_key)),
                (cells::DEFINITION_CELL.into(), def_value),
            ])),
            recency: None,
        };
        let def_fields = StructFields::from([
            ("_id".into(), Value::Binary(Vec::new()).logical_type()),
            (cells::DEFINITION_CELL.into(), def_value_ty),
        ]);
        let def_batch = IndexBatch::copy_events(&[def_event], &def_fields, &memory).unwrap();
        let live = LiveIndex::new(None, TrieConfig::default())
            .apply(
                &StagedWrite::new(
                    TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) },
                    None,
                    BTreeMap::from([(defs_table.clone(), TableWrite::new(def_fields, Some(def_batch)))]),
                )
                .unwrap(),
            )
            .unwrap()
            .apply(
                &StagedWrite::new(
                    TransactionKey { tx_id: TxId(3), system_time: Timestamp(30) },
                    Some(TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) }),
                    BTreeMap::new(),
                )
                .unwrap(),
            )
            .unwrap();

        // Build 2,048 persisted rows across 16 IID-ordered pages.
        // 256 rows have status="hot" (1 in every 8 rows, scattered across all 16 IID pages).
        // 1 row at index 1,900 has status="rare" (well past the 1,025-row primary window!).
        let mut all_events = Vec::with_capacity(TOTAL_ROWS);
        let mut section_entries = Vec::with_capacity(TOTAL_ROWS);
        let mut persisted_fields = StructFields::new();
        for i in 0..TOTAL_ROWS {
            let status = if i == 1900 {
                "rare"
            } else if i % 8 == 0 {
                "hot"
            } else {
                "cold"
            };
            let row = Row {
                id: format!("ord-{i:05}").into_bytes(),
                place: b"us".to_vec(),
                units: BTreeSet::new(),
                valid: ValidTime::ALWAYS,
                expires: None,
                columns: BTreeMap::from([
                    ("status".into(), TV::Utf8(status.into())),
                    ("amount".into(), TV::Int64(i as i64)),
                    ("notes".into(), TV::Utf8(format!("note-{i:05}"))),
                    ("fat_blob".into(), TV::Binary(vec![(i % 251) as u8; 512])),
                ]),
            };
            let key = row.key();
            let iid = lineage.table(&table).of(&EntityId::Binary(key.clone()));
            let mut doc = cells::cells(&row).unwrap();
            doc.insert(ID.to_owned(), Value::Binary(key));
            doc.insert(
                rtdb_format::SystemColumn::WrittenBasis.name().to_owned(),
                Value::Binary(Basis::new(db_id, 2).to_bytes().to_vec()),
            );
            if i == 0 {
                for (k, v) in &doc {
                    persisted_fields.insert(k.clone(), v.logical_type());
                }
            }
            let ev = StoredEvent {
                admission: None,
                position: Some(EventPosition { transaction: TxId(2), ordinal: i as u64 }),
                origin: None,
                commit_position: 2,
                entity_key: None,
                iid,
                system_from: Timestamp(20),
                valid_time: rtdb_value::time::Interval::ALL,
                operation: StoredOperation::Put(doc),
                recency: None,
            };
            let ver = VersionId { iid: iid.0, system_from: 20, version: 2, ordinal: i as u64 };
            let img = Image { row, version: ver };
            signed(&target, (2, 20), &img, Sign::Plus, &[(i64::MIN, i64::MAX)], true, &mut section_entries);
            all_events.push(ev);
        }
        all_events.sort_by_key(|e| e.iid);

        let mut page_batches = Vec::with_capacity(TOTAL_PAGES);
        for chunk in all_events.chunks(ROWS_PER_PAGE) {
            page_batches.push(build_event_batch(chunk, Some(persisted_fields.clone()), None).unwrap());
        }
        assert_eq!(page_batches.len(), TOTAL_PAGES);

        let data_bytes = write_file(&page_batches[0].schema(), &page_batches).unwrap();
        let mut meta_builder = MetadataBuilder::new(false, false, StatsSeed::from_subkey(&[0u8; 32]));
        let leaves: Vec<usize> = page_batches.iter().map(|b| meta_builder.write_leaf(b).unwrap()).collect();
        let mut sub_branches = [None; 4];
        for g in 0..4usize {
            sub_branches[g] = Some(meta_builder.write_iid_branch([
                Some(leaves[g * 4]),
                Some(leaves[g * 4 + 1]),
                Some(leaves[g * 4 + 2]),
                Some(leaves[g * 4 + 3]),
            ]).unwrap());
        }
        meta_builder.write_iid_branch(sub_branches).unwrap();
        let (metadata, _) = meta_builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
        let dir = PageDirectory::capture_bytes_with_zone_maps(&data_bytes, &[0x91; 32], None, &memory).unwrap();
        let (meta_bytes, run_index) = metadata.write_run_index(&dir, Vec::new()).unwrap();

        let section_bytes = Section::new(section_entries).encode();

        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000022/00".parse().unwrap();
        let data_name = PhysicalObjectName { sequence: 10, ..producer };
        let meta_name = PhysicalObjectName { sequence: 11, ..producer };
        let sec_name = PhysicalObjectName { sequence: 12, ..producer };
        let stored_data = store_backend
            .put_unit(&UnitName::new(ObjectKey::new(data_name.to_string()).unwrap()).unwrap(), &ARROW_FILE, data_bytes.into())
            .await
            .unwrap();
        let stored_meta = store_backend
            .put_unit(&UnitName::new(ObjectKey::new(meta_name.to_string()).unwrap()).unwrap(), &rtdb_layout::FIXED, meta_bytes.into())
            .await
            .unwrap();
        let stored_sec = store_backend
            .put_unit(&UnitName::new(ObjectKey::new(sec_name.to_string()).unwrap()).unwrap(), &rtdb_layout::FIXED, section_bytes.into())
            .await
            .unwrap();

        let empty = HeadState::empty(
            SpaceId([9; 32]),
            DbHead::genesis(db_id),
            &store_backend,
            PageCache::new(MemoryBudget::new(2 << 20)),
            TrieConfig::default(),
            lineage.clone(),
        );
        let table_catalog = empty.catalog().table_catalog().with_entries_for([defs_table, table.clone()]).unwrap();
        let registered = empty.catalog().with_allocations_of(&table_catalog).unwrap();
        let cut3 = Cut { basis: Basis::new(db_id, 3), system_time: Timestamp(30) };
        let meta = Arc::new(empty.meta.advance(cut3).unwrap());
        let state = HeadState::from_parts(registered, meta, live, lineage).unwrap();
        let oid = table_catalog.entry(&table).unwrap().oid;

        let descriptor = publication::File {
            data: Some(publication::PhysicalObject {
                name: Some(data_name.history_name().into()),
                sha256: Some(stored_data.sha256.to_vec()),
                length: Some(stored_data.length),
                version: None,
                sealed: sealed_under(stored_data.sealed.map(|s| (s.seal, s.pages))),
            }),
            metadata: Some(publication::PhysicalObject {
                name: Some(meta_name.history_name().into()),
                sha256: Some(stored_meta.sha256.to_vec()),
                length: Some(stored_meta.length),
                version: None,
                sealed: sealed_under(stored_meta.sealed.map(|s| (s.seal, s.pages))),
            }),
            trie_key: Some(TrieKey::l0(Version(2)).unwrap().to_string()),
            run_index: Some(run_index.into()),
            sections: vec![publication::IndexSection {
                identity: Some(sec_key.identity.to_vec()),
                generation: Some(sec_key.generation),
                object: Some(publication::PhysicalObject {
                    name: Some(sec_name.history_name().into()),
                    sha256: Some(stored_sec.sha256.to_vec()),
                    length: Some(stored_sec.length),
                    version: None,
                    sealed: sealed_under(stored_sec.sealed.map(|s| (s.seal, s.pages))),
                }),
            }],
            ..Default::default()
        };
        let publication = Publication {
            table_oid: oid,
            base: Lsn(0),
            inputs: Vec::new(),
            tail: Some((Version(0), Version(2))),
            outputs: vec![ObjectRef { name: data_name.history_name(), digest: stored_data.sha256 }],
            drop_markers_below: None,
            absorbs_erase: None,
            horizon: None,
        };
        let head = CapturedHead::from(
            state
                .step(Version(3), &CatalogEvent::Publish(PublishRecord::new(&publication, vec![descriptor]).unwrap()))
                .unwrap(),
        );

        let us = BTreeSet::from([b"us".to_vec()]);
        let hot_filter = Filter::Compare {
            column: Column::Field("status".into()),
            op: Compare::Eq,
            value: TV::Utf8("hot".into()),
        };

        // 1. LateMaterialize on 256 surviving rows across 16 pages must read <= 16 pages (NOT 256 * 16 = 4,096!).
        let late_q = Query {
            predicate: Predicate {
                table: def.table.clone(),
                places: us.clone(),
                families: BTreeSet::new(),
                valid: ValidSelect::All,
                filter: Some(hot_filter.clone()),
            },
            shape: Shape::Rows {
                project: Projection::Columns(BTreeSet::from(["status".into(), "amount".into(), "notes".into()])),
                order: vec![OrderKey { column: Column::Field("amount".into()), descending: false }],
                limit: 500,
                after: None,
            },
            staged: Staged::default(),
            section_after: None,
        };
        let (late_res, late_stats) = AdapterRows::read_typed_with_index_stats(
            &head,
            &files,
            std::slice::from_ref(&late_q),
            None,
            &ReaderScope::Unrestricted,
            TypedReadOptions { require_audit_proof: false, record_answers: false, prefer_columnar: true, max_page_bytes: None },
            ReadReport::from(true),
        )
        .await
        .unwrap();
        assert_eq!(late_res.work[0].executor, read::Executor::LateMaterialize);
        let Answer::Rows { rows: late_rows, resume: None } = &late_res.answers[0].answer else {
            panic!("expected complete Rows answer");
        };
        assert_eq!(late_rows.len(), 256);
        assert_eq!(late_stats.base_table_rows_fetched, 256);
        assert!(
            late_stats.base_table_page_reads <= (TOTAL_PAGES as u64) * 2
                && late_stats.base_table_page_reads <= TOTAL_PAGES as u64,
            "LateMaterialize must read each persisted page at most once (got {} reads for {} rows across {} pages)",
            late_stats.base_table_page_reads,
            late_stats.base_table_rows_fetched,
            TOTAL_PAGES,
        );
        assert!(late_stats.base_table_page_reads < late_stats.base_table_rows_fetched * TOTAL_PAGES as u64 / 10);

        // 2a. index_exists(require_audit_proof: true) on a >1,500-row table must succeed cleanly
        //     for both matching (past row 1,025) and non-matching predicates and never fail with row-page-unbounded.
        let rare_q = Query {
            predicate: Predicate {
                table: def.table.clone(),
                places: us.clone(),
                families: BTreeSet::new(),
                valid: ValidSelect::All,
                filter: Some(Filter::Compare {
                    column: Column::Field("status".into()),
                    op: Compare::Eq,
                    value: TV::Utf8("rare".into()),
                }),
            },
            shape: Shape::Count,
            staged: Staged::default(),
            section_after: None,
        };
        let (rare_exists, rare_stats) = AdapterRows::index_exists(
            &head, &files, &rare_q, None, &ReaderScope::Unrestricted, true,
        )
        .await
        .unwrap();
        assert!(rare_exists, "index_exists(require_audit_proof: true) must find row 1900 without row-page-unbounded");
        assert!(rare_stats.base_table_page_reads > 0 && rare_stats.base_table_page_reads <= 2);

        let missing_q = Query {
            predicate: Predicate {
                table: def.table.clone(),
                places: us.clone(),
                families: BTreeSet::new(),
                valid: ValidSelect::All,
                filter: Some(Filter::Compare {
                    column: Column::Field("status".into()),
                    op: Compare::Eq,
                    value: TV::Utf8("nonexistent".into()),
                }),
            },
            shape: Shape::Count,
            staged: Staged::default(),
            section_after: None,
        };
        let (missing_exists, _) = AdapterRows::index_exists(
            &head, &files, &missing_q, None, &ReaderScope::Unrestricted, true,
        )
        .await
        .unwrap();
        assert!(!missing_exists, "index_exists(require_audit_proof: true) on absent key must return false cleanly");

        // 2b. Shape::Count with require_audit_proof: true must verify base rows (base_table_page_reads > 0)
        //     and match IndexOnlyCount exactly!
        let count_q = Query {
            predicate: Predicate {
                table: def.table.clone(),
                places: us,
                families: BTreeSet::new(),
                valid: ValidSelect::All,
                filter: Some(hot_filter),
            },
            shape: Shape::Count,
            staged: Staged::default(),
            section_after: None,
        };
        let (idx_count, idx_count_stats) = AdapterRows::read_typed_with_index_stats(
            &head,
            &files,
            std::slice::from_ref(&count_q),
            None,
            &ReaderScope::Unrestricted,
            TypedReadOptions { require_audit_proof: false, record_answers: false, prefer_columnar: false, max_page_bytes: None },
            ReadReport::from(true),
        )
        .await
        .unwrap();
        assert_eq!(idx_count.answers[0].answer, Answer::Count(256));
        assert_eq!(idx_count_stats.base_table_page_reads, 0);

        let (audit_count, audit_count_stats) = AdapterRows::read_typed_with_index_stats(
            &head,
            &files,
            std::slice::from_ref(&count_q),
            None,
            &ReaderScope::Unrestricted,
            TypedReadOptions { require_audit_proof: true, record_answers: false, prefer_columnar: false, max_page_bytes: None },
            ReadReport::from(true),
        )
        .await
        .unwrap();
        assert_eq!(audit_count.answers[0].answer, Answer::Count(256));
        assert!(
            audit_count_stats.base_table_page_reads > 0
                && audit_count_stats.base_table_page_reads <= TOTAL_PAGES as u64,
            "audit-mode Count must verify base pages (got {} reads across {} pages)",
            audit_count_stats.base_table_page_reads,
            TOTAL_PAGES,
        );
    }

    #[tokio::test]
    async fn cached_covering_and_late_materialize_match_uncached_and_audit_and_purge_on_erasure() {
        const TOTAL_PAGES: usize = 4;
        const ROWS_PER_PAGE: usize = 16;
        const TOTAL_ROWS: usize = TOTAL_PAGES * ROWS_PER_PAGE;

        let db_id = [0x78u8; 16];
        let def = TableDef {
            table: TableName::new("app", "orders_cached_parity").unwrap(),
            columns: vec![
                ColumnDef { name: "status".into(), ty: ColumnType::Utf8, nullable: false, backfill: None },
                ColumnDef { name: "amount".into(), ty: ColumnType::Int64, nullable: false, backfill: None },
                ColumnDef { name: "notes".into(), ty: ColumnType::Utf8, nullable: true, backfill: None },
                ColumnDef { name: "fat_blob".into(), ty: ColumnType::Binary, nullable: true, backfill: None },
            ],
            indexes: vec![IndexDef {
                name: "by_status_amount".into(),
                kind: IndexKind::Ordered { columns: vec!["status".into(), "amount".into()] },
            }],
            valid_mode: false.into(),
            expires: false,
            place_by: None,
            domain: None,
        };
        let defined = Defined::fresh(def.clone());
        let table = def.table.table_ref();
        let defs_table = cells::definitions();

        let store_backend = rtdb_unit_store::memory::writer();
        let storage_pool = Arc::new(BufferPool::new(
            Arc::clone(&store_backend),
            64 << 20,
            rtdb_effects::system::monotonic(),
        ));
        let files = DatabaseFiles::from(Arc::clone(&storage_pool));
        let memory = MemoryBudget::new(64 << 20);
        let lineage = rtdb_keys::memory::lineage_keys();

        let proj = typed_projection(&def, &def.indexes[0], &[]).unwrap();
        let sec_key = typed_section_key(&def, "by_status_amount", 0).unwrap();
        let target = IndexTarget::new(table.clone(), 0, proj, &[]);

        let def_key = cells::definition_id(&def.table);
        let def_value = cells::encode_definition(&defined).unwrap();
        let def_value_ty = def_value.logical_type();
        let def_event = StoredEvent {
            admission: None,
            position: Some(EventPosition { transaction: TxId(1), ordinal: 0 }),
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: lineage.table(&defs_table).of(&EntityId::Binary(def_key.clone())),
            system_from: Timestamp(10),
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::Binary(def_key)),
                (cells::DEFINITION_CELL.into(), def_value),
            ])),
            recency: None,
        };
        let def_fields = StructFields::from([
            ("_id".into(), Value::Binary(Vec::new()).logical_type()),
            (cells::DEFINITION_CELL.into(), def_value_ty),
        ]);
        let def_batch = IndexBatch::copy_events(&[def_event], &def_fields, &memory).unwrap();
        let live = LiveIndex::new(None, TrieConfig::default())
            .apply(
                &StagedWrite::new(
                    TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) },
                    None,
                    BTreeMap::from([(defs_table.clone(), TableWrite::new(def_fields, Some(def_batch)))]),
                )
                .unwrap(),
            )
            .unwrap()
            .apply(
                &StagedWrite::new(
                    TransactionKey { tx_id: TxId(3), system_time: Timestamp(30) },
                    Some(TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) }),
                    BTreeMap::new(),
                )
                .unwrap(),
            )
            .unwrap();

        let mut all_events = Vec::with_capacity(TOTAL_ROWS);
        let mut section_entries = Vec::with_capacity(TOTAL_ROWS);
        let mut persisted_fields = StructFields::new();
        for i in 0..TOTAL_ROWS {
            let status = if i % 4 == 0 { "open" } else { "closed" };
            let row = Row {
                id: format!("ord-{i:04}").into_bytes(),
                place: b"us".to_vec(),
                units: BTreeSet::new(),
                valid: ValidTime::ALWAYS,
                expires: None,
                columns: BTreeMap::from([
                    ("status".into(), TV::Utf8(status.into())),
                    ("amount".into(), TV::Int64(i as i64)),
                    ("notes".into(), TV::Utf8(format!("note-{i:04}"))),
                    ("fat_blob".into(), TV::Binary(vec![(i % 251) as u8; 64])),
                ]),
            };
            let key = row.key();
            let iid = lineage.table(&table).of(&EntityId::Binary(key.clone()));
            let mut doc = cells::cells(&row).unwrap();
            doc.insert(ID.to_owned(), Value::Binary(key));
            doc.insert(
                rtdb_format::SystemColumn::WrittenBasis.name().to_owned(),
                Value::Binary(Basis::new(db_id, 2).to_bytes().to_vec()),
            );
            if i == 0 {
                for (k, v) in &doc {
                    persisted_fields.insert(k.clone(), v.logical_type());
                }
            }
            let ev = StoredEvent {
                admission: None,
                position: Some(EventPosition { transaction: TxId(2), ordinal: i as u64 }),
                origin: None,
                commit_position: 2,
                entity_key: None,
                iid,
                system_from: Timestamp(20),
                valid_time: Interval::ALL,
                operation: StoredOperation::Put(doc),
                recency: None,
            };
            let ver = VersionId { iid: iid.0, system_from: 20, version: 2, ordinal: i as u64 };
            let img = Image { row, version: ver };
            signed(&target, (2, 20), &img, Sign::Plus, &[(i64::MIN, i64::MAX)], true, &mut section_entries);
            all_events.push(ev);
        }
        all_events.sort_by_key(|e| e.iid);

        let mut page_batches = Vec::with_capacity(TOTAL_PAGES);
        for chunk in all_events.chunks(ROWS_PER_PAGE) {
            page_batches.push(build_event_batch(chunk, Some(persisted_fields.clone()), None).unwrap());
        }
        let data_bytes = write_file(&page_batches[0].schema(), &page_batches).unwrap();
        let mut meta_builder = MetadataBuilder::new(false, false, StatsSeed::from_subkey(&[0u8; 32]));
        let leaves: Vec<usize> = page_batches.iter().map(|b| meta_builder.write_leaf(b).unwrap()).collect();
        meta_builder
            .write_iid_branch([Some(leaves[0]), Some(leaves[1]), Some(leaves[2]), Some(leaves[3])])
            .unwrap();
        let (metadata, _) = meta_builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
        let dir = PageDirectory::capture_bytes_with_zone_maps(&data_bytes, &[0x92; 32], None, &memory).unwrap();
        let (meta_bytes, run_index) = metadata.write_run_index(&dir, Vec::new()).unwrap();
        let section_bytes = Section::new(section_entries).encode();

        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000034/00".parse().unwrap();
        let data_name = PhysicalObjectName { sequence: 10, ..producer };
        let meta_name = PhysicalObjectName { sequence: 11, ..producer };
        let sec_name = PhysicalObjectName { sequence: 12, ..producer };
        let data_key = ObjectKey::new(data_name.to_string()).unwrap();
        let meta_key = ObjectKey::new(meta_name.to_string()).unwrap();
        let sec_obj_key = ObjectKey::new(sec_name.to_string()).unwrap();
        let stored_data = store_backend
            .put_unit(&UnitName::new(data_key.clone()).unwrap(), &ARROW_FILE, data_bytes.into())
            .await
            .unwrap();
        let stored_meta = store_backend
            .put_unit(&UnitName::new(meta_key.clone()).unwrap(), &rtdb_layout::FIXED, meta_bytes.into())
            .await
            .unwrap();
        let stored_sec = store_backend
            .put_unit(&UnitName::new(sec_obj_key.clone()).unwrap(), &rtdb_layout::FIXED, section_bytes.into())
            .await
            .unwrap();

        let empty = HeadState::empty(
            SpaceId([9; 32]),
            DbHead::genesis(db_id),
            &store_backend,
            PageCache::new(MemoryBudget::new(8 << 20)),
            TrieConfig::default(),
            lineage.clone(),
        );
        let table_catalog = empty.catalog().table_catalog().with_entries_for([defs_table, table.clone()]).unwrap();
        let registered_cat = empty.catalog().with_allocations_of(&table_catalog).unwrap();
        let cut3 = Cut { basis: Basis::new(db_id, 3), system_time: Timestamp(30) };
        let meta = Arc::new(empty.meta.advance(cut3).unwrap());
        let state = HeadState::from_parts(registered_cat, meta, live, lineage).unwrap();
        let oid = table_catalog.entry(&table).unwrap().oid;

        let descriptor = publication::File {
            data: Some(publication::PhysicalObject {
                name: Some(data_name.history_name().into()),
                sha256: Some(stored_data.sha256.to_vec()),
                length: Some(stored_data.length),
                version: None,
                sealed: sealed_under(stored_data.sealed.map(|s| (s.seal, s.pages))),
            }),
            metadata: Some(publication::PhysicalObject {
                name: Some(meta_name.history_name().into()),
                sha256: Some(stored_meta.sha256.to_vec()),
                length: Some(stored_meta.length),
                version: None,
                sealed: sealed_under(stored_meta.sealed.map(|s| (s.seal, s.pages))),
            }),
            trie_key: Some(TrieKey::l0(Version(2)).unwrap().to_string()),
            run_index: Some(run_index.into()),
            sections: vec![publication::IndexSection {
                identity: Some(sec_key.identity.to_vec()),
                generation: Some(sec_key.generation),
                object: Some(publication::PhysicalObject {
                    name: Some(sec_name.history_name().into()),
                    sha256: Some(stored_sec.sha256.to_vec()),
                    length: Some(stored_sec.length),
                    version: None,
                    sealed: sealed_under(stored_sec.sealed.map(|s| (s.seal, s.pages))),
                }),
            }],
            ..Default::default()
        };
        let publication = Publication {
            table_oid: oid,
            base: Lsn(0),
            inputs: Vec::new(),
            tail: Some((Version(0), Version(2))),
            outputs: vec![ObjectRef { name: data_name.history_name(), digest: stored_data.sha256 }],
            drop_markers_below: None,
            absorbs_erase: None,
            horizon: None,
        };
        let head = CapturedHead::from(
            state.step(Version(3), &CatalogEvent::Publish(PublishRecord::new(&publication, vec![descriptor]).unwrap())).unwrap(),
        );

        let us = BTreeSet::from([b"us".to_vec()]);
        let open_filter = Filter::Compare {
            column: Column::Field("status".into()),
            op: Compare::Eq,
            value: TV::Utf8("open".into()),
        };
        let count_q = Query {
            predicate: Predicate {
                table: def.table.clone(),
                places: us.clone(),
                families: BTreeSet::new(),
                valid: ValidSelect::All,
                filter: Some(open_filter),
            },
            shape: Shape::Count,
            staged: Staged::default(),
            section_after: None,
        };
        let project_q = Query {
            predicate: count_q.predicate.clone(),
            shape: Shape::Rows {
                project: Projection::Columns(BTreeSet::from(["status".into(), "amount".into()])),
                order: vec![OrderKey { column: Column::Field("amount".into()), descending: false }],
                limit: 10,
                after: None,
            },
            staged: Staged::default(),
            section_after: None,
        };
        let late_q = Query {
            predicate: count_q.predicate.clone(),
            shape: Shape::Rows {
                project: Projection::Columns(BTreeSet::from(["status".into(), "amount".into(), "notes".into()])),
                order: vec![OrderKey { column: Column::Field("amount".into()), descending: false }],
                limit: 10,
                after: None,
            },
            staged: Staged::default(),
            section_after: None,
        };

        let (ex_warm, st_ex) = AdapterRows::index_exists(&head, &files, &count_q, None, &ReaderScope::Unrestricted, false).await.unwrap();
        assert!(ex_warm);
        assert_eq!(st_ex.base_table_page_reads, 0);
        assert_eq!(storage_pool.budget().section_decodes(), 1);

        let (cnt_warm, _) = AdapterRows::read_typed_with_index_stats(
            &head, &files, std::slice::from_ref(&count_q), None, &ReaderScope::Unrestricted,
            TypedReadOptions { require_audit_proof: false, record_answers: true, prefer_columnar: false, max_page_bytes: None },
            ReadReport::default(),
        ).await.unwrap();
        let (proj_warm, _) = AdapterRows::read_typed_with_index_stats(
            &head, &files, std::slice::from_ref(&project_q), None, &ReaderScope::Unrestricted,
            TypedReadOptions { require_audit_proof: false, record_answers: false, prefer_columnar: true, max_page_bytes: None },
            ReadReport::default(),
        ).await.unwrap();
        let (late_warm, _) = AdapterRows::read_typed_with_index_stats(
            &head, &files, std::slice::from_ref(&late_q), None, &ReaderScope::Unrestricted,
            TypedReadOptions { require_audit_proof: false, record_answers: false, prefer_columnar: true, max_page_bytes: None },
            ReadReport::default(),
        ).await.unwrap();

        let misses_after_warm = storage_pool.budget().misses();
        let sec_decodes_after_warm = storage_pool.budget().section_decodes();
        let page_decodes_after_warm = storage_pool.budget().page_decodes();
        assert_eq!(sec_decodes_after_warm, 1);

        let (ex_repeat, _) = AdapterRows::index_exists(&head, &files, &count_q, None, &ReaderScope::Unrestricted, false).await.unwrap();
        assert_eq!(ex_repeat, ex_warm);
        let (cnt_repeat, _) = AdapterRows::read_typed_with_index_stats(
            &head, &files, std::slice::from_ref(&count_q), None, &ReaderScope::Unrestricted,
            TypedReadOptions { require_audit_proof: false, record_answers: true, prefer_columnar: false, max_page_bytes: None },
            ReadReport::default(),
        ).await.unwrap();
        let (proj_repeat, _) = AdapterRows::read_typed_with_index_stats(
            &head, &files, std::slice::from_ref(&project_q), None, &ReaderScope::Unrestricted,
            TypedReadOptions { require_audit_proof: false, record_answers: false, prefer_columnar: true, max_page_bytes: None },
            ReadReport::default(),
        ).await.unwrap();
        let (late_repeat, _) = AdapterRows::read_typed_with_index_stats(
            &head, &files, std::slice::from_ref(&late_q), None, &ReaderScope::Unrestricted,
            TypedReadOptions { require_audit_proof: false, record_answers: false, prefer_columnar: true, max_page_bytes: None },
            ReadReport::default(),
        ).await.unwrap();
        assert_eq!(storage_pool.budget().section_decodes(), sec_decodes_after_warm);
        assert_eq!(storage_pool.budget().page_decodes(), page_decodes_after_warm);
        assert_eq!(storage_pool.budget().misses(), misses_after_warm);
        assert_eq!(cnt_repeat.answers[0].answer, cnt_warm.answers[0].answer);
        assert_eq!(cnt_repeat.answers[0].section_footprint, cnt_warm.answers[0].section_footprint);
        assert_eq!(cnt_repeat.answers[0].row_erasure, cnt_warm.answers[0].row_erasure);
        assert_eq!(proj_repeat.answers[0].answer, proj_warm.answers[0].answer);
        assert_eq!(proj_repeat.columnar_answers[&0], proj_warm.columnar_answers[&0]);
        assert_eq!(late_repeat.answers[0].answer, late_warm.answers[0].answer);
        assert_eq!(late_repeat.columnar_answers[&0], late_warm.columnar_answers[&0]);

        storage_pool.budget().clear_decoded_cache();
        assert_eq!(storage_pool.budget().decoded_cache_stats().entry_count, 0);
        assert_eq!(storage_pool.budget().decoded_cache_stats().resident_bytes, 0);

        let (cnt_audit, _) = AdapterRows::read_typed_with_index_stats(
            &head, &files, std::slice::from_ref(&count_q), None, &ReaderScope::Unrestricted,
            TypedReadOptions { require_audit_proof: true, record_answers: true, prefer_columnar: false, max_page_bytes: None },
            ReadReport::default(),
        ).await.unwrap();
        assert_eq!(cnt_audit.answers[0].answer, cnt_warm.answers[0].answer);
        assert_eq!(
            cnt_audit.answers[0].section_footprint.as_ref().and_then(|f| f.count_contributor_digest),
            cnt_warm.answers[0].section_footprint.as_ref().and_then(|f| f.count_contributor_digest),
        );

        let (late_audit, _) = AdapterRows::read_typed_with_index_stats(
            &head, &files, std::slice::from_ref(&late_q), None, &ReaderScope::Unrestricted,
            TypedReadOptions { require_audit_proof: true, record_answers: false, prefer_columnar: true, max_page_bytes: None },
            ReadReport::default(),
        ).await.unwrap();
        assert_eq!(late_audit.answers[0].answer, late_warm.answers[0].answer);
        assert_eq!(late_audit.columnar_answers[&0], late_warm.columnar_answers[&0]);

        storage_pool.budget().invalidate_decoded_unit(&sec_obj_key);
        storage_pool.budget().invalidate_decoded_unit(&meta_key);
        storage_pool.budget().invalidate_decoded_unit(&data_key);
        let after_erasure = storage_pool.budget().decoded_cache_stats();
        assert_eq!(after_erasure.entry_count, 0);
        assert_eq!(after_erasure.resident_bytes, 0);
    }

    #[test]
    fn durable_plan_join_order_uses_head_catalog_sketches_and_fails_closed_on_historical_or_dropped_or_temporal() {
        use rtdb_catalog::TableMeta;
        use rtdb_format::hll::Hll;
        use rtdb_typed::{
            algebra::{Disclosure, ValidTime as AlgebraValidTime},
            planning::{
                IndexShape, JoinOrderPlanRequest, JoinOrderStepSpec, JoinOrderTarget,
                PhysicalStrategy, RejectedCandidate, RejectionReason, SelectionBasis,
            },
            query::equijoin::Mode,
        };

        let make_hll = |distinct: u32| -> Vec<u8> {
            let mut hll = Hll::default();
            for i in 0..distinct {
                let h = i.wrapping_mul(2_654_435_761) ^ (i >> 16);
                hll.insert_hash(h as i32);
            }
            hll.into_bytes()
        };
        let make_meta = |rows: i64, k_ndv: u32, k2_ndv: Option<u32>| -> TableMeta {
            let mut hlls = BTreeMap::new();
            hlls.insert("k".into(), make_hll(k_ndv));
            if let Some(d2) = k2_ndv {
                hlls.insert("k2".into(), make_hll(d2));
            }
            TableMeta {
                column_types: Default::default(),
                declared_columns: Default::default(),
                row_count: rows,
                hlls,
                sketches_dropped: None,
                sketched: Default::default(),
            }
        };

        let db_id = [44; 16];
        let store_backend = rtdb_unit_store::memory::writer();
        let lineage = rtdb_keys::memory::lineage_keys();
        let empty = HeadState::empty(
            SpaceId([7; 32]),
            DbHead::genesis(db_id),
            &store_backend,
            PageCache::new(MemoryBudget::new(8 << 20)),
            TrieConfig::default(),
            lineage.clone(),
        );
        let t_orders = TableName::new("app", "orders").unwrap();
        let t_wide = TableName::new("app", "wide").unwrap();
        let t_small = TableName::new("app", "small").unwrap();
        let t_dropped = TableName::new("app", "dropped").unwrap();

        let mut delta = BTreeMap::new();
        delta.insert(t_orders.table_ref(), make_meta(1_000, 1_000, Some(1_000)));
        delta.insert(t_wide.table_ref(), make_meta(5_000, 1_000, None));
        delta.insert(t_small.table_ref(), make_meta(20, 20, None));
        delta.insert(t_dropped.table_ref(), make_meta(500, 100, None));

        let table_catalog = empty
            .catalog()
            .table_catalog()
            .with_entries_for([
                t_orders.table_ref(),
                t_wide.table_ref(),
                t_small.table_ref(),
                t_dropped.table_ref(),
            ])
            .unwrap()
            .fold(&delta)
            .unwrap()
            .with_sketches_dropped(&t_dropped.table_ref(), Version(5), Timestamp(50));
        let catalog = empty.catalog().with_table_catalog(Arc::new(table_catalog)).unwrap();
        let cut5 = Cut { basis: Basis::new(db_id, 5), system_time: Timestamp(50) };
        let meta = Arc::new(empty.meta.advance(cut5).unwrap());
        let live = LiveIndex::new(None, TrieConfig::default());
        let head = CapturedHead::from(
            HeadState::from_parts(catalog, meta, live, lineage).unwrap(),
        );

        let def_of = |table: &TableName, valid_time: bool| {
            Defined::fresh(TableDef {
                table: table.clone(),
                columns: vec![
                    ColumnDef { name: "k".into(), ty: ColumnType::Int64, nullable: false, backfill: None },
                    ColumnDef { name: "k2".into(), ty: ColumnType::Int64, nullable: true, backfill: None },
                ],
                indexes: vec![IndexDef {
                    name: "by_k".into(),
                    kind: IndexKind::Ordered { columns: vec!["k".into()] },
                }],
                valid_mode: valid_time.into(),
                expires: false,
                place_by: None,
                domain: None,
            })
        };
        let defs = BTreeMap::from([
            (t_orders.clone(), def_of(&t_orders, false)),
            (t_wide.clone(), def_of(&t_wide, false)),
            (t_small.clone(), def_of(&t_small, false)),
            (t_dropped.clone(), def_of(&t_dropped, false)),
        ]);

        let step = |base_col: &str, right: &TableName| JoinOrderStepSpec {
            parents: vec![0],
            must_precede_by: Vec::new(),
            commutes: true,
            mode: Mode::Inner,
            unique: false,
            right_disclosure: Disclosure::PUBLIC,
            right_valid_time: AlgebraValidTime::Atemporal,
            staged: false,
            base_key_column: Some(base_col.into()),
            target: JoinOrderTarget::Table {
                table: right.clone(),
                index: "by_k".into(),
                key_columns: vec!["k".into()],
                index_shape: IndexShape::OrderedFullKey,
                filter_column: None,
                has_residual_filter: false,
            },
        };
        let req = JoinOrderPlanRequest {
            base_table: Some(t_orders.clone()),
            base_disclosure: Disclosure::PUBLIC,
            base_valid_time: AlgebraValidTime::Atemporal,
            base_staged: false,
            protected_order_fixed: false,
            allow_cost_alternatives: true,
            steps: vec![step("k", &t_wide), step("k2", &t_small)],
        };

        // 1. Exact head cut uses catalog + HLL sketches and chooses `[1, 0]`.
        let head_plan = plan_join_order_at(&head, 5, Some(&defs), &req, &ReaderScope::PublicOnly).unwrap();
        assert_eq!(head_plan.plan, vec![1, 0]);
        assert_eq!(head_plan.receipt.chosen, PhysicalStrategy::JoinOrderCosted);
        assert_eq!(head_plan.receipt.basis, SelectionBasis::CostEstimated);

        // 2. Flipped step order picks `[0, 1]`.
        let flipped_req = JoinOrderPlanRequest {
            steps: vec![step("k2", &t_small), step("k", &t_wide)],
            ..req.clone()
        };
        let flipped_plan = plan_join_order_at(&head, 5, Some(&defs), &flipped_req, &ReaderScope::PublicOnly).unwrap();
        assert_eq!(flipped_plan.plan, vec![0, 1]);
        assert_eq!(flipped_plan.receipt.chosen, PhysicalStrategy::JoinOrderCosted);

        // 3. Historical cut (`cut = 4 < head = 5`) fails closed with `StatisticsStale`.
        let historical = plan_join_order_at(&head, 4, Some(&defs), &req, &ReaderScope::PublicOnly).unwrap();
        assert_eq!(historical.plan, vec![0, 1]);
        assert_eq!(historical.receipt.chosen, PhysicalStrategy::JoinOrderStatic);
        assert_eq!(
            historical.receipt.rejected,
            vec![RejectedCandidate::new(
                PhysicalStrategy::JoinOrderCosted,
                RejectionReason::StatisticsStale,
            )]
        );

        // 4. Table with dropped sketches fails closed with `StatisticsStale`.
        let dropped_req = JoinOrderPlanRequest {
            steps: vec![step("k", &t_dropped), step("k2", &t_small)],
            ..req.clone()
        };
        let dropped_plan = plan_join_order_at(&head, 5, Some(&defs), &dropped_req, &ReaderScope::PublicOnly).unwrap();
        assert_eq!(dropped_plan.plan, vec![0, 1]);
        assert_eq!(dropped_plan.receipt.chosen, PhysicalStrategy::JoinOrderStatic);
        assert_eq!(
            dropped_plan.receipt.rejected,
            vec![RejectedCandidate::new(
                PhysicalStrategy::JoinOrderCosted,
                RejectionReason::StatisticsStale,
            )]
        );

        // 5. Valid-time table definition fails closed with `ValidTimeIncompatible`.
        let mut temporal_defs = defs.clone();
        temporal_defs.insert(t_small.clone(), def_of(&t_small, true));
        let temporal_plan = plan_join_order_at(&head, 5, Some(&temporal_defs), &req, &ReaderScope::PublicOnly).unwrap();
        assert_eq!(temporal_plan.plan, vec![0, 1]);
        assert_eq!(temporal_plan.receipt.chosen, PhysicalStrategy::JoinOrderStatic);
        assert_eq!(
            temporal_plan.receipt.rejected,
            vec![RejectedCandidate::new(
                PhysicalStrategy::JoinOrderCosted,
                RejectionReason::ValidTimeIncompatible,
            )]
        );

        // 6. Active pre-compaction erasure mask on `t_small` fails closed with `StatisticsStale`
        //    even while `meta.sketches_dropped` is still `None` (`F07-02`).
        let mut active_erasure = rtdb_fold_core::erasure::LineageErasures::default();
        active_erasure.add(&rtdb_fold_core::erasure::ErasedSubjects {
            t_e: Timestamp(50),
            version: 5,
            tables: BTreeMap::from([(t_small.table_ref(), BTreeMap::from([(Iid([7; 16]), u64::MAX)]))]),
            versions: BTreeMap::new(),
        });
        let erased_head = CapturedHead::from(
            head.fold().with_lineage_erasures(Arc::new(active_erasure)),
        );
        let erased_plan = plan_join_order_at(&erased_head, 5, Some(&defs), &req, &ReaderScope::Unrestricted).unwrap();
        assert_eq!(erased_plan.plan, vec![0, 1]);
        assert_eq!(erased_plan.receipt.chosen, PhysicalStrategy::JoinOrderStatic);
        assert_eq!(
            erased_plan.receipt.rejected,
            vec![RejectedCandidate::new(
                PhysicalStrategy::JoinOrderCosted,
                RejectionReason::StatisticsStale,
            )]
        );

        // 7. Untrusted (`PublicOnly`) caller with `Materialized` counts cannot steer costed order,
        //    and invalid materialized counts refuse (`F07-02`).
        let mut mat_req = req.clone();
        mat_req.steps[1].target = JoinOrderTarget::Materialized {
            rows: 5,
            distinct_keys: Some(5),
            max_key_fanout: Some(1),
            index_shape: IndexShape::MaterializedKeyed,
        };
        let untrusted_mat = plan_join_order_at(&head, 5, Some(&defs), &mat_req, &ReaderScope::PublicOnly).unwrap();
        assert_eq!(untrusted_mat.receipt.chosen, PhysicalStrategy::JoinOrderStatic);
        assert_eq!(
            untrusted_mat.receipt.rejected,
            vec![RejectedCandidate::new(
                PhysicalStrategy::JoinOrderCosted,
                RejectionReason::DisallowedByDisclosure,
            )]
        );
        let trusted_mat = plan_join_order_at(&head, 5, Some(&defs), &mat_req, &ReaderScope::Unrestricted).unwrap();
        assert_eq!(trusted_mat.plan, vec![1, 0]);
        assert_eq!(trusted_mat.receipt.chosen, PhysicalStrategy::JoinOrderCosted);

        let mut bad_mat = mat_req.clone();
        bad_mat.steps[1].target = JoinOrderTarget::Materialized {
            rows: 5,
            distinct_keys: Some(9),
            max_key_fanout: Some(1),
            index_shape: IndexShape::MaterializedKeyed,
        };
        assert!(plan_join_order_at(&head, 5, Some(&defs), &bad_mat, &ReaderScope::Unrestricted).is_err());

        // 8. Historical cut over a valid-time table reports `ValidTimeIncompatible`, not `StatisticsStale` (`F07-02`).
        let historical_temporal = plan_join_order_at(&head, 4, Some(&temporal_defs), &req, &ReaderScope::Unrestricted).unwrap();
        assert_eq!(historical_temporal.receipt.chosen, PhysicalStrategy::JoinOrderStatic);
        assert_eq!(
            historical_temporal.receipt.rejected,
            vec![RejectedCandidate::new(
                PhysicalStrategy::JoinOrderCosted,
                RejectionReason::ValidTimeIncompatible,
            )]
        );
    }

    /// Regression test for Iteration 1D:
    /// Flushes 2,500 rows across two interleaved prefixes (`bench/<u1>/0000..0999` and
    /// `bench/<u2>/0000..1499`) into 4 `_iid`-partitioned L0 leaf pages whose `_id` min/max
    /// bounds all overlap, and verifies:
    /// 1. Every single point read (`limit = 1`) succeeds (zero `ROW_PAGE_UNBOUNDED`) on both
    ///    `PrimaryRows` row and columnar paths and decodes at most 1 leaf page (verified via
    ///    `BufferPool::observe_io()` and `budget().page_decodes()`).
    /// 2. Missing point keys are rejected by per-leaf IID membership with 0 leaf page decodes.
    /// 3. Overwritten multi-run point keys decode at most 1 leaf page (newest run settles first).
    /// 4. Forward & reverse `limit = 256` prefix scans over `bench/<u2>/` return all 1,500 rows
    ///    cleanly across cursor pages on both row and columnar paths.
    #[tokio::test]
    async fn flushed_iid_partitioned_table_point_reads_prune_to_one_page_and_prefix_scans_paginate_cleanly() {
        use arrow_array::Array as _;
        use rtdb_fold_persisted::persisted::{KeySeek, RowWindowAllowance, seek_projected_with_zone_map};
        use rtdb_typed::model::ID;
        use rtdb_value::{id::TypedRange, place::row_key};

        const U1_ROWS: usize = 1000;
        const U2_ROWS: usize = 1500;
        const TOTAL_ROWS: usize = U1_ROWS + U2_ROWS;
        const U1_PREFIX: &str = "bench/u1/";
        const U2_PREFIX: &str = "bench/u2/";
        let place = b"default";

        let store_backend = rtdb_unit_store::memory::writer();
        let storage_pool = Arc::new(BufferPool::new(
            Arc::clone(&store_backend),
            64 << 20,
            rtdb_effects::system::monotonic(),
        ));
        let files = DatabaseFiles::from(Arc::clone(&storage_pool));
        let memory = MemoryBudget::new(64 << 20);
        let lineage = rtdb_keys::memory::lineage_keys();
        let db_id = [0x4D; 16];

        let def = TableDef {
            table: TableName::new("app", "bench_records").unwrap(),
            columns: vec![
                ColumnDef { name: "seq".into(), ty: ColumnType::Int64, nullable: false, backfill: None },
                ColumnDef { name: "payload".into(), ty: ColumnType::Utf8, nullable: false, backfill: None },
            ],
            indexes: Vec::new(),
            valid_mode: false.into(),
            expires: false,
            place_by: None,
            domain: None,
        };
        let defined = Defined::fresh(def.clone());
        let table = def.table.table_ref();

        let defs_table = cells::definitions();
        let def_key = cells::definition_id(&def.table);
        let def_value = cells::encode_definition(&defined).unwrap();
        let def_value_ty = def_value.logical_type();
        let def_event = StoredEvent {
            admission: None,
            position: Some(EventPosition { transaction: TxId(1), ordinal: 0 }),
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: lineage.table(&defs_table).of(&EntityId::Binary(def_key.clone())),
            system_from: Timestamp(10),
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::Binary(def_key)),
                (cells::DEFINITION_CELL.into(), def_value),
            ])),
            recency: None,
        };
        let def_fields = StructFields::from([
            ("_id".into(), Value::Binary(Vec::new()).logical_type()),
            (cells::DEFINITION_CELL.into(), def_value_ty),
        ]);
        let def_batch = IndexBatch::copy_events(&[def_event], &def_fields, &memory).unwrap();
        let live = LiveIndex::new(None, TrieConfig::default())
            .apply(
                &StagedWrite::new(
                    TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) },
                    None,
                    BTreeMap::from([(defs_table.clone(), TableWrite::new(def_fields, Some(def_batch)))]),
                )
                .unwrap(),
            )
            .unwrap()
            .apply(
                &StagedWrite::new(
                    TransactionKey { tx_id: TxId(3), system_time: Timestamp(30) },
                    Some(TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) }),
                    BTreeMap::new(),
                )
                .unwrap(),
            )
            .unwrap();

        let mut buckets: [Vec<StoredEvent>; 4] = Default::default();
        let mut persisted_fields = StructFields::new();
        let mut all_ids: Vec<(Vec<u8>, i64, usize)> = Vec::with_capacity(TOTAL_ROWS);
        let mut expected_u2_ids: Vec<Vec<u8>> = Vec::with_capacity(U2_ROWS);

        let mut ordinal = 0u64;
        for (prefix, count, base_seq) in [(U1_PREFIX, U1_ROWS, 0i64), (U2_PREFIX, U2_ROWS, U1_ROWS as i64)] {
            for i in 0..count {
                let id_str = format!("{prefix}{i:04}");
                let id_bytes = id_str.clone().into_bytes();
                let seq = base_seq + i as i64;
                let row = Row {
                    id: id_bytes.clone(),
                    place: place.to_vec(),
                    units: BTreeSet::new(),
                    valid: ValidTime::ALWAYS,
                    expires: None,
                    columns: BTreeMap::from([
                        ("seq".into(), TV::Int64(seq)),
                        ("payload".into(), TV::Utf8(format!("val-{id_str}"))),
                    ]),
                };
                let key = row.key();
                let iid = lineage.table(&table).of(&EntityId::Binary(key.clone()));
                let bucket = iid.bucket(0).unwrap() as usize;
                let mut doc = cells::cells(&row).unwrap();
                doc.insert(ID.to_owned(), Value::Binary(key));
                doc.insert(
                    rtdb_format::SystemColumn::WrittenBasis.name().to_owned(),
                    Value::Binary(Basis::new(db_id, 2).to_bytes().to_vec()),
                );
                if ordinal == 0 {
                    for (k, v) in &doc {
                        persisted_fields.insert(k.clone(), v.logical_type());
                    }
                }
                buckets[bucket].push(StoredEvent {
                    admission: None,
                    position: Some(EventPosition { transaction: TxId(2), ordinal }),
                    origin: None,
                    commit_position: 2,
                    entity_key: None,
                    iid,
                    system_from: Timestamp(20),
                    valid_time: Interval::ALL,
                    operation: StoredOperation::Put(doc),
                    recency: None,
                });
                if prefix == U2_PREFIX {
                    expected_u2_ids.push(id_bytes.clone());
                }
                all_ids.push((id_bytes, seq, bucket));
                ordinal += 1;
            }
        }

        // Verify all 4 IID-partitioned leaf pages are populated and have overlapping `_id` min/max ranges.
        let mut page_batches = Vec::with_capacity(4);
        let mut page_id_bounds = Vec::with_capacity(4);
        for bucket in &mut buckets {
            assert!(bucket.len() > 500 && bucket.len() <= TrieConfig::default().page_limit());
            bucket.sort_by_key(|ev| ev.iid);
            let min_id = bucket
                .iter()
                .filter_map(|ev| match &ev.operation {
                    StoredOperation::Put(m) => match m.get("_id") {
                        Some(Value::Binary(b)) => Some(b.clone()),
                        _ => None,
                    },
                    _ => None,
                })
                .min()
                .unwrap();
            let max_id = bucket
                .iter()
                .filter_map(|ev| match &ev.operation {
                    StoredOperation::Put(m) => match m.get("_id") {
                        Some(Value::Binary(b)) => Some(b.clone()),
                        _ => None,
                    },
                    _ => None,
                })
                .max()
                .unwrap();
            page_id_bounds.push((min_id, max_id));
            page_batches.push(build_event_batch(bucket, Some(persisted_fields.clone()), None).unwrap());
        }
        let sample_u2_key = row_key(place, b"bench/u2/0500");
        for (min_id, max_id) in &page_id_bounds {
            assert!(
                min_id.as_slice() <= sample_u2_key.as_slice() && sample_u2_key.as_slice() <= max_id.as_slice(),
                "every IID-partitioned leaf page must straddle the target prefix keyspace",
            );
        }

        let data_bytes = write_file(&page_batches[0].schema(), &page_batches).unwrap();
        let mut meta_builder = MetadataBuilder::new(false, false, StatsSeed::from_subkey(&[0u8; 32]));
        let leaves: Vec<usize> = page_batches.iter().map(|b| meta_builder.write_leaf(b).unwrap()).collect();
        meta_builder
            .write_iid_branch([Some(leaves[0]), Some(leaves[1]), Some(leaves[2]), Some(leaves[3])])
            .unwrap();
        let (metadata, _) = meta_builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
        let dir = PageDirectory::capture_bytes_with_zone_maps(&data_bytes, &[0xA1; 32], None, &memory).unwrap();
        let (meta_bytes, run_index) = metadata.write_run_index(&dir, Vec::new()).unwrap();

        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000044/00".parse().unwrap();
        let data_name = PhysicalObjectName { sequence: 1, ..producer };
        let meta_name = PhysicalObjectName { sequence: 2, ..producer };
        let stored_data = store_backend
            .put_unit(&UnitName::new(ObjectKey::new(data_name.to_string()).unwrap()).unwrap(), &ARROW_FILE, data_bytes.into())
            .await
            .unwrap();
        let stored_meta = store_backend
            .put_unit(&UnitName::new(ObjectKey::new(meta_name.to_string()).unwrap()).unwrap(), &rtdb_layout::FIXED, meta_bytes.into())
            .await
            .unwrap();

        let empty = HeadState::empty(
            SpaceId([0x4D; 32]),
            DbHead::genesis(db_id),
            &store_backend,
            PageCache::new(rtdb_budget::memory::MemoryBudget::new(8 << 20)),
            TrieConfig::default(),
            lineage.clone(),
        );
        let table_catalog = empty.catalog().table_catalog().with_entries_for([defs_table, table.clone()]).unwrap();
        let registered_cat = empty.catalog().with_allocations_of(&table_catalog).unwrap();
        let cut3 = Cut { basis: Basis::new(db_id, 3), system_time: Timestamp(30) };
        let meta = Arc::new(empty.meta.advance(cut3).unwrap());
        let state = HeadState::from_parts(registered_cat, meta, live, lineage.clone()).unwrap();
        let oid = table_catalog.entry(&table).unwrap().oid;

        let descriptor = publication::File {
            data: Some(publication::PhysicalObject {
                name: Some(data_name.history_name().into()),
                sha256: Some(stored_data.sha256.to_vec()),
                length: Some(stored_data.length),
                version: None,
                sealed: sealed_under(stored_data.sealed.map(|s| (s.seal, s.pages))),
            }),
            metadata: Some(publication::PhysicalObject {
                name: Some(meta_name.history_name().into()),
                sha256: Some(stored_meta.sha256.to_vec()),
                length: Some(stored_meta.length),
                version: None,
                sealed: sealed_under(stored_meta.sealed.map(|s| (s.seal, s.pages))),
            }),
            trie_key: Some(TrieKey::l0(Version(2)).unwrap().to_string()),
            run_index: Some(run_index.into()),
            ..Default::default()
        };
        let publication = Publication {
            table_oid: oid,
            base: Lsn(0),
            inputs: Vec::new(),
            tail: Some((Version(0), Version(2))),
            outputs: vec![ObjectRef { name: data_name.history_name(), digest: stored_data.sha256 }],
            drop_markers_below: None,
            absorbs_erase: None,
            horizon: None,
        };
        let head = CapturedHead::from(
            state
                .step(Version(3), &CatalogEvent::Publish(PublishRecord::new(&publication, vec![descriptor]).unwrap()))
                .unwrap(),
        );

        let place_set = BTreeSet::from([place.to_vec()]);
        let make_point_query = |id_bytes: &[u8]| Query {
            predicate: Predicate {
                table: def.table.clone(),
                places: place_set.clone(),
                families: BTreeSet::new(),
                valid: ValidSelect::All,
                filter: Some(Filter::Compare {
                    column: Column::Id,
                    op: Compare::Eq,
                    value: TV::Id(id_bytes.to_vec()),
                }),
            },
            shape: Shape::PrimaryRows { project: Projection::All, limit: 1, after: None },
            staged: Staged::default(),
            section_after: None,
        };

        // 1a. Cold point reads across all 4 IID buckets (both row and columnar paths + direct seek):
        //     each point read decodes AT MOST 1 leaf page (exact 1 on cold cache, O(1) I/O!).
        let mut seen_buckets = [0usize; 4];
        for (id_bytes, expected_seq, bucket) in all_ids.iter().step_by(53) {
            seen_buckets[*bucket] += 1;
            let q = make_point_query(id_bytes);
            for prefer_columnar in [false, true] {
                storage_pool.budget().clear_decoded_cache();
                let (observed_pool, io) = storage_pool.observe_io();
                let observed_files = DatabaseFiles::from(observed_pool);
                let decodes_before = storage_pool.budget().page_decodes();
                let (res, _) = AdapterRows::read_typed_with_index_stats(
                    &head,
                    &observed_files,
                    std::slice::from_ref(&q),
                    None,
                    &ReaderScope::Unrestricted,
                    TypedReadOptions {
                        require_audit_proof: false,
                        record_answers: false,
                        prefer_columnar,
                        max_page_bytes: None,
                    },
                    ReadReport::default(),
                )
                .await
                .unwrap();
                let decodes_delta = storage_pool.budget().page_decodes() - decodes_before;
                assert_eq!(io.page_decodes(), 1, "point read must decode exactly 1 leaf page via observe_io()");
                assert_eq!(decodes_delta, 1, "point read must decode exactly 1 leaf page via CacheBudget");
                if prefer_columnar {
                    let batch = &res.columnar_answers[&0].batch;
                    assert_eq!(batch.num_rows(), 1);
                    let seq_col = batch
                        .column_by_name("seq")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<arrow_array::Int64Array>()
                        .unwrap();
                    assert_eq!(seq_col.value(0), *expected_seq);
                } else {
                    let Answer::Rows { rows, .. } = &res.answers[0].answer else { panic!("expected Rows") };
                    assert_eq!(rows.len(), 1);
                    assert_eq!(rows[0].0.id, *id_bytes);
                    assert_eq!(rows[0].0.columns.get("seq"), Some(&TV::Int64(*expected_seq)));
                }
            }

            // Direct `rtdb_fold_persisted::persisted::seek_projected_with_zone_map` check with `RowWindowAllowance`.
            storage_pool.budget().clear_decoded_cache();
            let (observed_pool, io) = storage_pool.observe_io();
            let key = row_key(place, id_bytes);
            let mut hi = key.clone();
            hi.push(0);
            let range = TypedRange::between(&EntityId::Binary(key), Some(&EntityId::Binary(hi))).unwrap();
            let seek = KeySeek { range: &range, reverse: false, wanted: Some(1) };
            let mut allowance = RowWindowAllowance::new(NonZeroUsize::MIN);
            let mut admission = files.read_budget().unwrap();
            let sought = seek_projected_with_zone_map(
                head.fold(),
                &observed_pool,
                &table,
                head.cut(),
                &[seek],
                ValidSelect::All,
                head.cut().system_time,
                &|events| !events.is_empty(),
                Some(&mut allowance),
                &mut admission.0,
                None,
                None,
                |_| Ok(Some(())),
                |_| 0,
            )
            .await
            .unwrap();
            assert_eq!(sought.entries[0].len(), 1);
            assert_eq!(sought.work.pages, 1);
            assert_eq!(io.page_decodes(), 1);
        }
        assert!(seen_buckets.iter().all(|&n| n > 0), "sampled point reads must cover all 4 leaf pages");

        // 1b. EVERY SINGLE ONE of the 2,500 point reads succeeds with zero ROW_PAGE_UNBOUNDED and exact values!
        storage_pool.budget().clear_decoded_cache();
        let (observed_pool, io) = storage_pool.observe_io();
        let observed_files = DatabaseFiles::from(observed_pool);
        for (id_bytes, expected_seq, _) in &all_ids {
            let q = make_point_query(id_bytes);
            let (res, _) = AdapterRows::read_typed_with_index_stats(
                &head,
                &observed_files,
                std::slice::from_ref(&q),
                None,
                &ReaderScope::Unrestricted,
                TypedReadOptions {
                    require_audit_proof: false,
                    record_answers: false,
                    prefer_columnar: false,
                    max_page_bytes: None,
                },
                ReadReport::default(),
            )
            .await
            .unwrap();
            let Answer::Rows { rows, .. } = &res.answers[0].answer else { panic!("expected Rows") };
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].0.id, *id_bytes);
            assert_eq!(rows[0].0.columns.get("seq"), Some(&TV::Int64(*expected_seq)));
        }
        assert!(io.page_decodes() <= 4, "all 2,500 point reads combined must decode at most the 4 leaf pages once (got {})", io.page_decodes());

        // 2. Missing point keys are rejected by per-leaf IID membership with 0 leaf page decodes!
        storage_pool.budget().clear_decoded_cache();
        let (observed_pool, io) = storage_pool.observe_io();
        let observed_files = DatabaseFiles::from(observed_pool);
        let decodes_before_miss = storage_pool.budget().page_decodes();
        for i in 0..100usize {
            let missing_id = format!("bench/u2/missing-{i:04}").into_bytes();
            let q = make_point_query(&missing_id);
            for prefer_columnar in [false, true] {
                let (res, _) = AdapterRows::read_typed_with_index_stats(
                    &head,
                    &observed_files,
                    std::slice::from_ref(&q),
                    None,
                    &ReaderScope::Unrestricted,
                    TypedReadOptions {
                        require_audit_proof: false,
                        record_answers: false,
                        prefer_columnar,
                        max_page_bytes: None,
                    },
                    ReadReport::default(),
                )
                .await
                .unwrap();
                if prefer_columnar {
                    assert_eq!(res.columnar_answers[&0].batch.num_rows(), 0);
                } else {
                    let Answer::Rows { rows, .. } = &res.answers[0].answer else { panic!("expected Rows") };
                    assert!(rows.is_empty());
                }
            }
        }
        assert_eq!(io.page_decodes(), 0, "missing point keys must decode 0 leaf pages");
        assert_eq!(storage_pool.budget().page_decodes(), decodes_before_miss);

        // 3. Forward & reverse `limit = 256` prefix scans over `bench/u2/` return all 1,500 rows cleanly across pages!
        let u2_filter = Filter::Prefix {
            column: Column::Id,
            prefix: TV::Binary(U2_PREFIX.as_bytes().to_vec()),
        };
        for prefer_columnar in [false, true] {
            for descending in [false, true] {
                let mut collected_ids: Vec<Vec<u8>> = Vec::with_capacity(U2_ROWS);
                let mut after = None;
                let mut pages_seen = 0usize;
                loop {
                    let shape = if !descending && prefer_columnar {
                        Shape::PrimaryRows { project: Projection::All, limit: 256, after: after.clone() }
                    } else {
                        Shape::Rows {
                            project: Projection::All,
                            order: vec![OrderKey { column: Column::Id, descending }],
                            limit: 256,
                            after: after.clone(),
                        }
                    };
                    let q = Query {
                        predicate: Predicate {
                            table: def.table.clone(),
                            places: place_set.clone(),
                            families: BTreeSet::new(),
                            valid: ValidSelect::All,
                            filter: Some(u2_filter.clone()),
                        },
                        shape,
                        staged: Staged::default(),
                        section_after: None,
                    };
                    let (res, _) = AdapterRows::read_typed_with_index_stats(
                        &head,
                        &files,
                        std::slice::from_ref(&q),
                        None,
                        &ReaderScope::Unrestricted,
                        TypedReadOptions {
                            require_audit_proof: false,
                            record_answers: false,
                            prefer_columnar,
                            max_page_bytes: None,
                        },
                        ReadReport::default(),
                    )
                    .await
                    .unwrap();
                    pages_seen += 1;
                    let next_resume = if prefer_columnar {
                        let col_rows = &res.columnar_answers[&0];
                        let ids = col_rows
                            .batch
                            .column_by_name(ID)
                            .unwrap()
                            .as_any()
                            .downcast_ref::<arrow_array::BinaryArray>()
                            .unwrap();
                        for r in 0..ids.len() {
                            collected_ids.push(ids.value(r).to_vec());
                        }
                        col_rows.resume.clone()
                    } else {
                        let Answer::Rows { rows, resume } = &res.answers[0].answer else { panic!("expected Rows") };
                        for (row, _) in rows {
                            collected_ids.push(row.id.clone());
                        }
                        resume.clone()
                    };
                    match next_resume {
                        Some(cursor) => after = Some(cursor),
                        None => break,
                    }
                    assert!(pages_seen <= 16, "prefix scan pagination must terminate cleanly");
                }
                let mut expected = expected_u2_ids.clone();
                if descending {
                    expected.reverse();
                }
                assert_eq!(pages_seen, 6, "1,500 rows at limit=256 must paginate in 6 pages");
                assert_eq!(
                    collected_ids, expected,
                    "prefix scan mismatch (prefer_columnar={prefer_columnar}, descending={descending})",
                );
            }
        }

        // 4. Multi-run overwrite: publishing a newer L0 run overwriting a key resolves with at most 1 leaf page decode!
        let overwritten_id = b"bench/u2/0777".to_vec();
        let overwritten_row = Row {
            id: overwritten_id.clone(),
            place: place.to_vec(),
            units: BTreeSet::new(),
            valid: ValidTime::ALWAYS,
            expires: None,
            columns: BTreeMap::from([
                ("seq".into(), TV::Int64(99_999)),
                ("payload".into(), TV::Utf8("overwritten-v2".into())),
            ]),
        };
        let ow_key = overwritten_row.key();
        let ow_iid = lineage.table(&table).of(&EntityId::Binary(ow_key.clone()));
        let mut ow_doc = cells::cells(&overwritten_row).unwrap();
        ow_doc.insert(ID.to_owned(), Value::Binary(ow_key));
        ow_doc.insert(
            rtdb_format::SystemColumn::WrittenBasis.name().to_owned(),
            Value::Binary(Basis::new(db_id, 4).to_bytes().to_vec()),
        );
        let ow_ev = StoredEvent {
            admission: None,
            position: Some(EventPosition { transaction: TxId(4), ordinal: 0 }),
            origin: None,
            commit_position: 4,
            entity_key: None,
            iid: ow_iid,
            system_from: Timestamp(40),
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(ow_doc),
            recency: None,
        };
        let ow_batch = build_event_batch(&[ow_ev], Some(persisted_fields), None).unwrap();
        let ow_data = write_file(&ow_batch.schema(), &[ow_batch.clone()]).unwrap();
        let mut ow_meta_builder = MetadataBuilder::new(false, false, StatsSeed::from_subkey(&[0u8; 32]));
        ow_meta_builder.write_leaf(&ow_batch).unwrap();
        let (ow_metadata, _) = ow_meta_builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
        let ow_dir = PageDirectory::capture_bytes_with_zone_maps(&ow_data, &[0xB2; 32], None, &memory).unwrap();
        let (ow_meta_bytes, ow_run_index) = ow_metadata.write_run_index(&ow_dir, Vec::new()).unwrap();
        let ow_data_name = PhysicalObjectName { sequence: 3, ..producer };
        let ow_meta_name = PhysicalObjectName { sequence: 4, ..producer };
        let stored_ow_data = store_backend
            .put_unit(&UnitName::new(ObjectKey::new(ow_data_name.to_string()).unwrap()).unwrap(), &ARROW_FILE, ow_data.into())
            .await
            .unwrap();
        let stored_ow_meta = store_backend
            .put_unit(&UnitName::new(ObjectKey::new(ow_meta_name.to_string()).unwrap()).unwrap(), &rtdb_layout::FIXED, ow_meta_bytes.into())
            .await
            .unwrap();
        let ow_descriptor = publication::File {
            data: Some(publication::PhysicalObject {
                name: Some(ow_data_name.history_name().into()),
                sha256: Some(stored_ow_data.sha256.to_vec()),
                length: Some(stored_ow_data.length),
                version: None,
                sealed: sealed_under(stored_ow_data.sealed.map(|s| (s.seal, s.pages))),
            }),
            metadata: Some(publication::PhysicalObject {
                name: Some(ow_meta_name.history_name().into()),
                sha256: Some(stored_ow_meta.sha256.to_vec()),
                length: Some(stored_ow_meta.length),
                version: None,
                sealed: sealed_under(stored_ow_meta.sealed.map(|s| (s.seal, s.pages))),
            }),
            trie_key: Some(TrieKey::l0(Version(4)).unwrap().to_string()),
            run_index: Some(ow_run_index.into()),
            ..Default::default()
        };
        let ow_pub = Publication {
            table_oid: oid,
            base: Lsn(3),
            inputs: Vec::new(),
            tail: Some((Version(2), Version(4))),
            outputs: vec![ObjectRef { name: ow_data_name.history_name(), digest: stored_ow_data.sha256 }],
            drop_markers_below: None,
            absorbs_erase: None,
            horizon: None,
        };
        let cut5 = Cut { basis: Basis::new(db_id, 5), system_time: Timestamp(50) };
        let head2_state = head
            .fold()
            .step(Version(5), &CatalogEvent::Publish(PublishRecord::new(&ow_pub, vec![ow_descriptor]).unwrap()))
            .unwrap();
        let head2_meta = Arc::new(head2_state.meta.advance(cut5).unwrap());
        let head2_live = head2_state
            .snapshot()
            .live()
            .clone()
            .apply(
                &StagedWrite::new(
                    TransactionKey { tx_id: TxId(5), system_time: Timestamp(50) },
                    Some(TransactionKey { tx_id: TxId(3), system_time: Timestamp(30) }),
                    BTreeMap::new(),
                )
                .unwrap(),
            )
            .unwrap();
        let head2 = CapturedHead::from(
            HeadState::from_parts(
                head2_state.catalog().as_ref().clone(),
                head2_meta,
                head2_live,
                lineage,
            )
            .unwrap(),
        );

        storage_pool.budget().clear_decoded_cache();
        let (observed_pool, io) = storage_pool.observe_io();
        let observed_files = DatabaseFiles::from(observed_pool);
        let q_ow = make_point_query(&overwritten_id);
        let (res, _) = AdapterRows::read_typed_with_index_stats(
            &head2,
            &observed_files,
            std::slice::from_ref(&q_ow),
            None,
            &ReaderScope::Unrestricted,
            TypedReadOptions {
                require_audit_proof: false,
                record_answers: false,
                prefer_columnar: false,
                max_page_bytes: None,
            },
            ReadReport::default(),
        )
        .await
        .unwrap();
        let Answer::Rows { rows, .. } = &res.answers[0].answer else { panic!("expected Rows") };
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0.columns.get("seq"), Some(&TV::Int64(99_999)));
        assert_eq!(io.page_decodes(), 1, "overwritten point read must settle on newest L0 run with 1 leaf decode");

        // Unmodified key only in Run 0 skips Run 1 via membership and decodes 1 leaf page in Run 0.
        storage_pool.budget().clear_decoded_cache();
        let (observed_pool, io) = storage_pool.observe_io();
        let observed_files = DatabaseFiles::from(observed_pool);
        let q_old = make_point_query(b"bench/u1/0123");
        let (res, _) = AdapterRows::read_typed_with_index_stats(
            &head2,
            &observed_files,
            std::slice::from_ref(&q_old),
            None,
            &ReaderScope::Unrestricted,
            TypedReadOptions {
                require_audit_proof: false,
                record_answers: false,
                prefer_columnar: false,
                max_page_bytes: None,
            },
            ReadReport::default(),
        )
        .await
        .unwrap();
        let Answer::Rows { rows, .. } = &res.answers[0].answer else { panic!("expected Rows") };
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0.columns.get("seq"), Some(&TV::Int64(123)));
        assert_eq!(io.page_decodes(), 1, "unmodified key must skip newer run via membership and decode 1 leaf page");

        // 5. Bounded persisted-scan protection still refuses with `ROW_PAGE_UNBOUNDED` when a shared
        //    `RowWindowAllowance` is exhausted across IID-partitioned leaf pages.
        let prefix_lo = row_key(place, U2_PREFIX.as_bytes());
        let prefix_hi = rtdb_value::index_key::successor(&prefix_lo);
        let prefix_range = TypedRange::between(&EntityId::Binary(prefix_lo), Some(&EntityId::Binary(prefix_hi))).unwrap();
        let prefix_seek = KeySeek { range: &prefix_range, reverse: false, wanted: Some(1) };
        let mut bounded = RowWindowAllowance::new(NonZeroUsize::MIN);
        let mut admission = files.read_budget().unwrap();
        let mut refused = None;
        for _ in 0..8 {
            match seek_projected_with_zone_map(
                head.fold(),
                &storage_pool,
                &table,
                head.cut(),
                &[prefix_seek],
                ValidSelect::All,
                head.cut().system_time,
                &|events| !events.is_empty(),
                Some(&mut bounded),
                &mut admission.0,
                None,
                None,
                |_| Ok(Some(())),
                |_| 0,
            )
            .await
            {
                Ok(_) => {}
                Err(err) => {
                    refused = Some(err);
                    break;
                }
            }
        }
        assert_eq!(
            refused.expect("exhausting persisted row allowance must refuse").code,
            rtdb_value::errors::ROW_PAGE_UNBOUNDED,
        );
    }

    #[tokio::test]
    async fn post_flush_warm_point_reads_and_point_directory_hit_cache_with_zero_transfers() {
        use rtdb_fold_persisted::persisted::{ObjectKey, read_point_directory};

        let memory = MemoryBudget::new(64 << 20);
        let db_id = [0x44u8; 16];
        let lineage = rtdb_keys::memory::lineage_keys();
        let store_backend = rtdb_unit_store::memory::writer();
        let storage_pool = Arc::new(BufferPool::new(
            Arc::clone(&store_backend),
            16 << 20,
            rtdb_effects::system::monotonic(),
        ));

        let def = TableDef {
            table: TableName::new("app", "items").unwrap(),
            columns: vec![
                ColumnDef { name: "name".into(), ty: ColumnType::Utf8, nullable: false, backfill: None },
                ColumnDef { name: "score".into(), ty: ColumnType::Int64, nullable: false, backfill: None },
            ],
            indexes: vec![],
            valid_mode: false.into(),
            expires: false,
            place_by: None,
            domain: None,
        };
        let defined = Defined::fresh(def.clone());
        let table = def.table.table_ref();
        let defs_table = cells::definitions();
        let def_key = cells::definition_id(&def.table);
        let def_value = cells::encode_definition(&defined).unwrap();
        let def_value_ty = def_value.logical_type();
        let def_iid = lineage.table(&defs_table).of(&EntityId::Binary(def_key.clone()));
        let def_fields = StructFields::from([
            ("_id".into(), Value::Binary(Vec::new()).logical_type()),
            (cells::DEFINITION_CELL.into(), def_value_ty),
        ]);
        let def_event = StoredEvent {
            admission: None,
            position: Some(EventPosition { transaction: TxId(1), ordinal: 0 }),
            origin: None,
            commit_position: 1,
            entity_key: None,
            iid: def_iid,
            system_from: Timestamp(10),
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::Binary(def_key)),
                (cells::DEFINITION_CELL.into(), def_value),
            ])),
            recency: None,
        };
        let def_batch = build_event_batch(&[def_event], Some(def_fields), None).unwrap();
        let def_data_bytes = write_file(&def_batch.schema(), std::slice::from_ref(&def_batch)).unwrap();
        let mut def_meta_builder = MetadataBuilder::new(false, false, StatsSeed::from_subkey(&[1u8; 32]));
        def_meta_builder.write_leaf(&def_batch).unwrap();
        let (def_meta, _) = def_meta_builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
        let def_dir = PageDirectory::capture_bytes_with_zone_maps(&def_data_bytes, &[0x41; 32], None, &memory).unwrap();
        let (def_meta_bytes, def_run_index) = def_meta.write_run_index(&def_dir, Vec::new()).unwrap();

        let mut item_events = Vec::with_capacity(64);
        let mut item_fields = StructFields::new();
        for i in 0..64usize {
            let row = Row {
                id: format!("k-{i:04}").into_bytes(),
                place: b"p".to_vec(),
                units: BTreeSet::new(),
                valid: ValidTime::ALWAYS,
                expires: None,
                columns: BTreeMap::from([
                    ("name".into(), TV::Utf8(format!("item-{i:04}"))),
                    ("score".into(), TV::Int64(i as i64)),
                ]),
            };
            let key = row.key();
            let iid = lineage.table(&table).of(&EntityId::Binary(key.clone()));
            let mut doc = cells::cells(&row).unwrap();
            doc.insert(ID.to_owned(), Value::Binary(key));
            doc.insert(
                rtdb_format::SystemColumn::WrittenBasis.name().to_owned(),
                Value::Binary(Basis::new(db_id, 2).to_bytes().to_vec()),
            );
            if i == 0 {
                for (k, v) in &doc {
                    item_fields.insert(k.clone(), v.logical_type());
                }
            }
            item_events.push(StoredEvent {
                admission: None,
                position: Some(EventPosition { transaction: TxId(2), ordinal: i as u64 }),
                origin: None,
                commit_position: 2,
                entity_key: None,
                iid,
                system_from: Timestamp(20),
                valid_time: Interval::ALL,
                operation: StoredOperation::Put(doc),
                recency: None,
            });
        }
        item_events.sort_by_key(|e| e.iid);
        let mut buckets: [Vec<StoredEvent>; 4] = Default::default();
        for ev in item_events {
            buckets[(ev.iid.0[0] >> 6) as usize].push(ev);
        }
        let mut item_batches = Vec::new();
        let mut branch_children: [Option<usize>; 4] = [None; 4];
        let mut item_meta_builder = MetadataBuilder::new(false, false, StatsSeed::from_subkey(&[2u8; 32]));
        for (slot, bucket) in buckets.into_iter().enumerate() {
            if !bucket.is_empty() {
                let batch = build_event_batch(&bucket, Some(item_fields.clone()), None).unwrap();
                let leaf = item_meta_builder.write_leaf(&batch).unwrap();
                branch_children[slot] = Some(leaf);
                item_batches.push(batch);
            }
        }
        let item_data_bytes = write_file(&item_batches[0].schema(), &item_batches).unwrap();
        item_meta_builder.write_iid_branch(branch_children).unwrap();
        let (item_meta, _) = item_meta_builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
        let item_dir = PageDirectory::capture_bytes_with_zone_maps(&item_data_bytes, &[0x42; 32], None, &memory).unwrap();
        let (item_meta_bytes, item_run_index) = item_meta.write_run_index(&item_dir, Vec::new()).unwrap();

        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000044/00".parse().unwrap();
        let def_data_name = PhysicalObjectName { sequence: 1, ..producer };
        let def_meta_name = PhysicalObjectName { sequence: 2, ..producer };
        let item_data_name = PhysicalObjectName { sequence: 3, ..producer };
        let item_meta_name = PhysicalObjectName { sequence: 4, ..producer };
        let def_data_key = ObjectKey::new(def_data_name.to_string()).unwrap();
        let def_meta_key = ObjectKey::new(def_meta_name.to_string()).unwrap();
        let item_data_key = ObjectKey::new(item_data_name.to_string()).unwrap();
        let item_meta_key = ObjectKey::new(item_meta_name.to_string()).unwrap();

        let stored_def_data = store_backend.put_unit(&UnitName::new(def_data_key).unwrap(), &ARROW_FILE, def_data_bytes.into()).await.unwrap();
        let stored_def_meta = store_backend.put_unit(&UnitName::new(def_meta_key).unwrap(), &rtdb_layout::FIXED, def_meta_bytes.into()).await.unwrap();
        let stored_item_data = store_backend.put_unit(&UnitName::new(item_data_key).unwrap(), &ARROW_FILE, item_data_bytes.into()).await.unwrap();
        let stored_item_meta = store_backend.put_unit(&UnitName::new(item_meta_key.clone()).unwrap(), &rtdb_layout::FIXED, item_meta_bytes.into()).await.unwrap();

        let empty = HeadState::empty(
            SpaceId([0x44; 32]),
            DbHead::genesis(db_id),
            &store_backend,
            PageCache::new(MemoryBudget::new(8 << 20)),
            TrieConfig::default(),
            lineage.clone(),
        );
        let table_catalog = empty.catalog().table_catalog().with_entries_for([defs_table.clone(), table.clone()]).unwrap();
        let registered_cat = empty.catalog().with_allocations_of(&table_catalog).unwrap();
        let cut3 = Cut { basis: Basis::new(db_id, 3), system_time: Timestamp(30) };
        let meta = Arc::new(empty.meta.advance(cut3).unwrap());
        let state = HeadState::from_parts(registered_cat, meta, empty.live().clone(), lineage).unwrap();

        let def_oid = table_catalog.entry(&defs_table).unwrap().oid;
        let item_oid = table_catalog.entry(&table).unwrap().oid;
        let def_descriptor = publication::File {
            data: Some(publication::PhysicalObject {
                name: Some(def_data_name.history_name().into()),
                sha256: Some(stored_def_data.sha256.to_vec()),
                length: Some(stored_def_data.length),
                version: None,
                sealed: sealed_under(stored_def_data.sealed.map(|s| (s.seal, s.pages))),
            }),
            metadata: Some(publication::PhysicalObject {
                name: Some(def_meta_name.history_name().into()),
                sha256: Some(stored_def_meta.sha256.to_vec()),
                length: Some(stored_def_meta.length),
                version: None,
                sealed: sealed_under(stored_def_meta.sealed.map(|s| (s.seal, s.pages))),
            }),
            trie_key: Some(TrieKey::l0(Version(1)).unwrap().to_string()),
            run_index: Some(def_run_index.into()),
            ..Default::default()
        };
        let item_descriptor = publication::File {
            data: Some(publication::PhysicalObject {
                name: Some(item_data_name.history_name().into()),
                sha256: Some(stored_item_data.sha256.to_vec()),
                length: Some(stored_item_data.length),
                version: None,
                sealed: sealed_under(stored_item_data.sealed.map(|s| (s.seal, s.pages))),
            }),
            metadata: Some(publication::PhysicalObject {
                name: Some(item_meta_name.history_name().into()),
                sha256: Some(stored_item_meta.sha256.to_vec()),
                length: Some(stored_item_meta.length),
                version: None,
                sealed: sealed_under(stored_item_meta.sealed.map(|s| (s.seal, s.pages))),
            }),
            trie_key: Some(TrieKey::l0(Version(2)).unwrap().to_string()),
            run_index: Some(item_run_index.into()),
            ..Default::default()
        };
        let def_pub = Publication {
            table_oid: def_oid,
            base: Lsn(0),
            inputs: Vec::new(),
            tail: Some((Version(0), Version(1))),
            outputs: vec![ObjectRef { name: def_data_name.history_name(), digest: stored_def_data.sha256 }],
            drop_markers_below: None,
            absorbs_erase: None,
            horizon: None,
        };
        let item_pub = Publication {
            table_oid: item_oid,
            base: Lsn(0),
            inputs: Vec::new(),
            tail: Some((Version(0), Version(2))),
            outputs: vec![ObjectRef { name: item_data_name.history_name(), digest: stored_item_data.sha256 }],
            drop_markers_below: None,
            absorbs_erase: None,
            horizon: None,
        };
        let state = state.step(
            Version(2),
            &CatalogEvent::Publish(PublishRecord::new(&def_pub, vec![def_descriptor]).unwrap()),
        ).unwrap();
        let head = CapturedHead::from(
            state.step(
                Version(3),
                &CatalogEvent::Publish(PublishRecord::new(&item_pub, vec![item_descriptor]).unwrap()),
            ).unwrap(),
        );
        assert!(!head.fold().snapshot().trie_entries(&defs_table).is_empty(), "sys.definitions must be flushed");
        assert!(!head.fold().snapshot().trie_entries(&table).is_empty(), "app.items must be flushed");

        let point_q = Query {
            predicate: Predicate {
                table: def.table.clone(),
                places: BTreeSet::from([b"p".to_vec()]),
                families: BTreeSet::new(),
                valid: ValidSelect::All,
                filter: Some(Filter::Compare {
                    column: Column::Id,
                    op: Compare::Eq,
                    value: TV::Id(b"k-0017".to_vec()),
                }),
            },
            shape: Shape::PrimaryRows { project: Projection::All, limit: 1, after: None },
            staged: Staged::default(),
            section_after: None,
        };
        let scan_q = Query {
            predicate: Predicate {
                table: def.table.clone(),
                places: BTreeSet::from([b"p".to_vec()]),
                families: BTreeSet::new(),
                valid: ValidSelect::All,
                filter: None,
            },
            shape: Shape::PrimaryRows { project: Projection::All, limit: 16, after: None },
            staged: Staged::default(),
            section_after: None,
        };

        // Cold point read warms flushed sys.definitions memo + keyed metadata + membership + data page.
        let (cold_pool, cold_io) = storage_pool.observe_io();
        let cold = AdapterRows::read_typed_columnar(
            &head, &cold_pool.into(), std::slice::from_ref(&point_q), None, &ReaderScope::Unrestricted, false, ReadReport::default(),
        ).await.unwrap();
        assert!(cold_io.transfers() > 0);
        assert_eq!(cold.columnar_answers[&0].batch.num_rows(), 1);
        assert!(cold.recorded_answers.iter().all(Option::is_none));

        // Warm point read hits TypedDefinitionsMemo + DecodedBatchCache with ZERO backing transfers.
        let (warm_pool, warm_io) = storage_pool.observe_io();
        let warm = AdapterRows::read_typed_columnar(
            &head, &warm_pool.into(), std::slice::from_ref(&point_q), None, &ReaderScope::Unrestricted, false, ReadReport::default(),
        ).await.unwrap();
        assert_eq!(warm_io.transfers(), 0, "post-flush warm point read must perform zero backing object-store transfers");
        assert_eq!(warm_io.page_decodes(), 0);
        assert!(warm_io.decoded_hits() > 0);
        assert_eq!(warm.columnar_answers[&0], cold.columnar_answers[&0]);
        assert!(warm.recorded_answers.iter().all(Option::is_none));

        // Verify `record_answers = false` performs zero HeldAnswers PUTs, while `record_answers = true`
        // produces the exact same columnar batch and seals/persists its HeldAnswers custody record.
        let db_uuid = uuid::Uuid::from_bytes(db_id);
        let held_prefix = ObjectKey::new(rtdb_reclaim_ledger::held_answers::HeldAnswers::prefix(db_uuid)).unwrap();
        let kms: Arc<dyn rtdb_keys::KeyService> = Arc::new(
            rtdb_keys::BucketKeyService::memory(rtdb_keys::StorageDomain::new("read-tokens-test").unwrap(), &rtdb_effects::system::effects())
                .await
                .unwrap(),
        );
        let domain = SpaceId([0x44; 32]);
        let db_keys = rtdb_keys::database_keys::DatabaseKeys::new(Arc::clone(&kms), db_uuid, domain);
        let stored_keys = Arc::new(rtdb_unit_store::crypt::token_keys::StoredTokenKeys::new(
            Arc::clone(&store_backend),
            db_uuid.simple().to_string(),
            domain,
            1,
        ));
        stored_keys.install(&db_keys, 1).await.unwrap();
        let ring: Arc<dyn rtdb_keys::tokens::TokenKeyRing> = Arc::new(
            rtdb_unit_store::crypt::tokens::StoredTokenKeyRing::new(kms, domain, stored_keys),
        );
        let tokens = crate::read_tokens::ReadTokens::new(
            db_uuid, ring, store_backend.ephemeral_custody(), Arc::clone(store_backend.keys().entropy()),
        );
        assert!(store_backend.list(Some(&held_prefix)).await.unwrap().is_empty());

        let (recorded_pool, recorded_io) = storage_pool.observe_io();
        let admission = tokens.admit_answers().await.unwrap();
        let mut recorded = AdapterRows::read_typed_columnar(
            &head, &recorded_pool.into(), std::slice::from_ref(&point_q), None, &ReaderScope::Unrestricted, true, ReadReport::default(),
        ).await.unwrap();
        assert_eq!(recorded_io.transfers(), 0);
        assert_eq!(recorded.columnar_answers[&0], warm.columnar_answers[&0]);
        let answers = std::mem::take(&mut recorded.recorded_answers);
        assert!(recorded.hold_answer(&tokens, answers[0].as_ref().unwrap()).await.is_err());
        recorded.recorded_answers = answers;
        recorded.bind_answers(&tokens, admission, &head).await.unwrap();
        assert!(recorded.confirm_answers(&tokens).await.is_err());
        let recorded_answer = recorded.recorded_answers[0].take().unwrap();
        let sealed = recorded.hold_answer(&tokens, &recorded_answer).await.unwrap();
        recorded.confirm_answers(&tokens).await.unwrap();
        assert!(!sealed.sealed.is_empty());
        assert!(!sealed.recipe.is_empty());
        assert_eq!(store_backend.list(Some(&held_prefix)).await.unwrap().len(), 1);

        // Warm prefix scan populates then hits cache with zero backing transfers and exact rows.
        let (scan_cold_pool, _) = storage_pool.observe_io();
        let scan_cold = AdapterRows::read_typed_columnar(
            &head, &scan_cold_pool.into(), std::slice::from_ref(&scan_q), None, &ReaderScope::Unrestricted, false, ReadReport::default(),
        ).await.unwrap();
        assert_eq!(scan_cold.columnar_answers[&0].batch.num_rows(), 16);
        let (scan_warm_pool, scan_warm_io) = storage_pool.observe_io();
        let scan_warm = AdapterRows::read_typed_columnar(
            &head, &scan_warm_pool.into(), std::slice::from_ref(&scan_q), None, &ReaderScope::Unrestricted, false, ReadReport::default(),
        ).await.unwrap();
        assert_eq!(scan_warm_io.transfers(), 0);
        assert_eq!(scan_warm_io.page_decodes(), 0);
        assert_eq!(scan_warm.columnar_answers[&0], scan_cold.columnar_answers[&0]);

        // Compact PointDirectory lookup caches in DecodedBatchCache with zero transfers on repeat.
        let item_tries = head.fold().snapshot().trie_entries(&table);
        let item_trie = item_tries[0];
        let (pd_cold_pool, pd_cold_io) = storage_pool.observe_io();
        let _ = read_point_directory(&pd_cold_pool, &item_meta_key, Some(item_trie), &memory).await.unwrap().unwrap();
        assert!(pd_cold_io.transfers() > 0);
        let (pd_warm_pool, pd_warm_io) = storage_pool.observe_io();
        let _ = read_point_directory(&pd_warm_pool, &item_meta_key, Some(item_trie), &memory).await.unwrap().unwrap();
        assert_eq!(pd_warm_io.transfers(), 0);
        assert_eq!(pd_warm_io.decoded_hits(), 1);

        // Clearing the decoded cache invalidates flushed sys.definitions memo and decoded pages immediately.
        storage_pool.budget().clear_decoded_cache();
        let (after_clear_pool, after_clear_io) = storage_pool.observe_io();
        let after_clear = AdapterRows::read_typed_columnar(
            &head, &after_clear_pool.into(), std::slice::from_ref(&point_q), None, &ReaderScope::Unrestricted, false, ReadReport::default(),
        ).await.unwrap();
        assert!(after_clear_io.transfers() > 0);
        assert_eq!(after_clear.columnar_answers[&0], cold.columnar_answers[&0]);
    }
}

#[cfg(any(test, feature = "test-support"))]
pub mod engine_equivalence;
