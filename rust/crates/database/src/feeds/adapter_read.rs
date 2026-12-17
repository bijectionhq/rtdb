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
use rtdb_fold_persisted::index::{SectionCoverage as PersistedCoverage, section_coverage};
use rtdb_fold_persisted::persisted::{ProjectedEvent, RowWindowAllowance};
use rtdb_index::{projection::VersionId, ranked_sections::RankedSectionsAtPlace, router::CommittedRouter, section::{ScanDirection, SectionKey}};
use rtdb_typed::{
    filter::Predicate,
    interest::{IndexedSelection, RegistrySnapshot, WitnessInterest},
    model::{Defined, ID, Row, TableName, ValidTime, legal_hold_definition},
    query::Query,
    read::{self, AdapterOrigin, AdapterRow, KeyIndex, LocalRankedSections, OwnerSectionSource, RankedSectionViews, RowRange, RowWindow, SectionSource, QueryWork, StageProgress, TypedAnswer, unknown_table},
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
    pub cut: Cut,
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

impl AdapterRows {
    pub async fn hold_answer(
        &self, tokens: &crate::read_tokens::ReadTokens, answer: &rtdb_typed::recorded_answer::RecordedAnswer,
    ) -> Result<rtdb_typed::recorded_answer::AnswerObservation> {
        tokens.seal_answer(answer).await
    }

    /// Answers `queries` at the head or at `at` using the direct zero-copy Arrow columnar pipeline
    /// for eligible primary row queries (no `EventBatch -> Row -> RecordBatch` double-marshaling).
    pub async fn read_typed_columnar(
        head: &CapturedHead, storage: &DatabaseFiles, queries: &[Query], at: Option<u64>, scope: &ReaderScope,
        record_answers: bool, work: impl Into<read::ReadReport>,
    ) -> Result<Self> {
        read_typed_columnar(head, storage, queries, at, scope, record_answers, work).await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn read_typed_at_columnar(
        head: &CapturedHead, storage: &DatabaseFiles, queries: &[Query], cut: Cut,
        register: rtdb_format::census::CensusRegister, scope: &ReaderScope, record_answers: bool,
        tokens: Option<&crate::read_tokens::ReadTokens>, work: &read::ReadReport,
    ) -> Result<Self> {
        read_typed_at_mode(head, storage, queries, cut, register, scope, record_answers, tokens, work, true).await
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

    pub(crate) fn instant_series_zone_map_query(
        scope: &ReaderScope,
        valid: rtdb_typed::filter::ValidSelect,
        closed_units: Vec<[u8; 32]>,
    ) -> rtdb_format::zone_map::ZoneMapQuery {
        build_instant_series_zone_map_query(scope, valid, closed_units)
    }
}

/// Answers `queries` at the head, or at the applied position `at` within the history window.
pub async fn read_typed(head: &CapturedHead, storage: &DatabaseFiles, queries: &[Query], at: Option<u64>, scope: &ReaderScope, work: impl Into<read::ReadReport>) -> Result<AdapterRows> {
    let cut = crate::ordered_reads::adapter_read_cut(head, storage, at).await?;
    let register = match at {
        Some(position) => head.census_register_at(position).clone(),
        None => head.census_register().clone(),
    };
    read_typed_at(head, storage, queries, cut, register, scope, true, None, &work.into()).await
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
    let rows = read_typed_at_mode_with_stats(
        head, storage, queries, cut, register, scope, true, None, &work.into(), false, Some(&mut stats),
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
    read_typed_at_mode(head, storage, queries, cut, register, scope, record_answers, None, &work.into(), true).await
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
    let rows = read_typed_at_mode_with_stats(
        head, storage, queries, cut, register, scope, record_answers, None, &work.into(), true, Some(&mut stats),
    ).await?;
    Ok((rows, stats))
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

pub(crate) async fn read_typed_at(
    head: &CapturedHead, storage: &DatabaseFiles, queries: &[Query], cut: Cut,
    register: rtdb_format::census::CensusRegister, scope: &ReaderScope, record_answers: bool,
    tokens: Option<&crate::read_tokens::ReadTokens>, work: &read::ReadReport,
) -> Result<AdapterRows> {
    read_typed_at_mode(head, storage, queries, cut, register, scope, record_answers, tokens, work, false).await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn read_typed_at_mode(
    head: &CapturedHead, storage: &DatabaseFiles, queries: &[Query], cut: Cut,
    register: rtdb_format::census::CensusRegister, scope: &ReaderScope, record_answers: bool,
    tokens: Option<&crate::read_tokens::ReadTokens>, work: &read::ReadReport, prefer_columnar: bool,
) -> Result<AdapterRows> {
    read_typed_at_mode_with_stats(
        head, storage, queries, cut, register, scope, record_answers, tokens, work, prefer_columnar, None,
    ).await
}

#[allow(clippy::too_many_arguments)]
async fn read_typed_at_mode_with_stats(
    head: &CapturedHead, storage: &DatabaseFiles, queries: &[Query], cut: Cut,
    register: rtdb_format::census::CensusRegister, scope: &ReaderScope, record_answers: bool,
    tokens: Option<&crate::read_tokens::ReadTokens>, work: &read::ReadReport, prefer_columnar: bool,
    stats_out: Option<&mut rtdb_fold_persisted::persisted::ZoneMapPruningStats>,
) -> Result<AdapterRows> {
    for query in queries {
        if query.is_strict_scan() {
            return Err(Anomaly::from_code(rtdb_typed::errors::INVALID_PREDICATE, "A strict scan requires the certified Data Read path"));
        }
        read::require_primary_ranges(query)?;
    }
    use rtdb_index::read_token::{AnswerReadToken, TokenPayload};
    use rtdb_typed::count_contributors;

    let mut admission = storage.read_budget()?;
    let current_incarnation = head.incarnation_at(head.cut().basis.position());
    let version = cut.basis.version();
    if !queries.is_empty() {
        let evidence = head.owner_read_evidence();
        work.observe_cover(evidence.edep_at(version)?)?;
    }
    let mut redemption = match queries {
        [query @ Query { shape: rtdb_typed::query::Shape::CountContributors(request), .. }] => {
            let tokens = tokens.ok_or_else(AnswerReadToken::invalid)?;
            let observation = tokens.open_count_answer(request, &mut admission).await?;
            head.fold().check_answer_erasure(observation.erasure())?;
            let query = count_contributors::query_at(&observation, query, cut.basis, current_incarnation, scope)?;
            Some(([query], observation, request))
        }
        _ => None,
    };
    let original_queries = queries;
    let queries = redemption.as_ref().map_or(original_queries, |(queries, _, _)| queries.as_slice());
    let names = read::TypedPages::plan(queries).selected_tables();
    let home = names.iter().any(|name| head.row_iids(&name.table_ref()).class().is_home())
        .then(|| head.fold().meta.index().edep_at(version)).flatten();
    work.observe_cover(home)?;
    let (mut source, definitions) = open_typed_sections(head, storage, cut, scope, &names, &mut admission).await?;
    let shared_zm_stats = stats_out.is_some().then(|| {
        Arc::new(std::sync::Mutex::new(rtdb_fold_persisted::persisted::ZoneMapPruningStats::default()))
    });
    source.zone_map_stats = shared_zm_stats.clone();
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

    // Partition eligible primary row queries onto the direct zero-copy Arrow columnar pipeline when requested.
    let mut columnar_answers = BTreeMap::new();
    let (mut result, merged_work) = if !prefer_columnar || redemption.is_some() {
        source.populate_table_zone_maps(queries, &definitions);
        #[allow(unused_mut)]
        let mut result = read::TypedPages::plan(queries).evaluate(
            &mut source, &mut admission, &definitions, cut, scope, erasures, current_incarnation, clock, work,
        ).await?;
        let w = result.work.clone();
        (result, w)
    } else {
        let mut columnar_results: BTreeMap<usize, (TypedAnswer, Option<QueryWork>)> = BTreeMap::new();
        let mut fallback_indices = Vec::new();
        let mut fallback_queries = Vec::new();
        for (index, query) in queries.iter().enumerate() {
            let mut handled = false;
            if let Some(defined) = definitions.get(&query.predicate.table)
                && !query.is_describe()
                && query.check(&defined.def).is_ok()
                && query.predicate.families.is_empty()
                && !query.predicate.has_membership()
            {
                let table = defined.def.table.table_ref();
                let visibility = visibility_at_cut(head, &table, cut.basis);
                let access = scope.for_table(visibility.is_some());
                let can_record = record_answers && RecordedAnswer::can_record(query);
                if access != RowAccess::Hidden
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
                        defined,
                        query,
                        &plan,
                        visibility,
                        access,
                        can_record,
                        &mut admission,
                    ).await?;
                    let returned = columnar.num_rows() as u64;
                    let resume = columnar.resume.clone();
                    let query_work = started.map(|started| QueryWork {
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
                        def: defined.def.clone(),
                        visibility_column: visibility.map(|v| v.column.clone()),
                        uncovered_fields: defined.uncovered_fields.clone(),
                        answer: rtdb_typed::query::Answer::Rows { rows: answer_rows, resume },
                        section_footprint: None,
                        row_erasure: erasure,
                        count_contributors: None,
                    };
                    columnar_answers.insert(index, columnar);
                    columnar_results.insert(index, (answer, query_work));
                    handled = true;
                }
            }
            if !handled {
                fallback_indices.push(index);
                fallback_queries.push(query.clone());
            }
        }
        let mut fallback = if fallback_queries.is_empty() {
            read::ReadResult { answers: Vec::new(), fuse_inputs: BTreeMap::new(), work: Vec::new() }
        } else {
            source.populate_table_zone_maps(&fallback_queries, &definitions);
            read::TypedPages::plan(&fallback_queries).evaluate(
                &mut source, &mut admission, &definitions, cut, scope, erasures, current_incarnation, clock, work,
            ).await?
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
            if let Some((answer, qwork)) = columnar_results.remove(&index) {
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
        if !columnar_answers.is_empty() && work.enabled() {
            read::record_work(work, &merged_work);
        }
        (read::ReadResult { answers, fuse_inputs, work: merged_work.clone() }, merged_work)
    };
    let mut answers = result.answers;
    let fuse_inputs = &mut result.fuse_inputs;

    if let Some(([query], observation, request)) = &redemption {
        let defined = &definitions[&query.predicate.table];
        let answer = &mut answers[0];
        answer.count_contributors = Some(count_contributors::page(
            &source, defined, &mut admission, scope, query, cut, answer, observation, request,
        ).await?);
    }
    let mut recorded_answers = Vec::new();
    let mut fuse_records = BTreeMap::new();
    if record_answers && redemption.is_none() {
        recorded_answers.reserve(queries.len());
        for (index, (query, answer)) in queries.iter().zip(&answers).enumerate() {
            let recorded = RecordedAnswer::record(&source, &mut admission, &definitions, cut, incarnation, scope, query, answer).await?;
            if recorded.is_none() && let Some(inputs) = fuse_inputs.get(&index) {
                let mut records = Vec::with_capacity(inputs.len());
                for (component, input) in query.fuse_queries().expect("fusion inputs have queries").zip(inputs) {
                    records.push(RecordedAnswer::record(&source, &mut admission, &definitions, cut, incarnation, scope, &component, input).await?);
                }
                fuse_records.insert(index, records);
            }
            recorded_answers.push(recorded);
        }
    }
    let mut coverage_publications = Vec::new();
    if queries.iter().any(Query::is_describe) {
        coverage_publications.push((rtdb_writer::cut_evidence::HOME_OWNER, head.state().catalog().at()));
    }
    if let (Some(out), Some(collected)) = (stats_out, shared_zm_stats)
        && let Ok(guard) = collected.lock()
    {
        *out = *guard;
    }
    Ok(AdapterRows {
        cut, incarnation, local_sections: true, custody_edep: work.evidence().cover,
        register, answers, columnar_answers, recorded_answers, fuse_records, frame_digest: None, exact_seal: None, frame: None, audit: None, work: merged_work,
        global_generations: None, read_bindings: Vec::new(), scan: None, coverage_publications,
        memory: Arc::new(admission),
    })
}

fn selection_tables<'p>(predicates: impl Iterator<Item = &'p Predicate>) -> BTreeSet<TableName> {
    predicates.flat_map(Predicate::selected_tables).collect()
}

async fn open_typed_sections<'a>(
    head: &'a CapturedHead, storage: &'a DatabaseFiles, cut: Cut, scope: &'a ReaderScope,
    names: &BTreeSet<TableName>, admission: &mut ReadBudget,
) -> Result<(DurableSections<'a>, BTreeMap<TableName, Defined>)> {
    let visible_table = |name: &TableName| {
        scope.for_table(visibility_at_cut(head, &name.table_ref(), cut.basis).is_some()) != RowAccess::Hidden
    };
    let mut opened: BTreeSet<TableRef> = names.iter().filter(|name| visible_table(name)).map(TableName::table_ref).collect();
    opened.insert(cells::definitions());
    let captured = OrderedRanges::open(head, storage, cut, &opened).await?;
    let definitions = registered(&captured, admission).await?;
    let source = DurableSections {
        head, storage, cut, scope, range: captured, units: None,
        derivation: TypedDerivation { cut_time: cut.system_time, definitions: definitions.clone() },
        owner_window: None,
        table_zone_maps: BTreeMap::new(),
        zone_map_stats: None,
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
    let names = selection_tables(std::iter::once(&query.predicate));
    let (mut source, definitions) =
        open_typed_sections(home, storage, cut, scope, &names, &mut budget).await?;
    if let Some(window) = window {
        let owner_cut = at_owner(owner, cut);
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
        let Some((id, _)) = found.into_iter().next() else { continue };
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
    head: &'a CapturedHead,
    storage: &'a DatabaseFiles,
    cut: Cut,
    scope: &'a ReaderScope,
    range: OrderedRanges<'a>,
    units: Option<OrderedRanges<'a>>,
    derivation: TypedDerivation,
    /// The owners' heads at one pinned cut, for a read of placed tables that is not ranked.
    /// The physical window of a single certified family member owner page.
    owner_window: Option<CellRange>,
    /// Per-table salt-independent `RTDBDIR3` zone-map pruning queries derived from the active read batch.
    table_zone_maps: BTreeMap<TableRef, rtdb_format::zone_map::ZoneMapQuery>,
    /// Optional zone-map pruning counter sink shared across persisted page reads in this request.
    zone_map_stats: Option<Arc<std::sync::Mutex<rtdb_fold_persisted::persisted::ZoneMapPruningStats>>>,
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

    if defined.def.valid_time {
        let valid_range = match predicate.valid {
            ValidSelect::All => None,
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

    async fn owner_sections(&self, key: &SectionKey, range: &KeyRange, budget: &mut ReadBudget) -> Result<Vec<IndexSections>> {
        Ok(vec![self.sections(key, range, &[], budget).await?])
    }
}

impl SectionSource for DurableSections<'_> {
    type RankedSections = LocalRankedSections<IndexSections>;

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
            || meta.restores().iter().any(|restore| restore.at > after.0 && restore.position < through)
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
        if let Some(window) = self.owner_window {
            for group in &mut rows {
                group.retain(|(version, _)| window.contains(Cell::At(Iid(version.iid).cell())));
            }
        }
        Ok(rows)
    }


    async fn primary_rows(&self, def: &Defined, ranges: &[RowRange], limit: NonZeroUsize, budget: &mut ReadBudget) -> Result<RowWindow> {
        let table = def.def.table.table_ref();
        let mut window = RowWindow::new(limit);
        let wanted = limit.get() + 1;
        let visibility = visibility_at_cut(self.head, &table, self.cut.basis);
        let access = self.scope.for_table(visibility.is_some());
        let mut allowance = RowWindowAllowance::new(limit);
        let counts = |events: &[ProjectedEvent<TypedPut>]| events.iter().any(|event| {
            event.put.as_ref().is_some_and(|(row, _)| row.live_at(self.cut.system_time.0))
        });
        let zone_map = self.table_zone_maps.get(&table).filter(|q| !q.is_unrestricted());
        let mut local_stats = rtdb_fold_persisted::persisted::ZoneMapPruningStats::default();
        for range in ranges {
            let Some(remaining) = NonZeroUsize::new(wanted - window.candidates) else { break; };
            let keys = byte_range(range.keys.clone())?;
            let seek = OrderedSeek { range: &keys, reverse: range.reverse, wanted: Some(remaining.get()) };
            let found = if let Some(zone_map) = zone_map {
                let key_seek = rtdb_fold_persisted::persisted::KeySeek {
                    range: seek.range,
                    reverse: seek.reverse,
                    wanted: seek.wanted,
                };
                rtdb_fold_persisted::persisted::seek_projected_with_zone_map(
                    self.head.fold(),
                    self.storage.engine_files(),
                    &table,
                    self.cut,
                    &[key_seek],
                    &counts,
                    Some(&mut allowance),
                    &mut budget.0,
                    Some(zone_map),
                    Some(&mut local_stats),
                    typed_put(def, visibility, access),
                    put_bytes,
                ).await?.entries.into_iter().next().expect("one storage-key range")
            } else {
                self.range.seek_projected(
                    &table, &[seek], &counts, Some(&mut allowance), budget,
                    typed_put(def, visibility, access), put_bytes,
                ).await?.entries.into_iter().next().expect("one storage-key range")
            };
            for (id, events) in found {
                window.candidates += usize::from(counts(&events));
                let EntityId::Binary(key) = &id else { return Err(not_typed(&def.def.table)); };
                window.set_frontier(key.clone());
                visit_row_versions(&self.range, self.cut, self.cut.system_time, def.def.valid_time, events, |version, row| {
                    budget.charge(row.0.charged_bytes() as u64)?;
                    window.push(version, row)
                }).await?;
            }
        }
        self.record_zone_map_stats(local_stats);
        Ok(window)
    }

    async fn sections(&self, key: &SectionKey, range: &KeyRange, routers: &[CommittedRouter], budget: &mut ReadBudget)
        -> Result<IndexSections>
    {
        // The sections of a placed table lie at its owners. A read that is not ranked reads each owner's, kept to the places it
        // owned at the cut, as one set: the typed read merges their runs in the index's own order, and the shard layer
        // orders nothing.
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



    async fn ranked_sections(
        &self, key: &SectionKey, range: &KeyRange, places: &BTreeSet<Vec<u8>>,
        routers: &[CommittedRouter], budget: &mut ReadBudget,
    ) -> Result<LocalRankedSections<IndexSections>> {
        self.sections(key, range, routers, budget).await.map(LocalRankedSections)
    }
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
        head.fold(), storage.engine_files(), &table, cut, &seeks, &|_| true, None, &mut budget.0,
        zone_map, stats, typed_put(def, visibility, access), put_bytes,
    ).await?.entries;
    let mut entries = Vec::with_capacity(found.len());
    for group in found {
        let mut rows = Vec::new();
        for (id, events) in group {
            let EntityId::Binary(_) = id else { return Err(not_typed(&def.def.table)); };
            visit_row_versions(captured, cut, live_at, def.def.valid_time, events, |version, row| {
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

fn put_bytes(put: &TypedPut) -> usize { put.0.charged_bytes() }

/// The typed version slices this captured cut sees, before any query-specific filter or projection.
async fn visit_row_versions(
    captured: &OrderedRanges<'_>, cut: Cut, live_at: Timestamp, valid_time: bool,
    events: Vec<ProjectedEvent<TypedPut>>, mut visit: impl FnMut(VersionId, AdapterRow) -> Result<()>,
) -> Result<()> {
    let own = cut.basis.database_id();
    let erase = events.iter().filter(|event| event.header.op == EventOp::Erase)
        .map(|event| event.header.precedence()).max();
    let mut covered = Vec::new();
    for ProjectedEvent { header, put } in events {
        if erase.is_some_and(|erase| header.precedence() <= erase) { continue; }
        let lo = header.valid_time.lower().0;
        let hi = header.valid_time.upper().0;
        if let Some((mut row, written)) = put
            && row.live_at(live_at.0)
        {
            let mut shown = rtdb_index::derive::uncovered(&covered, lo, hi).into_iter().peekable();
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
                    visit(header.version().into(), (row.clone(), origin))?;
                }
            }
        }
        rtdb_index::derive::cover(&mut covered, lo, hi);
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
    /// One entry per column in `def.columns`: `Some((field, 1-row zero-copy ArrayRef slice))`
    /// for columns needed by projection or filtering, `None` when absent/null/unneeded.
    cells: Vec<Option<(arrow_schema::FieldRef, arrow_array::ArrayRef)>>,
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

fn filter_referenced_columns(filter: &rtdb_typed::filter::Filter, out: &mut BTreeSet<String>) {
    use rtdb_typed::filter::{Column, Filter};
    match filter {
        Filter::Compare { column, .. }
        | Filter::In { column, .. }
        | Filter::Prefix { column, .. }
        | Filter::IsNull(column)
        | Filter::Contains { column, .. } => {
            if let Column::Field(name) = column {
                out.insert(name.clone());
            }
        }
        Filter::Keyset { order, .. } => {
            for key in order {
                if let Column::Field(name) = &key.column {
                    out.insert(name.clone());
                }
            }
        }
        Filter::And(terms) | Filter::Or(terms) => {
            for term in terms {
                filter_referenced_columns(term, out);
            }
        }
        Filter::Not(inner) => filter_referenced_columns(inner, out),
        Filter::PlaceSet { residual, .. } | Filter::PlaceSetUnion { residual, .. } => {
            if let Some(residual) = residual {
                filter_referenced_columns(residual, out);
            }
        }
    }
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
            if let Some((field, array, row)) = event.put_column(&column.name) {
                // Zero-copy 1-row Arrow buffer slice — no BTreeMap or Value allocation.
                let sliced = array.slice(row, 1);
                charged = charged.saturating_add(32);
                cells_vec.push(Some((Arc::clone(field), sliced)));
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
            Some((field, arr)) => {
                !field.metadata().contains_key(rtdb_columnar::EXTENSION_NAME_KEY) && arr.data_type() == &target_ty
            }
        });
    if direct_compatible {
        let single_null = new_null_array(&target_ty, 1);
        let refs: Vec<&dyn Array> = slices
            .iter()
            .map(|s| match &s.put.cells[col_idx] {
                Some((_, arr)) => arr.as_ref(),
                None => single_null.as_ref(),
            })
            .collect();
        return arrow_select::concat::concat(&refs)
            .map_err(|e| Anomaly::from_code(rtdb_tx::errors::STORED_ROW, format!("Columnar concat failed: {e}")));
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
                } else if let Some((field, arr)) = &s.put.cells[col_idx] {
                    let cell = rtdb_columnar::ArrowCell { field, array: arr.as_ref(), row: 0 }.physical()?;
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
                } else if let Some((field, arr)) = &s.put.cells[col_idx] {
                    let cell = rtdb_columnar::ArrowCell { field, array: arr.as_ref(), row: 0 }.physical()?;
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
                } else if let Some((field, arr)) = &s.put.cells[col_idx] {
                    let cell = rtdb_columnar::ArrowCell { field, array: arr.as_ref(), row: 0 }.physical()?;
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
                } else if let Some((field, arr)) = &s.put.cells[col_idx] {
                    let cell = rtdb_columnar::ArrowCell { field, array: arr.as_ref(), row: 0 }.physical()?;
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
                } else if let Some((field, arr)) = &s.put.cells[col_idx] {
                    let cell = rtdb_columnar::ArrowCell { field, array: arr.as_ref(), row: 0 }.physical()?;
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
                } else if let Some((field, arr)) = &s.put.cells[col_idx] {
                    let cell = rtdb_columnar::ArrowCell { field, array: arr.as_ref(), row: 0 }.physical()?;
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
                } else if let Some((field, arr)) = &s.put.cells[col_idx] {
                    let cell = rtdb_columnar::ArrowCell { field, array: arr.as_ref(), row: 0 }.physical()?;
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
                } else if let Some((field, arr)) = &s.put.cells[col_idx] {
                    cell_to_typed_value(&column.ty, rtdb_columnar::ArrowCell { field, array: arr.as_ref(), row: 0 })?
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
    let mut covered = Vec::new();
    for ProjectedEvent { header, put } in events {
        if erase.is_some_and(|erase| header.precedence() <= erase) {
            continue;
        }
        let lo = header.valid_time.lower().0;
        let hi = header.valid_time.upper().0;
        if let Some(put) = put
            && put.live_at(live_at.0)
        {
            let shown = rtdb_index::derive::uncovered(&covered, lo, hi);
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
        rtdb_index::derive::cover(&mut covered, lo, hi);
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn eval_primary_columnar(
    source: &DurableSections<'_>,
    defined: &Defined,
    query: &Query,
    plan: &read::PrimaryColumnarPlan,
    visibility: Option<&Visibility>,
    access: RowAccess<'_>,
    track_erasure: bool,
    budget: &mut ReadBudget,
) -> Result<(read::ColumnarRows, Option<rtdb_typed::recorded_answer::AnswerErasure>, u64)> {
    let table = defined.def.table.table_ref();
    let limit = NonZeroUsize::new(plan.limit).expect("a row page has a positive limit");
    let wanted = plan.limit + 1;
    let allowance_slices = plan.limit.saturating_add(1024);

    let mut filter_cols = BTreeSet::new();
    if let Some(filter) = query.predicate.row_filter() {
        filter_referenced_columns(filter, &mut filter_cols);
    }
    let needed_cols: Vec<bool> = defined
        .def
        .columns
        .iter()
        .map(|col| plan.project.keeps(&col.name) || filter_cols.contains(&col.name))
        .collect();

    let mut allowance = RowWindowAllowance::new(limit);
    let mut candidates_count = 0usize;
    let mut remaining_slices = allowance_slices;
    let mut slices = Vec::new();
    let counts = |events: &[ProjectedEvent<ColumnarPut>]| {
        events.iter().any(|event| {
            event.put.as_ref().is_some_and(|put| put.live_at(source.cut.system_time.0))
        })
    };

    let zone_map = build_zone_map_query(source.head, &table, defined, &query.predicate, visibility, access, source.cut);
    let zone_map_ref = (!zone_map.is_unrestricted()).then_some(&zone_map);
    let mut local_stats = rtdb_fold_persisted::persisted::ZoneMapPruningStats::default();

    for range in &plan.ranges {
        let Some(remaining) = NonZeroUsize::new(wanted - candidates_count) else { break; };
        let keys = byte_range(range.keys.clone())?;
        let seek = rtdb_fold_persisted::persisted::KeySeek { range: &keys, reverse: range.reverse, wanted: Some(remaining.get()) };
        let found = rtdb_fold_persisted::persisted::seek_projected_with_zone_map(
            source.head.fold(),
            source.storage.engine_files(),
            &table,
            source.cut,
            &[seek],
            &counts,
            Some(&mut allowance),
            &mut budget.0,
            zone_map_ref,
            Some(&mut local_stats),
            columnar_put(defined, visibility, access, &needed_cols),
            columnar_put_bytes,
        )
        .await?
        .entries
        .into_iter()
        .next()
        .expect("one storage-key range");
        for (id, events) in found {
            candidates_count += usize::from(counts(&events));
            let EntityId::Binary(_) = &id else { return Err(not_typed(&defined.def.table)); };
            visit_columnar_versions(
                &source.range,
                source.cut,
                source.cut.system_time,
                defined.def.valid_time,
                events,
                |version, put, valid, origin| {
                    remaining_slices = remaining_slices.checked_sub(1).ok_or_else(|| {
                        Anomaly::from_code(
                            rtdb_value::errors::ROW_PAGE_UNBOUNDED,
                            "The row window has too many surviving valid-time slices",
                        )
                    })?;
                    budget.charge(put.charged as u64)?;
                    slices.push(ColumnarSlice { key: put.key.clone(), version, put, valid, origin });
                    Ok(())
                },
            )
            .await?;
        }
    }
    source.record_zone_map_stats(local_stats);

    let more_keys = candidates_count > plan.limit;
    let mut by_key: BTreeMap<Vec<u8>, BTreeMap<(i64, usize), ColumnarSlice>> = BTreeMap::new();
    for (seq, slice) in slices.into_iter().enumerate() {
        by_key
            .entry(slice.key.clone())
            .or_default()
            .insert((slice.valid.from, seq), slice);
    }

    // Apply physical cursor and valid-time predicate BEFORE building Arrow arrays.
    let mut prefiltered = Vec::new();
    let ordered_keys: Vec<_> = if plan.reverse {
        by_key.into_values().rev().collect()
    } else {
        by_key.into_values().collect()
    };
    for group in ordered_keys {
        for slice in group.into_values() {
            let excluded_by_after = plan.physical_after.as_ref().is_some_and(|(key_at, start)| {
                let key = slice.key.as_slice();
                let at = key_at.as_slice();
                if key == at {
                    start.is_none_or(|s| slice.valid.from <= s)
                } else if plan.reverse {
                    key >= at
                } else {
                    key <= at
                }
            });
            if excluded_by_after
                || !query.predicate.valid.admits(&slice.valid)
                || !query.predicate.admits_place(&slice.put.place)
            {
                continue;
            }
            prefiltered.push(slice);
        }
    }

    // Build wire-schema RecordBatch once over the prefiltered window.
    let batch = build_wire_batch_from_slices(defined, &prefiltered, &needed_cols)?;

    // Vectorized filter evaluation over the Arrow RecordBatch.
    let mask = match query.predicate.row_filter() {
        Some(filter) => Some(
            read::evaluate_filter_mask(&batch, &defined.def, filter)
                .expect("plan verified vectorized filter support")?,
        ),
        None => None,
    };

    // Determine exact examined prefix (stopping as soon as `plan.limit + 1` matches are found, matching primary::answer).
    let mut matched_count = 0usize;
    let mut examined_end = prefiltered.len();
    let mut truncated_at_limit = false;
    let mut erasure = rtdb_typed::recorded_answer::AnswerErasure::default();
    for (idx, slice) in prefiltered.iter().enumerate() {
        if track_erasure {
            read::PrimaryColumnarPlan::record_erasure(&mut erasure, &table, slice.version, &slice.put.units, budget)?;
        }
        let passes = mask.as_ref().is_none_or(|m| m.value(idx));
        if passes {
            if matched_count == plan.limit {
                examined_end = idx + 1;
                truncated_at_limit = true;
                break;
            }
            matched_count += 1;
        }
    }
    let examined = examined_end as u64;

    // Apply vectorized Arrow filter_record_batch over the examined slice + zero-copy limit slice.
    let filtered = match &mask {
        Some(mask_buf) => {
            let sliced_batch = batch.slice(0, examined_end);
            let filter_arr = arrow_array::BooleanArray::new(mask_buf.slice(0, examined_end), None);
            arrow_select::filter::filter_record_batch(&sliced_batch, &filter_arr)
                .map_err(|e| Anomaly::from_code(rtdb_tx::errors::STORED_ROW, format!("Columnar filter error: {e}")))?
        }
        None => batch.slice(0, examined_end),
    };
    let final_len = filtered.num_rows().min(plan.limit);
    let limited = filtered.slice(0, final_len);
    let projected = mask_unprojected_columns(limited, &defined.def, &plan.project)?;
    let last = (projected.num_rows() > 0)
        .then(|| plan.resume_keyset(&projected, projected.num_rows() - 1))
        .transpose()?;
    let (resume, has_evidence) = read::PrimaryColumnarPlan::finish_progress(more_keys, truncated_at_limit, last)?;
    let row_erasure = has_evidence.then_some(erasure);
    Ok((read::ColumnarRows { batch: projected, resume }, row_erasure, examined))
}

/// Projects a single storage `EventBatch` directly from `EventBatch::arrow()` using Arrow column projection,
/// liveness/visibility `BooleanBuffer` + `take` slices, and vectorized `filter_record_batch` — without allocating
/// any per-row `BTreeMap<String, Value>` (`cells::event_row`).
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
    use arrow_array::{
        Array, ArrayRef, BinaryArray, FixedSizeBinaryArray, RecordBatch, StructArray,
        TimestampMicrosecondArray, UInt32Array, UInt64Array, UnionArray,
        builder::{BinaryBuilder, ListBuilder},
        new_null_array,
    };
    use arrow_schema::{DataType, Field};
    use rtdb_typed::model::ColumnType;

    let arrow_batch = batch.arrow();
    let schema = read::arrow_read_schema(&defined.def);
    if arrow_batch.num_rows() == 0 {
        return Ok(RecordBatch::new_empty(schema));
    }
    let op_col = arrow_batch
        .column_by_name("op")
        .and_then(|c| c.as_any().downcast_ref::<UnionArray>())
        .ok_or_else(|| Anomaly::from_code(rtdb_tx::errors::STORED_ROW, "EventBatch lacks dense op union"))?;
    let DataType::Union(op_fields, _) = op_col.data_type() else {
        return Err(Anomaly::from_code(rtdb_tx::errors::STORED_ROW, "EventBatch op is not a union"));
    };
    let Some((put_tag, _)) = op_fields.iter().find(|(_, f)| f.name() == "put") else {
        return Ok(RecordBatch::new_empty(schema));
    };
    let put_struct = op_col
        .child(put_tag)
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| Anomaly::from_code(rtdb_tx::errors::STORED_ROW, "EventBatch put leg is not a struct"))?;

    let mut filter_cols = BTreeSet::new();
    if let Some(filter) = filter {
        filter_referenced_columns(filter, &mut filter_cols);
    }
    let needed_cols: Vec<bool> = defined
        .def
        .columns
        .iter()
        .map(|c| project.keeps(&c.name) || filter_cols.contains(&c.name))
        .collect();

    // Pass 1: build selection indices (row_index, put_offset) with liveness, visibility & valid-time checks directly over Arrow arrays.
    let mut put_indices: Vec<u32> = Vec::new();
    let mut ids: Vec<Vec<u8>> = Vec::new();
    let mut places: Vec<Vec<u8>> = Vec::new();
    let mut units_list: Vec<Vec<Vec<u8>>> = Vec::new();
    let mut valid_froms: Vec<Option<i64>> = Vec::new();
    let mut valid_tos: Vec<Option<i64>> = Vec::new();
    let mut expires_vec: Vec<Option<i64>> = Vec::new();
    let mut origins: Vec<u64> = Vec::new();
    let mut origin_dbs: Vec<Option<[u8; 16]>> = Vec::new();
    let mut written_positions: Vec<Option<u64>> = Vec::new();

    for row in 0..batch.len() {
        if op_col.type_id(row) != put_tag {
            continue;
        }
        let event = batch.borrow_event(row)?;
        if !access.admits(visibility.and_then(|held| cells::event_visibility_label(&event, &held.column))) {
            continue;
        }
        let header = event.header();
        let valid = if defined.def.valid_time {
            ValidTime {
                from: header.valid_time.lower().0,
                to: (header.valid_time.upper() != Timestamp::MAX).then_some(header.valid_time.upper().0),
            }
        } else {
            ValidTime::ALWAYS
        };
        if !valid_select.admits(&valid) {
            continue;
        }
        let expires = if defined.def.expires {
            match event.put_column(rtdb_typed::model::EXPIRES) {
                Some((field, array, r)) => {
                    let cell = rtdb_columnar::ArrowCell { field, array, row: r };
                    if cell.is_null()? { None } else { columnar_timestamp_micros(cell) }
                }
                None => None,
            }
        } else {
            None
        };
        if expires.is_some_and(|e| e <= live_at.0) {
            continue;
        }
        let key = cells::event_binary(&event, ID).ok_or_else(|| not_typed(&defined.def.table))?;
        let (place, id) = split_key(key)
            .ok_or_else(|| Anomaly::from_code(rtdb_tx::errors::STORED_ROW, "Invalid typed storage key"))?;
        let units = extract_columnar_units(&event, &defined.def.table)?;
        let written = cells::event_written_basis(&event);
        let origin = recorded_origin(own_database, written, header)
            .unwrap_or(AdapterOrigin::Committed { database: None, position: 0 });
        let (pos, db) = match origin {
            AdapterOrigin::Committed { database, position } => (position, database),
            AdapterOrigin::Staged => (0, None),
        };
        put_indices.push(op_col.value_offset(row) as u32);
        ids.push(id.to_vec());
        places.push(place.to_vec());
        units_list.push(units);
        valid_froms.push((valid != ValidTime::ALWAYS).then_some(valid.from));
        valid_tos.push(valid.to);
        expires_vec.push(expires);
        origins.push(pos);
        origin_dbs.push(db);
        written_positions.push(written.map(|b| b.position()));
    }

    if put_indices.is_empty() {
        return Ok(RecordBatch::new_empty(schema));
    }

    // Pass 2: direct Arrow `take` projection on `put_struct` columns from `EventBatch::arrow()`.
    let take_indices = UInt32Array::from(put_indices.clone());
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    columns.push(Arc::new(ids.iter().map(|v| Some(v.as_slice())).collect::<BinaryArray>()));
    columns.push(Arc::new(places.iter().map(|v| Some(v.as_slice())).collect::<BinaryArray>()));
    let mut units_builder = ListBuilder::new(BinaryBuilder::new()).with_field(Arc::new(Field::new("item", DataType::Binary, false)));
    for row_units in &units_list {
        for u in row_units {
            units_builder.values().append_value(u);
        }
        units_builder.append(true);
    }
    columns.push(Arc::new(units_builder.finish()));
    columns.push(Arc::new(TimestampMicrosecondArray::from(valid_froms).with_timezone("UTC")));
    columns.push(Arc::new(TimestampMicrosecondArray::from(valid_tos).with_timezone("UTC")));
    columns.push(Arc::new(TimestampMicrosecondArray::from(expires_vec).with_timezone("UTC")));

    for (col_idx, column) in defined.def.columns.iter().enumerate() {
        let target_ty = read::arrow_data_type(&column.ty);
        if !needed_cols[col_idx] {
            columns.push(new_null_array(&target_ty, put_indices.len()));
            continue;
        }
        let has_backfill = defined.added.contains_key(&column.name);
        if !has_backfill
            && let Some((field_idx, field)) = put_struct.fields().find(&column.name)
            && !field.metadata().contains_key(rtdb_columnar::EXTENSION_NAME_KEY)
            && put_struct.column(field_idx).data_type() == &target_ty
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
        {
            // Direct zero-copy Arrow `take` over `EventBatch::arrow()`'s put column!
            let taken = arrow_select::take::take(put_struct.column(field_idx).as_ref(), &take_indices, None)
                .map_err(|e| Anomaly::from_code(rtdb_tx::errors::STORED_ROW, format!("Arrow take failed: {e}")))?;
            columns.push(taken);
            continue;
        }
        // Fallback column projection for backfilled/promoted/nested storage columns (still no BTreeMap Row!).
        let mut vals = Vec::with_capacity(put_indices.len());
        let found_field = put_struct.fields().find(&column.name);
        for (i, &put_row) in put_indices.iter().enumerate() {
            let v = if has_backfill && defined.predates(&column.name, written_positions[i]) {
                column.backfill.clone().unwrap_or(rtdb_typed::model::Value::Null)
            } else if let Some((f_idx, field)) = found_field {
                cell_to_typed_value(
                    &column.ty,
                    rtdb_columnar::ArrowCell {
                        field,
                        array: put_struct.column(f_idx).as_ref(),
                        row: put_row as usize,
                    },
                )?
            } else {
                rtdb_typed::model::Value::Null
            };
            vals.push(v);
        }
        let refs: Vec<&rtdb_typed::model::Value> = vals.iter().collect();
        columns.push(append_typed_value_to_array(&column.ty, &refs)?);
    }

    columns.push(Arc::new(UInt64Array::from(origins)));
    columns.push(Arc::new(
        FixedSizeBinaryArray::try_from_sparse_iter_with_size(origin_dbs.into_iter(), 16)
            .map_err(|e| Anomaly::from_code(rtdb_tx::errors::STORED_ROW, e.to_string()))?,
    ));
    let mut result = RecordBatch::try_new(schema, columns)
        .map_err(|e| Anomaly::from_code(rtdb_tx::errors::STORED_ROW, format!("Projected batch mismatch: {e}")))?;
    if let Some(filter) = filter {
        if let Some(filtered) = read::filter_columnar_batch(&result, &defined.def, filter) {
            result = filtered?;
        }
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
            valid_time: true,
            expires: true,
            place_by: None,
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
            valid_time: true,
            expires: false,
            place_by: None,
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
