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
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_tx::typed::{cells, derive::{RoutedDerivation, TypedDerivation}};
use rtdb_fold_persisted::index::{SectionCoverage as PersistedCoverage, derive::version_of, section_coverage};
use rtdb_fold_persisted::persisted::RowWindowAllowance;
use rtdb_index::{projection::VersionId, ranked_sections::RankedSectionsAtPlace, router::CommittedRouter, section::{ScanDirection, SectionKey}};
use rtdb_typed::{
    filter::Predicate,
    interest::{IndexedSelection, RegistrySnapshot, WitnessInterest},
    model::{Defined, SectionCoverage, TableName, legal_hold_definition},
    query::Query,
    read::{self, AdapterOrigin, AdapterRow, KeyIndex, LocalRankedSections, OwnerSectionSource, RankedSectionViews, RowRange, RowWindow, SectionSource, QueryWork, StageProgress, TypedAnswer, unknown_table},
    recorded_answer::RecordedAnswer,
};
use rtdb_value::{
    cell::{Cell, CellRange},
    coord::{Cut as Basis, DatabaseId, TimedCut as Cut},
    error::{Anomaly, Result},
    id::{EntityId, Iid, Place, TableRef, TypedRange},
    index_key::{KeyRange, ordered_place, prefix_range, split_ordered_place, successor},
    place::{row_key, split_key},
    labels::{ReaderScope, RowAccess},
    ordered::StructFields,
    time::Interval,
    value::Value,
};
use sha2::Digest as _;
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
    pub recorded_answers: Vec<Option<RecordedAnswer>>,
    pub fuse_records: BTreeMap<usize, Vec<Option<RecordedAnswer>>>,
    pub frame_digest: Option<[u8; 32]>,
    pub exact_seal: Option<rtdb_log::writer_seal::WriterSeal>,
    /// The placed cut's certificate, carried opaque to the transport edge.
    pub certificate: Option<rtdb_history::evidence::PlacedEvidence>,
    pub read_bindings: Vec<rtdb_typed::read::ReadBinding>,
    pub scan: Option<ScanPage>,
    /// Catalog publications captured for Describe, including all held placed owners.
    pub coverage_publications: Vec<(u32, rtdb_value::coord::Version)>,
    pub frame: Option<rtdb_log::sealed_frame::FrameProof>,
    pub placed_from: Option<u64>,
    /// The evidenced head refresh's roster, carried opaque to the transport edge.
    pub ack_roster: Option<rtdb_history::evidence::PlacedEvidence>,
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

fn whole() -> Result<TypedRange> {
    TypedRange::between(&EntityId::Binary(Vec::new()), None)
}

/// The binary ids in `[lo, hi)`, an empty `hi` unbounded above.
fn byte_range((lo, hi): KeyRange) -> Result<TypedRange> {
    let end = (!hi.is_empty()).then(|| EntityId::Binary(hi));
    TypedRange::between(&EntityId::Binary(lo), end.as_ref())
}

/// Seeks each of `ranges` of `table` in key order.
async fn seek_ranges(
    captured: &OrderedRanges<'_>, table: &TableRef, ranges: Vec<KeyRange>, admission: &mut ReadBudget,
) -> Result<Vec<Vec<(EntityId, Vec<StoredEvent>)>>> {
    seek_limited_ranges(captured, table, ranges, None, admission).await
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
    let routing: Vec<_> = queries.iter().flat_map(|query| {
        query.fuse_queries().map_or_else(|| vec![query.clone()], Iterator::collect)
    }).collect();
    let names = selection_tables(routing.iter().map(|query| &query.predicate));
    let home = names.iter().any(|name| head.row_iids(&name.table_ref()).class().is_home())
        .then(|| head.fold().meta.index().edep_at(version)).flatten();
    work.observe_cover(home)?;
    let (mut source, definitions) = open_typed_sections(head, storage, cut, scope, &names, &mut admission).await?;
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
    let mut result = read::answer(
        &mut source, &mut admission, &definitions, queries, cut, scope, erasures, current_incarnation, clock, work,
    ).await?;
    if let Some(([query], observation, request)) = &redemption {
        let defined = &definitions[&query.predicate.table];
        let answer = &mut result.answers[0];
        answer.count_contributors = Some(count_contributors::page(
            &source, defined, &mut admission, scope, query, cut, answer, observation, request,
        ).await?);
    }
    let mut recorded_answers = Vec::new();
    let mut fuse_records = BTreeMap::new();
    if record_answers && redemption.is_none() {
        recorded_answers.reserve(queries.len());
        for (index, (query, answer)) in queries.iter().zip(&result.answers).enumerate() {
            let recorded = RecordedAnswer::record(&source, &mut admission, &definitions, cut, incarnation, scope, query, answer).await?;
            // A signed-replay answer of a placed database is recorded too (SHARD-v2 R38): its record is divided across the owners
            // the read pinned ([`AnswerOwners`]), and the guard judge replays it over every owner at its own pin.
            if recorded.is_none() && let Some(inputs) = result.fuse_inputs.get(&index) {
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
    Ok(AdapterRows {
        cut, incarnation, local_sections: true, custody_edep: work.evidence().cover,
        register, answers: result.answers, recorded_answers, fuse_records, frame_digest: None, exact_seal: None, certificate: None, frame: None, placed_from: None, ack_roster: None, work: result.work,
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



/// Resolves each original query against the catalog held by the answer.
pub(crate) fn certificate_bindings(
    head: &CapturedHead, queries: &[Query], cut: Cut,
) -> Result<Vec<rtdb_typed::read::ReadBinding>> {
    use rtdb_typed::read::{ReadBinding, RowCell};
    use rtdb_value::cell::CellRange;

    let meta = &head.fold().meta;
    let snapshot = head.state().snapshot();
    let required = || Anomaly::from_code(rtdb_history::errors::CERTIFICATE_REQUIRED,
        "The selected table identity is unavailable at the certified cut")
        .with_context("cut", cut.basis.position().into());
    queries.iter().map(|query| {
        if let Some(components) = query.fuse_queries() {
            let components: Vec<_> = components.collect();
            let bindings = certificate_bindings(head, &components, cut)?;
            let tables = bindings.iter().flat_map(|binding| binding.tables.clone()).collect();
            let windows: BTreeSet<_> = bindings.into_iter().flat_map(|binding| binding.windows).collect();
            let windows = if windows.contains(&CellRange::ALL) { vec![CellRange::ALL] } else { windows.into_iter().collect() };
            return Ok(ReadBinding { tables, windows, row_cells: Vec::new() });
        }
        let predicate = &query.predicate;
        let tables = predicate.selected_tables().into_iter().map(|name| {
            let table = name.table_ref();
            // The live catalog can reuse a name under a fresh OID after a drop.
            // Certify its entry only where retained definitions establish it at this cut.
            if meta.definition_changed_between(&table, cut.basis.version(), meta.head().basis) {
                return Err(required());
            }
            let entry = snapshot.table_entry(&table).ok_or_else(required)?;
            Ok((name, entry.oid))
        }).collect::<Result<_>>()?;
        let iids = head.row_iids(&predicate.table.table_ref());
        let row_cells = point_row_cells(head, query)?;
        let windows = if !row_cells.is_empty() {
            RowCell::windows(&row_cells)
        } else if let rtdb_typed::query::Shape::StrictScan { cells, .. } = &query.shape {
            vec![*cells]
        } else if predicate.has_membership() || !predicate.families.is_empty() {
            vec![CellRange::ALL]
        } else if iids.class().is_home() {
            if predicate.table.is_legal_hold() && read::query_unit(query).is_some() {
                return Err(required());
            }
            Vec::new()
        } else if predicate.every_place() {
            vec![CellRange::ALL]
        } else {
            predicate.places.iter().map(|place| {
                iids.place(&EntityId::Binary(place.clone())).cells().ok_or_else(required)
            }).collect::<Result<BTreeSet<_>>>()?.into_iter().collect()
        };
        Ok(ReadBinding { tables, windows, row_cells })
    }).collect()
}

fn point_row_cells(head: &CapturedHead, query: &Query) -> Result<Vec<read::RowCell>> {
    let table = query.predicate.table.table_ref();
    let iids = head.row_iids(&table);
    read::point_keys(query, !iids.class().is_home()).into_iter().flatten().map(|(place, id)| {
        let cell = point_cell(head, &table, &place, &id)?;
        Ok(read::RowCell { place, id, cell })
    }).collect()
}

fn point_cell(head: &CapturedHead, table: &TableRef, place: &[u8], id: &[u8]) -> Result<u64> {
    let key = row_key(place, id);
    let cell = rtdb_tx::typed::placer::declared_cell(head.fold(), table, &key);
    cell.number().ok_or_else(missing_rank_owner)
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
    ) -> std::result::Result<Option<rtdb_index::text::epochs::PublishedStatistics>, rtdb_index::text::epochs::PartitionLimit> {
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
            coverage: SectionCoverage { held: coverage.held, missing: coverage.missing, owners: coverage.owners },
            stall_code: coverage.stalled.map(|failure| failure.code.to_string()),
        })
    }

    fn applied_version(&self) -> Option<rtdb_value::coord::Version> { Some(self.head.cut().basis.version()) }

    async fn admit_empty_range_history(&self, key: &SectionKey, _range: &KeyRange, after: rtdb_value::coord::Version) -> Result<()> {
        let head = self.head.fold();
        let meta = &head.meta;
        let through = self.cut.basis.position();
        let earliest = self.head.exact(self.storage, Basis::new(self.cut.basis.database_id(), after.0)).await?;
        if earliest.system_time < self.head.history_floor()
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
        let mut rows = seek_rank_rows(self.head, &self.range, self.cut, self.scope, def, ranges, live_at.unwrap_or(self.cut.system_time), budget).await?;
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
        let visible = |cells: &StructFields<Value>| access.admits(visibility.and_then(|column| column.label(cells)));
        let mut allowance = RowWindowAllowance::new(limit);
        for range in ranges {
            let Some(remaining) = NonZeroUsize::new(wanted - window.keys_examined) else { break; };
            let keys = byte_range(range.keys.clone())?;
            let found = self.range.seek_row_window(&table, &keys, range.reverse, remaining, &mut allowance, budget).await?;
            window.keys_examined += found.len();
            for (id, events) in found {
                let EntityId::Binary(key) = &id else { return Err(not_typed(&def.def.table)); };
                window.set_frontier(key.clone());
                visit_row_versions(&self.range, self.cut, self.cut.system_time, def, &id, &events, access, visible, |version, row| {
                    budget.charge(row.0.charged_bytes() as u64)?;
                    window.push(version, row)
                }).await?;
            }
        }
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

async fn seek_rank_rows(
    head: &CapturedHead, captured: &OrderedRanges<'_>, cut: Cut, scope: &ReaderScope, def: &Defined,
    ranges: Vec<KeyRange>, live_at: Timestamp, budget: &mut ReadBudget,
) -> Result<Vec<Vec<(VersionId, AdapterRow)>>> {
    let table = def.def.table.table_ref();
    let found = seek_ranges(captured, &table, ranges, budget).await?;
    let visibility = visibility_at_cut(head, &table, cut.basis);
    let access = scope.for_table(visibility.is_some());
    let visible = |cells: &StructFields<Value>| access.admits(visibility.and_then(|column| column.label(cells)));
    let mut entries = Vec::with_capacity(found.len());
    for group in found {
        let mut rows = Vec::new();
        for (id, events) in group {
            rows.extend(row_versions(captured, cut, live_at, def, &id, &events, access, visible).await?);
        }
        entries.push(rows);
    }
    Ok(entries)
}

/// The typed version slices this captured cut sees, before any query-specific filter or projection.
async fn row_versions(
    captured: &OrderedRanges<'_>, cut: Cut, live_at: Timestamp, defined: &Defined, id: &EntityId, events: &[StoredEvent],
    access: RowAccess<'_>, visible: impl Fn(&StructFields<Value>) -> bool,
) -> Result<Vec<(VersionId, AdapterRow)>> {
    let mut rows = Vec::new();
    visit_row_versions(captured, cut, live_at, defined, id, events, access, visible, |version, row| {
        rows.push((version, row));
        Ok(())
    }).await?;
    Ok(rows)
}

async fn visit_row_versions(
    captured: &OrderedRanges<'_>, cut: Cut, live_at: Timestamp, defined: &Defined, id: &EntityId, events: &[StoredEvent],
    access: RowAccess<'_>, visible: impl Fn(&StructFields<Value>) -> bool, mut visit: impl FnMut(VersionId, AdapterRow) -> Result<()>,
) -> Result<()> {
    let EntityId::Binary(id) = id else { return Err(not_typed(&defined.def.table)) };
    let table = defined.def.table.table_ref();
    let own = cut.basis.database_id();
    let mut covered = Vec::new();
    for event in captured.history(&table, events, access) {
        let stored = match &event.operation {
            StoredOperation::Put(stored) => Some(stored),
            StoredOperation::Delete | StoredOperation::Redacted => None,
            StoredOperation::Erase => break,
        };
        let (lo, hi) = (event.valid_time.lower().0, event.valid_time.upper().0);
        let shown = rtdb_index::derive::uncovered(&covered, lo, hi);
        if let Some(stored) = stored && !shown.is_empty() && visible(stored) {
            let origin = match recorded_origin(own, stored, &event) {
                Some(origin) => origin,
                None => AdapterOrigin::Committed { database: None, position: captured.written_at(event.system_from).await? },
            };
            for (from, to) in shown {
                let row = cells::row(defined, id, Interval::from_micros(from, to)?, stored)?;
                if row.live_at(live_at.0) {
                    visit(version_of(&event), (row, origin))?;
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

fn recorded_origin(own: [u8; 16], cells: &rtdb_value::ordered::StructFields<Value>, event: &StoredEvent) -> Option<AdapterOrigin> {
    if let Some(basis) = written(cells) {
        return Some(AdapterOrigin::Committed {
            database: (basis.database_id() != own).then_some(basis.database_id()), position: basis.position(),
        });
    }
    let position = u64::try_from(event.position?.transaction.0).ok()?;
    Some(AdapterOrigin::Committed { database: None, position })
}

#[cfg(test)]
#[test]
fn read_origin_uses_the_recorded_version_of_a_tied_row() {
    use rtdb_value::{ordered::StructFields, position::TxId, time::EventPosition};

    let own = [1; 16];
    let event = |version| StoredEvent {
        position: Some(EventPosition { transaction: TxId(version), ordinal: 1 }),
        origin: None, commit_position: 0, entity_key: None, iid: Iid([3; 16]),
        system_from: Timestamp(10), valid_time: Interval::ALL, recency: None,
        operation: StoredOperation::Put(StructFields::new()),
    };
    let bare = StructFields::new();
    assert_eq!(recorded_origin(own, &bare, &event(7)), Some(AdapterOrigin::Committed { database: None, position: 7 }));
    assert_eq!(recorded_origin(own, &bare, &event(8)), Some(AdapterOrigin::Committed { database: None, position: 8 }));
    let written = StructFields::from([(
        rtdb_format::SystemColumn::WrittenBasis.name().into(), Value::Binary(Basis::new([2; 16], 5).to_bytes().to_vec()),
    )]);
    assert_eq!(recorded_origin(own, &written, &event(8)), Some(AdapterOrigin::Committed { database: Some([2; 16]), position: 5 }));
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
