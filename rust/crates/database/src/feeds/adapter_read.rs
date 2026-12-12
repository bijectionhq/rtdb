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
use rtdb_format::{event::{StoredEvent, StoredOperation}, log_record::shard::ShardId};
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
use rtdb_shard::{PinnedCut, RankedCut, SectionSource as ShardSections, ShardReads};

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
    pub edep_max: u64,
    pub register: rtdb_format::census::CensusRegister,
    pub answers: Vec<TypedAnswer>,
    pub recorded_answers: Vec<Option<RecordedAnswer>>,
    pub fuse_records: BTreeMap<usize, Vec<Option<RecordedAnswer>>>,
    pub frame_digest: Option<[u8; 32]>,
    pub exact_seal: Option<rtdb_log::writer_seal::WriterSeal>,
    pub certificate: Option<rtdb_history::certificate::Certificate>,
    pub read_bindings: Vec<rtdb_typed::read::ReadBinding>,
    pub scan: Option<ScanPage>,
    /// Catalog publications captured for Describe, including all held placed owners.
    pub coverage_publications: Vec<(ShardId, rtdb_value::coord::Version)>,
    pub frame: Option<rtdb_log::sealed_frame::FrameProof>,
    pub placed_from: Option<u64>,
    pub ack_roster: Option<rtdb_history::certificate::AckRoster>,
    pub work: Vec<QueryWork>,
    /// The maximum retained R103 register of the owners selected for this read, before mask hits.
    pub owner_edep_max: Option<u64>,
    pub global_generations: Option<rtdb_typed::submit::GlobalGenerationsAt>,
    /// Holds the read's memory admission through response projection.
    pub memory: Arc<ReadBudget>,
    pub(crate) _ranked_pins: Vec<RankedPin>,
    _placed_pin: Option<PinnedCut>,
    answer_owners: Option<crate::read_tokens::AnswerOwners>,
}

impl AdapterRows {
    pub async fn hold_answer(
        &self, tokens: &crate::read_tokens::ReadTokens, answer: &rtdb_typed::recorded_answer::RecordedAnswer,
    ) -> Result<rtdb_typed::recorded_answer::AnswerObservation> {
        tokens.seal_answer_at(answer, self.answer_owners.as_ref()).await
    }
}

/// Answers `queries` at the head, or at the applied position `at` within the history window.
pub async fn read_typed(head: &CapturedHead, storage: &DatabaseFiles, queries: &[Query], at: Option<u64>, scope: &ReaderScope, work: impl Into<read::ReadReport>) -> Result<AdapterRows> {
    let cut = crate::ordered_reads::adapter_read_cut(head, storage, at).await?;
    let register = match at {
        Some(position) => head.census_register_at(position).clone(),
        None => head.census_register().clone(),
    };
    read_typed_at(head, storage, queries, cut, register, scope, None, true, None, &work.into()).await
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
    register: rtdb_format::census::CensusRegister, scope: &ReaderScope,
    shard_read: Option<(&ShardReads, &ReadAdmission)>, record_answers: bool,
    tokens: Option<&crate::read_tokens::ReadTokens>, work: &read::ReadReport,
) -> Result<AdapterRows> {
    for query in queries {
        if query.is_strict_scan() {
            return Err(Anomaly::from_code(rtdb_typed::errors::INVALID_PREDICATE, "A strict scan requires the certified Data Read path"));
        }
        read::require_primary_ranges(query)?;
    }
    let placed_database = !head.shard_placement().is_absent();
    use rtdb_index::read_token::{AnswerReadToken, TokenPayload};
    use rtdb_typed::count_contributors;

    let mut admission = storage.read_budget()?;
    let current_incarnation = head.incarnation_at(head.cut().basis.position());
    let version = cut.basis.version();
    if !queries.is_empty() {
        let evidence = head.owner_read_evidence();
        let edep = if placed_database { evidence.mask_edep() } else { evidence.edep_at(version) };
        work.observe_edep(edep.unwrap_or_default());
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
    let indexed = routing.iter().any(|query| query.predicate.has_membership());
    let names = selection_tables(routing.iter().map(|query| &query.predicate));
    let home = names.iter().any(|name| head.row_iids(&name.table_ref()).class().is_home())
        .then(|| head.fold().meta.index().edep_at(version)).flatten();
    work.observe_edep(home.unwrap_or_default());
    let (mut source, definitions, _membership_clock) = open_typed_sections(
        head, storage, cut, scope, shard_read, &names, indexed, &mut admission,
    ).await?;
    for query in routing.iter().filter(|query| placed_database && query.predicate.has_membership()) {
        let data = definitions.get(&query.predicate.table).ok_or_else(|| unknown_table(&query.predicate.table))?;
        query.check(&data.def).map_err(|detail| Anomaly::from_code(rtdb_typed::errors::INVALID_PREDICATE, detail))?;
    }
    let mut cut = source.cut;
    let mut erasures = head.erasure_fingerprint();
    // The rows and index entries of a table placed across owners lie at its owners' places, so a read of it that spans
    // shards reads every owner at one pinned cut (SHARD-v2): a database of one shard reads its one head, as before.
    let placed_tables: Vec<TableRef> = names.iter().map(TableName::table_ref)
        .filter(|table| !head.row_iids(table).class().is_home() || routing.iter().any(|query| {
            query.predicate.table.is_legal_hold() && query.predicate.table.table_ref() == *table && read::query_unit(query).is_some()
        })).collect();
    if placed_database && (indexed || !placed_tables.is_empty()) {
        source.open_placed(&routing, routing.iter().map(|query| &query.predicate), &placed_tables, &mut admission, work).await?;
        // One pinned cut, one time: expiry and visibility are judged at the version line's time at the cut, the same for
        // every owner (SHARD-v2 R36), and a cursor binds the state of every owner it read, not home's alone.
        cut = source.cut;
        erasures = source.bound_erasures(erasures);
        // A held count's occurrences are judged against the committed masks of every owner the read pinned, each admitted under
        // the family mask, not home's head alone (SHARD-v2 R52, ix-placeset): a selective erase an owner folded names its unit there.
        if let (Some(([_], observation, _)), Some(placed)) = (&redemption, &source.placed) {
            for owner in placed.heads.values() {
                owner.fold().check_answer_erasure(observation.erasure())?;
            }
        }
    }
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
    let local_sections = head.shard_placement().is_absent();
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
    let owner_edep_max = if let Some(placed) = &source.placed {
        placed.pin.owner_edep_max()?.max(home)
    } else {
        head.fold().meta.index().edep_at(version)
    };
    let answer_owners = source.placed.as_ref().map(|placed| {
        crate::read_tokens::AnswerOwners::at(placed.heads.iter().map(|(shard, _)| *shard))
    });
    let mut coverage_publications = Vec::new();
    if queries.iter().any(Query::is_describe) {
        coverage_publications.push((ShardId::HOME, head.state().catalog().at()));
        if let Some(placed) = &source.placed {
            coverage_publications.extend(placed.heads.iter().map(|(shard, head)| (*shard, head.state().catalog().at())));
        }
    }
    Ok(AdapterRows {
        cut, incarnation, local_sections, edep_max: work.edep_max(),
        register, answers: result.answers, recorded_answers, fuse_records, frame_digest: None, exact_seal: None, certificate: None, frame: None, placed_from: None, ack_roster: None, work: result.work,
        global_generations: None, read_bindings: Vec::new(), scan: None, coverage_publications,
        owner_edep_max,
        memory: Arc::new(admission), _ranked_pins: source.ranked_pins,
        _placed_pin: source.placed.map(|placed| placed.pin),
        answer_owners,
    })
}

fn selection_tables<'p>(predicates: impl Iterator<Item = &'p Predicate>) -> BTreeSet<TableName> {
    predicates.flat_map(Predicate::selected_tables).collect()
}

async fn open_typed_sections<'a>(
    head: &'a CapturedHead, storage: &'a DatabaseFiles, mut cut: Cut, scope: &'a ReaderScope,
    shard_read: Option<(&'a ShardReads, &'a ReadAdmission)>, names: &BTreeSet<TableName>, indexed: bool,
    admission: &mut ReadBudget,
) -> Result<(DurableSections<'a>, BTreeMap<TableName, Defined>, Option<PinnedCut>)> {
    // The registry's generation and default valid instant both depend on the exact time of the version line.
    let membership_clock = if !head.shard_placement().is_absent() && indexed {
        let (reads, read_admission) = shard_read.ok_or_else(missing_rank_owner)?;
        let at = cut.basis.version();
        read_admission.require_cut(at.0)?;
        let home = reads.pin_cut(&BTreeSet::from([ShardId::HOME]), at).await?;
        home.require_held()?;
        cut.system_time = home.time(&shard_sections(storage, admission)).await?;
        Some(home)
    } else {
        None
    };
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
        shard_read, ranked: None, ranked_pins: Vec::new(), placed: None, owner_window: None,
    };
    Ok((source, definitions, membership_clock))
}

pub(crate) struct SubjectPart {
    pub hits: Vec<rtdb_typed::erase::binding::SubjectHit>,
    pub next: Option<read::SubjectCandidatePosition>,
    pub edep_max: u64,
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
    let (mut source, definitions, _) =
        open_typed_sections(home, storage, cut, scope, None, &names, false, &mut budget).await?;
    if let Some(window) = window {
        let owner_cut = at_owner(owner, cut);
        let tables = names.iter().map(TableName::table_ref).collect();
        source.range = OrderedRanges::open(owner, storage, owner_cut, &tables).await?;
        source.head = owner;
        source.cut = owner_cut;
        source.owner_window = Some(window);
    }

    let edep_max = owner.owner_read_evidence().edep_at(cut.basis.version()).unwrap_or_default();
    let (place, after) = match after {
        Some(after) if !after.suffix.is_empty() => (Some(after.place.clone()), Some(after)),
        after => (next_binding_place(&source, &query.predicate, after.as_ref().map(|after| after.place.as_slice()),
            &mut budget).await?, None),
    };
    let Some(place) = place else {
        return Ok(SubjectPart { hits: Vec::new(), next: None, edep_max, rows_scanned: 0 });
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
        edep_max,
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
    shard_read: Option<(&ShardReads, &ReadAdmission)>, selection: IndexedSelection, positioned: bool, now: Timestamp,
    report: &read::ReadReport,
) -> Result<(WitnessInterest, Option<PinnedCut>)> {
    let mut admission = storage.read_budget()?;
    let names = selection_tables(std::iter::once(selection.predicate()));
    let (mut source, definitions, _membership_clock) = open_typed_sections(
        head, storage, cut, scope, shard_read, &names, true, &mut admission,
    ).await?;
    if !head.shard_placement().is_absent() {
        source.open_placed(&[], std::iter::once(selection.predicate()), &[], &mut admission, report).await?;
    }
    let cut = source.cut;
    let witness = selection.capture(&source, &definitions, cut, head.incarnation_at(cut.basis.position()),
        scope, now, positioned, &mut admission).await?;
    Ok((witness, source.placed.map(|placed| placed.pin)))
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
    let (source, definitions, _) = open_typed_sections(head, storage, cut, scope, None, &names, false, admission).await?;
    let mut registry = BTreeMap::new();
    for (&id, selection) in selections {
        registry.insert(id, selection.registry_at(&source, &definitions, cut, scope, admission).await?);
    }
    Ok(RegistrySnapshot::new(cut, registry))
}

#[derive(Default)]
struct Footprint {
    places: BTreeSet<Place>,
    cells: BTreeSet<u64>,
}

/// Explicit places and row cells of the placed queries outside membership discovery.
fn read_footprint(head: &CapturedHead, queries: &[Query], placed: &[TableRef]) -> Result<Option<Footprint>> {
    let mut footprint = Footprint::default();
    for query in queries {
        let predicate = &query.predicate;
        let table = predicate.table.table_ref();
        if !placed.contains(&table) || predicate.has_membership() { continue; }
        if predicate.every_place() || !predicate.families.is_empty() { return Ok(None); }
        if predicate.table.is_legal_hold() { return Ok(None); }
        let iids = head.row_iids(&table);
        let rows = point_row_cells(head, query)?;
        if rows.is_empty() {
            footprint.places.extend(predicate.places.iter().map(|name| iids.place(&EntityId::Binary(name.clone()))));
        } else {
            footprint.cells.extend(rows.into_iter().map(|row| row.cell));
        }
    }
    Ok(Some(footprint))
}

/// Resolves each original query against the catalog held by the answer.
pub(crate) fn certificate_bindings(
    head: &CapturedHead, queries: &[Query], cut: Cut,
) -> Result<Vec<rtdb_typed::read::ReadBinding>> {
    use rtdb_typed::read::{ReadBinding, RowCell};
    use rtdb_value::cell::CellRange;

    let meta = &head.fold().meta;
    let snapshot = head.state().snapshot();
    let required = || Anomaly::from_code(rtdb_shard::CERTIFICATE_REQUIRED,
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
    let cell = rtdb_tx::typed::placer::sliced_cell(head.fold(), table, &key)?
        .unwrap_or_else(|| rtdb_tx::typed::placer::declared_cell(head.fold(), table, &key));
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
    shard_read: Option<(&'a ShardReads, &'a ReadAdmission)>,
    ranked: Option<RoutedRank>,
    ranked_pins: Vec<RankedPin>,
    /// The owners' heads at one pinned cut, for a read of placed tables that is not ranked.
    placed: Option<PlacedCut>,
    /// The physical window of a single certified family member owner page.
    owner_window: Option<CellRange>,
}

/// The pinned cut of every shard a read of placed tables reads, and each shard's head at it: a placed table's rows and
/// index entries are read from the owner of their place at the cut, never from home's head alone.
struct PlacedCut {
    pin: PinnedCut,
    heads: BTreeMap<ShardId, CapturedHead>,
    /// Home tables read as part of a membership join on this cut.
    home_tables: BTreeSet<TableRef>,
    held_units: bool,
}

/// The registry rows a reader is admitted to while a membership's owners are discovered (ix-placeset; R18 under the committed
/// R52 mask): the row admission the typed evaluator gives the answer's destinations, read at each discovery owner's own head,
/// so a grant hidden from the reader never nominates a destination owner.
pub(crate) struct ScopedRegistry<'a> {
    pub(crate) storage: &'a DatabaseFiles,
    pub(crate) scope: &'a ReaderScope,
    pub(crate) definitions: &'a BTreeMap<TableName, Defined>,
    /// The discovery's cut and its line time.
    pub(crate) cut: Cut,
    pub(crate) budget: &'a mut ReadBudget,
}

#[async_trait]
impl rtdb_shard::RegistryAdmission for ScopedRegistry<'_> {
    async fn admitted(
        &mut self, part: &rtdb_shard::PinnedShard, family: &Arc<rtdb_fold_core::erasure::LineageErasures>, registry: &TableRef,
        rows: BTreeSet<Vec<u8>>,
    ) -> Result<Option<BTreeSet<VersionId>>> {
        let head = CapturedHead::from(rtdb_shard::admit_owner(part.head(), family));
        let cut = at_owner(&head, self.cut);
        let access = self.scope.for_table(visibility_at_cut(&head, registry, cut.basis).is_some());
        if access == RowAccess::All { return Ok(None); }
        if access == RowAccess::Hidden { return Ok(Some(BTreeSet::new())); }
        let name = TableName::new(&registry.schema, &registry.table)
            .ok_or_else(|| Anomaly::from_code(rtdb_typed::errors::INVALID_PREDICATE, "The membership registry is not a typed table"))?;
        let defined = self.definitions.get(&name).ok_or_else(|| unknown_table(&name))?;
        let captured = OrderedRanges::open(&head, self.storage, cut, &BTreeSet::from([registry.clone()])).await?;
        let ranges = rows.iter().map(|row| rtdb_typed::seek::row_point(row)).collect();
        let found = seek_rank_rows(&head, &captured, cut, self.scope, defined, ranges, cut.system_time, self.budget).await?;
        Ok(Some(found.into_iter().flatten().map(|(version, _)| version).collect()))
    }
}

/// The typed definitions `head` holds at `cut`, which a registry's rows are read under while a witness's membership is
/// discovered ([`ScopedRegistry`]).
pub(crate) async fn registry_definitions(
    head: &CapturedHead, storage: &DatabaseFiles, cut: Cut, budget: &mut ReadBudget,
) -> Result<BTreeMap<TableName, Defined>> {
    let captured = OrderedRanges::open(head, storage, cut, &BTreeSet::from([cells::definitions()])).await?;
    registered(&captured, budget).await
}

fn shard_sections(storage: &DatabaseFiles, budget: &ReadBudget) -> ShardSections {
    ShardSections::new(Arc::clone(storage.engine_files()), Arc::clone(budget.0.reservation().budget()))
}

impl DurableSections<'_> {
    /// Whether `table` is placed in this read's catalog and the read spans shards.
    fn placed_read(&self, table: &TableRef) -> bool {
        self.placed.as_ref().is_some_and(|placed| {
            placed.home_tables.contains(table) || !self.head.row_iids(table).class().is_home()
                || placed.held_units && (legal_hold_definition().table.table_ref() == *table || rtdb_typed::seek::is_held_units(table))
        })
    }

    fn owns_held_source(&self, owner: ShardId, table: &TableRef, key: &[u8]) -> Result<bool> {
        let (reads, _) = self.shard_read.ok_or_else(missing_rank_owner)?;
        let source_cell = rtdb_tx::typed::placer::declared_cell(self.head.fold(), table, key);
        Ok(reads.placement.owner_at(source_cell, self.cut.basis.position())?.shard == owner)
    }

    /// The shards that owned a cell of the logical place `name` of `table` at this read's cut, in shard order (SHARD-v2 R57
    /// §3): one for a place never split, every owner of it otherwise. A ranked or placed read reads each owner's sections
    /// of the place, which hold the entries of the rows the owner owns.
    fn owners_of(&self, table: &TableRef, name: &[u8]) -> Result<BTreeSet<ShardId>> {
        let (reads, _) = self.shard_read.ok_or_else(missing_rank_owner)?;
        let place = self.head.row_iids(table).place(&EntityId::Binary(name.to_vec()));
        reads.placement.owner_shards_at(place, self.cut.basis.version().0)
    }

    /// Whether `owner` owned a cell of the logical place `name` of `table` at this read's cut.
    fn owned_by(&self, owner: ShardId, table: &TableRef, name: &[u8]) -> Result<bool> {
        Ok(self.owners_of(table, name)?.contains(&owner))
    }

    fn owns_version(&self, owner: ShardId, table: &TableRef, name: &[u8], version: VersionId) -> Result<bool> {
        let place = rtdb_tx::typed::placer::declared_place(self.head.fold(), table, name);
        let cell = if place == Place::Home { Cell::Home } else { Cell::At(Iid(version.iid).cell()) };
        if cell.place() != place {
            return Err(Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "A row version and its signed place disagree"));
        }
        let (reads, _) = self.shard_read.ok_or_else(missing_rank_owner)?;
        Ok(reads.placement.owner_at(cell, self.cut.basis.position())?.shard == owner)
    }

    /// Whether `owner` owned `row` of `table` at this read's cut: a held copy by its source row's cell (R75), any other row by the
    /// cell of its version.
    fn owns_delivered(&self, owner: ShardId, table: &TableRef, held: bool, row: &AdapterRow, version: VersionId) -> Result<bool> {
        if !held {
            return self.owns_version(owner, table, &row.0.place, version);
        }
        use rtdb_typed::model::Value;
        let (Some(Value::Utf8(source)), Some(Value::Binary(place)), Some(Value::Id(id))) = (
            row.0.columns.get("source_table"), row.0.columns.get("source_place"), row.0.columns.get("source_id"),
        ) else { return Err(missing_rank_owner()); };
        let source = TableName::try_from(source.clone()).map_err(|_| missing_rank_owner())?.table_ref();
        self.owns_held_source(owner, &source, &row_key(place, id))
    }

    /// Holds the union of the request's owners at the admitted version.
    async fn open_placed<'p>(
        &mut self, queries: &[Query], predicates: impl Iterator<Item = &'p Predicate>, placed_tables: &[TableRef], budget: &mut ReadBudget,
        report: &read::ReadReport,
    ) -> Result<()> {
        let (reads, admission) = self.shard_read.ok_or_else(missing_rank_owner)?;
        let at = self.cut.basis.version();
        admission.require_cut(at.0)?;
        let source = shard_sections(self.storage, budget);
        let head = self.head;
        let locate = |table: &TableRef, name: &[u8]| head.row_iids(table).place(&EntityId::Binary(name.to_vec()));
        let mut owners = BTreeSet::new();
        let mut membership_pins = Vec::new();
        let mut home_tables = BTreeSet::new();
        let mut selected_tables: BTreeSet<_> = placed_tables.iter().cloned().collect();
        for predicate in predicates {
            if !predicate.has_membership() { continue; }
            let definitions = &self.derivation.definitions;
            let data = definitions.get(&predicate.table).ok_or_else(|| unknown_table(&predicate.table))?;
            predicate.check_read(&data.def).map_err(|detail| Anomaly::from_code(rtdb_typed::errors::INVALID_PREDICATE, detail))?;
            let data = predicate.table.table_ref();
            let destinations: BTreeSet<_> = predicate.exact_destinations().cloned().collect();
            if !destinations.is_empty() {
                let roots = destinations.iter().map(|name| locate(&data, name)).collect();
                let exact_pin = reads.pin_cut_for(&roots, at).await?;
                crate::read_capture::observe_pinned_edep(report, &exact_pin)?;
                owners.extend(exact_pin.shards());
                membership_pins.push(exact_pin);
                if head.row_iids(&data).class().is_home() { home_tables.insert(data.clone()); }
                selected_tables.insert(data.clone());
            }
            for (family, membership) in predicate.memberships() {
                let registry = definitions.get(&membership.registry.table).ok_or_else(|| unknown_table(&membership.registry.table))?;
                let dependency = read::membership_dependency(
                    &registry.def, membership, family, self.generation(&membership.registry.table.table_ref()), self.cut.system_time,
                )?;
                let mut registry_scope = ScopedRegistry {
                    storage: self.storage, scope: self.scope, definitions, cut: self.cut, budget: &mut *budget,
                };
                let pin = reads.pin_cut_for_membership(
                    &source, &data, &predicate.places, Some(&dependency), &locate, &mut registry_scope, at.0, at, report,
                ).await?;
                crate::read_capture::observe_pinned_edep(report, &pin)?;
                if pin.time(&source).await? != self.cut.system_time { return Err(membership_time_mismatch()); }
                owners.extend(pin.shards());
                membership_pins.push(pin);
                for table in [data.clone(), dependency.section.table] {
                    if head.row_iids(&table).class().is_home() { home_tables.insert(table.clone()); }
                    selected_tables.insert(table);
                }
            }
        }
        if queries.iter().any(|query| !query.predicate.has_membership() && placed_tables.contains(&query.predicate.table.table_ref())) {
            match read_footprint(head, queries, placed_tables)? {
                Some(footprint) => owners.extend(reads.owners_of_footprint(&footprint.places, &footprint.cells, at)?),
                None => owners.extend(reads.every_shard()),
            }
        }
        // Keep the registry and its nominated owner pins while assembling a batch's common cut.
        let membership_time = membership_pins.first().map(|_| self.cut.system_time);
        let placed_from = head.shard_placement().mark_fold_state().placed_from();
        let point_cut = placed_from > 0 && at.0 >= placed_from && !queries.is_empty() && queries.iter().all(|query| {
            let iids = head.row_iids(&query.predicate.table.table_ref());
            read::point_keys(query, !iids.class().is_home()).is_some()
        });
        let cut = match membership_pins.iter().position(|pin| pin.shards().eq(owners.iter().copied())) {
            Some(index) => membership_pins.swap_remove(index),
            None if point_cut => reads.pin_point_cut(&owners, at, &source).await?,
            None => reads.pin_cut(&owners, at).await?,
        };
        crate::read_capture::observe_pinned_edep(report, &cut)?;
        let time = cut.time(&source).await?;
        if membership_time.is_some_and(|expected| time != expected) {
            return Err(membership_time_mismatch());
        }
        cut.require_held()?;
        self.cut.system_time = time;
        self.derivation.cut_time = self.cut.system_time;
        let mut heads = BTreeMap::new();
        let tables: Vec<_> = selected_tables.into_iter().collect();
        for part in cut.parts() {
            let head = CapturedHead::from(part.head().clone());
            let head = admission.admit_owner(&head);
            report.observe_edep(head.owner_read_evidence().edep_at(at).unwrap_or_default());
            head.check_erasure_pending(at_owner(&head, self.cut), &tables).await?;
            heads.insert(part.shard(), head);
        }
        let held_units = placed_tables.contains(&legal_hold_definition().table.table_ref());
        self.placed = Some(PlacedCut { pin: cut, heads, home_tables, held_units });
        Ok(())
    }

    /// `home`'s erasure fingerprint bound with every owner's, in shard order, so a cursor names the state of each owner.
    fn bound_erasures(&self, home: [u8; 32]) -> [u8; 32] {
        let Some(placed) = &self.placed else { return home };
        let mut digest = sha2::Sha256::new_with_prefix(b"rtdb.typed-placed.cursor.owners\0");
        digest.update(home);
        for (owner, head) in &placed.heads {
            digest.update(owner.0.to_be_bytes());
            digest.update(head.erasure_fingerprint());
        }
        digest.finalize().into()
    }

    /// Keeps the signed entries of each owner whose rows it owned at the cut before the query merges the owner runs.
    async fn placed_sections(&self, key: &SectionKey, range: &KeyRange, budget: &mut ReadBudget) -> Result<Vec<IndexSections>> {
        let placed = self.placed.as_ref().ok_or_else(missing_rank_owner)?;
        let tables = BTreeSet::from([key.table.clone()]);
        let mut parts = Vec::with_capacity(placed.heads.len());
        for (owner, head) in &placed.heads {
            if placed.home_tables.contains(&key.table) && *owner != ShardId::HOME { continue; }
            let captured = OrderedRanges::open(head, self.storage, at_owner(head, self.cut), &tables).await?;
            let sections = captured.index_sections(key, range, &self.derivation, budget).await?;
            let mut refused = None;
            let owned = |entry: &rtdb_index::section::SignedEntry| {
                let (place, _) = split_ordered_place(&entry.key).ok_or_else(|| {
                    Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "A signed index entry names no place")
                })?;
                self.owns_version(*owner, &key.table, &place, entry.version)
            };
            let kept = sections.retaining(|entry| match owned(entry) {
                Ok(kept) => kept,
                Err(error) => {
                    refused.get_or_insert(error);
                    false
                }
            });
            if let Some(error) = refused { return Err(error); }
            parts.push(kept);
        }
        Ok(parts)
    }
}

/// Retains the owners' cuts through answer projection.
pub(crate) struct RankedPin(Arc<RankedCut>);

impl std::fmt::Debug for RankedPin {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.debug_tuple("RankedPin").field(&self.0.version()).finish()
    }
}

/// The passive ranked view binds each name to one admitted owner for the life of the query.
struct RoutedRank {
    cut: Arc<RankedCut>,
    primary: SectionKey,
    /// Every owner of each place the read selected, at the cut.
    owners: BTreeMap<Vec<u8>, BTreeSet<ShardId>>,
    heads: BTreeMap<ShardId, CapturedHead>,
}

enum RankedViews {
    Local(LocalRankedSections<IndexSections>),
    Routed {
        cut: Arc<RankedCut>,
        /// The first projection lives on the cut. Other projections are repaired under its existing pins.
        additional: Option<BTreeMap<ShardId, IndexSections>>,
        admitted: BTreeMap<ShardId, BTreeSet<VersionId>>,
    },
}

impl RankedSectionViews for RankedViews {
    fn sources<'a>(&'a self, places: &'a BTreeSet<Vec<u8>>) -> Vec<RankedSectionsAtPlace<'a>> {
        match self {
            Self::Local(sections) => sections.sources(places),
            Self::Routed { cut, additional, admitted } => routed_sources(cut, additional.as_ref(), admitted)
                .into_iter().map(|(_, source)| source)
                .filter(|source| places.contains(source.place)).collect(),
        }
    }
}

fn routed_sources<'a>(
    cut: &'a RankedCut, additional: Option<&'a BTreeMap<ShardId, IndexSections>>,
    admitted: &'a BTreeMap<ShardId, BTreeSet<VersionId>>,
) -> Vec<(ShardId, RankedSectionsAtPlace<'a>)> {
    match additional {
        None => cut.sources(admitted),
        Some(parts) => parts.iter().flat_map(|(owner, sections)| {
            cut.places_of(*owner).into_iter().flatten().map(move |place| (*owner, RankedSectionsAtPlace {
                place,
                sections: sections.read().with_admitted_versions(admitted.get(owner)),
            }))
        }).collect(),
    }
}

fn missing_rank_owner() -> Anomaly {
    Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "The ranked cut does not hold a selected place's owner")
}

fn membership_time_mismatch() -> Anomaly {
    Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "Membership routing and the held read disagree on the frame time")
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
        if self.ranked.is_none() && self.placed_read(&key.table) {
            return self.placed_sections(key, range, budget).await;
        }
        Ok(vec![self.sections(key, range, &[], budget).await?])
    }
}

impl SectionSource for DurableSections<'_> {
    type RankedSections = RankedViews;

    fn text_statistics(
        &self, key: &SectionKey, place: &[u8], terms: &[&[u8]], access: rtdb_value::labels::RowAccess<'_>, limit: usize,
    ) -> std::result::Result<Option<rtdb_index::text::epochs::PublishedStatistics>, rtdb_index::text::epochs::PartitionLimit> {
        if let Some(ranked) = &self.ranked {
            // A place's published statistics are its anchor cell's owner's at the cut: for a place several shards own, the
            // history only the anchor advances from every owner's exact partials, never summed or recounted here (SHARD-v2 R57
            // §3.1).
            let Some(owner) = ranked.cut.anchor_of(place) else { return Ok(None) };
            let Some(head) = ranked.heads.get(&owner) else { return Ok(None) };
            let erasures = rtdb_fold_persisted::read::masks(head.fold());
            return text_statistics(head.fold(), &erasures, self.cut, key, place, terms, access, limit);
        }
        self.range.text_statistics(key, place, terms, access, limit)
    }

    fn text_statistics_label(&self, label: &[u8]) -> Result<[u8; 32]> {
        Ok(self.range.text_statistics_label(label))
    }

    fn kept_erased_total(&self, key: &SectionKey, place: &[u8], valid_until: Timestamp) -> Result<rtdb_index::total::KeptTotal> {
        if let Some(placed) = self.placed.as_ref().filter(|_| self.placed_read(&key.table)) {
            // The residue of a place is the sum of the partials of every owner it had at the cut (SHARD-v2 R57 §3.1): each
            // owner's kept counts over time, own and absorbed, merged by admission time, never one owner's alone.
            let mut merged: BTreeMap<Timestamp, u64> = BTreeMap::new();
            for owner in self.owners_of(&key.table, place)? {
                let head = placed.heads.get(&owner).ok_or_else(missing_rank_owner)?;
                for (at, count) in head.fold().meta.kept_count_timeline(key, place, (self.cut.system_time, self.cut.basis.position())) {
                    *merged.entry(at).or_default() += count;
                }
            }
            return rtdb_index::total::kept_total(merged.into_iter(), valid_until);
        }
        self.range.kept_erased_total(key, place, valid_until)
    }

    fn kept_erased_places<'a>(&'a self, key: &'a SectionKey) -> impl Iterator<Item = &'a [u8]> {
        if let Some(placed) = self.placed.as_ref().filter(|_| self.placed_read(&key.table)) {
            let cut = (self.cut.system_time, self.cut.basis.position());
            let places = placed.heads.iter().flat_map(move |(owner, head)| {
                head.fold().meta.kept_erased_places(key, cut)
                    // Listed once, at the first owner of the place: each owner of a split place holds a partial of it.
                    .filter(move |place| self.owners_of(&key.table, place).is_ok_and(|owners| owners.first() == Some(owner)))
            });
            return Box::new(places) as Box<dyn Iterator<Item = &'a [u8]> + 'a>;
        }
        Box::new(self.range.kept_erased_places(key)) as Box<dyn Iterator<Item = &'a [u8]> + 'a>
    }

    fn grouped_carries(
        &self, key: &SectionKey, prefix: &[u8], valid_until: Timestamp, width: usize,
    ) -> Result<(rtdb_index::section::WideSummary, Option<Timestamp>)> {
        let Some(placed) = self.placed.as_ref().filter(|_| self.placed_read(&key.table)) else {
            return self.range.grouped_carries(key, prefix, valid_until, width);
        };
        let (place, _) = split_ordered_place(prefix).ok_or_else(missing_rank_owner)?;
        let mut total = rtdb_index::section::WideSummary::zero(width);
        let mut next = None;
        for owner in self.owners_of(&key.table, &place)? {
            let head = placed.heads.get(&owner).ok_or_else(missing_rank_owner)?;
            let (summary, boundary) = head.fold().meta.grouped_carries_at(key, prefix, self.cut, valid_until, width)?;
            total = total.add_expiry(&summary)?;
            next = next.into_iter().chain(boundary).min();
        }
        Ok((total, next))
    }

    fn generation(&self, table: &TableRef) -> u64 { self.range.generation(table) }

    async fn stage_progress(&self, key: &SectionKey) -> Result<StageProgress> {
        let position = self.cut.basis.position();
        let coverage = if self.placed_read(&key.table) {
            let placed = self.placed.as_ref().ok_or_else(missing_rank_owner)?;
            let mut owners = placed.heads.values();
            let mut coverage = owner_coverage(owners.next().ok_or_else(missing_rank_owner)?, key, position).await?;
            for head in owners {
                coverage = coverage.and(owner_coverage(head, key, position).await?);
            }
            coverage
        } else {
            owner_coverage(self.head, key, position).await?
        };
        Ok(StageProgress {
            coverage: SectionCoverage { held: coverage.held, missing: coverage.missing, owners: coverage.owners },
            stall_code: coverage.stalled.map(|failure| failure.code.to_string()),
        })
    }

    fn applied_version(&self) -> Option<rtdb_value::coord::Version> { Some(self.head.cut().basis.version()) }

    async fn admit_empty_range_history(&self, key: &SectionKey, _range: &KeyRange, after: rtdb_value::coord::Version) -> Result<()> {
        if !self.head.shard_placement().is_absent() {
            return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "The hash interval has no historical owner certificate"));
        }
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
        if let Some(placed) = self.placed.as_ref().filter(|_| self.placed_read(&table)) {
            // Each owner answers for the places it owned at the cut: an entry of a place that moved away stays in the giver's head.
            let tables = BTreeSet::from([table.clone()]);
            let mut found = Vec::new();
            for (owner, head) in &placed.heads {
                let captured = OrderedRanges::open(head, self.storage, at_owner(head, self.cut), &tables).await?;
                let seek = seek_limited_ranges(&captured, &table, ranges.clone(), wanted, budget).await?;
                for range in &seek { complete_places(range.len())?; }
                for (id, history) in seek.into_iter().flatten() {
                    if wanted.is_some() && index == KeyIndex::Units {
                        // Keep the owner's full key prefix. Row hydration checks current cell ownership before delivery.
                        if captured.visible(&table, &history).is_some() && let EntityId::Binary(bytes) = id {
                            found.push(bytes);
                        }
                        continue;
                    }
                    if rtdb_typed::seek::is_held_units(&table) {
                        let Some(event) = captured.visible(&table, &history) else { continue; };
                        let StoredOperation::Put(cells) = &event.operation else { continue; };
                        let (source, key) = rtdb_tx::typed::hold_places::hold_source_cells(cells).ok_or_else(missing_rank_owner)?;
                        if self.owns_held_source(*owner, &source, &key)? && let EntityId::Binary(bytes) = id {
                            found.push(bytes);
                        }
                        continue;
                    }
                    if index == KeyIndex::Units && captured.visible(&table, &history).is_none() { continue; }
                    let EntityId::Binary(bytes) = id else { continue };
                    let place = match index {
                        KeyIndex::Places => split_ordered_place(&bytes).map(|(place, _)| place),
                        KeyIndex::Units => rtdb_typed::seek::unit_row(&bytes).and_then(|row| split_key(&row).map(|(place, _)| place.to_vec())),
                    };
                    if let Some(place) = place && !self.owned_by(*owner, &table, &place)? { continue; }
                    found.push(bytes);
                }
            }
            return Ok(found);
        }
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
        let Some(ranked) = &self.ranked else {
            let table = def.def.table.table_ref();
            let Some(placed) = self.placed.as_ref().filter(|_| self.placed_read(&table)) else {
                let mut rows = seek_rank_rows(self.head, &self.range, self.cut, self.scope, def, ranges, live_at.unwrap_or(self.cut.system_time), budget).await?;
                if let Some(window) = self.owner_window {
                    for group in &mut rows {
                        group.retain(|(version, _)| window.contains(Cell::At(Iid(version.iid).cell())));
                    }
                }
                return Ok(rows);
            };
            // A range of one place is its owner's; a range of no one place, every owner's, whose rows are kept where the
            // owner owned their place at the cut.
            let tables = BTreeSet::from([table.clone()]);
            let held = def.def.table.is_legal_hold() && placed.held_units;
            let mut found = Vec::new();
            for (owner, head) in &placed.heads {
                if !held && placed.home_tables.contains(&table) && *owner != ShardId::HOME { continue; }
                let mut mine = Vec::new();
                for range in &ranges {
                    match split_key(&range.0) {
                        Some((place, _)) if !held && !self.owned_by(*owner, &table, place)? => {}
                        _ => mine.push(range.clone()),
                    }
                }
                if mine.is_empty() { continue; }
                let captured = OrderedRanges::open(head, self.storage, at_owner(head, self.cut), &tables).await?;
                let rows = seek_rank_rows(head, &captured, self.cut, self.scope, def, mine, live_at.unwrap_or(self.cut.system_time), budget).await?;
                for group in rows {
                    let mut kept = Vec::with_capacity(group.len());
                    for (version, row) in group {
                        if self.owns_delivered(*owner, &table, held, &row, version)? { kept.push((version, row)); }
                    }
                    found.push(kept);
                }
            }
            return Ok(found);
        };
        let mut by_owner = BTreeMap::<_, Vec<_>>::new();
        for range in ranges {
            let (place, _) = split_key(&range.0).ok_or_else(missing_rank_owner)?;
            for owner in ranked.owners.get(place).ok_or_else(missing_rank_owner)? {
                by_owner.entry(*owner).or_default().push(range.clone());
            }
        }
        let tables = BTreeSet::from([def.def.table.table_ref()]);
        let mut found = Vec::new();
        for (owner, ranges) in by_owner {
            let head = ranked.heads.get(&owner).ok_or_else(missing_rank_owner)?;
            let captured = OrderedRanges::open(head, self.storage, at_owner(head, self.cut), &tables).await?;
            let rows = seek_rank_rows(head, &captured, self.cut, self.scope, def, ranges, live_at.unwrap_or(self.cut.system_time), budget).await?;
            found.extend(rows);
        }
        Ok(found)
    }

    fn reads_point_cells(&self, table: &TableRef) -> bool {
        self.placed_read(table) && !self.head.row_iids(table).class().is_home()
    }

    async fn primary_rows(&self, def: &Defined, ranges: &[RowRange], limit: NonZeroUsize, budget: &mut ReadBudget) -> Result<RowWindow> {
        let table = def.def.table.table_ref();
        let mut window = RowWindow::new(limit);
        let wanted = limit.get() + 1;
        let visibility = visibility_at_cut(self.head, &table, self.cut.basis);
        let access = self.scope.for_table(visibility.is_some());
        let visible = |cells: &StructFields<Value>| access.admits(visibility.and_then(|column| column.label(cells)));
        let tables = BTreeSet::from([table.clone()]);
        let Some(placed) = self.placed.as_ref().filter(|_| self.placed_read(&table)) else {
            let mut allowance = RowWindowAllowance::new(limit);
            for range in ranges {
                let Some(remaining) = NonZeroUsize::new(wanted - window.keys_examined) else { break; };
                let keys = byte_range(range.keys.clone())?;
                let found = self.range.seek_row_window(&table, &keys, range.reverse, remaining, &mut allowance, budget).await?;
                window.keys_examined += found.len();
                for (id, events) in found {
                    let EntityId::Binary(key) = &id else { return Err(not_typed(&def.def.table)); };
                    window.set_frontier(key.clone());
                    visit_row_versions(&self.range, self.cut, self.cut.system_time, def, &id, &events, visible, |version, row| {
                        budget.charge(row.0.charged_bytes() as u64)?;
                        window.push(version, row)
                    }).await?;
                }
            }
            return Ok(window);
        };
        // A range of a placed table lies at every owner of its cells at the pinned cut (SHARD-v2 R57 §3): each owner seeks its own
        // bounded window at its root under the one pinned cut, with an allowance of its own for the page, and the page reads the
        // prefix every owner vouches for ([`rtdb_shard::merge_key_frontiers`]). A range one owner holds is that owner's window.
        let held = def.def.table.is_legal_hold() && placed.held_units;
        let mut opened: BTreeMap<ShardId, OrderedRanges<'_>> = BTreeMap::new();
        let mut allowances: BTreeMap<ShardId, RowWindowAllowance> = BTreeMap::new();
        for range in ranges {
            let Some(remaining) = NonZeroUsize::new(wanted - window.keys_examined) else { break; };
            let owners: BTreeSet<ShardId> = match &range.place {
                Some(place) if !held => {
                    let iids = self.head.row_iids(&table);
                    if !iids.class().is_home()
                        && let Some((key_place, id)) = split_key(&range.keys.0)
                        && key_place == place.as_slice()
                        && range.keys == rtdb_typed::seek::row_point(&range.keys.0)
                    {
                        let (reads, _) = self.shard_read.ok_or_else(missing_rank_owner)?;
                        let cell = point_cell(self.head, &table, key_place, id)?;
                        BTreeSet::from([reads.owner_at(Cell::At(cell), self.cut.basis.version())?.shard])
                    } else {
                        self.owners_of(&table, place)?
                    }
                },
                _ => placed.heads.keys().copied()
                    .filter(|owner| held || !placed.home_tables.contains(&table) || *owner == ShardId::HOME).collect(),
            };
            let keys = byte_range(range.keys.clone())?;
            let mut frontiers = Vec::with_capacity(owners.len());
            let mut events_at: BTreeMap<(ShardId, Vec<u8>), (EntityId, Vec<StoredEvent>)> = BTreeMap::new();
            for owner in owners {
                if !opened.contains_key(&owner) {
                    let head = placed.heads.get(&owner).ok_or_else(missing_rank_owner)?;
                    opened.insert(owner, OrderedRanges::open(head, self.storage, at_owner(head, self.cut), &tables).await?);
                }
                let captured = opened.get(&owner).expect("opened above");
                let allowance = allowances.entry(owner).or_insert_with(|| RowWindowAllowance::new(limit));
                let found = captured.seek_row_window(&table, &keys, range.reverse, remaining, allowance, budget).await?;
                let exhausted = found.len() < remaining.get();
                let mut owned = Vec::with_capacity(found.len());
                for (id, events) in found {
                    let EntityId::Binary(key) = &id else { return Err(not_typed(&def.def.table)); };
                    owned.push(key.clone());
                    events_at.insert((owner, key.clone()), (id, events));
                }
                frontiers.push(rtdb_shard::OwnerKeys { shard: owner, keys: owned, exhausted });
            }
            let merged = rtdb_shard::merge_key_frontiers(frontiers, range.reverse, remaining)?;
            window.keys_examined += merged.keys.len();
            for (key, holders) in merged.keys {
                window.set_frontier(key.clone());
                for owner in holders {
                    let (id, events) = events_at.remove(&(owner, key.clone())).expect("a merged key's holder returned it");
                    let captured = opened.get(&owner).expect("a holder's root was opened");
                    visit_row_versions(captured, self.cut, self.cut.system_time, def, &id, &events, visible, |version, row| {
                        if !self.owns_delivered(owner, &table, held, &row, version)? { return Ok(()); }
                        budget.charge(row.0.charged_bytes() as u64)?;
                        window.push(version, row)
                    }).await?;
                }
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
        if self.ranked.is_none() && self.placed_read(&key.table) {
            let parts = self.placed_sections(key, range, budget).await?;
            return IndexSections::union(parts).ok_or_else(missing_rank_owner);
        }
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
        let Some(ranked) = &self.ranked else { return self.range.vector_routers(budget).await };
        let mut routers = Vec::new();
        for (&owner, head) in &ranked.heads {
            let captured = OrderedRanges::open(head, self.storage, at_owner(head, self.cut), &BTreeSet::new()).await?;
            let held = captured.vector_routers(budget).await?;
            // Each owner's router of a place is its own (SHARD-v2 R57 §3): the read routes through every owner's at the cut.
            routers.extend(held.into_iter().filter(|router| ranked.owners.get(&router.generation.id().scope.place).is_some_and(|owners| owners.contains(&owner))));
        }
        Ok(routers)
    }

    async fn open_ranked(&mut self, key: &SectionKey, places: &BTreeSet<Vec<u8>>, budget: &mut ReadBudget) -> Result<()> {
        if places.is_empty() || self.head.shard_placement().is_absent() { return Ok(()) };
        let (reads, admission) = self.shard_read.ok_or_else(missing_rank_owner)?;
        admission.require_cut(self.cut.basis.position())?;
        let mut bounds = places.iter().map(|place| prefix_range(ordered_place(place)));
        let first = bounds.next().expect("nonempty selection");
        let range = bounds.fold(first, |(lo, hi), (next_lo, next_hi)| (lo.min(next_lo), hi.max(next_hi)));
        let storage = ShardSections::new(Arc::clone(self.storage.engine_files()), Arc::clone(budget.0.reservation().budget()));
        // Each place name lies where its table's placement puts it: the one placer, over this head's catalog.
        let head = self.head;
        let locate = move |table: &TableRef, name: &[u8]| head.row_iids(table).place(&EntityId::Binary(name.to_vec()));
        let cut = reads.ranked_cut(places, &locate, self.cut.basis.version(), &storage, key, &range).await?;
        let mut heads = BTreeMap::new();
        let mut owners: BTreeMap<Vec<u8>, BTreeSet<ShardId>> = BTreeMap::new();
        for part in cut.pinned().parts() {
            let owner = part.shard();
            let head = CapturedHead::from(part.head().clone());
            let head = admission.admit_owner(&head);
            rtdb_fold_persisted::read::check_erasure_pending(
                head.fold(), at_owner(&head, self.cut), std::slice::from_ref(&key.table),
            ).await?;
            heads.insert(owner, head);
            for place in cut.places_of(owner).into_iter().flatten() {
                owners.entry(place.clone()).or_insert_with(BTreeSet::new).insert(owner);
            }
        }
        self.ranked = Some(RoutedRank { cut: Arc::new(cut), primary: key.clone(), owners, heads });
        Ok(())
    }

    fn finish_ranked(&mut self) {
        if let Some(rank) = self.ranked.take() { self.ranked_pins.push(RankedPin(rank.cut)); }
    }

    async fn ranked_sections(
        &self, key: &SectionKey, range: &KeyRange, places: &BTreeSet<Vec<u8>>,
        routers: &[CommittedRouter], budget: &mut ReadBudget,
    ) -> Result<RankedViews> {
        let Some(rank) = &self.ranked else {
            return self.sections(key, range, routers, budget).await
                .map(|sections| RankedViews::Local(LocalRankedSections(sections)));
        };
        let additional = if rank.primary == *key { None } else {
            let owners = places.iter().map(|place| rank.owners.get(place).cloned().ok_or_else(missing_rank_owner))
                .collect::<Result<Vec<_>>>()?.into_iter().flatten().collect::<BTreeSet<_>>();
            let storage = ShardSections::new(Arc::clone(self.storage.engine_files()), Arc::clone(budget.0.reservation().budget()));
            let mut sections = BTreeMap::new();
            for owner in owners {
                let part = rank.cut.pinned().part(owner).ok_or_else(missing_rank_owner)?;
                sections.insert(owner, part.index(&storage, key, range).await?);
            }
            Some(sections)
        };
        let mut admitted: BTreeMap<ShardId, BTreeSet<VersionId>> = BTreeMap::new();
        let empty = BTreeMap::new();
        for (owner, source) in routed_sources(&rank.cut, additional.as_ref(), &empty) {
            if !places.contains(source.place) { continue; }
            let head = rank.heads.get(&owner).ok_or_else(missing_rank_owner)?;
            let masks = rtdb_fold_persisted::read::masks(head.fold());
            if masks.table(&key.table).is_none() { continue; }
            let allowed = admitted.entry(owner).or_default();
            let place_range = prefix_range(ordered_place(source.place));
            for entry in source.sections.entries(&place_range, ScanDirection::Forward) {
                if !rtdb_fold_persisted::index::hidden(&masks, &key.table, &entry.version) && allowed.insert(entry.version) {
                    budget.charge(2 * std::mem::size_of::<VersionId>() as u64)?;
                }
            }
        }
        Ok(RankedViews::Routed { cut: Arc::clone(&rank.cut), additional, admitted })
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
            rows.extend(row_versions(captured, cut, live_at, def, &id, &events, visible).await?);
        }
        entries.push(rows);
    }
    Ok(entries)
}

/// The typed version slices this captured cut sees, before any query-specific filter or projection.
async fn row_versions(
    captured: &OrderedRanges<'_>, cut: Cut, live_at: Timestamp, defined: &Defined, id: &EntityId, events: &[StoredEvent],
    visible: impl Fn(&StructFields<Value>) -> bool,
) -> Result<Vec<(VersionId, AdapterRow)>> {
    let mut rows = Vec::new();
    visit_row_versions(captured, cut, live_at, defined, id, events, visible, |version, row| {
        rows.push((version, row));
        Ok(())
    }).await?;
    Ok(rows)
}

async fn visit_row_versions(
    captured: &OrderedRanges<'_>, cut: Cut, live_at: Timestamp, defined: &Defined, id: &EntityId, events: &[StoredEvent],
    visible: impl Fn(&StructFields<Value>) -> bool, mut visit: impl FnMut(VersionId, AdapterRow) -> Result<()>,
) -> Result<()> {
    let EntityId::Binary(id) = id else { return Err(not_typed(&defined.def.table)) };
    let table = defined.def.table.table_ref();
    let own = cut.basis.database_id();
    let mut covered = Vec::new();
    for event in captured.history(&table, events) {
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
        origin: None, commit_position: 0, key_check: None, entity_key: None, iid: Iid([3; 16]),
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
