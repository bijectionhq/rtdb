//! The adapter's typed read (`dev/architecture/transaction.md`): each query's rows sought at its places alone, at one
//! admitted cut, through the table's key index (a place's rows are one key range) and, for a place family, the table's
//! places index; each row's versions visible there resolved against the table's definition, and the query answered
//! over them. No read scans a table, and nothing outside the queried places decides an answer or the read's estimate.
//! A query naming no place and no family selects every place, which admission grants the writer epoch alone: its
//! table is sought whole, as one key range.
//!
//! A query whose filter requires `_units` to contain a unit ([`index::sought_unit`]) seeks that unit's `units` entries
//! instead, at every place at once, then reads by point the rows they name at its places.
//! Otherwise a query whose filter pins the leading columns of a declared ordered index by equality or membership
//! ([`index::read_seek`]) reads that index's entries asserted at the cut at its places (its head and file sections, the
//! one read path, `rtdb_fold_persisted::index::repaired_sections_at`, which derives a missing or damaged file section
//! again from the file's rows), then reads the rows they name by point. An entry names
//! exactly a version visible at the cut, and every query applies its whole filter, so an answer is the one the place
//! seek gives.
//!
//! The lineage's erase ledgers apply as they do to every read: an erased version reads as absent. A row whose
//! `_expires` has passed at the cut reads as absent.
//!
//! Each sought key resolves to the versions visible at the cut alone (`rtdb_fold_persisted::persisted::seek_ranges`), so
//! a point read of a key written many times costs its visible valid-time timeline, one version for a table without
//! valid time, not its retained history.

use std::{cmp::Ordering, collections::{BTreeMap, BTreeSet, BinaryHeap}, sync::Arc};

use async_trait::async_trait;
use rtdb_value::index_key::{KeyRange, split_ordered_place, successor};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use crate::{feeds::{AdapterChanges, AdapterChangesRequest}};
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_cell::database_handle::{read_capture::CapturedHead, visibility::visibility_at};
use rtdb_value::labels::{ReaderScope, RowAccess};
use rtdb_value::coord::TimedCut as Cut;
use rtdb_cell::database_handle::ordered_reads::{OrderedRanges, OrderedSeek, ScanDirection, SectionKey};
use rtdb_cell::database_handle::delivery::{AnswerRead, DeliveryGrant};
use rtdb_cell::database_handle::read_files::{DatabaseFiles, ReadBudget};
use rtdb_tx::typed::{
    cells,
    derive::{RoutedDerivation, TypedDerivation, VersionId, ordered_keys, ordered_slices, section_key, version_of},
    index::{self, Index, ReadSeek},
    model::{Defined, IndexKind, Row, TableDef, TableName, Value as TypedValue, held_table},
    filter::{Keyset, ValidSelect},
    query::{AggregateFold, AggregateFragment, Answer, Nearness, Query, ReadFootprint, SectionCursor, SectionPosition,
        Shape, SpatialProbe, VectorCandidate, VectorCandidates, VectorRanking, VectorStatistics, effective_limit},
    ranked_sections::RankedSectionsAtPlace,
    routers::CommittedRouter,
    text::{Document, Hit, TextRead},
    witness::DerivedFootprint,
};
use rtdb_value::place::{family_of, row_key, split_key};
use rtdb_value::{error::{Anomaly, Result}, id::{EntityId, TableRef, TypedRange}, ordered::StructFields, time::Interval, value::Value, coord::Cut as Basis};

/// A row's read-local origin.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdapterOrigin {
    /// The position in this database's log, or the ancestor's log when accompanied by its id.
    Committed { database: Option<[u8; 16]>, position: u64 },
    Staged,
}

pub type AdapterRow = (Row, AdapterOrigin);

/// The work of a read over one table: the pages and versions its seeks at the queried places decoded. Only a query
/// selecting every place reads a table whole, so no other figure counts rows at another place.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdapterWork {
    pub ordered_pages: u64,
    pub ordered_versions: u64,
}

/// One query's answer, with the definition of the table it read.
#[derive(Clone, Debug, PartialEq)]
pub struct TypedAnswer {
    pub def: TableDef,
    pub visibility_column: Option<String>,
    pub answer: Answer<AdapterRow>,
    /// The signed ranges used by an ordered page or an index-served aggregate.
    pub section_footprint: Option<ReadFootprint>,
}

impl TypedAnswer {
    pub fn read_footprint(&self) -> Option<&ReadFootprint> {
        match &self.answer {
            Answer::Ranked(page) | Answer::Nearest { page, .. } | Answer::Fused { page, .. } => Some(&page.footprint),
            _ => self.section_footprint.as_ref(),
        }
    }
}

/// The answer of each query at one cut, with the census register in force there, and when asked for, the SHA-256 of
/// the stored frame committed at the cut's position (none at position zero, whose anchor is the genesis).
/// `work` is read off the same view as the answers, for each table read.
#[derive(Debug)]
pub struct AdapterRows {
    pub cut: Cut,
    pub incarnation: u64,
    /// One owner can supply complete ordered commit evidence for this cut.
    pub local_sections: bool,
    pub register: rtdb_format::census::CensusRegister,
    pub answers: Vec<TypedAnswer>,
    pub frame_digest: Option<[u8; 32]>,
    pub exact_seal: Option<rtdb_log::writer_seal::WriterSeal>,
    pub work: BTreeMap<TableRef, AdapterWork>,
    /// Holds the read's memory admission through response projection.
    pub memory: Arc<ReadBudget>,
}

pub const UNKNOWN_TABLE: &str = "rtdb/unknown-table";
pub const INVALID_PREDICATE: &str = "rtdb.adapter/invalid-predicate";

/// Answers `queries` at the head, or at the applied position `at` within the history window.
pub async fn read_typed(head: &CapturedHead, storage: &DatabaseFiles, queries: &[Query], at: Option<u64>, scope: &ReaderScope) -> Result<AdapterRows> {
    let cut = rtdb_cell::database_handle::ordered_reads::adapter_read_cut(head, storage, at).await?;
    let register = match at {
        Some(position) => head.census_register_at(position).clone(),
        None => head.census_register().clone(),
    };
    read_typed_at(head, storage, queries, cut, register, scope).await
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
) -> Result<rtdb_cell::database_handle::ordered_reads::OrderedHistories> {
    let ranges = ranges.into_iter().map(byte_range).collect::<Result<Vec<_>>>()?;
    let seeks: Vec<_> = ranges.iter().map(|range| OrderedSeek { range, reverse: false, wanted: None }).collect();
    captured.seek(table, &seeks, admission).await
}

pub(crate) async fn read_typed_at(
    head: &CapturedHead, storage: &DatabaseFiles, queries: &[Query], cut: Cut,
    register: rtdb_format::census::CensusRegister, scope: &ReaderScope,
) -> Result<AdapterRows> {
    let registry = cells::definitions();
    let names: BTreeSet<TableName> = queries.iter().map(|query| query.predicate.table.clone()).collect();
    let visible_table = |name: &TableName| {
        scope.for_table(visibility_at(head, &name.table_ref(), cut.system_time).is_some()) != RowAccess::Hidden
    };
    let mut opened: BTreeSet<TableRef> = names.iter().filter(|name| visible_table(name)).map(TableName::table_ref).collect();
    opened.extend(queries.iter()
        .filter(|query| visible_table(&query.predicate.table)
            && (!query.predicate.families.is_empty() || (query.predicate.every_place()
                && (is_section_query(query) || matches!(query.shape, Shape::Rows { .. } | Shape::Count | Shape::Aggregate { .. })))))
        .map(|query| Index::Places.of(&query.predicate.table)));
    opened.insert(registry.clone());
    let captured = OrderedRanges::open(head, storage, cut, &opened).await?;
    let mut admission = storage.read_budget()?;
    let definitions = registered(&captured, &mut admission).await?;
    let staged_additions = queries.iter().map(|query| {
        let defined = definitions.get(&query.predicate.table).ok_or_else(|| unknown_table(&query.predicate.table))?;
        query.check(&defined.def).map_err(invalid_predicate)?;
        if let Shape::Text { after: Some(after), .. } | Shape::Fuse { after: Some(after), .. }
            | Shape::Spatial { after: Some(after), .. } = &query.shape
            && after.cut != cut.basis
        {
            return Err(invalid_predicate("The ranked cursor names another cut"));
        }
        let visibility = visibility_at(head, &defined.def.table.table_ref(), cut.system_time);
        let access = scope.for_table(visibility.is_some());
        let additions = query.staged.additions(cut.system_time.0);
        let additions = match access {
            RowAccess::All => additions.collect(),
            RowAccess::Hidden => Vec::new(),
            RowAccess::Labels(_) => {
                let mut visible = Vec::new();
                for row in additions {
                    let stored = cells::cells(row)?;
                    if access.admits(visibility.and_then(|column| column.label(&stored))) {
                        visible.push(row);
                    }
                }
                visible
            }
        };
        Ok(additions)
    }).collect::<Result<Vec<_>>>()?;
    let ordered_queries: BTreeMap<_, _> = queries.iter().enumerate().filter_map(|(number, query)| {
        if !query.staged.is_empty() { return None; }
        let def = &definitions.get(&query.predicate.table)?.def;
        let visibility = visibility_at(head, &query.predicate.table.table_ref(), cut.system_time);
        let access = scope.for_table(visibility.is_some());
        let plan = match &query.shape {
            Shape::Rows { order, after, .. } => {
                if access != RowAccess::All { return None; }
                let mut ordered = index::ordered_page(def, &query.predicate, order, after.as_ref())?;
                if let Some(SectionCursor { position: SectionPosition::Rows { suffix, place }, .. }) = &query.section_after {
                    ordered.after_candidate(suffix.clone(), place.clone());
                }
                OrderedQuery::Rows(ordered)
            }
            Shape::Count | Shape::Aggregate { .. } => {
                let labels = match access {
                    RowAccess::All => None,
                    RowAccess::Hidden => return None,
                    RowAccess::Labels(labels) => Some((visibility?.column.as_str(), labels)),
                };
                OrderedQuery::Aggregate(index::aggregate_index(def, query, labels)?)
            }
            _ => return None,
        };
        Some((number, plan))
    }).collect();
    for (number, query) in queries.iter().enumerate() {
        if query.section_after.is_some() && !ordered_queries.contains_key(&number) {
            return Err(invalid_predicate("No ordered plan serves this section cursor"));
        }
    }
    let page_cut = SectionPageCut {
        cut, scope: scope.read_fingerprint(), erasures: head.erasure_fingerprint(),
        incarnation: head.incarnation_at(head.cut().basis.position()),
    };
    let remaining = queries.iter().enumerate().filter(|(number, query)| {
        !ordered_queries.contains_key(number) && visible_table(&query.predicate.table)
    }).map(|(_, query)| query);
    let seeks = ordered_seeks(&captured, remaining, &definitions);
    let entry_tables: BTreeSet<TableRef> = seeks.values().flatten().flatten()
        .filter_map(|seek| match &seek.key { EntryKey::Units { .. } => Some(seek.table.clone()), EntryKey::Ordered { .. } => None }).collect();
    let indexed = if entry_tables.is_empty() { None } else { Some(OrderedRanges::open(head, storage, cut, &entry_tables).await?) };
    let mut rows: BTreeMap<TableName, Vec<AdapterRow>> = BTreeMap::new();
    let mut work = BTreeMap::new();
    let mut section_answers = BTreeMap::new();
    let derivation = TypedDerivation { definitions: definitions.clone() };
    for name in &names {
        let defined = definitions.get(name).ok_or_else(|| unknown_table(name))?;
        let table = name.table_ref();
        let visibility = visibility_at(head, &table, cut.system_time);
        let access = scope.for_table(visibility.is_some());
        let visible = |cells: &StructFields<Value>| access.admits(visibility.and_then(|column| column.label(cells)));
        let selected: Vec<_> = queries.iter().enumerate().filter(|(_, query)| query.predicate.table == *name).collect();
        if access == RowAccess::Hidden {
            for &(number, query) in &selected {
                match &query.shape {
                    Shape::Text { .. } => {
                        let window = query.text_window::<AdapterOrigin>(cut, [0; 32], [0; 32]).map_err(invalid_predicate)?;
                        section_answers.insert(number, (Answer::Ranked(window.finish()), None));
                    }
                    Shape::Spatial { .. } => {
                        let window = query.spatial_window::<AdapterOrigin>(cut, [0; 32], (page_cut.scope, page_cut.erasures))
                            .map_err(invalid_predicate)?;
                        section_answers.insert(number, (Answer::Ranked(window.finish()), None));
                    }
                    Shape::Vector { .. } => {
                        let (_, ranking) = query.vector_rank::<AdapterOrigin>(&defined.def, cut, [0; 32]).map_err(invalid_predicate)?;
                        section_answers.insert(number, (ranking.finish(), None));
                    }
                    Shape::Fuse { .. } => {
                        let (text, vector) = query.fuse_components();
                        let empty = text.text_window::<AdapterOrigin>(cut, [0; 32], [0; 32]).map_err(invalid_predicate)?.finish();
                        let (_, ranking) = vector.vector_rank::<AdapterOrigin>(&defined.def, cut, [0; 32]).map_err(invalid_predicate)?;
                        let Answer::Nearest { page, served } = ranking.finish() else { unreachable!() };
                        let answer = query.fuse_rank(cut, [0; 32], empty, page, served).map_err(invalid_predicate)?;
                        section_answers.insert(number, (answer, None));
                    }
                    Shape::Total { index, .. } => {
                        let Some(IndexKind::Total { sums, .. }) = defined.def.index(index).map(|index| &index.kind) else {
                            return Err(invalid_predicate("No total projection"));
                        };
                        section_answers.insert(number, (Answer::Total { count: 0, sums: vec![0; sums.len()] }, None));
                    }
                    _ => {}
                }
            }
            rows.insert(name.clone(), Vec::new());
            continue;
        }
        let families: BTreeSet<Vec<u8>> = selected.iter().flat_map(|(_, query)| query.predicate.families.iter().cloned()).collect();
        let all_section_places = selected.iter().any(|(number, query)| {
            query.predicate.every_place() && (is_section_query(query) || match ordered_queries.get(number) {
                Some(OrderedQuery::Rows(_)) => true,
                Some(OrderedQuery::Aggregate(plan)) => plan.window.is_restricted(),
                None => false,
            })
        });
        let mut pages = 0u64;
        let mut versions = 0u64;
        let mut members = BTreeSet::new();
        if all_section_places || !families.is_empty() {
            let ranges = if all_section_places { vec![index::whole_range()] }
                else { families.iter().map(|family| index::family_entries(family)).collect() };
            let found = seek_ranges(&captured, &Index::Places.of(name), ranges, &mut admission).await?;
            (pages, versions) = (found.pages, found.versions);
            for (id, _) in found.entries.into_iter().flatten() {
                let EntityId::Binary(key) = id else { continue };
                if let Some((place, _)) = split_ordered_place(&key) && (all_section_places || families.contains(family_of(&place))) {
                    members.insert(place);
                }
            }
        }
        for &(number, query) in &selected {
            if let Some(plan) = ordered_queries.get(&number) {
                let places = section_places(&query.predicate, &members);
                let result = match plan {
                    OrderedQuery::Rows(plan) => {
                        let (answer, cost, footprint) =
                            ordered_answer(&captured, &page_cut, defined, query, plan, &places, &derivation, &mut admission).await?;
                        pages = pages.saturating_add(cost.ordered_pages);
                        versions = versions.saturating_add(cost.ordered_versions);
                        (answer, Some(footprint))
                    }
                    OrderedQuery::Aggregate(plan) => {
                        let (answer, footprint) =
                            aggregate_answer(&captured, &page_cut, defined, query, plan, &places, &derivation, &mut admission).await?;
                        (answer, Some(footprint))
                    }
                };
                section_answers.insert(number, result);
                continue;
            }
            match &query.shape {
                Shape::Text { .. } => {
                    let places = section_places(&query.predicate, &members);
                    let (answer, cost) = text_answer(
                        &[(&captured, places)], cut, defined, query, &derivation, &mut admission, access, visible,
                        &staged_additions[number],
                    ).await?;
                    section_answers.insert(number, (answer, None));
                    pages = pages.saturating_add(cost.ordered_pages);
                    versions = versions.saturating_add(cost.ordered_versions);
                }
                Shape::Vector { .. } => {
                    let places = section_places(&query.predicate, &members);
                    let (answer, cost) = vector_answer(
                        &captured, cut, defined, query, &places, &derivation, &mut admission, access, visible, &staged_additions[number],
                    ).await?;
                    section_answers.insert(number, (answer, None));
                    pages = pages.saturating_add(cost.ordered_pages);
                    versions = versions.saturating_add(cost.ordered_versions);
                }
                Shape::Fuse { .. } => {
                    let places = section_places(&query.predicate, &members);
                    let (answer, cost) = fuse_answer(
                        &captured, cut, defined, query, &places, &derivation, &mut admission, access, visible, &staged_additions[number],
                    ).await?;
                    section_answers.insert(number, (answer, None));
                    pages = pages.saturating_add(cost.ordered_pages);
                    versions = versions.saturating_add(cost.ordered_versions);
                }
                Shape::Spatial { .. } => {
                    let places = section_places(&query.predicate, &members);
                    let (answer, cost) = spatial_answer(
                        &captured, &page_cut, defined, query, &places, &derivation, &mut admission, access, visible, &staged_additions[number],
                    ).await?;
                    section_answers.insert(number, (answer, None));
                    pages = pages.saturating_add(cost.ordered_pages);
                    versions = versions.saturating_add(cost.ordered_versions);
                }
                Shape::Total { index, group } => {
                    let (answer, footprint) = total_answer(
                        &captured, cut, defined, &query.predicate, index, group, &members, &derivation, &mut admission,
                        access, visibility.map(|column| column.column.as_str()), visible,
                    ).await?;
                    section_answers.insert(number, (answer, Some(footprint)));
                }
                _ => {}
            }
        }
        let selected: Vec<_> = selected.into_iter().filter(|(number, query)| !ordered_queries.contains_key(number) && !is_section_query(query))
            .map(|(_, query)| &query.predicate).collect();
        // A query no index serves reads every row at its places, or the whole table where it selects every place; one
        // an index serves reads, at the places no such query reads whole, the rows its entries name.
        let mut places = BTreeSet::new();
        let mut every = false;
        let mut entry_ranges = BTreeMap::<_, (EntryKey, BTreeSet<KeyRange>)>::new();
        let mut unit_places: Vec<&rtdb_tx::typed::filter::Predicate> = Vec::new();
        let planned = seeks.get(name).map_or(&[][..], Vec::as_slice);
        for (predicate, seek) in selected.iter().zip(planned) {
            let at = predicate.places.iter().cloned()
                .chain(members.iter().filter(|place| predicate.families.contains(family_of(place))).cloned());
            match seek {
                None if predicate.every_place() => every = true,
                None => places.extend(at),
                Some(seek) => {
                    let (_, ranges) = entry_ranges.entry((seek.table.clone(), seek.key.section()))
                        .or_insert_with(|| (seek.key.clone(), BTreeSet::new()));
                    match &seek.key {
                        EntryKey::Ordered { window, .. } => for place in at {
                            ranges.extend(window.ranges(&place));
                        },
                        EntryKey::Units { unit } => {
                            ranges.insert(index::unit_entries(unit));
                            unit_places.push(*predicate);
                        }
                    }
                }
            }
        }
        let read_whole = |place: &[u8]| every || places.contains(place);
        let mut named = BTreeSet::new();
        // A table read whole holds every row an entry could name.
        for ((index_table, _), (key, ranges)) in entry_ranges.into_iter().filter(|_| !every) {
            let entries: Vec<Vec<u8>> = match &key {
                EntryKey::Ordered { section, valid, .. } => {
                    captured.index_entries(section, &ranges.into_iter().collect::<Vec<_>>(), &derivation, &mut admission, *valid).await?
                }
                EntryKey::Units { .. } => {
                    let Some(indexed) = &indexed else { continue };
                    let found = seek_ranges(indexed, &index_table, ranges.into_iter().collect(), &mut admission).await?;
                    (pages, versions) = (pages.saturating_add(found.pages), versions.saturating_add(found.versions));
                    found.entries.into_iter().flatten().filter(|(_, events)| indexed.visible(&index_table, events).is_some())
                        .filter_map(|(id, _)| match id { EntityId::Binary(entry) => Some(entry), _ => None }).collect()
                }
            };
            for entry in entries {
                let row = match &key {
                    EntryKey::Ordered { arity, .. } => rtdb_tx::typed::derive::entry_row(&entry, *arity),
                    // A unit's entries span every place: only the rows at a place some unit query selects are read.
                    EntryKey::Units { .. } => index::unit_row(&entry).filter(|row| split_key(row)
                        .is_some_and(|(place, _)| unit_places.iter().any(|predicate| predicate.admits_place(place)))),
                };
                if let Some(row) = row && split_key(&row).is_some_and(|(place, _)| !read_whole(place)) {
                    named.insert(row);
                }
            }
        }
        let row_ranges = if every { vec![index::whole_range()] } else { places.iter().map(|place| index::place_rows(place)).collect() };
        let seek = seek_ranges(&captured, &table, row_ranges, &mut admission).await?;
        let point = seek_ranges(&captured, &table, named.iter().map(|key| index::row_point(key)).collect(), &mut admission).await?;
        if access == RowAccess::All {
            work.insert(table.clone(), AdapterWork {
                ordered_pages: pages.saturating_add(seek.pages).saturating_add(point.pages),
                ordered_versions: versions.saturating_add(seek.versions).saturating_add(point.versions),
            });
        }
        let mut table_rows = Vec::new();
        for (id, events) in seek.entries.into_iter().flatten().chain(point.entries.into_iter().flatten()) {
            table_rows.extend(row_versions(&captured, cut, defined, &id, &events, visible).await?.into_iter().map(|(_, row)| row));
        }
        rows.insert(name.clone(), table_rows);
    }
    let answers = queries.iter().enumerate().map(|(number, query)| {
        let def = &definitions[&query.predicate.table].def;
        let (answer, section_footprint) = if let Some(result) = section_answers.remove(&number) {
            result
        } else {
            let additions = &staged_additions[number];
            let committed = &rows[&query.predicate.table];
            if query.has_float_sum(def) {
                let count = committed.len().saturating_add(additions.len());
                admission.charge(count.saturating_mul(std::mem::size_of::<(&Row, &AdapterOrigin)>()) as u64)?;
            }
            let committed = committed.iter()
                .filter(|(row, _)| query.staged.is_empty() || !query.staged.edits(&row.key()))
                .map(|(row, origin)| (row, origin));
            let staged = additions.iter().map(|&row| (row, &AdapterOrigin::Staged));
            let answer = query.answer(def, committed.chain(staged));
            (answer, None)
        };
        let visibility_column = visibility_at(head, &def.table.table_ref(), cut.system_time)
            .map(|visibility| visibility.column.clone());
        Ok(TypedAnswer { def: def.clone(), visibility_column, answer, section_footprint })
    }).collect::<Result<Vec<_>>>()?;
    let incarnation = head.incarnation_at(cut.basis.position());
    let local_sections = head.shard_placement().is_absent();
    Ok(AdapterRows {
        cut, incarnation, local_sections, register, answers, frame_digest: None, exact_seal: None, work, memory: Arc::new(admission),
    })
}

fn is_section_query(query: &Query) -> bool {
    matches!(query.shape, Shape::Text { .. } | Shape::Vector { .. } | Shape::Fuse { .. } | Shape::Total { .. } | Shape::Spatial { .. })
}

fn section_places(
    predicate: &rtdb_tx::typed::filter::Predicate, members: &BTreeSet<Vec<u8>>,
) -> BTreeSet<Vec<u8>> {
    predicate.places.iter().cloned()
        .chain(members.iter().filter(|place| predicate.admits_place(place)).cloned()).collect()
}

fn invalid_predicate(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_PREDICATE, message)
}

enum OrderedQuery<'a> {
    Rows(index::OrderedPage),
    Aggregate(index::AggregateIndex<'a>),
}

struct SectionPageCut {
    cut: Cut,
    scope: [u8; 32],
    erasures: [u8; 32],
    incarnation: u64,
}

impl SectionPageCut {
    fn context(&self, query: &Query, section: &SectionKey) -> Result<[u8; 32]> {
        let context = SectionCursor::context(query, section, self.scope, self.erasures, self.incarnation);
        if let Some(after) = &query.section_after
            && (after.cut != self.cut.basis || after.context != context)
        {
            return Err(invalid_predicate("The section cursor does not match the retained read"));
        }
        Ok(context)
    }
}

const SECTION_PAGE_WORK: usize = 1 << 12;

async fn aggregate_answer(
    captured: &OrderedRanges<'_>, at: &SectionPageCut, defined: &Defined, query: &Query, plan: &index::AggregateIndex<'_>, places: &BTreeSet<Vec<u8>>,
    derivation: &TypedDerivation, budget: &mut ReadBudget,
) -> Result<(Answer<AdapterRow>, ReadFootprint)> {
    let mut groups = match &query.shape {
        Shape::Aggregate { group_by, measures } => Some(AggregateFold::new(&defined.def, group_by, measures)),
        Shape::Count => None,
        _ => unreachable!(),
    };
    let mut ranges = Vec::new();
    if query.predicate.every_place() && !plan.window.is_restricted() {
        ranges.push(index::whole_range());
    } else {
        for range in places.iter().flat_map(|place| plan.window.ranges(place)) {
            budget.charge((range.0.capacity() + range.1.capacity() + std::mem::size_of::<KeyRange>()) as u64)?;
            ranges.push(range);
        }
    }
    ranges.sort_unstable();
    let table = defined.def.table.table_ref();
    let key = section_key(&defined.def, plan.name, captured.generation(&table)).ok_or_else(|| invalid_predicate("No ordered aggregate projection"))?;
    let context = at.context(query, &key)?;
    if let Some(after) = &query.section_after {
        let SectionPosition::Aggregate { next } = &after.position else {
            return Err(invalid_predicate("The section cursor names a row page"));
        };
        ranges.retain_mut(|(lo, hi)| {
            if lo.as_slice() < next.as_slice() { lo.clone_from(next); }
            hi.is_empty() || lo.as_slice() < hi.as_slice()
        });
    }
    let mut count = 0u64;
    let mut resume = None;
    if let Some((first, last)) = ranges.first().zip(ranges.last()) {
        let sections = captured.index_sections(&key, &(first.0.clone(), last.1.clone()), derivation, budget).await?;
        let read = sections.read();
        let rows_in = |range: &KeyRange| {
            if ordered_slices(&defined.def) {
                read.summary_slices(range, query.predicate.valid.section_window(), at.cut.system_time.0, 0).rows
            } else {
                read.summary(range, 0).rows
            }
        };
        let invalid_count = || Anomaly::from_code(crate::errors::ORDERED_SUMMARY, "The ordered sections have an invalid row count");
        if groups.is_none() && plan.predicate_in_ranges {
            count = ranges.iter().try_fold(0u64, |total, range| {
                u64::try_from(rows_in(range)).ok().and_then(|rows| total.checked_add(rows)).ok_or_else(invalid_count)
            })?;
        } else {
            let mut examined = 0;
            'ranges: for range in &ranges {
                let mut remaining = range.clone();
                while let Some(entry) = read.first_counted_key(&remaining) {
                    let prefix = plan.prefix(entry).ok_or_else(|| Anomaly::from_code(
                        crate::errors::ORDERED_SUMMARY, "An ordered aggregate has an invalid prefix",
                    ))?;
                    if examined == SECTION_PAGE_WORK {
                        resume = Some(SectionCursor {
                            cut: at.cut.basis, context,
                            position: SectionPosition::Aggregate { next: remaining.0.max(prefix.key.to_vec()) },
                        });
                        break 'ranges;
                    }
                    examined += 1;
                    let end = successor(prefix.key);
                    let bounded_end = if remaining.1.is_empty() || (!end.is_empty() && end < remaining.1) {
                        end.clone()
                    } else { remaining.1.clone() };
                    let selected = (remaining.0.max(prefix.key.to_vec()), bounded_end);
                    if plan.predicate_in_ranges || query.predicate.filter.as_ref().is_none_or(|filter| prefix.matches(filter)) {
                        let rows = rows_in(&selected);
                        let added = u64::try_from(rows).map_err(|_| invalid_count())?;
                        count = count.checked_add(added).ok_or_else(invalid_count)?;
                        if rows > 0 && let Some(groups) = &mut groups {
                            groups.push_repeated(&prefix.fields, rows);
                        }
                    }
                    if end.is_empty() || (!remaining.1.is_empty() && end >= remaining.1) { break; }
                    remaining = (end, remaining.1);
                }
            }
        }
    }
    if let Some(SectionCursor { position: SectionPosition::Aggregate { next }, .. }) = &resume {
        ranges.retain_mut(|(lo, hi)| {
            if hi.is_empty() || hi.as_slice() > next.as_slice() { hi.clone_from(next); }
            lo.as_slice() < hi.as_slice()
        });
    }
    let answer = if query.section_after.is_some() || resume.is_some() {
        let fragment = match groups {
            Some(groups) => AggregateFragment::Groups(groups.finish_fragment()),
            None => AggregateFragment::Count(count),
        };
        Answer::SectionAggregate { fragment, resume }
    } else {
        match groups {
            Some(groups) => Answer::Groups(groups.finish()),
            None => Answer::Count(count),
        }
    };
    Ok((answer, range_footprint(&query.predicate, key, ranges)))
}

fn range_footprint(predicate: &rtdb_tx::typed::filter::Predicate, key: SectionKey, ranges: Vec<KeyRange>) -> ReadFootprint {
    ReadFootprint { derived: Some(DerivedFootprint::ranges(key, ranges)), ..predicate.into() }
}

async fn spatial_answer(
    captured: &OrderedRanges<'_>, at: &SectionPageCut, defined: &Defined, query: &Query, places: &BTreeSet<Vec<u8>>,
    derivation: &TypedDerivation, budget: &mut ReadBudget, access: RowAccess<'_>,
    visible: impl Fn(&StructFields<Value>) -> bool + Copy, additions: &[&Row],
) -> Result<(Answer<AdapterRow>, AdapterWork)> {
    let Shape::Spatial { index, .. } = &query.shape else { unreachable!() };
    let table = defined.def.table.table_ref();
    let key = section_key(&defined.def, index, captured.generation(&table)).ok_or_else(|| invalid_predicate("No spatial projection"))?;
    let generation = Sha256::new_with_prefix(b"rtdb.typed-spatial.cursor.generation\0")
        .chain_update(key.generation.to_be_bytes()).chain_update(key.identity).finalize().into();
    let mut window = query.spatial_window(at.cut, generation, (at.scope, at.erasures)).map_err(invalid_predicate)?;
    let mut probe = SpatialProbe::new(&defined.def, query).map_err(invalid_predicate)?;
    let mut ranges = Vec::new();
    for range in places.iter().flat_map(|place| probe.ranges(place)) {
        budget.charge((range.0.capacity() + range.1.capacity() + std::mem::size_of::<KeyRange>()) as u64)?;
        ranges.push(range);
    }
    ranges.sort_unstable();
    for row in additions {
        if let Some(score) = probe.staged_score(row) {
            window.add(row, &AdapterOrigin::Staged, score);
        }
    }
    let mut work = AdapterWork { ordered_pages: 0, ordered_versions: 0 };
    if let Some((first, last)) = ranges.first().zip(ranges.last()) {
        let sections = captured.index_sections(&key, &(first.0.clone(), last.1.clone()), derivation, budget).await?;
        let read = sections.read();
        let unrestricted = access == RowAccess::All;
        for range in &ranges {
            let mut entries = probe.entries(&read, range, at.cut.system_time.0).peekable();
            while entries.peek().is_some() {
                let mut candidates = BTreeMap::<_, BTreeMap<_, _>>::new();
                for entry in entries.by_ref().take(128) {
                    if let Some(candidate) = probe.candidate(entry, &window, unrestricted)? {
                        candidates.entry(candidate.key).or_default().insert(candidate.version, candidate.score);
                    }
                }
                if candidates.is_empty() { continue; }
                let found = seek_ranges(captured, &table, candidates.keys().map(|key| index::row_point(key)).collect(), budget).await?;
                work.ordered_pages = work.ordered_pages.saturating_add(found.pages);
                work.ordered_versions = work.ordered_versions.saturating_add(found.versions);
                for (id, events) in found.entries.into_iter().flatten() {
                    let EntityId::Binary(row_key) = &id else { continue };
                    let Some(scores) = candidates.remove(row_key) else { continue };
                    for (version, (row, origin)) in row_versions(captured, at.cut, defined, &id, &events, visible).await? {
                        if let Some(&score) = scores.get(&version) && query.predicate.matches(&row) {
                            if !unrestricted { probe.charge_candidate()?; }
                            window.add_version(&row, &origin, score, version);
                        }
                    }
                }
            }
        }
    }
    let mut page = window.finish();
    page.footprint = range_footprint(&query.predicate, key, ranges);
    Ok((Answer::Ranked(page), work))
}

/// One range's next ordered entry. Each heap merges either ascending suffixes or descending suffixes.
#[derive(PartialEq, Eq)]
struct OrderedEntry<'a> {
    key: &'a [u8],
    suffix: &'a [u8],
    place: &'a [u8],
    range: usize,
    reverse: bool,
}

impl<'a> OrderedEntry<'a> {
    fn new(key: &'a [u8], range: usize, bound: &index::OrderedRun<'a>, reverse: bool) -> Self {
        Self { key, suffix: &key[bound.suffix_start..], place: bound.place, range, reverse }
    }
}

impl Ord for OrderedEntry<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.reverse.cmp(&other.reverse).then_with(|| {
            let order = self.suffix.cmp(other.suffix);
            if self.reverse { order } else { order.reverse() }
        }).then_with(|| (other.place, other.range, other.key).cmp(&(self.place, self.range, self.key)))
    }
}

impl PartialOrd for OrderedEntry<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

async fn ordered_answer(
    captured: &OrderedRanges<'_>, at: &SectionPageCut, defined: &Defined, query: &Query, plan: &index::OrderedPage,
    places: &BTreeSet<Vec<u8>>, derivation: &TypedDerivation, budget: &mut ReadBudget,
) -> Result<(Answer<AdapterRow>, AdapterWork, ReadFootprint)> {
    let Shape::Rows { project, order, limit, after } = &query.shape else { unreachable!() };
    let cut = at.cut;
    let mut work = AdapterWork { ordered_pages: 0, ordered_versions: 0 };
    let mut rows = Vec::new();
    let mut bounds = Vec::new();
    for bound in places.iter().flat_map(|place| plan.ranges(place)) {
        budget.charge((bound.range.0.capacity() + bound.range.1.capacity() + std::mem::size_of::<index::OrderedRun<'_>>()) as u64)?;
        bounds.push(bound);
    }
    let table = defined.def.table.table_ref();
    let section = section_key(&defined.def, &plan.index, captured.generation(&table)).ok_or_else(|| invalid_predicate("No ordered projection"))?;
    let context = at.context(query, &section)?;
    if let Some(after) = &query.section_after && !matches!(&after.position, SectionPosition::Rows { .. }) {
        return Err(invalid_predicate("The section cursor names an aggregate page"));
    }
    let Some(lo) = bounds.iter().map(|bound| &bound.range.0).min() else {
        let footprint = range_footprint(&query.predicate, section, Vec::new());
        return Ok((Answer::Rows { rows, resume: None }, work, footprint));
    };
    let hi = bounds.iter().map(|bound| &bound.range.1).max().expect("a range has both bounds");
    let held = captured.index_sections(&section, &(lo.clone(), hi.clone()), derivation, budget).await?;
    let read = held.read();
    let direction = if plan.reverse { ScanDirection::Reverse } else { ScanDirection::Forward };
    let temporal = ordered_slices(&defined.def).then_some((query.predicate.valid, cut.system_time.0));
    let mut runs: Vec<_> = bounds.iter().map(|bound| ordered_keys(&read, &bound.range, direction, temporal)).collect();
    let mut heap = BinaryHeap::new();
    for (range, run) in runs.iter_mut().enumerate() {
        if let Some(next) = run.next() { heap.push(OrderedEntry::new(next, range, &bounds[range], plan.reverse)); }
    }
    let mut ordered = std::iter::from_fn(|| {
        let current = heap.pop()?;
        if let Some(next) = runs[current.range].next() {
            heap.push(OrderedEntry::new(next, current.range, &bounds[current.range], plan.reverse));
        }
        Some(current)
    }).peekable();
    let mut candidates = std::iter::from_fn(|| {
        let first = ordered.next()?;
        let mut keys = vec![first.key];
        while let Some(entry) = ordered.next_if(|next| next.suffix == first.suffix && next.place == first.place) {
            keys.push(entry.key);
        }
        Some((first, keys))
    }).peekable();
    let limit = effective_limit(*limit);
    let mut examined = 0usize;
    let mut last = None;
    let mut last_examined: Option<OrderedEntry<'_>> = None;
    loop {
        if examined == SECTION_PAGE_WORK {
            if candidates.peek().is_none() { break; }
            let stop = last_examined.expect("each page can examine a candidate");
            let ranges = bounds.iter().filter_map(|bound| bound.through(stop.suffix, stop.place, plan.reverse)).collect();
            let footprint = range_footprint(&query.predicate, section, ranges);
            let resume = SectionCursor {
                cut: cut.basis, context,
                position: SectionPosition::Rows { suffix: stop.suffix.to_vec(), place: stop.place.to_vec() },
            };
            return Ok((Answer::SectionRows { rows, resume }, work, footprint));
        }
        let wanted = (limit + 1 - rows.len()).min(32).min(SECTION_PAGE_WORK - examined);
        let batch = candidates.by_ref().take(wanted).map(|(entry, keys)| {
            let key = rtdb_tx::typed::derive::entry_row(entry.key, plan.arity())
                .ok_or_else(|| invalid_predicate("An ordered entry names no row"))?;
            Ok((entry, key, keys))
        }).collect::<Result<Vec<_>>>()?;
        if batch.is_empty() { break; }
        examined += batch.len();
        let found = seek_ranges(captured, &table, batch.iter().map(|(_, key, _)| index::row_point(key)).collect(), budget).await?;
        work.ordered_pages = work.ordered_pages.saturating_add(found.pages);
        work.ordered_versions = work.ordered_versions.saturating_add(found.versions);
        for ((entry, _, keys), histories) in batch.into_iter().zip(found.entries) {
            for (id, events) in histories {
                let mut versions = row_versions(captured, cut, defined, &id, &events, |_| true).await?;
                if defined.def.valid_time { versions.sort_by_key(|(_, (row, _))| row.valid.from); }
                for (_, (row, origin)) in versions {
                    if (temporal.is_none() || keys.iter().any(|key| plan.matches_entry(key, &row))) && query.predicate.matches(&row)
                        && after.as_ref().is_none_or(|after| after.precedes_row(order, &row))
                    {
                        if rows.len() == limit {
                            let ranges = bounds.iter().filter_map(|bound| bound.through(entry.suffix, entry.place, plan.reverse)).collect();
                            let footprint = range_footprint(&query.predicate, section, ranges);
                            return Ok((Answer::Rows { rows, resume: last }, work, footprint));
                        }
                        last = Some(Keyset::of_page(order, &row, query.predicate.spans_places(), defined.def.valid_time));
                        rows.push((project.apply(row), origin));
                    }
                }
            }
            last_examined = Some(entry);
        }
    }
    let footprint = range_footprint(&query.predicate, section, bounds.iter().map(|bound| bound.range.clone()).collect());
    Ok((Answer::Rows { rows, resume: None }, work, footprint))
}

async fn vector_answer(
    captured: &OrderedRanges<'_>, cut: Cut, defined: &Defined, query: &Query, places: &BTreeSet<Vec<u8>>,
    derivation: &TypedDerivation, budget: &mut ReadBudget, access: RowAccess<'_>,
    visible: impl Fn(&StructFields<Value>) -> bool + Copy, additions: &[&Row],
) -> Result<(Answer<AdapterRow>, AdapterWork)> {
    let Shape::Vector { index: name, near, .. } = &query.shape else { unreachable!() };
    let table = defined.def.table.table_ref();
    let key = section_key(&defined.def, name, captured.generation(&table)).ok_or_else(|| invalid_predicate("No vector projection"))?;
    let mut ranges: Vec<_> = places.iter().map(|place| VectorCandidates::flat_range(place)).collect();
    ranges.sort_unstable();
    if access == RowAccess::All && !places.is_empty() && !matches!(near, Some(Nearness::Exact)) {
        let mut active = BTreeMap::<Vec<u8>, CommittedRouter>::new();
        for router in captured.vector_routers(budget).await? {
            let scope = &router.generation.id().scope;
            if scope.table != table || scope.table_generation != key.generation || scope.projection != key.identity
                || !places.contains(&scope.place) || router.activation().is_none()
            {
                continue;
            }
            if active.get(&scope.place).is_none_or(|old| router.activation() > old.activation()) {
                active.insert(scope.place.clone(), router);
            }
        }
        if !active.is_empty() {
            let flat = places.iter().filter(|place| !active.contains_key(*place)).map(Vec::as_slice).collect();
            let (mut answer, work) = vector_ann_answer(
                captured, cut, defined, query, &key, flat, active.into_values().collect(), budget, visible, additions,
            ).await?;
            let Answer::Nearest { page, .. } = &mut answer else { unreachable!() };
            page.footprint = range_footprint(&query.predicate, key, ranges);
            return Ok((answer, work));
        }
    }
    let generation = Sha256::new_with_prefix(b"rtdb.typed-vector.cursor.generation\0")
        .chain_update(key.generation.to_be_bytes()).chain_update(key.identity).finalize().into();
    let (plan, mut ranking) = query.vector_rank(&defined.def, cut, generation).map_err(invalid_predicate)?;
    for row in additions { ranking.add(row, &AdapterOrigin::Staged, None)?; }
    let mut work = AdapterWork { ordered_pages: 0, ordered_versions: 0 };
    if let Some((first, last)) = ranges.first().zip(ranges.last()) {
        let sections = captured.index_sections(&key, &(first.0.clone(), last.1.clone()), derivation, budget).await?;
        let sources: Vec<_> = places.iter().map(|place| RankedSectionsAtPlace { place, sections: sections.read() }).collect();
        let population = sources.iter().try_fold(VectorStatistics::default(), |total, source| total.combine(plan.statistics(source)?))?;
        let candidates = sources.iter().flat_map(|source| plan.score(source)).take(population.covered_candidates);
        score_vector_candidates(captured, cut, defined, candidates, &mut ranking, &mut work, budget, visible, None).await?;
    }
    let Answer::Nearest { mut page, served } = ranking.finish() else { unreachable!() };
    page.footprint = range_footprint(&query.predicate, key, ranges);
    Ok((Answer::Nearest { page, served }, work))
}

async fn vector_ann_answer(
    captured: &OrderedRanges<'_>, cut: Cut, defined: &Defined, query: &Query, key: &SectionKey,
    flat: Vec<&[u8]>, routers: Vec<CommittedRouter>, budget: &mut ReadBudget,
    visible: impl Fn(&StructFields<Value>) -> bool + Copy, additions: &[&Row],
) -> Result<(Answer<AdapterRow>, AdapterWork)> {
    let Shape::Vector { index, vector, near, limit, .. } = &query.shape else { unreachable!() };
    let Some(IndexKind::Vector { recall, .. }) = defined.def.index(index).map(|def| &def.kind) else { unreachable!() };
    let target = match near {
        Some(Nearness::Approximate { recall }) => recall.0,
        _ => recall.map_or(0.95, |recall| recall.0),
    };
    let limit = if *limit == 0 { 128 } else { (*limit as usize).min(128) };
    let vector: Vec<_> = vector.iter().map(|component| component.0).collect();
    let mut generation = Sha256::new_with_prefix(b"rtdb.typed-vector.cursor.learned.v1\0");
    for router in &routers { generation.update(router.key.identity); }
    if !flat.is_empty() {
        generation.update(key.generation.to_be_bytes());
        generation.update(key.identity);
        for place in &flat {
            generation.update((place.len() as u64).to_be_bytes());
            generation.update(place);
        }
    }
    let (plan, ranking) = query.vector_rank(&defined.def, cut, generation.finalize().into()).map_err(invalid_predicate)?;
    let mut ranking = ranking.calibrated();
    for row in additions { ranking.add(row, &AdapterOrigin::Staged, None)?; }
    let derivation = RoutedDerivation {
        base: TypedDerivation { definitions: BTreeMap::from([(defined.def.table.clone(), defined.clone())]) }, routers,
    };
    let mut inputs = Vec::new();
    let mut cells = Vec::new();
    let mut calibration_remaining = 0;
    for (place, router) in derivation.routers.iter().enumerate() {
        let id = router.generation.id();
        let range = VectorCandidates::generation_range(&id.scope.place, id.staged_at.0);
        let sections = captured.index_sections(&router.key, &range, &derivation, budget).await?;
        let calibrated = router.model.calibrated_cells(limit, target).ok_or_else(|| {
            Anomaly::from_code(rtdb_tx::errors::VECTOR_UNCALIBRATED, "The selected router has no calibration for this recall")
        })?;
        for (index, cell) in router.model.probe(&vector)?.into_iter().enumerate() {
            let required = index < calibrated;
            calibration_remaining += required as usize;
            cells.push((cell.lower_bound, place, cell.path, required));
        }
        inputs.push((id, sections));
    }
    cells.sort_unstable_by(|left, right| left.0.total_cmp(&right.0).then(left.1.cmp(&right.1)).then(left.2.cmp(&right.2)));
    let mut work = AdapterWork { ordered_pages: 0, ordered_versions: 0 };
    let mut inspected = VectorStatistics::default();
    for place in flat {
        let range = VectorCandidates::flat_range(place);
        let sections = captured.index_sections(key, &range, &derivation.base, budget).await?;
        let source = RankedSectionsAtPlace { place, sections: sections.read() };
        inspected = inspected.combine(plan.statistics(&source)?)?;
        let limit = ranking.flat_place_limit();
        score_vector_candidates(captured, cut, defined, plan.score(&source), &mut ranking, &mut work, budget, visible, Some(limit)).await?;
    }
    let mut omitted_bound = None;
    for (bound, place, path, required) in cells {
        if calibration_remaining == 0 && ranking.passed_small_population_bound() && ranking.certifies_first_page(bound) {
            omitted_bound = Some(bound);
            break;
        }
        calibration_remaining -= required as usize;
        let (id, sections) = &inputs[place];
        let source = RankedSectionsAtPlace { place: &id.scope.place, sections: sections.read() };
        let candidates = plan.score_cell(&source, id.staged_at.0, &path, &mut inspected);
        score_vector_candidates(captured, cut, defined, candidates, &mut ranking, &mut work, budget, visible, None).await?;
    }
    Ok((ranking.finish_calibrated(omitted_bound)?, work))
}

async fn score_vector_candidates(
    captured: &OrderedRanges<'_>, cut: Cut, defined: &Defined, mut candidates: impl Iterator<Item = Result<VectorCandidate>>,
    ranking: &mut VectorRanking<'_, AdapterOrigin>, work: &mut AdapterWork, budget: &mut ReadBudget,
    visible: impl Fn(&StructFields<Value>) -> bool + Copy, flat_limit: Option<u64>,
) -> Result<()> {
    let table = defined.def.table.table_ref();
    loop {
        let batch = candidates.by_ref().take(32).collect::<Result<Vec<_>>>()?;
        if batch.is_empty() { break; }
        let versions: BTreeSet<_> = batch.iter().map(|candidate| candidate.version).collect();
        let keys: BTreeSet<_> = batch.iter().map(|candidate| &candidate.key).collect();
        let found = seek_ranges(captured, &table, keys.into_iter().map(|key| index::row_point(key)).collect(), budget).await?;
        work.ordered_pages = work.ordered_pages.saturating_add(found.pages);
        work.ordered_versions = work.ordered_versions.saturating_add(found.versions);
        for (id, events) in found.entries.into_iter().flatten() {
            for (version, (row, origin)) in row_versions(captured, cut, defined, &id, &events, visible).await? {
                if versions.contains(&version) { ranking.add(&row, &origin, Some(version))?; }
            }
        }
        if let Some(limit) = flat_limit { ranking.require_flat_place_limit(limit)?; }
    }
    Ok(())
}

async fn fuse_answer(
    captured: &OrderedRanges<'_>, cut: Cut, defined: &Defined, query: &Query, places: &BTreeSet<Vec<u8>>,
    derivation: &TypedDerivation, budget: &mut ReadBudget, access: RowAccess<'_>,
    visible: impl Fn(&StructFields<Value>) -> bool + Copy, additions: &[&Row],
) -> Result<(Answer<AdapterRow>, AdapterWork)> {
    let Shape::Fuse { text, vector, .. } = &query.shape else { unreachable!() };
    let table_generation = captured.generation(&defined.def.table.table_ref());
    let text_key = section_key(&defined.def, &text.index, table_generation).ok_or_else(|| invalid_predicate("No text projection"))?;
    let vector_key = section_key(&defined.def, &vector.index, table_generation).ok_or_else(|| invalid_predicate("No vector projection"))?;
    let generation = Sha256::new_with_prefix(b"rtdb.typed-fuse.cursor.generation\0")
        .chain_update(table_generation.to_be_bytes()).chain_update(text_key.identity).chain_update(vector_key.identity)
        .finalize().into();
    let (text_query, vector_query) = query.fuse_components();
    let (text, text_work) = text_answer(
        &[(captured, places.clone())], cut, defined, &text_query, derivation, budget, access, visible, additions,
    ).await?;
    let (vector, vector_work) = vector_answer(
        captured, cut, defined, &vector_query, places, derivation, budget, access, visible, additions,
    ).await?;
    let Answer::Ranked(text_page) = text else { unreachable!() };
    let Answer::Nearest { page: vector_page, served } = vector else { unreachable!() };
    let fused = query.fuse_rank(cut, generation, text_page, vector_page, served).map_err(invalid_predicate)?;
    let work = AdapterWork {
        ordered_pages: text_work.ordered_pages.saturating_add(vector_work.ordered_pages),
        ordered_versions: text_work.ordered_versions.saturating_add(vector_work.ordered_versions),
    };
    Ok((fused, work))
}

async fn text_answer(
    partitions: &[(&OrderedRanges<'_>, BTreeSet<Vec<u8>>)], cut: Cut, defined: &Defined, query: &Query,
    derivation: &TypedDerivation, budget: &mut ReadBudget, access: RowAccess<'_>,
    visible: impl Fn(&StructFields<Value>) -> bool + Copy, additions: &[&Row],
) -> Result<(Answer<AdapterRow>, AdapterWork)> {
    let Shape::Text { index: name, query: terms, .. } = &query.shape else { unreachable!() };
    let Some(IndexKind::Text { analyzer, column, filter_fields }) = defined.def.index(name).map(|index| &index.kind) else { unreachable!() };
    let mut text = TextRead::new(*analyzer, terms, &query.predicate.valid, cut.system_time.0)?
        .with_filter(filter_fields, query.predicate.filter.as_ref());
    let mut work = AdapterWork { ordered_pages: 0, ordered_versions: 0 };
    let table = defined.def.table.table_ref();
    let mut identities = BTreeSet::new();
    let mut inputs = Vec::new();
    let mut empty = Vec::new();
    for (captured, places) in partitions {
        let ranges = text.ranges(places);
        let key = section_key(&defined.def, name, captured.generation(&table)).ok_or_else(|| invalid_predicate("No text projection"))?;
        let Some(range) = ranges.section_range() else {
            empty.push((key, places));
            continue;
        };
        identities.insert((key.generation, key.identity));
        let sections = captured.index_sections(&key, &range, derivation, budget).await?;
        let admitted = if matches!(access, RowAccess::Labels(_)) {
            let documents = text.document_rows(&ranges, &sections.read())?;
            Some(admitted_versions(captured, cut, defined, documents, budget, visible).await?)
        } else {
            None
        };
        inputs.push((*captured, places, sections, admitted, key));
    }
    let sources: Vec<_> = inputs.iter().enumerate().flat_map(|(partition, (_, places, sections, admitted, _))| {
        let sections = sections.read().with_admitted_versions(admitted.as_ref());
        places.iter().map(move |place| (partition, RankedSectionsAtPlace { place, sections }))
    }).collect();
    text.expand(sources.iter().map(|(_, source)| source), additions.iter().copied(), column, |bytes| budget.charge(bytes))?;
    let local = sources.iter().map(|(_, source)| text.statistics(source, &query.staged));
    let corpus = text.combine_statistics(local, additions.iter().copied(), column);
    let mut hits = Vec::new();
    for (partition, source) in &sources { hits.extend(text.score(source, &corpus, &query.staged, *partition)?); }
    let ranked = text.finish(corpus, hits);
    let mut generation = Sha256::new_with_prefix(b"rtdb.typed-text.cursor.generation\0");
    for (generation_id, identity) in identities {
        generation.update(generation_id.to_be_bytes());
        generation.update(identity);
    }
    let mut window = query.text_window(cut, generation.finalize().into(), ranking_digest(&ranked.hits))
        .map_err(invalid_predicate)?;
    let start = ranked.hits.partition_point(|hit| !window.may_include(hit.score, &hit.id, &hit.place));
    let mut certified_prefix = start;
    for candidates in ranked.hits[start..].chunks(128) {
        let first = &candidates[0];
        if window.beyond_page(first.score, &first.id, &first.place) { break; }
        certified_prefix += candidates.len();
        let candidates: Vec<_> = candidates.iter()
            .filter(|hit| window.may_include(hit.score, &hit.id, &hit.place)).collect();
        let mut keys = BTreeMap::<_, BTreeSet<_>>::new();
        for hit in &candidates {
            if let Document::Stored { partition, .. } = hit.document {
                keys.entry(partition).or_default().insert(row_key(&hit.place, &hit.id));
            }
        }
        let mut passing = BTreeMap::<_, Vec<_>>::new();
        for (partition, keys) in keys {
            let (captured, _, _, _, _) = &inputs[partition];
            let found = seek_ranges(captured, &table, keys.iter().map(|key| index::row_point(key)).collect(), budget).await?;
            work.ordered_pages = work.ordered_pages.saturating_add(found.pages);
            work.ordered_versions = work.ordered_versions.saturating_add(found.versions);
            for (id, events) in found.entries.into_iter().flatten() {
                for (version, row) in row_versions(captured, cut, defined, &id, &events, visible).await? {
                    if query.predicate.matches(&row.0) && text.matches_row(&row.0, column) {
                        passing.entry((partition, version)).or_default().push(row);
                    }
                }
            }
        }
        for hit in candidates {
            match hit.document {
                Document::Stored { partition, version } => {
                    for (row, origin) in passing.remove(&(partition, version)).into_iter().flatten() {
                        window.add_version(&row, &origin, hit.score, version);
                    }
                }
                Document::Staged(row) if query.predicate.matches(row) => window.add(row, &AdapterOrigin::Staged, hit.score),
                Document::Staged(_) => {}
            }
        }
    }
    let mut page = window.finish();
    page.footprint.derived = Some(ranked.footprint(
        inputs.iter().map(|(_, places, _, _, key)| (key, text.ranges(places)))
            .chain(empty.iter().map(|(key, places)| (key, text.ranges(places)))),
        certified_prefix,
    ));
    Ok((Answer::Ranked(page), work))
}

/// Bind the cursor to candidate order and scores after erasure, visibility and staged edits.
fn ranking_digest(ranked: &[Hit<'_>]) -> [u8; 32] {
    let mut digest = Sha256::new_with_prefix(b"rtdb.typed-text.cursor.ranking\0");
    for hit in ranked {
        for key in [&hit.id, &hit.place] {
            digest.update((key.len() as u64).to_be_bytes());
            digest.update(key);
        }
        match hit.document {
            Document::Stored { version, .. } => {
                digest.update([0]);
                digest.update(version.system_from.to_be_bytes());
                digest.update(version.ordinal.to_be_bytes());
            }
            Document::Staged(row) => {
                digest.update([1]);
                digest.update(row.valid.from.to_be_bytes());
            }
        }
        digest.update(hit.score.0.to_bits().to_be_bytes());
    }
    digest.finalize().into()
}

async fn total_answer(
    captured: &OrderedRanges<'_>, cut: Cut, defined: &Defined, predicate: &rtdb_tx::typed::filter::Predicate,
    name: &str, group: &[TypedValue], members: &BTreeSet<Vec<u8>>, derivation: &TypedDerivation, budget: &mut ReadBudget,
    access: RowAccess<'_>, label_column: Option<&str>, visible: impl Fn(&StructFields<Value>) -> bool + Copy,
) -> Result<(Answer<AdapterRow>, ReadFootprint)> {
    let Some(IndexKind::Total { group_by, sums }) = defined.def.index(name).map(|index| &index.kind) else {
        return Err(invalid_predicate("No total projection"));
    };
    let grouped_label = label_column.filter(|name| defined.def.column(name).is_some_and(|column| column.has_stored_label_key()))
        .and_then(|name| group_by.iter().position(|field| field == name))
        .map(|index| match &group[index] {
            TypedValue::Binary(bytes) | TypedValue::Id(bytes) => Some(bytes.as_slice()),
            _ => None,
        });
    let mut ranges = Vec::new();
    if grouped_label.is_none_or(|label| access.admits(label)) {
        for place in section_places(predicate, members) {
            let range = index::ordered_prefix(&place, group).ok_or_else(|| invalid_predicate("A total group value is not orderable"))?;
            budget.charge((range.0.capacity() + range.1.capacity() + std::mem::size_of::<KeyRange>()) as u64)?;
            ranges.push(range);
        }
        ranges.sort_unstable();
    }
    let table = defined.def.table.table_ref();
    let key = section_key(&defined.def, name, captured.generation(&table)).ok_or_else(|| invalid_predicate("No total projection"))?;
    let Some((first, last)) = ranges.first().zip(ranges.last()) else {
        return Ok((Answer::Total { count: 0, sums: vec![0; sums.len()] }, range_footprint(predicate, key, ranges)));
    };
    let sections = captured.index_sections(&key, &(first.0.clone(), last.1.clone()), derivation, budget).await?;
    let read = sections.read();
    let admitted = if matches!(access, RowAccess::Labels(_)) && grouped_label.is_none() {
        let rows = rtdb_tx::typed::total::group_rows(&read, &ranges, predicate.valid, cut.system_time.0, group.len())?;
        Some(admitted_versions(captured, cut, defined, rows, budget, visible).await?)
    } else {
        None
    };
    let answer = rtdb_tx::typed::total::answer(
        &read.with_admitted_versions(admitted.as_ref()), &ranges, predicate.valid, cut.system_time.0, sums.len(),
    )?;
    Ok((answer, range_footprint(predicate, key, ranges)))
}

/// Resolves only the rows named by the selected index ranges, using the same visibility as a typed row read.
async fn admitted_versions(
    captured: &OrderedRanges<'_>, cut: Cut, defined: &Defined, keys: BTreeSet<Vec<u8>>, budget: &mut ReadBudget,
    visible: impl Fn(&StructFields<Value>) -> bool + Copy,
) -> Result<BTreeSet<VersionId>> {
    let table = defined.def.table.table_ref();
    let found = seek_ranges(captured, &table, keys.iter().map(|key| index::row_point(key)).collect(), budget).await?;
    let mut admitted = BTreeSet::new();
    for (id, events) in found.entries.into_iter().flatten() {
        admitted.extend(row_versions(captured, cut, defined, &id, &events, visible).await?.into_iter().map(|(version, _)| version));
    }
    Ok(admitted)
}

/// The typed version slices this captured cut sees, before any query-specific filter or projection.
async fn row_versions(
    captured: &OrderedRanges<'_>, cut: Cut, defined: &Defined, id: &EntityId, events: &[StoredEvent],
    visible: impl Fn(&StructFields<Value>) -> bool,
) -> Result<Vec<(VersionId, AdapterRow)>> {
    let EntityId::Binary(id) = id else { return Err(not_typed(&defined.def.table)) };
    let table = defined.def.table.table_ref();
    let own = cut.basis.database_id();
    let mut covered = Vec::new();
    let mut rows = Vec::new();
    for event in captured.history(&table, events) {
        let stored = match &event.operation {
            StoredOperation::Put(stored) => Some(stored),
            StoredOperation::Delete | StoredOperation::Redacted => None,
            StoredOperation::Erase => break,
        };
        let (lo, hi) = (event.valid_time.lower().0, event.valid_time.upper().0);
        let shown = cells::uncovered(&covered, lo, hi);
        if let Some(stored) = stored && !shown.is_empty() && visible(stored) {
            let origin = match written(stored) {
                Some(basis) => AdapterOrigin::Committed { database: (basis.database_id() != own).then_some(basis.database_id()), position: basis.position() },
                None => AdapterOrigin::Committed { database: None, position: captured.written_at(event.system_from).await? },
            };
            for (from, to) in shown {
                let row = cells::row(defined, id, Interval::from_micros(from, to)?, stored)?;
                if row.live_at(cut.system_time.0) {
                    rows.push((version_of(&event), (row, origin)));
                }
            }
        }
        cells::cover(&mut covered, lo, hi);
    }
    Ok(rows)
}

/// A query's seek through an index: the table its entries are of (the `units` index table, or the typed table whose
/// ordered index's sections hold them) and what is sought in it.
struct IndexSeek {
    table: TableRef,
    key: EntryKey,
}

/// What a query seeks in an index, and so how an entry names its row.
#[derive(Clone)]
enum EntryKey {
    /// The ordered window on the index over `arity` columns whose sections `section` names, at each of the query's places.
    Ordered { section: SectionKey, arity: usize, window: index::OrderedWindow, valid: Option<ValidSelect> },
    /// The `units` entries of `unit`, at every place.
    Units { unit: Vec<u8> },
}

impl EntryKey {
    fn section(&self) -> Option<(SectionKey, Option<ValidSelect>)> {
        match self {
            Self::Ordered { section, valid, .. } => Some((section.clone(), *valid)),
            Self::Units { .. } => None,
        }
    }
}

/// How each query of each table is sought, in query order ([`index::predicate_seek`]): `None` at every row of its
/// places (of the table, where it selects every place), through the `units` index for the unit its filter requires, or
/// through the sections of the ordered index its filter pins, under the table's generation at the cut.
fn ordered_seeks<'q>(
    captured: &OrderedRanges<'_>, queries: impl Iterator<Item = &'q Query>, definitions: &BTreeMap<TableName, Defined>,
) -> BTreeMap<TableName, Vec<Option<IndexSeek>>> {
    let mut seeks: BTreeMap<TableName, Vec<Option<IndexSeek>>> = BTreeMap::new();
    for query in queries.filter(|query| !is_section_query(query)) {
        let name = &query.predicate.table;
        let seek = definitions.get(name)
            .and_then(|Defined { def, .. }| match index::predicate_seek(def, &query.predicate) {
                ReadSeek::Places => None,
                ReadSeek::Units { unit } => Some(IndexSeek { table: Index::Units.of(name), key: EntryKey::Units { unit } }),
                ReadSeek::Ordered { index, arity, window } => {
                    let table = name.table_ref();
                    let section = section_key(def, &index, captured.generation(&table))?;
                    let valid = ordered_slices(def).then_some(query.predicate.valid);
                    Some(IndexSeek { table, key: EntryKey::Ordered { section, arity, window, valid } })
                }
            });
        seeks.entry(name.clone()).or_default().push(seek);
    }
    seeks
}

/// The typed tables defined at the captured cut, with the built-in `sys.held`.
async fn registered(captured: &OrderedRanges<'_>, admission: &mut ReadBudget) -> Result<BTreeMap<TableName, Defined>> {
    let registry = cells::definitions();
    let all = whole()?;
    let mut definitions = BTreeMap::from([(held_table().table, Defined::fresh(held_table()))]);
    let seek = captured.seek(&registry, &[OrderedSeek { range: &all, reverse: false, wanted: None }], admission).await?;
    for (_, events) in seek.entries.into_iter().next().unwrap_or_default() {
        let Some(version) = captured.visible(&registry, &events) else { continue };
        let StoredOperation::Put(stored) = &version.operation else { continue };
        let defined = cells::decode_definition(stored)?;
        definitions.insert(defined.def.table.clone(), defined);
    }
    Ok(definitions)
}

/// The defined `table` at the head, under which the typed change feed reads its rows.
pub async fn read_definition(head: &CapturedHead, storage: &DatabaseFiles, table: &TableName) -> Result<Defined> {
    let cut = rtdb_cell::database_handle::ordered_reads::adapter_read_cut(head, storage, None).await?;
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

pub(crate) fn unknown_table(table: &TableName) -> Anomaly {
    Anomaly::from_code(crate::errors::UNKNOWN_TABLE, format!("No typed table {table} is defined"))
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
pub struct AdapterReadGrant(rtdb_cell::database_handle::delivery::DeliveryGrant);

impl AdapterReadGrant {
    pub fn is_bounded(&self) -> bool {
        self.0.is_bounded()
    }

    pub fn transport(&self) -> &rtdb_cell::database_handle::delivery::DeliveryGrant {
        &self.0
    }

    pub fn into_transport(self) -> rtdb_cell::database_handle::delivery::DeliveryGrant {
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
