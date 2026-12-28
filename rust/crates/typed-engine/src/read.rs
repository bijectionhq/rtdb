//! The adapter's typed read (`dev/architecture/transaction.md`): each query's rows sought at its places alone, at one
//! admitted cut, through the table's key index (a place's rows are one key range) and, for a place family, the table's
//! places index; each row's versions visible there resolved against the table's definition, and the query answered
//! over them. No read scans a table, and nothing outside the queried places decides an answer or its logical work.
//! A query naming no place and no family selects every place, which admission grants the writer epoch alone: its
//! table is sought whole, as one key range.
//!
//! A query whose filter requires a unit ([`rtdb_typed_model::seek::sought_posting`]) seeks its `units` entries
//! instead, at every place at once, then reads by point the rows they name at its places.
//! A page of such rows ([`Shape::UnitRows`]) seeks the entries of its places alone.
//! Otherwise a query whose filter pins the leading columns of a declared ordered index by equality or membership
//! ([`index::read_seek`]) reads that index's entries asserted at the cut at its places (its head and file sections, the
//! one read path, `rtdb_fold_persisted::index::repaired_sections_at`, which derives a missing or damaged file section
//! again from the file's rows), then reads the rows they name by point. An entry names
//! exactly a version visible at the cut, and every query applies its whole filter, so an answer is the one the place
//! seek gives.
//!
//! The lineage's erase ledgers apply as they do to every read: an erased version reads as absent. A row whose
//! `_expires` has passed at the cut (or the explicit frame of a total) reads as absent except under the expiry projection.
//! An ascending range on `_expires` seeks the lifetime index and confirms each candidate against the row at the cut.
//!
//! Each sought key resolves to the versions visible at the cut alone (`rtdb_fold_persisted::persisted::seek_ranges`), so
//! a point read of a key written many times costs its visible valid-time timeline, one version for a table without
//! valid time, not its retained history.

use rtdb_typed_model::{
    filter::{
        Filter, Keyset, MembershipOperand, MembershipRegistry, MembershipSelectorRef, PartitionSelection, Predicate,
        ValidSelect,
    },
    index_projection::{ordered_slices, section_key}, key_walk, maintained::{RankedIndexVersion, TextCorpusMode},
    model::{ColumnType, Defined, IndexKind, Row, TableDef, TableName, Value as TypedValue},
    planning::{PhysicalStrategy, PlanDomain, PlanReceipt, SelectionBasis},
    query::{
        binding::{before_request, joined}, effective_limit, spatial::Met, AggregateFold, AggregateFragment, Answer,
        JoinCursor, JoinLeft, LiveRows, Nearness, Projection, Query, RankedPage, RankedPageMeta, RankedPosition, ReadFootprint,
        SectionCursor, SectionPosition, Shape, TextServed,
    },
    read::{
        invalid_predicate, page_bytes::{PageBytes, Room}, primary_order, query_posting, read_step, series,
        AccessPath, AdapterOrigin, AdapterRow, AnswerCharge, Described, DescribedStage, OwnerSectionSource,
        ReadSections, SectionPageCut, StageFailure, TypedAnswer,
    },
    query_witness::{AnswerErasure, RowEvidence}, seek::{Index, Posting},
    summary_witness::{CoveredInputs, GroupInputs, SummaryWitness}, total_rule::Carry, workspace::Workspace,
};
use rtdb_budget::admission::Admission;
use rtdb_storage_encoding::coord::WriterEpoch;
use rtdb_value::timestamp::Timestamp;
use std::{collections::{BTreeMap, BTreeSet}, future::Future, sync::Arc};

use rtdb_storage_encoding::{
    coord::TimedCut as Cut,
    index_key::{split_ordered_component_cow, KeyRange, KeyRanges},
    row_key::{row_key, split_key},
};
use rtdb_value::{error::{Anomaly, Result}, id::TableRef};
use rtdb_domain::scope::{RowAccess, ScopeFilter};
use sha2::{Digest, Sha256};

use rtdb_index::{derive::ordered_keys, projection::VersionId, router::CommittedRouter, section::{IndexRead, ScanDirection, SectionKey, SignedEntry, front::{RangeFront, Reading}}, total::TotalFrame, ranked_sections::RankedSectionsAtPlace};
use rtdb_text_epochs::epochs::{self, PartitionLimit, PublishedStatistics};
use rtdb_index_witness::witness::{DerivedFootprint, MembershipRange, TotalTime};
use rtdb_typed_model::workspace;
use rtdb_typed_model::operators::optimizer::{Choice, Cost, Estimate, Reason, Speculation, Withheld};
use rtdb_typed_model::operators::planning::{
    plan_rank, plan_scan, scan_receipt_from_choice, RankKind, RankPlanInputs, RankStrategy, ScanPlanInputs,
    ShownReceipt,
};
use rtdb_index::lifecycle::SectionCoverage;
use crate::{
    ordered_merge::{order_slices, Candidate, OrderedMerge, Steps}, page_note::{end_page, GroupsRead},
    query::{
        leaf_place, leaf_walk::{self, LeafHead}, LeafOrder, RankQuery, RankedWindow, SpatialProbe, VectorCandidate,
        VectorCandidates, VectorRanking, VectorStatistics,
    },
    text::{Document, TextRead}, total_basis::TotalBasis,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod after_window;
mod analytics;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod answer_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ended_page;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(crate) mod first_rows;
mod expiry_rows;
mod held;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod held_windows;
#[cfg(any(test, feature = "test-support"))]
pub mod operator_cases;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod aggregate_stop;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod bound_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_policy;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_room;
pub mod arrow_answer;
mod primary;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_w29_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_w30_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_w31_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_w32_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_w42_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_w43_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_page;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod select_step;
mod spatial_filter;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod walk_ranges;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod window_rows;
mod work;

use aggregate_stop::{Stop, group_part, stopped};
pub use ended_page::{PageLoss, PageTold, page_told};
pub use expiry_rows::ExpiryWindow;
use first_rows::{Offered, no_rows, offer};
use held::{Held, Reads, Sought};
pub(crate) use held::Reach;
use rtdb_typed_model::read::reader_reach::{Opens, opens};
use rtdb_typed_model::operators::seek::{self as index, ReadSeek, ordered_rows_admitted, point_ids_for, scope_reach};

/// The caller's managed writer scope, when the request names an epoch.
pub struct ReadIndexScope {
    pub epoch: WriterEpoch,
    pub pool: Option<String>,
}

pub use primary::{
    empty_columnar_batch, evaluate_filter_mask, filter_columnar_batch, filter_supports_vectorized, primary_keyset,
    require_primary_ranges, PrimaryColumnarPlan, PrimaryPrefix, PrimaryWalk, RowRange, RowWindow,
};
pub use row_page::RowPage;
pub(crate) use walk_ranges::owed_ranges;
use walk_ranges::page_cut;
pub use work::{AnswerWitness, JoinWork, QueryWork, ReadRefusal, ReadReport, WorkClock};

pub fn record_work(report: &ReadReport, work: &[QueryWork]) {
    report.record(work);
}

/// The canonical logical (place, id) keys of a row query on a placed table.
pub fn point_keys(query: &Query, placed: bool) -> Option<Vec<(Vec<u8>, Vec<u8>)>> {
    let predicate = &query.predicate;
    let rows = matches!(query.shape, Shape::Rows { .. } | Shape::PrimaryRows { .. });
    let ids: BTreeSet<_> = point_ids_for(predicate, placed, rows)?.into_iter().collect();
    Some(predicate.partition_in.iter().flat_map(|place| {
        ids.iter().map(move |id| (place.clone(), (*id).clone()))
    }).collect())
}

/// A stage's coverage and a recorded failure from its pinned sections.
pub struct StageProgress {
    pub coverage: SectionCoverage,
    pub failure: Option<StageFailure>,
}

/// What a recorded answer keeps of a row whose erase ends it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowUnits {
    pub version: VersionId,
    pub valid: rtdb_typed_model::model::ValidTime,
    pub units: BTreeSet<Vec<u8>>,
}

/// A projection of one ordinary answer. The frame alone names neither its
/// column nor its continuation. Keep the ordinal for parallel witness slots.
/// The same borrow prevents reuse of the builder and release of the read
/// until the last derived row (including one held across an await) expires.
pub struct AlignedBinaryPage<'a> {
    query: usize,
    column: &'a str,
    answer: &'a TypedAnswer,
    frame: rtdb_storage_encoding::aligned::AlignedFrameRef<'a>,
}

impl<'a> AlignedBinaryPage<'a> {
    pub fn query(&self) -> usize { self.query }
    pub fn column(&self) -> &'a str { self.column }
    pub fn answer(&self) -> &'a TypedAnswer { self.answer }
    pub fn frame(&self) -> rtdb_storage_encoding::aligned::AlignedFrameRef<'a> { self.frame }
}

/// Project only the selected cells already present in an admitted row page.
/// Place is a routing label. Neither an ancestor database nor a staged
/// origin can be represented by the local committed position alone.
pub fn aligned_binary_page<'a>(
    answers: &'a [TypedAnswer], query: usize, column: &'a str, builder: &'a mut rtdb_storage_encoding::aligned::AlignedFrameBuilder,
) -> std::result::Result<AlignedBinaryPage<'a>, rtdb_storage_encoding::aligned::FrameError> {
    use rtdb_storage_encoding::aligned::{FrameError, FrameRow};
    let answer = answers.get(query).ok_or(FrameError::Projection)?;
    if !answer.def.column(column).is_some_and(|field| field.ty == rtdb_typed_model::model::ColumnType::Binary) {
        return Err(FrameError::Projection);
    }
    let rows = match &answer.answer {
        Answer::Rows { rows, .. } | Answer::SectionRows { rows, .. } => rows,
        _ => return Err(FrameError::Projection),
    };
    let frame = builder.try_build(rows.iter().map(|(row, origin)| {
        let AdapterOrigin::Committed { database: None, position } = origin else {
            return Err(FrameError::Projection);
        };
        let Some(TypedValue::Binary(value)) = row.columns.get(column) else {
            return Err(FrameError::Projection);
        };
        Ok(FrameRow { key: &row.id, value, label: &row.place, epoch: *position })
    }))?;
    Ok(AlignedBinaryPage { query, column, answer, frame })
}

/// How the source serves vector ranks for a place without a learned router.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum VectorRouting {
    Calibrated,
    Exact,
}

pub use read_w43_step::RowTime;

impl RowTime {
    pub fn live_at(self, cut: Timestamp) -> Option<Timestamp> {
        read_w43_step::resolve(self, cut)
    }
}

/// Resources and views are held by the caller at one admitted cut.
pub trait SectionSource: OwnerSectionSource {
    /// The clock captured for live rows. Storage and evidence still use the selected prefix.
    fn expiry_at(&self) -> Timestamp;

    fn instant_selection(&self, query: &Query, budget: &mut Self::Budget) -> impl Future<Output = Result<series::Selection>> + Send;

    fn generation(&self, table: &TableRef) -> u64;
    fn stage_progress(&self, key: &SectionKey) -> impl Future<Output = Result<StageProgress>> + Send;
    fn vector_routing(&self) -> VectorRouting { VectorRouting::Calibrated }
    /// The latest captured basis of a durable reader, even when it answers an older retained cut.
    fn applied_version(&self) -> Option<rtdb_storage_encoding::coord::Version> { None }
    fn visibility_column(&self, table: &TableRef) -> Option<&str>;
    /// The published corpus this source holds at its pinned cut. A source
    /// without a published corpus serves the exact admitted section summary. So does a source that holds a document
    /// expired by `live_at`.
    fn text_statistics(
        &self, _key: &SectionKey, _place: &[u8], _terms: &[&[u8]], _access: RowAccess<'_>, _live_at: Timestamp, _limit: usize,
    ) -> std::result::Result<Option<PublishedStatistics>, PartitionLimit> { Ok(None) }

    /// The same private label identity used by the captured published axes.
    fn text_statistics_label(&self, _label: &[u8]) -> Result<[u8; 32]> {
        Err(Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "The captured corpus has no statistics label identity"))
    }

    fn kept_erased_total(&self, key: &SectionKey, place: &[u8], valid_until: Timestamp) -> Result<rtdb_index::total::KeptTotal>;
    fn kept_erased_places<'a>(&'a self, key: &'a SectionKey) -> impl Iterator<Item = &'a [u8]>;
    fn grouped_carries(
        &self, key: &SectionKey, prefix: &[u8], valid_until: Timestamp, width: usize,
    ) -> Result<(rtdb_index::section::WideSummary, Option<Timestamp>)>;

    /// Opens the `units` and `expires` index tables the read seeks.
    fn prepare_units(&mut self, tables: &BTreeSet<TableRef>) -> impl Future<Output = Result<()>> + Send;
    /// Resolves at most `wanted` keys of the table's `expires` index from the start of `range`. A retired key counts,
    /// so ended lifetimes cannot make a window unbounded.
    fn expiries(&self, table: &TableName, range: &KeyRange, wanted: std::num::NonZeroUsize, budget: &mut Self::Budget)
        -> impl Future<Output = Result<ExpiryWindow>> + Send;
    /// With a limit, `Places` must either return a complete selection or refuse.
    fn keys(&self, index: KeyIndex, table: &TableName, ranges: Vec<KeyRange>, wanted: Option<usize>, budget: &mut Self::Budget)
        -> impl Future<Output = Result<Vec<Vec<u8>>>> + Send;
    /// One group per requested range in order, including empty groups.
    /// Resolve shadowing before filtering scope-admitted pieces at the requested time.
    fn rows(&self, def: &Defined, ranges: Vec<KeyRange>, time: RowTime, budget: &mut Self::Budget)
        -> impl Future<Output = Result<Vec<Vec<(VersionId, AdapterRow)>>>> + Send;
    /// The units of every row that [`Self::rows`] gives at the cut's clock. It holds no column of them.
    fn row_units(&self, def: &Defined, ranges: Vec<KeyRange>, budget: &mut Self::Budget)
        -> impl Future<Output = Result<Vec<RowUnits>>> + Send;
    fn reads_point_cells(&self, _table: &TableRef) -> bool { false }

    /// Filter at the cut clock for ordinary pages. Only expiry pages omit the time filter.
    /// `valid` is the valid time the read asks for: a row's history is read only as far as it needs to answer there
    /// ([`rtdb_typed_model::changes::HistoryWindow`]).
    fn primary_rows(
        &self, def: &Defined, walk: &mut PrimaryWalk<'_>, valid: rtdb_typed_model::filter::ValidSelect,
        live_at: Option<Timestamp>, budget: &mut Self::Budget,
    ) -> impl Future<Output = Result<RowWindow>> + Send;
    fn sections(&self, key: &SectionKey, ranges: &KeyRanges, routers: &[CommittedRouter], budget: &mut Self::Budget)
        -> impl Future<Output = Result<Self::Sections>> + Send;
    /// The fronts of `ranges` for a page in key order, one for each range. What a front holds after its stop is incomplete.
    fn fronts(&self, key: &SectionKey, ranges: &[KeyRange], reading: Reading, budget: &mut Self::Budget)
        -> impl Future<Output = Result<Vec<RangeFront<Self::Sections>>>> + Send;
    fn routers(&self, budget: &mut Self::Budget) -> impl Future<Output = Result<Vec<CommittedRouter>>> + Send;
}

/// The fixed lookup indexes used to locate candidate places and rows.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum KeyIndex {
    Places,
    Units,
}

impl KeyIndex {
    pub fn table(self, table: &TableName) -> TableRef {
        match self {
            Self::Places => Index::Places.of(table),
            Self::Units => Index::Units.of(table),
        }
    }
}

/// Signed inputs of a ranked or ordered page at its admitted cut and evaluation clock.
pub trait RankedPageSource: Sync {
    type Budget: Admission;
    type Sections: ReadSections;

    fn generation(&self, table: &TableRef) -> u64;
    fn visibility_column(&self, table: &TableRef) -> Option<&str>;
    fn text_statistics(
        &self, key: &SectionKey, place: &[u8], terms: &[&[u8]], access: RowAccess<'_>, live_at: Timestamp, limit: usize,
    ) -> std::result::Result<Option<PublishedStatistics>, PartitionLimit>;
    fn text_statistics_label(&self, label: &[u8]) -> Result<[u8; 32]>;
    /// One group in request order per point, including an empty group for a resolved miss.
    /// Split owners contribute to the same point before the caller joins posting identities.
    fn rows(&self, def: &Defined, ranges: Vec<KeyRange>, budget: &mut Self::Budget)
        -> impl Future<Output = Result<Vec<Vec<(VersionId, AdapterRow)>>>> + Send;
    fn sections(&self, key: &SectionKey, ranges: &KeyRanges, routers: &[CommittedRouter], budget: &mut Self::Budget)
        -> impl Future<Output = Result<Self::Sections>> + Send;
    /// The fronts of `ranges` for a page in key order, one for each range. What a front holds after its stop is incomplete.
    fn fronts(&self, key: &SectionKey, ranges: &[KeyRange], reading: Reading, budget: &mut Self::Budget)
        -> impl Future<Output = Result<Vec<RangeFront<Self::Sections>>>> + Send;
    fn routers(&self, budget: &mut Self::Budget) -> impl Future<Output = Result<Vec<CommittedRouter>>> + Send;
    fn applied_version(&self) -> Option<rtdb_storage_encoding::coord::Version>;
    fn vector_routing(&self) -> VectorRouting;
}

/// Adapts a captured section source to the port that a page and its replay both read through.
pub struct ServingRanked<'a, S>(pub &'a S);

impl<S: SectionSource> RankedPageSource for ServingRanked<'_, S> {
    type Budget = S::Budget;
    type Sections = S::Sections;

    fn generation(&self, table: &TableRef) -> u64 { self.0.generation(table) }
    fn visibility_column(&self, table: &TableRef) -> Option<&str> { self.0.visibility_column(table) }
    fn text_statistics(
        &self, key: &SectionKey, place: &[u8], terms: &[&[u8]], access: RowAccess<'_>, live_at: Timestamp, limit: usize,
    ) -> std::result::Result<Option<PublishedStatistics>, PartitionLimit> {
        self.0.text_statistics(key, place, terms, access, live_at, limit)
    }
    fn text_statistics_label(&self, label: &[u8]) -> Result<[u8; 32]> { self.0.text_statistics_label(label) }
    async fn rows(&self, def: &Defined, ranges: Vec<KeyRange>, budget: &mut Self::Budget) -> Result<Vec<Vec<(VersionId, AdapterRow)>>> {
        self.0.rows(def, ranges, RowTime::Cut, budget).await
    }
    async fn sections(&self, key: &SectionKey, ranges: &KeyRanges, routers: &[CommittedRouter], budget: &mut Self::Budget) -> Result<Self::Sections> {
        self.0.sections(key, ranges, routers, budget).await
    }
    async fn fronts(&self, key: &SectionKey, ranges: &[KeyRange], reading: Reading, budget: &mut Self::Budget) -> Result<Vec<RangeFront<Self::Sections>>> {
        self.0.fronts(key, ranges, reading, budget).await
    }
    async fn routers(&self, budget: &mut Self::Budget) -> Result<Vec<CommittedRouter>> { self.0.routers(budget).await }
    fn applied_version(&self) -> Option<rtdb_storage_encoding::coord::Version> { self.0.applied_version() }
    fn vector_routing(&self) -> VectorRouting { self.0.vector_routing() }
}

pub struct ReadResult {
    pub answers: Vec<TypedAnswer>,
    pub fuse_inputs: BTreeMap<usize, Vec<TypedAnswer>>,
    pub work: Vec<QueryWork>,
}

/// Seek the entries of the unit, then hydrate only the row keys they name.
pub(crate) async fn unit_rows<S: SectionSource>(
    source: &S, defined: &Defined, predicate: &Predicate, unit: &Posting, destinations: Option<&BTreeSet<Vec<u8>>>,
    budget: &mut S::Budget,
) -> Result<Vec<(VersionId, AdapterRow)>> {
    let entries = source.keys(KeyIndex::Units, &predicate.table, vec![unit.entries()], None, budget).await?;
    let keys: BTreeSet<_> = entries.iter().filter_map(|entry| rtdb_typed_model::seek::unit_row(entry)).collect();
    unit_point_rows(source, defined, predicate, keys, destinations, budget).await
}

/// As [`unit_rows`], and it holds no column of a row.
pub(crate) async fn unit_row_units<S: SectionSource>(
    source: &S, defined: &Defined, predicate: &Predicate, unit: &Posting, destinations: Option<&BTreeSet<Vec<u8>>>,
    budget: &mut S::Budget,
) -> Result<Vec<RowUnits>> {
    let entries = source.keys(KeyIndex::Units, &predicate.table, vec![unit.entries()], None, budget).await?;
    let keys = entries.iter().filter_map(|entry| rtdb_typed_model::seek::unit_row(entry)).collect();
    source.row_units(defined, unit_points(predicate, keys, destinations), budget).await
}

/// The points of `keys` at the places that the read admits.
fn unit_points(predicate: &Predicate, keys: BTreeSet<Vec<u8>>, destinations: Option<&BTreeSet<Vec<u8>>>) -> Vec<KeyRange> {
    let keys = keys.into_iter().filter(|key| {
        split_key(key).is_some_and(|(place, _)| {
            destinations.map_or_else(|| predicate.admits_place(&place), |places| places.contains(&place))
        })
    });
    keys.map(|key| rtdb_typed_model::seek::row_point(&key)).collect()
}

async fn unit_point_rows<S: SectionSource>(
    source: &S, defined: &Defined, predicate: &Predicate, keys: BTreeSet<Vec<u8>>,
    destinations: Option<&BTreeSet<Vec<u8>>>, budget: &mut S::Budget,
) -> Result<Vec<(VersionId, AdapterRow)>> {
    let ranges = unit_points(predicate, keys, destinations);
    Ok(source.rows(defined, ranges, RowTime::Cut, budget).await?.into_iter().flatten().collect())
}

/// The place that each entry of the place index names.
fn indexed_places(entries: &[Vec<u8>]) -> impl Iterator<Item = Vec<u8>> + '_ {
    entries.iter().filter_map(|key| split_ordered_component_cow(key)).map(|(place, _)| place.into_owned())
}

/// The parts of the unit's entries that a page reads, in the order of their keys. They hold every entry of each place that
/// the read selects and none of another place ([`Posting::entries_at`]), so the work of a page says nothing of the places
/// that it leaves out. Every put writes the entry of its place in its own batch, so the members of a family are those at the
/// cut. A member without that entry would be missing from the page, and nothing would show it.
async fn unit_ranges<S: SectionSource>(
    source: &S, predicate: &Predicate, unit: &Posting, destinations: Option<&BTreeSet<Vec<u8>>>, budget: &mut S::Budget,
) -> Result<Vec<KeyRange>> {
    let found: BTreeSet<Vec<u8>>;
    let places = match (destinations, predicate.partition_selection()) {
        (Some(places), _) => places,
        (None, PartitionSelection::Every) => return Ok(vec![unit.entries()]),
        (None, PartitionSelection::Listed(places)) => places.all(),
        (None, PartitionSelection::Prefixes { listed, prefixes }) => {
            let members = prefixes.all().iter().map(|family| rtdb_typed_model::seek::prefix_entries(family)).collect();
            let entries = source.keys(KeyIndex::Places, &predicate.table, members, None, budget).await?;
            let members = indexed_places(&entries).filter(|place| predicate.admits_place(place));
            found = listed.iter().cloned().chain(members).collect();
            &found
        }
        (None, PartitionSelection::Members) =>
            return Err(invalid_predicate("The places of a registry were not resolved for a unit page")),
    };
    unit.entries_at(places).ok_or_else(|| invalid_predicate("A selected place has no storage key"))
}

/// A page of the rows of a unit at the selected places. It walks one place after the other ([`unit_ranges`]).
async fn unit_page<S: SectionSource>(
    source: &S, defined: &Defined, query: &Query, unit: &Posting, destinations: Option<&BTreeSet<Vec<u8>>>,
    budget: &mut S::Budget, mut work: Option<&mut QueryWork>, max_page_bytes: Option<u64>,
) -> Result<Answer<AdapterRow>> {
    let Shape::UnitRows { project, limit, after } = &query.shape else { return Err(rtdb_typed_model::query::other_shape()) };
    let limit = effective_limit(*limit);
    let wanted = read_w29_step::page_lookahead(limit);
    let tests = rtdb_typed_model::filter::SpatialTests::new(&query.predicate).map_err(invalid_predicate)?;
    let mut ranges = unit_ranges(source, &query.predicate, unit, destinations, budget).await?;
    resume_unit_ranges(&mut ranges, unit, after.as_ref());
    let mut page = UnitPage { rows: Vec::new(), bytes: max_page_bytes.map(PageBytes::new), emitted: 0, last: None };
    for mut unread in ranges {
        loop {
            let entries = source.keys(KeyIndex::Units, &query.predicate.table, vec![unread.clone()], Some(wanted), budget).await?;
            let keys: BTreeSet<_> = entries.iter().filter_map(|entry| rtdb_typed_model::seek::unit_row(entry)).collect();
            let exhausted = bound_step::unit_exhausted(keys.len(), wanted);
            let keys: BTreeSet<_> = keys.into_iter().take(wanted).collect();
            let Some(next) = keys.last() else { break; };
            unread = key_walk::after(false, unread, &unit.entry(next), false);
            let hydrated = unit_point_rows(source, defined, &query.predicate, keys, destinations, budget).await?;
            if !page.append(hydrated, &tests, project, limit, work.as_deref_mut())? {
                return Ok(Answer::Rows { rows: page.rows, resume: page.last });
            }
            if exhausted { break; }
        }
    }
    Ok(Answer::Rows { rows: page.rows, resume: None })
}

fn resume_unit_ranges(ranges: &mut Vec<KeyRange>, unit: &Posting, after: Option<&Keyset>) {
    if let Some(after) = after.and_then(rtdb_typed_model::query::unit_page_key) {
        let cursor = unit.entry(after);
        for range in ranges.iter_mut() { *range = key_walk::after(false, std::mem::take(range), &cursor, false); }
        ranges.retain(|range| key_walk::open(&range.0, &range.1));
    }
}

/// All valid slices of one key enter a page together and spend one row slot.
struct UnitPage {
    rows: Vec<AdapterRow>,
    bytes: Option<PageBytes>,
    emitted: usize,
    last: Option<Keyset>,
}

impl UnitPage {
    fn append(
        &mut self, hydrated: Vec<(VersionId, AdapterRow)>, tests: &rtdb_typed_model::filter::SpatialTests<'_>, project: &Projection, limit: usize,
        mut work: Option<&mut QueryWork>,
    ) -> Result<bool> {
        let mut rows = BTreeMap::<_, Vec<AdapterRow>>::new();
        for (_, (row, origin)) in hydrated {
            if tests.check(&row)? {
                rows.entry(row.key()).or_default().push((row, origin));
            }
        }
        for (key, slices) in rows {
            if let Some(work) = &mut work { work.examined(slices.len() as u64, true); }
            if bound_step::is_full(self.emitted, limit) { return Ok(false); }
            if !self.push(key, slices, project)? { return Ok(false); }
        }
        Ok(true)
    }

    fn push(&mut self, key: Vec<u8>, mut slices: Vec<AdapterRow>, project: &Projection) -> Result<bool> {
        let next = Keyset(vec![TypedValue::Binary(key)]);
        if let Some(bytes) = &mut self.bytes {
            let row_bytes = slices.iter()
                .try_fold(0u64, |sum, (row, _)| sum.checked_add(rtdb_typed_model::query::checked_projected_hit_bytes(row, project)?));
            if !page_takes(bytes, row_bytes, rtdb_typed_model::query::checked_keyset_bytes(&next))? { return Ok(false); }
        }
        slices.sort_unstable_by_key(|(row, _)| row.valid.from);
        self.rows.extend(slices.into_iter().map(|(row, origin)| (project.apply(row), origin)));
        self.last = Some(next);
        self.emitted += 1;
        Ok(true)
    }
}

/// The entries of an ordered index in `ranges`, held no further than `reach`.
pub(crate) async fn index_entries<S: SectionSource>(
    source: &S, key: &SectionKey, ranges: Vec<KeyRange>, reach: Reach, budget: &mut S::Budget, temporal: Option<(ValidSelect, i64)>,
) -> Result<Vec<Vec<u8>>> {
    let held = Held::open(&ServingRanked(source), key, &ranges, reach, budget).await?;
    let reads = held.reads();
    held_entries(&reads, &ranges, temporal.map(|(valid, now)| (valid.section_window(), now)), budget)
}

/// The entries of each range in the sections that hold it, in the order of the ranges.
fn held_entries(
    reads: &Reads<'_>, ranges: &[KeyRange], temporal: Option<(rtdb_index::section::ValidSlice, i64)>, budget: &mut impl Admission,
) -> Result<Vec<Vec<u8>>> {
    let mut entries = Vec::new();
    for range in ranges {
        for entry in ordered_keys(reads.at(range)?, range, ScanDirection::Forward, temporal) {
            budget.charge((entry.len() + std::mem::size_of::<Vec<u8>>()) as u64)?;
            entries.push(entry.to_vec());
        }
    }
    Ok(entries)
}

async fn indexed_members<S: SectionSource>(
    captured: &S, defined: &Defined, membership: MembershipOperand<'_>, family: &[u8], scope: &ScopeFilter,
    cut: Cut, budget: &mut S::Budget, mut observation: Option<&mut Sha256>,
) -> Result<(BTreeSet<Vec<u8>>, MembershipRange)> {
    let table = defined.def.table.table_ref();
    let dependency = membership_dependency(&defined.def, membership, family, captured.generation(&table), cut.system_time)?;
    let access = scope.for_table(captured.visibility_column(&table).is_some());
    if access == RowAccess::Hidden { return Ok((BTreeSet::new(), dependency)); }
    let sections = captured.sections(&dependency.section, &KeyRanges::from(&dependency.range), &[], budget).await?;
    let read = sections.read();
    let admitted = if access == RowAccess::All {
        None
    } else {
        let mut keys = BTreeSet::new();
        for key in dependency.registry_keys_at(&read, cut.system_time) {
            budget.charge((key.len() + std::mem::size_of::<Vec<u8>>()) as u64)?;
            keys.insert(key);
        }
        Some(admitted_versions(captured, defined, keys, RowTime::Cut, budget).await?)
    };
    let mut places = BTreeSet::new();
    let visible = read.with_admitted_versions(admitted.as_ref());
    for place in dependency.members_at(&visible, cut.system_time) {
        budget.charge((place.len() + std::mem::size_of::<Vec<u8>>()) as u64)?;
        if let Some(observation) = &mut observation {
            observation.update((place.len() as u64).to_le_bytes());
            observation.update(&place);
        }
        places.insert(place);
    }
    Ok((places, dependency))
}

/// Resolve one admitted indexed IN, retaining every registry interval and deduplicating the destinations.
pub(crate) async fn resolve_key_in<S: SectionSource>(
    source: &S, definitions: &BTreeMap<TableName, Defined>, predicate: &Predicate, cut: Cut, scope: &ScopeFilter,
    budget: &mut S::Budget, mut registry: Option<&mut Sha256>,
) -> Result<(BTreeSet<Vec<u8>>, Vec<MembershipRange>)> {
    let mut members = BTreeSet::new();
    for place in predicate.exact_destinations() {
        budget.charge(select_step::together(place.len(), std::mem::size_of::<Vec<u8>>()) as u64)?;
        members.insert(place.clone());
    }
    let mut dependencies = Vec::new();
    for (family, membership) in predicate.memberships() {
        let defined = definitions.get(&membership.registry.table).ok_or_else(|| unknown_table(&membership.registry.table))?;
        let mut observed = registry.is_some().then(Sha256::new);
        let (places, dependency) = indexed_members(source, defined, membership, family, scope, cut, budget, observed.as_mut()).await?;
        budget.charge(select_step::membership_bytes(
            std::mem::size_of::<MembershipRange>(), dependency.place.len(), dependency.family.len(),
            dependency.range.0.len(), dependency.range.1.len(),
        ) as u64)?;
        if let (Some(registry), Some(observed)) = (&mut registry, observed) {
            registry.update(dependency.section.generation.to_le_bytes());
            registry.update(dependency.section.identity);
            registry.update(observed.finalize());
        }
        members.extend(places);
        dependencies.push(dependency);
    }
    Ok((members, dependencies))
}

/// Resolves the registry selector for both owner pinning and the signed typed read.
pub fn membership_dependency(
    def: &TableDef, membership: MembershipOperand<'_>, family: &[u8], generation: u64, time: Timestamp,
) -> Result<MembershipRange> {
    let (columns, member_column) = membership_columns(def, membership)?;
    let section = section_key(def, &membership.registry.index, generation)
        .ok_or_else(|| invalid_predicate("No membership section"))?;
    let range = membership.selector.key_range(&membership.registry.partition_key)?;
    let valid = def.valid_time().then(|| membership_valid(membership.registry, time).section_window());
    Ok(MembershipRange {
        section, range, place: membership.registry.partition_key.clone(), family: family.to_vec(), arity: columns.len(), member_column, valid,
    })
}

fn membership_columns<'a>(def: &'a TableDef, membership: MembershipOperand<'_>) -> Result<(&'a [String], usize)> {
    let Some(IndexKind::Ordered { columns }) = def.index(&membership.registry.index).map(|index| &index.kind) else {
        return Err(invalid_predicate("The indexed IN names no ordered membership index"));
    };
    let member_column = member_position(def, columns, &membership.registry.member_column)
        .ok_or_else(|| invalid_predicate("The member column must be a declared Binary or Id column in the membership index"))?;
    if !selector_matches(def, columns, membership.selector) {
        return Err(invalid_predicate("The membership selector values must fit the leading ordered index columns"));
    }
    require_membership_table(def, membership.registry)?;
    Ok((columns, member_column))
}

/// The place of the member column in an index, where it is declared and names a member.
fn member_position(def: &TableDef, columns: &[String], member: &str) -> Option<usize> {
    columns.iter().position(|name| name == member)
        .filter(|_| def.column(member).is_some_and(|column| matches!(column.ty, ColumnType::Binary | ColumnType::Id)))
}

/// Whether each value of a selector fits the index column at its place.
fn selector_matches(def: &TableDef, columns: &[String], selector: MembershipSelectorRef<'_>) -> bool {
    let tuple = |values: &[TypedValue]| answer_step::selector_fits(values.len(), columns.len())
        && values.iter().zip(columns).all(|(value, name)| def.column(name).is_some_and(|column| {
            answer_step::column_admits(value.is_null(), column.nullable, column.ty.admits(value))
        }));
    match selector {
        MembershipSelectorRef::Group(group) => select_step::is_whole_key(group.len(), columns.len(), tuple(group)),
        MembershipSelectorRef::Prefix(prefix) => tuple(prefix),
        MembershipSelectorRef::Range { lower, upper } => select_step::ends_fit(lower.map(tuple), upper.map(tuple)),
    }
}

/// Refuses a membership table whose rows expire, or that has not the valid time that the registry asks for.
fn require_membership_table(def: &TableDef, registry: &MembershipRegistry) -> Result<()> {
    match read_step::check_membership_table(
        def.expires,
        def.valid_time(),
        registry.valid.is_some_and(|valid| valid != ValidSelect::All),
        registry.valid.is_some_and(|valid| valid.section_window().width() == 0),
    ) {
        read_step::MembershipTableCheck::Valid => Ok(()),
        read_step::MembershipTableCheck::HasExpiry => {
            Err(invalid_predicate("An indexed IN needs a membership index without row expiry"))
        }
        read_step::MembershipTableCheck::NoValidTime => Err(invalid_predicate("The membership table has no valid time")),
        read_step::MembershipTableCheck::EmptyWindow => Err(invalid_predicate("The membership valid-time window is empty")),
    }
}

pub(crate) fn membership_valid(registry: &MembershipRegistry, captured: Timestamp) -> ValidSelect {
    registry.valid.unwrap_or(ValidSelect::At(captured.0))
}

type ProjectedKeys = BTreeMap<Vec<u8>, Vec<u8>>;

/// One destination union at a fixed cut, owner, reader scope and erase mask.
/// An ordered key contributes at most once to this union. The caller still
/// retains every interval in the witness, including empty and repeated ones.
pub struct RegistryReplay {
    repeated: BTreeMap<(TableRef, Vec<u8>), BTreeMap<RegistryProjection, ProjectedKeys>>,
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct RegistryProjection {
    section: SectionKey,
    arity: usize,
    member_column: usize,
    valid: Option<rtdb_index::section::ValidSlice>,
}

impl RegistryReplay {
    pub fn for_predicate(predicate: &Predicate) -> Self {
        Self::new(predicate.memberships().map(|(_, operand)| {
            (operand.registry.table.table_ref(), operand.registry.partition_key.clone())
        }))
    }

    pub fn for_ranges<'a>(ranges: impl Iterator<Item = &'a MembershipRange>) -> Self {
        Self::new(ranges.map(|range| (range.section.table.clone(), range.place.clone())))
    }

    fn new(places: impl Iterator<Item = (TableRef, Vec<u8>)>) -> Self {
        let mut seen = BTreeSet::new();
        let mut repeated = BTreeMap::new();
        for place in places {
            if !seen.insert(place.clone()) { repeated.entry(place).or_default(); }
        }
        Self { repeated }
    }

    /// Returns only contributions not already handed to this union.
    pub fn take_members<'a>(
        &mut self, def: &TableDef, generation: u64, membership: &MembershipRange, rows: impl Iterator<Item = &'a Row>,
        access: RowAccess<'_>, visibility: Option<&str>,
    ) -> Result<BTreeSet<Vec<u8>>> {
        if generation != membership.section.generation {
            return Err(invalid_predicate("No retained membership section"));
        }
        let projection = RegistryProjection {
            section: membership.section.clone(), arity: membership.arity,
            member_column: membership.member_column, valid: membership.valid,
        };
        let slot = self.repeated.get_mut(&(membership.section.table.clone(), membership.place.clone()))
            .map(|projections| projections.entry(projection));
        let projected = match slot {
            Some(std::collections::btree_map::Entry::Occupied(entry)) => entry.into_mut(),
            vacant => {
                let columns = registry_columns(def, generation, membership)?;
                let keys = rows.filter(|row| registry_row(row, membership, access, visibility))
                    .filter_map(|row| index::ordered_row_key(columns, row));
                let Some(entry) = vacant else {
                    return Ok(keys.filter_map(|key| membership.member(&key)).collect());
                };
                let projected = entry.or_default();
                index_projection(projected, keys, membership.member_column);
                projected
            }
        };
        Ok(take_projection(projected, membership))
    }
}

fn registry_columns<'a>(def: &'a TableDef, generation: u64, membership: &MembershipRange) -> Result<&'a [String]> {
    def.indexes.iter().find_map(|index| {
        let IndexKind::Ordered { columns } = &index.kind else { return None; };
        let same = section_key(def, &index.name, generation).as_ref() == Some(&membership.section);
        answer_step::registry_matches(membership.arity, columns.len(), same).then_some(columns.as_slice())
    }).ok_or_else(|| invalid_predicate("No retained membership section"))
}

fn registry_row(row: &Row, membership: &MembershipRange, access: RowAccess<'_>, visibility: Option<&str>) -> bool {
    row.place == membership.place
        && membership.valid.is_none_or(|window| rtdb_typed_model::filter::instants::overlaps(
            row.valid.from, row.valid.to, window.from, Some(window.to),
        ))
        && access.admits(visibility.and_then(|column| row.scope_label(column)))
}

fn index_projection(projected: &mut ProjectedKeys, keys: impl Iterator<Item = Vec<u8>>, column: usize) {
    for key in keys {
        let Some(member) = rtdb_index_witness::witness::ordered_member_value(&key, column) else { continue };
        projected.insert(key, member);
    }
}

fn take_projection(projected: &mut ProjectedKeys, membership: &MembershipRange) -> BTreeSet<Vec<u8>> {
    use std::ops::Bound::{Excluded, Included};
    let mut members = BTreeSet::new();
    let (lo, hi) = &membership.range;
    let bounds = rtdb_value::key_bounds::KeyBounds { low: lo, high: Some(hi) };
    if bounds.is_proper() {
        let selected = projected.extract_if((Included(lo), Excluded(hi)), |_, member| {
            rtdb_typed_model::filter::byte_match::bytes_begin(member, &membership.family)
        });
        members.extend(selected.map(|(_, member)| member));
    }
    members
}

async fn describe<S: SectionSource>(captured: &S, defined: &Defined, time: Timestamp) -> Result<Described> {
    let table = defined.def.table.table_ref();
    let generation = captured.generation(&table);
    let mut staged = Vec::new();
    for stage in defined.live_staged(time.0) {
        let identity = rtdb_typed_model::index_projection::staged_projection(&defined.def, stage)
            .ok_or_else(|| Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "A staged index has no projection"))?
            .identity();
        let StageProgress { mut coverage, mut failure } =
            captured.stage_progress(&SectionKey { table: table.clone(), identity, generation }).await?;
        for projection in rtdb_typed_model::index_projection::staged_projections(&defined.def, stage) {
            let companion = projection.identity();
            if companion == identity { continue; }
            let next = captured.stage_progress(&SectionKey { table: table.clone(), identity: companion, generation }).await?;
            coverage.held = bound_step::raised_by(coverage.held, next.coverage.held);
            coverage.missing = bound_step::raised_by(coverage.missing, next.coverage.missing);
            coverage.owners = coverage.owners.min(next.coverage.owners);
            failure = StageFailure::first(failure, next.failure);
        }
        staged.push(DescribedStage {
            name: stage.index.name.clone(), identity, definition_digest: stage.definition_digest,
            declared_at_micros: stage.declared_at_micros, coverage, failure,
        });
    }
    Ok(Described { def: defined.def.clone(), uncovered_fields: defined.uncovered_fields.clone(), added: defined.added.clone(), staged })
}

/// The typed read batch awaiting evaluation at an admitted source.
pub struct TypedPages<'q> {
    queries: &'q [Query],
    max_page_bytes: Option<u64>,
}

impl<'q> TypedPages<'q> {
    pub fn plan(queries: &'q [Query]) -> Self {
        Self { queries, max_page_bytes: None }
    }

    /// Bounds each materialized output page (rows plus side metadata) to at most
    /// `max_page_bytes`, without clamping internal corpus index scanning.
    pub fn with_max_page_bytes(mut self, max_page_bytes: Option<u64>) -> Self {
        self.max_page_bytes = max_page_bytes;
        self
    }

    /// The data and registry tables needed to capture the batch.
    pub fn selected_tables(&self) -> BTreeSet<TableName> {
        self.queries.iter().flat_map(Query::predicates).flat_map(Predicate::selected_tables).collect()
    }

    /// Validate the batch before selecting a physical executor, including direct Arrow reads.
    pub fn check(&self) -> Result<()> {
        if !read_step::admits_page_byte_cap(self.max_page_bytes) {
            return Err(invalid_predicate("max_page_bytes must be positive"));
        }
        for query in self.queries {
            if query.is_strict_scan() {
                return Err(invalid_predicate("A strict scan requires the certified Data Read path"));
            }
            require_primary_ranges(query)?;
        }
        Ok(())
    }

    /// Answers the plan at the section source's pinned cut.
    pub async fn evaluate<S: SectionSource>(
        self, captured: &mut S, admission: &mut S::Budget, definitions: &BTreeMap<TableName, Defined>,
        cut: Cut, scope: &ScopeFilter, erasures: [u8; 32], incarnation: u64, clock: Option<WorkClock<'_>>, report: &ReadReport,
    ) -> Result<ReadResult> {
        self.check()?;
        let result = evaluate_pages(
            captured, admission, definitions, self.queries, cut, scope, erasures, incarnation, clock, report, self.max_page_bytes,
        ).await?;
        if self.max_page_bytes.is_some() {
            for answer in &result.answers { answer.check_page_bytes(self.max_page_bytes)?; }
        }
        Ok(result)
    }
}

#[cfg(test)]
#[test]
fn typed_page_plan_captures_each_fusion_component_and_its_registry() {
    use rtdb_typed_model::{
        filter::{IndexedMembership, MembershipSelector}, model::F64, query::{FuseComponent, FuseRank, Projection},
    };

    let first = TableName::new("app", "first").unwrap();
    let second = TableName::new("app", "second").unwrap();
    let registry = TableName::new("app", "registry").unwrap();
    let unindexed = Predicate {
        table: first.clone(), partition_in: BTreeSet::from([vec![1]]), partition_prefixes: BTreeSet::new(),
        valid: ValidSelect::All, filter: None,
    };
    let indexed = Predicate {
        table: second.clone(), partition_in: BTreeSet::new(), partition_prefixes: BTreeSet::new(),
        valid: ValidSelect::All,
        filter: Some(Filter::KeyIn { union: rtdb_typed_model::filter::KeyInputs::scan(vec![2], IndexedMembership {
                registry: MembershipRegistry {
                    table: registry.clone(), index: "membership".into(), partition_key: vec![3],
                    valid: None, member_column: "member".into(),
                },
                selector: MembershipSelector::Prefix(Vec::new()),
            }), residual: None,
        }),
    };
    let component = |predicate, weight| FuseComponent {
        project: Projection::All,
        predicate, rank: FuseRank::Text { index: "search".into(), query: "term".into() },
        weight: F64(weight), staged: Default::default(),
    };
    let queries = [Query {
        predicate: unindexed.clone(),
        shape: Shape::Fuse {
            components: vec![component(unindexed, 1.0), component(indexed, 0.0)],
            limit: 4, after: None,
        },
        staged: Default::default(), section_after: None,
    }];
    assert_eq!(TypedPages::plan(&queries).selected_tables(), BTreeSet::from([first, second, registry]));
}

#[allow(clippy::too_many_arguments)]
async fn evaluate_pages<S: SectionSource>(
    captured: &mut S, admission: &mut S::Budget, definitions: &BTreeMap<TableName, Defined>, queries: &[Query],
    cut: Cut, scope: &ScopeFilter, erasures: [u8; 32], incarnation: u64, clock: Option<WorkClock<'_>>, report: &ReadReport,
    max_page_bytes: Option<u64>,
) -> Result<ReadResult> {
    use page_policy::BatchMode;
    let joins = queries.iter().any(|query| matches!(query.shape, Shape::SpatialJoin { .. } | Shape::NearestJoin { .. }));
    let fusion = queries.iter().any(|query| matches!(query.shape, Shape::Fuse { .. }));
    match page_policy::batch_mode(joins, fusion) {
        BatchMode::Sequence => evaluate_sequence(
            captured, admission, definitions, queries, cut, scope, erasures, incarnation, clock, report, max_page_bytes,
        ).await,
        BatchMode::Expand => evaluate_fused(
            captured, admission, definitions, queries, cut, scope, erasures, incarnation, clock, report, max_page_bytes,
        ).await,
        BatchMode::Direct => {
            let mut work = clock.map_or_else(Vec::new, |_| vec![QueryWork::empty(); queries.len()]);
            let result = answer_at(
                captured, admission, definitions, queries, cut, scope, erasures, incarnation, clock, &mut work, OrderedRowWork::section, |_| max_page_bytes,
            ).await;
            report.record(&work);
            result.map(|answers| ReadResult { answers, fuse_inputs: BTreeMap::new(), work })
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn evaluate_item<S: SectionSource>(
    captured: &mut S, admission: &mut S::Budget, definitions: &BTreeMap<TableName, Defined>, query: &Query,
    cut: Cut, scope: &ScopeFilter, erasures: [u8; 32], incarnation: u64, clock: Option<WorkClock<'_>>, report: &ReadReport,
    max_page_bytes: Option<u64>,
) -> Result<ReadResult> {
    // Keep every completed side until the entire join succeeds, including
    // projection, cursor validation and charging the final page.
    let mut parts = Vec::new();
    let result = match &query.shape {
        Shape::SpatialJoin { .. } => join_answer(
            captured, admission, definitions, query, cut, scope, erasures, incarnation, clock, &mut parts, max_page_bytes,
        ).await,
        Shape::NearestJoin { .. } => nearest_answer(
            captured, admission, definitions, query, cut, scope, erasures, incarnation, clock, &mut parts, max_page_bytes,
        ).await,
        _ => return Box::pin(evaluate_pages(
            captured, admission, definitions, std::slice::from_ref(query), cut, scope, erasures, incarnation, clock, report, max_page_bytes,
        )).await,
    };
    match result {
        Ok(answer) => {
            let work = join_work(clock.is_some(), parts, &answer.answer);
            Ok(ReadResult { answers: vec![answer], fuse_inputs: BTreeMap::new(), work })
        }
        Err(error) => {
            record_refused(clock.is_some(), parts, report);
            Err(error)
        }
    }
}

fn record_sequence_refusal(
    clocked: bool, work: &mut Vec<QueryWork>, item_report: &ReadReport, slots: usize, report: &ReadReport,
) {
    if clocked {
        let partial = item_report.refused();
        if partial.is_empty() {
            work.push(QueryWork::empty());
        } else {
            work.extend(partial);
        }
        work.resize_with(slots, QueryWork::empty);
        report.record(work);
    }
}

#[allow(clippy::too_many_arguments)]
async fn evaluate_sequence<S: SectionSource>(
    captured: &mut S, admission: &mut S::Budget, definitions: &BTreeMap<TableName, Defined>, queries: &[Query],
    cut: Cut, scope: &ScopeFilter, erasures: [u8; 32], incarnation: u64, clock: Option<WorkClock<'_>>, report: &ReadReport,
    max_page_bytes: Option<u64>,
) -> Result<ReadResult> {
    // A join's right reads depend on its left page, so each query of the batch is answered in turn at the cut.
    let mut answers = Vec::with_capacity(queries.len());
    let mut fuse_inputs = BTreeMap::new();
    let mut work = Vec::new();
    for (number, query) in queries.iter().enumerate() {
        let item_report = ReadReport::from(clock.is_some());
        let result = evaluate_item(
            captured, admission, definitions, query, cut, scope, erasures, incarnation, clock, &item_report, max_page_bytes,
        ).await;
        let result = match result {
            Ok(result) => result,
            Err(error) => {
                record_sequence_refusal(clock.is_some(), &mut work, &item_report, queries.len(), report);
                return Err(error);
            }
        };
        answers.extend(result.answers);
        work.extend(result.work);
        if let Some(inputs) = result.fuse_inputs.into_values().next() { fuse_inputs.insert(number, inputs); }
    }
    report.record(&work);
    Ok(ReadResult { answers, fuse_inputs, work })
}

fn expand_queries(definitions: &BTreeMap<TableName, Defined>, queries: &[Query], cut: Cut) -> Result<(Vec<Query>, Vec<bool>)> {
    let mut expanded = Vec::new();
    let mut component_slots = Vec::new();
    for query in queries {
        if let Shape::Fuse { components, after, .. } = &query.shape {
            query.check_fuse().map_err(invalid_predicate)?;
            if let Some(after) = after { after.check_cut(cut.basis)?; }
            for component in components {
                let table = &component.predicate.table;
                let defined = definitions.get(table).ok_or_else(|| unknown_table(table))?;
                component.project.check(&defined.def).map_err(invalid_predicate)?;
            }
            expanded.extend(query.fuse_queries().ok_or_else(rtdb_typed_model::query::other_shape)?);
            component_slots.resize(expanded.len(), true);
        } else {
            expanded.push(query.clone());
            component_slots.push(false);
        }
    }
    Ok((expanded, component_slots))
}

fn merged_reports(queries: &[Query], work: Vec<QueryWork>, clocked: bool) -> Vec<QueryWork> {
    let mut reports = work.into_iter();
    let mut merged_work = Vec::new();
    for query in queries {
        if let Shape::Fuse { components, .. } = &query.shape {
            if clocked {
                merged_work.push(QueryWork::fused(reports.by_ref().take(components.len())));
            }
        } else if let Some(report) = reports.next() {
            merged_work.push(report);
        }
    }
    merged_work
}

fn fusion_generation<S: SectionSource>(
    captured: &S, definitions: &BTreeMap<TableName, Defined>, components: &[rtdb_typed_model::query::FuseComponent],
    scope: &ScopeFilter, erasures: [u8; 32], incarnation: u64,
) -> Result<[u8; 32]> {
    let mut generation = Sha256::new_with_prefix(b"rtdb.typed-fuse.cursor.generation\0")
        .chain_update(before_request(&[], incarnation.to_be_bytes(), scope.read_fingerprint(), erasures));
    for component in components {
        let name = &component.predicate.table;
        let table_generation = captured.generation(&name.table_ref());
        let defined = definitions.get(name).ok_or_else(|| unknown_table(name))?;
        let key = section_key(&defined.def, component.rank.index(), table_generation)
            .ok_or_else(|| invalid_predicate("No ranked projection"))?;
        generation.update(joined(&key.identity, &table_generation.to_be_bytes()));
    }
    Ok(generation.finalize().into())
}

#[allow(clippy::too_many_arguments)]
async fn evaluate_fused<S: SectionSource>(
    captured: &mut S, admission: &mut S::Budget, definitions: &BTreeMap<TableName, Defined>, queries: &[Query],
    cut: Cut, scope: &ScopeFilter, erasures: [u8; 32], incarnation: u64, clock: Option<WorkClock<'_>>, report: &ReadReport,
    max_page_bytes: Option<u64>,
) -> Result<ReadResult> {
    let (expanded, component_slots) = expand_queries(definitions, queries, cut)?;
    let mut work = clock.map_or_else(Vec::new, |_| vec![QueryWork::empty(); expanded.len()]);
    // Each fusion component must rank its full component window before RRF; `max_page_bytes`
    // bounds the fused output page and every non-fusion query answer below.
    let result = answer_at(captured, admission, definitions, &expanded, cut, scope, erasures, incarnation, clock,
        &mut work, OrderedRowWork::section, |slot| page_policy::output_limit(component_slots.get(slot) == Some(&true), max_page_bytes)).await;
    let mut merged_work = merged_reports(queries, work, clock.is_some());
    report.record(&merged_work);
    let mut individual = result?.into_iter();
    let mut answers = Vec::with_capacity(queries.len());
    let mut fuse_inputs = BTreeMap::new();
    for (number, query) in queries.iter().enumerate() {
        let Shape::Fuse { components, .. } = &query.shape else {
            let answer = individual.next().ok_or_else(|| invalid_predicate("An ordinary query has no answer"))?;
            answers.push(answer);
            continue;
        };
        let generation = fusion_generation(captured, definitions, components, scope, erasures, incarnation)?;
        let inputs: Vec<_> = individual.by_ref().take(components.len()).collect();
        let column = |table: &TableName, index: &str| definitions.get(table).and_then(|defined| vector_column(&defined.def, index));
        let answer = query.fuse_rank_bounded(
            cut, Some(generation), column,
            inputs.iter().map(|input| &input.answer), max_page_bytes,
            |table, name| definitions.get(table).and_then(|defined| defined.def.column(name)).is_some_and(|field| field.nullable), admission,
        )?;
        let first = inputs.first().ok_or_else(|| invalid_predicate("A fusion has no component answer"))?;
        let fused = TypedAnswer {
            def: Arc::clone(&first.def), visibility_column: first.visibility_column.clone(),
            uncovered_fields: first.uncovered_fields.clone(), answer,
            section_footprint: first.section_footprint.clone(), series_digest: None, row_erasure: first.row_erasure.clone(),
            count_contributors: None, row_system_from: None,
        };
        if let Some(telemetry) = merged_work.get_mut(number) { telemetry.returned(&fused.answer); }
        answers.push(fused);
        fuse_inputs.insert(number, inputs);
    }
    report.record(&merged_work);
    Ok(ReadResult { answers, fuse_inputs, work: merged_work })
}

/// Report one item for a refused join, including any partially executed side.
fn record_refused(clocked: bool, parts: Vec<QueryWork>, report: &ReadReport) {
    if bound_step::reports_parts(clocked, parts.len()) { report.record(&[QueryWork::joined(parts.into_iter())]); }
}

/// The digest that a cursor of the spatial join `query` belongs to, over the request, its reader and the two projections it
/// reads. Checks the join and the cut of the cursor it resumes from.
fn spatial_binding<S: SectionSource>(
    captured: &S, query: &Query, (left_def, right_def): (&TableDef, &TableDef), cut: Cut, scope: &ScopeFilter,
    erasures: [u8; 32], incarnation: u64,
) -> Result<Sha256> {
    let Shape::SpatialJoin { index, area, right, relation, distance_m, project, limit, after } = &query.shape else { return Err(rtdb_typed_model::query::other_shape()) };
    query.check_join(left_def, right_def).map_err(invalid_predicate)?;
    if let Some(after) = after {
        rtdb_typed_model::query::ranked::check_ranked_cut(after.cut, cut.basis)?;
    }
    let selection = |def: &TableDef, name: &str| {
        section_key(def, name, captured.generation(&def.table.table_ref()))
            .map(|key| (key.generation, key.identity)).ok_or_else(|| invalid_predicate("No spatial projection"))
    };
    let indexes = (selection(left_def, index)?, selection(right_def, &right.index)?);
    let mut binding = rtdb_typed_model::Sha256Writer::with_prefix(b"rtdb.typed-join.cursor.v2\0");
    binding.update(&before_request(&[], incarnation.to_be_bytes(), scope.read_fingerprint(), erasures));
    binding.value(&(
        (cut.basis, cut.system_time.0, indexes),
        (&query.predicate, &query.staged, index, area, project), (right, relation, distance_m, limit),
    ));
    Ok(binding.finish_digest())
}

/// The geometry column that the spatial projection `index` of `def` holds.
fn spatial_column<'def>(def: &'def TableDef, index: &str) -> Result<&'def String> {
    match def.index(index).map(|index| &index.kind) {
        Some(IndexKind::Spatial { column, .. }) => Ok(column),
        _ => Err(invalid_predicate("No spatial projection")),
    }
}

/// Takes the ranked page out of the left side's answer.
fn spatial_left_page(answer: &mut TypedAnswer) -> Result<RankedPage<AdapterRow>> {
    let Answer::Ranked(page) = std::mem::replace(&mut answer.answer, Answer::Count(0)) else {
        return Err(invalid_predicate("A spatial join's left side answers a ranked page"));
    };
    Ok(page)
}

/// The canonical bytes of each fact of a left page, by which a cursor names the fact it points at.
fn left_identities(page: &RankedPage<AdapterRow>, budget: &mut impl Admission) -> Result<Vec<Vec<u8>>> {
    let mut identities = Vec::with_capacity(page.rows.len());
    for ((row, origin), score) in &page.rows {
        let source = match origin {
            AdapterOrigin::Staged => None,
            AdapterOrigin::Committed { database, position } => Some((database, position)),
        };
        let mut identity = Vec::with_capacity(64 + row.place.len() + row.id.len());
        bincode::serialize_into(&mut identity, &(&row.place, &row.id, &row.valid, source, score))
            .map_err(|_| invalid_predicate("A left fact has no canonical identity"))?;
        budget.charge((std::mem::size_of::<Vec<u8>>() + identity.len()) as u64)?;
        identities.push(identity);
    }
    Ok(identities)
}

/// What the cursors of one spatial join page are bound to: the join, and the facts of its left page.
struct SpatialCursors {
    binding: Sha256,
    identities: Vec<Vec<u8>>,
    cut: Cut,
}

impl SpatialCursors {
    /// A skip or pending probe always points *at* a fact. At a page boundary
    /// the left ranked position alone identifies the next seek, even across empty pages.
    fn generation(&self, cursor: &JoinCursor) -> Result<[u8; 32]> {
        let mut digest = rtdb_typed_model::Sha256Writer::new(self.binding.clone());
        digest.value(&(&cursor.left, cursor.skip, &cursor.right));
        if answer_step::points_at_fact(cursor.skip, cursor.right.is_some()) {
            digest.update(self.identities.get(cursor.skip as usize).ok_or_else(|| invalid_predicate("A spatial join cursor names a left fact past its page"))?);
        }
        Ok(digest.finalize())
    }

    /// The left fact at which the page begins that resumes `after`.
    fn first_fact(&self, after: Option<&JoinCursor>) -> Result<usize> {
        let skip = read_w32_step::resumed_fact(after.map(|after| after.skip));
        if let Some(cursor) = after {
            if !read_step::join_cursor_in_bounds(skip, cursor.right.is_some(), self.identities.len()) {
                return Err(invalid_predicate("A spatial join cursor names a left fact past its page"));
            }
            cursor.check(self.cut.basis, self.generation(cursor)?)?;
        }
        Ok(skip)
    }

    /// The cursor of the next page. `stopped` says where this one stopped inside the left page: the next left fact and its
    /// right cursor. `after` carries the start of the left page and `left_next` its end.
    fn resume(
        &self, stopped: Option<(usize, Option<rtdb_typed_model::query::RankedCursor>)>, after: Option<&JoinCursor>,
        left_next: Option<rtdb_typed_model::query::RankedCursor>,
    ) -> Result<Option<JoinCursor>> {
        let cut = self.cut.basis;
        let mut resume = match read_step::join_resume_mode(stopped.as_ref().map(|(next, _)| *next), self.identities.len()) {
            read_step::JoinResumeMode::WithinLeftPage(next) =>
                Some(JoinCursor { cut, generation: [0; 32], left: after.and_then(|cursor| cursor.left.clone()),
                    skip: next as u32, right: stopped.and_then(|(_, r)| r) }),
            // Every left fact of the page is complete: resume after the left page.
            read_step::JoinResumeMode::AfterLeftPage =>
                left_next.map(|left| JoinCursor { cut, generation: [0; 32], left: Some(JoinLeft::Ranked(left)), skip: 0, right: None }),
        };
        if let Some(cursor) = &mut resume { cursor.generation = self.generation(cursor)?; }
        Ok(resume)
    }
}

/// Ranked reads and widened join continuations must bind the same evaluation clock.
fn page_evaluation(def: &TableDef, cut: Cut, expiry_at: Timestamp) -> Cut {
    if def.expires || def.instant_series() {
        Cut { system_time: expiry_at.max(cut.system_time), ..cut }
    } else {
        cut
    }
}

/// The right page of one spatial probe that was given `remaining` pairs of the join's `limit`.
fn spatial_right_page(side: Option<TypedAnswer>, probe: &Query, cut: Cut, remaining: usize, limit: u32) -> Result<RankedPage<AdapterRow>> {
    let Some(Answer::Ranked(mut page)) = side.map(|answer| answer.answer) else {
        return Err(invalid_predicate("A spatial join's right side answers a ranked page"));
    };
    // This probe may have received only the unused pair budget.
    // On continuation it runs first with the full budget.
    if answer_step::is_narrowed(remaining, limit as usize) && let Some(cursor) = &mut page.resume {
        let ranking = probe.spatial_ranking(cut, limit)?;
        cursor.ranking = cursor.position.binding(cursor.generation, ranking);
    }
    Ok(page)
}

/// Refuses a join page whose charged bytes no longer fit its ceiling.
fn check_join_bytes(bytes: &AnswerCharge, max_page_bytes: Option<u64>) -> Result<()> {
    if bytes.fits() { return Ok(()); }
    Err(rtdb_typed_model::errors::read_page_bytes_exceeded(read_w32_step::told_ceiling(max_page_bytes)))
}

/// The right page of one left fact that was given `remaining` pairs of the join's `limit`. A fact without a probe reads nothing.
#[allow(clippy::too_many_arguments)]
async fn spatial_right_read<S: SectionSource>(
    captured: &mut S, admission: &mut S::Budget, definitions: &BTreeMap<TableName, Defined>, probe: Option<&Query>,
    predicate: &Predicate, (remaining, limit): (usize, u32), cut: Cut, evaluation: Cut, scope: &ScopeFilter, erasures: [u8; 32], incarnation: u64,
    clock: Option<WorkClock<'_>>, remaining_bytes: Option<u64>, max_page_bytes: Option<u64>,
    parts: &mut Vec<QueryWork>,
) -> Result<RankedPage<AdapterRow>> {
    let Some(probe) = probe else {
        return Ok(RankedPage { rows: Vec::new(), resume: None, footprint: predicate.into(), meta: None });
    };
    let side = join_side(
        captured, admission, definitions, probe, cut, scope, erasures, incarnation, clock, remaining_bytes, max_page_bytes, parts,
    ).await?;
    spatial_right_page(side, probe, evaluation, remaining, limit)
}

fn charge_spatial_pairs(
    bytes: &mut AnswerCharge, page: &RankedPage<AdapterRow>, remaining: usize, max_page_bytes: Option<u64>,
) -> Result<usize> {
    bytes.ranked_page(page);
    check_join_bytes(bytes, max_page_bytes)?;
    select_step::pairs_left(remaining, page.rows.len())
        .ok_or_else(|| invalid_predicate("A spatial join exceeded its pair budget"))
}

/// One spatial join page: its left spatial page, then the right read of each left fact's geometry, at one cut. Each
/// side is an ordinary spatial read with its own cover, deduplication, labels, staged overlay and footprint.
#[allow(clippy::too_many_arguments)]
async fn join_answer<S: SectionSource>(
    captured: &mut S, admission: &mut S::Budget, definitions: &BTreeMap<TableName, Defined>, query: &Query,
    cut: Cut, scope: &ScopeFilter, erasures: [u8; 32], incarnation: u64, clock: Option<WorkClock<'_>>, parts: &mut Vec<QueryWork>,
    max_page_bytes: Option<u64>,
) -> Result<TypedAnswer> {
    let Shape::SpatialJoin { index, right, project, limit, after, .. } = &query.shape else { return Err(rtdb_typed_model::query::other_shape()) };
    let left_def = &definitions.get(&query.predicate.table).ok_or_else(|| unknown_table(&query.predicate.table))?.def;
    let right_def = &definitions.get(&right.predicate.table).ok_or_else(|| unknown_table(&right.predicate.table))?.def;
    let binding = spatial_binding(captured, query, (left_def, right_def), cut, scope, erasures, incarnation)?;
    let column = spatial_column(left_def, index)?;
    let evaluation = page_evaluation(right_def, cut, captured.expiry_at());
    let mut bytes = AnswerCharge::new(max_page_bytes);
    check_join_bytes(&bytes, max_page_bytes)?;
    let mut answer = join_side(
        captured, admission, definitions, &query.join_left().map_err(invalid_predicate)?, cut, scope, erasures, incarnation, clock,
        None, max_page_bytes, parts,
    ).await?.ok_or_else(|| invalid_predicate("A spatial join's left side has no answer"))?;
    let mut page = spatial_left_page(&mut answer)?;
    // The full ranking is input to the join. Only the final join cursor carries a continuation.
    let cursors = SpatialCursors { binding, identities: left_identities(&page, admission)?, cut };
    let skip = cursors.first_fact(after.as_ref())?;
    bytes.ranked(&page.footprint, None, page.meta.as_ref());
    check_join_bytes(&bytes, max_page_bytes)?;
    let rows = page.rows.split_off(skip);
    let mut right_after = after.as_ref().and_then(|after| after.right.clone());
    let mut remaining = *limit as usize;
    let (mut kept, mut pages) = (Vec::new(), Vec::new());
    let mut stopped = None;
    for (number, (row, score)) in rows.into_iter().enumerate() {
        let probe = query.join_right(&row.0, column, right_after.take(), remaining as u32)?;
        let projected = project.apply(row.0);
        if max_page_bytes.is_some() { bytes.hold(rtdb_typed_model::query::checked_row_page_bytes(&projected)); }
        let right_page = spatial_right_read(
            captured, admission, definitions, probe.as_ref(), &right.predicate, (remaining, *limit), cut, evaluation, scope, erasures, incarnation,
            clock, bytes.remaining(), max_page_bytes, parts,
        ).await?;
        remaining = charge_spatial_pairs(&mut bytes, &right_page, remaining, max_page_bytes)?;
        let dense = right_page.resume.clone();
        kept.push(((projected, row.1), score));
        pages.push(right_page);
        match read_step::join_probe_step(dense.is_some(), remaining) {
            // Dense matches: the next page resumes this left fact's right read.
            read_step::JoinProbeStep::StopDense | read_step::JoinProbeStep::StopExhausted => {
                stopped = Some((read_w31_step::next_left(dense.is_some(), skip + number), dense));
                break;
            }
            read_step::JoinProbeStep::Continue => {}
        }
    }
    let resume = cursors.resume(stopped, after.as_ref(), page.resume.take())?;
    bytes.join(resume.as_ref());
    check_join_bytes(&bytes, max_page_bytes)?;
    page.rows = kept;
    answer.answer = Answer::Joined { left: page, right: pages, right_def: Box::new(right_def.clone()), resume };
    answer.section_footprint = None;
    answer.row_erasure = None;
    Ok(answer)
}

/// Bind the left selection, any ranked indexes and the reader to the timed cut.
/// Validate the join and the cursor it resumes from.
fn nearest_binding<S: SectionSource>(
    captured: &S, query: &Query, (left_def, right_def): (&TableDef, &TableDef), cut: Cut, scope: &ScopeFilter,
    erasures: [u8; 32], incarnation: u64,
) -> Result<Sha256> {
    let Shape::NearestJoin { left, origin, right, radius_m, per, after } = &query.shape else { return Err(rtdb_typed_model::query::other_shape()) };
    query.check_nearest(left_def, right_def).map_err(invalid_predicate)?;
    let selection = |def: &TableDef, name: &str| {
        section_key(def, name, captured.generation(&def.table.table_ref()))
            .map(|key| (key.generation, key.identity)).ok_or_else(|| invalid_predicate("No ranked projection"))
    };
    let left_generation = captured.generation(&left_def.table.table_ref());
    let left_index = query.nearest_left_index().map(|name| selection(left_def, name)).transpose()?;
    let indexes = (left_generation, left_index, selection(right_def, &right.index)?);
    let evaluation = page_evaluation(left_def, cut, captured.expiry_at());
    let mut binding = rtdb_typed_model::Sha256Writer::with_prefix(b"rtdb.typed-nearest-join.cursor.v2\0");
    binding.update(&before_request(&[], incarnation.to_be_bytes(), scope.read_fingerprint(), erasures));
    binding.value(&(
        (cut.basis, cut.system_time.0, evaluation.system_time.0, indexes),
        (&query.predicate, &query.staged, left, origin), (right, radius_m, per),
    ));
    let binding = binding.finish_digest();
    if let Some(cursor) = after { cursor.check(cut.basis, nearest_generation(&binding, &cursor.left))?; }
    Ok(binding)
}

/// The generation of a nearest join's cursor whose left page resumes at `left`.
fn nearest_generation(binding: &Sha256, left: &Option<JoinLeft>) -> [u8; 32] {
    let mut writer = rtdb_typed_model::Sha256Writer::new(binding.clone());
    writer.value(left);
    writer.finalize()
}

/// The cursor of a nearest join whose left page resumes at `left`. Its right pages resume nothing.
fn nearest_resume(binding: &Sha256, cut: Cut, left: Option<JoinLeft>) -> Option<JoinCursor> {
    let generation = nearest_generation(binding, &left);
    left.map(|left| JoinCursor { cut: cut.basis, generation, left: Some(left), skip: 0, right: None })
}

/// Append the work of one side to the join, even if the side itself refuses.
/// The left page uses the workspace budget alone so a byte cap cannot change which fact a skip names.
#[allow(clippy::too_many_arguments)]
async fn join_side<S: SectionSource>(
    captured: &mut S, admission: &mut S::Budget, definitions: &BTreeMap<TableName, Defined>, query: &Query,
    cut: Cut, scope: &ScopeFilter, erasures: [u8; 32], incarnation: u64, clock: Option<WorkClock<'_>>,
    remaining_bytes: Option<u64>, max_page_bytes: Option<u64>, parts: &mut Vec<QueryWork>,
) -> Result<Option<TypedAnswer>> {
    let exceeded = || rtdb_typed_model::errors::read_page_bytes_exceeded(read_w32_step::told_ceiling(max_page_bytes));
    if remaining_bytes == Some(0) { return Err(exceeded()); }
    // Both sides are single, non-composed reads. An ordered left side needs a logical
    // keyset, so physical section boundaries stay inside the read.
    let mut work = clock.map_or_else(Vec::new, |_| vec![QueryWork::empty()]);
    let result = Box::pin(answer_at(
        captured, admission, definitions, std::slice::from_ref(query), cut, scope, erasures, incarnation, clock,
        &mut work, OrderedRowWork::keyset, |_| remaining_bytes,
    )).await;
    parts.extend(work);
    match result {
        Ok(answers) => Ok(answers.into_iter().next()),
        Err(error) if error.code.is(&rtdb_typed_model::errors::READ_PAGE_BYTES) => Err(exceeded()),
        Err(error) => Err(error),
    }
}

/// The work of a whole join that answered `answer`, where its reads report any.
fn join_work(clocked: bool, parts: Vec<QueryWork>, answer: &Answer<AdapterRow>) -> Vec<QueryWork> {
    let mut work = if bound_step::reports_parts(clocked, parts.len()) { vec![QueryWork::joined(parts.into_iter())] } else { Vec::new() };
    if let Some(telemetry) = work.first_mut() { telemetry.returned(answer); }
    work
}

/// Keep the left page in delivery order. The outer cursor owns the only continuation.
fn nearest_left_page(answer: &mut TypedAnswer, predicate: &Predicate) -> Result<(RankedPage<AdapterRow>, Option<JoinLeft>)> {
    match std::mem::replace(&mut answer.answer, Answer::Count(0)) {
        Answer::Ranked(mut page) | Answer::Nearest { mut page, .. } => {
            let resume = page.resume.take().map(JoinLeft::Ranked);
            Ok((page, resume))
        }
        Answer::Rows { rows, resume } => {
            let footprint = answer.section_footprint.take().unwrap_or_else(|| predicate.into());
            let rows = rows.into_iter().map(|row| (row, rtdb_typed_model::model::F64(0.0))).collect();
            Ok((RankedPage { rows, resume: None, footprint, meta: None }, resume.map(JoinLeft::Rows)))
        }
        _ => Err(invalid_predicate("A correlated nearest read requires an ordered or ranked left page")),
    }
}

/// The left page reads every column, so each fact's origin is at hand; the caller's projection applies here.
fn project_nearest_left(left: &Shape, row: Row) -> Result<Row> {
    let (Shape::Rows { project, .. } | Shape::Text { project, .. } | Shape::Vector { project, .. } | Shape::Spatial { project, .. }) = left else {
        return Err(rtdb_typed_model::query::other_shape());
    };
    Ok(project.apply(row))
}

/// No subsequent page can finish a byte-truncated nearest list.
fn nearest_right_page(
    side: Option<Answer<AdapterRow>>, per: usize, bytes: &mut AnswerCharge, max_page_bytes: Option<u64>,
) -> Result<RankedPage<AdapterRow>> {
    let Some(Answer::Ranked(page)) = side else {
        return Err(invalid_predicate("A correlated nearest read's right side answers a ranked page"));
    };
    let exceeded = || rtdb_typed_model::errors::read_page_bytes_exceeded(read_w32_step::told_ceiling(max_page_bytes));
    if !rtdb_typed_model::request_limit::is_whole_list(page.rows.len(), page.resume.is_some(), per) {
        return Err(exceeded());
    }
    bytes.ranked_page(&page);
    if !bytes.fits() { return Err(exceeded()); }
    Ok(page)
}

/// One correlated nearest page: its left page, then for each left fact, in page order, the distance read of
/// the right facts nearest its origin, at one cut. Every read is ordinary, with its own labels, staged overlay,
/// footprint and work bound. Each right read lists its `per` nearest facts or all within the radius, so the page
/// resumes its left page alone; a right page's cursor only says that more facts lie within the radius. A list that the
/// byte ceiling would cut short refuses the page (Lean `RTDB.Read.JoinPages`).
#[allow(clippy::too_many_arguments)]
async fn nearest_answer<S: SectionSource>(
    captured: &mut S, admission: &mut S::Budget, definitions: &BTreeMap<TableName, Defined>, query: &Query,
    cut: Cut, scope: &ScopeFilter, erasures: [u8; 32], incarnation: u64, clock: Option<WorkClock<'_>>, parts: &mut Vec<QueryWork>,
    max_page_bytes: Option<u64>,
) -> Result<TypedAnswer> {
    let Shape::NearestJoin { left, right, per, .. } = &query.shape else { return Err(rtdb_typed_model::query::other_shape()) };
    let left_def = &definitions.get(&query.predicate.table).ok_or_else(|| unknown_table(&query.predicate.table))?.def;
    let right_def = &definitions.get(&right.predicate.table).ok_or_else(|| unknown_table(&right.predicate.table))?.def;
    let binding = nearest_binding(captured, query, (left_def, right_def), cut, scope, erasures, incarnation)?;
    let mut bytes = AnswerCharge::new(max_page_bytes);
    check_join_bytes(&bytes, max_page_bytes)?;
    let mut answer = join_side(
        captured, admission, definitions, &query.nearest_left().map_err(invalid_predicate)?, cut, scope, erasures, incarnation, clock,
        None, max_page_bytes, parts,
    ).await?.ok_or_else(|| invalid_predicate("A correlated nearest read's left side has no answer"))?;
    let (mut page, position) = nearest_left_page(&mut answer, &query.predicate)?;
    let resume = nearest_resume(&binding, cut, position);
    bytes.ranked(&page.footprint, None, page.meta.as_ref());
    bytes.join(resume.as_ref());
    check_join_bytes(&bytes, max_page_bytes)?;
    let mut pages = Vec::with_capacity(page.rows.len());
    let mut kept = Vec::with_capacity(page.rows.len());
    for ((row, origin), score) in page.rows {
        let probe = query.nearest_right(&row)?;
        let projected = project_nearest_left(left, row)?;
        if max_page_bytes.is_some() { bytes.hold(rtdb_typed_model::query::checked_row_page_bytes(&projected)); }
        kept.push(((projected, origin), score));
        let side = if let Some(probe) = probe {
            join_side(
                captured, admission, definitions, &probe, cut, scope, erasures, incarnation, clock, bytes.remaining(), max_page_bytes, parts,
            ).await?.map(|answer| answer.answer)
        } else {
            Some(Answer::Ranked(RankedPage { rows: Vec::new(), resume: None, footprint: (&right.predicate).into(), meta: None }))
        };
        pages.push(nearest_right_page(side, *per as usize, &mut bytes, max_page_bytes)?);
    }
    page.rows = kept;
    answer.answer = Answer::Joined { left: page, right: pages, right_def: Box::new(right_def.clone()), resume };
    answer.section_footprint = None;
    answer.row_erasure = None;
    Ok(answer)
}

#[allow(clippy::indexing_slicing, reason = "Each number counts `queries`, and every list it indexes has an entry for each query, as `work` has under a clock; `table_vis` has one for each of `names`.")]
#[allow(clippy::too_many_arguments)]
async fn answer_at<S: SectionSource>(
    captured: &mut S, admission: &mut S::Budget, definitions: &BTreeMap<TableName, Defined>, queries: &[Query],
    cut: Cut, scope: &ScopeFilter, erasures: [u8; 32], incarnation: u64, clock: Option<WorkClock<'_>>, work: &mut [QueryWork],
    ordered_work: fn() -> OrderedRowWork, page_limit: impl Fn(usize) -> Option<u64> + Sync,
) -> Result<Vec<TypedAnswer>> {
    let expiry_at = captured.expiry_at().max(cut.system_time);
    // Keep the recorded cut for the reply and the captured expiry floor for row selection.
    let evaluation = Cut { system_time: expiry_at, ..cut };
    if !read_step::admits_describe_scope(queries.iter().any(Query::is_describe), scope == &ScopeFilter::Unrestricted) {
        let kind = rtdb_value::error::Kind::Forbidden(rtdb_value::error::ForbiddenKind::PermissionDenied);
        return Err(Anomaly::from_code(kind.code(), "Describing a table requires unrestricted visibility"));
    }
    let mut names: Vec<&TableName> = Vec::with_capacity(queries.len());
    for query in queries {
        if !query.is_describe() {
            names.push(&query.predicate.table);
        }
    }
    if names.len() > 1 {
        names.sort_unstable();
        names.dedup();
    }
    let mut defined_per_query = Vec::with_capacity(queries.len());
    for query in queries {
        defined_per_query.push(definitions.get(&query.predicate.table).ok_or_else(|| unknown_table(&query.predicate.table))?);
    }
    let units: BTreeMap<_, _> = queries.iter().enumerate()
        .filter_map(|(number, query)| query_posting(query).map(|unit| (number, unit))).collect();
    let (staged_additions, mut indexed, operators, mut seeks, entry_tables) = {
        let captured_ref: &S = &*captured;
        let mut vis_cache: Vec<(&TableName, Option<&str>)> = Vec::with_capacity(names.len().max(1));
        let mut staged_additions = Vec::with_capacity(queries.len());
        for (query, &defined) in queries.iter().zip(&defined_per_query) {
            query.check(&defined.def).map_err(invalid_predicate)?;
            if let Shape::Text { after: Some(after), .. } | Shape::Fuse { after: Some(after), .. }
                | Shape::Spatial { after: Some(after), .. } | Shape::Vector { after: Some(after), .. } = &query.shape
            {
                after.check_cut(cut.basis)?;
            }
            let table = &defined.def.table;
            let visibility = if let Some(&(_, vis)) = vis_cache.iter().find(|&&(seen, _)| seen == table) {
                vis
            } else {
                let vis = captured_ref.visibility_column(&table.table_ref());
                vis_cache.push((table, vis));
                vis
            };
            if query.staged.is_empty() {
                staged_additions.push(Vec::new());
            } else {
                let access = scope.for_table(visibility.is_some());
                staged_additions.push(admitted_staged_rows(&query.staged, expiry_at, access, visibility).collect::<Vec<_>>());
            }
        }
        let cached_vis = |name: &TableName| {
            vis_cache.iter().find(|&&(seen, _)| seen == name).and_then(|&(_, vis)| vis)
        };
        let mut indexed = Vec::with_capacity(queries.len());
        for (number, query) in queries.iter().enumerate() {
            let selection = if query.predicate.has_membership() {
                let (members, dependencies) = resolve_key_in(captured_ref, definitions, &query.predicate, evaluation, scope, admission, None).await?;
                if let Some(report) = work.get_mut(number)
                    && scope.for_table(cached_vis(&query.predicate.table).is_some()) != RowAccess::Hidden
                {
                    report.member_roots = members.len() as u64;
                }
                Some((members, dependencies))
            } else {
                None
            };
            indexed.push(selection);
        }
        let operators = queries.iter().enumerate().map(|(number, query)| {
            let def = &defined_per_query[number].def;
            let visibility = cached_vis(&query.predicate.table);
            let access = scope.for_table(visibility.is_some());
            PageOperator::select(query, def, visibility, access, units.get(&number))
        }).collect::<Result<Vec<_>>>()?;
        for (query, operator) in queries.iter().zip(&operators) {
            let ordered = matches!(operator, PageOperator::Ordered(_));
            if matches!(query.shape, Shape::CompleteGroups { .. }) && !ordered {
                return Err(invalid_predicate("No admitted ordered index covers the complete groups"));
            }
            if !read_step::admits_ordered_operator(query.section_after.is_some(), ordered) {
                return Err(invalid_predicate("No ordered plan serves this section cursor"));
            }
        }
        let visible_table = |name: &TableName| scope.for_table(cached_vis(name).is_some()) != RowAccess::Hidden;
        let remaining = queries.iter().enumerate().filter(|(number, query)| {
            page_policy::considers_seek(
                matches!(operators[*number], PageOperator::Scalar), query.predicate.has_membership(),
                visible_table(&query.predicate.table),
            )
        });
        let seeks = ordered_seeks(captured_ref, remaining, definitions);
        let mut entry_tables: BTreeSet<TableRef> = if units.is_empty() {
            BTreeSet::new()
        } else {
            units.keys().map(|&number| &queries[number].predicate.table)
                .filter(|name| visible_table(name)).map(|name| Index::Units.of(name)).collect()
        };
        entry_tables.extend(operators.iter().zip(queries).filter_map(|(operator, query)| {
            matches!(operator, PageOperator::Ordered(OrderedQuery::Expiries { .. }))
                .then(|| Index::Expires.of(&query.predicate.table))
        }));
        (staged_additions, indexed, operators, seeks, entry_tables)
    };
    let scope_key = scope.read_fingerprint();
    captured.prepare_units(&entry_tables).await?;
    let table_vis: Vec<Option<&str>> = names.iter().map(|name| captured.visibility_column(&name.table_ref())).collect();
    let mut rows: BTreeMap<&TableName, Vec<AdapterRow>> = BTreeMap::new();
    let mut section_answers: Vec<Option<(Answer<AdapterRow>, Option<ReadFootprint>)>> = (0..queries.len()).map(|_| None).collect();
    let mut row_erasures: Vec<Option<RowEvidence>> = (0..queries.len()).map(|_| None).collect();
    let mut row_system_froms: Vec<Option<Vec<Option<i64>>>> = (0..queries.len()).map(|_| None).collect();
    let mut series_digests = BTreeMap::new();
    let mut unit_expiries = BTreeMap::new();
    for (table_idx, &name) in names.iter().enumerate() {
        let defined = definitions.get(name).ok_or_else(|| unknown_table(name))?;
        let page_cut = SectionPageCut {
            cut: page_evaluation(&defined.def, cut, expiry_at),
            scope: scope_key, erasures, incarnation,
        };
        let visibility = table_vis[table_idx];
        let access = scope.for_table(visibility.is_some());
        let selected: Vec<_> = queries.iter().enumerate().filter(|(_, query)| !query.is_describe() && query.predicate.table == *name).collect();
        if defined.def.instant_series() {
            for &(number, query) in &selected {
                let max_page_bytes = page_limit(number);
                let selection = captured.instant_selection(query, admission).await?;
                if let Some(digest) = selection.digest { series_digests.insert(number, digest); }
                let (mut answer, erasure) = selection.page(query, &page_cut)?;
                if defined.def.column("accepted_micros").is_none()
                    && let Answer::Rows { rows, .. } = &mut answer
                {
                    for (row, _) in rows {
                        row.columns.remove("accepted_micros");
                    }
                }
                row_erasures[number] = Some(erasure.into());
                section_answers[number] = Some((answer, Some(ReadFootprint::from(&query.predicate))));
            }
            continue;
        }
        if access == RowAccess::Hidden {
            for &(number, query) in &selected {
                let max_page_bytes = page_limit(number);
                if let Some(telemetry) = work.get_mut(number) {
                    telemetry.path(AccessPath::NoAccess, None);
                    telemetry.set_plan(PlanReceipt::new(
                        PlanDomain::Scan,
                        PhysicalStrategy::NoAccess,
                        SelectionBasis::OnlyLegalCandidate,
                    ));
                }
                match &query.shape {
                    Shape::Rows { .. } | Shape::UnitRows { .. } | Shape::PrimaryRows { .. } => {
                        section_answers[number] = Some((Answer::Rows { rows: Vec::new(), resume: None }, None));
                        if matches!(operators[number], PageOperator::PrimaryRows | PageOperator::SpatialFilter | PageOperator::Ordered(OrderedQuery::Rows(_))) {
                            row_erasures[number] = Some(RowEvidence::default());
                        }
                    }
                    Shape::Text { .. } => {
                        let window = query.text_window::<AdapterOrigin>(cut, [0; 32], [0; 32])?
                            .with_max_page_bytes(max_page_bytes);
                        section_answers[number] = Some((Answer::Ranked(window.finish_bounded(None, None, None, 0)?), None));
                    }
                    Shape::Spatial { .. } => {
                        let window = query.spatial_window::<AdapterOrigin>(cut, [0; 32])?
                            .with_max_page_bytes(max_page_bytes);
                        section_answers[number] = Some((Answer::Ranked(window.finish_bounded(None, None, None, 0)?), None));
                    }
                    Shape::Vector { .. } => {
                        let (_, ranking) = query.vector_rank::<AdapterOrigin>(&defined.def, cut, [0; 32])?;
                        section_answers[number] = Some((ranking.with_max_page_bytes(max_page_bytes).finish_bounded(None, None, 0)?, None));
                    }
                    Shape::Total { index, .. } => {
                        let Some(IndexKind::Total { sums, .. }) = defined.def.index(index).map(|index| &index.kind) else {
                            return Err(invalid_predicate("No total projection"));
                        };
                        section_answers[number] = Some((Answer::Total { count: 0, sums: vec![0; sums.len()] }, None));
                    }
                    _ => {}
                }
            }
            continue;
        }
        let families: BTreeSet<Vec<u8>> = selected.iter()
            .filter(|(number, _)| page_policy::needs_families(
                indexed[*number].is_some(), units.contains_key(number), matches!(operators[*number], PageOperator::SpatialFilter),
            ))
            .filter(|(number, _)| !matches!(operators[*number], PageOperator::PrimaryRows))
            .flat_map(|(_, query)| query.predicate.partition_prefixes.iter().cloned()).collect();
        let all_section_places = selected.iter().any(|(number, query)| {
            query.predicate.every_place() && operators[*number].opens_found_places()
        });
        let mut members = BTreeSet::new();
        if page_policy::opens_places(all_section_places, families.len()) {
            let ranges = if all_section_places { vec![rtdb_typed_model::seek::whole_range()] }
                else { families.iter().map(|family| rtdb_typed_model::seek::prefix_entries(family)).collect() };
            let found = captured.keys(KeyIndex::Places, name, ranges, None, admission).await?;
            for key in found {
                if let Some((place, _)) = split_ordered_component_cow(&key) && (all_section_places || families.iter().any(|prefix| place.starts_with(prefix))) {
                    members.insert(place.into_owned());
                }
            }
        }
        for &(number, query) in &selected {
            let max_page_bytes = page_limit(number);
            if matches!(operators[number], PageOperator::SpatialFilter) {
                let started = clock.map(|now| now());
                let destinations = indexed[number].as_ref().map(|(places, _)| places);
                let places = section_places(&query.predicate, destinations.unwrap_or(&members));
                let (places, ranked) = RankedAccess::scope(places, visibility, access);
                let mut telemetry = work.get_mut(number);
                let result = spatial_filter::answer(
                    captured, defined, query, &places, (ranked, visibility), expiry_at, &staged_additions[number],
                    admission, telemetry.as_deref_mut(), max_page_bytes,
                ).await;
                if let Some(((clock, started), telemetry)) = clock.zip(started).zip(telemetry) {
                    telemetry.elapsed(clock, started);
                }
                let (answer, footprint, evidence, expiry) = result?;
                section_answers[number] = Some((answer, footprint));
                row_erasures[number] = evidence;
                if destinations.is_some() { unit_expiries.insert(number, expiry); }
                continue;
            }
            if matches!(operators[number], PageOperator::PrimaryRows) {
                let mut telemetry = work.get_mut(number);
                let started = clock.map(|now| now());
                let mut family_destinations = None;
                if indexed[number].is_none() && !query.predicate.partition_prefixes.is_empty()
                    && let Shape::Rows { limit, order, .. } = &query.shape
                    && order.iter().all(|key| key.column == rtdb_typed_model::filter::Column::Id)
                    && !units.contains_key(&number)
                {
                    let wanted = effective_limit(*limit).saturating_add(1025);
                    let ranges = query.predicate.partition_prefixes.iter().map(|family| rtdb_typed_model::seek::prefix_entries(family)).collect();
                    // A restricted reader hears of no refusal that the places of hidden rows cause.
                    let wanted = (access == RowAccess::All).then_some(wanted);
                    let keys = captured.keys(KeyIndex::Places, name, ranges, wanted, admission).await?;
                    family_destinations = Some(query.predicate.partition_in.iter().cloned()
                        .chain(keys.iter().filter_map(|key| split_ordered_component_cow(key)
                            .filter(|(place, _)| query.predicate.admits_place(place))
                            .map(|(place, _)| place.into_owned()))).collect());
                }
                let destinations = indexed[number].as_ref().map(|(places, _)| places).or(family_destinations.as_ref());
                let mut row_system_from = matches!(query.shape, Shape::PrimaryRows { include_system_from: true, .. }).then(Vec::new);
                let result = primary::answer(
                    captured, defined, query, expiry_at, access, destinations, &staged_additions[number], admission, telemetry.as_deref_mut(), max_page_bytes, row_system_from.as_mut(),
                ).await;
                if let Some(((clock, started), telemetry)) = clock.zip(started).zip(telemetry) {
                    let allow_cost = table_allow_cost_alternatives(
                        &defined.def,
                        visibility.is_some(),
                        access,
                    ) && scope == &ScopeFilter::Unrestricted;
                    let props = table_scan_properties(&defined.def, access, false);
                    let scan = plan_scan(ScanPlanInputs {
                        properties: &props,
                        allow_cost_alternatives: allow_cost,
                        staged: !query.staged.is_empty(),
                        reads_expiry: query.reads_expiry(),
                        has_unit_filter: false,
                        is_rows_shape: true,
                        is_aggregate_shape: false,
                        has_ordered_rows_plan: false,
                        has_ordered_aggregate_plan: false,
                        has_primary_columnar_plan: telemetry.access == AccessPath::PrimaryKeySeek,
                        has_secondary_ordered_seek: false,
                        every_place: telemetry.access == AccessPath::WholeTable,
                        empty_places: telemetry.access == AccessPath::NoAccess,
                    });
                    telemetry.set_plan(scan.receipt);
                    telemetry.elapsed(clock, started);
                }
                let (answer, expiry, erasure) = result?;
                section_answers[number] = Some((answer, None));
                if indexed[number].is_some() { unit_expiries.insert(number, expiry); }
                if let Some(erasure) = erasure { row_erasures[number] = Some(erasure); }
                row_system_froms[number] = row_system_from;
                continue;
            }
            if let PageOperator::Units(unit) = operators[number] {
                let started = clock.map(|now| now());
                let destinations = indexed[number].as_ref().map(|(places, _)| places);
                if matches!(query.shape, Shape::UnitRows { .. }) {
                    let mut telemetry = work.get_mut(number);
                    if let Some(work) = &mut telemetry {
                        let allow_cost = table_allow_cost_alternatives(
                            &defined.def,
                            visibility.is_some(),
                            access,
                        ) && scope == &ScopeFilter::Unrestricted;
                        let props = table_scan_properties(&defined.def, access, false);
                        let scan = plan_scan(ScanPlanInputs {
                            properties: &props,
                            allow_cost_alternatives: allow_cost,
                            staged: !query.staged.is_empty(),
                            reads_expiry: query.reads_expiry(),
                            has_unit_filter: true,
                            is_rows_shape: false,
                            is_aggregate_shape: false,
                            has_ordered_rows_plan: false,
                            has_ordered_aggregate_plan: false,
                            has_primary_columnar_plan: false,
                            has_secondary_ordered_seek: false,
                            every_place: query.predicate.every_place(),
                            empty_places: false,
                        });
                        work.path(AccessPath::UnitsSeek, None);
                        work.set_plan(scan.receipt);
                    }
                    let answer = unit_page(captured, defined, query, unit, destinations, admission, telemetry.as_deref_mut(), max_page_bytes).await?;
                    if let Some(((clock, started), telemetry)) = clock.zip(started).zip(telemetry) {
                        telemetry.elapsed(clock, started);
                    }
                    section_answers[number] = Some((answer, None));
                    continue;
                }
                let candidates = unit_rows(captured, defined, &query.predicate, unit, destinations, admission).await?;
                let admitted = candidates.iter().filter(|(_, (row, _))| {
                    unit.is_on(name, row) && query.predicate.valid.admits(&row.valid)
                });
                if destinations.is_some() {
                    let expiry = admitted.clone().filter_map(|(_, (row, _))| row.expires.map(Timestamp))
                        .filter(|expiry| *expiry > query.predicate.expiry_instant(expiry_at)).min();
                    unit_expiries.insert(number, expiry);
                }
                if let Some(telemetry) = work.get_mut(number) {
                    let allow_cost = table_allow_cost_alternatives(
                        &defined.def,
                        visibility.is_some(),
                        access,
                    ) && scope == &ScopeFilter::Unrestricted;
                    let props = table_scan_properties(&defined.def, access, false);
                    let scan = plan_scan(ScanPlanInputs {
                        properties: &props,
                        allow_cost_alternatives: allow_cost,
                        staged: !query.staged.is_empty(),
                        reads_expiry: query.reads_expiry(),
                        has_unit_filter: true,
                        is_rows_shape: false,
                        is_aggregate_shape: false,
                        has_ordered_rows_plan: false,
                        has_ordered_aggregate_plan: false,
                        has_primary_columnar_plan: false,
                        has_secondary_ordered_seek: false,
                        every_place: query.predicate.every_place(),
                        empty_places: false,
                    });
                    telemetry.path(AccessPath::UnitsSeek, None);
                    telemetry.set_plan(scan.receipt);
                    telemetry.examined(admitted.clone().count() as u64, true);
                }
                let committed = admitted.map(|(_, (row, origin))| (row, origin));
                let additions = &staged_additions[number];
                let answer = row_answer_with_staged_bounded(query, &defined.def, committed, additions.iter().copied(),
                    &AdapterOrigin::Staged, query.predicate.spans_places(), admission, max_page_bytes)?;
                if let Some(((clock, started), telemetry)) = clock.zip(started).zip(work.get_mut(number)) {
                    telemetry.elapsed(clock, started);
                }
                section_answers[number] = Some((answer, None));
                continue;
            }
            if !matches!(operators[number], PageOperator::Ordered(_) | PageOperator::Section) { continue; }
            let members = indexed[number].as_ref().map_or(&members, |(places, _)| places);
            let mut telemetry = work.get_mut(number);
            let started = clock.map(|now| now());
            let result = async {
                Ok::<_, Anomaly>(if let PageOperator::Ordered(plan) = &operators[number] {
                    let places = section_places(&query.predicate, members);
                    let (answer, footprint) = match plan {
                        OrderedQuery::Expiries { from, to } => {
                            if let Some(report) = telemetry.as_deref_mut() {
                                report.path(AccessPath::OrderedIndexSeek, Some(rtdb_typed_model::model::EXPIRES));
                                report.set_plan(PlanReceipt::new(
                                    PlanDomain::Scan, PhysicalStrategy::OrderedIndexSeek, SelectionBasis::OnlyLegalCandidate,
                                ));
                            }
                            let (answer, erasure) = expiry_rows::page(
                                captured, defined, query, &places, (*from, *to), expiry_at, admission,
                                telemetry.as_deref_mut(), max_page_bytes,
                            ).await?;
                            row_erasures[number] = Some(erasure.into());
                            (answer, ReadFootprint::from(&query.predicate))
                        }
                        OrderedQuery::Rows(plan) => {
                            if let Some(report) = telemetry.as_deref_mut() {
                                let allow_cost = table_allow_cost_alternatives(
                                    &defined.def,
                                    visibility.is_some(),
                                    access,
                                ) && scope == &ScopeFilter::Unrestricted;
                                let props = table_scan_properties(&defined.def, access, false);
                                let scan = plan_scan(ScanPlanInputs {
                                    properties: &props,
                                    allow_cost_alternatives: allow_cost,
                                    staged: false,
                                    reads_expiry: false,
                                    has_unit_filter: false,
                                    is_rows_shape: true,
                                    is_aggregate_shape: false,
                                    has_ordered_rows_plan: true,
                                    has_ordered_aggregate_plan: false,
                                    has_primary_columnar_plan: false,
                                    has_secondary_ordered_seek: false,
                                    every_place: query.predicate.every_place(),
                                    empty_places: false,
                                });
                                report.set_plan(scan.receipt);
                            }
                            let mut erasure = AnswerErasure::default();
                            let mut work = ordered_work();
                            let answer = ordered_answer(
                                &ServingRanked(&*captured), PageBoundary::Captured(&page_cut), defined, query, plan, &places, &mut erasure, admission,
                                telemetry.as_deref_mut(), &mut work, max_page_bytes,
                            ).await?;
                            row_erasures[number] = Some(erasure.into());
                            answer
                        }
                        OrderedQuery::Aggregate(plan) => {
                            if let Some(report) = telemetry.as_deref_mut() {
                                let allow_cost = table_allow_cost_alternatives(
                                    &defined.def,
                                    visibility.is_some(),
                                    access,
                                ) && scope == &ScopeFilter::Unrestricted;
                                let props = table_scan_properties(&defined.def, access, false);
                                let scan = plan_scan(ScanPlanInputs {
                                    properties: &props,
                                    allow_cost_alternatives: allow_cost,
                                    staged: false,
                                    reads_expiry: false,
                                    has_unit_filter: false,
                                    is_rows_shape: false,
                                    is_aggregate_shape: true,
                                    has_ordered_rows_plan: false,
                                    has_ordered_aggregate_plan: true,
                                    has_primary_columnar_plan: false,
                                    has_secondary_ordered_seek: false,
                                    every_place: query.predicate.every_place(),
                                    empty_places: false,
                                });
                                report.set_plan(scan.receipt);
                            }
                            // A scoped plan pins the admitted labels in each range, and nothing between two ranges is admitted.
                            let reach = if access == RowAccess::All { Reach::Enclosing } else { Reach::Ranges };
                            aggregate_answer(captured, &page_cut, defined, query, plan, &places, reach, admission, telemetry.as_deref_mut()).await?
                        }
                    };
                    (answer, Some(footprint))
                } else {
                    match &query.shape {
                        Shape::Text { .. } | Shape::Vector { .. } | Shape::Spatial { .. } => {
                            let places = section_places(&query.predicate, members);
                            let source = ServingRanked(&*captured);
                            let boundary = RankBoundary::Captured(&page_cut);
                            let additions = &staged_additions[number];
                            let answer = match &query.shape {
                                Shape::Text { .. } => text_page(&source, boundary, defined, query, &places, admission, access,
                                    additions, telemetry.as_deref_mut(), max_page_bytes).await?,
                                Shape::Spatial { .. } => spatial_answer(&source, boundary, defined, query, &places, admission, access,
                                    additions, telemetry.as_deref_mut(), max_page_bytes).await?,
                                Shape::Vector { .. } => vector_page(&source, boundary, defined, query, &places, admission, access,
                                    additions, telemetry.as_deref_mut(), max_page_bytes).await?,
                                _ => return Err(rtdb_typed_model::query::other_shape()),
                            };
                            (answer, None)
                        }
                        Shape::Total { index, group, frame } => {
                            let frame = frame.unwrap_or(TotalFrame { live_at: expiry_at, moving_valid_time: false });
                            let (answer, footprint) = total_answer(
                                captured, frame, defined, &query.predicate, index, group, members, admission, access, visibility, telemetry.as_deref_mut(),
                            ).await?;
                            (answer, Some(footprint))
                        }
                        _ => return Err(rtdb_typed_model::query::other_shape()),
                    }
                })
            }.await;
            if let Some(((clock, started), telemetry)) = clock.zip(started).zip(telemetry) {
                telemetry.elapsed(clock, started);
            }
            section_answers[number] = Some(result?);
        }
        let selected = selected.into_iter().filter(|(number, _)| {
            matches!(operators[*number], PageOperator::Scalar)
        });
        if selected.clone().next().is_none() {
            continue;
        }
        let seek_started = clock.filter(|_| selected.clone().next().is_some()).map(|now| now());
        // A query no index serves reads every row at its places, or the whole table where it selects every place; one
        // an index serves reads, at the places no such query reads whole, the rows its entries name.
        let mut places = BTreeSet::new();
        let every = selected.clone().any(|(number, query)| {
            page_policy::whole_table(indexed[number].is_some(), seeks.contains_key(&number), query.predicate.every_place())
        });
        let mut entry_ranges = BTreeMap::<_, (EntryKey, BTreeSet<KeyRange>)>::new();
        let mut chosen = BTreeMap::new();
        let mut probed = Vec::new();
        for (number, query) in selected.clone().filter(|_| !every) {
            if let Some((members, _)) = &indexed[number] {
                places.extend(members.iter().cloned());
                continue;
            }
            let predicate = &query.predicate;
            let seek = seeks.get(&number);
            let at = predicate.partition_in.iter().cloned()
                .chain(members.iter().filter(|place| predicate.partition_prefixes.iter().any(|prefix| place.starts_with(prefix))).cloned());
            match seek {
                None => places.extend(at),
                // Counts over a scoped table would include rows the reader cannot see, so only an unrestricted seek chooses by them.
                Some(seek) if !seek.alternatives.is_empty() && access == RowAccess::All => {
                    let at: BTreeSet<_> = at.collect();
                    let (key, entries, choice) = costed_seek(captured, seek, &at, expiry_at.0, admission).await?;
                    if let Some(report) = work.get_mut(number) {
                        let access_predicate = table_admission(&defined.def, access);
                        let allow_cost = table_allow_cost_alternatives(
                            &defined.def,
                            visibility.is_some(),
                            access,
                        ) && scope == &ScopeFilter::Unrestricted;
                        if scope == &ScopeFilter::Unrestricted {
                            report.choice = Some(choice);
                        }
                        report.set_plan(scan_receipt_from_choice(&choice, &access_predicate, allow_cost, false));
                    }
                    probed.push((key.arity, entries));
                    chosen.insert(number, key);
                }
                Some(seek) => {
                    let (_, ranges) = entry_ranges.entry((seek.table.clone(), seek.key.section()))
                        .or_insert_with(|| (seek.key.clone(), BTreeSet::new()));
                    for place in at {
                        ranges.extend(seek.key.window.ranges(&place));
                    }
                }
            }
        }
        for (number, key) in chosen {
            if let Some(seek) = seeks.get_mut(&number) { seek.key = key; }
        }
        let read_whole = |place: &[u8]| every || places.contains(place);
        let mut named = BTreeSet::new();
        for (arity, entries) in probed {
            for entry in entries {
                let row = rtdb_index::derive::entry_row(&entry, arity);
                if let Some(row) = row && split_key(&row).is_some_and(|(place, _)| !read_whole(&place)) {
                    named.insert(row);
                }
            }
        }
        // A table read whole holds every row an entry could name.
        for (_, (key, ranges)) in entry_ranges {
            let reach = if access == RowAccess::All { Reach::Enclosing } else { Reach::Places };
            let entries = index_entries(captured, &key.section, ranges.into_iter().collect(), reach, admission,
                key.valid.map(|valid| (valid, expiry_at.0))).await?;
            for entry in entries {
                let row = rtdb_index::derive::entry_row(&entry, key.arity);
                if let Some(row) = row && split_key(&row).is_some_and(|(place, _)| !read_whole(&place)) {
                    named.insert(row);
                }
            }
        }
        let row_ranges = if every { vec![rtdb_typed_model::seek::whole_range()] } else { places.iter().map(|place| index::place_rows(place)).collect() };
        let seek = captured.rows(defined, row_ranges, RowTime::Cut, admission).await?;
        let point = captured.rows(defined, named.iter().map(|key| rtdb_typed_model::seek::row_point(key)).collect(), RowTime::Cut, admission).await?;
        if let Some((clock, started)) = clock.zip(seek_started) {
            let elapsed = clock().saturating_duration_since(started);
            for (number, query) in selected {
                let has_seek = seeks.contains_key(&number);
                let (access_path, index) = match seeks.get(&number).map(|seek| &seek.key) {
                    _ if every => (AccessPath::WholeTable, None),
                    Some(key) => (AccessPath::OrderedIndexSeek, Some(key.name.as_str())),
                    None => (AccessPath::PartitionSeek, None),
                };
                work[number].path(access_path, index);
                let allow_cost = table_allow_cost_alternatives(
                    &defined.def,
                    visibility.is_some(),
                    access,
                ) && scope == &ScopeFilter::Unrestricted;
                if every && has_seek {
                    let access_predicate = table_admission(&defined.def, access);
                    work[number].set_plan(scan_receipt_from_choice(&Choice::uncosted(1), &access_predicate, allow_cost, true));
                } else if work[number].plan.is_none() {
                    let props = table_scan_properties(&defined.def, access, false);
                    let scan = plan_scan(ScanPlanInputs {
                        properties: &props,
                        allow_cost_alternatives: allow_cost,
                        staged: !query.staged.is_empty(),
                        reads_expiry: query.reads_expiry(),
                        has_unit_filter: false,
                        is_rows_shape: false,
                        is_aggregate_shape: matches!(
                            query.shape,
                            Shape::Count | Shape::CompleteCount | Shape::Aggregate { .. } | Shape::CompleteGroups { .. }
                        ),
                        has_ordered_rows_plan: false,
                        has_ordered_aggregate_plan: false,
                        has_primary_columnar_plan: false,
                        has_secondary_ordered_seek: has_seek,
                        every_place: every,
                        empty_places: false,
                    });
                    work[number].set_plan(scan.receipt);
                }
                work[number].add_duration(elapsed);
            }
        }
        let table_rows = seek.into_iter().chain(point).flatten().map(|(_, row)| row).collect();
        rows.insert(name, table_rows);
    }
    let mut answers = Vec::with_capacity(queries.len());
    let mut schemas = BTreeMap::new();
    for (number, query) in queries.iter().enumerate() {
        let defined = defined_per_query[number];
        let def = &defined.def;
        let max_page_bytes = page_limit(number);
        let membership = indexed[number].take();
        let (answer, section_footprint) = if query.is_describe() {
            let described = describe(captured, defined, cut.system_time).await?;
            (Answer::Described(described), None)
        } else if let Some(result) = section_answers[number].take() {
            result
        } else {
            let additions = &staged_additions[number];
            let table_rows = rows.get(&query.predicate.table).map(Vec::as_slice).unwrap_or(&[]);
            let committed = table_rows.iter()
                .filter(|(row, _)| membership.as_ref().is_none_or(|(places, _)| places.contains(&row.place)));
            let committed = committed.map(|(row, origin)| (row, origin));
            let answer = if let Some((clock, telemetry)) = clock.zip(work.get_mut(number)) {
                let started = clock();
                let seek = match telemetry.access {
                    AccessPath::OrderedIndexSeek => seeks.get(&number),
                    _ => None,
                };
                let inputs = rows_with_staged(query, committed, additions.iter().copied(), &AdapterOrigin::Staged);
                let answer = row_answer_bounded(query, def, query.predicate.spans_places(), inputs.inspect(|(row, origin)| {
                    if !query.predicate.admits_place(&row.place) || !query.predicate.valid.admits(&row.valid) { return; }
                    let indexed = page_policy::indexed_input(**origin == AdapterOrigin::Staged, seek.is_some());
                    if !indexed || seek.is_some_and(|seek| seek.key.admits_row(def, row)) {
                        telemetry.examined(1, indexed);
                    }
                }), admission, max_page_bytes)?;
                telemetry.section(page_policy::reports_section(telemetry.index_entries, telemetry.access == AccessPath::OrderedIndexSeek));
                telemetry.elapsed(clock, started);
                answer
            } else {
                row_answer_with_staged_bounded(query, def, committed, additions.iter().copied(), &AdapterOrigin::Staged, query.predicate.spans_places(), admission, max_page_bytes)?
            };
            (answer, None)
        };
        if let Some(telemetry) = work.get_mut(number) { telemetry.returned(&answer); }
        let visibility_column = names.binary_search(&&def.table).ok()
            .map(|idx| table_vis[idx])
            .unwrap_or_else(|| captured.visibility_column(&def.table.table_ref()))
            .map(str::to_owned);
        let uncovered_fields = defined.uncovered_fields.clone();
        let row_erasure = row_erasures[number].take();
        // The reply needs the complete definition even for a narrow hit. A
        // repeated leg of this table at the same cut can share all its defaults.
        let schema = if queries.len() == 1 {
            let defaults = def.columns.iter().filter_map(|column| column.backfill.as_ref());
            admission.charge(workspace::checked_sum_bytes(defaults.map(|value| value.held_bytes() as u64))?)?;
            Arc::new(def.clone())
        } else {
            match schemas.entry(&def.table) {
                std::collections::btree_map::Entry::Occupied(entry) => Arc::clone(entry.get()),
                std::collections::btree_map::Entry::Vacant(entry) => {
                    let defaults = def.columns.iter().filter_map(|column| column.backfill.as_ref());
                    admission.charge(workspace::checked_sum_bytes(defaults.map(|value| value.held_bytes() as u64))?)?;
                    Arc::clone(entry.insert(Arc::new(def.clone())))
                }
            }
        };
        let mut answer = TypedAnswer { series_digest: series_digests.remove(&number), def: schema, visibility_column, uncovered_fields, answer, section_footprint, row_erasure, count_contributors: None, row_system_from: row_system_froms[number].take() };
        if let Some((places, dependencies)) = membership {
            let expiry = unit_expiries.remove(&number).unwrap_or_else(|| rows.get(&query.predicate.table).into_iter().flatten()
                .filter(|(row, _)| places.contains(&row.place) && query.predicate.valid.admits(&row.valid))
                .filter_map(|(row, _)| row.expires.map(Timestamp).filter(|expiry| *expiry > query.predicate.expiry_instant(expiry_at)))
                .min());
            answer.attach_memberships(&query.predicate, places, dependencies, expiry)?;
        }
        answer.record_expiry_instant(&query.predicate, cut, expiry_at);
        answers.push(answer);
    }
    Ok(answers)
}

pub fn unknown_table(table: &TableName) -> Anomaly {
    Anomaly::from_code(rtdb_typed_model::errors::UNKNOWN_TABLE, format!("No typed table {table} is defined"))
        .with_table(table)
}

/// The places at which a read has ranges. `members` holds each place that the read found.
fn section_places(
    predicate: &rtdb_typed_model::filter::Predicate, members: &BTreeSet<Vec<u8>>,
) -> BTreeSet<Vec<u8>> {
    predicate.partition_in.iter().chain(members)
        .filter(|place| predicate.plans_place(place, members.contains(*place))).cloned().collect()
}

fn table_allow_cost_alternatives(def: &TableDef, has_visibility: bool, access: RowAccess<'_>) -> bool {
    access == RowAccess::All && !has_visibility && def.partition_by.is_none() && !def.expires
}

fn table_admission(def: &TableDef, access: RowAccess<'_>) -> rtdb_typed_model::algebra::AccessPredicate {
    let (row_filtered, clear_fields_only) = read_w42_step::access_flags(scope_reach(access));
    rtdb_typed_model::algebra::AccessPredicate {
        row_filtered,
        clear_fields_only,
        row_exclusion_sensitive: false,
        expiry_enforced: def.expires,
    }
}

fn table_scan_properties(def: &TableDef, access: RowAccess<'_>, paged: bool) -> rtdb_typed_model::algebra::Properties {
    rtdb_typed_model::algebra::Properties::index_scan(
        Vec::new(),
        false,
        if def.valid_time() { rtdb_typed_model::algebra::ValidTime::FixedInstant } else { rtdb_typed_model::algebra::ValidTime::Atemporal },
        table_admission(def, access),
        paged,
        None,
    )
}

enum OrderedQuery<'a> {
    Rows(index::OrderedPage),
    Expiries { from: Option<i64>, to: Option<i64> },
    Aggregate(index::AggregateIndex<'a>),
}

enum PageOperator<'a> {
    Describe,
    PrimaryRows,
    SpatialFilter,
    Units(&'a Posting),
    Ordered(OrderedQuery<'a>),
    Section,
    Scalar,
}

impl<'a> PageOperator<'a> {
    fn select(
        query: &Query, def: &'a TableDef, visibility: Option<&str>, access: RowAccess<'_>, unit: Option<&'a Posting>,
    ) -> Result<Self> {
        let spatial_shape = matches!(query.shape, Shape::Rows { .. } | Shape::Count | Shape::Aggregate { .. });
        let reads_expiry = query.reads_expiry();
        if read_w43_step::may_filter_spatial(spatial_shape, reads_expiry)
            && query.predicate.row_filter().is_some_and(Filter::has_spatial)
        {
            return Ok(Self::SpatialFilter);
        }
        if let Some(order) = Self::expiry_order(query, def, visibility, access, unit) {
            return Ok(Self::Ordered(order));
        }
        if answer_step::may_order(unit.is_some(), query.staged.is_empty(), reads_expiry)
            && let Some(ordered) = Self::ordered(query, def, visibility, access)
        {
            return Ok(Self::Ordered(ordered));
        }
        Self::unordered(query, unit)
    }

    /// The lifetime index omits rows without a deadline. A comparison on _expires excludes them.
    fn expiry_order(
        query: &Query, def: &TableDef, visibility: Option<&str>, access: RowAccess<'_>, unit: Option<&Posting>,
    ) -> Option<OrderedQuery<'a>> {
        if !read_w43_step::may_order_expiry(
            def.expires, query.orders_by_expiry(), query.staged.is_empty(), unit.is_some(),
            query.predicate.has_membership(), query.section_after.is_some(),
        ) || !ordered_rows_admitted(&query.predicate, visibility, access) {
            return None;
        }
        let (from, to) = query.predicate.row_filter().and_then(rtdb_typed_model::seek::expiry_range)?;
        Some(OrderedQuery::Expiries { from, to })
    }

    /// The operator of a read that no ordered index answers.
    fn unordered(query: &Query, unit: Option<&'a Posting>) -> Result<Self> {
        Ok(match query.shape {
            Shape::Describe => Self::Describe,
            Shape::InstantSeries { .. } => Self::Section,
            Shape::Rows { .. } | Shape::PrimaryRows { .. } => Self::PrimaryRows,
            Shape::Text { .. } | Shape::Vector { .. } | Shape::Total { .. }
                | Shape::Spatial { .. } => Self::Section,
            Shape::UnitRows { .. } | Shape::Count | Shape::CompleteCount | Shape::CountContributors(_)
                | Shape::Aggregate { .. } | Shape::CompleteGroups { .. } =>
                unit.map_or(Self::Scalar, Self::Units),
            Shape::StrictScan { .. } | Shape::Fuse { .. } | Shape::SpatialJoin { .. } | Shape::NearestJoin { .. } =>
                return Err(rtdb_typed_model::query::other_shape()),
        })
    }

    /// Whether a read of every place opens each place by its name, so that the places have to be found first. The other
    /// operators open the whole table or a whole index in one range, find places for themselves, or open nothing.
    /// `operator_cases` holds a read of each operator, and a store tests that it reaches a row at each place.
    fn opens_found_places(&self) -> bool {
        match self {
            Self::Section | Self::SpatialFilter | Self::Ordered(OrderedQuery::Rows(_) | OrderedQuery::Expiries { .. }) => true,
            Self::Ordered(OrderedQuery::Aggregate(plan)) => !opens_whole_section(plan),
            Self::Describe | Self::PrimaryRows | Self::Units(_) | Self::Scalar => false,
        }
    }

    fn ordered(query: &Query, def: &'a TableDef, visibility: Option<&str>, access: RowAccess<'_>) -> Option<OrderedQuery<'a>> {
        match &query.shape {
            Shape::Rows { order, after, .. } if ordered_rows_admitted(&query.predicate, visibility, access) =>
                ordered_row_plan(def, query, order, after.as_ref()).map(OrderedQuery::Rows),
            Shape::Count | Shape::CompleteCount | Shape::Aggregate { .. } | Shape::CompleteGroups { .. } => {
                let labels = match access {
                    RowAccess::All => None,
                    RowAccess::Hidden => return None,
                    RowAccess::Labels(labels) => Some((visibility?, labels)),
                };
                index::aggregate_index(def, query, labels).map(OrderedQuery::Aggregate)
            }
            _ => None,
        }
    }
}

/// Maximum candidate work for a bounded section page.
pub const SECTION_PAGE_WORK: usize = 1 << 12;

struct OrderedRowWork {
    limit: usize,
    examined: usize,
}

impl OrderedRowWork {
    /// A correlated Rows read stops at its logical limit or the shared workspace budget.
    fn keyset() -> Self {
        Self { limit: usize::MAX, examined: 0 }
    }

    fn section() -> Self {
        Self { limit: SECTION_PAGE_WORK, examined: 0 }
    }
}

/// How a ranked page reads the places it opens.
///
/// A learned router, its calibration and its cell bounds, and a text corpus's statistics, derive from every row of their
/// place, so ranking from them is noninterferent only where the reader sees that whole population. A scope on the
/// structural place label admits each selected place whole or not at all: the read opens only the admitted places and
/// reads them with full row access, so an unadmitted place contributes no posting, statistic, candidate, router or
/// footprint range. A scope on any other label column can hide rows inside an opened place, so its versions are admitted
/// by their stored labels before statistics and scoring.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RankedAccess<'a> {
    /// The reader sees every version at every selected place.
    Unrestricted,
    /// A scope on the structural place label, opened only at the selected places it admits.
    AdmittedPlaces,
    /// Stored row labels admit versions inside each opened place.
    Versions(&'a BTreeSet<Vec<u8>>),
    /// The reader sees no row of the table.
    Hidden,
}

impl<'a> RankedAccess<'a> {
    /// The places a ranked read at `places` opens, and how it reads them.
    pub(crate) fn scope(
        places: BTreeSet<Vec<u8>>, visibility: Option<&str>, access: RowAccess<'a>,
    ) -> (BTreeSet<Vec<u8>>, Self) {
        match (opens(scope_reach(access), visibility == Some(rtdb_typed_model::model::KEY_PREFIX)), access) {
            (Opens::Every, _) => (places, Self::Unrestricted),
            (Opens::AdmittedPlaces, _) =>
                (places.into_iter().filter(|place| access.admits(Some(place))).collect(), Self::AdmittedPlaces),
            (Opens::AdmittedVersions, RowAccess::Labels(labels)) => (places, Self::Versions(labels)),
            (Opens::AdmittedVersions | Opens::Nothing, _) => (places, Self::Hidden),
        }
    }

    /// The row access inside each opened place.
    pub(crate) fn rows(self) -> RowAccess<'a> {
        match self {
            Self::Unrestricted | Self::AdmittedPlaces => RowAccess::All,
            Self::Versions(labels) => RowAccess::Labels(labels),
            Self::Hidden => RowAccess::Hidden,
        }
    }
}

pub(crate) fn ordered_row_plan(
    def: &TableDef, query: &Query, order: &[rtdb_typed_model::filter::OrderKey], after: Option<&Keyset>,
) -> Option<index::OrderedPage> {
    if primary_order(&query.predicate, order) || query.predicate.row_filter().is_some_and(Filter::has_spatial) { return None; }
    let mut plan = index::ordered_page(def, &query.predicate, order, after)?;
    if let Some(SectionCursor { position: SectionPosition::Rows { suffix, place }, .. }) = &query.section_after {
        plan.after_candidate(suffix.clone(), place.clone());
    }
    Some(plan)
}

#[allow(clippy::too_many_arguments)]
async fn aggregate_answer<S: SectionSource>(
    captured: &S, at: &SectionPageCut, defined: &Defined, query: &Query, plan: &index::AggregateIndex<'_>, places: &BTreeSet<Vec<u8>>,
    reach: Reach, budget: &mut S::Budget, mut work: Option<&mut QueryWork>,
) -> Result<(Answer<AdapterRow>, ReadFootprint)> {
    if let Some(work) = &mut work { work.path(AccessPath::OrderedIndexSeek, Some(plan.name)); }
    let table = defined.def.table.table_ref();
    let key = section_key(&defined.def, plan.name, captured.generation(&table)).ok_or_else(|| invalid_predicate("No ordered aggregate projection"))?;
    let context = at.check_after(query, &key)?;
    let ranges = aggregate_ranges(query, plan, places, |bytes| budget.charge(bytes))?;
    let held = if ranges.is_empty() { None } else { Some(Held::open(&ServingRanked(captured), &key, &ranges, reach, budget).await?) };
    let reads = held.as_ref().map(Held::reads);
    aggregate_page(
        &defined.def, query, plan, key, ranges, at.cut,
        |section| context.unwrap_or_else(|| SectionCursor::context(query, section, at.scope, at.erasures, at.incarnation)),
        reads.as_ref(), work, budget,
    )
}

fn enclosing_range(ranges: &[KeyRange]) -> Option<KeyRange> {
    ranges.first().zip(ranges.last()).map(|(first, last)| (first.0.clone(), last.1.clone()))
}

/// Whether an aggregate over every place opens its section in one range. A window that the plan restricts lies at each
/// place apart.
fn opens_whole_section(plan: &index::AggregateIndex<'_>) -> bool { !plan.window.is_restricted() }

fn aggregate_ranges(
    query: &Query, plan: &index::AggregateIndex<'_>, places: &BTreeSet<Vec<u8>>, mut charge: impl FnMut(u64) -> Result<()>,
) -> Result<Vec<KeyRange>> {
    let mut ranges = Vec::new();
    if query.predicate.every_place() && opens_whole_section(plan) {
        ranges.push(rtdb_typed_model::seek::whole_range());
    } else {
        for range in places.iter().flat_map(|place| plan.window.ranges(place)) {
            charge((range.0.capacity() + range.1.capacity() + std::mem::size_of::<KeyRange>()) as u64)?;
            ranges.push(range);
        }
    }
    ranges.sort_unstable();
    if let Some(after) = &query.section_after {
        let SectionPosition::Aggregate { next } = &after.position else {
            return Err(invalid_predicate("The section cursor names a row page"));
        };
        ranges = rtdb_index_witness::clipped(&ranges, &(next.clone(), Vec::new()));
    }
    Ok(ranges)
}

#[allow(clippy::too_many_arguments)]
fn aggregate_page(
    def: &TableDef, query: &Query, plan: &index::AggregateIndex<'_>, key: SectionKey, ranges: Vec<KeyRange>,
    cut: Cut, context: impl FnOnce(&SectionKey) -> [u8; 32], read: Option<&Reads<'_>>, mut work: Option<&mut QueryWork>,
    budget: &mut impl Admission,
) -> Result<(Answer<AdapterRow>, ReadFootprint)> {
    let mut groups = aggregate_fold(query)?;
    let mut mass = AggregateMass {
        count: 0, contributors: Default::default(), group_inputs: GroupInputs::new(),
        window: ordered_slices(def).then(|| (query.predicate.valid.section_window(), cut.system_time.0)),
    };
    let stop = match read {
        None => None,
        Some(read) if bound_step::counts_whole_ranges(groups.is_some(), plan.predicate_in_ranges) => {
            mass.add_whole_ranges(read, &ranges, work.as_deref_mut())?;
            None
        }
        Some(read) => aggregate_prefixes(
            def, query, plan, &ranges, read, groups.as_ref().map(|group| group.keys), &mut mass, work.as_deref_mut(), budget,
        )?,
    };
    if let Some(groups) = &mut groups { fold_groups(groups, mass.count, &mass.group_inputs, budget)?; }
    if let Some(work) = work { work.section(bound_step::read_entries(0, work.index_entries)); }
    finish_aggregate(query, plan, key, ranges, cut, context, stop, groups, mass)
}

fn aggregate_fold(query: &Query) -> Result<Option<AggregateFold<'_>>> {
    match &query.shape {
        Shape::Aggregate { group_by, measures } | Shape::CompleteGroups { group_by, measures } =>
            Ok(Some(AggregateFold::new(group_by, measures))),
        Shape::Count | Shape::CompleteCount => Ok(None),
        _ => Err(rtdb_typed_model::query::other_shape()),
    }
}

fn invalid_count() -> Anomaly {
    Anomaly::from_code(rtdb_typed_model::errors::ORDERED_SUMMARY, "The ordered sections have an invalid row count")
}

struct AggregateMass {
    count: u64,
    contributors: rtdb_index::section::ContributorDigest,
    group_inputs: GroupInputs,
    window: Option<(rtdb_index::section::ValidSlice, i64)>,
}

impl AggregateMass {
    fn add_whole_ranges(&mut self, read: &Reads<'_>, ranges: &[KeyRange], work: Option<&mut QueryWork>) -> Result<()> {
        for range in ranges { self.add_range(read.at(range)?, range)?; }
        if let Some(work) = work { work.examined(self.count, true); }
        Ok(())
    }

    fn add_range(&mut self, read: &IndexRead<'_>, range: &KeyRange) -> Result<u64> {
        let (rows, selected) = read.count(range, self.window);
        self.contributors = self.contributors.combine(selected);
        let (count, added) = bound_step::add_mass(self.count, rows).ok_or_else(invalid_count)?;
        self.count = count;
        Ok(added)
    }

    fn add_batch(
        &mut self, def: &TableDef, selection: &analytics::Selection<'_>, batch: &[analytics::Candidate<'_>],
        read: &IndexRead<'_>, group_keys: Option<&[String]>, mut work: Option<&mut QueryWork>, budget: &mut impl Admission,
    ) -> Result<()> {
        let mask = selection.mask(def, batch, budget)?;
        for i in mask.set_indices() {
            let analytics::Candidate { prefix, range } = batch.get(i).ok_or_else(invalid_count)?;
            let added = self.add_range(read, range)?;
            if let Some(work) = &mut work { work.examined(added, true); }
            if page_policy::takes_group(added, group_keys.is_some()) && let Some(keys) = group_keys {
                let rows = i64::try_from(added).map_err(|_| invalid_count())?;
                retain_group(&mut self.group_inputs, keys, prefix, rows, budget)?;
            }
        }
        Ok(())
    }
}

fn retain_group(
    group_inputs: &mut GroupInputs, group_keys: &[String], prefix: &rtdb_typed_model::seek::AggregatePrefix<'_>,
    rows: i64, budget: &mut impl Admission,
) -> Result<()> {
    type InputKey = (rtdb_typed_model::query::tuple_expr::GroupKey, rtdb_typed_model::summary_witness::Tuple);
    let entry = rtdb_typed_model::workspace::entry_bytes::<InputKey, i64>() as u64;
    // The tuple keeps its fields and the bytes that they show: a count of 8 bytes, and then no more than is held.
    let held = workspace::checked_fields_bytes(&prefix.fields)?;
    let shown = rtdb_typed_model::workspace::checked_add_bytes(held, size_of::<u64>() as u64)?;
    let bytes = rtdb_typed_model::workspace::checked_add_bytes(entry, rtdb_typed_model::workspace::checked_add_bytes(held, shown)?)?;
    let bytes = group_keys.iter().try_fold(bytes, |total, name| {
        // The key keeps the value and the bytes by which its group is found, which are not longer.
        let held = prefix.fields.get(name).unwrap_or(&TypedValue::Null).held_bytes() as u64;
        rtdb_typed_model::workspace::checked_add_bytes(rtdb_typed_model::workspace::checked_add_bytes(total, held)?, held)
    })?;
    budget.charge(bytes)?;
    let group = rtdb_typed_model::summary_witness::input_group(group_keys, &prefix.fields).ok_or_else(rtdb_typed_model::workspace::exhausted)?;
    let tuple = rtdb_typed_model::summary_witness::tuple(prefix.fields.clone()).ok_or_else(rtdb_typed_model::workspace::exhausted)?;
    let key = (group, tuple);
    if let Some(input) = group_inputs.get_mut(&key) {
        *input = input.checked_add(rows).ok_or_else(invalid_count)?;
        drop(key);
        budget.release(bytes);
    } else {
        group_inputs.insert(key, rows);
    }
    Ok(())
}

struct PrefixWalk {
    complete: bool,
    examined: usize,
    scratch: usize,
    field_overhead: usize,
    stop: Option<Stop>,
}

fn prefix_bytes(bytes: usize, extra: usize) -> Result<usize> {
    bytes.checked_add(extra).ok_or_else(|| Anomaly::from_code(
        rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted).code(),
        "Ordered aggregate scratch exceeds addressable memory",
    ))
}

impl PrefixWalk {
    fn open_prefixes(def: &TableDef, query: &Query, plan: &index::AggregateIndex<'_>) -> Self {
        let names = def.columns.iter().map(|column| column.name.len()).max().unwrap_or(0);
        Self {
            complete: matches!(query.shape, Shape::CompleteCount | Shape::CompleteGroups { .. }),
            examined: 0, scratch: 0, stop: None,
            field_overhead: plan.fields().width().saturating_mul(256usize.saturating_add(names)),
        }
    }

    fn reserve_prefix(&mut self, next: usize, budget: &mut impl Admission) -> Result<()> {
        if let Some(more) = select_step::shortfall(self.scratch, next) {
            budget.charge(more as u64)?;
            self.scratch = next;
        }
        Ok(())
    }

    fn decode_prefix<'a>(
        &mut self, plan: &index::AggregateIndex<'_>, entry: &'a [u8], remaining: &KeyRange, bytes: usize,
        budget: &mut impl Admission,
    ) -> Result<rtdb_typed_model::seek::AggregatePrefix<'a>> {
        // Reserve the candidate's ceiling before decoding it.
        let ceiling = analytics::Candidate::ceiling(entry.len(), remaining, self.field_overhead);
        self.reserve_prefix(prefix_bytes(bytes, ceiling)?, budget)?;
        plan.prefix(entry).ok_or_else(|| Anomaly::from_code(
            rtdb_typed_model::errors::ORDERED_SUMMARY, "An ordered aggregate has an invalid prefix",
        ))
    }

    fn prefix_batch<'a>(
        &mut self, plan: &index::AggregateIndex<'_>, read: &IndexRead<'a>,
        pending: &mut Option<KeyRange>, budget: &mut impl Admission,
    ) -> Result<Vec<analytics::Candidate<'a>>> {
        let mut batch = Vec::new();
        let mut bytes = 0usize;
        while page_policy::batch_has_room(batch.len(), analytics::ROWS) {
            let Some(remaining) = pending.as_mut() else { break };
            let Some(entry) = read.first_counted_key(remaining) else {
                *pending = None;
                break;
            };
            let prefix = self.decode_prefix(plan, entry, remaining, bytes, budget)?;
            if page_policy::aggregate_stops(self.complete, self.examined, SECTION_PAGE_WORK) {
                self.stop = Some(stopped(&remaining.0, prefix.key));
                break;
            }
            let (selected, rest) = group_part(remaining, prefix.key);
            let candidate = analytics::Candidate { prefix, range: selected };
            let next = prefix_bytes(bytes, candidate.scratch())?;
            // Leave an unbuffered key in place. A single oversized prefix stays scalar.
            if read_step::aggregate_batch_splits(next, analytics::BYTES, batch.is_empty()) { break; }
            self.reserve_prefix(next, budget)?;
            bytes = next;
            batch.push(candidate);
            self.examined += 1;
            match rest {
                Some(start) => remaining.0 = start,
                None => *pending = None,
            }
        }
        Ok(batch)
    }
}

fn aggregate_prefixes(
    def: &TableDef, query: &Query, plan: &index::AggregateIndex<'_>, ranges: &[KeyRange], reads: &Reads<'_>,
    group_keys: Option<&[String]>, mass: &mut AggregateMass, mut work: Option<&mut QueryWork>, budget: &mut impl Admission,
) -> Result<Option<Stop>> {
    let residual = query.predicate.row_filter().filter(|_| !plan.predicate_in_ranges);
    let selection = analytics::Selection::new(def, residual);
    let mut walk = PrefixWalk::open_prefixes(def, query, plan);
    for range in ranges {
        let read = reads.at(range)?;
        let mut pending = Some(range.clone());
        while pending.is_some() {
            let batch = walk.prefix_batch(plan, read, &mut pending, budget)?;
            if !batch.is_empty() {
                mass.add_batch(def, &selection, &batch, read, group_keys, work.as_deref_mut(), budget)?;
            }
            if walk.stop.is_some() { return Ok(walk.stop); }
        }
    }
    Ok(None)
}

// Publish the fold of the very same ordered tuples the matcher reopens.
// The independently counted section mass must be exhausted exactly.
fn fold_groups(
    groups: &mut AggregateFold<'_>, count: u64, group_inputs: &GroupInputs, budget: &mut impl Admission,
) -> Result<()> {
    let mut remaining = count;
    let mut batch = Vec::new();
    for ((_, fields), rows) in group_inputs {
        let live = LiveRows::new(*rows).ok_or_else(invalid_count)?;
        remaining = bound_step::mass_left(remaining, live.get() as u64).ok_or_else(invalid_count)?;
        batch.push((fields.held(), live));
        if bound_step::is_full(batch.len(), analytics::ROWS) {
            groups.push_section(&batch, budget)?;
            batch.clear();
        }
    }
    if remaining != 0 { return Err(invalid_count()); }
    groups.push_section(&batch, budget)?;
    Ok(())
}

fn aggregate_resume(
    key: &SectionKey, ranges: Vec<KeyRange>, cut: Cut, context: impl FnOnce(&SectionKey) -> [u8; 32], stop: Option<Stop>,
) -> (Vec<KeyRange>, Option<SectionCursor>) {
    let (left, resume) = match stop {
        None => (None, None),
        Some(Stop { next, left }) => {
            let position = SectionPosition::Aggregate { next };
            (Some(left), Some(SectionCursor { cut: cut.basis, context: context(key), position }))
        }
    };
    let ranges = end_page(GroupsRead { ranges }, left.as_deref());
    (ranges, resume)
}

fn aggregate_fragment(groups: Option<AggregateFold<'_>>, count: u64) -> AggregateFragment {
    match groups {
        Some(groups) => AggregateFragment::Groups(groups.finish_fragment()),
        None => AggregateFragment::Count(count),
    }
}

fn finish_aggregate(
    query: &Query, plan: &index::AggregateIndex<'_>, key: SectionKey, ranges: Vec<KeyRange>,
    cut: Cut, context: impl FnOnce(&SectionKey) -> [u8; 32], stop: Option<Stop>, groups: Option<AggregateFold<'_>>,
    mass: AggregateMass,
) -> Result<(Answer<AdapterRow>, ReadFootprint)> {
    let AggregateMass { count, contributors, group_inputs, .. } = mass;
    let (ranges, resume) = aggregate_resume(&key, ranges, cut, context, stop);
    let residual = if plan.predicate_in_ranges { None } else { query.predicate.row_filter().cloned() };
    let covered = || CoveredInputs::new(plan.fields(), residual);
    let mut count_contributor_digest = None;
    let mut aggregate_contributor_digest = None;
    let (answer, dependency) = if bound_step::is_fragment(query.section_after.is_some(), resume.is_some()) {
        let fragment = aggregate_fragment(groups, count);
        (Answer::SectionAggregate { fragment, resume }, DerivedFootprint::ranges(key, ranges))
    } else {
        let (answer, summary) = match (&query.shape, groups) {
            (Shape::Aggregate { group_by, measures } | Shape::CompleteGroups { group_by, measures }, Some(groups)) => {
                aggregate_contributor_digest = Some(contributors.bytes());
                (Answer::Groups(groups.finish()), SummaryWitness::Groups {
                    covered: covered(), keys: group_by.clone(), measures: measures.clone(), inputs: group_inputs, contributors,
                })
            }
            (Shape::Count | Shape::CompleteCount, None) => {
                count_contributor_digest = Some(contributors.bytes());
                (Answer::Count(count), SummaryWitness::Count {
                    covered: (!plan.predicate_in_ranges).then(covered), count, contributors,
                })
            }
            _ => return Err(rtdb_typed_model::query::other_shape()),
        };
        (answer, DerivedFootprint::summary(key, ranges, summary))
    };
    Ok((answer, ReadFootprint { derived: Some(dependency), count_contributor_digest, aggregate_contributor_digest, ..(&query.predicate).into() }))
}

/// A recorded aggregate page's normal signed read, reopened at its ordered predecessor.
pub struct AggregateReplay<'a> {
    def: &'a TableDef,
    query: &'a Query,
    plan: index::AggregateIndex<'a>,
    key: SectionKey,
    ranges: Vec<KeyRange>,
}

impl<'a> AggregateReplay<'a> {
    pub fn new(
        def: &'a TableDef, query: &'a Query, generation: u64, places: &BTreeSet<Vec<u8>>,
        access: RowAccess<'a>, visibility: Option<&str>, charge: impl FnMut(u64) -> Result<()>,
    ) -> Result<Option<Self>> {
        let labels = match access {
            RowAccess::All => None,
            RowAccess::Hidden => return Ok(None),
            RowAccess::Labels(labels) => {
                let Some(column) = visibility else { return Ok(None); };
                Some((column, labels))
            }
        };
        let Some(plan) = index::aggregate_index(def, query, labels) else { return Ok(None); };
        let key = section_key(def, plan.name, generation).ok_or_else(|| invalid_predicate("No ordered aggregate projection"))?;
        let ranges = aggregate_ranges(query, &plan, places, charge)?;
        Ok(Some(Self { def, query, plan, key, ranges }))
    }

    pub fn section(&self) -> &SectionKey { &self.key }

    pub fn range(&self) -> Option<KeyRange> { enclosing_range(&self.ranges) }

    pub fn answer(self, cut: Cut, read: Option<IndexRead<'_>>) -> Result<Answer<AdapterRow>> {
        // The original cursor was authenticated on capture. Only its position enters the logical comparison.
        let reads = read.map(Reads::whole);
        aggregate_page(self.def, self.query, &self.plan, self.key, self.ranges, cut, |_| [0; 32], reads.as_ref(), None, &mut Workspace::unlimited())
            .map(|(answer, _)| answer)
    }
}

fn range_footprint(predicate: &rtdb_typed_model::filter::Predicate, key: SectionKey, ranges: Vec<KeyRange>) -> ReadFootprint {
    ReadFootprint { derived: Some(DerivedFootprint::ranges(key, ranges)), ..predicate.into() }
}

/// What a key range is charged while it is held.
fn held_range_bytes(range: &KeyRange) -> u64 {
    bound_step::range_bytes(range.0.capacity(), range.1.capacity(), std::mem::size_of::<KeyRange>())
}

fn ranked_range_bytes(ranges: &[KeyRange], ceiling: Option<u64>) -> Result<u64> {
    ranges.iter().try_fold(0u64, |bytes, (lo, hi)| {
        bytes.checked_add(u64::try_from(lo.len()).ok()?)?
            .checked_add(u64::try_from(hi.len()).ok()?)?
            .checked_add(std::mem::size_of::<KeyRange>() as u64)
    }).ok_or_else(|| rtdb_typed_model::errors::read_page_bytes_exceeded(ceiling.unwrap_or(u64::MAX)))
}

/// One captured spatial traversal. Keep only the keys in its current
/// posting batch. An empty timeline is a resolved point too.
type SpatialTimelines = BTreeMap<Vec<u8>, BTreeMap<VersionId, Vec<AdapterRow>>>;

fn spatial_misses<'a>(held: &mut SpatialTimelines, mut keys: BTreeSet<&'a [u8]>) -> BTreeSet<&'a [u8]> {
    held.retain(|key, _| keys.remove(key.as_slice()));
    keys
}

/// A net posting nominates one version at its canonical cover meeting.
/// Consume all disjoint pieces together, leaving sibling versions in
/// place across a batch boundary without walking their rows again.
async fn spatial_rows<S: RankedPageSource>(
    captured: &S, defined: &Defined, valid: ValidSelect, keys: BTreeSet<&[u8]>,
    held: &mut SpatialTimelines, budget: &mut S::Budget,
) -> Result<()> {
    let keys = spatial_misses(held, keys);
    if keys.is_empty() { return Ok(()); }
    let points = keys.iter().copied().map(rtdb_typed_model::seek::row_point).collect();
    let groups = captured.rows(defined, points, budget).await?;
    require_point_groups(keys.iter().copied(), &groups)?;
    for (key, group) in keys.into_iter().zip(groups) {
        let timeline = held.entry(key.to_vec()).or_default();
        for (version, (row, origin)) in group {
            if valid.admits(&row.valid) {
                timeline.entry(version).or_default().push((row, origin));
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn spatial_answer<S: RankedPageSource>(
    captured: &S, boundary: RankBoundary<'_>, defined: &Defined, query: &Query, places: &BTreeSet<Vec<u8>>,
    budget: &mut S::Budget, access: RowAccess<'_>,
    additions: &[&Row], mut work: Option<&mut QueryWork>, max_page_bytes: Option<u64>,
) -> Result<Answer<AdapterRow>> {
    let Shape::Spatial { index, .. } = &query.shape else { return Err(rtdb_typed_model::query::other_shape()) };
    if let Some(work) = &mut work { work.path(AccessPath::Spatial, Some(index)); }
    if let Some(cut) = read_w42_step::empty_replay(boundary.recorded_cut(), scope_reach(access)) {
        return Ok(Answer::Ranked(query.spatial_replay_window(cut.basis, &defined.def)?.finish()?));
    }
    let table = defined.def.table.table_ref();
    let (places, access) = RankedAccess::scope(places.clone(), captured.visibility_column(&table), access);
    let places = &places;
    let key = section_key(&defined.def, index, captured.generation(&table)).ok_or_else(|| invalid_predicate("No spatial projection"))?;
    let now = boundary.cut().system_time.0;
    let mut window = spatial_window_at(boundary, query, &defined.def, &key)?.with_max_page_bytes(max_page_bytes);
    let mut probe = SpatialProbe::new(&defined.def, query).map_err(invalid_predicate)?;
    if let Some(work) = &mut work {
        spatial_plan(work, defined, captured.visibility_column(&table).is_some(), access, probe.is_region(), places.is_empty());
    }
    probe.cover();
    let spans = spatial_ranges(places.iter().flat_map(|place| probe.span(place)), budget)?;
    rank_spatial_additions(additions, &probe, &mut window, &mut work, budget)?;
    let mut sought = Vec::new();
    let ended = spatial_entries(
        captured, defined, query, places, budget, &key, &spans, now, &mut probe, &mut window, &mut work, &mut sought,
    ).await?;
    let left = ended.as_ref().map(|(_, left)| *left);
    settle_spatial(&mut probe, &window, left, places, &mut sought, budget)?;
    let sought_bytes = ranked_range_bytes(&sought, max_page_bytes)?;
    let meta = spatial_meta(defined, query, &key, access, captured.visibility_column(&table).is_none());
    let footprint = range_footprint(&query.predicate, key, sought);
    let page = window.finish_bounded(ended.map(|(cut, _)| cut), Some(footprint), meta, sought_bytes)?;
    if let Some(work) = work { work.section(bound_step::read_entries(0, work.index_entries)); }
    Ok(Answer::Ranked(page))
}

fn settle_spatial(
    probe: &mut SpatialProbe<'_>, window: &RankedWindow<'_, AdapterOrigin>, left: Option<u64>,
    places: &BTreeSet<Vec<u8>>, sought: &mut Vec<KeyRange>, budget: &mut impl Admission,
) -> Result<()> {
    if probe.settle(window, left) {
        let mut settled = Vec::new();
        for range in places.iter().flat_map(|place| probe.settled_ranges(place)) {
            budget.charge(held_range_bytes(&range))?;
            settled.push(range);
        }
        budget.release(std::mem::replace(sought, settled).iter().map(held_range_bytes).sum());
    }
    sought.sort_unstable();
    Ok(())
}

fn spatial_window_at<'q>(
    boundary: RankBoundary<'_>, query: &'q Query, def: &TableDef, key: &SectionKey,
) -> Result<RankedWindow<'q, AdapterOrigin>> {
    match boundary {
        RankBoundary::Captured(at) => {
            let generation = Sha256::new_with_prefix(b"rtdb.typed-spatial.cursor.generation\0")
                .chain_update(joined(&key.identity, &key.generation.to_be_bytes())).finalize().into();
            query.spatial_window(at.cut, at.ranked_generation(generation))
        }
        RankBoundary::Recorded(cut) => query.spatial_replay_window(cut.basis, def),
    }
}

fn spatial_plan(work: &mut QueryWork, defined: &Defined, governed: bool, access: RankedAccess<'_>, region: bool, empty_places: bool) {
    let allow_cost = table_allow_cost_alternatives(&defined.def, governed, access.rows());
    let props = table_scan_properties(&defined.def, access.rows(), false);
    let rank_plan = plan_rank(RankPlanInputs {
        kind: if region { RankKind::SpatialRegion } else { RankKind::SpatialDistance },
        properties: &props,
        allow_cost_alternatives: allow_cost,
        exact_requested: true,
        empty_places,
        has_active_router: false,
        router_forced_exact: false,
    });
    work.set_plan(rank_plan.receipt);
}

fn spatial_ranges(ranges: impl Iterator<Item = KeyRange>, budget: &mut impl Admission) -> Result<Vec<KeyRange>> {
    let mut spans = Vec::new();
    for range in ranges {
        budget.charge(held_range_bytes(&range))?;
        spans.push(range);
    }
    spans.sort_unstable();
    Ok(spans)
}

fn rank_spatial_additions(
    additions: &[&Row], probe: &SpatialProbe<'_>, window: &mut RankedWindow<'_, AdapterOrigin>,
    work: &mut Option<&mut QueryWork>, budget: &mut impl Admission,
) -> Result<()> {
    for row in additions {
        if let Some(rank) = probe.row_score(row)? {
            if let Some(work) = work.as_deref_mut() {
                work.examined(1, false);
                work.ranked_candidates = bound_step::raised_by(work.ranked_candidates, 1);
            }
            window.add(row, &AdapterOrigin::Staged, rank, budget)?;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn spatial_entries<S: RankedPageSource>(
    captured: &S, defined: &Defined, query: &Query, places: &BTreeSet<Vec<u8>>, budget: &mut S::Budget,
    key: &SectionKey, spans: &[KeyRange], now: i64, probe: &mut SpatialProbe<'_>, window: &mut RankedWindow<'_, AdapterOrigin>,
    work: &mut Option<&mut QueryWork>, sought: &mut Vec<KeyRange>,
) -> Result<Option<(RankedPosition, u64)>> {
    use read_w42_step::Scan;
    let Some(scan) = read_w42_step::spatial_scan(spans.len(), probe.is_region()) else { return Ok(None); };
    let ranges = KeyRanges::of(spans);
    let sections = captured.sections(key, &ranges, &[], budget).await?;
    let held = Sought::new(ranges, sections)?;
    let reads = held.reads();
    match scan {
        Scan::Region => region_entries(captured, defined, query, places, budget, (&reads, now), probe, window, work, sought).await,
        Scan::Distance => {
            distance_entries(captured, defined, query, places, budget, (&reads, now), probe, window, work, sought).await?;
            Ok(None)
        }
    }
}

/// Keep one top-k window across batches until the entire ring is certified.
#[allow(clippy::too_many_arguments)]
async fn distance_entries<S: RankedPageSource>(
    captured: &S, defined: &Defined, query: &Query, places: &BTreeSet<Vec<u8>>, budget: &mut S::Budget,
    (reads, now): (&Reads<'_>, i64), probe: &mut SpatialProbe<'_>, window: &mut RankedWindow<'_, AdapterOrigin>,
    work: &mut Option<&mut QueryWork>, sought: &mut Vec<KeyRange>,
) -> Result<()> {
    let mut held_rows = SpatialTimelines::new();
    loop {
        let ranges = spatial_ranges(places.iter().flat_map(|place| probe.ranges(place)), budget)?;
        for range in &ranges {
            let mut entries = probe.entries(reads.at(range)?, range, now).peekable();
            while entries.peek().is_some() {
                let candidates = ring_candidates(probe, query, entries.by_ref().take(128))?;
                if candidates.is_empty() { continue; }
                let keys = candidates.iter().map(|(key, _)| key.as_slice()).collect();
                spatial_rows(captured, defined, query.predicate.valid, keys, &mut held_rows, budget).await?;
                rank_ring(candidates, &mut held_rows, probe, window, work, budget)?;
            }
        }
        sought.extend(ranges);
        if !probe.widen(window) { break; }
    }
    Ok(())
}

fn ring_candidates<'a>(
    probe: &SpatialProbe<'_>, query: &Query, entries: impl Iterator<Item = &'a SignedEntry>,
) -> Result<BTreeSet<(Vec<u8>, VersionId)>> {
    let mut candidates = BTreeSet::new();
    for entry in entries {
        let (leaf, id, place) = probe.leaf_order(entry, 0)?;
        if !probe.meets_ring(entry, &id, leaf)? { continue; }
        let key = rtdb_storage_encoding::row_key::row_key(&place, &id);
        if !query.staged.edits(&key) { candidates.insert((key, entry.version)); }
    }
    Ok(candidates)
}

fn rank_ring(
    candidates: BTreeSet<(Vec<u8>, VersionId)>, held_rows: &mut SpatialTimelines, probe: &mut SpatialProbe<'_>,
    window: &mut RankedWindow<'_, AdapterOrigin>, work: &mut Option<&mut QueryWork>, budget: &mut impl Admission,
) -> Result<()> {
    for identity in candidates {
        let Some(pieces) = held_rows.get_mut(&identity.0).and_then(|rows| rows.remove(&identity.1)) else { continue };
        probe.charge_candidate()?;
        for (row, origin) in pieces {
            if let Some(work) = work.as_deref_mut() {
                work.examined(1, true);
                work.ranked_candidates = bound_step::raised_by(work.ranked_candidates, 1);
            }
            if let Some(rank) = probe.competitive_score(&row, window)? {
                window.add_version(&row, &origin, rank, origin.rank_position(identity.1.ordinal), budget)?;
            }
        }
    }
    Ok(())
}

fn spatial_meta(
    defined: &Defined, query: &Query, key: &SectionKey, access: RankedAccess<'_>, ungoverned: bool,
) -> Option<RankedPageMeta> {
    if read_step::ranked_meta_admitted(
        access == RankedAccess::Unrestricted,
        ungoverned,
        defined.def.valid_time(),
        defined.def.expires,
        query.staged.is_empty(),
        query.predicate.has_membership(),
    ) {
        Some(RankedPageMeta {
            index_version: RankedIndexVersion {
                table_generation: key.generation,
                projection_identity: key.identity,
                router_generation: None,
            },
            text_served: None,
        })
    } else {
        None
    }
}

type RegionBatch = Vec<(LeafOrder, (Vec<u8>, VersionId))>;
type RegionEnd = std::ops::ControlFlow<Option<(RankedPosition, u64)>>;

fn region_ranges(
    probe: &SpatialProbe<'_>, places: &BTreeSet<Vec<u8>>, leaves: rtdb_index::spatial::LeafRange, budget: &mut impl Admission,
) -> Result<Vec<KeyRange>> {
    let mut ranges = Vec::new();
    for range in places.iter().flat_map(|place| probe.leaf_ranges(place, leaves)) {
        budget.charge(held_range_bytes(&range))?;
        ranges.push(range);
    }
    ranges.sort_unstable();
    Ok(ranges)
}

fn region_walk<'e>(
    probe: &SpatialProbe<'_>, entries: &mut [impl Iterator<Item = &'e SignedEntry>], floor: u64,
) -> Result<leaf_walk::LeafWalk<&'e SignedEntry>> {
    let mut heads = Vec::with_capacity(entries.len());
    for range in entries { heads.push(leaf_head(probe, range.next(), floor)?); }
    Ok(leaf_walk::begin_walk(heads))
}

fn take_posting<'e>(
    probe: &SpatialProbe<'_>, walk: &mut leaf_walk::LeafWalk<&'e SignedEntry>,
    entries: &mut [impl Iterator<Item = &'e SignedEntry>], range: usize, floor: u64,
) -> Result<LeafHead<&'e SignedEntry>> {
    let rest = entries.get_mut(range).ok_or_else(|| invalid_predicate("A spatial range has no entries"))?;
    let follower = leaf_head(probe, rest.next(), floor)?;
    leaf_walk::take_entry(walk, follower).ok_or_else(||
        Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "A spatial index range is not in key order"))
}

fn region_batch<'e>(
    probe: &SpatialProbe<'_>, window: &RankedWindow<'_, AdapterOrigin>, query: &Query,
    walk: &mut leaf_walk::LeafWalk<&'e SignedEntry>, entries: &mut [impl Iterator<Item = &'e SignedEntry>],
    floor: u64, limit: usize,
) -> Result<Option<RegionBatch>> {
    use page_policy::Boundary;
    let mut batch = Vec::with_capacity(limit);
    while page_policy::batch_has_room(batch.len(), limit) {
        let Some((range, next)) = leaf_walk::first_entry(walk) else { break };
        // Even a masked or secondary posting bounds all later nominations.
        let behind = leaf_walk::behind_page(window.last_place(), leaf_place(&next.order));
        match page_policy::region_boundary(behind, batch.len()) {
            Boundary::Stop => return Ok(None),
            Boundary::Drain => break,
            Boundary::Take => {}
        }
        let LeafHead { order, entry } = take_posting(probe, walk, entries, range, floor)?;
        if !probe.meets_here(entry, &order)? { continue; }
        let key = rtdb_storage_encoding::row_key::row_key(&order.2, &order.1);
        if !query.staged.edits(&key) { batch.push((order, (key, entry.version))); }
    }
    Ok(Some(batch))
}

fn rank_region_pieces(
    pieces: Vec<AdapterRow>, version: VersionId, probe: &SpatialProbe<'_>, window: &mut RankedWindow<'_, AdapterOrigin>,
    work: &mut Option<&mut QueryWork>, budget: &mut impl Admission,
) -> Result<()> {
    for (row, origin) in pieces {
        if let Some(work) = work.as_deref_mut() {
            work.examined(1, true);
            work.ranked_candidates = bound_step::raised_by(work.ranked_candidates, 1);
        }
        if let Some(rank) = probe.row_score(&row)? {
            window.add_version(&row, &origin, rank, origin.rank_position(version.ordinal), budget)?;
        }
    }
    Ok(())
}

fn meet_region_batch(
    batch: RegionBatch, held_rows: &mut SpatialTimelines, last: &mut Option<LeafOrder>,
    probe: &mut SpatialProbe<'_>, window: &mut RankedWindow<'_, AdapterOrigin>,
    work: &mut Option<&mut QueryWork>, budget: &mut impl Admission,
) -> Result<RegionEnd> {
    use std::ops::ControlFlow;
    for (order, (key, version)) in batch {
        let Some(pieces) = held_rows.get_mut(&key).and_then(|rows| rows.remove(&version)) else { continue };
        let cell = pieces.first().and_then(|(row, _)| probe.sought_cell(row));
        if !page_policy::region_cell(cell, order.0) { continue; }
        // Earlier pieces in this batch may have tightened the boundary.
        match probe.meet(window, leaf_place(&order), last.as_ref().map(leaf_place)) {
            Met::Taken => {}
            Met::Behind => return Ok(ControlFlow::Break(None)),
            Met::Left(cut) => return Ok(ControlFlow::Break(Some((cut, order.0)))),
        }
        *last = Some(order);
        rank_region_pieces(pieces, version, probe, window, work, budget)?;
    }
    Ok(ControlFlow::Continue(()))
}

/// Merge admitted versions in leaf, ID and place order. Charge before
/// the residual so even a page of misses can advance its logical cut. A read that spends its work gives that cut and the cell of
/// the first entry behind it.
#[allow(clippy::too_many_arguments)]
async fn region_entries<'section, S: RankedPageSource>(
    captured: &S, defined: &Defined, query: &Query, places: &BTreeSet<Vec<u8>>, budget: &mut S::Budget,
    (reads, now): (&Reads<'section>, i64), probe: &mut SpatialProbe<'_>, window: &mut RankedWindow<'_, AdapterOrigin>,
    work: &mut Option<&mut QueryWork>, sought: &mut Vec<KeyRange>,
) -> Result<Option<(RankedPosition, u64)>> {
    const BATCH: usize = 128;
    let mut held_rows = SpatialTimelines::new();
    let mut last: Option<LeafOrder> = None;
    let mut batch_limit = window.first_batch_len(BATCH, defined.def.valid_time());
    for leaves in probe.region_leaves() {
        let ranges = region_ranges(probe, places, leaves, budget)?;
        let mut entries = Vec::with_capacity(ranges.len());
        for range in &ranges { entries.push(probe.entries(reads.at(range)?, range, now)); }
        sought.extend(ranges);
        let mut walk = region_walk(probe, &mut entries, leaves.first)?;
        while leaf_walk::first_entry(&walk).is_some() {
            let Some(batch) = region_batch(probe, window, query, &mut walk, &mut entries, leaves.first, batch_limit)? else {
                return Ok(None);
            };
            if batch.is_empty() { continue; }
            batch_limit = BATCH;
            let keys = batch.iter().map(|(_, (key, _))| key.as_slice()).collect();
            spatial_rows(captured, defined, query.predicate.valid, keys, &mut held_rows, budget).await?;
            let progress = meet_region_batch(batch, &mut held_rows, &mut last, probe, window, work, budget)?;
            if let std::ops::ControlFlow::Break(end) = progress { return Ok(end); }
        }
    }
    Ok(None)
}

/// The next entry of one posting range of a region, whose leaves begin at `floor`.
fn leaf_head<'e>(probe: &SpatialProbe<'_>, entry: Option<&'e SignedEntry>, floor: u64) -> Result<Option<LeafHead<&'e SignedEntry>>> {
    entry.map(|entry| Ok(LeafHead { order: probe.leaf_order(entry, floor)?, entry })).transpose()
}

/// Where an ordered page is read.
#[derive(Clone, Copy)]
enum PageBoundary<'a> {
    /// At the cut of a read, whose cursors name that cut.
    Captured(&'a SectionPageCut),
    /// At the ordering of a guard, for a comparison with a recorded page. Its plan holds the position after which the page
    /// began. `spans_places` is what the query of the recorded page said, whose selection names its members' places too.
    Recorded { cut: Cut, spans_places: bool },
}

impl PageBoundary<'_> {
    fn cut(self) -> Cut {
        match self { Self::Captured(at) => at.cut, Self::Recorded { cut, .. } => cut }
    }

    fn spans_places(self, query: &Query) -> bool {
        match self { Self::Captured(_) => query.predicate.spans_places(), Self::Recorded { spans_places, .. } => spans_places }
    }

    fn check_after(self, query: &Query, section: &SectionKey) -> Result<Option<[u8; 32]>> {
        match self { Self::Captured(at) => at.check_after(query, section), Self::Recorded { .. } => Ok(None) }
    }

    /// The context of a cursor that the page hands out. A comparison leaves it out.
    fn context(self, query: &Query, section: &SectionKey) -> [u8; 32] {
        match self {
            Self::Captured(at) => SectionCursor::context(query, section, at.scope, at.erasures, at.incarnation),
            Self::Recorded { .. } => [0; 32],
        }
    }
}

/// The recorded page of `query` as the ordered sections of `source` give it at `cut`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn replay_ordered<S: RankedPageSource>(
    source: &S, cut: Cut, defined: &Defined, query: &Query, spans_places: bool, places: &BTreeSet<Vec<u8>>, budget: &mut S::Budget,
) -> Result<Answer<AdapterRow>> {
    let Shape::Rows { order, after, .. } = &query.shape else { return Err(rtdb_typed_model::query::other_shape()) };
    let plan = ordered_row_plan(&defined.def, query, order, after.as_ref())
        .ok_or_else(|| invalid_predicate("No ordered index covers the recorded page"))?;
    let (answer, _) = ordered_answer(source, PageBoundary::Recorded { cut, spans_places }, defined, query, &plan, places,
        &mut AnswerErasure::default(), budget, None, &mut OrderedRowWork::section(), None).await?;
    Ok(answer)
}

#[allow(clippy::too_many_arguments)]
async fn ordered_answer<S: RankedPageSource>(
    captured: &S, boundary: PageBoundary<'_>, defined: &Defined, query: &Query, plan: &index::OrderedPage,
    places: &BTreeSet<Vec<u8>>, erasure: &mut AnswerErasure, budget: &mut S::Budget,
    mut work: Option<&mut QueryWork>, row_work: &mut OrderedRowWork, max_page_bytes: Option<u64>,
) -> Result<(Answer<AdapterRow>, ReadFootprint)> {
    let Shape::Rows { project, order, limit, after } = &query.shape else { return Err(rtdb_typed_model::query::other_shape()) };
    let cut = boundary.cut();
    let spans_places = boundary.spans_places(query);
    if let Some(work) = &mut work { work.path(AccessPath::OrderedIndexSeek, Some(&plan.index)); }
    let bounds = ordered_bounds(plan, places, budget)?;
    let table = defined.def.table.table_ref();
    let section = section_key(&defined.def, &plan.index, captured.generation(&table)).ok_or_else(|| invalid_predicate("No ordered projection"))?;
    let context = ordered_context(boundary, query, &section)?;
    let scan = OrderedScan {
        boundary, defined, query, plan, bounds, section, table, context, spans_places, project, order,
        after: after.as_ref(), limit: effective_limit(*limit),
        temporal: ordered_slices(&defined.def).then(|| (query.predicate.valid.section_window(), cut.system_time.0)),
    };
    let mut output = OrderedOutput {
        rows: Vec::new(), last: None, last_examined: None, page_bytes: max_page_bytes.map(PageBytes::new),
    };
    if scan.bounds.is_empty() { return scan.finish_ordered(output, OrderedEnd::Exhausted); }
    let end = scan.walk_ordered(captured, &mut output, erasure, budget, work.as_deref_mut(), row_work).await?;
    let answer = scan.finish_ordered(output, end)?;
    if let Some(work) = work { work.section(bound_step::read_entries(0, work.index_entries)); }
    Ok(answer)
}

fn ordered_context(boundary: PageBoundary<'_>, query: &Query, section: &SectionKey) -> Result<Option<[u8; 32]>> {
    let context = boundary.check_after(query, section)?;
    if let Some(after) = &query.section_after && !matches!(&after.position, SectionPosition::Rows { .. }) {
        return Err(invalid_predicate("The section cursor names an aggregate page"));
    }
    Ok(context)
}

fn ordered_bounds<'a>(
    plan: &'a index::OrderedPage, places: &'a BTreeSet<Vec<u8>>, budget: &mut impl Admission,
) -> Result<Vec<index::OrderedRun<'a>>> {
    let mut bounds = Vec::new();
    for bound in places.iter().flat_map(|place| plan.ranges(place)) {
        budget.charge(bound_step::range_bytes(bound.range.0.capacity(), bound.range.1.capacity(), std::mem::size_of::<index::OrderedRun<'_>>()))?;
        bounds.push(bound);
    }
    Ok(bounds)
}

struct OrderedScan<'a> {
    boundary: PageBoundary<'a>,
    defined: &'a Defined,
    query: &'a Query,
    plan: &'a index::OrderedPage,
    bounds: Vec<index::OrderedRun<'a>>,
    section: SectionKey,
    table: TableRef,
    context: Option<[u8; 32]>,
    spans_places: bool,
    project: &'a Projection,
    order: &'a [rtdb_typed_model::filter::OrderKey],
    after: Option<&'a Keyset>,
    limit: usize,
    temporal: Option<(rtdb_index::section::ValidSlice, i64)>,
}

struct OrderedOutput {
    rows: Vec<AdapterRow>,
    last: Option<Keyset>,
    last_examined: Option<(Vec<u8>, Vec<u8>)>,
    page_bytes: Option<PageBytes>,
}

enum OrderedEnd {
    Exhausted,
    Lookahead(ReadFootprint),
    Work,
}

impl OrderedScan<'_> {
    fn observed_rows(&self, end: Option<&Candidate<'_, ()>>) -> ReadFootprint {
        ReadFootprint {
            derived: Some(crate::seek::ordered_footprint(self.plan, self.section.clone(), &self.bounds, end.map(|end| (end.suffix, end.place)))),
            ..(&self.query.predicate).into()
        }
    }

    async fn walk_ordered<S: RankedPageSource>(
        &self, captured: &S, output: &mut OrderedOutput, erasure: &mut AnswerErasure, budget: &mut S::Budget,
        mut work: Option<&mut QueryWork>, row_work: &mut OrderedRowWork,
    ) -> Result<OrderedEnd> {
        let plan = self.plan;
        let direction = if plan.reverse { ScanDirection::Reverse } else { ScanDirection::Forward };
        // Each front lies in a permitted place.
        let mut steps = Steps::new(&self.bounds, plan.reverse, self.temporal.is_some(), read_w29_step::page_lookahead(self.limit));
        while !steps.is_done() {
            let fronts = captured.fronts(&self.section, &steps.ranges(), steps.reading(), budget).await?;
            let answered = steps.answered(&fronts.iter().map(|front| front.stop.as_deref()).collect::<Vec<_>>())?;
            let reads: Vec<_> = fronts.iter().map(|front| front.held.read()).collect();
            let mut runs = Vec::with_capacity(answered.len());
            for (index, bound) in &answered {
                let read = reads.get(*index).ok_or_else(|| invalid_predicate("An ordered range has no front"))?;
                runs.push((bound, ordered_keys(read, &bound.range, direction, self.temporal).map(|key| (key, ()))));
            }
            let mut ordered = OrderedMerge::new(plan.reverse, runs)?;
            if let Some(end) = self.ordered_front(captured, &mut ordered, output, erasure, budget, work.as_deref_mut(), row_work).await? {
                return Ok(end);
            }
        }
        Ok(OrderedEnd::Exhausted)
    }

    async fn ordered_front<'a, S: RankedPageSource, I: Iterator<Item = (&'a [u8], ())>>(
        &self, captured: &S, ordered: &mut OrderedMerge<'a, I, ()>, output: &mut OrderedOutput, erasure: &mut AnswerErasure,
        budget: &mut S::Budget, mut work: Option<&mut QueryWork>, row_work: &mut OrderedRowWork,
    ) -> Result<Option<OrderedEnd>> {
        let mut examined_here: Option<Candidate<'_, ()>> = None;
        loop {
            // The merge drains every tie. A remaining head witnesses pending work, even for a hole.
            if ordered.stops_short(row_work.examined, row_work.limit) {
                if let Some(last) = examined_here { output.note_examined(last); }
                return Ok(Some(OrderedEnd::Work));
            }
            let wanted = answer_step::batch_rows(self.limit, output.rows.len(), row_work.limit - row_work.examined);
            let batch = self.ordered_batch(ordered, wanted)?;
            if batch.is_empty() { break; }
            row_work.examined += batch.len();
            let found = self.ordered_points(captured, &batch, budget).await?;
            for ((candidate, _), histories) in batch.into_iter().zip(found) {
                if !self.ordered_history(output, &candidate, histories, erasure, work.as_deref_mut(), budget)? {
                    return Ok(Some(OrderedEnd::Lookahead(self.observed_rows(Some(&candidate)))));
                }
                examined_here = Some(candidate);
            }
        }
        if let Some(last) = examined_here { output.note_examined(last); }
        Ok(None)
    }

    fn ordered_batch<'a, I: Iterator<Item = (&'a [u8], ())>>(
        &self, ordered: &mut OrderedMerge<'a, I, ()>, wanted: usize,
    ) -> Result<Vec<(Candidate<'a, ()>, Vec<u8>)>> {
        let mut batch = Vec::with_capacity(wanted);
        while page_policy::batch_has_room(batch.len(), wanted) && let Some(candidate) = ordered.next_candidate()? {
            let key = rtdb_index::derive::entry_row(candidate.key(), self.plan.arity())
                .ok_or_else(|| invalid_predicate("An ordered entry names no row"))?;
            batch.push((candidate, key));
        }
        Ok(batch)
    }

    async fn ordered_points<S: RankedPageSource>(
        &self, captured: &S, batch: &[(Candidate<'_, ()>, Vec<u8>)], budget: &mut S::Budget,
    ) -> Result<Vec<Vec<(VersionId, AdapterRow)>>> {
        let found = captured.rows(self.defined, batch.iter().map(|(_, key)| rtdb_typed_model::seek::row_point(key)).collect(), budget).await?;
        require_point_groups(batch.iter().map(|(_, key)| key.as_slice()), &found)?;
        Ok(found)
    }

    fn ordered_history(
        &self, output: &mut OrderedOutput, candidate: &Candidate<'_, ()>, mut versions: Vec<(VersionId, AdapterRow)>,
        erasure: &mut AnswerErasure, mut work: Option<&mut QueryWork>, budget: &mut impl Admission,
    ) -> Result<bool> {
        let defined = self.defined;
        if defined.def.valid_time() { order_slices(&mut versions, |(_, (row, _))| row.valid.from); }
        for (version, (row, origin)) in versions {
            // A retained key can name a row whose current ordered values have moved.
            let matches = candidate.keys().any(|key| self.plan.matches_entry(key, &row));
            if !bound_step::current_slice(matches, self.query.predicate.valid.admits(&row.valid)) { continue; }
            erasure.add_version(&self.table, version, &row.units, budget)?;
            if let Some(work) = &mut work { work.examined(1, true); }
            if self.plan.matches_candidate(&self.query.predicate, self.order, self.after, &row)
                && !self.push_ordered(output, row, origin)? { return Ok(false); }
        }
        Ok(true)
    }

    fn push_ordered(&self, output: &mut OrderedOutput, row: Row, origin: AdapterOrigin) -> Result<bool> {
        if bound_step::is_full(output.rows.len(), self.limit) { return Ok(false); }
        let next_key = Keyset::of_page(self.order, &row, self.spans_places, self.defined.def.valid_time());
        if let Some(bytes) = &mut output.page_bytes {
            let beside = rtdb_typed_model::query::checked_keyset_bytes(&next_key)
                .zip(rtdb_typed_model::query::checked_footprint_bytes(&ReadFootprint::from(&self.query.predicate)))
                .and_then(|(cursor, footprint)| cursor.checked_add(footprint));
            if !page_takes(bytes, rtdb_typed_model::query::checked_projected_hit_bytes(&row, self.project), beside)? {
                return Ok(false);
            }
        }
        output.last = Some(next_key);
        output.rows.push((self.project.apply(row), origin));
        Ok(true)
    }

    fn finish_ordered(&self, output: OrderedOutput, end: OrderedEnd) -> Result<(Answer<AdapterRow>, ReadFootprint)> {
        let OrderedOutput { rows, last, last_examined, .. } = output;
        match end {
            OrderedEnd::Exhausted => Ok((Answer::Rows { rows, resume: None }, self.observed_rows(None))),
            OrderedEnd::Lookahead(footprint) => Ok((Answer::Rows { rows, resume: last }, footprint)),
            OrderedEnd::Work => {
                let (suffix, place) = last_examined
                    .ok_or_else(|| invalid_predicate("An ordered page stopped before its first candidate"))?;
                let context = self.context.unwrap_or_else(|| self.boundary.context(self.query, &self.section));
                // A continuation also observes that at least one candidate remains after the work cap.
                let footprint = self.observed_rows(None);
                let resume = SectionCursor {
                    cut: self.boundary.cut().basis, context,
                    position: SectionPosition::Rows { suffix, place },
                };
                Ok((Answer::SectionRows { rows, resume }, footprint))
            }
        }
    }
}

impl OrderedOutput {
    fn note_examined(&mut self, last: Candidate<'_, ()>) {
        self.last_examined = Some((last.suffix.to_vec(), last.place.to_vec()));
    }
}

#[allow(clippy::too_many_arguments)]
async fn vector_page<S: RankedPageSource>(
    captured: &S, boundary: RankBoundary<'_>, defined: &Defined, query: &Query, places: &BTreeSet<Vec<u8>>,
    budget: &mut S::Budget, access: RowAccess<'_>, additions: &[&Row], work: Option<&mut QueryWork>,
    max_page_bytes: Option<u64>,
) -> Result<Answer<AdapterRow>> {
    let Shape::Vector { index: name, near, after, .. } = &query.shape else { return Err(rtdb_typed_model::query::other_shape()) };
    if page_policy::empty_replay(matches!(boundary, RankBoundary::Recorded(_)), access == RowAccess::Hidden) {
        let (_, ranking) = boundary.vector_rank(query, &defined.def, [0; 32])?;
        return ranking.with_max_page_bytes(max_page_bytes).finish_bounded(None, None, 0);
    }
    let table = defined.def.table.table_ref();
    let (places, access) = RankedAccess::scope(places.clone(), captured.visibility_column(&table), access);
    let places = &places;
    let key = section_key(&defined.def, name, captured.generation(&table)).ok_or_else(|| invalid_predicate("No vector projection"))?;
    let mut ranges: Vec<_> = places.iter().map(|place| rtdb_index::projection::vector_flat_range(place)).collect();
    ranges.sort_unstable();
    let Some(IndexKind::Vector { recall, .. }) = defined.def.index(name).map(|def| &def.kind) else {
        return Err(invalid_predicate("No vector projection"));
    };
    let mode = Nearness::resolve(*near, *recall);
    let active = active_routers(captured, boundary, &key, &table, places, access, mode, budget).await?;
    let allow_cost = table_allow_cost_alternatives(
        &defined.def,
        captured.visibility_column(&table).is_some(),
        access.rows(),
    );
    let rank_props = table_scan_properties(&defined.def, access.rows(), after.is_some());
    let rank_plan = plan_rank(RankPlanInputs {
        kind: RankKind::Vector,
        properties: &rank_props,
        allow_cost_alternatives: allow_cost,
        exact_requested: mode.requires_exact(),
        empty_places: places.is_empty(),
        has_active_router: !active.is_empty(),
        router_forced_exact: false,
    });
    let scan = VectorScan { name, key, places, access, mode, ranges, active, rank_plan };
    execute_vector(captured, boundary, defined, query, scan, budget, additions, work, max_page_bytes).await
}

struct VectorScan<'a> {
    name: &'a str,
    key: SectionKey,
    places: &'a BTreeSet<Vec<u8>>,
    access: RankedAccess<'a>,
    mode: Nearness,
    ranges: Vec<KeyRange>,
    active: BTreeMap<Vec<u8>, CommittedRouter>,
    rank_plan: rtdb_typed_model::operators::planning::PlanChoice<RankStrategy>,
}

async fn active_routers<S: RankedPageSource>(
    captured: &S, boundary: RankBoundary<'_>, key: &SectionKey, table: &TableRef, places: &BTreeSet<Vec<u8>>,
    access: RankedAccess<'_>, mode: Nearness, budget: &mut S::Budget,
) -> Result<BTreeMap<Vec<u8>, CommittedRouter>> {
    let mut active = BTreeMap::<Vec<u8>, CommittedRouter>::new();
    if page_policy::loads_routers(access.rows() == RowAccess::All, places.len(), mode.requires_exact()) {
        for router in captured.routers(budget).await? {
            let scope = &router.generation.id().scope;
            if !answer_step::router_fits(
                &scope.table == table, scope.table_generation == key.generation, scope.projection == key.identity,
                places.contains(&scope.place),
            )
                || !router.takes_over(active.get(&scope.place), boundary.cut().basis.version())
            {
                continue;
            }
            active.insert(scope.place.clone(), router);
        }
    }
    Ok(active)
}

fn flat_vector_plan(
    name: &str, rank_plan: rtdb_typed_model::operators::planning::PlanChoice<RankStrategy>, work: Option<&mut QueryWork>,
) -> rtdb_typed_model::query::VectorRoute {
    let exact_fallback = match rank_plan.plan {
        RankStrategy::VectorExact { exact_fallback } => exact_fallback,
        _ => None,
    };
    if let Some(work) = work {
        work.path(AccessPath::VectorExact, Some(name));
        work.set_plan(rank_plan.receipt);
        work.exact_fallback = exact_fallback;
    }
    exact_fallback.map_or(rtdb_typed_model::query::VectorRoute::Flat, rtdb_typed_model::query::VectorRoute::Fallback)
}

async fn execute_vector<S: RankedPageSource>(
    captured: &S, boundary: RankBoundary<'_>, defined: &Defined, query: &Query, scan: VectorScan<'_>,
    budget: &mut S::Budget, additions: &[&Row], mut work: Option<&mut QueryWork>, max_page_bytes: Option<u64>,
) -> Result<Answer<AdapterRow>> {
    let VectorScan { name, key, places, access, mode, ranges, active, rank_plan } = scan;
    if rank_plan.plan == RankStrategy::VectorApproximate {
        let flat = places.iter().filter(|place| !active.contains_key(*place)).map(Vec::as_slice).collect();
        if let Some(work) = &mut work {
            work.path(AccessPath::VectorApproximate, Some(name));
            work.set_plan(rank_plan.receipt);
        }
        let ranges_bytes = ranked_range_bytes(&ranges, max_page_bytes)?;
        let footprint = range_footprint(&query.predicate, key.clone(), ranges);
        let answer = vector_ann_answer(
            captured, boundary, defined, query, &key, flat, active.into_values().collect(), budget, additions, work,
            max_page_bytes, footprint, ranges_bytes,
        ).await?;
        return Ok(answer);
    }
    let previous_entries = work.as_ref().map(|work| work.index_entries);
    let generation = Sha256::new_with_prefix(b"rtdb.typed-vector.cursor.generation\0")
        .chain_update(joined(&key.identity, &key.generation.to_be_bytes())).finalize().into();
    let (plan, ranking) = boundary.vector_rank(query, &defined.def, generation)?;
    let mut ranking = ranking.with_max_page_bytes(max_page_bytes);
    // Without an active router at any admitted place, a scoped read keeps exact flat ranking rather than the small-population refusal.
    if bound_step::ranks_without_router(captured.vector_routing() == VectorRouting::Exact, access == RankedAccess::Unrestricted) {
        ranking = ranking.without_router();
    }
    let route = flat_vector_plan(name, rank_plan, work.as_deref_mut());
    add_vectors(query, additions, &mut ranking, work.as_deref_mut(), budget)?;
    flat_vector_scores(captured, defined, &key, &ranges, places, access, &plan, &mut ranking, query.predicate.valid, work.as_deref_mut(), budget).await?;
    let ranges_bytes = ranked_range_bytes(&ranges, max_page_bytes)?;
    let meta = vector_meta(captured, defined, query, &key, mode, access);
    let footprint = vector_footprint(query, key, ranges, mode, access);
    let answer = ranking.finish_bounded(Some(footprint), meta, ranges_bytes)?;
    report_vector(answer, route, work, previous_entries)
}

fn add_vectors(
    query: &Query, additions: &[&Row], ranking: &mut VectorRanking<'_, AdapterOrigin>, mut work: Option<&mut QueryWork>,
    budget: &mut impl Admission,
) -> Result<()> {
    for row in additions {
        if let Some(work) = &mut work && read_w29_step::counts_addition(
            query.predicate.admits_place(&row.place), query.predicate.valid.admits(&row.valid),
        ) {
            work.examined(1, false);
        }
        ranking.add(row, &AdapterOrigin::Staged, None, budget)?;
    }
    Ok(())
}

async fn flat_vector_scores<S: RankedPageSource>(
    captured: &S, defined: &Defined, key: &SectionKey, ranges: &[KeyRange], places: &BTreeSet<Vec<u8>>, access: RankedAccess<'_>,
    plan: &VectorCandidates<'_>, ranking: &mut VectorRanking<'_, AdapterOrigin>, valid: ValidSelect,
    work: Option<&mut QueryWork>, budget: &mut S::Budget,
) -> Result<()> {
    if ranges.is_empty() { return Ok(()); }
    let sought = KeyRanges::of(ranges);
    let sections = captured.sections(key, &sought, &[], budget).await?;
    let held = Sought::new(sought, sections)?;
    let mut sources = held.at(places);
    let admitted = if let RankedAccess::Versions(_) = access {
        let keys = sources.iter().flat_map(|source| plan.score(source)).map(|candidate| candidate.map(|candidate| candidate.key))
            .collect::<Result<BTreeSet<_>>>()?;
        let rows = ranked_points(captured, defined, &keys, budget).await?;
        Some(rows.into_iter().flatten().map(|(version, _)| version).collect())
    } else {
        None
    };
    if let Some(admitted) = &admitted {
        sources = sources.into_iter().map(|source| RankedSectionsAtPlace {
            place: source.place,
            sections: source.sections.with_admitted_versions(Some(admitted)),
        }).collect();
    }
    plan.retain_scoring_sources(&mut sources)?;
    let candidates = sources.iter().flat_map(|source| plan.score(source));
    score_vector_candidates(captured, defined, candidates, ranking, work, budget, valid, None).await?;
    Ok(())
}

fn vector_meta<S: RankedPageSource>(
    captured: &S, defined: &Defined, query: &Query, key: &SectionKey, mode: Nearness, access: RankedAccess<'_>,
) -> Option<RankedPageMeta> {
    let table = defined.def.table.table_ref();
    if mode.requires_exact() && read_step::ranked_meta_admitted(
        access == RankedAccess::Unrestricted,
        captured.visibility_column(&table).is_none(),
        defined.def.valid_time(),
        defined.def.expires,
        query.staged.is_empty(),
        query.predicate.has_membership(),
    ) {
        Some(RankedPageMeta {
            index_version: RankedIndexVersion {
                table_generation: key.generation,
                projection_identity: key.identity,
                router_generation: None,
            },
            text_served: None,
        })
    } else {
        None
    }
}

fn vector_footprint(
    query: &Query, key: SectionKey, ranges: Vec<KeyRange>, mode: Nearness, access: RankedAccess<'_>,
) -> ReadFootprint {
    // Explicitly exact requests and label-scoped reads never consult a learned router,
    // so router lifecycle transitions and calibrations cannot change their answer.
    // An approximate request that fell back only because no router is active yet still
    // watches routers so a subsequent activation wakes it.
    let exact_without_router = answer_step::ignores_routers(mode.requires_exact(), access.rows() == RowAccess::All);
    if exact_without_router {
        ReadFootprint { derived: Some(DerivedFootprint::exact_vector_ranges(key, ranges)), ..(&query.predicate).into() }
    } else {
        range_footprint(&query.predicate, key, ranges)
    }
}

fn report_vector(
    mut answer: Answer<AdapterRow>, route: rtdb_typed_model::query::VectorRoute,
    work: Option<&mut QueryWork>, previous_entries: Option<u64>,
) -> Result<Answer<AdapterRow>> {
    let Answer::Nearest { served, .. } = &mut answer else {
        return Err(invalid_predicate("A vector ranking answers a nearest page"));
    };
    served.route = route;
    if let Some((work, previous_entries)) = work.zip(previous_entries) {
        work.ranked_candidates = served.examined;
        work.section(bound_step::read_entries(previous_entries, work.index_entries));
    }
    Ok(answer)
}

#[allow(clippy::too_many_arguments)]
async fn vector_ann_answer<S: RankedPageSource>(
    captured: &S, boundary: RankBoundary<'_>, defined: &Defined, query: &Query, key: &SectionKey,
    flat: Vec<&[u8]>, routers: Vec<CommittedRouter>, budget: &mut S::Budget,
    additions: &[&Row], mut work: Option<&mut QueryWork>,
    max_page_bytes: Option<u64>, footprint: ReadFootprint, ranges_bytes: u64,
) -> Result<Answer<AdapterRow>> {
    let Shape::Vector { vector, .. } = &query.shape else { return Err(rtdb_typed_model::query::other_shape()) };
    let previous_entries = work.as_ref().map(|work| work.index_entries);
    let vector: Vec<_> = vector.iter().map(|component| component.0).collect();
    let mut generation = Sha256::new_with_prefix(b"rtdb.typed-vector.cursor.learned.v1\0");
    generation.update((routers.len() as u64).to_be_bytes());
    for router in &routers { generation.update(router.key.identity); }
    if !flat.is_empty() {
        generation.update(joined(&key.identity, &key.generation.to_be_bytes()));
        for place in &flat {
            generation.update((place.len() as u64).to_be_bytes());
            generation.update(place);
        }
    }
    let (plan, ranking) = boundary.vector_rank(query, &defined.def, generation.finalize().into())?;
    let mut ranking = ranking.calibrated().with_max_page_bytes(max_page_bytes);
    add_vectors(query, additions, &mut ranking, work.as_deref_mut(), budget)?;
    let probes = probe_routers(captured, boundary.cut(), &routers, &vector, &ranking, budget).await?;
    let inspected = score_unrouted(captured, defined, key, flat, &plan, &mut ranking, query.predicate.valid, work.as_deref_mut(), budget).await?;
    let omitted_bound = score_probes(captured, defined, probes, inspected, &plan, &mut ranking, query.predicate.valid, work.as_deref_mut(), budget).await?;
    let answer = ranking.finish_calibrated_bounded(omitted_bound, Some(footprint), None, ranges_bytes)?;
    report_vector(answer, rtdb_typed_model::query::VectorRoute::Router, work, previous_entries)
}

struct VectorProbes<'a, H> {
    inputs: Vec<(&'a rtdb_index::generation::RouterGenerationId, H)>,
    cells: Vec<(f64, usize, Vec<u32>, bool)>,
    calibration_remaining: usize,
    omitted_bound: Option<f64>,
    awaiting_activation_calibration: bool,
}

async fn probe_routers<'a, S: RankedPageSource>(
    captured: &S, cut: Cut, routers: &'a [CommittedRouter], vector: &[f32],
    ranking: &VectorRanking<'_, AdapterOrigin>, budget: &mut S::Budget,
) -> Result<VectorProbes<'a, S::Sections>> {
    let mut inputs = Vec::new();
    let mut cells = Vec::new();
    let mut calibration_remaining = 0;
    let mut omitted_bound: Option<f64> = None;
    let mut awaiting_activation_calibration = false;
    for (place, router) in routers.iter().enumerate() {
        let id = router.generation.id();
        let range = rtdb_index::projection::vector_generation_range(&id.scope.place, id.staged_at.0);
        let sections = captured.sections(&router.key, &KeyRanges::from(&range), routers, budget).await?;
        let calibrated = required_calibration(captured, cut, router, ranking, &mut awaiting_activation_calibration);
        let mut local = probe_cells(router, vector)?;
        // A required cell beyond the ceiling still prevents an earlier
        // recall stop. Only exact exclusion can discharge that obligation.
        calibration_remaining += answer_step::required_cells(calibrated, local.len());
        if let Some(bound) = ranking.trim_cells(&mut local) {
            omitted_bound = Some(omitted_bound.map_or(bound, |prior| prior.min(bound)));
        }
        for (index, cell) in local.into_iter().enumerate() {
            cells.push((cell.lower_bound, place, cell.path, read_w29_step::cell_is_required(index, calibrated)));
        }
        inputs.push((id, sections));
    }
    cells.sort_unstable_by(|left, right| left.0.total_cmp(&right.0).then(left.1.cmp(&right.1)).then(left.2.cmp(&right.2)));
    Ok(VectorProbes { inputs, cells, calibration_remaining, omitted_bound, awaiting_activation_calibration })
}

fn required_calibration<S: RankedPageSource>(
    captured: &S, cut: Cut, router: &CommittedRouter, ranking: &VectorRanking<'_, AdapterOrigin>,
    awaiting: &mut bool,
) -> usize {
    match &router.calibration {
        Some(calibration) => ranking.calibrated_cells(calibration, router.model.leaves()),
        None => {
            // Once the reader advances past activation, an older retained cut can
            // still establish recall without reaching into later model versions.
            let at = Some(cut.basis.version());
            *awaiting = bound_step::awaits_calibration(
                *awaiting, router.activation() == at, captured.applied_version() == at,
            );
            0
        }
    }
}

fn probe_cells(router: &CommittedRouter, vector: &[f32]) -> Result<Vec<rtdb_index::router::RouterCell>> {
    let local = router.model.probe(vector)?;
    if local.iter().any(|cell| !read_w29_step::cosine_bound(cell.lower_bound >= 0.0, cell.lower_bound <= 2.0)) {
        return Err(Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "Invalid cosine distance bound"));
    }
    Ok(local)
}

async fn score_unrouted<S: RankedPageSource>(
    captured: &S, defined: &Defined, key: &SectionKey, flat: Vec<&[u8]>, plan: &VectorCandidates<'_>,
    ranking: &mut VectorRanking<'_, AdapterOrigin>, valid: ValidSelect, mut work: Option<&mut QueryWork>, budget: &mut S::Budget,
) -> Result<VectorStatistics> {
    let mut inspected = VectorStatistics::default();
    for place in flat {
        let range = rtdb_index::projection::vector_flat_range(place);
        let sections = captured.sections(key, &KeyRanges::from(&range), &[], budget).await?;
        let source = RankedSectionsAtPlace { place, sections: sections.read() };
        let local = plan.statistics(&source)?;
        inspected = inspected.combine(local)?;
        if local.covered_candidates == 0 { continue; }
        let limit = ranking.flat_place_limit();
        score_vector_candidates(captured, defined, plan.score(&source), ranking, work.as_deref_mut(), budget, valid, Some(limit)).await?;
    }
    Ok(inspected)
}

async fn score_probes<S: RankedPageSource>(
    captured: &S, defined: &Defined, probes: VectorProbes<'_, S::Sections>, mut inspected: VectorStatistics,
    plan: &VectorCandidates<'_>, ranking: &mut VectorRanking<'_, AdapterOrigin>, valid: ValidSelect,
    mut work: Option<&mut QueryWork>, budget: &mut S::Budget,
) -> Result<Option<f64>> {
    let VectorProbes { inputs, cells, mut calibration_remaining, mut omitted_bound, awaiting_activation_calibration } = probes;
    for (bound, place, path, required) in cells {
        // Every retained bound precedes all excluded cells across all places.
        if bound_step::may_end_ranking(calibration_remaining, ranking.passed_small_population_bound()) && ranking.certifies_page(bound) {
            omitted_bound = Some(bound);
            break;
        }
        calibration_remaining = answer_step::cells_left(calibration_remaining, required);
        let (id, sections) = inputs.get(place).ok_or_else(|| invalid_predicate("A vector cell names no router"))?;
        let source = RankedSectionsAtPlace { place: &id.scope.place, sections: sections.read() };
        let candidates = plan.score_cell(&source, id.staged_at.0, &path, &mut inspected);
        score_vector_candidates(captured, defined, candidates, ranking, work.as_deref_mut(), budget, valid, None).await?;
    }
    if read_w29_step::refuses_uncalibrated(awaiting_activation_calibration, ranking.passed_small_population_bound()) {
        return Err(Anomaly::from_code(rtdb_index::errors::VECTOR_UNCALIBRATED, "The router's activation cut is awaiting its first calibration"));
    }
    Ok(omitted_bound)
}

/// A missing lookup is not evidence that the point had no visible version.
fn require_point_groups<'a>(
    keys: impl ExactSizeIterator<Item = &'a [u8]>, groups: &[Vec<(VersionId, AdapterRow)>],
) -> Result<()> {
    if keys.len() != groups.len() || keys.zip(groups).any(|(key, group)| {
        group.iter().any(|(_, (row, _))| row.key().as_slice() != key)
    }) {
        return Err(Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "Index histories do not match the requested points"));
    }
    Ok(())
}

async fn ranked_points<S: RankedPageSource>(
    captured: &S, defined: &Defined, keys: &BTreeSet<Vec<u8>>, budget: &mut S::Budget,
) -> Result<Vec<Vec<(VersionId, AdapterRow)>>> {
    let groups = captured.rows(defined, keys.iter().map(|key| rtdb_typed_model::seek::row_point(key)).collect(), budget).await?;
    require_point_groups(keys.iter().map(Vec::as_slice), &groups)?;
    Ok(groups)
}

async fn score_vector_candidates<S: RankedPageSource>(
    captured: &S, defined: &Defined, mut candidates: impl Iterator<Item = Result<VectorCandidate>>,
    ranking: &mut VectorRanking<'_, AdapterOrigin>, mut work: Option<&mut QueryWork>, budget: &mut S::Budget,
    valid: ValidSelect, flat_limit: Option<u64>,
) -> Result<()> {
    loop {
        let batch = candidates.by_ref().take(32).collect::<Result<Vec<_>>>()?;
        if batch.is_empty() { break; }
        let mut points = BTreeMap::<_, BTreeSet<_>>::new();
        for candidate in batch {
            let slice = defined.def.valid_time().then_some(candidate.slice);
            points.entry(candidate.key).or_default().insert((candidate.version, slice));
        }
        let found = captured.rows(defined, points.keys().map(|key| rtdb_typed_model::seek::row_point(key)).collect(), budget).await?;
        require_point_groups(points.keys().map(Vec::as_slice), &found)?;
        for (versions, group) in points.into_values().zip(found) {
            rank_nominated(defined, versions, group, ranking, work.as_deref_mut(), budget, valid)?;
        }
        if let Some(limit) = flat_limit { ranking.require_flat_place_limit(limit)?; }
    }
    Ok(())
}

/// Ranks the `versions` of one key that were nominated, each at most once, from the `group` that the reader sees of it.
fn rank_nominated(
    defined: &Defined, mut versions: BTreeSet<(VersionId, Option<rtdb_index::section::ValidSlice>)>,
    group: Vec<(VersionId, AdapterRow)>, ranking: &mut VectorRanking<'_, AdapterOrigin>, mut work: Option<&mut QueryWork>,
    budget: &mut impl Admission, valid: ValidSelect,
) -> Result<()> {
    for (version, (row, origin)) in group {
        if versions.remove(&(version, visible_rank_slice(defined, &row))) {
            if let Some(work) = &mut work && valid.admits(&row.valid) { work.examined(1, true); }
            ranking.add(&row, &origin, Some(origin.rank_position(version.ordinal)), budget)?;
        }
    }
    Ok(())
}

/// The stored vector column a vector projection of `def` ranks.
fn vector_column(def: &TableDef, index: &str) -> Option<String> {
    match def.index(index).map(|index| &index.kind) {
        Some(IndexKind::Vector { column, .. }) => Some(column.clone()),
        _ => None,
    }
}

/// Replay the original logical cursor against the assigned clock and the predecessor's signed rank sources.
pub(crate) async fn replay_ranked<S: RankedPageSource>(
    source: &S, cut: Cut, defined: &Defined, query: &Query, places: &BTreeSet<Vec<u8>>, budget: &mut S::Budget, access: RowAccess<'_>,
) -> Result<Answer<AdapterRow>> {
    let visibility = source.visibility_column(&defined.def.table.table_ref());
    let additions: Vec<_> = admitted_staged_rows(&query.staged, cut.system_time, access, visibility).collect();
    let boundary = RankBoundary::Recorded(cut);
    match &query.shape {
        Shape::Text { .. } => text_page(source, boundary, defined, query, places, budget, access, &additions, None, None).await,
        Shape::Vector { .. } => vector_page(source, boundary, defined, query, places, budget, access, &additions, None, None).await,
        Shape::Fuse { .. } if query.shares_fuse_selection() => {
            replay_fusion(source, cut, defined, query, places, budget, (access, visibility)).await
        }
        _ => Err(invalid_predicate("The observation does not name a signed ranked read")),
    }
}

async fn replay_fusion<S: RankedPageSource>(
    source: &S, cut: Cut, defined: &Defined, query: &Query, places: &BTreeSet<Vec<u8>>, budget: &mut S::Budget,
    (access, visibility): (RowAccess<'_>, Option<&str>),
) -> Result<Answer<AdapterRow>> {
    let boundary = RankBoundary::Recorded(cut);
    let mut answers = Vec::new();
    for component in query.fuse_queries().ok_or_else(rtdb_typed_model::query::other_shape)? {
        let staged: Vec<_> = admitted_staged_rows(&component.staged, cut.system_time, access, visibility).collect();
        answers.push(match component.shape {
            Shape::Text { .. } => text_page(source, boundary, defined, &component, places, budget, access, &staged, None, None).await?,
            Shape::Spatial { .. } => spatial_answer(source, boundary, defined, &component, places, budget, access, &staged, None, None).await?,
            Shape::Vector { .. } => vector_page(source, boundary, defined, &component, places, budget, access, &staged, None, None).await?,
            _ => return Err(rtdb_typed_model::query::other_shape()),
        });
    }
    query.fuse_rank_bounded(cut, None, |table: &TableName, index: &str| {
        (*table == defined.def.table).then(|| vector_column(&defined.def, index)).flatten()
    }, &answers, None, |_, name| defined.def.column(name).is_some_and(|field| field.nullable), budget)
}

#[derive(Clone, Copy)]
enum RankBoundary<'a> {
    Captured(&'a SectionPageCut),
    Recorded(Cut),
}

impl RankBoundary<'_> {
    fn recorded_cut(self) -> Option<Cut> {
        match self { Self::Captured(_) => None, Self::Recorded(cut) => Some(cut) }
    }

    fn cut(self) -> Cut {
        match self { Self::Captured(at) => at.cut, Self::Recorded(cut) => cut }
    }

    fn vector_rank<'q>(self, query: &'q Query, def: &'q TableDef, generation: [u8; 32]) -> Result<(VectorCandidates<'q>, VectorRanking<'q, AdapterOrigin>)> {
        match self {
            Self::Captured(at) => query.vector_rank(def, at.cut, at.ranked_generation(generation)),
            Self::Recorded(cut) => query.vector_replay_rank(def, cut),
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn text_page<S: RankedPageSource>(
    captured: &S, boundary: RankBoundary<'_>, defined: &Defined, query: &Query, places: &BTreeSet<Vec<u8>>,
    budget: &mut S::Budget, access: RowAccess<'_>, additions: &[&Row], mut work: Option<&mut QueryWork>,
    max_page_bytes: Option<u64>,
) -> Result<Answer<AdapterRow>> {
    let cut = boundary.cut();
    if page_policy::empty_replay(matches!(boundary, RankBoundary::Recorded(_)), access == RowAccess::Hidden) {
        return Ok(Answer::Ranked(
            query.text_replay_window(cut.basis)?
                .with_max_page_bytes(max_page_bytes)
                .finish_bounded(None, None, None, 0)?,
        ));
    }
    let Shape::Text { index: name, query: terms, .. } = &query.shape else { return Err(rtdb_typed_model::query::other_shape()) };
    if let Some(work) = &mut work { report_text_plan(captured, defined, name, places, access, work); }
    let Some(IndexKind::Text { analyzer, column, filter_fields }) = defined.def.index(name).map(|index| &index.kind) else {
        return Err(invalid_predicate("No text projection"));
    };
    let (valid, live_at, additions) = text_times(defined, query, cut, additions);
    let text = TextRead::new(*analyzer, terms, &valid, live_at.0)?
        .with_filter(filter_fields, query.predicate.row_filter());
    let table = defined.def.table.table_ref();
    let (places, ranked) = RankedAccess::scope(places.clone(), captured.visibility_column(&table), access);
    let unrestricted = ranked == RankedAccess::Unrestricted;
    let (places, access) = (&places, ranked.rows());
    let key = section_key(&defined.def, name, captured.generation(&table)).ok_or_else(|| invalid_predicate("No text projection"))?;
    let scan = TextScan { defined, query, column, valid, live_at, access, unrestricted, key };
    read_text(captured, boundary, &scan, places, text, &additions, work, budget, max_page_bytes).await
}

fn text_times<'r>(
    defined: &Defined, query: &Query, cut: Cut, additions: &[&'r Row],
) -> (ValidSelect, Timestamp, Vec<&'r Row>) {
    // Non-temporal rows use physical from-commit slices even though the typed selector is All.
    let valid = if defined.def.valid_time() { query.predicate.valid } else { ValidSelect::At(cut.system_time.0) };
    // A reader that requires rows alive at a later instant than the cut ranks them against the corpus alive then.
    let live_at = query.predicate.expiry_instant(cut.system_time);
    let additions: Vec<_> = additions.iter().copied().filter(|row| row.live_at(live_at.0)).collect();
    (valid, live_at, additions)
}

fn report_text_plan<S: RankedPageSource>(
    captured: &S, defined: &Defined, name: &str, places: &BTreeSet<Vec<u8>>, access: RowAccess<'_>, work: &mut QueryWork,
) {
    let allow_cost = table_allow_cost_alternatives(
        &defined.def,
        captured.visibility_column(&defined.def.table.table_ref()).is_some(),
        access,
    );
    let props = table_scan_properties(&defined.def, access, false);
    let rank_plan = plan_rank(RankPlanInputs {
        kind: RankKind::TextBm25,
        properties: &props,
        allow_cost_alternatives: allow_cost,
        exact_requested: true,
        empty_places: places.is_empty(),
        has_active_router: false,
        router_forced_exact: false,
    });
    work.path(AccessPath::Text, Some(name));
    work.set_plan(rank_plan.receipt);
}

struct TextScan<'a> {
    defined: &'a Defined,
    query: &'a Query,
    column: &'a str,
    valid: ValidSelect,
    live_at: Timestamp,
    access: RowAccess<'a>,
    unrestricted: bool,
    key: SectionKey,
}

struct TextEvidence {
    epochs: Option<epochs::TextEpochs>,
    partition_limit: bool,
    may_be_sampled: bool,
    mode: TextCorpusMode,
}

async fn read_text<S: RankedPageSource>(
    captured: &S, boundary: RankBoundary<'_>, scan: &TextScan<'_>, places: &BTreeSet<Vec<u8>>, mut text: TextRead<'_>,
    additions: &[&Row], work: Option<&mut QueryWork>, budget: &mut S::Budget, max_page_bytes: Option<u64>,
) -> Result<Answer<AdapterRow>> {
    let (query, column, access) = (scan.query, scan.column, scan.access);
    let ranges = text.ranges(places);
    let corpus_error = |error| rtdb_text_epochs::text_corpus_admission_error(access, error);
    let sought = ranges.sought();
    let held = if sought.is_empty() { None } else {
        let sections = captured.sections(&scan.key, &sought, &[], budget).await.map_err(corpus_error)?;
        Some(Sought::new(sought, sections)?)
    };
    let mut sources = held.as_ref().map_or_else(Vec::new, |held| held.at(places));
    let admitted = text_versions(captured, scan, &text, &sources, budget).await?;
    if let Some(admitted) = &admitted {
        sources = sources.into_iter().map(|source| RankedSectionsAtPlace {
            place: source.place,
            sections: source.sections.with_admitted_versions(Some(admitted)),
        }).collect();
    }
    text.expand(sources.iter(), &query.staged, additions.iter().copied(), column, |bytes| budget.charge(bytes)).map_err(corpus_error)?;
    // The opening envelope includes the dictionary. Exact posting ranges
    // must follow the expanded scorer's term order, including literal ties.
    let ranges = if text.has_patterns() { text.ranges(places) } else { ranges };
    let (evidence, corpus) = text_corpus(captured, scan, &text, &sources, additions, budget).await?;
    let scored = score_text(scan, &text, &sources, corpus, work)?;
    let (mut window, mut ranked) = rank_text(boundary, scan, scored, max_page_bytes)?;
    hydrate_text(captured, scan, &text, &mut ranked, &mut window, budget).await?;
    finish_text(captured, scan, &text, ranked, window, ranges, evidence, max_page_bytes)
}

async fn text_versions<S: RankedPageSource>(
    captured: &S, scan: &TextScan<'_>, text: &TextRead<'_>, sources: &[RankedSectionsAtPlace<'_>], budget: &mut S::Budget,
) -> Result<Option<BTreeSet<VersionId>>> {
    let (defined, access) = (scan.defined, scan.access);
    let corpus_error = |error| rtdb_text_epochs::text_corpus_admission_error(access, error);
    if matches!(access, RowAccess::Labels(_)) {
        let mut documents = BTreeSet::new();
        for source in sources {
            text.collect_document_rows(source, &mut documents, |bytes| budget.charge(bytes)).map_err(corpus_error)?;
        }
        let rows = ranked_points(captured, defined, &documents, budget).await.map_err(corpus_error)?;
        let mut versions = BTreeSet::new();
        for (version, _) in rows.into_iter().flatten() {
            budget.charge(96).map_err(corpus_error)?;
            versions.insert(version);
        }
        Ok(Some(versions))
    } else {
        Ok(None)
    }
}

fn published_text<'a, S: RankedPageSource>(
    captured: &S, scan: &TextScan<'_>, sources: &[RankedSectionsAtPlace<'a>], terms: &[&[u8]], may_be_sampled: bool,
) -> std::result::Result<Option<Vec<(&'a [u8], PublishedStatistics)>>, PartitionLimit> {
    let (access, valid, live_at, key) = (scan.access, scan.valid, scan.live_at, &scan.key);
    if may_be_sampled && read_w29_step::reads_epochs(
        terms.is_empty(), valid.section_window().from, valid.section_window().to,
    ) {
        epochs::admit(access, sources.iter().map(|source| source.place), |place, access, remaining| {
            captured.text_statistics(key, place, terms, access, live_at, remaining)
        })
    } else {
        Ok(None)
    }
}

async fn text_corpus<'r, S: RankedPageSource>(
    captured: &S, scan: &TextScan<'_>, text: &TextRead<'_>, sources: &[RankedSectionsAtPlace<'_>],
    additions: &[&'r Row], budget: &mut S::Budget,
) -> Result<(TextEvidence, crate::text::TextCorpus<'r>)> {
    let (access, query, defined) = (scan.access, scan.query, scan.defined);
    let (key, column) = (&scan.key, scan.column);
    let terms: Vec<_> = text.scoring_terms().collect();
    // A hidden write can make an epoch available at a previously empty place.
    let may_be_sampled = page_policy::samples_text(access == RowAccess::All, !query.staged.is_empty(), defined.def.valid_time());
    let published = published_text(captured, scan, sources, &terms, may_be_sampled);
    let text_statistics_partition_limit = published.is_err();
    let used_published_epochs = matches!(published, Ok(Some(_)));
    let (epochs, corpus) = match published {
        Ok(Some(published)) => {
            let mut epochs = BTreeMap::new();
            let mut local = Vec::new();
            for ((place, published), source) in published.into_iter().zip(sources) {
                let keys = text.mixed_statistics_rows(source, &published)?;
                let labels = text_labels(captured, defined, &keys, budget).await?;
                epochs.insert((key.clone(), place.to_vec()), published.epochs.clone());
                local.push(text.complete_statistics(source, published, &labels)?);
            }
            let corpus = text.combine_statistics(local, additions.iter().copied(), column);
            (Some(epochs), corpus)
        }
        Ok(None) | Err(PartitionLimit) => {
            let local = sources.iter().map(|source| text.statistics(source, &query.staged));
            let epochs = terms.is_empty().then(BTreeMap::new);
            (epochs, text.combine_statistics(local, additions.iter().copied(), column))
        }
    };
    let mode = if used_published_epochs { TextCorpusMode::PublishedEpoch } else { TextCorpusMode::Exact };
    Ok((TextEvidence { epochs, partition_limit: text_statistics_partition_limit, may_be_sampled, mode }, corpus))
}

async fn text_labels<S: RankedPageSource>(
    captured: &S, defined: &Defined, keys: &BTreeSet<Vec<u8>>, budget: &mut S::Budget,
) -> Result<BTreeMap<VersionId, epochs::TextLabel>> {
    let mut labels = BTreeMap::new();
    if !keys.is_empty() {
        let column = captured.visibility_column(&defined.def.table.table_ref()).ok_or_else(|| {
            Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "A mixed text corpus has no visibility declaration")
        })?;
        let found = ranked_points(captured, defined, keys, budget).await?;
        for (version, row) in found.into_iter().flatten() {
            let label = match row.0.columns.get(column) {
                Some(rtdb_typed_model::model::Value::Binary(bytes)) if !bytes.is_empty() =>
                    Some(captured.text_statistics_label(bytes)?),
                _ => None,
            };
            labels.insert(version, label);
        }
    }
    Ok(labels)
}

fn score_text<'r>(
    scan: &TextScan<'_>, text: &TextRead<'_>, sources: &[RankedSectionsAtPlace<'_>], corpus: crate::text::TextCorpus<'r>,
    mut work: Option<&mut QueryWork>,
) -> Result<crate::text::ScoredText<'r>> {
    let query = scan.query;
    let mut hits = Vec::new();
    for (partition, source) in sources.iter().enumerate() {
        let scored = text.score(source, &corpus, &query.staged, partition)?;
        if let Some(work) = &mut work {
            work.examined(scored.len() as u64, true);
            work.section(!scored.is_empty());
        }
        hits.extend(scored);
    }
    let stored_hits = work.as_ref().map(|_| hits.len());
    let scored = text.finish(corpus, hits);
    if scored.candidates().iter().any(|hit| !read_w29_step::text_score(hit.score.0.is_finite(), hit.score.0 >= 0.0)) {
        return Err(Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "Invalid BM25 score"));
    }
    if let Some((work, stored_hits)) = work.as_deref_mut().zip(stored_hits) {
        work.ranked_candidates = scored.candidates().len() as u64;
        work.examined(scored.candidates().len().saturating_sub(stored_hits) as u64, false);
    }
    Ok(scored)
}

fn rank_text<'q, 'r>(
    boundary: RankBoundary<'_>, scan: &TextScan<'q>, scored: crate::text::ScoredText<'r>, max_page_bytes: Option<u64>,
) -> Result<(RankedWindow<'q, AdapterOrigin>, crate::text::RankedText<'r>)> {
    let (key, query, defined, valid) = (&scan.key, scan.query, scan.defined, scan.valid);
    let mut generation = Sha256::new_with_prefix(b"rtdb.typed-text.cursor.generation\0");
    generation.update(joined(&key.identity, &key.generation.to_be_bytes()));
    let window = match boundary {
        RankBoundary::Captured(at) => query.text_window(at.cut, at.ranked_generation(generation.finalize().into()),
            scored.ranking_digest(read_w29_step::ranks_slices(defined.def.valid_time(), matches!(valid, ValidSelect::At(_)))))?,
        RankBoundary::Recorded(cut) => query.text_replay_window(cut.basis)?,
    }.with_max_page_bytes(max_page_bytes);
    let ranked = scored.rank(window.text_after());
    Ok((window, ranked))
}

async fn hydrate_text<S: RankedPageSource>(
    captured: &S, scan: &TextScan<'_>, text: &TextRead<'_>, ranked: &mut crate::text::RankedText<'_>,
    window: &mut RankedWindow<'_, AdapterOrigin>, budget: &mut S::Budget,
) -> Result<()> {
    let (query, defined) = (scan.query, scan.defined);
    // Order only the hits before the continuation and, chunk by chunk, those the page reaches.
    let tests = rtdb_typed_model::filter::SpatialTests::new(&query.predicate).map_err(invalid_predicate)?;
    loop {
        let candidates = ranked.next_chunk(window);
        if candidates.is_empty() { break; }
        let (head, tail) = candidates.split_at(window.first_batch_len(candidates.len(), defined.def.valid_time()));
        for batch in [head, tail] {
            if batch.is_empty() { break; }
            let candidates = text_candidates(defined, batch, window);
            let mut passing = text_rows(captured, scan, text, &tests, &candidates, budget).await?;
            push_text_hits(defined, &tests, window, candidates, &mut passing, budget)?;
        }
    }
    Ok(())
}

fn text_candidates<'a, 'r>(
    defined: &Defined, batch: &'a [crate::text::Hit<'r>], window: &RankedWindow<'_, AdapterOrigin>,
) -> Vec<&'a crate::text::Hit<'r>> {
    batch.iter()
        .filter(|hit| {
            // Untimed postings carry physical commit slices, not logical row starts.
            let start = match hit.document {
                Document::Stored { slice, .. } => defined.def.valid_time().then_some(slice.from),
                Document::Staged(row) => Some(row.valid.from),
            };
            window.may_include_text(hit.score, &hit.id, &hit.place, start)
        }).collect()
}

type TextRows = BTreeMap<(usize, VersionId, Option<rtdb_index::section::ValidSlice>), Vec<AdapterRow>>;

async fn text_rows<S: RankedPageSource>(
    captured: &S, scan: &TextScan<'_>, text: &TextRead<'_>, tests: &rtdb_typed_model::filter::SpatialTests<'_>,
    candidates: &[&crate::text::Hit<'_>], budget: &mut S::Budget,
) -> Result<TextRows> {
    let (defined, column) = (scan.defined, scan.column);
    let mut keys = BTreeMap::<_, BTreeSet<_>>::new();
    for hit in candidates {
        if let Document::Stored { partition, .. } = hit.document {
            keys.entry(partition).or_default().insert(row_key(&hit.place, &hit.id));
        }
    }
    let mut passing = BTreeMap::<_, Vec<_>>::new();
    for (partition, keys) in keys {
        let found = ranked_points(captured, defined, &keys, budget).await?;
        for (version, row) in found.into_iter().flatten() {
            if text.matches_row(&row.0, column) && tests.check(&row.0)? {
                passing.entry((partition, version, visible_rank_slice(defined, &row.0))).or_default().push(row);
            }
        }
    }
    Ok(passing)
}

fn push_text_hits(
    defined: &Defined, tests: &rtdb_typed_model::filter::SpatialTests<'_>, window: &mut RankedWindow<'_, AdapterOrigin>,
    candidates: Vec<&crate::text::Hit<'_>>, passing: &mut TextRows, budget: &mut impl Admission,
) -> Result<()> {
    for hit in candidates {
        match hit.document {
            Document::Stored { partition, version, slice } => {
                for (row, origin) in passing.remove(&(partition, version, defined.def.valid_time().then_some(slice))).into_iter().flatten() {
                    if page_policy::wrong_posting(row.id == hit.id, row.place == hit.place) {
                        return Err(Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "A text posting resolved to another point"));
                    }
                    window.add_version(&row, &origin, hit.score, origin.rank_position(version.ordinal), budget)?;
                }
            }
            Document::Staged(row) if tests.check(row)? => window.add(row, &AdapterOrigin::Staged, hit.score, budget)?,
            Document::Staged(_) => {}
        }
    }
    Ok(())
}

fn text_meta<S: RankedPageSource>(
    captured: &S, scan: &TextScan<'_>, text: &TextRead<'_>, ranked: &crate::text::RankedText<'_>, mode: TextCorpusMode,
) -> Option<RankedPageMeta> {
    let (defined, query, access, unrestricted) = (scan.defined, scan.query, scan.access, scan.unrestricted);
    let key = &scan.key;
    let table = defined.def.table.table_ref();
    if read_step::text_meta_admitted(
        read_step::ranked_meta_admitted(
            unrestricted,
            captured.visibility_column(&table).is_none(),
            defined.def.valid_time(),
            defined.def.expires,
            query.staged.is_empty(),
            query.predicate.has_membership(),
        ),
        access == RowAccess::All,
        text.has_patterns(),
    ) {
        Some(RankedPageMeta {
            index_version: RankedIndexVersion {
                table_generation: key.generation,
                projection_identity: key.identity,
                router_generation: None,
            },
            text_served: Some(TextServed {
                statistics: ranked.statistics().clone(),
                mode,
            }),
        })
    } else {
        None
    }
}

fn finish_text<S: RankedPageSource>(
    captured: &S, scan: &TextScan<'_>, text: &TextRead<'_>, ranked: crate::text::RankedText<'_>,
    window: RankedWindow<'_, AdapterOrigin>, ranges: crate::text::TextRanges<'_>, evidence: TextEvidence, max_page_bytes: Option<u64>,
) -> Result<Answer<AdapterRow>> {
    let TextEvidence { epochs, partition_limit, may_be_sampled, mode } = evidence;
    let meta = text_meta(captured, scan, text, &ranked, mode);
    let epoch_side_bytes = answer_step::statistics_bytes(epochs.as_ref().map(BTreeMap::len))
        .ok_or_else(|| rtdb_typed_model::errors::read_page_bytes_exceeded(max_page_bytes.unwrap_or(u64::MAX)))?;
    let mut footprint = ReadFootprint::from(&scan.query.predicate);
    footprint.text_statistics_partition_limit = partition_limit;
    footprint.text_scores_may_be_sampled = may_be_sampled;
    let derived = ranked.footprint(std::iter::once((&scan.key, ranges)), epochs);
    footprint.derived = Some(derived);
    let page = window.finish_bounded(None, Some(footprint), meta, epoch_side_bytes)?;
    Ok(Answer::Ranked(page))
}

fn visible_rank_slice(defined: &Defined, row: &Row) -> Option<rtdb_index::section::ValidSlice> {
    defined.def.valid_time().then(|| ValidSelect::Overlaps(row.valid).section_window())
}

/// The earlier of two instants at which a total has to be read again.
fn sooner(one: Option<Timestamp>, other: Option<Timestamp>) -> Option<Timestamp> {
    select_step::sooner(one.map(|at| at.0), other.map(|at| at.0)).map(Timestamp)
}

fn report_total_plan(
    defined: &Defined, name: &str, access: RowAccess<'_>, label_column: Option<&str>, work: &mut QueryWork,
) {
    let access_predicate = table_admission(&defined.def, access);
    let allow_cost = table_allow_cost_alternatives(&defined.def, label_column.is_some(), access);
    work.path(AccessPath::Total, Some(name));
    work.set_plan(
        PlanReceipt::new(
            PlanDomain::Group,
            PhysicalStrategy::GroupIndexOnly,
            SelectionBasis::DeclarativePreference,
        )
        .sanitize_for_scope(&access_predicate, allow_cost),
    );
}

fn total_label<'a>(
    defined: &Defined, label_column: Option<&str>, group_by: &[String], group: &'a [TypedValue],
) -> Result<Option<Option<&'a [u8]>>> {
    Ok(label_column.filter(|name| defined.def.column(name).is_some_and(|column| column.has_stored_label_key()))
        .and_then(|name| group_by.iter().position(|field| field == name))
        .map(|index| group.get(index).ok_or_else(|| invalid_predicate("The group values do not fit the total projection")))
        .transpose()?
        .map(|value| match value {
            TypedValue::Binary(bytes) | TypedValue::Id(bytes) => Some(bytes.as_slice()),
            _ => None,
        }))
}

fn include_kept_places<S: SectionSource>(
    captured: &S, key: &SectionKey, basis: &TotalBasis<'_>, places: &mut BTreeSet<Vec<u8>>, budget: &mut S::Budget,
) -> Result<()> {
    for place in captured.kept_erased_places(key).filter(|place| basis.carries_at(place)) {
        if !places.contains(place) {
            budget.charge((std::mem::size_of::<Vec<u8>>() + place.len()) as u64)?;
            places.insert(place.to_vec());
        }
    }
    Ok(())
}

fn kept_total<S: SectionSource>(
    captured: &S, key: &SectionKey, basis: &TotalBasis<'_>, frame: TotalFrame,
    places: &mut BTreeSet<Vec<u8>>, budget: &mut S::Budget,
) -> Result<(u64, Option<Timestamp>)> {
    let window = basis.window();
    let mut kept = 0u64;
    let mut recheck_at = None;
    if basis.carry == Carry::Count {
        include_kept_places(captured, key, basis, places, budget)?;
        for place in places.iter().filter(|place| basis.carries_at(place)) {
            let carry = captured.kept_erased_total(key, place, Timestamp(window.to))?;
            kept = rtdb_index::total::add_kept(kept, carry.count)?;
            if let Some(next) = read_w31_step::moving_boundary(frame.moving_valid_time, carry.next_admission) {
                let boundary = rtdb_index::section::clock_at_valid_boundary(frame.live_at.0, window.from, next.0).map(Timestamp);
                recheck_at = sooner(recheck_at, boundary);
            }
        }
    }
    Ok((kept, recheck_at))
}

struct TotalInputs {
    ranges: Vec<KeyRange>,
    grouped: rtdb_index::section::WideSummary,
    kept: u64,
    recheck_at: Option<Timestamp>,
}

fn total_inputs<S: SectionSource>(
    captured: &S, key: &SectionKey, basis: &TotalBasis<'_>, frame: TotalFrame,
    mut places: BTreeSet<Vec<u8>>, group: &[TypedValue], sums: &[String], admitted: Option<bool>, budget: &mut S::Budget,
) -> Result<TotalInputs> {
    let window = basis.window();
    let (kept, mut recheck_at) = kept_total(captured, key, basis, frame, &mut places, budget)?;
    let mut ranges = Vec::new();
    let mut grouped = rtdb_index::section::WideSummary::zero(sums.len());
    if read_w31_step::reads_group(admitted) {
        for place in places.into_iter().filter(|place| basis.reaches(place)) {
            let range = rtdb_typed_model::index_projection::total_group_range(&place, group).ok_or_else(|| invalid_predicate("A total group value is not orderable"))?;
            if page_policy::reads_group_carry(basis.carry == Carry::Groups, basis.carries_at(&place)) {
                let (carry, boundary) = captured.grouped_carries(key, &range.0, Timestamp(window.to), sums.len())?;
                grouped = grouped.add_expiry(&carry)?;
                if let Some(next) = read_w31_step::moving_boundary(frame.moving_valid_time, boundary) {
                    let next = rtdb_index::section::clock_at_valid_boundary(frame.live_at.0, window.from, next.0).map(Timestamp);
                    recheck_at = sooner(recheck_at, next);
                }
            }
            budget.charge(held_range_bytes(&range))?;
            ranges.push(range);
        }
        ranges.sort_unstable();
    }
    Ok(TotalInputs { ranges, grouped, kept, recheck_at })
}

async fn total_versions<S: SectionSource>(
    captured: &S, defined: &Defined, basis: &TotalBasis<'_>, frame: TotalFrame, reads: &[IndexRead<'_>],
    ranges: &[KeyRange], arity: usize, budget: &mut S::Budget,
) -> Result<BTreeSet<VersionId>> {
    let mut rows = BTreeSet::new();
    let valid = read_w31_step::total_span(frame.moving_valid_time, basis.valid, ValidSelect::All);
    for read in reads {
        rows.extend(rtdb_index::total::group_rows(read, ranges, valid.section_window(), frame.live_at.0, arity)?);
    }
    admitted_versions(captured, defined, rows, RowTime::At(frame.live_at), budget).await
}

// Each owner's wide partial, combined exactly; the overflow policy acts once, on the combination (SHARD-v2 R35).
fn total_partials<'a>(
    reads: Vec<IndexRead<'a>>, ranges: &[KeyRange], frame: TotalFrame, window: rtdb_index::section::ValidSlice,
    sums: &[String], admitted: Option<&'a BTreeSet<VersionId>>, recheck_at: &mut Option<Timestamp>, mut work: Option<&mut QueryWork>,
) -> (Vec<rtdb_index::section::WideSummary>, rtdb_index::section::ContributorDigest) {
    let mut contributors = rtdb_index::section::ContributorDigest::default();
    let partials: Vec<_> = reads.into_iter().map(|read| {
        let read = read.with_admitted_versions(admitted);
        let next = ranges.iter().filter_map(|range| read.total_boundary(range, window, frame.live_at.0, frame.moving_valid_time))
            .min().map(Timestamp);
        *recheck_at = sooner(*recheck_at, next);
        let (partial, selected) = rtdb_index::total::partial_with_contributors(&read, ranges, window, frame.live_at.0, sums.len());
        contributors = contributors.combine(selected);
        if let Some(work) = &mut work { work.section(partial.rows > 0); }
        partial
    }).collect();
    (partials, contributors)
}

async fn total_answer<S: SectionSource>(
    captured: &S, frame: TotalFrame, defined: &Defined, predicate: &rtdb_typed_model::filter::Predicate,
    name: &str, group: &[TypedValue], members: &BTreeSet<Vec<u8>>, budget: &mut S::Budget,
    access: RowAccess<'_>, label_column: Option<&str>, mut work: Option<&mut QueryWork>,
) -> Result<(Answer<AdapterRow>, ReadFootprint)> {
    if let Some(work) = &mut work { report_total_plan(defined, name, access, label_column, work); }
    let Some(kind @ IndexKind::Total { group_by, sums, overflow, .. }) = defined.def.index(name).map(|index| &index.kind) else {
        return Err(invalid_predicate("No total projection"));
    };
    let grouped_label = total_label(defined, label_column, group_by, group)?;
    let table = defined.def.table.table_ref();
    let key = section_key(&defined.def, name, captured.generation(&table)).ok_or_else(|| invalid_predicate("No total projection"))?;
    let places = section_places(predicate, members);
    let members = predicate.has_membership().then_some(members);
    let basis = TotalBasis::new(kind, predicate, members, Some(frame), frame.live_at, access, label_column)
        .ok_or_else(|| invalid_predicate("No total projection"))?;
    let inputs = total_inputs(captured, &key, &basis, frame, places, group, sums, grouped_label.map(|label| access.admits(label)), budget)?;
    let filter = bound_step::filters_versions(basis.folds_expiry(), matches!(access, RowAccess::Labels(_)), grouped_label.is_some());
    read_total(captured, defined, predicate, frame, &basis, key, inputs, group.len(), sums, overflow, access, filter, budget, work).await
}

async fn read_total<S: SectionSource>(
    captured: &S, defined: &Defined, predicate: &Predicate, frame: TotalFrame, basis: &TotalBasis<'_>, key: SectionKey,
    inputs: TotalInputs, arity: usize, sums: &[String], overflow: &rtdb_index::total::Overflow, access: RowAccess<'_>,
    filter: bool, budget: &mut S::Budget, mut work: Option<&mut QueryWork>,
) -> Result<(Answer<AdapterRow>, ReadFootprint)> {
    let TotalInputs { ranges, grouped, kept, mut recheck_at } = inputs;
    let footprint = |key, ranges, recheck_at, summary, contributors: rtdb_index::section::ContributorDigest| ReadFootprint {
        derived: Some(DerivedFootprint::summary(key, ranges, summary).with_total_time(TotalTime { frame, recheck_at })),
        aggregate_contributor_digest: Some(contributors.bytes()),
        ..predicate.into()
    };
    if ranges.is_empty() {
        let total = rtdb_index::section::WideSummary::zero(sums.len());
        let contributors = rtdb_index::section::ContributorDigest::default();
        let summary = SummaryWitness::total(&total, *overflow, contributors);
        return Ok((Answer::Total { count: 0, sums: vec![0; sums.len()] }, footprint(key, ranges, None, summary, contributors)));
    }
    let reach = if access == RowAccess::All { Reach::Enclosing } else { Reach::Ranges };
    let owned = Held::open_owners(captured, &key, &ranges, reach, budget).await?;
    let reads: Vec<_> = owned.sections().map(ReadSections::read).collect();
    let admitted = if filter {
        Some(total_versions(captured, defined, basis, frame, &reads, &ranges, arity, budget).await?)
    } else { None };
    let (partials, contributors) = total_partials(
        reads, &ranges, frame, basis.window(), sums, admitted.as_ref(), &mut recheck_at, work.as_deref_mut(),
    );
    let total = rtdb_index::total::combine(&partials, sums.len()).add(&grouped);
    let summary = SummaryWitness::total(&total, *overflow, contributors);
    if let Some(work) = work && let Ok(count) = u64::try_from(total.rows) {
        work.examined(count, true);
    }
    let summed = rtdb_index::total::finish(total, *overflow)?;
    let count = rtdb_index::total::add_kept(summed.count, kept)?;
    Ok((Answer::Total { count, sums: summed.sums }, footprint(key, ranges, recheck_at, summary, contributors)))
}

/// Resolves only the rows named by the selected index ranges, using the same visibility as a typed row read.
async fn admitted_versions<S: SectionSource>(
    captured: &S, defined: &Defined, keys: BTreeSet<Vec<u8>>, live_at: RowTime, budget: &mut S::Budget,
) -> Result<BTreeSet<VersionId>> {
    let found = captured.rows(defined, keys.iter().map(|key| rtdb_typed_model::seek::row_point(key)).collect(), live_at, budget).await?;
    Ok(found.into_iter().flatten().map(|(version, _)| version).collect())
}

/// A query's seek through an index: the table its entries are of (the `units` index table, or the typed table whose
/// ordered index's sections hold them) and what is sought in it.
struct IndexSeek {
    table: TableRef,
    key: EntryKey,
    /// The other ordered indexes the filter pins or bounds, in static preference order after `key`.
    alternatives: Vec<EntryKey>,
}

/// A candidate's held window and its range buffers, with the bytes they charged.
struct Opened<'k, T> {
    key: &'k EntryKey,
    held: Held<T>,
    ranges: Vec<KeyRange>,
    count: Option<u64>,
    bytes: u64,
}

enum Opening<T> {
    Window(Held<T>, Vec<KeyRange>),
    /// The static seek alone exceeds the speculative range allowance and executed directly.
    Direct(Vec<Vec<u8>>),
}

/// Charges and builds a candidate's ranges at every place, then holds its enclosing window.
async fn open_candidate<S: SectionSource>(
    captured: &S, key: &EntryKey, places: &BTreeSet<Vec<u8>>, width: usize, now: i64, budget: &mut S::Budget,
) -> Result<Opening<S::Sections>> {
    budget.charge(width.saturating_mul(size_of::<KeyRange>()) as u64)?;
    let mut ranges = Vec::with_capacity(width);
    for (lower, upper) in places.iter().flat_map(|place| key.window.ranges(place)) {
        budget.charge((lower.capacity() + upper.capacity()) as u64)?;
        ranges.push((lower, upper));
    }
    if read_step::opens_candidate_directly(width, index::MAX_ORDERED_PREFIXES) {
        let temporal = key.valid.map(|valid| (valid, now));
        return Ok(Opening::Direct(index_entries(captured, &key.section, ranges, Reach::Enclosing, budget, temporal).await?));
    }
    let held = Held::open(&ServingRanked(captured), &key.section, &ranges, Reach::Enclosing, budget).await?;
    Ok(Opening::Window(held, ranges))
}

/// What opening the next window of a seek gives: the window, its ranges and the bytes that it charged.
enum Next<T> {
    Opened(Held<T>, Vec<KeyRange>, u64),
    /// The entries of the static window, which was read without a comparison.
    Direct(Vec<Vec<u8>>),
    Pass,
    Stop,
}

/// Opens the static window of a seek, or an alternative to a window that is `held` under the speculative allowance.
async fn open_next<S: SectionSource>(
    captured: &S, key: &EntryKey, places: &BTreeSet<Vec<u8>>, now: i64, held: bool, speculation: &mut Speculation,
    budget: &mut S::Budget,
) -> Result<Next<S::Sections>> {
    let width = select_step::seek_ranges(places.len(), key.window.range_count());
    let open = held && speculation.open();
    let fits = open && speculation.admits_ranges(width);
    match read_w30_step::turn(held, open, fits) {
        read_w30_step::Turn::Static => {
            let before = budget.charged();
            Ok(match open_candidate(captured, key, places, width, now, budget).await? {
                Opening::Direct(entries) => Next::Direct(entries),
                Opening::Window(window, ranges) =>
                    Next::Opened(window, ranges, read_w30_step::charged_since(before, budget.charged())),
            })
        }
        read_w30_step::Turn::Speculative => open_alternative(captured, key, places, width, now, speculation, budget).await,
        read_w30_step::Turn::Pass => Ok(Next::Pass),
        read_w30_step::Turn::Stop => Ok(Next::Stop),
    }
}

#[allow(clippy::too_many_arguments)]
async fn open_alternative<S: SectionSource>(
    captured: &S, key: &EntryKey, places: &BTreeSet<Vec<u8>>, width: usize, now: i64, speculation: &mut Speculation,
    budget: &mut S::Budget,
) -> Result<Next<S::Sections>> {
    let mark = speculation.begin(budget);
    let step = open_candidate(captured, key, places, width, now, budget).await;
    match speculation.end(budget, mark, step)? {
        Some((Opening::Window(window, ranges), bytes)) => Ok(Next::Opened(window, ranges, bytes)),
        Some((Opening::Direct(_), _)) => Err(invalid_predicate("An index alternative exceeds the prefix allowance")),
        None => Ok(Next::Stop),
    }
}

/// Whether a window with `count` entries costs no less than the one that the seek holds.
/// An unrepresentable summary cannot displace an incumbent or justify pruning.
fn is_dearer<T>(count: Option<u64>, ranges: usize, winner: Option<&Opened<'_, T>>) -> bool {
    match (count, winner) {
        (Some(subtotal), Some(Opened { count: Some(best), ranges: previous, .. })) =>
            Cost::seek(subtotal, ranges) >= Cost::seek(*best, previous.len()),
        _ => false,
    }
}

/// Counts a window range by range, and stops where it already lost against the one that the seek holds.
fn measure<T>(
    reads: &Reads<'_>, ranges: &[KeyRange], temporal: Option<(rtdb_index::section::ValidSlice, i64)>, winner: Option<&Opened<'_, T>>,
) -> Result<(Option<u64>, bool)> {
    let mut count = Some(0u64);
    let mut loses = false;
    for range in ranges {
        let signed = reads.at(range)?.count(range, temporal).0;
        count = read_w29_step::seek_total(count, u64::try_from(signed).ok());
        loses = answer_step::window_loses(count.is_some(), winner.is_some(), is_dearer(count, ranges.len(), winner));
        if read_w29_step::stops_measuring(loses, count.is_some()) { break; }
    }
    Ok((count, loses))
}

/// Drops the window that lost and gives the bytes that it charged. The seek holds the other one.
fn keep_cheaper<'k, T>(winner: &mut Option<Opened<'k, T>>, opened: Opened<'k, T>, loses: bool) -> Option<u64> {
    let dropped = if loses { Some(opened) } else { winner.replace(opened) };
    dropped.map(|window| window.bytes)
}

/// How the windows of a seek compare.
enum Contest<'k, T> {
    Direct(&'k EntryKey, Vec<Vec<u8>>),
    Won { winner: Opened<'k, T>, costed: usize, discarded_bytes: u64 },
}

async fn compare_windows<'k, S: SectionSource>(
    captured: &S, seek: &'k IndexSeek, places: &BTreeSet<Vec<u8>>, now: i64, budget: &mut S::Budget,
) -> Result<Contest<'k, S::Sections>> {
    let (mut speculation, mut winner) = (Speculation::default(), None::<Opened<'k, S::Sections>>);
    let (mut costed, mut discarded_bytes) = (0usize, 0u64);
    for key in std::iter::once(&seek.key).chain(&seek.alternatives) {
        let (held, ranges, bytes) = match open_next(captured, key, places, now, winner.is_some(), &mut speculation, budget).await? {
            Next::Opened(held, ranges, bytes) => (held, ranges, bytes),
            Next::Direct(entries) => return Ok(Contest::Direct(key, entries)),
            Next::Pass => continue,
            Next::Stop => break,
        };
        costed += 1;
        let (count, loses) = measure(&held.reads(), &ranges, key.section_time(now), winner.as_ref())?;
        if let Some(bytes) = keep_cheaper(&mut winner, Opened { key, held, ranges, count, bytes }, loses) {
            budget.release(bytes);
            discarded_bytes = bound_step::raised_by(discarded_bytes, bytes);
        }
        if !loses && read_step::seek_stops_early(count) { break; }
    }
    winner.map(|winner| Contest::Won { winner, costed, discarded_bytes })
        .ok_or_else(|| invalid_predicate("An index seek has no candidate"))
}

/// Compare complete signed windows at this cut, including erasure and valid time.
/// The static candidate opens under the read's admission, as a static plan would.
/// Alternatives open under [`Speculation`]: range slots and bytes are bounded independently of the winner,
/// a refused or losing alternative releases its bytes, and exhausting the allowance keeps the incumbent.
/// Never rank a partial count as an estimate of the full window.
async fn costed_seek<S: SectionSource>(
    captured: &S, seek: &IndexSeek, places: &BTreeSet<Vec<u8>>, now: i64, budget: &mut S::Budget,
) -> Result<(EntryKey, Vec<Vec<u8>>, Choice)> {
    let total = read_w29_step::seek_candidates(seek.alternatives.len());
    // Prefix emptiness and contradictory bounds are independent of the place.
    let empty = std::iter::once(&seek.key).chain(&seek.alternatives)
        .find(|key| read_w29_step::window_is_contradictory(key.window.range_count()));
    if let Some(empty) = empty { return Ok((empty.clone(), Vec::new(), Choice::complete_zero(total))); }
    let (winner, costed, discarded_bytes) = match compare_windows(captured, seek, places, now, budget).await? {
        Contest::Direct(key, entries) => return Ok((key.clone(), entries, Choice::uncosted(total))),
        Contest::Won { winner, costed, discarded_bytes } => (winner, costed, discarded_bytes),
    };
    let Opened { key, held, ranges, count, .. } = winner;
    let entries = held_entries(&held.reads(), &ranges, key.section_time(now), budget)?;
    let (estimate, reason) = seek_outcome(count, costed);
    let uncosted = answer_step::reported(select_step::uncounted(total, costed));
    let costed = answer_step::reported(costed);
    Ok((key.clone(), entries, Choice { estimate, reason, costed, uncosted, discarded_bytes }))
}

/// What the read tells of the window that it chose.
fn seek_outcome(count: Option<u64>, costed: usize) -> (Estimate, Reason) {
    match read_step::seek_outcome_kind(count, costed) {
        read_step::SeekOutcomeKind::CompleteZero => (Estimate::Exact(0), Reason::CompleteZero),
        read_step::SeekOutcomeKind::LeastCost => (Estimate::Exact(count.unwrap_or(0)), Reason::LeastCost),
        read_step::SeekOutcomeKind::StaticOrder => (Estimate::Exact(count.unwrap_or(0)), Reason::StaticOrder),
        read_step::SeekOutcomeKind::Unrepresentable => (Estimate::Withheld(Withheld::Unrepresentable), Reason::StaticOrder),
    }
}

/// The ordered window on the index over `arity` columns, at each of the query's places.
#[derive(Clone)]
struct EntryKey {
    name: String,
    section: SectionKey,
    arity: usize,
    window: index::OrderedWindow,
    valid: Option<ValidSelect>,
}

impl EntryKey {
    /// The valid times that a count or a scan of the window looks at, and the time of the read.
    fn section_time(&self, now: i64) -> Option<(rtdb_index::section::ValidSlice, i64)> {
        self.valid.map(|valid| (valid.section_window(), now))
    }

    fn admits_row(&self, def: &TableDef, row: &Row) -> bool {
        match def.index(&self.name).map(|index| &index.kind) {
            Some(IndexKind::Ordered { columns }) => self.window.admits_row(columns, row),
            #[allow(clippy::unreachable, reason = "`ordered_seeks` takes every name from an ordered index of this definition.")]
            _ => unreachable!("an ordered seek names a declared index"),
        }
    }

    fn section(&self) -> (SectionKey, Option<ValidSelect>) {
        (self.section.clone(), self.valid)
    }
}

/// The ordered index each remaining query pins, under the table's generation at the cut.
fn ordered_seeks<'q, S: SectionSource>(
    captured: &S, queries: impl Iterator<Item = (usize, &'q Query)>, definitions: &BTreeMap<TableName, Defined>,
) -> BTreeMap<usize, IndexSeek> {
    queries.filter_map(|(number, query)| {
        let name = &query.predicate.table;
        let Defined { def, .. } = definitions.get(name)?;
        let table = name.table_ref();
        let generation = captured.generation(&table);
        let valid = ordered_slices(def).then_some(query.predicate.valid);
        let mut keys = index::predicate_seeks(def, &query.predicate).into_iter().map(|seek| match seek {
            ReadSeek::Places | ReadSeek::Units { .. } => None,
            ReadSeek::Ordered { index, arity, window } =>
                section_key(def, &index, generation).map(|section| EntryKey { name: index, section, arity, window, valid }),
        });
        let key = keys.next()??;
        let alternatives = keys.collect::<Option<Vec<_>>>()?;
        Some((number, IndexSeek { table, key, alternatives }))
    }).collect()
}

pub(crate) fn admitted_staged_rows<'row, 'scope>(
    staged: &'row rtdb_typed_model::query::Staged, time: Timestamp, access: RowAccess<'scope>, visibility: Option<&'scope str>,
) -> impl Iterator<Item = &'row Row> + use<'row, 'scope> {
    staged.additions(time.0).filter(move |row| access.admits(visibility.and_then(|column| row.scope_label(column))))
}

pub(crate) fn row_answer_with_staged<'r, R: Clone + 'r>(
    query: &Query, def: &TableDef, committed: impl Iterator<Item = (&'r Row, &'r R)>,
    additions: impl Iterator<Item = &'r Row>, staged_origin: &'r R, include_place: bool,
    budget: &mut impl Admission,
) -> Result<Answer<(Row, R)>> {
    row_answer_with_staged_bounded(query, def, committed, additions, staged_origin, include_place, budget, None)
}

#[allow(clippy::too_many_arguments)]
fn row_answer_with_staged_bounded<'r, R: Clone + 'r>(
    query: &Query, def: &TableDef, committed: impl Iterator<Item = (&'r Row, &'r R)>,
    additions: impl Iterator<Item = &'r Row>, staged_origin: &'r R, include_place: bool,
    budget: &mut impl Admission, max_page_bytes: Option<u64>,
) -> Result<Answer<(Row, R)>> {
    row_answer_bounded(query, def, include_place, rows_with_staged(query, committed, additions, staged_origin), budget, max_page_bytes)
}

pub(crate) fn rows_with_staged<'r, R: 'r>(
    query: &Query, committed: impl Iterator<Item = (&'r Row, &'r R)>,
    additions: impl Iterator<Item = &'r Row>, staged_origin: &'r R,
) -> impl Iterator<Item = (&'r Row, &'r R)> {
    let committed = committed.filter(move |(row, _)| query.staged.is_empty() || !query.staged.edits(&row.key()));
    committed.chain(additions.map(move |row| (row, staged_origin)))
}

struct ReplayRow<'row, R> {
    key: Keyset,
    row: &'row Row,
    extra: &'row R,
}

/// Whether the page takes its next row. It refuses a first row that the caller's ceiling does not hold.
fn page_takes(page: &mut PageBytes, row: Option<u64>, beside: Option<u64>) -> Result<bool> {
    match page.take(row, beside) {
        Room::Taken => Ok(true),
        Room::Ends => Ok(false),
        Room::TooLarge(needed) => Err(rtdb_typed_model::errors::first_row_exceeds_page(page.cap(), needed)),
        Room::Unmeasured => Err(rtdb_typed_model::errors::read_page_bytes_exceeded(page.cap())),
    }
}

/// One page of visible inputs. The cursor keys held while it is selected and the answer's copies of its rows are charged
/// before they are kept. A refused page returns everything it charged.
#[allow(clippy::too_many_arguments)]
fn row_page<'r, R: Clone + 'r>(
    selected: impl Iterator<Item = (&'r Row, &'r R)>, order: &[rtdb_typed_model::filter::OrderKey], primary: bool, include_place: bool,
    valid_time: bool, project: &Projection, limit: usize, after: Option<&Keyset>, budget: &mut impl Admission,
    max_page_bytes: Option<u64>,
) -> Result<Answer<(Row, R)>> {
    let before = budget.charged();
    let page = select_page(selected, order, primary, include_place, valid_time, project, limit, after, budget, max_page_bytes);
    if page.is_err() { budget.release(budget.charged() - before); }
    page
}

#[allow(clippy::too_many_arguments)]
fn select_page<'r, R: Clone + 'r>(
    selected: impl Iterator<Item = (&'r Row, &'r R)>, order: &[rtdb_typed_model::filter::OrderKey], primary: bool, include_place: bool,
    valid_time: bool, project: &Projection, limit: usize, after: Option<&Keyset>, budget: &mut impl Admission,
    max_page_bytes: Option<u64>,
) -> Result<Answer<(Row, R)>> {
    let mut first = page_candidates(selected, order, primary, include_place, valid_time, limit, after, budget)?;
    let left = page_cut(None, first.len(), limit).successor.is_some();
    if left && let Some(past) = first.pop() { budget.release(held_key_bytes::<R>(&past.key)); }
    let (rows, cut) = page_rows(&first, project, budget, max_page_bytes)?;
    let resume = if select_step::goes_on(left || cut, rows.len()) {
        first.iter().take(rows.len()).next_back().map(|last| last.key.clone())
    } else {
        None
    };
    for entry in first { budget.release(held_key_bytes::<R>(&entry.key)); }
    Ok(Answer::Rows { rows, resume })
}

/// What a page is charged for one cursor key that it holds.
fn held_key_bytes<R>(key: &Keyset) -> u64 {
    key.0.iter().fold(std::mem::size_of::<(ReplayRow<'_, R>, usize)>(), |bytes, value| select_step::together(bytes, value.held_bytes())) as u64
}

/// The first rows of a page in its order, each charged for its key, and one row past it, which says whether the page ends the
/// read.
#[allow(clippy::too_many_arguments)]
fn page_candidates<'r, R: Clone + 'r>(
    selected: impl Iterator<Item = (&'r Row, &'r R)>, order: &[rtdb_typed_model::filter::OrderKey], primary: bool, include_place: bool,
    valid_time: bool, limit: usize, after: Option<&Keyset>, budget: &mut impl Admission,
) -> Result<Vec<ReplayRow<'r, R>>> {
    let compared = |a: &ReplayRow<'_, R>, b: &ReplayRow<'_, R>| Keyset::compare(order, &a.key, &b.key);
    let mut first = no_rows(select_step::with_next(limit));
    for (row, extra) in selected {
        let key = if primary { primary_keyset(row, valid_time) }
            else { Keyset::of_page(order, row, include_place, valid_time) };
        let follows = after.map(|after| {
            if primary { Keyset::compare(order, after, &key).is_lt() } else { after.precedes_row(order, row) }
        });
        if select_step::is_passed(follows) { continue; }
        let bytes = held_key_bytes::<R>(&key);
        match offer(&mut first, ReplayRow { key, row, extra }, |a, b| compared(a, b).is_gt()) {
            Offered::Held => budget.charge(bytes)?,
            Offered::Replaced(gone) => {
                budget.charge(bytes)?;
                budget.release(held_key_bytes::<R>(&gone.key));
            }
            Offered::Refused(_) => {}
        }
    }
    let mut first = first.into_rows();
    first.sort_unstable_by(compared);
    Ok(first)
}

/// The copies of the rows that fit the byte ceiling, and whether it cut the page short.
#[allow(clippy::type_complexity)]
fn page_rows<R: Clone>(
    first: &[ReplayRow<'_, R>], project: &Projection, budget: &mut impl Admission, max_page_bytes: Option<u64>,
) -> Result<(Vec<(Row, R)>, bool)> {
    let mut rows = Vec::with_capacity(first.len());
    let mut page_bytes = max_page_bytes.map(PageBytes::new);
    for entry in first {
        if let Some(bytes) = &mut page_bytes
            && !page_takes(
                bytes, rtdb_typed_model::query::checked_projected_hit_bytes(entry.row, project), rtdb_typed_model::query::checked_keyset_bytes(&entry.key),
            )?
        {
            return Ok((rows, true));
        }
        budget.charge((project.held_bytes(entry.row) + std::mem::size_of::<R>()) as u64)?;
        rows.push((project.copy(entry.row), entry.extra.clone()));
    }
    Ok((rows, false))
}

/// Answers rows, counts and aggregates over visible inputs the caller already holds, charging the groups it folds and the
/// page it copies.
pub(crate) fn row_answer<'r, R: Clone + 'r>(
    query: &Query, def: &TableDef, include_place: bool, visible: impl Iterator<Item = (&'r Row, &'r R)>,
    budget: &mut impl Admission,
) -> Result<Answer<(Row, R)>> {
    row_answer_bounded(query, def, include_place, visible, budget, None)
}

/// The order of a page of rows, and whether it is the order of the primary keys.
fn page_order(query: &Query) -> (&[rtdb_typed_model::filter::OrderKey], bool) {
    if let Shape::Rows { order, .. } = &query.shape {
        (order.as_slice(), primary_order(&query.predicate, order))
    } else {
        (&[][..], true)
    }
}

fn row_answer_bounded<'r, R: Clone + 'r>(
    query: &Query, def: &TableDef, include_place: bool, visible: impl Iterator<Item = (&'r Row, &'r R)>,
    budget: &mut impl Admission, max_page_bytes: Option<u64>,
) -> Result<Answer<(Row, R)>> {
    let tests = rtdb_typed_model::filter::SpatialTests::new(&query.predicate).map_err(invalid_predicate)?;
    let selected = visible.filter(|(row, _)| tests.matches(row));
    let answer = match &query.shape {
        Shape::Rows { project, limit, after, .. } | Shape::PrimaryRows { project, limit, after, .. } => {
            let (order, primary) = page_order(query);
            row_page(selected, order, primary, include_place, def.valid_time(), project, effective_limit(*limit), after.as_ref(), budget, max_page_bytes)?
        }
        Shape::Count | Shape::CompleteCount => Answer::Count(selected.count() as u64),
        Shape::Aggregate { group_by, measures } | Shape::CompleteGroups { group_by, measures } => {
            // Floating sums are exact until finish, so row order cannot change them.
            let mut groups = AggregateFold::new(group_by, measures);
            for (row, _) in selected { groups.push(row, budget)?; }
            Answer::Groups(groups.finish())
        }
        Shape::Text { .. } | Shape::Vector { .. } | Shape::Spatial { .. } | Shape::Total { .. } | Shape::Fuse { .. }
        | Shape::Describe | Shape::UnitRows { .. } | Shape::CountContributors(_)
        | Shape::InstantSeries { .. } | Shape::StrictScan { .. }
        | Shape::SpatialJoin { .. } | Shape::NearestJoin { .. } =>
            return Err(rtdb_typed_model::query::other_shape()),
    };
    tests.finish()?;
    Ok(answer)
}

#[cfg(test)]
mod point_keys_tests {
    use super::*;
    use rtdb_typed_model::{filter::{Column, Compare}, query::Projection, read::AdapterOrigin};

    #[test]
    fn replay_drains_only_matching_prefixes_inside_each_half_open_interval() {
        let mut projected = ProjectedKeys::from([
            (vec![1], vec![0, 255]), (vec![2], vec![0, 1]), (vec![3], vec![0, 255]), (vec![4], vec![0, 255, 1]),
        ]);
        let mut membership = MembershipRange {
            section: SectionKey { table: TableRef::new("app", "registry"), identity: [2; 32], generation: 1 },
            range: (vec![1], vec![4]), place: vec![7], family: vec![0, 255], arity: 1, member_column: 0, valid: None,
        };
        assert_eq!(take_projection(&mut projected, &membership), BTreeSet::from([vec![0, 255]]));
        assert!(take_projection(&mut projected, &membership).is_empty());
        membership.range = (vec![4], vec![2]);
        assert!(take_projection(&mut projected, &membership).is_empty());
        membership.range = (vec![2], vec![2]);
        assert!(take_projection(&mut projected, &membership).is_empty());
        membership.range = (vec![2], vec![5]);
        membership.family = vec![0];
        assert_eq!(take_projection(&mut projected, &membership), BTreeSet::from([vec![0, 1], vec![0, 255, 1]]));
        assert!(projected.is_empty());
    }

    #[test]
    fn registry_charge_counts_both_names_and_bounds_without_wrapping() {
        assert_eq!(select_step::membership_bytes(16, 1, 2, 4, 8), 31);
        assert_eq!(select_step::membership_bytes(16, 1, 2, 4, usize::MAX), usize::MAX);
        assert_eq!(select_step::membership_bytes(usize::MAX - 14, 1, 2, 4, 8), usize::MAX);
    }

    #[test]
    fn spatial_batches_reuse_empty_and_partial_timelines_only_until_eviction() {
        let mut held = SpatialTimelines::new();
        let a = b"a".as_slice();
        let b = b"b".as_slice();
        let c = b"c".as_slice();
        let version = VersionId { iid: [1; 16], system_from: 2, version: 3, ordinal: 4 };
        held.entry(a.to_vec()).or_default().insert(version, Vec::new());
        held.insert(b.to_vec(), BTreeMap::new());
        assert!(spatial_misses(&mut held, [a, b].into()).is_empty());
        assert!(held[a].contains_key(&version));
        assert_eq!(spatial_misses(&mut held, [b, c].into()), [c].into());
        assert_eq!(held.len(), 1);
        assert_eq!(spatial_misses(&mut held, [a].into()), [a].into());
        assert!(held.is_empty());
    }

    #[test]
    fn point_misses_keep_their_slot_across_owner_and_temporal_groups() {
        let version = VersionId { iid: [1; 16], system_from: 2, version: 3, ordinal: 4 };
        let piece = |from| (version, (Row {
            id: b"a".to_vec(), place: b"p".to_vec(),
            valid: rtdb_typed_model::model::ValidTime { from, to: Some(from + 2) },
            expires: None, units: BTreeSet::new(), columns: BTreeMap::new(),
        }, AdapterOrigin::Committed { database: None, position: 3 }));
        let keys = [row_key(b"p", b"a"), row_key(b"p", b"b")];
        let requested = || keys.iter().map(Vec::as_slice);
        let split = vec![piece(0), piece(8)];
        assert!(require_point_groups(requested(), &[split.clone(), vec![]]).is_ok());
        assert!(require_point_groups(requested(), std::slice::from_ref(&split)).is_err());
        assert!(require_point_groups(requested(), &[split.clone(), vec![], vec![]]).is_err());
        assert!(require_point_groups(requested(), &[vec![], split]).is_err());
    }

    #[test]
    fn exact_row_footprint_extracts_only_bounded_top_level_id_keys() {
        let term = Filter::In { column: Column::Id, values: [b"y", b"x", b"y"].map(|id| TypedValue::Id(id.to_vec())).to_vec() };
        let mut query = Query {
            predicate: Predicate {
                table: TableName::new("app", "rows").unwrap(),
                partition_in: [b"b".to_vec(), b"a".to_vec()].into(),
                partition_prefixes: BTreeSet::new(),
                valid: ValidSelect::All,
                filter: Some(Filter::And(vec![
                    Filter::Compare { column: Column::Field("visible".into()), op: Compare::Eq, value: TypedValue::Bool(true) },
                    term.clone(),
                ])),
            },
            shape: Shape::PrimaryRows {
                project: Projection::All,
                limit: 50,
                after: None,
                include_system_from: false,
            },
            staged: Default::default(),
            section_after: None,
        };
        let keys = [(b"a", b"x"), (b"a", b"y"), (b"b", b"x"), (b"b", b"y")]
            .map(|(place, id)| (place.to_vec(), id.to_vec()))
            .to_vec();
        assert_eq!(point_keys(&query, true), Some(keys.clone()));
        query.shape = Shape::Rows { project: Projection::All, order: vec![], limit: 50, after: None };
        assert_eq!(point_keys(&query, true), Some(keys));
        assert_eq!(point_keys(&query, false), None);
        query.predicate.partition_prefixes.insert(b"family".to_vec());
        assert_eq!(point_keys(&query, true), None);
        query.predicate.partition_prefixes.clear();
        query.predicate.filter = Some(Filter::Or(vec![term.clone()]));
        assert_eq!(point_keys(&query, true), None);
        let bound = |op, id: &[u8]| Filter::Compare { column: Column::Id, op, value: TypedValue::Id(id.to_vec()) };
        query.predicate.filter = Some(Filter::And(vec![bound(Compare::Lt, b"x\0"), bound(Compare::Ge, b"x")]));
        assert_eq!(point_keys(&query, true), Some([b"a", b"b"].map(|place| (place.to_vec(), b"x".to_vec())).to_vec()));
        query.predicate.filter = Some(Filter::And(vec![bound(Compare::Lt, b"y"), bound(Compare::Ge, b"x")]));
        assert_eq!(point_keys(&query, true), None);
        query.predicate.filter = Some(Filter::In { column: Column::Id, values: vec![TypedValue::Id(vec![1]); 4097] });
        assert_eq!(point_keys(&query, true), None);
        query.predicate.filter = Some(term);
        query.shape = Shape::Count;
        assert_eq!(point_keys(&query, true), None);
    }
}

#[cfg(test)]
mod ranked_access_tests {
    use super::*;
    use rtdb_typed_model::{filter::Column, read::AdapterOrigin};

    #[test]
    fn a_place_label_scope_opens_only_the_places_it_admits_whole() {
        let places: BTreeSet<Vec<u8>> = [b"one".to_vec(), b"two".to_vec(), Vec::new()].into();
        let labels: BTreeSet<Vec<u8>> = [b"one".to_vec(), b"three".to_vec(), Vec::new()].into();
        let scope = |access, visibility| RankedAccess::scope(places.clone(), visibility, access);
        assert_eq!(scope(RowAccess::All, None), (places.clone(), RankedAccess::Unrestricted));
        assert_eq!(scope(RowAccess::Labels(&labels), Some(rtdb_typed_model::model::KEY_PREFIX)), ([b"one".to_vec()].into(), RankedAccess::AdmittedPlaces));
        let revoked = BTreeSet::new();
        assert_eq!(scope(RowAccess::Labels(&revoked), Some(rtdb_typed_model::model::KEY_PREFIX)), (BTreeSet::new(), RankedAccess::AdmittedPlaces));
        assert_eq!(scope(RowAccess::Labels(&labels), Some("label")), (places.clone(), RankedAccess::Versions(&labels)));
        assert_eq!(scope(RowAccess::Hidden, Some(rtdb_typed_model::model::KEY_PREFIX)), (places.clone(), RankedAccess::Hidden));
        assert_eq!(RankedAccess::AdmittedPlaces.rows(), RowAccess::All);
        assert_eq!(RankedAccess::Versions(&labels).rows(), RowAccess::Labels(&labels));
    }

    #[test]
    fn primary_replay_masks_the_committed_key_before_visibility_and_projects_after_filtering() {
        use rtdb_typed_model::model::{ColumnDef, ValidMode, ValidTime};
        let def = TableDef {
            table: TableName::new("app", "docs").unwrap(),
            columns: ["label", "body"].map(|name| ColumnDef {
                name: name.into(), ty: ColumnType::Binary, nullable: true, backfill: None,
            }).into(),
            valid_mode: ValidMode::Period, expires: false, indexes: vec![], primary_key: vec!["_id".into()], partition_by: None,
        };
        let row = |label| Row {
            id: vec![1], place: vec![2], valid: ValidTime { from: 4, to: Some(9) },
            expires: None, units: BTreeSet::new(),
            columns: [("label".into(), TypedValue::Binary(vec![label]))].into(),
        };
        let old = row(1);
        let labels = [vec![1]].into();
        let origin = AdapterOrigin::Committed { database: None, position: 7 };
        let mut query = Query {
            predicate: Predicate {
                table: def.table.clone(), partition_in: [old.place.clone()].into(), partition_prefixes: BTreeSet::new(),
                valid: ValidSelect::At(5), filter: Some(Filter::IsNull(Column::Field("body".into()))),
            },
            shape: Shape::Rows {
                order: vec![], project: Projection::Columns(["body".into()].into()), limit: 1, after: None,
            },
            staged: Default::default(), section_after: None,
        };
        for label in [2, 1] {
            query.staged = rtdb_typed_model::query::Staged::new(vec![row(label)], vec![]).unwrap();
            assert!(PrimaryColumnarPlan::try_new(&query, &Defined::fresh(def.clone()), false, None, RowAccess::Labels(&labels)).is_none());
            let additions = admitted_staged_rows(&query.staged, Timestamp(5), RowAccess::Labels(&labels), Some("label"));
            let answer = row_answer_with_staged(
                &query, &def, std::iter::once((&old, &origin)), additions, &AdapterOrigin::Staged, false,
                &mut rtdb_typed_model::workspace::Account::new(1 << 20),
            ).unwrap();
            let Answer::Rows { rows, resume } = answer else { panic!() };
            assert!(resume.is_none());
            if label == 2 {
                assert!(rows.is_empty());
            } else {
                assert_eq!(rows, vec![(Row { columns: Default::default(), ..old.clone() }, AdapterOrigin::Staged)]);
            }
        }
    }

    #[test]
    fn row_page_max_page_bytes_emits_bounded_prefix_with_keyset_resume_and_refuses_oversized_first_row() {
        let rows: Vec<(Row, AdapterOrigin)> = (0u8..8)
            .map(|idx| {
                let row = Row {
                    id: format!("row-{idx:02}").into_bytes(),
                    place: b"public".to_vec(),
                    units: BTreeSet::new(),
                    valid: rtdb_typed_model::model::ValidTime { from: 0, to: None },
                    expires: None,
                    columns: [("body".to_owned(), TypedValue::Utf8("x".repeat(1024)))].into(),
                };
                (row, AdapterOrigin::Committed { database: None, position: u64::from(idx) + 1 })
            })
            .collect();

        // Oversized first row refuses with READ_PAGE_BYTES and releases 100% of Admission bytes.
        let mut budget = rtdb_typed_model::workspace::Account::new(1 << 20);
        let err = row_page(
            rows.iter().map(|(r, o)| (r, o)),
            &[],
            true,
            false,
            false,
            &Projection::All,
            32,
            None,
            &mut budget,
            Some(256),
        )
        .expect_err("ceiling below first row + keyset must refuse");
        assert_eq!(err.code, rtdb_typed_model::errors::READ_PAGE_BYTES);
        assert_eq!(err.context.get("max-page-bytes").and_then(|v| v.as_u64()), Some(256));
        assert_eq!(budget.charged(), 0);
        let needed = err.context.get("needed-page-bytes").and_then(|v| v.as_u64()).expect("the refusal names the row's size");
        assert!(needed > 1024);
        for (ceiling, fits) in [(needed, true), (needed - 1, false)] {
            let page = row_page(
                rows.iter().map(|(r, o)| (r, o)), &[], true, false, false, &Projection::All, 32, None,
                &mut rtdb_typed_model::workspace::Account::new(1 << 20), Some(ceiling),
            );
            assert_eq!(page.is_ok(), fits, "the caller raises the ceiling once");
        }

        // Positive ceiling fitting >=1 row emits a strict byte-bounded prefix with exact
        // Keyset resume; paging recovers all 8 rows in order with zero skips or duplicates.
        let cap = 3200u64;
        let mut after: Option<Keyset> = None;
        let mut recovered = Vec::new();
        let mut pages = 0usize;
        loop {
            let mut page_budget = rtdb_typed_model::workspace::Account::new(1 << 20);
            let answer = row_page(
                rows.iter().map(|(r, o)| (r, o)),
                &[],
                true,
                false,
                false,
                &Projection::All,
                32,
                after.as_ref(),
                &mut page_budget,
                Some(cap),
            )
            .expect("bounded row_page must succeed when at least one row fits");
            pages += 1;
            let Answer::Rows { rows: emitted, resume } = answer else {
                panic!("expected Answer::Rows");
            };
            assert!(!emitted.is_empty(), "bounded row page must make forward progress");
            let total_bytes = emitted
                .iter()
                .try_fold(0u64, |acc, (row, _)| {
                    acc.checked_add(rtdb_typed_model::query::checked_row_page_bytes(row)?)
                })
                .and_then(|n| {
                    let c = resume
                        .as_ref()
                        .map_or(Some(0), rtdb_typed_model::query::checked_keyset_bytes)?;
                    n.checked_add(c)
                })
                .expect("checked row page bytes");
            assert!(total_bytes <= cap, "page bytes {total_bytes} exceeded cap {cap}");
            for (row, _) in emitted {
                recovered.push(row.id);
            }
            match resume {
                Some(cursor) => after = Some(cursor),
                None => break,
            }
            assert!(pages <= 8);
        }
        assert!(pages > 1);
        let expected: Vec<Vec<u8>> = (0u8..8).map(|idx| format!("row-{idx:02}").into_bytes()).collect();
        assert_eq!(recovered, expected);
    }
}
