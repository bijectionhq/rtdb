use rtdb_storage_encoding::MAX_ANSWER_ROWS;
use crate::summary_witness::SummaryWitness;
use std::{cmp::Ordering, collections::BTreeSet};

use rtdb_storage_encoding::coord::{Cut, Version};
use rtdb_value::error::{Anomaly, ConflictKind, Kind, Result};
use serde::{Deserialize, Serialize};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod ranked_step;

use ranked_step::{AfterKind, ProjectedStep, page_order};
pub(super) use ranked_step::RankOrder;
pub use ranked_step::RankedPageOrder;

use super::answer_admission as admission;
use super::{binding::{self, at_cut, same_digest, Taken}, Projection};
use crate::{filter::{Keyset, Predicate}, read::{Described, DescribedStage}};
use rtdb_schema::model::{ColumnDef, F64, IndexDef, Row, TableName};
use rtdb_text::score::stability::TextStatistics;

/// The most hits a text, vector or fused page holds. A spatial page holds up to the answer limit.
pub const MAX_RANKED_HITS: usize = 128;

/// Fixed per-hit structural overhead accounted on materialized ranked and row pages.
pub const RANKED_HIT_OVERHEAD_BYTES: u64 = ranked_step::RANKED_HIT_OVERHEAD;

/// Checked byte estimate for one projected hit on a materialized output page.
pub fn checked_projected_hit_bytes(row: &Row, project: &Projection) -> Option<u64> {
    ranked_step::hit_page_bytes(project.held_bytes(row))
}

/// Checked byte estimate for one already-projected row on a materialized output page.
pub fn checked_row_page_bytes(row: &Row) -> Option<u64> {
    ranked_step::hit_page_bytes(row.held_bytes())
}

pub fn checked_cursor_bytes_for_position(position: &RankedPosition) -> Option<u64> {
    let (schema_len, name_len) = match &position.table {
        Some(table) => (table.schema.len(), table.name.len()),
        None => (0, 0),
    };
    ranked_step::cursor_position_bytes(
        size_of::<RankedCursor>(),
        position.key.suffix.len(),
        position.key.prefix.len(),
        schema_len,
        name_len,
    )
}

/// Checked byte estimate for a [`RankedCursor`] carried on a materialized page.
pub fn checked_ranked_cursor_bytes(cursor: &RankedCursor) -> Option<u64> {
    checked_cursor_bytes_for_position(&cursor.position)
}

/// Checked byte estimate for a [`ReadFootprint`] carried on a materialized page.
pub fn checked_footprint_bytes<D>(footprint: &ReadFootprint<D>) -> Option<u64> {
    let mut total = ranked_step::footprint_base_bytes(
        // Sealing a derived footprint changes its Rust layout, not its logical page charge.
        size_of::<ReadFootprint>(),
        footprint.table.schema.len(),
        footprint.table.name.len(),
    )?;
    for place in &footprint.partition_in {
        total = ranked_step::footprint_entry_bytes(total, place.len())?;
    }
    for family in &footprint.partition_prefixes {
        total = ranked_step::footprint_entry_bytes(total, family.len())?;
    }
    ranked_step::footprint_derived_bytes(total, footprint.derived.is_some())
}

/// Checked byte estimate for [`RankedPageMeta`] (including optional [`TextServed`] statistics).
pub fn checked_ranked_page_meta_bytes(meta: &RankedPageMeta) -> Option<u64> {
    let base = size_of::<RankedPageMeta>() as u64;
    match &meta.text_served {
        Some(text) => ranked_step::meta_frequencies_bytes(base, text.statistics.frequencies.len(), size_of::<i128>()),
        None => Some(base),
    }
}

/// Checked byte estimate for a keyset continuation cursor on row pages.
pub fn checked_keyset_bytes(keyset: &Keyset) -> Option<u64> {
    let mut total = size_of::<Keyset>() as u64;
    for value in &keyset.0 {
        total = total.checked_add(value.held_bytes() as u64)?;
    }
    Some(total)
}

fn checked_described_columns_bytes(total: u64, described: &Described) -> Option<u64> {
    let mut acc = total;
    for col in &described.def.columns {
        let extra = match &col.backfill { Some(b) => b.held_bytes() as u64, None => 0 };
        acc = ranked_step::described_item_bytes(acc, size_of::<ColumnDef>(), col.name.len(), extra)?;
    }
    for idx in &described.def.indexes {
        acc = ranked_step::described_item_bytes(acc, size_of::<IndexDef>(), idx.name.len(), 64)?;
    }
    Some(acc)
}

fn checked_described_extras_bytes(total: u64, described: &Described) -> Option<u64> {
    let mut acc = total;
    for field in &described.uncovered_fields {
        acc = ranked_step::described_item_bytes(acc, size_of::<String>(), field.len(), 24)?;
    }
    for name in described.added.keys() {
        acc = ranked_step::described_item_bytes(acc, size_of::<String>(), name.len(), 32)?;
    }
    for stage in &described.staged {
        let fail_len = match &stage.failure { Some(f) => f.code().len() as u64, None => 0 };
        let extra = (stage.definition_digest.len() as u64).checked_add(fail_len)?;
        acc = ranked_step::described_item_bytes(acc, size_of::<DescribedStage>(), stage.name.len(), extra)?;
    }
    Some(acc)
}

/// Checked byte estimate for a materialized [`Described`] schema answer.
pub fn checked_described_bytes(described: &Described) -> Option<u64> {
    let base = ranked_step::footprint_base_bytes(
        size_of::<Described>(),
        described.def.table.schema.len(),
        described.def.table.name.len(),
    )?;
    let with_defs = checked_described_columns_bytes(base, described)?;
    checked_described_extras_bytes(with_defs, described)
}

pub fn position_heap_bytes(table: Option<&TableName>, id: &[u8], place: &[u8]) -> u64 {
    let (schema_len, name_len) = match table {
        Some(name) => (name.schema.len(), name.name.len()),
        None => (0, 0),
    };
    ranked_step::position_heap_total_bytes(id.len(), place.len(), schema_len, name_len)
}

pub fn held_key_bytes(position: &RankedPosition) -> u64 {
    position_heap_bytes(position.table.as_ref(), &position.key.suffix, &position.key.prefix)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct RankedPosition {
    pub table: Option<TableName>,
    pub score: F64,
    /// The leaf cell that orders a spatial region's hits, or zero.
    pub cell: u64,
    pub key: rtdb_schema::model::PrimaryKey,
    pub version: Version,
    pub ordinal: u64,
    pub valid_from: i64,
}

impl RankedPosition {
    /// Bind the actual work cut or last retained hit after final page accounting.
    pub fn binding(&self, generation: [u8; 32], ranking: [u8; 32]) -> [u8; 32] {
        let mut writer = rtdb_storage_encoding::digest::Sha256Writer::with_prefix(b"rtdb.typed-ranked.position\0");
        writer.update(&binding::joined(&generation, &ranking));
        writer.value(self);
        writer.finalize()
    }

    pub fn rank(&self) -> Rank { Rank { score: self.score, cell: self.cell } }
}

/// What a hit ranks by before its identity: its score, then the leaf cell of a spatial region's hit.
/// Every hit of a region scores zero, so its cells keep the order of the index the region is read from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Rank {
    pub score: F64,
    pub cell: u64,
}

impl From<F64> for Rank {
    fn from(score: F64) -> Self { Self { score, cell: 0 } }
}

/// A position bound to the ranked query and the admitted cut.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct RankedCursor {
    pub cut: Cut,
    pub generation: [u8; 32],
    pub ranking: [u8; 32],
    pub position: RankedPosition,
}

impl RankedCursor {
    /// Validates the cursor against an exact cut at routing or evaluation.
    pub fn check_cut(&self, cut: Cut) -> Result<()> {
        check_ranked_cut(self.cut, cut)
    }
}

pub fn check_ranked_cut(offered: Cut, selected: Cut) -> Result<()> {
    match at_cut(offered, selected) {
        Taken::GoesOn => Ok(()),
        Taken::OtherDatabase => Err(Anomaly::from_code(rtdb_schema::errors::INVALID_PREDICATE, "The ranked cursor names another database")),
        Taken::Ended => Err(page_ended()),
    }
}

/// The one refusal of a continuation that the database can no longer serve, of a section and a SQL page as of a ranked one. It
/// says nothing of the cause ([`crate::read::PageLoss`]).
pub fn page_ended() -> Anomaly {
    Anomaly::from_code(Kind::Conflict(ConflictKind::RankedContinuationStale).code(), "This page cannot be continued. Begin the read again.")
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ReadFootprint<D = rtdb_index_witness::witness::DerivedFootprint<SummaryWitness>> {
    pub table: TableName,
    pub partition_in: BTreeSet<Vec<u8>>,
    pub partition_prefixes: BTreeSet<Vec<u8>>,
    pub derived: Option<D>,
    pub text_statistics_partition_limit: bool,
    /// Text scores may come from a published sample of the corpus. The table's definition, the reader's scope and the
    /// request decide it, never a row, so it tells nothing of rows that the reader cannot see.
    pub text_scores_may_be_sampled: bool,
    pub count_contributor_digest: Option<[u8; 32]>,
    pub aggregate_contributor_digest: Option<[u8; 32]>,
}

impl<D> ReadFootprint<D> {
    /// Physical selection coordinates only. The issued recipe binds residuals and overlays.
    pub fn scope_agreement(&self, predicate: &Predicate) -> (bool, bool, bool) {
        (self.table == predicate.table, self.partition_in == predicate.partition_in, self.partition_prefixes == predicate.partition_prefixes)
    }
}

impl From<&Predicate> for ReadFootprint {
    fn from(predicate: &Predicate) -> Self {
        Self {
            table: predicate.table.clone(), partition_in: predicate.partition_in.clone(), partition_prefixes: predicate.partition_prefixes.clone(),
            derived: None, text_statistics_partition_limit: false, text_scores_may_be_sampled: false, count_contributor_digest: None, aggregate_contributor_digest: None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum Nearness {
    Exact,
    Approximate { recall: F64 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum VectorRoute {
    /// No physical observation, e.g. a scorer used independently of a page source.
    Unknown,
    Flat,
    Fallback(crate::read::ExactFallback),
    /// The router can certify an exact answer too.
    Router,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct VectorServed {
    pub route: VectorRoute,
    pub mode: Nearness,
    /// This page left out no row that ranks between its cursor and its last hit. It says nothing of earlier pages.
    pub exact: bool,
    pub bound: F64,
    pub examined: u64,
    /// Examined candidates the read's distance ceiling excluded before ranking. Each is also counted in `examined`.
    pub beyond: u64,
    /// An earlier page of this continuation was approximate, so a row can be absent from the pages together.
    pub after_approximate: bool,
}

fn vector_route_kind(route: &VectorRoute) -> admission::VectorRouteKind {
    match route {
        VectorRoute::Unknown => admission::VectorRouteKind::Unknown,
        VectorRoute::Flat => admission::VectorRouteKind::Flat,
        VectorRoute::Fallback(_) => admission::VectorRouteKind::Fallback,
        VectorRoute::Router => admission::VectorRouteKind::Router,
    }
}

fn vector_mode(mode: Nearness) -> admission::VectorMode {
    match mode {
        Nearness::Exact => admission::VectorMode::Exact,
        Nearness::Approximate { recall } => admission::VectorMode::Approximate(recall.0.to_bits()),
    }
}

impl VectorServed {
    fn report(&self) -> admission::VectorReport {
        admission::VectorReport {
            mode: vector_mode(self.mode), route: vector_route_kind(&self.route), bound: self.bound.0.to_bits(),
            examined: self.examined, beyond: self.beyond, exact: self.exact, after_approximate: self.after_approximate,
        }
    }

    /// A physical page must disclose its route. An independent scorer can
    /// report coverage without making a claim about a page source.
    pub fn observed_page(&self) -> bool {
        admission::vector_consistent(self.report(), true)
    }

    /// Check the request-dependent evidence as well as the report itself.
    /// A closed distance ceiling requires a strictly greater omitted bound.
    pub fn answers(&self, asked: Option<Nearness>, within: Option<F64>) -> bool {
        admission::vector_answers(asked.map(vector_mode), self.report(), within.map(|w| self.bound.0 > w.0))
    }
}

/// Whether the baseline text read used exact signed-entry statistics or published epoch statistics.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum TextCorpusMode {
    /// Exact signed-entry corpus statistics (`N`, `length`, `df` reflect every committed row).
    Exact,
    /// Published epoch statistics (`AxisHistory` drift bands): any corpus delta could cross
    /// an epoch publication or rare-term threshold and forces a new baseline read.
    PublishedEpoch,
}

/// Immutable index version identity bound to a ranked page.
/// Any change in table generation, index projection identity, or router generation
/// invalidates what was derived from the page immediately.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RankedIndexVersion {
    pub table_generation: u64,
    pub projection_identity: [u8; 32],
    /// Active learned router generation when approximate or router-dependent; `None` for exact-only reads.
    pub router_generation: Option<u64>,
}

/// Scope-safe baseline corpus metadata for an exact pattern-free text read on an
/// unrestricted, non-scope-labeled, atemporal, non-expiring, committed table.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct TextServed {
    pub statistics: TextStatistics,
    pub mode: TextCorpusMode,
}

/// Scope-safe baseline metadata emitted by native RTDB exact ranked reads
/// (`Shape::Spatial`, exact `Shape::Vector`, exact pattern-free `Shape::Text`) when
/// unrestricted, non-scope-labeled, atemporal, non-expiring, committed, and
/// non-membership-selected.
///
/// Always `None` on approximate reads, label-scoped / visibility-column tables,
/// bitemporal/expiring tables, staged overlays, indexed IN reads, and
/// pattern text queries so protected or hidden corpus metadata is never disclosed.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RankedPageMeta {
    pub index_version: RankedIndexVersion,
    pub text_served: Option<TextServed>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RankedPage<R, D = rtdb_index_witness::witness::DerivedFootprint<SummaryWitness>> {
    pub rows: Vec<(R, F64)>,
    pub resume: Option<RankedCursor>,
    pub footprint: ReadFootprint<D>,
    pub meta: Option<RankedPageMeta>,
}

/// The shared ordering prefix. Only the snapshot can contain multiple valid slices.
pub fn fused_order<'a>(
    score: F64, table: Option<&'a TableName>, place: &'a [u8], id: &'a [u8],
) -> (std::cmp::Reverse<F64>, Option<&'a TableName>, &'a [u8], &'a [u8]) {
    (std::cmp::Reverse(score), table, place, id)
}

/// Text hits sort by descending score, then by id and place.
pub fn rank_prefix<'a>(score: F64, id: &'a [u8], place: &'a [u8]) -> (std::cmp::Reverse<F64>, &'a [u8], &'a [u8]) {
    (std::cmp::Reverse(score), id, place)
}

impl RankOrder {
    pub fn limit(self, requested: u32) -> usize {
        let most = ranked_step::ranked_order_max_hits(
            matches!(self, Self::Spatial), MAX_ANSWER_ROWS as usize, MAX_RANKED_HITS,
        );
        rtdb_storage_encoding::request_limit::request_limit(requested, most)
    }

    pub fn compare_positions(self, left: &RankedPosition, right: &RankedPosition) -> Ordering {
        self.compare_position(
            left.rank(), left.table.as_ref(), (&left.key.suffix, &left.key.prefix), (left.version, left.ordinal, left.valid_from), right,
        )
    }

    pub fn compare_prefix(self, score: Rank, table: Option<&TableName>, id: &[u8], place: &[u8], other: &RankedPosition) -> Ordering {
        self.compare_keys((score, table, id, place), (other.rank(), other.table.as_ref(), &other.key.suffix, &other.key.prefix))
    }

    fn compare_keys(self, left: RankKey<'_>, right: RankKey<'_>) -> Ordering {
        let ((score, table, id, place), (other, owner, other_id, other_place)) = (left, right);
        match self {
            Self::Ascending | Self::Spatial => (score, id, place).cmp(&(other, other_id, other_place)),
            Self::Descending => rank_prefix(score.score, id, place)
                .cmp(&rank_prefix(other.score, other_id, other_place)),
            Self::Fused => fused_order(score.score, table, place, id)
                .cmp(&fused_order(other.score, owner, other_place, other_id)),
        }
    }

    fn compare_suffix(self, version: Version, ordinal: u64, valid_from: i64, other: &RankedPosition) -> Ordering {
        match self {
            Self::Ascending | Self::Descending => (valid_from, version, ordinal)
                .cmp(&(other.valid_from, other.version, other.ordinal)),
            Self::Spatial => (version, ordinal, valid_from).cmp(&(other.version, other.ordinal, other.valid_from)),
            Self::Fused => valid_from.cmp(&other.valid_from),
        }
    }

    pub fn compare_position(
        self, score: Rank, table: Option<&TableName>, (id, place): (&[u8], &[u8]),
        (version, ordinal, valid_from): (Version, u64, i64), other: &RankedPosition,
    ) -> Ordering {
        self.compare_prefix(score, table, id, place, other)
            .then_with(|| self.compare_suffix(version, ordinal, valid_from, other))
    }
}

type RankKey<'a> = (Rank, Option<&'a TableName>, &'a [u8], &'a [u8]);

/// The part of a hit visible after projection. Physical versions, ordinals and leaf cells
/// are available only on the cursor and in the engine's own window.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RankedHitKey<'a> {
    pub score: F64,
    pub table: Option<&'a TableName>,
    pub id: &'a [u8],
    pub place: &'a [u8],
    pub valid_from: i64,
}

impl<'a> RankedHitKey<'a> {
    fn of(position: &'a RankedPosition) -> Self {
        Self {
            score: position.score, table: position.table.as_ref(), id: &position.key.suffix,
            place: &position.key.prefix, valid_from: position.valid_from,
        }
    }

    fn key(self) -> RankKey<'a> { (self.score.into(), self.table, self.id, self.place) }
}

impl RankedPageOrder {
    pub fn spatial(area: &super::SpatialArea) -> Self {
        match area {
            super::SpatialArea::Within { .. } | super::SpatialArea::CoveredByBox { .. } | super::SpatialArea::Intersects { .. } => Self::SpatialRegion,
            super::SpatialArea::Near { .. } | super::SpatialArea::NearGeometry { .. } | super::SpatialArea::Knn { .. } => Self::SpatialDistance,
        }
    }

    /// The page limit applied by the native ranked window.
    pub fn limit(self, requested: u32) -> usize { page_order(self).limit(requested) }

    fn admits_key(self, hit: RankedHitKey<'_>) -> bool {
        ranked_step::ranked_identity(
            ranked_step::ranked_score_valid(hit.score.0.is_finite(), hit.score.0 >= 0.0),
            self == Self::SpatialRegion, hit.score == F64(0.0), hit.table.is_some(), self == Self::Fused,
            hit.id.len(), hit.place.len(), rtdb_schema::model::MAX_KEY_BYTES,
        )
    }

    fn admits_position(self, at: &RankedPosition) -> bool {
        ranked_step::ranked_position(self.admits_key(RankedHitKey::of(at)), self == Self::SpatialRegion, at.cell)
    }

    /// Check the full position even on an empty candidate page. The ranking seal binds the
    /// individual position. Only the engine can recompute it on redemption with its plan inputs.
    pub fn advances(self, after: Option<&RankedCursor>, next: &RankedCursor) -> bool {
        self.admits_position(&next.position) && after.is_none_or(|prior| {
            ranked_step::ranked_successor(
                self.admits_position(&prior.position), prior.cut == next.cut, prior.generation == next.generation,
                page_order(self).compare_positions(&next.position, &prior.position).is_gt(),
            )
        })
    }

    fn projected_step<'a>(
        self, hit: RankedHitKey<'a>, previous: Option<RankedHitKey<'a>>, last: Option<RankedHitKey<'a>>,
        seen: &mut BTreeSet<(&'a [u8], &'a [u8], i64)>,
    ) -> ProjectedStep {
        if self == Self::SpatialRegion {
            ProjectedStep::Region {
                repeated: Some(hit) == previous,
                fresh: seen.insert((hit.id, hit.place, hit.valid_from)),
            }
        } else if self == Self::SpatialDistance {
            // Version and ordinal precede valid start, but projected hits omit both.
            let fresh = seen.insert((hit.id, hit.place, hit.valid_from));
            let ordered = last.or(previous).is_none_or(|prior| {
                !page_order(self).compare_keys(hit.key(), prior.key()).is_lt()
            });
            ProjectedStep::Ordered(Some(ranked_step::distance_hit(fresh, Some(hit) == previous, ordered)))
        } else {
            ProjectedStep::Ordered(last.or(previous).map(|prior| {
                page_order(self).compare_keys(hit.key(), prior.key())
                    .then_with(|| hit.valid_from.cmp(&prior.valid_from)).is_gt()
            }))
        }
    }

    /// Check page order and continuation together. A region can stop after a filtered candidate.
    /// Its projected rows omit leaf cells, so their identities must be distinct but only the
    /// engine can check their leaf order. Other pages must resume at their final visible hit.
    pub fn admits_page<'a>(
        self, after: Option<&'a RankedCursor>, rows: impl IntoIterator<Item = RankedHitKey<'a>>,
        resume: Option<&RankedCursor>,
    ) -> bool {
        if !ranked_step::projected_bounds(
            after.map(|prior| self.admits_position(&prior.position)),
            resume.map(|next| self.advances(after, next)),
        ) {
            return false;
        }
        let previous = after.map(|prior| RankedHitKey::of(&prior.position));
        let mut seen = BTreeSet::new();
        let mut last: Option<RankedHitKey<'a>> = None;
        for hit in rows {
            if !self.admits_key(hit) { return false; }
            let step = self.projected_step(hit, previous, last, &mut seen);
            if !ranked_step::projected_hit(step) { return false; }
            last = Some(hit);
        }
        ranked_step::projected_end(self, resume.map(|next| last.map(|hit| hit == RankedHitKey::of(&next.position))))
    }
}

/// A position is held behind a pointer, because the held hits move when one comes between them.
pub type Place = Box<RankedPosition>;

pub enum After<'q> {
    Version(&'q RankedPosition),
    Row(&'q RankedPosition),
    Slice(&'q RankedPosition),
}

impl<'q> After<'q> {
    pub fn position(&self) -> &'q RankedPosition {
        match *self { Self::Version(position) | Self::Row(position) | Self::Slice(position) => position }
    }

    pub fn kind(&self) -> AfterKind {
        match *self {
            Self::Version(_) => AfterKind::Version,
            Self::Row(_) => AfterKind::Row,
            Self::Slice(_) => AfterKind::Slice,
        }
    }
}

pub fn validate_cursor_prefix(cursor: &RankedCursor, cut: Cut, generation: [u8; 32]) -> Result<()> {
    cursor.check_cut(cut)?;
    if !ranked_step::ranked_score_valid(cursor.position.score.0.is_finite(), cursor.position.score.0 >= 0.0) {
        return Err(Anomaly::from_code(rtdb_schema::errors::INVALID_PREDICATE, "Invalid ranked cursor score"));
    }
    if !same_digest(cursor.generation, generation) {
        return Err(page_ended());
    }
    Ok(())
}

/// The ranking a cursor binds once a page of its continuation was approximate.
/// The binding carries this fact, so a caller cannot lose it between pages.
pub fn approximate_ranking(ranking: [u8; 32]) -> [u8; 32] {
    let mut writer = rtdb_storage_encoding::digest::Sha256Writer::with_prefix(b"rtdb.typed-ranked.approximate\0");
    writer.update(&ranking);
    writer.finalize()
}

#[cfg(test)]
mod tests {
    use super::*;

    const GENERATION: [u8; 32] = [7; 32];
    const RANKING: [u8; 32] = [9; 32];

    #[test]
    fn projected_region_pages_require_progress_even_when_every_candidate_is_filtered() {
        let cursor = |cell, id: u8| {
            let position = RankedPosition {
                table: None, score: F64(0.0), cell, key: rtdb_schema::model::PrimaryKey { prefix: vec![1], suffix: vec![id] },
                version: Version(u64::MAX), ordinal: u64::MAX, valid_from: i64::MAX,
            };
            RankedCursor {
                cut: Cut::new([1; 16], 9), generation: GENERATION, ranking: position.binding(GENERATION, RANKING), position,
            }
        };
        let prior = cursor(5, 2);
        let admits = |next: &RankedCursor| RankedPageOrder::SpatialRegion.admits_page(Some(&prior), [], Some(next));
        assert!(!admits(&prior));
        assert!(!admits(&cursor(4, 3)));
        assert!(admits(&cursor(5, 3)));
        let mut next = cursor(6, 1);
        assert_ne!(prior.ranking, next.ranking);
        assert!(admits(&next));
        next.cut = Cut::new([1; 16], 10);
        assert!(!admits(&next));
        next.cut = prior.cut;
        next.generation[0] ^= 1;
        assert!(!admits(&next));
    }

    #[test]
    fn projected_resumption_requires_the_last_slice_except_for_filtered_regions() {
        let position = RankedPosition {
            table: None, score: F64(0.0), cell: 0, key: rtdb_schema::model::PrimaryKey { prefix: vec![2], suffix: vec![1] },
            version: Version(1), ordinal: 0, valid_from: 7,
        };
        let resume = RankedCursor {
            cut: Cut::new([1; 16], 9), generation: GENERATION, ranking: position.binding(GENERATION, RANKING), position,
        };
        let last = RankedHitKey::of(&resume.position);
        let earlier = RankedHitKey { valid_from: 6, ..last };
        let vector = RankedPageOrder::Vector;
        assert!(vector.admits_page(None, [earlier, last], Some(&resume)));
        assert!(!vector.admits_page(None, [earlier], Some(&resume)));
        assert!(!vector.admits_page(None, [], Some(&resume)));
        assert!(!vector.admits_page(None, [last, earlier], None));
        let distance = RankedPageOrder::SpatialDistance;
        assert!(distance.admits_page(None, [last, earlier], None));
        assert!(distance.admits_page(Some(&resume), [earlier], None));
        assert!(!distance.admits_page(Some(&resume), [earlier, last], None));
        assert!(!distance.admits_page(None, [last, earlier, last], None));
        for higher in [
            RankedHitKey { score: F64(1.0), ..earlier },
            RankedHitKey { id: &[2], ..earlier },
            RankedHitKey { place: &[3], ..earlier },
        ] {
            assert!(distance.admits_page(None, [last, higher], None));
            assert!(!distance.admits_page(None, [higher, last], None));
        }
        let region = RankedPageOrder::SpatialRegion;
        assert!(region.admits_page(None, [earlier], Some(&resume)));
        assert!(region.admits_page(None, [last, earlier], None));
        assert!(!region.admits_page(None, [earlier, last, earlier], None));
        assert!(!region.admits_page(Some(&resume), [last], None));
    }

    #[test]
    fn projected_rank_keys_bind_table_cell_score_and_both_address_widths() {
        let table = TableName::new("app", "docs").unwrap();
        let bytes = vec![1; rtdb_schema::model::MAX_KEY_BYTES];
        let oversized = vec![1; rtdb_schema::model::MAX_KEY_BYTES + 1];
        let hit = RankedHitKey { score: F64(0.0), table: None, id: &bytes, place: &bytes, valid_from: 0 };
        let named = RankedHitKey { table: Some(&table), ..hit };
        assert!(RankedPageOrder::Fused.admits_key(named));
        assert!(!RankedPageOrder::Fused.admits_key(hit));
        assert!(!RankedPageOrder::Vector.admits_key(named));
        for bad in [&[][..], oversized.as_slice()] {
            assert!(!RankedPageOrder::Vector.admits_key(RankedHitKey { id: bad, ..hit }));
            assert!(!RankedPageOrder::Vector.admits_key(RankedHitKey { place: bad, ..hit }));
        }
        for score in [1.0, -0.0, f64::INFINITY, f64::NAN] {
            assert!(!RankedPageOrder::SpatialRegion.admits_key(RankedHitKey { score: F64(score), ..hit }));
        }
        let at = RankedPosition {
            table: None, score: F64(0.0), cell: 1, key: rtdb_schema::model::PrimaryKey { prefix: vec![2], suffix: vec![1] },
            version: Version(1), ordinal: 0, valid_from: 0,
        };
        assert!(RankedPageOrder::SpatialRegion.admits_position(&at));
        assert!(!RankedPageOrder::SpatialDistance.admits_position(&at));
    }

    #[test]
    fn projected_continuations_keep_the_native_score_and_tie_order() {
        let table = TableName::new("app", "docs").unwrap();
        let first = RankedHitKey { score: F64(0.5), table: None, id: b"a", place: b"q", valid_from: 1 };
        let second = RankedHitKey { score: F64(0.6), ..first };
        assert!(RankedPageOrder::Text.admits_page(None, [second, first], None));
        assert!(!RankedPageOrder::Text.admits_page(None, [first, second], None));
        assert!(RankedPageOrder::Vector.admits_page(None, [first, second], None));
        assert!(!RankedPageOrder::SpatialDistance.admits_page(None, [first, second], None));
        assert!(RankedPageOrder::SpatialDistance.admits_page(None, [first, RankedHitKey { id: b"b", ..second }], None));
        let one = RankedHitKey { table: Some(&table), ..first };
        let two = RankedHitKey { id: b"b", place: b"p", ..one };
        assert!(RankedPageOrder::Fused.admits_page(None, [two, one], None));
        assert!(!RankedPageOrder::Fused.admits_page(None, [one, two], None));
    }
}

#[cfg(test)]
mod report_tests {
    use super::{F64, Nearness, VectorRoute, VectorServed};

    #[test]
    fn report_words_match_numeric_recall_and_distance_boundaries() {
        let report = |recall, bound| VectorServed {
            route: VectorRoute::Router, mode: Nearness::Approximate { recall: F64(recall) },
            exact: false, bound: F64(bound), examined: 1, beyond: 0, after_approximate: false,
        };
        for recall in [0.0, -0.0, -1.0, 1.0, 1.0_f64.next_up(), f64::INFINITY, f64::NAN] {
            assert!(!report(recall, 0.0).observed_page());
        }
        for bound in [-0.0, 0.0, 2.0, 2.0_f64.next_up(), -f64::from_bits(1), f64::NEG_INFINITY, f64::NAN] {
            assert_eq!(report(f64::from_bits(1), bound).observed_page(), (0.0..=2.0).contains(&bound));
        }
        let mut full = report(1.0, 2.0);
        full.route = VectorRoute::Unknown;
        assert!(!full.answers(None, None));
        full.exact = true;
        assert!(full.answers(None, None));
    }

    #[test]
    fn a_vector_report_binds_explicit_recall_and_proves_exact_coverage() {
        let approximate = |recall| Nearness::Approximate { recall: F64(recall) };
        let mut served = VectorServed {
            route: VectorRoute::Unknown,
            mode: approximate(0.8), exact: false, bound: F64(0.5), examined: 12, beyond: 0,
            after_approximate: false,
        };
        assert!(served.answers(None, None));
        assert!(served.answers(Some(approximate(0.8)), None));
        assert!(!served.answers(Some(approximate(0.9)), None));
        assert!(!served.answers(Some(Nearness::Exact), None));
        // Omitted cells beyond the ceiling make an approximate read exact under it, never without one.
        served.exact = true;
        assert!(served.answers(None, Some(F64(0.4))));
        assert!(!served.answers(None, Some(F64(0.5))));
        assert!(!served.answers(None, None));
        served.beyond = 3;
        assert!(served.answers(None, Some(F64(0.4))));
        served.beyond = 13;
        assert!(!served.answers(None, Some(F64(0.4))));
        served.beyond = 0;
        served.exact = false;
        served.mode = Nearness::Exact;
        assert!(!served.answers(Some(Nearness::Exact), None));
        served.exact = true;
        served.bound = F64(2.0);
        assert!(served.answers(Some(Nearness::Exact), None));
        assert!(!served.answers(None, None));
        served.beyond = 1;
        assert!(!served.answers(Some(Nearness::Exact), None), "only a ceiling excludes candidates");
    }

    #[test]
    fn exact_and_full_recall_bind_different_requests_and_the_same_closed_ceiling() {
        let full = Nearness::Approximate { recall: F64(1.0) };
        let report = VectorServed {
            route: VectorRoute::Flat, mode: full, exact: true, bound: F64(f64::from_bits(1)),
            examined: 1, beyond: 1, after_approximate: false,
        };
        assert!(report.answers(Some(full), Some(F64(-0.0))));
        assert!(!report.answers(Some(full), Some(report.bound)));
        assert!(!report.answers(Some(Nearness::Exact), Some(F64(0.0))));
        assert!(!report.answers(Some(full), None));
        let exact = VectorServed { mode: Nearness::Exact, ..report };
        assert!(exact.answers(Some(Nearness::Exact), Some(F64(0.0))));
        assert!(!exact.answers(Some(full), Some(F64(0.0))));
        let zero = VectorServed { bound: F64(-0.0), ..report };
        assert!(!zero.answers(Some(full), Some(F64(0.0))));
    }

    #[test]
    fn only_a_routed_page_can_resume_approximate_results() {
        let mut report = VectorServed {
            route: VectorRoute::Unknown, mode: Nearness::Approximate { recall: F64(0.8) },
            exact: true, bound: F64(2.0), examined: 1, beyond: 0, after_approximate: false,
        };
        assert!(report.answers(None, None));
        assert!(!report.observed_page());
        report.route = VectorRoute::Flat;
        assert!(report.observed_page());
        report.after_approximate = true;
        assert!(!report.observed_page());
        assert!(!report.answers(None, None));
        report.route = VectorRoute::Router;
        assert!(report.answers(None, None));
        assert!(report.observed_page());
    }
}
