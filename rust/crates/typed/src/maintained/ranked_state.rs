//! Unified native RTDB exact ranked state, indexed seeding, incremental maintenance,
//! and refill protocol across all five exact ranked families:
//!
//! * `Spatial` (`Within`, `Intersects`, `Near`, `Knn`)
//! * `Vector` (explicitly exact cosine distance, `Nearness::Exact` / `recall == 1.0`)
//! * `Text` (exact pattern-free BM25 under `Exact` or `PublishedEpoch` corpus statistics)
//! * `Fused` (exact weighted RRF over `2..=32` exact vector/text legs)
//! * `Joined` (partner-aware exact ranked join guard over a left exact ranked state)
//!
//! Seeding and refill operate exclusively over native RTDB indexed queries (`Shape::Spatial`,
//! `Shape::Vector`, `Shape::Text`, and `Shape::Describe` for joined partner schema binding) at
//! one held consistent cut, projecting only the minimal columns required by output, predicates,
//! scoring, vector ceilings, and join keys — never scanning base tables with `Shape::Rows` /
//! `Projection::All` and imposing no artificial row-count cliff.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;

use sha2::{Digest, Sha256};

use crate::{
    filter::{Column, Filter, Predicate, ValidSelect},
    index_projection::projection as index_projection_of,
    model::{F32, F64, MAX_ANSWER_ROWS, Row, TableDef, TableName, TextAnalyzer, ValidTime, Value},
    query::{
        MAX_FUSE_COMPONENTS, MAX_FUSE_WINDOW, Nearness, Projection, Query, Rank, RankedCursor,
        RankedPage, Shape, SpatialArea, SpatialRowScorer, Staged, VectorServed,
    },
    read::{AdapterOrigin, AdapterRow, Described},
};

use super::{
    fused_top_k::{
        FusedLeg, FusedLegChange, FusedLegKind, FusedTopEntry, FusedTopKStep, JoinedPartnerChange,
        MaintainedExactFusedTopK, MaintainedRankedJoinGuard, PartnerGuardStep,
    },
    text_top_k::{
        ExactTextChange, ExactTextStep, MaintainedExactTextTopK, TextCorpusMode, TextQuery,
        TextRowAnalysis, TextStatistics, TextTermSpec, analyze_text_row, score_text_candidate,
        stored_text_entry_extra_size, text_candidate_overhead_bytes,
    },
    top_k::{
        ExactVectorCounter, MAX_MAINTAINED_TOP_K, MaintainedTopK, PriorRowState,
        RankedIndexVersion, RankedKey, RankedRowKey, RefillReason, TopKChange, TopKOrder, TopKStep,
        checked_entry_bytes,
    },
    vector_top_k::{
        ExactVectorChange, ExactVectorStep, MaintainedExactVectorTopK, VectorRowState,
        exact_cosine_distance, exact_vector_state_from_stored,
    },
};

/// Upper bound on continuation pages fetched for one leg during seeding or refill
/// (protects sparse spatial region cuts from unbounded loops).
pub const MAX_SEED_PAGES: usize = 64;

/// Default initial page reservation tranche (64 KiB) so small ranked watches do not
/// over-reserve the entire memory account before fetching a page.
pub const INITIAL_SEED_PAGE_BYTES: u64 = 64 * 1024;

/// Default initial page reservation tranche (16 KiB) for partner `Shape::Describe` probes.
pub const INITIAL_DESCRIBE_PAGE_BYTES: u64 = 16 * 1024;

/// Maximum ranked hits one non-spatial RTDB ranked page returns (`MAX_RANKED_HITS`).
const RANKED_PAGE_LIMIT: usize = MAX_FUSE_WINDOW as usize;

/// Canonical `(row, origin)` entry preserved inside native maintained ranked state so
/// callers retain row commit provenance (`_pos`) without side maps or re-reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RankedEntry<R = Row> {
    pub row: R,
    pub origin: AdapterOrigin,
}

impl RankedEntry<Row> {
    /// Conservative held memory of this entry (row payload plus origin metadata).
    pub fn held_bytes(&self) -> u64 {
        (self.row.held_bytes() as u64).saturating_add(std::mem::size_of::<AdapterOrigin>() as u64)
    }
}

/// Minimal projection specification for a maintained ranked watch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RankedProjection {
    /// Columns required by the caller's rendered output. Internal filter, scoring,
    /// vector-ceiling, and join-key columns are unioned automatically per table and
    /// stripped on [`MaintainedRankedState::snapshot_answer`].
    pub output: Projection,
}

impl RankedProjection {
    pub fn all() -> Self {
        Self { output: Projection::All }
    }

    pub fn columns(columns: BTreeSet<String>) -> Self {
        Self { output: Projection::Columns(columns) }
    }
}

/// Column selector for a ranked-join key (supporting `_id`, `_place`, or any declared field).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JoinKeyColumn {
    Id,
    Place,
    Field(String),
}

impl JoinKeyColumn {
    pub fn value(&self, row: &Row) -> Option<Value> {
        let value = match self {
            Self::Id => Value::Id(row.id.clone()),
            Self::Place => Value::Binary(row.place.clone()),
            Self::Field(name) => row.columns.get(name).cloned().unwrap_or(Value::Null),
        };
        (!value.is_null()).then_some(value)
    }

    fn declared_field(&self) -> Option<&str> {
        match self {
            Self::Field(name) => Some(name.as_str()),
            Self::Id | Self::Place => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpatialLegSpec {
    pub predicate: Predicate,
    pub index: String,
    pub column: String,
    pub area: SpatialArea,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VectorLegSpec {
    pub predicate: Predicate,
    pub index: String,
    pub column: String,
    pub query_vector: Vec<F32>,
    pub within: Option<F64>,
    pub tracks_counters: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TextLegSpec {
    pub predicate: Predicate,
    pub index: String,
    pub column: String,
    pub analyzer: TextAnalyzer,
    pub query_text: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FusedLegSpecKind {
    Vector(VectorLegSpec),
    Text(TextLegSpec),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FusedLegSpec {
    pub weight: F64,
    pub kind: FusedLegSpecKind,
}

impl FusedLegSpec {
    pub fn predicate(&self) -> &Predicate {
        match &self.kind {
            FusedLegSpecKind::Vector(v) => &v.predicate,
            FusedLegSpecKind::Text(t) => &t.predicate,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JoinedPartnerSpec {
    pub predicate: Predicate,
    pub left_key_column: JoinKeyColumn,
    pub right_key_column: JoinKeyColumn,
    /// Optional index name on the partner table whose projection identity is bound;
    /// when `None`, binds a canonical digest of the partner `TableDef`.
    pub right_index: Option<String>,
}

/// Complete declarative specification of a native exact maintained ranked state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RankedStateSpec {
    Spatial {
        leg: SpatialLegSpec,
        limit: usize,
        lookahead: usize,
        projection: RankedProjection,
    },
    Vector {
        leg: VectorLegSpec,
        limit: usize,
        lookahead: usize,
        projection: RankedProjection,
    },
    Text {
        leg: TextLegSpec,
        limit: usize,
        lookahead: usize,
        projection: RankedProjection,
    },
    Fused {
        legs: Vec<FusedLegSpec>,
        limit: usize,
        lookahead: usize,
        require_all: bool,
        projection: RankedProjection,
    },
    Joined {
        left: Box<RankedStateSpec>,
        partner: JoinedPartnerSpec,
    },
}

impl RankedStateSpec {
    /// Validate limits, projections, predicates, vector/spatial/text parameters, and nesting.
    pub fn validate(&self) -> Result<(), RefillReason> {
        match self {
            Self::Spatial { leg, limit, lookahead, projection } => {
                validate_window(*limit, *lookahead)?;
                validate_projection(&projection.output)?;
                validate_predicate(&leg.predicate)?;
                SpatialRowScorer::new(&leg.area, &leg.column)
                    .map_err(|_| RefillReason::InvalidSeed)?;
                Ok(())
            }
            Self::Vector { leg, limit, lookahead, projection } => {
                validate_window(*limit, *lookahead)?;
                validate_projection(&projection.output)?;
                validate_vector_leg(leg)
            }
            Self::Text { leg, limit, lookahead, projection } => {
                validate_window(*limit, *lookahead)?;
                validate_projection(&projection.output)?;
                validate_text_leg(leg)
            }
            Self::Fused { legs, limit, lookahead, projection, .. } => {
                if !(2..=MAX_FUSE_COMPONENTS).contains(&legs.len())
                    || *limit == 0
                    || *limit > RANKED_PAGE_LIMIT
                    || *lookahead == 0
                {
                    return Err(RefillReason::InvalidSeed);
                }
                if RANKED_PAGE_LIMIT
                    .checked_add(*lookahead)
                    .is_none_or(|cap| cap > MAX_MAINTAINED_TOP_K)
                {
                    return Err(RefillReason::MemoryBound);
                }
                validate_projection(&projection.output)?;
                if legs.iter().any(|leg| !leg.weight.0.is_finite() || leg.weight.0 < 0.0)
                    || legs.iter().all(|leg| leg.weight.0 == 0.0)
                {
                    return Err(RefillReason::InvalidSeed);
                }
                for leg in legs {
                    match &leg.kind {
                        FusedLegSpecKind::Vector(v) => validate_vector_leg(v)?,
                        FusedLegSpecKind::Text(t) => validate_text_leg(t)?,
                    }
                }
                Ok(())
            }
            Self::Joined { left, partner } => {
                if matches!(left.as_ref(), Self::Joined { .. }) {
                    return Err(RefillReason::InvalidSeed);
                }
                left.validate()?;
                validate_predicate(&partner.predicate)?;
                Ok(())
            }
        }
    }

    pub fn output_projection(&self) -> &Projection {
        match self {
            Self::Spatial { projection, .. }
            | Self::Vector { projection, .. }
            | Self::Text { projection, .. }
            | Self::Fused { projection, .. } => &projection.output,
            Self::Joined { left, .. } => left.output_projection(),
        }
    }

    /// Minimal projection fetched and retained for `leg_index`.
    ///
    /// For fused legs sharing one table, returns the per-table union of required columns
    /// across all legs targeting that table so overlapping row images agree bit-for-bit
    /// without widening to `Projection::All`.
    pub fn effective_projection_for_leg(&self, leg_index: usize) -> Option<Projection> {
        self.effective_projection_with_extra(leg_index, None)
    }

    fn effective_projection_with_extra(
        &self,
        leg_index: usize,
        extra_field: Option<&str>,
    ) -> Option<Projection> {
        match self {
            Self::Spatial { leg, projection, .. } if leg_index == 0 => {
                Some(build_effective_projection(
                    &projection.output,
                    std::iter::once(&leg.predicate),
                    [leg.column.as_str()].into_iter().chain(extra_field),
                ))
            }
            Self::Vector { leg, projection, .. } if leg_index == 0 => {
                Some(build_effective_projection(
                    &projection.output,
                    std::iter::once(&leg.predicate),
                    [leg.column.as_str()].into_iter().chain(extra_field),
                ))
            }
            Self::Text { leg, projection, .. } if leg_index == 0 => {
                Some(build_effective_projection(
                    &projection.output,
                    std::iter::once(&leg.predicate),
                    [leg.column.as_str()].into_iter().chain(extra_field),
                ))
            }
            Self::Fused { legs, projection, .. } => {
                let target_table = &legs.get(leg_index)?.predicate().table;
                let same_table_legs: Vec<&FusedLegSpec> = legs
                    .iter()
                    .filter(|leg| &leg.predicate().table == target_table)
                    .collect();
                let predicates = same_table_legs.iter().map(|leg| leg.predicate());
                let columns = same_table_legs
                    .iter()
                    .map(|leg| match &leg.kind {
                        FusedLegSpecKind::Vector(v) => v.column.as_str(),
                        FusedLegSpecKind::Text(t) => t.column.as_str(),
                    })
                    .chain(extra_field);
                Some(build_effective_projection(&projection.output, predicates, columns))
            }
            Self::Joined { left, partner } => {
                left.effective_projection_with_extra(leg_index, partner.left_key_column.declared_field())
            }
            _ => None,
        }
    }

    /// Every `(table, places)` selected by this ranked spec (including the joined partner table).
    /// Useful for constructing feed subscriptions (`sys.catalog` should be added by the caller).
    pub fn watched_predicates(&self) -> Vec<&Predicate> {
        let mut out = Vec::new();
        self.collect_predicates(&mut out);
        out
    }

    fn collect_predicates<'a>(&'a self, out: &mut Vec<&'a Predicate>) {
        match self {
            Self::Spatial { leg, .. } => out.push(&leg.predicate),
            Self::Vector { leg, .. } => out.push(&leg.predicate),
            Self::Text { leg, .. } => out.push(&leg.predicate),
            Self::Fused { legs, .. } => {
                for leg in legs {
                    out.push(leg.predicate());
                }
            }
            Self::Joined { left, partner } => {
                left.collect_predicates(out);
                out.push(&partner.predicate);
            }
        }
    }
}

/// Kind of native RTDB read requested by [`RankedSeedStep::Read`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RankedSeedReadKind {
    /// Indexed ranked read (`Shape::Spatial`, `Shape::Vector`, or `Shape::Text`); feed result
    /// into [`RankedSeedSession::ingest_ranked_page`].
    RankedPage,
    /// Partner table schema probe (`Shape::Describe`); feed result into
    /// [`RankedSeedSession::ingest_describe`].
    PartnerDescribe,
}

/// Next step required to seed or refill a [`MaintainedRankedState`] at one held consistent cut.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RankedSeedStep {
    Read {
        leg_index: usize,
        kind: RankedSeedReadKind,
        query: Query,
        /// Remaining session memory headroom (`max_bytes - retained_bytes`), enabling callers
        /// to reserve memory BEFORE issuing the page read.
        max_page_bytes: u64,
    },
    Ready,
}

enum SeedLegState {
    Spatial {
        leg: SpatialLegSpec,
        scorer: SpatialRowScorer,
        projection: Projection,
        limit: usize,
        lookahead: usize,
        page_limit: u32,
        after: Option<RankedCursor>,
        pages_fetched: usize,
        version: Option<RankedIndexVersion>,
        seen: BTreeSet<RankedRowKey>,
        items: Vec<(RankedRowKey, Rank, RankedEntry<Row>)>,
        unseen_cutoff: Option<(Rank, RankedRowKey)>,
        exhausted: bool,
        done: bool,
    },
    Vector {
        leg: VectorLegSpec,
        query_f32: Vec<f32>,
        projection: Projection,
        limit: usize,
        lookahead: usize,
        page_limit: u32,
        after: Option<RankedCursor>,
        pages_fetched: usize,
        version: Option<RankedIndexVersion>,
        served: Option<VectorServed>,
        seen: BTreeSet<RankedRowKey>,
        items: Vec<(RankedRowKey, F64, RankedEntry<Row>)>,
        unseen_cutoff: Option<(F64, RankedRowKey)>,
        exhausted: bool,
        done: bool,
    },
    Text {
        leg: TextLegSpec,
        query: TextQuery,
        terms: Vec<TextTermSpec>,
        projection: Projection,
        limit: usize,
        lookahead: usize,
        page_limit: u32,
        after: Option<RankedCursor>,
        pages_fetched: usize,
        version: Option<RankedIndexVersion>,
        mode: Option<TextCorpusMode>,
        statistics: Option<TextStatistics>,
        seen: BTreeSet<RankedRowKey>,
        items: Vec<(RankedRowKey, super::text_top_k::TextCandidate, RankedEntry<Row>)>,
        unseen_cutoff: Option<(F64, RankedRowKey)>,
        exhausted: bool,
        done: bool,
    },
    PartnerDescribe {
        partner: JoinedPartnerSpec,
        version: Option<RankedIndexVersion>,
        done: bool,
    },
}

impl SeedLegState {
    fn is_done(&self) -> bool {
        match self {
            Self::Spatial { done, .. }
            | Self::Vector { done, .. }
            | Self::Text { done, .. }
            | Self::PartnerDescribe { done, .. } => *done,
        }
    }

    fn clear(&mut self) {
        match self {
            Self::Spatial { seen, items, unseen_cutoff, done, .. } => {
                seen.clear();
                items.clear();
                *unseen_cutoff = None;
                *done = false;
            }
            Self::Vector { seen, items, unseen_cutoff, done, .. } => {
                seen.clear();
                items.clear();
                *unseen_cutoff = None;
                *done = false;
            }
            Self::Text { seen, items, unseen_cutoff, done, .. } => {
                seen.clear();
                items.clear();
                *unseen_cutoff = None;
                *done = false;
            }
            Self::PartnerDescribe { version, done, .. } => {
                *version = None;
                *done = false;
            }
        }
    }

    fn next_read(&self) -> (RankedSeedReadKind, Query) {
        match self {
            Self::Spatial { leg, projection, page_limit, after, .. } => (
                RankedSeedReadKind::RankedPage,
                Query {
                    predicate: leg.predicate.clone(),
                    shape: Shape::Spatial {
                        index: leg.index.clone(),
                        area: leg.area.clone(),
                        project: projection.clone(),
                        limit: *page_limit,
                        after: after.clone(),
                    },
                    staged: Staged::default(),
                    section_after: None,
                },
            ),
            Self::Vector { leg, projection, page_limit, after, .. } => (
                RankedSeedReadKind::RankedPage,
                Query {
                    predicate: leg.predicate.clone(),
                    shape: Shape::Vector {
                        index: leg.index.clone(),
                        vector: leg.query_vector.clone(),
                        near: Some(Nearness::Exact),
                        project: projection.clone(),
                        limit: *page_limit,
                        after: after.clone(),
                        within: leg.within,
                    },
                    staged: Staged::default(),
                    section_after: None,
                },
            ),
            Self::Text { leg, projection, page_limit, after, .. } => (
                RankedSeedReadKind::RankedPage,
                Query {
                    predicate: leg.predicate.clone(),
                    shape: Shape::Text {
                        index: leg.index.clone(),
                        query: leg.query_text.clone(),
                        project: projection.clone(),
                        limit: *page_limit,
                        after: after.clone(),
                    },
                    staged: Staged::default(),
                    section_after: None,
                },
            ),
            Self::PartnerDescribe { partner, .. } => (
                RankedSeedReadKind::PartnerDescribe,
                Query {
                    predicate: Predicate {
                        table: partner.predicate.table.clone(),
                        places: BTreeSet::new(),
                        families: BTreeSet::new(),
                        valid: ValidSelect::All,
                        filter: None,
                    },
                    shape: Shape::Describe,
                    staged: Staged::default(),
                    section_after: None,
                },
            ),
        }
    }
}

/// Pure, sans-IO state machine driving native indexed seeding and refill for any
/// [`RankedStateSpec`] at one held consistent cut under a strict `max_bytes` ceiling.
pub struct RankedSeedSession {
    spec: RankedStateSpec,
    max_bytes: u64,
    retained_bytes: u64,
    legs: Vec<SeedLegState>,
}

impl RankedSeedSession {
    pub fn new(spec: RankedStateSpec, max_bytes: u64) -> Result<Self, RefillReason> {
        spec.validate()?;
        let mut legs = Vec::new();
        build_seed_legs(&spec, None, &mut legs)?;
        Ok(Self { spec, max_bytes, retained_bytes: 0, legs })
    }

    pub fn spec(&self) -> &RankedStateSpec {
        &self.spec
    }

    pub fn max_bytes(&self) -> u64 {
        self.max_bytes
    }

    pub fn retained_bytes(&self) -> u64 {
        self.retained_bytes
    }

    pub fn remaining_bytes(&self) -> u64 {
        self.max_bytes.saturating_sub(self.retained_bytes)
    }

    /// Tighten the session's byte ceiling after a live quota reduction.
    ///
    /// If already-retained seed buffers exceed `next_max_bytes`, all buffered rows are
    /// immediately cleared and `Err(RefillReason::MemoryBound)` is returned.
    pub fn tighten_max_bytes(&mut self, next_max_bytes: u64) -> Result<(), RefillReason> {
        self.max_bytes = self.max_bytes.min(next_max_bytes);
        if self.retained_bytes > self.max_bytes {
            self.clear();
            return Err(RefillReason::MemoryBound);
        }
        Ok(())
    }

    /// Suggest a bounded pre-fetch byte tranche for the next page on `leg_index`,
    /// never exceeding `remaining_cap.min(self.remaining_bytes())` and avoiding
    /// over-reserving the full account on small or sparse watches.
    pub fn suggested_page_bytes(&self, leg_index: usize, remaining_cap: u64) -> u64 {
        let cap = remaining_cap.min(self.remaining_bytes());
        if cap == 0 {
            return 0;
        }
        let Some(leg) = self.legs.get(leg_index) else {
            return INITIAL_SEED_PAGE_BYTES.min(cap);
        };
        let (remaining_rows, observed_items) = match leg {
            SeedLegState::PartnerDescribe { .. } => {
                return INITIAL_DESCRIBE_PAGE_BYTES.min(cap);
            }
            SeedLegState::Spatial { limit, lookahead, items, .. } => {
                let target = limit.saturating_add(*lookahead).saturating_add(1);
                (target.saturating_sub(items.len()).max(1), items.len())
            }
            SeedLegState::Vector { limit, lookahead, items, .. } => {
                let target = limit.saturating_add(*lookahead).saturating_add(1);
                (target.saturating_sub(items.len()).max(1), items.len())
            }
            SeedLegState::Text { limit, lookahead, items, .. } => {
                let target = limit.saturating_add(*lookahead).saturating_add(1);
                (target.saturating_sub(items.len()).max(1), items.len())
            }
        };
        if observed_items == 0 || self.retained_bytes == 0 {
            return INITIAL_SEED_PAGE_BYTES.min(cap);
        }
        let total_items: usize = self.legs.iter().map(|leg| match leg {
            SeedLegState::Spatial { items, .. } => items.len(),
            SeedLegState::Vector { items, .. } => items.len(),
            SeedLegState::Text { items, .. } => items.len(),
            SeedLegState::PartnerDescribe { .. } => 0,
        }).sum();
        if total_items == 0 {
            return INITIAL_SEED_PAGE_BYTES.min(cap);
        }
        let avg_row = (self.retained_bytes / (total_items as u64)).max(512);
        let estimated = avg_row
            .saturating_mul(remaining_rows as u64)
            .saturating_add(4 * 1024);
        estimated.clamp(INITIAL_DESCRIBE_PAGE_BYTES.min(cap), cap)
    }

    /// Checked estimate of additional bytes [`Self::finish`] will allocate beyond
    /// [`Self::retained_bytes`] (e.g., fused top-k window metadata and joined partner
    /// guard keys) so callers can pre-reserve before calling `finish()`.
    pub fn estimated_finish_bytes(&self) -> Result<u64, RefillReason> {
        let mut extra = match &self.spec {
            RankedStateSpec::Spatial { .. }
            | RankedStateSpec::Vector { .. }
            | RankedStateSpec::Text { .. } => 0u64,
            RankedStateSpec::Fused { legs, limit, .. } => {
                let per_entry = u64::try_from(
                    std::mem::size_of::<FusedTopEntry<RankedEntry<Row>>>()
                        .checked_add(legs.len().checked_mul(std::mem::size_of::<Option<u32>>()).ok_or(RefillReason::MemoryBound)?)
                        .and_then(|n| n.checked_add(128))
                        .ok_or(RefillReason::MemoryBound)?,
                )
                .map_err(|_| RefillReason::MemoryBound)?;
                // Account for `current_window` and `current_top` slot metadata (2 * limit).
                let slots = u64::try_from(limit.checked_mul(2).ok_or(RefillReason::MemoryBound)?)
                    .map_err(|_| RefillReason::MemoryBound)?;
                slots.checked_mul(per_entry).ok_or(RefillReason::MemoryBound)?
            }
            RankedStateSpec::Joined { left, partner } => {
                let left_extra = match left.as_ref() {
                    RankedStateSpec::Fused { legs, limit, .. } => {
                        let per_entry = u64::try_from(
                            std::mem::size_of::<FusedTopEntry<RankedEntry<Row>>>()
                                .checked_add(legs.len().checked_mul(std::mem::size_of::<Option<u32>>()).ok_or(RefillReason::MemoryBound)?)
                                .and_then(|n| n.checked_add(128))
                                .ok_or(RefillReason::MemoryBound)?,
                        )
                        .map_err(|_| RefillReason::MemoryBound)?;
                        let slots = u64::try_from(limit.checked_mul(2).ok_or(RefillReason::MemoryBound)?)
                            .map_err(|_| RefillReason::MemoryBound)?;
                        slots.checked_mul(per_entry).ok_or(RefillReason::MemoryBound)?
                    }
                    _ => 0u64,
                };
                let mut distinct_keys = BTreeSet::new();
                for leg in &self.legs {
                    match leg {
                        SeedLegState::Spatial { items, .. } => {
                            for (_, _, entry) in items {
                                if let Some(v) = partner.left_key_column.value(&entry.row) {
                                    distinct_keys.insert(v);
                                }
                            }
                        }
                        SeedLegState::Vector { items, .. } => {
                            for (_, _, entry) in items {
                                if let Some(v) = partner.left_key_column.value(&entry.row) {
                                    distinct_keys.insert(v);
                                }
                            }
                        }
                        SeedLegState::Text { items, .. } => {
                            for (_, _, entry) in items {
                                if let Some(v) = partner.left_key_column.value(&entry.row) {
                                    distinct_keys.insert(v);
                                }
                            }
                        }
                        SeedLegState::PartnerDescribe { .. } => {}
                    }
                }
                let mut key_bytes = 0u64;
                for value in &distinct_keys {
                    let b = u64::try_from(value.held_bytes())
                        .map_err(|_| RefillReason::MemoryBound)?
                        .checked_add(64)
                        .ok_or(RefillReason::MemoryBound)?;
                    key_bytes = key_bytes.checked_add(b).ok_or(RefillReason::MemoryBound)?;
                }
                left_extra.checked_add(key_bytes).ok_or(RefillReason::MemoryBound)?
            }
        };
        extra = extra.checked_add(64).ok_or(RefillReason::MemoryBound)?;
        Ok(extra)
    }

    /// Return the next native RTDB read required at the held cut, or [`RankedSeedStep::Ready`].
    pub fn next_step(&self) -> RankedSeedStep {
        for (leg_index, leg) in self.legs.iter().enumerate() {
            if !leg.is_done() {
                let (kind, query) = leg.next_read();
                return RankedSeedStep::Read {
                    leg_index,
                    kind,
                    query,
                    max_page_bytes: self.remaining_bytes(),
                };
            }
        }
        RankedSeedStep::Ready
    }

    /// Release every buffered row immediately (used on memory refusal or cancellation).
    pub fn clear(&mut self) {
        for leg in &mut self.legs {
            leg.clear();
        }
        self.retained_bytes = 0;
    }

    /// Ingest the partner `Shape::Describe` answer for a `Joined` watch.
    pub fn ingest_describe(
        &mut self,
        leg_index: usize,
        described: &Described,
    ) -> Result<(), RefillReason> {
        let Some(SeedLegState::PartnerDescribe { partner, done, .. }) =
            self.legs.get(leg_index)
        else {
            self.clear();
            return Err(RefillReason::InvalidSeed);
        };
        if *done {
            self.clear();
            return Err(RefillReason::InvalidSeed);
        }
        if described.def.table != partner.predicate.table
            || described.def.valid_time
            || described.def.expires
        {
            self.clear();
            return Err(RefillReason::IndexVersionChanged);
        }
        let Some(identity) = partner_schema_identity(described, partner.right_index.as_deref()) else {
            self.clear();
            return Err(RefillReason::IndexVersionChanged);
        };
        let meta_bytes = u64::try_from(std::mem::size_of::<RankedIndexVersion>())
            .map_err(|_| RefillReason::MemoryBound)?;
        let next_retained = match admit_bytes(self.retained_bytes, meta_bytes, self.max_bytes) {
            Ok(next) => next,
            Err(reason) => {
                self.clear();
                return Err(reason);
            }
        };
        let Some(SeedLegState::PartnerDescribe { version, done, .. }) =
            self.legs.get_mut(leg_index)
        else {
            unreachable!("validated PartnerDescribe leg above");
        };
        *version = Some(RankedIndexVersion {
            table_generation: 0,
            projection_identity: identity,
            router_generation: None,
        });
        *done = true;
        self.retained_bytes = next_retained;
        Ok(())
    }

    /// Ingest one native RTDB indexed ranked page (`Shape::Spatial`, exact `Shape::Vector`,
    /// or exact pattern-free `Shape::Text`) at the held cut.
    ///
    /// Enforces disclosure-safe `RankedPage.meta`, index-version consistency across pages,
    /// unit/valid-time/expiry clearness, exact score agreement, and pre-insertion memory bounds.
    pub fn ingest_ranked_page(
        &mut self,
        leg_index: usize,
        page: RankedPage<AdapterRow>,
        vector_served: Option<VectorServed>,
    ) -> Result<(), RefillReason> {
        let Some(meta) = page.meta else {
            self.clear();
            return Err(RefillReason::IndexVersionChanged);
        };
        let Some(leg) = self.legs.get_mut(leg_index) else {
            self.clear();
            return Err(RefillReason::InvalidSeed);
        };
        if leg.is_done() {
            self.clear();
            return Err(RefillReason::InvalidSeed);
        }

        let max_bytes = self.max_bytes;
        let retained = self.retained_bytes;

        match ingest_ranked_page_inner(
            leg,
            &meta,
            page.rows,
            page.resume,
            vector_served,
            retained,
            max_bytes,
        ) {
            Ok(next_retained) => {
                self.retained_bytes = next_retained;
                Ok(())
            }
            Err(reason) => {
                self.clear();
                Err(reason)
            }
        }
    }

    /// Finalize a completed seed session into a live [`MaintainedRankedState`] by moving
    /// all retained rows (zero per-leg row clones).
    pub fn finish(self) -> Result<MaintainedRankedState, RefillReason> {
        if !matches!(self.next_step(), RankedSeedStep::Ready) {
            return Err(RefillReason::InvalidSeed);
        }
        let max_bytes = self.max_bytes;
        let spec = self.spec;
        let mut legs = self.legs.into_iter();
        let inner = build_inner_from_seed(&spec, max_bytes, &mut legs)?;
        if legs.next().is_some() {
            return Err(RefillReason::InvalidSeed);
        }
        if inner.checked_retained_bytes()? > max_bytes {
            return Err(RefillReason::MemoryBound);
        }
        let fingerprint = compute_answer_fingerprint(&inner, spec.output_projection());
        Ok(MaintainedRankedState {
            spec,
            max_bytes,
            inner,
            cached_fingerprint: fingerprint,
            poisoned: None,
        })
    }
}

/// 32-byte canonical digest of a [`MaintainedRankedState`]'s observable top-`limit` answer
/// (including order, scores, origins, output-projected columns, truncation, and served counters).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RankedAnswerFingerprint([u8; 32]);

impl RankedAnswerFingerprint {
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

/// One admitted typed change event delivered to [`MaintainedRankedState::step_page`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RankedChangeEvent {
    Put {
        table: TableName,
        after: RankedEntry<Row>,
        /// Readable prior row image(s) from `FeedProjection::Full` (empty on brand-new insert,
        /// one prior row on update or cross-place move, >1 on ambiguous multi-slice).
        before: Vec<Row>,
    },
    Delete {
        table: TableName,
        place: Vec<u8>,
        id: Vec<u8>,
        /// Readable prior row image(s) from `FeedProjection::Full` (empty or mismatched signals
        /// a before-image gap and forces [`RefillReason::MissingPriorImage`]).
        before: Vec<Row>,
    },
    /// Key-only notification without full row images (forces [`RefillReason::MissingPriorImage`]).
    Touched {
        table: TableName,
        place: Vec<u8>,
    },
    /// Schema/index redefinition on `table` (forces [`RefillReason::IndexVersionChanged`]).
    Schema {
        table: TableName,
    },
    /// Erasure event or erased address (forces [`RefillReason::ErasureInvalidated`]).
    Erased {
        table: Option<TableName>,
    },
}

/// One committed transaction group in a [`RankedChangePage`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RankedCommitGroup {
    /// True iff this commit group carries clear erasure status (no erasures or unknown status).
    pub erasure_clear: bool,
    pub events: Vec<RankedChangeEvent>,
}

/// One ordered change page stepped into [`MaintainedRankedState::step_page`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RankedChangePage {
    pub restored: bool,
    pub groups: Vec<RankedCommitGroup>,
}

/// Outcome of stepping [`MaintainedRankedState::step_page`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RankedStateStep {
    /// Observable top-`limit` answer, truncation, and counters are completely unchanged.
    Quiet,
    /// Observable top-`limit` answer, truncation, or counters changed; carries O(1) updated digest.
    Changed {
        fingerprint: RankedAnswerFingerprint,
    },
    /// Maintenance ended and all retained state has been zeroed; caller must refill natively.
    NeedsRefill(RefillReason),
}

/// Complete materialised top-`limit` snapshot emitted by [`MaintainedRankedState::snapshot_answer`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RankedSnapshot<R = Row> {
    Spatial {
        entries: Vec<(RankedEntry<R>, F64)>,
        truncated: bool,
    },
    Vector {
        entries: Vec<(RankedEntry<R>, F64)>,
        truncated: bool,
        served: ExactVectorCounter,
    },
    Text {
        entries: Vec<(RankedEntry<R>, F64)>,
        truncated: bool,
        mode: TextCorpusMode,
        statistics: TextStatistics,
    },
    Fused {
        /// Pre-`require_all` top-`limit` fused window (ordered by `RankOrder::Fused`),
        /// matching RTDB `fuse_rank` before host `require_all` filtering so direct-answer
        /// delivery preserves exact `observe_fact_content` / `txn.admit_read` parity (`F06-01`).
        entries: Vec<FusedTopEntry<RankedEntry<R>>>,
        /// True iff pre-`require_all` fused candidates exceeded `limit`.
        pre_require_all_truncated: bool,
        leg_truncated: Vec<bool>,
        leg_served: Vec<Option<ExactVectorCounter>>,
    },
    JoinedLeft {
        left: Box<RankedSnapshot<R>>,
        left_complete: bool,
    },
}

struct FusedCeiling {
    table: TableName,
    column: String,
    query: Vec<f32>,
    within: F64,
}

enum FusedLegRuntime {
    Vector {
        leg: VectorLegSpec,
        query_f32: Vec<f32>,
        projection: Projection,
    },
    Text {
        leg: TextLegSpec,
        query: TextQuery,
        terms: Vec<TextTermSpec>,
        projection: Projection,
    },
}

enum RankedInner {
    Spatial {
        leg: SpatialLegSpec,
        scorer: SpatialRowScorer,
        projection: Projection,
        index_version: RankedIndexVersion,
        operator: MaintainedTopK<Rank, RankedRowKey, RankedEntry<Row>>,
    },
    Vector {
        leg: VectorLegSpec,
        query_f32: Vec<f32>,
        projection: Projection,
        operator: MaintainedExactVectorTopK<RankedEntry<Row>>,
    },
    Text {
        leg: TextLegSpec,
        query: TextQuery,
        terms: Vec<TextTermSpec>,
        projection: Projection,
        operator: MaintainedExactTextTopK<RankedEntry<Row>>,
    },
    Fused {
        legs: Vec<FusedLegRuntime>,
        ceilings: Vec<FusedCeiling>,
        operator: MaintainedExactFusedTopK<RankedEntry<Row>>,
    },
    Joined {
        left: Box<RankedInner>,
        partner: JoinedPartnerSpec,
        guard: MaintainedRankedJoinGuard,
    },
}

impl RankedInner {
    fn checked_retained_bytes(&self) -> Result<u64, RefillReason> {
        match self {
            Self::Spatial { operator, .. } => Ok(operator.retained_bytes()),
            Self::Vector { operator, .. } => Ok(operator.retained_bytes()),
            Self::Text { operator, .. } => Ok(operator.retained_bytes()),
            Self::Fused { operator, .. } => operator.retained_bytes_checked(ranked_entry_row_bytes),
            Self::Joined { left, guard, .. } => left
                .checked_retained_bytes()?
                .checked_add(guard.retained_bytes_checked()?)
                .ok_or(RefillReason::MemoryBound),
        }
    }

    fn retained_bytes(&self) -> u64 {
        self.checked_retained_bytes().unwrap_or(u64::MAX)
    }

    fn is_complete(&self) -> bool {
        match self {
            Self::Spatial { operator, .. } => operator.is_complete(),
            Self::Vector { operator, .. } => operator.is_complete(),
            Self::Text { operator, .. } => operator.is_complete(),
            Self::Fused { operator, .. } => operator.all_legs_complete(),
            Self::Joined { left, .. } => left.is_complete(),
        }
    }

    fn truncated(&self) -> bool {
        match self {
            Self::Spatial { operator, .. } => operator.truncated(),
            Self::Vector { operator, .. } => operator.truncated(),
            Self::Text { operator, .. } => operator.truncated(),
            Self::Fused { operator, .. } => operator.pre_require_all_truncated(),
            Self::Joined { left, .. } => left.truncated(),
        }
    }

    fn is_poisoned(&self) -> bool {
        match self {
            Self::Spatial { operator, .. } => operator.is_poisoned(),
            Self::Vector { operator, .. } => operator.is_poisoned(),
            Self::Text { operator, .. } => operator.is_poisoned(),
            Self::Fused { operator, .. } => operator.is_poisoned(),
            Self::Joined { left, guard, .. } => left.is_poisoned() || guard.is_poisoned(),
        }
    }

    fn invalidate_with(&mut self, reason: RefillReason) {
        match self {
            Self::Spatial { operator, .. } => operator.invalidate_with(reason),
            Self::Vector { operator, .. } => operator.invalidate_with(reason),
            Self::Text { operator, .. } => operator.invalidate_with(reason),
            Self::Fused { operator, .. } => operator.invalidate_with(reason),
            Self::Joined { left, guard, .. } => {
                left.invalidate_with(reason);
                guard.invalidate_with(reason);
            }
        }
    }

    fn snapshot_bytes_checked(&self) -> Result<u64, RefillReason> {
        match self {
            Self::Spatial { operator, .. } => operator.snapshot_bytes_checked(ranked_entry_row_bytes),
            Self::Vector { operator, .. } => operator.snapshot_bytes_checked(ranked_entry_row_bytes),
            Self::Text { operator, .. } => operator.snapshot_bytes_checked(ranked_entry_row_bytes),
            Self::Fused { operator, .. } => operator.snapshot_bytes_checked(ranked_entry_row_bytes),
            Self::Joined { left, .. } => left.snapshot_bytes_checked(),
        }
    }

    fn snapshot_answer(&self, output: &Projection) -> RankedSnapshot<Row> {
        let project = |entry: &RankedEntry<Row>| RankedEntry {
            row: output.copy(&entry.row),
            origin: entry.origin,
        };
        match self {
            Self::Spatial { operator, .. } => RankedSnapshot::Spatial {
                entries: operator
                    .top_entries()
                    .map(|(_, rank, entry)| (project(entry), rank.score))
                    .collect(),
                truncated: operator.truncated(),
            },
            Self::Vector { operator, .. } => RankedSnapshot::Vector {
                entries: operator
                    .top_entries()
                    .map(|(_, score, entry)| (project(entry), *score))
                    .collect(),
                truncated: operator.truncated(),
                served: operator.counter(),
            },
            Self::Text { operator, .. } => RankedSnapshot::Text {
                entries: operator
                    .top_entries()
                    .map(|(_, score, entry)| (project(entry), *score))
                    .collect(),
                truncated: operator.truncated(),
                mode: operator.mode(),
                statistics: operator.statistics().clone(),
            },
            Self::Fused { operator, .. } => RankedSnapshot::Fused {
                entries: operator
                    .pre_require_all_window()
                    .iter()
                    .map(|entry| FusedTopEntry {
                        table: entry.table.clone(),
                        place: entry.place.clone(),
                        id: entry.id.clone(),
                        score: entry.score,
                        ranks: entry.ranks.clone(),
                        row: project(&entry.row),
                    })
                    .collect(),
                pre_require_all_truncated: operator.pre_require_all_truncated(),
                leg_truncated: operator.leg_truncated().to_vec(),
                leg_served: operator.leg_served().to_vec(),
            },
            Self::Joined { left, guard, .. } => RankedSnapshot::JoinedLeft {
                left: Box::new(left.snapshot_answer(output)),
                left_complete: guard.is_left_complete(),
            },
        }
    }

    fn collect_resident_join_keys(&self, key_col: &JoinKeyColumn) -> BTreeSet<Value> {
        let mut keys = BTreeSet::new();
        match self {
            Self::Spatial { operator, .. } => {
                for (_, _, entry) in operator.resident_entries() {
                    if let Some(value) = key_col.value(&entry.row) {
                        keys.insert(value);
                    }
                }
            }
            Self::Vector { operator, .. } => {
                for (_, _, entry) in operator.resident_entries() {
                    if let Some(value) = key_col.value(&entry.row) {
                        keys.insert(value);
                    }
                }
            }
            Self::Text { operator, .. } => {
                for (_, _, entry) in operator.resident_entries() {
                    if let Some(value) = key_col.value(&entry.row) {
                        keys.insert(value);
                    }
                }
            }
            Self::Fused { operator, .. } => {
                operator.visit_resident_rows(|_, entry| {
                    if let Some(value) = key_col.value(&entry.row) {
                        keys.insert(value);
                    }
                });
            }
            Self::Joined { left, .. } => {
                return left.collect_resident_join_keys(key_col);
            }
        }
        keys
    }

    fn check_index_versions(&mut self, versions: &[RankedIndexVersion]) -> Result<(), RefillReason> {
        match self {
            Self::Spatial { index_version, operator, .. } => {
                if operator.is_poisoned() {
                    return Err(RefillReason::Poisoned);
                }
                if versions.len() != 1 || versions[0] != *index_version {
                    operator.invalidate_with(RefillReason::IndexVersionChanged);
                    return Err(RefillReason::IndexVersionChanged);
                }
                Ok(())
            }
            Self::Vector { operator, .. } => {
                if versions.len() != 1 {
                    operator.invalidate_with(RefillReason::IndexVersionChanged);
                    return Err(RefillReason::IndexVersionChanged);
                }
                operator.check_index_version(&versions[0])
            }
            Self::Text { operator, .. } => {
                if versions.len() != 1 {
                    operator.invalidate_with(RefillReason::IndexVersionChanged);
                    return Err(RefillReason::IndexVersionChanged);
                }
                operator.check_index_version(&versions[0])
            }
            Self::Fused { operator, .. } => operator.check_leg_versions(versions),
            Self::Joined { left, guard, .. } => {
                let Some((right_version, left_versions)) = versions.split_last() else {
                    self.invalidate_with(RefillReason::IndexVersionChanged);
                    return Err(RefillReason::IndexVersionChanged);
                };
                if let Err(reason) = left.check_index_versions(left_versions) {
                    guard.invalidate_with(reason);
                    return Err(reason);
                }
                if let Err(reason) = guard.check_right_version(right_version) {
                    left.invalidate_with(reason);
                    return Err(reason);
                }
                Ok(())
            }
        }
    }

    fn watches_table(&self, table: &TableName) -> bool {
        match self {
            Self::Spatial { leg, .. } => &leg.predicate.table == table,
            Self::Vector { leg, .. } => &leg.predicate.table == table,
            Self::Text { leg, .. } => &leg.predicate.table == table,
            Self::Fused { legs, .. } => legs.iter().any(|leg| match leg {
                FusedLegRuntime::Vector { leg, .. } => &leg.predicate.table == table,
                FusedLegRuntime::Text { leg, .. } => &leg.predicate.table == table,
            }),
            Self::Joined { left, partner, .. } => {
                &partner.predicate.table == table || left.watches_table(table)
            }
        }
    }

    /// Apply one already-clear commit group's events. Returns `Ok(true)` iff the observable
    /// ranked output changed, `Ok(false)` if quiet, or `Err(reason)` if refilling is required.
    fn step_group(&mut self, events: &[RankedChangeEvent], max_bytes: u64) -> Result<bool, RefillReason> {
        // Common structural/erasure/custody checks first across every event in the group.
        for event in events {
            match event {
                RankedChangeEvent::Erased { .. } => {
                    self.invalidate_with(RefillReason::ErasureInvalidated);
                    return Err(RefillReason::ErasureInvalidated);
                }
                RankedChangeEvent::Schema { table }
                    if is_sys_catalog(table) || self.watches_table(table) =>
                {
                    self.invalidate_with(RefillReason::IndexVersionChanged);
                    return Err(RefillReason::IndexVersionChanged);
                }
                RankedChangeEvent::Put { table, .. } | RankedChangeEvent::Delete { table, .. }
                    if is_sys_catalog(table) =>
                {
                    self.invalidate_with(RefillReason::IndexVersionChanged);
                    return Err(RefillReason::IndexVersionChanged);
                }
                _ => {}
            }
        }

        match self {
            Self::Spatial { leg, scorer, projection, operator, .. } => {
                let mut changes = Vec::new();
                for event in events {
                    match event {
                        RankedChangeEvent::Touched { table, place }
                            if *table == leg.predicate.table && leg.predicate.admits_place(place) =>
                        {
                            operator.invalidate_with(RefillReason::MissingPriorImage);
                            return Err(RefillReason::MissingPriorImage);
                        }
                        RankedChangeEvent::Put { table, after, before }
                            if *table == leg.predicate.table =>
                        {
                            let after_in_places = leg.predicate.admits_place(&after.row.place);
                            let before_in_places: Vec<&Row> = before
                                .iter()
                                .filter(|prior| leg.predicate.admits_place(&prior.place))
                                .collect();
                            if !after_in_places && before_in_places.is_empty() {
                                continue;
                            }
                            if after_in_places {
                                check_clear_row(&after.row)?;
                            }
                            for prior in &before_in_places {
                                check_clear_row(prior)?;
                            }
                            if after_in_places {
                                let key = (after.row.id.clone(), after.row.place.clone());
                                match before_in_places.as_slice() {
                                    [] => {
                                        if operator.contains_key(&key) {
                                            operator.invalidate_with(RefillReason::MissingPriorImage);
                                            return Err(RefillReason::MissingPriorImage);
                                        }
                                    }
                                    [prior]
                                        if prior.place == after.row.place
                                            && prior.id == after.row.id => {}
                                    [prior] => {
                                        changes.push(TopKChange::Delete {
                                            key: (prior.id.clone(), prior.place.clone()),
                                        });
                                    }
                                    _ => {
                                        operator.invalidate_with(RefillReason::MissingPriorImage);
                                        return Err(RefillReason::MissingPriorImage);
                                    }
                                }
                                if leg.predicate.matches(&after.row) {
                                    match scorer.score_row(&after.row) {
                                        Ok(Some(rank)) => {
                                            let projected = RankedEntry {
                                                row: projection.copy(&after.row),
                                                origin: after.origin,
                                            };
                                            changes.push(TopKChange::Upsert {
                                                key,
                                                score: rank,
                                                row: projected,
                                            });
                                        }
                                        Ok(None) => changes.push(TopKChange::Delete { key }),
                                        Err(_) => {
                                            operator.invalidate_with(RefillReason::InvalidSeed);
                                            return Err(RefillReason::InvalidSeed);
                                        }
                                    }
                                } else {
                                    changes.push(TopKChange::Delete { key });
                                }
                            } else {
                                for prior in before_in_places {
                                    changes.push(TopKChange::Delete {
                                        key: (prior.id.clone(), prior.place.clone()),
                                    });
                                }
                            }
                        }
                        RankedChangeEvent::Delete { table, place, id, before }
                            if *table == leg.predicate.table && leg.predicate.admits_place(place) =>
                        {
                            for prior in before {
                                check_clear_row(prior)?;
                            }
                            match before.as_slice() {
                                [prior] if &prior.place == place && &prior.id == id => {
                                    changes.push(TopKChange::Delete {
                                        key: (id.clone(), place.clone()),
                                    });
                                }
                                _ => {
                                    operator.invalidate_with(RefillReason::MissingPriorImage);
                                    return Err(RefillReason::MissingPriorImage);
                                }
                            }
                        }
                        _ => {}
                    }
                }
                if changes.is_empty() {
                    return Ok(false);
                }
                match operator.apply_batch(changes, ranked_entry_row_bytes) {
                    TopKStep::Quiet => Ok(false),
                    TopKStep::Changed { .. } => Ok(true),
                    TopKStep::NeedsRefill(reason) => Err(reason),
                }
            }
            Self::Vector { leg, query_f32, projection, operator } => {
                let batch = match extract_vector_batch(leg, query_f32, projection, events) {
                    Ok(batch) => batch,
                    Err(reason) => {
                        operator.invalidate_with(reason);
                        return Err(reason);
                    }
                };
                if batch.is_empty() {
                    return Ok(false);
                }
                match operator.apply_batch(batch, ranked_entry_row_bytes) {
                    ExactVectorStep::Quiet => Ok(false),
                    ExactVectorStep::Changed { .. } => Ok(true),
                    ExactVectorStep::NeedsRefill(reason) => Err(reason),
                }
            }
            Self::Text { leg, query, terms, projection, operator } => {
                let batch = match extract_text_batch(leg, query, terms, projection, events) {
                    Ok(batch) => batch,
                    Err(reason) => {
                        operator.invalidate_with(reason);
                        return Err(reason);
                    }
                };
                if batch.is_empty() {
                    return Ok(false);
                }
                match operator.apply_batch(batch, ranked_entry_row_bytes) {
                    ExactTextStep::Quiet => Ok(false),
                    ExactTextStep::Changed { .. } => Ok(true),
                    ExactTextStep::NeedsRefill(reason) => Err(reason),
                }
            }
            Self::Fused { legs, ceilings, operator } => {
                let mut leg_batches = Vec::with_capacity(legs.len());
                let mut any_non_empty = false;
                for leg in legs.iter() {
                    match leg {
                        FusedLegRuntime::Vector { leg, query_f32, projection } => {
                            let batch = match extract_vector_batch(leg, query_f32, projection, events)
                            {
                                Ok(b) => b,
                                Err(reason) => {
                                    operator.invalidate_with(reason);
                                    return Err(reason);
                                }
                            };
                            if !batch.is_empty() {
                                any_non_empty = true;
                            }
                            leg_batches.push(FusedLegChange::Vector(batch));
                        }
                        FusedLegRuntime::Text { leg, query, terms, projection } => {
                            let batch =
                                match extract_text_batch(leg, query, terms, projection, events) {
                                    Ok(b) => b,
                                    Err(reason) => {
                                        operator.invalidate_with(reason);
                                        return Err(reason);
                                    }
                                };
                            if !batch.is_empty() {
                                any_non_empty = true;
                            }
                            leg_batches.push(FusedLegChange::Text(batch));
                        }
                    }
                }
                if !any_non_empty {
                    return Ok(false);
                }
                match operator.apply_batch(leg_batches, ranked_entry_row_bytes, |table, entry| {
                    check_fused_ceilings(ceilings, table, &entry.row)
                }) {
                    FusedTopKStep::Quiet => {
                        match operator.retained_bytes_checked(ranked_entry_row_bytes) {
                            Ok(bytes) if bytes <= max_bytes => Ok(false),
                            _ => {
                                operator.invalidate_with(RefillReason::MemoryBound);
                                Err(RefillReason::MemoryBound)
                            }
                        }
                    }
                    FusedTopKStep::Changed { .. } => {
                        match operator.retained_bytes_checked(ranked_entry_row_bytes) {
                            Ok(bytes) if bytes <= max_bytes => Ok(true),
                            _ => {
                                operator.invalidate_with(RefillReason::MemoryBound);
                                Err(RefillReason::MemoryBound)
                            }
                        }
                    }
                    FusedTopKStep::NeedsRefill(reason) => Err(reason),
                }
            }
            Self::Joined { left, partner, guard } => {
                // 1. Check partner mutations first so partner-only groups never slip past a quiet left leg.
                let partner_changes = match extract_partner_batch(partner, events) {
                    Ok(changes) => changes,
                    Err(reason) => {
                        left.invalidate_with(reason);
                        guard.invalidate_with(reason);
                        return Err(reason);
                    }
                };
                if !partner_changes.is_empty()
                    && let PartnerGuardStep::Rebaseline(reason) =
                        guard.step_partner_changes(partner_changes)
                {
                    left.invalidate_with(reason);
                    return Err(reason);
                }

                // 2. Step left ranked state; any observable left change requires native join recomputation.
                match left.step_group(events, max_bytes) {
                    Ok(false) => {
                        // Refresh left keys in case lookahead changed without altering top-limit.
                        let left_complete = left.is_complete();
                        let left_keys = left.collect_resident_join_keys(&partner.left_key_column);
                        guard.update_left_keys(left_complete, left_keys);
                        let total = left.checked_retained_bytes().and_then(|l| {
                            guard
                                .retained_bytes_checked()
                                .and_then(|g| l.checked_add(g).ok_or(RefillReason::MemoryBound))
                        });
                        match total {
                            Ok(bytes) if bytes <= max_bytes => Ok(false),
                            _ => {
                                left.invalidate_with(RefillReason::MemoryBound);
                                guard.invalidate_with(RefillReason::MemoryBound);
                                Err(RefillReason::MemoryBound)
                            }
                        }
                    }
                    Ok(true) => {
                        left.invalidate_with(RefillReason::PartnerMutation);
                        guard.invalidate_with(RefillReason::PartnerMutation);
                        Err(RefillReason::PartnerMutation)
                    }
                    Err(reason) => {
                        guard.invalidate_with(reason);
                        Err(reason)
                    }
                }
            }
        }
    }
}

/// Unified passive RTDB maintained state covering `Spatial`, `Vector`, `Text`, `Fused`, and `Joined`.
pub struct MaintainedRankedState {
    spec: RankedStateSpec,
    max_bytes: u64,
    inner: RankedInner,
    cached_fingerprint: RankedAnswerFingerprint,
    poisoned: Option<RefillReason>,
}

impl MaintainedRankedState {
    pub fn spec(&self) -> &RankedStateSpec {
        &self.spec
    }

    pub fn max_bytes(&self) -> u64 {
        self.max_bytes
    }

    pub fn retained_bytes(&self) -> u64 {
        if self.poisoned.is_some() {
            0
        } else {
            self.inner.retained_bytes()
        }
    }

    pub fn is_poisoned(&self) -> bool {
        self.poisoned.is_some() || self.inner.is_poisoned()
    }

    pub fn poison_reason(&self) -> Option<RefillReason> {
        self.poisoned
    }

    pub fn is_complete(&self) -> bool {
        !self.is_poisoned() && self.inner.is_complete()
    }

    pub fn truncated(&self) -> bool {
        !self.is_poisoned() && self.inner.truncated()
    }

    /// O(1) cached digest of the observable top-`limit` answer (zero row cloning).
    pub fn answer_fingerprint(&self) -> RankedAnswerFingerprint {
        self.cached_fingerprint
    }

    /// Checked byte estimate for [`Self::snapshot_answer`] without cloning any row.
    /// Callers MUST reserve this budget before invoking [`Self::snapshot_answer`].
    pub fn snapshot_bytes_checked(&self) -> Result<u64, RefillReason> {
        if self.is_poisoned() {
            return Ok(0);
        }
        self.inner.snapshot_bytes_checked()
    }

    /// Materialise the current certified top-`limit` answer projected to `spec.output_projection()`.
    pub fn snapshot_answer(&self) -> RankedSnapshot<Row> {
        self.inner.snapshot_answer(self.spec.output_projection())
    }

    /// Verify all bound index versions (and absence of approximate router activation on exact legs).
    pub fn check_index_versions(
        &mut self,
        current: &[RankedIndexVersion],
    ) -> Result<(), RefillReason> {
        if self.is_poisoned() {
            return Err(RefillReason::Poisoned);
        }
        if let Err(reason) = self.inner.check_index_versions(current) {
            self.poisoned = Some(reason);
            return Err(reason);
        }
        Ok(())
    }

    /// Immediately zero all retained rows and poison on restore discontinuity.
    pub fn handle_restore(&mut self) {
        self.inner.invalidate_with(RefillReason::RestoreInvalidated);
        self.poisoned = Some(RefillReason::RestoreInvalidated);
    }

    /// Immediately zero all retained rows and poison on erasure or unit-bearing write.
    pub fn handle_erasure(&mut self) {
        self.inner.invalidate_with(RefillReason::ErasureInvalidated);
        self.poisoned = Some(RefillReason::ErasureInvalidated);
    }

    /// Immediately zero all retained rows and poison with a specific [`RefillReason`].
    pub fn invalidate_with(&mut self, reason: RefillReason) {
        self.inner.invalidate_with(reason);
        self.poisoned = Some(reason);
    }

    /// Step one ordered [`RankedChangePage`] atomically across all commit groups.
    ///
    /// * Quiet steps never clone rows or recompute the fingerprint.
    /// * Changed steps recompute the 32-byte fingerprint once without cloning rows.
    /// * Any refill condition zeroes all retained state and poisons before returning.
    pub fn step_page(&mut self, page: &RankedChangePage) -> RankedStateStep {
        if self.is_poisoned() {
            return RankedStateStep::NeedsRefill(RefillReason::Poisoned);
        }
        if page.restored {
            self.handle_restore();
            return RankedStateStep::NeedsRefill(RefillReason::RestoreInvalidated);
        }

        let prev_fingerprint = self.cached_fingerprint;
        let mut any_step_changed = false;
        for group in &page.groups {
            if !group.erasure_clear {
                self.handle_erasure();
                return RankedStateStep::NeedsRefill(RefillReason::ErasureInvalidated);
            }
            match self.inner.step_group(&group.events, self.max_bytes) {
                Ok(false) => {}
                Ok(true) => any_step_changed = true,
                Err(reason) => {
                    self.invalidate_with(reason);
                    return RankedStateStep::NeedsRefill(reason);
                }
            }
        }

        if !any_step_changed {
            return RankedStateStep::Quiet;
        }
        let next_fingerprint = compute_answer_fingerprint(&self.inner, self.spec.output_projection());
        self.cached_fingerprint = next_fingerprint;
        if next_fingerprint == prev_fingerprint {
            RankedStateStep::Quiet
        } else {
            RankedStateStep::Changed { fingerprint: next_fingerprint }
        }
    }
}

// ── Helpers ─────────────────────────────────────────────────────────────────

fn ingest_ranked_page_inner(
    leg: &mut SeedLegState,
    meta: &crate::query::RankedPageMeta,
    rows: Vec<(AdapterRow, F64)>,
    resume: Option<RankedCursor>,
    vector_served: Option<VectorServed>,
    mut retained: u64,
    max_bytes: u64,
) -> Result<u64, RefillReason> {
    match leg {
        SeedLegState::Spatial {
            leg,
            scorer,
            projection,
            limit,
            lookahead,
            after,
            pages_fetched,
            version,
            seen,
            items,
            unseen_cutoff,
            exhausted,
            done,
            ..
        } => {
            if meta.index_version.router_generation.is_some() || meta.text_served.is_some() {
                return Err(RefillReason::InvalidSeed);
            }
            if *pages_fetched >= MAX_SEED_PAGES {
                return Err(RefillReason::LookaheadExhausted);
            }
            *pages_fetched += 1;
            check_or_bind_version(version, &meta.index_version)?;
            let target = limit.checked_add(*lookahead).ok_or(RefillReason::MemoryBound)?;
            let mut prev_rk = items
                .last()
                .map(|(k, s, _)| RankedKey::new(TopKOrder::Ascending, *s, k.clone()));
            for ((row, origin), page_score) in rows {
                check_clear_row(&row)?;
                if !leg.predicate.matches(&row) {
                    return Err(RefillReason::InvalidSeed);
                }
                let rank = scorer
                    .score_row(&row)
                    .map_err(|_| RefillReason::InvalidSeed)?
                    .ok_or(RefillReason::InvalidSeed)?;
                if rank.score != page_score {
                    return Err(RefillReason::InvalidSeed);
                }
                let key = (row.id.clone(), row.place.clone());
                let rk = RankedKey::new(TopKOrder::Ascending, rank, key.clone());
                if prev_rk.as_ref().is_some_and(|prev| rk <= *prev) {
                    return Err(RefillReason::InvalidSeed);
                }
                if !seen.insert(key.clone()) {
                    return Err(RefillReason::InvalidSeed);
                }
                if items.len() == target {
                    *unseen_cutoff = Some((rank, key));
                    *exhausted = false;
                    *done = true;
                    break;
                }
                let entry = RankedEntry { row: projection.apply(row), origin };
                let size = checked_entry_bytes(&ranked_entry_row_bytes, &key, &rank, &entry)?;
                retained = admit_bytes(retained, size, max_bytes)?;
                items.push((key, rank, entry));
                prev_rk = Some(rk);
            }
            if !*done {
                if let Some(cursor) = resume {
                    *after = Some(cursor);
                } else {
                    *exhausted = true;
                    *done = true;
                }
            }
            Ok(retained)
        }
        SeedLegState::Vector {
            leg,
            query_f32,
            projection,
            limit,
            lookahead,
            after,
            pages_fetched,
            version,
            served,
            seen,
            items,
            unseen_cutoff,
            exhausted,
            done,
            ..
        } => {
            let Some(vec_served) = vector_served else {
                return Err(RefillReason::InvalidSeed);
            };
            let requested_exact = match vec_served.mode {
                Nearness::Exact => true,
                Nearness::Approximate { recall } => recall.0 == 1.0,
            };
            if meta.index_version.router_generation.is_some()
                || !vec_served.exact
                || !requested_exact
            {
                return Err(RefillReason::RouterCalibrated);
            }
            if meta.text_served.is_some() {
                return Err(RefillReason::InvalidSeed);
            }
            if *pages_fetched >= MAX_SEED_PAGES {
                return Err(RefillReason::LookaheadExhausted);
            }
            *pages_fetched += 1;
            check_or_bind_version(version, &meta.index_version)?;
            match served {
                Some(prev) if *prev != vec_served => return Err(RefillReason::IndexVersionChanged),
                Some(_) => {}
                None => *served = Some(vec_served),
            }
            let target = limit.checked_add(*lookahead).ok_or(RefillReason::MemoryBound)?;
            let mut prev_rk = items
                .last()
                .map(|(k, s, _)| RankedKey::new(TopKOrder::Ascending, *s, k.clone()));
            for ((row, origin), page_score) in rows {
                check_clear_row(&row)?;
                let row_matches = leg.predicate.matches(&row);
                let stored = match row.columns.get(&leg.column) {
                    Some(Value::Vector(v)) => Some(v.as_slice()),
                    _ => None,
                };
                match exact_vector_state_from_stored(stored, query_f32, leg.within, row_matches) {
                    VectorRowState::Candidate(distance) if distance == page_score => {}
                    _ => return Err(RefillReason::InvalidSeed),
                }
                let key = (row.id.clone(), row.place.clone());
                let rk = RankedKey::new(TopKOrder::Ascending, page_score, key.clone());
                if prev_rk.as_ref().is_some_and(|prev| rk <= *prev) {
                    return Err(RefillReason::InvalidSeed);
                }
                if !seen.insert(key.clone()) {
                    return Err(RefillReason::InvalidSeed);
                }
                if items.len() == target {
                    *unseen_cutoff = Some((page_score, key));
                    *exhausted = false;
                    *done = true;
                    break;
                }
                let entry = RankedEntry { row: projection.apply(row), origin };
                let size = checked_entry_bytes(&ranked_entry_row_bytes, &key, &page_score, &entry)?;
                retained = admit_bytes(retained, size, max_bytes)?;
                items.push((key, page_score, entry));
                prev_rk = Some(rk);
            }
            if !*done {
                if let Some(cursor) = resume {
                    *after = Some(cursor);
                } else {
                    *exhausted = true;
                    *done = true;
                }
            }
            Ok(retained)
        }
        SeedLegState::Text {
            leg,
            query,
            terms,
            projection,
            limit,
            lookahead,
            after,
            pages_fetched,
            version,
            mode,
            statistics,
            seen,
            items,
            unseen_cutoff,
            exhausted,
            done,
            ..
        } => {
            let Some(text_served) = &meta.text_served else {
                return Err(RefillReason::IndexVersionChanged);
            };
            if meta.index_version.router_generation.is_some() {
                return Err(RefillReason::InvalidSeed);
            }
            if *pages_fetched >= MAX_SEED_PAGES {
                return Err(RefillReason::LookaheadExhausted);
            }
            *pages_fetched += 1;
            check_or_bind_version(version, &meta.index_version)?;
            match (&mode, &statistics) {
                (Some(prev_mode), Some(prev_stats))
                    if *prev_mode != text_served.mode || *prev_stats != text_served.statistics =>
                {
                    return Err(RefillReason::IndexVersionChanged);
                }
                (Some(_), Some(_)) => {}
                _ => {
                    *mode = Some(text_served.mode);
                    *statistics = Some(text_served.statistics.clone());
                }
            }
            let stats_ref = statistics.as_ref().expect("bound text statistics");
            let target = limit.checked_add(*lookahead).ok_or(RefillReason::MemoryBound)?;
            let mut prev_rk = items.last().map(|(k, cand, _)| {
                let s = score_text_candidate(stats_ref, terms, cand);
                RankedKey::new(TopKOrder::Descending, s, k.clone())
            });
            for ((row, origin), page_score) in rows {
                check_clear_row(&row)?;
                let analysis =
                    analyze_text_row(query, terms, &leg.column, &row, |r| leg.predicate.matches(r));
                if !analysis.matched {
                    return Err(RefillReason::InvalidSeed);
                }
                let candidate = analysis.into_candidate(terms);
                let expected_score = score_text_candidate(stats_ref, terms, &candidate);
                if expected_score != page_score {
                    return Err(RefillReason::InvalidSeed);
                }
                let key = (row.id.clone(), row.place.clone());
                let rk = RankedKey::new(TopKOrder::Descending, page_score, key.clone());
                if prev_rk.as_ref().is_some_and(|prev| rk <= *prev) {
                    return Err(RefillReason::InvalidSeed);
                }
                if !seen.insert(key.clone()) {
                    return Err(RefillReason::InvalidSeed);
                }
                if items.len() == target {
                    *unseen_cutoff = Some((page_score, key));
                    *exhausted = false;
                    *done = true;
                    break;
                }
                let entry = RankedEntry { row: projection.apply(row), origin };
                let size = text_seed_entry_bytes(&key, &page_score, &candidate, &entry)
                    .ok_or(RefillReason::MemoryBound)?;
                retained = admit_bytes(retained, size, max_bytes)?;
                items.push((key, candidate, entry));
                prev_rk = Some(rk);
            }
            if !*done {
                if let Some(cursor) = resume {
                    *after = Some(cursor);
                } else {
                    *exhausted = true;
                    *done = true;
                }
            }
            Ok(retained)
        }
        SeedLegState::PartnerDescribe { .. } => Err(RefillReason::InvalidSeed),
    }
}

fn validate_window(limit: usize, lookahead: usize) -> Result<(), RefillReason> {
    if limit == 0 || lookahead == 0 {
        return Err(RefillReason::InvalidSeed);
    }
    if limit
        .checked_add(lookahead)
        .is_none_or(|cap| cap > MAX_MAINTAINED_TOP_K)
    {
        return Err(RefillReason::MemoryBound);
    }
    Ok(())
}

fn validate_projection(projection: &Projection) -> Result<(), RefillReason> {
    if matches!(projection, Projection::Expiry) {
        return Err(RefillReason::InvalidSeed);
    }
    Ok(())
}

fn validate_predicate(predicate: &Predicate) -> Result<(), RefillReason> {
    if predicate.valid != ValidSelect::All
        || predicate.has_membership()
        || predicate.table.is_legal_hold()
    {
        return Err(RefillReason::InvalidSeed);
    }
    Ok(())
}

fn validate_vector_leg(leg: &VectorLegSpec) -> Result<(), RefillReason> {
    validate_predicate(&leg.predicate)?;
    if leg.query_vector.is_empty()
        || !leg.query_vector.iter().all(|c| c.0.is_finite())
        || exact_cosine_distance(&leg.query_vector, &leg.query_vector.iter().map(|c| c.0).collect::<Vec<_>>())
            .is_none()
    {
        return Err(RefillReason::InvalidSeed);
    }
    if let Some(ceiling) = leg.within
        && (!ceiling.0.is_finite() || ceiling.0 < 0.0 || ceiling.0 > 2.0)
    {
        return Err(RefillReason::InvalidSeed);
    }
    Ok(())
}

fn validate_text_leg(leg: &TextLegSpec) -> Result<(), RefillReason> {
    validate_predicate(&leg.predicate)?;
    let query = TextQuery::analyzed(leg.analyzer.0, &leg.query_text)
        .map_err(|_| RefillReason::InvalidSeed)?;
    if TextTermSpec::from_query(&query).is_none() {
        return Err(RefillReason::InvalidSeed);
    }
    Ok(())
}

fn collect_filter_fields(filter: &Filter, out: &mut BTreeSet<String>) {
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
                collect_filter_fields(term, out);
            }
        }
        Filter::Not(inner) => collect_filter_fields(inner, out),
        Filter::PlaceSet { residual, .. } | Filter::PlaceSetUnion { residual, .. } => {
            if let Some(residual) = residual {
                collect_filter_fields(residual, out);
            }
        }
    }
}

fn build_effective_projection<'a>(
    output: &Projection,
    predicates: impl IntoIterator<Item = &'a Predicate>,
    extra_columns: impl IntoIterator<Item = &'a str>,
) -> Projection {
    match output {
        Projection::All => Projection::All,
        Projection::Expiry => Projection::Expiry,
        Projection::Columns(cols) => {
            let mut needed = cols.clone();
            for predicate in predicates {
                if let Some(filter) = predicate.row_filter() {
                    collect_filter_fields(filter, &mut needed);
                }
            }
            for col in extra_columns {
                needed.insert(col.to_owned());
            }
            Projection::Columns(needed)
        }
    }
}

fn page_limit_for(limit: usize, lookahead: usize, max_page: usize) -> Result<u32, RefillReason> {
    let need = limit
        .checked_add(lookahead)
        .and_then(|t| t.checked_add(1))
        .ok_or(RefillReason::MemoryBound)?;
    u32::try_from(need.min(max_page)).map_err(|_| RefillReason::MemoryBound)
}

fn build_seed_legs(
    spec: &RankedStateSpec,
    extra_field: Option<&str>,
    out: &mut Vec<SeedLegState>,
) -> Result<(), RefillReason> {
    match spec {
        RankedStateSpec::Spatial { leg, limit, lookahead, .. } => {
            let scorer = SpatialRowScorer::new(&leg.area, &leg.column)
                .map_err(|_| RefillReason::InvalidSeed)?;
            let projection = spec
                .effective_projection_with_extra(0, extra_field)
                .ok_or(RefillReason::InvalidSeed)?;
            let page_limit = page_limit_for(*limit, *lookahead, MAX_ANSWER_ROWS as usize)?;
            out.push(SeedLegState::Spatial {
                leg: leg.clone(),
                scorer,
                projection,
                limit: *limit,
                lookahead: *lookahead,
                page_limit,
                after: None,
                pages_fetched: 0,
                version: None,
                seen: BTreeSet::new(),
                items: Vec::new(),
                unseen_cutoff: None,
                exhausted: false,
                done: false,
            });
            Ok(())
        }
        RankedStateSpec::Vector { leg, limit, lookahead, .. } => {
            let projection = spec
                .effective_projection_with_extra(0, extra_field)
                .ok_or(RefillReason::InvalidSeed)?;
            let page_limit = page_limit_for(*limit, *lookahead, RANKED_PAGE_LIMIT)?;
            out.push(SeedLegState::Vector {
                query_f32: leg.query_vector.iter().map(|c| c.0).collect(),
                leg: leg.clone(),
                projection,
                limit: *limit,
                lookahead: *lookahead,
                page_limit,
                after: None,
                pages_fetched: 0,
                version: None,
                served: None,
                seen: BTreeSet::new(),
                items: Vec::new(),
                unseen_cutoff: None,
                exhausted: false,
                done: false,
            });
            Ok(())
        }
        RankedStateSpec::Text { leg, limit, lookahead, .. } => {
            let query = TextQuery::analyzed(leg.analyzer.0, &leg.query_text)
                .map_err(|_| RefillReason::InvalidSeed)?;
            let terms = TextTermSpec::from_query(&query).ok_or(RefillReason::InvalidSeed)?;
            let projection = spec
                .effective_projection_with_extra(0, extra_field)
                .ok_or(RefillReason::InvalidSeed)?;
            let page_limit = page_limit_for(*limit, *lookahead, RANKED_PAGE_LIMIT)?;
            out.push(SeedLegState::Text {
                leg: leg.clone(),
                query,
                terms,
                projection,
                limit: *limit,
                lookahead: *lookahead,
                page_limit,
                after: None,
                pages_fetched: 0,
                version: None,
                mode: None,
                statistics: None,
                seen: BTreeSet::new(),
                items: Vec::new(),
                unseen_cutoff: None,
                exhausted: false,
                done: false,
            });
            Ok(())
        }
        RankedStateSpec::Fused { legs, lookahead, .. } => {
            let page_limit = page_limit_for(RANKED_PAGE_LIMIT, *lookahead, RANKED_PAGE_LIMIT)?;
            for (idx, leg) in legs.iter().enumerate() {
                let projection = spec
                    .effective_projection_with_extra(idx, extra_field)
                    .ok_or(RefillReason::InvalidSeed)?;
                match &leg.kind {
                    FusedLegSpecKind::Vector(v) => out.push(SeedLegState::Vector {
                        query_f32: v.query_vector.iter().map(|c| c.0).collect(),
                        leg: v.clone(),
                        projection,
                        limit: RANKED_PAGE_LIMIT,
                        lookahead: *lookahead,
                        page_limit,
                        after: None,
                        pages_fetched: 0,
                        version: None,
                        served: None,
                        seen: BTreeSet::new(),
                        items: Vec::new(),
                        unseen_cutoff: None,
                        exhausted: false,
                        done: false,
                    }),
                    FusedLegSpecKind::Text(t) => {
                        let query = TextQuery::analyzed(t.analyzer.0, &t.query_text)
                            .map_err(|_| RefillReason::InvalidSeed)?;
                        let terms =
                            TextTermSpec::from_query(&query).ok_or(RefillReason::InvalidSeed)?;
                        out.push(SeedLegState::Text {
                            leg: t.clone(),
                            query,
                            terms,
                            projection,
                            limit: RANKED_PAGE_LIMIT,
                            lookahead: *lookahead,
                            page_limit,
                            after: None,
                            pages_fetched: 0,
                            version: None,
                            mode: None,
                            statistics: None,
                            seen: BTreeSet::new(),
                            items: Vec::new(),
                            unseen_cutoff: None,
                            exhausted: false,
                            done: false,
                        });
                    }
                }
            }
            Ok(())
        }
        RankedStateSpec::Joined { left, partner } => {
            build_seed_legs(left, partner.left_key_column.declared_field(), out)?;
            out.push(SeedLegState::PartnerDescribe {
                partner: partner.clone(),
                version: None,
                done: false,
            });
            Ok(())
        }
    }
}

fn build_inner_from_seed(
    spec: &RankedStateSpec,
    max_bytes: u64,
    legs: &mut std::vec::IntoIter<SeedLegState>,
) -> Result<RankedInner, RefillReason> {
    match spec {
        RankedStateSpec::Spatial { .. } => {
            let Some(SeedLegState::Spatial {
                leg,
                scorer,
                projection,
                limit,
                lookahead,
                version: Some(index_version),
                items,
                unseen_cutoff,
                exhausted,
                ..
            }) = legs.next()
            else {
                return Err(RefillReason::InvalidSeed);
            };
            let operator = MaintainedTopK::seed(
                TopKOrder::Ascending,
                limit,
                lookahead,
                max_bytes,
                items,
                exhausted,
                unseen_cutoff,
                ranked_entry_row_bytes,
            )?;
            Ok(RankedInner::Spatial { leg, scorer, projection, index_version, operator })
        }
        RankedStateSpec::Vector { .. } => {
            let Some(SeedLegState::Vector {
                leg,
                query_f32,
                projection,
                limit,
                lookahead,
                version: Some(index_version),
                served: Some(vec_served),
                items,
                unseen_cutoff,
                exhausted,
                ..
            }) = legs.next()
            else {
                return Err(RefillReason::InvalidSeed);
            };
            let counter = ExactVectorCounter::new(vec_served.examined, vec_served.beyond, leg.within);
            let operator = MaintainedExactVectorTopK::seed(
                index_version,
                query_f32.clone(),
                leg.within,
                leg.tracks_counters,
                counter,
                limit,
                lookahead,
                max_bytes,
                items,
                exhausted,
                unseen_cutoff,
                ranked_entry_row_bytes,
            )?;
            Ok(RankedInner::Vector { leg, query_f32, projection, operator })
        }
        RankedStateSpec::Text { .. } => {
            let Some(SeedLegState::Text {
                leg,
                query,
                terms,
                projection,
                limit,
                lookahead,
                version: Some(index_version),
                mode: Some(mode),
                statistics: Some(statistics),
                items,
                unseen_cutoff,
                exhausted,
                ..
            }) = legs.next()
            else {
                return Err(RefillReason::InvalidSeed);
            };
            let operator = MaintainedExactTextTopK::seed(
                index_version,
                mode,
                terms.clone(),
                statistics,
                limit,
                lookahead,
                max_bytes,
                items,
                exhausted,
                unseen_cutoff,
                ranked_entry_row_bytes,
            )?;
            Ok(RankedInner::Text { leg, query, terms, projection, operator })
        }
        RankedStateSpec::Fused { legs: leg_specs, limit, require_all, .. } => {
            let mut runtime_legs = Vec::with_capacity(leg_specs.len());
            let mut fused_legs = Vec::with_capacity(leg_specs.len());
            let mut ceilings = Vec::new();
            for leg_spec in leg_specs {
                match legs.next() {
                    Some(SeedLegState::Vector {
                        leg,
                        query_f32,
                        projection,
                        limit: leg_limit,
                        lookahead,
                        version: Some(index_version),
                        served: Some(vec_served),
                        items,
                        unseen_cutoff,
                        exhausted,
                        ..
                    }) => {
                        let has_vector_ceiling = leg.within.is_some();
                        if let Some(within) = leg.within {
                            ceilings.push(FusedCeiling {
                                table: leg.predicate.table.clone(),
                                column: leg.column.clone(),
                                query: query_f32.clone(),
                                within,
                            });
                        }
                        let counter =
                            ExactVectorCounter::new(vec_served.examined, vec_served.beyond, leg.within);
                        let vec_op = MaintainedExactVectorTopK::seed(
                            index_version,
                            query_f32.clone(),
                            leg.within,
                            leg.tracks_counters,
                            counter,
                            leg_limit,
                            lookahead,
                            max_bytes,
                            items,
                            exhausted,
                            unseen_cutoff,
                            ranked_entry_row_bytes,
                        )?;
                        fused_legs.push(FusedLeg {
                            table: leg.predicate.table.clone(),
                            weight: leg_spec.weight,
                            has_vector_ceiling,
                            kind: FusedLegKind::Vector(vec_op),
                        });
                        runtime_legs.push(FusedLegRuntime::Vector { leg, query_f32, projection });
                    }
                    Some(SeedLegState::Text {
                        leg,
                        query,
                        terms,
                        projection,
                        limit: leg_limit,
                        lookahead,
                        version: Some(index_version),
                        mode: Some(mode),
                        statistics: Some(statistics),
                        items,
                        unseen_cutoff,
                        exhausted,
                        ..
                    }) => {
                        let text_op = MaintainedExactTextTopK::seed(
                            index_version,
                            mode,
                            terms.clone(),
                            statistics,
                            leg_limit,
                            lookahead,
                            max_bytes,
                            items,
                            exhausted,
                            unseen_cutoff,
                            ranked_entry_row_bytes,
                        )?;
                        fused_legs.push(FusedLeg {
                            table: leg.predicate.table.clone(),
                            weight: leg_spec.weight,
                            has_vector_ceiling: false,
                            kind: FusedLegKind::Text(text_op),
                        });
                        runtime_legs.push(FusedLegRuntime::Text { leg, query, terms, projection });
                    }
                    _ => return Err(RefillReason::InvalidSeed),
                }
            }
            let operator =
                MaintainedExactFusedTopK::new(*limit, *require_all, fused_legs, |table, entry| {
                    check_fused_ceilings(&ceilings, table, &entry.row)
                })?;
            Ok(RankedInner::Fused { legs: runtime_legs, ceilings, operator })
        }
        RankedStateSpec::Joined { left, .. } => {
            let left_inner = build_inner_from_seed(left, max_bytes, legs)?;
            let Some(SeedLegState::PartnerDescribe { partner, version: Some(right_version), .. }) =
                legs.next()
            else {
                return Err(RefillReason::InvalidSeed);
            };
            let left_complete = left_inner.is_complete();
            let left_keys = left_inner.collect_resident_join_keys(&partner.left_key_column);
            let guard = MaintainedRankedJoinGuard::new(
                partner.predicate.table.clone(),
                right_version,
                left_complete,
                left_keys,
            );
            Ok(RankedInner::Joined { left: Box::new(left_inner), partner, guard })
        }
    }
}

fn check_or_bind_version(
    slot: &mut Option<RankedIndexVersion>,
    observed: &RankedIndexVersion,
) -> Result<(), RefillReason> {
    match slot {
        Some(prev) if prev != observed => Err(RefillReason::IndexVersionChanged),
        Some(_) => Ok(()),
        None => {
            *slot = Some(observed.clone());
            Ok(())
        }
    }
}

fn check_clear_row(row: &Row) -> Result<(), RefillReason> {
    if !row.units.is_empty() {
        return Err(RefillReason::ErasureInvalidated);
    }
    if row.valid != ValidTime::ALWAYS || row.expires.is_some() {
        return Err(RefillReason::IndexVersionChanged);
    }
    Ok(())
}

fn admit_bytes(current: u64, added: u64, max_bytes: u64) -> Result<u64, RefillReason> {
    let next = current.checked_add(added).ok_or(RefillReason::MemoryBound)?;
    if next > max_bytes {
        return Err(RefillReason::MemoryBound);
    }
    Ok(next)
}

fn is_sys_catalog(table: &TableName) -> bool {
    table.schema == "sys" && table.name == "catalog"
}

fn ranked_entry_row_bytes<S>(key: &RankedRowKey, _: &S, entry: &RankedEntry<Row>) -> u64 {
    let key_bytes = (key.0.len().saturating_add(key.1.len())) as u64;
    key_bytes.saturating_add(entry.held_bytes())
}

fn text_seed_entry_bytes(
    key: &RankedRowKey,
    score: &F64,
    candidate: &super::text_top_k::TextCandidate,
    entry: &RankedEntry<Row>,
) -> Option<u64> {
    let base = checked_entry_bytes(&ranked_entry_row_bytes, key, score, entry).ok()?;
    let extra_struct = u64::try_from(stored_text_entry_extra_size::<RankedEntry<Row>>()).ok()?;
    let cand_bytes = text_candidate_overhead_bytes(candidate)?;
    base.checked_add(extra_struct)?.checked_add(cand_bytes)
}

fn partner_schema_identity(described: &Described, right_index: Option<&str>) -> Option<[u8; 32]> {
    if let Some(index_name) = right_index {
        let index_def = described.def.index(index_name)?;
        return Some(index_projection_of(&described.def, index_def, &[])?.identity());
    }
    let encoded = bincode::serialize(&(&described.def, &described.added, &described.uncovered_fields))
        .ok()?;
    Some(
        Sha256::new_with_prefix(b"rtdb.maintained.partner-schema.v1\0")
            .chain_update(encoded)
            .finalize()
            .into(),
    )
}

/// Helper to compute a partner schema identity directly from a [`TableDef`] when testing
/// or verifying partner index versions externally.
pub fn partner_table_identity(def: &TableDef, right_index: Option<&str>) -> Option<[u8; 32]> {
    let described = Described {
        def: def.clone(),
        uncovered_fields: BTreeSet::new(),
        added: BTreeMap::new(),
        staged: Vec::new(),
    };
    partner_schema_identity(&described, right_index)
}

fn eval_vector_row(leg: &VectorLegSpec, query_f32: &[f32], row: &Row) -> VectorRowState {
    let row_matches = leg.predicate.matches(row);
    let stored = match row.columns.get(&leg.column) {
        Some(Value::Vector(stored)) => Some(stored.as_slice()),
        _ => None,
    };
    exact_vector_state_from_stored(stored, query_f32, leg.within, row_matches)
}

fn extract_vector_batch(
    leg: &VectorLegSpec,
    query_f32: &[f32],
    projection: &Projection,
    events: &[RankedChangeEvent],
) -> Result<Vec<ExactVectorChange<RankedEntry<Row>>>, RefillReason> {
    let mut changes = Vec::new();
    for event in events {
        match event {
            RankedChangeEvent::Touched { table, place }
                if *table == leg.predicate.table && leg.predicate.admits_place(place) =>
            {
                return Err(RefillReason::MissingPriorImage);
            }
            RankedChangeEvent::Put { table, after, before } if *table == leg.predicate.table => {
                let after_in_places = leg.predicate.admits_place(&after.row.place);
                let before_in_places: Vec<&Row> = before
                    .iter()
                    .filter(|prior| leg.predicate.admits_place(&prior.place))
                    .collect();
                if !after_in_places && before_in_places.is_empty() {
                    continue;
                }
                if after_in_places {
                    check_clear_row(&after.row)?;
                }
                for prior in &before_in_places {
                    check_clear_row(prior)?;
                }
                if after_in_places {
                    let after_state = eval_vector_row(leg, query_f32, &after.row);
                    let prior_state = match before_in_places.as_slice() {
                        [] => PriorRowState::Absent,
                        [prior] if prior.place == after.row.place && prior.id == after.row.id => {
                            PriorRowState::Known(eval_vector_row(leg, query_f32, prior))
                        }
                        [prior] => {
                            changes.push(ExactVectorChange::Delete {
                                id: prior.id.clone(),
                                place: prior.place.clone(),
                                before: PriorRowState::Known(eval_vector_row(leg, query_f32, prior)),
                            });
                            PriorRowState::Absent
                        }
                        _ => PriorRowState::Unknown,
                    };
                    let projected = RankedEntry {
                        row: projection.copy(&after.row),
                        origin: after.origin,
                    };
                    changes.push(ExactVectorChange::Upsert {
                        id: after.row.id.clone(),
                        place: after.row.place.clone(),
                        before: prior_state,
                        after: after_state,
                        row: projected,
                    });
                } else {
                    for prior in before_in_places {
                        changes.push(ExactVectorChange::Delete {
                            id: prior.id.clone(),
                            place: prior.place.clone(),
                            before: PriorRowState::Known(eval_vector_row(leg, query_f32, prior)),
                        });
                    }
                }
            }
            RankedChangeEvent::Delete { table, place, id, before }
                if *table == leg.predicate.table && leg.predicate.admits_place(place) =>
            {
                for prior in before {
                    check_clear_row(prior)?;
                }
                let prior_state = match before.as_slice() {
                    [prior] if &prior.place == place && &prior.id == id => {
                        PriorRowState::Known(eval_vector_row(leg, query_f32, prior))
                    }
                    _ => PriorRowState::Unknown,
                };
                changes.push(ExactVectorChange::Delete {
                    id: id.clone(),
                    place: place.clone(),
                    before: prior_state,
                });
            }
            _ => {}
        }
    }
    Ok(changes)
}

fn eval_text_row(
    leg: &TextLegSpec,
    query: &TextQuery,
    terms: &[TextTermSpec],
    row: &Row,
) -> TextRowAnalysis {
    analyze_text_row(query, terms, &leg.column, row, |r| leg.predicate.matches(r))
}

fn extract_text_batch(
    leg: &TextLegSpec,
    query: &TextQuery,
    terms: &[TextTermSpec],
    projection: &Projection,
    events: &[RankedChangeEvent],
) -> Result<Vec<ExactTextChange<RankedEntry<Row>>>, RefillReason> {
    let mut changes = Vec::new();
    for event in events {
        match event {
            RankedChangeEvent::Touched { table, place }
                if *table == leg.predicate.table && leg.predicate.admits_place(place) =>
            {
                return Err(RefillReason::MissingPriorImage);
            }
            RankedChangeEvent::Put { table, after, before } if *table == leg.predicate.table => {
                let after_in_places = leg.predicate.admits_place(&after.row.place);
                let before_in_places: Vec<&Row> = before
                    .iter()
                    .filter(|prior| leg.predicate.admits_place(&prior.place))
                    .collect();
                if !after_in_places && before_in_places.is_empty() {
                    continue;
                }
                if after_in_places {
                    check_clear_row(&after.row)?;
                }
                for prior in &before_in_places {
                    check_clear_row(prior)?;
                }
                if after_in_places {
                    let after_analysis = eval_text_row(leg, query, terms, &after.row);
                    let prior_state = match before_in_places.as_slice() {
                        [] => PriorRowState::Absent,
                        [prior] if prior.place == after.row.place && prior.id == after.row.id => {
                            PriorRowState::Known(eval_text_row(leg, query, terms, prior))
                        }
                        [prior] => {
                            changes.push(ExactTextChange::Delete {
                                id: prior.id.clone(),
                                place: prior.place.clone(),
                                before: PriorRowState::Known(eval_text_row(leg, query, terms, prior)),
                            });
                            PriorRowState::Absent
                        }
                        _ => PriorRowState::Unknown,
                    };
                    let projected = RankedEntry {
                        row: projection.copy(&after.row),
                        origin: after.origin,
                    };
                    changes.push(ExactTextChange::Upsert {
                        id: after.row.id.clone(),
                        place: after.row.place.clone(),
                        before: prior_state,
                        after: after_analysis,
                        row: projected,
                    });
                } else {
                    for prior in before_in_places {
                        changes.push(ExactTextChange::Delete {
                            id: prior.id.clone(),
                            place: prior.place.clone(),
                            before: PriorRowState::Known(eval_text_row(leg, query, terms, prior)),
                        });
                    }
                }
            }
            RankedChangeEvent::Delete { table, place, id, before }
                if *table == leg.predicate.table && leg.predicate.admits_place(place) =>
            {
                for prior in before {
                    check_clear_row(prior)?;
                }
                let prior_state = match before.as_slice() {
                    [prior] if &prior.place == place && &prior.id == id => {
                        PriorRowState::Known(eval_text_row(leg, query, terms, prior))
                    }
                    _ => PriorRowState::Unknown,
                };
                changes.push(ExactTextChange::Delete {
                    id: id.clone(),
                    place: place.clone(),
                    before: prior_state,
                });
            }
            _ => {}
        }
    }
    Ok(changes)
}

fn check_fused_ceilings(
    ceilings: &[FusedCeiling],
    table: &TableName,
    row: &Row,
) -> Result<bool, RefillReason> {
    for ceiling in ceilings {
        if &ceiling.table != table {
            continue;
        }
        let Some(Value::Vector(stored)) = row.columns.get(&ceiling.column) else {
            return Ok(false);
        };
        let Some(distance) = exact_cosine_distance(stored, &ceiling.query) else {
            return Ok(false);
        };
        if distance > ceiling.within {
            return Ok(false);
        }
    }
    Ok(true)
}

fn eval_partner_key(partner: &JoinedPartnerSpec, row: &Row) -> Option<Value> {
    if !partner.predicate.matches(row) {
        return None;
    }
    partner.right_key_column.value(row)
}

fn extract_partner_batch(
    partner: &JoinedPartnerSpec,
    events: &[RankedChangeEvent],
) -> Result<Vec<JoinedPartnerChange>, RefillReason> {
    let mut changes = Vec::new();
    for event in events {
        match event {
            RankedChangeEvent::Touched { table, place }
                if *table == partner.predicate.table && partner.predicate.admits_place(place) =>
            {
                return Err(RefillReason::MissingPriorImage);
            }
            RankedChangeEvent::Put { table, after, before }
                if *table == partner.predicate.table =>
            {
                let after_in_places = partner.predicate.admits_place(&after.row.place);
                let before_in_places: Vec<&Row> = before
                    .iter()
                    .filter(|prior| partner.predicate.admits_place(&prior.place))
                    .collect();
                if !after_in_places && before_in_places.is_empty() {
                    continue;
                }
                if after_in_places {
                    check_clear_row(&after.row)?;
                }
                for prior in &before_in_places {
                    check_clear_row(prior)?;
                }
                if after_in_places {
                    let after_key = eval_partner_key(partner, &after.row);
                    let prior_state = match before_in_places.as_slice() {
                        [] => PriorRowState::Absent,
                        [prior] if prior.place == after.row.place && prior.id == after.row.id => {
                            PriorRowState::Known(eval_partner_key(partner, prior))
                        }
                        [prior] => {
                            changes.push(JoinedPartnerChange::Delete {
                                before: PriorRowState::Known(eval_partner_key(partner, prior)),
                            });
                            PriorRowState::Absent
                        }
                        _ => PriorRowState::Unknown,
                    };
                    changes.push(JoinedPartnerChange::Upsert {
                        before: prior_state,
                        after: after_key,
                    });
                } else {
                    for prior in before_in_places {
                        changes.push(JoinedPartnerChange::Delete {
                            before: PriorRowState::Known(eval_partner_key(partner, prior)),
                        });
                    }
                }
            }
            RankedChangeEvent::Delete { table, place, id, before }
                if *table == partner.predicate.table && partner.predicate.admits_place(place) =>
            {
                for prior in before {
                    check_clear_row(prior)?;
                }
                let prior_state = match before.as_slice() {
                    [prior] if &prior.place == place && &prior.id == id => {
                        PriorRowState::Known(eval_partner_key(partner, prior))
                    }
                    _ => PriorRowState::Unknown,
                };
                changes.push(JoinedPartnerChange::Delete { before: prior_state });
            }
            _ => {}
        }
    }
    Ok(changes)
}

// ── Zero-clone canonical answer fingerprinting ──────────────────────────────

struct ShaWriter<'a>(&'a mut Sha256);

impl Write for ShaWriter<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.update(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn canonical_f64_bits(value: f64) -> u64 {
    if value.is_nan() {
        f64::NAN.to_bits()
    } else {
        value.to_bits()
    }
}

fn hash_bytes(hasher: &mut Sha256, bytes: &[u8]) {
    hasher.update((bytes.len() as u64).to_be_bytes());
    hasher.update(bytes);
}

fn hash_origin(hasher: &mut Sha256, origin: AdapterOrigin) {
    match origin {
        AdapterOrigin::Committed { database, position } => {
            hasher.update([1u8]);
            match database {
                Some(db) => {
                    hasher.update([1u8]);
                    hasher.update(db);
                }
                None => hasher.update([0u8]),
            }
            hasher.update(position.to_be_bytes());
        }
        AdapterOrigin::Staged => hasher.update([2u8]),
    }
}

fn hash_entry(hasher: &mut Sha256, entry: &RankedEntry<Row>, output: &Projection) {
    hash_bytes(hasher, &entry.row.id);
    hash_bytes(hasher, &entry.row.place);
    hash_origin(hasher, entry.origin);
    let kept_count = entry
        .row
        .columns
        .keys()
        .filter(|name| output.keeps(name))
        .count() as u64;
    hasher.update(kept_count.to_be_bytes());
    let mut writer = ShaWriter(hasher);
    for (name, value) in &entry.row.columns {
        if output.keeps(name) {
            let _ = bincode::serialize_into(&mut writer, &(name.as_str(), value));
        }
    }
}

fn hash_vector_counter(hasher: &mut Sha256, counter: ExactVectorCounter) {
    hasher.update(counter.examined.to_be_bytes());
    hasher.update(counter.beyond.to_be_bytes());
    match counter.within {
        Some(w) => {
            hasher.update([1u8]);
            hasher.update(canonical_f64_bits(w.0).to_be_bytes());
        }
        None => hasher.update([0u8]),
    }
}

fn hash_inner_answer(hasher: &mut Sha256, inner: &RankedInner, output: &Projection) {
    match inner {
        RankedInner::Spatial { operator, .. } => {
            hasher.update([1u8, u8::from(operator.truncated())]);
            let mut count = 0u64;
            for (_, rank, entry) in operator.top_entries() {
                count += 1;
                hasher.update(canonical_f64_bits(rank.score.0).to_be_bytes());
                hasher.update(rank.cell.to_be_bytes());
                hash_entry(hasher, entry, output);
            }
            hasher.update(count.to_be_bytes());
        }
        RankedInner::Vector { operator, .. } => {
            hasher.update([2u8, u8::from(operator.truncated())]);
            hash_vector_counter(hasher, operator.counter());
            let mut count = 0u64;
            for (_, score, entry) in operator.top_entries() {
                count += 1;
                hasher.update(canonical_f64_bits(score.0).to_be_bytes());
                hash_entry(hasher, entry, output);
            }
            hasher.update(count.to_be_bytes());
        }
        RankedInner::Text { operator, .. } => {
            hasher.update([3u8, u8::from(operator.truncated())]);
            let mut count = 0u64;
            for (_, score, entry) in operator.top_entries() {
                count += 1;
                hasher.update(canonical_f64_bits(score.0).to_be_bytes());
                hash_entry(hasher, entry, output);
            }
            hasher.update(count.to_be_bytes());
        }
        RankedInner::Fused { operator, .. } => {
            hasher.update([4u8, u8::from(operator.pre_require_all_truncated())]);
            hasher.update((operator.leg_truncated().len() as u64).to_be_bytes());
            for &flag in operator.leg_truncated() {
                hasher.update([u8::from(flag)]);
            }
            hasher.update((operator.leg_served().len() as u64).to_be_bytes());
            for served in operator.leg_served() {
                match served {
                    Some(counter) => {
                        hasher.update([1u8]);
                        hash_vector_counter(hasher, *counter);
                    }
                    None => hasher.update([0u8]),
                }
            }
            let snap = operator.snapshot();
            hasher.update((snap.len() as u64).to_be_bytes());
            for entry in snap {
                hash_bytes(hasher, entry.table.schema.as_bytes());
                hash_bytes(hasher, entry.table.name.as_bytes());
                hasher.update(canonical_f64_bits(entry.score.0).to_be_bytes());
                hasher.update((entry.ranks.len() as u64).to_be_bytes());
                for rank in &entry.ranks {
                    match rank {
                        Some(r) => {
                            hasher.update([1u8]);
                            hasher.update(r.to_be_bytes());
                        }
                        None => hasher.update([0u8]),
                    }
                }
                hash_entry(hasher, &entry.row, output);
            }
        }
        RankedInner::Joined { left, guard, .. } => {
            hasher.update([5u8, u8::from(guard.is_left_complete())]);
            hash_inner_answer(hasher, left, output);
        }
    }
}

fn compute_answer_fingerprint(inner: &RankedInner, output: &Projection) -> RankedAnswerFingerprint {
    let mut hasher = Sha256::new_with_prefix(b"rtdb.maintained.ranked-answer-fingerprint.v1\0");
    hash_inner_answer(&mut hasher, inner, output);
    RankedAnswerFingerprint(hasher.finalize().into())
}

// ── Adversarial & positive unit tests ───────────────────────────────────────

#[cfg(test)]
mod tests {
    use rtdb_value::coord::{Cut, Version};

    use super::*;
    use crate::{
        filter::Compare,
        model::{ColumnDef, ColumnType, IndexDef, IndexKind},
        query::{RankedPageMeta, RankedPosition, ReadFootprint, TextServed},
    };

    fn table(name: &str) -> TableName {
        TableName::new("app", name).unwrap()
    }

    fn ver(generation: u64, tag: u8) -> RankedIndexVersion {
        RankedIndexVersion {
            table_generation: generation,
            projection_identity: [tag; 32],
            router_generation: None,
        }
    }

    fn origin(pos: u64) -> AdapterOrigin {
        AdapterOrigin::Committed { database: None, position: pos }
    }

    fn cursor_at(score: F64, id: &[u8], place: &[u8]) -> RankedCursor {
        RankedCursor {
            cut: Cut::new([1; 16], 10),
            generation: [2; 32],
            ranking: [3; 32],
            position: RankedPosition {
                table: None,
                score,
                cell: 0,
                id: id.to_vec(),
                place: place.to_vec(),
                version: Version(10),
                ordinal: 0,
                valid_from: i64::MIN,
            },
        }
    }

    fn pred(tbl: &str, places: &[&str], filter: Option<Filter>) -> Predicate {
        Predicate {
            table: table(tbl),
            places: places.iter().map(|p| p.as_bytes().to_vec()).collect(),
            families: BTreeSet::new(),
            valid: ValidSelect::All,
            filter,
        }
    }

    fn mk_row(id: &str, place: &str, cols: impl IntoIterator<Item = (&'static str, Value)>) -> Row {
        Row {
            id: id.as_bytes().to_vec(),
            place: place.as_bytes().to_vec(),
            units: BTreeSet::new(),
            valid: ValidTime::ALWAYS,
            expires: None,
            columns: cols.into_iter().map(|(k, v)| (k.to_owned(), v)).collect(),
        }
    }

    fn clear_page(events: Vec<RankedChangeEvent>) -> RankedChangePage {
        RankedChangePage {
            restored: false,
            groups: vec![RankedCommitGroup { erasure_clear: true, events }],
        }
    }

    #[test]
    fn minimal_projection_excludes_wide_blobs_and_unifies_shared_fused_table() {
        let p = pred(
            "docs",
            &["p1"],
            Some(Filter::Compare {
                column: Column::Field("tag".into()),
                op: Compare::Eq,
                value: Value::Utf8("ok".into()),
            }),
        );
        let spec = RankedStateSpec::Fused {
            legs: vec![
                FusedLegSpec {
                    weight: F64(1.0),
                    kind: FusedLegSpecKind::Vector(VectorLegSpec {
                        predicate: p.clone(),
                        index: "v_idx".into(),
                        column: "emb".into(),
                        query_vector: vec![F32(1.0), F32(0.0)],
                        within: Some(F64(0.5)),
                        tracks_counters: true,
                    }),
                },
                FusedLegSpec {
                    weight: F64(1.0),
                    kind: FusedLegSpecKind::Text(TextLegSpec {
                        predicate: p,
                        index: "t_idx".into(),
                        column: "body".into(),
                        analyzer: TextAnalyzer(rtdb_text::Analyzer::Simple),
                        query_text: "fox".into(),
                    }),
                },
            ],
            limit: 4,
            lookahead: 4,
            require_all: false,
            projection: RankedProjection::columns(BTreeSet::from(["title".to_owned()])),
        };
        let p0 = spec.effective_projection_for_leg(0).unwrap();
        let p1 = spec.effective_projection_for_leg(1).unwrap();
        // Both legs on `app.docs` get the identical minimal union (no `blob` column, no Projection::All).
        assert_eq!(p0, p1);
        assert_eq!(
            p0,
            Projection::Columns(BTreeSet::from([
                "title".to_owned(),
                "tag".to_owned(),
                "emb".to_owned(),
                "body".to_owned(),
            ]))
        );
    }

    #[test]
    fn spatial_cross_place_move_multi_place_duplicate_ids_and_before_image_gap() {
        let leg = SpatialLegSpec {
            predicate: pred("places", &["p1", "p2"], None),
            index: "geo".into(),
            column: "loc".into(),
            area: SpatialArea::Near { lon: F64(0.0), lat: F64(0.0), radius_m: F64(100_000.0) },
        };
        let spec = RankedStateSpec::Spatial {
            leg: leg.clone(),
            limit: 2,
            lookahead: 2,
            projection: RankedProjection::columns(BTreeSet::from(["name".to_owned()])),
        };
        let mut session = RankedSeedSession::new(spec, 1 << 20).unwrap();
        let RankedSeedStep::Read { leg_index, kind, query, .. } = session.next_step() else {
            panic!("expected spatial read");
        };
        assert_eq!((leg_index, kind), (0, RankedSeedReadKind::RankedPage));
        assert!(matches!(query.shape, Shape::Spatial { limit: 5, .. }));

        // Two rows with the SAME id "dup" at DIFFERENT places "p1" and "p2" plus wide unused blob.
        let r1 = mk_row(
            "dup",
            "p1",
            [
                ("name", Value::Utf8("at-p1".into())),
                ("loc", Value::Point { lon: F64(0.0), lat: F64(0.0) }),
                ("blob", Value::Utf8("X".repeat(8192))),
            ],
        );
        let r2 = mk_row(
            "dup",
            "p2",
            [
                ("name", Value::Utf8("at-p2".into())),
                ("loc", Value::Point { lon: F64(0.01), lat: F64(0.0) }),
            ],
        );
        let scorer = SpatialRowScorer::new(&leg.area, "loc").unwrap();
        let s1 = scorer.score_row(&r1).unwrap().unwrap().score;
        let s2 = scorer.score_row(&r2).unwrap().unwrap().score;

        let page = RankedPage {
            rows: vec![((r1.clone(), origin(1)), s1), ((r2.clone(), origin(2)), s2)],
            resume: None,
            footprint: ReadFootprint::from(&leg.predicate),
            meta: Some(RankedPageMeta { index_version: ver(7, 1), text_served: None }),
        };
        session.ingest_ranked_page(0, page, None).unwrap();
        let mut state = session.finish().unwrap();
        // Output projection strips `loc` and `blob` while preserving `origin` (`_pos`).
        let RankedSnapshot::Spatial { entries, truncated } = state.snapshot_answer() else {
            panic!("expected Spatial snapshot");
        };
        assert!(!truncated);
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].0.row.place, b"p1");
        assert_eq!(entries[0].0.origin, origin(1));
        assert!(!entries[0].0.row.columns.contains_key("blob"));
        assert!(!entries[0].0.row.columns.contains_key("loc"));
        assert_eq!(entries[1].0.row.place, b"p2");

        // Cross-place move of ("dup", "p1") OUT of selected places to "p3" must retract ("dup", "p1")!
        let moved = mk_row(
            "dup",
            "p3",
            [
                ("name", Value::Utf8("at-p3".into())),
                ("loc", Value::Point { lon: F64(0.0), lat: F64(0.0) }),
            ],
        );
        let step = state.step_page(&clear_page(vec![RankedChangeEvent::Put {
            table: table("places"),
            after: RankedEntry { row: moved, origin: origin(3) },
            before: vec![r1],
        }]));
        assert!(matches!(step, RankedStateStep::Changed { .. }));
        let RankedSnapshot::Spatial { entries, .. } = state.snapshot_answer() else {
            unreachable!()
        };
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].0.row.place, b"p2");

        // Before-image gap on Delete must poison with MissingPriorImage.
        let gap = state.step_page(&clear_page(vec![RankedChangeEvent::Delete {
            table: table("places"),
            place: b"p2".to_vec(),
            id: b"dup".to_vec(),
            before: Vec::new(),
        }]));
        assert_eq!(gap, RankedStateStep::NeedsRefill(RefillReason::MissingPriorImage));
        assert!(state.is_poisoned());
        assert_eq!(state.retained_bytes(), 0);
    }

    #[test]
    fn vector_multipage_seed_preserves_exact_page_limit_ties_and_refuses_tight_budget() {
        // Multi-page exact vector seed: limit=100, lookahead=40 -> target=140, need=141 > 128!
        // Page 1 and Page 2 MUST both request limit=128 so RTDB `ranked_digest` matches cursor!
        let leg = VectorLegSpec {
            predicate: pred("items", &["p1"], None),
            index: "emb_idx".into(),
            column: "emb".into(),
            query_vector: vec![F32(1.0), F32(0.0)],
            within: None,
            tracks_counters: true,
        };
        let spec = RankedStateSpec::Vector {
            leg: leg.clone(),
            limit: 100,
            lookahead: 40,
            projection: RankedProjection::columns(BTreeSet::new()),
        };
        let mut session = RankedSeedSession::new(spec.clone(), 1 << 20).unwrap();

        let served = VectorServed {
            mode: Nearness::Exact,
            exact: true,
            bound: F64(2.0),
            examined: 20_000, // > 16_384 old cliff!
            beyond: 0,
        };
        let mk_vec_row = |i: usize| {
            mk_row(
                &format!("row-{i:05}"),
                "p1",
                [("emb", Value::Vector(vec![F32(1.0), F32(0.0)]))],
            )
        };

        let RankedSeedStep::Read { query: q1, .. } = session.next_step() else { panic!() };
        assert!(matches!(q1.shape, Shape::Vector { limit: 128, after: None, .. }));
        let page1 = RankedPage {
            rows: (0..128).map(|i| ((mk_vec_row(i), origin(i as u64)), F64(0.0))).collect(),
            resume: Some(cursor_at(F64(0.0), b"row-00127", b"p1")),
            footprint: ReadFootprint::from(&leg.predicate),
            meta: Some(RankedPageMeta { index_version: ver(2, 9), text_served: None }),
        };
        session.ingest_ranked_page(0, page1, Some(served)).unwrap();

        let RankedSeedStep::Read { query: q2, .. } = session.next_step() else { panic!() };
        assert!(matches!(q2.shape, Shape::Vector { limit: 128, after: Some(_), .. }));
        // Page 2 supplies rows 128..150; rows 128..140 fill lookahead (total 140), row 140 sets exact cutoff.
        let page2 = RankedPage {
            rows: (128..150).map(|i| ((mk_vec_row(i), origin(i as u64)), F64(0.0))).collect(),
            resume: Some(cursor_at(F64(0.0), b"row-00149", b"p1")),
            footprint: ReadFootprint::from(&leg.predicate),
            meta: Some(RankedPageMeta { index_version: ver(2, 9), text_served: None }),
        };
        session.ingest_ranked_page(0, page2, Some(served)).unwrap();
        assert_eq!(session.next_step(), RankedSeedStep::Ready);

        let mut state = session.finish().unwrap();
        assert!(!state.is_complete());
        assert!(state.truncated());
        assert!(state.snapshot_bytes_checked().unwrap() > 0);

        // Changed custody (unit-bearing write) immediately invalidates with ErasureInvalidated.
        let mut unit_row = mk_vec_row(0);
        unit_row.units.insert(b"custody-unit".to_vec());
        assert_eq!(
            state.step_page(&clear_page(vec![RankedChangeEvent::Put {
                table: table("items"),
                after: RankedEntry { row: unit_row, origin: origin(999) },
                before: vec![mk_vec_row(0)],
            }])),
            RankedStateStep::NeedsRefill(RefillReason::ErasureInvalidated),
        );

        // Pre-page tight memory budget refuses cleanly and zeroes buffers.
        let mut tight = RankedSeedSession::new(spec, 64).unwrap();
        let tiny_page = RankedPage {
            rows: vec![((mk_vec_row(0), origin(1)), F64(0.0))],
            resume: None,
            footprint: ReadFootprint::from(&leg.predicate),
            meta: Some(RankedPageMeta { index_version: ver(2, 9), text_served: None }),
        };
        assert_eq!(
            tight.ingest_ranked_page(0, tiny_page, Some(served)),
            Err(RefillReason::MemoryBound),
        );
        assert_eq!(tight.retained_bytes(), 0);
    }

    #[test]
    fn text_exact_corpus_drift_and_published_epoch_rebaseline_through_ranked_state() {
        let leg = TextLegSpec {
            predicate: pred("docs", &["p1"], None),
            index: "search".into(),
            column: "body".into(),
            analyzer: TextAnalyzer(rtdb_text::Analyzer::Simple),
            query_text: "audit".into(),
        };
        let spec = RankedStateSpec::Text {
            leg: leg.clone(),
            limit: 2,
            lookahead: 2,
            projection: RankedProjection::all(),
        };
        let q = TextQuery::analyzed(rtdb_text::Analyzer::Simple, "audit").unwrap();
        let terms = TextTermSpec::from_query(&q).unwrap();

        let d1 = mk_row("d1", "p1", [("body", Value::Utf8("audit audit".into()))]);
        let stats = TextStatistics { documents: 1, length: 2, frequencies: vec![1] };
        let cand = analyze_text_row(&q, &terms, "body", &d1, |_| true).into_candidate(&terms);
        let score = score_text_candidate(&stats, &terms, &cand);

        // 1. Exact mode with complete set: unrelated doc shifts avgdl -> rescored incrementally!
        let mut exact_sess = RankedSeedSession::new(spec.clone(), 1 << 20).unwrap();
        exact_sess
            .ingest_ranked_page(
                0,
                RankedPage {
                    rows: vec![((d1.clone(), origin(1)), score)],
                    resume: None,
                    footprint: ReadFootprint::from(&leg.predicate),
                    meta: Some(RankedPageMeta {
                        index_version: ver(3, 5),
                        text_served: Some(TextServed {
                            statistics: stats.clone(),
                            mode: TextCorpusMode::Exact,
                        }),
                    }),
                },
                None,
            )
            .unwrap();
        let mut exact_state = exact_sess.finish().unwrap();
        let fp_before = exact_state.answer_fingerprint();
        let unrelated = mk_row("u1", "p1", [("body", Value::Utf8("one two three four five".into()))]);
        let step = exact_state.step_page(&clear_page(vec![RankedChangeEvent::Put {
            table: table("docs"),
            after: RankedEntry { row: unrelated.clone(), origin: origin(2) },
            before: Vec::new(),
        }]));
        match step {
            RankedStateStep::Changed { fingerprint } => assert_ne!(fingerprint, fp_before),
            other => panic!("expected Changed BM25 rescore, got {other:?}"),
        }

        // 2. PublishedEpoch mode: same unrelated doc insert forces CorpusStatsDrifted refill!
        let mut pub_sess = RankedSeedSession::new(spec, 1 << 20).unwrap();
        pub_sess
            .ingest_ranked_page(
                0,
                RankedPage {
                    rows: vec![((d1, origin(1)), score)],
                    resume: None,
                    footprint: ReadFootprint::from(&leg.predicate),
                    meta: Some(RankedPageMeta {
                        index_version: ver(3, 5),
                        text_served: Some(TextServed {
                            statistics: stats,
                            mode: TextCorpusMode::PublishedEpoch,
                        }),
                    }),
                },
                None,
            )
            .unwrap();
        let mut pub_state = pub_sess.finish().unwrap();
        assert_eq!(
            pub_state.step_page(&clear_page(vec![RankedChangeEvent::Put {
                table: table("docs"),
                after: RankedEntry { row: unrelated, origin: origin(2) },
                before: Vec::new(),
            }])),
            RankedStateStep::NeedsRefill(RefillReason::CorpusStatsDrifted),
        );
    }

    #[test]
    fn joined_partner_only_mutation_index_version_drift_and_sys_catalog_invalidate() {
        let left_leg = VectorLegSpec {
            predicate: pred("chunks", &["p1"], None),
            index: "emb_idx".into(),
            column: "emb".into(),
            query_vector: vec![F32(1.0), F32(0.0)],
            within: None,
            tracks_counters: true,
        };
        let partner = JoinedPartnerSpec {
            predicate: pred("heads", &["p1"], None),
            left_key_column: JoinKeyColumn::Field("head_id".into()),
            right_key_column: JoinKeyColumn::Id,
            right_index: None,
        };
        let spec = RankedStateSpec::Joined {
            left: Box::new(RankedStateSpec::Vector {
                leg: left_leg.clone(),
                limit: 2,
                lookahead: 2,
                projection: RankedProjection::columns(BTreeSet::from(["title".to_owned()])),
            }),
            partner,
        };

        let mut session = RankedSeedSession::new(spec, 1 << 20).unwrap();
        // Step 0: left vector leg.
        assert!(matches!(
            session.next_step(),
            RankedSeedStep::Read { leg_index: 0, kind: RankedSeedReadKind::RankedPage, .. }
        ));
        let left_row = mk_row(
            "c1",
            "p1",
            [
                ("title", Value::Utf8("chunk-1".into())),
                ("head_id", Value::Id(b"h1".to_vec())),
                ("emb", Value::Vector(vec![F32(1.0), F32(0.0)])),
            ],
        );
        session
            .ingest_ranked_page(
                0,
                RankedPage {
                    rows: vec![((left_row, origin(1)), F64(0.0))],
                    resume: None,
                    footprint: ReadFootprint::from(&left_leg.predicate),
                    meta: Some(RankedPageMeta { index_version: ver(1, 1), text_served: None }),
                },
                Some(VectorServed {
                    mode: Nearness::Exact,
                    exact: true,
                    bound: F64(2.0),
                    examined: 1,
                    beyond: 0,
                }),
            )
            .unwrap();

        // Step 1: partner Describe (zero partner table scan!).
        assert!(matches!(
            session.next_step(),
            RankedSeedStep::Read { leg_index: 1, kind: RankedSeedReadKind::PartnerDescribe, .. }
        ));
        let partner_def = TableDef {
            table: table("heads"),
            columns: vec![ColumnDef {
                name: "status".into(),
                ty: ColumnType::Utf8,
                nullable: false,
                backfill: None,
            }],
            indexes: vec![IndexDef {
                name: "by_status".into(),
                kind: IndexKind::Ordered { columns: vec!["status".into()] },
            }],
            valid_time: false,
            expires: false,
            place_by: None,
            domain: None,
        };
        session
            .ingest_describe(
                1,
                &Described {
                    def: partner_def.clone(),
                    uncovered_fields: BTreeSet::new(),
                    added: BTreeMap::new(),
                    staged: Vec::new(),
                },
            )
            .unwrap();
        assert_eq!(session.next_step(), RankedSeedStep::Ready);

        let mut state = session.finish().unwrap();

        // Unrelated partner key while left_complete == true stays Quiet!
        let unrelated_partner = mk_row("h999", "p1", [("status", Value::Utf8("live".into()))]);
        assert_eq!(
            state.step_page(&clear_page(vec![RankedChangeEvent::Put {
                table: table("heads"),
                after: RankedEntry { row: unrelated_partner, origin: origin(2) },
                before: Vec::new(),
            }])),
            RankedStateStep::Quiet,
        );

        // Partner-only mutation matching resident left key "h1" triggers PartnerMutation!
        let matching_partner = mk_row("h1", "p1", [("status", Value::Utf8("retired".into()))]);
        assert_eq!(
            state.step_page(&clear_page(vec![RankedChangeEvent::Put {
                table: table("heads"),
                after: RankedEntry { row: matching_partner, origin: origin(3) },
                before: Vec::new(),
            }])),
            RankedStateStep::NeedsRefill(RefillReason::PartnerMutation),
        );

        // Index version drift & sys.catalog write both force IndexVersionChanged.
        let partner_id = partner_table_identity(&partner_def, None).unwrap();
        let mut session2 = RankedSeedSession::new(state.spec().clone(), 1 << 20).unwrap();
        session2
            .ingest_ranked_page(
                0,
                RankedPage {
                    rows: Vec::new(),
                    resume: None,
                    footprint: ReadFootprint::from(&left_leg.predicate),
                    meta: Some(RankedPageMeta { index_version: ver(1, 1), text_served: None }),
                },
                Some(VectorServed {
                    mode: Nearness::Exact,
                    exact: true,
                    bound: F64(2.0),
                    examined: 0,
                    beyond: 0,
                }),
            )
            .unwrap();
        session2
            .ingest_describe(
                1,
                &Described {
                    def: partner_def,
                    uncovered_fields: BTreeSet::new(),
                    added: BTreeMap::new(),
                    staged: Vec::new(),
                },
            )
            .unwrap();
        let mut state2 = session2.finish().unwrap();
        assert!(state2
            .check_index_versions(&[
                ver(1, 1),
                RankedIndexVersion {
                    table_generation: 0,
                    projection_identity: partner_id,
                    router_generation: None,
                },
            ])
            .is_ok());
        assert_eq!(
            state2.step_page(&clear_page(vec![RankedChangeEvent::Put {
                table: TableName::new("sys", "catalog").unwrap(),
                after: RankedEntry { row: mk_row("cat", "sys", []), origin: origin(4) },
                before: Vec::new(),
            }])),
            RankedStateStep::NeedsRefill(RefillReason::IndexVersionChanged),
        );
    }

    #[test]
    fn fused_shared_table_rank_displacement_and_cross_page_version_drift() {
        let p = pred("docs", &["p1"], None);
        let spec = RankedStateSpec::Fused {
            legs: vec![
                FusedLegSpec {
                    weight: F64(1.0),
                    kind: FusedLegSpecKind::Vector(VectorLegSpec {
                        predicate: p.clone(),
                        index: "v_idx".into(),
                        column: "emb".into(),
                        query_vector: vec![F32(1.0), F32(0.0)],
                        within: Some(F64(1.0)),
                        tracks_counters: true,
                    }),
                },
                FusedLegSpec {
                    weight: F64(1.0),
                    kind: FusedLegSpecKind::Text(TextLegSpec {
                        predicate: p.clone(),
                        index: "t_idx".into(),
                        column: "body".into(),
                        analyzer: TextAnalyzer(rtdb_text::Analyzer::Simple),
                        query_text: "fox".into(),
                    }),
                },
            ],
            limit: 2,
            lookahead: 4,
            require_all: false,
            projection: RankedProjection::columns(BTreeSet::from(["title".to_owned()])),
        };
        let tq = TextQuery::analyzed(rtdb_text::Analyzer::Simple, "fox").unwrap();
        let terms = TextTermSpec::from_query(&tq).unwrap();

        let a = mk_row(
            "a",
            "p1",
            [
                ("title", Value::Utf8("A".into())),
                ("emb", Value::Vector(vec![F32(1.0), F32(0.0)])),
                ("body", Value::Utf8("fox fox".into())),
                ("huge", Value::Utf8("Z".repeat(4096))),
            ],
        );
        let b = mk_row(
            "b",
            "p1",
            [
                ("title", Value::Utf8("B".into())),
                ("emb", Value::Vector(vec![F32(1.0), F32(0.5)])),
                ("body", Value::Utf8("fox".into())),
            ],
        );
        let d_b = exact_cosine_distance(&[F32(1.0), F32(0.5)], &[1.0, 0.0]).unwrap();
        let stats = TextStatistics { documents: 2, length: 3, frequencies: vec![2] };
        let s_a = score_text_candidate(
            &stats,
            &terms,
            &analyze_text_row(&tq, &terms, "body", &a, |_| true).into_candidate(&terms),
        );
        let s_b = score_text_candidate(
            &stats,
            &terms,
            &analyze_text_row(&tq, &terms, "body", &b, |_| true).into_candidate(&terms),
        );

        let mut session = RankedSeedSession::new(spec.clone(), 1 << 20).unwrap();
        // Leg 0: Vector page.
        session
            .ingest_ranked_page(
                0,
                RankedPage {
                    rows: vec![((a.clone(), origin(1)), F64(0.0)), ((b.clone(), origin(2)), d_b)],
                    resume: None,
                    footprint: ReadFootprint::from(&p),
                    meta: Some(RankedPageMeta { index_version: ver(1, 1), text_served: None }),
                },
                Some(VectorServed {
                    mode: Nearness::Exact,
                    exact: true,
                    bound: F64(2.0),
                    examined: 2,
                    beyond: 0,
                }),
            )
            .unwrap();
        // Leg 1: Text page (shared table `app.docs`, identical projected image after `effective_projection`).
        session
            .ingest_ranked_page(
                1,
                RankedPage {
                    rows: vec![((a.clone(), origin(1)), s_a), ((b.clone(), origin(2)), s_b)],
                    resume: None,
                    footprint: ReadFootprint::from(&p),
                    meta: Some(RankedPageMeta {
                        index_version: ver(1, 2),
                        text_served: Some(TextServed {
                            statistics: stats,
                            mode: TextCorpusMode::Exact,
                        }),
                    }),
                },
                None,
            )
            .unwrap();
        assert_eq!(session.next_step(), RankedSeedStep::Ready);

        let mut state = session.finish().unwrap();
        // Insert "0" beating "a" on vector tiebreaker ("0" < "a") -> displaces "a" and "b" ranks!
        let c = mk_row(
            "0",
            "p1",
            [
                ("title", Value::Utf8("Zero".into())),
                ("emb", Value::Vector(vec![F32(1.0), F32(0.0)])),
                ("body", Value::Utf8("unrelated".into())),
            ],
        );
        let step = state.step_page(&clear_page(vec![RankedChangeEvent::Put {
            table: table("docs"),
            after: RankedEntry { row: c, origin: origin(3) },
            before: Vec::new(),
        }]));
        assert!(matches!(step, RankedStateStep::Changed { .. }));
        let RankedSnapshot::Fused { entries, pre_require_all_truncated, .. } = state.snapshot_answer()
        else {
            panic!("expected Fused snapshot");
        };
        assert!(pre_require_all_truncated);
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].id, b"a");
        assert_eq!(entries[0].ranks, vec![Some(2), Some(1)]);
        assert!(!entries[0].row.row.columns.contains_key("huge"));
        assert!(!entries[0].row.row.columns.contains_key("emb"));
        assert_eq!(entries[0].row.origin, origin(1));

        // Cross-page index_version drift during multi-page seed fails closed and zeroes session.
        let mut drift_sess = RankedSeedSession::new(spec, 1 << 20).unwrap();
        drift_sess
            .ingest_ranked_page(
                0,
                RankedPage {
                    rows: vec![((a, origin(1)), F64(0.0))],
                    resume: Some(cursor_at(F64(0.0), b"a", b"p1")),
                    footprint: ReadFootprint::from(&p),
                    meta: Some(RankedPageMeta { index_version: ver(1, 1), text_served: None }),
                },
                Some(VectorServed {
                    mode: Nearness::Exact,
                    exact: true,
                    bound: F64(2.0),
                    examined: 2,
                    beyond: 0,
                }),
            )
            .unwrap();
        assert_eq!(
            drift_sess.ingest_ranked_page(
                0,
                RankedPage {
                    rows: vec![((b, origin(2)), d_b)],
                    resume: None,
                    footprint: ReadFootprint::from(&p),
                    meta: Some(RankedPageMeta { index_version: ver(2, 1), text_served: None }),
                },
                Some(VectorServed {
                    mode: Nearness::Exact,
                    exact: true,
                    bound: F64(2.0),
                    examined: 2,
                    beyond: 0,
                }),
            ),
            Err(RefillReason::IndexVersionChanged),
        );
        assert_eq!(drift_sess.retained_bytes(), 0);
    }

    #[test]
    fn ranked_seed_session_bounds_initial_tranches_and_clears_on_live_tighten() {
        let p = pred("docs", &[b"p1"]);
        let spec = RankedStateSpec::Vector {
            leg: VectorLegSpec {
                predicate: p.clone(),
                index: "vec".into(),
                column: "emb".into(),
                query_vector: vec![F32(1.0), F32(0.0)],
                within: None,
                tracks_counters: true,
            },
            limit: 4,
            lookahead: 2,
            projection: RankedProjection::all(),
        };
        // Large account (64 MiB) must still suggest a modest 64 KiB initial tranche rather than reserving 64 MiB.
        let mut sess = RankedSeedSession::new(spec, 64 * 1024 * 1024).unwrap();
        assert_eq!(sess.suggested_page_bytes(0, 64 * 1024 * 1024), INITIAL_SEED_PAGE_BYTES);

        let a = vector_row(b"p1", b"a", [1.0, 0.0]);
        sess.ingest_ranked_page(
            0,
            RankedPage {
                rows: vec![((a, origin(1)), F64(0.0))],
                resume: Some(cursor_at(F64(0.0), b"a", b"p1")),
                footprint: ReadFootprint::from(&p),
                meta: Some(RankedPageMeta { index_version: ver(1, 1), text_served: None }),
            },
            Some(VectorServed {
                mode: Nearness::Exact,
                exact: true,
                bound: F64(2.0),
                examined: 1,
                beyond: 0,
            }),
        )
        .unwrap();
        let retained = sess.retained_bytes();
        assert!(retained > 0);
        // Tightening above current retained succeeds and caps subsequent suggestions.
        sess.tighten_max_bytes(retained + 4096).unwrap();
        assert_eq!(sess.max_bytes(), retained + 4096);
        assert!(sess.suggested_page_bytes(0, 64 * 1024 * 1024) <= 4096);

        // Tightening below already-retained bytes clears all buffered rows immediately.
        assert_eq!(sess.tighten_max_bytes(retained - 1), Err(RefillReason::MemoryBound));
        assert_eq!(sess.retained_bytes(), 0);
    }
}
