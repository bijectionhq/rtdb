//! Candidate selection from the same signed sections as text and ordered reads.

use rtdb_index::{projection::{vector_cell_prefix, vector_flat_range}, section::{SignedEntry, ValidSlice}};
use rtdb_value::{index_key::{prefix_range, split_ordered_place}, place::row_key};
use rtdb_value::{coord::Version, error::{Anomaly, Result}};

use crate::{index_projection::CoveredFilter, filter::Predicate, model::{F32, F64, Row, Value}, read::Admission};
use rtdb_index::{derive::sliced_entry_key, projection::VersionId, ranked_sections::RankedSectionSource};

use super::{Answer, Nearness, RankedPageMeta, RankedWindow, ReadFootprint, Staged, VectorServed};
use rtdb_index::router::{CosineProbe, FirstPageRecall, RouterCalibration, RouterCell};

impl Nearness {
    pub(crate) fn resolve(request: Option<Self>, declared: Option<F64>) -> Self {
        request.unwrap_or(Self::Approximate { recall: declared.unwrap_or(F64(0.95)) })
    }

    pub(crate) fn requires_exact(self) -> bool {
        match self {
            Self::Exact => true,
            Self::Approximate { recall } => recall.0 == 1.0,
        }
    }
}

/// Small filtered populations use exact cosine scoring in either requested mode.
const FLAT_CANDIDATES: u64 = 256;
/// Bounds payload decoding and row point reads independently of the calibrated budget.
const MAX_SECTION_CANDIDATES: usize = 1 << 16;

/// A row version named by a signed vector entry.
pub struct VectorCandidate {
    pub key: Vec<u8>,
    pub version: VersionId,
    pub slice: ValidSlice,
}

/// Section population at the cut, before residual visibility checks and exact scoring.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VectorStatistics {
    pub inspected: usize,
    pub covered_candidates: usize,
}

impl VectorStatistics {
    pub fn combine(self, local: Self) -> Result<Self> {
        let inspected = self.inspected.saturating_add(local.inspected);
        if inspected > MAX_SECTION_CANDIDATES {
            return Err(Anomaly::from_code(rtdb_index::errors::VECTOR_WORK, "The vector read exceeds its section candidate limit"));
        }
        Ok(Self { inspected, covered_candidates: self.covered_candidates + local.covered_candidates })
    }
}

pub struct VectorCandidates<'q> {
    filter: CoveredFilter<'q>,
    window: ValidSlice,
    now: i64,
    code_bytes: usize,
    staged: &'q Staged,
}

impl<'q> VectorCandidates<'q> {
    pub(super) fn new(predicate: &'q Predicate, filter_fields: &'q [String], now: i64, dimensions: usize, staged: &'q Staged) -> Self {
        Self {
            filter: CoveredFilter::new(filter_fields, predicate.row_filter()),
            window: predicate.valid.section_window(),
            now,
            code_bytes: dimensions.div_ceil(8),
            staged,
        }
    }

    pub fn score_cell<'read>(
        &'read self, source: &'read impl RankedSectionSource, generation: u64, path: &[u32],
        inspected: &'read mut VectorStatistics,
    ) -> impl Iterator<Item = Result<VectorCandidate>> + 'read {
        let range = prefix_range(vector_cell_prefix(source.place(), generation, path));
        source.sections().scan_valid_slices(&range, self.window, self.now).filter_map(move |entry| {
            let candidate = self.candidate(entry).and_then(|candidate| {
                *inspected = inspected.combine(VectorStatistics { inspected: 1, covered_candidates: candidate.is_some() as usize })?;
                Ok(candidate)
            });
            candidate.transpose()
        })
    }

    pub fn statistics(&self, source: &impl RankedSectionSource) -> Result<VectorStatistics> {
        let mut statistics = VectorStatistics::default();
        for candidate in self.inspect(source) {
            let covered_candidates = usize::from(candidate?.is_some());
            statistics = statistics.combine(VectorStatistics { inspected: 1, covered_candidates })?;
        }
        Ok(statistics)
    }

    /// Complete admission in source order before any point read. Compact in place
    /// so the second pass visits only places with a surviving covered candidate.
    pub(crate) fn retain_scoring_sources(&self, sources: &mut Vec<impl RankedSectionSource>) -> Result<()> {
        let mut total = VectorStatistics::default();
        let mut kept = 0;
        for index in 0..sources.len() {
            let local = self.statistics(&sources[index])?;
            total = total.combine(local)?;
            if local.covered_candidates != 0 {
                sources.swap(kept, index);
                kept += 1;
            }
        }
        sources.truncate(kept);
        Ok(())
    }

    /// Read the candidates selected for exact rescoring from the same place view used by the statistics phase.
    pub fn score<'read>(
        &'read self, source: &'read impl RankedSectionSource,
    ) -> impl Iterator<Item = Result<VectorCandidate>> + 'read {
        self.inspect(source).filter_map(|candidate| candidate.transpose())
    }

    /// A source version can contribute more than one surviving slice to the ranking.
    fn inspect<'read>(
        &'read self, source: &'read impl RankedSectionSource,
    ) -> impl Iterator<Item = Result<Option<VectorCandidate>>> + 'read {
        let range = vector_flat_range(source.place());
        source.sections().scan_valid_slices(&range, self.window, self.now).into_iter().map(|entry| self.candidate(entry))
    }

    fn candidate(&self, entry: &SignedEntry) -> Result<Option<VectorCandidate>> {
        let corrupt = || Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "A vector section has an invalid entry");
        let (_, slice) = ValidSlice::split(&entry.key).ok_or_else(corrupt)?;
        let (place, rest) = sliced_entry_key(&entry.key).and_then(split_ordered_place).ok_or_else(corrupt)?;
        let depth = usize::from(*rest.get(8).ok_or_else(corrupt)?);
        let (id, rest) = rest.get(9 + depth * 4..).and_then(split_ordered_place).ok_or_else(corrupt)?;
        if id.is_empty() || !rest.is_empty() { return Err(corrupt()); }
        let key = row_key(&place, &id);
        let end = entry.payload.len().checked_sub(self.code_bytes + 8).ok_or_else(corrupt)?;
        let passes = self.filter.matches(&id, &entry.payload[..end]).ok_or_else(corrupt)?;
        Ok((passes && !self.staged.edits(&key)).then_some(VectorCandidate { key, version: entry.version, slice }))
    }
}

/// One top-k window on a pinned vector generation.
pub struct VectorRanking<'q, R> {
    pub(super) column: &'q str,
    pub(super) probe: CosineProbe<'q, F32>,
    pub(super) predicate: &'q Predicate,
    pub(super) mode: Nearness,
    pub(super) window: RankedWindow<'q, R>,
    pub(super) examined: u64,
    /// The closed cosine-distance ceiling, applied after the row filter and before the window.
    pub(super) within: Option<F64>,
    pub(super) beyond: u64,
    pub(super) budget: VectorBudget,
}

pub(super) enum VectorBudget {
    Flat,
    Exact,
    Calibrated(FirstPageRecall),
}

impl<R: Clone> VectorRanking<'_, R> {
    pub(crate) fn with_max_page_bytes(mut self, max_page_bytes: Option<u64>) -> Self {
        self.window = self.window.with_max_page_bytes(max_page_bytes);
        self
    }

    pub(crate) fn without_router(mut self) -> Self {
        self.budget = VectorBudget::Exact;
        self
    }

    pub fn calibrated(mut self) -> Self {
        let Nearness::Approximate { recall } = self.mode else { return self; };
        if self.mode.requires_exact() { return self; }
        self.budget = VectorBudget::Calibrated(FirstPageRecall::new(self.window.required_hits(recall.0)));
        self
    }

    pub(crate) fn calibrated_cells(&self, calibration: &RouterCalibration, leaves: usize) -> usize {
        match self.mode {
            Nearness::Approximate { recall } => calibration.cells(self.window.page_size(), recall.0, leaves),
            Nearness::Exact => leaves,
        }
    }

    /// Whether every candidate at or past `omitted_bound` lies beyond the distance ceiling, so the omitted cells
    /// cannot hold a hit and the ranking is exact under the ceiling whatever its recall target.
    pub fn excludes_omitted(&self, omitted_bound: f64) -> bool {
        (0.0..=2.0).contains(&omitted_bound) && super::beyond_ceiling(F64(omitted_bound), self.within)
    }

    /// RouterModel::probe orders one place by conservative distance.
    /// Keep every tie and return the first excluded bound for the served report.
    pub(crate) fn trim_cells(&self, cells: &mut Vec<RouterCell>) -> Option<f64> {
        self.within?;
        let end = cells.partition_point(|cell| !self.excludes_omitted(cell.lower_bound));
        let bound = cells.get(end)?.lower_bound;
        cells.truncate(end);
        Some(bound)
    }

    /// Certifies the fixed candidate ranking independently of a page cursor.
    pub fn certifies_first_page(&self, omitted_bound: f64) -> bool {
        if !(0.0..=2.0).contains(&omitted_bound) { return false; }
        match &self.budget {
            VectorBudget::Flat | VectorBudget::Exact => false,
            VectorBudget::Calibrated(first_page) => first_page.certifies(omitted_bound),
        }
    }

    pub fn passed_small_population_bound(&self) -> bool { self.examined > FLAT_CANDIDATES }

    /// Marks the most candidates a small place can contribute to an otherwise calibrated ranking.
    pub fn flat_place_limit(&self) -> u64 { self.examined.saturating_add(FLAT_CANDIDATES) }

    pub fn require_flat_place_limit(&self, limit: u64) -> Result<()> {
        if self.examined > limit {
            return Err(Anomaly::from_code(rtdb_index::errors::VECTOR_WORK, "A selected place without a learned router exceeds the flat ranking bound"));
        }
        Ok(())
    }

    pub fn add(&mut self, row: &Row, extra: &R, version: Option<(Version, u64)>, budget: &mut impl Admission) -> Result<()> {
        if !self.predicate.matches(row) { return Ok(()); }
        let Some(Value::Vector(stored)) = row.columns.get(self.column) else { return Ok(()) };
        let Some(distance) = self.probe.distance(stored.iter().map(|value| value.0)) else { return Ok(()) };
        if !(0.0..=2.0).contains(&distance) {
            return Err(Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "Invalid cosine distance"));
        }
        let distance = F64(distance);
        if matches!(self.mode, Nearness::Approximate { .. }) && matches!(self.budget, VectorBudget::Flat) && self.examined == FLAT_CANDIDATES {
            return Err(Anomaly::from_code(rtdb_index::errors::VECTOR_WORK, "The vector population without a learned router exceeds the flat ranking bound"));
        }
        self.examined += 1;
        if super::beyond_ceiling(distance, self.within) {
            self.beyond += 1;
            return Ok(());
        }
        if let VectorBudget::Calibrated(first_page) = &mut self.budget {
            first_page.observe(distance.0);
        }
        match version {
            Some(version) => self.window.add_version(row, extra, distance, version, budget),
            None => self.window.add(row, extra, distance, budget),
        }
    }

    pub fn finish(self) -> Answer<(Row, R)> {
        self.finish_bounded(None, None, 0)
            .expect("unbounded vector finish never fails")
    }

    pub(crate) fn finish_bounded(
        self,
        footprint: Option<ReadFootprint>,
        meta: Option<RankedPageMeta>,
        extra_side_bytes: u64,
    ) -> Result<Answer<(Row, R)>> {
        let side = self.window.vector_side_bytes(extra_side_bytes)?;
        Ok(Answer::Nearest {
            page: self.window.finish_bounded(None, footprint, meta, side)?,
            served: VectorServed { route: crate::query::VectorRoute::Unknown, mode: self.mode, exact: true, bound: F64(2.0), examined: self.examined, beyond: self.beyond },
        })
    }

    pub fn finish_calibrated(self, omitted_bound: Option<f64>) -> Result<Answer<(Row, R)>> {
        self.finish_calibrated_bounded(omitted_bound, None, None, 0)
    }

    pub(crate) fn finish_calibrated_bounded(
        self,
        omitted_bound: Option<f64>,
        footprint: Option<ReadFootprint>,
        meta: Option<RankedPageMeta>,
        extra_side_bytes: u64,
    ) -> Result<Answer<(Row, R)>> {
        let Some(bound) = omitted_bound else { return self.finish_bounded(footprint, meta, extra_side_bytes); };
        let side = self.window.vector_side_bytes(extra_side_bytes)?;
        if !(0.0..=2.0).contains(&bound) {
            return Err(Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "Invalid cosine distance bound"));
        }
        if self.excludes_omitted(bound) {
            return Ok(Answer::Nearest {
                page: self.window.finish_bounded(None, footprint, meta, side)?,
                served: VectorServed { route: crate::query::VectorRoute::Unknown, mode: self.mode, exact: true, bound: F64(bound), examined: self.examined, beyond: self.beyond },
            });
        }
        let uncertified = || Anomaly::from_code(rtdb_index::errors::VECTOR_WORK, "The open vector cells do not certify the requested continuation");
        let Nearness::Approximate { recall } = self.mode else { return Err(uncertified()); };
        if self.mode.requires_exact() { return Err(uncertified()); }
        if !self.window.certifies_recall(bound, recall.0) {
            let error = uncertified();
            return Err(match self.window.required_distance_bound(recall.0) {
                Some(required) => error.with_expected_calibration_bound(required),
                None => error,
            });
        }
        Ok(Answer::Nearest {
            page: self.window.finish_bounded(None, footprint, meta, side)?,
            served: VectorServed { route: crate::query::VectorRoute::Unknown, mode: self.mode, exact: false, bound: F64(bound), examined: self.examined, beyond: self.beyond },
        })
    }
}
