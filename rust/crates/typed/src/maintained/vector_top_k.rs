//! Exact row-local vector top-k incremental maintenance over fixed cosine normalization.
//!
//! Only explicitly exact vector reads (`Nearness::Exact` or `recall == 1.0`, no learned router)
//! are eligible. Approximate vector reads and `NoActiveRouter` / `ReaderLabels` fallbacks never
//! enter this operator.
//!
//! Guarantees:
//! * Uses RTDB's exact `rtdb_index::router::cosine_distance` per-row normalization (zero-norm,
//!   non-finite, or wrong-dimension vectors are excluded from both `examined` and top-k).
//! * Post-filter lookahead (`C06-4` + `F13-Q12`): row predicate and `within` distance ceiling
//!   are applied BEFORE entering `MaintainedTopK`, so selective filters cannot starve lookahead.
//! * Tie-breaking matches RTDB `RankOrder::Ascending` (`score asc`, then `(id, place) asc`).
//! * Tracks `ExactVectorCounter` (`examined`, `beyond`) honestly from exact prior row images
//!   (`PriorRowState`), poisoning with [`RefillReason::MissingPriorImage`] rather than guessing
//!   on unseen rows without prior images, and emitting `Changed` whenever `examined` or `beyond`
//!   changes even if top-`k` rows stayed equal.
//! * Binds [`RankedIndexVersion`] (with `router_generation == None`); any index version change
//!   or router activation poisons immediately.

use std::collections::BTreeMap;

use rtdb_index::router::cosine_distance;

use crate::model::{F64, Row, Value};

use super::top_k::{
    ExactVectorCounter, MaintainedTopK, PriorRowState, RankedIndexVersion, RankedRowKey,
    RefillReason, TopKChange, TopKDelta, TopKOrder, TopKStep,
};

/// Post-filter exact vector evaluation state of a single row version.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VectorRowState {
    /// Failed row predicate or lacked a valid finite non-zero vector of matching dimension.
    /// Does not contribute to `examined`, `beyond`, or top-`k`.
    Excluded,
    /// Passed row predicate and cosine normalization, but `distance > within`.
    /// Contributes to `examined` and `beyond`, not to top-`k`.
    Beyond(F64),
    /// Passed row predicate, cosine normalization, and `within` ceiling (if any).
    /// Contributes to `examined` and is eligible for top-`k`.
    Candidate(F64),
}

/// Evaluate one row's exact post-filter vector state using RTDB's exact cosine normalization.
pub fn exact_vector_state(
    row: &Row,
    column: &str,
    query: &[f32],
    within: Option<F64>,
    row_matches: impl Fn(&Row) -> bool,
) -> VectorRowState {
    if !row_matches(row) {
        return VectorRowState::Excluded;
    }
    let stored = match row.columns.get(column) {
        Some(Value::Vector(stored)) => Some(stored.as_slice()),
        _ => None,
    };
    exact_vector_state_from_stored(stored, query, within, true)
}

/// Evaluate exact post-filter vector state directly from an optional stored `Value::Vector` slice.
/// Enables host wrappers with their own `Row` type to reuse RTDB's exact normalization and ceiling logic.
pub fn exact_vector_state_from_stored(
    stored: Option<&[crate::model::F32]>,
    query: &[f32],
    within: Option<F64>,
    row_matches: bool,
) -> VectorRowState {
    if !row_matches {
        return VectorRowState::Excluded;
    }
    let Some(stored) = stored else {
        return VectorRowState::Excluded;
    };
    let Some(distance) = exact_cosine_distance(stored, query) else {
        return VectorRowState::Excluded;
    };
    if within.is_some_and(|ceiling| distance > ceiling) {
        VectorRowState::Beyond(distance)
    } else {
        VectorRowState::Candidate(distance)
    }
}

/// Compute exact cosine distance between a stored `Value::Vector` and a fixed query vector.
pub fn exact_cosine_distance(stored: &[crate::model::F32], query: &[f32]) -> Option<F64> {
    cosine_distance(
        stored.iter().map(|component| component.0),
        query.iter().copied(),
    )
    .map(F64)
}

/// One admitted row change in an exact vector watch batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExactVectorChange<R> {
    Upsert {
        id: Vec<u8>,
        place: Vec<u8>,
        before: PriorRowState<VectorRowState>,
        after: VectorRowState,
        row: R,
    },
    Delete {
        id: Vec<u8>,
        place: Vec<u8>,
        before: PriorRowState<VectorRowState>,
    },
}

/// Result of stepping [`MaintainedExactVectorTopK`] over one consolidated commit batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExactVectorStep<R> {
    /// Certified top-`k`, `truncated`, and (when tracked) `VectorServed` counters are unchanged.
    Quiet,
    /// Top-`k`, `truncated`, or tracked `VectorServed` counters changed.
    Changed {
        deltas: Vec<TopKDelta<F64, RankedRowKey, R>>,
        top: Vec<(RankedRowKey, F64, R)>,
        truncated: bool,
        served: ExactVectorCounter,
    },
    /// Maintenance ended; caller must discard state and recompute natively.
    NeedsRefill(RefillReason),
}

/// Passive bounded top-k operator for explicitly exact vector queries.
pub struct MaintainedExactVectorTopK<R> {
    index_version: RankedIndexVersion,
    query: Vec<f32>,
    within: Option<F64>,
    tracks_counters: bool,
    counter: ExactVectorCounter,
    operator: MaintainedTopK<F64, RankedRowKey, R>,
}

impl<R: Clone + PartialEq> MaintainedExactVectorTopK<R> {
    /// Seed from admitted post-filter, post-ceiling baseline candidates.
    ///
    /// Rejects non-exact router-bound versions (`router_generation.is_some()`), zero-norm or
    /// non-finite query vectors, out-of-range `within` ceilings, and inconsistent `counter`
    /// seeds (`examined < beyond` or `counter.within != within`).
    #[allow(clippy::too_many_arguments)]
    pub fn seed<F>(
        index_version: RankedIndexVersion,
        query: Vec<f32>,
        within: Option<F64>,
        tracks_counters: bool,
        counter: ExactVectorCounter,
        limit: usize,
        lookahead: usize,
        max_bytes: u64,
        items: impl IntoIterator<Item = (RankedRowKey, F64, R)>,
        exhausted: bool,
        unseen_cutoff: Option<(F64, RankedRowKey)>,
        measure_bytes: F,
    ) -> Result<Self, RefillReason>
    where
        F: Fn(&RankedRowKey, &F64, &R) -> u64,
    {
        if index_version.router_generation.is_some() {
            return Err(RefillReason::RouterCalibrated);
        }
        if query.is_empty()
            || !query.iter().all(|c| c.is_finite())
            || cosine_distance(query.iter().copied(), query.iter().copied()).is_none()
        {
            return Err(RefillReason::InvalidSeed);
        }
        if let Some(ceiling) = within
            && (!ceiling.0.is_finite() || ceiling.0 < 0.0 || ceiling.0 > 2.0)
        {
            return Err(RefillReason::InvalidSeed);
        }
        if counter.within != within || counter.examined < counter.beyond {
            return Err(RefillReason::InvalidSeed);
        }

        let mut validated = Vec::new();
        for (key, score, row) in items {
            if !score.0.is_finite() || score.0 < 0.0 || score.0 > 2.0 {
                return Err(RefillReason::InvalidSeed);
            }
            if within.is_some_and(|ceiling| score > ceiling) {
                return Err(RefillReason::InvalidSeed);
            }
            validated.push((key, score, row));
        }
        let operator = MaintainedTopK::seed(
            TopKOrder::Ascending,
            limit,
            lookahead,
            max_bytes,
            validated,
            exhausted,
            unseen_cutoff,
            measure_bytes,
        )?;
        let within_count = counter.examined.saturating_sub(counter.beyond);
        if within_count < operator.buffered_len() as u64 {
            return Err(RefillReason::InvalidSeed);
        }
        if operator.is_complete() && within_count != operator.buffered_len() as u64 {
            return Err(RefillReason::InvalidSeed);
        }

        Ok(Self {
            index_version,
            query,
            within,
            tracks_counters,
            counter,
            operator,
        })
    }

    pub fn index_version(&self) -> &RankedIndexVersion { &self.index_version }

    pub fn query(&self) -> &[f32] { &self.query }

    pub fn within(&self) -> Option<F64> { self.within }

    pub fn counter(&self) -> ExactVectorCounter { self.counter }

    pub fn limit(&self) -> usize { self.operator.limit() }

    pub fn lookahead(&self) -> usize { self.operator.lookahead() }

    pub fn retained_bytes(&self) -> u64 { self.operator.retained_bytes() }

    pub fn buffered_len(&self) -> usize { self.operator.buffered_len() }

    pub fn is_complete(&self) -> bool { self.operator.is_complete() }

    pub fn is_poisoned(&self) -> bool { self.operator.is_poisoned() }

    pub fn truncated(&self) -> bool { self.operator.truncated() }

    pub fn cutoff(&self) -> Option<(&F64, &RankedRowKey)> { self.operator.cutoff() }

    pub fn resident_entries(&self) -> impl Iterator<Item = (&RankedRowKey, &F64, &R)> {
        let active = !self.operator.is_poisoned();
        self.operator.resident_entries().filter(move |_| active)
    }

    pub fn top_entries(&self) -> impl Iterator<Item = (&RankedRowKey, &F64, &R)> {
        self.operator.top_entries()
    }

    pub fn snapshot(&self) -> Vec<(RankedRowKey, F64, R)> { self.operator.snapshot() }

    pub fn snapshot_bytes<F>(&self, measure_bytes: F) -> u64
    where
        F: Fn(&RankedRowKey, &F64, &R) -> u64,
    {
        self.operator.snapshot_bytes(measure_bytes)
    }

    pub fn snapshot_bytes_checked<F>(&self, measure_bytes: F) -> Result<u64, RefillReason>
    where
        F: Fn(&RankedRowKey, &F64, &R) -> u64,
    {
        self.operator.snapshot_bytes_checked(measure_bytes)
    }

    /// Verify that table generation, index projection identity, and absence of router binding
    /// still match the baseline; poisons immediately on any drift.
    pub fn check_index_version(&mut self, current: &RankedIndexVersion) -> Result<(), RefillReason> {
        if self.operator.is_poisoned() {
            return Err(RefillReason::Poisoned);
        }
        if current.router_generation.is_some() {
            self.invalidate_with(RefillReason::RouterCalibrated);
            return Err(RefillReason::RouterCalibrated);
        }
        if *current != self.index_version {
            self.invalidate_with(RefillReason::IndexVersionChanged);
            return Err(RefillReason::IndexVersionChanged);
        }
        Ok(())
    }

    pub fn invalidate_erasure(&mut self) {
        self.invalidate_with(RefillReason::ErasureInvalidated);
    }

    pub fn invalidate_restore(&mut self) {
        self.invalidate_with(RefillReason::RestoreInvalidated);
    }

    pub fn invalidate_with(&mut self, reason: RefillReason) {
        self.operator.invalidate_with(reason);
        self.counter = ExactVectorCounter::new(0, 0, self.within);
    }

    /// Apply one consolidated commit batch atomically, updating both post-filter top-`k`
    /// and exact `VectorServed` (`examined`, `beyond`) counters.
    pub fn apply_batch<F>(
        &mut self,
        changes: impl IntoIterator<Item = ExactVectorChange<R>>,
        measure_bytes: F,
    ) -> ExactVectorStep<R>
    where
        F: Fn(&RankedRowKey, &F64, &R) -> u64,
    {
        if self.operator.is_poisoned() {
            return ExactVectorStep::NeedsRefill(RefillReason::Poisoned);
        }

        // Consolidate per-key changes in commit order: preserve the earliest prior state
        // before this batch and the final post-commit state.
        let mut consolidated: BTreeMap<
            RankedRowKey,
            (PriorRowState<VectorRowState>, Option<(VectorRowState, R)>),
        > = BTreeMap::new();
        for change in changes {
            match change {
                ExactVectorChange::Upsert { id, place, before, after, row } => {
                    let key = (id, place);
                    match consolidated.get_mut(&key) {
                        Some((_, final_after)) => *final_after = Some((after, row)),
                        None => {
                            consolidated.insert(key, (before, Some((after, row))));
                        }
                    }
                }
                ExactVectorChange::Delete { id, place, before } => {
                    let key = (id, place);
                    match consolidated.get_mut(&key) {
                        Some((_, final_after)) => *final_after = None,
                        None => {
                            consolidated.insert(key, (before, None));
                        }
                    }
                }
            }
        }
        if consolidated.is_empty() {
            return ExactVectorStep::Quiet;
        }

        let prev_counter = self.counter;
        let mut next_counter = self.counter;
        let mut top_k_changes = Vec::with_capacity(consolidated.len());

        for (key, (before, after)) in consolidated {
            let prior = match self.operator.score_of(&key).copied() {
                Some(resident_score) => match before {
                    PriorRowState::Absent => {
                        self.invalidate_with(RefillReason::MissingPriorImage);
                        return ExactVectorStep::NeedsRefill(RefillReason::MissingPriorImage);
                    }
                    PriorRowState::Known(VectorRowState::Candidate(score)) if score == resident_score => {
                        VectorRowState::Candidate(resident_score)
                    }
                    PriorRowState::Known(_) => {
                        self.invalidate_with(RefillReason::MissingPriorImage);
                        return ExactVectorStep::NeedsRefill(RefillReason::MissingPriorImage);
                    }
                    PriorRowState::Unknown => VectorRowState::Candidate(resident_score),
                },
                None => match before {
                    PriorRowState::Absent => VectorRowState::Excluded,
                    PriorRowState::Known(state) => state,
                    PriorRowState::Unknown => {
                        if self.tracks_counters {
                            self.invalidate_with(RefillReason::MissingPriorImage);
                            return ExactVectorStep::NeedsRefill(RefillReason::MissingPriorImage);
                        }
                        VectorRowState::Excluded
                    }
                },
            };

            if self.tracks_counters {
                match prior {
                    VectorRowState::Excluded => {}
                    VectorRowState::Beyond(d) | VectorRowState::Candidate(d) => {
                        if let Err(reason) = next_counter.record_delete(d) {
                            self.invalidate_with(reason);
                            return ExactVectorStep::NeedsRefill(reason);
                        }
                    }
                }
                if let Some((after_state, _)) = &after {
                    match *after_state {
                        VectorRowState::Excluded => {}
                        VectorRowState::Beyond(d) | VectorRowState::Candidate(d) => {
                            if let Err(reason) = next_counter.record_insert(d) {
                                self.invalidate_with(reason);
                                return ExactVectorStep::NeedsRefill(reason);
                            }
                        }
                    }
                }
            }

            match after {
                Some((VectorRowState::Candidate(distance), row)) => {
                    if !distance.0.is_finite()
                        || distance.0 < 0.0
                        || distance.0 > 2.0
                        || self.within.is_some_and(|ceiling| distance > ceiling)
                    {
                        self.invalidate_with(RefillReason::InvalidSeed);
                        return ExactVectorStep::NeedsRefill(RefillReason::InvalidSeed);
                    }
                    top_k_changes.push(TopKChange::Upsert { key, score: distance, row });
                }
                Some((VectorRowState::Excluded | VectorRowState::Beyond(_), _)) | None => {
                    top_k_changes.push(TopKChange::Delete { key });
                }
            }
        }

        match self.operator.apply_batch(top_k_changes, measure_bytes) {
            TopKStep::NeedsRefill(reason) => {
                self.counter = ExactVectorCounter::new(0, 0, self.within);
                ExactVectorStep::NeedsRefill(reason)
            }
            TopKStep::Changed { deltas, top, truncated } => {
                self.counter = next_counter;
                ExactVectorStep::Changed { deltas, top, truncated, served: self.counter }
            }
            TopKStep::Quiet => {
                self.counter = next_counter;
                if self.tracks_counters && self.counter != prev_counter {
                    ExactVectorStep::Changed {
                        deltas: Vec::new(),
                        top: self.operator.snapshot(),
                        truncated: self.operator.truncated(),
                        served: self.counter,
                    }
                } else {
                    ExactVectorStep::Quiet
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;
    use crate::model::{F32, ValidTime};

    fn version() -> RankedIndexVersion {
        RankedIndexVersion {
            table_generation: 3,
            projection_identity: [7u8; 32],
            router_generation: None,
        }
    }

    fn row_bytes(_: &RankedRowKey, _: &F64, row: &String) -> u64 {
        row.len() as u64
    }

    fn key(id: &str, place: &str) -> RankedRowKey {
        (id.as_bytes().to_vec(), place.as_bytes().to_vec())
    }

    fn mk_row(id: &str, place: &str, vec: Option<&[f32]>, tag: &str) -> Row {
        let mut columns = BTreeMap::new();
        columns.insert("tag".to_owned(), Value::Utf8(tag.to_owned()));
        if let Some(v) = vec {
            columns.insert("emb".to_owned(), Value::Vector(v.iter().copied().map(F32).collect()));
        }
        Row {
            id: id.as_bytes().to_vec(),
            place: place.as_bytes().to_vec(),
            units: BTreeSet::new(),
            valid: ValidTime::ALWAYS,
            expires: None,
            columns,
        }
    }

    #[test]
    fn exact_vector_normalization_post_filter_ties_and_counters_match_fresh_eval() {
        let query = vec![1.0f32, 0.0];
        let within = Some(F64(0.5));
        let filter = |row: &Row| matches!(row.columns.get("tag"), Some(Value::Utf8(t)) if t == "ok");

        // Unnormalized vector [5.0, 0.0] normalizes to exact distance 0.0; zero-norm and filtered rows are Excluded.
        let r_a = mk_row("a", "p2", Some(&[5.0, 0.0]), "ok");
        let r_b = mk_row("b", "p1", Some(&[1.0, 0.0]), "ok");
        let r_c = mk_row("c", "p1", Some(&[1.0, 1.0]), "ok"); // distance ~0.2929 <= 0.5
        let r_far = mk_row("far", "p1", Some(&[0.0, 1.0]), "ok"); // distance 1.0 > 0.5 -> Beyond
        let r_zero = mk_row("zero", "p1", Some(&[0.0, 0.0]), "ok"); // zero-norm -> Excluded
        let r_filtered = mk_row("filt", "p1", Some(&[1.0, 0.0]), "skip"); // filtered out -> Excluded

        let s_a = exact_vector_state(&r_a, "emb", &query, within, filter);
        let s_b = exact_vector_state(&r_b, "emb", &query, within, filter);
        let s_c = exact_vector_state(&r_c, "emb", &query, within, filter);
        assert_eq!(s_a, VectorRowState::Candidate(F64(0.0)));
        assert_eq!(s_b, VectorRowState::Candidate(F64(0.0)));
        assert!(matches!(s_c, VectorRowState::Candidate(d) if d.0 > 0.29 && d.0 < 0.30));
        assert_eq!(exact_vector_state(&r_far, "emb", &query, within, filter), VectorRowState::Beyond(F64(1.0)));
        assert_eq!(exact_vector_state(&r_zero, "emb", &query, within, filter), VectorRowState::Excluded);
        assert_eq!(exact_vector_state(&r_filtered, "emb", &query, within, filter), VectorRowState::Excluded);

        let VectorRowState::Candidate(d_c) = s_c else { unreachable!() };
        // Tie between ("a", "p2") and ("b", "p1") both at 0.0 MUST order by id before place: "a" < "b"!
        let mut watch = MaintainedExactVectorTopK::seed(
            version(),
            query.clone(),
            within,
            true,
            ExactVectorCounter::new(4, 1, within),
            2,
            2,
            1 << 20,
            vec![
                (key("b", "p1"), F64(0.0), "b".to_owned()),
                (key("a", "p2"), F64(0.0), "a".to_owned()),
                (key("c", "p1"), d_c, "c".to_owned()),
            ],
            true,
            None,
            row_bytes,
        )
        .unwrap();
        assert_eq!(
            watch.snapshot(),
            vec![
                (key("a", "p2"), F64(0.0), "a".to_owned()),
                (key("b", "p1"), F64(0.0), "b".to_owned()),
            ]
        );
        assert!(watch.truncated());

        // Filtered-out insert stays completely Quiet (does not alter examined, beyond, or top-k).
        assert_eq!(
            watch.apply_batch(
                [ExactVectorChange::Upsert {
                    id: b"noise".to_vec(),
                    place: b"p1".to_vec(),
                    before: PriorRowState::Absent,
                    after: VectorRowState::Excluded,
                    row: "noise".to_owned(),
                }],
                row_bytes,
            ),
            ExactVectorStep::Quiet,
        );

        // Inserting a Beyond row changes examined & beyond -> MUST emit Changed (not false Quiet!).
        match watch.apply_batch(
            [ExactVectorChange::Upsert {
                id: b"far2".to_vec(),
                place: b"p1".to_vec(),
                before: PriorRowState::Absent,
                after: VectorRowState::Beyond(F64(1.5)),
                row: "far2".to_owned(),
            }],
            row_bytes,
        ) {
            ExactVectorStep::Changed { deltas, served, truncated, .. } => {
                assert!(deltas.is_empty());
                assert!(truncated);
                assert_eq!(served, ExactVectorCounter::new(5, 2, within));
            }
            other => panic!("expected Changed for counter increment, got {other:?}"),
        }

        // Deleting "b" promotes "c" cleanly and flips truncated true -> false, updating examined 5 -> 4.
        match watch.apply_batch(
            [ExactVectorChange::Delete {
                id: b"b".to_vec(),
                place: b"p1".to_vec(),
                before: PriorRowState::Known(VectorRowState::Candidate(F64(0.0))),
            }],
            row_bytes,
        ) {
            ExactVectorStep::Changed { top, truncated, served, .. } => {
                assert!(!truncated);
                assert_eq!(served, ExactVectorCounter::new(4, 2, within));
                assert_eq!(
                    top,
                    vec![
                        (key("a", "p2"), F64(0.0), "a".to_owned()),
                        (key("c", "p1"), d_c, "c".to_owned()),
                    ]
                );
            }
            other => panic!("expected Changed promoting lookahead, got {other:?}"),
        }
    }

    #[test]
    fn exact_vector_rebaselines_on_missing_prior_index_version_router_and_f13_q12_exhaustion() {
        let query = vec![1.0f32, 0.0];
        // Router-bound version is refused at seed.
        let mut routed = version();
        routed.router_generation = Some(9);
        assert!(matches!(
            MaintainedExactVectorTopK::<String>::seed(
                routed,
                query.clone(),
                None,
                true,
                ExactVectorCounter::new(0, 0, None),
                2,
                1,
                1 << 20,
                Vec::new(),
                true,
                None,
                row_bytes,
            ),
            Err(RefillReason::RouterCalibrated),
        ));

        // Seed incomplete buffer (limit=2, lookahead=1, 4 candidates -> cutoff at d=0.4).
        let mut watch = MaintainedExactVectorTopK::seed(
            version(),
            query.clone(),
            None,
            true,
            ExactVectorCounter::new(4, 0, None),
            2,
            1,
            1 << 20,
            vec![
                (key("a", "p1"), F64(0.1), "a".to_owned()),
                (key("b", "p1"), F64(0.2), "b".to_owned()),
                (key("c", "p1"), F64(0.3), "c".to_owned()),
                (key("d", "p1"), F64(0.4), "d".to_owned()),
            ],
            true,
            None,
            row_bytes,
        )
        .unwrap();
        assert!(!watch.is_complete());

        // Missing prior image on unseen key forces MissingPriorImage rather than forging examined!
        assert_eq!(
            watch.apply_batch(
                [ExactVectorChange::Delete {
                    id: b"d".to_vec(),
                    place: b"p1".to_vec(),
                    before: PriorRowState::Unknown,
                }],
                row_bytes,
            ),
            ExactVectorStep::NeedsRefill(RefillReason::MissingPriorImage),
        );
        assert!(watch.is_poisoned());
        assert_eq!(watch.retained_bytes(), 0);

        // Fresh instance: index version drift poisons with IndexVersionChanged.
        let mut watch2 = MaintainedExactVectorTopK::seed(
            version(),
            query,
            None,
            false,
            ExactVectorCounter::new(3, 0, None),
            2,
            1,
            1 << 20,
            vec![
                (key("a", "p1"), F64(0.1), "a".to_owned()),
                (key("b", "p1"), F64(0.2), "b".to_owned()),
                (key("c", "p1"), F64(0.3), "c".to_owned()),
            ],
            false,
            Some((F64(0.4), key("d", "p1"))),
            row_bytes,
        )
        .unwrap();
        let mut next_ver = version();
        next_ver.table_generation += 1;
        assert_eq!(watch2.check_index_version(&next_ver), Err(RefillReason::IndexVersionChanged));
        assert!(watch2.is_poisoned());
    }
}
