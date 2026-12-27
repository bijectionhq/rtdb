use std::{collections::BTreeMap, sync::Arc, time::{Duration, Instant}};

use parking_lot::Mutex;
use rtdb_value::error::{Anomaly, Result};

use super::AdapterRow;
use crate::optimizer::Choice;
use crate::planning::{PhysicalStrategy, PlanDomain, PlanReceipt, SelectionBasis};
use crate::query::Answer;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod work_step;

/// The access path selected by the typed reader at the admitted cut.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AccessPath {
    NoAccess,
    PlaceSeek,
    PrimaryKeySeek,
    OrderedIndexSeek,
    UnitsSeek,
    WholeTable,
    Text,
    VectorExact,
    VectorApproximate,
    Spatial,
    Fuse,
    Total,
}

/// Evaluator that produced this query's answer, independent of proposed plans and wire encoding.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Executor {
    TypedPages,
    IndexOnlyCount,
    IndexOnlyRows,
    LateMaterialize,
    PrimaryColumnar,
    PrimaryArrowFilter,
    StrictScan,
}

/// Why a ranking that allowed approximation was answered exactly. The reader that declined the approximate path names it,
/// so a new reason must be added here.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ExactFallback {
    /// The reader's labels filter versions inside a place, where a router could count versions it may not see.
    ReaderScope,
    /// No router is active at any admitted place.
    NoActiveRouter,
}

/// Breakdown of the admitted total, including right reads with no matches.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct JoinWork {
    pub left_rows_examined: u64,
    pub right_rows_examined: u64,
    pub right_probes: u64,
}

/// Logical work for one query. Counters describe only inputs admitted by the same cut and masks as its answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueryWork {
    /// Operator only, unrestricted readers only. The scalar seek choice and its window before residuals, staging and
    /// deduplication.
    pub choice: Option<Choice>,
    /// Scope-safe physical planning receipt naming the chosen strategy, selection basis, and bounded rejected
    /// alternatives. Cleared on refused reads and sanitized against non-public/protected inputs.
    pub plan: Option<PlanReceipt>,
    pub join: Option<JoinWork>,
    pub executor: Executor,
    pub access: AccessPath,
    pub index: Option<String>,
    pub secondary_index: Option<String>,
    pub index_entries: u64,
    pub rows_examined: u64,
    pub rows_returned: u64,
    pub ranked_candidates: u64,
    pub sections_read: u64,
    pub serve_ns: u64,
    pub exact: bool,
    /// Set only when the request allowed an approximate ranking and its answer is exact by fallback. A fusion keeps the
    /// first in component order.
    pub exact_fallback: Option<ExactFallback>,
    /// Distinct admitted PlaceSet roots, including roots without matching data.
    pub member_roots: u64,
}

/// A caller-supplied monotonic clock, consulted only when reporting work.
pub type WorkClock<'a> = &'a (dyn Fn() -> Instant + Sync);

/// What a client requires of a server that it asks for a read under [`AnswerWitness::Unasked`].
pub const UNWITNESSED_READ_FEATURE: &str = "typed.unwitnessed-read";

/// What the caller of a read presents of its answers later, in a guard or in a watch.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AnswerWitness {
    /// Nothing. The answers carry no witness, so no answer is refused because its witness cannot be made.
    Unasked,
    /// The sealed dependency of an answer, where one fits inline.
    Inline,
    /// The recorded answer too, held under its handle.
    #[default]
    Recorded,
}

/// One call's examined erasure dependency and opt-in work, including on refusal.
#[derive(Clone, Default)]
pub struct ReadReport(Arc<ReadObservation>);

#[derive(Default)]
struct ReadObservation {
    evidence: Mutex<ReadEvidence>,
    work: Option<Mutex<Vec<QueryWork>>>,
}

/// A read's dependency and the individual dependencies observed in its registry discovery.
#[derive(Clone, Debug, Default)]
pub struct ReadEvidence {
    pub cover: Option<u64>,
    pub placed: bool,
    pub registry_covers: BTreeMap<u32, Option<u64>>,
}

/// A typed read refusal with the cover and sanitized work observed before it refused.
#[derive(Debug)]
pub struct ReadRefusal {
    pub reason: Anomaly,
    pub cover: Option<u64>,
    pub placed: bool,
    pub registry_covers: BTreeMap<u32, Option<u64>>,
    pub work: Vec<QueryWork>,
}

impl std::fmt::Display for ReadRefusal {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.reason, formatter)
    }
}

impl std::error::Error for ReadRefusal {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> { Some(&self.reason) }
}

impl ReadObservation {
    /// An observation only raises the evidence, and a read that panics in one gives no answer.
    fn evidence(&self) -> parking_lot::MutexGuard<'_, ReadEvidence> {
        self.evidence.lock()
    }
}

impl From<bool> for ReadReport {
    fn from(enabled: bool) -> Self {
        Self(Arc::new(ReadObservation {
            evidence: Mutex::default(),
            work: enabled.then(|| Mutex::new(Vec::new())),
        }))
    }
}

impl ReadReport {
    pub fn enabled(&self) -> bool { self.0.work.is_some() }

    pub fn observe_cover(&self, stamp: Option<u64>) -> Result<()> {
        let mut evidence = self.0.evidence();
        evidence.cover = work_step::raised(evidence.cover, stamp);
        Ok(())
    }

    pub fn observe_placed_edep(&self, dependency: Option<u64>) -> Result<()> {
        let mut evidence = self.0.evidence();
        evidence.placed |= dependency.is_some();
        evidence.cover = work_step::raised(evidence.cover, dependency);
        Ok(())
    }

    pub fn observe_registry_cover(&self, owner: u32, stamp: Option<u64>) -> Result<()> {
        let mut evidence = self.0.evidence();
        let joined = evidence.cover.max(stamp);
        let previous = evidence.registry_covers.get(&owner).copied().flatten();
        let owner_join = previous.max(stamp);
        evidence.cover = joined;
        evidence.placed |= stamp.is_some();
        evidence.registry_covers.insert(owner, owner_join);
        Ok(())
    }

    pub fn evidence(&self) -> ReadEvidence { self.0.evidence().clone() }

    pub fn refusal(&self, reason: Anomaly) -> ReadRefusal {
        let ReadEvidence { cover, placed, registry_covers } = self.evidence();
        let work = self.refused();
        ReadRefusal { reason, cover, placed, registry_covers, work }
    }

    pub(super) fn record(&self, work: &[QueryWork]) {
        if let Some(recorded) = &self.0.work {
            *recorded.lock() = work.to_vec();
        }
    }

    pub fn discard(&self) {
        if let Some(recorded) = &self.0.work {
            recorded.lock().clear();
        }
    }

    pub fn refused(&self) -> Vec<QueryWork> {
        let Some(recorded) = &self.0.work else { return Vec::new(); };
        let mut work = std::mem::take(&mut *recorded.lock());
        for report in &mut work {
            report.choice = None;
            report.plan = None;
            report.join = None;
            report.exact_fallback = None;
            report.index = None;
            report.secondary_index = None;
            report.rows_returned = 0;
        }
        work
    }
}

impl QueryWork {
    pub fn empty() -> Self {
        Self {
            choice: None,
            plan: None,
            join: None,
            executor: Executor::TypedPages, access: AccessPath::NoAccess, index: None, secondary_index: None, index_entries: 0,
            rows_examined: 0, rows_returned: 0, ranked_candidates: 0, sections_read: 0, serve_ns: 0, exact: true,
            exact_fallback: None, member_roots: 0,
        }
    }

    pub(super) fn set_plan(&mut self, receipt: PlanReceipt) {
        self.plan = Some(receipt);
    }

    /// A spatial join's work: its left page and every right read, served by the spatial index.
    pub(super) fn joined(components: impl Iterator<Item = Self>) -> Self {
        let mut join = JoinWork::default();
        let mut work = Self::fused(components.enumerate().map(|(i, part)| {
            (join.left_rows_examined, join.right_rows_examined) =
                work_step::join_rows(i, join.left_rows_examined, join.right_rows_examined, part.rows_examined);
            if i != 0 { rtdb_value::counter::count(&mut join.right_probes); }
            part
        }));
        work.join = Some(join);
        work.access = AccessPath::Spatial;
        work.plan = Some(PlanReceipt::new(
            PlanDomain::Rank,
            PhysicalStrategy::RankSpatialDistance,
            SelectionBasis::DeclarativePreference,
        ));
        work
    }

    #[allow(clippy::expect_used, reason = "A fusion has at least two components, and a measured read reports each of them.")]
    pub(super) fn fused(mut components: impl Iterator<Item = Self>) -> Self {
        let mut work = components.next().expect("fusion has a first ranking");
        work.access = AccessPath::Fuse;
        work.choice = None;
        work.plan = Some(PlanReceipt::new(
            PlanDomain::Rank,
            PhysicalStrategy::RankFused,
            SelectionBasis::DeclarativePreference,
        ));
        let mut conflicting_reasons = false;
        for component in components {
            work.secondary_index = work_step::first_named(work.secondary_index.take(), component.index);
            work.index_entries = work_step::added(work.index_entries, component.index_entries);
            work.rows_examined = work_step::added(work.rows_examined, component.rows_examined);
            work.ranked_candidates = work_step::added(work.ranked_candidates, component.ranked_candidates);
            work.sections_read = work_step::added(work.sections_read, component.sections_read);
            work.serve_ns = work_step::added(work.serve_ns, component.serve_ns);
            work.member_roots = work_step::added(work.member_roots, component.member_roots);
            work.exact &= component.exact;
            if let Some(reason) = component.exact_fallback {
                let same = work.exact_fallback.replace(reason).map(|prior| prior == reason);
                conflicting_reasons = work_step::disagree_after(conflicting_reasons, same);
            }
        }
        if !work_step::reason_stands(work.exact, conflicting_reasons) {
            work.exact_fallback = None;
        }
        work
    }

    pub(super) fn path(&mut self, access: AccessPath, index: Option<&str>) {
        // A whole-table sibling can subsume the selected seek.
        if access != AccessPath::OrderedIndexSeek {
            self.choice = None;
        }
        self.access = access;
        self.index = index.map(str::to_owned);
    }

    pub(super) fn examined(&mut self, rows: u64, indexed: bool) {
        self.rows_examined = work_step::added(self.rows_examined, rows);
        self.index_entries = work_step::added(self.index_entries, work_step::entries_of(rows, indexed));
    }

    pub(super) fn section(&mut self, contributed: bool) {
        self.sections_read = work_step::added(self.sections_read, u64::from(contributed));
    }

    pub(super) fn elapsed(&mut self, clock: WorkClock<'_>, started: Instant) {
        self.add_duration(clock().saturating_duration_since(started));
    }

    pub(super) fn add_duration(&mut self, duration: Duration) {
        self.serve_ns = work_step::added(self.serve_ns, work_step::counted_nanos(duration.as_nanos()));
    }

    pub(super) fn returned(&mut self, answer: &Answer<AdapterRow>) {
        self.rows_returned = returned_rows(answer) as u64;
        match answer {
            Answer::Nearest { served, .. } => self.served_exactly(served.exact),
            Answer::Fused { served, .. } => self.served_exactly(served.iter().flatten().all(|report| report.exact)),
            _ => {}
        }
    }

    fn served_exactly(&mut self, exact: bool) {
        self.exact = exact;
        if !work_step::reason_stands(exact, false) { self.exact_fallback = None; }
    }
}

fn returned_rows(answer: &Answer<AdapterRow>) -> usize {
    match answer {
        Answer::Rows { rows, .. } | Answer::SectionRows { rows, .. } => rows.len(),
        Answer::Ranked(page) | Answer::Nearest { page, .. } => page.rows.len(),
        Answer::Fused { page, .. } => page.rows.len(),
        Answer::Joined { right, .. } => right.iter().map(|page| page.rows.len()).sum(),
        Answer::Count(_) | Answer::Groups(_) | Answer::SectionAggregate { .. } | Answer::Total { .. } | Answer::Described(_)
            | Answer::EmptyRange { .. } | Answer::FirstExpiry(_) => 0,
    }
}

#[cfg(test)]
mod tests {
    use super::{ExactFallback, JoinWork, QueryWork};
    use crate::optimizer::Choice;

    #[test]
    fn shared_scan_supersedes_an_estimated_empty_seek() {
        let mut work = QueryWork::empty();
        work.choice = Some(Choice::complete_zero(2));
        work.path(super::AccessPath::OrderedIndexSeek, Some("selected"));
        assert_eq!(work.choice, Some(Choice::complete_zero(2)));
        work.path(super::AccessPath::WholeTable, None);
        assert_eq!(work.choice, None);
    }

    #[test]
    fn component_estimate_is_not_a_composite_estimate() {
        let mut component = QueryWork::empty();
        assert_eq!(component.choice, None);
        component.choice = Some(Choice::complete_zero(2));
        let work = QueryWork::fused([component, QueryWork::empty()].into_iter());
        assert_eq!(work.choice, None);
    }

    #[test]
    fn a_fusion_with_different_causes_has_no_single_fallback_reason() {
        let mut left = QueryWork::empty();
        left.exact_fallback = Some(ExactFallback::ReaderScope);
        let mut right = QueryWork::empty();
        right.exact_fallback = Some(ExactFallback::NoActiveRouter);
        assert_eq!(QueryWork::fused([left, right].into_iter()).exact_fallback, None);
    }

    #[test]
    fn a_fusion_keeps_the_reason_one_component_fell_back() {
        let mut vector = QueryWork::empty();
        vector.exact_fallback = Some(ExactFallback::NoActiveRouter);
        assert_eq!(QueryWork::fused([QueryWork::empty(), vector].into_iter()).exact_fallback, Some(ExactFallback::NoActiveRouter));
        assert_eq!(QueryWork::fused([QueryWork::empty(), QueryWork::empty()].into_iter()).exact_fallback, None);
    }

    #[test]
    fn join_includes_empty_probes_without_counting_inputs_twice() {
        let mut left = QueryWork::empty();
        left.examined(3, true);
        let mut right = QueryWork::empty();
        right.examined(7, true);
        let work = QueryWork::joined([left, QueryWork::empty(), right].into_iter());
        assert_eq!(work.rows_examined, 10);
        assert_eq!(work.join, Some(JoinWork { left_rows_examined: 3, right_rows_examined: 7, right_probes: 2 }));
    }

    #[test]
    fn refused_report_clears_plan_receipt_and_fused_emits_rank_fused() {
        use super::ReadReport;
        use crate::planning::{PhysicalStrategy, PlanDomain, PlanReceipt, SelectionBasis};

        let report = ReadReport::from(true);
        let mut work = QueryWork::empty();
        work.path(super::AccessPath::OrderedIndexSeek, Some("by_id"));
        work.secondary_index = Some("by_right".into());
        work.join = Some(JoinWork { left_rows_examined: 2, right_rows_examined: 3, right_probes: 1 });
        work.exact_fallback = Some(ExactFallback::NoActiveRouter);
        work.rows_returned = 4;
        work.set_plan(PlanReceipt::new(
            PlanDomain::Scan,
            PhysicalStrategy::OrderedIndexSeek,
            SelectionBasis::DeclarativePreference,
        ));
        report.record(&[work]);
        let refused = report.refused();
        assert_eq!(refused.len(), 1);
        assert_eq!(refused[0].plan, None);
        assert_eq!(refused[0].choice, None);
        assert_eq!(refused[0].join, None);
        assert_eq!(refused[0].exact_fallback, None);
        assert_eq!(refused[0].index, None);
        assert_eq!(refused[0].secondary_index, None);
        assert_eq!(refused[0].rows_returned, 0);

        let fused = QueryWork::fused([QueryWork::empty(), QueryWork::empty()].into_iter());
        assert_eq!(
            fused.plan,
            Some(PlanReceipt::new(
                PlanDomain::Rank,
                PhysicalStrategy::RankFused,
                SelectionBasis::DeclarativePreference,
            ))
        );

        let mut approx = QueryWork::empty();
        approx.exact = false;
        let mut fallback = QueryWork::empty();
        fallback.exact_fallback = Some(ExactFallback::NoActiveRouter);
        let mixed = QueryWork::fused([approx, fallback].into_iter());
        assert!(!mixed.exact);
        assert_eq!(mixed.exact_fallback, None);
    }
}
