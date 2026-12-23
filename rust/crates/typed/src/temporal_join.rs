//! Effective-time joins and moving-present witnesses for a single resolved key.
//!
//! The caller owns the admitted input bounds and both reads at one knowledge
//! cut, including misses. Resolve corrections, deletes, erasure and staged
//! writes before constructing the timeline. Never reconstruct it from a
//! filtered version history. Offsets are local to those inputs, not cursors.

use crate::{model::ValidTime, read::Admission};
use rtdb_value::error::{Anomaly, IncorrectKind, Kind, Result};
use std::ops::Range;

/// Ordered, disjoint effective slices. Payloads stay with their owner.
pub struct Timeline {
    spans: Vec<ValidTime>,
}

/// Which half-open sub-intervals a two-timeline intersection emits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IntervalJoinMode {
    /// Non-empty intersections of left and right slices.
    Inner,
    /// Matched intersections plus uncovered left gap sub-intervals (`right: None`).
    Left,
    /// Covered sub-intervals of left slices (coalescing adjacent right matches, `right: None`).
    Semi,
    /// Uncovered gap sub-intervals of left slices (`right: None`).
    Anti,
}

/// One half-open interval emitted by [`Timeline::intersect`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AlignedSlice {
    pub valid: ValidTime,
    pub left: usize,
    pub right: Option<usize>,
}

/// Moving-present witness for a single resolved timeline at an instant `at`:
/// the slice in force at `at` (if any) and the earliest valid-time edge strictly
/// after `at` where the answer changes without any write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PresentWitness {
    pub active: Option<usize>,
    pub next_edge: Option<i64>,
}

impl PresentWitness {
    /// Earliest clock boundary across two independent temporal witnesses.
    pub fn combine_edge(left: Option<i64>, right: Option<i64>) -> Option<i64> {
        left.into_iter().chain(right).min()
    }

    /// Whether the witnessed active slice stays unchanged at `instant >= at`.
    pub fn holds_at(&self, at: i64, instant: i64) -> bool {
        instant >= at && self.next_edge.is_none_or(|edge| instant < edge)
    }
}

/// Incremental witness accumulator for an ordered, disjoint slice walk starting
/// at or before `at`. Once the first slice overlapping `[at, +inf)` is observed,
/// both the active slice at `at` and the earliest post-`at` transition edge are
/// settled, so later future slices need not be buffered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PresentSliceWalk {
    at: i64,
    last_to: Option<Option<i64>>,
    active: Option<ValidTime>,
    next_edge: Option<i64>,
    settled: bool,
}

impl PresentSliceWalk {
    pub fn new(at: i64) -> Self {
        Self { at, last_to: None, active: None, next_edge: None, settled: false }
    }

    /// Observe the next stored slice in ascending disjoint valid order.
    pub fn observe(&mut self, span: ValidTime) -> Result<()> {
        if span.to.is_some_and(|end| end <= span.from) {
            return Err(invalid());
        }
        if let Some(prev_to) = self.last_to
            && prev_to.is_none_or(|end| end > span.from)
        {
            return Err(invalid());
        }
        self.last_to = Some(span.to);
        if span.to.is_some_and(|end| end <= self.at) {
            return Ok(());
        }
        if span.from <= self.at {
            self.active = Some(span);
            if let Some(end) = span.to {
                self.next_edge = PresentWitness::combine_edge(self.next_edge, Some(end));
            }
            self.settled = true;
        } else {
            self.next_edge = PresentWitness::combine_edge(self.next_edge, Some(span.from));
            self.settled = true;
        }
        Ok(())
    }

    /// True once the active slice at `at` and the earliest post-`at` edge are
    /// determined by the ascending disjoint walk.
    pub fn is_settled(&self) -> bool {
        self.settled
    }

    pub fn active(&self) -> Option<ValidTime> {
        self.active
    }

    pub fn next_edge(&self) -> Option<i64> {
        self.next_edge
    }
}

fn invalid() -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::InvalidPredicate).code(),
        "Temporal joins require nonempty intervals and an ordered, disjoint right timeline")
}

impl Timeline {
    pub fn new(spans: Vec<ValidTime>) -> Result<Self> {
        if spans.iter().any(|span| span.to.is_some_and(|end| end <= span.from))
            || !spans.is_sorted_by(|earlier, later| earlier.to.is_some_and(|end| end <= later.from))
        {
            return Err(invalid());
        }
        Ok(Self { spans })
    }

    pub fn spans(&self) -> &[ValidTime] {
        &self.spans
    }

    /// Last start at or before the probe, even in a gap.
    pub fn predecessor(&self, at: i64) -> Option<usize> {
        self.spans.partition_point(|span| span.from <= at).checked_sub(1)
    }

    /// A predecessor that has ended cannot fill a withdrawal.
    pub fn as_of(&self, at: i64) -> Option<usize> {
        self.predecessor(at).filter(|&index| self.spans.get(index).is_some_and(|span| span.contains(at)))
    }

    /// The slice in force at `at` (if any) and the earliest valid-time boundary
    /// strictly after `at` where the active slice changes without any write.
    pub fn present_witness(&self, at: i64) -> PresentWitness {
        let pos = self.spans.partition_point(|span| span.from <= at);
        if let Some(prev) = pos.checked_sub(1)
            && let Some(span) = self.spans.get(prev)
            && span.contains(at)
        {
            return PresentWitness { active: Some(prev), next_edge: span.to };
        }
        PresentWitness { active: None, next_edge: self.spans.get(pos).map(|span| span.from) }
    }

    /// Earliest valid-time edge strictly after `at` (active slice end or next slice start).
    pub fn next_edge_after(&self, at: i64) -> Option<i64> {
        self.present_witness(at).next_edge
    }

    /// One right offset or gap per left row. Preserve ties and input order.
    /// Split the left input at any offset under the same held reads.
    pub fn align<'a>(&'a self, points: &'a [i64]) -> impl ExactSizeIterator<Item = Option<usize>> + 'a {
        points.iter().map(|&at| self.as_of(at))
    }

    /// Contiguous right offsets in effective order, without clipping rows.
    pub fn overlap(&self, window: ValidTime) -> Result<Range<usize>> {
        if window.to.is_some_and(|end| end <= window.from) {
            return Err(invalid());
        }
        let first = self.spans.partition_point(|span| span.to.is_some_and(|end| end <= window.from));
        let end = window.to.map_or(self.spans.len(), |to| self.spans.partition_point(|span| span.from < to));
        Ok(first..end)
    }

    /// Half-open `[from, to)` interval join between two resolved, ordered,
    /// disjoint timelines at one fixed cut. Charges `budget` before allocating
    /// each emitted slice and releases every charged byte on refusal.
    pub fn intersect<B: Admission>(
        &self,
        right: &Timeline,
        mode: IntervalJoinMode,
        budget: &mut B,
    ) -> Result<Vec<AlignedSlice>> {
        let mut out: Vec<AlignedSlice> = Vec::new();
        let mut charged = 0u64;
        let unit = size_of::<AlignedSlice>() as u64;
        let mut emit = |slice: AlignedSlice, budget: &mut B| -> Result<()> {
            if mode == IntervalJoinMode::Semi
                && let Some(last) = out.last_mut()
                && last.left == slice.left
                && last.right.is_none()
                && last.valid.to == Some(slice.valid.from)
            {
                last.valid.to = slice.valid.to;
                return Ok(());
            }
            if let Err(err) = budget.charge(unit) {
                budget.release(charged);
                return Err(err);
            }
            charged = charged.saturating_add(unit);
            out.push(slice);
            Ok(())
        };

        let mut r = 0usize;
        for (l, left_span) in self.spans.iter().enumerate() {
            while right.spans.get(r).and_then(|span| span.to).is_some_and(|end| end <= left_span.from) {
                r += 1;
            }
            let mut cursor = left_span.from;
            let mut covered_to_open_end = false;
            let mut j = r;
            while let Some(&right_span) = right.spans.get(j) {
                if left_span.to.is_some_and(|end| right_span.from >= end) {
                    break;
                }
                if right_span.from > cursor {
                    if matches!(mode, IntervalJoinMode::Left | IntervalJoinMode::Anti) {
                        emit(
                            AlignedSlice {
                                valid: ValidTime { from: cursor, to: Some(right_span.from) },
                                left: l,
                                right: None,
                            },
                            budget,
                        )?;
                    }
                    cursor = right_span.from;
                }
                let end = match (left_span.to, right_span.to) {
                    (Some(a), Some(b)) => Some(a.min(b)),
                    (Some(a), None) => Some(a),
                    (None, Some(b)) => Some(b),
                    (None, None) => None,
                };
                if matches!(mode, IntervalJoinMode::Inner | IntervalJoinMode::Left | IntervalJoinMode::Semi) {
                    let right_idx = (mode != IntervalJoinMode::Semi).then_some(j);
                    emit(
                        AlignedSlice {
                            valid: ValidTime { from: cursor, to: end },
                            left: l,
                            right: right_idx,
                        },
                        budget,
                    )?;
                }
                match end {
                    None => {
                        covered_to_open_end = true;
                        break;
                    }
                    Some(e) if left_span.to == Some(e) => {
                        cursor = e;
                        break;
                    }
                    Some(e) => {
                        cursor = e;
                        j += 1;
                    }
                }
            }
            if !covered_to_open_end
                && left_span.to.is_none_or(|end| cursor < end)
                && matches!(mode, IntervalJoinMode::Left | IntervalJoinMode::Anti)
            {
                emit(
                    AlignedSlice {
                        valid: ValidTime { from: cursor, to: left_span.to },
                        left: l,
                        right: None,
                    },
                    budget,
                )?;
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::workspace::Workspace;
    use rtdb_value::error::{BusyKind, Kind};

    fn span(from: i64, to: i64) -> ValidTime {
        ValidTime { from, to: Some(to) }
    }

    fn open_span(from: i64) -> ValidTime {
        ValidTime { from, to: None }
    }

    #[test]
    fn alignment_resumes_between_ties_at_one_cut() {
        let old = Timeline::new(vec![span(0, 9)]).unwrap();
        let corrected = Timeline::new(vec![span(0, 3), span(4, 9), span(9, 10)]).unwrap();
        let probes = [9, 3, 3, 4, -1, 0, 10];
        assert_eq!(old.as_of(3), Some(0));
        assert_eq!(corrected.predecessor(3), Some(0));
        let resumed = corrected.align(&probes[..2]).chain(corrected.align(&probes[2..])).collect::<Vec<_>>();
        assert_eq!(resumed, [Some(2), None, None, Some(1), None, Some(0), None]);
        assert!(corrected.align(&probes).eq(resumed));
        assert_eq!(corrected.overlap(span(3, 4)).unwrap(), 1..1);
        assert_eq!(corrected.overlap(span(2, 9)).unwrap(), 0..2);
    }

    #[test]
    fn unresolved_winners_refuse_and_open_ends_need_no_successor() {
        assert!(Timeline::new(vec![span(0, 2), span(0, 1)]).is_err());
        assert!(Timeline::new(vec![span(1, 1)]).is_err());
        let open = Timeline::new(vec![ValidTime::ALWAYS]).unwrap();
        assert_eq!(open.as_of(i64::MAX), Some(0));
        assert_eq!(open.overlap(ValidTime::ALWAYS).unwrap(), 0..1);
        assert!(open.overlap(span(3, 2)).is_err());
        assert_eq!(Timeline::new(vec![]).unwrap().as_of(0), None);
    }

    #[test]
    fn present_witness_reports_active_end_or_next_start_across_gaps() {
        let timeline = Timeline::new(vec![span(100, 200), span(250, 300), open_span(400)]).unwrap();
        let before = timeline.present_witness(50);
        assert_eq!(before, PresentWitness { active: None, next_edge: Some(100) });
        assert!(before.holds_at(50, 99));
        assert!(!before.holds_at(50, 100));

        let active = timeline.present_witness(100);
        assert_eq!(active, PresentWitness { active: Some(0), next_edge: Some(200) });
        assert!(active.holds_at(100, 199));
        assert!(!active.holds_at(100, 200));

        let gap = timeline.present_witness(200);
        assert_eq!(gap, PresentWitness { active: None, next_edge: Some(250) });
        assert!(gap.holds_at(200, 249));
        assert!(!gap.holds_at(200, 250));

        let open = timeline.present_witness(450);
        assert_eq!(open, PresentWitness { active: Some(2), next_edge: None });
        assert!(open.holds_at(450, i64::MAX));

        assert_eq!(PresentWitness::combine_edge(active.next_edge, gap.next_edge), Some(200));
        assert_eq!(PresentWitness::combine_edge(None, Some(250)), Some(250));
        assert_eq!(PresentWitness::combine_edge(None, None), None);
    }

    #[test]
    fn interval_join_preserves_half_open_boundaries_and_gaps_across_modes() {
        // C07-3: A = [0,10), [10,30) joined with B = [0,20), [20,30).
        let a = Timeline::new(vec![span(0, 10), span(10, 30)]).unwrap();
        let b = Timeline::new(vec![span(0, 20), span(20, 30)]).unwrap();
        let mut ws = Workspace::default();
        let inner = a.intersect(&b, IntervalJoinMode::Inner, &mut ws).unwrap();
        assert_eq!(inner, vec![
            AlignedSlice { valid: span(0, 10), left: 0, right: Some(0) },
            AlignedSlice { valid: span(10, 20), left: 1, right: Some(0) },
            AlignedSlice { valid: span(20, 30), left: 1, right: Some(1) },
        ]);
        assert_eq!(ws.charged(), (3 * size_of::<AlignedSlice>()) as u64);

        // Gaps on right: L = [0, 30), R = [5, 10), [10, 15), [20, 25).
        let left = Timeline::new(vec![span(0, 30)]).unwrap();
        let right = Timeline::new(vec![span(5, 10), span(10, 15), span(20, 25)]).unwrap();
        let mut ws_left = Workspace::default();
        assert_eq!(left.intersect(&right, IntervalJoinMode::Left, &mut ws_left).unwrap(), vec![
            AlignedSlice { valid: span(0, 5), left: 0, right: None },
            AlignedSlice { valid: span(5, 10), left: 0, right: Some(0) },
            AlignedSlice { valid: span(10, 15), left: 0, right: Some(1) },
            AlignedSlice { valid: span(15, 20), left: 0, right: None },
            AlignedSlice { valid: span(20, 25), left: 0, right: Some(2) },
            AlignedSlice { valid: span(25, 30), left: 0, right: None },
        ]);
        let mut ws_semi = Workspace::default();
        assert_eq!(left.intersect(&right, IntervalJoinMode::Semi, &mut ws_semi).unwrap(), vec![
            AlignedSlice { valid: span(5, 15), left: 0, right: None },
            AlignedSlice { valid: span(20, 25), left: 0, right: None },
        ]);
        let mut ws_anti = Workspace::default();
        assert_eq!(left.intersect(&right, IntervalJoinMode::Anti, &mut ws_anti).unwrap(), vec![
            AlignedSlice { valid: span(0, 5), left: 0, right: None },
            AlignedSlice { valid: span(15, 20), left: 0, right: None },
            AlignedSlice { valid: span(25, 30), left: 0, right: None },
        ]);
    }

    #[test]
    fn interval_join_handles_open_ends_and_releases_workspace_on_refusal() {
        let left = Timeline::new(vec![open_span(0)]).unwrap();
        let right = Timeline::new(vec![span(10, 20), open_span(30)]).unwrap();
        let mut ws = Workspace::default();
        assert_eq!(left.intersect(&right, IntervalJoinMode::Left, &mut ws).unwrap(), vec![
            AlignedSlice { valid: span(0, 10), left: 0, right: None },
            AlignedSlice { valid: span(10, 20), left: 0, right: Some(0) },
            AlignedSlice { valid: span(20, 30), left: 0, right: None },
            AlignedSlice { valid: open_span(30), left: 0, right: Some(1) },
        ]);
        let exact = 4 * size_of::<AlignedSlice>() as u64;
        assert_eq!(ws.charged(), exact);

        // One byte short refuses ResourceExhausted and releases all prior slice charges.
        let mut tight = Workspace::new(exact - 1);
        let err = left.intersect(&right, IntervalJoinMode::Left, &mut tight).unwrap_err();
        assert!(err.is(&Kind::Busy(BusyKind::ResourceExhausted)));
        assert_eq!(tight.charged(), 0);
    }

    #[test]
    fn present_slice_walk_settles_on_first_slice_past_128_history() {
        let mut walk = PresentSliceWalk::new(2000);
        for i in 0..300i64 {
            walk.observe(span(i * 5, i * 5 + 4)).unwrap();
        }
        assert!(!walk.is_settled());
        assert_eq!(walk.active(), None);
        assert_eq!(walk.next_edge(), None);

        walk.observe(span(2100, 2200)).unwrap();
        assert!(walk.is_settled());
        assert_eq!(walk.active(), None);
        assert_eq!(walk.next_edge(), Some(2100));

        // Overlapping / out-of-order slices refuse.
        assert!(walk.observe(span(2150, 2300)).is_err());
    }
}
