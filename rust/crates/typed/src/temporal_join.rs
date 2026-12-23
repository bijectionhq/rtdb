//! Effective-time joins and moving-present witnesses for a single resolved key.
//!
//! The caller owns the admitted input bounds and both reads at one knowledge
//! cut, including misses. Resolve corrections, deletes, erasure and staged
//! writes before constructing the timeline. Never reconstruct it from a
//! filtered version history. Offsets are local to those inputs, not cursors.

use crate::{model::ValidTime, query::equijoin::{Mode, left_alone, shows_right}, read::Admission};
use rtdb_value::{error::{Anomaly, IncorrectKind, Kind, Result}, tighter_limit::tighter_limit};
use std::ops::Range;

/// Ordered, disjoint effective slices. Payloads stay with their owner.
pub struct Timeline {
    spans: Vec<ValidTime>,
}

/// One half-open interval emitted by [`Timeline::intersect`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AlignedSlice {
    pub valid: ValidTime,
    pub left: usize,
    pub right: Option<usize>,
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
        mode: Mode,
        budget: &mut B,
    ) -> Result<Vec<AlignedSlice>> {
        let mut out: Vec<AlignedSlice> = Vec::new();
        let mut charged = 0u64;
        let unit = size_of::<AlignedSlice>() as u64;
        let mut emit = |slice: AlignedSlice, budget: &mut B| -> Result<()> {
            if left_alone(mode, true)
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
                    if left_alone(mode, false) {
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
                let end = tighter_limit(left_span.to, right_span.to);
                if shows_right(mode) || left_alone(mode, true) {
                    let right_idx = shows_right(mode).then_some(j);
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
                && left_alone(mode, false)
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
    fn interval_join_preserves_half_open_boundaries_and_gaps_across_modes() {
        // C07-3: A = [0,10), [10,30) joined with B = [0,20), [20,30).
        let a = Timeline::new(vec![span(0, 10), span(10, 30)]).unwrap();
        let b = Timeline::new(vec![span(0, 20), span(20, 30)]).unwrap();
        let mut ws = Workspace::default();
        let inner = a.intersect(&b, Mode::Inner, &mut ws).unwrap();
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
        assert_eq!(left.intersect(&right, Mode::Left, &mut ws_left).unwrap(), vec![
            AlignedSlice { valid: span(0, 5), left: 0, right: None },
            AlignedSlice { valid: span(5, 10), left: 0, right: Some(0) },
            AlignedSlice { valid: span(10, 15), left: 0, right: Some(1) },
            AlignedSlice { valid: span(15, 20), left: 0, right: None },
            AlignedSlice { valid: span(20, 25), left: 0, right: Some(2) },
            AlignedSlice { valid: span(25, 30), left: 0, right: None },
        ]);
        let mut ws_semi = Workspace::default();
        assert_eq!(left.intersect(&right, Mode::Semi, &mut ws_semi).unwrap(), vec![
            AlignedSlice { valid: span(5, 15), left: 0, right: None },
            AlignedSlice { valid: span(20, 25), left: 0, right: None },
        ]);
        let mut ws_anti = Workspace::default();
        assert_eq!(left.intersect(&right, Mode::Anti, &mut ws_anti).unwrap(), vec![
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
        assert_eq!(left.intersect(&right, Mode::Left, &mut ws).unwrap(), vec![
            AlignedSlice { valid: span(0, 10), left: 0, right: None },
            AlignedSlice { valid: span(10, 20), left: 0, right: Some(0) },
            AlignedSlice { valid: span(20, 30), left: 0, right: None },
            AlignedSlice { valid: open_span(30), left: 0, right: Some(1) },
        ]);
        let exact = 4 * size_of::<AlignedSlice>() as u64;
        assert_eq!(ws.charged(), exact);

        // One byte short refuses ResourceExhausted and releases all prior slice charges.
        let mut tight = Workspace::new(exact - 1);
        let err = left.intersect(&right, Mode::Left, &mut tight).unwrap_err();
        assert!(err.is(&Kind::Busy(BusyKind::ResourceExhausted)));
        assert_eq!(tight.charged(), 0);
    }
}
