//! Effective-time joins and moving-present witnesses for a single resolved key.
//!
//! The caller owns the admitted input bounds and both reads at one knowledge
//! cut, including misses. Resolve corrections, deletes, erasure and staged
//! writes before constructing the timeline. Never reconstruct it from a
//! filtered version history. Offsets are local to those inputs, not cursors.

use rtdb_typed_model::{model::ValidTime, query::equijoin::{left_alone, shows_right, Mode}};
use rtdb_budget::admission::Admission;
use rtdb_value::error::{Anomaly, IncorrectKind, Kind, Result};
use std::ops::Range;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod spans;
use spans::{Met, meet};

#[allow(clippy::indexing_slicing, clippy::arithmetic_side_effects, reason = "Verus proves every index and sum in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod join_step;

/// Ordered, disjoint effective slices. Payloads stay with their owner.
pub struct Timeline {
    spans: Vec<ValidTime>,
}

/// The union of the selected right slices in timeline order. Each input
/// probe addresses its own contiguous range in that union, including ties.
#[derive(Debug, PartialEq, Eq)]
pub struct ProbeSelection {
    pub slices: Vec<usize>,
    pub offsets: Vec<Range<usize>>,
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

fn compact_slices(ranks: &mut [usize]) -> Vec<usize> {
    let mut slices = Vec::new();
    let mut through = 0;
    for (index, slot) in ranks.iter_mut().enumerate() {
        let (next, selected) = join_step::probe_frontier(index, through, *slot);
        through = next;
        *slot = slices.len();
        if selected { slices.push(index); }
    }
    slices
}

impl Timeline {
    pub fn new(spans: Vec<ValidTime>) -> Result<Self> {
        if !spans::ordered(&spans) { return Err(invalid()); }
        Ok(Self { spans })
    }

    pub fn spans(&self) -> &[ValidTime] {
        &self.spans
    }

    /// Last start at or before the probe, even in a gap.
    pub fn predecessor(&self, at: i64) -> Option<usize> {
        spans::predecessor(&self.spans, at)
    }

    /// A predecessor that has ended cannot fill a withdrawal.
    pub fn as_of(&self, at: i64) -> Option<usize> {
        spans::as_of(&self.spans, at)
    }

    /// One right offset or gap per left row. Preserve ties and input order.
    /// Split the left input at any offset under the same held reads.
    pub fn align<'a>(&'a self, points: &'a [i64]) -> impl ExactSizeIterator<Item = Option<usize>> + 'a {
        points.iter().map(|&at| self.as_of(at))
    }

    /// Contiguous right offsets in effective order, without clipping rows.
    pub fn overlap(&self, window: ValidTime) -> Result<Range<usize>> {
        if !join_step::is_window(window) {
            return Err(invalid());
        }
        let (first, end) = spans::overlap(&self.spans, window);
        Ok(first..end)
    }

    /// Join arbitrary probes within a held read. The caller bounds both
    /// inputs. Scratch and output space are linear in their sum even when
    /// every probe selects every slice. No payloads are copied.
    pub fn probe(
        &self, held: ValidTime, probes: impl IntoIterator<Item = ValidTime>,
    ) -> Result<ProbeSelection> {
        if self.overlap(held)? != (0..self.spans.len()) { return Err(invalid()); }
        let mut offsets = Vec::new();
        // One slot per right slice. First store the furthest exclusive end
        // beginning here, then reuse the slot for the slice's compact rank.
        let mut ranks = vec![0; self.spans.len()];
        for probe in probes {
            if !join_step::inside(held, probe) { return Err(invalid()); }
            let range = self.overlap(probe)?;
            if !range.is_empty() {
                let end = ranks.get_mut(range.start).ok_or_else(invalid)?;
                *end = (*end).max(range.end);
            }
            offsets.push(range);
        }
        let slices = compact_slices(&mut ranks);
        for range in &mut offsets {
            let (first, end) = join_step::compact_probe(ranks.get(range.start).copied(), range.len())
                .ok_or_else(invalid)?;
            *range = first..end;
        }
        Ok(ProbeSelection { slices, offsets })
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
        let mut emission = Emission { out: Vec::new(), charged: 0, mode, budget };
        let mut first = 0usize;
        for (left, span) in self.spans.iter().enumerate() {
            first = join_step::first_open(&right.spans, first, span.from);
            emission.share(left, *span, &right.spans, first)?;
        }
        Ok(emission.out)
    }
}

/// The slices of one join so far, and what they were charged.
struct Emission<'a, B> {
    out: Vec<AlignedSlice>,
    charged: u64,
    mode: Mode,
    budget: &'a mut B,
}

impl<B: Admission> Emission<'_, B> {
    /// Shares out one left row with the right rows from `first` on.
    fn share(&mut self, left: usize, span: ValidTime, right: &[ValidTime], first: usize) -> Result<()> {
        let (mut cursor, mut at) = (Some(span.from), first);
        while let Some(from) = cursor {
            let met = meet(from, span.to, right.get(at).copied());
            self.emit_met(left, at, &met)?;
            cursor = met.rest;
            at = join_step::next_offset(at);
        }
        Ok(())
    }

    /// Emits what the mode keeps of a left row and the right row `at` that it met.
    fn emit_met(&mut self, left: usize, at: usize, met: &Met) -> Result<()> {
        let (alone, shows_right) = (left_alone(self.mode, false), shows_right(self.mode));
        if let Some(valid) = met.alone.filter(|_| alone) {
            self.emit(AlignedSlice { valid, left, right: None })?;
        }
        let kept = join_step::emits_met(shows_right, left_alone(self.mode, true));
        if let Some(valid) = met.both.filter(|_| kept) {
            self.emit(AlignedSlice { valid, left, right: join_step::right_offset(shows_right, at) })?;
        }
        Ok(())
    }

    fn emit(&mut self, slice: AlignedSlice) -> Result<()> {
        if self.lengthens_last(&slice) { return Ok(()); }
        self.charge()?;
        self.out.push(slice);
        Ok(())
    }

    /// Puts `slice` onto the last one where it goes on there, which charges nothing.
    fn lengthens_last(&mut self, slice: &AlignedSlice) -> bool {
        let merges = left_alone(self.mode, true);
        let Some(last) = self.out.last_mut() else { return false };
        let goes_on = join_step::goes_on(merges, last.left == slice.left, last.right.is_some(), last.valid.to, slice.valid.from);
        if goes_on { last.valid = join_step::lengthened(last.valid, slice.valid); }
        goes_on
    }

    /// Charges one slice. A refusal gives back all that the join was charged.
    fn charge(&mut self) -> Result<()> {
        let unit = size_of::<AlignedSlice>() as u64;
        if let Err(refused) = self.budget.charge(unit) {
            self.budget.release(self.charged);
            return Err(refused);
        }
        self.charged = join_step::total_charge(self.charged, unit);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_typed_model::workspace::Workspace;
    use rtdb_value::error::{BusyKind, Kind};

    fn span(from: i64, to: i64) -> ValidTime {
        ValidTime { from, to: Some(to) }
    }

    fn open_span(from: i64) -> ValidTime {
        ValidTime { from, to: None }
    }

    #[test]
    fn compact_offsets_include_the_last_representable_end() {
        assert_eq!(join_step::compact_probe(None, 0), Some((0, 0)));
        assert_eq!(join_step::compact_probe(None, 1), None);
        assert_eq!(join_step::compact_probe(Some(usize::MAX - 1), 1), Some((usize::MAX - 1, usize::MAX)));
        assert_eq!(join_step::compact_probe(Some(usize::MAX), 1), None);
    }

    #[test]
    fn held_probes_share_slices_without_bridging_holes_or_losing_ties() {
        let timeline = Timeline::new(vec![span(0, 3), span(5, 6), span(8, 9), open_span(11)]).unwrap();
        let probes = [open_span(9), span(1, 6), span(3, 5), span(2, 3), span(1, 6)];
        let answer = timeline.probe(open_span(1), probes).unwrap();
        assert_eq!(answer.slices, [0, 1, 3]);
        assert_eq!(answer.offsets, [2..3, 0..2, 0..0, 0..1, 0..2]);
        for (probe, offsets) in probes.into_iter().zip(answer.offsets) {
            assert!(timeline.overlap(probe).unwrap().eq(answer.slices[offsets].iter().copied()));
        }
        assert!(timeline.probe(span(1, 12), [open_span(9)]).is_err());
        assert!(timeline.probe(open_span(1), [span(0, 2)]).is_err());
        assert!(timeline.probe(open_span(1), [span(5, 5)]).is_err());
        assert!(timeline.probe(span(1, 7), []).is_err());
        assert_eq!(Timeline::new(vec![]).unwrap().probe(span(0, 3), [span(0, 3)]).unwrap(),
            ProbeSelection { slices: vec![], offsets: vec![0..0] });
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
