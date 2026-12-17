//! Effective-time joins for a single resolved key.
//!
//! The caller owns the admitted input bounds and both reads at one knowledge
//! cut, including misses. Resolve corrections, deletes, erasure and staged
//! writes before constructing the timeline. Never reconstruct it from a
//! filtered version history. Offsets are local to those inputs, not cursors.

use crate::model::ValidTime;
use rtdb_value::error::{Anomaly, IncorrectKind, Kind, Result};
use std::ops::Range;

/// Ordered, disjoint effective slices. Payloads stay with their owner.
pub struct Timeline {
    spans: Vec<ValidTime>,
}

fn invalid() -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::InvalidPredicate).code(),
        "Temporal joins require nonempty intervals and an ordered, disjoint right timeline")
}

impl Timeline {
    pub fn new(spans: Vec<ValidTime>) -> Result<Self> {
        if spans.iter().any(|span| span.to.is_some_and(|end| end <= span.from))
            || spans.windows(2).any(|pair| pair[0].to.is_none_or(|end| end > pair[1].from))
        {
            return Err(invalid());
        }
        Ok(Self { spans })
    }

    /// Last start at or before the probe, even in a gap.
    pub fn predecessor(&self, at: i64) -> Option<usize> {
        self.spans.partition_point(|span| span.from <= at).checked_sub(1)
    }

    /// A predecessor that has ended cannot fill a withdrawal.
    pub fn as_of(&self, at: i64) -> Option<usize> {
        self.predecessor(at).filter(|&index| self.spans[index].contains(at))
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
}

#[cfg(test)]
mod tests {
    use super::*;

    fn span(from: i64, to: i64) -> ValidTime {
        ValidTime { from, to: Some(to) }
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
}
