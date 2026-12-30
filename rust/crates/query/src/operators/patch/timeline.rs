//! The spans of valid time that a PATCH writes: each stored row within the patched period, and each gap between such rows.
//!
//! The rows come in the order of their identities and, for one identity, of their times. The Verus area is `patch_timeline`.

#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A span of one identity, with the row whose document it patches. A gap has none.
pub(super) struct PatchSpan<I> {
    pub(super) iid: I,
    pub(super) from: Timestamp,
    pub(super) to: Timestamp,
    pub(super) document: Option<usize>,
}

/// The patched period, and the last identity with the time that its spans have reached.
pub(super) struct PatchTimeline<I> {
    from: Timestamp,
    to: Timestamp,
    current: Option<(I, Timestamp)>,
}

#[cfg(verus_keep_ghost)]
verus! {

impl<I> PatchSpan<I> {
    pub(super) open spec fn is_gap(self, iid: I, from: int, to: int) -> bool {
        self.iid == iid && self.from.0 == from && self.to.0 == to && self.document is None
    }

    pub(super) open spec fn holds(self, instant: int) -> bool { self.from.0 <= instant < self.to.0 }
}

impl<I> PatchTimeline<I> {
    pub(super) closed spec fn period(self) -> (int, int) { (self.from.0 as int, self.to.0 as int) }

    pub(super) closed spec fn last(self) -> Option<(I, Timestamp)> { self.current }

    /// Where the spans of the next row's identity go on. `again` says that it is the last identity once more.
    pub(super) open spec fn reached(self, again: bool) -> int {
        if again && self.last() is Some { self.last()->Some_0.1.0 as int } else { self.period().0 }
    }
}

pub(super) open spec fn earlier(first: int, second: int) -> int { if second < first { second } else { first } }

pub(super) open spec fn later(first: int, second: int) -> int { if second > first { second } else { first } }

/// What one row adds: the rest of the period of the identity before, the gap before the row, and the row.
pub(super) open spec fn adds<I>(
    line: PatchTimeline<I>, again: bool, source: usize, iid: I, from: Timestamp, to: Timestamp,
    out: (Option<PatchSpan<I>>, Option<PatchSpan<I>>, PatchSpan<I>),
) -> bool {
    &&& out.0 is Some <==> line.last() is Some && !again && line.last()->Some_0.1.0 < line.period().1
    &&& out.0 is Some ==> out.0->0.is_gap(line.last()->Some_0.0, line.last()->Some_0.1.0 as int, line.period().1)
    &&& out.1 is Some <==> from.0 > line.reached(again)
    &&& out.1 is Some ==> out.1->0.is_gap(iid, line.reached(again), earlier(from.0 as int, line.period().1))
    &&& out.2.iid == iid && out.2.document == Some(source)
    &&& out.2.from.0 == later(from.0 as int, line.period().0) && out.2.to.0 == earlier(to.0 as int, line.period().1)
}

/// A row that starts within the period, and not before the time that its identity has reached, leaves no instant up to its
/// end without a span, and no instant with two.
proof fn a_patch_covers_each_instant_once<I>(
    line: PatchTimeline<I>, again: bool, source: usize, iid: I, from: Timestamp, to: Timestamp,
    out: (Option<PatchSpan<I>>, Option<PatchSpan<I>>, PatchSpan<I>), instant: int,
)
    requires
        adds(line, again, source, iid, from, to, out),
        line.period().0 <= line.reached(again) <= from.0 <= to.0,
        from.0 <= line.period().1,
        line.reached(again) <= instant < earlier(to.0 as int, line.period().1),
    ensures (out.1 is Some && out.1->0.holds(instant)) != out.2.holds(instant),
{
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.is_gap(iid, from.0 as int, to.0 as int)))]
fn gap<I>(iid: I, from: Timestamp, to: Timestamp) -> PatchSpan<I> { PatchSpan { iid, from, to, document: None } }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<I: Copy> PatchTimeline<I> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.period() == (from.0 as int, to.0 as int), out.last() is None))]
    pub(super) fn over(from: Timestamp, to: Timestamp) -> Self { Self { from, to, current: None } }

    /// The spans that the row `source` of `iid` adds, whose stored time is `from..to`. `same` compares two identities.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires forall|first: I, second: I| #[trigger] call_requires(same, (first, second)),
        ensures
            final(self).period() == old(self).period(),
            final(self).last() == Some((iid, to)),
            exists|again: bool| #[trigger] adds(*old(self), again, source, iid, from, to, out)
                && (old(self).last() is Some ==> call_ensures(same, (iid, old(self).last()->Some_0.0), again)),
    ))]
    pub(super) fn advance<F: Fn(I, I) -> bool>(
        &mut self, source: usize, iid: I, from: Timestamp, to: Timestamp, same: F,
    ) -> (Option<PatchSpan<I>>, Option<PatchSpan<I>>, PatchSpan<I>) {
        let again = match self.current { Some((last, _)) => same(iid, last), None => false };
        let mut reached = self.from;
        let mut tail = None;
        if let Some((last, ended)) = self.current {
            if again { reached = ended; }
            else if ended.0 < self.to.0 { tail = Some(gap(last, ended, self.to)); }
        }
        let before = if from.0 > reached.0 { Some(gap(iid, reached, if self.to.0 < from.0 { self.to } else { from })) } else { None };
        let patched = PatchSpan {
            iid,
            from: if from.0 < self.from.0 { self.from } else { from },
            to: if self.to.0 < to.0 { self.to } else { to },
            document: Some(source),
        };
        self.current = Some((iid, to));
        let out = (tail, before, patched);
        #[cfg(verus_keep_ghost)]
        proof! { assert(adds(*old(self), again, source, iid, from, to, out)); }
        out
    }

    /// The rest of the period of the last identity, once no row is left.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        final(self).last() is None,
        out is Some <==> old(self).last() is Some && old(self).last()->Some_0.1.0 < old(self).period().1,
        out is Some ==> out->0.is_gap(old(self).last()->Some_0.0, old(self).last()->Some_0.1.0 as int, old(self).period().1),
    ))]
    pub(super) fn finish(&mut self) -> Option<PatchSpan<I>> {
        match self.current.take() {
            Some((iid, reached)) => if reached.0 < self.to.0 { Some(gap(iid, reached, self.to)) } else { None },
            None => None,
        }
    }
}

#[test]
fn a_patch_fills_the_gaps_of_each_identity_within_its_period() {
    let mut line = PatchTimeline::over(Timestamp(10), Timestamp(50));
    let at = |span: PatchSpan<u8>| (span.iid, span.from.0, span.to.0, span.document);
    let mut spans = Vec::new();
    for (source, (iid, from, to)) in [(1, 5, 20), (1, 30, 40), (2, 10, 60), (3, 70, 80)].into_iter().enumerate() {
        let (tail, gap, patched) = line.advance(source, iid, Timestamp(from), Timestamp(to), |first, second| first == second);
        spans.extend(tail.into_iter().chain(gap).chain([patched]).map(at));
    }
    spans.extend(line.finish().map(at));
    assert_eq!(spans, [
        (1, 10, 20, Some(0)), (1, 20, 30, None), (1, 30, 40, Some(1)), (1, 40, 50, None), (2, 10, 50, Some(2)),
        (3, 10, 50, None), (3, 70, 50, Some(3)),
    ]);
    assert!(line.finish().is_none());
}
