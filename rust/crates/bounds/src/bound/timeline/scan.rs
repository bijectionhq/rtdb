//! What the change points of a timeline add up to: the quantity at an instant, and the greatest one in a range.
//!
//! `verification/verus/timeline_scan` mounts this file.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::span::Span;
#[cfg(verus_keep_ghost)]
use super::span::{high, highest, joined, net};

/// An instant in the unsigned order of the tree (`at_order`).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct At(pub u64);

/// The nonzero net change at one instant.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Point {
    pub at: At,
    pub change: i128,
}

/// A sum passes its type.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Overflow;

/// The points of a range, passed in order.
pub(super) struct Scan {
    pub(super) from: At,
    pub(super) to: Option<At>,
    /// The quantity after the points passed so far.
    pub(super) level: i128,
    /// The greatest quantity in the range so far, once a point past its start is reached.
    pub(super) high: Option<i128>,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn changes(run: Seq<Point>) -> Seq<int> {
    run.map_values(|point: Point| point.change as int)
}

/// The quantity at the instant `t`: every change at or before it.
#[verifier::opaque]
pub open spec fn quantity(run: Seq<Point>, t: u64) -> int
    decreases run.len(),
{
    if run.len() == 0 {
        0
    } else {
        quantity(run.drop_last(), t) + if run.last().at.0 <= t { run.last().change as int } else { 0 }
    }
}

pub open spec fn in_order(run: Seq<Point>) -> bool {
    forall|i: int, j: int| 0 <= i < j < run.len() ==> (#[trigger] run[i]).at.0 < (#[trigger] run[j]).at.0
}

/// Every change is a change, and each instant has one.
pub open spec fn canonical(run: Seq<Point>) -> bool {
    in_order(run) && forall|i: int| 0 <= i < run.len() ==> (#[trigger] run[i]).change != 0
}

/// `more` lies within `[first, last]`.
pub open spec fn within(more: Seq<Point>, first: At, last: At) -> bool {
    forall|i: int| 0 <= i < more.len() ==> first.0 <= (#[trigger] more[i]).at.0 <= last.0
}

/// The first `cut` points of `run`, and no other, lie at or before `t`.
pub open spec fn cuts(run: Seq<Point>, t: u64, cut: int) -> bool {
    &&& 0 <= cut <= run.len()
    &&& forall|i: int| 0 <= i < cut ==> (#[trigger] run[i]).at.0 <= t
    &&& forall|i: int| cut <= i < run.len() ==> (#[trigger] run[i]).at.0 > t
}

/// `peak` is the greatest quantity after at least `cut` points of `run`.
pub open spec fn peaks(run: Seq<Point>, cut: int, peak: int) -> bool {
    &&& forall|n: int| cut <= n <= run.len() ==> net(#[trigger] changes(run).take(n)) <= peak
    &&& exists|n: int| cut <= n <= run.len() && net(#[trigger] changes(run).take(n)) == peak
}

/// Whether `t` is an instant of `[from, to)`.
pub open spec fn inside(from: At, to: Option<At>, t: u64) -> bool { from.0 <= t && !(to matches Some(to) && to.0 <= t) }

/// `high` is the greatest quantity at an instant of `[from, to)`.
pub open spec fn greatest(list: Seq<Point>, from: At, to: Option<At>, high: int) -> bool {
    &&& forall|t: u64| inside(from, to, t) ==> #[trigger] quantity(list, t) <= high
    &&& exists|t: u64| inside(from, to, t) && #[trigger] quantity(list, t) == high
}

impl Scan {
    /// `after` is this scan once it has passed `list` up to the end of the range.
    pub(super) open spec fn reached(self, after: Self, list: Seq<Point>) -> bool {
        forall|run: Seq<Point>| #[trigger] self.passed(run) && in_order(run + list) ==>
            exists|n: int| 0 <= n <= list.len() && #[trigger] after.passed(run + list.take(n)) && after.stops(list, n)
    }

    /// Whether a point at `at` lies at or past the end of the range.
    pub(super) open spec fn is_past(self, at: At) -> bool { self.to matches Some(to) && to.0 <= at.0 }

    /// The points from the `n`th on lie past the end of the range.
    pub(super) open spec fn stops(self, points: Seq<Point>, n: int) -> bool {
        forall|i: int| n <= i < points.len() ==> self.is_past((#[trigger] points[i]).at)
    }

    pub(super) closed spec fn answers(self) -> int {
        match self.high { Some(high) => high as int, None => self.level as int }
    }

    /// The quantity after the points passed.
    pub(super) closed spec fn stands(self) -> int { self.level as int }

    pub(super) closed spec fn high_is_none(self) -> bool { self.high is None }

    /// The scan has passed exactly `run`.
    pub(super) open spec fn passed(self, run: Seq<Point>) -> bool {
        &&& self.stands() == net(changes(run))
        &&& exists|cut: int| #[trigger] cuts(run, self.from.0, cut) && (self.high_is_none() <==> cut == run.len())
            && peaks(run, cut, self.answers())
        &&& forall|i: int| 0 <= i < run.len() && (#[trigger] run[i]).at.0 > self.from.0 ==> !self.is_past(run[i].at)
    }
}

pub(super) proof fn quantity_joined(left: Seq<Point>, right: Seq<Point>, t: u64)
    ensures quantity(left + right, t) == quantity(left, t) + quantity(right, t),
    decreases right.len(),
{
    reveal(quantity);
    if right.len() == 0 {
        assert(left + right =~= left);
    } else {
        assert((left + right).drop_last() =~= left + right.drop_last());
        assert((left + right).last() == right.last());
        quantity_joined(left, right.drop_last(), t);
    }
}

pub(super) proof fn quantity_of_one(point: Point, t: u64)
    ensures quantity(seq![point], t) == if point.at.0 <= t { point.change as int } else { 0 },
{
    reveal(quantity);
    assert(seq![point].drop_last() =~= Seq::<Point>::empty());
    assert(quantity(seq![point].drop_last(), t) == 0);
    assert(seq![point].last() == point);
}

/// The quantity at `t` is what the points up to `t` add up to.
pub(super) proof fn quantity_is_net(run: Seq<Point>, t: u64, cut: int)
    requires cuts(run, t, cut),
    ensures quantity(run, t) == net(changes(run).take(cut)),
    decreases run.len(),
{
    reveal(quantity);
    reveal(net);
    let all = changes(run);
    if run.len() == 0 {
        assert(all.take(cut) =~= Seq::<int>::empty());
    } else {
        let fewer = run.drop_last();
        assert(changes(fewer) =~= all.drop_last());
        if cut == run.len() {
            assert(run[run.len() - 1].at.0 <= t);
            quantity_is_net(fewer, t, cut - 1);
            assert(all.take(cut) =~= all);
            assert(changes(fewer).take(cut - 1) =~= all.drop_last());
            assert(all.last() == run.last().change);
        } else {
            assert(run[run.len() - 1].at.0 > t);
            quantity_is_net(fewer, t, cut);
            assert(changes(fewer).take(cut) =~= all.take(cut));
        }
    }
}

/// What passing `more` after `run` leaves, where `more` lies on one side of the start of the range.
proof fn passed_more(before: Scan, after: Scan, span: Span, run: Seq<Point>, more: Seq<Point>)
    requires
        before.passed(run), span.of(changes(more)), in_order(run + more),
        after.from == before.from, after.to == before.to, after.level == before.level + span.net,
        (forall|i: int| 0 <= i < more.len() ==> (#[trigger] more[i]).at.0 <= before.from.0) && after.high == before.high
        || (forall|i: int| 0 <= i < more.len() ==> (#[trigger] more[i]).at.0 > before.from.0 && !before.is_past(more[i].at)) && after.high is Some
            && after.high->0 == if before.answers() >= before.level + span.high { before.answers() } else { before.level + span.high },
    ensures after.passed(run + more),
{
    let both = run + more;
    let (left, right) = (changes(run), changes(more));
    assert(changes(both) =~= left + right);
    let cut = choose|cut: int| #[trigger] cuts(run, before.from.0, cut) && (before.high_is_none() <==> cut == run.len())
        && peaks(run, cut, before.answers());
    if run.len() == 0 {
        assert(left =~= Seq::<int>::empty());
        assert(left + right =~= right);
        assert(net(left) == 0) by { reveal(net); }
    } else {
        joined(left, right);
    }
    assert(left.take(run.len() as int) =~= left);
    assert forall|n: int| 0 <= n <= run.len() implies #[trigger] changes(both).take(n) == left.take(n) by {
        assert(changes(both).take(n) =~= left.take(n));
    }
    assert forall|n: int| run.len() < n <= both.len() implies
        net(#[trigger] changes(both).take(n)) == before.level + net(right.take(n - run.len())) by {
        let part = right.take(n - run.len());
        assert(changes(both).take(n) =~= left + part);
        if run.len() == 0 { assert(left + part =~= part); } else { joined(left, part); }
    }
    assert(more[0] == both[run.len() as int]);
    assert forall|i: int| 0 <= i < both.len() && (#[trigger] both[i]).at.0 > after.from.0 implies !after.is_past(both[i].at) by {
        if i < run.len() { assert(both[i] == run[i]); } else { assert(both[i] == more[i - run.len()]); }
    }
    if more[0].at.0 <= before.from.0 {
        if cut < run.len() {
            assert(run[cut] == both[cut]);
            assert(both[cut].at.0 < both[run.len() as int].at.0);
            assert(false);
        }
        let end = both.len() as int;
        assert forall|i: int| 0 <= i < end implies (#[trigger] both[i]).at.0 <= after.from.0 by {
            if i < run.len() { assert(both[i] == run[i]); } else { assert(both[i] == more[i - run.len()]); }
        }
        assert(cuts(both, after.from.0, end));
        assert(changes(both).take(end) =~= changes(both));
        assert(peaks(both, end, after.answers()));
    } else {
        assert forall|i: int| 0 <= i < cut implies (#[trigger] both[i]).at.0 <= after.from.0 by { assert(both[i] == run[i]); }
        assert forall|i: int| cut <= i < both.len() implies (#[trigger] both[i]).at.0 > after.from.0 by {
            if i < run.len() { assert(both[i] == run[i]); } else { assert(both[i] == more[i - run.len()]); }
        }
        assert(cuts(both, after.from.0, cut));
        highest(right);
        assert forall|n: int| cut <= n <= both.len() implies net(#[trigger] changes(both).take(n)) <= after.answers() by {
            if n <= run.len() { assert(net(left.take(n)) <= before.answers()); } else {
                assert(net(right.take(n - run.len())) <= high(right));
            }
        }
        if before.answers() >= before.level + span.high {
            let n = choose|n: int| cut <= n <= run.len() && net(#[trigger] left.take(n)) == before.answers();
            assert(net(changes(both).take(n)) == after.answers());
        } else {
            let n = choose|n: int| 0 < n <= right.len() && net(#[trigger] right.take(n)) == high(right);
            let at = run.len() + n;
            assert(right.take(at - run.len()) == right.take(n));
            assert(net(changes(both).take(at)) == after.answers());
        }
        assert(peaks(both, cut, after.answers()));
    }
}

pub(super) proof fn every_instant_cuts_a_run(run: Seq<Point>, t: u64) -> (cut: int)
    requires in_order(run),
    ensures cuts(run, t, cut),
    decreases run.len(),
{
    if run.len() == 0 {
        0
    } else if run.last().at.0 <= t {
        assert forall|i: int| 0 <= i < run.len() implies (#[trigger] run[i]).at.0 <= t by {
            if i < run.len() - 1 { assert(run[i].at.0 < run[run.len() - 1].at.0); }
        }
        run.len() as int
    } else {
        let fewer = run.drop_last();
        assert(in_order(fewer)) by {
            assert forall|i: int, j: int| 0 <= i < j < fewer.len() implies (#[trigger] fewer[i]).at.0 < (#[trigger] fewer[j]).at.0 by {
                assert(run[i].at.0 < run[j].at.0);
            }
        }
        let cut = every_instant_cuts_a_run(fewer, t);
        assert forall|i: int| 0 <= i < cut implies (#[trigger] run[i]).at.0 <= t by { assert(run[i] == fewer[i]); }
        assert forall|i: int| cut <= i < run.len() implies (#[trigger] run[i]).at.0 > t by {
            if i < fewer.len() { assert(run[i] == fewer[i]); }
        }
        cut
    }
}

/// The answer of a scan bounds the quantity at every instant of its range, whatever lies past the end.
pub(super) proof fn no_instant_stands_higher(scan: Scan, run: Seq<Point>, rest: Seq<Point>, t: u64)
    requires
        scan.passed(run), in_order(run + rest), forall|i: int| 0 <= i < rest.len() ==> scan.is_past((#[trigger] rest[i]).at),
        scan.from.0 <= t, !scan.is_past(At(t)),
    ensures quantity(run + rest, t) <= scan.answers(),
{
    let both = run + rest;
    assert(in_order(run)) by {
        assert forall|i: int, j: int| 0 <= i < j < run.len() implies (#[trigger] run[i]).at.0 < (#[trigger] run[j]).at.0 by {
            assert(both[i] == run[i] && both[j] == run[j]);
        }
    }
    quantity_joined(run, rest, t);
    assert(cuts(rest, t, 0));
    quantity_is_net(rest, t, 0);
    assert(net(changes(rest).take(0)) == 0) by { reveal(net); }
    let n = every_instant_cuts_a_run(run, t);
    quantity_is_net(run, t, n);
    let cut = choose|cut: int| #[trigger] cuts(run, scan.from.0, cut) && (scan.high_is_none() <==> cut == run.len())
        && peaks(run, cut, scan.answers());
    if n < cut { assert(run[n].at.0 <= scan.from.0); }
    assert(net(changes(run).take(n)) <= scan.answers());
}

/// The quantity reaches the answer at an instant of the range, so no write is refused below it.
pub(super) proof fn an_instant_stands_as_high(scan: Scan, run: Seq<Point>) -> (t: u64)
    requires scan.passed(run), in_order(run), !scan.is_past(scan.from),
    ensures scan.from.0 <= t, !scan.is_past(At(t)), quantity(run, t) == scan.answers(),
{
    let cut = choose|cut: int| #[trigger] cuts(run, scan.from.0, cut) && (scan.high_is_none() <==> cut == run.len())
        && peaks(run, cut, scan.answers());
    let n = choose|n: int| cut <= n <= run.len() && net(#[trigger] changes(run).take(n)) == scan.answers();
    let t = if n > cut { run[n - 1].at.0 } else { scan.from.0 };
    assert(cuts(run, t, n)) by {
        assert forall|i: int| 0 <= i < n implies (#[trigger] run[i]).at.0 <= t by {
            if n > cut && i < n - 1 { assert(run[i].at.0 < run[n - 1].at.0); }
        }
        assert forall|i: int| n <= i < run.len() implies (#[trigger] run[i]).at.0 > t by {
            if n > cut { assert(run[n - 1].at.0 < run[i].at.0); }
        }
    }
    quantity_is_net(run, t, n);
    t
}

/// A scan of a list answers the greatest quantity at an instant of its range.
#[verifier::rlimit(15)]
pub(super) proof fn scanned(scan: Scan, list: Seq<Point>)
    requires
        in_order(list), !scan.is_past(scan.from),
        exists|n: int| 0 <= n <= list.len() && #[trigger] scan.passed(Seq::<Point>::empty() + list.take(n)) && scan.stops(list, n),
    ensures greatest(list, scan.from, scan.to, scan.answers()),
{
    hide(peaks);
    let n = choose|n: int| 0 <= n <= list.len() && #[trigger] scan.passed(Seq::<Point>::empty() + list.take(n)) && scan.stops(list, n);
    let (run, rest) = (Seq::<Point>::empty() + list.take(n), list.skip(n));
    assert(run =~= list.take(n));
    assert(run + rest =~= list);
    assert forall|i: int| 0 <= i < rest.len() implies scan.is_past((#[trigger] rest[i]).at) by { assert(rest[i] == list[n + i]); }
    assert forall|t: u64| inside(scan.from, scan.to, t) implies #[trigger] quantity(list, t) <= scan.answers() by {
        no_instant_stands_higher(scan, run, rest, t);
    }
    let t = an_instant_stands_as_high(scan, run);
    quantity_joined(run, rest, t);
    assert(cuts(rest, t, 0));
    quantity_is_net(rest, t, 0);
    assert(net(changes(rest).take(0)) == 0) by { reveal(net); }
    assert(quantity(list, t) == scan.answers() && inside(scan.from, scan.to, t));
}

/// What a point moves, wherever it stands in the run.
proof fn quantity_moved(left: Seq<Point>, held: Seq<Point>, kept: Seq<Point>, right: Seq<Point>, point: Point)
    requires forall|t: u64| #[trigger] quantity(kept, t) == quantity(held, t) + quantity(seq![point], t),
    ensures forall|t: u64| #[trigger] quantity(left + kept + right, t)
        == quantity(left + held + right, t) + if point.at.0 <= t { point.change as int } else { 0 },
{
    assert forall|t: u64| #[trigger] quantity(left + kept + right, t)
        == quantity(left + held + right, t) + if point.at.0 <= t { point.change as int } else { 0 } by {
        quantity_joined(left + kept, right, t);
        quantity_joined(left, kept, t);
        quantity_joined(left + held, right, t);
        quantity_joined(left, held, t);
        quantity_of_one(point, t);
        assert(quantity(kept, t) == quantity(held, t) + quantity(seq![point], t));
    }
}

proof fn within_after_merge(before: Seq<Point>, after: Seq<Point>, point: Point, at: int)
    requires
        0 <= at <= before.len(),
        (after =~= before.take(at) + before.skip(at + 1) && at < before.len())
            || (after =~= before.take(at) + seq![Point { at: point.at, change: after[at].change }] + before.skip(at + 1) && at < before.len())
            || (after =~= before.take(at) + seq![point] + before.skip(at)),
    ensures
        forall|first: At, last: At| #[trigger] within(before, first, last) && first.0 <= point.at.0 <= last.0
            ==> within(after, first, last),
{
    assert forall|first: At, last: At| #[trigger] within(before, first, last) && first.0 <= point.at.0 <= last.0
        implies within(after, first, last) by {
        assert forall|i: int| 0 <= i < after.len() implies first.0 <= (#[trigger] after[i]).at.0 <= last.0 by {
            if i < at {
                assert(after[i] == before[i]);
            } else if after.len() < before.len() {
                assert(after[i] == before[i + 1]);
            } else if i > at {
                assert(after[i] == before[i - (after.len() - before.len())]);
            } else {
                assert(after[i].at == point.at);
            }
        }
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Scan {
    /// A scan of `[from, to)` that has passed no point.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.from == from, out.to == to, out.passed(Seq::<Point>::empty()),
    ))]
    pub(super) fn new(from: At, to: Option<At>) -> Self {
        let scan = Self { from, to, level: 0, high: None };
        #[cfg(verus_keep_ghost)]
        proof! {
            let none = Seq::<Point>::empty();
            assert(changes(none).take(0) =~= Seq::<int>::empty());
            assert(changes(none) =~= Seq::<int>::empty());
            assert(net(changes(none)) == 0) by { reveal(net); }
            assert(cuts(none, scan.from.0, 0));
            assert(peaks(none, 0, 0));
        }
        scan
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.is_past(at)))]
    pub(super) fn ends_before(&self, at: At) -> bool {
        match self.to {
            Some(to) => to.0 <= at.0,
            None => false,
        }
    }

    /// Passes the points of one span within `[first, last]` if they all lie on one side of the range's start and before its end.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        final(self).from == old(self).from, final(self).to == old(self).to,
        out matches Ok(true) ==> last.0 <= old(self).from.0 || !old(self).is_past(last),
        out matches Ok(true) ==> forall|run: Seq<Point>, more: Seq<Point>|
            #[trigger] old(self).passed(run) && #[trigger] span.of(changes(more)) && within(more, first, last) && in_order(run + more)
                ==> final(self).passed(run + more),
        out matches Ok(false) ==> *final(self) == *old(self) && last.0 > old(self).from.0
            && (first.0 <= old(self).from.0 || old(self).is_past(last)),
    ))]
    pub(super) fn take(&mut self, first: At, last: At, span: Span) -> Result<bool, Overflow> {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = *self; }
        if last.0 > self.from.0 {
            if first.0 <= self.from.0 || self.ends_before(last) { return Ok(false); }
            let Some(peak) = self.level.checked_add(span.high) else { return Err(Overflow); };
            let high = match self.high {
                Some(high) => high,
                None => self.level,
            };
            self.high = Some(if high >= peak { high } else { peak });
        }
        let Some(level) = self.level.checked_add(span.net) else { return Err(Overflow); };
        self.level = level;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|run: Seq<Point>, more: Seq<Point>|
                #[trigger] before.passed(run) && #[trigger] span.of(changes(more)) && within(more, first, last) && in_order(run + more)
                implies self.passed(run + more) by {
                passed_more(before, *self, span, run, more);
            }
        }
        Ok(true)
    }

    /// Passes the points of a leaf up to the end of the range.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        final(self).from == old(self).from, final(self).to == old(self).to,
        out is Ok ==> old(self).reached(*final(self), points@),
    ))]
    pub(super) fn leaf(&mut self, points: &[Point]) -> Result<(), Overflow> {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = *self; }
        let mut at: usize = 0;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|run: Seq<Point>| #[trigger] before.passed(run) && in_order(run + points@) implies self.passed(run + points@.take(0)) by {
                assert(run + points@.take(0) =~= run);
            }
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= points@.len(), before == *old(self), self.from == before.from, self.to == before.to,
                forall|run: Seq<Point>| #[trigger] before.passed(run) && in_order(run + points@) ==>
                    self.passed(run + points@.take(at as int)),
            decreases points@.len() - at,
        ))]
        while at < points.len() {
            let point = points[at];
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost reached = *self; }
            match self.take(point.at, point.at, Span::one(point.change)) {
                Ok(true) => {}
                Ok(false) => {
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        assert forall|run: Seq<Point>| #[trigger] before.passed(run) && in_order(run + points@) implies
                            exists|n: int| 0 <= n <= points@.len() && #[trigger] self.passed(run + points@.take(n))
                                && self.stops(points@, n) by {
                            assert(self.passed(run + points@.take(at as int)));
                            assert forall|i: int| at <= i < points@.len() implies self.is_past((#[trigger] points@[i]).at) by {
                                let all = run + points@;
                                assert(all[run.len() + at] == points@[at as int] && all[run.len() + i] == points@[i]);
                            }
                        }
                    }
                    return Ok(());
                }
                Err(over) => return Err(over),
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                let one = seq![point];
                assert(changes(one) =~= seq![point.change as int]);
                assert(within(one, point.at, point.at));
                assert forall|run: Seq<Point>| #[trigger] before.passed(run) && in_order(run + points@) implies
                    self.passed(run + points@.take(at + 1)) by {
                    let earlier = run + points@.take(at as int);
                    assert(reached.passed(earlier));
                    assert(earlier + one =~= run + points@.take(at + 1));
                    let all = run + points@;
                    assert(earlier + one =~= all.take(run.len() + at + 1));
                    assert(in_order(earlier + one));
                }
            }
            at += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|run: Seq<Point>| #[trigger] before.passed(run) && in_order(run + points@) implies
                exists|n: int| 0 <= n <= points@.len() && #[trigger] self.passed(run + points@.take(n))
                    && self.stops(points@, n) by {
                assert(self.passed(run + points@.take(points@.len() as int)));
            }
        }
        Ok(())
    }

    /// The greatest quantity at an instant of the range, among the points passed.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.answers()))]
    pub(super) fn answer(&self) -> i128 {
        match self.high {
            Some(high) => high,
            None => self.level,
        }
    }
}

/// Adds a change to the points of a leaf. An instant whose changes cancel has no point.
#[cfg_attr(verus_keep_ghost, verifier::spinoff_prover)]
#[cfg_attr(verus_keep_ghost, verifier::rlimit(50))]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires canonical(old(points)@), point.change != 0, old(points)@.len() < usize::MAX,
    ensures out is Ok ==> {
        &&& canonical(final(points)@)
        &&& forall|t: u64| #[trigger] quantity(final(points)@, t)
            == quantity(old(points)@, t) + if point.at.0 <= t { point.change as int } else { 0 }
        &&& final(points)@.len() + 1 >= old(points)@.len()
        &&& forall|first: At, last: At| #[trigger] within(old(points)@, first, last) && first.0 <= point.at.0 <= last.0
            ==> within(final(points)@, first, last)
    },
))]
pub(super) fn merge(points: &mut Vec<Point>, point: Point) -> Result<(), Overflow> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost before = points@; }
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            points@ == before, at <= before.len(),
            forall|i: int| 0 <= i < at ==> (#[trigger] before[i]).at.0 < point.at.0,
        decreases before.len() - at,
    ))]
    while at < points.len() && points[at].at.0 < point.at.0 {
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost left = before.take(at as int);
        let ghost none = Seq::<Point>::empty();
    }
    if at < points.len() && points[at].at.0 == point.at.0 {
        let held = points[at];
        let Some(change) = held.change.checked_add(point.change) else { return Err(Overflow); };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost right = before.skip(at + 1); }
        #[cfg(verus_keep_ghost)]
        proof! { assert(before =~= left + seq![held] + right); }
        if change == 0 {
            points.remove(at);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(points@ =~= left + none + right);
                assert forall|t: u64| #[trigger] quantity(none, t) == quantity(seq![held], t) + quantity(seq![point], t) by {
                    assert(quantity(none, t) == 0) by { reveal(quantity); }
                    quantity_of_one(held, t);
                    quantity_of_one(point, t);
                }
                quantity_moved(left, seq![held], none, right, point);
            }
        } else {
            let kept = Point { at: held.at, change };
            points[at] = kept;
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(points@ =~= left + seq![kept] + right);
                assert forall|t: u64| #[trigger] quantity(seq![kept], t) == quantity(seq![held], t) + quantity(seq![point], t) by {
                    quantity_of_one(kept, t);
                    quantity_of_one(held, t);
                    quantity_of_one(point, t);
                }
                quantity_moved(left, seq![held], seq![kept], right, point);
            }
        }
    } else {
        points.insert(at, point);
        #[cfg(verus_keep_ghost)]
        proof! {
            let right = before.skip(at as int);
            assert(before =~= left + none + right);
            assert(points@ =~= left + seq![point] + right);
            assert forall|i: int| at <= i < before.len() implies (#[trigger] before[i]).at.0 > point.at.0 by {
                if i > at { assert(before[at as int].at.0 < before[i].at.0); }
            }
            assert forall|t: u64| #[trigger] quantity(seq![point], t) == quantity(none, t) + quantity(seq![point], t) by {
                reveal(quantity);
            }
            quantity_moved(left, none, seq![point], right, point);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        within_after_merge(before, points@, point, at as int);
    }
    Ok(())
}
