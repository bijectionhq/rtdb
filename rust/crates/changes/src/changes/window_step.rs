//! Which versions of one row a read over a window examines (`RTDB.Read.PageLaws.KeepsNewest`).
//!
//! A version is its valid time `(start, end)`. One without an end ends at `i64::MAX`, and an erase holds every instant.
//! Positions count from the newest version.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn holds(span: (i64, i64), at: int) -> bool { span.0 <= at < span.1 }

/// The version at `i` is the newest that holds the instant.
pub open spec fn newest(history: Seq<(i64, i64)>, i: int, at: int) -> bool {
    &&& 0 <= i < history.len()
    &&& holds(history[i], at)
    &&& forall|newer: int| 0 <= newer < i ==> !holds(#[trigger] history[newer], at)
}

/// The version holds an instant of `[lo, hi)`.
pub open spec fn meets(span: (i64, i64), lo: int, hi: int) -> bool {
    span.0 < span.1 && span.0 < hi && lo < span.1 && lo < hi
}

/// `meeting` lists the versions that meet the window, newest first, with their positions.
pub open spec fn listed(meeting: Seq<(usize, (i64, i64))>, history: Seq<(i64, i64)>, from: int, to: int) -> bool {
    &&& forall|k: int| 0 <= k < meeting.len() ==>
        (#[trigger] meeting[k]).0 < history.len() && meeting[k].1 == history[meeting[k].0 as int]
    &&& forall|j: int, k: int| 0 <= j < k < meeting.len() ==> (#[trigger] meeting[j]).0 < (#[trigger] meeting[k]).0
    &&& forall|i: int| 0 <= i < history.len() && meets(#[trigger] history[i], from, to) ==>
        exists|k: int| 0 <= k < meeting.len() && (#[trigger] meeting[k]).0 == i
}

pub open spec fn end_in(span: (i64, i64), hi: int) -> int { if span.1 < hi { span.1 as int } else { hi } }

pub open spec fn start_in(span: (i64, i64), lo: int) -> int { if lo < span.0 { span.0 as int } else { lo } }

/// Of the versions newer than `than` that meet `[lo, hi)`, `out` has the last end, lowered to `hi`.
pub open spec fn last_end(history: Seq<(i64, i64)>, than: int, lo: int, hi: int, out: Option<usize>) -> bool {
    match out {
        Some(q) => {
            &&& q < than && q < history.len() && meets(history[q as int], lo, hi)
            &&& forall|i: int| 0 <= i < than && i < history.len() && meets(#[trigger] history[i], lo, hi) ==>
                end_in(history[i], hi) <= end_in(history[q as int], hi)
        },
        None => forall|i: int| 0 <= i < than && i < history.len() ==> !meets(#[trigger] history[i], lo, hi),
    }
}

/// Of the versions newer than `than` that meet `[lo, hi)`, `out` has the first start, raised to `lo`.
pub open spec fn first_start(history: Seq<(i64, i64)>, than: int, lo: int, hi: int, out: Option<usize>) -> bool {
    match out {
        Some(q) => {
            &&& q < than && q < history.len() && meets(history[q as int], lo, hi)
            &&& forall|i: int| 0 <= i < than && i < history.len() && meets(#[trigger] history[i], lo, hi) ==>
                start_in(history[q as int], lo) <= start_in(history[i], lo)
        },
        None => forall|i: int| 0 <= i < than && i < history.len() ==> !meets(#[trigger] history[i], lo, hi),
    }
}

/// The slices that cross an edge of the window: the newest version at its first instant, when it starts before, and the
/// newest at its last, when it ends after.
pub open spec fn crossed(
    history: Seq<(i64, i64)>, before: Option<WindowEdge>, after: Option<WindowEdge>, from: int, to: int,
) -> bool {
    &&& forall|p: usize| #[trigger] newest(history, p as int, from) && history[p as int].0 < from ==>
        before is Some && before->0.position == p && before->0.side is Before
            && before->0.from == history[p as int].0 && before->0.to == from
    &&& forall|p: usize| #[trigger] newest(history, p as int, to - 1) && to < history[p as int].1 ==>
        after is Some && after->0.position == p && after->0.side is After
            && after->0.from == to && after->0.to == history[p as int].1
    &&& before is Some ==> before->0.side is Before
    &&& after is Some ==> after->0.side is After
}

/// The index answered both edges: `start` is the last end before the window of a version newer than the one that crosses
/// it there, and `end` the first start after the window.
pub open spec fn bounded(history: Seq<(i64, i64)>, start: Option<usize>, end: Option<usize>, from: int, to: int) -> bool {
    &&& forall|p: usize| #[trigger] newest(history, p as int, from) && history[p as int].0 < from ==>
        last_end(history, p as int, history[p as int].0 as int, from, start)
    &&& forall|p: usize| #[trigger] newest(history, p as int, to - 1) && to < history[p as int].1 ==>
        first_start(history, p as int, to, history[p as int].1 as int, end)
}

/// The slice of `p` at `from` starts where the kept versions say: `p` is newest from `start` on, and before `start` it
/// does not hold or a newer kept version does.
pub open spec fn starts_at(history: Seq<(i64, i64)>, kept: Seq<usize>, p: usize, from: int, start: int) -> bool {
    &&& history[p as int].0 <= start <= from
    &&& forall|at: int| start <= at <= from ==> #[trigger] newest(history, p as int, at)
    &&& start == history[p as int].0
        || exists|q: usize| q < p && #[trigger] kept.contains(q) && holds(history[q as int], start - 1)
}

/// The same for where the slice of `p` at the window's last instant ends.
pub open spec fn ends_at(history: Seq<(i64, i64)>, kept: Seq<usize>, p: usize, to: int, end: int) -> bool {
    &&& to <= end <= history[p as int].1
    &&& forall|at: int| to - 1 <= at < end ==> #[trigger] newest(history, p as int, at)
    &&& end == history[p as int].1
        || exists|q: usize| q < p && #[trigger] kept.contains(q) && holds(history[q as int], end)
}

/// The kept versions decide every slice the window shows, with its whole extent.
pub open spec fn closed(history: Seq<(i64, i64)>, kept: Seq<usize>, from: int, to: int) -> bool {
    &&& forall|i: usize, at: int| from <= at < to && #[trigger] newest(history, i as int, at) ==> kept.contains(i)
    &&& forall|p: usize| #[trigger] newest(history, p as int, from) ==>
        exists|start: int| #[trigger] starts_at(history, kept, p, from, start)
    &&& forall|p: usize| #[trigger] newest(history, p as int, to - 1) ==>
        exists|end: int| #[trigger] ends_at(history, kept, p, to, end)
}

/// A version newer than the newest one of an instant is listed before it, so the first listed holder is the newest.
proof fn first_listed_is_newest(
    meeting: Seq<(usize, (i64, i64))>, history: Seq<(i64, i64)>, from: int, to: int, k: int, at: int,
)
    requires
        listed(meeting, history, from, to), from <= at < to, 0 <= k < meeting.len(), holds(meeting[k].1, at),
        forall|j: int| 0 <= j < k ==> !holds((#[trigger] meeting[j]).1, at),
    ensures newest(history, meeting[k].0 as int, at),
{
    assert forall|newer: int| 0 <= newer < meeting[k].0 implies !holds(#[trigger] history[newer], at) by {
        if holds(history[newer], at) {
            assert(meets(history[newer], from, to));
            let j = choose|j: int| 0 <= j < meeting.len() && (#[trigger] meeting[j]).0 == newer;
            if j > k { assert(meeting[k].0 < meeting[j].0); }
            assert(j < k);
            assert(meeting[j].1 == history[newer]);
        }
    }
}

proof fn one_is_newest(history: Seq<(i64, i64)>, i: int, j: int, at: int)
    requires newest(history, i, at), newest(history, j, at),
    ensures i == j,
{
    if i < j { assert(!holds(history[i], at)); }
    if j < i { assert(!holds(history[j], at)); }
}

/// The newest version of an instant of the window is listed.
proof fn newest_is_listed(meeting: Seq<(usize, (i64, i64))>, history: Seq<(i64, i64)>, from: int, to: int, i: int, at: int) -> (k: int)
    requires listed(meeting, history, from, to), from <= at < to, newest(history, i, at),
    ensures 0 <= k < meeting.len(), meeting[k].0 == i, meeting[k].1 == history[i],
{
    assert(meets(history[i], from, to));
    choose|k: int| 0 <= k < meeting.len() && (#[trigger] meeting[k]).0 == i
}

proof fn a_bound_starts_the_slice(history: Seq<(i64, i64)>, kept: Seq<usize>, p: usize, from: int, bound: Option<usize>)
    requires
        newest(history, p as int, from), history[p as int].0 < from,
        last_end(history, p as int, history[p as int].0 as int, from, bound),
        bound matches Some(q) ==> kept.contains(q),
    ensures exists|start: int| #[trigger] starts_at(history, kept, p, from, start),
{
    let lo = history[p as int].0 as int;
    let start = match bound { Some(q) => end_in(history[q as int], from), None => lo };
    assert forall|at: int| start <= at <= from implies #[trigger] newest(history, p as int, at) by {
        assert forall|newer: int| 0 <= newer < p implies !holds(#[trigger] history[newer], at) by {
            if at == from {
                assert(!holds(history[newer], from));
            } else if holds(history[newer], at) {
                assert(meets(history[newer], lo, from));
            }
        }
    }
    if let Some(q) = bound {
        assert(kept.contains(q) && holds(history[q as int], start - 1));
    }
    assert(starts_at(history, kept, p, from, start));
}

proof fn a_bound_ends_the_slice(history: Seq<(i64, i64)>, kept: Seq<usize>, p: usize, to: int, bound: Option<usize>)
    requires
        newest(history, p as int, to - 1), to < history[p as int].1,
        first_start(history, p as int, to, history[p as int].1 as int, bound),
        bound matches Some(q) ==> kept.contains(q),
    ensures exists|end: int| #[trigger] ends_at(history, kept, p, to, end),
{
    let hi = history[p as int].1 as int;
    let end = match bound { Some(q) => start_in(history[q as int], to), None => hi };
    assert forall|at: int| to - 1 <= at < end implies #[trigger] newest(history, p as int, at) by {
        assert forall|newer: int| 0 <= newer < p implies !holds(#[trigger] history[newer], at) by {
            if at == to - 1 {
                assert(!holds(history[newer], to - 1));
            } else if holds(history[newer], at) {
                assert(meets(history[newer], to, hi));
            }
        }
    }
    if let Some(q) = bound {
        assert(kept.contains(q) && holds(history[q as int], end));
    }
    assert(ends_at(history, kept, p, to, end));
}
}

/// Which edge of the window a slice crosses.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum EdgeSide {
    /// The slice extends before the window: the newer version with the latest end in `[from, to)` bounds it.
    Before,
    /// The slice extends after the window: the newer version with the earliest start in `[from, to)` bounds it.
    After,
}

/// A slice of the version at `position` that crosses an edge of the window, and the range where a newer version
/// would bound it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct WindowEdge {
    pub position: usize,
    pub side: EdgeSide,
    pub from: i64,
    pub to: i64,
}

impl WindowEdge {
    /// Where a bounding version stops the slice: its end, or its start, clipped to the range.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (match self.side {
            EdgeSide::Before => end_in(span, self.to as int),
            EdgeSide::After => start_in(span, self.from as int),
        }),
    ))]
    pub fn reach(&self, span: (i64, i64)) -> i64 {
        match self.side {
            EdgeSide::Before => if span.1 < self.to { span.1 } else { self.to },
            EdgeSide::After => if self.from < span.0 { span.0 } else { self.from },
        }
    }

    /// Whether a version within `[lower, upper)` could stop the slice nearer than `found`. A store reads a page of
    /// versions only while one could, so the pages left unread hold no nearer bound.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        !out ==> forall|span: (i64, i64)| lower <= span.0 && span.1 <= upper
            && #[trigger] meets(span, self.from as int, self.to as int) ==> found is Some && (match self.side {
                EdgeSide::Before => end_in(span, self.to as int) <= found->0,
                EdgeSide::After => found->0 <= start_in(span, self.from as int),
            }),
    ))]
    pub fn may_improve(&self, lower: i64, upper: i64, found: Option<i64>) -> bool {
        if lower >= self.to || upper <= self.from { return false; }
        match found {
            None => true,
            Some(found) => match self.side {
                EdgeSide::Before => found < (if upper < self.to { upper } else { self.to }),
                EdgeSide::After => (if self.from < lower { lower } else { self.from }) < found,
            },
        }
    }
}

/// Whether the version holds an instant of `[from, to)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == meets(span, from as int, to as int)))]
pub fn within(span: (i64, i64), from: i64, to: i64) -> bool {
    span.0 < span.1 && span.0 < to && from < span.1 && from < to
}

/// The versions that meet the window, newest first, by examining each.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures listed(out@, history@, from as int, to as int)))]
pub fn meeting(history: &[(i64, i64)], from: i64, to: i64) -> Vec<(usize, (i64, i64))> {
    let mut out: Vec<(usize, (i64, i64))> = Vec::new();
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= history@.len(),
            forall|k: int| 0 <= k < out@.len() ==> (#[trigger] out@[k]).0 < i && out@[k].1 == history@[out@[k].0 as int],
            forall|j: int, k: int| 0 <= j < k < out@.len() ==> (#[trigger] out@[j]).0 < (#[trigger] out@[k]).0,
            forall|n: int| 0 <= n < i && meets(#[trigger] history@[n], from as int, to as int) ==>
                exists|k: int| 0 <= k < out@.len() && (#[trigger] out@[k]).0 == n,
        decreases history@.len() - i,
    ))]
    while i < history.len() {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = out@; }
        let span = history[i];
        if within(span, from, to) { out.push((i, span)); }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|n: int| 0 <= n < i + 1 && meets(#[trigger] history@[n], from as int, to as int) implies
                exists|k: int| 0 <= k < out@.len() && (#[trigger] out@[k]).0 == n by {
                if n < i {
                    let k = choose|k: int| 0 <= k < before.len() && (#[trigger] before[k]).0 == n;
                    assert(out@[k] == before[k]);
                } else {
                    assert(out@[before.len() as int].0 == n);
                }
            }
        }
        i += 1;
    }
    out
}

/// The first listed version that holds the instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(k) => k < meeting@.len() && holds(meeting@[k as int].1, at as int)
            && forall|j: int| 0 <= j < k ==> !holds((#[trigger] meeting@[j]).1, at as int),
        None => forall|j: int| 0 <= j < meeting@.len() ==> !holds((#[trigger] meeting@[j]).1, at as int),
    },
))]
fn first_holder(meeting: &[(usize, (i64, i64))], at: i64) -> Option<usize> {
    let mut k: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            k <= meeting@.len(),
            forall|j: int| 0 <= j < k ==> !holds((#[trigger] meeting@[j]).1, at as int),
        decreases meeting@.len() - k,
    ))]
    while k < meeting.len() {
        let span = meeting[k].1;
        if span.0 <= at && at < span.1 { return Some(k); }
        k += 1;
    }
    None
}

/// The slices of the listed versions that cross an edge of the window, before it and after it. Every version that meets
/// the window must be listed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    from < to ==> forall|history: Seq<(i64, i64)>| #[trigger] listed(meeting@, history, from as int, to as int) ==>
        crossed(history, out.0, out.1, from as int, to as int),
))]
pub fn edges(meeting: &[(usize, (i64, i64))], from: i64, to: i64) -> (Option<WindowEdge>, Option<WindowEdge>) {
    if from >= to { return (None, None); }
    let first = first_holder(meeting, from);
    let last = first_holder(meeting, to - 1);
    let before = match first {
        Some(k) => {
            let (position, span) = meeting[k];
            if span.0 < from { Some(WindowEdge { position, side: EdgeSide::Before, from: span.0, to: from }) } else { None }
        }
        None => None,
    };
    let after = match last {
        Some(k) => {
            let (position, span) = meeting[k];
            if to < span.1 { Some(WindowEdge { position, side: EdgeSide::After, from: to, to: span.1 }) } else { None }
        }
        None => None,
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|history: Seq<(i64, i64)>| #[trigger] listed(meeting@, history, from as int, to as int) implies
            crossed(history, before, after, from as int, to as int) by {
            assert forall|p: usize| #[trigger] newest(history, p as int, from as int) implies
                first is Some && meeting@[first->0 as int] == (p, history[p as int]) by {
                let k = newest_is_listed(meeting@, history, from as int, to as int, p as int, from as int);
                assert(holds(meeting@[k].1, from as int));
                first_listed_is_newest(meeting@, history, from as int, to as int, first->0 as int, from as int);
                one_is_newest(history, p as int, meeting@[first->0 as int].0 as int, from as int);
            }
            assert forall|p: usize| #[trigger] newest(history, p as int, to - 1) implies
                last is Some && meeting@[last->0 as int] == (p, history[p as int]) by {
                let k = newest_is_listed(meeting@, history, from as int, to as int, p as int, to - 1);
                assert(holds(meeting@[k].1, to - 1));
                first_listed_is_newest(meeting@, history, from as int, to as int, last->0 as int, to - 1);
                one_is_newest(history, p as int, meeting@[last->0 as int].0 as int, to - 1);
            }
        }
    }
    (before, after)
}

/// The newer version with the last end in `[lo, hi)`, by examining each. The oldest of equals is chosen.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures last_end(history@, than as int, lo as int, hi as int, out)))]
pub fn latest_end(history: &[(i64, i64)], than: usize, lo: i64, hi: i64) -> Option<usize> {
    let mut best: Option<usize> = None;
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= history@.len(), i <= than,
            last_end(history@, i as int, lo as int, hi as int, best),
        decreases history@.len() - i,
    ))]
    while i < history.len() && i < than {
        let span = history[i];
        if within(span, lo, hi) {
            let later = match best {
                None => true,
                Some(q) => {
                    let held = history[q].1;
                    (if held < hi { held } else { hi }) <= (if span.1 < hi { span.1 } else { hi })
                }
            };
            if later { best = Some(i); }
        }
        i += 1;
    }
    best
}

/// The newer version with the first start in `[lo, hi)`, by examining each. The newest of equals is chosen.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures first_start(history@, than as int, lo as int, hi as int, out)))]
pub fn earliest_start(history: &[(i64, i64)], than: usize, lo: i64, hi: i64) -> Option<usize> {
    let mut best: Option<usize> = None;
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= history@.len(), i <= than,
            first_start(history@, i as int, lo as int, hi as int, best),
        decreases history@.len() - i,
    ))]
    while i < history.len() && i < than {
        let span = history[i];
        if within(span, lo, hi) {
            let earlier = match best {
                None => true,
                Some(q) => {
                    let held = history[q].0;
                    (if lo < span.0 { span.0 } else { lo }) < (if lo < held { held } else { lo })
                }
            };
            if earlier { best = Some(i); }
        }
        i += 1;
    }
    best
}

/// The positions a read over the window examines: every version that meets it, and the version that bounds each slice
/// crossing an edge. `start` and `end` are the bounds the store's index gives the two edges of [`edges`].
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    from < to ==> forall|history: Seq<(i64, i64)>| #[trigger] listed(meeting@, history, from as int, to as int)
        && bounded(history, start, end, from as int, to as int)
        ==> closed(history, out@, from as int, to as int),
))]
pub fn kept(
    meeting: &[(usize, (i64, i64))], start: Option<usize>, end: Option<usize>, from: i64, to: i64,
) -> Vec<usize> {
    let mut out: Vec<usize> = Vec::new();
    let mut k: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            k <= meeting@.len(), out@.len() == k,
            forall|j: int| 0 <= j < k ==> #[trigger] out@[j] == meeting@[j].0,
        decreases meeting@.len() - k,
    ))]
    while k < meeting.len() {
        out.push(meeting[k].0);
        k += 1;
    }
    if let Some(position) = start { out.push(position); }
    if let Some(position) = end { out.push(position); }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|j: int| 0 <= j < meeting@.len() implies #[trigger] out@[j] == meeting@[j].0 by {}
        if start is Some { assert(out@[meeting@.len() as int] == start->0); }
        if end is Some { assert(out@[out@.len() - 1] == end->0); }
        if from < to {
            assert forall|history: Seq<(i64, i64)>| #[trigger] listed(meeting@, history, from as int, to as int)
                && bounded(history, start, end, from as int, to as int) implies
                closed(history, out@, from as int, to as int) by {
                assert forall|i: usize, at: int| from <= at < to && #[trigger] newest(history, i as int, at)
                    implies out@.contains(i) by {
                    let k = newest_is_listed(meeting@, history, from as int, to as int, i as int, at);
                    assert(out@[k] == i);
                }
                assert forall|p: usize| #[trigger] newest(history, p as int, from as int) implies
                    exists|start: int| #[trigger] starts_at(history, out@, p, from as int, start) by {
                    if history[p as int].0 < from {
                        a_bound_starts_the_slice(history, out@, p, from as int, start);
                    } else {
                        assert(starts_at(history, out@, p, from as int, from as int));
                    }
                }
                assert forall|p: usize| #[trigger] newest(history, p as int, to - 1) implies
                    exists|end: int| #[trigger] ends_at(history, out@, p, to as int, end) by {
                    if to < history[p as int].1 {
                        a_bound_ends_the_slice(history, out@, p, to as int, end);
                    } else {
                        assert(ends_at(history, out@, p, to as int, to as int));
                    }
                }
            }
        }
    }
    out
}
