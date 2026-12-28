//! The versions at which erases took a sample of one table of instant series.
//!
//! No event tells of an erased sample, so a page asks here whether an erase lies in its window, and ends the feed of a reader
//! who may hold the sample. Each erase has a mark until the floor of the feed passes it. The record is part of a root, so it
//! holds at most [`MAX_ERASE_SPANS`] spans. The two oldest are joined where one more would go above that. A joined span also
//! covers the versions between its marks, so a page there can end without an erase, and no page misses one.
//!
//! `verification/verus/feed_end` mounts this file.

#![allow(unexpected_cfgs, clippy::len_zero, clippy::vec_init_then_push)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
use super::delivery::is_within;

/// The most spans that a table keeps.
pub const MAX_ERASE_SPANS: usize = 64;

/// One mark, or a joined run of them. An erase lies at `first` or was cut off below it by a floor, and all lie at or below `last`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct EraseSpan {
    pub first: u64,
    pub last: u64,
}

/// The marks of one table, the oldest first. At least one.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct EraseMarks {
    spans: Vec<EraseSpan>,
}

#[cfg(verus_keep_ghost)]
verus! {
/// One of the spans holds the version `at`.
pub open spec fn spanned(spans: Seq<EraseSpan>, at: int) -> bool {
    exists|i: int| 0 <= i < spans.len() && (#[trigger] spans[i]).first <= at <= spans[i].last
}

/// The spans rise and are apart.
pub open spec fn ordered(spans: Seq<EraseSpan>) -> bool {
    &&& forall|i: int| 0 <= i < spans.len() ==> (#[trigger] spans[i]).first <= spans[i].last
    &&& forall|i: int, j: int| 0 <= i < j < spans.len() ==> (#[trigger] spans[i]).last < (#[trigger] spans[j]).first
}

impl EraseMarks {
    pub closed spec fn list(self) -> Seq<EraseSpan> { self.spans@ }

    pub open spec fn sound(self) -> bool { 0 < self.list().len() <= MAX_ERASE_SPANS && ordered(self.list()) }

    pub open spec fn covers(self, at: int) -> bool { spanned(self.list(), at) }
}

/// One span more covers its own versions more.
pub proof fn spanned_by_one_more(spans: Seq<EraseSpan>, span: EraseSpan, at: int)
    ensures spanned(spans.push(span), at) <==> spanned(spans, at) || span.first <= at <= span.last,
{
    let more = spans.push(span);
    if spanned(spans, at) {
        let i = choose|i: int| 0 <= i < spans.len() && (#[trigger] spans[i]).first <= at <= spans[i].last;
        assert(more[i] == spans[i]);
    }
    if span.first <= at <= span.last { assert(more[spans.len() as int] == span); }
    if spanned(more, at) {
        let i = choose|i: int| 0 <= i < more.len() && (#[trigger] more[i]).first <= at <= more[i].last;
        if i < spans.len() { assert(spans[i] == more[i]); } else { assert(more[i] == span); }
    }
}

} // verus!

/// The spans with the two oldest joined.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires spans@.len() >= 2, ordered(spans@),
    ensures
        out@.len() == spans@.len() - 1,
        ordered(out@),
        forall|at: int| #[trigger] spanned(spans@, at) ==> spanned(out@, at),
))]
fn joined_oldest(spans: Vec<EraseSpan>) -> Vec<EraseSpan> {
    let mut out = Vec::new();
    out.push(EraseSpan { first: spans[0].first, last: spans[1].last });
    let mut next: usize = 2;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            2 <= next <= spans@.len(),
            out@.len() == next - 1,
            out@[0] == (EraseSpan { first: spans@[0].first, last: spans@[1].last }),
            forall|i: int| 1 <= i < out@.len() ==> #[trigger] out@[i] == spans@[i + 1],
        decreases spans@.len() - next,
    ))]
    while next < spans.len() {
        out.push(spans[next]);
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(spans@[0].last < spans@[1].first);
        assert forall|i: int| 0 <= i < out@.len() implies (#[trigger] out@[i]).first <= out@[i].last by {
            if i > 0 { assert(out@[i] == spans@[i + 1]); }
        }
        assert forall|i: int, j: int| 0 <= i < j < out@.len() implies (#[trigger] out@[i]).last < (#[trigger] out@[j]).first by {
            assert(out@[j] == spans@[j + 1]);
            if i == 0 { assert(spans@[1].last < spans@[j + 1].first); } else { assert(out@[i] == spans@[i + 1]); }
        }
        assert forall|at: int| #[trigger] spanned(spans@, at) implies spanned(out@, at) by {
            let i = choose|i: int| 0 <= i < spans@.len() && (#[trigger] spans@[i]).first <= at <= spans@[i].last;
            if i < 2 {
                assert(out@[0].first <= at <= out@[0].last);
            } else {
                assert(out@[i - 1] == spans@[i]);
            }
        }
    }
    out
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl EraseMarks {
    /// The mark of the first erase.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.sound(), out.covers(at as int)))]
    pub fn of(at: u64) -> Self {
        let mut spans = Vec::new();
        spans.push(EraseSpan { first: at, last: at });
        #[cfg(verus_keep_ghost)]
        proof! { assert(spans@[0].first <= at <= spans@[0].last); }
        Self { spans }
    }

    /// The marks as a record states them, or none where they break the order or the maximum.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out matches Some(marks) ==> marks.sound() && marks.list() == spans@))]
    pub fn read(spans: Vec<EraseSpan>) -> Option<Self> {
        if spans.len() == 0 || spans.len() > MAX_ERASE_SPANS { return None; }
        let mut next: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                next <= spans@.len(),
                forall|i: int| 0 <= i < next ==> (#[trigger] spans@[i]).first <= spans@[i].last,
                forall|i: int, j: int| 0 <= i < j < next ==> (#[trigger] spans@[i]).last < (#[trigger] spans@[j]).first,
            decreases spans@.len() - next,
        ))]
        while next < spans.len() {
            if spans[next].first > spans[next].last { return None; }
            if next > 0 && spans[next - 1].last >= spans[next].first { return None; }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|i: int| 0 <= i < next implies (#[trigger] spans@[i]).last < spans@[next as int].first by {
                    if i < next - 1 { assert(spans@[i].last < spans@[next - 1].first); }
                }
            }
            next += 1;
        }
        Some(Self { spans })
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.list()))]
    pub fn spans(&self) -> &[EraseSpan] { self.spans.as_slice() }

    /// The newest erase.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.sound(),
        ensures self.covers(out as int), forall|at: int| #[trigger] self.covers(at) ==> at <= out,
    ))]
    pub fn newest(&self) -> u64 {
        let end = self.spans.len() - 1;
        let newest = self.spans[end].last;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.list()[end as int].first <= newest <= self.list()[end as int].last);
            assert forall|at: int| #[trigger] self.covers(at) implies at <= newest by {
                let i = choose|i: int| 0 <= i < self.list().len() && (#[trigger] self.list()[i]).first <= at <= self.list()[i].last;
                if i < end { assert(self.list()[i].last < self.list()[end as int].first); }
            }
        }
        newest
    }

    /// The marks with one for the erase at `at`. None of the others is lost.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.sound(),
        ensures out.sound(), out.covers(at as int), forall|held: int| #[trigger] self.covers(held) ==> out.covers(held),
    ))]
    pub fn recorded(&self, at: u64) -> Self {
        let held = &self.spans;
        let mut spans = Vec::new();
        let mut next: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                next <= held@.len(),
                spans@.len() == next,
                forall|i: int| 0 <= i < next ==> #[trigger] spans@[i] == held@[i],
                forall|i: int| 0 <= i < next ==> (#[trigger] held@[i]).last < at,
            decreases held@.len() - next,
        ))]
        while next < held.len() && held[next].last < at {
            spans.push(held[next]);
            next += 1;
        }
        // An erase comes after every one that is marked. Where one did not, it is joined with all that follow it.
        let mut joined = EraseSpan { first: at, last: at };
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                spans@.len() <= next <= held@.len(),
                ordered(held@),
                forall|i: int| 0 <= i < spans@.len() ==> #[trigger] spans@[i] == held@[i],
                forall|i: int| 0 <= i < spans@.len() ==> (#[trigger] held@[i]).last < joined.first,
                joined.first <= at <= joined.last,
                forall|i: int| spans@.len() <= i < next ==>
                    joined.first <= (#[trigger] held@[i]).first && held@[i].last <= joined.last,
            decreases held@.len() - next,
        ))]
        while next < held.len() {
            let span = held[next];
            if span.first < joined.first { joined.first = span.first; }
            if joined.last < span.last { joined.last = span.last; }
            next += 1;
        }
        spans.push(joined);
        #[cfg(verus_keep_ghost)]
        proof! {
            let kept = spans@.len() - 1;
            assert(spans@[kept] == joined);
            assert forall|i: int| 0 <= i < spans@.len() implies (#[trigger] spans@[i]).first <= spans@[i].last by {
                if i < kept { assert(spans@[i] == held@[i]); }
            }
            assert forall|i: int, j: int| 0 <= i < j < spans@.len() implies
                (#[trigger] spans@[i]).last < (#[trigger] spans@[j]).first by {
                assert(spans@[i] == held@[i]);
                if j < kept { assert(spans@[j] == held@[j]); }
            }
            assert(spanned(spans@, at as int));
            assert forall|v: int| #[trigger] self.covers(v) implies spanned(spans@, v) by {
                let i = choose|i: int| 0 <= i < held@.len() && (#[trigger] held@[i]).first <= v <= held@[i].last;
                if i < kept { assert(spans@[i] == held@[i]); } else { assert(spans@[kept].first <= v <= spans@[kept].last); }
            }
        }
        if spans.len() > MAX_ERASE_SPANS { spans = joined_oldest(spans); }
        Self { spans }
    }

    /// The marks from `from` through `to`, or none where no span reaches there: what is left at a floor, or in a fork.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.sound(),
        ensures
            out is None ==> forall|at: int| from <= at <= to ==> !#[trigger] self.covers(at),
            out matches Some(kept) ==> kept.sound()
                && forall|at: int| #[trigger] kept.covers(at) <==> from <= at <= to && self.covers(at),
    ))]
    pub fn kept(&self, from: u64, to: u64) -> Option<Self> {
        let held = &self.spans;
        let mut spans = Vec::new();
        let mut next: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                next <= held@.len(),
                ordered(held@),
                spans@.len() <= next,
                ordered(spans@),
                forall|i: int, m: int| 0 <= i < spans@.len() && next <= m < held@.len() ==>
                    (#[trigger] spans@[i]).last < (#[trigger] held@[m]).first,
                forall|at: int| #[trigger] spanned(spans@, at) <==> from <= at <= to && spanned(held@.take(next as int), at),
            decreases held@.len() - next,
        ))]
        while next < held.len() {
            let span = held[next];
            let first = if span.first < from { from } else { span.first };
            let last = if to < span.last { to } else { span.last };
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(held@.take(next + 1) =~= held@.take(next as int).push(span));
                assert forall|at: int| #[trigger] spanned(held@.take(next + 1), at)
                    <==> spanned(held@.take(next as int), at) || span.first <= at <= span.last by {
                    spanned_by_one_more(held@.take(next as int), span, at);
                }
                assert forall|at: int| #[trigger] spanned(spans@.push(EraseSpan { first, last }), at)
                    <==> spanned(spans@, at) || first <= at <= last by {
                    spanned_by_one_more(spans@, EraseSpan { first, last }, at);
                }
            }
            if first <= last { spans.push(EraseSpan { first, last }); }
            next += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(held@.take(next as int) =~= self.list()); }
        if spans.len() == 0 {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|at: int| from <= at <= to implies !#[trigger] self.covers(at) by { assert(!spanned(spans@, at)); }
            }
            return None;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|at: int| #[trigger] spanned(spans@, at) <==> from <= at <= to && self.covers(at) by {}
        }
        Some(Self { spans })
    }

    /// The end of the newest span with a version of a page's window, or none where no span has one. `inside`: the
    /// page reads the rest of the commit at its cursor. The erase can lie above `through` where spans were joined.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.sound(),
        ensures
            forall|at: u64| #[trigger] is_within(at, after, through, inside) && self.covers(at as int) ==>
                (out matches Some(newest) && at <= newest),
            out matches Some(newest) ==> self.covers(newest as int),
            out is Some ==> exists|at: u64| #[trigger] is_within(at, after, through, inside) && self.covers(at as int),
    ))]
    pub fn newest_within(&self, after: u64, inside: bool, through: u64) -> Option<u64> {
        let held = &self.spans;
        let mut found: Option<u64> = None;
        let mut next: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                next <= held@.len(),
                ordered(held@),
                forall|at: u64| #[trigger] is_within(at, after, through, inside) && spanned(held@.take(next as int), at as int) ==>
                    (found matches Some(newest) && at <= newest),
                found matches Some(newest) ==> spanned(held@, newest as int)
                    && forall|m: int| next <= m < held@.len() ==> newest < (#[trigger] held@[m]).first,
                found is Some ==>
                    exists|at: u64| #[trigger] is_within(at, after, through, inside) && spanned(held@, at as int),
            decreases held@.len() - next,
        ))]
        while next < held.len() {
            let span = held[next];
            let reaches = if inside { after <= span.last && after <= through } else { after < span.last && after < through };
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(held@.take(next + 1) =~= held@.take(next as int).push(span));
                assert forall|at: int| #[trigger] spanned(held@.take(next + 1), at)
                    <==> spanned(held@.take(next as int), at) || span.first <= at <= span.last by {
                    spanned_by_one_more(held@.take(next as int), span, at);
                }
                assert(held@[next as int].first <= span.last <= held@[next as int].last);
                if reaches && span.first <= through {
                    let at = if span.first > after { span.first } else if inside { after } else { (after + 1) as u64 };
                    assert(held@[next as int].first <= at <= held@[next as int].last);
                    assert(is_within(at, after, through, inside));
                }
            }
            if reaches && span.first <= through { found = Some(span.last); }
            next += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(held@.take(next as int) =~= self.list()); }
        found
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    /// (Unrun.) Every erase stays covered, whatever is joined, and a window without one is told of only where a join covers it.
    #[test]
    fn no_join_hides_an_erase() {
        let versions = |count: u64| (1..=count).map(|n| n * 10).collect::<Vec<_>>();
        for count in [1, 2, MAX_ERASE_SPANS as u64, MAX_ERASE_SPANS as u64 + 9] {
            let marks = versions(count).into_iter().skip(1).fold(EraseMarks::of(10), |marks, at| marks.recorded(at));
            assert_eq!(marks.spans().len() as u64, count.min(MAX_ERASE_SPANS as u64));
            assert_eq!(marks.newest(), count * 10);
            for at in versions(count) { assert!(marks.newest_within(at - 1, false, at).is_some_and(|found| found >= at), "{at} of {count}"); }
            let beside = (count * 10 - 9, count * 10 - 1);
            if count > 1 && count <= MAX_ERASE_SPANS as u64 { assert_eq!(marks.newest_within(beside.0, false, beside.1), None); }
            assert_eq!(EraseMarks::read(marks.spans().to_vec()), Some(marks));
        }
    }

    /// (Unrun.)
    #[test]
    fn a_window_finds_an_older_erase_and_a_floor_takes_only_what_it_passed() {
        let marks = EraseMarks::of(5).recorded(9).recorded(9);
        assert_eq!(marks.spans().len(), 2);
        // (the cursor, whether the page is inside that commit, its end, the erase)
        for (after, inside, through, found) in [
            (1, false, 4, None), (1, false, 5, Some(5)), (4, false, 8, Some(5)), (5, false, 8, None), (5, true, 8, Some(5)),
            (5, false, 9, Some(9)), (1, false, 20, Some(9)), (9, false, 20, None), (9, true, 20, Some(9)),
        ] {
            assert_eq!(marks.newest_within(after, inside, through), found, "{after} {inside} {through}");
        }
        // A joined span ends at an erase. It holds none after a cursor at its end, and one after each cursor below that.
        let joined = EraseMarks::read(vec![EraseSpan { first: 2, last: 6 }]).unwrap();
        assert_eq!((joined.newest_within(6, false, 9), joined.newest_within(5, false, 9)), (None, Some(6)));
        assert_eq!(marks.kept(5, u64::MAX), Some(marks.clone()));
        assert_eq!(marks.kept(6, u64::MAX), Some(EraseMarks::of(9)));
        assert_eq!(marks.kept(0, 8), Some(EraseMarks::of(5)));
        assert_eq!(marks.kept(10, u64::MAX), None);
        let span = |first, last| EraseSpan { first, last };
        assert_eq!(EraseMarks::read(vec![span(2, 6)]).unwrap().kept(4, 5), EraseMarks::read(vec![span(4, 5)]));
        assert_eq!(EraseMarks::read(vec![span(2, 4), span(8, 9)]).unwrap().recorded(3), EraseMarks::read(vec![span(2, 9)]).unwrap());
        for broken in [vec![], vec![span(3, 2)], vec![span(1, 4), span(4, 5)], vec![span(5, 5), span(1, 1)], vec![span(1, 1); 65]] {
            assert_eq!(EraseMarks::read(broken), None);
        }
    }
}
