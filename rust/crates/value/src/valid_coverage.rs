//! Which valid instants of one row its newer versions already define, and what each version therefore shows.

#![allow(unexpected_cfgs)]

use rtdb_value::algebra::cut;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn inside(span: (i64, i64), at: int) -> bool { span.0 <= at < span.1 }

/// Some span holds the instant.
pub open spec fn held(spans: Seq<(i64, i64)>, at: int) -> bool {
    exists|i: int| 0 <= i < spans.len() && #[trigger] inside(spans[i], at)
}

/// Nonempty spans in ascending order, no two of which touch.
pub open spec fn separate(spans: Seq<(i64, i64)>) -> bool {
    &&& forall|i: int| 0 <= i < spans.len() ==> (#[trigger] spans[i]).0 < spans[i].1
    &&& forall|i: int, j: int| 0 <= i < j < spans.len() ==> (#[trigger] spans[i]).1 < (#[trigger] spans[j]).0
}

proof fn ascend(spans: Seq<(i64, i64)>, i: int, j: int)
    requires separate(spans), 0 <= i <= j < spans.len(),
    ensures spans[i].0 <= spans[j].0, spans[i].1 <= spans[j].1,
{
    if i < j { assert(spans[i].1 < spans[j].0); }
}

pub proof fn pushed(spans: Seq<(i64, i64)>, span: (i64, i64))
    ensures forall|at: int| #[trigger] held(spans.push(span), at) == (held(spans, at) || inside(span, at)),
{
    let all = spans.push(span);
    assert forall|at: int| #[trigger] held(all, at) == (held(spans, at) || inside(span, at)) by {
        if held(spans, at) {
            let i = choose|i: int| 0 <= i < spans.len() && #[trigger] inside(spans[i], at);
            assert(all[i] == spans[i]);
            assert(inside(all[i], at));
        }
        if inside(span, at) {
            assert(all[spans.len() as int] == span);
            assert(inside(all[spans.len() as int], at));
        }
        if held(all, at) {
            let i = choose|i: int| 0 <= i < all.len() && #[trigger] inside(all[i], at);
            if i < spans.len() {
                assert(all[i] == spans[i]);
                assert(inside(spans[i], at));
            }
        }
    }
}

/// Between a span that ended by `from` and the next one, no instant is held. The next one is held whole.
proof fn gap(spans: Seq<(i64, i64)>, next: int, from: int, at: int)
    requires
        separate(spans),
        0 <= next <= spans.len(),
        forall|i: int| 0 <= i < next ==> (#[trigger] spans[i]).1 <= from,
        from <= at,
    ensures
        next == spans.len() || at < spans[next].0 ==> !held(spans, at),
        next < spans.len() && inside(spans[next], at) ==> held(spans, at),
{
    if (next == spans.len() || at < spans[next].0) && held(spans, at) {
        let i = choose|i: int| 0 <= i < spans.len() && #[trigger] inside(spans[i], at);
        if i < next { assert(spans[i].1 <= from); } else { ascend(spans, next, i); }
    }
}

impl ValidCoverage {
    pub closed spec fn wf(self) -> bool { separate(self.runs@) }

    /// A version taken so far defines the instant.
    pub closed spec fn defines(self, at: int) -> bool { held(self.runs@, at) }

    pub closed spec fn run_count(self) -> nat { self.runs@.len() }

    /// The runs from `place.0` up to `place.1` are those that `[lo, hi)` meets or touches.
    pub closed spec fn joins_at(self, lo: i64, hi: i64, place: (usize, usize)) -> bool {
        &&& place.0 <= place.1 <= self.runs@.len()
        &&& forall|i: int| 0 <= i < place.0 ==> (#[trigger] self.runs@[i]).1 < lo
        &&& forall|i: int| place.0 <= i < place.1 ==> lo <= (#[trigger] self.runs@[i]).1 && self.runs@[i].0 <= hi
        &&& forall|i: int| place.1 <= i < self.runs@.len() ==> hi < (#[trigger] self.runs@[i]).0
    }
}

}

/// The span of two that meet or touch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires left.0 <= left.1, right.0 <= right.1, left.0 <= right.1, right.0 <= left.1,
    ensures
        out.0 == if left.0 < right.0 { left.0 } else { right.0 },
        out.1 == if left.1 > right.1 { left.1 } else { right.1 },
        forall|at: int| #[trigger] inside(out, at) == (inside(left, at) || inside(right, at)),
))]
pub fn join_connected(left: (i64, i64), right: (i64, i64)) -> (i64, i64) {
    (left.0.min(right.0), left.1.max(right.1))
}

/// Takes the runs from `start` up to `end` out.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires start <= end <= old(runs)@.len(),
    ensures final(runs)@ == old(runs)@.subrange(0, start as int) + old(runs)@.subrange(end as int, old(runs)@.len() as int),
))]
fn take_out(runs: &mut Vec<(i64, i64)>, start: usize, end: usize) {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost before = runs@; }
    let gap = end - start;
    let kept = runs.len() - gap;
    let mut i = start;
    if gap > 0 {
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                runs@.len() == before.len(), before.len() <= usize::MAX, gap == end - start, 0 < gap, end <= before.len(), kept == before.len() - gap,
                start <= i <= kept,
                forall|k: int| 0 <= k < i ==> #[trigger] runs@[k] == before[if k < start { k } else { k + gap }],
                forall|k: int| i <= k < before.len() ==> #[trigger] runs@[k] == before[k],
            decreases kept - i,
        ))]
        while i < kept {
            runs[i] = runs[i + gap];
            i += 1;
        }
        runs.truncate(kept);
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(runs@ =~= before.subrange(0, start as int) + before.subrange(end as int, before.len() as int)); }
}

/// Maximal disjoint half-open runs defined by newer versions of one row.
/// Adjacent runs coalesce, including runs contributed by invisible edits.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ValidCoverage {
    runs: Vec<(i64, i64)>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ValidCoverage {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.wf(), forall|at: int| !#[trigger] out.defines(at),
    ))]
    pub fn new() -> Self { Self { runs: Vec::new() } }

    /// Forgets every version. The room for the runs stays.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures final(self).wf(), final(self).run_count() == 0, forall|at: int| !#[trigger] final(self).defines(at),
    ))]
    pub fn clear(&mut self) { self.runs.clear(); }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.run_count()))]
    pub fn count(&self) -> usize { self.runs.len() }

    /// Moves the runs into `room`, whose own content is dropped.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).wf(),
        ensures
            final(self).wf(), final(self).run_count() == old(self).run_count(),
            forall|at: int| #[trigger] final(self).defines(at) == old(self).defines(at),
            forall|lo: i64, hi: i64, place: (usize, usize)|
                #[trigger] final(self).joins_at(lo, hi, place) == old(self).joins_at(lo, hi, place),
    ))]
    pub fn move_into(&mut self, room: Vec<(i64, i64)>) {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = self.runs@; }
        let mut runs = room;
        runs.clear();
        runs.append(&mut self.runs);
        self.runs = runs;
        #[cfg(verus_keep_ghost)]
        proof! { assert(self.runs@ =~= before); }
    }

    /// How many runs start at or before `at`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(),
        ensures
            out <= self.runs@.len(),
            forall|i: int| 0 <= i < out ==> (#[trigger] self.runs@[i]).0 <= at,
            forall|i: int| out <= i < self.runs@.len() ==> (#[trigger] self.runs@[i]).0 > at,
    ))]
    fn begun(&self, at: i64) -> usize {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int, j: int| 0 <= i < j < self.runs@.len()
                implies (#[trigger] self.runs@[i]).0 <= (#[trigger] self.runs@[j]).0 by { ascend(self.runs@, i, j); }
        }
        let test = {
            #[cfg_attr(verus_keep_ghost, verus_spec(held => ensures held == (run.0 <= at)))]
            |run: &(i64, i64)| -> bool { run.0 <= at }
        };
        #[cfg(verus_keep_ghost)]
        proof_with! { Ghost(|run: (i64, i64)| run.0 <= at) }
        let begun = cut::partition_point(self.runs.as_slice(), test);
        begun
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(),
        ensures out == (forall|at: int| lo <= at < hi ==> #[trigger] self.defines(at)),
    ))]
    pub fn covers(&self, lo: i64, hi: i64) -> bool {
        if lo >= hi { return true; }
        let begun = self.begun(lo);
        if begun == 0 {
            #[cfg(verus_keep_ghost)]
            proof! { gap(self.runs@, 0, lo as int, lo as int); assert(!self.defines(lo as int)); }
            return false;
        }
        let end = self.runs[begun - 1].1;
        #[cfg(verus_keep_ghost)]
        proof! {
            if hi <= end {
                assert forall|at: int| lo <= at < hi implies #[trigger] self.defines(at) by {
                    assert(inside(self.runs@[begun - 1], at));
                }
            } else {
                let at = if lo < end { end as int } else { lo as int };
                assert forall|i: int| 0 <= i < begun implies (#[trigger] self.runs@[i]).1 <= at by {
                    ascend(self.runs@, i, begun - 1);
                }
                if begun < self.runs@.len() { assert(self.runs@[begun - 1].1 < self.runs@[begun as int].0); }
                gap(self.runs@, begun as int, at, at);
                assert(!self.defines(at));
            }
        }
        hi <= end
    }

    /// The first part of `[lo, hi)` that no version taken so far defines.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(),
        ensures match out {
            Some((from, to)) => {
                &&& lo <= from < to <= hi
                &&& forall|at: int| lo <= at < from ==> #[trigger] self.defines(at)
                &&& forall|at: int| from <= at < to ==> !#[trigger] self.defines(at)
                &&& to < hi ==> self.defines(to as int)
            },
            None => forall|at: int| lo <= at < hi ==> #[trigger] self.defines(at),
        },
    ))]
    pub fn first_uncovered(&self, lo: i64, hi: i64) -> Option<(i64, i64)> {
        if lo >= hi { return None; }
        let next = self.begun(lo);
        let mut from = lo;
        if next > 0 && self.runs[next - 1].1 > lo { from = self.runs[next - 1].1; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| 0 <= i < next implies (#[trigger] self.runs@[i]).1 <= from by {
                ascend(self.runs@, i, next - 1);
            }
            assert forall|at: int| lo <= at < from implies #[trigger] self.defines(at) by {
                assert(inside(self.runs@[next - 1], at));
            }
        }
        if from >= hi { return None; }
        let mut to = hi;
        if next < self.runs.len() && self.runs[next].0 < hi { to = self.runs[next].0; }
        #[cfg(verus_keep_ghost)]
        proof! {
            if next < self.runs@.len() && next > 0 { assert(self.runs@[next - 1].1 < self.runs@[next as int].0); }
            assert forall|at: int| from <= at < to implies !#[trigger] self.defines(at) by {
                gap(self.runs@, next as int, from as int, at);
            }
            if to < hi { assert(inside(self.runs@[next as int], to as int)); }
        }
        Some((from, to))
    }

    /// The parts of `[lo, hi)` no version taken so far defines: what the next older version still shows.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(),
        ensures
            separate(out@),
            forall|at: int| #[trigger] held(out@, at) == (lo <= at < hi && !self.defines(at)),
    ))]
    pub fn uncovered(&self, lo: i64, hi: i64) -> Vec<(i64, i64)> {
        let mut parts: Vec<(i64, i64)> = Vec::new();
        if lo >= hi { return parts; }
        let mut next = self.begun(lo);
        let mut from = lo;
        if next != 0 && self.runs[next - 1].1 > from { from = self.runs[next - 1].1; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| 0 <= i < next implies (#[trigger] self.runs@[i]).1 <= from by {
                ascend(self.runs@, i, next - 1);
            }
            assert forall|i: int| next <= i < self.runs@.len() implies from < (#[trigger] self.runs@[i]).0 by {
                if next > 0 { assert(self.runs@[next - 1].1 < self.runs@[i].0); }
            }
            assert forall|at: int| lo <= at < from implies held(self.runs@, at) by {
                assert(inside(self.runs@[next - 1], at));
            }
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.wf(),
                lo < hi,
                lo <= from,
                next <= self.runs@.len(),
                separate(parts@),
                forall|i: int| 0 <= i < parts@.len() ==> (#[trigger] parts@[i]).1 < from && parts@[i].1 < hi,
                forall|i: int| 0 <= i < next ==> (#[trigger] self.runs@[i]).1 <= from,
                forall|i: int| next <= i < self.runs@.len() ==> from < (#[trigger] self.runs@[i]).0,
                forall|at: int| #[trigger] held(parts@, at) ==> lo <= at < from,
                forall|at: int| lo <= at < from ==> #[trigger] held(parts@, at) == !held(self.runs@, at),
            decreases self.runs@.len() - next,
        ))]
        while next < self.runs.len() && self.runs[next].0 < hi {
            let (start, end) = self.runs[next];
            #[cfg(verus_keep_ghost)]
            proof! {
                pushed(parts@, (from, start));
                assert forall|at: int| from <= at < end implies held(self.runs@, at) == (start <= at) by {
                    gap(self.runs@, next as int, from as int, at);
                    if start <= at { assert(inside(self.runs@[next as int], at)); }
                }
            }
            parts.push((from, start));
            from = end;
            next += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            pushed(parts@, (from, hi));
            assert forall|at: int| from <= at < hi implies !held(self.runs@, at) by {
                gap(self.runs@, next as int, from as int, at);
            }
        }
        if from < hi { parts.push((from, hi)); }
        parts
    }

    /// Takes the next older version, which defines `[lo, hi)`.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).wf(),
        ensures
            final(self).wf(),
            forall|at: int| #[trigger] final(self).defines(at) == (old(self).defines(at) || lo <= at < hi),
    ))]
    pub fn cover(&mut self, lo: i64, hi: i64) {
        if lo >= hi { return; }
        let place = self.joins(lo, hi);
        self.cover_at(lo, hi, place);
    }

    /// The runs that `[lo, hi)` meets or touches: from the first number up to the second.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(), lo < hi,
        ensures self.joins_at(lo, hi, out), out.0 <= out.1 <= self.run_count(),
    ))]
    pub fn joins(&self, lo: i64, hi: i64) -> (usize, usize) {
        let begun = self.begun(lo);
        let mut first = begun;
        if begun > 0 && self.runs[begun - 1].1 >= lo { first = begun - 1; }
        let after = self.begun(hi);
        #[cfg(verus_keep_ghost)]
        proof! {
            let runs = self.runs@;
            if after < begun { assert(runs[after as int].0 <= lo); }
            assert forall|i: int| 0 <= i < first implies (#[trigger] runs[i]).1 < lo by {
                if first < begun { assert(runs[i].1 < runs[first as int].0); } else { ascend(runs, i, begun - 1); }
            }
            assert forall|i: int| first <= i < after implies lo <= (#[trigger] runs[i]).1 && runs[i].0 <= hi by {
                if i >= begun { assert(lo < runs[i].0 && runs[i].0 < runs[i].1); }
            }
        }
        (first, after)
    }

    /// Takes the next older version, which defines `[lo, hi)`, where [`Self::joins`] placed it. It needs room for one run more
    /// than stay, and takes no other.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).wf(), lo < hi, old(self).joins_at(lo, hi, place),
        ensures
            final(self).wf(),
            final(self).run_count() == old(self).run_count() - (place.1 - place.0) + 1,
            forall|at: int| #[trigger] final(self).defines(at) == (old(self).defines(at) || lo <= at < hi),
    ))]
    pub fn cover_at(&mut self, lo: i64, hi: i64, place: (usize, usize)) {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = self.runs@; }
        let (first, after) = place;
        let mut span = (lo, hi);
        if first < after {
            #[cfg(verus_keep_ghost)]
            proof! {
                ascend(before, first as int, after - 1);
                assert(before[first as int].0 <= hi && lo <= before[after - 1].1);
            }
            span = join_connected(span, (self.runs[first].0, self.runs[after - 1].1));
            self.runs[first] = span;
            take_out(&mut self.runs, first + 1, after);
        } else {
            self.runs.insert(first, span);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let joined = self.runs@;
            assert(joined =~= before.subrange(0, first as int).push(span) + before.subrange(after as int, before.len() as int));
            assert forall|i: int| first < i < after implies lo < (#[trigger] before[i]).0 by {
                assert(before[first as int].1 < before[i].0);
            }
            join(before, joined, (lo, hi), span, first as int, after as int);
            assert forall|at: int| #[trigger] self.defines(at) == (held(before, at) || lo <= at < hi) by {
                assert(inside((lo, hi), at) == (lo <= at < hi));
            }
        }
    }
}

#[cfg(verus_keep_ghost)]
verus! {

/// Replacing the runs from `first` to `after` by one that spans them and `own` adds exactly `own`.
#[verifier::rlimit(30)]
proof fn join(before: Seq<(i64, i64)>, joined: Seq<(i64, i64)>, own: (i64, i64), wide: (i64, i64), first: int, after: int)
    requires
        separate(before),
        own.0 < own.1,
        0 <= first <= after <= before.len(),
        joined == before.subrange(0, first).push(wide) + before.subrange(after, before.len() as int),
        forall|i: int| 0 <= i < first ==> (#[trigger] before[i]).1 < own.0,
        forall|i: int| first <= i < after ==> own.0 <= (#[trigger] before[i]).1 && before[i].0 <= own.1,
        forall|i: int| after <= i < before.len() ==> own.1 < (#[trigger] before[i]).0,
        first == after ==> wide == own,
        first < after ==> wide.0 == (if before[first].0 < own.0 { before[first].0 } else { own.0 })
            && wide.1 == (if before[after - 1].1 > own.1 { before[after - 1].1 } else { own.1 })
            && (first + 1 < after ==> own.0 <= before[first].1 && before[after - 1].0 <= own.1)
            && forall|i: int| first < i < after ==> own.0 < (#[trigger] before[i]).0,
    ensures
        separate(joined),
        forall|at: int| #[trigger] held(joined, at) == (held(before, at) || inside(own, at)),
{
    let shift = after - first - 1;
    assert(joined.len() == before.len() - shift);
    assert forall|i: int| 0 <= i < joined.len() implies
        #[trigger] joined[i] == (if i < first { before[i] } else if i == first { wide } else { before[i + shift] }) by {}
    assert forall|i: int, j: int| 0 <= i < j < joined.len() implies (#[trigger] joined[i]).1 < (#[trigger] joined[j]).0 by {
        if i < first && j == first {
            if first < after { assert(before[i].1 < before[first].0); }
        } else if i == first {
            let k = j + shift;
            assert(after <= k < before.len());
            if first < after { assert(before[after - 1].1 < before[k].0); }
        } else {
            let (p, q) = (if i < first { i } else { i + shift }, if j < first { j } else { j + shift });
            assert(before[p].1 < before[q].0);
        }
    }
    assert forall|at: int| #[trigger] held(joined, at) == (held(before, at) || inside(own, at)) by {
        if inside(own, at) { assert(inside(joined[first], at)); }
        if held(before, at) {
            let i = choose|i: int| 0 <= i < before.len() && #[trigger] inside(before[i], at);
            if i < first { assert(inside(joined[i], at)); }
            else if i < after {
                ascend(before, first, i);
                ascend(before, i, after - 1);
                assert(inside(joined[first], at));
            } else { assert(inside(joined[i - shift], at)); }
        }
        if held(joined, at) {
            let i = choose|i: int| 0 <= i < joined.len() && #[trigger] inside(joined[i], at);
            if i < first { assert(inside(before[i], at)); }
            else if i > first { assert(inside(before[i + shift], at)); }
            else if !inside(own, at) {
                if at < own.0 { assert(inside(before[first], at)); } else { assert(inside(before[after - 1], at)); }
            }
        }
    }
}

}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn valid_coverage_keeps_gaps_until_the_bridging_edit() {
        let mut coverage = ValidCoverage::new();
        for i in (0..1024).rev() { coverage.cover(2 * i, 2 * i + 1); }
        assert_eq!(coverage.uncovered(2042, 2048), [(2043, 2044), (2045, 2046), (2047, 2048)]);
        coverage.cover(1, 2046);
        assert_eq!(coverage.runs.len(), 1);
        assert!(!coverage.covers(0, 2048));
        coverage.cover(2047, i64::MAX);
        coverage.cover(i64::MIN, 0);
        assert!(coverage.covers(i64::MIN, i64::MAX));
        assert!(coverage.uncovered(-1, 1).is_empty());
    }

    #[test]
    fn valid_coverage_answers_as_the_set_of_instants_it_took() {
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = |bound: u64| { seed ^= seed << 13; seed ^= seed >> 7; seed ^= seed << 17; (seed % bound) as i64 };
        for _ in 0..2_000 {
            let mut coverage = ValidCoverage::new();
            let mut taken = std::collections::BTreeSet::new();
            for _ in 0..8 {
                let lo = next(24);
                let hi = lo + next(6);
                let parts = coverage.uncovered(lo, hi);
                let shown: Vec<_> = parts.iter().flat_map(|&(from, to)| from..to).collect();
                assert_eq!(shown, (lo..hi).filter(|at| !taken.contains(at)).collect::<Vec<_>>());
                assert_eq!(coverage.covers(lo, hi), (lo..hi).all(|at| taken.contains(&at)));
                let mut walked = Vec::new();
                let mut from = lo;
                while let Some(part) = coverage.first_uncovered(from, hi) { walked.push(part); from = part.1; }
                assert_eq!(walked, parts);
                coverage.cover(lo, hi);
                taken.extend(lo..hi);
                assert!(coverage.runs.windows(2).all(|pair| pair[0].1 < pair[1].0));
            }
        }
    }
}
