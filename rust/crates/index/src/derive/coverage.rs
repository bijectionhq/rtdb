//! Which valid instants of one row its newer versions already define, and what each version therefore shows.

#![allow(unexpected_cfgs)]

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

proof fn pushed(spans: Seq<(i64, i64)>, span: (i64, i64))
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
}

}

/// Maximal disjoint half-open runs defined by newer versions of one row.
/// Adjacent runs coalesce, including runs contributed by invisible edits.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Debug))]
pub struct ValidCoverage {
    runs: Vec<(i64, i64)>,
}

impl ValidCoverage {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.wf(), forall|at: int| !#[trigger] out.defines(at),
    ))]
    pub fn new() -> Self { Self { runs: Vec::new() } }

    /// How many runs start at or before `at`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(),
        ensures
            out <= self.runs@.len(),
            forall|i: int| 0 <= i < out ==> (#[trigger] self.runs@[i]).0 <= at,
            forall|i: int| out <= i < self.runs@.len() ==> (#[trigger] self.runs@[i]).0 > at,
    ))]
    fn begun(&self, at: i64) -> usize {
        let mut low = 0;
        let mut high = self.runs.len();
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.wf(),
                low <= high <= self.runs@.len(),
                forall|i: int| 0 <= i < low ==> (#[trigger] self.runs@[i]).0 <= at,
                forall|i: int| high <= i < self.runs@.len() ==> (#[trigger] self.runs@[i]).0 > at,
            decreases high - low,
        ))]
        while low < high {
            let middle = low + (high - low) / 2;
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|i: int| 0 <= i <= middle implies (#[trigger] self.runs@[i]).0 <= self.runs@[middle as int].0 by {
                    ascend(self.runs@, i, middle as int);
                }
                assert forall|i: int| middle <= i < self.runs@.len()
                    implies (#[trigger] self.runs@[i]).0 >= self.runs@[middle as int].0 by {
                    ascend(self.runs@, middle as int, i);
                }
            }
            if self.runs[middle].0 <= at { low = middle + 1; } else { high = middle; }
        }
        low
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
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = self.runs@; }
        let begun = self.begun(lo);
        let mut first = begun;
        if begun != 0 && self.runs[begun - 1].1 >= lo {
            if self.runs[begun - 1].1 >= hi {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|at: int| lo <= at < hi implies #[trigger] self.defines(at) by {
                        assert(inside(self.runs@[begun - 1], at));
                    }
                }
                return;
            }
            first = begun - 1;
        }
        // The runs from `first` to `after` meet or touch the version's own span and join it.
        let after = self.begun(hi);
        #[cfg(verus_keep_ghost)]
        proof! {
            if after < begun { assert(before[after as int].0 <= lo); }
            if first < begun && after == first { assert(before[first as int].0 <= hi); }
        }
        let mut from = lo;
        let mut to = hi;
        if first < after {
            if self.runs[first].0 < from { from = self.runs[first].0; }
            if self.runs[after - 1].1 > to { to = self.runs[after - 1].1; }
        }
        let mut rest: Vec<(i64, i64)> = Vec::new();
        let mut i = after;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.runs@ == before,
                after <= i <= before.len(),
                rest@ == before.subrange(after as int, i as int),
            decreases before.len() - i,
        ))]
        while i < self.runs.len() {
            rest.push(self.runs[i]);
            i += 1;
            #[cfg(verus_keep_ghost)]
            proof! { assert(rest@ =~= before.subrange(after as int, i as int)); }
        }
        self.runs.truncate(first);
        self.runs.push((from, to));
        self.runs.append(&mut rest);
        #[cfg(verus_keep_ghost)]
        proof! {
            let joined = self.runs@;
            assert(joined =~= before.subrange(0, first as int).push((from, to)) + before.subrange(after as int, before.len() as int));
            assert forall|i: int| 0 <= i < first implies (#[trigger] before[i]).1 < lo by {
                if first < begun { assert(before[i].1 < before[first as int].0); } else { ascend(before, i, begun - 1); }
            }
            join(before, joined, (lo, hi), (from, to), first as int, after as int);
        }
    }
}

#[cfg(verus_keep_ghost)]
verus! {

/// Replacing the runs from `first` to `after` by one that spans them and `own` adds exactly `own`.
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
            coverage.cover(lo, hi);
            taken.extend(lo..hi);
            assert!(coverage.runs.windows(2).all(|pair| pair[0].1 < pair[1].0));
        }
    }
}
