#![allow(unexpected_cfgs)]

//! A resident run contains one 32-byte frame digest per physical
//! position. Compute offsets relative to the run, including its append
//! point, without ever constructing a successor of the last LSN.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

struct Run {
    base: u64,
    bytes: Vec<u8>,
}

pub(super) struct Index {
    runs: Vec<Run>,
}

pub(super) enum Backfill {
    Invalid,
    Conflict(u64),
    Continue(u64),
    Done,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Run {
    spec fn end(self) -> int {
        self.base + self.bytes@.len() / 32
    }

    spec fn valid(self) -> bool {
        self.base > 0 && self.bytes@.len() > 0 && self.bytes@.len() % 32 == 0
            && self.end() <= u64::MAX + 1
    }

    spec fn owns(self, p: u64) -> bool {
        self.base <= p < self.end()
    }

    spec fn value(self, p: u64) -> Seq<u8> {
        self.bytes@.subrange((p - self.base) * 32, (p - self.base + 1) * 32)
    }
}

spec fn ordered(runs: Seq<Run>) -> bool {
    &&& forall |i: int| 0 <= i < runs.len() ==> #[trigger] runs[i].valid()
    &&& forall |i: int, j: int| 0 <= i < j < runs.len() ==>
        #[trigger] runs[i].end() <= #[trigger] runs[j].base
}

spec fn owns_at(runs: Seq<Run>, p: u64, i: int) -> bool {
    0 <= i < runs.len() && runs[i].owns(p)
}

spec fn lookup(runs: Seq<Run>, p: u64) -> Option<Seq<u8>> {
    if exists |i: int| owns_at(runs, p, i) {
        Some(runs[choose |i: int| owns_at(runs, p, i)].value(p))
    } else {
        None
    }
}

proof fn found(runs: Seq<Run>, p: u64, i: int)
    requires ordered(runs), owns_at(runs, p, i),
    ensures lookup(runs, p) == Some(runs[i].value(p)),
{
    assert(exists |j: int| owns_at(runs, p, j));
    let j = choose |j: int| owns_at(runs, p, j);
    if j < i {
        assert(runs[j].end() <= runs[i].base);
    } else if i < j {
        assert(runs[i].end() <= runs[j].base);
    }
}

spec fn split(runs: Seq<Run>, p: u64, pivot: int) -> bool {
    0 <= pivot <= runs.len() && forall |i: int| 0 <= i < runs.len() ==>
        (i < pivot) == (#[trigger] runs[i].base <= p)
}

proof fn vacant(runs: Seq<Run>, p: u64, pivot: int)
    requires
        ordered(runs), split(runs, p, pivot),
        pivot > 0 ==> runs[pivot - 1].end() <= p,
    ensures
        lookup(runs, p).is_none(),
        forall |i: int| 0 <= i < pivot ==> #[trigger] runs[i].end() <= p,
{
    assert forall |i: int| 0 <= i < pivot implies #[trigger] runs[i].end() <= p by {
        if i < pivot - 1 {
            assert(runs[i].end() <= runs[pivot - 1].base);
        }
    }
    assert forall |i: int| !owns_at(runs, p, i) by {}
}

proof fn inserted(runs: Seq<Run>, p: u64, pivot: int, r: Run)
    requires
        ordered(runs), split(runs, p, pivot), p > 0,
        pivot > 0 ==> runs[pivot - 1].end() <= p,
        r.base == p, r.bytes@.len() == 32,
    ensures
        lookup(runs, p).is_none(),
        ordered(runs.insert(pivot, r)),
        forall |q: u64| #[trigger] lookup(runs.insert(pivot, r), q) ==
            (if q == p { Some(r.bytes@) } else { lookup(runs, q) }),
{
    vacant(runs, p, pivot);
    let result = runs.insert(pivot, r);
    assert forall |i: int| 0 <= i < result.len() implies #[trigger] result[i].valid() by {
        if i != pivot {
            assert(runs[if i < pivot { i } else { i - 1 }].valid());
        }
    }
    assert forall |i: int, j: int| 0 <= i < j < result.len() implies
        #[trigger] result[i].end() <= #[trigger] result[j].base by {
        if i != pivot && j != pivot {
            let a = if i < pivot { i } else { i - 1 };
            let b = if j < pivot { j } else { j - 1 };
            assert(runs[a].end() <= runs[b].base);
        }
    }
    assert(ordered(result));
    assert forall |q: u64| #[trigger] lookup(result, q) ==
        (if q == p { Some(r.bytes@) } else { lookup(runs, q) }) by {
        if q == p {
            found(result, q, pivot);
            assert(r.value(q) =~= r.bytes@);
        } else if exists |i: int| owns_at(runs, q, i) {
            let i = choose |i: int| owns_at(runs, q, i);
            found(runs, q, i);
            let j = if i < pivot { i } else { i + 1 };
            assert(result[j] == runs[i]);
            found(result, q, j);
        } else {
            assert forall |j: int| !owns_at(result, q, j) by {
                if 0 <= j < result.len() && j != pivot {
                    let i = if j < pivot { j } else { j - 1 };
                    assert(!owns_at(runs, q, i));
                    assert(result[j] == runs[i]);
                }
            }
        }
    }
}

proof fn extended(runs: Seq<Run>, p: u64, pivot: int, r: Run, data: Seq<u8>)
    requires
        ordered(runs), split(runs, p, pivot), pivot > 0,
        runs[pivot - 1].end() == p,
        r.base == runs[pivot - 1].base, data.len() == 32,
        r.bytes@ == runs[pivot - 1].bytes@ + data,
    ensures
        lookup(runs, p).is_none(),
        ordered(runs.update(pivot - 1, r)),
        forall |q: u64| #[trigger] lookup(runs.update(pivot - 1, r), q) ==
            (if q == p { Some(data) } else { lookup(runs, q) }),
{
    vacant(runs, p, pivot);
    let k = pivot - 1;
    let prior = runs[k];
    let result = runs.update(k, r);
    assert(prior.valid());
    assert(r.end() == p + 1);
    assert(r.valid());
    assert forall |i: int| 0 <= i < result.len() implies #[trigger] result[i].valid() by {
        assert(runs[i].valid());
    }
    assert forall |i: int, j: int| 0 <= i < j < result.len() implies
        #[trigger] result[i].end() <= #[trigger] result[j].base by {
        assert(runs[i].end() <= runs[j].base);
    }
    assert(ordered(result));
    assert forall |q: u64| #[trigger] lookup(result, q) ==
        (if q == p { Some(data) } else { lookup(runs, q) }) by {
        if q == p {
            found(result, q, k);
            assert(r.value(q) =~= data);
        } else if exists |i: int| owns_at(runs, q, i) {
            let i = choose |i: int| owns_at(runs, q, i);
            found(runs, q, i);
            found(result, q, i);
            if i == k {
                assert(r.value(q) =~= prior.value(q));
            }
        } else {
            assert forall |i: int| !owns_at(result, q, i) by {
                assert(!owns_at(runs, q, i));
            }
        }
    }
}

spec fn reduced(before: Run, after: Run, floor: u64) -> bool {
    let start = if before.base < floor { floor } else { before.base };
    &&& after.base == start
    &&& before.end() > floor
    &&& after.bytes@ == before.bytes@.skip((start - before.base) * 32)
}

proof fn trimmed(runs: Seq<Run>, kept: Seq<Run>, floor: u64, n: int)
    requires
        ordered(runs), 0 <= n <= runs.len(),
        kept.len() == runs.len() - n,
        forall |i: int| 0 <= i < n ==> #[trigger] runs[i].end() <= floor,
        forall |i: int| 0 <= i < kept.len() ==> #[trigger] reduced(runs[i + n], kept[i], floor),
    ensures
        ordered(kept),
        forall |p: u64| #[trigger] lookup(kept, p) ==
            (if p < floor { None } else { lookup(runs, p) }),
{
    assert forall |i: int| 0 <= i < kept.len() implies
        #[trigger] kept[i].valid() && kept[i].end() == runs[i + n].end() by {
        assert(runs[i + n].valid());
        assert(reduced(runs[i + n], kept[i], floor));
    }
    assert forall |i: int, j: int| 0 <= i < j < kept.len() implies
        #[trigger] kept[i].end() <= #[trigger] kept[j].base by {
        assert(kept[i].valid());
        assert(kept[i].end() == runs[i + n].end());
        assert(reduced(runs[j + n], kept[j], floor));
        assert(runs[i + n].end() <= runs[j + n].base);
    }
    assert(ordered(kept));
    assert forall |p: u64| #[trigger] lookup(kept, p) ==
        (if p < floor { None } else { lookup(runs, p) }) by {
        if p >= floor && exists |j: int| owns_at(runs, p, j) {
            let j = choose |j: int| owns_at(runs, p, j);
            let i = j - n;
            assert(reduced(runs[i + n], kept[i], floor));
            found(runs, p, j);
            found(kept, p, i);
            assert(kept[i].value(p) =~= runs[j].value(p));
        } else {
            assert forall |i: int| !owns_at(kept, p, i) by {
                if 0 <= i < kept.len() {
                    assert(reduced(runs[i + n], kept[i], floor));
                    if p >= floor { assert(!owns_at(runs, p, i + n)); }
                }
            }
        }
    }
}

spec fn cursor(runs: Seq<Run>, i: int, p: u64) -> bool {
    &&& 0 <= i <= runs.len()
    &&& forall |j: int| 0 <= j < i ==> #[trigger] runs[j].end() <= p
    &&& forall |j: int| i < j < runs.len() ==> #[trigger] runs[j].base > p
}

proof fn missing(runs: Seq<Run>, i: int, p: u64)
    requires cursor(runs, i, p), !owns_at(runs, p, i),
    ensures lookup(runs, p).is_none(),
{
    assert forall |j: int| !owns_at(runs, p, j) by {}
}

spec fn exact(runs: Seq<Run>, first: u64, until: int, data: Seq<u8>) -> bool {
    &&& data.len() == (until - first) * 32
    &&& forall |p: u64| first <= p < until ==> #[trigger] lookup(runs, p) ==
        Some(data.subrange((p - first) * 32, (p - first + 1) * 32))
}

proof fn copied(
    runs: Seq<Run>, i: int, first: u64, start: u64, last: u64, prior: Seq<u8>, part: Seq<u8>,
)
    requires
        ordered(runs), first <= start <= last, exact(runs, first, start as int, prior),
        owns_at(runs, start, i), owns_at(runs, last, i),
        part == runs[i].bytes@.subrange((start - runs[i].base) * 32, (last - runs[i].base + 1) * 32),
    ensures exact(runs, first, last + 1, prior + part),
{
    let data = prior + part;
    assert(runs[i].valid());
    assert forall |p: u64| first <= p <= last implies #[trigger] lookup(runs, p) ==
        Some(data.subrange((p - first) * 32, (p - first + 1) * 32)) by {
        let k = (p - first) * 32;
        if p < start {
            assert(data.subrange(k, k + 32) =~= prior.subrange(k, k + 32));
        } else {
            found(runs, p, i);
            assert(data.subrange(k, k + 32) =~= runs[i].value(p));
        }
    }
}

impl Index {
    pub(super) closed spec fn valid(self) -> bool {
        ordered(self.runs@)
    }

    pub(super) closed spec fn get(self, p: u64) -> Option<Seq<u8>> {
        lookup(self.runs@, p)
    }
}

pub(super) type Digest<T> = spec_fn(T) -> Seq<u8>;

pub(super) open spec fn filled<T>(
    before: Index, after: Index, frames: Seq<T>, project: Digest<T>, previous: u64,
    first: u64, until: int,
) -> bool {
    forall |p: u64| #![trigger after.get(p)] if first <= p < until {
        let d = project(frames[p - previous - 1]);
        &&& after.get(p) == Some(d)
        &&& (before.get(p).is_none() || before.get(p) == Some(d))
    } else {
        after.get(p) == before.get(p)
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.valid(), forall |p: u64| out.get(p).is_none(),
))]
pub(super) fn empty() -> Index {
    Index { runs: Vec::new() }
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(bytes)@ == old(bytes)@ + data@,
))]
fn append(bytes: &mut Vec<u8>, data: &[u8]) {
    bytes.extend_from_slice(data);
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= old(bytes)@ + data@); }
}

impl Index {
    /// Gather a completely resident inclusive interval, even if an older
    /// recovered run abuts an independently prewarmed suffix. Fall back
    /// to the log on the first hole or if one allocation cannot hold it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.valid(),
        ensures
            out.is_some() == (0 < first <= last && (last - first + 1) * 32 <= isize::MAX
                && forall |p: u64| first <= p <= last ==> #[trigger] self.get(p).is_some()),
            out matches Some(bytes) ==> bytes@.len() == (last - first + 1) * 32
                && forall |p: u64| first <= p <= last ==> #[trigger] self.get(p) ==
                    Some(bytes@.subrange((p - first) * 32, (p - first + 1) * 32)),
    ))]
    pub(super) fn read(&self, first: u64, last: u64) -> Option<Vec<u8>> {
        if first == 0 || last < first || last - first >= isize::MAX as u64 / 32 { return None; }
        let pivot = self.pivot(first);
        let mut i = pivot.saturating_sub(1);
        let mut at = first;
        let mut bytes = Vec::new();
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall |j: int| 0 <= j < i implies #[trigger] self.runs@[j].end() <= first by {
                assert(self.runs@[j].end() <= self.runs@[i as int].base);
            }
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.valid(),
                0 < first <= at <= last,
                (last - first + 1) * 32 <= isize::MAX,
                cursor(self.runs@, i as int, at),
                exact(self.runs@, first, at as int, bytes@),
            decreases self.runs@.len() - i,
        ))]
        loop {
            if i == self.runs.len() {
                #[cfg(verus_keep_ghost)]
                proof! {
                    missing(self.runs@, i as int, at);
                    assert(self.get(at).is_none());
                }
                return None;
            }
            let run = &self.runs[i];
            #[cfg(verus_keep_ghost)]
            proof! { assert(run.valid()); }
            let end = last.min(run.base + ((run.bytes.len() / 32) as u64 - 1));
            let Some(part) = window(run.bytes.as_slice(), run.base, at, end) else {
                #[cfg(verus_keep_ghost)]
                proof! {
                    missing(self.runs@, i as int, at);
                    assert(self.get(at).is_none());
                }
                return None;
            };
            #[cfg(verus_keep_ghost)]
            proof! { copied(self.runs@, i as int, first, at, end, bytes@, part@); }
            append(&mut bytes, part);
            if end == last {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall |p: u64| first <= p <= last implies #[trigger] self.get(p) ==
                        Some(bytes@.subrange((p - first) * 32, (p - first + 1) * 32)) by {
                        assert(lookup(self.runs@, p).is_some());
                    }
                }
                return Some(bytes);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall |j: int| i + 1 < j < self.runs@.len() implies
                    #[trigger] self.runs@[j].base > end + 1 by {
                    assert(self.runs@[i as int].end() <= self.runs@[i + 1].base);
                    assert(self.runs@[i + 1].valid());
                    assert(self.runs@[i + 1].end() <= self.runs@[j].base);
                }
            }
            at = end + 1;
            i += 1;
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).valid(),
        ensures
            final(self).valid(),
            forall |p: u64| #[trigger] final(self).get(p) ==
                (if p < floor { None } else { old(self).get(p) }),
    ))]
    pub(super) fn trim(&mut self, floor: u64) {
        let pivot = self.pivot(floor);
        let mut removed = pivot;
        if pivot > 0 {
            let i = pivot - 1;
            let run = &self.runs[i];
            #[cfg(verus_keep_ghost)]
            proof! { assert(run.valid()); }
            if let Some((base, skip)) = retain(run.base, run.bytes.len(), floor) {
                if skip != 0 {
                    let bytes = self.runs[i].bytes.split_off(skip);
                    self.runs[i] = Run { base, bytes };
                }
                removed = i;
            }
        }
        if removed != 0 {
            self.runs = self.runs.split_off(removed);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let prior = old(self).runs@;
            let n = removed as int;
            let kept = self.runs@;
            assert forall |i: int| 0 <= i < n implies #[trigger] prior[i].end() <= floor by {
                if i < pivot - 1 { assert(prior[i].end() <= prior[pivot - 1].base); }
            }
            assert forall |i: int| 0 <= i < kept.len() implies #[trigger] reduced(prior[i + n], kept[i], floor) by {
                let j = i + n;
                let start = if prior[j].base < floor { floor } else { prior[j].base };
                assert(prior[j].valid());
                if j >= pivot {
                    assert(kept[i] == prior[j]);
                }
                assert(kept[i].bytes@ =~= prior[j].bytes@.skip((start - prior[j].base) * 32));
            }
            trimmed(prior, kept, floor, n);
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(ok =>
        requires old(self).valid(),
        ensures
            final(self).valid(),
            ok == (p > 0 && (old(self).get(p).is_none() || old(self).get(p) == Some(digest@))),
            forall |q: u64| #[trigger] final(self).get(q) ==
                (if ok && q == p { Some(digest@) } else { old(self).get(q) }),
    ))]
    pub(super) fn bind(&mut self, p: u64, digest: &[u8; 32]) -> bool {
        if p == 0 { return false; }
        let pivot = self.pivot(p);
        if pivot > 0 {
            let i = pivot - 1;
            let run = &self.runs[i];
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(run.valid());
                if run.owns(p) { found(self.runs@, p, i as int); }
            }
            match admit(run.bytes.as_slice(), run.base, p, digest) {
                Admission::Duplicate => return true,
                Admission::Conflict => return false,
                Admission::Append => {
                    append(&mut self.runs[i].bytes, digest.as_slice());
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        let r = self.runs@[i as int];
                        assert(self.runs@ =~= old(self).runs@.update(i as int, r));
                        extended(old(self).runs@, p, pivot as int, r, digest@);
                    }
                    return true;
                }
                Admission::Separate => {}
            }
        }
        let mut bytes = Vec::new();
        append(&mut bytes, digest.as_slice());
        let run = Run { base: p, bytes };
        #[cfg(verus_keep_ghost)]
        proof! { inserted(self.runs@, p, pivot as int, run); }
        self.runs.insert(pivot, run);
        true
    }

    /// A signed packet may straddle either edge of the requested prefix.
    /// Only bind the intersection, stopping before the first conflict.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        with Ghost(project): Ghost<Digest<T>>
        requires
            old(self).valid(),
            forall |frame: &T| #[trigger] digest.requires((frame,)),
            forall |frame: &T, d: [u8; 32]| #[trigger] digest.ensures((frame,), d)
                ==> d@ == project(*frame),
        ensures
            final(self).valid(),
            (out is Invalid) == !(previous < first <= last && first <= through
                && frames@.len() == last - previous),
            match out {
                Backfill::Invalid => *final(self) == *old(self),
                Backfill::Conflict(p) => first <= p <= last && p <= through
                    && old(self).get(p).is_some()
                    && old(self).get(p) != Some(project(frames@[p - previous - 1]))
                    && filled(*old(self), *final(self), frames@, project, previous, first, p as int),
                Backfill::Continue(next) => last < through && next == last + 1
                    && filled(*old(self), *final(self), frames@, project, previous, first, next as int),
                Backfill::Done => through <= last
                    && filled(*old(self), *final(self), frames@, project, previous, first, through + 1),
            },
    ))]
    pub(super) fn backfill<T, F: Fn(&T) -> [u8; 32]>(
        &mut self, previous: u64, last: u64, frames: &[T], first: u64, through: u64, digest: F,
    ) -> Backfill {
        if previous >= first || first > last || first > through || frames.len() as u64 != last - previous {
            return Backfill::Invalid;
        }
        let mut at = first;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.valid(),
                previous < first <= last,
                first <= at <= through,
                at <= last + 1,
                frames@.len() == last - previous,
                filled(*old(self), *self, frames@, project, previous, first, at as int),
                forall |frame: &T| #[trigger] digest.requires((frame,)),
                forall |frame: &T, d: [u8; 32]| #[trigger] digest.ensures((frame,), d)
                    ==> d@ == project(*frame),
            decreases last + 1 - at,
        ))]
        while at <= last {
            let frame = &frames[(at - previous - 1) as usize];
            let d = digest(frame);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(digest.ensures((frame,), d));
                assert(self.get(at) == old(self).get(at));
            }
            if !self.bind(at, &d) { return Backfill::Conflict(at); }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(filled(*old(self), *self, frames@, project, previous, first, at + 1));
            }
            if at == through { return Backfill::Done; }
            at += 1;
        }
        Backfill::Continue(at)
    }

    /// Partition at the first run strictly after `p`. The usual ordered
    /// append considers only the last run.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.valid(),
        ensures split(self.runs@, p, out as int),
    ))]
    fn pivot(&self, p: u64) -> usize {
        let mut hi = self.runs.len();
        if hi != 0 && self.runs[hi - 1].base <= p {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall |i: int| 0 <= i < hi implies #[trigger] self.runs@[i].base <= p by {
                    if i < hi - 1 {
                        assert(self.runs@[i].valid());
                        assert(self.runs@[i].end() <= self.runs@[hi - 1].base);
                    }
                }
            }
            return hi;
        }
        let mut lo = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.valid(),
                lo <= hi <= self.runs@.len(),
                forall |i: int| 0 <= i < lo ==> #[trigger] self.runs@[i].base <= p,
                forall |i: int| hi <= i < self.runs@.len() ==> #[trigger] self.runs@[i].base > p,
            decreases hi - lo,
        ))]
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.runs[mid].base <= p {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall |i: int| 0 <= i < mid implies #[trigger] self.runs@[i].base <= p by {
                        assert(self.runs@[i].valid());
                        assert(self.runs@[i].end() <= self.runs@[mid as int].base);
                    }
                }
                lo = mid + 1;
            } else {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(self.runs@[mid as int].valid());
                    assert forall |i: int| mid < i < self.runs@.len() implies #[trigger] self.runs@[i].base > p by {
                        assert(self.runs@[mid as int].end() <= self.runs@[i].base);
                    }
                }
                hi = mid;
            }
        }
        lo
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (0 < base <= at && len % 32 == 0 && (at - base) * 32 <= len),
        out matches Some(i) ==> i as int == (at - base) * 32 && i % 32 == 0,
))]
fn offset(base: u64, at: u64, len: usize) -> Option<usize> {
    if base == 0 || at < base || len % 32 != 0 { return None; }
    let delta = at - base;
    if delta > (len / 32) as u64 { return None; }
    Some(delta as usize * 32)
}

/// Return every byte of the inclusive range, or no bytes at all.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (0 < base <= first <= last && bytes@.len() % 32 == 0
            && (last - base + 1) * 32 <= bytes@.len()),
        out matches Some(data) ==> data@ == bytes@.subrange((first - base) * 32, (last - base + 1) * 32),
))]
pub(super) fn window(bytes: &[u8], base: u64, first: u64, last: u64) -> Option<&[u8]> {
    let start = offset(base, first, bytes.len())?;
    let end = offset(base, last, bytes.len())?;
    if start > end || end == bytes.len() { return None; }
    Some(&bytes[start..end + 32])
}

/// The first retained position and the number of bytes to retire.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (0 < base && len % 32 == 0 && len > 0 && (floor - base) * 32 < len),
        out matches Some((first, skip)) ==> first == (if base < floor { floor } else { base })
            && skip as int == (first - base) * 32 && skip < len && skip % 32 == 0,
))]
pub(super) fn retain(base: u64, len: usize, floor: u64) -> Option<(u64, usize)> {
    let first = base.max(floor);
    let skip = offset(base, first, len)?;
    if skip == len { return None; }
    Some((first, skip))
}

pub(super) enum Admission {
    Separate,
    Append,
    Duplicate,
    Conflict,
}

/// The nearest run starting at or before `at` is the only one that
/// can contain it. Never introduce a second binding at a resident LSN.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out == Admission::Separate) == (0 < base <= at && bytes@.len() % 32 == 0
            && (at - base) * 32 > bytes@.len()),
        (out == Admission::Append) == (0 < base <= at && bytes@.len() % 32 == 0
            && (at - base) * 32 == bytes@.len()),
        (out == Admission::Duplicate) == (0 < base <= at && bytes@.len() % 32 == 0
            && (at - base + 1) * 32 <= bytes@.len()
            && bytes@.subrange((at - base) * 32, (at - base + 1) * 32) == digest@),
))]
pub(super) fn admit(bytes: &[u8], base: u64, at: u64, digest: &[u8; 32]) -> Admission {
    if base == 0 || at < base || bytes.len() % 32 != 0 { return Admission::Conflict; }
    match offset(base, at, bytes.len()) {
        None => Admission::Separate,
        Some(i) if i == bytes.len() => Admission::Append,
        Some(i) => {
            let existing = &bytes[i..i + 32];
            if existing == digest.as_slice() {
                #[cfg(verus_keep_ghost)]
                proof! { assert(existing@ =~= digest@); }
                Admission::Duplicate
            } else {
                Admission::Conflict
            }
        }
    }
}
