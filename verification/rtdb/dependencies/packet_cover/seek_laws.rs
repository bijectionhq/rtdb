//! Tight read bounds for the sparse archive index. The observer knows
//! the block count, its two exterior positions, and the packet capacity.
//! A lookup asks for the owner and up to limit - 1 following packets.

use crate::seek::{CAP, bounds, capacity, earliest, high, known, latest, low, shape, stop};
use vstd::prelude::*;

verus! {
spec fn layout(cuts: Seq<int>, count: int, span: int) -> bool {
    &&& cuts.len() == count + 1
    &&& cuts[0] == 0 && cuts[count] == span
    &&& forall|i: int| 0 <= i < count ==> 1 <= cuts[i+1] - #[trigger] cuts[i] <= CAP
}

spec fn owns(cuts: Seq<int>, count: int, span: int, offset: int, j: int) -> bool {
    &&& layout(cuts, count, span)
    &&& 0 <= j < count
    &&& cuts[j] <= offset < cuts[j+1]
}

proof fn distance(cuts: Seq<int>, count: int, span: int, a: int, b: int)
    requires layout(cuts, count, span), 0 <= a <= b <= count,
    ensures b - a <= cuts[b] - cuts[a] <= (b - a) * CAP,
    decreases b - a,
{
    capacity();
    if a < b {
        assert(1 <= cuts[b] - cuts[b - 1] <= CAP);
        distance(cuts, count, span, a, b - 1);
    }
}

// Fill the prefix toward the cap while preserving one record per
// remaining packet. Reflect the construction for the suffix.
spec fn fill(i: int, extra: int) -> int {
    if i * CAP <= i + extra { i * CAP } else { i + extra }
}

spec fn witness(count: int, span: int, offset: int, j: int) -> Seq<int> {
    Seq::new((count + 1) as nat, |i: int|
        if i <= j { fill(i, offset - j) }
        else { span - fill(count - i, span - offset - (count - j)) })
}

proof fn realize(count: int, span: int, offset: int, j: int)
    requires
        shape(count, span, offset),
        low(count, span, offset) <= j <= high(count, span, offset),
    ensures owns(witness(count, span, offset, j), count, span, offset, j),
{
    capacity();
    bounds(count, span, offset);
    let s = witness(count, span, offset, j);
    assert(s[0] == 0);
    assert(s[count] == span);
    assert(s[j] <= offset < s[j+1]);
    assert(1 <= s[j+1] - s[j] <= CAP);
    assert forall|i: int| 0 <= i < count implies 1 <= s[i+1] - #[trigger] s[i] <= CAP by {
        if i < j {
            assert(s[i+1] == fill(i+1, offset - j));
        } else if i > j {
            assert(s[i] == span - fill(count - i, span - offset - (count - j)));
        }
    }
}

proof fn owner_interval(cuts: Seq<int>, count: int, span: int, offset: int, j: int)
    requires shape(count, span, offset), owns(cuts, count, span, offset, j),
    ensures low(count, span, offset) <= j <= high(count, span, offset),
{
    capacity();
    distance(cuts, count, span, 0, j);
    distance(cuts, count, span, 0, j + 1);
    distance(cuts, count, span, j, count);
    distance(cuts, count, span, j + 1, count);
}

proof fn represented(count: int, span: int, offset: int, birth: bool, j: int)
    requires
        known(count, span, offset, birth),
        earliest(count, span, offset, birth) <= j <= latest(count, span, offset, birth),
    ensures exists|cuts: Seq<int>| #[trigger] owns(cuts, count, span, offset, j) && (birth ==> cuts[1] == 1),
{
    capacity();
    if !birth || offset == 0 {
        realize(count, span, offset, j);
        let cuts = witness(count, span, offset, j);
        assert(birth ==> cuts[1] == 1);
    } else {
        realize(count - 1, span - 1, offset - 1, j - 1);
        let part = witness(count - 1, span - 1, offset - 1, j - 1);
        let cuts = Seq::new((count + 1) as nat, |i: int|
            if i == 0 { 0 } else { 1 + part[i-1] });
        assert(cuts[0] == 0 && cuts[1] == 1);
        assert(cuts[count] == span);
        assert(cuts[j] <= offset < cuts[j+1]);
        assert forall|i: int| 0 <= i < count implies 1 <= cuts[i+1] - #[trigger] cuts[i] <= CAP by {
            if i > 0 { assert(1 <= part[i] - part[i - 1] <= CAP); }
        }
        assert(owns(cuts, count, span, offset, j));
    }
}

proof fn restricted(cuts: Seq<int>, count: int, span: int, offset: int, birth: bool, j: int)
    requires
        known(count, span, offset, birth),
        owns(cuts, count, span, offset, j),
        birth ==> cuts[1] == 1,
    ensures earliest(count, span, offset, birth) <= j <= latest(count, span, offset, birth),
{
    capacity();
    if !birth {
        owner_interval(cuts, count, span, offset, j);
    } else if offset == 0 {
        distance(cuts, count, span, 0, j);
    } else {
        assert(j > 0);
        distance(cuts, count, span, 1, j);
        distance(cuts, count, span, 1, j + 1);
        distance(cuts, count, span, j, count);
        distance(cuts, count, span, j + 1, count);
    }
}

spec fn sufficient(
    count: int, span: int, offset: int, birth: bool, remaining: int, limit: int, start: int, end: int,
) -> bool {
    forall|cuts: Seq<int>, j: int| #[trigger] owns(cuts, count, span, offset, j) && (birth ==> cuts[1] == 1) ==>
        start <= j && stop(j, remaining, limit) <= end
}

// Necessity uses actual partitions attaining both endpoints. No smaller
// contiguous read can cover every layout with these block observations.
proof fn exact_read(
    count: int, span: int, offset: int, birth: bool, remaining: int, limit: int, start: int, end: int,
)
    requires
        known(count, span, offset, birth), count <= remaining, limit > 0,
        0 <= start <= end <= remaining,
    ensures
        sufficient(count, span, offset, birth, remaining, limit, start, end) ==
            (start <= earliest(count, span, offset, birth) && stop(latest(count, span, offset, birth), remaining, limit) <= end),
        sufficient(count, span, offset, birth, remaining, limit, start, end) ==>
            end - start >= stop(latest(count, span, offset, birth), remaining, limit) - earliest(count, span, offset, birth),
{
    capacity();
    if birth && offset > 0 { bounds(count - 1, span - 1, offset - 1); }
    else { bounds(count, span, offset); }
    let a = earliest(count, span, offset, birth);
    let b = latest(count, span, offset, birth);
    if sufficient(count, span, offset, birth, remaining, limit, start, end) {
        represented(count, span, offset, birth, a);
        represented(count, span, offset, birth, b);
    } else if start <= a && stop(b, remaining, limit) <= end {
        assert forall|cuts: Seq<int>, j: int| #[trigger] owns(cuts, count, span, offset, j) && (birth ==> cuts[1] == 1)
            implies start <= j && stop(j, remaining, limit) <= end by {
            restricted(cuts, count, span, offset, birth, j);
        }
    }
}
}

use crate::{Lsn, cuts_laws::{partition, searchable, stored, unique_owner}, header::Header, seek::admissible};
use std::ops::Range;

verus! {
spec fn boundary(h: &Header, j: int) -> int {
    if 256 * j < h.count { 256 * j } else { h.count as int }
}

spec fn coarse(h: &Header, cuts: Seq<int>) -> Seq<u32> {
    Seq::new(h.sparse().count as nat + 1, |j: int| cuts[boundary(h, j)] as u32)
}

// Physical packet partitions consistent with every observed index word.
// This model observes positions and lengths, before authentication.
spec fn compatible(h: &Header, words: Seq<[u8; 4]>, cuts: Seq<int>) -> bool {
    &&& h.bounds()
    &&& layout(cuts, h.count as int, h.frames())
    &&& h.birth ==> cuts[1] == 1
    &&& stored(h.sparse(), coarse(h, cuts), words)
}

proof fn project(h: &Header, words: Seq<[u8; 4]>, cuts: Seq<int>)
    requires compatible(h, words, cuts),
    ensures partition(h.sparse(), coarse(h, cuts)), h.sparse().feasible(words),
{
    h.limits();
    let e = coarse(h, cuts);
    assert(e[0] == 0 && e[h.sparse().count as int] == h.frames());
    assert forall|i: int| 0 <= i < h.sparse().count implies #[trigger] e[i] < e[i + 1] by {
        let start = boundary(h, i);
        let end = boundary(h, i + 1);
        assert(start < end);
        distance(cuts, h.count as int, h.frames(), 0, start);
        distance(cuts, h.count as int, h.frames(), start, end);
        distance(cuts, h.count as int, h.frames(), end, h.count as int);
    }
    searchable(h.sparse(), e, words);
}

proof fn indexed_ends(
    h: &Header, words: Seq<[u8; 4]>, cuts: Seq<int>, pos: Lsn, j: u32, a: u32, b: u32,
)
    requires compatible(h, words, cuts), h.selected(words, pos, j, a, b),
    ensures
        0 <= j * 256 < boundary(h, j + 1) <= h.count,
        cuts[j * 256] == a, cuts[boundary(h, j + 1)] == b,
{
    h.limits();
    project(h, words, cuts);
    let start = j * 256;
    let end = boundary(h, j + 1);
    let e = coarse(h, cuts);
    unique_owner(h.sparse(), e, words, j as int, a, b, (pos.0 - h.first.0) as u32, j as int);
    assert(e[j as int] == cuts[start] as u32 && e[j + 1] == cuts[end] as u32);
    distance(cuts, h.count as int, h.frames(), 0, start);
    distance(cuts, h.count as int, h.frames(), start, end);
    distance(cuts, h.count as int, h.frames(), end, h.count as int);
    assert(cuts[start] == a && cuts[end] == b);
}

proof fn block(
    h: &Header, words: Seq<[u8; 4]>, cuts: Seq<int>, pos: Lsn, j: u32, a: u32, b: u32,
)
    requires compatible(h, words, cuts), h.selected(words, pos, j, a, b),
    ensures ({
        let start = j * 256;
        let end = boundary(h, j + 1);
        &&& 0 <= start < end <= h.count
        &&& cuts[start] == a && cuts[end] == b
        &&& admissible(start, a as int, h.birth && j > 0)
        &&& admissible(h.count - end, h.frames() - b, false)
        &&& known(end - start, b - a, pos.0 - h.first.0 - a, h.birth && j == 0)
    }),
{
    h.limits();
    capacity();
    let start = j * 256;
    let end = boundary(h, j + 1);
    indexed_ends(h, words, cuts, pos, j, a, b);
    distance(cuts, h.count as int, h.frames(), 0, start);
    distance(cuts, h.count as int, h.frames(), start, end);
    distance(cuts, h.count as int, h.frames(), end, h.count as int);
    if h.birth {
        distance(cuts, h.count as int, h.frames(), 1, if j == 0 { end } else { start });
    }
}
}

verus! {
spec fn substitute(cuts: Seq<int>, local: Seq<int>, start: int, end: int) -> Seq<int> {
    Seq::new(cuts.len(), |i: int|
        if start < i < end { cuts[start] + local[i - start] } else { cuts[i] })
}

proof fn splice(
    cuts: Seq<int>, local: Seq<int>, n: int, frames: int, start: int, end: int,
)
    requires
        layout(cuts, n, frames), 0 <= start < end <= n,
        layout(local, end - start, cuts[end] - cuts[start]),
    ensures ({
        let next = substitute(cuts, local, start, end);
        &&& layout(next, n, frames)
        &&& forall|i: int| start <= i <= end ==>
            #[trigger] next[i] == cuts[start] + local[i - start]
    }),
{
    let next = substitute(cuts, local, start, end);
    assert(next[0] == 0 && next[n] == frames);
    assert forall|i: int| start <= i <= end implies
        #[trigger] next[i] == cuts[start] + local[i - start] by {}
    assert forall|i: int| 0 <= i < n implies 1 <= next[i + 1] - #[trigger] next[i] <= CAP by {
        if start <= i < end {
            assert(1 <= local[i - start + 1] - local[i - start] <= CAP);
        } else {
            assert(1 <= cuts[i + 1] - cuts[i] <= CAP);
        }
    }
}

proof fn unchanged(h: &Header, cuts: Seq<int>, local: Seq<int>, j: u32)
    requires h.bounds(), cuts.len() == h.count + 1, j < h.sparse().count,
    ensures coarse(h, substitute(cuts, local, 256 * j, boundary(h, j + 1))) == coarse(h, cuts),
{
    h.limits();
    let start = 256 * j;
    let end = boundary(h, j + 1);
    let next = substitute(cuts, local, start, end);
    let e = coarse(h, next);
    assert forall|t: int| 0 <= t < e.len() implies #[trigger] e[t] == coarse(h, cuts)[t] by {
        assert(boundary(h, t) <= start || end <= boundary(h, t));
        assert(next[boundary(h, t)] == cuts[boundary(h, t)]);
    }
    assert(e =~= coarse(h, cuts));
}

proof fn substituted_owner(
    cuts: Seq<int>, local: Seq<int>, n: int, frames: int, start: int, end: int, x: int, k: int,
)
    requires
        layout(cuts, n, frames), 0 <= start < end <= n,
        owns(local, end - start, cuts[end] - cuts[start], x - cuts[start], k),
    ensures ({
        let next = substitute(cuts, local, start, end);
        &&& owns(next, n, frames, x, start + k)
        &&& start > 0 ==> next[1] == cuts[1]
        &&& start == 0 ==> next[1] == local[1]
    }),
{
    splice(cuts, local, n, frames, start, end);
    let next = substitute(cuts, local, start, end);
    assert(next[1] == if start > 0 { cuts[1] } else { local[1] });
    assert(next[start + k] == cuts[start] + local[k]);
    assert(next[start + k + 1] == cuts[start] + local[k + 1]);
}

// Vary any compatible packet layout inside the selected block without
// changing even one stored index word or the exterior physical positions.
proof fn replacement(
    h: &Header, words: Seq<[u8; 4]>, cuts: Seq<int>, pos: Lsn, j: u32, a: u32, b: u32,
    local: Seq<int>, k: int,
)
    requires
        compatible(h, words, cuts), h.selected(words, pos, j, a, b),
        owns(local, boundary(h, j + 1) - 256 * j, b - a, pos.0 - h.first.0 - a, k),
        h.birth && j == 0 ==> local[1] == 1,
    ensures ({
        let next = substitute(cuts, local, 256 * j, boundary(h, j + 1));
        &&& compatible(h, words, next)
        &&& owns(next, h.count as int, h.frames(), pos.0 - h.first.0, 256 * j + k)
    }),
{
    h.limits();
    let start = 256 * j;
    let end = boundary(h, j + 1);
    indexed_ends(h, words, cuts, pos, j, a, b);
    unchanged(h, cuts, local, j);
    substituted_owner(cuts, local, h.count as int, h.frames(), start, end, pos.0 - h.first.0, k);
}

proof fn local_owner(
    cuts: Seq<int>, n: int, frames: int, start: int, end: int, x: int, k: int, birth: bool,
)
    requires
        owns(cuts, n, frames, x, k), 0 <= start < end <= n,
        cuts[start] <= x < cuts[end], birth ==> start == 0 && cuts[1] == 1,
        known(end - start, cuts[end] - cuts[start], x - cuts[start], birth),
    ensures
        start <= k < end,
        earliest(end - start, cuts[end] - cuts[start], x - cuts[start], birth) <= k - start,
        k - start <= latest(end - start, cuts[end] - cuts[start], x - cuts[start], birth),
{
    if k < start { distance(cuts, n, frames, k + 1, start); }
    if end <= k { distance(cuts, n, frames, end, k); }
    assert(start <= k < end);
    let local = Seq::new((end - start + 1) as nat, |i: int| cuts[start + i] - cuts[start]);
    assert(local[0] == 0 && local[end - start] == cuts[end] - cuts[start]);
    assert forall|i: int| 0 <= i < end - start implies
        1 <= local[i + 1] - #[trigger] local[i] <= CAP by {
        assert(1 <= cuts[start + i + 1] - cuts[start + i] <= CAP);
    }
    assert(local[k - start] <= x - cuts[start] < local[k - start + 1]);
    if birth { assert(local[1] == 1); }
    restricted(local, end - start, cuts[end] - cuts[start], x - cuts[start], birth, k - start);
}

proof fn restriction(
    h: &Header, words: Seq<[u8; 4]>, cuts: Seq<int>, pos: Lsn, j: u32, a: u32, b: u32, k: int,
)
    requires
        compatible(h, words, cuts), h.selected(words, pos, j, a, b),
        owns(cuts, h.count as int, h.frames(), pos.0 - h.first.0, k),
    ensures ({
        let n = boundary(h, j + 1) - 256 * j;
        let x = pos.0 - h.first.0 - a;
        &&& 256 * j <= k < boundary(h, j + 1)
        &&& earliest(n, b - a, x, h.birth && j == 0) <= k - 256 * j
        &&& k - 256 * j <= latest(n, b - a, x, h.birth && j == 0)
    }),
{
    hide(stored);
    hide(coarse);
    let start = 256 * j;
    let end = boundary(h, j + 1);
    block(h, words, cuts, pos, j, a, b);
    local_owner(cuts, h.count as int, h.frames(), start, end, pos.0 - h.first.0, k, h.birth && j == 0);
}
}

verus! {
spec fn owner(h: &Header, words: Seq<[u8; 4]>, pos: Lsn, cuts: Seq<int>, k: int) -> bool {
    compatible(h, words, cuts) && owns(cuts, h.count as int, h.frames(), pos.0 - h.first.0, k)
}

spec fn address(h: &Header, k: int) -> int {
    h.payload_start() + h.opening_bytes + 184 * k
}

spec fn sufficient_bytes(
    h: &Header, words: Seq<[u8; 4]>, pos: Lsn, max: usize, r: Range<u64>,
) -> bool {
    forall|cuts: Seq<int>, k: int| #[trigger] owner(h, words, pos, cuts, k) ==>
        r.start <= address(h, k) && address(h, stop(k, h.count as int, max as int)) <= r.end
}

proof fn candidate(
    h: &Header, words: Seq<[u8; 4]>, cuts: Seq<int>, pos: Lsn, j: u32, a: u32, b: u32, k: int,
)
    requires
        compatible(h, words, cuts), h.selected(words, pos, j, a, b),
        ({
            let n = boundary(h, j + 1) - 256 * j;
            let x = pos.0 - h.first.0 - a;
            let birth = h.birth && j == 0;
            earliest(n, b - a, x, birth) <= k <= latest(n, b - a, x, birth)
        }),
    ensures exists|next: Seq<int>| #[trigger] owner(h, words, pos, next, 256 * j + k),
{
    block(h, words, cuts, pos, j, a, b);
    let n = boundary(h, j + 1) - 256 * j;
    let x = pos.0 - h.first.0 - a;
    let birth = h.birth && j == 0;
    represented(n, b - a, x, birth, k);
    let local = choose|local: Seq<int>| #[trigger] owns(local, n, b - a, x, k) && (birth ==> local[1] == 1);
    replacement(h, words, cuts, pos, j, a, b, local, k);
    let next = substitute(cuts, local, 256 * j, boundary(h, j + 1));
    assert(owner(h, words, pos, next, 256 * j + k));
}

proof fn endpoints(count: int, span: int, offset: int, birth: bool)
    requires known(count, span, offset, birth),
    ensures 0 <= earliest(count, span, offset, birth) <= latest(count, span, offset, birth) < count,
{
    capacity();
    if birth && offset > 0 {
        assert(span - 1 <= (count - 1) * 4096);
        bounds(count - 1, span - 1, offset - 1);
    } else { bounds(count, span, offset); }
}

proof fn exact_bytes(
    h: &Header, words: Seq<[u8; 4]>, cuts: Seq<int>, pos: Lsn, j: u32, a: u32, b: u32,
    max: usize, r: Range<u64>,
)
    requires compatible(h, words, cuts), h.selected(words, pos, j, a, b), max > 0,
    ensures ({
        let start = 256 * j;
        let n = boundary(h, j + 1) - start;
        let x = pos.0 - h.first.0 - a;
        let birth = h.birth && j == 0;
        let lo = start + earliest(n, b - a, x, birth);
        let hi = start + latest(n, b - a, x, birth);
        sufficient_bytes(h, words, pos, max, r) ==
            (r.start <= address(h, lo) && address(h, stop(hi, h.count as int, max as int)) <= r.end)
    }),
{
    block(h, words, cuts, pos, j, a, b);
    let start = 256 * j;
    let n = boundary(h, j + 1) - start;
    let x = pos.0 - h.first.0 - a;
    let birth = h.birth && j == 0;
    endpoints(n, b - a, x, birth);
    let left = earliest(n, b - a, x, birth);
    let right = latest(n, b - a, x, birth);
    if sufficient_bytes(h, words, pos, max, r) {
        candidate(h, words, cuts, pos, j, a, b, left);
        candidate(h, words, cuts, pos, j, a, b, right);
    } else if r.start <= address(h, start + left)
        && address(h, stop(start + right, h.count as int, max as int)) <= r.end {
        assert forall|layout: Seq<int>, k: int| #[trigger] owner(h, words, pos, layout, k)
            implies r.start <= address(h, k) && address(h, stop(k, h.count as int, max as int)) <= r.end by {
            restriction(h, words, layout, pos, j, a, b, k);
            assert(start + left <= k <= start + right);
        }
    }
}

proof fn plan_addresses(
    h: &Header, words: Seq<[u8; 4]>, cuts: Seq<int>, pos: Lsn, max: usize, out: Option<Range<u64>>,
    j: u32, a: u32, b: u32,
)
    requires
        compatible(h, words, cuts), h.selected(words, pos, j, a, b), max > 0,
        h.plan(pos, max, j, a, b, out),
    ensures
        out.is_some(),
        out matches Some(r) ==> {
            let start = 256 * j;
            let n = boundary(h, j + 1) - start;
            let x = pos.0 - h.first.0 - a;
            let birth = h.birth && j == 0;
            let lo = start + earliest(n, b - a, x, birth);
            let hi = start + latest(n, b - a, x, birth);
            &&& address(h, 0) <= r.start < r.end <= h.size()
            &&& r.start == address(h, lo)
            &&& r.end == address(h, stop(hi, h.count as int, max as int))
        },
{
    hide(compatible);
    hide(Header::selected);
    hide(known);
    hide(admissible);
    hide(earliest);
    hide(latest);
    hide(Header::payload_start);
    block(h, words, cuts, pos, j, a, b);
    let start = 256 * j;
    let n = boundary(h, j + 1) - start;
    let x = pos.0 - h.first.0 - a;
    let birth = h.birth && j == 0;
    let remaining = h.count - start;
    assert(n == if remaining < 256 { remaining } else { 256int });
    endpoints(n, b - a, x, birth);
    assert(out.is_some());
    let r = out.unwrap();
    let left = start + earliest(n, b - a, x, birth);
    let right = start + latest(n, b - a, x, birth);
    assert(r.start == address(h, left));
    assert(r.end == address(h, stop(right, h.count as int, max as int)));
}

// As long as at least one compatible packet partition exists, the actual
// search succeeds and returns the *least* sufficient byte interval. An
// alternative interval need not itself begin or end on a packet boundary.
proof fn indexed_read(
    h: &Header, words: Seq<[u8; 4]>, cuts: Seq<int>, pos: Lsn, max: usize, out: Option<Range<u64>>,
    other: Range<u64>,
)
    requires
        compatible(h, words, cuts), h.first.0 <= pos.0 <= h.last.0, max > 0,
        h.sought(words, pos, max, out),
    ensures
        out.is_some(),
        out matches Some(r) ==> {
            &&& address(h, 0) <= r.start < r.end <= h.size()
            &&& sufficient_bytes(h, words, pos, max, r)
            &&& sufficient_bytes(h, words, pos, max, other) ==
                (other.start <= r.start && r.end <= other.end)
        },
{
    project(h, words, cuts);
    let (j, a, b) = choose|j: u32, a: u32, b: u32| #[trigger] h.selected(words, pos, j, a, b)
        && h.plan(pos, max, j, a, b, out);
    plan_addresses(h, words, cuts, pos, max, out, j, a, b);
    let r = out.unwrap();
    exact_bytes(h, words, cuts, pos, j, a, b, max, r);
    exact_bytes(h, words, cuts, pos, j, a, b, max, other);
}
}
