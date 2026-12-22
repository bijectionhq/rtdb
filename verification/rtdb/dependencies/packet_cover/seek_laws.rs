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
