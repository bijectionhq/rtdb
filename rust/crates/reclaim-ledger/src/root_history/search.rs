//! First entry strictly past a cut in either ordered root-history index.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::cmp::PartialEqSpec};

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) broadcast proof fn digest_eq_spec(left: [u8; 32], right: [u8; 32])
    requires #[trigger] left.eq_spec(&right),
    ensures left == right,
{
    assert(left =~= right);
}

pub(crate) type Position<T> = spec_fn(T) -> u64;

pub(crate) open spec fn ordered<T>(s: Seq<T>, at: Position<T>) -> bool {
    forall|i: int, j: int| 0 <= i < j < s.len() ==> at(#[trigger] s[i]) < at(#[trigger] s[j])
}

// Equal entries in two ordered indexes must leave room on each side
// for all witnesses from the smaller index.
proof fn rank<T>(a: Seq<T>, b: Seq<T>, at: Position<T>, i: int, j: int, left: bool)
    requires
        ordered(a, at), ordered(b, at),
        forall|k: int| 0 <= k < a.len() ==> b.contains(#[trigger] a[k]),
        0 <= i < a.len(), 0 <= j < b.len(), a[i] == b[j],
    ensures if left { i <= j } else { a.len() - i <= b.len() - j },
    decreases if left { i } else { a.len() - i },
{
    let next = if left { i - 1 } else { i + 1 };
    if 0 <= next < a.len() {
        assert(b.contains(a[next]));
        let k = choose|k: int| 0 <= k < b.len() && b[k] == a[next];
        if left {
            assert(at(a[next]) < at(a[i]));
            if j < k { assert(at(b[j]) < at(b[k])); }
            assert(k < j);
        } else {
            assert(at(a[i]) < at(a[next]));
            if k < j { assert(at(b[k]) < at(b[j])); }
            assert(j < k);
        }
        rank(a, b, at, next, k, left);
    }
}

pub(crate) proof fn inclusion<T>(a: Seq<T>, b: Seq<T>, at: Position<T>)
    requires
        ordered(a, at), ordered(b, at),
        forall|k: int| 0 <= k < a.len() ==> b.contains(#[trigger] a[k]),
    ensures a.len() <= b.len(), a.len() == b.len() ==> a == b,
{
    if a.len() > 0 {
        assert(b.contains(a[0]));
        let j = choose|j: int| 0 <= j < b.len() && b[j] == a[0];
        rank(a, b, at, 0, j, false);
    }
    if a.len() == b.len() {
        assert forall|i: int| 0 <= i < a.len() implies #[trigger] a[i] == #[trigger] b[i] by {
            assert(b.contains(a[i]));
            let j = choose|j: int| 0 <= j < b.len() && b[j] == a[i];
            rank(a, b, at, i, j, false);
            rank(a, b, at, i, j, true);
            assert(j == i);
        }
        assert(a =~= b);
    }
}

pub(super) open spec fn partition<T>(s: Seq<T>, at: Position<T>, cut: u64, n: int) -> bool {
    &&& 0 <= n <= s.len()
    &&& forall|i: int| 0 <= i < s.len() ==> (at(#[trigger] s[i]) <= cut) == (i < n)
}

// The lower branch leaves exactly floor(n / 2) entries. An opening
// before the first key realizes that branch on every probe.
#[verifier::opaque]
pub(super) open spec fn probes(n: nat) -> nat
    decreases n,
{
    if n == 0 { 0 } else { 1 + probes(n / 2) }
}

proof fn monotone(m: nat, n: nat)
    requires m <= n,
    ensures probes(m) <= probes(n),
    decreases n,
{
    reveal(probes);
    if m > 0 { monotone(m / 2, n / 2); }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        ordered(entries@, at@),
        forall|x: &T| #[trigger] get.requires((x,)),
        forall|x: &T, p: u64| #[trigger] get.ensures((x,), p) ==> p == at@(*x),
    ensures
        partition(entries@, at@, cut, out as int),
        final(inspected)@ <= probes(entries@.len()),
        out == 0 ==> final(inspected)@ == probes(entries@.len()),
))]
pub(super) fn past<T, F: Fn(&T) -> u64>(
    entries: &[T], cut: u64, get: F,
    #[cfg(verus_keep_ghost)] at: Ghost<Position<T>>,
    #[cfg(verus_keep_ghost)] inspected: &mut Ghost<nat>,
) -> usize {
    let mut lo = 0;
    let mut hi = entries.len();
    #[cfg(verus_keep_ghost)]
    proof! { *inspected = Ghost(0nat); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            ordered(entries@, at@),
            forall|x: &T| #[trigger] get.requires((x,)),
            forall|x: &T, p: u64| #[trigger] get.ensures((x,), p) ==> p == at@(*x),
            lo <= hi <= entries@.len(),
            forall|i: int| 0 <= i < lo ==> #[trigger] at@(entries@[i]) <= cut,
            forall|i: int| hi <= i < entries@.len() ==> #[trigger] at@(entries@[i]) > cut,
            inspected@ + probes((hi - lo) as nat) <= probes(entries@.len()),
            lo == 0 ==> inspected@ + probes((hi - lo) as nat) == probes(entries@.len()),
        decreases hi - lo,
    ))]
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let entry = &entries[mid];
        let position = get(entry);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(get.ensures((entry,), position));
            assert(probes((hi - lo) as nat) == 1 + probes((mid - lo) as nat)) by { reveal(probes); }
            *inspected = Ghost(inspected@ + 1);
            monotone((hi - mid - 1) as nat, (mid - lo) as nat);
        }
        if position <= cut { lo = mid + 1; }
        else { hi = mid; }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(probes(0) == 0) by { reveal(probes); } }
    lo
}
