//! First entry strictly past a cut in either ordered root-history index.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) type Position<T> = spec_fn(T) -> u64;

pub(super) open spec fn ordered<T>(s: Seq<T>, at: Position<T>) -> bool {
    forall|i: int, j: int| 0 <= i < j < s.len() ==> at(#[trigger] s[i]) < at(#[trigger] s[j])
}

pub(super) open spec fn partition<T>(s: Seq<T>, at: Position<T>, cut: u64, n: int) -> bool {
    &&& 0 <= n <= s.len()
    &&& forall|i: int| 0 <= i < s.len() ==> (at(#[trigger] s[i]) <= cut) == (i < n)
}

// The lower branch leaves exactly floor(n / 2) entries. An opening
// before the first key realizes that branch on every probe.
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
            *inspected = Ghost(inspected@ + 1);
            monotone((hi - mid - 1) as nat, (mid - lo) as nat);
        }
        if position <= cut { lo = mid + 1; }
        else { hi = mid; }
    }
    lo
}
