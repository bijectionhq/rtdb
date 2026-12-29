//! What a read of one row keeps, and what it has to say about the versions that it left out.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `EventHeader::precedence` orders versions by the system time, the transaction and the place in it.
pub open spec fn above(a: (i64, (u128, u64)), b: (i64, (u128, u64))) -> bool {
    a.0 > b.0 || (a.0 == b.0 && (a.1.0 > b.1.0 || (a.1.0 == b.1.0 && a.1.1 > b.1.1)))
}

/// How many of the first `first` versions are new.
#[verifier::opaque]
pub open spec fn new_in(new: Seq<bool>, first: nat) -> nat
    decreases first,
{
    if first == 0 { 0 } else { new_in(new, (first - 1) as nat) + if new[first - 1] { 1nat } else { 0nat } }
}

}

/// The position of the commit that wrote a version. One below zero names no commit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(position) ==> transaction == Some(position as i64) && position <= i64::MAX,
        out is None ==> (transaction matches Some(at) ==> at < 0),
))]
pub(super) fn commit_position(transaction: Option<i64>) -> Option<u64> {
    match transaction {
        Some(at) => if at >= 0 { Some(at as u64) } else { None },
        None => None,
    }
}

/// The count that still has to reach down to a put. A row that is not settled, or not asked for its name, needs none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        named ==> out == settled,
        !named ==> out is None,
))]
pub(super) fn needs_name(settled: Option<usize>, named: bool) -> Option<usize> {
    if named { settled } else { None }
}

/// How many of `held` versions stand, and whether they settle the row. Every version of an open row stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.1 <==> settled is Some,
        settled matches Some(count) ==> out.0 == count,
        settled is None ==> out.0 == held,
))]
pub(super) fn kept_count(settled: Option<usize>, held: usize) -> (usize, bool) {
    match settled {
        Some(count) => (count, true),
        None => (held, false),
    }
}

/// Whether a put was left out so far because it is newer than the page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        before ==> out,
        !before ==> (out <==> left && put),
))]
pub(super) fn newer_put(before: bool, left: bool, put: bool) -> bool {
    before || (left && put)
}

/// Whether older versions were left behind that an erase of the row did not take.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        before ==> out,
        !before ==> (out <==> !erased),
))]
pub(super) fn left_older(before: bool, erased: bool) -> bool {
    before || !erased
}

/// Whether no put is held although the row has, or may have, one that this read left out.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> has_put || !(left_older || newer_put),
))]
pub(super) fn nameless(left_older: bool, newer_put: bool, has_put: bool) -> bool {
    (left_older || newer_put) && !has_put
}

/// Whether the oldest version held is the one below which none stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> settled && held > 0,
))]
pub(super) fn oldest_settles(settled: bool, held: usize) -> bool {
    settled && held != 0
}

/// Whether the version at `a` is newer than the one at `b`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> above(a, b),
))]
pub(super) fn is_above(a: (i64, (u128, u64)), b: (i64, (u128, u64))) -> bool {
    if a.0 != b.0 {
        a.0 > b.0
    } else if a.1.0 != b.1.0 {
        a.1.0 > b.1.0
    } else {
        a.1.1 > b.1.1
    }
}

/// Whether a version is newer than everything that an erase of the row took away.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        erased is None ==> out,
        erased matches Some(taken) ==> (out <==> above(version, taken)),
))]
pub(super) fn above_erased(version: (i64, (u128, u64)), erased: Option<(i64, (u128, u64))>) -> bool {
    match erased {
        None => true,
        Some(taken) => is_above(version, taken),
    }
}

/// How many of the first `first` versions come from the source that is asked now.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires first <= new@.len(),
    ensures out == new_in(new@, first as nat), out <= first,
))]
pub(super) fn count_new(new: &[bool], first: usize) -> usize {
    let mut next: usize = 0;
    let mut count: usize = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(new_in(new@, 0) == 0) by { reveal(new_in); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= first,
            first <= new@.len(),
            count <= next,
            count == new_in(new@, next as nat),
        decreases first - next,
    ))]
    while next < first {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(new_in(new@, (next + 1) as nat) == count + if new@[next as int] { 1nat } else { 0nat })
                by { reveal(new_in); }
        }
        if new[next] {
            count += 1;
        }
        next += 1;
    }
    count
}
