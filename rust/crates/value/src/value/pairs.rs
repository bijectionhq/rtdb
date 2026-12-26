//! Pairs read as one run of members: the entries of a map as key, value, key, value, and the fields of a record alike.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Half { First, Second }

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn flat<T>(pairs: Seq<(T, T)>) -> Seq<T> {
    Seq::new(2 * pairs.len(), |at: int| if at % 2 == 0 { pairs[at / 2].0 } else { pairs[at / 2].1 })
}

pub(super) open spec fn offset(half: Half) -> int { if half is First { 0 } else { 1 } }

} // verus!

/// The pair that holds the member at `at`, and which half of it that is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures at == 2 * out.0 + offset(out.1)))]
pub(super) fn half(at: usize) -> (usize, Half) { (at / 2, if at % 2 == 0 { Half::First } else { Half::Second }) }

/// The member at `at` of the run, and `None` behind its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(member) => at < 2 * pairs@.len() && *member == flat(pairs@)[at as int],
    None => at >= 2 * pairs@.len(),
}))]
pub(super) fn member<T>(pairs: &[(T, T)], at: usize) -> Option<&T> {
    let (pair, half) = half(at);
    if pair >= pairs.len() { return None; }
    Some(match half {
        Half::First => &pairs[pair].0,
        Half::Second => &pairs[pair].1,
    })
}

/// How many members `pairs` pairs have.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    2 * pairs <= usize::MAX ==> out == 2 * pairs,
    2 * pairs > usize::MAX ==> out == usize::MAX,
))]
pub(super) fn members(pairs: usize) -> usize { if pairs <= usize::MAX / 2 { 2 * pairs } else { usize::MAX } }
