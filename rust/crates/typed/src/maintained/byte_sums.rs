//! Checked byte counts of a maintained operator. A count that no `u64` holds, or that passes the operator's bound, asks
//! for a refill in place of a smaller number.

#![allow(unexpected_cfgs)]

use super::top_k::RefillReason;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

pub open spec fn total(parts: Seq<u64>) -> nat
    decreases parts.len(),
{
    if parts.len() == 0 { 0 } else { total(parts.drop_last()) + parts.last() as nat }
}

/// The count where it is within the bound, and a refusal where it is not.
pub open spec fn within(bytes: int, bound: u64) -> Result<u64, RefillReason> {
    if bytes <= bound { Ok(bytes as u64) } else { Err(RefillReason::MemoryBound) }
}

proof fn one_part(parts: Seq<u64>, n: int)
    requires 0 <= n < parts.len(),
    ensures total(parts.take(n + 1)) == total(parts.take(n)) + parts[n],
{
    assert(parts.take(n + 1).drop_last() =~= parts.take(n));
}

proof fn a_prefix_is_no_larger(parts: Seq<u64>, n: int)
    requires 0 <= n <= parts.len(),
    ensures total(parts.take(n)) <= total(parts),
    decreases parts.len() - n,
{
    if n < parts.len() {
        one_part(parts, n);
        a_prefix_is_no_larger(parts, n + 1);
    } else {
        assert(parts.take(n) =~= parts);
    }
}

}

/// `added` beside `current`, within the operator's bound.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == within(current + added, max_bytes)))]
pub(super) fn admit_bytes(current: u64, added: u64, max_bytes: u64) -> Result<u64, RefillReason> {
    match current.checked_add(added) {
        Some(next) => if next > max_bytes { Err(RefillReason::MemoryBound) } else { Ok(next) },
        None => Err(RefillReason::MemoryBound),
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == within(total(parts@) as int, u64::MAX)))]
pub(super) fn sum_bytes(parts: &[u64]) -> Result<u64, RefillReason> {
    let mut sum = 0u64;
    let mut at = 0usize;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            at <= parts@.len(),
            sum == total(parts@.take(at as int)),
        decreases parts@.len() - at,
    ))]
    while at < parts.len() {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            one_part(parts@, at as int);
            a_prefix_is_no_larger(parts@, at + 1);
        }
        match sum.checked_add(parts[at]) {
            Some(next) => sum = next,
            None => return Err(RefillReason::MemoryBound),
        }
        at += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(parts@.take(at as int) =~= parts@); }
    Ok(sum)
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == within(bytes * count, u64::MAX)))]
pub(super) fn times(bytes: u64, count: u64) -> Result<u64, RefillReason> {
    match bytes.checked_mul(count) {
        Some(product) => Ok(product),
        None => Err(RefillReason::MemoryBound),
    }
}
