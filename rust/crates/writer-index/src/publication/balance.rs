//! Growth of the shared staging stock. A lower limit restricts future
//! growth without preventing an exact replacement or a release.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Refusal {
    Overdrawn,
    Exhausted,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn available(used: u64, limit: u64) -> int {
    if used < limit { limit - used } else { 0int }
}

pub(super) open spec fn admitted(used: u64, held: u64, replacement: u64, limit: u64) -> bool {
    &&& held <= used
    &&& replacement - held <= available(used, limit)
}

/// What the charges come to.
#[verifier::opaque]
pub(crate) open spec fn amount(charges: Seq<u64>) -> int
    decreases charges.len(),
{
    if charges.len() == 0 { 0 } else { charges.last() as int + amount(charges.drop_last()) }
}

pub(crate) proof fn nonnegative(charges: Seq<u64>)
    ensures amount(charges) >= 0,
    decreases charges.len(),
{
    reveal(amount);
    if charges.len() > 0 { nonnegative(charges.drop_last()); }
}

proof fn prefix_cost(charges: Seq<u64>, n: int)
    requires 0 <= n <= charges.len(),
    ensures amount(charges.take(n)) <= amount(charges),
    decreases charges.len() - n,
{
    reveal(amount);
    if n < charges.len() {
        prefix_cost(charges.drop_last(), n);
        assert(charges.take(n) =~= charges.drop_last().take(n));
    } else {
        assert(charges.take(n) =~= charges);
    }
}

} // verus!

/// Used both before allocating pages and at ordered installation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (next - used <= available(used, limit)),
))]
pub fn permits(used: u64, next: u64, limit: u64) -> bool {
    next <= used || next <= limit
}

/// Replace one exact contribution. An admitted increase always fits
/// the machine balance, because both the prior balance and limit fit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> admitted(used, held, replacement, limit),
        out matches Ok(next) ==> next == used - held + replacement,
        out matches Err(Refusal::Overdrawn) <==> used < held,
        out matches Err(Refusal::Exhausted) <==>
            held <= used && replacement - held > available(used, limit),
))]
pub(super) fn revise(used: u64, held: u64, replacement: u64, limit: u64) -> Result<u64, Refusal> {
    let Some(remaining) = used.checked_sub(held) else { return Err(Refusal::Overdrawn); };
    let Some(next) = remaining.checked_add(replacement) else { return Err(Refusal::Exhausted); };
    if !permits(used, next, limit) { return Err(Refusal::Exhausted); }
    Ok(next)
}

/// What is left of `used` once each of `charges` is given back. `None` where they come to more than was charged.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> amount(charges@) <= used,
        out matches Some(left) ==> left + amount(charges@) == used,
))]
pub(super) fn retire(used: u64, charges: &[u64]) -> Option<u64> {
    let mut remaining = used;
    let mut next = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(amount(charges@.take(0)) == 0) by { reveal(amount); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= charges@.len(),
            remaining + amount(charges@.take(next as int)) == used,
        decreases charges@.len() - next,
    ))]
    while next < charges.len() {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(charges@.take(next + 1).drop_last() =~= charges@.take(next as int));
            assert(charges@.take(next + 1).last() == charges@[next as int]);
            assert(amount(charges@.take(next + 1)) == amount(charges@.take(next as int)) + charges@[next as int])
                by { reveal(amount); }
            prefix_cost(charges@, next + 1);
        }
        remaining = match revise(remaining, charges[next], 0, 0) {
            Ok(left) => left,
            Err(_) => return None,
        };
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(charges@.take(next as int) =~= charges@); }
    Some(remaining)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn each_charge_is_given_back_once_and_never_more_than_was_charged() {
        assert_eq!((retire(9, &[4, 5]), retire(9, &[4]), retire(9, &[])), (Some(0), Some(5), Some(9)));
        assert_eq!(retire(9, &[4, 6]), None);
    }
}
