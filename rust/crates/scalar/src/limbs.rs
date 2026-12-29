//! The number that limbs of 64 bits write, the lowest limb first, for the proofs over wide integers.
//!
//! [`low`] is the value of the first `n` limbs. Its two lemmas go by induction on `n`: the value is below the weight of
//! the next limb, and it depends on those limbs alone. The only quantified statement is the premise of
//! [`low_reads_its_limbs`], triggered on the limbs of the left number. The module holds nothing outside a proof.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn base() -> int { 0x1_0000_0000_0000_0000 }

/// The weight of limb `n`.
pub open spec fn place(n: nat) -> int
    decreases n,
{
    if n == 0 { 1 } else { place((n - 1) as nat) * base() }
}

/// The value of the first `n` limbs.
pub open spec fn low(limbs: Seq<u64>, n: nat) -> int
    decreases n,
{
    if n == 0 { 0 } else { low(limbs, (n - 1) as nat) + limbs[n - 1] * place((n - 1) as nat) }
}

pub proof fn low_is_below_its_place(limbs: Seq<u64>, n: nat)
    requires n <= limbs.len(),
    ensures 0 <= low(limbs, n) < place(n),
    decreases n,
{
    if n == 1 {
        assert(low(limbs, 1) == limbs[0]) by { reveal_with_fuel(low, 2); }
        assert(place(1) == base()) by { reveal_with_fuel(place, 2); }
    } else if n > 1 {
        let before = (n - 1) as nat;
        low_is_below_its_place(limbs, before);
        assert(0 <= limbs[n - 1] * place(before) <= (base() - 1) * place(before)) by (nonlinear_arith)
            requires 0 <= limbs[n - 1] <= base() - 1, place(before) > 0;
        assert((base() - 1) * place(before) + place(before) == place(before) * base()) by (nonlinear_arith);
    }
}

pub proof fn low_reads_its_limbs(left: Seq<u64>, right: Seq<u64>, n: nat)
    requires n <= left.len(), n <= right.len(), forall|i: int| 0 <= i < n ==> #[trigger] left[i] == right[i],
    ensures low(left, n) == low(right, n),
    decreases n,
{
    if n > 0 { low_reads_its_limbs(left, right, (n - 1) as nat); }
}

}
