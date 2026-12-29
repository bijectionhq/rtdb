//! A number in 64-bit limbs, the lowest first: its sign, its highest and lowest bit, and any 64 bits of it.
//!
//! The Verus area is `exact_sum`. `limbs::low` gives the value.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{
    arithmetic::{div_mod::{lemma_div_denominator, lemma_fundamental_div_mod, lemma_mod_pos_bound}, power2::{lemma2_to64, lemma_pow2_adds, lemma_pow2_pos, lemma_pow2_unfold, pow2}},
    bits::{lemma_u128_shr_is_div, lemma_u64_shr_is_div, lemma_u64_shl_is_mul},
    prelude::*,
};

use super::nearest::{nearest, Rest};
use super::state::{take_limb, LIMBS};
#[cfg(verus_keep_ghost)]
use super::{
    nearest::{normal, rounds, steps},
    state::{one_more_limb, place_is_a_power, signed},
};
#[cfg(verus_keep_ghost)]
use rtdb_scalar::limbs::{base, low, low_is_below_its_place, low_reads_its_limbs, place};
#[cfg(verus_keep_ghost)]
use rtdb_value::float_bits::{scale, scale_pow2};

#[cfg(verus_keep_ghost)]
verus! {

/// The value of the limbs.
pub open spec fn value(limbs: [u64; LIMBS]) -> int { low(limbs@, LIMBS as nat) }

/// The limbs from `from` up to `n`, as a number of their own.
#[verifier::opaque]
pub open spec fn tail(limbs: Seq<u64>, from: nat, n: nat) -> int
    decreases n,
{
    if n <= from { 0 } else { tail(limbs, from, (n - 1) as nat) + limbs[n - 1] * place((n - 1 - from) as nat) }
}

proof fn place_adds(a: nat, b: nat)
    ensures place(a + b) == place(a) * place(b),
    decreases b,
{
    if b > 0 {
        place_adds(a, (b - 1) as nat);
        assert((a + b - 1) as nat == a + (b - 1) as nat);
        assert(place(a) * (place((b - 1) as nat) * base()) == (place(a) * place((b - 1) as nat)) * base()) by (nonlinear_arith);
    } else {
        assert(a + b == a);
        assert(place(0) == 1);
    }
}

pub proof fn split_at(limbs: Seq<u64>, from: nat, n: nat)
    requires from <= n <= limbs.len(),
    ensures low(limbs, n) == low(limbs, from) + tail(limbs, from, n) * place(from), tail(limbs, from, n) >= 0,
    decreases n,
{
    reveal(tail);
    if n > from {
        let before = (n - 1) as nat;
        split_at(limbs, from, before);
        let up = (before - from) as nat;
        place_adds(from, up);
        assert(from + up == before);
        place_is_a_power(up);
        assert((tail(limbs, from, before) + limbs[n - 1] * place(up)) * place(from)
            == tail(limbs, from, before) * place(from) + limbs[n - 1] * (place(from) * place(up))) by (nonlinear_arith);
        assert(limbs[n - 1] * place(up) >= 0) by (nonlinear_arith) requires limbs[n - 1] >= 0, place(up) > 0;
    }
}

/// What lies below bit `position`.
pub open spec fn under(limbs: Seq<u64>, position: nat) -> int {
    low(limbs, position / 64) + (limbs[(position / 64) as int] as int % pow2(position % 64) as int) * place(position / 64)
}

/// Two divisions of one number have one quotient and one rest.
pub proof fn one_division(d: int, q: int, r: int, other_q: int, other_r: int)
    requires q * d + r == other_q * d + other_r, 0 <= r < d, 0 <= other_r < d,
    ensures q == other_q, r == other_r,
{
    assert((q - other_q) * d == other_r - r) by (nonlinear_arith) requires q * d + r == other_q * d + other_r;
    assert(q == other_q) by (nonlinear_arith) requires (q - other_q) * d == other_r - r, -d < other_r - r < d;
}

/// The number is `above * 2^64 + out` at `position`, and `under` it.
pub open spec fn shows(limbs: Seq<u64>, position: nat, above: int, out: u64) -> bool {
    &&& above >= 0
    &&& 0 <= under(limbs, position) < pow2(position)
    &&& low(limbs, LIMBS as nat) == (above * base() + out) * pow2(position) + under(limbs, position)
}

}

/// The number with its sign changed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        low(limbs@, N as nat) > 0 ==> low(out@, N as nat) == place(N as nat) - low(limbs@, N as nat),
        low(limbs@, N as nat) == 0 ==> low(out@, N as nat) == 0,
))]
pub(super) fn negated<const N: usize>(limbs: [u64; N]) -> [u64; N] {
    let mut out = [0u64; N];
    let mut borrow = false;
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= N, out@.len() == N, limbs@.len() == N,
            low(out@, i as nat) - (if borrow { 1int } else { 0int }) * place(i as nat) == -low(limbs@, i as nat),
        decreases N - i,
    ))]
    while i < N {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = out@;
            let ghost held = if borrow { 1int } else { 0int };
        }
        let (limb, next) = take_limb(0, limbs[i], borrow);
        out[i] = limb;
        borrow = next;
        #[cfg(verus_keep_ghost)]
        proof! {
            low_reads_its_limbs(out@, before, i as nat);
            one_more_limb(
                low(before, i as nat), limb as int, 0, limbs@[i as int] as int, held, if next { 1int } else { 0int }, -1,
                place(i as nat), 0, low(limbs@, i as nat),
            );
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        low_is_below_its_place(limbs@, N as nat);
        low_is_below_its_place(out@, N as nat);
    }
    out
}

/// Whether the two's complement number is negative, and its magnitude.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures signed(limbs@) == if out.0 { -value(out.1) } else { value(out.1) }, out.0 ==> value(out.1) > 0, value(out.1) >= 0,
))]
pub(super) fn magnitude(limbs: [u64; LIMBS]) -> (bool, [u64; LIMBS]) {
    let negative = limbs[LIMBS - 1] >= 0x8000_0000_0000_0000;
    #[cfg(verus_keep_ghost)]
    proof! {
        let last = (LIMBS - 1) as nat;
        let (rest, top, unit) = (low(limbs@, last), limbs@[last as int] as int, place(last));
        low_is_below_its_place(limbs@, last);
        low_is_below_its_place(limbs@, LIMBS as nat);
        assert(place(LIMBS as nat) == unit * base());
        assert(negative == (2 * (rest + top * unit) >= unit * base())) by (nonlinear_arith)
            requires 0 <= rest < unit, negative == (top >= 0x8000_0000_0000_0000), base() == 0x1_0000_0000_0000_0000;
    }
    (negative, if negative { negated(limbs) } else { limbs })
}

/// The place of the highest bit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires word > 0,
    ensures out < 64, pow2(out as nat) <= word < pow2(out as nat + 1),
))]
fn highest_of(word: u64) -> u32 {
    let mut left = word;
    let mut out = 0u32;
    let mut half = 32u32;
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma2_to64();
        lemma_fundamental_div_mod(word as int, 1);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            half == 32 || half == 16 || half == 8 || half == 4 || half == 2 || half == 1 || half == 0,
            left > 0, word > 0,
            out + 2 * half <= 64, half == 0 ==> out < 64,
            left < pow2(if half == 0 { 1 } else { 2 * half as nat }),
            left as int == word as int / pow2(out as nat) as int,
        decreases half,
    ))]
    while half > 0 {
        let up = left >> half;
        #[cfg(verus_keep_ghost)]
        proof! {
            let (h, o) = (half as nat, out as nat);
            lemma2_to64();
            lemma_u64_shr_is_div(left, half as u64);
            lemma_pow2_pos(h);
            lemma_pow2_pos(o);
            lemma_pow2_adds(h, h);
            lemma_pow2_adds(o, h);
            lemma_div_denominator(word as int, pow2(o) as int, pow2(h) as int);
            lemma_fundamental_div_mod(left as int, pow2(h) as int);
            lemma_mod_pos_bound(left as int, pow2(h) as int);
            assert(up < pow2(h)) by (nonlinear_arith)
                requires left == pow2(h) * up + left as int % pow2(h) as int, left as int % pow2(h) as int >= 0,
                    left < pow2(h) * pow2(h), pow2(h) > 0;
        }
        if up != 0 {
            left = up;
            out += half;
        }
        half /= 2;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma2_to64();
        lemma_pow2_pos(out as nat);
        lemma_pow2_unfold(out as nat + 1);
        lemma_fundamental_div_mod(word as int, pow2(out as nat) as int);
        lemma_mod_pos_bound(word as int, pow2(out as nat) as int);
        assert(left == 1);
        assert(pow2(out as nat) as int * (word as int / pow2(out as nat) as int) == pow2(out as nat)) by (nonlinear_arith)
            requires word as int / pow2(out as nat) as int == 1;
    }
    out
}

/// The place of the highest bit of the number, and `None` for zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None ==> value(*limbs) == 0,
        out matches Some(high) ==> high < 2240 && pow2(high as nat) <= value(*limbs) < pow2(high as nat + 1),
))]
pub(super) fn highest(limbs: &[u64; LIMBS]) -> Option<u32> {
    let mut i = LIMBS;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= LIMBS, limbs@.len() == LIMBS, low(limbs@, LIMBS as nat) == low(limbs@, i as nat),
        decreases i,
    ))]
    while i > 0 {
        i -= 1;
        let limb = limbs[i];
        if limb != 0 {
            let high = highest_of(limb);
            #[cfg(verus_keep_ghost)]
            proof! {
                let unit = place(i as nat);
                place_is_a_power(i as nat);
                low_is_below_its_place(limbs@, i as nat);
                lemma_pow2_adds(high as nat, 64 * i as nat);
                lemma_pow2_adds(high as nat + 1, 64 * i as nat);
                assert(high as nat + 64 * i as nat == (i * 64 + high) as nat);
                assert(high as nat + 1 + 64 * i as nat == (i * 64 + high) as nat + 1);
                let (rest, more) = (low(limbs@, i as nat), pow2(high as nat + 1) as int);
                assert(pow2(high as nat) * unit <= rest + limb * unit < more * unit) by (nonlinear_arith)
                    requires 0 <= rest < unit, pow2(high as nat) <= limb, limb + 1 <= more;
            }
            return Some(i as u32 * 64 + high);
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(limb * place(i as nat) == 0) by (nonlinear_arith) requires limb == 0; }
    }
    None
}

/// The 64 bits from `position` up.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires position < 2240,
    ensures exists|above: int| #[trigger] shows(limbs@, position as nat, above, out),
))]
pub(super) fn window(limbs: &[u64; LIMBS], position: u32) -> u64 {
    let (index, offset) = ((position / 64) as usize, position % 64);
    let this = limbs[index];
    let next = if index + 1 < LIMBS { limbs[index + 1] } else { 0 };
    let joined = next as u128 * 0x1_0000_0000_0000_0000 + this as u128;
    let moved = joined >> offset;
    #[cfg(verus_keep_ghost)]
    proof! {
        let (all, at, o) = (LIMBS as nat, index as nat, offset as nat);
        let (unit, small, wide) = (place(at), pow2(o) as int, pow2((64 - o) as nat) as int);
        lemma2_to64();
        lemma_u128_shr_is_div(joined, offset as u128);
        lemma_pow2_pos(o);
        lemma_pow2_pos((64 - o) as nat);
        lemma_pow2_adds(o, (64 - o) as nat);
        assert(o + (64 - o) as nat == 64);
        place_is_a_power(at);
        lemma_pow2_adds(o, 64 * at);
        assert(o + 64 * at == position as nat);
        lemma_fundamental_div_mod(joined as int, small);
        lemma_mod_pos_bound(joined as int, small);
        lemma_fundamental_div_mod(this as int, small);
        lemma_mod_pos_bound(this as int, small);
        low_is_below_its_place(limbs@, at);
        // The bits below the offset are those of this limb alone.
        let rest = this as int % small;
        assert(joined as int == (next * wide + this as int / small) * small + rest) by (nonlinear_arith)
            requires joined == next * base() + this, base() == small * wide, this as int == small * (this as int / small) + rest;
        assert(joined as int == moved * small + joined as int % small) by (nonlinear_arith)
            requires joined as int == small * moved + joined as int % small;
        one_division(small, moved as int, joined as int % small, next * wide + this as int / small, rest);
        // What stands above the two limbs.
        let far = if at + 2 <= all { tail(limbs@, at + 2, all) } else { 0 };
        assert(place(at + 1) == unit * base());
        assert(low(limbs@, at + 1) == low(limbs@, at) + this * unit);
        if at + 2 <= all {
            split_at(limbs@, at + 2, all);
            assert(place(at + 2) == unit * base() * base());
            assert(low(limbs@, at + 2) == low(limbs@, at + 1) + next * (unit * base()));
        }
        let under_it = low(limbs@, at) + rest * unit;
        let out = (moved as u64) as int;
        let over = (moved >> 64) as int;
        assert(moved == (moved as u64) as u128 + (moved >> 64) * 0x1_0000_0000_0000_0000u128) by (bit_vector);
        let above = over + far * wide;
        assert(low(limbs@, all) == low(limbs@, at) + joined * unit + far * (unit * base() * base())) by (nonlinear_arith)
            requires
                joined == next * base() + this,
                low(limbs@, all) == low(limbs@, at) + this * unit + next * (unit * base()) + far * (unit * base() * base());
        assert(low(limbs@, all) == (above * base() + out) * (small * unit) + under_it) by (nonlinear_arith)
            requires
                low(limbs@, all) == low(limbs@, at) + joined * unit + far * (unit * base() * base()),
                joined == moved * small + rest, moved == out + over * base(), base() == small * wide,
                above == over + far * wide, under_it == low(limbs@, at) + rest * unit;
        assert(0 <= under_it < small * unit) by (nonlinear_arith)
            requires under_it == low(limbs@, at) + rest * unit, 0 <= low(limbs@, at) < unit, 0 <= rest <= small - 1;
        assert(above >= 0) by (nonlinear_arith) requires above == over + far * wide, over >= 0, far >= 0, wide > 0;
        assert(shows(limbs@, position as nat, above, moved as u64));
    }
    moved as u64
}

/// Whether any bit below `position` is set.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires position < 2240,
    ensures out == (under(limbs@, position as nat) != 0),
))]
fn any_under(limbs: &[u64; LIMBS], position: u32) -> bool {
    let (index, offset) = ((position / 64) as usize, position % 64);
    let step = 1u64 << offset;
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma2_to64();
        lemma_pow2_pos(offset as nat);
        vstd::arithmetic::power2::lemma_pow2_strictly_increases(offset as nat, 64);
        lemma_u64_shl_is_mul(1, offset as u64);
        assert(step == pow2(offset as nat));
    }
    let part = limbs[index] % step;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(position as nat / 64 == index && position as nat % 64 == offset);
        place_is_a_power(index as nat);
        low_is_below_its_place(limbs@, index as nat);
        assert(part * place(index as nat) >= 0 && (part > 0 ==> part * place(index as nat) > 0) && (part == 0 ==> part * place(index as nat) == 0))
            by (nonlinear_arith) requires part >= 0, place(index as nat) > 0;
    }
    if part != 0 { return true; }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= index, index < LIMBS, limbs@.len() == LIMBS, low(limbs@, i as nat) == 0,
            under(limbs@, position as nat) == low(limbs@, index as nat),
        decreases index - i,
    ))]
    while i < index {
        if limbs[i] != 0 {
            #[cfg(verus_keep_ghost)]
            proof! {
                split_at(limbs@, i as nat + 1, index as nat);
                place_is_a_power(i as nat);
                place_is_a_power(i as nat + 1);
                assert(limbs@[i as int] * place(i as nat) > 0) by (nonlinear_arith) requires limbs@[i as int] > 0, place(i as nat) > 0;
                assert(tail(limbs@, i as nat + 1, index as nat) * place(i as nat + 1) >= 0) by (nonlinear_arith)
                    requires tail(limbs@, i as nat + 1, index as nat) >= 0, place(i as nat + 1) > 0;
            }
            return true;
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(limbs@[i as int] * place(i as nat) == 0) by (nonlinear_arith) requires limbs@[i as int] == 0; }
        i += 1;
    }
    false
}

/// The number of units rounded once to binary64, without a sign.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= super::nearest::INFINITE, value(*limbs) == 0 ==> out == 0, value(*limbs) > 0 ==> rounds(value(*limbs), 1, out),
))]
pub(super) fn rounded(limbs: &[u64; LIMBS]) -> u64 {
    let high = match highest(limbs) {
        Some(high) => high,
        None => return 0,
    };
    #[cfg(verus_keep_ghost)]
    proof! { lemma2_to64(); lemma_pow2_adds(32, 21); lemma_pow2_adds(32, 20); lemma_pow2_pos(high as nat); }
    if high < 53 {
        let kept = limbs[0];
        #[cfg(verus_keep_ghost)]
        proof! {
            // The value fits the lowest limb.
            if high as nat + 1 < 53 { vstd::arithmetic::power2::lemma_pow2_strictly_increases(high as nat + 1, 53); }
            split_at(limbs@, 1, LIMBS as nat);
            reveal_with_fuel(low, 2);
            reveal_with_fuel(place, 2);
            assert(place(0) == 1 && place(1) == base());
            assert(low(limbs@, 1) == kept);
            assert(tail(limbs@, 1, LIMBS as nat) == 0) by (nonlinear_arith)
                requires kept + tail(limbs@, 1, LIMBS as nat) * base() < 0x20_0000_0000_0000, tail(limbs@, 1, LIMBS as nat) >= 0, kept >= 0,
                    base() == 0x1_0000_0000_0000_0000;
            assert(scale(0) == 1);
            assert(steps(value(*limbs), 1, kept as int, 0, Rest::Less));
        }
        return nearest(kept, 0, Rest::Less);
    }
    let place_of_kept = high - 52;
    let at = place_of_kept - 1;
    // One bit more than is kept, which says on which side of half a step the rest lies.
    let bits = window(limbs, at);
    let rest = if bits % 2 == 0 { Rest::Less } else if any_under(limbs, at) { Rest::More } else { Rest::Half };
    #[cfg(verus_keep_ghost)]
    proof! {
        let above = choose|above: int| #[trigger] shows(limbs@, at as nat, above, bits);
        let (total, unit, past) = (value(*limbs), pow2(at as nat) as int, under(limbs@, at as nat));
        lemma_pow2_pos(at as nat);
        lemma_pow2_adds(53, at as nat);
        lemma_pow2_adds(54, at as nat);
        lemma_pow2_adds(32, 22);
        assert(53 + at as nat == high as nat);
        assert(54 + at as nat == high as nat + 1);
        assert(above == 0 && 0x20_0000_0000_0000 <= bits < 0x40_0000_0000_0000) by (nonlinear_arith)
            requires
                total == (above * base() + bits) * unit + past, 0 <= past < unit, above >= 0, bits >= 0,
                0x20_0000_0000_0000 * unit <= total < 0x40_0000_0000_0000 * unit, base() == 0x1_0000_0000_0000_0000;
        scale_pow2(place_of_kept as nat);
        lemma_pow2_unfold(place_of_kept as nat);
        let kept = (bits / 2) as int;
        assert(total == (2 * kept + bits % 2) * unit + past);
        assert(total - kept * (1 * (2 * unit)) == (bits % 2) * unit + past) by (nonlinear_arith)
            requires total == (2 * kept + bits % 2) * unit + past;
        assert(bits % 2 == 0 ==> (bits % 2) * unit == 0) by (nonlinear_arith);
        assert(bits % 2 == 1 ==> (bits % 2) * unit == unit) by (nonlinear_arith);
        assert(steps(total, 1, kept, place_of_kept as nat, rest));
        assert(normal(kept, place_of_kept as nat));
    }
    nearest(bits / 2, place_of_kept, rest)
}
