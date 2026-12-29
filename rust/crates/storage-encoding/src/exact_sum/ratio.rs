//! A ratio of whole numbers, rounded once to binary64.
//!
//! The Verus area is `exact_sum`. The arithmetic of whole numbers of any size is taken as given (`wide.rs`).

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, exact_sum_model))]
use vstd::{arithmetic::div_mod::{lemma_fundamental_div_mod, lemma_mod_pos_bound}, arithmetic::power2::{lemma2_to64, lemma2_to64_rest, lemma_pow2_adds, lemma_pow2_pos, lemma_pow2_strictly_increases, lemma_pow2_unfold, pow2}, prelude::*};

use super::{nearest::{nearest, Rest}, wide::{at_least, bits, of_halves, quotient, remainder, shifted, Wide}};
#[cfg(all(verus_keep_ghost, exact_sum_model))]
use super::{nearest::{normal, rounds, steps}, state::place_is_a_power, wide::number};
#[cfg(all(verus_keep_ghost, exact_sum_model))]
use rtdb_value::float_bits::{scale, scale_pow2};
#[cfg(all(verus_keep_ghost, exact_sum_model))]
use rtdb_scalar::limbs::{base, low, place};

#[cfg(all(verus_keep_ghost, exact_sum_model))]
verus! {

/// `a - b`, or zero.
pub open spec fn past(a: nat, b: nat) -> nat { if a > b { (a - b) as nat } else { 0 } }

/// Where the bits of two numbers put their ratio: with the smaller one shifted to as many bits, each is less than twice
/// the other.
proof fn ratio_lies(n: int, d: int, n_bits: nat, d_bits: nat)
    requires n_bits > 0, d_bits > 0, pow2((n_bits - 1) as nat) <= n < pow2(n_bits), pow2((d_bits - 1) as nat) <= d < pow2(d_bits),
    ensures
        n * pow2(past(d_bits, n_bits)) < 2 * (d * pow2(past(n_bits, d_bits))),
        d * pow2(past(n_bits, d_bits)) < 2 * (n * pow2(past(d_bits, n_bits))),
{
    let (up, over) = (past(d_bits, n_bits), past(n_bits, d_bits));
    let (a, b) = ((n_bits - 1) as nat, (d_bits - 1) as nat);
    lemma_pow2_unfold(n_bits);
    lemma_pow2_unfold(d_bits);
    lemma_pow2_adds(a, up);
    lemma_pow2_adds(b, over);
    assert(a + up == b + over);
    lemma_pow2_pos(up);
    lemma_pow2_pos(over);
    let (la, lb, fa, fb) = (pow2(a) as int, pow2(b) as int, pow2(up) as int, pow2(over) as int);
    let both = la * fa;
    assert(both == lb * fb);
    assert(both <= n * fa < 2 * both) by (nonlinear_arith) requires la <= n < 2 * la, fa > 0, both == la * fa;
    assert(both <= d * fb < 2 * both) by (nonlinear_arith) requires lb <= d < 2 * lb, fb > 0, both == lb * fb;
}

/// The ratio in units lies below `2^high`, and at half of that or above where `high` is not zero.
proof fn units_lie(n: int, d: int, n_bits: nat, d_bits: nat, up: nat, reaches: bool, high: nat)
    requires
        n > 0, d > 0,
        n * pow2(past(d_bits, n_bits)) < 2 * (d * pow2(past(n_bits, d_bits))),
        d * pow2(past(n_bits, d_bits)) < 2 * (n * pow2(past(d_bits, n_bits))),
        reaches == (n * pow2(past(d_bits, n_bits)) >= d * pow2(past(n_bits, d_bits))),
        high == past(n_bits + up + (if reaches { 1nat } else { 0 }), d_bits),
    ensures
        n * pow2(up) < d * pow2(high),
        high > 0 ==> 2 * (n * pow2(up)) >= d * pow2(high),
{
    let (less, over) = (past(d_bits, n_bits), past(n_bits, d_bits));
    let one = if reaches { 1nat } else { 0nat };
    let (x, y) = (n * pow2(less), d * pow2(over));
    let (fu, fl, whole) = (pow2(up) as int, pow2(less) as int, pow2(over + up + one) as int);
    lemma2_to64(); lemma2_to64_rest();
    lemma_pow2_adds(over, up);
    lemma_pow2_adds(over + up, one);
    lemma_pow2_pos(up);
    lemma_pow2_pos(less);
    lemma_pow2_pos(high);
    let double = if reaches { 2int } else { 1int };
    assert(whole == (pow2(over) * fu) * double);
    assert(d * whole == (y * double) * fu) by (nonlinear_arith) requires whole == (pow2(over) * fu) * double, y == d * pow2(over);
    assert(x * fu < (y * double) * fu && (y * double) * fu <= 2 * (x * fu)) by (nonlinear_arith)
        requires x < y * double, y * double <= 2 * x, fu > 0;
    assert((n * fu) * fl == x * fu) by (nonlinear_arith) requires x == n * fl;
    if over + up + one >= less {
        assert(high == (over + up + one - less) as nat);
        lemma_pow2_adds(high, less);
        assert(high + less == over + up + one);
        let fh = pow2(high) as int;
        assert((d * fh) * fl == d * whole) by (nonlinear_arith) requires whole == fh * fl;
        assert(n * fu < d * fh && d * fh <= 2 * (n * fu)) by (nonlinear_arith)
            requires (n * fu) * fl < (d * fh) * fl, (d * fh) * fl <= 2 * ((n * fu) * fl), fl > 0;
    } else {
        assert(high == 0);
        lemma_pow2_strictly_increases(over + up + one, less);
        assert(n * fu < d) by (nonlinear_arith) requires (n * fu) * fl < d * whole, whole <= fl, d > 0, fl > 0;
        assert(d * pow2(0) == d);
    }
}

/// Whole steps stay whole when both sides are scaled.
proof fn scaled_steps(n: int, d: int, kept: int, rest: Rest, factor: int, all: int, by: int, place: nat)
    requires steps(n, d, kept, 0, rest), factor > 0, by > 0, n * factor == all, d * factor == by * scale(place),
    ensures steps(all, by, kept, place, rest),
{
    assert(scale(0) == 1);
    let (over, step) = (n - kept * d, by * scale(place));
    assert(d * scale(0) == d);
    assert(all - kept * step == over * factor) by (nonlinear_arith) requires n * factor == all, d * factor == step, over == n - kept * d;
    assert(0 <= over * factor < d * factor) by (nonlinear_arith) requires 0 <= over < d, factor > 0;
    assert(2 * over < d ==> 2 * (over * factor) < d * factor) by (nonlinear_arith) requires factor > 0;
    assert(2 * over > d ==> 2 * (over * factor) > d * factor) by (nonlinear_arith) requires factor > 0;
    assert(2 * over == d ==> 2 * (over * factor) == d * factor) by (nonlinear_arith);
}

/// The ratio of `n` and `d`, cut into steps, keeps 53 bits, or fewer in the lowest place.
proof fn kept_bits(n: int, d: int, kept: int, rest: Rest, place: nat, high: nat)
    requires
        n >= 0, steps(n, d, kept, place, rest), place == past(high, 53),
        n < d * pow2(high), high > 0 ==> 2 * n >= d * pow2(high),
    ensures normal(kept, place),
{
    scale_pow2(place);
    lemma_pow2_pos(place);
    lemma2_to64(); lemma2_to64_rest();
    lemma_pow2_adds(32, 21);
    let (step, unit) = (d * scale(place), scale(place) as int);
    let over = n - kept * step;
    assert(kept >= 0) by (nonlinear_arith) requires n == kept * step + over, over < step, step > 0, n >= 0;
    lemma_pow2_adds(place, 53);
    if place > 0 {
        assert(place + 53 == high);
        assert(kept < 0x20_0000_0000_0000 && kept >= 0x10_0000_0000_0000) by (nonlinear_arith)
            requires
                n == kept * step + over, 0 <= over < step, step == d * unit,
                n < d * (unit * 0x20_0000_0000_0000), 2 * n >= d * (unit * 0x20_0000_0000_0000);
    } else {
        assert(scale(0) == 1);
        assert(step == d) by (nonlinear_arith) requires step == d * scale(0), scale(0) == 1;
        assert(pow2(53) == 0x20_0000_0000_0000);
        if high < 53 { lemma_pow2_strictly_increases(high, 53); }
        assert(scale(0) == 1);
        assert(step == d) by (nonlinear_arith) requires step == d * unit, unit == 1;
        assert(kept < 0x20_0000_0000_0000) by (nonlinear_arith)
            requires n == kept * step + over, 0 <= over, step == d, d > 0, n < d * pow2(high), pow2(high) <= 0x20_0000_0000_0000;
    }
}

/// The value of the first `n` digits of 32 bits, the lowest first.
#[verifier::opaque]
pub open spec fn low_halves(halves: Seq<u32>, n: nat) -> int
    decreases n,
{
    if n == 0 { 0 } else { low_halves(halves, (n - 1) as nat) + halves[n - 1] * pow2((32 * (n - 1)) as nat) }
}

pub(crate) proof fn low_halves_reads_its_digits(left: Seq<u32>, right: Seq<u32>, n: nat)
    requires n <= left.len(), n <= right.len(), forall|i: int| 0 <= i < n ==> #[trigger] left[i] == right[i],
    ensures low_halves(left, n) == low_halves(right, n),
    decreases n,
{
    reveal(low_halves);
    if n > 0 { low_halves_reads_its_digits(left, right, (n - 1) as nat); }
}

/// Two digits of 32 bits stand for one limb.
proof fn one_more_limb_in_halves(halves: Seq<u32>, limbs: Seq<u64>, n: nat)
    requires
        halves.len() == 2 * n + 2, n < limbs.len(),
        halves[2 * n as int] + halves[2 * n as int + 1] * 0x1_0000_0000 == limbs[n as int],
        low_halves(halves, 2 * n) == low(limbs, n),
    ensures low_halves(halves, 2 * n + 2) == low(limbs, n + 1),
{
    let (lower, upper, unit) = (halves[2 * n as int] as int, halves[2 * n as int + 1] as int, pow2(64 * n) as int);
    place_is_a_power(n);
    lemma2_to64();
    lemma_pow2_adds(64 * n, 32);
    let one = 2 * n + 1;
    assert((one - 1) as nat == 2 * n && 32 * (one - 1) == 64 * n);
    assert(low_halves(halves, one) == low_halves(halves, 2 * n) + lower * unit) by { reveal(low_halves); }
    let two = 2 * n + 2;
    assert((two - 1) as nat == one && 32 * (two - 1) == 64 * n + 32);
    assert(low_halves(halves, two) == low_halves(halves, one) + upper * pow2(64 * n + 32)) by { reveal(low_halves); }
    assert(lower * unit + upper * (unit * 0x1_0000_0000) == (lower + upper * 0x1_0000_0000) * unit) by (nonlinear_arith);
    assert((n + 1 - 1) as nat == n);
    assert(low(limbs, n + 1) == low(limbs, n) + limbs[n as int] * place(n));
}

}

/// The number in limbs, the lowest first.
#[cfg_attr(all(verus_keep_ghost, exact_sum_model), verus_spec(out =>
    requires N <= 0x1000,
    ensures number(out) == low(limbs@, N as nat),
))]
pub(super) fn of_limbs<const N: usize>(limbs: &[u64; N]) -> Wide {
    let mut halves: Vec<u32> = Vec::with_capacity(2 * N);
    let mut at: usize = 0;
    #[cfg(all(verus_keep_ghost, exact_sum_model))]
    proof! { assert(low_halves(halves@, 0) == 0) by { reveal(low_halves); } }
    #[cfg_attr(all(verus_keep_ghost, exact_sum_model), verus_spec(
        invariant
            N <= 0x1000, at <= N, halves@.len() == 2 * at,
            low_halves(halves@, (2 * at) as nat) == low(limbs@, at as nat),
        decreases N - at,
    ))]
    while at < N {
        let limb = limbs[at];
        #[cfg(all(verus_keep_ghost, exact_sum_model))]
        proof_decl! { let ghost before = halves@; }
        halves.push((limb % 0x1_0000_0000) as u32);
        halves.push((limb / 0x1_0000_0000) as u32);
        #[cfg(all(verus_keep_ghost, exact_sum_model))]
        proof! {
            low_halves_reads_its_digits(before, halves@, (2 * at) as nat);
            one_more_limb_in_halves(halves@, limbs@, at as nat);
        }
        at += 1;
    }
    of_halves(halves.as_slice())
}

/// The quotient, and the rest against half of the divisor.
#[cfg_attr(all(verus_keep_ghost, exact_sum_model), verus_spec(out =>
    requires number(*by) > 0, number(*n) < number(*by) * base(),
    ensures steps(number(*n) as int, number(*by) as int, out.0 as int, 0, out.1),
))]
fn divided(n: &Wide, by: &Wide) -> (u64, Rest) {
    let kept = quotient(n, by);
    let twice = shifted(&remainder(n, by), 1);
    #[cfg(all(verus_keep_ghost, exact_sum_model))]
    proof! {
        let (whole, divisor) = (number(*n) as int, number(*by) as int);
        lemma_fundamental_div_mod(whole, divisor);
        lemma_mod_pos_bound(whole, divisor);
        lemma2_to64();
        assert(scale(0) == 1);
        assert(divisor * scale(0) == divisor);
        let times = whole / divisor;
        assert(kept as int * divisor == divisor * times) by (nonlinear_arith) requires kept as int == times;
        assert(number(twice) == 2 * (whole - kept as int * divisor));
    }
    let rest = if !at_least(&twice, by) { Rest::Less } else if at_least(by, &twice) { Rest::Half } else { Rest::More };
    (kept, rest)
}

/// `numerator * 2^up / denominator` units rounded once to binary64 with ties to even.
#[cfg_attr(all(verus_keep_ghost, exact_sum_model), verus_spec(out =>
    requires 0 < number(*numerator) < pow2(2240), 0 < number(*denominator) < pow2(2240), up <= 1074,
    ensures out <= super::nearest::INFINITE, rounds((number(*numerator) * pow2(up as nat)) as int, number(*denominator) as int, out),
))]
pub(super) fn rounded_ratio(numerator: &Wide, denominator: &Wide, up: u32) -> u64 {
    let (n_bits, d_bits) = (bits(numerator), bits(denominator));
    let (less, over) = (if d_bits > n_bits { d_bits - n_bits } else { 0 }, if n_bits > d_bits { n_bits - d_bits } else { 0 });
    let reaches = at_least(&shifted(numerator, less), &shifted(denominator, over));
    #[cfg(all(verus_keep_ghost, exact_sum_model))]
    proof_decl! {
        let ghost n = number(*numerator) as int;
        let ghost d = number(*denominator) as int;
    }
    #[cfg(all(verus_keep_ghost, exact_sum_model))]
    proof! {
        ratio_lies(n, d, n_bits as nat, d_bits as nat);
        if n_bits > 2240 {
            if n_bits > 2241 { lemma_pow2_strictly_increases(2240, (n_bits - 1) as nat); }
        }
    }
    // One past the place of the highest bit of the ratio in units, and zero below one unit.
    let top = n_bits + up as u64 + if reaches { 1 } else { 0 };
    let high = if top > d_bits { top - d_bits } else { 0 };
    let place = if high > 53 { high - 53 } else { 0 };
    #[cfg(all(verus_keep_ghost, exact_sum_model))]
    proof! {
        units_lie(n, d, n_bits as nat, d_bits as nat, up as nat, reaches, high as nat);
        lemma2_to64(); lemma2_to64_rest();
        lemma_pow2_pos(place as nat);
        lemma_pow2_pos(up as nat);
        lemma_pow2_adds(place as nat, 53);
        lemma_pow2_adds(32, 21);
        if high < 53 { lemma_pow2_strictly_increases(high as nat, 53); }
        assert(n * pow2(up as nat) < (d * pow2(place as nat)) * 0x20_0000_0000_0000) by (nonlinear_arith)
            requires
                n * pow2(up as nat) < d * pow2(high as nat), d > 0,
                pow2(high as nat) <= pow2(place as nat) * 0x20_0000_0000_0000;
        scale_pow2(place as nat);
    }
    let (kept, rest) = if place <= up as u64 {
        let left = up as u64 - place;
        #[cfg(all(verus_keep_ghost, exact_sum_model))]
        proof! {
            lemma_pow2_adds(left as nat, place as nat);
            assert(left as nat + place as nat == up as nat);
            assert(n * pow2(left as nat) < d * 0x20_0000_0000_0000) by (nonlinear_arith)
                requires
                    n * (pow2(left as nat) * pow2(place as nat)) < (d * pow2(place as nat)) * 0x20_0000_0000_0000,
                    pow2(place as nat) > 0;
            assert((n * pow2(left as nat)) * pow2(place as nat) == n * pow2(up as nat)) by (nonlinear_arith)
                requires pow2(up as nat) == pow2(left as nat) * pow2(place as nat);
        }
        let (kept, rest) = divided(&shifted(numerator, left), denominator);
        #[cfg(all(verus_keep_ghost, exact_sum_model))]
        proof! {
            scaled_steps(n * pow2(left as nat), d, kept as int, rest, pow2(place as nat) as int, n * pow2(up as nat), d, place as nat);
        }
        (kept, rest)
    } else {
        let down = place - up as u64;
        #[cfg(all(verus_keep_ghost, exact_sum_model))]
        proof! {
            lemma_pow2_pos(down as nat);
            lemma_pow2_adds(down as nat, up as nat);
            assert(down as nat + up as nat == place as nat);
            assert(n < (d * pow2(down as nat)) * 0x20_0000_0000_0000) by (nonlinear_arith)
                requires
                    n * pow2(up as nat) < (d * (pow2(down as nat) * pow2(up as nat))) * 0x20_0000_0000_0000, pow2(up as nat) > 0;
            assert(d * pow2(down as nat) > 0) by (nonlinear_arith) requires d > 0, pow2(down as nat) > 0;
            assert((d * pow2(down as nat)) * pow2(up as nat) == d * scale(place as nat)) by (nonlinear_arith)
                requires scale(place as nat) == pow2(down as nat) * pow2(up as nat);
        }
        let (kept, rest) = divided(numerator, &shifted(denominator, down));
        #[cfg(all(verus_keep_ghost, exact_sum_model))]
        proof! {
            scaled_steps(n, d * pow2(down as nat), kept as int, rest, pow2(up as nat) as int, n * pow2(up as nat), d, place as nat);
        }
        (kept, rest)
    };
    #[cfg(all(verus_keep_ghost, exact_sum_model))]
    proof! {
        assert(n * pow2(up as nat) >= 0) by (nonlinear_arith) requires n > 0, pow2(up as nat) > 0;
        kept_bits(n * pow2(up as nat), d, kept as int, rest, place as nat, high as nat);
    }
    nearest(kept, place as u32, rest)
}
