//! Whole numbers of 640 bits without a sign, for the operators over decimals.
//!
//! A step answers with the exact number, or with nothing where 640 bits do not hold it. No step wraps or rounds. Nothing
//! here divides: whoever divides shows quotient and rest, and [`divides`] says whether they are the ones.
//! `verification/verus/decimal_row` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use rtdb_value::{limbs::{base, low, low_is_below_its_place, low_reads_its_limbs, place}, tens::{tens, tens_rise}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The limbs of a number, the lowest first.
pub type Wide = [u64; 10];

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn value(limbs: Wide) -> int { low(limbs@, 10) }

/// The least number that 640 bits do not hold.
pub open spec fn room() -> int { place(10) }

/// The limbs from `n` up, as a number of their own.
pub open spec fn above(limbs: Seq<u64>, n: nat) -> int
    decreases 10 - n,
{
    if n >= 10 { 0 } else { limbs[n as int] + base() * above(limbs, n + 1) }
}

/// `by` more decimal places, or none for a `by` below one.
pub open spec fn up(by: int) -> int { if by > 0 { tens(by as nat) } else { 1 } }

/// `quotient` and `rest` are what a division gives.
pub open spec fn is_division(dividend: int, divisor: int, quotient: int, rest: int) -> bool {
    dividend == quotient * divisor + rest && 0 <= rest < divisor
}

pub proof fn above_is_no_less_than_zero(limbs: Seq<u64>, n: nat)
    requires limbs.len() == 10,
    ensures above(limbs, n) >= 0,
    decreases 10 - n,
{
    if n < 10 { above_is_no_less_than_zero(limbs, n + 1); }
}

/// A number is its first `n` limbs beside the rest.
pub proof fn split(limbs: Seq<u64>, n: nat)
    requires limbs.len() == 10, n <= 10,
    ensures low(limbs, 10) == low(limbs, n) + place(n) * above(limbs, n),
    decreases 10 - n,
{
    if n < 10 {
        split(limbs, n + 1);
        let (limb, unit, rest) = (limbs[n as int] as int, place(n), above(limbs, n + 1));
        assert(low(limbs, n + 1) == low(limbs, n) + limb * unit);
        assert(place(n + 1) == unit * base());
        assert(limb * unit + (unit * base()) * rest == unit * (limb + base() * rest)) by (nonlinear_arith);
    } else {
        assert(place(n) * 0 == 0);
    }
}

/// Limbs of zero add nothing.
pub proof fn zeros_above(limbs: Seq<u64>, from: nat, n: nat)
    requires from <= n <= limbs.len(), forall|i: int| from <= i < n ==> limbs[i] == 0,
    ensures low(limbs, n) == low(limbs, from),
    decreases n,
{
    if n > from {
        zeros_above(limbs, from, (n - 1) as nat);
        assert(0 * place((n - 1) as nat) == 0);
    }
}

pub proof fn places_rise(a: nat, b: nat)
    requires a <= b,
    ensures 1 <= place(a) <= place(b), a < b ==> place(a) * base() <= place(b),
    decreases b,
{
    if a < b {
        places_rise(a, (b - 1) as nat);
        assert(place(b) == place((b - 1) as nat) * base());
        assert(place(a) * base() <= place((b - 1) as nat) * base()) by (nonlinear_arith)
            requires place(a) <= place((b - 1) as nat);
        assert(place(a) <= place(a) * base()) by (nonlinear_arith) requires place(a) >= 1;
    } else if b > 0 {
        places_rise((a - 1) as nat, (b - 1) as nat);
        assert(place(b) >= 1) by (nonlinear_arith) requires place(b) == place((b - 1) as nat) * base(), place((b - 1) as nat) >= 1;
    }
}

proof fn tens_add(a: nat, b: nat)
    ensures tens(a + b) == tens(a) * tens(b),
    decreases b,
{
    if b > 0 {
        tens_add(a, (b - 1) as nat);
        assert((a + b - 1) as nat == a + (b - 1) as nat);
        assert(tens(a) * (10 * tens((b - 1) as nat)) == 10 * (tens(a) * tens((b - 1) as nat))) by (nonlinear_arith);
    } else {
        assert(tens(a) * 1 == tens(a));
    }
}

/// One more limb of a sum at weight `unit`: `held` came in and `next` goes on.
proof fn one_more_limb(digit: int, next: int, a: int, b: int, held: int, unit: int)
    requires digit + next * base() == a + b + held,
    ensures digit * unit + next * (unit * base()) == a * unit + b * unit + held * unit,
{
    assert((digit + next * base()) * unit == digit * unit + next * (unit * base())) by (nonlinear_arith);
    assert((a + b + held) * unit == a * unit + b * unit + held * unit) by (nonlinear_arith);
}

}

/// A small number.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures value(out) == number))]
pub fn of(number: u64) -> Wide {
    let out = [number, 0, 0, 0, 0, 0, 0, 0, 0, 0];
    #[cfg(verus_keep_ghost)]
    proof! {
        zeros_above(out@, 1, 10);
        assert(low(out@, 1) == low(out@, 0) + number * place(0));
        assert(number * 1 == number);
    }
    out
}

/// `limbs * factor + more`, or none past 640 bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(result) ==> value(result) == value(*limbs) * factor + more,
    out is None ==> value(*limbs) * factor + more >= room(),
))]
pub fn times_plus(limbs: &Wide, factor: u64, more: u64) -> Option<Wide> {
    let mut out: Wide = [0u64; 10];
    let mut carry = more;
    let mut i = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(0 * factor == 0 && more * place(0) == more) by (nonlinear_arith) requires place(0) == 1; }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= 10, out@.len() == 10, limbs@.len() == 10,
            low(out@, i as nat) + carry * place(i as nat) == low(limbs@, i as nat) * factor + more,
        decreases 10 - i,
    ))]
    while i < 10 {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = out@;
            let ghost held = carry;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(limbs@[i as int] * factor <= 0xffff_ffff_ffff_ffff * 0xffff_ffff_ffff_ffff) by (nonlinear_arith)
                requires limbs@[i as int] <= 0xffff_ffff_ffff_ffff, factor <= 0xffff_ffff_ffff_ffff;
        }
        let wide = limbs[i] as u128 * factor as u128 + carry as u128;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(wide == (wide as u64) as u128 + ((wide >> 64) as u64) as u128 * 0x1_0000_0000_0000_0000u128) by (bit_vector);
        }
        out[i] = wide as u64;
        carry = (wide >> 64) as u64;
        #[cfg(verus_keep_ghost)]
        proof! {
            let (unit, limb, digit) = (place(i as nat), limbs@[i as int] as int, out@[i as int] as int);
            low_reads_its_limbs(out@, before, i as nat);
            assert(place(i as nat + 1) == unit * base());
            assert(low(out@, i as nat + 1) == low(out@, i as nat) + digit * unit);
            assert(low(limbs@, i as nat + 1) == low(limbs@, i as nat) + limb * unit);
            assert(digit + carry * base() == limb * factor + held);
            assert((digit + carry * base()) * unit == digit * unit + carry * (unit * base())) by (nonlinear_arith);
            assert((limb * factor + held) * unit == (limb * unit) * factor + held * unit) by (nonlinear_arith);
            assert((low(limbs@, i as nat) + limb * unit) * factor == low(limbs@, i as nat) * factor + (limb * unit) * factor)
                by (nonlinear_arith);
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        low_is_below_its_place(out@, 10);
        if carry == 0 {
            assert(carry * place(10) == 0) by (nonlinear_arith) requires carry == 0;
        } else {
            assert(carry * place(10) >= place(10)) by (nonlinear_arith) requires carry >= 1, place(10) > 0;
        }
    }
    if carry == 0 { Some(out) } else { None }
}

/// `left + right`, or none past 640 bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(result) ==> value(result) == value(*left) + value(*right),
    out is None ==> value(*left) + value(*right) >= room(),
))]
pub fn sum(left: &Wide, right: &Wide) -> Option<Wide> {
    let mut out: Wide = [0u64; 10];
    let mut carry = 0u64;
    let mut i = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(0 * place(0) == 0); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= 10, carry <= 1, out@.len() == 10, left@.len() == 10, right@.len() == 10,
            low(out@, i as nat) + carry * place(i as nat) == low(left@, i as nat) + low(right@, i as nat),
        decreases 10 - i,
    ))]
    while i < 10 {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = out@;
            let ghost held = carry;
        }
        let wide = left[i] as u128 + right[i] as u128 + carry as u128;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(wide == (wide as u64) as u128 + ((wide >> 64) as u64) as u128 * 0x1_0000_0000_0000_0000u128) by (bit_vector);
        }
        out[i] = wide as u64;
        carry = (wide >> 64) as u64;
        #[cfg(verus_keep_ghost)]
        proof! {
            let unit = place(i as nat);
            low_reads_its_limbs(out@, before, i as nat);
            assert(place(i as nat + 1) == unit * base());
            assert(low(out@, i as nat + 1) == low(out@, i as nat) + out@[i as int] * unit);
            assert(low(left@, i as nat + 1) == low(left@, i as nat) + left@[i as int] * unit);
            assert(low(right@, i as nat + 1) == low(right@, i as nat) + right@[i as int] * unit);
            one_more_limb(out@[i as int] as int, carry as int, left@[i as int] as int, right@[i as int] as int, held as int, unit);
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        low_is_below_its_place(out@, 10);
        assert(carry == 0 ==> carry * place(10) == 0) by (nonlinear_arith);
        assert(carry == 1 ==> carry * place(10) == place(10)) by (nonlinear_arith);
    }
    if carry == 0 { Some(out) } else { None }
}

/// `left - right`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires value(*left) >= value(*right),
    ensures value(out) == value(*left) - value(*right),
))]
pub fn difference(left: &Wide, right: &Wide) -> Wide {
    let mut out: Wide = [0u64; 10];
    let mut borrow = 0u64;
    let mut i = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(0 * place(0) == 0); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= 10, borrow <= 1, out@.len() == 10, left@.len() == 10, right@.len() == 10,
            low(out@, i as nat) + low(right@, i as nat) == low(left@, i as nat) + borrow * place(i as nat),
        decreases 10 - i,
    ))]
    while i < 10 {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = out@;
            let ghost held = borrow;
        }
        let wide = left[i] as u128 + 0x1_0000_0000_0000_0000 - right[i] as u128 - borrow as u128;
        let kept = (wide >> 64) as u64;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(wide == (wide as u64) as u128 + ((wide >> 64) as u64) as u128 * 0x1_0000_0000_0000_0000u128) by (bit_vector);
            assert(kept <= 1);
        }
        out[i] = wide as u64;
        borrow = 1 - kept;
        #[cfg(verus_keep_ghost)]
        proof! {
            let (unit, a, b, digit) = (place(i as nat), left@[i as int] as int, right@[i as int] as int, out@[i as int] as int);
            low_reads_its_limbs(out@, before, i as nat);
            assert(place(i as nat + 1) == unit * base());
            assert(low(out@, i as nat + 1) == low(out@, i as nat) + digit * unit);
            assert(low(left@, i as nat + 1) == low(left@, i as nat) + a * unit);
            assert(low(right@, i as nat + 1) == low(right@, i as nat) + b * unit);
            assert(digit + b + held == a + borrow * base());
            assert((digit + b + held) * unit == digit * unit + b * unit + held * unit) by (nonlinear_arith);
            assert((a + borrow * base()) * unit == a * unit + borrow * (unit * base())) by (nonlinear_arith);
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        low_is_below_its_place(out@, 10);
        assert(borrow == 0 ==> borrow * place(10) == 0) by (nonlinear_arith);
        assert(borrow == 1 ==> borrow * place(10) == place(10)) by (nonlinear_arith);
    }
    out
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (value(*left) >= value(*right))))]
pub fn at_least(left: &Wide, right: &Wide) -> bool {
    let mut i = 10usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= 10, left@.len() == 10, right@.len() == 10,
            value(*left) - value(*right) == low(left@, i as nat) - low(right@, i as nat),
        decreases i,
    ))]
    while i > 0 {
        i -= 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            let (unit, a, b) = (place(i as nat), left@[i as int] as int, right@[i as int] as int);
            low_is_below_its_place(left@, i as nat);
            low_is_below_its_place(right@, i as nat);
            assert(low(left@, i as nat + 1) == low(left@, i as nat) + a * unit);
            assert(low(right@, i as nat + 1) == low(right@, i as nat) + b * unit);
            assert(a > b ==> a * unit >= b * unit + unit) by (nonlinear_arith) requires unit > 0;
            assert(b > a ==> b * unit >= a * unit + unit) by (nonlinear_arith) requires unit > 0;
        }
        if left[i] != right[i] { return left[i] > right[i]; }
    }
    true
}

/// `left * right`, or none past 640 bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(result) ==> value(result) == value(*left) * value(*right),
    out is None ==> value(*left) * value(*right) >= room(),
))]
pub fn product(left: &Wide, right: &Wide) -> Option<Wide> {
    let mut i = 10usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= 10, right@.len() == 10, above(right@, i as nat) == 0,
        decreases i,
    ))]
    while i > 0 && right[i - 1] == 0 {
        i -= 1;
        #[cfg(verus_keep_ghost)]
        proof! { assert(above(right@, i as nat) == right@[i as int] + base() * above(right@, i as nat + 1)); assert(base() * 0 == 0); }
    }
    let mut out = of(0);
    #[cfg(verus_keep_ghost)]
    proof! {
        low_is_below_its_place(left@, 10);
        assert(value(*left) * 0 == 0);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= 10, right@.len() == 10, value(*left) >= 0,
            value(out) == value(*left) * above(right@, i as nat),
        decreases i,
    ))]
    while i > 0 {
        i -= 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            let (all, was, limb, more) = (value(*left), value(out), right@[i as int] as int, above(right@, i as nat + 1));
            above_is_no_less_than_zero(right@, i as nat + 1);
            above_is_no_less_than_zero(right@, i as nat);
            assert(above(right@, i as nat) == limb + base() * more);
            assert(all * (limb + base() * more) == all * limb + (all * more) * base()) by (nonlinear_arith);
            assert(was >= 0) by (nonlinear_arith) requires was == all * more, all >= 0, more >= 0;
            assert(all * limb >= 0) by (nonlinear_arith) requires all >= 0, limb >= 0;
            assert((was * 0x1_0000_0000) * 0x1_0000_0000 == was * base()) by (nonlinear_arith);
            assert(was * 0x1_0000_0000 <= was * base()) by (nonlinear_arith) requires was >= 0;
            split(right@, i as nat);
            low_is_below_its_place(right@, i as nat);
            let (part, whole) = (above(right@, i as nat), value(*right));
            assert(whole >= part) by (nonlinear_arith)
                requires whole == low(right@, i as nat) + place(i as nat) * part, low(right@, i as nat) >= 0, place(i as nat) >= 1, part >= 0;
            assert(all * whole >= all * part) by (nonlinear_arith) requires whole >= part, all >= 0;
        }
        let half = match times_plus(&out, 0x1_0000_0000, 0) { Some(half) => half, None => return None };
        let lifted = match times_plus(&half, 0x1_0000_0000, 0) { Some(lifted) => lifted, None => return None };
        let term = match times_plus(left, right[i], 0) { Some(term) => term, None => return None };
        out = match sum(&lifted, &term) { Some(out) => out, None => return None };
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        split(right@, 0);
        assert(1 * above(right@, 0) == above(right@, 0));
    }
    Some(out)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires n <= 18,
    ensures out == tens(n as nat), out > 0,
))]
fn ten_to(n: u8) -> u64 {
    let mut out = 1u64;
    let mut i = 0u8;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= n, n <= 18, out == tens(i as nat),
        decreases n - i,
    ))]
    while i < n {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(tens(18) == 1_000_000_000_000_000_000) by (compute);
            tens_rise(i as nat + 1, 18);
        }
        out *= 10;
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { tens_rise(0, n as nat); }
    out
}

/// The number at `by` more decimal places, or none past 640 bits. It stays for a `by` below one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(result) ==> value(result) == value(*limbs) * up(by as int),
    out is None ==> value(*limbs) * up(by as int) >= room(),
))]
pub fn raised(limbs: &Wide, by: i64) -> Option<Wide> {
    let mut out = *limbs;
    // Zero stays zero at each place, however far.
    let zero = !at_least(limbs, &of(1));
    #[cfg(verus_keep_ghost)]
    proof! {
        low_is_below_its_place(limbs@, 10);
        assert(value(*limbs) * 1 == value(*limbs));
        assert(0 * up(by as int) == 0);
    }
    if by <= 0 || zero { return Some(out); }
    let mut left = by;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 <= left <= by, by > 0, value(out) >= 0,
            value(out) * tens(left as nat) == value(*limbs) * tens(by as nat),
        decreases left,
    ))]
    while left > 0 {
        let step: u8 = if left < 18 { left as u8 } else { 18 };
        let factor = ten_to(step);
        #[cfg(verus_keep_ghost)]
        proof! {
            let (was, rest) = (value(out), (left - step) as nat);
            tens_add(step as nat, rest);
            assert(step as nat + rest == left as nat);
            assert(was * (factor * tens(rest)) == (was * factor) * tens(rest)) by (nonlinear_arith);
            tens_rise(0, rest);
            places_rise(0, 10);
            assert(was * factor >= room() ==> (was * factor) * tens(rest) >= room()) by (nonlinear_arith)
                requires tens(rest) >= 1, room() > 0;
        }
        out = match times_plus(&out, factor, 0) { Some(out) => out, None => return None };
        #[cfg(verus_keep_ghost)]
        proof! { low_is_below_its_place(out@, 10); }
        left -= step as i64;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(value(out) * 1 == value(out)); }
    Some(out)
}

/// Whether `quotient` and `rest` are what the division gives.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == is_division(value(*dividend), value(*divisor), value(*quotient), value(*rest)),
))]
pub fn divides(dividend: &Wide, divisor: &Wide, quotient: &Wide, rest: &Wide) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! {
        low_is_below_its_place(rest@, 10);
        low_is_below_its_place(dividend@, 10);
    }
    if at_least(rest, divisor) { return false; }
    let taken = match product(quotient, divisor) { Some(taken) => taken, None => return false };
    match sum(&taken, rest) {
        Some(total) => at_least(&total, dividend) && at_least(dividend, &total),
        None => false,
    }
}
