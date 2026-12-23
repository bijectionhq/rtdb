//! The total of a maintained decimal sum: a whole number of 384 bits, and every step that a sum takes with it.
//!
//! A term is `unscaled * weight * 10^places`, and [`Signed384::plus_term`] adds it to a total that it first brings to the
//! same scale. Each step answers with the exact number, or refuses because 384 signed bits do not hold it. No step wraps
//! or rounds.
//!
//! An admitted decimal of 38 digits, brought to 38 places and summed over up to 2^63 rows, stays below 2^379. So a sum of
//! such decimals never meets the refusal.
//!
//! The Verus area is `maintained_total`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{arithmetic::div_mod::{lemma_fundamental_div_mod, lemma_mod_pos_bound}, prelude::*};

/// The highest bit of a limb.
#[cfg_attr(verus_keep_ghost, verus_verify)]
const TOP: u64 = 0x8000_0000_0000_0000;

/// The most decimal places that one factor below 2^64 shifts.
#[cfg_attr(verus_keep_ghost, verus_verify)]
const STEP: u8 = 18;

/// A signed whole number in two's complement, the lowest limb first.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Default, PartialEq, Eq))]
pub(super) struct Signed384 {
    pub(super) limbs: [u64; 6],
}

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

/// The limbs from `n` up, as a number of their own.
pub open spec fn high(limbs: Seq<u64>, n: nat) -> int
    decreases 6 - n,
{
    if n >= 6 { 0 } else { limbs[n as int] + base() * high(limbs, n + 1) }
}

/// The limbs as a number without a sign.
pub open spec fn whole(limbs: Seq<u64>) -> int { low(limbs, 6) }

/// 384 signed bits hold the number.
pub open spec fn fits(number: int) -> bool { -place(6) <= 2 * number < place(6) }

pub open spec fn tens(n: nat) -> int
    decreases n,
{
    if n == 0 { 1 } else { 10 * tens((n - 1) as nat) }
}

/// What a carry is worth at a limb of weight `unit`.
pub open spec fn carried(carry: bool, unit: int) -> int { if carry { unit } else { 0 } }

impl Signed384 {
    pub(super) open spec fn number(self) -> int {
        if 2 * whole(self.limbs@) < place(6) { whole(self.limbs@) } else { whole(self.limbs@) - place(6) }
    }
}

proof fn low_is_below_its_place(limbs: Seq<u64>, n: nat)
    requires n <= limbs.len(),
    ensures 0 <= low(limbs, n) < place(n),
    decreases n,
{
    if n > 0 {
        let before = (n - 1) as nat;
        low_is_below_its_place(limbs, before);
        assert(0 <= limbs[n - 1] * place(before) <= (base() - 1) * place(before)) by (nonlinear_arith)
            requires 0 <= limbs[n - 1] <= base() - 1, place(before) > 0;
        assert((base() - 1) * place(before) + place(before) == place(before) * base()) by (nonlinear_arith);
    }
}

proof fn low_reads_its_limbs(left: Seq<u64>, right: Seq<u64>, n: nat)
    requires n <= left.len(), n <= right.len(), forall|i: int| 0 <= i < n ==> left[i] == right[i],
    ensures low(left, n) == low(right, n),
    decreases n,
{
    if n > 0 { low_reads_its_limbs(left, right, (n - 1) as nat); }
}

proof fn high_reads_its_limbs(left: Seq<u64>, right: Seq<u64>, n: nat)
    requires left.len() == 6, right.len() == 6, forall|i: int| n <= i < 6 ==> left[i] == right[i],
    ensures high(left, n) == high(right, n),
    decreases 6 - n,
{
    if n < 6 { high_reads_its_limbs(left, right, n + 1); }
}

proof fn high_is_no_less_than_zero(limbs: Seq<u64>, n: nat)
    requires limbs.len() == 6,
    ensures high(limbs, n) >= 0,
    decreases 6 - n,
{
    if n < 6 { high_is_no_less_than_zero(limbs, n + 1); }
}

/// A number is its first `n` limbs beside the rest.
proof fn split(limbs: Seq<u64>, n: nat)
    requires limbs.len() == 6, n <= 6,
    ensures whole(limbs) == low(limbs, n) + place(n) * high(limbs, n),
    decreases 6 - n,
{
    if n < 6 {
        split(limbs, n + 1);
        let (limb, unit, rest) = (limbs[n as int] as int, place(n), high(limbs, n + 1));
        assert(low(limbs, n + 1) == low(limbs, n) + limb * unit);
        assert(place(n + 1) == unit * base());
        assert(limb * unit + (unit * base()) * rest == unit * (limb + base() * rest)) by (nonlinear_arith);
    } else {
        assert(place(n) * 0 == 0);
    }
}

/// The highest bit is the sign.
proof fn the_top_bit_tells_the_half(limbs: Seq<u64>)
    requires limbs.len() == 6,
    ensures (limbs[5] >= TOP) == (2 * whole(limbs) >= place(6)),
{
    let (limb, unit) = (limbs[5] as int, place(5));
    low_is_below_its_place(limbs, 5);
    assert(whole(limbs) == low(limbs, 5) + limb * unit);
    assert(place(6) == unit * base());
    if limbs[5] >= TOP {
        assert(limb * unit >= TOP * unit) by (nonlinear_arith) requires limb >= TOP, unit > 0;
    } else {
        assert(limb * unit <= (TOP - 1) * unit) by (nonlinear_arith) requires limb <= TOP - 1, unit > 0;
    }
    assert((TOP - 1) * unit == TOP * unit - unit) by (nonlinear_arith);
    assert(2 * (TOP * unit) == unit * base()) by (nonlinear_arith);
}

/// One more limb of a sum, at weight `unit`.
proof fn one_more_limb(sum: int, next: bool, a: int, b: int, carry: bool, unit: int)
    requires sum + carried(next, base()) == a + b + carried(carry, 1),
    ensures sum * unit + carried(next, unit * base()) == a * unit + b * unit + carried(carry, unit),
{
    let (out, kept) = (carried(next, base()), carried(carry, 1));
    assert((sum + out) * unit == sum * unit + out * unit) by (nonlinear_arith);
    assert((a + b + kept) * unit == a * unit + b * unit + kept * unit) by (nonlinear_arith);
    assert(base() * unit == unit * base()) by (nonlinear_arith);
    assert(0 * unit == 0 && 1 * unit == unit);
}

proof fn tens_grow(a: nat, b: nat)
    requires a <= b,
    ensures 1 <= tens(a) <= tens(b),
    decreases b,
{
    if a < b { tens_grow(a, (b - 1) as nat); } else if b > 0 { tens_grow((a - 1) as nat, (b - 1) as nat); }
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

/// Two limbs hold what a `u128` holds.
proof fn two_limbs(limbs: Seq<u64>)
    requires limbs.len() == 6, limbs[2] == 0, limbs[3] == 0, limbs[4] == 0, limbs[5] == 0,
    ensures whole(limbs) == limbs[0] + limbs[1] * base(),
{
    split(limbs, 2);
    reveal_with_fuel(high, 5);
    reveal_with_fuel(low, 3);
    reveal_with_fuel(place, 3);
    assert(high(limbs, 2) == 0);
    assert(place(2) * 0 == 0);
    assert(limbs[0] * 1 == limbs[0]);
}

}

/// `left + right + carry`, and whether it passed the limb.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 + carried(out.1, base()) == left + right + carried(carry, 1),
))]
fn add_limb(left: u64, right: u64, carry: bool) -> (u64, bool) {
    let wide = left as u128 + right as u128 + if carry { 1 } else { 0 };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(wide == (wide as u64) as u128 + (if wide >= 0x1_0000_0000_0000_0000u128 { 0x1_0000_0000_0000_0000u128 } else { 0u128 }))
            by (bit_vector) requires wide < 0x2_0000_0000_0000_0000u128;
    }
    (wide as u64, wide >= 0x1_0000_0000_0000_0000)
}

/// `left + right` modulo 2^384, and whether it passed that.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures whole(out.0@) + carried(out.1, place(6)) == whole(left@) + whole(right@),
))]
fn added(left: [u64; 6], right: [u64; 6]) -> ([u64; 6], bool) {
    let mut out = [0u64; 6];
    let mut carry = false;
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= 6, out@.len() == 6, left@.len() == 6, right@.len() == 6,
            low(out@, i as nat) + carried(carry, place(i as nat)) == low(left@, i as nat) + low(right@, i as nat),
        decreases 6 - i,
    ))]
    while i < 6 {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = out@;
            let ghost held = carry;
        }
        let (limb, next) = add_limb(left[i], right[i], carry);
        out[i] = limb;
        carry = next;
        #[cfg(verus_keep_ghost)]
        proof! {
            low_reads_its_limbs(out@, before, i as nat);
            one_more_limb(limb as int, next, left@[i as int] as int, right@[i as int] as int, held, place(i as nat));
        }
        i += 1;
    }
    (out, carry)
}

/// The number with its sign changed, in two's complement.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures whole(out@) == if whole(limbs@) == 0 { 0 } else { place(6) - whole(limbs@) },
))]
fn negated(limbs: [u64; 6]) -> [u64; 6] {
    let mut out = [0u64; 6];
    let mut carry = true;
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= 6, out@.len() == 6, limbs@.len() == 6,
            low(out@, i as nat) + carried(carry, place(i as nat)) == place(i as nat) - low(limbs@, i as nat),
        decreases 6 - i,
    ))]
    while i < 6 {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = out@;
            let ghost held = carry;
        }
        let rest = u64::MAX - limbs[i];
        let (limb, next) = add_limb(rest, 0, carry);
        out[i] = limb;
        carry = next;
        #[cfg(verus_keep_ghost)]
        proof! {
            let unit = place(i as nat);
            low_reads_its_limbs(out@, before, i as nat);
            one_more_limb(limb as int, next, rest as int, 0, held, unit);
            assert(rest * unit == unit * base() - unit - limbs@[i as int] * unit) by (nonlinear_arith)
                requires rest == base() - 1 - limbs@[i as int];
            assert(0 * unit == 0);
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        low_is_below_its_place(limbs@, 6);
        low_is_below_its_place(out@, 6);
    }
    out
}

/// The product, or `None` where it passes 384 bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(product) ==> whole(product@) == whole(limbs@) * factor,
        out is None ==> whole(limbs@) * factor >= place(6),
))]
fn scaled(limbs: [u64; 6], factor: u64) -> Option<[u64; 6]> {
    let mut out = [0u64; 6];
    let mut carry = 0u64;
    let mut i = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(0 * factor == 0 && 0 * place(0) == 0); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= 6, out@.len() == 6, limbs@.len() == 6,
            low(out@, i as nat) + carry * place(i as nat) == low(limbs@, i as nat) * factor,
        decreases 6 - i,
    ))]
    while i < 6 {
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
        low_is_below_its_place(out@, 6);
        if carry == 0 {
            assert(carry * place(6) == 0) by (nonlinear_arith) requires carry == 0;
        } else {
            assert(carry * place(6) >= place(6)) by (nonlinear_arith) requires carry >= 1, place(6) > 0;
        }
    }
    if carry == 0 { Some(out) } else { None }
}

/// The quotient and the rest of a division.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires divisor > 0,
    ensures whole(limbs@) == whole(out.0@) * divisor + out.1, out.1 < divisor,
))]
fn divided(limbs: [u64; 6], divisor: u64) -> ([u64; 6], u64) {
    let mut out = [0u64; 6];
    let mut rest = 0u64;
    let mut i = 6usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(0 * divisor == 0); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= 6, out@.len() == 6, limbs@.len() == 6, rest < divisor,
            high(limbs@, i as nat) == high(out@, i as nat) * divisor + rest,
        decreases i,
    ))]
    while i > 0 {
        i -= 1;
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = out@;
            let ghost held = rest as int;
        }
        let wide = rest as u128 * 0x1_0000_0000_0000_0000 + limbs[i] as u128;
        let digit = wide / divisor as u128;
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_fundamental_div_mod(wide as int, divisor as int);
            lemma_mod_pos_bound(wide as int, divisor as int);
            assert(wide < divisor * base()) by (nonlinear_arith)
                requires wide == held * base() + limbs@[i as int], held <= divisor - 1, limbs@[i as int] <= base() - 1;
            assert(digit < base()) by (nonlinear_arith)
                requires divisor * digit <= wide, wide < divisor * base(), divisor > 0;
        }
        out[i] = digit as u64;
        rest = (wide % divisor as u128) as u64;
        #[cfg(verus_keep_ghost)]
        proof! {
            high_reads_its_limbs(out@, before, i as nat + 1);
            let above = high(before, i as nat + 1);
            assert(high(limbs@, i as nat) == limbs@[i as int] + base() * high(limbs@, i as nat + 1));
            assert(high(out@, i as nat) == digit + base() * above);
            assert(limbs@[i as int] + base() * (above * divisor + held) == (digit + base() * above) * divisor + rest) by (nonlinear_arith)
                requires held * base() + limbs@[i as int] == divisor * digit + rest;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        split(limbs@, 0);
        split(out@, 0);
        assert(1 * high(limbs@, 0) == high(limbs@, 0) && 1 * high(out@, 0) == high(out@, 0));
    }
    (out, rest)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires n <= STEP,
    ensures out == tens(n as nat), out > 0,
))]
fn ten_to(n: u8) -> u64 {
    let mut out = 1u64;
    let mut i = 0u8;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= n, n <= STEP, out == tens(i as nat),
        decreases n - i,
    ))]
    while i < n {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(tens(18) == 1_000_000_000_000_000_000) by (compute);
            tens_grow(i as nat + 1, 18);
        }
        out *= 10;
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { tens_grow(0, n as nat); }
    out
}

/// The number times `10^places`, or `None` where it passes 384 bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(product) ==> whole(product@) == whole(limbs@) * tens(places as nat),
        out is None ==> whole(limbs@) * tens(places as nat) >= place(6),
))]
fn raised(limbs: [u64; 6], places: u8) -> Option<[u64; 6]> {
    let mut out = limbs;
    let mut left = places;
    #[cfg(verus_keep_ghost)]
    proof! { assert(whole(limbs@) * 1 == whole(limbs@)); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            left <= places,
            whole(out@) * tens(left as nat) == whole(limbs@) * tens(places as nat),
        decreases left,
    ))]
    while left > 0 {
        let step = if left < STEP { left } else { STEP };
        let factor = ten_to(step);
        #[cfg(verus_keep_ghost)]
        proof! {
            let (was, rest) = (whole(out@), (left - step) as nat);
            tens_add(step as nat, rest);
            assert(step as nat + rest == left as nat);
            assert(was * (factor * tens(rest)) == (was * factor) * tens(rest)) by (nonlinear_arith);
            tens_grow(0, rest);
            assert(was * factor >= place(6) ==> (was * factor) * tens(rest) >= place(6)) by (nonlinear_arith)
                requires tens(rest) >= 1, place(6) > 0;
        }
        match scaled(out, factor) {
            Some(product) => out = product,
            None => return None,
        }
        left -= step;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(whole(out@) * 1 == whole(out@)); }
    Some(out)
}

/// The number of a sign and a magnitude, or `None` where 384 signed bits do not hold it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> total.number() == if negative { -whole(size@) } else { whole(size@) },
        out is Some == fits(if negative { -whole(size@) } else { whole(size@) }),
))]
fn signed(negative: bool, size: [u64; 6]) -> Option<Signed384> {
    let limbs = if negative { negated(size) } else { size };
    #[cfg(verus_keep_ghost)]
    proof! {
        low_is_below_its_place(size@, 6);
        the_top_bit_tells_the_half(size@);
        the_top_bit_tells_the_half(limbs@);
    }
    if size[5] >= TOP && !(negative && limbs[5] >= TOP) { None } else { Some(Signed384 { limbs }) }
}

/// `unscaled * weight * 10^places`, or `None` where 384 signed bits do not hold it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(term) ==> term.number() == (unscaled * weight) * tens(places as nat),
        out is None ==> !fits((unscaled * weight) * tens(places as nat)),
))]
fn term(unscaled: i128, weight: i64, places: u8) -> Option<Signed384> {
    // The least value has no positive counterpart in its own type.
    let digits = if unscaled < 0 { -(unscaled + 1) as u128 + 1 } else { unscaled as u128 };
    let copies = if weight < 0 { -(weight + 1) as u64 + 1 } else { weight as u64 };
    let negative = (unscaled < 0) != (weight < 0);
    let limbs = [(digits % 0x1_0000_0000_0000_0000) as u64, (digits / 0x1_0000_0000_0000_0000) as u64, 0, 0, 0, 0];
    #[cfg(verus_keep_ghost)]
    proof! {
        two_limbs(limbs@);
        assert(whole(limbs@) == digits);
        let (size, power) = (digits * copies, tens(places as nat));
        tens_grow(0, places as nat);
        let (a, b) = (if unscaled < 0 { -1int } else { 1int }, if weight < 0 { -1int } else { 1int });
        assert(unscaled == a * digits && weight == b * copies);
        assert((a * digits) * (b * copies) == (a * b) * (digits * copies)) by (nonlinear_arith);
        assert(a * b == if negative { -1int } else { 1int });
        assert(unscaled * weight == if negative { -size } else { size });
        assert((-size) * power == -(size * power)) by (nonlinear_arith);
        low_is_below_its_place(limbs@, 6);
        assert(size >= place(6) ==> size * power >= place(6)) by (nonlinear_arith) requires power >= 1, place(6) > 0;
    }
    signed(negative, raised(scaled(limbs, copies)?, places)?)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Signed384 {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.number() == 0))]
    pub(super) fn zero() -> Self {
        let out = Self { limbs: [0; 6] };
        #[cfg(verus_keep_ghost)]
        proof! {
            two_limbs(out.limbs@);
            low_is_below_its_place(out.limbs@, 6);
        }
        out
    }

    /// Whether the number is below zero, and its magnitude.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            self.number() == if out.0 { -whole(out.1@) } else { whole(out.1@) },
            out.0 == (self.number() < 0),
            whole(out.1@) >= 0,
    ))]
    fn size(self) -> (bool, [u64; 6]) {
        let negative = self.limbs[5] >= TOP;
        #[cfg(verus_keep_ghost)]
        proof! {
            the_top_bit_tells_the_half(self.limbs@);
            low_is_below_its_place(self.limbs@, 6);
        }
        (negative, if negative { negated(self.limbs) } else { self.limbs })
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out matches Some(sum) ==> sum.number() == self.number() + other.number(),
            out is Some == fits(self.number() + other.number()),
    ))]
    fn plus(self, other: Self) -> Option<Self> {
        let (limbs, _) = added(self.limbs, other.limbs);
        let (left, right, sum) = (self.limbs[5] >= TOP, other.limbs[5] >= TOP, limbs[5] >= TOP);
        #[cfg(verus_keep_ghost)]
        proof! {
            the_top_bit_tells_the_half(self.limbs@);
            the_top_bit_tells_the_half(other.limbs@);
            the_top_bit_tells_the_half(limbs@);
            low_is_below_its_place(self.limbs@, 6);
            low_is_below_its_place(other.limbs@, 6);
            low_is_below_its_place(limbs@, 6);
        }
        if left == right && sum != left { None } else { Some(Self { limbs }) }
    }

    /// The number times `10^places`, or `None` where 384 signed bits do not hold it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out matches Some(product) ==> product.number() == self.number() * tens(places as nat),
            out is None ==> !fits(self.number() * tens(places as nat)),
    ))]
    fn times_ten_to(self, places: u8) -> Option<Self> {
        let (negative, size) = self.size();
        #[cfg(verus_keep_ghost)]
        proof! {
            assert((-whole(size@)) * tens(places as nat) == -(whole(size@) * tens(places as nat))) by (nonlinear_arith);
            low_is_below_its_place(size@, 6);
        }
        signed(negative, raised(size, places)?)
    }

    /// `self * 10^shift + unscaled * weight * 10^places`, or `None` where 384 signed bits do not hold it or one of its two
    /// parts.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out matches Some(sum) ==>
            sum.number() == self.number() * tens(shift as nat) + (unscaled * weight) * tens(places as nat),
    ))]
    pub(super) fn plus_term(self, shift: u8, unscaled: i128, weight: i64, places: u8) -> Option<Self> {
        let held = self.times_ten_to(shift)?;
        held.plus(term(unscaled, weight, places)?)
    }

    /// The number over `10^places`, or `None` where that is no whole number.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out matches Some(quotient) ==> self.number() == quotient.number() * tens(places as nat),
    ))]
    pub(super) fn over_ten_to(self, places: u8) -> Option<Self> {
        let (negative, size) = self.size();
        let mut out = size;
        let mut left = places;
        #[cfg(verus_keep_ghost)]
        proof! { assert(whole(size@) * 1 == whole(size@)); }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                left <= places,
                whole(size@) == whole(out@) * tens((places - left) as nat),
            decreases left,
        ))]
        while left > 0 {
            let step = if left < STEP { left } else { STEP };
            let divisor = ten_to(step);
            let (quotient, rest) = divided(out, divisor);
            if rest != 0 { return None; }
            #[cfg(verus_keep_ghost)]
            proof! {
                let done = (places - left) as nat;
                tens_add(step as nat, done);
                assert(step as nat + done == (places - (left - step)) as nat);
                assert((whole(quotient@) * divisor) * tens(done) == whole(quotient@) * (divisor * tens(done))) by (nonlinear_arith);
            }
            out = quotient;
            left -= step;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert((-whole(out@)) * tens(places as nat) == -(whole(out@) * tens(places as nat))) by (nonlinear_arith);
        }
        signed(negative, out)
    }

    /// The number as an `i128`, or `None` where that does not hold it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out matches Some(number) ==> number == self.number(),
            out is None ==> !(i128::MIN <= self.number() <= i128::MAX),
    ))]
    pub(super) fn to_i128(self) -> Option<i128> {
        let (negative, size) = self.size();
        #[cfg(verus_keep_ghost)]
        proof! {
            split(size@, 2);
            high_is_no_less_than_zero(size@, 2);
            high_is_no_less_than_zero(size@, 3);
            high_is_no_less_than_zero(size@, 4);
            high_is_no_less_than_zero(size@, 5);
            low_is_below_its_place(size@, 2);
            assert(place(2) == 0x1_0000_0000_0000_0000_0000_0000_0000_0000) by (compute);
            if !(size@[2] == 0 && size@[3] == 0 && size@[4] == 0 && size@[5] == 0) {
                reveal_with_fuel(high, 5);
                assert(high(size@, 2) >= 1);
                assert(place(2) * high(size@, 2) >= place(2)) by (nonlinear_arith) requires high(size@, 2) >= 1, place(2) > 0;
            } else {
                two_limbs(size@);
            }
        }
        if size[2] != 0 || size[3] != 0 || size[4] != 0 || size[5] != 0 { return None; }
        let digits = size[1] as u128 * 0x1_0000_0000_0000_0000 + size[0] as u128;
        if digits <= i128::MAX as u128 {
            Some(if negative { -(digits as i128) } else { digits as i128 })
        } else if negative && digits == i128::MAX as u128 + 1 {
            Some(i128::MIN)
        } else {
            None
        }
    }
}
