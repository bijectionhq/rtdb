//! The specification that stands for `exact_sum/wide.rs`: whole numbers and their arithmetic.

use vstd::{
    arithmetic::div_mod::lemma_fundamental_div_mod_converse,
    arithmetic::power2::{lemma2_to64, lemma2_to64_rest, lemma_pow2_adds, lemma_pow2_pos, lemma_pow2_strictly_increases, lemma_pow2_unfold, pow2},
    prelude::*,
};
use crate::limbs::base;
use crate::ratio::low_halves;

verus! {

/// Low digit first, with any number of leading zeros.
pub struct Wide { held: Vec<u32> }

pub closed spec fn number(n: Wide) -> nat {
    low_halves(n.held@, n.held@.len()) as nat
}

proof fn below_next_digit(digits: Seq<u32>, count: nat)
    requires count <= digits.len(),
    ensures 0 <= low_halves(digits, count) < pow2(32 * count),
    decreases count,
{
    reveal(low_halves);
    lemma_pow2_pos(32 * count);
    if count > 0 {
        let i = (count - 1) as nat;
        below_next_digit(digits, i);
        lemma2_to64();
        lemma_pow2_adds(32 * i, 32);
        assert(32 * i + 32 == 32 * count);
        let unit = pow2(32 * i) as int;
        let digit = digits[i as int] as int;
        assert(0 <= digit * unit <= 0xffff_ffff * unit) by (nonlinear_arith)
            requires 0 <= digit <= 0xffff_ffff, unit > 0;
        assert(pow2(32 * count) == unit * 0x1_0000_0000);
    }
}

/// Both inputs to the bit-length comparison fit the accumulator.
pub fn bits(n: &Wide) -> (out: u64)
    requires 0 < number(*n) < pow2(2240),
    ensures out > 0, pow2((out - 1) as nat) <= number(*n) < pow2(out as nat),
{
    proof { below_next_digit(n.held@, n.held@.len()); }
    let mut at = n.held.len();
    while at > 0
        invariant
            at <= n.held@.len(),
            0 < number(*n) < pow2(2240),
            number(*n) == low_halves(n.held@, at as nat),
        decreases at,
    {
        at -= 1;
        let digit = n.held[at] as u64;
        if digit == 0 {
            assert(low_halves(n.held@, at as nat + 1) == low_halves(n.held@, at as nat)) by {
                reveal(low_halves);
                assert(0u32 * pow2(32 * at as nat) == 0) by (nonlinear_arith);
            }
            continue;
        }
        let ghost pos = 32 * at as nat;
        let ghost unit = pow2(pos) as int;
        let ghost rest = low_halves(n.held@, at as nat);
        proof {
            below_next_digit(n.held@, at as nat);
            assert(number(*n) == rest + digit * unit) by { reveal(low_halves); }
            assert(unit <= rest + digit * unit) by (nonlinear_arith)
                requires 0 <= rest < unit, digit >= 1;
            if pos > 2240 { lemma_pow2_strictly_increases(2240, pos); }
            assert(pos < 2240);
            lemma2_to64();
        }
        let mut width = 1u64;
        let mut bound = 2u64;
        while bound <= digit
            invariant
                0 < digit <= 0xffff_ffff,
                1 <= width <= 32, bound == pow2(width as nat),
                pow2((width - 1) as nat) <= digit,
                pow2(32) == 0x1_0000_0000,
            decreases 32 - width,
        {
            assert(width < 32);
            proof { lemma_pow2_unfold(width as nat + 1); }
            bound *= 2;
            width += 1;
        }
        proof {
            lemma_pow2_adds((width - 1) as nat, pos);
            lemma_pow2_adds(width as nat, pos);
            assert(pow2((width - 1) as nat) * unit <= rest + digit * unit < pow2(width as nat) * unit)
                by (nonlinear_arith) requires
                    0 <= rest < unit, pow2((width - 1) as nat) <= digit, digit < pow2(width as nat);
        }
        return at as u64 * 32 + width;
    }
    assert(low_halves(n.held@, 0) == 0) by { reveal(low_halves); }
    0
}

/// Extend the low end already written by one more significant digit.
fn append(held: &mut Vec<u32>, next: u32)
    ensures
        final(held)@.len() == old(held)@.len() + 1,
        low_halves(final(held)@, final(held)@.len()) ==
            low_halves(old(held)@, old(held)@.len()) + next * pow2(32 * old(held)@.len()),
{
    let ghost before = held@;
    held.push(next);
    proof {
        crate::ratio::low_halves_reads_its_digits(before, held@, before.len());
        assert(held@.len() - 1 == before.len());
        assert(low_halves(held@, held@.len()) == low_halves(held@, before.len()) + held@.last() * pow2(32 * before.len()))
            by { reveal(low_halves); }
    }
}

fn doubled(n: &Wide) -> (out: Wide)
    ensures number(out) == 2 * number(*n),
{
    let mut digits = Vec::new();
    let mut carry = 0u128;
    let mut at = 0usize;
    assert(low_halves(n.held@, 0) == 0 && low_halves(digits@, 0) == 0) by { reveal(low_halves); }
    while at < n.held.len()
        invariant
            at <= n.held@.len(), digits@.len() == at, carry <= 1,
            low_halves(digits@, at as nat) + carry * pow2(32 * at as nat) == 2 * low_halves(n.held@, at as nat),
        decreases n.held@.len() - at,
    {
        let d = n.held[at];
        let (small, high) = crate::wide_step::lowest_half(2 * d as u128 + carry);
        proof {
            let unit = pow2(32 * at as nat) as int;
            lemma2_to64();
            lemma_pow2_adds(32 * at as nat, 32);
            assert(pow2(32 * (at as nat + 1)) == unit * 0x1_0000_0000);
            assert(small * unit + high * (unit * 0x1_0000_0000) == 2 * (d * unit) + carry * unit)
                by (nonlinear_arith) requires small + 0x1_0000_0000 * high == 2 * d + carry;
            assert(low_halves(n.held@, at as nat + 1) == low_halves(n.held@, at as nat) + d * unit) by { reveal(low_halves); }
        }
        append(&mut digits, small);
        carry = high;
        at += 1;
    }
    append(&mut digits, carry as u32);
    proof { below_next_digit(n.held@, n.held@.len()); }
    Wide { held: digits }
}

pub fn shifted(n: &Wide, by: u64) -> (out: Wide)
    ensures number(out) == number(*n) * pow2(by as nat),
{
    let mut out = of_halves(n.held.as_slice());
    let mut done = 0u64;
    proof { lemma2_to64(); }
    while done < by
        invariant done <= by, number(out) == number(*n) * pow2(done as nat),
        decreases by - done,
    {
        proof {
            lemma_pow2_unfold(done as nat + 1);
            assert(2 * (number(*n) * pow2(done as nat)) == number(*n) * pow2(done as nat + 1))
                by (nonlinear_arith) requires pow2(done as nat + 1) == 2 * pow2(done as nat);
        }
        out = doubled(&out);
        done += 1;
    }
    out
}

/// A short number has zero in every higher place.
spec fn prefix(digits: Seq<u32>, count: nat) -> int {
    low_halves(digits, if count < digits.len() { count } else { digits.len() })
}

fn digit(digits: &[u32], at: usize) -> (out: u32)
    ensures
        0 <= prefix(digits@, at as nat) < pow2(32 * at as nat),
        prefix(digits@, at as nat + 1) == prefix(digits@, at as nat) + out * pow2(32 * at as nat),
{
    if at < digits.len() {
        proof {
            below_next_digit(digits@, at as nat);
            assert(prefix(digits@, at as nat + 1) == prefix(digits@, at as nat) + digits@[at as int] * pow2(32 * at as nat))
                by { reveal(low_halves); }
        }
        digits[at]
    } else {
        proof {
            below_next_digit(digits@, digits@.len());
            if at > digits@.len() { lemma_pow2_strictly_increases(32 * digits@.len(), 32 * at as nat); }
        }
        0
    }
}

pub fn at_least(left: &Wide, right: &Wide) -> (out: bool)
    ensures out == (number(*left) >= number(*right)),
{
    let mut ge = true;
    let mut at = 0usize;
    assert(low_halves(left.held@, 0) == 0 && low_halves(right.held@, 0) == 0) by { reveal(low_halves); }
    while at < left.held.len() || at < right.held.len()
        invariant ge == (prefix(left.held@, at as nat) >= prefix(right.held@, at as nat)),
        decreases left.held@.len() + right.held@.len() - at,
    {
        let a = digit(left.held.as_slice(), at);
        let b = digit(right.held.as_slice(), at);
        if a != b { ge = a > b; }
        proof {
            let (x, y) = (prefix(left.held@, at as nat), prefix(right.held@, at as nat));
            let unit = pow2(32 * at as nat) as int;
            assert((x + a * unit >= y + b * unit) == (a > b || (a == b && x >= y)))
                by (nonlinear_arith) requires 0 <= x < unit, 0 <= y < unit;
        }
        at += 1;
    }
    proof {
        below_next_digit(left.held@, left.held@.len());
        below_next_digit(right.held@, right.held@.len());
    }
    ge
}

fn difference(left: &Wide, right: &Wide) -> (out: Wide)
    requires number(*left) >= number(*right),
    ensures number(out) + number(*right) == number(*left),
{
    let mut digits = Vec::new();
    let mut borrow = 0u64;
    let mut at = 0usize;
    assert(low_halves(left.held@, 0) == 0 && low_halves(right.held@, 0) == 0 && low_halves(digits@, 0) == 0)
        by { reveal(low_halves); }
    while at < left.held.len() || at < right.held.len()
        invariant
            digits@.len() == at, borrow <= 1,
            prefix(left.held@, at as nat) + borrow * pow2(32 * at as nat)
                == prefix(right.held@, at as nat) + low_halves(digits@, at as nat),
        decreases left.held@.len() + right.held@.len() - at,
    {
        let a = digit(left.held.as_slice(), at) as u64;
        let b = digit(right.held.as_slice(), at) as u64;
        let owed = b + borrow;
        let (small, next) = if a < owed { (a + 0x1_0000_0000 - owed, 1u64) } else { (a - owed, 0u64) };
        proof {
            let unit = pow2(32 * at as nat) as int;
            lemma2_to64();
            lemma_pow2_adds(32 * at as nat, 32);
            assert(pow2(32 * (at as nat + 1)) == unit * 0x1_0000_0000);
            assert(small <= 0xffff_ffff);
            assert(a * unit + next * (unit * 0x1_0000_0000) == b * unit + borrow * unit + small * unit)
                by (nonlinear_arith) requires a + next * 0x1_0000_0000 == b + borrow + small;
        }
        append(&mut digits, small as u32);
        borrow = next;
        at += 1;
    }
    proof {
        below_next_digit(left.held@, left.held@.len());
        below_next_digit(right.held@, right.held@.len());
        below_next_digit(digits@, digits@.len());
        if borrow == 1 { assert(false); }
    }
    Wide { held: digits }
}

/// Divide by twice the divisor first. Its remainder determines the low quotient bit.
fn split(n: &Wide, by: &Wide) -> (out: (u64, Wide))
    requires number(*by) > 0, number(*n) < number(*by) * base(),
    ensures
        number(*n) == number(*by) * out.0 + number(out.1),
        number(out.1) < number(*by),
    decreases if number(*n) >= number(*by) { (number(*n) - number(*by) + 1) as nat } else { 0nat },
{
    if !at_least(n, by) {
        return (0, of_halves(n.held.as_slice()));
    }
    let twice = doubled(by);
    let (high, rest) = split(n, &twice);
    let ghost original = number(rest);
    let (bit, rem) = if at_least(&rest, by) { (1u64, difference(&rest, by)) } else { (0u64, rest) };
    proof {
        let d = number(*by) as int;
        let q = 2 * high + bit;
        assert(original == d * bit + number(rem));
        assert(number(*n) == d * q + number(rem)) by (nonlinear_arith)
            requires number(*n) == (2 * d) * high + original, original == d * bit + number(rem), q == 2 * high + bit;
        assert(q < base()) by (nonlinear_arith)
            requires d > 0, number(*n) == d * q + number(rem), number(*n) < d * base(), number(rem) >= 0;
    }
    (2 * high + bit, rem)
}

pub fn quotient(n: &Wide, by: &Wide) -> (out: u64)
    requires number(*by) > 0, number(*n) < number(*by) * base(),
    ensures out == number(*n) / number(*by),
{
    let (q, r) = split(n, by);
    proof {
        assert(q * number(*by) == number(*by) * q) by (nonlinear_arith);
        lemma_fundamental_div_mod_converse(number(*n) as int, number(*by) as int, q as int, number(r) as int);
    }
    q
}

pub fn remainder(n: &Wide, by: &Wide) -> (out: Wide)
    requires number(*by) > 0, number(*n) < number(*by) * base(),
    ensures number(out) == number(*n) % number(*by),
{
    let (q, r) = split(n, by);
    proof {
        assert(q * number(*by) == number(*by) * q) by (nonlinear_arith);
        lemma_fundamental_div_mod_converse(number(*n) as int, number(*by) as int, q as int, number(r) as int);
    }
    r
}

pub fn of_halves(halves: &[u32]) -> (out: Wide)
    ensures number(out) == low_halves(halves@, halves@.len()),
{
    let mut held = Vec::new();
    let mut i = 0usize;
    while i < halves.len()
        invariant
            i <= halves@.len(), held@.len() == i,
            forall|j: int| 0 <= j < i ==> #[trigger] held@[j] == halves@[j],
        decreases halves@.len() - i,
    {
        held.push(halves[i]);
        i += 1;
    }
    assert(held@ =~= halves@);
    proof { below_next_digit(halves@, halves@.len()); }
    Wide { held }
}

pub fn of(n: u128) -> (out: Wide)
    ensures number(out) == n,
{
    let digits = crate::wide_step::halves(n);
    proof {
        lemma2_to64();
        lemma2_to64_rest();
        lemma_pow2_adds(64, 32);
        reveal_with_fuel(low_halves, 5);
        assert(low_halves(digits@, 4) == crate::wide_step::written(digits@[0], digits@[1], digits@[2], digits@[3])) by (nonlinear_arith)
            requires
                low_halves(digits@, 4) == digits@[0] * pow2(0) + digits@[1] * pow2(32) + digits@[2] * pow2(64) + digits@[3] * pow2(96),
                pow2(0) == 1,
                pow2(32) == 0x1_0000_0000,
                pow2(64) == 0x1_0000_0000 * 0x1_0000_0000,
                pow2(96) == pow2(64) * pow2(32);
        assert(low_halves(digits@, 4) == n);
    }
    of_halves(&digits)
}

}
