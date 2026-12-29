//! The bytes of a decimal's coefficient and its four limbs: two spellings of one number.
//!
//! A decimal is stored as two's complement bytes, the highest first, and computed in limbs of 64 bits, the lowest first.
//! [`limbs_of`] reads the bytes and [`bytes_of`] writes them, and one law says both: the number stays (`written_by` of the
//! bytes is `spelled` of the limbs). `verification/verus/decimal_row` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_scalar::decimal_row::fits;

#[cfg(verus_keep_ghost)]
use rtdb_scalar::decimal_row::{half, spelled};
#[cfg(verus_keep_ghost)]
use rtdb_scalar::limbs::{base, low, low_is_below_its_place, place};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The digits of a number in base 256, the lowest at 0.
pub type Digits = spec_fn(int) -> int;

/// The weight of digit `n`.
pub open spec fn worth(n: nat) -> int
    decreases n,
{
    if n == 0 { 1 } else { worth((n - 1) as nat) * 256 }
}

/// The value of the lowest `n` digits.
#[verifier::opaque]
pub open spec fn total(digits: Digits, n: nat) -> int
    decreases n,
{
    if n == 0 { 0 } else { total(digits, (n - 1) as nat) + digits(n - 1) * worth((n - 1) as nat) }
}

/// The digits of bytes that stand highest first, and `fill` beyond them.
pub open spec fn byte_digits(bytes: Seq<u8>, fill: int) -> Digits {
    |at: int| if 0 <= at < bytes.len() { bytes[bytes.len() - 1 - at] as int } else { fill }
}

/// The number that bytes of two's complement write, the highest first. No byte writes zero.
pub open spec fn written_by(bytes: Seq<u8>) -> int {
    let whole = total(byte_digits(bytes, 0), bytes.len());
    if bytes.len() > 0 && bytes[0] >= 128 { whole - worth(bytes.len()) } else { whole }
}

pub open spec fn digit_of(limb: int, at: int) -> int { (limb / worth(at as nat)) % 256 }

pub open spec fn limb_digits(limbs: Seq<u64>) -> Digits { |at: int| digit_of(limbs[at / 8] as int, at % 8) }

/// Eight digits from `n` on, as a number of their own.
pub open spec fn eight(digits: Digits, n: int) -> int {
    digits(n) + digits(n + 1) * 0x100 + digits(n + 2) * 0x1_0000 + digits(n + 3) * 0x100_0000
        + digits(n + 4) * 0x1_0000_0000 + digits(n + 5) * 0x100_0000_0000 + digits(n + 6) * 0x1_0000_0000_0000
        + digits(n + 7) * 0x100_0000_0000_0000
}

pub open spec fn are_digits(digits: Digits, n: nat) -> bool {
    forall|at: int| 0 <= at < n ==> 0 <= #[trigger] digits(at) < 256
}

proof fn small_worths()
    ensures
        worth(0) == 1, worth(1) == 0x100, worth(2) == 0x1_0000, worth(3) == 0x100_0000, worth(4) == 0x1_0000_0000,
        worth(5) == 0x100_0000_0000, worth(6) == 0x1_0000_0000_0000, worth(7) == 0x100_0000_0000_0000, worth(8) == base(),
{
    reveal_with_fuel(worth, 9);
}

proof fn worth_product(a: nat, b: nat)
    ensures worth(a + b) == worth(a) * worth(b),
    decreases b,
{
    if b > 0 {
        let before = (b - 1) as nat;
        worth_product(a, before);
        assert((a + b - 1) as nat == a + before);
        assert((worth(a) * worth(before)) * 256 == worth(a) * (worth(before) * 256)) by (nonlinear_arith);
    } else {
        assert(worth(a) * 1 == worth(a));
    }
}

proof fn worths_rise(a: nat, b: nat)
    requires a <= b,
    ensures 1 <= worth(a) <= worth(b),
    decreases b,
{
    if b == 0 {
    } else if a == b {
        worths_rise((a - 1) as nat, (b - 1) as nat);
    } else {
        worths_rise(a, (b - 1) as nat);
    }
}

/// A limb is eight digits wide.
proof fn a_limb_is_eight_digits(n: nat)
    ensures worth(8 * n) == place(n),
    decreases n,
{
    if n > 0 {
        let before = (n - 1) as nat;
        a_limb_is_eight_digits(before);
        small_worths();
        worth_product(8 * before, 8);
        assert(8 * before + 8 == 8 * n);
    }
}

proof fn one_total(a: Digits, b: Digits, n: nat)
    requires forall|at: int| 0 <= at < n ==> #[trigger] a(at) == b(at),
    ensures total(a, n) == total(b, n),
    decreases n,
{
    reveal(total);
    if n > 0 {
        one_total(a, b, (n - 1) as nat);
        assert(a(n - 1) == b(n - 1));
    }
}

proof fn total_is_below(digits: Digits, n: nat)
    requires are_digits(digits, n),
    ensures 0 <= total(digits, n) < worth(n),
    decreases n,
{
    reveal(total);
    if n > 0 {
        let (before, unit, digit) = ((n - 1) as nat, worth((n - 1) as nat), digits(n - 1));
        total_is_below(digits, before);
        assert(0 <= digit * unit <= 255 * unit) by (nonlinear_arith) requires 0 <= digit <= 255, unit > 0;
    }
}

/// The highest digit tells whether the number is at least half of its range.
proof fn the_top_digit(digits: Digits, n: nat)
    requires n > 0, are_digits(digits, n),
    ensures
        0 <= total(digits, n) < worth(n),
        (2 * total(digits, n) >= worth(n)) == (digits(n - 1) >= 128),
{
    reveal(total);
    let (before, unit, digit) = ((n - 1) as nat, worth((n - 1) as nat), digits(n - 1));
    total_is_below(digits, n);
    total_is_below(digits, before);
    if digit >= 128 {
        assert(digit * unit >= 128 * unit) by (nonlinear_arith) requires digit >= 128, unit > 0;
    } else {
        assert(digit * unit <= 127 * unit) by (nonlinear_arith) requires digit <= 127, unit > 0;
    }
}

/// What the digits above the lowest `w` count, in units of `worth(w)`.
proof fn the_rest(digits: Digits, w: nat, n: nat) -> (rest: int)
    requires w <= n, are_digits(digits, n),
    ensures rest >= 0, total(digits, n) == total(digits, w) + worth(w) * rest,
    decreases n,
{
    if n == w {
        assert(worth(w) * 0 == 0);
        0
    } else {
        reveal(total);
        let before = (n - 1) as nat;
        let (below, digit, unit) = (the_rest(digits, w, before), digits(n - 1), worth((before - w) as nat));
        worth_product(w, (before - w) as nat);
        worths_rise(0, (before - w) as nat);
        assert(w + (before - w) as nat == before);
        assert(worth(w) * (below + digit * unit) == worth(w) * below + digit * (worth(w) * unit)) by (nonlinear_arith);
        assert(digit * unit >= 0) by (nonlinear_arith) requires digit >= 0, unit >= 1;
        below + digit * unit
    }
}

/// Digits that repeat the sign add nothing to a positive number, and to a negative one what two's complement takes off.
proof fn a_sign_fills(digits: Digits, fill: int, from: nat, n: nat)
    requires from <= n, fill == 0 || fill == 255, forall|at: int| from <= at < n ==> #[trigger] digits(at) == fill,
    ensures total(digits, n) == total(digits, from) + if fill == 255 { worth(n) - worth(from) } else { 0 },
    decreases n,
{
    if n > from {
        reveal(total);
        a_sign_fills(digits, fill, from, (n - 1) as nat);
        assert(digits(n - 1) == fill);
        assert(0 * worth((n - 1) as nat) == 0);
    }
}

proof fn eight_more(digits: Digits, n: nat)
    ensures total(digits, n + 8) == total(digits, n) + worth(n) * eight(digits, n as int),
{
    reveal(total);
    let u = worth(n);
    let (a, b, c, d) = (digits(n as int), digits(n as int + 1), digits(n as int + 2), digits(n as int + 3));
    let (e, f, g, h) = (digits(n as int + 4), digits(n as int + 5), digits(n as int + 6), digits(n as int + 7));
    assert(worth(n + 1) == u * 0x100);
    assert(worth(n + 2) == u * 0x1_0000);
    assert(worth(n + 3) == u * 0x100_0000);
    assert(worth(n + 4) == u * 0x1_0000_0000);
    assert(worth(n + 5) == u * 0x100_0000_0000);
    assert(worth(n + 6) == u * 0x1_0000_0000_0000);
    assert(worth(n + 7) == u * 0x100_0000_0000_0000);
    assert(total(digits, n + 1) == total(digits, n) + a * u);
    assert(total(digits, n + 2) == total(digits, n + 1) + b * (u * 0x100));
    assert(total(digits, n + 3) == total(digits, n + 2) + c * (u * 0x1_0000));
    assert(total(digits, n + 4) == total(digits, n + 3) + d * (u * 0x100_0000));
    assert(total(digits, n + 5) == total(digits, n + 4) + e * (u * 0x1_0000_0000));
    assert(total(digits, n + 6) == total(digits, n + 5) + f * (u * 0x100_0000_0000));
    assert(total(digits, n + 7) == total(digits, n + 6) + g * (u * 0x1_0000_0000_0000));
    assert(total(digits, n + 8) == total(digits, n + 7) + h * (u * 0x100_0000_0000_0000));
    assert(a * u == u * a) by (nonlinear_arith);
    assert(b * (u * 0x100) == u * (b * 0x100)) by (nonlinear_arith);
    assert(c * (u * 0x1_0000) == u * (c * 0x1_0000)) by (nonlinear_arith);
    assert(d * (u * 0x100_0000) == u * (d * 0x100_0000)) by (nonlinear_arith);
    assert(e * (u * 0x1_0000_0000) == u * (e * 0x1_0000_0000)) by (nonlinear_arith);
    assert(f * (u * 0x100_0000_0000) == u * (f * 0x100_0000_0000)) by (nonlinear_arith);
    assert(g * (u * 0x1_0000_0000_0000) == u * (g * 0x1_0000_0000_0000)) by (nonlinear_arith);
    assert(h * (u * 0x100_0000_0000_0000) == u * (h * 0x100_0000_0000_0000)) by (nonlinear_arith);
    let p0 = a + b * 0x100;
    let p1 = c * 0x1_0000 + d * 0x100_0000;
    let p2 = e * 0x1_0000_0000 + f * 0x100_0000_0000;
    let p3 = g * 0x1_0000_0000_0000 + h * 0x100_0000_0000_0000;
    assert(u * a + u * (b * 0x100) == u * p0) by (nonlinear_arith) requires p0 == a + b * 0x100;
    assert(u * (c * 0x1_0000) + u * (d * 0x100_0000) == u * p1) by (nonlinear_arith) requires p1 == c * 0x1_0000 + d * 0x100_0000;
    assert(u * (e * 0x1_0000_0000) + u * (f * 0x100_0000_0000) == u * p2) by (nonlinear_arith) requires p2 == e * 0x1_0000_0000 + f * 0x100_0000_0000;
    assert(u * (g * 0x1_0000_0000_0000) + u * (h * 0x100_0000_0000_0000) == u * p3) by (nonlinear_arith) requires p3 == g * 0x1_0000_0000_0000 + h * 0x100_0000_0000_0000;
    assert(u * p0 + u * p1 + u * p2 + u * p3 == u * (p0 + p1 + p2 + p3)) by (nonlinear_arith);
}

/// Four limbs of eight digits each are 32 digits.
proof fn four_limbs(digits: Digits, limbs: Seq<u64>)
    requires
        limbs.len() == 4, limbs[0] == eight(digits, 0), limbs[1] == eight(digits, 8), limbs[2] == eight(digits, 16),
        limbs[3] == eight(digits, 24),
    ensures total(digits, 32) == low(limbs, 4), worth(32) == place(4),
{
    eight_more(digits, 0);
    eight_more(digits, 8);
    eight_more(digits, 16);
    eight_more(digits, 24);
    a_limb_is_eight_digits(0);
    a_limb_is_eight_digits(1);
    a_limb_is_eight_digits(2);
    a_limb_is_eight_digits(3);
    a_limb_is_eight_digits(4);
    assert(total(digits, 0) == 0 && low(limbs, 0) == 0) by { reveal(total); }
    assert(low(limbs, 1) == low(limbs, 0) + limbs[0] * place(0));
    assert(low(limbs, 2) == low(limbs, 1) + limbs[1] * place(1));
    assert(low(limbs, 3) == low(limbs, 2) + limbs[2] * place(2));
    assert(low(limbs, 4) == low(limbs, 3) + limbs[3] * place(3));
    assert(limbs[0] * place(0) == place(0) * limbs[0]) by (nonlinear_arith);
    assert(limbs[1] * place(1) == place(1) * limbs[1]) by (nonlinear_arith);
    assert(limbs[2] * place(2) == place(2) * limbs[2]) by (nonlinear_arith);
    assert(limbs[3] * place(3) == place(3) * limbs[3]) by (nonlinear_arith);
}

/// A limb is the number of its own digits.
proof fn a_limb_has_its_digits(limbs: Seq<u64>, at: int)
    requires 0 <= at < limbs.len(),
    ensures limbs[at] == eight(limb_digits(limbs), 8 * at),
{
    small_worths();
    let limb = limbs[at] as int;
    let digits = limb_digits(limbs);
    let (b, c, d, e) = (limb / 0x100, limb / 0x1_0000, limb / 0x100_0000, limb / 0x1_0000_0000);
    let (f, g, h) = (limb / 0x100_0000_0000, limb / 0x1_0000_0000_0000, limb / 0x100_0000_0000_0000);
    assert(c == b / 0x100);
    assert(d == c / 0x100);
    assert(e == d / 0x100);
    assert(f == e / 0x100);
    assert(g == f / 0x100);
    assert(h == g / 0x100);
    assert(h < 0x100);
    assert(digits(8 * at) == limb % 0x100);
    assert(digits(8 * at + 1) == b % 0x100);
    assert(digits(8 * at + 2) == c % 0x100);
    assert(digits(8 * at + 3) == d % 0x100);
    assert(digits(8 * at + 4) == e % 0x100);
    assert(digits(8 * at + 5) == f % 0x100);
    assert(digits(8 * at + 6) == g % 0x100);
    assert(digits(8 * at + 7) == h % 0x100);
}

/// Half of the numbers of a type is half of what its bytes count.
proof fn a_width_in_bytes(bit_width: u16)
    requires bit_width == 32 || bit_width == 64 || bit_width == 128 || bit_width == 256,
    ensures 2 * half(bit_width) == worth((bit_width / 8) as nat),
{
    small_worths();
    a_limb_is_eight_digits(1);
    a_limb_is_eight_digits(2);
    a_limb_is_eight_digits(4);
    assert(place(1) == place(0) * base() && place(2) == place(1) * base() && place(4) == place(3) * base());
    assert(2 * (0x8000_0000_0000_0000 * place(0)) == place(0) * base()) by (nonlinear_arith);
    assert(2 * (0x8000_0000_0000_0000 * place(1)) == place(1) * base()) by (nonlinear_arith);
    assert(2 * (0x8000_0000_0000_0000 * place(3)) == place(3) * base()) by (nonlinear_arith);
}

/// A number that the width holds keeps its value when the digits above the width go.
proof fn a_cut_loses_nothing(digits: Digits, w: nat, limbs: Seq<u64>)
    requires
        0 < w <= 32, limbs.len() == 4, are_digits(digits, 32), total(digits, 32) == low(limbs, 4), worth(32) == place(4),
        -worth(w) <= 2 * spelled(limbs) < worth(w),
    ensures spelled(limbs) == total(digits, w) - if digits(w - 1) >= 128 { worth(w) } else { 0 },
{
    let (unit, rest, count) = (worth(w), the_rest(digits, w, 32), worth((32 - w) as nat));
    the_top_digit(digits, w);
    worth_product(w, (32 - w) as nat);
    low_is_below_its_place(limbs, 4);
    let more = rest - count;
    assert(unit * rest - unit * count == unit * more) by (nonlinear_arith) requires more == rest - count;
    assert(rest >= 1 ==> unit * rest >= unit) by (nonlinear_arith) requires unit > 0;
    assert(rest == 0 ==> unit * rest == 0) by (nonlinear_arith);
    assert(more >= 0 ==> unit * more >= 0) by (nonlinear_arith) requires unit > 0;
    assert(more <= -2 ==> unit * more <= -2 * unit) by (nonlinear_arith) requires unit > 0;
    assert(more == -1 ==> unit * more == -unit) by (nonlinear_arith);
    if 2 * low(limbs, 4) < place(4) { assert(rest == 0); } else { assert(more == -1); }
}

proof fn bytes_of_value(limbs: Seq<u64>, bytes: Seq<u8>, bit_width: u16)
    requires
        limbs.len() == 4,
        bit_width == 32 || bit_width == 64 || bit_width == 128 || bit_width == 256,
        -half(bit_width) <= spelled(limbs) < half(bit_width),
        bytes.len() == (bit_width / 8) as int,
        forall|i: int| 0 <= i < bytes.len() ==> #[trigger] bytes[i] == limb_digits(limbs)((bit_width / 8) as int - 1 - i),
    ensures
        8 * bytes.len() == bit_width && written_by(bytes) == spelled(limbs),
{
    let width = (bit_width / 8) as usize;
    let digits = limb_digits(limbs);
    a_limb_has_its_digits(limbs, 0);
    a_limb_has_its_digits(limbs, 1);
    a_limb_has_its_digits(limbs, 2);
    a_limb_has_its_digits(limbs, 3);
    four_limbs(digits, limbs);
    a_width_in_bytes(bit_width);
    assert(are_digits(digits, 32));
    a_cut_loses_nothing(digits, width as nat, limbs);
    one_total(byte_digits(bytes, 0), digits, width as nat);
    assert(bytes[0] == digits(width - 1));
}

}

/// Digit `at` of bytes that stand highest first, and `fill` beyond them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == byte_digits(bytes@, fill as int)(at as int)))]
fn byte(bytes: &[u8], fill: u8, at: usize) -> u8 {
    if at < bytes.len() { bytes[bytes.len() - 1 - at] } else { fill }
}

/// The limb of the eight digits from `at` on.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at <= 24,
    ensures out == eight(byte_digits(bytes@, fill as int), at as int),
))]
fn limb(bytes: &[u8], fill: u8, at: usize) -> u64 {
    byte(bytes, fill, at) as u64
        + byte(bytes, fill, at + 1) as u64 * 0x100
        + byte(bytes, fill, at + 2) as u64 * 0x1_0000
        + byte(bytes, fill, at + 3) as u64 * 0x100_0000
        + byte(bytes, fill, at + 4) as u64 * 0x1_0000_0000
        + byte(bytes, fill, at + 5) as u64 * 0x100_0000_0000
        + byte(bytes, fill, at + 6) as u64 * 0x1_0000_0000_0000
        + byte(bytes, fill, at + 7) as u64 * 0x100_0000_0000_0000
}

/// The limbs of the number that the bytes write, or none for more than 32 bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(limbs) ==> spelled(limbs@) == written_by(bytes@),
    out is None ==> bytes@.len() > 32,
))]
pub fn limbs_of(bytes: &[u8]) -> Option<[u64; 4]> {
    if bytes.len() > 32 { return None; }
    let fill: u8 = if bytes.len() > 0 && bytes[0] >= 128 { 255 } else { 0 };
    let out = [limb(bytes, fill, 0), limb(bytes, fill, 8), limb(bytes, fill, 16), limb(bytes, fill, 24)];
    #[cfg(verus_keep_ghost)]
    proof! {
        let (digits, n) = (byte_digits(bytes@, fill as int), bytes@.len());
        four_limbs(digits, out@);
        a_sign_fills(digits, fill as int, n, 32);
        one_total(digits, byte_digits(bytes@, 0), n);
        worths_rise(n, 32);
        if n > 0 { the_top_digit(digits, n); }
        else { assert(total(digits, 0) == 0) by { reveal(total); } }
    }
    Some(out)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at < 8,
    ensures out == digit_of(limb as int, at as int),
))]
fn digit(limb: u64, at: usize) -> u8 {
    let from = match at {
        0 => limb,
        1 => limb / 0x100,
        2 => limb / 0x1_0000,
        3 => limb / 0x100_0000,
        4 => limb / 0x1_0000_0000,
        5 => limb / 0x100_0000_0000,
        6 => limb / 0x1_0000_0000_0000,
        _ => limb / 0x100_0000_0000_0000,
    };
    #[cfg(verus_keep_ghost)]
    proof! { small_worths(); }
    (from % 256) as u8
}

/// The bytes that write the number of the limbs in a type of this width, or none where the type does not hold it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bytes) ==> 8 * bytes@.len() == bit_width && written_by(bytes@) == spelled(limbs@),
    out is None ==> !(-half(bit_width) <= spelled(limbs@) < half(bit_width)),
))]
pub fn bytes_of(limbs: [u64; 4], bit_width: u16) -> Option<Vec<u8>> {
    if !fits(limbs, bit_width) { return None; }
    let width = (bit_width / 8) as usize;
    let mut bytes: Vec<u8> = Vec::with_capacity(width);
    let mut left = width;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            left <= width <= 32, bytes@.len() == width - left,
            forall|i: int| 0 <= i < bytes@.len() ==> #[trigger] bytes@[i] == limb_digits(limbs@)(width - 1 - i),
        decreases left,
    ))]
    while left > 0 {
        left -= 1;
        bytes.push(digit(limbs[left / 8], left % 8));
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        bytes_of_value(limbs@, bytes@, bit_width);
    }
    Some(bytes)
}

/// (Unrun.)
#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn bytes_and_limbs_write_one_number() {
    for value in [0, 1, -1, 127, 128, -128, -129, i64::MAX, i64::MIN] {
        let long = [value as u64, (value >> 63) as u64, (value >> 63) as u64, (value >> 63) as u64];
        assert_eq!(limbs_of(&value.to_be_bytes()), Some(long), "{value}");
        assert_eq!(limbs_of(&i128::from(value).to_be_bytes()), Some(long), "{value}");
        assert_eq!(bytes_of(long, 64), Some(value.to_be_bytes().to_vec()), "{value}");
        assert_eq!(bytes_of(long, 32), i32::try_from(value).ok().map(|value| value.to_be_bytes().to_vec()), "{value}");
        assert_eq!(bytes_of(long, 256).and_then(|bytes| limbs_of(&bytes)), Some(long), "{value}");
    }
    assert_eq!(limbs_of(&[]), Some([0; 4]));
    assert_eq!(limbs_of(&[0x80]), Some([128u64.wrapping_neg(), u64::MAX, u64::MAX, u64::MAX]));
    assert_eq!(limbs_of(&[0; 33]), None);
    assert_eq!(bytes_of([0, 1 << 63, 0, 0], 128), None);
    assert_eq!(bytes_of([0; 4], 48), None);
}
