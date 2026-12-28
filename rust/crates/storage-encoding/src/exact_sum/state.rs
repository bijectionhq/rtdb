//! The states of an exact sum, and what each step adds to them.
//!
//! A state holds counts and sums in fixed words, and every step adds to them modulo the size of the word. So a state
//! depends only on the signed contributors that it took, never on their order, their batches or their merges
//! ([`LinearSum::stands`], [`Tally::plus`]). A word holds the true total itself while that total fits, which
//! [`Tally::fits`] states. How a total is rounded and printed is in `exact_sum.rs`.
//!
//! The Verus area is `exact_sum`. Its laws join these steps over a list of contributors.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use rtdb_scalar::limbs::{base, low, low_is_below_its_place, low_reads_its_limbs, place};
#[cfg(verus_keep_ghost)]
use vstd::{arithmetic::power2::{lemma2_to64, lemma_pow2_adds, lemma_pow2_pos, lemma_pow2_strictly_increases, pow2}, bits::lemma_u64_shl_is_mul, prelude::*};

/// Bits: the largest double reaches bit 2098, a weight adds 63, and 2^64
/// additions add 64 more, plus a sign bit. 35 limbs hold 2240 bits.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const LIMBS: usize = 35;
/// Bit position of 2^0.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const UNIT: u32 = 1074;

/// The exact real sum of a signed multiset of doubles, in units of 2^-1074, beside the counts of those that are no
/// number.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ExactSum {
    pub(super) limbs: [u64; LIMBS],
    pub(super) nan: i128,
    pub(super) positive_infinity: i128,
    pub(super) negative_infinity: i128,
}

/// One exact linear measure: the signed multiset of non-null integer and
/// floating contributors to a sum or an average.
///
/// The integer part is an i128 that wraps. Wrapping is exact whenever the true
/// sum fits, and the P-legal premise guarantees that it does: the absolute
/// multiplicities folded into one state total below 2^63, so the integer part
/// stays below 2^126 in magnitude (Phase 1J
/// `RelationalMaintenance.int64_sum_exact`). Signed intermediate differences
/// are therefore never refused. The floating part is an [`ExactSum`],
/// allocated on the first floating contributor.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct LinearSum {
    pub(super) contributors: i128,
    pub(super) floats: i128,
    pub(super) integer: i128,
    pub(super) fraction: Option<Box<ExactSum>>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The size of a count or of an integer sum.
pub open spec fn word() -> int { base() * base() }

pub open spec fn wraps(left: int, right: int, size: int, turns: int) -> bool { left == right + turns * size }

/// The two are one modulo `size`.
pub open spec fn same(left: int, right: int, size: int) -> bool { exists|turns: int| #[trigger] wraps(left, right, size, turns) }

pub proof fn same_sum(a: int, b: int, c: int, d: int, size: int)
    requires same(a, b, size), same(c, d, size),
    ensures same(a + c, b + d, size),
{
    let j = choose|turns: int| #[trigger] wraps(a, b, size, turns);
    let k = choose|turns: int| #[trigger] wraps(c, d, size, turns);
    assert((j + k) * size == j * size + k * size) by (nonlinear_arith);
    assert(wraps(a + c, b + d, size, j + k));
}

pub proof fn same_through(a: int, b: int, c: int, size: int)
    requires same(a, b, size), same(b, c, size),
    ensures same(a, c, size),
{
    let j = choose|turns: int| #[trigger] wraps(a, b, size, turns);
    let k = choose|turns: int| #[trigger] wraps(b, c, size, turns);
    assert((j + k) * size == j * size + k * size) by (nonlinear_arith);
    assert(wraps(a, c, size, j + k));
}

/// Two numbers that are one modulo `size` and lie less than `size` apart are equal.
pub proof fn same_is_equal(a: int, b: int, size: int)
    requires same(a, b, size), -size < a - b < size,
    ensures a == b,
{
    let k = choose|turns: int| #[trigger] wraps(a, b, size, turns);
    assert(k == 0) by (nonlinear_arith) requires -size < k * size < size;
}

/// The magnitude of a finite double, in units of 2^-1074, is `mantissa * 2^shift`.
pub open spec fn mantissa(bits: u64) -> u64 {
    if exponent(bits) == 0 { bits & 0xf_ffff_ffff_ffff } else { (bits & 0xf_ffff_ffff_ffff) | 0x10_0000_0000_0000 }
}

pub open spec fn exponent(bits: u64) -> u64 { (bits >> 52) & 0x7ff }

pub open spec fn shift(bits: u64) -> nat { if exponent(bits) == 0 { 0 } else { (exponent(bits) - 1) as nat } }

pub open spec fn negative(bits: u64) -> bool { bits >> 63 != 0 }

pub open spec fn finite(bits: u64) -> bool { exponent(bits) != 0x7ff }

/// The double with these bits, where it is finite, in units of 2^-1074.
pub open spec fn units(bits: u64) -> int {
    let magnitude = mantissa(bits) * pow2(shift(bits));
    if negative(bits) { -magnitude } else { magnitude as int }
}

/// What a signed multiset of contributors adds up to. `sum` is in units of 2^-1074, over the finite doubles.
pub ghost struct Tally {
    pub contributors: int,
    pub floats: int,
    pub integer: int,
    pub sum: int,
    pub nan: int,
    pub up: int,
    pub down: int,
}

impl Tally {
    pub open spec fn none() -> Tally {
        Tally { contributors: 0, floats: 0, integer: 0, sum: 0, nan: 0, up: 0, down: 0 }
    }

    pub open spec fn of_integer(value: int, weight: int) -> Tally {
        Tally { contributors: weight, integer: value * weight, ..Tally::none() }
    }

    pub open spec fn of_float(bits: u64, weight: int) -> Tally {
        let one = Tally { contributors: weight, floats: weight, ..Tally::none() };
        if finite(bits) { Tally { sum: units(bits) * weight, ..one } }
        else if mantissa(bits) != 0x10_0000_0000_0000 { Tally { nan: weight, ..one } }
        else if negative(bits) { Tally { down: weight, ..one } }
        else { Tally { up: weight, ..one } }
    }

    pub open spec fn plus(self, other: Tally) -> Tally {
        Tally {
            contributors: self.contributors + other.contributors,
            floats: self.floats + other.floats,
            integer: self.integer + other.integer,
            sum: self.sum + other.sum,
            nan: self.nan + other.nan,
            up: self.up + other.up,
            down: self.down + other.down,
        }
    }

    /// Every count and the integer sum lie in the range of a word.
    pub open spec fn fits(self) -> bool {
        &&& within(self.contributors) && within(self.floats) && within(self.integer)
        &&& within(self.nan) && within(self.up) && within(self.down)
    }

    /// No kind of contributor was retracted more often than it was added.
    pub open spec fn is_multiset(self) -> bool {
        self.floats >= 0 && self.contributors >= self.floats && self.nan >= 0 && self.up >= 0 && self.down >= 0
    }
}

pub open spec fn within(value: int) -> bool { i128::MIN <= value <= i128::MAX }

impl ExactSum {
    pub closed spec fn stands(self, tally: Tally) -> bool {
        &&& same(low(self.limbs@, LIMBS as nat), tally.sum, place(LIMBS as nat))
        &&& same(self.nan as int, tally.nan, word())
        &&& same(self.positive_infinity as int, tally.up, word())
        &&& same(self.negative_infinity as int, tally.down, word())
    }
}

impl LinearSum {
    /// The state holds `tally`, each part modulo the size of its word. Without a fraction no double was added.
    pub closed spec fn stands(self, tally: Tally) -> bool {
        &&& same(self.contributors as int, tally.contributors, word())
        &&& same(self.floats as int, tally.floats, word())
        &&& same(self.integer as int, tally.integer, word())
        &&& match self.fraction {
            Some(fraction) => fraction.stands(tally),
            None => tally.floats == 0 && tally.sum == 0 && tally.nan == 0 && tally.up == 0 && tally.down == 0,
        }
    }

    pub closed spec fn counted(self) -> int { self.contributors as int }

    pub closed spec fn whole(self) -> int { self.integer as int }

    /// The state holds its doubles apart, on the heap. It does from the first double on.
    pub closed spec fn split(self) -> bool { self.fraction is Some }
}

/// Where every count fits, the sum holds the counts themselves.
pub(super) proof fn a_sum_holds_its_totals(state: ExactSum, tally: Tally)
    requires state.stands(tally), tally.fits(),
    ensures state.nan == tally.nan, state.positive_infinity == tally.up, state.negative_infinity == tally.down,
{
    same_is_equal(state.nan as int, tally.nan, word());
    same_is_equal(state.positive_infinity as int, tally.up, word());
    same_is_equal(state.negative_infinity as int, tally.down, word());
}

/// Where every total fits, the state holds the totals themselves.
pub(super) proof fn a_state_holds_its_totals(state: LinearSum, tally: Tally)
    requires state.stands(tally), tally.fits(),
    ensures
        state.contributors == tally.contributors,
        state.floats == tally.floats,
        state.integer == tally.integer,
        state.counted() == tally.contributors,
        state.whole() == tally.integer,
        state.fraction matches Some(fraction) ==> fraction.stands(tally),
        state.fraction is None ==> tally.floats == 0,
{
    same_is_equal(state.contributors as int, tally.contributors, word());
    same_is_equal(state.floats as int, tally.floats, word());
    same_is_equal(state.integer as int, tally.integer, word());
}

/// Where every total fits, the state counts the rows themselves.
pub proof fn a_state_counts_its_rows(state: LinearSum, tally: Tally)
    requires state.stands(tally), tally.fits(),
    ensures state.counted() == tally.contributors,
{
    a_state_holds_its_totals(state, tally);
}

/// The limbs as a two's complement number.
pub open spec fn signed(limbs: Seq<u64>) -> int {
    let whole = low(limbs, LIMBS as nat);
    if 2 * whole < place(LIMBS as nat) { whole } else { whole - place(LIMBS as nat) }
}

/// Where the sum of the doubles fits, the limbs hold it exactly. Fewer than 2^64 contributors of a weight below 2^63 fit.
pub(super) proof fn the_limbs_hold_the_sum(state: ExactSum, tally: Tally)
    requires state.stands(tally), -place(LIMBS as nat) <= 2 * tally.sum < place(LIMBS as nat),
    ensures signed(state.limbs@) == tally.sum,
{
    let all = LIMBS as nat;
    let whole = low(state.limbs@, all);
    low_is_below_its_place(state.limbs@, all);
    let turns = choose|turns: int| #[trigger] wraps(whole, tally.sum, place(all), turns);
    assert(turns == 0 || turns == 1) by (nonlinear_arith)
        requires
            whole == tally.sum + turns * place(all), 0 <= whole < place(all),
            -place(all) <= 2 * tally.sum < place(all), place(all) > 0;
}

/// Limbs that the two share add the same to both.
proof fn shared_limbs(left: Seq<u64>, right: Seq<u64>, from: nat, n: nat)
    requires from <= n, n <= left.len(), n <= right.len(), forall|i: int| from <= i < n ==> left[i] == right[i],
    ensures low(left, n) - low(left, from) == low(right, n) - low(right, from),
    decreases n,
{
    if n > from { shared_limbs(left, right, from, (n - 1) as nat); }
}

pub(super) proof fn empty_limbs(limbs: Seq<u64>, from: nat, n: nat)
    requires from <= n, n <= limbs.len(), forall|i: int| from <= i < n ==> limbs[i] == 0,
    ensures low(limbs, n) == low(limbs, from),
    decreases n,
{
    if n > from {
        empty_limbs(limbs, from, (n - 1) as nat);
        assert(limbs[n - 1] * place((n - 1) as nat) == 0) by (nonlinear_arith) requires limbs[n - 1] == 0;
    }
}

pub proof fn place_is_a_power(n: nat)
    ensures place(n) == pow2(64 * n), place(n) > 0,
    decreases n,
{
    lemma2_to64();
    lemma_pow2_pos(64 * n);
    if n > 0 {
        place_is_a_power((n - 1) as nat);
        lemma_pow2_adds(64 * (n - 1) as nat, 64);
        assert(64 * (n - 1) as nat + 64 == 64 * n);
    }
}

/// Three limbs, written out.
proof fn three_limbs(words: Seq<u64>)
    requires words.len() == 3,
    ensures low(words, 3) == words[0] + words[1] * base() + words[2] * (base() * base()),
{
    reveal_with_fuel(low, 4);
    reveal_with_fuel(place, 4);
    assert(place(0) == 1);
    assert(place(1) == base()) by (nonlinear_arith) requires place(1) == place(0) * base(), place(0) == 1;
    assert(place(2) == base() * base());
    assert(low(words, 1) == words[0]) by (nonlinear_arith) requires low(words, 1) == 0 + words[0] * place(0), place(0) == 1;
    assert(low(words, 2) == low(words, 1) + words[1] * place(1));
    assert(low(words, 3) == low(words, 2) + words[2] * place(2));
}

/// The three words as the limbs of a whole number, from limb `start`.
spec fn addend(words: Seq<u64>, start: int) -> Seq<u64> {
    Seq::new(LIMBS as nat, |i: int| if start <= i < start + 3 { words[i - start] } else { 0u64 })
}

proof fn addend_is_shifted(words: Seq<u64>, start: nat)
    requires words.len() == 3, start + 3 <= LIMBS,
    ensures low(addend(words, start as int), LIMBS as nat) == low(words, 3) * place(start),
{
    let all = addend(words, start as int);
    let unit = place(start);
    empty_limbs(all, 0, start);
    empty_limbs(all, start + 3, LIMBS as nat);
    assert(low(all, start + 1) == low(all, start) + all[start as int] * place(start));
    assert(low(all, start + 2) == low(all, start + 1) + all[start as int + 1] * place(start + 1));
    assert(low(all, start + 3) == low(all, start + 2) + all[start as int + 2] * place(start + 2));
    assert(place(start + 1) == unit * base());
    assert(place(start + 2) == unit * base() * base());
    reveal_with_fuel(low, 4);
    reveal_with_fuel(place, 4);
    let (a, b, c) = (words[0] as int, words[1] as int, words[2] as int);
    three_limbs(words);
    assert(low(words, 3) == a + b * base() + c * (base() * base()));
    assert((a + b * base() + c * (base() * base())) * unit
        == a * unit + b * (unit * base()) + c * (unit * base() * base())) by (nonlinear_arith);
}

/// One more limb of a sum. `sign` is 1 or -1, and the carry is a borrow where it is -1.
pub proof fn one_more_limb(was: int, sum: int, limb: int, more: int, held: int, next: int, sign: int, unit: int, left: int, right: int)
    requires
        was + sign * held * unit == left + sign * right,
        sum + sign * next * base() == limb + sign * more + sign * held,
    ensures
        (was + sum * unit) + sign * next * (unit * base()) == (left + limb * unit) + sign * (right + more * unit),
{
    assert((sum + sign * next * base()) * unit == (limb + sign * more + sign * held) * unit);
    assert((sum + sign * next * base()) * unit == sum * unit + sign * next * (unit * base())) by (nonlinear_arith);
    assert((limb + sign * more + sign * held) * unit == limb * unit + sign * (more * unit) + sign * held * unit)
        by (nonlinear_arith);
    assert(sign * (right + more * unit) == sign * right + sign * (more * unit)) by (nonlinear_arith);
}

}

/// `limb + addend + carry`, and whether it passed the limb.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 + (if out.1 { base() } else { 0 }) == limb + addend + (if carry { 1int } else { 0 }),
))]
fn add_limb(limb: u64, addend: u64, carry: bool) -> (u64, bool) {
    let wide = limb as u128 + addend as u128 + if carry { 1 } else { 0 };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(wide == (wide as u64) as u128 + (if wide >= 0x1_0000_0000_0000_0000u128 { 0x1_0000_0000_0000_0000u128 } else { 0u128 }))
            by (bit_vector) requires wide < 0x2_0000_0000_0000_0000u128;
    }
    (wide as u64, wide >= 0x1_0000_0000_0000_0000)
}

/// `limb - less - borrow`, and whether it took one from the next limb.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 - (if out.1 { base() } else { 0 }) == limb - less - (if borrow { 1int } else { 0 }),
))]
pub(super) fn take_limb(limb: u64, less: u64, borrow: bool) -> (u64, bool) {
    let wide = 0x1_0000_0000_0000_0000u128 + limb as u128 - less as u128 - if borrow { 1 } else { 0 };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(wide == (wide as u64) as u128 + (if wide >= 0x1_0000_0000_0000_0000u128 { 0x1_0000_0000_0000_0000u128 } else { 0u128 }))
            by (bit_vector) requires wide < 0x2_0000_0000_0000_0000u128;
    }
    (wide as u64, wide < 0x1_0000_0000_0000_0000)
}

/// `left + right`, modulo the word.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures same(out as int, left + right, word())))]
fn wrapped(left: i128, right: i128) -> i128 {
    let out = left.wrapping_add(right);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(base() * base() == 0x1_0000_0000_0000_0000_0000_0000_0000_0000int) by (compute);
        assert(out == left + right || out == left + right - word() || out == left + right + word());
        if out == left + right { assert(wraps(out as int, left + right, word(), 0)); }
        else if out == left + right - word() { assert(wraps(out as int, left + right, word(), -1)); }
        else { assert(wraps(out as int, left + right, word(), 1)); }
    }
    out
}

/// The three words of `magnitude * 2^offset`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires offset < 64,
    ensures low(out@, 3) == magnitude * pow2(offset as nat),
))]
fn widened(magnitude: u128, offset: u32) -> [u64; 3] {
    let factor = 1u64 << offset;
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma2_to64();
        lemma_pow2_pos(offset as nat);
        lemma_pow2_strictly_increases(offset as nat, 64);
        lemma_u64_shl_is_mul(1, offset as u64);
        assert(factor == pow2(offset as nat));
    }
    let bottom = magnitude as u64;
    let top = (magnitude >> 64) as u64;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(magnitude == (magnitude as u64) as u128 + ((magnitude >> 64) as u64) as u128 * 0x1_0000_0000_0000_0000u128
            && ((magnitude >> 64) as u64) as u128 * 0x1_0000_0000_0000_0000u128 <= 0xffff_ffff_ffff_ffff_0000_0000_0000_0000u128)
            by (bit_vector);
        assert(bottom * factor <= 0xffff_ffff_ffff_ffff * 0xffff_ffff_ffff_ffff) by (nonlinear_arith)
            requires bottom <= 0xffff_ffff_ffff_ffff, factor <= 0xffff_ffff_ffff_ffff;
        assert(top * factor <= 0xffff_ffff_ffff_ffff * 0xffff_ffff_ffff_ffff) by (nonlinear_arith)
            requires top <= 0xffff_ffff_ffff_ffff, factor <= 0xffff_ffff_ffff_ffff;
    }
    let first = bottom as u128 * factor as u128;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(first == (first as u64) as u128 + (first >> 64) * 0x1_0000_0000_0000_0000u128
            && (first >> 64) <= 0xffff_ffff_ffff_ffffu128) by (bit_vector);
    }
    let second = top as u128 * factor as u128 + (first >> 64);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(second == (second as u64) as u128 + ((second >> 64) as u64) as u128 * 0x1_0000_0000_0000_0000u128) by (bit_vector);
    }
    let words = [first as u64, second as u64, (second >> 64) as u64];
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal_with_fuel(low, 4);
        reveal_with_fuel(place, 4);
        let (a, b, c) = (words@[0] as int, words@[1] as int, words@[2] as int);
        three_limbs(words@);
        assert(low(words@, 3) == a + b * base() + c * (base() * base()));
        assert(b * base() + c * (base() * base()) == second * base()) by (nonlinear_arith)
            requires second == b + c * base();
        assert(a + second * base() == magnitude * factor) by (nonlinear_arith)
            requires
                first == a + (first >> 64) * base(), first == bottom * factor,
                second == top * factor + (first >> 64), magnitude == bottom + top * base();
    }
    words
}

/// Adds the words to the limbs from `start`, or takes them away.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires start + 3 <= LIMBS,
    ensures same(
        low(final(limbs)@, LIMBS as nat),
        low(old(limbs)@, LIMBS as nat) + (if less { -1int } else { 1 }) * (low(words@, 3) * place(start as nat)),
        place(LIMBS as nat),
    ),
))]
fn shift_in(limbs: &mut [u64; LIMBS], words: [u64; 3], start: usize, less: bool) {
    let mut carry = false;
    let mut i = start;
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost was = limbs@;
        let ghost sign = if less { -1int } else { 1int };
        let ghost more = addend(words@, start as int);
    }
    #[cfg(verus_keep_ghost)]
    proof! { empty_limbs(more, 0, start as nat); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            start <= i <= LIMBS,
            start + 3 <= LIMBS,
            limbs@.len() == LIMBS,
            was.len() == LIMBS,
            sign == if less { -1int } else { 1int },
            more == addend(words@, start as int),
            forall|j: int| i <= j < LIMBS ==> limbs@[j] == was[j],
            low(limbs@, i as nat) + sign * (if carry { 1int } else { 0int }) * place(i as nat)
                == low(was, i as nat) + sign * low(more, i as nat),
        decreases LIMBS - i,
    ))]
    while i < LIMBS && (i - start < 3 || carry) {
        let word = if i - start < 3 { words[i - start] } else { 0 };
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = limbs@;
            let ghost held = if carry { 1int } else { 0int };
        }
        let (sum, next) = if less { take_limb(limbs[i], word, carry) } else { add_limb(limbs[i], word, carry) };
        limbs[i] = sum;
        carry = next;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(more[i as int] == word);
            low_reads_its_limbs(limbs@, before, i as nat);
            one_more_limb(
                low(before, i as nat), sum as int, was[i as int] as int, word as int, held, if next { 1int } else { 0int },
                sign, place(i as nat), low(was, i as nat), low(more, i as nat),
            );
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        let all = LIMBS as nat;
        addend_is_shifted(words@, start as nat);
        if i < LIMBS {
            shared_limbs(limbs@, was, i as nat, all);
            empty_limbs(more, i as nat, all);
            assert(!carry);
            assert(sign * 0 * place(i as nat) == 0 && 0 * place(all) == 0) by (nonlinear_arith);
            assert(low(more, all) == low(more, i as nat));
            assert(low(limbs@, all) - low(limbs@, i as nat) == low(was, all) - low(was, i as nat));
            assert(wraps(low(limbs@, all), low(was, all) + sign * low(more, all), place(all), 0));
        } else {
            let turns = if carry { -sign } else { 0int };
            assert(turns * place(all) == -(sign * (if carry { 1int } else { 0int }) * place(all))) by (nonlinear_arith)
                requires turns == if carry { -sign } else { 0int };
            assert(wraps(low(limbs@, all), low(was, all) + sign * low(more, all), place(all), turns));
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ExactSum {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.stands(Tally::none())))]
    pub(super) fn zero() -> Self {
        let out = Self { limbs: [0; LIMBS], nan: 0, positive_infinity: 0, negative_infinity: 0 };
        #[cfg(verus_keep_ghost)]
        proof! {
            empty_limbs(out.limbs@, 0, LIMBS as nat);
            assert(wraps(0, 0, place(LIMBS as nat), 0));
            assert(wraps(0, 0, word(), 0));
        }
        out
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures forall|tally: Tally| #[trigger] self.stands(tally) ==> out.stands(tally)))]
    pub(super) fn copied(&self) -> Self {
        Self { limbs: self.limbs, nan: self.nan, positive_infinity: self.positive_infinity, negative_infinity: self.negative_infinity }
    }

    /// Adds `magnitude * 2^position` units, or takes them away.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires position < 2112,
        ensures forall|tally: Tally| #[trigger] old(self).stands(tally) ==> final(self).stands(Tally {
            sum: tally.sum + (if less { -1int } else { 1 }) * (magnitude * pow2(position as nat)), ..tally
        }),
    ))]
    fn add_units(&mut self, magnitude: u128, position: u32, less: bool) {
        if magnitude == 0 {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert((if less { -1int } else { 1 }) * (magnitude * pow2(position as nat)) == 0) by (nonlinear_arith)
                    requires magnitude == 0;
                assert forall|tally: Tally| #[trigger] old(self).stands(tally) implies self.stands(Tally {
                    sum: tally.sum + (if less { -1int } else { 1 }) * (magnitude * pow2(position as nat)), ..tally
                }) by {}
            }
            return;
        }
        let start = (position / 64) as usize;
        let words = widened(magnitude, position % 64);
        shift_in(&mut self.limbs, words, start, less);
        #[cfg(verus_keep_ghost)]
        proof! {
            let sign = if less { -1int } else { 1int };
            let offset = (position % 64) as nat;
            place_is_a_power(start as nat);
            lemma_pow2_adds(offset, 64 * start as nat);
            assert(offset + 64 * start as nat == position as nat);
            assert(magnitude * pow2(offset) * place(start as nat) == magnitude * (pow2(offset) * pow2(64 * start as nat)))
                by (nonlinear_arith) requires place(start as nat) == pow2(64 * start as nat);
            let added = sign * (magnitude * pow2(position as nat));
            assert forall|tally: Tally| #[trigger] old(self).stands(tally) implies
                self.stands(Tally { sum: tally.sum + added, ..tally }) by {
                let all = LIMBS as nat;
                assert(wraps(added, added, place(all), 0));
                same_sum(low(old(self).limbs@, all), tally.sum, added, added, place(all));
                same_through(low(self.limbs@, all), low(old(self).limbs@, all) + added, tally.sum + added, place(all));
            }
        }
    }

    /// Use the word supplied for this very input, including a nonfinite one.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires call_requires(encode, (value,)),
        ensures
            exists|bits: u64| #[trigger] call_ensures(encode, (value,), bits)
                && forall|tally: Tally| #[trigger] old(self).stands(tally)
                    ==> final(self).stands(tally.plus(Tally::of_float(bits, weight as int))),
    ))]
    pub(super) fn add_float_by(&mut self, value: f64, weight: i64, encode: impl FnOnce(f64) -> u64) {
        let word = encode(value);
        self.add_bits(word, weight);
    }

    /// Adds the double with these bits with a signed multiplicity. A negative weight retracts.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures forall|tally: Tally| #[trigger] old(self).stands(tally)
            ==> final(self).stands(tally.plus(Tally::of_float(bits, weight as int))),
    ))]
    pub(super) fn add_bits(&mut self, bits: u64, weight: i64) {
        let exponent = (bits >> 52) & 0x7ff;
        let fraction = bits & 0xf_ffff_ffff_ffff;
        let negative = bits >> 63 != 0;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert((bits & 0xf_ffff_ffff_ffff) <= 0xf_ffff_ffff_ffff) by (bit_vector);
            assert(((bits & 0xf_ffff_ffff_ffff) | 0x10_0000_0000_0000) == (bits & 0xf_ffff_ffff_ffff) + 0x10_0000_0000_0000) by (bit_vector);
            assert(((bits >> 52) & 0x7ff) <= 0x7ff) by (bit_vector);
            assert(wraps(0, 0, word(), 0));
        }
        if exponent == 0x7ff {
            let more = weight as i128;
            if fraction != 0 { self.nan = wrapped(self.nan, more); }
            else if negative { self.negative_infinity = wrapped(self.negative_infinity, more); }
            else { self.positive_infinity = wrapped(self.positive_infinity, more); }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|tally: Tally| #[trigger] old(self).stands(tally) implies
                    self.stands(tally.plus(Tally::of_float(bits, weight as int))) by {
                    let size = word();
                    assert(wraps(weight as int, weight as int, size, 0));
                    same_sum(old(self).nan as int, tally.nan, weight as int, weight as int, size);
                    same_sum(old(self).positive_infinity as int, tally.up, weight as int, weight as int, size);
                    same_sum(old(self).negative_infinity as int, tally.down, weight as int, weight as int, size);
                    if fraction != 0 {
                        same_through(self.nan as int, old(self).nan + weight, tally.nan + weight, size);
                    } else if negative {
                        same_through(self.negative_infinity as int, old(self).negative_infinity + weight, tally.down + weight, size);
                    } else {
                        same_through(self.positive_infinity as int, old(self).positive_infinity + weight, tally.up + weight, size);
                    }
                }
            }
            return;
        }
        let (mantissa, position) = if exponent == 0 { (fraction, 0) } else { (fraction | 0x10_0000_0000_0000, exponent as u32 - 1) };
        let copies = if weight < 0 { -(weight as i128) } else { weight as i128 } as u128;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(mantissa * copies <= 0x20_0000_0000_0000 * 0x8000_0000_0000_0000) by (nonlinear_arith)
                requires mantissa <= 0x20_0000_0000_0000, copies <= 0x8000_0000_0000_0000;
        }
        let less = negative != (weight < 0);
        self.add_units(mantissa as u128 * copies, position, less);
        #[cfg(verus_keep_ghost)]
        proof! {
            let power = pow2(position as nat) as int;
            let sign = if negative { -1int } else { 1int };
            let turn = if weight < 0 { -1int } else { 1int };
            assert((if less { -1int } else { 1 }) == sign * turn);
            assert(units(bits) == sign * (mantissa * power)) by {
                assert(self::mantissa(bits) == mantissa && self::negative(bits) == negative);
                assert(shift(bits) == position as nat);
                let magnitude = mantissa * power;
                assert(-1int * magnitude == -magnitude && 1int * magnitude == magnitude) by (nonlinear_arith);
            }
            assert((sign * turn) * ((mantissa * copies) * power) == (sign * (mantissa * power)) * weight) by (nonlinear_arith)
                requires weight == turn * copies;
        }
    }

    /// Adds an exact integer, such as a signed integer subtotal.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures forall|tally: Tally| #[trigger] old(self).stands(tally)
            ==> final(self).stands(Tally { sum: tally.sum + value * pow2(UNIT as nat), ..tally }),
    ))]
    pub fn add_integer(&mut self, value: i128) {
        // The least value has no positive counterpart in its own type.
        let magnitude = if value < 0 { -(value + 1) as u128 + 1 } else { value as u128 };
        self.add_units(magnitude, UNIT, value < 0);
        #[cfg(verus_keep_ghost)]
        proof! {
            let power = pow2(UNIT as nat) as int;
            let sign = if value < 0 { -1int } else { 1int };
            assert(sign * (magnitude * power) == value * power) by (nonlinear_arith) requires value == sign * magnitude;
        }
    }

    /// Add another exact sum, for example one fragment's state.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures forall|tally: Tally, more: Tally| #[trigger] old(self).stands(tally) && #[trigger] other.stands(more)
            ==> final(self).stands(tally.plus(more)),
    ))]
    pub fn merge(&mut self, other: &Self) {
        add_limbs(&mut self.limbs, &other.limbs);
        self.nan = wrapped(self.nan, other.nan);
        self.positive_infinity = wrapped(self.positive_infinity, other.positive_infinity);
        self.negative_infinity = wrapped(self.negative_infinity, other.negative_infinity);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|tally: Tally, more: Tally| #[trigger] old(self).stands(tally) && #[trigger] other.stands(more)
                implies self.stands(tally.plus(more)) by {
                let all = LIMBS as nat;
                let size = word();
                same_sum(low(old(self).limbs@, all), tally.sum, low(other.limbs@, all), more.sum, place(all));
                same_through(low(self.limbs@, all), low(old(self).limbs@, all) + low(other.limbs@, all), tally.sum + more.sum, place(all));
                same_sum(old(self).nan as int, tally.nan, other.nan as int, more.nan, size);
                same_through(self.nan as int, old(self).nan + other.nan, tally.nan + more.nan, size);
                same_sum(old(self).positive_infinity as int, tally.up, other.positive_infinity as int, more.up, size);
                same_through(self.positive_infinity as int, old(self).positive_infinity + other.positive_infinity, tally.up + more.up, size);
                same_sum(old(self).negative_infinity as int, tally.down, other.negative_infinity as int, more.down, size);
                same_through(self.negative_infinity as int, old(self).negative_infinity + other.negative_infinity, tally.down + more.down, size);
            }
        }
    }

    /// Whether no NaN or infinity was retracted more often than it was added.
    /// [`Self::value`] answers only for such a multiset.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|tally: Tally| #[trigger] self.stands(tally) && tally.fits()
            ==> out == (tally.nan >= 0 && tally.up >= 0 && tally.down >= 0),
    ))]
    pub fn is_multiset(&self) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|tally: Tally| #[trigger] self.stands(tally) && tally.fits() implies
                self.nan == tally.nan && self.positive_infinity == tally.up && self.negative_infinity == tally.down by {
                same_is_equal(self.nan as int, tally.nan, word());
                same_is_equal(self.positive_infinity as int, tally.up, word());
                same_is_equal(self.negative_infinity as int, tally.down, word());
            }
        }
        self.nan >= 0 && self.positive_infinity >= 0 && self.negative_infinity >= 0
    }
}

/// Adds `more` to `limbs`, modulo their size.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures same(
        low(final(limbs)@, N as nat), low(old(limbs)@, N as nat) + low(more@, N as nat), place(N as nat),
    ),
))]
pub(super) fn add_limbs<const N: usize>(limbs: &mut [u64; N], more: &[u64; N]) {
    let mut carry = false;
    let mut i = 0usize;
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost was = limbs@; }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= N,
            limbs@.len() == N,
            was.len() == N,
            forall|j: int| i <= j < N ==> limbs@[j] == was[j],
            low(limbs@, i as nat) + (if carry { 1int } else { 0int }) * place(i as nat) == low(was, i as nat) + low(more@, i as nat),
        decreases N - i,
    ))]
    while i < N {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = limbs@;
            let ghost held = if carry { 1int } else { 0int };
        }
        let (sum, next) = add_limb(limbs[i], more[i], carry);
        limbs[i] = sum;
        carry = next;
        #[cfg(verus_keep_ghost)]
        proof! {
            low_reads_its_limbs(limbs@, before, i as nat);
            one_more_limb(
                low(before, i as nat), sum as int, was[i as int] as int, more@[i as int] as int, held,
                if next { 1int } else { 0int }, 1, place(i as nat), low(was, i as nat), low(more@, i as nat),
            );
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        let all = N as nat;
        let turns = if carry { -1int } else { 0int };
        assert(turns * place(all) == -((if carry { 1int } else { 0int }) * place(all))) by (nonlinear_arith)
            requires turns == if carry { -1int } else { 0int };
        assert(wraps(low(limbs@, all), low(was, all) + low(more@, all), place(all), turns));
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LinearSum {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.stands(Tally::none()), !out.split()))]
    pub fn empty() -> Self {
        #[cfg(verus_keep_ghost)]
        proof! { assert(wraps(0, 0, word(), 0)); }
        Self { contributors: 0, floats: 0, integer: 0, fraction: None }
    }

    /// An integer-only partial already counts its rows, regardless of the total.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.counted() == contributors, out.whole() == sum, !out.split(),
        out.stands(Tally { contributors: contributors as int, integer: sum as int, ..Tally::none() }),
    ))]
    pub fn integers(sum: i128, contributors: i128) -> Self {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(wraps(contributors as int, contributors as int, word(), 0));
            assert(wraps(sum as int, sum as int, word(), 0));
            assert(wraps(0, 0, word(), 0));
        }
        Self { contributors, floats: 0, integer: sum, fraction: None }
    }

    /// Add an integer contributor with a signed multiplicity.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            final(self).split() == old(self).split(),
            forall|tally: Tally| #[trigger] old(self).stands(tally)
                ==> final(self).stands(tally.plus(Tally::of_integer(value as int, weight as int))),
    ))]
    pub fn add_integer(&mut self, value: i64, weight: i64) {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(-0x4000_0000_0000_0000_0000_0000_0000_0000 <= value * weight <= 0x4000_0000_0000_0000_0000_0000_0000_0000) by (nonlinear_arith)
                requires -0x8000_0000_0000_0000 <= value <= 0x7fff_ffff_ffff_ffff, -0x8000_0000_0000_0000 <= weight <= 0x7fff_ffff_ffff_ffff;
        }
        let more = value as i128 * weight as i128;
        self.contributors = wrapped(self.contributors, weight as i128);
        self.integer = wrapped(self.integer, more);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|tally: Tally| #[trigger] old(self).stands(tally) implies
                self.stands(tally.plus(Tally::of_integer(value as int, weight as int))) by {
                let size = word();
                let added = Tally::of_integer(value as int, weight as int);
                assert(wraps(weight as int, weight as int, size, 0));
                assert(wraps(more as int, more as int, size, 0));
                same_sum(old(self).contributors as int, tally.contributors, weight as int, weight as int, size);
                same_through(self.contributors as int, old(self).contributors + weight, tally.contributors + weight, size);
                same_sum(old(self).integer as int, tally.integer, more as int, more as int, size);
                same_through(self.integer as int, old(self).integer + more, tally.integer + more, size);
                assert(added.floats == 0 && added.sum == 0 && added.nan == 0 && added.up == 0 && added.down == 0);
                if let Some(fraction) = self.fraction { assert(fraction.stands(tally)); }
            }
        }
    }

    /// Use the word supplied for this very input, including a nonfinite one.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires call_requires(encode, (value,)),
        ensures
            final(self).split(),
            exists|bits: u64| #[trigger] call_ensures(encode, (value,), bits)
                && forall|tally: Tally| #[trigger] old(self).stands(tally)
                    ==> final(self).stands(tally.plus(Tally::of_float(bits, weight as int))),
    ))]
    pub(super) fn add_float_by(&mut self, value: f64, weight: i64, encode: impl FnOnce(f64) -> u64) {
        let bits = encode(value);
        self.add_bits(bits, weight);
    }

    /// Adds the double with these bits as a contributor with a signed multiplicity.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            final(self).split(),
            forall|tally: Tally| #[trigger] old(self).stands(tally)
                ==> final(self).stands(tally.plus(Tally::of_float(bits, weight as int))),
    ))]
    pub fn add_bits(&mut self, bits: u64, weight: i64) {
        let more = weight as i128;
        self.contributors = wrapped(self.contributors, more);
        self.floats = wrapped(self.floats, more);
        let mut fraction = match self.fraction.take() {
            Some(held) => held,
            None => Box::new(ExactSum::zero()),
        };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost held = *fraction; }
        fraction.add_bits(bits, weight);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|tally: Tally| #[trigger] old(self).stands(tally) implies
                fraction.stands(tally.plus(Tally::of_float(bits, weight as int))) by {
                if old(self).fraction is None { assert(held.stands(Tally::none())); }
                assert(held.stands(tally));
            }
        }
        self.fraction = Some(fraction);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|tally: Tally| #[trigger] old(self).stands(tally) implies
                self.stands(tally.plus(Tally::of_float(bits, weight as int))) by {
                let size = word();
                assert(wraps(weight as int, weight as int, size, 0));
                assert(wraps(0, 0, size, 0));
                same_sum(old(self).contributors as int, tally.contributors, weight as int, weight as int, size);
                same_through(self.contributors as int, old(self).contributors + weight, tally.contributors + weight, size);
                same_sum(old(self).floats as int, tally.floats, weight as int, weight as int, size);
                same_through(self.floats as int, old(self).floats + weight, tally.floats + weight, size);
            }
        }
    }

    /// Add another state, for example one partition's or one page's.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures forall|tally: Tally, more: Tally| #[trigger] old(self).stands(tally) && #[trigger] other.stands(more)
            ==> final(self).stands(tally.plus(more)),
    ))]
    pub fn merge(&mut self, other: &Self) {
        self.contributors = wrapped(self.contributors, other.contributors);
        self.floats = wrapped(self.floats, other.floats);
        self.integer = wrapped(self.integer, other.integer);
        if let Some(added) = &other.fraction {
            let mut fraction = match self.fraction.take() {
                Some(held) => held,
                None => Box::new(ExactSum::zero()),
            };
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost held = *fraction; }
            fraction.merge(added);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|tally: Tally, more: Tally| #[trigger] old(self).stands(tally) && #[trigger] other.stands(more)
                    implies fraction.stands(tally.plus(more)) by {
                    if old(self).fraction is None { assert(held.stands(Tally::none())); }
                    assert(held.stands(tally));
                    assert(added.stands(more));
                }
            }
            self.fraction = Some(fraction);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|tally: Tally, more: Tally| #[trigger] old(self).stands(tally) && #[trigger] other.stands(more)
                implies self.stands(tally.plus(more)) by {
                let size = word();
                same_sum(old(self).contributors as int, tally.contributors, other.contributors as int, more.contributors, size);
                same_through(self.contributors as int, old(self).contributors + other.contributors, tally.contributors + more.contributors, size);
                same_sum(old(self).floats as int, tally.floats, other.floats as int, more.floats, size);
                same_through(self.floats as int, old(self).floats + other.floats, tally.floats + more.floats, size);
                same_sum(old(self).integer as int, tally.integer, other.integer as int, more.integer, size);
                same_through(self.integer as int, old(self).integer + other.integer, tally.integer + more.integer, size);
                if let Some(fraction) = self.fraction {
                    if other.fraction is None { assert(fraction.stands(tally)); }
                }
            }
        }
    }

    /// The net count of non-null contributors.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.counted()))]
    pub fn contributors(&self) -> i128 { self.contributors }

    /// Heap bytes held beyond the inline state.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out as nat == if self.split() { vstd::layout::size_of::<ExactSum>() } else { 0 },
    ))]
    pub fn retained_bytes(&self) -> usize {
        match &self.fraction {
            Some(_) => std::mem::size_of::<ExactSum>(),
            None => 0,
        }
    }

    /// Whether the integer, floating, NaN and infinity contributor counts
    /// are all non-negative, as every admitted multiset's are. A state that
    /// takes signed changes refuses the change that breaks this.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|tally: Tally| #[trigger] self.stands(tally) && tally.fits() ==> out == tally.is_multiset(),
    ))]
    pub fn is_multiset(&self) -> bool {
        let numbers = match &self.fraction {
            Some(fraction) => fraction.is_multiset(),
            None => true,
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|tally: Tally| #[trigger] self.stands(tally) && tally.fits() implies
                self.contributors == tally.contributors && self.floats == tally.floats
                    && numbers == (tally.nan >= 0 && tally.up >= 0 && tally.down >= 0) by {
                a_state_holds_its_totals(*self, tally);
                if let Some(fraction) = self.fraction { assert(fraction.stands(tally)); }
            }
        }
        self.floats >= 0 && self.contributors >= self.floats && numbers
    }
}
