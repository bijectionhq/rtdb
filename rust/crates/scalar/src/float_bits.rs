//! The equality classes and order of binary64 values, on their bits.
//!
//! `key` is the key relation's word: the binary64 total order, negative zero before positive zero and every NaN one
//! value after positive infinity. `numeric` is the value SQL reads: both zeros are one
//! zero. The two keys of the zeros are adjacent, so identifying them changes no strict comparison (`numeric_key`).
//! `arithmetic` reads the bitwise specs as numbers (`not_number`, `word_of`, `number_of`), which link area
//! `float_bits` proves equal to Lean `RTDB.Query.Binary64`; there `keyRelation_decode` and `sqlRelation_decode`
//! show the two relations of `RTDB.Query.Relational`, on decoded bits, are the orders of these words.
//! `scaled_of` reads a finite value exactly, as an integer multiple of `2^-1074` (`field_of`, `fraction_of`,
//! `significand_of`, `place_of`); `crate::scalar_order::int_float` compares integers against it.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

const SIGN: u64 = 0x8000_0000_0000_0000;
const MAGNITUDE: u64 = 0x7fff_ffff_ffff_ffff;
const INFINITE: u64 = 0x7ff0_0000_0000_0000;
const QUIET_NAN: u64 = 0x7ff8_0000_0000_0000;

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn nan(bits: u64) -> bool { bits & 0x7fff_ffff_ffff_ffff > 0x7ff0_0000_0000_0000 }

    /// Typed equality: every NaN is one value, and the two zeros are distinct.
    pub open spec fn equal(a: u64, b: u64) -> bool { a == b || nan(a) && nan(b) }

    pub open spec fn key_of(bits: u64) -> u64 {
        if nan(bits) { u64::MAX } else if bits & 0x8000_0000_0000_0000 == 0 { bits ^ 0x8000_0000_0000_0000 } else { !bits }
    }

    pub open spec fn canonical_of(bits: u64) -> u64 { if nan(bits) { 0x7ff8_0000_0000_0000 } else { bits } }

    /// The word of a float that keeps the bits of a NaN: `key_of` of every number, and one word for each NaN.
    pub open spec fn retained_of(bits: u64) -> u64 {
        if bits & 0x8000_0000_0000_0000 == 0 { bits ^ 0x8000_0000_0000_0000 } else { !bits }
    }

    /// The bits that a retained word holds.
    pub open spec fn bits_of(word: u64) -> u64 {
        if word & 0x8000_0000_0000_0000 == 0 { !word } else { word ^ 0x8000_0000_0000_0000 }
    }

    /// The numeric value: the two zeros are one zero, and every NaN is the quiet NaN.
    pub open spec fn numeric_of(bits: u64) -> u64 {
        if nan(bits) { 0x7ff8_0000_0000_0000 } else if bits == 0x8000_0000_0000_0000 { 0 } else { bits }
    }

    /// The bits without the sign bit, as a number.
    // lean-link: float_bits = RTDB.Query.Binary64.magnitude
    pub open spec fn magnitude_of(bits: u64) -> nat {
        if bits < 9223372036854775808 { bits as nat } else { (bits - 9223372036854775808) as nat }
    }

    /// A NaN, read arithmetically: a magnitude above infinity's (`0x7ff0_0000_0000_0000`).
    // lean-link: float_bits = RTDB.Query.Binary64.isNan
    pub open spec fn not_number(bits: u64) -> bool {
        magnitude_of(bits) > 9218868437227405312
    }

    /// The order word, read arithmetically: every NaN the greatest word, a sign-clear value above every sign-set
    /// one, sign-set values in reverse. Lean `RTDB.Query.Binary64.word` (link area `float_bits`).
    // lean-link: float_bits = RTDB.Query.Binary64.word
    pub open spec fn word_of(bits: u64) -> nat {
        if not_number(bits) {
            18446744073709551615
        } else if bits < 9223372036854775808 {
            bits as nat + 9223372036854775808
        } else {
            (18446744073709551615 - bits) as nat
        }
    }

    /// The numeric form, read arithmetically. Lean `RTDB.Query.Binary64.numeric` (link area `float_bits`).
    // lean-link: float_bits = RTDB.Query.Binary64.numeric
    pub open spec fn number_of(bits: u64) -> nat {
        if not_number(bits) { 9221120237041090560 } else if bits == 9223372036854775808 { 0 } else { bits as nat }
    }

    /// The exponent field: the magnitude's bits above its 52 fraction bits. Lean `RTDB.Query.Binary64.field`.
    // lean-link: float_bits = RTDB.Query.Binary64.field
    pub open spec fn field_of(bits: u64) -> nat { magnitude_of(bits) / 4503599627370496 }

    /// The fraction: the magnitude's low 52 bits. Lean `RTDB.Query.Binary64.fraction`.
    // lean-link: float_bits = RTDB.Query.Binary64.fraction
    pub open spec fn fraction_of(bits: u64) -> nat {
        (magnitude_of(bits) - field_of(bits) * 4503599627370496) as nat
    }

    /// The significand of a finite value: the fraction under the hidden bit, which a zero field (a zero or a
    /// subnormal) lacks. Lean `RTDB.Query.Binary64.significand`.
    // lean-link: float_bits = RTDB.Query.Binary64.significand
    pub open spec fn significand_of(bits: u64) -> nat {
        if field_of(bits) == 0 { fraction_of(bits) } else { fraction_of(bits) + 4503599627370496 }
    }

    /// The place of the significand's lowest bit, counted from 2^-1074: a finite value is
    /// `±significand * 2^(place - 1074)`. Lean `RTDB.Query.Binary64.place`.
    // lean-link: float_bits = RTDB.Query.Binary64.place
    pub open spec fn place_of(bits: u64) -> nat {
        if field_of(bits) == 0 { 0 } else { (field_of(bits) - 1) as nat }
    }

    /// `2^k`. Lean `RTDB.Query.Binary64.scale`.
    // lean-link: float_bits = RTDB.Query.Binary64.scale
    pub open spec fn scale(k: nat) -> nat
        decreases k,
    {
        if k == 0 { 1 } else { 2 * scale((k - 1) as nat) }
    }

    /// `2^k` is vstd's power, so a shift reads as a multiplication or a division.
    pub proof fn scale_pow2(k: nat)
        ensures
            scale(k) == vstd::arithmetic::power2::pow2(k),
        decreases k,
    {
        reveal(scale);
        if k == 0 {
            assert(scale(k) == 1);
            vstd::arithmetic::power2::lemma2_to64();
        } else {
            assert(scale(k) == 2 * scale((k - 1) as nat));
            scale_pow2((k - 1) as nat);
            vstd::arithmetic::power2::lemma_pow2_unfold(k);
        }
    }

    /// A finite value times `2^1074`, which is an integer: the exact value, nothing rounded.
    /// Lean `RTDB.Query.Binary64.scaled`.
    // lean-link: float_bits = RTDB.Query.Binary64.scaled
    pub open spec fn scaled_of(bits: u64) -> int {
        if bits < 9223372036854775808 {
            (significand_of(bits) * scale(place_of(bits))) as int
        } else {
            -((significand_of(bits) * scale(place_of(bits))) as int)
        }
    }

    /// The bitwise specs the functions below ensure are the arithmetic ones Lean reads: `key` computes `word_of`,
    /// `numeric` computes `number_of` and `is_nan` decides `not_number`.
    pub proof fn arithmetic(bits: u64)
        ensures
            nan(bits) == not_number(bits),
            key_of(bits) as nat == word_of(bits),
            numeric_of(bits) as nat == number_of(bits),
    {
        let (s, m) = (0x8000_0000_0000_0000u64, 0x7fff_ffff_ffff_ffffu64);
        assert(bits < s ==> bits & m == bits && bits & s == 0 && bits ^ s == (bits + s) as u64) by (bit_vector)
            requires s == 0x8000_0000_0000_0000u64, m == 0x7fff_ffff_ffff_ffffu64;
        assert(bits >= s ==> bits & m == (bits - s) as u64 && bits & s != 0 && !bits == (u64::MAX - bits) as u64)
            by (bit_vector)
            requires s == 0x8000_0000_0000_0000u64, m == 0x7fff_ffff_ffff_ffffu64;
    }

    /// Identifying the zeros moves negative zero's key up to positive zero's, its successor, and no other key.
    pub proof fn numeric_key(bits: u64)
        ensures
            key_of(numeric_of(bits)) == if bits == 0x8000_0000_0000_0000 { 0x8000_0000_0000_0000 } else { key_of(bits) },
            key_of(0x8000_0000_0000_0000) == 0x7fff_ffff_ffff_ffff,
            key_of(0) == 0x8000_0000_0000_0000,
            (key_of(bits) == 0x7fff_ffff_ffff_ffff) == (bits == 0x8000_0000_0000_0000),
    {
        let (s, m, i, q) = (0x8000_0000_0000_0000u64, 0x7fff_ffff_ffff_ffffu64, 0x7ff0_0000_0000_0000u64, 0x7ff8_0000_0000_0000u64);
        assert(q & m > i) by (bit_vector)
            requires q == 0x7ff8_0000_0000_0000u64, m == 0x7fff_ffff_ffff_ffffu64, i == 0x7ff0_0000_0000_0000u64;
        assert(!(0u64 & m > i) && 0u64 & s == 0 && 0u64 ^ s == s) by (bit_vector)
            requires s == 0x8000_0000_0000_0000u64, m == 0x7fff_ffff_ffff_ffffu64, i == 0x7ff0_0000_0000_0000u64;
        assert(!(s & m > i) && s & s != 0 && !s == m) by (bit_vector)
            requires s == 0x8000_0000_0000_0000u64, m == 0x7fff_ffff_ffff_ffffu64, i == 0x7ff0_0000_0000_0000u64;
        assert(bits & s == 0 ==> bits ^ s >= s) by (bit_vector) requires s == 0x8000_0000_0000_0000u64;
        assert(bits & s != 0 && !bits == m ==> bits == s) by (bit_vector)
            requires s == 0x8000_0000_0000_0000u64, m == 0x7fff_ffff_ffff_ffffu64;
    }

    /// Two values that SQL's order ties have one numeric form, so a hash of that form never separates them.
    pub proof fn numeric_classes(a: u64, b: u64)
        ensures
            (key_of(numeric_of(a)) == key_of(numeric_of(b))) == (numeric_of(a) == numeric_of(b)),
    {
        classes(numeric_of(a), numeric_of(b));
        assert(!(0u64 & 0x7fff_ffff_ffff_ffff > 0x7ff0_0000_0000_0000)) by (bit_vector);
    }

    /// Every float is read back from its retained word, bit for bit, and a number has the word of its key.
    pub proof fn retained_words(bits: u64)
        ensures
            bits_of(retained_of(bits)) == bits,
            retained_of(bits_of(bits)) == bits,
            !nan(bits) ==> retained_of(bits) == key_of(bits),
    {
        let s = 0x8000_0000_0000_0000u64;
        assert(!(!bits) == bits && (bits ^ s) ^ s == bits) by (bit_vector);
        assert(bits & s == 0 ==> (bits ^ s) & s != 0 && !bits & s != 0) by (bit_vector)
            requires s == 0x8000_0000_0000_0000u64;
        assert(bits & s != 0 ==> (bits ^ s) & s == 0 && !bits & s == 0) by (bit_vector)
            requires s == 0x8000_0000_0000_0000u64;
    }

    /// The order key and the stored form separate exactly the same values.
    pub proof fn classes(a: u64, b: u64)
        ensures
            (key_of(a) == key_of(b)) == equal(a, b),
            (canonical_of(a) == canonical_of(b)) == equal(a, b),
    {
        let (s, m, i, q) = (0x8000_0000_0000_0000u64, 0x7fff_ffff_ffff_ffffu64, 0x7ff0_0000_0000_0000u64, 0x7ff8_0000_0000_0000u64);
        assert(q & m > i) by (bit_vector)
            requires q == 0x7ff8_0000_0000_0000u64, m == 0x7fff_ffff_ffff_ffffu64, i == 0x7ff0_0000_0000_0000u64;
        assert(a & s == 0 && b & s == 0 && a ^ s == b ^ s ==> a == b) by (bit_vector);
        assert(!a == !b ==> a == b) by (bit_vector);
        assert(a & s == 0 && b & s != 0 ==> a ^ s != !b) by (bit_vector) requires s == 0x8000_0000_0000_0000u64;
        assert(a & s != 0 && b & s == 0 ==> !a != b ^ s) by (bit_vector) requires s == 0x8000_0000_0000_0000u64;
        assert(!(a & m > i) ==> a ^ s != u64::MAX && !a != u64::MAX || a == 0) by (bit_vector)
            requires s == 0x8000_0000_0000_0000u64, m == 0x7fff_ffff_ffff_ffffu64, i == 0x7ff0_0000_0000_0000u64;
        assert(!(b & m > i) ==> b ^ s != u64::MAX && !b != u64::MAX || b == 0) by (bit_vector)
            requires s == 0x8000_0000_0000_0000u64, m == 0x7fff_ffff_ffff_ffffu64, i == 0x7ff0_0000_0000_0000u64;
        assert(0u64 & s == 0 && 0u64 ^ s != u64::MAX) by (bit_vector) requires s == 0x8000_0000_0000_0000u64;
    }
}

/// Whether the bits are a NaN.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == nan(bits)))]
pub const fn is_nan(bits: u64) -> bool { bits & MAGNITUDE > INFINITE }

/// The unsigned key of the total order. Negative zero precedes positive zero and NaN is last.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == key_of(bits)))]
pub const fn key(bits: u64) -> u64 {
    if is_nan(bits) { u64::MAX } else if bits & SIGN == 0 { bits ^ SIGN } else { !bits }
}

/// The word that a stored total and a covered field keep: [`key`] for every number, and the bits of each NaN apart.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == retained_of(bits)))]
pub const fn retained(bits: u64) -> u64 { if bits & SIGN == 0 { bits ^ SIGN } else { !bits } }

/// The bits that [`retained`] was given (`retained_words`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == bits_of(word)))]
pub const fn from_retained(word: u64) -> u64 { if word & SIGN == 0 { !word } else { word ^ SIGN } }

/// The bits of the value that has this [`key`]. The word of the NaNs gives the quiet NaN.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|bits: u64| #[trigger] key_of(bits) == word ==> out == canonical_of(bits),
))]
pub fn from_key(word: u64) -> u64 {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(0x7ff8_0000_0000_0000u64 & 0x7fff_ffff_ffff_ffff > 0x7ff0_0000_0000_0000) by (bit_vector);
        assert forall|bits: u64| #[trigger] key_of(bits) == word implies
            canonical_of(bits) == if word == u64::MAX { 0x7ff8_0000_0000_0000 } else { bits_of(word) } by {
            retained_words(bits);
            classes(bits, 0x7ff8_0000_0000_0000);
        }
    }
    if word == u64::MAX { QUIET_NAN } else { from_retained(word) }
}

/// The bits of the value whose [`key`] is `word`, and `None` for a word that no value has: those above the infinities, but
/// for the one word of the NaNs.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bits) ==> key_of(bits) == word && canonical_of(bits) == bits,
    out is None ==> forall|bits: u64| #[trigger] key_of(bits) != word,
))]
pub fn from_written_key(word: u64) -> Option<u64> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(0x7ff8_0000_0000_0000u64 & 0x7fff_ffff_ffff_ffff > 0x7ff0_0000_0000_0000) by (bit_vector);
        retained_words(word);
        retained_words(bits_of(word));
        assert forall|bits: u64| #[trigger] key_of(bits) == word && word != u64::MAX implies bits == bits_of(word) && !nan(bits) by {
            retained_words(bits);
        }
    }
    if word == u64::MAX { return Some(QUIET_NAN); }
    let bits = from_retained(word);
    if is_nan(bits) { None } else { Some(bits) }
}

/// The bits one value is stored under when its encoding is an identity.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == canonical_of(bits)))]
pub const fn canonical(bits: u64) -> u64 { if is_nan(bits) { QUIET_NAN } else { bits } }

/// The numeric value of a binary64: `-0.0` is `+0.0`, and every NaN is the quiet NaN.
/// SQL's one order compares the keys of these bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == numeric_of(bits)))]
pub const fn numeric(bits: u64) -> u64 {
    if is_nan(bits) { QUIET_NAN } else if bits == SIGN { 0 } else { bits }
}

/// Whether the range of a comparison with this order word answers it. Keys hold the zeros apart and `=` does not, so a
/// zero bounds no range. A NaN bounds none either.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (word != 0xffff_ffff_ffff_ffff && word != 0x8000_0000_0000_0000 && word != 0x7fff_ffff_ffff_ffff),
))]
pub const fn bounds_a_range(word: u64) -> bool { word != u64::MAX && word != SIGN && word != MAGNITUDE }
