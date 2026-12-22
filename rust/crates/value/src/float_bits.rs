//! The equality classes and order of binary64 values, on their bits.
//!
//! `key` is the key relation's word: the binary64 total order, negative zero before positive zero and every NaN one
//! value after positive infinity. `numeric` is the value SQL and the IEEE predicate relation read: both zeros are one
//! zero. The two keys of the zeros are adjacent, so identifying them changes no strict comparison (`numeric_key`).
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

    /// The numeric value: the two zeros are one zero, and every NaN is the quiet NaN.
    pub open spec fn numeric_of(bits: u64) -> u64 {
        if nan(bits) { 0x7ff8_0000_0000_0000 } else if bits == 0x8000_0000_0000_0000 { 0 } else { bits }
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

/// The bits one value is stored under when its encoding is an identity.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == canonical_of(bits)))]
pub const fn canonical(bits: u64) -> u64 { if is_nan(bits) { QUIET_NAN } else { bits } }

/// The numeric value of a binary64: `-0.0` is `+0.0`, and every NaN is the quiet NaN.
/// SQL's one order and the IEEE predicate relation compare the keys of these bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == numeric_of(bits)))]
pub const fn numeric(bits: u64) -> u64 {
    if is_nan(bits) { QUIET_NAN } else if bits == SIGN { 0 } else { bits }
}
