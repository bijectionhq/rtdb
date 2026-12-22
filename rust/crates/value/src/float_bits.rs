//! The equality classes and order of binary64 values, on their bits.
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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == nan(bits)))]
const fn is_nan(bits: u64) -> bool { bits & MAGNITUDE > INFINITE }

/// The unsigned key of the total order. Negative zero precedes positive zero and NaN is last.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == key_of(bits)))]
pub const fn key(bits: u64) -> u64 {
    if is_nan(bits) { u64::MAX } else if bits & SIGN == 0 { bits ^ SIGN } else { !bits }
}

/// The bits one value is stored under when its encoding is an identity.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == canonical_of(bits)))]
pub const fn canonical(bits: u64) -> u64 { if is_nan(bits) { QUIET_NAN } else { bits } }
