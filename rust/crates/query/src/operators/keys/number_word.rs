//! What the hash of a key reads of a number.
//!
//! `=` compares numbers by value across integers, doubles and decimals, and holds both zeros for one number and every NaN
//! for one value. A table of keys looks only at the rows whose hash is the probe's, so numbers that are equal must be read
//! alike. A key hash takes a number only as a [`NumberWord`], and there is no way to make one from raw bits that keeps a
//! second zero or a second NaN. Verus area `equal_keys`.
//!
//! An unsigned integer above `i64` and a decimal come as the double nearest to their value. Trusted: that rounding
//! (`as f64`, `rtdb_storage_encoding::decimal_float`) reads only the value, so two decimals of one value at two scales give one
//! double, and it gives the double itself where the value is one.

#![allow(unexpected_cfgs)]

use rtdb_value::scalar_order::{Numeral, numeral};
#[cfg(verus_keep_ghost)]
use rtdb_value::scalar_order::is_numeral;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(super) struct NumberWord(Numeral);

#[cfg(verus_keep_ghost)]
verus! {

impl NumberWord {
    pub closed spec fn reads(self) -> Numeral { self.0 }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl NumberWord {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.reads() == Numeral::Integer(value)))]
    pub(super) fn integer(value: i64) -> Self { Self(Numeral::Integer(value)) }

    /// The word of a double given as bits, or of a number that the double is nearest to.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures is_numeral(bits, out.reads())))]
    pub(super) fn double(bits: u64) -> Self { Self(numeral(bits)) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.reads()))]
    pub(super) fn read(self) -> Numeral { self.0 }
}
