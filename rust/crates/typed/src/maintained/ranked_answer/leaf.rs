//! The parts of a ranked answer whose bytes the standard library defines: a string is its UTF-8 bytes, and a float its bits,
//! where every NaN is one value as `F64` compares them. The Verus area `ranked_answer` replaces this file with a
//! specification of the same functions.

use crate::model::F64;

pub type Text = String;

pub(super) fn text(text: &Text) -> &[u8] { text.as_bytes() }

pub(super) fn float(F64(value): &F64) -> u64 { if value.is_nan() { f64::NAN.to_bits() } else { value.to_bits() } }
