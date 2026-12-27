//! The standard library exposes a string's UTF-8 bytes and a float's raw bits.
//! The Verus area `ranked_answer` models those conversions and checks normalization in the layout.

use rtdb_typed_model::model::F64;

pub type Text = String;

pub(super) fn text(text: &Text) -> &[u8] { text.as_bytes() }

pub(super) fn bits(F64(value): &F64) -> u64 { value.to_bits() }
