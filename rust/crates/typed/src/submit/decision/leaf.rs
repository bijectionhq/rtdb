//! The parts of a decision whose bytes another library defines.
//!
//! `layout.rs` states where each part goes. The Verus area `decision_encoding` replaces this file with a specification of
//! the same functions, so that each one loses nothing is what the proof takes from the standard library and `uuid`:
//! a string is its UTF-8 bytes, a row key its own, a float its bits, an id its 16 bytes, and a map its entries in the order of their names.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[path = "leaf_step.rs"]
mod leaf_step;

use std::{collections::BTreeMap, num::NonZeroU64};

use crate::model::{F32, F64, Value};

pub(super) type Text = String;
pub(super) type Single = F32;
pub(super) type Fields = BTreeMap<String, Value>;

pub(super) fn text(text: &Text) -> &[u8] { leaf_step::utf8(text.as_bytes()) }

pub(super) fn row_key(key: &bytes::Bytes) -> &[u8] { leaf_step::row_bytes(key) }

pub(super) fn double(F64(value): &F64) -> u64 { leaf_step::double_word(value.to_le_bytes()) }

pub(super) fn single(F32(value): &Single) -> u32 { leaf_step::single_word(value.to_le_bytes()) }

pub(super) fn event(id: &uuid::Uuid) -> &[u8; 16] { leaf_step::event_bytes(id.as_bytes()) }

pub(super) fn raised(value: &NonZeroU64) -> u64 { leaf_step::raised_word(value.get()) }

/// Every field once, in the byte order of its name, whatever order they were inserted in. So two maps that hold the same
/// names with values of the same bytes give the same entries, and `put_fields` writes the same bytes for them.
/// `==` on maps asks less: it calls every NaN one value, and two NaNs of different bits are written apart.
pub(super) fn entries(fields: &Fields) -> Vec<(&Text, &Value)> {
    let mut entries = Vec::with_capacity(fields.len());
    for (name, value) in fields {
        leaf_step::append_field(&mut entries, name, value);
    }
    entries
}
