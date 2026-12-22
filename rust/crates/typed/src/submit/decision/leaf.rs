//! The parts of a decision whose bytes another library defines.
//!
//! `layout.rs` states where each part goes. The Verus area `decision_encoding` replaces this file with a specification of
//! the same functions, so that each one loses nothing is what the proof takes from the standard library and `uuid`:
//! a string is its UTF-8 bytes, a row key its own, a float its bits, an id its 16 bytes, and a map its entries in the order of their names.

use std::{collections::BTreeMap, num::NonZeroU64};

use crate::{fence::FenceKey, model::{F32, F64, Value}};

pub(super) type Text = String;
pub(super) type Single = F32;
pub(super) type Fields = BTreeMap<String, Value>;

pub(super) fn text(text: &Text) -> &[u8] { text.as_bytes() }

pub(super) fn row_key(key: &bytes::Bytes) -> &[u8] { key }

pub(super) fn double(value: &F64) -> u64 { value.0.to_bits() }

pub(super) fn single(value: &Single) -> u32 { value.0.to_bits() }

pub(super) fn event(id: &uuid::Uuid) -> &[u8; 16] { id.as_bytes() }

pub(super) fn fence_key(key: &FenceKey) -> [u8; 32] { key.bytes() }

pub(super) fn raised(value: &NonZeroU64) -> u64 { value.get() }

pub(super) fn entries(fields: &Fields) -> Vec<(&Text, &Value)> { fields.iter().collect() }
