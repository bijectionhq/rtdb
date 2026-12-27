//! The parts of a decision whose bytes another library defines.
//!
//! `layout.rs` states where each part goes. The Verus area `decision_encoding` replaces this file with a specification of
//! the same functions, so that each one loses nothing is what the proof takes from the standard library and `uuid`:
//! a string is its UTF-8 bytes, a row key its own, and an id its 16 bytes.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[path = "leaf_step.rs"]
mod leaf_step;

use std::num::NonZeroU64;

pub(super) type Text = String;

pub(super) fn text(text: &Text) -> &[u8] { leaf_step::utf8(text.as_bytes()) }

pub(super) fn row_key(key: &bytes::Bytes) -> &[u8] { leaf_step::row_bytes(key) }

pub(super) fn event(id: &uuid::Uuid) -> &[u8; 16] { leaf_step::event_bytes(id.as_bytes()) }

pub(super) fn raised(value: &NonZeroU64) -> u64 { leaf_step::raised_word(value.get()) }
