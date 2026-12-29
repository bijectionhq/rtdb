//! Storage keys, index declarations, membership filters and structural log records.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod derived;
mod derived_key;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod derived_step;
pub mod table_keys;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod table_keys_step;
pub mod ordered_index_key;
pub mod spatial_index_spec;
pub mod vector_index_spec;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod dated_file;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod trie_place;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_number;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod table_name;
pub mod log_record;
pub mod errors;
pub mod trie;
pub use table_keys::DataFormat;
