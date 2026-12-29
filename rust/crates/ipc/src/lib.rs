//! Arrow IPC messages under RTDB's memory accounts: the bounds of what a message makes a decoder allocate, the readers and
//! writers of streams, schemas and files, and the blocks of a file.
//!
//! The crate knows no stored object and no protocol. `rtdb-format` keeps the pages of events in these files, and a protocol
//! server puts these messages on its own wire.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

mod buffers;
mod file_layout;
mod framing;
mod retained;
pub mod fragment;
pub mod admission;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod admission_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod allocation;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod arrow_tail;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod buffer_layout;
pub mod canonical;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod canonical_step;
pub mod column_projection;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod column_shape;
mod decimal;
pub mod decoded_schema;
pub mod errors;
pub mod file;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod file_block;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod funded_step;
pub mod funded;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lib_w42_step;
pub mod nulls;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod patch_room;
pub mod read;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod read_step;
mod record_spans;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod record_spans_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod slice_rules;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod validity;
pub mod write;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod write_step;

pub(crate) use buffers::STREAM_ALIGNMENT;
pub use buffers::{buffer_of, child_of, invalid, read_error, within, zeros};
pub use file_layout::block_root;
pub use admission::*;
pub use file::{BlockFault, FilePages, FileReader, block_header, file_block};
pub use read::*;
pub use record_spans::RecordSpans;
pub use write::*;

#[cfg(test)]
mod tests;
