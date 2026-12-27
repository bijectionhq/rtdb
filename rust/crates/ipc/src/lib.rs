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

use arrow_buffer::Buffer;
use arrow_data::ArrayData;
use rtdb_value::error::{Anomaly, Result};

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

pub use admission::*;
pub use file::{BlockFault, FilePages, FileReader, block_header, file_block};
pub use read::*;
pub use record_spans::RecordSpans;
pub use write::*;

use arrow_tail::TailFault;

const STREAM_ALIGNMENT: usize = 8;

impl std::fmt::Display for TailFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Short => "Arrow file is shorter than its footer",
            Self::Magic => "Arrow file does not contain correct footer",
            Self::Length => "Arrow footer length is negative",
            Self::Exceeds => "Arrow footer exceeds its file",
        })
    }
}

pub fn invalid(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(rtdb_columnar::errors::INVALID_ARROW, error.to_string())
}

/// The bytes of a place that a length or an offset in a file named.
pub fn within(bytes: &[u8], place: std::ops::Range<usize>) -> Result<&[u8]> {
    bytes.get(place).ok_or_else(|| invalid("Arrow place passes the end of its bytes"))
}

/// The message in the metadata of a file block.
pub fn block_root(metadata: &[u8]) -> Result<rtdb_arrow_ipc::Message<'_>> {
    rtdb_arrow_ipc::root_as_message(within(metadata, file::block_header(metadata)?)?).map_err(invalid)
}

/// The zeros of an alignment gap.
pub fn zeros(gap: usize) -> &'static [u8] {
    const ZEROS: &[u8; 64] = &[0; 64];
    lib_w42_step::padding(ZEROS, gap)
}

pub fn buffer_of(data: &ArrayData, position: usize) -> Result<&Buffer> {
    data.buffers().get(position).ok_or_else(|| invalid("Arrow column lacks a buffer of its layout"))
}

pub fn child_of(data: &ArrayData, position: usize) -> Result<&ArrayData> {
    data.child_data().get(position).ok_or_else(|| invalid("Arrow column lacks a child of its layout"))
}

pub fn read_error(error: std::io::Error) -> Anomaly { crate::errors::unread(error, invalid) }

#[cfg(test)]
mod tests;
