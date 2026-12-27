//! Arrow IPC read, write, admission, and projection layouts.

use arrow_buffer::Buffer;
use arrow_data::ArrayData;
use rtdb_value::error::{Anomaly, Result};

pub mod admission;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod admission_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod allocation;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod buffer_layout;
mod canonical;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod canonical_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod column_shape;
pub mod copy_input;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod copy_input_step;
pub mod copy_stream;
mod decoded_schema;
mod event_projection;
pub mod flight;
pub mod funded;
mod nulls;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_cut;
pub mod pages;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod patch_room;
mod projection;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod projection_step;
pub mod read;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_step;
mod record_spans;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod record_spans_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod slice_rules;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod validity;
pub mod write;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod write_step;

pub use admission::*;
pub use read::*;
pub use record_spans::RecordSpans;
pub use write::*;

#[allow(unused_imports)]
use admission::{
    addressable, allocation_add, allocation_mul, codec_workspace,
    compressed_buffer_length, decoded_buffer_span, validate_lz4_frame,
};
#[allow(unused_imports)]
use allocation::{BLOCK_ALIGNMENT, arrow_descriptors, kept_buffer_bound};
#[allow(unused_imports)]
use read::{block_message, ipc_body_aligned};

use crate::arrow_tail::TailFault;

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

fn invalid(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(rtdb_columnar::errors::INVALID_ARROW, error.to_string())
}

/// The bytes of a place that a length or an offset in a file named.
fn within(bytes: &[u8], place: std::ops::Range<usize>) -> Result<&[u8]> {
    bytes.get(place).ok_or_else(|| invalid("Arrow place passes the end of its bytes"))
}

/// The message in the metadata of a file block.
fn block_root(metadata: &[u8]) -> Result<rtdb_arrow_ipc::Message<'_>> {
    rtdb_arrow_ipc::root_as_message(within(metadata, read::block_header(metadata)?)?).map_err(invalid)
}

/// The zeros of an alignment gap.
#[allow(clippy::indexing_slicing, reason = "Every caller aligns to 8 or 64 bytes, so a gap is shorter than 64.")]
pub(crate) fn zeros(gap: usize) -> &'static [u8] {
    const ZEROS: &[u8; 64] = &[0; 64];
    &ZEROS[..gap]
}

fn buffer_of(data: &ArrayData, position: usize) -> Result<&Buffer> {
    data.buffers().get(position).ok_or_else(|| invalid("Arrow column lacks a buffer of its layout"))
}

fn child_of(data: &ArrayData, position: usize) -> Result<&ArrayData> {
    data.child_data().get(position).ok_or_else(|| invalid("Arrow column lacks a child of its layout"))
}

fn read_error(error: std::io::Error) -> Anomaly { crate::errors::unread(error, invalid) }

#[cfg(test)]
mod tests;
