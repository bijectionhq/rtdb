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
mod type_children;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod type_rules_step;
pub mod write;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod write_step;

pub(crate) use buffers::STREAM_ALIGNMENT;
pub use buffers::{buffer_of, child_of, invalid, read_error, within, zeros};
pub use file_layout::block_root;
pub use admission::{
    BufferLayoutError, FileLayout, Lz4FrameError, NOT_A_COUNT, PAGE_READ_COPIES, StreamAdmission, StreamFrame,
    addressable, allocation_add, allocation_mul, block_message_bound, check_lz4_frame, checked_buffer_layout,
    codec_workspace, codec_workspace_bytes, compressed_buffer_length, contains_dense_union, data_block,
    decoded_buffer_span, dictionary_count, file_allocation_bound, footer_blocks, inspect_file,
    inspect_file_reserved, record_batch_descriptor_bound, retained_stream_schema_bound, stream_allocation_bound,
    stream_message, validate_lz4_batch, validate_lz4_frame, validate_lz4_lengths, visit_stream_frames,
};
pub use file::{BlockFault, FilePages, FileReader, block_header, file_block};
pub use read::{
    ArrowStream, MessagePrefix, OwnedStream, StreamSource, adapt_stream_batch, align_ipc_block, align_ipc_body,
    decode_schema_message, decode_stream_batch, ipc_body_aligned, message_fault, normalize_message_null_counts,
    read_message_prefix, read_schema_header, read_schema_message, read_stream, revalidate_normalized_message,
    schema_message_metadata, stream_batch_header, stream_batch_needs_normalization, validate_decimal_metadata,
};
pub use record_spans::RecordSpans;
pub use write::{
    ArrowFileBuffer, ArrowFileEncoder, ArrowFileWriter, PreparedArrowPage, UncompressedBuffer, encapsulate,
    encode_schema_message, encode_stream_batch, encode_tracked_stream_batch, write_arrow_stream, write_file,
    write_file_pages, write_file_pages_to, write_prefixed_arrow_stream, write_schema_header_with_options,
    write_schema_message, write_schema_message_with_options, write_stream, write_stream_to,
    write_uncompressed_stream_from_buffers,
};

#[cfg(test)]
mod tests;
