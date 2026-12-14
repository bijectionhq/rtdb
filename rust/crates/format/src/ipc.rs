//! Arrow IPC read, write, admission, and projection layouts.

use rtdb_value::error::Anomaly;

pub mod admission;
mod canonical;
pub mod copy_input;
pub mod copy_stream;
mod decoded_schema;
mod event_projection;
pub mod flight;
pub mod funded;
mod nulls;
pub mod pages;
mod projection;
pub mod read;
mod record_spans;
pub mod write;

pub use admission::*;
pub use projection::ProjectedPage;
pub use read::*;
pub use record_spans::RecordSpans;
pub use write::*;

#[allow(unused_imports)]
use admission::{
    allocation_add, allocation_mul, arrow_descriptors, codec_workspace,
    compressed_buffer_length, decoded_buffer_bound, decoded_buffer_span, validate_lz4_frame,
};
#[allow(unused_imports)]
use read::{block_message, ipc_body_aligned, read_block};

const STREAM_ALIGNMENT: usize = 8;

fn invalid(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(rtdb_columnar::errors::INVALID_ARROW, error.to_string())
}

fn read_error(error: std::io::Error) -> Anomaly {
    match error.downcast::<Anomaly>() {
        Ok(anomaly) => anomaly,
        Err(error) => invalid(error),
    }
}

#[cfg(test)]
mod tests;
