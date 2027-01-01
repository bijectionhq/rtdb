//! Message boundaries and the buffers a stream or file declares.

use std::ops::Range;

use rtdb_arrow_ipc::compression::Lz4Blocks;
use rtdb_columnar::ipc::message_place::{MessageFault, body_place, metadata_place};
use rtdb_value::error::{Anomaly, Result};

use crate::{
    admission_step::{self, StreamEnd}, buffers::allocation_add, invalid, within,
    buffer_layout::{LayoutFault, content, decoded_after, placed, prefixed},
};

/// What is wrong with the place of a message, where `outside` says which part passes the end of its bytes.
pub fn message_fault(fault: MessageFault, outside: &'static str) -> Anomaly {
    invalid(match fault {
        MessageFault::Prefix => "Arrow IPC prefix is truncated",
        MessageFault::Negative => "Arrow message states a negative length",
        MessageFault::Overflow => "Arrow allocation exceeds addressable memory",
        MessageFault::Outside => outside,
    })
}

pub fn compressed_buffer_length(body: &[u8], start: usize) -> Result<i64> {
    let prefix: [u8; 8] = body.get(start..allocation_add(start, 8)?).ok_or_else(|| invalid("Compressed Arrow buffer has no length"))?.try_into().map_err(invalid)?;
    Ok(i64::from_le_bytes(prefix))
}

pub fn decoded_buffer_span(
    buffer: &rtdb_arrow_ipc::Buffer, body_length: usize, compressed: bool,
    compressed_length: impl FnOnce(usize) -> Result<i64>,
) -> Result<(Range<usize>, usize, bool)> {
    checked_buffer_layout(buffer, body_length, compressed, compressed_length).map_err(|error| match error {
        BufferLayoutError::Unfit(LayoutFault::NotACount) => invalid(NOT_A_COUNT),
        BufferLayoutError::Unfit(LayoutFault::Overflow) => invalid("Arrow allocation exceeds addressable memory"),
        BufferLayoutError::Unfit(LayoutFault::Outside) => invalid("Arrow buffer exceeds its message body"),
        BufferLayoutError::Unfit(LayoutFault::MissingPrefix) => invalid("Compressed Arrow buffer has no length"),
        BufferLayoutError::Read(error) => error,
    })
}

pub const NOT_A_COUNT: &str = "An Arrow buffer states a negative offset or length, or one too large to address";

pub enum BufferLayoutError<E> {
    Unfit(LayoutFault),
    Read(E),
}

/// Where `buffer` lies in its body, how many bytes it decodes to, and whether a codec makes them. `compressed_length` reads
/// the length that stands at the start of a compressed buffer.
pub fn checked_buffer_layout<E>(
    buffer: &rtdb_arrow_ipc::Buffer,
    body_length: usize,
    compressed: bool,
    compressed_length: impl FnOnce(usize) -> std::result::Result<i64, E>,
) -> std::result::Result<(Range<usize>, usize, bool), BufferLayoutError<E>> {
    let span = placed(buffer.offset(), buffer.length(), body_length).map_err(BufferLayoutError::Unfit)?;
    let length = span.len();
    if !prefixed(length, compressed).map_err(BufferLayoutError::Unfit)? { return Ok((span, length, false)); }
    let stated = compressed_length(span.start).map_err(BufferLayoutError::Read)?;
    let (decoded, decompresses) = content(length, stated).map_err(BufferLayoutError::Unfit)?;
    Ok((span, decoded, decompresses))
}

pub fn validate_lz4_lengths(message: &rtdb_arrow_ipc::Message<'_>, body: &[u8]) -> Result<()> {
    let Some(batch) = message.header_as_record_batch().or_else(|| message.header_as_dictionary_batch().and_then(|batch| batch.data())) else { return Ok(()); };
    validate_lz4_batch(batch, body)
}

pub fn validate_lz4_batch(batch: rtdb_arrow_ipc::RecordBatch<'_>, body: &[u8]) -> Result<()> {
    if !batch.compression().is_some_and(|compression| compression.codec() == rtdb_arrow_ipc::CompressionType::LZ4_FRAME) { return Ok(()); }
    for buffer in batch.buffers().into_iter().flatten() {
        let (span, expected, decompresses) = decoded_buffer_span(buffer, body.len(), true, |start| {
            compressed_buffer_length(body, start)
        })?;
        if decompresses { validate_lz4_frame(within(body, span.start + 8..span.end)?, expected)?; }
    }
    Ok(())
}

pub fn validate_lz4_frame(bytes: &[u8], expected: usize) -> Result<()> {
    check_lz4_frame(bytes, expected).map_err(|error| match error {
        Lz4FrameError::Read(error) => invalid(error),
        Lz4FrameError::Oversize => invalid("LZ4 data exceeds its declared Arrow buffer length"),
        Lz4FrameError::Short => invalid("LZ4 data differs from its declared Arrow buffer length"),
    })
}

pub enum Lz4FrameError {
    Read(std::io::Error),
    Oversize,
    Short,
}

pub fn check_lz4_frame(bytes: &[u8], expected: usize) -> std::result::Result<(), Lz4FrameError> {
    let mut blocks = Lz4Blocks::new(bytes);
    let mut decoded = 0usize;
    loop {
        let block = blocks.next_length().map_err(Lz4FrameError::Read)?;
        if block == 0 { break; }
        decoded = decoded_after(decoded, block, expected).ok_or(Lz4FrameError::Oversize)?;
    }
    if decoded != expected { return Err(Lz4FrameError::Short); }
    Ok(())
}

pub fn visit_stream_frames<'a>(bytes: &'a [u8], terminated: bool, mut visit: impl FnMut(StreamFrame<'a>) -> Result<()>) -> Result<()> {
    let mut position = 0;
    while position < bytes.len() {
        let Some(frame) = stream_message(bytes, &mut position)? else { return stream_ended(true, terminated, position, bytes.len()); };
        visit(frame)?;
    }
    stream_ended(false, terminated, position, bytes.len())
}

fn stream_ended(marked: bool, terminated: bool, position: usize, length: usize) -> Result<()> {
    match admission_step::stream_end(marked, terminated, position, length) {
        StreamEnd::Whole => Ok(()),
        StreamEnd::Trailing => Err(invalid("Bytes follow IPC stream end marker")),
        StreamEnd::Unmarked => Err(invalid("IPC stream has no end marker")),
    }
}

pub struct StreamFrame<'a> {
    pub header: &'a [u8],
    pub message: rtdb_arrow_ipc::Message<'a>,
    pub body: Range<usize>,
}

pub fn stream_message<'a>(bytes: &'a [u8], position: &mut usize) -> Result<Option<StreamFrame<'a>>> {
    let place = metadata_place(bytes, *position).map_err(|fault| message_fault(fault, "Arrow stream metadata is truncated"))?;
    if place.is_empty() {
        *position = place.end;
        return Ok(None);
    }
    let metadata_end = place.end;
    let header = within(bytes, place)?;
    let message = rtdb_arrow_ipc::root_as_message(header).map_err(invalid)?;
    let body = body_place(metadata_end, message.bodyLength(), bytes.len())
        .map_err(|fault| message_fault(fault, "Arrow stream body is truncated"))?;
    *position = body.end;
    Ok(Some(StreamFrame { header, message, body }))
}
