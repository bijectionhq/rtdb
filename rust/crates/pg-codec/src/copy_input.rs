//! Structural preflight and whole-input decoder bounds for Arrow COPY FROM.

use std::io::{self, Read, Seek, SeekFrom};
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::error::Anomaly;

use rtdb_ipc::{
    FileReader,
    admission::{BufferLayoutError, FileLayout, NOT_A_COUNT, checked_buffer_layout, data_block, footer_blocks, record_batch_descriptor_bound},
    admission_step::checked_allocation_add,
    allocation::{CopyCost, copy_body_end, copy_metadata, decoded_buffer_bound, row_descriptors},
    arrow_tail::{TAIL_BYTES, footer_place, tail_start},
    buffer_layout::LayoutFault,
    funded::sole_grant,
    read::{MessagePrefix, read_message_prefix, stream_batch_header, validate_decimal_metadata},
};

use crate::copy_input_step::{Overflow, by_columns, framed};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod copy_input_w50_step;

const BASE: usize = 65_536;

/// Keep framing refusals, malformed metadata/read errors and pass-through
/// anomalies distinct so the COPY envelope can render its existing errors.
#[derive(Debug)]
pub enum CopyInputError {
    Framing(&'static str),
    Read(String),
    Admission(Anomaly),
}

impl From<Anomaly> for CopyInputError {
    fn from(error: Anomaly) -> Self { Self::Admission(error) }
}

type Result<T> = std::result::Result<T, CopyInputError>;

/// A sum of the decoder's entitlement that some `usize` holds.
fn summed<T>(sum: Option<T>) -> Result<T> { sum.ok_or(CopyInputError::Framing("COPY allocation overflow")) }

/// Reads a completed file without lending its backing to decoded batches.
pub fn open_file(
    file: impl Read + Seek + Send + 'static, length: u64, memory: &Arc<MemoryBudget>,
) -> Result<(FileReader, Arc<MemoryReservation>)> {
    open_file_with_ranges(file, length, memory, None)
}

/// Preflights and lends record blocks from the same immutable COPY input.
pub fn open_retained_file(bytes: Bytes, memory: &Arc<MemoryBudget>) -> Result<(FileReader, Arc<MemoryReservation>)> {
    open_file_with_ranges(io::Cursor::new(bytes.clone()), bytes.len() as u64, memory, Some(bytes))
}

/// Reserves the full COPY decoder entitlement before reporting footer/message agreement errors.
/// The preflight and the reader use the same parsed blocks.
fn open_file_with_ranges(
    mut file: impl Read + Seek + Send + 'static, length: u64, memory: &Arc<MemoryBudget>, retained: Option<Bytes>,
) -> Result<(FileReader, Arc<MemoryReservation>)> {
    let mut bound = CopyCost::of(BASE);
    let at = tail_start(length, TAIL_BYTES as u64).ok_or(CopyInputError::Framing("Arrow file has no footer"))?;
    file.seek(SeekFrom::Start(at)).map_err(read_error)?;
    let mut tail = [0; TAIL_BYTES];
    file.read_exact(&mut tail).map_err(read_error)?;
    let Range { start, end } = footer_place(length, tail).map_err(read_error)?;
    let size = usize::try_from(end - start).map_err(read_error)?;
    let mut decoder = memory.reserve(copy_metadata(size, BASE).ok_or(CopyInputError::Framing("Arrow footer allocation overflow"))?)?;
    let mut bytes = vec![0; size];
    file.seek(SeekFrom::Start(start)).map_err(read_error)?;
    file.read_exact(&mut bytes).map_err(read_error)?;
    let footer = rtdb_arrow_ipc::root_as_footer(&bytes).map_err(read_error)?;
    let footer_bytes = copy_metadata(size, 0).ok_or(CopyInputError::Framing("Arrow footer overflow"))?;
    bound = summed(bound.with(footer_bytes, false))?;
    validate_decimal_metadata(footer.schema().ok_or(CopyInputError::Framing("Arrow footer has no schema"))?)?;
    let mut layout = Ok(FileLayout::empty(size));
    for (block, dictionary) in footer_blocks(&footer) {
        let offset = u64::try_from(block.offset()).map_err(read_error)?;
        file.seek(SeekFrom::Start(offset)).map_err(read_error)?;
        let (_, bytes) = message_allocation(&mut file, start, memory, &mut |file, prefix, header, message| {
            if let (Ok(checked), Some(message)) = (&mut layout, message) {
                let header_end = prefix.bytes().len() + header.len();
                if let Err(error) = data_block(block, start)
                    .and_then(|extent| checked.add_block(file, extent, header_end, dictionary, message))
                {
                    layout = Err(error);
                }
            }
        })?.ok_or(CopyInputError::Framing("Missing Arrow file message"))?;
        bound = summed(bound.with(bytes, !dictionary))?;
    }
    sole_grant(&mut decoder)?.cover(summed(bound.total())?)?;
    layout?;
    let ranges = retained.map(|input| move |range: Range<u64>| {
        let start = usize::try_from(range.start).ok()?;
        let end = usize::try_from(range.end).ok()?;
        (start <= end && end <= input.len()).then(|| input.slice(start..end))
    });
    let reader = FileReader::from_footer(file, footer, start, ranges)?;
    Ok((reader, decoder))
}

/// Calculates the stream-route decoder entitlement. Clean EOF and an EOS
/// marker both finish the preflight, and bytes after EOS are ignored.
/// The caller may retain reported headers as an optional cache of this input.
pub fn stream_decoder_bound(
    reader: &mut (impl Read + Seek),
    length: u64,
    memory: &Arc<MemoryBudget>,
    mut retain_header: impl FnMut(u64, &[u8], &[u8]),
) -> Result<usize> {
    let mut bound = CopyCost::of(BASE);
    reader.seek(SeekFrom::Start(0)).map_err(read_error)?;
    loop {
        let offset = reader.stream_position().map_err(read_error)?;
        let Some((record, bytes)) = message_allocation(reader, length, memory, &mut |_, prefix, metadata, _| {
            retain_header(offset, prefix.bytes(), metadata);
        })? else { break; };
        bound = summed(bound.with(bytes, record))?;
    }
    summed(bound.total())
}

fn message_allocation<R: Read + Seek>(
    reader: &mut R,
    end: u64,
    memory: &Arc<MemoryBudget>,
    inspect: &mut impl FnMut(&mut R, &MessagePrefix, &[u8], Option<&rtdb_arrow_ipc::Message<'_>>),
) -> Result<Option<(bool, usize)>> {
    let offset = reader.stream_position().map_err(read_error)?;
    if offset == end { return Ok(None); }
    let prefix = read_message_prefix(reader).map_err(read_error)?
        .ok_or_else(|| read_error(io::Error::from(io::ErrorKind::UnexpectedEof)))?;
    let length = usize::try_from(prefix.metadata_length).map_err(read_error)?;
    let Some(length) = copy_input_w50_step::metadata_size(length) else {
        inspect(reader, &prefix, &[], None);
        return Ok(None);
    };
    let _metadata = memory.reserve(copy_metadata(length, 8192).ok_or(CopyInputError::Framing("IPC metadata allocation overflow"))?)?;
    let mut metadata = vec![0; length];
    reader.read_exact(&mut metadata).map_err(read_error)?;
    let message = rtdb_arrow_ipc::root_as_message(&metadata).map_err(read_error)?;
    if let Some(schema) = message.header_as_schema() { validate_decimal_metadata(schema)?; }
    let body = reader.stream_position().map_err(read_error)?;
    let body_length = u64::try_from(message.bodyLength()).map_err(read_error)?;
    let next = copy_body_end(body, body_length, end)
        .ok_or(CopyInputError::Framing("IPC body exceeds file"))?;
    let record = message.header_as_record_batch().is_some();
    let bound = message_bound(reader, &message, length, body, body_length, record)?;
    reader.seek(SeekFrom::Start(next)).map_err(read_error)?;
    inspect(reader, &prefix, &metadata, Some(&message));
    Ok(Some((record, bound)))
}

fn message_bound<R: Read + Seek>(
    reader: &mut R, message: &rtdb_arrow_ipc::Message<'_>, length: usize, body: u64, body_length: u64, record: bool,
) -> Result<usize> {
    let body_bytes = usize::try_from(body_length).map_err(read_error)?;
    let mut bound = framed(length, body_bytes).map_err(framing_error)?;
    let Some(batch) = stream_batch_header(message) else { return Ok(bound); };
    let compressed = batch.compression().is_some();
    if by_columns(record, compressed) && let Ok(descriptors) = record_batch_descriptor_bound(batch) {
        bound = add(bound, descriptors)?;
    } else if let Some(nodes) = batch.nodes() {
        for node in nodes {
            let rows = usize::try_from(node.length()).map_err(read_error)?;
            let descriptors = row_descriptors(rows).ok_or(CopyInputError::Framing("IPC node allocation overflow"))?;
            bound = add(bound, descriptors)?;
        }
    }
    buffer_bound(reader, batch, body, body_bytes, compressed, bound)
}

fn buffer_bound<R: Read + Seek>(
    reader: &mut R, batch: rtdb_arrow_ipc::RecordBatch<'_>, body: u64, body_bytes: usize, compressed: bool, mut bound: usize,
) -> Result<usize> {
    for buffer in batch.buffers().into_iter().flatten() {
        let (_, decoded, _) = checked_buffer_layout(buffer, body_bytes, compressed, |start| {
            reader.seek(SeekFrom::Start(body + start as u64))?;
            let mut value = [0; 8];
            reader.read_exact(&mut value)?;
            Ok::<_, io::Error>(i64::from_le_bytes(value))
        }).map_err(|error| match error {
            BufferLayoutError::Unfit(LayoutFault::NotACount) => read_error(NOT_A_COUNT),
            BufferLayoutError::Unfit(LayoutFault::Overflow | LayoutFault::Outside) => {
                CopyInputError::Framing("Arrow buffer exceeds IPC body")
            }
            BufferLayoutError::Unfit(LayoutFault::MissingPrefix) => CopyInputError::Framing("Compressed Arrow buffer has no length"),
            BufferLayoutError::Read(error) => read_error(error),
        })?;
        let bytes = decoded_buffer_bound(decoded).ok_or(CopyInputError::Framing("Arrow decompression allocation overflow"))?;
        bound = add(bound, bytes)?;
    }
    Ok(bound)
}

fn framing_error(why: Overflow) -> CopyInputError {
    CopyInputError::Framing(match why {
        Overflow::Metadata => "IPC metadata allocation overflow",
        Overflow::Body => "IPC body allocation overflow",
        Overflow::Total => "COPY allocation overflow",
    })
}

fn add(left: usize, right: usize) -> Result<usize> { summed(checked_allocation_add(left, right)) }

fn read_error(error: impl std::fmt::Display) -> CopyInputError {
    CopyInputError::Read(error.to_string())
}
