//! Structural preflight and whole-input decoder bounds for Arrow COPY FROM.

use std::io::{self, Read, Seek, SeekFrom};
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::error::Anomaly;

use super::{
    admission::{BufferLayoutError, FileLayout, NOT_A_COUNT, checked_buffer_layout, data_block, footer_blocks, record_batch_descriptor_bound},
    buffer_layout::LayoutFault,
    funded::sole_grant,
    read::{ArrowFile, MessagePrefix, read_message_prefix, stream_batch_header, validate_decimal_metadata},
};

use crate::arrow_tail::{TAIL_BYTES, footer_place};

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

struct DecoderBound {
    permanent: usize,
    largest_record: usize,
}

impl DecoderBound {
    fn new() -> Self { Self { permanent: BASE, largest_record: 0 } }

    fn add_message(&mut self, bound: usize, record: bool) -> Result<()> {
        if record {
            self.largest_record = self.largest_record.max(bound);
        } else {
            self.permanent = add(self.permanent, bound)?;
        }
        Ok(())
    }

    fn total(&self) -> Result<usize> { add(self.permanent, self.largest_record) }
}

/// Opens a completed file and reserves the full COPY decoder entitlement before reporting
/// footer/message agreement errors. The preflight and the reader use the same parsed blocks.
///
/// # Safety
/// Every retained range must expose the same immutable bytes as the completed file.
#[allow(unsafe_code)]
pub unsafe fn open_file<R, F>(
    mut file: R, length: u64, memory: &Arc<MemoryBudget>,
    retained_ranges: impl FnOnce(&R, &Arc<MemoryReservation>) -> Option<F>,
) -> Result<(ArrowFile, Arc<MemoryReservation>)>
where
    R: Read + Seek + Send + 'static,
    F: FnMut(Range<u64>) -> Option<Bytes> + Send + 'static,
{
    let mut bound = DecoderBound::new();
    let at = length.checked_sub(TAIL_BYTES as u64).ok_or(CopyInputError::Framing("Arrow file has no footer"))?;
    file.seek(SeekFrom::Start(at)).map_err(read_error)?;
    let mut tail = [0; TAIL_BYTES];
    file.read_exact(&mut tail).map_err(read_error)?;
    let Range { start, end } = footer_place(length, tail).map_err(read_error)?;
    let size = usize::try_from(end - start).map_err(read_error)?;
    let mut decoder = memory.reserve(scaled(size, 64, BASE, "Arrow footer allocation overflow")?)?;
    let mut bytes = vec![0; size];
    file.seek(SeekFrom::Start(start)).map_err(read_error)?;
    file.read_exact(&mut bytes).map_err(read_error)?;
    let footer = arrow_ipc::root_as_footer(&bytes).map_err(read_error)?;
    bound.permanent = add(bound.permanent, scaled(size, 64, 0, "Arrow footer overflow")?)?;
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
        bound.add_message(bytes, !dictionary)?;
    }
    sole_grant(&mut decoder)?.grow_to(bound.total()?)?;
    let layout = layout?;
    let ranges = retained_ranges(&file, &decoder);
    let reader = ArrowFile::from_copy_file(file, footer, start, layout, ranges)?;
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
    let mut bound = DecoderBound::new();
    reader.seek(SeekFrom::Start(0)).map_err(read_error)?;
    loop {
        let offset = reader.stream_position().map_err(read_error)?;
        let Some((record, bytes)) = message_allocation(reader, length, memory, &mut |_, prefix, metadata, _| {
            retain_header(offset, prefix.bytes(), metadata);
        })? else { break; };
        bound.add_message(bytes, record)?;
    }
    bound.total()
}

fn message_allocation<R: Read + Seek>(
    reader: &mut R,
    end: u64,
    memory: &Arc<MemoryBudget>,
    inspect: &mut impl FnMut(&mut R, &MessagePrefix, &[u8], Option<&arrow_ipc::Message<'_>>),
) -> Result<Option<(bool, usize)>> {
    let offset = reader.stream_position().map_err(read_error)?;
    if offset == end { return Ok(None); }
    let prefix = read_message_prefix(reader).map_err(read_error)?
        .ok_or_else(|| read_error(io::Error::from(io::ErrorKind::UnexpectedEof)))?;
    if prefix.metadata_length == 0 {
        inspect(reader, &prefix, &[], None);
        return Ok(None);
    }
    let length = usize::try_from(prefix.metadata_length).map_err(read_error)?;
    let _metadata = memory.reserve(scaled(length, 64, 8192, "IPC metadata allocation overflow")?)?;
    let mut metadata = vec![0; length];
    reader.read_exact(&mut metadata).map_err(read_error)?;
    let message = arrow_ipc::root_as_message(&metadata).map_err(read_error)?;
    if let Some(schema) = message.header_as_schema() { validate_decimal_metadata(schema)?; }
    let body = reader.stream_position().map_err(read_error)?;
    let body_length = u64::try_from(message.bodyLength()).map_err(read_error)?;
    let next = body.checked_add(body_length).filter(|next| *next <= end)
        .ok_or(CopyInputError::Framing("IPC body exceeds file"))?;
    let record = message.header_as_record_batch().is_some();
    let body_bytes = usize::try_from(body_length).map_err(read_error)?;
    let mut bound = add(
        scaled(length, 64, 0, "IPC metadata allocation overflow")?,
        scaled(body_bytes, 4, 0, "IPC body allocation overflow")?,
    )?;
    if let Some(batch) = stream_batch_header(&message) {
        let compressed = batch.compression().is_some();
        if record && !compressed && let Ok(descriptors) = record_batch_descriptor_bound(batch) {
            bound = add(bound, descriptors)?;
        } else if let Some(nodes) = batch.nodes() {
            for node in nodes {
                let rows = usize::try_from(node.length()).map_err(read_error)?;
                let descriptors = rows.checked_add(1).and_then(|rows| rows.checked_mul(4096))
                    .ok_or(CopyInputError::Framing("IPC node allocation overflow"))?;
                bound = add(bound, descriptors)?;
            }
        }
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
            bound = add(bound, scaled(decoded, 4, 512, "Arrow decompression allocation overflow")?)?;
        }
    }
    reader.seek(SeekFrom::Start(next)).map_err(read_error)?;
    inspect(reader, &prefix, &metadata, Some(&message));
    Ok(Some((record, bound)))
}

fn add(left: usize, right: usize) -> Result<usize> {
    left.checked_add(right).ok_or(CopyInputError::Framing("COPY allocation overflow"))
}

fn scaled(bytes: usize, factor: usize, base: usize, message: &'static str) -> Result<usize> {
    bytes.checked_mul(factor).and_then(|bytes| bytes.checked_add(base))
        .ok_or(CopyInputError::Framing(message))
}

fn read_error(error: impl std::fmt::Display) -> CopyInputError {
    CopyInputError::Read(error.to_string())
}
