//! Structural preflight and whole-input decoder bounds for Arrow COPY FROM.

use std::io::{Read, Seek, SeekFrom};
use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_value::error::Anomaly;

use super::{
    admission::record_batch_descriptor_bound,
    read::{read_message_prefix, stream_batch_header, validate_decimal_metadata},
};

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

/// Calculates the file-route decoder entitlement without decoding values.
pub fn file_decoder_bound(
    file: &mut (impl Read + Seek),
    length: u64,
    memory: &Arc<MemoryBudget>,
) -> Result<usize> {
    let mut bound = DecoderBound::new();
    if length < 10 { return Err(CopyInputError::Framing("Arrow file has no footer")); }
    file.seek(SeekFrom::End(-10)).map_err(read_error)?;
    let mut tail = [0; 10];
    file.read_exact(&mut tail).map_err(read_error)?;
    let size = arrow_ipc::reader::read_footer_length(tail).map_err(read_error)?;
    let start = length.checked_sub(size as u64 + 10)
        .ok_or(CopyInputError::Framing("Arrow footer exceeds file"))?;
    let _footer = memory.reserve(scaled(size, 64, BASE, "Arrow footer allocation overflow")?)?;
    let mut bytes = vec![0; size];
    file.seek(SeekFrom::Start(start)).map_err(read_error)?;
    file.read_exact(&mut bytes).map_err(read_error)?;
    let footer = arrow_ipc::root_as_footer(&bytes).map_err(read_error)?;
    bound.permanent = add(bound.permanent, scaled(size, 64, 0, "Arrow footer overflow")?)?;
    validate_decimal_metadata(footer.schema().ok_or(CopyInputError::Framing("Arrow footer has no schema"))?)?;
    for (record, blocks) in [(false, footer.dictionaries()), (true, footer.recordBatches())] {
        for block in blocks.into_iter().flatten() {
            let offset = u64::try_from(block.offset()).map_err(read_error)?;
            file.seek(SeekFrom::Start(offset)).map_err(read_error)?;
            let (_, bytes) = message_allocation(file, start, memory, &mut |_, _, _| {})?
                .ok_or(CopyInputError::Framing("Missing Arrow file message"))?;
            bound.add_message(bytes, record)?;
        }
    }
    bound.total()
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
    while let Some((record, bytes)) = message_allocation(reader, length, memory, &mut retain_header)? {
        bound.add_message(bytes, record)?;
    }
    bound.total()
}

fn message_allocation(
    reader: &mut (impl Read + Seek),
    end: u64,
    memory: &Arc<MemoryBudget>,
    retain_header: &mut impl FnMut(u64, &[u8], &[u8]),
) -> Result<Option<(bool, usize)>> {
    let offset = reader.stream_position().map_err(read_error)?;
    if offset == end { return Ok(None); }
    let mut word = [0; 4];
    reader.read_exact(&mut word).map_err(read_error)?;
    let prefix = read_message_prefix(reader, word).map_err(read_error)?;
    if prefix.metadata_length == 0 {
        retain_header(offset, prefix.bytes(), &[]);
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
    let mut bound = add(
        scaled(length, 64, 0, "IPC metadata allocation overflow")?,
        scaled(usize::try_from(body_length).map_err(read_error)?, 4, 0, "IPC body allocation overflow")?,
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
            let start = u64::try_from(buffer.offset()).map_err(read_error)?;
            let size = u64::try_from(buffer.length()).map_err(read_error)?;
            if start.checked_add(size).is_none_or(|end| end > body_length) {
                return Err(CopyInputError::Framing("Arrow buffer exceeds IPC body"));
            }
            let decoded = if compressed && size != 0 {
                if size < 8 { return Err(CopyInputError::Framing("Compressed Arrow buffer has no length")); }
                reader.seek(SeekFrom::Start(body + start)).map_err(read_error)?;
                let mut value = [0; 8];
                reader.read_exact(&mut value).map_err(read_error)?;
                match i64::from_le_bytes(value) {
                    -1 => size - 8,
                    length => u64::try_from(length).map_err(read_error)?,
                }
            } else {
                size
            };
            let decoded = usize::try_from(decoded).map_err(read_error)?;
            bound = add(bound, scaled(decoded, 4, 512, "Arrow decompression allocation overflow")?)?;
        }
    }
    reader.seek(SeekFrom::Start(next)).map_err(read_error)?;
    retain_header(offset, prefix.bytes(), &metadata);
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
