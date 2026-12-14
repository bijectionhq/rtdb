//! Arrow V5 IPC framing for the COPY TO stream.

use std::{mem::size_of, sync::Arc};

use arrow_array::RecordBatch;
use arrow_ipc::{
    MetadataVersion,
    writer::{CompressionContext, DictionaryTracker, EncodedData, IpcWriteOptions},
};
use arrow_schema::{ArrowError, Schema};
use rtdb_budget::memory::MemoryReservation;
use rtdb_value::error::{Anomaly, Result};

use super::write::{encode_schema_message, encode_tracked_stream_batch};

const ALIGNMENT: usize = 64;
pub const COPY_STREAM_END: [u8; 8] = [0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0];

pub struct CopyStreamMessage {
    data: EncodedData,
    prefix: [u8; 8],
    padding: usize,
}

impl CopyStreamMessage {
    fn new(
        data: EncodedData,
        size_error: fn() -> Anomaly,
        arrow_error: fn(ArrowError) -> Anomaly,
    ) -> Result<Self> {
        if !data.arrow_data.len().is_multiple_of(ALIGNMENT) {
            return Err(arrow_error(ArrowError::MemoryError("Arrow data not aligned".into())));
        }

        // Arrow's V5 padding includes the continuation marker and length field.
        let mut prefix = COPY_STREAM_END;
        let unpadded = data.ipc_message.len().checked_add(prefix.len()).ok_or_else(size_error)?;
        let aligned = unpadded.checked_next_multiple_of(ALIGNMENT).ok_or_else(size_error)?;
        let metadata_len = i32::try_from(aligned - prefix.len()).map_err(|_| size_error())?;
        prefix[4..].copy_from_slice(&metadata_len.to_le_bytes());
        Ok(Self { data, prefix, padding: aligned - unpadded })
    }

    pub fn parts(&self) -> [&[u8]; 4] {
        const PADDING: [u8; ALIGNMENT] = [0; ALIGNMENT];
        [&self.prefix, &self.data.ipc_message, &PADDING[..self.padding], &self.data.arrow_data]
    }
}

pub struct CopyStreamPage {
    messages: Vec<CopyStreamMessage>,
    _reservation: Arc<MemoryReservation>,
}

impl CopyStreamPage {
    pub fn messages(&self) -> &[CopyStreamMessage] { &self.messages }
}

/// Passive stream encoder. Its dictionary tracker survives between COPY pages.
pub struct CopyStreamEncoder {
    options: IpcWriteOptions,
    tracker: DictionaryTracker,
    size_error: fn() -> Anomaly,
    arrow_error: fn(ArrowError) -> Anomaly,
}

impl CopyStreamEncoder {
    pub fn new(
        schema: &Schema,
        size_error: fn() -> Anomaly,
        arrow_error: fn(ArrowError) -> Anomaly,
    ) -> Result<(Self, CopyStreamMessage)> {
        let options = IpcWriteOptions::try_new(ALIGNMENT, false, MetadataVersion::V5)
            .map_err(arrow_error)?;
        let mut tracker = DictionaryTracker::new(false);
        let header = encode_schema_message(schema, &mut tracker, &options)?;
        let header = CopyStreamMessage::new(header, size_error, arrow_error)?;
        Ok((Self { options, tracker, size_error, arrow_error }, header))
    }

    pub fn write(
        &mut self,
        batch: &RecordBatch,
        mut reservation: Arc<MemoryReservation>,
    ) -> Result<CopyStreamPage> {
        let (dictionaries, record) = encode_tracked_stream_batch(
            batch, &mut self.tracker, &self.options, &mut CompressionContext::default(),
            self.arrow_error,
        )?;
        let mut messages = Vec::with_capacity(dictionaries.len() + 1);
        for data in dictionaries.into_iter().chain([record]) {
            messages.push(CopyStreamMessage::new(data, self.size_error, self.arrow_error)?);
        }
        let descriptor_bytes = messages.capacity() * size_of::<CopyStreamMessage>()
            + size_of::<MemoryReservation>() + 2 * size_of::<usize>();
        let retained = messages.iter().try_fold(descriptor_bytes, |bytes, message| {
            bytes.checked_add(message.data.ipc_message.capacity())
                .and_then(|bytes| bytes.checked_add(message.data.arrow_data.capacity()))
                .ok_or_else(self.size_error)
        })?;
        Arc::get_mut(&mut reservation).expect("COPY page encoding owns its reservation").shrink_to(retained)?;
        Ok(CopyStreamPage { messages, _reservation: reservation })
    }
}
