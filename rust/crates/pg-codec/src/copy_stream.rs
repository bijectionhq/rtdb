//! Arrow V5 IPC framing for the COPY TO stream.

use std::{mem::size_of, sync::Arc};

use arrow_array::RecordBatch;
use rtdb_arrow_ipc::{
    MetadataVersion,
    writer::{CompressionContext, DictionaryTracker, EncodedData, IpcWriteOptions},
};
use arrow_schema::{ArrowError, Schema};
use rtdb_budget::memory::MemoryReservation;
use rtdb_value::error::{Anomaly, Result};

use rtdb_ipc::{
    allocation::{BLOCK_ALIGNMENT, copy_aligned, copy_descriptors, copy_retained},
    funded::sole_grant,
    write::{encode_schema_message, encode_tracked_stream_batch},
    zeros,
};

pub use rtdb_columnar::ipc::framing::END_OF_STREAM as COPY_STREAM_END;
use rtdb_columnar::ipc::framing::MessagePrefix;

pub struct CopyStreamMessage {
    data: EncodedData,
    prefix: MessagePrefix,
    padding: usize,
}

impl CopyStreamMessage {
    fn new(
        data: EncodedData,
        size_error: fn() -> Anomaly,
        arrow_error: fn(ArrowError) -> Anomaly,
    ) -> Result<Self> {
        if !copy_aligned(data.arrow_data.len()) {
            return Err(arrow_error(ArrowError::MemoryError("Arrow data not aligned".into())));
        }

        let (prefix, padding) = MessagePrefix::padded(data.ipc_message.len(), true, BLOCK_ALIGNMENT)
            .map_err(|_| size_error())?;
        Ok(Self { data, prefix, padding })
    }

    pub fn parts(&self) -> [&[u8]; 4] {
        [self.prefix.bytes(), &self.data.ipc_message, zeros(self.padding), &self.data.arrow_data]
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
        let options = IpcWriteOptions::try_new(BLOCK_ALIGNMENT, false, MetadataVersion::V5)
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
            reservation.budget(), self.arrow_error,
        )?;
        let mut messages = Vec::with_capacity(dictionaries.len() + 1);
        for data in dictionaries.into_iter().chain([record]) {
            messages.push(CopyStreamMessage::new(data, self.size_error, self.arrow_error)?);
        }
        let descriptor_bytes = copy_descriptors(
            messages.capacity(), size_of::<CopyStreamMessage>(), size_of::<MemoryReservation>(), size_of::<usize>(),
        ).ok_or_else(self.size_error)?;
        let retained = messages.iter().try_fold(descriptor_bytes, |bytes, message| {
            copy_retained(bytes, message.data.ipc_message.capacity(), message.data.arrow_data.capacity())
        }).ok_or_else(self.size_error)?;
        sole_grant(&mut reservation)?.settle_to(retained)?;
        Ok(CopyStreamPage { messages, _reservation: reservation })
    }
}
