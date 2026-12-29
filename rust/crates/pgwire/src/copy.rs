use std::io::{Cursor, Seek, SeekFrom, Write};
use std::sync::Arc;
use arrow_array::RecordBatch;
use bytes::Bytes;
use rtdb_columnar::{DeclaredSchema, FundedBatch};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_pg_codec::copy_input::{CopyInputError, open_file, open_retained_file, stream_decoder_bound};
use rtdb_pg_codec::copy_stream::{COPY_STREAM_END, CopyStreamEncoder, CopyStreamMessage};
use rtdb_session::session::Session;
use rtdb_session::host::SessionHost;
use rtdb_session::{session::TransactionStatus, txn::Lone};
use rtdb_pg_codec::Format;
use rtdb_scratch::{ScratchReader, ScratchRegion, ScratchWriter};
use rtdb_schema_vocab::copy_format::CopyFormat;
use rtdb_session::{IngestDocuments, PutDocuments};
use {rtdb_value::{ending::WriteState, error::{Anomaly, Result}}, rtdb_storage_encoding::id::TableRef};
use tokio_util::sync::CancellationToken;
use crate::error::{Step, cancelled, protocol};
use crate::wire::{Frame, Writer};

mod stream_headers;
mod transit;

use stream_headers::StreamHeaders;

const COPY_CHUNK_BYTES: usize = 64 * 1024;
const COPY_INPUT_SCRATCH_BYTES: usize = 8192;
const COPY_RETAINED_STREAM_BYTES: usize = 256 * 1024;

#[allow(clippy::expect_used, reason = "Each frame's length covers bytes that these parts were measured to hold, and a short frame would shift every later message.")]
async fn send_copy_arrow<W: tokio::io::AsyncWrite + Unpin>(
    wire: &mut Writer<W>, messages: &[CopyStreamMessage], chunk_bytes: usize,
) -> Step<()> {
    let parts = || messages.iter().flat_map(CopyStreamMessage::parts);
    let mut remaining = parts().try_fold(0usize, |total, part| {
        total.checked_add(part.len()).ok_or_else(copy_output_size)
    })?;
    let mut parts = parts().filter(|part| !part.is_empty());
    let mut part: &[u8] = &[];
    while remaining > 0 {
        let length = remaining.min(chunk_bytes);
        let mut frame_remaining = length;
        let frame = std::iter::from_fn(|| {
            if frame_remaining == 0 { return None; }
            if part.is_empty() {
                part = parts.next().expect("parts cover the measured COPY payload");
            }
            let (prefix, tail) = part.split_at(part.len().min(frame_remaining));
            part = tail;
            frame_remaining -= prefix.len();
            Some(prefix)
        });
        wire.copy_data_parts(length, frame).await?;
        remaining -= length;
    }
    Ok(())
}

/// Encodes each batch while its source buffers are in scope and releases
/// them before waiting on the connection. `first` is the batch the portal pulled before it ran; `None` once the cursor
/// had nothing to answer.
pub(crate) async fn write_arrow<W: tokio::io::AsyncWrite + Unpin>(
    mut cursor: rtdb_session::ResultCursor, first: Option<FundedBatch>, memory: &Arc<MemoryBudget>,
    session: &Session, token: &tokio_util::sync::CancellationToken, wire: &mut Writer<W>,
) -> Step<()> {
    let schema = cursor.runtime_schema();
    let bound = schema.fields().iter().try_fold(8192usize, |bytes, field| {
        let field_bytes = field.data_type.retained_bytes()?.saturating_add(field.name.len());
        bytes.checked_add(field_bytes.saturating_mul(64).saturating_add(4096))
            .ok_or_else(|| protocol("COPY TO schema is too large"))
    })?;
    let schema_charge = memory.reserve(bound)?;
    let fields = schema.fields().iter().map(|field| rtdb_columnar::to_field(&field.name, &field.data_type))
        .collect::<Result<Vec<_>>>()?;
    let schema = DeclaredSchema::with_reservation(arrow_schema::Schema::new(fields), schema_charge);
    let (mut encoder, header) = CopyStreamEncoder::new(schema.schema(), copy_output_size, arrow_output_error)?;
    cursor.check_delivery().await?;
    session.check_read_access(token).await?;
    crate::wire::while_sending(token, async {
        wire.send(b'H', &[1, 0, 1, 0, 1]).await?;
        send_copy_arrow(wire, std::slice::from_ref(&header), usize::MAX).await?;
        drop(header);
        wire.flush().await
    }).await?;
    let mut count = 0u64;
    let mut first = Some(first);
    loop {
        let encode = |batch: &FundedBatch| -> Result<_> {
            let batch = schema.conform(batch.clone(), memory)?;
            let batch = batch.batch();
            let bytes = batch.get_array_memory_size().checked_mul(6)
                .and_then(|bytes| bytes.checked_add(bound)).ok_or_else(copy_output_size)?;
            let reservation = memory.reserve(bytes)?;
            let page = encoder.write(batch, reservation)?;
            Ok((batch.num_rows() as u64, page))
        };
        let encoded = match first.take() {
            Some(batch) => {
                let encoded = batch.as_ref().map(encode);
                cursor.check_delivery().await?;
                encoded
            }
            None => match cursor.encode_next_batch(encode).await {
                Ok(encoded) => encoded,
                Err(lost) => return Err(rtdb_session::restart::judged_loss(lost, &cursor.statement_read()).await.into()),
            },
        };
        let Some(encoded) = encoded else { break };
        let (rows, page) = encoded.inspect_err(|_| cursor.record_consumer_error())?;
        count = count.checked_add(rows).ok_or_else(|| protocol("COPY TO row count overflow"))?;
        cursor.check_delivery().await?;
        session.check_read_access(token).await?;
        crate::wire::while_sending(token, async {
            send_copy_arrow(wire, page.messages(), COPY_CHUNK_BYTES).await?;
            drop(page);
            wire.flush().await
        }).await?;
    }
    cursor.check_delivery().await?;
    session.check_read_access(token).await?;
    crate::wire::while_sending(token, async {
        wire.send(b'd', &COPY_STREAM_END).await?;
        wire.empty(b'c').await?;
        wire.string(b'C', &format!("COPY {count}")).await?;
        wire.flush().await?;
        Ok(())
    }).await?;
    Ok(())
}

fn copy_output_size() -> Anomaly { protocol("COPY TO batch is too large") }

fn arrow_output_error(error: arrow_schema::ArrowError) -> Anomaly {
    Anomaly::from_code(crate::errors::COPY_OUTPUT, error.to_string())
}

type ArrowCopyReader = Box<dyn Iterator<Item = Result<RecordBatch>> + Send>;

struct ArrowCopy {
    table: TableRef,
    batches: ArrowCopyReader,
    _decoder: Arc<MemoryReservation>,
    _input: Arc<MemoryReservation>,
}

struct RetainedInput {
    bytes: Vec<u8>,
    reservation: Arc<MemoryReservation>,
    limit: usize,
}

impl RetainedInput {
    fn append(&mut self, bytes: &[u8]) -> bool {
        let Some(length) = self.bytes.len().checked_add(bytes.len()).filter(|length| *length <= self.limit) else {
            return false;
        };
        if length > self.bytes.capacity() {
            if length > COPY_INPUT_SCRATCH_BYTES {
                let Ok(reservation) = self.reservation.budget().reserve(self.limit) else { return false; };
                let mut retained = Vec::new();
                if retained.try_reserve_exact(self.limit).is_err() { return false; }
                retained.extend_from_slice(&self.bytes);
                self.bytes = retained;
                self.reservation = reservation;
            } else if self.bytes.try_reserve_exact(COPY_INPUT_SCRATCH_BYTES - self.bytes.len()).is_err()
            {
                return false;
            }
        }
        self.bytes.extend_from_slice(bytes);
        true
    }

    fn is_extended(&self) -> bool { self.bytes.capacity() > COPY_INPUT_SCRATCH_BYTES }
}

impl AsRef<[u8]> for RetainedInput {
    fn as_ref(&self) -> &[u8] { &self.bytes }
}

enum CopyStorage {
    Empty,
    Retained(RetainedInput),
    /// Input past the memory limit, sealed under a key that this process never stores.
    Spool(ScratchWriter),
}

pub(crate) struct CopyInput {
    entropy: Arc<dyn bijection_effects::Entropy>,
    scratch_parent: std::path::PathBuf,
    storage: CopyStorage,
    format: CopyFormat,
    table: TableRef,
    length: u64,
    limit: u64,
    _reservation: Arc<MemoryReservation>,
}

impl CopyInput {
    pub fn new(entropy: Arc<dyn bijection_effects::Entropy>, parent: &std::path::Path, table: TableRef, format: CopyFormat, memory: &Arc<MemoryBudget>, limit: u64, autocommit: bool) -> Result<Self> {
        let reservation = memory.reserve(table.schema.len() + table.table.len() + COPY_INPUT_SCRATCH_BYTES)?;
        let retention_limit = match format {
            CopyFormat::ArrowStream if autocommit => COPY_RETAINED_STREAM_BYTES,
            CopyFormat::ArrowStream => COPY_INPUT_SCRATCH_BYTES,
            CopyFormat::ArrowFile if autocommit => COPY_INPUT_SCRATCH_BYTES,
            CopyFormat::ArrowFile | CopyFormat::TransitJson | CopyFormat::TransitMsgpack => 0,
        };
        let storage = if retention_limit == 0 { CopyStorage::Empty } else {
            CopyStorage::Retained(RetainedInput {
                bytes: Vec::new(),
                reservation: Arc::clone(&reservation),
                limit: limit.min(retention_limit as u64) as usize,
            })
        };
        Ok(Self {
            entropy, scratch_parent: parent.to_owned(),
            storage,
            format,
            table,
            length: 0,
            limit,
            _reservation: reservation,
        })
    }
    pub fn wire_format(&self) -> Format { if self.format == CopyFormat::TransitJson { Format::Text } else { Format::Binary } }
    pub fn append(&mut self, Frame { body, mut charge, .. }: Frame) -> Result<()> {
        let length = self.checked_length(body.len())?;
        if body.is_empty() { return Ok(()); }
        if let CopyStorage::Retained(input) = &mut self.storage
            && input.bytes.is_empty() && body.capacity() <= input.limit
            && let Some(frame_charge) = Arc::get_mut(&mut charge)
            && frame_charge.bytes() >= body.capacity()
        {
            if body.capacity() > COPY_INPUT_SCRATCH_BYTES {
                frame_charge.settle_to(body.capacity())?;
                input.reservation = charge;
            }
            input.bytes = body;
            self.length = length;
            return Ok(());
        }
        self.append_bytes(&body, length)
    }

    fn checked_length(&self, size: usize) -> Result<u64> {
        self.length.checked_add(size as u64).filter(|length| *length <= self.limit)
            .ok_or_else(|| Anomaly::from_code(crate::errors::COPY_LIMIT, "COPY input exceeds its disk limit"))
    }

    fn append_bytes(&mut self, bytes: &[u8], length: u64) -> Result<()> {
        match &mut self.storage {
            CopyStorage::Retained(input) if self.format == CopyFormat::ArrowStream => {
                if !input.append(bytes) {
                    self.storage = CopyStorage::Spool(spill(self.entropy.as_ref(), &self.scratch_parent, input.as_ref(), bytes)?);
                }
            }
            CopyStorage::Retained(input) => self.storage = CopyStorage::Spool(spill(self.entropy.as_ref(), &self.scratch_parent, input.as_ref(), bytes)?),
            CopyStorage::Empty => self.storage = CopyStorage::Spool(spill(self.entropy.as_ref(), &self.scratch_parent, &[], bytes)?),
            CopyStorage::Spool(file) => file.write_all(bytes).map_err(io_error)?,
        }
        self.length = length;
        Ok(())
    }
    pub async fn finish(self, session: &mut Session, host: &SessionHost, cancellation: &CancellationToken) -> Result<u64> {
        if session.state().is_read_only() { return Err(Anomaly::from_code(crate::errors::COPY_IN_READ_ONLY_TX, "COPY is not allowed in a READ ONLY transaction")); }
        match self.format {
            CopyFormat::TransitJson | CopyFormat::TransitMsgpack => {
                let size = usize::try_from(self.length).map_err(io_error)?;
                let owns_transaction = session.state().status() == TransactionStatus::Idle;
                let mut file = match self.storage {
                    CopyStorage::Spool(spool) => reader(spool)?,
                    _ => reader(spill(self.entropy.as_ref(), &self.scratch_parent, &[], &[])?)?,
                };
                let documents = transit::read(&mut file, self.format, size, owns_transaction, host.memory())?;
                let count = documents.row_count() as u64;
                Self::submit(documents.into_operation(self.table.clone(), host.memory())?, session, host, cancellation).await?;
                Ok(count)
            }
            CopyFormat::ArrowFile | CopyFormat::ArrowStream => {
                let autocommit = session.state().status() == TransactionStatus::Idle;
                let ArrowCopy { table, batches, _decoder, _input } = self.arrow_reader(host.memory(), autocommit)?;
                // Outside a transaction every batch commits by itself.
                let mut committed = None;
                let copied: Result<u64> = async {
                    let mut count = 0u64;
                    for batch in batches {
                        if cancellation.is_cancelled() { return Err(cancelled()); }
                        let batch = batch?;
                        count = count.checked_add(batch.num_rows() as u64).ok_or_else(|| protocol("COPY row count overflow"))?;
                        // An explicit transaction can hold this batch after COPY releases its decoder reservation.
                        let batch = FundedBatch::admit_raw(batch, host.memory())?;
                        let documents = IngestDocuments::from_arrow(&batch, host.memory())?;
                        let operation = PutDocuments::arrow(table.clone(), documents);
                        Self::submit(operation, session, host, cancellation).await?;
                        if autocommit { committed = Some(count); }
                    }
                    Ok(count)
                }.await;
                copied.map_err(|error| match committed { Some(rows) => error.after_committed_rows(rows), None => error })
            }
        }
    }

    fn arrow_reader(self, memory: &Arc<MemoryBudget>, autocommit: bool) -> Result<ArrowCopy> {
        let Self { storage, format, table, length, _reservation: input, .. } = self;
        if format == CopyFormat::ArrowFile {
            let (batches, decoder) = match storage {
                CopyStorage::Retained(retained) if autocommit => open_retained_file(Bytes::from_owner(retained), memory),
                CopyStorage::Retained(retained) => open_file(Cursor::new(Bytes::from_owner(retained)), length, memory),
                CopyStorage::Spool(spool) => open_file(reader(spool)?, length, memory),
                CopyStorage::Empty => {
                    let spool = spill(self.entropy.as_ref(), &self.scratch_parent, &[], &[])?;
                    open_file(reader(spool)?, length, memory)
                }
            }.map_err(copy_preflight_error)?;
            return Ok(ArrowCopy { table, batches: Box::new(batches), _decoder: decoder, _input: input });
        }
        let mut file = match storage {
            CopyStorage::Retained(retained) => {
                let extended = retained.is_extended();
                if autocommit || !extended {
                    let mut cursor = Cursor::new(retained.as_ref());
                    let admission = stream_decoder_bound(&mut cursor, length, memory, |_, _, _| {})
                        .map_err(copy_preflight_error).and_then(|bound| memory.reserve(bound));
                    match admission {
                        Ok(decoder) => {
                            // Explicit transactions can retain decoded batches after COPY releases its input scratch.
                            let batches: ArrowCopyReader = if autocommit {
                                Box::new(rtdb_ipc::ArrowStream::from_bytes(Bytes::from_owner(retained), None)?)
                            } else {
                                Box::new(rtdb_ipc::ArrowStream::from_reader(Cursor::new(retained.bytes), None)?)
                            };
                            return Ok(ArrowCopy { table, batches, _decoder: decoder, _input: input });
                        }
                        Err(error) if !extended || !error.is_memory_exhausted() => return Err(error),
                        Err(_) => {}
                    }
                }
                reader(spill(self.entropy.as_ref(), &self.scratch_parent, retained.as_ref(), &[])?)?
            }
            CopyStorage::Spool(spool) => reader(spool)?,
            CopyStorage::Empty => reader(spill(self.entropy.as_ref(), &self.scratch_parent, &[], &[])?)?,
        };
        let mut headers = StreamHeaders::default();
        let bound = stream_decoder_bound(&mut file, length, memory, |offset, prefix, metadata| {
            headers.retain(offset, prefix, metadata);
        }).map_err(copy_preflight_error)?;
        let decoder = memory.reserve(bound)?;
        file.seek(SeekFrom::Start(0)).map_err(io_error)?;
        let batches = rtdb_ipc::ArrowStream::from_reader(headers.replay(file), None)?;
        Ok(ArrowCopy { table, batches: Box::new(batches), _decoder: decoder, _input: input })
    }

    async fn submit(operation: PutDocuments, session: &mut Session, host: &SessionHost, cancellation: &CancellationToken) -> Result<()> {
        if rtdb_buggify::buggify!("pgwire.copy.yield_before_submit", 120_000) {
            rtdb_effects::yield_now().await;
        }
        let owns_transaction = session.state().status() == TransactionStatus::Idle;
        if owns_transaction { session.state_mut().begin_lone(Lone::Writes)?; }
        let mut write = WriteState::NotSent;
        let work = async {
            session.state_mut().put_documents(operation).await?;
            if owns_transaction { write = WriteState::MaybeHeld; let _sample = rtdb_observe::ExecutionSample::new(host.execution_observer(), rtdb_observe::ExecutionTimer::PgwireTransaction); session.state_mut().commit_tx(None).await?.applied()?; }
            Ok(())
        };
        let result = cancellation.run_until_cancelled(work).await
            .unwrap_or_else(|| Err(cancelled().with_write(write)));
        if result.is_err() && owns_transaction { session.state_mut().abandon(); }
        result
    }
}

/// Starts the spool of one COPY. `CopyInput::limit` bounds it, and its blocks reach the disk only sealed: the rows of
/// a COPY may be erased later, and nothing would clear them from a file's freed blocks.
fn spill(entropy: &dyn bijection_effects::Entropy, parent: &std::path::Path, prefix: &[u8], bytes: &[u8]) -> Result<ScratchWriter> {
    let mut spool = ScratchRegion::new(entropy, parent, u64::MAX).and_then(|region| region.create()).map_err(io_error)?;
    spool.write_all(prefix).map_err(io_error)?;
    spool.write_all(bytes).map_err(io_error)?;
    Ok(spool)
}

fn reader(spool: ScratchWriter) -> Result<ScratchReader> {
    spool.finish().and_then(|file| file.open()).map_err(io_error)
}

fn copy_preflight_error(error: CopyInputError) -> Anomaly {
    match error {
        CopyInputError::Framing(message) => protocol(message),
        CopyInputError::Read(message) => io_error(message),
        CopyInputError::Admission(error) => error,
    }
}

fn io_error(error: impl std::fmt::Display) -> Anomaly { Anomaly::from_code(crate::errors::COPY_INPUT, error.to_string()) }

#[cfg(test)]
mod tests {
    use super::{
        COPY_STREAM_END, COPY_CHUNK_BYTES, COPY_INPUT_SCRATCH_BYTES, COPY_RETAINED_STREAM_BYTES,
        CopyStreamEncoder, CopyFormat, CopyInput, CopyStorage, Cursor, Frame, MemoryBudget,
        RecordBatch, Writer,
        arrow_output_error, copy_output_size, send_copy_arrow, spill, stream_decoder_bound,
    };
    use rtdb_storage_encoding::value::Value;
    use std::sync::Arc;

    fn append(copy: &mut CopyInput, bytes: &[u8]) -> rtdb_value::error::Result<()> {
        copy.append_bytes(bytes, copy.checked_length(bytes.len())?)
    }

    fn spool_bytes(copy: &mut CopyInput) -> Option<Vec<u8>> {
        if !matches!(copy.storage, CopyStorage::Spool(_)) { return None; }
        let CopyStorage::Spool(spool) = std::mem::replace(&mut copy.storage, CopyStorage::Empty) else { unreachable!() };
        let bytes = spool.finish().unwrap().read_all().unwrap();
        copy.storage = CopyStorage::Spool(spill(copy.entropy.as_ref(), &copy.scratch_parent, &bytes, &[]).unwrap());
        Some(bytes)
    }

    #[test]
    fn copy_checks_disk_limit_before_spooling_and_releases_memory_on_drop() {
        for format in [CopyFormat::TransitJson, CopyFormat::ArrowStream] {
            let memory = MemoryBudget::new(1 << 20);
            let mut copy = CopyInput::new(rtdb_effects::system::entropy(), &std::env::temp_dir(), rtdb_storage_encoding::id::TableRef::new("public", "docs"), format, &memory, 3, true).unwrap();
            assert!(spool_bytes(&mut copy).is_none());
            assert_eq!(append(&mut copy, b"abcd").unwrap_err().code.name, "rtdb.pgwire/copy-limit");
            assert!(spool_bytes(&mut copy).is_none());
            append(&mut copy, b"abc").unwrap();
            assert_eq!(append(&mut copy, b"d").unwrap_err().code.name, "rtdb.pgwire/copy-limit");
            assert_eq!(spool_bytes(&mut copy).as_deref(), (format == CopyFormat::TransitJson).then_some(b"abc".as_slice()));
            assert_eq!(copy.length, 3); drop(copy); assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[test]
    fn malformed_arrow_lengths_are_rejected_before_large_allocation() {
        let memory = MemoryBudget::new(1 << 20);
        let mut input = Cursor::new([(-1i32).to_le_bytes(), i32::MAX.to_le_bytes()].concat());
        assert!(stream_decoder_bound(&mut input, 8, &memory, |_, _, _| {}).is_err());
        assert_eq!(memory.used_bytes(), 0);
    }
    #[test]
    fn copy_arrow_inspection_and_readers_preserve_signed_decimal_parameters() {
        for (precision, scale) in [(3, i32::MIN), (3, i32::MAX), (i32::MIN, 0), (256, 129), (i32::MAX, i32::MAX)] {
            let memory = MemoryBudget::new(1 << 24);
            let ty = rtdb_storage_encoding::logical::LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Decimal { precision, scale, bit_width: 128 });
            let value = Value::Decimal(rtdb_storage_encoding::decimal_text::DecimalValue::new((-123i128).to_be_bytes().to_vec(), precision, scale, 128).unwrap());
            let schema = Arc::new(arrow_schema::Schema::new(vec![rtdb_columnar::to_field("value", &ty).unwrap()]));
            let page = RecordBatch::try_new(schema.clone(), vec![rtdb_columnar::copy_array(&ty, std::slice::from_ref(&value)).unwrap()]).unwrap();
            for is_file in [false, true] {
                let bytes = if is_file { rtdb_ipc::write_file(&schema, std::slice::from_ref(&page), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap() } else { rtdb_ipc::write_stream(&schema, std::slice::from_ref(&page), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap() };
                let format = if is_file { CopyFormat::ArrowFile } else { CopyFormat::ArrowStream };
                let table = rtdb_storage_encoding::id::TableRef::new("public", "docs");
                let mut copy = CopyInput::new(rtdb_effects::system::entropy(), &std::env::temp_dir(), table, format, &memory, bytes.len() as u64, false).unwrap();
                append(&mut copy, &bytes).unwrap();
                let mut opened = copy.arrow_reader(&memory, false).unwrap();
                let page = opened.batches.next().unwrap().unwrap();
                assert_eq!(rtdb_columnar::read_value(page.schema().field(0), page.column(0).as_ref(), 0).unwrap(), value);
                drop(page); drop(opened); assert_eq!(memory.used_bytes(), 0);
            }
        }
    }

    #[test]
    fn copy_admits_uncompressed_arrow_records_by_buffer_size() {
        use arrow_array::{ArrayRef, Int64Array};
        use rtdb_arrow_ipc::writer::{FileWriter, StreamWriter};

        let values = Int64Array::from_iter((0..16_384).map(|row| (row % 7 != 0).then_some(i64::from(row))));
        let batch = RecordBatch::try_from_iter([("value", Arc::new(values) as ArrayRef)]).unwrap();
        let stream = {
            let mut writer = StreamWriter::try_new(Vec::new(), batch.schema_ref()).unwrap();
            writer.write(&batch).unwrap();
            writer.into_inner().unwrap()
        };
        let file = {
            let mut writer = FileWriter::try_new(Vec::new(), batch.schema_ref()).unwrap();
            writer.write(&batch).unwrap();
            writer.into_inner().unwrap()
        };
        for (format, bytes) in [(CopyFormat::ArrowStream, stream), (CopyFormat::ArrowFile, file)] {
            for autocommit in [true, false] {
                let memory = MemoryBudget::new(4 << 20);
                let table = rtdb_storage_encoding::id::TableRef::new("public", "docs");
                let mut copy = CopyInput::new(rtdb_effects::system::entropy(), &std::env::temp_dir(), table, format, &memory, bytes.len() as u64, autocommit).unwrap();
                append(&mut copy, &bytes).unwrap();
                let mut input = copy.arrow_reader(&memory, autocommit).unwrap();

                assert_eq!(input.batches.next().unwrap().unwrap(), batch);
                assert!(input.batches.next().is_none());
                drop(input);
                assert_eq!(memory.used_bytes(), 0);
            }
        }
    }

    #[test]
    fn fragmented_stream_reuses_bounded_bytes_and_keeps_compressed_dictionary_and_end_semantics() {
        use arrow_array::{ArrayRef, builder::StringDictionaryBuilder, types::Int8Type};
        use rtdb_arrow_ipc::{CompressionType, writer::IpcWriteOptions};

        let memory = MemoryBudget::new(1 << 24);
        let mut values = StringDictionaryBuilder::<Int8Type>::new();
        for value in ["first", "second", "first"] { values.append(value).unwrap(); }
        let batch = RecordBatch::try_from_iter([("value", Arc::new(values.finish()) as ArrayRef)]).unwrap();
        let options = IpcWriteOptions::default().try_with_compression(Some(CompressionType::ZSTD)).unwrap();
        let stream = rtdb_ipc::write_arrow_stream(batch.schema_ref(), &[batch.clone(), batch.clone()], options, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        let end = stream.len() - 8;
        let terminator = &stream[end..];
        assert_eq!(terminator, &[255, 255, 255, 255, 0, 0, 0, 0]);
        assert!(stream.len() < COPY_INPUT_SCRATCH_BYTES);
        let mut decode_bound = None;
        for (marker, length, autocommit) in [
            (terminator, stream.len() + 1, true),
            (&[0; 4], end + 5, true),
            (&[], end, true),
            (terminator, COPY_INPUT_SCRATCH_BYTES, false),
            (terminator, COPY_INPUT_SCRATCH_BYTES + 1, false),
        ] {
            let retains_bytes = length <= COPY_INPUT_SCRATCH_BYTES;
            let mut input = stream[..end].to_vec();
            input.extend_from_slice(marker);
            input.resize(length, 255);
            let table = rtdb_storage_encoding::id::TableRef::new("public", "docs");
            let mut copy = CopyInput::new(rtdb_effects::system::entropy(), &std::env::temp_dir(), table, CopyFormat::ArrowStream, &memory, length as u64, autocommit).unwrap();
            let scratch = memory.used_bytes();
            for chunk in input.chunks(11) { append(&mut copy, chunk).unwrap(); }
            assert_eq!(matches!(&copy.storage, CopyStorage::Retained(stream) if stream.as_ref() == input.as_slice()), retains_bytes);
            assert_eq!(memory.used_bytes(), scratch);
            assert_eq!(append(&mut copy, &[0]).unwrap_err().code.name, "rtdb.pgwire/copy-limit");
            assert_eq!(spool_bytes(&mut copy).as_deref(), (!retains_bytes).then_some(input.as_slice()));
            let mut reader = copy.arrow_reader(&memory, autocommit).unwrap();
            assert_eq!(*decode_bound.get_or_insert(reader._decoder.bytes()), reader._decoder.bytes());
            assert_eq!(reader.batches.by_ref().collect::<rtdb_value::error::Result<Vec<_>>>().unwrap(), [batch.clone(), batch.clone()]);
            drop(reader);
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[test]
    fn arrow_stream_spills_the_retained_prefix_once_and_keeps_the_disk_limit() {
        for (autocommit, cap) in [(false, COPY_INPUT_SCRATCH_BYTES), (true, COPY_RETAINED_STREAM_BYTES)] {
            let memory = MemoryBudget::new(1 << 20);
            let prefix = vec![7; cap];
            let limit = (prefix.len() + 2) as u64;
            let table = rtdb_storage_encoding::id::TableRef::new("public", "docs");
            let mut copy = CopyInput::new(rtdb_effects::system::entropy(), &std::env::temp_dir(), table, CopyFormat::ArrowStream, &memory, limit, autocommit).unwrap();
            let baseline = memory.used_bytes();
            append(&mut copy, &prefix).unwrap();
            assert_eq!(append(&mut copy, b"abc").unwrap_err().code.name, "rtdb.pgwire/copy-limit");
            assert!(spool_bytes(&mut copy).is_none());
            append(&mut copy, b"a").unwrap();
            append(&mut copy, b"b").unwrap();
            assert_eq!(copy.length, limit);
            assert_eq!(memory.used_bytes(), baseline);
            let file = spool_bytes(&mut copy).unwrap();
            assert_eq!(&file[..prefix.len()], &prefix);
            assert_eq!(&file[prefix.len()..], b"ab");
        }
    }

    #[test]
    fn larger_arrow_stream_retains_its_input_or_spools_on_memory_pressure() {
        use arrow_array::{ArrayRef, BinaryArray};

        let memory = MemoryBudget::new(1 << 20);
        let payload = vec![42; COPY_INPUT_SCRATCH_BYTES];
        let batch = RecordBatch::try_from_iter([("payload", Arc::new(BinaryArray::from(vec![Some(payload.as_slice())])) as ArrayRef)]).unwrap();
        let bytes = rtdb_ipc::write_stream(batch.schema_ref(), &[batch.clone(), batch.clone()], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        let bound = stream_decoder_bound(&mut Cursor::new(&bytes), bytes.len() as u64, &memory, |_, _, _| {}).unwrap();

        for pressure in [None, Some("append"), Some("preflight")] {
            let table = rtdb_storage_encoding::id::TableRef::new("public", "docs");
            let mut copy = CopyInput::new(rtdb_effects::system::entropy(), &std::env::temp_dir(), table, CopyFormat::ArrowStream, &memory, u64::MAX, true).unwrap();
            let baseline = memory.used_bytes();
            let append_charge = (pressure == Some("append"))
                .then(|| memory.reserve(memory.available_bytes() - COPY_RETAINED_STREAM_BYTES + 1).unwrap());
            for chunk in bytes.chunks(137) { append(&mut copy, chunk).unwrap(); }
            drop(append_charge);
            let retained = pressure != Some("append");
            assert_eq!(matches!(&copy.storage, CopyStorage::Retained(_)), retained);
            assert_eq!(memory.used_bytes(), baseline + if retained { COPY_RETAINED_STREAM_BYTES } else { 0 });
            assert_eq!(spool_bytes(&mut copy).as_deref(), (!retained).then_some(bytes.as_slice()));

            let preflight_charge = (pressure == Some("preflight"))
                .then(|| memory.reserve(memory.available_bytes() - bound + 1).unwrap());
            let mut reader = copy.arrow_reader(&memory, true).unwrap();
            assert_eq!(reader._decoder.bytes(), bound);
            assert_eq!(reader.batches.by_ref().collect::<rtdb_value::error::Result<Vec<_>>>().unwrap(), [batch.clone(), batch.clone()]);
            drop(preflight_charge);
            drop(reader);
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    fn arrow_input(format: CopyFormat, payload_size: usize, pages: usize) -> (Vec<u8>, RecordBatch) {
        use arrow_array::{ArrayRef, BinaryArray};
        use rtdb_arrow_ipc::writer::{FileWriter, StreamWriter};

        let payload = vec![42; payload_size];
        let column = Arc::new(BinaryArray::from(vec![Some(payload.as_slice())])) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("payload", column)]).unwrap();
        let mut bytes = Vec::new();
        if format == CopyFormat::ArrowFile {
            let mut writer = FileWriter::try_new(&mut bytes, batch.schema_ref()).unwrap();
            for _ in 0..pages { writer.write(&batch).unwrap(); }
            writer.finish().unwrap();
        } else {
            let mut writer = StreamWriter::try_new(&mut bytes, batch.schema_ref()).unwrap();
            for _ in 0..pages { writer.write(&batch).unwrap(); }
            writer.finish().unwrap();
        }
        (bytes, batch)
    }

    fn copy_data(memory: &Arc<MemoryBudget>, body: Vec<u8>) -> Frame {
        let charge = memory.reserve(body.len()).unwrap();
        Frame { tag: b'd', body, charge }
    }

    #[test]
    fn sole_arrow_frame_is_adopted_and_explicit_decode_detaches() {
        for format in [CopyFormat::ArrowFile, CopyFormat::ArrowStream] {
            for autocommit in [true, false] {
                let memory = MemoryBudget::new(1 << 22);
                let (bytes, expected) = arrow_input(format, 64, 1);
                let bytes = bytes.into_boxed_slice().into_vec();
                let start = bytes.as_ptr() as usize;
                let len = bytes.len();
                let table = rtdb_storage_encoding::id::TableRef::new("public", "docs");
                let mut copy = CopyInput::new(rtdb_effects::system::entropy(), &std::env::temp_dir(), table, format, &memory, len as u64, true).unwrap();
                let scratch = memory.used_bytes();
                copy.append(copy_data(&memory, bytes)).unwrap();
                assert!(matches!(&copy.storage, CopyStorage::Retained(input) if input.bytes.as_ptr() as usize == start));
                assert_eq!(memory.used_bytes(), scratch);
                let mut reader = copy.arrow_reader(&memory, autocommit).unwrap();
                let batch = reader.batches.next().unwrap().unwrap();
                let payload = batch.column(0).as_any().downcast_ref::<arrow_array::BinaryArray>().unwrap().value(0);
                let shares_input = autocommit && start % std::mem::align_of::<u64>() == 0;
                assert_eq!((start..start + len).contains(&(payload.as_ptr() as usize)), shares_input);
                assert_eq!(batch, expected);
                drop(reader);
                assert_eq!(memory.used_bytes(), if shares_input { scratch } else { 0 });
                drop(batch);
                assert_eq!(memory.used_bytes(), 0);
            }
        }
    }

    #[test]
    fn retained_file_blocks_keep_their_own_values_after_reader_drop() {
        use arrow_array::{ArrayRef, Int64Array};
        use rtdb_arrow_ipc::writer::FileWriter;

        let expected = [17i64, 93].map(|value| {
            RecordBatch::try_from_iter([("value", Arc::new(Int64Array::from(vec![value])) as ArrayRef)]).unwrap()
        });
        let mut writer = FileWriter::try_new(Vec::new(), expected[0].schema_ref()).unwrap();
        for batch in &expected { writer.write(batch).unwrap(); }
        let bytes = writer.into_inner().unwrap().into_boxed_slice().into_vec();
        let memory = MemoryBudget::new(1 << 22);
        let table = rtdb_storage_encoding::id::TableRef::new("public", "docs");
        let mut copy = CopyInput::new(rtdb_effects::system::entropy(), &std::env::temp_dir(), table, CopyFormat::ArrowFile, &memory, bytes.len() as u64, true).unwrap();
        copy.append(copy_data(&memory, bytes)).unwrap();
        assert!(matches!(&copy.storage, CopyStorage::Retained(_)));

        let mut reader = copy.arrow_reader(&memory, true).unwrap();
        let batches = reader.batches.by_ref().collect::<rtdb_value::error::Result<Vec<_>>>().unwrap();
        drop(reader);
        assert_eq!(batches, expected);
        drop(batches);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn a_large_input_reaches_the_disk_only_sealed_and_decodes_from_there() {
        for format in [CopyFormat::ArrowFile, CopyFormat::ArrowStream] {
            let memory = MemoryBudget::new(1 << 23);
            let (bytes, expected) = arrow_input(format, COPY_RETAINED_STREAM_BYTES / 2 + 64, 2);
            let table = rtdb_storage_encoding::id::TableRef::new("public", "docs");
            let mut copy = CopyInput::new(rtdb_effects::system::entropy(), &std::env::temp_dir(), table, format, &memory, bytes.len() as u64, true).unwrap();
            append(&mut copy, &bytes).unwrap();
            let CopyStorage::Spool(spool) = std::mem::replace(&mut copy.storage, CopyStorage::Empty) else {
                panic!("the input passes the memory limit")
            };
            let file = spool.finish().unwrap();
            let stored = std::fs::read(file.path()).unwrap();
            assert!(stored.len() > bytes.len());
            assert!(!stored.windows(32).any(|window| window == [42; 32]), "a row's bytes reached the disk");
            copy.storage = CopyStorage::Spool(spill(copy.entropy.as_ref(), &copy.scratch_parent, &file.read_all().unwrap(), &[]).unwrap());
            let mut reader = copy.arrow_reader(&memory, true).unwrap();
            assert_eq!(reader.batches.by_ref().collect::<rtdb_value::error::Result<Vec<_>>>().unwrap(), [expected.clone(), expected]);
            drop(reader);
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[test]
    fn truncated_last_stream_body_refuses_before_a_reader_is_returned() {
        let memory = MemoryBudget::new(1 << 24);
        let (mut bytes, _) = arrow_input(CopyFormat::ArrowStream, COPY_RETAINED_STREAM_BYTES / 2 + 64, 2);
        bytes.truncate(bytes.len() - 9);
        let table = rtdb_storage_encoding::id::TableRef::new("public", "docs");
        let mut copy = CopyInput::new(rtdb_effects::system::entropy(), &std::env::temp_dir(), table, CopyFormat::ArrowStream, &memory, bytes.len() as u64, true).unwrap();
        append(&mut copy, &bytes).unwrap();
        let error = copy.arrow_reader(&memory, true).err().unwrap();
        assert_eq!(error, super::protocol("IPC body exceeds file"));
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn copy_preflight_reserves_the_largest_record_before_opening_a_spooled_reader() {
        use arrow_array::{ArrayRef, BinaryArray};
        use rtdb_arrow_ipc::writer::StreamWriter;
        use rtdb_value::error::{BusyKind, Kind};

        let payload = vec![42; 8 << 20];
        let first = RecordBatch::try_from_iter([(
            "payload",
            Arc::new(BinaryArray::from(vec![Some(&b"first"[..])])) as ArrayRef,
        )]).unwrap();
        let last = RecordBatch::try_new(
            Arc::clone(first.schema_ref()),
            vec![Arc::new(BinaryArray::from(vec![Some(payload.as_slice())]))],
        ).unwrap();
        let mut writer = StreamWriter::try_new(Vec::new(), first.schema_ref()).unwrap();
        writer.write(&first).unwrap();
        writer.write(&last).unwrap();
        let bytes = writer.into_inner().unwrap();

        for limit in [4 << 20, 128 << 20] {
            let memory = MemoryBudget::new(limit);
            let table = rtdb_storage_encoding::id::TableRef::new("public", "docs");
            let mut copy = CopyInput::new(rtdb_effects::system::entropy(), &std::env::temp_dir(), table, CopyFormat::ArrowStream, &memory, bytes.len() as u64, true).unwrap();
            append(&mut copy, &bytes).unwrap();
            assert!(matches!(&copy.storage, CopyStorage::Spool(_)));
            if limit == 4 << 20 {
                let error = copy.arrow_reader(&memory, true).err().unwrap();
                assert!(error.is(&Kind::Busy(BusyKind::ResourceExhausted)));
                assert_eq!(crate::error::state(&error), "53000");
            } else {
                let mut reader = copy.arrow_reader(&memory, true).unwrap();
                assert!(reader._decoder.bytes() >= (32 << 20) + (64 << 10));
                assert_eq!(reader.batches.next().unwrap().unwrap(), first);
                assert_eq!(reader.batches.next().unwrap().unwrap(), last);
                assert!(reader.batches.next().is_none());
            }
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[test]
    fn copy_preflight_leaves_utf8_validation_at_the_second_page_decode() {
        use arrow_array::{ArrayRef, StringArray};
        use rtdb_arrow_ipc::writer::StreamWriter;

        let batch = |text| RecordBatch::try_from_iter([(
            "payload",
            Arc::new(StringArray::from(vec![text])) as ArrayRef,
        )]).unwrap();
        let first = batch("first");
        let last = batch("second-page-sentinel");
        let mut writer = StreamWriter::try_new(Vec::new(), first.schema_ref()).unwrap();
        writer.write(&first).unwrap();
        writer.write(&last).unwrap();
        let mut bytes = writer.into_inner().unwrap();
        let sentinel = b"second-page-sentinel";
        let payload = bytes.windows(sentinel.len()).position(|candidate| candidate == sentinel).unwrap();
        bytes[payload] = 0xff;

        for autocommit in [true, false] {
            let memory = MemoryBudget::new(1 << 20);
            let table = rtdb_storage_encoding::id::TableRef::new("public", "docs");
            let mut copy = CopyInput::new(rtdb_effects::system::entropy(), &std::env::temp_dir(), table, CopyFormat::ArrowStream, &memory, bytes.len() as u64, autocommit).unwrap();
            append(&mut copy, &bytes).unwrap();
            let mut reader = copy.arrow_reader(&memory, autocommit).unwrap();
            assert_eq!(reader.batches.next().unwrap().unwrap(), first);
            assert!(reader.batches.next().unwrap().is_err());
            assert!(reader.batches.next().is_none());
            drop(reader);
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[tokio::test]
    async fn copy_to_arrow_stream_round_trips_wide_decimal_parameters_through_copy_in() {
        use rtdb_storage_encoding::{decimal_text::DecimalValue, logical::{LogicalType, ScalarType}};

        let memory = MemoryBudget::new(1 << 24);
        let ty = LogicalType::Scalar(ScalarType::Decimal { precision: 256, scale: -130, bit_width: 128 }).maybe();
        let values = [Value::Decimal(DecimalValue::new((-123i128).to_be_bytes().to_vec(), 256, -130, 128).unwrap()), Value::Null];
        let schema = Arc::new(arrow_schema::Schema::new(vec![rtdb_columnar::to_field("amount", &ty).unwrap()]));
        let batch = RecordBatch::try_new(schema.clone(), vec![rtdb_columnar::copy_array(&ty, &values).unwrap()]).unwrap();
        let (mut encoder, header) = CopyStreamEncoder::new(&schema, copy_output_size, arrow_output_error).unwrap();
        let page = encoder.write(&batch, memory.reserve(1 << 20).unwrap()).unwrap();
        let mut wire = Writer::new(Vec::new(), Arc::clone(&memory));
        send_copy_arrow(&mut wire, &[header], usize::MAX).await.unwrap();
        send_copy_arrow(&mut wire, page.messages(), 113).await.unwrap();
        wire.send(b'd', &COPY_STREAM_END).await.unwrap();
        let frames = wire.into_inner();
        drop(page);

        let table = rtdb_storage_encoding::id::TableRef::new("public", "docs");
        let mut copy = CopyInput::new(rtdb_effects::system::entropy(), &std::env::temp_dir(), table, CopyFormat::ArrowStream, &memory, frames.len() as u64, true).unwrap();
        let mut wire = crate::wire::Reader::new(frames.as_slice(), Arc::clone(&memory));
        while let Some(frame) = wire.read(1 << 20).await.unwrap() { copy.append(frame).unwrap(); }
        let mut input = copy.arrow_reader(&memory, true).unwrap();
        let decoded = input.batches.next().unwrap().unwrap();
        assert_eq!(decoded, batch);
        for (row, value) in values.into_iter().enumerate() {
            let cell = rtdb_columnar::read_value(decoded.schema_ref().field(0), decoded.column(0).as_ref(), row).unwrap();
            assert_eq!(cell, value);
        }
        assert!(input.batches.next().is_none());
    }

    #[tokio::test]
    async fn copy_to_arrow_stream_round_trips_sliced_lists_of_unions() {
        use arrow_array::{ArrayRef, builder::{ListBuilder, UnionBuilder}, cast::AsArray, types::{Float64Type, Int64Type}};

        let memory = MemoryBudget::new(1 << 24);
        for union in [UnionBuilder::new_dense(), UnionBuilder::new_sparse()] {
            let mut lists = ListBuilder::new(union);
            lists.values().append::<Int64Type>("integer", 10).unwrap();
            lists.values().append::<Int64Type>("integer", 11).unwrap();
            lists.append(true);
            lists.values().append::<Float64Type>("float", 3.5).unwrap();
            lists.values().append::<Int64Type>("integer", 20).unwrap();
            lists.append(true);
            lists.values().append::<Float64Type>("float", -1.25).unwrap();
            lists.append(true);

            let batch = RecordBatch::try_from_iter([("items", Arc::new(lists.finish()) as ArrayRef)]).unwrap().slice(1, 1);
            let (mut encoder, header) = CopyStreamEncoder::new(batch.schema_ref(), copy_output_size, arrow_output_error).unwrap();
            let page = encoder.write(&batch, memory.reserve(1 << 20).unwrap()).unwrap();
            let mut wire = Writer::new(Vec::new(), Arc::clone(&memory));
            send_copy_arrow(&mut wire, &[header], usize::MAX).await.unwrap();
            send_copy_arrow(&mut wire, page.messages(), 47).await.unwrap();
            wire.send(b'd', &COPY_STREAM_END).await.unwrap();
            let frames = wire.into_inner();
            drop(page);

            let table = rtdb_storage_encoding::id::TableRef::new("public", "docs");
            let mut copy = CopyInput::new(rtdb_effects::system::entropy(), &std::env::temp_dir(), table, CopyFormat::ArrowStream, &memory, frames.len() as u64, true).unwrap();
            let mut wire = crate::wire::Reader::new(frames.as_slice(), Arc::clone(&memory));
            while let Some(frame) = wire.read(1 << 20).await.unwrap() { copy.append(frame).unwrap(); }
            let mut input = copy.arrow_reader(&memory, true).unwrap();
            let decoded = input.batches.next().unwrap().unwrap();
            assert_eq!(decoded.num_rows(), 1);
            let selected = decoded.column(0).as_list::<i32>().value(0);
            let selected = selected.as_union();
            assert_eq!(selected.type_ids().as_ref(), &[1, 0]);
            assert_eq!(selected.value(0).as_primitive::<Float64Type>().value(0), 3.5);
            assert_eq!(selected.value(1).as_primitive::<Int64Type>().value(0), 20);
            assert!(input.batches.next().is_none());
        }
        assert_eq!(memory.used_bytes(), 0);
    }

    pub(super) fn assert_copy_data_frames<'a>(mut actual: &[u8], expected: impl IntoIterator<Item = &'a [u8]>) {
        for expected in expected {
            let (header, payload) = actual.split_at(5);
            assert_eq!(header[0], b'd');
            let length = i32::from_be_bytes(header[1..].try_into().unwrap());
            assert_eq!(length as usize, expected.len() + 4);
            let (body, rest) = payload.split_at(expected.len());
            assert_eq!(body, expected);
            actual = rest;
        }
        assert!(actual.is_empty());
    }

    #[tokio::test]
    async fn copy_to_preserves_stream_dictionary_replacement_and_suppression_bytes() {
        use arrow_array::{ArrayRef, builder::StringDictionaryBuilder, types::Int8Type};
        use rtdb_arrow_ipc::{
            MessageHeader, MetadataVersion,
            writer::{IpcWriteOptions, StreamWriter},
        };

        let batch = |values: [&str; 2]| {
            let mut column = StringDictionaryBuilder::<Int8Type>::new();
            for value in values { column.append(value).unwrap(); }
            RecordBatch::try_from_iter([("word", Arc::new(column.finish()) as ArrayRef)]).unwrap()
        };
        let first = batch(["alpha", "beta"]);
        let schema = first.schema_ref();
        let options = IpcWriteOptions::try_new(64, false, MetadataVersion::V5).unwrap();
        let mut reference = StreamWriter::try_new_with_options(Vec::new(), schema, options).unwrap();
        let (mut encoder, header) = CopyStreamEncoder::new(schema, copy_output_size, arrow_output_error).unwrap();
        let memory = MemoryBudget::new(1 << 20);
        let mut wire = Writer::new(Vec::new(), Arc::clone(&memory));
        send_copy_arrow(&mut wire, &[header], usize::MAX).await.unwrap();
        let expected = std::mem::take(reference.get_mut());
        assert_copy_data_frames(&wire.into_inner(), [expected.as_slice()]);

        let with_dictionary = [MessageHeader::DictionaryBatch, MessageHeader::RecordBatch];
        let unchanged = [MessageHeader::RecordBatch];
        for (page, message_types) in [
            (first, with_dictionary.as_slice()),
            (batch(["alpha", "beta"]), unchanged.as_slice()),
            (batch(["beta", "gamma"]), with_dictionary.as_slice()),
        ] {
            reference.write(&page).unwrap();
            let page = encoder.write(&page, memory.reserve(1 << 18).unwrap()).unwrap();
            let actual: Vec<_> = page.messages().iter().map(|message| {
                rtdb_arrow_ipc::root_as_message(message.parts()[1]).unwrap().header_type()
            }).collect();
            assert_eq!(actual.as_slice(), message_types);
            let mut wire = Writer::new(Vec::new(), Arc::clone(&memory));
            send_copy_arrow(&mut wire, page.messages(), COPY_CHUNK_BYTES).await.unwrap();
            let expected = std::mem::take(reference.get_mut());
            assert_copy_data_frames(&wire.into_inner(), expected.chunks(COPY_CHUNK_BYTES));
        }

        reference.finish().unwrap();
        let mut wire = Writer::new(Vec::new(), Arc::clone(&memory));
        wire.send(b'd', &COPY_STREAM_END).await.unwrap();
        assert_copy_data_frames(&wire.into_inner(), [reference.get_ref().as_slice()]);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn copy_to_chunks_match_contiguous_arrow_ipc_frames() {
        use arrow_array::BinaryArray;
        use rtdb_arrow_ipc::writer::StreamWriter;
        use arrow_schema::{DataType, Field, Schema};

        let bytes = vec![0xe1; COPY_CHUNK_BYTES * 2 + 13];
        let name = "payload".repeat(COPY_CHUNK_BYTES / 7 + 1);
        let schema = Arc::new(Schema::new(vec![Field::new(name, DataType::Binary, true)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(BinaryArray::from(vec![Some(bytes.as_slice()), None]))],
        ).unwrap();
        let memory = MemoryBudget::new(1 << 24);
        let mut reference = StreamWriter::try_new(Vec::new(), &schema).unwrap();
        let (mut encoder, header) = CopyStreamEncoder::new(&schema, copy_output_size, arrow_output_error).unwrap();
        let mut wire = Writer::new(Vec::new(), Arc::clone(&memory));
        send_copy_arrow(&mut wire, std::slice::from_ref(&header), usize::MAX).await.unwrap();
        let expected = std::mem::take(reference.get_mut());
        assert!(expected.len() > COPY_CHUNK_BYTES);
        assert_copy_data_frames(&wire.into_inner(), [expected.as_slice()]);
        drop(header);
        for _ in 0..2 {
            reference.write(&batch).unwrap();
            let source = rtdb_columnar::FundedBatch::admit_raw(batch.clone(), &memory).unwrap();
            let bound = 1 << 22;
            let page = encoder.write(source.as_record_batch(), memory.reserve(bound).unwrap()).unwrap();
            drop(source);
            assert!((1..bound).contains(&memory.used_bytes()));

            let mut wire = Writer::new(Vec::new(), Arc::clone(&memory));
            send_copy_arrow(&mut wire, page.messages(), COPY_CHUNK_BYTES).await.unwrap();
            let expected = std::mem::take(reference.get_mut());
            assert!(expected.chunks(COPY_CHUNK_BYTES).len() > 2);
            assert_copy_data_frames(&wire.into_inner(), expected.chunks(COPY_CHUNK_BYTES));
            drop(page);
            assert_eq!(memory.used_bytes(), 0);
        }
        reference.finish().unwrap();
        let mut wire = Writer::new(Vec::new(), memory);
        wire.send(b'd', &COPY_STREAM_END).await.unwrap();
        assert_copy_data_frames(&wire.into_inner(), [reference.get_ref().as_slice()]);
    }
}
