//! Unified read-only leaf event file reader hiding Arrow IPC vs Apache Parquet behind one boundary.

use std::io::{Read, Seek, SeekFrom};
use std::ops::Range;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_schema::SchemaRef;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::error::{Anomaly, Result};

use crate::{ipc::ArrowFile, magic::detect_format};
use rtdb_format_keys::table_keys::DataFormat;
#[cfg(feature = "parquet")]
use crate::parquet::ParquetEventFile;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod event_file_step;

/// A read-only event data file backed by either Arrow IPC or, with the `parquet` feature, Apache Parquet.
pub enum EventFile {
    Arrow(ArrowFile),
    #[cfg(feature = "parquet")]
    Parquet(ParquetEventFile),
}

impl EventFile {
    /// Inspect and reserve the opening allocation before constructing the reader.
    pub fn open_reserved(
        mut file: impl Read + Seek + Send + 'static,
        format: DataFormat,
        memory: &Arc<MemoryBudget>,
    ) -> Result<(Self, Arc<MemoryReservation>)> {
        match format {
            DataFormat::ArrowIpc => {
                let layout = rtdb_ipc::inspect_file_reserved(&mut file, |bytes| memory.reserve(bytes))?;
                let reservation = memory.reserve(layout.opening_allocation_bound()?)?;
                let reader = ArrowFile::from_inspected_reader(file, None, layout)?;
                Ok((EventFile::Arrow(reader), reservation))
            }
            #[cfg(not(feature = "parquet"))]
            DataFormat::Parquet => Err(parquet_unsupported()),
            #[cfg(feature = "parquet")]
            DataFormat::Parquet => {
                let (layout, _inspect) =
                    ParquetEventFile::inspect_reader_reserved(&mut file, |bytes| memory.reserve(bytes))?;
                let reservation = memory.reserve(layout.opening_allocation_bound()?)?;
                let reader = ParquetEventFile::from_inspected_reader(file, layout)?;
                Ok((EventFile::Parquet(reader), reservation))
            }
        }
    }

    /// Returns the physical file format backing this reader.
    pub fn format(&self) -> DataFormat {
        match self {
            Self::Arrow(_) => DataFormat::ArrowIpc,
            #[cfg(feature = "parquet")]
            Self::Parquet(_) => DataFormat::Parquet,
        }
    }

    /// Opens an event data file from immutable bytes, auto-detecting Arrow IPC or Parquet from its leading magic.
    pub fn open(bytes: Arc<[u8]>) -> Result<Self> {
        let format = detect_format(&bytes).ok_or_else(unknown_format)?;
        Self::open_with_format(bytes, format)
    }

    /// Opens an event data file of known [`DataFormat`] from immutable bytes.
    pub fn open_with_format(bytes: Arc<[u8]>, format: DataFormat) -> Result<Self> {
        match format {
            DataFormat::ArrowIpc => Ok(Self::Arrow(ArrowFile::open(bytes, None)?)),
            #[cfg(feature = "parquet")]
            DataFormat::Parquet => Ok(Self::Parquet(ParquetEventFile::open(bytes)?)),
            #[cfg(not(feature = "parquet"))]
            DataFormat::Parquet => Err(parquet_unsupported()),
        }
    }

    /// Opens an event data file from an Arrow [`Buffer`], auto-detecting Arrow IPC or Parquet from its leading magic.
    pub fn from_buffer(buffer: Buffer) -> Result<Self> {
        let format = detect_format(buffer.as_slice()).ok_or_else(unknown_format)?;
        Self::from_buffer_with_format(buffer, format)
    }

    /// Opens an event data file of known [`DataFormat`] from an Arrow [`Buffer`].
    pub fn from_buffer_with_format(buffer: Buffer, format: DataFormat) -> Result<Self> {
        match format {
            DataFormat::ArrowIpc => Ok(Self::Arrow(ArrowFile::from_buffer(buffer, None)?)),
            #[cfg(feature = "parquet")]
            DataFormat::Parquet => Ok(Self::Parquet(ParquetEventFile::from_buffer(buffer)?)),
            #[cfg(not(feature = "parquet"))]
            DataFormat::Parquet => Err(parquet_unsupported()),
        }
    }

    /// Opens an event data file from a seekable reader, sniffing leading magic and rewinding to offset zero.
    pub fn from_reader(mut reader: impl Read + Seek + Send + 'static) -> Result<Self> {
        let format = sniff_reader_format(&mut reader)?;
        Self::from_reader_with_format(reader, format)
    }

    /// Opens an event data file of known [`DataFormat`] from a seekable reader.
    pub fn from_reader_with_format(
        reader: impl Read + Seek + Send + 'static,
        format: DataFormat,
    ) -> Result<Self> {
        match format {
            DataFormat::ArrowIpc => Ok(Self::Arrow(ArrowFile::from_reader(reader, None)?)),
            #[cfg(feature = "parquet")]
            DataFormat::Parquet => Ok(Self::Parquet(ParquetEventFile::from_reader(reader)?)),
            #[cfg(not(feature = "parquet"))]
            DataFormat::Parquet => Err(parquet_unsupported()),
        }
    }

    /// Logical `EventBatch` schema (reflecting any active [`Self::project_event_payload`]).
    pub fn schema(&self) -> SchemaRef {
        match self {
            Self::Arrow(file) => file.schema(),
            #[cfg(feature = "parquet")]
            Self::Parquet(file) => file.schema(),
        }
    }

    /// Selects event headers, `_id` (if present), and the named direct children of `put`.
    #[cfg(test)]
    pub fn project_event_payload(&mut self, columns: &[String]) {
        match self {
            Self::Arrow(file) => file.project_event_payload(columns),
            #[cfg(feature = "parquet")]
            Self::Parquet(file) => file.project_event_payload(columns),
        }
    }

    /// Number of data pages (Arrow IPC record batches or Parquet Row Groups).
    pub fn page_count(&self) -> usize {
        match self {
            Self::Arrow(file) => file.page_count(),
            #[cfg(feature = "parquet")]
            Self::Parquet(file) => file.page_count(),
        }
    }

    /// Encoded byte length of `page`.
    #[cfg(test)]
    pub fn encoded_page_size(&self, page: usize) -> Result<usize> {
        match self {
            Self::Arrow(file) => file.encoded_page_size(page),
            #[cfg(feature = "parquet")]
            Self::Parquet(file) => file.encoded_page_size(page),
        }
    }

    /// Conservative allocation bound for reading `page`.
    pub fn page_allocation_bound(&self, page: usize) -> Result<usize> {
        match self {
            Self::Arrow(file) => file.page_allocation_bound(page),
            #[cfg(feature = "parquet")]
            Self::Parquet(file) => file.page_allocation_bound(page),
        }
    }

    /// Byte range of `page` in the underlying file.
    pub fn page_range(&self, page: usize) -> Result<Range<u64>> {
        match self {
            Self::Arrow(file) => file.page_range(page),
            #[cfg(feature = "parquet")]
            Self::Parquet(file) => file.page_range(page),
        }
    }

    /// Reads `page` as an `EventBatch`-compatible [`RecordBatch`].
    pub fn read_page(&mut self, page: usize) -> Result<RecordBatch> {
        match self {
            Self::Arrow(file) => file.read_page(page),
            #[cfg(feature = "parquet")]
            Self::Parquet(file) => file.read_page(page),
        }
    }

    /// Reads `page` with only the requested direct children of its `put` struct (plus `_id`).
    pub fn read_event_page(&mut self, page: usize, put_columns: &[String]) -> Result<RecordBatch> {
        match self {
            Self::Arrow(file) => file.read_event_page(page, put_columns),
            #[cfg(feature = "parquet")]
            Self::Parquet(file) => file.read_page_projected(page, put_columns),
        }
    }

    /// Reads `page` with `put_columns` projection under `memory` budget admission.
    pub fn read_event_page_reserved(
        &mut self,
        page: usize,
        put_columns: &[String],
        memory: &Arc<MemoryBudget>,
    ) -> Result<(RecordBatch, Arc<MemoryReservation>)> {
        match self {
            Self::Arrow(file) => file.read_event_page_reserved(page, put_columns, memory),
            #[cfg(feature = "parquet")]
            Self::Parquet(file) => file.read_page_projected_reserved(page, put_columns, memory),
        }
    }

    pub fn as_arrow(&self) -> Option<&ArrowFile> {
        match self {
            Self::Arrow(file) => Some(file),
            #[cfg(feature = "parquet")]
            Self::Parquet(_) => None,
        }
    }
}

/// Reads the first 6 bytes of `reader` to sniff Arrow IPC (`ARROW1`) or Parquet (`PAR1`) magic,
/// then rewinds `reader` back to offset zero.
pub fn sniff_reader_format<R: Read + Seek + ?Sized>(reader: &mut R) -> Result<DataFormat> {
    let unread = |error| rtdb_ipc::errors::unread(error, crate::event::invalid);
    reader.seek(SeekFrom::Start(0)).map_err(unread)?;
    let mut prefix = [0u8; 6];
    let mut filled = 0usize;
    while event_file_step::lacks_bytes(filled, prefix.len()) {
        let read = reader.read(prefix.get_mut(filled..).unwrap_or_default()).map_err(unread)?;
        let Some(held) = event_file_step::filled_after(filled, read, prefix.len()) else { break };
        filled = held;
    }
    reader.seek(SeekFrom::Start(0)).map_err(unread)?;
    detect_format(prefix.get(..filled).unwrap_or(&prefix)).ok_or_else(unknown_format)
}

#[cfg(not(feature = "parquet"))]
fn parquet_unsupported() -> Anomaly {
    Anomaly::from_code(crate::errors::PARQUET_UNSUPPORTED, "This build reads no Parquet event file")
}

/// The refusal of a data file whose leading bytes name no format ([`detect_format`]).
pub fn unknown_format() -> Anomaly {
    Anomaly::from_code(rtdb_schema_vocab::errors::INVALID_EVENT_DATA, "Event data file has unrecognized leading magic (expected ARROW1 or PAR1)")
}
