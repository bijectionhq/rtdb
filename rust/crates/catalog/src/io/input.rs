use std::io::{Read, Seek};
use std::sync::Arc;

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::FundedBatch;
use rtdb_format::{EventFile, event_file::sniff_reader_format, ipc::ArrowFile};
use rtdb_format_keys::DataFormat;
use rtdb_ipc::inspect_file_reserved;
use rtdb_value::error::Result;

pub fn open_input(
    mut file: impl Read + Seek + Send + 'static,
    memory: &Arc<MemoryBudget>,
) -> Result<(ArrowFile, Arc<MemoryReservation>)> {
    let layout = inspect_file_reserved(&mut file, |bytes| memory.reserve(bytes))?;
    let reservation = memory.reserve(layout.opening_allocation_bound()?)?;
    let reader = ArrowFile::from_inspected_reader(file, None, layout)?;
    Ok((reader, reservation))
}

pub fn read_page(reader: &mut ArrowFile, index: usize, memory: &Arc<MemoryBudget>) -> Result<FundedBatch> {
    let bound = reader.page_allocation_bound(index)?;
    let reservation = memory.reserve(bound)?;
    FundedBatch::admit_transport(reader.read_page(index)?, reservation, None)
}

/// Opens an event data file (Arrow IPC or Parquet, auto-detected from leading magic) under `memory`.
pub fn open_event_input(
    mut file: impl Read + Seek + Send + 'static,
    memory: &Arc<MemoryBudget>,
) -> Result<(EventFile, Arc<MemoryReservation>)> {
    let format = sniff_reader_format(&mut file)?;
    open_event_input_with_format(file, format, memory)
}

/// Opens an event data file of known [`DataFormat`] under `memory`.
pub fn open_event_input_with_format(
    file: impl Read + Seek + Send + 'static,
    format: DataFormat,
    memory: &Arc<MemoryBudget>,
) -> Result<(EventFile, Arc<MemoryReservation>)> {
    EventFile::open_reserved(file, format, memory)
}

/// Reads page `index` (Arrow IPC record batch or Parquet Row Group) from `reader` into a [`FundedBatch`].
pub fn read_event_page(
    reader: &mut EventFile,
    index: usize,
    memory: &Arc<MemoryBudget>,
) -> Result<FundedBatch> {
    let bound = reader.page_allocation_bound(index)?;
    let reservation = memory.reserve(bound)?;
    FundedBatch::admit_transport(reader.read_page(index)?, reservation, None)
}
