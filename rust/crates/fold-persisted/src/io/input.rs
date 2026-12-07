use std::io::{Read, Seek};
use std::sync::Arc;

use rtdb_columnar::FundedBatch;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::ipc::{ArrowFile, inspect_file_reserved};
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
