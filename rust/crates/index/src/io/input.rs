use rtdb_store::ObjectRead;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::Arc;
use rtdb_columnar::{MemoryBudget, MemoryReservation, OwnedBatch};
use rtdb_format::ipc::{ArrowFile, inspect_file_reserved};
use rtdb_types::Result;
use tokio_util::sync::CancellationToken;
use rtdb_store::ExpectedObject;
use rtdb_types::store::ObjectKey;
use rtdb_keys::storage::{ObjectStore, ReadReservation, RetainedBytes};

// The codes are persisted names, kept from when these reads lived in rtdb-maintenance.
fn invalid(message: impl std::fmt::Display) -> rtdb_types::Anomaly {
    rtdb_types::Anomaly::incorrect("rtdb.maintenance/invalid-state", message.to_string())
}

fn closed() -> rtdb_types::Anomaly {
    rtdb_types::Anomaly::fault("rtdb.maintenance/closed", "Maintenance scope ended")
}

pub fn create_file(path: &Path) -> Result<File> {
    OpenOptions::new().create_new(true).write(true).read(true).open(path).map_err(invalid)
}

pub async fn download(store: &dyn ObjectStore, memory: &Arc<MemoryBudget>, key: &ObjectKey, path: &Path, cancellation: &CancellationToken) -> Result<File> {
    download_sized(store, memory, key, path, store.head(key).await?.size, cancellation).await
}

fn reserve_input_read(
    store: &dyn ObjectStore, key: &ObjectKey, count: usize, ranges: bool,
    retained_memory: &Arc<MemoryBudget>, memory: &Arc<MemoryBudget>,
) -> Result<ReadReservation> {
    let allocation = if ranges { store.reserved_reads().scan_range_allocation(key, count)? } else { store.reserved_reads().whole_object_allocation(key, count)? };
    let retained = retained_memory.reserve(allocation.retained_bytes.max(count))?;
    let scratch = (allocation.scratch_bytes > 0).then(|| memory.reserve(allocation.scratch_bytes)).transpose()?;
    Ok(ReadReservation::funded(count, retained, scratch))
}

/// Funds a retained read if both budgets have room for it, so the caller can take the download path instead.
pub fn try_reserve_input_read(
    store: &dyn ObjectStore, key: &ObjectKey, count: usize, ranges: bool,
    retained_memory: &Arc<MemoryBudget>, memory: &Arc<MemoryBudget>,
) -> Result<Option<ReadReservation>> {
    let allocation = if ranges { store.reserved_reads().scan_range_allocation(key, count)? } else { store.reserved_reads().whole_object_allocation(key, count)? };
    let Some(retained) = retained_memory.try_reserve(allocation.retained_bytes.max(count)) else { return Ok(None) };
    let scratch = match allocation.scratch_bytes {
        0 => None,
        bytes => match memory.try_reserve(bytes) { Some(scratch) => Some(scratch), None => return Ok(None) },
    };
    Ok(Some(ReadReservation::funded(count, retained, scratch)))
}

/// Reads `reservation.length()` bytes of `key` from `position`. A read of the whole object that names `sealed`, what
/// its catalog entry records of its stored bytes, is verified before it is opened, so it may be served by a zone peer.
pub async fn read_input_bytes(
    store: &dyn ObjectStore, key: &ObjectKey, position: u64, ranges: bool,
    reservation: ReadReservation, sealed: Option<&ExpectedObject>, cancellation: &CancellationToken,
) -> Result<RetainedBytes> {
    if cancellation.is_cancelled() { return Err(closed()); }
    let bytes = if let Some(expected) = sealed.filter(|_| position == 0) {
        reservation.finish(store.read_object(key, ObjectRead::Sealed(expected)).await?)?
    } else if ranges {
        store.reserved_reads().get_reserved_scan_range(key, position..position + reservation.length() as u64, reservation).await?
    } else {
        store.reserved_reads().get_reserved_object(key, reservation).await?
    };
    if cancellation.is_cancelled() { return Err(closed()); }
    Ok(bytes)
}

pub async fn download_sized(
    store: &dyn ObjectStore, memory: &Arc<MemoryBudget>, key: &ObjectKey, path: &Path,
    size: u64, cancellation: &CancellationToken,
) -> Result<File> {
    if cancellation.is_cancelled() { return Err(closed()); }
    let mut file = create_file(path)?;
    let ranges = store.reserved_reads().supports_scan_ranges(key);
    let mut position = 0;
    while position < size {
        if cancellation.is_cancelled() { return Err(closed()); }
        let remaining = size - position;
        let count = usize::try_from(if ranges { remaining.min(1024 * 1024) } else { remaining }).map_err(invalid)?;
        let reservation = reserve_input_read(store, key, count, ranges, memory, memory)?;
        let bytes = read_input_bytes(store, key, position, ranges, reservation, None, cancellation).await?;
        file.write_all(bytes.as_slice()).map_err(invalid)?;
        position += count as u64;
    }
    file.seek(SeekFrom::Start(0)).map_err(invalid)?;
    Ok(file)
}

pub fn open_input(
    mut file: impl Read + Seek + Send + 'static,
    memory: &Arc<MemoryBudget>,
) -> Result<(ArrowFile, Arc<MemoryReservation>)> {
    let layout = inspect_file_reserved(&mut file, |bytes| memory.reserve(bytes))?;
    let reservation = memory.reserve(layout.opening_allocation_bound()?)?;
    let reader = ArrowFile::from_inspected_reader(file, None, layout)?;
    Ok((reader, reservation))
}

pub fn read_page(reader: &mut ArrowFile, index: usize, memory: &Arc<MemoryBudget>) -> Result<OwnedBatch> {
    let bound = reader.page_allocation_bound(index)?;
    let reservation = memory.reserve(bound)?;
    OwnedBatch::with_reservation(reader.read_page(index)?, reservation)
}
