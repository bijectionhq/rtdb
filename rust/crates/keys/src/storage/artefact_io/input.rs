use rtdb_store::ObjectRead;
use std::fs::{File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::Arc;
use rtdb_types::MemoryBudget;
use rtdb_types::Result;
use tokio_util::sync::CancellationToken;
use rtdb_store::ExpectedObject;
use rtdb_types::store::ObjectKey;
use crate::storage::{ObjectStore, ReadReservation, RetainedBytes};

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
    let size = store.head(key).await?.size;
    if cancellation.is_cancelled() { return Err(closed()); }
    let mut file = create_file(path)?;
    download_to(store, memory, key, &mut file, size, cancellation).await?;
    file.seek(SeekFrom::Start(0)).map_err(invalid)?;
    Ok(file)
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

pub async fn download_to(
    store: &dyn ObjectStore, memory: &Arc<MemoryBudget>, key: &ObjectKey, file: &mut (impl Write + Send),
    size: u64, cancellation: &CancellationToken,
) -> Result<()> {
    if cancellation.is_cancelled() { return Err(closed()); }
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
    Ok(())
}

pub fn open_file(path: &Path) -> std::io::Result<File> { File::open(path) }
