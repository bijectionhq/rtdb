#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod input_step;

use crate::unit_store::{CacheHint, UnitStore};
use rtdb_store::ObjectRead;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use rtdb_budget::memory::MemoryBudget;
use rtdb_value::error::Result;
use tokio_util::sync::CancellationToken;
use rtdb_store::ExpectedObject;
use rtdb_unit_contract::{error::Error, key::ObjectKey};
use rtdb_blob::read_reservation::{ReadReservation, RetainedBytes};

// The codes are persisted names, kept from when these reads lived in rtdb-maintenance.
fn invalid(message: impl std::fmt::Display) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(rtdb_unit_contract::errors::INVALID_STATE, message.to_string())
}

fn closed() -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(rtdb_unit_contract::errors::MAINTENANCE_CLOSED, "Maintenance scope ended")
}

pub fn create_file(path: &Path) -> Result<File> {
    OpenOptions::new().create_new(true).write(true).read(true).open(path).map_err(invalid)
}

fn reserve_input_read(
    store: &UnitStore, key: &ObjectKey, count: usize,
    retained_memory: &Arc<MemoryBudget>, memory: &Arc<MemoryBudget>,
) -> Result<ReadReservation> {
    let allocation = store.scan_range_allocation(key, count)?;
    let retained = retained_memory.reserve(input_step::retained_bytes(allocation.retained_bytes, count))?;
    let scratch = input_step::scratch_request(allocation.scratch_bytes).map(|bytes| memory.reserve(bytes)).transpose()?;
    Ok(ReadReservation::funded(count, retained, scratch))
}

/// Funds a retained read if both budgets have room for it, so the caller can take the download path instead.
pub fn try_reserve_input_read(
    store: &UnitStore, key: &ObjectKey, count: usize,
    retained_memory: &Arc<MemoryBudget>, memory: &Arc<MemoryBudget>,
) -> Result<Option<ReadReservation>> {
    let allocation = store.scan_range_allocation(key, count)?;
    let Some(retained) = retained_memory.try_reserve(input_step::retained_bytes(allocation.retained_bytes, count)) else { return Ok(None) };
    let scratch = match input_step::scratch_request(allocation.scratch_bytes) {
        None => None,
        Some(bytes) => match memory.try_reserve(bytes) { Some(scratch) => Some(scratch), None => return Ok(None) },
    };
    Ok(Some(ReadReservation::funded(count, retained, scratch)))
}

/// Reads `reservation.length()` bytes of `key` from `position`. A read of the whole object that names `sealed`, what
/// its catalog entry records of its stored bytes, is verified before it is opened, so it may be served by a zone peer.
pub async fn read_input_bytes(
    store: &UnitStore, key: &ObjectKey, position: u64,
    reservation: ReadReservation, sealed: Option<&ExpectedObject>, cancellation: &CancellationToken,
) -> Result<RetainedBytes> {
    if cancellation.is_cancelled() { return Err(closed()); }
    let bytes = match input_step::sealed_read(position, sealed) {
        Some(expected) =>
            reservation.finish(store.clone().with_cache_hint(CacheHint::Bypass).read_object(key, ObjectRead::Sealed(expected)).await?)?,
        None => {
            let end = input_step::range_end(position, reservation.length() as u64);
            store.get_reserved_scan_range(key, position..end, reservation).await?
        }
    };
    if cancellation.is_cancelled() { return Err(closed()); }
    Ok(bytes)
}

/// Copies the `size` bytes of `key` to `file`. With `sealed`, what its catalog entry records of its stored bytes, the
/// copy is refused unless they hash to that digest, and `file` is not to be read before this returns.
pub async fn download_to(
    store: &UnitStore, memory: &Arc<MemoryBudget>, key: &ObjectKey, sealed: Option<&ExpectedObject>,
    file: &mut (impl Write + Send), size: u64, cancellation: &CancellationToken,
) -> Result<()> {
    if cancellation.is_cancelled() { return Err(closed()); }
    if let Some(expected) = sealed {
        return download_sealed(store, memory, key, expected, file, size, cancellation).await;
    }
    let mut position = 0;
    while input_step::needs_part(position, size) {
        if cancellation.is_cancelled() { return Err(closed()); }
        let count = usize::try_from(input_step::part_length(position, size)).map_err(invalid)?;
        let reservation = reserve_input_read(store, key, count, memory, memory)?;
        let bytes = read_input_bytes(store, key, position, reservation, None, cancellation).await?;
        file.write_all(bytes.as_slice()).map_err(invalid)?;
        position = input_step::after_part(position, size);
    }
    Ok(())
}

async fn download_sealed(
    store: &UnitStore, memory: &Arc<MemoryBudget>, key: &ObjectKey, expected: &ExpectedObject,
    file: &mut (impl Write + Send), size: u64, cancellation: &CancellationToken,
) -> Result<()> {
    let store = store.clone().with_cache_hint(CacheHint::Bypass);
    let mut stream = store.published_stream(key, expected).await?;
    if !input_step::length_matches(stream.plaintext_length(), size) {
        return Err(Error::CorruptUnit {
            key: key.to_string(), reason: "The input's length differs from its catalog entry's".into(),
        }.into());
    }
    loop {
        let _part = memory.reserve(stream.part_allocation()?)?;
        let Some(bytes) = stream.next().await? else { return Ok(()) };
        if cancellation.is_cancelled() { return Err(closed()); }
        file.write_all(&bytes).map_err(invalid)?;
    }
}

pub fn open_file(path: &Path) -> std::io::Result<File> { File::open(path) }
