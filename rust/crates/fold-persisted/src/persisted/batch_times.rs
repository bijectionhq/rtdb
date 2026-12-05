use std::{collections::BTreeSet, sync::Arc};

use rtdb_unit_store::cache::BufferPool;
use crate::table_catalog::{Limits, UnpublishedBudget};
use crate::snapshot::ReadBasis;
use rtdb_fold_core::temporal::time_map::batches_table;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp};

use super::{ReadKey, prefetch};

/// The system time of `head`'s batch at `position`.
pub async fn batch_time(head: &impl ReadBasis, storage: &Arc<BufferPool>, position: u64) -> Result<Timestamp> {
    resident_batch_time(&with_batches(head).await?, storage, position).await
}

/// The system time of `head`'s last batch at or below `position`, `None` where no batch at or below it assigned one: an
/// empty log's, or a root whose records are none of them batches.
pub async fn recorded_time(head: &impl ReadBasis, storage: &Arc<BufferPool>, position: u64) -> Result<Option<Timestamp>> {
    if position == 0 { return Ok(None); }
    resident_recorded_time(&with_batches(head).await?, storage, position).await
}

/// `head` with its batch table's files resident: a head installed from a root has no table's leaves resident, and a
/// lookup reads only resident files.
async fn with_batches<H: ReadBasis>(head: &H) -> Result<H> {
    head.make_resident(&[batches_table()]).await
}

/// [`batch_time`] over a head [`with_batches`] has made resident. The lookup decodes one `rtdb$batches` data page, so
/// it may take what one scan through `storage` may.
async fn resident_batch_time(head: &impl ReadBasis, storage: &Arc<BufferPool>, position: u64) -> Result<Timestamp> {
    resident_recorded_time(head, storage, position).await?.ok_or_else(|| Anomaly::new(
        AnomalyCategory::NotFound, "rtdb/basis-unretained", "The requested cut is no longer retained",
    ))
}

async fn resident_recorded_time(head: &impl ReadBasis, storage: &Arc<BufferPool>, position: u64) -> Result<Option<Timestamp>> {
    let bytes = u64::try_from(storage.scan_byte_limit()).map_err(|_| Anomaly::fault("rtdb/scan-limit", "The scan byte limit exceeds u64"))?;
    let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: bytes, l0_files_per_table: u32::MAX })?.admit(0, 0)?;
    let reads = prefetch(head, storage, &BTreeSet::from([ReadKey::BatchTime { pos: position }]), head.cut(), &mut admission).await?;
    reads.batch_time(position)
}

/// The time of `head`'s first batch at or above `position`, `Timestamp::MIN` for position 0, or `None` when no batch
/// through the head is at or above it.
pub async fn first_batch_time_from(head: &impl ReadBasis, storage: &Arc<BufferPool>, position: u64) -> Result<Option<Timestamp>> {
    if position == 0 { return Ok(Some(Timestamp::MIN)); }
    let last = head.cut().basis.position();
    if position > last { return Ok(None); }
    let head = &with_batches(head).await?;
    let below = resident_batch_time(head, storage, position - 1).await?;
    let at = resident_batch_time(head, storage, position).await?;
    if at > below { return Ok(Some(at)); }
    // No batch at `position`: bisect `(position, last]` for the first whose time moves past it.
    let (mut low, mut high) = (position + 1, last);
    if low > high || resident_batch_time(head, storage, high).await? <= at { return Ok(None); }
    while low < high {
        let middle = low + (high - low) / 2;
        if resident_batch_time(head, storage, middle).await? > at { high = middle } else { low = middle + 1 }
    }
    resident_batch_time(head, storage, low).await.map(Some)
}

/// The last of `head`'s batches at or before `time`. Batch times rise with position, so this bisects `[0, head]`.
pub async fn batch_at(head: &impl ReadBasis, storage: &Arc<BufferPool>, time: Timestamp) -> Result<u64> {
    let current = head.cut();
    if time >= current.system_time { return Ok(current.basis.position()); }
    let head = &with_batches(head).await?;
    let (mut low, mut high) = (0, current.basis.position());
    while low < high {
        let middle = low + (high - low).div_ceil(2);
        if resident_recorded_time(head, storage, middle).await?.is_none_or(|recorded| recorded <= time) {
            low = middle;
        } else {
            high = middle - 1;
        }
    }
    Ok(low)
}

/// The position of the batch that wrote a version at system time `time`: the first position whose batch time reaches
/// it. [`batch_at`] answers the last position at `time`, which may be a record after the batch that wrote nothing.
pub async fn batch_written_at(head: &impl ReadBasis, storage: &Arc<BufferPool>, time: Timestamp) -> Result<u64> {
    let current = head.cut();
    let head = &with_batches(head).await?;
    let (mut low, mut high) = (0, current.basis.position());
    while low < high {
        let middle = low + (high - low) / 2;
        if resident_recorded_time(head, storage, middle).await?.is_some_and(|at| at >= time) { high = middle } else { low = middle + 1 }
    }
    Ok(low)
}
