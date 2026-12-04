use std::{collections::BTreeSet, sync::Arc};

use rtdb_index::head::HeadState;
use rtdb_fold::table_catalog::{Admission, Limits, UnpublishedBudget};
use rtdb_index_meta::Cut;
use rtdb_index_reader::{ReadKey, ReadSet, prefetch, projected_basis};
use rtdb_storage::cache::BufferPool;
use rtdb_temporal::time_map::batches_table;
use rtdb_types::{Anomaly, AnomalyCategory, MemoryBudget, Result, Timestamp, rtdb_v1::{Basis, LabelScope}};

/// A serving read is not an admitted batch, so it does not draw on the writer's `U`.
/// It takes a budget of its own, sized to the read: past `bytes` the read refuses `Overloaded` before it returns.
pub(super) fn admission(bytes: u64) -> Result<Admission> {
    UnpublishedBudget::new(Limits { unpublished_bytes: bytes, l0_files_per_table: u32::MAX })?.admit(0, 0)
}

pub(crate) async fn read(
    head: &HeadState, storage: &Arc<BufferPool>, keys: &BTreeSet<ReadKey>, at: Cut, bytes: u64,
) -> Result<ReadSet> {
    prefetch(head, storage, keys, at, &mut admission(bytes)?).await
}

#[cfg(test)]
pub(super) async fn apply_test_transaction(
    state: &mut rtdb_tx::transact::TransactState,
    storage: &Arc<BufferPool>,
    request: &rtdb_tx::transact::Transact,
    now: Timestamp,
    claims: &rtdb_types::rtdb_v1::ClaimSealer,
) -> Result<(rtdb_tx::transact::Receipt, bool)> {
    use rtdb_tx::transact::{Lookup, Resolved, ROW_CUSTODY, TRANSACT_REQUIRES, TransactionRecord, read_until};

    let head = state.head();
    let position = head.cut().basis.position() + 1;
    let mut admission = Admission::read(state.memory())?;
    let keys = state.read_keys(request, None);
    let (decision, _) = read_until(head, storage, &mut admission, keys, |reads| {
        Ok(match state.resolve(request, reads, position, now, &[ROW_CUSTODY, TRANSACT_REQUIRES], claims)? {
            Resolved::NeedReads(more) => Lookup::NeedReads(more),
            decision => Lookup::Found(decision),
        })
    }).await?;
    match decision {
        Resolved::Answered(receipt) => Ok((receipt, false)),
        Resolved::Decided(append, _) => {
            let bytes = append.record().encode()?;
            let receipt = state.apply(position, TransactionRecord::decode(&bytes)?)?
                .expect("an appended fixture transaction returns a receipt");
            Ok((receipt, true))
        }
        Resolved::NeedReads(_) => unreachable!("read_until returns a completed decision"),
    }
}

pub(crate) async fn batch_time(head: &HeadState, storage: &Arc<BufferPool>, position: u64) -> Result<Timestamp> {
    resident_batch_time(&with_batches(head).await?, storage, position).await
}

/// `head` with its batch table's files resident: a head installed from a root has no table's leaves resident, and a
/// lookup reads only resident files.
async fn with_batches(head: &HeadState) -> Result<HeadState> {
    head.make_resident(&[batches_table()]).await
}

/// [`batch_time`] over a head [`with_batches`] has made resident. The lookup decodes one `rtdb$batches` data page, so
/// it may take what one scan through `storage` may.
async fn resident_batch_time(head: &HeadState, storage: &Arc<BufferPool>, position: u64) -> Result<Timestamp> {
    resident_batch_time_or_none(head, storage, position).await?.ok_or_else(|| Anomaly::new(
        AnomalyCategory::NotFound, "rtdb/basis-unretained", "The requested cut is no longer retained",
    ))
}

/// [`resident_batch_time`], or `None` where no retained batch lies at or below `position`.
async fn resident_batch_time_or_none(head: &HeadState, storage: &Arc<BufferPool>, position: u64) -> Result<Option<Timestamp>> {
    let bytes = u64::try_from(storage.scan_byte_limit()).map_err(|_| Anomaly::fault("rtdb/scan-limit", "The scan byte limit exceeds u64"))?;
    let key = ReadKey::BatchTime { pos: position };
    let reads = read(head, storage, &BTreeSet::from([key]), head.cut(), bytes).await?;
    reads.batch_time(position)
}

/// The last batch at or before `time`. Batch times rise with position, so this bisects `[1, head]`.
pub(crate) async fn batch_at(head: &HeadState, storage: &Arc<BufferPool>, time: Timestamp) -> Result<u64> {
    let current = head.cut();
    if time >= current.system_time { return Ok(current.basis.position()); }
    let head = &with_batches(head).await?;
    let (mut low, mut high) = (0, current.basis.position());
    while low < high {
        let middle = low + (high - low).div_ceil(2);
        if resident_batch_time(head, storage, middle).await? <= time { low = middle } else { high = middle - 1 }
    }
    Ok(low)
}

/// The position of the batch that wrote a version at system time `time`: the first position whose batch time reaches
/// it. [`batch_at`] answers the last position at `time`, which may be a record after the batch that wrote nothing.
pub(crate) async fn batch_written_at(head: &HeadState, storage: &Arc<BufferPool>, time: Timestamp) -> Result<u64> {
    let current = head.cut();
    let head = &with_batches(head).await?;
    let (mut low, mut high) = (0, current.basis.position());
    while low < high {
        let middle = low + (high - low) / 2;
        if resident_batch_time_or_none(head, storage, middle).await?.is_some_and(|at| at >= time) { high = middle } else { low = middle + 1 }
    }
    Ok(low)
}

/// The projected basis `scope` sees at `cut`.
pub(crate) async fn projected(
    head: &HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, scope: &LabelScope, cut: Cut,
) -> Result<Basis> {
    Ok(Basis::new(cut.basis.database_id(), projected_basis(head, storage, memory, cut, scope).await?))
}

/// The last raw cut at which `scope` sees exactly `projected` batches, so that a projected cursor stands past every
/// batch it cannot see, a restore's cap included. Projection rises with position, so this bisects.
pub(crate) async fn source_cut(
    head: &HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, scope: &LabelScope, projected: Basis,
) -> Result<Cut> {
    let current = head.cut();
    if projected.database_id() != current.basis.database_id() {
        return Err(Anomaly::incorrect("rtdb/foreign-basis", "The basis belongs to another read scope"));
    }
    let at = |position: u64| async move {
        let basis = Basis::new(current.basis.database_id(), position);
        let cut = if position == current.basis.position() { current } else { Cut { basis, system_time: batch_time(head, storage, position).await? } };
        Ok::<_, Anomaly>((cut, projected_basis(head, storage, memory, cut, scope).await?))
    };
    if at(current.basis.position()).await?.1 < projected.position() { return Err(super::cut::basis_ahead()); }
    let (mut low, mut high) = (0, current.basis.position());
    while low < high {
        let middle = low + (high - low).div_ceil(2);
        if at(middle).await?.1 <= projected.position() { low = middle } else { high = middle - 1 }
    }
    Ok(at(low).await?.0)
}
