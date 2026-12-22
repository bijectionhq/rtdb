use std::{collections::BTreeSet, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_core::temporal::time_map::{BATCH_LABELS, BATCH_POS, BATCH_T, batch_iid, batches_table};
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{coord::Version, error::{Anomaly, Result}, logical::TimeUnit, position::TransactionKey, timestamp::Timestamp, value::Value};
use tokio_util::sync::CancellationToken;

use crate::snapshot::{ReadBasis, Snapshot};
use rtdb_catalog::{Limits, UnpublishedBudget};

use super::{ReadKey, page_reader::trie_predecessor, prefetch};

/// The stored row of the batch applied at `at`. A live batch is not a row of any segment, so whoever writes the
/// batch-time table forms its rows here: a flush cut, and a root rebuilt from a whole state.
pub fn batch_time_event(at: u64, batch: &crate::live::LiveBatch) -> Result<StoredEvent> {
    use rtdb_value::{ordered::StructFields, position::TxId, time::{EventPosition, Interval}};

    let transaction = i64::try_from(at).map(TxId).map_err(|_| Anomaly::from_code(
        crate::errors::INVALID_FLUSH, "Batch position exceeds the event coordinate range",
    ))?;
    Ok(StoredEvent {
        admission: None,
        position: Some(EventPosition { transaction, ordinal: 0 }),
        origin: None,
        entity_key: None,
        iid: batch_iid(at),
        system_from: batch.t,
        commit_position: 0,
        valid_time: Interval::ALL,
        operation: StoredOperation::Put(StructFields::from([
            (BATCH_POS.into(), Value::U64(at)),
            (BATCH_T.into(), Value::Timestamp { value: batch.t.0, unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) }),
            (BATCH_LABELS.into(), Value::Set(batch.labels.iter().cloned().map(Value::Binary).collect())),
        ])),
        recency: None,
    })
}

/// The system time of `head`'s batch at `version`.
pub async fn batch_time(head: &impl ReadBasis, storage: &Arc<BufferPool>, version: Version) -> Result<Timestamp> {
    resident_batch_time(&with_batches(head).await?, storage, version.0).await
}

/// The system time of `head`'s last batch at or below `version`, `None` where no batch at or below it assigned one: an
/// empty log's, or a root whose records are none of them batches.
pub async fn recorded_time(head: &impl ReadBasis, storage: &Arc<BufferPool>, version: Version) -> Result<Option<Timestamp>> {
    if version == Version(0) { return Ok(None); }
    resident_recorded_time(&with_batches(head).await?, storage, version.0).await
}

/// A history probe below the row cut. Only share raw predecessors of the same
/// durable stream. Overlays and restricted views use their own reader.
pub(super) async fn indexed_batch(
    head: &crate::HeadState, storage: &Arc<BufferPool>, version: Version,
) -> Result<Option<(Version, Timestamp)>> {
    if version == Version(0) { return Ok(None); }
    let snapshot = head.snapshot();
    if snapshot.has_overlays() || snapshot.staged_batch(version.0).is_some()
        || snapshot.system_time_cap() != snapshot.tx_basis().map(|basis| basis.system_time)
        || snapshot.tx_basis().is_some_and(|basis| u64::try_from(basis.tx_id.0).is_ok_and(|at| at > head.cut().basis.position()))
        || snapshot.lineage_erasures().table(&batches_table()).is_some()
    {
        return recorded_batch(head, storage, version).await;
    }
    if let Some(row) = head.live().indexed_batch(version.0) {
        return Ok(row.map(|(at, time)| (Version(at), time)));
    }
    let row = recorded_batch(head, storage, version).await?;
    head.live().remember_batch(version.0, row.map(|(at, time)| (at.0, time)));
    Ok(row)
}

/// The actual position and time of the last retained batch at or below `version`.
/// A version gap does not turn its upper bound into a batch coordinate.
pub async fn recorded_batch(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, version: Version,
) -> Result<Option<(Version, Timestamp)>> {
    if version == Version(0) { return Ok(None); }
    let head = with_batches(head).await?;
    let bytes = u64::try_from(storage.scan_byte_limit()).map_err(|error| {
        Anomaly::from_code(crate::errors::SCAN_LIMIT, error.to_string())
    })?;
    let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: bytes, l0_files_per_table: u32::MAX })?.admit(0, 0)?;
    super::read_set::batch_coordinate(&head, storage, version.0, &mut admission).await
        .map(|row| row.map(|(position, time)| (Version(position), time)))
}

/// `head` with its batch table's files resident: a head installed from a root has no table's leaves resident, and a
/// lookup reads only resident files.
async fn with_batches<H: ReadBasis>(head: &H) -> Result<H> {
    head.make_resident(&[batches_table()]).await
}

/// [`batch_time`] over a head [`with_batches`] has made resident. The lookup decodes one `rtdb$batches` data page, so
/// it may take what one scan through `storage` may.
async fn resident_batch_time(head: &impl ReadBasis, storage: &Arc<BufferPool>, position: u64) -> Result<Timestamp> {
    resident_recorded_time(head, storage, position).await?.ok_or_else(|| Anomaly::from_code(
        crate::errors::BASIS_UNRETAINED, "The requested cut is no longer retained",
    ))
}

async fn resident_recorded_time(head: &impl ReadBasis, storage: &Arc<BufferPool>, position: u64) -> Result<Option<Timestamp>> {
    let bytes = u64::try_from(storage.scan_byte_limit()).map_err(|_| Anomaly::from_code(crate::errors::SCAN_LIMIT, "The scan byte limit exceeds u64"))?;
    let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: bytes, l0_files_per_table: u32::MAX })?.admit(0, 0)?;
    let reads = prefetch(head, storage, &BTreeSet::from([ReadKey::BatchTime { pos: position }]), head.cut(), &mut admission).await?;
    reads.batch_time(position)
}

/// The position of the batch that wrote a surviving event that recorded only its system time.
/// Such events have unique times. Events written at a tie record their position.
pub async fn batch_written_at(head: &crate::HeadState, storage: &Arc<BufferPool>, time: Timestamp) -> Result<Version> {
    Ok(super::first_surviving_version_at_or_after(head, storage, time).await?.unwrap_or(head.cut().basis.version()))
}

/// Whether `basis` names an applied transaction (committed or aborted) recorded in `snapshot` at or below its cut.
pub async fn records_transaction(
    snapshot: &Snapshot,
    storage: &Arc<BufferPool>,
    memory: &Arc<MemoryBudget>,
    cancellation: &CancellationToken,
    basis: TransactionKey,
) -> Result<bool> {
    if snapshot.has_overlays() {
        return Ok(false);
    }
    if snapshot.system_time_cap().is_some_and(|cap| basis.system_time > cap) {
        return Ok(false);
    }
    if snapshot.tx_basis().is_some_and(|head| basis.tx_id > head.tx_id) {
        return Ok(false);
    }
    let Ok(pos) = u64::try_from(basis.tx_id.0) else {
        return Ok(false);
    };
    if let Some(&recorded) = snapshot.live().batch_times().get(&pos) {
        return Ok(recorded == basis.system_time);
    }
    let table = batches_table();
    let target = batch_iid(pos);
    for segment in snapshot.iter_segments(&table) {
        for row in segment.ordered_events()? {
            if row.header.iid == target {
                let event = row.source.event()?;
                return Ok(event_batch_time(&event.operation) == Some(basis.system_time));
            }
        }
    }
    if let Some(entry) = snapshot.table_entry(&table) {
        for trie in snapshot.trie_entries(&table) {
            if let Some(event) = trie_predecessor(storage, memory, cancellation, &entry.slug, trie, target).await?
                && event.iid == target
            {
                return Ok(event_batch_time(&event.operation) == Some(basis.system_time));
            }
        }
    }
    Ok(false)
}

fn event_batch_time(operation: &StoredOperation) -> Option<Timestamp> {
    let StoredOperation::Put(cells) = operation else { return None; };
    match cells.get(BATCH_T)? {
        Value::Timestamp { value, unit: TimeUnit::Microsecond, .. } => Some(Timestamp(*value)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::{id::TableRef, ordered::StructFields, position::TxId, time::Interval};

    #[tokio::test]
    async fn a_time_selector_includes_the_last_tied_version_on_an_offset_stream() {
        use crate::{HeadState, catalog::PageCache, history::DbHead, persisted::{BasisRequest, open_basis}};
        use rtdb_value::coord::{Cut, SpaceId, TimedCut};

        let database = [1; 16];
        let memory = MemoryBudget::new(1 << 20);
        let pool = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
        let keys = rtdb_keys::memory::lineage_keys();
        let state = crate::PartitionState::empty(Default::default(), keys.clone()).unwrap();
        for (version, time) in [(41, 10), (42, 20), (43, 20), (44, 30)] {
            let tx = TransactionKey { tx_id: TxId(version), system_time: Timestamp(time) };
            let buffer = crate::live::TransactionBuffer::new(state.snapshot(), tx, Arc::clone(&memory)).unwrap();
            state.apply(&buffer.stage().unwrap()).unwrap();
        }
        let meta = DbHead::genesis(database).advance(TimedCut {
            basis: Cut::new(database, 44), system_time: Timestamp(30),
        }).unwrap();
        let head = HeadState::empty(
            SpaceId([1; 32]), meta, &rtdb_unit_store::memory::writer(), PageCache::new(memory), Default::default(), keys,
        ).with_snapshot(state.snapshot());

        for (asked, expected) in [(19, 41), (20, 43), (21, 43)] {
            let selected = open_basis(
                &head, &pool, head.basis_head(), BasisRequest::AsOf(Timestamp(asked)),
                Version(0), Timestamp::MIN, None, (),
            ).await.unwrap();
            assert_eq!(selected.cut().version(), Version(expected));
        }
        assert_eq!(batch_written_at(&head, &pool, Timestamp(20)).await.unwrap(), Version(42));
        assert_eq!(super::super::first_surviving_version_at_or_after(&head, &pool, Timestamp(20)).await.unwrap(), Some(Version(42)));
        assert_eq!(recorded_time(&head, &pool, Version(43)).await.unwrap(), Some(Timestamp(20)));
        assert_eq!(recorded_time(&head, &pool, Version(3)).await.unwrap(), None);
        assert_eq!(recorded_batch(&head, &pool, Version(50)).await.unwrap(), Some((Version(44), Timestamp(30))));
        assert_eq!(recorded_batch(&head, &pool, Version(43)).await.unwrap(), Some((Version(43), Timestamp(20))));
        assert_eq!(recorded_batch(&head, &pool, Version(40)).await.unwrap(), None);
    }

    #[tokio::test]
    async fn records_transaction_matches_live_batch_times_and_respects_cap() {
        let memory = MemoryBudget::new(1 << 20);
        let pool = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
        let state = crate::PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap();
        let tx0 = TransactionKey { tx_id: TxId(0), system_time: Timestamp(100) };
        let mut buf = crate::live::TransactionBuffer::new(state.value().snapshot(), tx0, Arc::clone(&memory)).unwrap();
        buf.put(TableRef::new("public", "docs"), StructFields::from([("_id".into(), Value::I64(1))]), Interval::from_micros(0, i64::MAX).unwrap()).unwrap();
        state.apply(&buf.stage().unwrap()).unwrap();
        let tx1 = TransactionKey { tx_id: TxId(1), system_time: Timestamp(200) };
        let mut buf = crate::live::TransactionBuffer::new(state.value().snapshot(), tx1, Arc::clone(&memory)).unwrap();
        buf.put(TableRef::new("public", "docs"), StructFields::from([("_id".into(), Value::I64(2))]), Interval::from_micros(0, i64::MAX).unwrap()).unwrap();
        state.apply(&buf.stage().unwrap()).unwrap();

        let snap = state.value().snapshot();
        let cancel = CancellationToken::new();
        assert!(records_transaction(&snap, &pool, &memory, &cancel, tx0).await.unwrap());
        assert!(records_transaction(&snap, &pool, &memory, &cancel, tx1).await.unwrap());
        assert!(!records_transaction(&snap, &pool, &memory, &cancel, TransactionKey { tx_id: TxId(1), system_time: Timestamp(201) }).await.unwrap());
        assert!(!records_transaction(&snap, &pool, &memory, &cancel, TransactionKey { tx_id: TxId(2), system_time: Timestamp(300) }).await.unwrap());
        assert!(!records_transaction(&snap, &pool, &memory, &cancel, TransactionKey { tx_id: TxId(-1), system_time: Timestamp(100) }).await.unwrap());

        let capped = snap.with_system_time_cap(Some(Timestamp(100))).unwrap();
        assert!(records_transaction(&capped, &pool, &memory, &cancel, tx0).await.unwrap());
        assert!(!records_transaction(&capped, &pool, &memory, &cancel, tx1).await.unwrap());
    }
}
