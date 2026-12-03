//! The applied batches a change feed reads (bounded-holder-cutover §2.8): each batch's cut from `rtdb$batches`, and the
//! rows it wrote, read from the live index and the files of the head's catalog under a stated byte budget.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_format::data::{StoredEvent, StoredOperation};
use rtdb_index::{
    head::{Cut, HeadState},
    store::{StoreReads, watch::{StoreWatchIndex, store_key}},
    visibility::written_basis,
};
use rtdb_query::ReadKey;
use rtdb_storage::cache::BufferPool;
use rtdb_temporal::time_map;
use rtdb_types::{EntityId, Iid, MemoryBudget, Result, TableRef, Timestamp, Value, rtdb_v1::Basis};
use tokio_util::sync::CancellationToken;

use super::reads;

/// The bytes the rows, batch times and identities of one change read may hold; a read past it refuses `Overloaded`.
pub(crate) const CHANGE_READ_BYTES: u64 = 32 << 20;

/// One applied batch: its cut and the cut before it, both from `rtdb$batches`, and the rows it wrote.
pub(crate) struct AppliedBatch {
    pub cut: Cut,
    pub previous: Cut,
    pub writes: Vec<BatchWrite>,
}

pub(crate) struct BatchWrite {
    pub table: TableRef,
    pub id: EntityId,
    pub event: StoredEvent,
}

impl AppliedBatch {
    pub(crate) fn store_keys(&self) -> impl Iterator<Item = &[u8]> {
        self.writes.iter().filter_map(|write| store_key(&write.table, &write.id))
    }
}

/// The store keys each of `batches` touched, by position.
pub(crate) fn store_touches(batches: &[AppliedBatch]) -> StoreWatchIndex {
    let mut touches = StoreWatchIndex::default();
    for batch in batches {
        touches.record_group(batch.store_keys(), batch.cut.basis.position());
    }
    touches
}

/// The batches of `(after, upper]` that wrote to `tables`, or to any table outside `rtdb` when `tables` is empty,
/// ascending by position.
pub(crate) async fn read(
    head: &HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, tables: &BTreeSet<TableRef>,
    after: u64, upper: u64,
) -> Result<Vec<AppliedBatch>> {
    let current = head.cut();
    let upper = upper.min(current.basis.position());
    if upper <= after {
        return Ok(Vec::new());
    }
    let window = Window {
        after,
        upper,
        from: if after == 0 { Timestamp::MIN } else { reads::batch_time(head, storage, after).await? },
        through: if upper == current.basis.position() { current.system_time } else { reads::batch_time(head, storage, upper).await? },
    };
    let tables = if tables.is_empty() {
        head.snapshot.tables().into_iter().filter(|table| table.schema != time_map::SCHEMA).collect::<Vec<_>>()
    } else {
        tables.iter().cloned().collect()
    };
    let snapshot = super::cut::snapshot(head, current, &super::cut::Reads::Tables(tables.clone())).await?;
    let mut admission = reads::admission(CHANGE_READ_BYTES)?;
    let cancellation = CancellationToken::new();
    let mut placed = Vec::<(u64, TableRef, StoredEvent)>::new();
    let mut unplaced = Vec::<(TableRef, StoredEvent)>::new();
    for table in tables {
        let mut keep = |event: StoredEvent| -> Result<()> {
            match recorded_position(&event) {
                Some(position) if position <= window.after || position > window.upper => return Ok(()),
                None if event.system_from <= window.from || event.system_from > window.through => return Ok(()),
                _ => {}
            }
            admission.charge(event_bytes(&event)?)?;
            match recorded_position(&event) {
                Some(position) => placed.push((position, table.clone(), event)),
                None => unplaced.push((table.clone(), event)),
            }
            Ok(())
        };
        for segment in snapshot.iter_segments(&table) {
            for row in segment.ordered_events()? {
                keep(row.source.event()?)?;
            }
        }
        let Some(entry) = snapshot.table_entry(&table) else { continue };
        for trie in snapshot.trie_entries(&table) {
            rtdb_query::visit_full_trie_events(storage, memory, &cancellation, &entry.slug, trie, |events| {
                for row in 0..events.len() {
                    keep(events.read_event(row)?)?;
                }
                Ok(())
            }).await?;
        }
    }
    // A version that records no position was written by the last batch at or before its system time.
    let mut placements = BTreeMap::<Timestamp, u64>::new();
    for (table, event) in unplaced {
        let position = match placements.get(&event.system_from) {
            Some(&position) => position,
            None => {
                let position = reads::batch_at(head, storage, event.system_from).await?;
                placements.insert(event.system_from, position);
                position
            }
        };
        placed.push((position, table, event));
    }
    let ids = identities(head, storage, &placed).await?;
    let mut by_batch = BTreeMap::<u64, Vec<BatchWrite>>::new();
    for (position, table, event) in placed {
        let Some(id) = ids.get(&(table.clone(), event.iid)).cloned() else { continue };
        by_batch.entry(position).or_default().push(BatchWrite { table, id, event });
    }
    let cuts = batch_cuts(head, storage, by_batch.keys().copied()).await?;
    Ok(by_batch.into_iter().map(|(position, writes)| {
        let (cut, previous) = cuts[&position];
        AppliedBatch { cut, previous, writes }
    }).collect())
}

/// Each position's cut and the cut before it, from one read of `rtdb$batches`.
async fn batch_cuts(
    head: &HeadState, storage: &Arc<BufferPool>, positions: impl Iterator<Item = u64>,
) -> Result<BTreeMap<u64, (Cut, Cut)>> {
    let positions = positions.collect::<Vec<_>>();
    let keys = positions.iter()
        .flat_map(|&position| [position, position.saturating_sub(1)])
        .map(|pos| ReadKey::BatchTime { pos })
        .collect::<BTreeSet<_>>();
    let times = reads::read(head, storage, &keys, head.cut(), CHANGE_READ_BYTES).await?;
    let incarnation = head.cut().basis.incarnation();
    let cut = |position: u64| -> Result<Cut> {
        Ok(Cut { basis: Basis::new(incarnation, position), system_time: times.batch_time(position)?.unwrap_or(Timestamp::MIN) })
    };
    positions.into_iter()
        .map(|position| Ok((position, (cut(position)?, cut(position.saturating_sub(1))?))))
        .collect()
}

/// The `_id` of every entity in `written`: from the version itself, else from the entity's history at the head.
/// An entity no version names, such as one erased whole, has none and is left out.
async fn identities(
    head: &HeadState, storage: &Arc<BufferPool>, written: &[(u64, TableRef, StoredEvent)],
) -> Result<BTreeMap<(TableRef, Iid), EntityId>> {
    let mut ids = BTreeMap::new();
    let mut unnamed = BTreeSet::new();
    for (_, table, event) in written {
        match id_of(event) {
            Some(id) => { ids.insert((table.clone(), event.iid), id); }
            None => { unnamed.insert((table.clone(), event.iid)); }
        }
    }
    unnamed.retain(|entity| !ids.contains_key(entity));
    if unnamed.is_empty() {
        return Ok(ids);
    }
    let keys = unnamed.iter().map(|(table, iid)| ReadKey::Point { table: table.clone(), iid: *iid }).collect();
    let histories = reads::read(head, storage, &keys, head.cut(), CHANGE_READ_BYTES).await?;
    for (table, iid) in unnamed {
        if let Some(id) = histories.point(&table, iid)?.iter().find_map(id_of) {
            ids.insert((table, iid), id);
        }
    }
    Ok(ids)
}

fn id_of(event: &StoredEvent) -> Option<EntityId> {
    let StoredOperation::Put(cells) = &event.operation else { return None };
    cells.get("_id")?.entity_id().ok()
}

/// The batches a version may belong to, in positions and, for a version that records none, in system time.
struct Window {
    after: u64,
    upper: u64,
    from: Timestamp,
    through: Timestamp,
}

fn recorded_position(event: &StoredEvent) -> Option<u64> {
    written_basis(event).map(Basis::position)
        .or_else(|| event.position.and_then(|position| u64::try_from(position.transaction.0).ok()))
}

const EVENT_OVERHEAD: u64 = 128;

fn event_bytes(event: &StoredEvent) -> Result<u64> {
    let document = match &event.operation {
        StoredOperation::Put(cells) => Value::document_retained_bytes(cells)?,
        StoredOperation::Delete | StoredOperation::Erase | StoredOperation::Redacted => 0,
    };
    let key = event.entity_key.as_ref().map_or(0, |key| key.len());
    Ok((document.saturating_add(key) as u64).saturating_add(EVENT_OVERHEAD))
}
