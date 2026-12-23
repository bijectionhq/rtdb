//! An escrowed bound's parent row (`sys.bounds`) keeps the IID its key's place derives. Opening and replay refuse a row
//! whose IID was authored before its table was placed.

use std::{num::NonZeroUsize, sync::Arc};

use rtdb_domain::cell::CellRange;
use rtdb_fold_persisted::head::HeadState;
use rtdb_typed::{bound::{BOUND_PLACE, bounds_table}, model::ID};
use rtdb_value::{
    error::{Anomaly, Result}, id::{Place, TableRef}, time::EventHeader, timestamp::Timestamp, value::Value as Stored,
};

use crate::record_effect::Effect;

/// Narrow read view over a replayed transaction record for placed-bound verification.
pub trait BoundReplayRecord {
    fn effects(&self) -> &[Effect];
    fn row_addresses(&self) -> Option<&rtdb_fold_persisted::sections::RowAddresses>;
}

pub(crate) fn legacy_unplaced_bounds() -> Anomaly {
    Anomaly::from_code(crate::errors::FORMAT_UNSUPPORTED, "The database contains legacy unplaced sys.bounds rows")
        .with_context("reason", "legacy-unplaced-bounds".into())
}

/// How many parent rows one step of the opening check holds.
const OPENING_ROWS: NonZeroUsize = NonZeroUsize::new(1024).unwrap();

/// A durable parent row must already carry its placed IID. Opening never rekeys a legacy checkpoint (R87 §2.7.2).
///
/// Every version of a row has the row's IID, so the check walks the rows in the order of their IIDs and holds one step of
/// them: what an open needs does not grow with the number of bounds or of their versions.
pub async fn check_opening_bounds(
    head: &HeadState, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, memory: &Arc<rtdb_budget::memory::MemoryBudget>,
) -> Result<()> {
    use rtdb_fold_persisted::persisted::seek_iid_window;
    let table = bounds_table().table.table_ref();
    if !head.snapshot().contains_table(&table) { return Ok(()); }
    let head = head.make_resident(std::slice::from_ref(&table)).await?;
    let mut rest = Some(CellRange::ALL);
    while let Some(cells) = rest {
        let mut admission = rtdb_catalog::Admission::read(memory)?;
        let step = seek_iid_window(
            &head, buffers, &table, head.cut(), Timestamp::MIN, cells, OPENING_ROWS, &mut admission,
            |event| {
                let key = super::cells::event_binary(event, ID).ok_or_else(legacy_unplaced_bounds)?;
                check_parent_event(&head, &table, event.header(), Some(key)).map(Some)
            },
            |_| 0,
        ).await?;
        for (_, events) in &step.histories {
            for event in events { check_parent_event(&head, &table, event.header, None)?; }
        }
        rest = step.next.map(|next| CellRange::new(next, None)).transpose()?;
    }
    Ok(())
}

/// `key` is the storage key that a put names. A version without a document is judged by its place alone.
fn check_parent_event(head: &HeadState, table: &TableRef, event: EventHeader, key: Option<&[u8]>) -> Result<()> {
    let expected = key.map(|key| {
        super::placer::row_iid(head.snapshot().lineage_keys(), head.snapshot().placement(table), table, key)
    }).transpose()?;
    let Place::At(prefix) = super::placer::declared_place(head, table, BOUND_PLACE) else {
        return Err(legacy_unplaced_bounds());
    };
    if expected.is_some_and(|iid| iid != event.iid) || event.iid.0[..4] != prefix {
        return Err(legacy_unplaced_bounds());
    }
    Ok(())
}

/// A retained transaction encodes the logical put but records the authored IID in its row addresses (R87 §2.7.2).
pub fn check_replay_bounds(head: &HeadState, tx: &impl BoundReplayRecord) -> Result<()> {
    for effect in tx.effects() {
        let Effect::Put { table, cells, .. } = effect else { continue };
        if !rtdb_typed::bound::is_parent_table(table) { continue; }
        let Some(Stored::Binary(key)) = cells.get(ID) else { return Err(legacy_unplaced_bounds()); };
        let iid = super::placer::row_iid(head.snapshot().lineage_keys(), head.snapshot().placement(table), table, key)?;
        if !tx.row_addresses().is_some_and(|addresses| addresses.has_keyed_iid(table, iid)) {
            return Err(legacy_unplaced_bounds());
        }
    }
    Ok(())
}
