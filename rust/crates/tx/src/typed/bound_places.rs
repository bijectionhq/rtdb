//! An escrowed bound's parent row (`sys.bounds`) keeps the IID its key's place derives. Opening and replay refuse a row
//! whose IID was authored before its table was placed.

use std::{collections::BTreeSet, sync::Arc};

use rtdb_fold_persisted::head::HeadState;
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_typed::{bound::{BOUND_PLACE, bounds_table}, model::ID};
use rtdb_value::{error::{Anomaly, Result}, id::{Place, TableRef}, value::Value as Stored};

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

/// A durable parent row must already carry its placed IID. Opening never rekeys a legacy checkpoint (R87 §2.7.2).
pub async fn check_opening_bounds(
    head: &HeadState, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, memory: &Arc<rtdb_budget::memory::MemoryBudget>,
) -> Result<()> {
    use rtdb_catalog::Admission;
    use rtdb_fold_persisted::persisted::{ReadKey, prefetch};
    let table = bounds_table().table.table_ref();
    if !head.snapshot().contains_table(&table) { return Ok(()); }
    let keys = BTreeSet::from([ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() }]);
    let mut admission = Admission::read(memory)?;
    let rows = prefetch(head, buffers, &keys, head.cut(), &mut admission).await?;
    for (_, events) in rows.range(&table, &[], &[])? {
        for event in events {
            check_parent_event(head, &table, event)?;
        }
    }
    Ok(())
}

fn check_parent_event(head: &HeadState, table: &TableRef, event: &StoredEvent) -> Result<()> {
    let expected = match &event.operation {
        StoredOperation::Put(cells) => match cells.get(ID) {
            Some(Stored::Binary(key)) => Some(super::placer::row_iid(head.snapshot().lineage_keys(), head.snapshot().placement(table), table, key)?),
            _ => return Err(legacy_unplaced_bounds()),
        },
        _ => None,
    };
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
