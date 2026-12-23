//! An escrowed bound's parent row (`sys.bounds`) keeps the IID its key's place derives. Opening and replay refuse a row
//! whose IID was authored before its table was placed.

use std::{num::NonZeroUsize, sync::Arc};

use rtdb_domain::cell::CellRange;
use rtdb_fold_persisted::head::HeadState;
use rtdb_typed::{bound::{BOUND_PLACE, bounds_table}, model::ID};
use rtdb_value::{
    error::{Anomaly, Result}, id::Place, timestamp::Timestamp, value::Value as Stored,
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

/// How many rows outside the place one step of the opening check holds.
const OPENING_ROWS: NonZeroUsize = NonZeroUsize::new(1024).unwrap();

/// The cells where no parent row may lie: all but those of the place of `sys.bounds`.
fn cells_outside(place: Place) -> Vec<CellRange> {
    let Some(own) = CellRange::of_place(place) else { return vec![CellRange::ALL]; };
    let below = (own.start > 0).then_some(CellRange { start: 0, end: Some(own.start) });
    let above = own.end.map(|start| CellRange { start, end: None });
    below.into_iter().chain(above).collect()
}

/// A durable parent row must already carry its placed IID. Opening never rekeys a legacy checkpoint (R87 §2.7.2).
///
/// A legacy row carries the IID that it has at `Home`, whose first four bytes are a hash of its key and not the place. So the
/// check looks for rows outside the place only. The catalog records those four bytes of the first and the last IID of every
/// file, so an open reads no file that holds placed bounds alone, however many versions of them it holds.
pub async fn check_opening_bounds(
    head: &HeadState, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, memory: &Arc<rtdb_budget::memory::MemoryBudget>,
) -> Result<()> {
    use rtdb_fold_persisted::persisted::seek_iid_window;
    let table = bounds_table().table.table_ref();
    if !head.snapshot().contains_table(&table) { return Ok(()); }
    let head = head.make_resident(std::slice::from_ref(&table)).await?;
    for outside in cells_outside(super::placer::declared_place(&head, &table, BOUND_PLACE)) {
        let mut rest = Some(outside);
        while let Some(cells) = rest {
            let mut admission = rtdb_catalog::Admission::read(memory)?;
            let step = seek_iid_window(
                &head, buffers, &table, head.cut(), Timestamp::MIN, cells, OPENING_ROWS, &mut admission, |_| Ok(Some(())), |_| 0,
            ).await?;
            if step.histories.iter().any(|(_, versions)| !versions.is_empty()) { return Err(legacy_unplaced_bounds()); }
            rest = step.next.map(|next| CellRange::new(next, outside.end)).transpose()?;
        }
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
