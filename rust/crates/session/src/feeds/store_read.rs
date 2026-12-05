//! Store change pages over the captured Store feed.

use std::sync::Arc;

use rtdb_cell::database_handle::{read_files::DatabaseFiles, store_reads::{read_store_changes, require_store_closure_ready}};
use rtdb_cell::database_handle::read_capture::CapturedHead;
use {rtdb_budget::memory::MemoryBudget, rtdb_value::{error::Result, position::WireBasis as Basis}};

use crate::{feeds::{StoreChangedKeys, StoreChanges}};

/// One page of the store keys changed in `(changes.after, changes.through]`, retained above `floor`.
pub async fn changed_store_keys(
    head: &CapturedHead, storage: &DatabaseFiles, memory: &Arc<MemoryBudget>, changes: &StoreChanges, floor: Basis,
) -> Result<StoreChangedKeys> {
    require_store_closure_ready(head, storage, changes.ranges(), changes.after).await?;
    let through = head.cut().basis;
    let upper = changes.through().position().min(through.position());
    let bound = read_store_changes(head, storage, memory, changes.after, upper).await?;
    let restarted;
    let changes = if bound.restored.is_some() && changes.continues() {
        restarted = changes.restarted();
        &restarted
    } else {
        changes
    };
    let groups = bound.batches.iter().map(|batch| (batch.cut.basis, batch.writes.len(), batch.store_keys()));
    let page = changes.page(floor, through, bound.through, groups)?;
    Ok(StoreChangedKeys { restored: bound.restored, ..page })
}
