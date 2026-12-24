//! The deadlines of a database born on another's history: its first slot root and the timers that fire them.

use std::sync::Arc;

use bytes::Bytes;
use logkeeper_contract::{Head, Versioned};
use rtdb_budget::memory::MemoryBudget;
use rtdb_cell_due::due_store::DueStore;
use rtdb_fold_persisted::durable_roots::ImportedRoot;
use rtdb_log::{DatabaseLog, deadline::{RowDeadlineHead, RowDeadlineRoots}, log_error};
use rtdb_row_deadlines::{ChildBirth, InheritedDeadlines, RowDeadlineIndex};
use rtdb_store::register::{Db, Pool};
use rtdb_value::error::Result;

#[cfg(test)]
mod tests;

/// The first slot root of `child`, born on the `imported` root whose bytes are `root`: every deadline live at the
/// certified cut, under an event of the child's own, and what `inherited` holds of the slots at that cut.
/// `inherited` taken at another version is refused.
pub(super) async fn stage_imported(
    storage: &rtdb_writer::DatabaseOpener, cell: &str, child: Db, imported: &ImportedRoot, root: &Bytes,
    inherited: &InheritedDeadlines,
) -> Result<RowDeadlineRoots> {
    let Some(deadlines) = storage.row_deadline_store() else { return Ok(RowDeadlineRoots::default()) };
    let armings = storage.reader_state(child.0).await?.imported_birth_deadlines(imported).await?;
    let birth = ChildBirth { child, root: logkeeper_contract::root_digest(root), at: imported.birth_version() };
    RowDeadlineIndex::new(deadlines, &storage.settings().memory, cell, child).with_lineage(&storage.lineage_keys(child.0).await?)
        .stage_continued_birth(inherited, armings, birth).await
}

/// Arms the timers of the deadlines that a born, still parked database holds. The head put published the slots, so a
/// caller that stopped before this repeats the birth, which finds the head and arms here.
pub(super) async fn arm(
    registers: &DueStore, log: &DatabaseLog, head: &Versioned<Head>, armed_by: &str, memory: &Arc<MemoryBudget>,
) -> Result<()> {
    if !matches!(head.value, Head::Cold(_)) { return Ok(()); }
    let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(head).await.map_err(log_error)? else { return Ok(()) };
    if roots.slots.is_none() { return Ok(()); }
    let pool = Pool::new(log.db.pool.name.as_str());
    rtdb_cell_due::due_runner::row_deadlines::arm_fork(registers, &pool, log, roots, armed_by, memory).await
}
