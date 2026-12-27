//! The deadlines of a database born on another's history: its first slot root and the timers that fire them.

#[path = "birth_deadlines_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod birth_deadlines_step;
use birth_deadlines_step as step;

use bytes::Bytes;
use logkeeper_contract::{Head, Versioned};
use rtdb_cell_due::{due_runner::row_deadlines::{OwedAtBirth, arm_newborn}, due_store::DueStore};
use rtdb_fold_persisted::durable_roots::ImportedRoot;
use rtdb_history::succession::Succession;
use rtdb_history::row_deadline::RowDeadlineRoots;
use rtdb_log::{DatabaseLog, deadline::{RowDeadlineHead}, log_error};
use rtdb_row_deadline_store::{ChildBirth, InheritedDeadlines, RowDeadlineIndex};
use rtdb_store::register::{Db, Pool};
use rtdb_value::{coord::DatabaseId, error::Result};

use crate::databases::WriterDatabases;

#[cfg(test)]
mod tests;

/// The first slot root of `child`, born on the `imported` root whose bytes are `root`: every deadline live at the
/// certified cut, under an event of the child's own, and what `inherited` holds of the slots at that cut.
/// `inherited` taken at another version is refused.
pub(super) async fn stage_imported(
    storage: &rtdb_writer::DatabaseOpener, cell: &str, child: Db, imported: &ImportedRoot, root: &Bytes,
    inherited: &InheritedDeadlines,
) -> Result<RowDeadlineRoots> {
    let deadlines = match step::stage(storage.row_deadline_store(), RowDeadlineRoots::default()) {
        Ok(store) => store,
        Err(empty) => return Ok(empty),
    };
    let (inherited, armings) = storage.reader_state(child.0).await?.imported_birth_deadlines(imported, inherited.clone()).await?;
    let birth = ChildBirth { child, root: logkeeper_contract::root_digest(root), at: imported.birth_version() };
    RowDeadlineIndex::new(deadlines, &storage.settings().memory, cell, child)
        .stage_continued_birth(&inherited, armings, birth).await
}

/// Arms every timer of a database born by `succession` that nobody else arms. The head put published what they are for, so a
/// caller that stopped before this repeats the birth, which finds the head and arms here. A writer that opened the database
/// meanwhile armed the row timers itself, but no writer arms the end of an index stage that it did not define.
pub(super) async fn arm(
    registers: &DueStore, databases: &dyn WriterDatabases, log: &DatabaseLog, head: &Versioned<Head>, succession: Succession,
    armed_by: &str,
) -> Result<()> {
    let memory = &databases.opener().settings().memory;
    let parked = matches!(head.value, Head::Sealed { .. });
    let work = step::plan(step::head(parked, matches!(head.value, Head::Open { .. })));
    if !step::needs_reader(work) { return Ok(()); }
    let roots = if step::needs_slots(work) {
        let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(head).await.map_err(log_error)? else { return Ok(()) };
        roots
    } else {
        RowDeadlineRoots::default()
    };
    let reader = databases.reader_database(DatabaseId::from(log.database())).await?;
    reader.load_newest_root().await?;
    let owed = OwedAtBirth {
        roots,
        expiring_rows: parked && reader.may_hold_expiring_rows().await?,
        index_stages: reader.applied_index_stages(&databases.opener().buffers(), memory).await?,
    };
    let pool = Pool::new(log.db.pool.name.as_str());
    arm_newborn(registers, &pool, log, succession, &owed, armed_by, memory).await
}
