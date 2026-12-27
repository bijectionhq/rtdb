use crate::{databases::WriterDatabases, maintenance::{succession::{OwedAtBirth, arm_newborn}, due_store::DueStore}};
use rtdb_log::DatabaseLog;
use logkeeper_contract::{Head, Versioned};
use rtdb_history::succession::Succession;
use rtdb_store::register::Pool;
use rtdb_value::{coord::DatabaseId, error::Result};
pub(super) async fn arm(
    registers: &DueStore, databases: &dyn WriterDatabases, log: &DatabaseLog, head: &Versioned<Head>, succession: Succession,
    armed_by: &str,
) -> Result<()> {
    let memory = &databases.opener().settings().memory;
    let parked = matches!(head.value, Head::Sealed { .. });
    if !parked && !matches!(head.value, Head::Open { .. }) { return Ok(()); }
    let reader = databases.reader_database(DatabaseId::from(log.database())).await?;
    reader.load_newest_root().await?;
    let owed = OwedAtBirth {
        expiring_rows: parked && reader.may_hold_expiring_rows().await?,
        index_stages: reader.applied_index_stages(&databases.opener().buffers(), memory).await?,
    };
    let pool = Pool::new(log.db.pool.name.as_str());
    arm_newborn(registers, &pool, log, succession, &owed, armed_by).await
}
