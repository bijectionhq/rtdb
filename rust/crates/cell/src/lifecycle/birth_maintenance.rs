#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod birth_maintenance_w47_step;

use birth_maintenance_w47_step::{BirthHead, probe_expiry, read_root};
use crate::{databases::WriterDatabases, maintenance::{succession::{OwedAtBirth, arm_newborn}, due_store::DueStore}};
use rtdb_log::DatabaseLog;
use logkeeper_proto::{Head, Versioned};
use rtdb_history::succession::Succession;
use rtdb_store::register::Pool;
use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_value::error::Result;

pub(super) async fn arm(
    registers: &DueStore, databases: &dyn WriterDatabases, log: &DatabaseLog, head: &Versioned<Head>, succession: Succession,
    armed_by: &str,
) -> Result<()> {
    let memory = &databases.opener().settings().memory;
    let birth = match &head.value {
        Head::Open { .. } => BirthHead::Open,
        Head::Sealed { .. } => BirthHead::Sealed,
        Head::Ended { .. } => BirthHead::Ended,
    };
    if !read_root(birth) { return Ok(()); }
    let reader = databases.reader_database(DatabaseId::from(log.database())).await?;
    reader.load_newest_root().await?;
    let owed = OwedAtBirth {
        expiring_rows: probe_expiry(birth) && reader.may_hold_expiring_rows().await?,
        index_stages: reader.applied_index_stages(&databases.opener().buffers(), memory).await?,
    };
    let pool = Pool::new(log.db.pool.name.as_str());
    arm_newborn(registers, &pool, log, succession, &owed, armed_by).await
}
