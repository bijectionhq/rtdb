//! The archive's account of a log's records.

use logkeeper_contract::Lsn;
use uuid::Uuid;

/// The archive accounts for every record of `database`'s own log through a position, in whichever segment it lies.
///
/// It stays good: a pack goes only once nothing needs its frames (Lean `System.DroppedRecord.account_lasts`).
#[must_use]
#[derive(Debug)]
pub struct AccountedHistory { database: Uuid, through: Lsn }

/// The account of `database` through `through`. The ledger's `Archive::accounted_below` calls this once the index holds
/// every pack.
pub fn by_archive(database: Uuid, through: Lsn) -> AccountedHistory { AccountedHistory { database, through } }

impl AccountedHistory {
    pub fn covers(&self, database: Uuid, through: Lsn) -> bool {
        crate::account_step::covers(self.database == database, through.0, self.through.0)
    }
}
