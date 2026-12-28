//! The port through which a job asks what an erase has covered.

use rtdb_unit_store::unit_store::UnitStore;
use rtdb_storage_encoding::coord::Version;
use {rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_storage_encoding::id::TableRef};
use uuid::Uuid;

/// The erase job's evidence of what it covered, read as stored: the erasure subsystem keeps the progress records
/// that answer, and the jobs that settle a cold manifest ask here.
#[async_trait::async_trait]
pub trait ErasureCoverage: Send + Sync {
    /// The lines a cold manifest of `table` settled through `after` waits on to settle through `through`, the table's
    /// latest erase: each erase of `database`'s ledger at a position in `(after, through]` that names `table` (an erase
    /// whose entry retirement already collected owes no line: only a landed purge receipt retires it), and `through` itself, in increasing
    /// position order. Each carries the keeper-witnessed time the erase job's audit settled the erase with `database`
    /// covered, or `None` while it has not, or while a root of `database` owes the erase a job that no audit judged. The caller
    /// asks after the root it plans over was published. An offload asks the same for files admitted at `after` or later. Refuses a ledger that lacks an entry in that range.
    async fn lines(
        &self, store: &UnitStore, domain: &str, database: Uuid, table: &TableRef, after: Version, through: Version,
    ) -> Result<Vec<(u64, Option<Timestamp>)>>;
}
