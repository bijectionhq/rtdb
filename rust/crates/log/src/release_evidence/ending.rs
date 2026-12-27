//! The recorded ending of a database's log.

use logkeeper_contract::Lsn;
use uuid::Uuid;

/// The host's stored record that gives up a database's whole history: its disposal, or the release of its declared loss.
/// The host writes either one only after it checked that nothing holds the database.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub struct HistoryGivenUp {
    db: Uuid,
    end: Lsn,
}

/// `end` is the ending that the record of `db` names. The ledger's `collection::ending` calls this on a record it read back
/// from the store.
pub fn recorded(db: Uuid, end: Lsn) -> HistoryGivenUp { HistoryGivenUp { db, end } }

impl HistoryGivenUp {
    /// An ending with no record, for tests of the log itself.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn fixture(db: Uuid, end: Lsn) -> Self { Self { db, end } }

    pub fn db(&self) -> Uuid { self.db }

    pub fn end(&self) -> Lsn { self.end }
}
