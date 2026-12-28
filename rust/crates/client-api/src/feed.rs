//! Pages of whole commits.
use rtdb_typed_model::{changes::{ChangeAction, ChangeGroup, LastRestore, Replaced, RowChange}, interest::Selection};
use rtdb_schema::model::TableName;
use rtdb_storage_encoding::coord::Version;

use crate::client_api_step::{commit_cursor, page_start};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Follow {
    pub selection: Selection,
    /// Every commit up to this one is known to the caller, by a read or by an earlier page.
    pub after: Version,
    /// The most commits with changes in one page. Zero asks for as many as the database gives.
    pub limit_commits: u32,
}

/// What follows a cursor.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Feed {
    Page(ChangePage),
    /// The cursor lies in a span that a restore undid. Drop what came after `cap`, and go on from `at`.
    Restored(LastRestore),
    /// No page can tell of everything after the cursor.
    Expired(Rebuild),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ChangePage {
    /// The cursor that the page follows. Pages follow each other without a gap if each begins where the last one ended.
    pub after: Version,
    /// The page covers every version after the cursor up to this one.
    pub through: crate::Cut,
    pub commits: Vec<ChangeGroup<ChangeEvent>>,
}

impl ChangePage {
    /// A replay can advance only the requested cursor, over an ordered prefix of whole commits.
    pub fn follows(&self, database: crate::DatabaseId, follow: &Follow) -> bool {
        let basis = self.through.basis;
        let end = basis.version().0;
        let Some(start) = page_start(basis.database.same(database), follow.after.0, self.after.0, end) else { return false };
        self.commits.iter().try_fold(start, |previous, group| {
            commit_cursor(previous, group.at.0, end, group.events.len())
        }).is_some()
    }
}

/// The caller reads again what it follows, in place of all that it holds, and goes on from the cut of that read.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Rebuild {
    /// The new read is at this version or later. `None` for a cursor that names no version of this database.
    pub at_least: Option<Version>,
    pub last_restore: Option<LastRestore>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ChangeEvent {
    Row {
        change: RowChange,
        /// What a put says of the images it replaced.
        replaced: Replaced,
    },
    /// Every row of the place whose key is in the range is gone. The end is a storage key.
    ErasedRange { table: TableName, place: Vec<u8>, id: Vec<u8>, end: Option<Vec<u8>> },
    /// An erase took rows of the table that the event cannot name. Read again what is followed of the table.
    Unnamed { table: TableName },
}

impl ChangeEvent {
    pub fn of_row(change: RowChange, replaced: Replaced) -> Self {
        match change.action {
            ChangeAction::ErasedAddress => Self::Unnamed { table: change.table },
            _ => Self::Row { change, replaced },
        }
    }
}
