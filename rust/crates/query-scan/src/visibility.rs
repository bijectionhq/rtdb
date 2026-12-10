//! Row-visibility scope and per-partition-scan visibility resolution.
//!
//! Row visibility resolves inside `rtdb-query-scan` in one per-partition-scan transient ([`RowVisibility`])
//! over each partition's captured [`Snapshot`] and the statement's explicit [`ReaderScope`].

use rtdb_fold_persisted::{live::IndexBatch, snapshot::Snapshot};
use rtdb_value::{error::Result, id::TableRef, labels::{ReaderScope, RowAccess}};

/// Per-partition-scan visibility transient joining the declared label column with the reader's authority.
#[derive(Clone, Debug)]
pub struct RowVisibility {
    column: Option<String>,
    scope: ReaderScope,
}

impl RowVisibility {
    pub fn for_partition(snapshot: &Snapshot, table: &TableRef, scope: &ReaderScope) -> Self {
        Self { column: snapshot.label_column(table).map(str::to_owned), scope: scope.clone() }
    }

    fn access(&self) -> RowAccess<'_> {
        self.scope.for_table(self.column.is_some())
    }

    pub fn is_hidden(&self) -> bool {
        self.access() == RowAccess::Hidden
    }

    /// The label column that must be decoded from put pages.
    pub fn label_column(&self) -> Option<&str> {
        match self.access() {
            RowAccess::Labels(_) => self.column.as_deref(),
            RowAccess::All | RowAccess::Hidden => None,
        }
    }

    /// Called only on winning versions after bitemporal resolution.
    pub fn admits_winner(&self, batch: &IndexBatch, row: usize) -> Result<bool> {
        let label = match self.label_column() {
            Some(column) => batch.view().put_binary_cell(row, column)?,
            None => None,
        };
        Ok(self.access().admits(label))
    }
}
