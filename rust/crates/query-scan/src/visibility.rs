//! Row-visibility scope and per-partition-scan visibility resolution.
//!
//! Row visibility resolves inside `rtdb-query-scan` in one per-partition-scan transient ([`RowVisibility`])
//! over each partition's captured [`Snapshot`] and the statement's explicit [`ReadVisibility`].

use rtdb_fold_persisted::{live::IndexBatch, snapshot::Snapshot};
use rtdb_value::{error::Result, id::TableRef, labels::ReadVisibility};

/// Per-partition-scan visibility transient joining the declared label column with the reader's authority.
#[derive(Clone, Debug)]
pub struct RowVisibility {
    column: Option<String>,
    visibility: ReadVisibility,
}

impl RowVisibility {
    pub fn for_partition(snapshot: &Snapshot, table: &TableRef, visibility: &ReadVisibility) -> Self {
        Self { column: snapshot.label_column(table).map(str::to_owned), visibility: visibility.clone() }
    }

    pub fn is_hidden(&self) -> bool {
        self.visibility.filters_table(self.column.is_some())
    }

    pub fn requires_inspection(&self) -> bool {
        self.visibility.requires_inspection(self.column.is_some())
    }

    pub(crate) fn discloses_redactions(&self) -> bool {
        !self.visibility.restricts_table(self.column.is_some())
    }

    /// The label column that must be decoded from put pages.
    pub fn label_column(&self) -> Option<&str> {
        self.column.as_deref().filter(|_| self.visibility.needs_label(true))
    }

    /// Called only on winning versions after bitemporal resolution.
    pub fn admits_winner(&self, batch: &IndexBatch, row: usize) -> Result<bool> {
        let label = match self.label_column() {
            Some(column) => batch.view().put_binary_cell(row, column)?,
            None => None,
        };
        Ok(self.visibility.admits_winner(self.column.is_some(), label)?)
    }
}
