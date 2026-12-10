//! Row-visibility scope and per-partition-scan visibility resolution.
//!
//! Row visibility resolves inside `rtdb-query-scan` in one per-partition-scan transient ([`RowVisibility`])
//! over each partition's captured [`Snapshot`] and the statement's explicit [`ReaderScope`].

use rtdb_fold_persisted::{live::IndexBatch, snapshot::Snapshot};
use rtdb_value::{error::Result, id::TableRef, labels::{LabelScope, ReaderScope}};

/// Per-partition-scan visibility transient joining one partition's declared label column with [`ReaderScope`].
#[derive(Clone, Debug)]
pub struct RowVisibility {
    state: VisibilityState,
}

#[derive(Clone, Debug)]
enum VisibilityState {
    Unrestricted,
    Governed { column: String, labels: LabelScope },
}

impl RowVisibility {
    /// Binds one partition scan's visibility policy from the partition's captured [`Snapshot`] and the statement's [`ReaderScope`].
    pub fn for_partition(snapshot: &Snapshot, table: &TableRef, scope: &ReaderScope) -> Self {
        let state = match (scope, snapshot.label_column(table)) {
            (ReaderScope::Scoped { labels }, Some(column)) => VisibilityState::Governed {
                column: column.to_owned(),
                labels: labels.clone(),
            },
            _ => VisibilityState::Unrestricted,
        };
        Self { state }
    }

    pub fn is_governed(&self) -> bool {
        matches!(self.state, VisibilityState::Governed { .. })
    }

    /// The label column that must be decoded from put pages for this scan, if governed under a scoped reader.
    pub fn label_column(&self) -> Option<&str> {
        match &self.state {
            VisibilityState::Unrestricted => None,
            VisibilityState::Governed { column, .. } => Some(column.as_str()),
        }
    }

    /// Whether a winning bitemporal event row in `batch` at `row` is visible to this reader.
    ///
    /// Called only on winning versions after bitemporal resolution, never falling back to older versions.
    pub fn admits_winner(&self, batch: &IndexBatch, row: usize) -> Result<bool> {
        let VisibilityState::Governed { column, labels } = &self.state else {
            return Ok(true);
        };
        let Some(bytes) = batch.view().put_binary_cell(row, column)? else {
            return Ok(false);
        };
        Ok(!bytes.is_empty() && labels.read.contains(bytes))
    }
}
