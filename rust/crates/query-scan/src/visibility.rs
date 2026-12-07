//! Row-visibility scope and per-partition-scan visibility resolution.
//!
//! Row visibility resolves inside `rtdb-query-scan` in one per-partition-scan transient ([`RowVisibility`])
//! over each partition's captured [`Snapshot`] and the statement's explicit [`ReaderScope`].

use rtdb_fold_persisted::{live::IndexBatch, snapshot::Snapshot};
use rtdb_value::{error::Result, id::TableRef, labels::LabelScope, value::Value};

/// The principal's read scope, placed unchanged from auth admission.
///
/// An unrestricted reader is explicit ([`ReaderScope::Unrestricted`]).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum ReaderScope {
    /// Unrestricted full-read scope: every winning row version is visible.
    #[default]
    Unrestricted,
    /// Label-scoped reader: a winning version of a governed table is visible iff its label is in `labels.read`.
    Scoped { labels: LabelScope },
}

impl ReaderScope {
    pub fn unrestricted() -> Self {
        Self::Unrestricted
    }

    pub fn scoped(labels: LabelScope) -> Self {
        Self::Scoped { labels }
    }

    pub fn is_scoped(&self) -> bool {
        matches!(self, Self::Scoped { .. })
    }

    pub fn labels(&self) -> Option<&LabelScope> {
        match self {
            Self::Unrestricted => None,
            Self::Scoped { labels } => Some(labels),
        }
    }

    pub fn admits_bytes(&self, label: Option<&[u8]>) -> bool {
        match self {
            Self::Unrestricted => true,
            Self::Scoped { labels } => label.is_some_and(|bytes| !bytes.is_empty() && labels.read.contains(bytes)),
        }
    }

    pub fn admits_value(&self, value: &Value) -> bool {
        match self {
            Self::Unrestricted => true,
            Self::Scoped { labels } => match value {
                Value::Binary(bytes) | Value::FixedSizeBinary(bytes) if !bytes.is_empty() => labels.read.contains(bytes),
                _ => false,
            },
        }
    }
}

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

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    #[test]
    fn only_a_nonempty_label_in_the_read_scope_is_visible() {
        let scope = ReaderScope::scoped(LabelScope {
            read: BTreeSet::from([vec![1]]),
            write: BTreeSet::new(),
        });
        assert!(scope.admits_value(&Value::Binary(vec![1])));
        assert!(scope.admits_value(&Value::FixedSizeBinary(vec![1])));
        assert!(!scope.admits_value(&Value::Binary(vec![2])));
        assert!(!scope.admits_value(&Value::Binary(vec![])));
        assert!(!scope.admits_value(&Value::Null));
        assert!(ReaderScope::unrestricted().admits_value(&Value::Null));
    }
}
