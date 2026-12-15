//! Row-visibility scope and per-partition-scan visibility resolution.
//!
//! Row visibility resolves inside `rtdb-query-scan` in one per-partition-scan transient ([`RowVisibility`])
//! over each partition's captured [`Snapshot`] and the statement's explicit [`ReadVisibility`].

use rtdb_fold_persisted::{erasure::project_read_op, live::IndexBatch, snapshot::Snapshot};
use rtdb_value::{error::Result, id::TableRef, labels::ReadVisibility, time::EventOp};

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

    pub(crate) fn project_operation(&self, op: EventOp) -> EventOp {
        project_read_op(op, self.visibility.row_access(self.column.is_some()))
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

#[cfg(test)]
mod tests {
    use std::ops::ControlFlow;

    use rtdb_value::{id::Iid, labels::{LabelScope, ReaderScope}, time::{EventHeader, Interval, TemporalBounds}, timestamp::Timestamp};

    use super::*;

    #[test]
    fn a_restricted_sql_as_of_resolves_a_redaction_as_an_absent_row() -> Result<()> {
        let bounds = TemporalBounds {
            valid_time: Interval::from_micros(25, 26)?,
            system_time: Interval::from_micros(35, 36)?,
        };
        let header = EventHeader {
            position: None, commit_position: 0, iid: Iid::MIN, system_from: Timestamp(10),
            valid_time: Interval::from_micros(20, 30)?, op: EventOp::Redacted,
        };
        let resolve = |scope: ReaderScope| {
            let visibility = RowVisibility { column: Some("label".into()), visibility: scope.into() };
            let mut resolver = crate::partition::point_resolver(bounds, false, None)?.unwrap();
            resolver.resolve(EventHeader { op: visibility.project_operation(header.op), ..header })
        };
        assert_eq!(resolve(ReaderScope::Unrestricted).unwrap_err().code, rtdb_fold_core::errors::ERASED_ASSERTION);
        assert_eq!(resolve(ReaderScope::scoped(LabelScope::default()))?, ControlFlow::Break(None));
        Ok(())
    }
}
