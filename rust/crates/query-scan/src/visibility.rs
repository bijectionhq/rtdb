//! Row-visibility scope and per-partition-scan visibility resolution.
//!
//! Row visibility resolves inside `rtdb-query-scan` in one per-partition-scan transient ([`RowVisibility`])
//! over each partition's captured [`Snapshot`] and the statement's explicit [`StatementScope`].

#[path = "visibility_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod visibility_step;

use std::collections::BTreeSet;

use rtdb_columnar::ArrowCell;
use rtdb_domain::liveness::{EXPIRES, expiry_live_at, judged_at};
use rtdb_fold_persisted::{erasure::project_read_op, live::IndexBatch, snapshot::{ShownRows, Snapshot}};
use rtdb_plan::{Scan, TemporalFilter};
use {rtdb_value::{error::{Anomaly, Result}, id::TableRef, time::{EventOp, TemporalBounds}, timestamp::Timestamp}, rtdb_domain::scope::{StatementScope, ScopeFilter, RowAccess}};

/// The instant a scan judges `_expires` at, where `scan` drops expired rows of a table that may hold some: the last
/// one of its system window. That is the cut of a current read, `t` of `FOR SYSTEM_TIME AS OF t`, and the cut again of
/// a read of all system time, since [`crate::basis::bounds_at`] caps every window at the cut.
/// A statement of an open transaction judges both at the transaction's own time instead, as the writer will, whatever
/// time its database last committed at.
pub fn expiry_instant(snapshot: &Snapshot, scan: &Scan, bounds: TemporalBounds) -> Option<Timestamp> {
    let current = matches!(scan.system_time, TemporalFilter::Default | TemporalFilter::All);
    let transaction = snapshot.transaction_time().filter(|_| current).map(|time| time.0);
    judged_at(scan.includes_expired, snapshot.may_expire(&scan.table.name.table), last_instant(bounds).0, transaction).map(Timestamp)
}

/// The last instant of the system window of a scan, whose table definition and lifetimes the scan reads.
fn last_instant(bounds: TemporalBounds) -> Timestamp { bounds.system_time.upper().preceding_or_first() }

/// The rows of the scanned table that `scan` shows over `bounds`. The target of an ERASE is every stored version, those of a
/// dropped table included.
fn shown_rows(snapshot: &Snapshot, scan: &Scan, bounds: TemporalBounds) -> ShownRows {
    if visibility_step::uses_generation(scan.includes_expired) {
        snapshot.shown_rows(&scan.table.name.table, last_instant(bounds))
    } else {
        ShownRows::ALL
    }
}

/// Whether an index of the table that began at version `generation` holds every row that `scan` shows over `bounds`. An index
/// holds no row of an earlier table of the name, which an ERASE and a read of an instant before the drop still reach.
pub fn index_holds_shown_rows(snapshot: &Snapshot, scan: &Scan, bounds: TemporalBounds, generation: u64) -> bool {
    shown_rows(snapshot, scan, bounds).all_since(generation)
}

/// Refuses a scan whose system time shows the rows of an earlier table of the name, where it reads a column that this table
/// stored with another type than the definition of the statement gives. A read at the cut takes the definition of its own
/// time.
pub fn check_dropped_types(snapshot: &Snapshot, scan: &Scan, bounds: TemporalBounds) -> Result<()> {
    let dropped = scan.table.dropped();
    if !visibility_step::check_types(scan.includes_expired, dropped.retyped.len()) { return Ok(()); }
    let shown = snapshot.shown_rows(&scan.table.name.table, last_instant(bounds)).generation();
    let Some(column) = shown.and_then(|generation| dropped.retyped.get(&generation))
        .and_then(|retyped| scan.columns.iter().find(|column| retyped.contains(&column.name)))
    else { return Ok(()) };
    Err(Anomaly::from_code(crate::errors::DROPPED_COLUMN_TYPE, format!(
        "Column {} of {} had another type before the table was dropped at version {}; read the database at a cut before the drop instead",
        column.name, scan.table.name.table, dropped.before,
    )))
}

/// Per-partition-scan visibility transient joining the declared label column with the reader's authority, and the
/// lifetime of each row with the instant the scan judges it at.
#[derive(Clone, Debug)]
pub struct RowVisibility {
    column: Option<String>,
    visibility: StatementScope,
    live_at: Option<Timestamp>,
    shown: ShownRows,
}

impl RowVisibility {
    /// The visibility by label alone. It shows expired rows and the rows of a dropped table, so no scan reads under it.
    #[cfg(test)]
    pub(crate) fn for_partition(snapshot: &Snapshot, table: &TableRef, visibility: &StatementScope) -> Self {
        Self { column: snapshot.label_column(table).map(str::to_owned), visibility: visibility.clone(), live_at: None, shown: ShownRows::ALL }
    }

    /// The visibility every row `scan` yields over `bounds` passes, its lifetime included.
    pub fn for_scan(snapshot: &Snapshot, scan: &Scan, bounds: TemporalBounds, visibility: &StatementScope) -> Self {
        let table = &scan.table.name.table;
        Self {
            live_at: expiry_instant(snapshot, scan, bounds),
            shown: shown_rows(snapshot, scan, bounds),
            column: snapshot.label_column(table).map(str::to_owned),
            visibility: visibility.clone(),
        }
    }

    pub fn is_hidden(&self) -> bool {
        self.visibility.filters_table(self.column.is_some())
    }

    /// Returns `(label_column, allowed_labels)` when this read is a query that filters a governed
    /// table by an explicit label set.
    ///
    /// Returns `None` for ungoverned tables, unrestricted queries, `PublicOnly` (already hidden),
    /// and transaction decisions (which must fail with `ProtectedRowUnreadable` rather than skip
    /// unreadable rows).
    pub fn filter_labels(&self) -> Option<(&str, &BTreeSet<Vec<u8>>)> {
        let labels = match &self.visibility {
            StatementScope::Query(ScopeFilter::Scoped { labels }) => Some(&labels.read),
            StatementScope::Query(ScopeFilter::PublicOnly | ScopeFilter::Unrestricted)
            | StatementScope::Decision(_) => None,
        };
        visibility_step::filter_labels(self.column.as_deref(), labels)
    }

    /// Whether this read is a restricted query under which redacted assertions project to deletes
    /// rather than failing with `ERASED_ASSERTION`, and unreadable rows are filtered away.
    pub fn hides_redacted_assertions(&self) -> bool {
        visibility_step::hide_redactions(
            matches!(self.visibility, StatementScope::Query(_)),
            self.visibility.row_access(self.column.is_some()) == RowAccess::All,
        )
    }

    pub(crate) fn project_operation(&self, op: EventOp) -> EventOp {
        project_read_op(op, self.visibility.row_access(self.column.is_some()))
    }

    fn label_column(&self) -> Option<&str> {
        if visibility_step::read_label(self.column.is_some(), self.visibility.needs_label(true)) {
            self.column.as_deref()
        } else {
            None
        }
    }

    /// The columns [`Self::admits_winner`] reads, which must be decoded from put pages.
    pub fn required_columns(&self) -> impl Iterator<Item = &str> {
        self.label_column().into_iter().chain(visibility_step::read_expiry(self.live_at.map(|at| at.0)).then_some(EXPIRES))
    }

    /// The put columns `scan` decodes: those it yields and those that decide whether it may.
    pub fn put_columns(&self, scan: &Scan) -> Vec<String> {
        let mut columns: Vec<String> = scan.columns.iter().map(|field| field.name.clone()).collect();
        for required in self.required_columns() {
            if visibility_step::append_column(columns.iter().any(|column| visibility_step::same_column(column, required))) { columns.push(required.to_owned()); }
        }
        columns
    }

    /// Called only on winning versions after bitemporal resolution.
    pub fn admits_winner(&self, batch: &IndexBatch, row: usize) -> Result<bool> {
        let _recheck = rtdb_effects::buggify!("query_scan.visibility.recheck_winner", 100_000);
        if !self.shown.admits(&batch.header(row)?) { return Ok(false); }
        let label = match self.label_column() {
            Some(column) => batch.view().put_binary_cell(row, column)?,
            None => None,
        };
        if !self.visibility.admits_winner(self.column.is_some(), label)? { return Ok(false); }
        match self.live_at {
            Some(at) => Ok(expiry_live_at(stored_expiry(batch, row)?, at.0)),
            None => Ok(true),
        }
    }
}

fn stored_expiry(batch: &IndexBatch, row: usize) -> Result<Option<i64>> {
    let event = batch.view().borrow_event(row)?;
    let Some((field, array, row)) = event.put_column(EXPIRES) else { return Ok(None) };
    let cell = ArrowCell { field, array, row };
    if !visibility_step::decode_expiry(cell.is_null()?) { return Ok(None); }
    visibility_step::expiry_value(cell.timestamp_micros())
        .ok_or_else(|| Anomaly::from_code(crate::errors::EVENT_SCHEMA, "A stored expiry is not a timestamp"))
}

#[cfg(test)]
mod tests {
    use std::ops::ControlFlow;

    use {rtdb_value::{id::Iid, time::{EventHeader, Interval}}, rtdb_domain::scope::ScopeGrant};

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
        let resolve = |scope: ScopeFilter| {
            let visibility = RowVisibility { column: Some("label".into()), visibility: scope.into(), live_at: None, shown: ShownRows::ALL };
            let mut resolver = crate::partition::point_resolver(bounds, false, None)?.unwrap();
            resolver.resolve(EventHeader { op: visibility.project_operation(header.op), ..header })
        };
        assert_eq!(resolve(ScopeFilter::Unrestricted).unwrap_err().code, rtdb_fold_core::errors::ERASED_ASSERTION);
        assert_eq!(resolve(ScopeFilter::scoped(ScopeGrant::default()))?, ControlFlow::Break(None));
        Ok(())
    }
}
