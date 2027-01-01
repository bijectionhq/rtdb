//! Row-visibility scope and per-partition-scan visibility resolution.
//!
//! Row visibility resolves inside `rtdb-query-scan` in one per-partition-scan transient ([`RowVisibility`])
//! over each partition's captured [`Snapshot`] and the statement's explicit [`StatementScope`].

#[path = "visibility_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod visibility_step;

pub(crate) use visibility_step::stored_projection;

use rtdb_columnar::ArrowCell;
use rtdb_domain::liveness::{EXPIRES, expiry_live_at, judged_at};
use rtdb_fold_persisted::{erasure::project_read_op, live::IndexBatch, snapshot::{ShownRows, Snapshot}};
use rtdb_plan::{Scan, TemporalFilter};
use rtdb_schema_vocab::SystemColumn;
use {
    rtdb_storage_encoding::time::{EventHeader, EventOp},
    rtdb_value::{error::{Anomaly, Result}, time::TemporalBounds, timestamp::Timestamp},
    rtdb_storage_encoding::id::TableRef,
    rtdb_domain::scope::{StatementScope, ScopeFilter, RowAccess},
};

/// Current and all-time scans apply the answering head's expiry floor and any later transaction clock.
/// An explicit historical window judges expiry at its last instant.
pub fn expiry_instant(snapshot: &Snapshot, scan: &Scan, bounds: TemporalBounds) -> Option<Timestamp> {
    let current = matches!(scan.system_time, TemporalFilter::Default | TemporalFilter::All);
    let expiry = snapshot.expiry_time().filter(|_| current).map(|time| time.0);
    judged_at(scan.includes_expired, snapshot.may_expire(&scan.table.name.table), last_instant(bounds).0, expiry).map(Timestamp)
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

/// Per-partition-scan visibility transient joining read authority and the
/// lifetime of each row with the instant the scan judges it at.
#[derive(Clone, Debug)]
pub struct RowVisibility {
    visibility: StatementScope,
    live_at: Option<Timestamp>,
    shown: ShownRows,
}

impl RowVisibility {
    /// The visibility by label alone. It shows expired rows and the rows of a dropped table, so no scan reads under it.
    #[cfg(test)]
    pub(crate) fn for_partition(snapshot: &Snapshot, table: &TableRef, visibility: &StatementScope) -> Self {
        Self { visibility: visibility.clone(), live_at: None, shown: ShownRows::ALL }
    }

    /// The visibility every row `scan` yields over `bounds` passes, its lifetime included.
    pub fn for_scan(snapshot: &Snapshot, scan: &Scan, bounds: TemporalBounds, visibility: &StatementScope) -> Self {
        Self {
            live_at: expiry_instant(snapshot, scan, bounds),
            shown: shown_rows(snapshot, scan, bounds),
            visibility: visibility.clone(),
        }
    }

    pub fn is_hidden(&self) -> bool {
        self.visibility.filters_table()
    }

    /// Whether this read is a restricted query under which redacted assertions project to deletes
    /// rather than failing with `ERASED_ASSERTION`, and unreadable rows are filtered away.
    pub fn hides_redacted_assertions(&self) -> bool {
        visibility_step::hide_redactions(
            matches!(self.visibility, StatementScope::Query(_)),
            self.visibility.row_access() == RowAccess::All,
        )
    }

    pub(crate) fn project_operation(&self, op: EventOp) -> EventOp {
        project_read_op(op, self.visibility.row_access())
    }

    /// The columns [`Self::admits_winner`] reads, which must be decoded from put pages.
    pub fn required_columns(&self) -> impl Iterator<Item = &str> {
        visibility_step::read_expiry(self.live_at.map(|at| at.0)).then_some(EXPIRES).into_iter()
    }

    /// Event headers and resolved times do not live in the put struct.
    pub(crate) fn put_column_names<'a>(&'a self, scan: &'a Scan, masks: &'a [&'a str]) -> impl Iterator<Item = &'a str> + 'a {
        let projected = scan.columns.iter().map(|field| field.name.as_str()).filter(|name| {
            let system = if name.starts_with('_') { SystemColumn::from_name(name) } else { None };
            visibility_step::stored_in_put(system)
        });
        let required = self.required_columns()
            .filter(move |name| visibility_step::append_column(masks.contains(name)))
            .chain(masks.iter().copied());
        projected.chain(required.filter(move |name| {
            visibility_step::append_column(scan.columns.iter().any(|field| visibility_step::same_column(&field.name, name)))
        }))
    }

    /// The projected put columns and those needed to check the winner.
    pub fn put_columns(&self, scan: &Scan) -> Vec<String> {
        let mut columns = Vec::with_capacity(scan.columns.len() + self.required_columns().count());
        columns.extend(self.put_column_names(scan, &[]).map(str::to_owned));
        columns
    }

    /// Table-wide admission is sufficient only without a generation boundary or row lifetimes.
    pub(crate) fn admits_every_winner(&self) -> bool {
        visibility_step::all_winners(self.live_at.map(|at| at.0), self.shown.generation(), self.visibility.restricts_table())
    }

    /// Called only on winning versions after bitemporal resolution.
    pub fn admits_winner(&self, batch: &IndexBatch, row: usize) -> Result<bool> {
        self.admits_located_winner(&batch.header(row)?, batch, row)
    }

    /// Use the original stored header, before clipping and masking, when the scan has already read it.
    pub(crate) fn admits_located_winner(&self, raw: &EventHeader, batch: &IndexBatch, row: usize) -> Result<bool> {
        let _recheck = rtdb_buggify::buggify!("query_scan.visibility.recheck_winner", 100_000);
        if !self.shown.admits(raw) { return Ok(false); }
        if !self.visibility.admits_winner()? { return Ok(false); }
        match self.live_at {
            Some(at) => Ok(expiry_live_at(stored_expiry(batch, row)?, at.0)),
            None => Ok(true),
        }
    }
}

fn stored_expiry(batch: &IndexBatch, row: usize) -> Result<Option<i64>> {
    use rtdb_fold_persisted::live::CompactCellRef;
    let micros = if let Some(field) = crate::compact::CompactField::bind(batch, EXPIRES) {
        match field.cell(row)? {
            CompactCellRef::Null => return Ok(None),
            CompactCellRef::Timestamp { value, .. } => Some(value),
            _ => None,
        }
    } else {
        let event = batch.view().borrow_event(row)?;
        let Some((field, array, row)) = event.put_column(EXPIRES) else { return Ok(None) };
        let cell = ArrowCell { field, array, row };
        if !visibility_step::decode_expiry(cell.is_null()?) { return Ok(None); }
        cell.timestamp_micros()
    };
    visibility_step::expiry_value(micros)
        .ok_or_else(|| Anomaly::from_code(crate::errors::EVENT_SCHEMA, "A stored expiry is not a timestamp"))
}

#[cfg(test)]
mod tests {
    use std::ops::ControlFlow;

    use {rtdb_storage_encoding::{id::Iid, time::EventHeader}, rtdb_value::time::Interval};

    use super::*;

    #[test]
    fn expiry_reads_only_the_compact_timestamp() {
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 22);
        let batch = crate::compact::fixture(&memory);
        assert_eq!(stored_expiry(&batch, 0).unwrap(), Some(101));
        assert_eq!(stored_expiry(&batch, 1).unwrap(), None);
        assert_eq!(stored_expiry(&batch, 2).unwrap(), Some(103));
        assert!(stored_expiry(&batch, 3).is_err());
        assert!(batch.resident_view().is_none());
    }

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
            let visibility = RowVisibility { visibility: scope.into(), live_at: None, shown: ShownRows::ALL };
            let mut resolver = crate::point_resolver(bounds, false, None)?.unwrap();
            resolver.resolve(EventHeader { op: visibility.project_operation(header.op), ..header })
        };
        assert_eq!(resolve(ScopeFilter::Database).unwrap_err().code, rtdb_fold_core::errors::ERASED_ASSERTION);
        assert_eq!(resolve(ScopeFilter::Denied)?, ControlFlow::Break(None));
        Ok(())
    }
}
