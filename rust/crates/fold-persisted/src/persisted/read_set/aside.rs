//! The cells that a read left out of the puts it holds, because no reader decodes them.
//!
//! Each is kept under the row and the version that it belongs to, and versions never change. So a mark says the same of its
//! version in whatever history the set holds it, and says nothing once a history no longer holds the version, or holds it as an
//! erase left it. No step has to move a mark along with a version, or to take it back.

use rtdb_format::batch::EventBatch;
use rtdb_reclaim::row_fate::RowFate;

use super::*;

#[path = "aside_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod aside_step;

/// A version of a row by its place in the order of events: system time, transaction version and ordinal.
type VersionName = (Timestamp, u64, u64);

fn name(header: &EventHeader) -> VersionName {
    aside_step::version_name(header.system_from, header.version().transaction_version().0, header.ordinal())
}

#[derive(Clone, Debug, Default)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct AsideCells(BTreeMap<(TableRef, Iid), BTreeMap<VersionName, BTreeSet<String>>>);

impl AsideCells {
    pub(super) fn note(&mut self, table: &TableRef, iid: Iid, header: &EventHeader, columns: impl IntoIterator<Item = String>) {
        let mut columns = columns.into_iter().peekable();
        if !aside_step::is_marked(columns.peek()) { return; }
        self.0.entry((table.clone(), iid)).or_default().entry(name(header)).or_default().extend(columns);
    }

    pub(super) fn extend(&mut self, other: Self) {
        for (row, versions) in other.0 {
            let held = self.0.entry(row).or_default();
            for (version, columns) in versions { held.entry(version).or_default().extend(columns); }
        }
    }

    /// The columns that `event` lacks. A version without its document lacks none.
    pub(super) fn of(&self, table: &TableRef, event: &StoredEvent) -> Option<&BTreeSet<String>> {
        if self.0.is_empty() { return None; }
        let header = event.header();
        let version = aside_step::may_lack(name(&header), header.op)?;
        self.0.get(&(table.clone(), event.iid))?.get(&version)
    }

    /// The columns that one of `events` lacks.
    pub(super) fn of_all(&self, table: &TableRef, events: &[StoredEvent]) -> BTreeSet<String> {
        events.iter().filter_map(|event| self.of(table, event)).flatten().cloned().collect()
    }

    /// Every column that a version of the row lacked when it was read.
    pub(super) fn columns(&self) -> BTreeSet<String> { self.0.values().flat_map(BTreeMap::values).flatten().cloned().collect() }

    /// `events`, or the refusal of the first of them that lacks a cell, for whoever takes the row as it is stored.
    pub(super) fn whole<'e>(&self, table: &TableRef, events: &'e [StoredEvent]) -> Result<&'e [StoredEvent]> {
        let lacks = events.iter().find_map(|event| aside_step::lacking(event.iid, self.of(table, event)));
        match aside_step::settled::<_, Anomaly>(lacks) {
            RowFate::Taken | RowFate::Hidden => Ok(events),
            RowFate::Refused((iid, columns)) => Err(Anomaly::from_code(rtdb_catalog::errors::INVALID_ROW, format!(
                "The row {iid} of {table} holds cells that cannot be decoded, in {}",
                columns.iter().map(String::as_str).collect::<Vec<_>>().join(", "),
            ))),
            RowFate::Again(error) => Err(error),
        }
    }

    fn project_retry(
        mut event: StoredEvent, mut unread: Vec<String>, columns: Option<&[String]>,
    ) -> (StoredEvent, Vec<String>) {
        unread.retain(|column| aside_step::is_shown(columns.map(|selected| selected.contains(column))));
        if let (Some(selected), StoredOperation::Put(cells)) = (columns, &mut event.operation) {
            let more: Vec<String> = cells.keys().filter(|column| aside_step::is_cut(selected.contains(column))).cloned().collect();
            for column in more { let _ = cells.remove(&column); }
        }
        (event, unread)
    }

    /// The version at `row` of `batch`, of which `read` is what the decoder gave. Cells of `columns`, or without them of any
    /// column, that no reader decodes are left out and noted. Any other damage is refused as it was.
    pub(super) fn read(
        &mut self, table: &TableRef, batch: &EventBatch, row: usize, columns: Option<&[String]>, read: Result<StoredEvent>,
    ) -> Result<StoredEvent> {
        let refusal = match read { Ok(event) => return Ok(event), Err(refusal) => refusal };
        let retry = batch.read_event_set_aside(row).ok().map(|(event, unread)| Self::project_retry(event, unread, columns));
        let (event, unread) = aside_step::set_aside(refusal, retry)?;
        self.note(table, event.iid, &event.header(), unread);
        Ok(event)
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::time::Interval;

    use super::*;
    use crate::persisted::read_set::believed::tests::{ROW, put, version};

    #[test]
    fn a_mark_holds_for_its_version_alone_in_every_history_that_holds_it() {
        let table = TableRef::new("app", "rows");
        let (older, newer) = (version(1, Interval::ALL, put(1)), version(2, Interval::ALL, put(2)));
        let mut aside = AsideCells::default();
        aside.note(&table, ROW, &older.header(), Vec::new());
        assert!(aside.whole(&table, &[older.clone()]).is_ok(), "a row without a damaged cell has no mark");
        let mut later = AsideCells::default();
        later.note(&table, ROW, &older.header(), ["during".to_owned()]);
        aside.extend(later);
        let both = [newer.clone(), older.clone()];
        assert_eq!(aside.whole(&table, &both).unwrap_err().code, rtdb_catalog::errors::INVALID_ROW);
        assert_eq!(aside.of_all(&table, &both), BTreeSet::from(["during".to_owned()]));
        assert!(aside.whole(&table, &[newer]).is_ok(), "the damaged version stands no longer");
        let gone = version(1, Interval::ALL, StoredOperation::DELETE);
        assert!(aside.whole(&table, &[gone]).is_ok(), "an erase took the document of the version");
        assert!(aside.whole(&TableRef::new("app", "other"), &[older]).is_ok());
    }
}
