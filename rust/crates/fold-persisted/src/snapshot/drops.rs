//! Which stored rows of a table a read shows once the table was dropped.
//!
//! A drop deletes no stored row. A read hides the rows that were written before the drop its definition follows.

use std::collections::BTreeMap;

use rtdb_value::{id::TableRef, time::EventHeader, timestamp::Timestamp};

use crate::history::{DefinitionLine, shown_definition};

/// The definitions, as of the cut of one read, of each table that was ever dropped.
#[derive(Debug)]
pub(crate) struct TableDrops {
    pub(crate) cut: Timestamp,
    pub(crate) tables: BTreeMap<TableRef, Vec<DefinitionLine>>,
}

/// The rows of one table that a read at one instant shows.
#[derive(Clone, Copy, Debug)]
pub struct ShownRows(Option<(DefinitionLine, Timestamp)>);

impl ShownRows {
    /// No drop hides a row.
    pub const ALL: Self = Self(None);

    pub(crate) fn at(drops: Option<&TableDrops>, table: &TableRef, instant: Timestamp) -> Self {
        Self(drops.and_then(|drops| Some((shown_definition(drops.tables.get(table)?, instant.0)?, drops.cut))))
    }

    /// Whether the row of `header` is of the table that the read names. A row without a position is a write of the
    /// reader's own open transaction, which is later than its cut, or it is older than every drop.
    pub fn admits(&self, header: &EventHeader) -> bool {
        let Some((line, cut)) = self.0 else { return true };
        match header.position.and_then(|position| u64::try_from(position.transaction.0).ok()) {
            Some(version) => line.shows(version),
            None => line.shows(if header.system_from > cut { u64::MAX } else { 0 }),
        }
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::{id::Iid, position::TxId, time::{EventOp, EventPosition, Interval}};

    use super::*;

    fn row(version: Option<i64>, system_from: i64) -> EventHeader {
        EventHeader {
            position: version.map(|version| EventPosition { transaction: TxId(version), ordinal: 0 }),
            commit_position: 0, iid: Iid::MIN, system_from: Timestamp(system_from), valid_time: Interval::ALL, op: EventOp::Put,
        }
    }

    #[test]
    fn a_read_shows_the_rows_of_the_definition_at_its_instant() {
        let table = TableRef::new("public", "docs");
        let line = |position, generation, dropped| DefinitionLine { position, set: Some(position as i64 * 10), generation, dropped };
        let drops = TableDrops {
            cut: Timestamp(100), tables: [(table.clone(), vec![line(1, 0, false), line(5, 5, true), line(7, 5, false)])].into(),
        };
        let shown = |instant| ShownRows::at(Some(&drops), &table, Timestamp(instant));
        let admits = |instant| [row(Some(3), 30), row(Some(8), 80), row(None, 30), row(None, 101)].map(|row| shown(instant).admits(&row));
        assert_eq!(admits(49), [true; 4], "before the drop");
        assert_eq!(admits(50), [false; 4], "while the table is dropped");
        assert_eq!(admits(100), [false, true, false, true], "the table defined again");
        assert!(ShownRows::at(Some(&drops), &TableRef::new("public", "other"), Timestamp(100)).admits(&row(Some(3), 30)));
    }
}
