//! Which stored rows of a table a read shows once the table was dropped.
//!
//! A drop deletes no stored row. A read hides the rows that were written before the drop its definition follows.

use std::{collections::BTreeMap, sync::Arc};

use {rtdb_storage_encoding::id::TableRef, rtdb_value::timestamp::Timestamp};

use crate::history::{DefinitionLine, shown_definition};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod generation_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod shown;
pub use shown::ShownRows;

/// The definitions, as of the cut of one read, of each table that was ever dropped.
#[derive(Clone, Debug)]
pub(crate) struct TableDrops {
    pub(crate) cut: Timestamp,
    pub(crate) tables: Arc<BTreeMap<TableRef, Vec<DefinitionLine>>>,
}

impl ShownRows {
    /// No drop hides a row.
    pub const ALL: Self = Self(None);

    pub(crate) fn at(drops: Option<&TableDrops>, table: &TableRef, instant: Timestamp) -> Self {
        Self(drops.and_then(|drops| Some((shown_definition(drops.tables.get(table)?, instant.0)?, drops.cut))))
    }
}

#[cfg(test)]
mod tests {
    use rtdb_storage_encoding::{id::Iid, position::TxId, time::{EventHeader, EventOp, EventPosition}};
    use rtdb_value::time::Interval;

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
            cut: Timestamp(100), tables: Arc::new([(table.clone(), vec![line(1, 0, false), line(5, 5, true), line(7, 5, false), line(9, 5, false)])].into()),
        };
        let shown = |instant| ShownRows::at(Some(&drops), &table, Timestamp(instant));
        let admits = |instant| [row(Some(3), 30), row(Some(8), 80), row(None, 30), row(None, 101)].map(|row| shown(instant).admits(&row));
        assert_eq!(admits(49), [true; 4], "before the drop");
        assert_eq!(admits(50), [false; 4], "while the table is dropped");
        assert_eq!(admits(100), [false, true, false, true], "the table defined again");
        assert_eq!([49, 50, 100].map(|instant| shown(instant).all_since(5)), [false, true, true]);
        assert!(!shown(100).all_since(6));
        assert_eq!(ShownRows::ALL.generation(), Some(0));
        assert_eq!([49, 50, 100].map(|instant| shown(instant).generation()), [Some(0), None, Some(5)]);
        assert!(ShownRows::at(Some(&drops), &TableRef::new("public", "other"), Timestamp(100)).admits(&row(Some(3), 30)));
    }
}
