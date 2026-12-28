//! What stays counted wrong for good after an erase took a row of which no reader decodes a cell.
//!
//! No cell keeps a row from its erase, and no amount and no group of it is guessed. So a bound stays charged for the row, and a
//! total over expired rows does not carry it. The decision collects them, and the writer tells an operator of them once the record
//! has landed: a record that is withdrawn took nothing. A process that ends between the two tells nobody.

use std::collections::BTreeMap;

use rtdb_typed_model::model::TableName;
use rtdb_storage_encoding::coord::{Cut as Basis, DatabaseId};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod left_counts_step;

/// How an index counts from now on.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) enum Off {
    /// A bound that stays charged for the row.
    Charged,
    /// A total over expired rows without the row.
    Uncounted,
}

/// How many rows each index of a table counts wrong.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct LeftCounts(BTreeMap<(TableName, String, Off), u64>);

impl LeftCounts {
    /// Adds one row of `table`.
    pub(super) fn row(&mut self, table: &TableName, charged: Vec<&str>, uncounted: Vec<&str>) {
        let charged = charged.into_iter().map(|index| (index, Off::Charged));
        for (index, off) in charged.chain(uncounted.into_iter().map(|index| (index, Off::Uncounted))) {
            let rows = self.0.entry((table.clone(), index.to_owned(), off)).or_default();
            *rows = left_counts_step::one_more(*rows);
        }
    }

    pub(super) fn is_empty(&self) -> bool { self.0.is_empty() }

    /// Tells an operator of each index once, for the landed record at `basis`.
    pub fn tell(&self, basis: Basis) {
        for ((table, index, off), rows) in &self.0 {
            let (database, position) = (DatabaseId(basis.database_id()), basis.position());
            match off {
                Off::Charged => tracing::error!(target: "rtdb::incident", database = %database, position, table = %table, bound = %index, rows,
                    "An erase took rows of which no reader decodes the group or the amount. The bound stays charged for them for good and \
                     admits that much less, in a group that nobody can name. Declare the bound anew to count the rows that are left"),
                Off::Uncounted => tracing::error!(target: "rtdb::incident", database = %database, position, table = %table, total = %index, rows,
                    "An erase took expired rows of which no reader decodes a cell. The total does not count them any more, and nothing \
                     brings them back"),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Unrun.
    #[test]
    fn each_index_is_told_once_with_the_number_of_its_rows() {
        let table = TableName::new("app", "seats").unwrap();
        let mut left = LeftCounts::default();
        left.row(&table, Vec::new(), Vec::new());
        assert!(left.is_empty());
        left.row(&table, vec!["charges"], vec!["kept"]);
        left.row(&table, vec!["charges"], Vec::new());
        assert_eq!(left.0.into_iter().map(|((_, index, off), rows)| (index, off, rows)).collect::<Vec<_>>(),
            [("charges".to_owned(), Off::Charged, 2), ("kept".to_owned(), Off::Uncounted, 1)]);
    }
}
