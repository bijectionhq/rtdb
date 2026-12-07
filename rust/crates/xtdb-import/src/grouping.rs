//! Passive replay grouper turning decoded XTDB [`SourceRow`]s into chronologically ordered
//! [`ReplayBatch`]es for explicit-system-time replay into RTDB.

use std::collections::BTreeMap;

use rtdb_value::value::Value;

use crate::page_reader::SourceRow;

/// One row payload ready to be replayed into RTDB at its batch's explicit `system_time`.
#[derive(Clone, Debug, PartialEq)]
pub struct ReplayRow {
    pub table: String,
    pub id: Value,
    /// Valid-time start in microseconds since Unix epoch.
    pub valid_from: i64,
    /// Optional valid-time end in microseconds since Unix epoch (`None` = unbounded).
    pub valid_to: Option<i64>,
    /// Non-system document columns in deterministic sorted key order.
    pub columns: BTreeMap<String, Value>,
}

impl ReplayRow {
    pub fn from_source(row: &SourceRow) -> Self {
        Self {
            table: row.table.clone(),
            id: row.id.clone(),
            valid_from: row.valid_from,
            valid_to: row.valid_to,
            columns: row.columns.clone(),
        }
    }
}

/// One RTDB write batch targeting `table` at an explicit `system_time`.
#[derive(Clone, Debug, PartialEq)]
pub struct ReplayBatch {
    pub table: String,
    /// Explicit RTDB transaction `system_time` in microseconds since Unix epoch.
    pub system_time: i64,
    pub rows: Vec<ReplayRow>,
}

/// Passive grouper turning decoded source rows into one [`ReplayBatch`] per distinct
/// `(system_time, table)` in chronological order.
///
/// Erasures are not observable over XTDB SQL and are never synthesized or replayed.
/// Zero-width valid-time segments (`valid_to == Some(valid_from)`) carry no live state and are skipped.
pub struct ReplayGrouping;

impl ReplayGrouping {
    /// Groups `rows` into chronologically ordered [`ReplayBatch`]es (one write per distinct
    /// `(system_from, table)`).
    pub fn group(rows: impl IntoIterator<Item = SourceRow>) -> Vec<ReplayBatch> {
        let mut by_key: BTreeMap<(i64, String), Vec<ReplayRow>> = BTreeMap::new();

        for row in rows {
            if row.valid_to == Some(row.valid_from) {
                continue;
            }
            let key = (row.system_from, row.table.clone());
            by_key.entry(key).or_default().push(ReplayRow::from_source(&row));
        }

        by_key
            .into_iter()
            .map(|((system_time, table), mut batch_rows)| {
                batch_rows.sort_by(|a, b| {
                    let a_key = (stable_id_key(&a.id), a.valid_from, a.valid_to);
                    let b_key = (stable_id_key(&b.id), b.valid_from, b.valid_to);
                    a_key.cmp(&b_key)
                });
                ReplayBatch {
                    table,
                    system_time,
                    rows: batch_rows,
                }
            })
            .collect()
    }
}

pub(crate) fn stable_id_key(id: &Value) -> String {
    serde_json::to_string(id).unwrap_or_else(|_| format!("{id:?}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(table: &str, id: i64, sys: i64, vf: i64, vt: Option<i64>, name: &str) -> SourceRow {
        let mut columns = BTreeMap::new();
        columns.insert("name".to_owned(), Value::Utf8(name.to_owned()));
        SourceRow {
            table: table.to_owned(),
            id: Value::I64(id),
            system_from: sys,
            system_to: None,
            valid_from: vf,
            valid_to: vt,
            columns,
        }
    }

    #[test]
    fn groups_by_distinct_system_time_in_chronological_order() {
        let input = vec![
            row("users", 2, 2_000_000, 2_000_000, None, "Bob"),
            row("users", 1, 1_000_000, 1_000_000, None, "Alice"),
            row("users", 3, 2_000_000, 2_000_000, Some(3_000_000), "Carol"),
        ];

        let batches = ReplayGrouping::group(input);
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].system_time, 1_000_000);
        assert_eq!(batches[0].table, "users");
        assert_eq!(batches[0].rows.len(), 1);
        assert_eq!(batches[0].rows[0].id, Value::I64(1));

        assert_eq!(batches[1].system_time, 2_000_000);
        assert_eq!(batches[1].rows.len(), 2);
        assert_eq!(batches[1].rows[0].id, Value::I64(2));
        assert_eq!(batches[1].rows[1].id, Value::I64(3));
    }

    #[test]
    fn skips_zero_width_valid_time_segments() {
        let input = vec![
            row("users", 1, 1_000_000, 1_000_000, Some(1_000_000), "Ghost"),
            row("users", 2, 1_000_000, 1_000_000, None, "Real"),
        ];
        let batches = ReplayGrouping::group(input);
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].rows.len(), 1);
        assert_eq!(batches[0].rows[0].id, Value::I64(2));
    }

    #[test]
    fn separates_tables_at_same_system_time() {
        let input = vec![
            row("orders", 10, 5_000_000, 5_000_000, None, "Order"),
            row("users", 1, 5_000_000, 5_000_000, None, "Alice"),
        ];
        let batches = ReplayGrouping::group(input);
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].table, "orders");
        assert_eq!(batches[1].table, "users");
    }
}
