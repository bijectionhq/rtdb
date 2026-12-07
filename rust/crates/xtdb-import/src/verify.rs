//! Passive post-replay full-history verifier comparing replayed source batches against
//! observed RTDB target history.

use std::collections::{BTreeMap, BTreeSet};

use crate::error::HistoryMismatch;
use crate::grouping::{ReplayBatch, ReplayRow, stable_id_key};
use crate::page_reader::SourceRow;

/// Summary produced when full target history matches every replayed source batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerificationReport {
    pub tables_checked: usize,
    pub rows_verified: usize,
    pub system_time_groups: usize,
}

/// Passive comparator checking that observed RTDB target full history matches replayed source rows.
///
/// Any missing, unexpected, or differing row produces a [`HistoryMismatch`]; verification never
/// repairs the target in place.
pub struct HistoryVerifier;

impl HistoryVerifier {
    /// Compares `expected_batches` (the replayed source history) against `observed_target_rows`
    /// (read back from RTDB via `FOR ALL VALID_TIME FOR ALL SYSTEM_TIME`).
    pub fn verify(
        expected_batches: &[ReplayBatch],
        observed_target_rows: &[SourceRow],
    ) -> Result<VerificationReport, Vec<HistoryMismatch>> {
        type Key = (String, i64, String, i64);

        let mut expected_map: BTreeMap<Key, ReplayRow> = BTreeMap::new();
        let mut tables: BTreeSet<String> = BTreeSet::new();

        for batch in expected_batches {
            tables.insert(batch.table.clone());
            for row in &batch.rows {
                let key = (
                    batch.table.clone(),
                    batch.system_time,
                    stable_id_key(&row.id),
                    row.valid_from,
                );
                expected_map.insert(key, row.clone());
            }
        }

        let mut actual_map: BTreeMap<Key, ReplayRow> = BTreeMap::new();
        for row in observed_target_rows {
            if row.valid_to == Some(row.valid_from) {
                continue;
            }
            tables.insert(row.table.clone());
            let key = (
                row.table.clone(),
                row.system_from,
                stable_id_key(&row.id),
                row.valid_from,
            );
            actual_map.insert(key, ReplayRow::from_source(row));
        }

        let mut mismatches = Vec::new();
        let all_keys: BTreeSet<Key> = expected_map
            .keys()
            .chain(actual_map.keys())
            .cloned()
            .collect();

        for key in all_keys {
            let expected = expected_map.get(&key);
            let actual = actual_map.get(&key);
            if expected != actual {
                let id = expected
                    .map(|r| r.id.clone())
                    .or_else(|| actual.map(|r| r.id.clone()))
                    .expect("key came from expected or actual");
                mismatches.push(HistoryMismatch {
                    table: key.0,
                    id,
                    system_time: key.1,
                    expected: expected.cloned(),
                    actual: actual.cloned(),
                });
            }
        }

        if !mismatches.is_empty() {
            return Err(mismatches);
        }

        Ok(VerificationReport {
            tables_checked: tables.len(),
            rows_verified: expected_map.len(),
            system_time_groups: expected_batches.len(),
        })
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::value::Value;

    use super::*;
    use crate::grouping::ReplayGrouping;

    fn make_row(id: i64, sys: i64, vf: i64, name: &str) -> SourceRow {
        let mut columns = BTreeMap::new();
        columns.insert("name".to_owned(), Value::Utf8(name.to_owned()));
        SourceRow {
            table: "users".to_owned(),
            id: Value::I64(id),
            system_from: sys,
            system_to: None,
            valid_from: vf,
            valid_to: None,
            columns,
        }
    }

    #[test]
    fn identical_history_verifies_cleanly() {
        let source = vec![
            make_row(1, 1_000_000, 1_000_000, "Alice"),
            make_row(2, 2_000_000, 2_000_000, "Bob"),
        ];
        let batches = ReplayGrouping::group(source.clone());
        let report = HistoryVerifier::verify(&batches, &source).expect("verification passes");
        assert_eq!(
            report,
            VerificationReport {
                tables_checked: 1,
                rows_verified: 2,
                system_time_groups: 2,
            }
        );
    }

    #[test]
    fn missing_and_mutated_rows_report_typed_mismatches() {
        let source = vec![
            make_row(1, 1_000_000, 1_000_000, "Alice"),
            make_row(2, 2_000_000, 2_000_000, "Bob"),
        ];
        let batches = ReplayGrouping::group(source);
        let observed = vec![
            make_row(1, 1_000_000, 1_000_000, "Alice-corrupted"),
            make_row(3, 3_000_000, 3_000_000, "Unexpected"),
        ];

        let mismatches = HistoryVerifier::verify(&batches, &observed).unwrap_err();
        assert_eq!(mismatches.len(), 3);
        assert_eq!(mismatches[0].id, Value::I64(1));
        assert!(mismatches[0].expected.is_some() && mismatches[0].actual.is_some());
        assert_eq!(mismatches[1].id, Value::I64(2));
        assert!(mismatches[1].expected.is_some() && mismatches[1].actual.is_none());
        assert_eq!(mismatches[2].id, Value::I64(3));
        assert!(mismatches[2].expected.is_none() && mismatches[2].actual.is_some());
    }
}
