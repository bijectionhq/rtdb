use rtdb_tx::external_source::SourceWrite;
use rtdb_value::{error::{Anomaly, Result}, ordered::StructFields, id::TableRef, timestamp::Timestamp, value::Value};
use crate::RowKind;

/// One upstream row change, with what an indexer reads it under: when upstream committed it, or, for a snapshot row,
/// when the snapshot was taken.
#[derive(Clone, Copy, Debug)]
pub struct PgChange<'a> {
    pub table: &'a TableRef,
    pub kind: RowKind,
    pub row: &'a StructFields<Value>,
    pub committed_at: Timestamp,
}

/// Maps one upstream change to the rows it writes. An indexer is a pure function of the change: it holds no transaction,
/// does no I/O, and maps the same change to the same rows every time, so a replayed change writes what it wrote before.
pub trait PgIndexer: Send + Sync {
    fn index(&self, change: &PgChange<'_>) -> Result<Vec<SourceWrite>>;
}

/// Mirrors each upstream row as the row of the same table and `_id`. A put's valid time is its `_valid_from` and
/// `_valid_to` columns where it has them, and otherwise runs from when upstream committed it.
pub struct DirectMirror;

impl PgIndexer for DirectMirror {
    fn index(&self, change: &PgChange<'_>) -> Result<Vec<SourceWrite>> {
        let id = change.row.get("_id").filter(|id| !matches!(id, Value::Null))
            .ok_or_else(|| missing_id(change.table, change.kind))?.entity_id()?;
        let table = change.table.clone();
        Ok(vec![match change.kind {
            RowKind::Put => {
                let mut doc = change.row.clone();
                doc.remove("_id");
                let lower = valid_time(doc.remove("_valid_from"), "_valid_from")?;
                let upper = valid_time(doc.remove("_valid_to"), "_valid_to")?;
                if upper.is_some() && lower.is_none() {
                    return Err(Anomaly::incorrect("xtdb.postgres/invalid-explicit-valid-time", "_valid_to requires _valid_from"));
                }
                SourceWrite::Put { table, id, doc, valid_from: lower.unwrap_or(change.committed_at), valid_to: upper }
            }
            RowKind::Delete => SourceWrite::Delete { table, id, valid_from: change.committed_at, valid_to: None },
        }])
    }
}

fn missing_id(table: &TableRef, kind: RowKind) -> Anomaly {
    let operation = match kind { RowKind::Put => "in row from", RowKind::Delete => "in delete on" };
    Anomaly::incorrect("xtdb.postgres/missing-id", format!("Missing '_id' {operation} {}.{}", table.schema, table.table))
}

fn invalid_valid_time(name: &str) -> Anomaly {
    Anomaly::incorrect("xtdb.postgres/invalid-explicit-valid-time", format!("'{name}' must be a TIMESTAMPTZ column"))
        .with_context("column", name.into())
}

fn valid_time(value: Option<Value>, column: &str) -> Result<Option<Timestamp>> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Timestamp { value, unit, timezone: Some(_) }) => unit.timestamp_micros(value).map(Some),
        _ => Err(invalid_valid_time(column)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::{id::EntityId, logical::TimeUnit};

    fn utc(micros: i64) -> Value { Value::Timestamp { value: micros, unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) } }

    fn change<'a>(table: &'a TableRef, kind: RowKind, row: &'a StructFields<Value>) -> PgChange<'a> {
        PgChange { table, kind, row, committed_at: Timestamp(500) }
    }

    #[test]
    fn a_mirrored_put_carries_its_columns_apart_from_its_id_and_runs_from_the_upstream_commit() {
        let table = TableRef::new("public", "docs");
        let row = StructFields::from([("_id".into(), Value::I64(1)), ("text".into(), Value::Utf8("a".into()))]);
        assert_eq!(DirectMirror.index(&change(&table, RowKind::Put, &row)).unwrap(), vec![SourceWrite::Put {
            table: table.clone(), id: EntityId::Integer(1), doc: StructFields::from([("text".into(), Value::Utf8("a".into()))]),
            valid_from: Timestamp(500), valid_to: None,
        }]);
    }

    #[test]
    fn a_mirrored_put_takes_its_valid_time_from_its_temporal_columns() {
        let table = TableRef::new("public", "docs");
        let row = StructFields::from([("_id".into(), Value::I64(1)), ("_valid_from".into(), utc(10)), ("_valid_to".into(), utc(20))]);
        let written = DirectMirror.index(&change(&table, RowKind::Put, &row)).unwrap();
        let [SourceWrite::Put { doc, valid_from, valid_to, .. }] = written.as_slice() else { panic!("one put: {written:?}") };
        assert_eq!((doc.len(), *valid_from, *valid_to), (0, Timestamp(10), Some(Timestamp(20))));

        let open_lower = StructFields::from([("_id".into(), Value::I64(1)), ("_valid_to".into(), utc(20))]);
        assert_eq!(DirectMirror.index(&change(&table, RowKind::Put, &open_lower)).unwrap_err().code, "xtdb.postgres/invalid-explicit-valid-time");
    }

    #[test]
    fn a_mirrored_put_floors_zoned_source_ticks_to_microseconds() {
        let table = TableRef::new("public", "docs");
        let timestamp = |value| Value::Timestamp {
            value, unit: TimeUnit::Nanosecond, timezone: Some("America/New_York".into()),
        };
        let row = StructFields::from([
            ("_id".into(), Value::I64(1)),
            ("_valid_from".into(), timestamp(-1)),
            ("_valid_to".into(), timestamp(1_999)),
        ]);
        let written = DirectMirror.index(&change(&table, RowKind::Put, &row)).unwrap();
        let [SourceWrite::Put { valid_from, valid_to, .. }] = written.as_slice() else { panic!("one put: {written:?}") };
        assert_eq!((*valid_from, *valid_to), (Timestamp(-1), Some(Timestamp(1))));
    }

    #[test]
    fn a_mirrored_delete_runs_from_the_upstream_commit_and_a_row_without_an_id_is_refused() {
        let table = TableRef::new("public", "docs");
        let row = StructFields::from([("_id".into(), Value::I64(1))]);
        assert_eq!(DirectMirror.index(&change(&table, RowKind::Delete, &row)).unwrap(), vec![SourceWrite::Delete {
            table: table.clone(), id: EntityId::Integer(1), valid_from: Timestamp(500), valid_to: None,
        }]);
        let missing = StructFields::from([("_id".into(), Value::Null)]);
        let error = DirectMirror.index(&change(&table, RowKind::Put, &missing)).unwrap_err();
        assert_eq!(error.code, "xtdb.postgres/missing-id");
        assert_eq!(error.message.as_deref(), Some("Missing '_id' in row from public.docs"));
    }
}
