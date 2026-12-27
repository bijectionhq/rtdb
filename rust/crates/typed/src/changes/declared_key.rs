#[path = "declared_key_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod declared_key_step;
use declared_key_step as step;

use bincode::Options;
use rtdb_value::error::{Anomaly, IncorrectKind, Kind, Result};

use crate::model::{ColumnDef, Row, TableDef, TableName, Value};

/// A column bound by a keyed wakeup to the table declaration it reads.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DeclaredWakeupKey {
    table: TableName,
    column: ColumnDef,
}

impl DeclaredWakeupKey {
    pub fn bind(definition: &TableDef, name: &str) -> Result<Self> {
        let (table, column) = step::binding(&definition.table, definition.column(name)).map_err(invalid)?;
        Ok(Self { table: table.clone(), column: column.clone() })
    }

    pub fn table(&self) -> &TableName { &self.table }

    pub fn column(&self) -> &str { &self.column.name }

    /// Validate a put against the ordered predecessor's retained key evidence.
    /// For valid-time rows the caller supplies the key evidence of every predecessor slice, including untouched slices.
    /// Deletes and erases use that same evidence to route changes before any images are removed.
    pub fn guard_put<'a>(&self, previous: impl IntoIterator<Item = &'a Row>, proposed: &Row) -> Result<Vec<u8>> {
        let value = self.value(proposed).map_err(invalid)?;
        for row in previous {
            let prior = self.value(row).map(|previous| previous == value);
            step::predecessor(prior).map_err(|why| match why {
                step::Violation::Changed => self.changed(),
                step::Violation::Invalid(error) => invalid(error),
            })?;
        }
        self.encode(value)
    }

    /// The canonical input to the lineage's declared-column coordinate.
    pub fn encode_row(&self, row: &Row) -> Result<Vec<u8>> {
        self.encode(self.value(row).map_err(invalid)?)
    }

    pub(crate) fn changed(&self) -> Anomaly {
        Anomaly::from_code(Kind::Incorrect(IncorrectKind::KeyColumnChanged).code(), "An enrolled wakeup key column is immutable")
            .with_context("table", self.table.to_string().into())
            .with_context("column", self.column.name.clone().into())
    }

    fn value<'a>(&self, row: &'a Row) -> std::result::Result<&'a Value, step::Invalid> {
        let value = step::cell_or_null(row.columns.get(&self.column.name), &Value::Null);
        let fits = super::changes_step::projected_cell_valid(self.column.nullable, value.is_null(), self.column.ty.holds(value));
        step::validated(value, fits)
    }

    fn encode(&self, value: &Value) -> Result<Vec<u8>> {
        let bytes = bincode::DefaultOptions::new().with_fixint_encoding().with_big_endian().serialize(value);
        step::encoded(bytes).map_err(invalid)
    }
}

fn invalid(why: step::Invalid) -> Anomaly {
    let message = step::message(
        why,
        "The wakeup key is not a declared column",
        "The wakeup key does not fit its declared column",
        "The declared wakeup key could not be encoded",
    );
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), message)
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use super::*;
    use crate::model::{ColumnType, ValidTime};

    #[test]
    fn a_declared_wakeup_key_compares_every_predecessor_slice_before_hashing() {
        let table = TableName::new("app", "jobs").unwrap();
        let definition = TableDef {
            table, columns: vec![ColumnDef { name: "queue".into(), ty: ColumnType::Utf8, nullable: false, backfill: None }],
            indexes: Vec::new(), valid_mode: true.into(), expires: false, place_by: None,
            domain: None,
            rewind_exempt: false,
        };
        let key = DeclaredWakeupKey::bind(&definition, "queue").unwrap();
        let row = |queue: &str, body: &str| Row {
            id: b"one".to_vec(), place: b"input".to_vec(), units: BTreeSet::new(), valid: ValidTime::ALWAYS, expires: None,
            columns: BTreeMap::from([("queue".into(), Value::Utf8(queue.into())), ("body".into(), Value::Utf8(body.into()))]),
        };
        let prior = row("east", "old body");
        let next = row("east", "new body");
        let other_slice = row("west", "old body");
        assert_eq!(key.guard_put([&prior], &next).unwrap(), key.encode_row(&prior).unwrap());
        assert_eq!(key.guard_put([&prior, &other_slice], &next).unwrap_err().kind, Kind::Incorrect(IncorrectKind::KeyColumnChanged));
        assert_ne!(key.guard_put([], &other_slice).unwrap(), key.encode_row(&prior).unwrap());
    }
}
