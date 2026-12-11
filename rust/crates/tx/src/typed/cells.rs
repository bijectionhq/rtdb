//! How a typed row is stored: an ordinary row of its table, whose binary entity id is the row's `_id`, with the cells
//! `_place` (Binary), `_units` (a list of Binary) and `_expires` (a UTC microsecond timestamp, only when set) beside one
//! cell per non-null declared column.
//! A null declared column is no cell.
//! Reading a stored row back is directed by the table's definition, so a `Binary` cell of an `Id` column reads as an id.
//! A version written before the define that added a column reads that column's backfill; every other version reads
//! exactly the cells it was put with, an absent cell as null.
//!
//! Definitions are rows of the registry table [`definitions`], keyed by `schema.name`, whose `def` cell holds the JSON
//! of the [`Defined`] table: its definition and the position of the define that added each column.
//! A declared table name never starts with `_`, so the registry cannot collide with a typed table.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_format::{SystemColumn, event::{StoredEvent, StoredOperation}};
use rtdb_index::derive::{cover, uncovered};
use rtdb_value::{
    coord::Cut as Basis,
    decimal_text::DecimalValue,
    error::{Anomaly, Result},
    id::TableRef,
    list_value::ListValue,
    logical::TimeUnit,
    ordered::StructFields,
    time::Interval,
    timestamp::Timestamp,
    value::Value as Stored,
};

use rtdb_typed::model::{ColumnType, Defined, EXPIRES, F32, F64, MAX_DECIMAL_PRECISION, PLACE, Row, TableDef, TableName, UNITS, ValidTime, Value};

/// The registry of typed table definitions.
pub fn definitions() -> TableRef { TableRef::new("sys", "_tables") }

/// The registry cell holding a definition's JSON.
pub const DEFINITION_CELL: &str = "def";

/// The registry row id of `table`.
pub fn definition_id(table: &TableName) -> Vec<u8> { table.to_string().into_bytes() }

pub fn encode_definition(defined: &Defined) -> Result<Stored> {
    serde_json::to_string(defined).map(Stored::Utf8).map_err(|error| invalid(format!("A typed table definition does not encode: {error}")))
}

pub fn decode_definition(cells: &StructFields<Stored>) -> Result<Defined> {
    match cells.get(DEFINITION_CELL) {
        Some(Stored::Utf8(json)) => serde_json::from_str(json).map_err(|error| invalid(format!("A stored typed table definition does not decode: {error}"))),
        _ => Err(invalid("A typed table registry row has no definition")),
    }
}

fn invalid(message: impl Into<String>) -> Anomaly { Anomaly::from_code(crate::errors::STORED_ROW, message.into()) }

fn timestamp(micros: i64) -> Stored { Stored::Timestamp { value: micros, unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) } }

fn micros(stored: &Stored) -> Option<i64> {
    match stored {
        Stored::Timestamp { value, unit, .. } => unit.rescale_ticks(*value, TimeUnit::Microsecond).ok(),
        _ => None,
    }
}

pub(crate) fn expiry(cells: &StructFields<Stored>) -> Result<Option<i64>> {
    cells.get(EXPIRES).map(|cell| micros(cell).ok_or_else(|| invalid("A stored expiry is not a timestamp"))).transpose()
}

/// The stored cell of a non-null value.
pub fn stored(value: &Value) -> Result<Stored> {
    Ok(match value {
        Value::Null => Stored::Null,
        Value::Bool(value) => Stored::Bool(*value),
        Value::Int64(value) => Stored::I64(*value),
        Value::Float64(value) => Stored::F64(value.0),
        Value::Decimal { scale, unscaled } => Stored::Decimal(DecimalValue::new(
            unscaled.to_be_bytes().to_vec(), i32::from(MAX_DECIMAL_PRECISION), i32::from(*scale), 128,
        )?),
        Value::Utf8(value) => Stored::Utf8(value.clone()),
        Value::Binary(value) | Value::Id(value) => Stored::Binary(value.clone()),
        Value::Timestamp(value) => timestamp(*value),
        Value::Vector(values) => Stored::List(ListValue::try_from_cells(values.iter().map(|value| Ok(Stored::F32(value.0))))?),
        Value::Point { lon, lat } => Stored::Struct(StructFields::from([("lon".to_owned(), Stored::F64(lon.0)), ("lat".to_owned(), Stored::F64(lat.0))])),
        Value::List(values) => Stored::List(ListValue::try_from_cells(values.iter().map(stored))?),
        Value::Struct(fields) => Stored::Struct(fields.iter().filter(|(_, value)| !value.is_null())
            .map(|(name, value)| Ok((name.clone(), stored(value)?))).collect::<Result<_>>()?),
    })
}

/// The value of a stored cell of type `ty`.
pub fn value(ty: &ColumnType, cell: &Stored) -> Result<Value> {
    let mismatch = || invalid(format!("A stored cell does not have its column's type {ty:?}"));
    let float = |cell: &Stored| match cell {
        Stored::F64(value) => Some(*value),
        Stored::F32(value) => Some(f64::from(*value)),
        _ => None,
    };
    Ok(match (ty, cell) {
        (_, Stored::Null | Stored::Undefined) => Value::Null,
        (ColumnType::Bool, Stored::Bool(value)) => Value::Bool(*value),
        (ColumnType::Int64, Stored::I64(value)) => Value::Int64(*value),
        (ColumnType::Float64, cell) => Value::Float64(F64(float(cell).ok_or_else(mismatch)?)),
        (ColumnType::Decimal { .. }, Stored::Decimal(decimal)) if decimal.bit_width == 128 => {
            let scale = u8::try_from(decimal.scale).map_err(|_| mismatch())?;
            let unscaled = i128::from_be_bytes(decimal.unscaled.as_slice().try_into().map_err(|_| mismatch())?);
            let value = Value::Decimal { scale, unscaled };
            if !ty.admits(&value) { return Err(mismatch()); }
            value
        }
        (ColumnType::Utf8, Stored::Utf8(value)) => Value::Utf8(value.clone()),
        (ColumnType::Binary, Stored::Binary(value)) => Value::Binary(value.clone()),
        (ColumnType::Id, Stored::Binary(value)) => Value::Id(value.clone()),
        (ColumnType::Timestamp, cell) => Value::Timestamp(micros(cell).ok_or_else(mismatch)?),
        (ColumnType::Vector { .. }, Stored::List(values) | Stored::FixedSizeList(values)) => Value::Vector(values.iter()
            .map(|value| float(value.as_ref()).map(|float| F32(float as f32)).ok_or_else(mismatch)).collect::<Result<_>>()?),
        (ColumnType::Point, Stored::Struct(fields)) => {
            let coordinate = |name: &str| fields.get(name).and_then(float).map(F64).ok_or_else(mismatch);
            Value::Point { lon: coordinate("lon")?, lat: coordinate("lat")? }
        }
        (ColumnType::List(item), Stored::List(values)) => Value::List(values.iter().map(|value| self::value(item, value.as_ref())).collect::<Result<_>>()?),
        (ColumnType::Struct(fields), Stored::Struct(cells)) => Value::Struct(fields.iter().filter_map(|field| {
            cells.get(&field.name).map(|cell| Ok((field.name.clone(), self::value(&field.ty, cell)?)))
        }).collect::<Result<BTreeMap<_, _>>>()?),
        _ => return Err(mismatch()),
    })
}

/// The cells a typed row is stored with, `_id` excluded: the writer adds it from the entity id.
pub fn cells(row: &Row) -> Result<StructFields<Stored>> {
    let mut cells = StructFields::with_capacity(row.columns.len() + 3);
    cells.insert(PLACE.to_owned(), Stored::Binary(row.place.clone()));
    cells.insert(UNITS.to_owned(), Stored::List(ListValue::try_from_cells(row.units.iter().map(|unit| Ok(Stored::Binary(unit.clone()))))?));
    if let Some(expires) = row.expires {
        cells.insert(EXPIRES.to_owned(), timestamp(expires));
    }
    for (name, value) in &row.columns {
        // The version filled at commit is read back from the written basis, never stored as a column.
        if !value.is_null() && name != rtdb_typed::model::WRITTEN_COLUMN {
            cells.insert(name.clone(), stored(value)?);
        }
    }
    Ok(cells)
}

/// The stored valid time of a row: its own in a table with valid time, every valid time otherwise.
pub fn interval(def: &TableDef, valid: ValidTime) -> Result<Interval> {
    if !def.valid_time {
        return Ok(Interval::ALL);
    }
    Interval::new(Timestamp(valid.from), Timestamp(valid.to.unwrap_or(i64::MAX)))
}

/// The log position of the batch that wrote a stored version, from its written-basis cell.
pub fn written_position(cells: &StructFields<Stored>) -> Option<u64> {
    match cells.get(SystemColumn::WrittenBasis.name())? {
        Stored::Binary(bytes) => Basis::from_bytes(bytes).ok().map(|basis| basis.position()),
        _ => None,
    }
}

/// The typed row a stored version holds, read under `defined`, with its valid time from the stored `valid` interval: a
/// column the version predates reads its backfill, and every other column the version's own cell.
pub fn row(defined: &Defined, key: &[u8], valid: Interval, cells: &StructFields<Stored>) -> Result<Row> {
    let def = &defined.def;
    let (keyed, id) = rtdb_value::place::split_key(key).ok_or_else(|| invalid(format!("A row of {} has no place in its key", def.table)))?;
    let place = match cells.get(PLACE) {
        Some(Stored::Binary(place)) if place.as_slice() == keyed => place.clone(),
        _ => return Err(invalid(format!("A row of {} has no place, or another than its key's", def.table))),
    };
    let units = if def.table.is_held() {
        let (Some(Stored::Binary(hold)), Some(Stored::Binary(image))) =
            (cells.get(rtdb_typed::erase::HOLD_ID), cells.get(rtdb_typed::erase::HELD_IMAGE))
        else {
            return Err(invalid("A held row must carry its hold and canonical image"));
        };
        rtdb_typed::erase::held_erasure_units(hold, image).ok_or_else(|| invalid("A held image has invalid units"))?
    } else { match cells.get(UNITS) {
        Some(Stored::List(units)) => units.iter().map(|unit| match unit.as_ref() {
            Stored::Binary(unit) => Ok(unit.clone()),
            _ => Err(invalid(format!("A row of {} holds a unit that is not binary", def.table))),
        }).collect::<Result<BTreeSet<_>>>()?,
        None => BTreeSet::new(),
        Some(_) => return Err(invalid(format!("A row of {} holds units that are not a list", def.table))),
    }};
    let expires = expiry(cells)?;
    let valid = if def.valid_time {
        ValidTime { from: valid.lower().0, to: (valid.upper() != Timestamp::MAX).then_some(valid.upper().0) }
    } else {
        ValidTime::ALWAYS
    };
    let written = written_position(cells);
    let columns = def.columns.iter().map(|column| -> Result<(String, Value)> {
        let read = match cells.get(&column.name) {
            _ if defined.predates(&column.name, written) => column.backfill.clone().unwrap_or(Value::Null),
            Some(cell) => value(&column.ty, cell)?,
            None => Value::Null,
        };
        Ok((column.name.clone(), read))
    }).filter(|entry| !matches!(entry, Ok((_, Value::Null)))).collect::<Result<_>>()?;
    let mut columns: BTreeMap<String, Value> = columns;
    // SHARD-v2 R60: a table with an index over the version filled at commit reads it as `_written`, from the written basis.
    if def.reads_written() && let Some(written) = written.and_then(|position| i64::try_from(position).ok()) {
        columns.insert(rtdb_typed::model::WRITTEN_COLUMN.to_owned(), Value::Int64(written));
    }
    Ok(Row { id: id.to_vec(), place, units, valid, expires: expires.filter(|_| def.expires), columns })
}

/// The stored typed row encoding's payload-free kept groups (SHARD-v2 R44): the version is read as a typed row under its
/// definition, and only the fields a grouped kept total's admission leaves uncovered reach its group
/// ([`rtdb_typed::index_projection::kept_group`]). What an inherited mask's evidence carries of a grouped total.
pub struct StoredGroups;

impl rtdb_fold_persisted::head::StoredKeptGroups for StoredGroups {
    fn group(
        &self, defined: &Defined, projection: &rtdb_index::projection::Projection, key: &[u8], valid: Interval,
        version: rtdb_index::projection::VersionId, cells: &StructFields<Stored>,
    ) -> Result<Option<rtdb_index::kept_total::KeptGroup>> {
        use rtdb_index::derive::ProjectableImage;
        let image = rtdb_typed::index_projection::Image { row: row(defined, key, valid, cells)?, version };
        rtdb_typed::index_projection::kept_group(defined, projection, &image.project(&[]))
    }
}

/// The versions of one row visible at the head of system time, newest first: each version's valid interval less what
/// newer versions cover, a delete covering without showing, and nothing before the newest erase.
pub fn visible_rows<'e>(defined: &Defined, id: &[u8], events: impl Iterator<Item = &'e StoredEvent>) -> Result<Vec<Row>> {
    Ok(visible_versions(defined, id, events, |_| true)?.into_iter().map(|(_, row)| row).collect())
}

/// Visible slices and the versions that supplied them, omitting puts outside the caller's admission.
pub(crate) fn visible_versions<'e>(
    defined: &Defined, id: &[u8], events: impl Iterator<Item = &'e StoredEvent>,
    admits: impl Fn(&StructFields<Stored>) -> bool,
) -> Result<Vec<(&'e StoredEvent, Row)>> {
    let mut covered = Vec::new();
    let mut rows = Vec::new();
    for event in events {
        let stored = match &event.operation {
            StoredOperation::Put(stored) => Some(stored),
            StoredOperation::Delete | StoredOperation::Redacted => None,
            StoredOperation::Erase => break,
        };
        let (lo, hi) = (event.valid_time.lower().0, event.valid_time.upper().0);
        if let Some(stored) = stored.filter(|stored| admits(stored)) {
            for (from, to) in uncovered(&covered, lo, hi) {
                rows.push((event, row(defined, id, Interval::from_micros(from, to)?, stored)?));
            }
        }
        cover(&mut covered, lo, hi);
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_typed::model::{ColumnDef, FieldType};

    fn def() -> TableDef {
        let column = |name: &str, ty| ColumnDef { name: name.into(), ty, nullable: true, backfill: None };
        TableDef {
            table: TableName::new("app", "t").unwrap(),
            columns: vec![
                column("owner", ColumnType::Id),
                column("at", ColumnType::Timestamp),
                column("where_", ColumnType::Point),
                column("embedding", ColumnType::Vector { dims: 2 }),
                column("tags", ColumnType::List(Box::new(ColumnType::Utf8))),
                column("extra", ColumnType::Struct(vec![FieldType { name: "n".into(), ty: ColumnType::Int64, nullable: true }])),
            ],
            indexes: Vec::new(),
            valid_time: true,
            expires: true,
            place_by: None,
        }
    }

    #[test]
    fn a_stored_row_reads_back_under_its_definition() {
        let row = Row {
            id: b"k".to_vec(), place: b"p".to_vec(), units: BTreeSet::from([b"u".to_vec()]),
            valid: ValidTime { from: 10, to: Some(20) }, expires: Some(99),
            columns: BTreeMap::from([
                ("owner".into(), Value::Id(b"o".to_vec())),
                ("at".into(), Value::Timestamp(5)),
                ("where_".into(), Value::Point { lon: F64(1.5), lat: F64(-2.0) }),
                ("embedding".into(), Value::Vector(vec![F32(0.5), F32(1.0)])),
                ("tags".into(), Value::List(vec![Value::Utf8("a".into())])),
                ("extra".into(), Value::Struct(BTreeMap::from([("n".into(), Value::Int64(3))]))),
            ]),
        };
        let stored = cells(&row).unwrap();
        let valid = interval(&def(), row.valid).unwrap();
        let key = rtdb_value::place::row_key(&row.place, &row.id);
        assert_eq!(self::row(&Defined::fresh(def()), &key, valid, &stored).unwrap(), row);
    }

    /// `def()` with a nullable `count` column backfilled with 7, added by the define at position 5.
    fn backfilled() -> Defined {
        let mut def = def();
        def.columns.push(ColumnDef { name: "count".into(), ty: ColumnType::Int64, nullable: true, backfill: Some(Value::Int64(7)) });
        Defined { def, added: BTreeMap::from([("count".to_owned(), 5)]), staged: Vec::new(), uncovered_fields: Default::default() }
    }

    fn written_at(position: u64, columns: BTreeMap<String, Value>) -> StructFields<Stored> {
        let row = Row {
            id: b"k".to_vec(), place: b"p".to_vec(), units: BTreeSet::new(), valid: ValidTime { from: 10, to: None }, expires: None, columns,
        };
        let mut stored = cells(&row).unwrap();
        stored.insert(SystemColumn::WrittenBasis.name().to_owned(), Stored::Binary(Basis::new([0; 16], position).to_bytes().to_vec()));
        stored
    }

    fn read(defined: &Defined, stored: &StructFields<Stored>) -> BTreeMap<String, Value> {
        let key = rtdb_value::place::row_key(b"p", b"k");
        self::row(defined, &key, interval(&defined.def, ValidTime { from: 10, to: None }).unwrap(), stored).unwrap().columns
    }

    #[test]
    fn a_backfilled_column_put_as_null_reads_null() {
        let stored = written_at(5, BTreeMap::from([("count".to_owned(), Value::Null)]));
        assert_eq!(read(&backfilled(), &stored).get("count"), None);
        let later = written_at(9, BTreeMap::new());
        assert_eq!(read(&backfilled(), &later).get("count"), None);
    }

    #[test]
    fn a_version_written_before_its_columns_define_reads_the_backfill() {
        let stored = written_at(4, BTreeMap::new());
        assert_eq!(read(&backfilled(), &stored).get("count"), Some(&Value::Int64(7)));
    }

    #[test]
    fn a_version_written_after_its_columns_define_reads_what_it_was_put_with() {
        let stored = written_at(6, BTreeMap::from([("count".to_owned(), Value::Int64(3))]));
        assert_eq!(read(&backfilled(), &stored).get("count"), Some(&Value::Int64(3)));
    }

    #[test]
    fn a_defined_table_round_trips_through_the_registry_cell() {
        let defined = backfilled();
        let cells = StructFields::from([(DEFINITION_CELL.to_owned(), encode_definition(&defined).unwrap())]);
        assert_eq!(decode_definition(&cells).unwrap(), defined);
    }

    #[test]
    fn a_table_without_valid_time_stores_every_valid_time() {
        let mut def = def();
        def.valid_time = false;
        assert_eq!(interval(&def, ValidTime::ALWAYS).unwrap(), Interval::ALL);
    }
}
