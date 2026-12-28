#[cfg(feature = "arrow")]
use std::sync::Arc;

#[cfg(feature = "arrow")]
use arrow_array::RecordBatch;
#[cfg(feature = "arrow")]
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};

use crate::{filter::{Column, Keyset, OrderKey, Predicate}, seek};
use rtdb_schema::model::Value;
#[cfg(feature = "arrow")]
use rtdb_schema::model::{ColumnType, EXPIRES, FieldType, ID, TableDef, UNITS, VALID_FROM, VALID_TO};

#[cfg(test)]
use rtdb_storage_encoding::primary_order::primary_cmp;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod primary_step;

/// Metadata key tagging columns whose Arrow physical type alone does not name their RTDB typed type.
#[cfg(feature = "arrow")]
pub const ARROW_TYPED_KEY: &str = "rtdb.typed";
#[cfg(feature = "arrow")]
pub const ARROW_ORIGIN: &str = "_origin";
#[cfg(feature = "arrow")]
pub const ARROW_ORIGIN_DATABASE: &str = "_origin_database";
#[cfg(feature = "arrow")]
pub const ARROW_SYSTEM_FROM: &str = "_system_from";

/// A zero-copy columnar Arrow row page matching the `rtdb.v1.tables` `Rows.arrow_ipc` wire schema:
/// `_id`, `_key_prefix`, `_units`, `_valid_from`, `_valid_to`, `_expires`, all declared columns of `TableDef`,
/// `_origin`, and `_origin_database`.
#[cfg(feature = "arrow")]
#[derive(Clone, Debug, PartialEq)]
pub struct ColumnarRows {
    pub batch: RecordBatch,
    pub resume: Option<Keyset>,
}

#[cfg(feature = "arrow")]
impl ColumnarRows {
    pub fn num_rows(&self) -> usize {
        self.batch.num_rows()
    }
}

#[cfg(feature = "arrow")]
pub(super) fn arrow_timestamp_type() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")))
}

#[cfg(feature = "arrow")]
pub(super) fn arrow_point_fields() -> Fields {
    Fields::from(vec![
        Field::new("lon", DataType::Float64, false),
        Field::new("lat", DataType::Float64, false),
    ])
}

#[cfg(feature = "arrow")]
fn arrow_complex_type(ty: &ColumnType) -> DataType {
    match ty {
        ColumnType::Vector { dims } => DataType::FixedSizeList(
            Arc::new(Field::new("item", DataType::Float32, false)),
            i32::from(*dims),
        ),
        ColumnType::Point => DataType::Struct(arrow_point_fields()),
        ColumnType::List(element) => DataType::List(Arc::new(arrow_field("item", element, true))),
        ColumnType::Struct(fields) => DataType::Struct(arrow_struct_fields(fields)),
        _ => DataType::Binary,
    }
}

/// The Arrow data type corresponding to a declared RTDB column type on the `rtdb.v1.tables` wire.
#[cfg(feature = "arrow")]
pub fn arrow_data_type(ty: &ColumnType) -> DataType {
    match ty {
        ColumnType::Bool => DataType::Boolean,
        ColumnType::Int64 => DataType::Int64,
        ColumnType::Float64 => DataType::Float64,
        ColumnType::Decimal { precision, scale } => DataType::Decimal128(*precision, *scale as i8),
        ColumnType::Utf8 => DataType::Utf8,
        ColumnType::Binary | ColumnType::Id | ColumnType::Geometry => DataType::Binary,
        ColumnType::Timestamp => arrow_timestamp_type(),
        other => arrow_complex_type(other),
    }
}

#[cfg(feature = "arrow")]
pub(super) fn arrow_struct_fields(fields: &[FieldType]) -> Fields {
    Fields::from(
        fields
            .iter()
            .map(|f| arrow_field(&f.name, &f.ty, f.nullable))
            .collect::<Vec<_>>(),
    )
}

/// The Arrow `Field` (including `rtdb.typed` metadata for `Id`, `Point` and `Geometry`) for one declared column.
#[cfg(feature = "arrow")]
pub fn arrow_field(name: &str, ty: &ColumnType, nullable: bool) -> Field {
    let field = Field::new(name, arrow_data_type(ty), nullable);
    match ty {
        ColumnType::Id => field.with_metadata([(ARROW_TYPED_KEY, "id")]),
        ColumnType::Point => field.with_metadata([(ARROW_TYPED_KEY, "point")]),
        ColumnType::Geometry => field.with_metadata([(ARROW_TYPED_KEY, "geometry")]),
        _ => field,
    }
}

/// Canonical `rtdb.v1.tables` `Answer.Rows.arrow_ipc` schema for `def`.
#[cfg(feature = "arrow")]
pub fn arrow_read_schema(def: &TableDef) -> Arc<Schema> {
    let mut fields = Vec::with_capacity(5 + def.columns.len() + 2);
    fields.push(Field::new(ID, DataType::Binary, false));
    fields.push(Field::new(
        UNITS,
        DataType::List(Arc::new(Field::new("item", DataType::Binary, false))),
        false,
    ));
    fields.push(Field::new(VALID_FROM, arrow_timestamp_type(), true));
    fields.push(Field::new(VALID_TO, arrow_timestamp_type(), true));
    fields.push(Field::new(EXPIRES, arrow_timestamp_type(), true));
    for column in &def.columns {
        fields.push(arrow_field(&column.name, &column.ty, true));
    }
    fields.push(Field::new(ARROW_ORIGIN, DataType::UInt64, false));
    fields.push(Field::new(ARROW_ORIGIN_DATABASE, DataType::FixedSizeBinary(16), true));
    Arc::new(Schema::new(fields))
}

/// Canonical `rtdb.v1.tables` `Answer.Rows.arrow_ipc` schema for `def` with `_system_from` appended
/// when `PrimaryRows.include_system_from` is true.
#[cfg(feature = "arrow")]
pub fn arrow_read_schema_with_system_from(def: &TableDef) -> Arc<Schema> {
    let base = arrow_read_schema(def);
    let mut fields = Vec::with_capacity(base.fields().len() + 1);
    fields.extend(base.fields().iter().map(|f| f.as_ref().clone()));
    fields.push(Field::new(ARROW_SYSTEM_FROM, arrow_timestamp_type(), true));
    Arc::new(Schema::new(fields))
}

/// Parse the two physical page positions before checking the table mode.
pub fn primary_position(cursor: &Keyset) -> Option<(&[u8], Option<i64>)> {
    match cursor.0.as_slice() {
        [Value::Binary(key)] => Some((key, None)),
        [Value::Binary(key), Value::Timestamp(start)] => Some((key, Some(*start))),
        _ => None,
    }
}

pub fn primary_cursor(cursor: &Keyset, temporal: bool) -> Option<(&[u8], Option<i64>)> {
    primary_position(cursor).filter(|(_, start)| primary_step::primary_cursor_matches_mode(start.is_some(), temporal))
}

/// Whether an ordinary row order is the physical order within its one explicit place.
pub fn primary_order(predicate: &Predicate, order: &[OrderKey]) -> bool {
    primary_step::primary_order_eligible(
        predicate.spans_places(),
        predicate.has_membership(),
        order.len(),
        order.iter().all(|key| key.column == Column::Id),
        predicate.row_filter().and_then(seek::sought_posting).is_some(),
    )
}

/// Validates the shared physical cursor against the query's selected places.
pub(crate) fn check_cursor(predicate: &Predicate, after: Option<&Keyset>, temporal: bool) -> std::result::Result<(), String> {
    let Some(after) = after else { return Ok(()) };
    let (key, _) = primary_cursor(after, temporal)
        .ok_or("A primary row cursor holds a binary storage key and, for valid-time tables, a valid start")?;
    if crate::query::binding::row_named(key, rtdb_schema::model::MAX_KEY_BYTES).is_none_or(|(place, _)| !predicate.admits_place(&place)) {
        return Err("The primary row cursor must name a row key in the selected places".into());
    }
    Ok(())
}

#[cfg(test)]
#[test]
fn primary_order_reverses_keys_but_preserves_the_whole_valid_timeline() {
    use std::cmp::Ordering::{Equal, Greater, Less};

    for reverse in [false, true] {
        let outward = if reverse { Less } else { Greater };
        assert_eq!(primary_cmp(reverse, b"ab", i64::MIN, (b"a", Some(i64::MAX))), outward);
        assert_eq!(primary_cmp(reverse, b"a\xff", 0, (b"a\x80", None)), outward);
        assert_eq!(primary_cmp(reverse, b"a", i64::MIN, (b"a", Some(i64::MAX))), Less);
        assert_eq!(primary_cmp(reverse, b"a", 0, (b"a", Some(-1))), Greater);
        assert_eq!(primary_cmp(reverse, b"a", -1, (b"a", Some(-1))), Equal);
        assert_eq!(primary_cmp(reverse, b"a", i64::MAX, (b"a", None)), Equal);
    }
}
