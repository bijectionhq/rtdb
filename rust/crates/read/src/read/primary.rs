#[cfg(feature = "arrow")]
use std::sync::Arc;
#[cfg(feature = "arrow")]
use super::column_layout::{Bytes, Complex, Layout, Primitive, layout};

#[cfg(feature = "arrow")]
use arrow_array::RecordBatch;
#[cfg(feature = "arrow")]
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};

#[cfg(feature = "arrow")]
use crate::filter::Keyset;
#[cfg(feature = "arrow")]
use rtdb_schema::model::{ColumnType, EXPIRES, FieldType, ID, TableDef, UNITS, VALID_FROM, VALID_TO};

#[cfg(test)]
use rtdb_storage_encoding::primary_order::primary_cmp;

pub use crate::query::primary::{primary_cursor, primary_order, primary_position, primary_step};

/// Metadata key tagging columns whose Arrow physical type alone does not name their RTDB typed type.
pub const ARROW_TYPED_KEY: &str = "rtdb.typed";
#[cfg(feature = "arrow")]
pub const ARROW_ORIGIN: &str = "_origin";
#[cfg(feature = "arrow")]
pub const ARROW_ORIGIN_DATABASE: &str = "_origin_database";
#[cfg(feature = "arrow")]
pub const ARROW_SYSTEM_FROM: &str = "_system_from";

/// A columnar Arrow row page matching the `rtdb.v1.tables` `Rows.arrow_ipc` wire schema.
/// The `_id` column carries the complete ordered storage key, including its routing prefix.
/// See [`arrow_read_schema`] and [`arrow_read_schema_with_system_from`] for the field order.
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
fn arrow_complex_type(ty: Complex<'_>) -> DataType {
    match ty {
        Complex::Vector(dims) => DataType::FixedSizeList(
            Arc::new(Field::new("item", DataType::Float32, false)), i32::from(dims),
        ),
        Complex::Point => DataType::Struct(arrow_point_fields()),
        Complex::List(element) => DataType::List(Arc::new(arrow_field("item", element, true))),
        Complex::Struct(fields) => DataType::Struct(arrow_struct_fields(fields)),
    }
}

#[cfg(feature = "arrow")]
fn primitive_type(ty: Primitive) -> DataType {
    match ty {
        Primitive::Bool => DataType::Boolean,
        Primitive::Int64 => DataType::Int64,
        Primitive::Float64 => DataType::Float64,
        Primitive::Timestamp => arrow_timestamp_type(),
    }
}

/// The Arrow data type corresponding to a declared RTDB column type on the `rtdb.v1.tables` wire.
#[cfg(feature = "arrow")]
pub fn arrow_data_type(ty: &ColumnType) -> DataType {
    match layout(ty) {
        Layout::Primitive(kind) => primitive_type(kind),
        Layout::Decimal(precision, scale) => DataType::Decimal128(precision, scale as i8),
        Layout::Bytes(kind) => byte_type(kind),
        Layout::Complex(kind) => arrow_complex_type(kind),
    }
}

#[cfg(feature = "arrow")]
fn byte_type(kind: Bytes) -> DataType {
    match kind {
        Bytes::Text => DataType::Utf8,
        Bytes::Binary | Bytes::Id | Bytes::Geometry => DataType::Binary,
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
