//! Generic Arrow-to-typed-`Value` decoding, schema inference and column validation.
//!
//! Shared by typed read answers, adapter feeds, wire codecs and columnar submit admission.

use std::collections::{BTreeMap, BTreeSet};

#[path = "arrow_value_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod arrow_value_step;
use arrow_value_step::{
    decimal_scale, fixed_span, member_present, plain_component, row_span, vector_dimensions, vector_matches,
};

use arrow_array::{
    Array, ArrowPrimitiveType, BinaryArray, BooleanArray, Decimal128Array, FixedSizeListArray, Float32Array,
    Float64Array, GenericByteArray, Int64Array, ListArray, PrimitiveArray, StringArray, StructArray,
    TimestampMicrosecondArray, types::ByteArrayType,
};
use arrow_schema::{DataType, Field, Fields, TimeUnit};
use rtdb_schema::model::{ColumnRules, ColumnType, F32, F64, FieldType, Value};

use super::column_layout::{Bytes, Complex, Layout, Primitive, layout};
use super::ARROW_TYPED_KEY as TYPED_KEY;

const MISMATCH: &str = "a typed column does not have its declared Arrow type";

/// Any zone names the same instant. A time without one would have to be taken for UTC, which it does not say.
pub const NO_INSTANT: &str = "a typed time needs an instant: send Timestamp(Microsecond, \"UTC\"), not another unit or a timestamp without a time zone";

const UNMAPPED: &str = "a typed column has an Arrow type no typed type maps to";

/// The Arrow array of this type that a column is.
fn typed<T: 'static>(array: &dyn Array) -> Result<&T, &'static str> {
    array.as_any().downcast_ref::<T>().ok_or(MISMATCH)
}

/// The bytes of a row that is no null.
fn bytes_at<T: ByteArrayType<Offset = i32>>(array: &GenericByteArray<T>, row: usize) -> Option<&[u8]> {
    if row >= array.len() || array.is_null(row) {
        return None;
    }
    let span = row_span(array.value_offsets(), row, array.value_data().len())?;
    array.value_data().get(span)
}

/// The value of a row that is no null.
fn cell<T: ArrowPrimitiveType>(array: &PrimitiveArray<T>, index: usize) -> Result<T::Native, &'static str> {
    (index < array.len() && array.is_valid(index))
        .then(|| array.values().get(index).copied())
        .flatten()
        .ok_or(MISMATCH)
}

// A live list has no spelling for a missing element. Inspect only its
// visible slice, since a null parent can mask arbitrary child slots.
fn list_items(list: &ListArray, index: usize) -> Result<arrow_array::ArrayRef, &'static str> {
    if index >= list.len() || list.is_null(index) {
        return Err("missing typed list");
    }
    let items = row_span(list.value_offsets(), index, list.values().len()).ok_or("missing typed list")?;
    let items = list.values().slice(items.start, items.len());
    if items.null_count() != 0 {
        return Err("a typed list contains a null item");
    }
    Ok(items)
}

/// The decimals of a column that declares this precision and scale.
fn decimals(precision: u8, scale: u8, array: &dyn Array) -> Result<&Decimal128Array, &'static str> {
    if array.data_type() != &DataType::Decimal128(precision, scale as i8) {
        return Err(MISMATCH);
    }
    typed::<Decimal128Array>(array)
}

// A null parent masks its children. For a live parent, never interpret
// padding in a null child slot as a physical coordinate or component.
fn vector_items(array: &dyn Array, index: usize, dims: u16) -> Result<&[f32], &'static str> {
    let mismatch = "invalid typed vector";
    let list = array.as_any().downcast_ref::<FixedSizeListArray>().ok_or(mismatch)?;
    if !vector_matches(list.value_length(), dims) {
        return Err(mismatch);
    }
    let items = list.values().as_any().downcast_ref::<Float32Array>().ok_or(mismatch)?;
    let span = fixed_span(index, usize::from(dims), items.len()).ok_or(mismatch)?;
    if (span.start..span.end).any(|i| items.is_null(i)) {
        return Err(mismatch);
    }
    items.values().get(span).ok_or(mismatch)
}

fn point_at(array: &dyn Array, index: usize) -> Result<Value, &'static str> {
    let mismatch = "invalid typed point";
    let point = array.as_any().downcast_ref::<StructArray>().ok_or(mismatch)?;
    let coordinate = |name| {
        let values = point
            .column_by_name(name)
            .and_then(|column| column.as_any().downcast_ref::<Float64Array>())
            .ok_or(mismatch)?;
        cell(values, index).map(F64).map_err(|_| mismatch)
    };
    Ok(Value::Point { lon: coordinate("lon")?, lat: coordinate("lat")? })
}

/// Validates every live value in `array` against `ty`.
pub fn validate_column_array(ty: &ColumnType, array: &dyn Array) -> Result<(), &'static str> {
    if !arrow_value_step::has_live_rows(array.len(), array.null_count()) { return Ok(()); }
    validate_layout(ty, array, None)
}

/// A member under a nullable parent is checked at a single live position.
fn validate_layout(ty: &ColumnType, array: &dyn Array, row: Option<usize>) -> Result<(), &'static str> {
    match layout(ty) {
        Layout::Primitive(kind) => validate_plain(kind, array),
        Layout::Bytes(kind) => validate_bytes(kind, array, row),
        Layout::Decimal(precision, scale) => validate_decimal_rows(ty, precision, scale, array, row),
        Layout::Complex(kind) => validate_nested(ty, kind, array, row),
    }
}

fn validate_decimal_rows(
    ty: &ColumnType, precision: u8, scale: u8, array: &dyn Array, row: Option<usize>,
) -> Result<(), &'static str> {
    let values = decimals(precision, scale, array)?;
    match row {
        Some(i) => decimal_at(ty, scale, values, i).map(drop),
        None => validate_decimals(ty, scale, values),
    }
}

fn validate_bytes(kind: Bytes, array: &dyn Array, row: Option<usize>) -> Result<(), &'static str> {
    match kind {
        Bytes::Text => typed::<StringArray>(array).map(|_| ()),
        Bytes::Binary | Bytes::Id => typed::<BinaryArray>(array).map(|_| ()),
        Bytes::Geometry => typed::<BinaryArray>(array).and_then(|values| validate_geometry_rows(values, row)),
    }
}

fn validate_geometry_rows(values: &BinaryArray, row: Option<usize>) -> Result<(), &'static str> {
    match row {
        Some(i) => validate_geometry_at(values, i),
        None => validate_geometries(values),
    }
}

fn validate_nested(
    ty: &ColumnType, kind: Complex<'_>, array: &dyn Array, row: Option<usize>,
) -> Result<(), &'static str> {
    match (kind, row) {
        (Complex::List(element), None) => typed::<ListArray>(array).and_then(|list| validate_lists(element, list)),
        (Complex::Struct(fields), None) => typed::<StructArray>(array).and_then(|a| validate_members(fields, a)),
        (Complex::Vector(_) | Complex::Point, None) => {
            (0..array.len()).try_for_each(|index| validate_element_at(ty, array, index))
        }
        (kind, Some(i)) => validate_live_element(kind, array, i),
    }
}

fn validate_plain(kind: Primitive, array: &dyn Array) -> Result<(), &'static str> {
    match kind {
        Primitive::Bool => typed::<BooleanArray>(array).map(|_| ()),
        Primitive::Int64 => typed::<Int64Array>(array).map(|_| ()),
        Primitive::Float64 => typed::<Float64Array>(array).map(|_| ()),
        Primitive::Timestamp => typed::<TimestampMicrosecondArray>(array).map(|_| ()),
    }
}

fn validate_decimals(ty: &ColumnType, scale: u8, array: &Decimal128Array) -> Result<(), &'static str> {
    let fits = |at| {
        array.is_null(at)
            || array.values().get(at).is_some_and(|&unscaled| ty.admits(&Value::Decimal { unscaled, scale }))
    };
    (0..array.len()).all(fits).then_some(()).ok_or(MISMATCH)
}

fn validate_geometries(array: &BinaryArray) -> Result<(), &'static str> {
    let canonical = |at| {
        array.is_null(at) || bytes_at(array, at).is_some_and(rtdb_schema::model::canonical_geometry)
    };
    (0..array.len()).all(canonical).then_some(()).ok_or(MISMATCH)
}

fn validate_lists(element: &ColumnType, list: &ListArray) -> Result<(), &'static str> {
    for i in 0..list.len() {
        if !list.is_null(i) {
            validate_column_array(element, list_items(list, i)?.as_ref())?;
        }
    }
    Ok(())
}

fn validate_members(fields: &[FieldType], members: &StructArray) -> Result<(), &'static str> {
    for field_type in fields {
        let col: &dyn Array = members.column_by_name(&field_type.name).ok_or(MISMATCH)?.as_ref();
        if arrow_value_step::whole_member(members.null_count(), field_type.nullable, col.null_count()).ok_or(MISMATCH)? {
            validate_column_array(&field_type.ty, col)?;
        } else {
            // Only validate positions where the enclosing struct is non-null.
            (0..members.len())
                .filter(|&i| !members.is_null(i))
                .try_for_each(|i| validate_member_at(field_type, col, i))?;
        }
    }
    Ok(())
}

/// Checks a member of the struct at `index`, which is there.
fn validate_member_at(member: &FieldType, column: &dyn Array, index: usize) -> Result<(), &'static str> {
    if member_present(member.nullable, column.is_null(index)).ok_or(MISMATCH)? {
        validate_layout(&member.ty, column, Some(index))?;
    }
    Ok(())
}

fn validate_element_at(ty: &ColumnType, array: &dyn Array, index: usize) -> Result<(), &'static str> {
    if array.is_null(index) {
        return Ok(());
    }
    validate_layout(ty, array, Some(index))
}

fn validate_live_element(kind: Complex<'_>, array: &dyn Array, index: usize) -> Result<(), &'static str> {
    match kind {
        Complex::Vector(dims) => vector_items(array, index, dims).map(|_| ()),
        Complex::Point => point_at(array, index).map(drop),
        Complex::List(element) => validate_list_at(element, array, index),
        Complex::Struct(fields) => validate_struct_at(fields, array, index),
    }
}

fn validate_list_at(element: &ColumnType, array: &dyn Array, index: usize) -> Result<(), &'static str> {
    validate_column_array(element, list_items(typed::<ListArray>(array)?, index)?.as_ref())
}

fn validate_struct_at(fields: &[FieldType], array: &dyn Array, index: usize) -> Result<(), &'static str> {
    let members = typed::<StructArray>(array)?;
    fields.iter().try_for_each(|member| {
        validate_member_at(member, members.column_by_name(&member.name).ok_or(MISMATCH)?.as_ref(), index)
    })
}

fn validate_geometry_at(array: &BinaryArray, index: usize) -> Result<(), &'static str> {
    if !rtdb_schema::model::canonical_geometry(bytes_at(array, index).ok_or(MISMATCH)?) {
        return Err(MISMATCH);
    }
    Ok(())
}

/// The decimal of a row that is no null, if its type admits it.
fn decimal_at(ty: &ColumnType, scale: u8, array: &Decimal128Array, index: usize) -> Result<Value, &'static str> {
    let value = Value::Decimal { scale, unscaled: cell(array, index)? };
    if !ty.admits(&value) {
        return Err(MISMATCH);
    }
    Ok(value)
}

/// Decodes one Arrow value at `index` according to `ty`.
/// An answer is decoded here as well as a write, so a geometry is taken as its bytes. A write admits its values itself.
pub fn arrow_value_at(ty: &ColumnType, array: &dyn Array, index: usize) -> Result<Value, &'static str> {
    if index >= array.len() {
        return Err(MISMATCH);
    }
    if array.is_null(index) {
        return Ok(Value::Null);
    }
    live_value_at(ty, array, index)
}

fn live_value_at(ty: &ColumnType, array: &dyn Array, index: usize) -> Result<Value, &'static str> {
    match layout(ty) {
        Layout::Primitive(kind) => scalar_at(kind, array, index),
        Layout::Bytes(kind) => binary_at(kind, array, index),
        Layout::Decimal(precision, scale) => decimals(precision, scale, array)
            .and_then(|values| decimal_at(ty, scale, values, index)),
        Layout::Complex(kind) => nested_at(kind, array, index),
    }
}

fn nested_at(kind: Complex<'_>, array: &dyn Array, index: usize) -> Result<Value, &'static str> {
    match kind {
        Complex::Vector(dims) => vector_items(array, index, dims)
            .map(|items| Value::Vector(items.iter().copied().map(F32).collect())),
        Complex::Point => point_at(array, index),
        Complex::List(element) => typed::<ListArray>(array).and_then(|list| list_at(element, list, index)),
        Complex::Struct(fields) => typed::<StructArray>(array).and_then(|members| struct_at(fields, members, index)),
    }
}

fn scalar_at(kind: Primitive, array: &dyn Array, index: usize) -> Result<Value, &'static str> {
    match kind {
        Primitive::Bool => typed::<BooleanArray>(array).map(|a| Value::Bool(a.value(index))),
        Primitive::Int64 => typed::<Int64Array>(array).and_then(|a| cell(a, index)).map(Value::Int64),
        Primitive::Float64 => typed::<Float64Array>(array).and_then(|a| cell(a, index)).map(|v| Value::Float64(F64(v))),
        Primitive::Timestamp => typed::<TimestampMicrosecondArray>(array).and_then(|a| cell(a, index)).map(Value::Timestamp),
    }
}

fn binary_at(kind: Bytes, array: &dyn Array, index: usize) -> Result<Value, &'static str> {
    let bytes = || typed::<BinaryArray>(array).and_then(|a| bytes_at(a, index).ok_or(MISMATCH)).map(<[u8]>::to_vec);
    match kind {
        Bytes::Text => typed::<StringArray>(array).map(|a| Value::Utf8(a.value(index).to_owned())),
        Bytes::Binary => bytes().map(Value::Binary),
        Bytes::Geometry => bytes().map(Value::Geometry),
        Bytes::Id => bytes().map(Value::Id),
    }
}

fn list_at(element: &ColumnType, list: &ListArray, index: usize) -> Result<Value, &'static str> {
    let items = list_items(list, index)?;
    (0..items.len())
        .map(|item| arrow_value_at(element, items.as_ref(), item))
        .collect::<Result<_, _>>()
        .map(Value::List)
}

fn struct_at(fields: &[FieldType], members: &StructArray, index: usize) -> Result<Value, &'static str> {
    let mut values = BTreeMap::new();
    for field_type in fields {
        let column = members.column_by_name(&field_type.name).ok_or(MISMATCH)?;
        let value = arrow_value_at(&field_type.ty, column.as_ref(), index)?;
        if member_present(field_type.nullable, value.is_null()).ok_or(MISMATCH)? {
            values.insert(field_type.name.clone(), value);
        }
    }
    Ok(Value::Struct(values))
}

/// Maps an Arrow [`Field`] to its RTDB [`ColumnType`].
pub fn column_type_from_field(field: &Field) -> Result<ColumnType, &'static str> {
    let ty = infer_type(field)?;
    ty.valid().then_some(ty).ok_or("invalid typed Arrow declaration")
}

fn infer_type(field: &Field) -> Result<ColumnType, &'static str> {
    let marked = field.metadata().get(TYPED_KEY).map(String::as_str);
    match (field.data_type(), marked) {
        (DataType::Binary, marked) => binary_type(marked),
        (DataType::Struct(fields), marked) => struct_type(fields, marked),
        (other, None) => unmarked_type(other),
        (_, Some(_)) => Err(UNMAPPED),
    }
}

fn unmarked_type(arrow: &DataType) -> Result<ColumnType, &'static str> {
    match arrow {
        DataType::Decimal128(precision, scale) => decimal_type(*precision, *scale),
        DataType::FixedSizeList(item, width) => vector_type(item, *width),
        DataType::List(item) => infer_type(item).map(|child| ColumnType::List(Box::new(child))),
        other => plain_type(other),
    }
}

fn plain_type(arrow: &DataType) -> Result<ColumnType, &'static str> {
    match arrow {
        DataType::Boolean => Ok(ColumnType::Bool),
        DataType::Int64 => Ok(ColumnType::Int64),
        DataType::Float64 => Ok(ColumnType::Float64),
        other => text_or_time(other),
    }
}

fn text_or_time(arrow: &DataType) -> Result<ColumnType, &'static str> {
    match arrow {
        DataType::Utf8 => Ok(ColumnType::Utf8),
        DataType::Timestamp(unit, zone) => arrow_value_step::instant_type(*unit == TimeUnit::Microsecond, zone.is_some())
            .then_some(ColumnType::Timestamp).ok_or(NO_INSTANT),
        _ => Err(UNMAPPED),
    }
}

fn binary_type(marked: Option<&str>) -> Result<ColumnType, &'static str> {
    match marked {
        Some("id") => Ok(ColumnType::Id),
        Some("geometry") => Ok(ColumnType::Geometry),
        None => Ok(ColumnType::Binary),
        Some(_) => Err(UNMAPPED),
    }
}

fn decimal_type(precision: u8, scale: i8) -> Result<ColumnType, &'static str> {
    let scale = decimal_scale(scale).ok_or("a decimal scale cannot be negative")?;
    ColumnType::decimal(u32::from(precision), scale)
        .ok_or("a decimal column requires 1 to 38 digits and scale at most precision")
}

fn vector_type(item: &Field, width: i32) -> Result<ColumnType, &'static str> {
    if !plain_component(*item.data_type() == DataType::Float32, item.metadata().contains_key(TYPED_KEY)) {
        return Err(UNMAPPED);
    }
    let dims = vector_dimensions(width).ok_or("a vector column is too wide")?;
    Ok(ColumnType::Vector { dims })
}

/// A point is a struct that says so and has the two coordinates of one. Any other struct has no mark.
fn struct_type(fields: &Fields, marked: Option<&str>) -> Result<ColumnType, &'static str> {
    match marked {
        Some("point") if is_point(fields) => Ok(ColumnType::Point),
        Some(_) => Err(UNMAPPED),
        None => struct_members(fields),
    }
}

fn struct_members(fields: &Fields) -> Result<ColumnType, &'static str> {
    let mut names = BTreeSet::new();
    if fields.iter().any(|child| !names.insert(child.name())) {
        return Err("a typed struct repeats a field");
    }
    fields.iter().map(|field| member_type(field)).collect::<Result<_, _>>().map(ColumnType::Struct)
}

fn is_point(fields: &Fields) -> bool {
    let [lon, lat] = &**fields else { return false; };
    let plain = fields.iter().all(|child| plain_component(
        child.data_type() == &DataType::Float64, child.metadata().contains_key(TYPED_KEY),
    ));
    arrow_value_step::point_fields(lon.name() == "lon", lat.name() == "lat", plain)
}

fn member_type(field: &Field) -> Result<FieldType, &'static str> {
    Ok(FieldType { name: field.name().clone(), ty: infer_type(field)?, nullable: field.is_nullable() })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Array, FixedSizeListArray, Float32Array, Float64Array, StructArray};
    use arrow_schema::{DataType, Field, TimeUnit};

    use super::{arrow_value_at, column_type_from_field, validate_column_array, NO_INSTANT, TYPED_KEY};
    use rtdb_schema::model::{ColumnRules, ColumnType, F32, FieldType, Value};

    #[test]
    fn list_validity_and_declaration_bounds_precede_projection() {
        let ty = ColumnType::List(Box::new(ColumnType::Int64));
        let lists = arrow_array::ListArray::from_iter_primitive::<arrow_array::types::Int64Type, _, _>(
            [None, Some(vec![]), Some(vec![Some(1), None])],
        );
        assert_eq!(arrow_value_at(&ty, &lists, 0), Ok(Value::Null));
        assert_eq!(arrow_value_at(&ty, &lists, 1), Ok(Value::List(vec![])));
        assert!(!ty.admits(&Value::List(vec![Value::Int64(1), Value::Null])));
        assert!(validate_column_array(&ty, &lists).is_err());
        assert!(arrow_value_at(&ty, &lists, 2).is_err());
        for width in [0, i32::from(rtdb_index::projection::MAX_DIMENSIONS) + 1] {
            let item = Arc::new(Field::new("item", DataType::Float32, false));
            assert!(column_type_from_field(&Field::new("v", DataType::FixedSizeList(item, width), true)).is_err());
        }
    }

    #[test]
    fn only_live_vector_children_contribute_to_the_image() {
        let ty = ColumnType::Vector { dims: 2 };
        let vectors = FixedSizeListArray::try_new(
            Arc::new(Field::new("item", DataType::Float32, true)), 2,
            Arc::new(Float32Array::from(vec![None, None, Some(-0.0), Some(0.0), None, Some(1.0)])),
            Some(vec![false, true, true].into()),
        ).unwrap();
        assert!(validate_column_array(&ty, &vectors.slice(0, 2)).is_ok());
        assert_eq!(arrow_value_at(&ty, &vectors, 0), Ok(Value::Null));
        assert_eq!(arrow_value_at(&ty, &vectors.slice(1, 1), 0), Ok(Value::Vector(vec![F32(-0.0), F32(0.0)])));
        assert!(validate_column_array(&ty, &vectors).is_err());
        assert!(arrow_value_at(&ty, &vectors, 2).is_err());
        assert!(arrow_value_at(&ty, &vectors, vectors.len()).is_err());
    }

    /// A local time was taken for an instant of UTC. (Unrun.)
    #[test]
    fn a_time_without_a_zone_or_in_another_unit_is_refused() {
        let time = |unit, zone: Option<&str>| DataType::Timestamp(unit, zone.map(Into::into));
        for (unit, zone, sound) in [
            (TimeUnit::Microsecond, Some("UTC"), true), (TimeUnit::Microsecond, Some("Europe/London"), true),
            (TimeUnit::Microsecond, None, false), (TimeUnit::Second, Some("UTC"), false), (TimeUnit::Nanosecond, Some("UTC"), false),
        ] {
            let plain = Field::new("t", time(unit, zone), true);
            let nested = Field::new("ts", DataType::List(Arc::new(plain.clone())), true);
            let typed = sound.then_some(ColumnType::Timestamp).ok_or(NO_INSTANT);
            assert_eq!(column_type_from_field(&plain), typed);
            assert_eq!(column_type_from_field(&nested), typed.map(|ty| ColumnType::List(Box::new(ty))));
        }
    }

    #[test]
    fn typed_struct_omission_is_the_only_nullable_member_spelling() {
        let ty = ColumnType::Struct(vec![FieldType { name: "x".into(), ty: ColumnType::Float64, nullable: true }]);
        let child = StructArray::new(
            vec![Field::new("x", DataType::Float64, true)].into(),
            vec![Arc::new(Float64Array::from(vec![None::<f64>]))], None,
        );
        let absent = Value::Struct(Default::default());
        assert!(ty.admits(&absent));
        assert_eq!(arrow_value_at(&ty, &child, 0), Ok(absent));
        assert!(!ty.admits(&Value::Struct([("x".into(), Value::Null)].into())));
        let wrong = Field::new("x", DataType::Float64, true)
            .with_metadata([(TYPED_KEY, "id")]);
        assert!(column_type_from_field(&wrong).is_err());
    }
}
