#[path = "schema_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod schema_step;

use schema_step::{StructBuild, StructFault};
use rtdb_storage_encoding::ordered::{OrderedSet, StructFields};
use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields, UnionFields, UnionMode};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::logical::{IntervalUnit, ListKind, LogicalType, RunEndWidth, ScalarType, TimeUnit}};

use rtdb_storage_encoding::{column_scalar::column_scalar, column_type::{self, ColumnKind}, scalar_table::{read_alike, stored}};

pub use rtdb_storage_encoding::extension::{EXTENSION_METADATA_KEY, EXTENSION_NAME_KEY, ExtensionType};

pub fn build_struct_array(
    fields: Fields,
    arrays: &[arrow_array::ArrayRef],
    length: usize,
    nulls: Option<arrow_buffer::NullBuffer>,
) -> Result<arrow_array::ArrayRef> {
    build_struct_array_owned(fields, arrays.to_vec(), length, nulls)
}

/// As [`build_struct_array`], taking ownership of `arrays` without cloning the `Vec`.
pub fn build_struct_array_owned(
    fields: Fields,
    arrays: Vec<arrow_array::ArrayRef>,
    length: usize,
    nulls: Option<arrow_buffer::NullBuffer>,
) -> Result<arrow_array::ArrayRef> {
    let by_data = fields.iter().zip(&arrays).any(|(field, array)| child_needs_data(field, array.data_type()));
    let (first, null_rows) = (arrays.first().map(|array| array.len()), nulls.as_ref().map(|nulls| nulls.len()));
    let build = schema_step::struct_build(fields.len(), first, length, null_rows, by_data)
        .map_err(|fault| struct_length_error(fault, length))?;
    match build {
        StructBuild::Empty => Ok(Arc::new(arrow_array::StructArray::new_empty_fields(length, nulls))),
        StructBuild::ByData => struct_from_data(fields, arrays, length, nulls),
        StructBuild::Direct => arrow_array::StructArray::try_new(fields, arrays, nulls)
            .map(|array| Arc::new(array) as arrow_array::ArrayRef).map_err(super::arrow_error),
    }
}

fn struct_length_error(fault: StructFault, length: usize) -> Anomaly {
    let message = match fault {
        StructFault::WrongNulls(found) => format!("Null buffer length {found} does not match struct length {length}"),
        StructFault::WrongChild(found) => format!("Struct child length {found} does not match struct length {length}"),
    };
    super::arrow_error(arrow_schema::ArrowError::InvalidArgumentError(message))
}

fn child_needs_data(field: &Field, ty: &DataType) -> bool {
    schema_step::needs_array_data(
        matches!(ty, DataType::RunEndEncoded(..)), matches!(ty, DataType::Union(..)),
        matches!(ty, DataType::Null), field.is_nullable(),
    )
}

fn struct_from_data(
    fields: Fields,
    arrays: Vec<arrow_array::ArrayRef>,
    length: usize,
    nulls: Option<arrow_buffer::NullBuffer>,
) -> Result<arrow_array::ArrayRef> {
    arrow_data::ArrayData::builder(DataType::Struct(fields))
        .len(length)
        .nulls(nulls)
        .child_data(arrays.iter().map(|array| array.to_data()).collect())
        .build()
        .map(arrow_array::make_array)
        .map_err(super::arrow_error)
}

/// Encodes XTDB logical nullability, extension metadata, and physical run-end layouts.
/// Invalid union legs and unsupported Arrow layouts return a structured anomaly.
pub fn to_field(name: impl Into<String>, logical: &LogicalType) -> Result<Field> {
    logical.validate()?;
    let name = name.into();
    match logical {
        LogicalType::Maybe(value) => nullable_field(name, value),
        LogicalType::RunEndEncoded { width, value } => run_field(name, *width, value),
        LogicalType::Union(legs) => union_field(name, legs),
        plain => monomorphic_field(name, plain),
    }
}

fn monomorphic_field(name: String, logical: &LogicalType) -> Result<Field> {
    match logical {
        LogicalType::Null | LogicalType::Nothing => Ok(Field::new(name, DataType::Null, logical.nullable())),
        LogicalType::List { kind, element } => list_field(name, kind, element),
        LogicalType::Scalar(scalar) => scalar_field(name, scalar),
        LogicalType::Struct(children) => struct_field(name, children),
        LogicalType::Maybe(_) | LogicalType::RunEndEncoded { .. } | LogicalType::Union(_) =>
            Err(Anomaly::from_code(crate::errors::NON_MONOMORPHIC_LEG, "A union child must be monomorphic")),
    }
}

fn struct_field(name: String, children: &StructFields<LogicalType>) -> Result<Field> {
    let fields = children.iter().map(|(name, ty)| to_field(name, ty).map(Arc::new)).collect::<Result<Vec<_>>>()?;
    Ok(Field::new(name, DataType::Struct(Fields::from(fields)), false))
}

fn scalar_field(name: String, scalar: &ScalarType) -> Result<Field> {
    let (data_type, extension) = scalar_layout(scalar)?;
    let field = with_extension(Field::new(name, data_type, false), extension);
    let ScalarType::Decimal { precision, scale, bit_width } = scalar else { return Ok(field) };
    rtdb_storage_encoding::decimal_arrow::with_decimal_parameters(field, rtdb_storage_encoding::decimal_arrow::DecimalParameters {
        precision: *precision, scale: *scale, bit_width: *bit_width,
    })
}

fn nullable_field(name: String, value: &LogicalType) -> Result<Field> {
    let field = to_field(name, value)?;
    if matches!(field.data_type(), DataType::Union(_, _)) {
        let mut legs = value.legs();
        legs.insert(LogicalType::Null);
        return to_field(field.name(), &LogicalType::from_legs(legs));
    }
    if let LogicalType::RunEndEncoded { width, value } = value {
        return to_field(field.name(), &LogicalType::RunEndEncoded {
            width: *width,
            value: Box::new(value.as_ref().clone().maybe()),
        });
    }
    Ok(field.with_nullable(true))
}

fn run_field(name: String, width: RunEndWidth, value: &LogicalType) -> Result<Field> {
    if !run_value(value) {
        return Err(Anomaly::from_code(crate::errors::RUN_END_TYPE, "Null, bottom, and nested run-end layouts cannot be run-end encoded"));
    }
    let run_ends = Arc::new(Field::new("run_ends", match width {
        RunEndWidth::I16 => DataType::Int16,
        RunEndWidth::I32 => DataType::Int32,
        RunEndWidth::I64 => DataType::Int64,
    }, false));
    Ok(Field::new(name, DataType::RunEndEncoded(run_ends, Arc::new(to_field("values", value)?)), false))
}

fn union_field(name: String, legs: &OrderedSet<LogicalType>) -> Result<Field> {
    use schema_step::UnionLayout;
    let legs = legs.iter().filter(|ty| **ty != LogicalType::Nothing).collect::<Vec<_>>();
    let non_null = schema_step::non_null_count(legs.len(), legs.contains(&&LogicalType::Null));
    match schema_step::union_layout(legs.len(), non_null) {
        UnionLayout::TooWide => Err(Anomaly::from_code(crate::errors::TOO_MANY_UNION_LEGS, "Arrow unions support at most 127 XTDB legs")),
        UnionLayout::Normalize => to_field(name, &LogicalType::from_legs(legs.into_iter().cloned())),
        UnionLayout::Dense(nullable) => dense_field(name, &legs, nullable),
    }
}

fn dense_field(name: String, legs: &[&LogicalType], nullable: bool) -> Result<Field> {
    let fields = legs.iter().map(|leg| union_child(leg)).collect::<Result<Vec<_>>>()?;
    let ids = (0..fields.len()).map(|i| i as i8);
    let union = UnionFields::try_new(ids, fields).map_err(super::arrow_error)?;
    Ok(Field::new(name, DataType::Union(union, UnionMode::Dense), nullable))
}

fn list_field(name: String, kind: &ListKind, element: &LogicalType) -> Result<Field> {
    let child_name = schema_step::item_name(matches!(kind, ListKind::Map { .. }));
    let child = Arc::new(to_field(child_name, element)?);
    let (data_type, extension) = list_layout(kind, child)?;
    Ok(with_extension(Field::new(name, data_type, false), extension))
}

fn list_layout(kind: &ListKind, child: Arc<Field>) -> Result<(DataType, Option<ExtensionType>)> {
    Ok(match kind {
        ListKind::List => (DataType::List(child), None),
        ListKind::Set => (DataType::List(child), Some(ExtensionType::Set)),
        ListKind::Map { sorted } => (DataType::Map(map_entries(child)?, *sorted), None),
        ListKind::FixedSizeList(size) => fixed_layout(child, *size)?,
        ListKind::TimestampTzRange => (DataType::FixedSizeList(child, 2), Some(ExtensionType::TimestampTzRange)),
    })
}

fn fixed_layout(child: Arc<Field>, size: i32) -> Result<(DataType, Option<ExtensionType>)> {
    if !schema_step::valid_list_size(size) {
        return Err(Anomaly::from_code(crate::errors::LIST_SIZE, "Fixed-size list length must be nonnegative"));
    }
    Ok((DataType::FixedSizeList(child, size), None))
}

fn map_entries(child: Arc<Field>) -> Result<Arc<Field>> {
    // A dense union retains its null leg so value admission can report a null key.
    // Arrow's map entries still require the key field itself to be non-nullable.
    let child = if let Some((key, value)) = map_children(&child)
        && schema_step::clear_key_nullability(key.is_nullable(), matches!(key.data_type(), DataType::Union(_, UnionMode::Dense)))
    {
        let key = Arc::new(key.as_ref().clone().with_nullable(false));
        Arc::new(child.as_ref().clone().with_data_type(DataType::Struct(vec![key, Arc::clone(value)].into())))
    } else {
        child
    };
    validate_map_entries(&child)?;
    Ok(child)
}

fn map_children(field: &Field) -> Option<(&Arc<Field>, &Arc<Field>)> {
    let DataType::Struct(fields) = field.data_type() else { return None; };
    let [key, value] = fields.as_ref() else { return None; };
    Some((key, value))
}

fn union_child(leg: &LogicalType) -> Result<Arc<Field>> {
    if !leg.is_unencoded() {
        return Err(Anomaly::from_code(crate::errors::ENCODED_UNION_LEG, "Union legs must be plain at every depth"));
    }
    if matches!(leg, LogicalType::Union(_) | LogicalType::Maybe(_)) {
        return Err(Anomaly::from_code(crate::errors::NON_MONOMORPHIC_LEG, "A union child must be monomorphic"));
    }
    let name = leg_name(leg)?;
    leg.validate()?;
    monomorphic_field(name, leg).map(Arc::new)
}

fn run_value(value: &LogicalType) -> bool {
    schema_step::run_value(
        matches!(value, LogicalType::Null | LogicalType::Nothing),
        matches!(value, LogicalType::RunEndEncoded { .. }),
    )
}

fn with_extension(field: Field, extension: Option<ExtensionType>) -> Field {
    match extension {
        None => field,
        Some(extension) => field.with_metadata([
            (EXTENSION_NAME_KEY, extension.name()),
            (EXTENSION_METADATA_KEY, ""),
        ]),
    }
}

fn arrow_unit(unit: column_type::TimeUnit) -> arrow_schema::TimeUnit {
    match unit {
        column_type::TimeUnit::Second => arrow_schema::TimeUnit::Second,
        column_type::TimeUnit::Millisecond => arrow_schema::TimeUnit::Millisecond,
        column_type::TimeUnit::Microsecond => arrow_schema::TimeUnit::Microsecond,
        column_type::TimeUnit::Nanosecond => arrow_schema::TimeUnit::Nanosecond,
    }
}

/// Arrow's type of a column of single values, the way back from `ColumnKind::of`. `None` for every other kind.
fn arrow_type(kind: ColumnKind, zone: Option<&str>) -> Option<DataType> {
    Some(match kind {
        ColumnKind::Int8 => DataType::Int8,
        ColumnKind::Int16 => DataType::Int16,
        ColumnKind::Int32 => DataType::Int32,
        ColumnKind::Int64 => DataType::Int64,
        _ => return unsigned_or_float(kind, zone),
    })
}

fn unsigned_or_float(kind: ColumnKind, zone: Option<&str>) -> Option<DataType> {
    Some(match kind {
        ColumnKind::UInt8 => DataType::UInt8,
        ColumnKind::UInt16 => DataType::UInt16,
        ColumnKind::UInt32 => DataType::UInt32,
        ColumnKind::UInt64 => DataType::UInt64,
        _ => return real_or_boolean(kind, zone),
    })
}

fn real_or_boolean(kind: ColumnKind, zone: Option<&str>) -> Option<DataType> {
    Some(match kind {
        ColumnKind::Boolean => DataType::Boolean,
        ColumnKind::Float16 => DataType::Float16,
        ColumnKind::Float32 => DataType::Float32,
        ColumnKind::Float64 => DataType::Float64,
        _ => return byte_or_decimal(kind, zone),
    })
}

fn byte_or_decimal(kind: ColumnKind, zone: Option<&str>) -> Option<DataType> {
    Some(match kind {
        ColumnKind::Utf8 => DataType::Utf8,
        ColumnKind::Binary => DataType::Binary,
        ColumnKind::FixedSizeBinary(size) => DataType::FixedSizeBinary(schema_step::binary_width(size)?),
        _ => return decimal_type(kind, zone),
    })
}

fn decimal_type(kind: ColumnKind, zone: Option<&str>) -> Option<DataType> {
    Some(match kind {
        ColumnKind::Decimal32(precision, scale) => DataType::Decimal32(precision, scale),
        ColumnKind::Decimal64(precision, scale) => DataType::Decimal64(precision, scale),
        ColumnKind::Decimal128(precision, scale) => DataType::Decimal128(precision, scale),
        ColumnKind::Decimal256(precision, scale) => DataType::Decimal256(precision, scale),
        _ => return temporal_type(kind, zone),
    })
}

fn temporal_type(kind: ColumnKind, zone: Option<&str>) -> Option<DataType> {
    Some(match kind {
        ColumnKind::Date32 => DataType::Date32,
        ColumnKind::Date64 => DataType::Date64,
        ColumnKind::Time32(unit) => DataType::Time32(arrow_unit(unit)),
        ColumnKind::Time64(unit) => DataType::Time64(arrow_unit(unit)),
        _ => return timestamp_or_span(kind, zone),
    })
}

fn timestamp_or_span(kind: ColumnKind, zone: Option<&str>) -> Option<DataType> {
    Some(match kind {
        ColumnKind::Timestamp { unit, .. } => DataType::Timestamp(arrow_unit(unit), zone.map(Arc::from)),
        ColumnKind::Duration(unit) => DataType::Duration(arrow_unit(unit)),
        ColumnKind::Interval(unit) => DataType::Interval(arrow_interval(unit)),
        _ => return None,
    })
}

fn arrow_interval(unit: column_type::IntervalUnit) -> arrow_schema::IntervalUnit {
    match unit {
        column_type::IntervalUnit::YearMonth => arrow_schema::IntervalUnit::YearMonth,
        column_type::IntervalUnit::DayTime => arrow_schema::IntervalUnit::DayTime,
        column_type::IntervalUnit::MonthDayNano => arrow_schema::IntervalUnit::MonthDayNano,
    }
}

fn scalar_layout(scalar: &ScalarType) -> Result<(DataType, Option<ExtensionType>)> {
    let zone = match scalar { ScalarType::Timestamp { timezone, .. } => timezone.as_deref(), _ => None };
    stored(scalar).and_then(|column| Some((arrow_type(column.kind, zone)?, column.extension))).ok_or_else(|| match scalar {
        ScalarType::Decimal { .. } => Anomaly::from_code(crate::errors::DECIMAL_WIDTH, "XTDB decimal storage requires 32, 64, 128, or 256 bits"),
        ScalarType::Time { .. } => Anomaly::from_code(crate::errors::TIME_WIDTH, "Arrow time width must agree with its unit"),
        _ => Anomaly::from_code(crate::errors::BINARY_WIDTH, "Fixed-size binary width must be nonnegative"),
    })
}

pub(crate) fn scalar_reader_accepts(scalar: &ScalarType, data_type: &DataType) -> bool {
    stored(scalar).zip(ColumnKind::of(data_type)).is_some_and(|(column, kind)| read_alike(column.kind, kind))
}

/// Which list a column with an extension name holds, or one without, and the field of its items. `None` where it holds none.
pub(crate) fn list_of(data_type: &DataType, extension: Option<ExtensionType>) -> Option<(ListKind, &Arc<Field>)> {
    Some(match (data_type, extension) {
        (DataType::List(item), None) => (ListKind::List, item),
        (DataType::FixedSizeList(item, size), None) => (ListKind::FixedSizeList(*size), item),
        (DataType::Map(entry, sorted), None) => (ListKind::Map { sorted: *sorted }, entry),
        _ => return extended_list(data_type, extension?),
    })
}

fn extended_list(data_type: &DataType, extension: ExtensionType) -> Option<(ListKind, &Arc<Field>)> {
    Some(match (data_type, extension) {
        (DataType::List(item), ExtensionType::Set) => (ListKind::Set, item),
        (DataType::FixedSizeList(item, width), ext) if schema_step::timestamp_pair(*width, ext == ExtensionType::TimestampTzRange)
            => (ListKind::TimestampTzRange, item),
        _ => return None,
    })
}

pub(crate) fn run_width(ends: &DataType) -> Option<RunEndWidth> {
    match ColumnKind::of(ends)? {
        ColumnKind::Int16 => Some(RunEndWidth::I16),
        ColumnKind::Int32 => Some(RunEndWidth::I32),
        ColumnKind::Int64 => Some(RunEndWidth::I64),
        _ => None,
    }
}

fn validate_map_entries(field: &Field) -> Result<()> {
    match field.data_type() {
        DataType::Struct(children) if matches!(children.iter().as_slice(),
            [key, value] if schema_step::map_layout(field.is_nullable(), key.is_nullable(), key.name(), value.name())) => Ok(()),
        _ => Err(Anomaly::from_code(crate::errors::MAP_ENTRIES, "Map entries must be a non-null struct with a non-null key followed by value")),
    }
}

/// Decodes the physical field without treating non-nullable Arrow Null as SQL NULL.
/// External metadata must pass the IPC or C Data ingress codec before this native-field API.
pub fn from_field(field: &Field) -> Result<LogicalType> {
    rtdb_storage_encoding::decimal_arrow::decimal_field_parameters(field)?;
    let base = if let Some(extension) = field.metadata().get(EXTENSION_NAME_KEY) {
        extended_field_type(field, extension)?
    } else {
        plain_field_type(field)?
    };
    let logical = if field.is_nullable() { base.maybe() } else { base };
    logical.validate()?;
    Ok(logical)
}

fn extended_field_type(field: &Field, extension: &str) -> Result<LogicalType> {
    let kind = ExtensionType::from_name(extension).ok_or_else(||
        Anomaly::from_code(crate::errors::UNKNOWN_ARROW_EXTENSION, format!("Unknown Arrow extension {extension}")))?;
    Ok(match list_of(field.data_type(), Some(kind)) {
        Some((kind, child)) => LogicalType::List { kind, element: Box::new(from_field(child)?) },
        None => LogicalType::Scalar(column_scalar(field, Some(kind))?.ok_or_else(|| extension_layout_error(extension))?),
    })
}

fn extension_layout_error(name: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::EXTENSION_STORAGE_TYPE, format!("Arrow storage type disagrees with extension {name}"))
}

pub(crate) fn numeric_field_matches(field: &Field, logical: &LogicalType) -> Result<bool> {
    let DataType::Union(fields, UnionMode::Dense) = field.data_type() else {
        let ty = plain_field_type(field)?;
        return Ok(if schema_step::wrap_nullable(field.is_nullable(), ty == LogicalType::Null) {
            matches!(logical, LogicalType::Maybe(inner) if **inner == ty)
        } else {
            *logical == ty
        });
    };
    numeric_union(field.is_nullable(), fields, logical)
}

fn numeric_union(field_nullable: bool, fields: &UnionFields, logical: &LogicalType) -> Result<bool> {
    let seen_null = schema_step::initial_null(field_nullable, fields.is_empty());
    if let LogicalType::Union(legs) = logical {
        let nullable = legs.contains(&LogicalType::Null);
        let expected = schema_step::non_null_count(legs.len(), nullable);
        if !schema_step::needs_union(expected) { return Ok(false); }
        return check_children(fields, logical, None, seen_null, nullable, expected);
    }
    let (value, nullable) = numeric_singleton(logical);
    check_children(fields, logical, value, seen_null, nullable, usize::from(value.is_some()))
}

fn numeric_singleton(logical: &LogicalType) -> (Option<&LogicalType>, bool) {
    match logical {
        LogicalType::Null => (None, true),
        LogicalType::Maybe(inner) => (Some(inner.as_ref()), true),
        ty => (Some(ty), false),
    }
}

fn check_children(
    fields: &UnionFields, logical: &LogicalType, value: Option<&LogicalType>,
    mut seen_null: bool, nullable: bool, expected: usize,
) -> Result<bool> {
    let mut seen = [false; 129];
    let mut distinct = 0;
    for (_, child) in fields.iter() {
        let ty = plain_field_type(child)?;
        seen_null |= child.is_nullable();
        if ty == LogicalType::Null { continue; }
        let index = leg_index(logical, value, &ty);
        let Some(present) = index.and_then(|index| seen.get_mut(index)) else { return Ok(false); };
        distinct = schema_step::count_leg(distinct, *present);
        *present = true;
    }
    Ok(schema_step::same_legs(nullable, seen_null, distinct, expected))
}

fn leg_index(logical: &LogicalType, value: Option<&LogicalType>, ty: &LogicalType) -> Option<usize> {
    match logical {
        LogicalType::Union(legs) => legs.get_index_of(ty),
        _ => (value == Some(ty)).then_some(0),
    }
}

fn plain_field_type(field: &Field) -> Result<LogicalType> {
    use DataType::*;
    if let Some((kind, child)) = list_of(field.data_type(), None) {
        return list_type(kind, child);
    }
    match field.data_type() {
        Null => Ok(if field.is_nullable() { LogicalType::Null } else { LogicalType::Nothing }),
        Struct(children) => struct_type(children),
        other => encoded_or_scalar_type(field, other),
    }
}

fn encoded_or_scalar_type(field: &Field, ty: &DataType) -> Result<LogicalType> {
    use DataType::*;
    Ok(match ty {
        Union(children, UnionMode::Dense) => union_type(children)?,
        RunEndEncoded(run_ends, values) => run_type(field, run_ends, values)?,
        other => LogicalType::Scalar(column_scalar(field, None)?.ok_or_else(|| scalar_type_error(other))?),
    })
}

fn scalar_type_error(other: &DataType) -> Anomaly {
    use DataType::*;
    match other {
        FixedSizeBinary(_) | Time32(_) | Time64(_) => Anomaly::from_code(rtdb_value::errors::INVALID_TYPE, format!("Invalid scalar type: {other:?}")),
        _ => Anomaly::from_code(crate::errors::ARROW_TYPE, format!("Unsupported XTDB Arrow type: {other:?}")),
    }
}

fn list_type(kind: ListKind, child: &Field) -> Result<LogicalType> {
    if matches!(kind, ListKind::Map { .. }) { validate_map_entries(child)?; }
    Ok(LogicalType::List { kind, element: Box::new(from_field(child)?) })
}

fn struct_type(children: &Fields) -> Result<LogicalType> {
    let mut fields = StructFields::new();
    for child in children {
        if fields.insert(child.name().clone(), from_field(child)?).is_some() {
            return Err(Anomaly::from_code(crate::errors::DUPLICATE_STRUCT_FIELD, format!("Duplicate struct field {}", child.name())));
        }
    }
    Ok(LogicalType::Struct(fields))
}

fn union_type(children: &UnionFields) -> Result<LogicalType> {
    let mut legs = OrderedSet::new();
    for (_, child) in children.iter() {
        let leg = from_field(child)?;
        if !leg.is_unencoded() {
            return Err(Anomaly::from_code(crate::errors::ENCODED_UNION_LEG, "Union legs must be plain at every depth"));
        }
        legs.extend(leg.legs());
    }
    Ok(LogicalType::from_legs(legs))
}

fn run_type(field: &Field, run_ends: &Field, values: &Field) -> Result<LogicalType> {
    let width = run_width(run_ends.data_type()).ok_or_else(||
        Anomaly::from_code(crate::errors::RUN_END_WIDTH, "Run ends must have type i16, i32, or i64"))?;
    if !schema_step::run_layout(field.is_nullable(), run_ends.is_nullable(), run_ends.name(), values.name()) {
        return Err(Anomaly::from_code(crate::errors::RUN_END_FIELDS, "Run-end layout requires non-null run_ends and its values field"));
    }
    let value = from_field(values)?;
    if !run_value(&value) {
        return Err(Anomaly::from_code(crate::errors::RUN_END_TYPE, "Invalid run-end value type"));
    }
    Ok(LogicalType::RunEndEncoded { width, value: Box::new(value) })
}

fn unit_name(unit: TimeUnit) -> &'static str {
    match unit { TimeUnit::Second => "second", TimeUnit::Millisecond => "milli", TimeUnit::Microsecond => "micro", TimeUnit::Nanosecond => "nano" }
}

/// Returns the JVM ArrowTypes.toLeg spelling for a monomorphic logical type.
pub fn leg_name(logical: &LogicalType) -> Result<String> {
    let name = match logical {
        LogicalType::Null => Some("null".to_owned()),
        LogicalType::Struct(_) => Some("struct".to_owned()),
        LogicalType::List { kind, .. } => Some(list_name(kind)),
        LogicalType::Scalar(scalar) => integer_name(scalar).or_else(|| scalar_name(scalar))
            .or_else(|| temporal_name(scalar)).or_else(|| extension_name(scalar)),
        LogicalType::Nothing | LogicalType::Maybe(_) | LogicalType::Union(_) | LogicalType::RunEndEncoded { .. } => None,
    };
    name.ok_or_else(|| Anomaly::from_code(crate::errors::NON_MONOMORPHIC_LEG, "Union leg naming requires a plain monomorphic type"))
}

fn list_name(kind: &ListKind) -> String {
    match kind {
        ListKind::List => "list".to_owned(), ListKind::Set => "set".to_owned(),
        ListKind::Map { sorted } => schema_step::map_name(*sorted).to_owned(),
        ListKind::FixedSizeList(n) => format!("fixed-size-list-{n}"),
        ListKind::TimestampTzRange => "tstz-range".to_owned(),
    }
}

fn integer_name(scalar: &ScalarType) -> Option<String> {
    Some(match scalar {
        ScalarType::I8 => "i8".to_owned(), ScalarType::I16 => "i16".to_owned(), ScalarType::I32 => "i32".to_owned(), ScalarType::I64 => "i64".to_owned(),
        _ => return unsigned_name(scalar),
    })
}

fn unsigned_name(scalar: &ScalarType) -> Option<String> {
    Some(match scalar {
        ScalarType::U8 => "u8".to_owned(), ScalarType::U16 => "u16".to_owned(), ScalarType::U32 => "u32".to_owned(), ScalarType::U64 => "u64".to_owned(),
        _ => return None,
    })
}

fn scalar_name(scalar: &ScalarType) -> Option<String> {
    Some(match scalar {
        ScalarType::Bool => "bool".to_owned(),
        ScalarType::F16 => "f16".to_owned(), ScalarType::F32 => "f32".to_owned(), ScalarType::F64 => "f64".to_owned(),
        _ => return payload_name(scalar),
    })
}

fn payload_name(scalar: &ScalarType) -> Option<String> {
    Some(match scalar {
        ScalarType::Utf8 => "utf8".to_owned(), ScalarType::Binary => "binary".to_owned(),
        ScalarType::FixedSizeBinary(n) => format!("fixed-size-binary-{n}"),
        ScalarType::Decimal { precision, scale, bit_width } => format!("decimal-{precision}-{scale}-{bit_width}"),
        _ => return None,
    })
}

fn temporal_name(scalar: &ScalarType) -> Option<String> {
    Some(match scalar {
        ScalarType::DateDay => "date-day".to_owned(), ScalarType::DateMilli => "date-milli".to_owned(),
        ScalarType::Time { unit, .. } => format!("time-local-{}", unit_name(*unit)),
        ScalarType::Duration(unit) => format!("duration-{}", unit_name(*unit)),
        _ => return timestamp_name(scalar),
    })
}

fn timestamp_name(scalar: &ScalarType) -> Option<String> {
    Some(match scalar {
        ScalarType::Timestamp { unit, timezone: None } => format!("timestamp-local-{}", unit_name(*unit)),
        ScalarType::Timestamp { unit, timezone: Some(zone) } => format!("timestamp-tz-{}-{}", unit_name(*unit), zone.to_lowercase().replace(['/', ':'], "_")),
        _ => return None,
    })
}

fn extension_name(scalar: &ScalarType) -> Option<String> {
    Some(match scalar {
        ScalarType::Interval(unit) => format!("interval-{}", interval_name(*unit)),
        ScalarType::IntervalMonthDayMicro => "interval-month-day-micro".to_owned(),
        _ => return identifier_name(scalar),
    })
}

fn identifier_name(scalar: &ScalarType) -> Option<String> {
    Some(match scalar {
        ScalarType::Keyword => "keyword".to_owned(), ScalarType::Uuid => "uuid".to_owned(), ScalarType::Uri => "uri".to_owned(),
        _ => return catalog_name(scalar),
    })
}

fn catalog_name(scalar: &ScalarType) -> Option<String> {
    Some(match scalar {
        ScalarType::Oid => "oid".to_owned(), ScalarType::RegClass => "regclass".to_owned(), ScalarType::RegProc => "regproc".to_owned(),
        _ => return None,
    })
}

fn interval_name(unit: IntervalUnit) -> &'static str {
    match unit {
        IntervalUnit::YearMonth => "year-month",
        IntervalUnit::DayTime => "day-time",
        IntervalUnit::MonthDayNano => "month-day-nano",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_struct_has_the_length_of_its_first_child_and_an_empty_one_that_of_its_validity() {
        let child: arrow_array::ArrayRef = Arc::new(arrow_array::Int64Array::from(vec![1, 2]));
        let fields = Fields::from(vec![Field::new("x", DataType::Int64, false)]);
        let nulls = |rows| Some(arrow_buffer::NullBuffer::new_valid(rows));
        let build = |fields: &Fields, arrays: &[arrow_array::ArrayRef], length, nulls| build_struct_array(fields.clone(), arrays, length, nulls);
        assert_eq!(build(&fields, &[Arc::clone(&child)], 2, nulls(2)).unwrap().len(), 2);
        assert_eq!(build(&Fields::empty(), &[], 3, nulls(3)).unwrap().len(), 3);
        assert_eq!(build(&Fields::empty(), &[], 3, None).unwrap().len(), 3);
        for refused in [
            build(&fields, &[Arc::clone(&child)], 1, None),
            build(&fields, &[Arc::clone(&child)], 3, None),
            build(&fields, &[child], 2, nulls(1)),
            build(&Fields::empty(), &[], 3, nulls(2)),
            build(&Fields::empty(), &[], 3, nulls(4)),
            build(&fields, &[], 0, None),
        ] {
            assert_eq!(refused.unwrap_err().code.name, crate::errors::RTDB_INVALID_ARROW.name);
        }
    }

    #[test]
    fn a_struct_accepts_a_non_nullable_null_nothing_field() {
        let fields = Fields::from(vec![
            Field::new("v", DataType::Int64, true),
            to_field("bottom", &LogicalType::Nothing).unwrap(),
        ]);
        let arrays: Vec<arrow_array::ArrayRef> = vec![
            Arc::new(arrow_array::Int64Array::from(vec![Some(1), None])),
            Arc::new(arrow_array::NullArray::new(2)),
        ];
        let built = build_struct_array(fields, &arrays, 2, None).unwrap();
        assert_eq!(built.len(), 2);
    }

    #[test]
    fn a_scalar_type_is_read_back_from_its_field() {
        use ScalarType::*;
        let units = [TimeUnit::Second, TimeUnit::Millisecond, TimeUnit::Microsecond, TimeUnit::Nanosecond];
        let mut types = vec![
            Bool, I8, I16, I32, I64, U8, U16, U32, U64, F16, F32, F64, Utf8, Binary, FixedSizeBinary(16), FixedSizeBinary(0),
            Decimal { precision: 9, scale: -2, bit_width: 32 }, Decimal { precision: 300, scale: 200, bit_width: 256 },
            DateDay, DateMilli, Interval(IntervalUnit::YearMonth), Interval(IntervalUnit::DayTime),
            Interval(IntervalUnit::MonthDayNano), IntervalMonthDayMicro, Keyword, Uuid, Uri, Oid, RegClass, RegProc,
        ];
        types.extend(units.map(|unit| Time { unit, bit_width: if unit < TimeUnit::Microsecond { 32 } else { 64 } }));
        types.extend(units.map(Duration));
        types.extend(units.map(|unit| Timestamp { unit, timezone: None }));
        types.extend(units.map(|unit| Timestamp { unit, timezone: Some("Asia/Tokyo".into()) }));
        for scalar in types {
            let field = to_field("x", &LogicalType::Scalar(scalar.clone())).unwrap();
            assert_eq!(ColumnKind::of(field.data_type()), stored(&scalar).map(|column| column.kind));
            assert!(scalar_reader_accepts(&scalar, field.data_type()));
            assert_eq!(from_field(&field).unwrap(), LogicalType::Scalar(scalar));
        }
        for wrong in [FixedSizeBinary(-1), Decimal { precision: 1, scale: 1, bit_width: 16 }, Time { unit: TimeUnit::Second, bit_width: 64 }] {
            assert_eq!(stored(&wrong), None);
        }
        let named = with_extension(Field::new("x", DataType::Int64, false), Some(ExtensionType::Oid));
        assert_eq!(from_field(&named).unwrap_err().code.name, crate::errors::EXTENSION_STORAGE_TYPE.name);
    }
}
