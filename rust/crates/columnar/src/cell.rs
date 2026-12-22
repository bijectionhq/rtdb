use arrow_array::{
    Array, RecordBatch, ListArray, StructArray,
    cast::AsArray,
    types::{
        Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type, Int16Type, Int32Type,
        Int64Type, TimestampMicrosecondType,
    },
};
use arrow_schema::{DataType, Field, UnionMode};
use rtdb_value::{error::{Anomaly, Result}, logical::{ListKind, LogicalType}, ordered::StructFields};

/// Whether a plain list child can be lent to an expression without changing its read semantics.
pub fn lendable_list_child(field: &Field) -> bool {
    field.metadata().is_empty() && match field.data_type() {
        DataType::Null => field.is_nullable(),
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        | DataType::Float16 | DataType::Float32 | DataType::Float64 => true,
        _ => matches!(rtdb_value::scalar_list::ScalarList::supported_type(field), Some(
            rtdb_value::logical::ScalarType::Bool | rtdb_value::logical::ScalarType::Utf8
            | rtdb_value::logical::ScalarType::Binary | rtdb_value::logical::ScalarType::FixedSizeBinary(_)
            | rtdb_value::logical::ScalarType::Time { .. } | rtdb_value::logical::ScalarType::Timestamp { .. }
            | rtdb_value::logical::ScalarType::Duration(_)
        )),
    }
}

#[derive(Clone, Copy)]
pub struct ArrowCell<'a> {
    pub field: &'a Field,
    pub array: &'a dyn Array,
    pub row: usize,
}

impl<'a> ArrowCell<'a> {
    pub fn named(batch: &'a RecordBatch, name: &str, row: usize) -> Option<Self> {
        let (index, field) = batch.schema_ref().column_with_name(name)?;
        Some(Self {
            field,
            array: batch.column(index).as_ref(),
            row,
        })
    }

    pub fn int64(self) -> Option<i64> {
        let Self { field, array, row } = self.physical().ok()?;
        if field.data_type() != &DataType::Int64
            || field.metadata().contains_key(crate::EXTENSION_NAME_KEY)
            || array.is_null(row)
        {
            return None;
        }
        Some(array.as_primitive::<Int64Type>().value(row))
    }

    /// Reads an unannotated timestamp in microseconds, whatever unit its array holds.
    /// Nulls and other layouts have no timestamp value.
    pub fn timestamp_micros(self) -> Option<i64> {
        use arrow_array::types::{TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType};
        use arrow_schema::TimeUnit as ArrowTimeUnit;
        use rtdb_value::logical::TimeUnit;

        let Self { field, array, row } = self.physical().ok()?;
        if field.metadata().contains_key(crate::EXTENSION_NAME_KEY) || array.is_null(row) { return None; }
        let (unit, ticks) = match field.data_type() {
            DataType::Timestamp(ArrowTimeUnit::Second, _) =>
                (TimeUnit::Second, array.as_primitive_opt::<TimestampSecondType>()?.value(row)),
            DataType::Timestamp(ArrowTimeUnit::Millisecond, _) =>
                (TimeUnit::Millisecond, array.as_primitive_opt::<TimestampMillisecondType>()?.value(row)),
            DataType::Timestamp(ArrowTimeUnit::Microsecond, _) =>
                (TimeUnit::Microsecond, array.as_primitive_opt::<TimestampMicrosecondType>()?.value(row)),
            DataType::Timestamp(ArrowTimeUnit::Nanosecond, _) =>
                (TimeUnit::Nanosecond, array.as_primitive_opt::<TimestampNanosecondType>()?.value(row)),
            _ => return None,
        };
        unit.rescale_ticks(ticks, TimeUnit::Microsecond).ok()
    }

    pub fn list(self) -> Option<impl ExactSizeIterator<Item = Self> + 'a> {
        if self.sequence_kind() != Some(ListKind::List) {
            return None;
        }
        self.sequence()
    }

    pub fn signed_integer(self) -> Option<i64> {
        use arrow_array::{cast::AsArray, types::*};
        use arrow_schema::DataType;

        if self.array.is_null(self.row) || !self.field.metadata().is_empty() {
            return None;
        }
        Some(match self.array.data_type() {
            DataType::Int8 => i64::from(self.array.as_primitive::<Int8Type>().value(self.row)),
            DataType::Int16 => i64::from(self.array.as_primitive::<Int16Type>().value(self.row)),
            DataType::Int32 => i64::from(self.array.as_primitive::<Int32Type>().value(self.row)),
            DataType::Int64 => self.array.as_primitive::<Int64Type>().value(self.row),
            DataType::UInt8 => {
                i64::from(self.array.as_primitive::<UInt8Type>().value(self.row) as i8)
            }
            DataType::UInt16 => {
                i64::from(self.array.as_primitive::<UInt16Type>().value(self.row) as i16)
            }
            DataType::UInt32 => {
                i64::from(self.array.as_primitive::<UInt32Type>().value(self.row) as i32)
            }
            DataType::UInt64 => self.array.as_primitive::<UInt64Type>().value(self.row) as i64,
            _ => return None,
        })
    }

    /// Reads an unannotated integer, preserving its physical signedness.
    /// Nulls and other layouts have no integer value.
    pub fn integer(self) -> Option<i128> {
        use arrow_array::{cast::AsArray, types::*};

        if self.array.is_null(self.row) || !self.field.metadata().is_empty() { return None; }
        Some(match self.field.data_type() {
            DataType::UInt8 => i128::from(self.array.as_primitive::<UInt8Type>().value(self.row)),
            DataType::UInt16 => i128::from(self.array.as_primitive::<UInt16Type>().value(self.row)),
            DataType::UInt32 => i128::from(self.array.as_primitive::<UInt32Type>().value(self.row)),
            DataType::UInt64 => i128::from(self.array.as_primitive::<UInt64Type>().value(self.row)),
            _ => i128::from(self.signed_integer()?),
        })
    }

    /// Bounds the metadata allocated by `observed_type` without charging the selected payload bytes.
    pub fn observed_type_bytes(self) -> Result<usize> {
        fn add_child(bytes: usize, child: ArrowCell<'_>) -> Result<usize> {
            bytes
                .checked_add(child.observed_type_bytes()?)
                .ok_or_else(layout)
        }

        let cell = self.physical()?;
        if let Some((field, array, range)) = cell.sequence_range()
            && let Some(legs) = LeafLegs::observe(field, array, range)
        {
            return legs?.observed_type_bytes(cell.field.size());
        }
        let bytes = cell
            .field
            .size()
            .checked_mul(16)
            .and_then(|bytes| bytes.checked_add(256))
            .ok_or_else(layout)?;
        if let Some(mut children) = cell.structure() {
            children.try_fold(bytes, add_child)
        } else if let Some(mut children) = cell.sequence() {
            children.try_fold(bytes, |bytes, child| {
                if child.is_undefined()? {
                    return Err(Anomaly::from_code(crate::errors::ZERO_LEG_READ, "The bottom type has no values to read"));
                }
                add_child(bytes, child)
            })
        } else {
            Ok(bytes)
        }
    }

    /// Derives the type of this value using its selected children and union legs.
    pub fn observed_type(self) -> Result<LogicalType> {
        let cell = self.physical()?;
        let logical = cell.logical_type()?;
        Ok(match logical {
            LogicalType::Struct(_) => {
                let mut fields = StructFields::new();
                for child in cell.structure().ok_or_else(layout)? {
                    if fields
                        .insert(child.field.name().clone(), child.observed_type()?)
                        .is_some()
                    {
                        return Err(layout());
                    }
                }
                LogicalType::Struct(fields)
            }
            LogicalType::List {
                kind: ListKind::TimestampTzRange,
                ..
            } => {
                let element = LogicalType::Scalar(rtdb_value::logical::ScalarType::Timestamp {
                    unit: rtdb_value::logical::TimeUnit::Microsecond,
                    timezone: Some("UTC".into()),
                });
                LogicalType::List {
                    kind: ListKind::TimestampTzRange,
                    element: Box::new(element),
                }
            }
            LogicalType::List {
                kind: ListKind::Map { sorted },
                ..
            } => {
                let mut keys = LogicalType::Nothing;
                let mut values = LogicalType::Nothing;
                for entry in cell.sequence().ok_or_else(layout)? {
                    let mut fields = entry.structure().ok_or_else(layout)?;
                    let key = fields.next().ok_or_else(layout)?;
                    let value = fields.next().ok_or_else(layout)?;
                    keys = keys.join(&key.observed_type()?);
                    values = values.join(&value.observed_type()?);
                }
                let element = LogicalType::Struct(StructFields::from([
                    ("key".into(), keys),
                    ("value".into(), values),
                ]));
                LogicalType::List {
                    kind: ListKind::Map { sorted },
                    element: Box::new(element),
                }
            }
            LogicalType::List { kind, .. } => {
                if let Some(legs) = cell
                    .sequence_range()
                    .and_then(|(field, array, range)| LeafLegs::observe(field, array, range))
                {
                    return Ok(LogicalType::List {
                        kind,
                        element: Box::new(legs?.element_type()?),
                    });
                }
                let types = cell
                    .sequence()
                    .ok_or_else(layout)?
                    .map(Self::observed_type)
                    .collect::<Result<Vec<_>>>()?;
                LogicalType::List {
                    kind,
                    element: Box::new(LogicalType::join_all(&types)),
                }
            }
            logical => logical,
        })
    }

    pub fn physical(mut self) -> Result<Self> {
        while let Some(child) = self.selected_child()? {
            self = child;
        }
        Ok(self)
    }

    pub fn logical_position(self, logical: Option<&LogicalType>) -> Result<(Self, LogicalType)> {
        let derived;
        let logical = match logical {
            Some(logical) => logical,
            None => {
                derived = crate::from_field(self.field)?;
                &derived
            }
        };
        if *logical == LogicalType::Nothing {
            return Err(Anomaly::from_code(crate::errors::ZERO_LEG_READ, "The bottom type has no values to read"));
        }
        let Some(child) = self.selected_child()? else {
            return Ok((self, logical.clone()));
        };
        let selected = match (self.field.data_type(), logical) {
            (DataType::RunEndEncoded(..), LogicalType::RunEndEncoded { value, .. }) => Some(value.as_ref()),
            (DataType::Union(..), LogicalType::Union(legs)) => legs.iter().find(|leg| {
                crate::leg_name(leg).is_ok_and(|name| &name == child.field.name())
            }),
            _ => None,
        };
        child.logical_position(selected)
    }

    pub fn has_scalar_storage(self, scalar: &rtdb_value::logical::ScalarType) -> bool {
        crate::schema::scalar_reader_accepts(scalar, self.field.data_type())
    }

    fn selected_child(self) -> Result<Option<Self>> {
        let Self { field, array, row } = self;
        if field.data_type() != array.data_type() || row >= array.len() {
            return Err(layout());
        }
        Ok(Some(match field.data_type() {
                DataType::Union(fields, UnionMode::Dense) => {
                    let union = array.as_union();
                    let id = union.type_id(row);
                    let (_, field) = fields
                        .iter()
                        .find(|(tag, _)| *tag == id)
                        .ok_or_else(layout)?;
                    Self {
                        field,
                        array: union.child(id).as_ref(),
                        row: union.value_offset(row),
                    }
                }
                DataType::RunEndEncoded(ends, field) => {
                    macro_rules! run {
                        ($ty:ty) => {{
                            let run = array.as_run::<$ty>();
                            Self {
                                field,
                                array: run.values().as_ref(),
                                row: run.get_physical_index(row),
                            }
                        }};
                    }
                    match ends.data_type() {
                        DataType::Int16 => run!(Int16Type),
                        DataType::Int32 => run!(Int32Type),
                        DataType::Int64 => run!(Int64Type),
                        _ => return Err(layout()),
                    }
                }
                _ => return Ok(None),
        }))
    }

    pub fn logical_type(self) -> Result<LogicalType> {
        let cell = self.physical()?;
        if cell.is_undefined()? {
            return Ok(LogicalType::Nothing);
        }
        if cell.is_null()? {
            return Ok(LogicalType::Null);
        }
        crate::from_field(&cell.field.clone().with_nullable(false))
    }

    pub fn utf8(self) -> Option<&'a str> {
        let Self { field, array, row } = self.physical().ok()?;
        if field.data_type() != &DataType::Utf8
            || field.metadata().contains_key(crate::EXTENSION_NAME_KEY)
            || array.is_null(row)
        {
            return None;
        }
        Some(array.as_string::<i32>().value(row))
    }

    pub fn binary(self) -> Option<&'a [u8]> {
        let Self { field, array, row } = self.physical().ok()?;
        if field.data_type() != &DataType::Binary
            || field.metadata().contains_key(crate::EXTENSION_NAME_KEY)
            || array.is_null(row)
        {
            return None;
        }
        Some(array.as_binary::<i32>().value(row))
    }

    pub fn decimal_coefficient(self) -> Result<Option<(rtdb_value::decimal_arrow::DecimalParameters, [u8; 32])>> {
        let Self { field, array, row } = self.physical()?;
        let Some(parameters) = rtdb_value::decimal_arrow::decimal_field_parameters(field)? else {
            return Ok(None);
        };
        if array.is_null(row) {
            return Ok(None);
        }
        let mut coefficient = [0; 32];
        match field.data_type() {
            DataType::Decimal32(..) => coefficient[28..].copy_from_slice(
                &array
                    .as_primitive::<Decimal32Type>()
                    .value(row)
                    .to_be_bytes(),
            ),
            DataType::Decimal64(..) => coefficient[24..].copy_from_slice(
                &array
                    .as_primitive::<Decimal64Type>()
                    .value(row)
                    .to_be_bytes(),
            ),
            DataType::Decimal128(..) => coefficient[16..].copy_from_slice(
                &array
                    .as_primitive::<Decimal128Type>()
                    .value(row)
                    .to_be_bytes(),
            ),
            DataType::Decimal256(..) => {
                coefficient = array
                    .as_primitive::<Decimal256Type>()
                    .value(row)
                    .to_be_bytes()
            }
            _ => return Err(layout()),
        }
        Ok(Some((parameters, coefficient)))
    }

    pub fn zoned_micros(self) -> Option<rtdb_value::timestamp::Timestamp> {
        let Self { field, array, row } = self.physical().ok()?;
        if !matches!(
            field.data_type(),
            DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some(_))
        ) || array.is_null(row)
        {
            return None;
        }
        Some(rtdb_value::timestamp::Timestamp(
            array.as_primitive::<TimestampMicrosecondType>().value(row),
        ))
    }

    pub fn is_undefined(self) -> Result<bool> {
        let cell = self.physical()?;
        Ok(cell.field.data_type() == &DataType::Null && !cell.field.is_nullable())
    }

    /// Borrows the selected children of a physical list, fixed-size list, or map.
    pub fn sequence(self) -> Option<impl ExactSizeIterator<Item = Self> + 'a> {
        let (field, array, range) = self.sequence_range()?;
        Some(range.map(move |row| Self { field, array, row }))
    }

    pub fn sequence_range(self) -> Option<(&'a Field, &'a dyn Array, std::ops::Range<usize>)> {
        let Self { field, array, row } = self.physical().ok()?;
        if array.is_null(row) {
            return None;
        }
        let (element, values, from, to): (&Field, &dyn Array, usize, usize) =
            match field.data_type() {
                DataType::List(element) => {
                    let list = array.as_any().downcast_ref::<ListArray>()?;
                    let offsets = list.value_offsets();
                    (
                        element,
                        list.values().as_ref(),
                        offsets[row] as usize,
                        offsets[row + 1] as usize,
                    )
                }
                DataType::FixedSizeList(element, width) => {
                    let list = array.as_fixed_size_list();
                    let width = usize::try_from(*width).ok()?;
                    let from = row.checked_mul(width)?;
                    (element, list.values().as_ref(), from, from.checked_add(width)?)
                }
                DataType::Map(element, _) => {
                    let map = array.as_map();
                    let offsets = map.value_offsets();
                    (
                        element,
                        map.entries(),
                        offsets[row] as usize,
                        offsets[row + 1] as usize,
                    )
                }
                _ => return None,
            };
        (from <= to && to <= values.len()).then_some((element, values, from..to))
    }

    pub fn numeric_list_span(self) -> Option<rtdb_value::numeric_list::NumericSpan<'a>> {
        let (_, _, range) = self.sequence_range()?;
        self.numeric_list_span_range(0..range.len())
    }

    pub fn numeric_list_span_range(self, selection: std::ops::Range<usize>) -> Option<rtdb_value::numeric_list::NumericSpan<'a>> {
        if !matches!(self.sequence_kind()?, ListKind::List | ListKind::FixedSizeList(_)) { return None; }
        let (field, array, range) = self.sequence_range()?;
        if selection.start > selection.end || selection.end > range.len() { return None; }
        crate::from_field(field).ok()?;
        rtdb_value::numeric_list::NumericSpan::selected(field, array, range.start + selection.start..range.start + selection.end)
    }

    /// Borrows a floating-point list's child array and the positions used by this cell.
    /// Supports Float32, Float64, and dense unions of those widths with optional nulls.
    pub fn float_list_span(self) -> Option<(rtdb_value::list_value::ListView<'a>, std::ops::Range<usize>)> {
        use arrow_array::{Float32Array, Float64Array, UnionArray};
        use rtdb_value::list_value::{ListValue, ListView};

        if !matches!(self.sequence_kind()?, ListKind::List | ListKind::FixedSizeList(_)) { return None; }
        let (field, array, range) = self.sequence_range()?;
        if !field.metadata().is_empty() { return None; }
        let values = match field.data_type() {
            DataType::Float32 => ListView::F32(array.as_any().downcast_ref::<Float32Array>()?),
            DataType::Float64 => ListView::F64(array.as_any().downcast_ref::<Float64Array>()?),
            ty if ListValue::supports_float_union(ty) => ListView::Union(array.as_any().downcast_ref::<UnionArray>()?),
            _ => return None,
        };
        Some((values, range))
    }

    /// Counts the selected physical payload using only the active children.
    pub fn payload_bytes(self) -> Result<usize> {
        let cell = self.physical()?;
        if cell.is_null()? {
            return Ok(0);
        }
        let Self { field, array, row } = cell;
        let size = match field.data_type() {
            DataType::Utf8 => array.as_string::<i32>().value(row).len(),
            DataType::Binary => array.as_binary::<i32>().value(row).len(),
            DataType::FixedSizeBinary(width) => usize::try_from(*width).map_err(|_| layout())?,
            DataType::Struct(_) => {
                cell.structure()
                    .ok_or_else(layout)?
                    .try_fold(0usize, |total, child| {
                        total
                            .checked_add(child.field.name().len() + 64)
                            .and_then(|size| size.checked_add(child.payload_bytes().ok()?))
                            .ok_or_else(layout)
                    })?
            }
            DataType::List(_) | DataType::FixedSizeList(..) | DataType::Map(..) => cell
                .sequence()
                .ok_or_else(layout)?
                .try_fold(0usize, |total, child| {
                    total
                        .checked_add(child.payload_bytes()?)
                        .and_then(|size| size.checked_add(32))
                        .ok_or_else(layout)
                })?,
            DataType::Timestamp(_, timezone) => 32 + timezone.as_ref().map_or(0, |zone| zone.len()),
            _ => 32,
        };
        Ok(size)
    }

    pub fn sequence_kind(self) -> Option<ListKind> {
        let cell = self.physical().ok()?;
        Some(
            match (cell.field.data_type(), cell.field.extension_type_name().and_then(crate::ExtensionType::from_name)) {
                (DataType::List(_), Some(crate::ExtensionType::Set)) => ListKind::Set,
                (DataType::List(_), None) if cell.field.extension_type_name().is_none() => ListKind::List,
                (DataType::FixedSizeList(_, 2), Some(crate::ExtensionType::TimestampTzRange)) => {
                    ListKind::TimestampTzRange
                }
                (DataType::FixedSizeList(_, width), None) if cell.field.extension_type_name().is_none() => ListKind::FixedSizeList(*width),
                (DataType::Map(_, sorted), None) if cell.field.extension_type_name().is_none() => ListKind::Map { sorted: *sorted },
                _ => return None,
            },
        )
    }

    pub fn structure(self) -> Option<impl ExactSizeIterator<Item = Self> + 'a> {
        let Self { field, array, row } = self.physical().ok()?;
        let DataType::Struct(fields) = field.data_type() else {
            return None;
        };
        if field.metadata().contains_key(crate::EXTENSION_NAME_KEY) || array.is_null(row) {
            return None;
        }
        let structure = array.as_any().downcast_ref::<StructArray>()?;
        Some(
            fields
                .iter()
                .zip(structure.columns())
                .map(move |(field, array)| Self {
                    field,
                    array: array.as_ref(),
                    row,
                }),
        )
    }

    pub fn is_null(self) -> Result<bool> {
        let Self { field, array, row } = self.physical()?;
        Ok(field.data_type() == &DataType::Null || array.is_null(row))
    }
}

/// The legs a sequence of unannotated numeric or null elements selects, in the order its elements first select them.
/// Every element of one leg has the same observed type, so the element type is decided once per leg rather than once per element.
struct LeafLegs<'a> {
    seen: Vec<LeafLeg<'a>>,
}

#[derive(Clone, Copy)]
struct LeafLeg<'a> {
    field: &'a Field,
    null: bool,
    count: usize,
}

impl<'a> LeafLegs<'a> {
    fn observe(field: &'a Field, values: &'a dyn Array, range: std::ops::Range<usize>) -> Option<Result<Self>> {
        if field.data_type() != values.data_type() {
            return None;
        }
        let mut legs = Self { seen: Vec::new() };
        match field.data_type() {
            DataType::Union(fields, UnionMode::Dense) => {
                if !fields.iter().all(|(_, field)| leaf(field)) {
                    return None;
                }
                let union = values.as_union();
                for row in range {
                    let id = union.type_id(row);
                    let Some((_, field)) = fields.iter().find(|(tag, _)| *tag == id) else {
                        return Some(Err(layout()));
                    };
                    let child = union.child(id);
                    let offset = union.value_offset(row);
                    if child.data_type() != field.data_type() || offset >= child.len() {
                        return Some(Err(layout()));
                    }
                    legs.add(field, field.data_type() == &DataType::Null || child.is_null(offset));
                }
            }
            _ if leaf(field) => {
                if field.data_type() == &DataType::Null {
                    if !range.is_empty() {
                        legs.seen.push(LeafLeg { field, null: true, count: range.len() });
                    }
                } else {
                    for row in range {
                        legs.add(field, values.is_null(row));
                    }
                }
            }
            _ => return None,
        }
        Some(Ok(legs))
    }

    fn add(&mut self, field: &'a Field, null: bool) {
        match self.seen.iter_mut().find(|leg| std::ptr::eq(leg.field, field) && leg.null == null) {
            Some(leg) => leg.count += 1,
            None => self.seen.push(LeafLeg { field, null, count: 1 }),
        }
    }

    fn element_type(&self) -> Result<LogicalType> {
        let types = self.seen.iter().map(|leg| leg.observed_type()).collect::<Result<Vec<_>>>()?;
        Ok(LogicalType::join_all(&types))
    }

    fn observed_type_bytes(&self, parent: usize) -> Result<usize> {
        let bytes = parent.checked_mul(16).and_then(|bytes| bytes.checked_add(256)).ok_or_else(layout)?;
        self.seen.iter().try_fold(bytes, |bytes, leg| {
            if leg.undefined() {
                return Err(Anomaly::from_code(crate::errors::ZERO_LEG_READ, "The bottom type has no values to read"));
            }
            leg.field.size().checked_mul(16)
                .and_then(|child| child.checked_add(256))
                .and_then(|child| child.checked_mul(leg.count))
                .and_then(|child| bytes.checked_add(child))
                .ok_or_else(layout)
        })
    }
}

impl LeafLeg<'_> {
    fn undefined(self) -> bool { self.field.data_type() == &DataType::Null && !self.field.is_nullable() }

    fn observed_type(self) -> Result<LogicalType> {
        if self.undefined() {
            Ok(LogicalType::Nothing)
        } else if self.null {
            Ok(LogicalType::Null)
        } else {
            crate::from_field(&self.field.clone().with_nullable(false))
        }
    }
}

/// An element whose observed type depends only on its field and its validity.
fn leaf(field: &Field) -> bool {
    if field.metadata().contains_key(crate::EXTENSION_NAME_KEY) { return false; }
    matches!(field.data_type(), DataType::Null
        | DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
        | DataType::Float16 | DataType::Float32 | DataType::Float64
        | DataType::Decimal32(..) | DataType::Decimal64(..) | DataType::Decimal128(..) | DataType::Decimal256(..))
}

fn layout() -> Anomaly {
    Anomaly::from_code(crate::errors::ARROW_CELL, "Cell and field disagree with their Arrow layout")
}
