use arrow_array::{Array, RecordBatch, StructArray};
use arrow_schema::{DataType, Field, UnionMode};
use rtdb_value::{error::{Anomaly, Result}, logical::{ListKind, LogicalType, TimeUnit}, ordered::StructFields};

use crate::{column_type::ColumnKind, raw_cell::{self, Raw}, scalar_table::scalar_unit};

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

    /// The value of a cell that is no null and whose column has no extension name.
    fn unannotated(self) -> Option<(ColumnKind, Raw<'a>)> {
        let Self { field, array, row } = self.physical().ok()?;
        if field.metadata().contains_key(crate::EXTENSION_NAME_KEY) || array.is_null(row) { return None; }
        raw_cell::read(array, row).ok()?
    }

    pub fn int64(self) -> Option<i64> {
        match self.unannotated()? { (_, Raw::I64(value)) => Some(value), _ => None }
    }

    /// Reads an unannotated timestamp in microseconds, whatever unit its array holds.
    /// Nulls and other layouts have no timestamp value.
    pub fn timestamp_micros(self) -> Option<i64> {
        let (ColumnKind::Timestamp { unit, .. }, Raw::Count64(ticks)) = self.unannotated()? else { return None; };
        scalar_unit(unit).rescale_ticks(ticks, TimeUnit::Microsecond).ok()
    }

    pub fn list(self) -> Option<impl ExactSizeIterator<Item = Self> + 'a> {
        if self.sequence_kind() != Some(ListKind::List) {
            return None;
        }
        self.sequence()
    }

    pub fn signed_integer(self) -> Option<i64> {
        if self.array.is_null(self.row) || !self.field.metadata().is_empty() {
            return None;
        }
        raw_cell::read(self.array, self.row).ok()??.1.signed()
    }

    /// Reads an unannotated integer, preserving its physical signedness.
    /// Nulls and other layouts have no integer value.
    pub fn integer(self) -> Option<i128> {
        if self.array.is_null(self.row) || !self.field.metadata().is_empty() { return None; }
        let (_, raw) = raw_cell::read(self.array, self.row).ok()??;
        raw.unsigned().map(i128::from).or_else(|| raw.signed().map(i128::from))
    }

    /// Bounds the metadata allocated by `observed_type` without charging the selected payload bytes.
    pub fn observed_type_bytes(self) -> Result<usize> {
        fn add_child(bytes: usize, child: ArrowCell<'_>) -> Result<usize> {
            rtdb_value::byte_sum::ByteSum::of(bytes).plus(child.observed_type_bytes()?).bytes_or(layout)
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
        while let Some(held) = self.held()? {
            self = Self { field: held.field, array: held.array, row: held.row };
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
        let Some(held) = self.held()? else {
            return Ok((self, logical.clone()));
        };
        let selected = crate::values::held_type(logical, &held)?;
        Self { field: held.field, array: held.array, row: held.row }.logical_position(Some(&*selected))
    }

    pub fn has_scalar_storage(self, scalar: &rtdb_value::logical::ScalarType) -> bool {
        crate::schema::scalar_reader_accepts(scalar, self.field.data_type())
    }

    fn held(self) -> Result<Option<crate::parts::Held<'a, 'a>>> {
        let Self { field, array, row } = self;
        if field.data_type() != array.data_type() || row >= array.len() {
            return Err(layout());
        }
        crate::parts::held(field, array, row).map_err(|_| layout())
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
        match self.unannotated()? { (_, Raw::Text(text)) => Some(text), _ => None }
    }

    pub fn binary(self) -> Option<&'a [u8]> {
        match self.unannotated()? { (_, Raw::Bytes(bytes)) => Some(bytes), _ => None }
    }

    pub fn decimal_coefficient(self) -> Result<Option<(rtdb_value::decimal_arrow::DecimalParameters, [u8; 32])>> {
        let Self { field, array, row } = self.physical()?;
        let Some(parameters) = rtdb_value::decimal_arrow::decimal_field_parameters(field)? else {
            return Ok(None);
        };
        if array.is_null(row) {
            return Ok(None);
        }
        match raw_cell::read(array, row)? {
            Some((_, Raw::Coefficient { bytes, .. })) => Ok(Some((parameters, bytes))),
            _ => Err(layout()),
        }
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
        let (DataType::List(element) | DataType::FixedSizeList(element, _) | DataType::Map(element, _)) = field.data_type() else {
            return None;
        };
        let (values, range) = crate::parts::children(array, row).ok()?;
        Some((element, values, range))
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
            _ => match raw_cell::read(array, row)? {
                Some((_, Raw::Text(text))) => text.len(),
                Some((_, Raw::Bytes(bytes) | Raw::Fixed(bytes))) => bytes.len(),
                _ => 32,
            },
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
                for row in range {
                    let Ok(leg) = crate::parts::leg(fields, values, row) else { return Some(Err(layout())); };
                    if leg.array.data_type() != leg.field.data_type() { return Some(Err(layout())); }
                    legs.add(leg.field, leg.field.data_type() == &DataType::Null || leg.array.is_null(leg.row));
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
