use arrow_array::{Array, RecordBatch, StructArray};
use arrow_schema::{DataType, Field, UnionMode};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{logical::{ListKind, LogicalType, TimeUnit}, ordered::StructFields}};

use crate::cell_step;
use crate::raw_cell::{self, Raw};
use rtdb_storage_encoding::{column_type::ColumnKind, scalar_table::{is_number, scalar_unit}};

/// Whether a plain list child can be lent to an expression without changing its read semantics.
pub fn lendable_list_child(field: &Field) -> bool {
    if !field.metadata().is_empty() { return false; }
    match field.data_type() {
        DataType::Null => field.is_nullable(),
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        | DataType::Float16 | DataType::Float32 | DataType::Float64 => true,
        _ => lendable_scalar(field),
    }
}

fn lendable_scalar(field: &Field) -> bool {
    matches!(rtdb_storage_encoding::scalar_list::ScalarList::supported_type(field), Some(
        rtdb_storage_encoding::logical::ScalarType::Bool | rtdb_storage_encoding::logical::ScalarType::Utf8
        | rtdb_storage_encoding::logical::ScalarType::Binary | rtdb_storage_encoding::logical::ScalarType::FixedSizeBinary(_)
        | rtdb_storage_encoding::logical::ScalarType::Time { .. } | rtdb_storage_encoding::logical::ScalarType::Timestamp { .. }
        | rtdb_storage_encoding::logical::ScalarType::Duration(_)
    ))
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
        let Self { array, row, .. } = self.plain_present()?;
        raw_cell::read(array, row).ok()?
    }

    fn plain_present(self) -> Option<Self> {
        let cell @ Self { field, array, row } = self.physical().ok()?;
        cell_step::cell_is_unannotated_present(
            field.metadata().contains_key(crate::EXTENSION_NAME_KEY),
            array.is_null(row),
        ).then_some(cell)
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
        if !cell_step::cell_is_plain_integer_readable(
            self.array.is_null(self.row),
            self.field.metadata().is_empty(),
        ) {
            return None;
        }
        raw_cell::read(self.array, self.row).ok()??.1.signed()
    }

    /// Reads an unannotated integer, preserving its physical signedness.
    /// Nulls and other layouts have no integer value.
    pub fn integer(self) -> Option<i128> {
        if !cell_step::cell_is_plain_integer_readable(
            self.array.is_null(self.row),
            self.field.metadata().is_empty(),
        ) {
            return None;
        }
        let (_, raw) = raw_cell::read(self.array, self.row).ok()??;
        raw.unsigned().map(i128::from).or_else(|| raw.signed().map(i128::from))
    }

    /// Bounds the metadata allocated by `observed_type` without charging the selected payload bytes.
    pub fn observed_type_bytes(self) -> Result<usize> {
        let cell = self.physical()?;
        if let Some((field, array, range)) = cell.sequence_range()
            && let Some(legs) = LeafLegs::observe(field, array, range)
        {
            return legs?.observed_type_bytes(cell.field.size());
        }
        cell.child_type_bytes()
    }

    fn child_type_bytes(self) -> Result<usize> {
        fn add_child(bytes: usize, child: ArrowCell<'_>) -> Result<usize> {
            rtdb_storage_encoding::byte_sum::ByteSum::of(bytes).plus(child.observed_type_bytes()?).bytes_or(layout)
        }
        let cell = self;
        let bytes = cell_step::cell_type_overhead_bytes(cell.field.size()).ok_or_else(layout)?;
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
        match cell.logical_type()? {
            LogicalType::Struct(_) => cell.observed_struct_type(),
            LogicalType::List { kind: ListKind::TimestampTzRange, .. } => Ok(observed_tstz_range_type()),
            LogicalType::List { kind: ListKind::Map { sorted }, .. } => cell.observed_map_type(sorted),
            LogicalType::List { kind, .. } => cell.observed_list_type(kind),
            logical => Ok(logical),
        }
    }

    fn observed_struct_type(self) -> Result<LogicalType> {
        let mut fields = StructFields::new();
        for child in self.structure().ok_or_else(layout)? {
            if fields.insert(child.field.name().clone(), child.observed_type()?).is_some() {
                return Err(layout());
            }
        }
        Ok(LogicalType::Struct(fields))
    }

    fn observed_map_type(self, sorted: bool) -> Result<LogicalType> {
        let mut keys = LogicalType::Nothing;
        let mut values = LogicalType::Nothing;
        for entry in self.sequence().ok_or_else(layout)? {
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
        Ok(LogicalType::List { kind: ListKind::Map { sorted }, element: Box::new(element) })
    }

    fn observed_list_type(self, kind: ListKind) -> Result<LogicalType> {
        if let Some(legs) = self
            .sequence_range()
            .and_then(|(field, array, range)| LeafLegs::observe(field, array, range))
        {
            return Ok(LogicalType::List { kind, element: Box::new(legs?.element_type()?) });
        }
        let types = self.sequence().ok_or_else(layout)?.map(Self::observed_type).collect::<Result<Vec<_>>>()?;
        Ok(LogicalType::List { kind, element: Box::new(LogicalType::join_all(&types)) })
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
        let selected = crate::parts::held_type(logical, &held)?;
        Self { field: held.field, array: held.array, row: held.row }.logical_position(Some(&*selected))
    }

    pub fn has_scalar_storage(self, scalar: &rtdb_storage_encoding::logical::ScalarType) -> bool {
        crate::schema::scalar_reader_accepts(scalar, self.field.data_type())
    }

    fn held(self) -> Result<Option<crate::parts::Held<'a, 'a>>> {
        let Self { field, array, row } = self;
        if !cell_step::cell_layout_valid(field.data_type() == array.data_type(), row, array.len()) {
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

    pub fn decimal_coefficient(self) -> Result<Option<(rtdb_storage_encoding::decimal_arrow::DecimalParameters, [u8; 32])>> {
        let Self { field, array, row } = self.physical()?;
        let Some(parameters) = rtdb_storage_encoding::decimal_arrow::decimal_field_parameters(field)? else {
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
        Ok(cell_step::cell_is_undefined(
            cell.field.data_type() == &DataType::Null,
            cell.field.is_nullable(),
        ))
    }

    /// Borrows the selected children of a physical list, fixed-size list, or map.
    pub fn sequence(self) -> Option<impl ExactSizeIterator<Item = Self> + 'a> {
        let (field, array, range) = self.sequence_range()?;
        Some(range.map(move |row| Self { field, array, row }))
    }

    pub fn sequence_range(self) -> Option<(&'a Field, &'a dyn Array, std::ops::Range<usize>)> {
        self.physical().ok()?.physical_sequence()
    }

    fn physical_sequence(self) -> Option<(&'a Field, &'a dyn Array, std::ops::Range<usize>)> {
        let Self { field, array, row } = self;
        if array.is_null(row) {
            return None;
        }
        let (DataType::List(element) | DataType::FixedSizeList(element, _) | DataType::Map(element, _)) = field.data_type() else {
            return None;
        };
        let (values, range) = crate::parts::children(array, row).ok()?;
        Some((element, values, range))
    }

    pub fn numeric_list_span(self) -> Option<rtdb_storage_encoding::numeric_list::NumericSpan<'a>> {
        let (_, _, range) = self.sequence_range()?;
        self.numeric_list_span_range(0..range.len())
    }

    pub fn numeric_list_span_range(self, selection: std::ops::Range<usize>) -> Option<rtdb_storage_encoding::numeric_list::NumericSpan<'a>> {
        let (field, array, range) = self.vector_range()?;
        let (start, end) = cell_step::span_selection_bounds(
            range.start,
            range.len(),
            selection.start,
            selection.end,
        )?;
        crate::from_field(field).ok()?;
        rtdb_storage_encoding::numeric_list::NumericSpan::selected(field, array, start..end)
    }

    /// Borrows a floating-point list's child array and the positions used by this cell.
    /// Supports Float32, Float64, and dense unions of those widths with optional nulls.
    pub fn float_list_span(self) -> Option<(rtdb_storage_encoding::list_value::ListView<'a>, std::ops::Range<usize>)> {
        let (field, array, range) = self.vector_range()?;
        if !field.metadata().is_empty() { return None; }
        Some((Self::float_view(field, array)?, range))
    }

    fn vector_range(self) -> Option<(&'a Field, &'a dyn Array, std::ops::Range<usize>)> {
        let kind = self.sequence_kind()?;
        if !cell_step::vector_kind(kind == ListKind::List, matches!(kind, ListKind::FixedSizeList(_))) { return None; }
        self.sequence_range()
    }

    fn float_view(field: &Field, array: &'a dyn Array) -> Option<rtdb_storage_encoding::list_value::ListView<'a>> {
        use arrow_array::{Float32Array, Float64Array, UnionArray};
        use rtdb_storage_encoding::list_value::{ListValue, ListView};
        let values = match field.data_type() {
            DataType::Float32 => ListView::F32(array.as_any().downcast_ref::<Float32Array>()?),
            DataType::Float64 => ListView::F64(array.as_any().downcast_ref::<Float64Array>()?),
            ty if ListValue::supports_float_union(ty) => ListView::Union(array.as_any().downcast_ref::<UnionArray>()?),
            _ => return None,
        };
        Some(values)
    }

    /// Counts the selected physical payload using only the active children.
    pub fn payload_bytes(self) -> Result<usize> {
        let cell = self.physical()?;
        if cell.is_null()? {
            return Ok(0);
        }
        cell.present_payload()
    }

    fn present_payload(self) -> Result<usize> {
        match self.field.data_type() {
            DataType::Struct(_) => self.struct_payload_bytes(),
            DataType::List(_) | DataType::FixedSizeList(..) | DataType::Map(..) => self.sequence_payload_bytes(),
            DataType::Timestamp(_, timezone) => {
                let tz_len = match timezone { Some(zone) => zone.len(), None => 0 };
                cell_step::timestamp_payload_bytes(tz_len).ok_or_else(layout)
            }
            _ => scalar_payload_bytes(self.array, self.row),
        }
    }

    fn struct_payload_bytes(self) -> Result<usize> {
        self.structure()
            .ok_or_else(layout)?
            .try_fold(0usize, |total, child| {
                let child_bytes = child.payload_bytes()?;
                cell_step::struct_field_payload_bytes(total, child.field.name().len(), child_bytes)
                    .ok_or_else(layout)
            })
    }

    fn sequence_payload_bytes(self) -> Result<usize> {
        self.sequence()
            .ok_or_else(layout)?
            .try_fold(0usize, |total, child| {
                let child_bytes = child.payload_bytes()?;
                cell_step::sequence_item_payload_bytes(total, child_bytes).ok_or_else(layout)
            })
    }

    pub fn sequence_kind(self) -> Option<ListKind> {
        let cell = self.physical().ok()?;
        let extension = match cell.field.extension_type_name() {
            Some(name) => Some(crate::ExtensionType::from_name(name)?),
            None => None,
        };
        crate::schema::list_of(cell.field.data_type(), extension).map(|(kind, _)| kind)
    }

    pub fn structure(self) -> Option<impl ExactSizeIterator<Item = Self> + 'a> {
        let Self { field, array, row } = self.plain_present()?;
        let DataType::Struct(fields) = field.data_type() else {
            return None;
        };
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
        Ok(cell_step::cell_is_null_value(
            field.data_type() == &DataType::Null,
            array.is_null(row),
        ))
    }
}

fn observed_tstz_range_type() -> LogicalType {
    let element = LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Timestamp {
        unit: rtdb_storage_encoding::logical::TimeUnit::Microsecond,
        timezone: Some("UTC".into()),
    });
    LogicalType::List { kind: ListKind::TimestampTzRange, element: Box::new(element) }
}

fn scalar_payload_bytes(array: &dyn Array, row: usize) -> Result<usize> {
    Ok(match raw_cell::read(array, row)? {
        Some((_, Raw::Text(text))) => text.len(),
        Some((_, Raw::Bytes(bytes) | Raw::Fixed(bytes))) => bytes.len(),
        _ => 32,
    })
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
        match field.data_type() {
            DataType::Union(fields, UnionMode::Dense) => Self::observe_dense_union(fields, values, range),
            _ if leaf(field) => Some(Ok(Self::observe_scalar_leaf(field, values, range))),
            _ => None,
        }
    }

    fn observe_dense_union(
        fields: &'a arrow_schema::UnionFields,
        values: &'a dyn Array,
        range: std::ops::Range<usize>,
    ) -> Option<Result<Self>> {
        if !fields.iter().all(|(_, field)| leaf(field)) {
            return None;
        }
        Some(Self::read_dense_legs(fields, values, range))
    }

    fn read_dense_legs(fields: &'a arrow_schema::UnionFields, values: &'a dyn Array, range: std::ops::Range<usize>) -> Result<Self> {
        let mut legs = Self { seen: Vec::new() };
        for row in range {
            let leg = crate::parts::leg(fields, values, row).map_err(|_| layout())?;
            if leg.array.data_type() != leg.field.data_type() { return Err(layout()); }
            let is_null = cell_step::cell_is_null_value(
                leg.field.data_type() == &DataType::Null,
                leg.array.is_null(leg.row),
            );
            legs.add(leg.field, is_null);
        }
        Ok(legs)
    }

    fn observe_scalar_leaf(field: &'a Field, values: &'a dyn Array, range: std::ops::Range<usize>) -> Self {
        let mut legs = Self { seen: Vec::new() };
        if field.data_type() == &DataType::Null {
            if !range.is_empty() {
                legs.seen.push(LeafLeg { field, null: true, count: range.len() });
            }
        } else {
            for row in range {
                legs.add(field, values.is_null(row));
            }
        }
        legs
    }

    fn add(&mut self, field: &'a Field, null: bool) {
        match self.seen.iter_mut().find(|leg| cell_step::leaf_leg_matches(std::ptr::eq(leg.field, field), leg.null, null)) {
            Some(leg) => leg.count += 1,
            None => self.seen.push(LeafLeg { field, null, count: 1 }),
        }
    }

    fn element_type(&self) -> Result<LogicalType> {
        let types = self.seen.iter().map(|leg| leg.observed_type()).collect::<Result<Vec<_>>>()?;
        Ok(LogicalType::join_all(&types))
    }

    fn observed_type_bytes(&self, parent: usize) -> Result<usize> {
        let bytes = cell_step::cell_type_overhead_bytes(parent).ok_or_else(layout)?;
        self.seen.iter().try_fold(bytes, |bytes, leg| {
            if leg.undefined() {
                return Err(Anomaly::from_code(crate::errors::ZERO_LEG_READ, "The bottom type has no values to read"));
            }
            cell_step::leaf_leg_type_bytes(leg.field.size(), leg.count, bytes).ok_or_else(layout)
        })
    }
}

impl LeafLeg<'_> {
    fn undefined(self) -> bool {
        cell_step::cell_is_undefined(self.field.data_type() == &DataType::Null, self.field.is_nullable())
    }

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
    field.data_type() == &DataType::Null || ColumnKind::of(field.data_type()).is_some_and(is_number)
}

fn layout() -> Anomaly {
    Anomaly::from_code(crate::errors::ARROW_CELL, "Cell and field disagree with their Arrow layout")
}
