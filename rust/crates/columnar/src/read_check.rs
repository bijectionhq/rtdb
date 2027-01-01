use std::sync::Arc;
use arrow_array::{Array, cast::AsArray};
use arrow_schema::{DataType, Field, UnionMode};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{logical::{ListKind, LogicalType, ScalarType}, list_value::ListValue, uri::UriParts, value::Value}};

use crate::{EXTENSION_NAME_KEY, from_field, leg_name, read_value_as, schema::scalar_reader_accepts, to_field};
use rtdb_budget::memory::MemoryBudget;
use crate::{parts::held_type, read_rules::{self, Reading, Shape}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_check_step;

/// What a stored cell is to whoever counts the cells of a page.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoredCell {
    Absent,
    Present,
    /// It holds something that no reader decodes.
    Unread,
}

pub struct ColumnPresence<'a> {
    field: &'a Field,
    logical: LogicalType,
    plan: Option<ReadPlan>,
    check: bool,
}

impl<'a> ColumnPresence<'a> {
    pub fn new(field: &'a Field) -> Result<Self> {
        let logical = from_field(field)?;
        let plan = ambiguous_union(field, &logical)?.then(|| ReadPlan::new(field, &logical));
        Ok(Self { field, logical, plan, check: needs_check(field, false) })
    }

    pub fn is_bottom(&self) -> bool { self.logical == LogicalType::Nothing }

    pub fn uses_parent_validity(&self) -> bool {
        read_check_step::parent_validity(self.plan.is_some(), self.check,
            matches!(self.field.data_type(), DataType::Null | DataType::Union(..) | DataType::RunEndEncoded(..)))
    }

    /// Checks a stored event slot and reports whether its logical read follows its physical layout.
    pub fn validate_stored(&self, array: &dyn Array, row: usize) -> Result<bool> {
        if self.is_bottom() { return Ok(true); }
        if row >= array.len() { return Err(Anomaly::from_code(crate::errors::ROW_INDEX, "Cell index exceeds array length")); }
        if array.data_type() != self.field.data_type() { return Err(layout()); }
        if self.plan.is_some() {
            return present_as(&self.logical, self.field, array, row).map(|(_, follows_layout)| follows_layout);
        }
        self.is_present(array, row)?;
        Ok(true)
    }

    /// Returns the logical field for a validated alias that can use the selected leaf's buffers.
    pub fn stored_alias(&self, array: &dyn Array, row: usize) -> Result<Option<Field>> {
        stored_alias(&self.logical, self.field, array, row)
    }

    pub fn is_present(&self, array: &dyn Array, row: usize) -> Result<bool> {
        if !read_check_step::cell_admitted(row, array.len(), array.data_type() == self.field.data_type()) { return Err(layout()); }
        if let Some(plan) = &self.plan {
            return Ok(plan.check(self.field, array, row, None)? != ReadKind::Absent);
        }
        if self.check { check_cell(self.field, array, row, false)?; }
        present(self.field, array, row)
    }

    /// The cell for a count, which a damaged one does not stop. It is not absent: a page that counts it so would be passed over
    /// by a search that has to meet it.
    pub fn stored(&self, array: &dyn Array, row: usize) -> Result<StoredCell> {
        if !read_check_step::cell_admitted(row, array.len(), array.data_type() == self.field.data_type()) { return Err(layout()); }
        Ok(self.is_present(array, row).map_or(StoredCell::Unread, |present| {
            if present { StoredCell::Present } else { StoredCell::Absent }
        }))
    }
}

fn stored_alias(logical: &LogicalType, field: &Field, array: &dyn Array, row: usize) -> Result<Option<Field>> {
    if let Some(held) = crate::parts::held(field, array, row)? {
        return stored_alias(held_type(logical, &held)?.as_ref(), held.field, held.array, held.row);
    }
    let expected = to_field(field.name(), logical)?;
    Ok(read_check_step::stored_alias(expected.data_type() == field.data_type(), expected.metadata() == field.metadata()).then_some(expected))
}

// A named union leg can override its child's type. Track whether the read
// uses the child's stored representation as well as whether it is present.
fn present_as(logical: &LogicalType, field: &Field, array: &dyn Array, row: usize) -> Result<(bool, bool)> {
    if logical == &LogicalType::Nothing {
        return Err(Anomaly::from_code(crate::errors::ZERO_LEG_READ, "The bottom type has no values to read"));
    }
    if let Some(held) = crate::parts::held(field, array, row)? {
        return present_as(held_type(logical, &held)?.as_ref(), held.field, held.array, held.row);
    }
    if let Some(follows) = read_check_step::absent_layout(
        field.data_type() == &DataType::Null, field.is_nullable(), array.is_null(row), logical == &LogicalType::Null,
    ) { return Ok((false, follows)); }
    present_leaf(logical, field, array, row)
}

fn present_leaf(logical: &LogicalType, field: &Field, array: &dyn Array, row: usize) -> Result<(bool, bool)> {
    let physical = from_field(field)?;
    let physical = required(&physical);
    let logical = required(logical);
    if physical == logical && !ambiguous_union(field, logical)? {
        if needs_check(field, false) { check_cell(field, array, row, false)?; }
        return Ok((true, true));
    }
    present_converted(field, array, row, physical, logical)
}

fn present_converted(field: &Field, array: &dyn Array, row: usize, physical: &LogicalType, logical: &LogicalType) -> Result<(bool, bool)> {
    match (field.data_type(), logical) {
        (DataType::Struct(fields), LogicalType::Struct(types)) => struct_present(fields, types, array, row),
        (DataType::List(_) | DataType::FixedSizeList(_, _),
            LogicalType::List { kind: kind @ (ListKind::List | ListKind::Set | ListKind::FixedSizeList(_)), element }) =>
            list_present(field, array, row, physical, kind, element),
        (_, LogicalType::Scalar(_)) => scalar_present(field, array, row, logical),
        _ => read_value_as(logical, field, array, row).map(decoded_presence),
    }
}

fn decoded_presence(value: Value) -> (bool, bool) {
    (read_check_step::decoded_present(matches!(value, Value::Null), matches!(value, Value::Undefined)), false)
}

fn list_values<'a>(field: &'a Field, array: &dyn Array, row: usize) -> Result<(&'a Field, arrow_array::ArrayRef)> {
    match field.data_type() {
        DataType::List(child) => Ok((child, array.as_list::<i32>().value(row))),
        DataType::FixedSizeList(child, _) => Ok((child, array.as_fixed_size_list().value(row))),
        _ => Err(layout()),
    }
}

fn struct_present(fields: &arrow_schema::Fields, types: &rtdb_storage_encoding::ordered::StructFields<LogicalType>, array: &dyn Array, row: usize) -> Result<(bool, bool)> {
    let mut follows_layout = true;
    for (field, child) in fields.iter().zip(array.as_struct().columns()) {
        let ty = types.get(field.name()).ok_or_else(layout)?;
        follows_layout &= if ty == &LogicalType::Nothing {
            read_check_step::bottom_storage(field.data_type() == &DataType::Null, field.is_nullable())
        } else {
            present_as(ty, field, child.as_ref(), row)?.1
        };
    }
    Ok((true, follows_layout))
}

fn list_present(field: &Field, array: &dyn Array, row: usize, physical: &LogicalType, kind: &ListKind, element: &LogicalType) -> Result<(bool, bool)> {
    let (field, values) = list_values(field, array, row)?;
    let mut follows_layout = matches!(physical, LogicalType::List { kind: stored, .. } if stored == kind);
    for row in 0..values.len() { follows_layout &= present_as(element, field, values.as_ref(), row)?.1; }
    Ok((true, follows_layout))
}

fn scalar_present(field: &Field, array: &dyn Array, row: usize, logical: &LogicalType) -> Result<(bool, bool)> {
    let expected = to_field(field.name(), logical)?;
    if expected.data_type() == array.data_type() {
        if needs_check(&expected, false) { check_cell(&expected, array, row, false)?; }
        Ok((true, false))
    } else {
        Ok((!matches!(read_value_as(logical, field, array, row)?, Value::Null | Value::Undefined), false))
    }
}

fn required(ty: &LogicalType) -> &LogicalType {
    match ty { LogicalType::Maybe(value) => value, other => other }
}

fn present(field: &Field, array: &dyn Array, row: usize) -> Result<bool> {
    if let Some(held) = crate::parts::held(field, array, row)? { return present(held.field, held.array, held.row); }
    Ok(read_check_step::cell_present(field.data_type() == &DataType::Null, array.is_valid(row)))
}

/// Checks value-dependent reads from a column whose Arrow layout has already been validated.
pub fn validate_readable_column(field: &Field, array: &dyn Array, logical: &LogicalType, memory: &Arc<MemoryBudget>) -> Result<()> {
    if array.is_empty() { return Ok(()); }
    let check = CellReadCheck::for_layout(field, logical, memory)?;
    if !matches!(check.mode, CellReadMode::Plain) {
        for row in 0..array.len() { check.check(array, row)?; }
    }
    Ok(())
}

/// Checks the selected cell without reading payloads whose physical layouts already establish validity.
pub fn validate_readable_cell(field: &Field, array: &dyn Array, logical: &LogicalType, row: usize, memory: &Arc<MemoryBudget>) -> Result<()> {
    CellReadCheck::admit(field, array, logical, row, memory).map(drop)
}

pub struct CellReadCheck<'a> {
    field: &'a Field,
    periods: bool,
    mode: CellReadMode,
}

enum CellReadMode {
    Plain,
    Physical,
    Logical { plan: ReadPlan, reservation: Arc<rtdb_budget::memory::MemoryReservation> },
}

impl<'a> CellReadCheck<'a> {
    /// Admits the first selected cell and prepares a check for later cells of the same layout.
    pub fn admit(field: &'a Field, array: &dyn Array, logical: &LogicalType, row: usize, memory: &Arc<MemoryBudget>) -> Result<Self> {
        if !read_check_step::cell_admitted(row, array.len(), array.data_type() == field.data_type()) { return Err(layout()); }
        let check = Self::for_layout(field, logical, memory)?;
        check.check(array, row)?;
        Ok(check)
    }

    pub fn validate(&self, array: &dyn Array, row: usize) -> Result<()> {
        if !read_check_step::cell_admitted(row, array.len(), array.data_type() == self.field.data_type()) { return Err(layout()); }
        self.check(array, row)
    }

    /// Whether the layout requires inspecting individual values after validating the array shape.
    pub fn requires_cell_validation(&self) -> bool {
        !matches!(self.mode, CellReadMode::Plain)
    }

    fn for_layout(field: &'a Field, logical: &LogicalType, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let periods = holds_period(field);
        let mode = match read_rules::reading(ambiguous_union(field, logical)?, needs_check(field, false), periods) {
            Reading::Logical => {
                let reservation = reserve_plan(field, memory)?;
                CellReadMode::Logical { plan: ReadPlan::new(field, logical), reservation }
            }
            Reading::Physical => CellReadMode::Physical,
            Reading::Plain => CellReadMode::Plain,
        };
        Ok(Self { field, periods, mode })
    }

    fn check(&self, array: &dyn Array, row: usize) -> Result<()> {
        match &self.mode {
            CellReadMode::Plain => {},
            CellReadMode::Physical => { check_cell(self.field, array, row, false)?; }
            CellReadMode::Logical { plan, reservation } => {
                plan.check(self.field, array, row, Some(reservation.budget()))?;
            }
        }
        if self.periods { check_periods(crate::ArrowCell { field: self.field, array, row })?; }
        Ok(())
    }
}

fn ambiguous_union(field: &Field, logical: &LogicalType) -> Result<bool> {
    if let DataType::Union(children, UnionMode::Dense) = field.data_type() {
        return ambiguous_legs(children, logical);
    }
    ambiguous_container(field, required(logical))
}

fn ambiguous_container(field: &Field, logical: &LogicalType) -> Result<bool> {
    match (field.data_type(), logical) {
        (DataType::Struct(fields), LogicalType::Struct(types)) => ambiguous_struct(fields, types),
        (DataType::List(child) | DataType::FixedSizeList(child, _) | DataType::Map(child, _), LogicalType::List { element, .. }) =>
            ambiguous_union(child, element),
        (DataType::RunEndEncoded(_, child), LogicalType::RunEndEncoded { value, .. }) => ambiguous_union(child, value),
        _ => Ok(false),
    }
}

fn ambiguous_struct(
    fields: &arrow_schema::Fields, types: &rtdb_storage_encoding::ordered::StructFields<LogicalType>,
) -> Result<bool> {
    for field in fields {
        if ambiguous_union(field, types.get(field.name()).ok_or_else(layout)?)? { return Ok(true); }
    }
    Ok(false)
}

fn named_leg<'a>(logical: &'a LogicalType, child: &Field) -> Option<&'a LogicalType> {
    let LogicalType::Union(legs) = logical else { return None; };
    legs.iter().find(|leg| leg_name(leg).is_ok_and(|name| name == *child.name()))
}

fn ambiguous_legs(children: &arrow_schema::UnionFields, logical: &LogicalType) -> Result<bool> {
    for (_, child) in children.iter() {
        let physical = from_field(child)?;
        let named = named_leg(logical, child);
        if read_check_step::named_type_differs(named.is_some(), named == Some(&physical)) { return Ok(true); }
        if ambiguous_union(child, &physical)? { return Ok(true); }
    }
    return Ok(false);
}

fn reserve_plan(field: &Field, memory: &Arc<MemoryBudget>) -> Result<Arc<rtdb_budget::memory::MemoryReservation>> {
    let bytes = read_check_step::plan_bytes(field.size()).ok_or_else(layout)?;
    memory.reserve(bytes)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReadKind { Absent, Present, Timestamp, MapEntry }

enum ReadPlan {
    Bottom,
    Null { bottom: bool },
    Plain(ReadKind),
    Uri,
    Union(Vec<(i8, ReadPlan)>),
    Run(Box<ReadPlan>),
    Struct { children: Vec<Option<ReadPlan>>, kind: ReadKind },
    Sequence { child: Box<ReadPlan>, kind: ListKind },
    Invalid(Anomaly),
}

impl ReadPlan {
    fn new(field: &Field, logical: &LogicalType) -> Self {
        if *logical == LogicalType::Nothing { return Self::Bottom; }
        match field.data_type() {
            DataType::Union(fields, UnionMode::Dense) => Self::union_plan(fields, logical),
            DataType::RunEndEncoded(_, child) => Self::run_plan(child, logical),
            _ => Self::value_plan(field, required(logical)),
        }
    }

    fn run_plan(child: &Field, logical: &LogicalType) -> Self {
        let plan = match logical {
            LogicalType::RunEndEncoded { value, .. } => Self::new(child, value),
            _ => Self::derive(child),
        };
        Self::Run(Box::new(plan))
    }

    fn union_plan(fields: &arrow_schema::UnionFields, logical: &LogicalType) -> Self {
        let children = fields.iter().map(|(id, child)| {
            let named = named_leg(logical, child);
            (id, named.map_or_else(|| Self::derive(child), |leg| Self::new(child, leg)))
        }).collect();
        Self::Union(children)
    }

    fn value_plan(field: &Field, logical: &LogicalType) -> Self {
        match (logical, field.data_type()) {
            (LogicalType::Null, _) => Self::Null { bottom: read_check_step::bottom_storage(field.data_type() == &DataType::Null, field.is_nullable()) },
            (LogicalType::Struct(types), DataType::Struct(fields)) => {
                Self::struct_plan(fields, types)
            }
            (LogicalType::List { kind, element }, DataType::List(child) | DataType::FixedSizeList(child, _) | DataType::Map(child, _)) => {
                Self::sequence_plan(child, kind, element)
            }
            _ => Self::scalar_plan(field, logical),
        }
    }

    fn struct_plan(fields: &arrow_schema::Fields, types: &rtdb_storage_encoding::ordered::StructFields<LogicalType>) -> Self {
        let children = fields.iter().map(|field| Self::member_plan(field, types.get(field.name()))).collect();
        let entry = read_check_step::map_entry(fields.iter().any(|field| field.name() == "key"), fields.iter().any(|field| field.name() == "value"));
        Self::Struct { children, kind: if entry { ReadKind::MapEntry } else { ReadKind::Present } }
    }

    fn member_plan(field: &Field, logical: Option<&LogicalType>) -> Option<Self> {
        match logical {
            Some(LogicalType::Nothing) => None,
            Some(ty) => Some(Self::new(field, ty)),
            None => Some(Self::Invalid(layout())),
        }
    }

    fn sequence_plan(child: &Field, kind: &ListKind, element: &LogicalType) -> Self {
        if numeric_sequence(child, kind, element) {
            return Self::Plain(ReadKind::Present);
        }
        let child = Self::new(child, element);
        if read_check_step::plain_sequence(matches!(kind, ListKind::List | ListKind::FixedSizeList(_) | ListKind::Set), child.infallible()) {
            Self::Plain(ReadKind::Present)
        } else {
            Self::Sequence { child: Box::new(child), kind: kind.clone() }
        }
    }

    fn scalar_plan(field: &Field, logical: &LogicalType) -> Self {
        match (logical, field.data_type()) {
            (LogicalType::Scalar(ScalarType::Uri), DataType::Utf8) => Self::Uri,
            (LogicalType::Scalar(scalar), data_type) if scalar_reader_accepts(scalar, data_type) => Self::accepted_scalar(scalar),
            _ => Self::invalid_scalar(logical),
        }
    }

    fn invalid_scalar(logical: &LogicalType) -> Self {
        match logical {
            LogicalType::Scalar(ScalarType::Decimal { bit_width, .. }) if !read_check_step::decimal_width(*bit_width) =>
                Self::Invalid(Anomaly::from_code(crate::errors::DECIMAL_WIDTH, "Decimal coefficient must fill its declared signed width")),
            _ => Self::Invalid(layout()),
        }
    }

    fn accepted_scalar(scalar: &ScalarType) -> Self {
        match scalar {
            ScalarType::Timestamp { .. } => Self::Plain(ReadKind::Timestamp),
            _ => Self::Plain(ReadKind::Present),
        }
    }

    fn infallible(&self) -> bool {
        match self {
            Self::Null { bottom: false } | Self::Plain(_) => true,
            Self::Union(children) => children.iter().all(|(_, child)| child.infallible()),
            _ => false,
        }
    }

    fn derive(field: &Field) -> Self {
        match from_field(field) {
            Ok(logical) => Self::new(field, &logical),
            Err(error) => Self::Invalid(error),
        }
    }

    fn check(&self, field: &Field, array: &dyn Array, row: usize, memory: Option<&Arc<MemoryBudget>>) -> Result<ReadKind> {
        match self {
            Self::Bottom => Err(Anomaly::from_code(crate::errors::ZERO_LEG_READ, "The bottom type has no values to read")),
            Self::Union(children) => check_union_plan(children, field, array, row, memory),
            Self::Run(plan) => {
                let held = crate::parts::held(field, array, row)?.ok_or_else(layout)?;
                plan.check(held.field, held.array, held.row, memory)
            }
            _ => self.check_present(field, array, row, memory),
        }
    }

    fn check_present(&self, field: &Field, array: &dyn Array, row: usize, memory: Option<&Arc<MemoryBudget>>) -> Result<ReadKind> {
        if array.is_null(row) { return Ok(ReadKind::Absent); }
        Ok(match self {
            Self::Struct { children, kind } => {
                check_struct_plans(fields_for_struct(field)?, array, row, memory, children)?;
                *kind
            }
            Self::Sequence { child, kind } => {
                check_sequence_plan(crate::ArrowCell { field, array, row }, memory, child, kind)?;
                ReadKind::Present
            }
            _ => return self.check_leaf(array, row, memory.is_some()),
        })
    }

    fn check_leaf(&self, array: &dyn Array, row: usize, funded: bool) -> Result<ReadKind> {
        match self {
            Self::Null { bottom } => null_read_kind(*bottom, funded),
            Self::Plain(kind) => Ok(*kind),
            Self::Uri => UriParts::parse(array.as_string::<i32>().value(row)).map(|_| ReadKind::Present),
            Self::Invalid(error) => Err(error.clone()),
            Self::Bottom | Self::Union(_) | Self::Run(_) | Self::Struct { .. } | Self::Sequence { .. } => Err(layout()),
        }
    }
}

fn numeric_sequence(child: &Field, kind: &ListKind, element: &LogicalType) -> bool {
    let ordinary = matches!(kind, ListKind::List | ListKind::FixedSizeList(_));
    let numeric = ordinary && ListValue::supports_numeric_arrow(child);
    let same = numeric && from_field(child).is_ok_and(|physical| physical == *element);
    read_check_step::numeric_sequence(ordinary, numeric, same)
}

fn check_union_plan(
    children: &[(i8, ReadPlan)], field: &Field, array: &dyn Array, row: usize, memory: Option<&Arc<MemoryBudget>>,
) -> Result<ReadKind> {
    let DataType::Union(fields, _) = field.data_type() else { return Err(layout()); };
    let leg = crate::parts::leg(fields, array, row)?;
    let (_, plan) = children.iter().find(|(tag, _)| *tag == leg.id).ok_or_else(layout)?;
    plan.check(leg.field, leg.array, leg.row, memory)
}

fn null_read_kind(bottom: bool, funded: bool) -> Result<ReadKind> {
    if read_check_step::reject_stored_null(bottom, funded) {
        return Err(Anomaly::from_code(crate::errors::ZERO_LEG_READ, "The bottom type has no values to read"));
    }
    Ok(ReadKind::Absent)
}

fn fields_for_struct(field: &Field) -> Result<&arrow_schema::Fields> {
    let DataType::Struct(fields) = field.data_type() else { return Err(layout()); };
    Ok(fields)
}

fn check_struct_plans(
    fields: &arrow_schema::Fields, array: &dyn Array, row: usize, memory: Option<&Arc<MemoryBudget>>, children: &[Option<ReadPlan>],
) -> Result<()> {
    for ((field, array), plan) in fields.iter().zip(array.as_struct().columns()).zip(children) {
        if let Some(plan) = plan { plan.check(field, array.as_ref(), row, memory)?; }
    }
    Ok(())
}

fn check_sequence_plan(cell: crate::ArrowCell<'_>, memory: Option<&Arc<MemoryBudget>>, child: &ReadPlan, kind: &ListKind) -> Result<()> {
    let (field, values, range) = cell.sequence_range().ok_or_else(layout)?;
    let count = range.len();
    let mut range_ok = true;
    let mut entries_ok = true;
    for row in range {
        let result = child.check(field, values, row, memory)?;
        (range_ok, entries_ok) = read_check_step::sequence_progress(range_ok, entries_ok, result == ReadKind::Timestamp, result == ReadKind::MapEntry);
    }
    check_sequence_shape(kind, count, range_ok, entries_ok)
}

fn check_sequence_shape(kind: &ListKind, count: usize, range_ok: bool, entries_ok: bool) -> Result<()> {
    match kind {
        ListKind::TimestampTzRange if !read_rules::reads_as(Shape::Bounds, count, range_ok, entries_ok) =>
            return Err(Anomaly::from_code(crate::errors::TIMESTAMP_RANGE, "Timestamp range requires two non-null timestamps")),
        ListKind::Map { .. } if !read_rules::reads_as(Shape::Entries, count, range_ok, entries_ok) => return Err(layout()),
        _ => {}
    }
    Ok(())
}

/// Whether a value of `field` can be or hold a period.
pub(crate) fn holds_period(field: &Field) -> bool {
    extension(field) == Some(crate::ExtensionType::TimestampTzRange) || nested_period(field.data_type())
}

fn any_struct_field(fields: &arrow_schema::Fields, check: impl Fn(&Field) -> bool) -> bool {
    fields.iter().any(|field| check(field))
}

fn nested_period(ty: &DataType) -> bool {
    match ty {
        DataType::Struct(fields) => any_struct_field(fields, holds_period),
        DataType::Union(fields, _) => fields.iter().any(|(_, field)| holds_period(field)),
        DataType::List(field) | DataType::FixedSizeList(field, _) | DataType::Map(field, _)
        | DataType::RunEndEncoded(_, field) => holds_period(field),
        _ => false,
    }
}

/// Refuses a cell with a range that does not start before it ends, as the read of its value does. Whoever reads a cell for an
/// answer or takes one from a client asks this. A flush, a merge and the statistics do not, so that a damaged range stops
/// none of them.
pub(crate) fn check_periods(cell: crate::ArrowCell<'_>) -> Result<()> {
    if !holds_period(cell.field) { return Ok(()); }
    let cell = cell.physical()?;
    if cell.is_null()? { return Ok(()); }
    check_physical_periods(cell)
}

fn check_physical_periods(cell: crate::ArrowCell<'_>) -> Result<()> {
    if extension(cell.field) == Some(crate::ExtensionType::TimestampTzRange) {
        if crate::periods::bounds_arrow(cell.array, cell.field, None, cell.row).is_none() {
            crate::read_value(cell.field, cell.array, cell.row)?;
        }
        return Ok(());
    }
    check_child_periods(cell)
}

fn check_child_periods(cell: crate::ArrowCell<'_>) -> Result<()> {
    if let Some(mut children) = cell.structure() { return children.try_for_each(check_periods); }
    if let Some(mut children) = cell.sequence() { return children.try_for_each(check_periods); }
    Ok(())
}

fn extension(field: &Field) -> Option<crate::ExtensionType> {
    field.metadata().get(EXTENSION_NAME_KEY).and_then(|name| crate::ExtensionType::from_name(name))
}

fn needs_check(field: &Field, under_struct: bool) -> bool {
    let bottom = read_rules::is_bottom(field.data_type() == &DataType::Null, field.is_nullable(), under_struct);
    read_check_step::requires_read(checked_extension(field), bottom) || children_need_check(field.data_type())
}

fn children_need_check(ty: &DataType) -> bool {
    match ty {
        DataType::Struct(fields) => any_struct_field(fields, |child| needs_check(child, true)),
        DataType::Union(fields, UnionMode::Dense) => fields.iter().any(|(_, child)| needs_check(child, false)),
        DataType::List(child) | DataType::FixedSizeList(child, _) | DataType::Map(child, _) | DataType::RunEndEncoded(_, child) => {
            needs_check(child, false)
        }
        _ => false,
    }
}

// Returns whether the selected cell reads as a timestamp, for range endpoints.
fn check_cell(field: &Field, array: &dyn Array, row: usize, under_struct: bool) -> Result<bool> {
    if let Some(held) = crate::parts::held(field, array, row)? { return check_cell(held.field, held.array, held.row, false); }
    if field.data_type() == &DataType::Null {
        if read_rules::is_bottom(true, field.is_nullable(), under_struct) {
            return Err(Anomaly::from_code(crate::errors::ZERO_LEG_READ, "The bottom type has no values to read"));
        }
        return Ok(false);
    }
    if array.is_null(row) { return Ok(false); }
    check_present_cell(field, array, row)
}

fn checked_extension(field: &Field) -> bool {
    matches!(extension(field), Some(crate::ExtensionType::Uri | crate::ExtensionType::TimestampTzRange))
}

fn check_present_cell(field: &Field, array: &dyn Array, row: usize) -> Result<bool> {
    match field.data_type() {
        DataType::Timestamp(..) => return Ok(true),
        DataType::Utf8 if extension(field) == Some(crate::ExtensionType::Uri) => { UriParts::parse(array.as_string::<i32>().value(row))?; }
        ty => check_present_children(field, ty, array, row)?,
    }
    Ok(false)
}

fn check_present_children(field: &Field, ty: &DataType, array: &dyn Array, row: usize) -> Result<()> {
    match ty {
        DataType::Struct(fields) => fields.iter().zip(array.as_struct().columns()).try_for_each(|(child, column)| {
            check_cell(child, column.as_ref(), row, true).map(|_| ())
        }),
        DataType::List(child) | DataType::Map(child, _) => check_children(child, array, row),
        DataType::FixedSizeList(child, _) => check_fixed_children(field, child, array, row),
        _ => Ok(()),
    }
}

fn check_children(child: &Field, array: &dyn Array, row: usize) -> Result<()> {
    let (values, range) = crate::parts::children(array, row)?;
    for index in range {
        check_cell(child, values, index, false)?;
    }
    Ok(())
}

fn check_fixed_children(field: &Field, child: &Field, array: &dyn Array, row: usize) -> Result<()> {
    let (values, range) = crate::parts::children(array, row)?;
    let count = range.len();
    let mut endpoints = true;
    for index in range {
        endpoints &= check_cell(child, values, index, false)?;
    }
    if extension(field) == Some(crate::ExtensionType::TimestampTzRange) && !read_rules::reads_as(Shape::Bounds, count, endpoints, false) {
        return Err(Anomaly::from_code(crate::errors::TIMESTAMP_RANGE, "Timestamp range requires two non-null timestamps"));
    }
    Ok(())
}

fn layout() -> Anomaly { Anomaly::from_code(crate::errors::ARRAY_LAYOUT, "Arrow array and logical field layout disagree") }

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, FixedSizeListArray, StringArray, TimestampMicrosecondArray, UnionArray};
    use arrow_buffer::{NullBuffer, ScalarBuffer};
    use arrow_schema::UnionFields;
    use rtdb_storage_encoding::logical::{ListKind, LogicalType, ScalarType, TimeUnit};

    fn validate(field: &Field, array: &dyn Array) -> Result<()> {
        let memory = MemoryBudget::new(1 << 20);
        validate_readable_column(field, array, &from_field(field)?, &memory)
    }

    #[test]
    fn invalid_uri_cells_beneath_a_null_struct_are_unread() {
        let uri = Arc::new(crate::to_field("uri", &LogicalType::Scalar(ScalarType::Uri)).unwrap());
        let child: ArrayRef = Arc::new(StringArray::from(vec!["bad uri"]));
        let fields = vec![uri].into();
        let null = crate::build_struct_array(fields, &[Arc::clone(&child)], 1, Some(NullBuffer::from(vec![false]))).unwrap();
        let field = Field::new("arg", null.data_type().clone(), true);
        validate(&field, null.as_ref()).unwrap();

        let DataType::Struct(fields) = field.data_type() else { unreachable!() };
        let visible = crate::build_struct_array(fields.clone(), &[child], 1, None).unwrap();
        assert_eq!(validate(&field, visible.as_ref()).unwrap_err().code,
            crate::read_value(&field, visible.as_ref(), 0).unwrap_err().code);
    }

    #[test]
    fn timestamp_range_validation_matches_scalar_reads_for_null_endpoints() {
        let timestamp = LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) });
        let range = LogicalType::List { kind: ListKind::TimestampTzRange, element: Box::new(timestamp.maybe()) };
        let field = crate::to_field("arg", &range).unwrap();
        let DataType::FixedSizeList(child, width) = field.data_type() else { unreachable!() };
        let endpoints = Arc::new(TimestampMicrosecondArray::from(vec![Some(5), None]).with_timezone("UTC"));
        let array = FixedSizeListArray::try_new(Arc::clone(child), *width, endpoints, None).unwrap();

        assert_eq!(validate(&field, &array).unwrap_err().code.name, "rtdb/timestamp-range");
        assert_eq!(crate::read_value(&field, &array, 0).unwrap_err().code.name, "rtdb/timestamp-range");
    }

    /// A stored row, or a client's Arrow batch, holds its bounds as they came. (Unrun.)
    #[test]
    fn a_stored_range_that_holds_no_instant_is_refused() {
        let timestamp = LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) });
        let range = LogicalType::List { kind: ListKind::TimestampTzRange, element: Box::new(timestamp) };
        let field = crate::to_field("arg", &range).unwrap();
        let DataType::FixedSizeList(child, width) = field.data_type() else { unreachable!() };
        for (bounds, sound) in [([5, 6], true), ([i64::MIN, i64::MAX], true), ([5, 5], false), ([6, 5], false)] {
            let endpoints = Arc::new(TimestampMicrosecondArray::from(bounds.to_vec()).with_timezone("UTC"));
            let array = FixedSizeListArray::try_new(Arc::clone(child), *width, endpoints, None).unwrap();
            assert_eq!(validate(&field, &array).is_ok(), sound, "{bounds:?}");
            let column: ArrayRef = Arc::new(array.clone());
            assert_eq!(crate::validate_client_columns(&vec![Arc::new(field.clone())].into(), [&column]).is_ok(), sound, "{bounds:?}");
            assert!(ColumnPresence::new(&field).unwrap().is_present(&array, 0).unwrap(), "a flush counts it: {bounds:?}");
            assert_eq!(crate::read_value(&field, &array, 0).is_ok(), sound, "{bounds:?}");
        }
    }

    #[test]
    fn a_damaged_cell_is_counted_and_is_not_absent() {
        let field = crate::to_field("v", &LogicalType::Scalar(ScalarType::Uri).maybe()).unwrap();
        let array = StringArray::from(vec![Some("%"), None, Some("https://example.com")]);
        let presence = ColumnPresence::new(&field).unwrap();
        assert!(presence.is_present(&array, 0).is_err());
        assert_eq!([0, 1, 2].map(|row| presence.stored(&array, row).unwrap()), [StoredCell::Unread, StoredCell::Absent, StoredCell::Present]);
        assert!(presence.stored(&array, 3).is_err());
    }

    #[test]
    fn dense_union_read_checks_respect_ambiguous_leg_names() {
        let uri_type = LogicalType::Scalar(ScalarType::Uri);
        let plain = Arc::new(Field::new("uri", DataType::Utf8, false));
        let uri = Arc::new(crate::to_field("other", &uri_type).unwrap());
        let fields = UnionFields::try_new([0, 1], [plain, uri]).unwrap();
        let array = UnionArray::try_new(fields, ScalarBuffer::from(vec![0_i8]), Some(ScalarBuffer::from(vec![0_i32])), vec![
            Arc::new(StringArray::from(vec!["bad uri"])),
            Arc::new(StringArray::from(Vec::<&str>::new())),
        ]).unwrap();
        let field = Field::new("arg", array.data_type().clone(), false);

        assert_eq!(validate(&field, &array).unwrap_err().code, crate::read_value(&field, &array, 0).unwrap_err().code);
    }

    #[test]
    fn keyword_alias_admission_does_not_reserve_a_copy_of_the_spelling() {
        let fields = UnionFields::try_new([0, 1], [
            Field::new("keyword", DataType::Utf8, false),
            crate::to_field("other", &LogicalType::Scalar(ScalarType::Keyword)).unwrap(),
        ]).unwrap();
        let spelling = "k".repeat(64 * 1024);
        let array = UnionArray::try_new(fields, vec![0_i8].into(), Some(vec![0_i32].into()), vec![
            Arc::new(StringArray::from(vec![spelling.as_str()])),
            Arc::new(StringArray::from(Vec::<&str>::new())),
        ]).unwrap();
        let field = Field::new("arg", array.data_type().clone(), false);
        let logical = from_field(&field).unwrap();
        let memory = MemoryBudget::new(16 * 1024);
        assert!(ambiguous_union(&field, &logical).unwrap());
        assert!(crate::estimate_read_value_bytes(&field, &array, 0).unwrap() > memory.limit_bytes());
        validate_readable_column(&field, &array, &logical, &memory).unwrap();
        validate_readable_cell(&field, &array, &logical, 0, &memory).unwrap();
        assert!(ColumnPresence::new(&field).unwrap().is_present(&array, 0).unwrap());
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn ambiguous_union_checks_selected_offsets_without_vector_decode_scratch() {
        use arrow_array::{Float32Array, ListArray, NullArray, types::Float32Type};

        let vector = ListArray::from_iter_primitive::<Float32Type, _, _>([
            Some((0..8192).map(|i| (i % 2 == 0).then_some(i as f32)).collect::<Vec<_>>()),
            None,
        ]);
        assert!(vector.values().as_any().is::<Float32Array>());
        let fields = UnionFields::try_new([0, 2, 4, 6], [
            Field::new("list", vector.data_type().clone(), true),
            Field::new("uri", DataType::Utf8, false),
            crate::to_field("other", &LogicalType::Scalar(ScalarType::Uri)).unwrap(),
            Field::new("null", DataType::Null, true),
        ]).unwrap();
        let array = UnionArray::try_new(fields, vec![0_i8, 2, 0, 6].into(), Some(vec![0_i32, 1, 1, 0].into()), vec![
            Arc::new(vector),
            Arc::new(StringArray::from(vec!["bad uri", "https://example.com/"])),
            Arc::new(StringArray::from(Vec::<&str>::new())),
            Arc::new(NullArray::new(1)),
        ]).unwrap();
        let field = Field::new("arg", array.data_type().clone(), false);
        let logical = from_field(&field).unwrap();
        assert!(ambiguous_union(&field, &logical).unwrap());
        let memory = MemoryBudget::new(32 * 1024);
        assert!(crate::estimate_read_value_bytes(&field, &array, 0).unwrap() > memory.limit_bytes());

        validate_readable_column(&field, &array, &logical, &memory).unwrap();
        let presence = ColumnPresence::new(&field).unwrap();
        let actual = (0..array.len()).map(|row| {
            validate_readable_cell(&field, &array, &logical, row, &memory).unwrap();
            presence.is_present(&array, row).unwrap()
        }).collect::<Vec<_>>();
        assert_eq!(actual, [true, true, false, false]);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn presence_and_admission_keep_their_selected_bottom_leg_rules() {
        use arrow_array::{Int64Array, NullArray};

        let fields = UnionFields::try_new([0, 1, 2, 3], [
            Field::new("null", DataType::Null, false),
            Field::new("nullable", DataType::Null, true),
            Field::new("utf8", DataType::Utf8, false),
            Field::new("i64", DataType::Int64, false),
        ]).unwrap();
        let array = UnionArray::try_new(fields, vec![0_i8, 2].into(), Some(vec![0_i32, 0].into()), vec![
            Arc::new(NullArray::new(1)),
            Arc::new(NullArray::new(0)),
            Arc::new(StringArray::from(vec!["valid"])),
            Arc::new(Int64Array::from(Vec::<i64>::new())),
        ]).unwrap();
        let field = Field::new("v", array.data_type().clone(), false);
        let logical = from_field(&field).unwrap();
        let memory = MemoryBudget::new(1 << 20);
        let reader = ColumnPresence::new(&field).unwrap();

        assert!(!reader.is_present(&array, 0).unwrap());
        assert!(reader.is_present(&array, 1).unwrap());
        assert_eq!(validate_readable_cell(&field, &array, &logical, 0, &memory).unwrap_err().code.name, "rtdb.columnar/zero-leg-read");
        validate_readable_cell(&field, &array, &logical, 1, &memory).unwrap();
    }

}
