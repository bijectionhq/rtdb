use std::{collections::{BTreeMap, BTreeSet}, mem::size_of, sync::Arc};

use arrow_array::{Array, ArrayRef, FixedSizeListArray, Int32Array, Int64Array, ListArray, builder::Int32Builder};
use arrow_schema::{DataType, Field as ArrowField};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{BatchWork, Column, ColumnBatch, RowExpansion, SelectedColumn, SelectedRows, StoredVector, UnnestRows, expanded_column, expansion_source, readable_list_type, size_error, stable_read_layout, take_arrow_rows};
use {rtdb_storage_encoding::{logical::{ListKind, LogicalType, ScalarType}, value::Value}, rtdb_value::error::Result};

use crate::invalid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unnest_step;
use unnest_step::{RowOutput, element_end, field_bytes, fixed_start, leg_agrees, narrow_ordinal, offset_span, row_output, source_bytes, wide_ordinal};

#[derive(Default)]
pub struct FilteredUnnestCounts {
    pub candidates: u64,
    pub survivors: u64,
}

pub(crate) struct UnnestExpansion {
    pub(crate) runs: Arc<UnnestRows>,
    sources: Arc<Vec<Option<StoredVector>>>,
    custody: Arc<MemoryReservation>,
}

impl UnnestExpansion {
    fn elements(&self, runs: &Arc<UnnestRows>) -> Column {
        let cells = SelectedRows::Expanded {
            expansion: RowExpansion::UnnestChildren(Arc::clone(runs)), rows: 0..runs.len(), input: None,
        };
        Column::Selected(SelectedColumn { sources: Arc::clone(&self.sources), cells })
    }
}

pub fn expand_list(batch: &ColumnBatch, position: usize, ordinality: Option<&str>, outer: bool, context: &dyn BatchWork)
    -> Result<Option<ColumnBatch>> {
    expand_list_column(batch, (crate::column_at(batch, position)?, batch.column_reservation(position)), ordinality, outer, context)
}

pub(crate) fn expand_list_column(batch: &ColumnBatch, list: (&Column, &Arc<MemoryReservation>), ordinality: Option<&str>, outer: bool,
    context: &dyn BatchWork) -> Result<Option<ColumnBatch>> {
    let Some(expansion) = list_column_expansion(batch.len, list, ListInput::Unbound { outer, narrow_ordinality: ordinality.is_some() }, context)? else {
        return Ok(None);
    };
    let runs = Arc::clone(&expansion.runs);
    if runs.len() == 0 {
        let width = crate::batch_shape::unnest_width(batch.columns.len(), ordinality.is_some()).ok_or_else(size_error)?;
        return ColumnBatch::empty_with_width(width, context.memory()).map(Some);
    }
    let elements = expansion.elements(&runs);
    finish_unnest(batch, runs, (elements, expansion.custody), ordinality, outer, context).map(Some)
}

pub(crate) fn list_expansion(batch: &ColumnBatch, position: usize, expected: &LogicalType,
    context: &dyn BatchWork) -> Result<Option<UnnestExpansion>> {
    list_column_expansion(batch.len, (crate::column_at(batch, position)?, batch.column_reservation(position)), ListInput::Bound(expected), context)
}

enum ListInput<'a> {
    Bound(&'a LogicalType),
    Unbound { outer: bool, narrow_ordinality: bool },
}

fn list_column_expansion(len: usize, (list, list_owner): (&Column, &Arc<MemoryReservation>), input: ListInput<'_>,
    context: &dyn BatchWork) -> Result<Option<UnnestExpansion>> {
    let (expected, outer, narrow_ordinality) = match input {
        ListInput::Bound(expected) => (Some(expected), false, false),
        ListInput::Unbound { outer, narrow_ordinality } => (None, outer, narrow_ordinality),
    };
    let memory = context.memory();
    let mut lists = ListSources::new(expected, memory)?;
    let mut runs = UnnestRows::new(memory)?;
    for row in 0..len {
        context.check_cancelled_at(row)?;
        match lists.row(list, list_owner, row)? {
            ListRow::Unreadable => return Ok(None),
            ListRow::Skipped => {}
            ListRow::Elements(span) => push_row(&mut runs, row, span, (outer, narrow_ordinality), memory)?,
        }
    }
    Ok(Some(UnnestExpansion { runs: Arc::new(runs), sources: Arc::new(lists.sources), custody: lists.custody }))
}

fn push_row(runs: &mut UnnestRows, row: usize, span: ElementSpan, (outer, narrow_ordinality): (bool, bool), memory: &Arc<MemoryBudget>) -> Result<()> {
    match row_output(span.count, outer) {
        RowOutput::Elements => {
            let end = element_end(span.start, span.count).ok_or_else(size_error)?;
            runs.push(row, Some((span.source, span.start..end)), narrow_ordinality, memory)
        }
        RowOutput::Absent => runs.push(row, None, narrow_ordinality, memory),
        RowOutput::Nothing => Ok(()),
    }
}

/// The elements of one input row. A row without elements names no source.
#[derive(Default)]
struct ElementSpan {
    source: usize,
    start: usize,
    count: usize,
}

enum ListRow {
    /// Its layout has no reader here, so the whole column goes another way.
    Unreadable,
    /// The cell of a mixed column is no list.
    Skipped,
    Elements(ElementSpan),
}

/// One cell of a list column, in the array that holds it.
struct ListCell<'a> {
    array: &'a ArrayRef,
    field: &'a Arc<ArrowField>,
    logical: Option<&'a LogicalType>,
    offset: usize,
    custody: &'a Arc<MemoryReservation>,
}

/// The child arrays that the rows read so far take their elements from, and the layouts that were found readable.
struct ListSources<'e> {
    expected: Option<&'e LogicalType>,
    skips_empty: bool,
    custody: Arc<MemoryReservation>,
    inputs: BTreeMap<(*const (), *const ArrowField), usize>,
    layouts: BTreeSet<(*const ArrowField, Option<*const LogicalType>)>,
    sources: Vec<Option<StoredVector>>,
}

impl<'e> ListSources<'e> {
    fn new(expected: Option<&'e LogicalType>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Ok(Self {
            expected, skips_empty: expected.is_none_or(|expected| !is_fixed_list(expected)), custody: memory.reserve(4096)?,
            inputs: BTreeMap::new(), layouts: BTreeSet::new(), sources: vec![None],
        })
    }

    fn row(&mut self, list: &Column, owner: &Arc<MemoryReservation>, row: usize) -> Result<ListRow> {
        let Some(cell) = list_cell(list, owner, row)? else { return Ok(ListRow::Elements(ElementSpan::default())) };
        if self.skips_empty && is_empty_list(&cell) { return Ok(ListRow::Elements(ElementSpan::default())); }
        if !self.reads_layout(&cell)? { return Ok(ListRow::Unreadable); }
        self.elements(&cell)
    }

    fn elements(&mut self, cell: &ListCell<'_>) -> Result<ListRow> {
        let Some((array, offset)) = physical_list(cell)? else { return Ok(ListRow::Skipped) };
        if array.is_null(offset) || array.data_type() == &DataType::Null { return Ok(ListRow::Elements(ElementSpan::default())); }
        let Some((field, values, start, count)) = child_span(array, offset)? else { return Ok(ListRow::Unreadable) };
        if count == 0 { return Ok(ListRow::Elements(ElementSpan::default())); }
        let source = self.source(field, values, cell.custody)?;
        Ok(ListRow::Elements(ElementSpan { source, start, count }))
    }

    /// Whether the layout of a cell has a reader. Each layout is judged once.
    fn reads_layout(&mut self, cell: &ListCell<'_>) -> Result<bool> {
        let layout = (Arc::as_ptr(cell.field), cell.logical.map(std::ptr::from_ref));
        if self.layouts.contains(&layout) { return Ok(true); }
        self.charge(cell.field)?;
        let readable = readable_list_layout(cell, self.expected);
        if readable { self.layouts.insert(layout); }
        Ok(readable)
    }

    fn source(&mut self, field: &Arc<ArrowField>, values: &ArrayRef, custody: &Arc<MemoryReservation>) -> Result<usize> {
        let key = (Arc::as_ptr(values).cast::<()>(), Arc::as_ptr(field));
        if let Some(&source) = self.inputs.get(&key) { return Ok(source); }
        self.charge(field)?;
        let source = self.sources.len();
        let logical = rtdb_columnar::from_field(field)?;
        self.sources.push(Some((Arc::clone(values), Arc::clone(field), Some(logical), Some(Arc::clone(custody)))));
        self.inputs.insert(key, source);
        Ok(source)
    }

    fn charge(&mut self, field: &ArrowField) -> Result<()> {
        let lease = crate::sole(&mut self.custody)?;
        lease.extend(field_bytes(field.size()).ok_or_else(size_error)?)
    }
}

fn is_fixed_list(ty: &LogicalType) -> bool {
    let ty = match ty { LogicalType::Maybe(inner) => inner.as_ref(), ty => ty };
    matches!(ty, LogicalType::List { kind: ListKind::FixedSizeList(_), .. })
}

fn list_cell<'a>(list: &'a Column, owner: &'a Arc<MemoryReservation>, row: usize) -> Result<Option<ListCell<'a>>> {
    Ok(match list {
        Column::Arrow { array, field, logical } => Some(ListCell { array, field, logical: logical.as_ref(), offset: row, custody: owner }),
        Column::Selected(selected) => selected.source(row)?.map(|((array, field, logical, custody), offset)| {
            ListCell { array, field, logical: logical.as_ref(), offset, custody: custody.as_ref().unwrap_or(owner) }
        }),
    })
}

fn is_empty_list(cell: &ListCell<'_>) -> bool {
    cell.array.as_any().downcast_ref::<ListArray>().is_some_and(|list| {
        matches!(list.value_offsets().get(cell.offset..), Some([start, end, ..]) if start == end)
    })
}

/// The type that the field of a cell tells, where the column has none and the caller expects one.
fn inferred_type(cell: &ListCell<'_>, expects_type: bool) -> Option<LogicalType> {
    if cell.logical.is_none() && expects_type { rtdb_columnar::from_field(cell.field).ok() } else { None }
}

fn readable_list_layout(cell: &ListCell<'_>, expected: Option<&LogicalType>) -> bool {
    let inferred = inferred_type(cell, expected.is_some());
    let Some(logical) = cell.logical.or(inferred.as_ref()) else { return false };
    expected.is_none_or(|expected| expected.join(logical) == *expected) && stable_read_layout(logical, cell.field)
        && (readable_list_type(logical, cell.field, expected.is_none())
            || (expected.is_some() && readable_mixed_unnest_layout(logical, cell.field, true)))
}

/// The list array of a cell and its row there, or `None` where a mixed column holds another value.
fn physical_list<'a>(cell: &ListCell<'a>) -> Result<Option<(&'a dyn Array, usize)>> {
    let array: &'a dyn Array = cell.array.as_ref();
    if !matches!(array.data_type(), DataType::Union(_, arrow_schema::UnionMode::Dense)) { return Ok(Some((array, cell.offset))); }
    let held = rtdb_columnar::ArrowCell { array, field: cell.field, row: cell.offset }.physical()?;
    Ok(matches!(held.array.data_type(), DataType::List(_)).then_some((held.array, held.row)))
}

/// The field and the array of the elements of a list, then the first element of the list `row` and their number.
type ChildSpan<'a> = (&'a Arc<ArrowField>, &'a ArrayRef, usize, usize);

fn child_span(array: &dyn Array, row: usize) -> Result<Option<ChildSpan<'_>>> {
    match array.data_type() {
        DataType::List(field) => variable_span(array, field, row).map(Some),
        DataType::FixedSizeList(field, width) => fixed_span(array, field, *width, row).map(Some),
        _ => Ok(None),
    }
}

fn variable_span<'a>(array: &'a dyn Array, field: &'a Arc<ArrowField>, row: usize) -> Result<ChildSpan<'a>> {
    use arrow_array::cast::AsArray;
    let list = array.as_list::<i32>();
    let Some(&[start, end, ..]) = list.value_offsets().get(row..) else {
        return Err(crate::broken("A list row lies outside its array"));
    };
    let (start, count) = offset_span(start, end).ok_or_else(|| crate::broken("The offsets of a list row are no span"))?;
    Ok((field, list.values(), start, count))
}

fn fixed_span<'a>(array: &'a dyn Array, field: &'a Arc<ArrowField>, width: i32, row: usize) -> Result<ChildSpan<'a>> {
    let list = array.as_any().downcast_ref::<FixedSizeListArray>()
        .ok_or_else(|| invalid(crate::errors::FIXED_LIST_LAYOUT, "Fixed-size list field has an incompatible Arrow array"))?;
    let width = usize::try_from(width)
        .map_err(|_| invalid(crate::errors::FIXED_LIST_WIDTH, "Fixed-size list width is negative"))?;
    // Arrow slices rebase the child array, and value_offset narrows its index to i32.
    let start = fixed_start(row, width, list.values().len())
        .ok_or_else(|| invalid(crate::errors::FIXED_LIST_SPAN, "Fixed-size list child span exceeds its Arrow array"))?;
    Ok((field, list.values(), start, width))
}

pub fn compatible_unnest_argument(batch: &ColumnBatch, position: usize, expected: &LogicalType) -> bool {
    match batch.columns.get(position) {
        Some(Column::Arrow { field, logical, .. }) => admits_argument(expected, field, logical.as_ref()),
        Some(Column::Selected(column)) => column.sources.iter().flatten().all(|(_, field, logical, _)| admits_argument(expected, field, logical.as_ref())),
        None => false,
    }
}

fn admits_argument(expected: &LogicalType, field: &ArrowField, logical: Option<&LogicalType>) -> bool {
    let inferred = if logical.is_none() { rtdb_columnar::from_field(field).ok() } else { None };
    logical.or(inferred.as_ref()).is_some_and(|actual| expected.join(actual) == *expected && stable_read_layout(actual, field))
}

pub(crate) fn finish_filtered_unnest(batch: &ColumnBatch, expansion: &UnnestExpansion, runs: &Arc<UnnestRows>, ordinality: Option<&str>,
    context: &dyn BatchWork) -> Result<ColumnBatch> {
    let memory = context.memory();
    let mut output = expand_unnest_parents(batch, runs, ordinality.is_some(), context)?;
    output.append_funded_column(expansion.elements(runs), Arc::clone(&expansion.custody), memory)?;
    if let Some(name) = ordinality {
        let bytes = crate::batch_shape::ordinal_bytes(runs.len(), size_of::<i64>(), name.len()).ok_or_else(size_error)?;
        let custody = memory.reserve(bytes)?;
        let values = wide_ordinals(runs, context)?;
        let field = Arc::new(ArrowField::new(name, DataType::Int64, true));
        let logical = Some(LogicalType::Scalar(ScalarType::I64).maybe());
        output.append_column(Column::Arrow { array: Arc::new(values), field, logical }, custody, memory)?;
    }
    Ok(output)
}

fn wide_ordinals(runs: &UnnestRows, context: &dyn BatchWork) -> Result<Int64Array> {
    let mut values = arrow_array::builder::Int64Builder::with_capacity(runs.len());
    for (index, group) in runs.runs().enumerate() {
        context.check_cancelled_at(index)?;
        if group.child.is_none() {
            values.append_null();
            continue;
        }
        for place in 0..group.len {
            context.check_cancelled_at(place)?;
            values.append_value(wide_ordinal(group.ordinal_start, place)
                .ok_or_else(|| invalid(crate::errors::ORDINALITY_OVERFLOW, "List ordinal exceeds signed64 bits"))?);
        }
    }
    Ok(values.finish())
}

fn narrow_ordinals(runs: &UnnestRows, context: &dyn BatchWork) -> Result<Int32Array> {
    let mut values = Int32Builder::with_capacity(runs.len());
    for (index, group) in runs.runs().enumerate() {
        context.check_cancelled_at(index)?;
        if group.child.is_none() {
            values.append_null();
            continue;
        }
        for place in 0..group.len {
            context.check_cancelled_at(place)?;
            values.append_value(narrow_ordinal(place)
                .ok_or_else(|| invalid(crate::errors::ORDINALITY_OVERFLOW, "List ordinal exceeds signed32 bits"))?);
        }
    }
    Ok(values.finish())
}

fn expand_unnest_parents(batch: &ColumnBatch, runs: &Arc<UnnestRows>, ordinality: bool, context: &dyn BatchWork) -> Result<ColumnBatch> {
    let memory = context.memory();
    let rows = runs.len();
    let width = crate::batch_shape::unnest_width(batch.columns.len(), ordinality).ok_or_else(size_error)?;
    let mut output = ColumnBatch::with_column_capacity(rows, width, memory)?;
    let parents = RowExpansion::UnnestParents(Arc::clone(runs));
    for (position, column) in batch.columns.iter().enumerate() {
        context.check_cancelled()?;
        let (column, charge) = expanded_column(column, batch.column_reservation(position), &parents, rows, memory)?;
        output.append_column(column, charge, memory)?;
    }
    Ok(output)
}

fn finish_unnest(batch: &ColumnBatch, runs: Arc<UnnestRows>, (elements, custody): (Column, Arc<MemoryReservation>),
    ordinality: Option<&str>, outer: bool, context: &dyn BatchWork) -> Result<ColumnBatch> {
    let memory = context.memory();
    let rows = runs.len();
    let mut output = expand_unnest_parents(batch, &runs, ordinality.is_some(), context)?;
    output.append_column(elements, custody, memory)?;
    if let Some(name) = ordinality {
        let bytes = crate::batch_shape::ordinal_bytes(rows, size_of::<i32>(), name.len()).ok_or_else(size_error)?;
        let charge = memory.reserve(bytes)?;
        let array = Arc::new(narrow_ordinals(&runs, context)?);
        let field = Arc::new(ArrowField::new(name, DataType::Int32, outer));
        let logical = LogicalType::Scalar(ScalarType::I32);
        let column = Column::Arrow { array, field, logical: Some(if outer { logical.maybe() } else { logical }) };
        output.append_column(column, charge, memory)?;
    }
    context.check_cancelled()?;
    Ok(output)
}

pub fn expand_evaluated_lists(batch: &ColumnBatch, runs: UnnestRows, children: &[ColumnBatch], ordinality: Option<&str>, outer: bool,
    context: &dyn BatchWork) -> Result<Option<ColumnBatch>> {
    if runs.len() == 0 { return Ok(None); }
    let runs = Arc::new(runs);
    let arrow_child = |child: &ColumnBatch| matches!(child.columns.first(), Some(Column::Arrow { .. }));
    let (elements, custody) = if children.iter().all(arrow_child) {
        shared_elements(&runs, children, context)?
    } else {
        gathered_elements(&runs, children, context)?
    };
    finish_unnest(batch, runs, (elements, custody), ordinality, outer, context).map(Some)
}

type FundedColumn = (Column, Arc<MemoryReservation>);

fn arrow_page(child: &ColumnBatch) -> Result<(&ArrayRef, &Arc<ArrowField>, &Option<LogicalType>)> {
    match child.columns.first() {
        Some(Column::Arrow { array, field, logical }) => Ok((array, field, logical)),
        _ => Err(crate::broken("An evaluated list page is not one Arrow column")),
    }
}

/// The elements as they stand in the evaluated pages.
fn shared_elements(runs: &Arc<UnnestRows>, children: &[ColumnBatch], context: &dyn BatchWork) -> Result<FundedColumn> {
    let bytes = source_bytes(children.len() + 1, size_of::<Option<StoredVector>>()).ok_or_else(size_error)?;
    let bytes = children.iter().try_fold(bytes, |bytes, child| {
        let (_, _, logical) = arrow_page(child)?;
        bytes.checked_add(logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?).ok_or_else(size_error)
    })?;
    let custody = context.memory().reserve(bytes)?;
    let mut sources = Vec::with_capacity(children.len() + 1);
    sources.push(None);
    for (index, child) in children.iter().enumerate() {
        context.check_cancelled_at(index)?;
        let (array, field, logical) = arrow_page(child)?;
        sources.push(expansion_source(array, field, logical, child.column_reservation(0)));
    }
    let cells = SelectedRows::Expanded { expansion: RowExpansion::UnnestChildren(Arc::clone(runs)), rows: 0..runs.len(), input: None };
    Ok((Column::Selected(SelectedColumn { sources: Arc::new(sources), cells }), custody))
}

/// The elements copied out of the evaluated pages.
fn gathered_elements(runs: &UnnestRows, children: &[ColumnBatch], context: &dyn BatchWork) -> Result<FundedColumn> {
    #[allow(clippy::indexing_slicing, reason = "The runs number the evaluated list pages from 1, and a page has one column.")]
    let cells = runs.runs().flat_map(|group| {
        let child = group.child.map(|(source, start)| {
            let child = &children[source - 1];
            (&child.columns[0], child.column_reservation(0), start)
        });
        (0..group.len)
            .map(move |offset| child.map(|(column, owner, start)| (column, owner, start + offset)))
    });
    take_arrow_rows(cells, runs.len(), true, context.memory(), Some(context))
}

fn readable_mixed_unnest_layout(logical: &LogicalType, field: &ArrowField, lists: bool) -> bool {
    if !field.metadata().is_empty() { return false; }
    let logical = match logical { LogicalType::Maybe(inner) => inner.as_ref(), ty => ty };
    match field.data_type() {
        DataType::List(child) if lists => {
            let LogicalType::List { kind: ListKind::List, element } = logical else { return false; };
            readable_mixed_unnest_layout(element, child, false)
        }
        DataType::Union(fields, arrow_schema::UnionMode::Dense) => fields.iter().all(|(_, child)| readable_leg(logical, child, lists)),
        _ => is_plain_element(field),
    }
}

fn is_plain_element(field: &ArrowField) -> bool {
    match field.data_type() {
        DataType::Null => field.is_nullable(),
        DataType::Boolean | DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => true,
        _ => false,
    }
}

fn readable_leg(logical: &LogicalType, child: &ArrowField, lists: bool) -> bool {
    !matches!(child.data_type(), DataType::Union(..))
        && rtdb_columnar::from_field(child).is_ok_and(|actual| {
            keeps_stored_type(logical, child, &actual) && readable_mixed_unnest_layout(&actual, child, lists)
        })
}

/// A named leg can override the physical type in a logical read of the same cell.
fn keeps_stored_type(logical: &LogicalType, child: &ArrowField, actual: &LogicalType) -> bool {
    let LogicalType::Union(legs) = logical else { return true };
    legs.iter().all(|leg| leg_agrees(
        rtdb_columnar::leg_name(leg).is_ok_and(|name| name == *child.name()), leg == actual, leg.clone().maybe() == *actual,
    ))
}
