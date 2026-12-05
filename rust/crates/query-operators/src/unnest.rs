use std::{collections::{HashMap, HashSet}, mem::size_of, sync::Arc};

use arrow_array::{Array, FixedSizeListArray, ListArray, builder::Int32Builder};
use arrow_schema::{DataType, Field as ArrowField};
use rtdb_types::MemoryReservation;
use rtdb_query_columnar::{
    BatchWork, Column, ColumnBatch, RowExpansion, SelectedColumn, SelectedRows, StoredVector, UnnestRows,
    expanded_column, expansion_source, pack_evaluated_column, readable_list_type, size_error,
    stable_read_layout, take_arrow_rows,
};
use rtdb_value::{logical::{ListKind, LogicalType, ScalarType}, error::Result, value::Value};

use crate::invalid;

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
    expand_list_column(batch, (&batch.columns[position], batch.column_reservation(position)), ordinality, outer, context)
}

pub(crate) fn expand_list_column(batch: &ColumnBatch, list: (&Column, &Arc<MemoryReservation>), ordinality: Option<&str>, outer: bool,
    context: &dyn BatchWork) -> Result<Option<ColumnBatch>> {
    let Some(expansion) = list_column_expansion(batch.len, list, ListInput::Unbound { outer, narrow_ordinality: ordinality.is_some() }, context)? else {
        return Ok(None);
    };
    let runs = Arc::clone(&expansion.runs);
    if runs.len() == 0 {
        let width = batch.columns.len().checked_add(1 + usize::from(ordinality.is_some())).ok_or_else(size_error)?;
        return ColumnBatch::empty_with_width(width, context.memory()).map(Some);
    }
    let elements = expansion.elements(&runs);
    finish_unnest(batch, runs, (elements, expansion.custody), ordinality, outer, context).map(Some)
}

pub(crate) fn list_expansion(batch: &ColumnBatch, position: usize, expected: &LogicalType,
    context: &dyn BatchWork) -> Result<Option<UnnestExpansion>> {
    list_column_expansion(batch.len, (&batch.columns[position], batch.column_reservation(position)), ListInput::Bound(expected), context)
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
    let skip_empty_variable_lists = expected.is_some_and(|ty| {
        let ty = match ty { LogicalType::Maybe(inner) => inner.as_ref(), ty => ty };
        !matches!(ty, LogicalType::List { kind: ListKind::FixedSizeList(_), .. })
    });
    let memory = context.memory();
    let mut selection = memory.reserve(4096)?;
    let mut inputs = HashMap::new();
    let mut layouts = HashSet::new();
    let mut sources = vec![None];
    let mut runs = UnnestRows::new(memory)?;
    for row in 0..len {
        context.check_cancelled_at(row)?;
        let vector = match list {
            Column::Arrow { array, field, logical } => Some((array, field, logical.as_ref(), row, list_owner)),
            Column::Selected(selected) => selected.source(row)?.map(|((array, field, logical, custody), offset)| {
                (array, field, logical.as_ref(), offset, custody.as_ref().unwrap_or(list_owner))
            }),
            Column::Values(_) => return Ok(None),
        };
        let (source, start, count) = match vector {
            None => (0, 0, 0),
            Some((array, field, logical, offset, custody)) => {
                if skip_empty_variable_lists && array.as_any().downcast_ref::<ListArray>().is_some_and(|list| {
                    let offsets = list.value_offsets();
                    offsets[offset] == offsets[offset + 1]
                }) {
                    continue;
                }
                let layout = (Arc::as_ptr(field), logical.map(std::ptr::from_ref));
                if !layouts.contains(&layout) {
                    let lease = Arc::get_mut(&mut selection).expect("Unnest owns the selection reservation");
                    let bytes = field.size().checked_mul(8).and_then(|bytes| bytes.checked_add(512)).ok_or_else(size_error)?;
                    lease.grow_to(lease.bytes().checked_add(bytes).ok_or_else(size_error)?)?;
                    let inferred = if logical.is_none() && expected.is_some() { rtdb_columnar::from_field(field).ok() } else { None };
                    let Some(logical) = logical.or(inferred.as_ref()) else { return Ok(None); };
                    let readable = readable_list_type(logical, field, expected.is_none())
                        || (expected.is_some() && readable_mixed_unnest_layout(logical, field, true));
                    if expected.is_some_and(|expected| expected.join(logical) != *expected)
                        || !stable_read_layout(logical, field) || !readable
                    {
                        return Ok(None);
                    }
                    layouts.insert(layout);
                }
                let (array, offset) = if matches!(array.data_type(), DataType::Union(_, arrow_schema::UnionMode::Dense)) {
                    let cell = rtdb_columnar::ArrowCell { array: array.as_ref(), field, row: offset }.physical()?;
                    if !matches!(cell.array.data_type(), DataType::List(_)) { continue; }
                    (cell.array, cell.row)
                } else {
                    (array.as_ref(), offset)
                };
                if array.is_null(offset) || array.data_type() == &DataType::Null {
                    (0, 0, 0)
                } else {
                    let (field, values, start, count) = match array.data_type() {
                        DataType::List(field) => {
                            use arrow_array::cast::AsArray;
                            let list = array.as_list::<i32>();
                            let offsets = list.value_offsets();
                            let start = offsets[offset] as usize;
                            (field, list.values(), start, offsets[offset + 1] as usize - start)
                        }
                        DataType::FixedSizeList(field, width) => {
                            let list = array.as_any().downcast_ref::<FixedSizeListArray>().ok_or_else(|| {
                                rtdb_value::error::Anomaly::fault("rtdb.query/fixed-list-layout", "Fixed-size list field has an incompatible Arrow array")
                            })?;
                            let width = usize::try_from(*width).map_err(|_| {
                                rtdb_value::error::Anomaly::fault("rtdb.query/fixed-list-width", "Fixed-size list width is negative")
                            })?;
                            // Arrow slices rebase the child array, and value_offset narrows its index to i32.
                            let start = offset.checked_mul(width)
                                .filter(|&start| start.checked_add(width).is_some_and(|end| end <= list.values().len()))
                                .ok_or_else(|| rtdb_value::error::Anomaly::fault(
                                    "rtdb.query/fixed-list-span", "Fixed-size list child span exceeds its Arrow array",
                                ))?;
                            (field, list.values(), start, width)
                        }
                        _ => return Ok(None),
                    };
                    if count == 0 {
                        if outer { runs.push(row, None, narrow_ordinality, memory)?; }
                        continue;
                    }
                    let key = (Arc::as_ptr(values).cast::<()>(), Arc::as_ptr(field));
                    let source = if let Some(&source) = inputs.get(&key) {
                        source
                    } else {
                        let lease = Arc::get_mut(&mut selection).expect("Unnest owns the selection reservation");
                        let bytes = field.size().checked_mul(8).and_then(|bytes| bytes.checked_add(512)).ok_or_else(size_error)?;
                        lease.grow_to(lease.bytes().checked_add(bytes).ok_or_else(size_error)?)?;
                        let source = sources.len();
                        let logical = rtdb_columnar::from_field(field)?;
                        sources.push(Some((Arc::clone(values), Arc::clone(field), Some(logical), Some(Arc::clone(custody)))));
                        inputs.insert(key, source);
                        source
                    };
                    (source, start, count)
                }
            }
        };
        if count != 0 {
            let end = start.checked_add(count).ok_or_else(size_error)?;
            runs.push(row, Some((source, start..end)), narrow_ordinality, memory)?;
        } else if outer {
            runs.push(row, None, narrow_ordinality, memory)?;
        }
    }
    Ok(Some(UnnestExpansion { runs: Arc::new(runs), sources: Arc::new(sources), custody: selection }))
}

pub fn compatible_unnest_argument(batch: &ColumnBatch, position: usize, expected: &LogicalType) -> bool {
    let admits = |field: &ArrowField, logical: Option<&LogicalType>| {
        let inferred = if logical.is_none() { rtdb_columnar::from_field(field).ok() } else { None };
        logical.or(inferred.as_ref()).is_some_and(|actual| {
            expected.join(actual) == *expected && stable_read_layout(actual, field)
        })
    };
    match &batch.columns[position] {
        Column::Arrow { field, logical, .. } => admits(field, logical.as_ref()),
        Column::Selected(column) => column.sources.iter().flatten().all(|(_, field, logical, _)| admits(field, logical.as_ref())),
        Column::Values(_) => false,
    }
}

pub(crate) fn finish_filtered_unnest(batch: &ColumnBatch, expansion: &UnnestExpansion, runs: &Arc<UnnestRows>, ordinality: Option<&str>,
    context: &dyn BatchWork) -> Result<ColumnBatch> {
    let memory = context.memory();
    let mut output = expand_unnest_parents(batch, runs, 1 + usize::from(ordinality.is_some()), context)?;
    output.append_funded_column(expansion.elements(runs), Arc::clone(&expansion.custody), memory)?;
    if let Some(name) = ordinality {
        let bytes = runs.len().checked_mul(size_of::<i64>() + 1)
            .and_then(|bytes| bytes.checked_add(name.len())).and_then(|bytes| bytes.checked_add(512)).ok_or_else(size_error)?;
        let custody = memory.reserve(bytes)?;
        let mut values = arrow_array::builder::Int64Builder::with_capacity(runs.len());
        for (index, group) in runs.runs().enumerate() {
            context.check_cancelled_at(index)?;
            if group.child.is_none() {
                values.append_null();
                continue;
            }
            for ordinal in 0..group.len {
                context.check_cancelled_at(ordinal)?;
                let original = i64::try_from(group.ordinal_start + ordinal + 1)
                    .map_err(|_| invalid("ordinality-overflow", "List ordinal exceeds signed64 bits"))?;
                values.append_value(original);
            }
        }
        let field = Arc::new(ArrowField::new(name, DataType::Int64, true));
        let logical = Some(LogicalType::Scalar(ScalarType::I64).maybe());
        output.append_column(Column::Arrow { array: Arc::new(values.finish()), field, logical }, custody, memory)?;
    }
    Ok(output)
}

fn expand_unnest_parents(batch: &ColumnBatch, runs: &Arc<UnnestRows>, dependent_width: usize, context: &dyn BatchWork) -> Result<ColumnBatch> {
    let memory = context.memory();
    let rows = runs.len();
    let width = batch.columns.len().checked_add(dependent_width).ok_or_else(size_error)?;
    let mut output = ColumnBatch::with_column_capacity(rows, width, memory)?;
    let parents = RowExpansion::UnnestParents(Arc::clone(runs));
    for (position, column) in batch.columns.iter().enumerate() {
        context.check_cancelled()?;
        let (column, charge) = match column {
            Column::Values(values) => {
                let base = runs.group_count().checked_mul(size_of::<Value>()).ok_or_else(size_error)?;
                let bytes = runs.runs().try_fold(base, |bytes, group| {
                    bytes.checked_add(values[group.parent].retained_bytes()?).ok_or_else(size_error)
                })?;
                let scratch = memory.reserve(bytes)?;
                let values = runs.runs().map(|group| values[group.parent].clone()).collect::<Vec<_>>();
                let (packed, owner) = pack_evaluated_column(&values, memory)?;
                drop((values, scratch));
                expanded_column(&packed, &owner, &RowExpansion::UnnestGroups(Arc::clone(runs)), rows, memory)?
            }
            column => expanded_column(column, batch.column_reservation(position), &parents, rows, memory)?,
        };
        output.append_column(column, charge, memory)?;
    }
    Ok(output)
}

fn finish_unnest(batch: &ColumnBatch, runs: Arc<UnnestRows>, (elements, custody): (Column, Arc<MemoryReservation>),
    ordinality: Option<&str>, outer: bool, context: &dyn BatchWork) -> Result<ColumnBatch> {
    let memory = context.memory();
    let rows = runs.len();
    let mut output = expand_unnest_parents(batch, &runs, 1 + usize::from(ordinality.is_some()), context)?;
    output.append_column(elements, custody, memory)?;
    if let Some(name) = ordinality {
        let bytes = rows.checked_mul(size_of::<i32>() + 1)
            .and_then(|bytes| bytes.checked_add(name.len())).and_then(|bytes| bytes.checked_add(512)).ok_or_else(size_error)?;
        let charge = memory.reserve(bytes)?;
        let mut builder = Int32Builder::with_capacity(rows);
        for (index, group) in runs.runs().enumerate() {
            context.check_cancelled_at(index)?;
            if group.child.is_none() {
                builder.append_null();
                continue;
            }
            let count = group.len;
            for ordinal in 0..count {
                context.check_cancelled_at(ordinal)?;
                builder.append_value((ordinal + 1) as i32);
            }
        }
        let array = Arc::new(builder.finish());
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
    let memory = context.memory();
    let runs = Arc::new(runs);
    let (elements, custody) = if children.iter().all(|child| matches!(&child.columns[0], Column::Arrow { .. })) {
        let bytes = (children.len() + 1).checked_mul(size_of::<Option<StoredVector>>())
            .and_then(|bytes| bytes.checked_add(512)).ok_or_else(size_error)?;
        let bytes = children.iter().try_fold(bytes, |bytes, child| {
            let Column::Arrow { logical, .. } = &child.columns[0] else { unreachable!() };
            bytes.checked_add(logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?).ok_or_else(size_error)
        })?;
        let custody = memory.reserve(bytes)?;
        let mut sources = Vec::with_capacity(children.len() + 1);
        sources.push(None);
        for (index, child) in children.iter().enumerate() {
            context.check_cancelled_at(index)?;
            let Column::Arrow { array, field, logical } = &child.columns[0] else { unreachable!() };
            sources.push(expansion_source(array, field, logical, child.column_reservation(0)));
        }
        let cells = SelectedRows::Expanded { expansion: RowExpansion::UnnestChildren(Arc::clone(&runs)), rows: 0..runs.len(), input: None };
        (Column::Selected(SelectedColumn { sources: Arc::new(sources), cells }), custody)
    } else {
        let cells = runs.runs().flat_map(|group| {
            let child = group.child.map(|(source, start)| {
                let child = &children[source - 1];
                (&child.columns[0], child.column_reservation(0), start)
            });
            (0..group.len)
                .map(move |offset| child.map(|(column, owner, start)| (column, owner, start + offset)))
        });
        take_arrow_rows(cells, runs.len(), true, memory, Some(context))?
    };
    finish_unnest(batch, runs, (elements, custody), ordinality, outer, context).map(Some)
}

fn readable_mixed_unnest_layout(logical: &LogicalType, field: &ArrowField, lists: bool) -> bool {
    if !field.metadata().is_empty() { return false; }
    let logical = match logical { LogicalType::Maybe(inner) => inner.as_ref(), ty => ty };
    match field.data_type() {
        DataType::List(child) if lists => {
            let LogicalType::List { kind: ListKind::List, element } = logical else { return false; };
            readable_mixed_unnest_layout(element, child, false)
        }
        DataType::Union(fields, arrow_schema::UnionMode::Dense) => fields.iter().all(|(_, child)| {
            !matches!(child.data_type(), DataType::Union(..))
                && rtdb_columnar::from_field(child).is_ok_and(|actual| {
                    // A named leg can override the physical type in a logical read of the same cell.
                    let name_agrees = match logical {
                        LogicalType::Union(legs) => legs.iter().all(|leg| {
                            !rtdb_columnar::leg_name(leg).is_ok_and(|name| name == *child.name())
                                || *leg == actual || leg.clone().maybe() == actual
                        }),
                        _ => true,
                    };
                    name_agrees && readable_mixed_unnest_layout(&actual, child, lists)
                })
        }),
        DataType::Null => field.is_nullable(),
        DataType::Boolean | DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => true,
        _ => false,
    }
}
