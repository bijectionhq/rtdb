use super::invalid;
use super::BatchShape;
use std::{collections::BTreeMap, mem::size_of, sync::Arc};

use arrow_array::Array;
use arrow_schema::{DataType, Field};

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{ArrowCell, CellReadCheck, Cells, Raw, plain_scalar};
use rtdb_plan::{AggregateExpr, AggregateFunction};
use rtdb_columnar::{BatchWork, Column, ColumnBatch};
use {rtdb_value::error::Result, rtdb_storage_encoding::{
    logical::{LogicalType, ScalarType},
    numeric_list::{NumericCell, NumericSpan},
    value::Value,
}};

use super::{AggregateTypes, ScalarAccumulator, ScalarKey, SumFactory, without_nullability};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod grouped_step;

use grouped_step::{InPlace, Truth};

#[derive(Clone, Copy)]
pub struct Rows<'a> {
    pub batch: &'a ColumnBatch,
    pub shape: BatchShape,
    pub memory: &'a Arc<MemoryBudget>,
}

pub enum AggregateCell<'a> {
    Borrowed(&'a Value),
    Read { value: Value, _reservation: Option<Arc<MemoryReservation>> },
}

impl AsRef<Value> for AggregateCell<'_> {
    fn as_ref(&self) -> &Value {
        match self {
            Self::Borrowed(value) => value,
            Self::Read { value, .. } => value,
        }
    }
}

type Layout = (*const Field, Option<*const LogicalType>);

/// The checks of the layouts that a column was found to have. Most columns have one.
#[derive(Default)]
struct Checks<'a> {
    first: Option<(Layout, CellReadCheck<'a>)>,
    additional: BTreeMap<Layout, CellReadCheck<'a>>,
    reservation: Option<Arc<MemoryReservation>>,
}

impl<'a> Checks<'a> {
    fn of(&self, layout: Layout) -> Option<&CellReadCheck<'a>> {
        match &self.first {
            Some((known, check)) if *known == layout => Some(check),
            _ => self.additional.get(&layout),
        }
    }

    fn add(&mut self, layout: Layout, check: CellReadCheck<'a>, memory: &Arc<MemoryBudget>) -> Result<()> {
        if self.first.is_none() {
            self.first = Some((layout, check));
            return Ok(());
        }
        let bytes = grouped_step::bytes_with_one_more(self.additional.len(), 4 * (size_of::<(Layout, CellReadCheck<'_>)>() + 1))
            .ok_or_else(|| invalid(super::errors::AGGREGATE_SIZE, "Read check inventory exceeds addressable memory"))?;
        match &mut self.reservation {
            Some(reservation) => super::sole(reservation)?.cover(bytes)?,
            None => self.reservation = Some(memory.reserve(bytes)?),
        }
        self.additional.insert(layout, check);
        Ok(())
    }
}

/// Admits the first cell of a layout. A column without a logical type gets the one that its field derives.
fn admit_cell<'a>(
    field: &'a Field, array: &dyn Array, logical: Option<&LogicalType>, offset: usize, memory: &Arc<MemoryBudget>,
) -> Result<CellReadCheck<'a>> {
    let derived;
    let _schema;
    let logical = match logical {
        Some(logical) => logical,
        None => {
            _schema = memory.reserve(
                grouped_step::bytes_of(field.size(), 8)
                    .ok_or_else(|| invalid(rtdb_columnar::errors::COLUMN_SIZE, "Column page exceeds addressable memory"))?,
            )?;
            derived = rtdb_columnar::from_field(field)?;
            &derived
        }
    };
    if logical == &LogicalType::Nothing {
        return Err(rtdb_value::error::Anomaly::from_code(rtdb_columnar::errors::ZERO_LEG_READ, "The bottom type has no values to read"));
    }
    CellReadCheck::admit(field, array, logical, offset, memory)
}

/// Whether `check`, which admitted the first cell of `column`, answers for all its `rows`.
fn settles_column(column: &Column, rows: usize, check: &CellReadCheck<'_>) -> bool {
    let stored = match column {
        Column::Arrow { array, .. } => array.len(),
        Column::Selected(selected) => {
            if check.requires_cell_validation() { return false; }
            let Some((_, span)) = selected.contiguous_source(0..rows) else { return false; };
            span.len()
        }
    };
    grouped_step::settles_column(stored, rows, check.requires_cell_validation())
}

/// Whether the exact scalar reader of this layout returns its value on the stack.
fn is_direct(layout: &DataType) -> bool {
    matches!(layout,
        DataType::Null | DataType::Boolean | DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 |
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 |
        DataType::Float16 | DataType::Float32 | DataType::Float64 | DataType::Date32 | DataType::Date64 |
        DataType::Timestamp(_, None) | DataType::Time32(_) | DataType::Time64(_) |
        DataType::Duration(_) | DataType::Interval(_))
}

fn is_scalar(logical: &LogicalType) -> bool {
    matches!(logical, LogicalType::Null) || plain_scalar(logical).is_some()
}

fn reads_inline(column: &Column, row: usize) -> bool {
    match column.arrow_cell(row) {
        Some(None) => true,
        Some(Some((array, _, logical, _))) => grouped_step::is_inline(is_direct(array.data_type()), logical.map(is_scalar)),
        None => false,
    }
}

/// Whether the stored numbers of a cell order as its values do.
fn orders_raw(input: &ScalarType, layout: &DataType) -> bool {
    matches!((input, layout), (ScalarType::Timestamp { .. }, DataType::Timestamp(..))
        | (ScalarType::Decimal { bit_width: 128, .. }, DataType::Decimal128(..)))
}

fn raw_extremum(cell: ArrowCell<'_>, state: &mut ScalarAccumulator, minimum: bool) -> Option<Result<()>> {
    match Cells::open(cell.array).and_then(|cells| cells.map_or(Ok(None), |cells| cells.get(cell.row))) {
        Ok(Some(Raw::Count64(ticks))) => Some(state.temporal_extremum(ticks, minimum)),
        Ok(Some(Raw::Coefficient { bytes, .. })) => {
            let [.., low] = bytes.as_chunks::<16>().0 else { return None; };
            Some(state.decimal_extremum(i128::from_be_bytes(*low), minimum))
        }
        Ok(_) => None,
        Err(anomaly) => Some(Err(anomaly)),
    }
}

fn key_extremum(
    cell: ArrowCell<'_>, logical: &LogicalType, state: &mut ScalarAccumulator, minimum: bool, memory: &Arc<MemoryBudget>,
) -> Option<Result<()>> {
    match ScalarKey::read_resolved(cell, logical)? {
        ScalarKey::Text(text) => Some(state.byte_extremum(text.as_bytes(), minimum, memory, || Value::Utf8(text.to_owned()))),
        ScalarKey::Keyword(text) => Some(state.byte_extremum(text.as_bytes(), minimum, memory,
            || Value::Keyword(rtdb_storage_encoding::id::Keyword::from_name(text)))),
        ScalarKey::Uri(text) => Some(state.uri_extremum(text, minimum, memory)),
        ScalarKey::Bytes(bytes) => Some(state.byte_extremum(bytes, minimum, memory, || Value::Binary(bytes.to_vec()))),
        _ => None,
    }
}

impl<'a> Rows<'a> {
    pub fn columns(batch: &'a ColumnBatch, positions: &[usize], shape: BatchShape, work: &'a impl BatchWork) -> Result<Self> {
        if batch.len != 0 {
            for &position in positions {
                Self::validate_column(super::column_at(batch, position)?, batch.len, work)?;
            }
        }
        Ok(Self { batch, shape, memory: work.memory() })
    }

    fn validate_column(column: &Column, len: usize, work: &impl BatchWork) -> Result<()> {
        let mut checks = Checks::default();
        for row in 0..len {
            work.check_cancelled_at(row)?;
            let Some(Some((array, field, logical, offset))) = column.arrow_cell(row) else { continue; };
            let layout = (std::ptr::from_ref(field), logical.map(std::ptr::from_ref));
            if let Some(check) = checks.of(layout) {
                check.validate(array, offset)?;
                continue;
            }
            let check = admit_cell(field, array, logical, offset, work.memory())?;
            if checks.first.is_none() && settles_column(column, len, &check) {
                return Ok(());
            }
            checks.add(layout, check, work.memory())?;
        }
        Ok(())
    }

    pub fn len(&self) -> usize { self.batch.len }

    fn numeric_cell(&self, row: usize, position: Option<usize>) -> Option<NumericCell> {
        let Some((array, field, _, row)) = self.batch.columns.get(position?)?.arrow_cell(row)? else {
            return Some(NumericCell::Null);
        };
        NumericSpan::selected(field, array, row..row + 1)?.get(0)
    }

    pub fn value(&self, row: usize, position: Option<usize>) -> Result<AggregateCell<'a>> {
        let Some(position) = position else { return Ok(AggregateCell::Borrowed(&Value::Null)); };
        let column = super::column_at(self.batch, position)?;
        let reservation = if reads_inline(column, row) { None } else { Some(self.memory.reserve(column.bound(row)?)?) };
        let mut value = column.value(row)?;
        if self.shape.admits_dates() { value.admit_expression_dates()?; }
        Ok(AggregateCell::Read { value, _reservation: reservation })
    }

    fn inline_extremum(
        &self, row: usize, position: Option<usize>, output: &LogicalType, state: &mut ScalarAccumulator,
        minimum: bool, memory: &Arc<MemoryBudget>,
    ) -> Option<Result<()>> {
        let Some((array, field, logical, row)) = self.batch.columns.get(position?)?.arrow_cell(row)? else {
            return Some(Ok(()));
        };
        let input = logical.and_then(plain_scalar);
        match grouped_step::in_place(input.map(|input| Some(input) == plain_scalar(output)), array.is_null(row)) {
            InPlace::Declined => None,
            InPlace::Null => Some(Ok(())),
            InPlace::Compared => {
                let cell = ArrowCell { array, field, row };
                if orders_raw(input?, array.data_type()) {
                    raw_extremum(cell, state, minimum)
                } else {
                    key_extremum(cell, logical?, state, minimum, memory)
                }
            }
        }
    }

    fn is_null(&self, row: usize, position: Option<usize>) -> Result<bool> {
        if let Some(position) = position
            && let Some(is_null) = self.batch.columns.get(position).and_then(|column| column.null_at(row))
        {
            return Ok(is_null);
        }
        if let Some(cell) = self.numeric_cell(row, position) {
            return Ok(matches!(cell, NumericCell::Null));
        }
        Ok(matches!(self.value(row, position)?.as_ref(), Value::Null | Value::Undefined))
    }
}

#[derive(Clone, Copy)]
pub enum GroupMapping<'a> {
    Global(usize),
    Grouped(&'a [i32]),
}

impl<'a> GroupMapping<'a> {
    pub fn iter(self) -> impl Iterator<Item = usize> + Clone + 'a {
        let (global, ordinals) = match self {
            Self::Global(len) => (Some(len), Default::default()),
            Self::Grouped(ordinals) => (None, ordinals),
        };
        std::iter::repeat_n(0, grouped_step::leading_rows(global)).chain(ordinals.iter().map(|&group| group as usize))
    }
}

pub fn count_is_present(page: Rows<'_>, row: usize, argument: Option<usize>) -> Result<bool> {
    Ok(!page.is_null(row, argument)?)
}

pub struct GroupStates<T> {
    pub values: Vec<T>,
    state: Arc<rtdb_budget::memory::MemoryBudget>,
    reservation: Arc<MemoryReservation>,
}

impl<T: Default> GroupStates<T> {
    pub fn new(memory: &Arc<MemoryBudget>) -> Result<Self> {
        let state = Arc::clone(memory);
        let reservation = state.reserve(0)?;
        Ok(Self { values: Vec::new(), state, reservation })
    }
    pub fn into_parts(self) -> (Vec<T>, Arc<MemoryReservation>) {
        (self.values, self.reservation)
    }

    pub fn ensure(&mut self, count: usize) -> Result<()> {
        let Some(missing) = grouped_step::missing(self.values.len(), count) else { return Ok(()); };
        let bytes = grouped_step::bytes_of(count, size_of::<T>())
            .ok_or_else(|| invalid(super::errors::AGGREGATE_SIZE, "Aggregate group accumulator capacity overflow"))?;
        let reservation = self.state.reserve(bytes)?;
        self.values.reserve_exact(missing);
        self.values.resize_with(count, T::default);
        self.reservation = reservation;
        Ok(())
    }
}

pub(crate) fn state_at<T>(states: &mut [T], group: usize) -> Result<&mut T> {
    states.get_mut(group).ok_or_else(|| invalid(super::errors::AGGREGATE_GROUP, "An aggregate group has no state"))
}

fn truth(value: &Value) -> Truth {
    let read = match value {
        Value::Bool(value) => Some(*value),
        _ => None,
    };
    grouped_step::truth_of(matches!(value, Value::Null | Value::Undefined), read)
}

pub type ScalarGroups = GroupStates<ScalarAccumulator>;

impl ScalarGroups {
    pub fn aggregate(
        &mut self, page: Rows<'_>, mapping: GroupMapping<'_>, selected: impl Fn(usize) -> bool + Copy,
        group_count: usize, argument: Option<usize>, aggregate: &AggregateExpr, types: &AggregateTypes,
        scope: &rtdb_budget::allocation::AllocationScope, work: &impl BatchWork, timezone: &str,
    ) -> Result<()> {
        use AggregateFunction as A;
        match aggregate.function {
            A::Sum | A::SqlSum | A::Average => {
                self.sum_groups(page, mapping, selected, group_count, argument, types, work)?;
                if aggregate.function == A::Average {
                    self.count_page(page, mapping, selected, argument, work)?;
                }
                Ok(())
            }
            A::VariancePopulation | A::VarianceSample | A::StddevPopulation | A::StddevSample =>
                self.square_groups(page, mapping, selected, group_count, argument, types, scope, work),
            A::Min | A::Max =>
                self.bound_groups(page, mapping, selected, group_count, argument, types, aggregate.function == A::Min, work, timezone),
            A::Every | A::Any =>
                self.reduce_groups(page, mapping, selected, group_count, argument, aggregate.function == A::Every, work),
            _ => Err(super::broken("A scalar state cannot hold this aggregate")),
        }
    }

    fn sum_groups(
        &mut self, page: Rows<'_>, mapping: GroupMapping<'_>, selected: impl Fn(usize) -> bool + Copy,
        group_count: usize, argument: Option<usize>, types: &AggregateTypes, work: &impl BatchWork,
    ) -> Result<()> {
        let summer = SumFactory::new(types.input(), types.output_type())?;
        self.ensure(group_count)?;
        self.sum_page(page, mapping, selected, argument, &summer, work)
    }

    /// Adds the count, the sum and the squares of the inputs, of which a variance is made.
    fn square_groups(
        &mut self, page: Rows<'_>, mapping: GroupMapping<'_>, selected: impl Fn(usize) -> bool + Copy,
        group_count: usize, argument: Option<usize>, types: &AggregateTypes,
        scope: &rtdb_budget::allocation::AllocationScope, work: &impl BatchWork,
    ) -> Result<()> {
        let inputs = variance_inputs(page, argument, types.input(), scope, work)?;
        let sum_type = LogicalType::Scalar(ScalarType::F64);
        let summer = SumFactory::new(types.input(), &sum_type)?;
        self.ensure(group_count)?;
        self.sum_page(page, mapping, selected, argument, &summer, work)?;
        for (row, (value, group)) in inputs.into_iter().zip(mapping.iter()).enumerate() {
            work.check_cancelled()?;
            if selected(row) && let Some(value) = value {
                state_at(&mut self.values, group)?.add_square(value, &self.state)?;
            }
        }
        self.count_page(page, mapping, selected, argument, work)
    }

    /// Keeps the least input of each group, or the greatest one.
    fn bound_groups(
        &mut self, page: Rows<'_>, mapping: GroupMapping<'_>, selected: impl Fn(usize) -> bool + Copy,
        group_count: usize, argument: Option<usize>, types: &AggregateTypes, minimum: bool, work: &impl BatchWork, timezone: &str,
    ) -> Result<()> {
        self.ensure(group_count)?;
        let output = types.output_type();
        for (row, group) in mapping.iter().enumerate() {
            work.check_cancelled_at(row)?;
            if !selected(row) { continue; }
            let state = state_at(&mut self.values, group)?;
            if let Some(result) = page.inline_extremum(row, argument, output, state, minimum, &self.state) {
                result?;
            } else {
                let value = page.value(row, argument)?;
                state.scalar_extremum(value.as_ref(), output, minimum, timezone, work.memory(), &self.state)?;
            }
        }
        Ok(())
    }

    fn reduce_groups(
        &mut self, page: Rows<'_>, mapping: GroupMapping<'_>, selected: impl Fn(usize) -> bool + Copy,
        group_count: usize, argument: Option<usize>, every: bool, work: &impl BatchWork,
    ) -> Result<()> {
        self.ensure(group_count)?;
        for (row, group) in mapping.iter().enumerate() {
            work.check_cancelled_at(row)?;
            if !selected(row) { continue; }
            let state = state_at(&mut self.values, group)?;
            match truth(page.value(row, argument)?.as_ref()) {
                Truth::Passed => (),
                Truth::Reduced(value) => state.reduce_boolean(value, every)?,
                Truth::Refused => return Err(rtdb_value::error::Anomaly::from_code(
                    rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, "Boolean aggregate requires boolean input",
                )),
            }
        }
        Ok(())
    }

    pub fn sum_page(
        &mut self, page: Rows<'_>, mapping: GroupMapping<'_>, selected: impl Fn(usize) -> bool + Copy,
        argument: Option<usize>, summer: &SumFactory<'_>, work: &impl BatchWork,
    ) -> Result<()> {
        let _scratch = work.memory().reserve(4096)?;
        for (index, group) in mapping.iter().enumerate() {
            work.check_cancelled_at(index)?;
            if !selected(index) { continue; }
            let state = state_at(&mut self.values, group)?;
            match page.numeric_cell(index, argument) {
                Some(NumericCell::Decimal(coefficient, parameters)) => {
                    if let Some(result) = summer.add_decimal_float(state, coefficient, parameters.scale, &self.state) {
                        result?;
                        continue;
                    }
                }
                Some(cell) => {
                    summer.add(state, &cell.into_value(), &self.state)?;
                    continue;
                }
                None => (),
            }
            let value = page.value(index, argument)?;
            summer.add(state, value.as_ref(), &self.state)?;
        }
        Ok(())
    }

    pub fn count_page(
        &mut self, page: Rows<'_>, mapping: GroupMapping<'_>, selected: impl Fn(usize) -> bool + Copy,
        argument: Option<usize>, work: &impl BatchWork,
    ) -> Result<()> {
        for (row, group) in mapping.iter().enumerate() {
            work.check_cancelled_at(row)?;
            if !selected(row) { continue; }
            if count_is_present(page, row, argument)? {
                let state = state_at(&mut self.values, group)?;
                state.count = grouped_step::counted(state.count);
            }
        }
        Ok(())
    }
}

#[doc(hidden)]
/// A page's variance inputs, integers unrounded and NULL as `None`; `ScalarAccumulator::add_square` squares each one exactly.
pub fn variance_inputs(
    page: Rows<'_>, argument: Option<usize>, input: &LogicalType,
    scope: &rtdb_budget::allocation::AllocationScope, work: &impl BatchWork,
) -> Result<Vec<Option<super::NumericCell>>> {
    if !matches!(
        without_nullability(input),
        LogicalType::Scalar(ScalarType::I32 | ScalarType::I64 | ScalarType::U32 | ScalarType::U64 | ScalarType::F64)
    ) {
        return Err(rtdb_value::error::Anomaly::from_code(super::errors::VARIANCE_INPUT, "Reference variance requires an IntVector, LongVector or DoubleVector"));
    }
    scope.reserve(
        grouped_step::bytes_of(page.len(), size_of::<Option<super::NumericCell>>())
            .ok_or_else(|| invalid(super::errors::AGGREGATE_SIZE, "Variance input column capacity overflow"))?,
    )?;
    let mut inputs = Vec::with_capacity(page.len());
    for row in 0..page.len() {
        work.check_cancelled()?;
        let value = if let Some(cell) = page.numeric_cell(row, argument) {
            match cell.signed().integer() {
                Some(value) => Some(super::NumericCell::Integer(value as i64)),
                None => cell.as_f64().map(super::NumericCell::Float64),
            }
        } else {
            let cell = page.value(row, argument)?;
            match cell.as_ref() {
                Value::Null | Value::Undefined => None,
                value => Some(super::NumericCell::contributor(value)?),
            }
        };
        inputs.push(value);
    }
    Ok(inputs)
}

#[cfg(test)]
#[test]
fn a_single_aggregate_check_covers_only_a_complete_range_of_plain_cells() {
    use arrow_array::StringArray;
    use rtdb_columnar::{SelectedColumn, SelectedRows};
    use super::aggregate::fixtures::{TestExecution, TestOptions};

    let work = TestExecution::new(TestOptions::default(), 1 << 20);
    let column = |ty, cells| {
        let logical = LogicalType::Scalar(ty);
        let field = Arc::new(rtdb_columnar::to_field("arg", &logical).unwrap());
        let array: arrow_array::ArrayRef = Arc::new(StringArray::from(vec!["%", "https://example.com/", "https://example.org/", "%"]));
        Column::Selected(SelectedColumn { sources: Arc::new(vec![Some((array, field, Some(logical), None))]), cells })
    };
    let covered = |column: &Column, len| {
        let (array, field, logical, row) = column.arrow_cell(0).unwrap().unwrap();
        let check = admit_cell(field, array, logical, row, work.memory()).unwrap();
        settles_column(column, len, &check)
    };
    let plain = column(ScalarType::Utf8, SelectedRows::Span(1..4));
    assert!(covered(&plain, 3));
    assert!(!covered(&plain, 4));
    let scattered = column(ScalarType::Utf8, SelectedRows::Picks(Arc::new(vec![(0, 1), (0, 3)])));
    assert!(!covered(&scattered, 2));
    let past = column(ScalarType::Utf8, SelectedRows::Span(1..5));
    assert!(!covered(&past, 4));
    assert!(Rows::validate_column(&past, 4, &work).is_err());
    let uri = column(ScalarType::Uri, SelectedRows::Span(1..4));
    assert!(!covered(&uri, 3));
    assert!(Rows::validate_column(&uri, 2, &work).is_ok());
    assert!(Rows::validate_column(&uri, 3, &work).is_err());
}
