use crate::BatchShape;
use std::{collections::BTreeMap, mem::size_of, sync::Arc};

use arrow_array::{cast::AsArray, types::{
    Decimal128Type, TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
}};
use arrow_schema::{DataType, TimeUnit as ArrowTimeUnit};

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{ArrowCell, CellReadCheck, plain_scalar};
use rtdb_plan::{AggregateExpr, AggregateFunction};
use rtdb_columnar::{BatchWork, Column, ColumnBatch};
use rtdb_value::{
    error::{Anomaly, Result},
    logical::{LogicalType, ScalarType},
    numeric_list::{NumericCell, NumericSpan},
    value::Value,
};

use crate::{AggregateTypes, ScalarAccumulator, ScalarKey, SumFactory, without_nullability};

fn invalid(code: rtdb_value::error::Code, message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(code, message.to_string())
}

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

impl<'a> Rows<'a> {
    pub fn columns(batch: &'a ColumnBatch, positions: &[usize], shape: BatchShape, work: &'a impl BatchWork) -> Result<Self> {
        if batch.len != 0 {
            for &position in positions {
                Self::validate_column(crate::column_at(batch, position)?, batch.len, work)?;
            }
        }
        Ok(Self { batch, shape, memory: work.memory() })
    }

    fn validate_column(column: &Column, len: usize, work: &impl BatchWork) -> Result<()> {
        type Layout = (*const arrow_schema::Field, Option<*const LogicalType>);
        let mut first: Option<(Layout, CellReadCheck<'_>)> = None;
        let mut reservation: Option<Arc<MemoryReservation>> = None;
        let mut additional: BTreeMap<Layout, CellReadCheck<'_>> = BTreeMap::new();
        for row in 0..len {
            work.check_cancelled_at(row)?;
            let Some(Some((array, field, logical, offset))) = column.arrow_cell(row) else { continue; };
            let layout = (std::ptr::from_ref(field), logical.map(std::ptr::from_ref));
            if let Some((known, check)) = &first && *known == layout {
                check.validate(array, offset)?;
                continue;
            }
            if let Some(check) = additional.get(&layout) {
                check.validate(array, offset)?;
                continue;
            }
            let check = {
                let derived;
                let _schema;
                let logical = match logical {
                    Some(logical) => logical,
                    None => {
                        _schema = work.memory().reserve(
                            field.size().checked_mul(8)
                                .ok_or_else(|| invalid(rtdb_columnar::errors::COLUMN_SIZE, "Column page exceeds addressable memory"))?,
                        )?;
                        derived = rtdb_columnar::from_field(field)?;
                        &derived
                    }
                };
                if logical == &LogicalType::Nothing {
                    return Err(rtdb_value::error::Anomaly::from_code(rtdb_columnar::errors::ZERO_LEG_READ, "The bottom type has no values to read"));
                }
                CellReadCheck::admit(field, array, logical, offset, work.memory())?
            };
            if first.is_none() {
                if let Column::Arrow { array, .. } = column
                    && array.len() >= len
                    && !check.requires_cell_validation()
                {
                    return Ok(());
                }
                first = Some((layout, check));
            } else {
                let bytes = additional.len().checked_add(1)
                    .and_then(|len| len.checked_mul(4 * (size_of::<(Layout, CellReadCheck<'_>)>() + 1)))
                    .ok_or_else(|| invalid(crate::errors::AGGREGATE_SIZE, "Read check inventory exceeds addressable memory"))?;
                match &mut reservation {
                    Some(reservation) => crate::sole(reservation)?.grow_to(bytes)?,
                    None => reservation = Some(work.memory().reserve(bytes)?),
                }
                additional.insert(layout, check);
            }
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
        let column = crate::column_at(self.batch, position)?;
        let inline = match column.arrow_cell(row) {
            Some(None) => true,
            Some(Some((array, _, logical, _))) => {
                // The exact scalar reader for these layouts returns its value on the stack.
                let direct = matches!(array.data_type(),
                    DataType::Null | DataType::Boolean | DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 |
                    DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 |
                    DataType::Float16 | DataType::Float32 | DataType::Float64 | DataType::Date32 | DataType::Date64 |
                    DataType::Timestamp(_, None) | DataType::Time32(_) | DataType::Time64(_) |
                    DataType::Duration(_) | DataType::Interval(_));
                direct && logical.is_none_or(|logical| matches!(logical, LogicalType::Scalar(_) | LogicalType::Null)
                    || matches!(logical, LogicalType::Maybe(inner) if matches!(inner.as_ref(), LogicalType::Scalar(_))))
            }
            None => false,
        };
        let reservation = if inline { None } else { Some(self.memory.reserve(column.bound(row)?)?) };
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
        let logical = logical?;
        let input = plain_scalar(logical)?;
        if Some(input) != plain_scalar(output) { return None; }
        if array.is_null(row) { return Some(Ok(())); }
        match (input, array.data_type()) {
            (ScalarType::Timestamp { .. }, DataType::Timestamp(unit, _)) => {
                let ticks = match unit {
                    ArrowTimeUnit::Second => array.as_primitive::<TimestampSecondType>().value(row),
                    ArrowTimeUnit::Millisecond => array.as_primitive::<TimestampMillisecondType>().value(row),
                    ArrowTimeUnit::Microsecond => array.as_primitive::<TimestampMicrosecondType>().value(row),
                    ArrowTimeUnit::Nanosecond => array.as_primitive::<TimestampNanosecondType>().value(row),
                };
                Some(state.temporal_extremum(ticks, minimum))
            }
            (ScalarType::Decimal { bit_width: 128, .. }, DataType::Decimal128(..)) => {
                Some(state.decimal_extremum(array.as_primitive::<Decimal128Type>().value(row), minimum))
            }
            _ => match ScalarKey::read_resolved(ArrowCell { array, field, row }, logical)? {
                ScalarKey::Text(text) => Some(state.byte_extremum(text.as_bytes(), minimum, memory, || Value::Utf8(text.to_owned()))),
                ScalarKey::Keyword(text) => Some(state.byte_extremum(text.as_bytes(), minimum, memory,
                    || Value::Keyword(rtdb_value::id::Keyword::from_name(text)))),
                ScalarKey::Bytes(bytes) => Some(state.byte_extremum(bytes, minimum, memory, || Value::Binary(bytes.to_vec()))),
                _ => None,
            },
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

    pub fn arrow_column(&self, position: Option<usize>) -> Option<&'a Column> {
        self.batch.columns.get(position?)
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
            Self::Global(len) => (len, Default::default()),
            Self::Grouped(ordinals) => (0, ordinals),
        };
        std::iter::repeat_n(0, global).chain(ordinals.iter().map(|&group| group as usize))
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
        if self.values.len() >= count { return Ok(()); }
        let bytes = count.checked_mul(size_of::<T>())
            .ok_or_else(|| invalid(crate::errors::AGGREGATE_SIZE, "Aggregate group accumulator capacity overflow"))?;
        let reservation = self.state.reserve(bytes)?;
        self.values.reserve_exact(count - self.values.len());
        self.values.resize_with(count, T::default);
        self.reservation = reservation;
        Ok(())
    }
}

pub(crate) fn state_at<T>(states: &mut [T], group: usize) -> Result<&mut T> {
    states.get_mut(group).ok_or_else(|| invalid(crate::errors::AGGREGATE_GROUP, "An aggregate group has no state"))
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
            A::Sum | A::Average => {
                let summer = SumFactory::new(types.input(), types.output_type())?;
                self.ensure(group_count)?;
                self.sum_page(page, mapping, selected, argument, &summer, work)?;
                if aggregate.function == A::Average {
                    self.count_page(page, mapping, selected, argument, work)?;
                }
            }
            A::VariancePopulation | A::VarianceSample | A::StddevPopulation | A::StddevSample => {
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
                self.count_page(page, mapping, selected, argument, work)?;
            }
            A::Min | A::Max => {
                self.ensure(group_count)?;
                let minimum = aggregate.function == A::Min;
                let output = types.output_type();
                for (row, group) in mapping.iter().enumerate() {
                    work.check_cancelled_at(row)?;
                    if selected(row) {
                        let state = state_at(&mut self.values, group)?;
                        if let Some(result) = page.inline_extremum(row, argument, output, state, minimum, &self.state) {
                            result?;
                        } else {
                            let value = page.value(row, argument)?;
                            state.scalar_extremum(value.as_ref(), output, minimum, timezone, work.memory(), &self.state)?;
                        }
                    }
                }
            }
            A::Every | A::Any => {
                self.ensure(group_count)?;
                let every = aggregate.function == A::Every;
                for (row, group) in mapping.iter().enumerate() {
                    work.check_cancelled_at(row)?;
                    if !selected(row) { continue; }
                    let state = state_at(&mut self.values, group)?;
                    let value = page.value(row, argument)?;
                    match value.as_ref() {
                        Value::Null | Value::Undefined => (),
                        Value::Bool(value) => state.reduce_boolean(*value, every)?,
                        _ => return Err(rtdb_value::error::Anomaly::from_code(
                            rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, "Boolean aggregate requires boolean input",
                        )),
                    }
                }
            }
            _ => return Err(crate::broken("A scalar state cannot hold this aggregate")),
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
                    summer.add(state, &cell.into_value(), index, &self.state)?;
                    continue;
                }
                None => (),
            }
            let value = page.value(index, argument)?;
            summer.add(state, value.as_ref(), index, &self.state)?;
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
                state.count = state.count.wrapping_add(1);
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
) -> Result<Vec<Option<crate::NumericCell>>> {
    if !matches!(
        without_nullability(input),
        LogicalType::Scalar(ScalarType::I32 | ScalarType::I64 | ScalarType::U32 | ScalarType::U64 | ScalarType::F64)
    ) {
        return Err(rtdb_value::error::Anomaly::from_code(crate::errors::VARIANCE_INPUT, "Reference variance requires an IntVector, LongVector or DoubleVector"));
    }
    scope.reserve(
        page.len().checked_mul(size_of::<Option<crate::NumericCell>>())
            .ok_or_else(|| invalid(crate::errors::AGGREGATE_SIZE, "Variance input column capacity overflow"))?,
    )?;
    let mut inputs = Vec::with_capacity(page.len());
    for row in 0..page.len() {
        work.check_cancelled()?;
        let value = if let Some(cell) = page.numeric_cell(row, argument) {
            match cell.signed().integer() {
                Some(value) => Some(crate::NumericCell::Integer(value as i64)),
                None => cell.as_f64().map(crate::NumericCell::Float64),
            }
        } else {
            let cell = page.value(row, argument)?;
            match cell.as_ref() {
                Value::Null | Value::Undefined => None,
                value => Some(crate::NumericCell::contributor(value)?),
            }
        };
        inputs.push(value);
    }
    Ok(inputs)
}
