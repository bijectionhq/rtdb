use std::{collections::HashMap, mem::size_of, sync::Arc};

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::CellReadCheck;
use rtdb_plan::{AggregateExpr, AggregateFunction};
use rtdb_query_columnar::{BatchWork, Column, ColumnBatch};
use rtdb_value::{
    error::{Anomaly, Result},
    logical::{LogicalType, ScalarType},
    value::Value,
};

use crate::{AggregateTypes, ScalarAccumulator, SumFactory, vector_double, without_nullability};

fn invalid(code: &str, message: impl std::fmt::Display) -> Anomaly {
    Anomaly::incorrect(format!("rtdb.query/{code}"), message.to_string())
}

#[derive(Clone, Copy)]
pub struct Rows<'a> {
    pub batch: &'a ColumnBatch,
    pub projected: bool,
    pub memory: &'a Arc<MemoryBudget>,
}

pub enum AggregateCell<'a> {
    Borrowed(&'a Value),
    Read { value: Value, _reservation: Arc<rtdb_budget::memory::MemoryReservation> },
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
    pub fn columns(batch: &'a ColumnBatch, positions: &[usize], projected: bool, work: &'a impl BatchWork) -> Result<Self> {
        if batch.len != 0 {
            for &position in positions {
                Self::validate_column(&batch.columns[position], batch.len, work)?;
            }
        }
        Ok(Self { batch, projected, memory: work.memory() })
    }

    fn validate_column(column: &Column, len: usize, work: &impl BatchWork) -> Result<()> {
        type Layout = (*const arrow_schema::Field, Option<*const LogicalType>);
        let mut first: Option<(Layout, CellReadCheck<'_>)> = None;
        let mut reservation: Option<Arc<MemoryReservation>> = None;
        let mut additional: HashMap<Layout, CellReadCheck<'_>> = HashMap::new();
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
                                .ok_or_else(|| invalid("column-size", "Column page exceeds addressable memory"))?,
                        )?;
                        derived = rtdb_columnar::from_field(field)?;
                        &derived
                    }
                };
                if logical == &LogicalType::Nothing {
                    return Err(rtdb_value::error::Anomaly::fault(
                        "xtdb/zero-leg-read",
                        "The bottom type has no values to read",
                    ));
                }
                CellReadCheck::admit(field, array, logical, offset, work.memory())?
            };
            if first.is_none() {
                first = Some((layout, check));
            } else {
                let bytes = additional.len().checked_add(1)
                    .and_then(|len| len.checked_mul(4 * (size_of::<(Layout, CellReadCheck<'_>)>() + 1)))
                    .ok_or_else(|| invalid("aggregate-size", "Read check inventory exceeds addressable memory"))?;
                match &mut reservation {
                    Some(reservation) => Arc::get_mut(reservation).expect("Read checks own their reservation").grow_to(bytes)?,
                    None => reservation = Some(work.memory().reserve(bytes)?),
                }
                additional.insert(layout, check);
            }
        }
        Ok(())
    }

    pub fn len(&self) -> usize { self.batch.len }

    pub fn value(&self, row: usize, position: Option<usize>) -> Result<AggregateCell<'a>> {
        let Some(position) = position else { return Ok(AggregateCell::Borrowed(&Value::Null)); };
        let column = &self.batch.columns[position];
        if let Column::Values(values) = column && (!self.projected || !values[row].has_calendar_object()) {
            return Ok(AggregateCell::Borrowed(&values[row]));
        }
        let reservation = self.memory.reserve(column.bound(row)?)?;
        let mut value = column.value(row)?;
        if self.projected { value.admit_expression_dates()?; }
        Ok(AggregateCell::Read { value, _reservation: reservation })
    }

    fn is_null(&self, row: usize, position: Option<usize>) -> Result<bool> {
        if let Some(position) = position
            && let Some(is_null) = self.batch.columns[position].null_at(row)
        {
            return Ok(is_null);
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
        let (len, ordinals) = match self {
            Self::Global(len) => (len, None),
            Self::Grouped(ordinals) => (ordinals.len(), Some(ordinals)),
        };
        (0..len).map(move |row| ordinals.map_or(0, |groups| groups[row] as usize))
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
            .ok_or_else(|| invalid("aggregate-size", "Aggregate group accumulator capacity overflow"))?;
        let reservation = self.state.reserve(bytes)?;
        self.values.reserve_exact(count - self.values.len());
        self.values.resize_with(count, T::default);
        self.reservation = reservation;
        Ok(())
    }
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
                let squares = square_column(page, argument, types.input(), scope, work)?;
                let sum_type = LogicalType::Scalar(ScalarType::F64);
                let summer = SumFactory::new(types.input(), &sum_type)?;
                self.ensure(group_count)?;
                self.sum_page(page, mapping, selected, argument, &summer, work)?;
                for (row, (value, group)) in squares.into_iter().zip(mapping.iter()).enumerate() {
                    work.check_cancelled()?;
                    if selected(row) && let Some(value) = value {
                        let state = &mut self.values[group];
                        state.squares = Some(state.squares.map_or(value, |previous| previous + value));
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
                        let state = &mut self.values[group];
                        let value = page.value(row, argument)?;
                        state.scalar_extremum(value.as_ref(), output, minimum, timezone, work.memory(), &self.state)?;
                    }
                }
            }
            A::Every | A::Any => {
                self.ensure(group_count)?;
                let every = aggregate.function == A::Every;
                for (row, group) in mapping.iter().enumerate() {
                    work.check_cancelled_at(row)?;
                    if !selected(row) { continue; }
                    let state = &mut self.values[group];
                    let value = page.value(row, argument)?;
                    match value.as_ref() {
                        Value::Null | Value::Undefined => (),
                        Value::Bool(value) => state.reduce_boolean(Some(*value), every)?,
                        _ => state.reduce_boolean(None, every)?,
                    }
                }
            }
            _ => unreachable!(),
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
            let state = &mut self.values[group];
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
                let state = &mut self.values[group];
                state.count = state.count.wrapping_add(1);
            }
        }
        Ok(())
    }
}

#[doc(hidden)]
pub fn square_column(
    page: Rows<'_>, argument: Option<usize>, input: &LogicalType,
    scope: &rtdb_budget::allocation::AllocationScope, work: &impl BatchWork,
) -> Result<Vec<Option<f64>>> {
    if !matches!(
        without_nullability(input),
        LogicalType::Scalar(ScalarType::I32 | ScalarType::I64 | ScalarType::U32 | ScalarType::U64 | ScalarType::F64)
    ) {
        return Err(rtdb_value::error::Anomaly::unsupported(
            "rtdb.query/variance-input",
            "Reference variance requires an IntVector, LongVector or DoubleVector",
        ));
    }
    scope.reserve(
        page.len().checked_mul(std::mem::size_of::<Option<f64>>())
            .ok_or_else(|| invalid("aggregate-size", "Variance square column capacity overflow"))?,
    )?;
    let mut squares = Vec::with_capacity(page.len());
    for row in 0..page.len() {
        work.check_cancelled()?;
        let cell = page.value(row, argument)?;
        let value = cell.as_ref();
        squares.push(if matches!(value, Value::Null | Value::Undefined) {
            None
        } else {
            let value = vector_double(value)?;
            Some(value * value)
        });
    }
    Ok(squares)
}
