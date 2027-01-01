//! Funded runtime parameter bindings (`BoundParameters`, `ParameterTypes`, `ArrowBinding`,
//! `OverlayValue`) and the passive [`ParameterValues`] lookup trait used by [`crate::ProgramRun`].

use std::sync::{Arc, OnceLock};

use arrow_schema::DataType;
use rtdb_budget::{
    allocation::AllocationScope,
    memory::{MemoryBudget, MemoryReservation},
};
use rtdb_columnar::{ArrowCell, FundedBatch};
use rtdb_plan::{
    ColumnId,
    parameters::{BoundParameters as PlanBoundParameters, ParameterIndex},
};
use rtdb_columnar::{Column, ColumnBatch, FundedArrowCell};
use crate::parameters_step::{
    self, ArrowInputAction, ListReservationAction, OverlayArrowAction, OverlayKnownAction,
};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{
    logical::LogicalType,
    value::Value,
}};

/// Passive parameter & correlated outer-column lookup passed into [`crate::ProgramRun`].
pub trait ParameterValues {
    fn parameter_value(&self, index: ParameterIndex) -> Result<Value>;

    fn parameter_type(&self, _index: ParameterIndex) -> Option<LogicalType> { None }

    fn parameter_arrow_cell(&self, _index: ParameterIndex) -> Option<(ArrowCell<'_>, &Arc<MemoryReservation>)> {
        None
    }

    fn correlated_value(&self, _depth: usize, _id: ColumnId) -> Result<Option<Value>> {
        Ok(None)
    }
}

/// Borrowed parameter input for query admission, control handling, and synchronous evaluation.
#[derive(Clone, Copy)]
pub enum Parameters<'a> {
    Values(&'a [Value]),
    Bound(&'a BoundParameters),
}

impl<'a> Parameters<'a> {
    pub fn width(self) -> usize {
        match self {
            Self::Values(values) => values.len(),
            Self::Bound(bound) => bound.width(),
        }
    }

    pub fn get(self, index: usize) -> Result<Option<&'a Value>> {
        match self {
            Self::Values(values) => Ok(values.get(index)),
            Self::Bound(bound) => bound.get(index),
        }
    }

    pub fn known(self, index: usize) -> Option<&'a Value> {
        match self {
            Self::Values(values) => values.get(index),
            Self::Bound(bound) => bound.known_value(index),
        }
    }

    pub fn arrow_cell(self, index: usize) -> Option<ArrowCell<'a>> {
        match self {
            Self::Values(_) => None,
            Self::Bound(bound) => bound.arrow_cell(index),
        }
    }

    pub fn arrow_backing(self, index: usize) -> Option<&'a Arc<MemoryReservation>> {
        match self {
            Self::Values(_) => None,
            Self::Bound(bound) => bound.arrow_backing(index),
        }
    }

    pub fn types(self) -> Option<&'a [LogicalType]> {
        match self {
            Self::Values(_) => None,
            Self::Bound(bound) => Some(bound.types()),
        }
    }
}

impl ParameterValues for Parameters<'_> {
    fn parameter_type(&self, index: ParameterIndex) -> Option<LogicalType> {
        match self {
            Self::Values(values) => values.parameter_type(index),
            Self::Bound(bound) => bound.parameter_type(index),
        }
    }

    fn parameter_value(&self, index: ParameterIndex) -> Result<Value> {
        match self {
            Self::Values(values) => <[Value] as ParameterValues>::parameter_value(values, index),
            Self::Bound(bound) => bound.parameter_value(index),
        }
    }

    fn parameter_arrow_cell(&self, index: ParameterIndex) -> Option<(ArrowCell<'_>, &Arc<MemoryReservation>)> {
        match self {
            Self::Values(_) => None,
            Self::Bound(bound) => bound.parameter_arrow_cell(index),
        }
    }
}

impl ParameterValues for PlanBoundParameters {
    fn parameter_type(&self, index: ParameterIndex) -> Option<LogicalType> {
        self.get(index).ok().map(Value::logical_type)
    }

    fn parameter_value(&self, index: ParameterIndex) -> Result<Value> {
        self.get(index).cloned()
    }
}

impl ParameterValues for BoundParameters {
    fn parameter_type(&self, index: ParameterIndex) -> Option<LogicalType> {
        self.types().get(index.as_usize()).cloned()
    }

    fn parameter_arrow_cell(&self, index: ParameterIndex) -> Option<(ArrowCell<'_>, &Arc<MemoryReservation>)> {
        let index = index.as_usize();
        Some((self.arrow_cell(index)?, self.arrow_backing(index)?))
    }

    fn parameter_value(&self, index: ParameterIndex) -> Result<Value> {
        self.get(index.as_usize())?
            .cloned()
            .ok_or_else(|| {
                Anomaly::from_code(rtdb_plan::errors::MISSING_PARAMETER, format!("Parameter ${} is not bound", index.as_usize() + 1))
            })
    }
}

impl ParameterValues for [Value] {
    fn parameter_type(&self, index: ParameterIndex) -> Option<LogicalType> {
        self.get(index.as_usize()).map(Value::logical_type)
    }

    fn parameter_value(&self, index: ParameterIndex) -> Result<Value> {
        self.get(index.as_usize())
            .cloned()
            .ok_or_else(|| {
                Anomaly::from_code(rtdb_plan::errors::MISSING_PARAMETER, format!("Parameter ${} is not bound", index.as_usize() + 1))
            })
    }
}

impl ParameterValues for &[Value] {
    fn parameter_type(&self, index: ParameterIndex) -> Option<LogicalType> {
        <[Value] as ParameterValues>::parameter_type(self, index)
    }

    fn parameter_value(&self, index: ParameterIndex) -> Result<Value> {
        <[Value] as ParameterValues>::parameter_value(self, index)
    }
}

pub struct BoundParameters {
    input: Input,
    types: Arc<ParameterTypes>,
}

pub struct ParameterTypes {
    types: Vec<LogicalType>,
    _reservation: Arc<MemoryReservation>,
}

impl ParameterTypes {
    pub fn new(types: Vec<LogicalType>, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let reservation = memory.reserve(type_bytes(&types)?)?;
        Ok(Arc::new(Self {
            types,
            _reservation: reservation,
        }))
    }

    pub fn from_scope(types: Vec<LogicalType>, scope: AllocationScope) -> Result<Arc<Self>> {
        let bytes = type_bytes(&types)?;
        let mut reservation = scope.into_reservation()?.ok_or_else(shared_reservation)?;
        owned(&mut reservation)?.settle_to(bytes)?;
        Ok(Arc::new(Self {
            types,
            _reservation: reservation,
        }))
    }
}

struct ChargedValues {
    values: Vec<Value>,
    _reservation: Arc<MemoryReservation>,
}

impl ChargedValues {
    fn new(values: Vec<Value>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let spare = parameters_step::spare_capacity_bytes(
            values.capacity(),
            values.len(),
            std::mem::size_of::<Value>(),
            256,
        )
        .ok_or_else(size_error)?;
        let bytes = values.iter().try_fold(spare, |bytes, value| {
            bytes
                .checked_add(value.retained_bytes()?)
                .ok_or_else(size_error)
        })?;
        let reservation = memory.reserve(bytes)?;
        Ok(Self {
            values,
            _reservation: reservation,
        })
    }

    #[cfg(test)]
    fn bytes(&self) -> usize {
        self._reservation.bytes()
    }
}

enum Input {
    Row(ChargedValues),
    Arrow(ArrowRow),
    Overlay {
        outer: Arc<BoundParameters>,
        values: Vec<(usize, OverlayValue)>,
        _reservation: Arc<MemoryReservation>,
    },
}

pub enum OverlayValue {
    Scalar(Value),
    Arrow(ArrowBinding),
}

pub struct ArrowBinding {
    batch: Arc<ColumnBatch>,
    column: usize,
    row: usize,
    memory: Arc<MemoryBudget>,
    scalar: LazyValue,
}

impl ArrowBinding {
    pub fn new(
        batch: Arc<ColumnBatch>,
        column: usize,
        row: usize,
        memory: Arc<MemoryBudget>,
    ) -> Option<Self> {
        batch.columns.get(column)?.expression_cell(row)?;
        Some(Self {
            batch,
            column,
            row,
            memory,
            scalar: LazyValue::default(),
        })
    }

    fn admit_list_field(cell: ArrowCell<'_>) -> bool {
        let child = match cell.field.data_type() {
            DataType::List(child) | DataType::FixedSizeList(child, _) => Some(child),
            _ => None,
        };
        parameters_step::list_cell_capture_admitted(
            child.is_some(),
            cell.field.metadata().is_empty(),
            child.is_some_and(|c| rtdb_columnar::captured_list_child(c)),
        )
    }

    fn admit_list_logical(field: &arrow_schema::Field, declared: &LogicalType) -> Option<LogicalType> {
        let parsed = rtdb_columnar::from_field(field).ok();
        let joined_eq = parsed.as_ref().is_some_and(|logical| declared.join(logical) == *declared);
        parameters_step::list_cell_logical_admitted(parsed.is_some(), joined_eq).then_some(parsed).flatten()
    }

    fn reserve_list_cell(
        field_size: usize,
        backing: &Arc<MemoryReservation>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Option<Arc<MemoryReservation>>> {
        let bytes = parameters_step::list_cell_reservation_bytes(field_size).ok_or_else(size_error)?;
        let reserved = memory.reserve_with_backing(bytes, std::iter::once(Arc::clone(backing)));
        let exhausted = reserved.as_ref().is_err_and(Anomaly::is_memory_exhausted);
        match (parameters_step::list_cell_reservation_action(reserved.is_ok(), exhausted), reserved) {
            (ListReservationAction::Keep, Ok(reservation)) => Ok(Some(reservation)),
            (ListReservationAction::SkipExhausted, _) => Ok(None),
            (_, Err(error)) => Err(error),
            (_, Ok(reservation)) => Ok(Some(reservation)),
        }
    }

    pub fn from_list_cell(
        cell: ArrowCell<'_>,
        backing: &Arc<MemoryReservation>,
        declared: &LogicalType,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Option<Self>> {
        if !Self::admit_list_field(cell) {
            return Ok(None);
        }
        let Some(reservation) = Self::reserve_list_cell(cell.field.size(), backing, memory)? else {
            return Ok(None);
        };
        let Some(logical) = Self::admit_list_logical(cell.field, declared) else {
            return Ok(None);
        };
        Ok(Some(Self::bind_list_cell(cell, logical, reservation, memory)))
    }

    fn bind_list_cell(
        cell: ArrowCell<'_>, logical: LogicalType, reservation: Arc<MemoryReservation>, memory: &Arc<MemoryBudget>,
    ) -> Self {
        let column = Column::Arrow {
            array: cell.array.slice(cell.row, 1),
            field: Arc::new(cell.field.clone()),
            logical: Some(logical),
        };
        let batch = Arc::new(ColumnBatch::sharing(vec![column], 1, reservation));
        Self {
            batch,
            column: 0,
            row: 0,
            memory: Arc::clone(memory),
            scalar: LazyValue::default(),
        }
    }

    /// The reached list cell and the reservation keeping its children funded.
    pub fn list_cell(&self) -> Option<(ArrowCell<'_>, &Arc<MemoryReservation>)> {
        Some((self.cell()?, self.batch.column_reservation(self.column)))
    }

    fn cell(&self) -> Option<ArrowCell<'_>> {
        self.batch.columns.get(self.column)?.expression_cell(self.row)
    }

    fn value(&self) -> Result<&Value> {
        let column = self.batch.columns.get(self.column).ok_or_else(|| {
            invalid(crate::errors::COLUMN_INDEX, "An Arrow binding lies past its batch")
        })?;
        self.scalar.read(
            &self.memory,
            || column.bound(self.row),
            || {
                let mut value = column.value(self.row)?;
                value.admit_expression_dates()?;
                Ok(value)
            },
        )
    }
}

impl OverlayValue {
    fn binding(&self) -> Option<&ArrowBinding> {
        match self {
            Self::Arrow(binding) => Some(binding),
            Self::Scalar(_) => None,
        }
    }

    fn known(&self) -> Option<&Value> {
        match self {
            Self::Scalar(value) => Some(value),
            Self::Arrow(binding) => binding.scalar.value.get().map(|value| &value.value),
        }
    }

    fn get(&self) -> Result<&Value> {
        match self {
            Self::Scalar(value) => Ok(value),
            Self::Arrow(binding) => binding.value(),
        }
    }

    fn retained_bytes(&self) -> Result<usize> {
        match self {
            Self::Scalar(value) => value.retained_bytes(),
            Self::Arrow(_) => Ok(0),
        }
    }
}

struct ArrowRow {
    batch: FundedBatch,
    row: usize,
    values: Box<[LazyValue]>,
    memory: Arc<MemoryBudget>,
    _reservation: Arc<MemoryReservation>,
}

#[derive(Default)]
struct LazyValue {
    lock: parking_lot::Mutex<()>,
    value: OnceLock<RetainedValue>,
}

struct RetainedValue {
    value: Value,
    _reservation: Arc<MemoryReservation>,
}

impl LazyValue {
    fn read(
        &self,
        memory: &Arc<MemoryBudget>,
        bound: impl FnOnce() -> Result<usize>,
        read: impl FnOnce() -> Result<Value>,
    ) -> Result<&Value> {
        if let Some(value) = self.value.get() {
            return Ok(&value.value);
        }
        let _lock = self.lock.lock();
        if let Some(value) = self.value.get() {
            return Ok(&value.value);
        }
        let mut reservation = memory.reserve(bound()?)?;
        let value = read()?;
        owned(&mut reservation)?
            .settle_to(value.retained_bytes()?)?;
        Ok(&self
            .value
            .get_or_init(|| RetainedValue {
                value,
                _reservation: reservation,
            })
            .value)
    }
}

impl ArrowRow {
    fn value(&self, index: usize) -> Result<Option<&Value>> {
        let Some(cell) = self.values.get(index) else {
            return Ok(None);
        };
        let field = self.batch.as_record_batch().schema_ref().field(index);
        let array = self.batch.as_record_batch().column(index).as_ref();
        cell.read(
            &self.memory,
            || rtdb_columnar::estimate_read_value_bytes(field, array, self.row),
            || rtdb_columnar::read_execution_value(field, array, self.row),
        )
        .map(Some)
    }
}

impl BoundParameters {
    pub fn width(&self) -> usize {
        self.types().len()
    }

    pub fn known_value(&self, index: usize) -> Option<&Value> {
        if !parameters_step::parameter_index_in_bounds(index, self.types().len()) {
            return None;
        }
        match &self.input {
            Input::Row(row) => row.values.get(index),
            Input::Arrow(row) => row.values.get(index)?.value.get().map(|value| &value.value),
            Input::Overlay { outer, values, .. } => Self::overlay_known(outer, values, index),
        }
    }

    pub fn arrow_cell(&self, index: usize) -> Option<ArrowCell<'_>> {
        if let Input::Overlay { outer, values, .. } = &self.input {
            return Self::overlay_arrow(outer, values, index, ArrowBinding::cell, Self::arrow_cell);
        }
        let (batch, row) = self.arrow_input(index)?;
        Some(ArrowCell {
            field: batch.as_record_batch().schema_ref().fields().get(index)?.as_ref(),
            array: batch.as_record_batch().column(index).as_ref(),
            row,
        })
    }

    pub fn arrow_backing(&self, index: usize) -> Option<&Arc<MemoryReservation>> {
        if let Some(cell) = self.captured_arrow_cell(index) {
            Some(cell.owner)
        } else {
            let (batch, _) = self.arrow_input(index)?;
            batch.columns().get(index)?.sole_adopted_reservation()
                .filter(|lease| lease.backing().is_empty())
        }
    }

    pub fn captured_arrow_cell(&self, index: usize) -> Option<FundedArrowCell<'_>> {
        if !parameters_step::parameter_index_in_bounds(index, self.types().len()) {
            return None;
        }
        let Input::Overlay { outer, values, .. } = &self.input else {
            return None;
        };
        Self::overlay_arrow(outer, values, index, Self::funded_cell, Self::captured_arrow_cell)
    }

    fn funded_cell(binding: &ArrowBinding) -> Option<FundedArrowCell<'_>> {
        binding.batch.columns.get(binding.column)?
            .funded_arrow_cell(binding.row, binding.batch.column_reservation(binding.column))?
    }

    fn overlay_arrow<'a, T>(
        outer: &'a Self, values: &'a [(usize, OverlayValue)], index: usize,
        read: impl FnOnce(&'a ArrowBinding) -> Option<T>,
        fallback: impl FnOnce(&'a Self, usize) -> Option<T>,
    ) -> Option<T> {
        let found = Self::overlay_value(values, index);
        let binding = found.and_then(OverlayValue::binding);
        match parameters_step::overlay_arrow_action(found.is_some(), binding.is_some()) {
            OverlayArrowAction::UseBinding => binding.and_then(read),
            OverlayArrowAction::ShadowedScalar => None,
            OverlayArrowAction::FallbackOuter => fallback(outer, index),
        }
    }

    fn overlay_value(values: &[(usize, OverlayValue)], index: usize) -> Option<&OverlayValue> {
        let mut end = values.len();
        while let Some(position) = parameters_step::previous_overlay(end) {
            let (slot, value) = values.get(position)?;
            if *slot == index { return Some(value); }
            end = position;
        }
        None
    }

    fn overlay_get<'a>(outer: &'a Self, values: &'a [(usize, OverlayValue)], index: usize) -> Result<Option<&'a Value>> {
        match Self::overlay_value(values, index) {
            Some(value) => value.get().map(Some),
            None => Ok(Some(outer.get(index)?.unwrap_or(&Value::Null))),
        }
    }

    fn overlay_known<'a>(outer: &'a Self, values: &'a [(usize, OverlayValue)], index: usize) -> Option<&'a Value> {
        let found = Self::overlay_value(values, index);
        match parameters_step::overlay_known_action(found.is_some(), index, outer.types().len()) {
            OverlayKnownAction::UseOverlay => found.and_then(OverlayValue::known),
            OverlayKnownAction::FallbackOuter => outer.known_value(index),
            OverlayKnownAction::NullFallback => Some(&Value::Null),
        }
    }

    fn input_action(&self, index: usize) -> ArrowInputAction {
        let (is_arrow, is_overlay, shadowed) = match &self.input {
            Input::Row(_) => (false, false, false),
            Input::Arrow(_) => (true, false, false),
            Input::Overlay { values, .. } => (false, true, Self::overlay_value(values, index).is_some()),
        };
        parameters_step::arrow_input_action(index, self.types().len(), is_arrow, is_overlay, shadowed)
    }

    pub fn arrow_input(&self, index: usize) -> Option<(&FundedBatch, usize)> {
        match (self.input_action(index), &self.input) {
            (ArrowInputAction::ReturnArrow, Input::Arrow(row)) => Some((&row.batch, row.row)),
            (ArrowInputAction::FallbackOuter, Input::Overlay { outer, .. }) => outer.arrow_input(index),
            _ => None,
        }
    }

    pub fn row_values(&self) -> Option<&[Value]> {
        match &self.input {
            Input::Row(row) => Some(&row.values),
            _ => None,
        }
    }

    /// Infers logical types from values and binds a funded parameter row.
    pub fn infer(values: Vec<Value>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let values = ChargedValues::new(values, memory)?;
        let bound = values.values.iter().try_fold(4096usize, |bytes, value| {
            parameters_step::infer_bound_step(bytes, value.retained_bytes()?)
                .ok_or_else(size_error)
        })?;
        let temporary = memory.reserve(bound)?;
        let types = ParameterTypes::new(
            values.values.iter().map(Value::logical_type).collect(),
            memory,
        )?;
        drop(temporary);
        Ok(Self {
            input: Input::Row(values),
            types,
        })
    }

    pub fn from_plan(plan: PlanBoundParameters, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::infer(plan.values().to_vec(), memory)
    }

    pub fn new(
        values: Vec<Value>,
        types: Vec<LogicalType>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        if !parameters_step::parameter_width_matches(values.len(), types.len()) {
            return Err(invalid(
                crate::errors::PARAMETER_WIDTH,
                "Parameter values and declared types have different widths",
            ));
        }
        let values = ChargedValues::new(values, memory)?;
        let types = ParameterTypes::new(types, memory)?;
        Ok(Self {
            input: Input::Row(values),
            types,
        })
    }

    pub fn from_arrow(
        batch: FundedBatch,
        row: usize,
        types: Vec<LogicalType>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        if !parameters_step::arrow_position_valid(
            batch.as_record_batch().num_columns(),
            batch.as_record_batch().num_rows(),
            types.len(),
            row,
        ) {
            return Err(invalid(
                crate::errors::PARAMETER_WIDTH,
                "The Arrow parameter position and declared types must match the batch",
            ));
        }
        let slots = types
            .len()
            .checked_mul(std::mem::size_of::<LazyValue>())
            .ok_or_else(size_error)?;
        let mut type_reservation = memory.reserve(
            type_bytes(&types)?
                .checked_add(slots)
                .ok_or_else(size_error)?,
        )?;
        let reservation = owned(&mut type_reservation)?.split_off(slots)?;
        let values = (0..types.len()).map(|_| LazyValue::default()).collect();
        let types = Arc::new(ParameterTypes {
            types,
            _reservation: type_reservation,
        });
        let input = Input::Arrow(ArrowRow {
            batch,
            row,
            values,
            memory: Arc::clone(memory),
            _reservation: reservation,
        });
        Ok(Self { input, types })
    }

    pub fn overlay(
        self: &Arc<Self>,
        values: Vec<(usize, Value)>,
        types: Vec<LogicalType>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let values = values
            .into_iter()
            .map(|(slot, value)| (slot, OverlayValue::Scalar(value)))
            .collect();
        let type_bytes = type_bytes(&types)?;
        let bytes = overlay_bytes(&values, type_bytes)?;
        let split = parameters_step::overlay_split_bytes(bytes, type_bytes).ok_or_else(size_error)?;
        let mut type_reservation = memory.reserve(bytes)?;
        let reservation = owned(&mut type_reservation)?.split_off(split)?;
        let types = Arc::new(ParameterTypes {
            types,
            _reservation: type_reservation,
        });
        Ok(self.with_overlay(values, types, reservation))
    }

    pub fn overlay_sources(
        self: &Arc<Self>,
        values: Vec<(usize, OverlayValue)>,
        types: Arc<ParameterTypes>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let reservation = memory.reserve(overlay_bytes(&values, 256)?)?;
        Ok(self.with_overlay(values, types, reservation))
    }

    fn with_overlay(
        self: &Arc<Self>,
        values: Vec<(usize, OverlayValue)>,
        types: Arc<ParameterTypes>,
        reservation: Arc<MemoryReservation>,
    ) -> Self {
        let input = Input::Overlay {
            outer: Arc::clone(self),
            values,
            _reservation: reservation,
        };
        Self { input, types }
    }

    pub fn get(&self, index: usize) -> Result<Option<&Value>> {
        if !parameters_step::parameter_index_in_bounds(index, self.types().len()) {
            return Ok(None);
        }
        match &self.input {
            Input::Row(row) => Ok(row.values.get(index)),
            Input::Arrow(row) => row.value(index),
            Input::Overlay { outer, values, .. } => Self::overlay_get(outer, values, index),
        }
    }

    pub fn use_execution_budget(&mut self, memory: &Arc<MemoryBudget>) {
        if let Input::Arrow(row) = &mut self.input {
            row.memory = Arc::clone(memory);
        }
    }

    pub fn types(&self) -> &[LogicalType] {
        &self.types.types
    }

    pub fn as_parameters(&self) -> Parameters<'_> {
        match self.row_values() {
            Some(values) => Parameters::Values(values),
            None => Parameters::Bound(self),
        }
    }
}

fn type_bytes(types: &Vec<LogicalType>) -> Result<usize> {
    let initial = parameters_step::spare_capacity_bytes(
        types.capacity(),
        types.len(),
        std::mem::size_of::<LogicalType>(),
        256,
    )
    .ok_or_else(size_error)?;
    types.iter().try_fold(initial, |bytes, ty| {
        bytes.checked_add(ty.retained_bytes()?).ok_or_else(size_error)
    })
}

fn overlay_bytes(values: &Vec<(usize, OverlayValue)>, fixed: usize) -> Result<usize> {
    let slots = values
        .capacity()
        .checked_mul(std::mem::size_of::<(usize, OverlayValue)>())
        .ok_or_else(size_error)?;
    values.iter().try_fold(
        slots.checked_add(fixed).ok_or_else(size_error)?,
        |bytes, (_, value)| {
            bytes
                .checked_add(value.retained_bytes()?)
                .ok_or_else(size_error)
        },
    )
}

fn invalid(code: rtdb_value::error::Code, message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(code, message.to_string())
}

/// The one lease of a reservation that nothing else holds yet.
fn owned(reservation: &mut Arc<MemoryReservation>) -> Result<&mut MemoryReservation> {
    Arc::get_mut(reservation).ok_or_else(shared_reservation)
}

fn shared_reservation() -> Anomaly {
    invalid(rtdb_columnar::errors::SHARED_ALLOCATION_RESERVATION, "Parameters do not own their reservation")
}

fn size_error() -> Anomaly {
    invalid(crate::errors::PARAMETER_SIZE, "Parameter metadata exceeds addressable memory")
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_storage_encoding::logical::ScalarType;

    #[test]
    fn correlated_arrow_parameter_keeps_its_vector_until_a_row_api_requests_it() {
        use arrow_array::{FixedSizeListArray, Float32Array, RecordBatch};
        use arrow_schema::{Field, Schema};

        let memory = MemoryBudget::new(1 << 20);
        let item = Arc::new(Field::new("$data$", DataType::Float32, false));
        let shape = DataType::FixedSizeList(item.clone(), 2);
        let list = FixedSizeListArray::try_new(
            item,
            2,
            Arc::new(Float32Array::from(vec![0.25, -0.5, 1.0, 2.0])),
            None,
        )
        .unwrap();
        let field = Field::new("emb", shape, false);
        let ty = rtdb_columnar::from_field(&field).unwrap();
        let record =
            RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![Arc::new(list)]).unwrap();
        let source = Arc::new(
            ColumnBatch::from_funded(FundedBatch::admit_raw(record, &memory).unwrap(), &memory).unwrap(),
        );
        let base = Arc::new(BoundParameters::new(vec![], vec![], &memory).unwrap());
        let binding = ArrowBinding::new(source, 0, 1, memory.clone()).unwrap();
        let types = ParameterTypes::new(vec![ty], &memory).unwrap();
        let bound = base
            .overlay_sources(vec![(0, OverlayValue::Arrow(binding))], types, &memory)
            .unwrap();

        let cell = bound.arrow_cell(0).unwrap();
        assert_eq!(cell.row, 1);
        assert!(bound.known_value(0).is_none());
        assert_eq!(
            bound.get(0).unwrap(),
            Some(&Value::FixedSizeList(
                rtdb_storage_encoding::list_value::ListValue::from_f32(Float32Array::from(vec![1.0, 2.0]))
            ))
        );
    }

    #[test]
    fn overlay_reads_the_last_binding_and_preserves_unbound_outer_slots() {
        let memory = MemoryBudget::new(1 << 20);
        let ty = LogicalType::Scalar(ScalarType::I64).maybe();
        let base = Arc::new(BoundParameters::new(vec![Value::I64(1)], vec![ty.clone()], &memory).unwrap());
        let bound = base.overlay(
            vec![(1, Value::I64(2)), (1, Value::I64(3))],
            vec![ty; 3],
            &memory,
        ).unwrap();

        for (index, expected) in [(0, Value::I64(1)), (1, Value::I64(3)), (2, Value::Null)] {
            assert_eq!(bound.known_value(index), Some(&expected));
            assert_eq!(bound.get(index).unwrap(), Some(&expected));
            assert!(bound.arrow_cell(index).is_none());
            assert!(bound.captured_arrow_cell(index).is_none());
        }
        assert_eq!(bound.get(3).unwrap(), None);
    }

    #[test]
    fn parameter_schema_and_cells_share_one_retained_owner() {
        let memory = MemoryBudget::new(1 << 20);
        let parameters = Arc::new(
            BoundParameters::new(
                vec![Value::I64(1)],
                vec![LogicalType::Scalar(ScalarType::I64).maybe()],
                &memory,
            )
            .unwrap(),
        );
        let retained = Arc::clone(&parameters);
        drop(parameters);
        assert_eq!(retained.get(0).unwrap(), Some(&Value::I64(1)));
        assert_eq!(
            retained.types(),
            [LogicalType::Scalar(ScalarType::I64).maybe()]
        );
        let Input::Row(row) = &retained.input else {
            panic!("Expected row parameters");
        };
        assert_eq!(
            memory.used_bytes(),
            row.bytes() + retained.types._reservation.bytes()
        );
        drop(retained);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn failed_metadata_admission_releases_the_adopted_values() {
        let memory = MemoryBudget::new(1024);
        assert!(BoundParameters::infer(vec![Value::Utf8("value".into())], &memory).is_err());
        assert_eq!(memory.used_bytes(), 0);
        assert!(BoundParameters::new(vec![Value::Null], vec![], &memory).is_err());
        assert_eq!(memory.used_bytes(), 0);
    }
}
