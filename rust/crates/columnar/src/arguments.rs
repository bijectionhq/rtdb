//! Arrow query-argument admission (`ArgumentBatch::admit`), shared by every frontend.
//!
//! Charges schema and batch retention before use.

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use {rtdb_value::error::{Anomaly, Code, IncorrectKind, Kind, LimitKind, Result}, rtdb_storage_encoding::{
    logical::LogicalType,
    value::Value,
}};

use crate::{FundedBatch, arguments_step::{self, RowCharge}, batch_step::{ArgumentAdmission, admit_arguments}, from_field};

const INVALID_ARGUMENTS: Code = Code::new(
    "rtdb.columnar/invalid-arguments",
    Kind::Incorrect(IncorrectKind::Invalid),
);

pub const ARGUMENT_ROWS: Code = Code::new(
    "rtdb.columnar/argument-rows",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RowCount)),
);

const ARGUMENT_COLUMNS: Code = Code::new(
    "rtdb.columnar/argument-columns",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::BatchSize)),
);

/// Admission bounds enforced by [`ArgumentBatch::admit`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ArgumentLimits {
    pub max_columns: usize,
    pub max_rows: usize,
}

impl ArgumentLimits {
    /// Limits for single-row SQL query parameters.
    pub const fn single_row() -> Self {
        let (max_rows, max_columns) = arguments_step::single_row_limits();
        Self { max_columns, max_rows }
    }
}

impl Default for ArgumentLimits {
    fn default() -> Self {
        Self::single_row()
    }
}

/// An admitted Arrow parameter batch with its charged logical parameter types.
pub struct ArgumentBatch {
    batch: FundedBatch,
    types: ParameterTypes,
}

impl ArgumentBatch {
    /// Admits a raw Arrow `RecordBatch`, enforcing `limits`, charging both batch buffers and
    /// logical parameter types against `budget`, and validating every column.
    pub fn admit(
        batch: RecordBatch,
        budget: &Arc<MemoryBudget>,
        limits: ArgumentLimits,
    ) -> Result<Self> {
        check_limits(&batch, limits)?;
        let funded = FundedBatch::admit_raw(batch, budget)?;
        Self::from_funded(funded, budget, limits)
    }

    /// Admits an already-charged [`FundedBatch`] as query arguments.
    pub fn from_funded(
        batch: FundedBatch,
        budget: &Arc<MemoryBudget>,
        limits: ArgumentLimits,
    ) -> Result<Self> {
        check_limits(batch.as_record_batch(), limits)?;
        let types = ParameterTypes::from_batch(batch.as_record_batch(), budget)?;
        Ok(Self { batch, types })
    }

    pub fn batch(&self) -> &FundedBatch {
        &self.batch
    }

    pub fn types(&self) -> &[LogicalType] {
        self.types.as_slice()
    }

    pub fn parameter_types(&self) -> &ParameterTypes {
        &self.types
    }

    pub fn into_parts(self) -> (FundedBatch, ParameterTypes) {
        (self.batch, self.types)
    }

    pub fn validate_columns(&self, budget: &Arc<MemoryBudget>) -> Result<()> {
        validate_argument_columns(self.batch.as_record_batch(), self.types.as_slice(), budget)
    }

    pub fn first_row(&self, budget: &Arc<MemoryBudget>) -> Result<(Vec<Value>, Arc<MemoryReservation>)> {
        first_query_row(self.batch.as_record_batch(), self.types.as_slice(), budget)
    }
}

/// Refuses the arguments of a statement that runs once unless they are one row: a second row would be lost in silence.
pub fn require_one_row(rows: usize) -> Result<()> {
    check_shape(rows, 0, ArgumentLimits::single_row())
}

fn check_shape(rows: usize, columns: usize, limits: ArgumentLimits) -> Result<()> {
    let ArgumentLimits { max_rows, max_columns } = limits;
    match admit_arguments(rows, columns, max_rows, max_columns) {
        ArgumentAdmission::Empty => Err(Anomaly::from_code(
            INVALID_ARGUMENTS,
            "Query parameter batch has no rows",
        )),
        ArgumentAdmission::TooTall => Err(Anomaly::from_code(
            ARGUMENT_ROWS,
            format!("Query parameter batch has {rows} rows, exceeding limit {max_rows}"),
        )),
        ArgumentAdmission::TooWide => Err(Anomaly::from_code(
            ARGUMENT_COLUMNS,
            format!("Query parameter batch has {columns} columns, exceeding limit {max_columns}"),
        )),
        ArgumentAdmission::Admit => Ok(()),
    }
}

fn check_limits(batch: &RecordBatch, limits: ArgumentLimits) -> Result<()> {
    check_shape(batch.num_rows(), batch.num_columns(), limits)
}

fn allocation_size_overflow() -> Anomaly {
    Anomaly::from_code(rtdb_budget::errors::ALLOCATION_SIZE, "Expression allocation exceeds addressable memory")
}

pub fn schema_bound(schema: &Schema) -> Result<usize> {
    let metadata = schema.metadata().iter().try_fold(8192usize, |size, (key, value)| {
        arguments_step::with_entry(size, key.len(), value.len()).ok_or_else(allocation_size_overflow)
    })?;
    schema.fields().iter().try_fold(metadata, |size, field| {
        arguments_step::with_field(size, field.size()).ok_or_else(allocation_size_overflow)
    })
}

fn logical_parameter_types(schema: &Schema) -> Result<Vec<LogicalType>> {
    schema.fields().iter().map(|field| from_field(field)).collect()
}

pub struct ParameterTypes {
    types: Vec<LogicalType>,
    reservation: Arc<MemoryReservation>,
}

impl ParameterTypes {
    pub fn from_batch(batch: &RecordBatch, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let schema = batch.schema_ref();
        let reservation = memory.reserve(schema_bound(schema)?)?;
        Ok(Self {
            types: logical_parameter_types(schema)?,
            reservation,
        })
    }

    pub fn compact(&mut self) -> Result<()> {
        let spare = arguments_step::spare_places(self.types.capacity(), self.types.len());
        let retained = self.types.iter().try_fold(
            arguments_step::list_bytes(spare, std::mem::size_of::<LogicalType>()).ok_or_else(allocation_size_overflow)?,
            |bytes, ty| arguments_step::plus(bytes, ty.retained_bytes()?).ok_or_else(allocation_size_overflow),
        )?;
        let grant = crate::memory::sole_charge(&mut self.reservation)?;
        grant.settle_to(retained)
    }

    pub fn as_slice(&self) -> &[LogicalType] {
        &self.types
    }
}

pub fn validate_argument_columns(
    record: &RecordBatch,
    types: &[LogicalType],
    memory: &Arc<MemoryBudget>,
) -> Result<()> {
    for ((field, array), logical) in record
        .schema_ref()
        .fields()
        .iter()
        .zip(record.columns())
        .zip(types)
    {
        crate::validate_readable_column(field, array.as_ref(), logical, memory)?;
    }
    crate::validate_client_columns(record.schema_ref().fields(), record.columns())
}

pub fn reserve_first_query_row(
    batch: &RecordBatch,
    width: usize,
    memory: &Arc<MemoryBudget>,
) -> Result<Arc<MemoryReservation>> {
    let slots = match arguments_step::first_row_charge(batch.num_rows(), width, std::mem::size_of::<Value>()) {
        RowCharge::Empty => return Err(Anomaly::from_code(INVALID_ARGUMENTS, "Query parameter batch has no rows")),
        RowCharge::Overflow => return Err(allocation_size_overflow()),
        RowCharge::Slots(bytes) => bytes,
    };
    let bound = batch.schema_ref().fields().iter().zip(batch.columns()).try_fold(
        slots,
        |bytes, (field, array)| {
            arguments_step::plus(bytes, crate::estimate_read_value_bytes(field, array.as_ref(), 0)?)
                .ok_or_else(allocation_size_overflow)
        },
    )?;
    memory.reserve(bound)
}

pub fn first_query_row(
    batch: &RecordBatch,
    types: &[LogicalType],
    memory: &Arc<MemoryBudget>,
) -> Result<(Vec<Value>, Arc<MemoryReservation>)> {
    let mut charge = reserve_first_query_row(batch, types.len(), memory)?;
    let mut row = Vec::with_capacity(types.len());
    for ((field, array), ty) in batch
        .schema_ref()
        .fields()
        .iter()
        .zip(batch.columns())
        .zip(types)
    {
        row.push(crate::read_value_as(ty, field, array.as_ref(), 0)?);
    }
    row.iter_mut().try_for_each(Value::admit_object_dates)?;
    let held = row.iter().try_fold(0, |bytes, value| {
        arguments_step::plus(bytes, value.retained_bytes()?).ok_or_else(allocation_size_overflow)
    })?;
    crate::memory::sole_charge(&mut charge)?.cover(held)?;
    Ok((row, charge))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, Int64Array};

    #[test]
    fn argument_refusals_prioritize_rows_and_accept_exact_limits() {
        assert!(matches!(admit_arguments(0, 1, 0, 0), ArgumentAdmission::Empty));
        assert!(matches!(admit_arguments(1, 1, 0, 0), ArgumentAdmission::TooTall));
        assert!(matches!(admit_arguments(1, 1, 1, 0), ArgumentAdmission::TooWide));
        assert!(matches!(admit_arguments(1, 0, 1, 0), ArgumentAdmission::Admit));
        assert!(matches!(admit_arguments(usize::MAX, usize::MAX, usize::MAX, usize::MAX), ArgumentAdmission::Admit));
    }

    #[test]
    fn argument_read_keeps_column_order_and_only_the_first_row() {
        let memory = MemoryBudget::new(1 << 20);
        let batch = RecordBatch::try_from_iter([
            ("b", Arc::new(Int64Array::from(vec![7, 8])) as ArrayRef),
            ("a", Arc::new(Int64Array::from(vec![2, 3])) as ArrayRef),
        ]).unwrap();
        let arguments = ArgumentBatch::admit(batch, &memory, ArgumentLimits { max_rows: 2, max_columns: 2 }).unwrap();
        arguments.validate_columns(&memory).unwrap();
        let (row, charge) = arguments.first_row(&memory).unwrap();
        assert_eq!(row, vec![Value::I64(7), Value::I64(2)]);
        drop(arguments);
        assert!(memory.used_bytes() > 0);
        drop((row, charge));
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn argument_batch_admit_enforces_limits_and_charges_budget() {
        let memory = MemoryBudget::new(1 << 20);
        let one = RecordBatch::try_from_iter([("p", Arc::new(Int64Array::from(vec![7])) as ArrayRef)]).unwrap();
        let admitted = ArgumentBatch::admit(one, &memory, ArgumentLimits::single_row()).unwrap();
        assert_eq!(admitted.types().len(), 1);
        assert!(memory.used_bytes() > 0);
        let (row, _charge) = admitted.first_row(&memory).unwrap();
        assert_eq!(row, vec![Value::I64(7)]);
        drop(_charge);
        drop(admitted);
        assert_eq!(memory.used_bytes(), 0);

        let two = RecordBatch::try_from_iter([("p", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef)]).unwrap();
        let err = ArgumentBatch::admit(two, &memory, ArgumentLimits::single_row()).err().unwrap();
        assert_eq!(err.limit(), Some(LimitKind::RowCount));
        assert_eq!(memory.used_bytes(), 0);

        let wide = RecordBatch::try_from_iter([
            ("a", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
            ("b", Arc::new(Int64Array::from(vec![2])) as ArrayRef),
        ]).unwrap();
        let err = ArgumentBatch::admit(
            wide,
            &memory,
            ArgumentLimits { max_columns: 1, max_rows: 1 },
        ).err().unwrap();
        assert_eq!(err.limit(), Some(LimitKind::BatchSize));
        assert_eq!(memory.used_bytes(), 0);
    }
}
