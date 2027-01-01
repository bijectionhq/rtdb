use std::sync::Arc;

use arrow_array::{Array, ArrayRef, FixedSizeBinaryArray, Int16Array, Int32Array, Int64Array, RunArray, builder::FixedSizeBinaryBuilder, make_array, types::{Int16Type, Int32Type, Int64Type}};
use arrow_schema::DataType;
use rtdb_storage_encoding::id::{Iid, IidReader};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::logical::{LogicalType, RunEndWidth, ScalarType}};

use crate::{RunEnds, run_ends::{run_end16, run_end32, run_end64}};

pub enum IidView<'a> {
    Plain(&'a FixedSizeBinaryArray),
    Run16(&'a RunArray<Int16Type>),
    Run32(&'a RunArray<Int32Type>),
    Run64(&'a RunArray<Int64Type>),
}

impl<'a> IidView<'a> {
    /// Accepts non-null fixed-size binary(16) values in plain or signed run-end layouts.
    pub fn new(array: &'a dyn Array) -> Result<Self> {
        match array.data_type() {
            DataType::FixedSizeBinary(width) if crate::read_rules::iid_width(*width) => {
                let values = downcast::<FixedSizeBinaryArray>(array)?;
                validate_values(values)?;
                Ok(Self::Plain(values))
            }
            DataType::RunEndEncoded(ends, _) => Self::run_view(array, ends.data_type()),
            _ => Err(Anomaly::from_code(crate::errors::IID_LAYOUT, "IID values must use fixed-size binary(16)")),
        }
    }

    fn run_view(array: &'a dyn Array, ends: &DataType) -> Result<Self> {
        match ends {
            DataType::Int16 => {
                let runs = downcast::<RunArray<Int16Type>>(array)?;
                validate_values(downcast::<FixedSizeBinaryArray>(runs.values().as_ref())?)?;
                Ok(Self::Run16(runs))
            }
            DataType::Int32 => {
                let runs = downcast::<RunArray<Int32Type>>(array)?;
                validate_values(downcast::<FixedSizeBinaryArray>(runs.values().as_ref())?)?;
                Ok(Self::Run32(runs))
            }
            DataType::Int64 => {
                let runs = downcast::<RunArray<Int64Type>>(array)?;
                validate_values(downcast::<FixedSizeBinaryArray>(runs.values().as_ref())?)?;
                Ok(Self::Run64(runs))
            }
            _ => Err(Anomaly::from_code(crate::errors::IID_RUN_WIDTH, "IID run ends must be i16, i32, or i64")),
        }
    }

    pub fn len(&self) -> usize {
        match self { Self::Plain(a) => a.len(), Self::Run16(a) => a.len(), Self::Run32(a) => a.len(), Self::Run64(a) => a.len() }
    }

    pub fn is_empty(&self) -> bool { self.len() == 0 }

    /// One key per logical row, where the column is plain. Respect Arrow slices.
    pub fn plain_keys(&self) -> Option<&'a [[u8; 16]]> {
        let Self::Plain(values) = *self else { return None };
        let start = values.offset().checked_mul(16)?;
        let end = start.checked_add(values.len().checked_mul(16)?)?;
        let (keys, tail) = values.value_data().get(start..end)?.as_chunks::<16>();
        tail.is_empty().then_some(keys)
    }

    pub fn get(&self, index: usize) -> Result<Iid> {
        if crate::values_step::row_out_of_bounds(index, self.len()) {
            return Err(Anomaly::from_code(crate::errors::IID_INDEX, "IID row index exceeds array length"));
        }
        let bytes = self.value_bytes(index)?;
        let mut iid = [0; 16];
        iid.copy_from_slice(bytes);
        Ok(Iid(iid))
    }

    fn value_bytes(&self, index: usize) -> Result<&[u8]> {
        Ok(match self {
            Self::Plain(a) => a.value(index),
            Self::Run16(a) => downcast::<FixedSizeBinaryArray>(a.values().as_ref())?.value(a.get_physical_index(index)),
            Self::Run32(a) => downcast::<FixedSizeBinaryArray>(a.values().as_ref())?.value(a.get_physical_index(index)),
            Self::Run64(a) => downcast::<FixedSizeBinaryArray>(a.values().as_ref())?.value(a.get_physical_index(index)),
        })
    }
}

impl IidReader for IidView<'_> {
    fn iid(&self, row: u32) -> Result<Iid> { self.get(row as usize) }
}

fn downcast<T: 'static>(array: &dyn Array) -> Result<&T> {
    array.as_any().downcast_ref::<T>().ok_or_else(|| Anomaly::from_code(crate::errors::ARROW_ARRAY_TYPE, "Arrow array implementation disagrees with its declared type"))
}

fn validate_values(values: &FixedSizeBinaryArray) -> Result<()> {
    if !crate::read_rules::iid_values(values.value_length(), values.null_count()) {
        Err(Anomaly::from_code(crate::errors::IID_VALUES, "Every IID must be exactly sixteen non-null bytes"))
    } else { Ok(()) }
}

pub fn iid_data_type(encoding: Option<RunEndWidth>) -> Result<DataType> {
    let Some(width) = encoding else { return Ok(DataType::FixedSizeBinary(16)); };
    let value = Box::new(LogicalType::Scalar(ScalarType::FixedSizeBinary(16)));
    let field = crate::to_field("_iid", &LogicalType::RunEndEncoded { width, value })?;
    Ok(field.data_type().clone())
}

/// Encodes consecutive equal IIDs as runs when a width is supplied.
/// Logical length must fit the selected signed run-end width.
pub fn build_iids(iids: &[Iid], encoding: Option<RunEndWidth>) -> Result<ArrayRef> {
    let mut builder = FixedSizeBinaryBuilder::with_capacity(iids.len(), 16);
    let Some(width) = encoding else {
        for iid in iids { builder.append_value(iid.0).map_err(super::arrow_error)?; }
        return Ok(Arc::new(builder.finish()));
    };
    build_runs(iids, width, builder)
}

fn build_runs(iids: &[Iid], width: RunEndWidth, mut builder: FixedSizeBinaryBuilder) -> Result<ArrayRef> {
    let mut runs = RunEnds::new();
    let mut previous = None;
    for iid in iids {
        if runs.row(previous == Some(iid)) {
            builder.append_value(iid.0).map_err(super::arrow_error)?;
        }
        previous = Some(iid);
    }
    pack_runs(width, runs.ends(), builder.finish())
}

fn pack_runs(width: RunEndWidth, ends: Vec<usize>, values: FixedSizeBinaryArray) -> Result<ArrayRef> {
    let runs: ArrayRef = match width {
        RunEndWidth::I16 => {
            let ends = ends.into_iter().map(run_end16).collect::<Option<Vec<_>>>().ok_or_else(run_overflow)?;
            Arc::new(RunArray::<Int16Type>::try_new(&Int16Array::from(ends), &values).map_err(super::arrow_error)?)
        }
        RunEndWidth::I32 => {
            let ends = ends.into_iter().map(run_end32).collect::<Option<Vec<_>>>().ok_or_else(run_overflow)?;
            Arc::new(RunArray::<Int32Type>::try_new(&Int32Array::from(ends), &values).map_err(super::arrow_error)?)
        }
        RunEndWidth::I64 => {
            let ends = ends.into_iter().map(run_end64).collect::<Option<Vec<_>>>().ok_or_else(run_overflow)?;
            Arc::new(RunArray::<Int64Type>::try_new(&Int64Array::from(ends), &values).map_err(super::arrow_error)?)
        }
    };
    let data = runs.to_data().into_builder().data_type(iid_data_type(Some(width))?).build().map_err(super::arrow_error)?;
    Ok(make_array(data))
}

fn run_overflow() -> Anomaly { Anomaly::from_code(crate::errors::RUN_END_OVERFLOW, "IID array exceeds its run-end width") }
