use std::{collections::VecDeque, mem::size_of, sync::{Arc, Mutex}};

use arrow_array::{
    Array, ArrayRef, cast::AsArray,
    types::{ArrowPrimitiveType, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type, UInt32Type, UInt64Type},
};
use arrow_buffer::{Buffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Schema};
use rtdb_columnar::{ArrowCell, FundedBatch};
use rtdb_budget::allocation::{checked_add as add, checked_mul as mul};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::arguments::{
    ArgumentBatch, ArgumentLimits, ParameterTypes, first_query_row, reserve_first_query_row,
    schema_bound, validate_argument_columns,
};
use rtdb_query::{QueryContext, QueryCursor};
use {rtdb_value::{error::{Anomaly, Result}, logical::LogicalType, value::Value}, rtdb_keys::claims::ClaimFootprint};

use crate::{PreparedSql, ResultCursor, SharedPlans, StatementOptions, StatementRead};

fn incorrect(message: &str) -> Anomaly {
    Anomaly::incorrect("rtdb/invalid-request", message)
}

#[derive(Default)]
pub struct ReadPlanCache(Mutex<VecDeque<(uuid::Uuid, PreparedSql)>>);

impl ReadPlanCache {
    pub fn prepare(
        &self,
        scope: uuid::Uuid,
        sql: &str,
        context: &StatementRead,
        types: &[LogicalType],
        plans: Option<&Arc<SharedPlans>>,
    ) -> Result<PreparedSql> {
        {
            let mut cached = self.0.lock().expect("plan cache lock");
            if let Some(index) = cached.iter().position(|(name, plan)| {
                *name == scope && plan.source() == sql && plan.parameter_types() == types
            }) {
                let entry = cached.remove(index).expect("matching prepared statement");
                let plan = entry.1.clone().with_plan_cache(plans);
                cached.push_back(entry);
                return Ok(plan);
            }
        }
        let prepared = prepare_read(sql, context, types, plans)?;
        let mut cached = self.0.lock().expect("plan cache lock");
        if cached.len() == 32 {
            cached.pop_front();
        }
        cached.push_back((scope, prepared.clone()));
        Ok(prepared)
    }
}

pub fn prepare_read(sql: &str, context: &StatementRead, types: &[LogicalType], plans: Option<&Arc<SharedPlans>>) -> Result<PreparedSql> {
    let prepared = context.prepare(StatementOptions::with_parameter_types(types), sql, plans)?;
    if prepared.is_dml() || prepared.selects_read_settings() {
        return Err(incorrect(
            "Query requires read-only SQL and uses Source for its read settings",
        ));
    }
    Ok(prepared)
}

pub struct QueryArguments {
    batch: FundedBatch,
    types: ParameterTypes,
}

impl QueryArguments {
    pub fn from_ipc(bytes: Buffer, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let stream =
            rtdb_format::ipc::OwnedStream::read_buffer(bytes, memory)?;
        let [batch] = stream.pages() else {
            return Err(incorrect(
                "Parameters require exactly one Arrow batch",
            ));
        };
        if batch.as_record_batch().num_rows() != 1 {
            return Err(incorrect("Parameters require exactly one row"));
        }
        let admitted = ArgumentBatch::from_funded(batch.clone(), memory, ArgumentLimits::single_row())?;
        let (batch, types) = admitted.into_parts();
        Ok(Self { batch, types })
    }

    pub fn types(&self) -> &[LogicalType] {
        self.types.as_slice()
    }

    fn validate_columns(&self, memory: &Arc<MemoryBudget>) -> Result<()> {
        validate_argument_columns(self.batch.as_record_batch(), self.types.as_slice(), memory)
    }

    fn binds_arrow_without_row_admission(&self) -> bool {
        let batch = self.batch.as_record_batch();
        !batch.columns().is_empty()
            && batch
                .schema_ref()
                .fields()
                .iter()
                .zip(batch.columns())
                .all(|(field, column)| {
                    field.metadata().is_empty()
                        && matches!(
                            field.data_type(),
                            DataType::Boolean
                                | DataType::Int8
                                | DataType::Int16
                                | DataType::Int32
                                | DataType::Int64
                                | DataType::Float32
                                | DataType::Float64
                        )
                        && column.is_valid(0)
                })
    }

    fn can_bind_arrow(&self, track: bool, admit_collections: bool, memory: &Arc<MemoryBudget>) -> bool {
        let batch = self.batch.as_record_batch();
        batch.num_columns() != 0
            && batch
                .schema_ref()
                .fields()
                .iter()
                .zip(batch.columns())
                .zip(self.types.as_slice())
                .all(|((field, array), logical)| match field.data_type() {
                    DataType::Union(..) | DataType::RunEndEncoded(..) => false,
                    DataType::List(child) if plain_float_list(field, child) => true,
                    DataType::FixedSizeList(child, width) if plain_float_list(field, child) && *width > 0 => true,
                    DataType::Struct(_) | DataType::List(_) | DataType::FixedSizeList(..) => {
                        admit_collections && compatible_collection(ArrowCell { field, array: array.as_ref(), row: 0 }, logical, memory)
                    }
                    _ if track => tracked_scalar(field),
                    _ => match logical {
                        LogicalType::Scalar(_) | LogicalType::Null => true,
                        LogicalType::Maybe(inner) => {
                            matches!(inner.as_ref(), LogicalType::Scalar(_))
                        }
                        _ => false,
                    },
                })
    }

    fn reserve_scalar_row_bound(
        &self,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Arc<MemoryReservation>> {
        let batch = self.batch.as_record_batch();
        let base = add(
            1024,
            mul(batch.num_columns(), 3 * size_of::<Value>())?,
        )?;
        let bound = batch
            .schema_ref()
            .fields()
            .iter()
            .zip(batch.columns())
            .try_fold(base, |bytes, (field, array)| {
                let read = rtdb_columnar::estimate_read_value_bytes(field, array.as_ref(), 0)?;
                let copy = rtdb_columnar::estimate_read_cell_bytes(field, array.as_ref(), 0)?;
                add(bytes, add(read, copy)?)
            })?;
        memory.reserve(bound)
    }

    async fn try_open_arrow(
        &self,
        prepared: &PreparedSql,
        context: &Arc<QueryContext>,
        track: bool,
    ) -> Result<Option<(QueryCursor, ClaimFootprint)>> {
        let types = self.types.as_slice();
        if track && prepared.parameter_count() != types.len() {
            return Ok(None);
        }
        let skip_row_admission = self.binds_arrow_without_row_admission();
        if !skip_row_admission {
            let admit_collections = track || prepared.notices().is_empty() || context.execution_observer().is_none();
            if prepared.parameter_count() != types.len() {
                return Ok(None);
            }
            if !self.can_bind_arrow(track, admit_collections, &context.memory) {
                if track && self.binds_tracked_byte_arguments() {
                    let _row_admission = reserve_first_query_row(self.batch.as_record_batch(), types.len(), &context.memory)?;
                    return prepared.open_tracked_query_arrow(Arc::clone(context), &self.batch, types)
                        .await.map(Some);
                }
                if !admit_collections {
                    return Ok(None);
                }
                let only_byte_runs = self.can_bind_only_byte_runs();
                if !only_byte_runs && !self.can_bind_plain_scalar_runs() {
                    return Ok(None);
                }
                let _row_admission = reserve_first_query_row(self.batch.as_record_batch(), types.len(), &context.memory)?;
                let observed = if only_byte_runs {
                    None
                } else {
                    let charge = context.memory.reserve(mul(types.len(), size_of::<LogicalType>())?)?;
                    let types = types.iter().map(|ty| {
                        let ty = match ty { LogicalType::RunEndEncoded { value, .. } => value.as_ref(), ty => ty };
                        match ty { LogicalType::Maybe(inner) => inner.as_ref(), ty => ty }.clone()
                    }).collect::<Vec<_>>();
                    Some((types, charge))
                };
                let types = observed.as_ref().map_or(types, |(types, _)| types.as_slice());
                if track {
                    return prepared.open_tracked_query_arrow(Arc::clone(context), &self.batch, types)
                        .await.map(Some);
                }
                return prepared.try_open_query_arrow(Arc::clone(context), &self.batch, types).await
                    .map(|cursor| cursor.map(|cursor| (cursor, ClaimFootprint::default())));
            }
            if !track {
                drop(self.reserve_scalar_row_bound(&context.memory)?);
            }
        }
        let result = if skip_row_admission && !track {
            prepared
                .try_open_query_arrow(Arc::clone(context), &self.batch, types)
                .await
        } else {
            let batch = self.batch.as_record_batch();
            let signed = if batch
                .schema_ref()
                .fields()
                .iter()
                .any(|field| field.data_type().is_unsigned_integer())
            {
                let metadata = context.memory.reserve(schema_bound(batch.schema_ref())?)?;
                let Some(signed) = self.signed_batch() else {
                    return Ok(None);
                };
                Some(signed.with_schema_reservation(metadata))
            } else {
                None
            };
            let arguments = signed.as_ref().unwrap_or(&self.batch);
            if track {
                return prepared.open_tracked_query_arrow(Arc::clone(context), arguments, types)
                    .await.map(Some);
            }
            let observed = types
                .iter()
                .zip(batch.columns())
                .map(|(logical, array)| {
                    if array.is_null(0) {
                        LogicalType::Null
                    } else {
                        match logical {
                            LogicalType::Maybe(inner) => rtdb_columnar::execution_type(inner),
                            other => rtdb_columnar::execution_type(other),
                        }
                    }
                })
                .collect::<Vec<_>>();
            prepared
                .try_open_query_arrow(
                    Arc::clone(context),
                    arguments,
                    &observed,
                )
                .await
        };
        result.map(|cursor| cursor.map(|cursor| (cursor, ClaimFootprint::default())))
    }

    fn binds_tracked_byte_arguments(&self) -> bool {
        let batch = self.batch.as_record_batch();
        batch.num_columns() != 0 && batch.schema_ref().fields().iter().zip(batch.columns()).all(|(field, array)| {
            matches!(field.data_type(), DataType::Utf8 | DataType::Binary)
                && !field.metadata().contains_key(rtdb_columnar::EXTENSION_NAME_KEY)
                && array.is_valid(0)
        })
    }

    fn can_bind_plain_scalar_runs(&self) -> bool {
        fn plain_scalar(field: &Field) -> bool {
            field.metadata().is_empty() && matches!(field.data_type(),
                DataType::Boolean | DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
                | DataType::Float32 | DataType::Float64 | DataType::Utf8 | DataType::Binary)
        }

        let batch = self.batch.as_record_batch();
        let mut has_run = false;
        let mut has_plain = false;
        let compatible = batch.schema_ref().fields().iter().zip(batch.columns()).all(|(field, array)| {
            let plain = match field.data_type() {
                DataType::RunEndEncoded(_, value) => {
                    has_run = true;
                    field.metadata().is_empty() && plain_scalar(value)
                }
                _ => {
                    has_plain = true;
                    plain_scalar(field)
                }
            };
            plain && (ArrowCell { field, array: array.as_ref(), row: 0 }).is_null().is_ok_and(|is_null| !is_null)
        });
        compatible && has_run && has_plain
    }

    fn can_bind_only_byte_runs(&self) -> bool {
        let batch = self.batch.as_record_batch();
        batch.num_columns() != 0
            && batch.schema_ref().fields().iter().zip(batch.columns()).all(|(field, array)| {
                let DataType::RunEndEncoded(_, child) = field.data_type() else { return false; };
                field.metadata().is_empty()
                    && child.metadata().is_empty()
                    && matches!(child.data_type(), DataType::Utf8 | DataType::Binary)
                    && (ArrowCell { field, array: array.as_ref(), row: 0 })
                        .is_null()
                        .is_ok_and(|is_null| !is_null)
            })
    }

    fn signed_batch(&self) -> Option<FundedBatch> {
        let batch = self.batch.as_record_batch();
        let mut fields = batch.schema_ref().fields().to_vec();
        let mut arrays = batch.columns().to_vec();
        for (field, array) in fields.iter_mut().zip(&mut arrays) {
            let signed: ArrayRef = match field.data_type() {
                DataType::UInt8 => signed_view::<UInt8Type, Int8Type>(array),
                DataType::UInt16 => signed_view::<UInt16Type, Int16Type>(array),
                DataType::UInt32 => signed_view::<UInt32Type, Int32Type>(array),
                DataType::UInt64 => signed_view::<UInt64Type, Int64Type>(array),
                _ => continue,
            };
            *field = Arc::new(
                field
                    .as_ref()
                    .clone()
                    .with_data_type(signed.data_type().clone()),
            );
            *array = signed;
        }
        let schema = Arc::new(Schema::new_with_metadata(
            fields,
            batch.schema_ref().metadata().clone(),
        ));
        // Each signed view reinterprets its source buffers, so it keeps that column's owners.
        let columns = self.batch.columns().iter().zip(arrays)
            .map(|(column, array)| column.with_same_owners(array)).collect();
        let signed = FundedBatch::from_columns(schema, columns, batch.num_rows()).ok()?;
        Some(match self.batch.schema_reservation() {
            Some(reservation) => signed.with_schema_reservation(Arc::clone(reservation)),
            None => signed,
        })
    }
}

fn signed_view<Unsigned: ArrowPrimitiveType, Signed: ArrowPrimitiveType>(
    array: &ArrayRef,
) -> ArrayRef {
    let array = array.as_primitive::<Unsigned>();
    let values = ScalarBuffer::from(array.values().inner().clone());
    Arc::new(arrow_array::PrimitiveArray::<Signed>::new(
        values,
        array.nulls().cloned(),
    ))
}

fn plain_float_list(field: &Field, child: &Field) -> bool {
    field.metadata().is_empty()
        && child.metadata().is_empty()
        && child.name() == "$data$"
        && matches!(child.data_type(), DataType::Float32 | DataType::Float64)
}

fn compatible_collection(cell: ArrowCell<'_>, declared: &LogicalType, memory: &Arc<MemoryBudget>) -> bool {
    fn plain(field: &Field) -> bool {
        if !field.metadata().is_empty() { return false; }
        match field.data_type() {
            DataType::Struct(fields) => fields.iter().all(|field| plain(field)),
            DataType::List(child) => child.name() == "$data$" && plain(child),
            DataType::FixedSizeList(child, width) => *width > 0 && child.name() == "$data$" && plain(child),
            data_type => !data_type.is_unsigned_integer() && tracked_scalar(field),
        }
    }

    if !plain(cell.field) { return false; }
    if cell.array.is_null(cell.row) { return true; }
    let declared = match declared { LogicalType::Maybe(inner) => inner.as_ref(), ty => ty };
    let Ok(_scratch) = cell.observed_type_bytes().and_then(|bytes| memory.reserve(bytes)) else { return false; };
    cell.observed_type().is_ok_and(|observed| observed == *declared)
}

fn tracked_scalar(field: &Field) -> bool {
    // The claim's IID readers must see the same identity as the scalar binding.
    let extension = match field.metadata().get(rtdb_columnar::EXTENSION_NAME_KEY) {
        None => None,
        Some(name) => Some(rtdb_columnar::ExtensionType::from_name(name)),
    };
    match (field.data_type(), extension) {
        (DataType::FixedSizeBinary(16), Some(Some(rtdb_columnar::ExtensionType::Uuid)))
        | (DataType::Utf8, Some(Some(rtdb_columnar::ExtensionType::Keyword))) => true,
        (DataType::Null, None) => field.is_nullable() && field.metadata().is_empty(),
        (data_type, None) => field.metadata().is_empty()
            && (data_type.is_integer() || matches!(data_type, DataType::Boolean | DataType::Utf8 | DataType::Binary
                | DataType::Float32 | DataType::Float64 | DataType::Date32 | DataType::Date64
                | DataType::Time32(_) | DataType::Time64(_) | DataType::Timestamp(..) | DataType::Duration(_))),
        _ => false,
    }
}

impl StatementRead {
    pub async fn execute_query(
        self,
        prepared: &PreparedSql,
        parameters: Option<&QueryArguments>,
        track: bool,
    ) -> Result<(ResultCursor, ClaimFootprint)> {
        let context = self.0;
        let (row, types, _row_charge) = if let Some(parameters) = parameters {
            parameters.validate_columns(&context.memory)?;
            if let Some(result) = parameters.try_open_arrow(prepared, &context, track).await? {
                return Ok((ResultCursor::from(result.0), result.1));
            }
            let types = parameters.types.as_slice();
            let (row, charge) = first_query_row(parameters.batch.as_record_batch(), types, &context.memory)?;
            (row, types, Some(charge))
        } else {
            (Vec::new(), &[][..], None)
        };
        if track {
            let (cursor, footprint) = prepared.open_tracked_query_columns(context, row, types).await?;
            Ok((ResultCursor::from(cursor), footprint))
        } else {
            let cursor = prepared.open_query_columns_typed(context, row, types).await?;
            Ok((ResultCursor::from(cursor), ClaimFootprint::default()))
        }
    }

    pub async fn execute_uploaded_query(
        self, prepared: &PreparedSql, parameters: Option<(&FundedBatch, &[LogicalType])>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<ResultCursor> {
        let context = self.0;
        if let Some((batch, types)) = parameters {
            validate_argument_columns(batch.as_record_batch(), types, memory)?;
            if let Some(cursor) = prepared.try_open_query_arrow(Arc::clone(&context), batch, types).await? {
                return Ok(ResultCursor::from(cursor));
            }
            let (row, _values) = first_query_row(batch.as_record_batch(), types, memory)?;
            return prepared.open_query_columns_typed(context, row, types).await.map(ResultCursor::from);
        }
        let _values = memory.reserve(1024)?;
        prepared.open_query_columns_typed(context, Vec::new(), &[]).await.map(ResultCursor::from)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{
        BinaryArray, BooleanArray, FixedSizeListArray, Float32Array, Float64Array, Int64Array,
        ListArray, NullArray, RecordBatch, StringArray, UInt64Array,
    };
    use arrow_buffer::OffsetBuffer;

    #[test]
    fn native_query_rejects_multiple_parameter_rows_and_releases_the_batch() {
        let memory = MemoryBudget::new(1 << 20);
        let batch = RecordBatch::try_from_iter([("p", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef)]).unwrap();
        let ipc = rtdb_format::ipc::write_stream(batch.schema_ref(), std::slice::from_ref(&batch)).unwrap();
        let Err(error) = QueryArguments::from_ipc(Buffer::from_vec(ipc), &memory) else {
            panic!("native query requires a single argument row");
        };
        assert_eq!(error.code, "rtdb/invalid-request");
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn plain_parameter_validation_needs_no_additional_schema_budget() {
        let memory = MemoryBudget::new(1 << 20);
        let batch =
            RecordBatch::try_from_iter([("p", Arc::new(Int64Array::from(vec![42])) as ArrayRef)])
                .unwrap();
        let ipc = rtdb_format::ipc::write_stream(batch.schema_ref(), std::slice::from_ref(&batch))
            .unwrap();
        let parameters = QueryArguments::from_ipc(Buffer::from_vec(ipc), &memory).unwrap();
        let _remaining = memory.reserve(memory.available_bytes()).unwrap();

        parameters.validate_columns(&memory).unwrap();
    }

    #[test]
    fn tracked_byte_binding_admits_annotations_but_needs_plain_present_cells() {
        let memory = MemoryBudget::new(1 << 20);
        for (column, metadata, admit) in [
            (Arc::new(BinaryArray::from(vec![&b"payload"[..]])) as ArrayRef,
                [("client".into(), "annotation".into())].into(), true),
            (Arc::new(BinaryArray::from(vec![None::<&[u8]>])) as ArrayRef,
                [("client".into(), "annotation".into())].into(), false),
        ] {
            let field = Field::new("p", DataType::Binary, true).with_metadata(metadata);
            let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![column]).unwrap();
            let types = ParameterTypes::from_batch(&batch, &memory).unwrap();
            let parameters = QueryArguments { batch: FundedBatch::admit_raw(batch, &memory).unwrap(), types };
            assert!(!parameters.can_bind_arrow(true, true, &memory));
            assert_eq!(parameters.binds_tracked_byte_arguments(), admit);
        }
    }

    #[test]
    fn all_byte_runs_require_plain_non_null_selected_values() {
        use arrow_array::{Int16Array, RunArray};

        let memory = MemoryBudget::new(1 << 20);
        let run_end = Int16Array::from(vec![1]);
        let binary = BinaryArray::from(vec![&b"\0\xfe\xff"[..]]);
        for (text, annotate, admit) in [
            (Some("é"), false, true),
            (Some("é"), true, false),
            (None, false, false),
        ] {
            let text = StringArray::from(vec![text]);
            let run_text = RunArray::<Int16Type>::try_new(&run_end, &text).unwrap();
            let run_binary = RunArray::<Int16Type>::try_new(&run_end, &binary).unwrap();
            let mut field = Field::new("p", run_text.data_type().clone(), false);
            if annotate {
                field = field.with_metadata([("client".into(), "annotation".into())].into());
            }
            let schema = Arc::new(Schema::new(vec![
                field,
                Field::new("q", run_binary.data_type().clone(), false),
            ]));
            let batch = RecordBatch::try_new(schema, vec![Arc::new(run_text), Arc::new(run_binary)]).unwrap();
            let types = ParameterTypes::from_batch(&batch, &memory).unwrap();
            let parameters = QueryArguments { batch: FundedBatch::admit_raw(batch, &memory).unwrap(), types };

            assert!(!parameters.can_bind_plain_scalar_runs());
            assert_eq!(parameters.can_bind_only_byte_runs(), admit);
        }
    }

    #[test]
    fn arrow_binding_accepts_scalar_and_type_preserving_float_list_profiles() {
        let memory = MemoryBudget::new(1 << 20);
        let signed = Arc::new(Int64Array::from(vec![Some(42)])) as ArrayRef;
        let item = Arc::new(Field::new("$data$", DataType::Float32, false));
        let list = |child, components: Vec<f32>| -> ArrayRef {
            let end = i32::try_from(components.len()).unwrap();
            Arc::new(ListArray::new(
                child,
                OffsetBuffer::new(ScalarBuffer::from(vec![0, end])),
                Arc::new(Float32Array::from(components)),
                None,
            ))
        };
        let fixed = Arc::new(FixedSizeListArray::new(
            Arc::clone(&item),
            2,
            Arc::new(Float32Array::from(vec![-0.0, 1.0])),
            None,
        )) as ArrayRef;
        for (other, annotated, expected) in [
            (
                Arc::new(BooleanArray::from(vec![true])) as ArrayRef,
                false,
                true,
            ),
            (
                Arc::new(Float32Array::from(vec![-0.0])) as ArrayRef,
                false,
                true,
            ),
            (
                Arc::new(Float64Array::from(vec![f64::NAN])) as ArrayRef,
                false,
                true,
            ),
            (
                Arc::new(Float64Array::from(vec![1.0])) as ArrayRef,
                true,
                true,
            ),
            (
                Arc::new(Float32Array::from(vec![None])) as ArrayRef,
                false,
                true,
            ),
            (
                Arc::new(Int64Array::from(vec![None])) as ArrayRef,
                false,
                true,
            ),
            (Arc::new(NullArray::new(1)) as ArrayRef, false, true),
            (
                Arc::new(UInt64Array::from(vec![u64::MAX])) as ArrayRef,
                false,
                true,
            ),
            (
                Arc::new(StringArray::from(vec!["text"])) as ArrayRef,
                false,
                true,
            ),
            (
                Arc::new(BinaryArray::from(vec![&b"\0\xff"[..]])) as ArrayRef,
                false,
                true,
            ),
            (list(Arc::clone(&item), vec![-0.0, 1.0]), false, true),
            (fixed, false, true),
            (list(Arc::clone(&item), vec![]), false, true),
            (
                list(
                    Arc::new(item.as_ref().clone().with_nullable(true)),
                    vec![1.0],
                ),
                false,
                true,
            ),
            (list(item, vec![1.0]), true, false),
        ] {
            let mut field = Field::new("b", other.data_type().clone(), true);
            if annotated {
                field = field.with_metadata([("tag".into(), "parameter".into())].into());
            }
            let schema = Arc::new(Schema::new(vec![
                Field::new("a", DataType::Int64, false),
                field,
            ]));
            let batch = RecordBatch::try_new(schema, vec![Arc::clone(&signed), other]).unwrap();
            let ipc =
                rtdb_format::ipc::write_stream(batch.schema_ref(), std::slice::from_ref(&batch))
                    .unwrap();
            let parameters = QueryArguments::from_ipc(Buffer::from_vec(ipc), &memory).unwrap();
            assert_eq!(parameters.can_bind_arrow(false, true, &memory), expected);
            assert_eq!(parameters.can_bind_arrow(true, true, &memory), expected && !annotated);
        }
    }

    #[test]
    fn mixed_parameters_admit_stable_integer_lists_and_keep_unstable_layouts_on_the_row_path() {
        let memory = MemoryBudget::new(1 << 20);
        let schema_cell = |child_name: &str, nullable: bool, values: Vec<Option<i64>>| {
            let len = values.len() as i32;
            let child = Arc::new(Field::new(child_name, DataType::Int64, nullable));
            Arc::new(ListArray::new(child, OffsetBuffer::new(vec![0, len].into()), Arc::new(Int64Array::from(values)), None)) as ArrayRef
        };
        for (list, expected) in [
            (schema_cell("$data$", false, vec![Some(7)]), true),
            (schema_cell("$data$", true, vec![Some(7), None]), true),
            (schema_cell("$data$", false, vec![]), false),
            (schema_cell("client-name", false, vec![Some(7)]), false),
        ] {
            let id = Arc::new(UInt64Array::from(vec![u64::MAX])) as ArrayRef;
            let batch = RecordBatch::try_from_iter([("id", id), ("xs", list)]).unwrap();
            let ipc = rtdb_format::ipc::write_stream(batch.schema_ref(), std::slice::from_ref(&batch)).unwrap();
            let parameters = QueryArguments::from_ipc(Buffer::from_vec(ipc), &memory).unwrap();
            parameters.validate_columns(&memory).unwrap();
            assert_eq!(parameters.can_bind_arrow(true, true, &memory), expected);
            assert_eq!(parameters.can_bind_arrow(false, true, &memory), expected);
            assert!(!parameters.can_bind_arrow(false, false, &memory));
        }
    }

    #[test]
    fn unsigned_views_keep_the_ipc_values_and_validity() {
        let memory = MemoryBudget::new(1 << 20);
        for value in [Some(u64::MAX), None] {
            let source = Arc::new(UInt64Array::from(vec![value])) as ArrayRef;
            let batch = RecordBatch::try_from_iter([("u", source)]).unwrap();
            let bytes =
                rtdb_format::ipc::write_stream(batch.schema_ref(), std::slice::from_ref(&batch))
                    .unwrap();
            let parameters = QueryArguments::from_ipc(Buffer::from_vec(bytes), &memory).unwrap();
            let signed = parameters.signed_batch().unwrap();
            let source = parameters
                .batch
                .as_record_batch()
                .column(0)
                .as_primitive::<UInt64Type>();
            let array = signed.as_record_batch().column(0).as_primitive::<Int64Type>();
            assert_eq!(
                source.values().as_ptr().cast::<i64>(),
                array.values().as_ptr()
            );
            assert_eq!(array.iter().next(), Some(value.map(|value| value as i64)));
            assert_eq!(
                parameters.batch.as_record_batch().schema_ref().field(0).data_type(),
                &DataType::UInt64
            );
        }
    }

    #[test]
    fn direct_binding_checks_eager_payload_bounds_without_retaining_row_memory() {
        let memory = MemoryBudget::new(1 << 22);
        let text = "x".repeat(1 << 14);
        let batch = RecordBatch::try_from_iter([(
            "p",
            Arc::new(StringArray::from(vec![text.as_str()])) as ArrayRef,
        )])
        .unwrap();
        let ipc = rtdb_format::ipc::write_stream(batch.schema_ref(), std::slice::from_ref(&batch))
            .unwrap();
        let parameters = QueryArguments::from_ipc(Buffer::from_vec(ipc), &memory).unwrap();
        let small = MemoryBudget::new(1 << 14);
        assert!(parameters.reserve_scalar_row_bound(&small).is_err());
        assert_eq!(small.used_bytes(), 0);
        let before = memory.used_bytes();
        let reserved = parameters.reserve_scalar_row_bound(&memory).unwrap();
        assert!(reserved.bytes() > text.len());
        drop(reserved);
        assert_eq!(memory.used_bytes(), before);
    }

}
