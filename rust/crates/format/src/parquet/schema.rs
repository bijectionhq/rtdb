//! Lossless translation between RTDB Arrow `EventBatch` schemas/arrays and Parquet physical schemas/arrays.
//!
//! Two Arrow types in `EventBatch` are not natively supported by Parquet:
//! 1. `_iid` (`RunEndEncoded(..., FixedSizeBinary(16))`) is written as plain `FixedSizeBinary(16)` with
//!    `RLE_DICTIONARY` encoding and decoded back as `FixedSizeBinaryArray` (accepted by `IidView::new`).
//! 2. `op` (Dense Arrow `Union`) is flattened into `_op: Int8` (`RLE_DICTIONARY`) + nullable
//!    `_put: Struct<...>` (`null` iff `_op != 2`).
//!
//! Polymorphic user columns (`DataType::Union`) inside `_put` are recursively flattened into nullable
//! tagged structs `Struct { _tag: Int8, v0, v1, ... }`, `Interval` types are encoded losslessly in
//! fixed-width primitives/binary, and empty structs carry a single nullable `Null` placeholder leaf.
//! A decimal that Parquet cannot declare is written as its whole coefficient in fixed-width binary.
//! The exact logical Arrow schema (including all `rtdb_storage_encoding::logical::LogicalType` extension metadata)
//! is persisted under Parquet file key-value metadata `rtdb.logical_schema`.

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BooleanArray, FixedSizeBinaryArray, FixedSizeListArray, Int8Array, Int32Array,
    IntervalDayTimeArray, IntervalMonthDayNanoArray, IntervalYearMonthArray, ListArray, MapArray,
    NullArray, RecordBatch, RecordBatchOptions, RunArray, StructArray, UnionArray,
    builder::FixedSizeBinaryBuilder,
    new_empty_array, new_null_array,
    types::{Int16Type, Int32Type, Int64Type, IntervalDayTime, IntervalMonthDayNano, RunEndIndexType},
};
use arrow_buffer::{NullBuffer, ScalarBuffer};
use arrow_schema::{
    DataType, Field, FieldRef, Fields, IntervalUnit, Schema, SchemaRef, UnionFields, UnionMode,
};
use parquet::{
    arrow::ProjectionMask,
    file::metadata::ParquetMetaData,
    schema::types::SchemaDescriptor,
};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::IidView;
use rtdb_value::error::{Anomaly, Result};

use crate::batch::EventBatch;
use rtdb_storage_encoding::field;

use super::{
    decimals, OP_DELETE, OP_ERASE, OP_PUT, OP_REDACTED, PHYSICAL_EMPTY_STRUCT_FIELD, PHYSICAL_OP_FIELD,
    PHYSICAL_PUT_FIELD, PHYSICAL_TAG_FIELD, RTDB_LOGICAL_SCHEMA_META_KEY, damaged, invalid,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod schema_step;
use schema_step::{self as step, LegRow, LegSource};

/// Bidirectional schema plan between an `EventBatch` logical schema and its Parquet physical schema.
#[derive(Clone, Debug)]
pub(crate) struct EventParquetSchema {
    /// Normalized logical `EventBatch` schema (`_iid` and any REE normalized to plain values).
    pub(crate) logical_schema: SchemaRef,
    /// Physical Parquet-compatible Arrow schema (`op` flattened to `_op` + optional nullable `_put`).
    pub(crate) physical_schema: SchemaRef,
    /// Logical `"put"` leg field from `op`, if the schema carries a put leg.
    pub(crate) put_logical_field: Option<FieldRef>,
    /// Whether the logical `op` union carries a `"redacted"` leg.
    pub(crate) has_redacted: bool,
    /// Index of `"op"` in `logical_schema`.
    pub(crate) op_column_index: usize,
}

impl EventParquetSchema {
    /// Validates `schema` as an `EventBatch` schema and derives its physical Parquet schema.
    pub(crate) fn from_logical_schema(schema: &Schema) -> Result<Self> {
        let logical_schema = normalize_logical_schema(schema)?;
        let op_column_index = logical_schema
            .index_of("op")
            .map_err(|_| invalid("Event schema is missing op union column"))?;
        let op_field = logical_schema.field(op_column_index);
        let DataType::Union(op_legs, UnionMode::Dense) = op_field.data_type() else {
            return Err(invalid("Event op column must be a dense Arrow union"));
        };
        let (put_logical_field, has_redacted) = validate_op_legs(op_legs)?;

        let physical_schema = Arc::new(Schema::new_with_metadata(
            physical_fields(&logical_schema, put_logical_field.as_ref())?,
            logical_schema.metadata().clone(),
        ));
        Ok(Self {
            logical_schema,
            physical_schema,
            put_logical_field,
            has_redacted,
            op_column_index,
        })
    }

    /// Restores the schema plan from a Parquet file's `rtdb.logical_schema` key-value metadata.
    pub(crate) fn from_parquet_metadata(metadata: &ParquetMetaData) -> Result<(Self, usize)> {
        let json = metadata
            .file_metadata()
            .key_value_metadata()
            .and_then(|kvs| {
                kvs.iter()
                    .find(|kv| kv.key == RTDB_LOGICAL_SCHEMA_META_KEY)
                    .and_then(|kv| kv.value.as_deref())
            })
            .ok_or_else(|| {
                damaged(format!(
                    "Parquet event file is missing {RTDB_LOGICAL_SCHEMA_META_KEY} metadata"
                ))
            })?;
        let parsed: Schema = serde_json::from_str(json).map_err(damaged)?;
        Ok((Self::from_logical_schema(&parsed).map_err(damaged)?, json.len()))
    }

    /// Computes the projected logical schema for `put_columns` (keeping all event system columns,
    /// optionally `_id` when `include_id` is true, and any requested direct children of the put struct).
    pub(crate) fn projected_logical_schema(
        &self,
        put_columns: &[String],
        include_id: bool,
    ) -> Result<SchemaRef> {
        let Some(put_field) = &self.put_logical_field else {
            return Ok(Arc::clone(&self.logical_schema));
        };
        let DataType::Struct(children) = put_field.data_type() else {
            return Err(invalid("Put leg must be a struct"));
        };
        let retained: Vec<FieldRef> = children
            .iter()
            .filter(|child| reads_child(child.name(), put_columns, include_id))
            .cloned()
            .collect();
        if retained.len() == children.len() {
            return Ok(Arc::clone(&self.logical_schema));
        }
        let projected_put = Arc::new(
            put_field
                .as_ref()
                .clone()
                .with_data_type(DataType::Struct(Fields::from(retained))),
        );
        self.with_op_legs(build_op_union_fields(Some(projected_put), self.has_redacted)?)
    }

    /// The logical schema with other legs in its op column.
    fn with_op_legs(&self, legs: UnionFields) -> Result<SchemaRef> {
        let op_field = self.logical_schema.field(self.op_column_index);
        let projected_op =
            Arc::new(op_field.as_ref().clone().with_data_type(DataType::Union(legs, UnionMode::Dense)));
        let mut fields = self.logical_schema.fields().to_vec();
        *fields.get_mut(self.op_column_index).ok_or_else(|| invalid("Event schema has no op column"))? = projected_op;
        Ok(Arc::new(Schema::new_with_metadata(
            fields,
            self.logical_schema.metadata().clone(),
        )))
    }

    /// Builds a [`ProjectionMask`] selecting all non-`_put` leaves plus only the Parquet leaf columns
    /// belonging to `_id` (when `include_id` is true) and the requested `put_columns`.
    pub(crate) fn projection_mask(
        &self,
        parquet_schema: &SchemaDescriptor,
        put_columns: Option<&[String]>,
        include_id: bool,
    ) -> ProjectionMask {
        let Some(put_columns) = put_columns else {
            return ProjectionMask::all();
        };
        if self.put_logical_field.is_none() {
            return ProjectionMask::all();
        }
        let leaves = parquet_schema
            .columns()
            .iter()
            .enumerate()
            .filter(|(_, column)| reads_leaf(column.path().parts(), put_columns, include_id))
            .map(|(leaf, _)| leaf)
            .collect::<Vec<_>>();
        ProjectionMask::leaves(parquet_schema, leaves)
    }

    /// Encodes a validated logical `EventBatch` `RecordBatch` into its physical Parquet `RecordBatch`.
    /// It holds only the rows of the batch, and comes with what `memory` was charged for the copies that see to it.
    pub(crate) fn encode_batch(
        &self, batch: &RecordBatch, memory: &Arc<MemoryBudget>,
    ) -> Result<(RecordBatch, Vec<Arc<MemoryReservation>>)> {
        EventBatch::new(batch.clone())?;
        let (batch, charges) = rtdb_columnar::rows_only_paid(batch, memory)?;
        let input_schema = batch.schema_ref();
        if input_schema.fields().len() != self.logical_schema.fields().len() {
            return Err(invalid("Event batch column count disagrees with Parquet writer schema"));
        }
        let num_rows = batch.num_rows();
        let mut phys_columns: Vec<ArrayRef> =
            Vec::with_capacity(self.physical_schema.fields().len());

        for (index, logical_field) in self.logical_schema.fields().iter().enumerate() {
            let input_field = input_schema.field(index);
            if input_field.name() != logical_field.name() {
                return Err(invalid(format!(
                    "Event batch column {} named {} disagrees with writer column {}",
                    index,
                    input_field.name(),
                    logical_field.name()
                )));
            }
            self.encode_column(logical_field, batch.column(index), num_rows, &mut phys_columns)?;
        }
        phys_columns.iter().try_for_each(|column| decimals::refuse_cut(column, None))?;

        let options = RecordBatchOptions::new().with_row_count(Some(num_rows));
        let physical = RecordBatch::try_new_with_options(
            Arc::clone(&self.physical_schema),
            phys_columns,
            &options,
        )
        .map_err(invalid)?;
        Ok((physical, charges))
    }

    /// Adds the physical columns of one logical column: two for an op column with a put leg, and else one.
    fn encode_column(
        &self, logical_field: &Field, column: &ArrayRef, num_rows: usize, physical: &mut Vec<ArrayRef>,
    ) -> Result<()> {
        match logical_field.name().as_str() {
            "_iid" => physical.push(expand_iid_array(column)?),
            "op" => {
                let (op_codes, put) = self.encode_op_column(column, num_rows)?;
                physical.push(op_codes);
                physical.extend(put);
            }
            _ => physical.push(logical_array_to_physical(logical_field, column)?),
        }
        Ok(())
    }

    /// Reconstructs a logical `EventBatch` `RecordBatch` from a decoded physical Parquet `RecordBatch`.
    pub(crate) fn decode_batch(
        physical_batch: &RecordBatch,
        target_schema: SchemaRef,
    ) -> Result<RecordBatch> {
        let num_rows = physical_batch.num_rows();
        let phys_schema = physical_batch.schema_ref();
        let mut logical_columns: Vec<ArrayRef> =
            Vec::with_capacity(target_schema.fields().len());

        for logical_field in target_schema.fields() {
            if logical_field.name() == "op" {
                let op_idx = phys_schema
                    .index_of(PHYSICAL_OP_FIELD)
                    .map_err(|_| damaged("Decoded Parquet batch is missing _op column"))?;
                let op_codes = physical_batch
                    .column(op_idx)
                    .as_any()
                    .downcast_ref::<Int8Array>()
                    .ok_or_else(|| damaged("Parquet _op column must be Int8"))?;
                let phys_put = phys_schema
                    .index_of(PHYSICAL_PUT_FIELD)
                    .ok()
                    .map(|idx| physical_batch.column(idx));
                let DataType::Union(op_legs, UnionMode::Dense) = logical_field.data_type() else {
                    return Err(damaged("Target op column must be a dense union"));
                };
                let union_array = decode_op_column(op_codes, phys_put, op_legs, num_rows)?;
                logical_columns.push(union_array);
            } else {
                let phys_idx = phys_schema.index_of(logical_field.name()).map_err(|_| {
                    damaged(format!(
                        "Decoded Parquet batch is missing required column {}",
                        logical_field.name()
                    ))
                })?;
                let phys_col = physical_batch.column(phys_idx);
                logical_columns.push(physical_array_to_logical(logical_field, phys_col)?);
            }
        }

        let options = RecordBatchOptions::new().with_row_count(Some(num_rows));
        RecordBatch::try_new_with_options(target_schema, logical_columns, &options).map_err(damaged)
    }

    fn encode_op_column(
        &self,
        column: &ArrayRef,
        num_rows: usize,
    ) -> Result<(ArrayRef, Option<ArrayRef>)> {
        let (union, legs, offsets) = dense_op_union(column)?;
        let tags = OpTags::of(legs)?;
        if union.len() != num_rows { return Err(invalid("Event op column length disagrees with its batch")); }
        let (op_codes, in_place) = tags.codes(union.type_ids(), offsets)?;
        let op_array: ArrayRef = Arc::new(Int8Array::from(op_codes));

        let Some(put_logical_field) = &self.put_logical_field else {
            return Ok((op_array, None));
        };
        let put_tag = tags.put.ok_or_else(|| {
            invalid("Event batch is missing put leg declared by Parquet writer schema")
        })?;
        let payload = logical_array_to_physical(put_logical_field, union.child(put_tag))?;
        let put = scatter_put(payload, in_place, union.type_ids(), offsets, put_tag)?;
        Ok((op_array, Some(put)))
    }
}

/// The physical fields of an event schema: `op` gives its codes and, where it has a put leg, the nullable payload.
fn physical_fields(logical_schema: &Schema, put: Option<&FieldRef>) -> Result<Vec<FieldRef>> {
    let mut fields: Vec<FieldRef> =
        Vec::with_capacity(logical_schema.fields().len() + usize::from(put.is_some()));
    for field in logical_schema.fields() {
        match field.name().as_str() {
            "op" => {
                fields.push(Arc::new(Field::new(PHYSICAL_OP_FIELD, DataType::Int8, false)));
                if let Some(put) = put {
                    let put = logical_field_to_physical(put)?.with_name(PHYSICAL_PUT_FIELD).with_nullable(true);
                    fields.push(Arc::new(put));
                }
            }
            "_iid" => fields.push(Arc::new(Field::new("_iid", DataType::FixedSizeBinary(16), false))),
            _ => fields.push(Arc::new(logical_field_to_physical(field)?)),
        }
    }
    Ok(fields)
}

/// Whether a projection to `put_columns` reads the child `name` of the put leg.
fn reads_child(name: &String, put_columns: &[String], include_id: bool) -> bool {
    step::reads_child(include_id, name == "_id", put_columns.contains(name))
}

/// Whether a projection to `put_columns` reads the Parquet leaf at `path`.
fn reads_leaf(path: &[String], put_columns: &[String], include_id: bool) -> bool {
    let in_put = path.first().map(String::as_str) == Some(PHYSICAL_PUT_FIELD);
    step::reads_leaf(in_put, path.get(1).map(|child| reads_child(child, put_columns, include_id)))
}

fn dense_op_union(column: &ArrayRef) -> Result<(&UnionArray, &UnionFields, &ScalarBuffer<i32>)> {
    let union = column
        .as_any()
        .downcast_ref::<UnionArray>()
        .ok_or_else(|| invalid("Event op column must be a UnionArray"))?;
    let DataType::Union(legs, UnionMode::Dense) = union.data_type() else {
        return Err(invalid("Event op column must be a dense union"));
    };
    let offsets = union
        .offsets()
        .ok_or_else(|| invalid("Dense event op union is missing offsets"))?;
    Ok((union, legs, offsets))
}

/// The stored op code of each type id of an op union, and the type id of its put leg.
struct OpTags {
    codes: [Option<i8>; 128],
    put: Option<i8>,
}

impl OpTags {
    fn of(legs: &UnionFields) -> Result<Self> {
        let mut tags = Self { codes: [None; 128], put: None };
        for (id, field) in legs.iter() {
            let code = match field.name().as_str() {
                "delete" => OP_DELETE,
                "erase" => OP_ERASE,
                "put" => {
                    tags.put = Some(id);
                    OP_PUT
                }
                "redacted" => OP_REDACTED,
                other => return Err(invalid(format!("Unknown event operation leg: {other}"))),
            };
            let slot = usize::try_from(id).map_err(invalid)?;
            *tags.codes.get_mut(slot).ok_or_else(|| invalid("Event operation type id out of range"))? = Some(code);
        }
        Ok(tags)
    }

    fn code(&self, type_id: i8) -> Result<i8> {
        usize::try_from(type_id)
            .ok()
            .and_then(|slot| self.codes.get(slot).copied().flatten())
            .ok_or_else(|| invalid(format!("Invalid event operation type id {type_id}")))
    }

    /// The op code of each row, and whether each row is a put whose payload stands at the row itself.
    fn codes(&self, type_ids: &[i8], offsets: &[i32]) -> Result<(Vec<i8>, bool)> {
        let mut codes = Vec::with_capacity(type_ids.len());
        let mut in_place = true;
        for (row, (&type_id, &offset)) in type_ids.iter().zip(offsets).enumerate() {
            let code = self.code(type_id)?;
            in_place &= step::is_put_in_place(code, row, offset);
            codes.push(code);
        }
        Ok((codes, in_place))
    }
}

/// The row of a leg that each row of a dense union takes, `None` for a row of another leg, and how many rows take the leg.
fn leg_rows(
    type_ids: &[i8], offsets: &[i32], tag: i8, length: usize, outside: &'static str,
) -> Result<(Vec<Option<i32>>, usize)> {
    let mut rows = Vec::with_capacity(type_ids.len());
    let mut count = 0usize;
    for (&type_id, &offset) in type_ids.iter().zip(offsets) {
        match step::leg_row(type_id == tag, offset, length) {
            LegRow::Other => rows.push(None),
            LegRow::Held => {
                rows.push(Some(offset));
                count += 1;
            }
            LegRow::Outside => return Err(invalid(outside)),
        }
    }
    Ok((rows, count))
}

/// The put payload of each row, which is null where the row is no put.
fn scatter_put(payload: ArrayRef, in_place: bool, type_ids: &[i8], offsets: &[i32], tag: i8) -> Result<ArrayRef> {
    let num_rows = type_ids.len();
    let values = payload
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| invalid("Physical put leg must be a StructArray"))?;
    if step::is_put_column(in_place, values.len(), values.null_count(), num_rows) {
        // Fast path: every row is a put with identity offsets — zero payload copy.
        return Ok(payload);
    }
    let (rows, count) = leg_rows(type_ids, offsets, tag, values.len(), "Put union offset exceeds put struct length")?;
    let nulls = (count < num_rows)
        .then(|| NullBuffer::from(rows.iter().map(Option::is_some).collect::<Vec<bool>>()));
    let columns = scatter_columns(values, rows, count)?;
    let scattered = StructArray::try_new_with_length(values.fields().clone(), columns, nulls, num_rows)
        .map_err(invalid)?;
    Ok(Arc::new(scattered))
}

fn scatter_columns(values: &StructArray, rows: Vec<Option<i32>>, count: usize) -> Result<Vec<ArrayRef>> {
    if count == 0 {
        return Ok(values.fields().iter().map(|field| new_null_array(field.data_type(), rows.len())).collect());
    }
    let indices = Int32Array::from(rows);
    values
        .columns()
        .iter()
        .map(|column| arrow_select::take::take(column.as_ref(), &indices, None).map_err(invalid))
        .collect()
}

fn is_null_leg(id: i8, field: &Field, tag: i8, name: &str) -> bool {
    step::is_leg(id, tag, field.name() == name, field.data_type() == &DataType::Null)
}

fn put_leg(id: i8, field: &FieldRef) -> Result<FieldRef> {
    if !step::is_leg(id, OP_PUT, field.name() == "put", matches!(field.data_type(), DataType::Struct(_))) {
        return Err(invalid("Put leg must use tag 2 with a Struct data type"));
    }
    Ok(Arc::clone(field))
}

fn validate_op_legs(legs: &UnionFields) -> Result<(Option<FieldRef>, bool)> {
    let mut iter = legs.iter().peekable();
    for (tag, name) in [(0, "delete"), (1, "erase")] {
        if !iter.next().is_some_and(|(id, field)| is_null_leg(id, field, tag, name)) {
            return Err(invalid("Event op union must start with delete(0) and erase(1)"));
        }
    }
    let put = iter
        .next_if(|(_, field)| field.name() == "put")
        .map(|(id, field)| put_leg(id, field))
        .transpose()?;
    let tag = step::redacted_tag(put.is_some());
    let redacted = iter.next();
    if iter.next().is_some() || !redacted.is_none_or(|(id, field)| is_null_leg(id, field, tag, "redacted")) {
        return Err(invalid("Final event op leg must be redacted with Null payload"));
    }
    Ok((put, redacted.is_some()))
}

fn build_op_union_fields(put_leg: Option<FieldRef>, has_redacted: bool) -> Result<UnionFields> {
    let redacted = step::redacted_tag(put_leg.is_some());
    let mut ids = vec![0i8, 1];
    let mut fields: Vec<FieldRef> = vec![
        Arc::new(Field::new("delete", DataType::Null, true)),
        Arc::new(Field::new("erase", DataType::Null, true)),
    ];
    if let Some(put) = put_leg {
        ids.push(OP_PUT);
        fields.push(put);
    }
    if has_redacted {
        ids.push(redacted);
        fields.push(Arc::new(Field::new("redacted", DataType::Null, true)));
    }
    UnionFields::try_new(ids, fields).map_err(invalid)
}

fn normalize_logical_schema(schema: &Schema) -> Result<SchemaRef> {
    for required in ["_iid", "_system_from", "_valid_from", "_valid_to", "op"] {
        if schema.index_of(required).is_err() {
            return Err(invalid(format!("Event schema is missing required column {required}")));
        }
    }
    let fields: Vec<FieldRef> = schema
        .fields()
        .iter()
        .map(|field| {
            if field.name() == "_iid" {
                Ok(Arc::new(
                    Field::new("_iid", DataType::FixedSizeBinary(16), false)
                        .with_metadata(field.metadata().clone()),
                ))
            } else {
                Ok(Arc::new(normalize_field(field)?))
            }
        })
        .collect::<Result<_>>()?;
    Ok(Arc::new(Schema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    )))
}

fn normalize_field(field: &Field) -> Result<Field> {
    match field.data_type() {
        DataType::RunEndEncoded(_, values) => {
            let inner = normalize_field(values)?;
            // The values carry their own extension type and decimal parameters.
            let mut metadata = inner.metadata().clone();
            metadata.extend(field.metadata().iter().map(|(key, value)| (key.clone(), value.clone())));
            Ok(inner
                .with_name(field.name().clone())
                .with_nullable(field.is_nullable() || values.is_nullable())
                .with_metadata(metadata))
        }
        data_type => Ok(field.clone().with_data_type(normalize_type(data_type)?)),
    }
}

fn normalize_child(child: &FieldRef) -> Result<FieldRef> { normalize_field(child).map(Arc::new) }

fn normalize_type(data_type: &DataType) -> Result<DataType> {
    Ok(match data_type {
        DataType::Struct(children) => DataType::Struct(children.iter().map(normalize_child).collect::<Result<_>>()?),
        DataType::List(child) => DataType::List(normalize_child(child)?),
        DataType::FixedSizeList(child, size) => DataType::FixedSizeList(normalize_child(child)?, *size),
        DataType::Map(entries, sorted) => DataType::Map(normalize_child(entries)?, *sorted),
        DataType::Union(legs, mode) => DataType::Union(normalize_legs(legs, *mode)?, UnionMode::Dense),
        other => other.clone(),
    })
}

fn refuse_sparse(mode: UnionMode) -> Result<()> {
    match mode {
        UnionMode::Dense => Ok(()),
        UnionMode::Sparse => Err(invalid("RTDB event batches only support dense Arrow unions")),
    }
}

fn normalize_legs(legs: &UnionFields, mode: UnionMode) -> Result<UnionFields> {
    refuse_sparse(mode)?;
    let mut ids = Vec::with_capacity(legs.len());
    let mut fields = Vec::with_capacity(legs.len());
    for (id, leg) in legs.iter() {
        ids.push(id);
        fields.push(normalize_child(leg)?);
    }
    UnionFields::try_new(ids, fields).map_err(invalid)
}

fn logical_field_to_physical(field: &Field) -> Result<Field> {
    if let Some(width) = decimals::undeclared_width(field) {
        return Ok(field.clone().with_data_type(DataType::FixedSizeBinary(width)));
    }
    match field.data_type() {
        DataType::Null => Ok(field.clone().with_nullable(true)),
        DataType::RunEndEncoded(_, values) => {
            let inner = logical_field_to_physical(values)?;
            Ok(inner
                .with_name(field.name().clone())
                .with_nullable(field.is_nullable() || values.is_nullable())
                .with_metadata(field.metadata().clone()))
        }
        data_type => Ok(field.clone().with_data_type(physical_type(data_type)?)),
    }
}

fn physical_child(child: &FieldRef) -> Result<FieldRef> { logical_field_to_physical(child).map(Arc::new) }

fn physical_type(data_type: &DataType) -> Result<DataType> {
    Ok(match data_type {
        DataType::Interval(unit) => interval_storage(*unit),
        DataType::Struct(children) => DataType::Struct(physical_children(children)?),
        DataType::List(child) => DataType::List(physical_child(child)?),
        DataType::FixedSizeList(child, size) => DataType::FixedSizeList(physical_child(child)?, *size),
        DataType::Map(entries, sorted) => DataType::Map(physical_child(entries)?, *sorted),
        DataType::Union(legs, mode) => DataType::Struct(tagged_fields(legs, *mode)?),
        other => other.clone(),
    })
}

/// The fixed-width type that stores an interval.
fn interval_storage(unit: IntervalUnit) -> DataType {
    match unit {
        IntervalUnit::YearMonth => DataType::Int32,
        IntervalUnit::DayTime => DataType::FixedSizeBinary(DAY_TIME_BYTES),
        IntervalUnit::MonthDayNano => DataType::FixedSizeBinary(MONTH_DAY_NANO_BYTES),
    }
}

const DAY_TIME_BYTES: i32 = 8;
const MONTH_DAY_NANO_BYTES: i32 = 16;

/// The one child of an empty struct, which Parquet cannot store without a leaf.
fn placeholder_field() -> FieldRef { Arc::new(Field::new(PHYSICAL_EMPTY_STRUCT_FIELD, DataType::Null, true)) }

fn physical_children(children: &Fields) -> Result<Fields> {
    if children.is_empty() {
        return Ok(Fields::from(vec![placeholder_field()]));
    }
    children.iter().map(physical_child).collect()
}

fn tag_field() -> FieldRef { Arc::new(Field::new(PHYSICAL_TAG_FIELD, DataType::Int8, true)) }

/// The nullable column that stores the leg at `position` of a union.
fn leg_field(position: usize, leg: &Field) -> Result<FieldRef> {
    let field = logical_field_to_physical(leg)?.with_name(format!("v{position}")).with_nullable(true);
    Ok(Arc::new(field))
}

fn tagged_fields(legs: &UnionFields, mode: UnionMode) -> Result<Fields> {
    refuse_sparse(mode)?;
    std::iter::once(Ok(tag_field()))
        .chain(legs.iter().enumerate().map(|(position, (_, leg))| leg_field(position, leg)))
        .collect()
}

/// Whether an array of this type holds runs at any depth, which the normalized field no longer names.
fn holds_runs(data_type: &DataType) -> bool {
    match data_type {
        DataType::RunEndEncoded(_, _) => true,
        DataType::Struct(children) => children.iter().any(|child| holds_runs(child.data_type())),
        DataType::List(child) | DataType::FixedSizeList(child, _) | DataType::Map(child, _) => holds_runs(child.data_type()),
        DataType::Union(legs, _) => legs.iter().any(|(_, leg)| holds_runs(leg.data_type())),
        _ => false,
    }
}

fn needs_array_transform(field: &Field) -> bool {
    let child_needs = |child: &FieldRef| {
        step::child_changes(needs_array_transform(child), child.is_nullable(), child.data_type() == &DataType::Null)
    };
    match field.data_type() {
        DataType::Union(_, _)
        | DataType::RunEndEncoded(_, _)
        | DataType::Interval(_) => true,
        DataType::Struct(children) => children.is_empty() || children.iter().any(child_needs),
        DataType::List(child) | DataType::FixedSizeList(child, _) | DataType::Map(child, _) => child_needs(child),
        _ => decimals::undeclared_width(field).is_some(),
    }
}

fn expand_iid_array(column: &ArrayRef) -> Result<ArrayRef> {
    if column.data_type() == &DataType::FixedSizeBinary(16) {
        return Ok(Arc::clone(column));
    }
    let view = IidView::new(column.as_ref())?;
    let mut builder = FixedSizeBinaryBuilder::with_capacity(view.len(), 16);
    for row in 0..view.len() {
        builder.append_value(view.get(row)?.0).map_err(invalid)?;
    }
    Ok(Arc::new(builder.finish()))
}

/// The values of a run array, and which of them each row holds.
fn run_indices<'a, R: RunEndIndexType>(
    array: &'a ArrayRef, mismatch: &'static str,
) -> Result<(&'a ArrayRef, Vec<i32>)> {
    let run = array
        .as_any()
        .downcast_ref::<RunArray<R>>()
        .ok_or_else(|| invalid(mismatch))?;
    let indices = (0..run.len())
        .map(|row| i32::try_from(run.get_physical_index(row)).map_err(invalid))
        .collect::<Result<Vec<_>>>()?;
    Ok((run.values(), indices))
}

fn expand_run_end_array(array: &ArrayRef) -> Result<ArrayRef> {
    let DataType::RunEndEncoded(ends_field, _) = array.data_type() else {
        return Ok(Arc::clone(array));
    };
    let (values, indices) = match ends_field.data_type() {
        DataType::Int16 => run_indices::<Int16Type>(array, "RunArray<Int16Type> downcast failed")?,
        DataType::Int32 => run_indices::<Int32Type>(array, "RunArray<Int32Type> downcast failed")?,
        DataType::Int64 => run_indices::<Int64Type>(array, "RunArray<Int64Type> downcast failed")?,
        other => {
            return Err(invalid(format!("Unsupported run-end index type: {other:?}")));
        }
    };
    if indices.is_empty() {
        return Ok(new_empty_array(values.data_type()));
    }
    let idx_array = Int32Array::from(indices);
    arrow_select::take::take(values.as_ref(), &idx_array, None).map_err(invalid)
}

fn interval_field<const N: usize>(bytes: &mut &[u8]) -> Result<[u8; N]> {
    field::array(bytes).ok_or_else(|| damaged("Interval binary value is shorter than its fields"))
}

fn logical_array_to_physical(logical_field: &Field, array: &ArrayRef) -> Result<ArrayRef> {
    if matches!(array.data_type(), DataType::RunEndEncoded(_, _)) {
        let expanded = expand_run_end_array(array)?;
        return logical_array_to_physical(logical_field, &expanded);
    }
    if !needs_array_transform(logical_field) && !holds_runs(array.data_type()) {
        return Ok(Arc::clone(array));
    }
    stored_array(logical_field, array)
}

/// The physical array of a type that Parquet stores in another layout, or whose values hold runs.
fn stored_array(logical_field: &Field, array: &ArrayRef) -> Result<ArrayRef> {
    match logical_field.data_type() {
        DataType::Decimal32(_, _) | DataType::Decimal64(_, _) | DataType::Decimal128(_, _) | DataType::Decimal256(_, _) => {
            decimals::to_binary(array)
        }
        DataType::Interval(unit) => store_interval(*unit, array),
        DataType::Struct(children) => store_struct(children, array),
        DataType::List(child) => store_list(child, array),
        DataType::FixedSizeList(child, size) => store_fixed_list(child, *size, array),
        DataType::Map(entries, sorted) => store_map(entries, *sorted, array),
        DataType::Union(legs, mode) => store_union(legs, *mode, array),
        _ => Ok(Arc::clone(array)),
    }
}

fn store_interval(unit: IntervalUnit, array: &ArrayRef) -> Result<ArrayRef> {
    match unit {
        IntervalUnit::YearMonth => store_year_months(array),
        IntervalUnit::DayTime => store_day_times(array),
        IntervalUnit::MonthDayNano => store_month_day_nanos(array),
    }
}

fn store_year_months(array: &ArrayRef) -> Result<ArrayRef> {
    let src = array
        .as_any()
        .downcast_ref::<IntervalYearMonthArray>()
        .ok_or_else(|| invalid("Expected IntervalYearMonthArray"))?;
    Ok(Arc::new(Int32Array::new(src.values().clone(), src.nulls().cloned())))
}

fn store_day_times(array: &ArrayRef) -> Result<ArrayRef> {
    let src = array
        .as_any()
        .downcast_ref::<IntervalDayTimeArray>()
        .ok_or_else(|| invalid("Expected IntervalDayTimeArray"))?;
    let mut raw = Vec::with_capacity(src.len() * 8);
    for value in src.values().iter() {
        raw.extend_from_slice(&value.days.to_le_bytes());
        raw.extend_from_slice(&value.milliseconds.to_le_bytes());
    }
    let out = FixedSizeBinaryArray::try_new(DAY_TIME_BYTES, raw.into(), src.nulls().cloned()).map_err(invalid)?;
    Ok(Arc::new(out))
}

fn store_month_day_nanos(array: &ArrayRef) -> Result<ArrayRef> {
    let src = array
        .as_any()
        .downcast_ref::<IntervalMonthDayNanoArray>()
        .ok_or_else(|| invalid("Expected IntervalMonthDayNanoArray"))?;
    let mut raw = Vec::with_capacity(src.len() * 16);
    for value in src.values().iter() {
        raw.extend_from_slice(&value.months.to_le_bytes());
        raw.extend_from_slice(&value.days.to_le_bytes());
        raw.extend_from_slice(&value.nanoseconds.to_le_bytes());
    }
    let out = FixedSizeBinaryArray::try_new(MONTH_DAY_NANO_BYTES, raw.into(), src.nulls().cloned()).map_err(invalid)?;
    Ok(Arc::new(out))
}

fn store_struct(children: &Fields, array: &ArrayRef) -> Result<ArrayRef> {
    let src = array
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| invalid("Expected StructArray"))?;
    let columns = if children.is_empty() {
        vec![Arc::new(NullArray::new(src.len())) as ArrayRef]
    } else {
        children
            .iter()
            .zip(src.columns())
            .map(|(child, column)| logical_array_to_physical(child, column))
            .collect::<Result<Vec<_>>>()?
    };
    let out = StructArray::try_new_with_length(physical_children(children)?, columns, src.nulls().cloned(), src.len())
        .map_err(invalid)?;
    Ok(Arc::new(out))
}

fn store_list(child: &FieldRef, array: &ArrayRef) -> Result<ArrayRef> {
    let src = array
        .as_any()
        .downcast_ref::<ListArray>()
        .ok_or_else(|| invalid("Expected ListArray"))?;
    let values = logical_array_to_physical(child, src.values())?;
    let out = ListArray::try_new(physical_child(child)?, src.offsets().clone(), values, src.nulls().cloned())
        .map_err(invalid)?;
    Ok(Arc::new(out))
}

fn store_fixed_list(child: &FieldRef, size: i32, array: &ArrayRef) -> Result<ArrayRef> {
    let src = array
        .as_any()
        .downcast_ref::<FixedSizeListArray>()
        .ok_or_else(|| invalid("Expected FixedSizeListArray"))?;
    let values = logical_array_to_physical(child, src.values())?;
    let out = FixedSizeListArray::try_new_with_length(
        physical_child(child)?,
        size,
        values,
        src.nulls().cloned(),
        src.len(),
    )
    .map_err(invalid)?;
    Ok(Arc::new(out))
}

fn store_map(entries_field: &FieldRef, sorted: bool, array: &ArrayRef) -> Result<ArrayRef> {
    let src = array
        .as_any()
        .downcast_ref::<MapArray>()
        .ok_or_else(|| invalid("Expected MapArray"))?;
    let entries: ArrayRef = Arc::new(src.entries().clone());
    let stored = logical_array_to_physical(entries_field, &entries)?;
    let stored = stored
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| invalid("Map entries must remain a StructArray"))?
        .clone();
    let out = MapArray::try_new(
        physical_child(entries_field)?,
        src.offsets().clone(),
        stored,
        src.nulls().cloned(),
        sorted,
    )
    .map_err(invalid)?;
    Ok(Arc::new(out))
}

fn store_union(legs: &UnionFields, mode: UnionMode, array: &ArrayRef) -> Result<ArrayRef> {
    refuse_sparse(mode)?;
    let src = array
        .as_any()
        .downcast_ref::<UnionArray>()
        .ok_or_else(|| invalid("Expected UnionArray"))?;
    let offsets = src
        .offsets()
        .ok_or_else(|| invalid("Dense UnionArray is missing offsets"))?;
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(legs.len() + 1);
    columns.push(Arc::new(Int8Array::new(src.type_ids().clone(), None)));
    for (type_id, leg) in legs.iter() {
        let values = logical_array_to_physical(leg, src.child(type_id))?;
        columns.push(scatter_leg(&values, leg, src.type_ids(), offsets, type_id)?);
    }
    let out = StructArray::try_new_with_length(tagged_fields(legs, mode)?, columns, None, src.len()).map_err(invalid)?;
    Ok(Arc::new(out))
}

/// The stored column of one leg, which is null in the rows of the others.
fn scatter_leg(values: &ArrayRef, leg: &Field, type_ids: &[i8], offsets: &[i32], type_id: i8) -> Result<ArrayRef> {
    let (rows, count) = leg_rows(type_ids, offsets, type_id, values.len(), "Dense union offset exceeds child length")?;
    if count == 0 {
        return Ok(new_null_array(logical_field_to_physical(leg)?.data_type(), rows.len()));
    }
    arrow_select::take::take(values.as_ref(), &Int32Array::from(rows), None).map_err(invalid)
}

fn physical_array_to_logical(logical_field: &Field, array: &ArrayRef) -> Result<ArrayRef> {
    if !needs_array_transform(logical_field)
        && !decimals::stored_as_binary(logical_field.data_type(), array.data_type())
    {
        return Ok(Arc::clone(array));
    }
    match logical_field.data_type() {
        data_type @ (DataType::Decimal32(_, _) | DataType::Decimal64(_, _) | DataType::Decimal128(_, _) | DataType::Decimal256(_, _)) => {
            decimals::from_stored(data_type, array)
        }
        DataType::Interval(unit) => read_interval(*unit, array),
        data_type => read_nested(data_type, array),
    }
}

fn read_nested(data_type: &DataType, array: &ArrayRef) -> Result<ArrayRef> {
    match data_type {
        DataType::Struct(children) => read_struct(children, array),
        DataType::List(child) => read_list(child, array),
        DataType::FixedSizeList(child, size) => read_fixed_list(child, *size, array),
        DataType::Map(entries, sorted) => read_map(entries, *sorted, array),
        DataType::Union(legs, UnionMode::Dense) => read_union(legs, array),
        DataType::Union(_, UnionMode::Sparse) => {
            Err(damaged("RTDB event batches only support dense Arrow unions"))
        }
        _ => Ok(Arc::clone(array)),
    }
}

fn read_interval(unit: IntervalUnit, array: &ArrayRef) -> Result<ArrayRef> {
    match unit {
        IntervalUnit::YearMonth => read_year_months(array),
        IntervalUnit::DayTime => read_day_times(array),
        IntervalUnit::MonthDayNano => read_month_day_nanos(array),
    }
}

fn read_year_months(array: &ArrayRef) -> Result<ArrayRef> {
    let src = array
        .as_any()
        .downcast_ref::<Int32Array>()
        .ok_or_else(|| damaged("Expected Int32Array for IntervalYearMonth"))?;
    Ok(Arc::new(IntervalYearMonthArray::new(src.values().clone(), src.nulls().cloned())))
}

/// The value that `read` finds in the bytes of each row, and `zero` in a null row.
fn read_rows<T: Copy>(src: &FixedSizeBinaryArray, zero: T, read: impl Fn(&[u8]) -> Result<T>) -> Result<Vec<T>> {
    (0..src.len())
        .map(|row| if src.is_null(row) { Ok(zero) } else { read(src.value(row)) })
        .collect()
}

fn read_day_time(mut bytes: &[u8]) -> Result<IntervalDayTime> {
    let days = interval_field(&mut bytes).map(i32::from_le_bytes)?;
    let milliseconds = interval_field(&mut bytes).map(i32::from_le_bytes)?;
    Ok(IntervalDayTime::new(days, milliseconds))
}

fn read_day_times(array: &ArrayRef) -> Result<ArrayRef> {
    let src = array
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .ok_or_else(|| damaged("Expected FixedSizeBinary(8) for IntervalDayTime"))?;
    if src.value_length() != DAY_TIME_BYTES {
        return Err(damaged("IntervalDayTime binary column must have width 8"));
    }
    let values = read_rows(src, IntervalDayTime::ZERO, read_day_time)?;
    Ok(Arc::new(IntervalDayTimeArray::new(ScalarBuffer::from(values), src.nulls().cloned())))
}

fn read_month_day_nano(mut bytes: &[u8]) -> Result<IntervalMonthDayNano> {
    let months = interval_field(&mut bytes).map(i32::from_le_bytes)?;
    let days = interval_field(&mut bytes).map(i32::from_le_bytes)?;
    let nanoseconds = interval_field(&mut bytes).map(i64::from_le_bytes)?;
    Ok(IntervalMonthDayNano::new(months, days, nanoseconds))
}

fn read_month_day_nanos(array: &ArrayRef) -> Result<ArrayRef> {
    let src = array
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .ok_or_else(|| damaged("Expected FixedSizeBinary(16) for IntervalMonthDayNano"))?;
    if src.value_length() != MONTH_DAY_NANO_BYTES {
        return Err(damaged("IntervalMonthDayNano binary column must have width 16"));
    }
    let values = read_rows(src, IntervalMonthDayNano::ZERO, read_month_day_nano)?;
    Ok(Arc::new(IntervalMonthDayNanoArray::new(ScalarBuffer::from(values), src.nulls().cloned())))
}

fn read_struct(children: &Fields, array: &ArrayRef) -> Result<ArrayRef> {
    let src = array
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| damaged("Expected StructArray"))?;
    if children.is_empty() {
        return Ok(Arc::new(StructArray::new_empty_fields(src.len(), src.nulls().cloned())));
    }
    if src.num_columns() != children.len() {
        return Err(damaged("Physical struct column count disagrees with logical schema"));
    }
    let columns = children
        .iter()
        .zip(src.columns())
        .map(|(child, column)| physical_array_to_logical(child, column))
        .collect::<Result<Vec<_>>>()?;
    let out = StructArray::try_new_with_length(children.clone(), columns, src.nulls().cloned(), src.len())
        .map_err(damaged)?;
    Ok(Arc::new(out))
}

fn read_list(child: &FieldRef, array: &ArrayRef) -> Result<ArrayRef> {
    let src = array
        .as_any()
        .downcast_ref::<ListArray>()
        .ok_or_else(|| damaged("Expected ListArray"))?;
    let values = physical_array_to_logical(child, src.values())?;
    let out = ListArray::try_new(Arc::clone(child), src.offsets().clone(), values, src.nulls().cloned())
        .map_err(damaged)?;
    Ok(Arc::new(out))
}

fn read_fixed_list(child: &FieldRef, size: i32, array: &ArrayRef) -> Result<ArrayRef> {
    let src = array
        .as_any()
        .downcast_ref::<FixedSizeListArray>()
        .ok_or_else(|| damaged("Expected FixedSizeListArray"))?;
    let values = physical_array_to_logical(child, src.values())?;
    let out = FixedSizeListArray::try_new_with_length(
        Arc::clone(child),
        size,
        values,
        src.nulls().cloned(),
        src.len(),
    )
    .map_err(damaged)?;
    Ok(Arc::new(out))
}

fn read_map(entries_field: &FieldRef, sorted: bool, array: &ArrayRef) -> Result<ArrayRef> {
    let src = array
        .as_any()
        .downcast_ref::<MapArray>()
        .ok_or_else(|| damaged("Expected MapArray"))?;
    let entries: ArrayRef = Arc::new(src.entries().clone());
    let decoded = physical_array_to_logical(entries_field, &entries)?;
    let decoded = decoded
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| damaged("Decoded map entries must be a StructArray"))?
        .clone();
    let out = MapArray::try_new(
        Arc::clone(entries_field),
        src.offsets().clone(),
        decoded,
        src.nulls().cloned(),
        sorted,
    )
    .map_err(damaged)?;
    Ok(Arc::new(out))
}

fn no_legs() -> Anomaly { damaged("Polymorphic union has no legs") }

fn next_offset(count: usize) -> Result<i32> {
    step::next_offset(count).ok_or_else(|| damaged("out of range integral type conversion attempted"))
}

/// The legs of a polymorphic union, by position and by type id.
struct UnionLegs {
    legs: Vec<(i8, FieldRef)>,
    position_by_id: [Option<usize>; 128],
    /// The leg that a row without a tag takes: the null one, or the first where no leg is null.
    fallback: usize,
}

impl UnionLegs {
    fn of(fields: &UnionFields) -> Result<Self> {
        let legs: Vec<(i8, FieldRef)> = fields.iter().map(|(id, field)| (id, Arc::clone(field))).collect();
        let fallback = legs.iter().position(|(_, field)| is_null(field)).unwrap_or(0);
        let mut position_by_id = [None; 128];
        for (position, (id, _)) in legs.iter().enumerate() {
            let slot = usize::try_from(*id).map_err(damaged)?;
            *position_by_id.get_mut(slot).ok_or_else(|| damaged("Polymorphic union type id out of range"))? = Some(position);
        }
        Ok(Self { legs, position_by_id, fallback })
    }

    fn position(&self, tag: i8) -> Result<usize> {
        usize::try_from(tag)
            .ok()
            .and_then(|slot| self.position_by_id.get(slot).copied().flatten())
            .ok_or_else(|| damaged(format!("Unknown polymorphic union tag {tag}")))
    }
}

fn is_null(field: &Field) -> bool { field.data_type() == &DataType::Null }

/// Which rows of a stored union take a leg.
#[derive(Clone)]
struct LegRows {
    count: usize,
    taken: Vec<bool>,
}

/// The type ids and offsets of a union as its rows are read, and the rows of each leg.
struct UnionRows<'a> {
    legs: &'a UnionLegs,
    type_ids: Vec<i8>,
    offsets: Vec<i32>,
    held: Vec<LegRows>,
    /// Whether a row without a tag points at the first row of a fallback leg that is not null.
    masked: bool,
}

impl<'a> UnionRows<'a> {
    fn new(legs: &'a UnionLegs, rows: usize) -> Self {
        Self {
            legs,
            type_ids: Vec::with_capacity(rows),
            offsets: Vec::with_capacity(rows),
            held: vec![LegRows { count: 0, taken: vec![false; rows] }; legs.legs.len()],
            masked: false,
        }
    }

    /// Reads a row with the tag `type_id`.
    fn tagged(&mut self, row: usize, type_id: i8) -> Result<()> {
        let leg = self.held.get_mut(self.legs.position(type_id)?).ok_or_else(no_legs)?;
        self.offsets.push(next_offset(leg.count)?);
        leg.count += 1;
        *leg.taken.get_mut(row).ok_or_else(|| damaged("Tagged union struct is shorter than its rows"))? = true;
        self.type_ids.push(type_id);
        Ok(())
    }

    /// Reads a row without a tag, which takes the fallback leg.
    fn untagged(&mut self) -> Result<()> {
        let (type_id, field) = self.legs.legs.get(self.legs.fallback).ok_or_else(no_legs)?;
        self.type_ids.push(*type_id);
        if !is_null(field) {
            self.masked = true;
            self.offsets.push(0);
            return Ok(());
        }
        let leg = self.held.get_mut(self.legs.fallback).ok_or_else(no_legs)?;
        self.offsets.push(next_offset(leg.count)?);
        leg.count += 1;
        Ok(())
    }

    fn into_array(self, src: &StructArray, fields: &UnionFields) -> Result<ArrayRef> {
        let mut children: Vec<ArrayRef> = Vec::with_capacity(self.held.len());
        for (position, ((_, leg), rows)) in self.legs.legs.iter().zip(self.held).enumerate() {
            let stands_in = position == self.legs.fallback && self.masked;
            children.push(read_leg(leg, rows, src.column(position + 1), stands_in)?);
        }
        let out = UnionArray::try_new(
            fields.clone(),
            ScalarBuffer::from(self.type_ids),
            Some(ScalarBuffer::from(self.offsets)),
            children,
        )
        .map_err(damaged)?;
        Ok(Arc::new(out))
    }
}

/// The values of one leg from its stored column, with one null where rows without a tag point at a leg without rows.
fn read_leg(leg: &Field, rows: LegRows, stored: &ArrayRef, stands_in: bool) -> Result<ArrayRef> {
    match step::leg_source(is_null(leg), rows.count, stored.len(), stands_in) {
        LegSource::Nulls => Ok(Arc::new(NullArray::new(rows.count))),
        LegSource::Empty => Ok(new_empty_array(leg.data_type())),
        LegSource::OneNull => Ok(new_null_array(leg.data_type(), 1)),
        LegSource::Whole => physical_array_to_logical(leg, stored),
        LegSource::Taken => {
            let taken = arrow_select::filter::filter(stored.as_ref(), &BooleanArray::from(rows.taken)).map_err(damaged)?;
            physical_array_to_logical(leg, &taken)
        }
    }
}

fn read_union(fields: &UnionFields, array: &ArrayRef) -> Result<ArrayRef> {
    let src = array
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| damaged("Expected tagged StructArray for polymorphic union"))?;
    if !step::is_tagged_width(src.num_columns(), fields.len()) {
        return Err(damaged("Tagged union struct column count disagrees with union legs"));
    }
    let tags = src
        .column(0)
        .as_any()
        .downcast_ref::<Int8Array>()
        .ok_or_else(|| damaged("Tagged union _tag column must be Int8"))?;
    if fields.is_empty() {
        return Err(no_legs());
    }
    let legs = UnionLegs::of(fields)?;
    let mut rows = UnionRows::new(&legs, src.len());
    for row in 0..src.len() {
        if src.is_null(row) || tags.is_null(row) {
            rows.untagged()?;
        } else {
            rows.tagged(row, tags.value(row))?;
        }
    }
    rows.into_array(src, fields)
}

/// The type ids, offsets and legs of a decoded op union.
type OpUnion = (Vec<i8>, Vec<i32>, Vec<ArrayRef>);

fn decode_op_column(
    op_codes: &Int8Array,
    phys_put: Option<&ArrayRef>,
    op_legs: &UnionFields,
    num_rows: usize,
) -> Result<ArrayRef> {
    if !step::is_op_column(op_codes.len(), op_codes.null_count(), num_rows) {
        return Err(damaged("Parquet _op column must be non-null and match row count"));
    }
    let (put_leg, has_redacted) = validate_op_legs(op_legs).map_err(damaged)?;
    let codes = op_codes.values();
    let (type_ids, offsets, children) = match &put_leg {
        Some(put) if codes.iter().all(|&code| code == OP_PUT) => only_puts(put, phys_put, has_redacted, num_rows)?,
        put => mixed_ops(codes, put.as_ref(), phys_put, has_redacted)?,
    };
    let union = UnionArray::try_new(
        op_legs.clone(),
        ScalarBuffer::from(type_ids),
        Some(ScalarBuffer::from(offsets)),
        children,
    )
    .map_err(damaged)?;
    Ok(Arc::new(union))
}

/// Fast path: every row is a put (`_op == 2`).
fn only_puts(put: &FieldRef, phys_put: Option<&ArrayRef>, has_redacted: bool, num_rows: usize) -> Result<OpUnion> {
    let offsets = (0..num_rows).map(next_offset).collect::<Result<Vec<_>>>()?;
    let mut children: Vec<ArrayRef> = vec![
        Arc::new(NullArray::new(0)),
        Arc::new(NullArray::new(0)),
        decode_put_struct(put, phys_put, None, num_rows)?,
    ];
    if has_redacted {
        children.push(Arc::new(NullArray::new(0)));
    }
    Ok((vec![OP_PUT; num_rows], offsets, children))
}

fn mixed_ops(
    codes: &[i8], put: Option<&FieldRef>, phys_put: Option<&ArrayRef>, has_redacted: bool,
) -> Result<OpUnion> {
    let mut type_ids = Vec::with_capacity(codes.len());
    let mut offsets = Vec::with_capacity(codes.len());
    let mut held = [0usize; 4];
    for &code in codes {
        let type_id = step::leg_of(code, put.is_some(), has_redacted).ok_or_else(|| unknown_op(code))?;
        let count = usize::try_from(type_id).ok().and_then(|leg| held.get_mut(leg)).ok_or_else(|| unknown_op(code))?;
        type_ids.push(type_id);
        offsets.push(next_offset(*count)?);
        *count += 1;
    }
    let [deletes, erases, third, last] = held;
    let mut children: Vec<ArrayRef> = vec![Arc::new(NullArray::new(deletes)), Arc::new(NullArray::new(erases))];
    if let Some(put) = put {
        let mask = codes.iter().map(|&code| code == OP_PUT).collect::<Vec<bool>>();
        children.push(decode_put_struct(put, phys_put, Some(&BooleanArray::from(mask)), third)?);
    }
    if has_redacted {
        children.push(Arc::new(NullArray::new(if put.is_some() { last } else { third })));
    }
    Ok((type_ids, offsets, children))
}

/// Why a stored op code names no leg of the schema.
fn unknown_op(code: i8) -> Anomaly {
    match code {
        OP_PUT => damaged("Parquet row has _op=put but schema has no put leg"),
        OP_REDACTED => damaged("Parquet row has _op=redacted but schema has no redacted leg"),
        other => damaged(format!("Unknown Parquet _op code: {other}")),
    }
}

fn decode_put_struct(
    put_field: &FieldRef,
    phys_put: Option<&ArrayRef>,
    put_mask: Option<&BooleanArray>,
    put_count: usize,
) -> Result<ArrayRef> {
    let DataType::Struct(logical_children) = put_field.data_type() else {
        return Err(damaged("Put leg must be a Struct"));
    };
    if logical_children.is_empty() {
        return Ok(Arc::new(StructArray::new_empty_fields(put_count, None)));
    }
    if put_count == 0 {
        return Ok(new_empty_array(put_field.data_type()));
    }
    let phys_put = phys_put.ok_or_else(|| damaged("Decoded Parquet batch is missing _put column"))?;
    let filtered: ArrayRef = match put_mask {
        Some(mask) => arrow_select::filter::filter(phys_put.as_ref(), mask).map_err(damaged)?,
        None => Arc::clone(phys_put),
    };
    let phys_struct = filtered
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| damaged("Decoded _put column must be a StructArray"))?;
    if phys_struct.null_count() != 0 {
        return Err(damaged("A put row in Parquet has a null _put payload"));
    }
    let same_fields = phys_struct.fields() == logical_children;
    if step::is_logical_put(needs_array_transform(put_field), phys_struct.nulls().is_some(), same_fields) {
        // Zero-copy fast path: no child requires logical reconstruction and the struct has no null bitmap.
        return Ok(filtered);
    }
    let columns = put_columns(logical_children, phys_struct)?;
    let out = StructArray::try_new_with_length(logical_children.clone(), columns, None, put_count).map_err(damaged)?;
    Ok(Arc::new(out))
}

/// The logical column of each child, which the stored struct holds under its name.
fn put_columns(logical_children: &Fields, stored: &StructArray) -> Result<Vec<ArrayRef>> {
    logical_children
        .iter()
        .map(|child| {
            let column = stored.column_by_name(child.name()).ok_or_else(|| {
                damaged(format!(
                    "Decoded Parquet _put struct is missing projected column {}",
                    child.name()
                ))
            })?;
            physical_array_to_logical(child, column)
        })
        .collect()
}
