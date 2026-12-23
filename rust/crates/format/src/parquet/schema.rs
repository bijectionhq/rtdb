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
//! The exact logical Arrow schema (including all `rtdb_value::logical::LogicalType` extension metadata)
//! is persisted under Parquet file key-value metadata `rtdb.logical_schema`.

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BooleanArray, FixedSizeBinaryArray, FixedSizeListArray, Int8Array, Int32Array,
    IntervalDayTimeArray, IntervalMonthDayNanoArray, IntervalYearMonthArray, ListArray, MapArray,
    NullArray, RecordBatch, RecordBatchOptions, RunArray, StructArray, UnionArray,
    PrimitiveArray,
    builder::FixedSizeBinaryBuilder,
    cast::AsArray,
    new_empty_array, new_null_array,
    types::{
        ArrowPrimitiveType, Decimal128Type, Decimal256Type, Decimal32Type, Decimal64Type, DecimalType,
        Int16Type, Int32Type, Int64Type, IntervalDayTime, IntervalMonthDayNano,
    },
};
use arrow_buffer::{NullBuffer, ScalarBuffer, i256};
use arrow_schema::{
    DataType, Field, FieldRef, Fields, IntervalUnit, Schema, SchemaRef, UnionFields, UnionMode,
};
use parquet::{
    arrow::ProjectionMask,
    file::metadata::ParquetMetaData,
    schema::types::SchemaDescriptor,
};
use rtdb_columnar::IidView;
use rtdb_value::error::Result;

use crate::batch::EventBatch;
use crate::field;

use super::{
    OP_DELETE, OP_ERASE, OP_PUT, OP_REDACTED, PHYSICAL_EMPTY_STRUCT_FIELD, PHYSICAL_OP_FIELD,
    PHYSICAL_PUT_FIELD, PHYSICAL_TAG_FIELD, RTDB_LOGICAL_SCHEMA_META_KEY, invalid,
};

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

        let mut physical_fields: Vec<FieldRef> =
            Vec::with_capacity(logical_schema.fields().len() + usize::from(put_logical_field.is_some()));
        for field in logical_schema.fields() {
            if field.name() == "op" {
                physical_fields.push(Arc::new(Field::new(PHYSICAL_OP_FIELD, DataType::Int8, false)));
                if let Some(put_field) = &put_logical_field {
                    let phys_put = logical_field_to_physical(put_field)?
                        .with_name(PHYSICAL_PUT_FIELD)
                        .with_nullable(true);
                    physical_fields.push(Arc::new(phys_put));
                }
            } else if field.name() == "_iid" {
                physical_fields.push(Arc::new(Field::new(
                    "_iid",
                    DataType::FixedSizeBinary(16),
                    false,
                )));
            } else {
                physical_fields.push(Arc::new(logical_field_to_physical(field)?));
            }
        }
        let physical_schema = Arc::new(Schema::new_with_metadata(
            physical_fields,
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
                invalid(format!(
                    "Parquet event file is missing {RTDB_LOGICAL_SCHEMA_META_KEY} metadata"
                ))
            })?;
        let parsed: Schema = serde_json::from_str(json).map_err(invalid)?;
        Ok((Self::from_logical_schema(&parsed)?, json.len()))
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
            .filter(|child| (include_id && child.name() == "_id") || put_columns.contains(child.name()))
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
        let projected_op_legs = build_op_union_fields(Some(projected_put), self.has_redacted)?;
        let op_field = self.logical_schema.field(self.op_column_index);
        let projected_op = Arc::new(
            op_field
                .as_ref()
                .clone()
                .with_data_type(DataType::Union(projected_op_legs, UnionMode::Dense)),
        );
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
        let mut leaves = Vec::with_capacity(parquet_schema.num_columns());
        for (leaf_idx, col) in parquet_schema.columns().iter().enumerate() {
            let parts = col.path().parts();
            if parts.first().map(String::as_str) != Some(PHYSICAL_PUT_FIELD) {
                leaves.push(leaf_idx);
            } else if let Some(child_name) = parts.get(1)
                && ((include_id && child_name == "_id") || put_columns.contains(child_name))
            {
                leaves.push(leaf_idx);
            }
        }
        ProjectionMask::leaves(parquet_schema, leaves)
    }

    /// Encodes a validated logical `EventBatch` `RecordBatch` into its physical Parquet `RecordBatch`.
    pub(crate) fn encode_batch(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        EventBatch::new(batch.clone())?;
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
            let column = batch.column(index);
            if logical_field.name() == "_iid" {
                phys_columns.push(expand_iid_array(column)?);
            } else if logical_field.name() == "op" {
                let (op_col, put_col) = self.encode_op_column(column, num_rows)?;
                phys_columns.push(op_col);
                if let Some(put_col) = put_col {
                    phys_columns.push(put_col);
                }
            } else {
                phys_columns.push(logical_array_to_physical(logical_field, column)?);
            }
        }

        let options = RecordBatchOptions::new().with_row_count(Some(num_rows));
        RecordBatch::try_new_with_options(
            Arc::clone(&self.physical_schema),
            phys_columns,
            &options,
        )
        .map_err(invalid)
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
                    .map_err(|_| invalid("Decoded Parquet batch is missing _op column"))?;
                let op_codes = physical_batch
                    .column(op_idx)
                    .as_any()
                    .downcast_ref::<Int8Array>()
                    .ok_or_else(|| invalid("Parquet _op column must be Int8"))?;
                let phys_put = phys_schema
                    .index_of(PHYSICAL_PUT_FIELD)
                    .ok()
                    .map(|idx| physical_batch.column(idx));
                let DataType::Union(op_legs, UnionMode::Dense) = logical_field.data_type() else {
                    return Err(invalid("Target op column must be a dense union"));
                };
                let union_array = decode_op_column(op_codes, phys_put, op_legs, num_rows)?;
                logical_columns.push(union_array);
            } else {
                let phys_idx = phys_schema.index_of(logical_field.name()).map_err(|_| {
                    invalid(format!(
                        "Decoded Parquet batch is missing required column {}",
                        logical_field.name()
                    ))
                })?;
                let phys_col = physical_batch.column(phys_idx);
                logical_columns.push(physical_array_to_logical(logical_field, phys_col)?);
            }
        }

        let options = RecordBatchOptions::new().with_row_count(Some(num_rows));
        RecordBatch::try_new_with_options(target_schema, logical_columns, &options).map_err(invalid)
    }

    fn encode_op_column(
        &self,
        column: &ArrayRef,
        num_rows: usize,
    ) -> Result<(ArrayRef, Option<ArrayRef>)> {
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

        let mut tag_map = [None::<i8>; 128];
        let mut put_tag = None;
        for (id, field) in legs.iter() {
            let canonical = match field.name().as_str() {
                "delete" => OP_DELETE,
                "erase" => OP_ERASE,
                "put" => {
                    put_tag = Some(id);
                    OP_PUT
                }
                "redacted" => OP_REDACTED,
                other => return Err(invalid(format!("Unknown event operation leg: {other}"))),
            };
            let idx = usize::try_from(id).map_err(invalid)?;
            *tag_map.get_mut(idx).ok_or_else(|| invalid("Event operation type id out of range"))? = Some(canonical);
        }

        if union.len() != num_rows { return Err(invalid("Event op column length disagrees with its batch")); }
        let type_ids = union.type_ids();
        let mut op_codes = Vec::with_capacity(num_rows);
        let mut all_puts_identity = self.put_logical_field.is_some();
        for (row, (&raw_id, &offset)) in type_ids.iter().zip(offsets.iter()).enumerate() {
            let canonical = usize::try_from(raw_id)
                .ok()
                .and_then(|idx| tag_map.get(idx).copied().flatten())
                .ok_or_else(|| invalid(format!("Invalid event operation type id {raw_id}")))?;
            if canonical != OP_PUT || i32::try_from(row).ok() != Some(offset) {
                all_puts_identity = false;
            }
            op_codes.push(canonical);
        }

        let op_array: ArrayRef = Arc::new(Int8Array::from(op_codes));

        let Some(put_logical_field) = &self.put_logical_field else {
            return Ok((op_array, None));
        };
        let put_tag = put_tag.ok_or_else(|| {
            invalid("Event batch is missing put leg declared by Parquet writer schema")
        })?;
        let put_child = union.child(put_tag);
        let phys_put_dense = logical_array_to_physical(put_logical_field, put_child)?;
        let phys_put_struct = phys_put_dense
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| invalid("Physical put leg must be a StructArray"))?;

        if all_puts_identity && phys_put_struct.len() == num_rows && phys_put_struct.null_count() == 0 {
            // Fast path: every row is a put with identity offsets — zero payload copy.
            return Ok((op_array, Some(phys_put_dense)));
        }

        let phys_fields = phys_put_struct.fields().clone();
        let mut put_indices: Vec<Option<i32>> = Vec::with_capacity(num_rows);
        let mut put_validity: Vec<bool> = Vec::with_capacity(num_rows);
        let mut put_count = 0usize;
        for (&type_id, &offset) in type_ids.iter().zip(offsets.iter()) {
            if type_id == put_tag {
                if offset < 0 || (offset as usize) >= phys_put_struct.len() {
                    return Err(invalid("Put union offset exceeds put struct length"));
                }
                put_indices.push(Some(offset));
                put_validity.push(true);
                put_count += 1;
            } else {
                put_indices.push(None);
                put_validity.push(false);
            }
        }

        let scattered_cols: Vec<ArrayRef> = if put_count == 0 {
            phys_fields
                .iter()
                .map(|field| new_null_array(field.data_type(), num_rows))
                .collect()
        } else {
            let indices = Int32Array::from(put_indices);
            phys_put_struct
                .columns()
                .iter()
                .map(|col| arrow_select::take::take(col.as_ref(), &indices, None).map_err(invalid))
                .collect::<Result<Vec<_>>>()?
        };

        let nulls = (put_count < num_rows).then(|| NullBuffer::from(put_validity));
        let scattered =
            StructArray::try_new_with_length(phys_fields, scattered_cols, nulls, num_rows)
                .map_err(invalid)?;
        Ok((op_array, Some(Arc::new(scattered))))
    }
}

fn validate_op_legs(legs: &UnionFields) -> Result<(Option<FieldRef>, bool)> {
    let mut iter = legs.iter().peekable();
    for (tag, name) in [(0, "delete"), (1, "erase")] {
        if !iter
            .next()
            .is_some_and(|(id, field)| id == tag && field.name() == name && field.data_type() == &DataType::Null)
        {
            return Err(invalid("Event op union must start with delete(0) and erase(1)"));
        }
    }
    let mut next_tag = 2i8;
    let put = if let Some((id, field)) = iter.next_if(|(_, field)| field.name() == "put") {
        if id != next_tag || !matches!(field.data_type(), DataType::Struct(_)) {
            return Err(invalid("Put leg must use tag 2 with a Struct data type"));
        }
        next_tag += 1;
        Some(Arc::clone(field))
    } else {
        None
    };
    let has_redacted = match iter.next() {
        Some((id, field)) => {
            if id != next_tag || field.name() != "redacted" || field.data_type() != &DataType::Null || iter.next().is_some() {
                return Err(invalid("Final event op leg must be redacted with Null payload"));
            }
            true
        }
        None => false,
    };
    Ok((put, has_redacted))
}

fn build_op_union_fields(put_leg: Option<FieldRef>, has_redacted: bool) -> Result<UnionFields> {
    let mut ids = vec![0i8, 1];
    let mut fields: Vec<FieldRef> = vec![
        Arc::new(Field::new("delete", DataType::Null, true)),
        Arc::new(Field::new("erase", DataType::Null, true)),
    ];
    let mut next_tag = 2i8;
    if let Some(put) = put_leg {
        ids.push(next_tag);
        fields.push(put);
        next_tag += 1;
    }
    if has_redacted {
        ids.push(next_tag);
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
            Ok(inner
                .with_name(field.name().clone())
                .with_nullable(field.is_nullable() || values.is_nullable())
                .with_metadata(field.metadata().clone()))
        }
        DataType::Struct(children) => {
            let children = children
                .iter()
                .map(|c| normalize_field(c).map(Arc::new))
                .collect::<Result<Vec<_>>>()?;
            Ok(field
                .clone()
                .with_data_type(DataType::Struct(Fields::from(children))))
        }
        DataType::List(child) => Ok(field
            .clone()
            .with_data_type(DataType::List(Arc::new(normalize_field(child)?)))),
        DataType::FixedSizeList(child, size) => Ok(field
            .clone()
            .with_data_type(DataType::FixedSizeList(Arc::new(normalize_field(child)?), *size))),
        DataType::Map(entries, sorted) => Ok(field
            .clone()
            .with_data_type(DataType::Map(Arc::new(normalize_field(entries)?), *sorted))),
        DataType::Union(legs, UnionMode::Dense) => {
            let mut ids = Vec::with_capacity(legs.len());
            let mut fields = Vec::with_capacity(legs.len());
            for (id, leg) in legs.iter() {
                ids.push(id);
                fields.push(Arc::new(normalize_field(leg)?));
            }
            let normalized_legs = UnionFields::try_new(ids, fields).map_err(invalid)?;
            Ok(field
                .clone()
                .with_data_type(DataType::Union(normalized_legs, UnionMode::Dense)))
        }
        DataType::Union(_, UnionMode::Sparse) => {
            Err(invalid("RTDB event batches only support dense Arrow unions"))
        }
        _ => Ok(field.clone()),
    }
}

/// The byte width of a decimal whose parameters Parquet cannot declare, or nothing for any other type.
///
/// Parquet takes a scale from zero through the precision, and sizes its column by the precision.
/// A stored precision of one also stands for a precision that Arrow cannot hold, whose coefficients
/// need the full width.
fn undeclared_decimal_width(data_type: &DataType) -> Option<i32> {
    let (precision, scale, digits, width) = match data_type {
        DataType::Decimal32(precision, scale) => (*precision, *scale, Decimal32Type::MAX_PRECISION, 4),
        DataType::Decimal64(precision, scale) => (*precision, *scale, Decimal64Type::MAX_PRECISION, 8),
        DataType::Decimal128(precision, scale) => (*precision, *scale, Decimal128Type::MAX_PRECISION, 16),
        DataType::Decimal256(precision, scale) => (*precision, *scale, Decimal256Type::MAX_PRECISION, 32),
        _ => return None,
    };
    let declared = (2..=digits).contains(&precision)
        && u8::try_from(scale).is_ok_and(|scale| scale <= precision);
    (!declared).then_some(width)
}

fn coefficients_to_binary<T: DecimalType, const N: usize>(
    array: &ArrayRef,
    bytes: fn(T::Native) -> [u8; N],
) -> Result<ArrayRef> {
    let src = array
        .as_primitive_opt::<T>()
        .ok_or_else(|| invalid("Decimal column disagrees with its declared width"))?;
    let raw: Vec<u8> = src.values().iter().flat_map(|value| bytes(*value)).collect();
    let width = i32::try_from(N).map_err(invalid)?;
    let out = FixedSizeBinaryArray::try_new(width, raw.into(), src.nulls().cloned()).map_err(invalid)?;
    Ok(Arc::new(out))
}

fn binary_to_coefficients<T: DecimalType, const N: usize>(
    data_type: &DataType,
    array: &ArrayRef,
    read: fn([u8; N]) -> T::Native,
) -> Result<ArrayRef> {
    // A column of precision one may be stored as a Parquet decimal.
    if array.data_type() == data_type {
        return Ok(Arc::clone(array));
    }
    let src = array
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .ok_or_else(|| invalid("Expected fixed-size binary decimal coefficients"))?;
    let mut values = Vec::with_capacity(src.len());
    for row in 0..src.len() {
        if src.is_null(row) {
            values.push(<T as ArrowPrimitiveType>::default_value());
        } else {
            let coefficient = <[u8; N]>::try_from(src.value(row))
                .map_err(|_| invalid("Decimal coefficient disagrees with its declared width"))?;
            values.push(read(coefficient));
        }
    }
    let out = PrimitiveArray::<T>::try_new(ScalarBuffer::from(values), src.nulls().cloned())
        .map_err(invalid)?;
    Ok(Arc::new(out.with_data_type(data_type.clone())))
}

fn logical_field_to_physical(field: &Field) -> Result<Field> {
    if let Some(width) = undeclared_decimal_width(field.data_type()) {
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
        DataType::Interval(IntervalUnit::YearMonth) => {
            Ok(field.clone().with_data_type(DataType::Int32))
        }
        DataType::Interval(IntervalUnit::DayTime) => {
            Ok(field.clone().with_data_type(DataType::FixedSizeBinary(8)))
        }
        DataType::Interval(IntervalUnit::MonthDayNano) => {
            Ok(field.clone().with_data_type(DataType::FixedSizeBinary(16)))
        }
        DataType::Struct(children) => {
            if children.is_empty() {
                let placeholder =
                    Arc::new(Field::new(PHYSICAL_EMPTY_STRUCT_FIELD, DataType::Null, true));
                Ok(field
                    .clone()
                    .with_data_type(DataType::Struct(Fields::from(vec![placeholder]))))
            } else {
                let phys_children = children
                    .iter()
                    .map(|c| logical_field_to_physical(c).map(Arc::new))
                    .collect::<Result<Vec<_>>>()?;
                Ok(field
                    .clone()
                    .with_data_type(DataType::Struct(Fields::from(phys_children))))
            }
        }
        DataType::List(child) => Ok(field
            .clone()
            .with_data_type(DataType::List(Arc::new(logical_field_to_physical(child)?)))),
        DataType::FixedSizeList(child, size) => Ok(field.clone().with_data_type(
            DataType::FixedSizeList(Arc::new(logical_field_to_physical(child)?), *size),
        )),
        DataType::Map(entries, sorted) => Ok(field.clone().with_data_type(DataType::Map(
            Arc::new(logical_field_to_physical(entries)?),
            *sorted,
        ))),
        DataType::Union(legs, UnionMode::Dense) => {
            let mut tagged_fields: Vec<FieldRef> = Vec::with_capacity(legs.len() + 1);
            tagged_fields.push(Arc::new(Field::new(PHYSICAL_TAG_FIELD, DataType::Int8, true)));
            for (idx, (_id, leg_field)) in legs.iter().enumerate() {
                let phys_leg = logical_field_to_physical(leg_field)?
                    .with_name(format!("v{idx}"))
                    .with_nullable(true);
                tagged_fields.push(Arc::new(phys_leg));
            }
            Ok(field
                .clone()
                .with_data_type(DataType::Struct(Fields::from(tagged_fields))))
        }
        DataType::Union(_, UnionMode::Sparse) => {
            Err(invalid("RTDB event batches only support dense Arrow unions"))
        }
        _ => Ok(field.clone()),
    }
}

fn needs_array_transform(data_type: &DataType) -> bool {
    match data_type {
        DataType::Union(_, _)
        | DataType::RunEndEncoded(_, _)
        | DataType::Interval(_) => true,
        DataType::Struct(children) => {
            children.is_empty()
                || children
                    .iter()
                    .any(|c| needs_array_transform(c.data_type()) || (!c.is_nullable() && c.data_type() == &DataType::Null))
        }
        DataType::List(child) | DataType::FixedSizeList(child, _) | DataType::Map(child, _) => {
            needs_array_transform(child.data_type())
                || (!child.is_nullable() && child.data_type() == &DataType::Null)
        }
        _ => undeclared_decimal_width(data_type).is_some(),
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

fn expand_run_end_array(array: &ArrayRef) -> Result<ArrayRef> {
    let DataType::RunEndEncoded(ends_field, _) = array.data_type() else {
        return Ok(Arc::clone(array));
    };
    let (values, indices): (&ArrayRef, Vec<i32>) = match ends_field.data_type() {
        DataType::Int16 => {
            let run = array
                .as_any()
                .downcast_ref::<RunArray<Int16Type>>()
                .ok_or_else(|| invalid("RunArray<Int16Type> downcast failed"))?;
            let indices = (0..run.len())
                .map(|row| i32::try_from(run.get_physical_index(row)).map_err(invalid))
                .collect::<Result<Vec<_>>>()?;
            (run.values(), indices)
        }
        DataType::Int32 => {
            let run = array
                .as_any()
                .downcast_ref::<RunArray<Int32Type>>()
                .ok_or_else(|| invalid("RunArray<Int32Type> downcast failed"))?;
            let indices = (0..run.len())
                .map(|row| i32::try_from(run.get_physical_index(row)).map_err(invalid))
                .collect::<Result<Vec<_>>>()?;
            (run.values(), indices)
        }
        DataType::Int64 => {
            let run = array
                .as_any()
                .downcast_ref::<RunArray<Int64Type>>()
                .ok_or_else(|| invalid("RunArray<Int64Type> downcast failed"))?;
            let indices = (0..run.len())
                .map(|row| i32::try_from(run.get_physical_index(row)).map_err(invalid))
                .collect::<Result<Vec<_>>>()?;
            (run.values(), indices)
        }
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
    field::array(bytes).ok_or_else(|| invalid("Interval binary value is shorter than its fields"))
}

fn logical_array_to_physical(logical_field: &Field, array: &ArrayRef) -> Result<ArrayRef> {
    if matches!(array.data_type(), DataType::RunEndEncoded(_, _)) {
        let expanded = expand_run_end_array(array)?;
        return logical_array_to_physical(logical_field, &expanded);
    }
    if !needs_array_transform(logical_field.data_type()) {
        return Ok(Arc::clone(array));
    }
    match logical_field.data_type() {
        DataType::Decimal32(_, _) => coefficients_to_binary::<Decimal32Type, 4>(array, i32::to_le_bytes),
        DataType::Decimal64(_, _) => coefficients_to_binary::<Decimal64Type, 8>(array, i64::to_le_bytes),
        DataType::Decimal128(_, _) => coefficients_to_binary::<Decimal128Type, 16>(array, i128::to_le_bytes),
        DataType::Decimal256(_, _) => coefficients_to_binary::<Decimal256Type, 32>(array, i256::to_le_bytes),
        DataType::Interval(IntervalUnit::YearMonth) => {
            let src = array
                .as_any()
                .downcast_ref::<IntervalYearMonthArray>()
                .ok_or_else(|| invalid("Expected IntervalYearMonthArray"))?;
            Ok(Arc::new(Int32Array::new(
                src.values().clone(),
                src.nulls().cloned(),
            )))
        }
        DataType::Interval(IntervalUnit::DayTime) => {
            let src = array
                .as_any()
                .downcast_ref::<IntervalDayTimeArray>()
                .ok_or_else(|| invalid("Expected IntervalDayTimeArray"))?;
            let mut raw = Vec::with_capacity(src.len() * 8);
            for value in src.values().iter() {
                raw.extend_from_slice(&value.days.to_le_bytes());
                raw.extend_from_slice(&value.milliseconds.to_le_bytes());
            }
            let out = FixedSizeBinaryArray::try_new(8, raw.into(), src.nulls().cloned())
                .map_err(invalid)?;
            Ok(Arc::new(out))
        }
        DataType::Interval(IntervalUnit::MonthDayNano) => {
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
            let out = FixedSizeBinaryArray::try_new(16, raw.into(), src.nulls().cloned())
                .map_err(invalid)?;
            Ok(Arc::new(out))
        }
        DataType::Struct(children) => {
            let src = array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| invalid("Expected StructArray"))?;
            if children.is_empty() {
                let placeholder_field =
                    Arc::new(Field::new(PHYSICAL_EMPTY_STRUCT_FIELD, DataType::Null, true));
                let placeholder_array: ArrayRef = Arc::new(NullArray::new(src.len()));
                let out = StructArray::try_new_with_length(
                    Fields::from(vec![placeholder_field]),
                    vec![placeholder_array],
                    src.nulls().cloned(),
                    src.len(),
                )
                .map_err(invalid)?;
                return Ok(Arc::new(out));
            }
            let mut phys_fields = Vec::with_capacity(children.len());
            let mut phys_cols = Vec::with_capacity(children.len());
            for (child_field, child_array) in children.iter().zip(src.columns()) {
                phys_fields.push(Arc::new(logical_field_to_physical(child_field)?));
                phys_cols.push(logical_array_to_physical(child_field, child_array)?);
            }
            let out = StructArray::try_new_with_length(
                Fields::from(phys_fields),
                phys_cols,
                src.nulls().cloned(),
                src.len(),
            )
            .map_err(invalid)?;
            Ok(Arc::new(out))
        }
        DataType::List(child_field) => {
            let src = array
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| invalid("Expected ListArray"))?;
            let phys_child_field = Arc::new(logical_field_to_physical(child_field)?);
            let phys_values = logical_array_to_physical(child_field, src.values())?;
            let out = ListArray::try_new(
                phys_child_field,
                src.offsets().clone(),
                phys_values,
                src.nulls().cloned(),
            )
            .map_err(invalid)?;
            Ok(Arc::new(out))
        }
        DataType::FixedSizeList(child_field, size) => {
            let src = array
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| invalid("Expected FixedSizeListArray"))?;
            let phys_child_field = Arc::new(logical_field_to_physical(child_field)?);
            let phys_values = logical_array_to_physical(child_field, src.values())?;
            let out = FixedSizeListArray::try_new(
                phys_child_field,
                *size,
                phys_values,
                src.nulls().cloned(),
            )
            .map_err(invalid)?;
            Ok(Arc::new(out))
        }
        DataType::Map(entries_field, sorted) => {
            let src = array
                .as_any()
                .downcast_ref::<MapArray>()
                .ok_or_else(|| invalid("Expected MapArray"))?;
            let phys_entries_field = Arc::new(logical_field_to_physical(entries_field)?);
            let entries_arc: ArrayRef = Arc::new(src.entries().clone());
            let phys_entries = logical_array_to_physical(entries_field, &entries_arc)?;
            let phys_entries_struct = phys_entries
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| invalid("Map entries must remain a StructArray"))?
                .clone();
            let out = MapArray::try_new(
                phys_entries_field,
                src.offsets().clone(),
                phys_entries_struct,
                src.nulls().cloned(),
                *sorted,
            )
            .map_err(invalid)?;
            Ok(Arc::new(out))
        }
        DataType::Union(legs, UnionMode::Dense) => {
            let src = array
                .as_any()
                .downcast_ref::<UnionArray>()
                .ok_or_else(|| invalid("Expected UnionArray"))?;
            let offsets = src
                .offsets()
                .ok_or_else(|| invalid("Dense UnionArray is missing offsets"))?;
            let type_ids = src.type_ids();
            let len = src.len();

            let mut tagged_fields: Vec<FieldRef> = Vec::with_capacity(legs.len() + 1);
            let mut tagged_cols: Vec<ArrayRef> = Vec::with_capacity(legs.len() + 1);
            tagged_fields.push(Arc::new(Field::new(PHYSICAL_TAG_FIELD, DataType::Int8, true)));
            tagged_cols.push(Arc::new(Int8Array::new(type_ids.clone(), None)));

            for (idx, (type_id, leg_field)) in legs.iter().enumerate() {
                let phys_leg_field = logical_field_to_physical(leg_field)?
                    .with_name(format!("v{idx}"))
                    .with_nullable(true);
                let phys_child = logical_array_to_physical(leg_field, src.child(type_id))?;

                let mut take_indices: Vec<Option<i32>> = Vec::with_capacity(len);
                let mut count = 0usize;
                for (&row_id, &offset) in type_ids.iter().zip(offsets.iter()) {
                    if row_id == type_id {
                        if offset < 0 || (offset as usize) >= phys_child.len() {
                            return Err(invalid("Dense union offset exceeds child length"));
                        }
                        take_indices.push(Some(offset));
                        count += 1;
                    } else {
                        take_indices.push(None);
                    }
                }

                let scattered: ArrayRef = if count == 0 {
                    new_null_array(phys_leg_field.data_type(), len)
                } else {
                    let indices = Int32Array::from(take_indices);
                    arrow_select::take::take(phys_child.as_ref(), &indices, None)
                        .map_err(invalid)?
                };
                tagged_fields.push(Arc::new(phys_leg_field));
                tagged_cols.push(scattered);
            }

            let out = StructArray::try_new_with_length(
                Fields::from(tagged_fields),
                tagged_cols,
                None,
                len,
            )
            .map_err(invalid)?;
            Ok(Arc::new(out))
        }
        DataType::Union(_, UnionMode::Sparse) => {
            Err(invalid("RTDB event batches only support dense Arrow unions"))
        }
        _ => Ok(Arc::clone(array)),
    }
}

fn physical_array_to_logical(logical_field: &Field, array: &ArrayRef) -> Result<ArrayRef> {
    if !needs_array_transform(logical_field.data_type()) {
        return Ok(Arc::clone(array));
    }
    match logical_field.data_type() {
        data_type @ DataType::Decimal32(_, _) => {
            binary_to_coefficients::<Decimal32Type, 4>(data_type, array, i32::from_le_bytes)
        }
        data_type @ DataType::Decimal64(_, _) => {
            binary_to_coefficients::<Decimal64Type, 8>(data_type, array, i64::from_le_bytes)
        }
        data_type @ DataType::Decimal128(_, _) => {
            binary_to_coefficients::<Decimal128Type, 16>(data_type, array, i128::from_le_bytes)
        }
        data_type @ DataType::Decimal256(_, _) => {
            binary_to_coefficients::<Decimal256Type, 32>(data_type, array, i256::from_le_bytes)
        }
        DataType::Interval(IntervalUnit::YearMonth) => {
            let src = array
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| invalid("Expected Int32Array for IntervalYearMonth"))?;
            Ok(Arc::new(IntervalYearMonthArray::new(
                src.values().clone(),
                src.nulls().cloned(),
            )))
        }
        DataType::Interval(IntervalUnit::DayTime) => {
            let src = array
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .ok_or_else(|| invalid("Expected FixedSizeBinary(8) for IntervalDayTime"))?;
            if src.value_length() != 8 {
                return Err(invalid("IntervalDayTime binary column must have width 8"));
            }
            let mut values = Vec::with_capacity(src.len());
            for row in 0..src.len() {
                if src.is_null(row) {
                    values.push(IntervalDayTime::ZERO);
                } else {
                    let mut bytes = src.value(row);
                    let days = interval_field(&mut bytes).map(i32::from_le_bytes)?;
                    let milliseconds = interval_field(&mut bytes).map(i32::from_le_bytes)?;
                    values.push(IntervalDayTime::new(days, milliseconds));
                }
            }
            Ok(Arc::new(IntervalDayTimeArray::new(
                ScalarBuffer::from(values),
                src.nulls().cloned(),
            )))
        }
        DataType::Interval(IntervalUnit::MonthDayNano) => {
            let src = array
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .ok_or_else(|| invalid("Expected FixedSizeBinary(16) for IntervalMonthDayNano"))?;
            if src.value_length() != 16 {
                return Err(invalid("IntervalMonthDayNano binary column must have width 16"));
            }
            let mut values = Vec::with_capacity(src.len());
            for row in 0..src.len() {
                if src.is_null(row) {
                    values.push(IntervalMonthDayNano::ZERO);
                } else {
                    let mut bytes = src.value(row);
                    let months = interval_field(&mut bytes).map(i32::from_le_bytes)?;
                    let days = interval_field(&mut bytes).map(i32::from_le_bytes)?;
                    let nanoseconds = interval_field(&mut bytes).map(i64::from_le_bytes)?;
                    values.push(IntervalMonthDayNano::new(months, days, nanoseconds));
                }
            }
            Ok(Arc::new(IntervalMonthDayNanoArray::new(
                ScalarBuffer::from(values),
                src.nulls().cloned(),
            )))
        }
        DataType::Struct(logical_children) => {
            let src = array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| invalid("Expected StructArray"))?;
            if logical_children.is_empty() {
                return Ok(Arc::new(StructArray::new_empty_fields(
                    src.len(),
                    src.nulls().cloned(),
                )));
            }
            if src.num_columns() != logical_children.len() {
                return Err(invalid("Physical struct column count disagrees with logical schema"));
            }
            let cols = logical_children
                .iter()
                .zip(src.columns())
                .map(|(child_field, child_array)| physical_array_to_logical(child_field, child_array))
                .collect::<Result<Vec<_>>>()?;
            let out = StructArray::try_new_with_length(
                logical_children.clone(),
                cols,
                src.nulls().cloned(),
                src.len(),
            )
            .map_err(invalid)?;
            Ok(Arc::new(out))
        }
        DataType::List(child_field) => {
            let src = array
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| invalid("Expected ListArray"))?;
            let logical_values = physical_array_to_logical(child_field, src.values())?;
            let out = ListArray::try_new(
                Arc::clone(child_field),
                src.offsets().clone(),
                logical_values,
                src.nulls().cloned(),
            )
            .map_err(invalid)?;
            Ok(Arc::new(out))
        }
        DataType::FixedSizeList(child_field, size) => {
            let src = array
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| invalid("Expected FixedSizeListArray"))?;
            let logical_values = physical_array_to_logical(child_field, src.values())?;
            let out = FixedSizeListArray::try_new(
                Arc::clone(child_field),
                *size,
                logical_values,
                src.nulls().cloned(),
            )
            .map_err(invalid)?;
            Ok(Arc::new(out))
        }
        DataType::Map(entries_field, sorted) => {
            let src = array
                .as_any()
                .downcast_ref::<MapArray>()
                .ok_or_else(|| invalid("Expected MapArray"))?;
            let entries_arc: ArrayRef = Arc::new(src.entries().clone());
            let logical_entries = physical_array_to_logical(entries_field, &entries_arc)?;
            let logical_entries_struct = logical_entries
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| invalid("Decoded map entries must be a StructArray"))?
                .clone();
            let out = MapArray::try_new(
                Arc::clone(entries_field),
                src.offsets().clone(),
                logical_entries_struct,
                src.nulls().cloned(),
                *sorted,
            )
            .map_err(invalid)?;
            Ok(Arc::new(out))
        }
        DataType::Union(legs, UnionMode::Dense) => {
            let src = array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| invalid("Expected tagged StructArray for polymorphic union"))?;
            if src.num_columns() != legs.len() + 1 {
                return Err(invalid("Tagged union struct column count disagrees with union legs"));
            }
            let tags = src
                .column(0)
                .as_any()
                .downcast_ref::<Int8Array>()
                .ok_or_else(|| invalid("Tagged union _tag column must be Int8"))?;
            let len = src.len();

            let leg_entries: Vec<(i8, FieldRef)> = legs
                .iter()
                .map(|(id, field)| (id, Arc::clone(field)))
                .collect();
            let fallback_leg_pos = leg_entries
                .iter()
                .position(|(_, field)| field.data_type() == &DataType::Null)
                .unwrap_or(0);
            let no_legs = || invalid("Polymorphic union has no legs");
            let (fallback_type_id, fallback_is_null) = leg_entries
                .get(fallback_leg_pos)
                .map(|(id, field)| (*id, field.data_type() == &DataType::Null))
                .ok_or_else(no_legs)?;

            let mut leg_pos_by_id = [None::<usize>; 128];
            for (pos, (id, _)) in leg_entries.iter().enumerate() {
                let idx = usize::try_from(*id).map_err(invalid)?;
                *leg_pos_by_id.get_mut(idx).ok_or_else(|| invalid("Polymorphic union type id out of range"))? = Some(pos);
            }

            let mut type_ids = Vec::with_capacity(len);
            let mut offsets = Vec::with_capacity(len);
            // How many rows each leg holds, and which.
            let mut held: Vec<(usize, Vec<bool>)> = vec![(0, vec![false; len]); leg_entries.len()];
            let mut masked_null_rows: Vec<usize> = Vec::new();

            for row in 0..len {
                if src.is_null(row) || tags.is_null(row) {
                    type_ids.push(fallback_type_id);
                    if fallback_is_null {
                        let (count, _) = held.get_mut(fallback_leg_pos).ok_or_else(no_legs)?;
                        let offset = i32::try_from(*count).map_err(invalid)?;
                        *count += 1;
                        offsets.push(offset);
                    } else {
                        masked_null_rows.push(row);
                        offsets.push(0);
                    }
                } else {
                    let id = tags.value(row);
                    let (count, mask) = usize::try_from(id)
                        .ok()
                        .and_then(|idx| leg_pos_by_id.get(idx).copied().flatten())
                        .and_then(|pos| held.get_mut(pos))
                        .ok_or_else(|| invalid(format!("Unknown polymorphic union tag {id}")))?;
                    let offset = i32::try_from(*count).map_err(invalid)?;
                    *count += 1;
                    *mask.get_mut(row).ok_or_else(|| invalid("Tagged union struct is shorter than its rows"))? = true;
                    type_ids.push(id);
                    offsets.push(offset);
                }
            }

            let mut children: Vec<ArrayRef> = Vec::with_capacity(leg_entries.len());
            for (pos, ((_id, leg_field), (count, mask))) in leg_entries.iter().zip(held).enumerate() {
                let child: ArrayRef = if leg_field.data_type() == &DataType::Null {
                    Arc::new(NullArray::new(count))
                } else if count == 0 {
                    if pos == fallback_leg_pos && !masked_null_rows.is_empty() {
                        new_null_array(leg_field.data_type(), 1)
                    } else {
                        new_empty_array(leg_field.data_type())
                    }
                } else if count == len {
                    physical_array_to_logical(leg_field, src.column(pos + 1))?
                } else {
                    let mask = BooleanArray::from(mask);
                    let filtered =
                        arrow_select::filter::filter(src.column(pos + 1).as_ref(), &mask)
                            .map_err(invalid)?;
                    physical_array_to_logical(leg_field, &filtered)?
                };
                children.push(child);
            }

            let out = UnionArray::try_new(
                legs.clone(),
                ScalarBuffer::from(type_ids),
                Some(ScalarBuffer::from(offsets)),
                children,
            )
            .map_err(invalid)?;
            Ok(Arc::new(out))
        }
        DataType::Union(_, UnionMode::Sparse) => {
            Err(invalid("RTDB event batches only support dense Arrow unions"))
        }
        _ => Ok(Arc::clone(array)),
    }
}

fn decode_op_column(
    op_codes: &Int8Array,
    phys_put: Option<&ArrayRef>,
    op_legs: &UnionFields,
    num_rows: usize,
) -> Result<ArrayRef> {
    if op_codes.len() != num_rows || op_codes.null_count() != 0 {
        return Err(invalid("Parquet _op column must be non-null and match row count"));
    }
    let (put_leg_field, has_redacted) = validate_op_legs(op_legs)?;
    let redacted_tag = if put_leg_field.is_some() { 3i8 } else { 2i8 };

    // Fast path: all rows are puts (`_op == 2`).
    let values = op_codes.values();
    if let Some(put_field) = &put_leg_field
        && values.iter().all(|&code| code == OP_PUT)
    {
        let type_ids = ScalarBuffer::from(vec![2i8; num_rows]);
        let offsets = ScalarBuffer::from(
            (0..num_rows)
                .map(|row| i32::try_from(row).map_err(invalid))
                .collect::<Result<Vec<_>>>()?,
        );
        let put_child = decode_put_struct(put_field, phys_put, None, num_rows)?;
        let mut children: Vec<ArrayRef> = vec![
            Arc::new(NullArray::new(0)),
            Arc::new(NullArray::new(0)),
            put_child,
        ];
        if has_redacted {
            children.push(Arc::new(NullArray::new(0)));
        }
        let union = UnionArray::try_new(op_legs.clone(), type_ids, Some(offsets), children)
            .map_err(invalid)?;
        return Ok(Arc::new(union));
    }

    let mut type_ids = Vec::with_capacity(num_rows);
    let mut offsets = Vec::with_capacity(num_rows);
    let mut deletes = 0usize;
    let mut erases = 0usize;
    let mut puts = 0usize;
    let mut redacted = 0usize;
    let mut put_mask = Vec::with_capacity(if put_leg_field.is_some() { num_rows } else { 0 });

    for &code in values.iter() {
        match code {
            OP_DELETE => {
                type_ids.push(0i8);
                offsets.push(i32::try_from(deletes).map_err(invalid)?);
                deletes += 1;
                if put_leg_field.is_some() {
                    put_mask.push(false);
                }
            }
            OP_ERASE => {
                type_ids.push(1i8);
                offsets.push(i32::try_from(erases).map_err(invalid)?);
                erases += 1;
                if put_leg_field.is_some() {
                    put_mask.push(false);
                }
            }
            OP_PUT => {
                if put_leg_field.is_none() {
                    return Err(invalid("Parquet row has _op=put but schema has no put leg"));
                }
                type_ids.push(2i8);
                offsets.push(i32::try_from(puts).map_err(invalid)?);
                puts += 1;
                put_mask.push(true);
            }
            OP_REDACTED => {
                if !has_redacted {
                    return Err(invalid("Parquet row has _op=redacted but schema has no redacted leg"));
                }
                type_ids.push(redacted_tag);
                offsets.push(i32::try_from(redacted).map_err(invalid)?);
                redacted += 1;
                if put_leg_field.is_some() {
                    put_mask.push(false);
                }
            }
            other => {
                return Err(invalid(format!("Unknown Parquet _op code: {other}")));
            }
        }
    }

    let mut children: Vec<ArrayRef> = vec![
        Arc::new(NullArray::new(deletes)),
        Arc::new(NullArray::new(erases)),
    ];
    if let Some(put_field) = &put_leg_field {
        let mask = BooleanArray::from(put_mask);
        let put_child = decode_put_struct(put_field, phys_put, Some(&mask), puts)?;
        children.push(put_child);
    }
    if has_redacted {
        children.push(Arc::new(NullArray::new(redacted)));
    }
    let union = UnionArray::try_new(
        op_legs.clone(),
        ScalarBuffer::from(type_ids),
        Some(ScalarBuffer::from(offsets)),
        children,
    )
    .map_err(invalid)?;
    Ok(Arc::new(union))
}

fn decode_put_struct(
    put_field: &FieldRef,
    phys_put: Option<&ArrayRef>,
    put_mask: Option<&BooleanArray>,
    put_count: usize,
) -> Result<ArrayRef> {
    let DataType::Struct(logical_children) = put_field.data_type() else {
        return Err(invalid("Put leg must be a Struct"));
    };
    if logical_children.is_empty() {
        return Ok(Arc::new(StructArray::new_empty_fields(put_count, None)));
    }
    if put_count == 0 {
        return Ok(new_empty_array(put_field.data_type()));
    }
    let phys_put = phys_put.ok_or_else(|| invalid("Decoded Parquet batch is missing _put column"))?;
    let filtered: ArrayRef = match put_mask {
        Some(mask) => arrow_select::filter::filter(phys_put.as_ref(), mask).map_err(invalid)?,
        None => Arc::clone(phys_put),
    };
    let phys_struct = filtered
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| invalid("Decoded _put column must be a StructArray"))?;
    if phys_struct.null_count() != 0 {
        return Err(invalid("A put row in Parquet has a null _put payload"));
    }
    // Zero-copy fast path when no child requires logical reconstruction and the struct has no null bitmap.
    if !needs_array_transform(put_field.data_type())
        && phys_struct.nulls().is_none()
        && phys_struct.fields() == logical_children
    {
        return Ok(filtered);
    }
    let mut logical_cols = Vec::with_capacity(logical_children.len());
    for logical_child in logical_children {
        let phys_col = phys_struct
            .column_by_name(logical_child.name())
            .ok_or_else(|| {
                invalid(format!(
                    "Decoded Parquet _put struct is missing projected column {}",
                    logical_child.name()
                ))
            })?;
        logical_cols.push(physical_array_to_logical(logical_child, phys_col)?);
    }
    let out = StructArray::try_new_with_length(
        logical_children.clone(),
        logical_cols,
        None,
        put_count,
    )
    .map_err(invalid)?;
    Ok(Arc::new(out))
}
