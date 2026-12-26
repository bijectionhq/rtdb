use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, ArrowPrimitiveType, ListArray, PrimitiveArray, StructArray, cast::AsArray,
    types::{Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type, UInt32Type, UInt64Type},
};
use arrow_schema::{DataType, Fields};
use rtdb_budget::memory::MemoryBudget;
use rtdb_value::error::Result;

use crate::{FundedColumn, arrow_relayout_bound, execution_type, from_field, relayout_arrow_column, to_field};
use crate::column_presence::{FieldAction, LegReview, field_action, mask_evidence, preserves_metadata, review_leg};
use rtdb_value::{column_type::ColumnKind, scalar_table::{has_scalar, signed_kind}};

mod batch;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod batch_step;
pub mod canonical;
mod floats;
mod shape;
mod stored;
mod union;

pub use batch::{ArrowDocuments, DocumentBuilder, Documents, plain_scalar_field};
pub use stored::stored_page;
pub use shape::{DocumentCell, DocumentPage, RowDocuments, arrow_document_struct, canonical_document_struct, contains_fixed_size_list, document_struct};
pub use floats::{canonical_float_field, compatible_float_cell, copy_float_cells, float_field, unambiguous_field, unambiguous_union};

pub fn compatible_document_field(field: &arrow_schema::Field, normalize: bool) -> bool {
    compatible_document_metadata(field) && match field.data_type() {
        DataType::Struct(fields) => fields.iter().all(|field| compatible_document_field(field, normalize)),
        DataType::List(field) | DataType::FixedSizeList(field, _) | DataType::Map(field, _)
        | DataType::RunEndEncoded(_, field) => compatible_document_field(field, normalize),
        DataType::Union(fields, arrow_schema::UnionMode::Dense) =>
            fields.iter().all(|(_, field)| compatible_dense_leg(field, normalize)),
        DataType::Null => true,
        data_type => ColumnKind::of(data_type).is_some_and(has_scalar),
    }
}

fn compatible_dense_leg(field: &arrow_schema::Field, normalize: bool) -> bool {
    match review_leg(compatible_document_field(field, normalize), normalize) {
        LegReview::Refuse => false,
        LegReview::Normalize => true,
        LegReview::CheckExecution => from_field(field).is_ok_and(|ty| execution_type(&ty) == ty),
    }
}

pub fn compatible_document_metadata(field: &arrow_schema::Field) -> bool {
    let metadata = field.metadata();
    let roundtrip = (!metadata.is_empty()).then(|| {
        from_field(field).and_then(|ty| to_field(field.name(), &ty))
            .is_ok_and(|canonical| canonical.metadata() == metadata)
    });
    preserves_metadata(roundtrip)
}

fn document_needs_normalization(data_type: &DataType) -> bool {
    match data_type {
        DataType::RunEndEncoded(..) | DataType::Union(_, arrow_schema::UnionMode::Dense) => true,
        DataType::Struct(fields) => fields.iter().any(|field| document_needs_normalization(field.data_type())),
        DataType::List(field) | DataType::FixedSizeList(field, _) | DataType::Map(field, _) =>
            document_needs_normalization(field.data_type()),
        _ => ColumnKind::of(data_type).and_then(signed_kind).is_some(),
    }
}

pub fn normalized_document_array(array: &ArrayRef, memory: &Arc<MemoryBudget>) -> Result<Option<ArrayRef>> {
    if !document_needs_normalization(array.data_type()) { return Ok(Some(Arc::clone(array))); }
    Ok(Some(match array.data_type() {
        DataType::UInt8 => signed_column::<UInt8Type, Int8Type>(array.as_ref()),
        DataType::UInt16 => signed_column::<UInt16Type, Int16Type>(array.as_ref()),
        DataType::UInt32 => signed_column::<UInt32Type, Int32Type>(array.as_ref()),
        DataType::UInt64 => signed_column::<UInt64Type, Int64Type>(array.as_ref()),
        DataType::Struct(fields) => {
            let source = array.as_struct();
            let children = source.columns().iter().map(|child| normalized_document_array(child, memory)).collect::<Result<Vec<_>>>()?;
            let Some(children) = children.into_iter().collect::<Option<Vec<_>>>() else { return Ok(None); };
            if source.columns().iter().zip(&children).all(|(source, child)| Arc::ptr_eq(source, child)) { return Ok(Some(Arc::clone(array))); }
            let fields = fields.iter().zip(&children).map(|(field, child)| normalized_field(field, child)).collect::<Fields>();
            match StructArray::try_new_with_length(fields, children, source.nulls().cloned(), source.len()) {
                Ok(array) => Arc::new(array),
                Err(_) => return Ok(None),
            }
        }
        DataType::List(field) => {
            let source = array.as_list::<i32>();
            let Some(values) = normalized_document_array(source.values(), memory)? else { return Ok(None); };
            if Arc::ptr_eq(source.values(), &values) { return Ok(Some(Arc::clone(array))); }
            let field = normalized_field(field, &values);
            match ListArray::try_new(Arc::new(field), source.offsets().clone(), values, source.nulls().cloned()) {
                Ok(array) => Arc::new(array),
                Err(_) => return Ok(None),
            }
        }
        DataType::FixedSizeList(field, width) => {
            let source = array.as_fixed_size_list();
            let Some(values) = normalized_document_array(source.values(), memory)? else { return Ok(None); };
            if Arc::ptr_eq(source.values(), &values) { return Ok(Some(Arc::clone(array))); }
            let field = Arc::new(normalized_field(field, &values));
            let result = source.to_data().into_builder().data_type(DataType::FixedSizeList(field, *width))
                .child_data(vec![values.to_data()]).build();
            match result {
                Ok(data) => arrow_array::make_array(data),
                Err(_) => return Ok(None),
            }
        }
        DataType::Map(field, sorted) => {
            let source = array.as_map();
            let entries = Arc::new(source.entries().clone()) as ArrayRef;
            let Some(values) = normalized_document_array(&entries, memory)? else { return Ok(None); };
            if Arc::ptr_eq(&values, &entries) { return Ok(Some(Arc::clone(array))); }
            let field = Arc::new(normalized_field(field, &values));
            let result = source.to_data().into_builder().data_type(DataType::Map(field, *sorted))
                .child_data(vec![values.to_data()]).build();
            match result {
                Ok(data) => arrow_array::make_array(data),
                Err(_) => return Ok(None),
            }
        }
        DataType::RunEndEncoded(ends, values) => {
            let source = arrow_schema::Field::new("", DataType::RunEndEncoded(Arc::clone(ends), Arc::clone(values)), false);
            let mut target = values.as_ref().clone();
            if array.logical_null_count() != 0 { target = target.with_nullable(true); }
            let bytes = arrow_relayout_bound(array.as_ref(), &source, &target)?;
            let _scratch = memory.reserve(bytes)?;
            let (_, expanded) = relayout_arrow_column(Arc::clone(array), &source, &target)?;
            let owned = memory.reserve(expanded.get_array_memory_size())?;
            let expanded = Arc::clone(FundedColumn::admit_transport(expanded, owned, None)?.array());
            return normalized_document_array(&expanded, memory);
        }
        DataType::Union(_, arrow_schema::UnionMode::Dense) => return union::normalize(array, memory),
        _ => Arc::clone(array),
    }))
}

pub fn normalized_field(field: &arrow_schema::Field, array: &ArrayRef) -> arrow_schema::Field {
    let target = array.data_type();
    let action = field_action(target != field.data_type(), target == &DataType::Null,
        matches!(target, DataType::Union(..)), field.is_nullable());
    let nullable = match action {
        FieldAction::NewNull => return arrow_schema::Field::new(field.name(), DataType::Null, true),
        FieldAction::Declared => field.is_nullable(),
        FieldAction::Inspect => mask_evidence(array.is_nullable(), matches!(field.data_type(), DataType::Union(..)))
            .unwrap_or_else(|| from_field(field).is_ok_and(|ty| ty.nullable())),
    };
    field.clone().with_data_type(target.clone()).with_nullable(nullable)
}

fn signed_column<From: ArrowPrimitiveType, To: ArrowPrimitiveType>(array: &dyn Array) -> ArrayRef {
    let source = array.as_primitive::<From>();
    let values = arrow_buffer::ScalarBuffer::from(source.values().inner().clone());
    Arc::new(PrimitiveArray::<To>::new(values, source.nulls().cloned()))
}
