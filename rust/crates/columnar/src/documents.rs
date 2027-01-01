use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, ArrowPrimitiveType, ListArray, PrimitiveArray, StructArray, cast::AsArray,
    types::{Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type, UInt32Type, UInt64Type},
};
use arrow_schema::{DataType, FieldRef, Fields};
use rtdb_budget::memory::MemoryBudget;
use rtdb_value::error::Result;

use crate::{FundedColumn, arrow_relayout_bound, execution_type, from_field, relayout_arrow_column, to_field};
use crate::column_presence::{FieldAction, LegReview, field_action, mask_evidence, preserves_metadata, review_leg};
use rtdb_storage_encoding::{column_type::ColumnKind, scalar_table::{has_scalar, signed_kind}};

mod batch;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod batch_step;
pub mod canonical;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod documents_w34_step;
mod floats;
mod shape;
mod stored;
mod union;

use documents_w34_step::Children;

pub use batch::{ArrowDocuments, DocumentBuilder, Documents, plain_scalar_field};
pub use stored::stored_page;
pub use shape::{DocumentCell, DocumentPage, RowDocuments, arrow_document_struct, canonical_document_struct, contains_fixed_size_list, document_struct};
pub use floats::{canonical_float_field, compatible_float_cell, copy_float_cells, float_field, unambiguous_field, unambiguous_union};

pub fn compatible_document_field(field: &arrow_schema::Field, normalize: bool) -> bool {
    compatible_document_metadata(field) && compatible_layout(field.data_type(), normalize)
}

fn compatible_layout(layout: &DataType, normalize: bool) -> bool {
    match layout {
        DataType::Struct(fields) => fields.iter().all(|field| compatible_document_field(field, normalize)),
        DataType::List(field) | DataType::FixedSizeList(field, _) | DataType::Map(field, _)
        | DataType::RunEndEncoded(_, field) => compatible_document_field(field, normalize),
        other => compatible_leaf(other, normalize),
    }
}

fn compatible_leaf(layout: &DataType, normalize: bool) -> bool {
    match layout {
        DataType::Union(fields, arrow_schema::UnionMode::Dense) =>
            fields.iter().all(|(_, field)| compatible_dense_leg(field, normalize)),
        other => documents_w34_step::document_leaf(other == &DataType::Null, ColumnKind::of(other).is_some_and(has_scalar)),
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
    match array.data_type() {
        DataType::Struct(fields) => normalized_struct(array, fields, memory),
        DataType::List(field) => normalized_list(array, field, memory),
        DataType::FixedSizeList(field, width) => normalized_fixed_list(array, field, *width, memory),
        _ => normalized_encoding(array, memory),
    }
}

fn normalized_encoding(array: &ArrayRef, memory: &Arc<MemoryBudget>) -> Result<Option<ArrayRef>> {
    match array.data_type() {
        DataType::Map(field, sorted) => normalized_map(array, field, *sorted, memory),
        DataType::RunEndEncoded(ends, values) => normalized_runs(array, ends, values, memory),
        DataType::Union(_, arrow_schema::UnionMode::Dense) => union::normalize(array, memory),
        _ => Ok(Some(signed_array(array))),
    }
}

/// An unsigned column as the signed one of its width. Any other column stays.
fn signed_array(array: &ArrayRef) -> ArrayRef {
    match array.data_type() {
        DataType::UInt8 => signed_column::<UInt8Type, Int8Type>(array.as_ref()),
        DataType::UInt16 => signed_column::<UInt16Type, Int16Type>(array.as_ref()),
        DataType::UInt32 => signed_column::<UInt32Type, Int32Type>(array.as_ref()),
        DataType::UInt64 => signed_column::<UInt64Type, Int64Type>(array.as_ref()),
        _ => Arc::clone(array),
    }
}

/// The normalized form of `child`, the only one of its column.
fn normalized_child(child: &ArrayRef, memory: &Arc<MemoryBudget>) -> Result<Children<ArrayRef>> {
    let values = normalized_document_array(child, memory)?;
    let same = values.as_ref().is_some_and(|values| Arc::ptr_eq(child, values));
    Ok(documents_w34_step::children(values, same))
}

/// `array` with `children` in place of its own.
fn with_children<T>(array: &ArrayRef, children: Children<T>, build: impl FnOnce(T) -> Option<ArrayRef>) -> Option<ArrayRef> {
    match children {
        Children::Unreadable => None,
        Children::Kept => Some(Arc::clone(array)),
        Children::Replaced(children) => build(children),
    }
}

fn normalized_struct(array: &ArrayRef, fields: &Fields, memory: &Arc<MemoryBudget>) -> Result<Option<ArrayRef>> {
    let source = array.as_struct();
    let children = source.columns().iter().map(|child| normalized_document_array(child, memory)).collect::<Result<Vec<_>>>()?;
    let children = children.into_iter().collect::<Option<Vec<_>>>();
    let same = children.as_ref()
        .is_some_and(|children| source.columns().iter().zip(children).all(|(source, child)| Arc::ptr_eq(source, child)));
    Ok(with_children(array, documents_w34_step::children(children, same), |children| {
        let fields = fields.iter().zip(&children).map(|(field, child)| normalized_field(field, child)).collect::<Fields>();
        let built = StructArray::try_new_with_length(fields, children, source.nulls().cloned(), source.len());
        documents_w34_step::readable(built).map(|array| Arc::new(array) as ArrayRef)
    }))
}

fn normalized_list(array: &ArrayRef, field: &FieldRef, memory: &Arc<MemoryBudget>) -> Result<Option<ArrayRef>> {
    let source = array.as_list::<i32>();
    Ok(with_children(array, normalized_child(source.values(), memory)?, |values| {
        let field = Arc::new(normalized_field(field, &values));
        let built = ListArray::try_new(field, source.offsets().clone(), values, source.nulls().cloned());
        documents_w34_step::readable(built).map(|array| Arc::new(array) as ArrayRef)
    }))
}

fn normalized_fixed_list(
    array: &ArrayRef, field: &FieldRef, width: i32, memory: &Arc<MemoryBudget>,
) -> Result<Option<ArrayRef>> {
    let source = array.as_fixed_size_list();
    Ok(with_children(array, normalized_child(source.values(), memory)?, |values| {
        let field = Arc::new(normalized_field(field, &values));
        let built = source.to_data().into_builder().data_type(DataType::FixedSizeList(field, width))
            .child_data(vec![values.to_data()]).build();
        documents_w34_step::readable(built).map(arrow_array::make_array)
    }))
}

fn normalized_map(array: &ArrayRef, field: &FieldRef, sorted: bool, memory: &Arc<MemoryBudget>) -> Result<Option<ArrayRef>> {
    let source = array.as_map();
    let entries = Arc::new(source.entries().clone()) as ArrayRef;
    Ok(with_children(array, normalized_child(&entries, memory)?, |values| {
        let field = Arc::new(normalized_field(field, &values));
        let built = source.to_data().into_builder().data_type(DataType::Map(field, sorted))
            .child_data(vec![values.to_data()]).build();
        documents_w34_step::readable(built).map(arrow_array::make_array)
    }))
}

/// Writes each run out, under `memory`, and normalizes what that gives.
fn normalized_runs(
    array: &ArrayRef, ends: &FieldRef, values: &FieldRef, memory: &Arc<MemoryBudget>,
) -> Result<Option<ArrayRef>> {
    let source = arrow_schema::Field::new("", DataType::RunEndEncoded(Arc::clone(ends), Arc::clone(values)), false);
    let nullable = documents_w34_step::expands_nullable(values.is_nullable(), array.logical_null_count());
    let target = values.as_ref().clone().with_nullable(nullable);
    let bytes = arrow_relayout_bound(array.as_ref(), &source, &target)?;
    let _scratch = memory.reserve(bytes)?;
    let (_, expanded) = relayout_arrow_column(Arc::clone(array), &source, &target)?;
    let owned = memory.reserve(expanded.get_array_memory_size())?;
    let expanded = Arc::clone(FundedColumn::admit_transport(expanded, owned, None)?.array());
    normalized_document_array(&expanded, memory)
}

pub fn normalized_field(field: &arrow_schema::Field, array: &ArrayRef) -> arrow_schema::Field {
    let target = array.data_type();
    let action = field_action(target != field.data_type(), target == &DataType::Null,
        matches!(target, DataType::Union(..)), field.is_nullable());
    let nullable = match action {
        FieldAction::NewNull => return arrow_schema::Field::new(field.name(), DataType::Null, true),
        FieldAction::Declared => field.is_nullable(),
        FieldAction::Inspect => observed_nullable(field, array),
    };
    field.clone().with_data_type(target.clone()).with_nullable(nullable)
}

fn observed_nullable(field: &arrow_schema::Field, array: &ArrayRef) -> bool {
    match mask_evidence(array.is_nullable(), matches!(field.data_type(), DataType::Union(..))) {
        Some(nullable) => nullable,
        None => from_field(field).is_ok_and(|ty| ty.nullable()),
    }
}

fn signed_column<From: ArrowPrimitiveType, To: ArrowPrimitiveType>(array: &dyn Array) -> ArrayRef {
    let source = array.as_primitive::<From>();
    let values = arrow_buffer::ScalarBuffer::from(source.values().inner().clone());
    Arc::new(PrimitiveArray::<To>::new(values, source.nulls().cloned()))
}
