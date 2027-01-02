#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[doc(hidden)]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod bit_run;
#[doc(hidden)]
pub mod builders;
mod cell;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cell_step;
mod client_input;
pub mod conform;
mod decimal;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod declared_places;
pub mod documents;
mod entity_id;
mod execution;
pub mod funded;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod funded_step;
mod iid;
#[allow(clippy::indexing_slicing, reason = "A cell names one of the arrays it is copied from and a row of it: each caller takes its cells from those arrays.")]
mod interleave;
pub mod ipc;
pub mod kernel;
mod hash;
pub mod memory;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod picks;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cell_ranges;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod column_presence;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod charge_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod hash_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_rules;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod one_type;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_window;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod page;
pub mod parts;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unnest_runs;
mod read_allocation;
mod read_check;
mod rows_only;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod run_ends;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod run_slice;
mod raw_cell;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod probe_rows;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_runs;
pub mod arguments;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod arguments_step;
mod schema;
mod text;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod union_places;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod union_legs;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod under_null;
mod values;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod values_step;
mod values_funded;

pub use cell::{ArrowCell, lendable_list_child};
pub use raw_cell::{Cells, Raw};
pub use client_input::validate_client_columns;
pub use conform::{DeclaredBatch, DeclaredSchema, arrow_relayout_bound, conform_batch, event_relayout_bound, relayout_arrow_column, relayout_event_column};
pub use decimal::{map_schema_fields, validate_projected_decimals};
pub use entity_id::{EntityIdRef, read_entity_id, read_owned_entity_id};
pub use execution::{admit_execution_value, execution_type};
pub use values::{execution_field_type, read_execution_value, read_execution_value_as};
pub use read_allocation::{estimate_copy_cell_bytes, estimate_event_copy_cell_bytes, estimate_event_null_cell_bytes, estimate_null_copy_cell_bytes,
    estimate_read_cell_bytes, estimate_read_schema_bytes, estimate_read_value_bytes};
pub use read_check::{CellReadCheck, ColumnPresence, StoredCell, validate_readable_cell, validate_readable_column};
pub use rows_only::{array_holds_only_rows, column_rows_only, holds_only_rows, page_holds_only_rows, rows_only_paid, rows_only_within};
pub use run_ends::RunEnds;
pub use run_slice::{run_end_within, run_ends_within, runs_of_rows};
pub use union_places::UnionPlaces;
pub use iid::{IidView, build_iids, iid_data_type};
pub use interleave::{copy_event_cells, copy_nullable_cells, copy_selected_cells, interleave, interleave_trusted};
pub use hash::{ColumnHasher, decimal_double, hash_cell, hash_value, hash_value_murmur3, xxhash32};
pub use builders::{
    FundedBinaryBuilder, FundedBitmapBuilder, FundedBooleanBuilder,
    FundedBufferBuilder, FundedColumnBuilder, FundedDate32Builder, FundedDate64Builder,
    FundedDecimal32Builder, FundedDecimal64Builder, FundedDecimal128Builder,
    FundedDecimal256Builder, FundedDurationMicrosecondBuilder, FundedDurationMillisecondBuilder,
    FundedDurationNanosecondBuilder, FundedDurationSecondBuilder, FundedFixedSizeBinaryBuilder,
    FundedFloat16Builder, FundedFloat32Builder, FundedFloat64Builder,
    FundedGenericByteBuilder, FundedInt8Builder, FundedInt16Builder, FundedInt32Builder,
    FundedInt64Builder, FundedIntervalDayTimeBuilder, FundedIntervalMonthDayNanoBuilder,
    FundedIntervalYearMonthBuilder,
    FundedList32Builder, FundedListBuilder, FundedMapBuilder,
    FundedNullBufferBuilder, FundedNullBuilder, FundedPrimitiveBuilder, FundedRunBuilder,
    FundedStringBuilder, FundedStringDictionaryBuilder, FundedTime32MillisecondBuilder,
    FundedTime32SecondBuilder, FundedTime64MicrosecondBuilder, FundedTime64NanosecondBuilder,
    FundedTimestampMicrosecondBuilder, FundedTimestampMillisecondBuilder,
    FundedTimestampNanosecondBuilder, FundedTimestampSecondBuilder, FundedUInt8Builder,
    FundedUInt16Builder, FundedUInt32Builder, FundedUInt64Builder, FundedUnionBuilder,
};
pub use funded::{
    AlignedBlock64, FundedAllocation, FundedBatch, FundedColumn, FundedCustody, dedup_owners,
    retained_bytes_of,
};
pub use memory::{ChargedColumn, Selection};
pub use schema::{EXTENSION_METADATA_KEY, EXTENSION_NAME_KEY, ExtensionType, build_struct_array, build_struct_array_owned, from_field, leg_name, to_field};
pub use text::{TextCell, binary_cell, selected_cell, text_cell};
pub use values::{ColumnReader, build_list_array, pack_runs, read_execution_entity_id_as, read_value, read_value_as, repack_numeric_list, repack_scalar_list, struct_field_cell, struct_field_cell_at};
#[cfg(test)]
pub use values::read_execution_owned_entity_id;
pub use values_funded::{
    build_array, build_array_refs, build_funded_column, build_funded_column_refs,
    copy_array, copy_array_refs, copy_evaluated_cells, copy_evaluated_funded_column,
    copy_funded_column, copy_funded_column_refs, pack_funded_runs,
};

use rtdb_value::error::Anomaly;

pub fn arrow_error(error: arrow_schema::ArrowError) -> Anomaly {
    use batch_work_step::ArrowFailure;
    let offset = match &error {
        arrow_schema::ArrowError::OffsetOverflowError(offset) => Some(*offset),
        _ => None,
    };
    match batch_work_step::arrow_failure(offset, crate::errors::OFFSET_OVERFLOW, crate::errors::RTDB_INVALID_ARROW) {
        ArrowFailure::Offset(code, offset) => Anomaly::from_code(code, format!("Offset overflow error: {offset}")),
        ArrowFailure::Invalid(code) => Anomaly::from_code(code, error.to_string()),
    }
}

pub(crate) fn invalid(code: rtdb_value::error::Code, message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(code, message)
}

pub fn size_error() -> Anomaly {
    invalid(crate::errors::COLUMN_SIZE, "Column page exceeds addressable memory")
}

mod float_vector;
mod float_vectors;
mod layout;
mod scalar_layout;
mod selection;
#[allow(clippy::indexing_slicing, reason = "Verus proves every selection index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod selection_step;
pub mod apply;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod batch_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod batch_work_step;
mod batch;
mod cells;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod join_growth;
mod join_positions;
pub mod spans;
pub mod gather;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod gather_step;

pub use apply::ApplyPages;
pub use batch::{
    ApplyOuterSpans, ApplyRowSelection, ArrowVector, BatchCursor, BoxBatchCursor, Column, ColumnBatch,
    ExpansionInput, FundedArrowCell, NullableSpanRuns, PageSpans, RowExpansion, SelectedColumn, SelectedRows,
    StoredVector, UnnestRows, UnnestRun, arrow_cell_is_null, conform_column, copyable, distinct_charges,
    expanded_column, expansion_source, flat_copy_bytes, fragment_column, gather_cells,
    gather_column_cells, gather_column_rows_iter, gather_join_probe, gather_list_pages,
    gather_nullable_column, gather_nullable_column_iter, materialize_borrowed_uniform, materialize_cells, ordinal_column, ordinal_column_by,
    owned_projection_bytes, pack_evaluated_column, pack_scalar_values, pack_utf8_cells, pack_utf8_values,
    plain_scalar, projection_page_bytes, readable_list_type, relayout_output, relayout_spatial_probe_output,
    retain_list_spans, scalar_result_type, stable_encoded_result_layout, stable_read_layout, take_arrow_rows,
    times,
};
#[cfg(test)]
pub use batch::repeat_cell;
#[cfg(test)]
pub(crate) use batch::{joined_nullable, joined_union};
pub use cells::{expression_value, periods};
pub use float_vector::{FloatVector, nonnull, relayout};
pub use float_vectors::{PackedFloatColumn, float_vector_kind, pack_float_vectors};
pub use gather::{SingleBatchRows, coalesce_uniform_batches, gather_single_batch};
pub use join_positions::{JoinPositions, ProbeRunSpans, ProbeRuns};
pub use layout::{
    can_interleave_layout, captured_list_child, compact_arrow_rows, flat, may_have_date64,
    nested_layout, primitive_numeric, readable_numeric_union,
};
pub use scalar_layout::scalar_layout;
pub use selection::PredicateSelection;

/// Run worker zero and up to `additional` siblings, joining them before returning.
/// Worker indices are distinct and in 0..=additional. A serial port runs only zero.
pub trait BatchWorkers: Send + Sync {
    fn run(&self, additional: usize, work: &(dyn Fn(usize) + Sync));
}

pub struct Serial;

impl BatchWorkers for Serial {
    fn run(&self, _: usize, work: &(dyn Fn(usize) + Sync)) { work(0); }
}

pub trait BatchWork: Sync {
    fn workers(&self) -> &dyn BatchWorkers { &Serial }
    fn memory(&self) -> &std::sync::Arc<rtdb_budget::memory::MemoryBudget>;
    fn check_cancelled(&self) -> rtdb_value::error::Result<()>;

    fn check_cancelled_at(&self, index: usize) -> rtdb_value::error::Result<()> {
        if batch_work_step::check_due(index) { self.check_cancelled() } else { Ok(()) }
    }
}

impl<T: BatchWork + Send + ?Sized> BatchWork for std::sync::Arc<T> {
    fn workers(&self) -> &dyn BatchWorkers { (**self).workers() }
    fn memory(&self) -> &std::sync::Arc<rtdb_budget::memory::MemoryBudget> { (**self).memory() }
    fn check_cancelled(&self) -> rtdb_value::error::Result<()> { (**self).check_cancelled() }
}

pub async fn poll_nested_batch(input: &mut dyn BatchCursor) -> rtdb_value::error::Result<Option<ColumnBatch>> {
    let mut pull = input.next_batch();
    let (red_zone, growth) = batch_work_step::nested_stack();
    std::future::poll_fn(|context| stacker::maybe_grow(red_zone, growth, || pull.as_mut().poll(context))).await
}

#[cfg(test)]
mod batch_contract;



pub mod frame_digest;
pub mod errors;
