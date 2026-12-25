#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

mod batch_input;
mod batch_shape;
pub use batch_input::BatchInput;
pub use batch_shape::BatchShape;

mod compiled;
mod runtime_schema;
mod row_batch_policy;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod row_chains;

pub use compiled::{CompiledQuery, OperatorTemplate, Operators, Predicates, Projections, StackedFilters};
pub use row_batch_policy::RowBatchPolicy;
pub use runtime_schema::{EmittedRelation, RuntimeSchema, declared_field_types, declared_value_types};

fn invalid(code: rtdb_value::error::Code, message: impl rtdb_value::error::Wording) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(code, message)
}

/// The state of an operator that its own construction rules out.
fn broken(message: impl rtdb_value::error::Wording) -> rtdb_value::error::Anomaly {
    invalid(rtdb_value::errors::QUERY_EXECUTION_FAILED, message)
}

/// The lease of a reservation that only its operator holds.
fn sole(reservation: &mut std::sync::Arc<rtdb_budget::memory::MemoryReservation>)
    -> rtdb_value::error::Result<&mut rtdb_budget::memory::MemoryReservation> {
    std::sync::Arc::get_mut(reservation).ok_or_else(|| {
        invalid(rtdb_columnar::errors::SHARED_ALLOCATION_RESERVATION, "An operator shares a reservation that it must change")
    })
}

/// A column of an operator's input page.
fn column_at(batch: &rtdb_columnar::ColumnBatch, position: usize) -> rtdb_value::error::Result<&rtdb_columnar::Column> {
    batch.columns.get(position)
        .ok_or_else(|| invalid(errors::ROW_WIDTH, format!("An operator page has no column {position}")))
}

fn field_at(schema: &rtdb_plan::Schema, position: usize) -> rtdb_value::error::Result<&rtdb_plan::Field> {
    schema.fields().get(position)
        .ok_or_else(|| invalid(errors::RUNTIME_COLUMN, format!("An operator schema has no column {position}")))
}

pub mod spill;
mod spill_frames;
mod hash_spill;
mod hash_split;
pub mod expression_execution;
pub mod expressions;
pub mod morsel;
mod row_slice;
mod row_tiles;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod truth_rows;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod cell_scan;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod flat_scan;
mod frame_fill;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod slot_table;
mod take_once;
mod flat_keys;
mod group_table;
pub mod vectorized_filter;
pub mod trace;
pub mod join_filters;

pub mod batch_join;
mod vectorized_join;
pub mod batches;
pub mod unnest;
pub mod cross;
pub mod literals;
pub mod list;
pub mod column_table;
pub mod patch;
pub mod effect;
pub mod materialized;
pub mod mark;
mod group_admission;
mod group_order;
mod key_kind;
mod mark_pairs;
mod part_merge;
pub mod join_key;
mod join_sides;
mod run_starts;
mod variance_places;
mod window_target;
mod join_storage;
pub mod theta;
pub mod join_spill;

pub fn cardinality_violation() -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(crate::errors::CARDINALITY_VIOLATION, "cardinality violation")
}

/// Refuses the second match of a row that may have one, when the row has `held` matches and gets `more`.
fn admit_matches(single: bool, held: usize, more: usize) -> rtdb_value::error::Result<()> {
    if join_sides::refuses_match(single, held, more) { Err(cardinality_violation()) } else { Ok(()) }
}

pub mod grouped;
mod reduction;
pub(crate) mod vectorized_agg;

pub use reduction::{
    AggregateTypes, NumericCell, ScalarAccumulator, ScalarState, SumFactory,
    decimal128_value, decimal_type, percentile_ranks, sum_state,
    validate_aggregate_input, vector_double, vector_float, without_nullability,
};

pub mod sort;

pub mod aggregate;
mod aggregate_rules;
mod aggregate_types;
pub mod apply;
#[cfg(test)]
mod apply_contract;
mod cursors;
pub use cursors::{BatchProject, coalesce_pages, single_batch};
pub mod keys;
pub mod list_collection;
mod record;
pub use record::{owned_record, with_borrowed_record};
pub mod result;
mod scalar_key;
pub use scalar_key::{ReferenceKind, ScalarColumn, ScalarKey, plain_key_metadata};
pub mod window;
pub mod errors;
#[cfg(test)]
mod vectorized_tests;
