#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod first_rows;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod page_hits;

mod batch_input;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod batch_shape;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod batches_step;
pub use batch_input::BatchInput;
pub use batch_shape::BatchShape;

mod compiled;
mod runtime_schema;
mod row_batch_policy;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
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
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod spill_frames;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod spill_step;
mod hash_spill;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod hash_split;
pub mod expression_execution;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod expression_execution_step;
pub mod expressions;
pub mod morsel;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_slice;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_tiles;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod truth_rows;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cell_scan;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod flat_scan;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod frame_fill;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod slot_table;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod take_once;
mod flat_keys;
mod group_table;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod group_table_step;
pub mod vectorized_filter;
pub mod trace;
pub mod join_filters;

pub mod batch_join;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod batch_join_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod batch_keys_step;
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
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod mark_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod group_admission;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod group_order;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_kind;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod mark_pairs;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod part_merge;
pub mod join_key;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod join_sides;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod run_starts;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod variance_places;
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
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reduction_step;
pub(crate) mod vectorized_agg;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod vectorized_agg_step;

pub use reduction::{
    AggregateTypes, NumericCell, ScalarAccumulator, ScalarState, SumFactory,
    decimal128_value, decimal_type, percentile_ranks, sum_state,
    validate_aggregate_input, vector_double, vector_float, without_nullability,
};

pub mod sort;

pub mod aggregate;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod aggregate_rules;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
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
