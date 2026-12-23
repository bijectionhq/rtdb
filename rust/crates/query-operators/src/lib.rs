#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]

mod batch_input;
pub use batch_input::{BatchInput, BatchShape};

mod compiled;
mod runtime_schema;
mod row_batch_policy;

pub use compiled::{CompiledQuery, OperatorTemplate, Operators, Predicates, Projections, StackedFilters};
pub use row_batch_policy::RowBatchPolicy;
pub use runtime_schema::{EmittedRelation, RuntimeSchema, declared_field_types, declared_value_types};

fn invalid(code: rtdb_value::error::Code, message: impl std::fmt::Display) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(code, message.to_string())
}

pub mod spill;
mod hash_spill;
mod hash_split;
pub mod expression_execution;
pub mod expressions;
pub mod morsel;
mod truth_rows;
mod slot_table;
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
pub mod join_key;
mod join_sides;
mod window_target;
mod join_storage;
pub mod theta;
pub mod join_spill;

pub fn cardinality_violation() -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(crate::errors::CARDINALITY_VIOLATION, "cardinality violation")
}

pub mod grouped;
mod reduction;
pub(crate) mod vectorized_agg;

pub use reduction::{
    AggregateTypes, NumericCell, ScalarAccumulator, ScalarState, SumFactory,
    decimal128_value, decimal_type, duration_null, percentile_ranks, sum_state,
    validate_aggregate_input, vector_double, vector_float, without_nullability,
};

pub mod sort;

pub mod aggregate;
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
