pub mod arrow_reduction;
pub mod grouped;
mod reduction;

pub use reduction::{
    AggregateTypes, NumericCell, ScalarAccumulator, ScalarEvaluation, ScalarState, SumFactory,
    decimal128_value, decimal_type, duration_null, percentile_ranks, sum_state,
    validate_aggregate_input, vector_double, vector_float, without_nullability,
};

pub mod sort;

pub mod cursor;
pub mod list_collection;
pub mod window;

fn invalid(code: &str, message: impl std::fmt::Display) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::incorrect(format!("rtdb.query/{code}"), message.to_string())
}

pub mod object_sort;
