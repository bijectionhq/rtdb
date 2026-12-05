mod compiled;
mod lower;
mod runtime_schema;

pub use lower::{lower, persisted_table, stored_access};
pub use compiled::{Admission, CompiledQuery, Fact, OperatorTemplate, Operators, Predicates, Projections, StackedFilters};
pub use runtime_schema::{EmittedRelation, RuntimeSchema, declared_field_types, declared_value_types};

fn invalid(code: &str, message: impl std::fmt::Display) -> rtdb_types::Anomaly {
    rtdb_types::Anomaly::incorrect(format!("rtdb.query/{code}"), message.to_string())
}

pub mod system;
pub mod spill;
pub mod expression_execution;
pub mod expressions;
mod cosine;
pub mod trace;
pub mod join_filters;

pub mod batch_join;
pub mod batches;
pub mod unnest;
pub mod cross;
pub mod literals;
pub mod list;
pub mod join_key;
mod join_storage;
pub mod theta;
pub mod join_spill;

pub fn cardinality_violation() -> rtdb_types::Anomaly {
    rtdb_types::Anomaly::incorrect("xtdb.single-join/cardinality-violation", "cardinality violation")
}
