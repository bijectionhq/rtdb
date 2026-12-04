mod decorrelate;
mod optimize;
mod rewrite;

pub use decorrelate::{decorrelate, filtered_left_unnest_source};
pub use optimize::{TableStatistics, order_joins, prepare};
pub use rewrite::{Ids, with_children};

mod compiled;
mod explain;
mod runtime_schema;

pub use compiled::{Admission, CompiledQuery, Fact, OperatorTemplate, Operators, Predicates, Projections, StackedFilters};
pub use explain::{ExplainPlan, operator_name};
pub use runtime_schema::{EmittedRelation, RuntimeSchema, declared_field_types, declared_value_types};

fn invalid(code: &str, message: impl std::fmt::Display) -> rtdb_types::Anomaly {
    rtdb_types::Anomaly::incorrect(format!("rtdb.query/{code}"), message.to_string())
}

pub mod system;
pub mod spill;
