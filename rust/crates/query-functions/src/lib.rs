mod comparison;

pub use comparison::{Cell, CellKind, all_identical, cell_kinds, identical, order, order_in, orderable, scalar, value_cell_kind};

pub mod calendar;
mod calendar_input;
mod evaluator;
mod function;
pub mod parameters;
pub mod periods;

pub use calendar_input::{CalendarInput, CalendarType};
pub use evaluator::{
    Predicate, Projection, bound_column, bound_lowerable, column, funded_record_case, lowerable, truth,
};

mod binary;
mod concat;
mod lists;
mod patch;
pub mod projection;
pub mod search;
mod tagged_text;
mod text;

use rtdb_query_columnar::size_error;

pub use binary::binary_column;
pub use concat::concat_column;
pub use lists::{list_column, list_call};
pub use patch::patch_column;
pub use tagged_text::tagged_text_column;
pub use text::text_column;

pub struct ProjectionInputs<'a> {
    pub parameters: &'a parameters::BoundParameters,
    pub work: &'a dyn rtdb_query_columnar::BatchWork,
    pub session: &'a rtdb_expr::SessionEnv,
    pub instant: rtdb_expr::StatementInstant,
}

fn invalid(code: &str, message: impl std::fmt::Display) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::incorrect(format!("rtdb.query/{code}"), message.to_string())
}

pub fn expression_value(
    column: &rtdb_query_columnar::Column, row: usize, admit_dates: bool, allocation: Option<&rtdb_budget::allocation::AllocationScope>,
) -> rtdb_value::error::Result<rtdb_value::value::Value> {
    if let Some(scope) = allocation { scope.reserve(column.bound(row)?)?; }
    column.execution_value(row, admit_dates)
}

pub mod projection_values;
