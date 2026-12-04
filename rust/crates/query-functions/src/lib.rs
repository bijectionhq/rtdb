mod comparison;

pub use comparison::{Cell, CellKind, all_identical, cell_kinds, identical, order, order_in, orderable, scalar, value_cell_kind};

pub mod calendar;
mod calendar_input;
mod evaluator;
pub mod parameters;
pub mod periods;

pub use calendar_input::{CalendarInput, CalendarType};
pub use evaluator::{
    Predicate, Projection, Session, bound_column, bound_lowerable, column, funded_record_case, lowerable, truth,
};
