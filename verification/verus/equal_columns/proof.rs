#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/logical/time_unit.rs"]
pub mod time_unit;
#[path = "../../../rust/crates/value/src/logical/scalar_type.rs"]
pub mod scalar_type;
pub mod logical {
    pub use crate::{scalar_type::{IntervalUnit, ScalarType}, time_unit::TimeUnit};
}

#[path = "../../../rust/crates/plan/src/equal_columns.rs"]
pub mod equal_columns;
#[path = "../../../rust/crates/plan/src/rules/equalities/equality_step.rs"]
mod equality_step;

mod laws;

fn main() {}
