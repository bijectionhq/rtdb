#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_scalar;
extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/query/src/operators/aggregate_types.rs"]
pub mod aggregate_types;

#[path = "../../../rust/crates/storage-encoding/src/logical/scalar_type.rs"]
pub mod scalar_type;

#[path = "../../../rust/crates/scalar/src/sum_total.rs"]
pub mod sum_total;

#[path = "../../../rust/crates/storage-encoding/src/logical/time_unit.rs"]
pub mod time_unit;

pub mod logical { pub use crate::{scalar_type::{IntervalUnit, ScalarType}, time_unit::TimeUnit}; }

#[path = "../../../rust/crates/sql/src/expression/expression_step.rs"]
mod expression_step;
#[path = "../../../rust/crates/sql/src/expression/lowering_step.rs"]
mod lowering_step;
#[path = "../../../rust/crates/sql/src/expression/sum_step.rs"]
mod sum_step;

mod laws;

fn main() {}
