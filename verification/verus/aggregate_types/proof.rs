#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/query-operators/src/aggregate_types.rs"]
pub mod aggregate_types;

#[path = "../../../rust/crates/value/src/logical/scalar_type.rs"]
pub mod scalar_type;

#[path = "../../../rust/crates/value/src/sum_total.rs"]
pub mod sum_total;

#[path = "../../../rust/crates/value/src/logical/time_unit.rs"]
pub mod time_unit;

pub mod logical { pub use crate::{scalar_type::{IntervalUnit, ScalarType}, time_unit::TimeUnit}; }

mod laws;

fn main() {}
