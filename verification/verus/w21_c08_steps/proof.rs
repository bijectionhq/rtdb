#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/logical/time_unit.rs"]
pub mod time_unit;
#[path = "../../../rust/crates/value/src/logical/scalar_type.rs"]
pub mod scalar_type;
pub mod logical {
    pub use crate::{scalar_type::{IntervalUnit, ScalarType}, time_unit::TimeUnit};
}

#[path = "../../../rust/crates/adapter-api/src/evidence/reply_step.rs"]
mod reply_step;
#[path = "../../../rust/crates/database/src/visibility/visibility_step.rs"]
mod visibility_step;
#[path = "../../../rust/crates/index-witness/src/footprint/footprint_step.rs"]
mod footprint_step;
#[path = "../../../rust/crates/cell-records/src/records/keeper_release/release_step.rs"]
mod release_step;
#[path = "../../../rust/crates/plan/src/rules/equalities/equality_step.rs"]
mod equality_step;

mod laws;

fn main() {}
