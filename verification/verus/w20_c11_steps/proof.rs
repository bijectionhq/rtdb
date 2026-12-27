#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/logical/time_unit.rs"]
pub mod time_unit;
pub mod logical { pub use crate::time_unit::TimeUnit; }

#[path = "../../../rust/crates/lang/src/date_shift.rs"]
mod date_shift;
#[path = "../../../rust/crates/lang/src/series_args_step.rs"]
mod series_args_step;
#[path = "../../../rust/crates/lang/src/places.rs"]
mod places;
#[path = "../../../rust/crates/lang/src/series_members.rs"]
mod series_members;
#[path = "../../../rust/crates/lang/src/series_step.rs"]
mod series_step;
#[path = "../../../rust/crates/typed-model/src/fence/authority_step.rs"]
mod authority_step;
#[path = "../../../rust/crates/format/src/segment_bitmap_step.rs"]
mod segment_bitmap_step;
#[path = "../../../rust/crates/typed-model/src/operators/maintained/vector_top_k_step.rs"]
mod vector_top_k_step;
#[path = "../../../rust/crates/geometry/src/admission_step.rs"]
mod admission_step;
#[path = "../../../rust/crates/geometry/src/operations_step.rs"]
mod operations_step;
#[path = "../../../rust/crates/plan/src/constants_step.rs"]
mod constants_step;

mod laws;

fn main() {}
