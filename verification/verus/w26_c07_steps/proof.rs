#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;

#[path = "../../../rust/crates/typed/src/filter/instants.rs"]
pub mod instants;
pub mod filter { pub use crate::instants; }
#[path = "../../../rust/crates/typed/src/model/valid_time.rs"]
pub mod valid_time;
pub mod model { pub use crate::valid_time::{self, ValidTime}; }
#[path = "../../../rust/crates/typed/src/submit/instant.rs"]
pub mod instant;

#[path = "../../../rust/crates/typed/src/submit/edit_time.rs"]
mod edit_time;
#[path = "../../../rust/crates/fold-persisted/src/sections/rows_step.rs"]
mod rows_step;
#[path = "../../../rust/crates/eval/src/run/column/scalars_step.rs"]
mod scalars_step;

mod laws;

fn main() {}
