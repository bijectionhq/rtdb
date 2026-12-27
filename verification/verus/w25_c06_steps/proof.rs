#![feature(proc_macro_hygiene)]

extern crate self as rtdb_typed_model;

#[path = "../../../rust/crates/typed-model/src/filter/instants.rs"]
pub mod instants;
pub mod filter { pub use crate::instants; }
#[path = "../../../rust/crates/typed-model/src/model/valid_time.rs"]
pub mod valid_time;
pub mod model { pub use crate::valid_time::{self, ValidTime}; }

#[path = "../../../rust/crates/session/src/scoped_writer/admission_step.rs"]
mod admission_step;
#[path = "../../../rust/crates/typed-engine/src/temporal_join/join_step.rs"]
mod join_step;
#[path = "../../../rust/crates/tx-contract/src/diagnostic/charges.rs"]
mod charges;
#[path = "../../../rust/crates/gc/src/retirement_review_step.rs"]
mod review_step;

mod laws;

fn main() {}
