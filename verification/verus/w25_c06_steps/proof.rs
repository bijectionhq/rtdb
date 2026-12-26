#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed/src/filter/instants.rs"]
pub mod instants;
pub mod filter { pub use crate::instants; }
#[path = "../../../rust/crates/typed/src/model/valid_time.rs"]
pub mod valid_time;
pub mod model { pub use crate::valid_time::{self, ValidTime}; }

#[path = "../../../rust/crates/session/src/scoped_writer/admission_step.rs"]
mod admission_step;
#[path = "../../../rust/crates/cell-records/src/fences/rebuild/drain_step.rs"]
mod drain_step;
#[path = "../../../rust/crates/typed/src/temporal_join/join_step.rs"]
mod join_step;
#[path = "../../../rust/crates/format/src/diagnostic/charges.rs"]
mod charges;
#[path = "../../../rust/crates/erasure/src/passes/collection/erase_retirement/review_step.rs"]
mod review_step;

mod laws;

fn main() {}
