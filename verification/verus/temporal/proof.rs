#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
mod timestamp;
pub use timestamp::Timestamp;

#[path = "../../../rust/crates/fold-core/src/temporal/event_step.rs"]
mod events;
#[path = "../../../rust/crates/fold-core/src/temporal/order_step.rs"]
mod ordering;
#[path = "../../../rust/crates/fold-core/src/temporal/basis_step.rs"]
mod basis;
#[path = "../../../rust/crates/fold-core/src/temporal/ceiling_step.rs"]
mod ceiling;

#[path = "../../../rust/crates/fold-core/src/temporal/repr/steps.rs"]
mod representation;
#[path = "../../../rust/crates/storage-encoding/src/valid_coverage.rs"]
pub mod valid_coverage;

mod laws;
mod link_projection;

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
pub mod algebra { pub use crate::algebra_cut as cut; }

fn main() {}
