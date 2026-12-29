#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
mod timestamp;
pub use timestamp::Timestamp;
#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
pub mod algebra { pub use crate::algebra_cut as cut; }

#[path = "../../../rust/crates/fold-core/src/temporal/event_step.rs"]
mod event_step;
#[path = "../../../rust/crates/fold-core/src/temporal/order_step.rs"]
mod order_step;
#[path = "../../../rust/crates/fold-core/src/temporal/ceiling_step.rs"]
mod ceiling_step;
#[path = "../../../rust/crates/fold-core/src/temporal/row_step.rs"]
mod row_step;
#[path = "../../../rust/crates/fold-core/src/temporal/row_ceiling.rs"]
mod row_ceiling;

mod laws;

fn main() {}
