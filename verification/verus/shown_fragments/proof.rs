#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/scalar/src/lawful_keys.rs"]
pub mod lawful_keys;
#[path = "../../../rust/crates/scalar/src/timestamp_order.rs"]
pub mod timestamp_order;
pub use timestamp::Timestamp;
#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
pub mod algebra { pub use crate::algebra_cut as cut; }

#[path = "../../../rust/crates/value/src/interval_step.rs"]
pub mod interval_step;
#[path = "../../../rust/crates/value/src/time/interval.rs"]
pub mod interval;
#[path = "../../../rust/crates/storage-encoding/src/time/event_op.rs"]
pub mod event_op;
pub mod time { pub use crate::{event_op::EventOp, interval::{Interval, TemporalBounds}}; }
#[path = "../../../rust/crates/storage-encoding/src/valid_coverage.rs"]
pub mod valid_coverage;

#[path = "../../../rust/crates/fold-core/src/each_step.rs"]
mod each_step;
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
#[path = "../../../rust/crates/fold-core/src/temporal/shown_step.rs"]
mod shown_step;

mod laws;

fn main() {}
