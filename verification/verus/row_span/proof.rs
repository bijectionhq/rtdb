#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;
#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/scalar/src/lawful_keys.rs"]
pub mod lawful_keys;
#[path = "../../../rust/crates/scalar/src/timestamp_order.rs"]
pub mod timestamp_order;
#[path = "../../../rust/crates/value/src/interval_step.rs"]
pub mod interval_step;
#[path = "../../../rust/crates/value/src/time/interval.rs"]
pub mod interval;
pub mod time { pub use crate::interval::Interval; }
#[path = "../../../rust/crates/tx-contract/src/valid_time/written.rs"]
pub mod written;
#[path = "../../../rust/crates/tx-contract/src/valid_time/span.rs"]
pub mod span;

mod laws;

fn main() {}
