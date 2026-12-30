#![feature(proc_macro_hygiene)]

extern crate self as rtdb_scalar;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/scalar/src/lawful_keys.rs"]
mod lawful_keys;
#[path = "../../../rust/crates/scalar/src/timestamp_order.rs"]
mod timestamp_order;

#[path = "../../../rust/crates/domain/src/lapse/deadline.rs"]
mod deadline;
#[path = "../../../rust/crates/domain/src/lapse/witnessed.rs"]
mod witnessed;
#[path = "../../../rust/crates/domain/src/lapse/clock_bounds.rs"]
mod clock_bounds;
#[path = "../../../rust/crates/domain/src/lapse/stamp.rs"]
mod stamp;
#[path = "../../../rust/crates/domain/src/time/window.rs"]
mod window;

mod laws;

fn main() {}
