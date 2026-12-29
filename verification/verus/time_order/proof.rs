#![feature(proc_macro_hygiene)]

extern crate self as rtdb_scalar;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/truth.rs"]
mod truth;
#[path = "../../../rust/crates/scalar/src/float_bits.rs"]
mod float_bits;
#[path = "../../../rust/crates/scalar/src/scalar_order.rs"]
mod scalar_order;
#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/instant_text/instant.rs"]
mod instant;
#[path = "../../../rust/crates/storage-encoding/src/logical/time_unit.rs"]
mod time_unit;
#[path = "../../../rust/crates/storage-encoding/src/order/local_time.rs"]
mod local_time;
mod instant_text { pub use crate::instant::Instant; }

mod laws;

fn main() {}
