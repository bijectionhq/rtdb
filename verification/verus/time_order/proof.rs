#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/scalar/src/truth.rs"]
mod truth;
#[path = "../../../rust/crates/scalar/src/float_bits.rs"]
mod float_bits;
#[path = "../../../rust/crates/scalar/src/scalar_order.rs"]
mod scalar_order;
#[path = "../../../rust/crates/value/src/timestamp.rs"]
mod timestamp;
#[path = "../../../rust/crates/value/src/instant_text/instant.rs"]
mod instant;
#[path = "../../../rust/crates/value/src/logical/time_unit.rs"]
mod time_unit;
#[path = "../../../rust/crates/value/src/order/local_time.rs"]
mod local_time;
mod instant_text { pub use crate::instant::Instant; }

mod laws;

fn main() {}
