#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/truth.rs"]
mod truth;
#[path = "../../../rust/crates/value/src/float_bits.rs"]
mod float_bits;
#[path = "../../../rust/crates/value/src/scalar_order.rs"]
mod scalar_order;
#[path = "../../../rust/crates/value/src/timestamp.rs"]
mod timestamp;
#[path = "../../../rust/crates/value/src/instant_text/instant.rs"]
mod instant;
#[path = "../../../rust/crates/value/src/native_order.rs"]
mod native_order;
#[path = "../../../rust/crates/value/src/order/local_time.rs"]
mod local_time;
#[path = "../../../rust/crates/value/src/order/key.rs"]
mod key;
#[path = "../../../rust/crates/value/src/order/coefficient.rs"]
mod coefficient;
mod instant_text { pub use crate::instant::Instant; }

mod laws;

fn main() {}
