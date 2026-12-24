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
#[path = "../../../rust/crates/value/src/key_order.rs"]
mod key_order;
#[path = "../../../rust/crates/value/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/value/src/lex_native.rs"]
mod lex_native;
#[path = "../../../rust/crates/value/src/byte_order_keys.rs"]
mod byte_order_keys;
#[path = "../../../rust/crates/value/src/order/local_time.rs"]
mod local_time;
#[path = "../../../rust/crates/value/src/order/key.rs"]
mod key;
#[path = "../../../rust/crates/value/src/order/settled.rs"]
mod settled;
#[path = "../../../rust/crates/value/src/order/interval.rs"]
mod interval;
#[path = "../../../rust/crates/value/src/order/compared.rs"]
mod compared;
mod instant_text { pub use crate::instant::Instant; }

mod laws;

fn main() {}
