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
#[path = "../../../rust/crates/scalar/src/native_order.rs"]
mod native_order;
#[path = "../../../rust/crates/scalar/src/key_order.rs"]
mod key_order;
#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/scalar/src/lex_native.rs"]
mod lex_native;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
mod byte_order_keys;
#[path = "../../../rust/crates/storage-encoding/src/order/local_time.rs"]
mod local_time;
#[path = "../../../rust/crates/storage-encoding/src/order/key.rs"]
mod key;
#[path = "../../../rust/crates/storage-encoding/src/order/settled.rs"]
mod settled;
#[path = "../../../rust/crates/storage-encoding/src/order/interval.rs"]
mod interval;
#[path = "../../../rust/crates/storage-encoding/src/order/compared.rs"]
mod compared;
mod instant_text { pub use crate::instant::Instant; }

mod laws;

fn main() {}
