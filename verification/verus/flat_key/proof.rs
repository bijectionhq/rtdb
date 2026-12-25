#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/truth.rs"]
pub mod truth;
#[path = "../../../rust/crates/value/src/float_bits.rs"]
pub mod float_bits;
#[path = "../../../rust/crates/value/src/scalar_order.rs"]
pub mod scalar_order;
#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/value/src/instant_text/instant.rs"]
pub mod instant;
#[path = "../../../rust/crates/value/src/native_order.rs"]
pub mod native_order;
#[path = "../../../rust/crates/value/src/key_order.rs"]
pub mod key_order;
#[path = "../../../rust/crates/value/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/value/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/value/src/lex_native.rs"]
pub mod lex_native;
#[path = "../../../rust/crates/value/src/flat_truth.rs"]
pub mod flat_truth;
#[path = "../../../rust/crates/value/src/tree.rs"]
pub mod tree;
#[path = "../../../rust/crates/value/src/order/local_time.rs"]
pub mod local_time;
#[path = "../../../rust/crates/value/src/order/key.rs"]
pub mod key;
#[path = "../../../rust/crates/value/src/order/settled.rs"]
pub mod settled;
#[path = "../../../rust/crates/value/src/order/node.rs"]
pub mod node;
pub mod instant_text { pub use crate::instant::Instant; }
pub mod order { pub use crate::key::OrderKey; }

#[path = "../../../rust/crates/query-operators/src/scalar_key/flat_key.rs"]
mod flat_key;

mod laws;

fn main() {}
