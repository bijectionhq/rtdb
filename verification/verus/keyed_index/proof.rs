#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/value/src/id/placed.rs"]
mod placed;
#[path = "../../../rust/crates/value/src/id/iid.rs"]
mod iid;
pub mod id { pub use crate::iid::Iid; }
#[path = "../../../rust/crates/value/src/iid_order.rs"]
pub mod iid_order;

#[path = "../../../rust/crates/value/src/keyed.rs"]
pub mod keyed;
#[path = "../../../rust/crates/value/src/keyed_index.rs"]
pub mod keyed_index;
mod laws;

fn main() {}
