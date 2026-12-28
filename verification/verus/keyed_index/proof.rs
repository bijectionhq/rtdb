#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/storage-encoding/src/id/placed.rs"]
mod placed;
#[path = "../../../rust/crates/storage-encoding/src/id/iid.rs"]
mod iid;
pub mod id { pub use crate::iid::Iid; }
#[path = "../../../rust/crates/storage-encoding/src/iid_order.rs"]
pub mod iid_order;

#[path = "../../../rust/crates/storage-encoding/src/keyed.rs"]
pub mod keyed;
#[path = "../../../rust/crates/storage-encoding/src/keyed_step.rs"]
mod keyed_step;
#[path = "../../../rust/crates/storage-encoding/src/keyed_index.rs"]
pub mod keyed_index;
mod laws;

fn main() {}
