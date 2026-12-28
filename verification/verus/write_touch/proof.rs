#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/lex_native.rs"]
pub mod lex_native;
#[path = "../../../rust/crates/storage-encoding/src/index_key/span.rs"]
pub mod span;
pub mod index_key { pub use crate::span::*; }

#[path = "../../../rust/crates/storage-encoding/src/id/placed.rs"]
mod placed;
#[path = "../../../rust/crates/storage-encoding/src/id/iid.rs"]
mod iid;
pub mod id { pub use crate::iid::Iid; }
#[path = "../../../rust/crates/storage-encoding/src/iid_order.rs"]
pub mod iid_order;

#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/footprint/reach.rs"]
mod reach;
#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/footprint/touch.rs"]
mod touch;

mod laws;

fn main() {}
