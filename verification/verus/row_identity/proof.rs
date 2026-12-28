#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;

#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/lex_native.rs"]
mod lex_native;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
mod big_endian;

#[path = "../../../rust/crates/storage-encoding/src/signed_word.rs"]
pub mod signed_word;

#[path = "../../../rust/crates/storage-encoding/src/id/handle.rs"]
mod handle;

#[path = "../../../rust/crates/storage-encoding/src/id/entity.rs"]
mod entity;

#[path = "../../../rust/crates/storage-encoding/src/id/placed.rs"]
mod placed;

#[path = "../../../rust/crates/storage-encoding/src/id/iid.rs"]
mod iid;

#[path = "../../../rust/crates/storage-encoding/src/id/place.rs"]
mod place;

#[path = "../../../rust/crates/storage-encoding/src/id/placing.rs"]
mod placing;

#[path = "../../../rust/crates/storage-encoding/src/id/placement_class.rs"]
mod placement_class;

#[path = "../../../rust/crates/storage-encoding/src/id/placement_rule.rs"]
mod placement_rule;

#[path = "../../../rust/crates/storage-encoding/src/id/table.rs"]
mod table;
pub mod id { pub use crate::table::TableRef; }

#[path = "../../../rust/crates/storage-encoding/src/id/receipts.rs"]
mod receipts;

mod laws;

fn main() {}
