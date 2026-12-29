#![feature(proc_macro_hygiene)]

// Mounted sources name the crate that owns the byte order.
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/id/placed.rs"]
mod placed;
#[path = "../../../rust/crates/storage-encoding/src/id/iid.rs"]
mod iid;
pub mod id { pub use crate::iid::Iid; }

extern crate self as rtdb_scalar;
extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;

#[path = "../../../rust/crates/scalar/src/big_endian_128.rs"]
pub mod big_endian_128;

#[path = "../../../rust/crates/format/src/iid_native.rs"]
mod iid_native;

#[path = "../../../rust/crates/storage-encoding/src/field.rs"]
mod field;

#[path = "../../../rust/crates/format/src/entity_history/tiling.rs"]
mod tiling;

#[path = "../../../rust/crates/format/src/entity_history/directory.rs"]
mod directory;

mod laws;

fn main() {}
