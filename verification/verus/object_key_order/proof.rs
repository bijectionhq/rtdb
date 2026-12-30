#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/text_order.rs"]
pub mod text_order;
#[path = "../../../rust/crates/storage-encoding/src/object/path.rs"]
pub mod key_path;
pub mod object { pub use crate::key_path as path; }
#[path = "../../../rust/crates/unit-contract/src/key/path.rs"]
mod path;
pub use path::ObjectKey;
#[path = "../../../rust/crates/unit-contract/src/key/space.rs"]
mod space;
pub use space::FamilySpace;
#[path = "../../../rust/crates/unit-contract/src/key/order.rs"]
mod order;
#[path = "../../../rust/crates/scalar/src/comparison.rs"]
mod comparison;
#[path = "../../../rust/crates/scalar/src/lookup.rs"]
mod lookup;

mod laws;

fn main() {}
