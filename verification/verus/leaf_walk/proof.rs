#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/storage-encoding/src/algebra/heap.rs"]
pub mod algebra_heap;
pub mod algebra { pub use crate::algebra_heap as heap; }

#[path = "../../../rust/crates/typed-engine/src/read/first_rows.rs"]
pub mod first_rows;
pub mod read { pub use crate::first_rows; }

#[path = "../../../rust/crates/typed-engine/src/query/leaf_walk.rs"]
pub mod leaf_walk;

mod laws;

fn main() {}
