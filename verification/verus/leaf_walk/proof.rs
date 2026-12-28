#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/storage-encoding/src/algebra/heap.rs"]
pub mod algebra_heap;
pub mod algebra { pub use crate::algebra_heap as heap; }

#[path = "../../../rust/crates/query-operators/src/first_rows.rs"]
pub mod first_rows;
extern crate self as rtdb_query_operators;

#[path = "../../../rust/crates/query/src/sections/query/leaf_walk.rs"]
pub mod leaf_walk;

mod laws;

fn main() {}
