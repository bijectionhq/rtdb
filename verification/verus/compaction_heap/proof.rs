#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/maintenance/src/merge/row_heap.rs"]
mod production;

mod laws;

extern crate self as rtdb_value;
#[path = "../../../rust/crates/value/src/algebra/heap.rs"]
pub mod algebra_heap;
pub mod algebra { pub use crate::algebra_heap as heap; }

fn main() {}
