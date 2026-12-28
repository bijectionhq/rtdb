#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/storage-encoding/src/index_key/bound.rs"]
pub mod bound;
pub mod index_key { pub use crate::bound::*; }
#[path = "../../../rust/crates/storage-encoding/src/algebra/heap.rs"]
pub mod algebra_heap;
pub mod algebra { pub use crate::algebra_heap as heap; }

#[path = "../../../rust/crates/query/src/sections/ordered_merge/selection.rs"]
mod selection;
#[path = "../../../rust/crates/storage-encoding/src/ordered_merge/page.rs"]
mod page;
#[path = "../../../rust/crates/storage-encoding/src/ordered_merge/position.rs"]
mod position;
#[path = "../../../rust/crates/storage-encoding/src/ordered_merge/keyset.rs"]
mod keyset;

mod laws;
#[path = "../../../rust/crates/adapter-services/src/protocol/interests/interval_step.rs"]
mod interval_step;
#[path = "../../../rust/crates/adapter-services/src/protocol/interests/interval_tree.rs"]
mod interval_tree;

fn main() {}
