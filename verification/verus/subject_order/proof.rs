#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/lex_native.rs"]
pub mod lex_native;
#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/value/src/index_key/bound.rs"]
pub mod bound;
#[path = "../../../rust/crates/value/src/index_key/ordered.rs"]
pub mod ordered;
#[path = "../../../rust/crates/value/src/index_key/field.rs"]
pub mod field;
#[path = "../../../rust/crates/value/src/index_key/order.rs"]
pub mod order;
pub mod index_key { pub use crate::bound::*; }
#[path = "../../../rust/crates/value/src/algebra/heap.rs"]
pub mod algebra_heap;
pub mod algebra { pub use crate::algebra_heap as heap; }

#[path = "../../../rust/crates/value/src/page.rs"]
pub mod page;
#[path = "../../../rust/crates/value/src/page_merge.rs"]
pub mod page_merge;

mod ordered_merge;
mod laws;

fn main() {}
