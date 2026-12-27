#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/lex_native.rs"]
pub mod lex_native;
#[path = "../../../rust/crates/value/src/index_key/bound.rs"]
pub mod bound;

pub mod index_key {
    pub use crate::bound::*;
}

#[path = "../../../rust/crates/typed/src/key_walk.rs"]
pub mod key_walk;
#[path = "../../../rust/crates/typed/src/read/walk_ranges.rs"]
pub mod walk_ranges;

fn main() {}
