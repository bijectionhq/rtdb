#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
mod big_endian;

#[path = "../../../rust/crates/value/src/index_key/ordered.rs"]
mod ordered;

#[path = "../../../rust/crates/value/src/index_key/field.rs"]
mod field;

mod index_key {
    pub use crate::field::{ordered_instant, signed_spec, signed_words, split_instant};
}

#[path = "../../../rust/crates/value/src/id/handle.rs"]
mod handle;

mod laws;

fn main() {}
