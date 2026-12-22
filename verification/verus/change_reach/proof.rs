#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/lex.rs"]
pub mod lex;

#[path = "../../../rust/crates/value/src/big_endian.rs"]
pub mod big_endian;

#[path = "../../../rust/crates/value/src/float_bits.rs"]
pub mod float_bits;

#[path = "../../../rust/crates/value/src/index_key/bound.rs"]
pub mod bound;

#[path = "../../../rust/crates/value/src/index_key/ordered.rs"]
pub mod ordered;

#[path = "../../../rust/crates/value/src/index_key/field.rs"]
pub mod field;

pub mod index_key {
    pub use crate::bound::*;
    pub use crate::field::{split_extends, words_split};
    pub use crate::ordered::*;

    pub type KeyRange = (Vec<u8>, Vec<u8>);
}

#[path = "../../../rust/crates/typed/src/seek/posting.rs"]
pub mod posting;

#[path = "../../../rust/crates/typed/src/seek/reach.rs"]
pub mod reach;

mod laws;

fn main() {}
