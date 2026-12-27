#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
mod big_endian;
#[path = "../../../rust/crates/scalar/src/float_bits.rs"]
mod float_bits;
#[path = "../../../rust/crates/value/src/index_key/bound.rs"]
mod bound;
#[path = "../../../rust/crates/value/src/index_key/ordered.rs"]
mod ordered;
#[path = "../../../rust/crates/value/src/index_key/field.rs"]
mod field;
#[path = "../../../rust/crates/value/src/index_key/place.rs"]
mod place;
#[path = "../../../rust/crates/value/src/index_key/value.rs"]
mod value;
#[path = "../../../rust/crates/value/src/index_key/fields.rs"]
mod fields;

mod laws;

fn main() {}
