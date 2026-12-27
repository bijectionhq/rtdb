#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;

#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/lex_native.rs"]
mod lex_native;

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

#[path = "../../../rust/crates/value/src/id/entity.rs"]
mod entity;

#[path = "../../../rust/crates/value/src/id/placed.rs"]
mod placed;

#[path = "../../../rust/crates/value/src/id/iid.rs"]
mod iid;

#[path = "../../../rust/crates/value/src/id/place.rs"]
mod place;

#[path = "../../../rust/crates/value/src/id/placing.rs"]
mod placing;

#[path = "../../../rust/crates/value/src/id/placement_class.rs"]
mod placement_class;

#[path = "../../../rust/crates/value/src/id/placement_rule.rs"]
mod placement_rule;

#[path = "../../../rust/crates/value/src/id/table.rs"]
mod table;

mod laws;

fn main() {}
