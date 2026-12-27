#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/value/src/framing.rs"]
pub mod framing;
#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/codec.rs"]
pub mod codec;
#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/value/src/index_key/ordered.rs"]
mod ordered;
#[path = "../../../rust/crates/value/src/index_key/field.rs"]
mod field;

/// The module of `rtdb-value` that has it.
pub mod index_key {
    pub use crate::field::{signed_order, signed_spec};
}

#[path = "../../../rust/crates/typed-model/src/bound/timeline/span.rs"]
mod span;
#[path = "../../../rust/crates/typed-model/src/bound/timeline/scan.rs"]
mod scan;
#[path = "../../../rust/crates/typed-model/src/bound/timeline/place.rs"]
mod place;
#[path = "../../../rust/crates/typed-model/src/bound/timeline/tree.rs"]
mod tree;
#[path = "../../../rust/crates/typed-model/src/bound/timeline/stored.rs"]
mod stored;
#[path = "../../../rust/crates/typed-model/src/bound/timeline/node_bytes.rs"]
mod node_bytes;

mod laws;

fn main() {}
