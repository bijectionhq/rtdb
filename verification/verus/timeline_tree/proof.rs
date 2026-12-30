#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_storage_encoding;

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
#[path = "../../../rust/crates/scalar/src/lawful_keys.rs"]
pub mod lawful_keys;
#[path = "../../../rust/crates/storage-encoding/src/signed_word.rs"]
pub mod signed_word;

#[path = "../../../rust/crates/bounds/src/bound/timeline/span.rs"]
mod span;
#[path = "../../../rust/crates/bounds/src/bound/timeline/scan.rs"]
mod scan;
#[path = "../../../rust/crates/bounds/src/bound/timeline/at_order.rs"]
mod at_order;
#[path = "../../../rust/crates/bounds/src/bound/timeline/place.rs"]
mod place;
#[path = "../../../rust/crates/bounds/src/bound/timeline/tree.rs"]
mod tree;
#[path = "../../../rust/crates/bounds/src/bound/timeline/stored.rs"]
mod stored;
#[path = "../../../rust/crates/bounds/src/bound/timeline/node_bytes.rs"]
mod node_bytes;

mod laws;

fn main() {}
