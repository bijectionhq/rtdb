#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/storage-encoding/src/field.rs"]
mod field;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
mod big_endian;

#[path = "../../../rust/crates/domain/src/rendezvous/prefix.rs"]
mod prefix;

#[path = "../../../rust/crates/domain/src/publication/header.rs"]
mod header;

#[path = "../../../rust/crates/log/src/head_annex/optional.rs"]
mod optional;

#[path = "../../../rust/crates/log/src/held_votes/entry.rs"]
mod entry;

mod laws;

fn main() {}
