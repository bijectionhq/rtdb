#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/storage-encoding/src/format_tag.rs"]
pub mod format_tag;

#[path = "../../../rust/crates/keys/src/bucket/stored_key.rs"]
mod stored_key;

mod laws;

fn main() {}
