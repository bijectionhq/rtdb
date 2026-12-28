#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/stretch.rs"]
pub mod stretch;


#[path = "../../../rust/crates/submit/src/submit/sorts.rs"]
mod sorts;

mod laws;

fn main() {}
