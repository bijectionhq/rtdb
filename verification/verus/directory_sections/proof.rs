#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/storage-encoding/src/field.rs"]
mod field;

#[path = "../../../rust/crates/format/src/page_directory/sections.rs"]
mod sections;

#[path = "../../../rust/crates/format/src/page_directory/page_directory_step.rs"]
mod page_directory_step;

mod laws;

fn main() {}
