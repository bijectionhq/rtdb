#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/format/src/field.rs"]
mod field;
#[path = "../../../rust/crates/format/src/run_index/prefix.rs"]
mod prefix;
#[path = "../../../rust/crates/format/src/run_index/header.rs"]
mod header;

mod laws;

fn main() {}
