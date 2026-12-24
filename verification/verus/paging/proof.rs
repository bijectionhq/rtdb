#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/page.rs"]
pub mod page;
#[path = "../../../rust/crates/value/src/page_merge.rs"]
pub mod page_merge;

mod laws;

fn main() {}
