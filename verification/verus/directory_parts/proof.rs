#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/field.rs"]
mod field;
#[path = "../../../rust/crates/format/src/page_directory/sections.rs"]
mod sections;
#[path = "../../../rust/crates/format/src/page_directory/parts.rs"]
mod parts;
#[path = "../../../rust/crates/format/src/zone_map/entry.rs"]
mod entry;
#[path = "../../../rust/crates/format/src/zone_map/summaries.rs"]
mod summaries;

mod laws;

fn main() {}
