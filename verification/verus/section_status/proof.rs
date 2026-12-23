#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/index/section_status.rs"]
mod production;

#[path = "../../../rust/crates/catalog/src/cold_manifest/recorded_sections.rs"]
mod recorded_sections;

mod laws;

fn main() {}
