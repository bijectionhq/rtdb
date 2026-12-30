#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/unit-contract/src/collection_kind_step.rs"]
mod collection_kind_step;
#[path = "../../../rust/crates/cell-registers/src/records/quarantine_step.rs"]
mod quarantine_step;
#[path = "../../../rust/crates/fold-persisted/src/persisted/section_read/derive_step.rs"]
mod derive_step;
#[path = "../../../rust/crates/index/src/kept_total_step.rs"]
mod kept_total_step;
#[path = "../../../rust/crates/query/src/index_source_step.rs"]
mod index_source_step;

mod laws;

fn main() {}
