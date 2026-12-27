#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-services/src/data/service/member_probe/descendant_step.rs"]
mod descendant_step;
#[path = "../../../rust/crates/unit-store/src/collection_kind_step.rs"]
mod collection_kind_step;
#[path = "../../../rust/crates/cell-registers/src/records/quarantine_step.rs"]
mod quarantine_step;
#[path = "../../../rust/crates/fold-persisted/src/index/derive_step.rs"]
mod derive_step;
#[path = "../../../rust/crates/index/src/kept_total_step.rs"]
mod kept_total_step;
#[path = "../../../rust/crates/query/src/index_source_step.rs"]
mod index_source_step;

mod laws;

fn main() {}
