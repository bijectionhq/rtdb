#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-engine/src/operators/maintained/top_k/top_k_step.rs"]
mod top_k_step;
#[path = "../../../rust/crates/fold-persisted/src/history/restore/restore_step.rs"]
mod restore_step;
#[path = "../../../rust/crates/sql-indexes/src/search/search_step.rs"]
mod search_step;
#[path = "../../../rust/crates/cell-registers/src/records/receipt_reclamation/receipt_reclamation_step.rs"]
mod receipt_reclamation_step;
#[path = "../../../rust/crates/fold-persisted/src/catalog/roots/roots_step.rs"]
mod roots_step;
#[path = "../../../rust/crates/fold-persisted/src/catalog/roots/page_limit.rs"]
mod page_limit;
#[path = "../../../rust/crates/query-scan/src/page_metadata/page_metadata_step.rs"]
mod page_metadata_step;

mod laws;

fn main() {}
