#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/unit-contract/src/layout_step.rs"]
mod layout_step;
#[path = "../../../rust/crates/gc/src/late_erase_step.rs"]
mod late_erase_step;
#[path = "../../../rust/crates/fold-persisted/src/history/edits_step.rs"]
mod edits_step;
#[path = "../../../rust/crates/domain/src/claim/footprint/limits.rs"]
mod limits;
#[path = "../../../rust/crates/domain/src/claim/claim_step.rs"]
mod claim_step;

mod laws;

fn main() {}
