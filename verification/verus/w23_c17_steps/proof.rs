#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/query-operators/src/result/funding.rs"]
mod funding;
#[path = "../../../rust/crates/tx/src/transact/fences_step.rs"]
mod fences_step;
#[path = "../../../rust/crates/cell-ingress/src/ingress_step.rs"]
mod ingress_step;
#[path = "../../../rust/crates/fold-persisted/src/history/custody_edep_step.rs"]
mod custody_edep_step;
#[path = "../../../rust/crates/log/src/head_annex_step.rs"]
mod head_annex_step;
#[path = "../../../rust/crates/plan/src/allocation_step.rs"]
mod allocation_step;

mod laws;

fn main() {}
