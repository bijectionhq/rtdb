#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/maintenance/src/compact/visit_step.rs"]
mod visit_step;
#[path = "../../../rust/crates/eval/src/fold_step.rs"]
mod fold_step;
#[path = "../../../rust/crates/fold-persisted/src/head/settlement/decision.rs"]
mod decision;
#[path = "../../../rust/crates/tx-derive/src/text_erase_step.rs"]
mod text_erase_step;
#[path = "../../../rust/crates/cell/src/admin_step.rs"]
mod admin_step;

mod laws;

fn main() {}
