#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/domain/src/table_versions/stated_step.rs"]
mod stated_step;
#[path = "../../../rust/crates/cell/src/lifecycle/region_recovery/history/born_step.rs"]
mod born_step;
#[path = "../../../rust/crates/query/src/scan/filter_step.rs"]
mod filter_step;
#[path = "../../../rust/crates/typed-model/src/query/join_chain/window_step.rs"]
mod window_step;
#[path = "../../../rust/crates/cell/src/head_evidence_step.rs"]
mod head_evidence_step;
#[path = "../../../rust/crates/format/src/batch/selected_step.rs"]
mod selected_step;

mod laws;

fn main() {}
