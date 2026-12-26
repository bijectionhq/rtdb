#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/session/src/serving/multi/cut_step.rs"]
mod cut_step;
#[path = "../../../rust/crates/host/src/driver/ending_step.rs"]
mod ending_step;
#[path = "../../../rust/crates/adapter-server/src/cell/lifecycle/reads/fork_page_step.rs"]
mod fork_page_step;
#[path = "../../../rust/crates/adapter-server/src/cell/lifecycle/loss_holds/loss_step.rs"]
mod loss_step;
#[path = "../../../rust/crates/fold-persisted/src/catalog/pages/section_sizes/section_step.rs"]
mod section_step;
#[path = "../../../rust/crates/value/src/canonical_size/size_step.rs"]
mod size_step;

mod laws;

fn main() {}
