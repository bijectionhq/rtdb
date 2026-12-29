#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/index-section/src/section/section_step.rs"]
pub mod section_step;

#[path = "../../../rust/crates/cell/src/maintenance/due_queue/due_step.rs"]
pub mod due_step;

#[path = "../../../rust/crates/adapter-services/src/data/service/service_step.rs"]
pub mod service_step;

#[path = "../../../rust/crates/cell-registers/src/records/records_step.rs"]
pub mod records_step;

mod laws;

fn main() {}
