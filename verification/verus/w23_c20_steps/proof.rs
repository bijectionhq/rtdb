#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/resolve/src/resolver/writer_batch_step.rs"]
mod writer_batch_step;
#[path = "../../../rust/crates/row-deadline-store/src/stored_step.rs"]
mod stored_step;
#[path = "../../../rust/crates/cell/src/lifecycle/desk/refused_step.rs"]
mod refused_step;
#[path = "../../../rust/crates/columnar/src/batch_work_step.rs"]
mod batch_work_step;
#[path = "../../../rust/crates/maintenance/src/compact/cohort_step.rs"]
mod cohort_step;
#[path = "../../../rust/crates/maintenance/src/merge/schema_step.rs"]
mod schema_step;

mod laws;

fn main() {}
