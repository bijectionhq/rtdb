#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/storage-encoding/src/time_step.rs"]
mod time_step;
#[path = "../../../rust/crates/plan/src/patch_step.rs"]
mod patch_step;
#[path = "../../../rust/crates/query/src/scan_budget_step.rs"]
mod scan_budget_step;
#[path = "../../../rust/crates/query/src/scan_admission_step.rs"]
mod scan_admission_step;
#[path = "../../../rust/crates/cell/src/lifecycle/seats/terminal_step.rs"]
mod terminal_step;
#[path = "../../../rust/crates/columnar/src/client_input_step.rs"]
mod client_input_step;

#[path = "../../../rust/crates/storage-encoding/src/client_input/parameter_step.rs"]
mod parameter_step;

mod laws;

fn main() {}
