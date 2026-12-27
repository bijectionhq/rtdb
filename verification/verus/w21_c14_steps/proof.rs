#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/compat/type_edn_step.rs"]
mod type_edn_step;
#[path = "../../../rust/crates/cell-membership/src/membership/agent_step.rs"]
mod agent_step;
#[path = "../../../rust/crates/lang/src/like_step.rs"]
mod like_step;
#[path = "../../../rust/crates/row-deadline-store/src/page_sweep_step.rs"]
mod page_sweep_step;
#[path = "../../../rust/crates/cell/src/lifecycle/region_recovery/enrollment_step.rs"]
mod enrollment_step;
#[path = "../../../rust/crates/geometry/src/predicates/evaluation_step.rs"]
mod evaluation_step;

mod laws;

fn main() {}
