#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/cell/src/lifecycle/acts_w50_step.rs"]
mod acts_w50_step;
#[path = "../../../rust/crates/cell/src/lifecycle/acts/suspension_w50_step.rs"]
mod suspension_w50_step;
#[path = "../../../rust/crates/cell/src/lifecycle/acts/verbs_w50_step.rs"]
mod verbs_w50_step;
#[path = "../../../rust/crates/text-epochs/src/epochs/sources_step.rs"]
mod sources_step;

#[path = "../../../rust/crates/cell/src/lifecycle/seats/seats_step.rs"]
mod seats_step;

#[path = "../../../rust/crates/cell/src/tenure.rs"]
mod tenure;

mod laws;

fn main() {}
