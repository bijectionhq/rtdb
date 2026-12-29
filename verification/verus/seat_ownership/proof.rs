#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/tenure.rs"]
mod tenure;

#[path = "../../../rust/crates/cell-membership/src/membership/absence_step.rs"]
mod absence;

#[path = "../../../rust/crates/cell/src/stage.rs"]
mod stage;

#[path = "../../../rust/crates/cell/src/lifecycle/succession.rs"]
pub mod succession;

pub mod lifecycle {
    pub use crate::succession;
}

#[path = "../../../rust/crates/cell/src/observed/observation_step.rs"]
mod observation_step;

#[path = "../../../rust/crates/cell/src/lifecycle/seats/evidence/receipt_step.rs"]
mod receipt_step;

mod laws;

fn main() {}
