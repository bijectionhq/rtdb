#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/effects/src/plan/contract.rs"]
pub mod contract;
pub mod plan {
    pub use crate::contract;
    pub use crate::contract::{Next, Plan};
}

#[path = "../../../rust/crates/cell-custody/src/logkeeper_logs/give_up.rs"]
mod give_up;

#[path = "../../../rust/crates/cell-registers/src/records/exit_limit.rs"]
mod exit_limit;

#[path = "../../../rust/crates/cell-registers/src/probe/pace.rs"]
mod pace;

mod laws;

fn main() {}
