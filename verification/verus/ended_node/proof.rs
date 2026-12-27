#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/effects/src/plan/contract.rs"]
pub mod contract;
pub mod plan {
    pub use crate::contract;
    pub use crate::contract::{Next, Plan};
}

#[path = "../../../rust/crates/cell-custody/src/logkeeper_logs/settle_node.rs"]
mod settle_node;

#[path = "../../../rust/crates/log/src/ended_node/covered_end.rs"]
mod covered_end;

mod laws;

fn main() {}
