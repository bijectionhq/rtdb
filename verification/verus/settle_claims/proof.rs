#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/effects/src/plan/contract.rs"]
pub mod contract;
pub mod plan {
    pub use crate::contract;
    pub use crate::contract::{Next, Plan};
}

#[path = "../../../rust/crates/log/src/seat/settlement.rs"]
mod settlement;
#[path = "../../../rust/crates/log/src/seat/settle_claims.rs"]
mod settle_claims;

mod laws;

fn main() {}
