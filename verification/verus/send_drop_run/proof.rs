#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/effects/src/plan/contract.rs"]
pub mod contract;
pub mod plan {
    pub use crate::contract;
    pub use crate::contract::{Next, Plan};
}

#[path = "../../../rust/crates/reclaim-ledger/src/collection/retirement.rs"]
mod retirement;
#[path = "../../../rust/crates/reclaim-ledger/src/collection/send_drop_run.rs"]
mod send_drop_run;

mod laws;

fn main() {}
