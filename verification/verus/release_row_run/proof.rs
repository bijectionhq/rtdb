#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/effects/src/plan/contract.rs"]
pub mod contract;
pub mod plan {
    pub use crate::contract;
    pub use crate::contract::{Next, Plan};
}

#[path = "../../../rust/crates/reclaim-ledger/src/collection/release_row_run.rs"]
mod release_row_run;
#[path = "../../../rust/crates/reclaim-ledger/src/collection/release.rs"]
mod release;

mod laws;

fn main() {}
