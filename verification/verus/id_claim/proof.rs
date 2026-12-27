#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/effects/src/plan/contract.rs"]
pub mod contract;
pub mod plan {
    pub use crate::contract;
    pub use crate::contract::{Next, Plan};
}

#[path = "../../../rust/crates/cell-registers/src/records/claim_run.rs"]
mod claim_run;
#[path = "../../../rust/crates/cell/src/lifecycle/region_recovery/import_run.rs"]
mod import_run;

mod laws;

fn main() {}
