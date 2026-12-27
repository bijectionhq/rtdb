#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/effects/src/plan/contract.rs"]
pub mod contract;
pub mod plan {
    pub use crate::contract;
    pub use crate::contract::{Next, Plan};
}

#[path = "../../../rust/crates/unit-store/src/lineage/membership.rs"]
pub mod membership;
#[path = "../../../rust/crates/unit-store/src/lineage/child_edit_run.rs"]
mod child_edit_run;

mod laws;

fn main() {}
