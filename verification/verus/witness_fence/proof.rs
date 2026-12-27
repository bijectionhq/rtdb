#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;
extern crate self as rtdb_unit_store;

#[path = "../../../rust/crates/effects/src/plan/contract.rs"]
pub mod contract;
pub mod plan {
    pub use crate::contract;
    pub use crate::contract::{Next, Plan};
}

#[path = "../../../rust/crates/unit-store/src/ephemeral/fence_step.rs"]
mod fence_step;
pub mod ephemeral {
    pub use crate::fence_step::WitnessFence;
}
#[path = "../../../rust/crates/reclaim-ledger/src/held_answers/reserve_run.rs"]
mod reserve_run;
#[path = "../../../rust/crates/reclaim-ledger/src/held_answers/hold_run.rs"]
mod hold_run;

mod laws;

fn main() {}
