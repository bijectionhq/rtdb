#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_effects;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/effects/src/plan/contract.rs"]
pub mod contract;
pub mod plan {
    pub use crate::contract;
    pub use crate::contract::{Next, Plan};
}

#[path = "../../../rust/crates/cell/src/lifecycle/seats/lose_run.rs"]
mod lose_run;

#[path = "../../../rust/crates/storage-encoding/src/algebra/join.rs"]
mod join;
pub mod algebra {
    pub(crate) use crate::join;
}
#[path = "../../../rust/crates/unit-store/src/lineage/fork_fence/drain_step.rs"]
mod drain_step;

mod laws;

fn main() {}
