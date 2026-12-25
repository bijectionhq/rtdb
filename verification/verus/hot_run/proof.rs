#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/effects/src/plan/contract.rs"]
pub mod contract;
pub mod plan {
    pub use crate::contract;
    pub use crate::contract::{Next, Plan};
}

#[path = "../../../rust/crates/cell/src/lifecycle/end_run.rs"]
pub mod end_run;
pub mod lifecycle {
    pub use crate::end_run;
}

#[path = "../../../rust/crates/cell/src/lifecycle/seats/hot_run.rs"]
mod hot_run;

mod laws;

fn main() {}
