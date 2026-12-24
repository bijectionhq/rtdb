#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/effects/src/plan/contract.rs"]
pub mod contract;
pub mod plan {
    pub use crate::contract;
    pub use crate::contract::{Next, Plan};
}

#[path = "../../../rust/crates/writer/src/pipeline/flush/drop_scope.rs"]
mod drop_scope;

#[path = "../../../rust/crates/writer/src/pipeline/flush/segment_sweep.rs"]
mod segment_sweep;

mod laws;

fn main() {}
