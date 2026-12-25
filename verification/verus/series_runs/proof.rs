#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/effects/src/plan/contract.rs"]
pub mod contract;
pub mod plan {
    pub use crate::contract;
    pub use crate::contract::{Next, Plan};
}

#[path = "../../../rust/crates/keys/src/key_state.rs"]
pub mod key_state;

#[path = "../../../rust/crates/keys/src/database_keys/series_runs.rs"]
mod series_runs;

mod laws;

fn main() {}
