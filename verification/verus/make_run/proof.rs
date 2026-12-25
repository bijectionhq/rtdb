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

#[path = "../../../rust/crates/keys/src/bucket/make_run.rs"]
mod make_run;

mod laws;

fn main() {}
