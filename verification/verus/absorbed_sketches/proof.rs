#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/run-plan/src/contract.rs"]
pub mod contract;
pub mod plan {
    pub use crate::contract;
    pub use crate::contract::{Next, Plan};
}

#[path = "../../../rust/crates/fold-persisted/src/catalog_image/pages/absorb_read.rs"]
pub mod absorb_read;

mod laws;

fn main() {}
