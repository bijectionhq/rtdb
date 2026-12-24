#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/effects/src/plan/contract.rs"]
pub mod contract;
#[path = "../../../rust/crates/effects/src/plan/driver.rs"]
pub mod driver;

mod dropped;
mod laws;

fn main() {}
