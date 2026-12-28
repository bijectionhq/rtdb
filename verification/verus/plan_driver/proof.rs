#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/run-plan/src/contract.rs"]
pub mod contract;
#[path = "../../../rust/crates/run-plan/src/driver.rs"]
pub mod driver;
#[path = "../../../rust/crates/run-plan/src/lent.rs"]
pub mod lent;

mod dropped;
mod laws;

fn main() {}
