#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/effects/src/plan/contract.rs"]
pub mod contract;
#[path = "../../../rust/crates/effects/src/plan/driver.rs"]
pub mod driver;
#[path = "../../../rust/crates/effects/src/plan/lent.rs"]
pub mod lent;

mod dropped;
mod laws;

fn main() {}
