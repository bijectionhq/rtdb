#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/flight-sql/src/execute_w46_step.rs"]
mod execute_w46_step;
#[path = "../../../rust/crates/trust/src/principal/principal_w46_step.rs"]
mod principal_w46_step;
#[path = "../../../rust/crates/trust/src/rights/set.rs"]
mod set;
mod rights { pub use crate::set::{Right, RightSet}; }

mod laws;

fn main() {}
