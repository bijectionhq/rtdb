#![feature(proc_macro_hygiene)]

mod laws;
#[path = "../../../rust/crates/trust/src/access_step.rs"]
mod access_step;
#[path = "../../../rust/crates/trust/src/access/bits.rs"]
mod bits;
#[path = "../../../rust/crates/trust/src/rights/grant_step.rs"]
mod grant_step;
#[path = "../../../rust/crates/trust/src/rights/write_step.rs"]
mod write_step;
#[path = "../../../rust/crates/trust/src/rights/set.rs"]
mod set;
mod rights { pub use crate::set::{Right, RightSet}; }

fn main() {}
