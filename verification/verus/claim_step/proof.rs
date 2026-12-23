#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/tx/src/claim_step.rs"]
mod claim_step;

extern crate self as rtdb_typed;
#[path = "../../../rust/crates/typed/src/liveness.rs"]
pub mod liveness;
pub mod model { pub use crate::liveness::{expiry_live_at, live}; }

mod laws;

fn main() {}
