#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/effects/src/actor/exclusive.rs"]
pub mod exclusive;
pub mod actor { pub use crate::exclusive; }

#[path = "../../../rust/crates/telemetry/src/metric_export/stepping.rs"]
mod stepping;

mod laws;

fn main() {}
