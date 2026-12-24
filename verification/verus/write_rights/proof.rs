#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/tx/src/model/effect_use.rs"]
mod effect_use;
#[path = "../../../rust/crates/trust/src/rights/grant_step.rs"]
mod grant_step;
mod laws;
#[path = "../../../rust/crates/trust/src/rights/set.rs"]
mod set;
#[path = "../../../rust/crates/trust/src/rights/write_step.rs"]
mod write_step;

fn main() {}
