#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/live/state/rebind_step.rs"]
mod rebind_step;
#[path = "../../../rust/crates/fold-persisted/src/live/state/slab_step.rs"]
mod slab_step;
#[path = "../../../rust/crates/fold-persisted/src/live/transaction/placing_step.rs"]
mod placing_step;

mod laws;

fn main() {}
