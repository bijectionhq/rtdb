#![feature(proc_macro_hygiene)]

extern crate self as rtdb_fold_persisted;
#[path = "../../../rust/crates/fold-persisted/src/history/held_copies_step.rs"]
pub mod held_copies_step;
pub mod history { pub use crate::held_copies_step; }

#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/closing_step.rs"]
mod closing_step;

mod laws;

fn main() {}
