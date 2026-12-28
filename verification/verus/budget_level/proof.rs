#![feature(proc_macro_hygiene)]

// The mounted sources name the crate that owns the rule of admission.
extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/budget/limits.rs"]
pub mod budget;
#[path = "../../../rust/crates/budget/src/memory/held.rs"]
mod held;
#[path = "../../../rust/crates/budget/src/memory/levels.rs"]
mod levels;
#[path = "../../../rust/crates/budget/src/memory/turns/step.rs"]
mod turn_step;

mod laws;

fn main() {}
