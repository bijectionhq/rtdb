#![feature(proc_macro_hygiene)]

extern crate self as rtdb_cell;
pub mod lifecycle {
    pub use crate::fork_list_step;
}
#[path = "../../../rust/crates/adapter-services/src/cell/lifecycle/suspension_step.rs"]
mod suspension_step;
mod laws;

fn main() {}
