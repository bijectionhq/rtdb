#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

pub mod time {
    use vstd::prelude::*;

    verus! {
    #[derive(Clone, Copy)]
    pub enum EventOp { Put, Delete, Erase, Redacted }
    }
}

#[path = "../../../rust/crates/fold-core/src/temporal/repr/steps.rs"]
mod steps;
#[path = "../../../rust/crates/fold-core/src/temporal/repr/cell_step.rs"]
mod cell_step;

mod laws;

fn main() {}
