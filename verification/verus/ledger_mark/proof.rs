#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

pub mod time {
    use vstd::prelude::*;

    verus! {
    #[derive(Clone, Copy)]
    pub enum EventOp { Put, Delete, Erase, Redacted }
    }
}

#[path = "../../../rust/crates/fold-core/src/erasure/mask_step.rs"]
mod mask_step;

#[path = "../../../rust/crates/fold-core/src/erasure/ledger_mark.rs"]
mod ledger_mark;

mod laws;

fn main() {}
