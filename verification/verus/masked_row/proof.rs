#![feature(proc_macro_hygiene)]

extern crate self as rtdb_fold_core;
extern crate self as rtdb_value;

/// The operations `mask_step.rs` matches. Its exhaustive match compiles against this declaration and the crate's.
pub mod time {
    use vstd::prelude::*;

    verus! {
    #[derive(Clone, Copy)]
    pub enum EventOp { Put, Delete, Erase, Redacted }
    }
}

#[path = "../../../rust/crates/fold-core/src/erasure/mask_step.rs"]
mod mask_step;

pub mod erasure {
    pub use crate::mask_step::EventMask;
}

#[path = "../../../rust/crates/fold-persisted/src/live/state/masked_row.rs"]
mod masked_row;

mod laws;

fn main() {}
