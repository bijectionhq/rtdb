#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

/// The operations `mask_step.rs` matches. Its exhaustive match compiles against this declaration and the crate's.
pub mod time {
    use vstd::prelude::*;

    verus! {
    #[derive(Clone, Copy)]
    pub enum EventOp { Put, Delete, Erase, Redacted }
    }
}

#[path = "../../../rust/crates/erasure/src/passes/erasure/frame_bound.rs"]
mod frame_bound;

#[path = "../../../rust/crates/fold-core/src/erasure/mask_step.rs"]
mod mask_step;

mod laws;

fn main() {}
