#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/budget/src/workspace/meter.rs"]
pub mod meter;

/// The refusal `byte_sums.rs` answers. It names one reason, which this declaration and the crate's both have.
pub mod top_k {
    use vstd::prelude::*;

    verus! {
    pub enum RefillReason { MemoryBound, Other }
    }
}

#[path = "../../../rust/crates/typed-engine/src/operators/maintained/byte_sums.rs"]
pub mod byte_sums;

#[path = "../../../rust/crates/budget/src/memory/overdraft.rs"]
mod overdraft;

mod laws;

fn main() {}
