#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

/// The operations that `restored_wake.rs` and `mask_step.rs` match. Their exhaustive matches compile against this declaration
/// and the crate's.
pub mod time {
    use vstd::prelude::*;

    verus! {
    #[derive(Clone, Copy)]
    pub enum EventOp { Put, Delete, Erase, Redacted }
    }
}

#[path = "../../../rust/crates/fold-core/src/erasure/mask_step.rs"]
pub mod mask_step;

#[path = "../../../rust/crates/history/src/row_deadline/restored_wake.rs"]
pub mod restored_wake;

mod laws;

fn main() {}
