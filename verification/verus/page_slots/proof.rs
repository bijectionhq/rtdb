#![feature(proc_macro_hygiene)]

extern crate self as rtdb_fold_core;
extern crate self as rtdb_value;

/// The operations `mask_step.rs` and `slot_step.rs` match. Their exhaustive matches compile against this declaration and the
/// crate's.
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
    pub use crate::mask_step::Slot;
}

#[path = "../../../rust/crates/file-rewrite/src/page_values/slot_step.rs"]
mod slot_step;

mod laws;

fn main() {}
