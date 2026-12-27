#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

use vstd::prelude::*;

// The writer imports this type from rtdb_typed_model::erase::row_ends in place.
verus! {
#[derive(Clone, Copy)]
pub enum ShownEnd {
    Never,
    At(i64),
    Unread,
}
}

#[path = "../../../rust/crates/writer/src/pipeline/expiry/owner/owner_w46_step.rs"]
mod owner_w46_step;

mod laws;

fn main() {}
