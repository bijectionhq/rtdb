#![feature(proc_macro_hygiene)]

extern crate self as rtdb_log;

#[path = "../../../rust/crates/log/src/seat/owed.rs"]
mod owed;

#[path = "../../../rust/crates/log/src/seat/owned.rs"]
mod owned;

pub mod seat {
    pub use crate::{owed::NoneOwed, owned::OwnedHead};
}

#[path = "../../../rust/crates/writer/src/pipeline/receipt_evidence.rs"]
mod receipt_evidence;

mod laws;

fn main() {}
