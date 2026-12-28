#![feature(proc_macro_hygiene)]

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/truth.rs"]
mod truth;
#[path = "../../../rust/crates/scalar/src/extremum.rs"]
mod extremum;
#[path = "../../../rust/crates/storage-encoding/src/order/zeros.rs"]
mod zeros;

#[path = "../../../rust/crates/storage-encoding/src/format_tag.rs"]
mod format_tag;

#[path = "../../../rust/crates/fold-persisted/src/history/evidence_step.rs"]
mod evidence_step;

mod laws;

fn main() {}
