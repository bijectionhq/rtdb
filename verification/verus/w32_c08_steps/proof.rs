#![feature(proc_macro_hygiene)]

extern crate self as rtdb_domain;

#[path = "../../../rust/crates/domain/src/cell/interval.rs"]
mod interval;
mod cell { pub use crate::interval::CellRange; }

#[path = "../../../rust/crates/embedded/src/journal/contract/journal_step.rs"]
mod journal_step;
#[path = "../../../rust/crates/gc/src/collection_w32_step.rs"]
mod collection_w32_step;
#[path = "../../../rust/crates/writer/src/pipeline/writer/writer_w32_step.rs"]
mod writer_w32_step;
#[path = "../../../rust/crates/writer/src/pipeline/writer/upkeep_step.rs"]
mod upkeep_step;
#[path = "../../../rust/crates/frame-evidence/src/certificate_w32_step.rs"]
mod certificate_w32_step;

mod laws;

fn main() {}
