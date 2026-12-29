#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/fold-persisted/src/persisted/index_w50_step.rs"]
mod index_w50_step;
#[path = "../../../rust/crates/fold-persisted/src/persisted/section_read/derive_w50_step.rs"]
mod derive_w50_step;
#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/prefetch_w50_step.rs"]
mod prefetch_w50_step;

mod laws;

fn main() {}
