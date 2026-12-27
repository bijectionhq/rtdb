#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/resolve/src/lower/dml_w50_step.rs"]
mod dml_w50_step;

#[path = "../../../rust/crates/resolve/src/resolver/mutation_encoding_w50_step.rs"]
mod mutation_encoding_w50_step;

#[path = "../../../rust/crates/resolve/src/resolver/writer_batch_w50_step.rs"]
mod writer_batch_w50_step;

#[path = "../../../rust/crates/flight-sql/src/service_w50_step.rs"]
mod service_w50_step;

mod laws;

fn main() {}
