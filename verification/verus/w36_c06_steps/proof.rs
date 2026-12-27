#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/pg-codec/src/float_array_step.rs"]
mod float_array_step;
#[path = "../../../rust/crates/writer/src/pipeline/writer/recovery/recovery_w36_step.rs"]
mod recovery_w36_step;

mod laws;

fn main() {}
