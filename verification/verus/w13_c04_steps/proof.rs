#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/columnar/src/kernel/kernel_step.rs"]
mod kernel_step;
#[path = "../../../rust/crates/columnar/src/documents/shape/shape_step.rs"]
mod shape_step;
#[path = "../../../rust/crates/columnar/src/interleave/interleave_step.rs"]
mod interleave_step;
#[path = "../../../rust/crates/columnar/src/float_vector/float_vector_step.rs"]
mod float_vector_step;
#[path = "../../../rust/crates/columnar/src/read_check/read_check_step.rs"]
mod read_check_step;
#[path = "../../../rust/crates/columnar/src/conform/physical/physical_step.rs"]
mod physical_step;

mod laws;

fn main() {}
