#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/geometry/src/float.rs"]
mod float;
#[path = "../../../rust/crates/geometry/src/construction_w29_step.rs"]
mod construction_w29_step;
#[path = "../../../rust/crates/geometry/src/offset_w29_step.rs"]
mod offset_w29_step;
#[path = "../../../rust/crates/storage-encoding/src/diagnostics_w29_step.rs"]
mod diagnostics_w29_step;
#[path = "../../../rust/crates/storage-encoding/src/exact_sum/exact_sum_w29_step.rs"]
mod exact_sum_w29_step;
#[path = "../../../rust/crates/typed-memory/src/durable/local_w29_step.rs"]
mod local_w29_step;

mod laws;

fn main() {}
