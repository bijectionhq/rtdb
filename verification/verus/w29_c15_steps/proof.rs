#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/geometry/src/float.rs"]
mod float;
#[path = "../../../rust/crates/geometry/src/encounters/geodesic_w29_step.rs"]
mod geodesic_w29_step;
#[path = "../../../rust/crates/history/src/history_pin_w29_step.rs"]
mod history_pin_w29_step;
#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/reader_w29_step.rs"]
mod reader_w29_step;

mod laws;

fn main() {}
