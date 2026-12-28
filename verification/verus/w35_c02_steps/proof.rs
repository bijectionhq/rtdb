#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/lifecycle/seats/parking/parking_w35_step.rs"]
mod parking_w35_step;
#[path = "../../../rust/crates/writer/src/pipeline/expiry/expiry_w35_step.rs"]
mod expiry_w35_step;

mod laws;

fn main() {}
