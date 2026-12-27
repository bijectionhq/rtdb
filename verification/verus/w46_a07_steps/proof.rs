#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/flight-sql/src/execute_w46_step.rs"]
mod execute_w46_step;
#[path = "../../../rust/crates/trust/src/principal/principal_w46_step.rs"]
mod principal_w46_step;

mod laws;

fn main() {}
