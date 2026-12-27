#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/embedded/src/database/database_w33_step.rs"]
mod database_w33_step;
#[path = "../../../rust/crates/writer/src/pipeline/log_pressure/log_pressure_w33_step.rs"]
mod log_pressure_w33_step;
#[path = "../../../rust/crates/writer/src/pipeline/log_pressure/relief_step.rs"]
mod relief_step;

mod laws;

fn main() {}
