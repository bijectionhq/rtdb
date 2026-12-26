#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/geometry/src/predicates/evaluation_w29_step.rs"]
mod evaluation_w29_step;
#[path = "../../../rust/crates/geometry/src/measure_w29_step.rs"]
mod measure_w29_step;
#[path = "../../../rust/crates/resolve/src/lower/lower_step.rs"]
mod lower_step;
#[path = "../../../rust/crates/cell/src/control/balancer/pressure/pressure_w29_step.rs"]
mod pressure_w29_step;
#[path = "../../../rust/crates/query/src/point_read/point_read_step.rs"]
mod point_read_step;
#[path = "../../../rust/crates/typed-memory/src/memory/submissions_w29_step.rs"]
mod submissions_w29_step;

mod laws;

fn main() {}
