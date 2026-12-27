#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/history/compared_step.rs"]
mod compared_step;
#[path = "../../../rust/crates/cell/src/pool_feed/position_step.rs"]
mod position_step;
#[path = "../../../rust/crates/query/src/point_read/access_path_step.rs"]
mod access_path_step;
#[path = "../../../rust/crates/unit-store/src/recovery_point_step.rs"]
mod recovery_point_step;

mod laws;

fn main() {}
