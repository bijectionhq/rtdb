#![feature(proc_macro_hygiene)]

mod laws;
#[path = "../../../rust/crates/grpc/src/traffic_lane_step.rs"]
mod traffic_lane_step;
#[path = "../../../rust/crates/adapter-services/src/data/service/call_step.rs"]
mod call_step;

fn main() {}
