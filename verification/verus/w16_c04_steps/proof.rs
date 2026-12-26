#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/geometry/src/wkb_step.rs"]
mod wkb_step;
#[path = "../../../rust/crates/cell/src/lifecycle/seats/birth_step.rs"]
mod birth_step;
#[path = "../../../rust/crates/value/src/keyed_step.rs"]
mod keyed_step;
#[path = "../../../rust/crates/cell-records/src/timing_step.rs"]
mod timing_step;
#[path = "../../../rust/crates/native-api/src/grpc/session_service_step.rs"]
mod session_service_step;
#[path = "../../../rust/crates/writer/src/pipeline/restore/admit_step.rs"]
mod admit_step;

mod laws;

fn main() {}
