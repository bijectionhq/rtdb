#![feature(proc_macro_hygiene)]

#[path = "../../../datum/geometry/src/wkb_step.rs"]
mod wkb_step;
#[path = "../../../rust/crates/cell/src/lifecycle/seats/birth_step.rs"]
mod birth_step;
#[path = "../../../rust/crates/storage-encoding/src/keyed_step.rs"]
mod keyed_step;
#[path = "../../../rust/crates/cell-registers/src/timing_step.rs"]
mod timing_step;
#[path = "../../../rust/crates/wire/src/grpc/header_step.rs"]
mod header_step;
#[path = "../../../rust/crates/native-api/src/grpc/session_service_step.rs"]
mod session_service_step;
#[path = "../../../rust/crates/writer/src/restore_plan/admit_step.rs"]
mod admit_step;

mod laws;

fn main() {}
