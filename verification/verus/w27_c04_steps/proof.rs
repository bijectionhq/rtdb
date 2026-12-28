#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell-membership/src/peer_protocol_step.rs"]
mod peer_protocol_step;
#[path = "../../../rust/crates/storage-encoding/src/spatial_geometry_step.rs"]
mod spatial_geometry_step;
#[path = "../../../rust/crates/telemetry/src/metrics/accept_step.rs"]
mod accept_step;
#[path = "../../../rust/crates/geometry/src/centroid_step.rs"]
mod centroid_step;

mod laws;

fn main() {}
