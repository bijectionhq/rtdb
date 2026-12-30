#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-core/src/erasure/attachment_step.rs"]
mod attachment_step;
#[path = "../../../rust/crates/fold-core/src/erasure/dependency_step.rs"]
mod dependency_step;
#[path = "../../../rust/crates/grpc/src/flight/arrow_step.rs"]
mod arrow_step;
#[path = "../../../rust/crates/maintenance/src/jobs/refusals_step.rs"]
mod refusals_step;
#[path = "../../../rust/crates/identity/src/jitter_step.rs"]
mod jitter_step;
#[path = "../../../rust/crates/blob/src/io_lane_step.rs"]
mod io_lane_step;
#[path = "../../../rust/crates/cell/src/lifecycle/region_recovery/partner_step.rs"]
mod partner_step;

mod laws;

fn main() {}
