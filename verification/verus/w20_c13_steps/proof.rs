#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/format/src/batch_ipc/slice_step.rs"]
mod slice_step;
#[path = "../../../rust/crates/row-deadlines/src/ended_copies_step.rs"]
mod ended_copies_step;
#[path = "../../../rust/crates/host/src/config/node_step.rs"]
mod node_step;
#[path = "../../../rust/crates/typed/src/held_losses_step.rs"]
mod held_losses_step;
#[path = "../../../rust/crates/grpc/src/request_body_step.rs"]
mod request_body_step;
#[path = "../../../rust/crates/maintenance/src/compact/cold_tier_step.rs"]
mod cold_tier_step;

mod laws;

fn main() {}
