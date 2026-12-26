#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/lifecycle/desk/genesis_step.rs"]
mod genesis_step;
#[path = "../../../rust/crates/cell-membership/src/routing_step.rs"]
mod routing_step;
#[path = "../../../rust/crates/geometry/src/sphere_step.rs"]
mod sphere_step;
#[path = "../../../rust/crates/keys/src/lineage_step.rs"]
mod lineage_step;
#[path = "../../../rust/crates/tx/src/request_step.rs"]
mod request_step;
#[path = "../../../rust/crates/unit-store/src/memory_step.rs"]
mod memory_step;

mod laws;

fn main() {}
