#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/tx-contract/src/reservation/reservation_w41_step.rs"]
mod reservation_w41_step;
#[path = "../../../rust/crates/local-log/src/simulation/simulation_w41_step.rs"]
mod simulation_w41_step;
#[path = "../../../rust/crates/adapter-api/src/typed/append/append_w41_step.rs"]
mod append_w41_step;
#[path = "../../../rust/crates/history/src/attachment/tenancy/tenancy_w41_step.rs"]
mod tenancy_w41_step;
#[path = "../../../rust/crates/embedded/src/registered/registered_w41_step.rs"]
mod registered_w41_step;
#[path = "../../../rust/crates/geometry/src/trajectory/simplify/simplify_w41_step.rs"]
mod simplify_w41_step;
#[path = "../../../rust/crates/session/src/settings/settings_w41_step.rs"]
mod settings_w41_step;

mod laws;

fn main() {}
