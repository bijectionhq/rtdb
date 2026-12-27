#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-model/src/client_write/gate.rs"]
mod gate;
#[path = "../../../rust/crates/adapter-api/src/typed/table_versions/table_versions_w41_step.rs"]
mod table_versions_w41_step;
#[path = "../../../rust/crates/tx/src/transact/decide/decide_w41_step.rs"]
mod decide_w41_step;
#[path = "../../../rust/crates/tx/src/transact/state/state_w41_step.rs"]
mod state_w41_step;
#[path = "../../../rust/crates/tx/src/transact/state/rebind_step.rs"]
mod rebind_step;
#[path = "../../../rust/crates/cell/src/lifecycle/seats/movement_w41_step.rs"]
mod movement_w41_step;
#[path = "../../../rust/crates/client-api/src/decision/decision_w41_step.rs"]
mod decision_w41_step;
#[path = "../../../rust/crates/local-log/src/log/log_w41_step.rs"]
mod log_w41_step;
#[path = "../../../rust/crates/typed-memory/src/durable/decisions/decisions_w41_step.rs"]
mod decisions_w41_step;
#[path = "../../../rust/crates/typed-model/src/client_write_w41_step.rs"]
mod client_write_w41_step;

mod laws;

fn main() {}
