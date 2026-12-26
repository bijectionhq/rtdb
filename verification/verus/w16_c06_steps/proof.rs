#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/unit_digest/unit_digest_step.rs"]
mod unit_digest_step;
#[path = "../../../rust/crates/lang/src/functions/session_info/session_info_step.rs"]
mod session_info_step;
#[path = "../../../rust/crates/deploy/src/config/config_step.rs"]
mod config_step;
#[path = "../../../rust/crates/lineage/src/lineage/hold_fence/gate/gate_step.rs"]
mod gate_step;
#[path = "../../../rust/crates/cell/src/lifecycle/seats/restore/restore_step.rs"]
mod restore_step;
#[path = "../../../rust/crates/typed/src/read/answer_step.rs"]
mod answer_step;

mod laws;

fn main() {}
