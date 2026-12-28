#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/storage-encoding/src/key_id/key_id_step.rs"]
mod key_id_step;
#[path = "../../../rust/crates/lang/src/functions/session_info/session_info_step.rs"]
mod session_info_step;
#[path = "../../../rust/crates/deploy/src/config/config_step.rs"]
mod config_step;
#[path = "../../../rust/crates/unit-store/src/lineage/fork_fence/gate/gate_step.rs"]
mod gate_step;
#[path = "../../../rust/crates/cell/src/lifecycle/seats/restore/restore_step.rs"]
mod restore_step;
#[path = "../../../rust/crates/query/src/sections/read/answer_step.rs"]
mod answer_step;

#[path = "../../../rust/crates/query/src/sections/read/page_policy.rs"]
mod page_policy;

mod laws;

fn main() {}
