#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-server/src/verbs/lifecycle/receipt_step.rs"]
mod receipt_step;
#[path = "../../../rust/crates/columnar/src/entity_id/id_step.rs"]
mod id_step;
#[path = "../../../rust/crates/cell-due/src/database_dues/due_step.rs"]
mod due_step;
#[path = "../../../rust/crates/tx/src/transact/answer_replay/ranked/replay_step.rs"]
mod replay_step;

mod laws;

fn main() {}
