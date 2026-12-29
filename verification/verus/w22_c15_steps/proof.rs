#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/dues/due_kind.rs"]
mod due_kind;
#[path = "../../../rust/crates/fold-persisted/src/history/expiry_carries/checkpoint.rs"]
mod checkpoint;
#[path = "../../../rust/crates/tx/src/transact/opened_step.rs"]
mod opened_step;
#[path = "../../../rust/crates/adapter-services/src/protocol/interests/witnesses_step.rs"]
mod witnesses_step;
#[path = "../../../rust/crates/session/src/statement_batch_step.rs"]
mod statement_batch_step;
#[path = "../../../rust/crates/session/src/inputs/input_step.rs"]
mod input_step;
#[path = "../../../rust/crates/cell/src/dues/asked_dues_step.rs"]
mod asked_dues_step;
#[path = "../../../rust/crates/fold-persisted/src/history/expiry_carries_step.rs"]
mod expiry_carries_step;

mod dues {
    pub(crate) use crate::due_kind;
}

mod laws;

fn main() {}
