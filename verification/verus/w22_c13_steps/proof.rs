#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/tx-contract/src/write_intent/write_intent_step.rs"]
mod write_intent_step;
#[path = "../../../rust/crates/cell-registers/src/records/routes/appender_step.rs"]
mod appender_step;
#[path = "../../../rust/crates/unit-store/src/lineage/unread_step.rs"]
mod unread_step;
#[path = "../../../rust/crates/tx-derive/src/adapter/fingerprint_step.rs"]
mod fingerprint_step;
#[path = "../../../rust/crates/blob/src/key_step.rs"]
mod key_step;
#[path = "../../../rust/crates/fold-persisted/src/history/scoped_hold_step.rs"]
mod scoped_hold_step;

mod laws;

fn main() {}
