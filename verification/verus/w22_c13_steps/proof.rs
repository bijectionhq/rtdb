#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/tx/src/resolution_step.rs"]
mod resolution_step;
#[path = "../../../rust/crates/cell-records/src/records/routes/appender_step.rs"]
mod appender_step;
#[path = "../../../rust/crates/lineage/src/lineage/unread_step.rs"]
mod unread_step;
#[path = "../../../rust/crates/tx/src/adapter/fingerprint_step.rs"]
mod fingerprint_step;
#[path = "../../../rust/crates/blob/src/key_step.rs"]
mod key_step;
#[path = "../../../rust/crates/fold-persisted/src/history/scoped_hold_step.rs"]
mod scoped_hold_step;

mod laws;

fn main() {}
