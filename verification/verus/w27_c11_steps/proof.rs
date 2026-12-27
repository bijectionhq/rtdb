#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-memory/src/durable/local/family/journal_step.rs"]
mod journal_step;
#[path = "../../../rust/crates/value/src/hash_step.rs"]
mod hash_step;
#[path = "../../../rust/crates/cell/src/control/store_admission_step.rs"]
mod store_admission_step;
#[path = "../../../rust/crates/fold-persisted/src/history/custody_edep/stamp_step.rs"]
mod stamp_step;
#[path = "../../../rust/crates/host/src/providers_step.rs"]
mod providers_step;
#[path = "../../../rust/crates/tx-contract/src/slot_order_step.rs"]
mod slot_order_step;

mod laws;

fn main() {}
