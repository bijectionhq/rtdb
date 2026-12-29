#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/storage-encoding/src/hash.rs"]
mod hash;
#[path = "../../../rust/crates/cell/src/control/store_admission_step.rs"]
mod store_admission_step;
#[path = "../../../rust/crates/host-config/src/providers_step.rs"]
mod providers_step;
#[path = "../../../rust/crates/tx-contract/src/slot_order_step.rs"]
mod slot_order_step;

mod laws;

fn main() {}
