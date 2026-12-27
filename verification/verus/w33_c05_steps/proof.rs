#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-memory/src/memory/relations/finish/finish_step.rs"]
mod finish_step;
#[path = "../../../rust/crates/domain/src/lapse/lapse_w33_step.rs"]
mod lapse_w33_step;
#[path = "../../../rust/crates/writer/src/recovery/recovery_w33_step.rs"]
mod recovery_w33_step;
#[path = "../../../rust/crates/adapter-feeds/src/feeds/adapter_changes_w33_step.rs"]
mod adapter_changes_w33_step;
#[path = "../../../rust/crates/geometry/src/predicates/box_relation_w33_step.rs"]
mod box_relation_w33_step;
#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/witness/witness_w33_step.rs"]
mod witness_w33_step;

mod laws;

fn main() {}
