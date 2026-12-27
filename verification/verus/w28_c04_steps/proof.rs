#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-engine/src/suspension_step.rs"]
mod suspension_step;
#[path = "../../../rust/crates/writer-retention/src/reclaim_step.rs"]
mod reclaim_step;
#[path = "../../../rust/crates/flight-sql/src/ticket_step.rs"]
mod ticket_step;
#[path = "../../../rust/crates/fold-persisted/src/read/partition_share/extension_step.rs"]
mod extension_step;

mod laws;

fn main() {}
