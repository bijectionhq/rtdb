#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/flight-sql/src/execute_step.rs"]
mod execute_step;
#[path = "../../../rust/crates/resolve/src/resolver/mutation_encoding_step.rs"]
mod mutation_encoding_step;
#[path = "../../../rust/crates/unit-store/src/birth_records_step.rs"]
mod birth_records_step;
#[path = "../../../rust/crates/keys/src/family_secrets/family_secrets_step.rs"]
mod family_secrets_step;
#[path = "../../../rust/crates/plan/src/binary_op.rs"]
mod binary_op;
#[path = "../../../rust/crates/plan/src/optimize_step.rs"]
mod optimize_step;
#[path = "../../../rust/crates/reclaim-ledger/src/seal_archive_step.rs"]
mod seal_archive_step;

mod laws;

fn main() {}
