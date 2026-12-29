#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/identity-records/src/issuer_records/pool_domain_step.rs"]
mod pool_domain_step;
#[path = "../../../rust/crates/writer/src/pipeline/kept_packets_step.rs"]
mod kept_packets_step;
#[path = "../../../rust/crates/deploy/src/providers/key_home_step.rs"]
mod key_home_step;
#[path = "../../../rust/crates/resolve/src/resolver/transaction_reads_step.rs"]
mod transaction_reads_step;

mod laws;

fn main() {}
