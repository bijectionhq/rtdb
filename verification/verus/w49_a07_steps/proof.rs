#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/cell-custody/src/logkeeper_logs/commit_reads/commit_reads_w49_step.rs"]
mod commit_reads_w49_step;
#[path = "../../../rust/crates/keys/src/keyrings/lineage_secrets/lineage_secrets_w49_step.rs"]
mod lineage_secrets_w49_step;

mod laws;

fn main() {}
