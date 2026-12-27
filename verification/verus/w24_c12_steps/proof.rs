#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/identity/src/issuer_records/pool_domain_step.rs"]
mod pool_domain_step;
#[path = "../../../rust/crates/writer/src/pipeline/recent_frames_step.rs"]
mod recent_frames_step;
#[path = "../../../rust/crates/deploy/src/providers/key_home_step.rs"]
mod key_home_step;
#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/deadlines_step.rs"]
mod deadlines_step;
#[path = "../../../rust/crates/resolve/src/resolver/transaction_reads_step.rs"]
mod transaction_reads_step;
#[path = "../../../rust/crates/adapter-services/src/admin/grant_roots_step.rs"]
mod grant_roots_step;

mod laws;

fn main() {}
