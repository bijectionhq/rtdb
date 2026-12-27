#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/log/src/keeper/read_only_step.rs"]
mod read_only_step;
#[path = "../../../rust/crates/maintenance/src/jobs/domain/cold_erasure_step.rs"]
mod cold_erasure_step;
#[path = "../../../rust/crates/adapter-feeds/src/feeds/definitions_step.rs"]
mod definitions_step;
#[path = "../../../rust/crates/native-api/src/grpc/capabilities_step.rs"]
mod capabilities_step;
#[path = "../../../rust/crates/native-api/src/grpc/query/sent_rows_step.rs"]
mod sent_rows_step;

mod laws;

fn main() {}
