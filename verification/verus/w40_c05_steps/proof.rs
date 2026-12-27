#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-model/src/submit/interest/interest_w40_step.rs"]
mod interest_w40_step;
#[path = "../../../rust/crates/client/src/admin/messages/messages_w40_step.rs"]
mod messages_w40_step;
#[path = "../../../rust/crates/client/src/caller/caller_w40_step.rs"]
mod caller_w40_step;
#[path = "../../../rust/crates/log/src/log_address/log_address_w40_step.rs"]
mod log_address_w40_step;
#[path = "../../../rust/crates/adapter-api/src/typed/submit_stream/submit_stream_w40_step.rs"]
mod submit_stream_w40_step;
#[path = "../../../rust/crates/typed-memory/src/memory/reads/reads_w40_step.rs"]
mod reads_w40_step;
#[path = "../../../rust/crates/reclaim-ledger/src/collection/collection_w40_step.rs"]
mod collection_w40_step;
#[path = "../../../rust/crates/writer/src/pipeline/writer/row_deadlines/interests/interests_w40_step.rs"]
mod interests_w40_step;
#[path = "../../../rust/crates/typed-model/src/replication/observation/observation_w40_step.rs"]
mod observation_w40_step;

mod laws;

fn main() {}
