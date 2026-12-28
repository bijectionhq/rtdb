#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/token-issuer/src/tokens_step.rs"]
mod tokens_step;
#[path = "../../../rust/crates/domain/src/scope/tag_step.rs"]
mod tag_step;
#[path = "../../../rust/crates/storage-encoding/src/id/entity_step.rs"]
mod id_step;
#[path = "../../../rust/crates/storage-encoding/src/id/id_step.rs"]
mod storage_id_step;
#[path = "../../../rust/crates/adapter-api/src/typed/submit/submit_step.rs"]
mod submit_step;
#[path = "../../../rust/crates/adapter-api/src/typed/submit_stream_step.rs"]
mod submit_stream_step;
#[path = "../../../rust/crates/tx-contract/src/values/values_step.rs"]
mod values_step;
#[path = "../../../rust/crates/typed-memory/src/memory/stats/stats_step.rs"]
mod stats_step;

mod laws;

fn main() {}
