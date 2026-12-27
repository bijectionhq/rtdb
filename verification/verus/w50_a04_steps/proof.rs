#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/tx/src/replay/replay_w50_step.rs"]
mod replay_w50_step;
#[path = "../../../rust/crates/tx/src/index_derive/index_derive_w50_step.rs"]
mod index_derive_w50_step;
#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/judgment/judgment_w50_step.rs"]
mod judgment_w50_step;
#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/replay/replay_w50_step.rs"]
mod record_w50_step;
#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/witness/witness_w50_step.rs"]
mod witness_w50_step;
#[path = "../../../rust/crates/tx/src/transact/db_writer/db_writer_w50_step.rs"]
mod db_writer_w50_step;

mod laws;

fn main() {}
