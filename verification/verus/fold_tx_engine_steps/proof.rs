#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/durable_roots/roots_step.rs"]
pub mod roots_step;

#[path = "../../../rust/crates/fold-persisted/src/persisted/page_reader/reader_step.rs"]
pub mod reader_step;

#[path = "../../../rust/crates/tx/src/replay/replay_step.rs"]
pub mod replay_step;

#[path = "../../../rust/crates/tx/src/transact/db_writer/writer_step.rs"]
pub mod writer_step;

mod laws;

fn main() {}
