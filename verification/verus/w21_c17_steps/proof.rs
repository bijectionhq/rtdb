#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/columnar/src/layout_step.rs"]
mod layout_step;
#[path = "../../../rust/crates/fold-persisted/src/sections/text_erase_step.rs"]
mod text_erase_step;
extern crate self as rtdb_adapter_feeds;
#[path = "../../../rust/crates/adapter-feeds/src/feeds/feed/change_step.rs"]
mod change_step;
pub mod feeds { pub use crate::change_step::ChangeImages; }

#[path = "../../../rust/crates/native-api/src/grpc/changes_step.rs"]
mod changes_step;
#[path = "../../../rust/crates/query/src/temporal_join_step.rs"]
mod temporal_join_step;
#[path = "../../../rust/crates/writer/src/pipeline/bound_seed_step.rs"]
mod bound_seed_step;

mod laws;

fn main() {}
