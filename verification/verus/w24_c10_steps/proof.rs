#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell-membership/src/membership/exchange_step.rs"]
mod exchange_step;
#[path = "../../../rust/crates/codec-derive/src/codec_step.rs"]
mod codec_step;
#[path = "../../../rust/crates/cell-membership/src/membership/gossip_step.rs"]
mod gossip_step;
#[path = "../../../rust/crates/adapter-api/src/typed/publication/contribution_step.rs"]
mod contribution_step;
#[path = "../../../rust/crates/codec-derive/src/derive_step.rs"]
mod derive_step;
#[path = "../../../rust/crates/fold-persisted/src/typed_columns/history_step.rs"]
mod history_step;
#[path = "../../../rust/crates/adapter-server/src/data/service/call_step.rs"]
mod call_step;

mod laws;

fn main() {}
