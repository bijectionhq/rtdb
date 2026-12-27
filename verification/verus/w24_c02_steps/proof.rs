#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-memory/src/durable/local/family/family_step.rs"]
mod family_step;
#[path = "../../../rust/crates/catalog/src/taint/taint_step.rs"]
mod taint_step;
#[path = "../../../rust/crates/cell/src/agent/asked_passes/asked_passes_step.rs"]
mod asked_passes_step;
#[path = "../../../rust/crates/cell-custody/src/logkeeper_logs/served_watch/served_watch_step.rs"]
mod served_watch_step;
#[path = "../../../rust/crates/native-api/src/grpc/request_codec/request_codec_step.rs"]
mod request_codec_step;

extern crate self as rtdb_store;

#[path = "../../../rust/crates/store/src/register/exchange.rs"]
mod exchange;
pub mod register {
    pub use crate::exchange::Ruling;
}

#[path = "../../../rust/crates/cell-registers/src/records/bounds_step.rs"]
mod bounds_step;

mod laws;

fn main() {}
