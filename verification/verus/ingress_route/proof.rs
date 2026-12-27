#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;
#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;
#[path = "../../../rust/crates/value/src/ending.rs"]
pub mod ending;
#[path = "../../../rust/crates/adapter-server/src/protocol/verb/table.rs"]
mod table;
mod protocol { pub use crate::table::Verb; }
#[path = "../../../rust/crates/adapter-server/src/protocol/verb/ingress_step.rs"]
mod ingress_step;
#[path = "../../../rust/crates/cell/src/edge/pool_connections_step.rs"]
mod pool_connections_step;
#[path = "../../../rust/crates/adapter-server/src/ingress/family_step.rs"]
mod family_step;
#[path = "../../../rust/crates/adapter-server/src/ingress_call_step.rs"]
mod ingress_call_step;
#[path = "../../../rust/crates/adapter-api/src/pool_relay_step.rs"]
mod pool_relay_step;
#[path = "../../../rust/crates/adapter-api/src/pool_relay/route_step.rs"]
mod route_step;
#[path = "../../../rust/crates/wire/src/pool_rule.rs"]
mod pool_rule;
mod laws;

fn main() {}
