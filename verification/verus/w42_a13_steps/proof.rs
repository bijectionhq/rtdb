#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_auth;
extern crate self as rtdb_fold_core;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
pub mod coord;
#[path = "../../../rust/crates/fold-core/src/publish_step.rs"]
mod publish_step;
#[path = "../../../rust/crates/fold-core/src/publish_rule.rs"]
pub mod publish;
#[path = "../../../rust/crates/trust/src/rights/grant_step.rs"]
mod grant_step;
#[path = "../../../rust/crates/trust/src/rights/write_step.rs"]
mod write_step;
#[path = "../../../rust/crates/trust/src/rights/set.rs"]
mod set;
#[path = "../../../rust/crates/catalog/src/publish/publish_w42_step.rs"]
mod publish_w42_step;
#[path = "../../../rust/crates/grpc/src/caller/caller_w42_step.rs"]
mod caller_w42_step;

pub use set::{Right, RightSet};
mod laws;

fn main() {}
