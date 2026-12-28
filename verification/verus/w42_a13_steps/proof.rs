#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_fold_core;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
pub mod coord { pub use crate::{database::Version, line::{Lsn, WriterEpoch}}; }
#[path = "../../../rust/crates/fold-core/src/publish_step.rs"]
mod publish_step;
#[path = "../../../rust/crates/fold-core/src/publish_rule.rs"]
pub mod publish;
#[path = "../../../rust/crates/catalog/src/publish/publish_w42_step.rs"]
mod publish_w42_step;

mod laws;

fn main() {}
