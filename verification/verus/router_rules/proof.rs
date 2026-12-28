#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
pub mod line;
pub mod coord { pub use crate::database::Version; }

#[path = "../../../rust/crates/index/src/router_rules.rs"]
mod router_rules;
#[path = "../../../rust/crates/index/src/router/calibration.rs"]
mod calibration;

mod laws;

fn main() {}
