#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_history;
extern crate self as rtdb_value;
#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
pub mod coord { pub use crate::{database::Version, line::{Lsn, WriterEpoch}}; }
#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/restore_interval.rs"]
mod interval;
pub mod basis { pub use crate::interval::RestoreLink; }

#[path = "../../../rust/crates/adapter-api/src/evidence/request/request_step.rs"]
mod request_step;
#[path = "../../../rust/crates/adapter-services/src/cell/heads/route/route_feed/route_feed_step.rs"]
mod route_feed_step;
#[path = "../../../rust/crates/history/src/identity/restore/restore_step.rs"]
mod restore_step;
#[path = "../../../rust/crates/host/src/maintenance/maintenance_step.rs"]
mod maintenance_step;
#[path = "../../../rust/crates/sql-indexes/src/vector/read/read_step.rs"]
mod read_step;

mod laws;

fn main() {}
