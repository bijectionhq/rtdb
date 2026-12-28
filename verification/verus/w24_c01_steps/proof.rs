#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell-membership/src/frame_step.rs"]
mod frame_step;
#[path = "../../../rust/crates/cell-registers/src/records/routes/feed_step.rs"]
mod feed_step;
#[path = "../../../rust/crates/telemetry/src/metric_export/otlp/otlp_step.rs"]
mod otlp_step;

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_history;
extern crate self as rtdb_value;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
pub mod coord;
#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/history/src/basis/interval.rs"]
mod interval;
pub mod basis { pub use crate::interval::RestoreLink; }
#[path = "../../../rust/crates/typed-memory/src/memory/family_step.rs"]
pub mod family_step;
pub mod memory { pub use crate::family_step; }
#[path = "../../../rust/crates/typed-memory/src/memory/family/transition/transition_step.rs"]
mod transition_step;

#[path = "../../../rust/crates/typed-memory/src/memory/purge_step.rs"]
mod purge_step;
mod laws;

fn main() {}
