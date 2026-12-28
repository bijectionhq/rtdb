#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_index;

#[path = "../../../rust/crates/storage-encoding/src/valid_coverage.rs"]
pub mod valid_coverage;
pub use valid_coverage as coverage;

#[path = "../../../rust/crates/index/src/derive/timeline.rs"]
pub mod timeline;

pub mod derive { pub use crate::timeline::{Edit, Timeline}; }

#[path = "../../../rust/crates/fold-persisted/src/persisted/visible/start.rs"]
pub mod start;

#[path = "../../../rust/crates/fold-persisted/src/persisted/visible/gather.rs"]
pub mod gather;

#[path = "../../../rust/crates/fold-persisted/src/persisted/visible/scan.rs"]
mod scan;

#[path = "../../../rust/crates/fold-persisted/src/persisted/read_demand/image.rs"]
mod image;

#[path = "../../../rust/crates/catalog/src/cold_manifest/standing.rs"]
pub mod standing;

#[path = "../../../rust/crates/typed-model/src/changes/window_step.rs"]
pub mod window_step;

#[path = "../../../rust/crates/typed-model/src/changes/prior_slices.rs"]
pub mod prior_slices;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
mod timestamp;

#[path = "../../../rust/crates/storage-encoding/src/time/event_order.rs"]
mod event_order;

#[path = "../primary_walk/page_statement.rs"]
mod page_statement;

mod laws;

extern crate self as rtdb_value;
#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
pub mod algebra { pub use crate::algebra_cut as cut; }

fn main() {}
