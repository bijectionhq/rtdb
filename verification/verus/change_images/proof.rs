#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/index/src/derive/moves.rs"]
pub mod moves;

#[path = "../../../rust/crates/storage-encoding/src/valid_coverage.rs"]
pub mod valid_coverage;
#[path = "../../../rust/crates/index/src/derive/timeline.rs"]
mod timeline;
#[path = "../../../rust/crates/index/src/derive/row_changes.rs"]
pub mod row_changes;

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_index;
pub mod derive { pub use crate::row_changes; }
#[path = "../../../rust/crates/domain/src/liveness.rs"]
mod liveness;
#[path = "../../../rust/crates/typed-engine/src/judge/row_history.rs"]
pub mod row_history;

mod statement;

mod laws;

extern crate self as rtdb_value;
#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
pub mod algebra { pub use crate::algebra_cut as cut; }

fn main() {}
