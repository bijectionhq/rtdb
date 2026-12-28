#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_reclaim;
#[path = "../../../rust/crates/storage-encoding/src/time/event_op.rs"]
pub mod event_op;
pub mod time { pub use crate::event_op::EventOp; }
#[path = "../../../rust/crates/reclaim/src/row_fate.rs"]
pub mod row_fate;
#[path = "../../../rust/crates/fold-persisted/src/unread_cell/evidence.rs"]
pub mod evidence;
pub mod unread_cell { pub use crate::evidence; }

#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/aside_step.rs"]
mod aside_step;
#[path = "../../../rust/crates/typed-memory/src/memory/control_step.rs"]
mod control_step;
#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/selection/selection_step.rs"]
mod selection_step;
#[path = "../../../rust/crates/typed-model/src/submit/recorded_step.rs"]
mod recorded_step;
#[path = "../../../rust/crates/keys/src/pool_keys_step.rs"]
mod pool_keys_step;
#[path = "../../../rust/crates/log/src/seal_pack/seal_pack_step.rs"]
mod seal_pack_step;

mod laws;

fn main() {}
